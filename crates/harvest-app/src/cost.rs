//! `cost`：抓一个账期范围，按**规范 NDJSON 分片**发到数据平面（契约 `dataplane-cost-v1`）。
//!
//! 与 `once` 的区别：成本**不进 atlas**，但和资产**共用同一条数据面传输**，只是用自己的
//! 帧标记 ` CBILL: `（资产是 ` DSNAP: `）；计算区的 `wist-cost` 按 `batch_id` 收齐整批后
//! 整段替换入账。
//!
//! 一次只处理**一个范围**（六元组）。18 个月回填 = 跑 18 次（外层脚本或调度器的事）：
//! 把范围选择留在命令行，是为了让「跑哪个月、哪个口径」这件事永远是显式的。

use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{Datelike, FixedOffset, NaiveDate, Utc};
use harvest_core::cost::{
    COST_MANIFEST_SCHEMA, CostBasis, CostManifest, CostRange, CostShardWriter, PeriodSource,
    sha256_hex,
};
use harvest_core::error::HarvestError;
use harvest_core::source::{CompleteSnapshot, Sink};
use harvest_core::wire::{COST_SYMBOL, warp_record_with};
use serde_json::json;

use crate::round::RoundConfig;

/// 跑一次成本采集，返回进程退出码。
pub async fn run(
    config_path: PathBuf,
    source_path: PathBuf,
    month: Option<String>,
    day: Option<String>,
    output_dir: Option<PathBuf>,
) -> i32 {
    let cfg = match RoundConfig::load(&config_path, &source_path) {
        Ok(cfg) => cfg,
        Err(message) => {
            eprintln!("{message}");
            return 3;
        }
    };

    let range = match build_range(&cfg, month.as_deref(), day.as_deref()) {
        Ok(range) => range,
        Err(message) => {
            eprintln!("账期范围不可用: {message}");
            return 3;
        }
    };

    let source = match crate::vendor::build_cost_source(&cfg.source, &cfg.service).await {
        Ok(source) => source,
        Err(err) => {
            eprintln!("数据源初始化失败: {err}");
            return 3;
        }
    };

    // 先校验 sink 配置（endpoint/TLS）：别抓完一整月才发现发不出去。
    let sink = match harvest_warp::WarpSink::from_settings(&cfg.service.sink) {
        Ok(sink) => sink,
        Err(err) => {
            eprintln!("数据平面 sink 未就绪: {err}");
            return 3;
        }
    };

    let root = resolve_root(&cfg, output_dir.as_deref());
    // 上一轮失败留下的暂存目录没人收：一个整月分片几十 MB，每 6h 重试就多一个。
    // 只清「明显已经过了」的（2h），手跑 `cost` 与常驻循环并行时不会互踩。
    sweep_stale_staging(&root, &range, STALE_STAGING_AGE);
    let max_frame_bytes = cfg.service.service.max_frame_bytes;
    let fetched_at = Utc::now().to_rfc3339();
    let batch_id = format!(
        "{}:cost-{}",
        range.source_code,
        Utc::now().format("%Y%m%dT%H%M%SZ")
    );

    let mut writer = CostShardWriter::new(
        &root,
        range.clone(),
        cfg.source.cost.currency.clone(),
        PeriodSource::CloudApi,
        fetched_at,
        batch_id.clone(),
    )
    .with_rows_per_shard(cfg.source.cost.rows_per_shard)
    .with_max_shard_bytes(cfg.source.cost.max_shard_bytes)
    .with_max_range_bytes(cfg.source.cost.max_range_bytes);

    let mut on_row = |detail: harvest_core::cost::CostDetail| -> Result<(), HarvestError> {
        writer.push(detail)
    };
    let stat = match source.fetch_cost(&range, &mut on_row).await {
        Ok(stat) => stat,
        Err(err) => {
            // 失败就**不发**：分片只在暂存区，接收端既有的有效版本一字未动。
            eprintln!("抓取失败（未发送：接收端已入账的数据保持不变）: {err}");
            return 2;
        }
    };
    writer.set_request_ids(stat.request_ids.clone());
    let out_of_range = stat.out_of_range;

    let (staging, manifest) = match writer.finish_staged() {
        Ok(done) => done,
        Err(err) => {
            eprintln!("组装成本分片失败（未发送）: {err}");
            return 2;
        }
    };
    assert_eq!(manifest.schema, COST_MANIFEST_SCHEMA);

    let frames = match send_batch(
        &sink,
        &staging,
        &manifest,
        &range.source_code,
        max_frame_bytes,
    )
    .await
    {
        Ok(frames) => frames,
        Err(message) => {
            eprintln!(
                "发送失败（分片留在 {} 供排障，下次采集是新 batch）: {message}",
                staging.display()
            );
            return 2;
        }
    };
    // 帧已写入数据面：重投由数据面侧的 `http_sink` 负责（`drop_when_error = false`），
    // 接收端“2xx 前先落盘”，所以本地暂存可以删。
    let _ = std::fs::remove_dir_all(&staging);

    let sentinel = match write_sentinel(
        &root,
        &range,
        &batch_id,
        frames,
        manifest.shards.len(),
        manifest.total_rows,
    ) {
        Ok(path) => path,
        Err(message) => {
            // 标记写不出来只是“下次会重采”，不影响本次已发送的数据。
            eprintln!("写已采集标记失败（下次会重采）: {message}");
            sentinel_path(&root, &range)
        }
    };

    let out = json!({
        "command": "cost",
        "batch_id": batch_id,
        "range": {
            "source_code": range.source_code,
            "vendor": range.vendor.as_str(),
            "billing_account_uin": range.billing_account_uin,
            "cost_basis": range.cost_basis.as_str(),
            "period_start": range.period_start.to_string(),
            "period_end": range.period_end.to_string(),
        },
        "frames": frames,
        "shards": manifest.shards.len(),
        "rows": manifest.total_rows,
        "sentinel": sentinel.display().to_string(),
        "fetched_rows": stat.rows,
        "out_of_range_rows": out_of_range,
        "pages": stat.pages,
        "retries": stat.retries,
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap_or_default());
    0
}

/// 成本帧的自描述 `schema`。
///
/// **不是路由键**：数据面按帧标记 ` CBILL: ` 选 WPL 规则（资产是 ` DSNAP: `）。
const COST_WIRE_SCHEMA: &str = "wist.cost.bill.v1";

/// 空字节序列的 sha256：空账期要**显式发一个空分片**（"这个月确实是 0 元"），
/// 而不是什么都不发（不发 = “没采”，两者在下游必须可区分）。
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// 已采集标记：`<root>/sent/<vendor>/<basis>/<period_start>_<period_end>.json`。
///
/// 数据面直发后本地没有 manifest 了，所以“这个月采过没”靠这个标记文件；
/// 它只是个标记（不存数据），删掉就等于“允许重采”（重采是替换语义）。
fn sentinel_path(root: &Path, range: &CostRange) -> PathBuf {
    root.join("sent")
        .join(range.vendor.as_str())
        .join(range.cost_basis.as_str())
        .join(format!("{}_{}.json", range.period_start, range.period_end))
}

/// 暂存目录的「老头」阀值：比一个账期的抓取 + 发送耗时长很多，又不会让失败重试
/// 一天攒一堆几十 MB 的暂存。
const STALE_STAGING_AGE: Duration = Duration::from_secs(2 * 3600);

fn write_sentinel(
    root: &Path,
    range: &CostRange,
    batch_id: &str,
    frames: usize,
    shards: usize,
    rows: u64,
) -> Result<PathBuf, String> {
    let path = sentinel_path(root, range);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|err| format!("建 {}: {err}", parent.display()))?;
    }
    let payload = json!({
        "source_code": range.source_code,
        "vendor": range.vendor.as_str(),
        "billing_account_uin": range.billing_account_uin,
        "cost_basis": range.cost_basis.as_str(),
        "period_start": range.period_start.to_string(),
        "period_end": range.period_end.to_string(),
        "collected_at": Utc::now().to_rfc3339(),
        // 下面几项是给现场对账用的：拿 batch_id 去比对
        // `GET /internal/cost/stats` 与 PG 的 `cost_range_version.batch_id`。
        "batch_id": batch_id,
        "frames": frames,
        "shards": shards,
        "rows": rows,
    });
    let bytes = serde_json::to_vec_pretty(&payload).map_err(|err| err.to_string())?;
    std::fs::write(&path, bytes).map_err(|err| format!("写 {}: {err}", path.display()))?;
    Ok(path)
}

/// 读标记里的 `collected_at`：标记存在且可读就说明“这个范围已经采过”。
fn sentinel_collected_at(path: &Path) -> Result<chrono::DateTime<Utc>, String> {
    let raw = std::fs::read(path).map_err(|err| format!("读 {}: {err}", path.display()))?;
    let doc: serde_json::Value = serde_json::from_slice(&raw)
        .map_err(|err| format!("{} 不是合法 JSON: {err}", path.display()))?;
    let text = doc
        .get("collected_at")
        .and_then(|value| value.as_str())
        .ok_or_else(|| format!("{} 缺少 collected_at", path.display()))?;
    chrono::DateTime::parse_from_rfc3339(text)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| format!("{} 的 collected_at 不是 RFC3339: {err}", path.display()))
}

/// 清掉同范围下遗留的 `.staging-*`（发送失败的批次会留在那里供排障）。
fn sweep_stale_staging(root: &Path, range: &CostRange, min_age: Duration) {
    let Ok(entries) = std::fs::read_dir(root.join(range.object_prefix())) else {
        return;
    };
    let now = std::time::SystemTime::now();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(".staging-") || !entry.path().is_dir() {
            continue;
        }
        let Ok(modified) = entry.metadata().and_then(|meta| meta.modified()) else {
            continue;
        };
        let Ok(age) = now.duration_since(modified) else {
            continue;
        };
        if age >= min_age {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

/// 逐片组帧发出去，返回发出的帧数。
///
/// 发送前先在本地把每片的字节**复核一遍**（规范序列化逐字节相等 + 行数 + 字节数 + sha256）：
/// 真正发出去的是重序列化的结果，而 manifest 里的摘要是对落盘字节算的。两者不等时
/// 要等最后一片收齐才由接收端报错，前面 N-1 片白传、整个账期白抓。
async fn send_batch(
    sink: &harvest_warp::WarpSink,
    staging: &Path,
    manifest: &CostManifest,
    source_code: &str,
    max_frame_bytes: usize,
) -> Result<usize, String> {
    // 便宜的预检：分片字节 + 信封余量必须放得进一帧。放到循环里判，
    // 就是“前 2 片已发出、第 3 片才报错”。
    if max_frame_bytes > 0 {
        for shard in &manifest.shards {
            let needed = shard.bytes as usize + FRAME_ENVELOPE_MARGIN;
            if needed > max_frame_bytes {
                return Err(format!(
                    "分片 {} 约 {needed} 字节（含信封），超过 max_frame_bytes={max_frame_bytes}；\
                     数据面会拒收整帧、这批永远凑不齐。请调小 [cost].max_shard_bytes 或 rows_per_shard",
                    shard.id
                ));
            }
        }
    }

    if manifest.shards.is_empty() {
        let body = chunk_body(manifest, 1, 1, 0, 0, EMPTY_SHA256, Vec::new())?;
        let frame = OutgoingFrame {
            index: 1,
            total: 1,
            rows: 0,
            body,
        };
        publish_one(sink, manifest, source_code, frame, max_frame_bytes).await?;
        return Ok(1);
    }

    let total = manifest.shards.len();
    let mut sent = 0usize;
    for (i, shard) in manifest.shards.iter().enumerate() {
        let index = i + 1;
        let path = staging.join(format!("{}.ndjson", shard.id));
        let data =
            std::fs::read(&path).map_err(|err| format!("读分片 {}: {err}", path.display()))?;
        let (lines, canonical) = canonicalize_shard(&path, &data)?;

        if canonical != data {
            return Err(format!(
                "分片 {} 落盘字节与规范序列化不一致（{} vs {} 字节），停下来避免白发整批",
                path.display(),
                data.len(),
                canonical.len()
            ));
        }
        if lines.len() as u64 != shard.rows {
            return Err(format!(
                "分片 {} 行数不符：manifest {} / 实际 {}",
                path.display(),
                shard.rows,
                lines.len()
            ));
        }
        if canonical.len() as u64 != shard.bytes {
            return Err(format!(
                "分片 {} 字节数不符：manifest {} / 实际 {}",
                path.display(),
                shard.bytes,
                canonical.len()
            ));
        }
        let actual = sha256_hex(&canonical);
        if !actual.eq_ignore_ascii_case(&shard.sha256) {
            return Err(format!(
                "分片 {} sha256 不符：manifest {} / 实算 {actual}",
                path.display(),
                shard.sha256
            ));
        }

        let body = chunk_body(
            manifest,
            index,
            total,
            shard.rows,
            shard.bytes,
            &shard.sha256,
            lines,
        )?;
        let frame = OutgoingFrame {
            index,
            total,
            rows: shard.rows,
            body,
        };
        publish_one(sink, manifest, source_code, frame, max_frame_bytes).await?;
        sent += 1;
    }
    Ok(sent)
}

/// 一帧里除了分片字节之外的固定开销（帧头 JSON + 标记 + 分片正文信封）的上界。
const FRAME_ENVELOPE_MARGIN: usize = 8 * 1024;

/// 读分片文件 → 逐行解析成 `Value`（组正文用）+ 重新规范序列化一遍（复核用）。
fn canonicalize_shard(
    path: &Path,
    data: &[u8],
) -> Result<(Vec<serde_json::Value>, Vec<u8>), String> {
    let mut lines = Vec::new();
    let mut canonical = Vec::with_capacity(data.len());
    for line in data.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
        let value: serde_json::Value = serde_json::from_slice(line)
            .map_err(|err| format!("分片 {} 的行不是 JSON: {err}", path.display()))?;
        let text = serde_json::to_string(&value)
            .map_err(|err| format!("分片 {} 的行无法再序列化: {err}", path.display()))?;
        canonical.extend_from_slice(text.as_bytes());
        canonical.push(b'\n');
        lines.push(value);
    }
    Ok((lines, canonical))
}

/// 拼一个分片的正文（形状见 `wist-cost/contracts/dataplane-cost-v1/frame.schema.json`）。
fn chunk_body(
    manifest: &CostManifest,
    index: usize,
    total: usize,
    rows: u64,
    bytes: u64,
    sha256: &str,
    lines: Vec<serde_json::Value>,
) -> Result<Vec<u8>, String> {
    let range = &manifest.range;
    let body = json!({
        "schema": COST_WIRE_SCHEMA,
        "batch_id": manifest.batch_id,
        "range": {
            "source_code": range.source_code,
            "vendor": range.vendor.as_str(),
            "billing_account_uin": range.billing_account_uin,
            "cost_basis": range.cost_basis.as_str(),
            "period_start": range.period_start.to_string(),
            "period_end": range.period_end.to_string(),
        },
        "currency": manifest.currency,
        "period_source": manifest.period_source.as_str(),
        "fetched_at": manifest.fetched_at,
        "chunk": {
            "index": index,
            "total": total,
            "rows": rows,
            "bytes": bytes,
            "sha256": sha256,
        },
        "total_rows": manifest.total_rows,
        "lines": lines,
    });
    serde_json::to_vec(&body).map_err(|err| format!("分片正文序列化失败: {err}"))
}

/// 一片在飞的分片：序号、总数、行数与已经组好的正文。
struct OutgoingFrame {
    index: usize,
    total: usize,
    rows: u64,
    body: Vec<u8>,
}

async fn publish_one(
    sink: &harvest_warp::WarpSink,
    manifest: &CostManifest,
    source_code: &str,
    frame: OutgoingFrame,
    max_frame_bytes: usize,
) -> Result<(), String> {
    let OutgoingFrame {
        index,
        total,
        rows,
        body,
    } = frame;
    let record = warp_record_with(
        COST_SYMBOL,
        &body,
        COST_WIRE_SCHEMA,
        source_code,
        &manifest.fetched_at,
        index as u64,
    )
    .map_err(|err| format!("组帧失败（分片 {index}）: {err}"))?;

    // 兜底：预检用的是分片字节，这里用**真实帧长**再判一次。
    if max_frame_bytes > 0 && record.len() > max_frame_bytes {
        return Err(format!(
            "分片 {index}/{total} 组帧后 {} 字节，超过 max_frame_bytes={max_frame_bytes}；\
             数据面会拒收整帧、这批永远凑不齐（调小 [cost].max_shard_bytes）",
            record.len()
        ));
    }

    let snapshot = CompleteSnapshot {
        snap_id: format!("{}:{index}", manifest.batch_id),
        bytes: record,
        rows,
        per_type: Default::default(),
    };
    sink.publish_snapshot(&snapshot)
        .await
        .map(|_| ())
        .map_err(|err| format!("分片 {index}/{total} 发送失败: {err}"))
}

/// 常驻：保证「上个月整月账单采一次 + 本月每天都有数据」。
///
/// 由 `run --cost` 在同一个进程里起一个 task（不是单独的子命令/容器）。
///
/// 每拍做两件事，各自幂等：
///
/// 1. **上一个自然月的整月账单**（`CHARGE`）：采到一次就不再碰（账单已经结束了）；
/// 2. **昨天那一天的按日消耗**（`CONSUMPTION`）：每天一个新范围，所以本月的数一直在长。
///
/// 为什么是「每拍问一句」而不是精确日历：这条链路要的是**收敛**，不是精确时刻。
/// 进程重启、机器宕机、月初恰好没开机，都会在下一拍自愈。
///
/// 依赖任何外部 cron 都是错的：采集器本来就是“常驻服务”，把一件自己能做到的事
/// 推给宿主调度，只会多一个会忘配、会漂移的组件。
pub async fn run_loop(config_path: PathBuf, source_path: PathBuf, interval: Option<String>) -> i32 {
    let interval = match interval.as_deref() {
        Some(text) => match crate::cli::parse_duration(text) {
            Ok(value) if !value.is_zero() => value,
            Ok(_) => {
                eprintln!("错误：--cost-interval 必须大于 0");
                return 3;
            }
            Err(message) => {
                eprintln!("{message}");
                return 3;
            }
        },
        // 6 小时：账单接口按天更新，查得比天更密没有收益；一天 4 次足够在月初几小时内收敛。
        None => std::time::Duration::from_secs(6 * 3600),
    };

    println!(
        "{}",
        json!({"command": "run", "cost_interval_secs": interval.as_secs()})
    );

    // 一次性判断「成本这侧要不要干活」。三个分支必须分开：
    //   · `[service] enabled = false`：与资产同一个本地硬开关（采集器要能被一键停住，
    //     不能资产停了、账单还在往外拉）。与 `run` 同口径：**重启生效**。
    //   · 数据源没有 `billing_account`：没配成本，直接停掉（`--cost` 就可以无条件传）。
    //   · 配置读不出来：这不是「没配」，不能静默降级成 disabled；继续循环，
    //     修好文件下一拍就能自愈（每拍会打一行错误）。
    match RoundConfig::load(&config_path, &source_path) {
        Ok(cfg) if !cfg.service.service.enabled => {
            println!(
                "{}",
                json!({"cost": "disabled", "reason": "[service] enabled = false（本地硬开关关着采集，账单也不跑）"})
            );
            return 0;
        }
        Ok(cfg) if cfg.source.billing_account.is_none() => {
            println!(
                "{}",
                json!({"cost": "disabled", "reason": "数据源没有 billing_account（未配账单账号）"})
            );
            return 0;
        }
        Ok(_) => {}
        Err(message) => {
            println!(
                "{}",
                json!({"cost": "degraded", "reason": message, "hint": "配置修好后下一拍自愈"})
            );
        }
    }

    loop {
        // 失败**不退出**：云 API 抖 / 账单还没出 / 账号没配，都会在下一拍自然重试。
        // 持续失败会在每一拍打一行，`docker logs` 里看得到；`diagnose` 负责“配置坏没坏”。
        for event in tick(&config_path, &source_path).await {
            println!("{event}");
        }

        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = crate::serve::shutdown_signal() => {
                println!("{}", json!({"command": "run", "cost": "stopped"}));
                return 0;
            }
        }
    }
}

/// 一拍：保证两个目标都已采集——
///
/// 1. **上一个自然月的整月账单**（`CHARGE`）：**只采一次**；
/// 2. **昨天那一天的按日消耗**（`CONSUMPTION`）：每天一个新范围，于是“本月”天天在更新。
///
/// 两个目标各自幂等（sentinel 按范围区分），也互不连坐：一个失败不耽误另一个。
async fn tick(config_path: &Path, source_path: &Path) -> Vec<serde_json::Value> {
    let mut events = Vec::with_capacity(2);
    for (target, month_arg, day_arg) in tick_targets(Utc::now()) {
        let event = match ensure_collected(config_path, source_path, month_arg, day_arg).await {
            Ok(mut event) => {
                if let Some(object) = event.as_object_mut() {
                    object.insert("target".to_string(), json!(target));
                }
                event
            }
            Err(message) => json!({
                "event": "cost",
                "target": target,
                "status": "failed",
                "reason": message,
            }),
        };
        events.push(event);
    }
    events
}

/// 一拍要采的两个范围（纯函数，边界好测）：上个月整月 + 昨天一天。
fn tick_targets(now: chrono::DateTime<Utc>) -> [(&'static str, Option<String>, Option<String>); 2] {
    let (month_start, _) = previous_month_range(now);
    let month = month_start.format("%Y-%m").to_string();
    let yesterday = shanghai_date(now)
        .pred_opt()
        .map(|day| day.format("%Y-%m-%d").to_string())
        .unwrap_or_default();
    [
        ("last_month", Some(month), None),
        ("yesterday", None, Some(yesterday)),
    ]
}

/// 一个范围的“已采就不再采”：标记在就跳过，不在就采一次。
async fn ensure_collected(
    config_path: &Path,
    source_path: &Path,
    month: Option<String>,
    day: Option<String>,
) -> Result<serde_json::Value, String> {
    let cfg = RoundConfig::load(config_path, source_path)?;
    // 先构造范围（缺 `billing_account` 会在这里明确报错，而不是静默什么都不做）。
    let range = build_range(&cfg, month.as_deref(), day.as_deref())?;
    let root = resolve_root(&cfg, None);
    let sentinel = sentinel_path(&root, &range);
    let label = describe_range(&range);

    if sentinel.is_file() {
        // 标记坏了：不能当“已采”、也不盲目重发（一个账期的字节不是小事）。
        return Ok(match sentinel_collected_at(&sentinel) {
            Ok(_) => json!({
                "event": "cost",
                "status": "already_collected",
                "range": label,
                "sentinel": sentinel.display().to_string(),
            }),
            Err(message) => json!({
                "event": "cost",
                "status": "sentinel_unreadable",
                "range": label,
                "sentinel": sentinel.display().to_string(),
                "reason": message,
                "hint": "人工确认后删掉该标记，下一拍就会重采",
            }),
        });
    }

    // 真正采集：复用 `cost` 子命令（同一套组帧、校验、发送语义）。
    let code = run(
        config_path.to_path_buf(),
        source_path.to_path_buf(),
        month,
        day,
        None,
    )
    .await;
    if code != 0 {
        return Err(format!("采集 {label} 失败（退出码 {code}）"));
    }

    Ok(json!({
        "event": "cost",
        "status": "collected",
        "range": label,
        "sentinel": sentinel.display().to_string(),
    }))
}

/// 日志里怎么描述一个范围：`CHARGE 2026-10-01~2026-10-31`。
fn describe_range(range: &CostRange) -> String {
    format!(
        "{} {}~{}",
        range.cost_basis.as_str(),
        range.period_start,
        range.period_end
    )
}

/// 分片根目录：显式 `--output-dir` > 数据源 `[cost].output_dir` > `<state_dir>/cost`。
fn resolve_root(cfg: &RoundConfig, output_dir: Option<&Path>) -> PathBuf {
    output_dir
        .map(Path::to_path_buf)
        .or_else(|| cfg.source.cost.output_dir.clone())
        .unwrap_or_else(|| cfg.service.service.state_dir.join("cost"))
}

/// 从命令行参数构造范围。
///
/// - `--day YYYY-MM-DD` → `CONSUMPTION`（单日）
/// - `--month YYYY-MM` → `CHARGE`（整月）
/// - 都不给 → 上一个自然月的 `CHARGE`（账单日是月初，默认行为应当是「结算上个月」）
fn build_range(
    cfg: &RoundConfig,
    month: Option<&str>,
    day: Option<&str>,
) -> Result<CostRange, String> {
    if month.is_some() && day.is_some() {
        return Err("--month 与 --day 互斥（两个口径是不同范围，不能混）".to_string());
    }
    let billing_account_uin = billing_account_uin(cfg)?;
    let (cost_basis, period_start, period_end) = match (month, day) {
        (Some(month), None) => {
            let start = parse_month_start(month)?;
            let end = NaiveDate::from_ymd_opt(start.year(), start.month(), days_in_month(start))
                .ok_or_else(|| format!("{month} 的月末日不可用"))?;
            (CostBasis::Charge, start, end)
        }
        (None, Some(day)) => {
            let date = NaiveDate::parse_from_str(day, "%Y-%m-%d")
                .map_err(|err| format!("--day 必须是 YYYY-MM-DD: {err}"))?;
            (CostBasis::Consumption, date, date)
        }
        (None, None) => {
            // **按北京时间**算「上个月」：默认值就是给「月初结算上个月」用的，
            // 而 UTC 在月初 00:00–08:00 还停在上个月末，会把默认账期又退一个月。
            let (start, end) = previous_month_range(Utc::now());
            (CostBasis::Charge, start, end)
        }
        (Some(_), Some(_)) => unreachable!("已在上面拦掉"),
    };

    let range = CostRange {
        source_code: cfg.source.source_code.clone(),
        vendor: cfg.source.vendor(),
        billing_account_uin,
        cost_basis,
        period_start,
        period_end,
    };
    range.validate().map_err(|err| err.to_string())?;
    Ok(range)
}

/// 账单口径是账号键（腾讯云 UIN、阿里云 AccountId），这里取后段。
fn billing_account_uin(cfg: &RoundConfig) -> Result<String, String> {
    // 数据源里显式写了就用它（联调 / 代客采集时账号键与凭据可能不同）。
    if let Some(uin) = &cfg.source.billing_account {
        return Ok(uin.clone());
    }
    Err(
        "数据源没有 `billing_account`：账单接口按账号记账（腾讯云是 UIN，阿里云是账号 ID），\
         不能从凭据里猜。请在 sources.d/<source>.toml 里写上 `billing_account = \"1000...\"`"
            .to_string(),
    )
}

fn parse_month_start(month: &str) -> Result<NaiveDate, String> {
    NaiveDate::parse_from_str(&format!("{month}-01"), "%Y-%m-%d")
        .map_err(|err| format!("--month 必须是 YYYY-MM: {err}"))
}

/// 「上一个自然月」，按 Asia/Shanghai 挂钟时间算。
///
/// 用 UTC 算会在月初 00:00–08:00 CST 错一个月（那时 UTC 还是上个月末）。
fn previous_month_range(now: chrono::DateTime<Utc>) -> (NaiveDate, NaiveDate) {
    let today = shanghai_date(now);
    let (year, month) = if today.month() == 1 {
        (today.year() - 1, 12)
    } else {
        (today.year(), today.month() - 1)
    };
    let start = NaiveDate::from_ymd_opt(year, month, 1).expect("上个月首日必然存在");
    let end =
        NaiveDate::from_ymd_opt(year, month, days_in_month(start)).expect("上个月末日必然存在");
    (start, end)
}

/// 北京时间的「今天」。账期与“昨天”都按这个挂钟算（站点的 TZ 也是 Asia/Shanghai）。
fn shanghai_date(now: chrono::DateTime<Utc>) -> NaiveDate {
    let offset = FixedOffset::east_opt(8 * 3600).expect("+08:00 是合法偏移");
    now.with_timezone(&offset).date_naive()
}

fn days_in_month(start: NaiveDate) -> u32 {
    let (year, month) = (start.year(), start.month());
    let next = if month == 12 {
        NaiveDate::from_ymd_opt(year + 1, 1, 1)
    } else {
        NaiveDate::from_ymd_opt(year, month + 1, 1)
    }
    .expect("下个月一定存在");
    next.pred_opt().expect("每月首日都有前一天").day()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn month_option_is_charge_basis_covering_the_whole_month() {
        let start = parse_month_start("2026-10").unwrap();
        assert_eq!(start, NaiveDate::from_ymd_opt(2026, 10, 1).unwrap());
        assert_eq!(days_in_month(start), 31);
        assert_eq!(
            days_in_month(NaiveDate::from_ymd_opt(2026, 2, 1).unwrap()),
            28
        );
        assert_eq!(
            days_in_month(NaiveDate::from_ymd_opt(2028, 2, 1).unwrap()),
            29
        );
    }

    #[test]
    fn a_malformed_month_is_rejected() {
        assert!(parse_month_start("2026-13").is_err());
        assert!(parse_month_start("202610").is_err());
    }

    #[test]
    fn default_month_follows_the_shanghai_wall_clock() {
        let at = |text: &str| {
            chrono::DateTime::parse_from_rfc3339(text)
                .unwrap()
                .with_timezone(&Utc)
        };
        // UTC 还是 10-31 23:30，北京时间已经是 11-01 07:30：上个月应当是 10 月。
        let (start, end) = previous_month_range(at("2026-10-31T23:30:00Z"));
        assert_eq!(start, NaiveDate::from_ymd_opt(2026, 10, 1).unwrap());
        assert_eq!(end, NaiveDate::from_ymd_opt(2026, 10, 31).unwrap());

        // 跨年：北京时间 2026-01-01 01:00 → 上个月是 2025-12。
        let (start, end) = previous_month_range(at("2025-12-31T17:00:00Z"));
        assert_eq!(start, NaiveDate::from_ymd_opt(2025, 12, 1).unwrap());
        assert_eq!(end, NaiveDate::from_ymd_opt(2025, 12, 31).unwrap());
    }

    #[test]
    fn tick_targets_last_month_once_plus_yesterday_every_day() {
        let at = |text: &str| {
            chrono::DateTime::parse_from_rfc3339(text)
                .unwrap()
                .with_timezone(&Utc)
        };

        // 北京时间 11-01 00:30：上个月是 10 月，昨天是 10-31。
        let [last_month, yesterday] = tick_targets(at("2026-10-31T16:30:00Z"));
        assert_eq!(last_month.0, "last_month");
        assert_eq!(last_month.1.as_deref(), Some("2026-10"));
        assert_eq!(last_month.2, None);
        assert_eq!(yesterday.0, "yesterday");
        assert_eq!(yesterday.1, None);
        assert_eq!(yesterday.2.as_deref(), Some("2026-10-31"));

        // 北京时间 11-20 00:30：本月天天采，昨天是 11-19。
        let [last_month, yesterday] = tick_targets(at("2026-11-19T16:30:00Z"));
        assert_eq!(last_month.1.as_deref(), Some("2026-10"));
        assert_eq!(yesterday.2.as_deref(), Some("2026-11-19"));

        // 跨年：北京时间 2026-01-01 00:10 → 上个月 2025-12，昨天 2025-12-31。
        let [last_month, yesterday] = tick_targets(at("2025-12-31T16:10:00Z"));
        assert_eq!(last_month.1.as_deref(), Some("2025-12"));
        assert_eq!(yesterday.2.as_deref(), Some("2025-12-31"));
    }

    #[test]
    fn sentinel_records_the_batch_so_ops_can_correlate_it() {
        let dir = tempfile::tempdir().unwrap();
        let range = CostRange {
            source_code: "aliyun-prod".to_string(),
            vendor: harvest_core::model::Vendor::Aliyun,
            billing_account_uin: "1726085222517621".to_string(),
            cost_basis: CostBasis::Charge,
            period_start: "2026-10-01".parse().unwrap(),
            period_end: "2026-10-31".parse().unwrap(),
        };
        let path = write_sentinel(dir.path(), &range, "aliyun-prod:cost-demo", 2, 2, 7).unwrap();
        let doc: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(doc["batch_id"], json!("aliyun-prod:cost-demo"));
        assert_eq!(doc["frames"], json!(2));
        assert_eq!(doc["shards"], json!(2));
        assert_eq!(doc["rows"], json!(7));
        // 写进去的 collected_at 必须能被读标记的逻辑解回来。
        let collected = sentinel_collected_at(&path).unwrap();
        assert!((Utc::now() - collected).num_seconds().abs() < 60);
    }
}

#[cfg(test)]
mod frame_tests {
    use super::*;
    use harvest_core::config::SinkSettings;
    use harvest_core::cost::CostShard;
    use harvest_core::model::Vendor;

    fn manifest(shards: Vec<CostShard>, total_rows: u64) -> CostManifest {
        CostManifest {
            schema: COST_MANIFEST_SCHEMA.to_string(),
            batch_id: "aliyun-prod:cost-demo".to_string(),
            range: CostRange {
                source_code: "aliyun-prod".to_string(),
                vendor: Vendor::Aliyun,
                billing_account_uin: "1726085222517621".to_string(),
                cost_basis: CostBasis::Charge,
                period_start: "2026-10-01".parse().unwrap(),
                period_end: "2026-10-31".parse().unwrap(),
            },
            currency: "CNY".to_string(),
            period_source: PeriodSource::CloudApi,
            fetched_at: "2026-11-01T03:12:45+08:00".to_string(),
            request_ids: Vec::new(),
            shards,
            total_rows,
        }
    }

    #[tokio::test]
    async fn send_batch_emits_cbill_frames_with_contiguous_indexes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut frames = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                frames.push(
                    harvest_warp::frame::read_frame(&mut stream, 1 << 20)
                        .await
                        .unwrap(),
                );
            }
            frames
        });

        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&staging).unwrap();
        let line_a = br#"{"a":1,"b":"x"}"#;
        let line_b = br#"{"a":2,"b":"y"}"#;
        std::fs::write(
            staging.join("0001.ndjson"),
            [line_a.as_slice(), b"\n"].concat(),
        )
        .unwrap();
        std::fs::write(
            staging.join("0002.ndjson"),
            [line_b.as_slice(), b"\n"].concat(),
        )
        .unwrap();

        let shards = vec![
            CostShard {
                id: "0001".to_string(),
                rows: 1,
                sha256: sha256_hex(&[line_a.as_slice(), b"\n"].concat()),
                bytes: (line_a.len() + 1) as u64,
            },
            CostShard {
                id: "0002".to_string(),
                rows: 1,
                sha256: sha256_hex(&[line_b.as_slice(), b"\n"].concat()),
                bytes: (line_b.len() + 1) as u64,
            },
        ];
        let manifest = manifest(shards, 2);

        let settings = SinkSettings {
            endpoint: addr.to_string(),
            allow_plaintext: true,
            ..Default::default()
        };
        let sink = harvest_warp::WarpSink::from_settings(&settings).unwrap();

        let sent = send_batch(&sink, &staging, &manifest, "aliyun-prod", 1 << 20)
            .await
            .expect("发送应成功");
        assert_eq!(sent, 2);

        let frames = server.await.unwrap();
        assert_eq!(frames.len(), 2);
        for (i, frame) in frames.iter().enumerate() {
            let text = String::from_utf8_lossy(frame);
            assert!(text.contains(" CBILL: "), "第 {i} 帧没有成本标记");
            assert!(!text.contains(" DSNAP: "), "第 {i} 帧串到资产通道了");
            let (head, body) = text.split_once(" CBILL: ").unwrap();
            let head: serde_json::Value = serde_json::from_str(head).unwrap();
            assert_eq!(head["schema"], json!(COST_WIRE_SCHEMA));
            assert_eq!(head["agent"], json!("aliyun-prod"));
            assert_eq!(head["ts"], json!("2026-11-01T03:12:45+08:00"));
            assert_eq!(head["seq"], json!(i + 1));

            let body: serde_json::Value = serde_json::from_str(body).unwrap();
            assert_eq!(body["chunk"]["index"], json!(i + 1));
            assert_eq!(body["chunk"]["total"], json!(2));
            assert_eq!(body["chunk"]["rows"], json!(1));
            assert_eq!(body["total_rows"], json!(2));
            assert_eq!(body["range"]["vendor"], json!("ALIYUN"));
            assert_eq!(body["lines"].as_array().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn send_batch_verifies_locally_before_opening_a_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&staging).unwrap();

        let line = br#"{"a":1,"b":"x"}"#;
        let body = [line.as_slice(), b"\n"].concat();
        std::fs::write(staging.join("0001.ndjson"), &body).unwrap();

        let settings = SinkSettings {
            endpoint: addr.to_string(),
            allow_plaintext: true,
            ..Default::default()
        };
        let sink = harvest_warp::WarpSink::from_settings(&settings).unwrap();
        let shard = |sha: String, rows: u64| CostShard {
            id: "0001".to_string(),
            rows,
            sha256: sha,
            bytes: body.len() as u64,
        };

        // 1) 摘要对不上（落盘字节被动过 / 以后 writer 改了口径）。
        let wrong_sha = manifest(vec![shard("0".repeat(64), 1)], 1);
        let err = send_batch(&sink, &staging, &wrong_sha, "aliyun-prod", 1 << 20)
            .await
            .unwrap_err();
        assert!(err.contains("sha256"), "{err}");

        // 2) 行数对不上（manifest 与分片不一致）。
        let wrong_rows = manifest(vec![shard(sha256_hex(&body), 2)], 2);
        let err = send_batch(&sink, &staging, &wrong_rows, "aliyun-prod", 1 << 20)
            .await
            .unwrap_err();
        assert!(err.contains("行数"), "{err}");

        // 3) 帧长超上限：预检就拦，不能等“前 N-1 片已发出”。
        let oversize = manifest(vec![shard(sha256_hex(&body), 1)], 1);
        let err = send_batch(&sink, &staging, &oversize, "aliyun-prod", 64)
            .await
            .unwrap_err();
        assert!(err.contains("max_frame_bytes"), "{err}");

        // 三次都在本地就失败，对端一次连接都不该收到。
        assert!(
            tokio::time::timeout(Duration::from_millis(200), listener.accept())
                .await
                .is_err(),
            "本地校验失败时不该建立连接（否则前几片已经发出去了）"
        );
    }

    #[test]
    fn an_empty_charge_still_reports_one_frame() {
        // 空账期也要发（rows=0），否则下游分不清“没采”和“确实是 0 元”。
        let manifest = manifest(Vec::new(), 0);
        let body = chunk_body(&manifest, 1, 1, 0, 0, EMPTY_SHA256, Vec::new()).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["chunk"]["rows"], json!(0));
        assert_eq!(value["chunk"]["total"], json!(1));
        assert_eq!(value["total_rows"], json!(0));
        assert_eq!(value["chunk"]["sha256"], json!(EMPTY_SHA256));
    }

    #[test]
    fn sentinel_path_is_keyed_by_the_range() {
        let manifest = manifest(Vec::new(), 0);
        let path = sentinel_path(Path::new("/tmp/x"), &manifest.range);
        assert!(
            path.ends_with(Path::new("sent/ALIYUN/CHARGE/2026-10-01_2026-10-31.json")),
            "{path:?}"
        );
    }
}
