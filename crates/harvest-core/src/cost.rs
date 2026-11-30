//! 成本链路：账单明细 → 规范 NDJSON 分片（契约 `harvest-cost-v1` / `dataplane-cost-v1`，
//! 权威定义在 `wist-cost` 仓）。
//!
//! 成本**不进 atlas**：账单是事实表，O(资源×天×18 个月)，需要按范围替换与月聚合，
//! 跟拓扑的对象/边是两套保留策略。但它**和资产共用同一条数据面传输**，只是用自己的
//! 帧标记 ` CBILL: `（资产是 ` DSNAP: `），由数据面按 `log_type` 路由到计算区的 `wist-cost`。
//!
//! 这里只做两件事：
//!
//! 1. 把账单一行的标准化形状（[`CostDetail`]）写成**规范** NDJSON 分片
//!    （键字母序、紧凑、行尾 `\n` —— 接收端要按同一口径重算 sha256，差一个字节都拒）；
//! 2. 产出 manifest：声明每片的 `sha256` / 行数 / 字节数，作为一次发送的完整性凭据。
//!
//! **分片不可变**：补采 = 新 `batch_id` + 新分片。同一批的字节不允许变，`sha256` 就是它的身份。
//!
//! 三条不可协商的规则（契约 §2）在这里落地：
//! - 金额是十进制字符串，`null`（未知）与 `"0"`（确认为零）不可互换，退款为负；
//! - 消费方只认 `sha256`、`bytes` 与行数，且三者必须对**同一段字节**成立；
//! - `CONSUMPTION`（按日）与 `CHARGE`（按月）分范围，**不相加**。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::HarvestError;
use crate::model::Vendor;

/// 明细行的 schema（契约常量，改了就是改契约）。
pub const COST_DETAIL_SCHEMA: &str = "wist.harvest.cost.detail.v1";
/// manifest 的 schema。
pub const COST_MANIFEST_SCHEMA: &str = "wist.harvest.cost.manifest.v1";
/// 单分片默认行数。跟 `wist-cost` 的 `MAX_RANGE_ROWS`（30 万）同一个量级思路：
/// 分片够大（少对象、少请求），又不至于大到一次读不进内存。
pub const DEFAULT_ROWS_PER_SHARD: u64 = 20_000;

/// 单分片默认字节上限：**行数到不了的时候靠它兜底**。
///
/// 为什么必须有这一个：每行都带 `raw`（云端账单 Item 原文），实测约 1–1.5 KB
/// （带齐标签/组件的更长）。2 万行就是 20–30 MB，而数据面单帧上限是 32 MB
/// （`service.max_frame_bytes`）——行数到不了上限时，字节会先到。
/// 超了整帧被拒、这批永远凑不齐。16 MiB 给帧头和 JSON 信封留足余量。
pub const DEFAULT_MAX_SHARD_BYTES: usize = 16 * 1024 * 1024;

/// 单个范围（一批账单）的默认字节上限：128 MiB。
///
/// 为什么要与接收端对齐：`wist-cost` 要把一批的**所有**分片收齐才能入账，它在收字节
/// 有上限（`--max-pending-bytes`，默认 256 MiB）。生产端必须留出余量：
/// **`max_range_bytes` < `--max-pending-bytes`**。
/// 超限在抓取期就报错（一帧都不发），而不是传了几十 MB 后永远卡在 503。
pub const DEFAULT_MAX_RANGE_BYTES: u64 = 128 * 1024 * 1024;

/// 一个范围最多多少行（`wist-cost` `MAX_RANGE_ROWS` 的同一上限）。
pub const MAX_RANGE_ROWS: u64 = 300_000;

/// 一段字节的 sha256（小写十六进制）。
///
/// 生产端（这里）与接收端（`wist-cost`）必须对**同一段字节**算摘要，
/// 所以这个函数只接受字节，不接受结构体 —— 序列化口径不在这层决定。
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// 计费口径。两个口径**分范围、分批次**，永不相加。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CostBasis {
    /// 按日消耗（`period_start == period_end`）。
    #[serde(rename = "CONSUMPTION")]
    Consumption,
    /// 整月账单（`period_start` 为该月首日，`period_end` 为该月末日）。
    #[serde(rename = "CHARGE")]
    Charge,
}

impl CostBasis {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Consumption => "CONSUMPTION",
            Self::Charge => "CHARGE",
        }
    }
}

/// `period_source`：重采（`cloud_api`）与迁移（`legacy_import`）的口径差异。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeriodSource {
    #[serde(rename = "cloud_api")]
    CloudApi,
    #[serde(rename = "legacy_import")]
    LegacyImport,
}

impl PeriodSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CloudApi => "cloud_api",
            Self::LegacyImport => "legacy_import",
        }
    }
}

/// 范围身份：六元组唯一确定一个范围（契约 §3）。
///
/// 同一六元组重复发布 = **替换**，不是累加 —— 这是下游「金额不可能翻倍」的依据。
///
/// 不含客户：一份账单属于哪个客户由 `wist-cost` 侧用 `billing_account_uin` 映射。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostRange {
    pub source_code: String,
    pub vendor: Vendor,
    pub billing_account_uin: String,
    pub cost_basis: CostBasis,
    pub period_start: NaiveDate,
    pub period_end: NaiveDate,
}

impl CostRange {
    /// 自洽校验：两种口径对 `period_start` / `period_end` 的关系不同。
    pub fn validate(&self) -> Result<(), HarvestError> {
        if self.source_code.trim().is_empty() {
            return Err(self.invalid("source_code 不能为空"));
        }
        if self.billing_account_uin.trim().is_empty() {
            return Err(self.invalid("billing_account_uin 不能为空"));
        }
        if self.period_end < self.period_start {
            return Err(self.invalid("period_end 早于 period_start"));
        }
        match self.cost_basis {
            CostBasis::Consumption => {
                if self.period_start != self.period_end {
                    return Err(self.invalid("CONSUMPTION 的 period_start 必须等于 period_end"));
                }
            }
            CostBasis::Charge => {
                let first = self.period_start.day();
                let last = self.period_end.day();
                let same_month = self.period_start.year() == self.period_end.year()
                    && self.period_start.month() == self.period_end.month();
                if first != 1 || !same_month {
                    return Err(self.invalid("CHARGE 的 period_start 必须是该月首日"));
                }
                let expect_end = self.period_start.succ_opt();
                let _ = expect_end;
                if last != days_in_month(self.period_start) {
                    return Err(self.invalid("CHARGE 的 period_end 必须是该月末日"));
                }
            }
        }
        Ok(())
    }

    /// 账期月份（`2026-10`），落对象键与 `bill_month` 都用它。
    pub fn month_label(&self) -> String {
        self.period_start.format("%Y-%m").to_string()
    }

    /// 对象键前缀（与 `wist-cost` 的 `ShardKeyLayout::DESIGN_TEMPLATE` 逐字一致）。
    ///
    /// `cost/{vendor}/{cost_basis}/{year}/{month}/{shard_id}.ndjson`
    pub fn object_prefix(&self) -> String {
        format!(
            "cost/{}/{}/{}/{}",
            self.vendor.as_str(),
            self.cost_basis.as_str(),
            self.period_start.format("%Y"),
            self.period_start.format("%m"),
        )
    }

    fn invalid(&self, detail: impl Into<String>) -> HarvestError {
        HarvestError::new(crate::error::ErrorClass::Other, detail.into())
    }
}

fn days_in_month(date: NaiveDate) -> u32 {
    let (year, month) = (date.year(), date.month());
    let next = if month == 12 {
        NaiveDate::from_ymd_opt(year + 1, 1, 1)
    } else {
        NaiveDate::from_ymd_opt(year, month + 1, 1)
    }
    .expect("下个月一定存在");
    next.pred_opt().expect("每个月第一天都有前一天").day()
}

use chrono::Datelike;

/// 账单一行的**标准化**形状（契约 `detail.schema.json`）。
///
/// 只留标准化字段 + `components` 原文 + `raw` 原文：
/// 标准化字段给下游做聚合与匹配，`raw` 保证「以后想加字段不用回去重采」。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostDetail {
    pub schema: String,
    /// `CONSUMPTION` 取查询日；`CHARGE` 取北京时间 `PayTime` 的日期。
    pub cost_date: String,
    pub bill_month: String,
    pub business_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub business_code_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub product_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub product_code_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<String>,
    /// `business_code + ':' + resource_id`；`resource_id` 缺失时为 `...:UNALLOCATED`。
    pub resource_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payer_uin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_uin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pay_mode_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_type_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pay_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_begin_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_end_time: Option<String>,
    /// 云端明细主键（`Id`）：**同一条扣费事件的重采去重键**。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_detail_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bill_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    pub currency: String,
    pub real_cost: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cash_amount: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voucher_amount: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incentive_amount: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_amount: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub components: Vec<serde_json::Value>,
    pub raw: serde_json::Value,
}

/// `resource_key` 的统一拼法：没有 `resource_id` 时也必须有一个稳定键，
/// 否则「未归集的费用」在下游无处可挂 —— 而它恰好是成本治理里最有价值的那部分。
pub fn resource_key(business_code: &str, resource_id: Option<&str>) -> String {
    match resource_id.map(str::trim).filter(|id| !id.is_empty()) {
        Some(id) => format!("{business_code}:{id}"),
        None => format!("{business_code}:UNALLOCATED"),
    }
}

/// 定标十进制累加器：金额一律按字符串进出，**全程不碰浮点**。
///
/// 云侧给 8 位小数，契约允许 18 位；这里统一按 18 位定标累加（`i128` 容得下
/// 10 亿元 × 1e18 这种量级）。`None` 与 `"0"` 严格区分：全是未知才输出 `null`，
/// 只要有一个分量是 0 就要输出 `"0"`。
#[derive(Debug, Clone, Copy, Default)]
pub struct DecimalSum {
    scaled: i128,
    /// 是否出现过任何非 `null` 的分量。
    known: bool,
}

const SCALE: i128 = 1_000_000_000_000_000_000; // 1e18
const SCALE_DIGITS: usize = 18;

impl DecimalSum {
    /// 累加一个金额分量。
    ///
    /// **解析失败必须报错，不能归零**：`"0"` 在契约里表示「确认为零」，`null` 才是未知。
    /// 把一只读不出来的金额当 0，会让账单少钱且无从发现 —— 这是钱链路上最坏的一种错。
    pub fn add(&mut self, value: Option<&str>) -> Result<(), HarvestError> {
        let Some(raw) = value.map(str::trim).filter(|v| !v.is_empty()) else {
            return Ok(());
        };
        let scaled = parse_scaled(raw)?;
        self.scaled = self
            .scaled
            .checked_add(scaled)
            .ok_or_else(|| HarvestError::data_format(format!("金额累加溢出 18 位定标：{raw}")))?;
        self.known = true;
        Ok(())
    }

    /// 输出契约要求的十进制字符串：`18` 位定标 → 去尾零；未知则 `None`。
    pub fn finish(self) -> Option<String> {
        if !self.known {
            return None;
        }
        Some(format_scaled(self.scaled))
    }
}

fn parse_scaled(raw: &str) -> Result<i128, HarvestError> {
    let (negative, body) = match raw.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, raw),
    };
    let (int_part, frac_part) = match body.split_once('.') {
        Some((int_part, frac)) => (int_part, frac),
        None => (body, ""),
    };
    // 只接受纯十进制：出现 `+`、科学计数法、千分位、全角字符等一律报错，
    // 而不是悄悄当成 0（宁可这轮不出，也不能出错的数）。
    if !int_part.chars().all(|c| c.is_ascii_digit())
        || !frac_part.chars().all(|c| c.is_ascii_digit())
    {
        return Err(HarvestError::data_format(format!(
            "金额不是十进制字符串: {raw}"
        )));
    }
    // 超过 18 位小数就截断（云侧目前 8 位；截断比 panic 更安全，且不会放大金额）。
    let frac: String = frac_part.chars().take(SCALE_DIGITS).collect();
    let mut digits = String::with_capacity(int_part.len() + SCALE_DIGITS);
    digits.push_str(if int_part.is_empty() { "0" } else { int_part });
    digits.push_str(&frac);
    digits.extend(std::iter::repeat_n('0', SCALE_DIGITS - frac.len()));
    let value: i128 = digits
        .parse()
        .map_err(|_| HarvestError::data_format(format!("金额超出 18 位定标可表示的范围: {raw}")))?;
    Ok(if negative { -value } else { value })
}

fn format_scaled(scaled: i128) -> String {
    let negative = scaled < 0;
    let abs = scaled.unsigned_abs();
    let divisor = SCALE as u128;
    let int_part = abs / divisor;
    let frac_part = abs % divisor;
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    out.push_str(&int_part.to_string());
    if frac_part != 0 {
        let frac = format!("{frac_part:018}");
        out.push('.');
        out.push_str(frac.trim_end_matches('0'));
    }
    out
}

/// manifest 里的一条分片记录（契约 `shard`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostShard {
    /// 四位序号（`0001` 起），拼进对象键。
    pub id: String,
    pub rows: u64,
    /// 分片文件字节的 sha256，小写十六进制。
    pub sha256: String,
    pub bytes: u64,
}

/// 一个范围的清单（契约 `manifest.schema.json`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostManifest {
    pub schema: String,
    /// 形如 `{source_code}:cost-{UTC yyyyMMddTHHmmssZ}`。
    pub batch_id: String,
    pub range: CostRange,
    pub currency: String,
    pub period_source: PeriodSource,
    pub fetched_at: String,
    /// 云 API `RequestId`，排障用（契约 §1 可选字段）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub request_ids: Vec<String>,
    pub shards: Vec<CostShard>,
    pub total_rows: u64,
}

/// 分片写入器：边抓边落盘，内存里只留一个分片的缓冲。
///
/// 为什么传 callback 而不是返回 `Vec`：一个月的账单行数是「资源数 × 账单项数」量级
/// （月粒度下同一资源一个月一行），大账号也能上万行；18 个月回填还会翻十倍。
/// 全收进内存再写会把「采得下」变成「记得下」的问题。
pub struct CostShardWriter {
    root: PathBuf,
    range: CostRange,
    currency: String,
    period_source: PeriodSource,
    fetched_at: String,
    batch_id: String,
    request_ids: Vec<String>,
    rows_per_shard: u64,
    /// 单分片字节上限（到量即切，不等行数）。
    max_shard_bytes: usize,
    /// 整个范围的字节上限（含已落盘的全部分片），超了一帧也不发。
    max_range_bytes: u64,
    /// 本范围已落盘分片的字节合计。
    range_bytes: u64,
    /// 缓冲的不是结构体而是**已序列化好的规范行**：`push` 时就定型，
    /// 这样切分可以按真实字节数判断，也保证「写进文件的就是发出去的」。
    buffer: Vec<Vec<u8>>,
    buffer_bytes: usize,
    shards: Vec<CostShard>,
    total_rows: u64,
    /// 数据面直发用：收尾后把暂存目录留给调用方，Drop 不删。
    keep_staging: bool,
}

impl CostShardWriter {
    pub fn new(
        root: impl Into<PathBuf>,
        range: CostRange,
        currency: impl Into<String>,
        period_source: PeriodSource,
        fetched_at: impl Into<String>,
        batch_id: impl Into<String>,
    ) -> Self {
        Self {
            root: root.into(),
            range,
            currency: currency.into(),
            period_source,
            fetched_at: fetched_at.into(),
            batch_id: batch_id.into(),
            request_ids: Vec::new(),
            rows_per_shard: DEFAULT_ROWS_PER_SHARD,
            max_shard_bytes: DEFAULT_MAX_SHARD_BYTES,
            max_range_bytes: DEFAULT_MAX_RANGE_BYTES,
            range_bytes: 0,
            buffer: Vec::new(),
            buffer_bytes: 0,
            shards: Vec::new(),
            total_rows: 0,
            keep_staging: false,
        }
    }

    /// 云 API 的 `RequestId`，写进 manifest 供排障（不含凭据）。
    pub fn set_request_ids(&mut self, request_ids: Vec<String>) {
        self.request_ids = request_ids;
    }

    /// 本轮写入的**暂存目录**：分片先落这里，成功后才搬进最终对象键。
    ///
    /// 为什么必须暂存：最终键不含 `batch_id`（契约 §1 的布局），重采同一范围就是
    /// **覆写已发布的字节**。如果在抓取中途失败，旧 manifest 会指着一批新字节，
    /// 消费方 sha256 校验直接整批拒收。暂存把「失败」和「已发布」彻底隔开。
    ///
    /// 目录名带 batch_id，避免两次并发采集互相踩。
    fn staging_dir(&self) -> PathBuf {
        self.root.join(self.range.object_prefix()).join(format!(
            ".staging-{}",
            crate::scope::sanitize(&self.batch_id)
        ))
    }

    // 没有正常收尾就退出（抓取失败/超限/进程内放弃）时，暂存目录里是**从未发布**的字节，
    // 留着只会占盘并让下次排障多一份干扰。`finish` 成功时目录已经空了，这里是空操作。
    // 注意：暂存目录就在范围目录下（同一文件系统），`rename` 不会跨设备。

    pub fn with_rows_per_shard(mut self, rows: u64) -> Self {
        self.rows_per_shard = rows.max(1);
        self
    }

    /// 单分片字节上限。`0` 视为不限制（只按行数切），**不推荐**：数据面有帧上限。
    pub fn with_max_shard_bytes(mut self, bytes: usize) -> Self {
        self.max_shard_bytes = bytes;
        self
    }

    /// 整个范围的字节上限。`0` 视为不限制，**不推荐**：接收端有在收上限。
    pub fn with_max_range_bytes(mut self, bytes: u64) -> Self {
        self.max_range_bytes = bytes;
        self
    }

    /// 收一行。缓冲到「行数上限」或「字节上限」就落一片。
    ///
    /// 行在这里就序列化成规范 JSON（键字母序、紧凑、带 `\n`）：`sha256`/`bytes`
    /// 稍后就是对这段字节算的，所以「写进文件」「算摘要」「发出去」永远是同一份字节。
    pub fn push(&mut self, detail: CostDetail) -> Result<(), HarvestError> {
        let value = serde_json::to_value(&detail)
            .map_err(|err| HarvestError::data_format(format!("分片行归一化失败: {err}")))?;
        let text = serde_json::to_string(&value)
            .map_err(|err| HarvestError::data_format(format!("分片行序列化失败: {err}")))?;
        let mut line = text.into_bytes();
        line.push(b'\n');

        self.total_rows += 1;
        if self.total_rows > MAX_RANGE_ROWS {
            return Err(HarvestError::new(
                crate::error::ErrorClass::Other,
                format!(
                    "范围 {} 超过 {MAX_RANGE_ROWS} 行上限（契约 §5.5：超限应转对象存储导出，不截断）",
                    self.range.month_label()
                ),
            ));
        }
        self.buffer_bytes = self.buffer_bytes.saturating_add(line.len());
        self.buffer.push(line);
        let over_bytes = self.max_shard_bytes > 0 && self.buffer_bytes >= self.max_shard_bytes;
        if self.buffer.len() as u64 >= self.rows_per_shard || over_bytes {
            self.flush_shard()?;
        }
        Ok(())
    }

    fn flush_shard(&mut self) -> Result<(), HarvestError> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let id = format!("{:04}", self.shards.len() + 1);
        let mut bytes = Vec::with_capacity(self.buffer_bytes);
        for line in &self.buffer {
            bytes.extend_from_slice(line);
        }
        let dir = self.staging_dir();
        std::fs::create_dir_all(&dir).map_err(|err| {
            HarvestError::new(
                crate::error::ErrorClass::Other,
                format!("建分片暂存目录 {}: {err}", dir.display()),
            )
        })?;
        let path = dir.join(format!("{id}.ndjson"));
        let next_range_bytes = self.range_bytes.saturating_add(bytes.len() as u64);
        if self.max_range_bytes > 0 && next_range_bytes > self.max_range_bytes {
            return Err(HarvestError::new(
                crate::error::ErrorClass::Other,
                format!(
                    "范围 {} 要写到 {} 字节，超过 max_range_bytes = {}（接收端要在收整批才能入账，\
                     整批收不齐就会永远卡住）。请调大接收端 `--max-pending-bytes` 与本上限，\
                     或把该账号转对象存储导出",
                    self.range.month_label(),
                    next_range_bytes,
                    self.max_range_bytes
                ),
            ));
        }
        std::fs::write(&path, &bytes).map_err(|err| {
            HarvestError::new(
                crate::error::ErrorClass::Other,
                format!("写分片 {}: {err}", path.display()),
            )
        })?;
        self.shards.push(CostShard {
            id,
            rows: self.buffer.len() as u64,
            sha256: sha256_hex(&bytes),
            bytes: bytes.len() as u64,
        });
        self.range_bytes = next_range_bytes;
        self.buffer.clear();
        self.buffer_bytes = 0;
        Ok(())
    }

    /// 组装清单（`finish` / `finish_staged` 共用同一形状）。
    fn build_manifest(&self) -> CostManifest {
        CostManifest {
            schema: COST_MANIFEST_SCHEMA.to_string(),
            batch_id: self.batch_id.clone(),
            range: self.range.clone(),
            currency: self.currency.clone(),
            period_source: self.period_source,
            fetched_at: self.fetched_at.clone(),
            request_ids: self.request_ids.clone(),
            shards: self.shards.clone(),
            total_rows: self.total_rows,
        }
    }

    /// 收尾但**不发布到对象键**：分片留在暂存目录，由调用方逐片读出发帧。
    ///
    /// **这是生产出口**（成本走数据面）。发送成功后调用方自行删目录；失败就留着排障
    /// （下一次采集是新 `batch_id`，不会误读旧目录）。
    pub fn finish_staged(mut self) -> Result<(PathBuf, CostManifest), HarvestError> {
        self.flush_shard()?;
        let manifest = self.build_manifest();
        let dir = self.staging_dir();
        self.keep_staging = true;
        Ok((dir, manifest))
    }

    /// 收尾并**发布到本地对象目录**（`<root>/.../manifest.json` + 分片 rename）。
    ///
    /// 数据面直发之前的主干，现在只留作**离线回放 / 手工兜底**（把一批账单先落到本地，
    /// 再用 `wist-cost ingest --manifest` 补入账）。生产链路不走这里，别再往它上面加逻辑。
    pub fn finish(mut self) -> Result<(PathBuf, CostManifest), HarvestError> {
        self.flush_shard()?;
        let manifest = CostManifest {
            schema: COST_MANIFEST_SCHEMA.to_string(),
            batch_id: self.batch_id.clone(),
            range: self.range.clone(),
            currency: self.currency.clone(),
            period_source: self.period_source,
            fetched_at: self.fetched_at.clone(),
            request_ids: self.request_ids.clone(),
            shards: self.shards.clone(),
            total_rows: self.total_rows,
        };

        let object_dir = self.root.join(self.range.object_prefix());
        std::fs::create_dir_all(&object_dir).map_err(|err| {
            HarvestError::new(
                crate::error::ErrorClass::Other,
                format!("建 manifest 目录 {}: {err}", object_dir.display()),
            )
        })?;
        let manifest_path = object_dir.join("manifest.json");
        let tmp = object_dir.join(format!(
            ".manifest-{}.tmp",
            crate::scope::sanitize(&self.batch_id)
        ));
        let bytes = serde_json::to_vec_pretty(&manifest)
            .map_err(|err| HarvestError::data_format(format!("manifest 序列化失败: {err}")))?;
        {
            use std::io::Write;
            let mut file = std::fs::File::create(&tmp).map_err(|err| {
                HarvestError::new(
                    crate::error::ErrorClass::Other,
                    format!("写 manifest 临时文件 {}: {err}", tmp.display()),
                )
            })?;
            file.write_all(&bytes).map_err(|err| {
                HarvestError::new(
                    crate::error::ErrorClass::Other,
                    format!("写 manifest 临时文件 {}: {err}", tmp.display()),
                )
            })?;
            file.sync_all().map_err(|err| {
                HarvestError::new(
                    crate::error::ErrorClass::Other,
                    format!("同步 manifest 临时文件 {}: {err}", tmp.display()),
                )
            })?;
        }

        // 入位：只有到这里才碰已发布的键。
        for shard in &manifest.shards {
            let from = self.staging_dir().join(format!("{}.ndjson", shard.id));
            let to = object_dir.join(format!("{}.ndjson", shard.id));
            std::fs::rename(&from, &to).map_err(|err| {
                HarvestError::new(
                    crate::error::ErrorClass::Other,
                    format!(
                        "发布分片 {} → {}: {err}（旧 manifest 未动）",
                        from.display(),
                        to.display()
                    ),
                )
            })?;
        }
        // manifest 最后生效：在此之前，消费方看到的仍是上一批。
        std::fs::rename(&tmp, &manifest_path).map_err(|err| {
            HarvestError::new(
                crate::error::ErrorClass::Other,
                format!("更换 manifest {}: {err}", manifest_path.display()),
            )
        })?;

        // 本批分片数变少时，旧的高序号分片会变成孤儿：manifest 是权威，删掉它们。
        prune_stale_shards(&object_dir, &manifest.shards);
        // 暂存目录里的分片已全部搬走；残留的空目录顺手清掉（失败不影响结果）。
        let _ = std::fs::remove_dir_all(self.staging_dir());

        Ok((manifest_path, manifest))
    }
}

/// 没有正常收尾就退出时清理暂存目录（成功发布后目录已空，是空操作）。
impl Drop for CostShardWriter {
    fn drop(&mut self) {
        if !self.keep_staging {
            let _ = std::fs::remove_dir_all(self.staging_dir());
        }
    }
}

/// 删除不再被 manifest 引用的分片文件（只动 `NNNN.ndjson` 形态的名字）。
fn prune_stale_shards(object_dir: &Path, shards: &[CostShard]) {
    let keep: std::collections::BTreeSet<&str> =
        shards.iter().map(|shard| shard.id.as_str()).collect();
    let Ok(entries) = std::fs::read_dir(object_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(id) = name.strip_suffix(".ndjson") else {
            continue;
        };
        if id.len() != 4 || !id.chars().all(|c| c.is_ascii_digit()) || keep.contains(id) {
            continue;
        }
        if let Err(err) = std::fs::remove_file(entry.path()) {
            crate::redact::warn(format!(
                "清理孤儿分片 {} 失败: {err}",
                entry.path().display()
            ));
        }
    }
}

/// 一次成本抓取的统计。
///
/// 与资产的 [`crate::source::FetchStat`] 分开：成本没有 spool / 帧完整性那一套，
/// 完整性证据是分片自身的 `sha256` + 行数（契约 §2）。
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CostFetchStat {
    pub rows: u64,
    pub pages: u64,
    pub retries: u64,
    pub request_ids: Vec<String>,
    /// 云 API 返回了、但不在本范围里被丢掉的明细（整月查询筛单日时的常态）。
    pub out_of_range: u64,
}

/// 分片里出现过的账期分布（给运行报告用）。
pub fn month_histogram(details: &[CostDetail]) -> BTreeMap<String, u64> {
    let mut hist = BTreeMap::new();
    for detail in details {
        *hist.entry(detail.bill_month.clone()).or_insert(0) += 1;
    }
    hist
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(basis: CostBasis, start: (i32, u32, u32), end: (i32, u32, u32)) -> CostRange {
        CostRange {
            source_code: "tencent-cloud-prod".into(),
            vendor: Vendor::TencentCloud,
            billing_account_uin: "100041355715".into(),
            cost_basis: basis,
            period_start: NaiveDate::from_ymd_opt(start.0, start.1, start.2).unwrap(),
            period_end: NaiveDate::from_ymd_opt(end.0, end.1, end.2).unwrap(),
        }
    }

    #[test]
    fn consumption_range_is_a_single_day() {
        range(CostBasis::Consumption, (2026, 11, 10), (2026, 11, 10))
            .validate()
            .expect("单日");
        assert!(
            range(CostBasis::Consumption, (2026, 11, 10), (2026, 11, 11))
                .validate()
                .is_err(),
            "CONSUMPTION 跨天必须拒"
        );
    }

    #[test]
    fn charge_range_must_cover_the_whole_month() {
        range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31))
            .validate()
            .expect("整月");
        range(CostBasis::Charge, (2026, 2, 1), (2026, 2, 28))
            .validate()
            .expect("平年二月");
        assert!(
            range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 30))
                .validate()
                .is_err(),
            "少一天就是错的月"
        );
        assert!(
            range(CostBasis::Charge, (2026, 10, 2), (2026, 10, 31))
                .validate()
                .is_err(),
            "不是从首日开始"
        );
    }

    #[test]
    fn object_prefix_matches_the_cost_layout() {
        let range = range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31));
        assert_eq!(range.object_prefix(), "cost/TENCENT_CLOUD/CHARGE/2026/10");
    }

    #[test]
    fn decimal_sum_keeps_null_zero_and_negative_apart() {
        // 全是未知 → null（不是 0）。
        assert_eq!(DecimalSum::default().finish(), None);

        // 一个已知的 0 → "0"。
        let mut zero = DecimalSum::default();
        zero.add(Some("0")).unwrap();
        assert_eq!(zero.finish().as_deref(), Some("0"));

        // 退款为负。
        let mut refund = DecimalSum::default();
        refund.add(Some("10.5")).unwrap();
        refund.add(Some("-3.25")).unwrap();
        assert_eq!(refund.finish().as_deref(), Some("7.25"));

        // 8 位小数的组件金额不能丢精度。
        let mut cents = DecimalSum::default();
        cents.add(Some("0.97000000")).unwrap();
        cents.add(Some("0.03000000")).unwrap();
        assert_eq!(cents.finish().as_deref(), Some("1"));
    }

    #[test]
    fn unparseable_amounts_are_errors_not_zero() {
        // 金额读不出来就是错误：静默当成 0 等于把「确认为零」写进了账单。
        for bad in ["+1.5", "1e3", "1,234.00", "１.５", "1.2.3"] {
            let mut sum = DecimalSum::default();
            assert!(sum.add(Some(bad)).is_err(), "{bad} 必须报错而不是归零");
            assert_eq!(sum.finish(), None, "报错后不能留下一个虚假的 0");
        }
        // 空串/空白仍然是「未知」，不报错也不记 known。
        let mut blank = DecimalSum::default();
        blank.add(Some("  ")).unwrap();
        assert_eq!(blank.finish(), None);
    }

    #[test]
    fn decimal_sum_handles_many_components_without_drift() {
        // 1000 个 0.00000001 → 0.00001；浮点累加这里会给出 1.0000002e-5 之类的脏值。
        let mut sum = DecimalSum::default();
        for _ in 0..1000 {
            sum.add(Some("0.00000001")).unwrap();
        }
        assert_eq!(sum.finish().as_deref(), Some("0.00001"));
    }

    #[test]
    fn resource_key_falls_back_to_unallocated() {
        assert_eq!(resource_key("p_cvm", Some("ins-1")), "p_cvm:ins-1");
        assert_eq!(resource_key("p_cvm", Some("  ")), "p_cvm:UNALLOCATED");
        assert_eq!(resource_key("p_cvm", None), "p_cvm:UNALLOCATED");
    }

    fn detail(cost: &str) -> CostDetail {
        CostDetail {
            schema: COST_DETAIL_SCHEMA.to_string(),
            cost_date: "2026-10-01".into(),
            bill_month: "2026-10".into(),
            business_code: "p_cvm".into(),
            business_code_name: None,
            product_code: None,
            product_code_name: None,
            resource_id: Some("ins-1".into()),
            resource_key: resource_key("p_cvm", Some("ins-1")),
            resource_name: None,
            payer_uin: None,
            owner_uin: None,
            pay_mode_name: None,
            action_type_name: None,
            pay_time: None,
            fee_begin_time: None,
            fee_end_time: None,
            provider_detail_id: None,
            bill_id: None,
            order_id: None,
            currency: "CNY".into(),
            real_cost: Some(cost.into()),
            cash_amount: None,
            voucher_amount: None,
            incentive_amount: None,
            transfer_amount: None,
            components: Vec::new(),
            raw: serde_json::json!({}),
        }
    }

    #[test]
    fn writer_shards_by_row_count_and_hashes_the_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let range = range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31));
        let mut writer = CostShardWriter::new(
            dir.path(),
            range.clone(),
            "CNY",
            PeriodSource::CloudApi,
            "2026-11-12T00:00:00+08:00",
            "tencent-cloud-prod:cost-20261112T000000Z",
        )
        .with_rows_per_shard(2);
        for _ in 0..5 {
            writer.push(detail("1.5")).unwrap();
        }
        let (manifest_path, manifest) = writer.finish().unwrap();

        assert_eq!(manifest.total_rows, 5);
        assert_eq!(
            manifest
                .shards
                .iter()
                .map(|s| s.id.clone())
                .collect::<Vec<_>>(),
            vec!["0001", "0002", "0003"],
            "5 行 / 每片 2 行 = 3 片，最后一片是余量"
        );
        assert_eq!(manifest.shards[2].rows, 1);
        assert_eq!(manifest.schema, COST_MANIFEST_SCHEMA);

        // 分片落的路径必须与 wist-cost 的对象键布局逐字一致，否则消费方找不到。
        let shard_path = dir
            .path()
            .join("cost/TENCENT_CLOUD/CHARGE/2026/10/0001.ndjson");
        assert!(shard_path.exists(), "分片路径 {}", shard_path.display());
        let bytes = std::fs::read(&shard_path).unwrap();
        assert_eq!(
            manifest.shards[0].sha256,
            hex::encode(Sha256::digest(&bytes)),
            "manifest 里的 sha256 必须是实际字节的摘要"
        );
        assert_eq!(manifest.shards[0].bytes, bytes.len() as u64);
        assert!(bytes.ends_with(b"\n"), "NDJSON 每行以换行结尾");

        // manifest 也能读回来，且形状与写出的一致。
        let raw = std::fs::read(&manifest_path).unwrap();
        let back: CostManifest = serde_json::from_slice(&raw).unwrap();
        assert_eq!(back, manifest);

        // 发布完成后暂存目录必须清干净（不留下一份重复的字节）。
        let staging: Vec<_> =
            std::fs::read_dir(dir.path().join("cost/TENCENT_CLOUD/CHARGE/2026/10"))
                .unwrap()
                .flatten()
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_str()
                        .is_some_and(|name| name.starts_with(".staging-"))
                })
                .collect();
        assert!(staging.is_empty(), "暂存目录应在发布后清掉");
    }

    #[test]
    fn writer_splits_by_bytes_even_when_rows_per_shard_is_huge() {
        // 行数上限只是「大概」：每行带 `raw` 原文，真实大小不可预估。
        // 没有字节上限时，2 万行很容易拼出 30 MB+ 的单帧，直接顶穿数据面 32 MB 帧上限。
        let dir = tempfile::tempdir().unwrap();
        let range = range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31));
        // 一行的规范字节数：用同一个序列化口径算，不靠猜。
        let one_row_bytes = {
            let value = serde_json::to_value(detail("1.5")).unwrap();
            let mut text = serde_json::to_string(&value).unwrap().into_bytes();
            text.push(b'\n');
            text.len()
        };

        let mut writer = CostShardWriter::new(
            dir.path(),
            range,
            "CNY",
            PeriodSource::CloudApi,
            "2026-11-12T00:00:00+08:00",
            "b-split",
        )
        .with_rows_per_shard(u64::MAX)
        .with_max_shard_bytes(one_row_bytes * 3);

        for _ in 0..10 {
            writer.push(detail("1.5")).unwrap();
        }
        let (_, manifest) = writer.finish_staged().unwrap();

        assert_eq!(manifest.total_rows, 10);
        assert_eq!(manifest.shards.len(), 4, "10 行 / 每片最多 3 行字节 = 4 片");
        for shard in &manifest.shards[..3] {
            assert_eq!(shard.rows, 3, "字节到了上限就切，不等行数");
            assert_eq!(shard.bytes as usize, one_row_bytes * 3);
        }
        assert_eq!(manifest.shards[3].rows, 1, "最后一片是余量");
    }

    #[test]
    fn failed_batch_never_touches_the_published_shards() {
        let dir = tempfile::tempdir().unwrap();
        let range = range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31));
        let shard_path = dir
            .path()
            .join("cost/TENCENT_CLOUD/CHARGE/2026/10/0001.ndjson");
        let manifest_path = dir
            .path()
            .join("cost/TENCENT_CLOUD/CHARGE/2026/10/manifest.json");

        // 第一批：2 行，正常发布。
        let mut first = CostShardWriter::new(
            dir.path(),
            range.clone(),
            "CNY",
            PeriodSource::CloudApi,
            "t1",
            "batch-1",
        )
        .with_rows_per_shard(2);
        first.push(detail("1")).unwrap();
        first.push(detail("1")).unwrap();
        let (_, first_manifest) = first.finish().unwrap();
        let published = std::fs::read(&shard_path).unwrap();
        let published_manifest = std::fs::read(&manifest_path).unwrap();
        assert_eq!(first_manifest.shards[0].sha256, sha(&published));

        // 第二批：抓到一半失败（只 push、不 finish），已发布的那份必须一字未变。
        // 注意 rows_per_shard=1，push 就会立刻落暂存片，所以这不是「在内存里」的情况。
        let mut second = CostShardWriter::new(
            dir.path(),
            range,
            "CNY",
            PeriodSource::CloudApi,
            "t2",
            "batch-2",
        )
        .with_rows_per_shard(1);
        second.push(detail("999")).unwrap();
        drop(second);

        assert_eq!(
            std::fs::read(&shard_path).unwrap(),
            published,
            "抓取失败不能改写已发布分片的字节"
        );
        assert_eq!(
            std::fs::read(&manifest_path).unwrap(),
            published_manifest,
            "抓取失败不能改写已发布的 manifest"
        );
        let staging_left = std::fs::read_dir(shard_path.parent().unwrap())
            .unwrap()
            .flatten()
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with(".staging-"))
            })
            .count();
        assert_eq!(staging_left, 0, "失败批次的暂存分片应当被清掉");
    }

    #[test]
    fn republishing_prunes_shards_the_new_manifest_does_not_list() {
        let dir = tempfile::tempdir().unwrap();
        let range = range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31));
        let month_dir = dir.path().join("cost/TENCENT_CLOUD/CHARGE/2026/10");
        let writer = |batch: &str, rows: usize| {
            let mut writer = CostShardWriter::new(
                dir.path(),
                range.clone(),
                "CNY",
                PeriodSource::CloudApi,
                "t",
                batch,
            )
            .with_rows_per_shard(1);
            for _ in 0..rows {
                writer.push(detail("1")).unwrap();
            }
            writer
        };

        writer("batch-1", 3).finish().unwrap();
        assert!(month_dir.join("0003.ndjson").exists());

        let (_, manifest) = writer("batch-2", 1).finish().unwrap();
        assert_eq!(manifest.shards.len(), 1);
        assert!(month_dir.join("0001.ndjson").exists());
        assert!(
            !month_dir.join("0002.ndjson").exists() && !month_dir.join("0003.ndjson").exists(),
            "旧批次多出来的分片不能留在范围目录里"
        );
    }

    fn sha(bytes: &[u8]) -> String {
        hex::encode(Sha256::digest(bytes))
    }

    #[test]
    fn an_empty_range_still_writes_a_manifest() {
        // 空范围是合法事实（这个月确实没花钱），不能被当成失败。
        let dir = tempfile::tempdir().unwrap();
        let writer = CostShardWriter::new(
            dir.path(),
            range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31)),
            "CNY",
            PeriodSource::CloudApi,
            "2026-11-12T00:00:00+08:00",
            "b",
        );
        let (_, manifest) = writer.finish().unwrap();
        assert_eq!(manifest.total_rows, 0);
        assert!(manifest.shards.is_empty());
    }

    #[test]
    fn exceeding_the_range_limit_is_an_error_not_a_truncation() {
        // 契约 §5.5：超限必须失败（转对象存储导出），不能悄悄截断。
        let dir = tempfile::tempdir().unwrap();
        let mut writer = CostShardWriter::new(
            dir.path(),
            range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31)),
            "CNY",
            PeriodSource::CloudApi,
            "t",
            "b",
        )
        .with_rows_per_shard(MAX_RANGE_ROWS);
        for i in 0..MAX_RANGE_ROWS {
            writer
                .push(detail("0"))
                .unwrap_or_else(|err| panic!("第 {i} 行不该失败: {err}"));
        }
        let err = writer.push(detail("0")).expect_err("超限必须拒");
        assert!(format!("{err}").contains("上限"), "实际：{err}");
    }

    #[test]
    fn writer_refuses_a_range_that_would_exceed_the_receiver_pending_cap() {
        // 接收端要把一批的全部字节收齐才能入账；超了整批永远收不齐。
        // 生产端在抓取期就停，一帧不发。
        let dir = tempfile::tempdir().unwrap();
        let mut writer = CostShardWriter::new(
            dir.path(),
            range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31)),
            "CNY",
            PeriodSource::CloudApi,
            "2026-11-12T00:00:00+08:00",
            "b-range-cap",
        )
        .with_rows_per_shard(1)
        .with_max_range_bytes(100);

        let err = (0..10)
            .map(|_| writer.push(detail("1.5")))
            .find(|result| result.is_err())
            .expect("超过范围字节上限后必须报错")
            .unwrap_err();
        assert!(format!("{err}").contains("max_range_bytes"), "{err}");
    }

    #[test]
    fn finish_staged_keeps_the_shards_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = CostShardWriter::new(
            dir.path(),
            range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31)),
            "CNY",
            PeriodSource::CloudApi,
            "2026-11-01T03:12:45+08:00",
            "b-staged",
        )
        .with_rows_per_shard(1);
        writer.push(detail("1")).unwrap();
        writer.push(detail("2")).unwrap();

        let (staging, manifest) = writer.finish_staged().expect("收尾应成功");
        assert_eq!(manifest.shards.len(), 2);
        assert_eq!(manifest.total_rows, 2);
        // Drop 不能把暂存目录删掉：调用方还要逐片读出发帧。
        assert!(staging.join("0001.ndjson").is_file());
        assert!(staging.join("0002.ndjson").is_file());
    }

    #[test]
    fn shard_lines_are_canonical_so_the_receiver_can_rehash_them() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = CostShardWriter::new(
            dir.path(),
            range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31)),
            "CNY",
            PeriodSource::CloudApi,
            "2026-11-01T03:12:45+08:00",
            "b-canon",
        )
        .with_rows_per_shard(1);
        writer.push(detail("1.5")).unwrap();
        let (staging, manifest) = writer.finish_staged().unwrap();

        let raw = std::fs::read(staging.join("0001.ndjson")).unwrap();
        let line = raw.strip_suffix(b"\n").expect("每行都以 \\n 结尾");
        let value: serde_json::Value = serde_json::from_slice(line).unwrap();
        // 接收端会把重解析后的值再序列化一次来算 sha256；
        // 只有写入时就用了规范形式，两次字节才会相等。
        assert_eq!(serde_json::to_string(&value).unwrap().as_bytes(), line);
        // 键必须是字母序（规范形式），不是结构体字段顺序。
        let keys: Vec<&String> = value.as_object().expect("行是对象").keys().collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted, "规范形式要求键按字母序");
        // 清单里的摘要就是对这段字节算的。
        assert_eq!(manifest.shards[0].sha256, hex::encode(Sha256::digest(&raw)));
    }
}
