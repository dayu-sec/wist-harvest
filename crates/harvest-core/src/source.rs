//! `Source` / `Sink` 契约。
//!
//! 设计说明 §3 把 `Source` 放在 `harvest-source` crate 里；P0 只有腾讯云一个
//! 实现，为避免多一个空 crate，契约就先落在 `harvest-core`（见 README 取舍说明）。

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::HarvestError;
use crate::model::{AssetType, Vendor};
use crate::spool::{Manifest, Spool};

/// 默认分页道。
pub const LANE_DEFAULT: &str = "default";
/// EIP 的第一路：`Filters=[{"Name":"address-type","Values":["WanIP"]}]`。
pub const LANE_WANIP: &str = "wanip";
/// EIP 的第二路：不带地址类型过滤。
pub const LANE_ALL: &str = "all";

/// 一个工作项 = 一类资产 × 一个地域 × 一条分页道。
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct WorkItem {
    pub asset_type: AssetType,
    pub region: String,
    pub lane: String,
}

impl WorkItem {
    pub fn new(asset_type: AssetType, region: impl Into<String>, lane: impl Into<String>) -> Self {
        Self {
            asset_type,
            region: region.into(),
            lane: lane.into(),
        }
    }

    /// 稳定且可用于目录名的键，例如 `CLOUD_HOST/ap-guangzhou.default`。
    pub fn key(&self) -> String {
        format!("{}/{}.{}", self.asset_type, self.region, self.lane)
    }
}

/// 一页分页的完整性证据。
///
/// 不同云的“采全了”证据不一样：
/// - 有总数的（腾讯云 `TotalCount`、阿里云 `TotalCount`）：实收行数 == 总数；
/// - 无总数的（AWS/Azure 的游标分页）：**游标走到尽头**就是证据。
///
/// 这条必须显式建模，不能用「`expected_rows` 为 None 就不校验」了事：
/// 那等于把「没采全」当成「没问题」。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Completeness {
    /// 云端给了总数，且实收行数与之一致。
    Total { total: u64 },
    /// 云端不提供总数；分页游标已经耗尽。
    Exhausted,
}

/// 单个工作项的抓取统计。是完整性证据，也进运行报告。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FetchStat {
    pub rows: u64,
    pub pages: u64,
    /// 完整性证据（新代码必填；旧 manifest 没有这个字段时回落 `expected_rows`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completeness: Option<Completeness>,
    /// 云端声明的总数（`TotalCount`）。历史上是唯一证据，保留给旧 manifest 与报告。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_rows: Option<u64>,
    #[serde(default)]
    pub retries: u64,
    #[serde(default)]
    pub request_ids: Vec<String>,
    #[serde(default)]
    pub duration_ms: u64,
}

#[async_trait]
pub trait Source: Send + Sync {
    fn vendor(&self) -> Vendor;

    /// 已解析的范围（地域集合在 `init` 里确定）。
    ///
    /// 运行器靠它拿 `snap_id` / 租约 / spool 前缀，所以它必须来自同一份解析结果，
    /// 不能在调用方另算一遍。
    fn scope(&self) -> crate::scope::Scope;

    /// 类型 × 地域 × 分页计划。必须在拿租约之后、抓取之前确定。
    fn plan(&self) -> Vec<WorkItem>;

    /// 抓一个工作项，边抓边写 spool（有界内存）。
    async fn fetch(&self, item: &WorkItem, spool: &mut Spool) -> Result<FetchStat, HarvestError>;

    /// 完整性判定（按类型聚合，类型级 partial 成功）。
    /// 全局结构错误（空 manifest、地域不齐）仍返回 `Err` → `Aborted` 零帧。
    fn verify(
        &self,
        manifest: &Manifest,
    ) -> Result<BTreeMap<AssetType, crate::integrity::TypeVerification>, HarvestError>;

    /// 本云厂商支持的资产类型集合。未计划的受支持类型会被标记为 `skipped`；
    /// 不在集合里的类型不出现在 `coverage.type_states` 中（例如 AWS 暂不提供的类型）。
    fn supported_types(&self) -> Vec<AssetType> {
        AssetType::ALL.to_vec()
    }

    /// 本帧的覆盖范围声明（`complete` 由运行器在 [`Source::verify`] 通过后置真）。
    ///
    /// 默认 `partial`：没有明确证据的采集器不能声明「账号级全量」，否则下游会把
    /// 「这次没采到」当成「已经不存在」。要声明账号级全集，必须真的把账号可见的
    /// 所有地域、所有配置的资产类型都采到了（例如腾讯云的 `regions = "auto"`）。
    fn coverage(&self) -> crate::model::Coverage {
        crate::model::Coverage::partial()
    }
}

/// 待发布的一帧。`bytes` 就是数据平面要收的帧体。
#[derive(Debug, Clone)]
pub struct CompleteSnapshot {
    pub snap_id: String,
    pub bytes: Vec<u8>,
    pub rows: u64,
    pub per_type: BTreeMap<AssetType, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishAck {
    pub bytes: u64,
    pub ack: String,
    pub duration_ms: u64,
}

#[async_trait]
pub trait Sink: Send + Sync {
    async fn publish_snapshot(&self, snap: &CompleteSnapshot) -> Result<PublishAck, HarvestError>;
}

/// 成本链路的厂商入口（与资产 `Source` 并列，但输出形态不同）。
///
/// 厂商只负责「拉一页账单 → 交给回调」。分片、manifest、帧封装与金额累加都在
/// `harvest-core::cost` / `harvest-app::cost`；成本**不进 atlas**，但和资产共用
/// 同一条数据面传输（自己的帧标记 ` CBILL: `），所以这里只返回统计。
#[async_trait]
pub trait CostSource: Send + Sync {
    async fn fetch_cost(
        &self,
        range: &crate::cost::CostRange,
        on_row: &mut (dyn FnMut(crate::cost::CostDetail) -> Result<(), HarvestError> + Send),
    ) -> Result<crate::cost::CostFetchStat, HarvestError>;
}
