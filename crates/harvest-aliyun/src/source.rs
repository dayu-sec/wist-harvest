//! 阿里云数据源：把四个 reader 组装成 [`Source`]。
//!
//! 采集组 `inventory` 的四类资产：
//!
//! | 类型 | API | 分页道 |
//! | --- | --- | --- |
//! | `CLOUD_HOST` | `ecs.DescribeInstances` | 每地域 1 道 |
//! | `EIP` | `vpc.DescribeEipAddresses` | 每地域 1 道 |
//! | `VPC` | `vpc.DescribeVpcs` | 每地域 1 道 |
//! | `SUB_NET` | `vpc.DescribeVSwitches` | 每地域 1 道 |
//!
//! 与腾讯云的两处差异：EIP 没有 `wanip`/`all` 两路过滤；阿里云没有项目（Project）
//! 维度，实例的 `ResourceGroupId` 落到 `project_id`。

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use harvest_core::config::{AllowEmpty, RegionsSpec, ServiceConfig, SourceConfig};
use harvest_core::error::{ErrorClass, HarvestError};
use harvest_core::model::{AssetType, Coverage, CoverageScope, Vendor};
use harvest_core::ratelimit::{RateLimiter, RateSpec};
use harvest_core::redact;
use harvest_core::scope::Scope;
use harvest_core::source::{FetchStat, LANE_DEFAULT, Source, WorkItem};
use harvest_core::spool::{Manifest, Spool};
use serde_json::Value;

use crate::client::{AliyunClient, ApiAction, ClientOptions, RetrySpec};
use crate::readers::{
    MapContext, PageSpec, Pagination, billing, eip, first_tier, instance, network, paginate,
};
use crate::value::{as_str, inner_items};

pub const DESCRIBE_REGIONS: ApiAction = ApiAction {
    name: "DescribeRegions",
    host: "ecs.aliyuncs.com",
    version: "2014-05-26",
};

/// 账号身份（`AccountId`）。
///
/// 退役判定靠 `vendor:AccountId` 圈定目标集，所以这个值必须真实、稳定：
/// 拿不到就宁可不声明（下游不退役），也不要拿别的字段顶替。
pub const GET_CALLER_IDENTITY: ApiAction = ApiAction {
    name: "GetCallerIdentity",
    host: "sts.aliyuncs.com",
    version: "2015-04-01",
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionEntry {
    pub code: String,
    pub name: String,
}

pub struct AliyunSource {
    cfg: SourceConfig,
    client: AliyunClient,
    regions: Vec<RegionEntry>,
    page_size: u64,
    allow_empty: AllowEmpty,
    /// 已解析的范围（地域在 `init` 里确定）。
    scope: Scope,
    /// 地域是不是 `auto` 解出来的（账号可见地域全集）。
    regions_auto: bool,
    /// 账号键 `vendor:AccountId`。取不到就 `None`（下游不退役）。
    account: Option<String>,
}

/// 阿里云要求的凭据键（`[credential]` 下的名字）。
pub const REQUIRED_CREDENTIALS: &[&str] = &["access_key_id", "access_key_secret"];

/// `[vendor_options]`：阿里云目前没有额外参数，写任何键都报错（防手误）。
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AliyunOptions {}

impl AliyunSource {
    /// 解析凭据、建客户端、解析地域（`regions="auto"` 时调 `DescribeRegions`）。
    pub async fn init(cfg: SourceConfig, svc: &ServiceConfig) -> Result<Self, HarvestError> {
        if cfg.vendor() != Vendor::Aliyun {
            return Err(HarvestError::new(
                ErrorClass::InvalidParam,
                format!("AliyunSource 不能处理 vendor = {}", cfg.vendor().as_str()),
            ));
        }
        cfg.credential.expect_only(REQUIRED_CREDENTIALS)?;
        let _: AliyunOptions = harvest_core::config::parse_vendor_options(&cfg)?;

        let access_key_id = cfg.credential.get("access_key_id")?;
        let access_key_secret = cfg.credential.get("access_key_secret")?;
        // 注册到全局脱敏器：之后任何日志/报告/错误都不可能带出凭据明文。
        redact::register_secret(access_key_id.expose());
        redact::register_secret(access_key_secret.expose());

        let overrides: BTreeMap<String, RateSpec> = svc
            .rate
            .actions
            .iter()
            .map(|(action, spec)| {
                (
                    action.clone(),
                    RateSpec::new(spec.qps, spec.burst.unwrap_or(spec.qps)),
                )
            })
            .collect();
        let limiter = Arc::new(RateLimiter::new(
            RateSpec::new(svc.rate.default_qps, svc.rate.default_burst),
            overrides,
        ));

        let client = AliyunClient::new(
            access_key_id,
            access_key_secret,
            limiter,
            ClientOptions {
                timeout: Duration::from_millis(svc.service.request_timeout_ms),
                max_response_bytes: svc.service.max_response_bytes,
                retry: RetrySpec {
                    max_attempts: svc.retry.max_attempts,
                    base_delay: Duration::from_millis(svc.retry.base_delay_ms),
                    max_delay: Duration::from_millis(svc.retry.max_delay_ms),
                },
                endpoint_override: cfg.endpoint_override.clone(),
            },
        )?;

        let placeholder_scope = cfg.scope(Vec::new());
        let mut source = Self {
            regions_auto: matches!(cfg.regions, RegionsSpec::Auto(_)),
            account: None,
            cfg,
            client,
            regions: Vec::new(),
            page_size: svc.service.page_size,
            allow_empty: svc.service.allow_empty.clone(),
            scope: placeholder_scope,
        };

        source.regions = source.resolve_regions().await?;
        source.account = source.resolve_account().await;
        source.scope = source
            .cfg
            .scope(source.regions.iter().map(|r| r.code.clone()).collect());
        Ok(source)
    }

    /// 当前生效的范围（地域已解析）。
    pub fn regions(&self) -> &[RegionEntry] {
        &self.regions
    }

    pub fn config(&self) -> &SourceConfig {
        &self.cfg
    }

    /// 账号键 `vendor:AccountId`（取不到就是 `None`）。
    pub fn account_key(&self) -> Option<&str> {
        self.account.as_deref()
    }

    async fn resolve_regions(&self) -> Result<Vec<RegionEntry>, HarvestError> {
        match &self.cfg.regions {
            RegionsSpec::Explicit(list) => Ok(list
                .iter()
                .map(|code| RegionEntry {
                    code: code.clone(),
                    name: self.cfg.region_names.get(code).cloned().unwrap_or_default(),
                })
                .collect()),
            RegionsSpec::Auto(_) => {
                let outcome = self.client.call(&DESCRIBE_REGIONS, None, &[]).await?;
                let body = outcome
                    .body
                    .as_object()
                    .ok_or_else(|| HarvestError::data_format("DescribeRegions 响应不是对象"))?;
                let set = inner_items(body, "Regions", "Region").ok_or_else(|| {
                    HarvestError::data_format("DescribeRegions 响应缺少 Regions.Region")
                })?;
                let mut regions: Vec<RegionEntry> = set
                    .into_iter()
                    .filter_map(Value::as_object)
                    .filter_map(|obj| {
                        let code = as_str(obj.get("RegionId"));
                        if code.is_empty() {
                            return None;
                        }
                        Some(RegionEntry {
                            code,
                            name: as_str(obj.get("LocalName")),
                        })
                    })
                    .collect();
                for entry in &mut regions {
                    if let Some(name) = self.cfg.region_names.get(&entry.code) {
                        entry.name = name.clone();
                    }
                }
                regions.sort_by(|a, b| a.code.cmp(&b.code));
                if regions.is_empty() {
                    return Err(HarvestError::integrity(
                        "DescribeRegions 没有返回任何地域（范围无法确定）",
                    ));
                }
                Ok(regions)
            }
        }
    }

    /// 账号身份。**失败不阻断库存**，但必须告警：拿不到账号就等于本轮快照不能用于退役。
    async fn resolve_account(&self) -> Option<String> {
        match self.client.call(&GET_CALLER_IDENTITY, None, &[]).await {
            Ok(outcome) => {
                let account_id = as_str(outcome.body.get("AccountId"));
                if account_id.is_empty() {
                    redact::warn(
                        "GetCallerIdentity 响应缺少 AccountId：本轮快照不会被用于退役判定",
                    );
                    return None;
                }
                Some(format!("{}:{account_id}", self.cfg.vendor().key()))
            }
            Err(err) => {
                redact::warn(format!(
                    "GetCallerIdentity 失败，本轮快照不会被用于退役判定: {err}"
                ));
                None
            }
        }
    }

    fn map_context<'a>(&'a self, region: &'a str) -> MapContext<'a> {
        MapContext {
            region,
            region_name: self
                .regions
                .iter()
                .find(|r| r.code == region)
                .map(|r| r.name.as_str())
                .unwrap_or(""),
            account_id: self
                .account
                .as_deref()
                .and_then(|account| account.split_once(':').map(|(_, id)| id))
                .unwrap_or(""),
        }
    }

    /// CEN：账号级全局资源；先分页列 CEN，再逐个分页拉关联子实例并嵌套到行内。
    async fn fetch_cloud_networks(
        &self,
        item: &WorkItem,
        spool: &mut Spool,
    ) -> Result<FetchStat, HarvestError> {
        let ctx = self.map_context(&item.region);
        let cen_spec = PageSpec {
            action: first_tier::DESCRIBE_CENS,
            outer_key: first_tier::CEN_OUTER_KEY,
            inner_key: first_tier::CEN_INNER_KEY,
            pagination: Pagination::PageNumber { max_page_size: 50 },
            extra_params: Vec::new(),
        };
        let mut raw_cens: Vec<Value> = Vec::new();
        let cen_stat = paginate(
            &self.client,
            &cen_spec,
            &item.region,
            self.page_size,
            |obj| Ok(Value::Object(obj.clone())),
            |rows: &[Value]| {
                raw_cens.extend_from_slice(rows);
                Ok(())
            },
        )
        .await?;
        let mut rows = Vec::with_capacity(raw_cens.len());
        let mut pages = cen_stat.pages;
        let mut retries = cen_stat.retries;
        let mut duration_ms = cen_stat.duration_ms;
        let mut request_ids = cen_stat.request_ids;
        for raw in &raw_cens {
            let obj = raw.as_object().ok_or_else(|| {
                HarvestError::data_format("DescribeCens 的数组元素不是对象")
                    .with_action(first_tier::DESCRIBE_CENS.name)
                    .with_region(&item.region)
            })?;
            let cen_id = as_str(obj.get("CenId"));
            let mut raw_attachments: Vec<Value> = Vec::new();
            let att_spec = PageSpec {
                action: first_tier::DESCRIBE_CEN_ATTACHED_CHILD_INSTANCES,
                outer_key: first_tier::CEN_ATTACHED_CHILD_OUTER_KEY,
                inner_key: first_tier::CEN_ATTACHED_CHILD_INNER_KEY,
                pagination: Pagination::PageNumber { max_page_size: 50 },
                extra_params: vec![("CenId".to_string(), cen_id.clone())],
            };
            let att_stat = paginate(
                &self.client,
                &att_spec,
                &item.region,
                self.page_size,
                |obj| Ok(Value::Object(obj.clone())),
                |rows: &[Value]| {
                    raw_attachments.extend_from_slice(rows);
                    Ok(())
                },
            )
            .await?;
            pages += att_stat.pages;
            retries += att_stat.retries;
            duration_ms += att_stat.duration_ms;
            request_ids.extend(att_stat.request_ids);
            let mut attachments = Vec::with_capacity(raw_attachments.len());
            for raw_attachment in &raw_attachments {
                let attachment_obj = raw_attachment.as_object().ok_or_else(|| {
                    HarvestError::data_format(
                        "DescribeCenAttachedChildInstances 的数组元素不是对象",
                    )
                    .with_action(first_tier::DESCRIBE_CEN_ATTACHED_CHILD_INSTANCES.name)
                    .with_region(&item.region)
                })?;
                attachments.push(first_tier::map_cen_attachment(attachment_obj, &cen_id)?);
            }
            rows.push(first_tier::map_cloud_network(obj, &ctx, attachments)?);
        }
        let rows_count = rows.len() as u64;
        if !rows.is_empty() {
            spool.append_rows(item, &rows).map_err(HarvestError::from)?;
        }
        Ok(FetchStat {
            rows: rows_count,
            pages,
            completeness: Some(harvest_core::source::Completeness::Exhausted),
            expected_rows: None,
            retries,
            request_ids,
            duration_ms,
        })
    }
}

/// 只依赖配置的计划生成，供 `dry-run` / `diagnose` 用（不联网）。
///
/// 返回空计划表示 `regions = "auto"`（需要联网才知地域），由调用方标注说明。
pub fn plan_from_config(cfg: &SourceConfig) -> Result<Vec<WorkItem>, HarvestError> {
    let regions = match &cfg.regions {
        RegionsSpec::Explicit(list) => list.clone(),
        RegionsSpec::Auto(_) => Vec::new(),
    };
    Ok(plan_items(cfg, &regions))
}

/// 只依赖配置的计划生成。
pub fn plan_items(cfg: &SourceConfig, regions: &[String]) -> Vec<WorkItem> {
    let mut items = Vec::new();
    for region in regions {
        if cfg.assets.cloud_host {
            items.push(WorkItem::new(
                AssetType::CloudHost,
                region.clone(),
                LANE_DEFAULT,
            ));
        }
        if cfg.assets.eip {
            items.push(WorkItem::new(AssetType::Eip, region.clone(), LANE_DEFAULT));
        }
        if cfg.assets.vpc {
            items.push(WorkItem::new(AssetType::Vpc, region.clone(), LANE_DEFAULT));
        }
        if cfg.assets.subnet {
            items.push(WorkItem::new(
                AssetType::SubNet,
                region.clone(),
                LANE_DEFAULT,
            ));
        }
        if cfg.assets.network_interface {
            items.push(WorkItem::new(
                AssetType::NetworkInterface,
                region.clone(),
                LANE_DEFAULT,
            ));
        }
        if cfg.assets.vpc_peering {
            items.push(WorkItem::new(
                AssetType::VpcPeering,
                region.clone(),
                LANE_DEFAULT,
            ));
        }
        if cfg.assets.security_group {
            items.push(WorkItem::new(
                AssetType::SecurityGroup,
                region.clone(),
                LANE_DEFAULT,
            ));
        }
        if cfg.assets.nat_gateway {
            items.push(WorkItem::new(
                AssetType::NatGateway,
                region.clone(),
                LANE_DEFAULT,
            ));
        }
        if cfg.assets.network_acl {
            items.push(WorkItem::new(
                AssetType::NetworkAcl,
                region.clone(),
                LANE_DEFAULT,
            ));
        }
        if cfg.assets.load_balancer {
            items.push(WorkItem::new(
                AssetType::LoadBalancer,
                region.clone(),
                LANE_DEFAULT,
            ));
        }
    }
    if cfg.assets.cloud_network {
        items.push(WorkItem::new(
            AssetType::CloudNetwork,
            harvest_core::assemble::GLOBAL_REGION,
            LANE_DEFAULT,
        ));
    }
    items
}

#[async_trait]
impl Source for AliyunSource {
    fn vendor(&self) -> Vendor {
        Vendor::Aliyun
    }

    fn scope(&self) -> Scope {
        self.scope.clone()
    }

    fn plan(&self) -> Vec<WorkItem> {
        plan_items(
            &self.cfg,
            &self
                .regions
                .iter()
                .map(|r| r.code.clone())
                .collect::<Vec<_>>(),
        )
    }

    async fn fetch(&self, item: &WorkItem, spool: &mut Spool) -> Result<FetchStat, HarvestError> {
        if item.lane != LANE_DEFAULT {
            return Err(HarvestError::new(
                ErrorClass::Other,
                format!("阿里云没有分页道 `{}`", item.lane),
            )
            .with_region(&item.region));
        }
        let ctx = self.map_context(&item.region);
        let page_size = self.page_size;

        match item.asset_type {
            AssetType::CloudHost => {
                let spec = PageSpec {
                    action: instance::DESCRIBE_INSTANCES,
                    outer_key: instance::OUTER_KEY,
                    inner_key: instance::INNER_KEY,
                    pagination: Pagination::PageNumber { max_page_size: 100 },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| instance::map_instance(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::Eip => {
                let spec = PageSpec {
                    action: eip::DESCRIBE_EIP_ADDRESSES,
                    outer_key: eip::OUTER_KEY,
                    inner_key: eip::INNER_KEY,
                    pagination: Pagination::PageNumber {
                        max_page_size: eip::MAX_PAGE_SIZE,
                    },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| eip::map_address(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::Vpc => {
                let spec = PageSpec {
                    action: network::DESCRIBE_VPCS,
                    outer_key: network::VPC_OUTER_KEY,
                    inner_key: network::VPC_INNER_KEY,
                    pagination: Pagination::PageNumber {
                        max_page_size: network::MAX_PAGE_SIZE,
                    },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| network::map_vpc(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::SubNet => {
                let spec = PageSpec {
                    action: network::DESCRIBE_VSWITCHES,
                    outer_key: network::VSWITCH_OUTER_KEY,
                    inner_key: network::VSWITCH_INNER_KEY,
                    pagination: Pagination::PageNumber {
                        max_page_size: network::MAX_PAGE_SIZE,
                    },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| network::map_vswitch(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::NetworkInterface => {
                let spec = PageSpec {
                    action: first_tier::DESCRIBE_NETWORK_INTERFACES,
                    outer_key: first_tier::NETWORK_INTERFACE_OUTER_KEY,
                    inner_key: first_tier::NETWORK_INTERFACE_INNER_KEY,
                    pagination: Pagination::Token {
                        token_param: "NextToken",
                        size_param: "MaxResults",
                        next_token_key: "NextToken",
                        min_page_size: 10,
                        max_page_size: 500,
                    },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| first_tier::map_network_interface(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::VpcPeering => {
                let spec = PageSpec {
                    action: first_tier::LIST_VPC_PEER_CONNECTIONS,
                    outer_key: first_tier::VPC_PEER_CONNECTION_OUTER_KEY,
                    inner_key: first_tier::VPC_PEER_CONNECTION_INNER_KEY,
                    pagination: Pagination::Token {
                        token_param: "NextToken",
                        size_param: "MaxResults",
                        next_token_key: "NextToken",
                        min_page_size: 1,
                        max_page_size: 100,
                    },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| first_tier::map_vpc_peering(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::SecurityGroup => {
                let spec = PageSpec {
                    action: first_tier::DESCRIBE_SECURITY_GROUPS,
                    outer_key: first_tier::SECURITY_GROUP_OUTER_KEY,
                    inner_key: first_tier::SECURITY_GROUP_INNER_KEY,
                    pagination: Pagination::PageNumber { max_page_size: 100 },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| first_tier::map_security_group(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::NatGateway => {
                let spec = PageSpec {
                    action: first_tier::DESCRIBE_NAT_GATEWAYS,
                    outer_key: first_tier::NAT_GATEWAY_OUTER_KEY,
                    inner_key: first_tier::NAT_GATEWAY_INNER_KEY,
                    pagination: Pagination::PageNumber { max_page_size: 50 },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| first_tier::map_nat_gateway(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::NetworkAcl => {
                let spec = PageSpec {
                    action: first_tier::DESCRIBE_NETWORK_ACLS,
                    outer_key: first_tier::NETWORK_ACL_OUTER_KEY,
                    inner_key: first_tier::NETWORK_ACL_INNER_KEY,
                    pagination: Pagination::PageNumber { max_page_size: 50 },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| first_tier::map_network_acl(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::LoadBalancer => {
                let spec = PageSpec {
                    action: first_tier::DESCRIBE_LOAD_BALANCERS,
                    outer_key: first_tier::LOAD_BALANCER_OUTER_KEY,
                    inner_key: first_tier::LOAD_BALANCER_INNER_KEY,
                    pagination: Pagination::PageNumber { max_page_size: 100 },
                    extra_params: Vec::new(),
                };
                paginate(
                    &self.client,
                    &spec,
                    &item.region,
                    page_size,
                    |obj| first_tier::map_load_balancer(obj, &ctx),
                    |rows| spool.append_rows(item, rows).map_err(HarvestError::from),
                )
                .await
            }
            AssetType::CloudNetwork => self.fetch_cloud_networks(item, spool).await,
        }
    }

    fn verify(
        &self,
        manifest: &Manifest,
    ) -> Result<BTreeMap<AssetType, harvest_core::integrity::TypeVerification>, HarvestError> {
        harvest_core::integrity::verify_manifest_types(manifest, &self.allow_empty)
    }

    /// 只有 `regions = "auto"`（`DescribeRegions` 拿账号可见地域全集）**且四类资产全采**
    /// 才敢声称账号级全量。
    fn coverage(&self) -> Coverage {
        Coverage {
            scope: if self.regions_auto && self.account.is_some() {
                CoverageScope::Account
            } else {
                CoverageScope::Partial
            },
            // 由运行器按类型级校验结果填写；这里不做判断。
            complete: false,
            account: self.account.clone(),
            type_states: None,
        }
    }
}

#[async_trait]
impl harvest_core::source::CostSource for AliyunSource {
    async fn fetch_cost(
        &self,
        range: &harvest_core::cost::CostRange,
        on_row: &mut (dyn FnMut(harvest_core::cost::CostDetail) -> Result<(), HarvestError> + Send),
    ) -> Result<harvest_core::cost::CostFetchStat, HarvestError> {
        let currency = self.cfg.cost.currency.clone();
        let mut out_of_range = 0u64;
        let mut stat = billing::fetch_range(&self.client, range, |row| {
            match billing::map_detail(row, range, &currency)? {
                Some(detail) => on_row(detail),
                // 整月拉取、按日筛选时的常态。
                None => {
                    out_of_range += 1;
                    Ok(())
                }
            }
        })
        .await?;
        stat.out_of_range = out_of_range;
        Ok(stat)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> SourceConfig {
        SourceConfig::parse(
            r#"
source_code = "aliyun-prod"
vendor = "ALIYUN"
regions = ["cn-hangzhou", "cn-beijing"]

[credential]
access_key_id = { env = "SEC_ALIYUN_ACCESS_KEY_ID" }
access_key_secret = { env = "SEC_ALIYUN_ACCESS_KEY_SECRET" }
"#,
        )
        .unwrap()
    }

    #[test]
    fn plan_has_one_lane_per_type_per_region() {
        let items = plan_items(
            &cfg(),
            &["cn-hangzhou".to_string(), "cn-beijing".to_string()],
        );
        assert_eq!(
            items.len(),
            2 * 10 + 1,
            "每地域 10 类 + 全局 1 条 CLOUD_NETWORK"
        );
        assert!(
            items
                .iter()
                .filter(|item| item.asset_type != AssetType::CloudNetwork)
                .all(|item| item.lane == LANE_DEFAULT)
        );
        assert_eq!(
            items
                .iter()
                .filter(|item| item.asset_type == AssetType::CloudNetwork)
                .count(),
            1,
            "全局资源每轮只采一次"
        );
    }

    #[test]
    fn disabled_types_are_not_planned() {
        let mut cfg = cfg();
        cfg.assets.eip = false;
        cfg.assets.subnet = false;
        let items = plan_items(&cfg, &["cn-hangzhou".to_string()]);
        assert_eq!(items.len(), 9, "10 类 - 2 + 全局 1");
    }

    #[tokio::test]
    async fn wrong_vendor_is_rejected() {
        let raw = r#"
source_code = "tencent-prod"
vendor = "TENCENT_CLOUD"

[credential]
secret_id = { env = "A" }
secret_key = { env = "B" }
"#;
        let cfg = SourceConfig::parse(raw).unwrap();
        let err = match AliyunSource::init(cfg, &ServiceConfig::parse("").unwrap()).await {
            Ok(_) => panic!("vendor 不匹配时初始化应当失败"),
            Err(err) => err,
        };
        assert!(err.message.contains("vendor"), "{}", err.message);
    }
}
