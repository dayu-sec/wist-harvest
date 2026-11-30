//! 账单：两种接口，按口径分：
//!
//! - `CHARGE`（整月账单）→ `DescribeBillResourceSummary`：**月度资源汇总**，一个资源一个月一行；
//! - `CONSUMPTION`（按日消耗）→ `DescribeBillDetail`（`PeriodType=byDay`）：按日扣费明细。
//!
//! 为什么不能都用 `DescribeBillDetail`：它是按**扣费事件**给的，一个资源一个月会摊成几十行，
//! 月账单要的是「一个资源一个月一行」，行数 / 字节 / 分页都差一个数量级。
//! 月汇总行没有 `ComponentSet`（组件明细），金额在顶层；按日的组件明细仍然从 `DescribeBillDetail` 取。
//!
//! 与资产读取器的三点不同：
//!
//! 1. **不分地域**：账单是账号级全局接口，不带 `X-TC-Region`；
//! 2. **单页上限 300**（1000 会被 `InvalidParameterValue #Limit` 拒掉，实测）；
//! 3. 响应用 `Total` + `XxxSet`，不是 `TotalCount` / `XxxSet` —— 复用资产那套
//!    分页驱动会一路拼错，所以这里单独走一份循环。
//!
//! 一条 `DescribeBillDetail` 明细是**一次扣费事件**（`ActionType` 如 `postpay_deduct_h`），
//! 金额散在 `ComponentSet[]` 里：顶层没有金额字段。所以标准化时按组件求和，全程走十进制字符串
//! （`DecimalSum`），不碰浮点。

use harvest_core::cost::{
    COST_DETAIL_SCHEMA, CostBasis, CostDetail, CostFetchStat, CostRange, DecimalSum, resource_key,
};
use harvest_core::error::HarvestError;
use serde_json::{Map, Value, json};

use crate::client::{ApiAction, TencentClient, request_id};
use crate::value::as_str;

pub const DESCRIBE_BILL_DETAIL: ApiAction = ApiAction {
    name: "DescribeBillDetail",
    host: "billing.tencentcloudapi.com",
    version: "2018-07-09",
    service: "billing",
};

/// 月度资源汇总（整月账单用）。
pub const DESCRIBE_BILL_RESOURCE_SUMMARY: ApiAction = ApiAction {
    name: "DescribeBillResourceSummary",
    host: "billing.tencentcloudapi.com",
    version: "2018-07-09",
    service: "billing",
};

/// `DetailSet`。单页硬上限 300，写死并断言，避免有人「顺手调大」后被云拒绝。
pub const PAGE_LIMIT: u64 = 300;
pub const SET_KEY: &str = "DetailSet";
/// 月度汇总的数组字段。
pub const SUMMARY_SET_KEY: &str = "ResourceSummarySet";
pub const TOTAL_KEY: &str = "Total";

/// 整月账单用月汇总接口，按日消耗用扣费明细接口。
pub fn uses_resource_summary(basis: CostBasis) -> bool {
    matches!(basis, CostBasis::Charge)
}

/// 抓一个范围的所有明细，逐行回调（有界内存）。
///
/// `on_row` 必须自己决定要不要（比如按 `BillDay` 过滤日范围）；这里只负责
/// 「把整月完整分页拉一遍，并把每一行交给调用方」。
pub async fn fetch_range<F>(
    client: &TencentClient,
    range: &CostRange,
    mut on_row: F,
) -> Result<CostFetchStat, HarvestError>
where
    F: FnMut(&Map<String, Value>) -> Result<(), HarvestError>,
{
    let month = range.month_label();
    if uses_resource_summary(range.cost_basis) {
        // 整月账单：一个月度汇总接口，一个资源一行。
        paginate(
            client,
            &DESCRIBE_BILL_RESOURCE_SUMMARY,
            SUMMARY_SET_KEY,
            |offset| {
                json!({
                    "Month": month,
                    "Offset": offset,
                    "Limit": PAGE_LIMIT,
                    // 和扣费明细一样：不带它 `Total` 会回 null。
                    "NeedRecordNum": 1,
                })
            },
            &mut on_row,
        )
        .await
    } else {
        // 按日消耗：按天粒度的扣费明细，本地按 `BillDay` 筛那一天。
        paginate(
            client,
            &DESCRIBE_BILL_DETAIL,
            SET_KEY,
            |offset| {
                json!({
                    "Month": month,
                    "PeriodType": "byDay",
                    "Offset": offset,
                    "Limit": PAGE_LIMIT,
                    "NeedRecordNum": 1,
                })
            },
            &mut on_row,
        )
        .await
    }
}

/// 分页总数：不同接口给的类型不一样（整数 / 字符串都见过），统一接受。
fn as_count(value: &Value) -> Option<u64> {
    if let Some(count) = value.as_u64() {
        return Some(count);
    }
    if let Some(count) = value.as_i64() {
        return u64::try_from(count).ok();
    }
    value
        .as_str()
        .and_then(|text| text.trim().parse::<u64>().ok())
}

/// 共用的分页循环：`Total`（可选）+ 任意 `XxxSet`。
///
/// 实测：`DescribeBillDetail` 会回 `Total`（整数）；`DescribeBillResourceSummary`
/// 即使带了 `NeedRecordNum` 也可能回 `null`。所以两条路都必须支持：
///
/// - 有 `Total`：每页必须一致，最后一页必须刚好覆盖它（空页 + 还有余额 = 分页断了）；
/// - 没有 `Total`：短页（或空页）就是最后一页。
///
/// 两边都不允许静默少行。
async fn paginate<B, F>(
    client: &TencentClient,
    api: &ApiAction,
    set_key: &str,
    mut body_for: B,
    on_row: &mut F,
) -> Result<CostFetchStat, HarvestError>
where
    B: FnMut(u64) -> Value,
    F: FnMut(&Map<String, Value>) -> Result<(), HarvestError>,
{
    let mut stat = CostFetchStat::default();
    let mut offset: u64 = 0;
    let mut total: Option<u64> = None;

    loop {
        let outcome = client.call(api, None, &body_for(offset)).await?;
        stat.retries += u64::from(outcome.retries);
        if let Some(id) = request_id(&outcome.body) {
            stat.request_ids.push(id);
        }

        // `Total` 不一定有（`DescribeBillResourceSummary` 不带 `NeedRecordNum` 时是 null）。
        // 有就拿它做收尾校验，没有就靠“短页”收敛 —— 但绝不静默少行。
        if let Some(page_total) = outcome.body.get(TOTAL_KEY).and_then(as_count) {
            match total {
                None => total = Some(page_total),
                Some(previous) if previous != page_total => {
                    return Err(HarvestError::integrity(format!(
                        "{} 分页总数前后不一致: 首页 {previous}，当前页 {page_total}",
                        api.name
                    ))
                    .with_action(api.name));
                }
                Some(_) => {}
            }
        }

        let items = match outcome.body.get(set_key).and_then(Value::as_array) {
            Some(items) => items,
            None => {
                let seen: Vec<&str> = outcome
                    .body
                    .as_object()
                    .map(|object| object.keys().map(String::as_str).take(16).collect())
                    .unwrap_or_default();
                return Err(HarvestError::data_format(format!(
                    "{} 响应缺少数组 {set_key}，实际字段：{}",
                    api.name,
                    seen.join(",")
                ))
                .with_action(api.name));
            }
        };

        stat.pages += 1;
        for item in items {
            let obj = item
                .as_object()
                .ok_or_else(|| HarvestError::data_format(format!("{set_key} 的元素不是对象")))?;
            stat.rows += 1;
            on_row(obj)?;
        }

        let page_len = items.len() as u64;
        offset += page_len;
        match total {
            Some(page_total) => {
                // 空页 + 还有余额 = 分页断了，必须当失败（少一天账单留下的是永久空洞）。
                if page_len == 0 && offset < page_total {
                    return Err(HarvestError::integrity(format!(
                        "{} 在 offset {offset} / total {page_total} 处返回空页",
                        api.name
                    )));
                }
                if offset >= page_total {
                    break;
                }
            }
            // 未知总数：短页（或空页）就是最后一页。
            None => {
                if page_len < PAGE_LIMIT {
                    break;
                }
            }
        }
    }

    Ok(stat)
}

/// 把一条账单记录映射成契约的 `detail` 行。
///
/// 两个口径走两个接口，映射也分两条：
/// - `CHARGE`（整月）→ 月度资源汇总：一个资源一行，金额在顶层；
/// - `CONSUMPTION`（按日）→ 扣费明细：金额在组件里，按 `BillDay` 筛那一天。
pub fn map_detail(
    obj: &Map<String, Value>,
    range: &CostRange,
    currency: &str,
) -> Result<Option<CostDetail>, HarvestError> {
    if uses_resource_summary(range.cost_basis) {
        map_summary(obj, range, currency)
    } else {
        map_detail_row(obj, range, currency)
    }
}

/// 按日扣费明细（`DescribeBillDetail`，`PeriodType=byDay`）→ 契约行。
///
/// 整月拉下来后只留 `BillDay` 是查询日的那一天；金额按 `ComponentSet[]` 求和
/// （这个接口顶层没有金额字段）。
fn map_detail_row(
    obj: &Map<String, Value>,
    range: &CostRange,
    currency: &str,
) -> Result<Option<CostDetail>, HarvestError> {
    let cost_date = range.period_start.format("%Y-%m-%d").to_string();
    if as_str(obj.get("BillDay")).get(..10).unwrap_or_default() != cost_date {
        return Ok(None);
    }

    let business_code = as_str(obj.get("BusinessCode"));
    let resource_id = {
        let id = as_str(obj.get("ResourceId"));
        if id.is_empty() { None } else { Some(id) }
    };

    let components: Vec<Value> = obj
        .get("ComponentSet")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut real = DecimalSum::default();
    let mut cash = DecimalSum::default();
    let mut voucher = DecimalSum::default();
    let mut incentive = DecimalSum::default();
    let mut transfer = DecimalSum::default();
    let mut currency_from_row = String::new();
    for component in &components {
        let Some(component) = component.as_object() else {
            continue;
        };
        real.add(opt(component, "RealCost").as_deref())?;
        cash.add(opt(component, "CashPayAmount").as_deref())?;
        voucher.add(opt(component, "VoucherPayAmount").as_deref())?;
        incentive.add(opt(component, "IncentivePayAmount").as_deref())?;
        transfer.add(opt(component, "TransferPayAmount").as_deref())?;
        if currency_from_row.is_empty() {
            currency_from_row = as_str(component.get("Currency"));
        }
    }

    Ok(Some(CostDetail {
        schema: COST_DETAIL_SCHEMA.to_string(),
        cost_date,
        bill_month: range.month_label(),
        business_code: business_code.clone(),
        business_code_name: non_empty(obj, "BusinessCodeName"),
        product_code: non_empty(obj, "ProductCode"),
        product_code_name: non_empty(obj, "ProductCodeName"),
        resource_id: resource_id.clone(),
        resource_key: resource_key(&business_code, resource_id.as_deref()),
        resource_name: non_empty(obj, "ResourceName"),
        payer_uin: non_empty(obj, "PayerUin"),
        owner_uin: non_empty(obj, "OwnerUin"),
        pay_mode_name: non_empty(obj, "PayModeName"),
        action_type_name: non_empty(obj, "ActionTypeName"),
        pay_time: non_empty(obj, "PayTime"),
        fee_begin_time: non_empty(obj, "FeeBeginTime"),
        fee_end_time: non_empty(obj, "FeeEndTime"),
        provider_detail_id: non_empty(obj, "Id"),
        bill_id: non_empty(obj, "BillId"),
        order_id: non_empty(obj, "OrderId"),
        // 组件上的 `Currency` 在国内账号上是空串，所以以配置为准、行内值优先。
        currency: if currency_from_row.is_empty() {
            currency.to_string()
        } else {
            currency_from_row
        },
        real_cost: real.finish(),
        cash_amount: cash.finish(),
        voucher_amount: voucher.finish(),
        incentive_amount: incentive.finish(),
        transfer_amount: transfer.finish(),
        components,
        raw: Value::Object(obj.clone()),
    }))
}

/// 月度资源汇总（`DescribeBillResourceSummary`）→ 契约行。
///
/// 一个资源一个月一行，**没有** `ComponentSet`：金额直接在顶层。
fn map_summary(
    obj: &Map<String, Value>,
    range: &CostRange,
    currency: &str,
) -> Result<Option<CostDetail>, HarvestError> {
    let start = range.period_start.format("%Y-%m-%d").to_string();
    let end = range.period_end.format("%Y-%m-%d").to_string();

    // 月汇总没有 `BillDay`：用费用区间的结束日归日；落在账期外（账单生成日）就归到月末。
    // 下游「cost_date ∈ 范围」是硬约束，算错就会整批被拒。
    let candidate = ["FeeEndTime", "FeeBeginTime", "PayTime"]
        .into_iter()
        .find_map(|key| {
            let day = as_str(obj.get(key))
                .get(..10)
                .unwrap_or_default()
                .to_string();
            if day.len() == 10 { Some(day) } else { None }
        });
    let cost_date = match candidate {
        Some(day) if day >= start && day <= end => day,
        _ => end.clone(),
    };

    // 月汇总按资源给：`BusinessCode` 缺了就用 `ProductCode` 兜底（不能是空串，下游会拒）。
    let business_code = {
        let code = as_str(obj.get("BusinessCode"));
        if code.is_empty() {
            as_str(obj.get("ProductCode"))
        } else {
            code
        }
    };
    let resource_id = {
        let id = as_str(obj.get("ResourceId"));
        if id.is_empty() { None } else { Some(id) }
    };

    let real = amount(obj, &["RealTotalCost", "RealCost"]);
    let cash = amount(obj, &["CashPayAmount"]);
    let voucher = amount(obj, &["VoucherPayAmount"]);
    let incentive = amount(obj, &["IncentivePayAmount"]);
    let transfer = amount(obj, &["TransferPayAmount"]);
    if [&real, &cash, &voucher, &incentive, &transfer]
        .iter()
        .all(|value| value.is_none())
    {
        // 字段名猜错时绝不能“金额全是未知”地入账：宁可在这一行就失败。
        let seen: Vec<&str> = obj.keys().map(String::as_str).take(16).collect();
        return Err(HarvestError::data_format(format!(
            "{} 的行没有任何可识别的金额字段（期望 RealTotalCost / CashPayAmount / …）：{}",
            DESCRIBE_BILL_RESOURCE_SUMMARY.name,
            seen.join(",")
        )));
    }

    let currency_from_row = as_str(obj.get("Currency"));

    Ok(Some(CostDetail {
        schema: COST_DETAIL_SCHEMA.to_string(),
        cost_date,
        bill_month: range.month_label(),
        business_code: business_code.clone(),
        business_code_name: non_empty(obj, "BusinessCodeName"),
        product_code: non_empty(obj, "ProductCode"),
        product_code_name: non_empty(obj, "ProductCodeName"),
        resource_id: resource_id.clone(),
        resource_key: resource_key(&business_code, resource_id.as_deref()),
        resource_name: non_empty(obj, "ResourceName"),
        payer_uin: non_empty(obj, "PayerUin"),
        owner_uin: non_empty(obj, "OwnerUin"),
        pay_mode_name: non_empty(obj, "PayModeName"),
        action_type_name: non_empty(obj, "ActionTypeName"),
        pay_time: non_empty(obj, "PayTime"),
        fee_begin_time: non_empty(obj, "FeeBeginTime"),
        fee_end_time: non_empty(obj, "FeeEndTime"),
        // 月汇总没有“一次扣费事件”的主键：不编一个，下游按 (范围, 行内容) 去重。
        provider_detail_id: None,
        bill_id: non_empty(obj, "BillId"),
        order_id: non_empty(obj, "OrderId"),
        currency: if currency_from_row.is_empty() {
            currency.to_string()
        } else {
            currency_from_row.to_string()
        },
        real_cost: money(real)?,
        cash_amount: money(cash)?,
        voucher_amount: money(voucher)?,
        incentive_amount: money(incentive)?,
        transfer_amount: money(transfer)?,
        components: Vec::new(),
        raw: Value::Object(obj.clone()),
    }))
}

/// 顶层金额字段（按顺序取第一个存在的）。
fn amount(obj: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| opt(obj, key))
}

/// 顶层金额 → 规范化十进制字符串（解析不出来就报错，绝不静默归零）。
fn money(value: Option<String>) -> Result<Option<String>, HarvestError> {
    let mut sum = DecimalSum::default();
    sum.add(value.as_deref())?;
    Ok(sum.finish())
}

fn non_empty(obj: &Map<String, Value>, key: &str) -> Option<String> {
    let value = as_str(obj.get(key));
    if value.is_empty() { None } else { Some(value) }
}

/// 组件金额：空串按「未知」处理（`None`），不要变成 0 —— 契约里两者不是一回事。
fn opt(obj: &Map<String, Value>, key: &str) -> Option<String> {
    let value = as_str(obj.get(key));
    if value.trim().is_empty() {
        None
    } else {
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use harvest_core::cost::CostBasis;
    use harvest_core::model::Vendor;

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

    /// 真实响应的一条（字段名与取值形状照抄线上）。
    fn row() -> Map<String, Value> {
        json!({
            "Id": "2105344359775739904",
            "PayerUin": "100041355715",
            "OwnerUin": "100041355715",
            "BusinessCodeName": "容器镜像服务 TCR",
            "BusinessCode": "p_tcr",
            "ProductCodeName": "容器镜像服务企业版",
            "ProductCode": "sp_tcr_enterprise",
            "PayModeName": "按量计费",
            "ResourceId": "tcr-bxyfnocf",
            "ResourceName": "",
            "ActionTypeName": "按量计费小时结",
            "OrderId": "20261001715220826682472",
            "BillId": "20261001715220826682582",
            "PayTime": "2026-10-01 01:03:37",
            "FeeBeginTime": "2026-10-01 00:00:00",
            "FeeEndTime": "2026-10-01 00:59:59",
            "BillDay": "2026-10-01 00:00:00",
            "BillMonth": "2026-10-01 00:00:00",
            "ComponentSet": [{
                "ComponentCode": "v_tcr_enterprise_spec",
                "RealCost": "0.97000000",
                "CashPayAmount": "0.97000000",
                "VoucherPayAmount": "0",
                "IncentivePayAmount": "0",
                "TransferPayAmount": "0",
                "Currency": ""
            }]
        })
        .as_object()
        .unwrap()
        .clone()
    }

    /// 月度资源汇总的一条（`DescribeBillResourceSummary`：金额在顶层，没有组件）。
    fn summary_row() -> Map<String, Value> {
        json!({
            "BusinessCode": "p_cvm",
            "BusinessCodeName": "云服务器CVM",
            "ProductCode": "sp_cvm_prepay",
            "ProductCodeName": "云服务器-包年包月",
            "PayModeName": "包年包月",
            "ActionTypeName": "包年包月续费",
            "ResourceId": "ins-example01",
            "ResourceName": "order-api-01",
            "PayerUin": "100041355715",
            "OwnerUin": "100041355715",
            "BillId": "20261001715220826682582",
            "PayTime": "2026-11-01 00:05:02",
            "FeeBeginTime": "2026-10-01 00:00:00",
            "FeeEndTime": "2026-10-31 23:59:59",
            "RealTotalCost": "12.34567800",
            "CashPayAmount": "10.00000000",
            "VoucherPayAmount": "1.00000000",
            "IncentivePayAmount": "1.34567800",
            "TransferPayAmount": "0",
            "Currency": "CNY"
        })
        .as_object()
        .unwrap()
        .clone()
    }

    #[test]
    fn a_bill_row_maps_to_the_contract_shape() {
        let row = row();
        let detail = map_detail(
            &row,
            &range(CostBasis::Consumption, (2026, 10, 1), (2026, 10, 1)),
            "CNY",
        )
        .unwrap()
        .expect("查询日的行不该被过滤掉");

        assert_eq!(detail.schema, COST_DETAIL_SCHEMA);
        assert_eq!(detail.cost_date, "2026-10-01", "CONSUMPTION 取查询日");
        assert_eq!(detail.bill_month, "2026-10");
        assert_eq!(detail.business_code, "p_tcr");
        assert_eq!(detail.resource_key, "p_tcr:tcr-bxyfnocf");
        assert_eq!(
            detail.provider_detail_id.as_deref(),
            Some("2105344359775739904")
        );
        // 金额是十进制字符串，并且是按组件求和来的。
        assert_eq!(detail.real_cost.as_deref(), Some("0.97"));
        assert_eq!(detail.cash_amount.as_deref(), Some("0.97"));
        assert_eq!(
            detail.voucher_amount.as_deref(),
            Some("0"),
            "\"0\" 与 null 必须分开"
        );
        // 组件 Currency 是空串时回落配置值。
        assert_eq!(detail.currency, "CNY");
        assert_eq!(detail.components.len(), 1, "组件原文不丢");
        assert!(detail.raw.get("Id").is_some(), "raw 留整条原文");
        // 空字符串的可选字段输出 None，不是 Some("")。
        assert!(detail.resource_name.is_none());
    }

    #[test]
    fn a_daily_range_keeps_only_that_day() {
        let day = range(CostBasis::Consumption, (2026, 10, 2), (2026, 10, 2));
        assert!(
            map_detail(&row(), &day, "CNY").unwrap().is_none(),
            "10-01 的行不属于 10-02 的范围"
        );
        let other = range(CostBasis::Consumption, (2026, 10, 1), (2026, 10, 1));
        let detail = map_detail(&row(), &other, "CNY").unwrap().unwrap();
        assert_eq!(detail.cost_date, "2026-10-01", "CONSUMPTION 取查询日");
    }

    #[test]
    fn a_settlement_that_crosses_midnight_stays_in_its_bill_month() {
        // 实测：月底结算会跨零点（费用区间止于 10-31 23:59，PayTime 11-01 00:05）。
        // 按付款时刻归日会把 10 月账单推到 11 月，而 11 月的查询不包含这些行 ——
        // 两边的钱都对不上，且范围校验会整批拒收。
        let row = summary_row();
        let detail = map_detail(
            &row,
            &range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31)),
            "CNY",
        )
        .unwrap()
        .unwrap();
        assert_eq!(detail.cost_date, "2026-10-31", "按费用区间，不按付款时刻");
        assert_eq!(
            detail.pay_time.as_deref(),
            Some("2026-11-01 00:05:02"),
            "付款时刻仍是事实，只是不用来归日"
        );
    }

    #[test]
    fn a_monthly_row_without_any_date_lands_on_the_period_end() {
        // 月汇总行没有逐日归属日也不能整批失败，更不能给一个范围外的日期。
        let mut row = summary_row();
        row.remove("FeeEndTime");
        row.remove("FeeBeginTime");
        row.remove("PayTime");
        let detail = map_detail(
            &row,
            &range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31)),
            "CNY",
        )
        .unwrap()
        .unwrap();
        assert_eq!(detail.cost_date, "2026-10-31");
        assert_eq!(detail.bill_month, "2026-10");
    }

    #[test]
    fn a_row_without_resource_id_gets_a_stable_key() {
        let mut row = row();
        row.remove("ResourceId");
        let detail = map_detail(
            &row,
            &range(CostBasis::Consumption, (2026, 10, 1), (2026, 10, 1)),
            "CNY",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            detail.resource_key, "p_tcr:UNALLOCATED",
            "未归集费用必须有稳定键，否则下游无处可挂"
        );
    }

    #[test]
    fn an_unparseable_component_amount_fails_the_row() {
        // 金额读不出来必须报错；静默归零会把「未知」写成「确认为零」。
        let mut bad = row();
        bad.get_mut("ComponentSet").unwrap().as_array_mut().unwrap()[0]["RealCost"] = json!("1e5");
        let err = map_detail(
            &bad,
            &range(CostBasis::Consumption, (2026, 10, 1), (2026, 10, 1)),
            "CNY",
        )
        .expect_err("金额解析失败不能静默");
        assert!(format!("{err}").contains("十进制"), "实际：{err}");
    }

    #[test]
    fn a_monthly_summary_row_maps_to_one_detail_line() {
        let detail = map_detail(
            &summary_row(),
            &range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31)),
            "CNY",
        )
        .unwrap()
        .unwrap();

        assert_eq!(detail.cost_date, "2026-10-31", "按费用区间末日归日");
        assert_eq!(detail.bill_month, "2026-10");
        assert_eq!(detail.business_code, "p_cvm");
        assert_eq!(detail.resource_key, "p_cvm:ins-example01");
        // 顶层金额规范化成十进制字符串（不碰浮点，去掉尾零）。
        assert_eq!(detail.real_cost.as_deref(), Some("12.345678"));
        assert_eq!(detail.cash_amount.as_deref(), Some("10"));
        assert_eq!(detail.voucher_amount.as_deref(), Some("1"));
        assert_eq!(detail.incentive_amount.as_deref(), Some("1.345678"));
        assert_eq!(detail.transfer_amount.as_deref(), Some("0"));
        assert!(detail.components.is_empty(), "月汇总没有组件明细");
        assert_eq!(detail.provider_detail_id, None, "月汇总没有扣费事件主键");
        assert_eq!(
            detail.bill_id.as_deref(),
            Some("20261001715220826682582"),
            "账单 id 仍然保留"
        );
    }

    #[test]
    fn a_monthly_summary_row_without_recognizable_amounts_is_an_error() {
        // 字段名猜错时绝不能“金额全是未知”地入账：宁可这一行就失败。
        let mut row = summary_row();
        for key in [
            "RealTotalCost",
            "RealCost",
            "CashPayAmount",
            "VoucherPayAmount",
            "IncentivePayAmount",
            "TransferPayAmount",
        ] {
            row.remove(key);
        }
        let err = map_detail(
            &row,
            &range(CostBasis::Charge, (2026, 10, 1), (2026, 10, 31)),
            "CNY",
        )
        .expect_err("没有任何金额字段必须报错");
        assert!(format!("{err}").contains("金额字段"), "实际：{err}");
    }

    #[test]
    fn charge_uses_the_monthly_summary_and_consumption_uses_the_daily_detail() {
        // 行数差一个数量级：月汇总一个资源一行，逐日明细是一个资源一个月几十行。
        assert!(uses_resource_summary(CostBasis::Charge));
        assert!(!uses_resource_summary(CostBasis::Consumption));
    }

    #[test]
    fn page_total_accepts_number_or_string_but_not_null() {
        // 实测：`DescribeBillResourceSummary` 的 `Total` 可能是 null，靠短页收敛。
        assert_eq!(as_count(&json!(535)), Some(535));
        assert_eq!(as_count(&json!("535")), Some(535));
        assert_eq!(as_count(&json!(null)), None);
        assert_eq!(as_count(&json!(-1)), None);
    }

    #[test]
    fn page_limit_stays_within_what_the_api_accepts() {
        // 实测：Limit=1000 会被 InvalidParameterValue #Limit 拒掉，300 可以。
        assert_eq!(PAGE_LIMIT, 300);
    }
}
