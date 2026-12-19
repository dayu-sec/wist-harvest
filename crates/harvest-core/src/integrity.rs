//! 完整性校验：**不完整不发**，但按类型聚合为类型级 partial 成功（§3.5/§4.5）。
//!
//! 判据：
//!
//! 1. 单个工作项失败不再中止整轮：失败登记在 manifest，其他工作项继续；
//! 2. 类型内全部完成且完整性都通过 → `complete`；
//! 3. 类型内部分工作项成功（失败的只是 fetch 失败）→ `partial`，只发布成功工作项的数据；
//! 4. 类型内完整性失败（页数/总数不一致、`allow_empty` 校验不通过）→ `failed`，不发布该类型；
//! 5. 全部工作项失败 → `failed`；地域齐全仍是全局结构校验。
//!
//! ID 去重不在这里做：需要真实行内容，见 [`crate::assemble`]。

use std::collections::{BTreeMap, BTreeSet};

use crate::config::AllowEmpty;
use crate::error::{ErrorClass, HarvestError};
use crate::model::{AssetType, TypeCollectionState};
use crate::source::Completeness;
use crate::spool::Manifest;

#[derive(Debug, Clone, Default)]
pub struct VerifySummary {
    pub rows_by_type: BTreeMap<AssetType, u64>,
    pub item_count: usize,
    pub page_count: u64,
    pub type_states: BTreeMap<AssetType, TypeVerification>,
}

/// 单类型校验结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeVerification {
    pub state: TypeCollectionState,
    pub completed_items: u64,
    pub failed_items: u64,
    pub rows: u64,
    pub error_class: Option<ErrorClass>,
    pub error: Option<String>,
}

impl TypeVerification {
    fn complete(completed_items: u64, rows: u64) -> Self {
        Self {
            state: TypeCollectionState::Complete,
            completed_items,
            failed_items: 0,
            rows,
            error_class: None,
            error: None,
        }
    }

    fn failed(
        completed_items: u64,
        failed_items: u64,
        error_class: ErrorClass,
        error: impl Into<String>,
    ) -> Self {
        Self {
            state: TypeCollectionState::Failed,
            completed_items,
            failed_items,
            rows: 0,
            error_class: Some(error_class),
            error: Some(error.into()),
        }
    }

    fn partial(
        completed_items: u64,
        failed_items: u64,
        rows: u64,
        error_class: ErrorClass,
        error: impl Into<String>,
    ) -> Self {
        Self {
            state: TypeCollectionState::Partial,
            completed_items,
            failed_items,
            rows,
            error_class: Some(error_class),
            error: Some(error.into()),
        }
    }

    /// 对外 `error_class`：`auth` 映射为 `permission_denied`（§3.5）。
    pub fn public_error_class(&self) -> Option<String> {
        self.error_class.map(|class| match class {
            ErrorClass::Auth => "permission_denied".to_string(),
            other => other.as_str().to_string(),
        })
    }
}

/// 按类型校验 manifest。返回每个计划类型的校验结果（未计划的类型由运行器补 `skipped`）。
pub fn verify_manifest_types(
    manifest: &Manifest,
    allow_empty: &AllowEmpty,
) -> Result<BTreeMap<AssetType, TypeVerification>, HarvestError> {
    if manifest.items.is_empty() {
        return Err(HarvestError::integrity("manifest 里没有任何工作项"));
    }

    // 4. 地域齐全（全局结构校验；`global` 工作项不算地域）。
    // 如果所有地域级类型都被关掉、只剩账号级全局类型（例如只开 CLOUD_NETWORK），
    // 计划里本来就没有地域工作项，不能因为 scope 里写了地域就判「地域不齐」。
    let has_regional_items = manifest.items.iter().any(|item| item.region != "global");
    let planned_regions = manifest.planned_regions();
    let configured: Vec<String> = {
        let mut v = manifest.regions.clone();
        v.sort();
        v.dedup();
        v
    };
    if has_regional_items && !configured.is_empty() && planned_regions != configured {
        return Err(HarvestError::integrity(format!(
            "地域不齐: 计划 {:?}，实际 {:?}",
            configured, planned_regions
        )));
    }

    let mut by_type: BTreeMap<AssetType, Vec<&crate::spool::ItemRecord>> = BTreeMap::new();
    for record in &manifest.items {
        by_type.entry(record.asset_type).or_default().push(record);
    }

    let mut out = BTreeMap::new();
    for (asset_type, records) in by_type {
        out.insert(asset_type, verify_type(asset_type, &records, allow_empty));
    }
    Ok(out)
}

fn verify_type(
    asset_type: AssetType,
    records: &[&crate::spool::ItemRecord],
    allow_empty: &AllowEmpty,
) -> TypeVerification {
    let total_items = records.len() as u64;
    let completed_count = records.iter().filter(|record| record.completed).count() as u64;
    let failed_count = total_items - completed_count;

    let completed = records.iter().copied().filter(|record| record.completed);
    let mut rows = 0u64;
    let mut integrity_error: Option<String> = None;

    for record in completed {
        if record.pages == 0 {
            integrity_error = Some(format!(
                "工作项 0 页: {}（{}.{}）",
                record.asset_type, record.region, record.lane
            ));
            break;
        }
        let claimed_total = match &record.completeness {
            Some(Completeness::Total { total }) => Some(*total),
            Some(Completeness::Exhausted) => None,
            None => record.expected_rows,
        };
        if let Some(expected) = claimed_total
            && expected != record.rows
        {
            integrity_error = Some(format!(
                "分页总数不一致: {}（{}.{}）云端 TotalCount={expected}，实收={}",
                record.asset_type, record.region, record.lane, record.rows
            ));
            break;
        }
        rows += record.rows;
    }

    if let Some(error) = integrity_error {
        return TypeVerification::failed(
            completed_count,
            failed_count,
            ErrorClass::Integrity,
            error,
        );
    }

    // 5. 空 ≠ 失败（按类型判定）
    if completed_count > 0 && rows == 0 && !allow_empty.allows(asset_type) {
        return TypeVerification::failed(
            completed_count,
            failed_count,
            ErrorClass::Integrity,
            format!(
                "类型 {asset_type} 采到 0 行；确认云端确实为空后需显式开启 service.allow_empty（可只针对该类型）"
            ),
        );
    }

    if failed_count == 0 {
        return TypeVerification::complete(completed_count, rows);
    }

    if completed_count > 0 {
        let (class, message) = first_item_failure(records);
        return TypeVerification::partial(completed_count, failed_count, rows, class, message);
    }

    let (class, message) = first_item_failure(records);
    TypeVerification::failed(0, failed_count, class, message)
}

fn first_item_failure(records: &[&crate::spool::ItemRecord]) -> (ErrorClass, String) {
    for record in records {
        if !record.completed {
            let class = record.error_class.unwrap_or(ErrorClass::Other);
            let message = record.error.clone().unwrap_or_else(|| {
                format!(
                    "工作项失败: {}（{}.{}）",
                    record.asset_type, record.region, record.lane
                )
            });
            return (class, message);
        }
    }
    (ErrorClass::Other, "工作项失败".to_string())
}

/// 旧接口（兼容调用方/测试）：全部类型都 `complete` 才算通过，否则返回首个失败。
pub fn verify_manifest(
    manifest: &Manifest,
    allow_empty: &AllowEmpty,
) -> Result<VerifySummary, HarvestError> {
    let types = verify_manifest_types(manifest, allow_empty)?;
    let mut rows_by_type = BTreeMap::new();
    let mut page_count = 0;
    for record in &manifest.items {
        if record.completed {
            *rows_by_type.entry(record.asset_type).or_insert(0) += record.rows;
            page_count += record.pages;
        }
    }
    for (asset_type, verification) in &types {
        if verification.state != TypeCollectionState::Complete {
            return Err(HarvestError::new(
                verification.error_class.unwrap_or(ErrorClass::Integrity),
                verification.error.clone().unwrap_or_else(|| {
                    format!(
                        "类型 {asset_type} 采集不完整: {}",
                        verification.state.as_str()
                    )
                }),
            ));
        }
    }
    let _unused: BTreeSet<()> = BTreeSet::new();
    Ok(VerifySummary {
        rows_by_type,
        item_count: manifest.items.len(),
        page_count,
        type_states: types,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Vendor;
    use crate::source::{Completeness, LANE_DEFAULT};
    use crate::spool::ItemRecord;
    use crate::state::RunState;

    fn manifest(record: ItemRecord) -> Manifest {
        let regions = vec![record.region.clone()];
        Manifest {
            schema: crate::SCHEMA_SPOOL_MANIFEST.to_string(),
            snap_id: "snap".into(),
            source_code: "s".into(),
            producer: "s:inventory".into(),
            group: "inventory".into(),
            env_ref: "prod".into(),
            vendor: Vendor::TencentCloud,
            scope_hash: "abc123".into(),
            regions,
            state: RunState::Spooled,
            created_at: "2026-11-13T00:00:00.000Z".into(),
            updated_at: "2026-11-13T00:00:00.000Z".into(),
            collected_at: "2026-11-13T08:00:00+08:00".into(),
            items: vec![record],
            error: None,
        }
    }

    fn record(rows: u64, completeness: Option<Completeness>, expected: Option<u64>) -> ItemRecord {
        ItemRecord {
            asset_type: AssetType::CloudHost,
            region: "ap-guangzhou".into(),
            lane: LANE_DEFAULT.into(),
            file: "items/CLOUD_HOST/ap-guangzhou.default.ndjson".into(),
            completed: true,
            rows,
            pages: 1,
            expected_rows: expected,
            completeness,
            retries: 0,
            duration_ms: 1,
            request_ids: vec![],
            fetched_at: None,
            error: None,
            error_class: None,
        }
    }

    #[test]
    fn total_evidence_must_match_rows() {
        let m = manifest(record(2, Some(Completeness::Total { total: 3 }), Some(3)));
        let err = verify_manifest(&m, &AllowEmpty::All(false)).unwrap_err();
        assert!(err.message.contains("总数不一致"), "{}", err.message);
        let types = verify_manifest_types(&m, &AllowEmpty::All(false)).unwrap();
        assert_eq!(
            types[&AssetType::CloudHost].state,
            TypeCollectionState::Failed
        );
    }

    #[test]
    fn exhausted_cursor_is_completeness_evidence_without_a_total() {
        // 无总数的云（AWS/Azure）：游标耗尽就能发，不需要编一个 Total。
        let m = manifest(record(2, Some(Completeness::Exhausted), None));
        verify_manifest(&m, &AllowEmpty::All(false)).expect("游标耗尽应算完整");
    }

    #[test]
    fn legacy_manifest_falls_back_to_expected_rows() {
        // 升级前写下的 manifest 没有 `completeness`，不能因此跳过校验。
        let legacy = manifest(record(2, None, Some(3)));
        let err = verify_manifest(&legacy, &AllowEmpty::All(false)).unwrap_err();
        assert!(err.message.contains("总数不一致"), "{}", err.message);

        // 旧 manifest 既无 completeness 也无 expected_rows：保持旧行为（不额外校验）。
        let no_evidence = manifest(record(2, None, None));
        verify_manifest(&no_evidence, &AllowEmpty::All(false)).expect("旧行为保持");
    }

    #[test]
    fn global_only_manifest_does_not_require_configured_regions() {
        let mut record = record(1, Some(Completeness::Total { total: 1 }), Some(1));
        record.asset_type = AssetType::CloudNetwork;
        record.region = "global".into();
        let mut m = manifest(record);
        m.regions = vec!["ap-guangzhou".into()];

        let types = verify_manifest_types(&m, &AllowEmpty::All(false)).unwrap();
        assert_eq!(
            types[&AssetType::CloudNetwork].state,
            TypeCollectionState::Complete
        );
    }

    #[test]
    fn failed_item_in_same_type_yields_partial() {
        let ok = record(2, Some(Completeness::Total { total: 2 }), Some(2));
        let mut bad = record(0, None, None);
        bad.region = "ap-shanghai".into();
        bad.completed = false;
        bad.error = Some("boom".into());
        bad.error_class = Some(ErrorClass::Auth);
        let mut m = manifest(ok);
        m.regions.push("ap-shanghai".into());
        m.items.push(bad);

        let types = verify_manifest_types(&m, &AllowEmpty::All(false)).unwrap();
        let state = &types[&AssetType::CloudHost];
        assert_eq!(state.state, TypeCollectionState::Partial);
        assert_eq!(state.completed_items, 1);
        assert_eq!(state.failed_items, 1);
        assert_eq!(state.rows, 2);
        assert_eq!(
            state.public_error_class().as_deref(),
            Some("permission_denied")
        );
    }
}
