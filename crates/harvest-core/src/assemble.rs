//! 从 spool 组装一帧完整快照。
//!
//! - **EIP 双路合并**：同一地域两路分页会重叠，按 `AddressId` 去重。
//! - **类型级 partial**：`failed`/`skipped` 的数组为空；`partial` 只包含成功工作项的行。
//! - **输出稳定**：数组按 `source_asset_id` 排序，保证同一 `snap_id` 重放时帧字节一致。
//! - **规模护栏**：去重后的主机数超过 `max_hosts` 直接 `Unsupported`（零帧）。

use std::collections::{BTreeMap, BTreeSet};

use serde::de::DeserializeOwned;

use crate::error::{ErrorClass, HarvestError};
use crate::integrity::TypeVerification;
use crate::model::{
    AssetType, Assets, CloudHost, CloudNetwork, Coverage, Eip, LoadBalancer, NatGateway,
    NativeSnapshot, NetworkAcl, NetworkInterface, SecurityGroup, Stats, Subnet,
    TypeCollectionState, TypeStat, TypeState, Vpc, VpcPeering,
};
use crate::scope::Scope;
use crate::spool::Spool;

pub const GLOBAL_REGION: &str = "global";

#[derive(Debug, Clone)]
pub struct AssembleOutcome {
    pub snapshot: NativeSnapshot,
    /// 双路合并时被丢掉的重复 EIP 条数（记账用，不是错误）。
    pub duplicate_eip_rows: u64,
}

pub fn build_snapshot(
    spool: &Spool,
    scope: &Scope,
    declared_coverage: Coverage,
    verification: BTreeMap<AssetType, TypeVerification>,
    supported_types: &[AssetType],
    max_hosts: u64,
) -> Result<AssembleOutcome, HarvestError> {
    let manifest = spool.manifest();

    let mut type_states: BTreeMap<AssetType, TypeState> = supported_types
        .iter()
        .copied()
        .map(|asset_type| {
            let state = match verification.get(&asset_type) {
                Some(ver) => state_from_verification(ver),
                None => TypeState::skipped(),
            };
            (asset_type, state)
        })
        .collect();

    let publishable = |states: &BTreeMap<AssetType, TypeState>, asset_type: AssetType| -> bool {
        matches!(
            states.get(&asset_type).map(|state| state.state),
            Some(TypeCollectionState::Complete | TypeCollectionState::Partial)
        )
    };

    let mark_failed =
        |states: &mut BTreeMap<AssetType, TypeState>, asset_type: AssetType, message: String| {
            states.insert(
                asset_type,
                TypeState {
                    state: TypeCollectionState::Failed,
                    error_class: Some(ErrorClass::Integrity.as_str().to_string()),
                    error: Some(crate::redact::scrub(&message)),
                    completed_items: None,
                    failed_items: None,
                },
            );
        };

    // --- 主机 ---
    let mut hosts: Vec<CloudHost> = Vec::new();
    if publishable(&type_states, AssetType::CloudHost) {
        match load_sorted::<CloudHost>(spool, AssetType::CloudHost).and_then(|rows| {
            check_unique(
                AssetType::CloudHost,
                rows.iter().map(|h| h.source_asset_id.as_str()),
            )?;
            Ok(rows)
        }) {
            Ok(rows) => hosts = rows,
            Err(err) => mark_failed(&mut type_states, AssetType::CloudHost, err.message),
        }
    }
    if hosts.len() as u64 > max_hosts {
        return Err(HarvestError::new(
            ErrorClass::Unsupported,
            format!(
                "账号 {} 主机数 {} 超过第一梯队上限 {}（超限账号不发帧，不破坏既有数据）",
                declared_coverage.account.as_deref().unwrap_or("<unknown>"),
                hosts.len(),
                max_hosts
            ),
        ));
    }

    // --- EIP（双路合并去重，不是错误） ---
    let mut duplicate_eip_rows = 0u64;
    let mut eips: Vec<Eip> = Vec::new();
    if publishable(&type_states, AssetType::Eip) {
        match load_eips(spool) {
            Ok(rows) => {
                let (deduped, dropped) = dedupe_eips(rows);
                eips = deduped;
                duplicate_eip_rows = dropped;
            }
            Err(err) => mark_failed(&mut type_states, AssetType::Eip, err.message),
        }
    }

    // --- 其余类型：统一排序 + 唯一校验 ---
    macro_rules! load_type {
        ($variant:expr, $ty:ty, $out:ident) => {
            let mut $out: Vec<$ty> = Vec::new();
            if publishable(&type_states, $variant) {
                match load_sorted::<$ty>(spool, $variant).and_then(|rows| {
                    check_unique($variant, rows.iter().map(|row| row.source_asset_id()))?;
                    Ok(rows)
                }) {
                    Ok(rows) => $out = rows,
                    Err(err) => mark_failed(&mut type_states, $variant, err.message),
                }
            }
        };
    }

    load_type!(AssetType::Vpc, Vpc, vpcs);
    load_type!(AssetType::SubNet, Subnet, subnets);
    load_type!(
        AssetType::NetworkInterface,
        NetworkInterface,
        network_interfaces
    );
    load_type!(AssetType::VpcPeering, VpcPeering, vpc_peerings);
    load_type!(AssetType::CloudNetwork, CloudNetwork, cloud_networks);
    load_type!(AssetType::SecurityGroup, SecurityGroup, security_groups);
    load_type!(AssetType::NatGateway, NatGateway, nat_gateways);
    load_type!(AssetType::NetworkAcl, NetworkAcl, network_acls);
    load_type!(AssetType::LoadBalancer, LoadBalancer, load_balancers);

    let mut host_regions: BTreeMap<String, u64> = BTreeMap::new();
    for host in &hosts {
        *host_regions.entry(host.region.clone()).or_insert(0) += 1;
    }

    let stat = |total: usize, regions: Option<BTreeMap<String, u64>>| TypeStat {
        total: total as u64,
        regions,
    };
    let stats = Stats {
        cloud_host: stat(hosts.len(), Some(host_regions)),
        eip: stat(eips.len(), None),
        vpc: stat(vpcs.len(), None),
        sub_net: stat(subnets.len(), None),
        network_interface: stat(network_interfaces.len(), None),
        vpc_peering: stat(vpc_peerings.len(), None),
        cloud_network: stat(cloud_networks.len(), None),
        security_group: stat(security_groups.len(), None),
        nat_gateway: stat(nat_gateways.len(), None),
        network_acl: stat(network_acls.len(), None),
        load_balancer: stat(load_balancers.len(), None),
    };

    let collected_at = if manifest.collected_at.is_empty() {
        manifest.created_at.clone()
    } else {
        manifest.collected_at.clone()
    };

    let complete = type_states
        .values()
        .all(|state| state.state == TypeCollectionState::Complete);
    let coverage = Coverage {
        complete,
        type_states: Some(type_states),
        ..declared_coverage
    };

    let snapshot = NativeSnapshot {
        schema_native: crate::SCHEMA_NATIVE.to_string(),
        source_code: manifest.source_code.clone(),
        env_ref: manifest.env_ref.clone(),
        snap_id: manifest.snap_id.clone(),
        vendor: manifest.vendor,
        collected_at,
        regions: scope.regions.clone(),
        assets: Assets {
            cloud_host: hosts,
            eip: eips,
            vpc: vpcs,
            sub_net: subnets,
            network_interface: network_interfaces,
            vpc_peering: vpc_peerings,
            cloud_network: cloud_networks,
            security_group: security_groups,
            nat_gateway: nat_gateways,
            network_acl: network_acls,
            load_balancer: load_balancers,
        },
        stats,
        coverage,
    };

    Ok(AssembleOutcome {
        snapshot,
        duplicate_eip_rows,
    })
}

pub(crate) fn state_from_verification(ver: &TypeVerification) -> TypeState {
    match ver.state {
        TypeCollectionState::Complete => TypeState::complete(),
        TypeCollectionState::Partial => TypeState {
            state: TypeCollectionState::Partial,
            error_class: ver.public_error_class(),
            error: ver.error.clone().map(|e| crate::redact::scrub(&e)),
            completed_items: Some(ver.completed_items),
            failed_items: Some(ver.failed_items),
        },
        TypeCollectionState::Failed => TypeState {
            state: TypeCollectionState::Failed,
            error_class: ver.public_error_class(),
            error: ver.error.clone().map(|e| crate::redact::scrub(&e)),
            completed_items: Some(ver.completed_items),
            failed_items: Some(ver.failed_items),
        },
        TypeCollectionState::Skipped => TypeState::skipped(),
    }
}

fn load_sorted<T: DeserializeOwned + HasId>(
    spool: &Spool,
    asset_type: AssetType,
) -> Result<Vec<T>, HarvestError> {
    let mut rows: Vec<T> = Vec::new();
    for record in spool.manifest().items_of(asset_type) {
        rows.extend(read_checked::<T>(spool, record)?);
    }
    rows.sort_by(|a, b| a.source_asset_id().cmp(b.source_asset_id()));
    Ok(rows)
}

/// 读一个工作项的行。读取失败/行数不符一律是**完整性问题**。
fn read_checked<T: DeserializeOwned>(
    spool: &Spool,
    record: &crate::spool::ItemRecord,
) -> Result<Vec<T>, HarvestError> {
    spool
        .read_rows::<T>(record)
        .map_err(|err| HarvestError::integrity(err.to_string()))
}

/// EIP 双路合并：按 `AddressId` 去重，保留首次出现的（lane 顺序来自 plan，稳定）。
fn load_eips(spool: &Spool) -> Result<Vec<Eip>, HarvestError> {
    let mut rows: Vec<Eip> = Vec::new();
    for record in spool.manifest().items_of(AssetType::Eip) {
        rows.extend(read_checked::<Eip>(spool, record)?);
    }
    Ok(rows)
}

fn dedupe_eips(rows: Vec<Eip>) -> (Vec<Eip>, u64) {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut out = Vec::new();
    let mut dropped = 0u64;
    for row in rows {
        if seen.insert(row.source_asset_id.clone()) {
            out.push(row);
        } else {
            dropped += 1;
        }
    }
    out.sort_by(|a, b| a.source_asset_id.cmp(&b.source_asset_id));
    (out, dropped)
}

fn check_unique<'a>(
    asset_type: AssetType,
    ids: impl Iterator<Item = &'a str>,
) -> Result<(), HarvestError> {
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    for id in ids {
        if id.is_empty() {
            return Err(HarvestError::integrity(format!(
                "{asset_type} 存在空 source_asset_id"
            )));
        }
        if !seen.insert(id) {
            return Err(HarvestError::integrity(format!(
                "{asset_type} 存在重复 source_asset_id: {id}"
            )));
        }
    }
    Ok(())
}

/// 让组装逻辑能对任意资产类型统一排序/查重。
pub trait HasId {
    fn source_asset_id(&self) -> &str;
}

impl HasId for CloudHost {
    fn source_asset_id(&self) -> &str {
        &self.source_asset_id
    }
}

impl HasId for Eip {
    fn source_asset_id(&self) -> &str {
        &self.source_asset_id
    }
}

impl HasId for Vpc {
    fn source_asset_id(&self) -> &str {
        &self.source_asset_id
    }
}

impl HasId for Subnet {
    fn source_asset_id(&self) -> &str {
        &self.source_asset_id
    }
}

macro_rules! impl_has_id {
    ($($ty:ty),* $(,)?) => {
        $(
            impl HasId for $ty {
                fn source_asset_id(&self) -> &str {
                    &self.src_resource_id
                }
            }
        )*
    };
}

impl_has_id!(
    NetworkInterface,
    VpcPeering,
    CloudNetwork,
    SecurityGroup,
    NatGateway,
    NetworkAcl,
    LoadBalancer
);

#[cfg(test)]
mod tests {
    use super::*;

    fn eip(id: &str) -> Eip {
        Eip {
            source_asset_id: id.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn eip_dedupe_keeps_first_and_sorts() {
        let rows = vec![eip("eip-b"), eip("eip-a"), eip("eip-b"), eip("eip-c")];
        let (out, dropped) = dedupe_eips(rows);
        assert_eq!(dropped, 1);
        let ids: Vec<&str> = out.iter().map(|e| e.source_asset_id.as_str()).collect();
        assert_eq!(ids, vec!["eip-a", "eip-b", "eip-c"]);
    }

    #[test]
    fn duplicate_id_on_non_eip_is_an_error() {
        let err = check_unique(AssetType::Vpc, ["vpc-1", "vpc-1"].into_iter()).unwrap_err();
        assert_eq!(err.class, crate::ErrorClass::Integrity);
    }

    #[test]
    fn empty_id_is_an_error() {
        assert!(check_unique(AssetType::CloudHost, [""].into_iter()).is_err());
    }
}
