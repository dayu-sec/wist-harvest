//! 第一梯队网络对象 reader（§4.3）：ENI、对等连接、CEN、安全组、NAT、网络 ACL。
//!
//! 规则明细全部后置；带规则语义的对象只输出 `rules_state = not_collected` 占位。

use harvest_core::error::HarvestError;
use harvest_core::model::{
    CloudNetwork, CloudNetworkAttachment, LoadBalancer, NatGateway, NatGatewayPublicIp, NetworkAcl,
    NetworkInterface, NetworkInterfacePrivateIp, Presence, RulesState, SecurityGroup, VpcPeering,
};
use harvest_core::time::{cloud_time_presence, presence_non_empty};
use serde_json::{Map, Value};

use super::{MapContext, required_id};
use crate::client::ApiAction;
use crate::value::{
    as_str, inner_items, presence_bool, presence_i64, presence_str, presence_tags, wrapped_str_vec,
};

pub const DESCRIBE_NETWORK_INTERFACES: ApiAction = ApiAction {
    name: "DescribeNetworkInterfaces",
    host: "ecs.aliyuncs.com",
    version: "2014-05-26",
};

pub const LIST_VPC_PEER_CONNECTIONS: ApiAction = ApiAction {
    name: "ListVpcPeerConnections",
    host: "vpcpeer.aliyuncs.com",
    version: "2022-01-01",
};

pub const DESCRIBE_CENS: ApiAction = ApiAction {
    name: "DescribeCens",
    host: "cbn.aliyuncs.com",
    version: "2017-09-12",
};

pub const DESCRIBE_CEN_ATTACHED_CHILD_INSTANCES: ApiAction = ApiAction {
    name: "DescribeCenAttachedChildInstances",
    host: "cbn.aliyuncs.com",
    version: "2017-09-12",
};

pub const DESCRIBE_SECURITY_GROUPS: ApiAction = ApiAction {
    name: "DescribeSecurityGroups",
    host: "ecs.aliyuncs.com",
    version: "2014-05-26",
};

pub const DESCRIBE_NAT_GATEWAYS: ApiAction = ApiAction {
    name: "DescribeNatGateways",
    host: "vpc.aliyuncs.com",
    version: "2016-04-28",
};

pub const DESCRIBE_NETWORK_ACLS: ApiAction = ApiAction {
    name: "DescribeNetworkAcls",
    host: "vpc.aliyuncs.com",
    version: "2016-04-28",
};

pub const DESCRIBE_LOAD_BALANCERS: ApiAction = ApiAction {
    name: "DescribeLoadBalancers",
    host: "slb.aliyuncs.com",
    version: "2014-05-15",
};

pub const NETWORK_INTERFACE_OUTER_KEY: &str = "NetworkInterfaceSets";
pub const NETWORK_INTERFACE_INNER_KEY: &str = "NetworkInterfaceSet";
/// `ListVpcPeerConnections` 直接返回数组（没有内外层包装）。
pub const VPC_PEER_CONNECTION_OUTER_KEY: &str = "VpcPeerConnects";
pub const VPC_PEER_CONNECTION_INNER_KEY: &str = "VpcPeerConnects";
pub const CEN_OUTER_KEY: &str = "Cens";
pub const CEN_INNER_KEY: &str = "Cen";
pub const CEN_ATTACHED_CHILD_OUTER_KEY: &str = "ChildInstances";
pub const CEN_ATTACHED_CHILD_INNER_KEY: &str = "ChildInstance";
pub const SECURITY_GROUP_OUTER_KEY: &str = "SecurityGroups";
pub const SECURITY_GROUP_INNER_KEY: &str = "SecurityGroup";
pub const NAT_GATEWAY_OUTER_KEY: &str = "NatGateways";
pub const NAT_GATEWAY_INNER_KEY: &str = "NatGateway";
pub const NETWORK_ACL_OUTER_KEY: &str = "NetworkAcls";
pub const NETWORK_ACL_INNER_KEY: &str = "NetworkAcl";
pub const LOAD_BALANCER_OUTER_KEY: &str = "LoadBalancers";
pub const LOAD_BALANCER_INNER_KEY: &str = "LoadBalancer";

pub fn normalize_attachment_instance_type(raw: &str) -> &'static str {
    match raw.trim().to_ascii_uppercase().as_str() {
        "VPC" => "vpc",
        "VBR" => "vbr",
        "DC" | "DCG" | "DCGW" | "DIRECTCONNECT" | "DIRECT_CONNECT_GATEWAY" => "dcgw",
        "VPN" | "VPNGW" | "VPN_GATEWAY" | "VPNCONN" | "IPSECCONNECTION" => "vpn",
        _ => "unknown",
    }
}

fn first_present<'a>(obj: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|key| obj.get(*key))
}

fn as_str_opt(value: Option<&Value>) -> Option<String> {
    match value {
        None | Some(Value::Null) => None,
        Some(value) => Some(as_str(Some(value))),
    }
}

fn presence_str_any(obj: &Map<String, Value>, keys: &[&str]) -> Presence<String> {
    match first_present(obj, keys) {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(value) => Presence::Present(as_str(Some(value))),
    }
}

/// 取值优先看嵌套对象（如 `Vpc.VpcId`），缺失时回退到平铺字段兼容旧接口。
fn nested_presence_str(
    obj: &Map<String, Value>,
    outer: &str,
    inner_key: &str,
    fallback_keys: &[&str],
) -> Presence<String> {
    match obj.get(outer) {
        Some(Value::Null) => return Presence::Null,
        Some(Value::Object(inner)) => {
            let value = presence_str(inner, inner_key);
            if !value.is_absent() {
                return value;
            }
        }
        _ => {}
    }
    presence_str_any(obj, fallback_keys)
}

fn presence_string_list_any(obj: &Map<String, Value>, keys: &[&str]) -> Presence<Vec<String>> {
    match first_present(obj, keys) {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Array(items)) => Presence::Present(
            items
                .iter()
                .filter_map(|item| match item {
                    Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
                    Value::Object(inner) => {
                        let text = as_str(
                            inner
                                .get("Address")
                                .or_else(|| inner.get("IpAddress"))
                                .or_else(|| inner.get("Vip"))
                                .or_else(|| inner.get("InstanceId")),
                        );
                        (!text.trim().is_empty()).then_some(text)
                    }
                    _ => None,
                })
                .collect(),
        ),
        Some(value) => {
            let text = as_str(Some(value));
            if text.trim().is_empty() {
                Presence::Present(Vec::new())
            } else {
                Presence::Present(vec![text])
            }
        }
    }
}

fn presence_cidrs(obj: &Map<String, Value>, keys: &[&str]) -> Presence<Vec<String>> {
    match first_present(obj, keys) {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Array(items)) => Presence::Present(
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .collect(),
        ),
        Some(value) => {
            let text = as_str(Some(value));
            if text.trim().is_empty() {
                Presence::Absent
            } else {
                Presence::Present(vec![text])
            }
        }
    }
}

fn public_ip_address_id(obj: &Map<String, Value>, direct_keys: &[&str]) -> Presence<String> {
    let direct = presence_str_any(obj, direct_keys);
    if !direct.is_absent() {
        return direct;
    }
    match obj.get("AssociatedPublicIp") {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Object(inner)) => presence_str_any(
            inner,
            &[
                "AllocationId",
                "AddressId",
                "PublicIpAddressId",
                "InstanceId",
            ],
        ),
        _ => Presence::Absent,
    }
}

fn attachment_field<'a>(obj: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    obj.get("Attachment")
        .and_then(Value::as_object)
        .and_then(|attachment| attachment.get(key))
}

fn attachment_presence_i64(obj: &Map<String, Value>, keys: &[&str]) -> Presence<i64> {
    for key in keys {
        if let Some(value) = attachment_field(obj, key) {
            return match value {
                Value::Null => Presence::Null,
                Value::Number(n) => Presence::from_option(n.as_i64()),
                Value::String(text) => Presence::from_option(text.parse::<i64>().ok()),
                _ => Presence::Absent,
            };
        }
    }
    match first_present(obj, keys) {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Number(n)) => Presence::from_option(n.as_i64()),
        Some(Value::String(text)) => Presence::from_option(text.parse::<i64>().ok()),
        Some(_) => Presence::Absent,
    }
}

fn attachment_presence_str(obj: &Map<String, Value>, keys: &[&str]) -> Presence<String> {
    for key in keys {
        if let Some(value) = attachment_field(obj, key) {
            return presence_non_empty(match value {
                Value::String(text) => Some(text.as_str()),
                _ => None,
            });
        }
    }
    presence_str_any(obj, keys)
}

/// 公网 IP 可能直接挂在项上，也可能在 `AssociatedPublicIp` 对象里。
fn associated_public_ip(obj: &Map<String, Value>, direct_keys: &[&str]) -> Presence<String> {
    let direct = presence_str_any(obj, direct_keys);
    if !direct.is_absent() {
        return direct;
    }
    match obj.get("AssociatedPublicIp") {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Object(inner)) => presence_str(inner, "PublicIpAddress"),
        Some(value) => Presence::Present(as_str(Some(value))),
    }
}

fn scaled_bool(raw: &str) -> bool {
    raw.trim().eq_ignore_ascii_case("primary") || raw.trim() == "true"
}

fn map_private_ips(obj: &Map<String, Value>) -> Presence<Vec<NetworkInterfacePrivateIp>> {
    if let Some(items) = inner_items(obj, "PrivateIpSets", "PrivateIpSet") {
        let rows: Vec<NetworkInterfacePrivateIp> = items
            .into_iter()
            .filter_map(Value::as_object)
            .filter_map(|item| {
                let address = as_str(
                    item.get("PrivateIpAddress")
                        .or_else(|| item.get("IpAddress")),
                );
                if address.trim().is_empty() {
                    return None;
                }
                let is_primary = match item.get("Primary") {
                    None => Presence::Absent,
                    Some(Value::Null) => Presence::Null,
                    Some(value) => Presence::Present(
                        value
                            .as_bool()
                            .unwrap_or_else(|| scaled_bool(&as_str(Some(value)))),
                    ),
                };
                let public_ip_address = associated_public_ip(item, &["PublicIpAddress"]);
                let address_id =
                    public_ip_address_id(item, &["AddressId", "AllocationId", "PublicIpAddressId"]);
                Some(NetworkInterfacePrivateIp {
                    address,
                    is_primary,
                    public_ip_address,
                    address_id,
                })
            })
            .collect();
        return Presence::Present(rows);
    }

    // 顶层 `PrivateIpAddress` 兜底（部分版本接口）。
    let fallback = {
        let direct = as_str(obj.get("PrivateIpAddress"));
        if direct.trim().is_empty() {
            wrapped_str_vec(obj, "PrivateIpAddress", "IpAddress")
        } else {
            vec![direct]
        }
    };
    if fallback.is_empty() {
        return match obj.get("PrivateIpSets") {
            Some(Value::Null) => Presence::Null,
            _ => Presence::Absent,
        };
    }
    let public_ip_address = associated_public_ip(obj, &["PublicIpAddress", "PublicIp"]);
    Presence::Present(
        fallback
            .into_iter()
            .enumerate()
            .map(|(index, address)| NetworkInterfacePrivateIp {
                address,
                is_primary: if obj.contains_key("PrivateIpSets")
                    || obj.contains_key("PrivateIpAddress")
                {
                    Presence::Present(index == 0)
                } else {
                    Presence::Absent
                },
                public_ip_address: public_ip_address.clone(),
                address_id: public_ip_address_id(
                    obj,
                    &["AddressId", "AllocationId", "PublicIpAddressId"],
                ),
            })
            .collect(),
    )
}

fn map_ipv6_addresses(obj: &Map<String, Value>) -> Presence<Vec<String>> {
    if let Some(items) = inner_items(obj, "Ipv6Sets", "Ipv6Set") {
        let rows = items
            .into_iter()
            .filter_map(|item| match item {
                Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
                Value::Object(inner) => {
                    let address = as_str(
                        inner
                            .get("Ipv6Address")
                            .or_else(|| inner.get("Address"))
                            .or_else(|| inner.get("Ipv6AddressId")),
                    );
                    (!address.trim().is_empty()).then_some(address)
                }
                _ => None,
            })
            .collect();
        return Presence::Present(rows);
    }
    match obj.get("Ipv6Address") {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Array(items)) => Presence::Present(
            items
                .iter()
                .filter_map(|item| match item {
                    Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
                    Value::Object(inner) => {
                        let address =
                            as_str(inner.get("IpAddress").or_else(|| inner.get("Address")));
                        (!address.trim().is_empty()).then_some(address)
                    }
                    _ => None,
                })
                .collect(),
        ),
        Some(value) => {
            let text = as_str(Some(value));
            if text.trim().is_empty() {
                Presence::Present(Vec::new())
            } else {
                Presence::Present(vec![text])
            }
        }
    }
}

fn map_security_group_ids(obj: &Map<String, Value>) -> Presence<Vec<String>> {
    for key in ["SecurityGroupIds", "GroupSet", "SecurityGroupSet"] {
        match obj.get(key) {
            None => {}
            Some(Value::Null) => return Presence::Null,
            Some(Value::Object(_)) => {
                let values = wrapped_str_vec(obj, key, "SecurityGroupId");
                return Presence::Present(values);
            }
            Some(Value::Array(items)) => {
                let values: Vec<String> = items
                    .iter()
                    .filter_map(|item| match item {
                        Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
                        Value::Object(inner) => {
                            let id = as_str(
                                inner
                                    .get("SecurityGroupId")
                                    .or_else(|| inner.get("GroupId")),
                            );
                            (!id.trim().is_empty()).then_some(id)
                        }
                        _ => None,
                    })
                    .collect();
                return Presence::Present(values);
            }
            Some(value) => {
                let text = as_str(Some(value));
                if text.trim().is_empty() {
                    return Presence::Present(Vec::new());
                }
                return Presence::Present(vec![text]);
            }
        }
    }
    Presence::Absent
}

pub fn map_network_interface(
    obj: &Map<String, Value>,
    ctx: &MapContext<'_>,
) -> Result<NetworkInterface, HarvestError> {
    let id = required_id(
        obj,
        "NetworkInterfaceId",
        DESCRIBE_NETWORK_INTERFACES.name,
        ctx.region,
    )?;
    let name = {
        let name = as_str(obj.get("NetworkInterfaceName"));
        if name.is_empty() { id.clone() } else { name }
    };

    let is_primary = match obj.get("Type") {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(value) => Presence::Present(scaled_bool(&as_str(Some(value)))),
    };

    Ok(NetworkInterface {
        src_resource_id: id,
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: presence_str(obj, "VpcId"),
        subnet_id: presence_str(obj, "VSwitchId"),
        instance_id: presence_str(obj, "InstanceId"),
        mac_address: presence_str(obj, "MacAddress"),
        is_primary,
        status: presence_str(obj, "Status"),
        network_state: attachment_presence_str(obj, &["NetworkState"]),
        zone: presence_str(obj, "ZoneId"),
        attachment_business: attachment_presence_str(obj, &["BusinessType", "InstanceType"]),
        device_index: attachment_presence_i64(obj, &["DeviceIndex"]),
        attached_at: cloud_time_presence(
            as_str_opt(
                attachment_field(obj, "AttachTime")
                    .or_else(|| attachment_field(obj, "AttachedTime"))
                    .or_else(|| obj.get("AttachTime")),
            )
            .as_deref(),
            "NetworkInterface.AttachTime",
        ),
        private_ips: map_private_ips(obj),
        ipv6_addresses: map_ipv6_addresses(obj),
        security_group_ids: map_security_group_ids(obj),
        description: presence_str(obj, "Description"),
        created_time: cloud_time_presence(
            as_str_opt(obj.get("CreationTime")).as_deref(),
            "NetworkInterface.CreationTime",
        ),
        tags: presence_tags(obj, "Tags"),
        rules_state: RulesState::not_applicable(),
    })
}

pub fn map_vpc_peering(
    obj: &Map<String, Value>,
    ctx: &MapContext<'_>,
) -> Result<VpcPeering, HarvestError> {
    let id = {
        let primary = as_str(
            obj.get("InstanceId")
                .or_else(|| obj.get("VpcPeerConnectionId"))
                .or_else(|| obj.get("PeerConnectionId")),
        );
        if primary.trim().is_empty() {
            return Err(HarvestError::new(
                harvest_core::ErrorClass::DataFormat,
                format!("{} 响应缺少 InstanceId", LIST_VPC_PEER_CONNECTIONS.name),
            )
            .with_action(LIST_VPC_PEER_CONNECTIONS.name)
            .with_region(ctx.region));
        }
        primary
    };
    let name = {
        let name = as_str(first_present(
            obj,
            &["Name", "VpcPeerConnectionName", "PeerConnectionName"],
        ));
        if name.is_empty() { id.clone() } else { name }
    };

    let vpc_account_id = {
        let reported = presence_str_any(obj, &["OwnerId", "AliUid", "SourceAccountId"]);
        if reported.is_absent() && !ctx.account_id.is_empty() {
            Presence::Present(ctx.account_id.to_string())
        } else {
            reported
        }
    };
    let vpc_region = {
        let reported = presence_str_any(obj, &["RegionId", "SourceRegionId"]);
        if reported.is_absent() {
            presence_non_empty(Some(ctx.region))
        } else {
            reported
        }
    };

    Ok(VpcPeering {
        src_resource_id: id,
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: nested_presence_str(obj, "Vpc", "VpcId", &["VpcId", "SourceVpcId"]),
        vpc_account_id,
        vpc_region,
        peer_vpc_id: nested_presence_str(
            obj,
            "AcceptingVpc",
            "VpcId",
            &["AcceptingVpcId", "PeerVpcId"],
        ),
        peer_account_id: presence_str_any(
            obj,
            &[
                "AcceptingOwnerUid",
                "AcceptingAliUid",
                "AliUid",
                "PeerAccountId",
                "PeerAliUid",
            ],
        ),
        peer_region: presence_str_any(obj, &["AcceptingRegionId", "PeerRegionId", "PeerRegion"]),
        status: presence_str_any(obj, &["Status", "State"]),
        bandwidth_mbps: presence_i64(obj, "Bandwidth"),
        charge_type: presence_str_any(obj, &["ChargeType"]),
        qos_level: presence_str_any(obj, &["QosLevel", "Qos"]),
        description: presence_str(obj, "Description"),
        created_time: cloud_time_presence(
            as_str_opt(first_present(obj, &["GmtCreate", "CreationTime"])).as_deref(),
            "VpcPeering.GmtCreate",
        ),
        tags: presence_tags(obj, "Tags"),
        rules_state: RulesState::not_applicable(),
    })
}

pub fn map_cen_attachment(
    obj: &Map<String, Value>,
    cen_id: &str,
) -> Result<CloudNetworkAttachment, HarvestError> {
    let instance_id = {
        let id = as_str(obj.get("ChildInstanceId").or_else(|| obj.get("InstanceId")));
        if id.trim().is_empty() {
            return Err(HarvestError::new(
                harvest_core::ErrorClass::DataFormat,
                format!(
                    "{} 响应缺少 ChildInstanceId",
                    DESCRIBE_CEN_ATTACHED_CHILD_INSTANCES.name
                ),
            ));
        }
        id
    };
    let reported = as_str(
        obj.get("ChildInstanceType")
            .or_else(|| obj.get("InstanceType")),
    );
    let instance_type = normalize_attachment_instance_type(&reported).to_string();
    Ok(CloudNetworkAttachment {
        identity_key: format!("{cen_id}:{instance_type}:{instance_id}"),
        instance_type,
        reported_instance_type: presence_str_any(obj, &["ChildInstanceType", "InstanceType"]),
        instance_id,
        instance_name: presence_str_any(obj, &["ChildInstanceName", "InstanceName", "Name"]),
        instance_region: presence_str_any(
            obj,
            &["ChildInstanceRegionId", "InstanceRegion", "RegionId"],
        ),
        instance_account_id: presence_str_any(
            obj,
            &["ChildInstanceOwnerId", "AliUid", "InstanceAccountId"],
        ),
        status: presence_str_any(obj, &["Status", "State"]),
        attached_at: cloud_time_presence(
            as_str_opt(first_present(
                obj,
                &["ChildInstanceAttachTime", "AttachTime", "AttachedTime"],
            ))
            .as_deref(),
            "CloudNetworkAttachment.AttachTime",
        ),
        route_table_id: presence_str_any(obj, &["RouteTableId", "RouteTableIds"]),
        cidrs: presence_cidrs(
            obj,
            &[
                "Cidrs",
                "ChildInstanceCidrBlock",
                "CidrBlock",
                "CenChildCidrBlock",
            ],
        ),
        cloud_network_account_id: presence_str_any(
            obj,
            &["CenOwnerId", "CenOwnerUid", "OwnerId", "CenUid"],
        ),
    })
}

pub fn map_cloud_network(
    obj: &Map<String, Value>,
    ctx: &MapContext<'_>,
    mut attachments: Vec<CloudNetworkAttachment>,
) -> Result<CloudNetwork, HarvestError> {
    if !ctx.account_id.is_empty() {
        for attachment in &mut attachments {
            if attachment.cloud_network_account_id.is_absent() {
                attachment.cloud_network_account_id = Presence::Present(ctx.account_id.to_string());
            }
        }
    }
    attachments.sort_by(|left, right| left.identity_key.cmp(&right.identity_key));
    attachments.dedup_by(|left, right| left.identity_key == right.identity_key);
    let id = required_id(obj, "CenId", DESCRIBE_CENS.name, ctx.region)?;
    let name = {
        let name = as_str(obj.get("CenName").or_else(|| obj.get("Name")));
        if name.is_empty() { id.clone() } else { name }
    };
    Ok(CloudNetwork {
        src_resource_id: id,
        resource_name: name,
        account_id: ctx.account_id.to_string(),
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        status: presence_str_any(obj, &["Status", "State"]),
        bandwidth_mode: presence_str(obj, "BandwidthMode"),
        route_mode: presence_str(obj, "RouteMode"),
        instance_count: presence_i64(obj, "InstanceCount"),
        qos_level: presence_str(obj, "QosLevel"),
        charge_type: presence_str(obj, "ChargeType"),
        metering_type: presence_str(obj, "MeteringType"),
        bandwidth_limit_type: presence_str(obj, "BandwidthLimitType"),
        route_table_count: presence_i64(obj, "RouteTableCount"),
        description: presence_str(obj, "Description"),
        created_time: cloud_time_presence(
            as_str_opt(first_present(obj, &["CreationTime", "GmtCreate"])).as_deref(),
            "CloudNetwork.CreationTime",
        ),
        tags: presence_tags(obj, "Tags"),
        attachments: Presence::Present(attachments),
        rules_state: RulesState::not_collected(&["route_tables", "routes"]),
    })
}

pub fn map_security_group(
    obj: &Map<String, Value>,
    ctx: &MapContext<'_>,
) -> Result<SecurityGroup, HarvestError> {
    let id = required_id(
        obj,
        "SecurityGroupId",
        DESCRIBE_SECURITY_GROUPS.name,
        ctx.region,
    )?;
    let name = {
        let name = as_str(obj.get("SecurityGroupName"));
        if name.is_empty() { id.clone() } else { name }
    };
    Ok(SecurityGroup {
        src_resource_id: id,
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        description: presence_str(obj, "Description"),
        resource_group_id: presence_str_any(obj, &["ResourceGroupId", "ProjectId"]),
        created_time: cloud_time_presence(
            as_str_opt(obj.get("CreationTime")).as_deref(),
            "SecurityGroup.CreationTime",
        ),
        tags: presence_tags(obj, "Tags"),
        rules_state: RulesState::not_collected(&["ingress", "egress"]),
    })
}

fn map_nat_public_ips(obj: &Map<String, Value>) -> Presence<Vec<String>> {
    for key in ["PublicIpAddresses", "IpLists", "PublicIpAddressSet"] {
        match obj.get(key) {
            None => {}
            Some(Value::Null) => return Presence::Null,
            Some(Value::Array(items)) => {
                let values = items
                    .iter()
                    .filter_map(|item| match item {
                        Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
                        Value::Object(inner) => {
                            let address = as_str(
                                inner
                                    .get("PublicIpAddress")
                                    .or_else(|| inner.get("IpAddress"))
                                    .or_else(|| inner.get("Address")),
                            );
                            (!address.trim().is_empty()).then_some(address)
                        }
                        _ => None,
                    })
                    .collect();
                return Presence::Present(values);
            }
            Some(value) => {
                let text = as_str(Some(value));
                if text.trim().is_empty() {
                    return Presence::Present(Vec::new());
                }
                return Presence::Present(vec![text]);
            }
        }
    }
    Presence::Absent
}

fn map_nat_public_ip_set(obj: &Map<String, Value>) -> Presence<Vec<NatGatewayPublicIp>> {
    let key = [
        "PublicIpAddresses",
        "IpLists",
        "PublicIpAddressSet",
        "EipList",
    ]
    .into_iter()
    .find(|key| obj.contains_key(*key));
    let Some(key) = key else {
        return Presence::Absent;
    };
    match obj.get(key) {
        Some(Value::Null) => Presence::Null,
        Some(Value::Array(items)) => Presence::Present(
            items
                .iter()
                .filter_map(|item| match item {
                    Value::Object(inner) => Some(NatGatewayPublicIp {
                        address: presence_str_any(
                            inner,
                            &["PublicIpAddress", "IpAddress", "Address"],
                        ),
                        address_id: presence_str_any(
                            inner,
                            &[
                                "AllocationId",
                                "AddressId",
                                "PublicIpAddressId",
                                "InstanceId",
                            ],
                        ),
                    }),
                    Value::String(text) if !text.trim().is_empty() => Some(NatGatewayPublicIp {
                        address: Presence::Present(text.clone()),
                        address_id: Presence::Absent,
                    }),
                    _ => None,
                })
                .collect(),
        ),
        Some(_) => Presence::Present(Vec::new()),
        None => Presence::Absent,
    }
}

pub fn map_nat_gateway(
    obj: &Map<String, Value>,
    ctx: &MapContext<'_>,
) -> Result<NatGateway, HarvestError> {
    let id = required_id(obj, "NatGatewayId", DESCRIBE_NAT_GATEWAYS.name, ctx.region)?;
    let name = {
        let name = as_str(obj.get("Name").or_else(|| obj.get("NatGatewayName")));
        if name.is_empty() { id.clone() } else { name }
    };
    let security_group_ids = match obj.get("SecurityGroupId") {
        Some(Value::Null) => Presence::Null,
        Some(value) => {
            let text = as_str(Some(value));
            if !text.trim().is_empty() {
                Presence::Present(vec![text])
            } else {
                map_security_group_ids(obj)
            }
        }
        None => map_security_group_ids(obj),
    };
    Ok(NatGateway {
        src_resource_id: id,
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: presence_str(obj, "VpcId"),
        subnet_id: presence_str_any(obj, &["VSwitchId", "SubnetId", "SubvpcId"]),
        zone: presence_str(obj, "ZoneId"),
        nat_type: presence_str(obj, "NatType"),
        status: presence_str(obj, "Status"),
        network_state: presence_str(obj, "NetworkState"),
        spec: presence_str_any(obj, &["Spec", "InstanceType"]),
        bandwidth_mbps: presence_i64(obj, "Bandwidth"),
        internet_max_bandwidth_out: presence_i64(obj, "InternetMaxBandwidthOut"),
        max_concurrent_connection: presence_i64(obj, "MaxConcurrentConnection"),
        public_ip_addresses: map_nat_public_ips(obj),
        public_ip_address_set: map_nat_public_ip_set(obj),
        security_group_ids,
        description: presence_str(obj, "Description"),
        created_time: cloud_time_presence(
            as_str_opt(obj.get("CreationTime")).as_deref(),
            "NatGateway.CreationTime",
        ),
        tags: presence_tags(obj, "Tags"),
        rules_state: RulesState::not_collected(&["snat", "dnat"]),
    })
}

pub fn map_load_balancer(
    obj: &Map<String, Value>,
    ctx: &MapContext<'_>,
) -> Result<LoadBalancer, HarvestError> {
    let id = required_id(
        obj,
        "LoadBalancerId",
        DESCRIBE_LOAD_BALANCERS.name,
        ctx.region,
    )?;
    let name = {
        let name = as_str(obj.get("LoadBalancerName").or_else(|| obj.get("Name")));
        if name.is_empty() { id.clone() } else { name }
    };
    let mut vips = presence_string_list_any(obj, &["LoadBalancerVips", "Vips"]);
    if vips.is_absent() {
        let address = as_str(obj.get("Address"));
        if !address.trim().is_empty() {
            vips = Presence::Present(vec![address]);
        }
    }
    Ok(LoadBalancer {
        src_resource_id: id,
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: presence_str(obj, "VpcId"),
        subnet_id: presence_str_any(obj, &["VSwitchId", "SubnetId"]),
        zone: presence_str_any(obj, &["MasterZoneId", "ZoneId", "SlaveZoneId"]),
        load_balancer_type: presence_str_any(
            obj,
            &["AddressType", "NetworkType", "LoadBalancerType"],
        ),
        forward: presence_i64(obj, "Forward"),
        domain: presence_str(obj, "Domain"),
        status: presence_str_any(
            obj,
            &["LoadBalancerStatus", "Status", "LoadBalancerStatusType"],
        ),
        status_time: cloud_time_presence(
            as_str_opt(first_present(obj, &["StatusTime"])).as_deref(),
            "LoadBalancer.StatusTime",
        ),
        resource_group_id: presence_str_any(obj, &["ResourceGroupId", "ProjectId"]),
        security_group_ids: map_security_group_ids(obj),
        load_balancer_vips: vips,
        vip_isp: presence_str_any(obj, &["VipIsp", "VipISP"]),
        charge_type: presence_str_any(obj, &["PayType", "InternetChargeType", "ChargeType"]),
        created_time: cloud_time_presence(
            as_str_opt(first_present(obj, &["CreateTime", "CreationTime"])).as_deref(),
            "LoadBalancer.CreateTime",
        ),
        tags: presence_tags(obj, "Tags"),
        rules_state: RulesState::not_collected(&["listeners", "rules"]),
    })
}

pub fn map_network_acl(
    obj: &Map<String, Value>,
    ctx: &MapContext<'_>,
) -> Result<NetworkAcl, HarvestError> {
    let id = required_id(obj, "NetworkAclId", DESCRIBE_NETWORK_ACLS.name, ctx.region)?;
    let name = {
        let name = as_str(obj.get("NetworkAclName"));
        if name.is_empty() { id.clone() } else { name }
    };
    let subnet_ids = {
        if let Some(resources) = obj.get("Resources") {
            match resources {
                Value::Null => Presence::Null,
                Value::Array(items) => {
                    let ids = items
                        .iter()
                        .filter_map(Value::as_object)
                        .filter(|inner| {
                            let kind = as_str(inner.get("ResourceType"));
                            kind.is_empty() || kind.eq_ignore_ascii_case("VSwitch")
                        })
                        .filter_map(|inner| {
                            let id =
                                as_str(inner.get("ResourceId").or_else(|| inner.get("VSwitchId")));
                            (!id.trim().is_empty()).then_some(id)
                        })
                        .collect();
                    Presence::Present(ids)
                }
                Value::Object(_) => {
                    let ids = inner_items(obj, "Resources", "Resource")
                        .unwrap_or_default()
                        .into_iter()
                        .filter_map(Value::as_object)
                        .filter(|inner| {
                            let kind = as_str(inner.get("ResourceType"));
                            kind.is_empty() || kind.eq_ignore_ascii_case("VSwitch")
                        })
                        .filter_map(|inner| {
                            let id =
                                as_str(inner.get("ResourceId").or_else(|| inner.get("VSwitchId")));
                            (!id.trim().is_empty()).then_some(id)
                        })
                        .collect();
                    Presence::Present(ids)
                }
                _ => Presence::Present(Vec::new()),
            }
        } else if let Some(vswitches) = obj.get("VSwitchIds") {
            match vswitches {
                Value::Null => Presence::Null,
                Value::Object(_) => {
                    Presence::Present(wrapped_str_vec(obj, "VSwitchIds", "VSwitchId"))
                }
                Value::Array(items) => Presence::Present(
                    items
                        .iter()
                        .filter_map(|item| match item {
                            Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
                            Value::Object(inner) => {
                                let id = as_str(
                                    inner.get("VSwitchId").or_else(|| inner.get("ResourceId")),
                                );
                                (!id.trim().is_empty()).then_some(id)
                            }
                            _ => None,
                        })
                        .collect(),
                ),
                value => {
                    let text = as_str(Some(value));
                    if text.trim().is_empty() {
                        Presence::Present(Vec::new())
                    } else {
                        Presence::Present(vec![text])
                    }
                }
            }
        } else if let Some(resources) = inner_items(obj, "Resources", "Resource") {
            let ids = resources
                .into_iter()
                .filter_map(Value::as_object)
                .filter(|inner| {
                    let kind = as_str(inner.get("ResourceType"));
                    kind.is_empty() || kind.eq_ignore_ascii_case("VSwitch")
                })
                .filter_map(|inner| {
                    let id = as_str(inner.get("ResourceId").or_else(|| inner.get("VSwitchId")));
                    (!id.trim().is_empty()).then_some(id)
                })
                .collect();
            Presence::Present(ids)
        } else {
            Presence::Absent
        }
    };
    Ok(NetworkAcl {
        src_resource_id: id,
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: presence_str(obj, "VpcId"),
        subnet_ids,
        description: presence_str(obj, "Description"),
        created_time: cloud_time_presence(
            as_str_opt(obj.get("CreationTime")).as_deref(),
            "NetworkAcl.CreationTime",
        ),
        tags: presence_tags(obj, "Tags"),
        rules_state: RulesState::not_collected(&["ingress", "egress"]),
    })
}

#[allow(dead_code)]
fn _presence_bool_kept_used(obj: &Map<String, Value>, key: &str) -> Presence<bool> {
    presence_bool(obj, key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use harvest_core::model::RuleCollectionState;
    use serde_json::json;

    fn ctx() -> MapContext<'static> {
        MapContext {
            region: "cn-hangzhou",
            region_name: "华东1（杭州）",
            account_id: "1234567890",
        }
    }

    #[test]
    fn maps_eni_fields() {
        let value = json!({
            "NetworkInterfaceId": "eni-1",
            "NetworkInterfaceName": "",
            "VpcId": "vpc-1",
            "VSwitchId": "vsw-1",
            "ZoneId": "cn-hangzhou-h",
            "InstanceId": "i-1",
            "MacAddress": "00:11:22:33:44:55",
            "Type": "Primary",
            "Status": "Available",
            "NetworkState": "Attached",
            "Description": "primary eni",
            "CreationTime": "2026-10-01T10:00:00Z",
            "AttachTime": "2026-10-01T10:00:00Z",
            "DeviceIndex": 1,
            "PrivateIpSets": {"PrivateIpSet": [
                {
                    "PrivateIpAddress": "10.0.1.10",
                    "Primary": true,
                    "AssociatedPublicIp": {"PublicIpAddress": "203.0.113.10", "AllocationId": "eip-1"}
                },
                {"PrivateIpAddress": "10.0.1.11", "Primary": false}
            ]},
            "Ipv6Sets": {"Ipv6Set": [{"Ipv6Address": "2408::1"}]},
            "SecurityGroupIds": {"SecurityGroupId": ["sg-1"]},
            "Tags": {"Tag": [{"TagKey": "env", "TagValue": "prod"}]}
        });
        let eni = map_network_interface(value.as_object().unwrap(), &ctx()).unwrap();
        assert_eq!(eni.src_resource_id, "eni-1");
        assert_eq!(eni.resource_name, "eni-1");
        assert_eq!(eni.subnet_id, Presence::Present("vsw-1".into()));
        assert_eq!(eni.is_primary, Presence::Present(true));
        assert_eq!(eni.private_ips.value().unwrap().len(), 2);
        assert_eq!(
            eni.private_ips.value().unwrap()[0].public_ip_address,
            Presence::Present("203.0.113.10".into())
        );
        assert_eq!(
            eni.private_ips.value().unwrap()[0].address_id,
            Presence::Present("eip-1".into())
        );
        assert_eq!(eni.network_state, Presence::Present("Attached".into()));
        assert_eq!(eni.device_index, Presence::Present(1));
        assert_eq!(
            eni.ipv6_addresses.value().unwrap(),
            &vec!["2408::1".to_string()]
        );
        assert_eq!(
            eni.security_group_ids.value().unwrap(),
            &vec!["sg-1".to_string()]
        );
        assert_eq!(
            eni.created_time,
            Presence::Present("2026-10-01T10:00:00Z".into())
        );
        assert_eq!(eni.rules_state.state, RuleCollectionState::NotApplicable);
    }

    #[test]
    fn maps_peering_and_cen_attachment() {
        let value = json!({
            "InstanceId": "pcc-1",
            "Name": "peer-a",
            "Vpc": {"VpcId": "vpc-1"},
            "AcceptingVpc": {"VpcId": "vpc-2"},
            "RegionId": "cn-hangzhou",
            "AcceptingRegionId": "cn-shanghai",
            "OwnerId": 1234567890,
            "AcceptingOwnerUid": 1234567891,
            "Status": "Activated",
            "Bandwidth": 100,
            "ChargeType": "PayByTraffic",
            "QosLevel": "BGP",
            "GmtCreate": "2026-10-01T10:00:00Z",
            "Tags": {"Tag": [{"TagKey": "env", "TagValue": "prod"}]}
        });
        let peering = map_vpc_peering(value.as_object().unwrap(), &ctx()).unwrap();
        assert_eq!(peering.src_resource_id, "pcc-1");
        assert_eq!(peering.resource_name, "peer-a");
        assert_eq!(peering.vpc_id, Presence::Present("vpc-1".into()));
        assert_eq!(
            peering.vpc_account_id,
            Presence::Present("1234567890".into())
        );
        assert_eq!(peering.vpc_region, Presence::Present("cn-hangzhou".into()));
        assert_eq!(peering.peer_vpc_id, Presence::Present("vpc-2".into()));
        assert_eq!(
            peering.peer_account_id,
            Presence::Present("1234567891".into())
        );
        assert_eq!(peering.peer_region, Presence::Present("cn-shanghai".into()));
        assert_eq!(
            peering.charge_type,
            Presence::Present("PayByTraffic".into())
        );
        assert_eq!(peering.qos_level, Presence::Present("BGP".into()));
        assert_eq!(peering.tags.value().unwrap().len(), 1);

        let attachment = json!({
            "ChildInstanceId": "vpc-2",
            "ChildInstanceType": "VPC",
            "ChildInstanceName": "peer-vpc",
            "ChildInstanceRegionId": "cn-shanghai",
            "Status": "Attached",
            "ChildInstanceAttachTime": "2026-10-01T10:00:00Z",
            "CenOwnerId": "1234567890",
            "CidrBlock": "10.0.0.0/16"
        });
        let mapped = map_cen_attachment(attachment.as_object().unwrap(), "cen-1").unwrap();
        assert_eq!(mapped.identity_key, "cen-1:vpc:vpc-2");
        assert_eq!(mapped.instance_type, "vpc");
        assert_eq!(
            mapped.cidrs.value().unwrap(),
            &vec!["10.0.0.0/16".to_string()]
        );
        assert_eq!(
            mapped.cloud_network_account_id,
            Presence::Present("1234567890".into())
        );
    }

    #[test]
    fn maps_nat_acl_and_rule_state() {
        let nat = map_nat_gateway(
            json!({"NatGatewayId": "nat-1", "VpcId": "vpc-1", "Spec": "Small"})
                .as_object()
                .unwrap(),
            &ctx(),
        )
        .unwrap();
        assert!(
            nat.public_ip_addresses.is_absent(),
            "阿里云公网地址由 EIP 派生"
        );
        assert_eq!(nat.rules_state.parts.len(), 2);

        let acl = map_network_acl(
            json!({
                "NetworkAclId": "acl-1",
                "Resources": [
                    {"ResourceType": "VSwitch", "ResourceId": "vsw-1"},
                    {"ResourceType": "VSwitch", "ResourceId": "vsw-2"}
                ]
            })
            .as_object()
            .unwrap(),
            &ctx(),
        )
        .unwrap();
        assert_eq!(
            acl.subnet_ids.value().unwrap(),
            &vec!["vsw-1".to_string(), "vsw-2".to_string()]
        );
        assert_eq!(acl.rules_state.state, RuleCollectionState::NotCollected);
    }

    #[test]
    fn maps_load_balancer_fields() {
        let value = json!({
            "LoadBalancerId": "lb-1",
            "LoadBalancerName": "web-clb",
            "VpcId": "vpc-1",
            "VSwitchId": "vsw-1",
            "MasterZoneId": "cn-hangzhou-h",
            "AddressType": "internet",
            "LoadBalancerStatus": "active",
            "ResourceGroupId": "rg-1",
            "Address": "203.0.113.30",
            "SecurityGroupIds": {"SecurityGroupId": ["sg-1"]},
            "PayType": "PayOnDemand",
            "CreateTime": "2026-10-01T10:00:00Z",
            "Tags": {"Tag": [{"TagKey": "env", "TagValue": "prod"}]}
        });
        let lb = map_load_balancer(value.as_object().unwrap(), &ctx()).unwrap();
        assert_eq!(lb.src_resource_id, "lb-1");
        assert_eq!(lb.subnet_id, Presence::Present("vsw-1".into()));
        assert_eq!(lb.load_balancer_type, Presence::Present("internet".into()));
        assert_eq!(
            lb.load_balancer_vips.value().unwrap(),
            &vec!["203.0.113.30".to_string()]
        );
        assert_eq!(lb.resource_group_id, Presence::Present("rg-1".into()));
        assert_eq!(lb.rules_state.parts.len(), 2);
    }

    #[test]
    fn fallback_private_ip_when_private_ip_sets_absent() {
        let value = json!({"NetworkInterfaceId": "eni-1", "PrivateIpAddress": "10.0.0.1"});
        let eni = map_network_interface(value.as_object().unwrap(), &ctx()).unwrap();
        let ips = eni.private_ips.value().unwrap();
        assert_eq!(ips.len(), 1);
        assert_eq!(ips[0].address, "10.0.0.1");
    }
}
