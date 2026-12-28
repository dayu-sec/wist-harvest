//! 第一梯队网络对象 reader（§4.3）：ENI、对等连接、CCN、安全组、NAT、网络 ACL。
//!
//! 规则明细全部后置；带规则语义的对象只输出 `rules_state = not_collected` 占位。

use harvest_core::error::HarvestError;
use harvest_core::model::{
    CloudNetwork, CloudNetworkAttachment, LoadBalancer, NatGateway, NatGatewayPublicIp, NetworkAcl,
    NetworkInterface, NetworkInterfacePrivateIp, Presence, RulesState, SecurityGroup, VpcPeering,
};
use harvest_core::time::cloud_time_presence;
use serde_json::{Map, Value};

use super::{MapContext, required_id};
use crate::client::ApiAction;
use crate::value::{as_str, presence_bool, presence_i64, presence_str, presence_tags};

pub const DESCRIBE_NETWORK_INTERFACES: ApiAction = ApiAction {
    name: "DescribeNetworkInterfaces",
    host: "vpc.tencentcloudapi.com",
    version: "2017-03-12",
    service: "vpc",
};

pub const DESCRIBE_VPC_PEERING_CONNECTIONS: ApiAction = ApiAction {
    name: "DescribeVpcPeeringConnections",
    host: "vpc.tencentcloudapi.com",
    version: "2017-03-12",
    service: "vpc",
};

pub const DESCRIBE_CCNS: ApiAction = ApiAction {
    name: "DescribeCcns",
    host: "vpc.tencentcloudapi.com",
    version: "2017-03-12",
    service: "vpc",
};

pub const DESCRIBE_CCN_ATTACHED_INSTANCES: ApiAction = ApiAction {
    name: "DescribeCcnAttachedInstances",
    host: "vpc.tencentcloudapi.com",
    version: "2017-03-12",
    service: "vpc",
};

pub const DESCRIBE_SECURITY_GROUPS: ApiAction = ApiAction {
    name: "DescribeSecurityGroups",
    host: "vpc.tencentcloudapi.com",
    version: "2017-03-12",
    service: "vpc",
};

pub const DESCRIBE_NAT_GATEWAYS: ApiAction = ApiAction {
    name: "DescribeNatGateways",
    host: "vpc.tencentcloudapi.com",
    version: "2017-03-12",
    service: "vpc",
};

pub const DESCRIBE_LOAD_BALANCERS: ApiAction = ApiAction {
    name: "DescribeLoadBalancers",
    host: "clb.tencentcloudapi.com",
    version: "2018-03-17",
    service: "clb",
};

pub const NETWORK_INTERFACE_SET_KEY: &str = "NetworkInterfaceSet";
pub const PEERING_CONNECTION_SET_KEY: &str = "PeerConnectionSet";
pub const CCN_SET_KEY: &str = "CcnSet";
pub const CCN_ATTACHED_INSTANCE_SET_KEY: &str = "InstanceSet";
pub const SECURITY_GROUP_SET_KEY: &str = "SecurityGroupSet";
pub const NAT_GATEWAY_SET_KEY: &str = "NatGatewaySet";
pub const LOAD_BALANCER_SET_KEY: &str = "LoadBalancerSet";

fn non_empty_presence(value: Option<&Value>) -> Presence<String> {
    match value {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(value) => {
            let text = as_str(Some(value));
            if text.trim().is_empty() {
                Presence::Present(String::new())
            } else {
                Presence::Present(text)
            }
        }
    }
}

fn first_present<'a>(obj: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|key| obj.get(*key))
}

fn presence_str_any(obj: &Map<String, Value>, keys: &[&str]) -> Presence<String> {
    non_empty_presence(first_present(obj, keys))
}

fn string_list_from_value(value: &Value) -> Vec<String> {
    match value {
        Value::Array(items) => items
            .iter()
            .filter_map(|item| match item {
                Value::String(text) => Some(text.clone()),
                Value::Object(obj) => {
                    let text = as_str(
                        obj.get("InstanceId")
                            .or_else(|| obj.get("SubnetId"))
                            .or_else(|| obj.get("Address"))
                            .or_else(|| obj.get("PublicIpAddress"))
                            .or_else(|| obj.get("PrivateIpAddress"))
                            .or_else(|| obj.get("SecurityGroupId"))
                            .or_else(|| obj.get("GroupId"))
                            .or_else(|| obj.get("Value")),
                    );
                    (!text.trim().is_empty()).then_some(text)
                }
                other if !other.is_null() => {
                    let text = as_str(Some(other));
                    (!text.trim().is_empty()).then_some(text)
                }
                _ => None,
            })
            .collect(),
        other if !other.is_null() => {
            let text = as_str(Some(other));
            if text.trim().is_empty() {
                Vec::new()
            } else {
                vec![text]
            }
        }
        _ => Vec::new(),
    }
}

fn presence_string_list_any(obj: &Map<String, Value>, keys: &[&str]) -> Presence<Vec<String>> {
    match first_present(obj, keys) {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(value) => Presence::Present(string_list_from_value(value)),
    }
}

fn presence_tags_any(
    obj: &Map<String, Value>,
    keys: &[&str],
) -> Presence<Vec<harvest_core::model::Tag>> {
    for key in keys {
        if obj.contains_key(*key) {
            return presence_tags(obj, key);
        }
    }
    Presence::Absent
}

fn presence_cidrs(obj: &Map<String, Value>, keys: &[&str]) -> Presence<Vec<String>> {
    match first_present(obj, keys) {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(value) => Presence::Present(string_list_from_value(value)),
    }
}

fn attachment_field<'a>(obj: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    obj.get("Attachment")
        .and_then(Value::as_object)
        .and_then(|attachment| attachment.get(key))
}

fn attachment_presence_str(obj: &Map<String, Value>, keys: &[&str]) -> Presence<String> {
    for key in keys {
        if let Some(value) = attachment_field(obj, key) {
            return non_empty_presence(Some(value));
        }
    }
    presence_str_any(obj, keys)
}

fn attachment_presence_i64(obj: &Map<String, Value>, keys: &[&str]) -> Presence<i64> {
    for key in keys {
        if let Some(value) = attachment_field(obj, key) {
            return match value {
                Value::Null => Presence::Null,
                other => match other {
                    Value::Number(n) => Presence::from_option(n.as_i64()),
                    Value::String(text) => Presence::from_option(text.parse::<i64>().ok()),
                    Value::Bool(value) => Presence::Present(i64::from(*value)),
                    _ => Presence::Absent,
                },
            };
        }
    }
    match first_present(obj, keys) {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Number(n)) => Presence::from_option(n.as_i64()),
        Some(Value::String(text)) => Presence::from_option(text.parse::<i64>().ok()),
        Some(Value::Bool(value)) => Presence::Present(i64::from(*value)),
        Some(_) => Presence::Absent,
    }
}

pub fn normalize_attachment_instance_type(raw: &str) -> &'static str {
    match raw.trim().to_ascii_uppercase().as_str() {
        "VPC" => "vpc",
        "VBR" => "vbr",
        "DC" | "DCG" | "DCGW" | "DIRECTCONNECT" | "DIRECT_CONNECT_GATEWAY" => "dcgw",
        "VPN" | "VPNGW" | "VPN_GATEWAY" | "VPNCONN" => "vpn",
        _ => "unknown",
    }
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

    let instance_id = match obj.get("Attachment") {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Object(attachment)) => non_empty_presence(attachment.get("InstanceId")),
        Some(_) => Presence::Absent,
    };

    let private_ips = match obj.get("PrivateIpAddressSet") {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Array(items)) => Presence::Present(
            items
                .iter()
                .filter_map(Value::as_object)
                .filter_map(|item| {
                    let address = as_str(item.get("PrivateIpAddress"));
                    if address.is_empty() {
                        return None;
                    }
                    Some(NetworkInterfacePrivateIp {
                        address,
                        is_primary: presence_bool(item, "Primary"),
                        public_ip_address: match item.get("PublicIpAddress") {
                            None => Presence::Absent,
                            Some(Value::Null) => Presence::Null,
                            Some(value) => {
                                let text = as_str(Some(value)).trim().to_string();
                                Presence::Present(text)
                            }
                        },
                        address_id: presence_str_any(item, &["AddressId", "PublicIpAddressId"]),
                    })
                })
                .collect(),
        ),
        Some(_) => Presence::Present(Vec::new()),
    };

    let ipv6_addresses = match obj.get("Ipv6AddressSet") {
        None => Presence::Absent,
        Some(Value::Null) => Presence::Null,
        Some(Value::Array(items)) => Presence::Present(
            items
                .iter()
                .filter_map(|item| match item {
                    Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
                    Value::Object(inner) => {
                        let address = as_str(
                            inner
                                .get("Address")
                                .or_else(|| inner.get("Ipv6Address"))
                                .or_else(|| inner.get("Ipv6AddressIp")),
                        );
                        (!address.trim().is_empty()).then_some(address)
                    }
                    _ => None,
                })
                .collect(),
        ),
        Some(_) => Presence::Present(Vec::new()),
    };

    let security_group_ids = presence_string_list_any(obj, &["GroupSet", "SecurityGroupSet"]);

    Ok(NetworkInterface {
        src_resource_id: id.clone(),
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: presence_str(obj, "VpcId"),
        subnet_id: presence_str(obj, "SubnetId"),
        instance_id,
        mac_address: presence_str(obj, "MacAddress"),
        is_primary: presence_bool(obj, "Primary"),
        status: presence_str_any(obj, &["State", "Status"]),
        network_state: attachment_presence_str(obj, &["NetworkState"]),
        zone: presence_str(obj, "Zone"),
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
        private_ips,
        ipv6_addresses,
        security_group_ids,
        description: presence_str_any(obj, &["NetworkInterfaceDescription", "Description"]),
        created_time: cloud_time_presence(
            as_str_opt(obj.get("CreatedTime")).as_deref(),
            "NetworkInterface.CreatedTime",
        ),
        tags: presence_tags(obj, "TagSet"),
        rules_state: RulesState::not_applicable(),
    })
}

fn as_str_opt(value: Option<&Value>) -> Option<String> {
    match value {
        None | Some(Value::Null) => None,
        Some(value) => Some(as_str(Some(value))),
    }
}

pub fn map_vpc_peering(
    obj: &Map<String, Value>,
    ctx: &MapContext<'_>,
) -> Result<VpcPeering, HarvestError> {
    let id = required_id(
        obj,
        "PeeringConnectionId",
        DESCRIBE_VPC_PEERING_CONNECTIONS.name,
        ctx.region,
    )?;
    let name = {
        let name = as_str(obj.get("PeeringConnectionName"));
        if name.is_empty() { id.clone() } else { name }
    };

    Ok(VpcPeering {
        src_resource_id: id.clone(),
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: presence_str_any(obj, &["SourceVpcId", "VpcId"]),
        vpc_account_id: {
            let reported = presence_str_any(obj, &["SourceUin", "SourceAccountId"]);
            if reported.is_absent() && !ctx.account_id.is_empty() {
                Presence::Present(ctx.account_id.to_string())
            } else {
                reported
            }
        },
        vpc_region: {
            let reported = presence_str_any(obj, &["SourceRegion"]);
            if reported.is_absent() {
                Presence::Present(ctx.region.to_string())
            } else {
                reported
            }
        },
        peer_vpc_id: presence_str_any(obj, &["DestinationVpcId", "PeerVpcId"]),
        peer_account_id: presence_str_any(obj, &["DestinationUin", "PeerUin", "PeerAccountId"]),
        peer_region: presence_str_any(obj, &["DestinationRegion", "PeerRegion", "PeerRegionName"]),
        status: presence_str_any(obj, &["State", "Status"]),
        bandwidth_mbps: presence_i64(obj, "Bandwidth"),
        charge_type: presence_str_any(obj, &["ChargeType"]),
        qos_level: presence_str_any(obj, &["QosLevel", "Qos"]),
        description: presence_str_any(obj, &["PeeringConnectionDescription", "Description"]),
        created_time: cloud_time_presence(
            as_str_opt(obj.get("CreateTime").or_else(|| obj.get("CreatedTime"))).as_deref(),
            "VpcPeering.CreateTime",
        ),
        tags: presence_tags_any(obj, &["TagSet", "Tags"]),
        rules_state: RulesState::not_applicable(),
    })
}

pub fn map_ccn_attachment(
    obj: &Map<String, Value>,
    ccn_id: &str,
) -> Result<CloudNetworkAttachment, HarvestError> {
    let instance_id = required_id(obj, "InstanceId", DESCRIBE_CCN_ATTACHED_INSTANCES.name, "")?;
    let reported = as_str(obj.get("InstanceType"));
    let instance_type = normalize_attachment_instance_type(&reported).to_string();
    Ok(CloudNetworkAttachment {
        identity_key: format!("{ccn_id}:{instance_type}:{instance_id}"),
        instance_type,
        reported_instance_type: presence_str(obj, "InstanceType"),
        instance_id,
        instance_name: presence_str(obj, "InstanceName"),
        instance_region: presence_str(obj, "InstanceRegion"),
        instance_account_id: presence_str_any(obj, &["InstanceAccountId", "InstanceUin", "Uin"]),
        status: presence_str_any(obj, &["State", "Status"]),
        attached_at: cloud_time_presence(
            as_str_opt(obj.get("AttachedTime")).as_deref(),
            "CloudNetworkAttachment.AttachedTime",
        ),
        route_table_id: presence_str_any(obj, &["RouteTableId", "RouteTableIds"]),
        cidrs: presence_cidrs(obj, &["Cidrs", "CidrBlocks", "CidrBlock"]),
        cloud_network_account_id: presence_str_any(
            obj,
            &["CcnUin", "CcnAccountId", "OwnerUin", "OwnerAccountId"],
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
    let id = required_id(obj, "CcnId", DESCRIBE_CCNS.name, ctx.region)?;
    let name = {
        let name = as_str(obj.get("CcnName"));
        if name.is_empty() { id.clone() } else { name }
    };
    Ok(CloudNetwork {
        src_resource_id: id,
        resource_name: name,
        account_id: ctx.account_id.to_string(),
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        status: presence_str_any(obj, &["State", "Status"]),
        bandwidth_mode: presence_str(obj, "BandwidthMode"),
        route_mode: presence_str(obj, "RouteMode"),
        instance_count: presence_i64(obj, "InstanceCount"),
        qos_level: presence_str(obj, "QosLevel"),
        charge_type: presence_str(obj, "ChargeType"),
        metering_type: presence_str(obj, "MeteringType"),
        bandwidth_limit_type: presence_str(obj, "BandwidthLimitType"),
        route_table_count: presence_i64(obj, "RouteTableCount"),
        description: presence_str_any(obj, &["Description", "CcnDescription"]),
        created_time: cloud_time_presence(
            as_str_opt(first_present(obj, &["CreateTime", "CreatedTime"])).as_deref(),
            "CloudNetwork.CreateTime",
        ),
        tags: presence_tags(obj, "TagSet"),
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
        description: presence_str_any(obj, &["SecurityGroupDesc", "Description"]),
        resource_group_id: presence_str_any(obj, &["ProjectId", "ResourceGroupId"]),
        created_time: cloud_time_presence(
            as_str_opt(obj.get("CreatedTime")).as_deref(),
            "SecurityGroup.CreatedTime",
        ),
        tags: presence_tags(obj, "TagSet"),
        rules_state: RulesState::not_collected(&["ingress", "egress"]),
    })
}

fn map_nat_public_ip_set(obj: &Map<String, Value>) -> Presence<Vec<NatGatewayPublicIp>> {
    let key = ["PublicIpAddressSet", "PublicIpAddresses"]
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
                            &["PublicIpAddress", "Address", "IpAddress"],
                        ),
                        address_id: presence_str_any(
                            inner,
                            &["AddressId", "PublicIpAddressId", "Id"],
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
        let name = as_str(obj.get("NatGatewayName"));
        if name.is_empty() {
            let fallback = as_str(obj.get("Name"));
            if fallback.is_empty() {
                id.clone()
            } else {
                fallback
            }
        } else {
            name
        }
    };
    Ok(NatGateway {
        src_resource_id: id,
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: presence_str(obj, "VpcId"),
        subnet_id: presence_str_any(obj, &["SubnetId", "SubvpcId"]),
        zone: presence_str_any(obj, &["Zone", "ZoneId"]),
        nat_type: presence_str_any(obj, &["NatType", "NatGatewayType"]),
        status: presence_str_any(obj, &["State", "Status"]),
        network_state: presence_str_any(obj, &["NetworkState"]),
        spec: presence_str_any(obj, &["Spec", "InternetChargeType"]),
        bandwidth_mbps: presence_i64(obj, "Bandwidth"),
        internet_max_bandwidth_out: presence_i64(obj, "InternetMaxBandwidthOut"),
        max_concurrent_connection: presence_i64(obj, "MaxConcurrentConnection"),
        public_ip_addresses: presence_string_list_any(
            obj,
            &["PublicIpAddressSet", "PublicIpAddresses"],
        ),
        public_ip_address_set: map_nat_public_ip_set(obj),
        security_group_ids: presence_string_list_any(
            obj,
            &["SecurityGroupSet", "SecurityGroupIds", "GroupSet"],
        ),
        description: presence_str_any(obj, &["Description", "NatGatewayDescription"]),
        created_time: cloud_time_presence(
            as_str_opt(obj.get("CreatedTime")).as_deref(),
            "NatGateway.CreatedTime",
        ),
        tags: presence_tags(obj, "TagSet"),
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
        let name = as_str(obj.get("LoadBalancerName"));
        if name.is_empty() { id.clone() } else { name }
    };
    Ok(LoadBalancer {
        src_resource_id: id,
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: presence_str_any(obj, &["VpcId", "UnVpcId"]),
        subnet_id: presence_str_any(obj, &["SubnetId", "UnSubnetId"]),
        zone: presence_str_any(obj, &["Zone", "MasterZoneId", "ZoneId"]),
        load_balancer_type: presence_str_any(obj, &["LoadBalancerType", "LoadBalancerTypeName"]),
        forward: presence_i64(obj, "Forward"),
        domain: presence_str(obj, "Domain"),
        status: presence_str_any(obj, &["Status", "LoadBalancerStatus", "State"]),
        status_time: cloud_time_presence(
            as_str_opt(first_present(obj, &["StatusTime"])).as_deref(),
            "LoadBalancer.StatusTime",
        ),
        resource_group_id: presence_str_any(obj, &["ProjectId", "ResourceGroupId"]),
        security_group_ids: presence_string_list_any(
            obj,
            &["SecurityGroupIds", "SecurityGroupSet", "GroupSet"],
        ),
        load_balancer_vips: presence_string_list_any(obj, &["LoadBalancerVips", "Vips", "Address"]),
        vip_isp: presence_str_any(obj, &["VipIsp", "VipISP"]),
        charge_type: presence_str_any(obj, &["ChargeType", "InternetChargeType"]),
        created_time: cloud_time_presence(
            as_str_opt(first_present(obj, &["CreateTime", "CreatedTime"])).as_deref(),
            "LoadBalancer.CreateTime",
        ),
        tags: presence_tags_any(obj, &["TagSet", "Tags"]),
        rules_state: RulesState::not_collected(&["listeners", "rules"]),
    })
}

pub fn map_network_acl(
    obj: &Map<String, Value>,
    ctx: &MapContext<'_>,
) -> Result<NetworkAcl, HarvestError> {
    let id = required_id(
        obj,
        "NetworkAclId",
        super::network::DESCRIBE_NETWORK_ACLS.name,
        ctx.region,
    )?;
    let name = {
        let name = as_str(obj.get("NetworkAclName"));
        if name.is_empty() { id.clone() } else { name }
    };
    let subnet_ids = presence_string_list_any(obj, &["SubnetSet", "SubnetIds"]);
    Ok(NetworkAcl {
        src_resource_id: id,
        resource_name: name,
        region: ctx.region.to_string(),
        region_name: ctx.region_name.to_string(),
        vpc_id: presence_str(obj, "VpcId"),
        subnet_ids,
        description: presence_str_any(obj, &["Description", "NetworkAclDescription"]),
        created_time: cloud_time_presence(
            as_str_opt(obj.get("CreatedTime")).as_deref(),
            "NetworkAcl.CreatedTime",
        ),
        tags: presence_tags(obj, "TagSet"),
        rules_state: RulesState::not_collected(&["ingress", "egress"]),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    static EMPTY: std::sync::LazyLock<std::collections::BTreeMap<String, String>> =
        std::sync::LazyLock::new(std::collections::BTreeMap::new);

    fn ctx() -> MapContext<'static> {
        MapContext {
            region: "ap-guangzhou",
            region_name: "华南地区(广州)",
            projects: &EMPTY,
            account_id: "1300000000",
        }
    }

    #[test]
    fn maps_eni_fields_and_tristate() {
        let value = json!({
            "NetworkInterfaceId": "eni-1",
            "NetworkInterfaceName": "",
            "VpcId": "vpc-1",
            "SubnetId": "subnet-1",
            "Zone": "ap-guangzhou-6",
            "MacAddress": "00:11:22:33:44:55",
            "Primary": true,
            "State": "AVAILABLE",
            "NetworkState": "ATTACHED",
            "NetworkInterfaceDescription": "primary",
            "CreatedTime": "2026-10-01 10:00:00",
            "Attachment": {
                "InstanceId": "ins-1",
                "BusinessType": "CVM",
                "DeviceIndex": 1,
                "AttachTime": "2026-10-01 10:00:00"
            },
            "PrivateIpAddressSet": [
                {"PrivateIpAddress": "10.0.1.10", "Primary": true, "PublicIpAddress": "203.0.113.10", "AddressId": "eip-1"},
                {"PrivateIpAddress": "10.0.1.11", "Primary": false}
            ],
            "Ipv6AddressSet": [{"Address": "2408::1"}],
            "GroupSet": ["sg-1"],
            "TagSet": [{"Key": "env", "Value": "prod"}]
        });
        let eni = map_network_interface(value.as_object().unwrap(), &ctx()).unwrap();
        assert_eq!(eni.src_resource_id, "eni-1");
        assert_eq!(eni.resource_name, "eni-1");
        assert_eq!(eni.instance_id, Presence::Present("ins-1".into()));
        assert_eq!(eni.is_primary, Presence::Present(true));
        assert_eq!(eni.network_state, Presence::Present("ATTACHED".into()));
        assert_eq!(eni.attachment_business, Presence::Present("CVM".into()));
        assert_eq!(eni.device_index, Presence::Present(1));
        assert_eq!(
            eni.attached_at,
            Presence::Present("2026-10-01T10:00:00Z".into())
        );
        assert_eq!(eni.private_ips.value().unwrap().len(), 2);
        assert_eq!(
            eni.private_ips.value().unwrap()[0].public_ip_address,
            Presence::Present("203.0.113.10".into())
        );
        assert_eq!(
            eni.private_ips.value().unwrap()[0].address_id,
            Presence::Present("eip-1".into())
        );
        assert!(
            eni.private_ips.value().unwrap()[1]
                .public_ip_address
                .is_absent()
        );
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
        assert_eq!(
            eni.rules_state.state,
            harvest_core::model::RuleCollectionState::NotApplicable
        );
    }

    #[test]
    fn maps_peering_and_ccn_attachment_identity() {
        let value = json!({
            "PeeringConnectionId": "pcx-1",
            "PeeringConnectionName": "peer-a",
            "SourceVpcId": "vpc-1",
            "PeerVpcId": "vpc-2",
            "DestinationVpcId": "vpc-2",
            "DestinationUin": "1300000001",
            "DestinationRegion": "ap-shanghai",
            "State": "ACTIVE",
            "Bandwidth": 100,
            "ChargeType": "POSTPAID_BY_HOUR",
            "QosLevel": "BGP",
            "CreateTime": "2026-10-01 10:00:00",
            "TagSet": [{"Key": "env", "Value": "prod"}]
        });
        let peering = map_vpc_peering(value.as_object().unwrap(), &ctx()).unwrap();
        assert_eq!(peering.vpc_id, Presence::Present("vpc-1".into()));
        assert_eq!(
            peering.vpc_account_id,
            Presence::Present("1300000000".into())
        );
        assert_eq!(
            peering.peer_account_id,
            Presence::Present("1300000001".into())
        );
        assert_eq!(peering.peer_region, Presence::Present("ap-shanghai".into()));
        assert_eq!(peering.bandwidth_mbps, Presence::Present(100));
        assert_eq!(
            peering.charge_type,
            Presence::Present("POSTPAID_BY_HOUR".into())
        );
        assert_eq!(peering.qos_level, Presence::Present("BGP".into()));
        assert_eq!(peering.tags.value().unwrap().len(), 1);

        let attachment = json!({
            "InstanceId": "vpc-2",
            "InstanceType": "VPC",
            "InstanceName": "peer-vpc",
            "InstanceRegion": "ap-shanghai",
            "State": "ATTACHED",
            "AttachedTime": "2026-10-01 10:00:00",
            "RouteTableId": "rtb-1",
            "CcnUin": "1300000000",
            "CidrBlock": "10.0.0.0/16"
        });
        let mapped = map_ccn_attachment(attachment.as_object().unwrap(), "ccn-1").unwrap();
        assert_eq!(mapped.instance_type, "vpc");
        assert_eq!(mapped.identity_key, "ccn-1:vpc:vpc-2");
        assert_eq!(
            mapped.reported_instance_type,
            Presence::Present("VPC".into())
        );
        assert_eq!(
            mapped.cidrs.value().unwrap(),
            &vec!["10.0.0.0/16".to_string()]
        );
        assert_eq!(
            mapped.cloud_network_account_id,
            Presence::Present("1300000000".into())
        );
    }

    #[test]
    fn rule_bearing_objects_default_to_not_collected() {
        let sg = map_security_group(
            json!({"SecurityGroupId": "sg-1", "SecurityGroupName": "web"})
                .as_object()
                .unwrap(),
            &ctx(),
        )
        .unwrap();
        assert_eq!(
            sg.rules_state.state,
            harvest_core::model::RuleCollectionState::NotCollected
        );
        assert_eq!(sg.rules_state.parts.len(), 2);

        let nat = map_nat_gateway(
            json!({
                "NatGatewayId": "nat-1",
                "SubnetId": "subnet-1",
                "NetworkState": "NORMAL",
                "InternetMaxBandwidthOut": 100,
                "MaxConcurrentConnection": 1000000,
                "PublicIpAddressSet": [{"PublicIpAddress": "203.0.113.10", "AddressId": "eip-1"}]
            })
            .as_object()
            .unwrap(),
            &ctx(),
        )
        .unwrap();
        assert_eq!(
            nat.public_ip_addresses.value().unwrap(),
            &vec!["203.0.113.10".to_string()]
        );
        assert_eq!(nat.subnet_id, Presence::Present("subnet-1".into()));
        assert_eq!(nat.network_state, Presence::Present("NORMAL".into()));
        assert_eq!(nat.internet_max_bandwidth_out, Presence::Present(100));
        assert_eq!(nat.max_concurrent_connection, Presence::Present(1000000));
        assert_eq!(
            nat.public_ip_address_set.value().unwrap()[0].address_id,
            Presence::Present("eip-1".into())
        );
        assert_eq!(nat.rules_state.parts.len(), 2);

        let acl = map_network_acl(
            json!({"NetworkAclId": "acl-1", "SubnetSet": [{"SubnetId": "subnet-1"}]})
                .as_object()
                .unwrap(),
            &ctx(),
        )
        .unwrap();
        assert_eq!(
            acl.subnet_ids.value().unwrap(),
            &vec!["subnet-1".to_string()]
        );
        assert_eq!(acl.rules_state.parts.len(), 2);
    }

    #[test]
    fn maps_security_group_ids_from_strings_and_objects() {
        for group_set in [
            json!(["sg-1", "sg-2"]),
            json!([{"SecurityGroupId": "sg-1"}, {"GroupId": "sg-2"}]),
        ] {
            let value = json!({"NetworkInterfaceId": "eni-1", "GroupSet": group_set});
            let eni = map_network_interface(value.as_object().unwrap(), &ctx()).unwrap();
            assert_eq!(
                eni.security_group_ids.value().unwrap(),
                &vec!["sg-1".to_string(), "sg-2".to_string()]
            );
        }
    }

    #[test]
    fn maps_load_balancer_fields() {
        let value = json!({
            "LoadBalancerId": "lb-1",
            "LoadBalancerName": "web-clb",
            "VpcId": "vpc-1",
            "SubnetId": "subnet-1",
            "Zone": "ap-guangzhou-6",
            "LoadBalancerType": "OPEN",
            "Forward": 1,
            "Domain": "lb.example.com",
            "Status": "OPEN",
            "StatusTime": "2026-10-01 10:00:00",
            "ProjectId": "0",
            "SecurityGroupIds": ["sg-1"],
            "LoadBalancerVips": ["203.0.113.30"],
            "VipIsp": "BGP",
            "ChargeType": "POSTPAID_BY_HOUR",
            "CreateTime": "2026-10-01 10:00:00",
            "TagSet": [{"Key": "env", "Value": "prod"}]
        });
        let lb = map_load_balancer(value.as_object().unwrap(), &ctx()).unwrap();
        assert_eq!(lb.src_resource_id, "lb-1");
        assert_eq!(lb.load_balancer_type, Presence::Present("OPEN".into()));
        assert_eq!(lb.forward, Presence::Present(1));
        assert_eq!(
            lb.load_balancer_vips.value().unwrap(),
            &vec!["203.0.113.30".to_string()]
        );
        assert_eq!(lb.vip_isp, Presence::Present("BGP".into()));
        assert_eq!(lb.resource_group_id, Presence::Present("0".into()));
        assert_eq!(lb.rules_state.parts.len(), 2);
    }

    #[test]
    fn optional_fields_keep_tristate() {
        let value =
            json!({"NetworkInterfaceId": "eni-1", "PrivateIpAddressSet": null, "VpcId": null});
        let eni = map_network_interface(value.as_object().unwrap(), &ctx()).unwrap();
        assert!(eni.private_ips.is_null());
        assert!(eni.vpc_id.is_null());
        assert!(eni.tags.is_absent());
    }
}
