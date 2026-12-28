# 腾讯云只读子账号与权限（wist-harvest）

> 目标：给 `wist-harvest` 一个**只读 CAM 子账号**，权限刚好够采资产 + 拉账单（成本）。
> 适用：`wist-harvest`（`vendor = "TENCENT_CLOUD"`）；账单链路（` CBILL: ` 帧）另需计费只读。

## 0. 快速清单

1. 在 CAM 建一个**子账号**，只开**编程访问**（API 密钥），不要控制台登录；
2. 建议直接挂系统策略 `QcloudCVMReadOnlyAccess` + `QcloudVPCReadOnlyAccess` +
   `QcloudTagReadOnlyAccess` + `QcloudBillingReadOnlyAccess`（策略名称以控制台为准；
   也可以用 §3.3 自定义最小权限策略替代）；
3. `billing_account` 写主账号 **UIN**（不是 SecretId），并确认子账号有对应资源的可见范围；
4. 把 SecretId / SecretKey 写进 `.wist/sec-value.yml` 的 `tencent_secret_id` /
   `tencent_secret_key`（或按栈约定放置），数据源里写 `vendor = "TENCENT_CLOUD"`；
5. 用 `tccli` 按 §5.1 逐条验接口，再跑一次 `wist-harvest once`。

> **权限不足不会让容器起不来**：`harvest` 照样启动并保持 healthy。缺少某一类资产的
> 权限时，该类进入 `coverage.type_states`（`state = "failed"`、`error_class = "permission_denied"`），
> 其余类型仍会正常发布；只有**所有类型都失败/未采集**的轮次才 `Aborted`（零帧）。
> 所以「容器 healthy」或「部分资产有数据」**不能**当作「权限没问题」，必须按 §5 逐条验接口。

## 1. 采集器实际调用哪些接口

资产链路（库存）：

| 资产 | 腾讯云 API | CAM action |
| --- | --- | --- |
| `CLOUD_HOST` | `cvm.DescribeInstances` | `cvm:DescribeInstances` |
| 地域解析（`regions = "auto"`） | `cvm.DescribeRegions` | `cvm:DescribeRegions` |
| `EIP` | `vpc.DescribeAddresses` | `vpc:DescribeAddresses` |
| `VPC` | `vpc.DescribeVpcs` | `vpc:DescribeVpcs` |
| `SUB_NET` | `vpc.DescribeSubnets` + `vpc.DescribeNetworkAcls` | `vpc:DescribeSubnets`、`vpc:DescribeNetworkAcls` |
| `NETWORK_INTERFACE` | `vpc.DescribeNetworkInterfaces` | `vpc:DescribeNetworkInterfaces` |
| `VPC_PEERING` | `vpc.DescribeVpcPeeringConnections` | `vpc:DescribeVpcPeeringConnections` |
| `CLOUD_NETWORK` | `vpc.DescribeCcns` + `vpc.DescribeCcnAttachedInstances` | `vpc:DescribeCcns`、`vpc:DescribeCcnAttachedInstances` |
| `SECURITY_GROUP` | `vpc.DescribeSecurityGroups` | `vpc:DescribeSecurityGroups` |
| `NAT_GATEWAY` | `vpc.DescribeNatGateways` | `vpc:DescribeNatGateways` |
| `NETWORK_ACL` | `vpc.DescribeNetworkAcls` | `vpc:DescribeNetworkAcls` |
| `LOAD_BALANCER` | `clb.DescribeLoadBalancers` | `clb:DescribeLoadBalancers` |
| 项目名称（非阻断） | `tag.DescribeProjects` | `tag:DescribeProjects` |
| 账号身份（覆盖范围 / 退役判定） | `sts.GetCallerIdentity` | 不需要额外授权 |

成本链路（`cost` 子命令 / `run --cost` 常驻循环；走数据面，帧标记 ` CBILL: `）：

| 数据 | 腾讯云 API | CAM action |
| --- | --- | --- |
| 按日扣费明细 | `billing.DescribeBillDetail` | `billing:DescribeBillDetail` |
| 月度资源汇总 | `billing.DescribeBillResourceSummary` | `billing:DescribeBillResourceSummary` |

说明：

- `CLOUD_NETWORK`（CCN）是账号级全局资源：采集器在 `region = "global"` 工作项里每轮
  调用一次，不传地域；每个 CCN 再分页拉取关联实例并嵌套到行内。
- `SECURITY_GROUP` / `NAT_GATEWAY` / `NETWORK_ACL` / `LOAD_BALANCER` 本轮只采对象、绑定/关联与
  VIP 基础信息，规则明细后置（`rules_state = not_collected`），不需要规则/监听器查询接口的权限。
- `DescribeProjects` 失败只记 warn，`project_id` 保留、名称置空，不阻断库存；
  `GetCallerIdentity` 失败也不阻断采集，但快照不带 `coverage.account`，下游不会用它做退役判定。
- `DescribeRegions` 失败（`regions = "auto"` 且无可用地域）属于本轮范围无法确定，会让整轮失败；
  固定 `regions` 时不调用它。

## 2. 创建子账号与 API 密钥

### 控制台

1. 主账号登录 → **访问管理 CAM** → 用户 → 用户列表 → **新建用户**；
2. 自定义创建，访问方式只勾选 **编程访问**（不要勾选控制台访问）；
3. 创建后立即保存 `SecretId` / `SecretKey`（SecretKey 只显示一次）；
4. 在「权限」里按下一节授权。

子账号需要能列出目标资源：如果资源按项目隔离，确认子账号可见范围/策略里的
`resource` 覆盖目标项目或使用 `*`（只读策略通常为 `*`）。

## 3. 授权

### 3.1 系统策略（最省事）

| 策略 | 覆盖 |
| --- | --- |
| `QcloudCVMReadOnlyAccess` | CVM 实例、地域 |
| `QcloudVPCReadOnlyAccess` | EIP / VPC / 子网 / ENI / 对等连接 / CCN / 安全组 / NAT / 网络 ACL |
| `QcloudCLBReadOnlyAccess` | 负载均衡 CLB 实例基础信息与 VIP（`clb:DescribeLoadBalancers`） |
| `QcloudTagReadOnlyAccess` | 标签/项目（`tag:DescribeProjects`） |
| `QcloudBillingReadOnlyAccess` | 账单（只有 `cost` 需要） |

> 系统策略名称以腾讯云控制台为准；若某条策略不可用（例如只想要最小权限），直接用 §3.3
> 自定义策略即可。

### 3.2 自定义最小权限（推荐）

资产只读策略（不包含账单）：

```json
{
  "version": "2.0",
  "statement": [
    {
      "effect": "allow",
      "action": [
        "cvm:DescribeRegions",
        "cvm:DescribeInstances",
        "vpc:DescribeAddresses",
        "vpc:DescribeVpcs",
        "vpc:DescribeSubnets",
        "vpc:DescribeNetworkAcls",
        "vpc:DescribeNetworkInterfaces",
        "vpc:DescribeVpcPeeringConnections",
        "vpc:DescribeCcns",
        "vpc:DescribeCcnAttachedInstances",
        "vpc:DescribeSecurityGroups",
        "vpc:DescribeNatGateways",
        "clb:DescribeLoadBalancers",
        "tag:DescribeProjects"
      ],
      "resource": ["*"]
    }
  ]
}
```

账单单独一条（只有 `cost` 需要）：

```json
{
  "version": "2.0",
  "statement": [
    {
      "effect": "allow",
      "action": [
        "billing:DescribeBillDetail",
        "billing:DescribeBillResourceSummary"
      ],
      "resource": ["*"]
    }
  ]
}
```

### 3.3 可选的收紧项

- **限制来源 IP**（采集器出口 IP 固定时）：在 CAM 策略里加 `ip_equal` 条件；
- **不要用地域条件去卡权限**：腾讯云各产品的 CAM 条件键支持不一致，地域边界请写在
  数据源的 `regions` 里；否则 `regions = "auto"` 会打到被拒地域并让对应类型失败；
- 检查是否有关联的权限边界 / 组织 SCP 额外拦截。

## 4. 接入 wist-harvest

数据源里凭据只写「从哪读」，不写值：

```toml
vendor = "TENCENT_CLOUD"
billing_account = "100000000000"   # 主账号 UIN，不是 SecretId

[credential]
secret_id  = { env = "SEC_TENCENT_SECRET_ID" }
secret_key = { env = "SEC_TENCENT_SECRET_KEY" }
# 或 0600 文件：
# secret_id  = { file = "/etc/wist-harvest/secrets/tencent.json", field = "secret_id" }
# secret_key = { file = "/etc/wist-harvest/secrets/tencent.json", field = "secret_key" }
```

完整样例见 [`examples/tencent-cloud-prod.toml`](examples/tencent-cloud-prod.toml)。
网关栈的密钥文件约定见仓库根 `README.md` 的「接入网关」一节的说明（阿里云账号样例见
[`aliyun-account.md`](aliyun-account.md)）。

## 5. 验证

### 5.1 用 `tccli` 验权限

**验收标准：下面每一条都成功**。任何一条报错，就先回 §3 核对策略，不要先去查采集器。

```bash
# 账号身份（失败只影响退役判定，不影响采集）
tccli sts GetCallerIdentity

# 地域
tccli cvm DescribeRegions

# 资产：各取 1 条
tccli cvm DescribeInstances --Region ap-guangzhou --Limit 1
tccli vpc DescribeAddresses --Region ap-guangzhou --Limit 1
tccli vpc DescribeVpcs --Region ap-guangzhou --Limit 1
tccli vpc DescribeSubnets --Region ap-guangzhou --Limit 1
tccli vpc DescribeNetworkAcls --Region ap-guangzhou --Limit 1
tccli vpc DescribeNetworkInterfaces --Region ap-guangzhou --Limit 1
tccli vpc DescribeVpcPeeringConnections --Region ap-guangzhou --Limit 1
tccli vpc DescribeSecurityGroups --Region ap-guangzhou --Limit 1
tccli vpc DescribeNatGateways --Region ap-guangzhou --Limit 1
tccli clb DescribeLoadBalancers --Region ap-guangzhou --Limit 1

# CCN 是账号级全局接口；DescribeCcnAttachedInstances 需要 --CcnId
tccli vpc DescribeCcns --Limit 1
# tccli vpc DescribeCcnAttachedInstances --CcnId ccn-xxx --Limit 1

# 项目名称（失败不阻断库存，仅名称为空）
tccli tag DescribeProjects --AllList 1 --Limit 1

# 账单（只有 cost 需要）
tccli billing DescribeBillDetail --PeriodType byDay --BeginTime 2026-10-01 --EndTime 2026-10-02 --Limit 1
tccli billing DescribeBillResourceSummary --PeriodType byMonth --Month 2026-10 --Limit 1
```

### 5.2 用采集器验

```bash
# 离线自检：配置、凭据文件、目录、端点形态（不调云 API）
wist-harvest diagnose --config ... --source ... --quiet

# 真实采一轮：退出码 0 = Done；2 = Aborted（看报告）；3 = 配置/凭据/数据源初始化失败
wist-harvest once --config ... --source ...
```

期望 `once` 输出 `"state": "Done"`、`"published": true`；报告里的 `type_states` 逐类型为
`complete`（某类权限不足会是 `failed` / `error_class = permission_denied`，其余类型仍发布）。

## 6. 常见错误

### 6.1 `AuthFailure.*` / `UnauthorizedOperation`

```text
[auth] UnauthorizedOperation: You are not authorized to perform this operation.
```

含义：当前 SecretId 所属子账号没有对应 action 的 CAM 权限，或密钥错误/被禁用。

> CAM 权限不足**不会**让容器启动失败：`harvest` 仍然会启动并保持 healthy。权限不足只影响
> 对应的资产类型（快照 `type_states[<TYPE>]` 为 `failed`，`error_class = permission_denied`），
> 其他类型照常发布；只有所有类型都失败/未采集的轮次才会 `Aborted`（零帧，报告里记 `[auth]`）。
> 启动失败优先看 `harvest-bootstrap` 日志（身份 / 网关 / standing），不要把两者混在一起。

排查顺序：

1. 确认 SecretId 属于哪个子账号（CAM → 用户 → 用户详情 → 安全 → API 密钥）；
2. 看子账号是否挂上了 §3.1 的策略，或自定义策略是否包含全部 action；
3. 按 §5.1 逐条验接口 —— `DescribeRegions`、`GetCallerIdentity` 成功**不代表**有
   `DescribeVpcPeerConnections` / `DescribeCcns` / 安全组等权限；
4. 检查权限边界 / 组织 SCP / 资源级条件（项目、地域、IP）；
5. 确认 `billing:DescribeBillDetail` / `DescribeBillResourceSummary` 是否单独授权
   （资产全绿不代表账单有权）。

### 6.2 `RequestLimitExceeded` / `TooManyRequests`

云侧限流。采集器会按 `ErrorClass::RateLimited` 重试；持续出现就把
`harvest.toml` 的 `[rate] default_qps` 调低。

### 6.3 `AuthFailure.SecretIdNotFound` / `AuthFailure.SignatureFailure`

- SecretId 写错、被禁用或已删除；
- SecretKey 更新后没有同步到 `.wist/sec-value.yml`；
- 主机时间偏差过大（签名时间窗），校准 NTP。

### 6.4 某类资产为空：类型级 `failed`

采集器默认 `allow_empty = false`：某一类资产（例如账号里确实没有 NAT 网关）整类 0 行时，
该类型记为 `failed`（`error_class = integrity`），避免把「没采到」当成「都不存在了」；
其余类型仍会正常发布。只有所有类型都 `failed`/`skipped` 时整轮才 `Aborted`。

如果账号确实没有该类资产，在 `harvest.toml` 显式放行对应类型（十一类资产都可用）：

```toml
allow_empty = ["EIP"]     # 或 true（会同时关掉全部类型的保护）
```
