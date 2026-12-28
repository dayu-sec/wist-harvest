# 阿里云只读账号与权限（wist-harvest）

> 目标：给 `wist-harvest` 一个**只读 RAM 用户**，权限刚好够采资产 + 拉账单（成本）。
> 适用：`wist-harvest >= 0.8.0`（`vendor = "ALIYUN"`）；账单链路（` CBILL: ` 帧）需 `>= 0.9.0`。

## 0. 快速清单

1. 建一个 RAM 用户，**只开 OpenAPI 调用访问**，不要控制台登录；
2. 挂 `AliyunECSReadOnlyAccess` + `AliyunVPCReadOnlyAccess` + `AliyunSLBReadOnlyAccess` + `AliyunBSSReadOnlyAccess`；采云企业网（CEN）时再加 `AliyunCBNReadOnlyAccess`（控制台没有该策略就用 §3.3 自定义策略里的 `cbn:*` 两条）；对等连接使用 `vpc:ListVpcPeerConnections`，若系统策略未覆盖需在自定义策略里补上；
3. **建完立刻核对**：`aliyun ram ListPoliciesForUser --UserName <u>` 必须看到上述策略（新账号默认**零策略**）；
4. 把 AccessKey 写进 `.wist/sec-value.yml` 的 `ali_secretid` / `ali_secretkey`；
5. 数据源写 `vendor = "ALIYUN"`、`source_code = "aliyun-prod"`；
6. 用 `aliyun ecs DescribeInstances` 和 `wist-harvest once` 各验一次。

> **权限不足不会让容器起不来**：`harvest` 照样启动并保持 healthy。缺少某一类资产的
> 权限时，该类进入 `coverage.type_states`（`state = "failed"`、`error_class = "permission_denied"`），
> 其余类型仍会正常发布；只有**所有类型都失败/未采集**的轮次才 `Aborted`（零帧）。
> 所以「容器 healthy」或「部分资产有数据」**不能**当作「权限没问题」，必须按 §5 逐条验接口。

## 1. 采集器实际调用哪些接口

资产链路（库存）：

| 资产 | 阿里云 API | RAM action |
| --- | --- | --- |
| `CLOUD_HOST` | `ecs.DescribeInstances` | `ecs:DescribeInstances` |
| 地域解析（`regions = "auto"`） | `ecs.DescribeRegions` | `ecs:DescribeRegions` |
| `EIP` | `vpc.DescribeEipAddresses` | `vpc:DescribeEipAddresses` |
| `VPC` | `vpc.DescribeVpcs` | `vpc:DescribeVpcs` |
| `SUB_NET` | `vpc.DescribeVSwitches` | `vpc:DescribeVSwitches` |
| `NETWORK_INTERFACE` | `ecs.DescribeNetworkInterfaces` | `ecs:DescribeNetworkInterfaces` |
| `VPC_PEERING` | `vpcpeer.ListVpcPeerConnections` | `vpc:ListVpcPeerConnections` |
| `CLOUD_NETWORK` | `cbn.DescribeCens` + `cbn.DescribeCenAttachedChildInstances` | `cbn:DescribeCens`、`cbn:DescribeCenAttachedChildInstances` |
| `SECURITY_GROUP` | `ecs.DescribeSecurityGroups` | `ecs:DescribeSecurityGroups` |
| `NAT_GATEWAY` | `vpc.DescribeNatGateways` | `vpc:DescribeNatGateways` |
| `NETWORK_ACL` | `vpc.DescribeNetworkAcls` | `vpc:DescribeNetworkAcls` |
| `LOAD_BALANCER` | `slb.DescribeLoadBalancers` | `slb:DescribeLoadBalancers` |
| 账号身份（覆盖范围 / 退役判定） | `sts.GetCallerIdentity` | 不需要授权 |

> `CLOUD_NETWORK`（CEN）是账号级全局资源：采集器在 `region = "global"` 工作项里每轮
> 调用一次，不传 `RegionId`；每个 CEN 再分页拉取关联子实例。`SECURITY_GROUP` /
> `NAT_GATEWAY` / `NETWORK_ACL` / `LOAD_BALANCER` 本轮只采对象、绑定/关联与 VIP
> 基础信息，规则明细后置（`rules_state = not_collected`），不需要规则/监听器查询接口的权限。

成本链路（`cost` 子命令 / `run --cost` 常驻循环；走数据面，帧标记 ` CBILL: `）：

| 数据 | 阿里云 API | RAM action |
| --- | --- | --- |
| 账号账单 | `bssopenapi.QueryAccountBill` | `bss:QueryAccountBill` |

> `sts:GetCallerIdentity` 不需要显式授权。拿不到它不会阻断采集，但本轮快照不会带
> `coverage.account`，下游**不会用它做退役判定**。

## 2. 创建 RAM 用户

### 控制台

1. 主账号登录 → **访问控制 RAM** → 身份管理 → 用户 → **创建用户**；
2. 登录名建议按站点/客户命名，例如 `harvest-readonly-<site>`；
3. 访问方式：
   - ✅ **OpenAPI 调用访问**（创建 AccessKey）
   - ❌ 不要勾选控制台访问（采集器不需要登录控制台）
4. 创建后立即保存 `AccessKey ID` / `AccessKey Secret`（Secret 只显示一次）；
5. 在「权限管理」里授权（见下一节）。

### CLI（主账号凭据执行）

```bash
aliyun ram CreateUser --UserName harvest-readonly-<site>
aliyun ram CreateAccessKey --UserName harvest-readonly-<site>
```

`CreateAccessKey` 的输出里是 `AccessKeyId` / `AccessKeySecret`。

## 3. 授权

### 3.1 先查现状（新账号默认零策略）

```bash
# 这个 RAM 用户当前挂了哪些策略（期望：下面三条系统策略都在）
aliyun ram ListPoliciesForUser --UserName harvest-readonly-<site>

# 这把 AccessKey 属于谁、是不是被禁用
aliyun ram ListAccessKeys --UserName harvest-readonly-<site>
```

刚建出来的 RAM 用户**一条策略都没有**。此时分别调用两个域，会拿到**不同**的错误码，别混：

| 调用 | 缺权限时的错误码 | 说明 |
| --- | --- | --- |
| `ecs:*` / `vpc:*` | `Forbidden.RAM` | 资源域（ECS/VPC）权限缺失 |
| `bssopenapi.QueryAccountBill` | `NotAuthorized` | 财务域（BSS）权限缺失，**不是** `Forbidden.RAM` |

> 常见漏项：资产能采、账单一直空。原因就是只挂了 ECS/VPC 只读，没挂
> `AliyunBSSReadOnlyAccess` —— 账单走的是独立的 `bssopenapi` 域。

### 3.2 系统策略（最省事）

| 策略 | 覆盖 |
| --- | --- |
| `AliyunECSReadOnlyAccess` | ECS 实例、地域、安全组 |
| `AliyunVPCReadOnlyAccess` | EIP / VPC / 交换机 / 对等连接 / NAT 网关 / 网络 ACL（ENI 在 ECS 域，由 `AliyunECSReadOnlyAccess` 覆盖） |
| `AliyunSLBReadOnlyAccess` | 负载均衡 SLB 实例基础信息与 VIP（`slb:DescribeLoadBalancers`） |
| `AliyunCBNReadOnlyAccess` | 云企业网 CEN（`cbn:DescribeCens` / `cbn:DescribeCenAttachedChildInstances`；若控制台无此策略，用 §3.3 自定义策略里的 `cbn:*` 两条） |
| `AliyunBSSReadOnlyAccess` | 账单（只有 `cost` 需要） |

```bash
aliyun ram AttachPolicyToUser --PolicyType System \
  --PolicyName AliyunECSReadOnlyAccess --UserName harvest-readonly-<site>
aliyun ram AttachPolicyToUser --PolicyType System \
  --PolicyName AliyunVPCReadOnlyAccess --UserName harvest-readonly-<site>
aliyun ram AttachPolicyToUser --PolicyType System \
  --PolicyName AliyunSLBReadOnlyAccess --UserName harvest-readonly-<site>
# 采集 CEN 时才需要（控制台没有该系统策略则跳过，改用自定义策略）
aliyun ram AttachPolicyToUser --PolicyType System \
  --PolicyName AliyunCBNReadOnlyAccess --UserName harvest-readonly-<site>
aliyun ram AttachPolicyToUser --PolicyType System \
  --PolicyName AliyunBSSReadOnlyAccess --UserName harvest-readonly-<site>
```

### 3.3 自定义最小权限（推荐）

只授采集器真正调用的资产接口（共 13 个 action）：

```json
{
  "Version": "1",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "ecs:DescribeRegions",
        "ecs:DescribeInstances",
        "ecs:DescribeNetworkInterfaces",
        "ecs:DescribeSecurityGroups",
        "vpc:DescribeEipAddresses",
        "vpc:DescribeVpcs",
        "vpc:DescribeVSwitches",
        "vpc:ListVpcPeerConnections",
        "vpc:DescribeNatGateways",
        "vpc:DescribeNetworkAcls",
        "slb:DescribeLoadBalancers",
        "cbn:DescribeCens",
        "cbn:DescribeCenAttachedChildInstances"
      ],
      "Resource": "*"
    }
  ]
}
```

成本单独一条：

```json
{
  "Version": "1",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["bss:QueryAccountBill"],
      "Resource": "*"
    }
  ]
}
```

> BSS 的 action 名建议先用 RAM 的「策略模拟器」验证一次；不想确认就直接挂系统策略
> `AliyunBSSReadOnlyAccess`。
>
> 成本走数据面：采集器发 ` CBILL: ` 帧（帧头 `wist.cost.bill.v1`，`vendor` 取
> `ALIYUN`），由计算区的 `wist-cost` 落库 —— 网关栈不存账单。`wist-cost` 的
> `Vendor` 枚举已包含 `ALIYUN`，不需要额外的契约适配。

### 3.4 可选的收紧项

- **限制来源 IP**（采集器出口 IP 固定时）：

  ```json
  "Condition": { "IpAddress": { "acs:SourceIp": ["203.0.113.10/32"] } }
  ```

- **不要用地域条件去卡权限**：`acs:RequestedRegion` 不是所有 ECS/VPC 接口都生效。
  地域边界请写在数据源的 `regions` 里；如果确实用了地域条件，`regions` 必须限制在
  允许的集合内，否则 `regions = "auto"` 会打到被拒的地域并以 `Forbidden.RAM` 中止整轮。
- `cbn:*` 是账号级全局接口，采集器不传地域；**不要**给它们加 `acs:RequestedRegion`
  条件，否则会被拒。

- 检查 Permission Boundary / 资源目录 SCP 没有额外拦截。

## 4. 接入 wist-harvest

### 4.1 单机 / 源码运行

`[credential]` 只写「从哪读」，不写值：

```toml
vendor = "ALIYUN"
# 账单口径（只有跑 cost 需要）。这是账号 ID，不是 AccessKey。
billing_account = "1234567890"

[credential]
access_key_id     = { env = "SEC_ALIYUN_ACCESS_KEY_ID" }
access_key_secret = { env = "SEC_ALIYUN_ACCESS_KEY_SECRET" }
# 或 0600 文件：
# access_key_id     = { file = "/etc/wist-harvest/secrets/aliyun.json", field = "access_key_id" }
# access_key_secret = { file = "/etc/wist-harvest/secrets/aliyun.json", field = "access_key_secret" }
```

完整样例见 [`examples/aliyun-prod.toml`](examples/aliyun-prod.toml)。

### 4.2 网关栈（`wist-gateway-stack`）

密钥与网关共用 `.wist/sec-value.yml`（`gops sec` 维护，`0640`、属组 = 容器 gid）：

```yaml
ali_secretid: LTAI...
ali_secretkey: ...
```

站点值（`values/<sys>/sys_value.yml` 或 `values/value.yml`）：

```yaml
HARVEST_VENDOR: ALIYUN
HARVEST_SOURCE_CODE: aliyun-prod
# 账单账号 ID（阿里云 AccountId）：只有 cost 子命令使用
HARVEST_BILLING_ACCOUNT: "1234567890"
```

栈会渲染成：

```toml
vendor = "ALIYUN"

[credential]
access_key_id     = { file = "/secrets/sec-value.yml", field = "ali_secretid" }
access_key_secret = { file = "/secrets/sec-value.yml", field = "ali_secretkey" }
```

三条纪律：

1. **密钥不进 `.env` / compose 环境**，否则会出现在 `docker inspect` 里；
2. **启用采集时换厂商必须换 `HARVEST_SOURCE_CODE`**：它是下游的资源匹配 / 作用域隔离键，
   沿用 `tencent-cloud-prod` 去采阿里云等于静默错标数据源（`init-harvest.sh` 会拒绝）；
   未启用时允许先选厂商（源文件只渲染注释）；
3. `source_code` 变了就是**新的采集器身份**：旧客户端证书不能复用，需要重新接入
   （见 §6.4）。

## 5. 验证

### 5.1 用阿里云 CLI 验权限

**验收标准：下面每一条都成功**。任何一条报错，就先回 §3.1 核对策略，不要先去查采集器。

```bash
# 账号 ID（不需要额外权限）
aliyun sts GetCallerIdentity

# 地域
aliyun ecs DescribeRegions

# 资产：各取 1 条，重点看有没有 Forbidden.RAM
aliyun ecs DescribeInstances --RegionId cn-hangzhou --PageSize 1
aliyun ecs DescribeSecurityGroups --RegionId cn-hangzhou --PageSize 1
aliyun vpc DescribeEipAddresses --RegionId cn-hangzhou --PageSize 1
aliyun vpc DescribeVpcs --RegionId cn-hangzhou --PageSize 1
aliyun vpc DescribeVSwitches --RegionId cn-hangzhou --PageSize 1
aliyun ecs DescribeNetworkInterfaces --RegionId cn-hangzhou --MaxResults 10
aliyun vpcpeer ListVpcPeerConnections --RegionId cn-hangzhou --MaxResults 1
aliyun vpc DescribeNatGateways --RegionId cn-hangzhou --PageSize 1
aliyun vpc DescribeNetworkAcls --RegionId cn-hangzhou --PageSize 1
aliyun slb DescribeLoadBalancers --RegionId cn-hangzhou --PageSize 1
# CEN 是账号级全局接口；DescribeCenAttachedChildInstances 需要 --CenId
# aliyun cbn DescribeCens --PageSize 1
# aliyun cbn DescribeCenAttachedChildInstances --CenId cen-xxx --PageSize 1

# 账单（只有 cost 需要）——月账单看月粒度（一个资源一个月一行）
aliyun bssopenapi QueryAccountBill --BillingCycle 2026-10 \
  --Granularity MONTHLY --PageNum 1 --PageSize 1 --IsGroupByProduct false
# 按日消耗看日粒度（日口径在本地按 BillingDate 筛）
aliyun bssopenapi QueryAccountBill --BillingCycle 2026-10 \
  --Granularity DAILY --PageNum 1 --PageSize 1 --IsGroupByProduct false
```

### 5.2 用采集器验

```bash
# 离线自检：配置、凭据文件、目录、端点形态（不调云 API）
wist-harvest diagnose --config ... --source ... --quiet

# 真实采一轮：退出码 0 = Done；2 = Aborted（看报告）；3 = 配置/凭据/数据源初始化失败
wist-harvest once --config ... --source ...
```

网关栈里：

```bash
docker exec wist-gateway-stack-harvest /usr/local/bin/wist-harvest diagnose \
  --config /etc/wist-harvest/harvest.toml \
  --source /etc/wist-harvest/sources.d/source.toml --quiet

docker exec wist-gateway-stack-harvest /usr/local/bin/wist-harvest once \
  --config /etc/wist-harvest/harvest.toml \
  --source /etc/wist-harvest/sources.d/source.toml
```

期望 `once` 输出 `"state": "Done"`、`"published": true`。

## 6. 常见错误

### 6.1 `Forbidden.RAM`

```text
[auth] Forbidden.RAM: User not authorized to operate on the specified resource,
or this API doesn't support RAM. (action=DescribeInstances)
```

含义：这个 AccessKey 所属的 RAM 用户没有对应 action 权限。

> RAM 权限不足**不会**让容器启动失败：`harvest` 仍然会启动并保持 healthy。权限不足
> 只影响对应的资产类型（快照 `type_states[<TYPE>]` 为 `failed`，`error_class = permission_denied`），
> 其他类型照常发布；只有所有类型都失败/未采集的轮次才会 `Aborted`（零帧，报告里记 `[auth]`）。
> 启动失败优先看 `harvest-bootstrap` 日志（身份 / 网关 / standing），不要把两者混在一起。

一个 RAM 用户可能同时有两类错误，按域排查：

| 错误码 | 域 | 说明 |
| --- | --- | --- |
| `Forbidden.RAM` | 资源域（ECS / VPC / CBN） | 少 `ecs:Describe*` / `vpc:Describe*` / `cbn:Describe*` |
| `NotAuthorized` | 财务域（BSS） | 少 `bss:QueryAccountBill`：资产有数据、账单一直空 |

排查顺序：

1. 确认 AccessKey 属于哪个 RAM 用户（RAM → 用户 → 认证管理 → AccessKey）；
2. `aliyun ram ListPoliciesForUser --UserName <user>` 看策略是否真的挂上（新用户默认零策略）；
3. **分域验**：资产用 §5.1 的 `ecs/vpc/cbn` 命令，账单用最后两条 —— 资产全绿不代表账单有权；
4. 检查 Permission Boundary / SCP / 自定义策略里的地域或资源条件；
5. 注意 `DescribeRegions`、`GetCallerIdentity` 成功**不代表**有 `DescribeInstances` 权限。

### 6.2 `Throttling`

云侧限流。采集器会按 `ErrorClass::RateLimited` 重试；持续出现就把
`harvest.toml` 的 `[rate] default_qps` 调低。

### 6.3 `InvalidAccessKeyId` / `SignatureDoesNotMatch`

- AccessKey 写错、被禁用或已删除；
- Secret 更新后没有同步到 `.wist/sec-value.yml`；
- 主机时间偏差过大（签名时间窗），校准 NTP。

### 6.4 `harvest_worker_not_found`（换 `source_code` 后）

```text
建立 standing 返回 404：{"code":"harvest_worker_not_found",
  "message":"unknown harvest worker harvest:aliyun-prod"}
```

原因：`harvest-run/state/identity/client.crt` 还是旧 `source_code` 的证书，bootstrap
看到「身份已存在」就跳过重新接入，但网关里没有新 worker。

`wist-harvest >= 0.8.1`：bootstrap 会读证书 CN，发现与当前 `source_code` 不一致时，
先把 `identity/` 改名备份（`identity.bak-<时间>-<pid>`），再重新接入；不需要人工删文件。

`0.8.0` 及更早：手动处理（栈根）：

```bash
mv harvest-run/state/identity harvest-run/state/identity.<old-source>.bak
gops run start
```

bootstrap 会用 admin token 现签券、换新证书，并建立初始 standing。确认新证书：

```bash
openssl x509 -in harvest-run/state/identity/client.crt -noout -subject
# subject=CN=harvest:aliyun-prod
```

### 6.5 某类资产为空：类型级 `failed`

采集器默认 `allow_empty = false`：某一类资产（例如账号里确实没有 EIP）整类 0 行时，
该类型记为 `failed`（`error_class = integrity`），避免把「没采到」当成「都不存在了」；
其余类型仍会正常发布。只有所有类型都 `failed`/`skipped` 时整轮才 `Aborted`。

如果账号确实没有该类资产，在 `harvest.toml` 显式放行对应类型（十一类资产都可用）：

```toml
allow_empty = ["EIP"]     # 或 true（会同时关掉全部类型的保护）
```

## 7. 安全与运维

- **一个站点一个 RAM 用户**，不要多个网关共用同一对 AccessKey；
- 不开控制台登录，只保留编程访问；
- AccessKey 建议 90 天轮换：新建第二把 → 更新 `.wist/sec-value.yml` → 跑一轮确认 →
  禁用/删除旧 Key（采集器每轮重新读凭据，不需要重启容器）；
- 开启 ActionTrail，保留 RAM 与 OpenAPI 调用审计；
- 账单是**账号级**权限：`QueryAccountBill` 查的是当前账号的账单。资源目录成员账号的
  账单如果由管理账号统一出账，当前实现没有传 `BillOwnerId`，需要额外适配；
- `billing_account` 是**账号 ID**（用于账单范围与下游映射），不是 AccessKey。
