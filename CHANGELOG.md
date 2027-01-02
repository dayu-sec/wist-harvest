# Changelog

本文件记录 `wist-harvest` 的所有重要变更。格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循[语义化版本](https://semver.org/lang/zh-CN/)。

## [0.13.0-beta] - 2027-01-02

与 `0.13.0-alpha` 内容相同，推进到 beta 通道；版本号后缀归一为 `-beta`（`version.txt` / `Cargo.toml` 为 `0.13.0-beta`，`--version` 报告 `0.13.0-beta`）。

## [0.13.0-alpha] - 2026-12-28

- **补齐负载均衡与云网络第一梯队字段**：腾讯云 CLB / 阿里云 SLB 新增 `LOAD_BALANCER` 采集
  （实例类型、VIP、域名、所属 VPC/子网、安全组等）；ENI 增加 `network_state`、
  `attachment_business`、`device_index`、`attach_time` 与私网 IP `AddressId`；
  对等连接增加 `charge_type` / `qos_level` / `tags`；云联网补充 `instance_count` /
  `qos_level` / 计费 / 限速 / 路由表数量及关联实例 `cidrs` / `ccn_uin`；NAT 增加
  `subnet_id`、`network_state`、公网带宽/并发上限与 `public_ip_address_set`；
  网络 ACL 关联字段同步补齐。
- 同步更新配置开关、集合计划、快照统计、两云 mock API 测试与账号权限文档。

## [0.12.1-alpha] - 2026-12-22

- **修复镜像发布标签**：单架构构建改为只按 digest 推送，多架构 tag 统一由 manifest job 创建；
  不再发布 `vX.Y.Z-amd64` / `vX.Y.Z-arm64` 单架构 tag，避免制品分发按 semver 误选架构 tag。

## [0.12.0-alpha] - 2026-12-22

- **第一梯队网络对象采集**：腾讯云与阿里云新增 ENI、VPC 对等连接、云联网（CCN/CEN）、
  安全组、NAT 网关、网络 ACL 与全局 `CLOUD_NETWORK` 采集；支持类型级 `partial` 成功语义，
  单类型权限不足或失败不再拖垮整轮库存。
- **运行报告与规模护栏**：运行报告体现类型级状态与失败类别；新增 `max_hosts` 规模护栏；
  补齐两云账号权限文档与示例配置。
- **两云真实 API 对齐**：修正腾讯云对等连接响应字段与分页 `Limit` 夹紧；阿里云 ENI 改走
  ECS `DescribeNetworkInterfaces`、对等连接改走 `VpcPeer ListVpcPeerConnections`
  （`NextToken` / `MaxResults` 分页与嵌套字段映射）。

## [0.11.0-alpha] - 2026-12-15

- **上报常驻调度状态**：新增 `POST /api/v1/harvest/schedule:report`（独立端点，不改
  v1 既有 `deny_unknown_fields` 报文），上报上次自动轮次结果（定时 / 重试，不含页面
  「立即采集」）与下次自动采集时间（含抖动）；`on_demand` / 暂停 / 未授权时下次时间为 `null`。
  旧网关没有该端点时返回 404，采集器静默降级（不阻塞一次性工作结果上报）。
- 升级 `wist-api` 至 0.18（新增调度状态上报报文类型）。

## [0.10.0-alpha] - 2026-12-15

- **腾讯云子网 `NetworkAclId` 兜底补齐**：`DescribeSubnets` 对部分子网（如关联默认 ACL 时）
  不返回 `NetworkAclId`，现在每个地域额外分页调用 `DescribeNetworkAcls`，用 ACL 的
  `SubnetSet` 反查「子网 → ACL」补全；子网响应自带的值优先，兜底失败只告警不阻断库存。
- 同步补充阿里云账号开通文档（RAM 策略与分域错误码）。

## [0.9.0-alpha] - 2026-11-29

- **账单改为发到数据面**：不再写本地 `manifest.json`/对象目录，与资产共用同一条 TCP 传输，
  但用自己的帧标记 ` CBILL: `（资产是 ` DSNAP: `），由数据面按 `log_type` 路由到计算区的 `wist-cost`。
  契约：`wist-cost/contracts/dataplane-cost-v1/`。
- **分片行改为规范 JSON**：按 `serde_json::Value` 序列化（键字母序、紧凑）+ `\n`，
  `sha256`/`bytes` 对这段字节计算——与接收端的重算口径逐字节一致
  （之前用结构体默认序列化，字段顺序是定义顺序，两边算出的摘要会对不上）。
- **空账期发一个空分片**（`rows=0`）：下游才能区分「没采」与「确实是 0 元」。
- **月账单改用月度汇总**（两家云都改了）：
  - 阿里云 `CHARGE` → `Granularity=MONTHLY`，`CONSUMPTION` → `DAILY`；
  - 腾讯云 `CHARGE` → `DescribeBillResourceSummary`（月度资源汇总），`CONSUMPTION` → `DescribeBillDetail`（`byDay`）。
  按天拉月帐会把行数 / 字节 / 分页全翻一个数量级。月汇总行没有组件明细（金额在顶层），
  组件明细只在按日口径里有。
- **分片有字节上限**：`[cost].max_shard_bytes`（默认 16 MiB）与 `rows_per_shard` 先到先切。
  每行带 `raw` 原文，大小不可预估；只按行数切会拼出超 32 MB 的单帧，被数据面拒掉、
  该账期永远凑不齐。
- **范围有字节上限**：`[cost].max_range_bytes`（默认 128 MiB）。接收端要把整批收齐才能入账
  （在收上限 256 MiB），生产端超限就在抓取期报错、一帧不发——否则传了几十 MB 后
  永远卡在 503，而且 harvest 还以为“发送成功”。
- **发送前本地复核 + 帧长预检**：读回分片后重算规范字节，与 manifest 的 `sha256`/`bytes`/
  行数逐项比对，不一致不发；并按 `service.max_frame_bytes` 预检所有分片。
  否则要等最后一片收齐才被接收端拒，前面 N-1 片白传、整月白抓。
- **上月一次、本月天天**：常驻循环每拍采两个范围，各自幂等——
  上月整月账单（`CHARGE`）**只采一次**（账期已结束）；本月按日消耗（`CONSUMPTION`）
  采**昨天一天**，每天一个新范围，所以本月的数天天在更新（“本月累计” = 各日加总，
  与上月的 `CHARGE` 永不相加）。
- **已采集标记改为文件**：`<root>/sent/<vendor>/<basis>/<period_start>_<period_end>.json`，
  里面记 `collected_at`、`batch_id`、`frames`/`shards`/`rows`（对账用）。
  数据面直发后本地没有 manifest 可查，`run --cost` 改看这个标记；删掉即允许重采（替换语义）。
- **失败边界**：分片先落暂存目录，全部发送成功后才删；发送失败留着排障（下次是新 `batch_id`），
  2 小时以上的遗留暂存目录会在下一次采集时清掉（不再无限攒）。
- **`run --cost`：账单进了常驻进程，不再需要单独的容器或外部 cron。**
  `run` 启动时（`--cost` 打开时）在同一个进程里再开一个循环，每 `--cost-interval`
  （默认 6h）检查两个目标：上月整月账单采过没、昨天的按日消耗采过没，没采过就采。
  账单失败只记日志、下一拍重试，**不影响资产轮次**；数据源没 `billing_account`
  时这个循环直接停掉，所以 `--cost` 可以无条件传。
  它也受 `[service] enabled` 这个本地硬开关约束（急停时账单不会继续往外拉），
  配置写错不再被当成“没配成本”静默停掉（会打 `cost: degraded` 并每拍重试）。

## [0.8.1-alpha] - 2026-11-20

- docs：新增 [`docs/aliyun-account.md`](docs/aliyun-account.md)——RAM 只读账号创建、最小权限
  策略、接入配置、权限验证与 `Forbidden.RAM` / `harvest_worker_not_found` 排障。
- **bootstrap 的失败边界更合理**：网关未就绪 / 签券失败 / 接入失败仍然退出 3（没有身份
  启动 `harvest` 只会空转）；只有 **standing 查询/建立失败** 改为告警并退出 0，让
  `harvest` 启动、在页面授权或下次重启重试。RAM 权限不足始终只影响采集轮次（`Aborted`），
  不影响启动。
- **换 `source_code` 后旧身份自动处理**：证书 CN 与当前 `worker_id` 不一致时，bootstrap 先
  把身份目录改名备份、再重新接入；`run` 在建连前也会拒绝错身份的证书并给出处置。

## [0.8.0-alpha] - 2026-11-20

**新增阿里云（`vendor = "ALIYUN"`）：库存 + 成本两条链路。**

- 新 crate `harvest-aliyun`：RPC 风格签名（`SignatureVersion=1.0` + `HMAC-SHA256`，
  `SignatureMethod=HMAC-SHA256`）、`ecs`/`vpc` 四个 reader、`sts:GetCallerIdentity` 账号身份；
- 资产：`ecs.DescribeInstances`（`CLOUD_HOST`）、`vpc.DescribeEipAddresses`（`EIP`，
  每地域 1 道）、`vpc.DescribeVpcs`（`VPC`）、`vpc.DescribeVSwitches`（`SUB_NET`）；
- 分页：`PageNumber`/`PageSize`/`TotalCount`，并按接口上限夹紧 `PageSize`
  （ECS/EIP 100，VPC/VSwitch 50）；短页即最后一页，避免 `PageNumber` 分页跳行；
- 字段：`Memory` 从 MB 归一成契约要求的 GB；`ResourceGroupId` 落到 `project_id`，
  `project_name` 为空（阿里云没有腾讯云的项目维度）；
- 成本：`business.QueryAccountBill`（`2017-12-14`，`Granularity=DAILY`），金额走
  `DecimalSum` 按十进制字符串累加；`billing_account` 写阿里云账号 ID；
- `cost` 的范围 `vendor` 改为跟随数据源配置（原来写死 `TENCENT_CLOUD`）；
- `sources.d` 样例：`docs/examples/aliyun-prod.toml`。

## [0.7.2-alpha] - 2026-11-15

**删掉“人工投券”这条路：`run` 不再自己接入。**

采集器只作为网关栈的服务存在，所以接入的唯一入口是 `harvest-bootstrap`：它用管理面 token
向网关现签一张一次性券，拿到**当场换证书**，券不落盘。留着“从盘上/环境里取券再接入”的路，
实际是多一条靠属主、写入时机都对的隐式旁路 —— 错了就是一个查不动的问题。于是：

- `run` 没有客户端证书时**直接报错**（指向 `harvest-bootstrap`），不再自己发接入请求；
- 删除 `<state_dir>/enroll.ticket` 通道（`ticket_from_state_dir` 已移除）与 `HARVEST_ENROLL_TICKET`
  环境变量；测试守住“盘上留着券文件也不会被采纳”。
- `bootstrap` 简化为：身份不在 → 签券 → 换证书（失败只告警，不阻断 pull 起 `run`）。

长期身份仍然是**证书**（37 天，到期前 7 天自动续期），不是券。

## [0.7.1-alpha] - 2026-11-15

**日志里说不清「券往哪儿放」的问题。**

既没证书也没券时，`run` 原来只报「等同栈 bootstrap 签一张，或在网关页签发后写进宿主 secret 文件」——
不说写进哪个文件，而这条日志恰好是现场唯一能看到的指引。现在点名采集器真正会去读的那个路径：

```
没有客户端证书，也没有接入券：同栈部署等 `harvest-bootstrap` 自动接入；跨机部署在网关页
「签发接入券」后，把券写成 <state_dir>/enroll.ticket（0600，一次一用，换到证书后自动删除）
```

测试钉住两点：必须带路径、**不得**再指回 `.wist/sec-value.yml`（券是一次性的，不是长期密钥）。

## [0.7.0-alpha] - 2026-11-15

**一次性接入券不再进长期密钥库（配置破坏）。**

券是「一次性邀请码」：用完即废、默认 24h 过期。把它放进 `.wist/sec-value.yml` 混淆了两件事 ——
那里是 admin token、云 SecretId/Key 这种**要轮换、要进备份、要告诉运维**的凭据；而券还因此被
`:ro` 挂进了用不到它的容器。现在券只走两条**瞬时通道**：

- 同栈：`harvest-bootstrap` 用 admin token 现签、**内存里直接用**（不落盘、不上屏）；
- 跨机：`<state_dir>/enroll.ticket`（0600，成功接入即删），或一次性环境变量
  `HARVEST_ENROLL_TICKET`（注意它会在 `docker inspect` 里可见）。

`[gateway.enroll_ticket]` 配置段已删除（`deny_unknown_fields`：旧配置会直接解析失败）。
`bootstrap` 遇到「现场投放的券不能用」（已用 / 过期）会删掉它并改为现签，不再反复拿废券重试。

长期身份仍然是**证书**（37 天，到期前 7 天自动续期），不是券。

## [0.6.0-alpha] - 2026-11-14

**采集授权改由网关下发（wire + 配置双破坏）。**

原来采集开关是中心一个共享布尔值（`[control]` 轮询 `harvest/control`）。但一个开关回答不了
「采什么 / 什么节奏 / 用哪个凭据引用」，也无法区分多个采集器。现在改成按 worker 的工作授权：

- **身份就是 mTLS 客户端证书**（与 agentd 同一把 CA）：首启用一次性接入券 + CSR 换证书
  （私钥不出本机），到期前用旧证书链式续期；**没有 bearer 轨道**。
- 每拍 `work:poll` 拿 `standing`（采集面 / 区域 / 节奏 / `credential_ref`）+ 未了结的一次性工作，
  应用后 `ack`；`plan_version` 变化必须重新确认。
- **一次性工作**（页面按钮）：`inventory.run` / `inventory.rescan`（后者强制 `fresh`），
  执行前报 `running`、结束报 `succeeded`/`failed`；排队过 `deadline_at` 直接报失败。
  结果就是回执，**不再单独 ack**。
- **失败不靠重启**：接入 / 续期 / 轮询全部后台退避重试；没证书也没券时进程常驻但不调度；
  每 6 小时主动重连一次（否则启动时那次续期失败就再没机会重试）。连续 6 拍拿不到授权则
  fail-closed 停用上一份授权。
- **`bootstrap` 子命令**（同栈部署用）：用管理面 admin token 现签接入券、**当场换证书**、
  再建初始 `plan_version=1` 的 standing；顺序不能反（worker 行是 enroll 才建的）。
- `service.enabled=false`（本地硬关）不再停止轮询：心跳与续期要继续，否则硬关 37 天后证书过期。
  手动触发也越不过它，且会**上报失败**而不是静默丢弃。

### 变更（破坏性）

- 配置段 `[control]` → `[gateway]`（`endpoint` / `source_code` / `poll_interval_ms` / `ca_file` /
  `identity_dir` / `enroll_ticket` / `admin_token`）；`deny_unknown_fields`，旧配置直接解析失败。
- `run` 的 `--run-at` / `--interval` 降为**离线模式兜底**：配了 `[gateway]` 时以 standing 为准。
- 需要 `wist-gateway >= 0.48.0`（`work:poll/ack/result` 与 `credentials:renew`）。

## [0.5.0-alpha] - 2026-11-13

**线上记录改用 `DSNAP:` 信封（wire 变更）。**

原来自己造了一个 `CLOUDINV:` 帧标记，只为让数据面能分流。但云资产快照**就是快照** ——
平台已有 `DSNAP:` 信封，而 atlas 的写入端点本来就按记录里的 `schema` 分发
（`atlas.in.inventory.v1` → 云资产适配器），根本不看帧标记。所以：

- 帧标记：` CLOUDINV: ` → ` DSNAP: `（与 `wist-agentd` 逐字一致）。
- 信封 `schema`：`cloud_inventory/1` → `atlas.in.inventory.v1`（既定契约的入口路由键）。
  采集器自有的 `wist.harvest.snapshot.v1` 仍在**正文**里，供下游排障。
- 数据面收益：不需要再为采集器维护 `models/wpl/cloud_inventory`、
  `models/oml/cloud_inventory`、`topology/sinks/business.d/cloud_inventory.toml` ——
  全走现成的 `agent_uplink_obs_dsnap` 规则与 `agent-dsnap` sink 分组。

### 升级注意

- **旧采集器 + 新数据面不可用**：`CLOUDINV:` 帧没有规则匹配，会落 `miss.dat`。
  先升数据面/规则，再升采集器。
- **新采集器 + 旧数据面可用**：`DSNAP:` 帧由现有 dsnap 规则接住，`schema` 原样透传给 atlas。
  这是有意为之 —— 升级顺序只需“采集器不早于数据面”。

## [0.4.0-alpha] - 2026-11-13

**采集开关可以自拉了：`[control]` 轮询中心配置（不经 gwlinkd）。**

「开不开」归中心（控制逻辑在中心），但执行不必经过本机代理 —— 采集器定时问一句就行，
gwlinkd 不需要认识 harvest。开关**不需要重启容器**，下一拍即生效。

```toml
[control]
url = "http://gateway:3001/internal/harvest"   # 空 = 不轮询（用 [service] enabled）
poll_interval_ms = 30000                       # 下限 1000

[control.credential]
bearer = { file = "/secrets/sec-value.yml", field = "harvest_control_token" }
```

契约 v1：`GET <url>` + `Authorization: Bearer <token>` → `200 {"enabled": true}`（`revision` 可选）。

失败语义刻意选的是 **fail-closed + 沿用上一拍**：

- 配了 `[control]` 时**首拍之前不采** —— 否则容器刚起来那一轮可能抢在轮询之前跑掉，
  等于「中心说关、实际采了一次」；
- 首拍失败（中心不可达 / 500 / 契约不符）→ 不采，日志一条 warn；
- 拿到过之后中心抖动 → 沿用上一拍的值，不因为一次失败就停采或放开；
- 本地 `[service] enabled = false` 仍然是**硬关**，远端说 true 也不采。

切换日志只在**状态翻转**时打一次（不逐轮刷）。`once` / `cost` 不参与该开关（手工动作）。

## [0.3.0-alpha] - 2026-11-13

**新增运行时开关 `[service] enabled`（默认 true）。**

「装不装」和「开不开」分开：容器常驻，采集是否调度由配置里的 `enabled` 决定。管理面关掉
采集时不必销毁容器、也不必重新部署 —— 改配置后重启即恢复。

- `enabled = false`：进程保持常驻、**不调度**（连 `--now` 也不跑），等退出信号；
- `diagnose`（healthcheck）在关闭态**只探活**，不再检查数据源 / 凭据 / 落点 ——
  关掉采集的站点本来就没有凭据，否则容器会以 unhealthy 无限重启；
- 默认 `true`：老配置文件没有这个键时行为不变。

**回退注意**：`[service]` 是 `deny_unknown_fields`，0.2.0 的二进制读到 `enabled` 会直接
解析失败。回退镜像时要同时回退渲染出来的 `harvest.toml`（或删掉这一行）。

## [0.2.0-alpha] - 2026-11-13

**采集器不再认识客户 / 租户。**

一个网关（数据面）只服务一个客户，客户身份由**发送通道**在入库时打上（wparse 的全局 tag
`tenant_id`，来自 gwlinkd 写入的 `WIST_TENANT_ID`），OML 用它拼 `cust_id` 投给 atlas。
采集器不需要、也不应该知道它 —— 旧设计把客户写进采集配置，等于把「一个客户一套采集器」
焊在配置里，而且换绑时在途快照会被打上新客户。

### 不兼容

- **`sources.d/<source_code>.toml` 里的 `tenant_id` 删掉**。`deny_unknown_fields` 下留着它
  会直接解析失败；启用判据改由栈侧的 `HARVEST_ENABLED` 决定（不再拿「租户非空」当开关）。
- **spool 目录**：`<spool>/<tenant>/<producer>/<snap_id>/` → `<spool>/<producer>/<snap_id>/`；
  租约文件同理去掉租户段。
- **快照体少一个 `tenant_id`**（`wist.harvest.snapshot.v1` 内容变化）：数据面的 WPL/OML 与
  atlas 的 inventory 适配器都**不读**它，故无消费方受影响。
- **成本产物**：`cost/{tenant}/{vendor}/…` → `cost/{vendor}/…`，manifest 的 `range` 少一个
  `tenant`；账号 → 客户 的映射下沉到 `wist-cost`（用 `billing_account_uin`）。

运行报告与 `--dry-run` 输出也不再带 `tenant_id`（保留 `source_code` / `vendor` / `producer`）。

## [0.1.1-alpha] - 2026-11-13

除版本号外**没有行为变化**。这次发布是为了把上一版没走到的制品路径走一遍：
构建与推送镜像用的 GitHub Actions 已从 Node 20 迁到 Node 24
（`v0.1.0-alpha` 发布时这三个 action 都报了弃用告警）。镜像里的 `wist-harvest` 自身行为不变。

用着 `v0.1.0-alpha` 的站点**不必**跟升级；下一次有功能变更时一起走就行。

## [0.1.0-alpha] - 2026-11-13

首个实际发布的版本。骨架写完时只写了 changelog 标题、没打 tag，所以这一次把骨架、
多云（腾讯云 + AWS）、成本链路与正确性修复一并发布。

### 制品

- 首个可部署制品：容器镜像 `ghcr.io/dayu-sec/wist-harvest`（国内镜像源
  `dy-sec.tencentcloudcr.com/cloud/wist-harvest`，linux amd64 / arm64），
  以及同 tag 的二进制 tarball（GitHub Release）。
- 镜像以 **10001:10001** 运行（与 `wist-field-stack` 同身份）、**不开任何入站端口**、
  不带 shell；健康检查用 `wist-harvest diagnose`（离线、不输出凭据），由栈的编排定义。

### 多云（P0 解耦 + P1 第二家云）

- **`vendor` 成为必填配置**：`sources.d` 里显式写 `vendor = "TENCENT_CLOUD" | "AWS"`；
  漏写/写错一律启动失败，不再“默认按腾讯云跑”。
- **厂商注册表**：`harvest-app::vendor` 按 `vendor` 构建 `Box<dyn Source>` / `Box<dyn CostSource>`；
  `dry-run` / `diagnose` 走不联网的 `plan_from_config`。app 不再直接依赖某个云的类型。
- **凭据表按厂商定义形状**：`[credential]` 是键值表（腾讯云 `secret_id`/`secret_key`，
  AWS `access_key_id`/`secret_access_key`/`session_token`），core 只负责「从哪读」与脱敏；
  厂商专属参数放 `[vendor_options]`，由对应 crate 用 `deny_unknown_fields` 强类型解析。
- **分页驱动下沉到 core**（`harvest-core::page`）：`PageFetcher` + 驱动负责逐页落 spool、
  总数前后一致、空页但还有下一页、游标不前进、页数上限；腾讯云的 `Limit`/`Offset`
  与 AWS 的 `NextToken` 各自实现协议。
- **完整性证据显式化**：`Completeness::{Total, Exhausted}` 写进 manifest；
  **没有总数的云（AWS）靠游标耗尽作为证据**，不存在“没 TotalCount 就不校验”的路径。
- **新增 `harvest-aws`**：SigV4 签名（独立 Python 固定向量）、EC2 Query XML reader
  （instances/addresses/vpcs/subnets）、STS 身份与 `DescribeRegions`（排除 `not-opted-in`）、
  `[vendor_options].partition`（`aws`/`aws-cn`/`aws-us-gov`）。AWS 的 EIP 只有一路。
- AWS 账单采集**未实现**：`cost` 对 AWS 明确报错，不静默按腾讯云跑。
- 配置字段 `billing_account_uin` 泛化为 `billing_account`（保留旧名作为 alias）。

### 正确性（不完整不发 / 不误删）

- **覆盖范围按类型收敛**：`regions="auto"` 但关掉了某一类资产时，`coverage.scope`
  自动从 `account` 降为 `partial`，空数组不再被当成「这类资产都没了」的退役证据。
  收敛逻辑放在 `Coverage::for_planned_types`（core 层），任何 `Source` 都绕不过。
- **计划变更不再死循环**：改了 `[assets]` 开关后旧 spool 会被标记 `Abandoned` 并开新
  `snap_id`，而不是每轮撞在同一个校验错误上、永不发布。新增 `RunState::Abandoned`。
- **续跑加年龄上限**：`service.max_resume_age_ms`（默认 24h）。永久性局部失败不会再把
  一份旧 spool 无限续下去（那会让采集器永不产出新快照且 `collected_at` 停在过去）。
- **组装前核对文件本身**：实际行数必须与 manifest 一致；spool 文件缺失/不匹配一律
  `Aborted`，不再静默当成 0 行发出去。
- **`allow_empty` 可按类型**：`allow_empty = ["EIP"]`，不必为养一个空类型把其余类型的
  「空 ≠ 失败」保护一起关掉。

### 成本链路

- **分片先暂存后入位**：抓取期间只写 `.staging-<batch_id>/`，完整成功后才 `rename`
  进最终对象键，manifest 最后原子替换。抓取失败不再污染已发布批次的字节
  （此前会覆写最终键，导致旧 manifest 的 sha256 与实际文件对不上、被 `wist-cost` 整批拒收）。
- 同一范围重发时清理新 manifest 未列出的旧分片，不留孤儿。
- **金额解析失败报错**：`DecimalSum::add` 不再把读不出来的金额静默归零（`"0"` 是
  「确认为零」，不能拿来兜底）；`parse_scaled` 拒绝 `+1.5` / `1e3` / 千分位等形态。
- `cost` 默认账期按 **Asia/Shanghai** 算：UTC 在月初 00:00–08:00 会多退一个月。
- manifest 写入 `request_ids`；manifest 本身改为临时文件 + `rename` 原子替换。

### 其他

- TLS 握手也纳入 `connect_timeout`，对端 TCP 通但握手卡住时不再挂死整轮。
- spool 目录名安全化（`region` / `lane` 拼路径前统一 `sanitize`）。
- 启动失败的报告改用 `start-<ts>.json`，不再反复覆盖同一份 `-.json`。
- 修正文档漂移：帧格式（ASCII 十进制长度）、`--account` 不存在的描述、
  `Interval` 语义、WPL 的 `chars:body`（无 NUL）。

### 运行（`run` / `diagnose`）

- 新增 `run` 常驻调子命令：`--run-at`（默认 00:30 Asia/Shanghai）或 `--interval`，
  叠加 `--jitter`（默认 5 分钟）错开多站点；单轮并发（上一轮未结束则跳过并 warn）；
  失败按指数退避重试且**不推迟下一次定点**；SIGTERM/SIGINT 优雅退出（退出码 0）。
- `diagnose` 改为容器 healthcheck 语义：离线、非交互、分项结果，新增 `--quiet`；
  数据平面端点只校验形态不做拨号。凭据只报来源，输出前统一脱敏。
- 抓取轮次支持取消：信号到达时在工作项边界中止，保持零帧。

### 骨架（P0，首版里一并带上）

P0 骨架：`inventory` 采集组端到端跑通。

- 腾讯云数据源：TC3-HMAC-SHA256 签名，云主机 / 公网 IP / VPC / 子网四个 reader，
  字段沿用既有命名与兼容常量（`ip`/`vpcid`/`subvpcid`、`version:"1"`、
  `risk_level:"MEDIUM"`、`enable:1`、`network_type:""`、VPC 根 `-1`）。
- 公网 IP 每地域两路分页（`address-type=WanIP` 与不过滤），按 `AddressId` 合并去重。
- `tags` 用显式三态承载「字段缺席 / null / []」，序列化保持原样。
- 采集流程：spool 落盘 + manifest，状态机 `Planned → … → Done`，
  任一步失败进 `Aborted` 且数据平面零帧；进程重启按 manifest 续跑。
- 限速按 action 维度的令牌桶；错误分类重试（限流/5xx/网络可重试，
  鉴权/参数/响应超限不重试），HTTP 200 里的 `Response.Error` 同样算失败。
- 数据平面 sink：TLS（可选 mTLS）+ 长度前缀帧，ACK 超时按未确认重发同一 `snap_id`。
- 凭据只从 `${SEC_*}` 或 0600 文件读，日志/报告/错误统一脱敏。
- CLI：`once` / `dry-run` / `diagnose`。
