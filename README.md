# wist-harvest

数据平面上的一个**生产者**：到云账号拉取事实 → 归一成既有字段名 → 落本地 spool →
完整性校验 → 一个采集组一条完整快照帧写进数据平面。

```
wist-harvest ──DSNAP 快照帧（schema=atlas.in.inventory.v1）──► warp-parse ──► wist-atlas
```

帧信封与 `wist-agentd` 的原文快照**完全一致**（`{schema,agent,ts,seq} DSNAP: <正文>`）：
云资产就是快照，数据面不需要为采集器多一条 WPL / OML / sink 分组。
`schema` 是**入口路由键**（atlas 按它分发到云资产适配器），不是采集器自己的版本号 ——
采集器的原生 schema（`wist.harvest.snapshot.v1`）在正文里，供下游排障。

设计依据：[`../wist-harvest-设计说明.md`](../wist-harvest-设计说明.md)（权威）与
[`../云资产与成本采集说明.md`](../云资产与成本采集说明.md) §2/§3。

## 范围

- 采集组 `inventory`，十一类资产；腾讯云与阿里云支持全部十一类，AWS 目前仅支持前四类。

| 类型 | 腾讯云 | AWS | 阿里云 | 备注 |
| --- | --- | --- | --- | --- |
| `CLOUD_HOST` | `cvm.DescribeInstances` | `ec2.DescribeInstances` | `ecs.DescribeInstances` | 腾讯云/阿里云每地域 1 道分页；AWS 用 `NextToken` 游标 |
| `EIP` | `vpc.DescribeAddresses` | `ec2.DescribeAddresses` | `vpc.DescribeEipAddresses` | 腾讯云**每地域 2 道**（`wanip`/`all`）按 `AddressId` 去重；AWS/阿里云 1 道 |
| `VPC` | `vpc.DescribeVpcs` | `ec2.DescribeVpcs` | `vpc.DescribeVpcs` | 腾讯云 `Limit`/`Offset` 用字符串形式；阿里云 `PageSize` 上限 50 |
| `SUB_NET` | `vpc.DescribeSubnets`（另调 `vpc.DescribeNetworkAcls` 补 `NetworkAclId`） | `ec2.DescribeSubnets` | `vpc.DescribeVSwitches` | 阿里云 `PageSize` 上限 50；腾讯云子网响应未带 `NetworkAclId` 时用 ACL 的 `SubnetSet` 兜底 |
| `NETWORK_INTERFACE` | `vpc.DescribeNetworkInterfaces` | — | `ecs.DescribeNetworkInterfaces` | 阿里云走 `NextToken`/`MaxResults`（10~500） |
| `VPC_PEERING` | `vpc.DescribeVpcPeeringConnections` | — | `vpcpeer.ListVpcPeerConnections` | 阿里云走 `NextToken`/`MaxResults`（1~100） |
| `CLOUD_NETWORK` | `vpc.DescribeCcns` + `vpc.DescribeCcnAttachedInstances` | — | `cbn.DescribeCens` + `cbn.DescribeCenAttachedChildInstances` | 账号级全局资源（`region = "global"`），每轮只采一次；关联实例嵌套到行内 |
| `SECURITY_GROUP` | `vpc.DescribeSecurityGroups` | — | `ecs.DescribeSecurityGroups` | 仅对象与绑定；规则明细后置（`rules_state = not_collected`，`ingress`/`egress`） |
| `NAT_GATEWAY` | `vpc.DescribeNatGateways` | — | `vpc.DescribeNatGateways` | 阿里云 `PageSize` 上限 50；规则明细后置（`snat`/`dnat`） |
| `NETWORK_ACL` | `vpc.DescribeNetworkAcls` | — | `vpc.DescribeNetworkAcls` | 仅对象与子网关联；规则明细后置（`ingress`/`egress`） |
| `LOAD_BALANCER` | `clb.DescribeLoadBalancers` | — | `slb.DescribeLoadBalancers` | CLB/SLB 仅采基础信息与 VIP；监听器/转发规则/后端/健康检查后置（`listeners`/`rules`） |

- 配置 `[assets]`：上述十一类各有一个开关（`cloud_host` / `eip` / `vpc` / `subnet` /
  `network_interface` / `vpc_peering` / `cloud_network` / `security_group` / `nat_gateway` /
  `network_acl` / `load_balancer`），默认全部 `true`；AWS 只识别前四个，新开关不影响 AWS。
  关闭某类时不计划该类型，快照中 `coverage.type_states[<TYPE>].state = "skipped"`、
  `coverage.complete = false`；其余 `complete` 类型仍可正常退役（旧版 atlas 因
  `complete=false` 自动停止全部退役，安全降级）。
- 全局 `CLOUD_NETWORK`：CCN/CEN 是账号级资源，计划项固定为 `region = "global"`，
  每轮只执行一次；每个 CCN/CEN 再分页拉取关联实例并嵌套到行内，按 `identity_key`
  排序去重，保证输出确定性。
- 规模护栏 `[service].max_hosts`（默认 **1000**，`0` 为配置错误）：单账号主机数超过上限
  立即以 `Unsupported` 中止整轮（`Aborted`、零帧），抓取期和续跑 spool 都会检查；
  报告含实际主机数与账号键。
- 状态机 `Planned → Fetching → Spooled → Verified → Published → Done`。
  单个工作项失败不再中止整轮：失败登记进 manifest，继续抓其余工作项，按类型聚合为
  `type_states`（`complete` / `partial` / `failed` / `skipped`）；只有**所有计划类型都
  `failed`/`skipped`** 时才进 `Aborted` 且**数据平面零帧**。
- 凭据只从 `${SEC_*}` 或 0600 文件读，任何日志/报告/错误都过统一的脱敏器。
- 不做：规则明细（安全组/ACL/NAT 规则、路由表与路由条目）、负载均衡监听器/转发规则/后端/健康检查、任何 git 操作。

## 多云：什么东西放在哪一层

新增一家云 = 新增一个 `harvest-{vendor}` crate + 在 `vendor` 注册表加一条分支
+ 在 `sources.d` 里写 `vendor = "..."`。**core 不需要改**，这是分层的验收线。

| 层 | 位置 | 放什么 | 不放什么 |
| --- | --- | --- | --- |
| 配置 | `harvest.toml` / `sources.d/*.toml` | 租户/数据源身份、`vendor`、地域范围、`[assets]` 开关、凭据引用、限速/超时/页大小、`allow_empty`、`max_resume_age_ms`、账单账号与币种、`[vendor_options]` | 签名、分页协议、字段映射、金额解析、完整性判据 |
| 共享代码 | `harvest-core` | 快照契约/规范模型、scope/snap_id、spool/manifest/续跑、状态机、完整性**框架**、分页**驱动**、错误分类、限速/重试、脱敏、report、wire/sink | 任何云 API 的形状 |
| 厂商代码 | `harvest-{vendor}` | 签名、端点、分页协议、错误码→`ErrorClass`、字段归一、必填/去重键、完整性**证据**、地域/身份解析、coverage 判定、账单 reader | 现场值（租户、地域、配额） |

两条硬规则：

1. **配置只能收紧能力，不能扩张能力**：`assets.vpc = false` 合法；打开一个该云不提供的类型
   必须在启动时失败（`capabilities` / `plan` 层面拦住）。
2. **有逻辑的东西不进配置**：字段路径、分页终止条件、金额/时间解析、状态枚举、去重键、
   签名算法。它们写错不会报错，只会静默错数据——必须是可编译、可 fixture 测试的代码。

已落地的跨云抽象：

- `Vendor` 闭枚举 + `vendor` 必填字段（写错/漏写直接启动失败）；
- `harvest-core::page`：`PageFetcher` + 驱动（总数一致、空页但有下一页、游标不前进、页数上限）；
- `Completeness::{Total, Exhausted}`：**没有总数的云靠「游标耗尽」作为完整性证据**，
  不再出现「没有 TotalCount 就跳过校验」；
- 凭据表 `[credential]` 的键名由厂商定义（腾讯云 `secret_id`/`secret_key`，
  AWS `access_key_id`/`secret_access_key`/`session_token`，
  阿里云 `access_key_id`/`access_key_secret`），core 只负责「从哪读」与脱敏；
- `[vendor_options]` 由厂商 crate 强类型解析（`deny_unknown_fields`），core 不解析。

## 成本链路（走数据平面，独立帧标记）

成本不是资产的一类：它是事实表，O(资源×天×18 个月)，要按范围替换与月聚合，
所以**不进 atlas**。但它和资产**共用同一条数据面传输**，只是用**自己的帧标记** ` CBILL: `
（资产是 ` DSNAP: `），由数据面按 `log_type` 路由到计算区的 `wist-cost`。

| 类型 | 云 API | 备注 |
| --- | --- | --- |
| 账单明细（腾讯云·按日） | `billing.DescribeBillDetail`（2018-07-09） | 单页上限 **300**（1000 会被 `#Limit` 拒）；`PeriodType=byDay`，日口径在本地按 `BillDay` 筛 |
| 账单明细（腾讯云·整月） | `billing.DescribeBillResourceSummary`（2018-07-09） | **月度资源汇总**：一个资源一个月一行，金额在顶层 |
| 账单明细（阿里云） | `business.QueryAccountBill`（2017-12-14） | 月账单用 `Granularity=MONTHLY`（一个资源一个月一行）；按日消耗用 `DAILY`，日口径在本地按 `BillingDate` 筛 |
| 账单（AWS） | — | **尚未实现**：`cost` 会明确报错，不会静默按其它厂商跑 |

```bash
# 整月账单（CHARGE），默认上一个自然月
wist-harvest cost --config ... --source ... --month 2026-10

# 单日消耗（CONSUMPTION）
wist-harvest cost --config ... --source ... --day 2026-10-15

# 常驻：每个月采一次上月的整月账单 + 每天采一次昨天的按日消耗（幂等，重启安全；栈里用的就是这个）
# 不单独起容器：同一个 `run` 进程里多一个循环，失败只影响账单、不影响资产。
wist-harvest run --config ... --source ... --cost --cost-interval 6h
```

`cost` 是「一次一个范围」，**把跑哪个月/哪一天的选择权留在调用方**；
`run --cost` 是它的常驻外壳：每 `--cost-interval`（默认 6h）检查两个目标，
各自看「已采集标记在不在」，不在就采一次：

| 目标 | 范围 | 频率 |
| --- | --- | --- |
| 上个月整月账单 | `CHARGE` 上月 1 日 ~ 月末 | **只采一次**（账期已结束） |
| 本月费用 | `CONSUMPTION` 昨天一天 | **每天一个新范围**，所以本月的数天天在涨 |

“本月累计” = 本月各日 `CONSUMPTION` 的加总；与上月的 `CHARGE` **永不相加**
（两个口径本来就不可互换）。两者都是**替换**语义：同一个范围重采不会翻倍。

`--cost` 也受 `[service] enabled` 这个本地硬开关约束（和资产同一口径：关掉后重启即生效，
账单不会在“已停采集”的站点上继续往外拉）。

### 发出去的是什么

一个账期按「`rows_per_shard` 行」或「`max_shard_bytes` 字节」**先到先切**成 N 片，每片一帧：

```
<长度> {"schema":"wist.cost.bill.v1","agent":"<source_code>","ts":"<fetched_at>","seq":n} CBILL: <分片正文>
```

分片正文 = `batch_id` + 六元组 `range` + `chunk{index,total,rows,bytes,sha256}` + `total_rows` + `lines[]`。
契约（含完整性判定与重放语义）：
[`wist-cost/contracts/dataplane-cost-v1/`](../wist-cost/contracts/dataplane-cost-v1/README.md)。

- **规范 JSON**：每行按 `serde_json::Value` 序列化（**键字母序**、紧凑）+ `\n`；
  `sha256`/`bytes` 就是对这段字节算的。接收端重算必须逐字节相等。
- **发送前本地复核**：读回分片后重算一遍规范字节，与 manifest 的 `sha256`/`bytes`/行数
  逐项比对；不一致**不发**（否则要等最后一片收齐才被接收端拒，前面 N-1 片白传）。
- **帧长上限**：单帧必须放得进 `service.max_frame_bytes`（默认 32 MB）。分片切分时
  按 `[cost].max_shard_bytes`（默认 16 MiB）先切，发送前还会预检所有分片，不会“传到一半才报错”。
- **整批字节上限**：`[cost].max_range_bytes`（默认 128 MiB）。接收端要把整批收齐才能入账，
  它的在收上限是 256 MiB；生产端更小才能保证一批总能放得下。超限在抓取期报错，一帧不发。
- **空账期也要发一帧**（`rows=0`、空 `lines`）：下游才能区分「没采」与「确实是 0 元」。
- 分片先落**暂存目录**，全部发成功后才删；发送失败就留着排障（下次是新 `batch_id`，
  2 小时以上的遗留暂存目录会在下一次采集时清掉）。不再向对象目录发布 `manifest.json`。
- **已采集标记**：`<root>/sent/<vendor>/<basis>/<period_start>_<period_end>.json`，里面记
  `collected_at` 与 `batch_id`（对账用）。删掉它 = 允许重采（重采是替换语义）。

三条不能松的口子：分片**不可变**（补采 = 新 `batch_id`）、金额全程十进制字符串
（`DecimalSum`，不碰浮点；**解析不出来就报错**，绝不静默归零）、`null`（未知）与
`"0"`（确认为零）严格区分。归日用**账单归属日 `BillDay`**，不是 `PayTime` —— 月底结算跨零点，
按付款时刻归日会把 10 月的行推到 11 月，而 11 月的查询不包含它们。

## 目录

```
wist-harvest/
├── _gal/                       # gx 工作区（gx init project --path rust 生成）
├── version.txt                 # 版本唯一来源
├── Cargo.toml                  # workspace（版本 marker 在 [workspace.package]）
├── docs/examples/              # harvest.toml + 腾讯云/AWS/阿里云的 sources.d 样例
├── docs/aliyun-account.md      # 阿里云 RAM 只读账号、最小权限与排障
├── docs/tencent-account.md     # 腾讯云 CAM 只读子账号、最小权限与排障
├── docker/                     # 运行镜像（build context 按架构提供预编译二进制）
├── .github/workflows/          # CI：build-and-test.yml + release.yml
└── crates/
    ├── harvest-core/           # 与厂商无关：config/scope/page/spool/manifest/完整性/
    │                           #   租约/限速/脱敏/状态机/调度/编排
    ├── harvest-tencent/        # TC3-HMAC-SHA256 签名 + 十一类 reader + 字段归一
    ├── harvest-aws/            # SigV4 签名 + ec2 reader（XML / NextToken）+ STS 身份
    ├── harvest-aliyun/         # RPC HMAC-SHA256 签名 + ecs/vpc/cbn reader + STS 身份
    ├── harvest-warp/           # 数据平面 sink：TLS + 长度前缀帧
    └── harvest-app/            # lib（once/run/dry-run/diagnose）+ bin `wist-harvest`
```

## 构建与门禁

仓库带 `_gal/`，按 `rust-gx` skill 走 gx；验收用的等价 cargo 命令也列在这里。

```bash
gx run build -e debug     # 版本同步 + cargo build + cargo test + 拷到 ~/bin
gx run lint               # cargo fmt（会改文件）+ cargo fix + clippy -D warnings
gx run test

# 等价的直接命令
cargo fmt --all --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
```

> 注意：`gx run lint` 里的 `cargo fix` 需要版本库；仓库已入库，可直接使用。
> 等价的三行门禁如下。

### CI 与镜像

与 `wist-gateway` **同一套流水线**（模板随仓走，只改产物名）：

| 工作流 | 触发 | 干什么 |
| --- | --- | --- |
| `build-and-test.yml` | 任意分支 push / PR | `cargo fmt --all --check` → `clippy -D warnings`（ubuntu）→ `build --release --locked` → `test --release --locked`（ubuntu-24.04 + macos-15）；另起 coverage job 传 Codecov |
| `release.yml` | 推 `v*.*.*` tag | 两个 linux 平台原生编译 → tarball；按架构推单平台镜像（ghcr）→ **冒烟跑一次** → 合并 manifest；发 GitHub Release |

只有 **linux amd64/arm64** 的产物：本仓是容器里跑的采集器，发出去的形态就是镜像；
macOS 那一份唯一的用处是「开发机上对着真实云账号跑一次」，而 `cargo run` 一行就够了
—— 不值得为它付 `macos-15` 的 10 倍分钟数。

镜像只有**一个包**：`ghcr.io/dayu-sec/wist-harvest`，tag 跟着仓库 tag 走。

镜像本身是 `distroless/cc-debian13`，**不含 shell**，原因与 gateway 同（见 `docker/Dockerfile` 头部）：
二进制是 glibc 动态链接、需要 `libgcc_s` 与系统根证书，而 Dockerfile 里一个 `RUN` 都不许有
（否则 arm64 那侧要在 QEMU 下跑 `apt-get`）。所以：

- **用户名 10001:10001**：计算区那一栈（`wist-field-stack`）的 compose 就是这么写的；
- **不 EXPOSE**：没有入站面；
- **不内置 HEALTHCHECK**：`diagnose` 必须带 `--config` / `--source`，路径由栈挂载决定，
  健康检查写在栈的 compose 里。

### 分支与发布通道

本仓是**制品**（独立运行的程序 + 镜像，不被别的代码依赖），按三档成熟度推进
（与 `wist-gateway` 同一套；gateway 同样是“直接部署的服务”）：

| 成熟度 | 分支 | 标签 | gx |
| --- | --- | --- | --- |
| 最低 | `alpha` | `vX.Y.Z-alpha` | `gx adm tag_alpha` |
| 中间 | `beta` | `vX.Y.Z-beta` | `gx adm tag_beta` |
| 最高 | `main` | `vX.Y.Z` | `gx adm tag_stable` |

- **日常开发在 `alpha`**。`main` 目前停在 `v0.1.0-alpha` 之前的基线（还没有稳定版）；
  `beta` 在第一次 `alpha → beta` 推进时再切 —— 提前建一个空通道没有意义。
- **标签只在对应分支上打**：`tag_alpha` 在 `alpha`，`tag_stable` 在 `main`。
  在错的分支上打的标签，成熟度与分支对不上，回滚时会找不到该退回哪条线。
- 已发布版本出问题：从对应线切 `hotfix/x.y` 修，修完回到同一条通道。

## 用法

```bash
# 只打印生效配置与采集计划（不联网、不写盘）
wist-harvest dry-run --config /etc/wist-harvest/harvest.toml \
                     --source /etc/wist-harvest/sources.d/tencent-cloud-prod.toml

# 自检（容器 healthcheck 可直接用）
wist-harvest diagnose --config ... --source ... [--quiet]

# 跑一轮就退出
wist-harvest once --config ... --source ...

# 常驻调度（容器主进程）
wist-harvest run --config ... --source ...
```

退出码：`once` → `0` = `Done`；`2` = `Aborted`（已有报告与 spool）；`3` = 配置/凭据/数据源初始化失败。
`run` 优雅退出后恒为 `0`；`diagnose` → 全 OK `0`，任一 FAIL `1`。

配置文件样例见 [`docs/examples/`](docs/examples/)（腾讯云、AWS、阿里云各一份）。
凭据永远不写在配置里，而且**键名由厂商定义**：

```toml
# 腾讯云
vendor = "TENCENT_CLOUD"
[credential]
secret_id  = { env = "SEC_TENCENT_SECRET_ID" }
secret_key = { env = "SEC_TENCENT_SECRET_KEY" }

# AWS
vendor = "AWS"
[credential]
access_key_id     = { env = "SEC_AWS_ACCESS_KEY_ID" }
secret_access_key = { env = "SEC_AWS_SECRET_ACCESS_KEY" }
# session_token 可选（临时凭据）
# 或 { file = "/path/secret.json", field = "secret_key" }（文件必须 0600）

# 阿里云
vendor = "ALIYUN"
[credential]
access_key_id     = { env = "SEC_ALIYUN_ACCESS_KEY_ID" }
access_key_secret = { env = "SEC_ALIYUN_ACCESS_KEY_SECRET" }
```

阿里云 RAM 只读账号怎么建、需要哪几个 action、以及 `Forbidden.RAM` / 换 `source_code`
后重新接入的排障步骤，见 [`docs/aliyun-account.md`](docs/aliyun-account.md)。
腾讯云 CAM 只读子账号的最小权限与排障见 [`docs/tencent-account.md`](docs/tencent-account.md)。

AWS 的专属参数放在 `[vendor_options]`（core 不解析，由 `harvest-aws` 强类型校验）：

```toml
[vendor_options]
partition = "aws"   # aws / aws-cn / aws-us-gov
```

## 常驻调度：`run`

```bash
wist-harvest run --config ... --source ... \
  [--run-at 00:30]      # 每天几点（Asia/Shanghai），默认 00:30；与 --interval 互斥
  [--interval 30m]      # 或固定间隔
  [--jitter 5m]         # 抖动上限，默认 5m：避免多站点同秒打云 API
  [--max-retries 3]     # 同一周期内最多额外重试几次，默认 3
  [--backoff-base 60s] [--backoff-max 15m]
  [--shutdown-grace 30s]
  [--now]               # 启动后立即跑一轮，不等第一个定点
  [--fresh]
```

两条语义是有意分开的，别混成一条：

- **到点就跑**：下一轮定点由墙上时钟算出，失败与重试都**不推迟**它
  （`Scheduler::next_scheduled` 与失败计数完全解耦）。
- **失败退避**：失败后按 `base * 2^(n-1)`、上限 `--backoff-max` 安排一次**额外重试**；
  每个周期最多 `--max-retries` 次，重试时间若晚于下一个定点就直接丢弃。
  所以退避只影响「补救」，不会把日常巡检拖成越来越晚。

另外三条行为：

- **单轮并发**：到点时若上一轮还没结束，本轮直接跳过并记 `warn`；
  跨进程还有一层 `flock` 租约（`run_once` 内部），跳过不会变成双采。
- **每轮重新读配置与凭据**：配置改了不用重启容器，凭据轮换下一轮就生效。
- **优雅退出**：SIGTERM/SIGINT → 通知在飞轮次取消。抓取中的轮次会在工作项边界
  停下来进 `Aborted`（**数据平面零帧**，spool 留着下次续跑）；已经 `Verified`
  的轮次会正常发完再退。等不到 `--shutdown-grace` 就直接退出，退出码 `0`。

## 接入网关（为什么 `run` 不会自己接入）

采集器只作为网关栈（`wist-gateway-stack`）的服务存在，所以接入有**唯一一个入口**：栈的
`harvest-bootstrap`。它用管理面 token 向网关现签一张一次性券，拿到**当场换成客户端证书**
（券不落盘），成功后才拉起 `run`。

因此：

- `run` 发现没有客户端证书时**直接报错并按拍重试**（`connect()` 不发任何接入请求）；
- 盘上也没有“投券”这个入口：`<state_dir>/enroll.ticket` 与 `HARVEST_ENROLL_TICKET` 都已删除，
  留着它们只会多一条靠属主 / 写入时机都对的隐式旁路；
- 重新接入（换了 CA、身份泄露、换机器）：删掉 `<state_dir>/identity/`，再 `gops run start`
  让 bootstrap 重跑一遍。

证书是**长期**身份（37 天，剩 ≤7 天自动续期；被吊销就 `403`）。

## 容器 healthcheck

```yaml
healthcheck:
  test: ["CMD", "/usr/local/bin/wist-harvest", "diagnose",
         "--config", "/etc/wist-harvest/harvest.toml",
         "--source", "/etc/wist-harvest/sources.d/tencent-cloud-prod.toml",
         "--quiet"]
  interval: 60s
  timeout: 10s
  retries: 3
```

`diagnose` 是**离线、非交互**的：检查配置可读、凭据来源存在且文件 0600、
spool/state 目录可写、数据平面端点可解析、是否有可续跑 spool。
端点**只校验 `host:port` 形态、不做 TCP 拨号**——对端一忙就重启采集器只会放大故障。
`--quiet` 只输出失败项；输出里不会出现凭据值（成功读到的值会注册进脱敏器做兜底）。

## 运行不变量（都有测试）

1. **不完整不发**：`Aborted` → 零帧。发送只在 `Verified` 之后发生，
   `run::fill_and_publish` 是唯一调用点。单个工作项失败属于类型级 partial，不进
   `Aborted`；只有所有计划类型都 `failed`/`skipped`（没有任何可发布类型）才 `Aborted`。
2. **空 ≠ 失败**：某类型 0 行时，除"范围完整 + 云端确实为空 + `service.allow_empty`
   放行该类型"三者同时成立外，该类型记为 `failed`（`error_class = integrity`），
   不拖垮其他类型。`allow_empty` 可以写 `true`/`false`，也可以写 `["EIP"]` 这样的
   类型列表——别为了养一个空类型把其余类型的保护一起关掉。
3. **类型级覆盖，账号级作用域**：`coverage.scope = account` 只表达「账号可见地域全集」，
   不再因为关掉某个 `assets.<type>` 而降级；类型是否完整由 `coverage.type_states` 逐类型
   声明（关闭/未计划为 `skipped`，任一类非 `complete` 时 `coverage.complete = false`）。
   下游按 `type_states[resource_type].state == complete` 逐类型决定能否退役，
   所以关掉一类不会阻止其余 `complete` 类型退役，也不会把空数组当成"这类资产都没了"
   的证据。
4. **重放幂等**：同一 spool 重发同一 `snap_id`，帧体逐字节一致
   （`collected_at` 固定记录在 manifest 里，不是每次取当前时间）。
5. **续跑**：manifest 记录每个工作项的 `completed`，重启后只重抓失败项；
   未完成项整项重抓（`begin_item` 先截断文件）。**计划变了或超过
   `service.max_resume_age_ms`（默认 24h）就放弃旧 spool**（状态 `Abandoned`，保留供诊断），
   开新 `snap_id` 重采——否则一份永远续不完的旧 spool 会让采集器永不发布。
6. **读文件本身**：组装前核对每个工作项的实际行数与 manifest 一致，文件缺失/行数不符
   一律 `Aborted`（只信 manifest 会把"文件没了"发成"这类资产 0 行"）。
7. **完整性证据两种形态**：有总数的云（腾讯云/阿里云）看「实收 == `TotalCount`」；
   无总数的云（AWS/Azure）看「游标耗尽」。两者都记到 manifest 的 `completeness` 里，
   **不存在「没有 TotalCount 就不校验」的路径**；旧 manifest 回落 `expected_rows`。
8. **凭据零泄漏**：凭据表里的真实值全部注册到全局脱敏器，
   日志/报告/manifest 失败原因都过一遍；云 API 错误体裁到 `Code`/`Message`/`RequestId`。

## spool 目录

```
<spool_dir>/<producer>/<snap_id>/
  manifest.json                                   # 原子写（tmp + rename）
  items/CLOUD_HOST/ap-guangzhou.default.ndjson
  items/EIP/ap-guangzhou.wanip.ndjson             # Filters=[address-type=WanIP]
  items/EIP/ap-guangzhou.all.ndjson               # 不带过滤
  items/VPC/ap-guangzhou.default.ndjson
  items/SUB_NET/ap-guangzhou.default.ndjson
  items/NETWORK_INTERFACE/ap-guangzhou.default.ndjson
  items/VPC_PEERING/ap-guangzhou.default.ndjson
  items/CLOUD_NETWORK/global.default.ndjson       # 账号级全局，每轮只采一次
  items/SECURITY_GROUP/ap-guangzhou.default.ndjson
  items/NAT_GATEWAY/ap-guangzhou.default.ndjson
  items/NETWORK_ACL/ap-guangzhou.default.ndjson
```

运行报告落 `<state_dir>/runs/<snap_id>.json`，租约锁在 `<state_dir>/lease/`。

## 取舍与偏离（P0 明确做了选择的地方）

1. **没有 `harvest-source` crate。** 设计说明 §3 的目录里有一个独立的
   `harvest-source`（`Source` 契约）。三家厂商（腾讯云/AWS/阿里云）共用的只有接口与驱动，
   量级还撑不起一个独立 crate，所以 `Source`/`Sink`/`CostSource` 契约与 `page` 驱动
   都在 `harvest-core`。真要再膨胀时再抽，改动只是 `pub use`。
2. **`snap_id` 里的 `:` 换成 `-`。** 公式是 `{producer}-{scope_hash}-{ts}`，而
   `producer = {source_code}:{group}`。`snap_id` 要当目录名用，所以实际落盘形态是
   `tencent-cloud-prod-inventory-<hash>-<ts>`。另外 `snap_id` 时间戳只到秒，
   同一秒内的两轮会撞目录名，因此新一轮会追加 `-1`/`-2` 后缀（`Spool::next_available_snap_id`）。
3. **`collected_at` 存在 manifest 里。** 为了"同 `snap_id` 重放逐字节一致"，
   观测时间在建 spool 时固定，续跑/重发沿用，而不是每次取 `now`。
4. **帧格式是 ASCII 十进制长度前缀**（`{"<字节数>"} {正文}`），不是二进制前缀。
   这是按 `wist-agentd` 的 `TcpFraming::Len` 与真实 wparse 验证过的：早先按 BE u32 实现时
   帧看起来"发出去了"，引擎却一条也收不到。集中在 `harvest_warp::frame`，改一处即可。
5. **`DescribeVpcs`/`DescribeSubnets` 的 `Limit`/`Offset` 用字符串。** 这是按交接
   文档的既有实现沿用的；腾讯云官方接口签名是整型。**接真实账号前必须验一次**，
   若被拒绝，把 `PageSpec::limit_as_string` 改成 `false` 即可（一处 switch）。
6. **`Aborted` 的保留与清理。** 报告与 spool 都保留，但没有实现按 TTL 自动清理
   （设计 §5 要求"按 TTL 清理"），见 TODO。
7. **spool 用同步文件 IO。** 每页写一次、量级可控；没有改成 `spawn_blocking`。
8. **`concurrency` 只解析不生效。** P0 顺序抓取，字段留着以免下一阶段改配置结构。
9. **`allow_empty` 按类型判定。** 某类型整体 0 行即视为可疑（需要显式开关），
   而不是按整帧 0 行判断——这样"少采了一类"不会静默变成"这类资产没了"。开关本身也
   可以只给某几类（`allow_empty = ["EIP"]`），不必为了一类牺牲其余三类的保护。
10. **TLS 只跑到配置构建层。** 测试用明文 TCP 覆盖帧协议与 ACK 语义；
    mTLS 握手路径需要真实证书，P0 没有做端到端测试。
11. **调度时区固定 `+08:00`。** `--run-at` 解释为 Asia/Shanghai 挂钵时间；
    该时区 1991 年后无夏令时，固定偏移就够，不为它引入时区数据库。
12. **抖动用 splitmix64 采样**（seed 取系统时间纳秒），不引入随机数依赖；
    采样函数是纯函数，测试可直接带入固定 seed。
13. **`run` 启动后不立即采集**，只等第一个定点（防容器重启风暴→连续打云 API）；
    需要"起来先跑一轮"就加 `--now`。
14. **取消只在工作项边界生效。** 一个工作项写到一半被打断会留下半份 spool，
    所以信号到达后等当前工作项写完再判；已 `Verified` 的轮次会发完再退。
15. **`diagnose` 不再拨号。** 上一版的 TCP 探测已改成只校验 `host:port` 形态：
    把数据平面可达性写进 healthcheck，会让下游一次抖动连锁重启所有采集器。

## TODO（明确没做）

- **AWS 的成本链路**（CUR / Cost Explorer）—— `cost` 对 AWS 会明确报错；
  接入前需要和 `wist-cost` 一起把契约里的 `vendor` 枚举与账单口径定版；
- **`wist-cost` 的 vendor 枚举**已扩到 `ALIYUN`（`wist-cost` 0.3.0 起）；同版本发布两侧，
  否则阿里云账单 manifest 会被旧消费方拒收；
- 成本：18 个月回填的编排（现在是「一个范围跑一次」，外层脚本串）；COS 直传（现在只写本地目录）；
- `exposure` 组的规则明细（安全组/ACL/NAT 规则、路由表与路由条目）与负载均衡监听器/转发规则/后端/健康检查；
- `env_ref` 的语义（设计 §9 缺口 3）：当前按配置直传，不做账号/项目/VPC 的切分推导；
- `harvest_*` Prometheus 指标（报告已落盘，指标端点未接）；
- 报告查询接口（现在只有文件）；
- `Aborted` spool 的 TTL 清理（现在只做到「超龄不再续跑」，不删目录）；
- 并发抓取（`service.concurrency` 已解析但未生效）；
- 调度：没有跨重启的"上次定点"记录（重启后按当前墙钟算下一次）；
  `--interval` 也不跨重启延续节奏；
- 调度：没有持久化"连续失败次数"，重启后退避从第 1 级重新开始；
- AWS 的联调：真实签名/分区/STS 临时凭据（目前用固定向量 + mock 验证）；
  腾讯云的 `DescribeVpcs`/`DescribeSubnets` 字符串分页参数仍需真实账号确认；
  腾讯云 `DescribeBillResourceSummary` 的金额字段名（`RealTotalCost` 等）与行粒度也要跟真实账单核对——
  字段名不对会在第一行直接报错（不会静默入一份“金额未知”的账）；
- 阿里云的联调：RPC 签名用固定向量 + mock 验证，仍需真实账号确认地域/字段形状；
  `QueryAccountBill` 的 `Granularity`（月账单 `MONTHLY` / 按日 `DAILY`）与按 `InstanceID`
  的聚合粒度也需要真实账单核对；
- 单帧上限超限时的下游分片组装（设计 §9 缺口 2）。
