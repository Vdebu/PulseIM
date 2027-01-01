# PulseIM

面向后端进阶学习的即时通讯系统。通过公开频道、私聊与可靠消息传输逐步学习 Go 并发、数据库、消息队列、分布式路由与微服务设计。

## 当前阶段：V0.6 第一阶段（统一 Prometheus 指标）

- 用户注册、登录、退出（bcrypt 密码散列、HttpOnly 会话 Cookie）
- 公开频道创建与列表、双人私聊（仅参与者可读取/接收）
- WebSocket 实时推送，HTTP 持久化发送与确认
- 基于客户端消息 ID 的幂等发送、游标分页历史
- 有界客户端发送缓冲区、Ping/Pong、断线重连
- Vue 3 + TypeScript 响应式前端，Vite 构建后嵌入 Go 服务
- 联系人在线状态、多窗口/多设备连接计数、连接断开与重新登录
- PostgreSQL 持久化登录会话、24 小时有效期、跨重启恢复、登录设备列表及独立撤销
- 房间内独立提交序号、双向分页、活动会话漏消息补齐、持久化已读游标与多端未读同步、双人私聊已读回执
- 独立 Go WebSocket 负载生成器、HTTP/WS 分位延迟、扇出正确性、数据库连接池和房间锁获取查询指标
- PostgreSQL Transactional Outbox + RabbitMQ 异步消息通知（可选），发布确认、租约重试、手动 ACK、死信，保留历史补齐
- 可配置的并行 Relay/Consumer、在途事件协调去重与分阶段时延指标
- 可选 Redis Pub/Sub 跨网关消息可用通知，私聊权限仍由 PostgreSQL 校验；支持跨网关已读提示、会话撤销通知及重订阅补齐
- 可选独立本机 gRPC 消息写命令，保持 HTTP API、原 SQL 事务和 Outbox，明确 RPC deadline、503/504 及幂等重试；仍共享数据库
- RPC 双侧有界并发、快速拒绝、熔断与唯一半开探测；可选本机 `/internal/rpc` 聚合诊断，不自动重试或回退
- PostgreSQL 连接池按进程配置独立配额；可复现真实消息服务强杀、同地址恢复与幂等重试实验（真实验收见开发日志）
- 可选本机 Prometheus 指标：HTTP 直方图、WebSocket 连接、RPC 状态、SQL 连接池、MQ/Outbox 与 Redis 聚合指标；独立端口、低基数标签、后台采样
- 内存存储（快速演示）及 PostgreSQL 存储（持久化）

## 快速体验（Windows / Linux）

需要 Go 1.23.4 或兼容版本，以及 Node.js 22.12+（或 24+）。在项目根目录执行：

```powershell
go mod download
cd frontend
npm ci
npm run build
cd ..
go run ./cmd/pulseim
```

打开 http://127.0.0.1:8080 。注册一个账户，再用无痕浏览窗口注册另一个账户，即可测试频道、私聊以及实时接收。默认内存模式关闭进程后不会保留数据。

## PostgreSQL 运行方式

### Windows 本机 PostgreSQL（无需 Docker）

创建独立开发库与测试库，分别配置具有各自建表权限的非超级用户。当前开发机已创建 `pulseim`（`pulseim_dev`）及 `pulseim_test`（`pulseim_test`）。密码随机生成，保存在本地、Git 忽略的 `.env.local`，不要提交或分享。其他机器自行创建对应角色及数据库后，在 `.env.local` 中以 URL 编码的凭据填写：

```dotenv
DATABASE_URL=postgres://pulseim_dev:YOUR_DEV_PASSWORD@127.0.0.1:5432/pulseim?sslmode=disable
TEST_DATABASE_URL=postgres://pulseim_test:YOUR_TEST_PASSWORD@127.0.0.1:5432/pulseim_test?sslmode=disable
```

在项目根目录的 PowerShell 中：

```powershell
.\scripts\local.ps1 -Mode Run
# 另一个终端：只使用专用测试库，缺少 DSN 直接失败
.\scripts\local.ps1 -Mode Test
```

打开 http://127.0.0.1:8080，可设置 `$env:PULSE_ADDR = "127.0.0.1:8081"` 使用其他端口。pgAdmin 可连接本机 5432 查看 `pulseim` 的 Schemas → public → Tables；测试库含自动测试产生的合成数据。两库独立，不使用旧项目数据库。

在 PostgreSQL 模式，24 小时内未撤销的登录会话在服务重启后仍有效；升级前旧内存会话需要重新登录一次。点击左下角“登录设备”可查看、撤销其他浏览器登录。一个登录会话可能对应多个标签页，不代表唯一物理设备。内存模式仍不保留重启后的会话。

升级 V0.2 第三阶段前关闭旧版本服务，建议备份开发库。首次启动会在事务内执行 `0001_room_sequence.sql`，保留既有消息并按旧 id 回填各房间序号。之后启动仅检查版本标记；无需手工删除旧表。旧 API 的 `before` 已明确由 `before_seq` 替代，新版本需要配套前端。

### Docker

安装并启动 Docker 后：

```powershell
docker compose up --build
```

同样打开 http://127.0.0.1:8080 。数据库端口 5433 仅绑定本机，数据保存到 Docker volume。
如只需要数据库容器：

```powershell
docker compose up -d postgres
$env:DATABASE_URL="postgres://pulseim:pulseim_dev_only@127.0.0.1:5433/pulseim?sslmode=disable"
go run ./cmd/pulseim
```

上述密码仅用于本机开发，严禁复用到公网部署。默认监听 127.0.0.1:8080，可使用 PULSE_ADDR 修改地址。首次连接 PostgreSQL 会初始化基础数据表与公开频道。

### 启用 RabbitMQ（可选）

完整 Docker Compose 启用 PostgreSQL 与 RabbitMQ，5672/15672 仅绑定本机。使用现有 Windows PostgreSQL 时，可单独运行 `docker compose up -d rabbitmq`，在 Git 忽略的 .env.local 中配置 PULSE_AMQP_URL 与 PULSE_MQ_QUEUE，再用原有本机脚本启动。具体步骤见 [V0.3 学习档案](docs/learning/v0.3-outbox-rabbitmq.md#3-动手复现独立本机开发环境)。不设置二者仍保留直接推送；停止旧服务后首次启动执行 migration 2，不补发旧历史。不同数据库必须使用隔离队列；不混跑多个网关。启用后 MQ 暂时不可用时已提交消息仍存在，等待后台重试；健康端点只代表进程存活，而非 broker 就绪。

## 测试

```powershell
go test ./...
go vet ./...
```

测试覆盖真正的 HTTP/WebSocket 客户端、两用户互发、第三方私聊隔离、幂等重试、游标分页以及慢客户端隔离。配置 TEST_DATABASE_URL 可以在专用测试数据库上运行同一套集成测试及真实 PostgreSQL 并发私聊/消息幂等测试（会写入测试数据，不会清空数据库）。GitHub Actions 使用独立 PostgreSQL 与 RabbitMQ 服务执行集成验证。V0.3 首次真实服务 CI 已通过：35 个 Go 顶层用例与 10 个子用例（race、无跳过），直接投递与 MQ 投递浏览器各 2 项通过，见 [CI 验收](https://github.com/Vdebu/PulseIM/actions/runs/52554892215) 与开发日志。

第一次真实 PostgreSQL CI 验证已通过，见 [开发日志](docs/development-log.md#ci-实测证据与-git-同步边界)。本机未配置独立数据库时仍可运行内存模式的测试；CI 要求数据库测试不能跳过。

### 前端开发与验证

在 Go 后端运行后，于另一个终端执行：

```powershell
cd frontend
npm ci
npm run dev
```

Vite 开发服务器代理 HTTP 与 WebSocket 请求到后端，使用终端显示的地址；若后端改端口，启动前设置 `$env:PULSE_BACKEND = "http://127.0.0.1:8081"`。生产构建运行 `npm run build`（含严格类型检查），构建产物被 Go embed 引入，不提交 Git；必须重新构建 Go 才能包含新的前端产物。

浏览器端到端测试会注册合成测试账户、写入消息。只对独立测试库启动的后端设置 `PULSE_E2E_URL`，在 frontend 执行 `npm run test:e2e`。首次运行可安装 Chromium：`npx playwright install chromium`；如使用本机 Chrome 设置 `PULSE_E2E_BROWSER=chrome`。CI 自动构建并运行浏览器和后端测试。

### 网络负载基线（Windows PowerShell）

在项目根目录运行（脚本启动并关闭自己创建的独立服务器，动态分配本机端口）：

```powershell
.\scripts\benchmark.ps1 -Mode Memory -Clients 20 -Writers 4 -Rooms 1 -Messages 100
.\scripts\benchmark.ps1 -Mode Postgres -Clients 100 -Writers 16 -Rooms 1 -Messages 500
.\scripts\benchmark.ps1 -Mode Postgres -Clients 100 -Writers 16 -Rooms 8 -Messages 500
```

PostgreSQL 模式只允许专用本地 `_test` 数据库；测试会保留合成账号/频道/消息，不清空任何数据库。报告保存至 Git 忽略的 `data/benchmarks/`。普通服务不启用诊断接口；生成器只接受显式测试服务和字面量 loopback。所有客户端接收公共频道消息，因此 100 个连接 × 500 消息预期 50,000 次投递。测试报告失败、漏送、重复、断开、持久化历史及资源指标，成功样本的 P95/P99 不能脱离完整性计数解释。Linux CI 包含小规模网络冒烟及显式触发的对照基线。详见 [学习笔记](docs/learning/v0.2-loadtest.md)；[首轮 CI 基线数据与分析](docs/benchmarks/2026-12-29-ci-baseline.md)记录五轮实测及未归因性能波动，不等于生产容量。

### 双网关本地体验（可选）

停止原来使用同一数据库的单网关进程，再运行（开发环境，使用现有 Compose 数据卷）：

```powershell
docker compose -f compose.yaml -f compose.cluster.yaml --profile cluster up -d --build
```

使用两个独立浏览器配置文件访问 http://127.0.0.1:8080 和 http://127.0.0.1:8081（Cookie 不按端口隔离，两个普通同源标签页不能模拟独立登录）。可通过 PULSE_HTTP_PORT、PULSE_PEER_PORT、PULSE_REDIS_PORT 调整宿主机端口。两个网关必须使用相同 DB、同一 RabbitMQ 队列和同一 Redis namespace，并同时启用集群模式。使用已有本机 PostgreSQL 时也可单独启动 Redis（`docker compose --profile cluster up -d redis`），在 Git 忽略的 .env.local 配置 PULSE_REDIS_URL、PULSE_REDIS_NAMESPACE，两个终端分别指定 PULSE_ADDR（注意选择空闲端口）。不要将开发 broker/Redis 暴露公网或与真实数据交叉混用。

集群 WS 仅发送消息可用提示，客户端经过鉴权查询 PostgreSQL 历史与 room_seq；Redis Pub/Sub 不保证持久投递，订阅恢复后重新握手及历史同步。在线状态使用每网关独立 Redis 租约，支持跨节点多设备与异常退出后过期；远端注册表故障显示状态未知。设置 PULSE_CLUSTER_TARGETED=1（默认 0）启用私聊消息定向通知，公共频道及控制通知仍广播；目标不完整、超限或发布异常时回退广播，客户端始终周期性补齐历史。独立测试 Redis 地址使用 TEST_REDIS_URL。在字面量 loopback 启动时可设置 PULSE_CLUSTER_DIAGNOSTICS=1 读取 /internal/cluster 聚合计数、路由回退与 presence 续租诊断。当前单节点 benchmark 不支持集群提示协议，另有三个网关的小规模同口径比较。

详见[跨网关学习档案](docs/learning/v0.4-redis-gateway.md)及[ADR 008](docs/decisions/0008-redis-gateway-notices.md)。

真实[CI #52908067619](https://github.com/Vdebu/PulseIM/actions/runs/52908067619) 已通过第一阶段；[CI #52912547767](https://github.com/Vdebu/PulseIM/actions/runs/52912547767) 验收第二阶段的分布式租约与网关强杀；[CI #52917701089](https://github.com/Vdebu/PulseIM/actions/runs/52917701089) 验收私聊定向、回退、遗漏提示恢复及真实三网关对照（无关网关私聊帧数 30→0）。详见[对照报告](docs/benchmarks/2026-12-31-ci-targeted-routing.md)。尚未验证完整生产容量。

### RabbitMQ 故障与网络对照

可选本机聚合指标：在 MQ 模式、字面量 loopback 启动前设置 PULSE_MQ_DIAGNOSTICS=1，访问 /internal/mq；独立测试 broker 的 TEST_AMQP_URL 配合 benchmark.ps1 -Mode RabbitMQ 可进行同口径 WebSocket 压测。实际故障实验、指标含义和验收结果见 [V0.3 第二阶段](docs/learning/v0.3-mq-recovery-benchmark.md) 与开发日志。正常模式无公开诊断端点。真实 CI 已通过停机恢复、两种模式浏览器回归、两个 smoke 及八轮直接/MQ 对照，见 [基线表及性能分析](docs/benchmarks/2026-12-29-ci-mq-comparison.md)。

### V0.5 独立本机消息写服务（可选）

保持原运行方式不变；只有在 PostgreSQL + RabbitMQ queued mode 配置好后才显式启用。两进程共用同一个数据库/schema 与迁移版本。将独立随机 32 字节 hex token（64 个 hex 字符）保存在 Git 忽略的 `.env.local` 的 `PULSE_MESSAGE_RPC_TOKEN` 中，不提交、不共享。终端 A：

```powershell
.\scripts\local.ps1 -Mode Message
```

日志显示自动分配的 RPC 地址（也可手动设置 PULSE_MESSAGE_LISTEN 为字面量 loopback 的空闲端口）。终端 B：

```powershell
$env:PULSE_MESSAGE_RPC_ADDR = '127.0.0.1:实际RPC端口'
$env:PULSE_ADDR = '127.0.0.1:0'
.\scripts\local.ps1 -Mode Run
```

使用终端 B 的 HTTP 地址体验原来的功能。RPC 仅本机 loopback，无 TLS，不能直接部署到公网或跨主机；网关仍负责会话鉴权、历史查询、Outbox relay、MQ/Redis 消费及 WebSocket。RPC 写入 3 秒上限，失败不回退本机写入；503/504 不证明写失败，保持原 client_id 重试。网关历史/会话仍可在消息写服务离线时独立读取。查看[本阶段实验](docs/learning/v0.5-message-rpc.md)及[ADR 011](docs/decisions/0011-message-command-rpc.md)。专用 PG 集成测试及 CI 独立进程浏览器测试见开发日志。

RPC 默认网关与消息服务分别最多 16 个在途写调用（无排队），连续 3 个依赖失败打开熔断器，2 秒后最多一笔真实写请求探测。只在对应终端设置环境变量：网关 `PULSE_RPC_CLIENT_MAX_INFLIGHT`、`PULSE_RPC_FAILURE_THRESHOLD`、`PULSE_RPC_COOLDOWN_MS`；消息服务 `PULSE_RPC_SERVER_MAX_INFLIGHT`。网关显式 `PULSE_RPC_DIAGNOSTICS=1` 且绑定字面量 loopback 时，可访问 `GET /internal/rpc`；只显示本进程计数，不是依赖 readiness。超载和熔断均快速返回 503，不写本地备用消息。详见[故障治理实验](docs/learning/v0.5-rpc-governance.md)与[ADR 012](docs/decisions/0012-rpc-overload-and-circuit.md)。

两个 PostgreSQL 进程可各自在启动终端设置 `PULSE_DB_MAX_OPEN_CONNS`（1–100，默认20）、`PULSE_DB_MAX_IDLE_CONNS`（0–max open，默认不超过5），保留原默认行为。预算是每进程的，不是全局限流；需汇总全部实例并预留数据库其他客户端连接。隔离测试库可执行 `go test -v -count=1 -tags rpcprocess ./internal/messagerpc -run '^TestRPCProcessCrashRecovery$' -timeout 4m`，只强杀测试自己创建的进程，不影响开发实例。详见[进程恢复与连接池实验](docs/learning/v0.5-process-recovery-budget.md)与[ADR 013](docs/decisions/0013-per-process-db-budget.md)。

### V0.6 Prometheus 指标（可选）

在网关和/或消息进程的启动终端设置 `$env:PULSE_METRICS_ADDR = '127.0.0.1:0'`，从 `metrics listening` 日志读取各自实际地址，再访问 `/metrics`。不设置则默认禁用；只允许字面量 loopback，不暴露在业务 HTTP 端口。可在已安装的本机 Prometheus 中复制 [配置示例](ops/prometheus.example.yml)，将 targets 改成实际地址。Outbox 5 秒间隔后台采样、1 秒 SQL timeout，失败省略积压值；共享库积压不能跨网关求和。详见[指标实验](docs/learning/v0.6-prometheus-metrics.md)及[ADR 014](docs/decisions/0014-low-cardinality-metrics.md)。Grafana、真实抓取服务器与链路追踪后续建设。

## 项目结构

```
cmd/pulseim/             HTTP/WebSocket 网关启动、配置、资源生命周期
cmd/pulsemessage/        独立本机 gRPC 消息写服务
api/message/v1/           Protobuf 契约与生成的 Go stub
internal/messagerpc/      gRPC 边界、服务认证、错误映射与故障测试
internal/rpcguard/        进程级准入、熔断状态机和聚合快照
internal/observability/   低基数 Prometheus 指标、缓存采样和本机 exporter
cmd/pulsebench/          独立网络负载命令行
internal/chat/           HTTP API、Hub、Store、认证及测试
  schema.sql             PostgreSQL 表与索引
internal/loadtest/       并发压测、事件关联、历史验证与指标统计
internal/mq/             RabbitMQ 发布确认、消费、死信和重连
internal/cluster/        Redis 通知出版/订阅、隔离命名空间、重连与指标
frontend/                Vue 3 + TypeScript、Vite、浏览器端到端测试
internal/web/            embed 构建后的前端资源与静态 HTTP 服务
docs/                    架构取舍、迭代和学习路线
ops/                     本机 Prometheus 抓取配置示例
.github/workflows/       自动化测试
```

## 业务与技术演进

1. V0.1：单进程、基础消息流（本机与 CI 验收完成）。
2. V0.2：在线状态、持久化会话与登录设备管理、房间内提交序号与已读游标、多端同步与可重复负载测试已实现。
3. V0.3：Transactional Outbox + RabbitMQ、停机恢复、网络对照以及有界并行投递；第三阶段回归与性能验收见开发日志。
4. V0.4：Redis Pub/Sub 多网关通知与故障恢复；分布式在线租约；私聊定向路由与同口径小规模跨网关比较。
5. V0.5：第一阶段拆出消息写命令（gRPC、超时、认证、失败结果与重试）；第二阶段实现双侧有界并发、熔断、诊断；第三阶段增加按进程连接池预算与真实二进制故障演练。用户及历史等仍在网关；后续按实际需要研究服务发现和跨主机安全。
6. V0.6：第一阶段统一 Prometheus 指标及真实进程抓取检查；随后落实 Prometheus/Grafana、链路追踪、容量与故障实验。
7. 最终交付：[交互式学习实验室](docs/learning/learning-lab-plan.md)，结合真实源码、消息链路模拟、故障实验、自测及面试复习。

WebSocket 推送尚非可靠消息队列：活动会话从已提交的历史补齐遗漏，非活动会话同步未读摘要，进入会话默认打开最新页。MQ 模式提供可重试的异步通知，不是端到端 exactly-once 或用户送达保证。定向仅是私聊通知优化，索引陈旧时可能遗漏提示；未知或失败退化广播，接收端独立鉴权，浏览器通过定期历史同步恢复。分布式在线状态为最终一致，租约/路由脚本支持独立 Redis，不支持 Redis Cluster 分片。集群容量、生产安全与限流尚未完成。不要将本阶段作为公网生产环境使用。

详细设计与 API 见 [docs/architecture.md](docs/architecture.md)。

## 学习档案（建议从这里开始）

这不是单纯的功能清单。每个阶段都会记录真实开发过程、难点、失败路径、设计取舍与验证结果，便于独立理解代码和准备复试。

| 文档 | 阅读目的 |
| --- | --- |
| [学习导览](docs/learning/README.md) | 学习路线与各阶段完成标准 |
| [V0.1 关键流程与难点](docs/learning/v0.1-walkthrough.md) | 从发送一条消息追到数据库和 WebSocket；重点理解并发、幂等及权限 |
| [V0.1 动手实验与排障](docs/learning/v0.1-labs.md) | 亲手复现正常流程、重试、慢消费者和并发边界 |
| [V0.2 在线状态与 Vue 前端](docs/learning/v0.2-presence.md) | 长连接生命周期、并发计数、前后端分层及实验 |
| [V0.2 持久化登录与设备管理](docs/learning/v0.2-sessions.md) | Cookie、会话哈希、SQL 事务、鉴权边界、会话撤销与 WebSocket |
| [V0.2 消息顺序与已读](docs/learning/v0.2-sequence-reads.md) | PostgreSQL 锁、连续分页、多端游标竞态、故障注入 |
| [V0.2 网络压测](docs/learning/v0.2-loadtest.md) | 并发连接、扇出、正确性、百分位、连接池和锁查询 |
| [V0.3 故障恢复与 MQ 对照](docs/learning/v0.3-mq-recovery-benchmark.md) | 实际停机、监控、吞吐与延迟边界 |
| [V0.3 并行投递](docs/learning/v0.3-mq-parallel-workers.md) | SKIP LOCKED、有界 Worker、并发去重与乱序恢复 |
| [V0.3 并行投递实测](docs/benchmarks/2026-12-30-ci-mq-parallel.md) | 12 轮 Worker 对照、连接池竞争及原始数据 |
| [V0.4 Redis 跨网关](docs/learning/v0.4-redis-gateway.md) | 竞争消费与广播、丢失修复、会话撤销及权限 |
| [V0.4 分布式在线租约](docs/learning/v0.4-presence-leases.md) | 多端在线、Lua 原子更新、TTL、进程崩溃、未知状态 |
| [V0.4 私聊定向路由](docs/learning/v0.4-targeted-routing.md) | 按成员取网关并集、回退、重复/漏提示、真实对照 |
| [V0.4 路由对照实验](docs/benchmarks/2026-12-31-ci-targeted-routing.md) | Redis 与实际三网关的实测扇出、延迟及局限 |
| [V0.5 gRPC 消息写服务](docs/learning/v0.5-message-rpc.md) | RPC 超时与不确定提交、身份边界和故障实验 |
| [ADR 011：消息写命令](docs/decisions/0011-message-command-rpc.md) | 先拆进程而不拆消息事务 |
| [V0.5 RPC 故障治理](docs/learning/v0.5-rpc-governance.md) | 并发上限、熔断/半开、迟到结果、服务诊断 |
| [ADR 012：RPC 隔离与熔断](docs/decisions/0012-rpc-overload-and-circuit.md) | 双侧快速拒绝，不自动重试或回退 |
| [V0.5 实际进程故障与连接池预算](docs/learning/v0.5-process-recovery-budget.md) | 真进程强杀、同地址恢复、SQL 等待与连接预算 |
| [ADR 013：按进程分配连接预算](docs/decisions/0013-per-process-db-budget.md) | 独立配额、共享数据库限制和资源等待 |
| [V0.6 Prometheus 指标](docs/learning/v0.6-prometheus-metrics.md) | Counter/Gauge/Histogram、固定路由标签、低频积压采样与故障指标 |
| [ADR 014：低基数监控](docs/decisions/0014-low-cardinality-metrics.md) | 独立本机 exporter、不让 scrape 查询 SQL |
| [交互式学习实验室计划](docs/learning/learning-lab-plan.md) | 最终交付课程、故障模拟、自测与源码导航 |
| [ADR 008：跨网关通知](docs/decisions/0008-redis-gateway-notices.md) | Pub/Sub 非持久与消息可用提示的设计取舍 |
| [ADR 007：有界并行投递](docs/decisions/0007-bounded-mq-workers.md) | 并行度、确认关联与去重边界 |
| [V0.3 Outbox 与 RabbitMQ](docs/learning/v0.3-outbox-rabbitmq.md) | 双写原子性、租约、confirm、ACK、重试和死信实验 |
| [ADR 006：Outbox 与 RabbitMQ](docs/decisions/0006-transactional-outbox-rabbitmq.md) | 设计取舍与可靠性边界 |
| [ADR 005：建立负载基线](docs/decisions/0005-measure-before-broker.md) | 测量口径、安全隔离以及与消息队列的关系 |
| [ADR 004：房间序号与已读游标](docs/decisions/0004-room-sequence-read-cursor.md) | 提交顺序、读状态与消息补齐取舍 |
| [开发日志](docs/development-log.md) | 按时间记录真实问题、修复、测试状态和待办 |
| [ADR 001：HTTP 写入 + WebSocket 推送](docs/decisions/0001-http-write-websocket-delivery.md) | 了解协议取舍 |
| [ADR 002：单体先行，Outbox/MQ 后置](docs/decisions/0002-modular-monolith-first.md) | 了解架构演进依据 |
