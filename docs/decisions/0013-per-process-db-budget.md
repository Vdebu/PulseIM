# ADR 013：按进程分配 PostgreSQL 连接预算

状态：已实现；真实 SQL 等待及独立进程故障恢复已通过 [CI #53093565608](https://github.com/Vdebu/PulseIM/actions/runs/53093565608)。

## 背景

V0.5 将消息事务移入独立进程，但每个 `sql.DB` 原先固定允许 20 条连接。两个 gateway、一个 message service 各自使用独立连接池；RPC 准入 16 并不意味着整个部署只消耗 16 个数据库连接。增加实例或 worker 可能把压力转移到数据库。

## 决策

- 不改变 PostgreSQL schema、消息事务、RPC 协议或默认 20 open / 5 idle。
- 两个进程均在启动前校验 `PULSE_DB_MAX_OPEN_CONNS`（1–100）、`PULSE_DB_MAX_IDLE_CONNS`（0–max open），分别应用到自己的 `sql.DB`；只填较小 open 时将默认 idle 降至不超过 open，显式矛盾值拒绝，而非静默修正。
- `0` idle 表示归还后不保留空闲连接；不允许 `0` open，因为 `database/sql` 中那代表无限制。池设置独立于 RPC client/server 及 MQ worker 数量。
- 启动日志仅记录预算；网关已存在的显式 loopback `/internal/mq` 和 `/internal/benchmark` 提供连接池快照及累计等待数据，不另开公网端点。消息进程尚无运行时 metrics exporter。
- 通过真实 SQL 独占两条连接，验证第三个调用等待并超时，释放后恢复。新增可独立执行的实际进程强杀恢复实验，CI 使用隔离 PG schema 和真实 RabbitMQ；本地无测试 broker 时使用拒绝 AMQP 握手的本机测试 listener，不模拟确认成功。

## 容量边界与替代方案

总预算需按实例求和：`gateway_count × gateway_max + message_count × message_max + 其他客户端预算`，留出 PostgreSQL 管理/监控、迁移和其他应用的可用连接余量。只有配置被所有进程遵守时才是本组应用的连接上限，不是跨部署分配器。

固定每进程 20 配置简单，但无法针对网关读、后台 relay/consumer 和消息写分别分配。无限制池会将拥塞直接推往数据库；自动按实例数协调的全局连接代理或 PgBouncer 需额外部署和真实负载数据，不在本阶段引入。过低预算可能让请求在连接池中等待，甚至使健康消息服务因为外部 deadline 超时而被熔断；过高预算同样可能降低吞吐。需要同时观察 wait_count、wait_ns、连接数、RPC、SQL 锁等待与实际业务延迟，不能单凭并发参数决定最优值。

## 失败语义

连接池配额是资源约束而非流量限流；未获得连接的调用受自身 context 控制。RPC 调用超时可能发生在排队、事务或回复阶段，不能推断是否提交，必须保留原 client_id 重试。健康接口仅证明网关活着，历史读取可能独立可用，但共享数据库故障仍会波及两个进程。故障恢复实验不证明跨主机可用性或容量。
