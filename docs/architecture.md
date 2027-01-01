# 架构与演进依据（含 V0.6 第一阶段）

## 消息流（直接投递模式）

```mermaid
sequenceDiagram
    participant A as Alice 浏览器
    participant H as HTTP API
    participant S as Store
    participant B as WebSocket Hub
    participant R as Bob 浏览器
    A->>H: POST /api/rooms/{id}/messages（client_id）
    H->>S: 检查房间访问权限
    H->>S: 持久化并去重
    S-->>H: 消息 ID / 是否首次写入
    H->>B: 首次写入才广播
    B-->>R: WebSocket message
    H-->>A: 201 或幂等 200
```

### 设计决策

- 发送采用 HTTP 而非双向 WebSocket 应用层发送，是为了明确业务 ACK、错误码和重试协议。WebSocket 负责低延迟服务端通知。
- 私聊在 room_members 中记录两个参与者，任何历史读取和发送都需要服务端验证。Hub 根据房间成员过滤，不依赖前端隐藏。
- PostgreSQL UNIQUE(room_id,sender_id,client_id) 防止同一客户端请求重复插入；同一 key 不同内容返回 409。
- 每个连接拥有 64 条缓冲区；慢客户端满队列时断开，避免阻塞所有用户。客户端打开会话建立最新页基线；活动会话重连按 after_seq 逐页补齐连续序号。
- 全局消息 ID 仅用于身份。房间内 room_seq 由 PostgreSQL 房间行锁、事务内幂等检查和计数更新保证连续提交前缀；不承诺跨房间或 WebSocket 事件到达顺序。
- room_reads 以 (room_id,user_id) 为主键，条件 UPSERT 保证只进不退；未读数排除己方消息，双人私聊显示对端游标，公开频道不公开他人游标。WebSocket read_changed 仅通知有权获知的连接，约 5 秒刷新摘要兜底。参见 [ADR 004](decisions/0004-room-sequence-read-cursor.md)。
- PostgreSQL 模式的 Session 保存在 sessions 表，仅存 256 位随机令牌的 SHA-256 摘要；有效期固定 24 小时，登录轮换旧 Cookie 与新增会话在同一事务完成。每个 HTTP 鉴权请求查存储；单实例 WebSocket 以 session ID 管理，撤销时主动关闭，过期由定时器触发，心跳时重新校验。多实例撤销通知仍待设计。
- 在线状态指当前单实例 Hub 中有至少一个已完成认证握手且尚未移除的 WebSocket 连接。连接统计在同一互斥锁下维护；待握手连接可缓冲消息但不计在线。联系人查询附带在线快照，前端约每 5 秒刷新；不是精确的用户可达性保证，也不是持久化会话。
- 默认本机绑定；注册和登录限流、TLS 终止、治理、审计、管理权限等公网必需功能后续完善。

## V0.3 异步通知模式

PostgreSQL 事务同时提交消息与 outbox 行；HTTP 应答不等待 MQ。后台短租约领取事件、发布并等待 broker confirm，另一个独立消费者手动 ACK（查 SQL 恢复内容和权限后尝试 Hub 扇出）。失败保留待发送或重投，坏事件死信；有界本地去重不是 durable exactly-once。HTTP/WS 通知与 room_seq 历史同步协议不变。房间、在线、已读通知仍为直接模式。仅单网关，队列与数据库隔离，旧消息不补发。不配置 MQ 时保留上述直接路径。详见 [ADR 006](decisions/0006-transactional-outbox-rabbitmq.md) 与 [关键流程](learning/v0.3-outbox-rabbitmq.md)。

## V0.4 多网关与 V0.5 写命令边界

V0.4 使用 Redis Pub/Sub 转发消息可用提示（不是消息存储），Gateway 仍独立校验 SQL 成员，并由浏览器根据房间序号补齐。参见 [ADR 008](decisions/0008-redis-gateway-notices.md)、[ADR 010](decisions/0010-targeted-direct-notices.md)。

V0.5 将发送请求的写命令抽象为 MessageWriter；开启 gRPC 时，由独立的 pulsemessage 进程执行原有 PostgreSQL 消息与 Outbox 原子事务，HTTP 网关仍验证用户身份、管理 WebSocket、查询历史和处理 MQ 通知。仅字面量 loopback 服务凭据认证和 3 秒 deadline；服务不可用返回 503，deadline 504，不自动回退本地写入。相同 client_id 重试交由原 SQL 幂等约束，错误不能推断是否提交。仍共享数据库/schema；拆进程不等于数据独立或生产级微服务。详见 [ADR 011](decisions/0011-message-command-rpc.md) 和 [学习实验](learning/v0.5-message-rpc.md)。

第二阶段网关在 RPC 写调用前获取 Guard Permit，无排队地实施并发容量与熔断；消息进程认证后拥有跨所有客户端的全局信号量。超额、熔断及非业务依赖失败以 503 表明结果无法确认。单探测、generation、调用方取消/业务错误/过载分类保证状态不被旧结果误改变。显式 loopback `/internal/rpc` 暴露过程计数，非 readiness 或跨进程 trace。详见 [ADR 012](decisions/0012-rpc-overload-and-circuit.md)。

第三阶段两个进程各自校验并配置 PostgreSQL 最大打开/空闲连接数；默认 20/5 不变。RPC 并发、连接池、MQ worker 为三个不同的进程级约束，不能将任一个当成集群全局预算。真实进程演练明确区分进程强杀、网关存活、历史查询及 broker 确认，复用原地址和 client_id 验证恢复；参见 [ADR 013](decisions/0013-per-process-db-budget.md) 与 [实验](learning/v0.5-process-recovery-budget.md)。

## V0.6 统一观测边界

两个进程显式启用独立本机 `/metrics` listener，官方 Prometheus 私有 registry 汇总运行时、已注册 REST、WebSocket Hub、数据库 pool、RPC、MQ 与 Redis 指标。消息服务 unary interceptor 覆盖认证与准入拒绝，网关 RPC 由 Guard 快照映射；REST 固定路由模板而非 ID 或原始 URL，WS 生命周期单独统计。共享 Outbox 由每个监控启用的 MQ 网关低频采样缓存，抓取不连接依赖，失败隐藏 backlog 并提供采样成功状态和时间戳。监控可抓取不等于业务依赖可用；没有新增公网端点或 trace。见 [ADR 014](decisions/0014-low-cardinality-metrics.md)。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | /api/health | 健康检查 |
| POST | /api/register | username, password |
| POST | /api/login | username, password |
| POST | /api/logout | 退出并断开当前会话连接 |
| GET | /api/me | 当前用户 |
| GET | /api/sessions | 本账号未过期的登录会话、当前会话标记 |
| DELETE | /api/sessions/{id} | 按账号所有权撤销会话，当前会话被撤销时清除 Cookie |
| GET | /api/users | 联系人及单实例 online 状态快照 |
| GET | /api/rooms | 当前可访问房间摘要：latest_seq, read_seq, unread_count，私聊额外 peer_read_seq |
| POST | /api/rooms | name |
| POST | /api/direct | user_id，重复调用返回同一私聊 |
| GET | /api/rooms/{id}/messages | before_seq（排除，正数）或 after_seq（排除，非负数），limit（1–100）；默认最新页，结果始终按 room_seq 升序 |
| POST | /api/rooms/{id}/messages | client_id, content |
| PUT | /api/rooms/{id}/read | read_seq（当前房间真实消息、正数）；返回持久化的最大水位 |
| GET | /api/ws | 已认证 WebSocket；message、rooms_changed、read_changed 事件 |

## 下阶段实验

房间序号与已读游标已经实现；新增独立 `pulsebench` 生成器。服务器显式开启本机诊断模式时提供 GET /internal/benchmark 聚合指标，正常服务没有此接口。负载测试通过公共频道真实 HTTP/WS 路径对比热点与分散房间，核对 ACK、投递和历史；摘要/已读混合负载待测。参见 [ADR 005](decisions/0005-measure-before-broker.md)。

下一步回答：如何在数据库提交后进程崩溃时不遗漏投递？如何在消费者失败时安全重试？如何在多个网关实例之间找到用户所在节点？分别用 Outbox + RabbitMQ、消费者去重、Redis 路由验证，并沿用基线口径比较，不宣称未实测的并发能力。
