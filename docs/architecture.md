# 架构与演进依据（V0.2 第二阶段）

## 消息流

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
- 每个连接拥有 64 条缓冲区；慢客户端满队列时断开，避免阻塞所有用户。客户端重连拉取最近历史，可继续向前分页。
- 消息 ID 用作分页游标；客户端对消息排序和去重。同一房间的并发事务提交顺序与序列 ID 分配顺序不保证严格一致，V0.1 不承诺全局严格有序。
- PostgreSQL 模式的 Session 保存在 sessions 表，仅存 256 位随机令牌的 SHA-256 摘要；有效期固定 24 小时，登录轮换旧 Cookie 与新增会话在同一事务完成。每个 HTTP 鉴权请求查存储；单实例 WebSocket 以 session ID 管理，撤销时主动关闭，过期由定时器触发，心跳时重新校验。多实例撤销通知仍待设计。
- 在线状态指当前单实例 Hub 中有至少一个已完成认证握手且尚未移除的 WebSocket 连接。连接统计在同一互斥锁下维护；待握手连接可缓冲消息但不计在线。联系人查询附带在线快照，前端约每 5 秒刷新；不是精确的用户可达性保证，也不是持久化会话。
- 默认本机绑定；注册和登录限流、TLS 终止、治理、审计、管理权限等公网必需功能后续完善。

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
| GET | /api/rooms | 当前可访问房间 |
| POST | /api/rooms | name |
| POST | /api/direct | user_id，重复调用返回同一私聊 |
| GET | /api/rooms/{id}/messages | before（排除该 ID），limit（1–100） |
| POST | /api/rooms/{id}/messages | client_id, content |
| GET | /api/ws | 已认证 WebSocket；message、rooms_changed 事件 |

## 下阶段实验

先设计已读游标与稳定的房间级序号。单纯把全局 messages.id 当作已读水位存在并发事务后提交较小 ID 的风险（当前历史 ID 分页也有同类边界）；需要解决顺序语义后再定义已读。随后测量网络连接及消息路径性能。

先构造同时连接 N 个 WebSocket 客户端的压测脚本，记录消息广播延迟、内存、Goroutine 以及断线情况；再回答：如何在数据库提交后进程崩溃时不遗漏投递？如何在消费者失败时安全重试？如何在多个网关实例之间找到用户所在节点？分别用 Outbox + RabbitMQ、消费者去重、Redis 路由验证，不宣称未实测的并发能力。
