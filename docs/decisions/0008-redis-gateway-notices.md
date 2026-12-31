# ADR 008：Redis Pub/Sub 跨网关可用通知

日期：2026-12-31

## 背景

单网关的 RabbitMQ 消费者只操作本地 Hub；如果多个进程竞争同一队列，消息被其中一个进程消费，其他进程的 WebSocket 客户端不会自动收到。直接将每个网关绑定一个 durable 队列会扩大持久化开销、需要维护网关队列生命周期。本阶段先建立正确的广播模型，再优化定向路由。

## 决策

- 保持消息、序号、成员、已读、会话和 Outbox 的 PostgreSQL 权威状态；RabbitMQ 仍承担可重试异步消费，而 Redis Pub/Sub 广播版本化、严格校验的标识符通知。共享队列中的任意消费者查询 event_id 存在后 PUBLISH；Redis 失败或没有任何订阅者时返回 error，现有消费者 NACK requeue。
- 采用已缓存且兼容 Go 1.23.4 的 go-redis/v9 v9.7.3（锁定依赖与 checksum），每网关一个 Redis client，8 个有界连接和显式订阅确认、取消、idle ping、重连。每个网关独立根据 event_id 查询 room_id/sender_id 并应用 DB 成员约束；不传正文、token 或权限快照。
- 集群 WebSocket 改为 `message_available`（room_id）提示，Vue 3/TS 调用已有鉴权历史接口；单节点兼容之前的 `message` 消息事件。选择提示协议而不是在跨节点时推送完整消息，避免因丢失远程撤销通知而从旧连接暴露正文。
- 已读/房间变动及会话撤销在 SQL 提交后发布 best-effort 控制通知。撤销先关闭本地连接，其他网关收到通知后查询会话是否已被 SQL 删除或过期。订阅确认及恢复关闭旧连接，重新鉴权补齐；25s WebSocket ping 仍复核当前 token。SQL 删除后 HTTP 立即拒绝旧会话，Pub/Sub 丢失时 WS 不保证即时关闭，通知元数据仍可能短期可见；旧 socket 不接收正文。
- namespace 必须显式配置且各同一集群网关一致。Pub/Sub channel 与 Redis logical DB 无关；不能仅切换 DB 编号隔离。集群模式要求 Outbox，禁止与旧单网关模式混跑同一 DB；不适用旧的直接 WS 正文基准工具。

## 后果

Pub/Sub 不持久化，也无每网关最终 ACK；PUBLISH 返回接收订阅者数，不等价于网关 handler 成功。单网关掉线时其他网关仍可接收，掉线网关必须通过历史恢复；全部掉线时重试只能避免无订阅者的可预见失败，不能覆盖 Redis 返回成功后发生的全部丢失。重复/乱序可由历史合并收敛。当前每个网关都会查询 SQL，成本随网关数增长；分布式 presence、按用户/网关定向路由、跨节点性能测试与生产级安全仍需后续实现。以真实 CI 证据记录结果。

参考：[Redis Pub/Sub 官方文档](https://redis.io/docs/latest/develop/pubsub/)。
