# ADR 006：Transactional Outbox 与 RabbitMQ 投递

状态：已实现，真实服务验证见开发日志。

## 背景

V0.2 的 HTTP 写入和 WebSocket 推送之间存在故障窗口：数据库 COMMIT 成功后进程退出，消息仍在历史中，但在线用户的即时通知未发出。先发 MQ 再提交也不安全（消费者可能看不到消息，事务可能回滚）；在 SQL 事务内等待 MQ 并不能使两个系统原子提交，反而延长锁持有时间。

## 决策

- PostgreSQL 是消息、权限和顺序的事实来源；在同一个事务插入 messages 与 message_outbox，并用 UNIQUE(message_id) 防重。
- Relay 以 SKIP LOCKED 短事务领取一条可用事件，30 秒租约及随机 fencing token 约束结算。发布发生在事务之外。5 秒确认超时；失败或不明确时保留事件、指数退避（0.5–30 秒）；结算失败等待租约到期。
- RabbitMQ 使用隔离的 durable classic queue、persistent message、mandatory routing、publisher confirms；只传版本和随机 event_id。生产者与消费者独立连接，MQ 断开不会回滚已提交消息。
- 单消费者 prefetch=1，查 SQL 恢复 canonical message 与权限，尝试 Hub 扇出后手动 ACK。临时错误等待后 NACK requeue；无效或不存在事件 NACK 不重入，送到独立死信队列。最近 4096 个成功事件仅在进程内去重。
- 保持 V0.2 的 HTTP 201/200 语义和 room_seq、已读游标、活动会话补齐。房间/已读/在线事件仍走本地 Hub。明确 opt-in：未配置 MQ 继续直接推送；连接失败不偷偷改用直推。

## 边界和取舍

这是单实例异步消息通知，不是 exactly-once、分布式事务或端到端送达协议。Broker confirm 与 consumer ACK 相互独立；ACK 仅表示消费端尝试扇出，并不保证接收者在线、WebSocket 到达或已读。进程重启/缓存淘汰可能再次通知，客户端以 room_seq 补齐。Broker 持久化不能抵御全部故障（单节点/磁盘丢失），classic queue 的死信转发也不是无条件可靠存储。生产中应评估 quorum queues、DLX policy、独立重试队列、监控/报警、事件清理和容量。当前无限瞬态重试可能阻塞后续事件，单 relay 串行 confirm 是吞吐瓶颈，未进行 MQ 容量评估。

不同数据库环境必须使用不同队列或 vhost；同一队列多个网关会竞争而非广播，无法保证全部用户接收，V0.4 再设计跨实例路由。升级停旧服务后运行迁移 2，旧消息不补发；禁止混跑直接和 MQ 模式，切换前应处理 pending 事件与队列积压。当前 outbox 行必须保留，consumer 依赖它恢复消息；不能仅凭 published_at 删除。开发拓扑固定版本，生产需要配置管理与隔离凭据。

参考：[RabbitMQ confirms](https://www.rabbitmq.com/docs/confirms)、[Dead Letter Exchanges](https://www.rabbitmq.com/docs/dlx)、[amqp091-go v1.10.0](https://pkg.go.dev/github.com/rabbitmq/amqp091-go@v1.10.0)。
