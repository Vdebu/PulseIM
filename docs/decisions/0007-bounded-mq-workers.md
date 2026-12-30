# ADR 007：有界 MQ Worker 与在途协调

日期：2026-12-30

## 背景

此前 CI 的直接/MQ 对照在 8 房间 100 连接、16 写者、500 消息下，串行 MQ 的 WebSocket P95 达 1196–1385 ms，采样 pending 峰值 432/440；直接投递 P95 为 55–58 ms。持久化与投递全部正确，但待发送队列明显积压。这是实测观察，不等于已独立证明具体瓶颈。

## 决策

- Relay 和 Consumer 独立调节，每组 1–8，初始默认 4/4。每个 Worker 拥有独立 AMQP 会话，保持单在途 publish confirm 或 prefetch=1。不共享 publisher confirm 序号或 consumer delivery tag。
- PostgreSQL 继续以 SKIP LOCKED、租约和随机 fencing token 领取和结算；网络等待发生在事务之外。
- 同一网关的 Consumer 共享有界已完成 ID 缓存（4096）和在途 reservation。等待者仅在 owner 成功后 ACK；owner 失败则释放 reservation，等待者可接手。锁不跨 IO 或等待。取消可中断等待。
- 不要求 RabbitMQ 的到达顺序与房间提交顺序一致；room_seq 与数据库历史仍是权威顺序。告警/诊断仅显式 loopback 启用。
- 先保持独立连接与单条确认的简单语义，不做 batch claim/publish 或多个在途 confirm 的关联表。性能实验比较 1/1、4/1、4/4 在 1/8 房间的两次相反顺序运行。

## 后果与边界

多连接和并发 SQL 增加资源占用、连接池竞争和乱序机会；不是按核心数无界扩容。4/4 是本次初始参数而非生产容量承诺。可分别降至 1 复现串行语义。缓存逐出、进程重启或多进程意味着可能再次处理；浏览器以历史、ID 和序号收敛。ACK 不是用户已收到或已读。当前仍是单网关，不应让多个网关共同竞争同一通知队列来宣称跨节点广播。

验收：真实数据库并发领取、真实 RabbitMQ 重复在途及 owner 临时失败、真实容器停机恢复、浏览器丢失/乱序/重复故障注入、严格网络校验与对照数据。结果以开发日志为准。
