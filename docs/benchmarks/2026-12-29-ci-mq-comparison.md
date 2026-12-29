# 2026-12-29 · CI RabbitMQ 与直接投递网络对照

来源：[GitHub Actions #52560557861](https://github.com/Vdebu/PulseIM/actions/runs/52560557861)，代码提交 0fbae8fa9431459ebface8f51b17415aa76b5650。本地未完成网络实验；下表为真实 CI 日志抽取，[原始 JSON（含两个 smoke）](2026-12-29-ci-mq-comparison.json)。首次故障测试因 fixture 的 client_id 太短，HTTP 400 提前终止；修正后重跑，未更改业务逻辑。

## 环境与口径

Ubuntu runner，Linux 7.0.0-1024-azure x86_64，Intel Xeon Platinum 8573C，4 个逻辑 CPU，16,365,588 KiB MemTotal，Go 1.23.4，PostgreSQL 16-alpine，RabbitMQ 4.1-management。每轮 100 真实 WebSocket 连接、16 并发 HTTP 写者、500 条公开频道消息、预期 50,000 次投递；1/8 房间、各模式各两轮交叉执行。每轮新建独立 _test 库，MQ 每轮独立新队列。闭环、短时、同一 runner、连接和账号建立不计入写入时间；20 秒 drain，观察 grace 100ms，MQ SQL/ACK 结算最多另等 5s。

| 场景（执行顺序） | HTTP 接收条/s | HTTP P95 ms | WS P95 ms | WS P99 ms | WS 投递次/s | 采样 pending 峰值 | 最老 pending 峰值 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| direct-hot-1 | 378.6 | 86.0 | 86.3 | 103.4 | 34,921.1 | — | — |
| mq-hot-1 | 281.9 | 162.1 | 387.0 | 459.4 | 23,645.9 | 75 | 299 |
| mq-split-1 | 653.2 | 52.3 | 1,196.4 | 1,237.0 | 23,845.3 | 432 | 1,078 |
| direct-split-1 | 587.8 | 55.8 | 57.7 | 76.7 | 52,580.9 | — | — |
| direct-split-2 | 603.6 | 54.8 | 55.0 | 73.8 | 53,262.8 | — | — |
| mq-split-2 | 605.6 | 48.3 | 1,384.5 | 1,408.6 | 21,669.0 | 440 | 1,310 |
| mq-hot-2 | 274.2 | 163.4 | 502.9 | 567.8 | 22,676.5 | 103 | 387 |
| direct-hot-2 | 431.8 | 65.0 | 65.4 | 91.0 | 39,398.4 | — | — |

**正确性**：8/8 场景 exit=0，每轮 500/500 HTTP 成功/持久化、50,000/50,000 投递；总计 4,000 条持久化、400,000 次实际验证投递；漏送、重复、异常、历史不一致、淘汰、断连、指标错误均 0；关闭客户端后连接数 0。四个 MQ 场景均为 500/500 发布确认、SQL mark、handler success、ACK sent，pending 最终 0，确认失败/重入/死信请求均 0。两种小规模 smoke 各 24/24、144/144。

## 故障实验真实日志

- BROKER_DOWN pending=6 oldest_ms=80 publish_failures=1 HTTP_committed=6
- BROKER_RECOVERED outage_ms=236 recovery_ms=2961 recovered=6 pending=0 confirmed=8 ack_sent=8

TestRabbitMQBrokerRestart PASS (6.22s)。真实 Docker stop 并确认容器未运行；停机期间六条实际 HTTP 201、历史可读、没有收到 WS 通知；重新启动后收齐六个唯一消息 ID，随后哨兵正常送达且历史 8 条 room_seq 连续。outage_ms 是 stop 返回并检查容器已停至发出 start 请求的区间（236ms），不是整个不可用时长；recovery_ms 从请求 start 到哨兵及状态核验结束（2961ms），不是一条消息的网络延迟或通用 SLA。

## 解读

1. **可靠投递与性能是两件事。** 本轮 1 房间 MQ 写入 274–282 条/s，直接 379–432 条/s；增加 outbox 同事务写入和异步读写，未实现加速。8 房间 MQ 写入 606–653 条/s，直接 588–604 条/s；虽然 HTTP 接收略快，但 WS P95 为 1.20–1.38s（直接约 55–58ms），表明 HTTP 应答与真正送达解耦。两轮样本不足以证明稳定的 HTTP 提升概率或统计显著性。
2. **实际积压是下一阶段的技术依据。** 8 房间时采样 pending 432/440（总消息 500），最老待发布 1078/1310ms，而 1 房间仅 75/103。更快的写入生产了比串行 relay/consumer 更快的到达率。这里只证明积压和延迟同时发生，不证明全部延迟由 RabbitMQ 本身导致。当前 broker confirm 每次约 0.956–1.310ms（四轮累计发布耗时/500），handler 每次约 2.064–2.430ms（含 SQL + Hub fanout）。单 relay、单 consumer、额外 SQL claim/mark、查询及网络调度均可能限制吞吐；尚未分别收集队列 ready/unacked 曲线、CPU/IO 剖析或分离各 SQL 成本。
3. **锁与连接池不要误判。** PG 1 房间房间锁获取查询均值：直接 31.1–35.5ms、MQ 48.6–50.3ms；8 房间直接 4.5–4.6ms，MQ 6.1–6.2ms。它包含查询、网络、锁等待及调度，不是纯锁等待；本次无 DB pool waits 不等于没有锁或其他瓶颈。
4. **下一步以实测为目标优化。** 对照增加 claim/settlement 分阶段耗时、broker backlog；先尝试有界 relay 并行（每 worker 独立 channel/confirm 和 lease），再评估受控 consumer 并行/路由，不破坏权限、重试、幂等、room_seq 和 WebSocket 补齐。一次只改变一个因素；用相同测试再跑、保留慢轮和失败轮。当前结果不是生产容量，无持续开放到达、高并发慢用户、真实网络或磁盘故障证明，不能宣传 MQ 为高性能保证。
