# 2026-12-30 · RabbitMQ 有界 Worker 对照

来源：[GitHub Actions #52749303939](https://github.com/Vdebu/PulseIM/actions/runs/52749303939)，代码提交 92edd0edadad12618661aa8d5d4faaecae787e46。[逐轮真实 JSON（包括两个 smoke）](2026-12-30-ci-mq-parallel.json)。本地沙箱无法完成网络实验，所有数字来自远端实际 CI，不是本机或模拟数据。

## 环境及实验设计

Linux 7.0.0-1024-azure x86_64、Go 1.23.4、AMD EPYC 9V74（4 逻辑 CPU、16,366,600 KiB 内存）、PostgreSQL 16-alpine、RabbitMQ 4.1-management，数据库连接池上限 20。每轮 100 WebSocket 连接、16 并发 HTTP 写者、500 消息、50,000 次预期实际接收、新建独立测试库及队列。1/8 房间、1/1（串行）、4/1（只并行 Relay）、4/4（Relay 与 Consumer 同时并行），每组合两轮，第二轮倒序。闭环短时工作负载；账号连接建立不计入写入时间，20s drain；250ms 采样积压不是连续真峰值。上轮 runner CPU 不同，**只用本轮串行作为直接对照**，不跨 runner 宣称精确加速比。

| 场景（实际执行顺序） | Relay/Consumer | HTTP 条/s | HTTP P95 ms | WS P95 ms | WS P99 ms | pending 采样峰值 | 最老 pending ms | DB pool 等待次数增量 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| serial-hot-1 | 1/1 | 89.2 | 748.4 | 1458.9 | 1780.2 | 69 | 1409 | 0 |
| relay4-hot-1 | 4/1 | 164.2 | 317.0 | 437.9 | 610.0 | 23 | 219 | 307 |
| pool4-hot-1 | 4/4 | 139.9 | 440.1 | 510.5 | 905.6 | 33 | 288 | 1401 |
| serial-split-1 | 1/1 | 509.0 | 69.2 | 1985.5 | 2016.8 | 455 | 1877 | 0 |
| relay4-split-1 | 4/1 | 420.7 | 68.4 | 1215.5 | 1232.1 | 217 | 528 | 930 |
| pool4-split-1 | 4/4 | 309.5 | 97.1 | 950.4 | 978.0 | 246 | 854 | 1807 |
| pool4-split-2 | 4/4 | 275.1 | 168.1 | 999.0 | 1023.8 | 246 | 952 | 1754 |
| relay4-split-2 | 4/1 | 372.1 | 95.3 | 1246.9 | 1287.6 | 234 | 529 | 995 |
| serial-split-2 | 1/1 | 560.7 | 60.8 | 2722.9 | 2757.6 | 420 | 2681 | 0 |
| pool4-hot-2 | 4/4 | 218.9 | 219.4 | 326.2 | 406.9 | 25 | 159 | 1702 |
| relay4-hot-2 | 4/1 | 213.1 | 247.4 | 338.8 | 412.8 | 30 | 114 | 346 |
| serial-hot-2 | 1/1 | 138.3 | 363.7 | 694.8 | 1028.8 | 42 | 575 | 0 |

**正确性**：全部 12 轮 exit=0，每轮 500/500 HTTP 持久化、50,000/50,000 实际投递，总计 6,000 条持久化、600,000 次核对投递。无漏送、重复、异常、断线、淘汰、历史不一致或指标错误，关闭后连接数 0。每轮 claim、publish confirm、settle、handler success、ACK sent 均为 500；pending 最终 0，失败、重入、死信均为 0。两个 smoke 各 24/24、144/144。

## 分段平均耗时（ms）

| 场景 | 成功 SQL Claim | Publish confirm | SQL Settlement | Consumer handler |
| --- | ---: | ---: | ---: | ---: |
| serial-hot-1 | 4.9 | 1.8 | 5.5 | 2.6 |
| relay4-hot-1 | 4.6 | 2.0 | 2.9 | 3.5 |
| pool4-hot-1 | 7.0 | 2.1 | 6.4 | 6.7 |
| serial-split-1 | 2.5 | 1.3 | 2.1 | 2.5 |
| relay4-split-1 | 6.0 | 1.7 | 4.3 | 3.6 |
| pool4-split-1 | 9.5 | 2.1 | 7.0 | 10.7 |
| pool4-split-2 | 9.9 | 2.1 | 9.3 | 9.7 |
| relay4-split-2 | 6.2 | 1.7 | 4.7 | 3.8 |
| serial-split-2 | 4.4 | 1.2 | 1.5 | 2.3 |
| pool4-hot-2 | 4.5 | 1.9 | 3.9 | 6.2 |
| relay4-hot-2 | 2.8 | 1.5 | 2.2 | 2.9 |
| serial-hot-2 | 2.6 | 1.7 | 3.4 | 2.6 |

各列基于对应累计纳秒 / 有效计数；SQL 查询包含连接池等待、网络、SQL 与调度，不能当作服务器纯执行时间。并行期间耗时相互重叠，不能将各列相加得到用户端延迟。DB pool wait_count 为数据库连接池等待次数增量，不是等待行锁次数。

## 实际工程结论

1. **瓶颈迁移而非消失。** 八房间 1/1 的 WS P95 为 1985.5 / 2722.9ms；4/1 为 1215.5 / 1246.9ms；4/4 为 950.4 / 999.0ms。与同轮串行相比 4/4 降低约 52.1% / 63.3%，pending 峰值由 455/420 降到 246/246。4/1 也大幅降低积压（217/234），但随后 WS P95 仍比 4/4 高。单热点 4/4 也降低 WS P95（1458.9/694.8 → 510.5/326.2ms），但 4/1 第一轮比 4/4 更快；无法声称更多 worker 在所有场景都更好。
2. **真实卡点：连接池争用。** 八房间串行 HTTP 接收速度 509.0/560.7 条/s，4/1 420.7/372.1，4/4 309.5/275.1。并行组的采样 DB in_use 达上限 20（串行仅 17–18），串行等待次数为 0；4/1 930/995 次，4/4 1807/1754 次（累计等待约 2.67/2.65 秒）。4/4 的 SQL 领取、结算与 handler 平均耗时均上升；publish confirm 均值约 2ms，不能将整体延迟简单归因 RabbitMQ 网络。观察已证实共享连接池达到上限并排队，但具体 SQL、CPU、I/O 及持锁关系仍需进一步独立实验，不盲目增大连接池。
3. **具体取舍**：本轮保留 4/4 作为聊天实时投递的初始默认，因八房间两轮均显著减少 WS 尾延迟；如果写入优先，可设置 4/1 进行本地比较。不将其称为全局最优；后续可测试 2/2、4/2、适度独立配额/批量领取，并比较 DB wait 和延迟；不要无界增加并发。下一功能阶段先完成 Redis 跨网关路由，随后在同口径下观察跨节点链路和连接池争用。
4. **性能测试边界**：两个样本不是统计显著性结论，未采用持续开放到达率、生产真实网络、慢客户端混合或长时压力；不宣称生产容量、跨实例、实时 SLA 或 exactly-once。当前 WS 尾延迟在 8 房间仍接近 1 秒，不能称为已经解决所有性能问题。

## 真实故障与回归

- BROKER_DOWN pending=6 oldest_ms=78 publish_failures=4 HTTP_committed=6
- BROKER_RECOVERED outage_ms=240 recovery_ms=3025 recovered=6 pending=0 confirmed=8 ack_sent=8

实际停止并启动 RabbitMQ CI 容器（4/4），6 条 HTTP 提交及历史可用，恢复后六条实际 WS ID 齐全，随后哨兵正常投递且历史序号连续。outage_ms 为确认已停至 start 请求之间的时间，recovery_ms 为 start 请求到哨兵和核验结束，不代表 broker 的完整不可用期或 SLA。TestRabbitMQBrokerRestart 8.90s。

Go 测试：42 个普通顶层用例 + 1 个单独停机用例，12 个子用例，全数 PASS，无 SKIP；新增 TestOutboxConcurrentClaims (0.87s)、WorkerLimits、EventTrackerFailureAndCancellation、ParallelConsumersDeduplicateInflight（1.39s，成功及 owner retry 子用例）。直接/MQ 浏览器端到端各 2/2（14.8s/15.1s），包括人为丢失、逆序、重复通知和多页补齐。Go vet、race、module verify、Go build、Vue 3 + TS 格式/类型/构建及 smoke 均通过。
