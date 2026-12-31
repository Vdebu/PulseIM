# V0.4 私聊定向路由小规模对照（2026-12-31）

来源：[GitHub Actions #52917701089](https://github.com/Vdebu/PulseIM/actions/runs/52917701089)，job 163830109416；Ubuntu runner、PostgreSQL 16、RabbitMQ 4.1、Redis 7.4。测试均为同一 runner、同一代码、固定合成数据、独立测试命名空间/schema/队列；按广播→定向顺序各一轮。原始日志字段见下文。没有测满载、长时稳定性、跨机器 RTT 或正文渲染延迟；不将单轮数据视为统计显著的性能提升。

## 实验一：Redis 通知层

4 个独立 Bus 连接，Alice/Bob 位于 2 个目标网关（其中一个网关持有双方），另 2 个没有目标用户。每种模式连续发布 200 次同一个合成提示，等待订阅接收计数；额外广播哨兵只用来核对顺序，不计入数字。无真实 SQL 或 WebSocket 处理。计数是测试实测，不是简单理论乘法。

| 实际值 | 广播 | 定向 |
| --- | ---: | ---: |
| 发布提示次数 | 200 | 200 |
| 网关收到的帧数 | 800 | 400 |
| 非目标网关收到的帧数 | 400 | 0 |
| 发布至接收全部完成（ms） | 95.979 | 71.139 |

实际帧数减少 50%；时间仅为一次测试观测，不代表 Redis Lua 通常比 PUBLISH 更快。该测试还覆盖过期成员、迁移后新设备、缺失部分成员、超限、查表错误、部分定向发送后回退以及零订阅者返回错误。

## 实验二：三网关真实消息链路

每种模式使用 3 个独立 HTTP 服务、PostgreSQL 连接池、Hub、Redis 订阅及实际 RabbitMQ（1 relay、1 consumer）；每个网关分别有已鉴权的 Alice、Bob、Eve 浏览器式 WS 连接。Alice 串行发送 30 条私聊，等待双方提示再发送下一条。另追加公开哨兵排空订阅并确保 Eve 未收到私聊通知（哨兵不计入表）。验证 HTTP 201、消息 ID/正文/连续 room_seq 历史、对 Eve 返回 404、ACK 及实际网关接收数。

| 实际值 | 广播 | 定向 |
| --- | ---: | ---: |
| 私聊消息 | 30 | 30 |
| 网关收到的私聊提示帧数 | 90 | 60 |
| 无关网关 C 收到的帧数 | 30 | 0 |
| A/B 目标 socket 接收提示 | 60/60 | 60/60 |
| Bob 持久化历史核对 | 30/30 | 30/30 |
| 串行完成用时（ms） | 3085.604 | 3053.003 |
| HTTP 发起至两侧 WS 提示 P95（ms） | 108.228 | 107.278 |

定向将全网提示扇出降低 33.3%，第三网关的无关消息处理降至 0；目标提示与历史结果保持一致。P95 相差仅约 0.95ms（约 0.88%），串行时间相差约 1.06%。低负载与单 worker、relay 轮询及发布消费链路共同影响时延。发布网关还增加了成员 SQL 查询和 Lua 查找，不能从网关少收 1/3 通知推导“SQL 总负载也少 1/3”或“响应速度提高 1/3”。

## 原始输出（CI job log）

```text
ROUTE_COMPARE gateways=4 messages_per_mode=200 broadcast_receipts=800 targeted_receipts=400 broadcast_ms=95.979 targeted_ms=71.139
ROUTE_FALLBACK_OK stale score, new device, missing, oversized, lookup error, partial publish, zero subscribers
ROUTE_STACK_COMPARE mode=broadcast gateways=3 messages=30 receipts=90 outsider_gateway_receipts=30 participants_hints=60 history=30 elapsed_ms=3085.604 hint_p95_ms=108.228
ROUTE_STACK_COMPARE mode=targeted gateways=3 messages=30 receipts=60 outsider_gateway_receipts=0 participants_hints=60 history=30 elapsed_ms=3053.003 hint_p95_ms=107.278
ROUTE_RECOVERY_OK connected browser recovered omitted message hint
PRESENCE_CRASH elapsed_ms=11968
```

下一步可进一步使用独立进程、多发送者、多房间、不同在线分布、重复轮次、端到端正文时延与 PG 连接池/SQL、Redis CPU、broker 积压指标观察容量。当前小对照验收的是路由正确性与实测扇出，不是生产级集群并发容量。
