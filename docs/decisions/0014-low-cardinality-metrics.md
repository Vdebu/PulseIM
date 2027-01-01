# ADR 014：独立本机 Prometheus 指标与缓存积压采样

状态：已实现；真实进程抓取与全量回归通过 [CI #53097509930](https://github.com/Vdebu/PulseIM/actions/runs/53097509930)。

## 背景

现有 JSON 诊断适合单次排障，但 RPC 熔断、数据库 pool wait、MQ 和 Redis 计数难以跨时段对比，且 `/internal/mq` 直接查询 Outbox。若每一次监控抓取都运行同一 SQL，故障期监控可能与业务竞争连接池。需要统一时间序列及低基数聚合，才能进入后续性能实验。

## 决策

- 使用官方 `github.com/prometheus/client_golang v1.22.0`，每个进程私有 registry、独立可选 `/metrics` listener；未启用时不注册业务监控，不启动采样。`PULSE_METRICS_ADDR` 为空默认禁用，只准字面量 IPv4/IPv6 loopback，允许端口 0，不将指标挂载在用户业务 HTTP 端口。无 TLS 或监控鉴权，不可公网暴露。
- REST 中间件仅安装在固定注册路由，label 仅为完整声明模板和状态码。Histogram 不按状态码再拆，限制基数；未匹配路由、外层 Origin 拒绝、panic 以及 WebSocket 升级/持续时间不纳入此统计。WS 活跃/待激活连接、每网关在线用户、淘汰从 Hub 快照取得；在线用户不是全局去重。
- RPC 网关侧沿用 Guard 快照，消息进程用外层 unary interceptor 记录完整认证/准入/业务结果，状态码为有界枚举。消息 server 的 `in_flight` 包含认证和准入短处理，并不等于已占 SQL slot。RPC 完成与 HTTP 返回代表不同边界。
- DBStats、MQ、Redis 与熔断从进程快照直接生成指标；累计纳秒转换为秒。Outbox 每个启用 MQ 的网关固定间隔5秒采样（单次1秒 timeout），抓取只读缓存。样本失败时保留最后成功时间、失败计数并省略 backlog gauge，不伪造 backlog=0；初始未采样同样不暴露 backlog。共享库的 backlog 不跨实例求和，读者还需判断时间戳新鲜度。
- 不添加 trace ID、消息 ID、User ID、房间 ID、payload、token、DSN、queue/channel 名等高基数或敏感 label。不更改 SQL schema、HTTP/WS API、消息提交事务或通知协议。旧 JSON 诊断仍保留。

## 权衡与后续

在业务 listener 上直接挂指标部署方便，但用户访问与监控边界混淆。独立本机 listener 更适合现阶段学习环境；安全跨主机抓取、基于 TLS/鉴权的真实部署需另行设计。每网关采样的共享 backlog 会有重复查询，启用者应按实际规模控制；后续可将共享指标交由独立 exporter 或选举单一采样者。采样错误不阻塞 `/metrics` 成功返回，因为 runtime、RPC 和 SQL pool 等进程指标仍可用于定位；`up=1` 与依赖健康并非同一概念。

先验证真实进程抓取、标签、错误语义及原有功能回归，再增加 Prometheus/Grafana 运行环境、仪表板、告警和 trace。直方图估算 P95 不能等同于原始单请求精确分位数；仅指标层落地不代表容量或生产 SLA 已验证。
