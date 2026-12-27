# 开发日志

日志用于学习和复盘，不是营销简历。每条记录区分真实观察、代码审查风险、待验证方案；提交 SHA 以本地/远程 Git 历史为准。

## 2026-12-27 · V0.1 初版

### 实现与设计

- 初始本地提交 `5093c31`：Go HTTP API、Store 接口、内存/PostgreSQL 实现、WebSocket Hub 和前端。
- 通过 HTTP 命令保证写入结果明确；WebSocket 做实时通知；数据库唯一约束承担幂等裁决；游标分页与前端 ID 去重。

### 实际卡点与处理

| 类型 | 具体观察 | 如何处理 | 可以学到什么 |
| --- | --- | --- | --- |
| 项目隔离 | 旧 ActionHub、GreenLight 含未提交修改 | 在独立 PulseIM 目录初始化 Git | 不把学习项目与既有本地改动混在一起 |
| 开发环境 | 工作环境 Go 模块已缓存 | 离线使用已缓存依赖，运行 gofmt/test/build | 固定依赖版本、保留 go.sum、避免无谓网络依赖 |
| 代码审查 | Upgrade 完成与 Hub.subscribe 之间存在潜在竞态窗口 | 本地提交 `623d6c2`：注册订阅在握手之前，失败 defer 删除；发送前确认 session | 并发正确性不等于无 data race；握手时序也有逻辑竞态 |
| 数据库环境 | 独立 Windows initdb 失败，报 restricted token 与目录权限问题 | 不修改系统 PostgreSQL 或管理员凭据，保留独立 CI 数据库测试 | 分清数据库启动权限与网络连接/认证、SQL 语义 |
| 远程同步 | GitHub 私有仓库创建成功，首次本地 git push 连接被重置；GitHub 连接器授权成功后仍需核验同步 | 保留本地 commits；不执行 force push 或覆盖远端内容 | 认证、网络、Git 对象及远端 ref 是不同层面的问题 |

### 实际验证

| 检查 | 结果 |
| --- | --- |
| Go 1.23.4 编译与前端脚本语法 | 通过 |
| HTTP/WebSocket 多用户真实集成测试 | 通过：注册、私聊隔离、频道、重试与历史游标 |
| 30 goroutine 内存 Store 幂等测试 | 通过：一条消息 |
| Hub 慢消费者隔离 | 通过 |
| go test -race -count=3 ./...（内存路径） | 通过；PostgreSQL 集成测试因没有 TEST_DATABASE_URL 跳过 |
| go vet ./... | 通过 |
| 本地可执行文件启动与静态 HTML/JS/health HTTP 200 | 通过 |
| 用户本机 PostgreSQL 17 | pg_isready 证实 127.0.0.1:5432 正在接受连接；psql 非交互测试返回 no password supplied，尚未用专用账户登录 |
| PostgreSQL 实际 schema 与消息流 | 待独立测试数据库/CI 验证；已新增专用 DB 并发私聊和幂等消息测试 |
| 压测、高可用、跨节点 | 未执行/未实现 |

### 待办和已知风险

- 用独立 PostgreSQL 数据库验证 schema、事务、历史以及新增并发幂等/并发私聊创建测试。
- 测量广播延迟和资源使用，再决定队列容量与优化策略。
- 设计过载/长断线恢复、会话内顺序、新增可靠投递状态。避免直接宣称消息零丢失或严格顺序。
- V0.2 在线状态与已读游标；V0.3 Outbox/RabbitMQ 后续。

### 学习资料

- [V0.1 关键流程与难点](learning/v0.1-walkthrough.md)
- [V0.1 实验](learning/v0.1-labs.md)
- [ADR 001](decisions/0001-http-write-websocket-delivery.md)
- [ADR 002](decisions/0002-modular-monolith-first.md)
