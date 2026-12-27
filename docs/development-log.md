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
| 远程同步 | GitHub 私有仓库创建成功，沙箱内原生 git push 连接被重置；GitHub 连接器授权成功 | 保留本地 main 的完整 commits，通过 GitHub Git Data API 同步到远端 master，核对 Git tree SHA；不执行 force push 或覆盖未核验远端内容 | 认证、网络、Git 对象及远端 ref 是不同层面的问题 |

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
| PostgreSQL 实际 schema、消息流与并发唯一性 | 通过（GitHub Actions 中 PostgreSQL 16 独立容器；TEST_DATABASE_URL 已配置）；本机 PostgreSQL 17 登录尚未验证 |
| 压测、高可用、跨节点 | 未执行/未实现 |

#### CI 实测证据与 Git 同步边界

- [GitHub Actions CI #52088613870](https://github.com/Vdebu/PulseIM/actions/runs/52088613870)：任务成功，PostgreSQL 16-alpine 服务健康，执行 go vet、go test -race、go build 全通过。日志明确存在 TEST_DATABASE_URL；测试进程确实使用独立数据库配置，含 HTTP/WebSocket 流程、并发私聊唯一性及 12 请求并发消息幂等。首次 CI 测试未启用 verbose，因此没有逐条打印测试方法名，后续启用 -v -count=1 与 PULSE_REQUIRE_POSTGRES_TESTS=1，缺少 DSN 时直接失败而非跳过。
- [GitHub Actions CI #52088989844（严格验证）](https://github.com/Vdebu/PulseIM/actions/runs/52088989844)，远端 `0203c39605d8935f7a15485f13c4b9bb82be9c5c`：任务成功。日志逐条确认 TestHTTPAndWebSocket、TestPostgresIntegration、TestPostgresConcurrentMessageAndDirectRoom、TestConcurrentIdempotence、TestSlowSubscriberDoesNotBlock 全部 PASS，没有 SKIP；go vet 与 go build 也通过。真实 Docker 独立 PostgreSQL 验证已完成，不等于本机 PG17 登录、生产部署或高并发性能已验证。
- GitHub 快照提交 `182175c9d9b3a43be8670017b1ec96b8639becf3` 与本地提交 `06434f1a8636caffb5cfcb199190151fa3cc5982` 的 tree SHA 均为 `2bd6d82e9e45e59933092e422596626218e0ad92`，说明文件树完全一致，但 commit SHA/父提交不同。远程 master 用于连接器同步及 CI，本地 main 原始提交历史仍完整保留。
- 本机连接结果：pg_isready 正常，仅 psql 需要认证信息。不要为了测试重置旧数据库密码；GitHub Actions 的隔离测试已可复用。

后续一旦本机原生 Git 传输恢复，先核实远端 main 是否存在以及提交关系，再将本地 main 正常 push 至同名分支；不将不同历史的远端 master 强行合并到本地 main，也不强推覆盖。默认分支变更应在确认 main 完整后另行处理。

### 待办和已知风险

- CI 已验证独立 PostgreSQL 16 的 schema、事务、历史及并发测试；若需要在本机使用持久化模式，再配置专用 PostgreSQL 17 数据库与账号。
- 测量广播延迟和资源使用，再决定队列容量与优化策略。
- 设计过载/长断线恢复、会话内顺序、新增可靠投递状态。避免直接宣称消息零丢失或严格顺序。
- V0.2 在线状态与已读游标；V0.3 Outbox/RabbitMQ 后续。

### 学习资料

- [V0.1 关键流程与难点](learning/v0.1-walkthrough.md)
- [V0.1 实验](learning/v0.1-labs.md)
- [ADR 001](decisions/0001-http-write-websocket-delivery.md)
- [ADR 002](decisions/0002-modular-monolith-first.md)
