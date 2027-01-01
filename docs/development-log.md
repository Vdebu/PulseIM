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

## 2026-12-28 — V0.1 本机 PostgreSQL 验收

- 使用本机 PostgreSQL 17.4（127.0.0.1:5432），创建独立开发库 `pulseim` 与测试库 `pulseim_test`。各自拥有独立 LOGIN 角色（`pulseim_dev`、`pulseim_test`），验证无 SUPERUSER、CREATEDB、CREATEROLE，撤销这两个新库的 PUBLIC 默认访问权限；未修改旧库或管理员密码。
- 随机生成的 DSN 保存在 Git 忽略的 `.env.local`，不在日志中打印。新增 Windows PowerShell 启动/测试脚本 `scripts/local.ps1`。脚本按模式加载单个 DSN，测试模式强制 PostgreSQL 集成测试；不能用它替代生产机密管理或租户隔离。
- 实际卡点：默认 Go 构建缓存（用户 AppData）被工作区权限限制，首次运行测试报 Access is denied。仅当前进程设置 `$env:GOCACHE = Join-Path $env:TEMP 'pulseim-go-cache'` 后恢复，不修改系统权限。
- 本机 PG17 严格测试：`go test -v -count=1 ./...`，设置 `PULSE_REQUIRE_POSTGRES_TESTS=1` 和专用测试 DSN。五项测试均 PASS，无 SKIP；`go vet ./...`、`go build -o bin/pulseim.exe ./cmd/pulseim` 同样通过；随后通过新增脚本再次执行五项测试通过。
- 实际进程恢复实验：使用测试库启动编译后的进程、注册两个新测试用户、创建私聊并发送消息（该次消息 ID 18），接收方查询历史确认成功。停止进程并重新启动，旧 Cookie 返回 HTTP 401，重新登录后取回相同 ID 和内容的消息。证明消息落库独立于进程，但会话仍是内存状态。该测试使用临时端口，结束后关闭测试进程，不写入开发库聊天数据。
- 用开发库启动真实进程，schema 初始化成功，`/api/health` 返回 ok；结束后关闭进程。现在本机开发库可通过 pgAdmin 查看表结构。自动化测试使用独立测试库，保留合成测试记录。
- V0.1 本机验收完成。还未实际测量长连接容量和端到端延迟，也没有验证跨实例、已读持久化或消息队列可靠性。后续从 V0.2 的在线状态入手。

## 2026-12-28 — V0.2 第一阶段：在线状态 + Vue 3/TypeScript

- 在 Hub 内按 uid 维护活跃连接计数，同一 mutex 保护订阅、激活、移除与计数。握手前订阅不代表在线；握手后检查有效会话再激活。重复移除不会重复减计数。联系人 API 提供 online 快照，前端约 5s 轮询，失败显示未知。仍为单实例模型。
- 用户明确要求 Vue 3 + TypeScript。将旧原生 JS 页面迁移到 `frontend/`（Vue 3、Vite、strict TS、Composition API，锁定依赖），API/类型、状态与视图分离。保留原业务功能与界面；Go 负责嵌入构建结果。Dockerfile 和 CI 增加 Node 构建阶段，未构建前端时 API 仍可测试，页面明确返回 503 和构建提示。
- 本阶段真实卡点：第一次浏览器 E2E 没有收到第二条预期私聊消息；在独立测试库查询发现第一条合成消息落入 general 公共频道。根因是点击联系人后的异步请求尚未切换 active room，旧输入框仍可提交。增加切换期间的输入/发送/导航保护与 composable 业务守卫，使用 Playwright route gate 明确暂停私聊 API 来回归验证。
- 第二次 E2E 为测试脚本本身故障：放开 gate 后立刻 unroute 与 route.continue 竞争，报 Route is already handled；改为一次性拦截而不是主动提前解除。第三次 E2E 通过。
- 本地具体测试结果：PG17 严格测试全部九项，`go test -race -v -count=3 ./...` 连续三轮 PASS（含 64 goroutine 活跃连接计数测试、内存/真实 PG 多会话生命周期）；无跳过。注意此为并发正确性试验而非网络容量压测。
- `npm run build`（vue-tsc strict + Vite）通过；Go vet/build 通过；用真实编译后的应用访问首页返回 200 并确认嵌入 Vue 构建资源。Chrome headless + Playwright E2E 通过（一个场景，浏览器测试约 11.6s），覆盖注册/两个独立账号私聊、实时消息、刷新恢复、多窗口在线与退出。查询测试库确认最终两条消息在同一 direct room（该次 ID 141）。测试进程使用临时端口，结束后停止。
- 学习记录：[V0.2 在线状态与 Vue 前端](learning/v0.2-presence.md)。下一步：持久化 Session、已读游标、设计可重复网络负载实验；然后进入 RabbitMQ + Outbox。未完成跨节点、持久化已读、网络故障注入、容量验证；Vite 开发代理及 Docker 镜像需继续环境验收。
- 最终提交前：引入固定版本 Prettier 及 CI 格式检查，格式检查、重新构建和 Chrome E2E 再次通过（1 场景，11.9s）；最终 Go 严格测试九项再次全部通过、go vet 通过。
- 远端验证：[GitHub Actions CI #52139881755](https://github.com/Vdebu/PulseIM/actions/runs/52139881755) 完整 success；Ubuntu + PostgreSQL 16，npm ci、Prettier、vue-tsc/Vite build、Go vet、race 集成测试、Go build、Chromium 安装和 Browser E2E 及清理全部成功。测试源对应远端 49781b3d2d0c84e8599186b7b346875c91012090、本地 1a57c3765f922c478b0059b9b80474348e7ade48，公共 Git tree 3e51efe0d7ef4b41884bd6521303806145e38510。
- 阶段同步：V0.1 本地 2471347 对应远端 6c0015b，V0.2 本地 1a57c37 对应远端 49781b3。原生 Git 连接仍遇到 Schannel SEC_E_NO_CREDENTIALS；按既有流程更新 master 快照、核对本地与远端 tree SHA，未 force push，未覆盖其他历史。凭据、node_modules、构建产物、浏览器测试报告均未提交。

## 2026-12-28 — V0.2 第二阶段：持久化登录及设备管理

- 新增 sessions 表和两个索引；独立随机 Cookie token 的 SHA-256 摘要、用户 ID、UA、固定 24h 到期时间存储在 PostgreSQL。内存实现提供相同接口但不能跨进程持久化。保留 bcrypt 密码散列；登录/轮换旧会话事务化；退出、按账号撤销会话、过期拒绝和清理。新增 `GET /api/sessions`、`DELETE /api/sessions/{id}`。
- Hub 改用公开会话 ID 关联连接，撤销后关闭所有同会话订阅并维护在线计数；独立 closed 信号防止缓冲队列继续被消费，过期 timer 可在无消息时关闭连接。心跳继续检查存储，HTTP 鉴权查数据库并区分 401 与 503。这里的关闭队列风险属于源码审查判断，尚无真实线上泄露。跨实例立即撤销未实现，已开始的请求或帧可能完成。
- Vue 3 + TypeScript 的 `SessionManager.vue`、`useSessions.ts` 提供当前/其他会话、登录及过期时间、刷新、二次确认撤销。会话不等同于物理设备。没有收集 IP 或设备指纹。
- 实际测试卡点：第一轮新增内存 HTTP 测试使用长度为 2 的用户名 sa，触发正常的 400 校验（测试 fixture 错误，而非服务漏洞）；改用合法名字后通过。真实进程重启 smoke 首次 PowerShell 使用 Invoke-RestMethod 管道直接过滤 JSON 数组，未正确取得 current 项；改为读取响应 Content 并 ConvertFrom-Json 后测试通过。
- 本机严格 `go test -race -v -count=3 ./...` 16 项测试连续三轮全部 PASS、无 SKIP，包含真实 PG 的会话撤销、跨账号越权 404、摘要查找、旧令牌重放 401、故意制造 UNIQUE 冲突验证事务回滚、过期边界及清理、重建 Store/Server 恢复和空闲 WebSocket 到期关闭。注入存储故障测试明确返回 503。go vet 与 go build 通过。
- 实际应用进程 + 本机 PG17：在测试库注册账号，保存 Cookie，停止进程并重新启动，不重新登录，`GET /api/me` 200 且登录列表返回同一会话（该次 ID 78）；随后 logout，`GET /api/me` 401 符合预期。开发库真实启动并完成 additive schema 升级，未写入合成账号；测试进程已停止。
- Vue Prettier、strict vue-tsc、Vite 构建通过；真实 Chrome Playwright E2E 扩展至登录设备列表、撤销另一个浏览器会话，被撤销浏览器回到登录页；剩余窗口继续在线，最后退出后离线。该次 1 场景 PASS（浏览器测试 11.6s），仍覆盖两用户实时聊天与刷新恢复。
- 学习留档：[V0.2 持久化登录与设备管理](learning/v0.2-sessions.md)、[ADR 003](decisions/0003-persist-opaque-sessions.md)。下一步先定义房间内稳定提交顺序，再设计持久化已读水位和多端同步；随后压力测试及 RabbitMQ/Outbox。未验证跨实例立即撤销、公网生产安全、真实网络容量；本版本为本机学习环境。
- 本机开发库使用 pulseim_dev 账户只读查询 information_schema.columns，实际确认 sessions 六列 id、user_id、token_hash、user_agent、created_at、expires_at，未查看或打印摘要、Cookie 或密码。
- 远端验证：[GitHub Actions CI #52230908344](https://github.com/Vdebu/PulseIM/actions/runs/52230908344) 完整 success；Ubuntu + PostgreSQL 16 的 npm ci、Prettier、vue-tsc/Vite、Go vet、race 测试、Go build、Chromium 安装、Browser E2E 及清理全部成功。对应本地 723d7244b1ef316a37f98f13b5e18d5b47176619、远端 9bee60a76dbfc084a8cfbb879acc488f66b0aef9、共同 Git tree 65e7f4343b0ea321c46705f6e7c31f20e98ed8ab。本次原生 Git ls-remote 仍报 Schannel SEC_E_NO_CREDENTIALS；按既定 master 快照分支同步，树 SHA 一致，未强制推送。

## 2026-12-29 — V0.2 第三阶段：房间级消息顺序、补齐、已读回执

- 关键风险（源码分析，而非生产丢消息事故）：PostgreSQL BIGSERIAL 的分配顺序不等于提交顺序；以全局 id 作为前向同步或已读游标可能永久跳过晚提交的较小 ID。新增 rooms.last_seq、messages.room_seq，同一房间 FOR UPDATE 锁贯穿幂等检查、插入、更新计数与提交；回滚或重复请求不消耗 room_seq。不同房间可并发写入，不承诺跨房间和 WebSocket 发布顺序。
- 新增首个事务化版本迁移及 schema_migrations，advisory lock 串行化启动迁移。在隔离 schema 中测试旧消息跨房间的 id 回填、房间计数和重复执行。不重建旧表，不推断历史提交顺序；新旧服务不得混合写入。
- 新增 room_reads 和条件 UPSERT、双向历史分页、GET rooms 摘要与 PUT read。自己发送的消息不算未读；读水位必须引用实际已提交消息。私聊双方收到 read_changed 通知并查询对端水位，公开频道阅读状态仅同步给本人多个设备。前向分页旧参数 before 明确拒绝，避免旧全局 id 被误读。
- Vue 3 + TypeScript：活动会话使用房间独立同步任务和连续 room_seq；WS 是刷新提示，初始化最新页后按 after_seq 追赶，摘要每约 5 秒轮询兜底。视图可见且接近底部时才推进已读；打开会话最新页代表覆盖更早历史的读水位。页面显示真实未读数、私聊已读回执，切换会话时拒绝旧异步响应。
- 实际卡点：首轮新增内存 ReadState HTTP 测试因测试 fixture 采用了 2 字符用户名而触发 400（注册规则至少 3 字符）；修正为 3 字符前缀。该轮其余 PostgreSQL 新增测试全部通过。本机再次原生 git ls-remote 报 Schannel SEC_E_NO_CREDENTIALS，继续使用已授权 GitHub 连接器并核验 master 快照原有头及 tree，不进行 force push。
- 本机 PostgreSQL 17.4 严格 `go test -race -v -count=2 ./...` 共 22 项，每项连续两轮 PASS，无 SKIP（总 45.967s）；真实 PG 并发测试 111 条不同消息各重试一次、111 个并发已读请求；房间锁测试观察真实 pg_stat_activity Lock 等待，确认其他房间写入不受阻、未提交不可见、回滚序号不留空洞及提交后下一序号正确。HTTP/WS 测试验证双向游标、权限、防未来游标、公开读事件隔离和重建 PostgreSQL Store 后读水位仍存在。这是正确性回归，不是网络容量/吞吐量压测。
- Go vet、gofmt、Go build、Prettier、严格 vue-tsc、Vite build 通过；Chrome headless Playwright 2 场景均通过（12.1s / 6.2s，总 19.9s）：原双账号实时聊天、私聊未读数和已读回执、刷新与设备撤销；新故障注入丢弃 65 条 WebSocket 消息通知并阻塞前向分页直到 65 条全部写入，活动会话最终显示 66 条完整历史，Bob 第二设备未读清零，刷新后保持。测试使用临时端口和独立测试库，测试进程已停止。背景标签可见性保护属于实现与代码审查，未独立执行隐藏标签回归。
- 本机开发库 pulseim 实际升级：确认无 PulseIM 进程运行，使用 pg_dump 制作本地补偿备份（Git 忽略的 bin/pre-room-seq-20261229-132854.dump），pg_restore -l 可读取目录；启动新应用 health=ok，迁移版本 1，room_reads 表存在，序号计数一致的房间异常数为 0。升级前后用户/房间/消息数均为 0/2/0；该库此时没有真实旧消息，旧有非空记录回填由隔离 schema 实验验证。未写入开发账户或聊天数据，未修改旧项目数据库，未打印密码。结束后关闭测试启动的进程。
- 学习留档：[V0.2 消息顺序与已读](learning/v0.2-sequence-reads.md)、[ADR 004](decisions/0004-room-sequence-read-cursor.md)，含关键源码入口、SQL 并发不变量、取舍及动手实验。下一步先建设可复现网络负载基线，再使用 Transactional Outbox + RabbitMQ 解决数据库提交与外部通知之间的故障窗口；暂未证明网络容量、热点锁吞吐、跨实例投递或公网生产安全。
- 远端验收：[GitHub Actions CI #52456991546](https://github.com/Vdebu/PulseIM/actions/runs/52456991546) 完整 success。Ubuntu + PostgreSQL 16 的 npm ci、Prettier、vue-tsc/Vite、Go vet、race 集成测试、Go build、Chromium 安装、Browser E2E 和清理均通过；日志确认 22 项 Go 测试 PASS，含新迁移、读状态、并发序号和事务边界用例，以及 2 项浏览器测试 PASS（18.2s）。对应本地 1e2a549c18bfd2f932009ec6ec6fda1a5f6d56e8、远端 478a6dcad62ab59eed0f1071f24614d6f1ae0341、共同 Git tree 1b66e6f3cd4ab596fec931c44211b0054fcbde5e。通过 Git Data API 快照同步 master，未强推且本地 main 原始历史保留。

## 2026-12-29 — V0.2 第四阶段：真实 WebSocket 负载基线

- 新增 cmd/pulsebench 与 internal/loadtest，真实注册、独立认证、WebSocket 读循环、并发 HTTP POST，按每条 client_id 与每个连接关联应答/实时事件/最终持久化历史。校验每房间序号连续、丢失、重复、异常、连接清理等不变量。固定总消息数、闭环并发写者，独立服务器进程，setup 时间单独统计。
- 基准模式显式启用，仅字面量 loopback、专用本机 _test 数据库（DSN 必须匹配且禁止覆盖地址/库）；普通服务不提供诊断接口。客户端限制目标/规模，无代理、禁止 HTTP redirect。脚本为每轮启动与关闭独立服务，选临时端口；本地 JSON 和日志 Git 忽略，不清空测试库。
- 新增 server runtime、Hub 活跃连接/淘汰、Go DBStats、房间 FOR UPDATE 获取查询累计耗时；后者不是纯锁等待。采样峰值、堆与 Sys 非精确 RSS。P50/P95/P99 按 nearest-rank，必须同时查看成功样本和缺失/失败。新增测试：参数隔离、诊断计数、百分位、真实客户端端到端、提交后抑制通知的故障注入及拒绝普通服务。CI 小规模网络冒烟必须通过，带 [benchmark] 的提交触发内存/真实 PG 基线（100 连接、16 写者、500 消息；PG 1 房间与 8 房间各两轮）。
- **真实环境卡点**：此次本机沙箱直接 TCP connectex 被权限禁止，新增 TestLoadtestEndToEnd/DetectsMissingDelivery 在诊断请求之前失败；旧 TestHTTPAndWebSocket 同样失败（本机临时 HTTP 端口），TestPostgresIntegration 连接 127.0.0.1:5432 被同样拒绝，pg_isready 返回 no response。并非新功能本身的数据库/网络错误。未改本机数据库、未请求或绕过系统权限；继续使用已授权 GitHub Actions 独立 PostgreSQL 与真实网络验证。原生 git ls-remote 此次 getaddrinfo thread failed to start，沿既定连接器同步。Windows 脚本保留供拥有正常本机网络权限的用户复现，本轮尚未实际运行该脚本的网络路径。
- 本机 gofmt、go vet、go build ./... 及非网络 race 用例通过，含 benchmark isolation（10 个子场景）、百分位/规模安全检查、Hub 淘汰计数以及旧内存并发测试。完整网络、真实 PostgreSQL、Vue 既有 E2E 和实际基线交由 CI 验收，不将本地失败标为通过。
- 学习档案：[网络压测](learning/v0.2-loadtest.md)、[ADR 005](decisions/0005-measure-before-broker.md)。后续在同口径下进入 Transactional Outbox 和 RabbitMQ。短时间公共频道闭环并非开放到达率、真实浏览器混合负载、长时间或生产容量测试。
- 远端实测：[GitHub Actions #52513679176](https://github.com/Vdebu/PulseIM/actions/runs/52513679176) 完整 success（29 个顶层 Go 测试 PASS、10 个隔离子测试 PASS、无 SKIP，Vue E2E 2/2，网络冒烟及基线均通过）。源代码本地 0166bf737cb8868814f4ccdb0134e829627944b8、远端 ba8f163f8e2118062cb64b01b1efbe103142671e、相同 Git tree d1ab4e808895d4163ca36155816a11c744c9004a。已保存 [基线表与分析](benchmarks/2026-12-29-ci-baseline.md) 和 [实际 JSON 数据](benchmarks/2026-12-29-ci-baseline.json)，不是本机测量。
- 实际基线：五轮各 100 个连接、16 写者、500 条消息，全部 500/500 持久化、50,000/50,000 次投递（累计 250,000 次）、无漏送/重复/淘汰/断连，连接清理到 0。PG 1 房间分别 389.6 / 369.8 条/s，8 房间分别 134.4 / 468.4 条/s；分散房间的结果不稳定，第一轮 WS P95 352.1ms，第二轮 75.2ms。没有观测到连接池等待，不等于证明无锁竞争；平均锁获取查询包含 SQL/调度/网络，不能单独归因。未收集持续 PG 阻塞链、I/O/WAL/CPU 等证据，不宣称分散房间稳定提速。此现象是实测分析重点，保留原始数字，不挑选较快结果。V0.2 阶段网络基线已完成，下一阶段 V0.3：transactional outbox + RabbitMQ。

## 2026-12-29 — V0.3 第一阶段：Transactional Outbox + RabbitMQ

- 新增 migration 2（不重建表、不补发旧消息）、message_outbox、同事务插入、幂等唯一约束；领取使用 SKIP LOCKED、30 秒租约/随机 token，网络 I/O 不在 SQL 事务内，确认后条件结算，失败指数退避且不静默丢弃。
- 引入官方 Go AMQP 1.10.0 客户端。单在途 persistent mandatory publish、durable classic queue、独立连接、确认/return 检查、取消关闭专属 TCP 连接。消费端 prefetch=1，手动 ACK、临时失败 NACK requeue、无效事件 DLQ、有界进程内去重；只传事件 ID，数据库恢复消息与权限。HTTP 写入、room_seq 和 Vue/TS 补齐语义保留。未实现跨网关投递、端到端 exactly-once、DLQ 自动重放、清理与监控。
- 真实环境卡点：本机沙箱无法下载新 module（TCP ConnectEx 失败），Docker 访问 config/daemon 被拒绝；未改权限、旧数据库或 Docker 配置。依赖文档确认 PublishWithContext 在固定版本并不遵守 context，采用专属连接关闭实现超时；该项为 API 源码/文档判断，不是已发生的生产事故。新增 RabbitMQ + PostgreSQL 真实 CI、原 Vue 浏览器场景在两种投递模式下回归。已通过本机非网络 chat race 选定用例；完整编译和真实服务测试等待 CI 验收。
- 学习档案：[V0.3 Outbox 与 RabbitMQ](learning/v0.3-outbox-rabbitmq.md) 和 [ADR 006](decisions/0006-transactional-outbox-rabbitmq.md)，含双写故障窗口、租约、确认/ACK、权限、恢复实验及六类面试问题。配置为显式可选（Compose 默认启用），不更改现有本地 .env.local。
- 实际本机复测：TestOutboxAtomicityAndLease 与 TestOutboxRetryAfterFailedConfirm 都在建立 TCP 连接前因 Windows connectex 权限拒绝失败；本机整库 go vet 也因新依赖默认缓存目录不可写失败。已验证 chat/testsupport 的 go vet，以及 TestOutboxRetryBackoff、TestHubPresenceCountsAndEviction、TestHubConcurrentPresence 的 race 测试（3/3 PASS）。未修改本地 PostgreSQL 数据或安装 RabbitMQ，未把受限测试算作成功。
- **真实服务验收成功**：[GitHub Actions CI #52554892215](https://github.com/Vdebu/PulseIM/actions/runs/52554892215)，Ubuntu + PostgreSQL 16 + RabbitMQ 4.1。Go module download/verify、全项目 go vet、go test -race -v -count=1 ./...（35 个顶层用例及 10 个子用例全部 PASS、无 SKIP）、Go build、前端 npm ci / Prettier / strict Vue/TS build、Chromium、直接投递浏览器 E2E 2/2（18.2s）、RabbitMQ 投递浏览器 E2E 2/2（18.0s）、原网络压测冒烟和容器清理均 success。完整基准仅在显式 benchmark 提交触发，本次未测量 MQ 容量。
- 新增用例实际日志：TestOutboxAtomicityAndLease 0.09s；TestOutboxRetryAfterFailedConfirm 0.07s；TestOutboxRetryBackoff 0.00s；TestEventAndRecentCache 0.00s；TestRabbitMQConfirmReturnRetryAndDeadLetter 1.07s；TestRabbitMQOutboxRecoveryAndPrivateFanout 2.33s。前两项真实 PG 故障注入；确认失败用 fake publisher 模拟不确定结果；后两项真实 RabbitMQ 实验验证 mandatory return、重复事件、临时消费错误、死信与重建 Store/Server 后恢复、私聊隔离。并未执行实际 broker 容器停机、操作系统强杀、磁盘故障或长时压力实验。
- 已授权 GitHub 连接器同步 master：本地 90ce3a3ac8d2ebbb9159b18c155a51b523443428、远端 28ce39890e74e17a15acccc9097a9b7aa496020c、共同 Git tree 876efa74185149e4b4bda2e075326cf762dc2052。原生 git ls-remote 本次 getaddrinfo thread failed to start，快照同树同步无 force push，未提交本地配置、密码、生成物或旧数据库数据。
- 下一阶段：实际 RabbitMQ 停机/恢复与积压实验、发布/消费/待发送指标、提高吞吐并与 V0.2 基线对照；之后进入 V0.4 Redis 跨网关。当前仅单网关、单 relay 和 consumer，不能把测试通过等同于生产级高可用和容量证明。

## 2026-12-29 — V0.3 第二阶段：MQ 监控、停机恢复与同口径对照

- 聚合进程计数区分发布尝试/确认/失败、SQL 标记错误、消费处理与 ACK/NACK 命令写入、去重、重入、死信请求、消费会话与断开。pending SQL 单次快照区分 ready/leased/delayed 和最老 pending 年龄；指标不含消息体、账号、令牌、连接串。显式 loopback MQ diagnostics；正常模式不开放。
- 更新 benchmark harness 与 CI：MQ 模式等待消费者及空积压，真实 WebSocket 全量核对、持久化历史、SQL settlement/ACK 独立确认、250ms 采样队列积压。CI 专用库/队列隔离 8 轮直接/MQ 对照，先用独立小型 smoke 验收。mqfault 构建标签中只允许显式 GitHub Actions service ID 执行真实 graceful docker stop/start、断线期间写入和恢复后完整投递。
- 本机复现卡点：Docker config/daemon 访问仍受限（Access is denied），原生 git ls-remote getaddrinfo thread failed to start。未修改本机 Docker、PG、凭据、权限。chat/loadtest go vet 及 7 项选定 race 用例通过（新增 20×100 次并发计数、Hub、退避、基准等）；完整真实依赖/容器、浏览器和基准待 CI 检查。尚无本轮实测性能数据。
- 学习档案：[V0.3 MQ 恢复与基准](learning/v0.3-mq-recovery-benchmark.md)，含指标精确语义、双重确认、诊断安全、变量控制与动手实验。未声称生产级可用性/容量或跨实例路由。
- 首轮 CI [#52559900773](https://github.com/Vdebu/PulseIM/actions/runs/52559900773) 的全项目 Go vet、race 测试、build、前端格式与构建及两种投递浏览器 E2E 均已通过；实际故障实验开始发送首条消息时收到 HTTP 400，未运行 docker stop。根因是测试 fixture 的 client_id "fault_0" 长度低于现有消息 ID 校验下限；修为 "fault_msg_0" 等合法键，不降低业务校验，不把首轮故障实验或未执行的对照标为成功。
- **第二轮真实 CI 全部通过**：[CI #52560557861](https://github.com/Vdebu/PulseIM/actions/runs/52560557861)。38 个普通 Go 顶层用例 + 单独实际故障用例 1 个、10 个子用例全部 PASS，无 SKIP；Go vet、mod verify、build、Vue/TS 构建/格式、直接/MQ 浏览器 E2E 各 2/2（18.5s / 18.9s），两个 smoke 及 8 轮对照全部成功。TestRabbitMQBrokerRestart（6.22s）：真实 CI 容器 stop/start，停机 6 条 HTTP 201，pending=6、发布失败=1、最老等待80ms；恢复后 6 条实际 WS ID 齐全，pending=0、初始+恢复+哨兵共8次确认与ACK。确认停机至 start 请求区间236ms，start请求到哨兵验证期2961ms（不代表完整故障长度或SLA）。
- **真实性能对照**：[表格及分析](benchmarks/2026-12-29-ci-mq-comparison.md)、[逐轮原始 JSON](benchmarks/2026-12-29-ci-mq-comparison.json)。同 runner 8 轮（100 clients、16 writers、500条，1/8房间，每组两轮），共4,000/4,000持久化、400,000/400,000投递，无重复、漏送、断连、淘汰或异常。1房间 MQ 274–282条/s vs 直接379–432；8房间 MQ 606–653条/s vs 直接588–604；8房间 MQ WS P95 1196–1385ms vs 直接55–58ms，采样 pending 峰值432/440，最老1078/1310ms，最终0。不能说 MQ 普遍提速，不把当前全实现的差异简单归因于 broker；后续优先做分段计时、有界 relay 并行与故障回归，再进入 Redis 跨节点。未执行强杀/磁盘损坏、长时生产容量或多网关验证。
- 同树 GitHub 同步：初始本地 8a7b07fdf8d30e21369d7cc2d0d22ba3056703af / 远端 462376b967dca21c599315bc1438ed192c884b70 / tree 8d4b0f2f5061493a6bdbffc7fb312802cda36fe1；最终测试修复本地 9384d59cc04f46be61ced2184e132e149d2c9258 / 远端 0fbae8fa9431459ebface8f51b17415aa76b5650 / tree 3f2f4f9399ef365efc7ce6381aa6c3db54a31175，未 force push。保存的报告是实际 CI 数据，不含生产凭据、本地数据或生成产物。

## 2026-12-30 — V0.3 第三阶段：有界 MQ 并行与分段诊断

- 针对真实串行 MQ 积压，引入独立配置的 Relay/Consumer 组（1–8，初始默认 4/4），各自专属 AMQP connection/channel，保留租约 token、单在途 confirm、prefetch=1。消费者共享 4096 个完成 ID 的有界缓存与 in-flight reservation；仅成功结果可去重，失败可接手，等待可取消，不将锁跨 IO。指标新增成功领取、全部轮询、结算计时与配置/活跃消费者数。
- 新增 4 worker 并发领取 96 条 Outbox 真实 PostgreSQL 测试、真实 RabbitMQ 双消费者在途重复/owner 失败实验；实际 broker stop/start 和应用重建恢复改为 4/4，浏览器故障注入逆序/重复/丢失通知，检查最终 66 条顺序正确、已读同步。增加同 runner 的 12 轮隔离对照（1/1、4/1、4/4，1/8 房间，各两轮）；既有直接/MQ 对照显式固定 1/1 保留基准口径。
- 本机网络与新依赖缓存仍受沙箱限制；未修改开发数据库、Docker 或本机 .env.local。已选定 chat/loadtest 非网络 race 测试通过，真实服务和完整构建由 CI 验证；不预先宣称性能提升。
- 学习档案：[并行 Worker](learning/v0.3-mq-parallel-workers.md)、[ADR 007](decisions/0007-bounded-mq-workers.md)。下一步根据实测判断并行收益和瓶颈，再推进 Redis 跨网关；不声称跨实例投递、端到端 exactly-once 或生产级容量。
- **CI 完整成功**：[GitHub Actions #52749303939](https://github.com/Vdebu/PulseIM/actions/runs/52749303939)。本机重新指定可写临时 GOCACHE 后，chat/loadtest go vet 与选定的 7 个 race 用例通过；本机 Vue/TS 严格检查、Prettier 与 build 也通过。CI 全项目 Go vet、module verify、race、build、前端构建、42 个普通 Go 顶层用例 + 1 个停机用例、12 个子用例全部 PASS，无 SKIP。新增真实 PostgreSQL 并发领取 96 事件（0.87s）、真实 MQ 在途去重 success/owner_retry 子用例（0.13s/1.26s）；直接/MQ 浏览器各 2/2（14.8s/15.1s），两个网络 smoke 成功。
- **实际停机恢复 4/4**：6 条停机期间 HTTP 提交，pending=6、publish failures=4、最老78ms；容器实际恢复后 6 条唯一 WS 事件、pending=0、共8次确认和ACK、历史顺序正确。确认停机至 start 请求240ms、start请求到最终验证3025ms，非完整停机长度或 SLA。
- **12 轮真实对照全部成功**：100 clients/16 writers/500消息，每组 2 轮，共6,000/6,000 持久化、600,000/600,000 核对投递，漏送/重复/异常/淘汰/断线皆0，pending 和清理后连接数均0。8房间同 runner 串行 WS P95 1985/2723ms，4/1 为1216/1247ms，4/4 为950/999ms（约降低52%/63%）；同时 HTTP 吞吐从509/561条/s 降至309/275，4/4 连接池达到20上限，等待次数增量1807/1754（串行0），真实瓶颈迁移至共享资源竞争。不能把增加并发等价于同时提升吞吐和延迟。保留4/4初始默认，以实时投递尾延迟为先，4/1 可配置；后续测量配额、批量 SQL 及跨网关路由。报告：[完整表与分析](benchmarks/2026-12-30-ci-mq-parallel.md)、[原始 JSON](benchmarks/2026-12-30-ci-mq-parallel.json)。
- 本地 main ab087db045dc88f0fed749f9cbc40c360d3fdb95 / 远端 master 92edd0edadad12618661aa8d5d4faaecae787e46 / 共同 Git tree b5fa5a65f6a674f67575cb990b942d2e14eaadd7。原生 git 网络仍受限，使用已授权 Git Data API 同树快照同步并验证远端 SHA，未 force push。V0.3 当前验收完成，不改真实数据库。下一阶段 V0.4：Redis 跨节点在线路由/通知。

## 2026-12-31 — V0.4 第一阶段：Redis 跨网关广播与恢复

- 增加 go-redis v9.7.3、显式 namespace 与 cluster mode；RabbitMQ 竞争 consumer 将 event_id 发布到 Redis Pub/Sub，各网关重新读取 PostgreSQL 并使用本地 Hub 成员过滤。集群 WS 只携带 message_available 房间提示，而 Vue3/TS 使用原有鉴权历史/序号补齐；单节点行为不变。PUBLISH 0 subscribers 或失败导致 broker requeue，部分网关断开不阻碍其他节点；任何掉线通知从历史恢复。
- 跨网关已读、房间变更与撤销通知；SQL 会话撤销是权威，远端通知 best effort，重订阅时关闭现有连接并重新鉴权，25s 复核保留。暂时只提供本节点在线状态（前端明确标识），限制消息正文由 HTTP 提供，避免远端撤销通知丢失时泄漏正文；不承诺立即断开所有旧连接。当前每网关独立查询 DB，尚未优化全网 presence 和定向路由。
- 新增 Redis 安全命名空间/协议校验、有界连接、subscribe ACK/idle ping/重连、loopback 聚合诊断；两套独立网关 Compose overlay 与可配置宿主机端口。禁止 legacy 与 cluster 混跑同一 DB；旧单节点正文基准不用于集群模式。
- 本地 gofmt、Vue/TS typecheck/Vite、Prettier、chat/cluster/loadtest go vet、8 个非网络 race 用例通过；真实 PG/MQ/Redis、两进程浏览器与 Redis 容器停机故障实验由 CI 验证，尚不预先宣称结果。未修改用户 .env.local 或开发数据库。
- 学习资料：[V0.4 Redis 跨网关](learning/v0.4-redis-gateway.md)、[ADR 008](decisions/0008-redis-gateway-notices.md)。待实测验收后继续实现 Redis 在线租约/TTL 与定向路由。
- **全量 CI 实际验收成功**：[CI #52908067619](https://github.com/Vdebu/PulseIM/actions/runs/52908067619)，Ubuntu + PostgreSQL 16 + RabbitMQ 4.1 + Redis 7.4。全项目 go vet、module download/verify、race、build、Vue/TS strict build、Prettier 均通过；45 个普通 Go 顶层用例 + 2 次单独故障用例、12 个子用例 PASS，无 SKIP；直接/MQ 浏览器各2/2（13.4s/13.9s），两独立 Redis 网关进程浏览器1/1（1.4s），两个既有网络 smoke exit=0。TestRedisBroadcastAndNamespaceIsolation (0.04s) 验证实际 Redis 广播、namespace 隔离、协议无效帧与0 subscriber；TestClusterCrossGatewayAndRecovery (5.30s) 验证独立 DB 连接/Hub/HTTP 服务共享队列，跨实例私聊、权限隔离、远端撤销、单订阅断开、全部订阅取消、重试及补齐。
- **真实 Redis 容器停机**：同一跨网关用例的独立故障运行 6.56s PASS，日志 REDIS_DOWN：两订阅均中断，实际 HTTP 201 后历史可见，RabbitMQ handler failure 增加；REDIS_RECOVERED：容器实际启动且两网关重新订阅、旧 socket 关闭、故障事件重试成功、后续跨网关哨兵被两端收到。测试验证私聊正文与 ID、前 4 条公开历史 room_seq 连续以及停机/恢复新增消息的关键 ID（实际停机期间 1 条、恢复哨兵1条）；未测 Redis 持续故障容量或用户 SLA。此处 6.56s 是整个用例时长，不是 Redis 故障恢复耗时。既有真实 RabbitMQ 停机实验 8.57s PASS，停机时6条提交/待发送、恢复后8确认和ACK，pending=0。
- 本地全项目 go vet 因未缓存的 RabbitMQ module 目录 Access is denied 未通过，远端完整执行通过；本次 native git ls-remote getaddrinfo thread failed to start，原有已授权连接器以同树快照同步。代码本地 main 62cc4234adcb72586b06b696c318b0241e587e9f / 远端 master c439e7e9fd1f294d139f720e7bbfb301321807d7 / tree dd918ffd170c93a46ccf57fca8e1116c22e91f59。未 force push、未修改用户 .env.local、旧数据库及 Docker 用户配置。Compose overlay 在本地 Docker 受限未实际启动；CI 两独立进程验证了同一逻辑，不等价于 Compose 环境全面实测。
- 下一阶段：分布式在线状态，按用户多设备与节点租约/TTL 建模，验证节点崩溃/租约过期、多节点连接和重连，再进行定向路由及同口径集群性能测试。本阶段不宣称按目标网关定向、全网在线、完整 Redis ACL/TLS 部署或集群生产容量。

## 2026-12-31 — V0.4 第二阶段：Redis 分布式在线状态

- 增加每进程实例独立租约、2 秒续租/12 秒失效、Redis TIME、Lua 快照差集更新、用户 ZSET score 过期筛选、正向位置索引。按用户查询最多 256 个一批，每网关快照上限 4096 用户（防护边界，非容量证明）。正常退出主动撤销，强杀依赖过期；仍保留广播通知，防止将尚不可靠的租约当成唯一投递依据。
- 联系人 API 返回 online_known；Redis 不可用时仅本地活跃连接仍能证明在线，远端未知。Vue 联系人显示在线、离线、状态未知；诊断统计含续租/查询/撤销错误，不公开实例标识。
- 新增直接 Redis 租约测试、API 状态测试、Redis 停机/恢复集成及 CI 专用双进程强杀浏览器测试。具体实际验收结果随后记录；本阶段不承诺 Redis Cluster 跨槽脚本、实时在线或生产容量。
- 记录[学习难点](learning/v0.4-presence-leases.md)和[ADR 009](decisions/0009-distributed-presence-leases.md)。根据用户要求，项目完结后追加交互式 Vue3/TS [学习实验室](learning/learning-lab-plan.md)，不只展示文档，结合源码、可操作链路/故障模拟、动手任务、自测和面试追问。
- **实际验收通过**：[CI #52912547767](https://github.com/Vdebu/PulseIM/actions/runs/52912547767)。Ubuntu + PG16/RabbitMQ4.1/Redis7.4，全量 Go vet、module verify、race、build、Vue/TS 与 Prettier 均通过；48 个普通 Go 顶层用例及 2 次单独故障用例、16 个子用例 PASS，无 SKIP。TestRedisPresenceLeases（1.62s）验证跨节点成员独立、字符串 int64、257 ID 跨批次查询、namespace 隔离、主动撤销；直接验证过期成员仍在共享 ZSET 时不被 ZCOUNT 计入，后续续租将其物理清除。TestPresenceKnowledge 4 个子用例验证远端在线/离线/不完整/故障与本地连接优先；TestClusterCrossGatewayAndRecovery（7.77s）验证跨网关在线与既有消息、权限、多端撤销及恢复。
- **真实独立进程和浏览器**：直接/MQ/双 Redis 网关浏览器各 2/2（15.1s、15.3s、20.7s）。CI 将另一独立网关进程 SIGKILL（不能执行正常退出清理），幸存网关查询本地/远端均曾在线，随后本地仍在线、远端变为已知离线。日志 PRESENCE_CRASH elapsed_ms=11938，表示单次 kill 请求至轮询确认的实测间隔，不代表通用 SLA。实际 Redis 容器 stop/start 独立故障回归（10.77s）验证未知/本地仍在线、消息持久化、消费重试、重新订阅及恢复全局状态；RabbitMQ 实际停机恢复（6.71s）验证停机 6 条已提交且积压，恢复 pending=0、8 confirm/ACK。两种既有网络 smoke 成功，未运行专门容量对照或集群吞吐测试。
- 本地 chat/cluster/loadtest go vet、10 个选定非网络 race 顶层测试（含 4 个子用例）、Vue/TS build/format 均成功；完整依赖通过 CI 验证。已通过 GitHub 授权连接器按预期旧 SHA 非强制更新，同一代码树核验：本地 main 375ef1ea1a74ef1480fad6eb77a973bcb276be75、远端 master 885da7ab8d35d5c27ec445611b3b2ff3f4893332、tree 6e7cd96f1028e78c9544d5404c57a57727000224。未修改用户本地数据库、Docker 配置、.env.local 或权限。
- 下一阶段：设计可降级的按目标网关定向通知和同口径多网关负载测试，重点验证索引陈旧、迁移与故障下仍可通过历史补齐，不把在线状态误作可靠送达。

## 2026-12-31 — V0.4 第三阶段：私聊定向路由与跨网关对照

- 新增显式开关 PULSE_CLUSTER_TARGETED（默认广播），Redis 两频道订阅需两 ACK，租约 owner 与私有 channel 对齐。发布端从 PostgreSQL 获取私聊成员，Redis Lua 按有效 score 查找网关并集（至多64个实例），去重后 PUBLISH；缺失、超限、错误或目标无唯一订阅者时回退到广播。公共频道和控制通知保留广播，接收端独立验证 SQL 成员，消息正文不经过提示通道。重复提示与索引迁移遗漏仍由 HTTP 连续游标对账处理。
- 增加路由指标与可回滚配置；真实 Redis 测试同口径 4 个订阅连接、200 条/模式，验证实际帧数、过期、迁移、缺失、超限、错误、部分发布和0订阅者；真实 PG/MQ/Redis 三网关小规模对照，30条私聊/模式，两成员各验证提示及历史，第三网关验证权限和无关帧数。浏览器新增保持连接时拦截提示后独立历史恢复实验。
- [ADR 010](decisions/0010-targeted-direct-notices.md)、[定向学习档案](learning/v0.4-targeted-routing.md)及最终学习实验室更新。待 CI 真实验收测量；不预先宣称性能提升或大规模容量。
- **实际验收全量通过**：[CI #52917701089](https://github.com/Vdebu/PulseIM/actions/runs/52917701089)：全项目 Go vet、mod verify、race、build、Vue/TS、Prettier；50 个普通 Go 顶层用例 + 2 次独立故障测试、18 个子用例 PASS，无 SKIP。真实 Redis 路由与回退测试（0.20s）及跨网关链路测试（6.94s）通过。直接/MQ/双网关浏览器各2/2（15.5s、15.5s、20.6s）；ROUTE_RECOVERY_OK 验证了在 WS 保持连接时完全丢掉某条提示仍通过历史找回且只显示一次；PRESENCE_CRASH=11968ms 单次强杀至观测离线。真实 RabbitMQ 容器停机（8.75s）、真实 Redis 容器停机恢复（8.30s）及既有两个 network smoke 均通过。
- **真实小规模性能对照**：[完整实验及原始日志字段](benchmarks/2026-12-31-ci-targeted-routing.md)。4个 Redis 实际订阅连接、每模式 200 次合成提示：广播 800 帧/95.979ms，定向 400 帧/71.139ms，帧数减少50%。PG/MQ/Redis 三网关完整链路对照（14.89s），每模式30条串行私聊，广播90帧/定向60帧（-33.3%），无关 C 30→0，目标 WS 各60/60、历史30/30 且权限正确；串行总耗时 3085.604→3053.003ms，HTTP发起至两侧提示 P95 108.228→107.278ms（仅约0.88%差异）。单轮低负载不证明延迟改善、总 SQL 减少或集群吞吐上限；定向发布端有额外 SQL 与 Lua 开销，公共频道仍广播。
- 本地 chat/cluster/loadtest go vet、10 个选定非网络 race 顶层测试与4个子用例、Vue/TS build/format 通过；实际依赖全量由 CI 验证。原生 Git 网络限制下使用已授权 GitHub Data API 非强制同步并核对同树：本地 main 22a7d0701f93a5f95d6a482734e483f57402fac3、远端 master 2cb3849d920cddeddb4878f8f4e6f5e9286dfb0c、tree da1939f84f361845368559731f3525fac7aa494d。本轮未修改本机数据库、Docker 或 .env.local。
- V0.4 教学功能阶段验收完成：广播、租约、定向优化及退化、遗漏补齐与小规模对照。默认广播、配置显式启用定向；容量、生产安全及 Redis Cluster 分片并未完成。下一阶段 V0.5：先明确消息服务与网关的 RPC 边界、事务归属与失败行为，逐步拆分，不一开始将所有模块变成微服务。

## 2026-12-31 — V0.5 第一阶段：独立 gRPC 消息写命令

- 以 V0.4 已验收的 master 5f16c3a 为基线。保留原 HTTP/WS API、登录、历史、已读、Outbox relay、MQ/Redis 通知；新增版本化 Protobuf SendMessage、生成的 Go stub、可替换 MessageWriter、独立 cmd/pulsemessage 进程。仅在 PostgreSQL + RabbitMQ queued mode 可显式启用；网关先鉴权、服务端重新校验输入，真实 SaveMessage 事务继续检查成员并原子提交消息、room_seq 与 Outbox。默认原路径不变。
- RPC 限定字面量 loopback，随机 32 字节 hex token、每 RPC 校验、不传浏览器 Cookie 或密码散列，复用 ClientConn、3s 双端 deadline、16 KiB RPC 消息上限；无应用层自动重试或失败后回退。HTTP 201/200/404/409/503/504 语义明确，无法确定结果时 Vue 显示中文提示、保留相同内容和 client_id，增加浏览器后响应丢失回归。两个进程仍共用同一个 DB/schema；未实现数据独立、动态服务发现、跨主机 TLS、密钥轮换、全局限流或集群 RPC 容量。单节点 benchmark 禁止 RPC 模式，避免错误统计；本阶段不承诺性能提升。
- Windows 本机脚本增加 Message 模式；消息服务默认动态端口，网关也可设置 PULSE_ADDR=127.0.0.1:0 后打印真正监听地址。新增 CI 脚本构建两个独立进程，真实 PostgreSQL/RabbitMQ 浏览器测试，使用随机凭据/动态地址并清理进程；运行结果待 CI。源码生成工具 protoc 31.0（通过 grpcio-tools==1.73.1）、protoc-gen-go v1.36.6、protoc-gen-go-grpc v1.5.1；锁定 gRPC v1.75.1/Protobuf v1.36.6，依赖带动 x/crypto 等更新，go mod verify 成功。
- **实际云端验证卡点**：独立 Linux 沙箱无法访问用户 Windows 数据库。使用临时目录中 npm 包 @embedded-postgres/linux-x64@17.4.0-beta.15 的 PostgreSQL 17.4 测试二进制（不运行 npm 安装脚本）；首次 postgres 运行缺少 libicu*.so.60，按包清单恢复同版本 .60.2 的本地 symlink。initdb 成功后首次启动因该沙箱不支持 Unix-domain socket（Operation not permitted）失败；新测试实例显式禁用 unix_socket_directories，只绑定 127.0.0.1 动态端口和 SCRAM 随机临时凭据后启动成功。未修改系统文件、用户数据库/密码/Docker 或 .env.local，临时实例完成后停止。
- **实际通过**：go mod verify、全量 go vet、两个 cmd build、Vue3/TS strict+Vite build、Prettier。真实 PG17.4 专用 pulseim_test 运行 PULSE_REQUIRE_POSTGRES_TESTS=1 go test -race -v -count=1 ./...：47 个普通顶层 PASS、17 个子用例 PASS；7 个顶层、2 个子用例因无 RabbitMQ/Redis 专用实例 SKIP（其中一个父用例虽 PASS 但两子用例跳过），所有 PG 用例均通过。新增 TestTCPRPCAuthenticationValidationAndIdempotency 真实 loopback TCP/生成 stub、TestRPCDeadlineAfterCommit 确认故障注入后重试同一消息；TestPostgresRPCGatewayRecovery（10.52s）使用隔离 schema、两独立 SQL pool、真实 TCP RPC 与 HTTP：真实 SQL 提交后故意扣留回复得到 504，重试得到 200 与原 ID/seq；停止 RPC listener 得到 503 且历史仍可读、第三人 404；重启后复用连接恢复，最终恰好 3 条连续消息、3 个可领取 Outbox 事件，无额外记录。最后配置校验前置及前端构建后再次 go vet 并运行 messagerpc/cmd 的 race（PG 此轮未配置、前述 PG 验证仍有效），两个二进制重新编译成功。
- **实际两进程补充实验**：在另一个独立 PG17.4 临时实例中以真实编译后的 pulsemessage 和 pulseim 启动，两者动态端口、MQ 指向明确的本机未监听端口（刻意不可用，不声称实测 RabbitMQ 投递）。注册 Alice/Bob、创建私聊，HTTP 201、同 key 200，停止独立消息进程返回 503 且两端历史只有原消息；在原 RPC 端口重新启动并同 key 重试恢复，最终 room_seq=[1,2]、MQ diagnostics pending=2。真实进程与 DB 均停止。此实验不是生产故障容量或 RabbitMQ/Redis 回归；完整真实 broker、双网关和 browser E2E 交 CI。云端 Chromium wrapper 缺实际可执行文件，本轮未本地浏览器验证新界面。
- 学习档案：[V0.5 gRPC 消息写命令](learning/v0.5-message-rpc.md)、[ADR 011](decisions/0011-message-command-rpc.md)，更新架构、README、最终交互式学习实验室计划。学习任务：模拟提交后丢失 RPC/HTTP 回复、改用另一 client_id 比较结果，在独立测试库核对 room_seq/Outbox；区分服务认证、用户鉴权、事务原子性、端到端送达。下一阶段按实际故障和性能需求确定读路径/worker 边界、连接池配额、服务治理与观测，不盲目数据库拆分。
- Git 同步卡点：当前 Linux 环境可读取远端 master，原生 git push 返回 `could not read Username for 'https://github.com': terminal prompts disabled`，无本机写凭据。按既定 GitHub 授权连接器流程，以 5f16c3a 为预期 parent、核对本地/远端 Git tree SHA 后非强制更新 master；不上传 .env、测试数据库、构建物或任何凭据。
- **上一阶段远端最终验收**：[CI #52968503442](https://github.com/Vdebu/PulseIM/actions/runs/52968503442) 对 master fa2d80666ef2ec7ac108b7f5af388a601b4bf0bf 完整 success。Go module/vet/race/build、直接/MQ/独立 RPC 三种浏览器 E2E 各 3/3（15.6/15.6/16.0s）、双网关浏览器 E2E 2/2（21.2s）、实际 RabbitMQ 与 Redis 停机恢复、两个网络 smoke 均成功。真实 SQL 恢复日志确认 3 条消息/3 个 Outbox、504 同 key 重试、503 无回退、同 RPC channel 恢复。可选 [benchmark] 对照步骤未触发，无新增性能数据。

## 2027-01-01 — V0.5 第二阶段：RPC 隔离、熔断与诊断

- **真实本机环境恢复**：Windows main 6d846c8 的 tree 与远端第一阶段 parent 5f16c3a 一致；从授权 GitHub API 获取准确 diff，经 git apply --check 后应用并核验 tree 0088a311a3b0ec16c34a4837bc455893d339bc21 与远端 fa2d806 完全一致，产生本地同步提交 7e984b7，保留原有 main 历史。原生 git ls-remote 仍报 Schannel SEC_E_NO_CREDENTIALS，继续非强制快照同步。PostgreSQL 5432 可连接；Docker config/daemon 仍被拒绝，未改权限、用户开发库或 .env.local。Go 默认 module cache 缺更新后的依赖且不可写；改用进程范围的 TEMP 下 GOMODCACHE/GOCACHE 和可访问的 Go module proxy 下载，go mod verify 成功，不改系统全局环境。
- 新增 stdlib `internal/rpcguard`：网关不排队的并发准入（默认16）、依赖连续失败阈值3、冷却2s、唯一半开探测，mutex 内原子状态转换、generation 拒绝迟到的旧完成影响新状态、sync.Once 防重复释放。消息服务凭据校验后以跨连接全进程信号量独立限额（默认16），超额返回 ResourceExhausted。业务错误、父调用取消、远端过载、依赖超时按不同语义计数；依赖失败和本地拒绝返回 HTTP503，调用 deadline 返回504。保留原同 client_id 幂等重试、历史查询与 Outbox 事务，无自动重试/失败本地写回退。
- 新增显式 loopback-only `GET /internal/rpc` 聚合快照，读取不触发探测、不包含身份/消息/token；区分 admitted/completed/in-flight 与本地拒绝，支持验收诊断守恒。RPC CI 两独立进程浏览器测试增加真实诊断读取断言；尚待本次 CI。配置范围严格校验，不引入第三方治理框架。
- **本机实际验证通过**：gofmt、go mod verify、go vet ./...、`PULSE_REQUIRE_POSTGRES_TESTS=1 go test -race -v -count=1 ./...`、两个独立 cmd build。55 个顶层 PASS、17 个子用例 PASS；7 个顶层、2 个子用例因没有本机专用 RabbitMQ/Redis 实例 SKIP，所有 PostgreSQL 用例 PASS。测试前核验 TEST_DATABASE_URL 与开发 DSN 不同、为本机专用 _test 库，不输出凭据。新 Guard 五项 race 测试中 64 并发竞争容量8无超额、32 并发仅准一个半开探测；旧响应/取消/远端过载等采用假时钟或受控结果进行确定性验证，非生产事故。前四个 Guard 用例还独立连续运行三轮 race 成功。
- **真 TCP 与真 PostgreSQL 实验**：TestRPCClientAndServerBulkheads（0.01s）通过受控阻塞 writer、两客户端真实 TCP 同时竞争，只有一个 writer 进入，分别触发本地和远端过载，释放后同键重试成功、总2条消息；TestRPCCircuitAndDiagnostics（1.06s）在真实 TCP 上注入两次依赖错误，后续五次本地拒绝不访问 writer，半开一次探测并恢复同 key。TestPostgresRPCGatewayRecovery（7.03s）关闭真实 RPC listener，三次503后开启熔断，额外请求直接拒绝；同时历史仍可读、权限保持。服务同端口重启原 channel 恢复；包含提交后故意扣留结果产生504的实验，最终确认为3条 SQL 消息、3个 Outbox 事件。该故障注入不是线上故障或生产容量证明。本阶段代码未修改前端；其真实浏览器回归、RabbitMQ/Redis 实际容器回归由 GitHub CI 执行，本机未跑这些场景。
- 学习留档：[V0.5 RPC 治理](learning/v0.5-rpc-governance.md)、[ADR 012](decisions/0012-rpc-overload-and-circuit.md)，更新 README、架构与交互学习实验室计划。重点学习 generation 与迟到响应、半开竞争、业务错误/依赖故障分类、跨多个网关总并发与数据库连接池配额；亲手在临时分支移除 generation 判断观察测试失败。默认限制是教学初始值，尚未测量最优并发、全局限流或跨主机生产级服务治理；下一步优先实际多进程故障演练/观测以及部署边界与容量约束，然后评估需要独立拆分的 worker/读路径。
- **实际远端验收成功**：[CI #53014166296](https://github.com/Vdebu/PulseIM/actions/runs/53014166296) 对 master `77f4cd06f3b0f7b4b953cc60b637dbfef616edef` 完整 success；Go module/vet/race/build、Vue 严格类型及格式、直接/MQ/独立 RPC/双网关浏览器、RabbitMQ/Redis 容器停机恢复和两类网络 smoke 全部成功；显式 benchmark 步骤未触发。此为第二阶段验收，不是第三阶段真实进程强杀结果。

## 2027-01-01 — V0.5 第三阶段：真实进程恢复与 PostgreSQL 连接预算

- 新增 `PostgresPoolConfig`、严格配置解析及 `OpenPostgresConfigured`。网关/消息服务各自可设置 `PULSE_DB_MAX_OPEN_CONNS`（1–100）和 `PULSE_DB_MAX_IDLE_CONNS`（0–max open）；保留原 20/5，省略 idle 时随较小 open 下调默认上限，显式矛盾设置拒绝。启动仅记录配额，复用已有本机诊断 DBStats；不修改 schema、默认部署、`.env.local` 或用户数据。连接池限制不是 RPC 准入或全局预算。
- 新增 `TestPostgresPoolConfig` 的合法/异常设置和 `TestPostgresPoolBudgetAndWait`（真实 PG 2 个被占用的 conn，第三个调用 deadline、累计等待指标、释放恢复、zero idle）。新增 build tag `rpcprocess` 实验，实际构建 gateway/message 两二进制，使用随机端口、随机凭据与隔离 schema，强杀仅自己启动的 message 子进程，三次依赖失败打开熔断、额外本地拒绝、原网关历史及第三人权限、同地址新进程恢复、两条连续消息和两条 Outbox、复用同 key。CI 使用一次性真实 broker 核验两个确认，非 CI 使用拒绝 AMQP 握手的隔离本机 listener 核验未确认，不伪造 broker 成功。
- **本机实际通过**：gofmt、go mod verify、go vet ./...、go vet -tags rpcprocess ./internal/messagerpc、go build ./...、tagged test 编译；`TestPostgresPoolConfig`、`TestLoopbackConfigurationAndOutboxGuard` 与五个 rpcguard 非网络 race 用例通过。**实际卡点**：专用 `_test` DSN 与开发库不同并核验 loopback 后，TestPostgresPoolBudgetAndWait 在创建测试 schema 前被 Windows 沙箱以 connectex 权限拒绝（127.0.0.1:5432）；未获得 SQL 连接，不能认作通过。未重复运行依赖同一网络的真实强杀用例、未修改系统权限或数据库。全量真实 PG/MQ/Redis、浏览器与新增独立进程验收由 GitHub CI 完成。
- 学习留档：[V0.5 实际进程实验与连接预算](learning/v0.5-process-recovery-budget.md)、[ADR 013](decisions/0013-per-process-db-budget.md)，更新 README、架构和最终交互式实验室计划。解释池等待与行锁的区分、实例预算求和与余量、HTTP 503/504、health 的边界。下一阶段 V0.6 优先统一低基数指标与可观测性、实际故障/容量实验；未验证最优配额、跨主机服务发现/TLS、生产安全或集群容量。
- **真实远端验收成功**：[CI #53093565608](https://github.com/Vdebu/PulseIM/actions/runs/53093565608) 完整 success，无 Go 测试 SKIP；真实 PostgreSQL 16、RabbitMQ 4.1、Redis 7.4，Vue/TS、全量 Go vet/race/build、四种浏览器回归、两类 broker/container 停机恢复和两类网络 smoke 全部通过。显式 benchmark 对照未运行。真实池实验 `TestPostgresPoolBudgetAndWait`（0.36s）：max_open=2、saturated=2、wait_count_delta=1、wait_ms=200.4、recovered=true。独立进程 `TestRPCProcessCrashRecovery`（6.01s）：real_broker=true、gateway_alive=true、history_available=true、messages=2、outbox=2、published=2；opened=1、probes=1、recovered=1、locally_rejected=40、recovery_after_listen_ms=4015。该恢复时间不是完整停机时间或容量数据；受 4s 冷却期、重连和100ms显式重试共同影响。原生 git ls-remote 报 getaddrinfo thread failed to start，沿既定非强制 GitHub 快照流程核验上一提交18个变更 blob，当前提交14个变更 blob 与完整 tree 一致：本地 `d5772865179f5a43b9f50dae22262962142f68a2`、远端 `3026fae39004e43303e76ba3ce3fc2ec3fac7b25`、共同 tree `a84aa7278bf7a9c8d01ad0978cdd5e8173eece8f`。V0.5 本机学习阶段的三项功能验收完成，后续 V0.6 观测与容量分析；生产部署边界仍保留。

## 2027-01-01 — V0.6 第一阶段：统一 Prometheus 指标与采样边界

- 基于 V0.5 真实故障与连接预算，选择官方 Go client v1.22.0 私有 registry，独立 `PULSE_METRICS_ADDR`（默认禁用，可选 loopback 端口0）；网关和消息服务各自监听，拒绝 wildcard/DNS/非本地地址。REST 只按注册方法/路径模板和 HTTP code 计数，直方图仅按 route；WebSocket 不经过包装，使用 Hub 活跃、待激活、去重本地在线、淘汰统计。未匹配请求、外层 Origin 拒绝、panic 不在 REST 计数内。消息 RPC 外层 interceptor 记录认证、准入及业务返回状态、耗时与在途；复用 rpcguard、DBStats、MQ、Redis 快照，不使用动态请求标识或敏感配置作为 label。
- 共享 Outbox 采用每个监控启用的 queued 网关一次低频采样（间隔5s、SQL timeout1s）和 mutex 缓存，scrape 不触发 SQL/RPC/MQ/Redis 网络访问；失败不将 backlog 伪造为0，省略 backlog、记录 sample_success、最后成功时间和失败次数。保留原 JSON API、事务和通知语义；共享 backlog 不跨节点相加，进程运行时与依赖可用性分离。新增本机抓取配置示例，未启动独立 Prometheus/Grafana 服务器。
- 实际本机卡点：首次下载官方依赖的 go.mod 校验尝试写用户默认 GOPATH 的 sumdb 被沙箱拒绝；改用仅会话的 TEMP GOPATH/GOMODCACHE/GOCACHE，保持 sum.golang.org 验证启用，完成 go get/tidy/mod verify。未改系统环境、用户数据库或 .env.local。gofmt、go vet ./...、tagged vet、go build ./...、tagged 测试编译成功；5 个 observability race 用例（路由基数、快照单位/状态、缓存失败与恢复、RPC 计数/并发 scrape、安全地址）及5个 rpcguard race 用例全部通过。
- 实际本机真实进程测试：核验专用本机 `_test` DSN 与开发库不同后尝试 `TestRPCProcessCrashRecovery`，在创建隔离 schema 前被 Windows connectex 权限拒绝，未连接数据库，未宣称跑过独立进程。扩展原真实进程故障演练抓取两侧实际 exporter，核对固定路由、独立 pool、open/closed、RPC 结果、不泄漏标识与最新缓存 backlog；真实 PG/MQ、Redis 及启用监控的 RPC 浏览器回归交 CI 验收。
- 学习留档：[V0.6 Prometheus 指标](learning/v0.6-prometheus-metrics.md)、[ADR 014](decisions/0014-low-cardinality-metrics.md)、[配置示例](../ops/prometheus.example.yml)，涵盖 Counter/Gauge/Histogram、高基数与敏感标签、rate 与 percentile、数据库共享指标与样本时效。下一阶段引入实际 Prometheus/Grafana 抓取和仪表板，后续链路追踪、故障与容量对照；未验证实际 Prometheus server、长期采样、告警或公网监控安全。
- **真实远端验收成功**：[CI #53097509930](https://github.com/Vdebu/PulseIM/actions/runs/53097509930) 完整 success；Go module/vet/race/build、Vue/TS、四种浏览器 E2E、真实 RabbitMQ/Redis 故障恢复、两项网络 smoke 通过，无 Go 测试 SKIP（93 条 PASS 日志含子用例/独立测试）。5 个新增 observability 测试全部 PASS，独立 RPC 浏览器启用 exporter 且 `RPC_DIAGNOSTICS_OK` 70 成功调用。真实双进程测试（11.90s）输出 `PROMETHEUS_PROCESS_METRICS_OK`：HTTP 抓取核验 open/closed、两侧 pool 配额、固定 route、缓存积压的新样本且不包含测试敏感标识；原强杀不变量继续成立（real_broker=true、gateway_alive=true、history_available=true、messages=2、outbox=2、published=2、opened=1、probes=1、recovered=1、locally_rejected=40、recovery_after_listen_ms=4001）。非生产SLA、未运行实际 Prometheus server 或 Grafana、新的性能对照未触发。原生 git ls-remote 仍报 getaddrinfo thread failed to start，非强制快照同步核验上一 docs commit 3 个 blob 与本轮 21 个文件合成的树：本地 `abb40d1a559de90bf3a83e10a7aee824dea274b1`、远端 `3887117dd8de1309b393e859893a177b3bba55e0`、相同 tree `e2952827d555029141d907bc140330f3559115f2`。监控出口阶段验收完成，后续推进真实采集/仪表盘。
