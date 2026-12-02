# CoC2 优化与加固方案

> 状态：**已完成（2026-12-02）**。按 **P0（正确性/竞态/数据损坏）→ P1（安全边界/可靠性）→ P2（性能/扩展性）→ P3（一致性/CLI 体验/工程卫生）** 四个批次推进，每项均附带根因、改法与回归测试验收标准。

---

## 0. 目标与原则

- **不破坏既有契约**：CLI 的纯 JSON stdout / JSON stderr / 稳定退出码、`coc2 schema` 自描述、Protobuf/JSON 线协议兼容、双平面隔离（Agent TCP / Operator UDS）与插件 schema-2 信封均保持向后兼容。
- **不引入新外部依赖**：保持纯 Go、三静态二进制、SQLite 单文件存储的轻量形态。
- **问题驱动、测试钉死**：每个缺陷都补一条在旧代码上必挂、在修复后常绿的回归测试。

---

## 1. P0：必改缺陷（正确性 / 并发竞态 / 数据损坏）

### P0-1. SQLite 时间戳定长化（修复错峰调度自旋与时间区间漏查）

- **现状与根因**：
  `internal/server/store.go`、`oplog.go`、`retention.go` 统一用 `time.RFC3339Nano` 写库并在 SQL `WHERE` / `ORDER BY` / `MIN()` 中做字典序比较。Go 的 `time.RFC3339Nano` 会裁掉小数部分末尾的 `0`，而 ASCII 中 `'Z' (90) > '.' (46)` 且 `'Z' > '0'..'9' (48..57)`，因此：
  - `"2026-10-22T12:00:00Z" > "2026-10-22T12:00:00.999999999Z"` 为 **TRUE**；
  - `"2026-10-22T12:00:00.1Z" > "2026-10-22T12:00:00.15Z"` 为 **TRUE**。
  - 当错峰任务 `release_at` 恰好落在 `.1Z` / `00Z` 且当前时间 `now` 在同秒内更晚时：`ReadyQueuedTasks`（`release_at <= now`）判为未到期，而 `NextDeferredRelease`（`release_at > now`）却把它当未来任务返回，`releaseSleep(now, next)` 钳位为 `0`，导致 `reapLoop` 在该秒剩余时间内 **100% CPU 热自旋狂刷 SQLite**。
  - `coc2 audit list --since 2026-10-22` 解析为 `2026-10-22T00:00:00Z`，导致 `ts >= ?` 漏掉当天第 1 秒内所有含纳秒的审计记录。
- **方案**：
  1. 在 `internal/server/store.go` 定义定长 UTC 布局 `sqliteTimeFormat = "2006-01-02T15:04:05.000000000Z"`（固定 30 字节，严格保序且与 `time.RFC3339Nano` 解析完全兼容），抽取 `formatTime` / `formatNullTime` 供 `store.go`、`oplog.go`、`retention.go` 统一调用。
  2. 在 `Store.init()` 增加幂等迁移 `migrateTimestamps()`，将历史库中长度非 30 的 RFC3339 时间列一次性归一化。
- **验收**：单测构造 `.000000000Z` / `.1Z` 与 `.15Z` 同秒样本，验证 `ReadyQueuedTasks`、`NextDeferredRelease`、`RecentOpLogs(Since/Until)` 严格按真实时间顺序工作。

### P0-2. 文件下载“先校验后原子重命名”与传输状态机保护

- **现状与根因**：
  1. `internal/server/transfer.go` 的 `finishDownload` 先执行 `os.Rename(state.tempPath, state.LocalPath)` 覆盖目标文件，**之后**才算 SHA256；校验失败时再 `os.Remove(state.LocalPath)`——会直接销毁目标路径原有的正常文件，且短暂暴露损坏文件。
  2. `finishDownload` 缺少上传路径已有的 `isTerminalTransferStatus(state.Status)` 幂等守卫，重入可能重复落库和重复触发 `transfer_done`。
  3. `runUpload` 发完最后一块后无条件把状态改成 `"waiting_remote"`，若此时 `cancelTransfer` 已将状态设为 `"cancel_requested"` 会被覆写。
  4. `handleTransferDone` 在收到 `canceled`/`failed` 确认时直接 `state.Size = msg.Size`，把已记录的文件总大小覆盖成了已传字节数。
  5. `startUpload`/`startDownload` 未对 `chunk_size` 设上限，且允许同一 `localPath` 并发下载互相写坏同一个 `.part`；上传/下载读文件使用 `file.Read` 而非 `io.ReadFull`，发生短读时会导致 `seq` 与 `offset/chunkSize` 错位。
- **方案**：
  1. `finishDownload` 改为先校验 `state.tempPath` 的 SHA256（失败时删除损坏的 `.part`，绝不碰 `state.LocalPath`），校验通过后再原子 `os.Rename`；入口补上 `isTerminalTransferStatus` 守卫。
  2. `runUpload` 落 `"waiting_remote"` 与发 `complete` 前在锁内检查是否已取消/终态，若已取消直接退出；SHA256 从已打开的 `file` 句柄计算后 `Seek`，消除重复打开的 TOCTOU。
  3. 非 `success` 终态不覆写已有的正 `state.Size`（仅在 `state.Size == 0` 时填充，并更新 `BytesTransferred`）。
  4. 限制 `chunk_size` 上限为 `4 MiB`（`common.MaxTransferChunkSize`），拒绝并发写同一 `localPath` 的活跃下载，并用 `io.ReadFull` 保证非尾块定长。
- **验收**：单测验证“目标路径已有旧文件 + 下载校验失败”时原文件完好无损；验证重复 `finishDownload` 幂等、取消不覆写总大小、并发同路径下载被拒。

### P0-3. Agent 断线重连后补发执行完成的任务结果

- **现状与根因**：
  `internal/agent/client.go` 中 `startTask` 的 goroutine 捕获了当次 `runOnce` 的局部 `*websocket.Conn`。若任务运行期间连接闪断并重连，任务结束时向旧 `conn` 发送 `TypeTaskResult` 会失败丢弃；而 Server 端该任务已标记 `dispatched`，重连不再补发，只能干等到超时被 reaper 判 `timeout`。
- **方案**：
  1. 在 `agent.Client` 上维护当前活跃连接引用 `activeConn`（受 `connMu` 保护，连接就绪时设置、退出时清理）以及有界未送达结果队列 `pendingResults`。
  2. 任务完成后先入队 `pendingResults`，再尝试通过当前活跃连接（测试直接调用时回退到入参 `conn`）发送；发送成功即移出队列。
  3. 每次重连收到 `hello_ack`（完成协议版本协商后）立即调用 `flushPendingResults(conn)` 补发所有未送达结果。
- **验收**：单测模拟任务执行中连接断开并重连到新连接，确认任务结束后结果通过新连接送达 Server。

### P0-4. 修复 `jsPlugin.broken` 并发 Data Race

- **现状与根因**：
  `internal/server/plugin_javascript.go` 的 `jsPlugin.broken`（`error` 接口）在 `Has()`/`run()` 中无锁读取，在 `acquire()` → `markBroken()` 中无锁写入，存在数据竞争。
- **方案**：改为 `atomic.Pointer[error]`，在 `markBroken` 中用 `CompareAndSwap(nil, &err)` 保证并发安全且只记一次错误日志。
- **验收**：`-race` 下并发调用 `Has`/`run`/`markBroken` 无竞态。

### P0-5. `CancelTask` 事务化（消除与 `SaveResult` 的 TOCTOU 竞态）

- **现状与根因**：
  `internal/server/store.go` 的 `CancelTask` 在事务外读状态，更新时未加原状态条件，可能把并发落库的 `success`/`failed` 终态覆写回 `cancel_requested` 或 `canceled`。
- **方案**：将读状态与带条件更新（`WHERE id = ? AND state = 'queued'` / `AND state IN ('dispatched','cancel_requested')`）放进同一事务，检查 `RowsAffected()`，若状态已变化则回读并返回真实终态。
- **验收**：并发竞态单测验证已终态任务不会被 `CancelTask` 倒退回 `cancel_requested` 或 `canceled`。

---

## 2. P1：安全边界与可靠性加固

### P1-1. 文件传输消息校验连接归属身份（`agent_id`）

- **现状与根因**：`internal/server/client.go` 调用 `handleTransferStart / Chunk / Resume / Done` 时未校验传输归属，任意已认证 Agent 若知晓 `transfer_id` 可操作其他 Agent 的传输。
- **方案**：四个处理方法增加 `agentID string` 入参，强制校验 `state.AgentID == agentID`；不匹配时直接拒绝（`handleTransferDone` 返回 `false` 并落审计 `ok=false`）。

### P1-2. Agent 面预认证超时、非法 `agent_id` 拦截与任务结果终态白名单

- **现状与根因**：
  1. 未认证连接可通过回复 Ping 的 Pong 无限续期 `ReadDeadline`，畸形帧 `continue` 不关闭连接，存在连接耗尽 DoS 风险。
  2. `hello.AgentID` 未校验 `validAgentID`，空 `agent_id` 会永久泄漏 `s.clients[""]`；单任务接口 `/api/v1/tasks`、传输接口与分组接口也未统一校验 `validAgentID`。
  3. `Store.SaveResult` 未校验 `result.Status` 是否属于合法终态枚举。
- **方案**：
  1. 未认证连接设独立短读超时（`min(10s, PongWait)`），`SetPongHandler` 仅在 `a.id != ""` 时续期，未认证阶段遇到非法帧或非法 `hello` 直接断开。
  2. `TypeHello` 强制校验 `validAgentID(hello.AgentID)`；`/api/v1/tasks`、`/api/v1/files/*`、`/api/v1/groups` 统一校验 `validAgentID`。
  3. `SaveResult` 校验 `isTerminalTaskState(result.Status)`（`success|failed|timeout|canceled`），非法值返回 `applied=false`。

### P1-3. 默认 `api_token` 安全拦截、HTTP 防护与 128-bit ID

- **现状与根因**：
  1. `config.yaml` 中硬编码的 `api_token: "coc2-api-token"` 未纳入 `validateServerConfig` 检查，开启 `-operator-listen` 且只替换了 `-token` 时 TCP 管理面仍暴露在公开默认密钥下。
  2. `httpSrv`/`operatorSrv`/`operatorUDSrv` 未配置 `ReadHeaderTimeout` / `IdleTimeout` / `MaxHeaderBytes`；`oplogMiddleware` 无请求体上限。
  3. `common.NewID()` 仅生成 8 字节（64-bit）随机数，与 `plugin_event.go` 注释预期（16 字节）不符，且异常回退为固定字符串 `"fallback-id"`。
- **方案**：
  1. 定义 `server.DefaultAPIToken = "coc2-api-token"`，当开启 TCP Operator 面（`OperatorListen != "" || OperatorUDSPath == ""`）且 `APIToken` 仍为公开默认值（`DefaultAPIToken` 或 `DefaultAuthToken`）且未设 `allow_dev_token` 时拒绝启动。
  2. 给所有 `http.Server` 配 `ReadHeaderTimeout: 10s`、`IdleTimeout: 120s`、`MaxHeaderBytes: 1<<20`；管理面写请求加 `http.MaxBytesReader`（4 MiB）；专用 UDS 目录新建权限改为 `0700`。
  3. `common.NewID()` 改为 16 字节（128-bit，32 hex 字符）并在熵源失败时 panic 而非返回常量。

### P1-4. 多策略插件链路不因前置异常短路安全拦截

- **现状与根因**：`PluginManager.Decide` 在首个插件抛错时直接早退放行，跳过后续真正的黑名单插件；且后续插件 `allow` 会覆盖前置插件的 `decisionMalformed` 导致审计丢失。
- **方案**：在预算尚未耗尽时，单个插件抛错或返回未知决策仅记录失败项并继续评估后续策略插件；返回结构保留 `Failures []PluginDecision`，确保每个 fail-open 异常与最终 `deny` 都被写入审计日志。

### P1-5. Agent 生命周期、僵尸管道、半开连接与续传完整性加固

- **现状与根因**：
  1. 重连 `backoff` 永不重置。
  2. 断线未清理 `c.uploads` 文件句柄，`sendFile` 未绑定单次会话 `ctx`。
  3. 客户端无 `ReadDeadline`，NAT 静默黑洞需等待 OS TCP 超时（~15 分钟）。
  4. `runCommand` 缺少 `cmd.WaitDelay`，子进程 `setsid` 持有管道时会卡死 `cmd.Wait()`。
  5. `c.results` 仅按条数（256）限流，最坏可占 512 MiB 内存；`task.TimeoutSecs <= 0` 未兜底。
  6. `.part` 续传未校验是否属于同一文件内容（或 `offset > start.Size` 未清零）。
- **方案**：
  1. 收到 `hello_ack` 后在 `Run` 中将 `backoff` 重置为 `1s`。
  2. `runOnce` 创建 `sessionCtx` 传给 `heartbeatLoop` 与 `sendFile`，退出时关闭并清理 `c.uploads` 句柄。
  3. 客户端连接设置 `ReadDeadline = max(3*HeartbeatInterval, 90s)`，在自定义 `PingHandler` 和读消息后刷新。
  4. `runCommand` 设置 `cmd.WaitDelay = 2 * time.Second`；`startTask` 对 `TimeoutSecs <= 0` 兜底为 `60`。
  5. `c.results` 增加总字节数上限 `16 MiB`（`maxCachedResultBytes`）。
  6. 上传续传增加 `offset > start.Size` 归零保护及可选 `.part.sha256` 校验和比对（存在且不匹配时丢弃旧 `.part` 从 0 开始，兼容无 sidecar 的存量测试与旧 `.part`）。

### P1-6. 服务端优雅停机、有界审计队列与 `register` 时序

- **现状与根因**：
  1. `Shutdown()` 关闭 `store` 前未断开活跃 WebSocket 连接，也未等待 detached `go s.logAgentEvent(...)` 完成。
  2. `New()` 后半段初始化失败时未关闭已打开的 `store`。
  3. `register()` 先将 `client` 写入 `s.clients` 再持久化与发送 `hello_ack`，并发派发可能抢在 `hello_ack` 之前发出。
- **方案**：
  1. `auditAgentEvent` 改为有界异步队列（容量 1024 + 单工作协程），`Shutdown()` 按顺序：关闭 HTTP 监听 → 关闭全部活跃 Agent 连接并等待读循环退出 → 停止 `reapLoop` → drain 审计队列 → 关闭 `store`。
  2. `New()` 失败路径确保 `store.Close()`。
  3. 调整连接上线顺序：先 `UpsertAgent`、读取 `PendingTasks` 并把 `hello_ack` 率先压入 `client.send`，再向 `s.clients` 注册连接并派发待办任务，保证 `hello_ack` 必为首帧且不漏任务。

---

## 3. P2：性能与可扩展性优化

### P2-1. SQLite 查询修复、WAL 参数调优与索引补齐

- **现状与根因**：
  1. `Store.Agents()` 的 `LEFT JOIN tasks` 未过滤 `t.state = 'queued'`，导致全表扫描历史任务。
  2. 默认 `synchronous = FULL` + 单连接 + 每次 Pong/Heartbeat/Ack 同步 `touch()` 写盘 + 每次 metrics 插入全量 `NOT IN (SELECT ... LIMIT 1000)` 裁剪。
  3. `RecentTasks`、`RecentTransferAudits`、`PruneAudits` 缺少按时间维度的索引。
- **方案**：
  1. 修正 `Agents()` SQL 为 `LEFT JOIN tasks t ON t.agent_id = a.agent_id AND t.state = 'queued'`。
  2. 开启 `PRAGMA synchronous = NORMAL;`、`PRAGMA temp_store = MEMORY;`。
  3. 补齐索引：`idx_tasks_created`、`idx_tasks_state_created`、`idx_transfer_audit_created`、`idx_transfer_audit_completed`、`idx_agent_metrics_agent_time_id`。
  4. `pruneAgentMetrics` 改为 `DELETE FROM agent_metrics WHERE id IN (SELECT id FROM agent_metrics WHERE agent_id = ? ORDER BY timestamp DESC, id DESC LIMIT -1 OFFSET ?)`，低于上限时零删除、超出时仅删多出条数。
  5. `agentConn` 节流 `touch()` 落盘频率（至少间隔 15s 才写一次 `last_seen_at`，上下线状态变化仍立即落库）。

### P2-2. 避免单个慢 Agent 阻塞调度循环与取消通道

- **现状与根因**：`sendMessage` 在 `a.send`（容量 16）满时无超时阻塞，`reapLoop` 同步调用 `dispatchReadyTasks` 会被单个卡死节点拖住全舰队；`runUpload` 阻塞在 `sendMessage` 时无法及时响应 `cancelCh`。
- **方案**：
  1. 将 `agentConn.send` 缓冲扩大至 `64`，并提供 `sendMessageContext(ctx, msgType, payload)`。
  2. `dispatchQueuedTask` 使用短超时上下文（2s）避免单节点拖死 `reapLoop`；`runUpload` 结合 `cancelCh` 构造可取消上下文，取消指令立即打断阻塞发送。

### P2-3. CLI 复用 `http.Client` 并改造 `run --wait` 为共享截止时间轮询

- **现状与根因**：
  1. `cli.Client.Do()` 每次请求新建 `http.Client`/`http.Transport` 并重读 TLS 证书文件，丧失长连接复用并泄漏空闲连接。
  2. `coc2 run --wait` 逐台串行调用 `poll`，每台独立消耗完整 `wait-timeout`（总耗时可达 `N * wait-timeout`），且首台超时直接退出，丢弃其余已完成机器的结果。
- **方案**：
  1. `cli.Client` 用 `sync.Once` 懒初始化并复用单个 `*http.Client`（以及 `base` URL），TLS 客户端强制 `MinVersion: tls.VersionTLS13`（非 `-insecure` 时保持安全默认）。
  2. `run --wait` 改为共享同一个 `deadline`，每轮扫描所有尚未终态的任务（退避 `500ms -> 2s`）；若超时，**仍然把完整 `results[]`（含已完成与未完成当前状态）输出到 stdout**，随后以 `wait_timeout`（exit 1）退出，完全贴合 AI 契约。

### P2-4. 可执行插件输出限流 & `oplogMiddleware` 减少重复反序列化

- **方案**：
  1. `internal/server/plugin_legacy.go` 改用有界缓冲区（64 KiB）捕获 stdout/stderr，防止失控脚本撑爆内存。
  2. `internal/server/oplog.go` 对请求体与响应体各只做一次 JSON 解码并复用解析结果。

---

## 4. P3：一致性、CLI 体验与工程卫生

1. **Tag 匹配统一**：服务端 `matchAgentTags` 支持与 CLI `agents list --filter` 一致的 `k` 前缀匹配 `k=v` 规则；明确多 `--tag` 采用 **AND（交集）** 语义（更符合运维直觉，避免误操作其他环境），并同步更新 `coc2 schema` 与文档说明。
2. **Server / Agent 启动体验与密钥安全**：
   - `cmd/server/main.go` 去掉 `panic(err)`，改为输出清晰的 stderr 报错并 `os.Exit(1)`，`flag.ErrHelp` 正常打印用法并 `os.Exit(0)`；补充 `-audit-retention-days` 参数以及 `COC2_TOKEN` / `COC2_API_TOKEN` 环境变量支持。
   - `cmd/agent/main.go` 支持 `COC2_TOKEN` 环境变量作为 `-token` 默认值（避免密钥暴露在 `ps` 进程列表中），并对 `-tags` 做 `TrimSpace` 去空项。
3. **CLI 参数解析与接口补齐**：
   - `cli/registry.go` 的 `hoistGlobals` 支持 `--` 终止符，并基于命令注册表识别命令 flag 的值参数，避免误提取如 `--cmd --pretty` 中的值。
   - 服务端补齐 `GET /api/v1/agents/:id` 和 `DELETE /api/v1/groups/:id`；CLI 的 `agents get` 优先走单资源接口（对旧服务端 404 自动回退），新增 `groups delete` 子命令。
   - 统一版本常量 `internal/common.Version`（默认 `v0.4.0`，`Makefile` 支持 `-ldflags` 注入）。
4. **文本与查询细节**：
   - `oplog.go`（`truncateForLog`）与 `plugin_javascript.go`（`consoleFunc`）复用 UTF-8 安全的 `truncateBytes`，不再按字节硬切中文字符；`oplogBodyKeys` 补上 `spread_ms`。
   - `oplog.go` 查询 `agent` / `ref` 时转义 SQL `LIKE` 通配符（`%`、`_`、`\`）。
5. **跨平台与仓库卫生**：
   - 抽离 `peercred.go` 公共定义，新增 `peercred_other.go` 保证非 Linux/macOS 可编译。
   - 对 `WAN-TEST-REPORT.md` 与 `PLUGIN-TEST-REPORT.md` 中的真实测试机公网 IP 与本机名脱敏为 RFC 5737 文档网段。
   - 新增 `.github/workflows/ci.yml` 运行 `make check` 与 `make test-race`。

---

## 5. 改造进度跟踪

- [x] **Batch 1 (P0)**：定长时间戳 + 传输先校验后重命名/防覆盖 + Agent 断线补发结果 + `jsPlugin.broken` 原子化 + `CancelTask` 事务化
- [x] **Batch 2 (P1)**：传输归属校验 + 预认证超时/ID 校验/状态白名单 + 默认 `api_token` 拦截/HTTP 超时/128-bit ID + 多插件决策链 + Agent 生命周期与续传加固 + Server 优雅停机/审计队列/注册时序
- [x] **Batch 3 (P2)**：`Agents()` SQL/索引/WAL/裁剪/touch 节流 + 非阻塞调度与取消发送 + CLI 复用连接与共享 deadline 轮询 + 插件限流与 oplog 解析优化
- [x] **Batch 4 (P3)**：Tag 匹配统一 + 启动错误处理与 env token + `hoistGlobals` 修复 + `agents/:id` & `groups delete` + UTF-8 截断/LIKE 转义 + `peercred` 抽离 + 报告脱敏 + CI + 回归测试全绿
