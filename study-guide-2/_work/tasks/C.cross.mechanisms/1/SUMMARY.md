# 模块 09 跨层机制 — 汇总（C.cross.mechanisms / 1）

本文按 8 条机制各给：**产生点 → 消费者 → 失败形态**，并标出「代码写了」与「运行时一定发生」的差别。行号仅作参考，最终定位以工具从当前文件重算为准。证据见同目录 `findings.jsonl`（E-cross.001–083）。

---

## 1. 上下文与历史

**产生点。** 只有一处装配：`Service.SubmitTask` 从 session 取最近 N 条（`history := sess.GetRecentHistory(historySize)`，E-cross.002），转成 `[]workflows.Message` 塞进 `TaskInput.History`，同时把 `sess.Context` 原样作为 `SessionCtx`（E-cross.001）。`GetRecentHistory` 就是尾部切片（E-cross.011），不按 token、不对齐轮次，长会话会从一轮对话中间切开。

**跨语言编码。** Go 把每条消息压成 `"role: content"`，换行替换成字面 `\n`（E-cross.003/004）；Python `_parse_history_entries` 再用 `split(": ", 1)` 切回 role/content，并用 `replace("\\n","\n")` 还原。这条约定是双向的：任一侧漏做，内容就被压平或整条丢弃。

**消费者与丢弃点。** Python 的 `add_entry` 只接受 `user`/`assistant`，其它 role 直接 `return`，无日志无计数（E-cross.005）——往 session 里写 `system` 消息的做法会静默失效。列表元素是字符串且切不出 `": "` 时同样跳过（E-cross.006）。回灌有**两套独立实现**：`agent_query`（E-cross.007）与 `decompose_task`（E-cross.013，同一段 4 行代码复制而非复用）。回灌后 history 会从 context 副本里删掉，避免又被当语义 context 拼进 system 尾部（E-cross.008）。

**已知副作用（代码写了，运行时不必然）。** Go 先 `AddMessage` 把本轮 user 消息写进 session，再取窗口，于是窗口最后一条就是本轮 query；Python 又 append 一次（E-cross.007 上游注释区）。只有「本轮消息已写入且落在窗口内」时才会重复，短会话不一定命中。

**压缩。** 只在 `len(input.History) > 20` 且 session 非空时问 `CheckCompressionNeeded`（E-cross.014）；闸门按条数不按 token，一条塞满 PDF 的消息永远不触发。压缩产物是摘要 + `shapeHistory` 首尾切片，只改本次输入，Redis 里的原文不动（E-cross.015/016）。

**失败形态。** 历史取不到（Redis 挂）时入口直接失败，不是空历史——这一层没有降级；历史被 Python 丢掉时没有任何信号，模型只是少了上下文。

---

## 2. 记忆读写

**写。** `RecordQuery` → `recordQueryCore`（E-cross.022 起）。三道闸：答案短于 50 字符或含错误短语就跳过（Stored=false，error=nil，调用方不会重试）；query embedding 在本 session 内 TopK=1 检索，相似度 >0.95 判重（E-cross.023，只查 1 条，第一名被别的记忆占住就漏判）；开了 chunking 时**只写 `chunk_text`，不写完整 answer**（E-cross.024）。写入成功才发一条 PROGRESS（E-cross.025）；失败什么都不发，前端看不到「没记住」。

**读。** 两个入口：
- `FetchSessionMemory` 读的是 Qdrant `task_embeddings` 的 Scroll，**不是向量检索**，也不是 Redis session、不是 Postgres（E-cross.020 注释区）。Qdrant 报错时记一条 miss 指标并返回空列表 + nil error。
- `FetchSemanticMemory` 转发到 chunked 版本做真正的向量检索。

`FetchHierarchicalMemory` 把 recent + semantic + summary 拼起来（E-cross.017/018），顺序 recent → semantic → summary，最后硬截 10 条：React 传 5/5 正好占满，summary 默认 3 条基本进不来；截断信号不返回。

**失败形态的统一问题。** `recentResult, _ :=` 与 `semanticResult, _ :=` 把 error 吞掉（E-cross.017）；`FetchSessionMemory` 的 error 分支也返回 nil error（E-cross.020）。于是「Qdrant 挂了」「没有记忆」「配置没开」三种情况在返回值上完全一致，指标里 miss 与 error 也共用同一个计数器。

**去重键。** `memoryDedupKey` 三级退化：`_point_id` → `id` → `query + "_" + answer[:100]`（E-cross.019）。chunk 写入没有 `answer` 字段，键退化成裸 query，同一问题的不同 chunk 会被误判重复而丢掉。

---

## 3. 存储与缓存

**这是两条互不知道对方存在的写路径，不能合成一个「写队列」。**

| | 事件落库 | 业务记录落库 |
|---|---|---|
| 入口 | `streaming.Manager.enqueuePersistEvent` | `db.Client.QueueWrite` |
| 容量 | `batchSize*4`，默认 400（E-cross.042） | 1000（E-cross.052） |
| 消费者 | 1 个 `persistWorker`（E-cross.043） | 10 个 `writeWorker`（E-cross.052） |
| 满了怎么办 | **丢**，按 critical 打 Error/Warn | **同步回退**，在调用方 goroutine 里写（E-cross.053） |
| 批次 | 按 batchSize 或 100ms 刷，逐条 INSERT，整批共用一个 5 秒 context | 仅 `WriteTypeBatch` 进批，1 秒 ticker |

**幂等。** `event_logs` 靠部分唯一索引 `(workflow_id, type, seq) WHERE seq IS NOT NULL`（E-cross.044）；插入冲突返回 nil，调用方以为写成功。`task_executions` 靠 `ON CONFLICT (workflow_id) DO UPDATE`（E-cross.055）——同一 workflow 只有一行，后写覆盖前写。

**seq=0 的连锁后果（代码写了，条件触发）。** Publish 的 INCR 失败时 seq 归零照写（E-cross.036）。因为 Go 侧永远传 uint64，`WHERE seq IS NOT NULL` 运行期从不生效，于是同 workflow 同类型的后续零号事件全部 `DO NOTHING`：Redis 抖一下，时间线永久缺一段且无告警。

**Redis 用点与生命周期。** `shannon:workflow:events:<wf>`（24h，MAXLEN≈256）、`:seq`（48h）、`shannon:notifications:global`（48h，无消费者）、`shannon:blob:<wf>:<field>`（7d，key 无序号，同位置第二次写覆盖第一次）、`session:<id>`（无 shannon 前缀，整份 JSON）。失效条件各不相同：流按 TTL + 近似裁剪，session 按 `ExpiresAt` 现算 TTL，blob 只在被读时续期。

**session 的缓存语义。** `GetSession` 命中进程内 map 就直接返回 `*Session` 指针（E-cross.012），`AddMessage` 在指针上 append 再整份写回（E-cross.057）。同一进程内所有持有者立刻看到未落盘修改；另一副本读到的仍是 Redis 旧值，并发写后 SET 者赢。

---

## 4. 预算

**两条路径，互斥使用。**

- **记账路径**：`RecordTokenUsage`（E-cross.026）。幂等键 = `workflowID-activityID-attempt`。
- **带预算执行路径**：`ExecuteAgentWithBudget`（E-cross.030/031/032）。活动内部先 `CheckBudget`，不够就返回 `Success=false`（error 为 nil，不会重试）；够则执行 agent、把 `TokensUsed` 截到 `MaxTokens`、再自己记账。

**幂等到底挡住了什么。** `RecordUsage` 先查进程内 `processedUsage` map，命中且未过 1 小时就 `return nil`（E-cross.027）。因此：
- 同一次尝试的重复投递 → 挡住。
- 换 attempt 的重试 → **新键，重新入账**（键里含 attempt，E-cross.026）。
- 换副本 / 进程重启 → 幂等表为空，**重新入账**。
- `token_usage` 的 INSERT 没有幂等键列、没有 ON CONFLICT（E-cross.029），所以即使内存挡住了，落库这一层本身也不保证唯一——反过来说，内存没挡住时库里一定多一行。

**口径。** 配额累加用 `CacheAwareTotalTokens`（input+output+cache_read+cache_creation，E-cross.028）；对外报表可用 `TotalTokens`（input+output）。两个数并存，读代码前要先确定在看哪一个。

**占位与截断。** 超过预算时 `result.TokensUsed = MaxTokens`（E-cross.031）——账本记的是预算值而不是真实消耗；`InputTokens/OutputTokens` 若已被 agent 填入则不随之调整，两者会不一致。没有真实拆分时按 6:4 估算（E-cross.080）。

---

## 5. 流式事件

**产生点。** `EmitTaskUpdate`（E-cross.033）：写一条 Temporal activity 日志 → `streaming.Get().Publish(...)` → **无条件 `return nil`**（E-cross.034）。它不校验类型、不检查 workflow 是否存在、不处理 Publish 的任何失败。调用方无法知道送达与否，Temporal 也不会因事件失败重试。

**Publish 的三条去向（E-cross.035–041）。**
1. `INCR` 拿 seq（失败归零）→ `XADD` 到 `shannon:workflow:events:<wf>`（MAXLEN≈256、Approx）→ 刷 24h TTL。
2. `isNotifiableEvent` 为真时另写 `shannon:notifications:global`（只有 COMPLETED/FAILED）。**本次全仓检索未发现该 key 的消费者**——写了但从不投递。
3. `shouldPersistEvent` 为真时进 400 容量落库队列（E-cross.040/041）。`LLM_PARTIAL`/`HEARTBEAT`/`PING`/`LLM_PROMPT` 不落库，未知类型默认落库。

**订阅侧。** 有 Redis 时 Publish **不做进程内广播**；每个订阅者各起一条 `XRead`（Block 5s / Count 10）从同一条 Stream 重复读（E-cross.045）。N 个在线客户端 = N 条 goroutine + N 份读流量 + 同一消息反序列化 N 次。投递用 `select/default`，channel 满就丢，只有五个关键类型把日志级别升到 Error（E-cross.046）——不重试、不补发、不通知客户端。

**重复落库放大。** 读者侧读到需落库的事件会再入队一次（E-cross.047），所以 N 个订阅者会把同一条事件入队 N+1 次；唯一索引吸收重复，但队列压力按连接数放大。

**消费端三段。** `handleSSE` → `writeEvent` 的 `id:` 优先写 StreamID、没有才写 seq（E-cross.050）→ 决定下次重连带哪种格式 → `ReplayFromStreamID`（Redis 定位）或 `ReplaySince`（XRANGE 全量拉回再按 seq 过滤，E-cross.048）。无续传点的全新连接从 `0-0` 开始回放最多 256 条（E-cross.049）：自动重连是增量，手动刷新是全量。

**最后一跳。** Gateway `StreamingProxy`：改路径、从 query 摘 `token`/`api_key`、给 `text/event-stream` 补 no-cache 与 `X-Accel-Buffering: no`、`FlushInterval = -1`（E-cross.051）。改成任何正数，事件就被攒批，前端表现为「卡住然后一次性刷出来」。

---

## 6. 控制信号

**建立。** `SignalHandler.Setup` 第一行是版本闸门（E-cross.059）：老执行的历史里没有 `pause_resume_v1` 标记，`GetVersion` 返回默认版本即 `return`，后面注册查询、订阅信号一行都不执行。没有这道门，老执行重放会因历史里缺对应事件报非确定性错误。代价：上线前创建的执行永久没有暂停能力。

**接收。** 一条常驻协程用 Selector 收三个通道（E-cross.060）。它必须与主逻辑并发，否则主逻辑一进长等待就没人收信号。信号只改内存里的 `WorkflowControlState`，不落库、不通知外部——外部想知道状态只能 `QueryWorkflow(control_state_v1)`。

**生效。** `CheckPausePoint`（E-cross.061–063）：先 `workflow.Sleep(ctx, 0)` 让出一次调度（补「信号已进通道、处理器还没跑」的时序窗口），然后 cancel → 发 `WORKFLOW_CANCELLED` 并返回 `temporal.NewCanceledError`（让 Temporal 记 CANCELLED 而非 FAILED，也不会被当可重试故障再拉起）；pause → 发 `WORKFLOW_PAUSED` 并 `workflow.Await` 阻塞，期间不产生事件、不消耗调度。

**运行时的真实边界。** 检查点只存在于 activity 之间。停在一次 5 分钟的 `ExecuteAgentWithBudget` 上时，暂停/取消要等这次 activity 结束才生效——`PauseTask` 接口返回成功、库里已写 `PAUSED`，但 workflow 还在跑（E-cross.067/068）。这是「代码写了」与「运行时一定发生」差距最大的地方。

**传播。** 向子 workflow 并行发同名信号、逐个等结果、错误全部丢弃（E-cross.066）：子已结束不算故障，但「广播失败」与「子没订阅同名通道」在结果上不可区分。

**SkipSSEEmit。** 判定条件是 `input.ParentWorkflowID != ""`，出现在 react/dag/browser_use/exploratory/research/scientific 六个策略（E-cross.065）。它只抑制 `PAUSING`/`RESUMED`/`CANCELLING` 三类（E-cross.064）；`PAUSED`/`CANCELLED` 不受它约束，始终由当前 workflow 自己发——因为父 workflow 不知道子究竟停在哪个检查点。

**取消的两级。** `CancelTask` 先发 `cancel_v1` 让 workflow 在检查点清理并发事件，固定等 100ms，再调 `CancelWorkflow` 兜底卡住的 activity（E-cross.069）。100ms 不保证信号已被处理；信号失败被忽略，取消照常继续。

---

## 7. 超时 / 取消 / 重试 / 重放 / 恢复

**超时与重试都写在 workflow 侧的 ActivityOptions 里，不写在 activity 里。**

| 位置 | StartToClose | MaximumAttempts | 含义 |
|---|---|---|---|
| `patterns/react.go:91` | 5 min | 3（E-cross.070） | 每轮 agent 调用；重试会重跑模型 |
| `simple_workflow.go:84` | 2 min | 2（E-cross.071） | 主执行；重试会重跑模型与 session 写回 |
| `simple_workflow.go:49` | 5 s | 1（E-cross.072） | 所有 EmitTaskUpdate：发不出去就放弃 |
| `orchestrator_router.go:83/1527/1807` | — | 1 | 路由/子流程触发类，失败不重试 |

重试的副作用不会自动回滚：session 写回是 append，第二次尝试再 append 一条；记账靠 attempt 分键，所以**第二次尝试会再记一遍账**（见 §4）。

**重放语义。** workflow 重放读的是事件历史里已写好的 activity 结果，不重新执行；因此 `workflow.GetVersion` 的返回值、信号处理、`Await` 条件都必须在历史里可重建。控制状态正是靠「重放信号事件」长回来的，没有持久化。

**终态落库（watchAndPersist）。** 5 分钟一轮 `Get` + `Describe`，不设总期限（E-cross.073）；连续 12 次 Describe 失败（约 1 小时）就**静默 return**（E-cross.074）——不报错、不重试、不告警，`task_executions.status` 停在 RUNNING，直到有人手工对账。写入用 `UPDATE ... WHERE status NOT IN ('COMPLETED','FAILED')` 做幂等（E-cross.075）：重复写不覆盖已定终态，代价是 `CANCELLED` 不在排除名单里，仍可能被后续写入改掉。写完之后再调一次 `GetTaskStatus` 触发富持久化，并用最多 6 次、每次 2 秒的轮询确认 token/result 已落库。

**双写现实。** Temporal 是真相，Postgres 是读模型。`GetTaskStatus` 先问 Temporal，只有 `NotFound`（保留期过期）才回落 DB；两者不一致是允许出现的组合，排查时必须先问清看的是哪一侧。

---

## 8. 可观测性

**真实值。**
- 多 tool 路径的 `latency_ms: cumulative_ms`（E-cross.078）——各 tool 耗时之和，不是墙钟。
- 健康检查的 `latency_ms: result.Duration.Milliseconds()`。
- `token_usage` 表的逐条用量（但口径见下）。

**硬编码/占位。**
- Rust `latency_ms: 100`（E-cross.077）出现在直接执行单 tool 与两个 meta-tool 分支，是常量不是实测；同一字段在另外两处是实测值，读的人无法从字段名区分。
- `UpdateBudgetPolicy` 只打日志 `return nil`（E-cross.082）：调用方收到成功，策略没有落库也没有应用。**这是「代码写了但运行时不发生」的最干净例子。**
- prompt/completion 的 6:4 估算（E-cross.080）：没有真实拆分时算出来写库，写入后与实测无法区分。
- `RecordPatternMetrics` 对零值字段直接不上报（E-cross.083）：「真的用了 0」与「没采集」在指标上同形。

**三套 token 数字。** 任务级优先取 `metadata["total_tokens"]`，否则 `result.TokensUsed`，再否则 `token_usage` SQL 聚合（E-cross.079）。三者口径不同（累加 / 单值 / 聚合），同一任务在不同读路径上可能给出不同数字。`metadata.agent_usages` 由已标注为 legacy 的 `AggregateAgentMetadata` 产出（E-cross.081），权威值应读 `token_usage.model_breakdown`。

**两条平行日志通道。** `EmitTaskUpdate` 的 `logger.Info` 与 `Publish` 内容高度重叠，但保留期、查询方式、消费者完全不同；排障要同时看两边，且没有任何机制对账二者是否一致。

---

## 候选批注锚点建议（5–8 条）

1. **`go/orchestrator/internal/streaming/manager.go` · `Publish` · `seq, err := m.redis.Incr(...)`（:469）** — 讲清「顺序凭据来自一次没有重试的缓存调用」：失败归零 → 部分唯一索引吸收 → 历史永久缺段。这是全仓最值得讲的一处跨层后果。
2. **`go/orchestrator/internal/db/event_log.go` · `SaveEventLog` · `ON CONFLICT ... WHERE seq IS NOT NULL`（:59）** — 讲「幂等写在 SQL 里，但 Go 永远传非 NULL」：冲突返回 nil，调用方以为成功。
3. **`go/orchestrator/internal/workflows/control/handler.go` · `CheckPausePoint` · `_ = workflow.Sleep(ctx, 0)`（:247）** — 讲协作式调度下「信号已到、处理器未跑」的时序窗口，以及为什么这一行不是废话。
4. **`go/orchestrator/internal/server/service.go` · `PauseTask` · `UpdateTaskStatus(ctx, req.TaskId, "PAUSED")`（:2407）** — 讲「库里的状态是已请求，不是已生效」：接口成功≠任务已暂停，实际要等下一个检查点。
5. **`go/orchestrator/internal/activities/budget.go` · `RecordTokenUsage` · `idempotencyKey := fmt.Sprintf("%s-%s-%d", ...)`（:275）** — 讲幂等键含 attempt 的三重后果：同尝试挡住、跨尝试重记、换副本重记。
6. **`go/orchestrator/internal/activities/semantic_memory.go` · `FetchHierarchicalMemory` · `recentResult, _ := FetchSessionMemory(...)`（:90）** — 讲「记忆取失败」与「没有记忆」在返回值上不可区分，以及 10 条上限谁被挤掉。
7. **`go/orchestrator/internal/workflows/helpers.go` · `convertHistoryForAgent` · `fmt.Sprintf("%s: %s", msg.Role, content)`（:42）** — 讲结构化消息被压成字符串、Python 再切回来的双向约定，与 role 白名单导致的静默丢弃。
8. **`go/orchestrator/cmd/gateway/internal/proxy/streaming.go` · `proxy.FlushInterval = -1`（:116）** — 讲 SSE 实时性的总开关：改成任何正数就退化成攒批下发，前端表现为卡住后一次性刷出。

---

## 未解决项

- `shannon:notifications:global` 是否有**仓库外**消费者（webhook worker）无法离线确认；本次只确认仓库内无读取方。
- `token_usage` 表是否有迁移脚本层的唯一索引未核对（只确认 INSERT 语句本身没有 ON CONFLICT）。
- `Ollama`/provider 侧返回的真实 `latency_ms` 是否覆盖 Rust 那三处硬编码未逐路径追踪（Rust 无工具链，只做词法阅读）。
- 多副本并发写同一 session 的实际覆盖频率未测（只从读写实现推断）。
