# EVIDENCE — G.return6（普通任务：s13/s14 与 s17 之间的结果回传）

## 0. 快照、边界与核对方式

- 仓库根：`D:/F/ZedProjects/Shannon`；分支 `study/reading-guide`；HEAD `cf77a039fd4c518fc33950b223c6e4b4c070d99c`。
- 冻结输入：`_work/reports/R6/input.json`（R6，`head=cf77a03…`）；下列文件 hash 与 R6/`snapshot-25` 一致，仅 `simple_workflow.go`/`simple_task.go` 比旧稿行数多，是 SG2 批注已落盘所致。
- 本段范围：`SimpleTaskWorkflow` 中 `ExecuteActivity(...).Get(ctx, &result)` 之后（`simple_workflow.go:342`），到 `OrchestratorWorkflow` 常规 Simple 分支返回（`orchestrator_router.go:1124-1177`）。不含查询/后台保存（成稿 `s17`），不重复 `s13`/`s14` 已讲的 Activity 层返回。
- 行号只作阅读参考；最终行号由 `guide.py verify-targets` 从最终文件重算。本文件所有行号取自**尚未插入新批注**的当前树。

### 0.1 文件指纹（当前树，sha256sum 实测）

| 文件 | SHA-256 | 与 R6 |
|---|---|---|
| `go/orchestrator/internal/workflows/simple_workflow.go` | `ee58a60ba5d7150a262ab469fea0bdf0f5f7e17999ba42124a36babae08ae8a2` | 一致 |
| `go/orchestrator/internal/workflows/orchestrator_router.go` | `d8ba3b49835e8cad4a7644ff4cdf98fa91d069f005a6f4a2a7579a1c1d701189` | 一致 |
| `go/orchestrator/internal/activities/simple_task.go` | `61caa31fefab5c132b7598735c7ae274f5e0a19036c33aba9706c803e8029614` | 一致 |
| `go/orchestrator/internal/workflows/helpers.go` | `29f424bead1d5db45fe59f29bac0a24528dc71c037f658a6303704e1fdeeae72` | 未在差异文件内 |
| `go/orchestrator/internal/workflows/opts/opts.go` | `2be2d714fbdb69759470d5538b0b8f939bf77a6614694bddcf3c7d1f199e638b` | 未在差异文件内 |
| `go/orchestrator/internal/server/service.go` | `be0433af314b05b75c9cf50c0f6a216ab365eb3cfb46c5733751b720e8bb2d5d` | 一致（仅边界引用） |

## 1. 逐条证据

### 1.1 `simple_workflow.go` — `SimpleTaskWorkflow`（结果回来之后）

| ID | 行区间 | 语句 | 原文片段（≤120 字符） | 支持的结论 / 限定 |
|---|---|---|---|---|
| E-G6.001 | 329-342 | 赋值+等待 | `err := workflow.ExecuteActivity(ctx, activities.ExecuteSimpleTask, ...` / `}).Get(ctx, &result)` | 结果与 error 一次返回；等待的是 Temporal 历史里的 Activity 结果，不是 HTTP 连接。限定：该 `.Get` 已有批注 `simple.activity-call`，本段不重复。 |
| E-G6.002 | 344-359 | 条件+返回 | `logger.Error("Simple task execution failed", "error", err)` / `return TaskResult{ Success:false, ErrorMessage: err.Error() }, err` | Activity 重试耗尽后错误回到 Workflow：记日志、在 5s/1 次的 emitCtx 上发错误事件、返回 `Success:false` 与同一个 `err`。限定：Temporal 只按 `err` 判失败，返回值不会交给父流程。 |
| E-G6.003 | 361-401 | 条件+赋值 | `if result.Success {` / `persistOpts := ... 30 * time.Second ... MaximumAttempts: 3` / `_ = workflow.ExecuteActivity(persistCtx, activities.PersistAgentExecutionStandalone, ...).Get(ctx, nil)` | 执行记录写入受 `result.Success` 门控；本路线该字段恒真（E-G6.011），门不拦执行。限定：写入结果赋给 `_`，Workflow 不查错误，Activity 自己重试 3 次。 |
| E-G6.004 | 403-439 | 循环+赋值 | `for _, tool := range result.ToolExecutions {` / `_ = workflow.ExecuteActivity(persistCtx, activities.PersistToolExecutionStandalone, ...` | 工具执行记录逐条写，同样忽略错误。限定：仅在 `result.ToolExecutions` 非空时进入。 |
| E-G6.005 | 442-460 | 条件+赋值 | `if input.SessionID != "" {` / `_ = workflow.ExecuteActivity(dctx, activities.RecordQuery, ...` | 问答写入向量库：30s、3 次尝试，错误丢弃。限定：无 `SessionID` 不执行；`Answer` 取 `result.Response`，策略拒绝时是空串。 |
| E-G6.006 | 462-487 | 条件+调用 | `err = workflow.ExecuteActivity(ctx, constants.UpdateSessionResultActivity, ...` / `logger.Warn("Failed to update session with tokens", ...)` | 会话用量更新失败只记 Warn。限定：沿用 E-G6.001 的 `2m/2 次`；`err` 被覆盖后不再影响最终返回。 |
| E-G6.007 | 489-592 | 赋值+条件+调用 | `finalResult := result.Response` / `totalTokens += synthesis.TokensUsed` / `finalResult = synthesis.FinalResult` | 答案可被综合改写：仅建议工具含 `web_search` 或响应以 `{`/`[` 开头时触发；失败保留原答案。限定：本路线 `SuggestedTools` 为空（`isSimple` 要求不需要工具），只剩 JSON 前缀这一条。 |
| E-G6.008 | 609-633 | 条件+赋值 | `if input.UserID != "" && totalTokens > 0 {` / `inTok := totalTokens * 6 / 10` / `_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, ...` | 计费用量按 6:4 估算；`recCtx` 来自 `opts.TokenRecordActivityOptions()`（10s、1 次），错误丢弃。限定：`ExecuteSimpleTaskResult` 只有 `TokensUsed`，真实输入/输出拆分没有传上来（E-G6.011）。 |
| E-G6.009 | 686-731 | 赋值 | `meta := map[string]any{ "mode": "simple", "num_agents": 1 }` / `meta["cost_usd"] = cost` | `meta` 按条件写入 `tool_errors`、`screenshots`、`model`/`provider`、60/40 拆分与 `cost_usd`（费率 0.0000005）。限定：`cost_usd` 是粗估，但 service 层会优先采用（E-G6.016）。 |
| E-G6.010 | 733-738 | 返回 | `return TaskResult{ Result: finalResult, Success: true, TokensUsed: totalTokens, Metadata: meta }, nil` | 最终返回把 `Success` 第二次写死为 `true`；`Result` 可能为空串。限定：父流程/查询看到的就是这份值（E-G6.012、E-G6.016）。 |

### 1.2 `simple_task.go` — Activity 返回值（与 s13/s14 衔接）

| ID | 位置 | 语句 | 原文片段 | 支持的结论 / 限定 |
|---|---|---|---|---|
| E-G6.011 | `activities/simple_task.go:30-40、114-137` | 声明+条件+返回 | `type ExecuteSimpleTaskResult struct { ... TokensUsed int ... }` / `Success: false, Error: err.Error(), }, err` / `Success: true,` | 结果只有 `TokensUsed`，没有输入/输出拆分；`err != nil` 带 `Success:false`；成功分支把 `Success` 写死 `true`。限定：`agentResult.Success`/`Error` 不下传，策略拒绝也是空 `Response`+成功。 |

### 1.3 `orchestrator_router.go` — 父流程常规分支

| ID | 行区间 | 语句 | 原文片段 | 支持的结论 / 限定 |
|---|---|---|---|---|
| E-G6.012 | 1124-1177 | 条件+调用+等待+返回 | `case isSimple && !forceP2P:` / `childFuture := workflow.ExecuteChildWorkflow(childCtx, SimpleTaskWorkflow, input)` / `execErr := childFuture.Get(childCtx, &result)` / `return result, execErr` / `return result, nil` | 常规分支把 Simple 当子流程：取执行句柄→登记→`.Get`→注销。失败只回 error（`result` 零值）；成功原样上抛。限定：不做综合、不改写答案。 |
| E-G6.013 | 1167-1173 | 条件+返回 | `if execErr != nil {` / `controlHandler.EmitCancelledIfNeeded(ctx, execErr.Error())` / `return result, execErr` | 失败出口：先补发取消事件（若确为取消），补 `task_context`，再把 error 原样返回。限定：子流程自己构造的 `TaskResult{Success:false}` 不会传到这里。 |
| E-G6.014 | 264-291 | 条件+返回 | `if skipSynthesisVersion >= 1 && GetContextBool(input.Context, "skip_synthesis") {` / `if err := childFuture.Get(ctx, &result); err != nil {` / `return TaskResult{Success: false, ErrorMessage: err.Error()}, err` | 早路由（分解前）也调 SimpleTaskWorkflow，但不登记子执行，失败直接自造 `TaskResult{Success:false}` 返回。限定：不经过 E-G6.012 的登记与 `if execErr` 分支。 |
| E-G6.015 | `server/service.go:1058-1087` | 条件+赋值 | `case "simple":` / `workflowType = "SimpleTaskWorkflow"` / `wfFn = workflows.SimpleTaskWorkflow` | 显式 `workflow=simple`（或 `mode=simple`，见 997-1008）时 SimpleTaskWorkflow 是根流程。限定：根流程不经过父分支；本段只作边界声明。 |

### 1.4 共享 helper 与下游消费

| ID | 位置 | 语句 | 原文片段 | 支持的结论 / 限定 |
|---|---|---|---|---|
| E-G6.016 | `workflows/helpers.go:213-221` | 函数+赋值 | `func AddTaskContextToMetadata(result TaskResult, taskContext map[string]any) TaskResult {` / `result.Metadata["task_context"] = taskContext` | 父流程唯一改写点：`Metadata` 为 nil 先建 map；`taskContext` 非空才写。限定：失败路径同样调用，写进零值 `Metadata`。 |
| E-G6.017 | `server/service.go:1554-1561` | 条件+赋值 | `if cost, ok := result.Metadata["cost_usd"].(float64); ok {` / `taskExecution.TotalCostUSD = cost` | 完成状态优先用 meta 里的 `cost_usd` 写 `TotalCostUSD`，读不到才按 token 另算。限定：只说明该字段被消费，不展开计费。 |
| E-G6.018 | `workflows/opts/opts.go:19-27` | 返回 | `StartToCloseTimeout: 10 * time.Second,` / `RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}` | 用量记录的 activity 选项：10 秒、只试一次。限定：仅 `RecordTokenUsage` 使用这个 ctx。 |
| E-G6.019 | `workflows/types.go:62-68` | 声明 | `type TaskResult struct { Result string; Success bool; TokensUsed int; ErrorMessage string; Metadata map[string]any }` | 父/子共用同一结构；没有独立错误码字段。限定：失败时 `ErrorMessage` 与 `Result` 都是零值。 |

## 2. blocks 与双入口映射

`blocks.json` 是插入 `content/pages/02-simple-task.json` 的 `blocks` 数组片段：位置在 `s14`（当前 index 31）之后、`s17`（当前 index 32）之前，共 6 个块（1 个 `h2` + 5 个 `step`）。

| 步骤 id | 标题 | note_target | code_target | 代码落点（当前树） |
|---|---|---|---|---|
| `result-error` | 两次都失败后，Workflow 这一层返回什么 | `simple.workflow-error-return`（新增批注） | `simple.workflow-error-return`（新增） | `simple_workflow.go:355` `return TaskResult{`（多行返回） |
| `result-persist` | 没有 error 时，执行记录什么时候写 | `simple.persist-gate`（新增批注） | `simple.persist-gate`（已有） | `simple_workflow.go:363` `if result.Success {` |
| `result-usage` | 计费用量怎么算，为什么是估算 | `simple.token-record`（新增批注） | `simple.token-record`（新增） | `simple_workflow.go:614` `inTok := totalTokens * 6 / 10` |
| `result-return` | 最后交出去的 TaskResult 里有什么 | `simple.final-return`（新增批注） | `simple.final-return`（已有） | `simple_workflow.go:733` `return TaskResult{` |
| `result-parent` | 父流程的常规分支怎样把结果交出去 | `router.simple-result-return`（新增批注） | `simple.parent-result`（新增，wait） | `orchestrator_router.go:1160` `childFuture.Get(...)`（`wait_token` 解析到 `.Get`） |

## 3. 锚点状态（含缺口）

**已实测可解析（`guide.py locate --strict`，输出 `targets.locate.json`）**

- `simple.workflow-error-return` → `simple_workflow.go:355`，kind=`return`，strict 唯一。
- `simple.token-record` → `simple_workflow.go:614`，kind=`assign`，strict 唯一。
- `simple.parent-result` → `orchestrator_router.go:1160`，kind=`wait`，`wait_token.name=Get`；片段含 `RegisterChildWorkflow`/`UnregisterChildWorkflow` 两行上下文，用来把 swarm 早路由的同名 `.Get`（335 行）排除。
- 复用目标 `simple.persist-gate` → 363 行，`simple.final-return` → 733 行（官方 `targets.json` 严格校验通过，161/161）。

**批注插入点（`annotate.py plan` 预演，未应用）**

| note_id | 文件 | 插入行（预演） | 说明 |
|---|---|---|---|
| `simple.workflow-error-return` | `simple_workflow.go` | 345（`logger.Error("Simple task execution failed", ...)` 上方） | 唯一行；首行解释失败分支。 |
| `simple.persist-gate` | `simple_workflow.go` | 365（`if result.Success {` 上方） | 唯一行；与代码目标相邻。 |
| `simple.token-record` | `simple_workflow.go` | 618（`inTok := ...` 上方） | 唯一行。 |
| `simple.final-return` | `simple_workflow.go` | 734（`cost := ...` 上方） | 唯一行；批注在 return 前 5 行，首行明确指向紧随的 return。 |
| `router.simple-result-return` | `orchestrator_router.go` | 1130（`// Keep simple path lightweight as a child for isolation ...` 上方） | 唯一行；但距 `.Get`（1160）约 30 行。 |

**缺口 1：父流程批注无紧邻唯一锚点。** `execErr := childFuture.Get(childCtx, &result)` 在 `OrchestratorWorkflow` 内出现 2 次（335 swarm、1160 simple）；`return result, execErr` 出现 2 次（584 research、1172 simple）；`RegisterChildWorkflow(childExec.ID)` 2 次（320、1159）。`annotate.py plan` 实测报 `ANCHOR_AMBIGUOUS`（候选 320/1159、335/1160）。因此批注只能落在分支内唯一行（隔离说明注释，1130），不能贴在 `.Get` 正上方。这是本批唯一未消除的“远处批注”缺口；若主代理要求零距离，需要 F 组在 `.Get` 上下增加可唯一定位的上下文行（属改源码，本任务不做）。

**缺口 2：父流程成功返回无唯一代码锚点。** `return result, nil` 在文件内 7 次、`result = AddTaskContextToMetadata(...)` 13 次，不能作目标；`simple.parent-result` 用失败分支的 `if execErr != nil` 作为可唯一定位的块（kind=`condition` 备选，落在 1167），成功返回只在正文与 after 中讲。当前 fragment 选择 wait 型，落点 1160，是为了满足“讲等待就定位 `.Get`”。

## 4. 合并说明（供主代理）

1. **blocks**：把 `blocks.json` 的 6 个块插入 `content/pages/02-simple-task.json`，位置在 `s14` 之后、`s17` 之前；步骤 id 不与现有 id 冲突。
2. **批注**：按 `notes.fragment.json` 的 5 个 `insert_note` op 串行应用（先 plan 预演，再 apply）；应用后重跑 `verify-targets --strict` 与 `build`。
3. **targets**：把 `targets.fragment.json` 的 3 条并入 `content/targets.json`；`simple.persist-gate` / `simple.final-return` 已存在，不重复添加。
4. **notes 映射**：在 `content/notes.json` 追加 5 条（路径 + note_id + target_id）：
   `simple.workflow-error-return→simple.workflow-error-return`、`simple.persist-gate→simple.persist-gate`、`simple.token-record→simple.token-record`、`simple.final-return→simple.final-return`、`router.simple-result-return→simple.parent-result`。
5. **构建会失败直到 2-4 完成**：`blocks.json` 引用的 5 个 note_id 尚未在源码中出现，`pages.py` 会报 `INVALID_STEP`；这是预期顺序，不是页面错误。

## 5. 未解决项与限定

- **父流程批注距离**：见 §3 缺口 1；当前方案是已知折中，未伪称紧邻。
- **父流程成功出口**：无唯一代码锚点，只在正文/after 讲，未做双入口。
- **综合触发**：本路线 `SuggestedTools` 为空，只有 JSON 前缀会触发；若 `skip_synthesis` 打开则走早路由，不在本段。
- **策略拒绝的可见性**：`Response` 为空仍写 `COMPLETED` 记录（E-G6.003/E-G6.011）；本段只点一句，未展开到查询页。
- **计费**：只核到 service 层“优先用 meta 的 cost_usd”；`RecordTokenUsage` 落库后的账单聚合未逐行读。
- **行号漂移**：本文件行号取自未插入新批注的当前树；批注应用后由 `guide.py` 重算，旧行号不得复用。
- **未写入共享产物**：本次只写 `_work/tasks/G.return6/1/`；未改源码、`content/`、`notes.json`、`targets.json`，未执行任何 Git 写操作。
