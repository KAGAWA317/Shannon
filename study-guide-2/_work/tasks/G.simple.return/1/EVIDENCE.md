# EVIDENCE — G.simple.return（普通任务样板：结果回传段）

## 0. 快照与边界

- 仓库根：`D:/F/ZedProjects/Shannon`；分支 `study/reading-guide`；HEAD `cf77a039fd4c518fc33950b223c6e4b4c070d99c`。
- 冻结输入：`study-guide-2/_work/reports/P5b-recovery/snapshot-25.json`（`at=2026-12-13T00:58:56+08:00`，`counts.sample_steps=25`，`counts.source_files=40`）。本文件所有 hash 均与该快照逐项比对。
- 本段范围：`SimpleTaskWorkflow` 的 `ExecuteActivity(...).Get` 之后，到 `OrchestratorWorkflow` 常规 Simple 分支把结果返回为止。**不含**查询/后台保存（成稿 `s17` 已覆盖）。
- 行号只作阅读参考；最终行号由 `guide.py verify-targets` 从最终文件重算。

### 0.1 文件指纹

| 文件 | SHA-256（当前树） | 与 snapshot-25 |
|---|---|---|
| `go/orchestrator/internal/workflows/simple_workflow.go` | `ee58a60ba5d7150a262ab469fea0bdf0f5f7e17999ba42124a36babae08ae8a2` | 一致 |
| `go/orchestrator/internal/workflows/orchestrator_router.go` | `d8ba3b49835e8cad4a7644ff4cdf98fa91d069f005a6f4a2a7579a1c1d701189` | 一致 |
| `go/orchestrator/internal/activities/simple_task.go` | `61caa31fefab5c132b7598735c7ae274f5e0a19036c33aba9706c803e8029614` | 一致 |
| `go/orchestrator/internal/activities/agent.go` | `2ea024068d689d9c07d9d7a5213bc4213bdfdba3aedc9803749657d86f60d42f` | 一致 |
| `go/orchestrator/internal/server/service.go` | `be0433af314b05b75c9cf50c0f6a216ab365eb3cfb46c5733751b720e8bb2d5d` | 一致（仅边界） |
| `python/llm-service/llm_service/api/agent.py` | `ecd01fd3848a2420453ff6c11cadfaab928b4b5b0df290b29e16a23dba88e4c0` | 一致 |
| `rust/agent-core/src/llm_client.rs` | `7e12cfb8e4b76a315719cd036385e6e21779f968a14b3121d8501a2f94634ee0` | 一致 |
| `rust/agent-core/src/grpc_server.rs` | `46b28c9a26718aebe5762fcd1feca501df449e0d9967ac71a3e067762e2e2d72` | 一致 |
| `go/orchestrator/internal/workflows/helpers.go` | `29f424bead1d5db45fe59f29bac0a24528dc71c037f658a6303704e1fdeeae72` | 不在 40 个差异文件内（未改动文件） |
| `go/orchestrator/internal/workflows/types.go` | `2d024e80f28c730797b50b063c1780cabbe92848bafb46863fde4e5dd431d9cf` | 同上 |

## 1. 逐条证据

### 1.1 `go/orchestrator/internal/workflows/simple_workflow.go` — `SimpleTaskWorkflow`

| ID | 行区间 | 语句 | 原文片段（≤120 字符） | 支持的结论 / 限定 |
|---|---|---|---|---|
| E-001 | 86-92 | 赋值 | `activityOptions := workflow.ActivityOptions{` … `ctx = workflow.WithActivityOptions(ctx, activityOptions)` | 后续 activity 共用 `StartToCloseTimeout: 2m`、`MaximumAttempts: 2`。限定：只对用这个 `ctx` 发起的 activity 生效；`emitCtx`、`persistCtx`、`dctx`、`recCtx` 各自另设。 |
| E-002 | 329-342 | 调用+等待 | `err := workflow.ExecuteActivity(ctx, activities.ExecuteSimpleTask, ...` / `}).Get(ctx, &result)` | 发起与等待是同一条语句；`err` 与 `result` 一起返回。限定：等待的是 Temporal 记下的 activity 结果，不是 HTTP 连接（已有 note `simple.activity-call`）。 |
| E-003 | 344-359 | 条件+返回 | `if err != nil {` / `return TaskResult{ Success:false, ErrorMessage: err.Error() }, err` | `error` 非 nil 时：记日志、发一条错误事件（348-354，`emitCtx` 5s/1 次）、返回 `TaskResult{Success:false}` 与同一个 `err`。限定：Temporal 只按 `err` 判失败，返回值本身不会到达调用方。 |
| E-004 | 361-363 | 条件 | `if result.Success {` | 只有 `result.Success` 为真才写 agent/工具执行记录。限定：`err == nil` 时该字段恒为 `true`（见 E-006/E-007 与 E-014），所以本路线这个判断不会拦下执行。 |
| E-005 | 363-401 | 调用（blank assign） | `_ = workflow.ExecuteActivity(persistCtx, activities.PersistAgentExecutionStandalone, ...` | agent 执行记录的写入：`30s`、3 次尝试（364-369），结果赋给 `_`。限定：写失败只由 activity 自身重试，workflow 不感知。 |
| E-006 | 426-438 | 调用（blank assign） | `_ = workflow.ExecuteActivity(persistCtx, activities.PersistToolExecutionStandalone, ...` | 工具执行记录逐条写入，同样 `_ =`。限定：仅在 `result.ToolExecutions` 非空时进入。 |
| E-007 | 444-460 | 条件+调用 | `if input.SessionID != "" {` / `_ = workflow.ExecuteActivity(dctx, activities.RecordQuery, ...` | 向量库记录：`30s`、3 次尝试（445），错误丢弃。限定：无 `SessionID` 时不执行。 |
| E-008 | 464-487 | 条件+调用 | `err = workflow.ExecuteActivity(ctx, constants.UpdateSessionResultActivity, ...` | 会话 token 更新沿用 E-001 的 `2m/2 次`；失败只 `logger.Warn`（476-481）。限定：`err` 被覆盖后未清零，但后续只在 574 重新赋值、函数最终 `return ..., nil`，不改变结果。 |
| E-009 | 491-518, 529-592 | 赋值/条件/调用 | `finalResult := result.Response` / `if strings.HasPrefix(trimmed, "{") ...` / `finalResult = synthesis.FinalResult` | 结果可被二次改写：本路线 `SuggestedTools` 为空（1146-1149 只在有工具时赋值，且 `isSimple` 要求不需要工具），只有「响应以 `{` 或 `[` 开头」会触发综合；综合成功则替换答案并累加 token，失败保留原答案（585-591）。 |
| E-010 | 609-633 | 条件+调用 | `inTok := totalTokens * 6 / 10` / `_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, ...` | 计费用量按 60/40 估算输入/输出；`opts.WithTokenRecordOptions` 给的是 `10s`、`MaximumAttempts: 1`；错误丢弃。限定：activity 结果里其实有 `InputTokens`/`OutputTokens`，但 `ExecuteSimpleTaskResult` 未携带（E-007 见 `simple_task.go`）。 |
| E-011 | 641-643 | 条件+返回 | `if err := controlHandler.CheckPausePoint(ctx, "pre_completion"); err != nil {` | 完成前再查一次暂停/取消，命中则返回 `TaskResult{Success:false}` 与 err。限定：这是第四处暂停点（pre_memory/pre_execution/pre_synthesis/pre_completion）。 |
| E-012 | 652-684 | 条件+调用 | `if finalResult != "" {` / `EventType: activities.StreamEventLLMOutput` / `StreamEventWorkflowCompleted` | 最终答案事件只在 `finalResult` 非空时发；完成事件无条件发。三处都是 `_ = ...Get`（`emitCtx` 5s/1 次）。限定：事件丢失不影响返回值。 |
| E-013 | 686-731 | 赋值 | `meta := map[string]any{ "mode": "simple", "num_agents": 1 }` … `cost := float64(totalTokens) * 0.0000005` | `meta` 依次写入 mode/num_agents、tool_errors、screenshots（版本闸门）、model/provider、60/40 拆分与粗估 `cost_usd`。限定：`cost_usd` 注释自述为粗略估算，service 层会用聚合值覆盖（见 E-024）。 |
| E-014 | 733-738 | 返回 | `return TaskResult{ Result: finalResult, Success: true, TokensUsed: totalTokens, Metadata: meta }, nil` | 最终返回值把 `Success` 第二次写死为 `true`；`Result` 可能为空字符串或任意文本。限定：该字段不被查询状态映射使用（grep `service.go` 无读取点）。 |

### 1.2 类型与活动返回值

| ID | 位置 | 语句 | 原文片段 | 支持的结论 / 限定 |
|---|---|---|---|---|
| E-015 | `go/orchestrator/internal/workflows/types.go:62-68` `TaskResult` | 声明 | `type TaskResult struct { Result string; Success bool; TokensUsed int; ErrorMessage string; Metadata map[string]any }` | 父流程与子流程共用同一结构，字段一一对应；没有单独的 error code 字段。 |
| E-016 | `go/orchestrator/internal/activities/simple_task.go:112-137` `ExecuteSimpleTask` | 条件+返回 | `if err != nil { ... Success: false, Error: err.Error() }, err` / `return ExecuteSimpleTaskResult{ ... Success: true, ... }, nil` | 两条返回：error 路径带 `Success:false`+err；成功路径 `Success` 写死 `true`，`agentResult.Success/Error` 未下传。限定：`Response` 直接取 `agentResult.Response`，策略拒绝时为空串。 |

### 1.3 `go/orchestrator/internal/workflows/orchestrator_router.go` — 常规 Simple 分支

| ID | 行区间 | 语句 | 原文片段 | 支持的结论 / 限定 |
|---|---|---|---|---|
| E-017 | 1151-1159 | 调用 | `childCtx := workflow.WithChildOptions(...)` / `childFuture := workflow.ExecuteChildWorkflow(childCtx, SimpleTaskWorkflow, input)` / `controlHandler.RegisterChildWorkflow(childExec.ID)` | 常规分支把 Simple 作为**子 workflow** 启动，先取执行句柄再注册，便于暂停/取消转发。限定：早路由（266-291）不做注册，行为不同（已有 note `orch2.router.skip-synthesis-route`）。 |
| E-018 | 1160-1173 | 等待+条件+返回 | `execErr := childFuture.Get(childCtx, &result)` / `if execErr != nil {` / `result = AddTaskContextToMetadata(result, input.Context)` / `return result, execErr` | 失败时 Temporal 只交回 error，`result` 保持零值；父流程补 `task_context` 后原样返回，`ErrorMessage` 为空。限定：子流程自己返回的 `TaskResult{Success:false}` 不会传到父流程。 |
| E-019 | 1174-1177 | 返回 | `result = AddTaskContextToMetadata(result, input.Context)` / `return result, nil` | 成功时子流程的 `Result`/`Success`/`TokensUsed`/`Metadata` 原样成为父流程返回值，只多一个 `task_context`。限定：常规分支不做综合、不改写答案。 |

### 1.4 共享 helper 与边界

| ID | 位置 | 语句 | 原文片段 | 支持的结论 / 限定 |
|---|---|---|---|---|
| E-020 | `go/orchestrator/internal/workflows/helpers.go:213-221` `AddTaskContextToMetadata` | 函数+赋值 | `func AddTaskContextToMetadata(result TaskResult, taskContext map[string]any) TaskResult {` / `result.Metadata["task_context"] = taskContext` | 父流程对子流程返回值的唯一改写点；`Metadata` 为 nil 时先建 map。限定：被多条路线共用，改动影响所有子结果上抛路径。 |
| E-021 | `go/orchestrator/internal/activities/agent.go:940-996` `executeAgentCore` | 条件+返回 | `if !decision.Allow {` … `return AgentExecutionResult{ ... Success: false, Error: fmt.Sprintf("denied by policy: %s", decision.Reason) }, nil` | 策略拒绝返回 `Success:false` 且 **error 为 nil**（994 行注释说明是刻意选择）。限定：仅在策略引擎启用且 `enforce` 模式下；dry-run 放行。 |
| E-022 | `rust/agent-core/src/llm_client.rs:246-257` `query_agent` | 条件+返回 | `if !response.status().is_success() { ... return Err(AgentError::HttpError { ... })` | Python 返回非 2xx 时 Rust 产出 `Err`，经 `execute_task` 映射为 gRPC 状态，Go 侧 `runUnary` 返回 error（`agent.go:1931-1938`）。限定：这是 error 路径，不是 `Success:false`。 |
| E-023 | `rust/agent-core/src/llm_client.rs:269-283`；`python/llm-service/llm_service/api/agent.py:2138/3035/3086` | 条件+返回 | `if !agent_response.success { ... response: format!("Error response for: {}", query)`；`return AgentResponse( success=True,` | Rust 有一条「200 + `success:false` → Ok + `Error response for: …`、用量全 0」的防御分支；当前 Python 三处返回全部 `success=True`，该分支今天走不到。限定：只有 Python 改成 `success:false` 才会触发。 |
| E-024 | `go/orchestrator/internal/server/service.go:1375-1385、1470-1482、2131-2137` `GetTaskStatus` | 条件+调用+返回 | `resultErr = we.Get(ctx, &result)` / `Result: &result.Result` / `ErrorMessage: &result.ErrorMessage` / `Result: result.Result` | 边界说明：查询接口只在 COMPLETED 时读 workflow 返回值，写进 `task_executions.result` 与响应 `Result`；`GetTaskStatusResponse` 构造未设置 `error_message`。限定：本段不展开（成稿 `s17` 负责），此处只用于判断「失败原因是否可见」。 |

## 2. 结论（与证据对应）

1. **error 只有一条出口**：`err != nil` → 发错误事件 → `TaskResult{Success:false, ErrorMessage}` + 同一个 `err`（E-003）；Temporal 只看 `err`，返回值丢弃。
2. **`Success` 两次写死**：activity 成功分支写 `true`（E-016），workflow 末尾再写 `true`（E-014）；`if result.Success` 在本路线恒真（E-004）。
3. **业务失败只剩两种可见形态**：非 2xx/连接失败/策略引擎报错 → error（E-022）；策略拒绝 → `Success:false, error nil`，被 activity 改成成功、`Response` 为空（E-021+E-016）。Rust 的 `Error response for:` 分支是防御路径（E-023）。
4. **用量是估算值**：`totalTokens` 来自 activity，综合时累加（E-009）；计费与 meta 都按 60/40 拆（E-010/E-013），真实拆分没有跨过 `ExecuteSimpleTaskResult`（E-016）。
5. **返回前的写操作都不影响成败**：agent/工具执行记录（E-005/E-006）、向量库（E-007）、会话（E-008）、计费（E-010）、事件（E-012）全部 `_ =` 或只 Warn；重试次数分别为 3/3/3/2/1/1。
6. **父层只做一次 metadata 合并**：失败时 `result` 为零值、错误在 error 里（E-018）；成功时字段原样上抛（E-019），唯一改写是 `AddTaskContextToMetadata`（E-020）。

## 3. 缺口与限定

- **父流程 `.Get` 无唯一锚点**：`execErr := childFuture.Get(childCtx, &result)` 在 `orchestrator_router.go` 出现 3 次（335/1160/1399），`parent_condition` 不参与定位（`tools/README.md:120`），`verify-targets` 报 `AMBIGUOUS`。本稿因此把父层消费的批注/目标放在唯一可锚定的 `AddTaskContextToMetadata`（E-020），正文仍讲 1160-1177 的行为。若主代理要求双入口必须落在 `.Get`，需要另加独特上下文行（本任务不改源码）。
- **最终 return 的批注位置**：`return TaskResult{` 在函数内出现 6 次，无法作为批注锚点；草案把 note 放在唯一可锚定的 `if totalTokens > 0 {`（718），与 return（733）相距 15 行，note 首行明确指向「最后 return」。
- **综合触发**：本路线 `SuggestedTools` 为空，只有 JSON 前缀触发综合（E-009）；`skip_synthesis` 会让 workflow 走早路由（266-291），不在常规分支内。
- **策略拒绝的后续**：`ExecuteSimpleTask` 返回空 `Response` 后，`RecordQuery` 仍会以空答案写向量库（E-007），本稿未把这一点写进正文，避免与「记忆写入」段重复。
- **失败原因可见性**：查询响应 `error_message` 未赋值（E-024），DB `error_message` 在 FAILED 时来自零值 `result`；本稿只在父层一步的 after 里点一句，未展开到网关。
- **未核实**：`RecordTokenUsage` 下游如何用 60/40 计费（`internal/activities` 之外的计费实现）未逐行读；`pricing` 模块的费率未核对，正文只说「估算值会传下去」。
- **行号漂移**：本文件行号取自当前树（hash 与 snapshot 一致）；一旦批注落盘，行号会变，最终以 `guide.py` 重算为准。

## 4. 合并说明（供主代理）

- **插入位置**：`content/pages/02-simple-task.json` 的 `blocks` 中，紧跟 `s14`（index 31）之后、`s17`（index 32）之前插入 `blocks.json` 的 7 个块（1 个 `h2` + 5 个 `step` + 1 个 `table`）。
- **步骤 id**：`result-gates`、`result-side-effects`、`result-usage`、`result-return`、`result-parent`（不与现有 `s1`–`s18` 及语义 id 冲突）。
- **双入口**：5 步都需要新批注；`result-gates` 与 `result-return` 复用已有 target（`simple.persist-gate`、`simple.final-return`），其余 3 个 target 为新增草案。详见 `notes.fragment.json` / `targets.fragment.json`。
- **未改正式文件**：本目录之外零写入；`content/`、源码、`notes.json`、`targets.json` 均未动。
