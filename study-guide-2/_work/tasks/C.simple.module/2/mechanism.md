# Simple Task 执行段：一次请求从 workflow 走到 agent-core 再走回来

范围：`internal/workflows/simple_workflow.go` 的 `SimpleTaskWorkflow`、`internal/activities/simple_task.go` 的 `ExecuteSimpleTask`、`internal/registry/registry.go` 的 `RegisterActivities`、`internal/activities/agent.go` 的 `executeAgentCore` 与 `ExecuteAgentWithForcedTools`。

阅读顺序按「谁决定 → 谁执行 → 结果去哪」组织。文中提到的每个判断都能在 `anchors.json` 的对应条目上停下来核对。

---

## 一、谁决定：SimpleTaskWorkflow 决定发一个 activity、带哪些字段

### 1.1 它是被谁拉起来的，以及事件发到哪条流

`SimpleTaskWorkflow` 不是入口。`OrchestratorWorkflow` 在 `isSimple && !forceP2P` 分支里用 `workflow.ExecuteChildWorkflow(childCtx, SimpleTaskWorkflow, input)` 把它作为子 workflow 启动，并在启动前做了一件事：如果 `decomp.Subtasks[0].SuggestedTools` 非空，就用第一个子任务的 `SuggestedTools` 与 `ToolParameters` 覆盖 `input` 的同名字段（`orchestrator_router.go`）。其余字段原样透传。

进入函数后第一件事是算 `workflowID`：

```go
workflowID := input.ParentWorkflowID
if workflowID == "" {
    workflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
}
```

作为子 workflow 运行时，`ParentWorkflowID` 由父层填好，所以后面所有 `EmitTaskUpdate` 都发到父 workflow 的事件流上；只有独立运行时才退回自己的执行 ID。读者如果把这里的 `workflowID` 当成「本 workflow 的 ID」，会找不到 SSE 事件对应的是哪个任务。

### 1.2 输入字段的真实来源

`ExecuteSimpleTaskInput` 的九个字段不是同一来源，逐个看：

| 字段 | 来源 | 需要注意的条件 |
|---|---|---|
| `Query` / `UserID` / `SessionID` | `TaskInput` 原样 | `UserID` 只用于 `user_id` 注入和 token 记账 |
| `Context` | `input.Context`，workflow 自己会往里加键 | 记忆命中时加 `agent_memory`；压缩产出摘要时加 `context_summary` |
| `SessionCtx` | `TaskInput.SessionCtx` | 由 `server/service.go` 在提交时用 `sess.Context` 填入，workflow 全程不改它 |
| `History` | `historyForAgent` | 由 `convertHistoryForAgent(input.History)` 生成，每条是 `"role: content"`，content 里的换行被转义成字面 `\n`；压缩分支可能先用 `shapeHistory` 重排过 `input.History` |
| `SuggestedTools` / `ToolParameters` | `input` 原样 | 值可能已在路由层被 `decomp.Subtasks[0]` 覆盖 |
| `ParentWorkflowID` | 上面算出的 `workflowID` | 不是 `input.ParentWorkflowID` 的原值，空值已被替换 |
| `PersonaID` | 从未赋值 | 结构体有这个字段，但 `SimpleTaskWorkflow` 不设置，恒为空串 |

`ExecuteSimpleTaskInput` 没有 `TenantID` 字段。租户信息只用于 workflow 里的记忆检索（`FetchHierarchicalMemory` / `FetchSessionMemory`）和向量写入（`RecordQuery` 的 metadata），到 agent activity 这一层已经不存在。

### 1.3 发起与等待

核心只有一处：

```go
err := workflow.ExecuteActivity(ctx, activities.ExecuteSimpleTask, activities.ExecuteSimpleTaskInput{...}).Get(ctx, &result)
```

第一个参数传的是函数值 `activities.ExecuteSimpleTask`，不是字符串。`.Get(ctx, &result)` 是整条 simple 链路唯一的同步等待点：workflow 在这里阻塞，直到 activity 成功返回、失败、或重试耗尽。等待期间它不做别的事；后面的持久化、向量写入、token 记账全部发生在这行之后。

这一行用的 `ctx` 在函数前部被 `workflow.WithActivityOptions` 挂上了 `StartToCloseTimeout: 2 * time.Minute`、`MaximumAttempts: 2`。同一份选项也被记忆检索、压缩、合成、session 更新继承。事件发送用的是另一个 `emitCtx`（5 秒、1 次尝试），所以事件发不出去不会拖住主调用。

### 1.4 activity 返回之后先看什么

```go
if err != nil { ... return TaskResult{Success: false, ErrorMessage: err.Error()}, err }
```

这条分支只处理 activity 级失败：超时、重试耗尽、activity panic 被 Temporal 转成 error。此时先发一条 `StreamEventErrorOccurred` 事件，再把同一个 `err` 往上抛。注意 `ExecuteSimpleTaskResult` 里的 `Success` 在这条路径上根本不会被读到——Temporal 只把 error 交给 `.Get`。

`err == nil` 之后才看 `result.Success`，而它只决定一件事：要不要写持久化记录。

---

## 二、谁执行：ExecuteSimpleTask 合并两份 context，然后二选一

### 2.1 context 合并顺序：SessionCtx 覆盖 Context

```go
mergedContext := make(map[string]any)
maps.Copy(mergedContext, input.Context)
maps.Copy(mergedContext, input.SessionCtx)
```

先拷 `input.Context`，再拷 `input.SessionCtx`。`maps.Copy` 对同名 key 是直接赋值，所以**同名键最终取 `SessionCtx` 的值**。`agent_memory` 与 `context_summary` 只写在 `Context` 里，正常情况下会保留；如果 `SessionCtx` 里恰好也有这两个键，workflow 刚注入的记忆会被 session 里的旧值盖掉。

### 2.2 user_id 注入有两个条件

```go
if input.UserID != "" {
    if _, exists := mergedContext["user_id"]; !exists {
        mergedContext["user_id"] = input.UserID
    }
}
```

第一层：`UserID` 为空就完全不注入。第二层：合并后的 context 里已经有 `user_id` 就不覆盖。也就是说，调用方在 `Context` 或 `SessionCtx` 里预置的 `user_id` 优先于 activity 入参。下游 Python 工具（如 `session_file`）做审计时读的是这个值，所以「谁写的 user_id」会直接影响审计归属。

### 2.3 组装 agent 输入

`AgentExecutionInput` 由 `mergedContext` 与其余字段拼成，其中两个值是硬编码：`AgentID: "simple-agent"`、`Mode: "simple"`。同一个 workflow 里所有 simple 任务在 agent 维度上同名；按 `AgentID` 聚合的下游会把它们合成一条。

### 2.4 分支条件：两个 len 都大于 0 才走强制工具

```go
if len(agentInput.ToolParameters) > 0 && len(agentInput.SuggestedTools) > 0 {
    agentResult, err = ExecuteAgentWithForcedTools(ctx, agentInput)
} else {
    agentResult, err = executeAgentCore(ctx, agentInput, logger)
}
```

这是 `&&`，不是 `||`。只传 `ToolParameters` 不传 `SuggestedTools`，或者反过来，都不会报错：代码静默走 `executeAgentCore`，参数不会被强制使用。路由层覆盖字段时也是先判断 `SuggestedTools` 非空才同时赋 `ToolParameters`，两边条件刚好对齐，但 activity 这一层并不信任上游，仍然自己再判一次。

两条分支都是**进程内函数调用**，不是 `workflow.ExecuteActivity`。它们返回的 error 不会变成一次独立的 Temporal activity 失败，只会被本函数处理成返回值。

### 2.5 错误返回：Success:false 与 error 同时出现

```go
if err != nil {
    return ExecuteSimpleTaskResult{Success: false, Error: err.Error()}, err
}
```

这里同时给了 `Success: false` 的结构体和非 nil 的 error。实际效果由 Temporal 决定：activity 返回非 nil error 即记为失败，workflow 的 `.Get` 只拿到 error，结构体被丢弃。所以这个 `Success: false` 对 simple 路径的调用方不可见，真正传出去的是 `err`。

### 2.6 成功返回：Success:true 是无条件写的

```go
return ExecuteSimpleTaskResult{
    Response: agentResult.Response,
    ...
    Success:  true,
    ...
}, nil
```

走到函数末尾只有一个前提：`err == nil`。这里**不检查 `agentResult.Success`**，也**不填 `Error` 字段**。后果是：`executeAgentCore` 内部那些「返回 `Success:false` 但 error 为 nil」的路径（策略拒绝、流式收流后 success=false、forced 路径 HTTP 4xx），到这一层全部变成 `Success:true`、`Error:""`。workflow 随后据此写一条 `State:"COMPLETED"`、`Error:""` 的执行记录，而 `Response` 可能是空的。

---

## 三、下钻：executeAgentCore 与 ExecuteAgentWithForcedTools 是什么关系

### 3.1 兄弟关系，不是父子

`executeAgentCore` 是 `ExecuteAgent` 与 `ExecuteSimpleTask` 共用的进程内执行函数：策略检查 → 组装工具白名单 → 填 gRPC 请求 → 选流式或 unary。它**从不调用** `ExecuteAgentWithForcedTools`。

`ExecuteAgentWithForcedTools` 是另一条独立实现：不经过 agent-core gRPC，直接向 `LLM_SERVICE_URL/agent/query` POST 一个 `forced_tool_calls` 载荷。它只在两种情况下回落到 `executeAgentCore`：

1. `len(input.ToolParameters) == 0`（理论上进不来，但函数自己再判一次）；
2. `validateForcedToolParams(toolName, cleanParams)` 失败——此时先把 `input.ToolParameters = nil` 再调 core，避免 core 里再次进入参数注入分支。

`ExecuteAgent` 这个 activity 自己也有一份完全相同的双非空判断，命中就转给 `ExecuteAgentWithForcedTools`。这份重复是为了让「别的 workflow 直接调 `ExecuteAgent`」时行为一致；simple 路径已经在 `ExecuteSimpleTask` 里选过一次。

### 3.2 工具白名单怎么来

```go
var allowedByRole []string
if len(input.SuggestedTools) > 0 {
    allowedByRole = input.SuggestedTools
} else if disableDefaultTools { allowedByRole = []string{} }
else { allowedByRole = []string{"python_executor"} }
```

`DISABLE_DEFAULT_TOOLS` 缺省为 0，所以「没有建议工具」会被翻译成「给一个 `python_executor`」。注释写明了动机：防止模型把 `<tool_call>` 当纯文本输出而不真正执行。代价是这个集合非空，而集合非空会关掉流式（见下一节）。随后还有两条补充规则：有 `web_fetch` 没 `web_search` 就补 `web_search`；research context 下有 `web_search` 没 fetch 就补 `web_fetch`、`web_subpage_fetch`。

### 3.3 流式与 unary 的选择条件

```go
useStreaming := getenvInt("ENABLE_AGENT_STREAMING", 1) > 0
if len(allowedByRole) > 0 || len(selectedToolCalls) > 0 || len(input.ToolParameters) > 0 {
    useStreaming = false
}
```

默认是开（缺省 1），但三个 `len` 任一非空就强制关：

- `allowedByRole`：有工具白名单；
- `selectedToolCalls`：`/tools/select` 选出了具体调用。它只在 `!disableToolSelectRole && !isResearch && len(SuggestedTools) > 0 && len(allowedByRole) > 0 && len(ToolParameters) == 0` 且 `ENABLE_TOOL_SELECTION` 开启时才会被填充；
- `input.ToolParameters`：带预构造参数。

simple 任务通常带 `SuggestedTools`，所以实际几乎总走 unary。读者看到「这个任务没有流式输出」，应先查这三个 len，而不是查网络或前端。

### 3.4 流式失败后的真实回退边界

```go
if useStreaming {
    if res, serr := runStreaming(); serr == nil {
        return res, nil
    } else {
        logger.Warn("Streaming execution failed, falling back to unary ExecuteTask", zap.Error(serr))
    }
}
return runUnary()
```

能触发回退的只有一件事：`useStreaming` 为真，且 `runStreaming()` 返回了非 nil error。`runStreaming` 内部只有两处返回 error——`StreamExecuteTask` 建流失败，和收流过程中的传输错误。**收流正常结束后它返回的是 `nil` error**，即使内部的 `success` 已经被置为 false、`Error` 字段固定写成空串。也就是说：

- 流式建流失败 → 会再发一次 unary 请求；
- 流式收到一半断开 → 会再发一次 unary 请求（此前已推给前端的 partial 内容不会撤回）；
- 流式正常结束但业务失败（`Success:false`）→ **不会**重发，直接返回这个失败结果；
- `useStreaming` 为假（带工具）→ 根本不会尝试流式，直接 unary，也谈不上回退。

forced 路径完全没有流式分支，它是一次 HTTP POST；非 2xx 时返回 `Success:false` + `Error` 文本，error 为 nil。这是刻意的：返回 error 会触发 Temporal 重试，而 4xx 重试没有意义。代价是上层只能从 `result.Error` 看原因，而 `ExecuteSimpleTask` 会把它改写成 `Success:true`。

---

## 四、结果去哪：三种失败形态与四类写入

### 4.1 error 与 Success:false 的区别

| 路径 | activity 返回的 error | `result.Success` | workflow 看到什么 |
|---|---|---|---|
| activity 超时 / 重试耗尽 / panic | 非 nil | 不返回结构体 | `.Get` 得到 err，走 `TaskResult{Success:false}` 分支 |
| 策略拒绝（`executeAgentCore`） | nil | false | `.Get` 得到 err=nil、Success=false；**但被 `ExecuteSimpleTask` 改写成 true** |
| 流式正常结束但 success=false | nil | false | 同上，被改写成 true |
| forced 路径 HTTP 非 2xx | nil | false | 同上，被改写成 true |
| 正常完成 | nil | true | `result.Success` 为 true，进入持久化 |

结论：`ExecuteSimpleTaskResult.Success` 在 simple 路径上几乎恒为 true。它表达的是「activity 没有以 error 结束」，不是「agent 答成功了」。真正的业务失败信息只剩 `agentResult.Response` 是否为空，以及在持久化记录里本应存在、实际为空的 `Error` 字段。

### 4.2 持久化：两个 best-effort activity

`if result.Success` 成立时，workflow 用独立的 `persistCtx`（30 秒、3 次重试）做两次写入：

1. `PersistAgentExecutionStandalone`：`State: "COMPLETED"`，`Input: input.Query`，`Output: result.Response`，`TokensUsed`/`ModelUsed`/`DurationMs`/`Error: result.Error`，metadata 标 `workflow:"simple"`、`strategy:"simple"`。主键 `agentExecutionID` 由 `workflow.SideEffect` 生成——随机 UUID 只在首次执行时生成一次，重放读历史里的同一个值，保证记录与工具记录的外键稳定。
2. 遍历 `result.ToolExecutions`，逐条 `PersistToolExecutionStandalone`，用同一个 `agentExecutionID` 关联。复杂 `Output` 用 `json.Marshal` 转字符串，失败时写 `"complex output"`。

两处都用 `_ = ... .Get(...)` 忽略错误。持久化失败不会让任务失败，也不会重试到 workflow 层——重试次数用尽就结束，记录缺失。

### 4.3 后续写入

- `input.SessionID != ""` 时调 `RecordQuery`：把 `Query`、`Answer: result.Response`、`Model: "simple-agent"`、`tenant_id` 写进向量库，`RedactPII: true`。同样等结果，同样忽略错误。
- 同一条件下调 `constants.UpdateSessionResultActivity`：写回 `Result`、`TokensUsed`、`AgentsUsed: 1`、`ModelUsed`。这条错误只 `logger.Warn`，不影响返回。
- `input.UserID != "" && totalTokens > 0` 时调 `constants.RecordTokenUsageActivity`：按 60/40 拆 input/output token，provider 优先取 `result.Provider`，为空才从模型名推断。

### 4.4 合成与最终返回值

合成条件是两轮判断：`SuggestedTools` 里含 `web_search`，或响应文本去空格后以 `{` 或 `[` 开头；`skip_synthesis` 为真时两轮都跳过。命中且 `result.Success` 为真才调 `SynthesizeResultsLLM`；失败只 `logger.Warn`，继续用 agent 原文。

最终返回：

```go
return TaskResult{
    Result:     finalResult,
    Success:    true,
    TokensUsed: totalTokens,
    Metadata:   meta,
}, nil
```

`finalResult` 是合成结果或 agent 原文；`totalTokens` 是主调用加合成消耗；`meta` 含 `mode:"simple"`、`num_agents:1`、`tool_errors`（逐条工具失败的 `agent_id`/`tool`/`error`）、`model`/`provider`、60/40 拆分的 token 与粗略 `cost_usd`。这里的 `Success: true` 同样只表示「没有 activity error」。

---

## 五、注册名与调用名为什么不会对不上

`RegisterActivities` 里这一行没有传 `RegisterOptions.Name`：

```go
w.RegisterActivity(activities.ExecuteSimpleTask)
```

Temporal Go SDK 的 `RegisterActivity` 走 `getFunctionName`：取 `runtime.FuncForPC` 得到的完整函数名，按 `.` 切开取最后一段，再去掉 `-fm` 后缀。`activities.ExecuteSimpleTask` 的完整名是 `github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities.ExecuteSimpleTask`，切完就是 `ExecuteSimpleTask`。

workflow 侧 `workflow.ExecuteActivity(ctx, activities.ExecuteSimpleTask, ...)` 同样走 `getActivityFunctionName` → `getFunctionName`，得到同一个字符串。所以两边一致不是靠人工约定，而是**同一个函数值两次推导出同一个名字**：只要注册和调用引用的是同一个函数，名字就不可能写错。

对照同文件的另一种风格：

```go
w.RegisterActivityWithOptions(activities.EmitTaskUpdate, activity.RegisterOptions{Name: "EmitTaskUpdate"})
```

`EmitTaskUpdate` 显式给了 `Name`，workflow 里则用字符串 `"EmitTaskUpdate"` 调用。这种写法要求注册名与调用字符串人工保持一致，写错只会在运行时以「activity not registered」失败。simple 段里两种风格并存：核心调用用函数值，事件发送用字符串。

---

## 六、四个最容易误判的点

1. **只传 `ToolParameters` 不会走强制工具。** 条件是两个 len 都大于 0；缺一个就静默走 `executeAgentCore`。
2. **`SessionCtx` 覆盖 `Context`。** 合并顺序决定同名键的取值；workflow 注入的 `agent_memory` 可能被 session 里的同名键盖掉。
3. **`result.Success` 不是任务成败。** 它在 `ExecuteSimpleTask` 里由「有没有 error」决定，而 agent 的业务失败大多以 `Success:false` + nil error 返回，会被改写成 true。
4. **流式失败不等于一定会重试。** 只有 `useStreaming` 为真且 `runStreaming` 返回 error 才回退到 unary；流式正常结束但业务失败不重试，带工具的任务根本不尝试流式。
