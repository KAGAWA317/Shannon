# Activities 层结构摘要（C.activities.structure / 尝试 1）

核对对象：`go/orchestrator/internal/activities/`，53 个 `.go` 文件、24381 行；
注册表以 `go/orchestrator/internal/registry/registry.go` 的 `RegisterActivities` 为准。
行号只作阅读参考，最终定位以工具从最终文件重算的结果为准。

## 0. 先说结论

- 这个包不是一个「activity 集合」，而是**一个包级函数库 + 少量带状态的结构体**。导出函数不等于 activity：只有被 `registry.go` 注册的那些才会被 Temporal 按名字解析。`screenshot_persist.go`、`truncation.go`、`types.go` 一个导出函数都没有；`stream_messages.go` 的 67 个 `Msg*` 全是文案工厂。
- 三个「带状态」的 activity 家族需要单列：`BudgetActivities`（进程内账本）、`PersistenceActivities`（后台写队列）、`StreamingActivities`；其余都是包级函数。
- 真正决定一次任务走哪条执行路径的地方在 `executeAgentCore`（`agent.go:829`）：它先算工具白名单，再按「有没有工具」关掉流式，最后在两个闭包 `runStreaming` / `runUnary` 之间二选一。
- `ExecuteSimpleTask` 的返回值有一处会误导下游：成功分支把 `Success` 写死为 `true`，`agentResult.Success`/`agentResult.Error` 都没有往下传（`simple_task.go:131`）。
- 预算有两条互斥的路：`RecordTokenUsage`（失败会返回 error、可重试）与 `ExecuteAgentWithBudget`（内部记账失败只打日志）。同一笔用量两边都走会重复计。
- 持久化的失败语义是「不算失败」：入队失败只记日志、返回 `nil`，workflow 永远看到持久化成功。
- 事件同样不参与成败：`EmitTaskUpdate` 无条件返回 `nil`，事件是否进了 Redis 只能靠另一条日志通道判断。

## 1. 这个包在链路上的位置

上游是 workflow 层（`internal/workflows/**`）通过 `workflow.ExecuteActivity` 按名字或函数值发起调用；下游分四类：agent-core 的 gRPC（Rust）、llm-service 的 HTTP（Python）、向量库/数据库（Qdrant/Postgres）、Redis（事件流）。

包内存在两类「假 activity」需要读代码时排除：

1. **被 activity 包住的内部函数**：`executeAgentCore` 未注册，它只是被 `ExecuteAgent`、`ExecuteSimpleTask`、`ExecuteAgentWithBudget` 三处调用，因此不会单独重试——重试粒度始终是外层 activity。
2. **直接互调的包内函数**：`FetchHierarchicalMemory` 里调 `FetchSessionMemory`、`FetchSemanticMemory` 都是普通函数调用，不是 activity 调用，所以这三次取数共享同一次 activity 的超时与重试。

## 2. activity 索引（按职责分组）

完整清单见 `inventory.json`（每个文件带导出函数、已注册名、副作用、重试边界）。下面只列每组的骨架。

### 2.1 执行（9 个文件）

| 文件 | 已注册 activity | 主要副作用 |
|---|---|---|
| `agent.go` | `ExecuteAgent`、`ExecuteAgentWithForcedTools` | 调 agent-core gRPC 或 `/agent/query` HTTP；发 SSE 事件；截图为 base64 时写文件 |
| `simple_task.go` | `ExecuteSimpleTask` | 合并 context 后跑一次 agent，自身不写库 |
| `agent_executor.go` | `ExecuteAgentActivity` | 按 YAML 定义执行确定性 agent |
| `agent_loop.go` | `AgentLoopStep` | swarm 单步：读会话、跑一轮、写回 |
| `streaming.go` | `StreamExecute`、`BatchStreamExecute`、`GetStreamingMetrics` | 流式执行包装 |
| `lead.go` | `LeadDecision`、`ListWorkspaceFiles`、`LeadExecuteTool` | Lead 决策与直接调工具，读写 workspace |
| `lead_file_read.go` | `ReadWorkspaceFile` | 读 workspace 文件 |
| `p2p.go` | 17 个（mailbox / workspace / tasklist） | 写 mailbox、workspace 文件、任务列表 |
| `agent_performance.go` | 4 个（选择与记账） | 读写 agent 历史表现统计 |

### 2.2 分解与合成（15 个文件）

`decompose.go`（`DecomposeTask`）、`analyze.go`（`AnalyzeComplexity`）、`research_plan.go`（`GenerateResearchPlan`）、`research_refine.go`（`RefineResearchQuery`）、`subquery_generator.go`（`GenerateSubqueries`）、`synthesis.go`（`SynthesizeResultsLLM`）、`synthesis_templates.go`（模板加载/渲染，纯函数 + 缓存）、`intermediate_synthesis.go`（`IntermediateSynthesis`）、`fact_extractor.go`（`ExtractFacts`）、`search_router.go`（`RouteSearch`、`MergeSearchResults`）、`localized_search.go`（`DetectEntityLocalization`）、`coverage_evaluator.go`（`EvaluateCoverage`）、`evaluate.go`（`EvaluateResult`）、`verify.go`（`VerifyClaimsActivity`、`VerifyBatch`）、`citation_agent.go`（`AddCitations`、`AddCitationsWithVerify`）。

这组绝大多数是「一次 LLM 或 HTTP 调用 + 解析」，自身不落库；失败以 error 返回，因此会按调用方设置重试。`synthesis_templates.go` 例外：纯内存缓存，无副作用。

### 2.3 记忆与会话（12 个文件）

读：`semantic_memory.go`（`FetchSemanticMemory`、`FetchHierarchicalMemory`）、`semantic_memory_chunked.go`、`session_memory.go`、`agent_memory.go`、`consensus_memory.go`、`supervisor_memory.go`、`compression_activities.go`（读限流状态）。
写：`record_query.go`（`RecordQuery`）、`memory_extract.go`（`ExtractMemoryActivity`）、`session.go`（`UpdateSessionResult`）、`session_title.go`、`context_compress.go`。

读写都在向量库/数据库侧，重试会重复写：`RecordQuery` 与 `ExtractMemoryActivity` 没有业务幂等键，重试可能产生重复 point。

### 2.4 预算（1 个文件）

`budget.go`：`CheckTokenBudget`、`CheckTokenBudgetWithBackpressure`、`CheckTokenBudgetWithCircuitBreaker`、`RecordTokenUsage`、`ExecuteAgentWithBudget`、`GenerateUsageReport`、`UpdateBudgetPolicy`。全部挂在同一个 `BudgetActivities` 实例上，共享一份进程内账本。

### 2.5 事件（3 个文件）

`stream_events.go`（`EmitTaskUpdate`，唯一注册的事件出口）、`stream_messages.go`（纯文案）、`metrics.go`（`RecordPatternMetrics`，Prometheus 指标）。

### 2.6 存储（3 个文件）

`persistence.go`（`PersistAgentExecutionStandalone`、`PersistToolExecutionStandalone`）、`screenshot_persist.go`（两个未导出函数，base64 截图落盘）、`db_client.go`（包级全局 `db.Client` 的设置与读取）。

### 2.7 其他（10 个文件）

`activities.go`（构造器）、`types.go`（输入输出结构体）、`config.go`（`GetWorkflowConfig`）、`tool_helpers.go`、`truncation.go`、`compression_utils.go`（token 估算）、`circuit_breaker.go`（进程内熔断）、`human_intervention.go`（审批三件套）、`authorization.go`（`AuthorizeTeamAction`）、`schedule_activities.go`（调度执行记录与配额暂停）。

## 3. 精读：ExecuteSimpleTask

这个 activity 的定位写在注释里：把「合并 context」和「执行 agent」并到一步，session 更新与向量持久化交给 workflow 之后再做（`simple_task.go:42-47`）。所以它自身不写任何库。

调用方传入的字段来自 `SimpleTaskWorkflow`（`simple_workflow.go:329-340`），包括 `Context`、`SessionCtx`、`History`、`SuggestedTools`、`ToolParameters`、`ParentWorkflowID`。

**输入合并**（`simple_task.go:67-71`）：

```go
mergedContext := make(map[string]any)
maps.Copy(mergedContext, input.Context)
maps.Copy(mergedContext, input.SessionCtx)
```

`SessionCtx` 在后拷贝，同名键会覆盖 `Context` 里的值。顺序反过来，调用方临时塞进 `Context` 的键就会被历史会话里的旧值顶掉，排查时看不出是谁改的。两句都是浅拷贝，嵌套 map 仍是同一引用。

**user_id 注入**（`simple_task.go:75-81`）：只在 `mergedContext` 里没有 `user_id` 时补写，已有值一律不动。上游若传了别人的 user_id，这里不会纠正。真正决定 memory 挂载归属的 user_id 不在这条路上，它走 `TaskMetadata.UserId` 与 `SessionContext.user_id`（`agent.go:1490-1500`、`1063-1069`）。

**forced-tools 分支**（`simple_task.go:106-110`）：

```go
if len(agentInput.ToolParameters) > 0 && len(agentInput.SuggestedTools) > 0 {
    agentResult, err = ExecuteAgentWithForcedTools(ctx, agentInput)
} else {
    agentResult, err = executeAgentCore(ctx, agentInput, logger)
}
```

两项都非空才进入强制工具路径。只给工具名、或只给参数，都走另一边。走哪条分支不代表最终不用工具——`executeAgentCore` 仍可能默认注入 `python_executor`，也可能调 `/tools/select` 选工具。

`agentInput` 里两项是写死的：`AgentID: "simple-agent"`、`Mode: "simple"`（`simple_task.go:87-89`）。AgentID 会进 `TaskMetadata.TaskId` 前缀（`agent.go:1489`）、日志与 agent 维度记忆，调用方改不了。

**错误返回**（`simple_task.go:114-120`）：同时返回 `Success:false` 和 error。Temporal 只看 error，非 nil 就把这次 activity 记为失败。重试次数由 workflow 的 `ActivityOptions` 决定：`simple_workflow.go:83-88` 设了 `StartToCloseTimeout: 2 * time.Minute` 与 `MaximumAttempts: 2`，所以这条路径最多被执行两次，第二次会重新调一遍模型与工具。

**成功构造**（`simple_task.go:128-137`）：

```go
return ExecuteSimpleTaskResult{
    Response:        agentResult.Response,
    TokensUsed:      agentResult.TokensUsed,
    Success:         true,
    ...
}, nil
```

`Success` 写死为 `true`，`agentResult.Success` 与 `agentResult.Error` 都没有往下传。后果是 agent 侧的业务失败（被策略拒绝、下游返回非 2xx）到 workflow 眼里仍是成功，只是 `Response` 为空。`simple_workflow.go:358` 的 `if result.Success` 正是用这个字段决定要不要写 `agent_executions`，所以这类失败会被记成 `COMPLETED`。

## 4. 精读：executeAgentCore（含流式/非流式选择）

`executeAgentCore`（`agent.go:829`）是 `ExecuteAgent` 与 `ExecuteSimpleTask` 共用的执行核心，未注册为 activity，因此不单独重试。

### 4.1 前置门与连接

1. **persona 分支是死代码**：`err := fmt.Errorf("personas package not yet implemented")`（`agent.go:856`）恒不为 nil，`else` 分支永远走不到，persona 的 system prompt、温度、额度都不会生效。
2. **策略门**（`agent.go:936-1018`）：`engine != nil && engine.IsEnabled()` 时调 `evaluateAgentPolicy`。`!decision.Allow` 分两种：`policy.ModeDryRun` 只记指标、继续执行；enforce 模式返回
   ```go
   return AgentExecutionResult{AgentID: ..., Role: role, Success: false,
       Error: fmt.Sprintf("denied by policy: %s", decision.Reason)}, nil
   ```
   （`agent.go:989-994`）。这里 error 是 nil，是刻意的：策略拒绝是确定性结论，返回 error 会触发 Temporal 重试，重试一万次也一样被拒。代价是拒绝原因只剩结果里一句话，没有结构化错误码。
3. **地址与客户端**：`AGENT_CORE_ADDR` 默认 `agent-core:50051`（`agent.go:1020-1023`）；`DialContext` 超时 3 秒（`1029`），连接与调用分别包在 `circuitbreaker.NewGRPCConnectionWrapper` 与 `NewGRPCWrapper` 里（`1027`、`1045`）；`client := agentpb.NewAgentServiceClient(conn)`（`1041`）。dial 失败会返回 error，这一条会触发重试。
4. **SessionContext**：只有 `input.SessionID != "" || len(input.History) > 0` 时才构造（`agent.go:1062-1070`），否则 proto 里是 nil。

### 4.2 工具白名单 `allowedByRole`

三条分支（`agent.go:1094-1129`）：

```go
disableDefaultTools := getenvInt("DISABLE_DEFAULT_TOOLS", 0) > 0
if len(input.SuggestedTools) > 0 {
    allowedByRole = input.SuggestedTools
} else if disableDefaultTools {
    allowedByRole = []string{}
} else {
    allowedByRole = []string{"python_executor"}
}
```

- 默认值 0 表示「没有建议工具时给一个 `python_executor`」，目的是逼模型走 function calling 分支，而不是把 `<tool_call>` 当纯文本输出（注释在 `agent.go:1072-1079`）。`DISABLE_DEFAULT_TOOLS=1` 才恢复「空集合 + 可直接回答」。
- 这个开关同时决定能不能流式：集合非空就关流式（见 4.4）。所以运维只看到「今天没有流式了」，很难联想到是默认工具策略变了。
- Go 只决定名字集合，不检查工具是否需要参数、是否危险；沙箱与网络限制在 Python/Rust 侧。

两条自动补全规则：

- 有 `web_fetch`/`web_subpage_fetch`/`web_crawl` 而没有 `web_search` 时补 `web_search`（`agent.go:1145-1150`），因为 fetch 需要 URL。
- research context（`force_research` / `research_strategy` / `research_mode` 任一非空，判定在 `agent.go:793-807`）下，有 search 无 fetch 时补 `web_fetch` 与 `web_subpage_fetch`（`1157-1163`）。

### 4.3 `ToolParameters` 与 `selectedToolCalls`

- `ToolParameters` 先过 `validateForcedToolParams`（`agent.go:1167-1169`）：只有 `params["tool"]` 是字符串且必填项齐备才写进 `input.Context["tool_parameters"]`（`1177`）；不合法只打一行 Info 就丢掉（`1251-1257`）。合法时还会把 `body` 里的白名单字段镜像进 `prompt_params`，跳过含 token/secret/password/key/credential 的键（`1201-1244`）。
- `/tools/select` 的触发条件（`agent.go:1291`）：
  ```go
  if !disableToolSelectRole && !isResearch && len(input.SuggestedTools) > 0 &&
     len(allowedByRole) > 0 && len(input.ToolParameters) == 0 {
      if getenvInt("ENABLE_TOOL_SELECTION", 1) > 0 { ... }
  }
  ```
  即：context 里有 `role` 就跳过（`1276-1287`，role 自带领域 prompt 与工具集，比通用选择器更懂）；research context 跳过；没有建议工具跳过；已有预置参数跳过。无参数时还会跳过 `calculator`、`code_executor`、`python_executor` 三个必须有参数的工具（`1305-1331`）。
- 选出来的调用以 `structpb.ListValue` 注入到 context 的 `tool_calls` 键（`agent.go:1423-1469`），每个元素先 `sanitizeToolCall` 清洗，转换失败就跳过该条而不是整体失败。

### 4.4 请求组装

`agent.go:1487-1527`：

```go
req := &agentpb.ExecuteTaskRequest{
    Metadata: &commonpb.TaskMetadata{TaskId: fmt.Sprintf("%s-%d", input.AgentID, time.Now().UnixNano()), UserId: ..., SessionId: ...},
    Query:          input.Query,
    Context:        st,
    Mode:           emode,
    SessionContext: sessionCtx,
    AvailableTools: allowedByRole,
    Config: &agentpb.AgentConfig{MaxIterations: 10, TimeoutSeconds: int32(timeoutSec),
        EnableSandbox: true, MemoryLimitMb: int64(memLimitMB), EnableLearning: false},
}
```

- `UserId` 为空时回退成字符串 `"orchestrator"` 并打一条 Warn（`1490-1499`）——这是审计里会出现「谁都不是」的来源。
- `Context` 是 `validateContext` 清洗后转的 `structpb.Struct`；转换失败时退化成一个只带 `tool_parameters` 的空结构（`1391-1418`），模型收到的是没有 system_prompt、没有 role、没有历史的请求，而请求继续发。
- `timeoutSec` 默认 30（`AGENT_TIMEOUT_SECONDS`），`memLimitMB` 默认 256（`1481-1482`）。gRPC deadline 是 `timeoutSec + 30` 秒（`1566`）。
- `AvailableTools` 只传名字；`ToolParameters` 经 proto Struct 变成键值树，数值统一塌成 double，类型裁决留给 Python。
- `AgentConfig.MaxIterations` 写 10，但 Rust 侧不读它（`agent.go:1514-1519` 的注释明确说明），真正的循环上限在 Python。

### 4.5 流式开关与两个闭包

**开关**（`agent.go:1588-1591`）：

```go
useStreaming := getenvInt("ENABLE_AGENT_STREAMING", 1) > 0
if len(allowedByRole) > 0 || len(selectedToolCalls) > 0 || len(input.ToolParameters) > 0 {
    useStreaming = false
}
```

- `ENABLE_AGENT_STREAMING` 只是前置开关（默认开）。真正的门控是第二行：只要有工具、有选中工具调用、或有工具参数，就强制走 unary。
- 原因是流式响应拿不到 `ExecuteTaskResponse.metadata`，而 `metadata` 里带着 `tool_cost_entries`（工具成本明细），预算记账要用（`1575-1580`）。
- 后果：ReAct 的每一轮都必然走 unary，「流式输出」在有工具的任务上等于不存在；SSE 里看到的是事件，不是 token。
- 这个变量是 activity 内局部值，不进 Event History、不进响应 metadata，事后无法从数据上判断这次为什么没流式。

**`runStreaming`**（`agent.go:1593-1928`）：

- `client.StreamExecuteTask(grpcCtx, req)`（`1601`），循环 `stream.Recv()`。
- `delta` 累积进 `outBuilder` 与 `partialBuf`，每满 `PARTIAL_PUBLISH_CHARS` 个字符发一次 `StreamEventLLMPartial`（`1661-1667`、`1616-1629`）。
- `tool_result` 里 `toolName == "usage_metrics"` 的那条被当作用量信封解析（tokens/model/provider/cost/cache 五项，`1671-1702`）；其余工具结果发 `StreamEventToolObs` 并追加到 `toolExecs`。
- 浏览器截图两种情形：Python 已落盘就给 `screenshot_path`；只有 base64 时由 Go 调 `persistScreenshot` 写文件（`1733-1778`）。
- 成功标志来自状态更新：`if upd.State == agentpb.AgentState_AGENT_STATE_FAILED { success = false }`（`1831-1833`）。收到 FAILED 后仍继续 `Recv` 到 EOF，已累积文本照常作为 `Response` 返回。
- 最终文本优先取 `finalMessage`（COMPLETED 状态携带的 message），否则用累积的 `outBuilder`（`1840-1843`）。
- 返回的 `AgentExecutionResult` **没有 `Metadata` 字段**（`1909-1927`）。

**`runUnary`**（`agent.go:1930-2179`）：

- `client.ExecuteTask(grpcCtx, req)`（`1938`），`out := strings.TrimSpace(resp.GetResult())`（`1945`）。
- 用量来自 `resp.GetMetrics().TokenUsage`（`1961-1968`）；`tokens == 0` 时用 `prompt+completion` 补（`1969-1971`）。
- 工具明细来自 `resp.ToolResults`；一个工具都没跑时，用 `resp.ToolCalls` 的名字补 `ToolsUsed`（`2055-2064`）。
- 成功标志：`success := resp.Status == commonpb.StatusCode_STATUS_CODE_OK`（`2094`）；失败时 `errMsg` 取 `resp.ErrorMessage`，为空则填 `"agent execution failed"`（`2095-2100`）。
- `metadata` 在这里被取出：`resultMetadata = resp.GetMetadata().AsMap()`（`2129-2131`），并从里面回填 cache 统计与截图路径（`2137-2157`）。

**选择与回退**（`agent.go:2181-2199`）：

```go
if useStreaming {
    if res, serr := runStreaming(); serr == nil {
        if len(res.ToolsUsed) > 0 {
            logger.Warn("Streaming path returned tool results; tool_cost_entries not captured", ...)
        }
        return res, nil
    } else {
        logger.Warn("Streaming execution failed, falling back to unary ExecuteTask", zap.Error(serr))
    }
}
return runUnary()
```

流式成功就直接返回，不会再发第二次请求；流式返回错误才回退 unary。回退前部分 delta 已经发到 SSE，用户可能看到重复或断裂的文本。流式若意外带回工具结果，代码只打一条警告，不补记成本——计费缺口实际存在。

### 4.6 结果与用量字段

两个闭包返回同一个结构（`types.go:111-135`）：`Response`、`TokensUsed`、`ModelUsed`、`Provider`、`InputTokens`/`OutputTokens`、`CacheReadTokens`/`CacheCreationTokens`/`CacheCreation1hTokens`、`DurationMs`、`Success`、`Error`、`ToolsUsed`、`ToolExecutions`、`Metadata`、`ScreenshotPaths`。

差异只有一处关键：unary 带 `Metadata`（含 `tool_cost_entries`），streaming 不带。这也解释了为什么有工具时必须走 unary。

`provider`/`model` 为空时都会尝试从 context 的 `provider_override` / `model_override` 回填（`1852-1866`、`2068-2082`）；成本在 `cost_usd` 为 0 时用 `pricing` 按 token 重算（`1871-1876`、`2084-2089`）。

### 4.7 ExecuteAgent 与 forced-tools 旁路

`ExecuteAgent`（`agent.go:2227-2245`）只做一次分流，条件与 `ExecuteSimpleTask` 相同（`2245` 前一行）：`len(input.ToolParameters) > 0 && len(input.SuggestedTools) > 0` 时转 `ExecuteAgentWithForcedTools`，否则 `executeAgentCore`。

`ExecuteAgentWithForcedTools`（`agent.go:2252-2811`）完全绕开 agent-core gRPC：

- 没有 `ToolParameters` → 回落 `executeAgentCore`（`2262-2266`）；`SuggestedTools` 为空 → 返回 `Success:false, "No tool specified for forced execution", nil`（`2274-2280`）。该 activity 是单独注册的，workflow 直接调度时 `SuggestedTools` 可以是 nil。
- 参数里 `tool`/`tool_name`/`name` 三个键被剥掉（`2286-2291`），再按工具校验必填项；不齐就**清空** `input.ToolParameters` 后回落，避免 `executeAgentCore` 又走回这条分支（`2295-2303`）。
- 请求体是 `{query, context, agent_id, allowed_tools, forced_tool_calls}`（`2356-2362`），POST 到 `{LLM_SERVICE_URL}/agent/query`，`http.Client{Timeout: 10 * time.Minute}`（`2425`）。这条路径不受 `AGENT_TIMEOUT_SECONDS` 约束。
- 所有失败——marshal 失败、建请求失败、网络失败、非 2xx、解析失败——都返回 `Success:false` + `nil` error（`2367`、`2445`、`2470`、`2493`、`2527`），因此都不会触发 Temporal 重试。
- 工具级成败从 `metadata.tool_executions` 里按工具名匹配（匹配不到就用第一条，`2580-2609`）算出 `toolSuccess`，但它只影响事件文案与 payload。
- 返回语句用的是 `Success: agentResponse.Success`（`2795`），不是 `toolSuccess`：HTTP 层成功即整体成功，工具失败传不出去。

## 5. 精读：预算

`BudgetActivities` 持有一个 `budget.BudgetManager`（`budget.go:28-31`），在注册时创建一次。账本在进程内存里，没有持久化、没有跨副本同步；重放会重新调用 activity，但账本里的数字不会因为重放而回滚。

### 5.1 预检的触发点与失败行为

三个包装形态一致，只有 `CheckTokenBudgetWithBackpressure` 有实际接入点：`workflows/middleware_budget.go:51` 调 `constants.CheckTokenBudgetWithBackpressureActivity`。

- `CheckTokenBudget`（`104`）、`CheckTokenBudgetWithBackpressure`（`136`）、`CheckTokenBudgetWithCircuitBreaker`（`180`）都只读账本。
- manager 返回错误 → 包成 `fmt.Errorf("budget check failed: %w", err)` 返回（`121`、`153`、`196`），activity 记为失败，会重试。
- `CanProceed == false` 不算失败：结果照常返回，只打一条 Warn（`124-129`）。
- 背压延迟**不在 activity 里睡**（`162-166`、`216-219`）：把 `delay_ms` 回传给 workflow，由 workflow 用 `workflow.Sleep()` 处理，避免占住 Temporal worker。是否真的等，取决于 workflow 有没有读这个字段。
- 熔断打开时原样返回（`201-207`），同样不报错。

### 5.2 记账（`RecordTokenUsage`）

- 幂等键：`fmt.Sprintf("%s-%s-%d", info.WorkflowExecution.ID, info.ActivityID, info.Attempt)`（`275`）。同一次尝试被重复投递时命中同一个键，账本跳过。
- 边界要说清：键里带尝试序号，所以**跨尝试的重试不会被挡住**；数据库那张流水表也没有对应的唯一约束，落库仍可能多行。真要防重，得让键不含尝试序号并在库上加唯一索引。
- provider 为空时按 model 名反推（`297-302`，`models.DetectProvider`），避免账本里出现无主成本。
- `RecordUsage` 失败会返回 error（`304-308`），这次 activity 记为失败并重试。

`shouldRecordUsage`（`350-358`）决定「零 token 要不要落库」，四个条件任一成立就落：有 input/output、调用方要求零 token 审计（`record_zero_token`）、有工具成本、读写过 prompt cache。第四条防的是缓存成本漏记——命中缓存的请求 input 可能接近零，但缓存写入是实打实的开销。

### 5.3 带预算执行（`ExecuteAgentWithBudget`）

- 先 `CheckBudget`（`376`）；出错返回 error（会重试）；`!CanProceed` 直接返回 `Success:false` + 原因 + `nil` error（`388-394`），不启动 agent，也不写 usage 记录——所以「被预算挡下」这件事不进账本。
- 把 `max_tokens` 与 `model_tier` 写进 context（`398-399`），然后按与 `ExecuteSimpleTask` 相同的条件分流到 forced-tools 或 `executeAgentCore`（`412-416`）。
- 超出预算时截断：`result.TokensUsed = input.MaxTokens`（`431`）。账本记的是上限，不是实际消耗；provider 实际计费仍可能更高。
- agent 未上报拆分时按 6:4 估算 input/output（`462-476`），估算值会进账本。
- `noOutput`（无 Response、无工具、无 token）时把结果标成失败并补一句 Error（`507-515`），除非 `record_zero_token` 或有工具成本，否则直接返回不记账。
- 记账失败只打 Error（`546-548`），**不返回错误**：agent 结果照常返回，账本可能少一笔。这与 `RecordTokenUsage` 的失败语义相反，两条路径不一致。
- 工具成本单独逐条记（`559-601`）：`AgentID` 前缀 `tool_`，`OutputTokens` 用 `synthetic_tokens`（默认 7500），幂等键是 `task-agent-tool-下标`（`590`）。下标来自 metadata 数组顺序，顺序变了就是新键。

`UpdateBudgetPolicy`（`663-675`）是空实现：只打日志、返回 nil，不写数据库；但它已注册为 activity，调用方会以为策略生效了。

两条路互斥：走 `ExecuteAgentWithBudget` 就不再手工补记，走普通 `ExecuteAgent` 才由 workflow 调 `RecordTokenUsageActivity`（`workflows/patterns/wrappers.go:240` 的注释明说这一点，`opts.go:85`、`patterns/*.go` 多处是手工补记点）。

## 6. 精读：记忆

**读接口**：

- `FetchSemanticMemory`（`semantic_memory.go:40`）只有一行 `return FetchSemanticMemoryChunked(ctx, in)`（`48`），真正的向量检索在 `semantic_memory_chunked.go`。
- `FetchHierarchicalMemory`（`74`）是三路合并器：
  1. `RecentTopK > 0` 时调 `FetchSessionMemory`，`recentResult, _ :=`（`90`）——error 被丢弃。Qdrant 挂了、超时、鉴权失败，都返回空列表 + nil error。
  2. `SemanticTopK > 0 && Query != ""` 时调 `FetchSemanticMemory`（`123`），同样丢错；结果按 `memoryDedupKey` 与 recent 去重。
  3. `Query != "" && SemanticTopK > 0` 且 `vdb != nil && embSvc != nil && vdb.GetConfig().Summaries != ""` 时检索 summaries（`174-188`）；这条 query 会再生成一次 embedding，与第 2 步重复（embedding 有 LRU 缓存，冷启动时是两次网络调用）。
  4. 全部拼完后硬截断到 10 条（`maxTotal := 10`，`236`）。顺序是 recent → semantic → summary，所以 recent 必留、summary 最先被砍；`Sources` 计数是截断前的，调用方看不出被砍了几条。

**调用条件**（workflow 侧）：

- `simple_workflow.go:110-124`：`workflow.GetVersion(ctx, "memory_retrieval_v1", ...) >= 1 && input.SessionID != ""` 才取，固定 `RecentTopK: 5`、`SemanticTopK: 5`、`Threshold: 0.75`，结果写进 `input.Context["agent_memory"]`。
- 同样的模式出现在 `strategies/react.go:132-140`、`strategies/exploratory.go:125`、`strategies/scientific.go:150`、`strategies/research.go:2491`、`helpers.go:159-170`。
- 注意 `_ = workflow.ExecuteActivity(...).Get(ctx, &hierMemory)`：取记忆失败不影响主流程，这是有意的（记忆是可选增强），代价是「没有记忆」与「取失败」在下游无法区分。

**写接口**：`record_query.go`（`RecordQuery`，把 Q&A 写入向量库，含分块）、`memory_extract.go`（`ExtractMemoryActivity`，LLM 抽取长期记忆）、`session.go`（`UpdateSessionResult`）、`session_title.go`、`context_compress.go`（压缩并写摘要）。这些都没有业务幂等键，activity 重试可能重复写入。

## 7. 精读：事件

任务里指的 `stream_messages.go` 其实**不发事件**：它是 67 个 `Msg*` 文案工厂（`func MsgWorkflowStarted() string { return "Starting up" }`，`stream_messages.go:37`），只负责给 `EmitTaskUpdateInput.Message` 提供一句话。

真正的出口是 `stream_events.go:109` 的 `EmitTaskUpdate`：

```go
func EmitTaskUpdate(ctx context.Context, in EmitTaskUpdateInput) error {
    logger := activity.GetLogger(ctx)
    logger.Info("streaming_v1 event", "workflow_id", ..., "type", ..., ...)
    streaming.Get().Publish(in.WorkflowID, streaming.Event{...})
    return nil
}
```

- 两条平行通道：一条是 activity 日志（进 stdout 与采集端），一条是 `streaming.Manager.Publish`（进 Redis）。两者内容高度重叠，但保留期、查询方式、消费者完全不同，排障时要同时看。
- 没有类型校验：`StreamEventType` 是字符串常量（`stream_events.go:15-94`），拼错的类型名会一路畅通到 Redis 和数据库。
- 无条件返回 `nil`（`140`）：事件发送失败不会让 activity 失败，也不会触发 Temporal 重试，更不参与 workflow 的成败判定。

`Publish` 的去向（`streaming/manager.go:456` 起）：`redis.Incr` 生成 seq（`470`，失败时 seq 归零继续写）→ `XADD` 写 workflow 流（`MaxLen` 约 256、24 小时 TTL）→ 终结类事件另写全局通知流 → 白名单类型进数据库落库队列。三个去处的失败处理各不相同，但都不回头影响调用方。

调用规模：workflow 层共有 131 处 `EmitTaskUpdate` 调用（按 `grep -c` 统计），其中 `simple_workflow.go` 用一个 `MaximumAttempts: 1`、5 秒的 `emitCtx`（`48-50`）。

## 8. 精读：持久化

`PersistAgentExecutionStandalone`（`persistence.go:49`）与 `PersistToolExecutionStandalone`（`71`）是包级函数，从 `GetGlobalDBClient()` 取连接（`51`、`72`）。全局 client 为 nil 时打一条 Warn 并 `return nil`（`52-57`、`73-78`）——静默跳过，不报错。client 由 `SetGlobalDBClient` 在进程启动时设置（`db_client.go`），没初始化就整条持久化消失。

`PersistAgentExecution`（`89-182`）的动作：

1. 确保 `Metadata` 非 nil（`103-105`）。
2. 按 `workflow_id` 从 `task_executions` 反查 `session_id`/`user_id` 补进 metadata（`109-127`），查不到就留空。依赖 `task_executions` 已有该 workflow 的行。
3. 用预生成 ID 或新 UUID（`131-134`），组装 `db.AgentExecution{ID, WorkflowID, TaskID: input.WorkflowID, AgentID, Input, Output, State, TokensUsed, ModelUsed, DurationMs, ErrorMessage, Metadata, CreatedAt, UpdatedAt}`（`136-152`）。注意 `TaskID` 直接用 `WorkflowID`。
4. `p.dbClient.QueueWrite(db.WriteTypeAgentExecution, agentExec, callback)`（`156`）——**入队而非同步落库**，回调里才记成功/失败。
5. 入队失败只记 Error，注释写着 `Don't fail the activity - persistence is non-critical`，仍 `return nil`（`171-181`）。

`PersistToolExecution`（`202-269`）同构，差别是每次 `uuid.New().String()` 生成新 ID（`223`）、没有幂等键，`AgentExecutionID` 可为 nil（`217-220`）。所以 activity 重试会写出多行。

**调用方**（`grep` 结果）：`workflows/simple_workflow.go:379`、`workflows/persistence_helpers.go:64`、`workflows/patterns/execution/parallel.go:606`、`sequential.go:520`、`supervisor_workflow.go:1012`、`strategies/domain_analysis_workflow.go:1124`、`strategies/research.go:7424` 与 `7556`。

`simple_workflow.go:361-388` 的调用形态值得记：先用 `workflow.SideEffect` 预生成 `agentExecutionID`（重放安全），再以 `MaximumAttempts: 3`、30 秒调持久化，错误被 `_ =` 丢弃。预生成 ID 保证同一次 activity 重试写同一行；跨 workflow 重跑仍会新增。

## 9. 副作用与重试边界总表

| activity | 主要副作用 | 重试边界 / 会不会重复 |
|---|---|---|
| `ExecuteSimpleTask` | 调模型、跑工具、发事件、可能写截图文件 | 2 次尝试、2 分钟；重试重跑模型与工具，写文件/发请求类工具可能执行两次 |
| `ExecuteAgent` | 同上 | 由各 workflow 的 ActivityOptions 决定，常见 2-3 次 |
| `ExecuteAgentWithForcedTools` | 直接 POST `/agent/query`，跑一次工具 | 失败返回 `nil` error，**不会**因 HTTP 错误重试；只有 activity 超时才重试 |
| `ExecuteAgentWithBudget` | 预检 + 跑 agent + 记账 + 跑工具 | 预检错误会重试；记账失败不重试（只记日志）；超预算时 `TokensUsed` 被截断 |
| `RecordTokenUsage` | 写 token_usage | 失败返回 error 会重试；幂等键含尝试号，跨尝试重复计入 |
| `CheckTokenBudget*` | 只读账本 | 失败会重试；不改账本 |
| `FetchHierarchicalMemory` | 读 Qdrant（可能两次 embedding） | 只读；调用方普遍丢弃错误 |
| `RecordQuery` / `ExtractMemoryActivity` | 写向量库 | 无业务幂等键，重试可能重复写 |
| `EmitTaskUpdate` | 写 Redis Stream / 通知流 / 落库队列 | 调用方多为 1 次尝试；函数本身永不报错 |
| `PersistAgentExecutionStandalone` | 入队写 `agent_executions` | 3 次尝试；预生成 ID 使同一次 activity 重试写同一行；入队失败静默 |
| `PersistToolExecutionStandalone` | 入队写 `tool_executions` | 每次新 UUID，重试会多行 |
| `UpdateSessionResult` / `GenerateSessionTitle` | 更新 session 行 | 覆盖式写入，重复执行结果一致 |
| `RequestApproval` | 创建审批请求 | 重试可能产生重复请求 |

## 10. 未解决项

- `streaming/manager.go` 的落库队列与 `db/event_log.go` 的批量写入没有逐行读，只能确认「Publish 会入队」，无法给出队列容量耗尽后的确切丢弃行为（该文件头部注释提到容量 400 的有界队列，未逐行核对）。
- `FetchSessionMemory`（`session_memory.go`）内部实现未读，只从调用处确认它读 Qdrant 且错误被丢弃。
- `record_query.go` 的分块写入细节未读，`memoryDedupKey` 第三级退化（`query + answer前100字`）在分块场景的撞键风险来自代码旁注，未独立验证。
- Rust 侧是否真的不读 `AgentConfig.MaxIterations`，只有 Go 注释与 CH01 旁注为据，未读 `grpc_server.rs` 对应字段。
- 各 workflow 给 `ExecuteAgent` 设的具体 `ActivityOptions` 只抽查了 simple 链路，其余未逐个核对。

## 11. 候选批注锚点（8 个）

每条给：文件、所属函数、语句种类、原文片段、为什么值得在此处放一条 `[SG2:...]`。

1. **`agent.simple-success-true`** — `go/orchestrator/internal/activities/simple_task.go`，`ExecuteSimpleTask`，赋值/返回字段。
   片段：`Success:         true,`（约 131 行）。
   理由：全函数唯一会把「agent 业务失败」洗成成功的地方，下游 `if result.Success` 直接决定写不写 `COMPLETED` 记录。

2. **`agent.streaming-gate`** — `go/orchestrator/internal/activities/agent.go`，`executeAgentCore`，条件内的赋值。
   片段：`useStreaming = false`（约 1590 行，条件在 1589）。
   理由：一行同时解释「为什么有工具就没有流式」与「为什么计费需要 metadata」，是执行层最容易被误读的开关。

3. **`agent.default-python-tool`** — `agent.go`，`executeAgentCore`，赋值。
   片段：`allowedByRole = []string{"python_executor"}`（约 1124 行）。
   理由：无建议工具时静默授予一个执行器，且顺带关掉流式；不解释这一行，读者会以为「没工具」等于「纯对话」。

4. **`agent.forced-http-bypass`** — `agent.go`，`ExecuteAgentWithForcedTools`，调用/构造。
   片段：`client := &http.Client{Timeout: 10 * time.Minute, ...}`（约 2425 行）。
   理由：这条路径绕过 gRPC 与 Rust 白名单，超时口径与其他路径不同，失败还都不触发重试。

5. **`agent.forced-success-source`** — `agent.go`，`ExecuteAgentWithForcedTools`，返回字段。
   片段：`Success:               agentResponse.Success,`（约 2795 行）。
   理由：上面刚算出 `toolSuccess`，这里却回填 HTTP 层成功标志；不点出来，读者会以为工具失败会影响整体成败。

6. **`budget.cap-not-bill`** — `go/orchestrator/internal/activities/budget.go`，`ExecuteAgentWithBudget`，赋值。
   片段：`result.TokensUsed = input.MaxTokens // Cap at max budget`（约 431 行）。
   理由：账本记的是上限而不是实际消耗，直接影响「预算准不准」的判断。

7. **`memory.hard-cap-ten`** — `go/orchestrator/internal/activities/semantic_memory.go`，`FetchHierarchicalMemory`，赋值。
   片段：`maxTotal := 10`（约 236 行）。
   理由：十条上限加上「recent 先拼」的顺序，决定了 summary 永远最先被砍；这一行是理解召回质量的支点。

8. **`persist.queue-noncritical`** — `go/orchestrator/internal/activities/persistence.go`，`PersistAgentExecution`，注释 + 返回。
   片段：`// Don't fail the activity - persistence is non-critical`（约 177 行）。
   理由：持久化失败对 workflow 不可见，是「任务成功但库里没记录」这类现象的唯一解释点。
