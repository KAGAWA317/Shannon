# Workflow 层的路由与策略（C.workflows.route）

读取基线：当前工作树（`orchestrator_router.go` 1878 行、`simple_workflow.go` 820 行、`strategies/dag.go` 1519 行、`strategies/research.go` 7812 行、`swarm_workflow.go` 4453 行、`template_workflow.go` 1075 行、`control/handler.go` 351 行）。本文件里所有行号只用于本次核对，不作出最终定位依据；正式定位以 `findings.jsonl` 里的「路径 + 函数 + 语句 + 原文片段」为准。

三处 `[SG2:]` 批注已在工作树中（`orchestrator_router.go:1347` `router.simple-branch`、`simple_workflow.go:37` `simple.workflowid-source`、`simple_workflow.go:327` `simple.activity-call`），下面的锚点建议都避开了这三处。

---

## 1. OrchestratorWorkflow 的分支顺序

这个函数不做执行，只按固定顺序过一串闸门，谁先命中谁就拿走整单。顺序本身就是成本设计：越靠前的分支，消耗的规划 token 越少。

| # | 分支 | 前置条件 | 版本闸门 | 返回方式 | 证据 |
|---|---|---|---|---|---|
| 1 | 模板 | `extractTemplateRequest` 拿到名字且注册表命中 | `template_router_v1` | 起 `TemplateWorkflow` 子流程；成功即返回，失败可置 `templateFound=false` 继续往下 | E-wf.001 / E-wf.002 |
| 1a | 模板硬失败 | `input.DisableAI && !templateFound` | 同上 | 直接返回 `Success=false`，message 分「点名了但没找到」与「没点名」两种 | E-wf.001 |
| 2 | 连续学习 | `!templateFound && cfg.ContinuousLearningEnabled` | `learning_router_v1` | 推荐出的策略名走白名单分派，`handled` 才返回，否则只 Warn | E-wf.032 |
| 3 | 暂停检查 | 无 | — | `pre_routing` 命中则返回 `Success=false` + error | E-wf.112 |
| 4 | skip_synthesis | `GetContextBool(ctx,"skip_synthesis")` | `skip_synthesis_early_route_v1` | 起 `SimpleTaskWorkflow` 并直接 `.Get`，跳过分解 | E-wf.003 / E-wf.004 |
| 5 | force_swarm | `GetContextBool(ctx,"force_swarm")` | `force_swarm_early_route_v1` | 起 `SwarmWorkflow`，注册子流程、开信号转发协程、等结果 | E-wf.005 / E-wf.006 |
| 6 | force_research | `GetContextBool(ctx,"force_research")` | **分支本身无闸门**（内部日期注入与预算各有闸门） | 可选人工评审 → 预算预检 → 起 `ResearchWorkflow`（45 分钟执行上限） | E-wf.007 / E-wf.008 / E-wf.009 |
| 7 | research_strategy 残留 | 无 | `research_strategy_early_route_v1` | 取出版本号后 `_ =`，无行为 | E-wf.010 |
| 8 | 分解 | `!agentPresent && !rolePresent` | — | `DecomposeTaskActivity` 一次调用；失败造 0.1 复杂度的兜底计划 | E-wf.015 / E-wf.016 |
| 9 | 预算预检 | `input.UserID != ""` | — | 被拒时 `Success=false` 且 `Metadata.budget_blocked`，error 为 nil | E-wf.019 / E-wf.020 |
| 10 | 审批 | `cfg.ApprovalEnabled \|\| input.RequireApproval`（E-wf.121） | — | 拒绝或出错都在起子流程前返回 | E-wf.121 |
| 11 | agent 路由 | `context.agent` 非空（**第二次判定**） | — | 起 `AgentWorkflow` 直接返回 | E-wf.024 |
| 12 | browser 显式角色 | `rolePresent && role=="browser_use"` | `browser_use_routing_v1`（v2 走 BrowserUse，v1 走 React） | 白名单分派 | E-wf.025 |
| 13 | browser 自动识别 | `!rolePresent && detectBrowserIntent(query)` | `browser_auto_detect_v2` | 写 `role=browser_use` + `force_tools` 后分派 | E-wf.026 |
| 14 | 认知策略 | `CognitiveStrategy` 非空且不是 `direct`/`decompose` | — | 白名单分派；未命中只 Warn 继续 | E-wf.027 |
| 15 | 重复的 force_research | 同 6 | — | **不可达**：第 6 步对同一条件必然 return | E-wf.028 |
| 16 | switch simple | `isSimple && !forceP2P` | — | 起 `SimpleTaskWorkflow` | E-wf.029 / E-wf.030 |
| 17 | switch default | 其余全部 | — | 起 `DAGWorkflow` | E-wf.031 |

两条容易读错的：第 6 步让第 15 步变成死代码（同一条件、同一函数、都在 return 之前）；第 11 步与第 8 步是同名判定 `context.agent` 的两处——第 8 步只用来「跳过分解、造一份计划」，第 11 步才真正起 `AgentWorkflow`，所以第 8 步造的那份 `ComplexityScore=0.0` 的计划实际上从来不被 simple 分支消费（E-wf.012 / E-wf.024）。

## 2. agentPresent / rolePresent / AllowedTools 如何改变判定

三者的关系是**互斥且有序**，不是三个独立开关：

1. `agentPresent`：`input.Context["agent"]` 是 string 且非空。命中后完全跳过 `DecomposeTask`，自造单子任务计划（`Mode=simple`、`ComplexityScore=0.0`、`SuggestedTools` 取自 `context.suggested_tools`）（E-wf.011 / E-wf.012）。
2. `rolePresent`：只在 `!agentPresent` 时才判（E-wf.013）。命中后 `roles.AllowedTools(role)` 的结果直接成为计划里的 `SuggestedTools`，`ComplexityScore` 固定 `0.5`、`EstimatedTokens` 固定 `5000`（E-wf.014）。也就是说**同时给了 agent 和 role 时，role 分支整段不执行，也不会发 `ROLE_ASSIGNED` 事件**。
3. `rolePresent` 还会把 `needsTools` 强制置假（E-wf.021 所在块的后一句）。理由写在注释里：role 自带工具白名单，编排层不再替它判工具。

由此得到一个反直觉但可验证的结论：**带 role 的单步任务在缺省配置下走的是 DAG，不是 simple**。role 计划的复杂度是 `0.5`，`simpleThreshold` 缺省 `0.3`（配置读不到时回落，E-wf.035），`isSimple` 用的是严格小于（E-wf.023），所以 `0.5 < 0.3` 为假。只有把 `SimpleThreshold` 配到大于 0.5，同一个计划才会走 simple。浏览器角色之所以不受影响，是因为它在第 12/13 步就被 `routeStrategyWorkflow` 截走了（E-wf.025）。

## 3. needsTools 与 simpleByShape

`needsTools` 的判据是五类字段的「或」：`SuggestedTools`、`Dependencies`、`Consumes`、`Produces` 合成一句判断，`ToolParameters` 单独一句（E-wf.021）。任一子任务命中就 `break`，不统计命中数量。

- `simpleByShape := len(Subtasks)==0 || (len(Subtasks)==1 && !needsTools)`（E-wf.022）
- `isSimple := ComplexityScore < simpleThreshold && simpleByShape`（E-wf.023）

这个组合挡掉的是路由里最常见的一次误判：把「查一下今天的汇率」判成简单任务，模型手里没有 `web_search`，只能把答案编得像真的。加上形状判据后，单个带工具的子任务会走 DAG 的 pattern 路径，工具白名单才真正生效。

`DAGWorkflow` 里有一份**同名但不同义**的判定：`isSimple := len(Subtasks)==0 || (ComplexityScore < threshold && simpleByShape)`（E-wf.056）。差别在零子任务的短路：router 要求零子任务也过阈值，DAG 直接判真。所以一份「分解返回空」的计划在 router 那里会去 DAG，进了 DAG 之后立刻走它自己的 simple 分支。

## 4. SimpleTaskWorkflow 的完整路径

入口先在 `input.ParentWorkflowID` 与自身执行 ID 之间选事件挂载点（E-wf.036），然后用同一个 ID 建一份控制处理器（E-wf.037，这里没设 `SkipSSEEmit`，见 E-wf.113）。之后是四段前置：记忆检索（分层优先，失败等于没有记忆，E-wf.038）、上下文压缩（历史 >20 条才检查，两处压缩逻辑）、四个检查点（`pre_memory` / `pre_execution` / `pre_synthesis` / `pre_completion`，E-wf.039）。

主执行只有一次 activity：

```
err := workflow.ExecuteActivity(ctx, activities.ExecuteSimpleTask, ...).Get(ctx, &result)
```

- 选项是 2 分钟 `StartToCloseTimeout`、最多 2 次重试；`.Get` 等的是 Temporal 记下的那次 activity 结果，不是 HTTP 连接（E-wf.040）。
- agent 推理、工具调用、会话写入都合并在 `ExecuteSimpleTask` 内部，这个 workflow 不自己拆步。
- `err != nil` 时发一条 `ErrorOccurred`，返回 `Success=false` + error（E-wf.041）。

错误处理有一个必须点明的缺口：**只有 `err != nil` 才算失败**。`result.Success==false` 但 `err==nil` 的情况不进失败分支，最后仍然返回 `Success=true`（E-wf.050）。这个值是父 workflow 与 service 层看到的成败依据。

结果持久化在 `if result.Success` 内部：

1. `SideEffect` 生成 uuid 作为 agent execution ID，保证重放不重复插行（E-wf.042）。
2. 一次 `PersistAgentExecutionStandalone`（30 秒/3 次），写 Input/Output/State=COMPLETED/token/model/duration（E-wf.043），错误用 `_` 吞掉——写库失败不会让任务失败。
3. 循环写每个工具执行（E-wf.044）。

紧接着两步与成败无关：`RecordQuery` 只看 `SessionID` 非空，**失败的回答也会被当成 (query, answer) 写进向量库**（E-wf.045）；`UpdateSessionResultActivity` 失败只 Warn（E-wf.046）。

综合阶段有三条触发判据，任一成立就调 `SynthesizeResultsLLM`：`SuggestedTools` 含 `web_search`（不分大小写）、响应以 `{` 或 `[` 开头；`skip_synthesis` 为真时两条都不看（E-wf.047）。这里只查输入里的 `SuggestedTools`，不查 `result.ToolExecutions`，所以模型自己调了搜索但输入没带这个工具名时不会触发综合。综合失败保留原始响应（E-wf.048）。

收尾：token 记账按 6:4 硬拆、`TaskID` 用父 workflow ID（E-wf.049）；`cost_usd` 是固定单价 0.0000005 的粗估（E-wf.051）；最后发 `LLMOutput`（agent 名 `final_output`）→ `agent.completed` → `workflow.completed` 三条事件（E-wf.052），返回 `Success=true`。

调用点只有三处，行为各不相同：

| 调用点 | 计划来源 | 工具覆盖 | 子流程登记 | `result.Success=false` |
|---|---|---|---|---|
| skip_synthesis 早路由（E-wf.004） | 无（`PreplannedDecomposition` 仍为 nil） | 不覆盖 | 不登记 | 由末尾统一返回成功 |
| switch `case isSimple`（E-wf.030） | 已带预设计划 | 用 `Subtasks[0]` 覆盖 | 登记 | 同上 |
| `routeStrategyWorkflow("simple")`（E-wf.033） | 已带预设计划 | 不覆盖 | 登记 | 同上 |

## 5. DAGWorkflow

**计划复用**：`PreplannedDecomposition != nil` 时只做值拷贝、不产生 activity；为空时才自己调 `DecomposeTask`，并且失败直接返回错误——与 router 的「造兜底计划」是两种相反的失败哲学（E-wf.053）。

**结构校验**：只在子任务数 > 1 时跑 Kahn 拓扑排序，成环即失败返回（E-wf.054）。依赖了不存在的 ID、自依赖在 `cycle_detection` 里是跳过而不是报错，这类计划能过校验，代价留给 hybrid 的等待超时。

**再判简**：自己再算一次 `needsTools`（E-wf.055）与 `simpleByShape`，零子任务短路（E-wf.056）。simple 分支调 `ExecuteSimpleTask`，返回值里的 `Success` 只写进 `AgentExecutionResult` 不用于判定，最后仍 `Success=true`（E-wf.057）。

**三路调度**：先算 `hasDependencies`（任一子任务 `Dependencies` 非空，E-wf.058），再按 `hybrid → sequential → parallel` 的顺序二选一（E-wf.059）。`ExecutionStrategy` 为空时补成 `"parallel"`（E-wf.060）。

两个必须写在页面上的事实：

1. **hybrid 无条件胜出**：只要有一个子任务带依赖，计划里写的 `execution_strategy` 就失效，没有任何提示事件。
2. **指标记的是声明值不是实际值**：`RecordPatternMetrics` 用的 `Pattern` 是 `execStrategy`（E-wf.061），`meta.execution_mode` 也是它。依赖触发的 hybrid 执行，在报表里仍然记成 parallel 或 sequential。

**并发上限**：`maxConcurrency` 先取配置，计划里 `ConcurrencyLimit > 0` 就整体替换，不取较小值、不再钳制（E-wf.062）。parallel 与 hybrid 各有一份逐字同构的拷贝（1408-1411）。research 那条路径另有钳制 1..20（E-wf.093），DAG 这条没有——同一份计划在两个策略下会得到不同的实际并发。

**失败收集**：三个包装函数在 `err != nil` 时只打日志并 `return nil, 0`（E-wf.063）。DAGWorkflow 拿不到「执行整体失败」这个信号，会带着空结果继续走合成，最终仍可能返回 `Success=true`（E-wf.071）。hybrid 内部则是固定收「任务数」条消息，失败的子任务**也标进完成表但不写结果表**（E-wf.072 / E-wf.073），下游依赖它照常开跑，产出缺一块。依赖等待是谓词轮询加超时（兜底 360 秒，E-wf.074），信号量在依赖满足之后才申请（E-wf.075），所以链式计划的实际并发度是 1。

**合成**：优先级是 ①`BypassSingleResult && successfulCount==1`，但还有三道保护——用过 `web_search`、响应像 JSON、存在引用，任一命中就改走标准合成（E-wf.064）；②检测到 `TaskType` 为 synthesis/summarization/summary/synthesize 的子任务（E-wf.065），且正文 ≥100 字符、tokens>0 才直接复用（E-wf.066），否则重调 LLM；③标准合成，失败即整个 workflow 失败。

**反思**：三个条件同时成立（开关、`complexity > threshold`、没有合成子任务，E-wf.067）。反思成功直接覆盖 `finalResult`，随后写 session 与向量库的都是新文本，`agentResults` 里的旧文本不更新（E-wf.068）。`meta.had_reflection` 记的是「该不该反思」而不是「实际反思过没有」（E-wf.069）。

## 6. Research / Swarm / Template 的调度差异

| 维度 | DAG | Research | Swarm | Template |
|---|---|---|---|---|
| 谁规划 | 复用上游计划，缺失才自规划 | 自己 refine → 自己 decompose | Lead Agent 每轮决策 | 模板编译产物，零模型规划 |
| 循环 | 无（图一次跑完） | 迭代补查，默认 3 轮、上限 5（E-wf.095） | 事件驱动主循环，条件 `completedCount < totalExpected`（E-wf.104） | 按 `plan.Order` 串行遍历节点（E-wf.085） |
| 并发 | 计划值直接替换配置，无钳制 | hybrid 钳 1..20（E-wf.093） | 由 Lead 每轮起 agent，受 `SwarmMaxAgents` 累计上限约束（不是并发上限，E-wf.122） | 无节点级并发 |
| 终止判据 | 所有子任务结束 | 覆盖评估 `ShouldContinue`/`RecommendedAction`（E-wf.098），或两类缺口皆空（E-wf.099），或中间综合置信度 ≥0.85（E-wf.097） | 三闸门（调用数/token/墙钟，E-wf.105）或 Go 判定终态 `goto synthesis`（E-wf.106/107） | 最后一个节点执行完 |
| 失败语义 | 执行器错误被吞，结果可能为空 | 分解/契约/合成失败即返回错误，补查失败只 break | 规划失败返回错误，预算超限 break 后仍合成 | 任一节点失败整单失败（E-wf.118） |
| 最终答案 | 合成结果（可能被反思覆盖） | 首稿，或补到新证据后的重写稿（E-wf.101） | Lead 汇总后合成 | `plan.Order` 最后一个节点的输出（E-wf.086） |

**Research 的执行分岔**：`!isQuickStrategy && (ComplexityScore < 0.5 || len(Subtasks) <= 1)` 走一次 `ReactLoop`（E-wf.090）；否则进复杂分支，`react_per_task` 可由 context 打开，或在复杂度 >0.7 且策略为 deep/academic 时自动打开（E-wf.092），再按 `hasDependencies` 三路分派（E-wf.058 同构逻辑）。这里的 `0.5` 是硬编码，不读 `SimpleThreshold`；用的是 `or` 而不是 `and`，所以「单子任务但复杂度 0.9」也会走单循环。研究路径还比 DAG 多两道 DAG 没有的关：分解前的模型档位临时抬到 medium（E-wf.088）、分解后的 `validateTaskContracts`（E-wf.089）。检查点密度也是最高的——同文件 18 处，迭代循环里每轮四个（E-wf.120）。

**Swarm 的终止**：主循环等四类事件（agent 完成、agent 空闲、checkpoint 定时器、人类输入），没有事件就阻塞不烧 token。三道硬闸门在 Go 里判，不依赖 Lead 配合（E-wf.105）。终态判定是「全部 idle + 无 running + 任务板上无依赖已满足的 pending」三条件同时成立，然后 `goto synthesis` 单方面收工；唯一例外是有未处理的 HITL 消息时给 Lead 再决策两次（E-wf.106）。`goto` 跳过正常收尾，所以收尾段自己把 pending/in_progress 全部改成 completed（E-wf.108）。配置兜底是六项：10 agent / 每 agent 25 轮 / agent 超时 1800 秒 / 200 次 LLM 调用 / 100 万 token / 30 分钟（E-wf.103）。

**Template 的节点分派**：节点类型决定执行器，`simple` 直调 `ExecuteSimpleTask`，`cognitive` 走 pattern 注册表，`dag`/`supervisor` 各有实现，未知类型直接报错（E-wf.117）。认知节点还会被节点预算降级，原策略与新策略都写进上下文（E-wf.119）。同一份模板里不同节点可以走完全不同的路径——所以「template 是确定性的」这句话只在「不经过模型规划」这个意义上成立。

**同一 activity 的三处不同语义**：`ExecuteSimpleTask` 在 `simple_workflow.go`、`dag.go` 的 simple 分支、`template_workflow.go` 的 simple 节点各调一次，对 `result.Success=false` 的处理是三种：忽略并报成功、只记录不判定、当成节点失败中止整单（E-wf.050 / E-wf.057 / E-wf.118）。

## 7. control 的暂停与取消

router / simple / template 用的是 `ControlSignalHandler`，它是 `control.SignalHandler` 的**类型别名**（`type ControlSignalHandler = control.SignalHandler`，E-wf.111），不是包装类型——两边的暂停取消行为是同一份代码，workflows 包无法在别名上追加方法。

关键机制五点：

1. **版本闸门在最前面**：`Setup` 第一行取 `pause_resume_v1`，老执行直接 return，连查询处理器与信号通道都不注册（E-wf.076）。代价是这些执行永久没有暂停能力。
2. **信号循环必须并发**：三个通道由一个常驻协程 Selector 循环接收（E-wf.077），否则主逻辑一进入长等待，暂停信号就没人收。
3. **检查点先让出一次调度**：`workflow.Sleep(ctx, 0)`（E-wf.078）——信号已送达但处理器还没跑时读状态会读到旧值，让出一次就能读到最新；成本是每次检查点在历史里多一条定时器事件。
4. **取消必须返回 `CanceledError`**：Temporal 据此把执行记成 CANCELLED 而不是 FAILED，也不会被上层当可重试故障再拉起一次（E-wf.079）。
5. **暂停用 Await 不用轮询**：条件 `!IsPaused || IsCancelled`，纯内存、重放可重建、期间不产生事件（E-wf.080）。

传播：`RegisterChildWorkflow` 登记子流程 ID 后，暂停/恢复/取消会**并行**广播给所有已登记子流程，每个 future 单独等、错误忽略（E-wf.081）。未登记的子流程收不到。没走到任何检查点就结束的路径靠 `EmitCancelledIfNeeded` 补发事件，条件是「已取消且没有跳过 SSE」（E-wf.082）——这就是 router 三个分支里都调它的原因。

一个跨文件的差异：`dag.go` 与 `research.go` 都设了 `SkipSSEEmit: input.ParentWorkflowID != ""`，`simple_workflow.go` 与 `template_workflow.go` 都没设（E-wf.113 / E-wf.114）。所以后两条路径作为子流程时，会自己再发一条 `workflow.started` 到父的同一个 workflowID 上。

## 8. 未解决项

1. `EvaluateCoverage` 的「Go 侧改写」（首轮覆盖 <0.5 必须继续、覆盖 <0.3 必须继续）不在 `research.go` 里，注释声称在 Go 侧，实际应落在 `internal/activities` 的覆盖评估实现中。本次只核到 `research.go` 只读 `ShouldContinue`/`RecommendedAction`，未展开 activity 内部。
2. `roles.AllowedTools` 的具体白名单表未展开（在 `internal/roles`），本文只用到「它返回一组工具名并直接成为 `SuggestedTools`」这一事实。
3. `decomposition` 的 `DecompositionResult` 字段语义（`Consumes`/`Produces` 由谁填）在 Python 侧，未离线确认。
4. `routeStrategyWorkflow("learning")` 的实际命中率无法离线判断，取决于 `recommendStrategy` 的 activity。
5. `template` 的 `dag`/`supervisor` 节点实现细节未读（`executeDAGTemplateNode` / `executeSupervisorTemplateNode`），本文只覆盖到分派与 `simple`/`cognitive` 两类。
6. swarm 的 `AgentLoop` 内部（`for iteration := 0; iteration < input.MaxIterations`，539 行起）未逐段读，只用到它的轮数来源与调用点。

## 9. 候选批注锚点建议（8 个）

均为当前工作树中**没有既有 `[CHnn]` 或 `[SG2:]` 批注覆盖**的位置；行号仅供本次核对，正式插入时按锚点原文重算。

| # | 文件 | 函数 | 锚定语句（原文） | 建议 ID | 解释什么 |
|---|---|---|---|---|---|
| 1 | `orchestrator_router.go` | `OrchestratorWorkflow` | `if agentID, ok := input.Context["agent"].(string); ok && agentID != "" {`（744） | `router.agent-bypass-decomp` | 分解前第一次绕过 LLM：命中即自造 `ComplexityScore=0.0` 的计划，且这份计划随后不会被 simple 分支消费——真正起 `AgentWorkflow` 的是 1185 行那处同名判定 |
| 2 | `orchestrator_router.go` | `OrchestratorWorkflow` | `if !agentPresent && input.Context != nil {`（793） | `router.role-vs-agent` | agent 与 role 同时给时 role 分支整段不执行；role 计划复杂度固定 0.5，在缺省阈值 0.3 下必然落到 DAG |
| 3 | `orchestrator_router.go` | `OrchestratorWorkflow` | `if skipSynthesisVersion >= 1 && GetContextBool(input.Context, "skip_synthesis") {`（318） | `router.skip-synthesis-route` | 第二处进 SimpleTaskWorkflow 的入口：无计划、无工具覆盖、不登记子流程，与 1349 行的 case 不是同一条路 |
| 4 | `orchestrator_router.go` | `OrchestratorWorkflow` | `if GetContextBool(input.Context, "force_research") {`（1320） | `router.dead-research-route` | 同一条件在 413 行已必然 return，这一处不可达；保留它会让读者以为分解后还能改道去研究 |
| 5 | `orchestrator_router.go` | `OrchestratorWorkflow` | `out := AddTaskContextToMetadata(TaskResult{Success: false, ErrorMessage: execErr.Error()}, input.Context)`（1460） | `router.dag-error-metadata` | DAG 失败丢弃 `strategiesResult`，而 force_research 分支用 `convertFromStrategiesResult` 保留 metadata；两处都是子流程失败，差别只在调用方还能不能拿到 `partial_result` |
| 6 | `simple_workflow.go` | `SimpleTaskWorkflow` | `return TaskResult{` / `Success:    true,`（727） | `simple.success-unconditional` | 走到函数末尾就报成功，不看 `result.Success`；activity「执行失败但无 error」时，simple 路径仍向父报成功 |
| 7 | `strategies/dag.go` | `executeParallelPattern` | `return nil, 0`（1289） | `dag.executor-error-swallow` | 三个执行器包装函数都这样吞错；DAG 拿不到执行失败信号，会带空结果继续合成 |
| 8 | `swarm_workflow.go` | `SwarmWorkflow` | `goto synthesis`（3191） | `swarm.forced-close` | Go 侧单方面判定收敛并跳过本轮剩余逻辑；这也是收尾段必须自己把任务板补成 completed 的原因 |

备选（若上述某处因与其他批注过近而放弃）：`dag.go:899` `Pattern: execStrategy`（指标记声明值而非实际执行器，`dag.metrics-declared-strategy`）、`simple_workflow.go:445` `RecordQuery`（失败的回答也进向量库，`simple.recordquery-ungated`）、`template_workflow.go:332` `if !result.Success`（同一 activity 的三种失败语义，`template.node-strict-result`）。
