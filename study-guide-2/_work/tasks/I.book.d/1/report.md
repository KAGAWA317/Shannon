# I.book.d 审校报告：书章反查表 ch08–ch14

## 覆盖范围

本批核 ch08–ch14，共 7 章。逐章读过源码后 append 到 `chapters.jsonl`，每章一行，共 7 行。

| 章 | 标题 | 表中分类 | 判定 |
|---|---|---|---|
| 08 | 记忆架构 | 有直接实现 | agree |
| 09 | 多轮对话设计 | 有直接实现 | agree |
| 10 | Planning 模式 | 有直接实现 | agree |
| 11 | Reflection 模式 | 有直接实现 | agree（附强保留，见末节） |
| 12 | Chain-of-Thought | 有直接实现 | agree |
| 13 | 编排基础 | 有直接实现 | agree |
| 14 | DAG 工作流 | 有直接实现 | agree |

分类分布：有直接实现 7。判定结果：agree 7、overstated 0、wrong 0、missing 0。

## 分类层面：没有一条判错

七章都能在源码里落到具体函数、分支或默认值，不是「概念相似」硬凑：

- **08** `FetchHierarchicalMemory`（semantic_memory.go:62）三路拼接 + `maxTotal := 10`（:213）+ 三级去重键（:224-241）。
- **09** `Session{History,Context,AgentStates}`（types.go:25）落 Redis 整份 JSON（manager.go:459-474）+ 窗口 `clamp(desiredWindow,5,200)`（service.go:811）。
- **10** `DecomposeTask`（decompose.go:73）→ `/agent/decompose` → `input.PreplannedDecomposition`（router:870）。
- **11** `ReflectOnResult` 的评估/阈值/反馈/重写四段（reflection.go:47-135）+ 五个 strategy 的调用点。
- **12** `buildChainOfThoughtPrompt` 的「→」模板（:325-362）+ `parseReasoningSteps` / `calculateReasoningConfidence`。
- **13** 四段早路由顺序（router:190/265/300/344）与最终 `isSimple → SimpleTaskWorkflow / default → DAGWorkflow` 的 switch（:1134）。
- **14** `ValidateDAGDependencies`（dag.go:143 → cycle_detection.go:206）+ 三执行器（dag.go:334-355）。

依据列写的 `路径::符号` 共 14 个，逐个打开都在：`semantic_memory.go::FetchHierarchicalMemory`、`agent_memory.go::FetchAgentMemory`、`session/manager.go::Manager.AddMessage`(:341)、`session/types.go::Session`(:25)、`activities/decompose.go::DecomposeTask`(:73)、`orchestrator_router.go::OrchestratorWorkflow`(:35)、`patterns/reflection.go::ReflectOnResult`(:22)、`activities/evaluate.go::EvaluateResult`(:12)、`patterns/chain_of_thought.go::ChainOfThought`(:42)/`::buildChainOfThoughtPrompt`(:325)、`server/service.go::SubmitTask`(:402)、`strategies/dag.go::DAGWorkflow`(:30)/`::executeHybridPattern`(:1296)。没有一条指向不存在的符号。

## 判为 agree 但依据/描述有事实错误的 7 处

这些不改分类（分类讲「有没有实现」，这些错在「实现长什么样」），但按本表自己的标准（依据列可被回查）都该改。

1. **ch08｜「三元组写 Markdown 文件」**。`appendMemoryTriples`（memory_extract.go:261-291）写的是 `triples.jsonl`，Markdown 写的是正文文件（:228）与 `MEMORY.md` 索引（:541）。而且全仓没有任何代码读 `triples.jsonl`——它不进提示词、不参与召回，把它当成图谱能力会误判。

2. **ch08｜「跨会话共享只到 user 级文件，不跨租户」——与源码相反**。路径是 `SHANNON_USER_MEMORY_DIR/<user_id>/memory`（:206-207），`MemoryExtractInput.TenantID`（:23）收进来后一次都没用过。同一 `user_id` 在两个租户下会落到同一个目录，文件级记忆恰恰是可能跨租户的那一层。

3. **ch09｜「历史以纯文本拼接进 query」**。历史不进 query：`convertHistoryForAgent`（helpers.go:38-45）把每条压成 `role: content` 单行字符串数组，经 `SessionContext.History`（agent.go:1025-1030）下传；Python 端 `_parse_history_entries`（agent.py:181-211）再按 `": "` 拆回 role/content，逐条建成独立消息（:1486-1493）。**角色边界是保留的**，与「纯文本拼一段」不是一回事。

4. **ch13｜「按 mode 选 React/DAG/Research/Swarm/Template」**。选路依据是 `isSimple`（复杂度阈值 + 形状）、`cognitive_strategy`、`role`、`force_*` 这些 context 字段；mode 只当指标标签（router:1391 `WorkflowsStarted.WithLabelValues("SimpleTaskWorkflow", mode)`）。React/Research/Scientific/Exploratory/browser_use 走 `routeStrategyWorkflow`（:1375-1460）按策略字符串选。

5. **ch13｜「子 workflow 结束后经 GetTaskStatus 读终态并落库」——主体错位**。读终态并落库的是 `SubmitTask` 之后起的 goroutine：service.go:1170 `go s.watchAndPersist(...)` → 轮询 `DescribeWorkflowExecution`（:2838-2900）→ `UPDATE task_executions`（:2911-2925）→ 再调 `GetTaskStatus` 做结果与 token 聚合（:2934）。workflow 自己只是 return `TaskResult`。

6. **ch14｜「DAG 自己不做规划」只在 router 路径成立**。dag.go:119-137 有自分解兜底（`PreplannedDecomposition` 为 nil 时自己再调一次 `DecomposeTask`，失败则硬失败）。而 `supervisor_workflow.go:472-480` 调 DAG 时并没有给 `input.PreplannedDecomposition` 赋值（supervisor 只在 :396 读它），所以 supervisor→DAG 这条会**二次规划**。

7. **ch14｜「无依赖时按 execution_strategy 选 sequential 或 parallel」听起来像白名单，实际是黑名单**。只有字面量 `"sequential"` 进串行，`"hybrid"`、拼错、大小写不符一律落并行，无告警（dag.go:325-333 注释自承 "fail-open"）。指标里 `meta.execution_mode` 记的还是声明值，依赖触发的 hybrid 在报表上显示为 parallel/sequential。

## 最该补进表里的一条差异：ch11 的评分是常量

表里写「评估→反馈→重写三件事齐全」，结构上没错，但漏了决定这条链是否真的跑得起来的那一层：

- `EvaluateResult`（evaluate.go:12-41）只有两档：去空白后长度 <8 给 **0.3**，否则给 **0.85**，没有任何渐变，也不看内容对不对，不调模型。
- 各调用点阈值：react **0.7**、research **0.8**、dag **0.7**（features.yaml:88；代码兜底 0.8）、wrappers **0.7**、scientific **0.75**（config.go:236-237 缺省）、exploratory **0.9**。
- 后果：正常长度的答案恒为 0.85，在 react / research / dag / scientific / wrappers 上**恒达标，重写分支永不执行**；只有 exploratory（0.9）会真的重写一次，其余路径只有在答案不足 8 字节时才会触发（此时分数 0.3）。
- 再加 `config/features.yaml:86` 的 `enabled: false`：DAG 默认连评估都不调。

所以这条链「代码齐全、行为近似空转」。按「代码存在且五条链路都接线」判，`有直接实现` 站得住；按「反思会真的发生」判，更接近 `部分对应`。我判 agree，但把这条列进必改项：差异列现在只写了「评估失败静默返回 0.5」，那是低频分支，真正影响行为的是「评分只有两个常量」。

## 其他可补的细节（不改分类）

- **08**：`ExtractMemoryActivity` 只在 `swarm_workflow.go:4221` 与 `:4336`（swarm 收尾）被调用；simple / DAG / react 路径根本不抽记忆。`USER_MEMORY_ENABLED` 代码里缺省关，compose 里设 1（docker-compose.yml:227），裸跑与线上又不一致。
- **09**：user 消息是提交时写（service.go:656），不是收尾时一起写；`UpdateSessionResult` 无幂等键，activity 重试会重复 append 并重复累计 token（session.go:130 注释自承）。
- **10**：四个 `DecompositionInput` 调用点全部传 `nil` 或 `[]string{}`（router:767、dag.go:127、research.go:2778、supervisor:363），所以字段名 `tools` vs `allowed_tools` 这条即使修好也仍是空；Python 侧走的是「从 registry 自动加载非 dangerous 工具」（agent.py:5120-5140）。另：dag.go:130 与 research.go:2790 分解失败是硬失败，不造保底计划——与 router 的降级相反。
- **12**：`parseReasoningSteps` 的前缀白名单只到 `3.`，第 4 步起除非带 `Step`/`→` 否则不算一步；置信度里 `so` 按子串计数，会把 also/some/solution 都算进去。
- **14**：`concurrency_limit` 是「大于 0 就整体替换」，不取小、无上限（dag.go:1198/:1336），模型写 50 就是 50。
