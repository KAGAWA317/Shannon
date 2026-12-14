# I.book.b 审校报告：原书反查表 ch21–ch33

## 覆盖范围

本批核 ch21–ch33 共 13 章（ch01–ch06 由 I.book 完成，本批不重复）。逐章读过源码后 append 到 `chapters.jsonl`，每章一行，共 13 行。

| 章 | 标题 | 表中分类 | 判定 |
|---|---|---|---|
| 21 | Temporal 工作流 | 有直接实现 | agree |
| 22 | 可观测性 | 有直接实现 | agree |
| 23 | Token 预算控制 | 有直接实现 | agree |
| 24 | 策略治理 | 有直接实现 | agree |
| 25 | 安全执行 | 有直接实现 | agree |
| 26 | 多租户设计 | 有直接实现 | agree |
| 27 | Deep Research | 有直接实现 | agree |
| 28 | Computer Use | 部分对应 | agree |
| 29 | Agentic Coding | 部分对应 | agree |
| 30 | Background Agents | 部分对应 | agree |
| 31 | 分层模型策略 | 有直接实现 | agree |
| 32 | OpenClaw 时代 | 仓库范围外 | agree |
| 33 | Building on the Harness — Kocoro | 部分对应 | **overstated** |

分类分布：有直接实现 8、部分对应 4、仓库范围外 1。判定结果：agree 12、overstated 1、wrong 0、missing 0。

## 判错的一条：ch33

**表里写的**：「仓库里没有叫 harness 的模块或包。这个词只出现在三处注释：patterns/react.go 的旧 CH32 导读把 ReactLoop 称作『本仓的 harness 主循环』、policy/engine.go 与 rust/agent-core/src/tools.rs 的旁注。」

**实际**：
- `grep -rin harness` 在 `go/`（*.go）、`rust/agent-core/src/`（*.rs）、`python/`（*.py）、`docs/`、根目录 `*.md` 全部 **0 命中**。唯一的命中在 `rust/agent-core/target/` 的 cargo 构建产物里（tokio 自带的 `runtime/task/harness.rs`），与本章无关。
- `patterns/react.go:59` 的原文是「这个 workflow 的**主循环**是 ReactLoop」，没有「harness」二字。
- `policy/engine.go` 与 `rust/agent-core/src/tools.rs` 里同样查无此词。

也就是说，差异列把「功能类比」写成了「文本证据」，而且这条引文是可以被一条 grep 直接推翻的。

**为什么判 overstated 而不是 agree**：功能对位本身没错（ReactLoop 确实是一轮 REASON/ACT 两次 activity、观测存 workflow 内存、靠 Event History 重放、`shouldStopReactLoop` 三条判据收口），但按本表自己的定义，「部分对应」要求覆盖章节的一部分；本章讲的是「在一个 harness 之上做产品」——可扩展点、生态位、产品化取舍，仓库里既无 harness 概念也无这一层，实际只有一条通用循环。**仅概念相关** 才是准确档位。分类偏宽 + 依据失实，两项合起来判 overstated。

## 其他需要改的细节（不改分类）

1. **ch21｜child workflow 固定 ID**：表里说「child workflow 用固定 ID 推导（父 ID + 后缀）来把重复触发收敛成同一次执行」。实际只有 `scheduled/scheduled_task_workflow.go:55` 的 `fmt.Sprintf("%s-exec", parentWorkflowID)` 这么做；router 主路径（template/simple/dag/research）不设 `WorkflowID`，`orchestrator_router.go:217` 注释自承「子执行 ID 由 SDK 生成」，swarm 分支（:302/:311）直接复用父 ID。属以偏概全。
2. **ch22｜traceparent「一路透传」**：传播层面成立（`grpcmeta.go:26-27` 原样塞进 gRPC metadata），但 `gateway/internal/middleware/tracing.go:31` 注释自承 spanID 不继承上游 traceparent 第三段，「父子关系在这一跳就断了」。表里只写了透传，没写这一跳的断裂。
3. **ch23｜budget_agent_max 两条链语义不同**：常规路径 `orchestrator_router.go:906` 是 `RemainingTaskBudget / n`，但 force_research 早路由 `:525` 不除子任务数，整份剩余额度写进同名字段。表里只描述了除法那条。
4. **ch26｜限流档位**：表里说「档位取 TenantPlan」。`middleware/ratelimit.go:151` 确实是 `tier = userCtx.TenantPlan`，但同文件 `:142` 注释自承 API key 那条路把 `APIKeyTier` 写死成 `"free"`，DB 里的 `rate_limit_per_hour` 查出来却不参与判定——「取 TenantPlan」只在 JWT 用户路径成立。
5. **ch27｜iterative_research_enabled 不是 deep 专属**：`research.go:5376-5390` 显示它缺省即 true，真正关掉迭代的是 `research_strategy=quick`。表里把它写成 deep 档的差别，容易让人以为 standard 不迭代。
6. **ch32｜「全仓唯一命中」不严谨**：源码树零命中属实，但本轮工作产物（`_work/tasks/C.bookindex.p3`、`G.bookgap`）里也有该词。不影响分类。

## 核实过的具体点（摘要）

- **ch21**：`control/handler.go:44-47` 的 `GetVersion("pause_resume_v1", DefaultVersion, 1)` + `if version < 1 { return }`；全仓 `GetVersion` 89 处；`swarm_workflow.go:3873-3882` 事件超 8000 只 break 去合成、注释写「full ContinueAsNew with snapshot in Phase 3.4」，全仓无真正的 `ContinueAsNew` 调用；`main.go:815-824` worker.New + RegisterWorkflows/RegisterActivities。
- **ch22**：metrics.go 66 个 promauto 注册点（文件注释自称 64 个 collector）；`RecordWorkflowMetrics` 唯一调用点 `server/service.go:2136` 且类型硬编码 `"AgentDAGWorkflow"`；`event_logs` 表确有 `workflow_id + seq + stream_id`；`/health/ready|liveness|detailed` 三个端点齐。
- **ch23**：`BudgetPreflight` 只读账本、睡眠在 workflow 里；会话账本 `HardLimit:false`；`ExecuteAgentWithBudget` 一个 activity 内预检+执行+记账，超限时 `result.TokensUsed = input.MaxTokens`；幂等键 `%s-%s-%d`(workflow, activityID, attempt)；`UpdateBudgetPolicy` 只有注释无实现。
- **ch24**：`PolicyInput` 逐字段确认无工具名/参数/调用序号；enforce 拒绝返回 `Success:false` + `nil` error；dry-run 只记 `dry_run_would_deny` 指标后继续。
- **ch25**：`SafeCommand` 枚举**恰好 14 个**变体（数过）；`RequestEnforcer` 四道闸四个错误码；`SHANNON_USE_WASI_SANDBOX` 代码缺省 `"0"`（`sandbox_client.py:432`）而 compose 设 `:-1`；tool 白名单三处都是「非空才校验」。
- **ch26**：`auth.tenants` 四列齐；`auth.users/api_keys` 是 NOT NULL + FK + CASCADE，`task_executions/sessions` 是裸 UUID；migrations 里 grep 不到 RLS / CREATE POLICY。
- **ch27**：`registry.go:109-117` 的别名映射四个字段逐字对上；全仓无 `DeepResearchWorkflow`；`config/source_types.yaml` 存在（799 行）。
- **ch28**：`SAFE_ACTIONS` 恰好 8 个动词；`GATED_ACTIONS={"evaluate"}` 且需 `allow_browser_evaluate`；`browser_use.go:20-27` 注释自承「单个 agent 边推理边行动」；`detectBrowserIntent` 在 `router:1584`。
- **ch29**：developer preset 六个工具逐项对上；`file_edit` 五字段（session_id/path/old_text/new_text/replace_all）；`go/` 下无 CodingWorkflow。
- **ch30**：`DaemonReplyTimeout = 10 * time.Minute`；claim TTL 60s + `SetNX` + `ExtendClaim`；`watchAndPersist` 5 分钟/轮、12 次连续失败放弃。
- **ch31**：`_select_provider` 三级覆盖；`GetModelWindowSize` 8000/32000/128000/200000；Rust 两处 `simple=>small / complex=>large / _=>medium`。
- **ch33**：`shouldStopReactLoop:902`、`areSimilar:980` 存在；`Kocoro` 仅作模块路径前缀。

## 依据列的可解析性

13 章「依据」列引用的路径与符号逐个查过，**全部可解析**，没有指向不存在的文件或函数。例外是 ch33 的三处注释引用——路径真实、符号真实，但引用的那句话不存在。

## 未改动

只读审校。未修改源码、未修改 `11-book-index.json` 或 `index.html`。产物只有 `chapters.jsonl`（13 行）与本报告。
