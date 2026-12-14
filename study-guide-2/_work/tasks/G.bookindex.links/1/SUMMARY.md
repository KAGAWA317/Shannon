# G.bookindex.links · 45 章可直达阅读步骤

依据：`content/pages/*.json` 的 step 块（id/title/note_target/code_target）与已生成的 18 个 HTML 页面；只挂页面里真实存在的 `#sN` 锚点，逐条用脚本核对过页面文件与锚点存在。href 相对 `11-book-index/index.html`。

结果：45 章中 26 章可链（共 44 条链接），19 章写 null。

## 逐章说明

- **01** Agent 的本质 — 可链：`01-architecture#s2` 讲 Go→Rust→Python 的最后一跳，`simple-task#s16` 讲 Python 侧一轮 `/agent/query`，正是本章「三段拼一次调用」的落点。
- **02** ReAct 循环 — 不可链：18 个页面里没有任何 step 讲 `ReactLoop` 的 REASON/ACT 两段式，swarm 的「每轮一步」是另一个循环，硬挂会误导。
- **03** 工具调用基础 — 可链：`tools#s4` 是「解析 function_call→执行→回灌文本」的完整闭环，`08-llm-service#s5` 给出回灌时伪造 assistant/user 两条文本的形状。
- **04** MCP 协议详解 — 不可链：全部 step 未涉及 `mcp_client`/`create_mcp_tool_class`，最近的「显式工具清单」讲的是启动注册，不是 MCP 代理协议。
- **05** Skills 技能系统 — 不可链：没有任何 step 覆盖 skills loader 或 `system_prompt` 注入，`03-gateway#s2` 只提到 `applyTaskContextAndLabels` 的键值转换。
- **06** Hooks 与事件系统 — 可链：`06-activities#s4` 就是 `EmitTaskUpdate` 交给 streaming manager 后无条件返回 nil 的那一步，对应本章「事件侧相符」；Hooks 侧仍无 step（已在差异里写明）。
- **07** 上下文工程 — 可链：`09-cross-cutting#s1` 是提交时按 `history_window_size` 夹到 5–200 再尾部切片的窗口层。
- **08** 记忆架构 — 可链：`09-cross-cutting#s2` 是 `FetchHierarchicalMemory` 三路合并后 `[:10]` 硬截，正是本章的记忆合并点。
- **09** 多轮对话设计 — 可链：`09-cross-cutting#s1` 给历史窗口，`simple-task#s10` 给「请求 context 与会话 SessionCtx 合并」这一步。
- **10** Planning 模式 — 可链：`05-workflows#s4` 与 `dag#s1` 都是「`PreplannedDecomposition` 非空就拷贝、为空才调 `DecomposeTask`」，即规划产物的消费点。
- **11** Reflection 模式 — 不可链：没有 step 涉及 `ReflectOnResult`/`EvaluateResult`，`05-workflows#s5` 只提到收尾按开关反思一句。
- **12** Chain-of-Thought — 不可链：全部 step 未涉及 `chain_of_thought.go` 的模板与步骤解析。
- **13** 编排基础 — 可链：`05-workflows#s1` 是路由第一道形状判定，`simple-task#s7` 是「三种入口决定走 Simple」，对应集中路由这一层。
- **14** DAG 工作流 — 可链：`05-workflows#s5` 是三路执行器与 hybrid 优先，`dag#s4` 是失败子任务标完成却不写结果的收尾语义。
- **15** Swarm 模式 — 可链：`swarm#s1` 是 `AgentLoopStep` 每轮一步，`swarm#s3` 是 `completedCount >= totalExpected` 的收口条件。
- **16** Handoff 机制 — 可链：`simple-task#s8` 讲 `ParentWorkflowID` 决定事件挂谁，`04-orchestrator#s3` 讲整包 `TaskInput` 成型（本章「整包透传」的载荷）。
- **17** Tree-of-Thoughts — 不可链：没有 step 涉及 `tree_of_thoughts.go` 的分支生成与评分。
- **18** Debate 模式 — 不可链：没有 step 涉及 `debate.go` 的立场、投票与共识判定。
- **19** Research-Synthesis — 可链：`research#s5` 是合成作为最后一道，`research#s4` 是覆盖度评估决定是否再补一轮。
- **20** 三层架构设计 — 可链：`01-architecture#s2` 是 Gateway/Orchestrator/Agent-Core/LLM-service 四段里唯一有 step 的跨进程边界（Rust→Python）。
- **21** Temporal 工作流 — 可链：`simple-task#s4` 是 `ExecuteWorkflow` 接受不等于开始，`simple-task#s9` 是 `ExecuteActivity` 与 `.Get` 等待同一句。
- **22** 可观测性 — 可链：`09-cross-cutting#s5` 是事件流的 `INCR` 顺序号与 XADD，`09-cross-cutting#s3` 是事件落库队列满即丢；指标与 OTEL 两条通道无 step。
- **23** Token 预算控制 — 可链：`06-activities#s3` 是 `ExecuteAgentWithBudget` 超预算截断不拒绝，`09-cross-cutting#s4` 是带 attempt 的记账幂等键。
- **24** 策略治理 — 不可链：没有 step 涉及 `internal/policy` 的 OPA 引擎、灰度与 `evaluateAgentPolicy`。
- **25** 安全执行 — 可链：`07-agent-core#s5` 是 `RequestEnforcer` 的统一限流/熔断/超时，对应本章 enforcement 层；WASI 沙箱本身无 step。
- **26** 多租户设计 — 不可链：只有 `03-gateway#s2` 顺带提到 Metadata 里的 tenantId，没有讲租户隔离、配额或按 tenant 过滤的 step。
- **27** Deep Research — 可链：`research#s4` 与 `research#s2` 分别是 deep 档的覆盖度迭代与补查轮数上限，即本章「深档差别只在迭代循环」。
- **28** Computer Use — 不可链：没有 step 涉及 `browser_use` 工具、`BrowserUseWorkflow` 或 playwright-service。
- **29** Agentic Coding — 不可链：没有 step 覆盖 developer role preset、`file_ops`/`bash_executor`，工具注册那一步讲的是清单来源而非编码链路。
- **30** Background Agents — 可链：`04-orchestrator#s6` 是 `watchAndPersist` 看门狗，`simple-task#s6` 是提交后起 goroutine 盯执行，对应本章「进程内后台任务」；daemon 侧无 step。
- **31** 分层模型策略 — 不可链：只有 `08-llm-service#s6` 顺带出现 `tier`/`provider_override` 字段，没有讲档位到型号映射或 `_select_provider` 的 step。
- **32** OpenClaw 时代 — 不可链：仓库范围外，本仓无实现，任何本地 step 都不对应。
- **33** Building on the Harness — Kocoro — 不可链：可对应的实体是 `ReactLoop`，而没有 step 讲这个循环（同第 02 章）。
- **34** 从 DAG 到 Agent Loop — 可链：`05-workflows#s5` 给 DAG 三执行器，`swarm#s1` 给循环形态的每轮一步，正对应本章「两种形态并存」。
- **35** 上下文压缩 — 不可链：没有 step 涉及 `CheckCompressionNeeded`/`CompressAndStoreContext` 的阈值与落库。
- **36** Tool Result 预算与外溢 — 可链：`08-llm-service#s4` 是三个进程内计数器且判在工具执行之后，即本章第一层预算。
- **37** 分层压缩 — 可链：`09-cross-cutting#s1` 是提交侧按条数裁窗口、`09-cross-cutting#s2` 是记忆侧合并后硬截十条，正是本章四个裁剪点中的两个；另两个（`shapeHistory`、观测窗口）无 step。
- **38** Deferred Tool Loading 与 Tool Search — 不可链：没有 step 涉及 `selectToolsForQuery` / `/tools/select`。
- **39** Prompt Cache 稳定性 — 不可链：没有 step 涉及 cache_control 搬移、`_msg_stable_hash` 或 TTL 选择。
- **40** 持久化 Agent Loop — 可链：`swarm#s1` 明确「循环在 workflow 里，不在 Activity 内部」，状态靠上一轮返回值与邮箱重建，对应 Event History 持久化这一条。
- **41** 运行中操控 Agent — 可链：`05-workflows#s6` 是检查点先 `Sleep(0)` 让出调度再读内存，`09-cross-cutting#s6` 是库里已 PAUSED 但任务还在跑，正对应暂停/恢复的生效时机。
- **42** Agent 超时与 Watchdog — 可链：`07-agent-core#s5` 是 enforcer 的整体超时，`04-orchestrator#s6` 是只看终态的 `watchAndPersist`，两者合起来就是本章「分层超时 + 只有一个不盯 agent 的看门狗」。
- **43** 卡循环检测 — 不可链：没有 step 涉及 `shouldStopReactLoop`/`areSimilar` 或 BrowserLoop 的判据。
- **44** 并行工具执行 — 可链：`tools#s4` 是 Python 侧 `_execute_and_format_tools` 逐个 await 的串行执行，即本章「模型自发的多工具调用永远串行」那一半。
- **45** Computer Use 上下文管理 — 不可链：没有 step 涉及 `BrowserLoop` 的观测截断与 base64 截图替换。

## 统计

- 可链：26 章（01、03、06、07、08、09、10、13、14、15、16、19、20、21、22、23、25、27、30、34、36、37、40、41、42、44）
- 不可链：19 章（02、04、05、11、12、17、18、24、26、28、29、31、32、33、35、38、39、43、45）
- 链接总数：44 条，涉及 12 个页面、33 个不同 step 锚点（同一锚点可服务多章）。
- 未新增 target，未修改 `build_bookindex.py`、页面 JSON 或生成物。
