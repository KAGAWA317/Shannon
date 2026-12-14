# G.bookgap · 缺「可直达」章节的本地落点图

结论：`11-book-index` 表格里没有「可直达」的共 **19 章**（任务书写 18，实测以表格为准 = 19）。
逐章核过源码后：**18 章在本仓有真实实现**（有直接实现 11、部分对应 7），**1 章仓库范围外**（32）；
但现有 15 个页面、90 个 step 里**没有任何一步构成这些章的主解释**，所以 19 章全部只能记「缺口」，
**没有给出任何现有页面链接**。每章另给一条「建议新增步骤」的落点（页 + 插入位置 + 代码目标）。

## 判定规则（为什么整批都挂不上）

| 规则 | 具体做法 |
|---|---|
| 什么算「可直达」 | 页面里某一步的**主解释**足以支撑该章机制；只在正文顺带提一句，或写在「这次先跳过」提示里的，不算 |
| 锚点合法性 | 只认 `content/pages/*.json` 里 `type=step` 的 `id`（渲染成 `<section class="step" id="sN">`）；`h2` 没有 id，不能当锚点 |
| 证据 | 只写真实 `仓库相对路径::符号`；行号是 `cf77a039 + 已应用 SG2 批注` 工作树的实测值，符号为准、行号仅参考 |
| 不做什么 | 不把「同主题的另一机制」当替代（如用 swarm 的 AgentLoop 顶 ReActLoop），不为凑数挂页级链接 |

判过的反例（都不采纳）：`simple-task#s16` 讲「循环有两处」但没有 ReactLoop；`08-llm-service#s2` 讲工具注册但不涉及 MCP 与 schema 上送；
`03-gateway#s6` 只在 skip 提示里提到 tenant；`05-workflows#s3` 只在 skip 提示里提到「两处上下文压缩」。

## 统计

| 维度 | 计数 | 章节 |
|---|---|---|
| 有直接实现 | 11 | 02, 05, 11, 12, 17, 18, 24, 26, 31, 35, 39 |
| 部分对应 | 7 | 04, 28, 29, 33, 38, 43, 45 |
| 仓库范围外 | 1 | 32 |
| **现有页面可直达锚点** | **0** | — |
| **缺口（有实现但页面无主解释）** | **18** | 除 32 外全部 |
| **out_of_scope（无实现，禁挂链接）** | **1** | 32 |
| 建议新增步骤 | 15 条（覆盖 18 章） | 02 与 33 共用一条（同一 ReactLoop 机制），28 与 45 共用一条浏览器步骤 |

## 逐章结果

| 章 | 标题 | 分类 | 关键证据（file::symbol） | 落点 |
|---|---|---|---|---|
| 02 | ReAct 循环 | 有直接实现 | `patterns/react.go::ReactLoop:76`（REASON 224/255、ACT 542/553）、`ObservationWindow:41`、`strategies/react.go::ReactWorkflow:45` | 无；建议 05-workflows 在 s5 后新增 |
| 04 | MCP 协议详解 | 部分对应 | `mcp_client.py::HttpStatelessClient._invoke:160`（`{function,args}` POST，无 jsonrpc/id/method）、`tools/mcp.py::create_mcp_tool_class:5` | 无；建议 08-llm-service 在 s2 后新增 |
| 05 | Skills 技能系统 | 有直接实现 | `skills/loader.go::LoadSkill:35`、`skills/registry.go::(*SkillRegistry).LoadDirectory:32`、`handlers/task.go::applyTaskContextAndLabels:207`（276 写 `system_prompt`）、`gateway/main.go:139` | 无；建议 03-gateway 在 s2 后新增 |
| 11 | Reflection 模式 | 有直接实现 | `patterns/reflection.go::ReflectOnResult:29`、`activities/evaluate.go::(*Activities).EvaluateResult:26`（0.85）、五个策略调用点（dag 813 等） | 无；建议 05-workflows 在 s5 后新增 |
| 12 | Chain-of-Thought | 有直接实现 | `patterns/chain_of_thought.go::ChainOfThought:49`、`buildChainOfThoughtPrompt:361`、`parseReasoningSteps:392`、`strategies/scientific.go:198` | 无；建议 05-workflows 在 s5 后新增 |
| 17 | Tree-of-Thoughts | 有直接实现 | `patterns/tree_of_thoughts.go::TreeOfThoughts:66`、`generateBranches:331`、`evaluateThought:490`、`EvaluationMethod:29` | 无；建议 05-workflows 在 s5 后新增 |
| 18 | Debate 模式 | 有直接实现 | `patterns/debate.go::Debate:61`、`checkConsensus:669`、`conductVoting:702`、`moderateDebate:694`（一行 return synthesizePositions） | 无；建议 05-workflows 在 s5 后新增 |
| 24 | 策略治理 | 有直接实现 | `policy/engine.go::Engine:25`、`(*OPAEngine).Evaluate:246`、`PolicyInput:46`（无工具字段）、`activities/agent.go::evaluateAgentPolicy:682`（调用 941） | 无；建议 06-activities 在 s1 后新增 |
| 26 | 多租户设计 | 有直接实现 | `migrations/postgres/003_authentication.sql::auth.tenants:25`、`auth/middleware.go::HTTPMiddleware:58`、`server/service.go:434/860/1024`、`strategies/types.go::TaskInput.TenantID:26` | 无；建议 04-orchestrator 在 s3 后新增 |
| 28 | Computer Use | 部分对应 | `tools/builtin/browser_use.py::SAFE_ACTIONS:95`、`GATED_ACTIONS:99`、`strategies/browser_use.go::BrowserUseWorkflow:26`、`patterns/browser.go::BrowserLoop:75` | 无；建议 05-workflows 在 s2 后新增 |
| 29 | Agentic Coding | 部分对应 | `roles/presets.py::get_role_preset:273`（developer 107）、`tools/builtin/file_ops.py::FileEditTool:1304`、`bash_executor.py::ALLOWED_BINARIES:95` | 无；建议 05-workflows 在 s2 后新增 |
| 31 | 分层模型策略 | 有直接实现 | `config/models.yaml::model_tiers:27`、`llm_provider/manager.py::_translate_unified_config:422`、`_select_provider:920`、`compression_utils.go::GetModelWindowSize:50` | 无；建议 08-llm-service 在 s6 后新增 |
| 32 | OpenClaw 时代 | 仓库范围外 | 源码树零命中（详见下节检索范围） | out_of_scope，**不给锚点** |
| 33 | Building on the Harness — Kocoro | 部分对应 | `patterns/react.go::ReactLoop:76`、`shouldStopReactLoop:1012`；`harness` 只在注释里（react.go:70、policy/engine.go:242、rust/tools.rs:179） | 无；与 02 共用一条新增步骤（附录 B：同机制共用主解释） |
| 35 | 上下文压缩 | 有直接实现 | `activities/compression_activities.go::(*Activities).CheckCompressionNeeded:41`、`context_compress.go::CompressAndStoreContext:54`、`simple_workflow.go:221`、`api/context.py:30`（le=2000） | 无；建议 05-workflows 在 s3 后新增 |
| 38 | Deferred Tool Loading 与 Tool Search | 部分对应 | `activities/agent.go::selectToolsForQuery:2840`、门限 1285/1288、`api/tools.py::select_tools:998`、缓存键 1010 | 无；建议 08-llm-service 在 s2 后新增 |
| 39 | Prompt Cache 稳定性 | 有直接实现 | `anthropic_provider.py::_msg_stable_hash:298`、`_apply_rolling_cache_marker:276`、`tests/test_byte_stability.py:36` | 无；建议 08-llm-service 在 s6 后新增 |
| 43 | 卡循环检测 | 部分对应 | `patterns/react.go::shouldStopReactLoop:1012`、`areSimilar:1100`、`swarm_workflow.go:613`、`patterns/browser.go::isBrowserTaskComplete:564` | 无；建议 05-workflows 在 s6 后新增 |
| 45 | Computer Use 上下文管理 | 部分对应 | `patterns/browser.go::BrowserLoop:75`（206 取最近 5 条、334-336 留 20 条）、`react.go::truncateBase64Images:908`、`screenshot_persist.go::persistScreenshot:20` | 无；建议 05-workflows 在 s2 后新增 |

## ch32 的检索范围（out_of_scope 依据）

- `grep -rniI openclaw --include=*.go --include=*.py --include=*.rs --include=*.yaml --include=*.yml --include=*.sql .`（排除 `study-guide/`、`_work/`）→ **0 命中**
- 全仓 `*.md`（README、docs/、CHANGELOG、ROADMAP）→ 0 命中
- 目录级：`go/`、`python/`、`rust/`、`config/`、`protos/`、`migrations/`、`deploy/`、`tests/`、`examples/` → 0 命中
- 仅有提及：`study-guide/ch32.html`（旧版导读产物）、`study-guide-2/tools/build_bookindex.py`（章名表）、本任务工作目录

## 页面空白：这些主题在 15 个页面里确实没有

| 主题（章） | 页面现状 | 最接近的 step 与差在哪 |
|---|---|---|
| ReactLoop 两段式（02/33） | 无 | `simple-task#s16` 只说「循环有两处」；`02-swarm#s1` 是 AgentLoop，另一个函数 |
| Reflection 评分重写（11） | 无 | `05-workflows#s5` 只讲三路执行器与错误吞掉 |
| CoT / ToT / Debate（12/17/18） | 无 | 三个页面 90 步里零命中「评分、分支、立场、投票」 |
| MCP 代理（04） | 无 | `08-llm-service#s2`、`02-tools#s1` 讲本地工具注册 |
| Skills（05） | 无 | `07-agent-core#s4` 讲 `system_prompt` 在 complex 下被丢掉；`03-gateway#s2` 明确 skip |
| OPA 策略（24） | 无 | `05-workflows#s5` 的「策略」指 execution_strategy |
| 多租户（26） | 仅 skip 一句 | `03-gateway#s6` 在「这次先跳过」里提 tenant；`03-gateway#s1` 只列 rateLimiter 层 |
| Computer Use（28/45） | 无 | 无 browser_use / BrowserLoop / 截图占位符相关步骤 |
| Agentic Coding（29） | 无 | `05-workflows#s2` 只提「浏览器角色」早路由 |
| 分层模型（31） | 旁支两处 | `03-gateway#s2`（xlarge 400）、`08-llm-service#s6`（tier 透传）；无映射表与窗口常量 |
| 上下文压缩（35） | skip 一句 | `05-workflows#s3` 说「两处上下文压缩先跳过」；`09-cross-cutting#s2` 是记忆截断 |
| Tool Search（38） | 无 | `08-llm-service#s2` 讲注册，不讲 `/tools/select` |
| Prompt Cache（39） | skip 一句 | `08-llm-service#s3` 的 `cache_source` 只影响 TTL |

## 建议新增步骤（供主代理排期）

| 目标页 | 插入位置 | 建议步骤主题 | 代码落点 | 服务章 |
|---|---|---|---|---|
| 05-workflows | s5 之后 | ReactLoop：一轮两次 activity | `patterns/react.go::ReactLoop` + ACT `:553` | 02, 33 |
| 05-workflows | s5 之后 | Reflection：评分→反馈→重写 | `patterns/reflection.go::ReflectOnResult` | 11 |
| 05-workflows | s5 之后 | CoT：模板与解析器两套约定 | `chain_of_thought.go::ChainOfThought` | 12 |
| 05-workflows | s5 之后 | ToT：分支生成与本地评分 | `tree_of_thoughts.go::evaluateThought` | 17 |
| 05-workflows | s5 之后 | Debate：立场、投票、假 moderator | `debate.go::moderateDebate:694` | 18 |
| 05-workflows | s6 之后 | 卡循环：三套局部判据 | `react.go::shouldStopReactLoop` | 43 |
| 05-workflows | s2 之后 | 浏览器：八个动词与一轮一调用 | `browser_use.py::SAFE_ACTIONS` | 28, 45 |
| 05-workflows | s3 之后 | 上下文压缩：阈值、限流、422 | `compression_activities.go::CheckCompressionNeeded` | 35 |
| 03-gateway | s2 之后 | Skills：启动加载、提交期整篇注入 | `handlers/task.go:276` | 05 |
| 04-orchestrator | s3 之后 | 租户：TaskInput → Memo → 下游过滤 | `server/service.go:860` | 26 |
| 06-activities | s1 之后 | 策略闸门：PolicyInput 到哪为止 | `activities/agent.go:941` | 24 |
| 08-llm-service | s2 之后 | MCP：一个函数名加一次 POST | `mcp_client.py::_invoke` | 04 |
| 08-llm-service | s2 之后 | 工具选择：/tools/select 与五道门限 | `activities/agent.go::selectToolsForQuery` | 38 |
| 08-llm-service | s6 之后 | 档位到型号：两套互不引用的表 | `manager.py::_select_provider` | 31 |
| 08-llm-service | s6 之后 | Prompt cache：语义 hash 与滚动断点 | `anthropic_provider.py::_msg_stable_hash` | 39 |

注：按上表，`05-workflows` 会从 6 步涨到 14 步。若不希望单页过长，建议把这 8 条模式类步骤收进一个新页面
（如 `study-guide-2/02-traces/patterns.html`），`05-workflows` 只留一句指路；本图的 `after_step_id` 可直接作为新页的段落顺序。
`08-llm-service` 会新增 4 步，建议顺序：MCP → 工具选择 → 档位 → cache。

## 复核方法

1. 行集合与锚点合法性（本次实跑，19 行全部通过）：
   - 从 `content/pages/*.json` 取 `type=step` 的 `id` 建集合；
   - 校验每行 `nearest_pages[].(page_id, step_id)`、`suggested_anchor.(page_id, after_step_id)` 都在集合里 → `errors: none`。
2. 符号存在性：对每章的 `path::symbol` 逐个 grep，`func`/`type` 名称按当前工作树实测（`ReactLoop:76`、`ReflectOnResult:29` 等）。
3. ch32：`grep -rniI openclaw --include=*.go --include=*.py --include=*.rs --include=*.yaml --include=*.sql . | wc -l` → 1（仅 `build_bookindex.py` 的章名表）。
4. 页面锚点实测：`grep -o 'id="s[0-9]*"' 05-workflows/index.html | wc -l` → 6，与 JSON 中 6 个 step 一致。

## 限制与未解决

- 行号会随 SG2 批注与后续编辑移动；本文件与 JSONL 的行号只作参考，定位以 `file::symbol` 为准。
- 未编译、未运行测试（brief §2 禁止启服务；Rust 工具链不可用），分类依据是源码阅读与符号定位，不是运行时验证。
- ch33 的对应关系依赖注释用词（`harness` 只出现在三处注释），置信度标 medium；其余 18 章为 high。
- 本次没有新增任何页面或锚点，因此 19 章在 `11-book-index` 里仍然无链接可挂；要落地必须由主代理先补步骤。
