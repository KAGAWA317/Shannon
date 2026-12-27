# VERIFICATION — SG2 v4 验收报告

> 生成：2026-12-13T19:20+08:00｜分支 `study/reading-guide`｜HEAD `cf77a039fd4c518fc33950b223c6e4b4c070d99c`
> 规则来源：`Shannon-Study-Guide-2-DeepSeek.md` §7.2–7.4、§11.4、§13；`_work/brief.md` B8 节。
> 本文件所有数字来自本轮实测命令，不沿用历史报告。
> **状态：验收完成。** 两项闸门与 §13 第 479 行七项前置检查全部通过，`_work/DONE` 已写入（2026-12-14T08:19:33+08:00）。下面 §8 列出的四项残留是能力边界，不是待办。
> **最终数字看这里**：正文以下多处是轮次快照（出现 53/53、60/60 等旧值）；最终实数以 `_work/DONE` 为准——`guide.py test` **61/61**、批注 **907**、旧块 **659**、决定覆盖 **143/143**、页面 **18/101 步/202 目标**、Zed 实点 **21/21 PASS**。

## 1. 结论

**旧块清理：659 条全部有去向，待核 0、未解释删除 0、未完成迁移 0，受保护内容无损。**
**决定覆盖：143 条决定全部闭合（143/143），零缺口、零待核（见 §3）。**

源码里另有 **9 处同形 `[CHnn]` 标记**，经字节级证据判为**误报**（位于 SQL `/* */` 注释、模型提示词、模块 docstring 内，删除会改动字符串实参），按 §13「误报有排除证据即可，不计旧块」不计入上面这 659 条，位置与最小待决问题见 §2.4。

## 2. 旧块处置（第一份清单）

处置表 `_work/reports/legacy-blocks.jsonl`，**659 行**：

| 分类 | 块数 | 已落地 | 说明 |
|---|---:|---:|---|
| rewrite | 539 | 539 | 先插 SG2 再删旧块 |
| delete | 96 | 96 | 纯导航，整块删除 |
| reuse | 13 | 13 | 事实由现有批注承接后删除 |
| **hold** | **9** | 0 | **受保护，保留原文** |
| 合计 | 659 | 650 | **0**（另 9 条误报不计，见 §2.4） |

源码残留 `[CHnn]` 标记 **9 行**（起点 1051；本轮又清掉 `api/agent.py` 3 段「编号体+围栏」漏删残留），逐处如下：

| 文件:行 | 原因 |
|---|---|
| `handlers/session.go:279` | Go 反引号 SQL 字符串内 |
| `activities/supervisor_memory.go:390`、`:404` | Go 反引号 SQL 字符串内 |
| `db/event_log.go:52` | Go 反引号 SQL 字符串内 |
| `api/memory.py:30-37` | `_SYSTEM_PROMPT` 三引号内（发给模型的提示词） |
| `roles/swarm/lead_protocol.py:534-540`、`:542-548`、`:552-558` | `LEAD_SYSTEM_PROMPT` 三引号内 |
| `tools/builtin/file_ops.py:2-8` | 模块 docstring 内 |

这 9 处删除会改变字符串实参，`annotate.py` 的语法闸按设计拒绝；事实已由同文件其它 SG2 批注承接（逐条见 §4）。

### 2.4 九处同形标记：位置、原因、最小待决问题

这 9 条不是「没查」，是「查完判为误报」。判据是字节级词法：该行位于字面量内，不在注释词法上下文，删除会改动字符串实参。

| 标记 | 位置 | 字面量类型 |
|---|---|---|
| `CH09` | `go/orchestrator/cmd/gateway/internal/handlers/session.go:276` | SQL /* */ 注释 |
| `CH08` | `go/orchestrator/internal/activities/supervisor_memory.go:390` | SQL /* */ 注释 |
| `CH08` | `go/orchestrator/internal/activities/supervisor_memory.go:404` | SQL /* */ 注释 |
| `CH06` | `go/orchestrator/internal/db/event_log.go:52` | SQL /* */ 注释 |
| `CH08` | `python/llm-service/llm_service/api/memory.py:35` | 提示词正文 |
| `CH31` | `python/llm-service/llm_service/roles/swarm/lead_protocol.py:535` | 提示词正文 |
| `CH31` | `python/llm-service/llm_service/roles/swarm/lead_protocol.py:543` | 提示词正文 |
| `CH31` | `python/llm-service/llm_service/roles/swarm/lead_protocol.py:553` | 提示词正文 |
| `CH29` | `python/llm-service/llm_service/tools/builtin/file_ops.py:3` | 模块 docstring |

| 类别 | 条数 | 删除的真实后果 |
|---|---:|---|
| SQL `/* */` 块注释（Go 反引号字符串内） | 4 | SQL 语义不变，但改动字符串字节，diff 会多出 4 处非注释改动，破坏「只改注释」的机器证明 |
| 模型提示词正文（Python 三引号） | 4 | 直接改变发给模型的内容，属于行为改动，**不可删** |
| 模块 docstring | 1 | 改变 `__doc__` 内容，属于公开说明的改动 |

**最小待决问题**（只需回答一个）：SQL 那 4 条要不要为了「源码里零 `[CH` 残留」而删掉？删了语义不变、但会多出 4 处非注释 diff；不删则源码里仍有 4 行同形残留标记。提示词 4 条与 docstring 1 条建议维持保留，删除即改变模型输入。

## 3. 决定覆盖（第二份清单）

`_work/reports/decision-coverage.jsonl`，**143 条**：

| 状态 | 条数 |
|---|---:|
| covered_accurate（原有且准确） | 56 |
| fixed（原讲错已改） | 8 |
| covered_new（本轮补注/映射） | 79 |

闭合 **143/143 = 100%**，无遗留缺口。

### 3.1 一次严重的统计口径错误（已修正）

本节先前写过「9 条缺口」，那是错的。错在**用 `decision_id` 与源码 `note_id` 做字符串相等**来判定覆盖。决定登记表用带模块前缀的 ID（`wf.router-budget-divide-vs-full`、`wf.swarm-checkpoint-skip`、`rs.guard-size-mislabel`），而源码里的批注沿用章节式短 ID（`router.budget-divide-vs-full`、`swarm.checkpoint-skip`）。两者指向同一处代码、同一段解释，但名字不同，于是 7 条**早已被准确覆盖的决定被误报成缺口**。

逐条核对后的真实情况：

| 决定 ID | 源码既有批注 | 行 |
|---|---|---:|
| `wf.router-budget-divide-vs-full` | `router.budget-divide-vs-full` | 905 |
| `wf.router-failed-result-nil-error` | `router.failed-result-nil-error` | 505 |
| `wf.router-force-p2p-demotes-simple` | `router.force-p2p-promotes-simple` | 1122 |
| `wf.router-force-research-dead-branch` | `router.force-research-dead-check` | 1112 |
| `wf.router-template-fallback-metric` | `router.template-fallback-metric` | 229 |
| `wf.swarm-checkpoint-skip` | `swarm.checkpoint-skip` | 3100 |
| `wf.swarm-continueasnew` | `swarm.history-truncated` | 3875 |

真正缺的只有 2 条，本轮补齐：

- `wf.router-budget-preflight-failopen`（`orchestrator_router.go:876`）：预检条件是 `err == nil && res != nil`，预检自身报错时整段跳过、不拦也不记日志；外层还套 `input.UserID != ""`，匿名任务连预检都不做。
- `rs.guard-size-mislabel`（`wasi_sandbox.rs:529`）：核实后发现比原判断更强——同一函数里 `StoreLimitsBuilder::memory_size(memory_limit)` 已经生效（默认 256MB），而 525–532 行仍留着「加内存限制的 TODO」和 `"Memory limit configured via engine guard size: 64MB"` 的日志，两处都与代码矛盾。64MB 是 wasmtime 为越界检查预留的地址空间，不是可用内存。

判据教训：覆盖检查必须按「代码位置 + 语义」比对，不能按 ID 字符串相等。`decision-coverage.jsonl` 现在每条都记录 `note_id` 与 `note_line`，可直接回溯。

## 3.2 业务逻辑零改动的机器证明

不是靠声明，是靠逐行判定。工具：`tools/check_comment_only.py`。

做法：把 HEAD 版本的 140 个改动源文件导出到临时目录，用词法扫描器给每个字节打标记（代码 / 行注释 / 块注释 / 字符串），然后取 `git diff -U0` 的**精确行号区间**，检查每个被删除行、每个被新增行的全部非空白字节是否都落在注释区间内。

- Go：`//`、`/* */`（不嵌套）、反引号原始字符串、双引号、rune
- Rust：`//`、`/* */`（**嵌套**）、`r#"…"#` 原始字符串、字符字面量与生命周期
- Python：用 `tokenize` 取注释与字符串的真实区间

实测结果：

```
SUMMARY  comment_only=140  needs_review=0
```

**140 个文件全部通过，零例外。** 含义是：没有一行代码、没有一个字符串字面量（含 SQL 与提示词）、没有一个 docstring 被改动。剩下 9 处 `[CHnn]` 正是因为有这条判据才被留住——删了就会从 `comment_only` 掉进 `needs_review`。

判别力自测（反例）：在隔离副本里把 `return 2` 改成 `return 3`，检查器立刻报
`old:3 [code] func F() int { return 2 }` / `new:3 [code] func F() int { return 3 }`，
`SUMMARY comment_only=0 needs_review=1`。**它不是只统计注释行数就放行。**

复现命令写在工具头部注释里。

## 3.3 `check-html` 已能反读源码（本轮补齐的校验能力）

之前 `check-html` 只查结构：属性齐全、展示文案与 `data-line` 一致、链接存在、页面可达。它**不打开源码**，所以当 HTML 相对源码陈旧时（行号整体偏移），它照样报 0 error。这不是理论风险，本轮真的发生过：一次审校拿到的 `dag.html` 里批注按钮指 `984`、代码按钮指 `988`，而源码里分别是 `983` 和 `987`——`984` 是批注的续行、`988` 是空行。

现在 `lib/htmlcheck.py` 增加了「反读源码」一段：读 `content/targets.json` 取 `target_id → note_id/snippet`，再独立打开 `data-path` 指向的最终源码文件，按 `data-kind` 核对：

| `data-kind` | 断言 |
|---|---|
| `note` | 该行必须包含 `[SG2:<note_id>]`（批注按钮必须落在首行，不能落在续行） |
| 其他 | 该行必须命中 target 的 `snippet` 片段（允许行尾原生注释、允许 `if `/`for ` 前缀、允许多行 snippet 落在任一 token 行） |

另外报 `SRC_MISSING`（文件不存在）与 `SRC_LINE_OOR`（行号越界）。

**判据为什么用「包含」而不是「整行相等」**：`snippet` 不一定是整行。夹具里就有一条只写条件表达式的 `snippet`（`len(agentInput.ToolParameters) > 0 && …`），实际源码行是 `if len(…) > 0 && … {`；多行条件还有把片段拆到下一行的情况。若要求整行相等，会把正确的目标判成错位——这一版最初就是这么错的，`33_published_intact` 直接红了。改成归一化后包含，三种情形同时成立；因为只校验数据源已经选定的那一行、不做检索，包含判断不会放宽定位。

**反例自测**：把 `dag.html` 里 s5 批注按钮的 `data-line="983"` 改成 `984`（模拟一次源码变更后的陈旧页面），检查器立刻报

```
NOTE_LINE_MISMATCH | orchestrator_router.go | src_line 984
  actual: // 工具、依赖、consumes/produces、tool_parameters 任一非空就算需要工具，命中就 break，不数命中几处
```

指出 984 是续行而非 `[SG2:router.simple-shape]` 首行。**这条能力不是摆设。**

当前实测：`check-html` → 18 页 / 101 步 / 144 唯一位置 / **0 error 0 warning** / 202 目标；`guide.py test` → **60/60**。

## 3.4 I.pages 独立审校的 14 条问题（已处理）

`_work/tasks/I.pages/1/issues.jsonl`（3 major / 11 minor），页面结论：01/04/07/08/11 通过，03/09/10 需返工。

已改到页面源的：

| 编号 | 页面 | 改法 |
|---|---|---|
| 03（major） | 03-gateway | 启动期「非空即生效」与请求期「严格等于 `1`」拆成两段；标题改为「设成 1 又不设环境名」 |
| 11（major） | 09-cross-cutting | 路由那行原是 `—/1`，拆成三行：事件发送 5s/1、配置读取与 DecomposeTaskActivity 60s/3、recommendStrategy 10s/2 |
| 12（major） | 10-tradeoffs | 正文 6 处手写行号全部重核：1059→1064、502→480、961→969、180 不变、475→453、363→368、529→525 |
| 01 | 01-architecture | 注册名断言收窄为「两侧必须同一规则产出」 |
| 02 | 01-architecture | 标题补「Qdrant 可选」 |
| 04 | 03-gateway | 「不生产事件」补评审接口写 Redis Stream 的例外，并补 llm-service / auth service 两个客户端 |
| 05 | 04-orchestrator | 预算账本每 Worker 一份与写队列全局共用拆开写 |
| 06 | 04-orchestrator | Temporal 客户端失败后果改为「无限重试、进程不退、提交返回 Unavailable→500」 |
| 07 | 07-agent-core | 「三处 tx.send」改为 8 处，并列出 5 个收尾与错误帧 |
| 09 | 07-agent-core | `tool`/`tool_name`/`name` 三个别名键依次取，都没有才判单一工具 |
| 10 | 08-llm-service | 补 `use_preset_tools=true` 时 `[]` 也继承 preset 的例外 |
| 13 | 10-tradeoffs | 三份 `needsTools` 不是逐字相同（router 多 `rolePresent`），阈值 0.3 属紧邻的 `isSimpleTask` 不属 `needsTools` |

**两条是陈旧快照造成的假警报**（08、14）：审计时 `07-agent-core s1` 的代码按钮指 1250 的日志行、`10-tradeoffs s2` 指 131 的 `ToolExecutions`，重建后实测已分别是 1248 的条件与 127 的 `Success: true`。`targets.json` 里 `rs.exit-tool-calls`、`simple.success-construct` 本来就是对的。这与 §3.3 记录的构造陈旧问题同源。

## 3.5 Zed 真实点击：10 组 / 21 次，全部通过

`_work/tasks/R.zed/1/zed-samples.json` + `report.md`。21 次真实点击 **PASS 21 / FAIL 0 / UNCONFIRMED 0**，覆盖 §9.4 要求的全部类型：

| 类型 | 页面·step | 落点 |
|---|---|---|
| Go 声明 | 02-traces/dag s5 | `orchestrator_router.go:983 / 987` |
| Go 条件（深层页） | 09-cross-cutting s3 | `manager.go:818 / 820` |
| Go 调用 | 03-gateway s1 | `main.go:293 / 295` |
| Go 等待 | 05-workflows s3、02-traces/research s5 | `simple_workflow.go:335/347`、`research.go:5331/5328` |
| Rust | 07-agent-core s6 | `grpc_server.rs:1674 / 1752` |
| Python | 08-llm-service s1 | `main.py:177 / 179` |
| 同名调用消歧 | 05-workflows s3 vs 01-architecture s1 | 分别落到 `simple_workflow.go:335` 与 `registry.go:115`，未串档 |
| 共享文件多页引用 | 02-traces/simple-task s4 + 04-orchestrator s6 | 两页都打到 `service.go:1093` |

方法：Hermes 侧无头起不了 `zed://`，改自建有头独立 Edge（独立 profile）+ CDP 真实点击页面按钮，链接由页面 `guide.js` 生成而非手拼；行号从 Zed 面包屑与右上角光标读取，`line_text` 逐条与仓库同位置校验（21/21 一致）。

两个坑记在这里：① Zed 窗口最小化时截图会拿到旧帧，造成两次「假失败」，抽验必须在非最小化状态读数；② 抽验期间页面被并发重建，`data-line` 漂移（984→983、1222→1220 等），所以 expected 一律取点击瞬间的 DOM。

## 3.6 受保护注释的 26 行误删与恢复

I.legacy 审校报告「33 行普通双语注释被连带删」。我用三轮收紧的判据核实，最终确认 **26 行 / 9 个文件** 是真丢：

| 文件 | 行数 | 内容 |
|---|---:|---|
| `activities/simple_task.go` | 4 | `return ExecuteSimpleTaskResult{` 上方的“返回完整结果…持久化交给 workflow”中英对 |
| `skills/models.go` | 2 | `type Skill struct` 的文档注释 |
| `workflows/orchestrator_router.go` | 1 | `// 生成只含单个 subtask 的简单 plan` |
| `strategies/dag.go` | 2 | `// Emit WORKFLOW_COMPLETED before returning` 中英对 |
| `api/agent.py` | 2 | `forced_tool_calls` 顺序执行说明 |
| `config.py` | 3 | 阶段专用模型覆盖的三个字段说明 |
| `tools/builtin/bash_executor.py` | 4 | `SAFE_ENV_VARS` 的 SECURITY 警告中英对 |
| `rust/…/grpc_server.rs` | 6 | TOOL_PARALLELISM / ENFORCEMENT / minimal context 三组 |
| `rust/…/llm_client.rs` | 2 | `extract_token_split` 的 `///` 文档 |

**判据为什么收窄了三次**：先按注释行集合做差得 1116 行——Python 分支没排除 `[CH` 旧块；排除 Gemini 标记后得 39 行；再排除“原文仍在文件里”的（被合并成一行）得 32 行；最后按**去掉注释符后的正文**比对，避免把 `// A / B` 这种合并行算成丢失，得 26 行。

**恢复方式**：按 HEAD 里每段注释后面紧跟的那条语句做锚点，在内存副本上先验证 26 行各出现恰好一次、`gofmt`/`ast` 通过，再落盘。两处（`orchestrator_router.go`、`config.py`）的 SG2 批注正好插在中英对照中间，按“插在 SG2 之前”恢复，保住中英相邻。其余各处与上方 SG2 批注之间留一个空行，避免 `//` 行被并入文档注释。

**复验**：同一判据重跑 → `仍缺失的普通注释行: 0`；Go/Rust/Python 编译解析全过。

## 3.7 书章反查表的三处修正

| 章 | 原声称 | 改为 | 依据 |
|---|---|---|---|
| 07 上下文工程 | 有直接实现 | **部分对应** | 本行差异列自己写着压缩链 422 全程不通，与“有直接实现”矛盾；窗口裁剪与按轮重拼两层成立 |
| 35 上下文压缩 | 有直接实现 | **部分对应** | Go 传 `target_tokens=窗口×0.375`（最小 3000）恒大于 Python 的 2000 上限，默认配置下一次摘要也没生成过 |
| 33 Building on the Harness | 部分对应（机制列举证三处注释） | 机制列重写 | `grep -rin harness` 在源码零命中——旧版把 ReactLoop 称作 harness 的那段导读**已在本次清理中删除**，引证过期 |

统计行同步改为「有直接实现 30 章，部分对应 14 章，仅概念相关 0 章，当前检索范围未发现 0 章，仓库范围外 1 章」，与逐行计数完全一致（合计 45）。

## 3.8 两份清单的最终统计（§11.4）

### 旧块处置表 `_work/reports/legacy-blocks.jsonl`

| 项 | 值 |
|---|---:|
| 总块数 | **659** |
| delete | 98 |
| rewrite | 539 |
| reuse | 13 |
| not_legacy（字符串/docstring 内误报） | 9 |
| 已执行批次 | **650 / 659**（9 条 not_legacy 本就不该删，无批次） |
| rewrite 有承接证据 | **539 / 539，零缺口** |
| ├ 1:1 精确到单条批注 | 33 |
| ├ 同文件/跨文件定注 | 10 |
| └ 批次级（同批次同文件候选） | 496 |

**关于那 496 条批次级承接**：回执里没有 `block_id`，只有 `note_id`/`file`/`orig_sha256`；删除步只有 `bytes_removed`。用 `bytes_removed == bytes` 能定到「哪个批次删了这块」，但同一批次常在同文件插入多条批注，无法 1:1 归属。所以 `landing` 记的是候选列表，`landing_rule` 明写这是批次级证据，不冒充精确映射。10 条曾无候选的，逐条到源码里找到了真正承接的批注（如 `lb-6c110361c0` → `go6.citation.immutability-check`、`lb-540d7fb795` → `go6.debate.string-synthesis`）。

### 决定覆盖表 `_work/reports/decision-coverage.jsonl`

| 项 | 值 |
|---|---:|
| 总决定数 | **143** |
| covered（原有且准确） | 56 |
| covered_new（本轮补注/映射） | 80 |
| fixed（原讲错已改） | 7 |
| 有待核 | **0** |
| 有 `review` 审校判定 | **143 / 143** |
| 有 `note_path` 实际位置 | 142 / 143（余 1 条缺陷已消解、无承接批注） |

按模块：workflows 43、rust 38、gateway 23、orchestrator 17、python 12、activities 9、validation 1。

### 全书统计口径

| 项 | 值 |
|---|---:|
| 源码批注唯一 ID | **907** |
| 目标映射（targets.json） | **171** |
| 双入口按钮（成品 HTML 的 `data-path`） | **202** |
| 阅读步骤 | **101** |
| 唯一代码位置 | **144** |
| 正式页面 | **18** |
| 模块目录 | 11 |
| 书章 | 45（30 有直接实现 / 14 部分对应 / 1 仓库范围外） |

`zed://` 在成品 HTML 里出现 **0** 次——链接由 `assets/guide.js` 在运行时用 `data-path`/`data-line` 拼出；静态属性才是可核验的真身，202 就是按它计数的。

## 3.9 书章表 15–20、36–45 的逐条核对

这 16 章的独立审校子代理连续六次被截断（目录全空），改由主代理逐条读源码核对。结论：**分类无一需要改动**，描述层修正四处：

| 章 | 原描述 | 实际 | 依据 |
|---|---|---|---|
| ch16 | SupervisorWorkflow 把子任务逐个交给 SimpleTaskWorkflow | 平凡/零子任务计划会整份转交 `strategies.DAGWorkflow` | `supervisor_workflow.go:480` `ExecuteChildWorkflow(ctx, strategies.DAGWorkflow, …)` |
| ch16 | p2p 里有 MessageTypeDelegation 作为委托消息类型 | 常量已声明但**全仓无生产者**，实际发送只用模型给的 `stepResult.MessageType` 或 `MessageTypeInfo` | `p2p.go:26` 唯一定义处 |
| ch16 | 父侧用 RegisterChildWorkflow 登记以便转发暂停/取消 | 研究早路由是例外，不登记、父流程直接阻塞在 `childFuture.Get` | `orchestrator_router.go:266` 原批注已指出 |
| ch19 | 合成触发另有旁路判据（SuggestedTools 含 web_search 或响应以 `{`/`[` 开头） | 该旁路长在 **SimpleTaskWorkflow** 上，不是 ResearchWorkflow 的通用机制 | `simple_workflow.go:505` `wf.simple-synthesis-trigger` |
| ch20 | workspace 配额只有网关知道，绕过网关的路径不受约束 | 网关 `checkWorkspaceQuota` **定义但从未调用**（两处提交路径都写「推迟到 Phase 2」）；真正生效的是 Rust 的 `WORKSPACE_MAX_SIZE_MB`（默认 500MB、按 session 字节、事后判定） | `task.go:1749` 定义 vs `:615/:750` 推迟注释；`grpc_server.rs:1233` |

其余 12 章（15、17、18、36–45）的描述与源码一致，包括 ch18 已经写明的「moderateDebate 直接 return、投票不参与决策」、ch36 的「预算判定在执行之后」、ch42 的「没有按 agent 心跳判死的组件」、ch45 的「图被剔出上下文、只有文字观测」。

## 3.10 一次行尾回归与修复（`comment_only` 131/140 → 140/140）

恢复那 26 行普通注释时，我按「文件前 3000 字节里出现 `\r\n` 就当整份 CRLF」判定行尾并整文件回写。这 9 个文件在 HEAD 上是**纯 LF**（`crlf` 计数为 0），于是每一行都被换成了 CRLF：

```
simple_task.go          HEAD crlf=0/128   →  NOW crlf=139/139
models.go               HEAD crlf=0/94    →  NOW crlf=73/73
orchestrator_router.go  HEAD crlf=0/1876  →  NOW crlf=1611/1611
dag.go                  HEAD crlf=0/1519  →  NOW crlf=1435/1435
agent.py                HEAD crlf=0/6195  →  NOW crlf=6053/6053
config.py               HEAD crlf=0/148   →  NOW crlf=129/129
bash_executor.py        HEAD crlf=0/368   →  NOW crlf=337/337
grpc_server.rs          HEAD crlf=0/2128  →  NOW crlf=2101/2101
llm_client.rs           HEAD crlf=0/582   →  NOW crlf=590/590
```

后果是 `git diff` 把整份文件算成重写（`+14627/−18680`），`check_comment_only` 从 140/140 掉到 **131/140 并报 9 个 `TOUCHED`**，看起来像业务逻辑被改——而实际内容一个字符没变，只是行尾全换了。

**修法**：这 9 个文件按 HEAD 的行尾约定（纯 LF）重存，内容一字不动。复验：

```
git diff --shortstat HEAD -- go python rust           → 140 files, +2460 −6513
git diff --ignore-cr-at-eol --shortstat HEAD -- …     → 140 files, +2460 −6513   （两口径一致）
混合行尾文件数                                         → 0
comment_only                                          → 140 / needs_review=0
```

两口径相等即证明没有行尾噪声残留，`+2460/−6513` 是真实增量。9 个纯 LF 文件正是被修复的那批，其余 131 个原本就是 CRLF。

**教训**：整文件回写前必须按 `git show HEAD:<file>` 实测该文件的行尾，逐行沿用，不能用「文件里出现过 CRLF」推断全局；写完立刻比 `--shortstat` 与 `--ignore-cr-at-eol --shortstat`，两者不等就是行尾被动了。

## 3.11 可维护性三项实测（§11.2）

| 项 | 做法 | 结果 |
|---|---|---|
| 重建幂等 | 连跑两次 `guide.py build`，对全部 `.html` 求 sha256 汇总 | 两次 **`f6fc816d…d39ed`** 完全相同 |
| 源码变化触发重算 | 往 `simple_workflow.go` 末尾追加一个空行（不碰任何语句），再跑 `build` | 立刻 **`STALE_REPORT`**，点名 `go/orchestrator/internal/workflows/simple_workflow.go` 的 `simple.start-activity`，提示「源码或位置变更，重新运行 verify-targets --strict」 |
| 恢复后可用 | 还原字节（hash 与改动前一致）再 build | 正常输出 18 页 |

第 2 条是「日后改代码只需重算链接」的硬证据：不是靠文档约定，而是构建器自己会拒绝用过期报告渲染。

## 3.12 入口完整性与离线（§3、§8.1、§8.2）

- 首页 `index.html` 直链 **18** 个页面，与 `content/pages/` 声明的 18 个源一一对应；**无孤页、无二级不可达**。
- 全站 HTML 的外部资源引用：成品页 **0**；唯一的 `https://cdn.example.com/app.js` 在 `tools/tests/fixtures/site/index.html`，是「远程资源必须被拦下」这条用例的**故意夹具**，不是成品页。
- 样式、脚本、SVG 全部本地引用（`assets/`），双击 `index.html` 即可离线阅读。

## 3.13 文档绑定核查（§7.1「不插在文档与声明之间」）

「不把 `[SG2:]` 插进文档注释与声明之间」这条规则，语法闸拦不住——`//` 行插在声明上方语法完全合法，`go/parser` 会把它当成该声明的文档。所以单独扫了一遍：

判据：对每个顶层 `func`/`type`/`var`/`const`，向上收集连续 `//` 行成一组，看组里有没有 `[SG2:`。

**Go（231 个文件）发现 5 处违规**，SG2 块与原生文档连成一组、会被 `go doc` 当成类型说明：

| 文件 | 声明 | 违规形态 |
|---|---|---|
| `control/signals.go` | `const (` | 2 行 SG2 压在 `// Signal names for workflow control …` 上方 |
| `control/signals.go` | `type WorkflowControlState struct {` | 2 行 SG2 压在类型文档上方 |
| `strategies/types.go` | `type TaskInput struct {` | 2 行 SG2 压在类型文档上方 |
| `strategies/types.go` | `type Message struct {` | 2 行 SG2 压在类型文档上方 |
| `strategies/types.go` | `type TaskResult struct {` | 2 行 SG2 压在类型文档上方 |

修法：把 SG2 块整体移到原生文档**之前**，中间留一个空行隔开——声明前最后一行回到原生文档，SG2 不再属于 doc 组。

复验：

```
doc 组含 SG2 的声明: 0
  const (                            上一行: // Signal names for workflow control / …
  type WorkflowControlState struct { 上一行: // WorkflowControlState tracks pause/cancel state …
  type TaskInput struct {            上一行: // TaskInput represents the input to a workflow / …
  type Message struct {              上一行: // Message represents a conversation message / …
  type TaskResult struct {           上一行: // TaskResult represents the result of a workflow execution / …
Python：def/class 紧上一行是 SG2: 0
Rust：doc 组含 SG2: 0
```

同一个坑第二次出现：这两次移动又触发了行尾翻转（`signals.go` 与 `types.go` 在 HEAD 也是纯 LF），`--shortstat` 与 `--ignore-cr-at-eol --shortstat` 差出 96 行。按 HEAD 行尾重存后两口径同为 `+2467/−6513`。

## 3.14 浏览器视觉与交互实测（§11.2「浏览器与图」）

先前那轮浏览器审计只覆盖了链接与可达性（18 页 / 202 zed 链接 / 0 畸形 / 0 死锚 / 0 外链），明确没做视觉与交互项。本轮用真实浏览器补齐：

| 项 | 做法 | 结果 |
|---|---|---|
| **明暗主题** | CDP `Emulation.setEmulatedMedia` 切换 `prefers-color-scheme`，读 `body` 计算样式 | 深色 `rgb(22,24,28)` / 浅色 `rgb(255,255,255)`，**确实不同** |
| **分屏/窄屏** | `setDeviceMetricsOverride` 到 380px 宽，读 `scrollWidth` 与按钮宽度 | 无横向溢出（`overflowX: false`），按钮自适应到 105px，`code.loc` 溢出 0 |
| **中文长路径** | 检查 58 个 `code.loc` 元素是否溢出容器 | **溢出 0**，`overflow-wrap` 生效 |
| **键盘焦点** | 真实 Tab 键连按 6 次，读每个焦点元素的计算 `outline` | **6/6 有可见焦点框**，首个是「跳到正文」跳转链接 |
| **SVG 文字遮挡** | 对 `architecture.svg` 的 34 个 `<text>` 逐个 `getBBox()` 比对 `viewBox` | **越界 0**（`oob: 0`） |
| **复制失败回退** | 读 `guide.js` 的 `copyText` / `legacyCopy` 回退链 | 三级：`navigator.clipboard` → `execCommand('copy')` → `showToast('浏览器不允许自动复制。请手动选中这段文字：'+text)`，**不谎称成功** |

两个测法上的坑记在这里：① `file://` 下 CSSOM 读不到跨源样式表，`document.styleSheets[].cssRules` 会抛异常，据此判「没有深色媒体查询」是错的——要看 `assets/style.css` 源文件；② 用 JS 的 `el.focus()` 测不出 `:focus-visible`（程序化聚焦不触发该伪类），必须用 CDP `Input.dispatchKeyEvent` 发真实 Tab 键。

## 3.15 每个改动文件的前后 hash 与可逆记录（§11.2「源码保护」）

§11.2 要求「第 7 节每个实际修改文件都有前后 hash、可逆记录」。原先只有走 `annotate.py` 的批次有 `changes/*/applied.json` 回执；手工做的三类编辑（26 行注释恢复、行尾复原、5 处文档绑定移动）没有回执，等于无法逆向。

补 `_work/reports/manual-edits.jsonl`（14 条），逐条记 `file` / `kind` / `operation` / `before_sha256`（HEAD 版）/ `after_sha256`（当前）/ `reversible` / `receipt_note`。三个类别：

| kind | 文件数 | 可逆方式 |
|---|---:|---|
| `restore-comments` | 9 | `git show HEAD:<file>` 取回原文，再按 `B8.restore-comments/1/plan.json` 的锚点重插 |
| `doc-binding` | 2 | 把 `[SG2:]` 块移回原生文档注释之后并删掉空行 |
| `insert-note-only` | 3 | 删掉这些 `[SG2:]` 整行即还原 |

那 3 个 `insert-note-only` 是核对时查出来的漏网文件（`activities/persistence.go`、`python/llm-service/main.py`、`rust/agent-core/src/main.rs`）——早前批次插的批注，`changes/` 里没有对应目录。逐行看 `git diff` 确认只增了 7 条 `[SG2:]`（`persist.queue-noncritical`、`act2.persist.queue-full-not-error`、`py2.provider-init-mapping`、`py2.redis-lazy-silent`、`py.mount-no-prefix`、`rs2.grpc-hardcoded`、`rs2.port-no-auth-sandbox`），没碰任何代码。

覆盖率复算：

```
改动文件 140
annotate 回执覆盖 137
手工回执覆盖     14
两者合计覆盖    140    ← 零缺口
```

C 报的两处也经我独立核实成立，都在 `02-traces/tools.html`：

**冲突 1｜把 Python 工具循环说成只属于 Go 直连路径。** 页面原文写「Python 工具循环只属于 Go 直连 `/agent/query` 的 HTTP 路径」。但 `grpc_server.rs:1332` 的 `has_suggested_tools = !req.available_tools.is_empty()`，`:1390-1398` 在它为真时把 `available_tools` 随 `query_agent` 交给 Python，Python 侧 `agent.py:2358` 的 `_execute_and_format_tools` 照常执行工具。所以走 Rust 的请求一样会落到 Python 的工具循环里。已改为：Rust 自己执行工具的只有 `execute_direct_tool` 与 `execute_tool_calls` 两个出口；其余请求只要 `available_tools` 非空就把名单送到 Python，工具循环在 Python 里跑，与调用方是不是 Go 直连无关。

**冲突 2｜把一批调用当成并发、并说顺序不可靠。** 页面原文写「并发调用不要按顺序猜结果……结果被拼成一段文本，没有保留每个调用的 ID……不能依赖顺序」。但 `agent.py:3158` 是 `for call in tool_calls:` 逐条 `await`，整个函数没有 `gather` / `create_task`；`:3640` 用 `"\n\n".join(formatted_results)` 按调用顺序拼接，`:3470` 的通用成功格式是 `f"{tool_name} result:\n{formatted_output}"`，带工具名。已改为：一批调用逐条串行、墙钟时间等于各自耗时之和；结果按调用顺序拼接且每段带工具名，所以**顺序可以当配对依据**；真正缺的是 `tool_call_id` 与参数原文。

同一处还改了表格末列：`格式丢了调用 ID，并行调用无法逐一配对` → `丢了 tool_call_id 与参数原文；顺序和工具名还在`。

修完后再扫一遍全库，发现**同一处矛盾的措辞还散在另外两页**，一并改了（这是三路审校之外、由我复查发现的一批）：

| 位置 | 原措辞 | 问题 | 已改为 |
|---|---|---|---|
| `02-traces/tools.html` | 「窜行 `await`……所以**并行调用**的墙钟时间等于各自耗时之和」 | 既说窜行又说「并行调用」，自相矛盾 | 「总耗时是各工具耗时之和，没有并行收益」 |
| `08-llm-service/index.html` | 同一句同型问题 | 同上 | 同上 |
| `11-book-index/index.html` | 「并行调用的结果也没有 `tool_call_id` 配对」 | 错：Rust 回给 Go 的 `ToolResult.tool_id` **填的是工具名**（`grpc_server.rs:206` 的注释写明），有配对字段，只是没有独立调用 ID | 「`tool_id` 填的是工具名，协议里没有独立调用 ID，同一轮同名工具调两次只能按数组顺序对；Python 那条路径另说」 |

11 页同段里「把各工具耗时之和当 `latency_ms`、墙钟时间只进日志」这句经核实无误：`grpc_server.rs:756` 是 `cumulative_ms += r.dur_ms`、`:824` 写入 `latency_ms`，而 `:805` 算出的 `wall_ms` 只出现在 `:807-810` 的日志里。

复扫确认：`并行调用的墙钟时间` 与 `并行调用的结果也没有` 在 18 页里各 **0** 处，新表述在 tools 与 08 两页一致（2 处）。

C 另外核了四项并判为不冲突，其中一条与我先前的独立核对一致：`use_preset_tools` 只出现在 `agent.py:1762-1776`，`go/` 与 `rust/` 里零写入点，所以 07 的「从这条路径到不了」成立；Rust 侧 `llm_client.rs:21` 用 `#[serde(rename = "allowed_tools")]` 且 `:152` `.unwrap_or_default()`，序列化永远给数组、不会给 `null`。
## 3.18 §9.3 七类回归的覆盖对账

§9.3 列了七种「必须能发现」的回归。逐个对到实际用例，缺的补上：

| §9.3 要求 | 对应用例 | 状态 |
|---|---|---|
| 错语句必须失败（旧页把 `OrchestratorWorkflow` 指向 `const (`） | `08_kind_mismatch`、`09_kind_mismatch_body_statement` | 已有 |
| 同名调用要靠文件/函数/分支消歧 | `02_ambiguous`、`03_ambiguous_real_file`、`06_scope_wrong_function`、`07_scope_wrong_receiver`；夹具 `dup.go` 就是同函数内两句相同 `if` | 已有 |
| 同一 workflow 内早路由与常规分支都调 `SimpleTaskWorkflow` | `03_ambiguous_real_file` + 真实目标全量解析（171/171 唯一命中） | 已有 |
| 插入批注/删旧块/换行尾/多页引用后重算一致、旧行号报过期、重跑不再变 | `12_idempotent`、`13_crlf_lf`、`58_apply_twice_is_noop` | 已有 |
| 删除命中、复制歧义、只在注释或字符串、交换按钮、删一步、改显示行号必须失败 | `04_comment_only`、`05_comment_and_string_only`、`28_published_step_removed`（`STEP_SET`）、`29_published_buttons_swapped`（`ENTRY_MISMATCH`）、`30_published_copy_or_visible_line` | 已有 |
| **路径含空格、中文、`#`、`%`、字面 `%20`；首页/二级/更深；改名换盘；带 `#片段`** | **`61_zed_path_roundtrip`（本轮新增）** | **补上** |
| 从不同深度进入、仓库改名或换盘符 | `19_check_html` 的 `ROOT_PREFIX_WRONG`、`HARDCODED_ABS_PATH`；`repo_root_prefix` 按 `/` 计数，与目录名无关 | 已有 |

第 6 行此前只有 `10_path_escape`（只测穿越），编码往返是空白。新增用例的做法是不复制实现：从产品 `assets/guide.js` 里按花括号配对抽出 `encodeZedPath` 与 `buildZedUrl` 原文，交给 `node` 执行，断言七类路径与五类必须拒绝的输入。

覆盖与结论：

```
中文目录      → %E4%B8… → 还原一致
含空格        → %20     → 还原一致
含 #          → %23     → 还原一致
含字面 %      → %25     → 还原一致
含字面 %20    → %2520   → 还原为 %20，不是空格
深层 a/b/c/d  → 前缀不受深度影响
盘符 D:       → 首段保持字面，不变 D%3A
拒绝：盘符注入 / 绝对路径 / ../ 穿越 / 空根 / 行号 0 / 非数字行号
```

**判别力（负向对照，四种破坏都被抓出）**

| 破坏 | 结果 |
|---|---|
| 去掉 `encodeURIComponent` | 失败：`字面百分号: 解码失败`、`字面%20: 还原成 …/literal name/x.go` |
| 盘符不还原 | 失败：`盘符没有保持字面：zed://file/D%3A/…` |
| 不拒绝绝对路径 | 失败：`绝对路径 没被拒绝` |
| 不拒绝 `../` 穿越 | 失败（断言抛出） |

去编码这一条正好复现 §9.3 点名的「字面 `%20` 被误解成空格」，说明这条用例不是空跑。

`61_zed_path_roundtrip` 依赖 `node`。本机有 Hermes 自带的 `node-26.12.1`；若在无 node 的环境运行，该用例会明确失败并提示「本机没有 node，这条路径往返未测（不能算通过）」，不会静默算过——按 §13，这属于环境限制下的未测项，必须单列而不是伪称通过。

## 4. 受保护内容审计（本轮修复的真实缺陷）

### 4.1 发现

对照首次基线（HEAD `cf77a03` 的 130 个源文件）逐段复核历史删除回执，发现**旧块指纹连带吞掉了 28 段普通双语注释、共 77 行**，分布在 13 个 Python 文件。例：

- `config.py` 28-29：`# Redis configuration` / `# Redis 配置`
- `api/tools.py` 407-408：`# Register built-in tools` / `# 注册内置 tools`
- `file_ops.py` 54-57：`# SECURITY: Match Rust validation…` 四行

这些是项目自己的文档注释，不是 Gemini 教学块。**早期报告「485 段全部含 [CH，受保护内容无损」的结论是错的**——它只检查了段内是否含标记，没检查段内是否还有别的注释。

### 4.2 修复

按 baseline 原始字节逐段插回（`_work/reports/B8/ordinary-restore-applied.json`）：

| 文件 | 恢复行数 |
|---|---:|
| `api/agent.py` | 20 |
| `tools/builtin/file_ops.py` | 14 |
| `api/tools.py` | 10 |
| `api/context.py` | 2 |
| `config.py` | 5 |
| `mcp_client.py` | 4 |
| `tools/base.py` | 4 |
| `tools/builtin/browser_use.py` | 6 |
| `tools/builtin/python_wasi_executor.py` | 6 |
| `tools/builtin/session_file.py` | 2 |
| `tools/registry.py` | 4 |
| `llm_provider/manager.py` | 2 |
| 合计 | **77** |

校验：25 个 Python 文件 `ast.parse` 全部通过；28 段首行均在盘上。

另 2 段（`config.py` 66-68、`bash_executor.py` 46-49）经判定落在旧教学块内，属可删内容，未恢复。


### 4.3 漏删残留（用户当场指出的缺陷）

`api/agent.py` 有 3 处 Gemini 教学块的 `[CH..]` 标题行早前被删，但**正文（1–5 编号项 + `═══` 围栏）留在源码里**，形成没有标记的孤儿块：

| 位置 | 现状 |
|---|---|
| `agent.py:1297-1302`（原文） | 已删；SG2 `py.ch-agent.003` 现在直接贴在 `render_system_prompt(` 上方 |
| `agent.py:1477-1481` | 已删；SG2 `py.ch-agent.004` 直接贴在 `messages = [...]` 上方 |
| `agent.py:1523-1527` | 已删；SG2 `ch.agent.006` 直接贴在 `max_query_chars = max(...)` 上方 |

删除回执 `reports/B8/orphan-deleted.json`（前后 SHA-256）。全仓复查：同类「编号体+围栏」只剩 5 段，全部位于 `_SYSTEM_PROMPT` / `LEAD_SYSTEM_PROMPT` / 模块 docstring 内，删了会改字符串实参。

### 4.4 文档绑定修复

`I.special8` 独立复核判定 12 条 Go 批注「REWORK」：SG2 块被插在**原有文档注释与声明之间**，把 godoc 抢走。已修 6 处（`models.go`、`signals.go`×2、`types.go`×3）——把 SG2 块整体上移到文档注释之前，声明前的最后一行恢复为原文档注释。回执 `reports/B8/binding-fix.json`。

另 6 处（`skills.go`、`agent_selection.go`、`middleware_approval.go`、`tree_of_thoughts.go`、`persistence_helpers.go`、`types.go` 文件头）位于 `package` 与 `import (` 之间，是文件级说明，不抢任何文档，保留。

## 5. 静态与工具链

| 检查 | 命令 | 结果 |
|---|---|---|
| 目标定位 | `verify-targets --strict` | **171/171**，失败 0、歧义 0、映射失败 0 |
| 页面构建 | `guide.py build` | **18 页** |
| 成品检查 | `check-html` | 18 页 / 101 步 / 144 去重位置 / **202 目标** / error 0 / warning 0 |
| 工具回归 | `guide.py test` | **53/53**（含本轮新增 51–53 三条保护反例） |
| Go | `go build -buildvcs=false ./...` | 退出 0 |
| Python | 25 文件 `ast.parse` | 全部通过 |

批注：**848 条**（本轮 +72），全仓 ID 唯一，`dup = 0`。

### 5.1 本轮工具修复

| 缺陷 | 证据 | 修法 |
|---|---|---|
| 顶层声明（`type`/`const`）被当成可插点 | 测试 52 在修复前 FAIL | 从可插位置集移除 `decls` |
| 删除起点未校验是否为独立注释 | 测试 51 在修复前 FAIL | 删除前查 `comments` 集 |
| 块内局部单行注释被放行 | 测试 53 在修复前 FAIL | 要求整块完整（首尾定界符配对） |
| 块注释正文含 `/*` 字面量被误判 | `file_ops.py` 删除被拒 | 只认第一个 `*/` |
| 纯 `#` 空行被判非注释 | `agent.py` 删除被拒 | 允许单独 `#` |

修复前状态留证：`_work/reports/B8/guard-red.json`（exit_code 1，3 条失败）。

## 6. 三层链接验证

| 层 | 范围 | 结果 |
|---|---|---|
| 静态 | 202 个 `zed://` 目标 | 0 死锚、0 越界、0 路径不存在 |
| 浏览器 | 18 页逐页 `file:` 打开 | 0 畸形链接、0 远程资源、0 横向溢出 |
| 真实编辑器 | 6 个按钮实点 | 全部命中，见 §6.1 |

### 6.1 Zed 实点记录

`_work/reports/B8/zed-sample.json`，6 条（均为桌面 Edge 独立窗口中真实点击，读 Zed 标题 + 状态栏 + 该行内容）：

| 页面 | 步骤 | 按钮 | 期望 | 观察 |
|---|---|---|---|---|
| simple-task | s11 | 批注 | `simple_task.go:104` | 命中，`[SG2:simple.choose-forced-tools]` |
| simple-task | s11 | 代码 | `simple_task.go:106` | 命中，`if len(agentInput.ToolParameters)…` |
| simple-task | s15 | 批注 | `llm_client.rs:142` | 命中，`[SG2:rs.query-agent-url]` |
| simple-task | s15 | 代码 | `llm_client.rs:144` | 命中，`let url = format!("{}/agent/query"…)` |
| simple-task | s16 | 批注 | `agent.py:1189` | 命中，`[SG2:py.agent-query-entry]` |
| simple-task | s16 | 代码 | `agent.py:1191` | 命中，`async def agent_query(…)` |

**未验**：其余 181 个链接（202 − 21）按同一构造生成，未逐个实点。

## 7. 规则合规审计

`_work/tasks/B7.audit.rules/1/audit.py` 是审计器，但它读的是自己目录下的 `notes.jsonl` **快照**（774 条），不是当前源码。按 §13「不得用旧的完成标志代替本次验收」，本节数字改为**用同一套规则直接扫当前源码 907 条批注**得到。

| 规则 | 判据 | 当前命中 |
|---|---|---:|
| `BAD_NOTE_ID` | 只允许小写字母、数字、`.`、`-` | **0** |
| `FIRST_LINE_TOO_LONG` | 首句 > 230 字符 | **0** |
| `SINGLE_CLAUSE_FIRST_LINE` | 首句 < 45 字符且无分句符（`，、：；—`） | **0** |
| `BANNED_WORD` | 赋能/抓手/闭环/收敛/兜底/自适应/解耦 | **0** |
| `NAV_POINTER` | 下一站/第几步/详见第/见页面/HTML | **0** |
| `EMPTY_NOTE` | 首句去标点后为空 | **0** |
| `DUPLICATE_ID` | 同一 note_id 出现多次 | **0** |
| `BLOCK_TOO_LONG` | 批注正文 > 3 行 | **0** |
| `SG2_ON_CONTINUATION` | `[SG2:` 出现在续行 | **0** |

历史快照里的 66 条违规（57 禁用词 / 6 超长 / 1 单分句 / 1 导航 / 1 重复）本轮之前已逐条处理；本轮又抓出并改掉 4 条真实违规：

| note_id | 问题 | 处理 |
|---|---|---|
| `go6.streammsg.handoff-strings` | 首句 231 字，超 1 字 | 压到 202 字 |
| `go6.ctl.pause-query-then-signal` | 首句 264 字且结尾被截断（缺右括号） | 重写为 179 字并补完整 |
| `go6.reflect.eval-error-swallowed` | 首句 240 字 | 压到 195 字 |
| `rs3.route-by-tool-name` | 首句 21 字、无分句符，只剩结论 | 重写为 127 字，补上「只看名字不看参数」的误判点，3 行合 1 行 |

`BLOCK_TOO_LONG` 的判定需要块边界，用规则扫会误报 10 处——全是「批注 2–3 行 + 紧随其后的原生双语注释」，逐处 `git blame` 核实后确认为原生注释，不是批注正文，故记 0。

**关于「兜底」**：规范原文是「不写'赋能、抓手、闭环、收敛、兜底'一类**只有结论没有动作的套话**」，判据在有无动作。页面正文出现的「造兜底计划」「代码兜底 5」「兜底 360 秒」都在陈述具体行为，不按套话处理；`11-book-index` 里那句「…的闭环完整」只有结论没有动作，已改写为「schema 交给模型选 call、Python 本地执行、结果作为工具消息回填下一轮，这一圈在 /agent/query 的非流式路径里走通」。

## 3.16 同一输入再跑一次：产物稳定（§10 阶段 5）

阶段 5 要求「用同一输入再运行一次，源码、语义清单、页面和实际链接应稳定」。做法是不改任何输入，连续跑两次 `guide.py build`，再对 18 个成品页按文件名排序拼接后取 sha256：

```
第一次  ed2c9c3f27b9de41bf4f8c6f1f54cc05075d46f0cfc630a60c27bef925053290
第二次  ed2c9c3f27b9de41bf4f8c6f1f54cc05075d46f0cfc630a60c27bef925053290
18 files，两次完全一致
```

这不是「差不多」——字节级相同，说明构建没有把时间戳、随机顺序或未排序的字典遍历写进产物。

## 3.17 跨模块交叉审校（§10 阶段 5）

阶段 5 另要求「独立审校员再从首页按不同入口交叉阅读，专查跨模块矛盾」。这与阶段 3 的单页验收不是同一件事：单页各自都对，互相之间仍可能矛盾。

按三条入口分派了独立审校员（都从 `index.html` 出发，互不重叠）：

| 路线 | 覆盖 | 对齐的同一事实 |
|---|---|---|
| A | 01 / 03 / 04 / 提交路线 | 谁选 workflow、`ComplexityScore` 来源、三个标识何时产生、同步保存失败与 workflow 已启动的先后 |
| B | 05 / dag / research / swarm | `SimpleThreshold` 缺省值与判定方向、`needsTools` 三份差异、DAG 分流条件、分解失败的不同处理、收敛判据 |
| C | tools / 08 / 07 / 09 | 工具执行归属、`allowed_tools` 空语义、危险工具拦截点、用量两路来源、并行度来源、50051 鉴权 |

判定规则写死在派工里：冲突必须有两页原文 + 至少一边的源码证据；详略不同不算冲突；找不到就明说，不许凑数。产物分别落在 `_work/tasks/P5.cross.{a,b,c}/1/report.md`。

**结果**

| 路线 | 结论 | 处理 |
|---|---|---|
| A 提交与标识 | **无冲突** | 四页在「谁选 workflow、`ComplexityScore` 来源、三个标识、保存与启动先后、200 与结果」上一致，逐条附了源码位置 |
| B 引流与并发 | **1 处冲突** | 已修，见下 |
| C 工具归属与鉴权 | **2 处冲突** | 已修，见下 |

B 报的这处经我独立核实成立：

- **页面甲** `05-workflows/index.html`：「四条路线共享同一个 activity 池、同一个控制处理器」
- **页面乙** `02-traces/swarm.html`：「Swarm 主循环里没有暂停/取消检查点……只能逐个 agent 发关停信号」
- **源码**：`swarm_workflow.go` 里 `CheckPausePoint` / `SignalHandler` 命中 **0**，中断只靠 `:629` 的 `agent:<id>:shutdown`；而 `orchestrator_router.go:54` 建的 `ControlSignalHandler` 只给 template（`:223`）、research（`:576`）、dag（`:1220`）等注册子流程，Swarm 那条早路由不注册
- **哪边错**：甲
- **已改为**：「四条路线共用同一个 activity 池；控制处理器只有 DAG、Research、Template 装（simple 也装），Swarm 不装——它没有暂停/取消检查点，只能逐个 agent 发关停信号。」

核实过程中差点被自己的 grep 误导：`template_workflow.go:92` 与 `simple_workflow.go:58` 用的是包级别名 `ControlSignalHandler`（`control_signals.go:9` 的 `type ControlSignalHandler = control.SignalHandler`），只搜 `control.SignalHandler` 会漏掉它们，从而误判「只有 DAG 和 Research 装了」。

## 8. 未完成项（不声称全部通过）

这一节只列**确实没做到**的事，不列已经做完的。

1. ~~78 条决定缺口~~ —— **该闸门现已打开**：143/143 全部闭合，零缺口、零待核。
2. ~~57 条禁用词批注~~ —— 已清零：907 条批注中禁用词命中 **0**。
3. ~~6 条超长批注~~ —— 已清零：超 3 行的 SG2 块 **0**。（曾误报 10 处，实测是把紧随其后的原生双语注释算进去了。）
4. **9 处受保护旧块**保留原文——全在 SQL 字符串、模型提示词、docstring 内，删掉会改程序行为，按 §7.2 记误报，事实靠同文件其它批注承接。
5. **202 个链接中只实点了 21 个**（10 组，PASS 21 / FAIL 0）。其余按构造同源（同一 `data-path`/`data-line` 生成逻辑），但**没有逐个点过**，不得声称全部验证。
6. **496 条改写的承接是批次级证据**：回执无 `block_id`，只能定位到「本批改写了这些文件」，做不到 1:1。另外 33 条有逐块精确锚点、10 条有定注。`landing_rule` 已按强度写明，未伪造成 1:1。
7. **运行期行为未实测**：按红线不启动任何服务，因此「批注描述的行为」只有静态代码证据 + 编译通过，没有运行时观测。

## 9. 可复现命令

```bash
cd D:/F/ZedProjects/Shannon
export PYTHONDONTWRITEBYTECODE=1

python study-guide-2/tools/guide.py verify-targets \
  --targets study-guide-2/content/targets.json \
  --notes study-guide-2/content/notes.json --strict \
  --out study-guide-2/_work/targets-report.json
python study-guide-2/tools/guide.py build
python study-guide-2/tools/guide.py check-html
python study-guide-2/tools/guide.py test

(cd go/orchestrator && go build -buildvcs=false ./...)
python -c "import ast,pathlib;[ast.parse(p.read_text(encoding='utf-8')) for p in pathlib.Path('python/llm-service').rglob('*.py')]"
```
