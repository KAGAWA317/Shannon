# B7 · SG2 批注规则合规审计

只读审计：未改源码、未改 `content/`、未跑 `build`/`apply`、无 git 写。全部写入只发生在 `study-guide-2/_work/tasks/B7.audit.rules/1/` 下。

## 口径与快照

- 范围：`go/`、`python/`、`rust/` 三个目录（跳过 `target`/`node_modules`/`vendor`/`build`/`dist`/`__pycache__`）。
- 审计期间仓库是**移动目标**：另一写入者正在批量删旧 `[CHnn]` 块（审计开始时全仓 40 行 `[CHnn]`，结束时 11 行）。为保证口径自洽，本报告基于 `study-guide-2/_work/tasks/B7.audit.rules/1/snapshot/` 这份冻结快照（419 个源码文件），不是实时工作树；`SG2_ROOT` 指回工作树即可复跑实时口径。
- 枚举方式：按语言做词法级行注释识别（Go/Rust 的 `//`、Python 的 `#`），字符串、原生字符串、`/* */` 内部出现的 `[SG2:` 不计入；快照结果 **774 条批注 / 135 个文件**，与快照内 `grep` 的 774 处一致。
- 一条批注 = 一个块：`[SG2:id]` 首行 + 紧随其后的连续同类注释行。终判前对 15 个「与既有中英双语 doc 注释粘连」的边界块逐个人工读源码判定（§5），行数按人工结论计。
- note_id 唯一性按全仓 ID 计；首行长度按去掉 `//`/`#` 标记与缩进后的文本计（含 `[SG2:id]` 前缀）。

## 1. 分类计数

| 规则 | 类别 | 条数 |
|---|---|---:|
| R1 | `BAD_NOTE_ID` | 0 |
| R2 | `BLOCK_TOO_LONG` | 6 |
| R3 | `SG2_ON_CONTINUATION` | 0 |
| R4a | `FIRST_LINE_TOO_LONG` | 0 |
| R4b | `SINGLE_CLAUSE_FIRST_LINE` | 1 |
| R5 | `BANNED_WORD` | 57 |
| R6 | `NAV_POINTER` | 1 |
| R7a | `EMPTY_NOTE` | 0 |
| R7b | `DUPLICATE_ID` | 0 |
| — | `STACKED` | 0 |
| obs | `DUPLICATE_BODY` | 1 |
| | **合计（记录数）** | **66** |

- 硬违规 **65** 条，落在 **64** 条批注、**39** 个文件上。
- 软记录 **1** 条（`DUPLICATE_BODY`，不属 7 条规则，单列观察）。
- **0 违规的五项**：R1 字符集、R3 续行 `[SG2:`、R4a 首行超长、R7a 空注释、R7b 重复 ID。全仓 774 个 ID 两两不重（跨文件也不重）；最长首行 225 字符（阈值 230，`p95`=164）；首轮全仓 `grep` 为 772 处、快照为 774 处，差值出现在审计期间的并发写入窗口内。

## 2. 违规分布

| 语言 | 批注数 | 硬违规条数 |
|---|---:|---:|
| go | 620 | 54 |
| python | 94 | 8 |
| rust | 60 | 3 |

禁用词分布：`兜底` 46、`收敛` 10、`解耦` 1（`赋能`/`抓手`/`闭环`/`自适应` 全仓 0 命中）。

## 3. 每类前 5 例

### `BAD_NOTE_ID`（R1，0）— note_id 含下划线/大写/非法字符

无。

### `BLOCK_TOO_LONG`（R2，6）— 注块超过 3 行

- `go/orchestrator/internal/workflows/strategies/scientific.go:569` `[go6.sci.cot-config-effects]` · 4 行（569-572，视觉块 4 行）
- `python/llm-service/llm_service/api/completions.py:192` `[py6.completions-stream-done]` · 4 行（192-195，视觉块 4 行）
- `python/llm-service/llm_service/tools/builtin/bash_executor.py:281` `[py6.bash-exec-no-shell]` · 4 行（281-284，视觉块 4 行）
- `python/llm-service/llm_service/tools/builtin/sandbox_client.py:33` `[py6.sandbox.channel]` · 4 行（33-36，视觉块 4 行）
- `python/llm-service/llm_service/tools/builtin/sandbox_client.py:364` `[py6.sandbox.exec]` · 4 行（364-367，视觉块 4 行）

### `SG2_ON_CONTINUATION`（R3，0）— 续行重复出现 `[SG2:`

无。

### `FIRST_LINE_TOO_LONG`（R4a，0）— 首行 > 230 字符

无。

### `SINGLE_CLAUSE_FIRST_LINE`（R4b，1）— 首行只有单句，讲不了「做了什么 + 误判什么」

- `rust/agent-core/src/tools.rs:154` `[rs3.route-by-tool-name]` · 21 字 · “执行前先按工具名决定进微虚拟机还是本地执行”

### `BANNED_WORD`（R5，57）— 禁用词（赋能/抓手/闭环/收敛/兜底/自适应/解耦）

- `go/orchestrator/cmd/gateway/internal/handlers/session.go:174` `[ch.session.004]` · 词 `兜底` · first-line · …准的，Redis 只在一条 task 记录都没有时兜底。 机制：先 SUM(cache_aware_to…
- `go/orchestrator/cmd/gateway/internal/handlers/session.go:177` `[ch.session.005]` · 词 `兜底` · first-line · …准的，Redis 只在一条 task 记录都没有时兜底。 机制：先 SUM(cache_aware_to…
- `go/orchestrator/cmd/gateway/internal/handlers/session.go:294` `[ch.session.003]` · 词 `兜底` · first-line · …准的，Redis 只在一条 task 记录都没有时兜底。 机制：先 SUM(cache_aware_to…
- `go/orchestrator/cmd/gateway/internal/handlers/skills.go:62` `[go6.gw.skills.detail-leaks-path]` · 词 `收敛` · continuation · …样读得到，禁用只影响模型侧注入，不构成读权限。 要收敛就把 source_path 换成逻辑标识、对禁用…
- `go/orchestrator/cmd/gateway/internal/handlers/task.go:1026` `[gw2.list-limit-fallback]` · 词 `兜底` · first-line · …这段兜底在 HTTP 路径上到不了：validation …

### `NAV_POINTER`（R6，1）— 导航/外部指向词（下一站/第几步/HTML/详见第/见页面）

- `go/orchestrator/cmd/gateway/internal/handlers/tools.go:376` `[gw2.tool-raw-forward]` · 词 `HTML` · …件不只是异常路径：Python 前面挂了代理、回 HTML 错误页或 502 页面都会走到这里，状态码照透给…

### `EMPTY_NOTE`（R7a，0）— 空注释

无。

### `DUPLICATE_ID`（R7b，0）— 重复 note_id

无。

### `STACKED`（—，0）— 旧 `[CHnn]` 块与新 SG2 相隔 0–1 行

无。

### `DUPLICATE_BODY`（obs，1）— [观察] 正文逐字相同、ID 不同的重复对

- `go/orchestrator/cmd/gateway/internal/handlers/session.go:174` `[ch.session.004]` · 3 处 · ch.session.003,ch.session.004,ch.session.005 · “会话用了多少 token，是以 task_executions 的聚合为准的，Redis 只在一条 task 记录都没有时兜底。…”

## 4. 旧 Gemini 块残留与堆叠

- 快照内 `[CHnn]` 残留 **11 个块 / 11 行标记**，分布在 8 个文件（6 个 `/* */` 块、5 个连续 `#` 块）。
- **STACKED = 0**：按「旧块与新批注之间只隔 0–1 行」的硬口径，全仓没有一对。最小间隔 2 行，见下警示区。
- 既有旧块又有 SG2 的 6 个文件；纯旧块、无任何 SG2 的 2 个文件：`go/orchestrator/internal/skills/models.go`、`python/llm-service/llm_service/roles/swarm/lead_protocol.py`。

**近邻警示区（不计入违规；间隔 ≤9 行，多为同一决定的新旧两份）**

| 文件 | 旧 CH 块 | 新 SG2 行 | 间隔 |
|---|---|---:|---:|
| `go/orchestrator/internal/activities/supervisor_memory.go` | 389–395 | 384 (`go6.insql-strategy-stats-groupby`) | 2 |
| `go/orchestrator/internal/db/event_log.go` | 51–57 | 44 (`go6.insql-eventlog-seq-zero`) | 4 |
| `go/orchestrator/internal/activities/supervisor_memory.go` | 403–409 | 416 (`go6.insql-strategy-or-scope`) | 6 |
| `go/orchestrator/internal/db/event_log.go` | 51–57 | 64 (`go6.eventlog.null-if-empty`) | 6 |
| `go/orchestrator/cmd/gateway/internal/handlers/session.go` | 278–284 | 294 (`ch.session.003`) | 9 |

这些旧块仍在源码里（多数在 SQL 原始字符串的 `/* */` 内），只是没到「相隔 0–1 行」的堆叠线；按清理规范本应整块删除，建议列为下一批清理对象。其中 `supervisor_memory.go` 389–395 与 SG2 384/416 是同一份「策略表现」事实的新旧两版，属最容易复发的类型。

## 5. 需人工判定后落判的边界情形（块行数）

首轮机械切块把**紧贴在批注之后的中英双语 doc 注释对**算进了注块，导致 9 条批注被虚报成 4–6 行。逐条读源码后按「双语对属原有 doc 注释、不属注块」重算：**9 条实际 ≤3 行（不违规）**，另 **6 条确为 4 行（计违规）**。

| note_id | 视觉块 | 实际注块 | 判定依据 |
|---|---:|---:|---|
| `simple.success-construct` | 6 | 2 | 不违规；紧邻的 4 行是 return 语句原有中英双语 doc |
| `router.role-complexity` | 4 | 3 | 不违规；英文 doc 行与其中文译文是同一对，批注被插在中间 |
| `wf2.dag-success-despite-failure` | 4 | 2 | 不违规；末尾两行是双语 doc 对（Emit WORKFLOW_COMPLETED） |
| `py2.forced-400` | 4 | 2 | 不违规；末尾两行是双语 doc 对（If forced_tool_calls…） |
| `rs2.tool-parallelism-shadow` | 5 | 3 | 不违规；548–549 是双语 doc 对 |
| `rs.exit-tool-params` | 4 | 2 | 不违规；末尾两行是双语 doc 对（ENFORCEMENT…） |
| `rs.complex-history-only` | 4 | 2 | 不违规；末尾两行是双语 doc 对（Build minimal context…） |
| `rs2.token-split-fabricated` | 5 | 3 | 不违规；482–483 是 `///` 双语 doc 对 |
| `rs2.epoch-shared-clock` | 5 | 3 | 不违规；537–538 是双语 doc 对（Set epoch deadline…） |

另发现一处**插点问题**：`orchestrator_router.go` 的 `router.role-complexity` 被插在英文 doc 行与其中文译文之间，把一对双语注释劈开。不属 7 条规则，但影响阅读，建议后续调整插点顺序。

## 6. 已核对无误的项（避免「没报 = 没查」）

- note_id 字符集：全部匹配 `^[a-z0-9][a-z0-9.\-]*$`；另用 `grep` 抽取 ID 段独立复核，`[A-Z_]` 命中 0。
- 重复 ID：唯一值数 = 批注条数，同一文件内、跨文件均无重复。
- 空注释：无 `[SG2:xx]` 后为空或仅标点的条目。
- 续行 `[SG2:`：所有续行均为纯正文，无第二条标记。
- 首行长度：最大 225（`p95` = 164），无一条 >230。
- `见页面` 初筛命中 1 条经复核为误报（正文是「模型看不见页面」），已用前置否定字符排除，未计违规；`HTML` 1 条按字面保留（正文是「回 HTML 错误页」，属协议描述，是否放宽由规范所有者定）。

## 7. 结论与建议处理顺序

1. **R5 禁用词 57 条**是唯一大面积问题（56 条批注；65 条硬违规中 54 条在 Go）：`兜底` 46、`收敛` 10、`解耦` 1。多数由旧 CH 文案直译带入，建议按词替换而非整条重写（`兜底` → 「最后来源/退化取值」，`收敛` → 「统一/收口」）。
2. **R2 超长块 6 条**（均 4 行，只超 1 行）：第 4 行并入第 3 行即可，不必重写。
3. **R4b 1 条**（`rust/agent-core/src/tools.rs` 的 `rs3.route-by-tool-name`）：首行只有「做了什么」，需补「忽略会误判什么」。
4. **R6 1 条**（`tools.go` 的 `gw2.tool-raw-forward` 里出现 `HTML`）：按字面违规，改写为「错误页」即可彻底合规。
5. **旧块残留 11 个**（8 文件）+ 近邻 5 处：STACKED 硬口径为 0，但清理未完成，建议随下批一起删旧。注意审计期间另一写入者仍在并发删除，重跑前先确认工作树状态。

## 8. 产物与复跑

- `violations.jsonl`：逐条违规（`kind`/`path`/`line`/`note_id` + 该类专属字段，`severity:soft` 仅用于观察项）。
- `notes.jsonl`：全部批注的枚举结果（块行数、首行原文、续行）。
- `chblocks.jsonl`：旧 `[CHnn]` 块的真实区间（含块注释的起止行，非标记行）。
- `enumerate.py` → `chblocks.py` → `audit.py` → `render.py`：只读源码，可整体复跑；`SG2_ROOT=<dir>` 可指向快照或实时工作树。

