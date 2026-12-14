# F.legacy.plan｜5 个 Go 文件的旧 Gemini 教学块处置计划

> 任务：`F.legacy.plan/1`。只出计划，不改源码、不 Git 写、不启服务。
> 依据：`_work/brief.md` v2 §0.1-4（整块删除或按 §7.1 重写）、§6（源码批注禁止内容）、§7（批注格式）、§12（旧批注处理）。
> 输入：`_work/legacy-blocks.md` 的 153 处清单，本批只做其中 5 个 Go 文件（114 处）。

## 1. 结果概览

| 文件 | 标记 | delete | rewrite | keep | 删除行数 | 重写前→后行数 | 现 SHA-256（前 16 位） |
|---|---|---|---|---|---|---|---|
| `task.go` | 26 | 13 | 13 | 0 | 79 | 86 → 27 | `83b1b07bb378137e` |
| `main.go` | 5 | 3 | 2 | 0 | 17 | 14 → 4 | `bd5384cf478fcced` |
| `registry.go` | 4 | 2 | 2 | 0 | 12 | 14 → 4 | `13d256ae88c87386` |
| `service.go` | 31 | 17 | 14 | 0 | 95 | 85 → 28 | `9391191a84b6be0d` |
| `orchestrator_router.go` | 48 | 32 | 16 | 0 | 186 | 106 → 32 | `f90df74a3e7351ad` |
| **合计** | **114** | **67** | **47** | **0** | **389** | **305 → 95** | — |

基线：`baseline.json` 记录的是构建本计划时 5 个文件的 SHA-256（生成于 2026-12-12 21:12，本机时区）。**注意**：写计划期间 `service.go` 与 `orchestrator_router.go` 被并行任务 `P4-indent-fix` 改动过一次（缩进修正，-10/-12 字节）；本计划已按改动后的文件重新取指纹，应用前仍须先比对 `baseline.json` 的 SHA-256，不一致就重跑 `build_plan.py`，不要按行号硬套。

全部 114 个块都是**独占整行**的 `/* ... */` 块注释（`form=block`，3–7 行），块内没有代码也没有普通注释；因此没有「混合块 / 非独立行」需要走 §12 的保留分支。`git blame` 抽查 3 个块（task.go 684–688、orchestrator_router.go 1628–1632、service.go 1288–1291）都落在 `docs: 新增 study-guide…` 与 `docs(study-guide): 补齐 ch16–ch32…` 两次提交、作者 KAGAWA317，与 `_work/legacy-blocks.md` 的归属判断一致。

## 2. 判定口径

- **delete（67）**：① 文件/章节头 `[CHnn][导读]`（讲「必看 / 可跳过 / 上下游」并带易变行号，§6 明确不进源码批注）；② `[→下一站]`（跨文件指路与字段清单，由页面承担）；③ `[跳过]`（用「此处到……结束」的易变区间划阅读范围）；④ 与同一位置已有 `[SG2:...]` 重复；⑤ 与当前代码不符。
- **rewrite（47）**：块内有可核对的事实（阈值、键名、先后顺序、哪条路不生效），位置仍在它所解释的语句正上方，且不与已有 SG2 批注重叠。统一压成 2–3 行 `// [SG2:id] …`，只留代码里读得出来的事实，删掉「业界对照 / 规避 / 收益 / 代价」这类评述。
- **keep（0）**：没有块满足 §12 的保留条件（混合块、非独立行、出处不清）。四个「看起来像保留」的候选经核对后仍判 delete 或 rewrite，见 §9 首条。

## 3. 必须先处理的两个问题

**（1）`task.go` 会话 ID 块（684–688，标记行 685）——错误断言，已就地改写纠正。**

原块第 3 条写「这个 ID 同时是 Redis 会话键、Postgres 会话主键、Temporal workflow ID 的来源」。前两项成立，第三项不成立：workflow ID 在 `server/service.go` 的 `SubmitTask` 里由 `fmt.Sprintf("task-%s-%d", userID, time.Now().Unix())` 生成，与会话 ID 无关（`[SG2:submit.workflow-id-expr]` 与 `[SG2:submit.workflow-id-format]` 讲的是这条表达式）。

brief 写的「约 683 行」是守卫语句 `if req.SessionID == "" {` 所在行，错误句在块内第 688 行，两者指同一个块。新文本 `gw.session-id-local` 已明确写出「它不是 Temporal 的 workflow ID」；新版页面**不得**再引用旧说法。

**（2）`task.go` 配额块（1903–1907）——与当前代码不符，删除。**

块称「超额的租户连任务记录都不会产生」，但提交路径上关于配额只剩一行 `// NOTE: Workspace quota check deferred to Phase 2.`，`checkWorkspaceQuota` 在提交链路上没有被调用。旧文本会让读者以为提交会被配额拦下。若页面要讲配额，须按「已推迟」写。

## 4. 47 条重写（note_id 与首句）

| # | 位置 | 旧标签 | note_id | 新文本首句（截断） |
|---|---|---|---|---|
| 1 | `task.go:248-254` | `[CH05][★核心]` | `gw.skill-two-keys` | 技能名在同一个 map 里有两种查法：name 命中 latest 别名，name@version 命中版本化的事实键，选版… |
| 2 | `task.go:304-310` | `[CH05][★核心]` | `gw.skill-system-prompt` | 技能正文整篇写进 context 的 system_prompt 这一个键，不是追加：下游先取这个键，取到就不再使用 rol… |
| 3 | `task.go:326-333` | `[CH05][!坑点]` | `gw.skill-declared-not-read` | budget_max 写进 context 后没有读者：真正影响额度的是 token_budget 与策略层的 budget… |
| 4 | `task.go:350-356` | `[CH07][★核心]` | `ctx.model-tier-top-wins` | 请求顶层的 model_tier 到这一行无条件覆盖 context 里的同名键；预设阶段只在缺失时补一个默认值。… |
| 5 | `task.go:684-689` | `[CH16][★核心]` | `gw.session-id-local` | 没带会话 ID 时这里用 uuid 现生成一个，只写进 req.SessionID：它随后成为 Redis 的 sessio… |
| 6 | `task.go:696-701` | `[CH16][★核心]` | `gw.attachments-offload` | 内联附件在转发前离开请求体：base64 解出来落进 Redis，context.attachments 里原地换成只带 i… |
| 7 | `task.go:713-718` | `[CH16][!避坑]` | `gw.submit-request-fields` | 这里只填 proto 已有的字段：身份与租户、会话 ID、query，其余业务参数全部走 context 这个自由映射。… |
| 8 | `task.go:761-766` | `[CH16][!避坑]` | `gw.submit-error-mapping` | 提交失败按 gRPC 状态码翻成 HTTP：InvalidArgument 四百、ResourceExhausted 四百二… |
| 9 | `task.go:817-822` | `[CH20][!避坑]` | `gw.stream-submit-url` | 流式入口提交完立刻返回 201 和一个订阅地址，不在这个连接上等结果；长连接交给独立端点。… |
| 10 | `task.go:1242-1247` | `[CH20][★核心]` | `gw.events-read-path` | 读事件不经过 orchestrator：网关直接从 Redis 的流里读，编排层只负责写，两边靠键名约定对齐。… |
| 11 | `task.go:1757-1763` | `[CH07][★核心]` | `gw.attachments-redis-ttl` | 附件落在 Redis 单键 shannon:att:<12 位 id> 上，TTL 30 分钟；Redis 是唯一副本，没有… |
| 12 | `task.go:1805-1811` | `[CH07][★核心]` | `gw.attachments-decode-limits` | 解码这一步同时定三件事：类型必须在可提取白名单里、所有内联附件解码后总量不超过 25 MB、文件名只留最后一段。… |
| 13 | `task.go:1850-1856` | `[CH07][!坑点]` | `gw.attachments-two-admissions` | 内联上传要求类型在可提取白名单里，URL 引用只拒绝危险类型：同一份压缩包换条路就能过。… |
| 14 | `main.go:145-151` | `[CH05][★核心]` | `gw.skills-loaded-once` | 技能只在进程启动时加载一次：这里同步遍历目录，最后 Finalize 一次，之后 registry 只读。… |
| 15 | `main.go:159-165` | `[CH05][!坑点]` | `gw.skills-finalize-fatal` | 目录加载失败只 Warn 并继续，Finalize 失败直接 Fatal：一个缺 description 的危险技能会让整个… |
| 16 | `registry.go:52-58` | `[CH13][★核心]` | `registry.name-is-key` | 登记的是函数值本身，Temporal 把它的名字折算成类型名再回来查这张表；漏登记不会编译报错，只在起子 workflow … |
| 17 | `registry.go:89-95` | `[CH13][!避坑]` | `registry.no-wrapper` | 注册的必须是原始函数：外面再包一层，类型名就变了，历史里已启动的调用重放时找不到类型。… |
| 18 | `service.go:133-138` | `[CH20][★核心]` | `submit.payload-preflight` | 起 workflow 之前先把输入序列化量一次，上限 1.5 MB：超了从最老的历史消息开始丢，丢完还超才返回参数错误。… |
| 19 | `service.go:187-192` | `[CH20][★核心]` | `submit.start-error-mapping` | 启动失败在这里翻成 gRPC 状态：context 取消与超时、Temporal 的 InvalidArgument 各有对… |
| 20 | `service.go:427-432` | `[CH01][★核心]` | `submit.identity-sources` | 身份先看 auth ctx；只有它是默认 dev 用户（末尾 0002）时才改用请求里的 userId，其余一律信 ctx。… |
| 21 | `service.go:472-477` | `[CH26][★核心]` | `submit.tenant-to-string` | 租户在这一行从认证结果变成一个普通字符串，之后 workflow、activity、写库都只处理这个字符串。… |
| 22 | `service.go:544-549` | `[CH16][!避坑]` | `session.ownership-check` | 取回的会话不属于当前用户时，这里把它当成不存在：置空后走新建，并且不返回错误。… |
| 23 | `service.go:575-580` | `[CH16][★核心]` | `session.create-with-request-id` | 新会话直接用请求里带的 ID 创建，不另生成再回写：这个 ID 是调用方后续所有轮次的连接键。… |
| 24 | `service.go:978-983` | `[CH16][★核心]` | `submit.payload-trim` | 载荷上限的实际处理在 enforceTaskInputPayloadLimit：超限先丢最老的历史并记一条警告，裁到限制内才… |
| 25 | `service.go:1029-1034` | `[CH26][★核心]` | `submit.memo-tenant` | 租户在这里复制进 Temporal 的 memo：一份留在输入里给执行用，一份在 memo 里给读接口做归属判断。… |
| 26 | `service.go:1129-1134` | `[CH01][★核心]` | `submit.workflow-id-format` | workflow ID 是 task-<userID>-<秒级时间戳>：同一秒重提会撞上 Temporal 的唯一性约束，跨… |
| 27 | `service.go:1266-1272` | `[CH01][!坑点]` | `submit.initial-row-late` | 这条初始记录是在 workflow 启动之后才写的，写失败只 Warn 一行，任务继续跑。… |
| 28 | `service.go:1375-1380` | `[CH26][★核心]` | `status.memo-tenant-gate` | 读路径的第一道归属判断只在 memo 里确实有 tenant_id 时才比较；不一致就当成任务不存在，连文案都不区分。… |
| 29 | `service.go:2952-2957` | `[CH01][★核心]` | `watchdog.wait-and-persist` | 看门狗用 GetWorkflow 阻塞等结果，单次最多 5 分钟，超时就 Describe 一次看状态；连续 12 次失败才… |
| 30 | `service.go:3167-3172` | `[CH26][★核心]` | `status.db-tenant-gate` | 数据库这道判断看的是 tenant_id 列非空：非空就比较，为空就放行。… |
| 31 | `service.go:3543-3548` | `[CH26][!防学歪]` | `usage.missing-tenant-skip` | memo 里没有租户时这里记一条警告就返回成功，这次消耗不计入任何租户。… |
| 32 | `orchestrator_router.go:231-237` | `[CH13][★核心]` | `router.template-early-exit` | 模板命中时一次模型规划都不做，直接起 TemplateWorkflow：它排在分解之前，模板请求不消耗规划 token。… |
| 33 | `orchestrator_router.go:261-266` | `[CH16][★核心]` | `router.delegation-then-child` | 先发 delegation 事件，再起子 workflow，两条命令顺序固定；事件的错误被显式丢掉，发不出去也不影响交接。… |
| 34 | `orchestrator_router.go:378-383` | `[CH16][★核心]` | `router.human-input-forward` | 子 workflow 收不到外部信号，所以父在这里起一个协程，把 human-input 原样转发给子 workflow 的… |
| 35 | `orchestrator_router.go:514-520` | `[CH19][★核心]` | `research.review-gate` | 人工确认只有两条出路：收到带 workflow ID 的批准信号，或者计时器到点；两者互斥，选完就结束等待。… |
| 36 | `orchestrator_router.go:861-867` | `[CH10][★核心]` | `router.decompose-activity` | 整个规划阶段只有这一次 activity 调用：60 秒超时、最多 3 次，AvailableTools 显式传 nil。… |
| 37 | `orchestrator_router.go:873-879` | `[CH10][!坑点]` | `router.decompose-fallback` | 分解失败不会让任务失败：这里造一个复杂度 0.1、只有一个子任务的计划，继续往下走。… |
| 38 | `orchestrator_router.go:1008-1014` | `[CH10][★核心]` | `router.budget-agent-max` | 预算预检按子任务数与复杂度重算一个估算，再把「剩余额度 ÷ 子任务数」写进 context 的 budget_agent_m… |
| 39 | `orchestrator_router.go:1085-1091` | `[CH13][!避坑]` | `router.approval-before-dispatch` | 人工审批卡在分派之前：审批没通过，一个 activity 都不会跑出去。… |
| 40 | `orchestrator_router.go:1157-1162` | `[CH16][★核心]` | `router.parent-stream-id` | 子 workflow 发事件时用的不是自己的 ID，而是父的：这个字段必须在任何分派之前写好，否则事件会落进没人订阅的键。… |
| 41 | `orchestrator_router.go:1173-1178` | `[CH16][★核心]` | `router.agent-by-name` | 提交方在 context 里点名 agent 时，路由直接交给 AgentWorkflow，后面的策略判定整段不执行。… |
| 42 | `orchestrator_router.go:1251-1257` | `[CH28][★核心]` | `router.browser-whitelist` | 自动识别浏览器任务只看一张域名表：只有微信文章那两个域名返回真，其余地址交给分解去挑抓取工具。… |
| 43 | `orchestrator_router.go:1267-1272` | `[CH28][!避坑]` | `router.browser-force-tool` | 打上浏览器角色时同时置 force_tools，随 context 传到模型服务，被翻成「这一轮必须调工具」的约束。… |
| 44 | `orchestrator_router.go:1302-1307` | `[CH01][★核心]` | `router.cognitive-sentinels` | direct 与 decompose 不是策略名，是「继续往下走」的哨兵：命中它们就跳过策略分派，走默认路由。… |
| 45 | `orchestrator_router.go:1312-1318` | `[CH01][!坑点]` | `router.unknown-strategy` | 策略名不在白名单时返回未接住，任务照常走默认路由，只在上游留一行 Warn。… |
| 46 | `orchestrator_router.go:1556-1562` | `[CH09][★核心]` | `router.history-remap` | 两个包各有一份 Message，这里逐条只搬 role、content、timestamp，消息级 metadata 全部丢… |
| 47 | `orchestrator_router.go:1628-1634` | `[CH13][★核心]` | `router.strategy-switch` | 策略名到 workflow 的翻译只有这一个 switch，返回值三个：接住了没有、结果、错误。… |

完整新文本见 `blocks.jsonl` 的 `replacement` 字段（已含缩进与行尾 CRLF，可直接替换指纹）。

## 5. 67 条删除

| 位置 | 旧标签 | 理由 |
|---|---|---|
| `task.go:1-7` | `[CH05][导读]` | 章节/文件头 [CH05][导读]：内容是「必看 / 可跳过 / 上下游」的阅读顺序，并带易变行号（241–332 行），按 §6 不进源码批注，SG2 页面已覆盖 |
| `task.go:8-14` | `[CH07][导读]` | 章节/文件头 [CH07][导读]：内容是「必看 / 可跳过 / 上下游」的阅读顺序，并带易变行号（1653/1694/1705/1732/336/454 行），按 §6 不进源码批注，SG2 页面已覆盖 |
| `task.go:53-59` | `[CH23][导读]` | 章节/文件头 [CH23][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `task.go:475-480` | `[CH07][→下一站]` | [CH07][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `task.go:509-515` | `[CH20][导读]` | 章节/文件头 [CH20][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `task.go:547-551` | `[CH05][跳过]` | [CH05][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `task.go:572-576` | `[CH05][→下一站]` | [CH05][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `task.go:631-637` | `[CH16][导读]` | 章节/文件头 [CH16][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `task.go:741-746` | `[CH16][★核心]` | 与同一位置的 [SG2:gw.grpc-call] 讲同一件事，且是编号式教学段落；保留 SG2 那条，删除旧块避免重复 |
| `task.go:747-752` | `[CH20][→下一站]` | [CH20][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `task.go:799-803` | `[CH16][→下一站]` | [CH16][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `task.go:1893-1897` | `[CH23][跳过]` | [CH23][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `task.go:1903-1908` | `[CH20][!避坑]` | 断言与当前代码不符：块称配额判断挡在创建 workflow 之前，但提交路径上的调用点只剩一行 NOTE（Workspace quota check deferred to Phase 2），checkWorkspaceQuota 没有被调用；旧文本会让人以为提交会被配额拦下 |
| `main.go:1-7` | `[CH05][导读]` | 章节/文件头 [CH05][导读]：内容是「必看 / 可跳过 / 上下游」的阅读顺序，并带易变行号（143–171、187、195 行），按 §6 不进源码批注，SG2 页面已覆盖 |
| `main.go:182-186` | `[CH05][→下一站]` | [CH05][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `main.go:188-192` | `[CH05][跳过]` | [CH05][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `registry.go:1-7` | `[CH13][导读]` | 章节/文件头 [CH13][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `registry.go:124-128` | `[CH13][跳过]` | [CH13][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `service.go:1-7` | `[CH01][导读]` | 章节/文件头 [CH01][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `service.go:61-65` | `[CH20][跳过]` | [CH20][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `service.go:339-345` | `[CH20][导读]` | 章节/文件头 [CH20][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `service.go:439-442` | `[CH26][跳过]` | [CH26][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `service.go:445-447` | `[CH01][跳过]` | [CH01][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `service.go:483-487` | `[CH26][→下一站]` | [CH26][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `service.go:491-497` | `[CH16][导读]` | 章节/文件头 [CH16][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `service.go:623-628` | `[CH16][★核心]` | 与紧邻的前一条同主题块重复：会话 ID 是跨轮连接键；本处更靠后，删除不丢新事实 |
| `service.go:813-817` | `[CH16][跳过]` | [CH16][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `service.go:888-893` | `[CH16][★核心]` | 与同一位置的 [SG2:cross.history-window] 讲同一件事，且是编号式教学段落；保留 SG2 那条，删除旧块避免重复 |
| `service.go:923-927` | `[CH16][→下一站]` | [CH16][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `service.go:945-950` | `[CH16][★核心]` | 与同一位置的 [SG2:orch.taskinput-build] 讲同一件事，且是编号式教学段落；保留 SG2 那条，删除旧块避免重复 |
| `service.go:1203-1205` | `[CH01][→下一站]` | [CH01][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `service.go:1288-1293` | `[CH01][★核心]` | 与同一位置的 [SG2:svc.watch-persist] 讲同一件事，且是编号式教学段落；保留 SG2 那条，删除旧块避免重复 |
| `service.go:1331-1337` | `[CH26][导读]` | 章节/文件头 [CH26][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `service.go:1347-1352` | `[CH01][★核心]` | 与同一位置的 [SG2:svc.status-temporal-first] 讲同一件事，且是编号式教学段落；保留 SG2 那条，删除旧块避免重复 |
| `service.go:2968-2974` | `[CH01][!坑点]` | 与紧邻的前一条看门狗机制块重复，且大半是「业界做法 / 规避」建议；事实已合并进上一条重写 |
| `orchestrator_router.go:1-7` | `[CH01][导读]` | 章节/文件头 [CH01][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `orchestrator_router.go:8-14` | `[CH10][导读]` | 章节/文件头 [CH10][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `orchestrator_router.go:15-21` | `[CH13][导读]` | 章节/文件头 [CH13][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `orchestrator_router.go:45-51` | `[CH16][导读]` | 章节/文件头 [CH16][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `orchestrator_router.go:63-68` | `[CH01][★核心]` | 块挂在函数头，讲的却是文件末尾那张策略 switch 的「自主性分级」，位置与内容都对不上；同一事实由 routeStrategyWorkflow 上方的重写条目承担 |
| `orchestrator_router.go:201-205` | `[CH16][跳过]` | [CH16][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `orchestrator_router.go:275-280` | `[CH16][!避坑]` | 与紧邻的前一条模板早路由块同一主题（失败回落）的重复块，且「层层兜底」段是设计评论；事实已并入上一条重写 |
| `orchestrator_router.go:393-398` | `[CH16][!避坑]` | 内容是「父等子结束」的常识复述 + ParentClosePolicy 说明；后者在代码里一眼可见，且本块紧邻上一条重写，删除避免同一处两条批注 |
| `orchestrator_router.go:431-435` | `[CH16][跳过]` | [CH16][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `orchestrator_router.go:471-477` | `[CH19][导读]` | 章节/文件头 [CH19][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `orchestrator_router.go:491-496` | `[CH19][→下一站]` | [CH19][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `orchestrator_router.go:539-545` | `[CH19][!避坑]` | 与紧邻的前一条研究评审闸门块重复（信号 + 计时器二选一），后半是「避开什么 / 代价」评述；事实已并入上一条重写 |
| `orchestrator_router.go:698-702` | `[CH10][跳过]` | [CH10][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `orchestrator_router.go:923-927` | `[CH13][跳过]` | [CH13][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `orchestrator_router.go:962-966` | `[CH13][跳过]` | [CH13][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `orchestrator_router.go:991-995` | `[CH10][→下一站]` | [CH10][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `orchestrator_router.go:1000-1006` | `[CH13][★核心]` | 与紧邻的后一条预算预检块重复；「三道夹紧」的细节由下一条重写覆盖，且此处位置在预检调用之前两步 |
| `orchestrator_router.go:1071-1076` | `[CH01][★核心]` | 与紧邻的后一条审批位置块重复；本块还夹「缺口」「生产惯例」评述，事实由下一条重写承担 |
| `orchestrator_router.go:1118-1124` | `[CH13][!避坑]` | 与同一位置的 [SG2:router.simple-shape] 讲同一件事，且是编号式教学段落；保留 SG2 那条，删除旧块避免重复 |
| `orchestrator_router.go:1143-1149` | `[CH10][★核心]` | 与同一位置的 [SG2:router.simple-shape] 讲同一件事，且是编号式教学段落；保留 SG2 那条，删除旧块避免重复 |
| `orchestrator_router.go:1207-1213` | `[CH28][导读]` | 章节/文件头 [CH28][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `orchestrator_router.go:1221-1225` | `[CH28][→下一站]` | [CH28][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `orchestrator_router.go:1234-1236` | `[CH01][跳过]` | [CH01][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |
| `orchestrator_router.go:1346-1352` | `[CH13][★核心]` | 与同一位置的 [SG2:router.simple-branch] 讲同一件事，且是编号式教学段落；保留 SG2 那条，删除旧块避免重复 |
| `orchestrator_router.go:1377-1382` | `[CH16][★核心]` | 与同一位置的 [SG2:router.simple-branch] 讲同一件事，且是编号式教学段落；保留 SG2 那条，删除旧块避免重复 |
| `orchestrator_router.go:1391-1395` | `[CH13][→下一站]` | [CH13][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `orchestrator_router.go:1444-1448` | `[CH13][→下一站]` | [CH13][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `orchestrator_router.go:1507-1511` | `[CH09][→下一站]` | [CH09][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `orchestrator_router.go:1546-1552` | `[CH09][导读]` | 章节/文件头 [CH09][导读]：整块是「必看 / 可跳过 / 上下游」的阅读顺序与章节导语，按 §6 不进源码批注，SG2 页面已覆盖 |
| `orchestrator_router.go:1694-1696` | `[CH01][→下一站]` | [CH01][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `orchestrator_router.go:1745-1749` | `[CH16][→下一站]` | [CH16][→下一站]：跨文件指路 + 跨边界字段清单，源码里不放路径与行号（§6），改由页面链接表达 |
| `orchestrator_router.go:1853-1857` | `[CH13][跳过]` | [CH13][跳过]：用「此处到……结束」的易变行区间划定阅读范围，删掉不影响任何代码 |

## 6. 指纹与应用方式

- `fingerprint_exact` = 该块**整行**的原始字节，从 `line_start` 行首到 `line_end` 行尾，**含行尾 CRLF**。5 个文件都是纯 CRLF（每个 `\n` 前都有 `\r`），没有混合行尾。
- 每个指纹在其文件内出现次数已断言为 **1**（`build_plan.py` 内校验）；块之间不重叠，应用顺序无关，建议按 `line_start` 升序逐条替换。
- `replacement` 只出现在 `action=rewrite` 的行，已含原缩进和行尾 CRLF，长度 2–3 行，首行符合 `// [SG2:<id>] <第一句>`；`delete` 行省略该字段（等价空串）。
- **文档注释位**：8 条重写替换的是某条声明的文档注释（task.go 的 `SubmitTaskAndGetStreamURL`、`GetTaskEvents` 上方；registry.go 的 `RegisterWorkflows` 上方；service.go 的 `enforceTaskInputPayloadLimit`、`workflowStartStatusError`、`SubmitTask`、`watchAndPersist` 上方；orchestrator_router.go 的 `routeStrategyWorkflow` 上方）。这些块原本就占着该位置，替换后仍是同一条声明的文档，归属不变；`blocks.jsonl` 的 `reason` 里逐条标了这句。
- **踩过的坑（工具侧注意）**：`go/parser` 的 `ast.Comment.End()` 在 CRLF 文件里会短算——注释文本剥掉了 `\r`，`Text` 与 `End()` 一致，导致 `line_end` 少一行（`*/` 留在原地，删除后文件开头残留 `*/`）。本计划的行界从原始字节重算：从 `off_start` 找第一个 `*/`，再数 `\n`。用 `ast.Comment.End()` 定位块尾的工具必须同样修正。

## 7. 预演结果（未改源码）

`verify_dryrun.py` 在内存中按指纹逐条应用 114 条改动，写到 scratch 后用 Go 侧工具复核：

| 文件 | 字节 | 行数 | 代码 token 不变 | go/parser 解析 | 残留 `[CH` | 仅 CRLF |
|---|---|---|---|---|---|---|
| `task.go` | 91873 → 75913 | 2068 → 1930 | 是 | OK | 0 | 是 |
| `main.go` | 37705 → 34025 | 1146 → 1119 | 是 | OK | 0 | 是 |
| `registry.go` | 22053 → 19976 | 412 → 390 | 是 | OK | 0 | 是 |
| `service.go` | 165270 → 150205 | 4037 → 3885 | 是 | OK | 0 | 是 |
| `orchestrator_router.go` | 105566 → 75393 | 1884 → 1624 | 是 | OK | 0 | 是 |

「代码 token 不变」= 用 `go/scanner` 跳过注释后对 `token+literal` 序列取 SHA-256，改前改后一致：这次只动注释，没有碰任何语句、字符串或声明。逐文件差异见 `preview.diff`。

## 8. 复验方法

```bash
cd D:/F/ZedProjects/Shannon
python study-guide-2/_work/tasks/F.legacy.plan/1/build_plan.py     # 重建 blocks.jsonl（含指纹唯一性断言）
python study-guide-2/_work/tasks/F.legacy.plan/1/verify_dryrun.py # 应用 → 解析 → token 对比
# 应用后：
grep -c '\[CH' <五个文件>                                  # 期望全部 0
grep -o '\[SG2:[a-z0-9.-]*\]' <五个文件> | sort | uniq -d    # 期望无重复 id
```

## 9. 未解决 / 风险

- **0 条 keep**：本批没有混合块或非独立行。若要更保守，可把 3 条「事实成立但另一半在别的语言里」的重写退回保留：`gw.skill-system-prompt`（swarm 是否读 system_prompt 在 Python 侧，本文件只验证了写入）、`gw.attachments-redis-ttl`（Python 侧 TTL 续期未看）、`router.browser-force-tool`（约束在 Python 侧翻译）。`usage.missing-tenant-skip` 的两条事实都已在 Go 侧核对（空 memo 分支 + `RecordUsage` 空函数），不必退回。
- **未纳入本批**：`python/llm-service/llm_service/api/agent.py`（37 处）与 `rust/agent-core/src/llm_client.rs`（2 处）不在本次 5 文件范围内。
- **行号只作参考**：`blocks.jsonl` 的 `line_start/line_end` 是当前工作树（已含 SG2 批注）的行号；应用时必须按 `fingerprint_exact` 定位，不得用行号。
- **重写文本的证据边界**：每条只陈述本文件代码可核对的事实；涉及 Python/Rust 的机制（swarm 的 prompt 组装、浏览器工具约束的翻译、附件 TTL 续期）在文本里已避免断言细节。
