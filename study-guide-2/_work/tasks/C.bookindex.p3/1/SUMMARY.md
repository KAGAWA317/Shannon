# C.bookindex.p3｜原书第 31–45 章 × 本地实现对应表

任务 ID：C.bookindex.p3　角色：C　尝试：1
产物：`rows.jsonl`（15 行，逐章一行）＋ 本文件
性质：只读仓库，未改源码、未做 Git 写、未联网、未启服务。行号为阅读参考，最终定位以「相对路径::符号」为准。

## 0. 分类计数

| 分类 | 章数 | 章节 |
|---|---|---|
| direct | 7 | 31、34、35、39、40、41、44 |
| partial | 7 | 33、36、37、38、42、43、45 |
| concept | 0 | — |
| not_found | 0 | — |
| out_of_scope | 1 | 32 |

判定口径：`direct` = 仓库里有同名机制、能逐句对上调用与条件；`partial` = 有等效或半套实现，但书里的关键一环（通用外置、层级回查、watchdog 判死、deferred 加载等）不存在，或只覆盖部分路径；`out_of_scope` = 纯外部生态，源码树零命中。

## 1. 逐章一行

| 章 | 标题 | 分类 | 一句话对应 | 置信 |
|---|---|---|---|---|
| 31 | 分层模型策略 | direct | `config/models.yaml:model_tiers` → `manager._translate_unified_config` → `manager._select_provider` 三级覆盖；Go `deriveModelTier`、Rust mode→tier 各自再推一次 | high |
| 32 | OpenClaw 时代 | out_of_scope | 源码树零命中；仅旧 `study-guide/ch32.html` 提及 | high |
| 33 | Building on the Harness — Kocoro | partial | 「harness」只出现在 3 处注释；可对应实体是 `patterns.ReactLoop`，Kocoro 是模块名前缀 | medium |
| 34 | 从 DAG 到 Agent Loop | direct | `DAGWorkflow` / `ReactLoop` / `BrowserLoop` / swarm `AgentLoop` 四形态并存，由 router 选路 | high |
| 35 | 上下文压缩 | direct | `CheckCompressionNeeded` → `CompressAndStoreContext` → `/context/compress` → Qdrant `summaries` | high |
| 36 | Tool Result 预算与外溢 | partial | 预算三层齐（Python 三计数器、Go SSE 常量、Rust tool_cache）；通用外置通道没有 | medium |
| 37 | 分层压缩 | partial | 四层独立裁剪（条数窗口 / shapeHistory / 观测窗口 / 记忆硬截 10 条），无层级 ID 与回查 | medium |
| 38 | Deferred Tool Loading 与 Tool Search | partial | 有 `/tools/select`（LLM 替模型选工具并给参数）；无 deferred schema 加载，schema 仍全量上送 | high |
| 39 | Prompt Cache 稳定性 | direct | `<!-- volatile -->` 分段、滚动 `cache_control`、`_msg_stable_hash`；但 prev_marker 路径被禁用 | high |
| 40 | 持久化 Agent Loop | direct | swarm `AgentLoop` 子 workflow 把 `AgentLoopTurn` 存进 Event History，15 轮滑动窗 + running_notes 兜底 | high |
| 41 | 运行中操控 Agent | direct | `control.SignalHandler` 的 pause/resume/cancel 三 signal + 四检查点；swarm 另有 `human-input` | high |
| 42 | Agent 超时与 Watchdog | partial | 超时六层齐全；唯一 watchdog `watchAndPersist` 盯 workflow 终态、不盯 agent | medium |
| 43 | 卡循环检测 | partial | 三套「没进展就停」判据（`shouldStopReactLoop` / BrowserLoop 文本 pattern / `consecutiveNonToolActions`），无重复指纹、不换策略 | high |
| 44 | 并行工具执行 | direct | 仅 Rust `tool_calls` 分支用 Semaphore 有界 fan-out（默认 1=串行）；Python 是 for+await 串行 | high |
| 45 | Computer Use 上下文管理 | partial | `BrowserLoop` 剔 base64 截图、只带 5 条观测、观测压成文字；无图像降采样、无 a11y 树 | high |

## 2. 与书里假设差距最大的五处

1. **压缩链在默认配置下从未真正跑通（ch35）**。Go 传 `TargetTokens = 窗口×0.375`（small 也有 3000），Python `CompressRequest.target_tokens` 被 Pydantic 限在 `ge=64, le=2000`，FastAPI 在路由层直接 422，函数体一行没执行；Go 侧把非 2xx 塞进 `CompressContextResult.Error` 并返回 `nil` error，workflow 静默跳过。书里假设「超阈值→摘要→替换」，这里连摘要都没生成过。
2. **压缩不替换历史（ch35/37）**。摘要只写 Qdrant 并注入 `context_summary`，原 `input.History` 不动，改由 `shapeHistory(首3, 末20)` 裁。而且摘要只看最后 20 条，更早内容既不在摘要也不在上下文。
3. **没有 watchdog 判死 agent（ch42）**。心跳只用于 Temporal activity 续期；`watchAndPersist` 只统计 `DescribeWorkflowExecution` 失败次数（连续 12 次放弃），长期 RUNNING 永不触发。agent 卡住的表现是「等外层超时」，而超时会触发整次 activity 重试，模型与工具再跑一遍。
4. **并行工具是关闭态的（ch44）**。`TOOL_PARALLELISM` 默认 1，并行只在「Go 预置 tool_calls」这条 Rust 分支生效；模型自己在 `/agent/query` 里发的多工具调用永远串行，且结果没有 `tool_call_id` 配对。
5. **卡循环判据靠文本 pattern（ch43）**。BrowserLoop 用英文子串表（`browser result`、`action="navigate"` 等）判断「有没有动手」，`shouldStopReactLoop` 的高置信解复核也是英文子串表。中文任务这两条基本失效，只剩轮次上限。

## 3. 未解决项

1. **ch32 无法给任何本地证据**。全仓 `openclaw` 零命中；本章在本项目里只能作为外部对照写，不能声称有实现。若主代理需要，可退到「旧版 ch32.html 讲了什么、与现仓哪些概念对应」这种写法，但那不是实现对应表。
2. **ch33 的章节主体（harness 之上的产品化/生态）无法离线取证**。仓库里 `harness` 只有 3 处注释命中，能落地的只有 `ReactLoop` 这一层骨架；「Kocoro 作为 harness 提供方」的部分没有任何代码或文档支撑，标 medium 而非 high 就是这个原因。
3. **ch36「外溢」只能确认三处非工具结果的外置**（截图落盘、WorkspaceSnippet、附件 Redis Store）。是否还有网关侧把大工具输出转成附件/fileref 的路径，本次只读了 `attachments/{consts,store}.go`，没读网关 `handlers/task.go` 里附件与工具输出的交汇段，无法断言「完全没有」。
4. **ch42 的超时叠加只做了静态推演**。`AGENT_TIMEOUT_SECONDS=600 → gRPC deadline 630s` 与 patterns 的 `StartToCloseTimeout=300s` 冲突时实际先触发哪一个，取决于 activity 调度与连接建立耗时；未运行验证（任务禁止启服务）。
5. **ch37 的「哪一层先裁掉内容」没有实测**。四层各自的阈值都在代码里，但同时命中时的实际顺序与占比只能靠推演；未构造会话验证。
6. **ch31 的 `tier_preferences` 实际落点**只核到 `_select_provider` 的遍历逻辑与 yaml 的 priority 排序；`model_catalog` 里 `enabled:false` 与 `meta`/`bedrock` 这类「档位有条目但无 provider 实例」的配置是否在生产 yaml 中出现，未逐条核对。

## 4. 复验方法（纯只读）

```bash
cd /d/F/ZedProjects/Shannon

# 15 行是否齐全、分类计数
python -c "import json;[print(json.loads(l)['chapter'],json.loads(l)['class']) for l in open('study-guide-2/_work/tasks/C.bookindex.p3/1/rows.jsonl',encoding='utf-8')]"

# ch32 零命中（应只命中旧导读）
rg -ni "openclaw" --glob '!study-guide/**'

# ch33 harness 只有注释
rg -n "harness" go/ python/ rust/

# ch35 量级错配：Go 传值与 Python 上限
rg -n "0.375" go/orchestrator/internal/workflows/simple_workflow.go
rg -n "ge=64, le=2000" python/llm-service/llm_service/api/context.py

# ch39 prev_marker 被禁用
rg -n "NOT wired into" python/llm-service/llm_provider/anthropic_provider.py

# ch40 持久化循环的 15 轮窗口
rg -n "maxHistoryTurns|keepLastNOnReassign" go/orchestrator/internal/workflows/swarm_workflow.go

# ch42 没有按 agent 心跳判死的 watchdog
rg -ni "watchdog" go/ python/ rust/

# ch43 三套判据
rg -n "shouldStopReactLoop|hasRecentToolExecutions|consecutiveNonToolActions" go/orchestrator/internal/workflows

# ch44 并行开关与串行回灌
rg -n "TOOL_PARALLELISM" rust/agent-core/src/grpc_server.rs go/orchestrator
rg -n "for call in tool_calls" python/llm-service/llm_service/api/agent.py

# ch45 截图剔出上下文
rg -n "truncateBase64Images|recentObs = recentObs" go/orchestrator/internal/workflows/patterns/browser.go
```

## 5. 证据核对说明

`rows.jsonl` 每行 `evidence` 里的「路径::符号」已用脚本逐条校验：85 条证据、39 个唯一文件路径全部存在；82 条带符号名的条目，符号名去接收者后全部能在对应文件中找到（另外 3 条是 `out_of_scope`/纯注释类，明确写成「（仅注释…）」而不是伪装成实现）。语义位置由本人逐处打开确认，未引用未读文件的位置结论。
