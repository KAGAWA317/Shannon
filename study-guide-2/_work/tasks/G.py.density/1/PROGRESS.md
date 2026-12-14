# G.py.density — PROGRESS

任务：为 `python/llm-service` 的 5 个文件补 SG2 源码批注草稿。只写本目录两个 fragment，不改源码、不改页面。

## 0. 口径（含一次返工）

- 第一轮按「每文件 2–4 条、总数 12–16」铺开，候选 16 条，其中多条只是把页面已有表格复述一遍（budget 3/5/60000、16 个类清单、AsyncAnthropic 没传 timeout），过不了删句检查。
- 按纠偏重做：**以一处真实决策或状态变化为单位**，每文件 ≤3 条，宁少勿滥。判据三条——条件是什么、后果是什么、忽略它会误判什么。留下的 12 条全部能通过「删掉这句会不会丢信息」的检查：删掉即丢掉一个分支、一个默认值或一条失败路径。
- 每条在 `reason` 里注明对应的页面/步骤（`study-guide-2/content/pages/08-llm-service.json` 等）。没有页面步骤覆盖的，不在 reason 里自称覆盖，统一进 `SUMMARY.md` 的「建议新增步骤」。

## 1. `llm_service/api/agent.py`（3 条，已有 5 条，全部避开）

- `py2.stream-503-vs-mock` — 流式分支入口的 `providers` 校验：未配置即 503；非流式同一状态退回 mock 并返回 `success=true`。锚点 L2178，与已有 `[SG2:py.stream-single-shot]`（L2186）间隔 8 行，不贴近。
- `py2.forced-400` — `forced_tool_calls` 与 `stream=true` 互斥，400 发生在任何模型调用与工具执行之前；非研究模式执行完清空 `effective_allowed_tools` 与 `tools_param`。锚点取该段英文注释行（L2013，全文唯一），target 落在 `if query.forced_tool_calls:`。
- `py2.function-call-any` — `tool_choice` 三态：`any` / `auto` / `None`；`any` 在第一批工具执行后降回 `auto`，否则循环走不到 `no_tool_call` 出口。

## 2. `llm_service/api/tools.py`（2 条，已有 1 条）

- `py2.browser-gate-import` — `_HAS_BROWSER_TOOLS` 是 import 探测（`builtin/__init__` 的 `try/except ImportError` 只探 aiohttp），不是配置校验；地址为空也照样注册，缺依赖时连日志都没有。
- `py2.list-danger-default` — `/tools/list` 默认滤掉 dangerous，但 `/agent/query` 的白名单只与 `registry.list_tools()` 求交、不读 dangerous；两个「可见」定义。

## 3. `main.py`（2 条，已有 1 条）

- `py2.redis-lazy-silent` — `from_url` 不建连接、无 ping，默认 `redis://localhost:6379`；Redis 不可用时启动照过，附件解析在 `_resolve_attachments` 里被 except 成空列表。
- `py2.provider-init-mapping` — `initialize()` 只做 `_refresh_registry`，不校验 key、不建连接；启动成功 ≠ 模型可用。

## 4. `llm_service/tools/builtin/browser_use.py`（2 条，选此文件而非 registry.py）

选它的理由：`registry.py` 里可写的三处（`temp_instance` 双构造、`get_tool` 懒单例、`filter_tools_for_agent` 无调用点）都已被同文件 `[CH03]/[CH29]` 块或 `bash_executor.py` 的 `[CH]` 注释写过，删掉新句不丢信息；browser_use 的两处失败路径没有任何注释覆盖。

- `py2.browser-anon-session` — 没有 `session_id` 时现造 `browser-<12hex>`，每次调用一个新会话，`navigate→click` 必然跨实例。
- `py2.browser-no-url` — 地址为空时早退成普通 `success=False` 结果（不是异常），工具照注册、调用必失败，重试到 `max_consecutive_tool_failures=2` 熔断。

## 5. `llm_provider/anthropic_provider.py`（3 条）

- `py2.anthropic-no-timeout` — `AsyncAnthropic` 只传 key/base_url，`provider_settings.anthropic.timeout: 300` 无落点。
- `py2.anthropic-max-nonstream` — 非流式硬压 16384（SDK 0.64+ 拒超 10 分钟的非流式请求），流式不压；`/agent/loop` 的 16384 正好等于上限。
- `py2.anthropic-headroom-raise` — `headroom = context_window - 估算 prompt - 256`，≤0 直接 `ValueError`，不裁剪，最终 500。

## 校验

- 12 个 `before` 全部按「整行含缩进」比对，`count==1` 断言通过；均不贴近已有 `[SG2:` 行。
- 12 个 target 的 `kind` 用 `study-guide-2/tools/lib/lang_py.py::_classify` 现算，与 AST 一致（condition 6 / assign 5 / call 1）。
- `snippet` 取语句首行，去缩进；同一 snippet 多处出现时用 `scope` 限定（`py2.stream-503-vs-mock` 在全文件 4 处，`agent_query` 内 1 处）。
