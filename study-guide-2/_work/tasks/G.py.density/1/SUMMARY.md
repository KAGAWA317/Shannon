# G.py.density — SUMMARY

## 结论

12 条批注草稿，5 个文件，每文件 ≤3 条。全部按「一处真实决策/状态变化」选取，判据是条件、后果、误判点三样都能从代码里读出来；没有为凑数保留的条目。

| 文件 | 条数 | note_id |
|---|---|---|
| `llm_service/api/agent.py` | 3 | `py2.stream-503-vs-mock`、`py2.forced-400`、`py2.function-call-any` |
| `llm_service/api/tools.py` | 2 | `py2.browser-gate-import`、`py2.list-danger-default` |
| `main.py` | 2 | `py2.redis-lazy-silent`、`py2.provider-init-mapping` |
| `llm_service/tools/builtin/browser_use.py` | 2 | `py2.browser-anon-session`、`py2.browser-no-url` |
| `llm_provider/anthropic_provider.py` | 3 | `py2.anthropic-no-timeout`、`py2.anthropic-max-nonstream`、`py2.anthropic-headroom-raise` |

未选 `registry.py`：可写的三处（`temp_instance` 双构造、`get_tool` 懒单例、`filter_tools_for_agent` 无调用点）都已被同文件 `[CH03]/[CH29]` 块或 `bash_executor.py` 的 `[CH]` 注释写过，新增句子删掉不丢信息。

## 与页面的对应关系

只有 1 条落在已有页面上：

- `py2.stream-503-vs-mock` → `08-llm-service` **s3**（正文：「检查 provider 是否配置（否则 503）」）。该 step 已挂 `py.stream-single-shot`（讲工具循环），本条补同一步里没有被锚定的 503 分支，并与 block 28 表末行「provider 未配置 → mock / 503」对照。

其余 11 条对应的决策，页面只在表格或段落里给过结论，**没有任何 step、也没有代码锚点**，因此不声称已覆盖，列入下面清单。

## 建议新增步骤（按页）

`08-llm-service`：

1. **forced_tool_calls 与流式互斥**（`py2.forced-400`）— block 13 表已有「400 拒绝」一行，建议补 step：`code_target` 指 `if query.forced_tool_calls:`，讲清拒绝发生在任何调用之前、非研究模式执行完清空白名单。
2. **tool_choice 的三态与降级**（`py2.function-call-any`）— 页面完全没提 `force_tools` 会改 API 强制级别；建议新增 step，落在 `function_call = (...)`，并回指 `loop_function_call` 降回 `auto` 那一行。
3. **浏览器工具的门是 import 探测**（`py2.browser-gate-import`）— block 8 表「浏览器工具」行只写了 `_HAS_BROWSER_TOOLS` 为真时注册；建议补一句「探测的是 aiohttp，不是 PLAYWRIGHT_SERVICE_URL」，并把该表行升级成 step。
4. **dangerous 只在接口侧生效**（`py2.list-danger-default`）— block 9 段讲了白名单两次收窄，没讲 `/tools/list` 与 agent 路径对「可见」的定义不同；建议新增 step 落在 `if exclude_dangerous:`。
5. **Redis 不可用时附件静默消失**（`py2.redis-lazy-silent`）— 页面没有 Redis 这一节；建议在「这一层没有的」callout 之后补 step，讲清启动不校验、`_resolve_attachments` 吞异常、`/health/ready` 不查 Redis。
6. **启动成功 ≠ 模型可用**（`py2.provider-init-mapping`）— 建议与 block 28 表末行合并成一个 step，锚 `await provider_manager.initialize()`。
7. **没有 session_id 时每次新开会话**（`py2.browser-anon-session`）— 浏览器工具在页面上只有注册一句话；若后续要讲工具执行，这是第一个该讲的失败模式。
8. **空地址的浏览器工具是「永远失败」而不是「不存在」**（`py2.browser-no-url`）— 与第 3 条同一段，建议合并成一个 step 的两半（注册门 + 调用早退）。
9. **非流式 16384 上限**（`py2.anthropic-max-nonstream`）— 页面「用量与成本」一节没有 max_tokens 夹紧；建议新增 step 或表格行。
10. **prompt 超 context 直接 500**（`py2.anthropic-headroom-raise`）— 与第 9 条同一函数，建议合并成一个「Anthropic 侧的两个硬边界」step。
11. **Anthropic 没有超时**（`py2.anthropic-no-timeout`）— block 39 表已有「未生效：构造时没传」，建议把该表行升级成 step，`code_target` 指构造函数那一行，读者才跳得到。

## 未解决 / 证据不足

- **CORS 行为没写**：`main.py` 的 `allow_origins=["*"] + allow_credentials=True` 看起来是安全口子，但本机没装 starlette，无法验证该组合下响应头到底回 `*` 还是回显 Origin。按「只写代码能证实的」放弃这一条，需要时再实测。
- **`_load_mcp_tools_from_config` 的 `override=True`**：会静默顶掉同名内置工具，但 `[CH04]` 块已写，且页面 block 8 表已写「整组缺失」，删句不丢信息，未新增。
- **Go 侧谁在发 forced_tool_calls、谁传 session_id**：本任务只读 Python，未回读 `go/orchestrator` 与 `rust/agent-core` 的请求构造，因此这两条的「上游为什么这么传」没有写进批注。
- **`selection_strategy.timeout_seconds` 是否有别的读取点**：只在本目录范围内 grep，未全仓核对；批注里只写了 `provider_settings.anthropic.timeout` 无落点这一件确定的事。

## 产物

- `notes.fragment.json` — 12 条 `insert_note`（`lang="python"`），每条 2 行白话 + 具体值。
- `targets.fragment.json` — 12 条 target，`kind` 由 `lib/lang_py.py::_classify` 现算。
- `PROGRESS.md` — 逐文件记录与校验口径。
