发现 2 处冲突

### 冲突 1｜工具路线页说 Python 的工具循环只在「Go 直连」时发生，实际上 Rust 调 /agent/query 时也会把工具名单交给 Python，循环就在 Python 里跑
- 页面甲：`02-traces/tools.html` 「执行｜Rust `execute_direct_tool`（预构造参数）或 Rust `execute_tool_calls`（模型选出的调用，gRPC 路径）；Python 工具循环只属于 Go 直连 `/agent/query` 的 HTTP 路径」
- 页面乙：`08-llm-service/index.html` 「工具执行｜Python 内 `_execute_and_format_tools`」（同页开头：「把一次查询变成一次或多次模型调用，在中间执行工具」）；`07-agent-core/index.html` 第三个出口也写明「一次 `query_agent`：`req.context` 全部转成 JSON，再塞入 `history`」，`available_tools` 非空时随之传给 Python
- 源码：`rust/agent-core/src/grpc_server.rs:1398` `llm.query_agent(&q, "agent-core", mode_str, Some(ctx), tools_option.clone())`（`tools_option` 来自 `1390` 行 `let tools_option = if has_suggested_tools { Some(req.available_tools.clone()) } else { None };`）；`python/llm-service/llm_service/api/agent.py:2358` `tool_results, exec_records, raw_records, cost_entries = await _execute_and_format_tools(`——Python 侧非流式分支拿到工具就建 `tools_param`（`agent.py:1884` `if effective_allowed_tools:`，`1887` `tools_param = []`）并执行工具、再回下一轮
- 哪边错：甲
- 应改成：Rust 自己执行工具的只有前两个出口（`tool_calls`、`tool_parameters`）；其余请求只要 `available_tools` 非空就把名单交给 Python，工具循环在 Python 里跑，与调用方是不是 Go 直连无关。

### 冲突 2｜工具路线页把一批工具调用当成并发、并说结果顺序不可依赖；实际是逐条串行 await、按调用顺序拼接
- 页面甲：`02-traces/tools.html` 「并发调用不要按顺序猜结果」「一次返回多个工具调用时，结果被拼成一段文本，没有保留每个调用的 ID。要判断哪个结果属于哪个调用，只能看工具名与参数文本，不能依赖顺序。」（四段表里也写「格式丢了调用 ID，并行调用无法逐一配对」）
- 页面乙：`08-llm-service/index.html` 「一批工具调用是串行 `await` 的，没有 `asyncio.gather`，并行调用的墙钟时间等于各自耗时之和」；同页「没有 `tool_call_id`……模型只能按顺序猜哪段属于哪个工具」「没有参数原文：模型看不到自己当时传了什么」
- 源码：`python/llm-service/llm_service/api/agent.py:3158` `for call in tool_calls:`（循环体内 `await` 单个工具，无并发原语）；`agent.py:3640` `"\n\n".join(formatted_results) if formatted_results else "",`——拼接顺序就是调用顺序
- 哪边错：甲
- 应改成：一批调用是逐条串行执行、结果按调用顺序拼成一段文本，顺序可以作为配对依据（结果里还带工具名）；真正缺的是 `tool_call_id` 和参数回显，不是「顺序不可靠」。

## 核对过、不构成冲突的四项

- `allowed_tools` 为空的语义（07 与 08 的不同说法）：不冲突。Rust 结构体把 `tools` 序列化成 `allowed_tools` 且值是 `Vec`（`rust/agent-core/src/llm_client.rs:21` `#[serde(rename = "allowed_tools")]`、`:152` `.unwrap_or_default()`），这条路径永远送数组、不会送 `null`；Python 侧 `agent.py:1773` 起把 `[]` 当「本次不给工具」。08 说的 `use_preset_tools=true` 例外在代码里真实存在（`agent.py:1762-1776`），但 `go/` 与 `rust/` 里没有任何写入点（全仓 grep 只命中 `agent.py` 的读取），gRPC 路径上打不开这个开关。所以 07 的「从这条路径到不了」成立。
  另：07 的「列表为空时这一处不拦任何名字」是 Rust 白名单检查的 fail-open，08 的「`[]` 才是不给」是 Python 侧的工具可用性，两者作用点不同，各自都对。
- 危险工具在哪一环被拦：四页里只有 08 做了断言（「这条路上不检查 `metadata.dangerous`，危险工具能不能进来只取决于请求或 preset 有没有写它」），源码 `python/llm-service/llm_service/api/tools.py:452` 「/agent/query 的白名单只与 registry.list_tools() 求交，全程不读 dangerous」与之相符，没有相反说法。
- 用量与 token 的两路来源：09 讲的是 Go 侧记账（`RecordTokenUsage` / `ExecuteAgentWithBudget`，幂等键含 Attempt），08 讲的是 Python 请求内逐轮累加，07 讲的是流式用量塞进 `tool_id=usage_metrics` 的假 `ToolResult`，三条各自描述不同环节，没有互相否定的两句。
- 50051 是否有鉴权：这四页都没有提过 50051、TLS 或鉴权，`01-architecture/index.html` 也只把它列成端口（「Rust · gRPC :50051」），没有任何一页对「有没有鉴权」下结论，因此无可对照的冲突。
