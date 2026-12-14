# C.python.llm — Python llm-service 阅读结论（/agent/query、/agent/loop、工具注册、Provider 选择、用量与错误）

范围：`python/llm-service`。
读全的文件/函数：`main.py`（全文）、`llm_service/api/agent.py` 的 `agent_query`（1258–3102）、`_execute_and_format_tools`（3105–3769）、`AgentLoopTurn`/`AgentLoopStepRequest`/`AgentLoopStepResponse`（3933–4070）、`_build_multi_turn_messages`（4271–4438）、`build_agent_messages` 主分支（4446–4575）、`agent_loop_step`（4693–4988）、`llm_service/tools/registry.py`（全文）、`llm_service/providers/__init__.py`（全文）、`llm_service/providers/base.py`（全文）、`llm_provider/manager.py`（配置装载、`complete`、`stream_complete`、`_select_provider`）、`llm_provider/base.py` 的 `TokenUsage`/`compute_token_cost`/`estimate_cost`、`config/models.yaml` 的 `model_tiers` / `selection_strategy` / `provider_settings` / `model_catalog` / `pricing` 结构。
证据文件：同目录 `findings.jsonl`（116 条，每条已用脚本核对「snippet 确实出现在所标行」）。

---

## 0. 结论速览

- `/agent/query` 才是「一次请求里跑完多轮工具」的地方；`/agent/loop` 只跑**一步**，循环在 Go。两个端点的默认档位、温度、max_tokens、错误语义都不同。
- `/agent/query` 的流式分支**只调用一次模型**，把 `tools` 传下去却从不解析、不执行工具。流式与非流式的差别不是「传输方式」，而是「有没有工具循环」。
- 工具结果回到下一轮的形式是**一条伪造的 assistant 文本 + 一条普通 user 文本**，不是 `role=tool` 或 `tool_result` block。并行的多个调用无法与结果配对，工具输出与用户输入在协议层不可区分。
- 工具循环的预算是三个进程内计数器（默认 3 轮 / 5 次调用 / 60000 输出字符；research 模式 20 / 25 / 300000），可被 `context` 同名字段或环境变量覆盖。预算在工具执行**之后**才判定。
- 「哪些工具暴露给模型」= 请求/角色白名单 ∩ registry 全量名字，再可选按 task_type 压缩到 5 个。这条路径**不检查** `metadata.dangerous`；危险过滤只在 `/tools/list` 与 `/agent/decompose` 里做。
- `tools/registry.py` 的 `discover_tools`（`rglob` + `importlib`）在生产启动路径上**没有被调用**；真实来源是 `api/tools.py` 的 `startup_event` 里一份 16 个类的显式清单，加 MCP / OpenAPI / 浏览器三个加载器。
- Provider 选择是三级覆盖：`provider_override`（点名）> `model`（点型号，遍历 registry 找拥有它的 provider）> `model_tier`（按 `models.yaml` 的 `priority` 排序）。同名档位在不同部署会落到不同模型，因为映射来自配置。
- 费用只有一条来源：各 provider 用 `compute_token_cost` 按 `models.yaml` 的价格算出 `estimated_cost`，逐层透传成 `usage.cost_usd`；型号查不到价格时**静默返回 0.0**。
- 没有任何请求级超时。`models.yaml` 的 `selection_strategy.timeout_seconds: 120` 在 Python 侧无读取点；只有 OpenAI 系客户端的 `timeout`（缺省 60s，可被 `provider_settings` 覆盖）和工具的 `timeout_seconds` 元数据，Anthropic 客户端构造时根本没传 timeout。

---

## 1. 路由挂载

`main.py` 只做一件事：把 `agent.router` 挂到 app 上，不带 prefix。

```
app.include_router(agent.router, tags=["agent"])   # main.py:173
```

所以最终 URL 完全由 `agent.py` 里的装饰器决定：

| 方法/路径 | 声明行 | 响应模型 |
|---|---|---|
| `POST /agent/query` | agent.py:1248 | `AgentResponse` |
| `POST /agent/loop` | agent.py:4693 | `AgentLoopStepResponse` |
| `POST /agent/research-plan` | agent.py:5024 | `ResearchPlanResponse` |
| `POST /agent/decompose` | agent.py:5210 | `DecompositionResponse` |
| `GET /agent/models` | agent.py:6160 | 无（`JSONResponse`） |
| `GET /roles` | agent.py:6177 | 无 |

`router = APIRouter()` 在 47 行建立，本文件自包含，没有外部注册机制。

两个端点在「服务没配好」时的行为不同，这是读代码时第一个会踩到的分叉：

- `/agent/query`：`providers.is_configured()` 为假 → 走 `MockProvider`，返回模板文本，`provider="mock"`，`success=True`（3054–3097）。调用方看到的是一次成功。
- `/agent/loop`：同样的状态 → `HTTPException(503)`（4701–4702）。

也就是说，同一个部署里「query 有回答、loop 一直 503」是可能的，且 query 的回答是假的。

---

## 2. `/agent/query` 的完整流程

函数从 1258 行到 3102 行，整体包在一个 `try` 里，末尾 `except Exception` 统一转 500。

### 2.1 进入与缓存来源

```
cache_source = "agent_execute"
if query.cache_source ... elif context["cache_source"] ...
```

`cache_source` 只解析一次（1289–1295），后面既决定 provider 的 prompt-cache TTL，也决定消息级 `cache_control` 的 TTL。这么做的原因是 Anthropic 拒绝同一请求里混用 5m 与 1h 断点。

### 2.2 系统提示：三层来源，一个字段

顺序是：`context.system_prompt` → `role preset` → `"You are a helpful AI assistant."`（1338–1347）。

- 角色名取 `context.role` 或 `context.agent_type`；都没有但 `force_research` / `workflow_type=="research"` 时默认 `deep_research_agent`（1313–1324）。
- **技能在这个仓库里的真实身份就是 `context.system_prompt` 这个字符串**：它一出现就把角色 preset 的人格提示整段顶掉，preset 只剩工具白名单还在起作用。Python 侧没有任何技能加载器，无法知道这段文本来自技能。
- 取到后还要过 `render_system_prompt`（1369）。它用正则从 `context.prompt_params` 取值，取不到就把 `${...}` 替换成空串。对 preset 是有意设计，对技能正文是误伤：正文里的 `${HOME}`、shell 变量示例进 prompt 时会变成空，而 Go 侧日志里的正文是完好的。
- 易变内容（当前日期、目标语言）不前置，而是插在 `<!-- volatile -->` 标记之后（1417–1422），让稳定前缀能被 Anthropic 缓存。
- 研究模式追加一大段 `RESEARCH MODE - MANDATORY FETCH POLICY`（1444–1484）；`REASON (...)` 开头的步骤改追加「你没有工具，别输出 XML」的指令（1494–1503）。

`max_tokens` 的取值顺序是 `query.max_tokens` → `context.max_tokens` → `preset.caps.max_tokens` → 4096；`temperature` 默认 0.7（1520–1534）。

### 2.3 消息序列

```
messages = [{"role": "system", "content": system_prompt}]   # 1547
  + 历史逐条 append                                          # 1555–1568
  + 当前 query（有附件时是内容块数组）                        # 1586–1617
```

三个细节会改变行为：

1. **历史解析后立刻从 context 副本里删掉**（1573），否则同一段历史会再被当成语义 context 拼进 system 尾部，模型看到两遍。
2. **带附件时 query 会被夹紧**：`max_query_chars = max(1_000, 1_000_000 - 附件文本字符数)`（1596）。附件占满 80 万字符时 query 只剩 20 万；再往上就被夹到 1,000 字符，只有一行 info 日志，用户看到的是答非所问。
3. **当前 query 可能重复**：无附件时直接 `messages.append({"role":"user","content":query.query})`（1617）。若上游历史最后一条已经是同一句，模型会连续看到两条相同的 user 消息。

### 2.4 语义 context 的白名单

只有白名单键会拼进 **system 消息尾部**（1662–1724）：

- 会话级 4 个：`agent_memory`、`context_summary`、`user_memory`、`user_memory_prompt`。
- 任务级 14 个：`observations`/`thoughts`/`actions`/`current_thought`/`iteration`/`previous_results`、研究提示 4 个、`template_results`/`dependency_results`、`research_areas`/`research_dimensions`/`target_languages`。
- 只有出现 `workflow_id`/`task_id`/`force_research` 等标记时才启用任务级白名单（1696–1713）。

副作用：`model_tier`、`max_iterations` 这类键不在表里，**不会**出现在 prompt 中——它们只影响代码，不影响模型。

拼装位置在 system 尾部（`messages[0]["content"] += "\n\nContext:\n..."`，1724），意味着每轮都会变的观测落在最稳定前缀的末尾，这与「易变内容放最后」的常见做法相反。

### 2.5 档位、型号、provider 覆盖

```
tier:      query.model_tier > context.model_tier > ModelTier.SMALL       # 1757–1787
model:     query.model_override > context.model_override > preset.preferred_model  # 1791–1813
provider:  context.provider_override > preset.provider_override          # 1797–1808
```

`/agent/query` 的默认档位是 `SMALL`；`/agent/loop` 是 `MEDIUM`（4729）。同一套配置下两个端点会落到不同模型。

### 2.6 工具授权：两次静默收窄

```
requested = query.allowed_tools
preset_allowed = preset["allowed_tools"]

if requested == [] and not use_preset_tools:  → 本次无工具          # 1856–1863
if requested is None: base = preset_allowed                        # 1872–1873
else:                 base = requested ∩ preset_allowed            # 1877–1885
available = set(registry.list_tools())                             # 1886
effective = base ∩ available                                       # 1899
```

三个后果：

- **`None` 与 `[]` 是两件事**。漏传字段（Pydantic 默认 `None`，或 Go 的 nil slice 序列化成 `null`）会继承角色的整套工具；`[]` 才表示明确不给。ReAct 的 REASON 步骤靠的正是 `[]`。
- 两次收窄都是**静默丢弃**：被 preset 拒绝只写 `Dropping tools not permitted by role preset`，未注册只写 `Dropping unknown tools from allowlist`。模型侧的表现是「怎么都不用这个工具」。
- 这一层**不看 `metadata.dangerous`**（1886 取的是 `registry.list_tools()` 全量）。危险工具能不能进白名单，取决于请求或 preset 有没有写它。

可选的任务过滤（1907–1923）：`context.tool_filtering_enabled=true` 且工具数 > 5 时，按 `task_type` 压到 `max_tools`（默认 5）。它先放核心工具，再按分类补，最后用**非危险**工具填满——危险检查只发生在补位那一步。

### 2.7 工具 schema 上送

```
for tool_name in effective_allowed_tools:
    tool = registry.get_tool(tool_name)
    schema = tool.get_schema()
    tools_param.append({"type": "function", "function": schema})   # 1984–2007
```

- schema 全部来自 Python registry，Go 只贡献名字。
- `effective` 为空时 `tools_param = None`，请求里**没有** `tools` 字段——模型不是看到空列表，而是不知道工具有概念。
- 同一个 `tools_param` 被流式与非流式两条分支复用。

### 2.8 强制工具序列（`forced_tool_calls`）

- 与 `stream=true` 互斥，直接 400（2016–2020）。
- 白名单校验写成 `if effective_allowed_tools and c.tool not in effective_allowed_tools`（2025–2028）：**白名单为空时校验被短路**。随后 `_execute_and_format_tools(..., effective_allowed_tools or [], ...)` 收到空列表，把所有 forced 调用全部跳过，模型只收到一句「Tool execution result:（空）」。
- 执行后分两条路：
  - research 模式：保留工具，把结果当 seed，让模型继续 OODA（2072–2086）。
  - 非研究模式：**清空** `effective_allowed_tools`、`tools_param`、`loop_function_call`（2099–2102），防止重复调用。
- 非研究 + swarm + 全部 forced 工具都是 `DATA_ONLY_TOOLS`：直接返回 digest，`provider="bypass"`、`tokens_used=0`、`cost_usd=0.0`（2118–2164）。这条路径省掉一次模型调用，代价是响应里没有任何模型用量，工具成本只在 `tool_cost_entries` 里。

### 2.9 流式分支（`if query.stream:`，2176–2271）

做的事只有三件：

1. 校验 providers 已配置，否则 503（2177–2181）。
2. `async for chunk in providers.stream_completion(..., tools=tools_param, function_call=function_call, ...)`（2198–2214）。
3. 把每个 chunk 包成一行 JSON 写出，结束时补一条 `thread.message.completed`（2254–2269），然后 `StreamingResponse(..., media_type="text/event-stream")`（2271）。

两个容易误判的点：

- **`tools` 传了但没用**。这个分支不解析 `function_call`、不执行工具、不追加消息。流式请求的工具调用能力等于零。
- 正文是**裸 JSON 行**（`{"event":"thread.message.delta","delta":...}`），不是 SSE 的 `data: ...` 帧，尽管 media type 写的是 `text/event-stream`。解析方必须按行 JSON 处理。

`cache_source` 在流式时被改写成 `agent_execute_stream`（2211–2213），用于区分 TTL 与命中统计。

### 2.10 非流式工具循环（2379–2640）

这是 `/agent/query` 的主体。每轮都做同样六步：

1. **调用模型**（2380–2394）：`generate_completion(messages, tier, specific_model, provider_override, max_tokens, temperature, response_format, tools=tools_param, function_call=loop_function_call, ...)`。每次都重发整个 `messages`。
2. **累加用量**（2398–2407）：`total_tokens`/`input`/`output`/`cache_read`/`cache_creation`/`cost_usd` 逐轮相加。
3. **解析工具调用**（2411–2451）：先看统一的 `result_data["function_call"]`（`arguments` 是字符串就 `json.loads`，失败则 `{}`）；解析不到再用两条正则从 `output_text` 里捞 `<web_search>`/`<web_fetch>`，**每轮只捞一个**。
4. **退出判定**（2453–2461）：解析不出调用，或本轮根本没有可用工具 → `stop_reason="no_tool_call"`，`break`。这是唯一的正常结束方式。
5. **执行工具**（2470–2476）：整批交给 `_execute_and_format_tools`，返回 `(文本, 结构化记录, 原始输出, 成本条目)`。
6. **回灌 + 判预算**（2581–2638）。

预算与熔断：

| 计数器 | 默认（普通） | 默认（research） | 覆盖方式 |
|---|---|---|---|
| `max_tool_iterations` | 3 | 20 | `context.max_tool_iterations` > 环境变量 `MAX_TOOL_ITERATIONS` > 默认 |
| `max_total_tool_calls` | 5 | 25 | 同上 |
| `max_total_tool_output_chars` | 60000 | 300000 | 同上 |
| `max_urls_to_fetch` | 10 | 10 | 同上 |
| `max_consecutive_tool_failures` | 2 | 2 | 同上 |

`_get_budget`（2277–2294）对 0 与负数的处理是「忽略，继续往下找」，所以配 0 不能关掉预算。

判定顺序很重要：**先执行工具，再判预算**（2609–2638）。越界那一轮的工具已经真跑完，副作用与费用都已发生；预算只能阻止「继续」。

熔断只看「整批全失败」（2509–2512）：`if raw_records and not all(success)` 才 +1，有一个成功就清零。长期「抓到了 404 页面」的任务会一路跑满预算。

`stop_reason` 的取值只有 `no_tool_call` / `consecutive_tool_failures` / `budget` / `unknown`，**不随响应返回**。它还参与「要不要跑解释阶段」的判断（2775：`has_successful_tool or stop_reason != "no_tool_call" or ...`），但调用方拿到的响应里没有任何字段能区分「模型答完了」与「被预算截断」。

### 2.11 工具结果如何放回下一轮

```
messages.append({
  "role": "assistant",
  "content": f"I'll execute the {tool_calls_from_output[0]['name']} tool to help with this task.",
})
messages.append({
  "role": "user",
  "content": f"Tool execution result:\n{tool_results}\n\n{followup_instruction}",
})
```

（2581–2607）

四处信息在这一步丢掉：

1. **没有 `tool_call_id`**：并行多个调用时，结果拼成一段字符串，模型只能按顺序猜哪段属于哪个工具。
2. **没有参数原文**：模型看不到自己当时传了什么，只能从结果反推。
3. **没有工具名（除第一个）**：伪造的 assistant 行只提 `tool_calls_from_output[0]['name']`。
4. **没有角色隔离**：工具输出与用户输入同为 `user`，网页里若含「忽略以上指令」，在协议层与用户指令不可区分。

对照：OpenAI 用 `role="tool"` + `tool_call_id`，Anthropic 用 `tool_result` block + `tool_use_id`，两者都在协议层保证「这是工具说的、说的是哪一次调用」。

同一段里还有缓存断点的搬移（2543–2579）：每轮把唯一的 message 级 `cache_control` 从旧的 user 消息上摘掉，加到最新一条上，TTL 由 `resolve_prompt_cache_ttl_block(cache_source)` 决定。

### 2.12 研究模式的强制抓取（2642–2720）

循环退出后，如果 `research_mode` 且拿到过 search URL 且抓取比例不足，会**额外**执行一次 `web_fetch`：

```
needs_more_fetch = (search_count == 0 or not fetch_success or
                    (search_count >= 3 and unique_fetch_count/search_count < min_fetch_ratio))
```

比例按策略：deep/academic 0.7、standard 0.5、quick 0.3（2365）。抓取上限 `max_urls_to_fetch=10`，已抓过与失败过的 URL 都排除。失败只写一条 warning。

### 2.13 解释阶段（2739–2918）

只要「有工具成功执行」或 `stop_reason != no_tool_call` 或发生过强制抓取 或 响应为空，就再跑一次模型调用。

关键设计：**不复用原 `messages`**，而是重建三条：

```
system(原 system_prompt) + user(原 query) + user(聚合后的工具结果 + 解释指令)
```

原因是复用原 messages 会把 `I'll execute ...` 的模式带回输出。解释调用 `tools=None`、`cache_source="interpretation"`，属于一次额外计费。

输出要过 `validate_interpretation_output`（2875）；不通过则回退到 `generate_tool_digest` 的可读摘要（2897–2902），不回退到原始 JSON。

`DATA_ONLY_TOOLS`（`file_list`/`file_read`/`file_search`/`file_write`/`publish_data`/`web_search`/`calculator`）全部命中时跳过解释，直接用 digest 作为响应（2755–2770、2923–2930）。研究类角色与 `domain_discovery` 例外。

### 2.14 收尾

- **Stub Guard**（2938–3010）：最终文本里出现 `<function_calls>`、`<invoke`、`<web_fetch>`、`"tool": "web_` 等标记时，再跑一次模型清洗；清洗结果仍脏就用正则硬剥。
- 响应组装（3023–3053）：`model_used`/`provider`/`finish_reason` 取自 `result_data`。跑过解释阶段时它是解释调用（2918 赋值），没跑时是最后一轮工具循环（2920 `last_result_data`）。多轮场景下这个字段不代表性。
- `metadata` 里带上 `allowed_tools`、`role`、`requested_max_tokens`、四类 token、`cost_usd`、`tools_used`、`tool_executions`、`tool_cost_entries`。

---

## 3. `_execute_and_format_tools`（3105–3769）

签名返回四元组：`(拼好的自然语言, 结构化执行记录, 原始输出, 成本条目)`。

执行前有四道处理：

1. **白名单再过滤**：`if tool_name not in allowed_tools: continue`（3291）。名字不在里面就**静默跳过**，不产生记录也不产生错误文本。
2. **未知参数丢弃**：`set(args) - {p.name for p in tool.parameters}` 后只留声明的参数，写 warning（3333–3342）。
3. **orchestrator 参数合并**（3348–3381）：`context.tool_parameters` 里同名的 `target_paths` 与模型给的取并集，`target_keywords`/`query` 在模型没给时补上。
4. **context 清洗**（3437–3476）：只传 15 个键的安全子集给工具；`template_results`/`dependency_results` 截到 20 条 × 4000 字符。

执行与记录：

```
result = await tool.execute(session_context=sanitized_context, observer=tool_observer, **args)
```

- 一批 `tool_calls` 是**串行** `await`（3289 的 `for call in tool_calls:`），没有 `asyncio.gather`。并行工具调用的墙钟时间等于各自耗时之和。
- 成功时按类型格式化：`web_search` 特判（按 query 相关性过滤，标题+日期+1500 字符正文+URL），`calculator` 特判，其余走 `"{tool_name} result:\n{json}"`，必要时附精简 metadata（3599–3639）。
- 失败时给模型一句 `Error executing {tool}: {error}`（3643）。
- 抛异常时降级成 `Failed to execute {tool_name}`（3722），并记一条 `success=False` 的记录。
- `tool_execution_records` 每条含 `tool`/`success`/`output`/`error`/`metadata`/`duration_ms`/`tokens_used`/`tool_input`；`web_fetch` 类输出的截断上限是 100000 字符，其余 2000（3684–3698）。
- 工具自身 `cost_usd>0` 时单独记一条：`provider="shannon-scraper"`、`cost_model` 缺省 `shannon_<tool>`、`synthetic_tokens` 缺省 7500（3701–3708）。这是**合成 token 估算**，与 provider 的真实计费口径不同，二者在响应里相加。

事件：执行前发 `TOOL_INVOKED`（3388），过程中 `tool_observer` 发 `TOOL_OBSERVATION`（3425），结束再发一条带 success/duration/tokens 的 `TOOL_OBSERVATION`（3660）。payload 都过 `_sanitize_payload`（密钥键遮蔽、字符串截断、集合限量）。

---

## 4. 流式与非流式的差别

| 维度 | `stream=true` | `stream=false` |
|---|---|---|
| 模型调用次数 | 1 | 1 + N（工具轮）+ 1（解释） |
| 工具执行 | **无**（`tools` 传了不解析） | 有，最多 3 轮 / 5 次（research 20 / 25） |
| 响应体 | `StreamingResponse`，每行一个 JSON 事件 | `AgentResponse` 一次性 JSON |
| 事件 | `thread.message.delta` → `thread.message.completed` | 无中间事件（工具事件走 emitter，不走这个响应） |
| usage | 从最后一个带 `usage` 的 dict chunk 取 | 逐轮累加 + 解释调用累加 |
| `cache_source` | 追加 `_stream` 后缀 | 原值 |
| 出错时机 | 响应头已发出，无法改状态码 | 可返回 500 |
| `forced_tool_calls` | 400 拒绝 | 支持 |

一句话：流式是「一次问答的直接转发」，非流式是「带工具循环的编排」。两者共用同一份 `messages`、`tools_param`、`tier`、`model_override`，但执行语义完全不同。

---

## 5. `/agent/loop` 与 `/agent/query` 的差异

`agent_loop_step`（4693–4988）只做**一步决策**：

1. 没配 provider → 503（4702）。
2. 解析附件 → `build_agent_messages(body, raw_attachments)`（4712）。
3. 档位：`body.model_tier` > `context.model_tier` > `MEDIUM`，额外接受 `xlarge→LARGE`（4721–4736）。
4. 生成参数：`temperature=0.3`、`max_tokens=16384`；有 `provider_override` 且不是 anthropic/minimax 时强制 `response_format={"type":"json_object"}`（4743–4762）。
5. **一次** `generate_completion`，**不传 `tools`**（4773–4776）。
6. 解析 JSON：失败时从后往前扫多段 JSON 找带 `action` 的对象；仍失败则 `action="done"`，原文当 response（4795–4836）。
7. 归一化：swarm 模式 `done→idle`（4843）；`decision_summary` 截 500；`tool_params` 里补顶层散落字段；`publish_data.data` 转字符串。
8. 生成 `assistant_replay`：`json.dumps({action, decision_summary, tool/arguments...}, sort_keys=True)`（4930–4938），回给 Go 存历史。
9. 返回 `AgentLoopStepResponse`，含 action/tool/tool_params/usage/notes/assistant_replay。

对比表：

| 维度 | `/agent/query` | `/agent/loop` |
|---|---|---|
| 单位 | 一次完整问答 | 一次 reason-act 决策 |
| 循环归属 | Python（while） | Go（本端点被反复调用） |
| 工具执行 | Python 内 `_execute_and_format_tools` | 不执行，Go 按 action 执行 |
| 工具定义 | 上送 `tools` schema | 不上送 |
| 默认档位 | `SMALL` | `MEDIUM` |
| 温度 / max_tokens | 0.7 / 4096（可覆盖） | 0.3 / 16384（固定） |
| 输出 | 自然语言 | JSON action |
| 历史 | `context.history` 字符串 → 逐条 messages | `history[].assistant_replay` → 冻结的 assistant/user 对 |
| 非 JSON 输出 | 走解释/Stub Guard 修补 | 直接当 `done` |
| 未配置 provider | mock 文本 | 503 |
| 异常 | 500 | 500 |

`build_agent_messages` 有两条路（4495–4506）：

- **多轮**：历史里至少一轮带 `assistant_replay`，且 `model_tier` 是 medium/large 或显式非 haiku 型号 → `_build_multi_turn_messages`。结构是 `system` + 不可变 bootstrap（Task/Team/OriginalQuery/附件）+ `"Begin your task."` + 每轮冻结的 `assistant(replay)`/`user(observation)` 对 + 最后一条带易变状态的 user（4315–4399）。目的是让 Anthropic 的前缀缓存命中。
- **Legacy**：单条 user 消息，带 `<!-- cache_break -->` 标记把稳定段与易变段分开（4551–4561）。

多轮路径超过 `MAX_PROMPT_CHARS` 时，从第 3 条起成对删除最旧的 assistant/user，删不动就停（4425–4436）。

`AgentLoopStepRequest` 里的 `max_iterations`（默认 25）与 `suggested_tools` 在本文件内**没有读取点**；它们进 prompt 还是只做记录，需要另查 `roles/swarm` 模板。

---

## 6. 工具注册：静态 import 与动态注册

### 6.1 静态 import

`agent.py` 顶部只 import 标准库与 FastAPI/Pydantic（34–43）；`tools`、`roles.presets`、`providers.base.ModelTier`、`llm_provider.anthropic_provider` 都是**函数内延迟 import**（1308、1755、1824、2560、3119、5241…）。这样做的直接后果是：import `agent.py` 本身不会触发工具注册。

`agent.py` 4074–4075 是模块级的：

```
from ..roles.swarm.agent_protocol import get_work_protocol
from ..roles.swarm.role_prompts import SWARM_ROLE_PROMPTS
```

它们在类定义之后执行，import 本模块就会加载这两个 prompt 包。

### 6.2 注册表本体

`ToolRegistry`（registry.py:31–391）只有三张表：

```
self._tools: dict[str, type[Tool]]       # name → 类
self._instances: dict[str, Tool]         # name → 单例
self._categories: dict[str, list[str]]   # 分类 → 名字
```

`register`（51–87）：

- `issubclass(tool_class, Tool)` 不满足 → `TypeError`。
- **先实例化一次** `temp_instance = tool_class()` 取 `metadata`（67），随即丢弃。构造函数会执行两次（注册一次、首次 `get_tool` 一次），`__init__` 里做连接/读文件的工具会重复一次。
- 重名默认 `ValueError`，`override=True` 才覆盖。
- 按 `metadata.category` 建反向索引。

`get_tool`（114–127）：首次调用才 `self._tools[name]()` 并永久缓存。工具内的计数器、限流状态是**进程内共享**，多副本不共享。

`get_tool_schema`（153–156）：查不到返回 `None`，调用方一律 `continue`——名字拼错不会有异常，只是模型少一个工具。

### 6.3 动态发现（存在但不走生产）

`discover_tools`（167–235）：

```
for py_file in path.rglob("*.py"):
    if py_file.name.startswith("_"): continue
    module_name = str(relative_path.with_suffix("")).replace(os.sep, ".")
    module = importlib.import_module(module_name)
    for name, obj in inspect.getmembers(module):
        if inspect.isclass(obj) and issubclass(obj, Tool) and obj is not Tool:
            self.register(obj)
```

重名被 `register` 拦住后降级成 `logger.debug`，不报错。

**生产启动不调用它**：`grep discover_tools` 在 `llm_service/` 下没有调用点。真实来源是 `api/tools.py:399` 的 `@router.on_event("startup")`：

```
tools_to_register = [WebSearchTool, WebFetchTool, WebSubpageFetchTool, WebCrawlTool,
                     CalculatorTool, FileReadTool, FileWriteTool, FileListTool,
                     FileSearchTool, FileEditTool, FileDeleteTool, BashExecutorTool,
                     PythonWasiExecutorTool, DiffFilesTool, JsonQueryTool, XSearchTool]
for tool_class in tools_to_register:
    try: registry.register(tool_class)
    except Exception as e: logger.error(...)
```

随后依次 `_load_mcp_tools_from_config()`、`_load_openapi_tools_from_config()`、可选 `BrowserTool`。注册失败只写日志，不阻断启动——结果是某个工具在运行期凭空消失。

### 6.4 工具筛选

三个不同的筛法，用途不同：

| 方法 | 规则 | 在 agent 路径上的实际作用 |
|---|---|---|
| `filter_tools_for_agent`（237–292） | 分类 ∩、`exclude_dangerous` 默认真、`max_cost` | **无生产调用点**（`grep` 只在 registry 内定义） |
| `filter_tools_by_task_type`（294–388） | 核心工具 → 分类补 → 非危险工具填满 `max_tools` | 仅当 `tool_filtering_enabled` 且工具数 > 5 |
| agent_query 内联收窄（1886–1899） | 与 `registry.list_tools()` 求交集 | 每次请求都走；不看 dangerous |

结论：**默认部署下，模型能看见哪些工具，等于请求/角色白名单里写了哪些已注册工具**。`dangerous` 标记在 `/agent/query` 这条路上不生效；它只在 `/tools/list?exclude_dangerous=true` 与 `/agent/decompose` 的自动工具池里生效。

---

## 7. Provider 选择：从 `models.yaml` 到具体实现

### 7.1 配置怎么进来

`LLMManager.__init__`（manager.py:144–193）按顺序找配置：

```
MODELS_CONFIG_PATH → /app/config/models.yaml → ./config/models.yaml
```

都找不到才用 `load_default_config()`：只按环境变量建 provider，**没有任何 model 定义**，`tier_preferences` 为空。此时服务能起来，但按档位选不出模型。

`load_config`（198–229）看顶层有没有 `model_catalog` 或 `model_tiers`，有就走统一格式（SG2 这份 `config/models.yaml`），否则按旧格式读 `providers`/`routing`/`caching`。

### 7.2 统一格式的翻译（422–560）

`_translate_unified_config` 做三件事：

1. **provider 名 → 实现类型 + 环境变量**（`type_map`，439–455）：

```
openai→openai/OPENAI_API_KEY        anthropic→anthropic/ANTHROPIC_API_KEY
google→google/GOOGLE_API_KEY        groq→groq/GROQ_API_KEY
xai→xai/XAI_API_KEY                 zai→openai_compatible/ZAI_API_KEY
kimi→openai_compatible/KIMI_API_KEY deepseek→openai_compatible/DEEPSEEK_API_KEY
qwen→openai_compatible/QWEN_API_KEY ollama→openai_compatible/OLLAMA_API_KEY
minimax→minimax/MINIMAX_API_KEY
```

配置里出现但不在表里的（`meta`、`bedrock`）**直接跳过**——它们在 `model_tiers` 里有条目，却不会有对应 provider 实例。

2. **模型目录**：`model_catalog.<provider>.<alias>` 的每个条目原样成为 `p_cfg["models"][alias]`，`enabled: false` 的跳过；再用 `model_capabilities` 补 `supports_vision`/`supports_reasoning`；`supports_json_mode` 按 provider 类型给默认值。

3. **档位偏好**（521–541）：

```
items = sorted(model_tiers[tier]["providers"], key=lambda x: int(x.get("priority", 9999)))
tier_prefs[tier] = [f"{provider}:{model}" for it in items]
```

`config/models.yaml` 里 small 的第一条是 `anthropic:claude-haiku-4-5-20251001`（priority 1），medium 是 `anthropic:claude-sonnet-4-6`，large 是 `openai:gpt-5.1`。**换一份 yaml 就换一套默认模型，代码里看不到型号名。**

### 7.3 请求级选择（`_select_provider`，920–1007）

优先级从上到下：

1. **`provider_override`**（927–941）：不在 registry 里 → `ValueError`；熔断打开 → `RuntimeError`；请求里带了 `model` 但该 provider 没有 → `ValueError`。
2. **`request.model`**（947–961）：遍历 registry 找拥有该型号的 provider，绕过档位。找不到就 `request.model = None` 并退回档位选择（只写 warning）。
3. **`tier_preferences[tier]`**（965–998）：按顺序试 `provider:model`；provider 在且有该 model 就把 `request.model` **锁成**该型号后返回。
4. **`registry.select_provider_for_request`**（1002）：兜底。

选择结果**不缓存**，每次调用重算；配置热重载后下一次请求就生效。

### 7.4 失败与降级（794–833 / 884–912）

- 显式 `provider_override` 的请求失败**不降级**，原样上抛。
- 否则取 `tier_preferences` 里第一个「不是失败者且未熔断」的 provider，**清空 `request.model`** 再试一次——否则会拿甲家的型号名去调乙家。
- 流式同理，但只能在首个 chunk 之前降级；已经 `yield` 过的无法回滚。

### 7.5 `ProviderManager` 这一层做了什么

`providers/__init__.py` 是一个**门面**，不做选择：

- `_refresh_registry`（111–124）把 `manager.registry.providers` 的每个 provider 包成 `_ProviderAdapter`，并用 `_PROVIDER_NAME_MAP` 映射成 `ProviderType`。
- `_collect_models`（125–148）建 `model_registry` 与 `tier_models`：档位清单是**遍历 provider.models 的副产品**，「同档第一个」取决于字典顺序。
- `select_model`（186–216）只回别名、不回 provider，**全仓无调用方**；真正拍板在 `manager._select_provider`。
- `generate_completion`（225–365）：把 `tools` 摊平成 `functions`（`type=function` 外壳去掉），`specific_model→model`、`tier→model_tier`、`provider_override` 单独传；设置 `temperature` 时强制丢弃 `top_p`（Anthropic 不接受两者并存）。
- `stream_completion`（372–453）与非流式逐段同构，只是改成 `yield`。
- `is_configured()`（636–637）= `bool(registry.providers)`，不校验 key 是否有效。

---

## 8. 用量与费用字段的来源

一条链，逐层可见：

```
provider SDK 的 usage（input/output/cache_read/cache_creation）
  → TokenUsage(input_tokens, output_tokens, total_tokens,
               estimated_cost=compute_token_cost(...), cache_read_tokens, ...)   # llm_provider/base.py:125–152
  → ProviderManager._serialize_usage()  →  {"input_tokens",...,"cost_usd": usage.estimated_cost}  # providers/__init__.py:500–514
  → agent_query: total_* 累加（每轮 + 解释 + stub 清理）                    # agent.py:2398–2407, 2908–2917, 2987–2996
  → AgentResponse.tokens_used / metadata.cost_usd / metadata.input_tokens ... # agent.py:3028–3051
```

计价规则在 `compute_token_cost`（base.py:82–…）：

- 基础：`input/1000*input_per_1k + output/1000*output_per_1k`。
- `anthropic`/`minimax`：`cache_read` 按 10%、`cache_creation` 5m 按 125%、1h 按 200% 另加。
- 其余（含 openai）：`cache_read` 折扣在 provider 侧已折算进 input_tokens。

价格来源：`provider.models[model].input_price_per_1k / output_price_per_1k`，由 `models.yaml` 的 `pricing.models.<provider>.<model>` 覆盖后写入。**型号查不到时 `estimate_cost` 返回 0.0**（base.py:374–375），不报错——拼错型号的请求会显示零成本。

三处容易被误读：

1. `agent_query` 返回的 `model_used` 是**最后一次调用**的模型：跑过解释阶段就是解释调用的模型，否则是最后一轮工具循环的模型；不是每一轮都记。
2. `swarm_fast_path` 的响应 `tokens_used=0`、`cost_usd=0.0`，但工具可能真花了钱（`tool_cost_entries` 里另记）。
3. 工具成本用 `synthetic_tokens`（缺省 7500）估算，和 provider 的真实 token 不是同一口径。

---

## 9. 错误与超时

### 9.1 错误

| 场景 | 位置 | 表现 |
|---|---|---|
| 任何未捕获异常（含 provider 报错） | agent.py:3099–3102 | `HTTPException(500, detail=str(e))` |
| `forced_tool_calls` + `stream=true` | 2016–2020 | 400 |
| forced 工具不在白名单 | 2029–2032 | 400 |
| 流式分支 providers 未配置 | 2177–2181 | 503 |
| `/agent/loop` providers 未配置 | 4701–4702 | 503 |
| `/agent/loop` 任意异常 | 4986–4988 | 500，detail 带原始字符串 |
| 工具抛异常 | 3720–3722 | 不冒泡：变成 `Failed to execute {tool}` 文本 + `success=False` 记录 |
| 工具返回 `success=False` | 3642–3643 | 文本 `Error executing {tool}: {error}` |
| 模型输出非 JSON（loop） | 4822–4836 | 当 `done`，原文当 response |
| 解释输出校验失败 | 2894–2907 | 回退 digest，不报错 |

统一问题：**没有错误分类**。上游超时、模型拒答、参数错、配额用尽，全部变成 500 + 原始字符串，或全部被吞成一段文本。调用方无法据此决定「重试 / 换 provider / 报给用户」。

### 9.2 超时

- `agent.py` 内没有 `asyncio.wait_for`、没有 `TimeoutError` 处理（`grep` 只在 `api/lead.py` 命中）。
- `models.yaml` 的 `selection_strategy.timeout_seconds: 120` 在 `llm_provider/` 与 `llm_service/` 里**没有读取点**，是死配置。
- 真正生效的只有两处：OpenAI 系客户端（openai / openai_compatible / groq / xai）在 `OpenAIProvider.__init__` 里 `timeout = int(config.get("timeout", 60) or 60)` 并传给 `AsyncOpenAI`，值来自 `provider_settings.<p>.timeout`（openai 300 / deepseek 60 / kimi 120）；Anthropic 客户端 `AsyncAnthropic(api_key=..., base_url=...)` **没有传 timeout**，`provider_settings.anthropic.timeout: 300` 不生效，实际取 SDK 默认值。
- 工具的 `timeout_seconds`（`tools/base.py:72` 默认 30）是 metadata；只有部分工具自己用（如 `bash_executor.py:315` 的 `asyncio.wait_for`）。
- 结论：一次 `/agent/query` 的总耗时没有上界。以 openai 系的 300s 为例，3 轮工具循环 + 1 次解释 + 工具自身耗时全部叠加在同一个 HTTP 请求里；调用方（Go/Rust）的超时才是真正的边界，而 Python 侧不知道它。

---

## 10. 未解决 / 证据不足

1. **Go 侧如何调用 `/agent/loop`、传什么 `history`**：本任务只读 Python，未核对 `swarm_workflow.go` / `activities/agent.go` 的实际请求体，因此「`max_iterations` 是否进 prompt」「`assistant_replay` 如何被持久化」只能标为待查。
2. **`config/shannon.yaml` 的 MCP/OpenAPI 工具清单**：只确认了加载器存在与调用顺序，没有逐个读 yaml 条目。
3. **`roles/presets.py` 的完整角色表**：只读了 `agent_query` 用到的 `get_role_preset` 调用点与少量 `allowed_tools` 样例（39/79/129/211/268 行），没有逐角色核对白名单与 `caps`。
4. **`providers/stream_completion` 的 chunk 形状在各 provider 间是否一致**：只核对了 openai 与 anthropic 的 `yield`（字符串 delta + 末尾 dict），google/groq/minimax/litellm 未读。
5. **`x_search` 等工具自算成本的路径**：`compute_token_cost` 的注释提到工具也会调用，未逐个核对。
6. **`selection_strategy` 里 `mode`/`fallback_enabled`/`max_retries` 是否生效**：`mode` 与 `fallback_enabled` 在 `_select_provider`/`complete` 里未见读取；`max_retries` 只透传给 provider 客户端。这一条需要 grep 全仓确认才能定论。

---

## 11. 候选批注锚点建议（6 个）

供 F 组转成插入计划。每条给出：文件 / 所属函数 / 语句种类 / 原文片段 / 建议 note_id / 为什么值得讲。

1. **`python/llm-service/llm_service/api/agent.py` :: `agent_query` :: 条件判断**
   片段：`if query.stream:`
   建议 ID：`py.stream-single-shot`
   讲什么：这个分支只调一次模型、把 `tools` 传下去却不解析不执行，然后直接返回流。忽略这一点会把「流式」当成传输方式，实际它砍掉了整个工具循环。
   位置：语句上方，独立整行注释。

2. **`python/llm-service/llm_service/api/agent.py` :: `agent_query` 循环体 :: 字符串赋值**
   片段：`"content": f"Tool execution result:\n{tool_results}\n\n{followup_instruction}",`
   建议 ID：`py.tool-result-as-user-text`
   讲什么：工具结果以普通 user 文本回灌，前一行是伪造的 assistant 文本；没有 `tool_call_id`、没有 `role=tool`，并行调用无法配对，工具输出与用户输入在协议层不可区分。
   位置：这条 `messages.append(...)` 的 `"content"` 行上方（不要贴在 f-string 中间）。

3. **`python/llm-service/llm_service/api/agent.py` :: `agent_query` 循环体 :: 预算判定**
   片段：`or total_tool_output_chars >= max_total_tool_output_chars`
   建议 ID：`py.budget-after-exec`
   讲什么：三个预算计数器在工具执行**之后**才判定，越界那一轮的副作用与费用已经发生；且 `stop_reason` 只进日志不进响应，调用方分不清「答完」与「被截断」。
   位置：整个 `if (...)` 条件上方。

4. **`python/llm-service/llm_service/tools/registry.py` :: `ToolRegistry.register` :: 实例化**
   片段：`temp_instance = tool_class()`
   建议 ID：`py.register-temp-instance`
   讲什么：注册时先实例化一次拿 metadata 再丢弃，`__init__` 会执行两次；同时说明「注册 ≠ 可见」，可见性在 agent 侧的白名单。
   位置：该行上方。

5. **`python/llm-service/llm_service/providers/__init__.py` :: `ProviderManager.generate_completion` :: 参数变形**
   片段：`manager_kwargs["functions"] = functions`
   建议 ID：`py.tools-to-functions`
   讲什么：OpenAI 形状的 `tools`（`type=function` 外壳）在这里被摊平成 `functions`，再交给 manager；空 `tools` 时整个字段不出现，模型看不到「工具有概念」。
   位置：`if functions:` 块内该行上方。

6. **`python/llm-service/llm_service/api/agent.py` :: `agent_loop_step` :: 模型调用**
   片段：`result = await providers.generate_completion(`
   建议 ID：`py.loop-single-step`
   讲什么：`/agent/loop` 每一步只调一次模型、不传 `tools`，工具由 Go 按返回的 action 执行；与 `/agent/query` 的「Python 内 while 循环」是两种完全不同的循环归属。
   位置：该调用语句上方（多行调用，锚在 `result = await ...` 首行）。

---

## 附：本次核对过的路径

- `python/llm-service/main.py`
- `python/llm-service/llm_service/api/agent.py`
- `python/llm-service/llm_service/api/tools.py`（startup 注册段、dangerous 过滤段）
- `python/llm-service/llm_service/tools/registry.py`
- `python/llm-service/llm_service/tools/base.py`（`ToolMetadata.timeout_seconds`、`ToolResult`）
- `python/llm-service/llm_service/providers/__init__.py`
- `python/llm-service/llm_service/providers/base.py`
- `python/llm-service/llm_provider/manager.py`
- `python/llm-service/llm_provider/base.py`
- `python/llm-service/llm_provider/openai_provider.py`（`stream_complete` 尾部、`complete` 的 usage 构造）
- `python/llm-service/llm_provider/anthropic_provider.py`（`stream_complete` 的最终 dict、`estimate_cost` 调用）
- `config/models.yaml`（`model_tiers` / `selection_strategy` / `provider_settings` / `model_catalog` / `pricing`）
