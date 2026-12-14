# C.rust.core 阶段小结：Rust agent-core 的 gRPC 入口与执行链路

> 复核基线：`D:/F/ZedProjects/Shannon`，分支 `study/reading-guide`。
> 本文件只依据源码静态阅读。**本机没有 Rust 工具链（cargo/rustc 不存在），未编译、未运行、未启动任何服务。**
> 行号只作阅读参考，最终定位以工具从当前文件重算的结果为准。
> 证据见同目录 `findings.jsonl`（62 条，ID 前缀 `E-rs.`）。

---

## 1. 先看骨架：一次请求在 Rust 里只有四个出口

Go 的 activity 用 `client.ExecuteTask` 或 `client.StreamExecuteTask` 调进来，Rust 侧只有一个实现结构 `AgentServiceImpl`。它的字段能说明这一层拥有什么：一个 512MB 的内存池（带后台清理）、一个可选的 WASI 沙箱模板、一个 HTTP 模型客户端、一个执行约束器（限流/熔断/超时）。

一元入口 `execute_task` 读完请求后，按以下顺序做判断，**每一支都会 return，所以同一个请求只会走一条**：

| 顺序 | 触发条件 | 实际动作 | 是否问模型 |
|---|---|---|---|
| 1 | `context.tool_calls` 是非空列表 | 逐个/并行执行这些工具，结果拼成响应 | 否 |
| 2 | `context.tool_parameters` 存在 | 执行一个指定名字的工具 | 否 |
| 3 | `mode` 是 Simple 或 Standard | 一次 `query_agent` 调用 | 是（Python 内部可能再跑工具循环） |
| 4 | 其余（Complex / 未指定） | 一次 `query_agent` 调用，但只带 session 历史 | 是 |

顺序本身就是语义：Go 只要把工具调用塞进 context，模型在这一轮就没有发言权。代码里那行日志写得很直白——`ENFORCING tool execution from orchestration parameters - bypassing LLM choice`。

容易被误读的是第 3 与第 4 支的差别。Simple/Standard 分支会把 `req.context` 的所有键逐个转成 JSON，再把 session 历史塞进 `history` 数组；Complex 分支只从 session 历史建 context，**没有遍历 `req.context`**。也就是说同一个请求改一下 mode，`role`、`system_prompt`、`allowed_tools` 这些键在 Complex 分支下不会到达 Python。这是代码写出来的形状，不是运行期偶发。

## 2. 一元路径上真正发生的三件事

**第一件：按请求克隆沙箱，再叠加两个目录。** `let mut _sandbox = self.sandbox.clone();` 之后，如果 `session_context.session_id` 非空就挂 session 工作区，如果 `user_id` 非空就挂用户记忆目录。`user_id` 的取值有优先级：先 `session_context.user_id`，为空才看 `metadata.user_id`，而 metadata 里的值等于 `orchestrator` 时被当作空。Go 侧只在 `SessionID` 或 `History` 非空时才构造 `SessionContext`，所以「只有 metadata」的请求很常见，此时 user_id 可能为空，记忆目录不挂载——这是条件分支的结果，不是异常。

**第二件：请求里的配置只有两个字段生效。** `if cfg.timeout_seconds > 0` 与 `if cfg.memory_limit_mb > 0` 是唯一两处读 `AgentConfig` 的地方。Go 每次都把 `MaxIterations: 10`、`EnableSandbox: true`、`EnableLearning: false` 一起传过来，Rust 一个都不读，Python 的请求模型里也没有 `max_iterations` 这个字段。改这个数字不会改变任何行为。

**第三件：执行前的目录配额闸。** 只有在 `req.context` 与 `session_context.session_id` 同时非空时，才会去量一次工作区目录大小；达到 `WORKSPACE_MAX_SIZE_MB`（缺省 500）就用 `resource_exhausted` 整请求拒绝。顺序值得注意：**先量再跑**，跑完再检查等于让一次写入先把磁盘塞满。

配额闸之后，三种执行形态都被同一个 `RequestEnforcer` 包住：估算 token 上限（`query.len()/4` 与 4096 比）→ 每用户令牌桶（缺省 10 rps）→ 滚动窗口熔断（错误率 0.5、窗口 30 秒、最少 20 个样本）→ 整体超时（缺省 30 秒）。四个失败被压成四个字符串，再在 `execute_task` 里翻成四种 gRPC 状态码。熔断与令牌桶都存在进程内存的 HashMap 里，重启归零、多副本各算各的；只有配了 Redis 地址，限流才变成跨副本共享。

## 3. 流式路径：四处实质差异，不只是「边发边收」

`stream_execute_task` 看起来是一元路径的孪生，读下来有四处不同，每一处都会改变行为：

1. **没有 enforcer。** 函数体里从头到尾没有 `self.enforcer`。流式请求不限流、不熔断、没有 per-request 超时，只有一层 600 秒（或请求 `config.timeout_seconds`）的流消费超时。代码写了这个缺失，是否构成问题取决于部署是否依赖这层限流。
2. **不执行工具。** 没有 `tool_calls` 分支，也没有 `tool_parameters` 分支，连沙箱都不克隆。请求直接进 `stream_query_agent`。这与 Python 侧一致：流式分支只调一次 `providers.stream_completion`，没有工具循环，带 `forced_tool_calls` 还会直接 400。Go 侧则在有工具时**强制关闭流式**（`useStreaming = false`），原因写在注释里——只有一元响应才带 `metadata.tool_cost_entries`。
3. **用量伪装成工具结果。** 结束帧里没有专门的 usage 字段可用，代码构造了一个 `ToolResult`，`tool_id` 固定为 `"usage_metrics"`，output 里放 total/input/output tokens 与 cost（各自带合理性区间：token 在 1..1000 万之间，cost 在 0..10000 之间）。Go 侧按 `ToolId` 当工具名收集结果，这个伪结果是否被识别取决于上游的过滤逻辑。
4. **取消不会传下去。** 三处 `tx.send` 的结果全部用 `let _ =` 丢掉。gRPC 客户端断开时接收端被 drop，发送立刻返回 Err，但循环里没有 break：任务继续消费上游模型流，直到收到 final 事件或 600 秒超时。**代码里没有任何显式取消/abort 分支**，能证明的是「没有这条路径」，不能证明 tokio 任务具体何时被调度结束。

流式响应的产出顺序是固定的：spawn 之后先发一帧 `Planning`（progress 0.0），然后每个 delta 发一帧 `Executing`（progress 0.0，只有 delta 有内容），最后发一帧 `Completed`（progress 1.0，message 是完整文本）。累积文本超过 1MB（`MAX_STREAM_BUFFER_SIZE` 常量）就发 `resource_exhausted` 并结束。如果上游从不发 final 事件，才轮到循环后面的兜底 `Completed`——注意 `return Ok(())` 在正常路径上会让兜底帧根本不执行。

## 4. llm_client：同一个 URL，两种消费

这是最容易看错的一处。`query_agent` 与 `stream_query_agent` **拼出的地址完全相同**，都是 `{base}/agent/query`；Python 侧也不存在 `/agent/stream` 路由（全仓库 python/ 下 grep 无结果）。真正的差别只有两点：

- 请求体里 `stream: false` 还是 `stream: true`；
- 响应的读法：一元是 `response.json()` 一次读完；流式是 `bytes_stream()` → `BufReader::lines()` → 每行 `serde_json::from_str`。

所以判断走哪条路，要看调用的是哪个方法，不能看 URL。这也解释了另一处「同标签不同实现」：Python 的流式响应把 `media_type` 写成 `text/event-stream`，但每条其实是 `json.dumps({...}) + "\n"`，没有 `data:` 前缀。**Rust 的逐行解析能对上，靠的是这个裸 JSON 行格式，而不是 SSE 帧格式**。若哪天真按 SSE 加前缀，这里会整条流解析失败。

其余请求构造两边一致：`mode` 推 tier（simple→small、complex→large、其余 medium），context 里的 `model_tier` 可以覆盖；`max_tokens` 只认 `context.max_tokens`，否则写死 **16384**——这覆盖了 Python 侧 `None = 按角色/层级取默认` 的行为；`temperature` 固定 0.7；trace 头的注入被注释掉了（`// TODO: Fix tracing import`），实际发出去的 header map 是空的。

一个不对称的失败语义值得记住：HTTP 非 2xx 会变成 `Err(HttpError)` 抛给上层；但 HTTP 200 且 `success: false` 时，函数返回 `Ok`，正文是 `Error response for: {原问题}`，用量全 0。**同一个「模型没答成」，一个变成错误，一个变成成功**，上层只能从正文措辞看出来。

## 5. 工具结果到底在哪里回到模型请求

答案不在 Rust。一元路径里 Rust 只做一次 `query_agent`，Python 的非流式分支才是工具循环的所在地：模型返回工具调用 → Python 执行 → 把结果拼成一条**普通 user 文本** `Tool execution result:\n{...}\n\n{followup}`，前一条是伪造的 assistant 文本 `I'll execute the {tool} tool to help with this task.` → 再次请求模型。预算也在那里：默认 3 轮、5 次调用、6 万字符（research 模式 20/25/30 万），且**在工具执行之后才检查**。

Rust 侧唯一把工具结果放回请求的地方，是第 1、2 个出口：Go 明确给出 `tool_calls` / `tool_parameters` 时，Rust 直接执行，不经过模型。这条路径的结果通过 `ExecuteTaskResponse.tool_results` 回到 Go，再由 Go 拼进下一轮 prompt——不经过 Python。

## 6. 资源限制与清理清单

| 位置 | 限制 | 作用域 | 备注 |
|---|---|---|---|
| `execute_task` | 工作区 >= 500MB 拒绝 | 请求级 | 执行前量目录；执行后只 warn |
| `RequestEnforcer` | 估算 > 4096 token | 单次执行 | 只算输入长度，不算真实用量 |
| `RequestEnforcer` | 10 rps/用户 | 进程内或 Redis | 配 Redis 才跨副本 |
| `RequestEnforcer` | 错误率 0.5 / 30 秒 / 20 样本 | 进程内 | 多副本不共享 |
| `RequestEnforcer` | 30 秒整体超时 | 单次执行（一元三形态） | 流式路径没有 |
| `stream_execute_task` | 1MB 累积文本 | 单条流 | 常量，不可配 |
| `stream_execute_task` | 600 秒（或 config） | 流消费循环 | 不含建连那一步 |
| `MemoryPool` | 512MB + 每 10 秒清扫 | 进程级 | 间隔由环境变量可调 |
| 沙箱 | timeout / memory_limit | 请求级 | 只有这两个字段被采纳 |

清理方面，代码里能看到的只有：内存池的后台清扫（`start_sweeper`）、每请求克隆的沙箱对象随请求结束 drop、以及流任务在 final/超时/错误后自行结束。**没有**看到针对上游 HTTP 连接、spawn 出去的工具任务、或已断开的 gRPC 流的显式 abort。并行工具分支用 `Semaphore` 限制并发并等待所有 handle，因此任务不会被遗留——但前提是它们能自己返回。

## 7. 字段对应：Go 传了什么，Rust 用了什么

| Go（`agentpb`） | Rust 是否读 | 用在哪 |
|---|---|---|
| `metadata.task_id` | 是 | 响应 `task_id`；流式缺省 `"stream-task"` |
| `metadata.user_id` | 是 | 限流键、记忆目录；等于 `orchestrator` 视为空 |
| `metadata.session_id` | 是 | 工具 context 兜底注入 `session_id` |
| `metadata.tenant_id / labels / created_at / max_agents / token_budget` | 否 | Go 也未赋值，两端一致忽略 |
| `query` | 是 | 模型请求正文；长度/4 作为估算 token |
| `context` | 是 | Simple/Standard 全量透传；工具分支读 `tool_calls` / `tool_parameters` / `allowed_tools` |
| `mode` | 是 | 选分支、推 tier、转字符串给 Python |
| `available_tools` | 是 | 白名单（空=放行）、`allowed_tools` 来源 |
| `config.timeout_seconds` | 是 | 沙箱执行超时；流式总超时 |
| `config.memory_limit_mb` | 是 | 沙箱内存上限 |
| `config.max_iterations / enable_sandbox / enable_learning` | 否 | 传了没人读 |
| `session_context.session_id` | 是 | 工作区解析、工具 context |
| `session_context.history` | 是 | 注入 `context.history` 数组 |
| `session_context.user_id` | 是 | user_id 首选来源 |
| `session_context.persistent_context / files_created / tools_used / total_tokens_used / total_cost_usd` | 否 | 完全未读 |

反向字段也要注意：`ExecuteTaskResponse` 的 `metrics.latency_ms` 在模型路径写死 `100`，而 Go 侧 `if resp.GetMetrics().LatencyMs > 0` 会拿它覆盖本地真实计时；并行工具分支则把各工具耗时之当 `latency_ms`，墙钟时间只进日志。`final_state` 只要构造出响应就一定是 `Completed`——失败走 gRPC 状态码，不走这个字段。

## 8. 「代码写了」与「运行时一定发生」

- **代码写死的**：地址是 `/agent/query`；`stream` 布尔；16384 的 max_tokens；0.7 温度；`latency_ms: 100`；1MB 流缓冲；600 秒缺省流超时；并行度上限 32；能力声明里的 512MB 与 10 并发。
- **取决于请求的**：走哪个出口（context 里有没有 `tool_calls` / `tool_parameters`）；是否挂工作区与记忆目录；是否触发配额拒绝；mode 决定 tier 与是否丢 context。
- **取决于部署的**：`TOOL_PARALLELISM`（缺省 1，串行）、`WORKSPACE_MAX_SIZE_MB`（500）、`MEMORY_SWEEP_INTERVAL_MS`（10000）、`LLM_SERVICE_URL`、`ENABLE_AGENT_STREAMING`（Go 侧缺省 1）、限流/熔断阈值是否被配置文件覆盖、`models.yaml` 是否存在（不存在则成本恒为 0）。
- **离线无法确认的**：reqwest 的 client 级 timeout 对流式响应体是否逐步生效；`WasiSandbox::clone` 内部共享到什么程度；`tokio::spawn` 的任务在客户端断开后实际存活多久。

## 9. 复验方法（纯静态，未编译）

```bash
# 1. 入口与两支是否存在、是否真的没有 enforcer
grep -n "self.enforcer\|stream_query_agent\|query_agent" rust/agent-core/src/grpc_server.rs
# 2. 两个方法拼的地址是否相同
grep -n "agent/query" rust/agent-core/src/llm_client.rs
# 3. Python 侧是否真的没有 /agent/stream
grep -rn "\"/agent/stream\"\|'/agent/stream'" python/
# 4. 流式响应体是不是裸 JSON 行
grep -n "ensure_ascii=False" -A2 python/llm-service/llm_service/api/agent.py | grep -n "\\\\n"
# 5. 配置只认两个字段
grep -n "cfg\." rust/agent-core/src/grpc_server.rs
# 6. 括号/字符串平衡（无 rustc，仅词法）
python - <<'PY'
s=open(r"D:/F/ZedProjects/Shannon/rust/agent-core/src/grpc_server.rs",encoding="utf-8").read()
print(s.count("{")-s.count("}"), s.count("(")-s.count(")"))
PY
```

---

## 10. 候选批注锚点建议（6 个，均避开函数头与既有 SG2 锚点）

> 注意：这三个文件里已经有大量旧的 `[CHxx][导读]` / `[★核心]` / `[!坑点]` 教学块（含 `grpc_server.rs` L1-7、L95-101、L189-202、L1080-1093 与 `llm_client.rs` L16-22、L28-33）。下列锚点若与这些块相邻，需由 F 组先判定旧块归属再决定插入位置，避免出现两套解释同一行。

1. **`rust/agent-core/src/grpc_server.rs`** ｜ `AgentServiceImpl::execute_task` ｜ 条件语句 ｜ 锚点原文 `if cfg.timeout_seconds > 0 {`（父级 `if let Some(cfg) = &req.config`）
   建议 ID：`rs.config-two-fields`
   唯一性提示：同一字面量在本文件出现两次（`execute_task` 的沙箱配置段，与 `stream_execute_task` 里读流超时的那段）。定位时必须限定「所属方法 `execute_task` + 父级 `if let Some(cfg) = &req.config` + 紧跟 `set_execution_timeout`」，不能只按文本匹配。
   理由：这是「跨层契约按需收窄」的唯一落点——五个字段只有一个半被采纳，其余静默忽略。放在这里能直接解释「传了不等于生效」。

2. **`rust/agent-core/src/grpc_server.rs`** ｜ `AgentServiceImpl::execute_direct_tool` ｜ 条件语句 ｜ 锚点原文 `if !req.available_tools.is_empty() && !req.available_tools.contains(&tool_name) {`
   建议 ID：`rs.allowlist-fail-open`
   理由：全链路唯一的工具名越权拦截，却只在白名单非空时生效；空列表等于全放行。前置取反是理解重点，不是「有校验」三个字。

3. **`rust/agent-core/src/grpc_server.rs`** ｜ `AgentServiceImpl::execute_task` ｜ 赋值语句 ｜ 锚点原文 `let tools_option = if has_suggested_tools {`
   建议 ID：`rs.tools-three-state`
   唯一性提示：同一字面量在 `execute_task` 内出现两次（Simple/Standard 分支与 Complex 分支各一处）。定位必须限定「所属分支 `match req.mode()` 的 `Simple | Standard` 臂」，否则会命中后一处。
   理由：三态坍缩的中转点。必须与 `llm_client.rs` 的 `unwrap_or_default()` 连读才能看出 `None` 与 `[]` 在两次转换后合并，Python 的角色预设分支永远走不到。

4. **`rust/agent-core/src/grpc_server.rs`** ｜ `AgentServiceImpl::stream_execute_task` ｜ 赋值语句 ｜ 锚点原文 `let (tx, rx) = mpsc::channel(128);`
   建议 ID：`rs.stream-cancel`
   理由：这一个 channel 同时决定两件事——消费慢时的背压，以及客户端断开后发送失败被 `let _ =` 吞掉、循环继续跑。取消语义在这里，而不在某个 `abort` 调用里。

5. **`rust/agent-core/src/grpc_server.rs`** ｜ `AgentServiceImpl::stream_execute_task` ｜ 赋值语句 ｜ 锚点原文 `tool_id: "usage_metrics".to_string(),`
   建议 ID：`rs.stream-usage-as-toolresult`
   理由：协议里没有流式 usage 字段，代码把 token 与成本塞进一个假 ToolResult。这是「协议缺字段时的临时形状」的典型样本，也解释 Go 侧为何要按 tool_id 过滤。

6. **`rust/agent-core/src/llm_client.rs`** ｜ `LLMClient::stream_query_agent` ｜ 赋值语句 ｜ 锚点原文 `let url = format!("{}/agent/query", self.base_url);`
   建议 ID：`rs.stream-same-url`
   理由：与 `query_agent` 的同一行地址字面相同，差别只在 `stream: true` 与逐行消费。这条正好对应「同名 URL 不代表消费方式相同」；与文件里已有的 `[SG2:rs.query-agent-url]`（L152，位于 `query_agent` 内）不冲突，因为锚在不同的方法、不同的语句。
