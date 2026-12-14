# D.rpc6 回执（尝试 1）

任务 ID：D.rpc6 / D：普通 Simple 请求的 unary → Rust → Python → Provider 可达条件与返回链
角色：D 分析（只读源码；仅写本目录）

## 结论（白话）

普通 Simple 请求（未指定根工作流、模板、角色、工具参数）在 Go 侧先拿到默认工具白名单：

1. 无 `SuggestedTools` 且 `DISABLE_DEFAULT_TOOLS` 未开时，`allowedByRole = ["python_executor"]`（agent.go:1120）。
2. 白名单非空 → `useStreaming = false`（agent.go:1584-1586），请求走 `ExecuteTask`（agent.go:1933）。
   流式只可能在「允许工具、已选调用、工具参数」三项全空时先试；失败再补发 unary，模型可能被请求两次（agent.go:2176-2194）。
3. 跨 gRPC 只带工具名 `AvailableTools`（agent.go:1512）。Rust 的 `execute_task` 先看 `context.tool_calls`、再看 `context.tool_parameters`；两者都不存在才进模型路径（grpc_server.rs:1286/1331）。空工具列表被压成布尔（1375），`None` 在 llm_client 里又变成空数组（llm_client.rs:161-165）。
4. Simple 分支调 `query_agent`，`agent_id` 固定写 `agent-core`（grpc_server.rs:1450）；请求体 `stream: false`（llm_client.rs:219），发往 `/agent/query`（157）。
5. Python 的 `agent_query` 用 `allowed_tools=["python_executor"]` 与 generalist 预设（空）求交，再与 registry 求交（agent.py:1833-1899）；会组装 function schema（2002），`tool_choice=auto`（2174），进入 `while True` 的 `generate_completion` 循环（2388）。
6. 模型不返回 `function_call` → `no_tool_call` 退出（2468），单次请求即答；返回了才执行工具并回灌，之后可能再跑一次 `tools=None` 的解释请求（2785-2863）。
7. 返回链：Python 正常恒 `success=true`（3035）；Rust 对 200 一律 Ok，并把 `success:false` 译成 `Error response for: …` 仍算成功（llm_client.rs:269-283）；Rust 把状态写死 `Ok`（grpc_server.rs:1481），`latency_ms` 写死 100（1486）；Go 用 proto 状态判 `Success`（agent.go:2089），并优先采用 100ms（1942）。因此 Activity 的 `Success: true` 不代表模型答成。

## 四类条件

| 类别 | 进入条件 | 实际发生了什么 | 关键证据 |
|---|---|---|---|
| 默认工具 | 无建议工具且 `DISABLE_DEFAULT_TOOLS=0`（代码默认） | 白名单 `["python_executor"]`，工具非空 → 关流式 → unary | E-D.rpc6.001/003/005/007 |
| 只给参数 | `ToolParameters` 非空、`SuggestedTools` 为空 | 不走 forced；`executeAgentCore` → Rust 的 `tool_parameters` 分支直接执行工具，不请求模型 | E-D.rpc6.016/022 |
| 强制工具 | 两项都非空（Simple/ExecuteAgent 同一条件） | `ExecuteAgentWithForcedTools` 绕过 Rust，直接 POST `/agent/query` 带 `forced_tool_calls` | E-D.rpc6.013/014/015 |
| 流式 | 三项全空且 `ENABLE_AGENT_STREAMING=1` | 先 `StreamExecuteTask` → Rust 直接 `stream_query_agent`；Python 单次调用、无工具循环；失败回退 unary | E-D.rpc6.004/030/047 |

## 核对过的路径与符号

- `go/orchestrator/internal/activities/agent.go`：`executeAgentCore`（默认工具、streaming gate、请求构建、`runUnary`/`runStreaming`）、`ExecuteAgent`、`ExecuteAgentWithForcedTools`
- `go/orchestrator/internal/activities/simple_task.go`：`ExecuteSimpleTask`
- `go/orchestrator/internal/workflows/simple_workflow.go`：`SimpleTaskWorkflow`
- `go/orchestrator/internal/workflows/orchestrator_router.go`：`OrchestratorWorkflow`（SuggestedTools 下传）
- `rust/agent-core/src/grpc_server.rs`：`AgentService::execute_task`、`stream_execute_task`
- `rust/agent-core/src/llm_client.rs`：`LLMClient::query_agent`、`extract_token_split`
- `python/llm-service/llm_service/api/agent.py`：`AgentQuery`、`agent_query`（白名单、schema、function_call、循环、解释、响应、mock、500）
- 辅助（不在 R6 清单）：`llm_service/providers/__init__.py`、`llm_provider/manager.py`、`roles/presets.py`、`tools/registry.py`、`api/tools.py`

## 产物

- `study-guide-2/_work/tasks/D.rpc6/1/evidence.jsonl`：64 条，字段含 id/path/symbol/scope/stmt_kind/snippet/line/line_end/sha256/snapshot_sha256/snapshot_match/supports/limits。
- `study-guide-2/_work/tasks/D.rpc6/1/blocks.json`：6 段可直接合入 s15/s16 前后的无目标块（callout/p/table），另 2 个 step 依赖新锚点。
- `study-guide-2/_work/tasks/D.rpc6/1/anchors.json`：2 个新锚点的 target/note 定义、插入位置逐行原文、反向操作与风险；只交计划。

## 证据 ID 清单（分组）

- 001-006：Go 默认工具与流式门；`AvailableTools` 只带名字。
- 007-011：unary 调用点、流式回退、proto 状态判成功、固定 100ms。
- 012-017：ExecuteAgent/Simple 的 forced 条件与绕过 Rust 的直连路径。
- 018-019：Activity 输入与路由器下传建议工具的条件。
- 020-031：Rust 两个提前出口、空列表坍缩、Simple/Complex 分支、恒 Ok、固定耗时、流式入口。
- 032-037：`/agent/query`、`unwrap_or_default`、`stream:false`、非 2xx 才 Err、`success:false` 折 Ok、token 1/3:2/3。
- 038-047：Python 三态白名单、schema、function_call、流式单次调用。
- 048-055：非流式 Provider 请求、function_call 解析、无调用/预算出口、解释条件、最终响应、mock、500。
- 056-064：Provider 门面与选择顺序、generalist 空预设、registry 交集、python_executor 注册。

## 未解决项

1. **页面并发漂移**：写作时页面为 `481a02…`，收束前观察到 `3b29fb…`（新增 `activity-start` 等）。s15/s16 的 id 与正文未变，但合入前必须按 id 重读当前页。
2. **两个 step 未落锚**：`act.unary-execute-task`、`py.agent-provider-call` 只在 `anchors.json` 里，尚未写入源码、`targets.json`、`notes.json`；不合入锚点就只合 6 段无目标内容。
3. **Python 锚点与旧块相邻**：插入点正上方 2380-2386 是 `[CH02][导读]` 整块旧教学注释；需先按 §7.2 处理，或放弃该 step。
4. **s15 代码目标偏松**：仍指向 URL 构造行 `llm_client.rs:157`，不是真正发送的 `request_builder.send()`（242）。本次未改，建议主代理决定是否新增目标。
5. **运行时未核实**：`DISABLE_DEFAULT_TOOLS`、`ENABLE_AGENT_STREAMING`、Provider 是否配置，均按代码默认与分支推断；未启服务、未发请求。
6. **不可达分支**：Rust 的 `success:false` 折 Ok 在 `/agent/query` 上目前走不到（Python 正常恒 true、失败 500）；结论来自静态枚举，未运行验证。

## 建议复验

1. `python -c "import json;[json.loads(l) for l in open('study-guide-2/_work/tasks/D.rpc6/1/evidence.jsonl',encoding='utf-8')]"`。
2. 逐条按 `path` + `line` 取行，确认 `snippet` 为子串；再算 SHA-256 与 `snapshot_sha256` 比对。
3. 合入 `blocks.json` 前按 `s15`、`s16` 重新定位；先合 6 段无目标块，再决定是否落 `anchors.json`。
4. 落锚后跑工具链的 `verify-targets`（以 `study-guide-2/tools/guide.py` 当前 CLI 为准），确认两个目标各自唯一且不同行。
