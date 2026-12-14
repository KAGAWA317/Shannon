# C.rust.core / 尝试 1 — 进度

任务：读透 rust/agent-core 的 gRPC 入口与执行链路。

## 状态：已完成（未编译，纯静态阅读）

- [x] 读 `rust/agent-core/src/grpc_server.rs`（2128 行）— AgentService 全部方法 + 私有 execute_direct_tool / execute_tool_calls + 5 个转换辅助函数
- [x] 读 `rust/agent-core/src/llm_client.rs`（584 行）— AgentQuery / query_agent / stream_query_agent / token 与成本计算
- [x] 读 `rust/agent-core/src/enforcement.rs`（327 行）+ `config.rs` 默认值 — 限流 / 熔断 / 超时
- [x] 读 `protos/agent/agent.proto`、`protos/common/common.proto` — 字段全集
- [x] 对照 Go 侧 `go/orchestrator/internal/activities/agent.go`（请求构造、流式开关、runStreaming/runUnary）
- [x] 对照 Python `python/llm-service/llm_service/api/agent.py`（/agent/query 双形态、流式 NDJSON、非流式工具循环）
- [x] 落盘 `findings.jsonl`：62 条（E-rs.001 … E-rs.062），逐行 JSON 校验通过，snippet 全部 ≤120 字符
- [x] 落盘 `SUMMARY.md`：链路骨架、四出口、流式四点差异、同 URL 两种消费、工具结果回灌位置、限制清单、字段对应表、代码/运行时/部署三层区分、复验命令、6 个锚点建议
- [x] 词法自检：三个 Rust 文件 `{}` / `()` / `[]` 计数均为 0 差；6 个锚点原文全部命中（并标注两处重复字面量的唯一性约束）

## 关键结论（一句话版）

Rust 这一层只做一次模型调用或一次（组）工具执行，真正的多轮工具循环在 Python 的非流式分支；
流式路径既不限流也不执行工具，且客户端断开不会中止上游消费。

## 未解决

- 未编译（本机无 cargo/rustc），所有结论仅来自源码阅读与词法检查。
- reqwest client 级 timeout 对流式响应体是否逐步生效，离线无法确认。
- 运行时生效值（TOOL_PARALLELISM / WORKSPACE_MAX_SIZE_MB / ENABLE_AGENT_STREAMING / 限流阈值）取决于部署。
