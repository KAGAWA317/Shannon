# G.rs.density — PROGRESS

任务：为 `rust/agent-core` 的 5 个源文件补 SG2 源码批注草稿。只写本目录两个 fragment，不改源码、不改页面。

## 0. 口径（含一次返工）

- 第一轮按「每文件 2–4 条、总数 12–16」铺开，候选 16 条。其中多条是把页面表格或已有 `[CH]` 块复述一遍（四道闸的 4096/10rps/20 样本/30 秒、`latency_ms: 100`、`tool_calls` 空列表、工作区配额），删掉不丢信息，全部作废。
- 按纠偏重做：**以一处真实决策或状态变化为单位**，每文件 ≤3 条，宁少勿滥。判据三条——条件是什么、后果是什么、忽略它会误判什么；三条都能从代码里读出来才留。
- 每条在 `reason` 里注明对应的页面/步骤（`study-guide-2/content/pages/*.json` 的 block 号与 step id）。没有页面步骤覆盖的，不在 reason 里自称覆盖，统一进 `SUMMARY.md` 的「建议新增步骤」。
- 只写代码能证实的：不写行号、不引用旧 `[CH]`、不写运行期观测结论（本机无 Rust 工具链）。

## 1. 先读到的边界

- 已有 SG2 位置（需避开）：`grpc_server.rs` 5 条（`rs.exit-order` / `rs.exit-tool-params` / `rs.simple-tools-collapse` / `rs.complex-history-only` / `rs.stream-direct-llm`）、`llm_client.rs` 1 条（`rs.query-agent-url`）、`enforcement.rs` 1 条（`rs.enforce-four-gates`）。`wasi_sandbox.rs` / `main.rs` 无。
- 页面锚点现状：`07-agent-core` 的 s1–s6 正好覆盖上面 6 条已有批注；s2 之外没有讲「拒绝后返回什么码」，s5 之外没有讲 Redis 失败，s6 之外没有讲 1 MB 上限。`wasi_sandbox.rs` / `main.rs` 没有任何 step。
- 结论：新批注只能落在 s1–s6 没锚到的决策上，否则就是给页面做注脚。

## 2. 逐文件（待写 → 已写）

- [ ] `grpc_server.rs`：3 条候选
- [ ] `llm_client.rs`：3 条候选
- [ ] `enforcement.rs`：1 条候选
- [ ] `wasi_sandbox.rs`：2 条候选
- [ ] `main.rs`：2 条候选
