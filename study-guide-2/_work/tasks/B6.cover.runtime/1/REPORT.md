# B6.cover.runtime — Rust agent-core / Python llm-service 关键决定覆盖表

- 总条数: **50**
- covered_accurate: **21**
- covered_partial: **3**
- covered_wrong: **3**
- missing: **23**
- severity: high 28 / med 22 / low 0

## 判定口径

只从源码判定：逐文件读实现，不看 HTML 页面、不数批注。`covered_*` 指该决定是否已有 SG2 批注覆盖，以及批注是否与代码一致；`missing` 指代码里有、批注里没有的真实判断点。样本偏向「读者会误判」的点，不代表按行数统计的覆盖率。

## 最严重 5 个缺口

1. **rs.call-id-is-name**（grpc_server.rs:768/962）响应里 `tool_id` 填的是工具名，`ToolCall.call_id` 构造时直接 `None`；同名工具一轮调多次，结果与调用无法配对。全仓没有一处把调用 ID 带回去。
2. **rs.tools-client-no-timeout**（tools.rs:340）每个工具调用新建 `reqwest::Client::new()`，没有 `timeout`；HTTP 工具路径唯一时限来自外层 enforcer，绕过 enforcer 的调用（流式、单独调用）可以无限挂住。
3. **rs.registry-not-wired**（tool_registry.rs:71 + grpc_server.rs:1893）`ToolRegistry` 只在测试里被构造，服务的 `discover_tools` 返回空数组；`required_permissions` / `is_dangerous` 全仓无读取点，这份「工具名册」既不是候选池也不是门禁。
4. **rs.stream-disconnect-ignored**（grpc_server.rs:1696）下行 `tx.send` 的结果被 `let _` 丢弃：客户端断开后循环继续读到 final，buffer 攒到 1MB，模型侧 token 照付。
5. **rs.serial-partial-exec / rs.parallel-precheck**（grpc_server.rs:855 vs 589）串行分支逐条校验逐条执行，第 N 条越权时前 N-1 条已产生副作用；并行分支先全量校验再 spawn，一条越权整批不跑。`TOOL_PARALLELISM` 这个环境变量同时改变了失败的作用范围。

## 三处与源码不符的批注（covered_wrong）

- `ch.registry.002`（registry.py:244）称 dangerous 标记「只在一个地方被读」；`api/tools.py:458` 的 `/tools/list` 自己又读了一次。
- `ch.wasi-sandbox.001`（wasi_sandbox.rs:61）称纪元中断是杀死死循环的「唯一手段」；同一引擎开了 `consume_fuel` 并逐次 `set_fuel`，fuel 耗尽同样陷阱。
- `rs2.token-split-fabricated`（llm_client.rs:497）称 1/3:2/3 拆分「只保证相加等于 total」；整数除法下 total=5 得 1+3=4，并不守恒。

## 三处范围/措辞需收窄（covered_partial）

- `rs.simple-tools-collapse`（1310）写「后面 tools_option 只会是 None」；非空时是 `Some(available_tools)`（1373）。
- `ch.grpc-server.006`（500）批注挂在 `to_json` 辅助函数上，描述的是另一行的校验；且只讲一道闸，漏掉 `context.allowed_tools` 这道同样 fail-open 的闸（528-543）。
- `rs2.epoch-shared-clock`（537）后半句称 ticker 会泄漏；`stop_tx` 随 future 一起 drop，接收端立刻完成并 break（277）。

## 未覆盖到的声明范围

`workspace.rs`、`tracing.rs`、`safe_commands.rs` 的路径解析仅抽样；`llm_provider/base.py`、`providers/__init__.py`、`manager.py`、`api/tools.py`、`tools/builtin/*.py`、`main.py` 的批注未逐条与源码对读（本轮只对 `agent.py`、`tools/registry.py`、`anthropic_provider.py` 做了判定）。这些文件的 SG2 计数未计入本表。
