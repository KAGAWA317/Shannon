# B6.rewrite.exec / 1 — SG2 批注草稿（执行器：parallel / hybrid / sequential）

范围（只读源码，未改任何 `.go`；只写本目录）：
`go/orchestrator/internal/workflows/patterns/execution/{parallel,hybrid,sequential}.go`

- 输入：`_work/reports/legacy-blocks.jsonl`，过滤 `classification=='rewrite'` 且 path 命中上述三个文件
- 命中：**31** 块 — parallel 12、hybrid 10、sequential 9（同目录另有 3 块 `delete`，不在本任务范围）
- 输出：`1/draft.jsonl`，字段 `block_id / note_id / lines / source_checked / note`

## 进度

| 文件 | 目标 | 已写 | 源码核对 |
|---|---|---|---|
| parallel.go | 12 | 12 | 12 |
| hybrid.go | 10 | 10 | 10 |
| sequential.go | 9 | 9 | 9 |
| 合计 | 31 | 31 | 31 |

## 写法

- 每条 2–3 行，首行 `// [SG2:go6.exec.<短名>]`，续行同为 `// ` 开头但不带 ID；实测最长一行 116 字符（上限 230）
- 首句＝做了什么 + 忽略会误判什么；续行只写条件、字段变形、静默后果、失败分支
- 不写「下一站 / 第几步 / 行号 / HTML 路径」；旧块里的导航句改写为跨边界字段事实
- 执行器族统一前缀 `go6.exec.`（仓库内此前无该前缀，无碰撞）

## 核对到并补进注释的代码事实（旧 facts 未写或写错）

- **超时口径**（helpers.go）：`agentStartToCloseTimeout` 默认 10 分钟；`human_in_loop` 为布尔 true 或字符串 "true" 时 48 小时。已写进 parallel / sequential 的首块。
- **hybrid 依赖等待不是写死 360 秒**：旧块说「写死 360 秒」，实际来自 `HybridConfig.DependencyWaitTimeout`；dag.go 默认配 `HybridDependencyTimeout: 360` 并乘 `time.Second`，research.go 另配 `6 * time.Minute`。注释改为「来自配置、默认 360 秒」。
- **`DependencyCheckInterval` 是死字段**：注释写「默认 30s」，全仓无读者；真正等待是 `AwaitWithTimeout` 谓词。
- **hybrid 的 err 分支走不到**：`ExecuteParallel` 从不返回非 nil 错误，agent 失败只留零值结果；于是 hybrid 把失败当成功收下（结果表写空回答、successCount 加一），其 errorCount 只统计等依赖超时与抢许可失败。
- **parallel 排空计数**：`processed < len(tasks) - skippedNil`；Acquire 失败发 `Future=nil` 只加 errorCount/skippedNil，永不增 processed。
- **parallel 返回值**：Metadata 里的 successful/failed 被 dag 包装层丢弃（只取 Results/TotalTokens）。
- **persist 副本差异**：parallel 的 `persistAgentExecutionLocal` 30s/3 次、State 恒 `COMPLETED`、只在成功分支调用；sequential 的 `persistAgentExecution` 5s/1 次、按 `result.Success` 写 FAILED。
- **sequential 前序结果错位**：键取 `tasks[j].ID` 而 `j` 是结果切片下标（只含成功项），中间失败会贴错标识。
- **sequential 档位两载体**：`AgentExecutionInput` 无 ModelTier 字段（只能写 context 键）；预算分支无条件写 `ModelTier` 并由 budget.go:370 写回 context，空值也会覆盖。
- **信号量容量 0/负数**：SDK `semaphoreImpl.Acquire` 判据 `size-cur>=n`，永不成立 → 任务卡到工作流取消。

## 未解决项

- 无阻塞项。旧块 `start/end` 行号与实际有少量偏移（如 parallel 首块报 2–6，注释块实为 1–7），本次以 `first` 文本定位核对；注释不引用行号，不影响产出。
