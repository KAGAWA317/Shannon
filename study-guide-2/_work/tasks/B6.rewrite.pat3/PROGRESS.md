# B6.rewrite.pat3 / 1 — SG2 批注草稿（patterns: debate + tree_of_thoughts）

范围（只读源码，未改任何 `.go`；只写本目录）：
`go/orchestrator/internal/workflows/patterns/{debate.go,tree_of_thoughts.go}`

- 输入：`_work/reports/legacy-blocks.jsonl`（652 行）
- 过滤：`classification=='rewrite'` 且 path 命中上述两个文件
- 命中：**29** 块 — debate 15、tree_of_thoughts 14（与派工口径一致）
- 输出：`1/draft.jsonl`，29 行，逐块 `block_id / note_id / lines / source_checked / note`
- note_id 前缀：`go6.`

## 进度

| 项 | 值 |
|---|---|
| 目标块数 | 29 |
| 已写 draft | 29 |
| 源码核对通过 | 29 |
| 行数超 230 字符 | 0（实测最长 141） |
| 续行带 `[SG2:` | 0 |
| 首行正文重复对 | 0 |

按文件：`debate.go` 15/15 完成；`tree_of_thoughts.go` 14/14 完成。

## 核对到并改口径的代码事实

- **debate 收尾：票数表并非无人读**。旧块写「在任何分支里都没被读过」，实际 `scientific.go:713` 会读 `debateResult.Votes` 并打印 `Hypothesis Support (Votes)`；但该链 `ModeratorEnabled` 先命中把投票短路，所以 `Votes` 恒为空 map，报告段永远不打印。已按「有读取点但值恒空」改写。
- **debate 空立场会 panic**：`synthesizePositions`/`moderateDebate` 有空表兜底，但 `conductVoting` 用 `positions[0]` 初始化，`VotingEnabled` 为真且全体辩手失败时越界 panic（不是返回兜底文案）。旧块只写了「全部失败仍返回成功」。
- **debate 置信度封顶永不触发**：四组关键词全中正好累加 1.0，`strength > 1.0` 的夹取在默认刻度下是死分支；例子组还含 `instance`，旧块只列了 `for example/such as`。
- **debate Mode 落 standard**：`activities/agent.go:1013` 的枚举映射只认 `simple`/`complex`，`debate` 走 default → `EXECUTION_MODE_STANDARD`。
- **debate 历史入口是角色白名单**：`python/llm-service/llm_service/api/agent.py::add_entry` 只接受 `user`/`assistant`，`debater-1: …` 这类条目被静默丢弃；`other_positions`/`debate_history` 在全仓 py/rs 无读取点（Rust 只原样透传 context）。
- **tot 剪枝阈值有两个来源**：`scientific` 用 `1−ScientificConfidenceThreshold`，配置默认 0.75→0.25，配置加载失败回退 0.85→0.15；`exploratory` 用 `1−0.85=0.15`。两种情况在各自默认深度（3 / 5）的最低可能分正好等于阈值，严格小于永不成立。
- **tot 打分 `method` 形参未被读取**：`evaluateThought` 内部完全没有引用 method，配置声明的 `voting`/`llm` 从未实现。
- **tot 解析 `TrimLeft` 砍字符集**：`strings.TrimLeft(line, "1234567890.-• ")` 会连带吃掉正文的前导数字/连字符，不只去编号。

## 未解决项

- 无阻塞项。报告里的 `start/end` 与当前源码行号有偏移（文件被后续插入批注后整体位移），本次全部按 `first` 文本定位并回读当前源码核对，批注正文不含行号，不影响产出。
- 旧块标签 `[→下一站]`/`[跳过]` 按总控要求改写为「跨边界字段与调用方向」陈述，未保留导航句式。
