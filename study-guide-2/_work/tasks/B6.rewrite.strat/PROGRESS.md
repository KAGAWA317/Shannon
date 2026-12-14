# B6.rewrite.strat — workflows/strategies 旧 Gemini 块改写

范围：`go/orchestrator/internal/workflows/strategies/`，`legacy-blocks.jsonl` 中 `classification=='rewrite'` 且未 applied 的 43 块。

| 文件 | 块数 | 已草稿 | 备注 |
|---|---|---|---|
| browser_use.go | 7 | 7 | 2 条判 delete（纯导航） |
| exploratory.go | 8 | 3 | 处理中 |
| react.go | 12 | 0 | |
| scientific.go | 12 | 0 | |
| types.go | 4 | 0 | |
| 合计 | 43 | 10 | |

纪律：逐块读原文 + grep 核数值后立刻 append 一行；未预读整文件（research.go/dag.go 不在本批范围，已另有 SG2）。

产出：`1/draft.jsonl`（字段 block_id / note_id / lines / source_checked / note / classification_suggest）。
