# B6.rewrite.react — SG2 draft for go/orchestrator/internal/workflows/patterns/react.go

Scope: `classification == "rewrite"` AND `path.endswith("patterns/react.go")` in
`_work/reports/legacy-blocks.jsonl`.

- Blocks in scope: **25** (the brief said 37). The manifest holds 29 legacy `/* [CH..] */`
  blocks for this path: 25 `rewrite` + 3 `delete` (70, 715, 906) + 1 `hold` (244).
  `grep -c '\[CH'` on the file returns 29 — same count, so 37 is not a marker count.
  37 = 25 (patterns/react.go) + 12 (`strategies/react.go` rewrite blocks): the brief
  conflated the two files named `react.go`. `strategies/react.go` is out of scope here.
- Output: `1/draft.jsonl`, one JSON per line, fields `block_id/note_id/lines/source_checked/note`.
- note_id prefix: `go6.react.`
- Every block was re-read against current source before writing; the manifest line ranges
  still match the file (1164 lines), but every number quoted in a note was re-checked with
  `grep -n` / direct reads, not copied from the manifest.

## Progress

| done | cumulative | note |
|---|---|---|
| 10 | 10 | 导读 3 块 + 循环边界/窗口/预算 6 块 + ACT 错误 1 块 |
| 20 | 20 | 观测字符串化、无大小上限、100 条截断、提前收工、收尾、返回值 |
| 25 | 25 | 完成判定与三条刹车判据（isTaskComplete / shouldStopReactLoop / areSimilar / countCitations） |

## Verified fact corrections (facts were wrong or incomplete)

1. `lb-e1989755cb` (64-67): facts 说 REASON 与 ACT「各有独立的超时与重试」。代码 90-96 行只建一份
   `ActivityOptions`（StartToCloseTimeout 5 分钟、MaximumAttempts 3）并挂到 ctx 上，REASON、ACT、
   收尾三次调用共用；没有按阶段分别配置。
2. `lb-124ebec45c` (187-191): facts 写「默认 3、配置里是 5」。本文件三处调用点全部传
   `config.ObservationWindow`，`getRecentObservations` 只认参数，文件内不存在 3/5 字面量；
   已改为「窗口值由调用方传」，不写死默认值。
3. `lb-8fd026d737` (661-665): facts 说占位串「计数越滚越偏 / 不断变大」。按 667-672 行推演：
   每次只溢出一条，`oldCount = len-Max+1` 恒等于 2（Max=100 时），标签既不累加也不增长，
   是长期少报；且占位串占一条，真观测实际只保留 99 条。
4. `lb-d924125f59` (881-884): facts 说「只返回汇总数字，丢掉每轮工具名、参数、失败原因」。
   `ReactLoopResult` 带三个完整切片 + 每轮 `AgentExecutionResult`，其 `ToolExecutions` 有
   Tool/InputParams/Success/Error/DurationMs（types.go:111-146）。真正缺的是内层 Python 的
   子轮次与重试次数；另外 `Iterations` 在 canComplete 收工那一轮不 +1，比实际问过模型少一。
5. `lb-8989caf3c6` (1060-1064): facts 把 `hasHighConfidenceSolution` 说成「模型自述加代码复核」。
   代码完全与 REASON 自述无关：只扫最近 3 条观测里的 6 个英文成功词。
6. `lb-0274c94107` (916-919): facts 只写「只认 screenshot 键」。补上实际漏截断路径：
   第一次命中的那处不足 500 字符就 `break` 出内层循环，后面的截图再大也不再处理。

## Not in this task

No source edits, no `annotate.py` plan/apply, no targets. Deleting the 25 blocks and inserting
these notes is the next step and must run insert-before-delete per file.
