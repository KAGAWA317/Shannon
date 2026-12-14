# B6 旧 Gemini 教学块分类 — go/orchestrator/internal/workflows

- 范围：`go/orchestrator/internal/workflows/**/*.go` 下的全部旧 `[CHnn][…]` 教学注释块（只读，未改任何源码）
- 输入清单：`study-guide-2/_work/reports/legacy-blocks.jsonl`（筛出 253 块）
- 总数：253
- 已处理：253
- 计数：delete=22 reuse=0 rewrite=229 hold=2 not_legacy=0
- 未处理：0

## 已覆盖文件（27 个，全部完成）

| 文件 | 块 | delete | rewrite | hold |
|---|---|---|---|---|
| agent_selection.go | 4 | 0 | 4 | 0 |
| agent_workflow.go | 7 | 2 | 5 | 0 |
| control/signals.go | 4 | 1 | 3 | 0 |
| middleware_approval.go | 9 | 1 | 8 | 0 |
| middleware_budget.go | 9 | 2 | 7 | 0 |
| persistence_helpers.go | 4 | 1 | 3 | 0 |
| swarm_closing.go | 2 | 0 | 2 | 0 |
| scheduled/daemon_dispatch.go | 4 | 1 | 3 | 0 |
| scheduled/scheduled_task_workflow.go | 7 | 0 | 7 | 0 |
| strategies/types.go | 4 | 0 | 4 | 0 |
| strategies/browser_use.go | 7 | 0 | 7 | 0 |
| strategies/exploratory.go | 9 | 1 | 7 | 1 |
| strategies/react.go | 15 | 3 | 12 | 0 |
| strategies/scientific.go | 12 | 0 | 12 | 0 |
| supervisor_workflow.go | 6 | 2 | 4 | 0 |
| patterns/react.go | 29 | 3 | 25 | 1 |
| patterns/browser.go | 15 | 2 | 13 | 0 |
| patterns/debate.go | 15 | 0 | 15 | 0 |
| patterns/tree_of_thoughts.go | 14 | 0 | 14 | 0 |
| patterns/chain_of_thought.go | 9 | 0 | 9 | 0 |
| patterns/reflection.go | 10 | 0 | 10 | 0 |
| patterns/registry.go | 11 | 0 | 11 | 0 |
| patterns/degrade.go | 7 | 0 | 7 | 0 |
| patterns/wrappers.go | 6 | 0 | 6 | 0 |
| patterns/execution/parallel.go | 13 | 1 | 12 | 0 |
| patterns/execution/sequential.go | 10 | 1 | 9 | 0 |
| patterns/execution/hybrid.go | 11 | 1 | 10 | 0 |

## holds（2）— 区间含非旧教学内容，需重切

- `strategies/exploratory.go:348-353`（lb-ddd018b01c）：末行 353 是真实代码 `finalConfidence = 0.8`；安全子区间 348-352。事实（0.8 低于 0.9 反思门槛）已记在 facts。
- `patterns/react.go:244-250`（lb-82224e2b3c）：末两行 249-250 是代码自带的常规双语注释；安全子区间 244-248。三路入参事实已记在 facts。

## 未做 reuse 的原因

253 个块的 `has_sg2` 全为 false，块内没有任何 `[SG2:...]` 批注；本目录里已存在的 SG2 注记（如 dag.go、orchestrator_router.go 的几条）都不落在这些块的区间内，因此没有可填的 landing。

## 判定口径

- delete：整块只是读法/导航（角色/必看/可跳过/上下游/直接跳过），且其唯一可核事实已被同文件紧邻的 ★核心/!坑点 块完整承载；reason 里点名承载块，避免同一事实写两份 SG2。
- rewrite：块内有机制、条件、数值、字段变形、静默后果或失败分支之一，facts 逐条抽出，evidence 给真实代码行。
- hold：清单区间含代码行或常规双语注释，整块删除会误删；reason 给出安全子区间。
- 交叉核对：凡块内断言与现行代码不符，一律在 facts 里按代码改写，并在 reason 点名，例如 middleware_budget.go 的「三个系数都能配置」（实际只有 mediumThreshold 可配）、scientific 相关的「多一档」、providers 的「流式不落缓存」（实际 manager 会查缓存）。

## 说明

- 边界已用当前源码逐块复核：`/* */` 块的实际区间为 start-1..end（或 start-1..end+1），逐块记录在 blocks.jsonl 的 start/end 字段（沿用清单原值），evidence 里给出真实行号。
- 已抽查 git blame：`agent_selection.go` L2-6 为 ad5ec4c（KAGAWA317 2026-12-01）单次提交引入，与同批 CH 注释一致。
- 前一位处理者在 `agent_workflow.go` 留下的 7 条 rewrite（lb-85382c3f11、lb-f0b9de978c、lb-97234d97e6、lb-5e5c93b771、lb-cd5a5187fe、lb-72ad5326c0、lb-8eabea106f）按「不要重做」要求保留原判，但其清单区间同样含代码行（50-54 / 64-68 / 86-90 / 137-139 / 150-154 / 269-273 / 309-311），删除前需与本次两处 hold 一样重切。
