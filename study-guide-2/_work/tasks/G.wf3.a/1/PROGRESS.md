# G.wf3.a — SG2 批注草稿（dag.go ×2 + research.go ×2）

状态：进行中（PROGRESS 先落盘，再写占位 fragment，再扩到 4 条）

## 范围
- 只写 `study-guide-2/_work/tasks/G.wf3.a/1/`，不改源码、不改页面、不做 Git 写。
- 4 条 note + 4 条 target，note_id 不得重复。

## 锚点（主代理已验唯一，去空白匹配）
| # | 文件 | 行 | anchor | scope | kind | note_id |
|---|---|---|---|---|---|---|
| 1 | go/orchestrator/internal/workflows/strategies/dag.go | 375 | `} else if execStrategy == "sequential" {` | DAGWorkflow | condition | wf2.dag-strategy-failopen |
| 2 | go/orchestrator/internal/workflows/strategies/dag.go | 1099 | `Result:     finalResult,` | DAGWorkflow | assign | wf2.dag-success-despite-failure |
| 3 | go/orchestrator/internal/workflows/strategies/research.go | 5600 | `if intermediateSynthResult.ConfidenceScore >= 0.85 && !intermediateSynthResult.NeedsMoreResearch {` | ResearchWorkflow | condition | wf2.research-early-exit |
| 4 | go/orchestrator/internal/workflows/strategies/research.go | 5715 | `MaxSubqueries:    3, // Limit to 3 per iteration 注：每轮最多 3 个` | ResearchWorkflow | assign | wf2.research-subquery-budget |

## 事实核对（已读源码确认）
1. 策略判定：`hasDependencies` 先判 hybrid；`execStrategy == ""` 已被改写成 `"parallel"`；此处只认字面量 `"sequential"`，其余全落 `else` 的 parallel，无白名单/无告警。
2. 返回结构体 `Success: true` 为常量；并行执行器失败子任务留零值结果、hybrid 滤掉缺失任务，都不上抛 error。
3. `if iteration > 1 && len(agentResults) > 0` 才做中间综合；自评 ≥0.85 且 NeedsMoreResearch=false 即 break，位置在 `EvaluateCoverage`（5620+）与补查子查询（5706+）之前。
4. `MaxSubqueries: 3` 每轮钉死；`maxIterations` 默认 3、夹在 1..5（5453-5465）；每条子查询再乘各自 ReAct 轮数。

## 产物
- `PROGRESS.md`（本文件）
- `notes.fragment.json`（4 条 insert_note）
- `targets.fragment.json`（4 条 target）
- `plan.dryrun.json` / `plan-resolved.dryrun.json`（merge.py notes + annotate.py plan 预演产物，未落源码）

## 进度
- [x] 建目录 + PROGRESS
- [x] notes.fragment.json 占位（1 条）
- [x] notes.fragment.json 扩到 4 条
- [x] targets.fragment.json 4 条
- [x] 自检：JSON 可解析 / 4-4 / note_id 唯一 / snippet 与 before 同缩进
- [x] 预演：merge.py notes ok(4 ops) → annotate.py plan ok(4 INSERT, 375/1101/5600/5715+)

## 收尾
- 源码零改动（grep `SG2:wf2.` = 0）；未做 Git 写。

