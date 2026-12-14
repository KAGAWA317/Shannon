# B6.rewrite.wfr / 1 — SG2 批注草稿（workflows/patterns + workflows/strategies 剩余块）

范围：只读源码，未改任何 `.go`、未改 `content/`、未做 git 写、未启服务；只写本目录。

- 输入：`study-guide-2/_work/reports/legacy-blocks.jsonl`（652 行）
- 过滤：`classification=='rewrite'` 且无 `applied` 且 path 以
  `go/orchestrator/internal/workflows/patterns/` 或 `.../strategies/` 开头 → **35** 块
- 输出：`1/draft.jsonl`，35 行，字段 `block_id / note_id / lines / source_checked / note / classification_suggest`
- 出正文 34 块；建议 delete 1 块（`lb-294a3ee81a`，scientific.go:38-42 纯导航）

## 进度

| 项 | 值 |
|---|---|
| 目标块数 | 35 |
| 已写 draft | 35 |
| 其中出正文 | 34 |
| 其中建议 delete | 1 |
| 源码核对通过 | 35 |
| 最长行 | 167 字符（限 230） |
| 续行带 `[SG2:` | 0 |
| 正文含「下一站 / 第几步 / 行号 / HTML 路径」 | 0 |
| 去掉 ID 后首行正文重复（dup-pairs） | 0 |
| note_id 冲突 | 0（`go6.sci.*` / `go6.types.*` 为本批新前缀） |

按文件：

| 文件 | 块数 | 正文 | delete |
|---|---|---|---|
| `patterns/debate.go` | 4 | 4 | 0 |
| `patterns/execution/hybrid.go` | 3 | 3 | 0 |
| `patterns/execution/parallel.go` | 2 | 2 | 0 |
| `patterns/execution/sequential.go` | 1 | 1 | 0 |
| `patterns/react.go` | 3 | 3 | 0 |
| `patterns/reflection.go` | 1 | 1 | 0 |
| `patterns/registry.go` | 2 | 2 | 0 |
| `patterns/tree_of_thoughts.go` | 1 | 1 | 0 |
| `patterns/wrappers.go` | 1 | 1 | 0 |
| `strategies/react.go` | 1 | 1 | 0 |
| `strategies/scientific.go` | 12 | 11 | 1 |
| `strategies/types.go` | 4 | 4 | 0 |

## 与兄弟批次的重叠（合并前必读）

35 块里有 **19 块**已被兄弟批次起草（`B6.rewrite.exec` / `pat2` / `pat3` / `pat4` / `react` / `strat`），
它们至今无 `applied`，所以仍落在本批过滤结果里。本批对这 19 块**沿用相同 `note_id` 与相同正文**，
合并时按 `note_id` 去重即可，不会产生两条措辞不同的同义批注：

- `debate.go` 4 块 ← `go6.debate.*`（pat3）
- `execution/{hybrid,parallel,sequential}.go` 6 块 ← `go6.exec.*`（exec）
- `patterns/react.go` 3 块 ← `go6.react.*`（react）
- `reflection.go` 1 块 ← `go6.reflect.disabled-half-score`（pat2）
- `registry.go` 2 块、`wrappers.go` 1 块、`tree_of_thoughts.go` 1 块 ← `go6.reg.*` / `go6.wrap.*` / `go6.tot.*`（pat4、pat3）
- `strategies/react.go` 1 块 ← `go6.strat.react.config-fallback-zero`（strat）

本批**新写**的是 16 块：`scientific.go` 12 块 + `types.go` 4 块。

## 逐块核对过的数值（摘要）

- `scientific.go`：`max_hypotheses 5 / max_iterations 8 / confidence_threshold 0.75`（`config/shannon.yaml:444-447`）；
  零值兜底 3 / 4 / 0.75（`activities/config.go:230-237`），而 `strategy_helpers.go:142-144` 写的是 3 / 4 / **0.85**
  —— 两份兜底不一致，剪枝阈值因此是 0.25 或 0.15。
- `patterns.ChainOfThought(` 全仓唯一调用点 `scientific.go:198`；`RequireExplanation:true`、`ShowIntermediateSteps:true`
  各只此一处（`rg` 确认）。CoT 内部 `RequireExplanation && Confidence<0.7` 追加一次澄清调用（`chain_of_thought.go:215`），
  预算 `BudgetAgentMax/2`、AgentID `cot-clarifier`；`ShowIntermediateSteps` 把 FinalAnswer 改写成
  `Reasoning:\n<steps>\n\nFinal Answer: <answer>`（`:305-312`）。
- `MaxSteps` 零值兜底是 **5** 不是 3（`chain_of_thought.go:73-75`），且它只当 `make` 的容量参数用（`:87-88`）。
- 模板渲染是 `strings.ReplaceAll(template, "{query}", query)`（`:342`），所以 `scientific.go:114-119` 里的 `%s`、`%d` 原样进 prompt。
- `extractHypothesesFromSteps`（`:632-680`）：含 `hypothesis` 行 → ASCII 冒号 `SplitN`；`<3` 条才扫步骤并去重；仍为空取前 3 步。
- 辩论：`NumDebaters==0 → 3`、`>5 → 5`（`debate.go:76-80`）；`Perspectives` 为空才用默认三视角（`:94-95`）；
  收尾 `ModeratorEnabled` 优先于 `VotingEnabled`（`:458-469`），`moderateDebate` 直接 `return synthesizePositions`；
  胜负取 `Confidence` 最大（`:471-479`，起点 0.0，全 0 则 `WinningArgument` 为空串）。
- 树：`MaxDepth 3 / BranchingFactor 2 / ExplorationBudget 10 / BacktrackEnabled false / PruningThreshold 1-cfg`（`scientific.go:334-342`）；
  `TreeOfThoughts` 只有 `return result, nil` 一个出口（`tree_of_thoughts.go:293`），所以 `scientific.go:430` 的 err 分支不可达。
- 会话写回：`updateSession(ctx, sessionID, result string, tokens, agents int)`（`strategies/dag.go:1465`），
  第五个参数落 `SessionUpdateInput.AgentsUsed`，`scientific.go:527` 传的是 `len(hypotheses)*3`（估算，不是 token）。
- `types.go`：`workflows/types.go:54-58` 与 `strategies/types.go:65-69` 字段**完全相同**（Role/Content/Timestamp），
  `orchestrator_router.go:1299-1302` 只赋这三个字段 —— 旧块「上游有 metadata、这里丢附件与成本」不成立，已改写为
  「以后单边加字段才会静默丢值」。

## 旧块事实的三处纠正（都写进 note 字段）

1. `scientific.go:103-107` 旧块称「代码兜底 3」——实际 CoT 的 `MaxSteps` 兜底是 5，且该参数不截断步数。
2. `scientific.go:523-526` 旧块把 `len(hypotheses)*3` 说成 token 估算——它是 `AgentsUsed`；token 走 `totalTokens` 真实累计。
3. `types.go:61-63` 旧块称转换丢了 metadata/token/成本——两份 `Message` 都只有三个字段，无可丢。

## 遗留

- 合并本批时若同时合并兄弟批次，**必须按 `note_id` 去重**，否则回执里那 19 块会各插两次。
- `scientific.go:686-688` 的锚点只能是 `buildScientificReport` 体内首语句（`var report strings.Builder`），
  `func` 声明本身不是合法插入点。
- `scientific.go:2-6`、`:31-35` 两个块锚点都落在 `ScientificWorkflow` 体首语句，`:38-42` 已建议 delete，避免同点三条堆叠。
