# B6.rewrite.pat4 / 1 — SG2 批注草稿（workflows/patterns 剩余块）

范围（只读源码，未改任何 `.go`；只写本目录）：
`go/orchestrator/internal/workflows/patterns/` 下 `classification=='rewrite'`、未 applied、且不在 `patterns/execution/` 的块。

- 输入：`_work/reports/legacy-blocks.jsonl`（652 行）
- 过滤后命中：**34** 块
- 其中 **7** 块已被兄弟任务起草（未 apply，见下「未解决」），本任务不重复写
- 本次处理：**25** 块 — 20 块出 SG2 正文，5 块建议 delete
- 输出：`1/draft.jsonl`，25 行，字段 `block_id / note_id / lines / source_checked / note / classification_suggest`
- note_id 前缀：`go6.`（`go6.reg.* / go6.degrade.* / go6.wrap.* / go6.react.*`），已 grep `content/targets.json` 确认无冲突

## 进度

| 项 | 值 |
|---|---|
| 目标块数 | 25 |
| 已写 draft | 25 |
| 其中出正文 | 20 |
| 其中建议 delete | 5 |
| 源码核对通过 | 25 |
| 行数超 230 字符 | 0（实测最长 142） |
| 续行带 `[SG2:` | 0 |
| 正文含「下一站 / 第几步 / 行号 / HTML 路径」 | 0 |

按文件：

| 文件 | 块数 | 正文 | 建议 delete |
|---|---|---|---|
| `registry.go` | 11 | 10 | 1 |
| `degrade.go` | 7 | 6 | 1 |
| `wrappers.go` | 6 | 4 | 2 |
| `react.go` | 1 | 1 | 0 |

## 核对到并改口径的代码事实

- **注册表只有一个消费者**：`patterns.GetRegistry()` 全仓只被 `template_workflow.go:362` 调用；`SelectForTask` 无任何调用点（`rg` 只命中定义），所以「不传 pattern 就自动选 reflection」在线上不存在。默认分支取的是 `List()[0]`，而 `List` 遍历 map —— 注册顺序只决定键集合，不决定顺序。
- **`ensemble` 是空契约**：`PatternEnsemble` 常量存在，但 `registerDefaultPatterns` 只注册 5 个包装器，`ensemble` 从未注册。模板写 `strategy: ensemble` 会在 `Get` 处硬失败（`pattern %s not registered`），不是回落默认。
- **`Register` 静默覆盖**：同名再注册直接赋值、返回值被调用方丢弃，后注册者赢；只有 nil pattern 会报错。
- **降级表只覆盖四个 pattern**：ToT 8000 / CoT 4000 / debate 6000 / reflection 3000；`react` 与 `ensemble` 无阈值，`degradeChain` 里 `react` 无下一档 —— 它是链的终点。debate 预算 2000 会连降两级到 react。
- **阈值 0 = 关掉降级**：`DegradeByBudget` 的退出条件含 `threshold <= 0`；`loadPatternThresholds` 允许把已有键覆盖成 0（`iv >= 0`），所以 0 不是「最严格」而是「不降级」。新键（如 react）被 `continue` 忽略。
- **`degraded` 不等于「装得下」**：bool 只表示换过档；自定义表里若终点阈值仍高于预算，照样返回 true。`budget <= 0` 直接原样返回 false（「没设预算」不是「预算为零」）。
- **`DegradationThresholds()` 的副本有明确用途**：它就是 `loadPatternThresholds` 的写入对象（全仓唯一调用点 `template_workflow.go:771`）；不返回副本，一次请求的覆盖会留到下一次。
- **四个包装器同一个配置缺陷**：`wrappers.go` 的 CoT / debate / ToT / reflection 都对具体结构体做类型断言，而模板路径给的是 `map[string]any`（`maps.Copy(node.Metadata)`），断言必然失败、默认值静默生效，四种 pattern 的模板参数都传不进来。
- **CoT 默认值的实际含义**：`MaxSteps` 只当切片容量（`make` 第三个参数），不截断步数；真正限流是解析器兜底分支写死的 5 段。`RequireExplanation=false` 让「置信度 < 0.7 再问一次」的澄清分支永不执行。
- **debate 包装器有损**：只取 `FinalPosition` + 写死 `0.6`，`ConsensusReached/Votes/Rounds/WinningArgument` 全部丢弃，`Metadata` 为 nil。
- **reflection 包装器是自答再改**：单份 `AgentExecutionResult`（`AgentID=reflection-initial`）喂给 `ReflectOnResult`，不是多 agent 汇总；`TokensUsed = initial + extraTokens`。
- **react 推理请求跨边界无长度检查**：`reasonContext`（结构化）与 `reasonQuery`（字符串）进同一个 `AgentExecutionInput`，该分支是 `BudgetAgentMax<=0` 的无预算路径；兜底在 Python 侧 `MAX_PROMPT_CHARS=1_000_000`（软上限，绑定后 query 被静默截到约 1K 字符）。

## 建议 delete 的 5 块（未硬写）

| block_id | 文件 | 理由 |
|---|---|---|
| `lb-57c5e12d21` | registry.go 9-13 | 纯导航（角色/必看/可跳过/上下游），与 2-6 块重复；实质事实由 264-268、272-274 承担 |
| `lb-d379bd43cb` | degrade.go 9-13 | 纯导航，与 2-6 块重复；辩论 6000 / reflection→react 由 31-34、registry 272-274 承担 |
| `lb-6f859fb8d8` | degrade.go 75-78 | 与 69-72 重复（同一函数两段批注），循环与出口已并入 `go6.degrade.loop-not-one-step` |
| `lb-16b13f0290` | wrappers.go 292-296 | 同一事实已由紧邻 SG2 注 `wf2.wrap-reflection-budget`（298-299 行）覆盖 |
| `lb-7279183be7` | wrappers.go 307-311 | 同一事实已由紧邻 SG2 注 `wf2.wrap-reflection-swallow`（317-318 行）覆盖 |

## 未解决

- **7 块已被兄弟任务起草但尚未 apply，本任务未重复写**：debate 4（`lb-bfef633d00`/`lb-1a41c0746c`/`lb-ad3c4f2f89`/`lb-7a56c06fc6`，见 `B6.rewrite.pat3`）、react 3（`lb-7c6f4ab28d`/`lb-93dbe12694`/`lb-042c29886a`，见 `B6.rewrite.react`）、reflection 1（`lb-699a702148`，见 `B6.rewrite.pat2`）、tot 1（`lb-c608857f2f`，见 `B6.rewrite.pat3`）。这 7 块需要 apply 侧收口，否则报告里会一直显示「rewrite 未处理」。
- 报告里的 `start/end` 与当前源码行号有偏移（react.go 的 244-248 块实际内容现在在 211-216），本次按 `first` 文本定位并回读当前源码核对，批注正文不含行号。
- `wrappers.go` 已有两条 `wf2.*` SG2 注（298、317），与本次 4 条 `go6.wrap.*` 并存；apply 时注意别把 `wf2` 的两条覆盖掉。
