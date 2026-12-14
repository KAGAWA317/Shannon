# SUMMARY — G.act.density / attempt 1

范围：`go/orchestrator/internal/activities/` 的 8 个候选文件。产物只有草稿，未改源码、未改页面。
口径按纠偏后的要求：一个真实决策一条，不凑数；每文件 ≤3 条；`reason` 注明页面与步骤，没有步骤的进下面第 3 节。

## 1. 结果

- 11 条 notes（`notes.fragment.json`），11 个 targets（`targets.fragment.json`），涉及 7 个文件。
- `guide.py verify-targets`：`ok: true`，11/11 命中，每条 `candidates: 1`，kind 与 AST 一致（assign 5 / condition 4 / return 1 / call 1 分布见下）。
- `annotate.py plan`（`--repo D:/F/ZedProjects/Shannon`）：`ok: true`、`problems: []`、`reversible: true`，11 个 INSERT，缩进由锚点推导（1–5 个 tab）。

| # | note_id | 文件 · 函数 | kind | 讲的是哪个决策 |
|---|---|---|---|---|
| 1 | act2.agent.taskid-per-attempt | agent.go · executeAgentCore | assign | 请求的 task_id 每次重拼纳秒，重试之间下游没有稳定标识 |
| 2 | act2.agent.forced-fail-not-error | agent.go · ExecuteAgentWithForcedTools | return | 非 2xx 折成 Success:false + nil error，因此不重试 |
| 3 | act2.budget.tool-cost-key | budget.go · ExecuteAgentWithBudget | assign | 工具成本用 task+agent+tool+下标，与 token 那条键的重复语义相反 |
| 4 | act2.budget.record-usage-swallowed | budget.go · ExecuteAgentWithBudget | call | 记账失败只打日志、不返回 error（对比 RecordTokenUsage） |
| 5 | act2.persist.queue-full-not-error | persistence.go · PersistAgentExecution | call | 队列满不会走到这条 Error：1000 满即同步写、两条路都 return nil |
| 6 | act2.memory.summary-needs-semantic | semantic_memory.go · FetchHierarchicalMemory | condition | 摘要分支的门是 SemanticTopK，不是 SummaryTopK |
| 7 | act2.session.event-needs-workflow-id | session_memory.go · FetchSessionMemory | condition | 拿不到 workflow ID 时这条 PROGRESS 事件根本不发 |
| 8 | act2.coverage.short-synthesis-bytes | coverage_evaluator.go · EvaluateCoverage | condition | 500 是字节不是字符；且只降 confidence 不改 ShouldContinue |
| 9 | act2.coverage.parse-fallback-0.6 | coverage_evaluator.go · EvaluateCoverage | assign | 解析失败写死 0.6 + 空 CriticalGaps，导致护栏一条都不触发 |
| 10 | act2.decompose.retry-replans | decompose.go · DecomposeTask | return | 返回 error 即可重试；请求无请求 ID，重试重新规划并重复计费 |
| 11 | act2.stream.empty-workflow-id | stream_events.go · EmitTaskUpdate | call | 空 workflow_id 不加校验，事件落进 `shannon:workflow:events:` |

## 2. 与页面的对应

| note | 页面 · 步骤 | 覆盖情况 |
|---|---|---|
| 4 | `content/pages/06-activities.json` s3 及其 after | 已覆盖论点（两条记账路径失败语义相反），本条补上具体行 |
| 5 | `content/pages/09-cross-cutting.json` s3 | 已覆盖（队列满改同步写），本条落到 activity 侧 |
| 3 | `content/pages/09-cross-cutting.json` s4 | 部分：s4 只写 token 那条键 |
| 6 | `content/pages/09-cross-cutting.json` s2 | 部分：s2 没写第三路入口条件 |
| 7 | `content/pages/06-activities.json` s4 | 部分：s4 只讲返回值，不讲「谁不发」 |
| 11 | `content/pages/06-activities.json` s4 | 部分：同上，空 ID 去向未写 |
| 2 | `content/pages/02-tools.json` s5 | 部分：s5 只讲入口，不讲失败语义 |
| 8, 9 | `content/pages/02-research.json` s4 | 部分：s4 只有一句话，五条护栏未展开 |
| 10 | `content/pages/02-research.json` s3 | 部分：s3 讲「失败即结束」，没讲结束前的重试成本 |
| 1 | — | 未覆盖 |

## 3. 建议新增 / 扩写步骤（不声称已覆盖）

1. **09-cross-cutting 新增一步**：「重试之间，下游只认 session，不认 task」——
   证据 `agent.go` 的 `TaskId: fmt.Sprintf("%s-%d", input.AgentID, time.Now().UnixNano())`；
   与 s4 的预算幂等键对照着讲，才能说清「一次重试里哪些会被去重、哪些不会」。
2. **06-activities s4 补一段**：事件「不发」的两种情形——空 workflow_id 进共享键（本条 11）、
   拿不到 workflow ID 时跳过 PROGRESS（本条 7）。s4 现在只写了「发了也不保证成功」。
3. **09-cross-cutting s4 补一句**：工具成本键 `task-agent-tool-下标` 不含 attempt，
   与 token 键的跨尝试重复正好相反（本条 3）。
4. **09-cross-cutting s2 补一句**：摘要那一路的入口条件是 `SemanticTopK > 0`，
   `SummaryTopK` 只管条数（本条 6）。
5. **02-research s4 扩写**：五条护栏的阈值（0.5 / 0.3 / 500 字节 / 0.7 / 轮数上限）与
   「解析失败写死 0.6」（本条 8、9）。现在这一步只有一句「不够且未到上限就再补一轮」。
6. **02-tools s5 或 02-research s3 补一句**：forced-tools 的失败是 `Success:false` + nil error（本条 2）；
   分解失败前会先按 ActivityOptions 重试，每次重试重新计费（本条 10）。

## 4. 没写的候选（以及为什么）

- `simple_task.go`：不新增。可写的「返回值只有 9 个字段、没有 Metadata」与已有
  `simple.success-construct` 和 02-simple-task s14 的叙事重叠，过不了删句检查。
- `budget.go` 的 `if !budgetCheck.CanProceed { return ...nil }`：09-cross-cutting s4 的 after 已写同一结论。
- `persistence.go` 的 `uuid.New().String()`：06-activities 表格「存储」行已写「工具记录每次新 UUID」。
- `semantic_memory.go` 的 `maxTotal := 10`、去重键三级退化：09-cross-cutting s2 已写。
- `session_memory.go` 的 `vdb == nil || SessionID == ""` 早退：与 s2「miss 与 error 共用一个计数器」重叠，
  只有「早退连 miss 都不记」这一点是新的，价值不足以单开一条。
- `decompose.go` 的 `body, _ := json.Marshal`（丢错但触发路径不可达）、`mode` 写死 `"standard"`
  （Python 侧 `decompose_task` 的 mode 用法没读完，不写无法证实的后果）。
- `stream_events.go` 的「类型名拼错一路畅通」：旧 CH06 块已写，避免重复。

## 5. 复验方法

```
cd D:/F/ZedProjects/Shannon/study-guide-2/tools
python guide.py verify-targets --targets ../_work/tasks/G.act.density/1/targets.fragment.json
python annotate.py --repo D:/F/ZedProjects/Shannon plan \
  --plan ../_work/tasks/G.act.density/1/plan.json \
  --out ../_work/tasks/G.act.density/1/plan-resolved.json
```

## 6. 未解决项

- 期间 `agent.go`、`semantic_memory.go`、`stream_events.go` 的行数在变（有并发写入），
  本文件里的行号只是写作时的快照；锚点全部是整行文本，target 也已按当前文件重跑通过。
  应用前需再跑一次 `verify-targets` 与 `annotate.py plan`。
- 所有后果判断都来自源码阅读，未运行服务；「队列满走同步写」的依据是 `db/client.go` 的
  `QueueWrite` select/default 分支与 `make(chan WriteRequest, 1000)`，未做压测验证。
- `02-tools s5`、`02-research s3/s4` 的「部分覆盖」判断基于页面现有文字，页面后续若扩写，
  第 3 节的建议可相应删掉。
