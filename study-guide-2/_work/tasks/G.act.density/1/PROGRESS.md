# PROGRESS — G.act.density / attempt 1

任务：给 `go/orchestrator/internal/activities/` 的 8 个文件补写 SG2 源码批注草稿。
只写 `study-guide-2/_work/tasks/G.act.density/1/`，不改源码、不改页面。

## 口径（收到纠偏后）

- 不按数量补。每条 = 一个真实决策或状态变化，写清条件、后果、忽略它会误判什么。
- 每文件最多 3 条，宁少勿滥；过不了删句检查的不写。
- `reason` 注明对应 `study-guide-2/content/pages/` 的哪一页哪一步；没有页面步骤覆盖的，
  记入 SUMMARY 的「建议新增步骤」，不声称已覆盖。
- 锚点先校验：`before` 为文件内唯一整行（strip 后相等），且不贴近已有 `[SG2:` 行。
- target 全部用 `guide.py verify-targets` 实跑，要求 ok 且 candidates=1。

## 逐文件

### agent.go（已有 2 条：agent.default-python-tool / agent.streaming-gate，均在 1124、1591 附近）
- [x] 读 executeAgentCore 的请求组装段与 ExecuteAgentWithForcedTools 的失败出口
- [x] 2 条：act2.agent.taskid-per-attempt、act2.agent.forced-fail-not-error
- [x] 避开已有两条的位置（1483 起、2485），target 实跑 ok

### simple_task.go（已有 5 条：merge-context / userid-inject / choose-forced-tools / error-return / success-construct）
- [x] 通读 138 行
- [x] 结论：不新增。剩余可写点（返回值裁成 9 个字段、没有 Metadata）与已有 success-construct、
      以及 02-simple-task s14 的叙事重叠，按删句检查不过。

### decompose.go
- [x] 1 条：act2.decompose.retry-replans（client.Do 的错误出口）
- [x] 未采纳：`body, _ := json.Marshal` 丢错（触发路径不可达）、`mode` 写死 standard（Python 侧未读完，
      不写无法证实的后果）

### budget.go（已有 2 条：budget.cap-not-bill / cross.budget-key）
- [x] 2 条：act2.budget.tool-cost-key、act2.budget.record-usage-swallowed
- [x] 略过：`!budgetCheck.CanProceed` 返回 nil error（09-cross-cutting s4 的 after 已写）

### stream_events.go（已有 1 条：stream.emit-unconditional）
- [x] 1 条：act2.stream.empty-workflow-id（空 workflow_id 不进共享键的判断）

### persistence.go（已有 1 条：persist.queue-noncritical）
- [x] 1 条：act2.persist.queue-full-not-error（队列满走同步写、两条路都 return nil）
- [x] 略过：工具记录每次新 UUID（06-activities 表格「存储」行已写）

### semantic_memory.go（已有 1 条：cross.memory-merge）
- [x] 1 条：act2.memory.summary-needs-semantic（摘要分支的入口条件是 SemanticTopK）
- [x] 略过：10 条硬上限、去重键三级退化（09-cross-cutting s2 已写）

### session_memory.go
- [x] 1 条：act2.session.event-needs-workflow-id（事件何时不发）
- [x] 略过：vdb 为空/无 session 的早退不记 metric（与 s2「miss 与 error 共用一个计数器」重叠）

### coverage_evaluator.go
- [x] 2 条：act2.coverage.short-synthesis-bytes、act2.coverage.parse-fallback-0.6
- [x] 略过：五条护栏整体（CH27 旧块与 02-research s4 已述，只挑数值与副作用没被写到的两条）

## 计数

- notes 11；targets 11；涉及文件 7 个（simple_task.go 不新增）。
- verify-targets：11/11 ok，candidates 全为 1。
