# I.sample.review — 复验（recheck）

范围：只复验 I-003 / I-004 / I-005 三处页面修正是否与源码一致，外加构建状态（`guide.py check-html`）与生成页文案落地。不重做全篇，不改源码、不改页面、不做 Git 写、不启服务。

方法：读页面 JSON 的 s3/s7/s9 后，回到源码逐条对照；`workflowOptions` 用整段读取确认无 `WorkflowIDReusePolicy`；全仓 grep 确认无任何 Go 代码设置该策略；枚举注释直接读模块缓存里的 `go.temporal.io/api@v1.43.0/enums/v1/workflow.pb.go`；最后 grep 生成后的 HTML。

## 逐条结论

1. **I-003 — PASS。** 页面 `content/pages/02-simple-task.json` 的 s3.after（生成页 `02-traces/simple-task.html:158`）现写「只要第一次仍在运行或已经成功，Temporal 就拒绝第二次启动。例外是第一次已异常结束（失败、终止、取消或超时），那时允许用同一个 ID 重跑。」证据：`go/orchestrator/internal/server/service.go:1129-1133` 的 `workflowOptions` 只有 `ID/TaskQueue/Memo` 三个字段，1150 只条件性补 `CronSchedule`，全仓 `grep -rn "WorkflowIDReusePolicy\|WorkflowIdConflictPolicy" --include=*.go go/` 零命中，故服务端走默认 `ALLOW_DUPLICATE_FAILED_ONLY`；`C:/Users/Administrator/go/pkg/mod/go.temporal.io/api@v1.43.0/enums/v1/workflow.pb.go:57-59` 的枚举注释写明仅当上一次终态属于 `[terminated, cancelled, timed out, failed]` 时允许复用同一 ID，与页面括号里四项一一对应。「仍在运行→拒绝」另由默认 `WorkflowIdConflictPolicy`（UNSPECIFIED，冲突即失败）保证，表述成立。源码批注 `service.go:740-741` 同为条件式，页面已与之对齐。
2. **I-004 — PASS。** s7.after（`02-traces/simple-task.html:162`）现写「要求复杂度低于阈值、并且计划形状最多一个子任务且该子任务不需要工具（零子任务也算）」。证据：`go/orchestrator/internal/workflows/orchestrator_router.go:1136` 逐字为 `simpleByShape := len(decomp.Subtasks) == 0 || (len(decomp.Subtasks) == 1 && !needsTools)`；`:1144` `isSimple := decomp.ComplexityScore < simpleThreshold && simpleByShape`；`:1349` `case isSimple && !forceP2P:` 即页面所指「入口三真正执行的地方」（note/code 目标 `router.simple-branch` 落在 `:1347/:1349`）。零子任务分支由 `len(...) == 0` 短路，与「零子任务也算」一致；同页 callout「最多一个子任务、且该子任务不需要工具」口径相同。
3. **I-005 — PASS。** s9.after（`02-traces/simple-task.html:164`）现写「结果已经写进事件历史时，进程重启后重放会直接读回，不会再调一遍模型；结果还没落历史时（activity 完成前进程就崩了），重放仍会重新调度这次 activity，模型可能被再调一次。」证据：`go/orchestrator/internal/workflows/simple_workflow.go:83-89` 的 `ActivityOptions` 设 `RetryPolicy{MaximumAttempts: 2}`；`:329-339` 是 `workflow.ExecuteActivity(ctx, activities.ExecuteSimpleTask, ...).Get(ctx, &result)` 单条语句；Temporal activity 为至少一次语义，只有结果已作为 ActivityTaskCompleted 写入事件历史时重放才直接读回，未落历史则重新调度，此时模型会被再调一次——同页 s13.after 已写「可能被执行两次，第二次会重新调一遍模型、重新计一次费」，两处不再互相矛盾。

## 构建与落地

- `python study-guide-2/tools/guide.py check-html` → `"ok": true`，`summary.errors = 0`，pages 6，targets 54；3 条 warning 全部是 `NO_TARGET_ATTRS`（`index.html`、`02-traces/index.html`、`11-book-index/index.html` 三个非 step 页面），与本次修正无关，非新增。
- `grep` 生成页确认三处新文案已进入 `02-traces/simple-task.html`：s3 命中 `:158`（「只要第一次仍在运行」/「例外是第一次已异常结束」），s7 命中 `:162`（「最多一个子任务且该子任务不需要工具」/「零子任务也算」），s9 命中 `:164`（「结果已经写进事件历史」/「结果还没落历史」）。

## 范围外观察（不计问题）

- `go/orchestrator/internal/workflows/simple_workflow.go:328` 的批注仍把重放写成无条件：「进程重启后重放，读的是历史里已经写好的结果」。语义与 I-005 被修掉的那句同源，但属源码批注、不在本次页面修正范围内，未改动，留作者决定是否按 I-005 的口径补一句限定。
