# G.orch.density / 1 — 源码批注草稿进度

任务：给 Orchestrator 核心 5-6 个文件补 SG2 批注草稿。只写本目录，不改源码、不改页面。

## 开工前基线检查

- 已读 `study-guide-2/_work/brief.md`（v2）与 `study-guide-2/_work/zed-format.md`。
- 已有 `[SG2:` 位置（写入前逐一 grep 核对）：service.go 660/803/849/989/1083/1113/1158/1165/1204；orchestrator_router.go 708/969/1116；simple_workflow.go 37/327；control/handler.go 247；registry/registry.go 113；streaming/manager.go 469/859。
- 事件总线定位：仓库没有 `internal/bus/` 或 `internal/events/`；实际事件总线是 `internal/streaming/manager.go`（Publish + Redis Stream + 订阅扇出），按任务允许的"自行定位 1 个文件"处理，已在该文件取点。
- 页面口径：`study-guide-2/content/pages/*.json` 的 step 逐条读过（01/02/03/04/05/06/09 各页），每条 reason 注明对应页与 step；无对应步骤的在 SUMMARY 里列「建议新增步骤」，不写成已覆盖。
- 计数口径：按纠偏要求，每文件 ≤3 条，宁少勿滥；先写清条件、后果、忽略会误判什么，再过删句检查。

## 逐文件进度

### 1) internal/server/service.go

- 取点：`workflowStartStatusError`（`if st, ok := status.FromError(err); ok {`，全文件唯一，距最近 `[SG2:` 477 行）、`enforceTaskInputPayloadLimit`（`originalHistory := input.History`，唯一，距 522 行）。
- 避开：SubmitTask / GetTaskStatus / watchAndPersist / PauseTask / CancelTask 里已有 9 条的位置，一个都没碰。
- 结论：2 条。gRPC 错误码映射（三个分支 + 漏掉的 serviceerror 类型）；启动前按字节裁历史（静默变短 + O(n²) 重算）。
- 页面：均无对应 step（09 s1 只讲按条数取窗口；03 s6 只讲查询补字段）→ 进 SUMMARY 的建议新增步骤。

### 2) internal/workflows/orchestrator_router.go

- 取点：template 路径的 `if err := templateFuture.GetChildWorkflowExecution()...`（唯一）、`if skipSynthesisVersion >= 1 && GetContextBool(...)`（唯一）。距已有 SG2 491 / 448 行。
- 避开：708（role-complexity）、969（simple-shape）、1116（simple-branch）三处。
- 结论：2 条。子执行 ID 不是 task_id，必须取句柄再注册；skip_synthesis 早路由在分解之前、且没注册子流程，暂停转不下去。
- 页面：02-simple-task s7 只讲"三种入口"里的路由选择，没讲这条路的暂停语义 → 部分覆盖，SUMMARY 记一条补写建议。

### 3) internal/workflows/simple_workflow.go

- 取点：`emitCtx := workflow.WithActivityOptions(...)`（唯一）、`workflow.SideEffect(ctx, func(...)`（唯一）。避开 37（workflowid-source）、327（activity-call）。
- 结论：2 条。事件用 5 秒/单次预算、错误全吞，与任务 activity 的 2 分钟/2 次分家；agent_execution id 用 SideEffect 固定，否则重放换 id、纯 INSERT 会插第二行。
- 页面：02-streaming s2 / 06-activities s4 只讲 activity 无条件返回 nil，未讲 workflow 侧预算 → 在 s2 补一句；SideEffect 无对应步骤。

### 4) internal/workflows/control/handler.go

- 取点：`children := make([]string, len(h.childWorkflowIDs))`（唯一，距 247 已有一条 29 行）。
- 结论：1 条。广播前复制切片的真实原因是 `future.Get` 会让出执行权、别的协程可能同时 Unregister，不是"并发写"。
- 页面：05-workflows s6 讲检查点让出，没讲广播路径 → 无覆盖，SUMMARY 记建议。

### 5) internal/registry/registry.go

- 取点：`RegisterActivityWithOptions(activities.EmitTaskUpdate, ...)`、`registerEnterpriseActivities` 里的 `ExecuteAgentActivity` 注册（都唯一）。避开 113（register-simple）。
- 结论：2 条。字面量注册 vs 函数值注册两种绑定方式（错名只在运行时报 unable to find activity type，workflow 侧有上百处 `"EmitTaskUpdate"` 字面量）；`registerEnterpriseActivities` 名为企业版桩、实为无条件注册 OSS 要用的 `ExecuteAgentActivity`。
- 页面：01-architecture s1 讲函数值/类型名对齐，未讲字面量那一半 → 在 s1 补一句；企业版桩无覆盖。

### 6) internal/streaming/manager.go（事件总线；仓库无 internal/bus 或 internal/events）

- 取点：`m.redis.Expire(ctx, m.seqKey(workflowID), 48*time.Hour)`（唯一，距 469/859 已有一条 60 行以上）。
- 结论：1 条。流 24 小时、计数器 48 小时的 TTL 不对称：空闲超 48 小时后号从 1 重来，而 event_logs 里旧同号行还在，撞唯一索引静默丢弃。
- 页面：09-cross-cutting s5 讲 INCR 拿号，未讲 TTL → 无覆盖，SUMMARY 记建议。

