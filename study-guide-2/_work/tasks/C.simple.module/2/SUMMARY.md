# C.simple.module/2 摘要

## 确认了什么

- 注册名与调用名一致：`RegisterActivities` 用 `w.RegisterActivity(activities.ExecuteSimpleTask)`（无 Name），SDK `getFunctionName` 把 runtime 全名按 `.` 切最后一段得到 `ExecuteSimpleTask`；workflow 侧 `ExecuteActivity(ctx, activities.ExecuteSimpleTask, ...)` 走同一个函数值、同一套推导。一致来自构造，不是字符串约定。
- `SimpleTaskWorkflow` 只发起一个核心 activity（`ExecuteSimpleTask`），`.Get(ctx, &result)` 是唯一同步等待点；此前有多次 `EmitTaskUpdate`（字符串名）与记忆/压缩活动，此后才是持久化与记账。
- 输入来源：`History` = `convertHistoryForAgent(input.History)`（`"role: content"`，换行转义）；`Context` 由 workflow 追加 `agent_memory` / `context_summary`；`SessionCtx` 原样来自 `TaskInput`（提交时 `sess.Context`）；`SuggestedTools` / `ToolParameters` 可能在路由层被 `decomp.Subtasks[0]` 覆盖；`ParentWorkflowID` 是算出的 `workflowID`；`PersonaID` 从不赋值；结构体无 `TenantID`。
- context 合并顺序：`maps.Copy(Context)` → `maps.Copy(SessionCtx)`，同名键由 **SessionCtx 覆盖 Context**。
- `user_id` 注入双条件：`input.UserID != ""` 且合并后的 map 里没有 `user_id`；预置值优先。
- 强制工具分支条件是两个 `len > 0` 同时成立（`ToolParameters` 与 `SuggestedTools`）；两条分支（`ExecuteAgentWithForcedTools` / `executeAgentCore`）都是进程内调用，不是 activity。
- 错误语义：`err != nil` 时同时返回 `Success:false` 结构体与同一个 `err`；Temporal 只把 error 交给 `.Get`，结构体被丢弃。
- `Success:true` 在函数末尾无条件构造，不检查 `agentResult.Success`，也不填 `Error`。
- `executeAgentCore` 与 `ExecuteAgentWithForcedTools` 是兄弟：core 从不调 forced；forced 仅在「无 ToolParameters」或「参数校验失败（并置 nil）」两处回落 core。
- 流式回退的真实边界：仅当 `useStreaming` 为真且 `runStreaming()` 返回非 nil error（建流失败、收流非 EOF 错误）才执行 `runUnary()`。

## 否证了什么

- 「所有流式故障都会重试」不成立：流式正常结束但 `success=false` 时返回 `nil` error、`Error:""`，不会回退 unary；带工具（三个 len 任一非空）时根本不尝试流式。
- 「Context 覆盖 SessionCtx」不成立，覆盖方向相反。
- 「activity 返回 `Success:false` 会让 workflow 失败」不成立，只有非 nil error 才会。
- 「只传 `ToolParameters` 会走强制工具」不成立，会静默走 `executeAgentCore`。
- 「持久化由 activity 内部完成」不成立，是 workflow 拿到结果后另起 `PersistAgentExecutionStandalone` / `PersistToolExecutionStandalone`，且错误被 `_ =` 吞掉。

## 未确认什么

- 未启动任何服务、未跑测试、未调模型；全部结论来自静态阅读，行为判断限于代码写出的条件。
- Python 侧 `/agent/query` 对 `forced_tool_calls` 的实际处理未读（超出本模块范围）。
- 父 workflow 如何消费 `TaskResult.Success` 只核对了 router 的调用点，未逐行跟到 gateway/DB。
- `ENABLE_AGENT_STREAMING`、`DISABLE_DEFAULT_TOOLS`、`ENABLE_TOOL_SELECTION` 的部署默认值未与 compose/环境核对；文中只按代码缺省值（1 / 0 / 1）描述。

## 产物

- `findings.jsonl`：36 条，每条片段已在最终文件中验证唯一命中。
- `anchors.json`：17 条双跳转候选，全部唯一命中，覆盖 Activity 发起、`.Get` 等待、强制工具条件、`executeAgentCore` 调用、context 合并、错误返回、`Success:true` 构造。
- `mechanism.md`：按「谁决定 → 谁执行 → 结果去哪」组织。
