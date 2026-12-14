# Simple Task 状态持久化（D 组·第二半）
**直接回答：不一定。用户看到 COMPLETED 只说明 Temporal 里的 workflow 已关闭；结果是否已写进 task_executions 是另一件事，取决于终态后有没有人调用过一次 GetTaskStatus。**
## 同一行状态，三个写者
1. SubmitTask：ExecuteWorkflow 之后同步插一行 RUNNING；写失败只 Warn，行可能不存在。
2. watchAndPersist：轮询 Describe，见终态就 UPDATE status/completed_at/duration_ms，不写 result。
3. GetTaskStatus：判定终态后把 status/result/tokens/cost 一起 upsert；只有这里写 result。
## watchAndPersist 与 GetTaskStatus
- 挂在 Orchestrator gRPC 进程（go s.watchAndPersist(id, runID)），用提交时的 runID；单轮 Get 上限 5 分钟，超时后 Describe 一次。
- 连续 12 次 Describe 失败（每次退避 30s，约 1 小时）后 return，此后无补偿写；进程重启则 goroutine 消失。
- 终态后先 UPDATE，再主动调一次 GetTaskStatus，然后最多 6 次×2s 查库看 token/result 是否落地，确认不到也 return。
- 所以「用户没轮询」≠「GetTaskStatus 没被调用」：看门狗自己会调；反过来进程死了且无人再查，那行永远停在 RUNNING。
## 四件事不是一件
| 事件 | 谁判定 | 差别 |
|---|---|---|
| Activity 返回 error | ExecuteSimpleTask 第二返回值 | 重试 2 次后 workflow 拿到 err → Temporal FAILED |
| result.Success==false | 业务字段 | 只有 err 同时非 nil 才失败；router 的预算不足/审批拒绝是 false+nil error → COMPLETED |
| Workflow 终态 | Temporal 执行状态 | Describe 读到的就是它，与 DB 无关 |
| DB status | 第 2、3 步 | 可能落后，可能停在 RUNNING |
注：FAILED/TIMEOUT/CANCELLED 时 GetTaskStatus 不取结果，result 与 error_message 写成空串，响应也不设 ErrorMessage——实时查不到失败原因，只有保留期过后走 DB 兜底才有。
## 三个结论
- Workflow 已结束：Temporal 终态成立，与数据库无关。
- 库里状态已更新：要 watchAndPersist 跑完，或终态后有人查过一次。
- 完整结果与用量可读：要第 3 步落地；QueueWrite 异步、失败只留日志，看门狗只等 12 秒。
## 证据
| 证据 ID | 路径 | 符号 | 原文片段(≤120字符) | 结论 |
|---|---|---|---|---|
| E-D.states.001 | go/orchestrator/internal/db/task_writer.go | Client.SaveTaskExecution | `ON CONFLICT (workflow_id) DO UPDATE SET status = EXCLUDED.status, completed_at = EXCLUDED.completed_at` | 唯一写 result 的 upsert；status/result 无条件覆盖 |
| E-D.states.002 | go/orchestrator/internal/db/task_writer.go | Client.UpdateTaskStatus | `UPDATE task_executions SET status = $1, updated_at = NOW() WHERE workflow_id = $2` | 裸改状态，不看当前值、不碰 result |
| E-D.states.003 | go/orchestrator/internal/server/service.go | SubmitTask | `if err := s.dbClient.SaveTaskExecution(ctx, initial); err != nil {` | 初始行写失败只 Warn，workflow 已在跑 |
| E-D.states.004 | go/orchestrator/internal/server/service.go | SubmitTask | `Status:     "RUNNING",` | 提交态只有 RUNNING，代码里没有 QUEUED 写入 |
| E-D.states.005 | go/orchestrator/internal/server/service.go | SubmitTask | `go s.watchAndPersist(workflowExecution.GetID(), workflowExecution.GetRunID())` | 看门狗是 gRPC 进程里的 goroutine，不是 worker |
| E-D.states.006 | go/orchestrator/internal/server/service.go | watchAndPersist | `we := s.temporalClient.GetWorkflow(waitCtx, workflowID, runID); waitErr := we.Get(waitCtx, &tmp)` | 绑定提交时 runID，单轮最长 5 分钟 |
| E-D.states.007 | go/orchestrator/internal/server/service.go | watchAndPersist | `const maxConsecutiveErrors = 12 // Give up after ~1 hour of consecutive errors` | 放弃后直接 return，没有补写 |
| E-D.states.008 | go/orchestrator/internal/server/service.go | watchAndPersist | `WHERE workflow_id = $1 AND status NOT IN ('COMPLETED', 'FAILED')` | 终态行不被改写；只写 status/时间，不写 result |
| E-D.states.011 | go/orchestrator/internal/server/service.go | GetTaskStatus | `if isTerminal && s.dbClient != nil {` | 非终态一次都不写库 |
| E-D.states.012 | go/orchestrator/internal/server/service.go | GetTaskStatus | `err := s.dbClient.QueueWrite(db.WriteTypeTaskExecution, taskExecution, func(err error) {` | 富写入走异步队列，失败只在回调记日志 |
| E-D.states.013 | go/orchestrator/internal/db/client.go | Client.QueueWrite | `c.logger.Warn("Write queue is full, falling back to synchronous write",` | 队列满时同步写，不丢队列这一侧 |
| E-D.states.014 | go/orchestrator/internal/db/client.go | Client.processWrite | `err = c.SaveTaskExecution(context.Background(), task)` | 队列消费最终落到同一个 upsert |
| E-D.states.015 | go/orchestrator/internal/server/service.go | GetTaskStatus | `resultErr = we.Get(ctx, &result)` | 只在 statusOut==COMPLETED 时取结果，其余终态拿到零值 |
| E-D.states.016 | go/orchestrator/internal/server/service.go | GetTaskStatus | `response := &pb.GetTaskStatusResponse{` | 响应只填 TaskId/Status/Progress/Result/Metrics，不含 ErrorMessage |
| E-D.states.017 | go/orchestrator/internal/server/service.go | getTaskStatusFromDB | `ErrorMessage: dbError.String,` | 只有 DB 兜底路径回传错误信息 |
| E-D.states.019 | go/orchestrator/internal/activities/simple_task.go | ExecuteSimpleTask | `if err != nil {` | 两个 Success:false 出口都同时返回 err；err==nil 固定 Success:true |
| E-D.states.020 | go/orchestrator/internal/workflows/simple_workflow.go | SimpleTaskWorkflow | `return TaskResult{ Success: false, ErrorMessage: err.Error() }, err` | 活动错误原样上抛 → 子 workflow 失败 → router 也失败 |
| E-D.states.025 | go/orchestrator/internal/server/service.go | PauseTask | `_ = s.dbClient.UpdateTaskStatus(ctx, req.TaskId, "PAUSED")` | 返回值被丢弃，写失败不影响接口成功 |
| E-D.states.026 | go/orchestrator/internal/server/service.go | ResumeTask | `_ = s.dbClient.UpdateTaskStatus(ctx, req.TaskId, "RUNNING")` | 同上，恢复也只看 Temporal 校验 |
| E-D.states.027 | go/orchestrator/internal/activities/p2p.go | Activities.UpdateTaskStatus | `if err := rc.HSet(ctx, key, in.TaskID, b).Err(); err != nil {` | 同名 activity 写 Redis 子任务清单，不碰 task_executions |
| E-D.states.028 | go/orchestrator/internal/db/event_log.go | Client.SaveEventLog | `INSERT INTO event_logs (` | 事件流落 event_logs，与状态列互不相干 |
| E-D.states.029 | go/orchestrator/cmd/gateway/internal/handlers/task.go | TaskHandler.GetTaskStatus | `resp, err := h.orchClient.GetTaskStatus(ctx, grpcReq)` | 用户看到的 status 来自这个 gRPC 调用，DB 只用于补 metadata |
| E-D.states.030 | go/orchestrator/internal/activities/session.go | Activities.UpdateSession | `if err := a.sessionManager.UpdateSession(ctx, sess); err != nil {` | 另一条链路只写 Redis，同一个答案写两处无对账 |
| E-D.states.031 | go/orchestrator/cmd/gateway/internal/openai/handler.go | OpenAI handler 完成轮询 | `statusResp, err := h.orchClient.GetTaskStatus(ctx, &orchpb.GetTaskStatusRequest{TaskId: taskID})` | 兼容接口轮询同样会触发第 3 步写入 |
