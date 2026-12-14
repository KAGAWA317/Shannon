package scheduled

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/daemon"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/schedules"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows"
)

// ScheduledTaskWorkflow wraps existing workflows for scheduled execution
// ScheduledTaskWorkflow 为定时执行包装已有的 workflow
func ScheduledTaskWorkflow(ctx workflow.Context, input schedules.ScheduledTaskInput) error {
	logger := workflow.GetLogger(ctx)

	// Validate and parse UUIDs
	// 校验并解析 UUID
	// [SG2:go6.sched.shell-three-jobs] 这个子 workflow 自己不做业务，只把一次计划执行包成独立执行：先解析三个 UUID（坏 ID 在写任何记录之前就 return，任务表不会留痕），再给子流程一个可推导的 ID，然后按 execution_target 选 daemon 或云端。
	// 开始记录失败被吞掉：RecordScheduleExecutionStart 出错只打日志继续跑，于是 Temporal 有这次执行、task_executions 却没有对应行，收尾更新时静默跳过。
	scheduleID, err := uuid.Parse(input.ScheduleID)
	if err != nil {
		return fmt.Errorf("invalid schedule_id: %w", err)
	}
	userID, err := uuid.Parse(input.UserID)
	if err != nil {
		return fmt.Errorf("invalid user_id: %w", err)
	}
	tenantID, err := uuid.Parse(input.TenantID)
	if err != nil {
		return fmt.Errorf("invalid tenant_id: %w", err)
	}

	logger.Info("Scheduled task execution started",
		"schedule_id", input.ScheduleID,
		"query", input.TaskQuery,
	)

	// Activity context for recording
	// 用于记录执行结果的 activity context
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
	})

	// Generate unique child workflow ID - this is the task_id for unified tracking
	// 生成唯一的子 workflow ID —— 这也是用于统一追踪的 task_id
	parentWorkflowID := workflow.GetInfo(ctx).WorkflowExecution.ID
	// [SG2:go6.sched.child-id-derived] 子执行 ID 取父 ID 加 "-exec"，不随机不带时间戳：重复派发撞上同一 ID 时 Temporal 拒绝再启一个，所以重试路径不会摇出第二个子流程、表里也不会多一条任务。
	// 这个字符串同时是 ChildWorkflowOptions.WorkflowID 和 task_executions 的 task_id——Temporal 的执行与库里的任务共用一个键，排查不用再做映射；换成随机 ID 则父换 run 重跑会多一份记录和账单，只在重试路径复现。
	childWorkflowID := fmt.Sprintf("%s-exec", parentWorkflowID)

	// 1. Record execution start with task_executions persistence
	// 1. 记录执行开始，并持久化到 task_executions
	err = workflow.ExecuteActivity(activityCtx, "RecordScheduleExecutionStart",
		activities.RecordScheduleExecutionInput{
			ScheduleID: scheduleID,
			TaskID:     childWorkflowID, // Use child workflow ID for task_executions 注：使用子 workflow ID 作为 task_executions 的 task_id
			Query:      input.TaskQuery,
			UserID:     input.UserID,
			TenantID:   input.TenantID,
		},
	).Get(ctx, nil)
	if err != nil {
		logger.Error("Failed to record execution start", "error", err)
		// Continue anyway - don't block execution
		// 仍然继续 —— 不阻塞执行
	}

	// 1b. Daemon dispatch path — if execution_target is "daemon", dispatch to
	// a connected daemon instead of running the cloud OrchestratorWorkflow.
	// Version-gated for Temporal replay compatibility.
	// 当 execution_target 为 "daemon" 时，把 task 派发给已连接的 daemon，而不是走云端 OrchestratorWorkflow；
	// 加版本闸门以保证 Temporal 重放兼容。
	// [SG2:go6.sched.daemon-version-gate] 闸门放在读 execution_target 之前：GetVersion("scheduled_daemon_dispatch_v1", DefaultVersion, 1) 对老历史返回默认版本，条件不成立就走云端路径，历史里不会多出这条分支。
	// 它只包住选路、不包记录：RecordScheduleExecutionStart 在闸门前已执行过，daemon 路径随后用同一个 TaskID 再写一次完成记录，两次写落在同一行。
	// 这个开关删不得：只要还有老执行可能被重放，删掉就等于让它们走一条历史上没出现过的分支，worker 报非确定性错误。
	vDaemon := workflow.GetVersion(ctx, "scheduled_daemon_dispatch_v1", workflow.DefaultVersion, 1)
	if vDaemon == 1 {
		execTarget, _ := input.TaskContext["execution_target"].(string)
		if execTarget == "daemon" {
			return executeDaemonPath(ctx, activityCtx, input, scheduleID, childWorkflowID)
		}
	}

	// 2. Prepare task input for existing workflow
	// 2. 为已有 workflow 准备 task input
	taskInput := workflows.TaskInput{
		Query:    input.TaskQuery,
		Context:  input.TaskContext,
		UserID:   userID.String(),
		TenantID: tenantID.String(),
	}

	// Ensure context map exists for scheduled task metadata
	// 确保 context map 存在，以便存放定时任务的 metadata
	if taskInput.Context == nil {
		taskInput.Context = make(map[string]any)
	}

	// Mark as scheduled execution so downstream workflows know this is an
	// automated run — not a user asking to "set up" a schedule.
	// 标记为定时执行，让下游 workflow 知道这是自动运行，而非用户主动"设置"一个 schedule。
	// [SG2:go6.sched.trigger-markers] 交接前无条件覆写两个 context 键：trigger_type="schedule"、schedule_id=计划 ID，调用方自己塞的同名值会被盖掉；max_budget_usd 只在 MaxBudgetPerRunUSD 大于 0 时才写。
	// 下游靠这两个键区分「自动跑」与「用户让我建个计划」；用户与租户是 uuid.Parse 之后重新 String() 的值，不是入参原文。
	taskInput.Context["trigger_type"] = "schedule"
	taskInput.Context["schedule_id"] = input.ScheduleID

	// Add budget to context if specified
	// 若指定了预算，则写入 context
	if input.MaxBudgetPerRunUSD > 0 {
		taskInput.Context["max_budget_usd"] = input.MaxBudgetPerRunUSD
	}

	// 3. Execute main workflow (use orchestrator router to select appropriate workflow type)
	// 3. 执行主 workflow（用 orchestrator router 选择合适的 workflow 类型）
	childWorkflowOptions := workflow.ChildWorkflowOptions{
		WorkflowID:          childWorkflowID,
		TaskQueue:           "shannon-tasks",
		WorkflowRunTimeout:  workflow.GetInfo(ctx).WorkflowRunTimeout, // Inherit timeout 注：继承 timeout
		WorkflowTaskTimeout: 10 * time.Second,
		Memo: map[string]any{
			"schedule_id":  input.ScheduleID,
			"user_id":      input.UserID,
			"tenant_id":    input.TenantID,
			"trigger_type": "schedule",
		},
	}

	childCtx := workflow.WithChildOptions(ctx, childWorkflowOptions)

	var result workflows.TaskResult
	// [SG2:go6.sched.child-not-activity] 用子 workflow 而不是活动：一次任务可能跑几十分钟，活动的心跳与超时模型扛不住；子有自己的事件历史和超时，父只等一个结果，重试与超时都算在子身上。
	// 生命周期走默认 TERMINATE：这里没设 ParentClosePolicy，父被终止或收尾超时会把子一并终止；路由里起 agent 子流程时显式设 REQUEST_CANCEL 让子自己收尾，两种语义别混。
	// 子继承父的 WorkflowRunTimeout，WorkflowTaskTimeout 固定 10s，另把 schedule_id/user_id/tenant_id/trigger_type 放进 Memo 供检索。
	err = workflow.ExecuteChildWorkflow(childCtx, workflows.OrchestratorWorkflow, taskInput).Get(ctx, &result)

	// 4. Record execution result with task_executions persistence
	// 4. 记录执行结果，并持久化到 task_executions
	status := "COMPLETED"
	errorMsg := ""
	totalCost := 0.0
	resultText := ""

	// Metadata fields to extract from child workflow (Option A: unified model)
	// 从子 workflow 提取的 metadata 字段（Option A：统一模型）
	var modelUsed, provider string
	var totalTokens, promptTokens, completionTokens int

	if err != nil {
		status = "FAILED"
		errorMsg = err.Error()
		logger.Error("Scheduled task failed", "error", err)
	} else if !result.Success {
		status = "FAILED"
		errorMsg = result.ErrorMessage
		logger.Warn("Scheduled task completed with failure", "error", errorMsg)
	} else {
		logger.Info("Scheduled task completed successfully")
		resultText = result.Result

		// Extract all metadata from child workflow result for unified task_executions
		// 从子 workflow 结果中提取全部 metadata，用于统一的 task_executions
		if result.Metadata != nil {
			// Cost: try total_cost_usd first, then cost_usd
			// Cost：先取 total_cost_usd，再退回到 cost_usd
			if cost, ok := result.Metadata["total_cost_usd"].(float64); ok {
				totalCost = cost
			}
			if cost, ok := result.Metadata["cost_usd"].(float64); ok && totalCost == 0 {
				totalCost = cost
			}

			// Model: try model_used first, then model
			// Model：先取 model_used，再退回到 model
			if m, ok := result.Metadata["model_used"].(string); ok && m != "" {
				modelUsed = m
			} else if m, ok := result.Metadata["model"].(string); ok && m != "" {
				modelUsed = m
			}

			// Provider
			// Provider（提供方）
			if p, ok := result.Metadata["provider"].(string); ok {
				provider = p
			}

			// Tokens: handle both int and float64 (JSON unmarshals numbers as float64)
			// Tokens：同时兼容 int 与 float64（JSON 反序列化会把数字解析成 float64）
			if t, ok := result.Metadata["total_tokens"].(int); ok {
				totalTokens = t
			} else if t, ok := result.Metadata["total_tokens"].(float64); ok {
				totalTokens = int(t)
			}

			if t, ok := result.Metadata["input_tokens"].(int); ok {
				promptTokens = t
			} else if t, ok := result.Metadata["input_tokens"].(float64); ok {
				promptTokens = int(t)
			}

			if t, ok := result.Metadata["output_tokens"].(int); ok {
				completionTokens = t
			} else if t, ok := result.Metadata["output_tokens"].(float64); ok {
				completionTokens = int(t)
			}

			logger.Info("Extracted metadata from child workflow",
				"model", modelUsed,
				"provider", provider,
				"total_tokens", totalTokens,
				"cost", totalCost,
			)
		}
	}

	// Fallback: if metadata didn't contain total_tokens, use result.TokensUsed
	// (the canonical field on TaskResult). Covers cases where metadata is nil
	// or doesn't include token counts, and also FAILED runs that consumed tokens.
	// 兜底：metadata 未含 total_tokens 时改用 result.TokensUsed（TaskResult 的规范字段），
	// 覆盖 metadata 为空或缺失 token 的情况，也包括消耗了 token 的失败运行。
	if totalTokens == 0 && result.TokensUsed > 0 {
		totalTokens = result.TokensUsed
	}

	err = workflow.ExecuteActivity(activityCtx, "RecordScheduleExecutionComplete",
		activities.RecordScheduleExecutionCompleteInput{
			ScheduleID:       scheduleID,
			TaskID:           childWorkflowID,
			Status:           status,
			TotalCost:        totalCost,
			ErrorMsg:         errorMsg,
			Result:           resultText,
			ModelUsed:        modelUsed,
			Provider:         provider,
			TotalTokens:      totalTokens,
			PromptTokens:     promptTokens,
			CompletionTokens: completionTokens,
			ResultMetadata:   result.Metadata,
		},
	).Get(ctx, nil)
	if err != nil {
		logger.Error("Failed to record execution completion", "error", err)
	}

	// 5. Return error if task failed (for Temporal's built-in retry/failure handling)
	// 5. 任务失败时返回 error（交给 Temporal 内置的重试/失败处理）
	// [SG2:go6.sched.fail-record-then-error] 失败先把状态、错误文本、成本与 token 写进任务表，再 return error 让 Temporal 记失败；顺序反了就成了「Temporal 说失败过，表里查不到」，尤其是已经烧掉 token 的失败。
	// 这条记录是尽力而为：收尾活动出错只打日志、不阻断返回，而开始记录当时就被吞过——行不存在时收尾只静默跳过更新，计划表的 total_runs/failed_runs 却照样加一。
	if status == "FAILED" {
		return fmt.Errorf("scheduled task failed: %s", errorMsg)
	}

	return nil
}

// executeDaemonPath dispatches a scheduled task to a connected daemon and waits
// for a reply via Temporal signal. If no daemon is connected or the reply times
// out, the run is recorded as FAILED (no cloud fallback).
// 把定时 task 派发给已连接的 daemon，并通过 Temporal signal 等待回复；
// 若无 daemon 连接或回复 timeout，该次运行记为 FAILED（不回退云端）。
func executeDaemonPath(
	ctx workflow.Context,
	activityCtx workflow.Context,
	input schedules.ScheduledTaskInput,
	scheduleID uuid.UUID,
	childWorkflowID string,
) error {
	logger := workflow.GetLogger(ctx)
	wfInfo := workflow.GetInfo(ctx)

	// Extract agent_name from task context if present.
	// 如果存在，从 task context 中提取 agent_name。
	agentName, _ := input.TaskContext["agent_name"].(string)

	// Dispatch to daemon (fast activity, <1s).
	// 派发给 daemon（快速 activity，<1s）。
	dispatchInput := DaemonDispatchInput{
		TenantID:      input.TenantID,
		UserID:        input.UserID,
		TaskQuery:     input.TaskQuery,
		AgentName:     agentName,
		WorkflowID:    wfInfo.WorkflowExecution.ID,
		WorkflowRunID: wfInfo.WorkflowExecution.RunID,
	}

	var dispatchResult DaemonDispatchResult
	err := workflow.ExecuteActivity(activityCtx, constants.DaemonDispatchActivity, dispatchInput).Get(ctx, &dispatchResult)
	if err != nil {
		logger.Error("Daemon dispatch activity failed", "error", err)
		return recordDaemonFailure(ctx, activityCtx, scheduleID, childWorkflowID, "daemon dispatch activity error: "+err.Error())
	}

	if !dispatchResult.Dispatched {
		logger.Info("No daemon connected, recording failure",
			"error", dispatchResult.Error,
		)
		return recordDaemonFailure(ctx, activityCtx, scheduleID, childWorkflowID, "no daemon connected: "+dispatchResult.Error)
	}

	// Wait for daemon reply via Temporal signal, with timeout.
	// 通过 Temporal signal 等待 daemon 回复，并带 timeout。
	signalCh := workflow.GetSignalChannel(ctx, SignalDaemonReply)

	timerCtx, timerCancel := workflow.WithCancel(ctx)
	// [SG2:go6.sched.daemon-no-cloud-fallback] daemon 路径把派发与等待拆开：派发是一次快活动，等待是 NewTimer 与信号通道交给 Selector 赛跑；超时走 recordDaemonFailure 记 FAILED 并返回错误，不回退云端。
	// 不回退是有意的：execution_target 已经把执行环境切到用户机器，云端再跑一遍会重复副作用；代价是没有 daemon 在线时任务直接失败，使用者只看到「定时任务偶发失败」，原因藏在错误文本里。
	// 成功路径只写 Result 与 Provider="daemon"，不带成本与 token；回复载荷里的 channel 与 format 在这里不落库。
	timer := workflow.NewTimer(timerCtx, DaemonReplyTimeout)

	var reply daemon.ReplyPayload
	var timedOut bool

	sel := workflow.NewSelector(ctx)
	sel.AddReceive(signalCh, func(ch workflow.ReceiveChannel, more bool) {
		ch.Receive(ctx, &reply)
		timerCancel()
	})
	sel.AddFuture(timer, func(f workflow.Future) {
		timedOut = true
	})
	sel.Select(ctx)

	if timedOut {
		logger.Warn("Daemon reply timed out",
			"timeout", DaemonReplyTimeout,
			"workflow_id", wfInfo.WorkflowExecution.ID,
		)
		return recordDaemonFailure(ctx, activityCtx, scheduleID, childWorkflowID, fmt.Sprintf("daemon reply timed out after %s", DaemonReplyTimeout))
	}

	logger.Info("Daemon reply received",
		"thread_id", reply.ThreadID,
		"text_length", len(reply.Text),
	)

	// Record successful daemon execution.
	// 记录成功的 daemon 执行。
	_ = workflow.ExecuteActivity(activityCtx, "RecordScheduleExecutionComplete",
		activities.RecordScheduleExecutionCompleteInput{
			ScheduleID: scheduleID,
			TaskID:     childWorkflowID,
			Status:     "COMPLETED",
			Result:     reply.Text,
			Provider:   "daemon",
		},
	).Get(ctx, nil)

	return nil
}

// recordDaemonFailure records a FAILED execution for the daemon path.
// recordDaemonFailure 为 daemon 路径记录一次 FAILED 执行。
func recordDaemonFailure(
	ctx workflow.Context,
	activityCtx workflow.Context,
	scheduleID uuid.UUID,
	childWorkflowID string,
	errorMsg string,
) error {
	_ = workflow.ExecuteActivity(activityCtx, "RecordScheduleExecutionComplete",
		activities.RecordScheduleExecutionCompleteInput{
			ScheduleID: scheduleID,
			TaskID:     childWorkflowID,
			Status:     "FAILED",
			ErrorMsg:   errorMsg,
		},
	).Get(ctx, nil)

	return fmt.Errorf("scheduled task failed: %s", errorMsg)
}
