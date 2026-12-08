/*
[CH21][导读] 定时任务的外壳：把一次计划执行包成独立子 workflow，并在派发之前决定走云端还是走已连接的 daemon。
 1. 角色：自己不做业务，只做三件事——给这次执行一个可推导的 ID、选执行路径、把开始与结束写进任务表。
 2. 必看：子 workflow ID 怎么来、版本闸门为什么在分支之前、daemon 路径怎么等回复、失败为什么先落库再返回。
 3. 可跳过：从子 workflow 结果里提取成本与 token 的那一大段兼容代码。
 4. 上下游：上游是调度器到点触发；下游是路由 workflow 或已连接的 daemon。
*/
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
	/*
		[CH21][★核心] 子 workflow ID 由父 ID 加后缀推导，不随机也不带时间戳——这是把「重复触发」变成「同一次执行」的关键。
		 1. 重放不会再发一次启动——历史里已有子流程启动的记录，重放直接命中；Temporal 又保证同一个 ID 在同一时刻只有一个在跑的执行，所以重复派发落不成两个子流程。
		 2. 这个 ID 同时被写进任务表当任务号，于是「Temporal 里的执行」与「数据库里的任务」共用一个键，排查时不需要再做映射。
		 3. 如果换成随机 ID：父执行换个 run 重跑时会摇出第二个子 ID，表里就多一条任务记录、账单多一份，而且只在重试路径上复现。
	*/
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
	/*
		[CH21][★核心] 新分支必须包在版本号里，而且要包在「读配置、进分支」之前，这是重放兼容的入场券。
		 1. 机制：老执行的历史里没有这个标记，SDK 返回默认版本，条件不成立，直接落到原来的云端路径；只有新执行才可能进 daemon 分支。
		 2. 如果只在分支内部加判断：老执行重放到这里会走一条历史上从未出现过的路径，worker 报非确定性错误，任务卡住且无法自愈。
		 3. 代价：这个开关永远不能删——只要还有一个老执行可能被重放，闸门就得留着，这是长期的维护成本。
	*/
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
	/*
		[CH21][→下一站] 交接前往上下文里塞两个标记：这次是定时触发、属于哪张计划表；下游据此区分「自动跑」与「用户让我建个计划」。
		 1. 带过去的是原始查询、上下文、用户与租户；回来的是一份标准任务结果，外加成本与 token 元数据。
		 2. 下一站：go/orchestrator/internal/workflows/orchestrator_router.go :: OrchestratorWorkflow | 跨边界字段变化：TaskInput{Query, Context[trigger_type=schedule, schedule_id, max_budget_usd]} → 路由到具体策略 workflow。
	*/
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
	/*
		[CH21][★核心] 为什么是子 workflow 而不是一个 activity：一次任务可能跑几十分钟，activity 的超时与心跳模型不适合承载这么长的业务过程。
		 1. 子 workflow 有自己的事件历史与超时，父只等结果；父进程重启不影响子，子失败也不污染父的历史。
		 2. 收益是可观测与可重试分离：子内部怎么重试是子的事，父只看到成功或失败这一个结论。
		 3. 代价是多一层执行记录与一次跨 workflow 调度，纯短任务用 activity 更划算。
		 4. 状态：父在这里阻塞，期间不占线程；子结束后结果作为事件写回父的历史。
		 5. 生命周期：这里的子流程没有显式设 ParentClosePolicy，走默认的 TERMINATE——父一旦关闭（被终止或收尾超时），子会被一并终止；路由里起 agent 子流程时显式设成 REQUEST_CANCEL，让子自己收尾，两种语义别混。
	*/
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
	/*
		[CH21][!避坑] 失败时先把结果写进任务表，再返回错误——顺序反了就会出现「Temporal 说失败过，表里查不到」。
		 1. 平时容易直接 return err，指望上层记录；但 Temporal 只记执行状态，业务表得靠这段代码自己写。
		 2. 这里先把状态、错误文本、成本与 token 落库，再返回 error 让 Temporal 记失败，两边都留痕。
		 3. 避开的是排障时两套系统对不上账，尤其是失败任务已经消耗了 token 的情况。
	*/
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
	/*
		[CH21][★核心] daemon 路径把「派发」和「等待」拆成两层：派发是活动，快且可重试；等待是定时器加信号，长但不占资源。
		 1. 派发活动只负责把任务推给已连接的 daemon 并立刻返回是否送达；真正的工作在对方机器上跑，云端不再持有执行。
		 2. 回复走信号、超时走定时器，两者交给 Selector 赛跑；超时即记失败，不回退云端——这是有意的，执行环境已经切走了。
		 3. 代价：没有 daemon 在线时任务直接失败，而不是降级到云端跑；使用者看到的是「定时任务偶发失败」，只能靠错误文本判断原因。
	*/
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
