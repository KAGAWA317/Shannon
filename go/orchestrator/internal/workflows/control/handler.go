package control

import (
	"fmt"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)


// SignalHandler manages pause/resume/cancel for any workflow
// SignalHandler 为任意 workflow 管理暂停/恢复/取消
type SignalHandler struct {
	State      *WorkflowControlState
	WorkflowID string
	AgentID    string
	Logger     log.Logger
	EmitCtx    workflow.Context

	// SkipSSEEmit when true, suppresses SSE event emissions.
	// SkipSSEEmit 为 true 时抑制 SSE event 的发送。
	// Used for child workflows where the parent already emits events.
	// 用于父 workflow 已经发送 event 的子 workflow 场景。
	SkipSSEEmit bool

	// Child workflow management - simple slice is safe because Temporal workflows
	// are cooperatively scheduled (single goroutine, no true concurrency)
	// 简单的 slice 即可：Temporal workflow 是协作式调度（单 goroutine，无真正并发）。
	childWorkflowIDs []string
}

// Setup initializes signal channels and query handler
// Setup 初始化 signal channel 与 query handler
func (h *SignalHandler) Setup(ctx workflow.Context) {
	// [SG2:ch.handler.001] 这行是「老执行还能不能跑」的开关：版本闸门放在注册查询与订阅信号之前，老历史整段跳过。
	// 机制：新执行拿到支持版本，正常装配；老执行的历史里没有这个标记，SDK 返回默认版本，函数立刻返回，后面一行都不执行。
	// 如果没有这道门：老执行重放时会去注册查询处理器、订阅信号，而历史里没有对应事件，worker 直接报非确定性错误，任务卡死且无法自愈。
	version := workflow.GetVersion(ctx, "pause_resume_v1", workflow.DefaultVersion, 1)
	if version < 1 {
		return
	}

	h.State = &WorkflowControlState{}
	h.childWorkflowIDs = []string{}

	// Query handler
	// 控制状态查询 handler
	_ = workflow.SetQueryHandler(ctx, QueryControlState, func() (WorkflowControlState, error) {
		return *h.State, nil
	})

	pauseCh := workflow.GetSignalChannel(ctx, SignalPause)
	resumeCh := workflow.GetSignalChannel(ctx, SignalResume)
	cancelCh := workflow.GetSignalChannel(ctx, SignalCancel)

	// [SG2:ch.handler.002] 信号循环必须与主逻辑并发跑，否则主逻辑一进入长等待，暂停信号就永远没人收。
	// 这里起一个常驻协程，循环里 Select 三个通道；协程之间不加锁，因为 workflow 是协作式调度，同一时刻只有一个在跑。
	// 收益：主逻辑在任意位置阻塞，控制信号都能立刻改内存状态，下一个检查点自然读到新值。
	workflow.Go(ctx, func(gCtx workflow.Context) {
		for {
			sel := workflow.NewSelector(gCtx)

			sel.AddReceive(pauseCh, func(c workflow.ReceiveChannel, more bool) {
				var req PauseRequest
				c.Receive(gCtx, &req)
				h.handlePause(gCtx, req)
			})

			sel.AddReceive(resumeCh, func(c workflow.ReceiveChannel, more bool) {
				var req ResumeRequest
				c.Receive(gCtx, &req)
				h.handleResume(gCtx, req)
			})

			sel.AddReceive(cancelCh, func(c workflow.ReceiveChannel, more bool) {
				var req CancelRequest
				c.Receive(gCtx, &req)
				h.handleCancel(gCtx, req)
			})

			sel.Select(gCtx)
		}
	})
}

// RegisterChildWorkflow adds a child workflow ID for signal propagation
// RegisterChildWorkflow 注册子 workflow ID，用于 signal 传播
func (h *SignalHandler) RegisterChildWorkflow(childID string) {
	h.childWorkflowIDs = append(h.childWorkflowIDs, childID)
}

// UnregisterChildWorkflow removes a completed child workflow
// UnregisterChildWorkflow 移除已完成的子 workflow
func (h *SignalHandler) UnregisterChildWorkflow(childID string) {
	for i, id := range h.childWorkflowIDs {
		if id == childID {
			h.childWorkflowIDs = append(h.childWorkflowIDs[:i], h.childWorkflowIDs[i+1:]...)
			return
		}
	}
}

func (h *SignalHandler) handlePause(ctx workflow.Context, req PauseRequest) {
	if h.State.IsPaused {
		h.Logger.Debug("Already paused, ignoring")
		return
	}

	h.State.IsPaused = true
	h.State.PausedAt = workflow.Now(ctx)
	h.State.PauseReason = req.Reason
	h.State.PausedBy = req.RequestedBy

	// Only emit SSE event if not suppressed (child workflows skip to avoid duplicates)
	// 仅在未被抑制时发送 SSE event（子 workflow 跳过以避免重复）
	if !h.SkipSSEEmit {
		_ = workflow.ExecuteActivity(h.EmitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: h.WorkflowID,
			EventType:  activities.StreamEventWorkflowPausing,
			AgentID:    h.AgentID,
			Message:    activities.MsgWorkflowPausing(req.Reason),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)
	}

	// Propagate pause to all child workflows
	// 把暂停传播给所有子 workflow
	h.propagateSignalToChildren(ctx, SignalPause, req)
}

func (h *SignalHandler) handleResume(ctx workflow.Context, req ResumeRequest) {
	if !h.State.IsPaused {
		h.Logger.Debug("Not paused, ignoring resume")
		return
	}

	h.State.IsPaused = false
	h.State.PausedAt = time.Time{}
	h.State.PauseReason = ""
	h.State.PausedBy = ""

	// Only emit SSE event if not suppressed (child workflows skip to avoid duplicates)
	// 仅在未被抑制时发送 SSE event（子 workflow 跳过以避免重复）
	if !h.SkipSSEEmit {
		_ = workflow.ExecuteActivity(h.EmitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: h.WorkflowID,
			EventType:  activities.StreamEventWorkflowResumed,
			AgentID:    h.AgentID,
			Message:    activities.MsgWorkflowResumed(req.Reason),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)
	}

	// Propagate resume to all child workflows
	// 把恢复传播给所有子 workflow
	h.propagateSignalToChildren(ctx, SignalResume, req)
}

func (h *SignalHandler) handleCancel(ctx workflow.Context, req CancelRequest) {
	h.State.IsCancelled = true
	h.State.CancelReason = req.Reason
	h.State.CancelledBy = req.RequestedBy

	// Only emit SSE event if not suppressed (child workflows skip to avoid duplicates)
	// 仅在未被抑制时发送 SSE event（子 workflow 跳过以避免重复）
	if !h.SkipSSEEmit {
		_ = workflow.ExecuteActivity(h.EmitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: h.WorkflowID,
			EventType:  activities.StreamEventWorkflowCancelling,
			AgentID:    h.AgentID,
			Message:    activities.MsgWorkflowCancelling(req.Reason),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)
	}

	// Propagate cancel to all child workflows
	// 把取消传播给所有子 workflow
	h.propagateSignalToChildren(ctx, SignalCancel, req)
}

// propagateSignalToChildren sends signal to all registered child workflows
// propagateSignalToChildren 向所有已注册的子 workflow 发送 signal
func (h *SignalHandler) propagateSignalToChildren(ctx workflow.Context, signalName string, payload any) {
	if len(h.childWorkflowIDs) == 0 {
		return
	}

	// Copy slice to avoid issues if modified during iteration
	// 复制 slice，避免迭代过程中被修改引发问题
	// [SG2:orch2.control.child-slice-copy] 先复制再广播，不是因为并发写：workflow 是单协程协作式调度，同一时刻只有一段代码在跑。
	// 真正的原因是下面的 future.Get 会让出执行权，这段时间别的协程可能调 UnregisterChildWorkflow（子流程刚结束），直接 range 原切片就会漏发或重复发给某个子流程。
	// 所以这里一把锁都没有：安全性靠「只在让出点之间改数据」这条约定，代价是每个跨让出点的遍历都得自己先复制。
	children := make([]string, len(h.childWorkflowIDs))
	copy(children, h.childWorkflowIDs)

	// Send signals in parallel to avoid sequential blocking
	// 并行发送 signal，避免串行阻塞
	futures := make([]workflow.Future, 0, len(children))
	for _, childID := range children {
		future := workflow.SignalExternalWorkflow(ctx, childID, "", signalName, payload)
		futures = append(futures, future)
	}

	// Wait for all signals to complete (in parallel, not sequential)
	// 等待所有 signal 完成（并行，而非串行）
	for _, future := range futures {
		_ = future.Get(ctx, nil) // Ignore errors - child may have completed 注：忽略错误 —— 子 workflow 可能已结束
	}
}

// CheckPausePoint blocks if paused, returns error if cancelled
// CheckPausePoint 在暂停时阻塞，被取消时返回错误
func (h *SignalHandler) CheckPausePoint(ctx workflow.Context, checkpoint string) error {
	if h.State == nil {
		return nil
	}

	// Yield to ensure pending signals are processed before checking state
	// 先让出执行权，确保检查状态前待处理的 signal 已被处理
	// This prevents race where signal is received but not yet processed
	// 避免「signal 已收到但尚未处理」的竞态
	// [SG2:control.checkpoint-yield] 读状态前先让出一次调度：信号可能已经进通道，但处理协程还没跑，此时读会判定「未暂停」，任务再跑一轮。
	// SDK v1.31.0 的 NewTimerWithOptions 在 d<=0 时直接完成 Future，不建定时器、不写历史事件；这里付的代价只是一次让出，不是历史变长。
	// [SG2:cross.pause-yield] 这一行不是空操作：信号可能已经进了通道，但处理协程还没被调度，此时直接读 IsPaused 会读到旧值，任务又多跑一轮。
	// 让出一次调度，待处理的信号先执行，再读状态就是新的；代价只是历史里多一条定时器事件。检查点只存在于 activity 之间，所以暂停仍要等当前这次调用结束。
	_ = workflow.Sleep(ctx, 0)

	if h.State.IsCancelled {
		// Always emit WORKFLOW_CANCELLED - child workflows should emit this because
		// parent can't know when child actually stops at a checkpoint
		// 子 workflow 必须自己发 WORKFLOW_CANCELLED，因为父 workflow 无法知道子 workflow 究竟在哪个检查点停下。
		_ = workflow.ExecuteActivity(h.EmitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: h.WorkflowID,
			EventType:  activities.StreamEventWorkflowCancelled,
			AgentID:    h.AgentID,
			Message:    activities.MsgWorkflowCancelled(h.State.CancelReason),
			Timestamp:  workflow.Now(ctx),
			Payload:    map[string]any{"checkpoint": checkpoint},
		}).Get(ctx, nil)
		// Return Temporal's CanceledError so workflow status is CANCELLED not FAILED
		// 返回 Temporal 的 CanceledError，使 workflow 状态为 CANCELLED 而非 FAILED。
		// [SG2:ch.handler.003] 取消要返回带类型的取消错误，而不是随便一个 error：Temporal 据此把执行记成已取消，而不是失败。
		// 平时容易直接返回一句普通错误，结果是用户的主动取消被算进失败率、触发告警，还可能被上层按失败重试一次。
		// 这里用 SDK 的取消错误构造器，状态语义正确，重试策略也不会把它当成可重试故障。
		return temporal.NewCanceledError(fmt.Sprintf("workflow cancelled: %s", h.State.CancelReason))
	}

	if h.State.IsPaused {
		// Always emit WORKFLOW_PAUSED - child workflows should emit this because
		// parent can't know when child actually blocks at a checkpoint
		// 子 workflow 必须自己发 WORKFLOW_PAUSED，因为父 workflow 无法知道子 workflow 究竟在哪个检查点阻塞。
		_ = workflow.ExecuteActivity(h.EmitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: h.WorkflowID,
			EventType:  activities.StreamEventWorkflowPaused,
			AgentID:    h.AgentID,
			Message:    activities.MsgWorkflowPaused(),
			Timestamp:  workflow.Now(ctx),
			Payload:    map[string]any{"checkpoint": checkpoint},
		}).Get(ctx, nil)

		// Block until resumed or cancelled using Await (no polling, single history event)
		// 用 Await 阻塞等待恢复或取消：无轮询，只产生一个历史 event。
		// [SG2:ch.handler.004] 暂停用 Await 表达，而不是循环 sleep：条件满足即返回，期间不产生事件、不消耗调度。
		// 判据是「已恢复或已取消」，由信号处理器改内存状态触发；条件是纯内存的，重放时状态由历史重建，照样成立。
		// 对照轮询写法：每秒醒一次，一小时就是几千条定时器事件，先撞上历史上限，重放也慢一个量级。
		_ = workflow.Await(ctx, func() bool {
			return !h.State.IsPaused || h.State.IsCancelled
		})

		if h.State.IsCancelled {
			// Always emit WORKFLOW_CANCELLED when cancelled while paused
			// 暂停期间被取消时始终发送 WORKFLOW_CANCELLED
			_ = workflow.ExecuteActivity(h.EmitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
				WorkflowID: h.WorkflowID,
				EventType:  activities.StreamEventWorkflowCancelled,
				AgentID:    h.AgentID,
				Message:    activities.MsgWorkflowCancelled(h.State.CancelReason),
				Timestamp:  workflow.Now(ctx),
				Payload:    map[string]any{"checkpoint": checkpoint, "was_paused": true},
			}).Get(ctx, nil)
			// Return Temporal's CanceledError so workflow status is CANCELLED not FAILED
			// 同上：返回 CanceledError，避免被记为 FAILED。
			return temporal.NewCanceledError(fmt.Sprintf("workflow cancelled while paused: %s", h.State.CancelReason))
		}
	}

	return nil
}

// IsCancelled returns true if the workflow has been cancelled
// IsCancelled 在 workflow 已被取消时返回 true
func (h *SignalHandler) IsCancelled() bool {
	return h.State != nil && h.State.IsCancelled
}

// IsPaused returns true if the workflow is paused
// IsPaused 在 workflow 处于暂停状态时返回 true
func (h *SignalHandler) IsPaused() bool {
	return h.State != nil && h.State.IsPaused
}

// EmitCancelledIfNeeded emits the workflow.cancelled SSE event if the workflow was cancelled.
// Call this before returning from the workflow when not using CheckPausePoint.
// This ensures the frontend receives the workflow.cancelled event even if no checkpoint was reached.
// 未使用 CheckPausePoint 时，返回前调用此函数，确保前端即使没走到检查点也能收到 workflow.cancelled event。
func (h *SignalHandler) EmitCancelledIfNeeded(ctx workflow.Context, reason string) {
	if h.State == nil || !h.State.IsCancelled || h.SkipSSEEmit {
		return
	}

	cancelReason := h.State.CancelReason
	if cancelReason == "" {
		cancelReason = reason
	}

	_ = workflow.ExecuteActivity(h.EmitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: h.WorkflowID,
		EventType:  activities.StreamEventWorkflowCancelled,
		AgentID:    h.AgentID,
		Message:    activities.MsgWorkflowCancelled(cancelReason),
		Timestamp:  workflow.Now(ctx),
		Payload:    map[string]any{"reason": cancelReason, "at_return": true},
	}).Get(ctx, nil)
}
