package scheduled

import (
	"context"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/daemon"
	"go.temporal.io/sdk/activity"
	"go.uber.org/zap"
)

// SignalDaemonReply is the Temporal signal name used to deliver daemon replies
// back to the waiting ScheduledTaskWorkflow.
// SignalDaemonReply 是 Temporal signal 名，用于把 daemon 的回复投递给等待中的 ScheduledTaskWorkflow。
/*
[CH30][→下一站] 任务进了 Stream 之后，工作流就地等一个信号，不再持有任何执行资源。
 下一站：go/orchestrator/internal/workflows/scheduled/scheduled_task_workflow.go :: Selector | 跨边界字段变化：回复以信号送回，载荷是渠道、线程、正文、格式四项。
*/
const SignalDaemonReply = "daemon-reply-v1"

// DaemonReplyTimeout is how long the workflow waits for a daemon reply before
// recording failure if no daemon responds.
// DaemonReplyTimeout 是 workflow 等待 daemon 回复的时长，超过且没有 daemon 响应就记录失败。
const DaemonReplyTimeout = 10 * time.Minute

// DaemonDispatchInput is the input for the DaemonDispatchActivity.
// DaemonDispatchInput 是 DaemonDispatchActivity 的入参。
type DaemonDispatchInput struct {
	TenantID      string
	UserID        string
	TaskQuery     string
	AgentName     string
	WorkflowID    string // Temporal workflow ID for signal routing 注：用于 signal 路由的 Temporal workflow ID
	WorkflowRunID string // Temporal run ID for signal routing 注：用于 signal 路由的 Temporal run ID
}

// DaemonDispatchResult is the output of the DaemonDispatchActivity.
// DaemonDispatchResult 是 DaemonDispatchActivity 的出参。
type DaemonDispatchResult struct {
	Dispatched bool
	Error      string
}

// DaemonActivities holds shared state (the Hub) for daemon-related activities.
// DaemonActivities 持有 daemon 相关 activity 的共享状态（即 Hub）。
type DaemonActivities struct {
	hub *daemon.Hub
}

// NewDaemonActivities creates a DaemonActivities with access to the Hub.
// NewDaemonActivities 创建一个可访问 Hub 的 DaemonActivities。
func NewDaemonActivities(hub *daemon.Hub) *DaemonActivities {
	return &DaemonActivities{hub: hub}
}

// DaemonDispatchActivity publishes a task to the Daemon Hub.
// This is a fast activity (<1s) — it does not wait for the daemon response.
// The workflow uses a Temporal signal (SignalDaemonReply) to receive the reply.
// 这是快速 activity（<1s），不等待 daemon response；workflow 通过 SignalDaemonReply 信号接收回复。
/*
[CH30][导读] 编排侧的最后一个动作：把任务塞进 Stream 就返回，不等结果。
 1. 必看主干：一个活动函数，构造载荷与元数据后发布。
 2. 可直接跳过：入参出参结构体，字段与 Stream 里的请求一一对应。
 3. 上游是定时任务工作流，下游是桥的写入方法。
 4. 关键约定：这个活动必须快，等待结果的责任在工作流，不在这里。
*/
func (da *DaemonActivities) DaemonDispatchActivity(ctx context.Context, input DaemonDispatchInput) (DaemonDispatchResult, error) {
	logger := activity.GetLogger(ctx)

	/*
		[CH30][!避坑] 依赖没配好时返回业务失败，而不是抛错误。
		 1. 没注入 Hub 时直接返回「未派发加原因」，活动本身成功结束。
		 2. 如果这里返回错误，Temporal 会按重试策略反复重跑这个注定失败的活动，日志被刷满且要等几分钟才落失败。
		 3. 返回业务失败，工作流立刻记一条失败执行，用户马上能看到原因。
		 4. 判断标准很简单：重试可能成功的用错误，重试也不会变的用结果字段。
	*/
	if da.hub == nil {
		logger.Info("daemon hub not configured, cannot dispatch")
		return DaemonDispatchResult{Dispatched: false, Error: "daemon hub not configured"}, nil
	}

	payload := daemon.MessagePayload{
		Channel:   daemon.ChannelSchedule,
		ThreadID:  input.WorkflowID, // Use workflow ID as thread for sticky routing 注：用 workflow ID 作为 thread，便于粘性路由
		Sender:    "scheduler",
		Text:      input.TaskQuery,
		AgentName: input.AgentName,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}

	meta := daemon.ClaimMetadata{
		ChannelType:   daemon.ChannelSchedule,
		ThreadID:      input.WorkflowID,
		WorkflowID:    input.WorkflowID,
		WorkflowRunID: input.WorkflowRunID,
		Timestamp:     time.Now().UTC().Format(time.RFC3339),
	}

	// Publish to Redis stream — the gateway Hub subscribes and dispatches to local WS connections.
	// This bridges the orchestrator process (no WS connections) and gateway process (has connections).
	// 发布到 Redis stream：gateway 的 Hub 订阅后分发给本地 WS 连接，
	// 从而打通 orchestrator 进程（无 WS 连接）与 gateway 进程（有连接）。
	req := daemon.DispatchRequest{
		TenantID: input.TenantID,
		UserID:   input.UserID,
		Payload:  payload,
		Meta:     meta,
	}
	/*
		[CH30][★核心] 派发和等待被拆成两层，是为了让长任务不占住 Temporal 的活动槽。
		 1. 活动只做一次 Redis 写入就返回，耗时毫秒级；真正的执行可能几十分钟，放在活动里会撞上心跳与超时模型。
		 2. 渠道固定为定时任务，线程 ID 直接用工作流 ID——这样同一张计划表的多次触发天然落在不同线程，粘性路由不会互相串。
		 3. 元数据里带上工作流 ID 与运行 ID，是回复回流的唯一凭据：网关靠它找到该通知哪个执行实例。
		 4. 活动本身可重试，但重试只会重复写 Stream，不会去重；同一条计划被重试两次，daemon 会收到两条一样的任务。
	*/
	err := da.hub.PublishDispatch(ctx, req)
	if err != nil {
		logger.Info("daemon dispatch publish failed",
			zap.String("tenant_id", input.TenantID),
			zap.String("error", err.Error()),
		)
		return DaemonDispatchResult{
			Dispatched: false,
			Error:      err.Error(),
		}, nil
	}

	logger.Info("daemon dispatch published to stream",
		zap.String("tenant_id", input.TenantID),
		zap.String("workflow_id", input.WorkflowID),
	)

	return DaemonDispatchResult{
		Dispatched: true,
	}, nil
}
