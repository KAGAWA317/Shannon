package activities

import (
	"context"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/streaming"
	"go.temporal.io/sdk/activity"
)

// StreamEventType is a minimal set of event types for streaming_v1
// StreamEventType 是 streaming_v1 的最小 event 类型集合
type StreamEventType string

const (
	/*
		[CH06][导读] 这里只是事件名的字符串常量表，唯一的逻辑是 EmitTaskUpdate 转发一次——而且它是被 Temporal 按名字字符串调起来的，改函数名编译不报错。
		 1. 角色：Go 侧词汇表加统一发事件出口。常量不是枚举、没有 iota，拼错的类型名一路畅通到 Redis 和 DB；EmitTaskUpdate 写一条 Activity 日志再交给 Publish，然后永远成功，调用方无从判断送达与否。
		 2. 必看：EmitTaskUpdate（日志与 Redis 是两条平行通道，谁也不影响 Activity 结果，这是「事件不可信」的根源）、StreamEventStreamEnd（SSE 侧收到就关流，唯一有硬副作用的类型）、StreamEventLLMPartial（唯一被显式排除落库的高频类型）。
		 3. 可跳过：从 StreamEventTeamRecruited 到 StreamEventBudgetThreshold 的扩展类型，再从 StreamEventToolInvoked 到 StreamEventLeadToolCall 的 UX 组，两段都可整段跳过——它们行为完全一致，都落库、都不进通知流、都原样透给前端，需要时回来查拼写即可。
		 4. 上下游：上游 workflows/orchestrator_router.go 按名字 ExecuteActivity("EmitTaskUpdate") → 本文件 → 下游 streaming/manager.go::Publish。
	*/
	StreamEventWorkflowStarted   StreamEventType = "WORKFLOW_STARTED"
	StreamEventWorkflowCompleted StreamEventType = "WORKFLOW_COMPLETED"
	StreamEventAgentStarted      StreamEventType = "AGENT_STARTED"
	StreamEventAgentCompleted    StreamEventType = "AGENT_COMPLETED"
	StreamEventErrorOccurred     StreamEventType = "ERROR_OCCURRED"
	StreamEventMessageSent       StreamEventType = "MESSAGE_SENT"
	StreamEventMessageReceived   StreamEventType = "MESSAGE_RECEIVED"
	StreamEventWorkspaceUpdated  StreamEventType = "WORKSPACE_UPDATED"
	StreamEventTaskListUpdated   StreamEventType = "TASKLIST_UPDATED"
	// Extended types (emitted when corresponding gates are enabled)
	// 扩展 event 类型（对应 gate 打开时才会发出）。
	StreamEventTeamRecruited       StreamEventType = "TEAM_RECRUITED"
	StreamEventTeamRetired         StreamEventType = "TEAM_RETIRED"
	StreamEventRoleAssigned        StreamEventType = "ROLE_ASSIGNED"
	StreamEventDelegation          StreamEventType = "DELEGATION"
	StreamEventDependencySatisfied StreamEventType = "DEPENDENCY_SATISFIED"
	StreamEventBudgetThreshold     StreamEventType = "BUDGET_THRESHOLD"

	// Human-readable UX events
	// 人类可读的 UX event
	StreamEventToolInvoked    StreamEventType = "TOOL_INVOKED"    // Tool usage with details in message 注：tool 调用，细节放在 message 中
	StreamEventAgentThinking  StreamEventType = "AGENT_THINKING"  // Planning/reasoning phases 注：规划/推理阶段
	StreamEventTeamStatus     StreamEventType = "TEAM_STATUS"     // Multi-agent coordination updates 注：多 agent 协作更新
	StreamEventProgress       StreamEventType = "PROGRESS"        // Step completion updates 注：步骤完成更新
	StreamEventDataProcessing StreamEventType = "DATA_PROCESSING" // Processing/analyzing data 注：处理/分析数据
	StreamEventWaiting        StreamEventType = "WAITING"         // Waiting for resources/responses 注：等待资源/响应
	StreamEventErrorRecovery  StreamEventType = "ERROR_RECOVERY"  // Handling and recovering from errors 注：处理并从错误中恢复
	StreamEventWarning        StreamEventType = "WARNING"         // Non-fatal warnings that user should be aware of 注：用户需要知晓的非致命警告
	StreamEventHITLResponse   StreamEventType = "HITL_RESPONSE"   // Lead's response to human input during swarm execution 注：swarm 执行期间 lead 对人类输入的响应
	StreamEventLeadDecision   StreamEventType = "LEAD_DECISION"   // Lead agent made a planning/coordination decision 注：lead agent 做出规划/协调决策
	StreamEventLeadToolCall   StreamEventType = "LEAD_TOOL_CALL"  // Lead executing a tool directly 注：lead 直接执行 tool

	// LLM events (uniform across workflows)
	// LLM event（各 workflow 统一）
	StreamEventLLMPrompt  StreamEventType = "LLM_PROMPT"  // Sanitized prompt 注：已清洗的 prompt
	StreamEventLLMPartial StreamEventType = "LLM_PARTIAL" // Incremental output chunk 注：增量输出片段
	StreamEventLLMOutput  StreamEventType = "LLM_OUTPUT"  // Final output for a step 注：单步的最终输出
	StreamEventToolObs    StreamEventType = "TOOL_OBSERVATION"

	// Browser screenshot persistence
	// 浏览器截图持久化
	StreamEventScreenshotSaved StreamEventType = "SCREENSHOT_SAVED"

	// Stream lifecycle
	// stream 生命周期
	/*
		[CH06][跳过] 四十多个常量的具体拼写不必背，用到时回来查即可；只有几个关键的要记住。
		 1. 值得记的：WORKFLOW_COMPLETED 与 WORKFLOW_FAILED（唯一会触发通知流）、STREAM_END（SSE 的收尾信号）、LLM_PARTIAL（唯一被显式排除落库的高频事件）。
		 2. 其余的（TEAM 系列、ROLE 系列、PROGRESS、WARNING 等）都走未列出即落库的默认分支，行为一致，读的时候可以整片略过。
	*/
	StreamEventStreamEnd StreamEventType = "STREAM_END" // Explicit end-of-stream signal 注：显式的流结束信号。

	// Human approval
	// 人工审批
	StreamEventApprovalRequested StreamEventType = "APPROVAL_REQUESTED"
	StreamEventApprovalDecision  StreamEventType = "APPROVAL_DECISION"

	// HITL Research Review
	// HITL 研究评审
	StreamEventResearchPlanReady    StreamEventType = "RESEARCH_PLAN_READY"
	StreamEventResearchPlanUpdated  StreamEventType = "RESEARCH_PLAN_UPDATED"
	StreamEventResearchPlanApproved StreamEventType = "RESEARCH_PLAN_APPROVED"
	StreamEventReviewUserFeedback   StreamEventType = "REVIEW_USER_FEEDBACK"

	// Workflow control (pause/resume/cancel)
	// workflow 控制：PAUSING/CANCELLING 只表示收到信号，PAUSED/CANCELLED 才表示在 checkpoint 处真正生效。
	StreamEventWorkflowPausing    StreamEventType = "WORKFLOW_PAUSING"    // Pause signal received 注：收到暂停信号
	StreamEventWorkflowPaused     StreamEventType = "WORKFLOW_PAUSED"     // Actually blocked at checkpoint 注：已在 checkpoint 处真正阻塞
	StreamEventWorkflowResumed    StreamEventType = "WORKFLOW_RESUMED"    // Unblocked after pause 注：暂停后解除阻塞
	StreamEventWorkflowCancelling StreamEventType = "WORKFLOW_CANCELLING" // Cancel signal received 注：收到取消信号
	StreamEventWorkflowCancelled  StreamEventType = "WORKFLOW_CANCELLED"  // Cancelled at checkpoint 注：已在 checkpoint 处取消
)

// EmitTaskUpdateInput carries minimal event data for streaming_v1
// EmitTaskUpdateInput 承载 streaming_v1 所需的最小 event 数据
type EmitTaskUpdateInput struct {
	WorkflowID string          `json:"workflow_id"`
	EventType  StreamEventType `json:"event_type"`
	AgentID    string          `json:"agent_id,omitempty"`
	Message    string          `json:"message,omitempty"`
	Timestamp  time.Time       `json:"timestamp"`
	Payload    map[string]any  `json:"payload,omitempty"`
}

// EmitTaskUpdate logs a minimal deterministic event. In future it can publish to a stream.
// EmitTaskUpdate 记录一个最小的确定性 event；将来可以改为发布到 stream。
func EmitTaskUpdate(ctx context.Context, in EmitTaskUpdateInput) error {
	logger := activity.GetLogger(ctx)
	logger.Info("streaming_v1 event",
		"workflow_id", in.WorkflowID,
		"type", string(in.EventType),
		"agent_id", in.AgentID,
		"message", in.Message,
		"ts", in.Timestamp,
	)
	// Publish to in-process stream manager (best-effort)
	// 发布到进程内 stream manager（best-effort）。
	/*
		[CH06][★核心] EmitTaskUpdate 只做三件事：写一条 Activity 日志、把同一个结构体交给 Publish、无条件返回 nil。
		 1. 责任边界：它不判断类型是否合法（字符串随便拼）、不检查 workflow 是否存在、不处理 Publish 的任何失败——因为 Publish 本身也不返回错误。
		 2. 语义后果：调用方无法知道事件是否送达；它永不返回错误，所以 Temporal 不会因事件发送失败而重试，这条事件也不参与 workflow 的成败判定。重复只可能来自上层逻辑再次调用，那时 seq 已经变了，唯一索引挡不住。
		 3. 与日志的关系：logger.Info 和 Publish 是两条平行通道，一条进 stdout 与采集端，一条进 Redis；两者内容高度重叠，但保留期、查询方式、消费者完全不同——排障时要同时看两边。
		 4. 设计动机：Activity 的返回值参与 workflow 状态机，一旦让事件发送失败影响返回值，Redis 抖动就会变成 workflow 失败；作者选择了可用性优先，代价是事件不可信。
	*/
	streaming.Get().Publish(in.WorkflowID, streaming.Event{
		WorkflowID: in.WorkflowID,
		Type:       string(in.EventType),
		AgentID:    in.AgentID,
		Message:    in.Message,
		Payload:    in.Payload,
		Timestamp:  in.Timestamp,
	})
	/*
		[CH06][→下一站] EmitTaskUpdate 到此结束：一条日志、一次 Publish、一个 nil；事件有没有进 Redis，它不关心。
		 1. 这也是 Activity 层与事件层的边界：Activity 的成败由 Temporal 记，事件的成败只由日志记，两者从不互相对账。
		 2. 下一站：go/orchestrator/cmd/gateway/internal/proxy/streaming.go —— 事件写进 Redis 后，最后一段路是网关上的 SSE 代理：改路径、摘凭证、把 flush 拉到最急。
	*/
	return nil
}
