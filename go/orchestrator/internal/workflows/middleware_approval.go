package workflows

// [SG2:go6.approval.two-phase] 等人分两段：先 ExecuteActivity(RequestApprovalActivity) 把审批单建出来（StartToCloseTimeout 10min，失败直接 return err），再在 workflow 里同时等答复与超时。
// 建单成功后发 APPROVAL_REQUESTED 事件，Get(ctx, nil) 把错误丢掉：事件没发出去也照常等，排查时不能假设事件流里一定有这条。
// 两段不能合并：建单是可重试的 activity，答复只能由 workflow 协程收信号，把等待写进 activity 就收不到 SignalWorkflow。
import (
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
)

// CheckApprovalPolicy evaluates whether human approval is required based on
// decomposition results and simple policy defaults.
// CheckApprovalPolicy 依据分解结果与简单 policy 默认值，
// 判断是否需要人工审批。
func CheckApprovalPolicy(_ workflow.Context, input TaskInput, decomp activities.DecompositionResult) (bool, string) {
	// [SG2:go6.approval.gate-scope] 这道闸门只回答「整个任务要不要叫人」：CheckApprovalPolicy 现构造默认策略交给 CheckApprovalPolicyWith，判据是 decomp.ComplexityScore 与各子任务 SuggestedTools 的汇总。
	// 判据里没有运行时真实调用——模型在分解之后换一个工具，这条判据看不见，拦单次调用得靠工具层策略。
	// 汇总为空时不写 tools_to_use 键，EvaluateApprovalPolicy 的工具判据静默失效，只剩复杂度一条在起作用。
	policy := activities.ApprovalPolicy{
		ComplexityThreshold: 0.8,
		TokenBudgetExceeded: false,
		RequireForTools:     []string{"file_system", "code_execution"},
	}
	// [SG2:go6.approval.default-policy] 默认策略写死两处：ComplexityThreshold 0.8 与 RequireForTools{file_system, code_execution}，每次调用现构造，不落库也不可配——调阈值必须发版。
	// 求值在 EvaluateApprovalPolicy：复杂度用 >= 比较，命中即返回 true 和理由串，理由原样进审批单给人看，改文案等于改审批人读到的依据。
	// TokenBudgetExceeded 在该调用点固定 false，token 那条判据在本路径上永不触发。
	return CheckApprovalPolicyWith(policy, input, decomp)
}

// CheckApprovalPolicyWith evaluates approval against a provided policy
// CheckApprovalPolicyWith 按传入的 policy 评估审批
func CheckApprovalPolicyWith(policy activities.ApprovalPolicy, input TaskInput, decomp activities.DecompositionResult) (bool, string) {

	ctx := map[string]any{
		"complexity_score": decomp.ComplexityScore,
		"query":            input.Query,
	}
	// Aggregate suggested tools (best-effort)
	// 从各 subtask 汇总 suggested tools，仅用于策略评估，缺失不影响主流程。
	tools := []string{}
	for _, st := range decomp.Subtasks {
		if len(st.SuggestedTools) > 0 {
			tools = append(tools, st.SuggestedTools...)
		}
	}
	if len(tools) > 0 {
		ctx["tools_to_use"] = tools
	}

	return activities.EvaluateApprovalPolicy(policy, ctx)
}

// RequestAndWaitApproval requests approval and waits on a signal until the
// timeout is reached. Returns the final approval result.
// RequestAndWaitApproval 请求审批并等待 signal，直到
// 超时；返回最终审批结果。
func RequestAndWaitApproval(ctx workflow.Context, input TaskInput, reason string) (*activities.HumanApprovalResult, error) {
	// [SG2:go6.approval.second-gate] 同一条提交路径上的第二道闸门判的是「这一轮 agent 允不允许跑」：入参换成 PolicyInput（session/user/agent/query/mode/token_budget），出参 Decision{Allow,Reason}，与人批那道互不替代。
	// 拒绝不是异常：Evaluate 返回 Allow=false 且 err=nil，重试一万次结论不变；调用方把它翻成 Success:false 后继续下一轮，dry-run 模式下更只记一条 would_deny 指标、执行照常。
	// 两处调用点都在执行侧（activities/agent.go 与 authorization.go），workflow 层看不到这次判定，所以别指望人批闸门能替它兜住工具级越权。
	logger := workflow.GetLogger(ctx)

	// Request approval via activity with timeout
	// 通过 activity 请求审批，带超时
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute, // Activity timeout for request 注：请求审批的 activity 超时
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	var approval activities.HumanApprovalResult
	err := workflow.ExecuteActivity(ctx, constants.RequestApprovalActivity, activities.HumanApprovalInput{
		SessionID:      input.SessionID,
		WorkflowID:     workflow.GetInfo(ctx).WorkflowExecution.ID,
		RunID:          workflow.GetInfo(ctx).WorkflowExecution.RunID,
		Query:          input.Query,
		Context:        input.Context,
		ProposedAction: "execute_decomposition_plan",
		Reason:         reason,
		Metadata:       map[string]any{"subtasks": len(input.History)},
	}).Get(ctx, &approval)
	if err != nil {
		return nil, err
	}

	// Emit APPROVAL_REQUESTED event via activity
	// 通过 activity 发出 APPROVAL_REQUESTED 事件
	_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
		EventType:  activities.StreamEventApprovalRequested,
		AgentID:    "orchestrator",
		Message:    activities.MsgApprovalRequested(reason, approval.ApprovalID),
		Timestamp:  workflow.Now(ctx),
	}).Get(ctx, nil)

	logger.Info("Waiting for human approval", "approval_id", approval.ApprovalID)

	// Await either signal or timeout
	// selector 同时等审批信号与 timer，谁先到用谁；timeout 按拒绝处理。
	// [SG2:go6.approval.signal-address] 信号名由审批单号拼出：sigName = "human-approval-" + approval.ApprovalID，外部拿同一个单号调 SignalWorkflow 才能把答复送回这个 workflow。
	// 单号来自建单活动的返回而非本地生成；建单失败（10min 超时或活动报错）直接 return err，根本走不到等待。
	// 名字错一位，本实例的信号通道就收不到，只能等满窗口由定时器收场，表现为「批了也没生效」。
	sigName := "human-approval-" + approval.ApprovalID
	ch := workflow.GetSignalChannel(ctx, sigName)
	// [SG2:go6.approval.selector-race] 两路同时挂上 Selector：AddReceive(ch) 收答复、AddFuture(timer) 收到期，sel.Select(ctx) 谁先就绪用谁。
	// 只挂信号：没人点审批就永久挂起，只剩 Temporal 执行超时这一道；只挂定时器：点得再快也不会被读走。
	// 结果只活在这段函数的内存里，重放由历史中的信号事件或定时器事件还原，不会再问一次人。
	sel := workflow.NewSelector(ctx)

	timeout := 60 * time.Minute // Default to 1 hour 注：默认 1 小时
	if input.ApprovalTimeout > 0 {
		timeout = time.Duration(input.ApprovalTimeout) * time.Second
	}
	// [SG2:go6.approval.durable-timer] workflow.NewTimer 不是本地 sleep：到期时刻在第一次执行时就写进事件历史，重放按记录走，worker 重启与时钟漂移都不改它。
	// 缺省 60min，input.ApprovalTimeout > 0 时按秒覆盖；这与建单活动那 10min 是两个窗口，别把两者当成同一个超时。
	// 代价是每个定时器占一条历史事件，所以这里只做一次性到期、不写轮询。
	timer := workflow.NewTimer(ctx, timeout)

	var result activities.HumanApprovalResult
	var timedOut bool

	sel.AddReceive(ch, func(c workflow.ReceiveChannel, more bool) {
		c.Receive(ctx, &result)
	})
	sel.AddFuture(timer, func(f workflow.Future) {
		// [SG2:go6.approval.timeout-deny] 超时按拒绝落地而不是抛错：timer 分支填 Approved=false、Feedback="approval timeout"，Select 之后照常 return &result, nil。
		// 语义是「人没同意」不是「系统坏了」；写成超时即 error 会把没人审批记成系统故障，报警、重试、失败率一起涨。
		// 决策事件按 result.Approved 记 denied/approved，超时因此记 denied；下游分不出超时与明确拒绝，只能读 Feedback。
		timedOut = true
		result = activities.HumanApprovalResult{Approved: false, Feedback: "approval timeout"}
	})
	sel.Select(ctx)

	if timedOut {
		logger.Warn("Approval timed out", "approval_id", approval.ApprovalID)
	}
	// Emit APPROVAL_DECISION event
	// 发出 APPROVAL_DECISION 事件
	decision := "denied"
	if result.Approved {
		decision = "approved"
	}
	_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
		EventType:  activities.StreamEventApprovalDecision,
		AgentID:    "orchestrator",
		Message:    activities.MsgApprovalProcessed(decision),
		Timestamp:  workflow.Now(ctx),
	}).Get(ctx, nil)
	return &result, nil
}
