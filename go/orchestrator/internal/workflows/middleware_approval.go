/*
[CH21][导读] 这个文件是「等人」的标准写法：先发一个活动去把审批单建出来，再在 workflow 里同时等答复和超时。
 1. 角色：任务级的人工闸门，调用方在分解完成后问一次「要不要人批」，需要就阻塞在这里等。
 2. 必看：信号名怎么拼、Selector 怎么让两路只生效一个、超时为什么按拒绝处理。
 3. 可跳过：开头的策略评估，判据是写死的复杂度阈值与两个高危工具名。
 4. 上下游：上游是路由或策略 workflow 的审批判断；下游是审批活动与前端控制接口。
*/
package workflows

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
/*
[CH32][导读] 这个文件是审批的前半段：先判断这次任务要不要叫人，再在下一个函数里等人答复。
 1. 必看主干：CheckApprovalPolicy 的默认策略、CheckApprovalPolicyWith 的求值、RequestAndWaitApproval 的等待（ch21 已详述等待部分）。
 2. 可直接跳过：策略结构体的字段与信号名的拼接细节。
 3. 上游是 orchestrator 提交任务时的路由，下游是 activities 建审批单、gateway 推给客户端。
 4. 本章的看点只有一个：这道闸门判的是整个任务，判不了某一次工具调用。
*/
func CheckApprovalPolicy(_ workflow.Context, input TaskInput, decomp activities.DecompositionResult) (bool, string) {
	/*
		[CH21][跳过] 此处到 RequestAndWaitApproval 之前是审批策略评估，阅读时直接跳过。
		 1. 它只回答「这次要不要叫人」：复杂度阈值与两个高危工具名，都是写死的默认值。
		 2. 结论：跳过它不影响理解等待逻辑，真正决定体验的是下面信号与定时器怎么赛跑。
	*/
	/*
		[CH32][★核心] 默认策略是写死的两个判据：复杂度超过零点八，或者命中两个高危工具名。
		 1. 职责：在任务开工前给出一个「要不要人批」的布尔值和一个理由字符串，理由会原样显示给审批人。
		 2. 收益：高危工具名只在这里出现一次，改动面小；复杂度来自分解结果，不需要额外调用。
		 3. 状态：策略是每次调用现构造的局部值，不落库、不可配；重启不影响，但也没法不发版就调整。
		 4. 关键局限：判据里的工具是分解阶段建议的工具名，不是运行时真实调用；模型后来换一个工具，这条判据管不到。
	*/
	policy := activities.ApprovalPolicy{
		ComplexityThreshold: 0.8,
		TokenBudgetExceeded: false,
		RequireForTools:     []string{"file_system", "code_execution"},
	}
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
/*
[CH32][→下一站] 判完「要不要叫人」，同一条提交路径上还有第二道闸门。
 下一站：go/orchestrator/internal/policy/engine.go :: Evaluate | 跨边界字段变化：任务级的「要不要人批」→ 任务级的「允不允许跑」，输入换成 PolicyInput（session/user/agent/query/mode/预算），输出 Decision{Allow,Reason}，被拒时 error 为空。
*/
func RequestAndWaitApproval(ctx workflow.Context, input TaskInput, reason string) (*activities.HumanApprovalResult, error) {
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
	/*
		[CH21][→下一站] 信号名由审批单号拼出来，这是跨进程握手的地址：外部系统必须拿着同一个单号，才能把答复送回这个 workflow。
		 1. 带过去的是单号与等待窗口；回来的是一份通过或拒绝的决定，以及由谁批的。
		 2. 下一站：go/orchestrator/internal/activities/human_intervention.go :: RequestApproval | 跨边界字段变化：HumanApprovalInput{WorkflowID, RunID, Query, Reason} → 审批单落库并对外广播，答复经 Temporal SignalWorkflow("human-approval-<id>") 回来。
	*/
	sigName := "human-approval-" + approval.ApprovalID
	ch := workflow.GetSignalChannel(ctx, sigName)
	/*
		[CH21][★核心] 等一个可能永远不来的外部事件，唯一稳妥的写法是把「信号」和「定时器」一起交给 Selector，谁先到用谁。
		 1. 只等信号：没人点审批，workflow 永久挂起，只剩 Temporal 的执行超时兜底；只等定时器：点得再快也不会被处理。两路并存才既响应又收敛。
		 2. 收益是等待期间不占 worker：阻塞的是一个 workflow 协程，进程照常调度别的任务，这与在 activity 里 sleep 抢活动槽位是两回事。
		 3. 状态归属：结果只活在这段函数的内存里，重放时由历史里的信号事件或定时器事件还原，不会再去问一次人。
	*/
	sel := workflow.NewSelector(ctx)

	timeout := 60 * time.Minute // Default to 1 hour 注：默认 1 小时
	if input.ApprovalTimeout > 0 {
		timeout = time.Duration(input.ApprovalTimeout) * time.Second
	}
	/*
		[CH21][★核心] 定时器不是本地 sleep：它会在事件历史里落一条到期事件，重放时按记录走，不会重新计时。
		 1. 这决定了超时语义是确定的：worker 重启、机器时钟漂移都不改变「什么时候到期」，到期时刻在第一次执行时就钉死了。
		 2. 反过来说，用本地时钟或 time.After 做等待，重放会重新开始倒计时，同一个 workflow 两次运行的判定可能不同——这是最隐蔽的不确定性来源。
		 3. 代价：每个定时器占一条历史事件，所以这里只做「一次性到期」，不写每秒轮询；轮询式等待会迅速把历史撑爆。
	*/
	timer := workflow.NewTimer(ctx, timeout)

	var result activities.HumanApprovalResult
	var timedOut bool

	sel.AddReceive(ch, func(c workflow.ReceiveChannel, more bool) {
		c.Receive(ctx, &result)
	})
	/*
		[CH21][!避坑] 超时了怎么办，是这段代码最值得学的一个决定：按「拒绝」处理，而不是抛错。
		 1. 平时容易写成超时即返回 error，于是「没人审批」被记成系统故障，报警、重试、失败率全都跟着涨。
		 2. 这里把结果填成未通过加一句原因，流程继续走拒绝分支，语义是「人没同意」，不是「系统坏了」。
		 3. 避开的是把业务沉默混进故障统计；代价是超时与明确拒绝在下游看起来一样，只能靠反馈文本区分。
	*/
	sel.AddFuture(timer, func(f workflow.Future) {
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
