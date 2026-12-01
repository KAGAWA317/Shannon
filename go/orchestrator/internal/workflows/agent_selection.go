/*
[CH13][导读] 这是一份「按历史表现挑 agent」的工具函数，全仓只有一个调用点在 supervisor 的逐子任务循环里；它不决定任务走哪条路，只决定这一步由哪个 agent 名字去跑。
 1. 角色：两段式选择——先把候选 agent 的历史成功率与耗时拉回来，再用探索/利用的取舍选一个。
 2. 必看：版本闸门与三处「失败即回落默认」的返回、随机与数据库查询为什么都关在活动里、候选集只有一个时这套算法还剩多少意义。
 3. 可跳过：另一个用上置信区间算法的实现，它与第一份结构完全重复，只换了打分公式。
 4. 上下游：上游是 supervisor 的逐子任务循环；下游是 activities 包的性能查询与打分活动。
*/
package workflows

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
)

// SelectAgentForTask uses performance-based selection (epsilon-greedy or UCB1)
// to choose an agent based on historical performance data.
//
// This is a utility function that can be called when performance-based agent
// selection is needed. Currently not wired into default execution paths.
// 该工具函数当前未接入默认执行路径，需要性能驱动的 agent 选择时可直接调用。
//
// Example usage:
//
//	agentID, err := SelectAgentForTask(ctx, "task-123", []string{"agent-a", "agent-b"}, "agent-a")
/*
[CH13][★核心] 选择被拆成两次活动：一次把历史表现从库里拉回来，一次在活动里决定这次是探索还是利用；workflow 侧只消费一个确定的结果。
 1. 为什么必须拆：随机数与数据库查询都不能出现在 workflow 代码里，否则重放会得到不同的选择；关进活动之后，历史里只留一次结果，重放读回同一份。
 2. 收益是失败面很窄：闸门未开、拉取失败、打分失败，三条路都返回默认 agent，任务不会因为「选不出人」而中断。
 3. 代价是每次选择两次远程调用加两份重试预算——这是买重放确定性的钱，在 Temporal 里省不掉。
 4. 状态：历史表现存在执行流水表里，跨重启有效。
*/
func SelectAgentForTask(
	ctx workflow.Context,
	taskID string,
	availableAgents []string,
	defaultAgent string,
) (string, error) {
	logger := workflow.GetLogger(ctx)

	// Version gate for safe rollout
	// 版本闸门，保障安全上线
	/*
		[CH13][!避坑] 选择逻辑上线时先过版本闸门：老任务的历史里没有这段决策，回放时直接返回默认 agent，不会因为多了一次活动调用而卡死。
		 1. 平时容易踩的雷：给已经在跑的 workflow 加一次活动调用，老历史重放时命令序列对不上，任务变成「非确定性错误」，只能人工终止。
		 2. 这里的做法是：闸门没开就完全不进入新代码路径，连活动选项都不构造，历史里不会多出任何事件。
		 3. 代价是新逻辑对老任务永远不生效——这是有意的：路由与选择的变更只对提交在新版本之后的任务生效。
		 4. 边界：闸门保护的是命令序列而不是数值；调探索率不会破坏重放，因为选择结果已经落在历史里。
	*/
	selectionVersion := workflow.GetVersion(ctx, "agent_selection_v1", workflow.DefaultVersion, 1)
	if selectionVersion < 1 {
		// Use default agent (no selection logic)
		// 使用默认 agent（不启用选择逻辑）
		return defaultAgent, nil
	}

	// Fetch agent performance data
	// 拉取 agent 性能数据
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 2,
		},
	})

	var performances []activities.AgentPerformance
	/*
		[CH13][→下一站] 选择所需的全部输入来自这一次查询：候选 agent 的历史成功率与平均耗时，都从执行流水里现算。
		 1. 这一跳之后 workflow 只知道「谁更合适」，不知道统计口径；想换权重，改的是对端那条聚合查询而不是这里。
		 2. 下一站：go/orchestrator/internal/activities/agent_performance.go :: FetchAgentPerformances | 跨边界字段变化：候选 id 列表与会话范围 → 每个 agent 的成功率、总次数、平均用量与平均耗时，来源是 agent 执行记录的聚合。
	*/
	err := workflow.ExecuteActivity(activityCtx,
		activities.FetchAgentPerformances,
		activities.FetchAgentPerformancesInput{
			AgentIDs:  availableAgents,
			SessionID: "", // Can be scoped to session if needed 注：如需可按 session 限定范围
		}).Get(ctx, &performances)

	if err != nil {
		logger.Warn("Failed to fetch agent performances, using default",
			"task_id", taskID,
			"default_agent", defaultAgent,
			"error", err)
		return defaultAgent, nil
	}

	// Use epsilon-greedy selection (10% exploration)
	// 使用 epsilon-greedy 选择（10% 探索）
	var selectionResult activities.SelectAgentEpsilonGreedyResult
	err = workflow.ExecuteActivity(activityCtx,
		activities.SelectAgentEpsilonGreedy,
		activities.SelectAgentEpsilonGreedyInput{
			Performances:      performances,
			AvailableAgentIDs: availableAgents,
			DefaultAgentID:    defaultAgent,
			Epsilon:           0.1, // 10% exploration rate 注：10% 探索率
		}).Get(ctx, &selectionResult)

	if err != nil {
		logger.Warn("Agent selection failed, using default",
			"task_id", taskID,
			"default_agent", defaultAgent,
			"error", err)
		return defaultAgent, nil
	}

	logger.Info("Agent selected",
		"task_id", taskID,
		"selected_agent", selectionResult.SelectedAgentID,
		"is_exploration", selectionResult.IsExploration)

	return selectionResult.SelectedAgentID, nil
}

// SelectAgentUCB is an alternative using UCB1 algorithm instead of epsilon-greedy.
// UCB1 provides better exploration/exploitation balance for some scenarios.
// SelectAgentUCB 是改用 UCB1 算法替代 epsilon-greedy 的另一种实现。
// 在某些场景下 UCB1 能给出更好的探索/利用平衡。
func SelectAgentUCB(
	ctx workflow.Context,
	taskID string,
	availableAgents []string,
	defaultAgent string,
	totalSelections int,
) (string, error) {
	logger := workflow.GetLogger(ctx)

	selectionVersion := workflow.GetVersion(ctx, "agent_selection_ucb_v1", workflow.DefaultVersion, 1)
	if selectionVersion < 1 {
		return defaultAgent, nil
	}

	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 2,
		},
	})

	var performances []activities.AgentPerformance
	err := workflow.ExecuteActivity(activityCtx,
		activities.FetchAgentPerformances,
		activities.FetchAgentPerformancesInput{
			AgentIDs:  availableAgents,
			SessionID: "",
		}).Get(ctx, &performances)

	if err != nil {
		logger.Warn("Failed to fetch agent performances for UCB, using default",
			"task_id", taskID,
			"error", err)
		return defaultAgent, nil
	}

	var selectionResult activities.SelectAgentUCB1Result
	err = workflow.ExecuteActivity(activityCtx,
		activities.SelectAgentUCB1,
		activities.SelectAgentUCB1Input{
			Performances:    performances,
			TotalSelections: totalSelections,
			DefaultAgentID:  defaultAgent,
		}).Get(ctx, &selectionResult)

	if err != nil {
		logger.Warn("UCB1 selection failed, using default",
			"task_id", taskID,
			"error", err)
		return defaultAgent, nil
	}

	logger.Info("Agent selected via UCB1",
		"task_id", taskID,
		"selected_agent", selectionResult.SelectedAgentID,
		"ucb_score", selectionResult.UCBScore)

	return selectionResult.SelectedAgentID, nil
}
