package workflows

// [SG2:go6.agent-selection.single-call-site] 性能驱动的 agent 选择全仓只有 supervisor 的逐子任务循环一处调用，而那里的候选池写死成 []string{defaultAgentID}，所以这套 epsilon-greedy 在自动路由上等价于「还是用默认 agent」。
// 同文件的 SelectAgentUCB 是逐行复制的 UCB1 版本，只把打分活动换成 SelectAgentUCB1，全仓没有调用方——改 Epsilon 那套不会连带它，两处得分别改。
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
func SelectAgentForTask(
	ctx workflow.Context,
	taskID string,
	availableAgents []string,
	defaultAgent string,
) (string, error) {
	logger := workflow.GetLogger(ctx)

	// Version gate for safe rollout
	// 版本闸门，保障安全上线
	// [SG2:go6.agent-selection.version-gate] 闸门开在活动选项构造之前：GetVersion("agent_selection_v1", DefaultVersion, 1) 小于 1 就 return defaultAgent，老历史重放到这里不会多出任何命令，也就不会撞非确定性错误。
	// 它锁的是命令序列不是数值：Epsilon 0.1 只是活动入参，改了不影响重放，结果早已躺进历史；代价是闸门之前提交的任务永远走不到这段新逻辑。
	// [SG2:go6.agent-selection.two-activity-split] 选择拆成两次活动：FetchAgentPerformances 拉历史、SelectAgentEpsilonGreedy 在活动里掷随机数，workflow 侧只消费一个已定结果——随机数和 DB 查询一旦落进 workflow 代码，重放就会选出另一个人。
	// 闸门未开、拉取失败、打分失败三条路都 return defaultAgent, nil，选不出人不算任务失败；代价是每次选择两次远程调用加两份重试预算（StartToCloseTimeout 30s、MaximumAttempts 2）。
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
	err := workflow.ExecuteActivity(activityCtx,
		activities.FetchAgentPerformances,
		activities.FetchAgentPerformancesInput{
			AgentIDs:  availableAgents,
			SessionID: "", // Can be scoped to session if needed 注：如需可按 session 限定范围
		}).Get(ctx, &performances)

	if err != nil {
		// [SG2:go6.agent-selection.performance-input] 跨边界拿到的是每个候选的成功率、总次数、平均用量与平均耗时；SessionID 在这里写死空串，而聚合查询只在该字段非空时才拼会话过滤，等于同一 agent 跨会话的历史混算。
		// 换权重改的是 activities/agent_performance.go 的聚合 SQL，本文件只把 []AgentPerformance 原样转交打分活动，不解释统计口径。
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
