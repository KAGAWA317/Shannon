package strategies

import (
	"fmt"
	"maps"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metadata"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/control"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/patterns"
)

// BrowserUseWorkflow implements browser automation using a unified agent loop.
// Unlike ReactWorkflow which separates REASON and ACT into two agent calls,
// BrowserUseWorkflow uses a single agent that reasons and acts together.
//
// This matches modern browser automation approaches (Claude Code, Manus):
// - Single agent per iteration that decides AND executes actions
// - No separate reasoner/actor split that causes duplicate tool calls
// - Screenshots are truncated in context but emitted to UI for visibility
// 与把 REASON/ACT 拆成两次调用的 ReactWorkflow 不同，这里用单个 agent 边推理边行动：
// 每轮由一个 agent 决定并执行动作，避免"推理者/执行者"分离造成的重复 tool 调用；
// 截图在 context 中被截断，但仍发给 UI 供观察。
func BrowserUseWorkflow(ctx workflow.Context, input TaskInput) (TaskResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting BrowserUseWorkflow",
		"query", input.Query,
		"session_id", input.SessionID,
	)

	// Determine workflow ID for event streaming
	// 确定用于 event streaming 的 workflow ID。
	workflowID := input.ParentWorkflowID
	if workflowID == "" {
		workflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
	}

	// Configure activity options
	// 配置 activity options。
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 2,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	// Initialize control signal handler
	// 初始化控制信号 handler。
	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	controlHandler := &control.SignalHandler{
		WorkflowID:  workflowID,
		AgentID:     "browser_use",
		Logger:      logger,
		EmitCtx:     emitCtx,
		SkipSSEEmit: input.ParentWorkflowID != "",
	}
	controlHandler.Setup(ctx)

	// Prepare base context
	// 准备 base context。
	baseContext := make(map[string]any)
	maps.Copy(baseContext, input.Context)
	maps.Copy(baseContext, input.SessionCtx)
	if input.ParentWorkflowID != "" {
		baseContext["parent_workflow_id"] = input.ParentWorkflowID
	}

	// Check for budget configuration
	// 检查 budget 配置。
	agentMaxTokens := getBudgetMax(baseContext)

	// Use medium tier for browser tasks (needs good reasoning + tool use)
	// 浏览器任务使用 medium 档位（需要较强推理与 tool 使用能力）。
	// [SG2:go6.strat.browser-use.model-tier-locked] 浏览器任务的模型档位写死 medium，以为调用方能按请求指定旗舰模型会误判这一层的成本与能力上限。
	// input 里没有档位字段，这个字面量直接进 browserOpts.ModelTier 再透传给每一轮 agent；即使请求来自高档路由，跑的还是中档模型。
	// 代价是长页面理解、复杂表单拿不到更强模型，只能靠多跑几轮补；换来的是单价可估——一轮一次调用、十五轮封顶，账单不会随调用方填的模型翻倍。
	modelTier := "medium"
	approxModel := pricing.GetPriorityOneModel(modelTier)
	if approxModel == "" {
		approxModel = modelTier
	}

	// Configure browser loop
	// 配置 browser loop。
	browserConfig := patterns.BrowserConfig{
		MaxIterations: 15,     // Browser tasks typically need more iterations 注：浏览器任务通常需要更多迭代
		ActionTimeout: 180000, // 3 minutes per action 注：每个动作 3 分钟
	}

	browserOpts := patterns.Options{
		BudgetAgentMax: agentMaxTokens,
		SessionID:      input.SessionID,
		UserID:         input.UserID,
		EmitEvents:     true,
		ModelTier:      modelTier,
		Context:        baseContext,
	}

	// Check pause/cancel before execution
	// 执行前检查暂停/取消。
	if err := controlHandler.CheckPausePoint(ctx, "pre_execution"); err != nil {
		// [SG2:go6.strat.browser-use.iter-timeout-hardcoded] 轮次上限 15 与单动作超时 180000 毫秒在这里写死，不读配置文件，也不看请求里的预算字段。
		// 两个值进 patterns.BrowserConfig，超时按毫秒换算成每个动作 3 分钟；最坏情况是 15×3 分钟，调度侧能估出上限，但一个只截首页的任务也照样拿这份额度。
		// 两个数随 workflow 输入进事件历史：改常量只影响新任务，重放中的任务仍按旧值跑。
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Execute browser loop
	// 执行 browser loop。
	logger.Info("Executing browser automation loop",
		"max_iterations", browserConfig.MaxIterations,
	)

	// Create checkpoint callback that delegates to control handler
	// 构造 checkpoint callback，转交给 control handler 处理。
	checkPause := func(wfCtx workflow.Context, checkpoint string) error {
		return controlHandler.CheckPausePoint(wfCtx, checkpoint)
	}

	browserResult, err := patterns.BrowserLoop(
		ctx,
		input.Query,
		baseContext,
		input.SessionID,
		convertHistoryForAgent(input.History),
		browserConfig,
		browserOpts,
		checkPause,
	)

	if err != nil {
		// [SG2:go6.strat.browser-use.loop-error-fails-task] 循环整体返回错误时任务直接失败，不会拿空结果冒充成功；把这里当成「工具失败也一样」会误判任务状态。
		// 判据是循环还能不能继续：单次动作没点中只是这一轮没成，循环本身崩了（暂停、取消、activity 连续超时）才走到这里。
		// 返回 Success=false、ErrorMessage 包成 "Browser automation failed: %v"，并把原 error 一并返回给 Temporal，重试与告警都按失败处理。
		logger.Error("Browser loop failed", "error", err)
		return TaskResult{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Browser automation failed: %v", err),
		}, err
	}

	finalResult := browserResult.FinalResult
	totalTokens := browserResult.TotalTokens

	// Update session with results
	// 用结果更新 session。
	if input.SessionID != "" {
		var updRes activities.SessionUpdateResult
		// [SG2:go6.strat.browser-use.tail-errors-swallowed] 收尾这段不参与主链，但两处失败都被吞掉：会话更新失败只记日志，写向量库的 activity 错误连日志都没有。
		// 整段只在 input.SessionID 非空时进入；RecordQuery 的 Get(ctx, nil) 返回值被 `_ =` 整体丢弃，向量库没写成功时任务状态照样是成功。
		// 查「结果为什么检索不到」要看这里，别只看任务状态；写入的 metadata 里 tenant_id 直接取自 input，为空就落空值。
		usages := make([]activities.AgentUsage, 0, len(browserResult.AgentResults))
		for _, ar := range browserResult.AgentResults {
			usages = append(usages, activities.AgentUsage{
				Model:        ar.ModelUsed,
				Tokens:       ar.TokensUsed,
				InputTokens:  ar.InputTokens,
				OutputTokens: ar.OutputTokens,
			})
		}
		err = workflow.ExecuteActivity(ctx,
			constants.UpdateSessionResultActivity,
			activities.SessionUpdateInput{
				SessionID:  input.SessionID,
				Result:     finalResult,
				TokensUsed: totalTokens,
				AgentsUsed: browserResult.Iterations,
				AgentUsage: usages,
			}).Get(ctx, &updRes)

		if err != nil {
			logger.Error("Failed to update session", "error", err)
		}

		// Persist to vector store
		// 持久化到 vector store。
		_ = workflow.ExecuteActivity(ctx,
			activities.RecordQuery,
			activities.RecordQueryInput{
				SessionID: input.SessionID,
				UserID:    input.UserID,
				Query:     input.Query,
				Answer:    finalResult,
				Model:     approxModel,
				Metadata: map[string]any{
					"workflow":     "browser_use",
					"iterations":   browserResult.Iterations,
					"actions":      len(browserResult.Actions),
					"observations": len(browserResult.Observations),
					"tenant_id":    input.TenantID,
				},
				RedactPII: true,
			}).Get(ctx, nil)
	}

	logger.Info("BrowserUseWorkflow completed",
		"total_tokens", totalTokens,
		"iterations", browserResult.Iterations,
	)

	// Build metadata
	// 组装 metadata。
	meta := map[string]any{
		"workflow":     "browser_use",
		"iterations":   browserResult.Iterations,
		"actions":      len(browserResult.Actions),
		"observations": len(browserResult.Observations),
	}

	// Collect persisted screenshot paths from agent results (version-gated)
	// 从 agent 结果中汇总已持久化的截图路径（按版本门控）。
	// [SG2:go6.strat.browser-use.screenshot-paths-version-gate] 截图只以路径清单进任务 metadata，且收集动作被 GetVersion 门控；以为每条结果都带 screenshots 会读到空值。
	// 版本标记 screenshot_persistence_v1 的默认值是 DefaultVersion：上线前就在跑的任务重放时拿到 -1，整段跳过，history 里也没有这个字段可读。
	// 路径来自各轮 agent 的 ScreenshotPaths，非空才写 meta；没有校验和、没有绝对地址，换机器或挂载点这些路径就失效。
	screenshotVersion := workflow.GetVersion(ctx, "screenshot_persistence_v1", workflow.DefaultVersion, 1)
	if screenshotVersion >= 1 {
		var allScreenshots []string
		for _, ar := range browserResult.AgentResults {
			allScreenshots = append(allScreenshots, ar.ScreenshotPaths...)
		}
		if len(allScreenshots) > 0 {
			meta["screenshots"] = allScreenshots
		}
	}

	// Aggregate agent metadata
	// 聚合 agent metadata。
	agentResults := []activities.AgentExecutionResult{
		{
			AgentID:      "browser-agent",
			ModelUsed:    approxModel,
			TokensUsed:   totalTokens,
			InputTokens:  totalTokens * 6 / 10,
			OutputTokens: totalTokens * 4 / 10,
			Success:      true,
		},
	}
	agentMeta := metadata.AggregateAgentMetadata(agentResults, 0)
	maps.Copy(meta, agentMeta)

	// Compute estimated cost
	// 计算预估费用。
	if totalTokens > 0 {
		meta["cost_usd"] = pricing.CostForTokens(approxModel, totalTokens)
	}

	// Emit final output
	// 发出最终输出。
	if finalResult != "" {
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflowID,
			EventType:  activities.StreamEventLLMOutput,
			AgentID:    "final_output",
			Message:    finalResult,
			Timestamp:  workflow.Now(ctx),
			Payload: map[string]any{
				"tokens_used": totalTokens,
				"model_used":  approxModel,
			},
		}).Get(ctx, nil)
	}

	// Emit workflow completed
	// 发出 workflow completed。
	_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflowID,
		EventType:  activities.StreamEventWorkflowCompleted,
		AgentID:    "browser_use",
		Message:    activities.MsgWorkflowCompleted(),
		Timestamp:  workflow.Now(ctx),
	}).Get(ctx, nil)

	return TaskResult{
		Result:     finalResult,
		Success:    true,
		TokensUsed: totalTokens,
		Metadata:   meta,
	}, nil
}
