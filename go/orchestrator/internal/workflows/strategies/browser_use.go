/*
[CH28][导读] 这个文件是浏览器任务的外壳，真正的循环在下一个文件；这里只决定「跑多少轮、每轮等多久、跑完记什么」。
 1. 角色：把一次提交包装成一个可暂停、可取消、可记账的 workflow，然后调用统一的浏览器循环。
 2. 必看：轮次与超时是怎么写死的、模型档位为什么固定、收尾时截图清单从哪来。
 3. 可跳过：会话更新、向量库写入、事件发射三段收尾代码，形状与其他 strategy 完全一样。
 4. 上下游：上游是路由层的角色判定，下游是 patterns 包里的 BrowserLoop 与 agent 执行 activity。
*/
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
	/*
		[CH28][★核心] 浏览器任务的模型档位被固定成中档，理由写在旁边：既要看懂页面描述，又要会按 schema 调工具。
		 1. 这里没有走请求里的 model_tier，也没有走预设；也就是说调用方指定高档模型，浏览器任务仍然用中档。
		 2. 收益是成本可估：一轮一次调用、十五轮封顶，单价固定，账单不会因为调用方填了旗舰模型而翻十倍。
		 3. 代价是能力上限被锁死：需要长页面理解或复杂表单推理的任务，拿不到更强的模型，只能靠多跑几轮补。
	*/
	modelTier := "medium"
	approxModel := pricing.GetPriorityOneModel(modelTier)
	if approxModel == "" {
		approxModel = modelTier
	}

	// Configure browser loop
	// 配置 browser loop。
	/*
		[CH28][★核心] 轮次上限与单动作超时在这里被写死成十五轮、每动作三分钟，不读配置文件，也不看请求里的预算字段。
		 1. 十五轮的依据写在注释里：浏览器任务天生比问答多步，导航、点击、输入、提取各算一轮，十轮常常不够。
		 2. 收益是可预测：最坏情况就是十五乘三分钟，调度侧能算出这个任务的上限，不会因为模型反复重试而无限拖。
		 3. 代价是这两个数无法按租户或按任务调：一个只要打开首页截图的任务，也照样拥有十五轮与四十五分钟的额度。
		 4. 状态：这两个值随 workflow 输入进事件历史，改了代码只影响新任务，在跑的任务仍按旧值重放。
	*/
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

	/*
		[CH28][→下一站] 外壳准备完就进循环，之后所有判断都在循环里发生，这里只等一个结果结构。
		 1. 下一站：go/orchestrator/internal/workflows/patterns/browser.go :: BrowserLoop ｜ 跨边界字段变化：query、合并后的 context、会话 id、历史、轮次与超时被打包成一份循环配置。
		 2. 观察点：传进去的 context 里已经带了 role 与 force_tools，循环本身不解读它们，只是原样再传给每一轮 agent。
	*/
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
		/*
			[CH28][!避坑] 循环内部的工具失败会被吞掉继续跑，但循环整体返回错误时，这里选择让任务失败，而不是拿一段空结果冒充成功。
			 1. 判据是「循环还能不能继续」：单次动作失败只是这一轮没成，循环本身崩了（暂停、取消、activity 连续两次超时）就没有下一轮可言。
			 2. 收益是失败可见：任务状态是失败，错误信息带上下文，用户不会看到一个成功但内容为空的任务。
			 3. 代价是这两层的错误语义不一样，读日志时要分清是「某一步没点中」还是「整个浏览器任务没跑起来」，前者不会出现在任务状态里。
		*/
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
	/*
		[CH28][跳过] 此处到该 if 块结束是会话收尾：更新会话结果、写向量库、拼用量明细，形状与其他 strategy 一致。
		 1. 它与浏览器主链无关，只是把最终结果与 token 数落到会话表，阅读时直接跳过。
		 2. 唯一值得记的一点：写向量库时带了租户字段，这是浏览器结果在数据层留下的归属痕迹。
	*/
	if input.SessionID != "" {
		var updRes activities.SessionUpdateResult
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
	/*
		[CH28][★核心] 截图在这里被当成「路径清单」而不是「图片」来处理：从每轮 agent 结果里把落盘路径收集起来，汇总进任务元数据。
		 1. 为什么要版本门控：老任务的历史里没有这个字段，直接读会让重放走到不存在的分支；所以先问一次版本，再决定要不要收集。
		 2. 收益是结果可追溯：任务结束后能拿到一组文件路径，前端按路径取图，不必把二进制塞进结果体。
		 3. 代价是路径与会话目录绑定：换一台机器、换一个挂载点，这些路径就失效，元数据里没有任何校验和或绝对地址。
	*/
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
