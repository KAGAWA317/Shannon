package strategies

import (
	"fmt"
	"maps"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/formatting"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metadata"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/control"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/patterns"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// ExploratoryWorkflow implements iterative discovery with hypothesis testing using patterns
// This workflow explores a problem space through tree-of-thoughts pattern for systematic exploration
// 三段式：ToT 探索 → 置信度不足时 Debate → 仍不足则 Reflection；每段之前都有 pause/cancel 检查点。
func ExploratoryWorkflow(ctx workflow.Context, input TaskInput) (TaskResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting ExploratoryWorkflow with patterns",
		"query", input.Query,
		"user_id", input.UserID,
	)

	// Determine workflow ID for event streaming
	// 确定用于事件流式的 workflow ID
	workflowID := input.ParentWorkflowID
	if workflowID == "" {
		workflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
	}

	// Input validation
	// 输入校验
	if err := validateInput(input); err != nil {
		return TaskResult{
			Success:      false,
			ErrorMessage: err.Error(),
		}, err
	}

	// Load configuration
	// 加载配置
	config := getWorkflowConfig(ctx)

	// Initialize control signal handler for pause/resume/cancel
	// 初始化 pause/resume/cancel 控制信号处理器
	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	// Skip SSE emissions when running as child workflow (parent already emits)
	// 作为 child 运行时由 parent 统一发 event，重复发会让前端收到两份。
	controlHandler := &control.SignalHandler{
		WorkflowID:  workflowID,
		AgentID:     "exploratory",
		Logger:      logger,
		EmitCtx:     emitCtx,
		SkipSSEEmit: input.ParentWorkflowID != "",
	}
	controlHandler.Setup(ctx)

	// Prepare pattern options
	// 准备 pattern options
	opts := patterns.Options{
		UserID:         input.UserID,
		BudgetAgentMax: getBudgetMax(input.Context),
		ModelTier:      determineModelTier(input.Context, "medium"),
	}

	// Phase 1: Use Tree-of-Thoughts for systematic exploration
	// Phase 1：用 Tree-of-Thoughts 做系统性探索
	totConfig := patterns.TreeOfThoughtsConfig{
		MaxDepth:         config.ExploratoryMaxIterations,
		BranchingFactor:  config.ExploratoryBranchFactor,
		EvaluationMethod: "scoring",
		PruningThreshold: 1.0 - config.ExploratoryConfidenceThreshold, // Invert for pruning 注：配置里是"可接受置信度"，剪枝要的是"最低分"，两者互为补数。
		ExplorationBudget: config.ExploratoryMaxIterations * config.ExploratoryBranchFactor,
		BacktrackEnabled:  true,
		ModelTier:         opts.ModelTier,
	}

	logger.Info("Starting Tree-of-Thoughts exploration",
		"max_depth", totConfig.MaxDepth,
		"branching_factor", totConfig.BranchingFactor,
	)

	// Ensure parent workflow ID is available in context passed to patterns
	// 确保传给 pattern 的 context 里带有 parent workflow ID
	// [SG2:go6.strat.exploratory.tot-unit-translation] 这里做的是单位翻译不是赋值：迭代次数当深度、迭代×分支当节点预算、可接受置信度取补数当剪枝阈值。
	// 默认配置下是深度 5、广度 3、预算 15、剪枝阈值 0.15；配置里的 0.85 表示低于它就要补救，传进树里变成低于 0.15 才不展开，同一个数被当成两种量表。
	// 预算等于每层铺满的理论上限，实际节点数因剪枝与终态更少；改配置的人从配置文件看不出树的实际形状，这套换算也没有单点校验。
	ctxMap := make(map[string]any)
	maps.Copy(ctxMap, input.Context)
	if input.ParentWorkflowID != "" {
		ctxMap["parent_workflow_id"] = input.ParentWorkflowID
	}

	// Memory retrieval with gate precedence (hierarchical > simple session)
	// 两个 version gate 互斥：hierarchical 可用时不再走 simple session，避免同一批记忆注入两次。
	// [SG2:go6.strat.exploratory.memory-gate-precedence] 记忆只取一次、塞进传给树的上下文 map；两个版本开关是 if / else if，分层记忆开关打开就不再走会话记忆，哪怕分层一条都没取到。
	// 分层分支固定 RecentTopK 5、SemanticTopK 5、阈值 0.75，会话分支 TopK 20；两个分支都只在取回非空时才写 agent_memory，为空则这个键根本不存在。
	// 记忆写进 ctxMap 后跟着每次分支生成下发，树的每个节点看到同一份；以为每个分支各自检索，会误判上下文体积和相似度的来源。
	hierarchicalVersion := workflow.GetVersion(ctx, "memory_retrieval_v1", workflow.DefaultVersion, 1)
	sessionVersion := workflow.GetVersion(ctx, "session_memory_v1", workflow.DefaultVersion, 1)

	var memoryItems []map[string]any
	if hierarchicalVersion >= 1 && input.SessionID != "" {
		// Use hierarchical memory (combines recent + semantic)
		// 使用 hierarchical memory（合并近期与语义）
		var hierMemory activities.FetchHierarchicalMemoryResult
		_ = workflow.ExecuteActivity(ctx, activities.FetchHierarchicalMemory,
			activities.FetchHierarchicalMemoryInput{
				Query:        input.Query,
				SessionID:    input.SessionID,
				TenantID:     input.TenantID,
				RecentTopK:   5,    // Fixed for determinism 注：固定值，保证确定性
				SemanticTopK: 5,    // Fixed for determinism 注：固定值，保证确定性
				Threshold:    0.75, // Fixed semantic threshold 注：固定的语义阈值
			}).Get(ctx, &hierMemory)

		if len(hierMemory.Items) > 0 {
			memoryItems = hierMemory.Items
			ctxMap["agent_memory"] = memoryItems
			logger.Info("Injected hierarchical memory into exploratory ToT context",
				"session_id", input.SessionID,
				"memory_items", len(hierMemory.Items),
				"sources", hierMemory.Sources,
			)
		}
	} else if sessionVersion >= 1 && input.SessionID != "" {
		// Fallback to simple session memory if hierarchical not enabled
		// hierarchical 未启用时回退到简单的 session memory
		var sessionMemory activities.FetchSessionMemoryResult
		_ = workflow.ExecuteActivity(ctx, activities.FetchSessionMemory,
			activities.FetchSessionMemoryInput{
				SessionID: input.SessionID,
				TenantID:  input.TenantID,
				TopK:      20, // Fixed for determinism 注：固定值，保证确定性
			}).Get(ctx, &sessionMemory)

		if len(sessionMemory.Items) > 0 {
			memoryItems = sessionMemory.Items
			ctxMap["agent_memory"] = memoryItems
			logger.Info("Injected session memory into exploratory ToT context",
				"session_id", input.SessionID,
				"memory_items", len(sessionMemory.Items),
			)
		}
	}

	// Context compression (version-gated for determinism)
	// 摘要写回 session，后续轮次直接复用，不再重复压缩同一段历史。
	compressionVersion := workflow.GetVersion(ctx, "context_compress_v1", workflow.DefaultVersion, 1)
	if compressionVersion >= 1 && input.SessionID != "" && len(input.History) > 20 {
		// Check if compression is needed with rate limiting
		// 带限流地检查是否需要压缩
		estimatedTokens := activities.EstimateTokens(convertHistoryForAgent(input.History))

		var checkResult activities.CheckCompressionNeededResult
		err := workflow.ExecuteActivity(ctx, "CheckCompressionNeeded",
			activities.CheckCompressionNeededInput{
				SessionID:       input.SessionID,
				MessageCount:    len(input.History),
				EstimatedTokens: estimatedTokens,
				ModelTier:       opts.ModelTier,
			}).Get(ctx, &checkResult)

		if err == nil && checkResult.ShouldCompress {
			logger.Info("Triggering context compression in exploratory workflow",
				"session_id", input.SessionID,
				"reason", checkResult.Reason,
				"message_count", len(input.History),
			)

			// Compress context via activity
			// 通过 activity 压缩 context
			var compressResult activities.CompressContextResult
			err = workflow.ExecuteActivity(ctx, activities.CompressAndStoreContext,
				activities.CompressContextInput{
					SessionID:        input.SessionID,
					History:          convertHistoryMapForCompression(input.History),
					TargetTokens:     int(float64(activities.GetModelWindowSize(opts.ModelTier)) * 0.375),
					ParentWorkflowID: input.ParentWorkflowID,
				}).Get(ctx, &compressResult)

			if err == nil && compressResult.Summary != "" && compressResult.Stored {
				logger.Info("Context compressed and stored",
					"session_id", input.SessionID,
					"summary_length", len(compressResult.Summary),
				)

				// Update compression state in session
				// 更新 session 中的压缩状态
				var updateResult activities.UpdateCompressionStateResult
				_ = workflow.ExecuteActivity(ctx, "UpdateCompressionStateActivity",
					activities.UpdateCompressionStateInput{
						SessionID:    input.SessionID,
						MessageCount: len(input.History),
					}).Get(ctx, &updateResult)
			}
		}
	}

	// Check pause/cancel before Tree-of-Thoughts execution
	// Tree-of-Thoughts 执行前检查 pause/cancel
	if err := controlHandler.CheckPausePoint(ctx, "pre_execution"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	totResult, err := patterns.TreeOfThoughts(
		ctx,
		input.Query,
		ctxMap,
		input.SessionID,
		convertHistoryForAgent(input.History),
		totConfig,
		opts,
	)

	if err != nil {
		// [SG2:go6.strat.exploratory.tot-never-errors] 这里把 ToT 返回的错误当致命错误处理，但 TreeOfThoughts 只有一条 `return result, nil`，这条分支永远不会被触发。
		// 分支级失败在 pattern 内部被吞成空切片或低分，函数永远返回成功；真正该看的是 BestSolution 是否为空、Confidence 是否为 0，而不是 err。
		// 代价是树探索出问题时这里不报错，错误以「答案很差」的形式流到下一段；排查时不要在这条 if 上找证据。
		logger.Error("Tree-of-Thoughts exploration failed", "error", err)
		return TaskResult{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Exploration failed: %v", err),
		}, err
	}

	// Phase 2: If confidence is low, apply Debate pattern on top findings
	// Debate 只取树的前 3 个分支当视角、固定 2 轮，避免在低置信时二次爆炸 token。
	finalResult := totResult.BestSolution
	totalTokens := totResult.TotalTokens
	finalConfidence := totResult.Confidence

	if totResult.Confidence < config.ExploratoryConfidenceThreshold {
		// Check pause/cancel before debate phase
		// debate 阶段前检查 pause/cancel
		if err := controlHandler.CheckPausePoint(ctx, "pre_debate"); err != nil {
			return TaskResult{Success: false, ErrorMessage: err.Error()}, err
		}

		logger.Info("Confidence below threshold, applying Debate pattern",
			"current_confidence", totResult.Confidence,
			"threshold", config.ExploratoryConfidenceThreshold,
		)

		// Extract top perspectives from tree exploration
		// 从树探索结果中取出前几个视角
		// [SG2:go6.strat.exploratory.debate-confidence-gate] 只有树的置信度严格小于配置门槛才启动辩论，正好等于门槛时不辩论；以为每单都跑满三段会高估这条链的成本。
		// 门槛读 config.ExploratoryConfidenceThreshold，默认 0.85；置信度算不出来时 pattern 返回 0.0，那种情况必然进辩论。
		// 辩论是开多个视角、每人两轮的调用，成本与树探索同量级；挡住它等于让多数任务只付第一段的钱。
		perspectives := []string{}
		if totResult.ExplorationTree != nil {
			for i := range totResult.ExplorationTree.Children {
				if i >= 3 {
					break // Limit to 3 perspectives 注：最多 3 个视角
				}
				perspectives = append(perspectives, fmt.Sprintf("perspective_%d", i+1))
			}
		}

		debateConfig := patterns.DebateConfig{
			NumDebaters:      len(perspectives),
			MaxRounds:        2,
			Perspectives:     perspectives,
			RequireConsensus: false,
			ModeratorEnabled: true,
			VotingEnabled:    false,
			ModelTier:        opts.ModelTier,
		}

		// Prepare debate context with exploration findings
		// 用探索结论准备 debate context
		// [SG2:go6.strat.exploratory.debate-config-from-tree] 辩手数不是配置里的固定值，而是树根子节点数，最多 3 个；树只展开一个分支时辩论退化成一次普通回答。
		// 视角名是 perspective_1..3 这类标签，辩论侧只当名字用、不读节点正文；树为 nil 时视角为空，pattern 把 0 改成 3 并生成默认视角。
		// 轮数写死 2、投票关闭、主持开启：结果由主持人合成，不是投票选出来的，别把 FinalPosition 当成多数意见。
		debateContext := make(map[string]any)
		maps.Copy(debateContext, input.Context)
		if input.ParentWorkflowID != "" {
			debateContext["parent_workflow_id"] = input.ParentWorkflowID
		}
		debateContext["exploration_findings"] = totResult.BestPath

		// Inject memory into debate context (reuse from earlier fetch)
		// 复用前面已抓取的记忆，不再查一次。
		if len(memoryItems) > 0 {
			debateContext["agent_memory"] = memoryItems
		}

		debateResult, err := patterns.Debate(
			ctx,
			fmt.Sprintf("Based on exploration findings, what is the best answer to: %s", input.Query),
			debateContext,
			input.SessionID,
			convertHistoryForAgent(input.History),
			debateConfig,
			opts,
		)

		if err == nil {
			// [SG2:go6.strat.exploratory.debate-failure-keeps-tree] 辩论只是加分项：调用失败只记一条 warn，保留树搜索的答案继续往下走，整条 workflow 不会因为这段可选增强失败而丢结果。
			// 成功时才替换 finalResult 并累加 token；失败时这两个值保持树的值，信号只有日志一行，指标上看不出辩论长期失败。
			// 传进去的 context 是 input.Context 的副本，加 exploration_findings（整条 BestPath）与复用的 agent_memory；查询被包了一句前缀，视角标签不含节点正文。
			finalResult = debateResult.FinalPosition
			totalTokens += debateResult.TotalTokens
			// [SG2:go6.strat.exploratory.debate-confidence-constant] 辩论成功后置信度被写成常量 0.8，不是模型自评；这个值低于 0.9 的反思门槛，所以辩论跑完必然再进一次反思。
			// 写死是为了同一类输入走同一条路径、重放对得上；代价是它不再表示测量结果，只表示「这一步跑过了」，拿它当质量信号会读错。
			finalConfidence = 0.8 // Debate increases confidence 注：debate 之后会抬高置信度
			logger.Info("Debate enhanced the exploration result")
		} else {
			logger.Warn("Debate pattern failed, using tree-of-thoughts result", "error", err)
		}
	}

	// Phase 3: Apply Reflection pattern for final quality check
	// 0.9 以上不再 reflection：多一轮 LLM 调用换来的提升有限。
	if finalConfidence < 0.9 {
		// Check pause/cancel before reflection phase
		// reflection 阶段前检查 pause/cancel
		if err := controlHandler.CheckPausePoint(ctx, "pre_reflection"); err != nil {
			return TaskResult{Success: false, ErrorMessage: err.Error()}, err
		}

		logger.Info("Applying reflection for final quality improvement")

		reflectionConfig := patterns.ReflectionConfig{
			Enabled:             true,
			MaxRetries:          2,
			ConfidenceThreshold: 0.9,
			Criteria:            []string{"clarity", "completeness", "accuracy"},
			TimeoutMs:           30000,
		}

		// Create mock agent results for reflection
		// 为 reflection 构造临时的 agent 结果
		agentResults := []activities.AgentExecutionResult{
			{
				Response:   finalResult,
				Success:    true,
				TokensUsed: totalTokens,
			},
		}

		reflectedResult, reflectedConfidence, reflectionTokens, err := patterns.ReflectOnResult(
			ctx,
			input.Query,
			finalResult,
			agentResults,
			ctxMap,
			reflectionConfig,
			opts,
		)

		if err == nil {
			finalResult = reflectedResult
			finalConfidence = reflectedConfidence
			totalTokens += reflectionTokens
			logger.Info("Reflection improved final result", "new_confidence", finalConfidence)
		} else {
			logger.Warn("Reflection failed, using previous result", "error", err)
		}
	}

	// Optional: append Sources when citations provided in context
	// 可选：context 里给了 citations 时追加 Sources 段落
	if v, ok := input.Context["enable_citations"].(bool); ok && v {
		if citationList, ok2 := ctxMap["available_citations"].(string); ok2 && citationList != "" {
			finalResult = formatting.FormatReportWithCitations(finalResult, citationList)
		}
	}

	// Update session
	// 更新 session
	if input.SessionID != "" {
		if err := updateSession(ctx, input.SessionID, finalResult, totalTokens, totResult.TotalThoughts); err != nil {
			logger.Warn("Failed to update session",
				"error", err,
				"session_id", input.SessionID,
			)
		}
	}

	logger.Info("ExploratoryWorkflow completed",
		"total_tokens", totalTokens,
		"final_confidence", finalConfidence,
		"total_thoughts_explored", totResult.TotalThoughts,
		"tree_depth", totResult.TreeDepth,
	)

	// Emit final clean LLM_OUTPUT for OpenAI-compatible streaming.
	// 发出最终干净的 LLM_OUTPUT，供 OpenAI 兼容的流式输出使用。
	// Agent ID "final_output" signals the streamer to always show this content.
	// Agent ID "final_output" 提示 streamer 这段内容必须展示。
	if finalResult != "" {
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflowID,
			EventType:  activities.StreamEventLLMOutput,
			AgentID:    "final_output",
			Message:    finalResult,
			Timestamp:  workflow.Now(ctx),
			Payload: map[string]any{
				"tokens_used": totalTokens,
			},
		}).Get(ctx, nil)
	}

	// Emit WORKFLOW_COMPLETED before returning
	// 返回前发出 WORKFLOW_COMPLETED
	_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflowID,
		EventType:  activities.StreamEventWorkflowCompleted,
		AgentID:    "exploratory",
		Message:    activities.MsgWorkflowCompleted(),
		Timestamp:  workflow.Now(ctx),
	}).Get(ctx, nil)

	// Build metadata with agent information
	// 构造带 agent 信息的 metadata
	meta := map[string]any{
		"workflow_type":      "exploratory",
		"pattern_used":       "tree_of_thoughts",
		"total_thoughts":     totResult.TotalThoughts,
		"tree_depth":         totResult.TreeDepth,
		"final_confidence":   finalConfidence,
		"debate_applied":     totResult.Confidence < config.ExploratoryConfidenceThreshold,
		"reflection_applied": finalConfidence < 0.9,
	}

	// Aggregate agent metadata (model, provider, tokens, cost)
	// Resolve actual model from tier using config (pattern doesn't track model used)
	// pattern 内部不回报实际 model，只能按 tier 反查，因此这里算出的 cost 是估算值。
	actualModel := getPriorityModelForTier(opts.ModelTier)
	agentResults := []activities.AgentExecutionResult{
		{
			AgentID:      "exploratory-agent",
			ModelUsed:    actualModel,
			TokensUsed:   totResult.TotalTokens,
			InputTokens:  totResult.TotalTokens * 6 / 10, // Estimate 60/40 split 注：按 60/40 估算 input/output 拆分
			OutputTokens: totResult.TotalTokens * 4 / 10,
			Success:      true,
		},
	}
	reflectionTokensCount := totalTokens - totResult.TotalTokens // Approximate reflection tokens 注：反推的 reflection token 数，是近似值
	agentMeta := metadata.AggregateAgentMetadata(agentResults, reflectionTokensCount)
	maps.Copy(meta, agentMeta)

	// Align: compute and include estimated cost using centralized pricing
	// 对齐：用集中式 pricing 计算并写入估算成本
	if totalTokens > 0 {
		metaModel := ""
		if m, ok := meta["model"].(string); ok && m != "" {
			metaModel = m
		}
		meta["cost_usd"] = pricing.CostForTokens(metaModel, totalTokens)
	}

	// Check pause/cancel before completion
	// 完成前检查 pause/cancel
	if err := controlHandler.CheckPausePoint(ctx, "pre_completion"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	return TaskResult{
		Result:     finalResult,
		Success:    true,
		TokensUsed: totalTokens,
		Metadata:   meta,
	}, nil
}
