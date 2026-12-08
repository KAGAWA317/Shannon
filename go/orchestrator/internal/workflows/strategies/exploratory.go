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
/*
[CH17][导读] 这是 ToT 的主调用点，整条流水线是三段：树探索、置信度不足转辩论、再不足转反思。
 1. 角色：把「探索型任务」翻译成树参数，并在树之后决定还要不要花钱补救。
 2. 必看：totConfig 的装配、ToT 调用点对错误的处理、两道置信度门槛、辩论前那段「从树里取视角」。
 3. 可跳过：记忆检索的两个版本开关与上下文压缩（文件前半段），以及结尾的流式事件与成本估算。
 4. 上下游：上游是 orchestrator_router 的 exploratory 分支，下游是 patterns.TreeOfThoughts、patterns.Debate、patterns.ReflectOnResult。
*/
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
	/*
		[CH17][★核心] 这里做的是单位翻译，不是赋值：把「最大迭代次数」当深度、把「迭代乘分支」当节点预算、把「可接受置信度」取补数当剪枝阈值。
		 1. 三个换算各自成立但彼此独立：深度与广度直接来自配置，节点预算等于两者相乘，等于假设「每层都铺满」；实际因为剪枝与终态，真正的节点数通常小于这个上限。
		 2. 置信度取补这一步最容易被忽略：配置里 0.85 表示「低于它就要补救」，传进树里变成 0.15 表示「低于它就别展开」，同一个数字被当成两种量表用。
		 3. 收益是 pattern 不必知道业务语义；代价是这套换算没有单点校验，改配置的人很难从配置文件看出树的实际形状。
	*/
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
	ctxMap := make(map[string]any)
	maps.Copy(ctxMap, input.Context)
	if input.ParentWorkflowID != "" {
		ctxMap["parent_workflow_id"] = input.ParentWorkflowID
	}

	// Memory retrieval with gate precedence (hierarchical > simple session)
	// 两个 version gate 互斥：hierarchical 可用时不再走 simple session，避免同一批记忆注入两次。
	/*
		[CH17][跳过] 从这里到 ToT 调用之前是记忆注入与上下文压缩，占了文件近三分之一，读树搜索时可以直接翻过去。
		 1. 它只做两件事：按版本开关取一次记忆塞进上下文，历史过长时压缩并写回会话；两者都不改树的结构与预算。
		 2. 唯一与本章相关的细节是：记忆被塞进同一个上下文 map，会跟着每一次分支生成一起发下去，所以树的每个节点都看得到同一份记忆。
	*/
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

	/*
		[CH17][★核心] 调用点把 ToT 当普通函数用：一旦返回错误，整条 workflow 立刻失败并带回错误信息，没有退化成单次回答。
		 1. 这与科学推理那条流水线相反——那边失败会用上一阶段的结果顶替。同一个 pattern 在两个调用方得到两种失败语义，取决于「探索」在这条流程里是不是必需环节。
		 2. 问题在于 ToT 从不返回错误：分支级失败被吞成空切片，函数永远返回成功。所以这条失败分支实际上是一次都没执行过的保险。
		 3. 状态上这里没有新增落点：树、路径、置信度都只在返回值里，出了这一次调用就只剩最终文本与元数据。
	*/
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

	/*
		[CH17][!避坑] 只有置信度低于门槛才启动辩论，而不是每单都跑满三段；这是整条流水线最省钱的一行。
		 1. 辩论本身要开多个视角、跑两轮，成本与树探索同量级；用一次比较把它挡在门外，等于让大多数任务只付第一段的钱。
		 2. 视角数量还额外封了顶：最多取树根的前三个子节点，哪怕树探索出十个分支也只辩三个。
		 3. 避开的是「流水线必须走完」的写法：三阶段全跑看起来更严谨，实际是在置信度已经够高时重复付费，而质量提升无法测量。
	*/
	/*
		[CH18][导读] 探索流程里的辩论是补救措施，不是主菜：只有当树搜索给出的置信度不够时，才会拉几个辩手上场。
		 1. 角色：低置信度时的第二意见，最多三个人、固定两轮，答完直接顶替树搜索的答案。
		 2. 必看：拉起辩论的那道置信度门槛、视角从哪来、以及辩论失败后的处理。
		 3. 可跳过：上下文压缩、记忆注入、反思与报告拼装，它们与辩论无关。
		 4. 上下游：上游是同一 workflow 里的树搜索 → 本文件 → 下游辩论函数，结果再进反思阶段。
	*/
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
		perspectives := []string{}
		if totResult.ExplorationTree != nil {
			for i := range totResult.ExplorationTree.Children {
				if i >= 3 {
					break // Limit to 3 perspectives 注：最多 3 个视角
				}
				perspectives = append(perspectives, fmt.Sprintf("perspective_%d", i+1))
			}
		}

		/*
			[CH18][★核心] 这里的辩论是有条件触发的：树搜索置信度低于阈值才进来，视角取自树的前三个分支，轮数写死两轮，投票关闭。
			 1. 辩手数等于视角数，而视角来自树的子节点数量——树只展开了一个分支时，辩手数会是一，辩论退化成一次普通回答，结果照样被当成第二意见。
			 2. 辩论成功后置信度被硬写成零点八，不是测出来的：这个值低于触发门槛（默认 0.85），也低于反思门槛 0.9，所以辩论完必然还会再走一次反思。
			 3. 收益是成本可控——只有不确定的时候才多花三个人的钱；代价是置信度在这条链上已经不是信号，而是流程开关的输入。
		*/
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

		/*
			[CH17][→下一站] 置信度不够时，树的结论被交给辩论：查询被改写成「基于探索发现，最好的答案是什么」，树的路径作为探索发现塞进上下文。
			 1. 跨边界字段变化：查询被包了一层前缀，上下文新增 exploration_findings（整条路径的节点对象）与复用的记忆；辩论侧只把视角名当标签用，不读节点正文。
			 2. 下一站：go/orchestrator/internal/workflows/patterns/debate.go :: Debate | 跨边界字段变化：TreeOfThoughtsResult.BestPath -> context["exploration_findings"]，再变成多次 agent 调用的输入。
		*/
		/*
			[CH18][!避坑] 可选增强最容易写成硬依赖：辩论一旦失败就整个 workflow 报错，把前面树搜索已经算出来的结果一起丢掉。
			 1. 这里只在成功时替换答案并累加 token，失败时记一条 warn 保留原结果继续往下走——辩论被当成加分项而不是必经阶段。
			 2. 收益是降级路径天然存在：模型供应商抖动时，用户拿到的仍是树搜索的答案，只是没有第二意见。
			 3. 代价是失败被静默吞掉，只有日志里那一行；如果辩论长期失败，指标上看不出来，只会发现答案质量慢慢回到单轮水平。
		*/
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
			finalResult = debateResult.FinalPosition
			totalTokens += debateResult.TotalTokens
			/*
				[CH17][!避坑] 辩论成功后置信度直接写成 0.8，而不是让模型给自己打分：这一步要的是确定的流程推进，不是一次主观评分。
				 1. 模型自评每次都不一样，还会把「要不要反思」变成掷骰子；写死常量至少保证同一类输入走同一条路径，重放也对得上。
				 2. 0.8 低于 0.9 的反思门槛，所以辩论跑完一定还会进一次反思——这是有意的串联，不是漏判。
				 3. 代价是这个数字不再表示测量结果，只表示「这一步跑过了」；凡是拿它当质量信号的地方都要知道这一点。
			*/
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
