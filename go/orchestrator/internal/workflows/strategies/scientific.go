package strategies

import (
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metadata"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/util"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/control"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/patterns"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// ScientificWorkflow implements hypothesis-driven investigation using patterns
// This workflow generates competing hypotheses with Chain-of-Thought, tests them with Debate,
// and refines understanding through Reflection
// 用 Chain-of-Thought 生成竞争假设，用 Debate 检验，再用 Reflection 收敛认识。
func ScientificWorkflow(ctx workflow.Context, input TaskInput) (TaskResult, error) {
	// [SG2:go6.sci.report-not-verdict] 这个 workflow 产出的是报告而不是被验证过的结论：假设来自 CoT 文本的行解析、胜负取辩论里置信度最高的立场、树只补影响面，把 Overall Confidence 当成假设成立的概率会高估整条链。
	// 四段之间没有结构化契约，任何一段解析失配都只退化成更少的假设或更空的报告，状态仍是 completed；只有 CoT 失败返回 error，辩手单方失败只记 warn，所以报告总能拼出来，调用方从状态上分不出「跑通」与「降级」。
	// 树探索的输入不是原问题，而是改写的「Based on the winning hypothesis: <WinningArgument> / What are the implications …」；WinningArgument 是 Confidence 严格最高的立场，全失败或全为 0 时是空串，树照样带空前提展开且不报错。
	// [SG2:go6.sci.tot-query-rewritten] 树探索的输入不是原问题，而是被改写的「Based on the winning hypothesis: <WinningArgument> / What are the implications …」；把它当成对原问题的再推理会错判树在优化什么。
	// WinningArgument 是辩论里 Confidence 严格最高的那条立场（:473-479 从 0.0 起比大小），全部辩手失败或分数全为 0 时它是空串，树照样带着空前提展开且不报错。
	// 同一条字符串还写进 totContext 的 winning_hypothesis，报告的 Winning Hypothesis 一节读的也是它，而不是 FinalPosition。
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting ScientificWorkflow with patterns",
		"query", input.Query,
		"user_id", input.UserID,
	)

	// Determine workflow ID for event streaming
	// 确定用于事件流的 workflow ID。
	workflowID := input.ParentWorkflowID
	if workflowID == "" {
		workflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
	}

	// Input validation
	// 入参校验。
	if err := validateInput(input); err != nil {
		return TaskResult{
			Success:      false,
			ErrorMessage: err.Error(),
		}, err
	}

	// Load configuration
	// 加载配置。
	config := getWorkflowConfig(ctx)

	// Initialize control signal handler for pause/resume/cancel
	// 初始化 pause/resume/cancel 的控制信号 handler。
	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	// Skip SSE emissions when running as child workflow (parent already emits)
	// 作为子 workflow 运行时跳过 SSE 事件发射（父 workflow 已经发射）。
	controlHandler := &control.SignalHandler{
		WorkflowID:  workflowID,
		AgentID:     "scientific",
		Logger:      logger,
		EmitCtx:     emitCtx,
		SkipSSEEmit: input.ParentWorkflowID != "",
	}
	controlHandler.Setup(ctx)

	// Prepare pattern options
	// 准备 pattern 选项。
	opts := patterns.Options{
		UserID:         input.UserID,
		BudgetAgentMax: getBudgetMax(input.Context),
		ModelTier:      determineModelTier(input.Context, "medium"),
	}

	totalTokens := 0

	// Phase 1: Generate hypotheses using Chain-of-Thought pattern
	// Phase 1：用 Chain-of-Thought pattern 生成假设。
	logger.Info("Phase 1: Generating hypotheses with Chain-of-Thought")

	cotConfig := patterns.ChainOfThoughtConfig{
		MaxSteps:              config.ScientificMaxHypotheses,
		RequireExplanation:    true,
		ShowIntermediateSteps: true,
		ModelTier:             opts.ModelTier,
		PromptTemplate: `Generate {query} distinct, testable hypotheses for: %s
Think step-by-step:
→ What are the key aspects of this problem?
→ What could be different explanations?
→ How can each hypothesis be tested?
Therefore: List exactly %d hypotheses, each starting with "Hypothesis N:"`,
	}

	hypothesisQuery := fmt.Sprintf(
		"Generate exactly %d distinct, testable hypotheses for: %s",
		config.ScientificMaxHypotheses,
		input.Query,
	)

	// Ensure parent workflow ID is included in context for downstream activities
	// 确保父 workflow ID 被写入 context，供下游 activity 使用。
	cotCtx := cloneContextMap(input.Context)
	if input.ParentWorkflowID != "" {
		cotCtx["parent_workflow_id"] = input.ParentWorkflowID
	}

	// Check pause/cancel before execution
	// 执行前检查 pause/cancel。
	if err := controlHandler.CheckPausePoint(ctx, "pre_execution"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Memory retrieval with gate precedence (hierarchical > simple session)
	// memory 检索，按开关优先级（hierarchical > simple session）。
	hierarchicalVersion := workflow.GetVersion(ctx, "memory_retrieval_v1", workflow.DefaultVersion, 1)
	sessionVersion := workflow.GetVersion(ctx, "session_memory_v1", workflow.DefaultVersion, 1)

	var memoryItems []map[string]any
	if hierarchicalVersion >= 1 && input.SessionID != "" {
		// Use hierarchical memory (combines recent + semantic)
		// 使用 hierarchical memory（融合近期与语义记忆）。
		var hierMemory activities.FetchHierarchicalMemoryResult
		_ = workflow.ExecuteActivity(ctx, activities.FetchHierarchicalMemory,
			activities.FetchHierarchicalMemoryInput{
				Query:        input.Query,
				SessionID:    input.SessionID,
				TenantID:     input.TenantID,
				RecentTopK:   5,    // Fixed for determinism 注：为保证确定性固定取值
				SemanticTopK: 5,    // Fixed for determinism 注：为保证确定性固定取值
				Threshold:    0.75, // Fixed semantic threshold 注：固定的语义阈值
			}).Get(ctx, &hierMemory)

		if len(hierMemory.Items) > 0 {
			memoryItems = hierMemory.Items
			cotCtx["agent_memory"] = memoryItems
			logger.Info("Injected hierarchical memory into scientific CoT context",
				"session_id", input.SessionID,
				"memory_items", len(hierMemory.Items),
				"sources", hierMemory.Sources,
			)
		}
	} else if sessionVersion >= 1 && input.SessionID != "" {
		// Fallback to simple session memory if hierarchical not enabled
		// hierarchical 未启用时回退到 simple session memory。
		var sessionMemory activities.FetchSessionMemoryResult
		_ = workflow.ExecuteActivity(ctx, activities.FetchSessionMemory,
			activities.FetchSessionMemoryInput{
				SessionID: input.SessionID,
				TenantID:  input.TenantID,
				TopK:      20, // Fixed for determinism 注：为保证确定性固定取值
			}).Get(ctx, &sessionMemory)

		if len(sessionMemory.Items) > 0 {
			memoryItems = sessionMemory.Items
			cotCtx["agent_memory"] = memoryItems
			logger.Info("Injected session memory into scientific CoT context",
				"session_id", input.SessionID,
				"memory_items", len(sessionMemory.Items),
			)
		}
	}

	cotResult, err := patterns.ChainOfThought(
		ctx,
		hypothesisQuery,
		cotCtx,
		input.SessionID,
		convertHistoryForAgent(input.History),
		cotConfig,
		opts,
	)

	if err != nil {
		logger.Error("Hypothesis generation failed", "error", err)
		return TaskResult{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to generate hypotheses: %v", err),
		}, err
	}

	totalTokens += cotResult.TotalTokens

	// Extract hypotheses from Chain-of-Thought reasoning
	// 从 Chain-of-Thought 推理中抽取假设。
	hypotheses := extractHypothesesFromSteps(cotResult.ReasoningSteps, cotResult.FinalAnswer)

	logger.Info("Generated hypotheses",
		"count", len(hypotheses),
		"confidence", cotResult.Confidence,
	)

	// Check pause/cancel before debate phase
	// debate 阶段前检查 pause/cancel。
	if err := controlHandler.CheckPausePoint(ctx, "pre_debate"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Phase 2: Test competing hypotheses using Debate pattern
	// Phase 2：用 Debate pattern 检验相互竞争的假设。
	logger.Info("Phase 2: Testing hypotheses with multi-agent Debate")

	// Create perspectives for each hypothesis
	// 为每个假设创建 perspective。
	perspectives := make([]string, 0, len(hypotheses))
	for i := range hypotheses {
		perspectives = append(perspectives, fmt.Sprintf("hypothesis_%d_advocate", i+1))
	}

	debateConfig := patterns.DebateConfig{
		NumDebaters:      len(hypotheses),
		MaxRounds:        config.ScientificMaxIterations,
		Perspectives:     perspectives,
		RequireConsensus: false,
		ModeratorEnabled: true,
		VotingEnabled:    true,
		ModelTier:        opts.ModelTier,
	}

	// Prepare debate context with hypotheses
	// 准备带假设的 debate context。
	debateContext := cloneContextMap(input.Context)
	if input.ParentWorkflowID != "" {
		debateContext["parent_workflow_id"] = input.ParentWorkflowID
	}
	debateContext["hypotheses"] = hypotheses
	debateContext["original_query"] = input.Query
	debateContext["confidence_threshold"] = config.ScientificConfidenceThreshold

	// Inject memory into debate context (reuse from earlier fetch)
	// 把 memory 注入 debate context（复用前面取到的结果）。
	if len(memoryItems) > 0 {
		debateContext["agent_memory"] = memoryItems
	}

	debateQuery := fmt.Sprintf(
		"Test and evaluate these competing hypotheses for '%s':\n%s\n"+
			"Each debater should:\n"+
			"1. Present evidence supporting their hypothesis\n"+
			"2. Challenge contradictory hypotheses\n"+
			"3. Acknowledge limitations",
		input.Query,
		strings.Join(hypotheses, "\n"),
	)

	debateResult, err := patterns.Debate(
		ctx,
		debateQuery,
		debateContext,
		input.SessionID,
		convertHistoryForAgent(input.History),
		debateConfig,
		opts,
	)

	if err != nil {
		logger.Error("Hypothesis testing via debate failed", "error", err)
		return TaskResult{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Hypothesis testing failed: %v", err),
		}, err
	}

	totalTokens += debateResult.TotalTokens

	// Check pause/cancel before tree-of-thoughts phase
	// tree-of-thoughts 阶段前检查 pause/cancel。
	if err := controlHandler.CheckPausePoint(ctx, "pre_tree_of_thoughts"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Phase 3: Synthesize findings with Tree-of-Thoughts for exploration
	// Phase 3：用 Tree-of-Thoughts 综合结论并探索。
	logger.Info("Phase 3: Exploring implications with Tree-of-Thoughts")

	totConfig := patterns.TreeOfThoughtsConfig{
		MaxDepth:          3,
		BranchingFactor:   2,
		EvaluationMethod:  "scoring",
		PruningThreshold:  1.0 - config.ScientificConfidenceThreshold,
		ExplorationBudget: 10,
		BacktrackEnabled:  false,
		ModelTier:         opts.ModelTier,
	}

	// Explore implications of winning hypothesis
	// 探索胜出假设的潜在影响。
	totQuery := fmt.Sprintf(
		"Based on the winning hypothesis: %s\n"+
			"What are the implications and next steps for: %s",
		debateResult.WinningArgument,
		input.Query,
	)

	totContext := cloneContextMap(input.Context)
	if input.ParentWorkflowID != "" {
		totContext["parent_workflow_id"] = input.ParentWorkflowID
	}
	totContext["winning_hypothesis"] = debateResult.WinningArgument
	totContext["debate_positions"] = debateResult.Positions
	totContext["consensus_reached"] = debateResult.ConsensusReached

	// Inject memory into ToT context (reuse from earlier fetch)
	// 把 memory 注入 ToT context（复用前面取到的结果）。
	if len(memoryItems) > 0 {
		totContext["agent_memory"] = memoryItems
	}

	// Context compression before Tree-of-Thoughts (version-gated for determinism)
	// Tree-of-Thoughts 之前的 context 压缩（用版本门控保证确定性）。
	compressionVersion := workflow.GetVersion(ctx, "context_compress_v1", workflow.DefaultVersion, 1)
	if compressionVersion >= 1 && input.SessionID != "" && len(input.History) > 20 {
		// Check if compression is needed with rate limiting
		// 检查是否需要压缩，并做限流。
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
			logger.Info("Triggering context compression in scientific workflow",
				"session_id", input.SessionID,
				"reason", checkResult.Reason,
				"message_count", len(input.History),
			)

			// Compress context via activity
			// 通过 activity 压缩 context。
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
				// 在 session 中更新压缩状态。
				var updateResult activities.UpdateCompressionStateResult
				_ = workflow.ExecuteActivity(ctx, "UpdateCompressionStateActivity",
					activities.UpdateCompressionStateInput{
						SessionID:    input.SessionID,
						MessageCount: len(input.History),
					}).Get(ctx, &updateResult)
			}
		}
	}

	totResult, err := patterns.TreeOfThoughts(
		ctx,
		totQuery,
		totContext,
		input.SessionID,
		convertHistoryForAgent(input.History),
		totConfig,
		opts,
	)

	if err != nil {
		logger.Warn("Tree-of-Thoughts exploration failed, using debate result", "error", err)
		// Fall back to debate result
		// 回退到 debate 的结果。
		totResult = &patterns.TreeOfThoughtsResult{
			BestSolution: debateResult.FinalPosition,
			Confidence:   0.7,
		}
	}

	totalTokens += totResult.TotalTokens

	// Check pause/cancel before reflection phase
	// reflection 阶段前检查 pause/cancel。
	if err := controlHandler.CheckPausePoint(ctx, "pre_reflection"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Phase 4: Final quality check with Reflection
	// Phase 4：用 Reflection 做最终质量检查。
	logger.Info("Phase 4: Applying reflection for final synthesis")

	reflectionConfig := patterns.ReflectionConfig{
		Enabled:             true,
		MaxRetries:          2,
		ConfidenceThreshold: config.ScientificConfidenceThreshold,
		Criteria:            []string{"scientific_rigor", "evidence_quality", "logical_consistency"},
		TimeoutMs:           30000,
	}

	// Create comprehensive result for reflection
	// 构造供 reflection 使用的完整结果。
	comprehensiveResult := fmt.Sprintf(
		"Scientific Investigation Results:\n\n"+
			"Hypotheses Tested:\n%s\n\n"+
			"Debate Outcome:\n%s\n\n"+
			"Implications:\n%s\n\n"+
			"Confidence Level: %.2f%%",
		strings.Join(hypotheses, "\n"),
		debateResult.FinalPosition,
		totResult.BestSolution,
		totResult.Confidence*100,
	)

	// Mock agent results for reflection
	// 为 reflection 构造 mock 的 agent 结果。
	agentResults := []activities.AgentExecutionResult{
		{
			Response:   comprehensiveResult,
			Success:    true,
			TokensUsed: totalTokens,
		},
	}

	finalResult, finalConfidence, reflectionTokens, err := patterns.ReflectOnResult(
		ctx,
		input.Query,
		comprehensiveResult,
		agentResults,
		totContext,
		reflectionConfig,
		opts,
	)

	if err != nil {
		logger.Warn("Reflection failed, using synthesis result", "error", err)
		finalResult = comprehensiveResult
		finalConfidence = totResult.Confidence
	} else {
		totalTokens += reflectionTokens
	}

	// Build structured scientific report
	// 构建结构化的科学调研报告。
	scientificReport := buildScientificReport(
		input.Query,
		hypotheses,
		debateResult,
		totResult,
		finalResult,
		finalConfidence,
	)

	// Update session
	// 更新 session。
	if input.SessionID != "" {
		if err := updateSession(ctx, input.SessionID, scientificReport, totalTokens, len(hypotheses)*3); err != nil {
			logger.Warn("Failed to update session",
				"error", err,
				"session_id", input.SessionID,
			)
		}
	}

	logger.Info("ScientificWorkflow completed",
		"total_tokens", totalTokens,
		"hypotheses_tested", len(hypotheses),
		"consensus_reached", debateResult.ConsensusReached,
		"final_confidence", finalConfidence,
	)

	// Emit final clean LLM_OUTPUT for OpenAI-compatible streaming.
	// 为兼容 OpenAI 的流式输出发射最终的干净 LLM_OUTPUT。
	// Agent ID "final_output" signals the streamer to always show this content.
	// agent ID 为 "final_output" 时提示 streamer 始终展示这段内容。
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
	// 返回前发射 WORKFLOW_COMPLETED。
	_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflowID,
		EventType:  activities.StreamEventWorkflowCompleted,
		AgentID:    "scientific",
		Message:    activities.MsgWorkflowCompleted(),
		Timestamp:  workflow.Now(ctx),
	}).Get(ctx, nil)

	// Build metadata with agent information
	// 构建包含 agent 信息的 metadata。
	meta := map[string]any{
		"workflow_type":     "scientific",
		"patterns_used":     []string{"chain_of_thought", "debate", "tree_of_thoughts", "reflection"},
		"hypotheses_count":  len(hypotheses),
		"consensus_reached": debateResult.ConsensusReached,
		"final_confidence":  finalConfidence,
		"debate_rounds":     debateResult.Rounds,
		"exploration_depth": totResult.TreeDepth,
	}

	// Aggregate agent metadata (model, provider, tokens, cost)
	// 聚合 agent metadata（model、provider、tokens、cost）。
	// Note: ScientificWorkflow uses multiple patterns without direct agent tracking
	// 注意：ScientificWorkflow 组合多个 pattern，没有直接的 agent 追踪。
	// Estimate based on total tokens
	// 按总 token 数估算。
	modelTierFromContext := "medium" // Default 注：默认值
	if tier, ok := input.Context["model_tier"].(string); ok && tier != "" {
		modelTierFromContext = tier
	}
	mockAgentResults := []activities.AgentExecutionResult{
		{
			AgentID:      "scientific-agent",
			ModelUsed:    modelTierFromContext,
			TokensUsed:   totalTokens,
			InputTokens:  totalTokens * 6 / 10, // Estimate 60/40 split 注：按 60/40 拆分估算
			OutputTokens: totalTokens * 4 / 10,
			Success:      true,
		},
	}
	agentMeta := metadata.AggregateAgentMetadata(mockAgentResults, 0) // No separate synthesis 注：无单独的 synthesis 环节
	maps.Copy(meta, agentMeta)

	// Align: compute and include estimated cost using centralized pricing
	// 对齐：用集中式 pricing 计算并写入估算成本。
	if totalTokens > 0 {
		modelForCost := ""
		if m, ok := meta["model"].(string); ok && m != "" {
			modelForCost = m
		} else {
			modelForCost = pricing.GetPriorityOneModel(modelTierFromContext)
		}
		meta["cost_usd"] = pricing.CostForTokens(modelForCost, totalTokens)
	}

	// Check pause/cancel before completion
	// 完成前检查 pause/cancel。
	if err := controlHandler.CheckPausePoint(ctx, "pre_completion"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	return TaskResult{
		Result:     scientificReport,
		Success:    true,
		TokensUsed: totalTokens,
		Metadata:   meta,
	}, nil
}

// extractHypothesesFromSteps extracts hypotheses from Chain-of-Thought reasoning
// extractHypothesesFromSteps 从 Chain-of-Thought 推理中抽取假设。
func extractHypothesesFromSteps(steps []string, finalAnswer string) []string {
	// [SG2:go6.sci.cot-config-effects] 这里打开了全仓只有这里打开的两个 CoT 开关：RequireExplanation 与 ShowIntermediateSteps 都为 true；前者在置信度严格小于 0.7 时带上一轮步骤再问一次（预算减半、AgentID 换 cot-clarifier，失败静默保留原结果），后者把 FinalAnswer 改写成「Reasoning:<步骤> + Final Answer:<答案>」，下游按行找 hypothesis 时扫到的是整块。
	// 假设是二次解析出来的：先挑 FinalAnswer 里含 hypothesis 的行按 ASCII 冒号切，不足 3 条再扫推理步骤，仍为空拿前 3 步顶替，阈值 3 写死；辩手数 0 补 3、超过 5 截 5，多出的假设仍列进 Hypotheses Tested 却没有辩护人。
	// 树参数写死深度 3、广度 2、节点预算 10、关回溯，只有剪枝阈值随配置；写回会话的 AgentsUsed 是 len(hypotheses)*3，不是真实调用数。
	// [SG2:go6.sci.template-literal-percent] 模板同时挂着 {query}、%s 与 %d，而渲染只做 {query} 的字符串替换：两个百分号占位符原样发给模型，把这段当已格式化好的 prompt 会误判模型收到的指令。
	// 传进来的 query 本身已是「Generate exactly N distinct, testable hypotheses for: 原文」的完整句，填进 {query} 后又套一层同义要求，后面还跟着字面量 %s 与「List exactly %d hypotheses」。
	// 模型通常仍吐出像假设的文本，任务成功、指标正常，只有输出质量变差；改模板要按 ReplaceAll 语义检查残留的 %s、%d。
	// [SG2:go6.sci.hypothesis-parse-threshold] 假设是从文本里二次解析出来的：先在 FinalAnswer 里挑含 hypothesis 的行按冒号切，不足 3 条再扫一遍推理步骤，仍为空才拿前 3 步顶替；把假设当成 CoT 的结构化产出会误判它的来源。
	// 阈值 3 写死、与 max_hypotheses 无关：配 5 条也只有解析出几条算几条，不补齐；第一遍不去重，第二遍才用 ContainsString 排重。
	// 切分只认 ASCII 冒号，中文写「假设一：」的模型一条都抽不到，然后静默改用前 3 步——换一种语言的模型，下游辩手数会从 N 掉到 3。
	// [SG2:go6.sci.debaters-capped-at-five] 辩手数直接取假设条数，但辩论侧会静默改写这个数：0 补成 3、超过 5 截到 5，所以假设配到 6 条以上时后面的假设没有辩护人，报告里却仍列在 Hypotheses Tested 里。
	// 视角按全部假设生成（hypothesis_i_advocate），只有前 NumDebaters 个被取用；解析不出假设时场上辩的是 generateDefaultPerspectives 的三个默认视角，与假设无关。
	// 两条改写路径都不报错、不写日志，「没有假设」「三条假设」「八条假设」在任务状态上完全一样，只能靠报告里的条数与辩手数反推。
	// [SG2:go6.sci.debate-switches] 这三个开关把辩论定成「筛一遍」而不是「谈到一致」：RequireConsensus=false 所以永远跑满轮数（MaxRounds 取 max_iterations，yaml 8，零值补 4），主持人又优先于投票。
	// moderateDebate 是直接 return synthesizePositions 的空壳，VotingEnabled 同时为真也轮不到，Votes 恒为空 map，报告里 Hypothesis Support (Votes) 一节因此永不打印。
	// 胜负不看共识：收尾按各立场 Confidence 取最大（轮内由 calculateArgumentStrength 的词频分给出），措辞更学术的假设更容易赢。
	// [SG2:go6.sci.tot-params-hardcoded] 树参数写死：深度 3、广度 2、节点预算 10、关回溯，只有剪枝阈值随配置（1 - confidence_threshold）；把这里的 ToT 当成可调搜索会误判它的成本与覆盖面。
	// 按 1+2+4 展开，预算 10 在深度 3 的二叉树上用不完，关掉回溯后剩下的预算无处可去；最多七个节点，它只补几个角度，不是主搜索。
	// 阈值吃两份不同的默认：config activity 补 0.75（→0.25），strategy_helpers 的默认写 0.85（→0.15），走哪条默认决定剪枝松紧，两边都不报错。
	// [SG2:go6.sci.tot-fallback-unreachable] 这个 err 分支不可达：TreeOfThoughts 唯一的返回是 result, nil，从不带错误；真正会发生的失败是「零分支但成功」，那条路不经过这里。
	// 顶替换的是 debateResult.FinalPosition 与写死的 0.7，而正常路径的 query 与报告都用 WinningArgument：真走到这里时，报告里的胜出假设与树的前提会来自两个不同字段。
	// 0.7 只进报告的 Overall Confidence 与元数据，反思无条件执行、不看这个数；这条路不改推理，只改一个对外数字。
	// [SG2:go6.sci.agents-count-fabricated] 写回会话的第五个参数是 AgentsUsed 而不是 token：真实用量走 totalTokens，这一格填的是 len(hypotheses)*3，与实际调用次数无关。
	// 实际调用是 1 次 CoT（可能再加 1 次澄清）+ 辩手数×轮数 + 树节点展开 + 1 次反思，乘 3 既不是人数也不是调用数，拿它反推成本必然偏低。
	// 跨进程只传 Query 字符串与 Mode="reasoning" 这个字面量；CompletionRequest 里其实有 reasoning_effort，Go 侧不填它，编排路径上保持 None、模型跑默认推理配置。
	hypotheses := []string{}

	// First check the final answer for structured hypotheses
	// 先检查最终答案里是否有结构化假设。
	lines := strings.SplitSeq(finalAnswer, "\n")
	for line := range lines {
		line = strings.TrimSpace(line)
		if strings.Contains(strings.ToLower(line), "hypothesis") {
			// Extract the hypothesis after the colon
			// 取出冒号之后的假设内容。
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				hypothesis := strings.TrimSpace(parts[1])
				if hypothesis != "" {
					hypotheses = append(hypotheses, hypothesis)
				}
			}
		}
	}

	// If not enough in final answer, check reasoning steps
	// 最终答案中数量不足时，再检查推理步骤。
	if len(hypotheses) < 3 {
		for _, step := range steps {
			if strings.Contains(strings.ToLower(step), "hypothesis") {
				parts := strings.SplitN(step, ":", 2)
				if len(parts) == 2 {
					hypothesis := strings.TrimSpace(parts[1])
					if hypothesis != "" && !util.ContainsString(hypotheses, hypothesis) {
						hypotheses = append(hypotheses, hypothesis)
					}
				}
			}
		}
	}

	// Fallback: if still no hypotheses, use the reasoning steps themselves
	// 兜底：仍然没有假设时，直接用推理步骤本身。
	if len(hypotheses) == 0 && len(steps) > 0 {
		for i, step := range steps {
			if i >= 3 {
				break
			}
			hypotheses = append(hypotheses, step)
		}
	}

	return hypotheses
}

// buildScientificReport creates a structured scientific investigation report
// buildScientificReport 生成结构化的科学调研报告。
func buildScientificReport(
	query string,
	hypotheses []string,
	debateResult *patterns.DebateResult,
	totResult *patterns.TreeOfThoughtsResult,
	finalSynthesis string,
	confidence float64,
) string {
	var report strings.Builder

	// [SG2:go6.sci.report-fields] 报告只做拼装，但它读哪些字段决定了读者看到什么：Winning Hypothesis 取 WinningArgument、置信度取传进来的分数、探索深度与思考数取 totResult。
	// Votes 一节要 len(Votes)>0 才打印，而科学流程走主持人路径、Votes 恒空，这一节永远不出现——读报告的人会以为没有投票环节，实际是投票代码没跑。
	// Implications 直接贴 totResult.BestSolution，树失败时那里是空串或零值，报告仍把它当结论印出来，且不标注来源已降级。
	report.WriteString("# Scientific Investigation Report\n\n")
	fmt.Fprintf(&report, "**Research Question:** %s\n\n", query)

	report.WriteString("## Hypotheses Tested\n\n")
	for i, hypothesis := range hypotheses {
		fmt.Fprintf(&report, "%d. %s\n", i+1, hypothesis)
	}

	report.WriteString("\n## Investigation Results\n\n")
	fmt.Fprintf(&report, "**Winning Hypothesis:** %s\n\n", debateResult.WinningArgument)
	fmt.Fprintf(&report, "**Consensus Reached:** %v\n", debateResult.ConsensusReached)
	fmt.Fprintf(&report, "**Debate Rounds:** %d\n\n", debateResult.Rounds)

	if len(debateResult.Votes) > 0 {
		report.WriteString("### Hypothesis Support (Votes)\n")
		for agent, votes := range debateResult.Votes {
			fmt.Fprintf(&report, "- %s: %d\n", agent, votes)
		}
		report.WriteString("\n")
	}

	report.WriteString("## Implications and Next Steps\n\n")
	report.WriteString(totResult.BestSolution)
	report.WriteString("\n\n")

	report.WriteString("## Final Synthesis\n\n")
	report.WriteString(finalSynthesis)
	report.WriteString("\n\n")

	report.WriteString("## Confidence Assessment\n\n")
	fmt.Fprintf(&report, "**Overall Confidence:** %.1f%%\n", confidence*100)
	fmt.Fprintf(&report, "**Exploration Depth:** %d levels\n", totResult.TreeDepth)
	fmt.Fprintf(&report, "**Total Thoughts Explored:** %d\n", totResult.TotalThoughts)

	return report.String()
}

// convertHistoryMapForCompression converts Message history to map format for compression
// convertHistoryMapForCompression 把 Message history 转成 map 形式，供压缩使用。
func convertHistoryMapForCompression(messages []Message) []map[string]string {
	result := make([]map[string]string, len(messages))
	for i, msg := range messages {
		result[i] = map[string]string{
			"role":    msg.Role,
			"content": msg.Content,
		}
	}
	return result
}
