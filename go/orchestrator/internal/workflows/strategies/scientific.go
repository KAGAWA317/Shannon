/*
[CH12][导读] CoT 在全仓只有一个生产调用点，就是这个 700+ 行的科学推理 workflow：它把 CoT 当作假设生成器，而不是最终答案生成器。
 1. 角色：三阶段流水线的第一段——CoT 生成假设、Debate 检验、Tree-of-Thoughts 探索，最后拼成一份结构化报告。
 2. 必看：cotConfig 的装配（模板与步数从配置来）、CoT 调用点、extractHypothesesFromSteps 如何从推理文本里再抠一遍假设。
 3. 可跳过：记忆检索的两个版本开关、pause/cancel 检查点、buildScientificReport 的报告拼装。
 4. 上下游：上游 orchestrator_router 的 scientific 分支（子 workflow 执行）→ 本文件 → 下游 patterns.ChainOfThought → /agent/query。
*/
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
/*
[CH17][导读] 这里的 ToT 不是主角，是四阶段流水线的第三段：先用思维链生成假设，用辩论淘汰，再用树探索胜出假设的影响，最后反思。
 1. 角色：展示同一个 pattern 在另一种语义下的用法——输入不是原始问题，而是被上一阶段改写过的「基于胜出假设，下一步意味着什么」。
 2. 必看：写死的树参数、探索前对上下文的追加（胜出假设、辩论立场、共识标记）、失败时的顶替逻辑。
 3. 可跳过：报告拼装、元数据聚合、流式事件，它们与本 pattern 无关。
 4. 上下游：上游 orchestrator_router 的 scientific 分支 → 本文件 → patterns.ChainOfThought / Debate / TreeOfThoughts / ReflectOnResult。
*/
/*
[CH18][导读] 科学推理是辩论最完整的生产调用点：先让思维链生成若干假设，再让每个假设派一个辩护人上场，最后拿胜出的那个去做后续推演。
 1. 角色：三阶段流水线的第二段，辩论在这里的功能是淘汰假设，不是达成共识。
 2. 必看：辩手数量怎么来的、辩论配置里三个开关的组合、以及辩论结果被谁消费。
 3. 可跳过：记忆检索、暂停检查点、报告拼装，它们与辩论本身无关。
 4. 上下游：上游路由把任务交给本 workflow → 本文件 → 下游辩论函数，胜出立场再喂给树搜索。
*/
func ScientificWorkflow(ctx workflow.Context, input TaskInput) (TaskResult, error) {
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

	/*
		[CH12][★核心] 这里是 CoT 参数的唯一生产装配点：步数取自科学 workflow 的假设条数，解释与展示两个开关都打开——全仓只有这里打开它们。
		 1. 步数来源是三处默认值的叠加：代码兜底 3、配置文件写 5，最终生效的是配置层的 5，两者不一致但都不报错。
		 2. 打开解释意味着那条「置信度低于 0.7 就重问」的保险丝在这个 workflow 里是活的，代价是可能多一次完整调用。
		 3. 打开展示意味着最终答案字符串会被拼成「推理：… 最终答案：…」的形式，答案与过程混在一个字段里。
		 4. 模型档位从上层 Options 继承，没写时由 CoT 自己兜底成 medium。
	*/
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

	/*
		[CH12][!坑点] 自定义模板里同时有 %s 与 %d 两个格式化占位符，而构建函数只做 {query} 的字符串替换，这两个符号会原样发给模型。
		 1. 触发条件：每一次科学推理任务。传进去的查询本身已经是「生成恰好 N 个假设，针对：原文」的完整句子，再填进模板的 {query} 位置，于是出现两层「生成…假设」叠在一起，后面还挂着字面量 %s 与「列出恰好 %d 条」。
		 2. 静默后果：模型收到一段自相矛盾的指令，通常仍会输出看起来像假设的文本，所以任务成功、指标正常，只有输出质量悄悄变差；没有人会去读那段 prompt。
		 3. 业界标准：模板渲染要么统一走格式化（并要求调用方转义），要么统一走占位符替换；混用两套语法必然留下没被替换的字面量。OpenAI 与 Anthropic 的模板都只支持一种。
		 4. 生产规避：模板里只用一种占位符，并在构建后断言结果中不含 %s、%d、{ 等残留字符，命中就记 error 而不是照发。
	*/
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
	/*
		[CH12][★核心] 假设是第二次解析出来的：先在最终答案里按行找含 hypothesis 的行、按冒号切出内容，不够 3 条再去步骤集里找一遍。
		 1. 阈值 3 是写死的，与配置里的假设条数无关；配成 5 条也不会补齐到 5 条，只有 0 条时才会退化成「直接拿前 3 步当假设」。
		 2. 依赖模型输出英文单词 hypothesis，中文写「假设一：」的模型会让这里一条都抽不到，然后静默走兜底。
		 3. 也就是说，CoT 的步骤解析与假设解析是两套独立的字符串约定，任何一套失配都不会报错，只会让下游 Debate 拿到更少的对手。
	*/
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
	/*
		[CH18][!避坑] 辩手数量完全由上游的字符串解析结果决定：从思维链的答案里按行抠出几条假设，就有几个辩手。
		 1. 解析不出假设时先退化成拿前 3 步推理当假设；连步骤都空，才会落到辩论内部的三个默认视角——两种兜底都不报错，场上辩的已经不是那批假设。
		 2. 收益是流水线不会因为一次解析失配而中断；代价是「没有假设」与「三个假设」在下游看起来一样，都是三个人在说话。
		 3. 这类「解析失败就兜底」的接法必须配一条可观测信号，否则质量下降永远查不出来。
	*/
	perspectives := make([]string, 0, len(hypotheses))
	for i := range hypotheses {
		perspectives = append(perspectives, fmt.Sprintf("hypothesis_%d_advocate", i+1))
	}

	/*
		[CH18][★核心] 这里的配置决定了辩论的形态：辩手数等于上游解析出的假设条数，轮数取科学流程的最大迭代数，视角名是「第几个假设的辩护人」。
		 1. 三个开关的组合是「不要求共识、开主持人、开投票」——由于主持人优先，投票被短路，实际生效的是字符串综合；而共识判定被关掉，所以永远跑满轮数。
		 2. 辩手不是「不同立场的人」，而是「不同假设的代言人」：每个人被要求为自己的假设找证据、攻击别人的假设，这比通用辩论更接近同行评审。
		 3. 收益是把假设筛选变成了一次可并行的对抗；代价是胜负由关键词密度决定，措辞更学术的假设会赢，而不是更可能正确的那个。
	*/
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

	/*
		[CH17][★核心] 这套参数是写死的：深度三、广度二、节点预算十、关掉回溯，只有剪枝阈值跟着配置走。
		 1. 与 exploratory 的差别不是随手写的：这里的探索是流水线的第三段，前面已经花掉两次大调用，留给树的预算必须可预测，不能随配置膨胀。
		 2. 广度二、深度三、预算十意味着最多五轮展开，树很小；它被当成「补几个角度」的工具，而不是主搜索。
		 3. 关掉回溯也一致：回溯只在队列还有剩余节点时才有意义，而预算十在深度三的二叉树上刚好够铺满，剩不下什么可回看的。
	*/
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
		/*
			[CH17][!避坑] 树探索失败时，这里用辩论的最终立场顶替，并把置信度写成 0.7，让流水线继续走到反思与报告。
			 1. 思路是对的：第三段是增强项，不该因为它挂掉就让前两段的成果一起作废，尤其前面已经付过两次大调用的钱。
			 2. 0.7 只影响报告里印出的置信度：科学流程的反思是无条件执行的，不看这个数，所以顶替本身不会再额外触发补救。
			 3. 需要留意的是这个分支依赖 ToT 返回错误，而 ToT 实际从不返回错误；真正会发生的失败是「零分支但成功」，那条路不会走到这里。
		*/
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
		/*
			[CH12][→下一站] 三阶段跑完后 token 汇总写回会话，注意乘 3 是写死的估算——每个假设按三次调用记，与实际调用次数无关。
			 1. 跨进程这一跳的真相是：Go 只发一个查询字符串加模式，真正的分步完全由 prompt 决定，Python 侧拿不到任何「这是推理任务」的结构化信号。
			 2. 下一站：python/llm-service/llm_provider/base.py :: CompletionRequest | 跨边界字段变化：AgentExecutionInput.Mode("reasoning") -> AgentQuery.mode -> 档位推导只剩 small/medium/large 三档，thinking 与 reasoning_effort 在该路径上恒为空。
		*/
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
/*
[CH12][跳过] 此处到文件末尾为报告拼装的非主线逻辑，阅读时直接跳过——它把假设、辩论文本、置信度按固定小标题排版成 Markdown。
 1. 值得记的只有一处：报告里的置信度直接取 Tree-of-Thoughts 的分数，与 CoT 那个词频分数不是同一个来源。
 2. 结论：它只影响最终呈现，不参与任何判定，读它不会帮你理解推理是怎么产生的。
*/
func buildScientificReport(
	query string,
	hypotheses []string,
	debateResult *patterns.DebateResult,
	totResult *patterns.TreeOfThoughtsResult,
	finalSynthesis string,
	confidence float64,
) string {
	var report strings.Builder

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
