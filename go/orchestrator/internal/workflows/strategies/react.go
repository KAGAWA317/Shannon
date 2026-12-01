/*
[CH02][导读] 这一层只做一次性准备与收尾，循环本身不在这里——先认清边界，才不会把超时和预算记在错的层上。
 1. 角色：取配置、拉分层记忆与会话记忆、超长历史先压缩、调 patterns.ReactLoop、必要时追加一次反思、最后写 session 与查询记录。
 2. 必看：ReactWorkflow（整体节奏）、activityOptions（只覆盖本层辅助 activity）、reactConfig（配置真源与静默回落）、Iterations>5 的反思分支。
 3. 可跳过：citations 组装、RecordPatternMetrics、token 60/40 估算、WORKFLOW_COMPLETED 事件发射。
 4. 上下游：上游是 orchestrator_router 的 routeStrategyWorkflow；下游是 patterns.ReactLoop 与 activities 里的记忆/压缩/落库。
*/
package strategies

import (
	"fmt"
	"maps"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/formatting"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metadata"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/control"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/patterns"
)

// ReactWorkflow uses the extracted React pattern for step-by-step problem solving.
// ReactWorkflow 使用抽出的 React 模式，逐步拆解问题。
// It leverages the Reason-Act-Observe loop with optional reflection.
// 借助 Reason-Act-Observe 循环，并可选地做 reflection。
/*
[CH02][★核心] 外层 workflow 一行工具调用都没有，它只负责把输入备齐、把输出收口。
 1. 分工：REASON/ACT 的循环体在 patterns 里，外层拿到的是 Iterations 与 TokensUsed 这两个汇总数字，看不到单次工具调用。
 2. 状态：本函数里所有 map 与切片都在重放时重建，唯一跨进程的状态是 Temporal Event History；因此这里禁止出现随机数、时间戳、外部读。
 3. 代价：外层无法对单轮做重试或降级——它只能整体重跑，这也是「外层放 Temporal 换重放能力、放弃细粒度」的具体体现。
*/
/*
[CH07][导读] 上下文在进入循环之前就被定型：先取记忆，再决定要不要压缩，最后把 history 整包交给 ReAct——循环里的每一轮都复用这份底稿。
 1. 角色：本文件是 ReAct 策略的外壳，三件与上下文有关的事都在这里发生——分层记忆注入、压缩闸门、history 转字符串。
 2. 必看：110–155 的记忆开关优先级（分层赢，会话记忆只在分层关闭时跑）、157–209 的压缩四步（判断、压缩、写向量库、更新状态）、189 行的目标大小。
 3. 可跳过：引用组装、token 六四估算、反思分支，它们不改上下文。
 4. 上下游：上游是 orchestrator_router 的策略路由；下游是 patterns.ReactLoop 与 activities 里的记忆、压缩 activity。
*/
func ReactWorkflow(ctx workflow.Context, input TaskInput) (TaskResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting ReactWorkflow with pattern",
		"query", input.Query,
		"session_id", input.SessionID,
		"version", "v2",
	)

	// Determine workflow ID for event streaming
	// 确定用于事件流式推送的 workflow ID
	workflowID := input.ParentWorkflowID
	if workflowID == "" {
		workflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
	}

	// Configure activity options
	// 配置 activity 选项
	/*
		[CH02][!坑点] 这里的 3 分钟 / 2 次重试只管本层的辅助 activity，管不到模型调用。
		 1. 事实：REASON、ACT、synthesis 在 patterns 里各自重新 WithActivityOptions，用 5 分钟 / 3 次覆盖；最近一次设置才生效。
		 2. 后果：想调模型超时来改这里完全无效，只会改坏记忆检索与落库的重试次数；全仓同一概念存在三套超时（5min/3min/5s），只能靠读代码区分。
		 3. 业界做法：Temporal 项目通常把超时策略集中定义并按调用类型派生，而不是每层各写一份；至少要在命名上标明服务对象。
		 4. 规避：调参前先 grep WithActivityOptions，确认目标 activity 由哪一层发起。
	*/
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: 3 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 2,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	// Initialize control signal handler for pause/resume/cancel
	// 初始化用于 pause/resume/cancel 的控制信号处理器
	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	// Skip SSE emissions when running as child workflow (parent already emits)
	// 作为子 workflow 运行时跳过 SSE 推送（父 workflow 已经在推送）
	controlHandler := &control.SignalHandler{
		WorkflowID:  workflowID,
		AgentID:     "react",
		Logger:      logger,
		EmitCtx:     emitCtx,
		SkipSSEEmit: input.ParentWorkflowID != "",
	}
	controlHandler.Setup(ctx)

	// Load configuration
	// 加载配置
	var config activities.WorkflowConfig
	configActivity := workflow.ExecuteActivity(ctx,
		activities.GetWorkflowConfig,
	)
	if err := configActivity.Get(ctx, &config); err != nil {
		logger.Warn("Failed to load config, using defaults", "error", err)
		config = activities.WorkflowConfig{
			ReactMaxIterations:     10,
			ReactObservationWindow: 3,
		}
	}

	// Prepare base context
	// 准备基础 context
	baseContext := make(map[string]any)
	maps.Copy(baseContext, input.Context)
	/*
		[CH09][!坑点] 两次 maps.Copy 的先后决定了谁赢：先拷 input.Context（本次请求），再拷 input.SessionCtx（会话里存的），后者覆盖前者。
		 1. 触发条件：会话 context 里存过 model_tier、provider_override、research_strategy 这类键，而用户这次请求显式传了不同的值。结果是以会话里的旧值为准，请求被无视。
		 2. 静默后果：用户手动切模型不生效，且没有任何日志——ctxMap 里明明有值，被覆盖后没人记录。排查时会怀疑前端没传，其实传了。
		 3. 对照：同一个仓库里 task.go 的规则是「top-level wins」（请求顶层覆盖 preset），到了 workflow 这一层反过来。两处规则不一致，读代码的人很容易按错的那份理解。
		 4. 规避：会话级默认值应该只在请求没有该键时才补（if _, ok := baseContext[k]; !ok），而不是无条件覆盖。
	*/
	maps.Copy(baseContext, input.SessionCtx)
	if input.ParentWorkflowID != "" {
		baseContext["parent_workflow_id"] = input.ParentWorkflowID
	}

	// Memory retrieval with gate precedence (hierarchical > simple session)
	// 记忆检索的开关优先级（hierarchical > simple session）
	hierarchicalVersion := workflow.GetVersion(ctx, "memory_retrieval_v1", workflow.DefaultVersion, 1)
	sessionVersion := workflow.GetVersion(ctx, "session_memory_v1", workflow.DefaultVersion, 1)

	if hierarchicalVersion >= 1 && input.SessionID != "" {
		// Use hierarchical memory (combines recent + semantic)
		// 使用分层记忆（组合 recent + semantic）
		var hierMemory activities.FetchHierarchicalMemoryResult
		_ = workflow.ExecuteActivity(ctx, activities.FetchHierarchicalMemory,
			activities.FetchHierarchicalMemoryInput{
				Query:        input.Query,
				SessionID:    input.SessionID,
				TenantID:     input.TenantID,
				RecentTopK:   5,    // Fixed for determinism 注：为保确定性固定取值
				SemanticTopK: 5,    // Fixed for determinism 注：为保确定性固定取值
				Threshold:    0.75, // Fixed semantic threshold 注：固定的语义阈值
			}).Get(ctx, &hierMemory)

		if len(hierMemory.Items) > 0 {
			baseContext["agent_memory"] = hierMemory.Items
			logger.Info("Injected hierarchical memory into React context",
				"session_id", input.SessionID,
				"memory_items", len(hierMemory.Items),
				"sources", hierMemory.Sources,
			)
		}
	} else if sessionVersion >= 1 && input.SessionID != "" {
		// Fallback to simple session memory if hierarchical not enabled
		// 未启用分层记忆时回退到简单 session 记忆
		/*
			[CH07][★核心] 记忆注入是二选一，不是叠加：分层记忆打开就永远不走会话记忆分支，哪怕分层一条都没取到。
			 1. 机制：两个版本闸门各自返回 1（默认版本是 -1，首次执行被记成 1），所以两个分支都算「已启用」；先判断分层，成立就进 if，else-if 根本不执行。
			 2. 后果：分层记忆内部把最近条目与语义检索合并，最近 5 条、语义 5 条，再加摘要；如果向量库没配（默认关闭），它返回空，代码也不会回落到会话记忆——baseContext 里干脆没有 agent_memory。
			 3. 状态：记忆条目来自向量库的相似度检索，不来自会话历史；「上次聊到哪」在这条路径上依赖向量库可用，不是依赖 Postgres。
			 4. 细节：条数与阈值都写死（5、5、0.75，会话记忆那支是 20），注释写的是为了重放确定性——版本闸门之后不能再引入外部读或随机。
		*/
		var sessionMemory activities.FetchSessionMemoryResult
		_ = workflow.ExecuteActivity(ctx, activities.FetchSessionMemory,
			activities.FetchSessionMemoryInput{
				SessionID: input.SessionID,
				TenantID:  input.TenantID,
				TopK:      20, // Fixed for determinism 注：为保确定性固定取值
			}).Get(ctx, &sessionMemory)

		if len(sessionMemory.Items) > 0 {
			baseContext["agent_memory"] = sessionMemory.Items
			logger.Info("Injected session memory into React context",
				"session_id", input.SessionID,
				"memory_items", len(sessionMemory.Items),
			)
		}
	}

	// Context compression (version-gated for determinism)
	// context 压缩（按版本开关控制，保证确定性）
	compressionVersion := workflow.GetVersion(ctx, "context_compress_v1", workflow.DefaultVersion, 1)
	/*
		[CH07][★核心] 压缩的第一道闸是消息条数：少于等于 20 条历史，连估算都不做——一条五十万字的单条消息永远不会触发压缩。
		 1. 条件：版本闸门通过（新 workflow 恒为真）、SessionID 非空、历史超过 20 条；三者同时成立才进估算。
		 2. 数据来源：History 是 server/service.go:817 从 session 里取的最近 N 条（默认 50，夹在 5 到 200 之间），不是客户端这次传的；所以压的是服务端记住的历史，不是本次请求体。
		 3. 后果：长文档型会话（一条消息塞满 PDF 文本）永远不压缩，直接撞后面的 prompt 上限；反过来，20 条很短的消息会反复触发判断，只能靠 30 分钟限流压住。
		 4. 业界做法：Anthropic 的压缩按 token 触发，与条数无关；OpenAI 的截断也按 token 预算。条数只能当粗筛，不能当唯一条件。
	*/
	/*
		[CH09][跳过] 这段是压缩的闸门，不是压缩本身：历史条数大于 20、并且 session 非空，才会去问 CheckCompressionNeeded。
		 1. 只需要记住边界：20 条以下永远不压缩；是否真的压缩由另一个 Activity 决定，跟这里的历史读取无关。压缩算法、摘要怎么存、怎么注入下一轮，不在本章范围。
		 2. 与本章的关系只有一句：压缩发生在「历史已经取出来」之后、「交给 ReactLoop」之前，所以它改的是同一份 input.History 的副本，Redis 里的原文不动。
	*/
	if compressionVersion >= 1 && input.SessionID != "" && len(input.History) > 20 {
		// Check if compression is needed with rate limiting
		// 带限流地检查是否需要压缩
		estimatedTokens := activities.EstimateTokens(convertHistoryForAgent(input.History))
		tierForCompression := "medium"

		var checkResult activities.CheckCompressionNeededResult
		err := workflow.ExecuteActivity(ctx, "CheckCompressionNeeded",
			activities.CheckCompressionNeededInput{
				SessionID:       input.SessionID,
				MessageCount:    len(input.History),
				EstimatedTokens: estimatedTokens,
				ModelTier:       tierForCompression,
			}).Get(ctx, &checkResult)

		if err == nil && checkResult.ShouldCompress {
			logger.Info("Triggering context compression in React workflow",
				"session_id", input.SessionID,
				"reason", checkResult.Reason,
				"message_count", len(input.History),
			)

			// Compress context via activity
			// 通过 activity 压缩 context
			/*
				[CH07][★核心] 压缩目标写死为窗口的 37.5%，触发线是 75%——先到四分之三才动手，一次压到八分之三。
				  1. 算术：medium 档窗口 32000，触发线 24000，目标 12000；small 是 6000 与 3000，large 是 96000 与 48000。
				  2. 变形：这个数字原样进压缩 Activity 的入参，再原样进 HTTP body；Python 侧把它当生成上限用，不是当「摘要长度上限」用——同一个名字在两端含义不同。
				  3. 缺口：触发线的 0.75 在 CheckCompressionNeeded 里另写一份，两处没有共享常量；simple 流程走的是可配比例版本，ReAct 这条路径完全不读压缩比例环境变量。
				  4. 后果：运维改了环境变量里的触发比例，只有 simple 流程生效，ReAct 仍然固定 0.75 与 0.375。
			*/
			var compressResult activities.CompressContextResult
			err = workflow.ExecuteActivity(ctx, activities.CompressAndStoreContext,
				activities.CompressContextInput{
					SessionID:        input.SessionID,
					History:          convertHistoryMapForCompression(input.History),
					TargetTokens:     int(float64(activities.GetModelWindowSize(tierForCompression)) * 0.375),
					ParentWorkflowID: input.ParentWorkflowID,
				}).Get(ctx, &compressResult)

			/*
				[CH07][!坑点] 压缩出来的摘要只被打了日志，没有写回本次请求的上下文——这一轮该发给模型的历史，一条都没少。
				 1. 事实：这个分支里只有 logger.Info 和更新状态两个动作；摘要没有进 baseContext，也没有替换 input.History。
				 2. 对比：simple_workflow.go:298 会把摘要写进 context 的 context_summary 键，并用 shapeHistory 裁成首尾两段；ReAct 这条路径没有对应的两行。
				 3. 后果：压缩对本次回答零收益，只是往向量库写了一条摘要，等下一次请求被分层记忆检索到才可能起作用；那还要向量库可用、相似度过 0.75。
				 4. 更隐蔽的一层：存储标记为假时（向量库未配置、向量生成失败、写入失败）整个分支直接跳过，连状态都不更新，下一次请求会再压一遍。
			*/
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

	// Check for budget configuration
	// 检查 budget 配置
	agentMaxTokens := getBudgetMax(baseContext)

	// Determine model tier based on query complexity
	// 根据 query 复杂度确定 model tier
	modelTier := "medium" // Default for React tasks 注：React 任务的默认值
	// Resolve an approximate concrete model for pricing/metadata; prefer provider override from context
	// 为计费/metadata 解析一个近似具体的 model；优先采用 context 中的 provider override
	providerOverride := ""
	if v, ok := baseContext["provider_override"].(string); ok && strings.TrimSpace(v) != "" {
		providerOverride = strings.ToLower(strings.TrimSpace(v))
	} else if v, ok := baseContext["provider"].(string); ok && strings.TrimSpace(v) != "" {
		providerOverride = strings.ToLower(strings.TrimSpace(v))
	} else if v, ok := baseContext["llm_provider"].(string); ok && strings.TrimSpace(v) != "" {
		providerOverride = strings.ToLower(strings.TrimSpace(v))
	}
	approxModel := ""
	if providerOverride != "" {
		approxModel = pricing.GetPriorityModelForProvider(modelTier, providerOverride)
	}
	if approxModel == "" {
		approxModel = pricing.GetPriorityOneModel(modelTier)
	}
	if approxModel == "" {
		approxModel = modelTier
	}

	// Configure React pattern
	// 配置 React 模式
	/*
		[CH02][★核心] 循环上限有四个来源，这一处只是把配置读进来，读失败就静默用兜底值。
		 1. 链路：GetWorkflowConfig activity 读 config/shannon.yaml（15 / 5），失败则回落 10 / 3，再往下才是 patterns 里的默认值。
		 2. 后果：配置文件写错或 activity 超时，任务不会报错，只是默默按 10 / 3 跑；从外部完全看不出上限被降级。
		 3. 真边界：Go 这边 10 只是外壳上限，真正截断工具循环的是 Python 的 3 轮 / 5 次调用——两个数字互不知情。
	*/
	/*
		[CH09][导读] React 策略的装配处：把 TaskInput 摊成 ReactLoop 要的六个参数，历史在这里从结构体数组变成字符串数组，之后就再也回不去了。
		 1. 角色：读配置、合并 context、拉记忆、判断要不要压缩、跑 ReactLoop、最后把结果写回 session。历史只是它转交的若干入参之一。
		 2. 必看：maps.Copy 的两次合并（谁覆盖谁）、convertHistoryForAgent(input.History) 这一个调用点、以及 History 长度小于等于 20 时压缩逻辑根本不进。
		 3. 可跳过：记忆检索的两个分支（hierarchical / session）——它们注入的是 agent_memory，不是对话历史；压缩的判定与算法属于另一条线，这里只看闸门条件。
		 4. 上下游：上游 orchestrator_router.go 的 convertToStrategiesInput → 本文件 → 下游 patterns.ReactLoop（每次迭代都把同一份 history 交给 agent）。
	*/
	reactConfig := patterns.ReactConfig{
		MaxIterations:     config.ReactMaxIterations,
		MinIterations:     1,
		ObservationWindow: config.ReactObservationWindow,
		MaxObservations:   100, // Safety limit 注：安全上限
		MaxThoughts:       50,  // Safety limit 注：安全上限
		MaxActions:        50,  // Safety limit 注：安全上限
	}

	reactOpts := patterns.Options{
		BudgetAgentMax: agentMaxTokens,
		SessionID:      input.SessionID,
		UserID:         input.UserID,
		EmitEvents:     true,
		ModelTier:      modelTier,
		Context:        baseContext,
	}

	// Check pause/cancel before React loop execution
	// 执行 React 循环前检查 pause/cancel
	if err := controlHandler.CheckPausePoint(ctx, "pre_execution"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Execute React loop
	// 执行 React 循环
	logger.Info("Executing React loop pattern",
		"max_iterations", reactConfig.MaxIterations,
		"observation_window", reactConfig.ObservationWindow,
	)

	/*
		[CH02][→下一站] 下一站：go/orchestrator/internal/workflows/patterns/react.go :: ReactLoop | 跨边界字段变化：ReactConfig{MaxIterations,MinIterations,ObservationWindow} + Options{BudgetAgentMax,SessionID,UserID,ModelTier} -> 循环入参
	*/
	/*
		[CH07][→下一站] 从这里开始，上下文交给循环：history 被转成「角色: 内容」的字符串数组，baseContext 原样带进去，每轮再各自拼一份。
		 1. 变形：转换函数把换行替换成字面的反斜杠 n，再拼成「user: ...」；到 Python 侧再按冒号加空格切回角色与内容，只有 user 与 assistant 两种角色能活下来。
		 2. 下一站：go/orchestrator/internal/workflows/patterns/react.go::ReactLoop —— 每轮重建 reasonContext，只带最近三条（配置里是五条）观测。
		 3. 注意：baseContext 在这里是浅拷贝，循环里对 reasonContext 的写入不会污染它，但切片类型的值是共享底层数组的。
	*/
	reactResult, err := patterns.ReactLoop(
		ctx,
		input.Query,
		baseContext,
		input.SessionID,
		/*
			[CH09][★核心] 历史在这里被压成 []string：每条消息变成「role: content」一行，content 里的换行先被替换成字面量 \n。结构化的 role 字段到此消失。
			 1. 机制：convertHistoryForAgent 逐条 fmt.Sprintf("%s: %s", msg.Role, content)。到 Python 那边要靠 split(": ", 1) 把 role 再切出来，切不出来就整条丢掉。
			 2. 为什么这么传：ReactLoop 的 history 参数是 []string，AgentExecutionInput.History 也是 []string，一路到 agent-core 的 SessionContext 都是字符串。整条链路没有一处用结构化消息，因为跨 gRPC 传 map 要额外定义 proto。
			 3. 代价：content 里只要出现换行、冒号、或者本身长得像「user: ...」，编码和还原就可能对不上；model 看到的历史是纯文本块，不是 messages 数组，无法利用 provider 的 role 语义（比如把历史标成 assistant 以触发缓存）。
			 4. 状态落点：这份字符串数组只活在 Activity 入参里，进 Temporal 的 payload、随 Event History 重放，不进 Redis。Redis 里存的始终是结构化 Message。
		*/
		convertHistoryForAgent(input.History),
		reactConfig,
		reactOpts,
	)

	if err != nil {
		logger.Error("React loop failed", "error", err)
		return TaskResult{
			Success:      false,
			ErrorMessage: fmt.Sprintf("React loop failed: %v", err),
		}, err
	}

	// Check pause/cancel before reflection
	// reflection 前检查 pause/cancel
	if err := controlHandler.CheckPausePoint(ctx, "pre_reflection"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Optional: Apply reflection for quality improvement on complex results
	// 可选：对复杂结果应用 reflection 以提升质量
	finalResult := reactResult.FinalResult
	qualityScore := 0.5
	totalTokens := reactResult.TotalTokens
	reflectionTokens := 0

	/*
		[CH02][★核心] 反思不是循环的一环，而是循环结束后按轮次决定要不要多付一次 LLM 调用。
		 1. 条件：只有轮次 >5 才反思，于是简单任务永不自评，绕圈的任务才补一刀。
		 2. 语义：反思拿到的输入只有最终结果，看不到过程；它能改文风与结构，改不了「查错了方向」。
		 3. 失败处理：反思报错只 Warn 并沿用原结果，等于质量兜底其实没有兜底。
	*/
	if reactResult.Iterations > 5 { // Complex task that needed many iterations 注：需要多轮迭代的复杂任务
		logger.Info("Applying reflection for quality improvement",
			"iterations", reactResult.Iterations,
		)

		reflectionConfig := patterns.ReflectionConfig{
			Enabled:             true,
			MaxRetries:          1, // Single reflection pass for React 注：React 只做一次 reflection
			ConfidenceThreshold: 0.7,
			Criteria:            []string{"completeness", "correctness", "clarity"},
			TimeoutMs:           30000,
		}

		reflectionOpts := patterns.Options{
			BudgetAgentMax: agentMaxTokens,
			SessionID:      input.SessionID,
			UserID:         input.UserID,
			ModelTier:      modelTier,
		}

		// Convert React result to agent result for reflection
		// 把 React 结果转成 agent 结果，供 reflection 使用
		approxModelRefl := pricing.GetPriorityOneModel(modelTier)
		if approxModelRefl == "" {
			approxModelRefl = modelTier
		}
		agentResults := []activities.AgentExecutionResult{
			{
				AgentID:    "react-agent",
				Response:   reactResult.FinalResult,
				TokensUsed: reactResult.TotalTokens,
				Success:    true,
				ModelUsed:  approxModelRefl,
			},
		}

		improvedResult, score, reflTokens, err := patterns.ReflectOnResult(
			ctx,
			input.Query,
			reactResult.FinalResult,
			agentResults,
			baseContext,
			reflectionConfig,
			reflectionOpts,
		)

		if err == nil {
			finalResult = improvedResult
			qualityScore = score
			reflectionTokens = reflTokens
			totalTokens += reflectionTokens
			logger.Info("Reflection improved quality",
				"score", qualityScore,
				"tokens", reflectionTokens,
			)
		} else {
			logger.Warn("Reflection failed, using original result", "error", err)
		}
	}

	// Optional: collect citations and append Sources section when enabled
	// 可选：启用时收集引用并追加 Sources 段落
	var collectedCitations []metadata.Citation
	if v, ok := baseContext["enable_citations"].(bool); ok && v {
		var resultsForCitations []any
		for _, ar := range reactResult.AgentResults {
			var toolExecs []any
			if len(ar.ToolExecutions) > 0 {
				for _, te := range ar.ToolExecutions {
					toolExecs = append(toolExecs, map[string]any{
						"tool":    te.Tool,
						"success": te.Success,
						"output":  te.Output,
						"error":   te.Error,
					})
				}
			}
			resultsForCitations = append(resultsForCitations, map[string]any{
				"agent_id":        ar.AgentID,
				"tool_executions": toolExecs,
				"response":        ar.Response,
			})
		}
		now := workflow.Now(ctx)
		citations, _ := metadata.CollectCitations(resultsForCitations, now, 0)
		if len(citations) > 0 {
			collectedCitations = citations
			var b strings.Builder
			for i, c := range citations {
				idx := i + 1
				title := c.Title
				if title == "" {
					title = c.Source
				}
				if c.PublishedDate != nil {
					fmt.Fprintf(&b, "[%d] %s (%s) - %s, %s\n", idx, title, c.URL, c.Source, c.PublishedDate.Format("2006-01-02"))
				} else {
					fmt.Fprintf(&b, "[%d] %s (%s) - %s\n", idx, title, c.URL, c.Source)
				}
			}
			citationList := strings.TrimRight(b.String(), "\n")
			finalResult = formatting.FormatReportWithCitations(finalResult, citationList)
		}
	}

	// Update session with results (include per-agent usage for accurate cost)
	// 用结果更新 session（带上每个 agent 的用量，以便准确计算成本）
	if input.SessionID != "" {
		var updRes activities.SessionUpdateResult
		// Build per-agent usage from pattern loop results
		// 从 pattern 循环结果构造每个 agent 的用量
		usages := make([]activities.AgentUsage, 0, len(reactResult.AgentResults))
		for _, ar := range reactResult.AgentResults {
			usages = append(usages, activities.AgentUsage{Model: ar.ModelUsed, Tokens: ar.TokensUsed, InputTokens: ar.InputTokens, OutputTokens: ar.OutputTokens})
		}
		err = workflow.ExecuteActivity(ctx,
			constants.UpdateSessionResultActivity,
			activities.SessionUpdateInput{
				SessionID:  input.SessionID,
				Result:     finalResult,
				TokensUsed: totalTokens,
				AgentsUsed: reactResult.Iterations * 2, // Reasoner + Actor per iteration 注：每轮 Reasoner + Actor 两个 agent
				AgentUsage: usages,
			}).Get(ctx, &updRes)

		if err != nil {
			logger.Error("Failed to update session", "error", err)
		}

		// Persist to vector store (await result to prevent race condition)
		// 持久化到向量库（等待结果以避免竞态）
		_ = workflow.ExecuteActivity(ctx,
			activities.RecordQuery,
			activities.RecordQueryInput{
				SessionID: input.SessionID,
				UserID:    input.UserID,
				Query:     input.Query,
				Answer:    finalResult,
				Model:     approxModel,
				Metadata: map[string]any{
					"workflow":      "react_v2",
					"iterations":    reactResult.Iterations,
					"quality_score": qualityScore,
					"thoughts":      len(reactResult.Thoughts),
					"actions":       len(reactResult.Actions),
					"observations":  len(reactResult.Observations),
					"tenant_id":     input.TenantID,
				},
				RedactPII: true,
			}).Get(ctx, nil)
	}

	logger.Info("ReactWorkflow completed successfully",
		"total_tokens", totalTokens,
		"quality_score", qualityScore,
		"iterations", reactResult.Iterations,
	)

	// Record pattern metrics (fire-and-forget)
	// 记录 pattern 指标（fire-and-forget）
	metricsCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
	})
	_ = workflow.ExecuteActivity(metricsCtx, "RecordPatternMetrics", activities.PatternMetricsInput{
		Pattern:      "react",
		Version:      "v2",
		AgentCount:   reactResult.Iterations * 2, // Reasoner + Actor per iteration 注：每轮 Reasoner + Actor 两个 agent
		TokensUsed:   totalTokens,
		WorkflowType: "react",
	}).Get(ctx, nil)

	// Aggregate tool errors from React agent results
	// 汇总 React agent 结果中的工具错误
	var toolErrors []map[string]string
	for _, ar := range reactResult.AgentResults {
		if len(ar.ToolExecutions) == 0 {
			continue
		}
		for _, te := range ar.ToolExecutions {
			if !te.Success || (te.Error != "") {
				toolErrors = append(toolErrors, map[string]string{
					"agent_id": ar.AgentID,
					"tool":     te.Tool,
					"error":    te.Error,
				})
			}
		}
	}

	meta := map[string]any{
		"version":       "v2",
		"iterations":    reactResult.Iterations,
		"quality_score": qualityScore,
		"thoughts":      len(reactResult.Thoughts),
		"actions":       len(reactResult.Actions),
		"observations":  len(reactResult.Observations),
	}
	if len(collectedCitations) > 0 {
		out := make([]map[string]any, 0, len(collectedCitations))
		for _, c := range collectedCitations {
			out = append(out, map[string]any{
				"url":               c.URL,
				"title":             c.Title,
				"source":            c.Source,
				"credibility_score": c.CredibilityScore,
				"quality_score":     c.QualityScore,
			})
		}
		meta["citations"] = out
	}
	if len(toolErrors) > 0 {
		meta["tool_errors"] = toolErrors
	}

	// Aggregate agent metadata (model, provider, tokens, cost)
	// 汇总 agent metadata（model、provider、tokens、cost）
	// Note: ReactResult doesn't track per-iteration models; use tier's priority-1 model
	// ReactResult 不跟踪每轮使用的 model，这里取该档位 priority-1 的 model。
	agentResults := []activities.AgentExecutionResult{
		{
			AgentID:      "react-agent",
			ModelUsed:    approxModel,
			TokensUsed:   reactResult.TotalTokens,
			InputTokens:  reactResult.TotalTokens * 6 / 10, // Estimate 60/40 split 注：按 60/40 估算拆分
			OutputTokens: reactResult.TotalTokens * 4 / 10,
			Success:      true,
		},
	}
	agentMeta := metadata.AggregateAgentMetadata(agentResults, reflectionTokens)
	maps.Copy(meta, agentMeta)

	// Align: compute and include estimated cost using centralized pricing
	// 对齐：使用集中式 pricing 计算并写入预估成本
	if totalTokens > 0 {
		meta["cost_usd"] = pricing.CostForTokens(approxModel, totalTokens)
	}

	// Check pause/cancel before completion
	// 完成前检查 pause/cancel
	if err := controlHandler.CheckPausePoint(ctx, "pre_completion"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Emit final clean LLM_OUTPUT for OpenAI-compatible streaming.
	// 为 OpenAI 兼容流式输出推送最终干净的 LLM_OUTPUT。
	// Agent ID "final_output" signals the streamer to always show this content.
	// Agent ID "final_output" 会提示 streamer 始终展示这段内容。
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

	// Emit WORKFLOW_COMPLETED before returning
	// 返回前推送 WORKFLOW_COMPLETED
	_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflowID,
		EventType:  activities.StreamEventWorkflowCompleted,
		AgentID:    "react",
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
