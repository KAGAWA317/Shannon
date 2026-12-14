package strategies

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/agents"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/formatting"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metadata"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/validation"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/control"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/patterns"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/patterns/execution"
)

// DAGWorkflow uses extracted patterns for cleaner multi-agent orchestration.
// It composes parallel/sequential/hybrid execution patterns with optional reflection.
// DAGWorkflow 使用抽取出的 pattern 实现更清晰的多 agent 编排。
// 组合 parallel/sequential/hybrid 三种执行模式，并可选启用 reflection。
func DAGWorkflow(ctx workflow.Context, input TaskInput) (TaskResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting DAGWorkflow with composed patterns",
		"query", input.Query,
		"session_id", input.SessionID,
		"version", "v2",
	)

	// Determine workflow ID for event streaming
	// 确定用于 event streaming 的 workflow ID
	workflowID := input.ParentWorkflowID
	if workflowID == "" {
		workflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
	}

	// Configure activity options
	// 配置 activity options
	// [SG2:ch.dag.001] 这里声明的五分钟与三次重试只覆盖它自己发起的活动：规划、合成、记账；真正跑 agent 的那几次会在执行器内部重新声明一套更长的选项，把这层整体盖掉。
	// 机制：活动选项随上下文继承，执行器拿到上下文后又设置了一次，于是 agent 的超时变成十分钟；它不是取两者较小值，而是后者直接替换前者。
	// 为什么分开：一次规划或合成是单次模型调用，五分钟足够；一个 agent 可能连续调十几次工具，用五分钟会把正常的长任务判死。
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	// Initialize control signal handler for pause/resume/cancel
	// 初始化 pause/resume/cancel 的控制信号处理逻辑
	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	// Skip SSE emissions when running as child workflow (parent already emits)
	// 作为子 workflow 运行时跳过 SSE 发送（父 workflow 已发送）
	controlHandler := &control.SignalHandler{
		WorkflowID:  workflowID,
		AgentID:     "dag",
		Logger:      logger,
		EmitCtx:     emitCtx,
		SkipSSEEmit: input.ParentWorkflowID != "",
	}
	controlHandler.Setup(ctx)

	// Load workflow configuration
	// 加载 workflow 配置
	var config activities.WorkflowConfig
	configActivity := workflow.ExecuteActivity(ctx, activities.GetWorkflowConfig)
	if err := configActivity.Get(ctx, &config); err != nil {
		logger.Warn("Failed to load config, using defaults", "error", err)
		// Use defaults if config load fails
		// 配置加载失败时使用默认值
		config = activities.WorkflowConfig{
			SimpleThreshold:               0.3,
			MaxParallelAgents:             5,
			ReflectionEnabled:             true,
			ReflectionMaxRetries:          2,
			ReflectionConfidenceThreshold: 0.8,
			ParallelMaxConcurrency:        5,
			HybridDependencyTimeout:       360,
			SequentialPassResults:         true,
			SequentialExtractNumeric:      true,
		}
	}

	// Prepare base context
	// 准备 base context
	baseContext := make(map[string]any)
	maps.Copy(baseContext, input.Context)
	maps.Copy(baseContext, input.SessionCtx)
	// Propagate parent workflow ID to downstream activities (pattern helpers)
	// 把 parent workflow ID 传递到下游 activity（pattern helper）
	if input.ParentWorkflowID != "" {
		baseContext["parent_workflow_id"] = input.ParentWorkflowID
	}

	// Check pause/cancel before decomposition
	// 分解前检查暂停/取消
	if err := controlHandler.CheckPausePoint(ctx, "pre_decomposition"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Step 1: Decompose the task (use preplanned plan if provided)
	// Step 1：分解 task（已有预设计划时直接复用）
	var decomp activities.DecompositionResult
	var err error
	// [SG2:dag.preplanned-gate] 有预设计划就只做值拷贝、不产生 activity；为空才自己调 DecomposeTask，传空 AvailableTools 让 Python 侧从 registry 取工具。
	// 两种启动语义对应两种失败处理：这里分解失败直接返回错误，不造保底计划；router 那边会造一份复杂度 0.1 的计划继续走，读的时候不能互相套用。
	if input.PreplannedDecomposition != nil {
		decomp = *input.PreplannedDecomposition
	} else {
		err = workflow.ExecuteActivity(ctx,
			constants.DecomposeTaskActivity,
			activities.DecompositionInput{
				Query:          input.Query,
				Context:        baseContext,
				AvailableTools: []string{},
			}).Get(ctx, &decomp)

		if err != nil {
			// [SG2:dag.decompose-hard-fail] 自己分解失败时这里直接返回错误，不造保底计划：DAG 的预设计划缺位意味着没有可执行的子任务，继续跑只会得到空结果。
			// 与 router 的「失败就造一个复杂度 0.1 的单子任务」相反；同一句用户请求走两条路，失败表现不同。
			logger.Error("Task decomposition failed", "error", err)
			return TaskResult{
				Success:      false,
				ErrorMessage: fmt.Sprintf("Failed to decompose task: %v", err),
			}, err
		}
	}

	// Validate DAG dependencies for cycles (prevents infinite waits)
	// 校验 DAG 依赖是否有环，避免无限等待。
	if len(decomp.Subtasks) > 1 {
		subtaskInfos := make([]validation.SubtaskInfo, len(decomp.Subtasks))
		for i, st := range decomp.Subtasks {
			subtaskInfos[i] = validation.SubtaskInfo{
				ID:           st.ID,
				Dependencies: st.Dependencies,
			}
		}
		// [SG2:ch.dag.010] 环检测是计划进入执行前的唯一一道结构校验，用 Kahn 拓扑排序实现。
		// 机制：只在子任务数大于 1 时执行；把 ID 与依赖拍平成 SubtaskInfo，跑一遍拓扑排序，检测到环就返回失败、整个任务结束——不会带着环去执行然后挂死。
		// 关键细节：cycle_detection.go 对「依赖了一个不存在的 ID」是跳过而不是报错，自依赖也跳过；所以模型幻觉出来的依赖 ID 能顺利通过这道校验，代价留给后面的等待超时来付。
		if cycleErr := validation.ValidateDAGDependencies(subtaskInfos); cycleErr != nil {
			logger.Error("Cyclic dependency detected in task plan", "error", cycleErr)
			return TaskResult{
				Success:      false,
				ErrorMessage: fmt.Sprintf("Invalid task plan: %v", cycleErr),
			}, cycleErr
		}
	}

	// Check for budget configuration
	// 检查 budget 配置
	agentMaxTokens := getBudgetMax(baseContext)

	modelTier := determineModelTier(baseContext, "medium")
	var totalTokens int
	var agentResults []activities.AgentExecutionResult
	var collectedCitations []metadata.Citation
	// Option trigger: allow disabling citation collection via context flag (default on)
	// 可选开关：允许通过 context flag 关闭引用收集（默认开启）
	enableCitations := true
	if v, ok := baseContext["enable_citations"].(bool); ok {
		enableCitations = v
	}

	// Step 2: Check if task needs tools or has dependencies
	// Step 2：判断 task 是否需要 tool 或存在依赖
	needsTools := false
	for _, subtask := range decomp.Subtasks {
		if len(subtask.SuggestedTools) > 0 || len(subtask.Dependencies) > 0 || len(subtask.Produces) > 0 || len(subtask.Consumes) > 0 {
			needsTools = true
			break
		}
		if len(subtask.ToolParameters) > 0 {
			needsTools = true
			break
		}
	}

	// Simple detection:
	// - Fallback to simple if decomposition returned zero subtasks (LLM/schema hiccup)
	// - Otherwise, only treat as simple when no tools are needed AND it's trivial AND below threshold
	//   A single tool-based subtask should use the pattern path, not the simple activity
	// 分解返回零 subtask（LLM/schema 抖动）时退回 simple；
	// 其余情况仅当无 tool、task 琐碎且低于阈值时才走 simple——单个依赖 tool 的 subtask 应走 pattern 路径。
	// [SG2:ch.dag.002] 简单与复杂的界线不是「几个子任务」，而是「有没有工具」加「复杂度够不够低」：零子任务直接算简单，一个子任务还必须不带任何工具字段才算。
	// 机制：先算形状布尔（零个，或一个且没有建议工具、没有依赖、没有产出与消费）；零个时或运算直接短路，复杂度阈值根本不看，只有「一个且无工具」才还要复杂度低于阈值。
	// router 的同名判断没有这条短路：那边零子任务仍要求复杂度低于阈值，同一份空计划在两条路上结论不同；简单活动只发一次模型调用、不带工具循环，所以只该收无工具的任务。
	simpleByShape := len(decomp.Subtasks) == 0 || (len(decomp.Subtasks) == 1 && !needsTools)
	isSimple := len(decomp.Subtasks) == 0 || (decomp.ComplexityScore < config.SimpleThreshold && simpleByShape)

	// Step 3: Handle simple tasks directly (no tools, trivial plan)
	// Step 3：直接处理 simple task（无 tool、计划琐碎）
	if isSimple {
		logger.Info("Executing simple task",
			"complexity", decomp.ComplexityScore,
			"subtasks", len(decomp.Subtasks),
		)

		simpleAgentName := agents.GetAgentName(workflowID, 0)

		// Execute single agent
		// 执行单个 agent
		var simpleResult activities.ExecuteSimpleTaskResult
		err = workflow.ExecuteActivity(ctx,
			activities.ExecuteSimpleTask,
			activities.ExecuteSimpleTaskInput{
				Query:            input.Query,
				SessionID:        input.SessionID,
				UserID:           input.UserID,
				Context:          baseContext,
				SessionCtx:       input.SessionCtx,
				ParentWorkflowID: input.ParentWorkflowID,
			}).Get(ctx, &simpleResult)

		if err != nil {
			return TaskResult{
				Success:      false,
				ErrorMessage: fmt.Sprintf("Simple execution failed: %v", err),
			}, err
		}

		agentResults = append(agentResults, activities.AgentExecutionResult{
			AgentID:    simpleAgentName,
			Response:   simpleResult.Response,
			TokensUsed: simpleResult.TokensUsed,
			Success:    simpleResult.Success,
		})
		totalTokens = simpleResult.TokensUsed

		// Update session
		// 更新 session
		if input.SessionID != "" {
			_ = updateSessionWithAgentUsage(ctx, input.SessionID, simpleResult.Response, totalTokens, 1, []activities.AgentExecutionResult{{AgentID: simpleAgentName, TokensUsed: simpleResult.TokensUsed, ModelUsed: simpleResult.ModelUsed, Success: true, Response: simpleResult.Response}})
			_ = recordToVectorStore(ctx, input, simpleResult.Response, "simple", decomp.ComplexityScore)
		}

		// Build metadata aligned with other workflows (model/provider/tokens/cost)
		// 构建与其他 workflow 对齐的 metadata（model/provider/tokens/cost）
		meta := map[string]any{
			"complexity_score": decomp.ComplexityScore,
			"mode":             "simple",
			"num_agents":       1,
		}

		// Aggregate agent metadata from the single result to populate model/provider/tokens
		// 从单个结果聚合 agent metadata，补齐 model/provider/tokens
		ar := []activities.AgentExecutionResult{
			{
				AgentID:    simpleAgentName,
				Response:   simpleResult.Response,
				TokensUsed: simpleResult.TokensUsed,
				Success:    simpleResult.Success,
				ModelUsed:  simpleResult.ModelUsed,
			},
		}
		agMeta := metadata.AggregateAgentMetadata(ar, 0)
		maps.Copy(meta, agMeta)

		// Compute cost with centralized pricing when tokens are available
		// token 可用时用统一 pricing 计算 cost
		if totalTokens > 0 {
			modelForCost := ""
			if m, ok := meta["model"].(string); ok && m != "" {
				modelForCost = m
			} else {
				modelForCost = pricing.GetPriorityOneModel(modelTier)
			}
			meta["cost_usd"] = pricing.CostForTokens(modelForCost, totalTokens)
		}

		return TaskResult{
			Result:     simpleResult.Response,
			Success:    true,
			TokensUsed: totalTokens,
			Metadata:   meta,
		}, nil
	}

	// Check pause/cancel before complex execution
	// 复杂执行前检查暂停/取消
	if err := controlHandler.CheckPausePoint(ctx, "pre_execution"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Step 3: Complex multi-agent execution
	// Step 3：复杂多 agent 执行
	logger.Info("Executing complex task with patterns",
		"complexity", decomp.ComplexityScore,
		"subtasks", len(decomp.Subtasks),
		"strategy", decomp.ExecutionStrategy,
	)

	// Emit workflow started event
	// 发送 workflow started event
	emitTaskUpdate(ctx, input, activities.StreamEventWorkflowStarted, "", "")

	// Determine execution strategy
	// 确定执行策略
	// [SG2:ch.dag.003] 计划里的图从来没有被算成「层」：这里只问一句有没有任何一个子任务声明了依赖，有就整份交给依赖执行器，没有就整份并行或串行。
	// 机制：遍历子任务看依赖数组是否为空得到一个布尔，再与计划里写的执行策略做二选一，依赖优先于策略。
	// 为什么不分层：拓扑序在环检测里算过一次就被丢掉，执行器不按层调度，而是每个任务各自等自己的依赖满足——层的效果是运行时自然涌现的，不是预先切好的。
	hasDependencies := false
	for _, subtask := range decomp.Subtasks {
		if len(subtask.Dependencies) > 0 {
			hasDependencies = true
			break
		}
	}

	// Choose execution pattern based on strategy and dependencies
	// 按策略与依赖选择执行 pattern
	// [SG2:wf2.dag-strategy-failopen] 空串在这里被改写成 parallel；往下只有字面量 "sequential" 会进串行分支，其余任何值（拼错、大小写不符、写了 hybrid）都落进 else 走并行，没有白名单也没有告警。
	// 所以 execution_strategy 是 fail-open 的：写错一个字就静默降级成并行，日志与事件里看不出异常；把声明值当成实际调度方式，会误判并发峰值与顺序假设。
	execStrategy := decomp.ExecutionStrategy
	if execStrategy == "" {
		execStrategy = "parallel"
	}

	// [SG2:dag.hybrid-wins] 只要有一个子任务声明了 Dependencies，计划里写的 execution_strategy 就失效，hybrid 无条件胜出，没有任何提示事件。
	// 指标跟着一起失真：RecordPatternMetrics 与 meta.execution_mode 记的都是声明值，依赖触发的 hybrid 在报表里仍记成 parallel 或 sequential。
	if hasDependencies {
		// Use hybrid execution for dependency management
		// 有依赖时使用 hybrid 执行
		logger.Info("Using hybrid execution pattern for dependencies")
		agentResults, totalTokens = executeHybridPattern(
			ctx, decomp, input, baseContext, agentMaxTokens, modelTier, config,
		)
	} else if execStrategy == "sequential" {
		// Use sequential execution
		// 使用 sequential 执行
		logger.Info("Using sequential execution pattern")
		agentResults, totalTokens = executeSequentialPattern(
			ctx, decomp, input, baseContext, agentMaxTokens, modelTier, config,
		)
	} else {
		// Default to parallel execution
		// 默认使用 parallel 执行
		logger.Info("Using parallel execution pattern")
		agentResults, totalTokens = executeParallelPattern(
			ctx, decomp, input, baseContext, agentMaxTokens, modelTier, config,
		)
	}

	// Check pause/cancel before synthesis
	// 合成前检查暂停/取消
	if err := controlHandler.CheckPausePoint(ctx, "pre_synthesis"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Step 4: Synthesize results
	// Step 4：合成结果
	logger.Info("Synthesizing agent results",
		"agent_count", len(agentResults),
	)

	var synthesis activities.SynthesisResult

	// Check if decomposition included a synthesis/summarization subtask
	// Prefer structured subtask type over brittle description matching
	// 检查分解结果中是否包含 synthesis/summarization subtask
	// 优先使用结构化的 subtask 类型，而不是易碎的描述匹配
	hasSynthesisSubtask := false
	var synthesisTaskIdx int

	for i, subtask := range decomp.Subtasks {
		t := strings.ToLower(strings.TrimSpace(subtask.TaskType))
		if t == "synthesis" || t == "summarization" || t == "summary" || t == "synthesize" {
			hasSynthesisSubtask = true
			synthesisTaskIdx = i
			logger.Info("Detected synthesis subtask in decomposition",
				"task_id", subtask.ID,
				"task_type", subtask.TaskType,
				"index", i,
			)
		}
	}

	// Priority order for synthesis decision:
	// 1. BypassSingleResult (config-driven optimization)
	// 2. Synthesis subtask detection (respects user intent)
	// 3. Standard synthesis (default behavior)
	// 合成决策优先级：① BypassSingleResult（配置驱动的优化）；② 检测到合成 subtask（尊重用户意图）；
	// ③ 默认标准合成。

	// Count successful results for bypass logic
	// 统计成功结果数，供 bypass 逻辑使用
	successfulCount := 0
	var singleSuccessResult activities.AgentExecutionResult
	for _, result := range agentResults {
		if result.Success {
			successfulCount++
			singleSuccessResult = result
		}
	}

	// [SG2:wf.dag-bypass-three-guards] 只有恰好一条成功结果时才考虑跳过合成；跳过之前还有三道检查：用过 web_search、响应以 { 或 [ 开头（含被包成引号字符串的 JSON）、或收集到引用，任一命中就退回完整合成。
	// 引用那道检查只在 enable_citations 为真时执行，默认是开的；真的跳过时合成的 TokensUsed 记 0，因为这一次没有调模型。
	// 以为开了 bypass 就省掉合成调用会错：带搜索的单子任务几乎总会合成，省下的只是「多 agent 只成功一个」的场景。
	if input.BypassSingleResult && successfulCount == 1 {
		// Heuristic guard: if the single result likely needs synthesis (e.g., web_search JSON),
		// do not bypass — proceed to standard LLM synthesis for a user‑ready answer.
		// 启发式保护：若唯一结果很可能需要合成（例如 web_search 的 JSON），则不跳过，走标准 LLM 合成。
		shouldBypass := true
		// 1) If tools used include web_search, prefer synthesis for natural language output
		// 1) 若使用的 tool 含 web_search，为得到自然语言输出优先走合成
		if len(singleSuccessResult.ToolsUsed) > 0 {
			for _, t := range singleSuccessResult.ToolsUsed {
				if strings.EqualFold(t, "web_search") {
					shouldBypass = false
					break
				}
			}
		}
		// 2) If response looks like raw JSON, avoid bypass
		// 2) 若响应形如原始 JSON，则不做 bypass
		if shouldBypass {
			trimmed := strings.TrimSpace(singleSuccessResult.Response)
			if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
				shouldBypass = false
			} else if strings.HasPrefix(trimmed, "\"") && strings.HasSuffix(trimmed, "\"") {
				// Handle JSON encoded as a quoted string
				// 处理被包成带引号字符串的 JSON
				var inner string
				if err := json.Unmarshal([]byte(trimmed), &inner); err == nil {
					innerTrim := strings.TrimSpace(inner)
					if strings.HasPrefix(innerTrim, "{") || strings.HasPrefix(innerTrim, "[") {
						shouldBypass = false
					}
				}
			}
		}

		// 3) If citations exist across agent results, avoid bypass so we can inject inline citations
		// 3) 若 agent 结果中存在引用，则不做 bypass，以便注入行内引用
		if shouldBypass && enableCitations {
			citations, formatted := collectAndFormatCitations(ctx, agentResults)
			if len(citations) > 0 {
				shouldBypass = false
				collectedCitations = citations
				baseContext["available_citations"] = formatted
				baseContext["citation_count"] = len(citations)
				baseContext["citations"] = citationsToStructuredMap(citations)
			}
		}
		if shouldBypass {
			// Single success bypass - skip synthesis entirely for efficiency
			// Works for both sequential (1 result) and parallel (1 success among N) modes
			// 单条成功时 bypass——为效率完全跳过合成
			// 适用于 sequential（1 条结果）与 parallel（N 条中 1 条成功）两种模式
			synthesis = activities.SynthesisResult{
				FinalResult: singleSuccessResult.Response,
				TokensUsed:  0, // No synthesis performed here 注：此处未执行合成
			}
			logger.Info("Bypassing synthesis for single successful result",
				"agent_id", singleSuccessResult.AgentID,
				"total_agents", len(agentResults),
				"successful", successfulCount,
			)
		} else {
			// Fall through to standard synthesis below
			// 继续走下面的标准合成
			logger.Info("Single result requires synthesis (web_search/JSON detected)")
			// Collect citations for synthesis and inject into context (when enabled)
			// 为合成收集引用并注入 context（开启时）
			if enableCitations {
				citations, formatted := collectAndFormatCitations(ctx, agentResults)
				if len(citations) > 0 {
					collectedCitations = citations
					baseContext["available_citations"] = formatted
					baseContext["citation_count"] = len(citations)
					baseContext["citations"] = citationsToStructuredMap(citations)
				}
			}
			err = workflow.ExecuteActivity(ctx,
				activities.SynthesizeResultsLLM,
				activities.SynthesisInput{
					Query:              input.Query,
					AgentResults:       agentResults,
					Context:            baseContext,
					CollectedCitations: collectedCitations,
					ParentWorkflowID:   input.ParentWorkflowID,
				},
			).Get(ctx, &synthesis)

			if err != nil {
				logger.Error("Synthesis failed", "error", err)
				return TaskResult{
					Success:      false,
					ErrorMessage: fmt.Sprintf("Failed to synthesize results: %v", err),
				}, err
			}
			totalTokens += synthesis.TokensUsed
			recordSynthesisTokenUsage(ctx, input, synthesis)
		}
	} else if hasSynthesisSubtask && synthesisTaskIdx >= 0 && synthesisTaskIdx < len(agentResults) && agentResults[synthesisTaskIdx].Success {
		// If citations exist, re-run synthesis to inject inline citation numbers.
		// Otherwise, use the synthesis subtask's result directly.
		// 若存在引用，重新执行合成以注入行内引用编号。
		// 否则直接使用 synthesis subtask 的结果。
		if enableCitations {
			citations, formatted := collectAndFormatCitations(ctx, agentResults)
			if len(citations) > 0 {
				collectedCitations = citations
				baseContext["available_citations"] = formatted
				baseContext["citation_count"] = len(citations)
				baseContext["citations"] = citationsToStructuredMap(citations)
			}
		}

		if len(collectedCitations) == 0 {
			// No citations: use the synthesis subtask's result as-is
			// 无引用：直接使用 synthesis subtask 的原样结果
			synthesisResult := agentResults[synthesisTaskIdx]
			const minSynthesisResponseLen = 100
			// [SG2:wf.dag-synthesis-subtask-minlen] 计划里带 synthesis 子任务时，只有三个条件同时成立才直接采用它的输出：没有收集到引用、答案去空白后至少 100 字节、该子任务 TokensUsed 大于 0。
			// 任一不成立就再调一次 SynthesizeResultsLLM，把全部 agent 结果重新合成一遍；只留一条 Warn，TokensUsed 记的是第二次调用的量。
			// 按「有 synthesis 子任务就不再合成」估成本会偏低：短回答或零 token 的子任务会让同一次任务合成两遍。
			if len(strings.TrimSpace(synthesisResult.Response)) >= minSynthesisResponseLen && synthesisResult.TokensUsed > 0 {
				synthesis = activities.SynthesisResult{
					FinalResult: synthesisResult.Response,
					TokensUsed:  0, // Already counted in agent execution 注：已在 agent 执行时计入
				}
				logger.Info("Using synthesis subtask result as final output",
					"agent_id", synthesisResult.AgentID,
					"note", "no citations found",
					"response_length", len(synthesisResult.Response),
					"tokens_used", synthesisResult.TokensUsed,
				)
			} else {
				logger.Warn("Synthesis subtask result too short or zero tokens; falling back to LLM synthesis",
					"agent_id", synthesisResult.AgentID,
					"response_length", len(synthesisResult.Response),
					"tokens_used", synthesisResult.TokensUsed,
					"min_required_length", minSynthesisResponseLen,
				)
				err = workflow.ExecuteActivity(ctx,
					activities.SynthesizeResultsLLM,
					activities.SynthesisInput{
						Query:              input.Query,
						AgentResults:       agentResults,
						Context:            baseContext,
						CollectedCitations: collectedCitations,
						ParentWorkflowID:   input.ParentWorkflowID,
					},
				).Get(ctx, &synthesis)

				if err != nil {
					logger.Error("Synthesis failed", "error", err)
					return TaskResult{
						Success:      false,
						ErrorMessage: fmt.Sprintf("Failed to synthesize results: %v", err),
					}, err
				}
				totalTokens += synthesis.TokensUsed
				recordSynthesisTokenUsage(ctx, input, synthesis)
			}
		} else {
			// Citations present: re-run synthesis to inject inline citations and sources
			// 有引用：重新执行合成，注入行内引用与来源
			logger.Info("Re-running synthesis to inject inline citations",
				"citation_count", len(collectedCitations),
			)
			err = workflow.ExecuteActivity(ctx,
				activities.SynthesizeResultsLLM,
				activities.SynthesisInput{
					Query:              input.Query,
					AgentResults:       agentResults,
					Context:            baseContext,
					CollectedCitations: collectedCitations,
					ParentWorkflowID:   input.ParentWorkflowID,
				},
			).Get(ctx, &synthesis)

			if err != nil {
				logger.Error("Synthesis failed", "error", err)
				return TaskResult{
					Success:      false,
					ErrorMessage: fmt.Sprintf("Failed to synthesize results: %v", err),
				}, err
			}
			totalTokens += synthesis.TokensUsed
			recordSynthesisTokenUsage(ctx, input, synthesis)
		}
	} else {
		// No bypass or synthesis subtask, perform standard synthesis
		// 既无 bypass 也无 synthesis subtask，执行标准合成
		logger.Info("Performing standard synthesis of agent results")
		// Collect citations and inject into context for synthesis
		// 收集引用并注入 context 供合成使用
		if enableCitations {
			citations, formatted := collectAndFormatCitations(ctx, agentResults)
			if len(citations) > 0 {
				collectedCitations = citations
				// formatted citations prepared by helper
				// 格式化后的引用已由 helper 准备好
				baseContext["available_citations"] = formatted
				baseContext["citation_count"] = len(citations)
				baseContext["citations"] = citationsToStructuredMap(citations)
			}
		}
		err = workflow.ExecuteActivity(ctx,
			activities.SynthesizeResultsLLM,
			activities.SynthesisInput{
				Query:              input.Query,
				AgentResults:       agentResults,
				Context:            baseContext,
				CollectedCitations: collectedCitations,
				ParentWorkflowID:   input.ParentWorkflowID,
			}).Get(ctx, &synthesis)

		if err != nil {
			logger.Error("Synthesis failed", "error", err)
			return TaskResult{
				Success:      false,
				ErrorMessage: fmt.Sprintf("Failed to synthesize results: %v", err),
			}, err
		}

		totalTokens += synthesis.TokensUsed
		recordSynthesisTokenUsage(ctx, input, synthesis)
	}

	// Step 5: Citation Agent - add citations to synthesis result
	// Step 5：Citation Agent——为合成结果添加引用
	finalResult := synthesis.FinalResult
	if len(collectedCitations) > 0 && synthesis.FinalResult != "" {
		// Step 5.1: Remove ## Sources section before passing to Citation Agent
		// Step 5.1：传给 Citation Agent 前移除 ## Sources 段落
		reportForCitation := synthesis.FinalResult
		var extractedSources string
		if idx := strings.LastIndex(strings.ToLower(reportForCitation), "## sources"); idx != -1 {
			extractedSources = strings.TrimSpace(reportForCitation[idx:])
			reportForCitation = strings.TrimSpace(reportForCitation[:idx])
			logger.Info("CitationAgent: stripped Sources section before processing",
				"sources_length", len(extractedSources),
				"report_length", len(reportForCitation),
			)
		}

		// Convert metadata.Citation to CitationForAgent
		// 把 metadata.Citation 转换为 CitationForAgent
		citationsForAgent := make([]activities.CitationForAgent, 0, len(collectedCitations))
		for _, c := range collectedCitations {
			citationsForAgent = append(citationsForAgent, activities.CitationForAgent{
				URL:              c.URL,
				Title:            c.Title,
				Source:           c.Source,
				Snippet:          c.Snippet,
				CredibilityScore: c.CredibilityScore,
				QualityScore:     c.QualityScore,
			})
		}

		var citationResult activities.CitationAgentResult
		citationCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: 180 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    time.Second,
				BackoffCoefficient: 2.0,
				MaximumAttempts:    2,
			},
		})

		wid := input.ParentWorkflowID
		if wid == "" {
			wid = workflow.GetInfo(ctx).WorkflowExecution.ID
		}

		// Dynamic model tier: use medium for longer reports (better instruction following)
		// 动态 model tier：较长报告使用 medium（指令遵循更好）
		citationModelTier := "small"
		if len(reportForCitation) > 8000 {
			citationModelTier = "medium"
		}

		cerr := workflow.ExecuteActivity(citationCtx, "AddCitations", activities.CitationAgentInput{
			Report:           reportForCitation, // Clean report without Sources 注：不含 Sources 的干净报告
			Citations:        citationsForAgent,
			ParentWorkflowID: wid,
			ModelTier:        citationModelTier,
		}).Get(citationCtx, &citationResult)

		if cerr != nil {
			logger.Warn("CitationAgent failed, using original synthesis", "error", cerr)
			_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
				WorkflowID: workflowID,
				EventType:  activities.StreamEventProgress,
				AgentID:    "citation_agent",
				Message:    activities.MsgCitationSkipped(),
				Timestamp:  workflow.Now(ctx),
			}).Get(ctx, nil)
		} else if citationResult.ValidationPassed {
			// Use cited report and rebuild Sources with correct Used inline/Additional labels
			// The new report has [n] markers, so FormatReportWithCitations will correctly
			// identify which citations were actually used inline
			// 新报告含 [n] 标注，FormatReportWithCitations 才能正确识别哪些引用真正用在行内。
			citationsList := ""
			if v, ok := baseContext["available_citations"].(string); ok {
				citationsList = v
			}
			if citationsList != "" {
				finalResult = formatting.FormatReportWithCitations(citationResult.CitedReport, citationsList)
			} else {
				// Fallback: just append the extracted sources
				// 兜底：直接拼接抽取出的 sources
				finalResult = citationResult.CitedReport
				if extractedSources != "" {
					finalResult = strings.TrimSpace(finalResult) + "\n\n" + extractedSources
				}
			}
			totalTokens += citationResult.TokensUsed
			logger.Info("CitationAgent: citations added and Sources rebuilt",
				"citations_used", len(citationResult.CitationsUsed),
			)
		} else {
			logger.Warn("CitationAgent validation failed, keeping original synthesis",
				"error", citationResult.ValidationError,
			)
			_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
				WorkflowID: workflowID,
				EventType:  activities.StreamEventProgress,
				AgentID:    "citation_agent",
				Message:    activities.MsgCitationSkipped(),
				Timestamp:  workflow.Now(ctx),
			}).Get(ctx, nil)
			// Keep original finalResult (which already has Sources)
			// 保留原始 finalResult（其中已包含 Sources）
		}
	}

	// Step 6: Optional reflection for quality improvement
	// Step 6：可选的 reflection，用于提升质量
	qualityScore := 0.5
	reflectionTokens := 0

	if config.ReflectionEnabled && shouldReflect(decomp.ComplexityScore, &config) && !hasSynthesisSubtask {
		// Only reflect if we didn't detect a synthesis subtask
		// This preserves user-specified output formats (e.g., Chinese text)
		// 仅在未检测到 synthesis subtask 时才做 reflection
		// 以保留用户指定的输出格式（例如中文文本）
		// [SG2:ch.dag.004] 三个与条件同时成立才反思：开关为真、复杂度分数高于阈值（features.yaml 的 workflows.complexity.medium_threshold，默认 0.5）、且没有检测到 synthesis 子任务。
		// 机制：shouldReflect 只是 complexity > threshold 的一行比较；第三个条件是为了不破坏用户指定的输出格式（比如要求中文报告的 synthesis 子任务）。
		// 后果：简单任务（复杂度不高于 0.5）永不反思，复杂任务才补一刀；这与 ReAct 那边「轮次>5」的门是两套独立启发式，没有共享定义。
		reflectionConfig := patterns.ReflectionConfig{
			Enabled:             true,
			MaxRetries:          config.ReflectionMaxRetries,
			ConfidenceThreshold: config.ReflectionConfidenceThreshold,
			Criteria:            config.ReflectionCriteria,
			TimeoutMs:           config.ReflectionTimeoutMs,
		}

		reflectionOpts := patterns.Options{
			BudgetAgentMax: agentMaxTokens,
			SessionID:      input.SessionID,
			UserID:         input.UserID,
			ModelTier:      modelTier,
		}

		// [SG2:ch.dag.005] 反思结果直接替换 finalResult，然后被写进 session 与向量库——用户最终看到的答案可能是反思重写版，而持久化的是同一份。
		// 机制：improvedResult 覆盖 finalResult 后，updateSessionWithAgentUsage 与 recordToVectorStore 都用这份新文本；agentResults 里的旧文本不更新，两者从此不一致。
		// 关键后果：下一轮对话的历史里是重写版，但 agent_executions 表里存的还是重写前的每个 agent 输出；想复现「模型当时看到了什么」，得回到 Temporal 的 activity payload。
		improvedResult, score, reflectionTokens, err := patterns.ReflectOnResult(
			ctx,
			input.Query,
			synthesis.FinalResult,
			agentResults,
			baseContext,
			reflectionConfig,
			reflectionOpts,
		)

		if err == nil {
			finalResult = improvedResult
			qualityScore = score
			totalTokens += reflectionTokens
			logger.Info("Reflection improved quality",
				"score", qualityScore,
				"tokens", reflectionTokens,
			)
		}
	} else if hasSynthesisSubtask && config.ReflectionEnabled {
		logger.Info("Skipping reflection to preserve synthesis subtask output format")
	}

	// Step 6: Update session and persist
	// Step 6：更新 session 并持久化
	if input.SessionID != "" {
		_ = updateSessionWithAgentUsage(ctx, input.SessionID, finalResult, totalTokens, len(agentResults), agentResults)
		_ = recordToVectorStore(ctx, input, finalResult, decomp.Mode, decomp.ComplexityScore)
	}

	// Note: Workflow completion is handled by the orchestrator
	// 注意：workflow 完成由 orchestrator 负责

	// Optional: verify claims if enabled and we have citations
	// 可选：开启且有引用时校验结论
	var verification activities.VerificationResult
	verifyEnabled := false
	if v, ok := baseContext["enable_verification"].(bool); ok {
		verifyEnabled = v
	}
	if verifyEnabled && len(collectedCitations) > 0 {
		var verCitations []any
		for _, c := range collectedCitations {
			m := map[string]any{
				"url":               c.URL,
				"title":             c.Title,
				"source":            c.Source,
				"content":           c.Snippet,
				"credibility_score": c.CredibilityScore,
				"quality_score":     c.QualityScore,
			}
			verCitations = append(verCitations, m)
		}
		verr := workflow.ExecuteActivity(ctx, "VerifyClaimsActivity", activities.VerifyClaimsInput{
			Answer:    finalResult,
			Citations: verCitations,
		}).Get(ctx, &verification)
		if verr != nil {
			logger.Warn("Claim verification failed, skipping verification metadata", "error", verr)
		}
	}

	logger.Info("DAGWorkflow completed successfully",
		"total_tokens", totalTokens,
		"quality_score", qualityScore,
		"agent_count", len(agentResults),
	)

	// Record pattern metrics (fire-and-forget)
	// 记录 pattern metrics（fire-and-forget）
	metricsCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
	})
	_ = workflow.ExecuteActivity(metricsCtx, "RecordPatternMetrics", activities.PatternMetricsInput{
		Pattern:      execStrategy,
		Version:      "v2",
		AgentCount:   len(agentResults),
		TokensUsed:   totalTokens,
		WorkflowType: "dag",
	}).Get(ctx, nil)

	// [SG2:ch.dag.011] 指标里的 Improved 判据是 qualityScore > 0.7，而评估器对任何 ≥8 字符的答案都给 0.85——于是每次开了反思、答案又正常长度的 DAG 任务都会记一次「反思提升了质量」。
	// 触发条件：config.ReflectionEnabled 为真、复杂度过门、答案 ≥8 字符且评估没报错；此时 qualityScore 是 0.85，条件成立。短答案 0.3 或评估失败 0.5 时，外层 qualityScore > 0.5 的门会先挡住，指标不记。
	// 静默后果：shannon_reflection_improvements_total 这个计数器的语义退化成「DAG 任务数」，看板上「反思有效率 100%」是纯粹的假象。
	if shouldReflect(decomp.ComplexityScore, &config) && qualityScore > 0.5 {
		_ = workflow.ExecuteActivity(metricsCtx, "RecordPatternMetrics", activities.PatternMetricsInput{
			Pattern:    "reflection",
			Version:    "v2",
			Improved:   qualityScore > 0.7,
			TokensUsed: reflectionTokens,
		}).Get(ctx, nil)
	}

	// Aggregate tool errors across agent results
	// 汇总各 agent 结果中的 tool 错误
	var toolErrors []map[string]string
	for _, ar := range agentResults {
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
		"version":        "v2",
		"complexity":     decomp.ComplexityScore,
		"quality_score":  qualityScore,
		"agent_count":    len(agentResults),
		"execution_mode": execStrategy,
		"had_reflection": shouldReflect(decomp.ComplexityScore, &config),
	}
	if len(collectedCitations) > 0 {
		meta["citations"] = citationsToStructuredMap(collectedCitations)
	}
	if len(toolErrors) > 0 {
		meta["tool_errors"] = toolErrors
	}
	if verification.TotalClaims > 0 || verification.OverallConfidence > 0 {
		meta["verification"] = verification
	}

	// Aggregate agent metadata (model, provider, tokens, cost)
	// 聚合 agent metadata（model、provider、tokens、cost）
	agentMeta := metadata.AggregateAgentMetadata(agentResults, reflectionTokens+synthesis.TokensUsed)
	maps.Copy(meta, agentMeta)

	// Ensure total_tokens present in metadata (fallback to workflow total if missing/zero)
	// 确保 metadata 中有 total_tokens（缺失或为 0 时回退到 workflow 总量）
	if tv, ok := meta["total_tokens"]; !ok || (ok && ((func() int {
		switch x := tv.(type) {
		case int:
			return x
		case float64:
			return int(x)
		default:
			return 0
		}
	})() == 0)) {
		if totalTokens > 0 {
			meta["total_tokens"] = totalTokens
		}
	}

	// Fallback: if model/provider missing, prefer provider override from context, then derive from model/tier
	// Provider override from context/session
	// 兜底：model/provider 缺失时优先用 context 中的 provider override，再由 model/tier 推导
	// 从 context/session 取 provider override
	providerOverride := ""
	if v, ok := baseContext["provider_override"].(string); ok && strings.TrimSpace(v) != "" {
		providerOverride = strings.ToLower(strings.TrimSpace(v))
	} else if v, ok := baseContext["provider"].(string); ok && strings.TrimSpace(v) != "" {
		providerOverride = strings.ToLower(strings.TrimSpace(v))
	} else if v, ok := baseContext["llm_provider"].(string); ok && strings.TrimSpace(v) != "" {
		providerOverride = strings.ToLower(strings.TrimSpace(v))
	}

	// Model fallback
	// model 兜底
	_, hasModel := meta["model"]
	_, hasModelUsed := meta["model_used"]
	if !hasModel && !hasModelUsed {
		chosen := ""
		if providerOverride != "" {
			chosen = pricing.GetPriorityModelForProvider(modelTier, providerOverride)
		}
		if chosen == "" {
			chosen = pricing.GetPriorityOneModel(modelTier)
		}
		if chosen != "" {
			meta["model"] = chosen
			meta["model_used"] = chosen
		}
	}

	// Provider fallback (prefer override, then detect from model, then tier default)
	// provider 兜底（优先 override，其次从 model 推导，最后取 tier 默认值）
	if _, ok := meta["provider"]; !ok || meta["provider"] == "" {
		prov := providerOverride
		if prov == "" {
			if m, ok := meta["model"].(string); ok && m != "" {
				prov = detectProviderFromModel(m)
			}
		}
		if prov == "" || prov == "unknown" {
			prov = pricing.GetPriorityOneProvider(modelTier)
		}
		if prov != "" {
			meta["provider"] = prov
		}
	}

	// If cost is missing or zero but we now have model and tokens, compute cost using pricing
	// 若 cost 缺失或为 0，但已有 model 与 token 数，则用 pricing 计算 cost
	if cv, ok := meta["cost_usd"]; !ok || (ok && (func() bool {
		switch x := cv.(type) {
		case int:
			return x == 0
		case float64:
			return x == 0.0
		default:
			return false
		}
	})()) {
		if m, okm := meta["model"].(string); okm && m != "" {
			// Try to get total tokens as int
			// 尝试按 int 读取 total tokens
			tokens := 0
			if tv, ok := meta["total_tokens"]; ok {
				switch x := tv.(type) {
				case int:
					tokens = x
				case float64:
					tokens = int(x)
				}
			}
			if tokens == 0 {
				tokens = totalTokens
			}
			if tokens > 0 {
				meta["cost_usd"] = pricing.CostForTokens(m, tokens)
			}
		}
	}

	// Check pause/cancel before completion
	// 完成前检查暂停/取消
	if err := controlHandler.CheckPausePoint(ctx, "pre_completion"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Emit final clean LLM_OUTPUT for OpenAI-compatible streaming.
	// Agent ID "final_output" signals the streamer to always show this content.
	// 发送最终干净的 LLM_OUTPUT，用于 OpenAI 兼容的流式输出。
	// Agent ID "final_output" 用于告知 streamer 始终展示该内容。
	if finalResult != "" {
		payload := map[string]any{
			"tokens_used": totalTokens,
		}
		if model, ok := meta["model_used"].(string); ok && model != "" {
			payload["model_used"] = model
		} else if model, ok := meta["model"].(string); ok && model != "" {
			payload["model_used"] = model
		}

		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflowID,
			EventType:  activities.StreamEventLLMOutput,
			AgentID:    "final_output",
			Message:    finalResult,
			Timestamp:  workflow.Now(ctx),
			Payload:    payload,
		}).Get(ctx, nil)
	}

	// [SG2:wf2.dag-success-despite-failure] 紧随其后的返回把 Success 写成常量 true，不是子任务成败的汇总：并行执行器让失败的子任务留在零值槽位，hybrid 把缺失任务从切片里滤掉，两条路都不上抛 error。
	// 「工作流成功」只说明主流程跑完；部分失败要看 meta 与流式事件里子任务数与结果数的差。把成功标志当全量成功，会把答案缺块误判成模型写作问题。
	// Emit WORKFLOW_COMPLETED before returning
	// 返回前发送 WORKFLOW_COMPLETED

	_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflowID,
		EventType:  activities.StreamEventWorkflowCompleted,
		AgentID:    "dag",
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

// recordSynthesisTokenUsage records DAG synthesis token usage via RecordTokenUsageActivity.
// recordSynthesisTokenUsage 通过 RecordTokenUsageActivity 记录 DAG 合成的 token 用量。
func recordSynthesisTokenUsage(ctx workflow.Context, input TaskInput, synthesis activities.SynthesisResult) {
	if synthesis.TokensUsed <= 0 {
		return
	}
	inTok := synthesis.InputTokens
	outTok := synthesis.CompletionTokens
	if inTok == 0 && outTok > 0 {
		est := synthesis.TokensUsed - outTok
		if est > 0 {
			inTok = est
		}
	}
	recCtx := opts.WithTokenRecordOptions(ctx)
	wid := input.ParentWorkflowID
	if wid == "" {
		wid = workflow.GetInfo(ctx).WorkflowExecution.ID
	}
	_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
		UserID:       input.UserID,
		SessionID:    input.SessionID,
		TaskID:       wid,
		AgentID:      "dag_synthesis",
		Model:        synthesis.ModelUsed,
		Provider:     synthesis.Provider,
		InputTokens:  inTok,
		OutputTokens: outTok,
		Metadata: map[string]any{
			"phase":    "synthesis",
			"workflow": "dag",
		},
	}).Get(recCtx, nil)
}

// collectAndFormatCitations extracts citations from agentResults and returns the
// citations along with a formatted list suitable for synthesis prompts.
// collectAndFormatCitations 从 agentResults 抽取引用，并返回
// 引用列表以及适合放入合成 prompt 的格式化文本。
func collectAndFormatCitations(ctx workflow.Context, agentResults []activities.AgentExecutionResult) ([]metadata.Citation, string) {
	var resultsForCitations []any
	for _, ar := range agentResults {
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
	if len(citations) == 0 {
		return citations, ""
	}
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
	return citations, strings.TrimRight(b.String(), "\n")
}

// citationsToStructuredMap converts citations to a structured map format for SSE emission
// citationsToStructuredMap 把引用转换为结构化 map 格式，供 SSE 发送使用
func citationsToStructuredMap(citations []metadata.Citation) []map[string]any {
	out := make([]map[string]any, 0, len(citations))
	for _, c := range citations {
		out = append(out, map[string]any{
			"url":               c.URL,
			"title":             c.Title,
			"source":            c.Source,
			"credibility_score": c.CredibilityScore,
			"quality_score":     c.QualityScore,
		})
	}
	return out
}

// executeParallelPattern uses the parallel execution pattern
// executeParallelPattern 使用 parallel 执行 pattern
func executeParallelPattern(
	ctx workflow.Context,
	decomp activities.DecompositionResult,
	input TaskInput,
	baseContext map[string]any,
	agentMaxTokens int,
	modelTier string,
	config activities.WorkflowConfig,
) ([]activities.AgentExecutionResult, int) {

	// [SG2:ch.dag.012] 三个 executeXxxPattern 是同一份搬运：把计划里的子任务逐个翻成执行器的任务结构，再补上会话、历史、预算与模型档位。
	// 机制：角色优先取计划里同下标的 agent_types，缺省沿用上游上下文里的角色；建议工具、工具参数、persona 原样带过；依赖只出现在串行与混合两种任务结构上。
	// 被丢掉的东西：每个子任务的 token 估算与整份计划的估算总量在这里不再传递，预算早已在上游换算成一个每 agent 的上限。
	parallelTasks := make([]execution.ParallelTask, len(decomp.Subtasks))
	for i, subtask := range decomp.Subtasks {
		// Preserve incoming role from base context by default; allow LLM to override via agent_types
		// 默认沿用 base context 传入的 role，允许 LLM 通过 agent_types 覆盖
		baseRole := "agent"
		if v, ok := baseContext["role"].(string); ok && v != "" {
			baseRole = v
		}
		role := baseRole
		if i < len(decomp.AgentTypes) && decomp.AgentTypes[i] != "" {
			role = decomp.AgentTypes[i]
		}

		parallelTasks[i] = execution.ParallelTask{
			ID:             subtask.ID,
			Description:    subtask.Description,
			SuggestedTools: subtask.SuggestedTools,
			ToolParameters: subtask.ToolParameters,
			PersonaID:      subtask.SuggestedPersona,
			Role:           role,
		}
	}

	// Honor plan_schema_v2 concurrency_limit if specified
	// 若指定了 plan_schema_v2 的 concurrency_limit，则按其限制并发
	// [SG2:ch.dag.007] 并发闸门只有一个数：配置里的 5，除非计划显式给了值——规则是「大于 0 就整体替换」，不是取较小值。
	// 机制：maxConcurrency 先取 ParallelMaxConcurrency（代码里默认 5，shannon.yaml 未配置这一项），再被 decomp.ConcurrencyLimit 整体覆盖；模型写 50 就是 50，没有任何上限钳制。
	// 字段变形：JSON 的 concurrency_limit -> DecompositionResult.ConcurrencyLimit -> ParallelConfig.MaxConcurrency -> 信号量容量。到这一层它就是一个许可数，不再有业务含义。
	maxConcurrency := config.ParallelMaxConcurrency
	if decomp.ConcurrencyLimit > 0 {
		maxConcurrency = decomp.ConcurrencyLimit
	}

	parallelConfig := execution.ParallelConfig{
		MaxConcurrency: maxConcurrency,
		EmitEvents:     true,
		Context:        baseContext,
	}

	result, err := execution.ExecuteParallel(
		ctx,
		parallelTasks,
		input.SessionID,
		convertHistoryForAgent(input.History),
		parallelConfig,
		agentMaxTokens,
		input.UserID,
		modelTier,
	)

	if err != nil {
		// [SG2:dag.executor-swallow-note] 执行器包装层只记一条日志然后返回 nil, 0：上层拿到空结果继续往下走，不会因为这里失败而整体报错。
		// 所以「DAG 跑完了」不代表每个子任务都成功；要判断成败，得看 Results 里的 Success 与合成阶段的输入。
		workflow.GetLogger(ctx).Error("Parallel execution failed", "error", err)
		return nil, 0
	}

	return result.Results, result.TotalTokens
}

// executeSequentialPattern uses the sequential execution pattern
// executeSequentialPattern 使用 sequential 执行 pattern
func executeSequentialPattern(
	ctx workflow.Context,
	decomp activities.DecompositionResult,
	input TaskInput,
	baseContext map[string]any,
	agentMaxTokens int,
	modelTier string,
	config activities.WorkflowConfig,
) ([]activities.AgentExecutionResult, int) {

	sequentialTasks := make([]execution.SequentialTask, len(decomp.Subtasks))
	for i, subtask := range decomp.Subtasks {
		// Preserve incoming role from base context by default; allow LLM to override via agent_types
		// 默认沿用 base context 传入的 role，允许 LLM 通过 agent_types 覆盖
		baseRole := "agent"
		if v, ok := baseContext["role"].(string); ok && v != "" {
			baseRole = v
		}
		role := baseRole
		if i < len(decomp.AgentTypes) && decomp.AgentTypes[i] != "" {
			role = decomp.AgentTypes[i]
		}

		sequentialTasks[i] = execution.SequentialTask{
			ID:             subtask.ID,
			Description:    subtask.Description,
			SuggestedTools: subtask.SuggestedTools,
			ToolParameters: subtask.ToolParameters,
			PersonaID:      subtask.SuggestedPersona,
			Role:           role,
			Dependencies:   subtask.Dependencies,
		}
	}

	// [SG2:ch.dag.014] 三种执行器的配置在这一层就定死了：是否把前序结果传给下一步、是否解析数值、是否清空下游的工具参数。
	// 注意前两项来自配置中心，第三项写死为真；也就是说「下游不要复用上游工具参数」这条规则不给人关掉的余地。
	sequentialConfig := execution.SequentialConfig{
		EmitEvents:               true,
		Context:                  baseContext,
		PassPreviousResults:      config.SequentialPassResults,
		ExtractNumericValues:     config.SequentialExtractNumeric,
		ClearDependentToolParams: true,
	}

	result, err := execution.ExecuteSequential(
		ctx,
		sequentialTasks,
		input.SessionID,
		convertHistoryForAgent(input.History),
		sequentialConfig,
		agentMaxTokens,
		input.UserID,
		modelTier,
	)

	if err != nil {
		workflow.GetLogger(ctx).Error("Sequential execution failed", "error", err)
		return nil, 0
	}

	return result.Results, result.TotalTokens
}

// executeHybridPattern uses the hybrid execution pattern for dependencies
// executeHybridPattern 使用 hybrid 执行 pattern 处理依赖
func executeHybridPattern(
	ctx workflow.Context,
	decomp activities.DecompositionResult,
	input TaskInput,
	baseContext map[string]any,
	agentMaxTokens int,
	modelTier string,
	config activities.WorkflowConfig,
) ([]activities.AgentExecutionResult, int) {

	hybridTasks := make([]execution.HybridTask, len(decomp.Subtasks))
	for i, subtask := range decomp.Subtasks {
		// Preserve incoming role from base context by default; allow LLM to override via agent_types
		// 默认沿用 base context 传入的 role，允许 LLM 通过 agent_types 覆盖
		baseRole := "agent"
		if v, ok := baseContext["role"].(string); ok && v != "" {
			baseRole = v
		}
		role := baseRole
		if i < len(decomp.AgentTypes) && decomp.AgentTypes[i] != "" {
			role = decomp.AgentTypes[i]
		}

		hybridTasks[i] = execution.HybridTask{
			ID:             subtask.ID,
			Description:    subtask.Description,
			SuggestedTools: subtask.SuggestedTools,
			ToolParameters: subtask.ToolParameters,
			PersonaID:      subtask.SuggestedPersona,
			Role:           role,
			Dependencies:   subtask.Dependencies,
		}
	}

	// Honor plan_schema_v2 concurrency_limit if specified
	// 若指定了 plan_schema_v2 的 concurrency_limit，则按其限制并发
	// [SG2:ch.dag.008] hybrid 用同一个覆盖规则，但语义不同：这里的并发数是「同时在跑的 agent」，等依赖的协程不占许可。
	// 机制：每个子任务一个协程，先 AwaitWithTimeout 等依赖（不持许可），依赖满足后才 Acquire；所以一条 N 步链式计划即使并发设成 5，实际也只有一个 agent 在跑。
	// 字段变形：concurrency_limit 同样直接替换 HybridConfig.MaxConcurrency 再进信号量容量；这段与 parallel 分支逐字同构，改一处必须改两处。
	maxConcurrency := config.ParallelMaxConcurrency
	if decomp.ConcurrencyLimit > 0 {
		maxConcurrency = decomp.ConcurrencyLimit
	}

	hybridConfig := execution.HybridConfig{
		MaxConcurrency:           maxConcurrency,
		EmitEvents:               true,
		Context:                  baseContext,
		DependencyWaitTimeout:    time.Duration(config.HybridDependencyTimeout) * time.Second,
		PassDependencyResults:    config.SequentialPassResults,
		ClearDependentToolParams: true,
	}

	// [SG2:ch.dag.016] 计划在这里被翻译成执行器入参，是进 activity 边界之前的最后一层。
	// 顺带记住三件被丢掉的东西：每个子任务的 token 估算、token_estimates 映射、以及 TotalEstimatedTokens——预算在 router 那层已换算成 budget_agent_max，执行层不再看这些字段。
	result, err := execution.ExecuteHybrid(
		ctx,
		hybridTasks,
		input.SessionID,
		convertHistoryForAgent(input.History),
		hybridConfig,
		agentMaxTokens,
		input.UserID,
		modelTier,
	)

	if err != nil {
		workflow.GetLogger(ctx).Error("Hybrid execution failed", "error", err)
		return nil, 0
	}

	// Convert map results to slice in original task order (deterministic)
	// Map iteration is non-deterministic in Go, so we must iterate by original task order
	// Go 的 map 遍历顺序不确定，必须按原始 task 顺序转成切片。
	var agentResults []activities.AgentExecutionResult
	for _, task := range hybridTasks {
		if taskResult, found := result.Results[task.ID]; found {
			// [SG2:ch.dag.009] 交付前按计划里的任务顺序，把以任务标识为键的映射摊成切片——合成阶段看到的次序才和计划一致。
			// 平时容易踩的雷：直接把映射里的值追加进切片，Go 的遍历顺序随机，同一份计划两次执行得到两种结果顺序，合成提示词与持久化记录都跟着抖。
			// 这段怎么做：先按计划里的任务顺序遍历，命中才追加；失败的任务因为不在映射里而被跳过，顺序仍然稳定。
			agentResults = append(agentResults, taskResult)
		}
	}

	return agentResults, result.TotalTokens
}

// Helper functions
// Helper 函数

func updateSession(ctx workflow.Context, sessionID, result string, tokens, agents int) error {
	var updRes activities.SessionUpdateResult
	return workflow.ExecuteActivity(ctx,
		constants.UpdateSessionResultActivity,
		activities.SessionUpdateInput{
			SessionID:  sessionID,
			Result:     result,
			TokensUsed: tokens,
			AgentsUsed: agents,
		}).Get(ctx, &updRes)
}

// updateSessionWithAgentUsage passes per-agent model/token usage for accurate cost
// updateSessionWithAgentUsage 传入逐 agent 的 model/token 用量，以获得准确的 cost
func updateSessionWithAgentUsage(ctx workflow.Context, sessionID, result string, tokens, agents int, results []activities.AgentExecutionResult) error {
	var usages []activities.AgentUsage
	for _, r := range results {
		usages = append(usages, activities.AgentUsage{Model: r.ModelUsed, Tokens: r.TokensUsed, InputTokens: r.InputTokens, OutputTokens: r.OutputTokens})
	}
	var updRes activities.SessionUpdateResult
	return workflow.ExecuteActivity(ctx,
		constants.UpdateSessionResultActivity,
		activities.SessionUpdateInput{
			SessionID:  sessionID,
			Result:     result,
			TokensUsed: tokens,
			AgentsUsed: agents,
			AgentUsage: usages,
		}).Get(ctx, &updRes)
}

func recordToVectorStore(ctx workflow.Context, input TaskInput, answer, mode string, complexity float64) error {
	// Await result to prevent race condition where workflow closes before persistence
	// 等待结果返回，避免 workflow 在持久化前关闭导致的竞态
	return workflow.ExecuteActivity(ctx,
		activities.RecordQuery,
		activities.RecordQueryInput{
			SessionID: input.SessionID,
			UserID:    input.UserID,
			Query:     input.Query,
			Answer:    answer,
			Model:     mode,
			Metadata: map[string]any{
				"workflow":   "dag_v2",
				"complexity": complexity,
				"tenant_id":  input.TenantID,
			},
			RedactPII: true,
		}).Get(ctx, nil)
}
