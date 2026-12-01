/*
[CH10][导读] 计划在这里变成执行：子任务列表被翻成 activity 列表，依赖决定谁先跑，并发上限决定同时跑几个。
 1. 角色：DAGWorkflow 是计划的执行者，也是唯一会读 execution_strategy、concurrency_limit、dependencies 三个字段的地方；它默认不规划，复用上游的 PreplannedDecomposition。
 2. 必看：PreplannedDecomposition 的优先取用、ValidateDAGDependencies 的环检测、hasDependencies 决定走 hybrid、以及三处执行器对 concurrency_limit 的覆盖。
 3. 可跳过：文件末尾的向量库写入与合成阶段的 token 记账，都是收尾旁路，不影响主链。
 4. 上下游：上游是 OrchestratorWorkflow 传来的计划；下游是 execution 包的三个执行器，再往下才是 ExecuteAgent / ExecuteAgentWithBudget 两个 activity。
*/
/*
[CH11][导读] 这是唯一「按配置决定要不要反思」的调用点：react / research / exploratory / scientific 都硬编码 Enabled: true，只有 DAG 读 features.yaml 的开关。
 1. 角色：DAG 策略在合成之后、写 session 之前插一段可选反思，用复杂度分数当门。
 2. 必看：三个与条件（开关、复杂度、无 synthesis 子任务）、反思结果的落点（finalResult 与 meta.quality_score）、以及指标里 Improved 的判据。
 3. 可跳过：hasSynthesisSubtask 的 else 分支与后面的 session/向量库写入，那是持久化不是反思。
 4. 上下游：上游 activities.GetWorkflowConfig 读 features.yaml → 本文件 → 下游 patterns/reflection.go。
*/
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
/*
[CH14][导读] 这一章的主链就在这个函数里：一份子任务清单进来，先被判成简单或复杂，再按依赖关系交给三种执行器之一，最后合成一份答案。
 1. 角色：DAG 策略的执行者，不负责规划——计划通常由上游路由层拆好后塞进输入，它只做结构校验、选执行器、收结果。
 2. 必看：依赖判定那个布尔、三个执行器各自怎么把子任务装成任务、以及合成前数成功条数；这三处决定了图怎么跑、失败怎么算。
 3. 可跳过：引用收集、反思、向量库写入与 token 兜底，都是收尾旁路，读不读都不影响理解调度。
 4. 上下游：上游是路由层传来的预设计划，下游是三个执行器，再往下才是 agent 活动。
*/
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
	/*
		[CH14][★核心] 这里声明的五分钟与三次重试只覆盖它自己发起的活动：规划、合成、记账；真正跑 agent 的那几次会在执行器内部重新声明一套更长的选项，把这层整体盖掉。
		 1. 机制：活动选项随上下文继承，执行器拿到上下文后又设置了一次，于是 agent 的超时变成十分钟；它不是取两者较小值，而是后者直接替换前者。
		 2. 为什么分开：一次规划或合成是单次模型调用，五分钟足够；一个 agent 可能连续调十几次工具，用五分钟会把正常的长任务判死。
		 3. 读代码时容易误判：看到这里写五分钟，就以为所有子任务都受它约束，实际只有开头的分解与结尾的合成受约束。
	*/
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
	/*
		[CH10][★核心] 有预设计划就直接用，没有才自己规划——同一个 workflow 因此有两种启动语义，失败处理也不同。
		 1. 机制：PreplannedDecomposition 非空时只做一次值拷贝，不产生任何 activity；为空时才调 DecomposeTask，并且失败时直接返回错误（不像 router 那样造兜底计划）。
		 2. 为什么两种语义：正常链路里规划已在 router 做过，再规划等于付两遍钱、还可能得到两份不一致的计划；直接启动 DAGWorkflow 的场景（测试、内部流程）才需要它自己规划。
		 3. 差异点：这条自规划路径传空切片而非 nil，Python 侧同样走「自动从 registry 取工具」分支，行为一致；但失败是一硬一软，读代码时不能互相套用。
		 4. 重启影响：计划在子 workflow 的输入事件里，重放不再调模型；模型那一次挂掉则子 workflow 从未启动，重试由父 workflow 决定。
	*/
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
		/*
			[CH10][★核心] 环检测是计划进入执行前的唯一一道结构校验，用 Kahn 拓扑排序实现。
			 1. 机制：只在子任务数大于 1 时执行；把 ID 与依赖拍平成 SubtaskInfo，跑一遍拓扑排序，检测到环就返回失败、整个任务结束——不会带着环去执行然后挂死。
			 2. 关键细节：cycle_detection.go 对「依赖了一个不存在的 ID」是跳过而不是报错，自依赖也跳过；所以模型幻觉出来的依赖 ID 能顺利通过这道校验，代价留给后面的等待超时来付。
			 3. 为什么必须有：hybrid 的等待是基于 completedTasks 的轮询谓词，一旦成环谓词永假，只能等满超时；有这道校验至少把成环变成快速失败。
			 4. 状态：检测结果不落库，只在失败时进 workflow 错误信息；通过时拓扑序被丢弃，执行顺序完全由 hybrid 的运行时调度决定。
		*/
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
	/*
		[CH14][★核心] 简单与复杂的界线不是「几个子任务」，而是「有没有工具」加「复杂度够不够低」：零子任务直接算简单，一个子任务还必须不带任何工具字段才算。
		 1. 机制：先算形状布尔（零个，或一个且没有建议工具、没有依赖、没有产出与消费），再与复杂度阈值取与；两个条件同时成立才走单 agent 的简单活动。
		 2. 为什么这么切：简单活动只发一次模型调用、不带工具循环；一个需要搜索的子任务送进去，会得到一个没有事实依据的回答，比多花一个 agent 更糟。
		 3. 代价：一个子任务但带工具的计划会走并行执行器，并发上限是五而实际只有一个 agent 在跑，多一层封装但不影响结果。
		 4. 这条判定只看计划形状，不看查询难度；复杂度分数由规划侧给出，估低了就会把一个多步任务塞进单 agent。
	*/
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
	/*
		[CH14][★核心] 计划里的图从来没有被算成「层」：这里只问一句有没有任何一个子任务声明了依赖，有就整份交给依赖执行器，没有就整份并行或串行。
		 1. 机制：遍历子任务看依赖数组是否为空得到一个布尔，再与计划里写的执行策略做二选一，依赖优先于策略。
		 2. 为什么不分层：拓扑序在环检测里算过一次就被丢掉，执行器不按层调度，而是每个任务各自等自己的依赖满足——层的效果是运行时自然涌现的，不是预先切好的。
		 3. 收益：计划不需要给出层号，模型只写谁等谁；同层并行度由依赖关系与并发许可共同决定，改一条依赖不用重算整张图。
		 4. 状态：这个布尔与策略字符串都不落库，只进日志与结果元数据；重放时按同一份输入重新算，结果一致。
	*/
	hasDependencies := false
	for _, subtask := range decomp.Subtasks {
		if len(subtask.Dependencies) > 0 {
			hasDependencies = true
			break
		}
	}

	// Choose execution pattern based on strategy and dependencies
	// 按策略与依赖选择执行 pattern
	execStrategy := decomp.ExecutionStrategy
	if execStrategy == "" {
		execStrategy = "parallel"
	}

	/*
		[CH10][!坑点] 只要有一个子任务带依赖，计划里写的 execution_strategy 就直接失效——hybrid 无条件胜出。
		 1. 触发条件：模型给了 execution_strategy=sequential 且某些子任务有 dependencies（这是最常见的组合），或给了 parallel 却手滑写了依赖。
		 2. 静默后果：声明串行的计划被 hybrid 并发执行，只要依赖允许，多个 agent 会同时跑；日志里只有一行 Using hybrid execution pattern for dependencies，没有任何「策略被覆盖」的提示。
		 3. 正常做法：策略与依赖冲突时应报错或至少记一条可见的降级事件；执行策略是要被遵守的契约，不是提示。
		 4. 生产写法：把「声明策略」与「实际 pattern」都写进结果 metadata，让偏差可统计——现在这两个值一个在日志里、一个在代码分支里。
	*/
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

	/*
		[CH11][★核心] 三个与条件同时成立才反思：开关为真、复杂度分数高于阈值（features.yaml 的 workflows.complexity.medium_threshold，默认 0.5）、且没有检测到 synthesis 子任务。
		 1. 机制：shouldReflect 只是 complexity > threshold 的一行比较；第三个条件是为了不破坏用户指定的输出格式（比如要求中文报告的 synthesis 子任务）。
		 2. 后果：简单任务（复杂度不高于 0.5）永不反思，复杂任务才补一刀；这与 ReAct 那边「轮次>5」的门是两套独立启发式，没有共享定义。
		 3. 状态落点：qualityScore 初值 0.5，反思成功后被评估器分数覆盖；它随后进 meta.quality_score 与 RecordPatternMetrics 的 Improved 判据。
		 4. 为什么这样设计：反思要花钱，用复杂度当代理指标是最便宜的过滤；代价是复杂度分数本身来自 decompose，估错了门就开错了。
	*/
	if config.ReflectionEnabled && shouldReflect(decomp.ComplexityScore, &config) && !hasSynthesisSubtask {
		// Only reflect if we didn't detect a synthesis subtask
		// This preserves user-specified output formats (e.g., Chinese text)
		// 仅在未检测到 synthesis subtask 时才做 reflection
		// 以保留用户指定的输出格式（例如中文文本）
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

		/*
			[CH11][★核心] 反思结果直接替换 finalResult，然后被写进 session 与向量库——用户最终看到的答案可能是反思重写版，而持久化的是同一份。
			 1. 机制：improvedResult 覆盖 finalResult 后，updateSessionWithAgentUsage 与 recordToVectorStore 都用这份新文本；agentResults 里的旧文本不更新，两者从此不一致。
			 2. 关键后果：下一轮对话的历史里是重写版，但 agent_executions 表里存的还是重写前的每个 agent 输出；想复现「模型当时看到了什么」，得回到 Temporal 的 activity payload。
			 3. 跨层变形：Go 的 string -> Redis 的 session JSON 的 history 数组 -> 下一轮 TaskInput.History，这条链上没有任何「这段是反思产物」的标记。
			 4. 生产规避：如果要做答案溯源，反思之后应当重写一份 agent_results，或者至少在 meta 里记 reflection_applied=true（现在只有 had_reflection 这个按复杂度算出来的布尔，不反映实际是否执行）。
		*/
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
		/*
			[CH11][跳过] 此处到 `// Step 6: Update session and persist` 为 hasSynthesisSubtask 的 else-if 分支，只有一句 Info 日志，属于格式保护的非主线逻辑，阅读时直接跳过。
			 1. 它做的事：hasSynthesisSubtask 且开关为真时打一条日志，说明「为保留用户指定格式不做反思」。
			 2. 为什么保留：synthesis 子任务的输出是用户明确要求的结构（比如固定 Markdown 模板），重写会破坏它。
			 3. 跳过它不影响理解反思：这是一个格式开关，不是质量判断。
		*/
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

	/*
		[CH11][!坑点] 指标里的 Improved 判据是 qualityScore > 0.7，而评估器对任何 ≥8 字符的答案都给 0.85——于是每次开了反思、答案又正常长度的 DAG 任务都会记一次「反思提升了质量」。
		 1. 触发条件：config.ReflectionEnabled 为真、复杂度过门、答案 ≥8 字符且评估没报错；此时 qualityScore 是 0.85，条件成立。短答案 0.3 或评估失败 0.5 时，外层 qualityScore > 0.5 的门会先挡住，指标不记。
		 2. 静默后果：shannon_reflection_improvements_total 这个计数器的语义退化成「DAG 任务数」，看板上「反思有效率 100%」是纯粹的假象。
		 3. 业界做法：改进率要用前后两版分数之差来算，而不是「后一版超过绝对阈值」；没有前一版分数就不该记这条指标。
		 4. 生产规避：要么在 ReflectOnResult 里同时返回初始分与最终分（现在只返回最终分），要么把这条指标改名成 reflection_attempted_total。
	*/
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

	/*
		[CH11][→下一站] DAG 这条路径上，反思的开关、重试次数、阈值、criteria、超时全部来自 activities.WorkflowConfig，而它由 GetWorkflowConfig 一次性从 features.yaml 读出。
		 1. 注意兜底：配置 activity 失败时 dag.go 会退回到一份写死的 WorkflowConfig（ReflectionEnabled: true、MaxRetries: 2、阈值 0.8），此时行为与 yaml 里的 false 相反。
		 2. 下一站：config/features.yaml :: workflows.reflection | 跨边界字段变化：yaml 的 enabled/max_retries/confidence_threshold/criteria/timeout_ms -> viper key -> WorkflowConfig 字段 -> ReflectionConfig。
	*/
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
/*
[CH14][跳过] 此处到该函数结束为合成阶段的 token 记账，阅读时直接跳过——它只为账单服务，不参与任何调度判断。
 1. 值得记的只有一条：输入 token 缺失时用总量减输出反推，避免账单里出现只有输出没有输入的行。
 2. 结论：删掉它任务照样跑完，只是用量表少一行。
*/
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
/*
[CH14][★核心] 三个 executeXxxPattern 是同一份搬运：把计划里的子任务逐个翻成执行器的任务结构，再补上会话、历史、预算与模型档位。
 1. 机制：角色优先取计划里同下标的 agent_types，缺省沿用上游上下文里的角色；建议工具、工具参数、persona 原样带过；依赖只出现在串行与混合两种任务结构上。
 2. 被丢掉的东西：每个子任务的 token 估算与整份计划的估算总量在这里不再传递，预算早已在上游换算成一个每 agent 的上限。
 3. 收益：执行器不认识「计划」这个概念，只认识任务列表；三种模式因此共用同一套 agent 调用与记账逻辑。
*/
func executeParallelPattern(
	ctx workflow.Context,
	decomp activities.DecompositionResult,
	input TaskInput,
	baseContext map[string]any,
	agentMaxTokens int,
	modelTier string,
	config activities.WorkflowConfig,
) ([]activities.AgentExecutionResult, int) {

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
	/*
		[CH10][★核心] 并发闸门只有一个数：配置里的 5，除非计划显式给了值——规则是「大于 0 就整体替换」，不是取较小值。
		 1. 机制：maxConcurrency 先取 ParallelMaxConcurrency（代码兜底 5，shannon.yaml 未配置这一项），再被 decomp.ConcurrencyLimit 整体覆盖；模型写 50 就是 50，没有任何上限钳制。
		 2. 字段变形：JSON 的 concurrency_limit -> DecompositionResult.ConcurrencyLimit -> ParallelConfig.MaxConcurrency -> 信号量容量。到这一层它就是一个许可数，不再有业务含义。
		 3. 代价：模型对并发的判断没有任何成本约束，一次写 20 个子任务加 20 的并发，就会同时打出 20 个 ExecuteAgent activity，每个都可能触发 LLM 调用与工具限流。
		 4. 生产写法：覆盖处再套一层硬上限（例如取计划值与配置上限的较小者），并把被钳制的次数打点——现在的写法等于把容量规划交给了模型。
	*/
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

	/*
		[CH14][→下一站] 三种执行器的配置在这一层就定死了：是否把前序结果传给下一步、是否解析数值、是否清空下游的工具参数。
		 1. 注意前两项来自配置中心，第三项写死为真；也就是说「下游不要复用上游工具参数」这条规则不给人关掉的余地。
		 2. 下一站：go/orchestrator/internal/workflows/patterns/execution/sequential.go :: ExecuteSequential | 跨边界字段变化：[]SequentialTask（含 Dependencies）+ SequentialConfig -> 同步循环里的单次 agent 调用。
	*/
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
	/*
		[CH10][★核心] hybrid 用同一个覆盖规则，但语义不同：这里的并发数是「同时在跑的 agent」，等依赖的协程不占许可。
		 1. 机制：每个子任务一个协程，先 AwaitWithTimeout 等依赖（不持许可），依赖满足后才 Acquire；所以一条 N 步链式计划即使并发设成 5，实际也只有一个 agent 在跑。
		 2. 字段变形：concurrency_limit 同样直接替换 HybridConfig.MaxConcurrency 再进信号量容量；这段与 parallel 分支逐字同构，改一处必须改两处。
		 3. 对计划的影响：并发数只影响「无依赖子任务」的并行度，模型想通过调大并发加速一条链式计划是无效的——这是计划语义与执行语义之间最容易误判的一点。
		 4. 状态：信号量是 Temporal 的 workflow 状态，许可的获取与释放都进 Event History，重启后由重放重建，不会出现许可泄漏。
	*/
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

	/*
		[CH10][→下一站] 计划在这里被翻译成执行器入参，是进 activity 边界之前的最后一层。
		 1. 下一站：go/orchestrator/internal/workflows/patterns/execution/hybrid.go :: ExecuteHybrid | 跨边界字段变化：DecompositionResult.Subtasks -> []HybridTask{ID,Description,SuggestedTools,ToolParameters,Role,Dependencies}；EstimatedTokens 与 AgentTypes 在这一跳被丢弃（Role 已提前拍平进每个 HybridTask）。
		 2. 顺带记住三件被丢掉的东西：每个子任务的 token 估算、token_estimates 映射、以及 TotalEstimatedTokens——预算在 router 那层已换算成 budget_agent_max，执行层不再看这些字段。
	*/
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
	/*
		[CH14][!避坑] 交付前按计划里的任务顺序，把以任务标识为键的映射摊成切片——合成阶段看到的次序才和计划一致。
		 1. 平时容易踩的雷：直接把映射里的值追加进切片，Go 的遍历顺序随机，同一份计划两次执行得到两种结果顺序，合成提示词与持久化记录都跟着抖。
		 2. 这段怎么做：先按计划里的任务顺序遍历，命中才追加；失败的任务因为不在映射里而被跳过，顺序仍然稳定。
		 3. 避开的后果：合成看到的上下文顺序固定，回归对比不会出现「内容一样、顺序不同」的假差异；代价是失败任务在这一步彻底消失，长度比计划短。
	*/
	var agentResults []activities.AgentExecutionResult
	for _, task := range hybridTasks {
		if taskResult, found := result.Results[task.ID]; found {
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

/*
[CH10][跳过] 此处到该函数结束为向量库写入的非主线逻辑，不影响理解主链，阅读时直接跳过。
 1. 它做的事：把最终答案与复杂度写进向量库供后续相似检索，调用点用 _ = 接住错误，失败不影响任务结果。
 2. 结论：与规划、分解、执行策略都无关，读它不会帮你理解任何一个子任务是怎么被调度的。
*/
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
