package execution

import (
	"fmt"
	"maps"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/agents"
)

// HybridConfig controls hybrid parallel/sequential execution with dependencies
// HybridConfig 控制带依赖的 hybrid 并行/串行执行
type HybridConfig struct {
	MaxConcurrency           int                                        // Maximum concurrent agents 注：最大并发 agent 数
	EmitEvents               bool                                       // Whether to emit streaming events 注：是否发送 streaming 事件
	Context                  map[string]any                             // Base context for all agents 注：所有 agent 共用的基础 context
	DependencyWaitTimeout    time.Duration                              // Max time to wait for dependencies 注：等待依赖完成的最长时间
	DependencyCheckInterval  time.Duration                              // Interval between dependency checks (default 30s) 注：依赖检查间隔（默认 30s）
	PassDependencyResults    bool                                       // Pass dependency results to dependent tasks 注：把依赖结果传给依赖它的 task
	ClearDependentToolParams bool                                       // Clear tool params for dependent tasks 注：清空下游 task 的 tool 参数
	PrefilledResults         map[string]activities.AgentExecutionResult // Pre-populated results from external sources (child workflows, previous phases) 注：来自外部来源的预填结果（子 workflow、之前的阶段）
}

// HybridTask represents a task with dependencies
// HybridTask 表示一个带依赖的 task
type HybridTask struct {
	ID             string
	Description    string
	SuggestedTools []string
	ToolParameters map[string]any
	PersonaID      string
	Role           string
	ParentArea     string
	Dependencies   []string // IDs of tasks this depends on 注：该 task 依赖的 task ID
	// Optional per-task context overrides (e.g., task contracts)
	// 可选的单 task context 覆盖（例如 task contract）
	ContextOverrides map[string]any
}

// HybridResult contains results from hybrid execution
// HybridResult 包含 hybrid 执行的结果
type HybridResult struct {
	Results     map[string]activities.AgentExecutionResult // Keyed by task ID 注：以 task ID 为 key
	TotalTokens int
	Metadata    map[string]any
}

// ExecuteHybrid runs tasks with dependency management.
// Tasks without dependencies run in parallel up to MaxConcurrency.
// Tasks with dependencies wait for their dependencies to complete first.
//
// ## Concurrency Model
//
// This function uses workflow.Go to launch concurrent coroutines. However, Temporal
// workflows execute in a **single-threaded, deterministic** event loop. The "concurrency"
// is cooperative, not preemptive:
//
//   - All workflow.Go coroutines run on the same thread
//   - Coroutines yield control at blocking operations (channel reads, activity calls, workflow.Sleep)
//   - Shared state (completedTasks, taskResults) is safe to access without mutexes
//   - The workflow scheduler ensures deterministic replay from event history
//
// This means:
//   - No race conditions between goroutines accessing shared maps
//   - No need for sync.Mutex on completedTasks or taskResults
//   - Execution is fully deterministic and replayable
//
// For more details, see: https://docs.temporal.io/develop/go/foundations#workflows
// 无依赖的 task 并行执行（不超过 MaxConcurrency），有依赖的 task 等依赖完成后再跑。
// 并发模型：workflow.Go 启动的协程运行在 Temporal 单线程确定性 event 循环中，"并发"是协作式的：
// 所有协程同线程运行，仅在阻塞操作（channel 读、activity 调用、workflow.Sleep）处让出控制权；
// 因此共享状态（completedTasks、taskResults）无需加锁即可安全访问，不存在竞态，执行完全确定、可重放。
func ExecuteHybrid(
	ctx workflow.Context,
	tasks []HybridTask,
	sessionID string,
	history []string,
	config HybridConfig,
	budgetPerAgent int,
	userID string,
	modelTier string,
) (*HybridResult, error) {

	logger := workflow.GetLogger(ctx)
	logger.Info("Starting hybrid execution",
		"task_count", len(tasks),
		"max_concurrency", config.MaxConcurrency,
	)

	// Create channels for coordination
	// 创建用于协调的 channel
	semaphore := workflow.NewSemaphore(ctx, int64(config.MaxConcurrency))
	resultsChan := workflow.NewChannel(ctx)

	// Track task completion status (safe without mutex due to Temporal's single-threaded model)
	// Temporal 单线程模型下，不加互斥锁访问共享状态也是安全的。
	// [SG2:go6.exec.hybrid-role] 依赖图在这里被执行：每个子任务一个协程，先等依赖满足、再抢并发许可；等待上限来自配置、默认 360 秒，超出就把这个子任务判失败。
	// 三个执行器里只有它按 dependencies 等待，自己也不调模型，依赖满足后把单个任务交给并行执行器跑。
	// 完成判据是 completedTasks 这张表而不是结果表：失败的任务也会被写进去，于是下游照常开跑。
	completedTasks := make(map[string]bool)
	taskResults := make(map[string]activities.AgentExecutionResult)
	totalTokens := 0

	// Merge prefilled results from external sources (child workflows, previous execution phases)
	// This enables cross-phase dependency resolution
	// 合并外部预填结果（子 workflow、前一阶段），从而支持跨阶段依赖解析。
	if len(config.PrefilledResults) > 0 {
		for id, result := range config.PrefilledResults {
			taskResults[id] = result
			completedTasks[id] = true
		}
		logger.Info("Prefilled dependency results from external sources",
			"prefilled_count", len(config.PrefilledResults),
		)
	}

	// Build task index for quick lookup
	// 构建 task 索引以便快速查找
	// [SG2:go6.exec.hybrid-dead-taskindex] 这段建了任务标识到任务指针的索引，作为参数一路传进单任务执行函数，函数体里从未读过一次——删掉不影响行为。
	// 真正判完成的是 completedTasks 这个布尔映射；读代码时别把 taskIndex 当成依赖解析的数据结构。
	taskIndex := make(map[string]*HybridTask)
	for i := range tasks {
		taskIndex[tasks[i].ID] = &tasks[i]
	}

	// Launch task executor for each task
	// 为每个 task 启动执行协程
	for i := range tasks {
		task := tasks[i]
		idx := i // Capture index for closure 注：捕获索引供闭包使用
		workflow.Go(ctx, func(ctx workflow.Context) {
			executeHybridTask(
				ctx,
				task,
				idx,
				taskIndex,
				completedTasks,
				taskResults,
				semaphore,
				resultsChan,
				sessionID,
				history,
				config,
				budgetPerAgent,
				userID,
				modelTier,
			)
		})
	}

	// Collect results
	// 收集结果
	successCount := 0
	errorCount := 0

	for range tasks {
		var result taskExecutionResult
		// [SG2:go6.exec.hybrid-fixed-collect] 收集端固定收任务数条消息，不管成功失败：每个协程保证发且只发一条，收齐才往下走。
		// 协程有三条退出路径——等依赖超时、抢许可失败、执行报错——每条都先发一条消息再返回，所以主协程不需要知道任何任务的结局。
		// 否则就要额外维护还有几个在跑的计数器，漏减一次就永久挂起；收满即走的代价是失败只体现为计数，函数仍返回 nil 错误。
		resultsChan.Receive(ctx, &result)

		if result.Error != nil {
			logger.Error("Task execution failed",
				"task_id", result.TaskID,
				"error", result.Error,
			)
			// [SG2:go6.exec.hybrid-failed-marks-complete] 失败的子任务也被写进完成表：下游的等待谓词看到的是它结束了，不是它成功了。
			// 不这样写，所有依赖它的任务会一起等满超时，一个错误放大成一片超时；代价是下游带着缺失的依赖结果开跑，产出一段没有依据的内容。
			// 想知道污染扩散到哪，不能看成功失败计数，要看结果表里缺了哪些键——缺键就是断点。
			completedTasks[result.TaskID] = true // Mark failed task as completed to unblock dependents 注：把失败的 task 也标记为完成，以解除对下游的阻塞
			errorCount++
		} else {
			completedTasks[result.TaskID] = true
			taskResults[result.TaskID] = result.Result
			totalTokens += result.Result.TokensUsed
			successCount++
		}
	}

	logger.Info("Hybrid execution completed",
		"total_tasks", len(tasks),
		"successful", successCount,
		"failed", errorCount,
		"total_tokens", totalTokens,
	)

	return &HybridResult{
		Results:     taskResults,
		TotalTokens: totalTokens,
		Metadata: map[string]any{
			"total_tasks": len(tasks),
			"successful":  successCount,
			"failed":      errorCount,
		},
	}, nil
}

// taskExecutionResult is sent through the results channel
// taskExecutionResult 通过结果 channel 传递
type taskExecutionResult struct {
	TaskID string
	Result activities.AgentExecutionResult
	Error  error
}

// executeHybridTask handles execution of a single task with dependency management
// executeHybridTask 处理单个 task 的执行并管理其依赖
func executeHybridTask(
	ctx workflow.Context,
	task HybridTask,
	originalIndex int,
	taskIndex map[string]*HybridTask,
	completedTasks map[string]bool,
	taskResults map[string]activities.AgentExecutionResult,
	semaphore workflow.Semaphore,
	resultsChan workflow.Channel,
	sessionID string,
	history []string,
	config HybridConfig,
	budgetPerAgent int,
	userID string,
	modelTier string,
) {
	logger := workflow.GetLogger(ctx)

	// Wait for dependencies if any
	// 有依赖时先等待依赖完成
	if len(task.Dependencies) > 0 {
		logger.Info("Waiting for dependencies",
			"task_id", task.ID,
			"dependencies", task.Dependencies,
		)

		if !waitForDependencies(ctx, task.Dependencies, completedTasks, config.DependencyWaitTimeout) {
			resultsChan.Send(ctx, taskExecutionResult{
				TaskID: task.ID,
				Error:  fmt.Errorf("timeout waiting for dependencies"),
			})
			return
		}

		logger.Info("Dependencies satisfied",
			"task_id", task.ID,
		)
	}

	// Acquire semaphore for execution
	// 获取信号量后再执行
	if err := semaphore.Acquire(ctx, 1); err != nil {
		resultsChan.Send(ctx, taskExecutionResult{
			TaskID: task.ID,
			Error:  fmt.Errorf("failed to acquire semaphore: %w", err),
		})
		return
	}
	// [SG2:go6.exec.hybrid-dep-timeout] 依赖等待是一个带超时的谓词，超时值来自 HybridConfig.DependencyWaitTimeout（配置未设时加载器补 360 秒）；等不到就往结果通道发一条 timeout waiting for dependencies 再返回，不重试，这个子任务判失败、整个 hybrid 仍返回成功。
	// Dependencies 从计划 JSON 原样传到这里，没有 ID 归一化，也没有这个 ID 是否存在的校验，只被当作 map 的键来查；[SG2:go6.exec.hybrid-acquire-after-wait] 许可的获取放在依赖等待之后，释放挂在 defer 上——等待中的任务不占并发额度，任何退出路径都会归还。
	// 反过来先抢许可再等依赖，一条十步的链式计划会把许可全占满，十个协程互相等对方释放，谁也跑不动；所以这里的并发上限约束的是真正在调模型的 agent 数，链式计划的并发度自然是一。
	defer semaphore.Release(1)

	// Prepare task context
	// 准备 task context
	taskContext := make(map[string]any)
	maps.Copy(taskContext, config.Context)
	if task.ContextOverrides != nil {
		maps.Copy(taskContext, task.ContextOverrides)
	}
	taskContext["role"] = task.Role
	taskContext["task_id"] = task.ID
	if task.ParentArea != "" {
		taskContext["parent_area"] = task.ParentArea
	}

	// Add dependency results if configured
	// 按配置注入依赖结果
	if config.PassDependencyResults && len(task.Dependencies) > 0 {
		depResults := make(map[string]any)
		for _, depID := range task.Dependencies {
			if result, ok := taskResults[depID]; ok {
				depResults[depID] = map[string]any{
					"response": result.Response,
					"tokens":   result.TokensUsed,
					"success":  result.Success,
				}
			}
		}
		if len(depResults) > 0 {
			taskContext["dependency_results"] = depResults
			logger.Info("Injected dependency_results into task context",
				"task_id", task.ID,
				"dependency_count", len(depResults),
			)
		}
	}

	// Clear tool parameters for dependent tasks if configured
	// 按配置清空下游 task 的 tool 参数
	if config.ClearDependentToolParams && len(task.Dependencies) > 0 && task.ToolParameters != nil {
		task.ToolParameters = nil
	}

	// Compute agent name using station names for deterministic, human-readable IDs
	// 用站点名计算 agent 名称，得到确定且可读的 ID
	wid := workflow.GetInfo(ctx).WorkflowExecution.ID
	if config.Context != nil {
		if p, ok := config.Context["parent_workflow_id"].(string); ok && p != "" {
			wid = p
		}
	}
	agentName := agents.GetAgentName(wid, originalIndex)

	// Emit agent started event (parent workflow when available)
	// 发出 agent started 事件（有 parent workflow 时发给它）
	if config.EmitEvents {
		_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate",
			activities.EmitTaskUpdateInput{
				WorkflowID: wid,
				EventType:  activities.StreamEventAgentStarted,
				AgentID:    agentName,
				Timestamp:  workflow.Now(ctx),
			}).Get(ctx, nil)
	}

	// Execute the task using parallel or sequential execution patterns
	// 用并行或串行执行模式执行该 task
	// [SG2:go6.exec.hybrid-handoff-config] 交给并行执行器的是一份长度为一的任务列表，并发上限写成一、不发事件、agent 名偏移传原下标——内层不再并行，事件也不会重复发。
	// AgentIndexOffset 传原下标，是为了让内层生成的 agent 名与本层命名一致，否则同一个任务会在事件里出现两个名字。
	// 内层信号量容量恒为 1，永远不会排队；真正限制并发的还是本层这把信号量。
	parallelTask := ParallelTask{
		ID:               task.ID,
		Description:      task.Description,
		SuggestedTools:   task.SuggestedTools,
		ToolParameters:   task.ToolParameters,
		PersonaID:        task.PersonaID,
		Role:             task.Role,
		ContextOverrides: task.ContextOverrides,
	}

	parallelConfig := ParallelConfig{
		MaxConcurrency:   1, // Single task execution 注：单 task 执行
		Context:          taskContext,
		EmitEvents:       false,         // Already handled 注：已在外部处理
		AgentIndexOffset: originalIndex, // Align inner agent name with hybrid's naming 注：让内层 agent 名与 hybrid 的命名对齐
	}

	result, err := ExecuteParallel(
		ctx,
		[]ParallelTask{parallelTask},
		sessionID,
		history,
		parallelConfig,
		budgetPerAgent,
		userID,
		modelTier,
	)

	if err != nil {
		// Emit error event (parent workflow when available)
		// 发出 error 事件（有 parent workflow 时发给它）
		if config.EmitEvents {
			_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate",
				activities.EmitTaskUpdateInput{
					WorkflowID: wid,
					EventType:  activities.StreamEventErrorOccurred,
					AgentID:    agentName,
					Message:    err.Error(),
					Timestamp:  workflow.Now(ctx),
				}).Get(ctx, nil)
		}

		resultsChan.Send(ctx, taskExecutionResult{
			TaskID: task.ID,
			Error:  err,
		})
		return
	}

	// Emit completion event (parent workflow when available)
	// 发出完成事件（有 parent workflow 时发给它）
	// [SG2:go6.exec.hybrid-inner-parallel-hop] 混合执行并不自己调 activity：每个任务都绕经 ExecuteParallel 的单元素路径，各建一次信号量、一个协程、一个收集用 future。
	// 所以 hybrid 的真实并发由外层循环决定，parallelConfig 里的 1 只限制内层；要调吞吐去改外层 MaxConcurrency，不是这里。
	// 内层错误被翻成 resultsChan 里的一条 Error、空结果翻成 no result from execution，两者都不向上返回 error——失败只能从聚合结果数出来。
	if config.EmitEvents && len(result.Results) > 0 {
		_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate",
			activities.EmitTaskUpdateInput{
				WorkflowID: wid,
				EventType:  activities.StreamEventAgentCompleted,
				AgentID:    agentName,
				Timestamp:  workflow.Now(ctx),
			}).Get(ctx, nil)
	}

	// Send result
	// 发送结果
	if len(result.Results) > 0 {
		resultsChan.Send(ctx, taskExecutionResult{
			TaskID: task.ID,
			Result: result.Results[0],
		})
	} else {
		resultsChan.Send(ctx, taskExecutionResult{
			TaskID: task.ID,
			Error:  fmt.Errorf("no result from execution"),
		})
	}
}

// waitForDependencies waits for all dependencies to complete
// waitForDependencies 等待所有依赖完成
func waitForDependencies(
	ctx workflow.Context,
	dependencies []string,
	completedTasks map[string]bool,
	timeout time.Duration,
) bool {
	logger := workflow.GetLogger(ctx)

	ok, err := workflow.AwaitWithTimeout(ctx, timeout, func() bool {
		for _, depID := range dependencies {
			if !completedTasks[depID] {
				return false
			}
		}
		return true
	})
	if err != nil {
		// [SG2:go6.exec.hybrid-missing-dep-id] 依赖一个不存在的 ID，这个子任务会安静地等满整个超时（默认 360 秒）再失败：那个键永远不会被写进完成表。
		// 触发条件是模型把依赖写成上一步的描述文本、拼错 ID，或引用了被过滤掉的任务；计划阶段没有存在性校验，所以能顺利进入执行——后果是白等六分钟、计入错误数，下游因它被标完成而照常启动，最终合成用缺了一块的结果集，整体状态仍是成功。
		// [SG2:go6.exec.hybrid-await-predicate] 等依赖用一次带超时的谓词等待（AwaitWithTimeout），不是自己写循环加睡眠：完成表一变就立刻重新求值；配置里的 DependencyCheckInterval（注释写默认 30 秒）没有任何读者，上下文取消时这里也返回 false，调用方会把它报成同一条 timeout 文案。
		logger.Debug("Context cancelled during dependency wait", "error", err)
		return false
	}
	if !ok {
		logger.Warn("Dependency wait timeout",
			"dependencies", dependencies,
			"timeout", timeout,
		)
		return false
	}
	return true
}
