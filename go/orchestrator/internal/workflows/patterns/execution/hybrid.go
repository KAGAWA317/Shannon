/*
[CH10][导读] 依赖图在这里被执行：谁等谁由 dependencies 决定，等待上限写死 360 秒，超出就当这个子任务失败。
 1. 角色：ExecuteHybrid 是三种执行器里唯一真正读 dependencies 的一个；它把每个子任务丢进独立协程，靠 completedTasks 这个 map 判断依赖是否满足。
 2. 必看：入口的收集循环、executeHybridTask 的单任务执行、waitForDependencies 的轮询条件，以及「失败的 task 也算完成」那一句——它决定了下游不会被永久卡住。
 3. 可跳过：taskIndex 的构建（建了但没人读）、以及 PrefilledResults 的合并分支（只在预填场景用）。
 4. 上下游：上游是 dag.go 的 executeHybridPattern 传入的 HybridTask 列表；下游它把每个任务转成单任务调 ExecuteParallel，再往下才是 ExecuteAgent。
*/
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
/*
[CH14][导读] 依赖图真正被执行的地方：每个子任务一个协程，先等依赖、再抢许可，谁先满足谁先跑。
 1. 角色：三种执行器里唯一读依赖数组的一个；它自己不调模型，等依赖满足后把单个任务交给并行执行器跑。
 2. 必看：完成表与结果表两个映射、等待依赖的谓词、失败任务也被标完成的那一行、以及并发许可的获取位置。
 3. 可跳过：预填结果的合并分支（只在跨阶段复用结果时用到）与建了却没人读的任务索引。
 4. 上下游：上游是计划层的混合装配，下游是并行执行器，再往下是 agent 活动。
*/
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
	/*
		[CH10][跳过] 此处到该 map 构建结束为 taskIndex 的非主线逻辑，建了但没有任何读者，不影响理解主链，阅读时直接跳过。
		 1. 它做的事：把任务 ID 映射到 *HybridTask，作为参数一路传进 executeHybridTask，函数体里从未使用。
		 2. 结论：重构残留，删掉不影响行为；真正用来判完成的是 completedTasks 这个 bool map。
	*/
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

	/*
		[CH14][★核心] 收集端固定收「任务数」条消息，不管成功还是失败：每个协程保证发且只发一条，收齐才继续往下走。
		 1. 机制：循环次数写死为任务数，收到一条就按有无错误分流——有错只记错误数，无错写进结果表并累加 token。
		 2. 为什么用固定次数：协程可能在等依赖超时、抢许可失败、执行报错这三条路径上退出，只有每条路径都发一条消息，才能保证不会少收或多收。
		 3. 收益：主协程不需要知道任何任务的结局，收满即走；否则就要额外维护「还有几个在跑」的计数器，漏减一次就永久挂起。
		 4. 状态：完成表与结果表都是工作流内存映射，单线程调度下不加锁；重放时按事件历史重建。
	*/
	for range tasks {
		var result taskExecutionResult
		resultsChan.Receive(ctx, &result)

		if result.Error != nil {
			logger.Error("Task execution failed",
				"task_id", result.TaskID,
				"error", result.Error,
			)
			/*
				[CH14][★核心] 失败的子任务也被写进完成表——这一行是整张图不会整体挂死的关键，也是错误向下游扩散的起点。
				 1. 机制：错误分支里先标记完成，再决定是否写结果；所以下游的等待谓词看到的是「它结束了」，而不是「它成功了」。
				 2. 为什么必须这样：谓词只认完成表不认结果表；失败不标记，所有依赖它的任务会一起等满超时，一个错误放大成一片超时。
				 3. 代价：下游会带着缺失的依赖结果开跑，拿不到上游产物却照常执行，产出一段没有依据的内容，而每个节点看起来都是成功。
				 4. 判断依据：想知道污染扩散到哪，不能看成功失败计数，要看结果表里缺了哪些键——缺键就是断点；完成表只在工作流内存里，重放时由已完成的活重建。
			*/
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

		/*
			[CH10][★核心] 依赖等待是一个谓词轮询，超时来自配置的 360 秒；等不到就把这个子任务判失败，而不是让整个任务失败。
			 1. 机制：waitForDependencies 用 AwaitWithTimeout 反复求值「所有依赖 ID 都在 completedTasks 里」，超时返回 false，当前任务立刻往 resultsChan 发一条 timeout waiting for dependencies 然后返回。
			 2. 关键设计：失败的子任务在收集端也会被标成 completed，否则它的下游会一起卡到超时——用「污染向下传播」换「不整体挂死」。
			 3. 字段变形：Dependencies []string 从计划 JSON 一路原样传到这里，没有任何 ID 归一化或存在性校验，它只被当作 map 的键来查。
			 4. 状态落点：completedTasks 是 workflow 内存里的 map，重放时由已完成的 activity 结果重建；进程重启不会丢掉「谁完成过」，但在等的计时会从重放点重新开始。
		*/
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
	/*
		[CH14][!避坑] 许可的获取放在依赖等待之后、释放用 defer 兜住所有退出路径——这两件事一起保证了等待中的任务不占并发额度。
		 1. 平时容易踩的雷：进协程先抢许可再等依赖，一条十步的链式计划会把许可全占满，十个协程互相等对方释放，谁也跑不动。
		 2. 这段怎么做：先等依赖满足再申请许可；拿到之后立刻 defer 释放，后面无论是执行报错还是结果为空都会归还。
		 3. 避开的后果：并发上限约束的是真正在调模型的 agent 数，链式计划的并发度自然是一；也不会出现某条错误路径漏释放导致的永久卡死。
	*/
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
	/*
		[CH14][→下一站] 依赖在这里已经被消费完，交给并行执行器的是一个长度为一的任务列表，并发上限写成一——内层不再并行。
		 1. 关键：任务结构上也有依赖字段，但进入并行执行器后不会再被读一次，等待只发生在这一层。
		 2. 下一站：go/orchestrator/internal/workflows/patterns/execution/parallel.go :: ExecuteParallel | 跨边界字段变化：单个混合任务 -> 单元素任务列表（并发一、不发事件、agent 名偏移传原位置）。
	*/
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

	/*
		[CH10][→下一站] 混合执行并不自己调 activity，它把单个任务再交给并行执行器，这是全章最容易被忽略的一次内部转手。
		 1. 下一站：go/orchestrator/internal/workflows/patterns/execution/parallel.go :: ExecuteParallel | 跨边界字段变化：HybridTask（Dependencies 已消费完） -> []ParallelTask（长度恒为 1，MaxConcurrency 恒为 1，EmitEvents=false，AgentIndexOffset 传原下标以保持 agent 名一致）。
		 2. 要点：依赖在进 parallel 之前就已满足，所以 ParallelTask 上那个同名 Dependencies 字段从头到尾没人读——两处结构体同名不同义，别以为等待逻辑在 parallel 里。
	*/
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
/*
[CH10][!坑点] 依赖了一个不存在的 ID，这个子任务会安静地等满 360 秒再失败。
 1. 触发条件：模型把依赖写成上一步的描述文本而不是 ID、拼错 ID、或引用了被过滤掉的任务；环检测对这类情况是跳过，所以计划能顺利进入执行。
 2. 静默后果：这个子任务白等六分钟，然后被计入 errorCount；下游因它被标记完成而照常启动，拿到的是空的结果；最终合成用缺了一块的结果集，status 仍是 success。
 3. 正常做法：计划进执行前应校验「每个依赖 ID 都存在于子任务集合里」，缺失即拒绝或补成无依赖；等待超时也该升格成可见的失败原因，而不是一个计数。
 4. 生产写法：把等待时长与超时次数打点，超阈值时把计划原文一起记下来——否则你只看到任务慢了六分钟，看不到是谁的 ID 写错了。
*/
func waitForDependencies(
	ctx workflow.Context,
	dependencies []string,
	completedTasks map[string]bool,
	timeout time.Duration,
) bool {
	logger := workflow.GetLogger(ctx)

	/*
		[CH14][!避坑] 等依赖用的是一次带超时的谓词等待，而不是自己写循环加睡眠：完成表一变，运行时会立刻重新求值。
		 1. 平时容易踩的雷：循环里睡固定间隔去查，既产生大量定时器事件，又在依赖早已满足时白等一个间隔。
		 2. 这段怎么做：把「所有依赖都在完成表里」写成谓词交给运行时，超时由配置传入（默认六分钟）；谓词满足立即返回，取消时返回错误。
		 3. 避开的后果：依赖一完成就继续，没有轮询间隔的额外延迟；睡眠与定时器都走确定性接口，重放不会因为墙钟差异得到不同分支。
	*/
	ok, err := workflow.AwaitWithTimeout(ctx, timeout, func() bool {
		for _, depID := range dependencies {
			if !completedTasks[depID] {
				return false
			}
		}
		return true
	})
	if err != nil {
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
