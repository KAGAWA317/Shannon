/*
[CH10][导读] 没有依赖的子任务在这里并发跑：信号量限流，收集器统一收口，每个许可要等结果被收走才释放。
 1. 角色：ExecuteParallel 是 parallel 与 hybrid 共用的执行底座——hybrid 的每个任务最终也是通过它跑的，所以它的并发语义决定了整个引擎的实际吞吐。
 2. 必看：信号量创建、每任务协程里的 acquire/release 顺序、收集器注册 future 的闭包，以及排空条件。
 3. 可跳过：文件末尾的 persistAgentExecutionLocal（与其它文件同名函数逐字重复，只为绕开包循环导入）。
 4. 上下游：上游是 dag.go 的 executeParallelPattern；下游是 ExecuteAgent 或 ExecuteAgentWithBudget 两个 activity，取决于是否传了 budgetPerAgent。
*/
package execution

import (
	"encoding/json"
	"maps"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/agents"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	imodels "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/models"
	pricing "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
)

// ParallelConfig controls parallel execution behavior
// ParallelConfig 控制并行执行行为
type ParallelConfig struct {
	MaxConcurrency   int                // Maximum concurrent agents 注：最大并发 agent 数
	Semaphore        workflow.Semaphore // Concurrency control (interface, not pointer) 注：并发控制（接口，不是指针）
	EmitEvents       bool               // Whether to emit streaming events 注：是否发送流式事件
	Context          map[string]any     // Base context for all agents 注：所有 agent 的公共上下文
	AgentIndexOffset int                // Offset added to loop index for GetAgentName (used by hybrid executor) 注：传给 GetAgentName 时叠加到循环下标上的偏移（供 hybrid executor 使用）
}

// ParallelTask represents a task to execute in parallel
// ParallelTask 表示一个待并行执行的任务
/*
[CH10][!坑点] ParallelTask 上有 Dependencies 字段，但并行执行器从不读它——把带依赖的计划送进 parallel，依赖会被静默忽略。
 1. 触发条件：计划用 produces/consumes 表达先后（P2P 模式）而 dependencies 数组为空；dag.go 的 hasDependencies 只看 Dependencies，于是判定无依赖、走 parallel 分支。
 2. 静默后果：本应先产出的子任务与消费者同时开跑，消费者拿不到上游结果（context 里没有 dependency_results），输出里出现「缺少输入」式的空洞，但每个 activity 都是 success。
 3. 正常做法：判定是否有依赖时把 produces/consumes 也算进去，或在 ParallelTask 里真正实现等待；两套表达依赖的字段必须有同一套判定。
 4. 生产写法：计划进执行前做一次规范化——把 consumes 反查成 dependencies，让下游只认一个字段。
*/
type ParallelTask struct {
	ID             string
	Description    string
	SuggestedTools []string
	ToolParameters map[string]any
	PersonaID      string
	Role           string
	ParentArea     string
	Dependencies   []string // For hybrid parallel/sequential execution 注：用于混合并行/串行执行
	// Optional per-task context overrides (e.g., task contracts)
	// 可选的单任务上下文覆盖（例如 task contracts）
	ContextOverrides map[string]any
}

// ParallelResult contains results from parallel execution
// ParallelResult 保存并行执行的结果
type ParallelResult struct {
	Results     []activities.AgentExecutionResult
	TotalTokens int
	Metadata    map[string]any
}

// ExecuteParallel runs multiple tasks in parallel with concurrency control.
// ExecuteParallel 在并发控制下并行运行多个任务。
// It supports optional budget enforcement and streaming events.
// 支持可选的预算约束与流式事件。
/*
[CH14][导读] 并行执行器是这一章的发动机：任务列表进来，协程按许可数放行，结果按完成顺序被收集、按原始位置被放回。
 1. 角色：无依赖计划的执行底座，混合模式里每个任务最终也走它一次，所以这里的并发语义决定了整个引擎的实际吞吐。
 2. 必看：信号量容量、协程里取许可与放许可的位置、选择器如何动态登记、以及排空条件。
 3. 可跳过：token 记账、执行记录落库、记忆写入这三段旁路，它们只影响观测数据。
 4. 上下游：上游是计划层的并发上限，下游是带预算与不带预算两种 agent 活动。
*/
func ExecuteParallel(
	ctx workflow.Context,
	tasks []ParallelTask,
	sessionID string,
	history []string,
	config ParallelConfig,
	budgetPerAgent int,
	userID string,
	modelTier string,
) (*ParallelResult, error) {

	logger := workflow.GetLogger(ctx)
	logger.Info("Starting parallel execution",
		"task_count", len(tasks),
		"max_concurrency", config.MaxConcurrency,
	)

	// Create semaphore if not provided
	// 未提供信号量时创建
	if config.Semaphore == nil {
		/*
			[CH10][★核心] 并发上限落成一个 Temporal 信号量的容量，而不是进程内 mutex 或 worker 池。
			 1. 机制：MaxConcurrency 直接成为许可数；每个任务协程在真正发起 activity 之前 Acquire(1)，所以「同时在飞的 agent 数」被严格限制，超出的协程停在 Acquire 上。
			 2. 为什么用信号量：许可的获取与释放属于 workflow 状态，会写进 Event History；worker 崩溃重启后按历史重放，许可数不会漂移，也不会出现「进程死了但许可没还」的泄漏。
			 3. 代价：这是协作式并发，所有协程在同一个确定性事件循环里；一个 agent 慢不会阻塞别的协程推进，但 activity 的调度顺序仍由历史决定，不能指望它像线程池那样抢占。
			 4. 边界：容量为 0 或负数会让信号量永久阻塞；dag.go 只让大于 0 的 concurrency_limit 覆盖，config 兜底 5 兜住了空值。
		*/
		config.Semaphore = workflow.NewSemaphore(ctx, int64(config.MaxConcurrency))
	}

	// Channel for collecting in-flight futures with a release handshake
	// 收集进行中 future 的 channel 带释放握手：信号量要等收集器处理完结果后才释放。
	futuresChan := workflow.NewChannel(ctx)

	// Track futures with their original index
	// 按原始下标跟踪 future
	type futureWithIndex struct {
		Index   int
		Future  workflow.Future
		Release workflow.Channel // send a signal when it's safe to release the semaphore 注：可安全释放信号量时发送信号
	}

	// Activity options
	// Activity 选项
	activityOpts := workflow.ActivityOptions{
		StartToCloseTimeout: agentStartToCloseTimeout(config.Context, 10*time.Minute),
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOpts)

	// Launch parallel executions
	// 启动并行执行
	for i, task := range tasks {

		/*
			[CH14][★核心] 协程是一次性全开的：有几个子任务就起几个协程，真正限制同时干活的是许可，不是协程数。
			 1. 机制：每个协程第一件事是申请一个许可，拿不到就停在那里；拿到之后才发活动、发事件、登记结果。
			 2. 为什么不用协程池：Temporal 的协程是协作式调度的轻量对象，停一千个也只是历史里的等待点，不需要池化；许可才是成本边界。
			 3. 收益：并发上限可以远小于任务数，排队发生在工作流内部，而不是把活动全部打出去等对端限流。
			 4. 代价：所有协程一启动就都进了事件历史，任务特别多时历史体积与重放成本随任务数线性增长，与并发上限无关。
		*/
		workflow.Go(ctx, func(ctx workflow.Context) {
			// Acquire semaphore
			// 获取信号量
			if err := config.Semaphore.Acquire(ctx, 1); err != nil {
				logger.Error("Failed to acquire semaphore",
					"task_id", task.ID,
					"error", err,
				)
				futuresChan.Send(ctx, futureWithIndex{Index: i, Future: nil, Release: nil})
				return
			}
			// Create a release channel so the collector can signal when to release
			// 创建释放 channel，供收集器通知何时释放
			rel := workflow.NewChannel(ctx)

			// Prepare task context
			// 准备任务上下文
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

			// Compute agent name using station names for deterministic, human-readable IDs
			// 用 station 名称生成 agent 名称，得到确定且可读的 ID
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if config.Context != nil {
				if p, ok := config.Context["parent_workflow_id"].(string); ok && p != "" {
					wid = p
				}
			}
			agentName := agents.GetAgentName(wid, i+config.AgentIndexOffset)

			// Emit agent started event (publish under parent workflow when available)
			// 发送 agent started 事件（有父 workflow 时挂在父 workflow 下发布）
			if config.EmitEvents {
				_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate",
					activities.EmitTaskUpdateInput{
						WorkflowID: wid,
						EventType:  activities.StreamEventAgentStarted,
						AgentID:    agentName,
						Timestamp:  workflow.Now(ctx),
					}).Get(ctx, nil)
			}

			// Execute agent
			// 执行 agent
			var future workflow.Future

			if budgetPerAgent > 0 {
				// Execute with budget
				// 带预算执行
				// Prefer parent workflow ID for budget tracking and persistence
				// 预算记账与持久化优先使用父 workflow ID
				parentWid := ""
				if config.Context != nil {
					if p, ok := config.Context["parent_workflow_id"].(string); ok && p != "" {
						parentWid = p
					}
				}
				// Use parent workflow ID when available, otherwise fallback to child ID (trim suffix if present)
				// 有父 workflow ID 时使用之，否则回退到子 ID（存在后缀则裁掉）
				taskID := wid
				if parentWid != "" {
					taskID = parentWid
				} else if idx := strings.LastIndex(wid, "_"); idx > 0 {
					taskID = wid[:idx]
				}
				future = workflow.ExecuteActivity(ctx,
					constants.ExecuteAgentWithBudgetActivity,
					activities.BudgetedAgentInput{
						AgentInput: activities.AgentExecutionInput{
							Query:            task.Description,
							AgentID:          agentName,
							Context:          taskContext,
							Mode:             "standard",
							SessionID:        sessionID,
							UserID:           userID,
							History:          history,
							SuggestedTools:   task.SuggestedTools,
							ToolParameters:   task.ToolParameters,
							PersonaID:        task.PersonaID,
							ParentWorkflowID: parentWid,
						},
						MaxTokens: budgetPerAgent,
						UserID:    userID,
						TaskID:    taskID,
						ModelTier: modelTier,
					})
			} else {
				// Execute without budget
				// 不带预算执行
				// Inject model_tier to taskContext to ensure consistent tier selection
				// 向 taskContext 注入 model_tier，保证 tier 选择一致
				// (budget path injects via BudgetedAgentInput.ModelTier -> budget.go:298)
				// （budget 路径通过 BudgetedAgentInput.ModelTier 注入 -> budget.go:298）
				if modelTier != "" {
					taskContext["model_tier"] = modelTier
				}

				// Determine parent workflow if available for streaming correlation
				// 若存在父 workflow 则取出，用于流式事件关联
				parentWid := ""
				if config.Context != nil {
					if p, ok := config.Context["parent_workflow_id"].(string); ok && p != "" {
						parentWid = p
					}
				}
				future = workflow.ExecuteActivity(ctx,
					activities.ExecuteAgent,
					activities.AgentExecutionInput{
						Query:            task.Description,
						AgentID:          agentName,
						Context:          taskContext,
						Mode:             "standard",
						SessionID:        sessionID,
						UserID:           userID,
						History:          history,
						SuggestedTools:   task.SuggestedTools,
						ToolParameters:   task.ToolParameters,
						PersonaID:        task.PersonaID,
						ParentWorkflowID: parentWid,
					})
			}

			futuresChan.Send(ctx, futureWithIndex{Index: i, Future: future, Release: rel})

			// Hold the permit until the collector signals that it has finished processing the result
			// 在收集器确认处理完结果之前一直持有许可
			var _sig struct{}
			/*
				[CH10][★核心] 许可不是在任务结束时释放的，而是在结果被收集器收走之后才释放——中间隔着一个 rel 通道。
				 1. 机制：每个协程发完 future 后阻塞在 rel.Receive 上，收集器处理完该结果（记账、落库、发事件）才 rel.Send 回一个信号，协程收到后才 Semaphore.Release。
				 2. 后果：并发上限约束的是「已收口的结果数」而不是「在跑的协程数」，所以慢收集器会反过来压制吞吐，但也保证了不会有一批已完成的 future 堆积在通道里。
				 3. 排空条件依赖它：循环数的是「已处理」而不是「已收到」，只有握手完成 processed 才加一，所以计数与信号量许可天然同步。
				 4. 代价：多一个通道往返，且释放顺序与完成顺序不一致；好处是内存里同时存活的 future 数量被硬性限制在并发上限之内。
			*/
			rel.Receive(ctx, &_sig)
			// Now safe to release the semaphore
			// 在收集器确认已处理完结果之前一直持有许可，之后才可安全释放信号量。
			config.Semaphore.Release(1)
		})
	}

	// Collect results
	// 收集结果
	/*
		[CH14][!防学歪] 并行执行器按任务数预分配结果数组、失败位留空；串行执行器只追加成功项、切片会变短；混合执行器失败项干脆没有键。三种形状交给同一套按下标取结果的上层，只有「并行且全部成功」才对得上。
		 1. 怎么妥协的：三个执行器各自实现、交回的东西形态不同，装配层只做摊平与追加，没有把任务标识和结果显式绑在一起。
		 2. 照抄会出什么问题：任何按下标取结果的下游（合成、逐 agent 记账、前端按序展示）在串行或混合路径上会取到另一个任务的输出，而且全程不报错。
		 3. 标准做法：执行器统一返回「任务标识到结果与状态」的映射，失败也保留一条带错误状态的记录；上层只按标识取，不按位置猜。
	*/
	results := make([]activities.AgentExecutionResult, len(tasks))
	totalTokens := 0
	successCount := 0
	errorCount := 0

	// Use a selector to receive futures and process completions in completion order
	// 用 selector 接收 future，按完成顺序处理
	/*
		[CH14][★核心] 结果收集用的是动态登记的选择器：每收到一条「已提交」消息，才把它的结果句柄注册进去，而不是一开始就把所有句柄都挂上。
		 1. 机制：生产者把句柄连同自己的位置和一条释放通道发进队列；消费者收到后再注册，回调里取结果、记账、回填数组。
		 2. 为什么不能预注册：协程是异步起来的，收集开始时句柄还不存在；先收消息再登记，是唯一不依赖调度顺序的写法。
		 3. 收益：完成顺序与提交顺序解耦，谁先跑完谁先被处理，慢任务不会挡住快任务的结果落库与事件推送。
		 4. 状态：选择器与队列都是工作流内存状态，重放时按事件历史重建，登记顺序也随历史确定，不会漂。
	*/
	sel := workflow.NewSelector(ctx)
	received := 0
	skippedNil := 0
	processed := 0

	var registerReceive func()
	registerReceive = func() {
		sel.AddReceive(futuresChan, func(c workflow.ReceiveChannel, more bool) {
			var fwi futureWithIndex
			c.Receive(ctx, &fwi)
			received++
			if fwi.Future == nil {
				// Failed to acquire or schedule; count as error and skip
				// 获取信号量或调度失败；按错误计数并跳过
				errorCount++
				skippedNil++
			} else {
				fwi := fwi // capture for closure 注：为闭包捕获变量
				sel.AddFuture(fwi.Future, func(f workflow.Future) {
					var result activities.AgentExecutionResult
					/*
						[CH14][★核心] 单个 agent 失败在这里被就地消化：只把错误数加一、发一条错误事件，不向上返回错误，结果数组里那个位置留成零值。
						 1. 机制：取结果失败走错误分支，成功才把结果写回原位置；整个过程没有任何一处返回错误，执行器最后总是返回成功。
						 2. 后果一：一份计划里有节点失败，上层仍会进入合成，合成看到的是一份带空回答的结果列表，最终答案里那一块就是缺的。
						 3. 后果二：错误只以计数与事件的形式存在，任务状态仍是成功；想知道哪个节点失败，得翻流式事件或执行记录。
						 4. 这是有意的取舍：多 agent 任务里一个分支失败不该让整份报告作废，但代价是「部分成功」在接口层不可见；失败不落任何状态，重放时按同一份活动历史重新判定。
					*/
					err := f.Get(ctx, &result)
					if err != nil {
						logger.Error("Agent execution failed",
							"task_id", tasks[fwi.Index].ID,
							"error", err,
						)
						errorCount++
						// Emit error event (parent workflow when available)
						// 发送错误事件（有父 workflow 时挂父 workflow）
						if config.EmitEvents {
							wid := workflow.GetInfo(ctx).WorkflowExecution.ID
							if config.Context != nil {
								if p, ok := config.Context["parent_workflow_id"].(string); ok && p != "" {
									wid = p
								}
							}
							agentName := agents.GetAgentName(wid, fwi.Index+config.AgentIndexOffset)
							_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate",
								activities.EmitTaskUpdateInput{
									WorkflowID: wid,
									EventType:  activities.StreamEventErrorOccurred,
									AgentID:    agentName,
									Message:    err.Error(),
									Timestamp:  workflow.Now(ctx),
								}).Get(ctx, nil)
						}
					} else {
						results[fwi.Index] = result
						totalTokens += result.TokensUsed
						successCount++

						// Record token usage for this parallel task
						// 为该并行任务记录 token 用量
						// Important: Avoid double-recording when running budgeted agents.
						// 注意：budget agent 运行时避免重复记录。
						// ExecuteAgentWithBudget already records usage inside the activity.
						// 注意：budget 路径已在 activity 内部记录用量，此处勿重复记录。
						/*
							[CH14][跳过] 此处到结果回填之后为 token 记账与成本归集，阅读时直接跳过——它只为账单服务，不影响调度。
							 1. 值得记的只有一条：带预算的路径已经在活动内部记过账，这里用预算是否大于零来区分，避免重复计费。
							 2. 其余是输入输出 token 的六四拆分、模型与供应商兜底，都是观测细节。
						*/
						if budgetPerAgent <= 0 {
							wid := workflow.GetInfo(ctx).WorkflowExecution.ID
							if config.Context != nil {
								if p, ok := config.Context["parent_workflow_id"].(string); ok && p != "" {
									wid = p
								}
							}
							inTok := result.InputTokens
							outTok := result.OutputTokens
							if inTok == 0 && outTok == 0 && result.TokensUsed > 0 {
								inTok = result.TokensUsed * 6 / 10
								outTok = result.TokensUsed - inTok
							}
							// Fallbacks for missing model/provider
							// model/provider 缺失时的兜底
							model := result.ModelUsed
							if strings.TrimSpace(model) == "" {
								if m := pricing.GetPriorityOneModel(modelTier); m != "" {
									model = m
								}
							}
							provider := result.Provider
							if strings.TrimSpace(provider) == "" {
								provider = imodels.DetectProvider(model)
							}
							// Standardized activity options
							// 统一化的 activity 选项
							recCtx := opts.WithTokenRecordOptions(ctx)

							// Zero-token observability flag via workflow context: record_zero_token=true
							// 通过 workflow context 传递零 token 可观测开关：record_zero_token=true
							recordZero := false
							if config.Context != nil {
								if v, ok := config.Context["record_zero_token"]; ok {
									switch t := v.(type) {
									case bool:
										recordZero = t
									case string:
										if strings.EqualFold(t, "true") {
											recordZero = true
										}
									}
								}
							}

							meta := map[string]any{"phase": "parallel"}

							if (inTok + outTok) == 0 {
								if recordZero {
									meta["zero_tokens"] = true
									_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
										UserID:       userID,
										SessionID:    sessionID,
										TaskID:       wid,
										AgentID:      result.AgentID,
										Model:        model,
										Provider:     provider,
										InputTokens:  inTok,
										OutputTokens: outTok,
										Metadata:     meta,
									}).Get(recCtx, nil)
								} else {
									logger.Warn("Skipping token usage record: zero tokens",
										"agent_id", result.AgentID,
										"task_id", tasks[fwi.Index].ID,
									)
								}
							} else {
								_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
									UserID:       userID,
									SessionID:    sessionID,
									TaskID:       wid,
									AgentID:      result.AgentID,
									Model:        model,
									Provider:     provider,
									InputTokens:  inTok,
									OutputTokens: outTok,
									Metadata:     meta,
								}).Get(recCtx, nil)
							}
							opts.RecordToolCostEntries(ctx, result, userID, sessionID, wid)
						}

						// Persist agent execution (fire-and-forget). Use parent workflow ID when available.
						// 持久化 agent 执行记录（fire-and-forget）。有父 workflow ID 时使用之。
						workflowID := workflow.GetInfo(ctx).WorkflowExecution.ID
						if config.Context != nil {
							if p, ok := config.Context["parent_workflow_id"].(string); ok && p != "" {
								workflowID = p
							}
						}
						agentName := agents.GetAgentName(workflowID, fwi.Index+config.AgentIndexOffset)
						persistAgentExecutionLocal(ctx, workflowID, agentName, tasks[fwi.Index].Description, result)

						// Emit completion event (parent workflow when available)
						// 发送完成事件（有父 workflow 时挂父 workflow）
						if config.EmitEvents {
							_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate",
								activities.EmitTaskUpdateInput{
									WorkflowID: workflowID,
									EventType:  activities.StreamEventAgentCompleted,
									AgentID:    agentName,
									Timestamp:  workflow.Now(ctx),
								}).Get(ctx, nil)
						}

						// Record agent memory if session exists
						// 存在 session 时记录 agent 记忆
						if sessionID != "" {
							detachedCtx, _ := workflow.NewDisconnectedContext(ctx)
							workflow.ExecuteActivity(detachedCtx,
								activities.RecordAgentMemory,
								activities.RecordAgentMemoryInput{
									SessionID: sessionID,
									UserID:    userID,
									AgentID:   result.AgentID,
									Role:      tasks[fwi.Index].Role,
									Query:     tasks[fwi.Index].Description,
									Answer:    result.Response,
									Model:     result.ModelUsed,
									RedactPII: true,
									Extra: map[string]any{
										"task_id": tasks[fwi.Index].ID,
									},
								})
						}
					}

					// Signal producer that we're done with this future (release semaphore)
					// 通知生产者该 future 已处理完（释放信号量）
					if fwi.Release != nil {
						var sig struct{}
						fwi.Release.Send(ctx, sig)
					}
					processed++
				})
			}

			// Continue receiving until we've seen all producer messages
			// 持续接收，直到收齐全部生产者消息
			if received < len(tasks) {
				registerReceive()
			}
		})
	}

	// Prime the selector to start receiving
	// 预热 selector 以开始接收
	if len(tasks) > 0 {
		registerReceive()
	}

	// Event loop: select until all non-nil futures are processed
	// 事件循环：select 直到所有非 nil future 处理完毕
	/*
		[CH14][!避坑] 排空要数「结果已处理完的条数」，别数「消息已收到的条数」——这两个数在并发下并不相等。
		 1. 平时容易踩的雷：用收到数当循环条件，最后一个句柄刚收到就退出循环，它的结果还没落库、许可还没释放，工作流就往下走了。
		 2. 这段怎么做：收到消息只增收到数；句柄的回调全部干完才增已处理数，循环等到已处理数等于任务数减去申请许可失败的条数。
		 3. 避开的后果：合成开始时所有结果都已经在数组里，记账与事件也不会因为工作流提前返回而被截断；代价是多一层计数，读代码时要分清两个变量。
	*/
	for processed < (len(tasks) - skippedNil) {
		sel.Select(ctx)
	}

	logger.Info("Parallel execution completed",
		"total_tasks", len(tasks),
		"successful", successCount,
		"failed", errorCount,
		"total_tokens", totalTokens,
	)

	// Build metadata summary
	// 构建 metadata 摘要
	md := map[string]any{
		"total_tasks": len(tasks),
		"successful":  successCount,
		"failed":      errorCount,
	}

	/*
		[CH14][→下一站] 执行器交出的是一份与任务等长的结果数组、总 token 数和成功失败计数；失败节点的空位留在这里，由上层决定怎么处理。
		 1. 下一站：go/orchestrator/internal/workflows/strategies/dag.go :: executeParallelPattern | 跨边界字段变化：结果数组与总量原样返回，成功失败计数在这一跳被丢掉。
	*/
	return &ParallelResult{
		Results:     results,
		TotalTokens: totalTokens,
		Metadata:    md,
	}, nil
}

// persistAgentExecutionLocal is a local helper to avoid circular imports
// persistAgentExecutionLocal 是本地辅助函数，用于规避包循环导入
// It mirrors the logic from supervisor_workflow.go and sequential.go
// 本地副本，用于规避包循环导入；逻辑与 supervisor_workflow.go、sequential.go 保持一致。
/*
[CH10][跳过] 此处到该函数结束为持久化辅助函数的本地副本，非主线逻辑，不影响理解主链，阅读时直接跳过。
 1. 它做的事：把一次 agent 执行写进 Postgres 的 agent_executions，错误被吞掉；与 sequential.go、supervisor 里的同名函数逐字重复，注释说是为了绕开包循环导入。
 2. 结论：只需知道「执行记录是 fire-and-forget 写库的」，具体 SQL 与失败处理不影响调度理解。
*/
func persistAgentExecutionLocal(ctx workflow.Context, workflowID, agentID, input string, result activities.AgentExecutionResult) {
	logger := workflow.GetLogger(ctx)

	// Use detached context for fire-and-forget persistence
	// 使用 detached context 做 fire-and-forget 持久化
	detachedCtx, _ := workflow.NewDisconnectedContext(ctx)
	activityOpts := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	}
	detachedCtx = workflow.WithActivityOptions(detachedCtx, activityOpts)

	// Pre-generate agent execution ID using SideEffect for replay safety
	// 用 SideEffect 预生成执行 ID，保证重放时 ID 一致。
	var agentExecutionID string
	workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		return uuid.New().String()
	}).Get(&agentExecutionID)

	// Persist agent execution asynchronously
	// 异步持久化 agent 执行记录
	workflow.ExecuteActivity(detachedCtx,
		activities.PersistAgentExecutionStandalone,
		activities.PersistAgentExecutionInput{
			ID:         agentExecutionID,
			WorkflowID: workflowID,
			AgentID:    agentID,
			Input:      input,
			Output:     result.Response,
			State:      "COMPLETED",
			TokensUsed: result.TokensUsed,
			ModelUsed:  result.ModelUsed,
			DurationMs: result.DurationMs,
			Error:      result.Error,
			Metadata: map[string]any{
				"workflow": "parallel",
				"strategy": "parallel",
			},
		})

	// Persist tool executions if any
	// 若有工具执行则持久化
	for _, tool := range result.ToolExecutions {
		outputStr := ""
		if tool.Output != nil {
			switch v := tool.Output.(type) {
			case string:
				outputStr = v
			default:
				// Properly serialize complex outputs to JSON
				// 将复杂输出正确序列化为 JSON
				if jsonBytes, err := json.Marshal(v); err == nil {
					outputStr = string(jsonBytes)
				} else {
					outputStr = "complex output"
				}
			}
		}

		// Extract input params from tool execution
		// 从工具执行记录中提取输入参数
		inputParamsMap, _ := tool.InputParams.(map[string]any)

		workflow.ExecuteActivity(detachedCtx,
			activities.PersistToolExecutionStandalone,
			activities.PersistToolExecutionInput{
				WorkflowID:       workflowID,
				AgentID:          agentID,
				AgentExecutionID: agentExecutionID,
				ToolName:         tool.Tool,
				InputParams:      inputParamsMap,
				Output:           outputStr,
				Success:          tool.Success,
				DurationMs:       tool.DurationMs,
				Error:            tool.Error,
			})
	}

	logger.Debug("Scheduled persistence for agent execution",
		"workflow_id", workflowID,
		"agent_id", agentID,
	)
}
