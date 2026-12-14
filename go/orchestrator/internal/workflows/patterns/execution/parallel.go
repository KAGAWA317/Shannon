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
		// [SG2:go6.exec.parallel-semaphore-capacity] 并发上限落成 Temporal 信号量的容量，不是进程内 mutex 或 worker 池；把它当进程内限流会误判重启后的许可状态。
		// 许可数是工作流状态、写进事件历史，worker 崩溃重放后不会漂移；容量为 0 或负数时 Acquire 的条件 size-cur>=n 永远不成立，所有任务卡到工作流被取消。
		// 上游只在 concurrency_limit 大于 0 时整体覆盖，配置默认值是 5，模型写 50 就是 50，这一层没有任何钳制。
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
	// [SG2:go6.exec.parallel-ignores-deps] ParallelTask 上有 Dependencies 字段，但这个执行器从头到尾不读它：带依赖的计划送进来，依赖被静默忽略，消费者和生产者同时开跑。
	// 上游判据只看 Dependencies（dag.go 的 hasDependencies 逐个子任务看该数组），计划若只用 produces/consumes 表达先后、依赖数组为空，就会被判成无依赖直接走并行。
	// 后果是消费者拿不到 dependency_results，输出里出现缺少输入的空洞，而每个 agent 活动本身都是成功；两套表达依赖的字段必须有同一套判定。
	for i, task := range tasks {

		workflow.Go(ctx, func(ctx workflow.Context) {
			// Acquire semaphore
			// 获取信号量
			if err := config.Semaphore.Acquire(ctx, 1); err != nil {
				logger.Error("Failed to acquire semaphore",
					"task_id", task.ID,
					"error", err,
				)
				// [SG2:go6.exec.parallel-one-goroutine-per-task] 协程一次性全开：有几个子任务就起几个，限制同时干活的是许可而不是协程数——按协程数估并发会高估实际在跑的 agent。
				// 每个协程第一件事是 Acquire，拿不到就停在那里，拿到才发活动、发事件、登记结果；任务数远大于并发上限时，排队发生在工作流内部。
				// 代价是这些协程一启动就都进了事件历史，任务特别多时历史体积与重放成本随任务数线性涨，与并发上限无关。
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
			// [SG2:go6.exec.parallel-release-handshake] 许可不在任务结束时释放，而在结果被收集器处理完之后才释放——中间隔着一个 rel 通道，协程发完 future 就阻塞在接收上。
			// 收集器把结果记账、落库、发完事件后回一个信号，协程收到才 Release；于是并发上限约束的是已收口的结果数，慢收集器会反过来压制吞吐。
			// 好处是内存里同时存活的 future 被限制在并发上限内，排空计数也因此和许可天然同步。
			rel.Receive(ctx, &_sig)
			// Now safe to release the semaphore
			// 在收集器确认已处理完结果之前一直持有许可，之后才可安全释放信号量。
			config.Semaphore.Release(1)
		})
	}

	// Collect results
	// 收集结果
	// [SG2:go6.exec.result-shapes] 三种执行器交回的结果形状不同：并行按任务数预分配、失败位留零值；串行只追加成功项、切片会变短；混合以任务标识为键、失败项没有键。
	// 上层若按下标取第几个任务的结果，只有并行且全部成功时才对得上；串行里中间失败一次，后面每个位置都会挪位，混合则可能直接取不到键。
	// 全程不报错，错位只能从结果内容看出来；按任务标识对齐、失败也保留一条带状态的记录，三种形状才能对上层一致。
	results := make([]activities.AgentExecutionResult, len(tasks))
	totalTokens := 0
	successCount := 0
	errorCount := 0

	// Use a selector to receive futures and process completions in completion order
	// 用 selector 接收 future，按完成顺序处理
	// [SG2:go6.exec.parallel-dynamic-selector] 结果收集用动态登记的选择器：每收到一条已提交消息，才把它的结果句柄注册进去，而不是一开始就把所有句柄挂上。
	// 协程是异步起来的，收集开始时句柄还不存在；先收消息再 AddFuture，是唯一不依赖调度顺序的写法。
	// 所以完成顺序不必跟提交顺序一致，谁先跑完谁先被处理；选择器与队列都是工作流内存状态，重放时按事件历史重建，登记顺序不会漂。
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
					// [SG2:go6.exec.parallel-swallow-failure] 单个 agent 失败在这里被就地消化：错误数加一、发一条错误事件，结果数组对应位置留零值，函数最后仍返回 nil 错误。
					// 所以一份计划里有节点失败，上层照样进入合成，合成看到的是一份带空回答的结果列表，最终答案里那一块就是缺的。
					// 成败只以计数和流式事件存在，任务状态仍是成功；要知道哪个节点失败得翻事件或执行记录——这是有意的取舍：一个分支失败不该让整份报告作废。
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
						if budgetPerAgent <= 0 {
							wid := workflow.GetInfo(ctx).WorkflowExecution.ID
							if config.Context != nil {
								if p, ok := config.Context["parent_workflow_id"].(string); ok && p != "" {
									wid = p
								}
							}
							// [SG2:go6.exec.parallel-token-booking] 这段只服务账单、不影响调度：带预算的路径已在活动内部记过账，这里用 budgetPerAgent 大于 0 跳过，避免同一份用量记两次。
							// 非预算路径在输入输出 token 都缺时按 6:4 拆分总 token；模型或供应商为空时，分别用档位首选模型和按模型名推断补上。
							// 两者都为 0 时默认不写记录，只有 context 里 record_zero_token 为真才补一条零用量，用来核对调用发生了但没算 token 的情况。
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
	for processed < (len(tasks) - skippedNil) {
		// [SG2:go6.exec.parallel-drain-condition] 排空数的是结果已处理完的条数，不是消息已收到的条数：收到只增 received，句柄回调全部干完才增 processed。
		// 用收到数当循环条件，最后一个句柄刚收到就退出，它的结果还没回填、许可还没释放，工作流就往下走了。
		// 循环条件是 processed 等于任务数减去抢许可失败的条数——失败那条只发了个空句柄，永远不会有回调，不减掉就会死等。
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
	// [SG2:go6.exec.parallel-return-shape] 交出的是与任务等长的结果数组、总 token 数和成功失败计数；失败节点的空位留在这里，由上层决定怎么处理。
	// 计数只放在 Metadata 里，上游包装层只取 Results 和 TotalTokens，两个计数在这一跳被丢掉——想知道失败几个，得自己数结果里的 Success。
	// 零值结果和真的返回空回答在数组里长得一样，只有 Success 字段能区分。
	// [SG2:go6.exec.persist-local-copy] 这是执行记录落库的本地副本，与 sequential.go、supervisor 里的同名函数逐字重复，只为绕开包循环导入；只读主链可以跳过。
	// 写库是 fire-and-forget：断开上下文、30 秒活动、重试 3 次，不取结果，活动失败也不会让工作流失败；执行 ID 用 SideEffect 预生成，重放时不会换号。
	// 它只在成功分支被调用，State 恒写 COMPLETED；失败节点根本没有执行记录落库。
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
