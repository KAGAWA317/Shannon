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
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/util"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
)

// SequentialConfig controls sequential execution behavior
// SequentialConfig 控制顺序执行的行为
type SequentialConfig struct {
	EmitEvents               bool           // Whether to emit streaming events 注：是否发出流式事件
	Context                  map[string]any // Base context for all agents 注：所有 agent 的基础 context
	PassPreviousResults      bool           // Whether to pass previous results to next agent 注：是否把前序结果传给下一个 agent
	ExtractNumericValues     bool           // Whether to extract numeric values from responses 注：是否从响应中提取数值
	ClearDependentToolParams bool           // Clear tool params for dependent tasks 注：为依赖任务清空 tool 参数
}

// SequentialTask represents a task to execute sequentially
// SequentialTask 表示一个按顺序执行的任务
type SequentialTask struct {
	ID             string
	Description    string
	SuggestedTools []string
	ToolParameters map[string]any
	PersonaID      string
	Role           string
	Dependencies   []string // Tasks this depends on 注：本任务依赖的任务
}

// SequentialResult contains results from sequential execution
// SequentialResult 包含顺序执行的结果
type SequentialResult struct {
	Results     []activities.AgentExecutionResult
	TotalTokens int
	Metadata    map[string]any
}

// ExecuteSequential runs tasks one after another, optionally passing results between them.
// ExecuteSequential 依次运行各任务，可选地在任务之间传递结果。
// Each task can access results from all previous tasks in the sequence.
// 每个任务都可以访问序列中所有前序任务的结果。
/*
[CH14][导读] 串行执行器最简单：一个普通循环，前一个 agent 返回了才发下一个，失败就跳过继续。
 1. 角色：无依赖但计划要求按顺序做时的执行路径；它不做并发控制，顺序由循环本身保证。
 2. 必看：循环体里的上下文装配（前序结果怎么注入）、失败分支的继续、以及结果切片的追加方式。
 3. 可跳过：每个任务前的记忆拉取与每步之后的记账、落库、发事件。
 4. 上下游：上游是计划层的串行装配，下游是带预算与不带预算两种 agent 活动。
*/
func ExecuteSequential(
	ctx workflow.Context,
	tasks []SequentialTask,
	sessionID string,
	history []string,
	config SequentialConfig,
	budgetPerAgent int,
	userID string,
	modelTier string,
) (*SequentialResult, error) {

	logger := workflow.GetLogger(ctx)
	logger.Info("Starting sequential execution",
		"task_count", len(tasks),
		"pass_results", config.PassPreviousResults,
	)

	// Activity options
	// Activity 选项
	activityOpts := workflow.ActivityOptions{
		StartToCloseTimeout: agentStartToCloseTimeout(config.Context, 10*time.Minute),
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOpts)

	// Execute tasks sequentially
	// 依次执行任务
	var results []activities.AgentExecutionResult
	totalTokens := 0
	successCount := 0
	errorCount := 0

	/*
		[CH14][★核心] 串行没有调度器，顺序就是代码顺序：一个活动同步等结果，返回后才进入下一次循环。
		 1. 机制：每次循环装配一份任务上下文、发一次 agent 活动并阻塞取结果，成功才追加结果、累加 token。
		 2. 收益：依赖关系不需要表达——前一步的产物已经在结果切片里，后一步天然看得到；计划里写不写依赖都不影响执行顺序。
		 3. 代价：整条链的耗时是各步之和，且没有链路级的超时保护；单步超时由活动选项管，整条链能否收尾只能靠调用方的超时。
		 4. 状态：结果切片是唯一的执行状态，存在工作流内存里；重放时按事件历史里已完成的活动结果逐条重建。
	*/
	for i, task := range tasks {
		// Prepare task context
		// 准备任务 context
		taskContext := make(map[string]any)
		maps.Copy(taskContext, config.Context)
		taskContext["role"] = task.Role
		taskContext["task_id"] = task.ID

		// Compute agent name using station names for deterministic, human-readable IDs
		// 使用站点名计算 agent 名称，以获得确定且可读的 ID
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if config.Context != nil {
			if p, ok := config.Context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		agentName := agents.GetAgentName(wid, i)

		// Fetch agent-specific memory if session exists
		// 若 session 存在，则拉取该 agent 专属的 memory
		if sessionID != "" {
			var am activities.FetchAgentMemoryResult
			_ = workflow.ExecuteActivity(ctx,
				activities.FetchAgentMemory,
				activities.FetchAgentMemoryInput{
					SessionID: sessionID,
					AgentID:   agentName,
					TopK:      5,
				}).Get(ctx, &am)
			if len(am.Items) > 0 {
				taskContext["agent_memory"] = am.Items
			}
		}

		// Add previous results to context if configured
		// 若已配置，则把前序结果加入 context
		/*
			[CH14][★核心] 前序结果的传递不靠依赖标识，而是把「到目前为止所有成功的结果」整包塞进上下文，键是任务标识。
			 1. 机制：每次循环遍历已成功的结果，为每个任务拼一个含回答、token、成功标志的小映射；开了数值提取就再附一个解析出的数字。
			 2. 为什么全量传：串行路径没有依赖声明可用，只能假定后面的任务可能需要前面任何一步的产物；全量传最省判断。
			 3. 代价：上下文随步数线性膨胀，第十步会带上前九步的完整回答，token 成本与提示词长度都跟着涨。
			 4. 注意对齐：这里用的是结果切片的位置，而不是任务列表的位置，中间有任务失败时键会贴到另一个任务标识上；这份上下文不落库，重放时随循环重新拼一遍。
		*/
		if config.PassPreviousResults && len(results) > 0 {
			previousResults := make(map[string]any)
			for j, prevResult := range results {
				if j < i && j < len(tasks) {
					resultMap := map[string]any{
						"response": prevResult.Response,
						"tokens":   prevResult.TokensUsed,
						"success":  prevResult.Success,
					}

					// Extract numeric value if configured
					// 若已配置，则提取数值
					if config.ExtractNumericValues {
						if numVal, ok := util.ParseNumericValue(prevResult.Response); ok {
							resultMap["numeric_value"] = numVal
						}
					}

					// Extract tool results if available
					// 若可用，则提取 tool 结果
					if len(prevResult.ToolExecutions) > 0 {
						for _, te := range prevResult.ToolExecutions {
							switch te.Tool {
							case "calculator":
								if te.Output != nil {
									if calcResult, ok := te.Output.(map[string]any); ok {
										if res, ok := calcResult["result"]; ok {
											resultMap["calculator"] = map[string]any{"result": res}
										}
									}
								}
							case "code_executor":
								if te.Output != nil {
									resultMap["code_executor"] = map[string]any{"output": te.Output}
								}
							default:
								if te.Output != nil {
									resultMap[te.Tool] = te.Output
								}
							}
						}
					}

					previousResults[tasks[j].ID] = resultMap
				}
			}
			taskContext["previous_results"] = previousResults
		}

		// Clear tool parameters for dependent tasks if configured
		// 若已配置，则为依赖任务清空 tool 参数
		/*
			[CH14][!避坑] 带依赖的任务在发出前会把工具参数清空——上游那套搜索词、文件路径不该被下游原样复用。
			 1. 平时容易踩的雷：模型给每个子任务都填了工具参数，下游任务带着上游的关键词去搜，看起来执行成功，其实查的是别人的问题。
			 2. 这段怎么做：只要任务声明了依赖且参数非空，就整体置空，让下游 agent 自己按描述重新决定参数。
			 3. 避开的后果：参数不会被跨步骤污染；代价是模型没写清楚描述时，下游可能选不到合适参数，这一点只能靠提示词约束。
		*/
		if config.ClearDependentToolParams && len(task.Dependencies) > 0 && task.ToolParameters != nil {
			task.ToolParameters = nil
		}

		// Emit agent started event
		// 发出 agent 已启动事件
		if config.EmitEvents {
			_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate",
				activities.EmitTaskUpdateInput{
					WorkflowID: wid,
					EventType:  activities.StreamEventAgentStarted,
					AgentID:    agentName,
					Timestamp:  workflow.Now(ctx),
				}).Get(ctx, nil)
		}

		logger.Debug("Executing agent for sequential task",
			"task_index", i,
			"task_id", task.ID,
			"suggested_tools", task.SuggestedTools,
		)

		// Execute agent
		// 执行 agent
		var result activities.AgentExecutionResult
		var err error

		if budgetPerAgent > 0 {
			// Execute with budget
			// 带 budget 执行
			// Use parent workflow ID when available, otherwise fallback to child ID (trim suffix if present)
			// 有父 workflow ID 时优先使用，否则回退到子 ID（若存在后缀则去掉）
			taskID := wid
			if idx := strings.LastIndex(wid, "_"); idx > 0 {
				taskID = wid[:idx]
			}
			err = workflow.ExecuteActivity(ctx,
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
						ParentWorkflowID: wid,
					},
					MaxTokens: budgetPerAgent,
					UserID:    userID,
					TaskID:    taskID,
					ModelTier: modelTier,
				}).Get(ctx, &result)
		} else {
			/*
				[CH31][!避坑] 这条站在非预算分支里：预算分支把档位放进了有名字段，轮到这边只剩上下文键可用。
				 1. 上面那条走预算的分支把档位写进 BudgetedAgentInput 的 ModelTier 字段；这里没有那个字段，只能写 taskContext 里的同名键。
				 2. 图省事把参数全塞进映射的代价是：序列化之后类型全丢，数字变字符串、枚举变任意串；键拼错也不报错，下游永远拿默认值。
				 3. 所以两条分支里结构化字段那份更稳；这里继续用映射，是因为普通执行活动的入参签名已经定了，改不动。
				 4. 读的时候把上面那个带预算的调用和下面这段赋值对起来看，就明白同一个档位为什么要两种携带方式。
			*/
			// Execute without budget
			// 不带 budget 执行
			// Inject model_tier to taskContext to ensure consistent tier selection
			/*
				[CH31][导读] 串行执行器里与本章相关的一共四行：档位怎么被塞进活动入参。
				 1. 必看主干：两条执行分支各自怎么携带档位，以及预算分支为什么不用上下文。
				 2. 可直接跳过：前序结果传递、工具参数清理与 token 记账，那些在别的章节已讲。
				 3. 上游是工作流算出来的档位字符串，下游是普通执行活动与带预算的执行活动。
				 4. 这一层只搬运，不改写也不校验。
			*/
			// 向 taskContext 注入 model_tier，以保证 tier 选择一致
			// (budget path injects via BudgetedAgentInput.ModelTier -> budget.go:298)
			// （budget 路径通过 BudgetedAgentInput.ModelTier 注入 -> budget.go:298）
			/*
				[CH31][★核心] 同一个档位在两条分支上用了两种载体：一条塞进上下文映射，一条走结构化字段。
				 1. 非预算分支把它写成上下文里的一个键，预算分支把它放进活动的顶层字段，再由活动自己写回上下文。
				 2. 两种写法的差别在于可校验性：结构化字段有类型，映射里的值要等到 Python 侧才被当成字符串读。
				 3. 状态最终汇合到同一个地方，于是下游只需要认识一个键，不必知道它从哪条分支来。
				 4. 代价是两条分支的注入条件不一样：非预算分支先判空，预算分支无条件写，空值也会被带下去。
			*/
			if modelTier != "" {
				/*
					[CH31][→下一站] 档位在这里进入活动的上下文，下一步是跨进程的 JSON 序列化。
					 下一站：go/orchestrator/internal/activities/budget.go :: ExecuteAgentWithBudget | 跨边界字段变化：结构化档位字段在活动内部被写回上下文的同名键，与另一条分支殊途同归。
				*/
				taskContext["model_tier"] = modelTier
			}

			err = workflow.ExecuteActivity(ctx,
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
					ParentWorkflowID: wid,
				}).Get(ctx, &result)
		}

		if err != nil {
			logger.Error("Agent execution failed",
				"task_id", task.ID,
				"error", err,
			)
			errorCount++

			// Emit error event (parent workflow when available)
			// 发出错误事件（有父 workflow 时使用父 workflow）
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

			// Continue to next task even on failure
			// 即使失败也继续下一个任务
			continue
		}

		// Persist agent execution (fire-and-forget). Use parent workflow ID when available.
		// 持久化 agent 执行记录（fire-and-forget）。有父 workflow ID 时优先使用。
		persistAgentExecution(ctx, wid, agentName, task.Description, result)

		// Success
		// 成功
		results = append(results, result)
		totalTokens += result.TokensUsed
		successCount++

		// Record token usage for this sequential task when not budgeted
		// 非 budget 路径时，记录该顺序任务的 token 用量
		// Avoid double-recording: budgeted path already records inside the activity
		// 避免重复记录：budget 路径已在 activity 内部记录用量。
		/*
			[CH14][跳过] 此处到循环结束为 token 记账与成本归集，阅读时直接跳过——与并行执行器那段逐行同构，只为账单服务。
			 1. 值得记的只有一条：带预算的路径已在活动内部记账，这里用预算是否大于零来区分，避免重复计费。
			 2. 结论：它不影响任何一次调度决策，改它只会改用量表。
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
			recCtx := opts.WithTokenRecordOptions(ctx)
			// Zero-token observability flag via workflow context: record_zero_token=true
			// 通过 workflow context 传入的零 token 可观测性开关：record_zero_token=true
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

			meta := map[string]any{"phase": "sequential"}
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
						"task_id", task.ID,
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

		// Emit completion event (parent workflow when available)
		// 发出完成事件（有父 workflow 时使用父 workflow）
		if config.EmitEvents {
			_ = workflow.ExecuteActivity(ctx, "EmitTaskUpdate",
				activities.EmitTaskUpdateInput{
					WorkflowID: wid,
					EventType:  activities.StreamEventAgentCompleted,
					AgentID:    agentName,
					Timestamp:  workflow.Now(ctx),
				}).Get(ctx, nil)
		}

		// Record agent memory if session exists
		// 若 session 存在，则记录 agent memory
		if sessionID != "" {
			detachedCtx, _ := workflow.NewDisconnectedContext(ctx)
			workflow.ExecuteActivity(detachedCtx,
				activities.RecordAgentMemory,
				activities.RecordAgentMemoryInput{
					SessionID: sessionID,
					UserID:    userID,
					AgentID:   result.AgentID,
					Role:      task.Role,
					Query:     task.Description,
					Answer:    result.Response,
					Model:     result.ModelUsed,
					RedactPII: true,
					Extra: map[string]any{
						"task_id": task.ID,
					},
				})
		}
	}

	logger.Info("Sequential execution completed",
		"total_tasks", len(tasks),
		"successful", successCount,
		"failed", errorCount,
		"total_tokens", totalTokens,
	)

	/*
		[CH14][→下一站] 交出的结果切片只包含成功的任务，失败的直接没有位置——长度可能小于任务数。
		 1. 注意：这与并行执行器相反，那边保留空位、这边压缩数组；上层若按位置去索引某个特定任务，在串行路径上会取错。
		 2. 下一站：go/orchestrator/internal/workflows/strategies/dag.go :: DAGWorkflow 的合成段 | 跨边界字段变化：结果切片（可能变短）进入合成，成功计数与任务数不再一一对应。
	*/
	return &SequentialResult{
		Results:     results,
		TotalTokens: totalTokens,
		Metadata: map[string]any{
			"total_tasks": len(tasks),
			"successful":  successCount,
			"failed":      errorCount,
		},
	}, nil
}

// persistAgentExecution persists agent execution results (fire-and-forget)
// persistAgentExecution 持久化 agent 执行结果（fire-and-forget）
func persistAgentExecution(ctx workflow.Context, workflowID string, agentID string, input string, result activities.AgentExecutionResult) {
	// Create a new context for persistence with no retries
	// 为持久化创建新 context，不重试
	persistCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})

	// Pre-generate agent execution ID using SideEffect for replay safety
	// 使用 SideEffect 预生成 agent 执行 ID，以保证 replay 安全
	var agentExecutionID string
	workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		return uuid.New().String()
	}).Get(&agentExecutionID)

	// Determine state based on success
	// 依据是否成功确定状态
	state := "COMPLETED"
	if !result.Success {
		state = "FAILED"
	}

	// Fire and forget - don't wait for result
	// fire-and-forget：不等待结果
	workflow.ExecuteActivity(
		persistCtx,
		activities.PersistAgentExecutionStandalone,
		activities.PersistAgentExecutionInput{
			ID:         agentExecutionID,
			WorkflowID: workflowID,
			AgentID:    agentID,
			Input:      input,
			Output:     result.Response,
			State:      state,
			TokensUsed: result.TokensUsed,
			ModelUsed:  result.ModelUsed,
			DurationMs: result.DurationMs,
			Error:      result.Error,
			Metadata: map[string]any{
				"workflow": "sequential",
				"strategy": "sequential",
			},
		},
	)

	// Persist tool executions if any
	// 若有 tool 执行记录，则持久化
	if len(result.ToolExecutions) > 0 {
		for _, tool := range result.ToolExecutions {
			// Convert tool output to string
			// 把 tool 输出转为字符串
			outputStr := ""
			if tool.Output != nil {
				switch v := tool.Output.(type) {
				case string:
					outputStr = v
				default:
					// Properly serialize complex outputs to JSON
					// 把复杂输出正确序列化为 JSON
					if jsonBytes, err := json.Marshal(v); err == nil {
						outputStr = string(jsonBytes)
					} else {
						outputStr = "complex output"
					}
				}
			}

			// Extract input params from tool execution (from HTTP path)
			// 从 tool 执行记录中提取输入参数（来自 HTTP 路径）
			inputParamsMap, _ := tool.InputParams.(map[string]any)

			workflow.ExecuteActivity(
				persistCtx,
				activities.PersistToolExecutionStandalone,
				activities.PersistToolExecutionInput{
					WorkflowID:       workflowID,
					AgentID:          agentID,
					AgentExecutionID: agentExecutionID,
					ToolName:         tool.Tool,
					InputParams:      inputParamsMap,
					Output:           outputStr,
					Success:          tool.Success,
					TokensConsumed:   0,
					DurationMs:       tool.DurationMs,
					Error:            tool.Error,
				},
			)
		}
	}
}

// Helper function to parse numeric values from responses
// 辅助函数：从响应中解析数值
// parseNumericValue wrapper removed in favor of util.ParseNumericValue at call sites
// parseNumericValue 包装已移除，调用处改用 util.ParseNumericValue
