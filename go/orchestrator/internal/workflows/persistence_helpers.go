/*
[CH21][导读] 这个文件是每条执行记录的出口：agent 跑完或跑挂，都从这里把结果写进任务库，但它不参与任何结果计算。
 1. 角色：一个函数，被 workflow 在每轮执行之后调用一次，把 agent 记录与它内部的工具记录一起写下去。
 2. 必看：执行 ID 为什么必须先由 SideEffect 生成、落库活动为什么只给一次机会、以及为什么调用后不取结果。
 3. 可跳过：把工具输出转成字符串的那段类型分支与序列化，它只影响字段形态。
 4. 上下游：上游是各策略 workflow 的执行循环；下游是两个落库活动，写 agent_executions 与 tool_executions。
*/
package workflows

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
)

// persistAgentExecution is a helper to persist agent execution results
// This is a fire-and-forget operation that won't fail the workflow
// persistAgentExecution 是持久化 agent 执行结果的辅助函数
// 这是 fire-and-forget 操作，不会让 workflow 失败。
func persistAgentExecution(ctx workflow.Context, workflowID string, agentID string, input string, result activities.AgentExecutionResult) {
	// Create a new context for persistence with no retries
	// 为持久化创建新的 context，且不重试。
	/*
		[CH21][!避坑] 平时写埋点最容易复用主链的 activity 选项，于是「记一条日志失败」能把整个任务拖死。
		 1. 这里单独开五秒超时、只试一次，调用后不取结果：写失败就丢一条记录，既不重试也不冒泡；正常路径它只是把记录塞进写队列就返回，不等数据库，队列满退回同步写时才是这五秒在兜底。
		 2. 不重试是算过的，不是手懒——agent 行拿上一步预生成的主键去插，重试只会撞主键冲突；工具行没有稳定 ID，重试才会真的多写一行。
		 3. 取舍写明：拿观测完整性换主流程可用性；真正不能丢的数据要走事务或补偿，不能指望 activity 重试。
	*/
	persistCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})

	// Pre-generate agent execution ID using SideEffect for replay safety
	// This allows correlating tool executions with their parent agent execution
	// 用 SideEffect 预生成执行 ID，便于把 tool 执行关联到其所属的 agent 执行记录。
	var agentExecutionID string
	/*
		[CH21][★核心] 这个执行 ID 必须「第一次生成一次、之后每次重放都读到同一个值」，因为它是 agent 记录与工具记录之间唯一的关联键。
		 1. 直接在这里写随机 UUID 的后果：workflow 每次重放都重跑函数体，随机数换新值，同一轮执行在恢复后写出的两份记录指向不同父 ID，数据里出现孤儿。
		 2. SideEffect 把首次结果写进事件历史，重放时读历史而不是重新摇一次；代价是这段代码一生只发生一次，需要「每次尝试都不同」的 ID 得挪到 activity 里生成。
		 3. 状态归属：ID 活在 Temporal 的历史里，Postgres 只存结果；换一台 worker 重放也能拿到同一个值，这正是本地缓存替代不了的部分。
	*/
	workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		return uuid.New().String()
	}).Get(&agentExecutionID)

	// Determine state based on success
	// 根据成功与否确定 state。
	state := "COMPLETED"
	if !result.Success {
		state = "FAILED"
	}

	// Fire and forget - don't wait for result
	// Fire and forget —— 不等待结果。
	workflow.ExecuteActivity(
		persistCtx,
		activities.PersistAgentExecutionStandalone,
		activities.PersistAgentExecutionInput{
			ID:         agentExecutionID, // Use pre-generated ID 注：使用预生成的 ID
			WorkflowID: workflowID,
			AgentID:    agentID,
			Input:      input,
			Output:     result.Response,
			State:      state,
			TokensUsed: result.TokensUsed,
			ModelUsed:  result.ModelUsed,
			DurationMs: result.DurationMs,
			Error:      result.Error,
		},
	)

	// Persist tool executions if any
	// 若有 tool 执行记录则一并持久化。
	/*
		[CH21][跳过] 此处到函数结束是把每条工具执行映射成落库入参，阅读时直接跳过。
		 1. 唯一值得带走的一句：每条工具记录都带上一步那个执行 ID，父子关联就靠这一根线。
		 2. 结论：跳过不影响理解重放安全，关键在 ID 怎么来的，不在它怎么被写下去。
	*/
	if len(result.ToolExecutions) > 0 {
		for _, tool := range result.ToolExecutions {
			// Convert tool output to string
			// 把 tool 输出转换为字符串。
			outputStr := ""
			if tool.Output != nil {
				// Handle different output types
				// 处理不同的输出类型。
				switch v := tool.Output.(type) {
				case string:
					outputStr = v
				default:
					// Properly serialize complex outputs to JSON
					// 将复杂输出正确序列化为 JSON。
					if jsonBytes, err := json.Marshal(v); err == nil {
						outputStr = string(jsonBytes)
					} else {
						outputStr = "complex output"
					}
				}
			}

			// Extract input params from tool execution (from HTTP path)
			// 从 tool 执行记录中提取 input params（来自 HTTP 路径）。
			inputParamsMap, _ := tool.InputParams.(map[string]any)

			workflow.ExecuteActivity(
				persistCtx,
				activities.PersistToolExecutionStandalone,
				activities.PersistToolExecutionInput{
					WorkflowID:       workflowID,
					AgentID:          agentID,
					AgentExecutionID: agentExecutionID, // Link to parent agent execution 注：关联到父 agent 执行
					ToolName:         tool.Tool,
					InputParams:      inputParamsMap,
					Output:           outputStr,
					Success:          tool.Success,
					TokensConsumed:   0,               // Not provided by agent 注：agent 未提供
					DurationMs:       tool.DurationMs, // From agent-core proto 注：来自 agent-core proto
					Error:            tool.Error,
				},
			)
		}
	}
}
