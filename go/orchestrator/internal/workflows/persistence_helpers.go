package workflows

// [SG2:go6.persist.exit-path] 每条执行记录的出口：一轮跑完或跑挂都从这里写一条 agent 行，连同它的工具行；它不参与结果计算，写失败也不会让 workflow 失败。
// 执行 ID 先用 SideEffect 定下来再落库，两次 ExecuteActivity 都不 Get：活动只被调度，结果与错误一起丢掉，落库失败在 workflow 侧完全不可见。
// dbClient 为空时活动直接 return nil，除一行 warn 日志外没有补偿；要保证记录不丢只能靠活动侧事务，别指望这里重试。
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
	persistCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})

	// Pre-generate agent execution ID using SideEffect for replay safety
	// This allows correlating tool executions with their parent agent execution
	// 用 SideEffect 预生成执行 ID，便于把 tool 执行关联到其所属的 agent 执行记录。
	var agentExecutionID string
	workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		// [SG2:go6.persist.options-isolated] 落库不复用主链的 activity 选项：persistCtx 单独开 5 秒超时加 MaximumAttempts=1，记一条记录失败拖不死整个任务。
		// 只试一次是算过的：agent 行拿上一步预生成的主键去插，重试只会撞主键冲突；工具行没有稳定 ID，重试才会真的多写一行。
		// 取舍写明：观测完整性让位给主流程可用性；真正不能丢的数据要走事务或补偿，不能指望 activity 重试。
		// [SG2:go6.persist.side-effect-id] 执行 ID 必须「首次生成一次、之后每次重放读到同一个值」：它是 agent 行与工具行之间唯一的关联键。
		// 直接写 uuid.New() 的后果：重放会重跑函数体、摇出新值，同一轮在恢复后写出的两份记录指向不同父 ID，数据里出现孤儿。
		// SideEffect 把首次结果写进事件历史，重放读历史而不是重摇；代价是这段一生只发生一次，要「每次尝试都不同」的 ID 得挪到 activity 里生成。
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
