package patterns

import (
	"maps"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	imodels "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/models"
	pricing "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	wopts "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
)

// ReflectOnResult evaluates and potentially improves a result through iterative reflection.
// It uses the EvaluateResult activity to score the response and re-synthesizes with feedback if needed.
// Returns: improved result, final quality score, total tokens used, and any error.
// 用 EvaluateResult activity 打分，不达标则带反馈重新合成；返回改进结果、最终质量分、总 token 消耗与错误。
func ReflectOnResult(
	ctx workflow.Context,
	query string,
	initialResult string,
	agentResults []activities.AgentExecutionResult, // For re-synthesis 注：用于重新合成
	baseContext map[string]any,
	config ReflectionConfig,
	opts Options,
) (string, float64, int, error) {

	// [SG2:go6.reflect.narrow-rewrite] ReflectOnResult 只做一件事：让 EvaluateResult 给当前答案打分，不达标就带着反馈调 SynthesizeResultsLLM 重写一遍；把它当成 agent 迭代循环或 ReAct 的停止判据会找错地方。
	// 循环退出有三条：分数达阈值、retryCount 用尽、评估或重写 activity 报错；三条都返回 nil error，调用方拿不到「反思失败」这个信号。
	// 它不改答案以外的东西：finalResult 与 totalTokens 都是局部变量，循环结束即丢，唯一外泄的是每次重写后写的 token 记录。
	logger := workflow.GetLogger(ctx)
	finalResult := initialResult
	var totalTokens int
	var retryCount int
	var lastScore float64 = 0.5 // Default score 注：默认分值

	// Early exit if reflection is disabled
	// reflection 未启用时提前返回
	if !config.Enabled {
		return finalResult, lastScore, totalTokens, nil
	}

	for retryCount < config.MaxRetries {
		// Evaluate current result quality
		// 评估当前结果的质量
		var evalResult activities.EvaluateResultOutput
		evalCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: time.Duration(config.TimeoutMs) * time.Millisecond,
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
		})

		err := workflow.ExecuteActivity(evalCtx, "EvaluateResult",
			activities.EvaluateResultInput{
				Query:    query,
				Response: finalResult,
				Criteria: config.Criteria,
			}).Get(ctx, &evalResult)

		if err != nil {
			// [SG2:go6.reflect.retry-counts-evals] MaxRetries 数的是评估轮次、不是重写次数：重写发生在 retryCount 自增且未用尽之后，实际最多重写 MaxRetries-1 次，按字段名理解会多算一次重写；react 与 wrappers 传 1，等于「评估一次、零次重写」，research/exploratory/scientific 传 2，最多重写一次，dag 读 yaml 同名字段。
			// [SG2:go6.reflect.eval-error-swallowed] 评估 activity 报错时 return finalResult, lastScore, totalTokens, nil：错误被吃掉，调用方只看到一份 0.5 分的初稿——触发条件是 EvaluateResult 超时（30000ms）或调度失败，MaximumAttempts=1 一次就放弃，后果是 qualityScore 停在 0.5 且没有任何 metric 记录这次降级。
			// [SG2:go6.reflect.disabled-half-score] Enabled 为 false 时直接返回初稿，但第二返回值是 0.5 而不是「没评估」，把 0.5 当成真实质量分会误判这条链跑过打分；六个调用点全写死 Enabled:true，这条分支今天走不到，一旦有调用方原样传 false，dag 的 meta.quality_score 与 exploratory 的 finalConfidence 会拿到 0.5 且没有日志说明它是假的。
			logger.Warn("Reflection evaluation failed, using current result", "error", err)
			return finalResult, lastScore, totalTokens, nil
		}

		lastScore = evalResult.Score
		logger.Info("Reflection evaluation completed",
			"score", evalResult.Score,
			"threshold", config.ConfidenceThreshold,
			"retry_count", retryCount)

		// Check if meets quality threshold
		// 检查是否达到质量阈值
		if evalResult.Score >= config.ConfidenceThreshold {
			// [SG2:go6.reflect.threshold-gate] 这是唯一的质量门：evalResult.Score 不低于 ConfidenceThreshold 就立刻返回当前 finalResult，返回的是评估器给的分、不是重写后的分。
			// 同一个第二返回值有三处来源：达标路径与重试用尽路径来自评估器，评估失败路径来自初值 0.5；调用方拿到的 confidence 含义并不一致。
			// dag 把它写进 meta.quality_score、exploratory 覆盖自己的 finalConfidence、research 写进 TaskResult.Metadata，同一个数在三处承担不同语义。
			logger.Info("Response meets quality threshold, no retry needed")
			return finalResult, evalResult.Score, totalTokens, nil
		}

		// Result doesn't meet threshold, check if we can retry
		// 结果未达阈值，检查是否还能重试
		retryCount++
		if retryCount >= config.MaxRetries {
			logger.Info("Max reflection retries reached, using best effort result")
			return finalResult, evalResult.Score, totalTokens, nil
		}

		logger.Info("Response below threshold, retrying with reflection feedback",
			"feedback", evalResult.Feedback,
			"retry", retryCount)

		// Build reflection context with feedback
		// 构建带反馈的 reflection context
		reflectionContext := make(map[string]any)
		maps.Copy(reflectionContext, baseContext)
		// [SG2:go6.reflect.feedback-keys] 反馈靠 context map 的三个键传下去：reflection_feedback（文本）、previous_response（上一版全文）、improvement_needed（恒 true）；去结构体里找这三个字段会找不到。
		// 先 maps.Copy 复制 baseContext 再覆盖这三个键，调用方 context 里的同名键被静默替换；improvement_needed 全仓只写不读，synthesis 侧只认前两个。
		// previous_response 装的是整份答案全文，长报告会原样进 Temporal payload；单条 payload 超 2MB 是 activity 启动失败，不是截断。
		reflectionContext["reflection_feedback"] = evalResult.Feedback
		reflectionContext["previous_response"] = finalResult
		reflectionContext["improvement_needed"] = true

		// Re-synthesize with feedback
		// 带上反馈重新合成
		var improvedSynthesis activities.SynthesisResult
		synthCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: 2 * time.Minute, // Allow more time for synthesis 注：为合成留出更多时间
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 2},
		})

		// Preserve top-level correlation for streaming by forwarding parent_workflow_id if present
		// 存在 parent_workflow_id 时转发它，以保留 streaming 的顶层关联
		// [SG2:go6.reflect.parent-id-forward] 这里只做一件事：把 baseContext 里的 parent_workflow_id 断言成非空 string 赋给 parentID；少了这步，重写事件会挂在子 workflow ID 下，前端订阅不到。
		// parentID 同时是 token 记录的 TaskID：有父 ID 就记到父任务上，否则记当前 workflow，成本归因跟着这条分支走。
		// 它不改答案也不改分数，但改了两处外部可见的东西：事件流归属与账单归属。
		parentID := ""
		if baseContext != nil {
			if p, ok := baseContext["parent_workflow_id"].(string); ok && p != "" {
				parentID = p
			}
		}
		err = workflow.ExecuteActivity(synthCtx, "SynthesizeResultsLLM",
			activities.SynthesisInput{
				Query:            query,
				AgentResults:     agentResults,
				Context:          reflectionContext,
				ParentWorkflowID: parentID,
			}).Get(ctx, &improvedSynthesis)

		if err != nil {
			// [SG2:go6.reflect.rewrite-activity] 重写走 SynthesizeResultsLLM，不是再问一次 agent：输入是原始 agentResults 加反馈 context，输出一份全新的最终答案。
			// 2 分钟 StartToCloseTimeout、MaximumAttempts=2；activity 内部把反馈与上一版全文拼进 query 首段，再 POST 到 llm-service 的 /agent/query，allowed_tools 显式置空。
			// 重写看到的是同一批证据，只多一句「上次不行，按这个改」：能让答案更完整、结构更好，但拿不到新事实，方向错了它改不了。
			logger.Warn("Reflection re-synthesis failed, keeping previous result", "error", err)
			return finalResult, evalResult.Score, totalTokens, nil
		}

		// Update result and track tokens
		// 更新结果并累计 token 消耗
		finalResult = improvedSynthesis.FinalResult
		// [SG2:go6.reflect.rewrite-lands] 重写成功后只做两件事：把 improvedSynthesis.FinalResult 赋给 finalResult、把 TokensUsed 累加进 totalTokens；答案在这里最后一次变形，之后原样返回。
		// 累加的是 activity 自报的 TokensUsed，不是输入输出两项之和；下面记账段在 InputTokens 为 0 时按 est = TokensUsed - outTok 反推，两处口径不同。
		// 下一轮评估读的是这版新稿；若仍不达标且重试已用尽，返回的就是这份稿子加上这一次的评估分。
		totalTokens += improvedSynthesis.TokensUsed

		// Record re-synthesis token usage (always record; this path is not budgeted)
		// 记录重新合成的 token 消耗（始终记录；该路径不纳入预算）
		{
			// [SG2:go6.reflect.unbudgeted-tokens] 重写的 token 始终记账、且明确不纳入预算：这条路径绕开 ExecuteAgentWithBudgetActivity，直接调 RecordTokenUsageActivity，Options.BudgetAgentMax 管不到它。
			// 后果是预算已用尽的 research 任务仍能再付一次重写的钱；账单是真的，预算是假的。
			// AgentID 硬编码 reflection-synth、TaskID 有父 ID 时用父 ID，按 agent 维度做成本归因时这一笔和主流程对不上。
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if parentID != "" {
				wid = parentID
			}
			inTok := improvedSynthesis.InputTokens
			outTok := improvedSynthesis.CompletionTokens
			if inTok == 0 && outTok > 0 {
				est := improvedSynthesis.TokensUsed - outTok
				if est > 0 {
					inTok = est
				}
			}
			model := improvedSynthesis.ModelUsed
			if strings.TrimSpace(model) == "" {
				if m := pricing.GetPriorityOneModel(opts.ModelTier); m != "" {
					model = m
				}
			}
			provider := improvedSynthesis.Provider
			if strings.TrimSpace(provider) == "" {
				provider = imodels.DetectProvider(model)
			}
			recCtx := wopts.WithTokenRecordOptions(ctx)
			_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity,
				activities.TokenUsageInput{
					UserID:       opts.UserID,
					SessionID:    opts.SessionID,
					TaskID:       wid,
					AgentID:      "reflection-synth",
					Model:        model,
					Provider:     provider,
					InputTokens:  inTok,
					OutputTokens: outTok,
					Metadata:     map[string]any{"phase": "reflection_synth"},
				}).Get(recCtx, nil)
		}

		logger.Info("Reflection iteration completed",
			"retry", retryCount,
			"tokens_used", improvedSynthesis.TokensUsed)
	}

	return finalResult, lastScore, totalTokens, nil
}
