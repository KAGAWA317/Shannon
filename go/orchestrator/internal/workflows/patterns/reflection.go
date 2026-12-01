/*
[CH11][导读] 反思在本仓只有 178 行源码（不含批注），是一个「先让确定性打分器给结果打分、不达标就带着反馈重写一遍」的窄函数；它不管 agent 的迭代循环、也不判断 ReAct 该不该停——那两件事在 shouldStopReactLoop 里，它自己的 for 只管「再改一次还是收手」。
 1. 角色：ReflectOnResult 是 reflection 模式的唯一实现体，被五个 strategy（react / dag / research / exploratory / scientific）在各自流程末尾调用，负责「把最终答案再抛给模型改一遍」；但不是无条件各调一次——react 要轮次 >5、exploratory 要 finalConfidence <0.9、DAG 要开关加复杂度门，research 与 scientific 每次都调。
 2. 必看：入口的 Enabled 短路（未启用返回 0.5 分）、for 循环的两条退出（分数达标 / 重试用尽）、reflection_feedback 三个 context 键的落点、SynthesizeResultsLLM 的调用参数（2 分钟超时、2 次尝试）。
 3. 可跳过：parent_workflow_id 透传与后面的 token 记账块，它们是 streaming 关联与计费细节，不影响「反思做了什么」。
 4. 上下游：上游 strategies/*.go 拿到的最终答案 → 本文件 → 下游 activities/evaluate.go（打分，纯本地启发式）与 activities/synthesis.go（重写，真的走 LLM）。
*/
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

	logger := workflow.GetLogger(ctx)
	finalResult := initialResult
	var totalTokens int
	var retryCount int
	var lastScore float64 = 0.5 // Default score 注：默认分值

	// Early exit if reflection is disabled
	// reflection 未启用时提前返回
	/*
		[CH11][!坑点] Enabled 为 false 时函数直接返回初稿，但第二返回值固定是 0.5，而不是「没有分数」——一个从未被评估过的结果，对外长着「中等质量」的脸。
		 1. 触发条件：ReflectOnResult 收到 Enabled:false。但当前五个调用点没有一个会传 false——react / research / exploratory / scientific 全写死 Enabled: true，DAG 先在门外判 config.ReflectionEnabled、门内又写死 true，模板适配层的默认值也是 true。所以这是一条「今天走不到、将来接线会踩」的分支，不是线上行为。
		 2. 静默后果：一旦有调用方原样传 false，dag 的 meta.quality_score 与 exploratory 的 finalConfidence 都会拿到 0.5，前端与下游按中等质量处理；没有任何日志说明这个分数是假的。注意 DAG 现在 meta 里的 0.5 来自函数开头的 qualityScore := 0.5 初值，不是这条 return。
		 3. 业界做法：质量分这类可选指标要么用指针或 omitempty 表达「未评估」，要么在关闭时返回 NaN，让读取方必须显式处理；用 0.5 兜底等于把「不知道」混进分布中间。
		 4. 生产规避：需要区分「关闭」与「0.5 分」时读 features.yaml 的开关本身，不要从返回值反推；监控上也不要对 quality_score 做阈值告警。
	*/
	if !config.Enabled {
		return finalResult, lastScore, totalTokens, nil
	}

	/*
		[CH11][★核心] 循环体是「先打分、再看分数、最后才重写」：第一轮评的是初稿，重写发生在 retryCount 自增且未用尽之后。于是 MaxRetries 数的是评估轮次，不是重写次数——实际重写次数最多是 MaxRetries-1——按字段名应当是重写次数，代码少给了一次。
		 1. 机制：retryCount 从 0 起，每轮评估后若分数低于阈值就加一，加完立刻判是否用尽；用尽直接返回当前 finalResult，不再重写。所以 MaxRetries=1 是「评估一次、零次重写」，MaxRetries=2 是「评估两次、重写一次」。
		 2. 于是 react 传的 1 等于关掉重写；research / exploratory / scientific 传的 2 最多重写一次；DAG 读 yaml 的 2，行为相同。没有全局默认常量。
		 3. 状态落点：finalResult 与 totalTokens 都是函数内局部变量，循环结束即丢；唯一离开函数的是返回值，以及每次重写后写入的 token 记录（Postgres 侧的累加）。
		 4. 为什么这样设计：Temporal 里每次评估与重写都是一次 activity 调用，事件历史里各占一条；重写放在循环尾，下一轮评估会先看这版新稿，达标就原样返回，所以「最后一次重写的结果一定被采纳」——只是它永远等不到第二次重写。
	*/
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
			/*
				[CH11][!坑点] 评估 activity 报错时直接 return finalResult, lastScore, totalTokens, nil——错误被吃掉，调用方永远看不到非 nil 的 error，只能看到「分数是 0.5 的初稿」。
				 1. 触发条件：EvaluateResult 的 StartToCloseTimeout 到期（各 strategy 传的 TimeoutMs 多为 30000，features.yaml 写 5000），或 worker 重启导致 activity 调度失败；MaximumAttempts=1 意味着不重试，一次失败就整段放弃。
				 2. 静默后果：反思静默跳过，日志只有一行 Warn；上层 dag 的 qualityScore 停在 0.5，前端显示「中等质量」，没有任何指标记录这次降级，reflection 的可用性没有监控。
				 3. 业界做法：可选的增强步骤失败应当记一条带原因的事件或 metric，并让返回值能区分「没做」与「做了但没提升」；用 nil error 把两者压成同一种结果，等于放弃可观测性。
				 4. 生产规避：给 reflection 单独打一个 skipped 计数并按 reason 分桶，或者在返回的 confidence 上用哨兵值；否则看板上「反思提升了 X%」这个数字永远是假的。
			*/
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
		/*
			[CH11][★核心] 阈值判定是唯一的质量门，它的输入是 EvaluateResult 返回的一个浮点数，输出是「立刻返回」——注意这里返回的是 evalResult.Score，不是重写后的分数。
			 1. 机制：分数不低于 ConfidenceThreshold 就把当前 finalResult 原样交回，totalTokens 只包含已经花掉的重写开销；分数不够才继续往下走。
			 2. 关键变形：返回值第二项（质量分）在「达标」路径来自评估器，「重试用尽」路径也来自评估器，「评估失败」路径来自 lastScore 初值 0.5。三处来源不同，调用方拿到的 confidence 含义并不一致。
			 3. 调用方怎么用：dag 把它写进 meta.quality_score 回传前端，exploratory 直接覆盖自己的 finalConfidence，research 写进 TaskResult.Metadata 的 quality_score（同时打日志）——同一个数在三处承担不同语义。
			 4. 为什么这样设计：评估器是本地纯函数、零成本，所以可以每轮都调；真正的钱花在重写上，阈值只决定「要不要再花一次」。
		*/
		if evalResult.Score >= config.ConfidenceThreshold {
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
		/*
			[CH11][★核心] 反馈是靠往 context map 里塞三个键传下去的：reflection_feedback（文本）、previous_response（上一版全文）、improvement_needed（恒 true）。没有任何结构体字段承载它们。
			 1. 机制：先 maps.Copy 复制 baseContext（保留 model_tier、parent_workflow_id 等），再覆盖这三个键，所以调用方 context 里的同名键会被静默替换。三个键里 improvement_needed 全仓无人读取——synthesis.go 只读 reflection_feedback 与 previous_response，第三个纯属摆设。
			 2. 跨层变形：这三个键在 Go 侧是 map[string]any，进 activity 时被序列化进 Temporal 的 payload，到了 activities/synthesis.go 又被类型断言成 string 拼进 prompt 首段——中间没有校验，类型不对就静默丢弃。
			 3. 状态落点：previous_response 装的是整份答案全文，长报告（几万字的 research 结果）会原样进 payload；Temporal 单条 payload 上限 2MB，超了是 activity 启动失败而不是截断。
			 4. 为什么这样设计：context map 是这个仓库里跨 activity 传参的通用通道，加字段不用改 proto；代价是关键字段没有编译期约束，拼错键名不会报错。
		*/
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
		/*
			[CH11][跳过] 此处到 `err = workflow.ExecuteActivity(synthCtx, "SynthesizeResultsLLM",` 之前只是把 baseContext 里的 parent_workflow_id 取出来透传，属于 streaming 关联的非主线逻辑，阅读时直接跳过。
			 1. 它做的事：判断 baseContext 非空、断言 parent_workflow_id 是 string 且非空，然后赋给 parentID；没有其它副作用。
			 2. 为什么需要：重写 activity 会把事件发到顶层 workflow 的 Redis 流里（shannon:workflow:events:<id>），子 workflow 不转发父 ID 的话，前端会收到一条挂在子 ID 下、谁也订阅不到的流。
			 3. 跳过它不影响理解反思：这段既不改答案，也不改分数。
		*/
		parentID := ""
		if baseContext != nil {
			if p, ok := baseContext["parent_workflow_id"].(string); ok && p != "" {
				parentID = p
			}
		}
		/*
			[CH11][★核心] 重写走的是 SynthesizeResultsLLM 这个 activity，而不是「再问一次 agent」：输入是原始的 agentResults 加上反馈 context，输出是一份全新的最终答案。
			 1. 机制：2 分钟 StartToCloseTimeout、MaximumAttempts=2；activity 内部拼一段以 IMPORTANT 开头的 prompt，把反馈与上一版全文放在最前面，然后 POST 到 llm-service 的 /agent/query。
			 2. 关键后果：重写看到的是同一批证据，只是多了一句「上次不行，按这个改」。它能让答案更完整、结构更好，但拿不到新事实——查错方向的问题它改不了。
			 3. 跨进程字段变化：SynthesisInput{Query,AgentResults,Context,ParentWorkflowID} -> HTTP JSON {query,context,max_tokens,model_tier,allowed_tools:[]}，工具被显式禁用，所以重写期间不会触发任何工具调用。
			 4. 成本：每次重写按 10240 + 2048×agent 数 申请 max_tokens，research 的 comprehensive 风格还有 50k 保底；这是全仓单次 LLM 调用最贵的一处。
		*/
		err = workflow.ExecuteActivity(synthCtx, "SynthesizeResultsLLM",
			activities.SynthesisInput{
				Query:            query,
				AgentResults:     agentResults,
				Context:          reflectionContext,
				ParentWorkflowID: parentID,
			}).Get(ctx, &improvedSynthesis)

		if err != nil {
			logger.Warn("Reflection re-synthesis failed, keeping previous result", "error", err)
			return finalResult, evalResult.Score, totalTokens, nil
		}

		// Update result and track tokens
		// 更新结果并累计 token 消耗
		finalResult = improvedSynthesis.FinalResult
		/*
			[CH11][→下一站] 重写成功后只做两件事：把 improvedSynthesis.FinalResult 赋给 finalResult，把 TokensUsed 累加进 totalTokens——答案在这里最后一次变形，之后就是原样返回。
			 1. 注意累加的是 activity 自报的 TokensUsed，不是输入输出两项之和；后面那段记账代码还要在 inTok 为 0 时按 6:4 反推，两处口径不同。
			 2. 下一站：go/orchestrator/internal/activities/evaluate.go :: EvaluateResult | 跨边界字段变化：workflow 侧 EvaluateResultInput{Query,Response,Criteria} -> Temporal activity 入参，回传 EvaluateResultOutput{Score,Feedback}（浮点分 + 一段英文建议）。
		*/
		totalTokens += improvedSynthesis.TokensUsed

		// Record re-synthesis token usage (always record; this path is not budgeted)
		/*
			[CH11][!坑点] 重写的 token 记账是「始终记录、且明确不纳入预算」：注释写着该路径不纳入预算，意味着 Options.BudgetAgentMax 管不到这次调用。
			 1. 触发条件：任何一轮真正发生的重写。它绕开的是 constants.ExecuteAgentWithBudgetActivity 那条带预算的路径，直接调 RecordTokenUsageActivity。
			 2. 静默后果：单任务的 token 上限对反思无效，一个预算已经用尽的 research 任务仍然能再付一次最高 50k 输出的钱；账单上是真金白银，预算是假的。
			 3. 另一个细节：AgentID 硬编码成 reflection-synth，TaskID 在有 parent_workflow_id 时用它、否则用当前 workflow ID；按 agent 维度做成本归因时，这一笔和主流程的 agent 对不上。
			 4. 业界做法：所有 LLM 调用共用同一个预算账本，超预算走拒绝或降级，而不是「记账但不管」；生产上至少要把这类旁路调用单独打标签并对账。
		*/
		// 记录重新合成的 token 消耗（始终记录；该路径不纳入预算）
		{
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
