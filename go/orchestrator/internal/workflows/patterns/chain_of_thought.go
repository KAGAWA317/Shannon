/*
[CH12][导读] 这是仓里唯一一份「显式分步推理」实现：它不调用任何 reasoning 接口，靠一段英文 prompt 要求模型自己输出箭头分步，再用字符串解析把步骤抠回来。
 1. 角色：一次 LLM 调用同时产出推理过程与结论，推理步骤是解析出来的副产物，置信度是本地算的分数，两者都不来自模型。
 2. 必看：buildChainOfThoughtPrompt 决定分隔符与结论标记、parseReasoningSteps 决定什么算一步、calculateReasoningConfidence 决定分数、extractFinalAnswer 决定哪段是答案。
 3. 可跳过：token 记账块与紧随其后的澄清分支（RequireExplanation 为真且置信度低于 0.7 才重问一次），后者在模板路径上永远不触发。
 4. 上下游：上游 strategies/scientific.go 的 Phase 1 与 templates 的 cognitive 节点 → 本文件 → 下游 ExecuteAgent Activity（agent-core → llm-service 的 /agent/query）。
*/
package patterns

import (
	"fmt"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	imodels "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/models"
	pricing "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	wopts "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// ChainOfThoughtConfig configures the chain-of-thought pattern
// ChainOfThoughtConfig 配置 chain-of-thought 模式
type ChainOfThoughtConfig struct {
	MaxSteps              int    // Maximum reasoning steps 注：最大推理步数
	RequireExplanation    bool   // Require step-by-step explanation 注：要求逐步解释
	ShowIntermediateSteps bool   // Include intermediate reasoning in result 注：在结果中包含中间推理
	PromptTemplate        string // Custom prompt template 注：自定义 prompt 模板
	StepDelimiter         string // Delimiter between steps 注：步骤之间的分隔符
	ModelTier             string // Model tier to use 注：使用的模型档位
}

// ChainOfThoughtResult contains the result of chain-of-thought reasoning
// ChainOfThoughtResult 包含 chain-of-thought 推理的结果
type ChainOfThoughtResult struct {
	FinalAnswer    string
	ReasoningSteps []string
	TotalTokens    int
	Confidence     float64
	StepDurations  []time.Duration
}

// ChainOfThought implements step-by-step reasoning pattern
// This pattern guides an agent through explicit reasoning steps before reaching a conclusion
// ChainOfThought 实现逐步推理模式
// 该模式引导 agent 先走完显式推理步骤再得出结论
func ChainOfThought(
	ctx workflow.Context,
	query string,
	context map[string]any,
	sessionID string,
	history []string,
	config ChainOfThoughtConfig,
	opts Options,
) (*ChainOfThoughtResult, error) {

	logger := workflow.GetLogger(ctx)
	logger.Info("Starting Chain-of-Thought reasoning",
		"query", query,
		"max_steps", config.MaxSteps,
	)

	// Set activity options
	// 设置 activity 选项
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	// Set defaults
	// 设置默认值
	if config.MaxSteps == 0 {
		config.MaxSteps = 5
	}
	if config.StepDelimiter == "" {
		config.StepDelimiter = "\n→ "
	}
	if config.ModelTier == "" {
		config.ModelTier = opts.ModelTier
		if config.ModelTier == "" {
			config.ModelTier = "medium"
		}
	}

	/*
		[CH12][!坑点] 最大步数只被当作切片初始容量，全函数没有一处拿它去限制或校验步数，配成 3 不会少解析，配成 50 也不会多解析。
		 1. 触发条件：调用方按这个参数预期成本，scientific.go 传进来的就是假设条数；模型返回多少步就收多少步，只有按句兜底那一步才真正限流。
		 2. 静默后果：成本上限与步数无关，预算按另一条路径单独算，「最多 3 步」这个承诺在任何分支上都不成立，也没有日志提示它没生效。
		 3. 业界标准：结构化输出（JSON schema、tool 参数）能真正约束条数与字段，OpenAI 与 Anthropic 都支持；提示词里的「列出恰好 N 条」只是建议。
		 4. 生产规避：解析后按最大步数截断并记录被丢弃条数，或直接要求模型返回 JSON 数组再解析，别让参数名承诺一件代码没做的事。
	*/
	result := &ChainOfThoughtResult{
		ReasoningSteps: make([]string, 0, config.MaxSteps),
		StepDurations:  make([]time.Duration, 0, config.MaxSteps),
	}

	// Build the chain-of-thought prompt
	// 构建 chain-of-thought prompt
	cotPrompt := buildChainOfThoughtPrompt(query, config)

	// Execute chain-of-thought reasoning
	// 执行 chain-of-thought 推理
	startTime := workflow.Now(ctx)

	var cotResult activities.AgentExecutionResult
	if opts.BudgetAgentMax > 0 {
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		// Prefer parent workflow ID from context when available for budget tracking and streaming
		// budget 记账与 event stream 都按 parent workflow 归集；用子 workflow 自己的 ID 会把统计割裂开。
		if context != nil {
			if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		/*
			[CH12][!坑点] Go 侧调模型时只传查询、模式、历史与父 workflow ID，没有任何推理强度或思考预算字段，显式分步与原生推理在这里彻底分岔。
			 1. 触发条件：任何走 CoT 的任务。模式填的字面量是 reasoning，但 agent-core 只认 simple 与 complex，其余一律映射成 medium 档位，这个字符串不产生任何推理行为。
			 2. 静默后果：面对 o 系列或 Claude 时，请求里既没有推理强度也没有思考配置，provider 用默认值；所谓分步完全靠 prompt 里那句「用箭头标记」，模型可以不理。
			 3. 业界标准：OpenAI 用 reasoning.effort 在 API 层分配推理预算，Anthropic 用 thinking.budget_tokens 并在响应里回传带签名的思考块，两者都不依赖模型自愿遵守文本格式。
			 4. 生产规避：在预算入参旁补一个推理强度字段，一路透到 CompletionRequest 的同名字段；需要结构化步骤时优先消费 provider 返回的思考块，而不是解析正文。
		*/
		err := workflow.ExecuteActivity(ctx,
			constants.ExecuteAgentWithBudgetActivity,
			activities.BudgetedAgentInput{
				AgentInput: activities.AgentExecutionInput{
					Query:            cotPrompt,
					AgentID:          "cot-reasoner",
					Context:          context,
					Mode:             "reasoning",
					SessionID:        sessionID,
					UserID:           opts.UserID,
					History:          history,
					ParentWorkflowID: wid,
				},
				MaxTokens: opts.BudgetAgentMax,
				UserID:    opts.UserID,
				TaskID:    wid,
				ModelTier: config.ModelTier,
			}).Get(ctx, &cotResult)
		if err != nil {
			return nil, fmt.Errorf("chain-of-thought reasoning failed: %w", err)
		}
	} else {
		// Determine parent workflow for streaming correlation
		// 确定用于 streaming 关联的 parent workflow
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if context != nil {
			if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		err := workflow.ExecuteActivity(ctx,
			activities.ExecuteAgent,
			activities.AgentExecutionInput{
				Query:            cotPrompt,
				AgentID:          "cot-reasoner",
				Context:          context,
				Mode:             "reasoning",
				SessionID:        sessionID,
				UserID:           opts.UserID,
				History:          history,
				ParentWorkflowID: wid,
			}).Get(ctx, &cotResult)
		if err != nil {
			return nil, fmt.Errorf("chain-of-thought reasoning failed: %w", err)
		}
	}

	duration := workflow.Now(ctx).Sub(startTime)
	result.StepDurations = append(result.StepDurations, duration)
	result.TotalTokens = cotResult.TokensUsed

	// Record token usage for the main CoT reasoning step when not budgeted
	// 走 budget activity 时已内部记账，这里只处理非 budget 路径，避免重复计费。
	if opts.BudgetAgentMax <= 0 {
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if context != nil {
			if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		inTok := cotResult.InputTokens
		outTok := cotResult.OutputTokens
		if inTok == 0 && outTok == 0 && cotResult.TokensUsed > 0 {
			inTok = cotResult.TokensUsed * 6 / 10
			outTok = cotResult.TokensUsed - inTok
		}
		model := cotResult.ModelUsed
		if strings.TrimSpace(model) == "" {
			if m := pricing.GetPriorityOneModel(config.ModelTier); m != "" {
				model = m
			}
		}
		provider := cotResult.Provider
		if strings.TrimSpace(provider) == "" {
			provider = imodels.DetectProvider(model)
		}
		/*
			[CH12][跳过] 此处到 if err == nil { 为 token 记账与澄清重问的非主线逻辑，阅读时直接跳过——它与 wrappers.go 的 reflection 分支逐行重复。
			 1. 记三件事：走预算活动时不重复记账、输入输出都为 0 时按六四拆分、模型名为空时按档位反查。
			 2. 澄清分支在正常输出下不触发：步骤不少于 3 就把分数顶到 0.7，而条件是严格小于 0.7，只有解析出 0 步或 1 步的畸形响应才会多花一次调用。
			 3. 记账用的 recCtx 只是套了 activity 选项（10 秒超时、不重试），跟预算无关——别把它当成配额控制点。
		*/
		recCtx := wopts.WithTokenRecordOptions(ctx)
		_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
			UserID:       opts.UserID,
			SessionID:    sessionID,
			TaskID:       wid,
			AgentID:      "cot-reasoner",
			Model:        model,
			Provider:     provider,
			InputTokens:  inTok,
			OutputTokens: outTok,
			Metadata:     map[string]any{"phase": "chain_of_thought"},
		}).Get(recCtx, nil)
		wopts.RecordToolCostEntries(ctx, cotResult, opts.UserID, sessionID, wid)
	}

	// Parse reasoning steps from response
	// 解析失败不报错：steps 为空会让 confidence 自然偏低，再由澄清分支兜底。
	steps := parseReasoningSteps(cotResult.Response, config.StepDelimiter)
	result.ReasoningSteps = steps

	// Extract final answer
	// 提取最终答案
	result.FinalAnswer = extractFinalAnswer(cotResult.Response, steps)

	// Calculate confidence based on reasoning clarity
	// 根据推理清晰度计算置信度
	result.Confidence = calculateReasoningConfidence(steps, cotResult.Response)

	// If we need to validate the reasoning, do an additional check
	// 仅当要求解释且置信度 < 0.7 时才多花一次 LLM 调用重问。
	if config.RequireExplanation && result.Confidence < 0.7 {
		logger.Info("Low confidence reasoning, requesting clarification")

		clarificationPrompt := fmt.Sprintf(
			"The previous reasoning for '%s' had unclear steps. Please provide a clearer step-by-step explanation:\n%s",
			query,
			strings.Join(steps, config.StepDelimiter),
		)

		var clarifyResult activities.AgentExecutionResult
		if opts.BudgetAgentMax > 0 {
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if context != nil {
				if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
					wid = p
				}
			}
			err := workflow.ExecuteActivity(ctx,
				constants.ExecuteAgentWithBudgetActivity,
				activities.BudgetedAgentInput{
					AgentInput: activities.AgentExecutionInput{
						Query:            clarificationPrompt,
						AgentID:          "cot-clarifier",
						Context:          context,
						Mode:             "reasoning",
						SessionID:        sessionID,
						UserID:           opts.UserID,
						History:          append(history, fmt.Sprintf("Previous: %s", cotResult.Response)),
						ParentWorkflowID: wid,
					},
					MaxTokens: opts.BudgetAgentMax / 2, // Use less budget for clarification 注：澄清时使用更少的预算
					UserID:    opts.UserID,
					TaskID:    wid,
					ModelTier: config.ModelTier,
				}).Get(ctx, &clarifyResult)
			if err == nil {
				// Update with clarified reasoning
				// 用澄清后的推理更新结果
				clarifiedSteps := parseReasoningSteps(clarifyResult.Response, config.StepDelimiter)
				if len(clarifiedSteps) > 0 {
					result.ReasoningSteps = clarifiedSteps
					result.FinalAnswer = extractFinalAnswer(clarifyResult.Response, clarifiedSteps)
					result.Confidence = calculateReasoningConfidence(clarifiedSteps, clarifyResult.Response)
				}
				result.TotalTokens += clarifyResult.TokensUsed
				// Record clarification usage when not budgeted
				// 未走 budget 时记录澄清的用量
				if opts.BudgetAgentMax <= 0 {
					wid := workflow.GetInfo(ctx).WorkflowExecution.ID
					if context != nil {
						if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
							wid = p
						}
					}
					inTok := clarifyResult.InputTokens
					outTok := clarifyResult.OutputTokens
					if inTok == 0 && outTok == 0 && clarifyResult.TokensUsed > 0 {
						inTok = clarifyResult.TokensUsed * 6 / 10
						outTok = clarifyResult.TokensUsed - inTok
					}
					model := clarifyResult.ModelUsed
					if strings.TrimSpace(model) == "" {
						if m := pricing.GetPriorityOneModel(config.ModelTier); m != "" {
							model = m
						}
					}
					provider := clarifyResult.Provider
					if strings.TrimSpace(provider) == "" {
						provider = imodels.DetectProvider(model)
					}
					recCtx := wopts.WithTokenRecordOptions(ctx)
					_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
						UserID:       opts.UserID,
						SessionID:    sessionID,
						TaskID:       wid,
						AgentID:      "cot-clarifier",
						Model:        model,
						Provider:     provider,
						InputTokens:  inTok,
						OutputTokens: outTok,
						Metadata:     map[string]any{"phase": "chain_of_thought_clarify"},
					}).Get(recCtx, nil)
					wopts.RecordToolCostEntries(ctx, clarifyResult, opts.UserID, sessionID, wid)
				}
			}
		}
	}

	// Format the result based on configuration
	// 按配置格式化结果
	if config.ShowIntermediateSteps {
		stepsText := strings.Join(result.ReasoningSteps, config.StepDelimiter)
		result.FinalAnswer = fmt.Sprintf(
			"Reasoning:\n%s\n\nFinal Answer: %s",
			stepsText,
			result.FinalAnswer,
		)
	}

	/*
		[CH12][→下一站] 函数交出的是五个字段：最终答案、步骤切片、token 总量、置信度、以及每步耗时；调用方怎么用它们决定了这条链是推理还是格式装饰。
		 1. 注意步骤已经是字符串切片，原始响应体（含 provider 返回过的思考块）在结果结构之外再没人读过。
		 2. 下一站：go/orchestrator/internal/workflows/patterns/wrappers.go :: chainOfThoughtPattern.Execute | 跨边界字段变化：PatternInput.Config(any) -> ChainOfThoughtConfig，类型断言失败即静默用默认值。
	*/
	logger.Info("Chain-of-Thought completed",
		"steps", len(result.ReasoningSteps),
		"tokens", result.TotalTokens,
		"confidence", result.Confidence,
	)

	return result, nil
}

// buildChainOfThoughtPrompt creates the prompt for chain-of-thought reasoning
// buildChainOfThoughtPrompt 构建 chain-of-thought 推理所需的 prompt
/*
[CH12][★核心] 提示词与解析器是两套各写各的约定：模板要求用「→」标记步骤、用「Therefore:」收尾，解析器却认六个步骤前缀和五个结论标记——两边只有一部分对得上。
 1. 自定义模板走 ReplaceAll，只把 {query} 换掉、其余字符原样透传；默认模板走的是 fmt.Sprintf，第 2 条里说的「没有 fmt」只对自定义分支成立。
 2. 默认模板给的是五步法（识别问题、拆解、逐步推理、展示过程、得结论）加两条格式约定，模型照做才有结构，不照做也不报错——解析器另有兜底路径，不会因此失败。
 3. 后果：模板里写的「→」「Therefore:」只是解析器能接受的六种前缀、五种标记里的各一种；改模板不会同步改解析器，两边靠人记着对齐，而没有任何测试盯着它。
 4. 自定义模板只替换 {query}，所以 scientific.go 模板里留着的 %s 与 %d 会原样发给模型——模型看到的是占位符，不是值。
*/
func buildChainOfThoughtPrompt(query string, config ChainOfThoughtConfig) string {
	if config.PromptTemplate != "" {
		return strings.ReplaceAll(config.PromptTemplate, "{query}", query)
	}

	// Default chain-of-thought prompt
	// 默认的 chain-of-thought prompt
	return fmt.Sprintf(`Please solve this step-by-step:

Question: %s

Think through this systematically:
1. First, identify what is being asked
2. Break down the problem into steps
3. Work through each step with clear reasoning
4. Show your work and explain your thinking
5. Arrive at the final answer

Use "→" to mark each reasoning step.
End with "Therefore:" followed by your final answer.`, query)
}

// parseReasoningSteps extracts reasoning steps from the response
// parseReasoningSteps 从 response 中提取推理步骤
/*
[CH12][★核心] 步骤解析既不是正则也不是按分隔符 split：它逐行去空白后做前缀白名单匹配，命中「→」「Step」「1.」「2.」「3.」「•」之一才算一步。
 1. 第二个参数 delimiter 在函数体里一次都没被读过，真正的分隔符是这六个硬编码前缀，配置项只影响 join 与提示语。
 2. 白名单只列到 3.，第四步写成「4. …」的行识别不出来，除非它同时以 Step 开头或以箭头开头。
 3. 一条都没命中时退化为按「. 」切句，取长度超过 20 字节的片段、最多 5 段；中文没有半角句号，整段只能算一个片段。
 4. 因此中文回答加上模型不画箭头时，步骤列表通常只有一条、内容就是全文，等于没解析（只有全文短于 20 字节才是空列表）；置信度停在 0.5，而最终答案能否抽对，取决于全文里有没有混进 Therefore: 这类标记。
*/
func parseReasoningSteps(response, delimiter string) []string {
	// Look for step markers
	// 查找 step 标记
	lines := strings.Split(response, "\n")
	steps := []string{}

	for _, line := range lines {
		line = strings.TrimSpace(line)
		// Check for step indicators
		// 检查步骤指示符
		if strings.HasPrefix(line, "→") ||
			strings.HasPrefix(line, "Step") ||
			strings.HasPrefix(line, "1.") ||
			strings.HasPrefix(line, "2.") ||
			strings.HasPrefix(line, "3.") ||
			strings.HasPrefix(line, "•") {
			steps = append(steps, line)
		}
	}

	// If no explicit steps found, try to extract logical segments
	// 没有 step 标记时退化为按句切分，超过 20 字符才算有效片段。
	if len(steps) == 0 {
		segments := strings.SplitSeq(response, ". ")
		for segment := range segments {
			if len(strings.TrimSpace(segment)) > 20 { // Meaningful segment 注：有效片段
				steps = append(steps, segment)
				if len(steps) >= 5 { // Limit to reasonable number 注：限制在合理数量
					break
				}
			}
		}
	}

	return steps
}

// extractFinalAnswer gets the final answer from the reasoning
// extractFinalAnswer 从推理中取出最终答案
/*
[CH12][★核心] 最终答案靠标记词定位：按 Therefore:、Final Answer:、The answer is:、In conclusion:、Result: 的顺序找第一个命中，取标记之后到下一个空行为止。
 1. 标记比较前两边都转小写，所以 THEREFORE 与 final answer 都能命中；但标记必须带冒号，写成 Therefore, 就找不到。
 2. 找不到标记时取步骤集的最后一条，步骤也空才返回原文；源码里还写了一段「取最后一段」作第三级兜底，但它的判断条件恒为真、永远走不到，实际只有两级。
 3. 第五个标记 Result: 极易误命中，任何出现 Result: 的中间步骤都会被当结论截断——不过它的优先级排在最后，只有前四个都没命中时才会轮到它。
 4. 这就是显式推理的真实成本：结论位置由模型是否守格式决定，解析器只能在猜错之后继续往下走。
*/
func extractFinalAnswer(response string, steps []string) string {
	// Look for explicit final answer markers
	// 查找显式的最终答案标记
	markers := []string{
		"Therefore:",
		"Final Answer:",
		"The answer is:",
		"In conclusion:",
		"Result:",
	}

	lowerResponse := strings.ToLower(response)
	for _, marker := range markers {
		markerLower := strings.ToLower(marker)
		if idx := strings.Index(lowerResponse, markerLower); idx != -1 {
			answer := response[idx+len(marker):]
			// Take first paragraph/sentence as answer
			// 取第一段/第一句作为答案
			if endIdx := strings.Index(answer, "\n\n"); endIdx > 0 {
				answer = answer[:endIdx]
			}
			return strings.TrimSpace(answer)
		}
	}

	// If no explicit marker, use last step or last paragraph
	// 找不到标记时取最后一步/最后一段，比返回全文更接近用户要的答案。
	if len(steps) > 0 {
		return steps[len(steps)-1]
	}

	// Fallback: last paragraph
	// 兜底：取最后一段
	paragraphs := strings.Split(response, "\n\n")
	if len(paragraphs) > 0 {
		return paragraphs[len(paragraphs)-1]
	}

	return response
}

// calculateReasoningConfidence estimates confidence based on reasoning quality
// calculateReasoningConfidence 依据推理质量估算置信度
/*
[CH12][★核心] 置信度是本地词频启发式，四个加项全部可叠：步骤数不少于 3 加 0.2、逻辑连接词命中不少于 3 次加 0.15、出现 Step 或箭头加 0.1、出现 therefore 或 final answer 加 0.05。
 1. 起点固定 0.5，所以「结构完整但内容错误」的推理能拿到满分 1.0，它衡量的是格式像不像推理，不是结论对不对。
 2. 连接词用子串计数，so 会把 also、some、solution、person 全部算进去，一段两百词的英文几乎必然凑够 3 次。
 3. 0.7 是下游唯一的分界线：步骤不少于 3 单项就把分数顶到 0.7，而澄清分支的条件是严格小于 0.7，恰好 0.7 不触发。
 4. 这个数字只在两处被真正消费：科学 workflow 打一行日志，以及调用方自己决定要不要用；模板路径的 executeCognitiveTemplateNode 根本不读 PatternResult.Confidence，所以「随任务元数据外露到前端」在那条路上不成立。
*/
func calculateReasoningConfidence(steps []string, response string) float64 {
	confidence := 0.5 // Base confidence 注：基础置信度

	// More steps indicate thorough reasoning
	// 步骤越多说明推理越充分
	if len(steps) >= 3 {
		confidence += 0.2
	}

	// Check for logical connectors
	// 检查逻辑连接词
	logicalTerms := []string{
		"therefore", "because", "since", "thus",
		"consequently", "hence", "so", "implies",
	}
	lowerResponse := strings.ToLower(response)
	logicalCount := 0
	for _, term := range logicalTerms {
		logicalCount += strings.Count(lowerResponse, term)
	}
	if logicalCount >= 3 {
		confidence += 0.15
	}

	// Check for structured reasoning
	// 检查是否为结构化推理
	if strings.Contains(response, "Step") || strings.Contains(response, "→") {
		confidence += 0.1
	}

	// Check for conclusion
	// 检查是否给出结论
	if strings.Contains(lowerResponse, "therefore") ||
		strings.Contains(lowerResponse, "final answer") {
		confidence += 0.05
	}

	// Cap at 1.0
	// 上限为 1.0
	if confidence > 1.0 {
		confidence = 1.0
	}

	return confidence
}
