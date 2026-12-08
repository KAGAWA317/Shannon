package activities

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/interceptors"
	"go.temporal.io/sdk/activity"
)

// CoverageEvaluationInput is the input for coverage evaluation
// CoverageEvaluationInput 是 coverage 评估的入参
type CoverageEvaluationInput struct {
	Query               string                 `json:"query"`
	ResearchDimensions  []ResearchDimension    `json:"research_dimensions,omitempty"` // From refinement (uses type from research_refine.go) 注：来自 refinement（复用 research_refine.go 里的类型）
	CurrentSynthesis    string                 `json:"current_synthesis"`
	CoveredAreas        []string               `json:"covered_areas"`
	KeyFindings         []string               `json:"key_findings"`
	Iteration           int                    `json:"iteration"`
	MaxIterations       int                    `json:"max_iterations"`
	Context             map[string]any `json:"context,omitempty"`
	ParentWorkflowID    string                 `json:"parent_workflow_id,omitempty"`
}

// CoverageEvaluationResult is the result of coverage evaluation
// CoverageEvaluationResult 是 coverage 评估的结果
type CoverageEvaluationResult struct {
	OverallCoverage    float64           `json:"overall_coverage"`     // 0.0-1.0 注：取值 0.0-1.0
	DimensionCoverage  map[string]float64 `json:"dimension_coverage"`  // Per-dimension coverage 注：各维度覆盖度
	CriticalGaps       []CoverageGap     `json:"critical_gaps"`        // Must-fill gaps 注：必须补齐的缺口
	OptionalGaps       []CoverageGap     `json:"optional_gaps"`        // Nice-to-have gaps 注：可选优化的缺口
	RecommendedAction  string            `json:"recommended_action"`   // "continue", "complete", "pivot" 注：取值 "continue"、"complete"、"pivot"
	ConfidenceLevel    string            `json:"confidence_level"`     // "high", "medium", "low" 注：取值 "high"、"medium"、"low"
	ShouldContinue     bool              `json:"should_continue"`      // Whether to continue iterating 注：是否继续迭代
	Reasoning          string            `json:"reasoning"`            // Explanation for decision 注：决策说明
	TokensUsed         int               `json:"tokens_used"`
	ModelUsed          string            `json:"model_used"`
	Provider           string            `json:"provider"`
	InputTokens        int               `json:"input_tokens"`
	OutputTokens       int               `json:"output_tokens"`
}

// CoverageGap represents a gap in research coverage
// CoverageGap 表示研究覆盖度上的一个缺口
type CoverageGap struct {
	Area        string   `json:"area"`         // What area is missing 注：缺失的是哪个方面
	Importance  string   `json:"importance"`   // "critical", "important", "minor" 注：取值 "critical"、"important"、"minor"
	Questions   []string `json:"questions"`    // Specific questions to answer 注：需要回答的具体问题
	SourceTypes []string `json:"source_types"` // Suggested source types 注：建议的 source 类型
}

// EvaluateCoverage assesses research coverage and identifies gaps
// EvaluateCoverage 评估研究覆盖度并识别缺口。
/*
[CH27][导读] 这个活动回答一个问题：现在这份综合，够不够交付？它是整条深研链上唯一有资格说「停」的地方。
 1. 角色：拿研究维度、当前综合、已覆盖领域做一次小模型评估，产出覆盖分、关键缺口与建议动作。
 2. 必看：结论返回前的五条确定性规则——它们会把模型的乐观判断改回来。
 3. 可跳过：提示词模板与 JSON 解析细节，它们只决定模型输出什么形状。
 4. 上下游：上游是迭代循环（第 2 轮起带着中间综合进来），下游是子查询生成器——缺口就是它的输入。
*/
func (a *Activities) EvaluateCoverage(ctx context.Context, input CoverageEvaluationInput) (*CoverageEvaluationResult, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("EvaluateCoverage: starting",
		"query", truncateStr(input.Query, 100),
		"iteration", input.Iteration,
		"covered_areas", len(input.CoveredAreas),
		"dimensions", len(input.ResearchDimensions),
	)

	// Build evaluation prompt
	// 构造评估 prompt
	systemPrompt := buildCoverageEvaluationPrompt(input)
	userContent := buildCoverageEvaluationContent(input)

	// Call LLM service
	// 调用 LLM service
	llmServiceURL := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	url := fmt.Sprintf("%s/agent/query", llmServiceURL)

	reqBody := map[string]any{
		"query":       userContent,
		"max_tokens":  8192, // Extended for detailed coverage analysis JSON 注：加大到 8192，以容纳详细的 coverage 分析 JSON。
		"temperature": 0.2,
		"agent_id":    "coverage_evaluator",
		"model_tier":  "small",
		"context": map[string]any{
			"system_prompt":      systemPrompt,
			"parent_workflow_id": input.ParentWorkflowID,
		},
	}

	reqJSON, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	client := &http.Client{
		Timeout:   120 * time.Second, // Extended for LLM processing time 注：加长到 120s，覆盖 LLM 处理耗时。
		Transport: interceptors.NewWorkflowHTTPRoundTripper(nil),
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(reqJSON)))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Agent-ID", "coverage_evaluator")
	if input.ParentWorkflowID != "" {
		req.Header.Set("X-Workflow-ID", input.ParentWorkflowID)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("LLM service call failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d from LLM service", resp.StatusCode)
	}

	// Parse response
	// 解析响应
	var llmResp struct {
		Success  bool   `json:"success"`
		Response string `json:"response"`
		Metadata struct {
			InputTokens  int     `json:"input_tokens"`
			OutputTokens int     `json:"output_tokens"`
			CostUSD      float64 `json:"cost_usd"`
		} `json:"metadata"`
		TokensUsed int    `json:"tokens_used"`
		ModelUsed  string `json:"model_used"`
		Provider   string `json:"provider"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&llmResp); err != nil {
		return nil, fmt.Errorf("failed to parse LLM response: %w", err)
	}

	result := &CoverageEvaluationResult{
		TokensUsed:   llmResp.TokensUsed,
		ModelUsed:    llmResp.ModelUsed,
		Provider:     llmResp.Provider,
		InputTokens:  llmResp.Metadata.InputTokens,
		OutputTokens: llmResp.Metadata.OutputTokens,
	}

	// Parse structured response
	// 解析结构化响应
	if err := parseCoverageEvaluationResponse(llmResp.Response, result); err != nil {
		logger.Warn("EvaluateCoverage: failed to parse structured response",
			"error", err,
		)
		// Fallback: determine based on iteration
		// 兜底：按 iteration 判断是否继续。
		/*
			[CH27][!避坑] 模型没按 JSON 回答时，这里不报错、也不结束研究，而是给一个「覆盖中等、继续」的默认结论。
			 1. 平时写评估最容易让解析失败直接冒泡，一次格式抖动就打断整条研究链，前面几轮的检索全白费。
			 2. 这段把解析失败降级成一次保守判断：覆盖分给中等值，是否继续看轮次，理由写清「无法解析，默认继续」。
			 3. 收益是链路韧性——评估只是辅助判断，不该拥有否决整条任务的能力。
		*/
		result.OverallCoverage = 0.6
		result.ShouldContinue = input.Iteration < input.MaxIterations
		result.RecommendedAction = "continue"
		result.ConfidenceLevel = "medium"
		result.Reasoning = "Unable to parse coverage evaluation, defaulting to continue"
	}

	// === DETERMINISTIC GUARDRAILS ===
	// Override LLM judgments with deterministic safety rules for replay consistency
	// === 确定性护栏 ===
	// 用确定性安全规则覆盖 LLM 判断，保证 replay 结果一致。
	/*
		[CH27][★核心] 模型的结论在这里被接管：先记下它原本的判断，再用五条规则逐条改写，最后才返回。
		 1. 五条规则分别管：首轮覆盖低必须继续、有关键缺口且轮次未尽必须继续、覆盖极低必须继续、综合过短却自称覆盖高只降置信度、轮次用尽强制完成。
		 2. 收益是停止条件不依赖模型的自我评价：研究最常见的失败是「查了两页就说够了」，而规则只认覆盖分与缺口数。
		 3. 状态归属：改写发生在活动内部，写进事件历史的是改写后的结论；重放看到的是最终值，不会变回模型的原始判断。
	*/
	originalShouldContinue := result.ShouldContinue
	originalReasoning := result.Reasoning

	// Rule 1: First iteration with low coverage → always continue
	// 规则 1：首轮 iteration 且覆盖度低 → 强制继续。
	if input.Iteration == 1 && result.OverallCoverage < 0.5 {
		result.ShouldContinue = true
		result.RecommendedAction = "continue"
		logger.Info("Guardrail: First iteration with low coverage, forcing continue",
			"coverage", result.OverallCoverage,
		)
	}

	// Rule 2: Critical gaps exist and iterations remain → always continue
	// 规则 2：存在 critical gaps 且还有剩余 iteration → 强制继续。
	/*
		[CH27][→下一站] 关键缺口一旦判定存在，就会沿返回值往上走，变成下一轮补查的题目。
		 1. 下一站：go/orchestrator/internal/activities/subquery_generator.go :: GenerateSubqueries | 跨边界字段变化：{缺口区域, 重要度, 待答问题, 建议来源类型} 变成 {最多三条补查查询, 每条带来源指引}。
		 2. 注意缺口的「重要度」在这一跳被压平：关键与可选缺口合成一个列表再出题，优先级只体现在模型给出的顺序里。
	*/
	if len(result.CriticalGaps) > 0 && input.Iteration < input.MaxIterations {
		result.ShouldContinue = true
		result.RecommendedAction = "continue"
		logger.Info("Guardrail: Critical gaps exist, forcing continue",
			"critical_gaps", len(result.CriticalGaps),
			"iteration", input.Iteration,
		)
	}

	// Rule 3: Very low coverage → always continue (unless max iterations)
	// 规则 3：覆盖度极低 → 强制继续（已达 max iterations 除外）。
	if result.OverallCoverage < 0.3 && input.Iteration < input.MaxIterations {
		result.ShouldContinue = true
		result.RecommendedAction = "continue"
		logger.Info("Guardrail: Very low coverage, forcing continue",
			"coverage", result.OverallCoverage,
		)
	}

	// Rule 4: Suspiciously short synthesis → reduce coverage confidence
	// 规则 4：synthesis 短得可疑 → 降低覆盖度置信度。
	if len(input.CurrentSynthesis) < 500 && result.OverallCoverage > 0.7 {
		logger.Warn("Guardrail: Synthesis too short for claimed high coverage",
			"synthesis_length", len(input.CurrentSynthesis),
			"claimed_coverage", result.OverallCoverage,
		)
		// Don't force continue, but flag low confidence
		// 不强制继续，仅标记为低置信度。
		result.ConfidenceLevel = "low"
	}

	// Rule 5: Max iterations reached → always stop
	// 规则 5：已达 max iterations → 强制结束。
	/*
		[CH27][★核心] 轮数用尽是最后一条规则，也是唯一不需要看覆盖分的规则：到了上限一律判完成。
		 1. 它保证循环一定收敛：不管模型每轮都说「还差一点」，轮数到了就收尾，不会无限补查。
		 2. 收益是把「质量」与「成本」分开兜底：前几条规则负责别停太早，这一条负责别停不下来。
		 3. 状态归属：这条规则只改返回值，不动任何持久状态；真正决定报告内容的是循环结束时手里那版综合。
	*/
	if input.Iteration >= input.MaxIterations {
		result.ShouldContinue = false
		result.RecommendedAction = "complete"
		logger.Info("Guardrail: Max iterations reached, forcing complete",
			"iteration", input.Iteration,
			"max_iterations", input.MaxIterations,
		)
	}

	// Log if guardrails overrode LLM decision
	// 记录护栏是否覆盖了 LLM 的决策
	if originalShouldContinue != result.ShouldContinue {
		logger.Info("Guardrail override applied",
			"llm_decision", originalShouldContinue,
			"final_decision", result.ShouldContinue,
			"original_reasoning", truncateStr(originalReasoning, 100),
		)
	}

	logger.Info("EvaluateCoverage: complete",
		"overall_coverage", result.OverallCoverage,
		"critical_gaps", len(result.CriticalGaps),
		"should_continue", result.ShouldContinue,
		"recommended_action", result.RecommendedAction,
	)

	return result, nil
}

// buildCoverageEvaluationPrompt creates the system prompt for coverage evaluation
// buildCoverageEvaluationPrompt 生成 coverage 评估用的 system prompt
func buildCoverageEvaluationPrompt(input CoverageEvaluationInput) string {
	var sb strings.Builder

	sb.WriteString(`You are a research coverage evaluator. Your task is to assess how well the current
research covers the original query and identify any gaps.

## Your Goals:
1. Evaluate overall research coverage (0.0-1.0)
2. Assess coverage per research dimension if provided
3. Identify critical gaps that MUST be filled
4. Identify optional gaps that would improve quality
5. Recommend whether to continue, complete, or pivot

## CRITICAL: Distinguishing Real Coverage from Acknowledged Gaps

**Real coverage** means ACTUAL SUBSTANTIVE INFORMATION was found and presented:
- Specific facts, figures, dates, names
- Verified claims with supporting evidence
- Concrete details about the target entity

**NOT real coverage** (these should be counted as GAPS):
- Statements like "we could not find information about X"
- "No data available for Y"
- "This remains unverified/unknown"
- Using competitor/industry information as a substitute
- Generic market context without target-specific data

IMPORTANT: If the synthesis says "we don't know X about [target], but here's what competitors do" -
that is a GAP for [target], not coverage. Do NOT count proxy/substitute information as coverage.

## Evaluation Criteria:
- CRITICAL gap: Primary entity information missing (founding date, products, team, financials)
- IMPORTANT gap: Missing context that significantly improves understanding
- MINOR gap: Nice-to-have information for completeness

## Decision Logic:
- coverage >= 0.85 + no critical gaps + actual substantive info → recommend "complete"
- If synthesis is mostly "we don't know" statements → coverage should be LOW (<0.4)
- If target entity has < 3 verifiable facts → critical gaps exist → recommend "continue"
- coverage >= 0.6 + critical gaps exist + iterations left → recommend "continue"
- coverage < 0.6 + many gaps → recommend "continue"
- max iterations reached → recommend "complete" regardless

`)

	fmt.Fprintf(&sb, "Current iteration: %d of %d\n\n", input.Iteration, input.MaxIterations)

	sb.WriteString(`## Response Format:
Return a JSON object:
{
  "overall_coverage": 0.75,
  "dimension_coverage": {"dimension1": 0.8, "dimension2": 0.6},
  "critical_gaps": [
    {"area": "...", "importance": "critical", "questions": ["..."], "source_types": ["official", "news"]}
  ],
  "optional_gaps": [
    {"area": "...", "importance": "minor", "questions": ["..."], "source_types": ["aggregator"]}
  ],
  "recommended_action": "continue",
  "confidence_level": "medium",
  "should_continue": true,
  "reasoning": "..."
}
`)

	return sb.String()
}

// buildCoverageEvaluationContent builds user content for coverage evaluation
// buildCoverageEvaluationContent 生成 coverage 评估用的 user content
func buildCoverageEvaluationContent(input CoverageEvaluationInput) string {
	var sb strings.Builder

	fmt.Fprintf(&sb, "## Original Query:\n%s\n\n", input.Query)

	if len(input.ResearchDimensions) > 0 {
		sb.WriteString("## Expected Research Dimensions:\n")
		for _, dim := range input.ResearchDimensions {
			fmt.Fprintf(&sb, "- **%s** (priority: %s)\n", dim.Dimension, dim.Priority)
			for _, q := range dim.Questions {
				fmt.Fprintf(&sb, "  - %s\n", q)
			}
		}
		sb.WriteString("\n")
	}

	sb.WriteString("## Current Coverage:\n")
	if len(input.CoveredAreas) > 0 {
		for _, area := range input.CoveredAreas {
			fmt.Fprintf(&sb, "- %s\n", area)
		}
	} else {
		sb.WriteString("(No areas explicitly covered yet)\n")
	}
	sb.WriteString("\n")

	if len(input.KeyFindings) > 0 {
		sb.WriteString("## Key Findings So Far:\n")
		for _, finding := range input.KeyFindings {
			fmt.Fprintf(&sb, "- %s\n", finding)
		}
		sb.WriteString("\n")
	}

	if input.CurrentSynthesis != "" {
		synthesis := input.CurrentSynthesis
		if len(synthesis) > 2000 {
			synthesis = synthesis[:2000] + "...[truncated]"
		}
		fmt.Fprintf(&sb, "## Current Synthesis:\n%s\n", synthesis)
	}

	return sb.String()
}

// parseCoverageEvaluationResponse parses the LLM response
// parseCoverageEvaluationResponse 解析 LLM 的响应
func parseCoverageEvaluationResponse(response string, result *CoverageEvaluationResult) error {
	// Find JSON in response
	// 在响应中定位 JSON
	start := strings.Index(response, "{")
	end := strings.LastIndex(response, "}")

	if start == -1 || end == -1 || end <= start {
		return fmt.Errorf("no JSON object found in response")
	}

	jsonStr := response[start : end+1]

	var parsed struct {
		OverallCoverage   float64            `json:"overall_coverage"`
		DimensionCoverage map[string]float64 `json:"dimension_coverage"`
		CriticalGaps      []CoverageGap      `json:"critical_gaps"`
		OptionalGaps      []CoverageGap      `json:"optional_gaps"`
		RecommendedAction string             `json:"recommended_action"`
		ConfidenceLevel   string             `json:"confidence_level"`
		ShouldContinue    bool               `json:"should_continue"`
		Reasoning         string             `json:"reasoning"`
	}

	if err := json.Unmarshal([]byte(jsonStr), &parsed); err != nil {
		return fmt.Errorf("failed to parse JSON: %w", err)
	}

	result.OverallCoverage = parsed.OverallCoverage
	result.DimensionCoverage = parsed.DimensionCoverage
	result.CriticalGaps = parsed.CriticalGaps
	result.OptionalGaps = parsed.OptionalGaps
	result.RecommendedAction = parsed.RecommendedAction
	result.ConfidenceLevel = parsed.ConfidenceLevel
	result.ShouldContinue = parsed.ShouldContinue
	result.Reasoning = parsed.Reasoning

	return nil
}
