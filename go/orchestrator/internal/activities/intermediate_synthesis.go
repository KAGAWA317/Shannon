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

// IntermediateSynthesisInput is the input for intermediate synthesis between iterations
// IntermediateSynthesisInput 是迭代之间做 intermediate synthesis 的输入。
type IntermediateSynthesisInput struct {
	Query             string                   `json:"query"`
	Iteration         int                      `json:"iteration"`
	MaxIterations     int                      `json:"max_iterations"`
	AgentResults      []AgentExecutionResult   `json:"agent_results"`
	PreviousSynthesis string                   `json:"previous_synthesis,omitempty"` // From prior iteration 注：来自上一轮迭代
	CoverageGaps      []string                 `json:"coverage_gaps,omitempty"`       // Gaps identified so far 注：目前已识别的缺口
	Context           map[string]any   `json:"context,omitempty"`
	ParentWorkflowID  string                   `json:"parent_workflow_id,omitempty"`
}

// IntermediateSynthesisResult is the result of intermediate synthesis
// IntermediateSynthesisResult 是 intermediate synthesis 的结果。
type IntermediateSynthesisResult struct {
	Synthesis         string   `json:"synthesis"`           // Combined understanding so far 注：目前的综合理解
	KeyFindings       []string `json:"key_findings"`        // Extracted key findings 注：抽取出的关键发现
	CoverageAreas     []string `json:"coverage_areas"`      // Areas covered so far 注：目前覆盖的领域
	ConfidenceScore   float64  `json:"confidence_score"`    // 0.0-1.0 confidence in completeness 注：完整性置信度，取值 0.0-1.0
	NeedsMoreResearch bool     `json:"needs_more_research"` // Whether another iteration is needed 注：是否需要再进行一轮迭代
	SuggestedFocus    []string `json:"suggested_focus"`     // Suggested areas for next iteration 注：建议下一轮迭代关注的领域
	TokensUsed        int      `json:"tokens_used"`
	ModelUsed         string   `json:"model_used"`
	Provider          string   `json:"provider"`
	InputTokens       int      `json:"input_tokens"`
	OutputTokens      int      `json:"output_tokens"`
}

// IntermediateSynthesis combines partial results between research iterations
// IntermediateSynthesis 在 research iteration 之间合并阶段性结果。
func (a *Activities) IntermediateSynthesis(ctx context.Context, input IntermediateSynthesisInput) (*IntermediateSynthesisResult, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("IntermediateSynthesis: starting",
		"query", truncateStr(input.Query, 100),
		"iteration", input.Iteration,
		"agent_results", len(input.AgentResults),
		"has_previous", input.PreviousSynthesis != "",
	)

	// Build system prompt for intermediate synthesis
	// 为 intermediate synthesis 构建 system prompt。
	systemPrompt := buildIntermediateSynthesisPrompt(input)
	userContent := buildAgentResultsContent(input)

	// Call LLM service
	// 调用 LLM service。
	llmServiceURL := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	url := fmt.Sprintf("%s/agent/query", llmServiceURL)

	reqBody := map[string]any{
		"query":       userContent,
		"max_tokens":  8192, // Extended for comprehensive intermediate synthesis 注：加大到 8192，以容纳完整的 intermediate synthesis。
		"temperature": 0.3,
		"agent_id":    "intermediate_synthesis",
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
	req.Header.Set("X-Agent-ID", "intermediate_synthesis")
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
	// 解析响应。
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

	result := &IntermediateSynthesisResult{
		TokensUsed:   llmResp.TokensUsed,
		ModelUsed:    llmResp.ModelUsed,
		Provider:     llmResp.Provider,
		InputTokens:  llmResp.Metadata.InputTokens,
		OutputTokens: llmResp.Metadata.OutputTokens,
	}

	// Try to parse structured response
	// 尝试解析结构化响应。
	if err := parseIntermediateSynthesisResponse(llmResp.Response, result); err != nil {
		logger.Warn("IntermediateSynthesis: failed to parse structured response, using raw",
			"error", err,
		)
		result.Synthesis = llmResp.Response
		result.ConfidenceScore = 0.5
		// [SG2:go6.interm.parse-fallback] 模型没按 JSON 回答时这里不报错：原文直接当综合文本、置信度固定 0.5、是否继续按当前轮次是否小于上限推，让迭代循环不因一次格式错误中断。
		// 解析成功时综合文本、关键发现、覆盖领域、置信度、是否继续、建议聚焦一起回填；0.5 是拍的，所以提前退出的判据不能只看它，还要看覆盖评估。
		result.NeedsMoreResearch = input.Iteration < input.MaxIterations
	}

	logger.Info("IntermediateSynthesis: complete",
		"confidence", result.ConfidenceScore,
		"needs_more_research", result.NeedsMoreResearch,
		"key_findings", len(result.KeyFindings),
		"coverage_areas", len(result.CoverageAreas),
	)

	return result, nil
}

// buildIntermediateSynthesisPrompt creates the system prompt for intermediate synthesis
// buildIntermediateSynthesisPrompt 创建 intermediate synthesis 的 system prompt。
func buildIntermediateSynthesisPrompt(input IntermediateSynthesisInput) string {
	var sb strings.Builder

	sb.WriteString(`You are a research synthesis assistant. Your task is to combine partial research results
into a coherent intermediate synthesis.

## Your Goals:
1. Combine findings from multiple research agents into a unified understanding
2. Identify key findings and confidence levels
3. Assess coverage - what areas have been well-researched vs gaps
4. Determine if more research iterations are needed

## Iteration Context:
`)
	// [SG2:go6.interm.prompt-tail] 这一段到文件末尾只决定模型输出什么格式、每个 agent 的回答截多长：单条回答截到一万字符，超出部分直接丢，所以超长回答在中间综合里会被腰斩。
	// 它不改变循环结构，格式对不对只影响解析成功率；跳过这段不影响理解迭代怎么继续，但要记住截断发生在拼提示词的时候，不是模型自己省略。
	fmt.Fprintf(&sb, "- Current iteration: %d of %d\n", input.Iteration, input.MaxIterations)

	if input.PreviousSynthesis != "" {
		sb.WriteString("- Building on previous synthesis (provided below)\n")
	} else {
		sb.WriteString("- First iteration - establishing baseline understanding\n")
	}

	if len(input.CoverageGaps) > 0 {
		fmt.Fprintf(&sb, "- Known gaps to address: %s\n", strings.Join(input.CoverageGaps, ", "))
	}

	sb.WriteString(`
## Response Format:
Return a JSON object with these fields:
{
  "synthesis": "Combined understanding so far...",
  "key_findings": ["Finding 1", "Finding 2", ...],
  "coverage_areas": ["Area 1", "Area 2", ...],
  "confidence_score": 0.7,
  "needs_more_research": true,
  "suggested_focus": ["Gap 1 to explore", "Gap 2 to explore"]
}

## Guidelines:
- confidence_score: 0.0-1.0, set to 0.8+ if you have comprehensive coverage
- needs_more_research: false if confidence >= 0.8 or if max iterations reached
- suggested_focus: only if needs_more_research is true
- Be concise but thorough in the synthesis
`)

	return sb.String()
}

// buildAgentResultsContent builds the user content from agent results
// buildAgentResultsContent 由 agent 结果构建 user content。
func buildAgentResultsContent(input IntermediateSynthesisInput) string {
	var sb strings.Builder

	fmt.Fprintf(&sb, "## Original Query:\n%s\n\n", input.Query)

	if input.PreviousSynthesis != "" {
		fmt.Fprintf(&sb, "## Previous Synthesis:\n%s\n\n", input.PreviousSynthesis)
	}

	sb.WriteString("## New Agent Results:\n\n")
	for i, result := range input.AgentResults {
		fmt.Fprintf(&sb, "### Agent %d (%s):\n", i+1, result.AgentID)
		if result.Success {
			response := result.Response
			if len(response) > 10000 {
				response = response[:10000] + "...[truncated]"
			}
			sb.WriteString(response)
		} else {
			fmt.Fprintf(&sb, "(Failed: %s)", result.Error)
		}
		sb.WriteString("\n\n---\n\n")
	}

	return sb.String()
}

// parseIntermediateSynthesisResponse parses the LLM response into structured result
// parseIntermediateSynthesisResponse 把 LLM 响应解析为结构化结果。
func parseIntermediateSynthesisResponse(response string, result *IntermediateSynthesisResult) error {
	start := strings.Index(response, "{")
	end := strings.LastIndex(response, "}")

	if start == -1 || end == -1 || end <= start {
		return fmt.Errorf("no JSON object found in response")
	}

	jsonStr := response[start : end+1]

	var parsed struct {
		Synthesis         string   `json:"synthesis"`
		KeyFindings       []string `json:"key_findings"`
		CoverageAreas     []string `json:"coverage_areas"`
		ConfidenceScore   float64  `json:"confidence_score"`
		NeedsMoreResearch bool     `json:"needs_more_research"`
		SuggestedFocus    []string `json:"suggested_focus"`
	}

	if err := json.Unmarshal([]byte(jsonStr), &parsed); err != nil {
		return fmt.Errorf("failed to parse JSON: %w", err)
	}

	result.Synthesis = parsed.Synthesis
	result.KeyFindings = parsed.KeyFindings
	result.CoverageAreas = parsed.CoverageAreas
	result.ConfidenceScore = parsed.ConfidenceScore
	result.NeedsMoreResearch = parsed.NeedsMoreResearch
	result.SuggestedFocus = parsed.SuggestedFocus

	return nil
}

// truncateStr truncates a string to maxLen
// truncateStr 把字符串截断到 maxLen。
func truncateStr(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}
