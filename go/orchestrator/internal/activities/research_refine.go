package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/interceptors"
	ometrics "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
	"go.uber.org/zap"
)

var (
	urlRegex    = regexp.MustCompile(`https?://[^\s]+`)
	wwwRegex    = regexp.MustCompile(`www\.[^\s]+`)
	domainRegex = regexp.MustCompile(`(?i)\b(?:[a-z0-9][-a-z0-9]*\.)+[a-z]{2,}\b`)
)

// RefineResearchQueryInput is the input for refining vague research queries
// RefineResearchQueryInput 是精炼模糊 research query 的输入
type RefineResearchQueryInput struct {
	Query   string         `json:"query"`
	Context map[string]any `json:"context"`
}

// ResearchDimension represents a structured research area with source guidance
// ResearchDimension 表示一个带来源指引的结构化研究领域
type ResearchDimension struct {
	Dimension   string   `json:"dimension"`    // Name of the research dimension (e.g., "Entity Identity") 注：维度名称（如 "Entity Identity"）
	Questions   []string `json:"questions"`    // Specific questions to answer 注：需要回答的具体问题
	SourceTypes []string `json:"source_types"` // Recommended source types (official, aggregator, news, academic) 注：推荐来源类型（official、aggregator、news、academic）
	Priority    string   `json:"priority"`     // high, medium, low 注：high、medium、low
}

// RefineResearchQueryResult contains the expanded research scope
// RefineResearchQueryResult 包含扩展后的研究范围
type RefineResearchQueryResult struct {
	OriginalQuery    string   `json:"original_query"`
	RefinedQuery     string   `json:"refined_query"`
	ResearchAreas    []string `json:"research_areas"`
	Rationale        string   `json:"rationale"`
	TokensUsed       int      `json:"tokens_used"`
	ModelUsed        string   `json:"model_used,omitempty"`
	Provider         string   `json:"provider,omitempty"`
	DetectedLanguage string   `json:"detected_language,omitempty"` // Language detected from query 注：从 query 检测到的语言
	// Entity disambiguation and search guidance
	// 实体消歧与搜索指引
	CanonicalName       string   `json:"canonical_name,omitempty"`
	ExactQueries        []string `json:"exact_queries,omitempty"`
	OfficialDomains     []string `json:"official_domains,omitempty"`
	DisambiguationTerms []string `json:"disambiguation_terms,omitempty"`
	// Deep Research 2.0: Dynamic dimension generation
	// Deep Research 2.0：动态生成维度
	QueryType            string              `json:"query_type,omitempty"`             // company, industry, scientific, comparative, exploratory 注：company、industry、scientific、comparative、exploratory
	ResearchDimensions   []ResearchDimension `json:"research_dimensions,omitempty"`    // Structured dimensions with source guidance 注：带来源指引的结构化维度
	LocalizationNeeded   bool                `json:"localization_needed,omitempty"`    // Whether to search in local languages 注：是否需要按本地语言检索
	TargetLanguages      []string            `json:"target_languages,omitempty"`       // Languages to search (e.g., ["en", "zh", "ja"]) 注：要检索的语言（如 ["en", "zh", "ja"]）
	LocalizedNames       map[string][]string `json:"localized_names,omitempty"`        // Entity names in local languages 注：实体在各语言下的名称
	PrefetchSubpageLimit int                 `json:"prefetch_subpage_limit,omitempty"` // Recommended subpages per domain (5-20, default 15) 注：每个 domain 建议抓取的子页数（5-20，默认 15）。

	// HITL: User intent from confirmed_plan (populated only when confirmed_plan exists)
	// HITL：来自 confirmed_plan 的用户意图，仅在 confirmed_plan 存在时填充。
	PriorityFocus   []string    `json:"priority_focus,omitempty"`    // Areas user wants deep research 注：用户希望深挖的领域
	SecondaryFocus  []string    `json:"secondary_focus,omitempty"`   // Areas for adequate coverage 注：需要适度覆盖的领域
	SkipAreas       []string    `json:"skip_areas,omitempty"`        // Areas user explicitly excluded 注：用户明确排除的领域
	UserIntent      *UserIntent `json:"user_intent,omitempty"`       // Structured user intent 注：结构化的用户意图
	HITLParseFailed bool        `json:"hitl_parse_failed,omitempty"` // True if HITL plan parsing failed (degraded mode) 注：HITL plan 解析失败（降级模式）时为 true。
}

// UserIntent captures the user's research purpose and preferences
// UserIntent 记录用户的研究目的与偏好
type UserIntent struct {
	Purpose          string   `json:"purpose,omitempty"`           // learning, investment, interview_prep, etc. 注：learning、investment、interview_prep 等
	Depth            string   `json:"depth,omitempty"`             // beginner, intermediate, expert 注：beginner、intermediate、expert
	SourcePreference []string `json:"source_preference,omitempty"` // preferred source types 注：偏好的来源类型
}

// RefineResearchQuery expands vague queries into structured research plans
// This is called before decomposition in ResearchWorkflow to clarify scope.
// 把模糊 query 扩展为结构化 research plan；在 ResearchWorkflow 中先于 decomposition 调用，用于厘清研究范围。
func (a *Activities) RefineResearchQuery(ctx context.Context, in RefineResearchQueryInput) (*RefineResearchQueryResult, error) {
	logger := activity.GetLogger(ctx)

	// HITL mode: if confirmed_plan exists, parse it into structured output
	// HITL 模式：若存在 confirmed_plan，直接解析为结构化输出，跳过常规 refinement。
	if confirmedPlan, ok := in.Context["confirmed_plan"].(string); ok && confirmedPlan != "" {
		logger.Info("RefineResearchQuery: HITL mode - parsing confirmed_plan",
			"plan_length", len(confirmedPlan),
		)
		return a.refineWithHITL(ctx, in, confirmedPlan)
	}

	// Normal mode: existing logic unchanged
	// 常规模式：沿用原有逻辑不变
	base := os.Getenv("LLM_SERVICE_URL")
	if base == "" {
		base = "http://llm-service:8000"
	}
	url := fmt.Sprintf("%s/agent/query", base)

	// Build prompt for query refinement with dynamic dimension generation
	// 构建 query refinement prompt，含动态维度生成要求
	refinementPrompt := fmt.Sprintf(`You are a research query expansion expert.

IMPORTANT: This is the PLANNING stage only. Plan first; do NOT start writing the final report or conducting searches. Return ONLY a structured plan.

Your task is to take a vague or broad query and expand it into a comprehensive research plan with structured dimensions.

Original query: %s

## Step 1: Classify the Query Type
Determine which category best fits:
- "source_summary": Summarize/explain a specific provided source (URL/document/pasted text). The primary goal is understanding that source, even for deep and comprehensive analysis. Preserve any user-provided URL(s) verbatim in refined_query. Only choose broader research types if explicitly requested.
- "documentation": How to use an API/SDK/framework or interpret technical documentation/specs. Preserve any user-provided URL(s) verbatim in refined_query. Prioritize official docs/specs/examples and troubleshooting.
- "company": Analysis of a specific organization (business, startup, corporation)
- "industry": Analysis of a market sector or industry trends
- "scientific": Scientific topic, technology, or research question
- "comparative": Comparison between entities (products, companies, technologies)
- "exploratory": Open-ended exploration of a topic or concept

### Entity Recognition Rules (CRITICAL)
When classifying queries, pay special attention to these cases:
1. **Capitalized words as company names**: If a query contains a capitalized English word that could be a company/product name, treat it as a potential entity even if it's also a common English word (e.g., "Apple", "Meta", "Snap", "Block", "Unity", "Zoom", "Slack", "Box")
2. **Company research patterns**: Queries like "调研[X]这个公司", "research [X] company", "[X]について調査" where [X] is a proper noun indicate company research, even if [X] is an unusual name
3. **Prefer "company" over "industry"**: When a specific name is mentioned alongside company-related terms (公司, company, Inc, Corp, スタートアップ), prefer query_type="company" over "industry"

Examples (GOOD vs BAD):
| Query | ✅ GOOD | ❌ BAD |
|-------|---------|--------|
| "Research Snap's social media strategy" | query_type="company", canonical_name="Snap" | query_type="industry", canonical_name="Social Media" |
| "Analyze Block's payment business" | query_type="company", canonical_name="Block" | query_type="industry", canonical_name="Payment Industry" |
| "研究一下Zoom这家公司" | query_type="company", canonical_name="Zoom" | query_type="industry", canonical_name="Video Conferencing" |
| "调研Unity的游戏引擎业务" | query_type="company", canonical_name="Unity" | query_type="scientific", canonical_name="Game Engines" |
| "Slackについて調査して" | query_type="company", canonical_name="Slack" | query_type="industry", canonical_name="Enterprise Communication" |
| "Metaのメタバース戦略を分析" | query_type="company", canonical_name="Meta" | query_type="exploratory", canonical_name="Metaverse" |

## Step 2: Generate Research Dimensions
Based on the query type, create 4-7 research dimensions. Each dimension should have:
- A clear name
- 2-4 specific questions to answer
- Recommended source types: "official" (company sites, .gov, .edu), "aggregator" (crunchbase, wikipedia), "news" (recent articles), "academic" (papers, journals), "local_cn", "local_jp"
- Priority: "high", "medium", or "low"

### Dimension Templates by Query Type:

**Source Summary (URL/document analysis):**
- Source Overview (official, news) - what the source is, scope, key context
- Key Takeaways (official) - the main points and conclusions
- Technical Details (official, academic) - mechanisms, implementation details, definitions
- Evidence & Claims (official, news, academic) - what is asserted and how it is supported
- Implications & Open Questions (academic, news) - limitations, risks, future work

**Documentation / How-To:**
- Quickstart & Setup (official) - prerequisites, installation, first steps
- Core Concepts & APIs (official) - key abstractions, endpoints, parameters
- Examples & Recipes (official) - minimal and production-ready usage patterns
- Configuration & Limits (official) - quotas, rate limits, security settings
- Troubleshooting (official, news) - common errors and resolutions

**Company Research:**
- Entity Identity (official, aggregator) - founding, leadership, location
- Business Model (official, news) - products, services, revenue model
- Market Position (aggregator, news) - competitors, market share
- Financial Performance (aggregator, news) - funding, revenue, growth
- Leadership & Team (official, aggregator, news) - founders, executives
- Recent Developments (news) - announcements, partnerships, launches

**Industry Research:**
- Industry Definition (aggregator, academic) - scope, segments
- Market Size & Growth (aggregator, news) - TAM, growth rates
- Key Players (aggregator, news) - major companies, market share
- Technology Trends (news, academic) - innovations, disruptions
- Challenges & Risks (news, academic) - barriers, regulatory

**Scientific Research:**
- Background & Context (academic, aggregator) - history, fundamentals
- Current State (academic, news) - latest findings, breakthroughs
- Key Researchers (academic, official) - leading labs, experts
- Applications (news, official) - practical uses, commercialization
- Open Questions (academic) - unsolved problems, future directions

**Comparative Research:**
- Entity Profiles (official, aggregator) - individual summaries
- Comparison Criteria (aggregator, news) - features, metrics
- Strengths & Weaknesses (news, aggregator) - pros/cons analysis
- Use Cases (news, official) - when to choose each

**Exploratory Research:**
- Core Concepts (aggregator, academic) - definitions, basics
- Historical Context (aggregator, academic) - evolution, milestones
- Current Landscape (news, aggregator) - state of affairs
- Expert Perspectives (news, academic) - opinions, debates
- Future Outlook (news, academic) - predictions, trends

## Step 3: Localization Assessment
CRITICAL: Set target_languages based on the ENTITY'S GEOGRAPHIC ORIGIN, NOT the query language.
- If researching a CHINESE company (headquartered/primarily operates in China), include "zh" in target_languages
- If researching a JAPANESE company, include "ja" in target_languages
- If researching a KOREAN company, include "ko" in target_languages
- If researching a GLOBAL/US/EU company, do NOT add regional languages even if query is in Chinese/Japanese

Examples (pay close attention):
- "研究一下 OpenAI" → target_languages: ["en"] (US company, query happens to be in Chinese)
- "Research ByteDance" → target_languages: ["en", "zh"] (Chinese company, query in English)
- "ソニーについて調べて" → target_languages: ["en", "ja"] (Japanese company)
- "帮我调研一下 Google" → target_languages: ["en"] (US company, NOT ["zh"])
- "Analyze Alibaba's business model" → target_languages: ["en", "zh"] (Chinese company)

Set the following fields:
- localization_needed: true (only if entity is from a non-English region)
- target_languages: based on COMPANY REGION, always include "en", add regional code only if company is from that region
- localized_names: entity names in those languages


## Step 4: Domain Discovery (ONLY for company/entity research)
Only if query_type is "company" (or "comparative" where at least one entity is a company), identify ALL relevant domains including:
- Corporate domains (company name variations: acme.com, acme.co, acme.io, acme.ai)
- Product/brand domains (if company operates products under different names)
- Regional domains with local TLDs:
  - Global: .com, .co, .io, .ai
  - Japan: .jp, .co.jp (include BOTH)
  - China: .cn, .com.cn (include BOTH)
- Service-specific domains (e.g., app.acme.com, platform.acme.com)

Example: A company "Acme Corp" might operate a product called "AcmeCloud" with domains:
- acme.com, acmecorp.com, acme.ai (corporate)
- acmecloud.com, acmecloud.jp, acmecloud.co.jp, acmecloud.cn, acmecloud.com.cn (product brand sites)

## Step 4.5: Prefetch Depth Recommendation (ONLY for company research)
Recommend base subpage limit based on entity's website richness:
- Companies with many products/services/regions: 18-20 (content-rich sites)
- Standard companies: 15 (default)
- Small startups with simple websites: 10-12
Note: This is a BASE limit. The system will dynamically adjust per domain:
- Primary/official domains matching query focus: base limit or higher
- Secondary domains (products not directly queried): base - 5 (min 8)
Output as "prefetch_subpage_limit" (integer, range 10-20).

## Output Format (JSON only, no prose):
{
  "refined_query": "...",
  "research_areas": ["...", "..."],
  "rationale": "...",
  "query_type": "source_summary|documentation|company|industry|scientific|comparative|exploratory",
  "research_dimensions": [
    {
      "dimension": "Entity Identity",
      "questions": ["What is the official name?", "When was it founded?", "Who are the founders?"],
      "source_types": ["official", "aggregator"],
      "priority": "high"
    }
  ],
  "canonical_name": "...",
  "exact_queries": ["\"Acme Analytics\"", "\"Acme Analytics Inc.\""],
  "official_domains": ["acme.com", "acme.ai", "acme-product.jp", "acme-product.co.jp", "acme-product.cn"],
  "disambiguation_terms": ["software analytics", "Japan"],
  "localization_needed": false,
  "target_languages": ["en"],
  "localized_names": {},
  "prefetch_subpage_limit": 15
}

For time-sensitive topics (leadership, funding, market data, recent news), include the current year in search queries:
- Good: "OpenAI leadership [current year]", "ByteDance funding round [current year]"
- Avoid: Generic queries like "OpenAI leadership" which may return outdated results
This ensures searches prioritize recent information.

Constraints:
- Do NOT include citations or source excerpts.
- Do NOT invent or fabricate URLs. If the original query includes a URL, you MUST preserve it verbatim in refined_query (do not remove it).
- Output JSON ONLY; no prose before/after.
- PRESERVE exact entity strings (do not split/normalize).
- Provide disambiguation terms to avoid entity mix-ups.`, in.Query)

	// Prepare request body. Role should be passed via context, not top-level.
	// role 必须经 context 传入，不能放在顶层字段。
	ctxMap := in.Context
	if ctxMap == nil {
		ctxMap = map[string]any{}
	}
	ctxMap["role"] = "research_refiner"
	// Request JSON-structured output when provider supports it; non-supporting providers will ignore
	// request JSON 结构化输出：支持该能力的 provider 生效，不支持的会直接忽略。
	ctxMap["response_format"] = map[string]any{"type": "json_object"}

	reqBody := map[string]any{
		"query":      refinementPrompt,
		"context":    ctxMap,
		"max_tokens": 8192, // Refinement produces structured JSON output; 4096 default can truncate 注：refinement 输出结构化 JSON，默认 4096 会截断，故加大到 8192。
	}

	body, err := json.Marshal(reqBody)
	if err != nil {
		ometrics.RefinementErrors.Inc()
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	// HTTP client with workflow interceptor for tracing
	// 带 workflow interceptor 的 HTTP client，用于 tracing。
	client := &http.Client{
		Timeout:   300 * time.Second,
		Transport: interceptors.NewWorkflowHTTPRoundTripper(nil),
	}

	start := time.Now()

	// Retry logic for transient failures (immediate retries, no backoff to avoid workflow non-determinism)
	// Note: Backoff delays should be handled at workflow level via RetryPolicy instead
	// 瞬时失败立即 retry、不做 backoff，避免 workflow 非确定性；backoff 交由 workflow 层的 RetryPolicy 处理。
	maxRetries := 3
	var resp *http.Response

	for attempt := 0; attempt <= maxRetries; attempt++ {
		// Create request for each attempt (body needs to be reset)
		// 每次 attempt 都重建 request（body 需重置）。
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			ometrics.RefinementErrors.Inc()
			return nil, fmt.Errorf("failed to create request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err = client.Do(req)
		if err != nil {
			logger.Warn("LLM service call failed",
				"attempt", attempt+1,
				"max_attempts", maxRetries+1,
				"error", err.Error(),
			)

			// Immediate retry for transient errors
			// 瞬时错误立即重试
			if attempt < maxRetries {
				continue
			}
			// Final attempt failed
			// 最后一次尝试仍失败
			ometrics.RefinementErrors.Inc()
			return nil, fmt.Errorf("failed to call LLM service after %d attempts: %w", maxRetries+1, err)
		}

		// Check status code
		// 检查状态码
		if resp.StatusCode >= 500 {
			// Server error - retry
			// 服务端错误——重试
			resp.Body.Close()
			logger.Warn("LLM service returned server error",
				"attempt", attempt+1,
				"status_code", resp.StatusCode,
			)

			if attempt < maxRetries {
				continue
			}
			// Final attempt failed
			// 最后一次尝试仍失败
			ometrics.RefinementErrors.Inc()
			return nil, fmt.Errorf("LLM service returned status %d after %d attempts", resp.StatusCode, maxRetries+1)
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			// Client error (4xx) - don't retry
			// 4xx 客户端错误不 retry。
			resp.Body.Close()
			ometrics.RefinementErrors.Inc()
			return nil, fmt.Errorf("LLM service returned status %d", resp.StatusCode)
		}

		// Success
		// 成功
		logger.Info("LLM service call succeeded",
			"attempt", attempt+1,
		)
		break
	}
	defer resp.Body.Close()

	// Parse response
	// 解析 response
	var llmResp struct {
		Response   string `json:"response"`
		TokensUsed int    `json:"tokens_used"`
		ModelUsed  string `json:"model_used"`
		Provider   string `json:"provider"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&llmResp); err != nil {
		ometrics.RefinementErrors.Inc()
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	// Parse JSON from response (strip markdown fences if present)
	// 解析 response 中的 JSON，存在 markdown 代码围栏时先剥离。
	responseText := llmResp.Response
	responseText = strings.TrimSpace(responseText)
	if after, ok := strings.CutPrefix(responseText, "```json"); ok {
		responseText = after
		responseText = strings.TrimPrefix(responseText, "```")
		if idx := strings.LastIndex(responseText, "```"); idx != -1 {
			responseText = responseText[:idx]
		}
		responseText = strings.TrimSpace(responseText)
	} else if after, ok := strings.CutPrefix(responseText, "```"); ok {
		responseText = after
		if idx := strings.LastIndex(responseText, "```"); idx != -1 {
			responseText = responseText[:idx]
		}
		responseText = strings.TrimSpace(responseText)
	}

	var refinedData struct {
		RefinedQuery        string   `json:"refined_query"`
		ResearchAreas       []string `json:"research_areas"`
		Rationale           string   `json:"rationale"`
		CanonicalName       string   `json:"canonical_name"`
		ExactQueries        []string `json:"exact_queries"`
		OfficialDomains     []string `json:"official_domains"`
		DisambiguationTerms []string `json:"disambiguation_terms"`
		// Deep Research 2.0 fields
		// Deep Research 2.0 字段
		QueryType          string              `json:"query_type"`
		ResearchDimensions []ResearchDimension `json:"research_dimensions"`
		LocalizationNeeded bool                `json:"localization_needed"`
		TargetLanguages    []string            `json:"target_languages"`
		// Use interface{} to flexibly handle both map[string]string and map[string][]string
		// 用 interface{} 兼容 map[string]string 与 map[string][]string 两种返回形态。
		LocalizedNames any `json:"localized_names"`
	}
	if err := json.Unmarshal([]byte(responseText), &refinedData); err != nil {
		// If JSON parsing fails, fallback to using original query
		// JSON 解析失败则降级为原始 query，保证 workflow 不中断。
		a.logger.Warn("Failed to parse refinement JSON, using original query",
			zap.Error(err),
			zap.String("response", llmResp.Response),
		)
		return &RefineResearchQueryResult{
			OriginalQuery: in.Query,
			RefinedQuery:  in.Query,
			ResearchAreas: []string{in.Query},
			Rationale:     "Query refinement failed, using original query",
			TokensUsed:    llmResp.TokensUsed,
			ModelUsed:     llmResp.ModelUsed,
			Provider:      llmResp.Provider,
		}, nil
	}

	// Detect language from original query
	// 从原始 query 检测语言
	detectedLang := detectLanguage(in.Query)

	// Validate language detection quality
	// 校验语言检测质量
	langConfidence := validateLanguageDetection(in.Query, detectedLang, logger)
	if langConfidence < 0.5 {
		logger.Warn("Low confidence in language detection - results may be unreliable",
			"detected_language", detectedLang,
			"confidence", langConfidence,
			"query", truncateStr(in.Query, 100),
		)
	}

	// Convert LocalizedNames from interface{} to map[string][]string
	// LLM may return either map[string]string or map[string][]string
	// LLM 可能返回 map[string]string 或 map[string][]string，统一归一化为 map[string][]string。
	localizedNames := make(map[string][]string)
	if refinedData.LocalizedNames != nil {
		if rawMap, ok := refinedData.LocalizedNames.(map[string]any); ok {
			for lang, val := range rawMap {
				switch v := val.(type) {
				case string:
					// Single string: convert to single-element array
					// 单个字符串：转为单元素数组
					localizedNames[lang] = []string{v}
				case []any:
					// Array of values: convert to string array
					// 值数组：转为字符串数组
					strs := make([]string, 0, len(v))
					for _, elem := range v {
						if s, ok := elem.(string); ok {
							strs = append(strs, s)
						}
					}
					localizedNames[lang] = strs
				}
			}
		}
	}

	result := &RefineResearchQueryResult{
		OriginalQuery:       in.Query,
		RefinedQuery:        refinedData.RefinedQuery,
		ResearchAreas:       refinedData.ResearchAreas,
		Rationale:           refinedData.Rationale,
		TokensUsed:          llmResp.TokensUsed,
		ModelUsed:           llmResp.ModelUsed,
		Provider:            llmResp.Provider,
		DetectedLanguage:    detectedLang,
		CanonicalName:       refinedData.CanonicalName,
		ExactQueries:        refinedData.ExactQueries,
		OfficialDomains:     refinedData.OfficialDomains,
		DisambiguationTerms: refinedData.DisambiguationTerms,
		// Deep Research 2.0 fields
		// Deep Research 2.0 字段
		QueryType:          refinedData.QueryType,
		ResearchDimensions: refinedData.ResearchDimensions,
		LocalizationNeeded: refinedData.LocalizationNeeded,
		TargetLanguages:    refinedData.TargetLanguages,
		LocalizedNames:     localizedNames,
	}

	// Tiny fallback: if canonical_name is empty, derive from the first exact_queries entry (strip quotes)
	// 兜底：canonical_name 为空时取首个 exact_queries，并去掉外层引号。
	if result.CanonicalName == "" && len(result.ExactQueries) > 0 {
		candidate := result.ExactQueries[0]
		// Remove surrounding quotes if present (e.g., "\"Acme Analytics\"")
		// 存在外层引号时去掉（如 "\"Acme Analytics\""）
		for len(candidate) >= 2 {
			if (candidate[0] == '"' && candidate[len(candidate)-1] == '"') ||
				(candidate[0] == '\'' && candidate[len(candidate)-1] == '\'') {
				candidate = candidate[1 : len(candidate)-1]
				continue
			}
			break
		}
		if candidate != "" {
			result.CanonicalName = candidate
		}
	}

	// Record latency
	// 记录 latency
	ometrics.RefinementLatency.Observe(time.Since(start).Seconds())

	return result, nil
}

// removeURLs strips URLs/domains to reduce false English detections when the query contains links.
// 去掉 URL/domain，避免 query 中的链接导致语言检测误判为英文。
func removeURLs(text string) string {
	// [SG2:go6.refine.hitl-consumer] 人工确认真正生效只有这一处：context 里有非空 confirmed_plan 就整段跳过常规扩展，改走 refineWithHITL 让模型把确认文本、原始 query 与评审对话解析成 priority_focus、secondary_focus、skip_areas、user_intent 和结构化维度。
	// 综合活动里那处注入走不到——research.go 在分解后执行 delete(baseContext, "confirmed_plan")，所以确认只影响这一次扩展；解析失败不报错，RefinedQuery 退回原始 query、HITL 字段全空，只把 HITLParseFailed 置 true，workflow 不看这个标记就等于静默丢掉全部确认信息。
	// 研究范围的形状来自提示词而不是 Go 侧的表：模型先判 query_type（七类），再按类型生成 4 到 7 个维度、每个 2 到 4 个问题；代码里没有按类型分支的模板，维度缺失时用 focus 拼一句 "What are the key aspects of X?"、来源写死 official/news 或 aggregator/news，下游分不出保底维度与模型维度。
	// [SG2:go6.refine.query-type-prompt] 研究范围的形状来自这段提示词而不是 Go 侧的表：模型先判 query_type（source_summary、documentation、company、industry、scientific、comparative、exploratory 七类），再按类型生成 4 到 7 个维度、每个 2 到 4 个问题。
	// 代码里没有任何按类型分支的模板，分类只存在于提示词文本里，维度数与内容全由模型决定、Go 侧不校验；块里写的「五类」是旧版，当前列了七类。
	// 维度缺失时用 priority/secondary focus 现拼，每个领域只配一句 "What are the key aspects of X?"、来源写死 official/news 或 aggregator/news；下游只认字段，补的维度与模型给的无法区分。
	cleaned := urlRegex.ReplaceAllString(text, "")
	cleaned = wwwRegex.ReplaceAllString(cleaned, "")
	cleaned = domainRegex.ReplaceAllString(cleaned, "")
	return strings.TrimSpace(cleaned)
}

// detectLanguage performs simple heuristic language detection based on character ranges
// 基于字符区间做简单的启发式语言检测。
func detectLanguage(query string) string {
	if query == "" {
		return "English"
	}

	cleanedQuery := removeURLs(query)
	// If URL/domain stripping leaves any text, prefer it even if it's short (e.g. "总结https://...").
	// 剥离 URL 后仍有文本就用它，即使很短（如 "总结https://..."）。
	if strings.TrimSpace(cleanedQuery) != "" {
		query = cleanedQuery
	}

	// Count characters by Unicode range
	// 按 Unicode 区间统计字符数
	var cjk, cyrillic, arabic, latin int
	for _, r := range query {
		switch {
		case r >= 0x4E00 && r <= 0x9FFF: // CJK Unified Ideographs 注：CJK 统一表意字符
			cjk++
		case r >= 0x3040 && r <= 0x309F: // Hiragana 注：平假名
			cjk++
		case r >= 0x30A0 && r <= 0x30FF: // Katakana 注：片假名
			cjk++
		case r >= 0xAC00 && r <= 0xD7AF: // Hangul Syllables 注：谚文音节
			cjk++
		case r >= 0x0400 && r <= 0x04FF: // Cyrillic 注：西里尔字母
			cyrillic++
		case r >= 0x0600 && r <= 0x06FF: // Arabic 注：阿拉伯字母
			arabic++
		case (r >= 0x0041 && r <= 0x005A) || (r >= 0x0061 && r <= 0x007A): // Latin 注：拉丁字母
			latin++
		}
	}

	total := cjk + cyrillic + arabic + latin
	if total == 0 {
		return "English" // Default if no recognized characters 注：无可识别字符时的默认值
	}

	// Determine language based on character composition
	// 按字符构成判定语言
	cjkPercent := float64(cjk) / float64(total)
	if cjkPercent > 0.15 {
		// Distinguish Chinese/Japanese/Korean by character patterns
		// 依据字符特征区分中/日/韩
		var hanzi, hiragana, katakana, hangul int
		for _, r := range query {
			if r >= 0x4E00 && r <= 0x9FFF {
				hanzi++ // Pure CJK ideographs (shared by Chinese/Japanese) 注：纯 CJK 表意字符（中文/日文共用）。
			}
			if r >= 0x3040 && r <= 0x309F {
				hiragana++
			}
			if r >= 0x30A0 && r <= 0x30FF {
				katakana++
			}
			if r >= 0xAC00 && r <= 0xD7AF {
				hangul++
			}
		}
		if hangul > 0 {
			return "Korean"
		}
		japaneseKana := hiragana + katakana
		if japaneseKana > 0 {
			// Compare hanzi vs kana ratio: Chinese text may contain Japanese company names
			// 比较 hanzi 与 kana 比例：中文文本里可能夹着日文公司名。
			if hanzi > japaneseKana*2 {
				return "Chinese" // Hanzi dominant, likely Chinese with Japanese terms 注：hanzi 占优，判定为中文（夹带日文术语）。
			}
			return "Japanese"
		}
		return "Chinese"
	}

	cyrillicPercent := float64(cyrillic) / float64(total)
	if cyrillicPercent > 0.3 {
		return "Russian"
	}

	arabicPercent := float64(arabic) / float64(total)
	if arabicPercent > 0.3 {
		return "Arabic"
	}

	// Check for common non-English Latin script patterns
	// 检查常见的非英文拉丁字母特征
	lowerQuery := strings.ToLower(query)
	if strings.Contains(lowerQuery, "ñ") || strings.Contains(lowerQuery, "¿") || strings.Contains(lowerQuery, "¡") {
		return "Spanish"
	}
	if strings.Contains(lowerQuery, "ç") || strings.Contains(lowerQuery, "à") || strings.Contains(lowerQuery, "è") {
		return "French"
	}
	if strings.Contains(lowerQuery, "ä") || strings.Contains(lowerQuery, "ö") || strings.Contains(lowerQuery, "ü") || strings.Contains(lowerQuery, "ß") {
		return "German"
	}

	// Default to English for Latin scripts (most common for research queries)
	// Latin 字符默认按英文处理（research query 中最常见）。
	return "English"
}

// validateLanguageDetection returns a confidence score (0.0-1.0) for language detection
// and logs warnings if confidence is low
// validateLanguageDetection 返回语言检测的置信度（0.0-1.0），
// 置信度偏低时输出告警日志。
func validateLanguageDetection(query string, detectedLang string, logger log.Logger) float64 {
	if query == "" {
		return 0.0
	}

	cleanedQuery := removeURLs(query)
	if strings.TrimSpace(cleanedQuery) != "" {
		query = cleanedQuery
	}

	// Count characters by category
	// 按类别统计字符数
	var cjk, cyrillic, arabic, latin, other int
	for _, r := range query {
		switch {
		case r >= 0x4E00 && r <= 0x9FFF, r >= 0x3040 && r <= 0x309F, r >= 0x30A0 && r <= 0x30FF, r >= 0xAC00 && r <= 0xD7AF:
			cjk++
		case r >= 0x0400 && r <= 0x04FF:
			cyrillic++
		case r >= 0x0600 && r <= 0x06FF:
			arabic++
		case (r >= 0x0041 && r <= 0x005A) || (r >= 0x0061 && r <= 0x007A):
			latin++
		default:
			other++
		}
	}

	total := cjk + cyrillic + arabic + latin
	if total == 0 {
		logger.Warn("Language detection: no recognizable characters",
			"query_length", len(query),
			"detected", detectedLang,
		)
		return 0.3 // Low confidence for unusual input 注：输入异常时给低置信度。
	}

	// Calculate confidence based on character distribution
	// 按字符分布计算置信度
	var confidence float64
	switch detectedLang {
	case "Chinese", "Japanese", "Korean":
		cjkPercent := float64(cjk) / float64(total)
		confidence = cjkPercent
		if cjkPercent < 0.5 {
			logger.Warn("Language detection: low CJK percentage for CJK language",
				"detected", detectedLang,
				"cjk_percent", cjkPercent,
				"confidence", confidence,
			)
		}
	case "Russian":
		cyrillicPercent := float64(cyrillic) / float64(total)
		confidence = cyrillicPercent
		if cyrillicPercent < 0.5 {
			logger.Warn("Language detection: low Cyrillic percentage for Russian",
				"cyrillic_percent", cyrillicPercent,
				"confidence", confidence,
			)
		}
	case "Arabic":
		arabicPercent := float64(arabic) / float64(total)
		confidence = arabicPercent
		if arabicPercent < 0.5 {
			logger.Warn("Language detection: low Arabic percentage for Arabic",
				"arabic_percent", arabicPercent,
				"confidence", confidence,
			)
		}
	case "English", "Spanish", "French", "German":
		latinPercent := float64(latin) / float64(total)
		confidence = latinPercent
		// For Latin-script languages, we expect high Latin percentage
		// 拉丁字母语言预期 Latin 字符占比很高
		if latinPercent < 0.7 {
			logger.Warn("Language detection: low Latin percentage for Latin-script language",
				"detected", detectedLang,
				"latin_percent", latinPercent,
				"confidence", confidence,
			)
		}
	default:
		confidence = 0.5 // Medium confidence for unknown language 注：未知语言给中等置信度。
		logger.Warn("Language detection: unknown language detected",
			"detected", detectedLang,
		)
	}

	// Warn if too many "other" characters (numbers, punctuation, special chars)
	// "other" 字符（数字、标点、特殊符号）占比过高时告警并降权。
	if total > 0 && float64(other)/float64(total+other) > 0.5 {
		logger.Warn("Language detection: high proportion of non-linguistic characters",
			"other_percent", float64(other)/float64(total+other),
		)
		confidence *= 0.8 // Reduce confidence 注：降权
	}

	return confidence
}

// refineWithHITL parses a confirmed_plan from HITL review into structured output
// 把 HITL review 通过的 confirmed_plan 解析为结构化输出。
func (a *Activities) refineWithHITL(ctx context.Context, in RefineResearchQueryInput, confirmedPlan string) (*RefineResearchQueryResult, error) {
	logger := activity.GetLogger(ctx)

	base := os.Getenv("LLM_SERVICE_URL")
	if base == "" {
		base = "http://llm-service:8000"
	}
	url := fmt.Sprintf("%s/agent/query", base)

	// Build conversation context (if available)
	// 构建对话上下文（若有）
	var conversationText strings.Builder
	if convRaw, ok := in.Context["review_conversation"]; ok {
		if convSlice, ok := convRaw.([]any); ok {
			for _, r := range convSlice {
				if round, ok := r.(map[string]any); ok {
					role, _ := round["role"].(string)
					msg, _ := round["message"].(string)
					if role != "" && msg != "" {
						fmt.Fprintf(&conversationText, "[%s]: %s\n\n", role, msg)
					}
				}
			}
		}
	}

	// Build prompt for HITL plan parsing
	// 构建 HITL plan 解析用的 prompt
	conversationSection := ""
	if conversationText.String() != "" {
		conversationSection = fmt.Sprintf("\nReview conversation (for additional context):\n%s", conversationText.String())
	}

	hitlPrompt := fmt.Sprintf(`You are a research plan parser. Your task is to extract structured information from a user-approved research direction.

## Input
Original query: %s

Confirmed research plan (approved by user):
%s
%s

## Your Task
Parse the confirmed plan and extract:
1. **priority_focus**: Areas the user explicitly wants to research deeply (list)
2. **secondary_focus**: Areas mentioned but not prioritized, OR areas you infer would help the user's goal (list)
3. **skip_areas**: Areas the user explicitly wants to skip or exclude (list)
4. **user_intent**:
   - purpose: Why they need this research (learning, investment_analysis, interview_prep, competitive_analysis, decision_support, etc.)
   - depth: User's apparent expertise level (beginner, intermediate, expert)
   - source_preference: Types of sources they prefer (official_docs, technical_blogs, academic_papers, news, etc.)

## Rules
- Extract from the user's actual words; do not invent constraints
- If the user mentions to "skip" or "exclude" something, put it in skip_areas
- If the user emphasizes something as "important" or "focus on", put it in priority_focus
- For secondary_focus: include areas mentioned but not emphasized, AND infer 1-2 related areas that would help their goal
- Keep values as short keywords/phrases, not full sentences
- IMPORTANT: Use human-readable format for research_areas (e.g., "Macroeconomic Policy", "Geopolitical Risk"), NOT snake_case (e.g., "macroeconomic_policy")

## Also perform entity recognition (same as normal refinement):
- canonical_name: If discussing a specific entity (company, product, framework)
- official_domains: Known official websites
- query_type: company, industry, scientific, comparative, exploratory

## Response Format
Return ONLY a JSON object:
{
  "refined_query": "...",
  "research_areas": ["Macroeconomic Policy", "Geopolitical Risk", "Central Bank Behavior"],
  "rationale": "Brief explanation of how you interpreted the plan",
  "canonical_name": "Entity name if applicable",
  "official_domains": ["domain1.com"],
  "query_type": "company|industry|scientific|comparative|exploratory",
  "priority_focus": ["Federal Reserve policy", "Inflation expectations"],
  "secondary_focus": ["ETF capital flows"],
  "skip_areas": ["Mining technology details"],
  "user_intent": {
    "purpose": "learning",
    "depth": "expert",
    "source_preference": ["official_docs", "technical_blogs"]
  },
  "research_dimensions": [
    {
      "dimension": "Monetary Policy & Real Rates",
      "questions": ["Q1", "Q2"],
      "source_types": ["official", "news"],
      "priority": "high"
    }
  ]
}`, in.Query, confirmedPlan, conversationSection)

	reqBody := map[string]any{
		"query":       hitlPrompt,
		"max_tokens":  4096,
		"temperature": 0.3,
		"agent_id":    "research-refiner-hitl",
		"model_tier":  "small",
		"context": map[string]any{
			"system_prompt": "You are a precise JSON parser. Return ONLY valid JSON, no markdown fences, no explanation.",
		},
	}

	reqJSON, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal HITL refine request: %w", err)
	}

	client := &http.Client{
		Timeout:   60 * time.Second,
		Transport: interceptors.NewWorkflowHTTPRoundTripper(nil),
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(reqJSON))
	if err != nil {
		return nil, fmt.Errorf("failed to create HITL refine request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Agent-ID", "research-refiner-hitl")

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HITL refine LLM call failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HITL refine HTTP %d", resp.StatusCode)
	}

	var llmResp struct {
		Response string `json:"response"`
		Metadata struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"metadata"`
		TokensUsed int    `json:"tokens_used"`
		ModelUsed  string `json:"model_used"`
		Provider   string `json:"provider"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&llmResp); err != nil {
		return nil, fmt.Errorf("failed to decode HITL refine response: %w", err)
	}

	// Parse the JSON response
	// 解析 JSON response
	result := &RefineResearchQueryResult{
		OriginalQuery: in.Query,
		TokensUsed:    llmResp.TokensUsed,
		ModelUsed:     llmResp.ModelUsed,
		Provider:      llmResp.Provider,
	}

	// Extract JSON from response (may have markdown fences)
	// 从 response 中截取 JSON，容忍 markdown 代码围栏。
	jsonStr := llmResp.Response
	if start := strings.Index(jsonStr, "{"); start != -1 {
		if end := strings.LastIndex(jsonStr, "}"); end != -1 {
			jsonStr = jsonStr[start : end+1]
		}
	}

	var parsed struct {
		RefinedQuery       string              `json:"refined_query"`
		ResearchAreas      []string            `json:"research_areas"`
		Rationale          string              `json:"rationale"`
		CanonicalName      string              `json:"canonical_name"`
		OfficialDomains    []string            `json:"official_domains"`
		QueryType          string              `json:"query_type"`
		PriorityFocus      []string            `json:"priority_focus"`
		SecondaryFocus     []string            `json:"secondary_focus"`
		SkipAreas          []string            `json:"skip_areas"`
		UserIntent         *UserIntent         `json:"user_intent"`
		ResearchDimensions []ResearchDimension `json:"research_dimensions"`
	}

	if err := json.Unmarshal([]byte(jsonStr), &parsed); err != nil {
		logger.Error("Failed to parse HITL refine JSON, using degraded mode",
			"error", err,
			"response", truncateStr(llmResp.Response, 200),
		)
		// Degraded mode: use original query with empty HITL fields, mark as failed
		// 降级模式：退回原始 query，HITL 字段留空并标记解析失败。
		result.RefinedQuery = in.Query
		result.Rationale = "HITL parsing failed, using original query (degraded mode)"
		result.HITLParseFailed = true
		return result, nil
	}

	// Populate result
	// 填充 result
	result.RefinedQuery = parsed.RefinedQuery
	if result.RefinedQuery == "" {
		result.RefinedQuery = in.Query
	}
	result.ResearchAreas = parsed.ResearchAreas
	result.Rationale = parsed.Rationale
	result.CanonicalName = parsed.CanonicalName
	result.OfficialDomains = parsed.OfficialDomains
	result.QueryType = parsed.QueryType
	result.PriorityFocus = parsed.PriorityFocus
	result.SecondaryFocus = parsed.SecondaryFocus
	result.SkipAreas = parsed.SkipAreas
	result.UserIntent = parsed.UserIntent
	result.ResearchDimensions = parsed.ResearchDimensions

	// Generate research_dimensions from priority/secondary if not provided
	// 未提供 research_dimensions 时，用 priority/secondary focus 兜底生成。
	if len(result.ResearchDimensions) == 0 && (len(result.PriorityFocus) > 0 || len(result.SecondaryFocus) > 0) {
		for _, area := range result.PriorityFocus {
			result.ResearchDimensions = append(result.ResearchDimensions, ResearchDimension{
				Dimension:   area,
				Questions:   []string{fmt.Sprintf("What are the key aspects of %s?", area)},
				SourceTypes: []string{"official", "news"},
				Priority:    "high",
			})
		}
		for _, area := range result.SecondaryFocus {
			result.ResearchDimensions = append(result.ResearchDimensions, ResearchDimension{
				Dimension:   area,
				Questions:   []string{fmt.Sprintf("What is %s?", area)},
				SourceTypes: []string{"aggregator", "news"},
				Priority:    "medium",
			})
		}
	}

	logger.Info("RefineResearchQuery: HITL mode completed",
		"priority_focus", len(result.PriorityFocus),
		"secondary_focus", len(result.SecondaryFocus),
		"skip_areas", len(result.SkipAreas),
		"dimensions", len(result.ResearchDimensions),
	)

	return result, nil
}
