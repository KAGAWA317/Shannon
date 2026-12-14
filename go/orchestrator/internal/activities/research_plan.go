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
	"github.com/redis/go-redis/v9"
	"go.temporal.io/sdk/activity"
	"go.uber.org/zap"
)

// researchPlanLLMRequest is the HTTP request body for the LLM service
// researchPlanLLMRequest 是发给 LLM service 的 HTTP request body。
type researchPlanLLMRequest struct {
	Query        string         `json:"query"`
	Context      map[string]any `json:"context"`
	Conversation []ReviewRound  `json:"conversation"`
}

// researchPlanLLMResponse is the HTTP response from the LLM service
// researchPlanLLMResponse 是 LLM service 返回的 HTTP response。
type researchPlanLLMResponse struct {
	Message      string `json:"message"`
	Intent       string `json:"intent"`
	Round        int    `json:"round"`
	Model        string `json:"model"`
	Provider     string `json:"provider"`
	InputTokens  int    `json:"input_tokens"`
	OutputTokens int    `json:"output_tokens"`
}

// reviewRedisState is the state stored in Redis for the review conversation
// reviewRedisState 是 review session 存在 Redis 中的状态。
type reviewRedisState struct {
	WorkflowID    string         `json:"workflow_id"`
	Query         string         `json:"query"`
	Context       map[string]any `json:"context"`
	Status        string         `json:"status"`
	Round         int            `json:"round"`
	Version       int            `json:"version"`
	OwnerUserID   string         `json:"owner_user_id"`
	OwnerTenantID string         `json:"owner_tenant_id"`
	Rounds        []ReviewRound  `json:"rounds"`
	CurrentPlan   string         `json:"current_plan"`
	ResearchBrief string         `json:"research_brief,omitempty"`
}

// GenerateResearchPlan calls the LLM service to generate an initial research plan
// and initializes the Redis review state. This is a Temporal Activity.
// GenerateResearchPlan 调用 LLM service 生成初始 research plan，
// 并初始化 Redis 中的 review 状态；本函数是一个 Temporal Activity。
func GenerateResearchPlan(ctx context.Context, in ResearchPlanInput) (ResearchPlanResult, error) {
	logger := activity.GetLogger(ctx)

	// 1. Call LLM service
	// 1. 调用 LLM service。
	base := os.Getenv("LLM_SERVICE_URL")
	if base == "" {
		base = "http://llm-service:8000"
	}
	// [SG2:go6.researchplan.http-contract] 计划文字完全由 Python 侧生成，这里只发一次 POST 到 /agent/research-plan、做标记剥离与缺省补齐，30 秒超时、非 2xx 直接返回 error 让 Temporal 重试。
	// 请求体只有 query 与 context，conversation 写死 nil（首轮无历史）；响应只取 message 与 intent，model/provider/tokens 虽在响应结构里但不进返回值。
	// intent 为空时补成 feedback 而不是报错，调用方按这个值决定下一轮是继续问还是执行；理解 intent 的语义要去 Python 的 intake 提示词，Go 侧不解释。
	url := fmt.Sprintf("%s/agent/research-plan", base)

	reqBody := researchPlanLLMRequest{
		Query:        in.Query,
		Context:      in.Context,
		Conversation: nil, // First round: no conversation 注：首轮没有对话历史。
	}
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return ResearchPlanResult{}, fmt.Errorf("failed to marshal research plan request: %w", err)
	}

	client := &http.Client{
		Timeout:   30 * time.Second,
		Transport: interceptors.NewWorkflowHTTPRoundTripper(nil),
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return ResearchPlanResult{}, fmt.Errorf("failed to create research plan request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(httpReq)
	if err != nil {
		return ResearchPlanResult{}, fmt.Errorf("failed to call research plan service: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ResearchPlanResult{}, fmt.Errorf("research plan service returned status %d", resp.StatusCode)
	}

	var llmResp researchPlanLLMResponse
	if err := json.NewDecoder(resp.Body).Decode(&llmResp); err != nil {
		return ResearchPlanResult{}, fmt.Errorf("failed to decode research plan response: %w", err)
	}

	if llmResp.Message == "" {
		return ResearchPlanResult{}, fmt.Errorf("research plan service returned empty message")
	}

	// Determine intent (default to "feedback" if LLM didn't provide one)
	// 判定 intent；LLM 没给时默认为 "feedback"。
	intent := llmResp.Intent
	if intent == "" {
		intent = "feedback"
	}

	// Strip [RESEARCH_BRIEF]...[/RESEARCH_BRIEF] block (machine-consumed metadata, not for display)
	// 去掉 [RESEARCH_BRIEF]...[/RESEARCH_BRIEF] 块：这部分 metadata 供机器消费，不用于展示。
	briefRegex := regexp.MustCompile(`(?s)\[RESEARCH_BRIEF\]\n?(.*?)\n?\[/RESEARCH_BRIEF\]`)
	displayMessage := llmResp.Message
	var researchBrief string
	if match := briefRegex.FindStringSubmatch(displayMessage); len(match) > 1 {
		researchBrief = strings.TrimSpace(match[1])
		displayMessage = strings.TrimSpace(briefRegex.ReplaceAllString(displayMessage, ""))
	}

	// Strip [INTENT:...] tag (already parsed above, not for display)
	// Non-anchored to match tag anywhere in string (LLM may place it mid-response)
	// 去掉 [INTENT:...] 标签：上面已解析过，不用于展示。
	// 故意不做行首锚定，以便匹配出现在任意位置的标签（LLM 可能放在回复中间）。
	intentTagRegex := regexp.MustCompile(`\s*\[INTENT:\w+\]\s*`)
	displayMessage = strings.TrimSpace(intentTagRegex.ReplaceAllString(displayMessage, " "))

	if researchBrief != "" {
		logger.Info("Extracted research brief from Round 1 plan",
			zap.String("intent", intent),
			zap.Int("brief_len", len(researchBrief)),
		)
	}

	// 2. Initialize Redis review state
	// 2. 初始化 Redis 中的 review 状态。
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://redis:6379"
	}
	redisOpts, err := redis.ParseURL(redisURL)
	if err != nil {
		logger.Warn("Failed to parse Redis URL for review state", zap.Error(err))
		// Non-fatal: workflow continues, Gateway creates state on first feedback
		// 非致命：workflow 继续，由 Gateway 在首次 feedback 时创建状态。
	} else {
		rdb := redis.NewClient(redisOpts)
		defer rdb.Close()

		// Store stripped message in Redis (no [RESEARCH_BRIEF] or [INTENT:...])
		// Always set currentPlan so users can approve at any point
		// 往 Redis 写去掉标记后的 message（不含 [RESEARCH_BRIEF] 与 [INTENT:...]）。
		// currentPlan 始终要设置，保证用户随时可以 approve。
		currentPlan := displayMessage
		state := reviewRedisState{
			WorkflowID:    in.WorkflowID,
			Query:         in.Query,
			Context:       in.Context,
			Status:        "reviewing",
			Round:         1,
			Version:       1,
			OwnerUserID:   in.UserID,
			OwnerTenantID: in.TenantID,
			Rounds: []ReviewRound{
				{Role: "assistant", Message: displayMessage, Timestamp: time.Now().UTC().Format(time.RFC3339)},
			},
			CurrentPlan:   currentPlan,
			ResearchBrief: researchBrief,
		}

		// [SG2:go6.researchplan.review-ttl] 计划一生成就同步写一份确认会话：status=reviewing、round=1、version=1、currentPlan、researchBrief、owner 与首条 assistant 消息一起进 Redis 的 review:<workflowID>。
		// TTL 缺省 20 分钟（15 分钟等待 + 5 分钟缓冲），而传了 in.TTL 时是在它之上再加 5 分钟，不是直接用传进来的值；块里「让计时器先到」和「同一量级谁先到都超时」两种说法并存，按代码只有第一种是设计意图。
		// 展示文本与机器字段在这次写入前就分开了：researchBrief 单独成字段、displayMessage 里已删掉 [RESEARCH_BRIEF] 块与 [INTENT:...] 标签；确认不写业务库，Redis 丢数据等于确认丢失。
		stateBytes, err := json.Marshal(state)
		if err != nil {
			return ResearchPlanResult{}, fmt.Errorf("failed to marshal review state: %w", err)
		}

		ttl := in.TTL
		if ttl == 0 {
			ttl = 20 * time.Minute // default 15min + 5min buffer 注：默认 15min 加 5min buffer。
		} else {
			ttl += 5 * time.Minute // add buffer 注：加缓冲
// 追加 buffer。
		}
		key := fmt.Sprintf("review:%s", in.WorkflowID)
		// [SG2:go6.researchplan.redis-failure-split] 旁路状态的两种失败在这里被分开：ParseURL 失败只记一条 Warn 并跳过整个写状态块，Set 失败则直接返回 error 让活动失败。
		// 判据是用户还能不能继续交互，不是这个依赖重不重要——Gateway 首次 feedback 会重建会话，所以解析失败可自愈；写不进去就等于界面上还在等确认、后端已经没有会话。
		// 跳过分支连 rdb 都不创建，返回值仍是正常结果，调用方从 ResearchPlanResult 上看不出确认会话没落成。
		if err := rdb.Set(ctx, key, stateBytes, ttl).Err(); err != nil {
			// Redis failure is critical for HITL - user won't be able to interact
			// Redis 失败对 HITL 是致命的：用户将无法继续交互。
			return ResearchPlanResult{}, fmt.Errorf("failed to initialize HITL review state in Redis: %w", err)
		}
		logger.Info("Initialized HITL review state in Redis",
			zap.String("workflow_id", in.WorkflowID),
			zap.Duration("ttl", ttl),
		)
	}

	return ResearchPlanResult{
		Message: displayMessage,
		Intent:  intent,
		Round:   1,
	}, nil
}
