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
/*
[CH19][导读] 这个文件是计划生成活动：一次 HTTP 调用拿回一段给人看的计划，同时把「等待确认」的会话状态写进 Redis。
 1. 角色：把无状态的模型调用变成一次有会话的人工评审——模型只负责说，活动负责记住说到哪一轮。
 2. 必看：标记剥离、确认会话的初始状态、以及哪一步失败必须让整个任务失败。
 3. 可跳过：请求体构造与 HTTP 客户端细节，和普通 activity 调 LLM 服务没有区别。
 4. 上下游：上游是路由 workflow 的规划闸门；下游是 Python 的规划端点，以及 Gateway 侧读写同一份 Redis 状态的评审接口。
*/
func GenerateResearchPlan(ctx context.Context, in ResearchPlanInput) (ResearchPlanResult, error) {
	logger := activity.GetLogger(ctx)

	// 1. Call LLM service
	// 1. 调用 LLM service。
	base := os.Getenv("LLM_SERVICE_URL")
	if base == "" {
		base = "http://llm-service:8000"
	}
	/*
		[CH19][→下一站] 计划文字不是 Go 侧拼的，这里只负责发出去和收回来。
		 1. 下一站：python/llm-service/llm_service/api/agent.py :: generate_research_plan | 跨边界字段变化：{query, context, conversation} 进入统一 intake 提示词，返回 {message, intent, round, model, provider, tokens}。
		 2. 关键点：intent 是这次对话的状态机（继续问、给方案、可以执行），Go 侧只做缺省兜底，不解释它的语义。
		 3. 之所以把会话放在 Go 侧的活动里：会话要能被 Gateway 与 workflow 同时读写，Redis 是两者共同的可达层。
	*/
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
		/*
			[CH19][★核心] 计划一生成就落一份确认会话：状态、轮次、当前计划、研究简报一起写进 Redis，键按工作流 ID 区分。
			 为什么带过期时间：确认会话是临时协作状态，过期即作废，不需要清理任务；它的过期时间比 workflow 的等待计时器晚五分钟，正常情况下总是计时器先到，会话随后自然过期。
			 2. 为什么带过期时间：确认会话是临时协作状态，过期即作废，不需要清理任务；workflow 那边的计时器与这个过期时间是同一个量级，谁先到都以超时收场。
			 3. 给机器看的部分与给人看的部分在这里分开：研究简报被单独抽出来存字段，展示文本里不留标记，前端不需要懂协议。
			 4. 收益：确认过程不写业务库，失败或放弃不会留下脏数据；代价是会话不持久，Redis 丢数据就等于确认丢失。
		*/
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
		/*
			[CH19][!避坑] 旁路状态最怕一刀切：要么全部忽略失败，用户对着一个不存在的会话点确认；要么全部致命，缓存抖一下整个研究任务就没了。
			 1. 这里把两种失败分开：地址解析失败只记警告，因为 Gateway 在首次反馈时会重建会话；写入失败直接返回错误，因为没有会话就没有人工确认。
			 2. 判据是「用户还能不能继续交互」，不是「这个依赖重不重要」——能自愈的降级，不能自愈的立刻失败。
			 3. 避开的是确认环节静默失效：界面上还在等确认，后端其实早已没有会话，用户点了也没人接。
		*/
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
