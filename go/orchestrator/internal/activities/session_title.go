package activities

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/interceptors"
	"go.uber.org/zap"
)

const (
	maxTitleLength = 60
	// sessionContextKeyTitle is the key for session title in the context JSONB field
	// sessionContextKeyTitle 是 title 在 context JSONB 字段中的 key。
	sessionContextKeyTitle = "title"
)

// GenerateSessionTitleInput is the input for generating a session title
// GenerateSessionTitleInput 是生成 session title 的输入。
type GenerateSessionTitleInput struct {
	SessionID string `json:"session_id"`
	Query     string `json:"query"`
}

// GenerateSessionTitleResult is the result of title generation
// GenerateSessionTitleResult 是 title 生成的结果。
type GenerateSessionTitleResult struct {
	Title   string `json:"title"`
	Success bool   `json:"success"`
	Error   string `json:"error,omitempty"`
}

// GenerateSessionTitle generates a short title for a session based on the first query
// Uses LLM to create a concise 3-5 word title, with fallback to query truncation
// GenerateSessionTitle 基于首个 query 为 session 生成短标题。
// 用 LLM 产出 3-5 个词的简洁标题，失败时回退为截断 query。
/*
[CH09][导读] 标题只在会话第一次跑任务时生成：有标题就直接返回，没有才调 LLM，失败就退化成 query 截断。全程尽力而为。
 1. 角色：一次性的旁路 Activity。输入 session_id + 首个 query，输出标题字符串；副作用是同时写 Redis 的 session context 和 Postgres 的 sessions.context。
 2. 必看：已存在标题的短路（第 92 行）、失败回落到 generateFallbackTitle（40 字符、按词边界断）、60 字符的 rune 截断、以及 Redis 写成功但 Postgres 写失败时的半状态。
 3. 可跳过：generateTitleWithLLM 的 prompt 文本与响应清洗（去引号、识别错误信息），它只是把标题生成当一次普通的 /agent/query 调用。
 4. 上下游：上游 orchestrator_router.go 的 workflow.Go 异步调用 → 本文件 → 下游 Redis session.context.title 与 Postgres sessions.context->>'title'。
*/
func (a *Activities) GenerateSessionTitle(ctx context.Context, input GenerateSessionTitleInput) (GenerateSessionTitleResult, error) {
	a.logger.Info("Generating session title",
		zap.String("session_id", input.SessionID),
		zap.Int("query_length", len(input.Query)),
	)

	// Validate input
	// 校验输入。
	if input.SessionID == "" {
		return GenerateSessionTitleResult{
			Success: false,
			Error:   "session_id is required",
		}, fmt.Errorf("session_id is required")
	}

	if input.Query == "" {
		return GenerateSessionTitleResult{
			Success: false,
			Error:   "query is required",
		}, fmt.Errorf("query is required")
	}

	// Check if session exists and already has a title
	// 检查 session 是否存在、是否已有 title。
	sess, err := a.sessionManager.GetSession(ctx, input.SessionID)
	if err != nil {
		a.logger.Error("Failed to get session for title generation",
			zap.Error(err),
			zap.String("session_id", input.SessionID),
		)
		return GenerateSessionTitleResult{
			Success: false,
			Error:   fmt.Sprintf("session not found: %v", err),
		}, err
	}

	if sess == nil {
		err := fmt.Errorf("session is nil for id: %s", input.SessionID)
		a.logger.Error("Session is nil after successful fetch",
			zap.String("session_id", input.SessionID),
		)
		return GenerateSessionTitleResult{
			Success: false,
			Error:   "session not found",
		}, err
	}

	// Check if session already has a title
	// 检查 session 是否已有 title。
	if sess.Context != nil {
		/*
			[CH09][★核心] 「只生成一次」靠的是读 session context 里的 title 键：非空就原样返回，不再调模型。没有锁，也没有「生成中」标记。
			 1. 机制：更新路径是 UpdateContext(sessionID, "title", title) —— 内部还是 GetSession + 设置 key + 整份写回。判空和写入之间隔着一次 LLM 调用（最长 15 秒），窗口很大。
			 2. 并发后果：同一会话的两轮任务几乎同时启动时，两个 Activity 都读到空 title，都调模型，都写回；后写的赢，另一次白花钱。不会报错，标题只是变成了其中一版。
			 3. 字段落点：title 不是 sessions 表的列，是 context JSONB 里的一个键。所以它和 external_id、force_research、first_task_mode 挤在同一个 JSON 里，谁写都得先读整份再覆盖——这正是下面那个坑的根。
			 4. 判断依据：如果标题被用户手动改过（PATCH /sessions/{id} 写同一个键），这里会直接返回用户的版本，不会再覆盖。这个短路顺带保护了人工修改。
		*/
		if existingTitle, ok := sess.Context[sessionContextKeyTitle].(string); ok && existingTitle != "" {
			a.logger.Info("Session already has a title, skipping generation",
				zap.String("session_id", input.SessionID),
				zap.String("existing_title", existingTitle),
			)
			return GenerateSessionTitleResult{
				Title:   existingTitle,
				Success: true,
			}, nil
		}
	}

	// Try LLM-based title generation
	// 尝试用 LLM 生成 title。
	title, err := a.generateTitleWithLLM(ctx, input.Query)
	if err != nil {
		a.logger.Warn("LLM title generation failed, using fallback",
			zap.Error(err),
			zap.String("session_id", input.SessionID),
		)
		// Fallback to truncated query
		// 回退到截断后的 query。
		/*
			[CH09][!坑点] 回退标题是 query 的前 40 个字符（多行只取第一行、尽量在空格处断），而 60 字符的上限是另一段代码在管——两个数不一致，但都不会报错。
			 1. 触发条件：LLM 服务超时（15 秒）、返回 success=false、返回空串、或者返回的内容命中「[Incomplete response:」「token limit」这类错误特征。日志只有一行 Warn。
			 2. 后果：用户看到的第一条会话标题变成半句话，比如「帮我分析一下这份财报里的三个风」。不会重试（MaximumAttempts=1），也不会在下一轮补生成——因为 title 已经非空，短路逻辑认为它存在。
			 3. 中文场景更明显：40 个 rune 对英文是六七个词，对中文是四十个字，切出来往往停在句中；按空格断词的逻辑对中文完全不生效。
			 4. 规避：回退时也按句号/逗号断，或者干脆把标题写成「前 20 字…」并在 context 里标一个 title_source=fallback，让前端能提示用户手动改。
		*/
		title = generateFallbackTitle(input.Query)
	}

	// Ensure title meets length constraints (use runes to avoid UTF-8 corruption)
	// 确保 title 满足长度限制（按 rune 计，避免破坏 UTF-8）。
	titleRunes := []rune(title)
	if len(titleRunes) > maxTitleLength {
		title = string(titleRunes[:maxTitleLength-3]) + "..."
	}

	// Update session context with the generated title
	// First update Redis via session manager
	// 把生成的 title 写入 session context。
	// 先通过 session manager 更新 Redis。
	/*
		[CH09][★核心] 标题要写两处：先 Redis（UpdateContext），再 Postgres（UPDATE sessions SET context）。两处都是整份 context 覆盖，没有事务。
		 1. 顺序：Redis 失败直接返回 error（本轮标题算失败）；Postgres 失败只 Warn，仍返回 Success=true。也就是说 Redis 成功、PG 失败时，接口对外是成功的，但前端读的是 PG，看不到标题。
		 2. PG 那段的写法：先 SELECT 出已有 context，用 Redis 的 context 覆盖一遍（maps.Copy），再加上 title，最后整份 UPDATE。注释说明这是为了保住 external_id 等只存在于 DB 的字段。
		 3. 竞态：SELECT 与 UPDATE 之间没有事务隔离，同一时刻另一条链路（网关改标题、或另一个任务的会话归档）改了 context，这次 UPDATE 会把它盖掉，external_id 有可能被写回旧值。
		 4. 状态落点总结：Redis 是模型/后续任务读的那份，PG 是前端读的那份。同一份 context 两个副本，同步靠「记得两边都写」，没有任何补偿任务。
	*/
	if err := a.sessionManager.UpdateContext(ctx, input.SessionID, sessionContextKeyTitle, title); err != nil {
		a.logger.Error("Failed to update session with title in Redis",
			zap.Error(err),
			zap.String("session_id", input.SessionID),
		)
		return GenerateSessionTitleResult{
			Title:   title,
			Success: false,
			Error:   fmt.Sprintf("failed to save title to Redis: %v", err),
		}, err
	}

	// Also update Postgres so HTTP APIs can see the title
	// 同时更新 Postgres，让 HTTP API 能看到 title。
	/*
		[CH09][→下一站] 从这里开始是 PG 分支：GetGlobalDBClient 拿全局连接，先 SELECT context 再 UPDATE。DB 客户端为 nil 时整段跳过——单机/测试环境不配 PG 也能跑，只是前端永远看不到标题。
		 1. 记住这个模式：所有「Redis 是主、PG 是副本」的地方，写法都是「先写 Redis（失败即失败），再尽力写 PG（失败只 Warn）」。会话标题、任务归档、token 统计都是这个形状。
		 2. 下一站：go/orchestrator/cmd/gateway/internal/openai/session.go —— 换一层看。OpenAI 兼容接口有另一套 session（另一个前缀、另一个 TTL），它和原生 session 的关系只有一行字符串拼接。
	*/
	dbClient := GetGlobalDBClient()
	if dbClient != nil {
		db := dbClient.GetDB()

		// First, fetch existing context from PostgreSQL to preserve external_id and other DB-only fields
		// 先读出 PostgreSQL 中已有的 context，保留 external_id 等仅存在于 DB 的字段。
		var existingContext json.RawMessage
		err := db.QueryRowContext(ctx, `
			SELECT context
			FROM sessions
			WHERE (id::text = $1 OR context->>'external_id' = $1) AND deleted_at IS NULL
		`, input.SessionID).Scan(&existingContext)

		// Build updated context JSON with title
		// 组装带 title 的 context JSON。
		contextData := make(map[string]any)

		// First load PostgreSQL context (to preserve external_id)
		// 先加载 PostgreSQL 的 context（保留 external_id）。
		if err == nil && existingContext != nil {
			if err := json.Unmarshal(existingContext, &contextData); err != nil {
				a.logger.Warn("Failed to unmarshal existing Postgres context",
					zap.Error(err),
					zap.String("session_id", input.SessionID),
				)
			}
		}

		// Then overlay Redis context (to get latest updates)
		// 再用 Redis 的 context 覆盖（取最新数据）。
		if sess.Context != nil {
			maps.Copy(contextData, sess.Context)
		}

		// Finally add the title
		// 最后写入 title。
		contextData[sessionContextKeyTitle] = title

		contextJSON, err := json.Marshal(contextData)
		if err != nil {
			a.logger.Warn("Failed to marshal context for Postgres update",
				zap.Error(err),
				zap.String("session_id", input.SessionID),
			)
		} else {
			// Update Postgres sessions.context (support both UUID and external_id)
			// 更新 Postgres 的 sessions.context（同时支持 UUID 和 external_id）。
			_, err = db.ExecContext(ctx, `
				UPDATE sessions
				SET context = $1, updated_at = NOW()
				WHERE (id::text = $2 OR context->>'external_id' = $2) AND deleted_at IS NULL
			`, contextJSON, input.SessionID)
			if err != nil {
				a.logger.Warn("Failed to update Postgres with title",
					zap.Error(err),
					zap.String("session_id", input.SessionID),
				)
			}
		}
	}

	a.logger.Info("Session title generated",
		zap.String("session_id", input.SessionID),
		zap.String("title", title),
	)

	return GenerateSessionTitleResult{
		Title:   title,
		Success: true,
	}, nil
}

// generateTitleWithLLM uses LLM to generate a concise title
// generateTitleWithLLM 用 LLM 生成简洁 title。
func (a *Activities) generateTitleWithLLM(ctx context.Context, query string) (string, error) {
	// Prepare request to LLM service
	// 准备发给 LLM service 的 request。
	// Use language-aware prompt that respects the query's original language
	// 用语言感知的 prompt，保持与 query 原始语言一致。
	prompt := fmt.Sprintf(`Generate a chat session title from this user query.

Rules:
- Use the SAME LANGUAGE as the user's query (e.g., if query is in Japanese, title must be in Japanese)
- For English: 3-5 words, Title Case
- For Chinese/Japanese/Korean: 5-15 characters (CJK languages use fewer words but more meaning per character)
- No quotes, no trailing punctuation, no emojis, no sensitive identifiers
- Output ONLY the title, nothing else

Query: %s`, query)

	llmServiceURL := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	url := fmt.Sprintf("%s/agent/query", llmServiceURL)

	reqBody := map[string]any{
		"query":      prompt,
		"max_tokens": 9126, // Increased for long input queries + output 注：为长 query 输入加输出留出余量。
		"temperature": 0.3, // Low temperature for consistency 注：低 temperature，保证输出稳定。
		"agent_id": "title_generator",
		"context": map[string]any{
			"system_prompt": "You are a multilingual title generator. Generate concise, descriptive titles for chat sessions in the SAME LANGUAGE as the user's input. For CJK languages (Chinese, Japanese, Korean), use 5-15 characters. For English and other Western languages, use 3-5 words in Title Case. No quotes, no trailing punctuation, no emojis. Output ONLY the title.",
		},
	}

	reqJSON, err := json.Marshal(reqBody)
	if err != nil {
		return "", fmt.Errorf("failed to marshal request: %w", err)
	}

	// Call LLM service
	// 调用 LLM service。
	client := &http.Client{
		Timeout:   15 * time.Second,
		Transport: interceptors.NewWorkflowHTTPRoundTripper(nil),
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(reqJSON)))
	if err != nil {
		return "", fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Agent-ID", "title_generator")

	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("LLM service call failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("HTTP %d from LLM service", resp.StatusCode)
	}

	// Parse response
	// 解析 response。
	var result struct {
		Success  bool   `json:"success"`
		Response string `json:"response"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("failed to parse LLM response: %w", err)
	}

	if !result.Success {
		return "", fmt.Errorf("LLM service returned success=false")
	}

	// Clean up the response
	// 清理 response 内容。
	title := strings.TrimSpace(result.Response)
	title = strings.Trim(title, `"'`)

	if title == "" {
		return "", fmt.Errorf("LLM returned empty title")
	}

	// Detect error messages that shouldn't be used as titles
	// 识别不能当 title 用的错误信息。
	if strings.Contains(title, "[Incomplete response:") ||
		strings.Contains(title, "token limit") ||
		strings.Contains(title, "truncated") ||
		len(title) > 200 { // Titles should be short, if it's too long it's probably an error 注：title 应当很短，过长多半是错误信息。
		return "", fmt.Errorf("LLM returned invalid title (likely an error message)")
	}

	// Truncate by runes (characters) not bytes to avoid corrupting UTF-8
	// 按 rune（字符）而非 byte 截断，避免破坏 UTF-8。
	titleRunes := []rune(title)
	if len(titleRunes) > maxTitleLength {
		title = string(titleRunes[:maxTitleLength-3]) + "..."
	}

	return title, nil
}

// generateFallbackTitle creates a simple title from the query by truncating
// generateFallbackTitle 通过截断 query 生成简单 title。
func generateFallbackTitle(query string) string {
	// Remove leading/trailing whitespace
	// 去掉首尾空白。
	title := strings.TrimSpace(query)

	// Take first line if multiline
	// 多行时只取第一行。
	if idx := strings.Index(title, "\n"); idx > 0 {
		title = title[:idx]
	}

	// Truncate to reasonable length (use runes to handle UTF-8 properly)
	// 截到合理长度（按 rune 处理，保证 UTF-8 正确）。
	maxLen := 40
	titleRunes := []rune(title)
	if len(titleRunes) > maxLen {
		// Try to break at word boundary
		// 尽量在词边界处断开。
		truncated := string(titleRunes[:maxLen])
		if lastSpace := strings.LastIndex(truncated, " "); lastSpace > 20 {
			truncated = truncated[:lastSpace]
		}
		title = truncated + "..."
	}

	return title
}
