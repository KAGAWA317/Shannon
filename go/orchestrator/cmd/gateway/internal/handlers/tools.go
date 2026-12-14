package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/auth"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"go.uber.org/zap"
)

// ToolsHandler proxies tool operations to the Python LLM-service.
// ToolsHandler 把 tool 操作代理到 Python LLM-service。
type ToolsHandler struct {
	llmServiceURL string
	db            *sqlx.DB
	logger        *zap.Logger
	httpClient    *http.Client

	// In-memory metadata cache (tool name -> cached entry)
	// 内存中的 metadata 缓存（tool 名称 -> 缓存条目）
	metaCacheMu sync.RWMutex
	metaCache   map[string]*toolMetaCacheEntry
}

type toolMetaCacheEntry struct {
	metadata  toolMetadataResponse
	fetchedAt time.Time
}

const toolMetaCacheTTL = 5 * time.Minute

// Response types matching Python LLM-service.
// 与 Python LLM-service 对应的 response 类型。

type toolSchemaItem struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

type toolMetadataResponse struct {
	Name           string  `json:"name"`
	Version        string  `json:"version"`
	Description    string  `json:"description"`
	Category       string  `json:"category"`
	Author         string  `json:"author"`
	RequiresAuth   bool    `json:"requires_auth"`
	RateLimit      *int    `json:"rate_limit"`
	TimeoutSeconds int     `json:"timeout_seconds"`
	Dangerous      bool    `json:"dangerous"`
	CostPerUse     float64 `json:"cost_per_use"`
}

type toolExecuteRequest struct {
	Arguments map[string]any `json:"arguments"`
	SessionID string         `json:"session_id,omitempty"`
}

type toolExecuteProxyRequest struct {
	ToolName       string         `json:"tool_name"`
	Parameters     map[string]any `json:"parameters"`
	SessionContext map[string]any `json:"session_context,omitempty"`
}

type toolExecuteProxyResponse struct {
	Success         bool           `json:"success"`
	Output          any            `json:"output"`
	Text            *string        `json:"text"`
	Error           *string        `json:"error"`
	Metadata        map[string]any `json:"metadata"`
	ExecutionTimeMs *int           `json:"execution_time_ms"`
}

type toolExecuteResponse struct {
	Success         bool           `json:"success"`
	Output          any            `json:"output"`
	Text            *string        `json:"text"`
	Error           *string        `json:"error"`
	Metadata        map[string]any `json:"metadata,omitempty"`
	ExecutionTimeMs *int           `json:"execution_time_ms,omitempty"`
	Usage           *toolUsage     `json:"usage,omitempty"`
}

type toolUsage struct {
	Tokens  int     `json:"tokens"`
	CostUSD float64 `json:"cost_usd"`
}

// NewToolsHandler creates a ToolsHandler.
// NewToolsHandler 创建 ToolsHandler。
func NewToolsHandler(db *sqlx.DB, logger *zap.Logger) *ToolsHandler {
	llmURL := os.Getenv("LLM_SERVICE_URL")
	if llmURL == "" {
		llmURL = "http://llm-service:8000"
	}
	return &ToolsHandler{
		llmServiceURL: strings.TrimRight(llmURL, "/"),
		db:            db,
		logger:        logger,
		httpClient:    &http.Client{Timeout: 120 * time.Second},
		metaCache:     make(map[string]*toolMetaCacheEntry),
	}
}

// ListTools handles GET /api/v1/tools
// Returns tool schemas (name + description + parameters) from Python /tools/schemas.
// Always excludes dangerous tools at gateway level.
// ListTools 处理 GET /api/v1/tools：从 Python /tools/schemas 返回 tool schema（名称 + 描述 + 参数），
// 并在 gateway 层始终排除危险 tool。
func (h *ToolsHandler) ListTools(w http.ResponseWriter, r *http.Request) {
	category := r.URL.Query().Get("category")

	// Build URL -- always exclude dangerous tools at gateway level
	// 构造 URL —— 始终在 gateway 层排除危险 tool
	q := url.Values{}
	q.Set("exclude_dangerous", "true")
	if category != "" {
		q.Set("category", category)
	}
	proxyURL := h.llmServiceURL + "/tools/schemas?" + q.Encode()

	proxyReq, err := http.NewRequestWithContext(r.Context(), http.MethodGet, proxyURL, nil)
	if err != nil {
		h.sendError(w, "Internal error", http.StatusInternalServerError)
		return
	}

	resp, err := h.httpClient.Do(proxyReq)
	if err != nil {
		h.logger.Error("Failed to proxy to LLM service", zap.Error(err))
		h.sendError(w, "Tool service unavailable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		h.sendError(w, "Failed to read tool service response", http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	w.Write(body)
}

// fetchToolMetadata returns cached metadata, fetching from Python if stale.
// fetchToolMetadata 返回 cache 的 metadata，过期时从 Python 重新拉取。
func (h *ToolsHandler) fetchToolMetadata(ctx context.Context, toolName string) (*toolMetadataResponse, error) {
	h.metaCacheMu.RLock()
	entry := h.metaCache[toolName]
	h.metaCacheMu.RUnlock()

	if entry != nil && time.Since(entry.fetchedAt) < toolMetaCacheTTL {
		return &entry.metadata, nil
	}

	proxyURL := fmt.Sprintf("%s/tools/%s/metadata", h.llmServiceURL, url.PathEscape(toolName))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, proxyURL, nil)
	if err != nil {
		return nil, err
	}

	resp, err := h.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == 404 {
		return nil, nil // tool not found 注：tool 不存在
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("LLM service returned %d for tool metadata", resp.StatusCode)
	}

	var meta toolMetadataResponse
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return nil, err
	}

	h.metaCacheMu.Lock()
	h.metaCache[toolName] = &toolMetaCacheEntry{metadata: meta, fetchedAt: time.Now()}
	h.metaCacheMu.Unlock()

	return &meta, nil
}

// GetTool handles GET /api/v1/tools/{name}
// Returns merged metadata + schema. Returns 403 for dangerous tools.
// GetTool 处理 GET /api/v1/tools/{name}：返回合并后的 metadata + schema；危险 tool 返回 403。
func (h *ToolsHandler) GetTool(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name == "" {
		h.sendError(w, "Tool name is required", http.StatusBadRequest)
		return
	}

	meta, err := h.fetchToolMetadata(r.Context(), name)
	if err != nil {
		h.logger.Error("Failed to fetch tool metadata", zap.String("tool", name), zap.Error(err))
		h.sendError(w, "Tool service unavailable", http.StatusBadGateway)
		return
	}
	if meta == nil {
		h.sendError(w, fmt.Sprintf("Tool '%s' not found", name), http.StatusNotFound)
		return
	}
	if meta.Dangerous {
		h.sendError(w, "Tool not available via direct execution", http.StatusForbidden)
		return
	}

	// Fetch schema -- check response code before decoding
	// 取 schema —— 解码前先检查 response 状态码
	schemaURL := fmt.Sprintf("%s/tools/%s/schema", h.llmServiceURL, url.PathEscape(name))
	schemaReq, err := http.NewRequestWithContext(r.Context(), http.MethodGet, schemaURL, nil)
	if err != nil {
		h.sendError(w, "Internal error", http.StatusInternalServerError)
		return
	}
	schemaResp, err := h.httpClient.Do(schemaReq)
	if err != nil {
		h.sendError(w, "Tool service unavailable", http.StatusBadGateway)
		return
	}
	defer schemaResp.Body.Close()

	if schemaResp.StatusCode != 200 {
		h.logger.Warn("Schema fetch failed",
			zap.String("tool", name),
			zap.Int("status", schemaResp.StatusCode))
		h.sendError(w, fmt.Sprintf("Failed to fetch schema for '%s'", name), http.StatusBadGateway)
		return
	}

	var schema toolSchemaItem
	if err := json.NewDecoder(schemaResp.Body).Decode(&schema); err != nil {
		h.sendError(w, "Failed to parse schema", http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"name":            meta.Name,
		"description":     meta.Description,
		"category":        meta.Category,
		"version":         meta.Version,
		"parameters":      schema.Parameters,
		"timeout_seconds": meta.TimeoutSeconds,
		"cost_per_use":    meta.CostPerUse,
	})
}

// ExecuteTool handles POST /api/v1/tools/{name}/execute
// ExecuteTool 处理 POST /api/v1/tools/{name}/execute
func (h *ToolsHandler) ExecuteTool(w http.ResponseWriter, r *http.Request) {
	toolName := r.PathValue("name")
	if toolName == "" {
		h.sendError(w, "Tool name is required", http.StatusBadRequest)
		return
	}

	ctx := r.Context()

	// Auth context
	// auth 上下文
	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	// Check dangerous flag (cached)
	// 检查危险标记（走缓存）
	meta, err := h.fetchToolMetadata(ctx, toolName)
	if err != nil {
		h.logger.Error("Failed to fetch tool metadata", zap.String("tool", toolName), zap.Error(err))
		h.sendError(w, "Tool service unavailable", http.StatusBadGateway)
		return
	}
	if meta == nil {
		h.sendError(w, fmt.Sprintf("Tool '%s' not found", toolName), http.StatusNotFound)
		return
	}
	// [SG2:ch.tools.002] 网关的授权模型只有一条：工具 metadata 里的危险标记加有效登录态。
	// 责任边界：没有角色白名单、没有按租户的工具授权、没有对工具调用次数的限制；危险判定来自 Python registry，网关只读缓存。
	// 静默后果：危险标记是全局静态布尔，不区分调用者——标了否的工具任何租户的任意用户都能执行，标了是的工具连管理员也走不通这条路，只能绕回 agent。
	if meta.Dangerous {
		h.sendError(w, "Tool not available via direct execution", http.StatusForbidden)
		return
	}

	// Parse request body
	// 解析 request body
	var req toolExecuteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.sendError(w, "Invalid request body", http.StatusBadRequest)
		return
	}
	if req.Arguments == nil {
		req.Arguments = make(map[string]any)
	}

	// Build session_context -- only pass keys that Python _sanitize_session_context allows:
	// session_id, user_id (tenant_id is stripped by Python sanitizer)
	// 构建 session_context，只传 Python _sanitize_session_context 允许的键：
	// session_id、user_id（tenant_id 会被 Python 的 sanitizer 去掉）。
	sessionCtx := map[string]any{
		"user_id": userCtx.UserID.String(),
	}
	if req.SessionID != "" {
		sessionCtx["session_id"] = req.SessionID
	}

	proxyBody := toolExecuteProxyRequest{
		ToolName:       toolName,
		Parameters:     req.Arguments,
		SessionContext: sessionCtx,
	}

	bodyBytes, err := json.Marshal(proxyBody)
	if err != nil {
		h.sendError(w, "Internal error", http.StatusInternalServerError)
		return
	}

	requestID := uuid.New().String()

	// [SG2:ch.tools.001] 直连路径绕过白名单、绕过循环预算，还换了一套结果文本。
	// 触发条件：走工具执行端点而不是让 agent 调用；请求直接代理到 Python 的 /tools/execute，中间没有 allowed_tools、没有 Rust 校验。
	// 静默后果：同一工具在两条路径上行为不同——直连不受最大调用次数约束，可以无限次打；返回文本还被 text_formatter 截到 6000 字符并剥掉 metadata。
	proxyURL := h.llmServiceURL + "/tools/execute"
	proxyReq, err := http.NewRequestWithContext(ctx, http.MethodPost, proxyURL, bytes.NewReader(bodyBytes))
	if err != nil {
		h.sendError(w, "Internal error", http.StatusInternalServerError)
		return
	}
	proxyReq.Header.Set("Content-Type", "application/json")
	proxyReq.Header.Set("X-User-ID", userCtx.UserID.String())
	proxyReq.Header.Set("X-Tenant-ID", userCtx.TenantID.String())
	proxyReq.Header.Set("X-Workflow-ID", requestID)

	// Execute
	// 执行
	resp, err := h.httpClient.Do(proxyReq)
	if err != nil {
		h.logger.Error("Tool execute proxy failed", zap.String("tool", toolName), zap.Error(err))
		h.sendError(w, "Tool service unavailable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		h.sendError(w, "Failed to read tool response", http.StatusBadGateway)
		return
	}

	// Parse response for usage recording.
	// Only record usage if we can parse the upstream response envelope.
	// 解析 response 以记录用量；只有能解析上游 response 封装时才记录。
	var proxyResp toolExecuteProxyResponse
	parseErr := json.Unmarshal(respBody, &proxyResp)
	// [SG2:gw2.tool-raw-forward] 上游回包解不成 JSON 时这里原样透传并直接 return，跳过了下面的 recordToolUsage：这一次调用不计 token、不落 token_usage 行，等于免费。
	// 触发条件不只是异常路径：Python 前面挂了代理、回 HTML 错误页或 502 页面都会走到这里，状态码照透给客户端，body 是 HTML 而 Content-Type 写着 application/json。
	// 反过来也说明记账挂在「能解析」这个条件上——上游改一次回包结构，用量会静默归零，而不是报错。
	if parseErr != nil {
		h.logger.Warn("Failed to parse tool response, forwarding raw",
			zap.String("tool", toolName),
			zap.Error(parseErr))
		// Forward raw upstream response without quota charge
		// 原样透传上游 response，不计配额
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		w.Write(respBody)
		return
	}

	// Compute usage: cost_usd from response metadata, or cost_per_use from tool metadata
	// 计算用量：优先取 response metadata 中的 cost_usd，否则用 tool metadata 里的 cost_per_use。
	costUSD := meta.CostPerUse
	if proxyResp.Metadata != nil {
		if c, ok := proxyResp.Metadata["cost_usd"].(float64); ok && c > 0 {
			costUSD = c
		}
	}

	// Synthetic tokens: cost / $0.000002, minimum 100
	// 折算 tokens：cost / $0.000002，最小 100
	syntheticTokens := 100
	if costUSD > 0 {
		computed := int(costUSD / 0.000002)
		if computed > syntheticTokens {
			syntheticTokens = computed
		}
	}
	usage := &toolUsage{Tokens: syntheticTokens, CostUSD: costUSD}

	// Fire-and-forget usage recording
	// 异步记录用量，不等待结果
	go h.recordToolUsage(userCtx.UserID, userCtx.TenantID, requestID, toolName, syntheticTokens, costUSD)

	h.logger.Info("Tool executed",
		zap.String("tool", toolName),
		zap.String("request_id", requestID),
		zap.String("user_id", userCtx.UserID.String()),
		zap.Bool("success", proxyResp.Success),
		zap.Int("tokens", syntheticTokens),
	)

	// Build response
	// 构造 response
	result := toolExecuteResponse{
		Success:         proxyResp.Success,
		Output:          proxyResp.Output,
		Text:            proxyResp.Text,
		Error:           proxyResp.Error,
		Metadata:        proxyResp.Metadata,
		ExecutionTimeMs: proxyResp.ExecutionTimeMs,
		Usage:           usage,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	json.NewEncoder(w).Encode(result)
}

// recordToolUsage writes tool usage to DB and updates tenant quota.
// recordToolUsage 把 tool 用量写入 DB，并更新 tenant 配额。
func (h *ToolsHandler) recordToolUsage(
	userID, tenantID uuid.UUID,
	requestID, toolName string,
	tokens int, costUSD float64,
) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Schema parity with BudgetManager's tool path (activities/budget.go: OutputTokens=syntheticTokens):
	// store the synthetic token count under completion_tokens so the cache-aware
	// invariant
	//   cache_aware_total_tokens == prompt + completion + cache_read + cache_creation
	// holds without requiring tools to fabricate cache fields.
	// 与 BudgetManager 的 tool 路径保持 schema 一致（activities/budget.go：OutputTokens=syntheticTokens）：
	// 把合成的 token 数存入 completion_tokens，从而无需 tool 伪造 cache 字段即可满足不变式
	// cache_aware_total_tokens == prompt + completion + cache_read + cache_creation。
	_, err := h.db.ExecContext(ctx, `
		INSERT INTO token_usage (
			user_id, task_id, agent_id, provider, model,
			prompt_tokens, completion_tokens, total_tokens, cost_usd,
			cache_read_tokens, cache_creation_tokens, cache_aware_total_tokens
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`, userID, nil, "tool_"+toolName, "shannon-tools", "tool_"+toolName,
		0, tokens, tokens, costUSD,
		0, 0, tokens)
	if err != nil {
		h.logger.Warn("Failed to record tool token usage",
			zap.String("request_id", requestID),
			zap.Error(err))
	}

}

func (h *ToolsHandler) sendError(w http.ResponseWriter, message string, code int) {
	writeJSON(w, code, map[string]string{"error": message})
}
