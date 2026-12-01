package vectordb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/auth"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/tracing"
)

// FindSimilarQueries queries the task_embeddings (or cases) collection for similar historical queries
// FindSimilarQueries 在 task_embeddings（或 cases）集合中查询相似的历史查询
func (c *Client) FindSimilarQueries(ctx context.Context, embedding []float32, limit int) ([]SimilarQuery, error) {
	if limit <= 0 {
		limit = c.cfg.TopK
	}
	// Extract tenant_id from context for filtering if available
	// 可用时从 context 中提取 tenant_id 用于过滤
	var filter map[string]any
	/*
		[CH08][!坑点] tenant 过滤是有条件的：只有 auth.UserContext 存在、且 tenant 不是全零 UUID 时才加 must；否则这个查询跨所有租户。
		 1. 触发条件：FindSimilarQueries 从 workflow、activity 或后台任务里被调用时，ctx 上通常没有 auth.UserContext（那是 HTTP 中间件塞进去的），过滤条件直接为 nil。
		 2. 后果：agent.go:709 用它做「历史相似任务」提示，无 auth ctx 的路径会捞到别的租户的 query/outcome，并原样进 prompt。
		 3. 不一致：同文件的 GetSessionContext 用显式参数 tenantID string（search.go:154），空串就不过滤；同一个包两种风格，一个靠 ctx 隐式传，一个靠参数显式传。
		 4. 规避：把 tenantID 做成必填参数，空值返回空结果而不是「不过滤」——「没有条件」和「条件为空」在检索里必须是两件事。
	*/
	if userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext); ok && userCtx.TenantID.String() != "00000000-0000-0000-0000-000000000000" {
		filter = map[string]any{
			"must": []map[string]any{
				{"key": "tenant_id", "match": map[string]any{"value": userCtx.TenantID.String()}},
			},
		}
	}
	pts, err := c.search(ctx, c.cfg.TaskEmbeddings, embedding, limit, c.cfg.Threshold, filter)
	if err != nil {
		return nil, err
	}
	out := make([]SimilarQuery, 0, len(pts))
	for _, p := range pts {
		sq := SimilarQuery{Confidence: p.Score}
		if q, ok := p.Payload["query"].(string); ok {
			sq.Query = q
		}
		if o, ok := p.Payload["outcome"].(string); ok {
			sq.Outcome = o
		}
		if ts, ok := p.Payload["timestamp"].(float64); ok {
			sq.Timestamp = time.Unix(int64(ts), 0)
		}
		out = append(out, sq)
	}
	return out, nil
}

// scrollPoint is the Qdrant scroll point shape decoded by scrollRecent
// scrollPoint 是 scrollRecent 解码的 Qdrant scroll point 结构
type scrollPoint struct {
	Payload map[string]any `json:"payload"`
	Score   float64        `json:"score,omitempty"`
}

// scrollRecent fetches the points matching must, sorts them by payload timestamp descending and truncates to topK
// scrollRecent 拉取 must 命中的 point，按 payload.timestamp 降序排序并截断到 topK
/*
[CH08][导读] search.go 里两种检索名字都像「找相似的」，实际只有一种：FindSimilarQueries 是向量检索，scrollRecent 是纯过滤加客户端排序。
 1. 角色：scrollRecent 是「最近记忆」的唯一实现——按 session_id（可选 tenant_id）过滤，不比较向量，拿回一批 point 后按 payload 时间戳排序再截断。
 2. 必看：limit := min(topK*poolMultiplier, 100)（为什么要多取）、sort.Slice（为什么「最近」不可靠）、FindSimilarQueries 的 tenant 过滤（没有 tenant 就不过滤）。
 3. 可跳过：GetAgentContext 与 GetSessionContext 都是同一个 scrollRecent 的薄包装，只是多拼一个 must 条件。
 4. 上下游：上游 internal/activities/session_memory.go::FetchSessionMemory → 本文件 → 下游 Qdrant /collections/task_embeddings/points/scroll。
*/
func (c *Client) scrollRecent(ctx context.Context, sessionID string, must []map[string]any, topK int) ([]ContextItem, error) {
	if topK <= 0 {
		topK = c.cfg.TopK
	}
	// Use Qdrant Scroll API for filter-only retrieval
	// 使用 Qdrant Scroll API 做纯过滤读取
	url := fmt.Sprintf("%s/collections/%s/points/scroll", c.base, c.cfg.TaskEmbeddings)

	// Start tracing span for context retrieval
	// 为 context 检索启动 tracing span
	ctx, span := tracing.StartHTTPSpan(ctx, "POST", url)
	defer span.End()

	// Fetch more than topK to allow for sorting/MMR reranking
	// 多取一些以留出排序/MMR 重排的余地
	poolMultiplier := c.cfg.MMRPoolMultiplier
	if poolMultiplier <= 0 {
		poolMultiplier = 3 // Default multiplier 注：默认倍数
	}
	/*
		[CH08][★核心] 「多取 3 倍再排序」是这里唯一的设计动作，它想解决 Qdrant 不排序的问题，但 100 条的上限把效果封死了。
		 1. 机制：poolMultiplier 默认 3（可由 MMRPoolMultiplier 覆盖），topK 默认取配置的 5，于是默认拉 15 条；上限 100 意味着即便 topK=50 也只拉 100 条。
		 2. 真实后果：Scroll 不带排序参数，返回顺序是 Qdrant 内部段顺序（近似按 ID），与时间无关。一个写了 300 条记忆的 session，取回的 100 条可能全是早期条目，排序后得到的「最近 15 条」仍然是旧的。
		 3. 状态落点：没有落点。每次召回重新扫一遍，没有缓存、没有「上次读到哪」的游标，也没有把扫描结果写回任何地方。
		 4. 与业界对照：Mem0 的 recent 是 ORDER BY created_at DESC LIMIT n，由存储层保证顺序；Qdrant 的 Scroll 明确不排序，用它做 recent 属于选错工具。
	*/
	limit := min(topK*poolMultiplier,
		// Cap to prevent excessive data transfer
		// 设上限以避免传输过多数据
		100)
	body := map[string]any{
		"limit":        limit,
		"with_payload": true,
		"filter":       map[string]any{"must": must},
	}
	buf, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	tracing.InjectTraceparent(ctx, req)
	resp, err := c.httpw.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("qdrant scroll status %d", resp.StatusCode)
	}
	var r struct {
		Result struct {
			Points []scrollPoint `json:"points"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, err
	}
	out := make([]ContextItem, 0, len(r.Result.Points))
	for _, p := range r.Result.Points {
		out = append(out, ContextItem{SessionID: sessionID, Payload: p.Payload, Score: p.Score})
	}

	// Sort by timestamp descending (most recent first)
	// This is done client-side as Qdrant Scroll doesn't support ordering
	// 按时间戳降序排序（最新的在前）
	// 这在客户端完成，因为 Qdrant Scroll 不支持排序
	/*
		[CH08][!坑点] 这里的排序只保证「拿回来的这批里最新的在前」，不保证「这个 session 里最新的在前」；差一个前提，recent 就变成了 sample。
		 1. 触发条件：session 的 point 数超过 min(topK*3, 100)。分块写入把这个门槛压得很低——一个 4000 token 的答案切成 3 块就是 3 个 point。
		 2. 静默后果：FetchHierarchicalMemory 把它当 recent（semantic_memory.go:71），prompt 里很久以前的对话会被标成 _source: recent，没有任何日志或指标能暴露。
		 3. 附带问题：没有 timestamp 的条目被排到所有有时间戳的条目之后（search.go:130-137），而 FindSimilarQueries 用 .(float64) 断言，字符串型时间戳静默变零值。
		 4. 规避：给 timestamp 建 Qdrant payload 索引后用 order_by，或者把「最近」改成一个独立的、带游标的表（Postgres 一行一版本），不要再从向量库里翻。
	*/
	sort.Slice(out, func(i, j int) bool {
		tsI, okI := out[i].Payload["timestamp"].(float64)
		tsJ, okJ := out[j].Payload["timestamp"].(float64)
		// If both have timestamps, sort descending
		// 二者都有时间戳时按时间降序
		if okI && okJ {
			return tsI > tsJ
		}
		// Items with timestamps come before items without
		// 有时间戳的条目排在没有时间戳的之前
		if okI && !okJ {
			return true
		}
		if !okI && okJ {
			return false
		}
		// Neither has timestamp, maintain original order
		// 都没有时间戳时保持原有顺序
		return false
	})

	// Limit to topK after sorting
	// 排序后限制为 topK
	if len(out) > topK {
		out = out[:topK]
	}

	return out, nil
}

// GetSessionContext searches for recent points with the same session_id
// GetSessionContext 查找同一 session_id 的近期 point
/*
[CH08][→下一站] 最后两个函数只是把 must 条件拼好交给 scrollRecent，看完 GetSessionContext 就可以离开这个包。
 1. 记住一件事：这个文件里除了 FindSimilarQueries，其余入口都不做向量运算，输入是 session_id/agent_id，不是 embedding。
 2. 下一站：go/orchestrator/internal/activities/session_memory.go —— 谁在什么时候调它，以及 Qdrant 的 payload 如何变成 workflow context。
*/
func (c *Client) GetSessionContext(ctx context.Context, sessionID string, tenantID string, topK int) ([]ContextItem, error) {
	must := []map[string]any{
		{"key": "session_id", "match": map[string]any{"value": sessionID}},
	}
	if tenantID != "" {
		must = append(must, map[string]any{"key": "tenant_id", "match": map[string]any{"value": tenantID}})
	}
	return c.scrollRecent(ctx, sessionID, must, topK)
}

// GetAgentContext searches for recent points with the same session_id and agent_id
// GetAgentContext 查找同一 session_id 与 agent_id 的近期 point
func (c *Client) GetAgentContext(ctx context.Context, sessionID string, agentID string, tenantID string, topK int) ([]ContextItem, error) {
	must := []map[string]any{
		{"key": "session_id", "match": map[string]any{"value": sessionID}},
		{"key": "agent_id", "match": map[string]any{"value": agentID}},
	}
	if tenantID != "" {
		must = append(must, map[string]any{"key": "tenant_id", "match": map[string]any{"value": tenantID}})
	}
	return c.scrollRecent(ctx, sessionID, must, topK)
}
