package vectordb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/circuitbreaker"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/interceptors"
	ometrics "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/tracing"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

// Client is a minimal Qdrant HTTP client
// Client 是最简的 Qdrant HTTP 客户端
type Client struct {
	cfg   Config
	http  *http.Client
	base  string
	httpw *circuitbreaker.HTTPWrapper
	log   *zap.Logger
}

var global *Client

/*
[CH08][导读] 这个文件是 Qdrant 的全部出入口：写入、检索、回退都在 428 行里；它不决定记什么，也不决定什么时候记。
 1. 角色：建一个进程级单例客户端（HTTP + 熔断包装 + 默认 5 秒超时），对外只有 Upsert 和 search 两个动作；集合名、TopK、阈值、维度、MMR 开关全部来自 Config，而 Config 只在 main.go 启动时填一次。
 2. 必看：Initialize（默认值与单例赋值）、search（/points/query 失败后回退 /points/search，两套请求体形状不同）、UpsertTaskEmbedding（point ID 是随机 UUID，没有业务主键）。
 3. 可跳过：GetConfig、contextItems 之外的三个 Search* 包装（GetSessionContextSemanticByEmbedding / SearchSummaries / SearchDecompositionPatterns）——它们只拼 must 过滤条件，差别只是集合名和默认条数。
 4. 上下游：上游 internal/activities/record_query.go 与 semantic_memory*.go → 本文件 → 下游 Qdrant 的 /collections/<name>/points。
*/
func Initialize(cfg Config) {
	c := cfg
	if c.Port == 0 {
		c.Port = 6333
	}
	if c.TopK == 0 {
		c.TopK = 5
	}
	if c.Timeout == 0 {
		c.Timeout = 5 * time.Second
	}
	if c.TaskEmbeddings == "" {
		c.TaskEmbeddings = "task_embeddings"
	}
	logger, _ := zap.NewProduction()
	httpClient := &http.Client{
		Timeout:   c.Timeout,
		Transport: interceptors.NewWorkflowHTTPRoundTripper(nil),
	}
	httpw := circuitbreaker.NewHTTPWrapper(httpClient, "qdrant", "vectordb", logger)
	client := &Client{cfg: c, http: httpClient, base: fmt.Sprintf("http://%s:%d", c.Host, c.Port), httpw: httpw, log: logger}
	/*
		[CH08][★核心] 整个 orchestrator 只有一个 Qdrant 客户端，靠包级变量 global 传递；它是进程内单例，不是连接池，也没有热更新路径。
		 1. 机制：Initialize 被调用一次就把 global 覆盖成新客户端，Get() 直接返回它；检索侧大量先 Get() 再判 nil（semantic_memory.go:149、session_memory.go:31、agent_memory.go:36），说明作者预期它可能不存在。
		 2. 多副本后果：每个 orchestrator 进程各有一份单例，改配置只能靠重启对齐；重启期间正在跑的 workflow 会走到 nil 分支，记忆静默变空。
		 3. 两种「没启用」并存：search() 在 c==nil 或未启用时返回错误（client.go:101-103），而 GetSessionContextSemanticByEmbedding 在未启用时返回 nil, nil（client.go:284-286）。调用方必须两个都兜，否则一次 Qdrant 抖动会被当成空结果写进 prompt。
		 4. 设计动机：向量库是可选的（config/shannon.yaml:331 默认 enabled: false），所以它被做成「可能为 nil 的全局依赖」，代价是每个调用点都要自己兜底。
	*/
	global = client
}

func Get() *Client { return global }

// GetConfig returns the current configuration
// GetConfig 返回当前配置
func (c *Client) GetConfig() Config {
	if c == nil {
		return Config{
			TaskEmbeddings: "task_embeddings",
		}
	}
	return c.cfg
}

// qdrant search request/response (simplified)
// qdrant 检索请求/响应（简化）
type qdrantQueryRequest struct {
	Query          []float32      `json:"query"`
	Limit          int            `json:"limit"`
	ScoreThreshold *float64       `json:"score_threshold,omitempty"`
	WithPayload    bool           `json:"with_payload"`
	Filter         map[string]any `json:"filter,omitempty"`
	WithVector     bool           `json:"with_vector,omitempty"`
}

type qdrantPoint struct {
	ID      any            `json:"id"`
	Score   float64        `json:"score"`
	Payload map[string]any `json:"payload"`
	Vector  []float64      `json:"vector,omitempty"`
}

type qdrantSearchResponse struct {
	Result []qdrantPoint `json:"result"`
	Status string        `json:"status"`
}

// qdrantQueryResponse for the /points/query endpoint which has nested structure
// qdrantQueryResponse 对应 /points/query 端点的嵌套结构
type qdrantQueryResponse struct {
	Result struct {
		Points []qdrantPoint `json:"points"`
	} `json:"result"`
	Status string `json:"status"`
}

func (c *Client) search(ctx context.Context, collection string, vec []float32, limit int, threshold float64, filter map[string]any) ([]qdrantPoint, error) {
	if c == nil || !c.cfg.Enabled {
		return nil, fmt.Errorf("vectordb: search called while disabled")
	}
	start := time.Now()

	// Start tracing span for vector search
	// 为向量检索开启 tracing span
	ctx, span := tracing.StartHTTPSpan(ctx, "POST", fmt.Sprintf("%s/collections/%s/points/query", c.base, collection))
	defer span.End()

	// Prefer modern /points/query; on failure, fallback to /points/search for compatibility
	// 优先使用较新的 /points/query；失败时回退到 /points/search 以保持兼容
	var thr *float64
	if threshold > 0 {
		thr = &threshold
	}
	/*
		[CH08][★核心] 一次检索的五个开关在这里定型：query 向量、limit、score_threshold（只有大于 0 才下发）、with_payload 恒 true、with_vector 跟着 MMR 开关走。
		 1. 字段后果：score_threshold 传 nil 表示不设阈值，低分噪声也会进结果；with_vector 为 true 时回包多带 1536 个 float，只为 MMR 计算，不开 MMR 时纯属多传一份向量。
		 2. 跨层变形：阈值不是这里决定的——react.go:126 固定 0.75、supervisor_memory.go:237 用 0.7、record_query.go:115 用 0.95 查重，代码默认 0 表示「不过滤」。同一个检索函数在三条链上有三种语义。
		 3. 设计动机：Qdrant 新版 /points/query 与老版 /points/search 请求体不同，这里先按新接口构造，失败再拼一套 legacy body（client.go:143-149），是一段兼容双版本的胶水。
	*/
	reqBody := qdrantQueryRequest{Query: vec, Limit: limit, ScoreThreshold: thr, WithPayload: true, Filter: filter, WithVector: c.cfg.MMREnabled}
	buf, _ := json.Marshal(reqBody)

	call := func(url string, body []byte) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		tracing.InjectTraceparent(ctx, req)
		return c.httpw.Do(req)
	}

	urlQuery := fmt.Sprintf("%s/collections/%s/points/query", c.base, collection)
	resp, err := call(urlQuery, buf)
	if err != nil {
		ometrics.RecordVectorSearchMetrics(collection, "error", time.Since(start).Seconds())
		return nil, err
	}
	defer resp.Body.Close()
	/*
		[CH08][!坑点] 只要第一个请求不是 200，就无条件再打一次老接口——401、403、500 与 404 待遇相同，都会变成第二次请求。
		 1. 触发条件：Qdrant 版本老（没有 /points/query）时回退是正常的；但 token 错、集合不存在、过滤器写错时也会回退，第二次换一套 body 再失败一次，最后只返回 qdrant status %d（client.go:159），真正原因被吞掉。
		 2. 静默后果：两次请求都记 metrics（client.go:133 与 :153 记 error），一次逻辑检索在监控里留下两条错误样本，「接口不存在」和「鉴权失败」混成同一个指标。
		 3. 业界对照：Elasticsearch/OpenAI 客户端都是能力探测一次后固定端点，4xx 直接抛出不重试，因为 4xx 是确定性错误；这里把 4xx 当成「可能不支持」。
		 4. 自研规避：只对 404/405 回退，其余直接返回；或者在 Initialize 里探一次 /points/query，把结果存成 bool。
	*/
	if resp.StatusCode != http.StatusOK {
		// fallback to /points/search
		// 回退到 /points/search
		urlSearch := fmt.Sprintf("%s/collections/%s/points/search", c.base, collection)
		// map to search payload {vector: ...}
		// 映射为 search 请求体 {vector: ...}
		legacy := map[string]any{"vector": vec, "limit": limit, "with_payload": true, "with_vector": c.cfg.MMREnabled}
		if threshold > 0 {
			legacy["score_threshold"] = threshold
		}
		if filter != nil {
			legacy["filter"] = filter
		}
		buf2, _ := json.Marshal(legacy)
		resp2, err2 := call(urlSearch, buf2)
		if err2 != nil {
			ometrics.RecordVectorSearchMetrics(collection, "error", time.Since(start).Seconds())
			return nil, fmt.Errorf("qdrant query/search failed: %w", err2)
		}
		defer resp2.Body.Close()
		if resp2.StatusCode != http.StatusOK {
			ometrics.RecordVectorSearchMetrics(collection, "error", time.Since(start).Seconds())
			return nil, fmt.Errorf("qdrant status %d", resp2.StatusCode)
		}
		var qr qdrantSearchResponse
		if err := json.NewDecoder(resp2.Body).Decode(&qr); err != nil {
			ometrics.RecordVectorSearchMetrics(collection, "error", time.Since(start).Seconds())
			return nil, err
		}
		ometrics.RecordVectorSearchMetrics(collection, "ok", time.Since(start).Seconds())
		return qr.Result, nil
	}
	// Try to decode as query response first (nested structure)
	// 先尝试按 query response 解析（嵌套结构）
	var qr qdrantQueryResponse
	if err := json.NewDecoder(resp.Body).Decode(&qr); err != nil {
		ometrics.RecordVectorSearchMetrics(collection, "error", time.Since(start).Seconds())
		return nil, err
	}
	ometrics.RecordVectorSearchMetrics(collection, "ok", time.Since(start).Seconds())
	return qr.Result.Points, nil
}

// Upsert inserts or updates one or more points into a collection
// Upsert 向集合中插入或更新一个或多个 point
func (c *Client) Upsert(ctx context.Context, collection string, points []UpsertItem) (*UpsertResponse, error) {
	if c == nil || !c.cfg.Enabled {
		return nil, fmt.Errorf("vectordb: upsert called while disabled")
	}

	// Start tracing span for vector upsert
	// 为向量 upsert 开启 tracing span
	url := fmt.Sprintf("%s/collections/%s/points", c.base, collection)
	ctx, span := tracing.StartHTTPSpan(ctx, "PUT", url)
	defer span.End()

	body := map[string]any{
		"points": points,
	}
	buf, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(buf))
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
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("qdrant upsert status %d", resp.StatusCode)
	}
	var r UpsertResponse
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, err
	}
	return &r, nil
}

// UpsertTaskEmbedding helper for inserting a query/answer embedding into TaskEmbeddings collection
// UpsertTaskEmbedding 把查询/答案的 embedding 写入 TaskEmbeddings 集合的辅助函数
/*
[CH08][跳过] 从 UpsertTaskEmbedding 到文件尾的三个 Search* 包装都是薄壳：拼 payload、选集合、塞默认条数，没有隐藏逻辑。
 1. 值得记的只有一件：point 的 ID 是 uuid.New().String()（client.go:222），不是 qa_id 也不是任何业务键；同一条记忆重复写入不会覆盖，只会多一个 point，去重全靠写入前的 0.95 相似度检查。
 2. 第二个细节：UpsertSummaryEmbedding（client.go:233）在 Summaries 为空时回退写进 TaskEmbeddings，摘要会和问答混在同一个集合；默认配置 summaries 有值不会触发，改了配置就会。
*/
func (c *Client) UpsertTaskEmbedding(ctx context.Context, vec []float32, payload map[string]any) (*UpsertResponse, error) {
	p := UpsertItem{
		ID:      uuid.New().String(),
		Vector:  vec,
		Payload: payload,
	}
	return c.Upsert(ctx, c.cfg.TaskEmbeddings, []UpsertItem{p})
}

// UpsertSummaryEmbedding inserts a summary into the configured summaries collection
// Falls back to TaskEmbeddings if Summaries collection is not configured.
// UpsertSummaryEmbedding 把摘要写入配置的 summaries 集合
// 未配置 Summaries 集合时回退到 TaskEmbeddings。
func (c *Client) UpsertSummaryEmbedding(ctx context.Context, vec []float32, payload map[string]any) (*UpsertResponse, error) {
	collection := c.cfg.Summaries
	if collection == "" {
		collection = c.cfg.TaskEmbeddings
	}
	p := UpsertItem{
		ID:      uuid.New().String(),
		Vector:  vec,
		Payload: payload,
	}
	return c.Upsert(ctx, collection, []UpsertItem{p})
}

// Convert to ContextItem format
// 转换为 ContextItem 格式
func contextItems(points []qdrantPoint) []ContextItem {
	items := make([]ContextItem, 0, len(points))
	for _, point := range points {
		// Add point ID to payload for deduplication
		// 把 point ID 加入 payload 以便去重
		payload := point.Payload
		if payload == nil {
			payload = make(map[string]any)
		}
		// Include Qdrant point ID for strong deduplication
		// 带上 Qdrant point ID 以实现强去重
		if point.ID != nil {
			payload["_point_id"] = fmt.Sprintf("%v", point.ID)
		}

		item := ContextItem{
			Score:   point.Score,
			Payload: payload,
		}
		if len(point.Vector) > 0 {
			v := make([]float32, len(point.Vector))
			for i, f := range point.Vector {
				v[i] = float32(f)
			}
			item.Vector = v
		}
		items = append(items, item)
	}
	return items
}

// GetSessionContextSemanticByEmbedding performs semantic search filtered by session ID
// This method accepts a pre-computed embedding to keep the vectordb layer independent of embeddings service
// GetSessionContextSemanticByEmbedding 按 session ID 过滤做语义检索
// 该方法接收预先算好的 embedding，使 vectordb 层不依赖 embeddings 服务
func (c *Client) GetSessionContextSemanticByEmbedding(ctx context.Context, embedding []float32, sessionID string, tenantID string, limit int, threshold float64) ([]ContextItem, error) {
	if c == nil || !c.cfg.Enabled {
		return nil, nil
	}

	// Build Qdrant-compliant filter with "must" clauses
	// 构建符合 Qdrant 规范的 "must" 条件过滤器
	mustClauses := []map[string]any{
		{
			"key": "session_id",
			"match": map[string]any{
				"value": sessionID,
			},
		},
	}

	// Add tenant filter if provided (for future multi-tenancy)
	// 提供了 tenant 时加上租户过滤（为将来多租户预留）
	if tenantID != "" {
		mustClauses = append(mustClauses, map[string]any{
			"key": "tenant_id",
			"match": map[string]any{
				"value": tenantID,
			},
		})
	}

	// Create proper Qdrant filter structure
	// 构建规范的 Qdrant 过滤器结构
	filter := map[string]any{
		"must": mustClauses,
	}

	// Use provided limit or fall back to config
	// 使用传入的 limit，否则回退到配置值
	topK := limit
	if topK <= 0 {
		topK = c.cfg.TopK
	}

	// Search with embedding and filter
	// 带 embedding 和 filter 执行检索
	points, err := c.search(ctx, c.cfg.TaskEmbeddings, embedding, topK, threshold, filter)
	if err != nil {
		return nil, err
	}

	return contextItems(points), nil
}

// SearchSummaries performs semantic search in the summaries collection
// SearchSummaries 在 summaries 集合中做语义检索
func (c *Client) SearchSummaries(ctx context.Context, embedding []float32, sessionID string, tenantID string, limit int, threshold float64) ([]ContextItem, error) {
	if c == nil || !c.cfg.Enabled || c.cfg.Summaries == "" {
		return nil, nil
	}

	// Build Qdrant-compliant filter with "must" clauses
	// 构建符合 Qdrant 规范的 "must" 条件过滤器
	mustClauses := []map[string]any{
		{
			"key": "session_id",
			"match": map[string]any{
				"value": sessionID,
			},
		},
	}

	// Add tenant filter if provided
	// 提供了 tenant 时再加上租户过滤
	if tenantID != "" {
		mustClauses = append(mustClauses, map[string]any{
			"key": "tenant_id",
			"match": map[string]any{
				"value": tenantID,
			},
		})
	}

	// Create proper Qdrant filter structure
	// 构建规范的 Qdrant 过滤器结构
	filter := map[string]any{
		"must": mustClauses,
	}

	// Use provided limit or fall back to config
	// 使用传入的 limit，否则回退到配置值
	topK := limit
	if topK <= 0 {
		topK = 3 // Default to 3 summaries 注：默认取 3 条摘要
	}

	// Search with embedding and filter
	// 带 embedding 和 filter 执行检索
	points, err := c.search(ctx, c.cfg.Summaries, embedding, topK, threshold, filter)
	if err != nil {
		return nil, err
	}

	return contextItems(points), nil
}

// SearchDecompositionPatterns performs semantic search in the decomposition_patterns collection filtered by session
// SearchDecompositionPatterns 在 decomposition_patterns 集合中按 session 做语义检索
func (c *Client) SearchDecompositionPatterns(ctx context.Context, embedding []float32, sessionID string, tenantID string, limit int, threshold float64) ([]ContextItem, error) {
	if c == nil || !c.cfg.Enabled {
		return nil, nil
	}

	// Build Qdrant filter for session (and optional tenant)
	// 构建按 session（及可选 tenant）的 Qdrant 过滤器
	mustClauses := []map[string]any{
		{
			"key": "session_id",
			"match": map[string]any{
				"value": sessionID,
			},
		},
	}
	if tenantID != "" {
		mustClauses = append(mustClauses, map[string]any{
			"key": "tenant_id",
			"match": map[string]any{
				"value": tenantID,
			},
		})
	}
	filter := map[string]any{
		"must": mustClauses,
	}

	topK := limit
	if topK <= 0 {
		topK = c.cfg.TopK
	}

	// Hardcode collection name for now to keep API simple
	// 暂时写死集合名，以保持 API 简单
	/*
		[CH08][→下一站] 文件最后一行的集合名是写死的 decomposition_patterns，它是这个客户端里唯一不属于「任务记忆」的集合，也是通往 supervisor 记忆的入口。
		 1. 这一层到此为止：它只负责把向量发出去、把结果收回来，不理解 payload 里哪个字段是答案、哪个是时间戳。
		 2. 下一站：go/orchestrator/internal/vectordb/search.go —— 同一个包里的另一条读路径，用 Scroll 而不是向量检索，专门取「最近的」。
	*/
	const collection = "decomposition_patterns"
	points, err := c.search(ctx, collection, embedding, topK, threshold, filter)
	if err != nil {
		return nil, err
	}

	return contextItems(points), nil
}
