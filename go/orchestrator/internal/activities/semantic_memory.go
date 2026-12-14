package activities

import (
	"context"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/embeddings"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/vectordb"
)

// FetchSemanticMemoryInput requests semantic search within a session
// FetchSemanticMemoryInput 用于在指定 session 内发起 semantic search
type FetchSemanticMemoryInput struct {
	Query     string  `json:"query"`      // The query to generate embedding from 注：用于生成 embedding 的 query
	SessionID string  `json:"session_id"` // Session to filter by 注：用于过滤的 session
	TenantID  string  `json:"tenant_id"`  // Tenant ID (for future multi-tenancy) 注：tenant ID（为后续多租户预留）
	Threshold float64 `json:"threshold"`  // Similarity threshold (0.0-1.0) 注：相似度阈值（0.0-1.0）
	TopK      int     `json:"top_k"`      // Maximum results to return 注：返回结果的最大条数
}

// FetchSemanticMemoryResult contains semantically similar items
// FetchSemanticMemoryResult 包含语义相似的条目
type FetchSemanticMemoryResult struct {
	Items []map[string]any `json:"items"`
}

// FetchSemanticMemory performs semantic search for session memories
// This activity generates the embedding from the query and calls the vectordb layer
// It now supports chunked content aggregation for better handling of long Q&A pairs
// FetchSemanticMemory 对 session memory 执行 semantic search
// 该 activity 先由 query 生成 embedding，再调用 vectordb 层
// 现已支持 chunked 内容聚合，便于处理较长的 Q&A 对
func FetchSemanticMemory(ctx context.Context, in FetchSemanticMemoryInput) (FetchSemanticMemoryResult, error) {
	// Delegate to the chunked version which handles both chunked and non-chunked content
	// 委托给 chunked 版本，它同时处理 chunked 与非 chunked 内容
	return FetchSemanticMemoryChunked(ctx, in)
}

// FetchHierarchicalMemoryInput combines recent and semantic retrieval
// FetchHierarchicalMemoryInput 组合 recent 与 semantic 两种检索
type FetchHierarchicalMemoryInput struct {
	Query        string  `json:"query"`          // For semantic search 注：用于 semantic search
	SessionID    string  `json:"session_id"`     // Session identifier 注：session 标识
	TenantID     string  `json:"tenant_id"`      // Tenant ID 注：tenant ID
	RecentTopK   int     `json:"recent_top_k"`   // Recent items from session 注：来自 session 的 recent 条目数
	SemanticTopK int     `json:"semantic_top_k"` // Semantic items 注：semantic 条目数
	SummaryTopK  int     `json:"summary_top_k"`  // Summary items (default: 3) 注：summary 条目数（默认 3）
	Threshold    float64 `json:"threshold"`      // Semantic similarity threshold 注：语义相似度阈值
}

// FetchHierarchicalMemoryResult contains deduplicated memory items
// FetchHierarchicalMemoryResult 包含去重后的 memory 条目
type FetchHierarchicalMemoryResult struct {
	Items   []map[string]any `json:"items"`
	Sources map[string]int   `json:"sources"` // Count by source type 注：按来源类型计数
}

// FetchHierarchicalMemory combines recent session memory with semantic search
// This provides both temporal relevance (recent) and semantic relevance
// FetchHierarchicalMemory 将 recent session memory 与 semantic search 合并
// 同时提供时间相关性（recent）与语义相关性
func FetchHierarchicalMemory(ctx context.Context, in FetchHierarchicalMemoryInput) (FetchHierarchicalMemoryResult, error) {
	result := FetchHierarchicalMemoryResult{
		Items:   make([]map[string]any, 0),
		Sources: make(map[string]int),
	}

	// Fetch recent items from session
	// 从 session 抓取 recent 条目
	if in.RecentTopK > 0 {
		// [SG2:cross.memory-merge] recent 排在 semantic 前面，而且这里的 error 被下划线丢掉；取不到时返回空列表加 nil error，调用方分不出「没有记忆」和「取记忆失败」。
		// 三路都拼完后只保留前 10 条（maxTotal），所以顺序决定谁被砍：recent 一定全留，summary 最后拼、最先被丢，但它的 embedding 已经花掉了。
		recentResult, _ := FetchSessionMemory(ctx, FetchSessionMemoryInput{
			SessionID: in.SessionID,
			TenantID:  in.TenantID,
			TopK:      in.RecentTopK,
		})

		// Record metrics for recent fetch (from Qdrant via FetchSessionMemory)
		// 记录 recent 抓取的 metrics（数据经 FetchSessionMemory 从 Qdrant 取得）
		if len(recentResult.Items) == 0 {
			metrics.MemoryFetches.WithLabelValues("hierarchical-recent", "qdrant", "miss").Inc()
		} else {
			metrics.MemoryFetches.WithLabelValues("hierarchical-recent", "qdrant", "hit").Inc()
		}
		metrics.MemoryItemsRetrieved.WithLabelValues("hierarchical-recent", "qdrant").Observe(float64(len(recentResult.Items)))

		// Add recent items with source marker
		// 添加 recent 条目并打上来源标记
		for _, item := range recentResult.Items {
			if item != nil {
				item["_source"] = "recent"
				result.Items = append(result.Items, item)
				result.Sources["recent"]++
			}
		}
	}

	// Build dedup keys from recent items (prefer point ID, fallback to composite key)
	// 由 recent 条目构建去重 key（优先 point ID，退化时用 composite key）
	seen := make(map[string]bool)

	// Fetch semantic items if query provided
	// 若提供了 query 则抓取 semantic 条目
	if in.SemanticTopK > 0 && in.Query != "" {
		semanticResult, _ := FetchSemanticMemory(ctx, FetchSemanticMemoryInput{
			Query:     in.Query,
			SessionID: in.SessionID,
			TenantID:  in.TenantID,
			Threshold: in.Threshold,
			TopK:      in.SemanticTopK,
		})
		for _, item := range result.Items {
			if key := memoryDedupKey(item); key != "" {
				seen[key] = true
			}
		}

		// Add non-duplicate semantic items
		// 添加未重复的 semantic 条目
		for _, item := range semanticResult.Items {
			if item != nil {
				// Build dedup key using same logic
				// 使用相同逻辑构建去重 key
				key := memoryDedupKey(item)

				isDuplicate := false
				if key != "" && seen[key] {
					isDuplicate = true
				}

				if !isDuplicate {
					item["_source"] = "semantic"
					result.Items = append(result.Items, item)
					result.Sources["semantic"]++
					if key != "" {
						seen[key] = true
					}
				} else {
					result.Sources["duplicate"]++
				}
			}
		}
	}

	// Fetch summaries if we have a query and vector db is configured
	// Summaries provide compressed historical context
	// 在有 query 且 vector db 已配置时抓取 summaries
	// summaries 提供压缩后的历史 context
	// [SG2:act2.memory.summary-needs-semantic] 这一段的门是 SemanticTopK，不是 SummaryTopK：把语义检索关成 0，摘要这一路也一起关了。
	// SummaryTopK 只决定取几条、缺省填 3，不决定取不取；只想要摘要的调用方把它调多大都进不来。
	if in.Query != "" && in.SemanticTopK > 0 {
		// [SG2:ch.semantic-memor.001] summary 分支要求 Query 非空且 SemanticTopK 大于 0，并且会为同一条 query 再生成一次 embedding——召回一次记忆，embedding 调用两次。
		// 条件：只有 vectordb 与 embeddings 都初始化、且 Summaries 集合名非空时才进入（semantic_memory.go:151）；默认 shannon.yaml 的 summaries 有值，但 vector.enabled 是 false，所以整段默认不执行。
		// 重复成本：FetchSemanticMemoryChunked 已经为这条 query embed 过一次（semantic_memory_chunked.go:34），这里再 embed 一次（semantic_memory.go:154）；embedding 有 LRU 缓存（embeddings/cache.go），命中时是内存查询，冷启动时是两次网络调用。
		vdb := vectordb.Get()
		embSvc := embeddings.Get()
		if vdb != nil && embSvc != nil && vdb.GetConfig().Summaries != "" {
			// Generate embedding for query
			// 为 query 生成 embedding
			vec, err := embSvc.GenerateEmbedding(ctx, in.Query, "")
			if err == nil {
				// Use configured summary limit or default to 3
				// 使用配置的 summary 上限，未配置时默认 3
				summaryLimit := in.SummaryTopK
				if summaryLimit <= 0 {
					summaryLimit = 3
				}
				summaries, _ := vdb.SearchSummaries(ctx, vec, in.SessionID, in.TenantID, summaryLimit, in.Threshold)

				// Add summaries with source marker and dedup
				// 添加 summaries，打上来源标记并去重
				for _, summary := range summaries {
					if summary.Payload != nil {
						// Build dedup key
						// 构建去重 key
						key := ""
						if id, ok := summary.Payload["summary_id"].(string); ok && id != "" {
							key = "summary_" + id
						} else if content, ok := summary.Payload["content"].(string); ok {
							runes := []rune(content)
							if len(runes) > 50 {
								key = "summary_" + string(runes[:50])
							} else {
								key = "summary_" + content
							}
						}

						// Skip if already seen
						// 若已出现过则跳过
						if key != "" && seen[key] {
							continue
						}

						summary.Payload["_source"] = "summary"
						result.Items = append(result.Items, summary.Payload)
						result.Sources["summary"]++

						if key != "" {
							seen[key] = true
						}
					}
				}
			}
		}
	}

	// Limit total items to prevent context explosion
	// 限制条目总数，避免 context 爆炸
	// [SG2:ch.semantic-memor.002] 十条是这个函数的硬上限，它不是为了省钱，而是为了不让一个长 session 把 prompt 撑爆；代价是「谁被挤掉」由拼接顺序决定。
	// 机制：截断发生在所有来源都拼完之后（semantic_memory.go:204-206），顺序是 recent → semantic → summary，所以 recent 一定全留，summary 一定最先被砍。
	// 数值来源：React/simple 传 RecentTopK=5、SemanticTopK=5（react.go:124-125），加上 summary 默认 3（client.go:372），总供给 13 条，稳定溢出 3 条。
	maxTotal := 10
	if len(result.Items) > maxTotal {
		result.Items = result.Items[:maxTotal]
	}

	return result, nil
}

// memoryDedupKey builds a dedup key for a memory item
// Priority: point ID, then id, then composite key (query + first 100 chars of answer)
// memoryDedupKey 为 memory 条目构建去重 key：优先 point ID，其次 id，最后退化为 query 加 answer 前 100 个字符。
func memoryDedupKey(item map[string]any) string {
	// [SG2:ch.semantic-memor.003] 去重键有三级退化：_point_id → id → query 加 answer 前 100 字；每一级都只在特定写入形态下成立，混用时会漏判。
	// 第一级：_point_id 不是 Qdrant 原生字段，是 client.go:260 在 contextItems 里塞进 payload 的；所以同一个 point 无论从 recent 还是 semantic 取回，key 都一致——这是唯一可靠的去重路径。
	// 第二级：payload 里的 id 字段只有部分写入端会写（record_query.go 不写），实际很少命中。
	if pid, ok := item["_point_id"].(string); ok && pid != "" {
		return pid
	}
	if id, ok := item["id"].(string); ok && id != "" {
		return id
	}
	key, _ := item["query"].(string)
	if a, ok := item["answer"].(string); ok {
		if runes := []rune(a); len(runes) > 100 {
			a = string(runes[:100])
		}
		key += "_" + a
	}
	return key
}
