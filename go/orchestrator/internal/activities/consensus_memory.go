package activities

import (
	"context"
	"fmt"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/embeddings"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/vectordb"
)

// PersistDebateConsensusInput stores the outcome of a debate
// PersistDebateConsensusInput 用于存储一次 debate 的结果
type PersistDebateConsensusInput struct {
	SessionID        string         `json:"session_id"`
	Topic            string         `json:"topic"`            // Original query/topic 注：原始查询/主题
	WinningPosition  string         `json:"winning_position"` // The consensus or winning argument 注：共识或胜出的论点
	ConsensusReached bool           `json:"consensus_reached"`
	Confidence       float64        `json:"confidence"`
	Positions        []string       `json:"positions"` // All debate positions 注：全部辩论立场
	Metadata         map[string]any `json:"metadata"`
}

// PersistDebateConsensusResult indicates storage success
// PersistDebateConsensusResult 表示存储是否成功
type PersistDebateConsensusResult struct {
	Stored bool   `json:"stored"`
	Error  string `json:"error,omitempty"`
}

// PersistDebateConsensus stores debate outcomes in the Summaries collection
// Uses type="consensus" to distinguish from other summaries (Phase 3)
// PersistDebateConsensus 将 debate 结果存入 Summaries collection
// 用 type="consensus" 与其他 summaries 区分（Phase 3）
func PersistDebateConsensus(ctx context.Context, in PersistDebateConsensusInput) (PersistDebateConsensusResult, error) {
	svc := embeddings.Get()
	vdb := vectordb.Get()

	// [SG2:go6.consensus.persist-as-vector] 共识不进业务表：拼成「Topic 与 Consensus」一段文本做 embedding，写进摘要集合的一个点，靠语义相似度而不是外键挂到历史上；类型字段是区分共识与普通摘要的唯一标记。
	// 合并调用方 Metadata 时跳过 type 与 session_id 两个键，防止同名键把分类覆盖掉；检索侧必须带 type=consensus 过滤，否则会把摘要当共识读出来，类型名写错就永远检索不到。
	if svc == nil || vdb == nil {
		return PersistDebateConsensusResult{Stored: false, Error: "services unavailable"}, nil
	}

	// Create a searchable text from the consensus
	// 用 consensus 生成可检索的文本
	// [SG2:go6.consensus.optional-deps] 向量服务或向量库任一为空就返回「未存储 + services unavailable」，不返回 error；调用方把这次活动设成一次尝试、五秒超时、丢弃返回值，所以记忆缺失对辩论结果完全透明。
	// embedding 失败与 upsert 失败两条分支也是同样的形状，只把错误塞进结果字段；没有向量库的环境照样能跑辩论，代价是写失败既不告警也没有指标，只能翻日志。
	searchableText := fmt.Sprintf("Topic: %s\nConsensus: %s", in.Topic, in.WinningPosition)

	// Generate embedding for semantic retrieval
	// 生成 embedding 以支持语义检索
	vec, err := svc.GenerateEmbedding(ctx, searchableText, "")
	if err != nil {
		return PersistDebateConsensusResult{Stored: false, Error: err.Error()}, nil
	}

	// Build payload with consensus metadata
	// 构造带 consensus 元数据的 payload
	payload := map[string]any{
		"type":              "consensus", // IMPORTANT: Identifies this as consensus memory 注：IMPORTANT: 标记此条为 consensus memory
		"session_id":        in.SessionID,
		"topic":             in.Topic,
		"winning_position":  in.WinningPosition,
		"consensus_reached": in.ConsensusReached,
		"confidence":        in.Confidence,
		"timestamp":         time.Now().Unix(),
		"searchable_text":   searchableText,
	}

	// Add positions if provided
	// 若提供了 positions 则一并写入
	if len(in.Positions) > 0 {
		payload["positions"] = in.Positions
		payload["num_positions"] = len(in.Positions)
	}

	// Merge additional metadata
	// 合并额外的 metadata
	for k, v := range in.Metadata {
		if k != "type" && k != "session_id" { // Protect critical keys 注：保护关键 key
			payload[k] = v
		}
	}

	// Store in Summaries collection (reusing existing infrastructure)
	// This avoids creating a new collection and maintains compatibility
	// 存入 Summaries collection（复用现有基础设施）
	// 这样无需新建 collection，并保持兼容
	if _, err := vdb.UpsertSummaryEmbedding(ctx, vec, payload); err != nil {
		return PersistDebateConsensusResult{Stored: false, Error: err.Error()}, nil
	}

	return PersistDebateConsensusResult{Stored: true}, nil
}

// FetchConsensusMemoryInput retrieves past consensus decisions
// FetchConsensusMemoryInput 用于检索历史 consensus 决策
type FetchConsensusMemoryInput struct {
	Query     string  `json:"query"`      // Current topic/query 注：当前主题/查询
	SessionID string  `json:"session_id"` // Optional: filter by session 注：可选：按 session 过滤
	Threshold float64 `json:"threshold"`  // Similarity threshold 注：相似度阈值
	TopK      int     `json:"top_k"`      // Max results 注：返回条数上限
}

// FetchConsensusMemoryResult contains relevant past consensus decisions
// FetchConsensusMemoryResult 包含相关的历史 consensus 决策
type FetchConsensusMemoryResult struct {
	Items []ConsensusItem `json:"items"`
}

// ConsensusItem represents a past consensus decision
// ConsensusItem 表示一条历史 consensus 决策
type ConsensusItem struct {
	Topic            string  `json:"topic"`
	WinningPosition  string  `json:"winning_position"`
	Confidence       float64 `json:"confidence"`
	ConsensusReached bool    `json:"consensus_reached"`
	Similarity       float64 `json:"similarity"`
	Timestamp        int64   `json:"timestamp"`
}

// FetchConsensusMemory retrieves similar past consensus decisions
// This helps inform future debates with historical context (Phase 3)
// FetchConsensusMemory 检索相似的历史 consensus 决策
// 借助历史 context 为后续 debate 提供参考（Phase 3）
func FetchConsensusMemory(ctx context.Context, in FetchConsensusMemoryInput) (FetchConsensusMemoryResult, error) {
	svc := embeddings.Get()
	vdb := vectordb.Get()

	if svc == nil || vdb == nil || in.Query == "" {
		return FetchConsensusMemoryResult{Items: nil}, nil
	}

	// Generate embedding for the query
	// 为查询生成 embedding
	// [SG2:go6.consensus.fetch-stub] 读取这一半是空实现：查依赖、生成一次查询向量、拼好过滤条件与默认阈值 0.7、默认取 3 条，最后仍然返回空列表；调用它永远拿不到历史共识。
	// 函数体里留着 TODO，说摘要集合还没有可用的检索方法；全仓除注册表外没有调用点，共识只写不读，每场辩论都是第一次辩论，而写入侧看起来一切正常。
	_, err := svc.GenerateEmbedding(ctx, in.Query, "")
	if err != nil {
		return FetchConsensusMemoryResult{Items: nil}, nil
	}

	// Search with type filter for consensus items
	// 带 type 过滤条件搜索 consensus 条目
	filter := map[string]any{
		"type": "consensus",
	}

	// Add session filter if provided
	// 若提供 session 则追加过滤条件
	// [SG2:go6.consensus.fetch-params] 这一段只拼检索参数：固定 type=consensus，有 session 就追加过滤，阈值缺省 0.7（比普通检索更松），条数缺省 3；读完这些也不改变结论——函数最后仍然返回空。
	// 值得记住的只有阈值语义：默认比普通检索更低的门槛，说明设计上允许「大致相关」的历史结论参与参考；其余代码没有任何执行路径会走到。
	if in.SessionID != "" {
		filter["session_id"] = in.SessionID
	}

	// Use threshold or default
	// 使用传入的 threshold，否则用默认值
	threshold := in.Threshold
	if threshold <= 0 {
		threshold = 0.7 // Lower threshold for consensus (more lenient) 注：consensus 使用更低的 threshold（更宽松）
	}

	// Determine TopK
	// 确定 TopK
	topK := in.TopK
	if topK <= 0 {
		topK = 3 // Default to top 3 consensus items 注：默认取前 3 条 consensus
	}

	// Search in the summaries collection (where consensus is stored)
	// This would need a small enhancement to the search method to support
	// searching in summaries collection, or we store in task_embeddings
	// For now, we'll document this as a future enhancement
	// 在 summaries collection 中搜索（consensus 就存放在这里）
	// 这需要对 search 方法做小幅增强，以支持在 summaries collection 中搜索，
	// 或者改为存入 task_embeddings
	// 目前先记录为后续增强

	// TODO: Add search method for summaries collection or use task_embeddings
	// TODO: 为 summaries collection 增加搜索方法，或改用 task_embeddings
	// For MVP, we can store consensus in task_embeddings with type="consensus"
	// MVP 阶段可用 type="consensus" 把 consensus 存入 task_embeddings

	return FetchConsensusMemoryResult{Items: nil}, nil
}
