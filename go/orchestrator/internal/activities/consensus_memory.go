/*
[CH18][导读] 辩论的结论最后落到这里：写进向量库，供以后相似的问题检索——不过只有写，没有读。
 1. 角色：共识记忆的存取层，两个函数一个写一个读，写的那半是完整的，读的那半是空的。
 2. 必看：写入时怎么把结论压成一段可检索文本、类型标记的作用、以及读函数末尾那段待办注释。
 3. 可跳过：过滤条件与返回条数的默认值拼装，它们属于那个还没实现的检索。
 4. 上下游：上游是辩论模式收尾时的落库活动 → 本文件 → 下游向量库的摘要集合。
*/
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
/*
[CH18][★核心] 共识不是写进业务表，而是被压成一句「主题加结论」的文本，做 embedding 后存进向量库，靠语义相似度而不是外键去关联历史。
 1. 复用的是摘要集合而不是新建集合，用类型字段区分这是共识而不是普通摘要；查询侧必须带上这个过滤条件，否则会把摘要当成共识读出来。
 2. 元数据合并时保护了类型与会话标识两个键，防止调用方传进来的同名字段把分类覆盖掉——这是「一张表存多种东西」必须留的护栏。
 3. 收益是不改表结构就能存新类型的记忆；代价是类型安全靠字符串约定，写错一个类型名就变成永远检索不到的数据。
*/
func PersistDebateConsensus(ctx context.Context, in PersistDebateConsensusInput) (PersistDebateConsensusResult, error) {
	svc := embeddings.Get()
	vdb := vectordb.Get()

	/*
		[CH18][!避坑] 记忆这类旁路能力最容易被写成硬依赖：向量库没配、embedding 服务没起，整场辩论直接失败。
		 1. 这里在两个依赖任一为空时返回「未存储」而不是错误，调用方又把这个活动设成一次尝试、五秒超时、返回值丢弃，于是记忆缺失对主流程完全透明。
		 2. 收益是部署可以分批：没有向量库的环境照样能跑辩论，只是不积累记忆；有向量库的环境自动开始积累。
		 3. 代价要认：记忆写失败没有任何告警，只有翻日志才知道某次辩论的结论没进库。
	*/
	if svc == nil || vdb == nil {
		return PersistDebateConsensusResult{Stored: false, Error: "services unavailable"}, nil
	}

	// Create a searchable text from the consensus
	// 用 consensus 生成可检索的文本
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
/*
[CH18][!防学歪] 读的这一半是空的：生成了查询向量，拼好了过滤条件，然后直接返回空列表，末尾留着待办说检索方法还没做。
 1. 全仓也没有任何调用点——共识只写不读，所谓「用历史共识指导新辩论」在当前代码里不存在；每场辩论都是第一次辩论。
 2. 照抄会得到一个只增不减的记忆库：写入每天都在涨，检索永远是零，而监控上看起来一切正常（写入成功、无报错）。
 3. 标准做法是把写与读当成一对协议一起交付：写入时就定义好检索键与返回结构，读侧先跑通再上线写侧；只交付一半，等于给自己造了一个只进不出的黑盒。
*/
func FetchConsensusMemory(ctx context.Context, in FetchConsensusMemoryInput) (FetchConsensusMemoryResult, error) {
	svc := embeddings.Get()
	vdb := vectordb.Get()

	if svc == nil || vdb == nil || in.Query == "" {
		return FetchConsensusMemoryResult{Items: nil}, nil
	}

	// Generate embedding for the query
	// 为查询生成 embedding
	_, err := svc.GenerateEmbedding(ctx, in.Query, "")
	if err != nil {
		return FetchConsensusMemoryResult{Items: nil}, nil
	}

	// Search with type filter for consensus items
	// 带 type 过滤条件搜索 consensus 条目
	/*
		[CH18][跳过] 此处到函数末尾是检索参数的拼装——过滤条件、相似度阈值默认值、返回条数默认值，以及一段说明为什么还没实现的注释，阅读时直接跳过。
		 1. 值得记的只有阈值语义：共识检索默认用比普通检索更低的相似度门槛，说明设计上允许「大致相关」的历史结论参与参考。
		 2. 结论：这一段没有任何执行路径会走到，跳过它不影响理解共识怎么落库。
	*/
	filter := map[string]any{
		"type": "consensus",
	}

	// Add session filter if provided
	// 若提供 session 则追加过滤条件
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
