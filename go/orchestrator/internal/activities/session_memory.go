package activities

import (
	"context"
	"fmt"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/streaming"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/vectordb"
	"go.temporal.io/sdk/activity"
)

// FetchSessionMemoryInput requests session-scoped context items
// FetchSessionMemoryInput 是按 session 维度拉取 context 条目的入参。
type FetchSessionMemoryInput struct {
	SessionID string `json:"session_id"`
	TenantID  string `json:"tenant_id"`
	TopK      int    `json:"top_k"`
}

// FetchSessionMemoryResult contains retrieved items for merging
// FetchSessionMemoryResult 包含用于合并的检索结果
type FetchSessionMemoryResult struct {
	Items []map[string]any `json:"items"`
}

// FetchSessionMemory fetches recent items for a session from Qdrant
// FetchSessionMemory 从 Qdrant 拉取该 session 最近的条目。
/*
[CH08][导读] 73 行，一个函数：把所有能错的都吞掉，返回一个可能为空的列表，顺手发一条事件；这里没有 Redis，也没有 Postgres。
 1. 角色：session 维度的记忆读取入口，被 FetchHierarchicalMemory（RecentTopK）和 workflow 的降级分支（TopK 20）调用。
 2. 必看：vdb == nil 与 SessionID 为空的早退（session_memory.go:32-34）、err 分支返回空列表加 nil（:36-42）、activity.GetInfo 发事件（:55-66）。
 3. 可跳过：两个 metrics 分支（hit/miss），它们只影响监控面板，不影响返回内容。
 4. 上下游：上游 workflows/strategies/react.go:145、simple_workflow.go:152 → 本文件 → 下游 vectordb/search.go::GetSessionContext（Scroll，不是向量检索）。
*/
func FetchSessionMemory(ctx context.Context, in FetchSessionMemoryInput) (FetchSessionMemoryResult, error) {
	vdb := vectordb.Get()
	if vdb == nil || in.SessionID == "" {
		return FetchSessionMemoryResult{Items: nil}, nil
	}
	/*
		[CH08][★核心] 这个函数的名字容易让人以为它在读 Redis 的 session 或 Postgres 的会话表，实际它读的是 Qdrant 的 task_embeddings——和语义检索同一个集合，只是不走向量。
		 1. 数据来源：GetSessionContext（search.go:154）只按 session_id（可选 tenant_id）过滤，Scroll 一批再按 payload timestamp 排序，所以「session 记忆」= 这个 session 写过向量库的问答。
		 2. 与 Redis 的边界：Redis 里的 session 是流式事件和临时 blob（GLOBAL_FACTS 第 19 条），Postgres 里是 sessions/task_executions 业务事实；两者都不参与记忆召回。换句话说，一个从来没写进 Qdrant 的 session，即使 Postgres 里有完整对话，也召回不到任何记忆。
		 3. 字段变形：Qdrant 的 payload map 原样返回（session_memory.go:68-71），不做任何裁剪或改名；于是 chunk_text、is_chunked、qa_id 这些写入端内部字段会一路带到 prompt。
		 4. 状态落点：无。返回值只活在这次 activity 里，不落库也不缓存。
	*/
	items, err := vdb.GetSessionContext(ctx, in.SessionID, in.TenantID, in.TopK)
	if err != nil {
		// Record metrics for failed fetch (miss)
		// 拉取失败（miss）时记录 metrics。
		metrics.MemoryFetches.WithLabelValues("session", "qdrant", "miss").Inc()
		metrics.MemoryItemsRetrieved.WithLabelValues("session", "qdrant").Observe(0)
		return FetchSessionMemoryResult{Items: nil}, nil
	}

	// Record metrics based on whether we found items
	// 按是否命中条目分别记录 metrics。
	if len(items) == 0 {
		metrics.MemoryFetches.WithLabelValues("session", "qdrant", "miss").Inc()
	} else {
		metrics.MemoryFetches.WithLabelValues("session", "qdrant", "hit").Inc()
	}
	metrics.MemoryItemsRetrieved.WithLabelValues("session", "qdrant").Observe(float64(len(items)))

	// Emit a friendly memory retrieval event
	// 发一条面向用户的 memory 检索 event。
	/*
		[CH08][!坑点] 每次记忆召回都会发一条 PROGRESS 事件，文案是「Looking up past notes (N found)」；这是用户能看到的唯一记忆痕迹，也是事件总线上的噪声来源。
		 1. 触发条件：只要在 activity 上下文里调用就发（session_memory.go:55），包括 FetchHierarchicalMemory 内部的 recent 分支——所以 React 一次召回会发一条，supervisor 一次召回也会发一条。
		 2. 后果：在没有命中时也发（N=0），前端会闪一下「查到 0 条」；这类事件走 Publish 进 Redis Stream 并落库（event_logs 对未列出类型默认落库），高频召回会污染事件历史。
		 3. 设计动机：让用户知道系统在翻旧账而不是卡住，属于 UX 补偿；代价是把内部实现细节（「笔记」）暴露成了产品文案。
		 4. 规避：只在 hits > 0 时发，或者把 metrics 和事件统一成一个带 hits 计数的结构化事件。
	*/
	if info := activity.GetInfo(ctx); info.WorkflowExecution.ID != "" {
		wfID := info.WorkflowExecution.ID
		msg := fmt.Sprintf("Looking up past notes (%d found)", len(items))
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventProgress),
			AgentID:    "memory",
			Message:    msg,
			Payload:    map[string]any{"operation": "fetch", "hits": len(items)},
			Timestamp:  time.Now(),
		})
	}

	out := make([]map[string]any, 0, len(items))
	for _, it := range items {
		out = append(out, it.Payload)
	}
	/*
		[CH08][→下一站] 函数到此结束：一批 payload、零个错误、一条事件。Qdrant 这条线到这里就闭环了。
		 1. 这条线的全貌：写入靠 workflow 末尾的 RecordQuery，读出靠本文件与 semantic_memory_chunked.go，中间没有任何持久化业务语义的层。
		 2. 下一站：go/orchestrator/internal/activities/memory_extract.go —— 换一套完全不同的存储：不写向量库，写磁盘上的 markdown，而且写之前要先问 LLM「这事值不值得记」。
	*/
	return FetchSessionMemoryResult{Items: out}, nil
}
