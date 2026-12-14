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
func FetchSessionMemory(ctx context.Context, in FetchSessionMemoryInput) (FetchSessionMemoryResult, error) {
	vdb := vectordb.Get()
	if vdb == nil || in.SessionID == "" {
		return FetchSessionMemoryResult{Items: nil}, nil
	}
	// [SG2:ch.session-memory.001] 这个函数的名字容易让人以为它在读 Redis 的 session 或 Postgres 的会话表，实际它读的是 Qdrant 的 task_embeddings——和语义检索同一个集合，只是不走向量。
	// 数据来源：GetSessionContext（search.go:154）只按 session_id（可选 tenant_id）过滤，Scroll 一批再按 payload timestamp 排序，所以「session 记忆」= 这个 session 写过向量库的问答。
	// 与 Redis 的边界：Redis 里的 session 是流式事件和临时 blob（GLOBAL_FACTS 第 19 条），Postgres 里是 sessions/task_executions 业务事实；两者都不参与记忆召回。换句话说，一个从来没写进 Qdrant 的 session，即使 Postgres 里有完整对话，也召回不到任何记忆。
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
	// [SG2:act2.session.event-needs-workflow-id] 这条 PROGRESS 事件只在能拿到 workflow ID 时发：不在 activity 上下文里调用时 GetInfo 返回空 ID，这里静默跳过，日志也不留痕。
	// 命中 0 条照样发，payload 里 hits=0；真正没发的时候前端一条都收不到，两种「没有记忆」在事件流上长得一样。
	// [SG2:ch.session-memory.002] 每次记忆召回都会发一条 PROGRESS 事件，文案是「Looking up past notes (N found)」；这是用户能看到的唯一记忆痕迹，也是事件总线上的噪声来源。
	// 触发条件：只要在 activity 上下文里调用就发（session_memory.go:55），包括 FetchHierarchicalMemory 内部的 recent 分支——所以 React 一次召回会发一条，supervisor 一次召回也会发一条。
	// 后果：在没有命中时也发（N=0），前端会闪一下「查到 0 条」；这类事件走 Publish 进 Redis Stream 并落库（event_logs 对未列出类型默认落库），高频召回会污染事件历史。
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
	return FetchSessionMemoryResult{Items: out}, nil
}
