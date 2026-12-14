package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/streaming"
	serviceerror "go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.uber.org/zap"
)

// StreamingHandler serves SSE endpoints for workflow events.
// StreamingHandler 提供 workflow event 的 SSE 端点。
type StreamingHandler struct {
	mgr     *streaming.Manager
	logger  *zap.Logger
	tclient client.Client
}

func NewStreamingHandler(mgr *streaming.Manager, logger *zap.Logger) *StreamingHandler {
	return &StreamingHandler{mgr: mgr, logger: logger}
}

// SetTemporalClient allows wiring the Temporal client after handler construction.
// SetTemporalClient 允许在构造 handler 之后再注入 Temporal client。
func (h *StreamingHandler) SetTemporalClient(c client.Client) {
	h.tclient = c
}

// RegisterRoutes registers SSE routes on the provided mux.
// RegisterRoutes 在给定的 mux 上注册 SSE 路由。
func (h *StreamingHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/stream/sse", h.handleSSE)
	mux.HandleFunc("/blob/", h.handleBlobFetch)
	h.RegisterWebSocket(mux)
}

// handleBlobFetch retrieves a blob from Redis by its key.
// GET /blob/{key} - returns the raw base64 data
// handleBlobFetch 按 key 从 Redis 取出 blob。
// GET /blob/{key} —— 返回原始 base64 数据
func (h *StreamingHandler) handleBlobFetch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	// Extract key from path: /blob/shannon:blob:workflow-id:field
	// 从路径中提取 key：/blob/shannon:blob:workflow-id:field
	key := strings.TrimPrefix(r.URL.Path, "/blob/")
	if key == "" {
		http.Error(w, `{"error":"blob key required"}`, http.StatusBadRequest)
		return
	}

	// Validate key format for security (must start with shannon:blob:)
	// 校验 key 格式以保证安全（必须以 shannon:blob: 开头）
	if !strings.HasPrefix(key, "shannon:blob:") {
		http.Error(w, `{"error":"invalid blob key format"}`, http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	data, err := h.mgr.GetBlob(ctx, key)
	if err != nil {
		h.logger.Error("Failed to fetch blob", zap.String("key", key), zap.Error(err))
		http.Error(w, `{"error":"failed to fetch blob"}`, http.StatusInternalServerError)
		return
	}

	if data == "" {
		http.Error(w, `{"error":"blob not found or expired"}`, http.StatusNotFound)
		return
	}

	// Refresh TTL since the blob is being accessed
	// blob 正被访问，刷新其 TTL
	_ = h.mgr.RefreshBlobTTL(ctx, key)

	// Return the raw base64 data
	// 返回原始 base64 数据
	w.Header().Set("Content-Type", "text/plain")
	w.Header().Set("Cache-Control", "private, max-age=604800") // 7 day cache 注：缓存 7 天
	w.Write([]byte(data))
}

// handleSSE streams events for a workflow via Server-Sent Events.
// GET /stream/sse?workflow_id=<id>
// handleSSE 通过 Server-Sent Events 推送某个 workflow 的 event。
// GET /stream/sse?workflow_id=<id>
func (h *StreamingHandler) handleSSE(w http.ResponseWriter, r *http.Request) {
	// [SG2:sse-no-auth-on-stream] admin 的 mux 没有套任何鉴权中间件：这个 handler 只从 query 取 workflow_id，取不到就 400，其余一概不看。
	// 网关的 /api/v1/stream/sse 那一跳有 auth，但 OpenAI 流式路径是直接向 admin 的 /stream/sse 发请求（虽然带上了 Authorization，admin 并不校验）。
	wf := r.URL.Query().Get("workflow_id")
	if wf == "" {
		http.Error(w, `{"error":"workflow_id required"}`, http.StatusBadRequest)
		return
	}
	// Optional: type filter (comma-separated)
	// 可选：type 过滤（逗号分隔）
	typeFilter := map[string]struct{}{}
	if s := r.URL.Query().Get("types"); s != "" {
		for t := range strings.SplitSeq(s, ",") {
			t = strings.TrimSpace(t)
			if t != "" {
				typeFilter[t] = struct{}{}
			}
		}
	}

	// Parse Last-Event-ID for resume support
	// 解析 Last-Event-ID 以支持断点续传
	var lastSeq uint64
	var lastStreamID string
	// [SG2:go6.sse.one-function-semantics] 断线续传的语义几乎全压在这一个函数里：一个 Last-Event-ID 头（也收 last_event_id 查询参数）、两种编号格式、三种起点，外加三个定时器决定这条连接什么时候死。
	// 它同时是全链路唯一把内部事件名翻成前端协议的地方：LLM_PARTIAL→thread.message.delta、LLM_OUTPUT→thread.message.completed、STREAM_END→done（正文是字面量 [DONE]），其余类型连 payload 原样透出。
	// 续传格式由 writeEvent 决定：有 StreamID 就写 id: <streamID>，否则只在 Seq>0 时写 id: <seq>，所以下一帧能不能被续上取决于上一帧是哪种事件——seq 为 0 又无 StreamID 的帧不给 id。
	lastEventID := r.Header.Get("Last-Event-ID")
	if lastEventID == "" {
		lastEventID = r.URL.Query().Get("last_event_id")
	}

	if lastEventID != "" {
		// Check if it's a Redis stream ID (contains "-")
		// 判断是否为 Redis stream ID（含 "-"）
		if strings.Contains(lastEventID, "-") {
			lastStreamID = lastEventID
			h.logger.Debug("Resume from Redis stream ID",
				zap.String("workflow_id", wf),
				zap.String("stream_id", lastStreamID))
		} else {
			// Try to parse as numeric sequence
			// 尝试按数字序列解析
			if n, err := strconv.ParseUint(lastEventID, 10, 64); err == nil {
				lastSeq = n
				h.logger.Debug("Resume from sequence",
					zap.String("workflow_id", wf),
					zap.Uint64("seq", lastSeq))
			}
		}
	}

	// SSE headers
	// SSE 响应头
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Keep-Alive", "timeout=65")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	marshal := func(v any) []byte {
		b, err := json.Marshal(v)
		if err != nil {
			return []byte("{}")
		}
		return b
	}

	mapEvent := func(ev streaming.Event) (string, []byte) {
		switch ev.Type {
		case "LLM_PARTIAL":
			return "thread.message.delta", marshal(map[string]any{
				"delta":       ev.Message,
				"workflow_id": ev.WorkflowID,
				"agent_id":    ev.AgentID,
				"seq":         ev.Seq,
				"stream_id":   ev.StreamID,
			})
		case "LLM_OUTPUT":
			payload := map[string]any{
				"response":    ev.Message,
				"workflow_id": ev.WorkflowID,
				"agent_id":    ev.AgentID,
				"seq":         ev.Seq,
				"stream_id":   ev.StreamID,
			}
			if ev.Payload != nil {
				payload["metadata"] = ev.Payload
			}
			return "thread.message.completed", marshal(payload)
		case "ERROR_OCCURRED":
			return "error", ev.Marshal()
		case "STREAM_END":
			return "done", []byte("[DONE]")
		case "WORKFLOW_PAUSING":
			return "workflow.pausing", marshal(map[string]any{
				"workflow_id": ev.WorkflowID,
				"agent_id":    ev.AgentID,
				"message":     ev.Message,
			})
		case "WORKFLOW_PAUSED":
			checkpoint := ""
			if ev.Payload != nil {
				if cp, ok := ev.Payload["checkpoint"].(string); ok {
					checkpoint = cp
				}
			}
			return "workflow.paused", marshal(map[string]any{
				"workflow_id": ev.WorkflowID,
				"agent_id":    ev.AgentID,
				"checkpoint":  checkpoint,
				"message":     ev.Message,
			})
		case "WORKFLOW_RESUMED":
			return "workflow.resumed", marshal(map[string]any{
				"workflow_id": ev.WorkflowID,
				"agent_id":    ev.AgentID,
				"message":     ev.Message,
			})
		case "WORKFLOW_CANCELLING":
			return "workflow.cancelling", marshal(map[string]any{
				"workflow_id": ev.WorkflowID,
				"agent_id":    ev.AgentID,
				"message":     ev.Message,
			})
		case "WORKFLOW_CANCELLED":
			checkpoint := ""
			wasPaused := false
			if ev.Payload != nil {
				if cp, ok := ev.Payload["checkpoint"].(string); ok {
					checkpoint = cp
				}
				if wp, ok := ev.Payload["was_paused"].(bool); ok {
					wasPaused = wp
				}
			}
			return "workflow.cancelled", marshal(map[string]any{
				"workflow_id": ev.WorkflowID,
				"agent_id":    ev.AgentID,
				"message":     ev.Message,
				"checkpoint":  checkpoint,
				"was_paused":  wasPaused,
			})
		default:
			return ev.Type, ev.Marshal()
		}
	}

	writeEvent := func(ev streaming.Event) {
		if ev.StreamID != "" {
			fmt.Fprintf(w, "id: %s\n", ev.StreamID)
		} else if ev.Seq > 0 {
			fmt.Fprintf(w, "id: %d\n", ev.Seq)
		}

		eventName, data := mapEvent(ev)
		if eventName != "" {
			fmt.Fprintf(w, "event: %s\n", eventName)
		}
		fmt.Fprintf(w, "data: %s\n\n", string(data))
		flusher.Flush()
	}

	// Send an initial comment to establish the stream
	// 先发送一条注释以建立 stream
	fmt.Fprintf(w, ": connected to workflow %s\n\n", wf)
	flusher.Flush()

	// Track last stream ID for event deduplication
	// 记录最后一个 stream ID 用于 event 去重
	var lastSentStreamID string
	firstEventSeen := false

	// Replay missed events based on resume point
	// 按续传点回放遗漏的 event
	if lastStreamID != "" {
		// Resume from Redis stream ID
		// 从 Redis stream ID 续传
		events := h.mgr.ReplayFromStreamID(wf, lastStreamID)
		for _, ev := range events {
			// Mark that at least one event exists (even if filtered)
			// 标记至少存在一个 event（即使被过滤）
			firstEventSeen = true
			if len(typeFilter) > 0 {
				if _, ok := typeFilter[ev.Type]; !ok {
					continue
				}
			}
			// Track last stream ID from replay
			// 记录重放得到的最后一个 stream ID
			if ev.StreamID != "" {
				lastSentStreamID = ev.StreamID
			}
			writeEvent(ev)
		}
	} else if lastSeq > 0 {
		// Resume from numeric sequence
		// 从数字序列续传
		events := h.mgr.ReplaySince(wf, lastSeq)
		for _, ev := range events {
			// Mark that at least one event exists (even if filtered)
			// 标记至少存在一个 event（即使被过滤）
			firstEventSeen = true
			if len(typeFilter) > 0 {
				if _, ok := typeFilter[ev.Type]; !ok {
					continue
				}
			}
			// Track last stream ID from replay
			// 记录重放得到的最后一个 stream ID
			if ev.StreamID != "" {
				lastSentStreamID = ev.StreamID
			}
			writeEvent(ev)
		}
	}

	// Subscribe to live events starting from where replay ended
	// Use last stream ID if available to avoid gaps, otherwise start fresh
	// 从回放结束处订阅实时 event
	// 有 last stream ID 时用它以避免缺口，否则从头开始
	// [SG2:go6.sse.subscribe-start-three] 订阅起点分三档：回放拿到过 StreamID 就从它之后读、只带数字 seq 就先 ReplaySince 再退回 $、两者都没有就从 0-0 起把 Stream 里留着的全部历史当首批帧读出来。
	// seq 型续传的缺口是静默的：ReplaySince 是 XRANGE 全量拉回再在 Go 里按 seq 过滤，被 MAXLEN 裁掉的中段既不报错也无从得知，客户端看到历史接上新消息，其实中间少了一段。
	// 先回放后订阅把竞态窗口压小但压不到零：两步之间刚写入的一条既可能不在这次回放里，也不在 $ 之后的新消息里。
	startFrom := "$" // Default to new messages only 注：默认只取新消息
	if lastSentStreamID != "" {
		// Continue from last replayed message to avoid gaps
		// 从最后回放的消息继续，避免缺口
		startFrom = lastSentStreamID
	} else if lastStreamID == "" && lastSeq == 0 {
		// No resume point, start from beginning
		// 无续传点，从头开始
		// [SG2:go6.sse.fresh-conn-full-replay] 没带续传点的连接不从当下开始：startFrom 落到 0-0，首屏拿到的是 Stream 里残留的最多 256 条历史，用户看到整段重播，前端按追加渲染就会重复。
		// 自动重连与手动刷新因此行为不同：EventSource 断线自带 Last-Event-ID 得到增量，刷新页面则拿到全量；想按 seq 去重得前端自己实现。
		// 代价是首屏开销与 Stream 长度线性相关（最多 256 条含 payload 反序列化），而 Last-Event-ID: 0 也走这一档——seq 0 与「没带」在代码里同值，服务端分不出来。
		startFrom = "0-0"
	}
	ch := h.mgr.SubscribeFrom(wf, 256, startFrom)
	defer h.mgr.Unsubscribe(wf, ch)

	// Heartbeat ticker (shorter to keep intermediaries happy)
	// 心跳 ticker（间隔更短，让中间代理保持连接）
	hb := time.NewTicker(10 * time.Second)
	defer hb.Stop()

	// First-event timeout timer
	// 首个事件的超时定时器
	firstEventTimer := time.NewTimer(30 * time.Second)
	defer firstEventTimer.Stop()

	// Post-completion inactivity timer (starts after WORKFLOW_COMPLETED)
	// 完成后的空闲计时器（在 WORKFLOW_COMPLETED 之后启动）
	var postCompleteTimer *time.Timer
	var postCompleteCh <-chan time.Time
	completedSeen := false
	// Ensure timer is stopped on all exits to avoid leaks
	// 确保所有退出路径都停止计时器，避免泄漏
	defer func() {
		if postCompleteTimer != nil {
			postCompleteTimer.Stop()
		}
	}()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			h.logger.Info("SSE client disconnected", zap.String("workflow_id", wf))
			return
		case <-firstEventTimer.C:
			if !firstEventSeen {
				if h.tclient == nil {
					h.logger.Warn("First-event timeout but Temporal client not available", zap.String("workflow_id", wf))
					fmt.Fprintf(w, "event: ERROR_OCCURRED\n")
					fmt.Fprintf(w, "data: {\"workflow_id\":\"%s\",\"type\":\"ERROR_OCCURRED\",\"message\":\"Workflow validation unavailable\"}\n\n", wf)
					flusher.Flush()
					return
				}
				cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				_, err := h.tclient.DescribeWorkflowExecution(cctx, wf, "")
				cancel()
				if err != nil {
					if _, ok := err.(*serviceerror.NotFound); ok {
						// Emit an error event and close
						// 发送 error 事件并关闭
						fmt.Fprintf(w, "event: ERROR_OCCURRED\n")
						fmt.Fprintf(w, "data: {\"workflow_id\":\"%s\",\"type\":\"ERROR_OCCURRED\",\"message\":\"Workflow not found\"}\n\n", wf)
						flusher.Flush()
						return
					}
					// Other errors (timeout, etc) also indicate invalid workflow
					// 其它错误（timeout 等）同样说明 workflow 不存在
					fmt.Fprintf(w, "event: ERROR_OCCURRED\n")
					fmt.Fprintf(w, "data: {\"workflow_id\":\"%s\",\"type\":\"ERROR_OCCURRED\",\"message\":\"Workflow not found or unavailable\"}\n\n", wf)
					flusher.Flush()
					return
				}
				// Workflow exists but no events yet - reset timer and continue waiting
				// workflow 存在但尚无 event——重置计时器并继续等待
				firstEventTimer.Reset(30 * time.Second)
			}
		case <-postCompleteCh:
			// Close after inactivity window following completion
			// 完成后经过空闲窗口再关闭
			return
		case evt := <-ch:
			// Detect completion and stream end ahead of filtering
			// 在过滤之前先判断完成与 stream end
			isCompleted := evt.Type == "WORKFLOW_COMPLETED"
			isStreamEnd := evt.Type == "STREAM_END"

			// Any incoming event means the workflow exists; disable first-event detection
			// 任何到达的 event 都说明 workflow 存在；关闭首 event 检测
			if !firstEventSeen {
				firstEventSeen = true
			}

			// Start/reset post-completion inactivity timer
			// 启动/重置完成后的空闲定时器
			if isCompleted || completedSeen {
				completedSeen = true
				if postCompleteTimer == nil {
					// [SG2:go6.sse.exit-timers] 收尾靠两个定时器加一条心跳：首事件 30 秒超时后先拿 2 秒 context 查 Temporal，NotFound 回 Workflow not found、其它错误回 not found or unavailable、查到了就重置 30 秒继续等。
					// WORKFLOW_COMPLETED 之后进入静默窗口，每来一帧就 Reset 30 秒，窗口到点即关；STREAM_END 不等定时器，写完这一帧立刻 return，心跳则是 10 秒一次 ping 只为穿透代理。
					// 这条保底路径解释了为什么丢帧不会永久转圈，代价是它把丢帧掩盖成「慢」：客户端永远看不到错误，只会等到一个正常的关流。
					postCompleteTimer = time.NewTimer(30 * time.Second)
					postCompleteCh = postCompleteTimer.C
				} else {
					if !postCompleteTimer.Stop() {
						select {
						case <-postCompleteCh:
						default:
						}
					}
					postCompleteTimer.Reset(30 * time.Second)
				}
			}

			// Apply type filter, but still close on terminal events even if filtered
			// 应用类型过滤，但 terminal event 即使被过滤也仍要关闭
			if len(typeFilter) > 0 {
				if _, ok := typeFilter[evt.Type]; !ok {
					if isStreamEnd || isCompleted {
						return
					}
					continue
				}
			}

			// Write event
			// 写入事件
			writeEvent(evt)

			// Close immediately on STREAM_END
			// 收到 STREAM_END 立即关闭
			if isStreamEnd {
				return
			}
		case <-hb.C:
			// Heartbeat to keep connections alive through proxies
			// 心跳以让连接穿过代理保持存活
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}
