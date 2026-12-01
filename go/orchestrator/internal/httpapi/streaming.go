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
	/*
		[CH06][导读] 断线续传的语义几乎全压在这一个函数里：一个 header、两种格式、三种起点，加三个定时器决定这条连接什么时候死。
		 1. 角色：SSE 端点本体，也是全链路唯一把内部事件名翻译成前端协议的地方——LLM_PARTIAL 变 thread.message.delta、STREAM_END 变 done，其余类型原样透出；同文件还挂着 /blob/ 供截图回取。
		 2. 必看：handleSSE（解析续传点、先回放再订阅、首事件超时与完成后静默三个定时器的状态机全在这里）、mapEvent（事件名与 payload 形状的映射表，前端看到的一切由它决定）、writeEvent（id 优先写 StreamID、没有才写 seq，直接决定下次重连带哪种格式）、handleBlobFetch（key 必须以 shannon:blob: 开头，取到顺手续 7 天 TTL）。
		 3. 可跳过：从 firstEventTimer.C 分支到 hb.C 分支可略读——那是「workflow 存不存在」的 Temporal 兜底和 10 秒一次 ping，不影响任何一帧内容；帧的语义只在 mapEvent 与 writeEvent。
		 4. 上下游：上游 streaming/manager.go::ReplaySince、::ReplayFromStreamID、::SubscribeFrom → 本文件 → 下游浏览器的 EventSource，中间只经过网关那条 FlushInterval=-1 的管道。
	*/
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
	/*
		[CH06][★核心] 订阅起点有三档：有 stream ID 就从它之后读、只有 seq 就先全量重放、什么都没有就从 0-0 读全量。
		 1. 机制：replay 阶段用 ReplayFromStreamID 或 ReplaySince 同步写完历史帧，然后 SubscribeFrom(startFrom) 起实时协程；若 replay 拿到了最后一个 StreamID，起点就是它（避免缺口），否则退回 $（只要新消息）。
		 2. 缺口陷阱：seq 型续传只 replay 到 Stream 里还留着的那些消息，然后直接从 $ 接上——中间被 MAXLEN 裁掉的部分不会报错，客户端看到的是历史接上了新消息，其实中间少了一段。
		 3. 为什么默认 $：对已有连接的续传，重放全部历史会造成重复帧；$ 是 XREAD 的只要新消息语义，代价是必须靠 replay 阶段补齐，两段之间的竞态窗口由先 replay 后订阅压到最小但不为零。
		 4. 设计动机：把补历史与接实时拆成两步，避免在 XREAD 里做复杂过滤；代价是两步之间理论上可丢一条刚写入的消息。
	*/
	startFrom := "$" // Default to new messages only 注：默认只取新消息
	if lastSentStreamID != "" {
		// Continue from last replayed message to avoid gaps
		// 从最后回放的消息继续，避免缺口
		startFrom = lastSentStreamID
	} else if lastStreamID == "" && lastSeq == 0 {
		// No resume point, start from beginning
		// 无续传点，从头开始
		/*
			[CH06][!坑点] 全新的连接（没带 Last-Event-ID）不是从现在开始，而是从 0-0 开始——把 Stream 里残留的最多 256 条历史全部回放一遍。
			 1. 条件：直接打开 /stream/sse?workflow_id=X，或前端每次刷新都新建 EventSource 且不带 last_event_id。后果：用户看到整段历史瞬间重播，前端若按追加渲染就会重复；若按 seq 去重则要自己实现。
			 2. 不一致：WebSocket 路径同样的逻辑也用了 0-0，但 SSE 的 EventSource 在断线时会自动带 Last-Event-ID 重连，所以自动重连和手动刷新得到的行为完全不同——前者增量、后者全量。
			 3. 性能：全量回放意味着每次首屏都要解析 256 条消息（含 payload 反序列化），长任务的首屏时间与 Stream 长度线性相关。
			 4. 规避：前端首连时显式带上我已知的最新 seq，或服务端为无续传点的请求改为 $ 加单独的历史查询接口（DB 分页），把历史与实时彻底分开。
		*/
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
					/*
						[CH06][→下一站] 收尾靠两个定时器：首个事件 30 秒超时（先查 Temporal 状态再决定是否报错）、WORKFLOW_COMPLETED 之后等 30 秒静默才关流；STREAM_END 则是立即关。
						 1. 这解释了为什么事件丢了也不会永久转圈：完成事件之后最多 30 秒必关。反过来说，这个兜底也掩盖了丢帧——用户不会看到错误，只会觉得慢。
						 2. 下一站：go/orchestrator/internal/policy/engine.go —— 事件系统只能看不能拦，那么拦这件事在 Shannon 里到底由谁负责、能拦到什么粒度。
					*/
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
