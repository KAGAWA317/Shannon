package daemon

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/streaming"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// daemonStreamTracker tracks initialization state of daemon event streams.
// daemonStreamTracker 跟踪 daemon event stream 的初始化状态。
type daemonStreamTracker struct {
	initState *sync.Map // Key: messageID, Value: bool (true=initialized, false=failed) 注：Key 为 messageID，Value 为 bool（true=已初始化，false=失败）
	// 键为 messageID，值为 bool（true=已初始化，false=失败）
}

func (t *daemonStreamTracker) isInitialized(messageID string) bool {
	v, ok := t.initState.Load(messageID)
	if !ok {
		return false
	}
	return v.(bool)
}

func (t *daemonStreamTracker) cleanup(messageID string) {
	t.initState.Delete(messageID)
}

// eventPublisher abstracts streaming.Manager.Publish for testability.
// eventPublisher 抽象 streaming.Manager.Publish，便于测试。
type eventPublisher interface {
	Publish(workflowID string, evt streaming.Event)
}

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 20 * time.Second
)

// ReplyCallback is called when a daemon sends a reply. The Hub calls this
// to route replies back to the originating channel.
// daemon 发送回复时调用 ReplyCallback。Hub 用它把回复路由回原渠道。
type ReplyCallback func(ctx context.Context, meta ClaimMetadata, reply ReplyPayload)

// ApprovalRequestCallback is called when a daemon sends an approval request
// that needs to be broadcast to channels (Slack buttons, LINE flex).
// daemon 发送需要广播到各渠道的审批 request 时调用 ApprovalRequestCallback
// （Slack 按钮、LINE flex）。
type ApprovalRequestCallback func(ctx context.Context, connID, tenantID, userID string, req DaemonApprovalRequest)

// ApprovalResolvedCallback is called when a daemon reports that an approval
// was resolved locally (e.g. by ShanClaw). Cloud should dismiss channel messages.
// daemon 报告审批已在本地处理时调用 ApprovalResolvedCallback（如 ShanClaw），Cloud 应撤回渠道消息。
type ApprovalResolvedCallback func(ctx context.Context, resolved DaemonApprovalResolved)

// DisconnectCallback is called when a daemon connection is closed, with the conn ID.
// daemon 连接关闭时调用 DisconnectCallback，携带连接 ID。
type DisconnectCallback func(ctx context.Context, connID string)

// ProactiveCallback is called when a daemon sends an unsolicited message
// to be delivered to all channels mapped to the named agent.
// daemon 发送非 request 消息时调用 ProactiveCallback，
// 消息将投递给该 agent 映射到的所有渠道。
type ProactiveCallback func(ctx context.Context, connID, tenantID, userID string, payload ProactivePayload) error

// ConnCallbacks groups all callbacks for daemon message handling.
// ConnCallbacks 汇总 daemon 消息处理的全部回调。
type ConnCallbacks struct {
	OnReply            ReplyCallback
	OnApprovalRequest  ApprovalRequestCallback
	OnApprovalResolved ApprovalResolvedCallback
	OnProactive        ProactiveCallback
	OnDisconnect       DisconnectCallback
	StreamTracker      *daemonStreamTracker
}

// HandleConnection runs the read/write loop for a single daemon WebSocket connection.
// Blocks until the connection is closed.
// HandleConnection 运行单个 daemon WebSocket 连接的读写循环，阻塞直到连接关闭。
/*
[CH30][导读] 一条 daemon 连接从建立到断开的完整生命周期，大部分篇幅是消息类型分派。
 1. 必看主干：HandleConnection 的注册与清理、handleDaemonMessage 的类型分支、handleDaemonEvent 的流初始化。
 2. 可直接跳过：审批请求与主动消息两个分支（属于另一条产品线），以及各类回调类型声明。
 3. 上游是网关的 WebSocket 升级处理，下游是 Hub（连接与抢占）和流式管线（事件推送）。
 4. 读的时候盯住两点：谁是唯一写者，以及断线时收尾里做了什么。
*/
func HandleConnection(ctx context.Context, hub *Hub, ws *websocket.Conn, tenantID, userID string, onReply ReplyCallback, logger *zap.Logger, opts ...func(*ConnCallbacks)) {
	cbs := &ConnCallbacks{OnReply: onReply}
	for _, opt := range opts {
		opt(cbs)
	}
	cbs.StreamTracker = &daemonStreamTracker{initState: &sync.Map{}}
	connID := uuid.New().String()

	conn := &DaemonConn{
		ID:          connID,
		TenantID:    tenantID,
		UserID:      userID,
		ConnectedAt: time.Now(),
		LastActive:  time.Now(),
		sendFn: func(msg ServerMessage) error {
			ws.SetWriteDeadline(time.Now().Add(writeWait))
			return ws.WriteJSON(msg)
		},
	}

	hub.Register(conn)
	defer func() {
		/*
			[CH30][→下一站] 连接退出时先注销、再释放抢占，两步都不因为失败而中断。
			 下一站：go/orchestrator/internal/daemon/hub.go :: HandleDisconnect | 跨边界字段变化：只带连接 ID，返回被释放的消息 ID 列表，仅用于打日志。
		*/
		released, _ := hub.HandleDisconnect(ctx, connID)
		if len(released) > 0 {
			logger.Warn("daemon disconnected with active claims",
				zap.String("conn_id", connID),
				zap.Strings("released_messages", released),
			)
		}
		if cbs.OnDisconnect != nil {
			cbs.OnDisconnect(ctx, connID)
		}
		ws.Close()
	}()

	// Send connected confirmation.
	// 发送连接确认。
	/*
		[CH30][★核心] 连接对象一建立就注册进 Hub，但真正的清理挂在退出收尾上，任何退出路径都会走到。
		 1. 注册时按租户加用户建索引，连接数指标加一；注销时三张表一起清，指标减一。
		 2. 读循环放在独立 goroutine，读完写进带缓冲的通道，主循环同时等消息、等取消、等心跳 tick。
		 3. 所有写操作（数据帧与 ping）都走同一把连接锁，因为底层 WebSocket 库要求单写者，并发写会直接破坏帧边界。
		 4. 连接状态全在内存，进程重启即失；对端靠自动重连恢复，重连后是一个全新的连接 ID，旧的抢占不会被继承。
	*/
	conn.Send(ServerMessage{Type: MsgTypeConnected})

	// Configure WebSocket.
	// 配置 WebSocket。
	ws.SetReadLimit(64 * 1024)
	ws.SetReadDeadline(time.Now().Add(pongWait))
	ws.SetPongHandler(func(string) error {
		ws.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	// Ping ticker.
	// Ping ticker（心跳）。
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()

	// Read pump in separate goroutine.
	// 在独立 goroutine 中读取 pump。
	msgCh := make(chan DaemonMessage, 16)
	go func() {
		defer close(msgCh)
		for {
			var msg DaemonMessage
			if err := ws.ReadJSON(&msg); err != nil {
				return
			}
			msgCh <- msg
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-msgCh:
			if !ok {
				return
			}
			handleDaemonMessage(ctx, hub, conn, msg, cbs, logger)
		case <-ticker.C:
			// Acquire conn mutex — gorilla/websocket requires single-writer serialization.
			// Send() also holds this lock, so pings are serialized with data writes.
			// 获取连接互斥锁——gorilla/websocket 要求单写者串行化。
			// Send() 也持有该锁，因此 ping 与数据写入是串行的。
			/*
				[CH30][!避坑] 心跳帧也要和业务帧抢同一把写锁。
				 1. 底层库不允许并发写，而 ping 是另一个 goroutine 里的定时器触发的，很容易绕过业务写路径直接调。
				 2. 这里显式加锁再写 ping，和普通发送串行化，写超时也一并设置。
				 3. 漏掉这一步的表现是随机出现写帧错乱或连接被对端直接关闭，本地压测很难复现。
			*/
			conn.mu.Lock()
			ws.SetWriteDeadline(time.Now().Add(writeWait))
			err := ws.WriteMessage(websocket.PingMessage, nil)
			conn.mu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

func handleDaemonMessage(ctx context.Context, hub *Hub, conn *DaemonConn, msg DaemonMessage, cbs *ConnCallbacks, logger *zap.Logger) {
	if msg.Type == "" {
		return // Ignore empty-type messages (e.g. keep-alive frames) 注：忽略空类型消息（如 keep-alive 帧）
		// 忽略无类型的消息（如 keep-alive 帧）
	}

	if msg.MessageID == "" && (msg.Type == MsgTypeClaim || msg.Type == MsgTypeReply || msg.Type == MsgTypeProgress || msg.Type == MsgTypeEvent) {
		logger.Warn("daemon message missing message_id", zap.String("type", msg.Type))
		return
	}

	switch msg.Type {
	case MsgTypeClaim:
		granted, err := hub.HandleClaim(ctx, conn.ID, msg.MessageID, ClaimMetadata{
			ConnID:    conn.ID,
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
		if err != nil {
			logger.Error("claim failed", zap.Error(err), zap.String("message_id", msg.MessageID))
			return
		}
		ackPayload, _ := json.Marshal(ClaimAckPayload{Granted: granted})
		conn.Send(ServerMessage{
			Type:      MsgTypeClaimAck,
			MessageID: msg.MessageID,
			Payload:   ackPayload,
		})

	case MsgTypeProgress:
		var payload *ProgressPayload
		if len(msg.Payload) > 0 {
			var p ProgressPayload
			if err := json.Unmarshal(msg.Payload, &p); err == nil && p.WorkflowID != "" {
				payload = &p
			}
		}
		if err := hub.HandleProgress(ctx, msg.MessageID, payload); err != nil {
			logger.Warn("progress heartbeat failed", zap.Error(err), zap.String("message_id", msg.MessageID))
		}

	case MsgTypeEvent:
		publisher := streaming.Get()
		if cbs.StreamTracker == nil {
			cbs.StreamTracker = &daemonStreamTracker{initState: &sync.Map{}}
		}
		handleDaemonEvent(ctx, hub, msg.MessageID, msg.Payload, publisher, cbs.StreamTracker, logger)

	case MsgTypeReply:
		// If streaming was initialized for this message, publish WORKFLOW_COMPLETED
		// before HandleReply so StreamConsumer processes it before the reply callback
		// tears down the channel context.
		// 若该消息已初始化 stream，则在 HandleReply 之前发布 WORKFLOW_COMPLETED，
		// 使 StreamConsumer 在回复回调拆掉 channel context 之前处理它。
		if cbs.StreamTracker != nil {
			streamID := "daemon:" + msg.MessageID
			/*
				[CH30][!避坑] 完成事件必须在拆掉抢占之前发出去。
				 1. 平时容易写成：先处理回复、释放资源，再补一条已完成的通知。
				 2. 这里先往流式管线发完成事件，再释放锁并触发回复回调。
				 3. 顺序反了，消费端可能在上下文已经被拆掉之后才收到完成事件，前端表现为最后一段输出丢失、卡片一直转圈。
				 4. 同一段里还无条件清理了初始化标记，避免这张表随着消息数一直长。
			*/
			if cbs.StreamTracker.isInitialized(msg.MessageID) {
				var reply ReplyPayload
				if err := json.Unmarshal(msg.Payload, &reply); err == nil {
					publisher := streaming.Get()
					publisher.Publish(streamID, streaming.Event{
						WorkflowID: streamID,
						Type:       "WORKFLOW_COMPLETED",
						AgentID:    "",
						Message:    reply.Text,
						Payload:    map[string]any{"response": reply.Text},
						Timestamp:  time.Now(),
					})
					// No sleep needed — RouteReply unconditionally suppresses plain-text
					// replies for daemon streams (WorkflowID prefix "daemon:").
					// 无需 sleep——RouteReply 会无条件抑制 daemon stream（WorkflowID 前缀 "daemon:"）的纯文本回复。
				}
			}
			// Always cleanup to prevent sync.Map leak.
			// 始终执行清理，避免 sync.Map 泄漏。
			cbs.StreamTracker.cleanup(msg.MessageID)
		}

		meta, err := hub.HandleReply(ctx, msg.MessageID)
		if err != nil {
			logger.Warn("reply for unknown claim", zap.Error(err), zap.String("message_id", msg.MessageID))
			return
		}
		var reply ReplyPayload
		if err := json.Unmarshal(msg.Payload, &reply); err != nil {
			logger.Error("invalid reply payload", zap.Error(err))
			return
		}
		if cbs.OnReply != nil {
			cbs.OnReply(ctx, meta, reply)
		}
		logger.Info("daemon reply received",
			zap.String("message_id", msg.MessageID),
			zap.String("channel_type", meta.ChannelType),
			zap.String("conn_id", conn.ID),
		)

	/*
		[CH30][跳过] 此处到主动消息分支为审批相关的两条消息处理，不属于后台任务主链。
		 1. 只需知道 daemon 可以请求工具审批、也可以报告审批已在本地完成，细节留给讲人机协同的章节。
	*/
	case MsgTypeDaemonApprovalRequest:
		var req DaemonApprovalRequest
		if err := json.Unmarshal(msg.Payload, &req); err != nil {
			logger.Error("invalid approval_request payload", zap.Error(err))
			return
		}
		// Resolve thread context from the active claim for this message
		// 从该消息的活跃 claim 解析 thread context
		if msg.MessageID != "" {
			if meta, err := hub.Claims().GetClaim(ctx, msg.MessageID); err == nil {
				req.ThreadID = meta.ThreadID
				req.ChannelID = meta.ChannelID
			}
		}
		if cbs.OnApprovalRequest != nil {
			cbs.OnApprovalRequest(ctx, conn.ID, conn.TenantID, conn.UserID, req)
		}
		logger.Info("daemon approval request received",
			zap.String("request_id", req.RequestID),
			zap.String("tool", req.Tool),
			zap.String("conn_id", conn.ID),
		)

	case MsgTypeDaemonApprovalResolved:
		var resolved DaemonApprovalResolved
		if err := json.Unmarshal(msg.Payload, &resolved); err != nil {
			logger.Error("invalid approval_resolved payload", zap.Error(err))
			return
		}
		if cbs.OnApprovalResolved != nil {
			cbs.OnApprovalResolved(ctx, resolved)
		}
		logger.Info("daemon approval resolved locally",
			zap.String("request_id", resolved.RequestID),
			zap.String("resolved_by", resolved.ResolvedBy),
			zap.String("conn_id", conn.ID),
		)

	case MsgTypeProactive:
		var payload ProactivePayload
		if err := json.Unmarshal(msg.Payload, &payload); err != nil {
			logger.Warn("invalid proactive payload", zap.Error(err))
			return
		}
		if payload.AgentName == "" || payload.Text == "" {
			logger.Warn("proactive message missing required fields")
			return
		}
		if cbs.OnProactive != nil {
			if err := cbs.OnProactive(ctx, conn.ID, conn.TenantID, conn.UserID, payload); err != nil {
				logger.Error("proactive delivery failed", zap.Error(err), zap.String("agent", payload.AgentName))
			}
		}
		logger.Info("daemon proactive message received",
			zap.String("agent", payload.AgentName),
			zap.String("conn_id", conn.ID),
		)

	case MsgTypeDisconnect:
		logger.Info("daemon graceful disconnect", zap.String("conn_id", conn.ID))

	default:
		logger.Warn("unknown daemon message type", zap.String("type", msg.Type))
	}
}

// handleDaemonEvent processes a single agent loop event forwarded by the daemon.
// On the first event for a given messageID, it initializes the stream via HandleProgress
// (which triggers OnWorkflowStarted for channel card creation). All events are published
// to the streaming.Manager for progressive card updates.
// handleDaemonEvent 处理 daemon 转发的单条 agent 循环 event。
// 对某个 messageID 的首个 event，通过 HandleProgress 初始化 stream
// （进而触发 OnWorkflowStarted 创建渠道卡片）。所有 event 都会发布到
// streaming.Manager 以渐进更新卡片。
func handleDaemonEvent(ctx context.Context, hub *Hub, messageID string, rawPayload json.RawMessage, publisher eventPublisher, tracker *daemonStreamTracker, logger *zap.Logger) {
	if logger == nil {
		logger = zap.NewNop()
	}
	if messageID == "" {
		return
	}

	var payload DaemonEventPayload
	if err := json.Unmarshal(rawPayload, &payload); err != nil {
		logger.Warn("invalid daemon event payload", zap.Error(err), zap.String("message_id", messageID))
		return
	}

	streamID := "daemon:" + messageID

	// Initialize stream on first event (or retry after previous failure).
	// 在首个 event 时初始化 stream（或上次失败后 retry）。
	if val, loaded := tracker.initState.Load(messageID); !loaded || !val.(bool) {
		/*
			[CH30][★核心] 第一条事件到达时才建流，而不是等 daemon 显式通知。
			 1. 用消息 ID 记住这条流有没有初始化成功，失败的下一条事件还会重试，成功后不再重复注册。
			 2. 初始化复用了心跳那条路径，把合成出来的流 ID 当成执行 ID 写进抢占元数据，于是渠道卡片、推送、前端订阅全部复用现成管线。
			 3. 合成 ID 带固定前缀，是为了和真实的云端执行区分开——回复回流时要靠这个前缀决定发不发信号。
			 4. 事件按 daemon 自带的时间戳排序，并额外塞一个序号字段，云端不重排，只做透传。
		*/
		err := hub.HandleProgress(ctx, messageID, &ProgressPayload{WorkflowID: streamID})
		if err != nil {
			tracker.initState.Store(messageID, false)
			logger.Warn("daemon event init failed (HandleProgress)",
				zap.Error(err),
				zap.String("message_id", messageID),
			)
		} else {
			tracker.initState.Store(messageID, true)
		}
	}

	// Preserve daemon timestamp; fall back to now.
	// 保留 daemon 时间戳；缺失时回退为当前时间。
	ts := time.Now()
	if payload.Timestamp != "" {
		if parsed, err := time.Parse(time.RFC3339, payload.Timestamp); err == nil {
			ts = parsed
		}
	}

	// Copy daemon data and inject daemon_seq.
	// 复制 daemon 数据并注入 daemon_seq。
	data := payload.Data
	if data == nil {
		data = make(map[string]any)
	}
	data["daemon_seq"] = payload.Seq

	publisher.Publish(streamID, streaming.Event{
		WorkflowID: streamID,
		Type:       payload.EventType,
		AgentID:    "", // Must be empty — StreamConsumer's isSynthesisAgent filter drops non-empty for LLM_OUTPUT/LLM_PARTIAL 注：必须为空——StreamConsumer 的 isSynthesisAgent 过滤会把非空值从 LLM_OUTPUT/LLM_PARTIAL 中丢弃
		// 必须为空——StreamConsumer 的 isSynthesisAgent 过滤会对 LLM_OUTPUT/LLM_PARTIAL 丢弃非空值
		Message:    payload.Message,
		Payload:    data,
		Timestamp:  ts,
	})
}
