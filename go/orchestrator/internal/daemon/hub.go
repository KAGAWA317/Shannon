package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

var ErrNoDaemonConnected = errors.New("no daemon connected")

// DaemonConn represents a single connected daemon.
// DaemonConn 表示单个已连接的 daemon。
type DaemonConn struct {
	ID          string
	TenantID    string
	UserID      string
	ConnectedAt time.Time
	LastActive  time.Time

	sendFn func(ServerMessage) error
	mu     sync.Mutex
}

func (dc *DaemonConn) Send(msg ServerMessage) error {
	dc.mu.Lock()
	defer dc.mu.Unlock()
	dc.LastActive = time.Now()
	return dc.sendFn(msg)
}

// WorkflowStartedCallback is called when a progress message carries a workflow_id.
// Used to start streaming for the associated channel.
// 进度消息携带 workflow_id 时调用 WorkflowStartedCallback。
// 用于为对应渠道启动 streaming 输出。
type WorkflowStartedCallback func(ctx context.Context, messageID string, meta ClaimMetadata)

// Hub manages all connected daemon WebSocket connections.
// Hub 管理所有已连接的 daemon WebSocket 连接。
type Hub struct {
	mu          sync.RWMutex
	conns       map[string]*DaemonConn         // conn_id -> connection 注：conn_id -> 连接对象
	index       map[string]map[string]struct{} // "tenant:user" -> set of conn_ids 注："tenant:user" -> conn_id 集合
	sticky      map[string]string              // "channel_type:thread_id" -> conn_id 注："channel_type:thread_id" -> conn_id
	pendingMeta    map[string]ClaimMetadata // messageID -> metadata template (set by Dispatch, consumed by HandleClaim) 注：messageID -> metadata 模板（由 Dispatch 设置，由 HandleClaim 消费）
	pendingTimers  map[string]*time.Timer  // messageID -> cleanup timer 注：messageID -> 清理 timer

	claims *ClaimManager
	logger *zap.Logger

	// OnWorkflowStarted is called when a daemon progress message carries a workflow_id.
	// daemon 进度消息携带 workflow_id 时调用 OnWorkflowStarted。
	OnWorkflowStarted WorkflowStartedCallback
}

func NewHub(rc redis.Cmdable, logger *zap.Logger) *Hub {
	return &Hub{
		conns:         make(map[string]*DaemonConn),
		index:         make(map[string]map[string]struct{}),
		sticky:        make(map[string]string),
		pendingMeta:   make(map[string]ClaimMetadata),
		pendingTimers: make(map[string]*time.Timer),
		claims:        NewClaimManager(rc),
		logger:        logger,
	}
}

const pendingMetaTTL = 90 * time.Second // must exceed claim timeout + processing start 注：必须大于 claim timeout 加上开始处理的时间

func indexKey(tenantID, userID string) string {
	return tenantID + ":" + userID
}

func stickyKey(channelType, threadID string) string {
	return channelType + ":" + threadID
}

// Register adds a daemon connection to the hub.
// Register 把 daemon 连接加入 hub。
func (h *Hub) Register(conn *DaemonConn) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.conns[conn.ID] = conn

	ik := indexKey(conn.TenantID, conn.UserID)
	if h.index[ik] == nil {
		h.index[ik] = make(map[string]struct{})
	}
	h.index[ik][conn.ID] = struct{}{}

	ConnectionsActive.Inc()

	h.logger.Info("daemon connected",
		zap.String("conn_id", conn.ID),
		zap.String("tenant_id", conn.TenantID),
		zap.String("user_id", conn.UserID),
	)
}

// Unregister removes a daemon connection from the hub.
// Unregister 从 hub 移除 daemon 连接。
func (h *Hub) Unregister(connID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	conn, ok := h.conns[connID]
	if !ok {
		return
	}

	delete(h.conns, connID)

	ik := indexKey(conn.TenantID, conn.UserID)
	if set, exists := h.index[ik]; exists {
		delete(set, connID)
		if len(set) == 0 {
			delete(h.index, ik)
		}
	}

	h.clearStickyForConnLocked(connID)

	ConnectionsActive.Dec()

	h.logger.Info("daemon disconnected",
		zap.String("conn_id", connID),
		zap.String("tenant_id", conn.TenantID),
		zap.String("user_id", conn.UserID),
	)
}

// GetConnections returns all connections for a tenant:user pair.
// GetConnections 返回某个 tenant:user 组合的全部连接。
func (h *Hub) GetConnections(tenantID, userID string) []*DaemonConn {
	h.mu.RLock()
	defer h.mu.RUnlock()

	ik := indexKey(tenantID, userID)
	set := h.index[ik]
	if len(set) == 0 {
		return nil
	}

	conns := make([]*DaemonConn, 0, len(set))
	for id := range set {
		if c, ok := h.conns[id]; ok {
			conns = append(conns, c)
		}
	}
	return conns
}

// GetConn returns a single connection by ID.
// GetConn 按 ID 返回单个连接。
func (h *Hub) GetConn(connID string) (*DaemonConn, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	c, ok := h.conns[connID]
	return c, ok
}

// SetSticky sets sticky routing for a channel:thread to a specific connection.
// SetSticky 把 channel:thread 的粘性路由指向某个连接。
func (h *Hub) SetSticky(channelType, threadID, connID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sticky[stickyKey(channelType, threadID)] = connID
}

// GetSticky returns the sticky connection for a channel:thread, if any.
// GetSticky 返回 channel:thread 的粘性连接（若有）。
func (h *Hub) GetSticky(channelType, threadID string) (string, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	id, ok := h.sticky[stickyKey(channelType, threadID)]
	return id, ok
}

// ClearStickyForConn removes all sticky entries pointing to a connection.
// ClearStickyForConn 移除指向某连接的全部粘性条目。
func (h *Hub) ClearStickyForConn(connID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clearStickyForConnLocked(connID)
}

// clearStickyForConnLocked removes sticky entries; caller must hold h.mu.
// clearStickyForConnLocked 移除粘性条目；调用方必须持有 h.mu。
func (h *Hub) clearStickyForConnLocked(connID string) {
	for k, v := range h.sticky {
		if v == connID {
			delete(h.sticky, k)
		}
	}
}

// Dispatch sends a message to the appropriate daemon connection(s).
// For system channels, it broadcasts to all connections without expecting a claim.
// For normal channels, it tries sticky routing first, then broadcasts.
// The meta parameter carries channel routing metadata that will be stored for
// claim resolution — when a daemon claims this message, the pending metadata
// is merged with the claim so replies can be routed back to the originating channel.
// Dispatch 把消息发送到合适的 daemon 连接。
// 系统渠道会广播给所有连接且不期待 claim。
// 普通渠道先尝试粘性路由，再广播。
// meta 参数携带渠道路由 metadata，会被保存用于 claim 解析——当 daemon 占用该消息时，
// 待处理 metadata 与 claim 合并，使回复能路由回原渠道。
func (h *Hub) Dispatch(ctx context.Context, tenantID, userID string, payload MessagePayload, meta ClaimMetadata) error {
	messageID := uuid.New().String()

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	msg := ServerMessage{
		Type:      MsgTypeMessage,
		MessageID: messageID,
		Payload:   payloadBytes,
	}

	isSystem := IsSystemChannel(payload.Channel)
	if isSystem {
		msg.Type = MsgTypeSystem
	}

	// Collect targets under lock, then send outside to avoid holding the write lock
	// during potentially slow WebSocket writes (conn.Send has a 10s write deadline).
	// 在锁内收集目标，然后在锁外发送，避免在可能较慢的 WebSocket 写入期间持有写锁
	// （conn.Send 有 10s 写 timeout）。
	h.mu.Lock()

	// Try sticky routing for non-system channels with a thread.
	// 对带 thread 的非系统渠道尝试粘性路由。
	var stickyConn *DaemonConn
	if !isSystem && payload.ThreadID != "" {
		sk := stickyKey(payload.Channel, payload.ThreadID)
		if connID, ok := h.sticky[sk]; ok {
			if conn, exists := h.conns[connID]; exists {
				stickyConn = conn
				h.storePendingMeta(messageID, meta)
				h.logger.Debug("sticky dispatch",
					zap.String("message_id", messageID),
					zap.String("conn_id", connID),
				)
			} else {
				delete(h.sticky, sk)
				h.logger.Debug("cleared stale sticky entry",
					zap.String("old_conn_id", connID),
				)
			}
		}
	}

	// If sticky hit, release lock and send.
	// 粘性命中则释放锁后发送。
	if stickyConn != nil {
		h.mu.Unlock()
		return stickyConn.Send(msg)
	}

	// Broadcast: collect target connections.
	// Broadcast：收集目标连接。
	ik := indexKey(tenantID, userID)
	set := h.index[ik]
	if len(set) == 0 {
		h.mu.Unlock()
		ClaimsTotal.WithLabelValues(payload.Channel, "no_daemon").Inc()
		return ErrNoDaemonConnected
	}

	if !isSystem {
		h.storePendingMeta(messageID, meta)
	}

	targets := make([]*DaemonConn, 0, len(set))
	for id := range set {
		if conn, ok := h.conns[id]; ok {
			targets = append(targets, conn)
		}
	}
	h.mu.Unlock()

	// Send outside lock — WebSocket writes can be slow.
	// Return nil if at least one daemon received the message (partial success is OK for broadcast).
	// 在锁外发送——WebSocket 写入可能较慢。
	// 只要至少一个 daemon 收到消息就返回 nil（广播允许部分成功）。
	var sent int
	for _, conn := range targets {
		if err := conn.Send(msg); err != nil {
			h.logger.Warn("dispatch send failed",
				zap.String("message_id", messageID),
				zap.String("conn_id", conn.ID),
				zap.Error(err),
			)
		} else {
			sent++
		}
	}
	if sent == 0 {
		return ErrNoDaemonConnected
	}

	return nil
}

// HandleClaim processes a daemon's claim on a message. Returns true if granted.
// If pending metadata was stored by Dispatch, it is merged with the incoming meta
// so that channel routing information (channel_id, channel_type, thread_id, etc.)
// is preserved in the claim for reply routing.
// storePendingMeta stores metadata and schedules automatic cleanup.
// Caller must hold h.mu.
// HandleClaim 处理 daemon 对某消息的占用，占用成功返回 true。
// 若 Dispatch 已保存待处理 metadata，会与传入的 meta 合并，
// 从而在 claim 中保留渠道路由信息（channel_id、channel_type、thread_id 等）供回复路由使用。
// storePendingMeta 保存 metadata 并安排自动清理。
// 调用方必须持有 h.mu。
func (h *Hub) storePendingMeta(messageID string, meta ClaimMetadata) {
	// [SG2:go6.hub.target-selection] 一次派发要回答两件事：发给谁，以及发不到算不算失败。带线程的非系统消息先查粘性表，命中就只发那一条连接，未命中顺手删掉这条过期粘性再走广播。
	// 广播按租户加用户取连接集合，一个都没有就直接 ErrNoDaemonConnected 并记 no_daemon；系统渠道不参与抢占，改成系统消息类型后照样广播。
	// 广播只要有一条发成功就返回成功，全失败才报 ErrNoDaemonConnected，部分失败只留日志——否则一个坏连接会让整批派发失败。
	// [SG2:go6.hub.send-outside-lock] 持锁做网络写是连接管理的常见自伤：这里在锁内只把目标连接抄进切片，解锁之后才逐个发送。
	// 单次发送还有 10 秒写超时，于是一条卡住的连接最多拖慢它自己那一次写，不会让别的 daemon 的派发排队等锁。
	// 避开的失效形态是网络抖动时所有连接一起超时、Hub 变成全局瓶颈、重连风暴跟着来。
	h.pendingMeta[messageID] = meta
	h.pendingTimers[messageID] = time.AfterFunc(pendingMetaTTL, func() {
		h.mu.Lock()
		delete(h.pendingMeta, messageID)
		delete(h.pendingTimers, messageID)
		h.mu.Unlock()
	})
}

// consumePendingMeta retrieves and removes pending metadata. Caller must hold h.mu.
// consumePendingMeta 取出并删除待处理 metadata。调用方必须持有 h.mu。
func (h *Hub) consumePendingMeta(messageID string) (ClaimMetadata, bool) {
	meta, ok := h.pendingMeta[messageID]
	if ok {
		delete(h.pendingMeta, messageID)
		if t, exists := h.pendingTimers[messageID]; exists {
			t.Stop()
			delete(h.pendingTimers, messageID)
		}
	}
	return meta, ok
}

func (h *Hub) HandleClaim(ctx context.Context, connID, messageID string, meta ClaimMetadata) (bool, error) {
	// Merge pending metadata from Dispatch (carries channel routing info).
	// 合并 Dispatch 留下的待处理 metadata（携带渠道路由信息）。
	h.mu.Lock()
	if pending, ok := h.consumePendingMeta(messageID); ok {
		if meta.ChannelID == "" {
			meta.ChannelID = pending.ChannelID
		}
		if meta.ChannelType == "" {
			meta.ChannelType = pending.ChannelType
		}
		if meta.ThreadID == "" {
			// [SG2:go6.hub.claim-merge] 抢占把「云端知道该发给谁」变成「某台机器承诺我在跑」：云端派发时先暂存渠道路由，daemon 抢单只报连接 ID，两边在这里合并。
			// 合并规则是缺什么补什么——渠道、类型、线程、回复令牌、agent、执行 ID 只在该字段为空时取云端模板，连接 ID 无条件改成抢单的那条连接。
			// 抢到就按渠道加线程建粘性路由，减少后续广播；抢不到只记一条 denied 指标，云端不做二次分配，这条消息就此没有执行者。暂存元数据只活 90 秒，来晚了就只剩 daemon 自己报的那点信息。
			meta.ThreadID = pending.ThreadID
		}
		if meta.ReplyToken == "" {
			meta.ReplyToken = pending.ReplyToken
		}
		if meta.AgentName == "" {
			meta.AgentName = pending.AgentName
		}
		if meta.WorkflowID == "" {
			meta.WorkflowID = pending.WorkflowID
		}
		if meta.WorkflowRunID == "" {
			meta.WorkflowRunID = pending.WorkflowRunID
		}
	}
	h.mu.Unlock()

	meta.ConnID = connID
	granted, err := h.claims.TryClaim(ctx, messageID, meta)
	if err != nil {
		return false, err
	}
	if granted {
		ClaimsTotal.WithLabelValues(meta.ChannelType, "claimed").Inc()
		if meta.ThreadID != "" && meta.ChannelType != "" {
			h.SetSticky(meta.ChannelType, meta.ThreadID, connID)
		}
	} else {
		ClaimsTotal.WithLabelValues(meta.ChannelType, "denied").Inc()
	}
	return granted, nil
}

// HandleProgress extends the claim TTL for a message being processed.
// If payload carries a workflow_id, updates the claim and notifies via OnWorkflowStarted.
// HandleProgress 延长正在处理的消息的 claim TTL。
// 若 payload 携带 workflow_id，则更新 claim 并通过 OnWorkflowStarted 通知。
func (h *Hub) HandleProgress(ctx context.Context, messageID string, payload *ProgressPayload) error {
	if err := h.claims.ExtendClaim(ctx, messageID, h.claims.claimTTL); err != nil {
		return err
	}

	if payload != nil && payload.WorkflowID != "" && len(payload.WorkflowID) <= 256 {
		meta, err := h.claims.GetClaim(ctx, messageID)
		if err != nil {
			return err
		}
		// [SG2:go6.hub.progress-renews] 进度消息干两件事：把锁的过期时间重置成完整租期，以及第一次带上执行 ID 时把它写进元数据并触发建流。
		// 执行 ID 只写一次，之后带来的一律忽略，避免中途改指向；长度超过 256 字节则不写，也不报错。
		// 续租失败直接返回错误并跳过后面所有步骤，于是执行 ID 没写进去、流也没建；「谁在跑」在 Redis、「跑到哪」在流式管线，都不依赖网关进程内存。
		if meta.WorkflowID == "" { // Only set once 注：只设置一次
			meta.WorkflowID = payload.WorkflowID
			if err := h.claims.UpdateClaim(ctx, messageID, meta); err != nil {
				return err
			}
			if h.OnWorkflowStarted != nil {
				h.OnWorkflowStarted(ctx, messageID, meta)
			}
		}
	}
	return nil
}

// HandleReply retrieves claim metadata and releases the claim.
// HandleReply 取出 claim metadata 并释放 claim。
func (h *Hub) HandleReply(ctx context.Context, messageID string) (ClaimMetadata, error) {
	meta, err := h.claims.GetClaim(ctx, messageID)
	if err != nil {
		return ClaimMetadata{}, err
	}
	if err := h.claims.ReleaseClaim(ctx, messageID); err != nil {
		return meta, fmt.Errorf("release claim: %w", err)
	}

	if meta.Timestamp != "" {
		if t, err := time.Parse(time.RFC3339, meta.Timestamp); err == nil {
			ReplyLatency.WithLabelValues(meta.ChannelType).Observe(time.Since(t).Seconds())
		}
	}

	return meta, nil
}

// HandleDisconnect unregisters a connection and releases all its claims.
// HandleDisconnect 注销连接并释放其全部 claim。
func (h *Hub) HandleDisconnect(ctx context.Context, connID string) ([]string, error) {
	h.Unregister(connID)
	return h.claims.ReleaseAllForConn(ctx, connID)
}

// ConnectedCount returns the number of connections for a tenant:user pair.
// ConnectedCount 返回某个 tenant:user 组合的连接数。
func (h *Hub) ConnectedCount(tenantID, userID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.index[indexKey(tenantID, userID)])
}

// SendToConn sends a message to a specific connection by ID.
// SendToConn 按 ID 向指定连接发送消息。
func (h *Hub) SendToConn(connID string, msg ServerMessage) error {
	// [SG2:go6.hub.disconnect-handoff] 断线时 Hub 只做两件事：把自己从连接表、租户索引、粘性表里摘掉，再让锁管理器清掉它持有的全部抢占。
	// 跨边界只传连接 ID，Redis 侧按元数据里的连接字段反查逐个删除；释放失败的错误原样返回，而调用方把它丢掉了。
	conn, ok := h.GetConn(connID)
	if !ok {
		return fmt.Errorf("connection %s not found", connID)
	}
	return conn.Send(msg)
}

// Claims returns the underlying ClaimManager.
// Claims 返回底层的 ClaimManager。
func (h *Hub) Claims() *ClaimManager {
	return h.claims
}
