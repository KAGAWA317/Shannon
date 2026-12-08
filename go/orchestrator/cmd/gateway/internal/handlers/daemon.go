package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	authpkg "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/auth"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/daemon"
	"go.uber.org/zap"
)

var signalClient = &http.Client{Timeout: 10 * time.Second}

var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

type DaemonHandler struct {
	hub         *daemon.Hub
	approvals   *daemon.ApprovalManager
	adminURL    string // orchestrator admin server URL for Temporal signals 注：orchestrator admin server URL，用于 Temporal signal
	eventsToken string // auth token for admin server 注：admin server 的鉴权 token
	logger      *zap.Logger
}

func NewDaemonHandler(hub *daemon.Hub, approvals *daemon.ApprovalManager, adminURL, eventsToken string, logger *zap.Logger) *DaemonHandler {
	dh := &DaemonHandler{hub: hub, approvals: approvals, adminURL: adminURL, eventsToken: eventsToken, logger: logger}
	return dh
}

/*
[CH30][导读] daemon 接入网关的唯一入口，同时负责把回复翻译成 Temporal 信号。
 1. 必看主干：HandleWebSocket 的鉴权与回调装配、回复回调的分流、发信号的内部调用。
 2. 可直接跳过：审批的存取与决策校验、状态查询端点，属于另一条产品线。
 3. 上游是网关的鉴权中间件与 WebSocket 路由，下游是 daemon 包的连接处理与编排进程的内部接口。
 4. 这个文件是云端与用户机器的接缝，读它主要看身份从哪来、回复往哪去。
*/
func (dh *DaemonHandler) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	/*
		[CH30][★核心] 连接的身份来自升级前的鉴权，不来自消息体。
		 1. 从请求上下文里取用户对象，取不到直接拒绝，连协议升级都不做。
		 2. 租户与用户随后被固化进连接对象，之后这条连接上所有消息都归这个身份，daemon 无法在消息里自报成别人。
		 3. 代价是连接生命周期内身份不可变：用户换了租户或令牌过期，必须断开重连。
		 4. 这套模型让 Hub 的索引可以只按租户加用户建，不必在每次派发时再校验一遍归属。
	*/
	userCtx, ok := r.Context().Value(authpkg.UserContextKey).(*authpkg.UserContext)
	if !ok || userCtx == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	ws, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		dh.logger.Error("websocket upgrade failed", zap.Error(err))
		return
	}

	tenantID := userCtx.TenantID
	userID := userCtx.UserID

	// onReply callback — routes replies back to the originating channel and/or Temporal workflow,
	// then broadcasts to all other channels configured for the same agent.
	// onReply 回调——把回复路由回原渠道和/或 Temporal workflow，再广播给同一 agent 的其他已配置渠道。
	onReply := func(ctx context.Context, meta daemon.ClaimMetadata, reply daemon.ReplyPayload) {
		// Signal Temporal workflow if this reply is for a scheduled task.
		// Skip daemon streams (synthetic "daemon:" prefix) — no Temporal workflow to signal.
		// 若该回复属于定时 task，则 signal 对应的 Temporal workflow；跳过 daemon stream（合成前缀 "daemon:"），它们没有可 signal 的 workflow。
		/*
			[CH30][→下一站] 只有非合成流、且元数据里带工作流 ID 的回复才需要发信号。
			 下一站：go/orchestrator/internal/httpapi/daemon_signal.go :: HandleSignal | 跨边界字段变化：工作流 ID、运行 ID、回复体三个字段进 JSON，落到 Temporal 时只剩信号名与回复体。
		*/
		if meta.WorkflowID != "" && !strings.HasPrefix(meta.WorkflowID, "daemon:") {
			dh.signalWorkflow(ctx, meta, reply)
		}

		// Outbound channel routing removed in OSS (channels package not available)
		// OSS 版本已移除出站渠道路由（没有 channels 包）。
	}

	// Approval callbacks
	// 审批回调
	onApprovalRequest := func(ctx context.Context, connID, tID, uID string, req daemon.DaemonApprovalRequest) {
		if dh.approvals == nil {
			return
		}
		dh.handleApprovalRequest(ctx, connID, tID, uID, req)
	}
	onApprovalResolved := func(ctx context.Context, resolved daemon.DaemonApprovalResolved) {
		if dh.approvals == nil {
			return
		}
		dh.handleApprovalResolved(ctx, resolved)
	}

	onDisconnect := func(ctx context.Context, connID string) {
		if dh.approvals == nil {
			return
		}
		cancelled, err := dh.approvals.CancelByConn(ctx, connID)
		if err != nil {
			dh.logger.Warn("failed to cancel approvals on disconnect",
				zap.String("conn_id", connID),
				zap.Error(err),
			)
		}
		if len(cancelled) > 0 {
			dh.logger.Info("cancelled pending approvals on disconnect",
				zap.String("conn_id", connID),
				zap.Strings("request_ids", cancelled),
			)
		}
	}

	onProactive := func(ctx context.Context, connID, tID, uID string, payload daemon.ProactivePayload) error {
		// Outbound channel routing removed in OSS
		// OSS 版本已移除出站渠道路由
		return nil
	}

	daemon.HandleConnection(r.Context(), dh.hub, ws, tenantID.String(), userID.String(), onReply, dh.logger,
		func(cbs *daemon.ConnCallbacks) {
			cbs.OnApprovalRequest = onApprovalRequest
			cbs.OnApprovalResolved = onApprovalResolved
			cbs.OnProactive = onProactive
			cbs.OnDisconnect = onDisconnect
		},
	)
}

// signalWorkflow sends a daemon reply signal to the Temporal workflow via the admin server.
// signalWorkflow 通过 admin server 向 Temporal workflow 发送 daemon 回复 signal。
/*
[CH30][★核心] 回复不直接回给调用方，而是绕一圈变成 Temporal 信号。
 1. 网关不认识工作流，只拿到元数据里的工作流 ID 与运行 ID，于是把回复发给编排进程的内部接口，由它去发信号。
 2. 走内部 HTTP 而不是直连 Temporal，是因为 Temporal 客户端在编排进程里，网关不想再持一份连接与命名空间配置。
 3. 这一跳失败只记日志、不重试：回复已经离开 daemon，重发可能造成重复；等待方最终会以自己的超时收场。
 4. 所以「daemon 说完成了」与「工作流知道完成了」之间有一段可能丢消息的缝隙。
*/
func (dh *DaemonHandler) signalWorkflow(ctx context.Context, meta daemon.ClaimMetadata, reply daemon.ReplyPayload) {
	if dh.adminURL == "" {
		dh.logger.Warn("cannot signal workflow: adminURL not configured", zap.String("workflow_id", meta.WorkflowID))
		return
	}

	payload := map[string]any{
		"workflow_id":     meta.WorkflowID,
		"workflow_run_id": meta.WorkflowRunID,
		"reply":           reply,
	}
	body, _ := json.Marshal(payload)

	signalCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	url := dh.adminURL + "/daemon/signal"
	req, err := http.NewRequestWithContext(signalCtx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		dh.logger.Error("failed to create signal request", zap.Error(err))
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if dh.eventsToken != "" {
		req.Header.Set("Authorization", "Bearer "+dh.eventsToken)
	}

	resp, err := signalClient.Do(req)
	if err != nil {
		dh.logger.Error("failed to signal workflow",
			zap.String("workflow_id", meta.WorkflowID),
			zap.Error(err),
		)
		return
	}
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		dh.logger.Error("workflow signal returned non-200",
			zap.String("workflow_id", meta.WorkflowID),
			zap.Int("status", resp.StatusCode),
		)
	}
}

// handleApprovalRequest broadcasts an approval to all channels for the agent.
// handleApprovalRequest 把审批广播到该 agent 的所有渠道。
func (dh *DaemonHandler) handleApprovalRequest(ctx context.Context, connID, tenantID, userID string, req daemon.DaemonApprovalRequest) {
	approval := daemon.PendingApproval{
		RequestID: req.RequestID,
		ConnID:    connID,
		TenantID:  tenantID,
		UserID:    userID,
		Agent:     req.Agent,
		Tool:      req.Tool,
		Args:      req.Args,
		ThreadID:  req.ThreadID,
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}

	if err := dh.approvals.Store(ctx, approval); err != nil {
		dh.logger.Error("failed to store approval", zap.Error(err), zap.String("request_id", req.RequestID))
		return
	}

	// Outbound channel broadcast removed in OSS
	// OSS 版本已移除出站渠道广播
}

// handleApprovalResolved dismisses channel approval messages when ShanClaw resolved first.
// handleApprovalResolved 在 ShanClaw 已先解决时，关闭渠道上的审批消息。
func (dh *DaemonHandler) handleApprovalResolved(ctx context.Context, resolved daemon.DaemonApprovalResolved) {
	_, err := dh.approvals.Resolve(ctx, resolved.RequestID)
	if err != nil {
		if err == daemon.ErrApprovalNotFound {
			dh.logger.Debug("approval already resolved", zap.String("request_id", resolved.RequestID))
			return
		}
		dh.logger.Error("failed to resolve approval", zap.Error(err), zap.String("request_id", resolved.RequestID))
		return
	}
}

// Valid approval decisions that the daemon recognizes.
// daemon 认可的有效审批决定。
var validDecisions = map[string]bool{
	"allow":        true,
	"deny":         true,
	"always_allow": true,
}

func isValidDecision(decision string) bool {
	return validDecisions[decision]
}

// ResolveApproval resolves an approval from a channel callback (Slack/LINE), sends
// the decision to the daemon, and dismisses other channel messages.
// ResolveApproval 处理来自渠道回调（Slack/LINE）的审批：把决定发给 daemon，并关闭其他渠道消息。
func (dh *DaemonHandler) ResolveApproval(ctx context.Context, requestID, decision, resolvedBy string) error {
	if !isValidDecision(decision) {
		return fmt.Errorf("invalid approval decision: %q", decision)
	}

	approval, err := dh.approvals.Resolve(ctx, requestID)
	if err != nil {
		return err
	}

	// Send approval_response to daemon — fail closed if delivery fails.
	// If the daemon can't receive the decision, re-store the approval so
	// another callback (or retry) can attempt delivery.
	// 向 daemon 发送 approval_response——投递失败即 fail closed；若 daemon 收不到决定，就把审批重新存回，供其他回调（或 retry）再次投递。
	payload, _ := json.Marshal(daemon.ApprovalResponsePayload{
		RequestID:  requestID,
		Decision:   decision,
		ResolvedBy: resolvedBy,
	})
	/*
		[CH30][!避坑] 审批决定发不出去时，把审批放回池子，而不是当作已处理。
		 1. 先把审批取出并标记已解决，再尝试推给 daemon；推送失败就把整条记录重新存回去。
		 2. 这样另一个响应方（另一个渠道、另一个前端）还能再试一次，不会出现界面显示已批准、机器上还在等的死局。
		 3. 重存也失败时才返回错误，让调用方知道这条审批已经处于不确定状态。
		 4. 判断标准：跨进程的确认类操作，失败要么可重试，要么必须显式暴露不确定，不能静默吞掉。
	*/
	if err := dh.hub.SendToConn(approval.ConnID, daemon.ServerMessage{
		Type:    daemon.MsgTypeApprovalResponse,
		Payload: payload,
	}); err != nil {
		dh.logger.Error("failed to send approval_response to daemon, re-storing approval",
			zap.String("request_id", requestID),
			zap.String("conn_id", approval.ConnID),
			zap.Error(err),
		)
		// Re-store so another responder can retry
		// 重新存回，便于其他响应方 retry
		if storeErr := dh.approvals.Store(ctx, approval); storeErr != nil {
			dh.logger.Error("failed to re-store approval after send failure",
				zap.String("request_id", requestID),
				zap.Error(storeErr),
			)
			return fmt.Errorf("approval_response delivery failed: %w; re-store also failed: %v", err, storeErr)
		}
		return fmt.Errorf("approval_response delivery failed (approval re-queued): %w", err)
	}

	// Outbound channel dismiss removed in OSS
	// OSS 版本已移除出站渠道 dismiss

	return nil
}

// Approvals returns the approval manager (used by interaction handlers).
// Approvals 返回审批 manager（供 interaction handler 使用）。
func (dh *DaemonHandler) Approvals() *daemon.ApprovalManager {
	return dh.approvals
}

/*
[CH30][跳过] 此处到文件末尾为状态查询与审批管理的辅助方法。
 1. 只在调试和渠道回调里用，不影响 daemon 主链，阅读时直接跳过。
*/
func (dh *DaemonHandler) HandleStatus(w http.ResponseWriter, r *http.Request) {
	userCtx, ok := r.Context().Value(authpkg.UserContextKey).(*authpkg.UserContext)
	if !ok || userCtx == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	count := dh.hub.ConnectedCount(userCtx.TenantID.String(), userCtx.UserID.String())
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int{"connected_daemons": count})
}
