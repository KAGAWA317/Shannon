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

func (dh *DaemonHandler) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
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
			// [SG2:go6.gw.daemon.conn-identity] 连接身份取自升级前鉴权写进 r.Context 的用户对象，取不到就 401，连 WebSocket 升级都不做，所以不存在「先连上再自报身份」这条路。
			// 升级成功后 tenantID/userID 被取成字符串传给 daemon.HandleConnection，之后整条连接的消息都归这个身份，daemon 无法在消息体里换成别人。
			// 代价是身份在连接生命周期内不可变：令牌过期或换租户只能断开重连，而断开时 onDisconnect 会按 conn_id 把名下待批单删掉。
			// [SG2:go6.gw.daemon.reply-signal-gate] 只有 meta.WorkflowID 非空且不带 daemon: 前缀的回复才发信号；空 ID 的交互会话和网关自己合成的 daemon: 流在这里就被挡掉。
			// 少了这个判断，合成流的 ID 会被拿去拼信号名，打到一条根本不存在的 workflow 上，而失败只记日志，没有任何人会收到错误。
			// 过闸后 workflow_id、workflow_run_id、reply 三个字段打成 JSON POST 给 admin 端 /daemon/signal，落到 Temporal 只剩信号名与回复体，运行 ID 用来挑中那一次执行。
			cbs.OnApprovalRequest = onApprovalRequest
			cbs.OnApprovalResolved = onApprovalResolved
			cbs.OnProactive = onProactive
			cbs.OnDisconnect = onDisconnect
		},
	)
}

// signalWorkflow sends a daemon reply signal to the Temporal workflow via the admin server.
// signalWorkflow 通过 admin server 向 Temporal workflow 发送 daemon 回复 signal。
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
	// [SG2:go6.gw.daemon.signal-one-way] 回复不直接回给调用方，而是 POST 给编排进程的 admin 接口由它转成 Temporal 信号，网关因此不必持有 Temporal 客户端和命名空间配置。
	// 这一跳是单向的：adminURL 为空、请求构造失败、10 秒超时、非 200 状态码，全部只记日志就返回，不重试也不回传错误——回复已经离开 daemon，重发可能造成重复。
	// 后果是「daemon 报完成」与「workflow 收到完成」之间有一段会静默丢消息的缝隙，等待方只能靠自己的超时收场。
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
	// [SG2:go6.gw.daemon.approval-fail-closed] 裁决先在 Resolve 里原子取出并删除，再推给 daemon；推送失败就把整条记录写回，让另一个响应方还能再裁决一次，而不是界面显示已批准、机器上还在等。
	// 写回走 Store，TTL 重新算满 5 分钟而不是原单的剩余时间；写回也失败才返回错误——此时单子已删、决定没送达，这条审批处于不确定状态，调用方不能当成功。
	// 两个错误串分别表示「已重新排队可重试」和「重存也失败需人工介入」，日志 message 也不同，排障时先看是哪一条。
	return dh.approvals
}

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
