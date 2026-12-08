/*
[CH24][导读] 这是任务审批之外的第二套审批：守护进程发起工具调用前先建一张确认单，寄存在 Redis 里等外部渠道裁决。
 1. 角色：只负责存、取、删一张待批单，不做通知也不做等待——等的人在别的进程里。
 2. 必看：5 分钟 TTL 与先到先得的删除脚本，这两件事决定了「过期」和「重复点击」的语义。
 3. 可跳过：渠道消息 ID 的回填与按连接批量撤销，都是接入层细节。
 4. 上下游：上游是 gateway 的 daemon handler，下游是 Slack/LINE/网页回调；与 Temporal 的任务审批没有共享状态。
*/
package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	approvalKeyPrefix = "shannon:daemon:approval:"
	approvalTTL       = 5 * time.Minute
)

var ErrApprovalNotFound = errors.New("approval not found")
var ErrApprovalAlreadyResolved = errors.New("approval already resolved")

// PendingApproval represents an approval request broadcast to channels.
// PendingApproval 表示广播到各渠道的审批 request。
type PendingApproval struct {
	RequestID   string            `json:"request_id"`
	ConnID      string            `json:"conn_id"`
	TenantID    string            `json:"tenant_id"`
	UserID      string            `json:"user_id"`
	Agent       string            `json:"agent"`
	Tool        string            `json:"tool"`
	Args        string            `json:"args"`
	ThreadID    string            `json:"thread_id,omitempty"`    // Slack/LINE thread context for in-thread approvals 注：用于线程内审批的 Slack/LINE thread 上下文
	ChannelMsgs map[string]string `json:"channel_msgs,omitempty"` // channelID -> platform message ID (for dismissal) 注：channelID -> 平台消息 ID（用于撤回）
	CreatedAt   string            `json:"created_at"`
}

// ApprovalManager manages pending approval requests in Redis.
// Stateless — safe for multi-instance Cloud deployments.
// ApprovalManager 在 Redis 中管理待处理审批 request。
// 无状态——多实例 Cloud 部署下安全。
type ApprovalManager struct {
	rc redis.Cmdable
}

func NewApprovalManager(rc redis.Cmdable) *ApprovalManager {
	return &ApprovalManager{rc: rc}
}

func approvalKey(requestID string) string {
	return approvalKeyPrefix + requestID
}

// Store saves a pending approval with a 5-minute TTL.
// Store 保存待处理审批，TTL 为 5 分钟。
func (am *ApprovalManager) Store(ctx context.Context, approval PendingApproval) error {
	data, err := json.Marshal(approval)
	if err != nil {
		return err
	}
	return am.rc.Set(ctx, approvalKey(approval.RequestID), data, approvalTTL).Err()
}

// Get retrieves a pending approval without removing it.
// Get 读取待处理审批但不删除。
/*
[CH24][→下一站] 存进去的单子由网关的另一侧读出并裁决，这里只看它如何被取走。
 1. 下一站：go/orchestrator/cmd/gateway/internal/handlers/daemon.go :: handleApprovalResolved ｜ 跨边界字段变化：request_id 进来，换出一份 PendingApproval（含用户、工具、参数），裁决结果再回给守护进程。
 2. 对照任务审批：那条路的单号由活动现场生成、不落库，答复靠 Temporal 信号；这条路的单号由请求方给、落在 Redis，答复靠 HTTP 回调。两者别混着讲。
*/
func (am *ApprovalManager) Get(ctx context.Context, requestID string) (PendingApproval, error) {
	data, err := am.rc.Get(ctx, approvalKey(requestID)).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return PendingApproval{}, ErrApprovalNotFound
		}
		return PendingApproval{}, err
	}
	var approval PendingApproval
	if err := json.Unmarshal(data, &approval); err != nil {
		return PendingApproval{}, err
	}
	return approval, nil
}

// Resolve atomically retrieves and deletes a pending approval.
// Returns ErrApprovalNotFound if already resolved or expired (first-response-wins).
// Resolve 原子地取出并删除待处理审批。
// 若已处理或已过期则返回 ErrApprovalNotFound（先到先得）。
/*
[CH24][★核心] 一次审批只允许生效一次，靠的不是锁，而是一段把「读」和「删」合成一步的 Redis 脚本。
 1. 流程：脚本 GET 到值就立刻 DEL，把内容返回给第一个调用方；后续调用拿到空值，被翻译成 not found。
 2. 收益：批准、拒绝、过期清理三条路可以并发到达，Redis 单线程执行脚本保证只有一条路拿到单子；多副本部署也不需要额外的分布式锁。
 3. 状态归属：单子只在 Redis 活 5 分钟，进程重启不影响；代价是等待方必须自己能处理「单子已消失」，不能假设答复一定会来。
*/
func (am *ApprovalManager) Resolve(ctx context.Context, requestID string) (PendingApproval, error) {
	// Lua script: atomic GET + DEL (first caller wins, subsequent get nil)
	// Lua 脚本：原子 GET + DEL（第一个调用方胜出，后续得到 nil）
	script := redis.NewScript(`
		local data = redis.call("GET", KEYS[1])
		if not data then return nil end
		redis.call("DEL", KEYS[1])
		return data
	`)
	val, err := script.Run(ctx, am.rc, []string{approvalKey(requestID)}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return PendingApproval{}, ErrApprovalNotFound
		}
		return PendingApproval{}, err
	}
	data, ok := val.(string)
	if !ok {
		return PendingApproval{}, ErrApprovalNotFound
	}
	var approval PendingApproval
	if err := json.Unmarshal([]byte(data), &approval); err != nil {
		return PendingApproval{}, err
	}
	return approval, nil
}

// UpdateChannelMsg adds a platform message ID to a pending approval (for later dismissal).
// UpdateChannelMsg 为待处理审批补充平台消息 ID（便于后续撤回）。
func (am *ApprovalManager) UpdateChannelMsg(ctx context.Context, requestID, channelID, platformMsgID string) error {
	approval, err := am.Get(ctx, requestID)
	if err != nil {
		return err
	}
	if approval.ChannelMsgs == nil {
		approval.ChannelMsgs = make(map[string]string)
	}
	approval.ChannelMsgs[channelID] = platformMsgID

	data, err := json.Marshal(approval)
	if err != nil {
		return err
	}
	// Re-set with remaining TTL
	// 以剩余 TTL 重新设置
	ttl, err := am.rc.TTL(ctx, approvalKey(requestID)).Result()
	if err != nil || ttl <= 0 {
		ttl = approvalTTL
	}
	return am.rc.Set(ctx, approvalKey(requestID), data, ttl).Err()
}

// CancelByConn removes all pending approvals for a specific connection (daemon disconnect cleanup).
// CancelByConn 移除某个连接的全部待处理审批（daemon 断连清理）。
/*
[CH24][!避坑] 连接断开时主动撤销这个连接名下的所有待批单，而不是等 TTL 自然过期。
 1. 平时容易漏：审批单只设过期时间，客户端断线后卡片还挂在聊天窗口里，用户点「同意」时任务早就不在了，或者批到了一个已经换人的会话。
 2. 这里按前缀扫描、逐条比对连接 ID、命中就删，并把撤销的单号返回给调用方去更新界面。
 3. 避开的是**幽灵审批**：批准动作落在一个已经不存在的前端会话上，日志里只剩一条 not found，没人能解释。
*/
func (am *ApprovalManager) CancelByConn(ctx context.Context, connID string) ([]string, error) {
	var cancelled []string
	iter := am.rc.Scan(ctx, 0, approvalKeyPrefix+"*", 100).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		data, err := am.rc.Get(ctx, key).Bytes()
		if err != nil {
			continue
		}
		var approval PendingApproval
		if err := json.Unmarshal(data, &approval); err != nil {
			continue
		}
		if approval.ConnID == connID {
			am.rc.Del(ctx, key)
			cancelled = append(cancelled, approval.RequestID)
		}
	}
	if err := iter.Err(); err != nil {
		return cancelled, fmt.Errorf("scan approvals: %w", err)
	}
	return cancelled, nil
}
