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
func (am *ApprovalManager) Resolve(ctx context.Context, requestID string) (PendingApproval, error) {
	// Lua script: atomic GET + DEL (first caller wins, subsequent get nil)
	// Lua 脚本：原子 GET + DEL（第一个调用方胜出，后续得到 nil）
	// [SG2:go6.approval.get-readonly] 这条取单路径只读不删：request_id 换出一份待批单（用户、工具、参数、渠道消息 ID），裁决与删除都在另一侧完成，所以读到的单子下一秒可能就没了。
	// 键走 shannon:daemon:approval: 前缀，活 5 分钟；键不存在映射成 ErrApprovalNotFound，其它 Redis 错误原样上抛，调用方不能把两者当同一件事。
	// 与任务审批不共享状态：那条的单号由活动现场生成、不落库、答复走 Temporal 信号；这条的单号由请求方给、落 Redis、答复走 HTTP 回调。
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
	// [SG2:go6.approval.resolve-once] 一次性靠一段 Lua 把读和删合成一步，不是靠锁：第一个调用方拿到内容，之后所有人拿到空值并被翻译成 ErrApprovalNotFound。
	// 批准、拒绝、断线撤销三条路可以同时到达，Redis 单线程执行脚本保证只有一条路拿到单子，多副本不用额外分布式锁。
	// 返回值不是字符串也按 not found 处理，只有内容解析失败才回真错误；代价是单子只活 5 分钟，等待方必须自己处理「单子消失」，不能假设答复一定来。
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
			// [SG2:go6.approval.cancel-on-disconnect] 连接一断就按连接 ID 把名下待批单扫出来删掉，不等 5 分钟过期；留着的话卡片还挂在聊天窗口，用户点同意时任务早没了或已换人。
			// 做法是 SCAN 前缀、逐键读出来比对 conn_id，命中即删并把 request_id 收集返给调用方去撤回消息。
			// 两处静默：单键读失败或解析失败直接跳过，这单留下继续挂着；删除失败也不报错，返回列表仍含该单——按返回值当「已清理」会误判。
			am.rc.Del(ctx, key)
			cancelled = append(cancelled, approval.RequestID)
		}
	}
	if err := iter.Err(); err != nil {
		return cancelled, fmt.Errorf("scan approvals: %w", err)
	}
	return cancelled, nil
}
