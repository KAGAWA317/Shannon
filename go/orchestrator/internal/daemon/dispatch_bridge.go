package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const (
	dispatchStreamKey = "shannon:daemon:dispatch"
	dispatchGroup     = "daemon-hub"
	dispatchMaxLen    = 10000
)

// DispatchRequest is published to Redis by the orchestrator and consumed by the gateway Hub.
// DispatchRequest 由 orchestrator 发布到 Redis，由 gateway Hub 消费。
type DispatchRequest struct {
	TenantID string          `json:"tenant_id"`
	UserID   string          `json:"user_id"`
	Payload  MessagePayload  `json:"payload"`
	Meta     ClaimMetadata   `json:"meta"`
}

// PublishDispatch writes a dispatch request to the Redis stream.
// Called by DaemonDispatchActivity in the orchestrator process.
// The gateway Hub's SubscribeDispatches goroutine picks it up and dispatches to local WS connections.
// PublishDispatch 把派发 request 写入 Redis stream。
// 由 orchestrator 进程中的 DaemonDispatchActivity 调用。
// gateway Hub 的 SubscribeDispatches goroutine 取出并派发给本地 WS 连接。
func (h *Hub) PublishDispatch(ctx context.Context, req DispatchRequest) error {
	// [SG2:go6.dispatch.why-stream] 编排进程不能直接推 WebSocket，因为连接建在网关进程：两边独立部署、独立扩缩容，编排侧只有工作流和活动。
	// 用 Redis Stream 而不是点对点调用，是为了让多个网关副本都能消费——谁手上有这条连接谁去送；消费组保证同一条记录只被一个副本取走，但取走不等于送到。
	// 派发是广播式尽力而为，没有按用户路由，副本越多无效派发比例越高；Stream 上限 10000 条，超出按近似长度裁旧。
	data, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal dispatch request: %w", err)
	}

	_, err = h.claims.rc.XAdd(ctx, &redis.XAddArgs{
		Stream: dispatchStreamKey,
		MaxLen: dispatchMaxLen,
		Approx: true,
		Values: map[string]any{"data": string(data)},
	}).Result()
	if err != nil {
		return fmt.Errorf("redis xadd dispatch: %w", err)
	}
	return nil
}

// SubscribeDispatches reads dispatch requests from the Redis stream and dispatches
// them to locally connected WebSocket daemons. Only the gateway process should call this.
// Blocks until ctx is cancelled.
// SubscribeDispatches 从 Redis stream 读取派发 request 并投递给本地已连接的 WebSocket daemon。
// 只应由 gateway 进程调用。阻塞直到 ctx 被取消。
func (h *Hub) SubscribeDispatches(ctx context.Context) {
	rc := h.claims.rc

	// Create consumer group (idempotent)
// 创建 consumer group（幂等）
	rc.XGroupCreateMkStream(ctx, dispatchStreamKey, dispatchGroup, "0")

	consumerName := fmt.Sprintf("hub-%d", time.Now().UnixNano())

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		streams, err := rc.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    dispatchGroup,
			Consumer: consumerName,
			Streams:  []string{dispatchStreamKey, ">"},
			Count:    10,
			Block:    5 * time.Second,
		}).Result()
		if err != nil {
			if err == redis.Nil || ctx.Err() != nil {
				continue
			}
			h.logger.Warn("dispatch subscribe read error", zap.Error(err))
			time.Sleep(time.Second)
			continue
		}

		for _, stream := range streams {
			for _, msg := range stream.Messages {
				h.processDispatchMessage(ctx, rc, msg)
			}
		}
	}
}

func (h *Hub) processDispatchMessage(ctx context.Context, rc redis.Cmdable, msg redis.XMessage) {
	// [SG2:go6.dispatch.consumer-group] 消费组是幂等创建的，建组失败不检查；消费者名带纳秒时间戳，每次启动都是一个新消费者；读取只订阅新消息、批量 10 条、阻塞 5 秒，出错时只区分「暂时没消息」与「上下文已取消」，其余一律记一条 Warn 睡一秒重试，不区分 Redis 真故障。
	// 旧消费者没确认的记录不会转给新消费者，这条链路又没有死信队列，卡住的记录只能人工处理或等裁旧；[SG2:go6.dispatch.handoff-hub] 解包之后整份请求交给 Hub 派发，租户、用户、消息载荷、抢占元数据原样透传，目标选择和发送都在 Hub 里，派发失败只记一条 Warn，返回值不往上抛。
	// [SG2:go6.dispatch-ack-regardless] 函数末尾的 rc.XAck 不看派发成败：Dispatch 返回 nil 也好、报错也好，一律确认消费，任务在「已派发」与「已执行」之间没有任何落点；与 approvals 相反——那边推送失败会把记录放回池子，这边直接丢弃，不做重投也不留 DLQ。
	data, ok := msg.Values["data"].(string)
	if !ok {
		rc.XAck(ctx, dispatchStreamKey, dispatchGroup, msg.ID)
		return
	}

	var req DispatchRequest
	if err := json.Unmarshal([]byte(data), &req); err != nil {
		h.logger.Warn("invalid dispatch message", zap.Error(err))
		rc.XAck(ctx, dispatchStreamKey, dispatchGroup, msg.ID)
		return
	}

	// Dispatch to local WS connections
// 投递到本地的 WS 连接
	err := h.Dispatch(ctx, req.TenantID, req.UserID, req.Payload, req.Meta)
	if err != nil {
		h.logger.Warn("dispatch from stream failed",
			zap.String("tenant_id", req.TenantID),
			zap.Error(err),
		)
	}

	// ACK regardless — if no daemon is connected, retrying won't help
	// 无论如何都 ACK——若无 daemon 连接，retry 也无济于事
	rc.XAck(ctx, dispatchStreamKey, dispatchGroup, msg.ID)
}
