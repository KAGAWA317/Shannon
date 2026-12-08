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
	/*
		[CH30][★核心] 为什么不让编排进程直接推 WebSocket：因为连接不在它手上。
		 1. WebSocket 连接建立在网关进程，编排进程只跑工作流与活动，两边独立部署、独立扩缩容。
		 2. 用 Stream 而不是点对点调用，是为了让多个网关副本都能消费：谁手上有这条连接，谁就去送。
		 3. 消费组保证同一条记录只被一个副本取走，但取走不等于送到——目标用户可能连在另一个副本上。
		 4. 这个设计默认派发是广播式的尽力而为，没有按用户做路由，所以副本越多，无效派发的比例越高。
	*/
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
/*
[CH30][导读] 一条 Redis Stream，把「要派发」这件事从编排进程传到网关进程。
 1. 必看主干：PublishDispatch 写入、SubscribeDispatches 的消费循环、processDispatchMessage 的解包与确认。
 2. 可直接跳过：请求结构体的字段定义，它只是把载荷和元数据打个包。
 3. 上游是 Temporal 侧的派发活动，下游是 Hub 的派发方法；两侧不在同一个进程，这是整章唯一必须跨进程的地方。
 4. 读的时候重点看什么时候确认消费，那决定了消息会不会重投。
*/
func (h *Hub) PublishDispatch(ctx context.Context, req DispatchRequest) error {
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
	/*
		[CH30][★核心] 消费组是幂等创建的，消费者名字每次启动都不同。
		 1. 启动时先建组再读，重复启动不会报错；组不存在时从头开始，保证不丢已写入的请求。
		 2. 消费者名带纳秒时间戳，意味着进程重启后是一个新的消费者，旧消费者没确认的记录不会自动转给它。
		 3. 读取用阻塞五秒的批量拉取，出错就睡一秒重试，不区分「暂时没有新消息」与「Redis 真出问题」。
		 4. 这条链路没有死信队列，卡住的待确认记录会一直挂在组里，只能靠人工或过期清理。
	*/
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
				/*
					[CH30][→下一站] 解包之后就把请求交给 Hub，剩下的目标选择与发送都在那边。
					 下一站：go/orchestrator/internal/daemon/hub.go :: Dispatch | 跨边界字段变化：租户、用户、消息载荷、抢占元数据原样透传，不增不减。
				*/
				h.processDispatchMessage(ctx, rc, msg)
			}
		}
	}
}

func (h *Hub) processDispatchMessage(ctx context.Context, rc redis.Cmdable, msg redis.XMessage) {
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

	/*
		[CH30][!防学歪] 这里选择了投递一次、成败都确认，是明确的取舍而不是疏忽。
		 1. 无论本地派发成功还是失败都会确认消费，注释写的理由是「没有 daemon 连接时重试也没用」。
		 2. 照抄会以为 Stream 天然给了至少一次投递：消息一旦确认就再也回不来，任务在「已派发」和「已执行」之间没有任何落点。
		 3. 标准做法是把派发结果落成可查询的状态（谁派的、派给谁、有没有人抢），再配一个巡检把长时间无人抢占的记录判死或改派；只靠 Stream 的确认语义兜不住业务上的任务去向。
	*/
	// ACK regardless — if no daemon is connected, retrying won't help
	// 无论如何都 ACK——若无 daemon 连接，retry 也无济于事
	rc.XAck(ctx, dispatchStreamKey, dispatchGroup, msg.ID)
}
