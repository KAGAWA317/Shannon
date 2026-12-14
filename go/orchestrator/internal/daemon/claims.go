package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var ErrClaimNotFound = errors.New("claim not found")

const claimKeyPrefix = "shannon:daemon:claim:"

// ClaimMetadata stored alongside each claim in Redis.
// ClaimMetadata 与每个 claim 一起存储在 Redis 中。
type ClaimMetadata struct {
	ConnID        string `json:"conn_id"`
	ChannelID     string `json:"channel_id,omitempty"`
	ChannelType   string `json:"channel_type"`
	ThreadID      string `json:"thread_id,omitempty"`
	ReplyToken    string `json:"reply_token,omitempty"`
	AgentName     string `json:"agent_name,omitempty"`
	Timestamp     string `json:"timestamp"`
	WorkflowID    string `json:"workflow_id,omitempty"`
	WorkflowRunID string `json:"workflow_run_id,omitempty"`
}

// ClaimManager coordinates message claims via Redis.
// ClaimManager 通过 Redis 协调消息 claim。
type ClaimManager struct {
	rc       redis.Cmdable
	claimTTL time.Duration // initial claim TTL (default 60s) 注：初始 claim TTL（默认 60s）
}

func NewClaimManager(rc redis.Cmdable) *ClaimManager {
	return &ClaimManager{rc: rc, claimTTL: 60 * time.Second}
}

// SetClaimTTL configures the initial claim TTL and heartbeat extension duration.
// SetClaimTTL 配置 claim 的初始 TTL 与心跳续期时长。
func (cm *ClaimManager) SetClaimTTL(ttl time.Duration) {
	if ttl > 0 {
		cm.claimTTL = ttl
	}
}

func claimKey(messageID string) string {
	return fmt.Sprintf("%s%s", claimKeyPrefix, messageID)
}

// TryClaim atomically claims a message. Returns true if this caller won.
// TryClaim 原子地占用一条消息。若本次调用方胜出则返回 true。
func (cm *ClaimManager) TryClaim(ctx context.Context, messageID string, meta ClaimMetadata) (bool, error) {
	data, err := json.Marshal(meta)
	if err != nil {
		return false, err
	}
	// [SG2:go6.claim.ttl-floor] 租期只接受正数：传零、负数，等于没覆盖，保持默认 60 秒，防的是配置写成 0 让锁永不过期、一条崩溃任务永久占住消息。
	// 覆盖只在构造之后那一次调用生效，运行期改配置不生效，要重启网关。
	// 租期同时就是心跳续期长度：调大能容忍更长的工具调用间隙，代价是进程崩了别人要等更久才能接手。
	ok, err := cm.rc.SetNX(ctx, claimKey(messageID), data, cm.claimTTL).Result()
	if err != nil {
		return false, err
	}
	return ok, nil
}

// ExtendClaim extends the TTL on an existing claim (progress heartbeat).
// ExtendClaim 延长已有 claim 的 TTL（进度心跳）。
func (cm *ClaimManager) ExtendClaim(ctx context.Context, messageID string, ttl time.Duration) error {
	// [SG2:go6.claim.setnx-atomic] 抢锁是 SetNX 带过期时间的单条命令：谁先写进去谁赢，后到的拿到否，不存在两台机器同时成功的窗口。
	// 锁值不是空标记，而是一整份元数据（连接、渠道、线程、回复令牌、执行 ID），抢到的人不用回查云端；锁放 Redis 是为了甲副本派的消息乙副本也能抢。
	// 代价：状态只在 Redis 里活一个租期，Redis 重启或清库后所有在跑任务都变成无人占用，而正在干活的机器对此一无所知。
	return cm.rc.Expire(ctx, claimKey(messageID), ttl).Err()
}

// GetClaim retrieves claim metadata.
// GetClaim 读取 claim 元数据。
func (cm *ClaimManager) GetClaim(ctx context.Context, messageID string) (ClaimMetadata, error) {
	data, err := cm.rc.Get(ctx, claimKey(messageID)).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return ClaimMetadata{}, ErrClaimNotFound
		}
		return ClaimMetadata{}, err
	}
	var meta ClaimMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return ClaimMetadata{}, err
	}
	return meta, nil
}

// UpdateClaim updates the claim metadata in Redis without changing TTL.
// UpdateClaim 更新 Redis 中的 claim metadata，不改变 TTL。
func (cm *ClaimManager) UpdateClaim(ctx context.Context, messageID string, meta ClaimMetadata) error {
	// [SG2:go6.claim.renew-overwrite] 续租是把过期时间重设成完整租期，不是往剩余时间上累加：心跳一断，锁必定在租期到点消失，不会被历史心跳堆出很长的残余时间。
	// 续期长度由网关侧注入，daemon 报上来的值不参与；键已不存在时 Redis 返回 0 且不报错，于是续租「成功」但没人持锁，daemon 会接着跑。
	// 其它错误原样上抛，调用方只记一条日志——丢一两次心跳不影响正确性，下一次会补上。
	key := claimKey(messageID)
	data, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("marshal claim: %w", err)
	}
	ttl, err := cm.rc.TTL(ctx, key).Result()
	if err != nil || ttl <= 0 {
		return ErrClaimNotFound
	}
	return cm.rc.Set(ctx, key, data, ttl).Err()
}

// ReleaseClaim deletes a claim (after reply or disconnect).
// ReleaseClaim 删除 claim（回复后或断连后）。
func (cm *ClaimManager) ReleaseClaim(ctx context.Context, messageID string) error {
	return cm.rc.Del(ctx, claimKey(messageID)).Err()
}

// ReleaseAllForConn releases all claims held by a specific connection.
// ReleaseAllForConn 释放某个连接持有的全部 claim。
func (cm *ClaimManager) ReleaseAllForConn(ctx context.Context, connID string) ([]string, error) {
	var released []string
	iter := cm.rc.Scan(ctx, 0, claimKeyPrefix+"*", 100).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		data, err := cm.rc.Get(ctx, key).Bytes()
		if err != nil {
			continue
		}
		var meta ClaimMetadata
		if err := json.Unmarshal(data, &meta); err != nil {
			continue
		}
		if meta.ConnID == connID {
			// [SG2:go6.claim.sweep-by-scan] 断线清锁是游标全表扫描再按连接过滤，不维护反向索引：断线是低频事件，而每次抢单都维护索引会给热路径加写放大。
			// 命中就删并收集消息 ID；单键读失败或解析失败跳过，删除失败也不报错，被跳过的锁只能等它自己过期。
			// 代价：连接和抢占都多时扫描明显变慢，游标遍历只保证最终能扫到，不是同一时刻的快照；清理只删锁，不打断那台机器上正在跑的工作，云端也收不到通知。
			cm.rc.Del(ctx, key)
			msgID := key[len(claimKeyPrefix):]
			released = append(released, msgID)
		}
	}
	return released, iter.Err()
}
