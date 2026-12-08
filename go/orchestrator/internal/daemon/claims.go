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
/*
[CH30][跳过] 此处到结构体结束为抢占元数据的字段清单，只是序列化载体。
 1. 字段含义在合并与回复两处会再出现，不必在这里逐行读，直接跳到抢锁那一段。
*/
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

/*
[CH30][导读] 抢占锁的全部实现，一百多行，核心只有一条 Redis 命令。
 1. 必看主干：TryClaim 抢锁、ExtendClaim 续租、ReleaseAllForConn 断线清理。
 2. 可直接跳过：元数据的字段清单与单条读取更新，看函数名即可。
 3. 上游是 Hub 的抢占、心跳、断线三个入口，下游只有 Redis，没有别的调用方。
 4. 这层不关心任务内容，只回答「这条消息现在有没有主人」。
*/
func NewClaimManager(rc redis.Cmdable) *ClaimManager {
	return &ClaimManager{rc: rc, claimTTL: 60 * time.Second}
}

// SetClaimTTL configures the initial claim TTL and heartbeat extension duration.
// SetClaimTTL 配置 claim 的初始 TTL 与心跳续期时长。
/*
[CH30][!避坑] 租期要能被配置改，但默认值必须自己兜住。
 1. 只在传入正数时才覆盖，传零或负数保持默认六十秒。
 2. 这样配置漏写、写成零、或者解析失败，都不会退化成锁永不过期——那会让一条崩溃的任务永久占住消息。
 3. 反过来也要注意：调用方在启动时只读一次配置，运行期改配置不生效，需要重启网关。
*/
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
	/*
		[CH30][★核心] 抢锁必须是「不存在才写」的单条原子命令。
		 1. 用不存在才写加过期时间一次完成，谁先到谁写进去，后到的拿到否，不存在两台机器同时成功的窗口。
		 2. 锁的值不是空标记，而是一整份元数据：连接 ID、渠道、线程、回复令牌、关联的执行 ID，拿到锁的人不用再回查云端。
		 3. 锁放在 Redis 而不是进程内存，是为了让多个网关副本共享同一份事实——甲副本派发的消息，乙副本上的 daemon 也能抢。
		 4. 状态只在 Redis 里活一个租期，Redis 重启会全部丢失，此时所有在跑的任务都变成无人占用。
	*/
	ok, err := cm.rc.SetNX(ctx, claimKey(messageID), data, cm.claimTTL).Result()
	if err != nil {
		return false, err
	}
	return ok, nil
}

// ExtendClaim extends the TTL on an existing claim (progress heartbeat).
// ExtendClaim 延长已有 claim 的 TTL（进度心跳）。
/*
[CH30][★核心] 续租是覆盖式而不是累加式，这个差别决定了故障时的行为。
 1. 每次心跳把过期时间重新设为完整租期，所以心跳一断，锁一定在租期到点时消失，不会被历史心跳堆出很长的残余时间。
 2. 租期长度可由配置覆盖，默认六十秒；调大能容忍更长的工具调用间隙，代价是进程崩溃后别人要等更久才能接手。
 3. 续租失败原样返回错误，调用方只记一条日志——丢一两次心跳不影响正确性，下一次会补上。
*/
func (cm *ClaimManager) ExtendClaim(ctx context.Context, messageID string, ttl time.Duration) error {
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
/*
[CH30][★核心] 断线清理是「全表扫描再按连接过滤」，不是维护反向索引。
 1. 用游标遍历所有抢占键，逐个读元数据比对连接 ID，命中的删掉并把消息 ID 收集起来返回。
 2. 选扫表而不是给每个连接维护一个集合，是因为断线是低频事件，而每次抢单都维护索引会给热路径加写放大。
 3. 代价是连接与抢占都多时这次扫描明显变慢，而且游标遍历只保证最终能扫到，不是同一时刻的一致性快照。
 4. 清理只删锁，不碰任务本身：正在那台机器上跑的工作没有任何中断机制，云端也不会收到通知。
*/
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
			cm.rc.Del(ctx, key)
			msgID := key[len(claimKeyPrefix):]
			released = append(released, msgID)
		}
	}
	return released, iter.Err()
}
