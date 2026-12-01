/*
[CH07][导读] 这个文件回答两个问题：什么时候允许压缩、压完之后把状态记在哪。它不生成摘要，只做闸门与记账。
 1. 角色：CheckCompressionNeeded 判阈值与频率，UpdateCompressionStateActivity 把时间、消息数、累计次数写回 session。
 2. 必看：40 行的 0.75 阈值、62 与 75 行两次从 session 元数据取值的类型断言、150 行的状态结构。
 3. 可跳过：45、65、78、96 行的指标计数，它们只影响监控面板。
 4. 上下游：上游是各策略 workflow 按名字发起的 activity 调用；下游是压缩 Activity 与 session manager。
*/
package activities

import (
	"context"
	"fmt"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"go.uber.org/zap"
)

// CheckCompressionNeededInput checks if compression should be triggered
// CheckCompressionNeededInput 是判断是否需要触发 compression 的入参。
type CheckCompressionNeededInput struct {
	SessionID       string `json:"session_id"`
	MessageCount    int    `json:"message_count"`
	EstimatedTokens int    `json:"estimated_tokens"`
	ModelTier       string `json:"model_tier"`
}

// CheckCompressionNeededResult indicates if compression should proceed
// CheckCompressionNeededResult 表示是否应该继续做 compression。
type CheckCompressionNeededResult struct {
	ShouldCompress bool   `json:"should_compress"`
	Reason         string `json:"reason"`
}

// CheckCompressionNeeded determines if context compression should be triggered
// This activity checks token thresholds and rate limits via session state
// CheckCompressionNeeded 判断是否应触发 context compression；
// 该 activity 通过 session 状态检查 token 阈值与频率限制。
// CheckCompressionNeeded 判定是否应触发 context 压缩；
// 该 activity 通过 session 状态检查 token 阈值与频率限制（rate limit）。
func (a *Activities) CheckCompressionNeeded(ctx context.Context, in CheckCompressionNeededInput) (CheckCompressionNeededResult, error) {
	logger := zap.L()

	// Get model window and threshold
	// 取 model 的 context 窗口与阈值。
	modelWindow := GetModelWindowSize(in.ModelTier)
	/*
		[CH07][★核心] 阈值是窗口的 75%，而窗口来自一张按档位写死的常量表；档位传错，阈值整体偏移。
		 1. 算术：small 6000、medium 24000、large 96000、xlarge 150000；估算函数是「字节数除以四，再加每条五」，对中文是低估——一个汉字三字节只算 0.75 token，实际约 1 到 1.5，所以中文会话总是晚触发。
		 2. 后果：等到估算值过线时，真实 token 可能已经超过窗口；下一次调用直接撞 provider 的长度错误，而这一层没有任何兜底。
		 3. 业界做法：OpenAI 与 Anthropic 都用真实分词器计数，误差在个位数；这里用字符数近似，英文尚可，中文与代码偏差很大。
		 4. 规避：至少按字符数而不是字节数估算，或对中文用 1.5 token 每字的系数；更好的做法是接 provider 的分词接口。
	*/
	threshold := int(float64(modelWindow) * 0.75)

	// Check token threshold first
	// 先检查 token 阈值。
	if in.EstimatedTokens < threshold {
		/*
			[CH07][跳过] 这几行只是监控计数，skipped、triggered、failed 三个标签，不影响任何判定。
			 1. 为什么可以跳：它们不改返回值、不改状态、不改日志级别；排障时看面板比读代码快。
			 2. 唯一值得记的是标签含义：skipped 会在「低于阈值」「新消息不够」「间隔太短」三种情况下自增，它涨了不代表配置有错。
		*/
		metrics.CompressionEvents.WithLabelValues("skipped").Inc()
		return CheckCompressionNeededResult{
			ShouldCompress: false,
			Reason:         "Below token threshold",
		}, nil
	}

	// Check rate limiting via session state
	// 通过 session 状态检查频率限制。
	if a.sessionManager != nil && in.SessionID != "" {
		sessData, err := a.sessionManager.GetSession(ctx, in.SessionID)
		if err == nil && sessData != nil && sessData.Metadata != nil {
			// Check compression state for rate limiting
			// 读取 compression 状态以判断是否触发过于频繁。
			if compState, ok := sessData.Metadata["compression_state"].(map[string]any); ok {
				// Check message count since last compression
				// 检查距上次 compression 的消息条数。
				/*
					[CH07][!坑点] 频率限制读的是 session 元数据，而元数据在 Redis 里是 JSON——取回来数字是浮点，这里按整数断言，永远失败。
					 1. 触发条件：orchestrator 重启、换一个副本、或本地缓存把 session 挤掉；下一次 GetSession 从 Redis 反序列化，这个计数字段变成浮点，断言返回假，整段「至少 20 条新消息」的判断被跳过。
					 2. 静默后果：限流只剩 30 分钟那一条，而 75 行取上次压缩时间用的是 64 位整数断言，同样失败——两条限流在跨进程后同时失效，压缩可以在每次请求都触发。
					 3. 只有在同一进程、同一份本地缓存里（刚写过整数）才生效；也就是说限流是「本进程内有效」的。
					 4. 规避：统一按浮点读再显式转换；或者把压缩状态放进独立的 Redis 哈希，读写都用字符串，绕开 map 的类型漂移。
				*/
				if lastCount, ok := compState["last_message_count"].(int); ok {
					messagesSince := in.MessageCount - lastCount
					if messagesSince < 20 { // Minimum 20 new messages 注：至少积累 20 条新消息，避免压缩过于频繁。
						metrics.CompressionEvents.WithLabelValues("skipped").Inc()
						return CheckCompressionNeededResult{
							ShouldCompress: false,
							Reason:         "Insufficient new messages since last compression",
						}, nil
					}
				}

				// Check time since last compression
				// 检查距上次 compression 的时间间隔。
				if lastTime, ok := compState["last_compressed_at"].(int64); ok {
					timeSince := time.Since(time.Unix(lastTime, 0))
					if timeSince < 30*time.Minute { // Minimum 30 minutes 注：距上次压缩至少 30 分钟。
						metrics.CompressionEvents.WithLabelValues("skipped").Inc()
						return CheckCompressionNeededResult{
							ShouldCompress: false,
							Reason:         "Too soon since last compression",
						}, nil
					}
				}
			}
		}
	}

	logger.Info("Compression check passed",
		zap.String("session_id", in.SessionID),
		zap.Int("tokens", in.EstimatedTokens),
		zap.Int("threshold", threshold),
		zap.Int("messages", in.MessageCount),
	)

	metrics.CompressionEvents.WithLabelValues("triggered").Inc()
	return CheckCompressionNeededResult{
		ShouldCompress: true,
		Reason:         "Token threshold exceeded and rate limits passed",
	}, nil
}

// UpdateCompressionStateInput updates session after compression
// UpdateCompressionStateInput 是 compression 之后更新 session 的入参。
type UpdateCompressionStateInput struct {
	SessionID    string `json:"session_id"`
	MessageCount int    `json:"message_count"`
}

// UpdateCompressionStateResult indicates update success
// UpdateCompressionStateResult 表示更新是否成功。
type UpdateCompressionStateResult struct {
	Updated bool   `json:"updated"`
	Error   string `json:"error,omitempty"`
}

// UpdateCompressionStateActivity updates the compression state in session after successful compression
// UpdateCompressionStateActivity 在 compression 成功后更新 session 中的 compression 状态。
func (a *Activities) UpdateCompressionStateActivity(ctx context.Context, in UpdateCompressionStateInput) (UpdateCompressionStateResult, error) {
	if a.sessionManager == nil || in.SessionID == "" {
		return UpdateCompressionStateResult{Updated: false}, nil
	}

	// Get current session
	// 取当前 session。
	sessData, err := a.sessionManager.GetSession(ctx, in.SessionID)
	if err != nil || sessData == nil {
		return UpdateCompressionStateResult{
			Updated: false,
			Error:   "Session not found",
		}, nil
	}

	// Get or create compression state
	// 取出或创建 compression 状态。
	totalCompressions := 0
	if sessData.Metadata == nil {
		sessData.Metadata = make(map[string]any)
	}

	if compState, ok := sessData.Metadata["compression_state"].(map[string]any); ok {
		if total, ok := compState["total_compressions"].(int); ok {
			totalCompressions = total
		}
	}
	totalCompressions++

	// Update compression state
	// 更新 compression 状态。
	/*
		[CH07][★核心] 压缩状态的落点是 session 的元数据，最终写进 Redis 的整个 session JSON——不是 Postgres，也不是单独的键。
		 1. 内容：上次压缩时间（Unix 秒）、当时的消息条数、累计压缩次数三个字段，整块替换而不是合并。
		 2. 写入路径：读 session、改 map、更新 session，saveSession 把整个结构序列化后写回 session 键，TTL 跟着过期时间走。
		 3. 后果：并发的两个压缩 activity 会互相覆盖（读、改、写之间没有原子性）；多副本部署时，一个副本写的状态可能被另一个副本用旧值盖回去。
		 4. 另一个后果：session 过期后压缩状态一起消失，累计次数归零；它不是可审计的计数，只是限流用的临时标记。
	*/
	sessData.Metadata["compression_state"] = map[string]any{
		"last_compressed_at": time.Now().Unix(),
		"last_message_count": in.MessageCount,
		"total_compressions": totalCompressions,
	}

	// Persist the updated session
	// 持久化更新后的 session。
	if err := a.sessionManager.UpdateSession(ctx, sessData); err != nil {
		zap.L().Error("Failed to persist compression state",
			zap.String("session_id", in.SessionID),
			zap.Error(err),
		)
		return UpdateCompressionStateResult{
			Updated: false,
			Error:   fmt.Sprintf("Failed to persist: %v", err),
		}, nil
	}

	zap.L().Info("Updated and persisted compression state",
		zap.String("session_id", in.SessionID),
		zap.Int("message_count", in.MessageCount),
		zap.Int("total_compressions", totalCompressions),
	)

	return UpdateCompressionStateResult{Updated: true}, nil
}
