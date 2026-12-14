package activities

import (
	"context"
	"fmt"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/session"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/util"
	"go.uber.org/zap"
)

// UpdateSessionResult updates the session with final results from workflow execution
// UpdateSessionResult 把 workflow 执行的最终结果写回 session。
func (a *Activities) UpdateSessionResult(ctx context.Context, input SessionUpdateInput) (SessionUpdateResult, error) {
	a.logger.Info("Updating session with results",
		zap.String("session_id", input.SessionID),
		zap.Int("tokens_used", input.TokensUsed),
		zap.Int("agents_used", input.AgentsUsed),
		zap.Int("result_length", len(input.Result)),
	)

	// Validate input
	// 校验输入。
	if input.SessionID == "" {
		return SessionUpdateResult{
			Success: false,
			Error:   "session ID is required",
		}, fmt.Errorf("session ID is required")
	}

	// Get session from manager
	// 从 manager 取 session。
	// [SG2:go6.session.writeback-role] 一轮收尾把最终答案 append 进 Redis 的 history 并累加 token 与成本；写正文的落点只有这一处，但标题由 session_title 改同一份 session JSON。
	// 成本优先用调用方传入的 CostUSD，传了就不再按 pricing 反算；否则按 AgentUsage（带 cache 字段时走 CostForSplitWithCache）→ ModelUsed → 默认单价的顺序回退；它不写 Postgres，task 结果由另一条异步链路落库，所以 Redis 有答案、PG 没有时不算异常，也没有对账。
	// [SG2:go6.session.retry-double-count] 计费与记忆都落在这个可重试的 Activity 里：幂等靠整份覆盖写，覆盖不了累加字段，重试一次同一批 token 就再加一遍；TotalTokensUsed 是累加语义，超时重试后条数与 token 一起虚高，而 session 在 Redis、task 结果在 Postgres，两份状态各自演化，没有跨存储事务也没有补偿任务。
	sess, err := a.sessionManager.GetSession(ctx, input.SessionID)
	if err != nil {
		a.logger.Error("Failed to get session", zap.Error(err))
		return SessionUpdateResult{
			Success: false,
			Error:   fmt.Sprintf("Failed to get session: %v", err),
		}, err
	}

	// Update token usage and cost (centralized pricing; prefer per-agent, then model, then default).
	// When AgentUsage carries cache_read / cache_creation, use CostForSplitWithCache so the
	// computed cost reflects prompt-cache discount/premium pricing.
	// 更新 token 用量与开销（集中计费；优先按 agent，其次按 model，最后用默认值）。
	// 当 AgentUsage 带有 cache_read / cache_creation 时，改用 CostForSplitWithCache，
	// 让计算出的开销体现 prompt cache 的折扣/溢价。
	costUSD := input.CostUSD
	if costUSD <= 0 {
		if len(input.AgentUsage) > 0 {
			var total float64
			for _, au := range input.AgentUsage {
				model := au.Model
				if model == "" {
					a.logger.Warn("Pricing fallback used (missing model)", zap.Int("tokens", au.Tokens))
				} else if _, ok := pricing.PricePerTokenForModel(model); !ok {
					a.logger.Warn("Pricing model not found; using default", zap.String("model", model), zap.Int("tokens", au.Tokens))
				}
				switch {
				case au.CacheReadTokens > 0 || au.CacheCreationTokens > 0 || au.CacheCreation1hTokens > 0:
					total += pricing.CostForSplitWithCache(
						model, au.InputTokens, au.OutputTokens,
						au.CacheReadTokens, au.CacheCreationTokens, au.CacheCreation1hTokens, au.Provider,
					)
				case au.InputTokens > 0 || au.OutputTokens > 0:
					total += pricing.CostForSplit(model, au.InputTokens, au.OutputTokens)
				default:
					total += pricing.CostForTokens(model, au.Tokens)
				}
			}
			costUSD = total
		} else if input.ModelUsed != "" {
			if _, ok := pricing.PricePerTokenForModel(input.ModelUsed); !ok {
				a.logger.Warn("Pricing model not found; using default", zap.String("model", input.ModelUsed), zap.Int("tokens", input.TokensUsed))
			}
			// When CacheAwareTokensUsed is set, price the cache-inclusive total
			// so the model-only fallback doesn't undercount prompt-cache cost.
			// 当设置了 CacheAwareTokensUsed 时，按含 cache 的总量计价，
			// 以免只看 model 的回退路径低估 prompt cache 成本。
			tokensForPricing := max(input.CacheAwareTokensUsed, input.TokensUsed)
			costUSD = pricing.CostForTokens(input.ModelUsed, tokensForPricing)
		} else {
			tokensForPricing := max(input.CacheAwareTokensUsed, input.TokensUsed)
			costUSD = float64(tokensForPricing) * pricing.DefaultPerToken()
		}
	}

	// Prefer cache-aware token total for the session counter so prompt-cache
	// cost shows up in session.TotalTokensUsed and downstream context fields.
	// session 计数器优先使用 cache-aware 的 token 总数，让 prompt cache 开销
	// 能反映到 session.TotalTokensUsed 和下游的 context 字段里。
	tokensForSession := input.TokensUsed
	if input.CacheAwareTokensUsed > tokensForSession {
		tokensForSession = input.CacheAwareTokensUsed
	} else if len(input.AgentUsage) > 0 {
		// Derive cache-aware total from AgentUsage when caller didn't precompute it.
		// 调用方没预先计算时，从 AgentUsage 推导 cache-aware 总量。
		var derived int
		for _, au := range input.AgentUsage {
			derived += au.InputTokens + au.OutputTokens + au.CacheReadTokens + au.CacheCreationTokens
		}
		if derived > tokensForSession {
			tokensForSession = derived
		}
	}
	sess.UpdateTokenUsage(tokensForSession, costUSD)

	// Record metrics
	// 记录 metric。
	metrics.RecordSessionTokens(input.TokensUsed)

	// Add assistant message to history directly on sess to avoid stale overwrite
	// 直接往 sess 的 history 追加 assistant 消息，避免基于旧副本覆盖。
	if input.Result != "" {
		message := session.Message{
			ID:         fmt.Sprintf("msg-%d", time.Now().UnixNano()),
			Role:       "assistant",
			Content:    input.Result,
			Timestamp:  time.Now(),
			TokensUsed: input.TokensUsed,
			CostUSD:    costUSD,
		}
		// [SG2:go6.session.msg-id-clock] assistant 消息 ID 用 time.Now().UnixNano() 生成，Activity 一重试就多一条内容相同、ID 不同的回复。
		// GetSession → append → UpdateSession 三步没有幂等键，第二次执行会再 append 一遍；history 出现重复答案、token 计数翻倍，且没有去重或告警。
		// 规避要靠确定性 ID（workflowID 或 taskID 拼），并在写前检查 history 末尾是否已有该 ID。
		sess.History = append(sess.History, message)

		// Enforce max history limit (default 500)
		// 限制 history 最大条数（默认 500）。
		const maxHistory = 500
		if len(sess.History) > maxHistory {
			// [SG2:go6.session.history-cap] 助手回复进历史就是这一处：一条 role=assistant 的消息带本轮 token 与成本，写前若超过 maxHistory=500 就从头部切掉最旧的。
			// 500 是本文件写死的常量，manager 侧默认也是 500、配置里写成 1000；两处都在裁，实际保留条数以先触发的那次为准。
			// 只存最终答案，不存中间 thought/observation 与工具输出，所以多轮追问「你刚才查到的第二个数据从哪来」时历史里没有过程可查。
			sess.History = sess.History[len(sess.History)-maxHistory:]
		}
	}

	// Maintain conversational context for follow-up tasks
	// 维护对话 context，供后续 task 使用。
	sess.SetContextValue("last_updated_at", time.Now().UTC().Format(time.RFC3339))
	sess.SetContextValue("total_tokens_used", sess.TotalTokensUsed)
	sess.SetContextValue("total_cost_usd", sess.TotalCostUSD)
	if input.TokensUsed > 0 {
		sess.SetContextValue("last_tokens_used", input.TokensUsed)
	}
	if input.AgentsUsed > 0 {
		sess.SetContextValue("last_agents_used", input.AgentsUsed)
	}
	if input.Result != "" {
		sess.SetContextValue("last_response", util.TruncateString(input.Result, 500, false))
	}

	// Update session metadata
	// 更新 session metadata。
	if sess.Metadata == nil {
		sess.Metadata = make(map[string]any)
	}
	sess.Metadata["last_agents_used"] = input.AgentsUsed
	sess.Metadata["last_workflow_result"] = util.TruncateString(input.Result, 200, false)

	// Save session back to Redis
	// 把 session 写回 Redis。
	// [SG2:go6.session.update-overwrite] 收尾是整份 JSON 覆盖写 Redis，TTL 按 ExpiresAt 现算；写失败只返回 error 交给 Temporal 重试，这正是上面重复消息的来源。
	// 覆盖写会把并发写者的字段一起盖掉：同一轮 session_title 也在改同一份 JSON，两边都读整份再写回，后写的赢。
	// 它不碰 Postgres，同一个答案写两处（Redis 与 task_executions.result）既无事务也无对账。
	if err := a.sessionManager.UpdateSession(ctx, sess); err != nil {
		a.logger.Error("Failed to update session", zap.Error(err))
		return SessionUpdateResult{
			Success: false,
			Error:   fmt.Sprintf("Failed to update session: %v", err),
		}, err
	}

	a.logger.Info("Session updated successfully with token tracking",
		zap.String("session_id", input.SessionID),
		zap.Int("tokens_added", input.TokensUsed),
		zap.Float64("cost_added", costUSD),
		zap.Int("total_tokens", sess.TotalTokensUsed),
		zap.Float64("total_cost", sess.TotalCostUSD),
	)

	return SessionUpdateResult{
		Success: true,
		Error:   "",
	}, nil
}

// Helper function to truncate strings for logging
// Truncation unified in util.TruncateString
// 用于日志截断字符串的辅助函数。
// 截断逻辑已统一到 util.TruncateString。
