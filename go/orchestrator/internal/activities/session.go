/*
[CH01][导读] 会话状态的写回点：跨任务的记忆活在这一层，而不是 Postgres 的 task 行里。
 1. 角色：把本轮结果、token 用量、成本写回 Redis 里的 session，供下一次提交时被 memory 检索读到。
 2. 必看：UpdateSessionResult（写回与计费）、它依赖的 sessionManager、以及缺失 model 时的定价兜底。
 3. 可跳过：agent 维度的成本分摊细节、缓存读写定价分支。
 4. 上下游：上游是 strategies 的收尾 activity；下游是 Redis session 与 pricing 表。
*/
/*
[CH09][导读] 一轮结束时唯一往会话里写东西的地方。它把答案 append 进 Redis 的 history，顺手把 token 和成本累加进去。
 1. 角色：Activity，由各 strategy 在收尾时调用（react.go、dag.go、research.go、supervisor 等十几处）。输入是本轮结果、token 数、每个 agent 的用量。
 2. 必看：成本反算的三条分支（有 AgentUsage / 只有 ModelUsed / 都没有）、append assistant 消息那几行、以及最后整份 UpdateSession 写回 Redis。
 3. 可跳过：metrics.RecordSessionTokens 与末尾的日志；它们只上报，不改状态。
 4. 上下游：上游 strategies 的收尾 → 本文件 → 下游 session.Manager.UpdateSession（Redis）。注意它不写 Postgres，task 行是另一条异步链路写的。
*/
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
/*
[CH01][★核心] 记忆与计费都在这个 activity 里落，而它是可重试的——幂等性靠覆盖写而不是去重键。
 1. 落点：session 在 Redis（sessionManager），task 结果在 Postgres，两份状态各自演化，没有跨存储事务。
 2. 计费语义：成本在这里用 pricing 表反算，所以预算是事前约束、成本是事后统计，两者不会互相校验。
 3. 重放影响：Activity 重试会再写一次 session，同样的 token 可能被计两次，除非上层传入的是累计值而非增量。
*/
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
		/*
			[CH09][!坑点] 消息 ID 用 time.Now().UnixNano() 生成，整个 Activity 又是可重试的——重试一次就多一条内容相同、ID 不同的 assistant 消息。
			 1. 触发条件：Temporal 因超时/worker 重启重试该 Activity（默认策略下最多数次）。GetSession → append → UpdateSession 三步没有幂等键，第二次执行会再 append 一遍。
			 2. 静默后果：Redis 里的 history 出现重复答案，条数虚高、token 计数翻倍（UpdateTokenUsage 是累加），下一轮的窗口里塞着两份一样的回复。没有任何去重逻辑，也没有日志提示。
			 3. 业界对照：OpenAI 的 message 由服务端分配稳定 id、写入是幂等的 upsert；Anthropic 干脆不存。这里的「服务端存 + 时间戳当 id」两头不靠。
			 4. 自研规避：用 workflowID 或 taskID 拼一个确定性 ID（同一轮永远同一个），写之前先看 history 末尾有没有这个 ID；或者把追加改成 Redis List 的 RPUSH + 重试前 LREM 去重。
		*/
		message := session.Message{
			ID:         fmt.Sprintf("msg-%d", time.Now().UnixNano()),
			Role:       "assistant",
			Content:    input.Result,
			Timestamp:  time.Now(),
			TokensUsed: input.TokensUsed,
			CostUSD:    costUSD,
		}
		/*
			[CH09][★核心] 这里的 append 就是「助手回复进入历史」的全部实现：一条 role=assistant 的 Message，内容是最终答案，带本轮 token 和成本。
			 1. 机制：直接改 sess（GetSession 返回的指针）上的 History，再整份 UpdateSession 写回。注释特意写了「直接往 sess 的 history 追加，避免基于旧副本覆盖」——它防的是同一函数内的旧副本，防不了另一个进程。
			 2. 截断：本地常量 500 条，超了从头部切。注意这个 500 是写死的，和 manager 的 maxHistory（配置 1000）不是一个数：manager 那层只在 AddMessage 里裁，这里裁到 500，所以实际保留条数以先触发的那次为准。
			 3. 内容边界：只存最终汇总答案，不存中间迭代的 thought/observation，也不存工具输出。下一轮模型看到的历史里，上一轮的工具调用过程完全不存在。
			 4. 后果：多轮追问「你刚才查到的第二个数据是从哪来的」这类问题，模型答不上来，因为历史里只有结论没有过程。要补只能靠 event_logs（前端看）或向量记忆（另一条链路）。
		*/
		sess.History = append(sess.History, message)

		// Enforce max history limit (default 500)
		// 限制 history 最大条数（默认 500）。
		const maxHistory = 500
		if len(sess.History) > maxHistory {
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
	/*
		[CH09][→下一站] 收尾是 UpdateSession：整份 JSON 覆盖写 Redis，TTL 由 ExpiresAt 现算。这一步失败只返回 error，让 Temporal 重试——也就是上面那条重复消息的来源。
		 1. 注意它不碰 Postgres：task_executions 的 result 是另一条链路（db/task_writer + workflow 的持久化 Activity）写的。同一个答案写两处，一边 Redis、一边 PG，没有事务也没有对账。
		 2. 下一站：go/orchestrator/internal/activities/session_title.go —— 同一轮里还有第二个写 session 的 Activity，两个写者抢同一份 JSON，看它们怎么互相覆盖。
	*/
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
