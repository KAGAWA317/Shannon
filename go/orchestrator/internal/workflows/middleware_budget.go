package workflows

import (
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/budget"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/config"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	ometrics "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/ratecontrol"
)

// BudgetPreflight performs a token budget check with optional backpressure delay.
// It returns the full BackpressureResult so callers can decide how to proceed.
// BudgetPreflight 执行 token 预算检查，可选地带上 backpressure 延迟。
// 它返回完整的 BackpressureResult，以便调用方决定后续处理。
func BudgetPreflight(ctx workflow.Context, input TaskInput, estimatedTokens int) (*budget.BackpressureResult, error) {
	// [SG2:go6.budget.preflight-scope] BudgetPreflight 只读账本、不扣额度：一次 ExecuteActivity(CheckTokenBudgetWithBackpressureActivity) 带 UserID/SessionID/WorkflowExecution.ID/EstimatedTokens，拿回 BackpressureResult 后只决定睡多久。
	// 两处睡眠都在 workflow 里：背压用 res.BackpressureDelay 毫秒，provider 限流用 ratecontrol.DelayForRequest；两处被取消都直接 return nil, err，任务立刻结束，不会睡满再发现没人要结果。
	// 活动报错就原样返回 budget check failed，调用方拿不到剩余额度；扣账走 RecordUsage，这里读到的只是此刻的快照，别当成预留。
	// [SG2:go6.budget.preflight-result] 这个函数自己从不拦任务：CanProceed=false 也照样 return &res, nil，真正停下的是调用方——路由层两处都在 !CanProceed 时 return Success:false 并写 budget_blocked 标记。
	// 更隐蔽的是另一半：调用方写 err == nil && res != nil，预检报错（活动超时、账本不可达）就当没预检过，context 里不会有 budget_remaining，任务按无上限继续跑。
	// 默认配置下它只让任务变慢：新会话的 sessionBudget 是 HardLimit=false、RequireApproval=false，超了任务级上限只加一条 warning，CanProceed 仍是 true。
	logger := workflow.GetLogger(ctx)

	// Use short activity timeout; this should be fast
	// 使用较短的 activity 超时；该调用应当很快
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
	})

	var res budget.BackpressureResult
	err := workflow.ExecuteActivity(actx, constants.CheckTokenBudgetWithBackpressureActivity, activities.BudgetCheckInput{
		UserID:          input.UserID,
		SessionID:       input.SessionID,
		TaskID:          workflow.GetInfo(ctx).WorkflowExecution.ID,
		EstimatedTokens: estimatedTokens,
	}).Get(ctx, &res)
	if err != nil {
		return nil, err
	}

	if res.BackpressureActive && res.BackpressureDelay > 0 {
		logger.Info("Applying budget backpressure delay",
			"delay_ms", res.BackpressureDelay,
			"pressure_level", res.BudgetPressure,
		)
		if err := workflow.Sleep(ctx, time.Duration(res.BackpressureDelay)*time.Millisecond); err != nil {
			return nil, err // Return error on cancellation 注：取消时返回错误
		}
	}

	rateControlVersion := workflow.GetVersion(ctx, "provider_rate_control_v1", workflow.DefaultVersion, 1)
	if rateControlVersion >= 1 {
		// Resolve runtime setting from features.yaml + env override
		// 从 features.yaml + 环境变量覆盖中解析运行时设置
		var f *config.Features
		if feats, err := config.Load(); err == nil {
			f = feats
		}
		er := config.ResolveEnforcementRuntime(f)
		if !er.ProviderRateControlEnabled {
			logger.Info("Provider rate control disabled by config/env")
		} else {
			tier := deriveModelTier(input.Context)
			provider := resolveProviderFromContext(input.Context)

			// If provider is unknown, infer from tier's primary provider (models.yaml priority 1)
			// 若 provider 未知，则从该档位的首选 provider 推断（models.yaml priority 1）
			if provider == "unknown" {
				provider = inferProviderFromTier(tier)
			}

			delay := ratecontrol.DelayForRequest(provider, tier, estimatedTokens)
			if delay > 0 {
				logger.Info("Applying provider rate control delay",
					"provider", provider,
					"tier", tier,
					"delay_ms", delay.Milliseconds(),
				)
				// Record metric for rate limit delay
				// 记录限流延迟的 metric
				ometrics.RateLimitDelay.WithLabelValues(provider, tier).Observe(delay.Seconds())
				if err := workflow.Sleep(ctx, delay); err != nil {
					return nil, err // Return error on cancellation 注：取消时返回错误
				}
			}
		}
	}
	return &res, nil
}

// WithAgentBudget returns a child context annotated with a per-agent budget.
// Strategies can pass this context to budgeted activities.
// WithAgentBudget 返回带每 agent 预算注解的子 context。
// 各 strategy 可将该 context 传给带预算的 activity。
func WithAgentBudget(ctx workflow.Context, maxTokens int) workflow.Context {
	// [SG2:go6.budget.activity-boundary] 这里只发一个活动，按常量串 CheckTokenBudgetWithBackpressure 派发，worker 侧用同名方法注册，跨边界类型是 activities.BudgetCheckInput 与 budget.BackpressureResult。
	// 入参只有 user/session/task 与估算值；结果内嵌 *BudgetCheckResult 再补 BackpressureActive、BackpressureDelay、BudgetPressure 三项，路由层真正用的是 CanProceed 与 RemainingTaskBudget。
	// 常量串与注册名对不上不会编译报错，只在运行时报活动未注册：预检这一跳失败，调用方按没预检过继续跑，额度约束静默失效。
	// [SG2:go6.budget.backpressure-sleep] 背压的等待落在 workflow 里而不是活动里：活动只算出一个毫秒数，这里 sleep 期间 worker 线程被释放，并发再高也不会把 activity 槽位占满。
	// 门是 BackpressureActive && BackpressureDelay > 0，两样都真才睡；缺一个就整段跳过，所以零延迟不会去建 workflow.Sleep。
	// 这个等待会进事件历史，重放时按历史里的定时器事件走、不会重新等一遍；睡眠被取消时 Sleep 返回错误，这里立刻 return nil, err，任务当场结束。
	// [SG2:go6.budget.rate-control-gate] 限流段先过 GetVersion("provider_rate_control_v1")：重放旧历史时版本落到 DefaultVersion，这段整块跳过，所以老 workflow 不会突然多出一次睡眠。
	// 开关默认是开的，只有 features 配置显式写 false 或环境变量 PROVIDER_RATE_CONTROL_ENABLED 覆盖成假才关；关掉只打一行日志，不影响谁被拦。
	// config.Load 失败不算错：f 留空、走缺省值继续解析，配置读不到时仍然是「开着」。
	return workflow.WithValue(ctx, "agent_budget", maxTokens)
}

// EstimateTokens provides a coarse estimate of tokens needed for executing the plan.
// It mirrors the logic used by the previous budgeted workflow and keeps it central.
// EstimateTokens 粗略估算执行该计划所需的 token 数。
// 它与此前带预算的 workflow 逻辑一致，并集中到此处。
func EstimateTokens(decomp activities.DecompositionResult) int {
	return EstimateTokensWithConfig(decomp, nil)
}

// EstimateTokensWithConfig provides a coarse estimate with configurable thresholds
// EstimateTokensWithConfig 提供可配置阈值的粗略估算
func EstimateTokensWithConfig(decomp activities.DecompositionResult, cfg *activities.WorkflowConfig) int {
	// [SG2:go6.budget.estimate-formula] 估算只有一条式子：2000 × 子任务数 × 复杂度乘数；乘数三档——高于 mediumThreshold 取 2.5，高于 0.4 取 1.5，其余 1.0。
	// 只有 mediumThreshold 可配（缺省 0.5，且配置值 ≤0 视为未设），2000 底数与 2.5/1.5 两个乘数都写死在函数里，改不了配置。
	// 两个静默归一：Subtasks 为空时 n 取 1（估 2000 而不是 0），结果一律 int 截断；复杂度正好等于 0.5 走 1.5 档，因为比较是严格大于。
	base := 2000
	mul := 1.0

	// Use configurable thresholds with defaults
	// 使用可配置阈值，未配置时取默认值
	mediumThreshold := 0.5
	if cfg != nil && cfg.ComplexityMediumThreshold > 0 {
		mediumThreshold = cfg.ComplexityMediumThreshold
	}

	if decomp.ComplexityScore > mediumThreshold {
		mul = 2.5
	} else if decomp.ComplexityScore > 0.4 {
		mul = 1.5
	}
	n := len(decomp.Subtasks)
	if n == 0 {
		n = 1
	}
	return int(float64(base*n) * mul)
}

func resolveProviderFromContext(ctx map[string]any) string {
	if ctx == nil {
		return "unknown"
	}
	if v, ok := ctx["provider"].(string); ok {
		if provider := strings.ToLower(strings.TrimSpace(v)); provider != "" {
			return provider
		}
	}
	if v, ok := ctx["llm_provider"].(string); ok {
		if provider := strings.ToLower(strings.TrimSpace(v)); provider != "" {
			return provider
		}
	}
	if v, ok := ctx["model"].(string); ok {
		if model := strings.TrimSpace(v); model != "" {
			return strings.ToLower(strings.TrimSpace(detectProviderFromModel(model)))
		}
	}
	return "unknown"
}

// CapBudgetAtQuotaRemaining is a no-op in the open source version.
// Enterprise version caps agentMax for free-tier users based on remaining quota.
// Returns agentMax unchanged.
// CapBudgetAtQuotaRemaining 在开源版中为空操作。
// 企业版会按免费用户剩余配额限制 agentMax。
// 原样返回 agentMax。
// 开源版为空操作：企业版会按免费用户剩余配额限制 agentMax，此处原样返回。
func CapBudgetAtQuotaRemaining(ctx workflow.Context, tenantID string, agentMax int) int {
	// [SG2:go6.budget.quota-noop] 这是个空钩子：tenantID 进来一次都没被读，函数原样 return agentMax，所以开源版的单 agent 上限只由「剩余额度除子任务数」决定。
	// 缺的那一维是租户：预算入参只有 UserID/SessionID/TaskID/EstimatedTokens，账本按用户与会话记账，租户之间不隔离，同一租户下谁也看不到谁的用量。
	// 别照着它推「这里夹过租户配额」：多租户部署下「这个租户还能花多少」要事后按用户汇总流水倒推，流水与实时账本不是一套数。
	return agentMax
}

// inferProviderFromTier returns the most likely provider for a given tier.
// Reads priority-1 provider from config/models.yaml to avoid config drift.
// Falls back to hardcoded defaults if config unavailable.
// inferProviderFromTier 返回给定档位最可能的 provider。
// 从 config/models.yaml 读取 priority-1 的 provider，避免配置漂移。
// 配置不可用时退回硬编码默认值。
// 从 config/models.yaml 读取该档位 priority-1 的 provider，避免配置漂移；配置不可用时退回硬编码默认值。
func inferProviderFromTier(tier string) string {
	// Try to get from config first (data-driven)
	// 优先从配置获取（数据驱动）
	if provider := pricing.GetPriorityOneProvider(tier); provider != "" {
		return provider
	}

	// Fallback to hardcoded defaults if config not available
	// 配置不可用时退回硬编码默认值
	switch tier {
	case "small":
		return "openai" // Default: gpt-5-nano-2025-08-07 is priority 1 注：默认 gpt-5-nano-2025-08-07 为 priority 1
	case "medium":
		return "openai" // Default: gpt-5-2025-08-07 is priority 1 注：默认 gpt-5-2025-08-07 为 priority 1
	case "large":
		return "openai" // Default: gpt-4.1-2025-04-14 is priority 1 注：默认 gpt-4.1-2025-04-14 为 priority 1
	default:
		return "unknown"
	}
}
