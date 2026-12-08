/*
[CH13][导读] 预检层：在把任务交给子 workflow 之前问一次「这个用户还有没有额度」，顺手施加两种延迟——预算压力带来的背压和 provider 限流。
 1. 角色：一个预算检查函数加一个估算函数；它不做分配，分配在路由层按子任务数除。
 2. 必看：预检调用的那个活动、两处睡眠为什么必须走 workflow 的睡眠、估算公式的三个系数。
 3. 可跳过：provider 推断与限流开关解析（从进程配置里读），它们只决定要不要睡。
 4. 上下游：上游是路由层的预检块；下游是 budget 包的账本与 HTTP 限流器。
*/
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
/*
[CH13][★核心] 预检只做两件事：问账本还能不能继续，然后按压力大小睡一会儿；它不扣额度，扣额度发生在真正执行 agent 的那次活动里。
 1. 数据怎么流：估算值进活动，回来的结果带剩余额度与是否可继续，路由层拿剩余额度去除以子任务数——预检本身不改账本，只读。
 2. 为什么延迟要在 workflow 里睡：活动里睡会占住一个活动槽位，并发一高就把槽位占满；workflow 里睡只是一个定时器，worker 可以去跑别的任务。
 3. 状态归属：账本在 orchestrator 进程的内存里，预检与扣账必须落在同一个进程才看得见彼此；换进程或重启之后计数从零开始。
 4. 边界：预检的「不可继续」只在硬上限打开时才成立，默认配置下它只会让任务慢一点，不会让任务停下。
*/
func BudgetPreflight(ctx workflow.Context, input TaskInput, estimatedTokens int) (*budget.BackpressureResult, error) {
	logger := workflow.GetLogger(ctx)

	// Use short activity timeout; this should be fast
	// 使用较短的 activity 超时；该调用应当很快
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
	})

	var res budget.BackpressureResult
	/*
		[CH13][→下一站] 预检只发一个活动，用常量名而不是函数值；账本、硬上限、背压阈值全在对端那一侧。
		 1. 带过去的只有用户、会话、任务与估算值；回来的结果带剩余额度、压力等级与建议延迟，路由层只消费后两个。
		 2. 下一站：go/orchestrator/internal/budget/manager.go :: BudgetManager.CheckBudget | 跨边界字段变化：activities.BudgetCheckInput → budget.BudgetCheckResult{CanProceed, RemainingTaskBudget, BudgetPressure, BackpressureDelay}；账本是进程内 map，不是数据库。
	*/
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
		/*
			[CH13][!避坑] 背压用 workflow 的睡眠实现，而不是在活动里睡：等待期间 worker 线程被释放，任务照常可以被调度。
			 1. 平时容易踩的雷：在活动里 sleep 做限流，并发一高就把活动槽位占满，整个队列的吞吐掉到零，监控上看起来像服务挂了。
			 2. 这段的写法是：活动只负责算延迟，睡眠交给 workflow；睡多久进事件历史，重放时按记录走，不会重新算一遍。
			 3. 取消也处理了：睡眠被取消时立刻返回错误，任务马上结束，而不是继续等满再发现没人要这个结果。
			 4. 避开的是「限流把自己限死」这一类线上事故，代价只是一次额外的事件。
		*/
		if err := workflow.Sleep(ctx, time.Duration(res.BackpressureDelay)*time.Millisecond); err != nil {
			return nil, err // Return error on cancellation 注：取消时返回错误
		}
	}

	/*
		[CH13][跳过] 此处到函数返回为 provider 限流段，阅读时直接跳过——按档位与供应商查一次建议延迟，需要就再睡一次。
		 1. 它只在配置开关打开时生效，开关来自进程内的 features 配置与环境变量覆盖，与预算账本无关。
		 2. 结论：改它只影响出队节奏，不影响谁能跑、谁被拦。
	*/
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
/*
[CH23][导读] 这个文件是预检层，真正剩下的只有三块：一个把额度写进上下文的辅助函数、一个估算函数、一个空操作的配额夹紧钩子。
 1. 角色：把「这次任务大概要花多少」折成一个整数，交给预检活动去问账本；它自己不做任何判断。
 2. 必看：估算的口径（为什么用子任务数而不是模型自评）、以及那个在开源版里原样返回的配额钩子。
 3. 可跳过：预检函数本体与限流段上一章已标注过，读这一章只需知道它把结果原样带回路由层。
 4. 上下游：上游是路由层的预算块，下游是 budget 包与限流器；这里产出的估算值只作为一次活动入参，不落任何存储。
*/
func WithAgentBudget(ctx workflow.Context, maxTokens int) workflow.Context {
	return workflow.WithValue(ctx, "agent_budget", maxTokens)
}

// EstimateTokens provides a coarse estimate of tokens needed for executing the plan.
// It mirrors the logic used by the previous budgeted workflow and keeps it central.
// EstimateTokens 粗略估算执行该计划所需的 token 数。
// 它与此前带预算的 workflow 逻辑一致，并集中到此处。
/*
[CH23][→下一站] 估算只服务预检：它把计划折成一个数，好让预检去问账本「按这个量还够不够」。
 1. 下一站：go/orchestrator/internal/workflows/middleware_budget.go :: EstimateTokensWithConfig ｜ 跨边界字段变化：计划里的子任务数与复杂度分数变成单个整数，再作为估算值进预检活动。
 2. 口径值得记：底数乘子任务数，复杂度每上一档再乘一个系数；用子任务数是因为它是编排层自己算出的事实，模型自评再离谱也带不偏它。
*/
func EstimateTokens(decomp activities.DecompositionResult) int {
	return EstimateTokensWithConfig(decomp, nil)
}

// EstimateTokensWithConfig provides a coarse estimate with configurable thresholds
// EstimateTokensWithConfig 提供可配置阈值的粗略估算
/*
[CH13][★核心] 估算只服务预检：它把计划折成一个数，好让预检去问账本「按这个量还够不够」。
 1. 口径：底数两千乘子任务数，复杂度每上一档再乘一个系数（1.5 / 2.5）；三个系数都能从配置覆盖。
 2. 为什么用子任务数而不是模型给的估算：子任务数是编排层自己算出来的事实，模型的自评只是一个建议；拿事实做预算，模型估得再离谱也带不偏预检。
 3. 单调性够用：任务越多估得越高，这条保证分到每个 agent 的钱随规模变薄，背压的方向不会反。
 4. 状态：估算值只作为一次入参进活动，不落存储。
*/
func EstimateTokensWithConfig(decomp activities.DecompositionResult, cfg *activities.WorkflowConfig) int {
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
/*
[CH23][★核心] 这个函数是留给多租户配额的钩子，开源版直接原样返回——它恰好指出了这套账本缺的那一维在哪。
 1. 设计意图：企业版会按租户剩余配额把单 agent 的上限再压一次，也就是在「剩余额度除以子任务数」之后再夹一道租户级闸门。
 2. 现状：账本的键只有用户与会话，租户标识不进预算入参，所以租户之间天然不隔离；同一租户下不同用户的会话各记各的，谁也看不到谁。
 3. 照抄的后果：多租户部署时无法回答「这个租户这个月还能花多少」，只能事后按用户汇总流水倒推，而流水和实时账本本来就不是一套数。
*/
func CapBudgetAtQuotaRemaining(ctx workflow.Context, tenantID string, agentMax int) int {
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
