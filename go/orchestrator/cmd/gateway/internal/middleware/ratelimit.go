/*
[CH24][导读] 网关的配额闸门：按身份选档位，按三个时间窗口计数，超了就返回 429。
 1. 角色：挂在认证之后、业务 handler 之前，读认证中间件放进 ctx 的用户上下文；它自己不认识 token。
 2. 必看：限流 key 怎么选（按 key 还是按人）、三个窗口如何各自计数、Redis 出错时的默认动作。
 3. 可跳过：默认档位表与配置文件加载，那些只是数值。
 4. 上下游：上游是 auth 中间件与 Redis，下游是 429 响应与配额头；它不改写请求，也不参与业务重试。
*/
/*
[CH26][导读] 这是本章唯一真正会在请求前拦人的地方，也是「配额隔离」这个问题最接近落地的实现。
 1. 角色：按三个时间窗口给每个主体计数，超限返回 429 并带重试时间；档位来自租户套餐，计数对象却是用户。
 2. 必看：桶的键是怎么拼的、档位从哪来、以及取不到租户时的处理。
 3. 可跳过：配置加载、响应头拼装与那个只返回错误的占位处理器，它们是接线细节。
 4. 上下游：上游是认证中间件写进上下文的身份与套餐，下游是 Redis 里的计数器与所有业务路由。
*/
package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/auth"
	cfgutil "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/config"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

// RateLimitConfig holds rate limit configuration loaded from rate_limits.yaml
type RateLimitConfig struct {
	Tiers map[string]TierLimits `yaml:"tiers"`
}

// TierLimits defines rate limits for a tier
type TierLimits struct {
	RequestsPerMinute int `yaml:"requests_per_minute"`
	RequestsPerHour   int `yaml:"requests_per_hour"`
	RequestsPerDay    int `yaml:"requests_per_day"`
}

// RateLimitInfo contains rate limit status for response headers
type RateLimitInfo struct {
	LimitMinute     int
	RemainingMinute int
	LimitHour       int
	RemainingHour   int
	ResetAt         time.Time
	Window          string // Which window was exceeded: "minute", "hour", "day"
}

// RateLimiter provides rate limiting middleware
type RateLimiter struct {
	redis  *redis.Client
	logger *zap.Logger
	config *RateLimitConfig
}

// DefaultRateLimitConfig returns default configuration
/*
[CH24][跳过] 此处到 `LoadRateLimitConfig` 之前是五档默认配额表，纯数值，阅读时直接跳过。
 1. 只有一处值得记：档位名与租户套餐、API key 档位共用一套字符串，改名字要三处一起改。
 2. 跳过它不影响理解限流怎么计数、怎么拒绝。
*/
func DefaultRateLimitConfig() *RateLimitConfig {
	return &RateLimitConfig{
		Tiers: map[string]TierLimits{
			"free":       {RequestsPerMinute: 60, RequestsPerHour: 1000, RequestsPerDay: 10000},
			"pro":        {RequestsPerMinute: 200, RequestsPerHour: 5000, RequestsPerDay: 50000},
			"max":        {RequestsPerMinute: 300, RequestsPerHour: 10000, RequestsPerDay: 100000},
			"enterprise": {RequestsPerMinute: 500, RequestsPerHour: 20000, RequestsPerDay: 200000},
			"admin":      {RequestsPerMinute: 1000, RequestsPerHour: 100000, RequestsPerDay: 1000000},
		},
	}
}

// LoadRateLimitConfig loads configuration from file
func LoadRateLimitConfig(path string) (*RateLimitConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read rate limit config: %w", err)
	}

	config := DefaultRateLimitConfig()
	if err := yaml.Unmarshal(data, config); err != nil {
		return nil, fmt.Errorf("failed to parse rate limit config: %w", err)
	}

	return config, nil
}

// NewRateLimiter creates a new rate limiter
func NewRateLimiter(redisClient *redis.Client, logger *zap.Logger) *RateLimiter {
	config := DefaultRateLimitConfig()

	// Try to load from config file
	configPath := cfgutil.ResolveConfigFile("RATE_LIMIT_CONFIG_PATH", cfgutil.RateLimitConfigPaths, "config/rate_limits.yaml")
	if loadedConfig, err := LoadRateLimitConfig(configPath); err == nil {
		config = loadedConfig
		logger.Info("Loaded rate limit config", zap.String("path", configPath))
	} else {
		logger.Warn("Using default rate limit config", zap.Error(err))
	}

	return &RateLimiter{
		redis:  redisClient,
		logger: logger,
		config: config,
	}
}

// NewRateLimiterWithConfig creates a rate limiter with explicit config
func NewRateLimiterWithConfig(redisClient *redis.Client, logger *zap.Logger, config *RateLimitConfig) *RateLimiter {
	if config == nil {
		config = DefaultRateLimitConfig()
	}
	return &RateLimiter{
		redis:  redisClient,
		logger: logger,
		config: config,
	}
}

// Middleware returns the HTTP middleware function
func (rl *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()

		// Get user context from auth middleware
		/*
			[CH24][→下一站] 限流能工作的前提是认证中间件已经把身份放进了 ctx，这里就是两条链的接缝。
			 1. 下一站：go/orchestrator/internal/auth/middleware.go :: HTTPMiddleware ｜ 跨边界字段变化：Authorization / X-API-Key → UserContext{UserID, TenantID, APIKeyID, APIKeyTier, TenantPlan}。
			 2. 注意这里取不到上下文时是 401 而不是跳过：路由装配顺序错了（限流挂在认证前面）会表现为全部请求 401，而不是限流失效。
		*/
		userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
		if !ok {
			rl.logger.Warn("Rate limit check: missing user context",
				zap.String("path", r.URL.Path))
			rl.sendUnauthorizedError(w, "Authentication required")
			return
		}

		// Reject if tenant_id is missing (prevents bypass)
		/*
			[CH26][!避坑] 取不到租户时最省事的写法是「当成免费档继续走」，那等于给所有身份异常的请求发一张不限次的通行证。
			 1. 这段的处理是直接拒绝：身份缺失、租户为空都返回未认证，连档位都不去猜。
			 2. 避开的是降级成提权：中间件顺序错、配置缺失、开发模式残留，任何一种都会让请求落到默认档，而默认档通常是最宽松的那个。
			 3. 代价是这类请求在监控上表现为 401 陡增，需要能区分「用户没登录」与「中间件接错了」——两者都长这样。
		*/
		if userCtx.TenantID == uuid.Nil {
			rl.logger.Warn("Rate limit check: missing tenant_id",
				zap.String("user_id", userCtx.UserID.String()),
				zap.String("path", r.URL.Path))
			rl.sendUnauthorizedError(w, "Tenant context required")
			return
		}

		// Determine rate limit key and tier
		var rateLimitKey string
		var tier string

		if userCtx.IsAPIKey && userCtx.APIKeyID != uuid.Nil {
			// Per-key rate limiting for API keys
			/*
				[CH24][★核心] 限流的第一层决策是「按谁计数」：用 API key 调的按 key 分桶，用 JWT 调的按用户分桶。
				 1. 这样分的原因：一把 key 可能被一个团队的多个成员共用，按用户分会把同一份配额算到不同人头上；而网页登录没有 key 概念，只能按人。
				 2. 档位不来自 key 本身，而是 key 上记录的档位或租户套餐，空值兜底为 free——也就是说提权发生在数据层，不在这段代码里。
				 3. 状态归属：计数落在 Redis 的固定窗口 key 里，网关副本之间共享；副本重启不影响已用量，窗口到期自动清零。
			*/
			rateLimitKey = fmt.Sprintf("ratelimit:key:%s", userCtx.APIKeyID.String())
			tier = userCtx.APIKeyTier
		} else {
			// Per-user rate limiting for JWT auth
			/*
				[CH26][★核心] 计数桶按用户切，档位按租户给：这是一个刻意的不对称，也是本章最容易被误读的一段。
				 1. 效果是「租户套餐决定每人多少」，而不是「整个租户一共多少」：同一个租户下十个用户，实际可用额度是套餐的十倍；API key 那条路更细，按每个 key 单独计。
				 2. 这么设计的收益是公平性与实现简单：不需要为租户维护共享计数器，单用户的突发不会影响同事；限流键也天然分散，Redis 上没有热点。
				 3. 代价是租户级的总量控制完全缺失：想做「这个客户每月最多这么多」必须另建一层按租户的聚合计数，而这一层在本仓不存在。
			*/
			rateLimitKey = fmt.Sprintf("ratelimit:user:%s", userCtx.UserID.String())
			tier = userCtx.TenantPlan
		}

		// Default to "free" tier if not set
		if tier == "" {
			tier = "free"
		}

		// Get tier limits
		limits := rl.getLimitsForTier(tier)

		// Check all rate limit windows
		allowed, info := rl.checkAllWindows(ctx, rateLimitKey, limits)

		// Set rate limit headers
		rl.setRateLimitHeaders(w, info, limits)

		if !allowed {
			// Rate limit exceeded
			rl.logger.Warn("Rate limit exceeded",
				zap.String("user_id", userCtx.UserID.String()),
				zap.String("tenant_id", userCtx.TenantID.String()),
				zap.String("tier", tier),
				zap.String("window", info.Window),
				zap.String("path", r.URL.Path),
			)

			retryAfter := max(int64(time.Until(info.ResetAt).Seconds()), int64(1))
			w.Header().Set("Retry-After", fmt.Sprintf("%d", retryAfter))
			rl.sendRateLimitError(w, info.Window)
			return
		}

		// Continue with request
		next.ServeHTTP(w, r)
	})
}

// getLimitsForTier returns rate limits for the given tier
/*
[CH26][→下一站] 档位到限额的映射在这里收口，默认值写死在代码里，配置文件可以覆盖；这是「按套餐分层」的最后一步。
 1. 下一站：go/orchestrator/internal/budget/manager.go :: CheckBudget ｜ 跨边界字段变化：租户套餐 → 用户/会话预算——注意这一跳里没有任何租户字段，预算管理器全文件不认识租户。
 2. 由此可以回答本章的配额问题：请求次数按用户限、token 预算按会话限、月度 token 额度只写在表里没人执行；三段各管各的，没有一层在做「整个租户还剩多少」。
*/
func (rl *RateLimiter) getLimitsForTier(tier string) TierLimits {
	if limits, ok := rl.config.Tiers[tier]; ok {
		return limits
	}
	// Fall back to free tier
	if limits, ok := rl.config.Tiers["free"]; ok {
		return limits
	}
	// Ultimate fallback
	return TierLimits{
		RequestsPerMinute: 10,
		RequestsPerHour:   100,
		RequestsPerDay:    1000,
	}
}

// checkAllWindows checks rate limits across all time windows
/*
[CH24][★核心] 三个窗口是并列的硬约束，不是「分钟超了才看小时」的短路判断。
 1. 实现：每个窗口用自己的起点做 key，先自增再设过期，然后拿返回值与该窗口上限比较；任一窗口越界就返回 429，并带上那个窗口的名字。
 2. 顺序的副作用：计数发生在判断之前，但任一处越界就立即返回，排在后面的窗口不再计数。所以分钟超限的请求不会消耗小时/天配额，只有小时超限时分钟计数已经被加上——不存在「打爆分钟就烧掉日配额」。
 3. 收益：固定窗口实现便宜、可预测，跨副本一致；代价是窗口边界处的突刺，以及没有平滑速率。
*/
func (rl *RateLimiter) checkAllWindows(ctx context.Context, baseKey string, limits TierLimits) (allowed bool, info RateLimitInfo) {
	now := time.Now()

	// Define windows to check
	windows := []struct {
		name     string
		duration time.Duration
		limit    int
	}{
		{"minute", time.Minute, limits.RequestsPerMinute},
		{"hour", time.Hour, limits.RequestsPerHour},
		{"day", 24 * time.Hour, limits.RequestsPerDay},
	}

	info.LimitMinute = limits.RequestsPerMinute
	info.LimitHour = limits.RequestsPerHour
	info.ResetAt = now.Truncate(time.Minute).Add(time.Minute)

	// Check each window
	for _, window := range windows {
		windowStart := now.Truncate(window.duration)
		windowKey := fmt.Sprintf("%s:%s:%d", baseKey, window.name, windowStart.Unix())

		count, err := rl.incrementAndGet(ctx, windowKey, window.duration)
		if err != nil {
			rl.logger.Error("Rate limit check failed",
				zap.String("window", window.name),
				zap.Error(err))

			/*
				[CH24][!避坑] Redis 报错时限流选择放行，只留一条 Error 日志。
				 1. 平时容易写成「检查失败就拒绝」，看似安全，实际是把缓存故障放大成全站不可用——限流器成了单点。
				 2. 这里的取舍很明确：限流是保护后端的手段，不是身份判断；基础设施坏了的时候，宁可让请求过去，也不能让所有用户一起 429。
				 3. 配套的是另一边更严：拿不到用户或租户直接 401。两处默认值相反，判据是「这次失败是否说明调用方不可信」。
			*/
			/*
				[CH26][!避坑] 限流器跑在所有业务请求的前面，它自己一旦变成强依赖，Redis 抖一下就会把整个网关拖垮。
				 1. 这段在计数失败时选择跳过这个窗口、继续往下走，只留一条错误日志——也就是故障期限流失效，而不是拒绝服务。
				 2. 收益是把「保护组件」从单点变成旁路：它坏了最坏结果是限流失效，不是全站 429。
				 3. 代价要显式认下来：这段时间里没有超额保护，事后也补不回来；所以这条路径的日志必须能被单独告警，否则等于悄悄关掉了限流。
			*/
			continue // Fail open on Redis errors
		}

		remaining := max(window.limit-int(count), 0)

		// Update info based on window
		switch window.name {
		case "minute":
			info.RemainingMinute = remaining
			info.ResetAt = windowStart.Add(time.Minute)
		case "hour":
			info.RemainingHour = remaining
		}

		// Check if limit exceeded
		if count > int64(window.limit) {
			info.Window = window.name
			info.ResetAt = windowStart.Add(window.duration)
			return false, info
		}
	}

	return true, info
}

// incrementAndGet atomically increments a counter and returns the new value
func (rl *RateLimiter) incrementAndGet(ctx context.Context, key string, expiry time.Duration) (int64, error) {
	pipe := rl.redis.Pipeline()
	incr := pipe.Incr(ctx, key)
	pipe.Expire(ctx, key, expiry+time.Second) // Add buffer to prevent race conditions
	_, err := pipe.Exec(ctx)
	if err != nil {
		return 0, err
	}
	return incr.Val(), nil
}

// setRateLimitHeaders sets standard rate limit response headers
func (rl *RateLimiter) setRateLimitHeaders(w http.ResponseWriter, info RateLimitInfo, limits TierLimits) {
	w.Header().Set("X-RateLimit-Limit-Minute", fmt.Sprintf("%d", limits.RequestsPerMinute))
	w.Header().Set("X-RateLimit-Remaining-Minute", fmt.Sprintf("%d", info.RemainingMinute))
	w.Header().Set("X-RateLimit-Limit-Hour", fmt.Sprintf("%d", limits.RequestsPerHour))
	w.Header().Set("X-RateLimit-Remaining-Hour", fmt.Sprintf("%d", info.RemainingHour))
	w.Header().Set("X-RateLimit-Reset", fmt.Sprintf("%d", info.ResetAt.Unix()))
}

// sendRateLimitError sends a rate limit exceeded error response
func (rl *RateLimiter) sendRateLimitError(w http.ResponseWriter, window string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusTooManyRequests)

	response := map[string]any{
		"error":   "Rate limit exceeded",
		"message": fmt.Sprintf("Too many requests. %s limit exceeded. Please retry after the rate limit window resets.", window),
		"window":  window,
	}

	json.NewEncoder(w).Encode(response)
}

// sendUnauthorizedError sends an unauthorized error response
func (rl *RateLimiter) sendUnauthorizedError(w http.ResponseWriter, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)

	response := map[string]any{
		"error":   "Unauthorized",
		"message": message,
	}

	json.NewEncoder(w).Encode(response)
}

// ServeHTTP implements http.Handler interface
/*
[CH26][跳过] 此处到文件末尾是占位处理器与配置读取函数，阅读时直接跳过。
 1. 占位实现无条件返回限流错误，是为了让这个类型满足处理器接口却不会被误挂到路由上；配置读取只在构造时用一次。
*/
func (rl *RateLimiter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rl.sendRateLimitError(w, "minute")
}

// GetConfig returns the rate limit configuration (for testing/debugging)
func (rl *RateLimiter) GetConfig() *RateLimitConfig {
	return rl.config
}
