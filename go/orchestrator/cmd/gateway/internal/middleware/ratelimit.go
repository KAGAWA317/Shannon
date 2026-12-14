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
		userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
		if !ok {
			rl.logger.Warn("Rate limit check: missing user context",
				zap.String("path", r.URL.Path))
			rl.sendUnauthorizedError(w, "Authentication required")
			return
		}

		// Reject if tenant_id is missing (prevents bypass)
		// [SG2:ch.ratelimit.005] 取不到租户时最省事的写法是「当成免费档继续走」，那等于给所有身份异常的请求发一张不限次的通行证。
		// 这段的处理是直接拒绝：身份缺失、租户为空都返回未认证，连档位都不去猜。
		// 避开的是降级成提权：中间件顺序错、配置缺失、开发模式残留，任何一种都会让请求落到默认档，而默认档通常是最宽松的那个。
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
			// [SG2:ch.ratelimit.001] 限流的第一层决策是「按谁计数」：用 API key 调的按 key 分桶，用 JWT 调的按用户分桶。
			// 这样分的原因：一把 key 可能被一个团队的多个成员共用，按用户分会把同一份配额算到不同人头上；而网页登录没有 key 概念，只能按人。
			// 档位取的是 userCtx.APIKeyTier，而 API key 校验那条路把它写死成 "free"（auth/service.go 的 ValidateAPIKey），数据库里的 rate_limit_per_hour 被查出来却不参与判定——所以任何 API key 实际都停在免费档，这里看不到提权路径。
			rateLimitKey = fmt.Sprintf("ratelimit:key:%s", userCtx.APIKeyID.String())
			tier = userCtx.APIKeyTier
		} else {
			// Per-user rate limiting for JWT auth
			// [SG2:ch.ratelimit.002] 计数桶按用户切，档位按租户给：这是一个刻意的不对称，也是本章最容易被误读的一段。
			// 效果是「租户套餐决定每人多少」，而不是「整个租户一共多少」：同一个租户下十个用户，实际可用额度是套餐的十倍；API key 那条路更细，按每个 key 单独计。
			// 这么设计的收益是公平性与实现简单：不需要为租户维护共享计数器，单用户的突发不会影响同事；限流键也天然分散，Redis 上没有热点。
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
func (rl *RateLimiter) checkAllWindows(ctx context.Context, baseKey string, limits TierLimits) (allowed bool, info RateLimitInfo) {
	// [SG2:ch.ratelimit.003] 三个窗口是并列的硬约束，不是「分钟超了才看小时」的短路判断。
	// 实现：每个窗口用自己的起点做 key，先自增再设过期，然后拿返回值与该窗口上限比较；任一窗口越界就返回 429，并带上那个窗口的名字。
	// 顺序的副作用：计数发生在判断之前，但任一处越界就立即返回，排在后面的窗口不再计数。所以分钟超限的请求不会消耗小时/天配额，只有小时超限时分钟计数已经被加上——不存在「打爆分钟就烧掉日配额」。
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
		// [SG2:gw2.ratelimit-utc-day] 窗口起点是 now.Truncate(duration)，对 24h 窗口就是按 UTC 零点切：部署在 UTC+8 时日额度在当地早上 8 点重置，不是午夜。
		// 分钟和小时窗口看不出这个差别，只有日窗口会错位；按「今天还剩多少」做的提示、按本地日核对的账单，都会和这里的计数差一个时区。
		// 切分点直接进了 key（windowStart.Unix()），所以改窗口语义不是改一行判断，历史计数会整体换桶。
		windowStart := now.Truncate(window.duration)
		windowKey := fmt.Sprintf("%s:%s:%d", baseKey, window.name, windowStart.Unix())

		count, err := rl.incrementAndGet(ctx, windowKey, window.duration)
		if err != nil {
			rl.logger.Error("Rate limit check failed",
				zap.String("window", window.name),
				zap.Error(err))

			// [SG2:ch.ratelimit.006] Redis 报错时限流选择放行，只留一条 Error 日志。
			// 平时容易写成「检查失败就拒绝」，看似安全，实际是把缓存故障放大成全站不可用——限流器成了单点。
			// 这里的取舍很明确：限流是保护后端的手段，不是身份判断；基础设施坏了的时候，宁可让请求过去，也不能让所有用户一起 429。
			continue // Fail open on Redis errors
		}

		// [SG2:ch.ratelimit.004] 限流器跑在所有业务请求的前面，它自己一旦变成强依赖，Redis 抖一下就会把整个网关拖垮。
		// 这段在计数失败时选择跳过这个窗口、继续往下走，只留一条错误日志——也就是故障期限流失效，而不是拒绝服务。
		// 收益是把「保护组件」从单点变成旁路：它坏了最坏结果是限流失效，不是全站 429。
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
func (rl *RateLimiter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rl.sendRateLimitError(w, "minute")
}

// GetConfig returns the rate limit configuration (for testing/debugging)
func (rl *RateLimiter) GetConfig() *RateLimitConfig {
	return rl.config
}
