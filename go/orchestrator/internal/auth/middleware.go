package auth

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ContextKey is the key type for context values
// ContextKey 是 context 值的键类型
type ContextKey string

const (
	// UserContextKey is the context key for user information
	// UserContextKey 是用户信息的 context 键
	UserContextKey ContextKey = "user"
)

// Middleware provides authentication middleware for HTTP and gRPC
// Middleware 提供 HTTP 与 gRPC 的 authentication middleware
type Middleware struct {
	authService *Service
	jwtManager  *JWTManager
	skipAuth    bool // For development/testing 注：供开发/测试使用
}

// NewMiddleware creates a new authentication middleware
// NewMiddleware 创建新的 authentication middleware
func NewMiddleware(authService *Service, jwtManager *JWTManager, skipAuth bool) *Middleware {
	return &Middleware{
		authService: authService,
		jwtManager:  jwtManager,
		skipAuth:    skipAuth,
	}
}

// HTTPMiddleware provides HTTP authentication middleware
// HTTPMiddleware 提供 HTTP authentication middleware
func (m *Middleware) HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Skip auth if configured (for development)
		// 若配置了跳过 auth 则跳过（供开发使用）
		if m.skipAuth {
			// Use default dev user context
			// 使用默认的 dev 用户上下文
			ctx := context.WithValue(r.Context(), UserContextKey, &UserContext{
				UserID:   uuid.MustParse("00000000-0000-0000-0000-000000000002"),
				TenantID: uuid.MustParse("00000000-0000-0000-0000-000000000001"),
				Username: "dev",
				Email:    "dev@shannon.local",
				Role:     RoleOwner,
				Scopes:   []string{ScopeWorkflowsRead, ScopeWorkflowsWrite, ScopeAgentsExecute},
			})
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		// Extract token from Authorization header
		// 从 Authorization 头中提取 token
		// [SG2:go6.auth.http-auth-order] HTTP 入口先看 Authorization，为空才退到 X-API-Key，两者都没有回 401；两个头同时带时 API key 被完全忽略。
		// 顺序有意义：反过来的话一个被盗的 key 能盖掉用户的真实身份；Authorization 存在但格式不对也直接 401，不会回落到 API key。
		// skipAuth 为真时在最前面短路，塞固定 dev 身份（owner、三个 scope、租户 …0001/用户 …0002），这条路上没有任何真实校验。
		authHeader := r.Header.Get("Authorization")
		if authHeader == "" {
			// Try API key header
			// 尝试 API key 头
			apiKey := r.Header.Get("X-API-Key")
			if apiKey != "" {
				userCtx, err := m.authService.ValidateAPIKey(r.Context(), apiKey)
				if err != nil {
					http.Error(w, "Invalid API key", http.StatusUnauthorized)
					return
				}
				ctx := context.WithValue(r.Context(), UserContextKey, userCtx)
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}

			http.Error(w, "Missing authorization", http.StatusUnauthorized)
			return
		}

		// Extract bearer token
		// 提取 bearer token
		token, err := ExtractBearerToken(authHeader)
		if err != nil {
			http.Error(w, "Invalid authorization header", http.StatusUnauthorized)
			return
		}

		// Validate JWT token
		// 校验 JWT token
		userCtx, err := m.jwtManager.ValidateAccessToken(token)
		if err != nil {
			http.Error(w, "Invalid token", http.StatusUnauthorized)
			return
		}

		// Add user context to request
		// 把用户上下文写入 request
		ctx := context.WithValue(r.Context(), UserContextKey, userCtx)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// UnaryServerInterceptor provides gRPC authentication interceptor
// UnaryServerInterceptor 提供 gRPC authentication 拦截器
func (m *Middleware) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		// Skip auth for health check
		// 健康检查跳过 auth
		if strings.HasSuffix(info.FullMethod, "/Health") {
			return handler(ctx, req)
		}

		// Skip auth if configured (for development)
		if m.skipAuth {
			// In dev mode, respect x-user-id and x-tenant-id from metadata if provided
			// This allows testing ownership/tenancy isolation without real auth
			// dev 模式下，如提供了 metadata 中的 x-user-id 和 x-tenant-id 则采用
			// 便于在没有真实 authentication 时测试归属/租户隔离
			// [SG2:go6.auth.grpc-metadata-auth] gRPC 侧从 metadata 取 authorization、失败再取 x-api-key，产出同一个 UserContext；回落规则与 HTTP 并不一致。
			// authorization 存在但 ExtractBearerToken 解析失败时这里不报错，继续去试 x-api-key（HTTP 那边直接 401）；metadata 整个缺失才返回 missing metadata。
			// skipAuth 分支额外认 metadata 里的 x-user-id / x-tenant-id，解析失败就静默用默认值，所以 dev 模式下这两个头能任意改身份。
			userID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
			tenantID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

			if md, ok := metadata.FromIncomingContext(ctx); ok {
				if vals := md.Get("x-user-id"); len(vals) > 0 {
					if parsed, err := uuid.Parse(vals[0]); err == nil {
						// [SG2:go6.auth.health-exempt] 方法名以 /Health 结尾的请求在拦截器最前面直接放行，连凭据都不解析，这条路径上没有任何身份。
						// 必要性是 k8s 探针不带 token：统一鉴权一上线所有副本会被判不健康，这类故障只在滚动发布时出现，本地单机复现不了。
						// 判据是 strings.HasSuffix(info.FullMethod, "/Health")，任何新增的 .../Health 方法都会被顺带豁免；放宽成前缀或整服务豁免等于在鉴权墙上开门。
						userID = parsed
					}
				}
				if vals := md.Get("x-tenant-id"); len(vals) > 0 {
					if parsed, err := uuid.Parse(vals[0]); err == nil {
						tenantID = parsed
					}
				}
			}

			ctx = context.WithValue(ctx, UserContextKey, &UserContext{
				UserID:   userID,
				TenantID: tenantID,
				Username: "dev",
				Email:    "dev@shannon.local",
				Role:     RoleOwner,
				Scopes:   []string{ScopeWorkflowsRead, ScopeWorkflowsWrite, ScopeAgentsExecute},
			})
			return handler(ctx, req)
		}

		// Extract metadata
		// 提取 metadata
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}

		var userCtx *UserContext

		// Try to extract token from authorization header
		// 尝试从 authorization 头中提取 token
		if authHeaders := md.Get("authorization"); len(authHeaders) > 0 {
			token, err := ExtractBearerToken(authHeaders[0])
			if err == nil {
				userCtx, err = m.jwtManager.ValidateAccessToken(token)
				if err != nil {
					return nil, status.Error(codes.Unauthenticated, "invalid token")
				}
			}
		}

		// Try API key if no JWT found
		// 没有 JWT 时尝试 API key
		if userCtx == nil {
			if apiKeys := md.Get("x-api-key"); len(apiKeys) > 0 {
				var err error
				userCtx, err = m.authService.ValidateAPIKey(ctx, apiKeys[0])
				if err != nil {
					return nil, status.Error(codes.Unauthenticated, "invalid API key")
				}
			}
		}

		// No valid authentication found
		// 未找到有效的 authentication
		if userCtx == nil {
			return nil, status.Error(codes.Unauthenticated, "missing authentication")
		}

		// Add user context and proceed
		// 写入用户上下文后继续
		ctx = context.WithValue(ctx, UserContextKey, userCtx)
		return handler(ctx, req)
	}
}

// RequireScopes checks if the user has the required scopes
// RequireScopes 检查用户是否具备所需 scope
func RequireScopes(ctx context.Context, requiredScopes ...string) error {
	userCtx, ok := ctx.Value(UserContextKey).(*UserContext)
	if !ok {
		// [SG2:go6.auth.no-fallback-identity] 两条来源都试完之后只收口成一次判空，为空就回 Unauthenticated，绝不造一个默认身份。
		// 危险的是「都没解析出来就造默认身份继续」：任何忘带 token 的调用都会以那个租户跑，日志上一切正常；代价是所有调用方含定时任务与运维脚本都必须带凭据。
		// 落到这里时 userCtx 为 nil 只可能是两头都不存在，或 authorization 验签失败已在上面提前返回；这个判空不是唯一的失败出口。
		// [SG2:go6.auth.ctx-identity-handoff] 身份在这里落到请求 context，之后整条同步调用链只读这一份，不再回头看 token。
		// 键是自定义类型 UserContextKey 而不是字符串：同名键会互相覆盖，症状是「有时候租户是对的」，类型键把这种误用变成编译错误。
		// 这份身份只活在本次请求内存里，请求结束即消失；异步执行与跨进程调用不会自动带上它，得由调用方显式把 TenantID 写进参数或 Memo。
		return status.Error(codes.Unauthenticated, "missing user context")
	}

	// Check if user has all required scopes
	// 检查用户是否具备全部所需 scope
	for _, required := range requiredScopes {
		found := slices.Contains(userCtx.Scopes, required)
		if !found {
			return status.Errorf(codes.PermissionDenied, "missing required scope: %s", required)
		}
	}

	// [SG2:go6.auth.require-scopes-unused] 这个函数把 scope 校验写全了，全仓却没有任何调用点，grep 只命中定义自身。
	// 结果是 9 个 scope 常量里除 skills:dangerous 外都成了装饰：认证只回答「你是某个用户」，路由既不看 role 也不看 scope。
	// 语义是逐个校验 requiredScopes、任一缺失回 PermissionDenied，缺上下文回 Unauthenticated；两个错误码都对，只是没人调用就永远看不到。
	return nil
}

// GetUserContext extracts user context from context
// GetUserContext 从 context 中取出用户上下文
func GetUserContext(ctx context.Context) (*UserContext, error) {
	userCtx, ok := ctx.Value(UserContextKey).(*UserContext)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing user context")
	}
	return userCtx, nil
}
