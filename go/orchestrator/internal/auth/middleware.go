/*
[CH24][导读] 身份层的全部实现：把三种凭证换成同一个 UserContext，HTTP 与 gRPC 各一条入口。
 1. 角色：只做认证（你是谁），不做授权（你能干什么）；放行之后由 handler 自己决定。
 2. 必看：两条路径的凭证优先级（Bearer 先于 API key）、开发态绕过分支、以及 RequireScopes 这个「定义了但没人用」的函数。
 3. 可跳过：开发态的固定 UUID 与 scope 列表，只影响本地调试。
 4. 上下游：上游是 JWT 管理器与 API key 校验，下游是 ctx 里的 UserContext，被限流、handler、审计共同读取。
*/
/*
[CH26][导读] 这是租户身份从「凭据」变成「上下文」的那一步，本章只需要看清一件事：它在什么条件下放行、什么条件下拒绝。
 1. 角色：HTTP 与 gRPC 两套中间件共用同一份身份结构，一边写请求上下文，一边写 gRPC 服务端上下文。
 2. 必看：gRPC 拦截器的凭据尝试顺序、健康检查豁免、以及最后那道「两条来源都没有就拒绝」的收口。
 3. 可跳过：HTTP 版本里 API key 与 Bearer 的分支，逻辑与 gRPC 版重复，且网关实际用的是自己那份中间件。
 4. 上下游：上游是 jwt.go 的验签结果，下游是所有从上下文取身份的 handler 与 activity 装配代码。
*/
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
/*
[CH24][★核心] HTTP 入口的认证顺序是固定的：先看 Authorization，再退回 X-API-Key，两样都没有就 401。
 1. 顺序有意义：同一个请求两个头都带时以 Bearer 为准，API key 被忽略；反过来的话，一个被盗的 key 可以覆盖用户的真实身份。
 2. 成功后只做一件事——把 UserContext 塞进 ctx，键是自定义类型而不是字符串，避免与其他包的同名键碰撞。
 3. 状态归属：身份不落任何存储，生命周期就是这一次请求；JWT 里的 role/scopes 在签发时就固定，改权限要等 token 过期或刷新。
*/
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
/*
[CH24][★核心] gRPC 侧是同一套逻辑的另一份实现：从 metadata 取 authorization，失败再取 x-api-key，健康检查直接放行。
 1. 两条路径分开写而不是共用，是因为凭证携带方式不同（header 与 metadata），但产出的 UserContext 结构完全一致，下游无需区分。
 2. 健康检查按方法后缀放行，这是唯一一个不认证的 gRPC 方法；新增内部方法时若名字以 /Health 结尾会被顺带放行，这是这段代码的隐含前提。
 3. 状态归属与 HTTP 相同：ctx 级，请求结束即消失。
*/
func (m *Middleware) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		// Skip auth for health check
		// 健康检查跳过 auth
		/*
			[CH26][!避坑] 平时给服务加统一鉴权，最容易忘掉的是探针：k8s 的健康检查不会带 token，于是统一鉴权一上线，所有副本都被判成不健康。
			 1. 这段在拦截器最前面就把健康检查放出去，连凭据解析都不做，代价是这条路径没有任何身份。
			 2. 收益是发布过程不会自己把自己摘下线；这类故障只在滚动发布时出现，本地单机跑永远复现不了。
			 3. 取舍要认：豁免面必须窄到只有一个方法名后缀，放宽成前缀匹配或整个服务豁免，就等于在鉴权墙上开了一扇没人看的门。
		*/
		if strings.HasSuffix(info.FullMethod, "/Health") {
			return handler(ctx, req)
		}

		// Skip auth if configured (for development)
		if m.skipAuth {
			// In dev mode, respect x-user-id and x-tenant-id from metadata if provided
			// This allows testing ownership/tenancy isolation without real auth
			// dev 模式下，如提供了 metadata 中的 x-user-id 和 x-tenant-id 则采用
			// 便于在没有真实 authentication 时测试归属/租户隔离
			userID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
			tenantID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

			if md, ok := metadata.FromIncomingContext(ctx); ok {
				if vals := md.Get("x-user-id"); len(vals) > 0 {
					if parsed, err := uuid.Parse(vals[0]); err == nil {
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
		/*
			[CH26][!避坑] 身份解析有两条来源，两条都可能失败；最危险的写法是「都没解析出来就造一个默认身份继续」，那等于给匿名请求发一张内部通行证。
			 1. 这段把两条来源都试完之后收口成一次判空，为空就返回未认证，绝不构造兜底身份。
			 2. 避开的是默认身份泄漏：一旦有兜底租户，任何忘记带 token 的调用都会以那个租户的身份跑，日志上看还一切正常。
			 3. 代价是所有调用方都必须带凭据，包括内部的定时任务与运维脚本——这个摩擦力是有意保留的。
		*/
		if userCtx == nil {
			return nil, status.Error(codes.Unauthenticated, "missing authentication")
		}

		// Add user context and proceed
		// 写入用户上下文后继续
		/*
			[CH26][★核心] 租户在这一行正式落到请求上下文，之后整条同步调用链只认这一份身份，不再回头看 token。
			 1. 收益是下游不需要知道凭据长什么样：handler 只问上下文要 UserContext，JWT 与 API key 两条路在这里被抹平。
			 2. 代价是这份身份只活在这一次请求的内存里：请求结束即消失，任何异步执行、任何跨进程调用都不会自动带上它——这正是下一站那个拦截器要解决的问题。
			 3. 关键细节是键是自定义类型而不是字符串，跨包误用会被编译器拦住；如果写成普通字符串键，两个包各自写一个同名键就会互相覆盖，症状是「有时候租户是对的」。
		*/
		ctx = context.WithValue(ctx, UserContextKey, userCtx)
		return handler(ctx, req)
	}
}

// RequireScopes checks if the user has the required scopes
// RequireScopes 检查用户是否具备所需 scope
/*
[CH24][!防学歪] 这个函数是整章最值得警惕的地方：它实现了完整的 scope 校验，但全仓没有任何调用点。
 1. 现状：认证中间件只保证「你是某个用户」；唯一的授权判断在任务 handler 的危险 skill 门里手写（admin/owner 或 skills:dangerous），其余路由不看 role 也不看 scope。
 2. 照抄的后果：除危险 skill 外所有登录用户对全部路由等价，另外八个 scope 常量成了装饰；从中间件名字完全看不出这个缺口。
 3. 标准做法：路由声明所需 scope，由统一的授权中间件在认证之后校验，拒绝时返回 PermissionDenied；角色只用于「管理他人资源」这类跨用户判断，且应集中在一处。
*/
func RequireScopes(ctx context.Context, requiredScopes ...string) error {
	userCtx, ok := ctx.Value(UserContextKey).(*UserContext)
	if !ok {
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

	return nil
}

// GetUserContext extracts user context from context
// GetUserContext 从 context 中取出用户上下文
/*
[CH24][→下一站] 身份放进 ctx 之后，真正的权限判断散落在业务代码里，去看唯一一处手写的授权检查。
 1. 下一站：go/orchestrator/cmd/gateway/internal/handlers/task.go :: 危险 skill 门 ｜ 跨边界字段变化：UserContext.Role 与 Scopes 和 skill.Dangerous 比对，admin/owner 或 skills:dangerous 才放行，否则 403。
 2. 结论：授权是 handler 级、逐点实现的，不是中间件级的；新增端点时没有人会提醒你补权限。
*/
/*
[CH26][→下一站] 上下文里放了什么，只有通过这个取值函数才看得到；它同时也是「没有身份」这件事在业务代码里的唯一表现形式。
 1. 下一站：go/orchestrator/internal/server/service.go :: SubmitTask ｜ 跨边界字段变化：UserContext.TenantID（UUID）→ TaskInput.TenantID（字符串）→ Temporal Memo。
 2. 观察点：业务代码里到处是「取不到就退回请求元数据」的写法，这个函数返回的错误值在多大范围内被真的当成错误处理，决定了隔离有多硬。
*/
func GetUserContext(ctx context.Context) (*UserContext, error) {
	userCtx, ok := ctx.Value(UserContextKey).(*UserContext)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing user context")
	}
	return userCtx, nil
}
