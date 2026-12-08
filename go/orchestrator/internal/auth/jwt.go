/*
[CH26][导读] 这个文件决定租户身份的第一站：签发时写进 token，校验时原样读出来；它不做任何权限判断，只负责把身份装包与拆包。
 1. 角色：token 的工厂与验签器，顺带按角色给一组 scope；租户在这里只是 claims 里的一个字符串字段。
 2. 必看：claims 里放了哪些身份字段、验签时对算法与签发方做了什么检查、解出来的结构与上层期望是否一致。
 3. 可跳过：refresh token 的随机数生成与两个哈希比较小函数，它们是同一条路上的会话续期细节，与租户无关。
 4. 上下游：上游是登录与注册服务，下游是 HTTP 与 gRPC 两个认证中间件——它们都从这里拿同一个结构，再往 ctx 里放。
*/
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

// JWTManager handles JWT token operations
// JWTManager 负责 JWT token 操作
type JWTManager struct {
	signingKey         []byte
	accessTokenExpiry  time.Duration
	refreshTokenExpiry time.Duration
	issuer             string
}

// NewJWTManager creates a new JWT manager
// NewJWTManager 创建新的 JWT manager
func NewJWTManager(signingKey string, accessExpiry, refreshExpiry time.Duration) *JWTManager {
	return &JWTManager{
		signingKey:         []byte(signingKey),
		accessTokenExpiry:  accessExpiry,
		refreshTokenExpiry: refreshExpiry,
		issuer:             "shannon-platform",
	}
}

// CustomClaims represents the custom JWT claims
// CustomClaims 表示自定义 JWT claims
type CustomClaims struct {
	jwt.RegisteredClaims
	TenantID string   `json:"tenant_id"`
	Username string   `json:"username"`
	Email    string   `json:"email"`
	Role     string   `json:"role"`
	Scopes   []string `json:"scopes"`
}

// GenerateTokenPair generates both access and refresh tokens
// GenerateTokenPair 同时生成 access token 与 refresh token
func (j *JWTManager) GenerateTokenPair(user *User) (*TokenPair, string, error) {
	// Generate access token
	// 生成 access token
	accessToken, err := j.generateAccessToken(user)
	if err != nil {
		return nil, "", fmt.Errorf("failed to generate access token: %w", err)
	}

	// Generate refresh token (random string, not JWT)
	// 生成 refresh token（随机字符串，不是 JWT）
	refreshToken, refreshTokenHash, err := generateRefreshToken()
	if err != nil {
		return nil, "", fmt.Errorf("failed to generate refresh token: %w", err)
	}

	return &TokenPair{
		AccessToken:  accessToken,
		RefreshToken: refreshToken,
		TokenType:    "Bearer",
		ExpiresIn:    int(j.accessTokenExpiry.Seconds()),
	}, refreshTokenHash, nil
}

// generateAccessToken creates a new JWT access token
// generateAccessToken 创建新的 JWT access token
func (j *JWTManager) generateAccessToken(user *User) (string, error) {
	now := time.Now()

	// Define scopes based on role
	// 按 role 定义 scope
	scopes := j.getScopesForRole(user.Role)

	/*
		[CH26][★核心] 租户在这里被拍成快照塞进 token，之后整个系统认的都是这张快照，而不是数据库里的现值。
		 1. 这样做的收益是无状态：每一次请求都能从 token 直接得到租户，不用为鉴权多查一次库，网关与编排层可以各自独立校验。
		 2. 代价是把「改租户」变成一个延迟生效的操作：用户被迁移到另一个租户、或者租户被停用之后，旧 token 仍然带着旧租户，直到过期为止；判断租户是否还有效的能力被排除在 token 之外。
		 3. 状态归属：快照活在调用方手里，服务端不持有、也无法吊销——除非另建一张吊销表，而这里没有。所以「租户」在这一层是凭据的属性，不是系统的实时事实。
	*/
	claims := CustomClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   user.ID.String(),
			Issuer:    j.issuer,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(j.accessTokenExpiry)),
			NotBefore: jwt.NewNumericDate(now),
			ID:        uuid.New().String(),
		},
		TenantID: user.TenantID.String(),
		Username: user.Username,
		Email:    user.Email,
		Role:     user.Role,
		Scopes:   scopes,
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString(j.signingKey)
}

// ValidateAccessToken validates and parses a JWT access token
// ValidateAccessToken 校验并解析 JWT access token
/*
[CH26][→下一站] token 拆完就交棒：这个函数把 claims 变成一个带租户的统一身份结构，谁调用它，谁就负责把结构传下去。
 1. 下一站：go/orchestrator/internal/auth/middleware.go :: UnaryServerInterceptor ｜ 跨边界字段变化：JWT 字符串 → UserContext（租户从 claim 变成结构体字段）。
 2. 注意这里解出来的结构没有任何来源标记，也就是说它既能来自 token，也能来自 API key 那条路——下游看到的是同一种身份，分不出凭据类型。
*/
func (j *JWTManager) ValidateAccessToken(tokenString string) (*UserContext, error) {
	token, err := jwt.ParseWithClaims(tokenString, &CustomClaims{}, func(token *jwt.Token) (any, error) {
		// Validate signing method
		// 校验签名算法
		/*
			[CH26][!避坑] 平时用 JWT 库最省事的写法是只调一次解析、看返回的 valid 就放行，那等于把「用什么算法验」的决定权交给了 token 自己。
			 1. 这段先断言签名方法属于 HMAC 家族，不匹配就立刻报错，连密钥都不会被交出去；随后还核对签发方，两道都过才解析身份字段。
			 2. 避开的是算法混淆：攻击者把头部改成无签名或换成一族非对称算法，库可能按声明去换一种验证方式，token 内容一个字没改，门就开了。
			 3. 收益是验签策略由服务端写死；代价是将来要换签名算法必须改代码，而这类改动本来就应该走发布流程。
		*/
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
		}
		return j.signingKey, nil
	})

	if err != nil {
		return nil, fmt.Errorf("failed to parse token: %w", err)
	}

	if !token.Valid {
		return nil, fmt.Errorf("invalid token")
	}

	claims, ok := token.Claims.(*CustomClaims)
	if !ok {
		return nil, fmt.Errorf("invalid token claims")
	}

	// Validate issuer
	// 校验 issuer
	if claims.Issuer != j.issuer {
		return nil, fmt.Errorf("invalid token issuer")
	}

	// Parse UUIDs
	// 解析 UUID
	userID, err := uuid.Parse(claims.Subject)
	if err != nil {
		return nil, fmt.Errorf("invalid user ID in token: %w", err)
	}

	tenantID, err := uuid.Parse(claims.TenantID)
	if err != nil {
		return nil, fmt.Errorf("invalid tenant ID in token: %w", err)
	}

	return &UserContext{
		UserID:    userID,
		TenantID:  tenantID,
		Username:  claims.Username,
		Email:     claims.Email,
		Role:      claims.Role,
		Scopes:    claims.Scopes,
		IsAPIKey:  false,
		TokenType: "jwt",
	}, nil
}

// RefreshAccessToken generates a new access token using a refresh token
// RefreshAccessToken 使用 refresh token 生成新的 access token
func (j *JWTManager) RefreshAccessToken(user *User) (string, error) {
	return j.generateAccessToken(user)
}

// getScopesForRole returns the default scopes for a given role
// getScopesForRole 返回指定角色的默认 scope
func (j *JWTManager) getScopesForRole(role string) []string {
	switch role {
	case RoleOwner:
		return []string{
			ScopeWorkflowsRead, ScopeWorkflowsWrite,
			ScopeAgentsExecute,
			ScopeSessionsRead, ScopeSessionsWrite,
			ScopeAPIKeysManage,
			ScopeUsersManage,
			ScopeTenantManage,
		}
	case RoleAdmin:
		return []string{
			ScopeWorkflowsRead, ScopeWorkflowsWrite,
			ScopeAgentsExecute,
			ScopeSessionsRead, ScopeSessionsWrite,
			ScopeAPIKeysManage,
			ScopeUsersManage,
		}
	default: // RoleUser 注：用户角色
		return []string{
			ScopeWorkflowsRead, ScopeWorkflowsWrite,
			ScopeAgentsExecute,
			ScopeSessionsRead, ScopeSessionsWrite,
		}
	}
}

// generateRefreshToken creates a secure random refresh token
// generateRefreshToken 生成安全的随机 refresh token
func generateRefreshToken() (token string, hash string, err error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", "", fmt.Errorf("failed to generate random bytes: %w", err)
	}

	token = base64.URLEncoding.EncodeToString(b)
	hash = hashToken(token)
	return token, hash, nil
}

// hashToken creates a SHA256 hash of a token
// hashToken 计算 token 的 SHA256 哈希
func hashToken(token string) string {
	hash := sha256.Sum256([]byte(token))
	return hex.EncodeToString(hash[:])
}

// compareTokenHash performs constant-time comparison of token hashes
// compareTokenHash 对 token 哈希做常量时间比较
func compareTokenHash(hash1, hash2 string) bool {
	return subtle.ConstantTimeCompare([]byte(hash1), []byte(hash2)) == 1
}

// ExtractBearerToken extracts the token from Authorization header
// ExtractBearerToken 从 Authorization 头中提取 token
func ExtractBearerToken(authHeader string) (string, error) {
	authHeader = strings.TrimSpace(authHeader)
	scheme, token, ok := strings.Cut(authHeader, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", fmt.Errorf("invalid authorization header format")
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", fmt.Errorf("invalid authorization header format")
	}
	return token, nil
}
