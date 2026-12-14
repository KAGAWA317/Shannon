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

	// [SG2:go6.auth.tenant-snapshot-claims] 签发时把用户当时的租户、角色、scope 抄进 token 并 HS256 签名，之后全系统认的都是这张快照；当成「改库即生效」会做出错误的迁移或停用假设。
	// 有效期是 now+accessTokenExpiry、NotBefore 也是 now，没有时钟偏移容忍；jti 是随机 UUID，但全仓没有按 jti 的吊销表，access token 只能等自然过期。
	// 租户被迁移或停用后旧 token 仍带旧 TenantID 通过校验，因为中间件不回查库；唯一带 revoked 列的是 refresh_tokens（auth/service.go 的刷新链路），吊销能力只覆盖刷新那一侧。
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString(j.signingKey)
}

// ValidateAccessToken validates and parses a JWT access token
// ValidateAccessToken 校验并解析 JWT access token
func (j *JWTManager) ValidateAccessToken(tokenString string) (*UserContext, error) {
	token, err := jwt.ParseWithClaims(tokenString, &CustomClaims{}, func(token *jwt.Token) (any, error) {
		// Validate signing method
		// 校验签名算法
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
	// [SG2:go6.auth.validate-returns-usercontext] 验签通过后把 claims 摊平成 UserContext 返回，用户与租户从字符串解析成 UUID，任一解析失败整条 token 判无效，不返回半成品身份。
	// 「没有任何来源标记」这个说法是错的：结构带 TokenType="jwt" 与 IsAPIKey 字段，API key 那条路置 TokenType="api_key"，只是下游只有网关的限流与 key 管理两处读 IsAPIKey；失败分支全部只回 error，调用方（HTTP/gRPC 中间件）一律折成 401 或 Unauthenticated，分不出是过期、算法不符还是 issuer 不对。
	// [SG2:go6.auth.hmac-method-pin] 先断言签名算法属于 HMAC 家族才把密钥交出去，算法不符立刻报错——只信库返回的 valid，等于让 token 自己决定用什么算法验；断言的是家族而不是 HS256，HS384/HS512 用同一把密钥签的 token 同样能过，签发方在解析之后另判 claims.Issuer != "shannon-platform"，算法锁与 issuer 锁分两步，缺任一步都能被绕过。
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
