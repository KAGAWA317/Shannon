package session

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
	"go.uber.org/zap"

	auth "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/auth"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/circuitbreaker"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
)

// Manager handles session management with Redis backend
// Manager 使用 Redis 后端处理 session 管理
type Manager struct {
	client      *circuitbreaker.RedisWrapper
	logger      *zap.Logger
	ttl         time.Duration
	maxHistory  int // Maximum messages to keep per session 注：每个 session 保留的最大消息数
	mu          sync.RWMutex
	localCache  map[string]*Session  // Local cache for performance 注：为提升性能的本地 cache
	cacheAccess map[string]time.Time // Track last access time for LRU 注：记录最后访问时间，用于 LRU
	maxSessions int
}

// ManagerConfig contains configuration for session manager
// ManagerConfig 包含 session 管理器的配置
type ManagerConfig struct {
	MaxHistory int           // Maximum messages to keep per session (default: 500) 注：每个 session 保留的最大消息数（默认 500）
	// 每个 session 保留的最大消息数（默认 500）
	TTL        time.Duration // Session expiry time (default: 30 days) 注：session 过期时间（默认 30 天）
	CacheSize  int           // Max sessions to keep in local cache (default: 10000) 注：本地 cache 保留的最大 session 数（默认 10000）
	// 本地 cache 保留的最大 session 数（默认 10000）
}

// NewManager creates a new session manager
// NewManager 创建新的 session 管理器
func NewManager(redisAddr string, logger *zap.Logger) (*Manager, error) {
	return NewManagerWithConfig(redisAddr, logger, nil)
}

// NewManagerWithConfig creates a new session manager with specific config
// NewManagerWithConfig 使用指定配置创建 session 管理器
func NewManagerWithConfig(redisAddr string, logger *zap.Logger, config *ManagerConfig) (*Manager, error) {
	// Get Redis password from environment variable
	// 从环境变量获取 Redis 密码
	redisPassword := os.Getenv("REDIS_PASSWORD")

	redisClient := redis.NewClient(&redis.Options{
		Addr:         redisAddr,
		Password:     redisPassword, // Use environment variable 注：使用环境变量
		DB:           0,             // Default DB 注：默认 DB
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	})

	// Create circuit breaker wrapped client
	// 创建带 circuit breaker 包装的 client
	client := circuitbreaker.NewRedisWrapper(redisClient, logger)

	// Test connection
	// 测试连接
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	// Apply defaults if no config provided
	// 未提供配置时应用默认值
	maxHistory := 500
	ttl := 720 * time.Hour // 30 days default 注：默认 30 天
	cacheSize := 10000

	if config != nil {
		if config.MaxHistory > 0 {
			maxHistory = config.MaxHistory
		}
		if config.TTL > 0 {
			ttl = config.TTL
		}
		if config.CacheSize > 0 {
			cacheSize = config.CacheSize
		}
	}

	return &Manager{
		client:      client,
		logger:      logger,
		ttl:         ttl,
		maxHistory:  maxHistory,
		localCache:  make(map[string]*Session),
		cacheAccess: make(map[string]time.Time),
		maxSessions: cacheSize,
	}, nil
}

// CreateSession creates a new session
// CreateSession 创建新 session
func (m *Manager) CreateSession(ctx context.Context, userID string, tenantID string, metadata map[string]any) (*Session, error) {
	sessionID := uuid.New().String()

	session := &Session{
		ID:        sessionID,
		UserID:    userID,
		TenantID:  tenantID,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
		ExpiresAt: time.Now().Add(m.ttl),
		Metadata:  metadata,
		Context:   make(map[string]any),
		History:   make([]Message, 0),
	}

	// Store in Redis
	// 存入 Redis
	if err := m.saveSession(ctx, session); err != nil {
		return nil, fmt.Errorf("failed to save session: %w", err)
	}

	// Cache locally
	// 写入本地 cache
	m.mu.Lock()
	m.localCache[sessionID] = session
	m.cleanupLocalCache()
	metrics.SessionCacheSize.Set(float64(len(m.localCache)))
	m.mu.Unlock()

	m.logger.Info("Created new session",
		zap.String("session_id", sessionID),
		zap.String("user_id", userID),
	)
	metrics.SessionsCreated.Inc()

	return session, nil
}

// CreateSessionWithID creates a new session with a specific ID
// CreateSessionWithID 用指定 ID 创建新 session
func (m *Manager) CreateSessionWithID(ctx context.Context, sessionID string, userID string, tenantID string, metadata map[string]any) (*Session, error) {
	// IMPORTANT: Check if session already exists to prevent hijacking
	// 重要：先检查 session 是否已存在，防止 session 劫持
	existing, _ := m.GetSession(ctx, sessionID)
	if existing != nil {
		if existing.UserID != userID {
			// Session exists but belongs to different user - security violation
			// Generate a new session ID instead
			// session 已存在但属于其他用户——安全违规
			// 改为生成新的 session ID
			m.logger.Warn("Attempted to reuse session ID from different user, generating new ID",
				zap.String("requested_session_id", sessionID),
				zap.String("requesting_user", userID),
				zap.String("existing_owner", existing.UserID),
			)
			// Create new session with generated ID
			// 用生成的 ID 创建新 session
			return m.CreateSession(ctx, userID, tenantID, metadata)
		}
		// Session exists and belongs to same user - return existing
		// session 已存在且属于同一用户——返回现有 session
		return existing, nil
	}

	session := &Session{
		ID:        sessionID,
		UserID:    userID,
		TenantID:  tenantID,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
		ExpiresAt: time.Now().Add(m.ttl),
		Metadata:  metadata,
		Context:   make(map[string]any),
		History:   make([]Message, 0),
	}

	// Store in Redis
	// 存入 Redis
	if err := m.saveSession(ctx, session); err != nil {
		return nil, fmt.Errorf("failed to save session: %w", err)
	}

	// Cache locally
	// 写入本地 cache
	m.mu.Lock()
	m.localCache[sessionID] = session
	m.cleanupLocalCache()
	metrics.SessionCacheSize.Set(float64(len(m.localCache)))
	m.mu.Unlock()

	m.logger.Info("Created new session with specific ID",
		zap.String("session_id", sessionID),
		zap.String("user_id", userID),
	)
	metrics.SessionsCreated.Inc()
	return session, nil
}

// GetSession retrieves a session by ID
// GetSession 按 ID 获取 session
/*
[CH09][导读] 会话的本体在 Redis 里，是一个整存整取的 JSON blob；这个文件就是它的全部读写逻辑，527 行，没有 SQL。
 1. 角色：CreateSession 造 key、AddMessage 追加一条、GetSession 先本地缓存后 Redis、UpdateSession 整份写回。history 数组和 context 字段都在这一个 value 里，一起读写。
 2. 必看：GetSession（缓存命中直接返回指针，不回查 Redis）、saveSession（每次写的 TTL 都由 ExpiresAt 现算）、AddMessage（读-改-写整份 JSON）、sessionKey（前缀只有 session:，没有 shannon:）。
 3. 可跳过：cleanupLocalCache 的 O(n²) 冒泡排序、Close、RedisWrapper，以及从未被调用的 CleanupExpired；它们不影响一轮对话的读写路径。
 4. 上下游：上游 cmd/gateway 的 task handler 与 server/service.go（每轮提交先 AddMessage 再取窗口）→ 本文件 → 下游 activities/session.go 把结果写回同一条 key。
*/
func (m *Manager) GetSession(ctx context.Context, sessionID string) (*Session, error) {
	// Check local cache first
	// 先查本地 cache
	m.mu.RLock()
	/*
		[CH09][★核心] 读路径是两级：先进程内 map，再 Redis。命中 map 就直接返回，Redis 里那份可能已经被别的副本改过，这个进程看不到。
		 1. 机制：localCache 上限来自 cache_size（代码 10000 / config 20000），命中就 return，顺手更新 cacheAccess 做 LRU；未命中才 GET Redis、反序列化、回填缓存。
		 2. 状态落点：缓存里存的是 *Session 指针，GetSession 把这个指针原样交给调用方。activities/session.go 拿到后就地 append history，同一进程里所有持有者立刻看到未落盘的修改；另一个副本读 Redis 仍是旧值。
		 3. 为什么这样设计：一轮任务要在 workflow 里反复读 session context，每次都反序列化 30 KB JSON 太贵；代价是进程内的一致性靠共享指针维持，跨进程没有任何机制。
		 4. 重启/多副本：重启后缓存为空，全部回落到 Redis，行为不变；多副本时两个 orchestrator 同时处理同一 session 的两个 task，各自读旧的 history，最后写回的是谁的版本取决于谁后 SET。
	*/
	if session, ok := m.localCache[sessionID]; ok {
		m.mu.RUnlock()
		metrics.SessionCacheHits.Inc()
		if session.IsExpired() {
			m.DeleteSession(ctx, sessionID)
			return nil, ErrSessionExpired
		}
		// Update access time for LRU
		// 更新访问时间，用于 LRU
		m.mu.Lock()
		m.cacheAccess[sessionID] = time.Now()
		m.mu.Unlock()
		return session, nil
	}
	m.mu.RUnlock()
	metrics.SessionCacheMisses.Inc()

	// Load from Redis
	// 从 Redis 加载
	key := m.sessionKey(sessionID)
	data, err := m.client.Get(ctx, key).Bytes()
	if err == redis.Nil {
		return nil, ErrSessionNotFound
	} else if err != nil {
		return nil, fmt.Errorf("failed to get session: %w", err)
	}

	var session Session
	if err := json.Unmarshal(data, &session); err != nil {
		return nil, fmt.Errorf("failed to unmarshal session: %w", err)
	}

	// Check expiration
	// 检查是否过期
	if session.IsExpired() {
		m.DeleteSession(ctx, sessionID)
		return nil, ErrSessionExpired
	}

	// Enforce tenant isolation if auth context is present
	// 有 auth context 时强制租户隔离
	if userCtx, err := authFromContext(ctx); err == nil && userCtx.TenantID != "" {
		if session.TenantID != "" && session.TenantID != userCtx.TenantID {
			// Do not leak existence
			// 不泄露是否存在
			return nil, ErrSessionNotFound
		}
	}

	// Update local cache and track access time
	// 更新本地 cache 并记录访问时间
	m.mu.Lock()
	m.localCache[sessionID] = &session
	m.cacheAccess[sessionID] = time.Now()
	m.cleanupLocalCache()
	metrics.SessionCacheSize.Set(float64(len(m.localCache)))
	m.mu.Unlock()

	return &session, nil
}

// UpdateSession updates an existing session
// UpdateSession 更新已有 session
func (m *Manager) UpdateSession(ctx context.Context, session *Session) error {
	if session == nil {
		return fmt.Errorf("session is nil")
	}

	session.UpdatedAt = time.Now()

	// Save to Redis
	// 保存到 Redis
	if err := m.saveSession(ctx, session); err != nil {
		return fmt.Errorf("failed to save session: %w", err)
	}

	// Update local cache
	// 更新本地 cache
	m.mu.Lock()
	m.localCache[session.ID] = session
	m.mu.Unlock()

	return nil
}

// DeleteSession deletes a session
// DeleteSession 删除 session
func (m *Manager) DeleteSession(ctx context.Context, sessionID string) error {
	// Remove from Redis
	// 从 Redis 删除
	key := m.sessionKey(sessionID)
	if err := m.client.Del(ctx, key).Err(); err != nil {
		return fmt.Errorf("failed to delete session: %w", err)
	}

	// Remove from local cache
	// 从本地 cache 删除
	m.mu.Lock()
	delete(m.localCache, sessionID)
	// Update cache size metric while holding the lock to avoid races
	// 持锁时更新 cache 大小指标，避免竞态
	metrics.SessionCacheSize.Set(float64(len(m.localCache)))
	m.mu.Unlock()

	m.logger.Info("Deleted session", zap.String("session_id", sessionID))
	return nil
}

// ExtendSession extends the TTL of a session
// ExtendSession 延长 session 的 TTL
func (m *Manager) ExtendSession(ctx context.Context, sessionID string, duration time.Duration) error {
	session, err := m.GetSession(ctx, sessionID)
	if err != nil {
		return err
	}

	session.ExpiresAt = time.Now().Add(duration)
	return m.UpdateSession(ctx, session)
}

// AddMessage adds a message to session history
// AddMessage 把消息加入 session 历史
func (m *Manager) AddMessage(ctx context.Context, sessionID string, msg Message) error {
	session, err := m.GetSession(ctx, sessionID)
	if err != nil {
		return err
	}

	/*
		[CH09][!坑点] AddMessage 是标准的读-改-写：GetSession 拿一份、append 一条、整份 SET 回去。中间没有任何锁或版本号。
		 1. 触发条件：同一个 session 有两个请求在飞——前端连点两次、或两个 orchestrator 副本同时处理同一会话。两边都读到 100 条历史，各自 append，各自 SET，最后只剩一边的那条。
		 2. 静默后果：丢的是一条 user 消息，不报错、不打日志；下一轮模型看到的历史里少了用户说过的话，回答会莫名其妙地对不上。TTL 到期后连证据都没了。
		 3. 业界对照：OpenAI 的 conversations API 把消息当独立对象追加，服务端给每条消息一个 id，天然没有整份覆盖问题；Anthropic 的 messages 干脆让客户端每次带全量，服务端不存对话。这里是「服务端存 + 整份覆盖」，拿到了两者的缺点。
		 4. 自研规避：要并发安全就得给 session 加版本号（WATCH/MULTI 或 Lua 里比对 revision），或者把 history 拆成 Redis List 用 RPUSH + LTRIM，写入变成 O(1) 追加而不是 O(n) 覆盖。
	*/
	session.History = append(session.History, msg)

	// Limit history size
	// 限制历史长度
	if len(session.History) > m.maxHistory {
		session.History = session.History[len(session.History)-m.maxHistory:]
	}

	return m.UpdateSession(ctx, session)
}

// UpdateContext updates session context
// UpdateContext 更新 session context
func (m *Manager) UpdateContext(ctx context.Context, sessionID string, key string, value any) error {
	session, err := m.GetSession(ctx, sessionID)
	if err != nil {
		return err
	}

	if session.Context == nil {
		session.Context = make(map[string]any)
	}
	session.Context[key] = value

	return m.UpdateSession(ctx, session)
}

// GetUserSessions gets all sessions for a user
// GetUserSessions 获取用户的全部 session
func (m *Manager) GetUserSessions(ctx context.Context, userID string) ([]*Session, error) {
	pattern := "session:*"
	keys, err := m.client.Keys(ctx, pattern).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to list sessions: %w", err)
	}

	var sessions []*Session
	for _, key := range keys {
		data, err := m.client.Get(ctx, key).Bytes()
		if err != nil {
			continue // Skip failed sessions 注：跳过失败的 session
		}

		var session Session
		if err := json.Unmarshal(data, &session); err != nil {
			continue
		}

		// Enforce tenant isolation if available
		// 若可用则强制租户隔离
		if userCtx, err := authFromContext(ctx); err == nil && userCtx.TenantID != "" {
			if session.TenantID != "" && session.TenantID != userCtx.TenantID {
				continue
			}
		}

		if session.UserID == userID && !session.IsExpired() {
			sessions = append(sessions, &session)
		}
	}

	return sessions, nil
}

// CleanupExpired removes expired sessions
// CleanupExpired 移除已过期的 session
/*
[CH09][跳过] 这个清理函数全仓没有调用点，读它可以跳过——过期完全靠 Redis TTL 和 GetSession 里的 IsExpired 兜着。
 1. 它做的事：KEYS session:* 扫全库、逐个反序列化、IsExpired 就 DEL。写法本身在生产上也有问题：KEYS 是阻塞式全键扫描，键多了会卡住整个 Redis 实例。
 2. 结论：不需要为「会话什么时候被删」找一个后台任务，没有。key 到 ExpiresAt 由 Redis 自己删，删之前任何一次 GetSession 都会先判 IsExpired 再删。
*/
func (m *Manager) CleanupExpired(ctx context.Context) (int, error) {
	pattern := "session:*"
	keys, err := m.client.Keys(ctx, pattern).Result()
	if err != nil {
		return 0, fmt.Errorf("failed to list sessions: %w", err)
	}

	cleaned := 0
	for _, key := range keys {
		data, err := m.client.Get(ctx, key).Bytes()
		if err != nil {
			continue
		}

		var session Session
		if err := json.Unmarshal(data, &session); err != nil {
			continue
		}

		if session.IsExpired() {
			if err := m.client.Del(ctx, key).Err(); err == nil {
				cleaned++
			}
		}
	}

	m.logger.Info("Cleaned up expired sessions", zap.Int("count", cleaned))
	return cleaned, nil
}

// Private methods
// 私有方法

/*
[CH09][→下一站] key 的构造就一行：session: 加 ID。没有租户前缀、没有环境前缀，和 OpenAI 兼容层的 openai:session: 是两套互不相干的命名空间。
 1. 记住这个形态，后面三处都在拼同一个字符串：网关按 session:<id> 读 token、标题更新按 session:<id> 写回、删除按 session:<id> 清缓存；谁拼错了都不会报错，只是读不到。
 2. 下一站：go/orchestrator/internal/server/session_service.go —— 同一条 key 的 gRPC 外壳，看它怎么把 Session 转成 proto，以及哪几个 RPC 其实是空壳。
*/
func (m *Manager) sessionKey(sessionID string) string {
	return fmt.Sprintf("session:%s", sessionID)
}

func (m *Manager) saveSession(ctx context.Context, session *Session) error {
	data, err := json.Marshal(session)
	if err != nil {
		return fmt.Errorf("failed to marshal session: %w", err)
	}

	key := m.sessionKey(session.ID)
	ttl := time.Until(session.ExpiresAt)
	if ttl <= 0 {
		ttl = m.ttl
	}

	/*
		[CH09][★核心] 写路径只有一条：把整个 Session 结构体 json.Marshal 成字符串，SET 到 session:<id>，TTL 等于 ExpiresAt 减当前时间。
		 1. 机制：没有 HSET、没有字段级更新、没有事务。history 里第 2 条和第 500 条一起序列化，一次 SET 覆盖全部；Redis 里你拿不到「只追加了一条消息」这种增量。
		 2. TTL 语义：TTL 由 ExpiresAt 现算（不是滑动过期），所以每次写都在往同一个绝对到期时间收敛；ExpiresAt 到期后 key 自然消失，不需要谁来删。ttl<=0 时反而回落到完整 m.ttl，等于把过期会话又续了 30 天。
		 3. 代价：消息越多写越大，500 条历史的一次 AddMessage 要序列化上百 KB；并发两个写者没有 CAS，后写的整份覆盖前一份，中间那条消息静默消失。
		 4. 设计动机：会话是「一个用户的一段上下文」，读的时候几乎总是整份要，拆成 hash 字段反而要多次往返；牺牲的是并发写安全和字节级效率。
	*/
	return m.client.Set(ctx, key, data, ttl).Err()
}

func (m *Manager) cleanupLocalCache() {
	// Remove oldest entries if cache is too large using LRU
	// cache 过大时按 LRU 移除最旧的条目
	if len(m.localCache) > m.maxSessions {
		// Find the oldest accessed sessions
		// 找出最久未访问的 session
		type accessEntry struct {
			id   string
			time time.Time
		}

		entries := make([]accessEntry, 0, len(m.localCache))
		for id := range m.localCache {
			accessTime, exists := m.cacheAccess[id]
			if !exists {
				// If no access time tracked, consider it very old
				// 未记录访问时间的条目按很久未访问处理
				accessTime = time.Time{}
			}
			entries = append(entries, accessEntry{id: id, time: accessTime})
		}

		// Sort by access time (oldest first)
		// 按访问时间排序（最旧在前）
		for i := 0; i < len(entries)-1; i++ {
			for j := i + 1; j < len(entries); j++ {
				if entries[j].time.Before(entries[i].time) {
					entries[i], entries[j] = entries[j], entries[i]
				}
			}
		}

		// Remove the oldest half
		// 移除最旧的一半
		toRemove := m.maxSessions / 2
		for i := 0; i < toRemove && i < len(entries); i++ {
			delete(m.localCache, entries[i].id)
			delete(m.cacheAccess, entries[i].id)
			metrics.SessionCacheEvictions.Inc()
		}
	}
}

// Close closes the session manager
// Close 关闭 session 管理器
func (m *Manager) Close() error {
	return m.client.Close()
}

// RedisWrapper returns the underlying Redis circuit breaker wrapper for health checks and monitoring
// RedisWrapper 返回底层 Redis circuit breaker 包装，用于健康检查与监控
func (m *Manager) RedisWrapper() *circuitbreaker.RedisWrapper {
	return m.client
}

// authFromContext extracts a minimal subset of auth context without hard coupling
// to the entire auth package surface in this file.
// authFromContext 只提取 auth context 的最小子集，避免本文件
// 与整个 auth 包表面强耦合。
type minimalUserCtx struct {
	TenantID string
}

func authFromContext(ctx context.Context) (*minimalUserCtx, error) {
	if uc, err := auth.GetUserContext(ctx); err == nil && uc != nil {
		return &minimalUserCtx{TenantID: uc.TenantID.String()}, nil
	}
	return nil, fmt.Errorf("no auth context")
}
