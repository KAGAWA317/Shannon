package activities

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/embeddings"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/vectordb"
	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
)

func getFloatEnv(key string, defaultValue float64) float64 {
	if val := os.Getenv(key); val != "" {
		if f, err := strconv.ParseFloat(val, 64); err == nil {
			return f
		}
	}
	return defaultValue
}

// getFloatEnvWithRange gets a float environment variable within a specified range
// getFloatEnvWithRange 获取 float 类型的环境变量，并限制在指定区间内
func getFloatEnvWithRange(key string, defaultValue, min, max float64) float64 {
	val := getFloatEnv(key, defaultValue)
	if val < min {
		return min
	}
	if val > max {
		return max
	}
	return val
}

// Configuration constants for supervisor memory
// supervisor memory 的配置常量
var (
	// Similarity threshold for matching decomposition patterns (0.0 to 1.0)
	// 匹配 decomposition pattern 的相似度阈值（0.0 到 1.0）
	DecompositionSimilarityThreshold = getFloatEnvWithRange("DECOMPOSITION_SIMILARITY_THRESHOLD", 0.8, 0.0, 1.0)

	// Success rate threshold for considering a pattern successful (0.0 to 1.0)
	// 判定 pattern 成功所用的 success rate 阈值（0.0 到 1.0）
	PatternSuccessThreshold = getFloatEnvWithRange("PATTERN_SUCCESS_THRESHOLD", 0.7, 0.0, 1.0)

	// Exploration rate for epsilon-greedy strategy selection (0.0 to 1.0)
	// epsilon-greedy 选 strategy 时的探索率（0.0 到 1.0）
	StrategyExplorationRate = getFloatEnvWithRange("STRATEGY_EXPLORATION_RATE", 0.1, 0.0, 1.0)

	// Speed vs accuracy thresholds
	// speed 与 accuracy 的阈值
	SpeedPriorityThreshold    = getFloatEnvWithRange("SPEED_PRIORITY_THRESHOLD", 0.3, 0.0, 1.0)
	AccuracyPriorityThreshold = getFloatEnvWithRange("ACCURACY_PRIORITY_THRESHOLD", 0.8, 0.0, 1.0)

	// Default speed vs accuracy balance
	// speed 与 accuracy 的默认权重
	DefaultSpeedVsAccuracy = getFloatEnvWithRange("DEFAULT_SPEED_VS_ACCURACY", 0.7, 0.0, 1.0)

	// Maximum duration baseline for speed scoring (milliseconds)
	// 速度打分的最大时长基准（毫秒）
	MaxDurationBaseline = getFloatEnv("MAX_DURATION_BASELINE_MS", 30000)

	// TTL for strategy performance cache entries (24 hours)
	// strategy performance cache entry 的 TTL（24 小时）
	StrategyPerformanceTTL = 24 * time.Hour

	// Maximum number of strategy performance entries to keep
	// strategy performance 最多保留的 entry 数
	MaxStrategyPerformanceEntries = 100
)

// SupervisorMemoryContext enriches raw memory with strategic insights
// SupervisorMemoryContext 用战略洞察增强原始 memory
type SupervisorMemoryContext struct {
	// Raw conversation history (what we have now)
	// 原始对话历史（目前已有的内容）
	ConversationHistory []map[string]any `json:"conversation_history"`

	// Strategic memory (what we need)
	// 战略记忆（真正需要的内容）
	DecompositionHistory []DecompositionMemory    `json:"decomposition_history"`
	StrategyPerformance  map[string]StrategyStats `json:"strategy_performance"`
	TeamCompositions     []TeamMemory             `json:"team_compositions"`
	FailurePatterns      []FailurePattern         `json:"failure_patterns"`
	UserPreferences      UserProfile              `json:"user_preferences"`
}

type DecompositionMemory struct {
	QueryPattern string    `json:"query_pattern"` // "optimize API endpoint" 注：例如 "optimize API endpoint"
	Subtasks     []string  `json:"subtasks"`
	Strategy     string    `json:"strategy"` // "parallel", "sequential" 注：可选 "parallel"、"sequential"
	SuccessRate  float64   `json:"success_rate"`
	AvgDuration  int64     `json:"avg_duration_ms"`
	LastUsed     time.Time `json:"last_used"`
}

type StrategyStats struct {
	TotalRuns    int       `json:"total_runs"`
	SuccessRate  float64   `json:"success_rate"`
	AvgDuration  int64     `json:"avg_duration_ms"`
	AvgTokenCost int       `json:"avg_token_cost"`
	LastAccessed time.Time `json:"last_accessed"`
}

type strategyCandidate struct {
	name      string
	success   float64
	duration  int64
	tokenCost int
	totalRuns int
	score     float64
}

type TeamMemory struct {
	TaskType         string   `json:"task_type"`
	AgentRoles       []string `json:"agent_roles"`
	Coordination     string   `json:"coordination"`
	PerformanceScore float64  `json:"performance_score"`
}

type FailurePattern struct {
	Pattern     string   `json:"pattern"`
	Indicators  []string `json:"indicators"`
	Mitigation  string   `json:"mitigation"`
	Occurrences int      `json:"occurrences"`
}

type UserProfile struct {
	ExpertiseLevel  string   `json:"expertise_level"`   // "beginner", "intermediate", "expert" 注：可选 "beginner"、"intermediate"、"expert"
	PreferredStyle  string   `json:"preferred_style"`   // "detailed", "concise", "educational" 注：可选 "detailed"、"concise"、"educational"
	DomainFocus     []string `json:"domain_focus"`      // ["ml", "web", "data"] 注：例如 ["ml", "web", "data"]
	SpeedVsAccuracy float64  `json:"speed_vs_accuracy"` // 0.0 (speed) to 1.0 (accuracy) 注：0.0（偏速度）到 1.0（偏准确）
}

type DecompositionSuggestion struct {
	UsesPreviousSuccess bool
	SuggestedSubtasks   []string
	Strategy            string
	Confidence          float64
	Warnings            []string
	AvoidStrategies     []string
	PreferSequential    bool
	AddExplanations     bool
}

// RecommendStrategyInput captures the request for a strategy recommendation.
// RecommendStrategyInput 承载 strategy 推荐请求。
type RecommendStrategyInput struct {
	SessionID string `json:"session_id"`
	UserID    string `json:"user_id"`
	TenantID  string `json:"tenant_id"`
	Query     string `json:"query"`
}

// RecommendStrategyOutput returns the suggested strategy (if any).
// RecommendStrategyOutput 返回建议的 strategy（若有）。
type RecommendStrategyOutput struct {
	Strategy   string  `json:"strategy"`
	Confidence float64 `json:"confidence"`
	Source     string  `json:"source"`
}

// FetchSupervisorMemoryInput for the enhanced activity
// FetchSupervisorMemoryInput 是增强版 activity 的输入
type FetchSupervisorMemoryInput struct {
	SessionID string `json:"session_id"`
	UserID    string `json:"user_id"`
	TenantID  string `json:"tenant_id"`
	Query     string `json:"query"`
}

// getLoggerSafe returns a logger that works in both activity and regular contexts
// getLoggerSafe 返回一个在 activity 与普通上下文中都可用的 logger
func getLoggerSafe(ctx context.Context) (logger log.Logger) {
	// Try to get activity logger, catch panic if not in activity context
	// 尝试获取 activity logger，若非 activity 上下文则捕获 panic
	defer func() {
		if r := recover(); r != nil {
			// Panic caught, return fallback logger
			// 已捕获 panic，返回 fallback logger
			logger = &fallbackLogger{}
		}
	}()

	// This will panic if not in an activity context
	// 若不在 activity 上下文中，此处会 panic
	return activity.GetLogger(ctx)
}

// fallbackLogger implements log.Logger for non-activity contexts
// fallbackLogger 为非 activity 上下文实现 log.Logger
type fallbackLogger struct{}

func (f *fallbackLogger) Debug(msg string, keyvals ...any) {}
func (f *fallbackLogger) Info(msg string, keyvals ...any)  {}
func (f *fallbackLogger) Warn(msg string, keyvals ...any)  {}
func (f *fallbackLogger) Error(msg string, keyvals ...any) {}

// FetchSupervisorMemory fetches and enriches memory for strategic decisions
// FetchSupervisorMemory fetches enhanced supervisor memory with strategic insights.
// Implements TTL-based cleanup for strategy performance cache to prevent memory leaks.
// FetchSupervisorMemory 抓取并增强用于战略决策的 memory。
// FetchSupervisorMemory 返回带战略洞察的增强版 supervisor memory。
// 对 strategy performance cache 实现基于 TTL 的清理，防止内存泄漏。
func FetchSupervisorMemory(ctx context.Context, input FetchSupervisorMemoryInput) (*SupervisorMemoryContext, error) {
	logger := getLoggerSafe(ctx)
	logger.Info("Fetching enhanced supervisor memory",
		"session_id", input.SessionID,
		"query", input.Query)

	memory := &SupervisorMemoryContext{
		StrategyPerformance:  make(map[string]StrategyStats),
		DecompositionHistory: []DecompositionMemory{},
		TeamCompositions:     []TeamMemory{},
		FailurePatterns:      []FailurePattern{},
		ConversationHistory:  []map[string]any{},
	}

	// 1. Get conversation history (existing implementation)
	// 1. 获取对话历史（沿用现有实现）
	hierarchicalInput := FetchHierarchicalMemoryInput{
		Query:        input.Query,
		SessionID:    input.SessionID,
		TenantID:     input.TenantID,
		RecentTopK:   5,
		SemanticTopK: 3,
		SummaryTopK:  2,
		Threshold:    0.7,
	}

	// [SG2:go6.supervisor.no-write-soft-fail] FetchSupervisorMemory 每次调用现拉四路来源拼一个视图，函数返回即丢：整个文件没有一条 INSERT/UPDATE/DELETE，所谓 supervisor 记忆没有任何落点。
	// 四路任一失败只打 Warn 就继续，函数恒 return memory, nil：调用方拿到的是空切片而不是错误，supervisor 在零历史时照常推荐策略，看不出数据缺了哪一路。
	// 只有 loadUserPreferences 出错时会写回 intermediate/concise/0.7 这三个默认值；metrics.MemoryFetches 无条件记 hit，按指标会以为记忆命中，实际可能四路全空。
	// [SG2:go6.supervisor.tier-divergence] 四路口径写死在调用点：最近 5 条、语义 3 条、摘要 2 条、阈值 0.7；React 用同一个活动却传 5/5/无摘要/0.75，同一 session 同一 query 两边看到的不是一份记忆。
	// 失败只判 err == nil 且 Items 非空，否则 ConversationHistory 留空切片：拉取失败与真的没有记忆在结果上不可区分，函数照样返回 nil error。
	// 四个数字都是字面量、不读配置，改召回面只能改代码；阈值 0.7 比 React 的 0.75 松，supervisor 会收下更弱的语义匹配。
	hierarchicalResult, err := FetchHierarchicalMemory(ctx, hierarchicalInput)
	if err == nil && len(hierarchicalResult.Items) > 0 {
		memory.ConversationHistory = hierarchicalResult.Items
	}

	// 2. Fetch decomposition patterns for similar queries
	// 2. 抓取相似 query 的 decomposition pattern
	if err := fetchDecompositionPatterns(ctx, memory, input.Query, input.SessionID); err != nil {
		logger.Warn("Failed to fetch decomposition patterns", "error", err)
	}

	// 3. Aggregate strategy performance for this session/user
	// 3. 汇总该 session/user 的 strategy performance
	if err := fetchStrategyPerformance(ctx, memory, input.SessionID, input.UserID); err != nil {
		logger.Warn("Failed to fetch strategy performance", "error", err)
	}

	// Clean up expired entries after fetching to prevent memory leak
	// 抓取后清理过期 entry，防止内存泄漏
	cleanupStrategyPerformance(memory, logger)

	// 4. Identify relevant failure patterns
	// 4. 识别相关的 failure pattern
	if err := identifyFailurePatterns(ctx, memory, input.Query); err != nil {
		logger.Warn("Failed to identify failure patterns", "error", err)
	}

	// 5. Load user preferences from session metadata
	// 5. 从 session metadata 加载用户偏好
	if err := loadUserPreferences(ctx, memory, input.SessionID, input.UserID); err != nil {
		logger.Warn("Failed to load user preferences", "error", err)
		// Use defaults
		// 使用默认值
		memory.UserPreferences = UserProfile{
			ExpertiseLevel:  "intermediate",
			PreferredStyle:  "concise",
			SpeedVsAccuracy: 0.7,
		}
	}

	// Record metrics
	// 记录指标
	metrics.MemoryFetches.WithLabelValues("supervisor", "enhanced", "hit").Inc()
	metrics.MemoryItemsRetrieved.WithLabelValues("supervisor", "enhanced").Observe(float64(len(memory.DecompositionHistory)))

	return memory, nil
}

func fetchDecompositionPatterns(ctx context.Context, memory *SupervisorMemoryContext, query, sessionID string) error {
	// Generate embedding for the query
	// 为 query 生成 embedding
	svc := embeddings.Get()
	vdb := vectordb.Get()
	if svc == nil || vdb == nil {
		return fmt.Errorf("vector services unavailable")
	}

	queryEmbedding, err := svc.GenerateEmbedding(ctx, query, "")
	if err != nil {
		return err
	}

	// Search for similar decompositions recorded for this session
	// 搜索该 session 记录过的相似 decomposition
	results, err := vdb.SearchDecompositionPatterns(ctx, queryEmbedding, sessionID, "", 5, 0.7)
	if err != nil {
		// Collection might not exist yet, log but don't fail
		// collection 可能还不存在，只记日志不报错
		logger := getLoggerSafe(ctx)
		logger.Info("Decomposition patterns collection not found or search failed",
			"error", err, "session_id", sessionID)
		return nil
	}

	for _, result := range results {
		if pattern, ok := result.Payload["pattern"].(string); ok {
			dm := DecompositionMemory{
				QueryPattern: pattern,
			}

			// Extract subtasks
			// 提取 subtasks
			if subtasks, ok := result.Payload["subtasks"].([]any); ok {
				for _, st := range subtasks {
					if s, ok := st.(string); ok {
						dm.Subtasks = append(dm.Subtasks, s)
					}
				}
			}

			// Extract strategy
			// 提取 strategy
			if strategy, ok := result.Payload["strategy"].(string); ok {
				dm.Strategy = strategy
			}

			// Extract performance indicators (support both aggregated and raw keys)
			// 提取 performance 指标（同时兼容聚合后的 key 和原始 key）
			if sr, ok := result.Payload["success_rate"].(float64); ok {
				dm.SuccessRate = sr
			} else if s, ok := result.Payload["success"].(bool); ok {
				if s {
					dm.SuccessRate = 1.0
				} else {
					dm.SuccessRate = 0.0
				}
			}
			if dur, ok := result.Payload["avg_duration_ms"].(float64); ok {
				dm.AvgDuration = int64(dur)
			} else if d2, ok := result.Payload["duration_ms"].(float64); ok {
				dm.AvgDuration = int64(d2)
			}

			memory.DecompositionHistory = append(memory.DecompositionHistory, dm)
		}
	}

	return nil
}

func fetchStrategyPerformance(ctx context.Context, memory *SupervisorMemoryContext, sessionID, userID string) error {
	logger := getLoggerSafe(ctx)

	// Wrap database operation in circuit breaker
	// 用 circuit breaker 包住数据库操作
	return WithCircuitBreaker(ctx, func(ctx context.Context) error {
		dbClient := GetGlobalDBClient()
		if dbClient == nil {
			return fmt.Errorf("database client unavailable")
		}

		db := dbClient.GetDB()
		if db == nil {
			return fmt.Errorf("database connection unavailable")
		}

		// Query agent_executions joined with task_executions for session/user filtering
		// 查询 agent_executions 并 join task_executions，以便按 session/user 过滤
		// [SG2:go6.insql-strategy-stats-groupby] 「策略表现」不是一张记忆表，而是一条 GROUP BY 查询：从 agent_executions 现算次数、成功率、平均时长、平均 token。
		// 最多取 20 组；avg_duration_ms 用 ::bigint、avg_token_cost 用 ::int，NULL 会被 database/sql 拒绝扫描，一条缺 duration 的记录会让整次 Scan 失败并被跳过。
		// 好处是永远最新、不用维护聚合任务；代价是每次调用打一次重查询，且历史被清理后记忆随之消失。
		query := `
					SELECT
						/*
							[CH08][★核心] 「策略表现」不是一张记忆表，而是一条 GROUP BY 查询：从 agent_executions 现算每个策略的次数、成功率、平均时长、平均 token。
							 1. 机制：LEFT JOIN task_executions（为了拿 session_id/user_id 做过滤），按 COALESCE(ae.strategy, metadata->>'strategy') 分组，最多 20 组（supervisor_memory.go:378-391）。strategy 列本身由 006 迁移补上（006:123-131），这是那份迁移唯一真正被用到的产物。
							 2. 字段变形：SQL 的 COUNT/AVG 直接扫进 StrategyStats（:403-404），avg_duration_ms 由 ::bigint 转成 int64、avg_token_cost 由 ::int 转成 int，NULL 会被 database/sql 拒绝扫描——一条没有 duration 的记录会让整个查询 Scan 失败并被 continue 跳过（:405-412）。
							 3. 为什么不用记忆表：这样永远是最新值，不需要维护聚合任务；代价是每次调用都要打一次可能很重的 GROUP BY，且历史一旦被清理（或 agent_executions 只保留 N 天）记忆就自动消失。
							 4. 状态落点：Postgres 的 agent_executions 是唯一事实来源，supervisor 只读不写；没有任何「策略表现」的物化表。
						*/
						COALESCE(ae.strategy, ae.metadata->>'strategy') AS strategy,
						COUNT(*) AS total_runs,
						AVG(CASE WHEN ae.state = 'COMPLETED' THEN 1.0 ELSE 0.0 END) AS success_rate,
						AVG(ae.duration_ms)::bigint AS avg_duration_ms,
						AVG(ae.tokens_used)::int AS avg_token_cost
					FROM agent_executions ae
					LEFT JOIN task_executions te ON te.workflow_id = ae.workflow_id
					/*
						[CH08][!坑点] 一个 OR 把两种作用域混成一条查询：同 session 里别的用户的行会被算进来，同用户别的 session 的行也会被算进来。
						 1. 条件：多用户共享 session（协作、共享链接），或同一用户在多个 session 里跑同类任务；$1 与 $2 同时非空时，OR 的并集会明显大于任一单独条件。
						 2. 后果：策略推荐用的成功率被别人的任务污染，推荐结果对「这个用户」不再成立；因为 GROUP BY strategy 之后只看聚合值，污染在结果里完全不可见。
						 3. 第二个坑：LEFT JOIN 让没有 task_executions 的 agent_executions 也参与，但它们的 te.session_id 是 NULL，两个条件都不成立，于是被 WHERE 过滤掉——LEFT JOIN 白写了。
						 4. 规避：拆成两条查询（session 维度、user 维度）分别聚合再合并，或要求调用方二选一；顺便把 LEFT JOIN 改成 JOIN，让意图和计划一致。
					*/
					WHERE (te.session_id = $1 OR te.user_id::text = $2)
						AND COALESCE(ae.strategy, ae.metadata->>'strategy') IS NOT NULL
					GROUP BY 1
					LIMIT 20
				`

		// [SG2:go6.insql-strategy-or-scope] 上面那条 SQL 用 OR 把两种作用域混成一条查询：同 session 里别的用户的行、同用户别的 session 的行都会被算进来。
		// 后果是策略推荐的成功率被别人的任务污染，GROUP BY 之后只看聚合值，污染在结果里完全不可见。
		// 另一个坑：LEFT JOIN 让没有 task_executions 的 agent_executions 也参与，但它们的 te.session_id 是 NULL，两个条件都不成立，于是 LEFT JOIN 白写了。
		rows, err := db.QueryContext(ctx, query, sessionID, userID)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var strategy string
			var stats StrategyStats

			err := rows.Scan(&strategy, &stats.TotalRuns, &stats.SuccessRate,
				&stats.AvgDuration, &stats.AvgTokenCost)
			if err != nil {
				logger.Error("Failed to scan strategy performance row",
					"error", err, "strategy", strategy,
					"session_id", sessionID, "user_id", userID)
				// TODO: Add metrics.DatabaseErrors when available
				// TODO: 待 metrics.DatabaseErrors 可用时补充
				continue
			}

			// Set last accessed time for TTL tracking
			// 记录 last accessed 时间，供 TTL 追踪
			stats.LastAccessed = time.Now()
			memory.StrategyPerformance[strategy] = stats
		}

		return nil
	})
}

func identifyFailurePatterns(ctx context.Context, memory *SupervisorMemoryContext, query string) error {
	// Check for known failure indicators in the query
	// 检查 query 中已知的失败征兆
	queryLower := strings.ToLower(query)

	// Common failure patterns
	// 常见的 failure pattern
	patterns := []FailurePattern{
		{
			Pattern:     "rate_limit",
			Indicators:  []string{"quickly", "fast", "urgent", "asap", "immediately"},
			Mitigation:  "Consider sequential execution to avoid rate limits",
			Occurrences: 0,
		},
		{
			Pattern:     "context_overflow",
			Indicators:  []string{"analyze", "review", "entire codebase", "all files", "everything"},
			Mitigation:  "Break down into smaller, focused subtasks",
			Occurrences: 0,
		},
		{
			Pattern:     "ambiguous_request",
			Indicators:  []string{"something", "somehow", "maybe", "probably", "i think"},
			Mitigation:  "Clarify requirements before decomposition",
			Occurrences: 0,
		},
	}

	for _, pattern := range patterns {
		for _, indicator := range pattern.Indicators {
			if strings.Contains(queryLower, indicator) {
				memory.FailurePatterns = append(memory.FailurePatterns, pattern)
				break
			}
		}
	}

	return nil
}

func loadUserPreferences(ctx context.Context, memory *SupervisorMemoryContext, sessionID, userID string) error {
	// Analyze past interactions to infer preferences
	// 依据历史交互推断用户偏好
	dbClient := GetGlobalDBClient()
	if dbClient == nil {
		return fmt.Errorf("database client unavailable")
	}

	db := dbClient.GetDB()
	if db == nil {
		return fmt.Errorf("database connection unavailable")
	}

	// Get average response length preference
	// 取平均回复长度，推断长度偏好
	var avgResponseLength float64
	err := db.QueryRowContext(ctx, `
        SELECT AVG(LENGTH(result))
        FROM task_executions
        WHERE session_id = $1 OR user_id::text = $2
        LIMIT 100
    `, sessionID, userID).Scan(&avgResponseLength)

	if err == nil {
		if avgResponseLength < 500 {
			memory.UserPreferences.PreferredStyle = "concise"
		} else if avgResponseLength > 2000 {
			memory.UserPreferences.PreferredStyle = "detailed"
		} else {
			memory.UserPreferences.PreferredStyle = "balanced"
		}
	}

	// Infer expertise level from query complexity
	// 由 query 复杂度推断 expertise level
	var avgComplexity float64
	err = db.QueryRowContext(ctx, `
        SELECT AVG(complexity_score)
        FROM task_executions
        WHERE session_id = $1 OR user_id::text = $2
        LIMIT 100
    `, sessionID, userID).Scan(&avgComplexity)

	if err == nil {
		if avgComplexity < 3 {
			memory.UserPreferences.ExpertiseLevel = "beginner"
		} else if avgComplexity > 7 {
			memory.UserPreferences.ExpertiseLevel = "expert"
		} else {
			memory.UserPreferences.ExpertiseLevel = "intermediate"
		}
	}

	// Speed vs accuracy preference (based on retry patterns)
	// speed 与 accuracy 偏好（依据 retry 模式）
	memory.UserPreferences.SpeedVsAccuracy = DefaultSpeedVsAccuracy // Default balanced 注：默认均衡

	// Ensure SpeedVsAccuracy is within valid range [0.0, 1.0]
	// 保证 SpeedVsAccuracy 落在 [0.0, 1.0] 的有效区间内
	if memory.UserPreferences.SpeedVsAccuracy < 0.0 {
		memory.UserPreferences.SpeedVsAccuracy = 0.0
	} else if memory.UserPreferences.SpeedVsAccuracy > 1.0 {
		memory.UserPreferences.SpeedVsAccuracy = 1.0
	}

	// TODO: Calculate and update user preference inference accuracy metric
	// This would compare inferred preferences against actual user behavior
	// TODO: 计算并更新用户偏好推断准确率指标
	// 也就是把推断出的偏好与用户实际行为做对比
	// metrics.UserPreferenceInferenceAccuracy.Set(calculatedAccuracy)

	return nil
}

// RecommendWorkflowStrategy provides a suggested workflow strategy using supervisor memory.
// RecommendWorkflowStrategy 借助 supervisor memory 给出建议的 workflow strategy。
func RecommendWorkflowStrategy(ctx context.Context, input RecommendStrategyInput) (RecommendStrategyOutput, error) {
	memory, err := FetchSupervisorMemory(ctx, FetchSupervisorMemoryInput(input))
	if err != nil {
		return RecommendStrategyOutput{}, err
	}

	if memory == nil || len(memory.StrategyPerformance) == 0 {
		return RecommendStrategyOutput{Source: "memory_empty"}, nil
	}

	candidates := make([]strategyCandidate, 0, len(memory.StrategyPerformance))
	for name, stats := range memory.StrategyPerformance {
		if stats.TotalRuns == 0 {
			continue
		}
		candidates = append(candidates, strategyCandidate{
			name:      strings.ToLower(strings.TrimSpace(name)),
			success:   stats.SuccessRate,
			duration:  stats.AvgDuration,
			tokenCost: stats.AvgTokenCost,
			totalRuns: stats.TotalRuns,
		})
	}

	if len(candidates) == 0 {
		return RecommendStrategyOutput{Source: "insufficient_data"}, nil
	}

	totalRuns := 0
	for _, cand := range candidates {
		totalRuns += cand.totalRuns
	}

	best := candidates[0]
	best.score = scoreCandidate(best, totalRuns, input.Query)
	for i := 1; i < len(candidates); i++ {
		cand := candidates[i]
		cand.score = scoreCandidate(cand, totalRuns, input.Query)
		if cand.score > best.score {
			best = cand
		}
	}

	if StrategyExplorationRate > 0 {
		if rand.Float64() < StrategyExplorationRate {
			return RecommendStrategyOutput{Source: "explore"}, nil
		}
	}

	return RecommendStrategyOutput{
		Strategy:   best.name,
		Confidence: clamp01(best.score),
		Source:     "memory",
	}, nil
}

func scoreCandidate(c strategyCandidate, totalRuns int, query string) float64 {
	if c.totalRuns == 0 {
		// [SG2:go6.supervisor.ucb-score] 打分是 UCB1 形状加两个扣分项：success + sqrt(2*ln(totalRuns+1)/runs) + 0.05 关键词 - 0.05*(毫秒/60000) - 0.02*(token/50000)。
		// 探索项随总次数涨、随自身次数衰减，跑得少的策略分数天然偏高，再叠加 STRATEGY_EXPLORATION_RATE 默认 0.1 的随机返回（Source: explore 而 Strategy 为空），实际探索率高于 0.1。
		// Confidence 取 clamp01(score)：score 常超过 1，多条并列 1.0，不能当概率也不能排序；totalRuns==0 返回 1.0+boost 的分支因调用方跳过 0 次策略而不可达。
		return 1.0 + keywordBoostForStrategy(query, c.name)
	}
	denominator := float64(c.totalRuns)
	if denominator <= 0 {
		denominator = 1
	}
	logComponent := math.Log(float64(totalRuns) + 1)
	if logComponent < 1 {
		logComponent = 1
	}
	exploration := math.Sqrt((2 * logComponent) / denominator)
	durationPenalty := 0.0
	if c.duration > 0 {
		durationPenalty = float64(c.duration) / 60000.0
	}
	tokenPenalty := 0.0
	if c.tokenCost > 0 {
		tokenPenalty = float64(c.tokenCost) / 50000.0
	}
	boost := keywordBoostForStrategy(query, c.name)
	score := c.success + exploration + boost - 0.05*durationPenalty - 0.02*tokenPenalty
	if score < 0 {
		score = 0
	}
	return score
}

var strategyKeywords = map[string][]string{
	"react":            {"quick", "fast", "simple", "lookup", "immediately"},
	"exploratory":      {"brainstorm", "ideas", "explore", "options"},
	"research":         {"research", "market", "study", "analysis"},
	"scientific":       {"experiment", "hypothesis", "evidence", "data"},
	"simple":           {"summary", "brief", "short", "concise"},
	"chain_of_thought": {"reason", "explain", "steps", "detailed"},
}

func keywordBoostForStrategy(query, strategy string) float64 {
	keywords := strategyKeywords[strategy]
	if len(keywords) == 0 {
		return 0
	}
	lower := strings.ToLower(query)
	for _, kw := range keywords {
		if strings.Contains(lower, kw) {
			return 0.05
		}
	}
	return 0
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// DecompositionAdvisor suggests decomposition based on memory
// DecompositionAdvisor 依据 memory 给出 decomposition 建议
type DecompositionAdvisor struct {
	Memory *SupervisorMemoryContext
}

// NewDecompositionAdvisor creates a new advisor with memory context
// NewDecompositionAdvisor 用 memory 上下文创建新的 advisor
func NewDecompositionAdvisor(memory *SupervisorMemoryContext) *DecompositionAdvisor {
	return &DecompositionAdvisor{Memory: memory}
}

// SuggestDecomposition provides intelligent decomposition suggestions
// SuggestDecomposition 提供智能的 decomposition 建议
func (da *DecompositionAdvisor) SuggestDecomposition(query string) DecompositionSuggestion {
	suggestion := DecompositionSuggestion{
		Strategy:   "parallel", // Default 注：默认值
		Confidence: 0.5,
	}

	// 1. Check decomposition history for similar successful patterns
	// 1. 在 decomposition history 中查找相似且成功的 pattern
	for _, prev := range da.Memory.DecompositionHistory {
		similarity := calculateSimilarity(query, prev.QueryPattern)
		if similarity > DecompositionSimilarityThreshold && prev.SuccessRate > PatternSuccessThreshold {
			suggestion.UsesPreviousSuccess = true
			suggestion.SuggestedSubtasks = prev.Subtasks
			suggestion.Strategy = prev.Strategy
			suggestion.Confidence = prev.SuccessRate * similarity
			metrics.DecompositionPatternCacheHits.Inc()
			break
		}
	}

	if !suggestion.UsesPreviousSuccess {
		metrics.DecompositionPatternCacheMisses.Inc()
	}

	// 2. Select optimal strategy based on performance history
	// 2. 依据 performance 历史选择最优 strategy
	if !suggestion.UsesPreviousSuccess {
		suggestion.Strategy = da.selectOptimalStrategy()
	}

	// Track strategy selection
	// 记录 strategy 选择情况
	if suggestion.Strategy != "" {
		metrics.StrategySelectionDistribution.WithLabelValues(suggestion.Strategy).Inc()
	}

	// 3. Check for failure patterns and add warnings
	// 3. 检查 failure pattern 并追加 warning
	for _, pattern := range da.Memory.FailurePatterns {
		if matchesPattern(query, pattern) {
			suggestion.Warnings = append(suggestion.Warnings, pattern.Mitigation)
			if pattern.Pattern == "rate_limit" {
				suggestion.PreferSequential = true
				suggestion.Strategy = "sequential"
			}
		}
	}

	// 4. Adjust for user preferences
	// 4. 按用户偏好做调整
	if da.Memory.UserPreferences.ExpertiseLevel == "beginner" {
		suggestion.PreferSequential = true
		suggestion.AddExplanations = true
	} else if da.Memory.UserPreferences.ExpertiseLevel == "expert" {
		// Expert users can handle parallel complexity
		// expert 用户能承受 parallel 的复杂度
		if suggestion.Strategy == "" {
			suggestion.Strategy = "parallel"
		}
	}

	// 5. Consider speed vs accuracy preference
	// 5. 考虑 speed 与 accuracy 偏好
	if da.Memory.UserPreferences.SpeedVsAccuracy < SpeedPriorityThreshold {
		// Prioritize speed
		// 优先速度
		suggestion.Strategy = "parallel"
		suggestion.PreferSequential = false
	} else if da.Memory.UserPreferences.SpeedVsAccuracy > AccuracyPriorityThreshold {
		// Prioritize accuracy
		// 优先准确度
		suggestion.Strategy = "sequential"
		suggestion.PreferSequential = true
	}

	return suggestion
}

func (da *DecompositionAdvisor) selectOptimalStrategy() string {
	// Use epsilon-greedy selection based on performance history
	// 依据 performance 历史做 epsilon-greedy 选择
	epsilon := StrategyExplorationRate

	// Create per-goroutine random source for thread safety
	// 每个 goroutine 用独立随机源，保证线程安全
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	if r.Float64() < epsilon {
		// Explore: try less-used strategies
		// Explore：尝试较少使用的 strategy
		return da.selectLeastUsedStrategy()
	}

	// Exploit: use best performing strategy
	// Exploit：使用表现最好的 strategy
	var bestStrategy string
	var bestScore float64

	for strategy, stats := range da.Memory.StrategyPerformance {
		// Balance success rate with speed based on user preference
		// 按用户偏好平衡 success rate 与速度
		maxDuration := MaxDurationBaseline
		speedScore := 1.0 - float64(stats.AvgDuration)/maxDuration
		if speedScore < 0 {
			speedScore = 0
		}

		score := stats.SuccessRate*da.Memory.UserPreferences.SpeedVsAccuracy +
			speedScore*(1.0-da.Memory.UserPreferences.SpeedVsAccuracy)

		if score > bestScore {
			bestScore = score
			bestStrategy = strategy
		}
	}

	if bestStrategy == "" {
		bestStrategy = "parallel" // Default fallback 注：默认兜底
	}

	return bestStrategy
}

func (da *DecompositionAdvisor) selectLeastUsedStrategy() string {
	strategies := []string{"parallel", "sequential", "hierarchical", "iterative"}

	minRuns := int(^uint(0) >> 1) // Max int 注：最大 int
	leastUsed := "parallel"

	for _, strategy := range strategies {
		if stats, exists := da.Memory.StrategyPerformance[strategy]; exists {
			if stats.TotalRuns < minRuns {
				minRuns = stats.TotalRuns
				leastUsed = strategy
			}
		} else {
			// Never used - highest priority for exploration
			// 从未使用过 —— 探索优先级最高
			return strategy
		}
	}

	return leastUsed
}

// Helper functions
// 辅助函数
func calculateSimilarity(a, b string) float64 {
	// In production, this would use embedding similarity
	// For now, use simple string comparison
	// 生产环境应该用 embedding 相似度
	// 目前先用简单的字符串比较
	// [SG2:go6.supervisor.similarity-word-overlap] 相似度是词重叠率：两边转小写按空白切词，数 a 的词有多少出现在 b 里，再除以较长一边的词数；完全相等直接返回 1.0，任一边为空返回 0。
	// 重复词按出现次数计，"a a b" 对 "a" 得 2/3 而不是 0.5，短 query 对长历史天然偏低；注释自己写着生产环境该用 embedding，现在就是字符串比较。
	// 唯一调用点在 DecompositionAdvisor：相似度 > 0.8 且历史成功率 > 0.7 才复用旧分解，两个阈值是 env 默认值，不达标就退到 selectOptimalStrategy 的本地打分。
	aLower := strings.ToLower(a)
	bLower := strings.ToLower(b)

	if aLower == bLower {
		return 1.0
	}

	// Count common words
	// 统计共同词的数量
	aWords := strings.Fields(aLower)
	bWords := strings.Fields(bLower)

	common := 0
	for _, aw := range aWords {
		if slices.Contains(bWords, aw) {
			common++
		}
	}

	if len(aWords) == 0 || len(bWords) == 0 {
		return 0
	}

	return float64(common) / float64(max(len(aWords), len(bWords)))
}

func matchesPattern(query string, pattern FailurePattern) bool {
	queryLower := strings.ToLower(query)
	for _, indicator := range pattern.Indicators {
		if strings.Contains(queryLower, indicator) {
			return true
		}
	}
	return false
}

// RecordDecompositionResult stores the decomposition outcome for future learning
// RecordDecompositionResult 存储 decomposition 结果，供后续学习使用
type RecordDecompositionInput struct {
	SessionID    string   `json:"session_id"`
	Query        string   `json:"query"`
	Subtasks     []string `json:"subtasks"`
	Strategy     string   `json:"strategy"`
	Success      bool     `json:"success"`
	DurationMs   int64    `json:"duration_ms"`
	TokensUsed   int      `json:"tokens_used"`
	ErrorMessage string   `json:"error_message,omitempty"`
}

// RecordDecomposition stores decomposition results for future reference
// RecordDecomposition 存储 decomposition 结果，供后续参考
func RecordDecomposition(ctx context.Context, input RecordDecompositionInput) error {
	logger := getLoggerSafe(ctx)

	// Generate embedding for the query pattern
	// 为 query pattern 生成 embedding
	svc := embeddings.Get()
	vdb := vectordb.Get()
	if svc == nil || vdb == nil {
		// [SG2:go6.supervisor.record-decomposition] 全文件唯一的写操作落在 Qdrant 的 decomposition_patterns 集合、不是 Postgres：向量服务未就绪时只 Warn 一句就 return nil，这次分解静默丢失。
		// 只有 embedding 生成失败才把错误抛给调用方；Upsert 失败会退到 task_embeddings，两次都失败也只打 Error 再 return nil，调用方看不到写入失败。
		// metrics.DecompositionPatternsRecorded 只在主集合写成功时加一，走 fallback 的那次不计入，按指标会低估实际写入量。
		logger.Warn("Vector services unavailable, skipping decomposition recording")
		return nil
	}

	embedding, err := svc.GenerateEmbedding(ctx, input.Query, "")
	if err != nil {
		return err
	}

	// Prepare payload
	// 准备 payload
	payload := map[string]any{
		"pattern":     input.Query,
		"subtasks":    input.Subtasks,
		"strategy":    input.Strategy,
		"success":     input.Success,
		"duration_ms": input.DurationMs,
		"tokens_used": input.TokensUsed,
		"session_id":  input.SessionID,
		"timestamp":   time.Now().Unix(),
	}

	if input.ErrorMessage != "" {
		payload["error_message"] = input.ErrorMessage
	}

	// Store in decomposition_patterns collection
	// 写入 decomposition_patterns collection
	collection := "decomposition_patterns"
	point := vectordb.UpsertItem{
		ID:      uuid.New().String(),
		Vector:  embedding,
		Payload: payload,
	}

	if _, err := vdb.Upsert(ctx, collection, []vectordb.UpsertItem{point}); err != nil {
		logger.Error("Failed to store decomposition pattern",
			"error", err, "collection", collection,
			"session_id", input.SessionID, "strategy", input.Strategy)
		// TODO: Add metrics.VectorDBErrors when available
		// TODO: 待 metrics.VectorDBErrors 可用时补充

		// Fallback: try storing in generic task_embeddings so retrieval still has signal
		// Fallback：退而写入通用的 task_embeddings，保证检索仍有信号
		if _, fbErr := vdb.UpsertTaskEmbedding(ctx, embedding, payload); fbErr != nil {
			logger.Error("Fallback store to task_embeddings also failed",
				"error", fbErr, "session_id", input.SessionID)
			// TODO: Add metrics.VectorDBErrors when available
			// TODO: 待 metrics.VectorDBErrors 可用时补充
		} else {
			logger.Info("Successfully stored decomposition pattern in fallback collection",
				"session_id", input.SessionID)
		}
		// Non-critical error, don't fail the activity
		// 非关键错误，不让 activity 失败
		return nil
	}

	logger.Info("Recorded decomposition pattern",
		"strategy", input.Strategy,
		"success", input.Success,
		"subtasks", len(input.Subtasks))

	metrics.DecompositionPatternsRecorded.Inc()

	return nil
}

// cleanupStrategyPerformance removes expired entries from the strategy performance cache
// to prevent unbounded memory growth. Uses both TTL and size limits.
// cleanupStrategyPerformance 清理 strategy performance cache 中的过期 entry，
// 防止内存无界增长。同时使用 TTL 和容量上限。
func cleanupStrategyPerformance(memory *SupervisorMemoryContext, logger log.Logger) {
	if memory == nil || memory.StrategyPerformance == nil {
		// [SG2:go6.supervisor.fake-ttl-cleanup] 这段 TTL 加 LRU 清理作用在本次调用刚建的 map 上：每条的 LastAccessed 是同一轮刚写的时间，TTL 24 小时、容量上限 100，而 SQL 只返回 20 行，两条路径都进不去。
		// 所以「策略表现会过期」并不存在：map 随函数退出消失，衰减与淘汰一次都没执行过，读这段代码会以为系统有遗忘机制。
		// expiredCount 只喂一条 Debug 日志，没有指标也不返回；条件即使成立，调用方也不知道删了几条。
		return
	}

	now := time.Now()
	expiredCount := 0

	// Remove entries older than TTL
	// 删除超过 TTL 的 entry
	for strategy, stats := range memory.StrategyPerformance {
		if now.Sub(stats.LastAccessed) > StrategyPerformanceTTL {
			delete(memory.StrategyPerformance, strategy)
			expiredCount++
		}
	}

	// If still over limit, remove least recently accessed
	// 仍超限时，删除最久未访问的 entry
	if len(memory.StrategyPerformance) > MaxStrategyPerformanceEntries {
		// Create a slice for sorting by LastAccessed
		// 创建切片，便于按 LastAccessed 排序
		type strategyEntry struct {
			strategy string
			stats    StrategyStats
		}
		entries := make([]strategyEntry, 0, len(memory.StrategyPerformance))
		for k, v := range memory.StrategyPerformance {
			entries = append(entries, strategyEntry{k, v})
		}

		// Sort by LastAccessed (oldest first)
		// 按 LastAccessed 排序（最旧的在前）
		for i := 0; i < len(entries)-1; i++ {
			for j := i + 1; j < len(entries); j++ {
				if entries[i].stats.LastAccessed.After(entries[j].stats.LastAccessed) {
					entries[i], entries[j] = entries[j], entries[i]
				}
			}
		}

		// Remove oldest entries to stay within limit
		// 删除最旧的 entry，回到上限之内
		toRemove := len(entries) - MaxStrategyPerformanceEntries
		for i := range toRemove {
			delete(memory.StrategyPerformance, entries[i].strategy)
			expiredCount++
		}
	}

	if expiredCount > 0 {
		logger.Debug("Cleaned up strategy performance cache",
			"removed_count", expiredCount,
			"remaining_count", len(memory.StrategyPerformance))
	}
}

// RecordLearningRouterMetrics records metrics for learning router recommendations
// RecordLearningRouterMetrics 记录 learning router 推荐的相关指标
func RecordLearningRouterMetrics(ctx context.Context, input map[string]any) error {
	latency, _ := input["latency_seconds"].(float64)
	strategy, _ := input["strategy"].(string)
	source, _ := input["source"].(string)
	confidence, _ := input["confidence"].(float64)
	success, _ := input["success"].(bool)

	successStr := "false"
	if success {
		successStr = "true"
	}

	// Record metrics using global metrics package
	// 使用全局 metrics 包记录指标
	metrics.LearningRouterLatency.Observe(latency)
	metrics.LearningRouterRecommendations.WithLabelValues(strategy, source, successStr).Inc()
	if success && strategy != "none" {
		metrics.LearningRouterConfidence.WithLabelValues(strategy).Observe(confidence)
	}

	return nil
}
