/*
[CH24][导读] 降级模块的门面：持有策略、模式管理器和部分结果管理器，外加一个 30 秒的健康循环。
 1. 角色：把「怎么判」「怎么降」「怎么拼部分结果」三件事组装起来，供服务端持有。
 2. 必看：健康循环只做指标刷新这件事，以及 GetRecommendedMode 这个没有任何调用者的方法。
 3. 可跳过：后半段十几个转发方法，全是一行委托。
 4. 上下游：上游是 server 构造时传入的 redis/db wrapper，下游只有 Prometheus 指标；workflow 不引用这个包。
*/
package degradation

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"
)

// Manager coordinates all degradation-related functionality
// Manager 统一协调所有 degradation 相关能力
type Manager struct {
	strategy              DegradationStrategy
	modeManager           *ModeManager
	partialResultsManager *PartialResultsManager
	logger                *zap.Logger

	// Background monitoring
	// 后台监控。
	healthCheckInterval time.Duration
	stopCh              chan struct{}
	started             bool
	mu                  sync.RWMutex
}

// NewManager creates a new degradation manager
// NewManager 创建新的 degradation manager。
func NewManager(
	redisWrapper interface{ IsCircuitBreakerOpen() bool },
	databaseWrapper interface{ IsCircuitBreakerOpen() bool },
	logger *zap.Logger,
) *Manager {
	// Create default strategy
	// 创建默认 strategy。
	strategy := NewDefaultStrategy(logger, redisWrapper, databaseWrapper)

	// Create sub-managers
	// 创建各子 manager。
	modeManager := NewModeManager(strategy, logger)
	partialResultsManager := NewPartialResultsManager(strategy, logger)

	return &Manager{
		strategy:              strategy,
		modeManager:           modeManager,
		partialResultsManager: partialResultsManager,
		logger:                logger,
		healthCheckInterval:   30 * time.Second, // Check health every 30 seconds 注：每 30 秒检查一次健康状态
		stopCh:                make(chan struct{}),
	}
}

// Start begins background health monitoring and degradation tracking
// Start 启动后台健康检查与 degradation 跟踪
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.started {
		return nil
	}

	m.started = true

	// Start background health monitoring
	// 启动后台健康监控。
	go m.healthMonitorLoop()

	m.logger.Info("Degradation manager started",
		zap.Duration("health_check_interval", m.healthCheckInterval),
	)

	return nil
}

// Stop stops background monitoring
// Stop 停止后台监控。
func (m *Manager) Stop() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.started {
		return nil
	}

	close(m.stopCh)
	m.started = false

	m.logger.Info("Degradation manager stopped")

	return nil
}

// healthMonitorLoop runs periodic health checks and updates metrics
// healthMonitorLoop 周期性执行健康检查并刷新 metrics
/*
[CH24][★核心] 这个循环是降级模块唯一真正在跑的部分：每 30 秒读一次依赖健康，写进指标，不做任何决策。
 1. 流程：ticker 触发、检查四个依赖、各写一条健康指标、再写当前降级等级。
 2. 收益：运维能在面板上看到等级变化，且这次计算不阻塞任何请求；代价是等级只被观察，没有被消费。
 3. 状态归属：等级存在 gauge 里，进程重启后由下一轮重算；历史只能靠 Prometheus 保留。
*/
func (m *Manager) healthMonitorLoop() {
	ticker := time.NewTicker(m.healthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.updateHealthMetrics()
		}
	}
}

// updateHealthMetrics updates health-related metrics
// updateHealthMetrics 刷新健康相关 metrics
func (m *Manager) updateHealthMetrics() {
	// Get system health from strategy
	// 从 strategy 取系统健康状态。
	if defaultStrategy, ok := m.strategy.(*DefaultStrategy); ok {
		health := defaultStrategy.checkSystemHealth()

		// Update dependency health metrics
		// 刷新各依赖的健康 metrics。
		RecordDependencyHealth("redis", health.Redis.IsHealthy)
		RecordDependencyHealth("database", health.Database.IsHealthy)
		RecordDependencyHealth("agent_core", health.AgentCore.IsHealthy)
		RecordDependencyHealth("llm_service", health.LLMService.IsHealthy)

		// Update circuit breaker health metrics
// 更新 circuit breaker 健康度指标
		RecordCircuitBreakerHealth("redis", health.Redis.CircuitBreaker == 2) // StateOpen = 2 注：StateOpen = 2，即 circuit breaker 处于 open 时记为不健康
		RecordCircuitBreakerHealth("database", health.Database.CircuitBreaker == 2)

		// Update current degradation level
		// 刷新当前 degradation level。
		currentDegradationLevel.Set(float64(health.Overall))
	}
}

// GetModeManager returns the mode manager for workflow use
// GetModeManager 返回供 workflow 使用的 mode manager。
/*
[CH24][→下一站] 门面把真正的判定委托给模式管理器与策略，下一站去看那份「必须确定性」的注释。
 1. 下一站：go/orchestrator/internal/degradation/mode_manager.go :: DetermineFinalMode ｜ 跨边界字段变化：ExecutionMode 加查询文本 → 最终模式与降级原因；无跨进程载荷。
 2. 注意：这段代码自己声明要满足 Temporal 重放确定性，却直接读实时健康，这个矛盾是本章第 4 节的主题。
*/
func (m *Manager) GetModeManager() *ModeManager {
	return m.modeManager
}

// GetPartialResultsManager returns the partial results manager
// GetPartialResultsManager 返回 partial results manager。
func (m *Manager) GetPartialResultsManager() *PartialResultsManager {
	return m.partialResultsManager
}

// GetStrategy returns the degradation strategy
// GetStrategy 返回 degradation strategy。
func (m *Manager) GetStrategy() DegradationStrategy {
	return m.strategy
}

// CheckSystemHealth returns current system health status
// CheckSystemHealth 返回当前系统健康状态
func (m *Manager) CheckSystemHealth(ctx context.Context) (*SystemHealth, error) {
	if defaultStrategy, ok := m.strategy.(*DefaultStrategy); ok {
		health := defaultStrategy.checkSystemHealth()
		return &health, nil
	}

	// Fallback health check
	// 兜底健康检查。
	_, level, err := m.strategy.ShouldDegrade(ctx)
	if err != nil {
		return nil, err
	}

	return &SystemHealth{
		Overall:   level,
		Timestamp: time.Now(),
	}, nil
}

// UpdateExternalServiceHealth updates health status for external services
// UpdateExternalServiceHealth 更新外部服务的健康状态
func (m *Manager) UpdateExternalServiceHealth(service string, healthy bool) {
	if defaultStrategy, ok := m.strategy.(*DefaultStrategy); ok {
		switch service {
		case "agent-core":
			defaultStrategy.UpdateAgentCoreHealth(healthy)
		case "llm-service":
			defaultStrategy.UpdateLLMServiceHealth(healthy)
		}

		m.logger.Debug("Updated external service health",
			zap.String("service", service),
			zap.Bool("healthy", healthy),
		)
	}
}

// IsSystemDegraded returns true if system is currently in degraded state
// IsSystemDegraded 在系统当前处于降级状态时返回 true。
func (m *Manager) IsSystemDegraded(ctx context.Context) (bool, DegradationLevel, error) {
	return m.strategy.ShouldDegrade(ctx)
}

// GetRecommendedMode returns the recommended execution mode considering degradation
// GetRecommendedMode 结合 degradation 情况返回推荐的执行 mode
/*
[CH24][!防学歪] 这是「模式降级」的入口，也是整章最大的空档：它没有任何调用点。
 1. 现状：方法完整实现了「原模式加降级等级到最终模式」的换算，还会记指标、记降级事件，但没有任何 workflow 或 handler 调它；它和包内的 CreateModeDecision 是 DetermineFinalMode 仅有的两个调用者，两个入口本身也无人调用。
 2. 照抄的后果：面板上有降级等级、日志里有降级事件，实际执行模式永远是用户选的那个；故障时系统看起来「知道自己在降级」，行为却没变。
 3. 标准做法：在 workflow 之外决策、把结论作为输入固化；若必须在 workflow 内决策，就把实时读取换成 activity 返回值并写入事件历史，保证重放一致。
*/
func (m *Manager) GetRecommendedMode(
	ctx context.Context,
	originalMode string,
	query string,
	sessionID string,
) (string, bool, error) {
	// Convert string to ExecutionMode
	// 把字符串转换为 ExecutionMode。
	var execMode ExecutionMode
	switch originalMode {
	case "simple":
		execMode = ModeSimple
	case "standard":
		execMode = ModeStandard
	case "complex":
		execMode = ModeComplex
	default:
		execMode = ModeStandard // Default fallback 注：默认兜底
	}

	finalMode, reason, err := m.modeManager.DetermineFinalMode(ctx, execMode, query, sessionID)
	if err != nil {
		return originalMode, false, err
	}

	wasDowngraded := reason != nil

	return string(finalMode), wasDowngraded, nil
}

// ShouldReturnPartialResults determines if partial results should be returned
// ShouldReturnPartialResults 判断是否应返回 partial results
/*
[CH24][跳过] 此处到文件末尾是部分结果的判定与聚合转发，属于另一条降级路径，本章不展开，阅读时直接跳过。
 1. 它们同样依赖 ShouldDegrade，形态与模式降级一致：判等级、给结论、记录指标。
 2. 跳过不影响理解「谁触发降级、谁执行降级」这两个问题。
*/
func (m *Manager) ShouldReturnPartialResults(
	ctx context.Context,
	workflowType string,
	successCount, totalCount int,
) (bool, error) {
	return m.partialResultsManager.ShouldReturnPartialResults(ctx, workflowType, successCount, totalCount)
}

// AggregatePartialResults aggregates partial results into a coherent response
// AggregatePartialResults 将 partial results 聚合为一致的 response
func (m *Manager) AggregatePartialResults(
	ctx context.Context,
	results []PartialResult,
	workflowType string,
) (*AggregatedResult, error) {
	return m.partialResultsManager.AggregateResults(ctx, results, workflowType)
}

// CreatePartialResult creates a partial result from component execution
// CreatePartialResult 依据组件执行结果构造 partial result。
func (m *Manager) CreatePartialResult(
	source string,
	success bool,
	result any,
	err error,
	confidence float64,
	degraded bool,
) PartialResult {
	return m.partialResultsManager.CreatePartialResult(source, success, result, err, confidence, degraded)
}

// CanExecuteOperation checks if an operation should proceed in current state
// CanExecuteOperation 判断当前状态下该 operation 是否可执行
func (m *Manager) CanExecuteOperation(ctx context.Context, operation string) (bool, string, error) {
	canExecute, behavior, err := m.modeManager.CanExecuteOperation(ctx, operation)
	return canExecute, behavior.String(), err
}
