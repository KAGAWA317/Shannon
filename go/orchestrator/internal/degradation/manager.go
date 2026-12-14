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
	// [SG2:go6.degrade.facade] 这个门面只做组装：持有策略、模式管理器、部分结果管理器，外加一个 30 秒健康循环，把「怎么判」「怎么降」「怎么拼部分结果」拼在一起。
	// 它自己算的部分很少：健康循环只刷指标，GetRecommendedMode 没有任何调用者，workflow 也不引用这个包。
	// 上游是 server 构造时传进来的 redis 与 db 包装器，下游只有 Prometheus 指标，中间没有持久化。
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
func (m *Manager) healthMonitorLoop() {
	// [SG2:go6.degrade.health-loop] 这个循环是降级模块唯一真在跑的部分：每 30 秒读一次四个依赖，各写一条健康指标，再写当前等级。
	// 等级只被观察、没有被消费——没有任何请求会因为这条 gauge 改变行为；进程重启后由下一轮重算，历史只留在 Prometheus。
	// 只有策略是默认实现时才写指标，换成别的策略实现就整段静默跳过；Stop 之后 stopCh 不重建，再 Start 起的循环会立刻退出。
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
func (m *Manager) GetModeManager() *ModeManager {
	// [SG2:go6.degrade.mode-delegation] 门面把模式判定整段委托给模式管理器：输入是执行模式和查询文本，产出最终模式加降级原因，中间没有跨进程载荷。
	// 这条委托自身不读健康也不写状态，结论完全由子管理器决定；而子管理器那段声明要满足重放确定性，却直接读实时健康，两件事互相矛盾。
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
	// [SG2:go6.degrade.recommended-mode-unused] 这是「模式降级」的入口，但没有任何调用点：换算、记指标、记降级事件都写全了，没有 workflow 或 handler 调它。
	// 字符串到模式的映射只认 simple/standard/complex，其它一律落成 standard；返回值第二项是「降级原因为非空」，不是「确实降了级」。
	// 照抄后果：面板上有等级、日志里有降级事件，实际执行模式永远是用户选的那个。要在工作流之外决策再把结论当输入固化，流内决策就得换成活动返回值。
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
