package circuitbreaker

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"
)

// State represents the circuit breaker state
// State 表示 circuit breaker 的状态
type State int

const (
	StateClosed State = iota
	StateHalfOpen
	StateOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateHalfOpen:
		return "half-open"
	case StateOpen:
		return "open"
	default:
		return "unknown"
	}
}

var (
	ErrCircuitBreakerOpen = errors.New("circuit breaker is open")
	ErrTooManyRequests    = errors.New("too many requests in half-open state")
)

// Config holds circuit breaker configuration
// Config 保存 circuit breaker 配置
type Config struct {
	MaxRequests      uint32        // Max requests in half-open state 注：half-open 状态下允许的最大 request 数
	Interval         time.Duration // Interval to clear request counter in closed state 注：closed 状态下清零 request 计数的周期
	Timeout          time.Duration // Time to wait before transitioning from open to half-open 注：从 open 转为 half-open 前的等待时长
	FailureThreshold uint32        // Failure threshold in closed state 注：closed 状态下的失败阈值
	SuccessThreshold uint32        // Success threshold in half-open state to transition to closed 注：half-open 状态下转为 closed 所需的成功阈值
	OnStateChange    func(name string, from State, to State)
}

// DefaultConfig returns sensible defaults for circuit breaker
// DefaultConfig 返回 circuit breaker 的合理默认配置
func DefaultConfig() Config {
	return Config{
		MaxRequests:      3,
		Interval:         60 * time.Second,
		Timeout:          10 * time.Second,
		FailureThreshold: 5,
		SuccessThreshold: 2,
		OnStateChange:    nil,
	}
}

// Counts holds the circuit breaker statistics
// Counts 保存 circuit breaker 的统计信息
type Counts struct {
	Requests             uint32
	TotalSuccesses       uint32
	TotalFailures        uint32
	ConsecutiveSuccesses uint32
	ConsecutiveFailures  uint32
}

// CircuitBreaker implements the circuit breaker pattern
// CircuitBreaker 实现 circuit breaker 模式
type CircuitBreaker struct {
	name   string
	config Config
	logger *zap.Logger

	mutex      sync.RWMutex
	state      State
	generation uint64
	counts     Counts
	expiry     time.Time
}

// NewCircuitBreaker creates a new circuit breaker
// NewCircuitBreaker 创建一个新的 circuit breaker
func NewCircuitBreaker(name string, config Config, logger *zap.Logger) *CircuitBreaker {
	cb := &CircuitBreaker{
		name:   name,
		config: config,
		logger: logger,
		state:  StateClosed,
		expiry: time.Now().Add(config.Interval),
	}

	return cb
}

// Execute executes the given function if the circuit breaker is closed or half-open
// Execute 在 circuit breaker 为 closed 或 half-open 时执行给定函数
func (cb *CircuitBreaker) Execute(ctx context.Context, fn func() error) error {
	generation, err := cb.beforeRequest()
	if err != nil {
		return err
	}

	defer func() {
		if r := recover(); r != nil {
			// [SG2:go6.cb.execute] 所有受保护的调用都从这里过：先 beforeRequest 问放不放行，再执行 fn，最后无论成败都 afterRequest 回报一次；以为它按耗时熔断会误判触发条件。
			// 放行判断与结果回报是两个独立步骤，中间隔着真正的业务调用，所以统计的是「调用结果」而不是「调用耗时」——慢但成功的请求不会让它打开。
			// panic 会被 recover 成一次失败再原样抛出，避免崩溃的调用被当成成功、让熔断器永远不跳；计数在进程内存、每副本一份，A 副本熔断不影响 B 副本。
			cb.afterRequest(generation, false)
			panic(r)
		}
	}()

	err = fn()
	cb.afterRequest(generation, err == nil)
	return err
}

// State returns the current state of the circuit breaker
// State 返回 circuit breaker 的当前状态
func (cb *CircuitBreaker) State() State {
	cb.mutex.RLock()
	defer cb.mutex.RUnlock()
	return cb.state
}

// Counts returns the current counts
// Counts 返回当前计数
func (cb *CircuitBreaker) Counts() Counts {
	cb.mutex.RLock()
	defer cb.mutex.RUnlock()
	return cb.counts
}

// beforeRequest checks if request can proceed
// beforeRequest 检查 request 能否放行
func (cb *CircuitBreaker) beforeRequest() (uint64, error) {
	cb.mutex.Lock()
	defer cb.mutex.Unlock()

	now := time.Now()
	state, generation := cb.currentState(now)

	if state == StateOpen {
		return generation, ErrCircuitBreakerOpen
	} else if state == StateHalfOpen && cb.counts.Requests >= cb.config.MaxRequests {
		return generation, ErrTooManyRequests
	}

	cb.counts.Requests++
	return generation, nil
}

// afterRequest updates the circuit breaker state after request completion
// afterRequest 在 request 完成后更新 circuit breaker 状态
func (cb *CircuitBreaker) afterRequest(before uint64, success bool) {
	cb.mutex.Lock()
	defer cb.mutex.Unlock()

	now := time.Now()
	state, generation := cb.currentState(now)
	if generation != before {
		return
	}

	if success {
		cb.onSuccess(state, now)
	} else {
		cb.onFailure(state, now)
	}
}

// currentState returns the current state, updating if necessary
// currentState 返回当前状态，必要时先推进状态：closed 计数窗口过期则开新一代，open timeout 则转 half-open
func (cb *CircuitBreaker) currentState(now time.Time) (State, uint64) {
	switch cb.state {
	case StateClosed:
		if !cb.expiry.IsZero() && cb.expiry.Before(now) {
			cb.toNewGeneration(now)
		}
	case StateOpen:
		if cb.expiry.Before(now) {
			// [SG2:go6.cb.lazy-state] 状态推进不靠后台定时器，而是靠下一次请求进来时顺手结算；以为有定时任务会误判「已过超时为何还没恢复」。
			// closed 下计数窗口 Interval 过期就开新一代把失败数清零；open 下 Timeout 到了才转 half-open；没有请求进来，状态停在原地不动。
			// 收益是没有额外 goroutine、不需要时钟精度；代价是恢复时机取决于流量，冷清的服务可能长时间停在 open。状态全在内存，重启即回 closed。
			cb.setState(StateHalfOpen, now)
		}
	}
	return cb.state, cb.generation
}

// onSuccess handles successful request
// onSuccess 处理成功的 request
func (cb *CircuitBreaker) onSuccess(state State, now time.Time) {
	switch state {
	case StateClosed:
		cb.counts.TotalSuccesses++
		cb.counts.ConsecutiveFailures = 0
	case StateHalfOpen:
		cb.counts.TotalSuccesses++
		// [SG2:go6.cb.halfopen-recover] 恢复不是「时间到了就关」，而是半开期连续成功够 SuccessThreshold 次才切回 closed 并清零计数；以为超时即恢复会误判探测期的失败。
		// 半开期只放 MaxRequests 个请求进去（默认配置 3 个，各依赖由环境变量另配 3 或 5），成功一次记一次连续成功。
		// 直接关闭会把积压流量一次性放给尚未恢复的上游、二次打垮它；代价是超出探测名额的请求拿到 ErrTooManyRequests，对调用方表现为一小段随机失败。
		cb.counts.ConsecutiveSuccesses++
		if cb.counts.ConsecutiveSuccesses >= cb.config.SuccessThreshold {
			cb.setState(StateClosed, now)
		}
	}
}

// onFailure handles failed request
// onFailure 处理失败的 request
func (cb *CircuitBreaker) onFailure(state State, now time.Time) {
	switch state {
	case StateClosed:
		cb.counts.TotalFailures++
		cb.counts.ConsecutiveFailures++
		if cb.counts.ConsecutiveFailures >= cb.config.FailureThreshold {
			cb.setState(StateOpen, now)
		}
	case StateHalfOpen:
		cb.setState(StateOpen, now)
	}
}

// setState transitions to a new state
// setState 切换到新状态
func (cb *CircuitBreaker) setState(state State, now time.Time) {
	if cb.state == state {
		return
	}

	// [SG2:go6.cb.consecutive] 跳闸条件是「连续」失败数达到 FailureThreshold，任何一次成功都会把连续计数清零；按累计失败理解会误判低错误率服务的跳闸时机。
	// 用连续而不是累计，是为了让偶发失败不叠加成跳闸：错误率很低的服务不该因一天里的零散超时被熔断。
	// half-open 下失败一次就立刻回 open，不给第二次机会；阈值来自环境变量（CB_REDIS_FAILURE_THRESHOLD 默认 3、CB_DB_FAILURE_THRESHOLD 默认 5），同一次故障里不同依赖几乎不会同时跳闸。
	prev := cb.state
	cb.state = state

	cb.toNewGeneration(now)

	if cb.config.OnStateChange != nil {
		cb.config.OnStateChange(cb.name, prev, state)
	}

	cb.logger.Info("Circuit breaker state changed",
		zap.String("name", cb.name),
		zap.String("from", prev.String()),
		zap.String("to", state.String()),
	)
}

// toNewGeneration resets counters and updates generation
// toNewGeneration 重置计数器并推进 generation，使并发中的旧 request 结果被丢弃
func (cb *CircuitBreaker) toNewGeneration(now time.Time) {
	cb.generation++
	cb.counts = Counts{}

	var zero time.Time
	switch cb.state {
	case StateClosed:
		if cb.config.Interval == 0 {
			cb.expiry = zero
		} else {
			// [SG2:go6.cb.generation] 每次状态切换都推进一个 generation，结果回报前先比对，不一致就不记账；少了这一行，迟到回来的旧结果会污染新状态。
			// 没有它会怎样：open 之前发出去的慢请求在 half-open 阶段返回失败，把刚恢复的熔断器又打回 open，形成永远好不了的抖动。
			// 切换时把 Counts 整体清零，新状态从零开始；代价是切换瞬间的少量请求不计入统计。
			cb.expiry = now.Add(cb.config.Interval)
		}
	case StateOpen:
		cb.expiry = now.Add(cb.config.Timeout)
	default: // StateHalfOpen 注：即 StateHalfOpen 状态
		cb.expiry = zero
	}
}
