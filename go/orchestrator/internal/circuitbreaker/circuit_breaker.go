/*
[CH24][导读] 一个通用熔断器实现，外加五个包装器（Redis、DB、HTTP、gRPC 连接、gRPC 调用）；本章只看状态机本身。
 1. 角色：把「连续失败就停一会儿」做成可复用的执行包装，调用方只管传一个函数进来。
 2. 必看：三个状态如何迁移、半开期允许几个探测、恢复需要几次连续成功。
 3. 可跳过：默认配置与各包装器的指标上报，数值和埋点不影响状态语义。
 4. 上下游：上游是 db/redis/向量库/agent-core 的客户端，下游是降级模块的健康判定。
*/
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
/*
[CH24][跳过] 此处到统计结构定义之前是默认参数与配置读取，纯数值，阅读时直接跳过。
 1. 只有一处要记：默认值只是兜底，真实部署走 config.go 里的环境变量，五类依赖各有各的阈值。
 2. 跳过它不影响理解状态机。
*/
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
/*
[CH24][★核心] 所有受保护的调用都从这里过：先问放不放行，再执行，最后无论成败都回报一次结果。
 1. 放行判断与结果回报是两个独立步骤，中间隔着真正的业务调用；因此熔断器统计的是「调用结果」，不是「调用耗时」——慢但成功的请求不会让它打开。
 2. panic 也会被记成一次失败再原样抛出，避免一个崩溃的调用被当成成功，让熔断器永远不跳。
 3. 状态归属：计数在进程内存，每个副本一份；A 副本熔断不影响 B 副本，所以整体可用性取决于负载均衡，而不是这个开关。
*/
func (cb *CircuitBreaker) Execute(ctx context.Context, fn func() error) error {
	generation, err := cb.beforeRequest()
	if err != nil {
		return err
	}

	defer func() {
		if r := recover(); r != nil {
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
/*
[CH24][★核心] 状态推进不是靠后台定时器，而是靠「下一次请求进来时顺手结算」。
 1. closed 下如果计数窗口过期，就开新一代把失败数清零；open 下如果等待时间到了，就转 half-open。没有请求进来，状态就停在原地不动。
 2. 这样做的收益是没有额外 goroutine，也不需要时钟精度；代价是恢复时机取决于流量——冷清的服务可能长时间停在 open。
 3. 状态归属：全部在进程内存，重启即回 closed；这对「重启后立刻恢复」是好事，对「重启后立刻被压垮」是风险。
*/
func (cb *CircuitBreaker) currentState(now time.Time) (State, uint64) {
	switch cb.state {
	case StateClosed:
		if !cb.expiry.IsZero() && cb.expiry.Before(now) {
			cb.toNewGeneration(now)
		}
	case StateOpen:
		if cb.expiry.Before(now) {
			cb.setState(StateHalfOpen, now)
		}
	}
	return cb.state, cb.generation
}

// onSuccess handles successful request
// onSuccess 处理成功的 request
/*
[CH24][★核心] 恢复不是「时间到了就关」，而是「半开期连续成功够次数才关」。
 1. 半开期只放少量请求进去，成功一次记一次连续成功，达标才切回 closed 并清零计数。
 2. 这样做的原因：直接关闭会把积压流量一次性放给尚未恢复的上游，二次打垮它；用少量探测确认再放量，恢复是渐进的。
 3. 代价：恢复期间超出探测名额的请求会拿到 too many requests，对调用方表现为一小段随机失败——这是有意的保护，不是缺陷。
*/
func (cb *CircuitBreaker) onSuccess(state State, now time.Time) {
	switch state {
	case StateClosed:
		cb.counts.TotalSuccesses++
		cb.counts.ConsecutiveFailures = 0
	case StateHalfOpen:
		cb.counts.TotalSuccesses++
		cb.counts.ConsecutiveSuccesses++
		if cb.counts.ConsecutiveSuccesses >= cb.config.SuccessThreshold {
			cb.setState(StateClosed, now)
		}
	}
}

// onFailure handles failed request
// onFailure 处理失败的 request
/*
[CH24][★核心] 跳闸的条件是「连续」失败数达到阈值，任何一次成功都会把连续计数清零。
 1. 用连续而不是累计，是为了让偶发失败不叠加成跳闸；一个错误率很低的服务不该因为一天里的零散超时被熔断。
 2. half-open 下只要失败一次就立刻回 open，不给第二次机会——半开期本来就是试探，失败说明上游还没好。
 3. 阈值来自环境变量（Redis 默认 3 次、DB 默认 5 次），也就是说同一次故障里不同依赖几乎不会同时跳闸，这会影响降级等级的判定。
*/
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
/*
[CH24][!避坑] 每次状态切换都推进一个代际号，迟到回来的旧请求结果会被直接丢弃。
 1. 没有这个判断会怎样：open 之前发出去的慢请求在 half-open 阶段返回失败，把刚恢复的熔断器又打回 open，形成永远好不了的抖动。
 2. 这里的做法是结果回报前先比对代际，不一致就不记账；同时把计数整体清零，新状态从零开始。
 3. 避开的是**旧结果污染新状态**，这是手写熔断器最容易漏的一行；代价是切换瞬间的少量请求不计入统计。
*/
func (cb *CircuitBreaker) toNewGeneration(now time.Time) {
	cb.generation++
	cb.counts = Counts{}

	var zero time.Time
	switch cb.state {
	case StateClosed:
		if cb.config.Interval == 0 {
			cb.expiry = zero
		} else {
			cb.expiry = now.Add(cb.config.Interval)
		}
	case StateOpen:
		cb.expiry = now.Add(cb.config.Timeout)
	default: // StateHalfOpen 注：即 StateHalfOpen 状态
		cb.expiry = zero
	}
}
