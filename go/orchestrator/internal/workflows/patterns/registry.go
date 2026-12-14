package patterns

import (
	"fmt"
	"sync"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"go.temporal.io/sdk/workflow"
)

// PatternType represents the type of multi-agent pattern
// PatternType 表示 multi-agent pattern 的类型
type PatternType string

const (
	PatternReflection     PatternType = "reflection"
	PatternReact          PatternType = "react"
	PatternChainOfThought PatternType = "chain_of_thought"
	PatternDebate         PatternType = "debate"
	PatternTreeOfThoughts PatternType = "tree_of_thoughts"
	PatternEnsemble       PatternType = "ensemble"
)

// PatternCapability describes what a pattern can do
// PatternCapability 描述某个 pattern 能做什么
type PatternCapability string

const (
	CapabilityIterativeImprovement PatternCapability = "iterative_improvement"
	CapabilityStepByStep           PatternCapability = "step_by_step"
	CapabilityMultiPerspective     PatternCapability = "multi_perspective"
	CapabilityConflictResolution   PatternCapability = "conflict_resolution"
	CapabilityExploration          PatternCapability = "exploration"
	CapabilityConsensusBuilding    PatternCapability = "consensus_building"
)

// Pattern defines the interface for all multi-agent patterns
// Pattern 定义所有 multi-agent pattern 的接口
type Pattern interface {
	// Execute runs the pattern with given context and configuration
	// Execute 按给定的 context 与配置运行该 pattern
	Execute(ctx workflow.Context, input PatternInput) (*PatternResult, error)

	// GetType returns the pattern type
	// GetType 返回 pattern 类型
	GetType() PatternType

	// GetCapabilities returns what this pattern can do
	// GetCapabilities 返回该 pattern 具备的能力
	GetCapabilities() []PatternCapability

	// EstimateTokens estimates token usage for this pattern
	// EstimateTokens 估算该 pattern 的 token 用量
	EstimateTokens(input PatternInput) int
}

// PatternInput provides input to a pattern
// PatternInput 为 pattern 提供输入
type PatternInput struct {
	Query     string
	Context   map[string]any
	History   []string
	SessionID string
	UserID    string
	Config    any // Pattern-specific config 注：pattern 专属配置
	BudgetMax int
	ModelTier string
}

// PatternResult contains the output from a pattern
// PatternResult 承载 pattern 的输出
type PatternResult struct {
	Result       string
	TokensUsed   int
	Confidence   float64
	Metadata     map[string]any
	AgentResults []activities.AgentExecutionResult
}

// PatternRegistry manages available patterns
// PatternRegistry 管理可用的 pattern
type PatternRegistry struct {
	mu       sync.RWMutex
	patterns map[PatternType]Pattern

	// Pattern selection strategy
	// pattern 选择策略
	selector PatternSelector
}

// PatternSelector decides which pattern to use
// PatternSelector 决定使用哪个 pattern
type PatternSelector interface {
	SelectPattern(query string, context map[string]any, available []Pattern) (Pattern, error)
}

// DefaultPatternSelector selects patterns based on task characteristics
// DefaultPatternSelector 依据 task 特征选择 pattern
type DefaultPatternSelector struct{}

// SelectPattern chooses the best pattern for a task
// SelectPattern 为 task 选出最合适的 pattern
func (s *DefaultPatternSelector) SelectPattern(query string, context map[string]any, available []Pattern) (Pattern, error) {
	// Simple heuristic-based selection
	// 目前只认 context["pattern"] 显式提示，否则退回第一个注册的 pattern，没有按 task 特征真正打分。
	// Could be enhanced with ML-based selection
	// 后续可用基于 ML 的选择来增强

	// Check for explicit pattern hint
	// 检查是否显式给出了 pattern 提示
	if patternHint, ok := context["pattern"].(string); ok {
		for _, p := range available {
			if string(p.GetType()) == patternHint {
				// [SG2:go6.reg.selector-exact-hint] 选型只有两条路：context["pattern"] 和某个 GetType() 全等就取它，否则返回 available[0]；长度、工具、预算都不参与打分。
				// 匹配是全等：写 cot 或 chain-of-thought 都会落进默认分支，而默认分支不报错、不记日志、不返回「没找到」。
				// 默认取 List() 的第 0 个，List 遍历 map，顺序每次不同，接进 workflow 后重放会选到与首次不同的实现。
				// [SG2:go6.reg.file-name-to-impl] 这个文件把 pattern 名字映射到实现，并在首次取用时注册五个内置包装器；它不含推理逻辑，也不按任务特征选型，把它当成「智能路由」会高估这层的作用。
				// 只有模板路径按 strategy 字符串查表，策略 workflow 直接调函数；表里没有 ensemble，写了 strategy: ensemble 的模板会在取用时硬失败。
				// 选择器（SelectPattern / SelectForTask）全仓没有调用点，所以「默认 pattern」这条规则在线上不存在，只有显式名字生效。
				// [SG2:go6.reg.name-is-wire-contract] 这个常量是模板 YAML 里 strategy 的唯一契约：注册表按字符串全等查，写成 TreeOfThoughts 或带空格都查不到。
				// 查不到不是退回默认，而是整个节点硬失败（pattern %s not registered）；ensemble 有常量但从未注册，写它必然报这一条。
				// 注册只在首次 GetRegistry 时跑一次（sync.Once）；改名不同步改 YAML 不会编译报错，只在运行时炸。
				return p, nil
			}
		}
	}

	// Default to first available pattern
	// 默认取第一个可用的 pattern
	if len(available) > 0 {
		// [SG2:go6.reg.selectfortask-dead] SelectForTask 全仓没有调用点：模板路径走 Get(strategy)，所以「不传 pattern 就自动选 reflection」在线上从未发生。
		// 默认 reflection 只存在于注册顺序里，而默认分支取的是 List()[0]；把它当线上默认策略，会把调用量与成本算到一条不存在的路径上。
		// 这段代码唯一的读者是下一个接注册表的人：接上它等于同时接上 map 顺序的不确定性。
		return available[0], nil
	}

	return nil, fmt.Errorf("no suitable pattern found")
}

var (
	globalRegistry *PatternRegistry
	registryOnce   sync.Once
)

// GetRegistry returns the global pattern registry
// GetRegistry 返回全局 pattern registry
func GetRegistry() *PatternRegistry {
	registryOnce.Do(func() {
		globalRegistry = &PatternRegistry{
			patterns: make(map[PatternType]Pattern),
			selector: &DefaultPatternSelector{},
		}
		// Register default patterns
		// 注册内置 pattern
		registerDefaultPatterns()
	})
	return globalRegistry
}

// Register adds a pattern to the registry
// Register 向 registry 添加 pattern
func (r *PatternRegistry) Register(pattern Pattern) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if pattern == nil {
		return fmt.Errorf("cannot register nil pattern")
	}

	r.patterns[pattern.GetType()] = pattern
	return nil
}

// Get retrieves a pattern by type
// Get 按类型取出 pattern
func (r *PatternRegistry) Get(patternType PatternType) (Pattern, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// [SG2:go6.reg.get-no-fallback] Get 只有一次读锁加 map 查表，没有默认值也没有备选：ok 为 false 时调用方必须自己转成错误。
	// 唯一消费者把 !ok 变成硬失败，所以拼错 strategy 不会静默换成别的 pattern；Register 同名覆盖也不报错，后注册的赢。
	pattern, ok := r.patterns[patternType]
	return pattern, ok
}

// List returns all registered patterns
// List 返回所有已注册的 pattern
func (r *PatternRegistry) List() []Pattern {
	r.mu.RLock()
	defer r.mu.RUnlock()

	patterns := make([]Pattern, 0, len(r.patterns))
	for _, p := range r.patterns {
		patterns = append(patterns, p)
	}
	return patterns
}

// SelectForTask chooses the best pattern for a given task
// SelectForTask 为给定 task 选出最合适的 pattern
func (r *PatternRegistry) SelectForTask(query string, context map[string]any) (Pattern, error) {
	// [SG2:go6.reg.list-map-order] List 把 map 摊成切片，Go 的 map 迭代顺序不保证，所以两次调用的返回顺序可能不同。
	// 今天没有生产后果：唯一的消费者是没人调用的 SelectForTask；一旦接进 workflow，available[0] 会让同一份历史重放出不同 pattern。
	// 返回的是新切片，调用方改它不会动到注册表；要确定性只需在 return 前按 GetType 排序。
	// [SG2:go6.reg.selectfortask-passthrough] SelectForTask 只是 List() 加 selector.SelectPattern 的转发，自己不读 query、不读预算、不校验 context 内容。
	// 它没有调用点，因此这段转发与上面的选择器一起是死代码；对外真正被用的是 GetRegistry 与 Get。
	// 接上它也不会返回「没有合适项」：空表才报 no patterns registered，非空则永远给出一个 pattern。
	available := r.List()
	if len(available) == 0 {
		return nil, fmt.Errorf("no patterns registered")
	}

	return r.selector.SelectPattern(query, context, available)
}

// SetSelector updates the pattern selection strategy
// SetSelector 更新 pattern 选择策略
func (r *PatternRegistry) SetSelector(selector PatternSelector) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.selector = selector
}

// registerDefaultPatterns registers built-in patterns
// registerDefaultPatterns 注册内置 pattern
func registerDefaultPatterns() {
	// Register existing patterns
	// These will be implemented as Pattern interface wrappers
	// around existing implementations
	// 内置 pattern 都是既有实现的薄适配层，注册顺序决定默认选择结果。
	// [SG2:go6.reg.registration-order-myth] 注册顺序只决定 map 里有哪些键，决定不了 List 的顺序：reflection 写在第一行，默认分支拿的却是 List()[0]。
	// 所以「第一个注册的 pattern 就是默认 pattern」不成立；默认值取决于运行时 map 遍历，全局单例只在进程内初始化一次。
	// 这条路径没有调用者，重放不确定性是潜在风险而非线上故障；要确定的默认值，得排序或改成按名字取。
	_ = globalRegistry.Register(reflectionPattern{})
	// [SG2:go6.reg.reflection-degrade-3000] reflection 的阈值是 3000 token、链上下一档是 react：节点预算低于 3000 时会被换成 react 执行，不报错也不跳过。
	// 只在 node.BudgetMax>0 时发生；降级后 nodeContext 多出 template_strategy_degraded_from/to 两个键，模板可据此分支。
	// 阈值能被 context["pattern_degradation_thresholds"] 覆盖，但只认表里已有的键；改成 0 等于对该 pattern 关掉降级。
	_ = globalRegistry.Register(reactPattern{})
	_ = globalRegistry.Register(chainOfThoughtPattern{})
	_ = globalRegistry.Register(debatePattern{})
	// [SG2:go6.reg.tot-wrapper-registered] 注册进表的是 treeOfThoughtsPattern 包装器，不是 TreeOfThoughts 本身：它把 PatternInput 翻成树配置，再把结果翻回 PatternResult。
	// 注册顺序在这里没有语义，只影响 List 的候选集合；包装器的 Config 断言失败就用默认 3/3，模板 metadata 里的参数传不进来。
	// Register 的返回值被丢弃，注册出错不会让启动失败，只会在取用时表现为 pattern 未注册。
	_ = globalRegistry.Register(treeOfThoughtsPattern{})
}
