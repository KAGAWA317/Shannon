/*
[CH12][导读] 注册表把 pattern 名字映射到实现，五个内置 pattern 在这里登记，选择规则只有两条：请求里显式点名，或者取列表第一个。
 1. 角色：供 templates 的 cognitive 节点按 strategy 取用，executeCognitiveTemplateNode 是唯一消费者。
 2. 必看：registerDefaultPatterns 的注册顺序（reflection 排在最前）、SelectPattern 的兜底分支、List 里的 map 遍历。
 3. 可跳过：Get 与 Register 的读写锁、PatternInput 与 PatternResult 的字段、能力常量，它们都是为「将来多 pattern 编排」留的壳。
 4. 上下游：上游 template_workflow 的节点执行 → 本文件 → 下游 wrappers.go 的 chainOfThoughtPattern.Execute。
*/
/*
[CH11][导读] 这个文件定义 PatternType 常量与全局注册表；对本章而言它只有一个作用：把 reflection 注册成第一个 pattern。
 1. 角色：pattern 的查表与默认选择；Get 按字符串取实现，SelectForTask 按 context 里的 pattern 提示选择。
 2. 必看：registerDefaultPatterns 的注册顺序、SelectPattern 的「返回 available[0]」、以及 degradeChain 里 reflection 的下一档是 react。
 3. 可跳过：PatternRegistry 的 mutex 与 Register/List 样板，没有业务语义。
 4. 上下游：上游 workflows/template_workflow.go 的 executeCognitiveTemplateNode（registry.Get(appliedStrategy)）→ 本文件 → 下游 patterns/wrappers.go 的 reflectionPattern。
*/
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
	/*
		[CH17][导读] 对本章而言这个文件只有两件事：给 ToT 一个名字常量，并在启动时把包装器注册进去。
		 1. 角色：名字到实现的查表。策略路径不查表（直接调用函数），只有模板节点按 strategy 字符串查。
		 2. 必看：常量值必须与模板 YAML 里写的 strategy 完全一致、注册发生在全局单例初始化时、查不到就报错而不是退回默认。
		 3. 可跳过：读写锁、List 的 map 遍历、选择器的启发式，那些是别的章节的话题。
		 4. 上下游：上游模板引擎按节点 strategy 取实现 → 本文件 → 下游 wrappers.go 的 treeOfThoughtsPattern.Execute。
	*/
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
	/*
		[CH12][★核心] 选型不按任务特征打分：只有当上下文里的 pattern 键精确等于某个 pattern 名时才走显式指定，否则直接返回列表第一个。
		 1. 注释里写着「后续可用基于 ML 的选择来增强」，这是实话——当前没有任何查询长度、工具需求或预算参与决策。
		 2. 显式指定也只匹配类型名，写成缩写或带连字符的写法都落进兜底分支，而兜底分支不会报错。
		 3. 兜底结果取决于 List 的返回顺序，而 List 是遍历 map 拼出来的，顺序每次不同。
		 4. 这条路径今天在生产上走不到（没有调用者），但只要有人把它接进 workflow，重放就会拿到与首次不同的 pattern。
	*/
	if patternHint, ok := context["pattern"].(string); ok {
		for _, p := range available {
			if string(p.GetType()) == patternHint {
				return p, nil
			}
		}
	}

	// Default to first available pattern
	// 默认取第一个可用的 pattern
	/*
		[CH11][!坑点] SelectForTask 全仓没有调用点：这套「按 context 提示挑 pattern」的默认选择逻辑是死代码，五个 strategy 根本不经过注册表，只有 template_workflow 用 registry.Get(strategy 名)。
		 1. 触发条件：任何人以为「不传 pattern 就会自动选 reflection」——实际不会，因为没有任何请求路径调用 SelectForTask。
		 2. 静默后果：读代码时会把「默认 reflection」当成线上行为，写进文档与容量估算；实际线上只有 templates 里显式写了 strategy: reflection 的节点才会走。
		 3. 业界做法：注册表这类扩展点要么接进主链路并加一条「未知策略」的兜底日志，要么直接删掉；留着不接线比没有更容易误导。
		 4. 生产规避：以 template 配置为准做 LLM 调用量评估，不要按默认策略估算。
	*/
	if len(available) > 0 {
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

	/*
		[CH12][跳过] 这一段（Get 的读锁与存在性判定）只是注册表的读外壳，阅读时可直接跳过——就是 map 加读写锁，没有业务判定。
		 1. 跳过范围只到 Get 结束：紧接着的 List 会遍历 map，正是下一节要讲的顺序问题，别一起略过。
		 2. 结论：拿到 ok 为假时要立刻返回「pattern 未注册」，不要退回默认实现，否则拼错名字会变成换一个 pattern 跑。
	*/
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
		/*
			[CH12][!坑点] List 把 map 摊成切片，顺序不确定；而选择器把「第一个」当默认值，等于把随机结果当默认策略。
			 1. 触发条件：任何走 SelectPattern 且上下文里没写 pattern 的调用方；同一个 workflow 重放时这段代码会重新执行。
			 2. 静默后果：同一份事件历史重放出不同 pattern，活动调用序列与历史不匹配，Temporal 报不确定性错误，而错误信息指向 activity，不指向这里。
			 3. 业界标准：workflow 内的选择必须确定——按名字排序、按注册顺序、或完全由输入决定；选择逻辑一旦依赖 map 迭代顺序，重放就不再可复现。
			 4. 生产规避：List 返回前按类型名排序，或删掉选择器只保留按名取用；templates 路径本来就已经是按名取。
		*/
		patterns = append(patterns, p)
	}
	return patterns
}

// SelectForTask chooses the best pattern for a given task
// SelectForTask 为给定 task 选出最合适的 pattern
/*
[CH12][→下一站] 注册表本身不含推理逻辑，它只把名字翻译成实现；真正决定 CoT 参数的是调用方传进来的配置。
 1. 关键事实：同一个 chainOfThoughtPattern 拿到的配置有两种形状（map 与结构体），参数完整度完全不同，而代码只认后者。
 2. 下一站：go/orchestrator/internal/workflows/strategies/scientific.go :: ScientificWorkflow | 跨边界字段变化：TaskInput.Query -> hypothesisQuery，CoT 的输入已被改写成「生成恰好 N 个假设…」的句子。
*/
func (r *PatternRegistry) SelectForTask(query string, context map[string]any) (Pattern, error) {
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
	/*
		[CH11][★核心] reflection 是第一个被注册的 pattern，但 SelectPattern 拿不到显式提示时返回的是 List()[0]，而 List() 遍历 map——「第一个注册」不等于「第一个返回」，默认策略并不固定是 reflection。
		 1. 机制：List() 从一个 map 里取全部实现，Go 的 map 迭代顺序不保证，所以 available[0] 是随机的；注册顺序只决定 map 里有哪些键，决定不了切片顺序。registerDefaultPatterns 第一行是 reflection，但这不构成「默认 reflection」。
		 2. 关键后果：任何不带 context["pattern"] 的调用会随机选中一个 pattern，同一份历史重放可能选到不同实现；这个「默认值」不是设计出来的，是 map 遍历顺序的副产品。
		 3. 为什么危险：默认策略应当既确定又便宜；把选择权交给 map 顺序，等于让重放结果取决于运行时，而把一个会再调一次 LLM 的策略放进候选池，只是顺带的风险。
		 4. 状态落点：全局单例（sync.Once），进程内只初始化一次；但每次 List() 的顺序都可能不同，与配置无关。
	*/
	_ = globalRegistry.Register(reflectionPattern{})
	/*
		[CH11][→下一站] degrade 表里 reflection 的下一档是 react、阈值 3000：预算低于 3000 tokens 时，一个 reflection 节点会被静默换成 react 节点，而不是报错。
		 1. 注意阈值单位是 token，且只在 node.BudgetMax>0 时生效；降级后 nodeContext 会被塞进 template_strategy_degraded_from/to 两个键。
		 2. 下一站：go/orchestrator/internal/workflows/strategies/dag.go :: reflection gate | 跨边界字段变化：features.yaml 的 workflows.reflection.* -> activities.WorkflowConfig 结构体 -> ReflectionConfig。
	*/
	_ = globalRegistry.Register(reactPattern{})
	_ = globalRegistry.Register(chainOfThoughtPattern{})
	_ = globalRegistry.Register(debatePattern{})
	/*
		[CH17][→下一站] 这是五个内置 pattern 里最后一个被注册的，注册顺序不影响取用，只决定 List 的候选集合。
		 1. 注册进来的是包装器而不是 TreeOfThoughts 本身：包装器负责把模板节点给的通用输入翻译成树配置，再翻译回通用结果。
		 2. 下一站：go/orchestrator/internal/workflows/patterns/wrappers.go :: treeOfThoughtsPattern.Execute | 跨边界字段变化：PatternInput{Query,Config any,BudgetMax} -> TreeOfThoughtsConfig（断言失败就静默用默认 3/3）-> PatternResult{BestSolution,TokensUsed,Confidence}。
	*/
	_ = globalRegistry.Register(treeOfThoughtsPattern{})
}
