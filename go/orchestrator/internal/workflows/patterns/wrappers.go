/*
[CH12][导读] 五个 pattern 的薄适配层，CoT 那一个只有十几行：补默认值、调一次实现、把结果压成注册表要的形状。
 1. 角色：让 ChainOfThought 这种普通函数能被注册表按名字取用；它不做业务判断，唯一有分量的是默认值与那次类型断言。
 2. 必看：chainOfThoughtPattern.Execute 的三行默认值、input.Config 的类型断言、以及 PatternResult 丢掉步骤切片的那一行。
 3. 可跳过：其余四个 wrapper 与 EstimateTokens 的经验值，它们只是同一形状的复制。
 4. 上下游：上游 template_workflow.go 的 executeCognitiveTemplateNode（传 map 而非结构体）→ 本文件 → 下游 chain_of_thought.go。
*/
/*
[CH11][导读] 这个文件是 reflection 的「Pattern 适配层」：把 ReflectOnResult 包装成统一的 Pattern 接口，供模板引擎按 strategy 名查表调用。
 1. 角色：reflectionPattern 类型加一个 Execute 方法（初始 agent 调用、预算记账、调 ReflectOnResult 三块）；真正的反思逻辑一行都不在这里。
 2. 必看：Execute 里「先跑一次普通 agent 再反思」的两段式、rcfg 的默认值（MaxRetries=1）、以及 type assert 失败时的行为。
 3. 可跳过：BudgetMax 分支里的 budget 双记账（从预算活动分支到 rcfg 构建之前），那是计费去重，不是反思语义。
 4. 上下游：上游 workflows/template_workflow.go 的 executeCognitiveTemplateNode 按 strategy 取 pattern → 本文件 → 下游 patterns/reflection.go。
*/
package patterns

import (
	"strings"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	imodels "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/models"
	pricing "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	wopts "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
	"go.temporal.io/sdk/workflow"
)

// reactPattern wraps ReactLoop to satisfy the Pattern interface
// reactPattern 包装 ReactLoop 以适配 Pattern 接口
type reactPattern struct{}

func (reactPattern) GetType() PatternType { return PatternReact }

func (reactPattern) GetCapabilities() []PatternCapability {
	return []PatternCapability{CapabilityExploration, CapabilityStepByStep}
}

func (reactPattern) EstimateTokens(input PatternInput) int {
	// Simple heuristic: base per-iteration budget
	// 未指定 budget 时给固定经验值，仅用于选择 pattern 前的粗算，不是真实开销。
	if input.BudgetMax > 0 {
		return input.BudgetMax
	}
	return 2000
}

func (reactPattern) Execute(ctx workflow.Context, input PatternInput) (*PatternResult, error) {
	// Config from input.Config when provided
	// 若提供 input.Config 则使用其配置
	cfg := ReactConfig{MaxIterations: 8, MinIterations: 1, ObservationWindow: 3, MaxObservations: 100, MaxThoughts: 50, MaxActions: 50}
	if v, ok := input.Config.(ReactConfig); ok {
		cfg = v
	}

	opts := Options{
		BudgetAgentMax: input.BudgetMax,
		SessionID:      input.SessionID,
		UserID:         input.UserID,
		ModelTier:      input.ModelTier,
		Context:        input.Context,
	}

	res, err := ReactLoop(ctx, input.Query, input.Context, input.SessionID, input.History, cfg, opts)
	if err != nil {
		return nil, err
	}
	return &PatternResult{Result: res.FinalResult, TokensUsed: res.TotalTokens, Confidence: 0.6, Metadata: map[string]any{"iterations": res.Iterations}}, nil
}

// chainOfThoughtPattern wraps ChainOfThought
// chainOfThoughtPattern 包装 ChainOfThought
type chainOfThoughtPattern struct{}

func (chainOfThoughtPattern) GetType() PatternType { return PatternChainOfThought }

func (chainOfThoughtPattern) GetCapabilities() []PatternCapability {
	return []PatternCapability{CapabilityStepByStep}
}

/*
[CH12][跳过] 此处到 func (chainOfThoughtPattern) Execute 为选型前的粗算逻辑，阅读时直接跳过——它返回的是固定经验值，不是真实开销。
 1. 有预算就原样返回预算，没有就返回 1500；全仓没有任何分支消费这个返回值做熔断或拒绝。
 2. 结论：它存在的意义是满足接口形状，改它不会改变任何一次调用的成本。
*/
func (chainOfThoughtPattern) EstimateTokens(input PatternInput) int {
	if input.BudgetMax > 0 {
		return input.BudgetMax
	}
	return 1500
}

func (chainOfThoughtPattern) Execute(ctx workflow.Context, input PatternInput) (*PatternResult, error) {
	/*
		[CH12][★核心] 模板路径上 CoT 的全部行为由这三行默认值决定：MaxSteps 记 5、不要求解释、不在结果里展示中间步骤。
		 1. 这三个默认值只在调用方传进来的配置无法被识别时才生效，而 templates 路径传的正是无法识别的形状，所以它就是生产实际值。
		 2. MaxSteps 不是步数上限：它只用来给切片预分配容量，解析器该收多少还收多少——真正限流的只有兜底分支里那条「最多 5 段」。
		 3. 不要求解释意味着那条「置信度低于 0.7 就重问一次」的保险丝永远不通电，低质量推理不会触发第二次调用。
		 4. 不展示中间步骤只影响 FinalAnswer 的拼装（不再把推理过程拼进答案正文），跟流式事件无关——流式发什么由 agent 侧决定。
	*/
	cfg := ChainOfThoughtConfig{MaxSteps: 5, RequireExplanation: false, ShowIntermediateSteps: false}
	/*
		[CH12][!坑点] 配置的类型断言写成具体结构体，而模板路径传进来的是 map，断言必然失败，整套默认值静默生效。
		 1. 触发条件：任何在模板 YAML 的节点 metadata 里写 max_steps 或 require_explanation 的用法，template_workflow.go 把 metadata 原样拷进 PatternInput.Config。
		 2. 静默后果：步数恒为 5、解释开关恒为关、展示开关恒为关，配置写了等于没写，既没有日志也没有事件说明被忽略。
		 3. 业界标准：跨层传配置要么用强类型契约，要么显式声明可接受的键并逐项校验；用 any 加具体类型断言是唯一一种永远不报错地失败的写法。
		 4. 生产规避：断言失败后再试一次 map 解析，或改成显式 schema 校验，失败时打 Warn 并列出被忽略的键。
	*/
	if v, ok := input.Config.(ChainOfThoughtConfig); ok {
		cfg = v
	}

	opts := Options{BudgetAgentMax: input.BudgetMax, SessionID: input.SessionID, UserID: input.UserID, ModelTier: input.ModelTier, Context: input.Context}
	res, err := ChainOfThought(ctx, input.Query, input.Context, input.SessionID, input.History, cfg, opts)
	if err != nil {
		return nil, err
	}
	/*
		[CH12][→下一站] 返回时只留答案、token 总量、置信度三个字段，推理步骤在这里被丢掉，中间过程到这一层就不可见。
		 1. 这一步决定了模板节点的输出形态：节点只拿到最终答案，步骤既不进元数据也不进事件流，前端无从展示。
		 2. 下一站：go/orchestrator/internal/workflows/template_workflow.go :: executeCognitiveTemplateNode | 跨边界字段变化：PatternResult{Result,TokensUsed,Confidence} -> TemplateNodeResult{Result,Tokens}；注意置信度在这一跳被丢弃，而 SelectForTask 全仓没有调用点，不是这条链的下一站。
	*/
	return &PatternResult{Result: res.FinalAnswer, TokensUsed: res.TotalTokens, Confidence: res.Confidence}, nil
}

// debatePattern wraps Debate
// debatePattern 包装 Debate
/*
[CH18][导读] 这是辩论模式在模板体系里的适配层：把统一的 pattern 输入翻译成辩论配置，再把辩论结果压回统一输出。
 1. 角色：让模板节点可以通过策略名字选到辩论；真正的辩论逻辑一行都不在这里。
 2. 必看：执行函数里那行默认配置、类型断言失败时的行为、以及返回时被丢掉的字段。
 3. 可跳过：能力声明与估算函数，它们只用于选型前的粗算与展示。
 4. 上下游：上游模板工作流按名字从注册表取到本适配器（注册发生在同目录的注册表文件里）→ 本文件 → 下游 debate.go。
*/
type debatePattern struct{}

func (debatePattern) GetType() PatternType { return PatternDebate }

func (debatePattern) GetCapabilities() []PatternCapability {
	return []PatternCapability{CapabilityMultiPerspective, CapabilityConsensusBuilding, CapabilityConflictResolution}
}

/*
[CH18][跳过] 这个函数返回的是选型前的粗算值：有预算就原样返回，没有就给四千，全仓没有任何分支拿它做拒绝或熔断。
 1. 它存在的意义是满足接口形状；改它不会改变任何一次调用的真实成本。
 2. 结论：真正的预算约束在辩论内部的除法分摊与预算活动里，不在这里。
*/
func (debatePattern) EstimateTokens(input PatternInput) int {
	if input.BudgetMax > 0 {
		return input.BudgetMax
	}
	return 4000
}

/*
[CH18][★核心] 适配层做了一次有损转换：辩论结果里的共识标志、票数、轮数、每个辩手的立场，全被压成一个字符串加一个写死的置信度。
 1. 也就是说走模板路径时，上层永远看不到「有没有达成共识」——这个信息在辩论内部是核心产出，出了这层就消失，模板无法据此分支。
 2. 置信度固定零点六，与辩论内部算出来的任何分数无关；模板若拿它做阈值判断，判断的是常量。
 3. 收益是接口统一：模板引擎不需要知道每种 pattern 的结果形状；代价是每种 pattern 的独有信号都在这一层被抹平。
*/
func (debatePattern) Execute(ctx workflow.Context, input PatternInput) (*PatternResult, error) {
	cfg := DebateConfig{NumDebaters: 3, MaxRounds: 3}
	if v, ok := input.Config.(DebateConfig); ok {
		cfg = v
	}

	opts := Options{BudgetAgentMax: input.BudgetMax, SessionID: input.SessionID, UserID: input.UserID, ModelTier: input.ModelTier, Context: input.Context}
	/*
		[CH18][→下一站] 这一行是模板路径进入辩论的唯一入口：把统一输入拆成辩论要的几件东西——问题、上下文、会话、历史、配置、选项、预算。
		 1. 注意配置在这一跳已经定死：模板里写的辩论参数到不了这里（类型断言认的是结构体，模板给的是映射表），所以模板路径永远是三人三轮。
		 2. 下一站：go/orchestrator/internal/workflows/patterns/debate.go :: Debate | 跨边界字段变化：统一的 pattern 输入（问题、上下文、历史、预算、模型档位）→ 辩论配置（人数、轮数、视角）加选项（预算、用户、档位）。
	*/
	res, err := Debate(ctx, input.Query, input.Context, input.SessionID, input.History, cfg, opts)
	if err != nil {
		return nil, err
	}
	return &PatternResult{Result: res.FinalPosition, TokensUsed: res.TotalTokens, Confidence: 0.6}, nil
}

// treeOfThoughtsPattern wraps TreeOfThoughts
// treeOfThoughtsPattern 包装 TreeOfThoughts
type treeOfThoughtsPattern struct{}

func (treeOfThoughtsPattern) GetType() PatternType { return PatternTreeOfThoughts }

func (treeOfThoughtsPattern) GetCapabilities() []PatternCapability {
	return []PatternCapability{CapabilityExploration}
}

func (treeOfThoughtsPattern) EstimateTokens(input PatternInput) int {
	if input.BudgetMax > 0 {
		return input.BudgetMax
	}
	return 5000
}

func (treeOfThoughtsPattern) Execute(ctx workflow.Context, input PatternInput) (*PatternResult, error) {
	cfg := TreeOfThoughtsConfig{MaxDepth: 3, BranchingFactor: 3}
	if v, ok := input.Config.(TreeOfThoughtsConfig); ok {
		cfg = v
	}

	opts := Options{BudgetAgentMax: input.BudgetMax, SessionID: input.SessionID, UserID: input.UserID, ModelTier: input.ModelTier, Context: input.Context}
	res, err := TreeOfThoughts(ctx, input.Query, input.Context, input.SessionID, input.History, cfg, opts)
	if err != nil {
		return nil, err
	}
	return &PatternResult{Result: res.BestSolution, TokensUsed: res.TotalTokens, Confidence: res.Confidence}, nil
}

// reflectionPattern wraps a single-pass answer and optional reflection improvement
// reflectionPattern 包装单轮回答，并可选做 reflection 改进
type reflectionPattern struct{}

func (reflectionPattern) GetType() PatternType { return PatternReflection }

func (reflectionPattern) GetCapabilities() []PatternCapability {
	return []PatternCapability{CapabilityIterativeImprovement}
}

func (reflectionPattern) EstimateTokens(input PatternInput) int {
	if input.BudgetMax > 0 {
		return input.BudgetMax
	}
	return 2000
}

/*
[CH11][★核心] 模板路径下的反思是「先自己答一遍，再反思自己」：Execute 先调一次 ExecuteAgent 拿 initial，再把这份结果当 agentResults 传进 ReflectOnResult。
 1. 机制：只有一份 agent 结果，AgentID 固定成 reflection-initial；也就是说反思的输入是一份自己刚生成的答案，不是多 agent 的汇总。
 2. 跨层变形：AgentExecutionResult{Response,TokensUsed,...} -> ReflectOnResult 的 agentResults 参数 -> 重写时又作为 SynthesisInput.AgentResults 序列化进 Temporal payload；同一份文本在三个结构里各存一次。
 3. 返回：PatternResult 的 Result 是重写后的文本，Confidence 直接等于评估器分数，没有和其它信号融合；Metadata 为空。
 4. 状态落点：无持久化，模板引擎拿到 PatternResult 后自行决定写哪里。
*/
func (reflectionPattern) Execute(ctx workflow.Context, input PatternInput) (*PatternResult, error) {
	// Get initial result via a single agent call
	// 通过一次 agent 调用得到初始结果
	var initial activities.AgentExecutionResult
	/*
		[CH11][跳过] 此处到 `rcfg := ReflectionConfig{` 之前是初始 agent 调用的两条分支与 token 记账去重，属于计费非主线逻辑，阅读时直接跳过。
		 1. 它做的事：BudgetMax>0 时走 ExecuteAgentWithBudgetActivity（预算 activity 内部已记账），否则走普通 ExecuteAgent 再手工 RecordTokenUsageActivity，避免重复计数。
		 2. 唯一值得记的边界：非 budget 路径在输入输出都是 0 时按 6:4 反推输入输出 token，这个比例是拍的，不是 provider 真实值。
		 3. 跳过它不影响理解反思：预算分支只改「谁记这笔账」，不改答案。
	*/
	if input.BudgetMax > 0 {
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if input.Context != nil {
			if p, ok := input.Context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		err := workflow.ExecuteActivity(ctx,
			constants.ExecuteAgentWithBudgetActivity,
			activities.BudgetedAgentInput{
				AgentInput: activities.AgentExecutionInput{
					Query:            input.Query,
					AgentID:          "reflection-initial",
					Context:          input.Context,
					Mode:             "standard",
					SessionID:        input.SessionID,
					UserID:           input.UserID,
					History:          input.History,
					ParentWorkflowID: wid,
				},
				MaxTokens: input.BudgetMax,
				UserID:    input.UserID,
				TaskID:    wid,
				ModelTier: input.ModelTier,
			},
		).Get(ctx, &initial)
		if err != nil {
			return nil, err
		}
	} else {
		if err := workflow.ExecuteActivity(ctx,
			activities.ExecuteAgent,
			activities.AgentExecutionInput{
				Query:     input.Query,
				AgentID:   "reflection-initial",
				Context:   input.Context,
				Mode:      "standard",
				SessionID: input.SessionID,
				UserID:    input.UserID,
				History:   input.History,
				ParentWorkflowID: func() string {
					if input.Context != nil {
						if p, ok := input.Context["parent_workflow_id"].(string); ok && p != "" {
							return p
						}
					}
					return ""
				}(),
			},
		).Get(ctx, &initial); err != nil {
			return nil, err
		}

		// Record initial reflection usage when not budgeted (avoid double-recording)
		// 只有非 budget 路径需要手动记账；budget activity 已记过，重复会翻倍。
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if input.Context != nil {
			if p, ok := input.Context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		inTok := initial.InputTokens
		outTok := initial.OutputTokens
		if inTok == 0 && outTok == 0 && initial.TokensUsed > 0 {
			inTok = initial.TokensUsed * 6 / 10
			outTok = initial.TokensUsed - inTok
		}
		model := initial.ModelUsed
		if strings.TrimSpace(model) == "" {
			if m := pricing.GetPriorityOneModel(input.ModelTier); m != "" {
				model = m
			}
		}
		provider := initial.Provider
		if strings.TrimSpace(provider) == "" {
			provider = imodels.DetectProvider(model)
		}
		recCtx := wopts.WithTokenRecordOptions(ctx)
		_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
			UserID:       input.UserID,
			SessionID:    input.SessionID,
			TaskID:       wid,
			AgentID:      "reflection-initial",
			Model:        model,
			Provider:     provider,
			InputTokens:  inTok,
			OutputTokens: outTok,
			Metadata:     map[string]any{"phase": "reflection_initial"},
		}).Get(recCtx, nil)
		wopts.RecordToolCostEntries(ctx, initial, input.UserID, input.SessionID, wid)
	}

	// Apply reflection with defaults
	// 用默认配置应用 reflection
	/*
		[CH11][!坑点] 默认值只在 type assert 失败时才生效，而模板路径传进来的 Config 是 map[string]any——断言永远失败，于是永远用 MaxRetries=1、阈值 0.7、超时 30s。
		 1. 触发条件：任何走 templates 的 cognitive 节点选了 strategy=reflection；node.Metadata 被 maps.Copy 进一个 map 传给 PatternInput.Config。
		 2. 静默后果：模板里写 max_retries: 2 也不生效，反思只重写一次；与该默认值 1 并列的 features.yaml 默认是 2，两处数值不一致且没人报错。
		 3. 业界做法：配置解析要在边界处一次做完（反序列化到结构体），而不是靠 type switch 猜类型；猜不到就退回默认值是最容易埋雷的写法。
		 4. 生产规避：需要调参时改代码里的这一行，或者先给 PatternInput 加一个强类型字段；不要指望模板 metadata 生效。
	*/
	rcfg := ReflectionConfig{Enabled: true, MaxRetries: 1, ConfidenceThreshold: 0.7, Criteria: []string{"completeness", "correctness", "clarity"}, TimeoutMs: 30000}
	if v, ok := input.Config.(ReflectionConfig); ok {
		rcfg = v
	}

	opts := Options{BudgetAgentMax: input.BudgetMax, SessionID: input.SessionID, UserID: input.UserID, ModelTier: input.ModelTier, Context: input.Context}
	/*
		[CH11][!坑点] 反思失败时返回 Confidence 0.5，而且 TokensUsed 只算 initial——失败前已经花掉的重写 token 被丢掉，账单与返回值对不上。
		 1. 触发条件：ReflectOnResult 返回非 nil 错误。但它永不返回错误——所有 return 的 error 都是 nil，两处失败分支都是 warn 之后 return nil——所以这条分支是死代码，不是「反思失败」的兜底。
		 2. 静默后果：模板引擎拿到的 Confidence 只可能是 0.85（正常长度）、0.3（短答案）、0.5（评估失败）三个常量之一，任何基于 confidence 的路由或阈值判断都退化成常量比较。
		 3. 业界做法：失败要区分「跳过」与「出错」，并在返回值里带上已消耗成本；把两者都压成 0.5 会让上游的降级决策失去依据。
		 4. 生产规避：如果要用 confidence 做下游判断，先确认它来自真实评估；否则直接忽略这个字段，别在模板里写 threshold。
	*/
	improved, score, extraTokens, err := ReflectOnResult(ctx, input.Query, initial.Response, []activities.AgentExecutionResult{initial}, input.Context, rcfg, opts)
	if err != nil {
		// If reflection fails, return initial
		// reflection 失败时降级返回初稿，不把整个 pattern 判为失败。
		return &PatternResult{Result: initial.Response, TokensUsed: initial.TokensUsed, Confidence: 0.5}, nil
	}
	/*
		[CH11][→下一站] 这个适配层揭示了一件容易被忽略的事：reflection 在模板体系里是一个「可以单独选中的策略」，而在 strategy 代码里它是一段「流程末尾的可选补丁」——同一个名字，两种接入方式。
		 1. 五个 strategy 都直接调 ReflectOnResult；模板路径只在 templates 配置显式写 strategy: reflection 时才走（config/workflows/examples 里有这种写法）。
		 2. 下一站：go/orchestrator/internal/workflows/patterns/registry.go :: registerDefaultPatterns | 跨边界字段变化：PatternType("reflection") 字符串 -> registry map 的键，决定模板引擎查得到谁。
	*/
	return &PatternResult{Result: improved, TokensUsed: initial.TokensUsed + extraTokens, Confidence: score}, nil
}
