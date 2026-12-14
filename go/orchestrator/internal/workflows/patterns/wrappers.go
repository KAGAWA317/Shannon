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

func (chainOfThoughtPattern) EstimateTokens(input PatternInput) int {
	if input.BudgetMax > 0 {
		return input.BudgetMax
	}
	return 1500
}

func (chainOfThoughtPattern) Execute(ctx workflow.Context, input PatternInput) (*PatternResult, error) {
	cfg := ChainOfThoughtConfig{MaxSteps: 5, RequireExplanation: false, ShowIntermediateSteps: false}
	if v, ok := input.Config.(ChainOfThoughtConfig); ok {
		cfg = v
	}

	opts := Options{BudgetAgentMax: input.BudgetMax, SessionID: input.SessionID, UserID: input.UserID, ModelTier: input.ModelTier, Context: input.Context}
	res, err := ChainOfThought(ctx, input.Query, input.Context, input.SessionID, input.History, cfg, opts)
	if err != nil {
		return nil, err
	}
	return &PatternResult{Result: res.FinalAnswer, TokensUsed: res.TotalTokens, Confidence: res.Confidence}, nil
}

// debatePattern wraps Debate
// debatePattern 包装 Debate
type debatePattern struct{}

func (debatePattern) GetType() PatternType { return PatternDebate }

func (debatePattern) GetCapabilities() []PatternCapability {
	// [SG2:go6.wrap.cot-defaults] 模板路径上 CoT 的全部参数就是这三个默认值：MaxSteps 5、不要求解释、不展示中间步骤；Config 不是 ChainOfThoughtConfig 时整组生效。
	// MaxSteps 只当切片容量（make 的第三个参数），不截断步数；真正限流的是解析器默认分支写死的 5 段，显式步骤行有多少收多少。
	// RequireExplanation=false 让「置信度 <0.7 再问一次」的澄清分支永不执行；ShowIntermediateSteps 只改 FinalAnswer 的拼装，与流式事件无关。
	// [SG2:go6.wrap.config-map-vs-struct] 断言要的是 ChainOfThoughtConfig 结构体，而模板路径给的是 map[string]any：必然失败，整套默认值静默生效。
	// 触发面是所有在节点 metadata 里写 max_steps / require_explanation 的模板：metadata 被 maps.Copy 进 Config，写完等于没写，无日志也无事件。
	// debate、tot、reflection 三个包装器是同一写法，四种 pattern 的模板参数都传不进来。
	return []PatternCapability{CapabilityMultiPerspective, CapabilityConsensusBuilding, CapabilityConflictResolution}
}

func (debatePattern) EstimateTokens(input PatternInput) int {
	if input.BudgetMax > 0 {
		return input.BudgetMax
	}
	return 4000
}

func (debatePattern) Execute(ctx workflow.Context, input PatternInput) (*PatternResult, error) {
	// [SG2:go6.wrap.debate-lossy] 辩论结果出了这层只剩 FinalPosition 与写死的 0.6：共识标志、票数、轮数、每辩手立场、WinningArgument 全部丢掉。
	// 模板拿 Confidence 做阈值判断，判断的是常量 0.6，与辩论内部算出的任何分数无关；Metadata 为 nil，连轮数都取不到。
	// 要保留共识信号，得在这里塞进 Metadata 或给 PatternResult 加字段，模板侧才可能分支。
	cfg := DebateConfig{NumDebaters: 3, MaxRounds: 3}
	if v, ok := input.Config.(DebateConfig); ok {
		cfg = v
	}

	opts := Options{BudgetAgentMax: input.BudgetMax, SessionID: input.SessionID, UserID: input.UserID, ModelTier: input.ModelTier, Context: input.Context}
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

func (reflectionPattern) Execute(ctx workflow.Context, input PatternInput) (*PatternResult, error) {
	// Get initial result via a single agent call
	// 通过一次 agent 调用得到初始结果
	var initial activities.AgentExecutionResult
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
							// [SG2:go6.wrap.reflect-self-answer] 模板路径的 reflection 是「先答一遍再改自己」：先调一次 agent 拿 initial，再把这一份结果当 agentResults 传给 ReflectOnResult。
							// 只有一份结果、AgentID 固定 reflection-initial，所以它不是多 agent 汇总；有预算走 BudgetedAgent 活动，没预算走 ExecuteAgent 并手工记一次账。
							// 返回的 TokensUsed 是 initial 加重写增量，Confidence 直接是评估分；同一份文本在 AgentExecutionResult、SynthesisInput 与 PatternResult 里各存一次。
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
	// [SG2:wf2.wrap-reflection-budget] 这组默认值只在 input.Config 已是 ReflectionConfig 时被覆盖；模板路径传的是 map，类型断言失败，所以生产实际值永远是 MaxRetries=1、阈值 0.7、超时 30s。
	// MaxRetries=1 的真实语义是「评估一次、零次重写」——重写排在评估与自增之后，1 已经被用尽；调模板 metadata 里的 max_retries 不会生效，只会白调。
	rcfg := ReflectionConfig{Enabled: true, MaxRetries: 1, ConfidenceThreshold: 0.7, Criteria: []string{"completeness", "correctness", "clarity"}, TimeoutMs: 30000}
	if v, ok := input.Config.(ReflectionConfig); ok {
		rcfg = v
	}

	opts := Options{BudgetAgentMax: input.BudgetMax, SessionID: input.SessionID, UserID: input.UserID, ModelTier: input.ModelTier, Context: input.Context}
	improved, score, extraTokens, err := ReflectOnResult(ctx, input.Query, initial.Response, []activities.AgentExecutionResult{initial}, input.Context, rcfg, opts)
	if err != nil {
		// If reflection fails, return initial
		// reflection 失败时降级返回初稿，不把整个 pattern 判为失败。
		// [SG2:wf2.wrap-reflection-swallow] 这条错误分支假设 ReflectOnResult 会返回错误，但它的每个返回点都是 nil：评估超时、重写失败都在内部记一条 warn 后交回初稿，走不到这里。
		// 模板侧因此只看到 0.5 这个常量，与「真的评估出 0.5」无法区分；据它做阈值路由或质量告警都会退化。
		return &PatternResult{Result: initial.Response, TokensUsed: initial.TokensUsed, Confidence: 0.5}, nil
	}
	return &PatternResult{Result: improved, TokensUsed: initial.TokensUsed + extraTokens, Confidence: score}, nil
}
