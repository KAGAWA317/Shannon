package patterns

import (
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	imodels "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/models"
	pricing "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	wopts "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// DebateConfig configures the debate pattern
// DebateConfig 配置 debate 模式
type DebateConfig struct {
	NumDebaters      int      // Number of agents in debate (2-5) 注：参与辩论的 agent 数量（2-5）
	MaxRounds        int      // Maximum debate rounds 注：最大辩论轮数
	Perspectives     []string // Different perspectives to represent 注：要代表的不同视角
	RequireConsensus bool     // Whether to require consensus 注：是否要求达成共识
	ModeratorEnabled bool     // Use a moderator agent 注：使用 moderator agent
	VotingEnabled    bool     // Enable voting mechanism 注：启用投票机制
	ModelTier        string   // Model tier for debaters 注：辩手使用的 model tier
}

// DebateResult contains the outcome of a debate
// DebateResult 包含一次辩论的结果
type DebateResult struct {
	FinalPosition    string
	Positions        []DebatePosition
	ConsensusReached bool
	TotalTokens      int
	Rounds           int
	WinningArgument  string
	Votes            map[string]int
}

// DebatePosition represents one agent's position
// DebatePosition 表示单个 agent 的立场
type DebatePosition struct {
	AgentID    string
	Position   string
	Arguments  []string
	Confidence float64
	TokensUsed int
}

// Debate implements multi-agent debate pattern for exploring different perspectives
// Debate 实现多 agent 辩论模式，用于探索不同视角
func Debate(
	ctx workflow.Context,
	query string,
	context map[string]any,
	sessionID string,
	history []string,
	config DebateConfig,
	opts Options,
) (*DebateResult, error) {

	// [SG2:go6.debate.file-shape] 这个文件把一场辩论拆成三段：并发立论、轮次互驳、收尾三选一；三种角色里只有辩手真的调模型，主持人与计票员都是本地函数。
	// 默认值只在传零值时补上：人数 0→3、超 5 截 5，轮数 0→3 且没有上限（配 50 就跑 50 轮）；每个辩手都走 Standard 模式的普通 agent 调用，Mode 里的 debate 不产生专用执行路径。
	// 把它当成「多轮对抗 + 裁决」会高估质量：结论是按关键词分数选出的立场原文加几条要点，主持人不产生新文本。
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting Debate pattern",
		"query", query,
		"debaters", config.NumDebaters,
		"max_rounds", config.MaxRounds,
	)

	// Set defaults
	// 设置默认值
	if config.NumDebaters == 0 {
		config.NumDebaters = 3
	}
	if config.NumDebaters > 5 {
		config.NumDebaters = 5 // Cap at 5 for manageability 注：上限 5 以保证可管理性
	}
	if config.MaxRounds == 0 {
		config.MaxRounds = 3
	}
	if config.ModelTier == "" {
		config.ModelTier = opts.ModelTier
		if config.ModelTier == "" {
			config.ModelTier = "medium"
		}
	}

	// Initialize perspectives if not provided
	// 未提供视角时初始化默认视角
	if len(config.Perspectives) == 0 {
		config.Perspectives = generateDefaultPerspectives(config.NumDebaters)
	}

	result := &DebateResult{
		Positions: make([]DebatePosition, 0, config.NumDebaters),
		Votes:     make(map[string]int),
	}

	// Track debate history for context
	// 跟踪辩论历史以提供上下文
	// [SG2:go6.debate.state-in-memory] 整场辩论只有两个可变状态：立场切片与辩论历史，都在 workflow 内存里，没有断点、快照或外部锁；重启能恢复只是因为 Temporal 重放了每步的返回值。
	// 历史只增不减，唯一的出口是塞进 activity 的 History；那里只认 user/assistant 两种角色，debater-1: … 这类条目在 Python 侧被静默丢弃，所以它从不改变模型输入，只让每次调用入参越来越长。
	// 重放不会重新调模型，因此不会二次计费；反过来也没有「辩论中途」的快照可取，中间态只存在于当前这次重放里。
	debateHistory := []string{}

	// Phase 1: Initial positions
	// 三个阶段：各自立论 → 互相反驳 → 收敛（moderator / 投票 / 直接综合）。
	logger.Info("Phase 1: Gathering initial positions")

	var initialPositions []DebatePosition
	futures := make([]workflow.Future, config.NumDebaters)

	for i := 0; i < config.NumDebaters; i++ {
		perspective := ""
		if i < len(config.Perspectives) {
			perspective = config.Perspectives[i]
		}

		agentID := fmt.Sprintf("debater-%d-%s", i+1, perspective)

		// Create debate context
		// 构建辩论上下文
		debateContext := make(map[string]any)
		maps.Copy(debateContext, context)
		debateContext["perspective"] = perspective
		debateContext["role"] = "debater"
		debateContext["agent_number"] = i + 1

		// [SG2:go6.debate.mode-string-no-branch] 这里的 Mode 只是写进 activity 入参的一个字符串：下游 switch 只认 simple 与 complex，debate 落进 default 变成 STANDARD，辩手跑的是标准单 agent 路径。
		// 视角写三处：query 里那句 As a %s perspective、agent 标识 debater-N-视角、context["perspective"]；三者只有 query 会进模型，另两处只是记账与日志标签。
		// 想给辩论加专用行为只能改这里或下游分支，换 Mode 的值不会换来任何不同的执行路径。
		initialPrompt := fmt.Sprintf(
			"As a %s perspective, provide your position on: %s\n\nBe specific and provide strong arguments.",
			perspective,
			query,
		)

		// [SG2:go6.debate.budget-division-twice] 单次调用的上限是除出来的：立论每人拿总预算/人数，轮次再拿总预算/(人数×轮数)，同一个总预算被两段各用一遍。
		// 算总账约等于两倍预算：立论一份、每轮又各一份；除法只压低每次调用的上限，不是把池子切开——没有可累计扣减的余额，超支拦不住，只会让每次回答更短。
		// 真正的事后约束在预算活动里：用量超过上限就改写 TokensUsed 再记账，于是账面永远不超，实际花掉的可能更多。
		if opts.BudgetAgentMax > 0 {
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if p, ok := debateContext["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			} else if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
			futures[i] = workflow.ExecuteActivity(ctx,
				constants.ExecuteAgentWithBudgetActivity,
				activities.BudgetedAgentInput{
					AgentInput: activities.AgentExecutionInput{
						Query:            initialPrompt,
						AgentID:          agentID,
						Context:          debateContext,
						Mode:             "debate",
						SessionID:        sessionID,
						UserID:           opts.UserID,
						History:          history,
						ParentWorkflowID: wid,
					},
					MaxTokens: opts.BudgetAgentMax / config.NumDebaters,
					UserID:    opts.UserID,
					TaskID:    wid,
					ModelTier: config.ModelTier,
				})
		} else {
			// Determine parent workflow for streaming correlation
			// 确定父 workflow 以便流式事件关联
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if p, ok := debateContext["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			} else if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
			futures[i] = workflow.ExecuteActivity(ctx,
				activities.ExecuteAgent,
				activities.AgentExecutionInput{
					Query:            initialPrompt,
					AgentID:          agentID,
					Context:          debateContext,
					Mode:             "debate",
					SessionID:        sessionID,
					UserID:           opts.UserID,
					History:          history,
					ParentWorkflowID: wid,
				})
		}
	}

	// Collect initial positions
	// 收集初始立场
	for i, future := range futures {
		var agentResult activities.AgentExecutionResult
		if err := future.Get(ctx, &agentResult); err != nil {
			logger.Warn("Debater failed to provide initial position",
				"agent", i,
				"error", err,
			)
			continue
		}

		position := DebatePosition{
			AgentID:    fmt.Sprintf("debater-%d", i+1),
			Position:   agentResult.Response,
			Arguments:  extractArguments(agentResult.Response),
			Confidence: 0.5, // Initial confidence 注：初始置信度
			TokensUsed: agentResult.TokensUsed,
		}
		// [SG2:go6.debate.parallel-fanout] N 个 activity 先全部发出去拿到 future，再回到收集循环逐个 Get：并发度等于辩手数，Go 侧只是等 Temporal 调度，不是串行排队。
		// 单个辩手失败只记一条 warn 就 continue，不判整场失败；全部失败时立场表为空、流程仍返回成功，答案是一句 No positions available，调用方看不出辩论没发生。
		// 空表还会在收尾处炸：综合与主持人那条有空判断，但 VotingEnabled 为真时 conductVoting 直接取 positions[0]，越界 panic。
		initialPositions = append(initialPositions, position)
		result.TotalTokens += agentResult.TokensUsed
		debateHistory = append(debateHistory, fmt.Sprintf("%s: %s", position.AgentID, position.Position))

		// Record token usage for initial positions when not budgeted
		// 非 budget 路径需自行记账；6/10 拆分是缺输入/输出计数时的经验估算。
		// [SG2:go6.debate.record-only-when-unbudgeted] 这条手工记账只在没走预算活动时执行：BudgetAgentMax <= 0 才补一条 RecordTokenUsage，走预算活动的分支完全不碰计费，否则同一笔钱进两次账。
		// 缺输入/输出拆分时按六四开反推（TokensUsed*6/10），只保证账能对上，不代表真实用量；阶段靠 Metadata 里的 debate_initial 与 debate_round 区分。
		// 记账失败被显式丢弃（_ = ...）：计费是旁路，不该让一次统计写入失败把跑完的辩论判死，代价是漏账只能在事后对账时发现。
		if opts.BudgetAgentMax <= 0 {
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if context != nil {
				if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
					wid = p
				}
			}
			inTok := agentResult.InputTokens
			outTok := agentResult.OutputTokens
			if inTok == 0 && outTok == 0 && agentResult.TokensUsed > 0 {
				inTok = agentResult.TokensUsed * 6 / 10
				outTok = agentResult.TokensUsed - inTok
			}
			model := agentResult.ModelUsed
			if strings.TrimSpace(model) == "" {
				if m := pricing.GetPriorityOneModel(config.ModelTier); m != "" {
					model = m
				}
			}
			provider := agentResult.Provider
			if strings.TrimSpace(provider) == "" {
				provider = imodels.DetectProvider(model)
			}
			recCtx := wopts.WithTokenRecordOptions(ctx)
			_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
				UserID:       opts.UserID,
				SessionID:    sessionID,
				TaskID:       wid,
				AgentID:      position.AgentID,
				Model:        model,
				Provider:     provider,
				InputTokens:  inTok,
				OutputTokens: outTok,
				Metadata:     map[string]any{"phase": "debate_initial"},
			}).Get(recCtx, nil)
			wopts.RecordToolCostEntries(ctx, agentResult, opts.UserID, sessionID, wid)
		}
	}

	result.Positions = initialPositions

	// Phase 2: Debate rounds
	// Phase 2：辩论轮次
	for round := 1; round <= config.MaxRounds; round++ {
		// [SG2:go6.debate.round-reinjection] 轮次的全部作用是把别人上一轮说过的话拼回每个辩手的 query，除此之外辩手之间没有任何通信通道。
		// 每轮结束立场表被整体替换，第 N 轮看到的是第 N-1 轮版本，信息一轮只传播一跳；每人每轮重读所有他人全文，输入随人数线性涨，花费按人数×轮数放大。
		// Context 里塞的 other_positions、round、debate_history 没有下游读取者（Rust 只原样透传 context），真正到达模型的只有 query 里那段他人立场——想让辩手看到更多只能改 query。
		logger.Info("Debate round", "round", round)

		roundPositions := make([]DebatePosition, 0, len(initialPositions))
		roundFutures := make([]workflow.Future, len(initialPositions))

		// Each debater responds to others
		// 每个辩手回应其他辩手
		for i, debater := range initialPositions {
			// Build context with other positions
			// 构建包含其他立场的上下文
			othersPositions := []string{}
			for j, other := range initialPositions {
				if i != j {
					othersPositions = append(othersPositions,
						fmt.Sprintf("%s argues: %s", other.AgentID, other.Position))
				}
			}

			// [SG2:go6.debate.prompt-shares-vocabulary] 轮内 prompt 固定三问：反驳对方、加强自己、找共同点；第三问用的 common ground 正是共识判定的关键词之一。
			// prompt 与判定器共用一套词汇表（agree/consensus/common ground/alignment），于是「达成共识」实际是模型照抄了这几个词，而不是语义上真的一致。
			// 每轮把 N-1 段他人立场全文内联进这一条 query，不截断也不去重：第 k 轮输入随 k×N 涨，花费按人数×轮数放大。
			responsePrompt := fmt.Sprintf(
				"Round %d: Consider these other perspectives:\n%s\n\n"+
					"As %s, respond with:\n"+
					"1. Counter-arguments to opposing views\n"+
					"2. Strengthen your position\n"+
					"3. Find any common ground\n",
				round,
				strings.Join(othersPositions, "\n"),
				debater.AgentID,
			)

			debateContext := map[string]any{
				"round":           round,
				"debate_history":  debateHistory,
				"other_positions": othersPositions,
			}

			if opts.BudgetAgentMax > 0 {
				wid := workflow.GetInfo(ctx).WorkflowExecution.ID
				if p, ok := debateContext["parent_workflow_id"].(string); ok && p != "" {
					wid = p
				} else if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
					wid = p
				}
				roundFutures[i] = workflow.ExecuteActivity(ctx,
					constants.ExecuteAgentWithBudgetActivity,
					activities.BudgetedAgentInput{
						AgentInput: activities.AgentExecutionInput{
							Query:            responsePrompt,
							AgentID:          debater.AgentID,
							Context:          debateContext,
							Mode:             "debate",
							SessionID:        sessionID,
							UserID:           opts.UserID,
							History:          append(history, debateHistory...),
							ParentWorkflowID: wid,
						},
						MaxTokens: opts.BudgetAgentMax / (config.NumDebaters * config.MaxRounds),
						UserID:    opts.UserID,
						TaskID:    wid,
						ModelTier: config.ModelTier,
					})
			} else {
				// Determine parent workflow for streaming correlation
				// 确定父 workflow 以便流式事件关联
				wid := workflow.GetInfo(ctx).WorkflowExecution.ID
				if p, ok := debateContext["parent_workflow_id"].(string); ok && p != "" {
					wid = p
				} else if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
					wid = p
				}
				roundFutures[i] = workflow.ExecuteActivity(ctx,
					activities.ExecuteAgent,
					activities.AgentExecutionInput{
						Query:            responsePrompt,
						AgentID:          debater.AgentID,
						Context:          debateContext,
						Mode:             "debate",
						SessionID:        sessionID,
						UserID:           opts.UserID,
						History:          append(history, debateHistory...),
						ParentWorkflowID: wid,
					})
			}
		}

		// Collect round responses
		// 收集本轮回应
		for i, future := range roundFutures {
			var agentResult activities.AgentExecutionResult
			if err := future.Get(ctx, &agentResult); err != nil {
				logger.Warn("Debater failed in round",
					"round", round,
					"agent", i,
					"error", err,
				)
				continue
			}

			position := DebatePosition{
				AgentID:    initialPositions[i].AgentID,
				Position:   agentResult.Response,
				Arguments:  extractArguments(agentResult.Response),
				Confidence: calculateArgumentStrength(agentResult.Response),
				TokensUsed: agentResult.TokensUsed,
			}
			roundPositions = append(roundPositions, position)
			result.TotalTokens += agentResult.TokensUsed
			debateHistory = append(debateHistory,
				fmt.Sprintf("Round %d - %s: %s", round, position.AgentID, position.Position))

			// Record token usage for each debate round when not budgeted
			// 非 budget 路径下为每轮辩论记录 token 用量
			if opts.BudgetAgentMax <= 0 {
				wid := workflow.GetInfo(ctx).WorkflowExecution.ID
				if context != nil {
					if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
						wid = p
					}
				}
				inTok := agentResult.InputTokens
				outTok := agentResult.OutputTokens
				if inTok == 0 && outTok == 0 && agentResult.TokensUsed > 0 {
					inTok = agentResult.TokensUsed * 6 / 10
					outTok = agentResult.TokensUsed - inTok
				}
				model := agentResult.ModelUsed
				if strings.TrimSpace(model) == "" {
					if m := pricing.GetPriorityOneModel(config.ModelTier); m != "" {
						model = m
					}
				}
				provider := agentResult.Provider
				if strings.TrimSpace(provider) == "" {
					provider = imodels.DetectProvider(model)
				}
				recCtx := wopts.WithTokenRecordOptions(ctx)
				_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
					UserID:       opts.UserID,
					SessionID:    sessionID,
					TaskID:       wid,
					AgentID:      position.AgentID,
					Model:        model,
					Provider:     provider,
					InputTokens:  inTok,
					OutputTokens: outTok,
					Metadata:     map[string]any{"phase": "debate_round", "round": round},
				}).Get(recCtx, nil)
				wopts.RecordToolCostEntries(ctx, agentResult, opts.UserID, sessionID, wid)
			}
		}

		// Update positions with latest round
		// 用最新一轮更新立场
		initialPositions = roundPositions
		result.Positions = roundPositions
		result.Rounds = round

		// Check for consensus if required
		// 若要求共识则检查是否已达成
		if config.RequireConsensus && checkConsensus(roundPositions) {
			// [SG2:go6.debate.consensus-gate] 整场辩论唯一的提前结束开关是 Go 侧一次关键词比较：过半立场里出现共识词就 break，不校验语义、不看模型是否真的一致。
			// 门槛是 agreementCount > 立场数/2 而不是全体一致：三人里两人提到 agree 就算共识，第三个可以完全反对；agree 是子串匹配，写 disagree 也算同意；立场不足两条直接返回 true。
			// 两个生产调用点（scientific、exploratory）都把 RequireConsensus 设成 false，所以线上这段判定从不执行——跑满轮数是配置决定的，不是判不出共识。
			result.ConsensusReached = true
			logger.Info("Consensus reached", "round", round)
			break
		}
	}

	// Phase 3: Resolution (Moderator or Voting)
	// Phase 3：收敛（moderator 或投票）
	if config.ModeratorEnabled {
		// [SG2:go6.debate.resolution-chain] 收尾是 if/else-if 的优先级链：ModeratorEnabled 先命中，其次 VotingEnabled，都没有才走字符串综合——两个开关同时开时投票永远轮不到。
		// moderateDebate 是空壳，函数体直接 return synthesizePositions：没有第二次模型调用，也没有裁决理由，所以开主持人的唯一效果是把投票短路掉。
		// scientific 正好两个都开，生效的是主持人=字符串综合；它报告里那段 Hypothesis Support (Votes) 因此永远打印不出来（Votes 为空 map），读报告的人会以为没人投票，其实投票代码一次没跑。
		result.FinalPosition = moderateDebate(ctx, result.Positions, query, debateHistory, opts)
	} else if config.VotingEnabled {
		result.FinalPosition, result.Votes = conductVoting(result.Positions)
	} else {
		// Synthesize positions
		// 综合各方立场
		result.FinalPosition = synthesizePositions(result.Positions, query)
	}

	// Determine winning argument
	// 确定获胜论点
	bestConfidence := 0.0
	for _, pos := range result.Positions {
		if pos.Confidence > bestConfidence {
			bestConfidence = pos.Confidence
			result.WinningArgument = pos.Position
		}
	}

	logger.Info("Debate completed",
		"rounds", result.Rounds,
		"consensus", result.ConsensusReached,
		"total_tokens", result.TotalTokens,
	)

	// Persist debate consensus for learning (fire-and-forget)
	// fire-and-forget：持久化失败不影响本次结果，version gate 保证旧运行重放不触发。
	// [SG2:go6.debate.consensus-persist] 收尾后还有一跳尽力而为的落库：把问题、最终立场、全部立场文本、是否共识与置信度交给向量库，超时 5 秒、只试一次、返回值丢弃。
	// 版本门控 GetVersion(persist_debate_consensus_v1, DefaultVersion, 1)：老 workflow 重放时走 DefaultVersion 分支，不会凭空多出一条 activity 调用记录；新任务才执行。
	// 置信度在达成共识时被硬写成 0.9，否则取本轮最高分；写失败只少一条记忆，不影响返回给调用方的结果。
	consensusVersion := workflow.GetVersion(ctx, "persist_debate_consensus_v1", workflow.DefaultVersion, 1)
	if consensusVersion >= 1 {
		persistCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: 5 * time.Second,
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
		})

		// Extract all position texts for storage
		// 提取所有立场文本用于存储
		positionTexts := make([]string, len(result.Positions))
		for i, pos := range result.Positions {
			positionTexts[i] = pos.Position
		}

		// Calculate consensus confidence
		// 计算共识置信度
		consensusConfidence := bestConfidence
		if result.ConsensusReached {
			consensusConfidence = 0.9 // High confidence when consensus reached 注：达成共识时给予高置信度
		}

		workflow.ExecuteActivity(
			persistCtx,
			activities.PersistDebateConsensus,
			activities.PersistDebateConsensusInput{
				SessionID:        sessionID,
				Topic:            query,
				WinningPosition:  result.FinalPosition,
				ConsensusReached: result.ConsensusReached,
				Confidence:       consensusConfidence,
				Positions:        positionTexts,
				Metadata: map[string]any{
					"rounds":       result.Rounds,
					"total_tokens": result.TotalTokens,
					"num_debaters": config.NumDebaters,
					"voting":       config.VotingEnabled,
				},
			},
		)
	}

	return result, nil
}

// generateDefaultPerspectives creates default debate perspectives
// generateDefaultPerspectives 创建默认的辩论视角
func generateDefaultPerspectives(num int) []string {
	perspectives := []string{
		"optimistic",
		"skeptical",
		"practical",
		"innovative",
		"conservative",
	}

	if num <= len(perspectives) {
		// [SG2:go6.debate.fixed-perspectives] 默认视角是写死的五个英文形容词（optimistic/skeptical/practical/innovative/conservative），人数超过五个被截断，所以视角在这套系统里不是配置出来的角色。
		// 论点抽取只做两件事：先收以 1./2./3./- /• 开头的行，一条都没有时按句号切句取前三句、且只要长度超过 20 的句子；它只决定结论里列哪几条要点，不改流程分支。
		// 副作用是论点可能整段为空：模型用中文编号或不写列表时，结论里就只剩最强立场一段，没有任何要点。
		return perspectives[:num]
	}
	return perspectives
}

// extractArguments parses key arguments from a position
// extractArguments 从立场中解析关键论点
func extractArguments(position string) []string {
	arguments := []string{}

	// Look for numbered points
	// 查找带编号的要点
	lines := strings.SplitSeq(position, "\n")
	for line := range lines {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "1.") ||
			strings.HasPrefix(line, "2.") ||
			strings.HasPrefix(line, "3.") ||
			strings.HasPrefix(line, "-") ||
			strings.HasPrefix(line, "•") {
			arguments = append(arguments, line)
		}
	}

	// If no structured arguments, extract sentences
	// 若无结构化论点，则抽取句子
	if len(arguments) == 0 {
		sentences := strings.Split(position, ". ")
		for i, sent := range sentences {
			if i >= 3 { // Limit to key points 注：只取关键点
				break
			}
			if len(sent) > 20 {
				arguments = append(arguments, sent)
			}
		}
	}

	return arguments
}

// calculateArgumentStrength estimates the strength of arguments
// calculateArgumentStrength 估计论点的强度
func calculateArgumentStrength(response string) float64 {
	strength := 0.5

	// Evidence indicators
	// 证据类指示词
	if strings.Contains(strings.ToLower(response), "evidence") ||
		strings.Contains(strings.ToLower(response), "study") ||
		strings.Contains(strings.ToLower(response), "data") {
		strength += 0.15
	}

	// Logical structure
	// 逻辑结构类指示词
	if strings.Contains(response, "therefore") ||
		strings.Contains(response, "because") ||
		strings.Contains(response, "consequently") {
		strength += 0.1
	}

	// Counter-arguments addressed
	// 是否回应了反方观点
	if strings.Contains(strings.ToLower(response), "however") ||
		strings.Contains(strings.ToLower(response), "although") ||
		strings.Contains(strings.ToLower(response), "counter") {
		strength += 0.15
	}

	// Specific examples
	// 具体例子类指示词
	if strings.Contains(strings.ToLower(response), "for example") ||
		strings.Contains(strings.ToLower(response), "such as") ||
		strings.Contains(strings.ToLower(response), "instance") {
		strength += 0.1
	}

	if strength > 1.0 {
		strength = 1.0
	}

	return strength
}

// checkConsensus determines if positions have converged
// checkConsensus 判断各方立场是否已收敛
func checkConsensus(positions []DebatePosition) bool {
	if len(positions) < 2 {
		// [SG2:go6.debate.keyword-confidence] 置信度不是模型自评，是数英文关键词数出来的：0.5 起步，证据组 +0.15、因果组 +0.1、反方组 +0.15、例子组 +0.1，每组最多加一次。
		// 只有证据组、反方组、例子组做了 ToLower，因果组没做——句首写 Therefore 不加分；四组全中正好累加到 1.0，所以封顶判断在默认刻度下永不触发。
		// 这个分数是胜负的唯一依据（胜出论点、投票、综合都按它挑），中文回答或用「数据显示」的模型稳定拿 0.5，几乎赢不了爱写 however 的对手。
		return true
	}

	// Simple consensus check: look for agreement keywords
	// 用关键词占比近似共识，不做语义比对——成本低，但会漏掉换述式的一致。
	agreementCount := 0
	for _, pos := range positions {
		lower := strings.ToLower(pos.Position)
		if strings.Contains(lower, "agree") ||
			strings.Contains(lower, "consensus") ||
			strings.Contains(lower, "common ground") ||
			strings.Contains(lower, "alignment") {
			agreementCount++
		}
	}

	// If majority show agreement, consider consensus reached
	// 多数表示赞同即视为达成共识
	return agreementCount > len(positions)/2
}

// moderateDebate uses a moderator to synthesize the debate
// moderateDebate 由 moderator 综合整场辩论
func moderateDebate(ctx workflow.Context, positions []DebatePosition, query string, history []string, opts Options) string {
	// Simplified moderation - in practice would use another agent
	// 目前 moderator 只是复用综合逻辑，并没有真的调用第三个 agent。
	return synthesizePositions(positions, query)
}

// conductVoting tallies votes from positions
// conductVoting 统计各立场的票数
func conductVoting(positions []DebatePosition) (string, map[string]int) {
	votes := make(map[string]int)

	// Simple voting based on confidence
	// 基于置信度的简易投票
	winner := positions[0]
	for _, pos := range positions {
		votes[pos.AgentID] = int(pos.Confidence * 100)
		if pos.Confidence > winner.Confidence {
			winner = pos
		}
	}

	return winner.Position, votes
}

// synthesizePositions combines multiple debate positions
// synthesizePositions 合并多个辩论立场
func synthesizePositions(positions []DebatePosition, query string) string {
	if len(positions) == 0 {
		// [SG2:go6.debate.self-vote] 投票不是互投：没人给别人投票，每个辩手按自己的 Confidence 给自己记 int(Confidence*100) 票，票数表就是自评分。
		// 真正的选择还是下面那行严格大于比较，票数不参与决策——表只被写进结果结构，读它的人拿到的是一份自评分。
		// winner 用 positions[0] 初始化、循环从第二个开始比，空立场会在这里越界 panic；这是整条收尾链上唯一没有空表保护的地方。
		return "No positions available"
	}

	// Find strongest arguments across all positions
	// 在所有立场中找出最强论点
	allArguments := []string{}
	for _, pos := range positions {
		allArguments = append(allArguments, pos.Arguments...)
	}

	// Build synthesis
	// 构建综合结果
	var synthesis strings.Builder
	fmt.Fprintf(&synthesis, "After debate on '%s':\n\n", query)

	// Add strongest position
	// 加入最强立场
	// [SG2:go6.debate.string-synthesis] 结论是拼出来的不是辩出来的：选置信度最高的立场原文，接最多 5 条从所有立场汇总的要点，套一句 After debate on 的抬头。
	// 空立场返回 No positions available 而不是报错；strongest 用 positions[0] 初始化且只在严格更高时替换，全部 0.5 时赢的是数组下标最小的那个。
	// 这条函数只挑原文与要点，不产生任何新推理，所以结论回答不了「为什么不是另一个」——没有裁决理由，只有胜负。
	strongest := positions[0]
	for _, pos := range positions {
		if pos.Confidence > strongest.Confidence {
			strongest = pos
		}
	}
	fmt.Fprintf(&synthesis, "Strongest Position: %s\n\n", strongest.Position)

	// Add key arguments
	// 加入关键论点
	if len(allArguments) > 0 {
		synthesis.WriteString("Key Arguments:\n")
		for i, arg := range allArguments {
			if i >= 5 { // Limit to top arguments 注：只取最重要的论点
				break
			}
			fmt.Fprintf(&synthesis, "- %s\n", arg)
		}
	}

	return synthesis.String()
}
