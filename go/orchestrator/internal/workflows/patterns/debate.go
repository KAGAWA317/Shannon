/*
[CH18][导读] 这个文件是辩论模式的全部实现：辩手、主持人、计票员三种角色都在这里，但只有辩手真的调了模型。
 1. 角色：给定一个问题与若干视角，拉起 N 个独立 agent 各说一遍，再让它们看别人的上一轮发言，最后从所有发言里挑一段当结论。
 2. 必看：默认值（人数 0 兜 3、超 5 截 5，轮数 0 兜 3 且没有上限）、第一阶段的并发发车、轮次循环里怎么把别人的立场塞进 prompt、共识判定那道闸门、以及收尾三选一的优先级。
 3. 可跳过：默认视角表与论点抽取、结尾的关键词打分与字符串拼接；它们只影响文本形态，不改变流程走向。
 4. 上下游：上游是科学推理与探索两个 strategy（外加模板路径的适配器）→ 本文件 → 下游 ExecuteAgent 活动，以及收尾写向量库的共识落库活动。
*/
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
	/*
		[CH18][★核心] 整场辩论只有两处状态：立场表与辩论历史，都是 workflow 内存里的切片，没有任何外部存储参与。
		 1. 立场表每轮被整体替换；辩论历史只增不减，但它唯一的出口是追加到 History——那段在 agent 侧过不了角色过滤，进不了模型，所以它不改输入，只让每次 activity 的入参越来越长。
		 2. 重启后靠 Temporal 重放重建：activity 的返回值来自事件历史，不会重新调模型，因此重放不会产生第二次费用，也不会改变胜负。
		 3. 也就是说这个模式没有恢复逻辑：没有断点、没有中间快照、没有外部锁，能恢复只是因为每一步都被记录过。
	*/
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

		/*
			[CH18][★核心] 一个辩手就是一次普通的 agent 调用：这里只做三件事——把视角写进上下文、把「以某视角回答这个问题」拼成 query、给一个带视角后缀的标识。
			 1. 关键事实：Mode 传的是 debate，但下游只认 simple 与 complex，其余一律落进默认分支变成 standard，所以辩手跑的是标准单 agent 路径，没有任何辩论专用的执行逻辑；这个字符串除了映射成 standard，只再进日志与策略输入，没有分支读它。
			 2. 辩手之间没有共享会话：每个人拿到的 history 是同一份会话历史，看不到别人的发言，第一轮的所有立场在时间上并行产生，互相完全不知道对方存在。
			 3. 收益是零协调成本：不需要黑板、不需要锁、不需要排序，N 个调用同时发车；代价是所谓辩论的第一轮其实是 N 次独立作答。
			 4. 状态全在 workflow 内存：立场表与辩论历史都是本地切片，进程重启后由 Temporal 重放 activity 的返回值重建，不会重新调用模型。
		*/
		initialPrompt := fmt.Sprintf(
			"As a %s perspective, provide your position on: %s\n\nBe specific and provide strong arguments.",
			perspective,
			query,
		)

		/*
			[CH18][★核心] 预算按除法分摊到每一次调用：立论阶段每人拿总预算除以人数，轮次阶段每人拿总预算除以「人数乘轮数」。
			 1. 算总账就会发现两段加起来约等于两倍总预算：立论吃掉一份，每一轮又各吃掉一份；除法只是把每次调用的上限压低，不是把总量切开。
			 2. 因为下游拿到的是单次调用的最大输出 token 数，不是可累计扣减的池子，所以这里的分摊不会在超支时拦住谁，只会让每次回答更短。
			 3. 真正的事后约束在预算活动里：返回值超过上限就把记账数字截断到上限——账面上永远不会超，实际花掉的可能更多。
		*/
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
		/*
			[CH18][!避坑] 平时写多 agent 最容易犯的错是一条一条串行调用：五个辩手排队的墙钟时间是五次模型延迟之和，而它们本来毫无依赖。
			 1. 这段先把 N 个 activity 全部发出去拿到 future，再回到收集循环里逐个 Get，等于让并发度等于辩手数；Temporal 负责调度，Go 侧只是等。
			 2. 单个辩手失败只记一条 warn 就跳过，不把整场辩论判失败——多 agent 系统里一个供应商抖动不该让另外四个人的工作作废。
			 3. 代价要说清楚：全部失败时立场表是空的，流程仍然返回成功，最终答案是一句「没有可用立场」；这个兜底让调用方看不出辩论其实没发生。
			 4. 避开的是串行放大延迟与单点失败传染，这两条在压测里都不明显，只在真实模型超时时一起出现。
		*/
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
		initialPositions = append(initialPositions, position)
		result.TotalTokens += agentResult.TokensUsed
		debateHistory = append(debateHistory, fmt.Sprintf("%s: %s", position.AgentID, position.Position))

		// Record token usage for initial positions when not budgeted
		// 非 budget 路径需自行记账；6/10 拆分是缺输入/输出计数时的经验估算。
		/*
			[CH18][!避坑] 计费最容易出的错是双记账：预算活动内部已经写过一次用量，外层再补一次，同一笔钱进两次账，月底对不上。
			 1. 这段用预算开关把两条路彻底分开——走预算活动就完全不碰记账，不走预算活动才在这里手工补一条，并且带不同的阶段标记。
			 2. 手工补记时若上下游都没给输入输出拆分，就按六四开反推；这是个拍出来的比例，只保证账目能算，不代表真实用量。
			 3. 记账失败被显式忽略，不影响辩论结果——计费是旁路，不该让一次统计写入失败把已经跑完的辩论判死。
		*/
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
	/*
		[CH18][★核心] 轮次的本质是把「别人上一轮说了什么」重新灌回每个辩手的 prompt，除此之外没有任何跨辩手通信。
		 1. 每轮开始时立场表被整体替换成本轮结果，所以第 N 轮看到的「其他人」是第 N-1 轮的版本；信息在辩手之间以轮为单位扩散，一轮只能传播一跳。
		 2. 这解释了轮数一多成本为什么陡增：每轮每个人都要重读所有人的上一轮全文，单次输入随人数线性增长，总花费按人数乘轮数放大，而模型真正能消化的只有最近一跳。
		 3. 循环里没有别的提前退出，唯一的 break 在共识判定那一行；判定关掉时就是老老实实跑满配置轮数。
	*/
	for round := 1; round <= config.MaxRounds; round++ {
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

			/*
				[CH18][★核心] 轮内 prompt 固定要求三件事：反驳对方、加强自己、找共同点——第三条不是为了好看，它是给下游的共识判定留的钩子。
				 1. 判定器只认 agree、consensus、common ground、alignment 四个词，而 prompt 明确要求模型去找共同点，于是「是否达成共识」实际上取决于模型有没有照抄这几个英文词。
				 2. 别被入参骗了：Context 里塞的 other_positions、round、debate_history 在 agent 侧过不了键白名单，History 里追加的辩论记录也会被丢掉（那里只收 user 与 assistant 两种角色，debater-1 这种直接被扔）——真正到达模型的只有 query 里那段他人立场。
				 3. 收益是辩手不需要工具、不需要记忆、不需要互相寻址：一轮所需的全部信息都在这条 prompt 里，activity 是无状态的。
			*/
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
		/*
			[CH18][★核心] 这是整场辩论唯一的提前结束开关，也是「谁判定收敛」的答案：Go 侧一次关键词比较，不看模型措辞之外的任何信号。
			 1. 两个生产调用点都把它设成 false，所以线上跑的科学推理与探索流程永远跑满轮数——共识判定这段代码在真实流量里从不执行。
			 2. 判定门槛是「过半的立场里出现共识词」，不是「所有人达成一致」：三个人里两个提到 agree 就算收敛，第三个可以完全反对；而且 agree 是子串匹配，写 disagree 也算同意，立场不足两人则直接判真。
			 3. 收益是确定性：判定不依赖模型返回结构化字段，重放时同样的文本得到同样的结论；代价是它只能识别字面一致，换一种说法的一致一律漏掉。
		*/
		if config.RequireConsensus && checkConsensus(roundPositions) {
			result.ConsensusReached = true
			logger.Info("Consensus reached", "round", round)
			break
		}
	}

	// Phase 3: Resolution (Moderator or Voting)
	// Phase 3：收敛（moderator 或投票）
	if config.ModeratorEnabled {
		/*
			[CH18][★核心] 收尾是三选一的优先级链：开了主持人就走主持人，否则开了投票就走投票，都没有才做字符串综合——前两个开关同时打开时，投票永远轮不到。
			 1. 主持人这一档是空的：函数体直接转调综合逻辑，没有第二次模型调用，也没有「听取双方后裁决」的动作，所以打开主持人开关的唯一效果是把投票短路掉。
			 2. 这一点在科学推理里正好踩中：它同时开了主持人与投票，实际生效的是主持人，也就是字符串综合；投票那段代码在那条链上一次都没跑过，报告里读的票数表因此永远是空的。
			 3. 状态归属很清楚：结论是这一次函数调用的返回值，不落库、不进事件历史，只有共识落库那一跳会把它写进向量库。
		*/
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
	/*
		[CH18][→下一站] 辩论结束前的最后一跳是「把结论变成可检索的记忆」：把问题与最终立场拼成一段文本，交给向量库做 embedding 后落盘。
		 1. 这一跳是尽力而为：超时五秒、只尝试一次、返回值被丢弃，写失败只会少一条记忆，不会影响本次辩论的返回值。
		 2. 版本门控的作用是让老任务重放时行为不变——已经跑过的 workflow 不会因为新加了这一跳而多出一条 activity 调用记录。
		 3. 下一站：go/orchestrator/internal/activities/consensus_memory.go :: PersistDebateConsensus | 跨边界字段变化：最终立场 + 全部立场文本 + 是否达成共识 + 置信度 → 一段可 embedding 的文本与一份带类型标记的向量库负载。
	*/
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
/*
[CH18][跳过] 此处到 `func calculateArgumentStrength` 之前是默认视角表与论点抽取，阅读时直接跳到 `func calculateArgumentStrength`——它们只决定 prompt 里出现哪几个词、结论里列哪几条要点，不改变任何流程分支。
 1. 值得带走一句：默认视角是写死的五个形容词（乐观、怀疑、务实、创新、保守），人数超过五个会被截断，所以「视角」在这个系统里不是配置出来的角色，是五个固定标签。
 2. 结论：跳过它们不影响理解辩论怎么推进，真正决定胜负的是后面的置信度打分与共识判定。
*/
func generateDefaultPerspectives(num int) []string {
	perspectives := []string{
		"optimistic",
		"skeptical",
		"practical",
		"innovative",
		"conservative",
	}

	if num <= len(perspectives) {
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
	/*
		[CH18][★核心] 置信度不是模型自评，是这里数关键词数出来的：从 0.5 起步，evidence/study/data 命中 +0.15，therefore/because/consequently +0.1，however/although/counter +0.15，for example/such as +0.1，封顶 1.0；四组各只加一次，与出现几次无关。
		 1. 这决定了胜负判据：谁的文章里英文连接词与证据词多，谁的置信度高，谁就成为最终答案；论证质量、事实正确性、是否回应了对方，全部不参与。
		 2. 它对语言极其敏感——中文回答、或者用「数据显示」而不是 data 的模型会稳定拿到 0.5，永远赢不了爱写 however 的对手；therefore 那一组连大小写都不归一，句首写 Therefore 白搭。
		 3. 收益是零成本、可重放、不额外调模型；代价是这个分数只能当排序提示，不能当质量证明，而下游的胜出判定正是拿它当唯一依据。
	*/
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
		/*
			[CH18][★核心] 投票在这里不是投票：没有任何辩手给别人投票，每个人按自己的置信度给自己记一笔，所谓票数就是置信度乘一百。
			 1. 于是投票与「选置信度最高的」是同一个算法，只是多返回一张表；这张表被放进结果里，看上去像有群众基础，实际是自评分。
			 2. 唯一真正做选择的还是那行比大小，票数表不参与决策——它在结果结构里存在，但在任何分支里都没被读过。
			 3. 收益是接口形状完整，将来换成真的互投时调用方不用改；风险是读代码的人会把票数当成共识强度，拿它做阈值判断。
		*/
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
	/*
		[CH18][!防学歪] 结论不是辩出来的，是拼出来的：选置信度最高的那份立场原文，加上最多五条从各立场里抽出的要点，套一句「关于某问题的辩论结果」的抬头。
		 1. 也就是说最终结论里没有任何一次模型综合：主持人是空壳、投票是自评、综合是字符串拼接；整条链上唯一产生新文本的地方是辩手自己。
		 2. 照抄会得到一个看起来完整、实际只是「嗓门最大的那个人说了什么」的结论，而且它无法回答「为什么不是另一个」——没有裁决理由，只有胜负。
		 3. 标准做法是让收敛真的发生：要么一次带全部立场的综合调用并强制输出裁决理由，要么用结构化评分表逐项打分再合成；字符串拼接只能当降级路径，不能当主路径。
	*/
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
