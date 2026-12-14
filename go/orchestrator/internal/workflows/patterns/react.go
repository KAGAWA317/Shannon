package patterns

import (
	"fmt"
	"maps"
	"strings"
	"time" // Used for activity timeout durations 注：用于 activity 超时时长

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/agents"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	imodels "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/models"
	pricing "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/streaming"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/util"
	wopts "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
)

// ReactConfig controls the Reason-Act-Observe loop behavior
// ReactConfig 控制 Reason-Act-Observe 循环的行为
type ReactConfig struct {
	MaxIterations     int // Maximum number of ReAct loops 注：ReAct 循环的最大次数
	MinIterations     int // Minimum iterations before allowing completion 注：允许完成前的最小迭代次数
	ObservationWindow int // How many recent observations to consider 注：参与推理的最近观测条数
	MaxObservations   int // Maximum observations to keep 注：保留的观测上限
	MaxThoughts       int // Maximum thoughts to track 注：记录的 thoughts 上限
	MaxActions        int // Maximum actions to track 注：记录的 actions 上限
}

// ReactLoopResult contains the results of a ReAct execution
// ReactLoopResult 保存一次 ReAct 执行的结果
type ReactLoopResult struct {
	Thoughts     []string
	Actions      []string
	Observations []string
	FinalResult  string
	TotalTokens  int
	Iterations   int
	AgentResults []activities.AgentExecutionResult
}

// ReactLoop executes a Reason-Act-Observe loop for step-by-step problem solving.
// It alternates between reasoning about what to do next, taking actions, and observing results.
// ReactLoop 执行 Reason-Act-Observe 循环，逐步解决问题。
// 它在推理下一步做什么、采取行动、观测结果之间交替。
func ReactLoop(
	ctx workflow.Context,
	query string,
	baseContext map[string]any,
	sessionID string,
	history []string,
	config ReactConfig,
	opts Options,
) (*ReactLoopResult, error) {

	// [SG2:go6.react.loop-two-activities] 这个 workflow 的主循环是 ReactLoop：observations、thoughts、actions 只活在 workflow 内存，进程挂了靠 Event History 重放，不落数据库，TotalTokens 也不是单次调用用量。
	// 每轮 context 现拼：baseContext 打底，观测只取最近 ObservationWindow 条（由调用点传入，本文件不设默认值），thoughts 与 actions 整份带上，早期证据在这一步就被裁掉。
	// REASON 与 ACT 是两次独立 Activity、各落一次事件历史，却共用一份 ActivityOptions（5 分钟、最多 3 次）；重放不会重复调模型，但内层 Python 跑了几轮、失败几次，Go 侧看不到。
	// [SG2:go6.react.context-rebuilt-per-round] 每轮送给模型的 context 都是现拼的：底稿来自 baseContext，增量只有 observations、thoughts、actions 三个切片，观测只取最近 ObservationWindow 条；以为 context 会跨轮累积的人，会去别处找早期证据，其实它在这一步就被裁掉了。
	// 调用点传的是 config.ObservationWindow，本文件不设默认值；同一轮里 observations 只按窗口取一次，thoughts 与 actions 是整份切片，所以 prompt 体积主要由后两者决定，长任务真正先撞上限的是它们。
	// [SG2:go6.react.two-independent-activities] 一轮里的 REASON 与 ACT 是两次独立 Activity，各自落一次 Event History，超时与重试却共用同一份 ActivityOptions（StartToCloseTimeout 5 分钟、MaximumAttempts 3）；以为每阶段能单独调超时的人，去配置里会找不到入口。
	// 崩溃后从最后一次 Activity 结果重放，模型不会被重复调用；代价是 Go 侧只拿到两次调用的结果，内层 Python 跑了几轮工具、失败几次都看不到，只能在 ACT 的错误或观测文本里间接推断。
	logger := workflow.GetLogger(ctx)

	// Set activity options
	// 设置 activity 选项
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	// Initialize state
	// 初始化状态
	var observations []string
	var thoughts []string
	var actions []string
	totalTokens := 0
	iteration := 0
	toolExecuted := false

	// Default minimum iterations to 1 if unset to keep backwards compatibility
	// 未设置时把最小迭代次数默认为 1，以保持向后兼容
	if config.MinIterations <= 0 {
		config.MinIterations = 1
	}

	isResearch := false
	if baseContext != nil {
		if util.GetContextBool(baseContext, "force_research") {
			isResearch = true
		} else if rs, ok := baseContext["research_strategy"].(string); ok && strings.TrimSpace(rs) != "" {
			isResearch = true
		}
	}

	// Main Reason-Act-Observe loop
	// 主 Reason-Act-Observe 循环
	var agentResults []activities.AgentExecutionResult

	// Get workflow ID for SSE events
	// 获取 workflow ID，用于 SSE 事件
	wfID := workflow.GetInfo(ctx).WorkflowExecution.ID
	if baseContext != nil {
		if p, ok := baseContext["parent_workflow_id"].(string); ok && p != "" {
			wfID = p
		}
	}

	for iteration < config.MaxIterations {
		logger.Info("ReAct iteration",
			"iteration", iteration+1,
			"observations_count", len(observations),
		)

		// [SG2:go6.react.maxiterations-only-hard-cut] 循环唯一的硬边界是 for 上的 iteration < config.MaxIterations；iteration++ 写在 ACT 的成败分支之外，失败那轮也加一，所以不会卡在同一轮空转。
		// 轮次耗尽时没有告警也没有降级，直接进收尾合成，用户拿到的是基于残缺观测的完整答案；totalTokens 只在 REASON/ACT/收尾三处累加，从不与预算比较，没有 TokenBudget 硬停止。
		// 循环体没有按预算、耗时或进展提前退出的分支，只有 canComplete 与 shouldStopReactLoop 两处 break；workflow 被人工 reset 时计数归零、已攒观测作废。
		// [SG2:go6.react.loop-single-for-no-shrink] 循环体内没有任何基于预算、耗时或进展的收缩分支：三阶段是固定的顺序执行，能提前离开的只有 canComplete 与 shouldStopReactLoop 两处 break；以为有预算或超时保护的人，会去别处找开关。
		// 轮次计数和 thoughts/actions/observations 三个切片都在 workflow 内存里，靠事件历史重放恢复；workflow 被人工 reset 时计数归零、已攒的观测作废，而 Activity 那一侧不留任何跨轮状态。
		reasonerID := agents.GetAgentName(wfID, iteration*2)
		actorID := agents.GetAgentName(wfID, iteration*2+1)

		// Emit iteration progress
		// 发出迭代进度
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       "PROGRESS",
			AgentID:    "react",
			Message:    activities.MsgReactIteration(iteration+1, config.MaxIterations),
			Timestamp:  workflow.Now(ctx),
		})

		// Phase 1: REASON - Think about what to do next
		// 阶段 1：REASON——思考下一步做什么
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       "AGENT_STARTED",
			AgentID:    reasonerID,
			Message:    activities.MsgReactReasoning(),
			Timestamp:  workflow.Now(ctx),
		})

		// [SG2:go6.react.observation-window-tail-cut] 观测窗口只做尾部截取：getRecentObservations 在条数超过 window 时取最后 window 条，不够就原样返回，不做摘要也不打标记，循环自己不知道丢过什么。
		// 裁掉的是送进 prompt 的那一份，observations 切片本身还在继续增长，所以后面按条数做的总数截断（100 条）和这里各算各的；窗口值由调用方传 config.ObservationWindow，本文件里没有默认值。
		reasonContext := make(map[string]any)
		maps.Copy(reasonContext, baseContext)
		reasonContext["query"] = query
		// [SG2:go6.react.reasoncontext-shallow-copy] 每轮的 reasonContext 是新建的 map，却只用 maps.Copy 拷 baseContext 的顶层键：嵌套的 map 和切片仍与上游共用同一份底层数据，往里写会改到调用方的 baseContext。
		// 同一处还定了三份增量的传法：observations 走 getRecentObservations 的窗口切片，thoughts 与 actions 是整份切片直接塞进去，所以「想过什么」比「看到什么」留得久，长任务的早期证据只可能在观测这一路被裁掉。
		reasonContext["observations"] = getRecentObservations(observations, config.ObservationWindow)
		reasonContext["thoughts"] = thoughts
		reasonContext["actions"] = actions
		reasonContext["iteration"] = iteration

		reasonQuery := fmt.Sprintf(
			"REASON (1–2 sentences) about the single next action for: %s\nConstraints:\n- Keep response in the same language as the user's query.\n- State exactly what to do, why it's needed, and expected outcome.\n- If external information is required, say 'search'.\nContext: Previous observations: %v",
			query,
			getRecentObservations(observations, config.ObservationWindow),
		)

		var reasonResult activities.AgentExecutionResult
		var err error

		// Execute reasoning with optional budget
		// 在可选 budget 限制下执行推理
		if opts.BudgetAgentMax > 0 {
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if p, ok := reasonContext["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
			err = workflow.ExecuteActivity(ctx,
				constants.ExecuteAgentWithBudgetActivity,
				activities.BudgetedAgentInput{
					AgentInput: activities.AgentExecutionInput{
						Query:            reasonQuery,
						AgentID:          reasonerID,
						Context:          reasonContext,
						Mode:             "standard",
						SessionID:        sessionID,
						UserID:           opts.UserID,
						History:          history,
						ParentWorkflowID: wid,
					},
					MaxTokens: opts.BudgetAgentMax,
					UserID:    opts.UserID,
					TaskID:    wid,
					ModelTier: opts.ModelTier,
				}).Get(ctx, &reasonResult)
		} else {
			// Determine parent workflow for streaming correlation
			// 确定用于流式关联的父 workflow
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if p, ok := reasonContext["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
			err = workflow.ExecuteActivity(ctx,
				"ExecuteAgent",
				activities.AgentExecutionInput{
					Query:            reasonQuery,
					AgentID:          reasonerID,
					Context:          reasonContext,
					Mode:             "standard",
					SessionID:        sessionID,
					UserID:           opts.UserID,
					History:          history,
					ParentWorkflowID: wid,
				}).Get(ctx, &reasonResult)
		}

		if err != nil {
			// [SG2:go6.react.observations-double-fed] 同一批观测一轮进两次：一次作为 reasonContext 的 observations 字段，一次被 %v 格式化到 reasonQuery 结尾；下游把前者追加到 system 尾部、后者当 user 消息，按 token 估算会少算一半。
			// 代价是同一批观测付两遍 token，窗口调大就是双倍上下文；格式化那份带方括号和空格，观测里的指令性文本会原文出现在 user 消息里，注入面比结构化字段更大。
			// 预算也不是循环预算：opts.BudgetAgentMax 只作为单次调用的 MaxTokens 下传，跨轮没有累计上限；被截断时 TokensUsed 记的是上限而非实际用量，TotalTokens 既不是账单也不代表真实消耗。
			// [SG2:go6.react.budget-is-per-call] 这里的预算不是循环预算：opts.BudgetAgentMax 只作为单次调用的 MaxTokens 传下去，budget.go 再把它写进 Context["max_tokens"] 并据此截断这一次返回的 TokensUsed，跨轮没有累计上限。
			// 由此有两个误判点：轮次多时总消耗可以远超这个数；被截断时 TokensUsed 记的是上限而不是实际用量，react 把这几个数累加成 TotalTokens，于是它既不是账单也不代表真实消耗。
			logger.Error("Reasoning failed", "error", err)
			break
		}

		// Emit reasoning complete
		// 发出推理完成事件
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       "AGENT_COMPLETED",
			AgentID:    reasonerID,
			Message:    activities.MsgReactReasoningDone(),
			Timestamp:  workflow.Now(ctx),
		})

		// [SG2:go6.react.reason-two-channels] 推理请求把两份上下文塞进同一个 AgentExecutionInput：reasonContext 走结构化 Context，reasonQuery 走 Query 字符串，History 另走一路。
		// 这条分支没有任何长度或预算检查：它是 BudgetAgentMax<=0 的无预算路径，超长 query 会原样跨进程带到 provider。
		// 唯一的保底处理在 Python 侧：MAX_PROMPT_CHARS=1_000_000 的软上限作用在组装后的 prompt 正文，超出时 query 被静默截到约 1K 字符，不报错。
		thoughts = append(thoughts, reasonResult.Response)
		// Trim thoughts if exceeding limit
		// thoughts 超过上限时裁剪
		if len(thoughts) > config.MaxThoughts {
			thoughts = thoughts[len(thoughts)-config.MaxThoughts:]
		}
		totalTokens += reasonResult.TokensUsed
		// Record token usage for the reasoner step
		// Avoid double-recording when budgeted execution already recorded usage inside the activity
		// 记录 reasoner 步骤的 token 用量
		// budgeted 执行已在 activity 内部记录过用量，避免重复记录
		if opts.BudgetAgentMax <= 0 {
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if baseContext != nil {
				if p, ok := baseContext["parent_workflow_id"].(string); ok && p != "" {
					wid = p
				}
			}
			inTok := reasonResult.InputTokens
			outTok := reasonResult.OutputTokens
			if inTok == 0 && outTok == 0 && reasonResult.TokensUsed > 0 {
				inTok = reasonResult.TokensUsed * 6 / 10
				outTok = reasonResult.TokensUsed - inTok
			}
			// Fallbacks for missing model/provider
			// model/provider 缺失时的兜底
			model := reasonResult.ModelUsed
			if strings.TrimSpace(model) == "" {
				if m := pricing.GetPriorityOneModel(opts.ModelTier); m != "" {
					model = m
				}
			}
			provider := reasonResult.Provider
			if strings.TrimSpace(provider) == "" {
				provider = imodels.DetectProvider(model)
			}
			recCtx := wopts.WithTokenRecordOptions(ctx)
			_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
				UserID:       opts.UserID,
				SessionID:    sessionID,
				TaskID:       wid,
				AgentID:      reasonerID,
				Model:        model,
				Provider:     provider,
				InputTokens:  inTok,
				OutputTokens: outTok,
				Metadata:     map[string]any{"phase": "react_reason"},
			}).Get(recCtx, nil)
			wopts.RecordToolCostEntries(ctx, reasonResult, opts.UserID, sessionID, wid)
		}

		// Check if reasoning indicates completion
		// 检查推理是否表示已完成
		// [SG2:go6.react.completion-two-gates] 停不停先看模型自述、再由代码复核：isTaskComplete 在 REASON 的回答里做英文子串匹配，命中后还要依次过三道否决——MinIterations（iteration+1 小于它就直接打回）、研究证据门、零观测门。
		// 判定完全建立在措辞上：换一句提示词就能改变循环长度，而三道否决只看计数不看质量，所以「复核通过」不等于答案完整；反过来模型用中文说完成了也命中不了那张英文表，出口只能靠轮次耗尽或无进展刹车。
		canComplete := isTaskComplete(reasonResult.Response)
		if canComplete {
			// Enforce minimum iterations
			// 强制满足最小迭代次数
			if iteration+1 < config.MinIterations {
				logger.Info("Completion deferred due to MinIterations",
					"iteration", iteration+1,
					"min_iterations", config.MinIterations,
				)
				canComplete = false
			}
			// Research flows must produce evidence before stopping
			// 研究流程必须产出证据后才能停止
			if isResearch && (!toolExecuted || len(observations) == 0) {
				logger.Info("Completion deferred to collect research evidence",
					"iteration", iteration+1,
					"tool_executed", toolExecuted,
					"observations", len(observations),
				)
				canComplete = false
			}
			// Avoid stopping with zero observations in any flow
			// 任何流程都避免在零观测的情况下停止
			if len(observations) == 0 && len(actions) == 0 {
				logger.Info("Completion deferred because no observations/actions recorded",
					"iteration", iteration+1,
				)
				canComplete = false
			}
		}

		if canComplete {
			logger.Info("Task marked complete by reasoning",
				"iteration", iteration+1,
			)
			break
		}

		// Phase 2: ACT - Execute the planned action
		// 阶段 2：ACT——执行计划中的动作
		// [SG2:go6.react.research-evidence-veto] 研究模式下模型说完成也不算数：isResearch 为真时必须 toolExecuted 且 observations 非空，否则 canComplete 被打回 false；toolExecuted 只在 ACT 成功且 hasSuccessfulToolExecution 认出一条 Success 的工具执行时置位。
		// 这道门只回答「有没有跑过工具」，不回答「跑得够不够」——一次成功的搜索配一段编造也能过；反过来工具全失败时它永远不放行，任务只能靠轮次耗尽或无进展刹车退出，而不是拿到一个明确的「证据不足」。
		actionContext := make(map[string]any)
		maps.Copy(actionContext, baseContext)
		actionContext["query"] = query
		actionContext["current_thought"] = reasonResult.Response
		actionContext["observations"] = getRecentObservations(observations, config.ObservationWindow)

		// Let LLM decide tools - no pattern matching
		// The agent will select appropriate tools based on the action query
		// 由 LLM 决定 tools——不做 pattern matching
		// agent 会依据 action query 选择合适的 tools
		var suggestedTools []string
		// Bias toward web_search + web_fetch when running in research mode to ensure citations
		// The LLM can use web_search to find sources, then web_fetch to read full content
		// For non-research tasks, enable python_executor for computation tasks
		// tool 由 LLM 自行选择，不做 pattern matching；研究 mode 下偏向 web_search + web_fetch 以保证引用，
		// 非研究场景则启用 python_executor 以支持计算。
		if baseContext != nil {
			if util.GetContextBool(baseContext, "force_research") {
				suggestedTools = []string{"web_search", "web_fetch", "python_executor"}
			} else if rs, ok := baseContext["research_strategy"].(string); ok && strings.TrimSpace(rs) != "" {
				suggestedTools = []string{"web_search", "web_fetch", "python_executor"}
			} else {
				// Enable python_executor for general tasks to allow real code execution
				// This prevents hallucination where LLM writes <tool_call> as text
				// Note: Firecracker VM has no network; only pure computation works
				// 启用 python_executor 让 LLM 真正执行代码，避免它把 <tool_call> 当文本写出（幻觉）；
				// 注意 Firecracker VM 无网络，只能做纯计算。
				suggestedTools = []string{"python_executor"}
			}
		} else {
			// Fallback: enable python_executor even if baseContext is nil
			// 兜底：即使 baseContext 为 nil 也启用 python_executor
			suggestedTools = []string{"python_executor"}
		}

		// [SG2:go6.react.hardcoded-tool-whitelist] 每轮的工具清单是 Go 里写死的三分支：force_research 为真、或 research_strategy 非空，给 web_search + web_fetch + python_executor；其余情况（含 baseContext 为 nil）只给 python_executor，去配置里找工具开关会一无所获。
		// 分支在循环体内、每轮重算一次，加一个工具要改这里并重新发版；清单一路传到 Python 变成 effective_allowed_tools，与可用工具取交集后若为空，模型就退化成不带工具的纯聊天，而 Go 侧收不到任何提示。
		actionQuery := ""
		if isResearch {
			// Research mode: be explicit about tool usage and reporting
			// Build quoted queries and site filters from context when available
			// 研究模式：明确要求 tool 的使用与汇报
			// 有上下文时据此构造带引号的 query 与 site 过滤
			quoted := ""
			if eq, ok := actionContext["exact_queries"]; ok {
				switch t := eq.(type) {
				case []string:
					if len(t) > 0 {
						quoted = strings.Join(t, " OR ")
					}
				case []any:
					parts := make([]string, 0, len(t))
					for _, it := range t {
						if s, ok := it.(string); ok && s != "" {
							parts = append(parts, s)
						}
					}
					if len(parts) > 0 {
						quoted = strings.Join(parts, " OR ")
					}
				}
			}
			domains := ""
			if od, ok := actionContext["official_domains"]; ok {
				switch t := od.(type) {
				case []string:
					if len(t) > 0 {
						// Create new slice to avoid mutating the original context
						// 新建 slice，避免修改原始 context
						prefixed := make([]string, len(t))
						for i, d := range t {
							prefixed[i] = fmt.Sprintf("site:%s", d)
						}
						domains = strings.Join(prefixed, " OR ")
					}
				case []any:
					parts := []string{}
					for _, it := range t {
						if s, ok := it.(string); ok && s != "" {
							parts = append(parts, fmt.Sprintf("site:%s", s))
						}
					}
					if len(parts) > 0 {
						domains = strings.Join(parts, " OR ")
					}
				}
			}
			disamb := ""
			if dt, ok := actionContext["disambiguation_terms"]; ok {
				switch t := dt.(type) {
				case []string:
					if len(t) > 0 {
						disamb = strings.Join(t, ", ")
					}
				case []any:
					parts := []string{}
					for _, it := range t {
						if s, ok := it.(string); ok && s != "" {
							parts = append(parts, s)
						}
					}
					if len(parts) > 0 {
						disamb = strings.Join(parts, ", ")
					}
				}
			}

			searchLine := fmt.Sprintf("Use web_search with queries: %s", quoted)
			if quoted == "" {
				searchLine = fmt.Sprintf("Use web_search to find authoritative information about: %s", query)
			}
			if domains != "" {
				searchLine += fmt.Sprintf("; prefer domains (%s)", domains)
			}
			if disamb != "" {
				searchLine += fmt.Sprintf("; add disambiguation: %s", disamb)
			}

			actionQuery = fmt.Sprintf(
				"ACT on this plan: %s\n\nIMPORTANT:\n- %s\n- For web_search parameters: search_type ∈ {neural|keyword|auto} (default 'auto' if unsure); category ∈ {company|research paper|news|pdf|github|tweet|personal site|linkedin|financial report}; NEVER leave category blank. If the query targets a specific domain (site:example.com or explicit host), default category=personal site; otherwise pick the closest match.\n- After web_search, run web_fetch on the selected URLs to read content before summarizing; do not summarize from snippets alone.\n- Execute NOW and return findings in the SAME language as the user's query.\n- For each source used, include a 1–2 sentence summary plus Title and URL inline.\n- Keep the action atomic.\n- Do NOT include a '## Sources' section (the system will append Sources).",
				reasonResult.Response,
				searchLine,
			)
		} else {
			actionQuery = fmt.Sprintf(
				"ACT on this plan: %s\nConstraints:\n- Execute the next step with available tools.\n- Keep response in the SAME language as the user's query.\n- Keep actions atomic. If you used a tool that fetched information, add a brief 1–2 sentence summary of the key finding.",
				reasonResult.Response,
			)
		}

		// Emit acting started
		// 发出 action 开始事件
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       "AGENT_STARTED",
			AgentID:    actorID,
			Message:    activities.MsgReactActing(),
			Timestamp:  workflow.Now(ctx),
		})

		var actionResult activities.AgentExecutionResult

		// Execute action with optional budget
		// 在可选 budget 限制下执行 action
		if opts.BudgetAgentMax > 0 {
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if p, ok := actionContext["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
			err = workflow.ExecuteActivity(ctx,
				constants.ExecuteAgentWithBudgetActivity,
				activities.BudgetedAgentInput{
					AgentInput: activities.AgentExecutionInput{
						Query:            actionQuery,
						AgentID:          actorID,
						Context:          actionContext,
						Mode:             "standard",
						SessionID:        sessionID,
						UserID:           opts.UserID,
						History:          history,
						SuggestedTools:   suggestedTools,
						ParentWorkflowID: wid,
					},
					MaxTokens: opts.BudgetAgentMax,
					UserID:    opts.UserID,
					TaskID:    wid,
					ModelTier: opts.ModelTier,
				}).Get(ctx, &actionResult)
		} else {
			// Determine parent workflow for streaming correlation
			// 确定用于流式关联的父 workflow
			wid := workflow.GetInfo(ctx).WorkflowExecution.ID
			if p, ok := actionContext["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
			err = workflow.ExecuteActivity(ctx,
				"ExecuteAgent",
				activities.AgentExecutionInput{
					Query:            actionQuery,
					AgentID:          actorID,
					Context:          actionContext,
					Mode:             "standard",
					SessionID:        sessionID,
					UserID:           opts.UserID,
					History:          history,
					SuggestedTools:   suggestedTools,
					ParentWorkflowID: wid,
				}).Get(ctx, &actionResult)
		}

		if err != nil {
			logger.Error("Action execution failed", "error", err)
			// [SG2:go6.react.act-error-as-observation] ACT 的 .Get 返回 error 时，Activity 已按 MaximumAttempts 3 重试完并最终失败；workflow 不上抛，把错误包成一条 "Error: …" 观测追加进切片，照常进下一轮。
			// 重试粒度是整次 Activity（含内层所有工具调用），不是单个工具；失败原因以自然语言混进观测，下一轮 REASON 读到的是文本而非错误码，此前已执行的副作用不回滚。
			// 观测载体是字符串，工具输出 "Action result: …"、失败 "Error: …"、模型自己的话都进同一个 []string，没有来源字段，只能靠前缀区分来源。
			// [SG2:go6.react.observation-is-string] 回灌的载体是字符串：工具输出变成 "Action result: …"、失败变成 "Error: …"，两者与模型自己说过的话都追加进同一个 []string，提示词不需要为来源写分支。
			// 代价是观测没有来源字段——想回答「这条证据是哪个工具在第几轮产出的」只能回头翻事件历史；观测里的指令性文本也会原样进入下一轮 prompt，与工具结果的边界只靠这句前缀区分。
			observations = append(observations, fmt.Sprintf("Error: %v", err))
			// Continue to next iteration to try recovery
			// 进入下一轮迭代尝试恢复
		} else {
			// Emit acting complete
			// 发出 action 完成事件
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       "AGENT_COMPLETED",
				AgentID:    actorID,
				Message:    activities.MsgReactActingDone(),
				Timestamp:  workflow.Now(ctx),
			})

			// Track whether any tool actually executed successfully
			// 记录是否有 tool 真正执行成功
			if hasSuccessfulToolExecution(actionResult.ToolExecutions) {
				toolExecuted = true
			}

			// Always track tokens and tool executions for citations
			// 始终记录 tokens 与 tool 执行情况，供引用使用
			totalTokens += actionResult.TokensUsed
			agentResults = append(agentResults, actionResult)

			// Skip recording empty action responses (treat as no-op)
			// 空 action 响应不记录（视为 no-op）
			if strings.TrimSpace(actionResult.Response) != "" {
				// Remove base64 screenshot data from actions (already emitted to UI)
				// 从 actions 中移除 base64 截图数据（已发给 UI）
				truncatedAction := truncateBase64Images(actionResult.Response)
				actions = append(actions, truncatedAction)
				// Trim actions if exceeding limit
				// actions 超过上限时裁剪
				if len(actions) > config.MaxActions {
					actions = actions[len(actions)-config.MaxActions:]
				}
				// Phase 3: OBSERVE - Record and analyze the result
				// Remove base64 screenshot data to prevent context overflow
				// Screenshots are already emitted to UI via TOOL_OBSERVATION events
				// 阶段 3：OBSERVE——记录并分析结果
				// 移除 base64 截图数据，防止 context 溢出
				// 截图已通过 TOOL_OBSERVATION event 发给 UI
				// [SG2:go6.react.observation-no-size-cap] 写入观测前没有大小上限：唯一的处理是 truncateBase64Images，而它只认 `"screenshot": "` 与 `"screenshot":"` 两个键名、且 base64 长度超过 500 才替换，网页正文、日志、代码输出一律原样留下。
				// 一条抓取结果就能把下一轮 prompt 顶过窗口，Go 侧在这里不看 token 也不截断，模型要么被上游截断、要么注意力被这一条淹没；这同一条还会被格式化进 reasonQuery 再进一次，体积翻倍。
				observation := fmt.Sprintf("Action result: %s", truncatedAction)
				observations = append(observations, observation)
			} else {
				logger.Warn("Empty action response; skipping record",
					"iteration", iteration+1,
					"agent_id", actorID,
				)
			}

			// Keep only recent observations to prevent memory growth
			// 只保留最近的观测，防止内存增长
			if len(observations) > config.MaxObservations {
				// Create a summary of oldest observations
				// 为最旧的观测生成摘要
				// [SG2:go6.react.observation-cap-drift] 观测总数超过 config.MaxObservations 时，把最旧的丢成一行 "[N older observations truncated]"：N 取 len-MaxObservations+1，占位串固定放第 0 位，后面接最后 MaxObservations-1 条真观测。
				// 占位串本身也占一条，每次溢出丢的是「上一次的占位串 + 一条真观测」；N 由同一个长度差算出，Max=100 时恒为 2，既不累加也不反映真实丢弃量，拿这个数字估算丢了多少会严重低估。
				oldCount := len(observations) - config.MaxObservations + 1
				summary := fmt.Sprintf("[%d older observations truncated]", oldCount)
				observations = append([]string{summary}, observations[len(observations)-config.MaxObservations+1:]...)
			}

			// Record token usage for the action step
			// Avoid double-recording when budgeted execution already recorded usage inside the activity
			// 记录 action 步骤的 token 用量
			// budgeted 执行已在 activity 内部记录过用量，避免重复记录
			if opts.BudgetAgentMax <= 0 {
				wid := workflow.GetInfo(ctx).WorkflowExecution.ID
				if p, ok := actionContext["parent_workflow_id"].(string); ok && p != "" {
					wid = p
				}
				inTok := actionResult.InputTokens
				outTok := actionResult.OutputTokens
				if inTok == 0 && outTok == 0 && actionResult.TokensUsed > 0 {
					inTok = actionResult.TokensUsed * 6 / 10
					outTok = actionResult.TokensUsed - inTok
				}
				// Fallbacks for missing model/provider
				// model/provider 缺失时的兜底
				model := actionResult.ModelUsed
				if strings.TrimSpace(model) == "" {
					if m := pricing.GetPriorityOneModel(opts.ModelTier); m != "" {
						model = m
					}
				}
				provider := actionResult.Provider
				if strings.TrimSpace(provider) == "" {
					provider = imodels.DetectProvider(model)
				}
				recCtx := wopts.WithTokenRecordOptions(ctx)
				_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
					UserID:       opts.UserID,
					SessionID:    sessionID,
					TaskID:       wid,
					AgentID:      actorID,
					Model:        model,
					Provider:     provider,
					InputTokens:  inTok,
					OutputTokens: outTok,
					Metadata:     map[string]any{"phase": "react_action"},
				}).Get(recCtx, nil)
				wopts.RecordToolCostEntries(ctx, actionResult, opts.UserID, sessionID, wid)
			}

			logger.Info("Observation recorded",
				"iteration", iteration+1,
				"total_observations", len(observations),
			)
		}

		iteration++

		// Check for early termination based on multiple criteria
		// 按多个判据检查是否提前终止
		if shouldStopReactLoop(observations, thoughts, agentResults, iteration) {
			logger.Info("Early termination criteria met",
				"iteration", iteration,
				"total_agent_results", len(agentResults),
			)
			break
		}
	}

	// Emit loop completed
	// 发出循环完成事件
	streaming.Get().Publish(wfID, streaming.Event{
		WorkflowID: wfID,
		Type:       "PROGRESS",
		AgentID:    "react",
		Message:    activities.MsgReactLoopDone(),
		Timestamp:  workflow.Now(ctx),
	})

	// Final synthesis of all observations and actions
	// 对全部观测与动作做最终综合
	// [SG2:go6.react.early-stop-call-site] 每轮末尾无条件问一次要不要提前收，问的时候 iteration 已经自增过，所以「至少两轮」的门槛实际要求跑完两整轮；命中就 break，直接跳去收尾合成。
	// 命中的日志只有一条 Early termination criteria met，只带 iteration 和 total_agent_results，不写是哪条判据命中——正常收工和误判提前收在日志里长得一模一样，事后只能靠重放猜。
	logger.Info("Synthesizing final result from ReAct loops")

	synthesisQuery := fmt.Sprintf(
		"Synthesize the final answer for: %s\nThoughts: %v\nActions: %v\nObservations: %v",
		query,
		thoughts,
		actions,
		observations,
	)

	var finalResult activities.AgentExecutionResult

	// Execute final synthesis with optional budget
	// 在可选 budget 限制下执行最终综合
	if opts.BudgetAgentMax > 0 {
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if baseContext != nil {
			if p, ok := baseContext["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		err := workflow.ExecuteActivity(ctx,
			constants.ExecuteAgentWithBudgetActivity,
			activities.BudgetedAgentInput{
				AgentInput: activities.AgentExecutionInput{
					Query:            synthesisQuery,
					AgentID:          "react-synthesizer",
					Context:          baseContext,
					Mode:             "standard",
					SessionID:        sessionID,
					UserID:           opts.UserID,
					History:          history,
					ParentWorkflowID: wid,
				},
				MaxTokens: opts.BudgetAgentMax,
				UserID:    opts.UserID,
				TaskID:    wid,
				ModelTier: opts.ModelTier,
			}).Get(ctx, &finalResult)

		if err != nil {
			return nil, fmt.Errorf("final synthesis failed: %w", err)
		}
	} else {
		// Determine parent workflow for streaming correlation
		// 确定用于流式关联的父 workflow
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if baseContext != nil {
			if p, ok := baseContext["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		err := workflow.ExecuteActivity(ctx,
			"ExecuteAgent",
			activities.AgentExecutionInput{
				Query:            synthesisQuery,
				AgentID:          "react-synthesizer",
				Context:          baseContext,
				Mode:             "standard",
				SessionID:        sessionID,
				UserID:           opts.UserID,
				History:          history,
				ParentWorkflowID: wid,
			}).Get(ctx, &finalResult)

		if err != nil {
			return nil, fmt.Errorf("final synthesis failed: %w", err)
		}
	}

	totalTokens += finalResult.TokensUsed
	agentResults = append(agentResults, finalResult)

	// Record token usage for the react-synthesizer step
	// Avoid double-recording when budgeted execution already recorded usage inside the activity
	// 记录 react-synthesizer 步骤的 token 用量
	// budgeted 执行已在 activity 内部记录过用量，避免重复记录
	if opts.BudgetAgentMax <= 0 {
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if baseContext != nil {
			if p, ok := baseContext["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		// [SG2:go6.react.synthesis-once-at-end] 收尾是循环之后的又一次 LLM 调用：prompt 由原问题 + 全部 thoughts + 全部 actions + 全部 observations 一次拼成，这里不做二次截断，长任务很容易把上下文顶爆。
		// 与 ACT 失败不同，收尾失败直接 return error 让整个 workflow 失败（两个分支都是 final synthesis failed），不会降级成观测；合成用的是同一个 ModelTier，想给「写作」单独选模型在这里没有开关。
		inTok := finalResult.InputTokens
		outTok := finalResult.OutputTokens
		if inTok == 0 && outTok == 0 && finalResult.TokensUsed > 0 {
			inTok = finalResult.TokensUsed * 6 / 10
			outTok = finalResult.TokensUsed - inTok
		}
		// Fallbacks for missing model/provider
		// model/provider 缺失时的兜底
		model := finalResult.ModelUsed
		if strings.TrimSpace(model) == "" {
			if m := pricing.GetPriorityOneModel(opts.ModelTier); m != "" {
				model = m
			}
		}
		provider := finalResult.Provider
		if strings.TrimSpace(provider) == "" {
			provider = imodels.DetectProvider(model)
		}
		recCtx := wopts.WithTokenRecordOptions(ctx)
		_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
			UserID:       opts.UserID,
			SessionID:    sessionID,
			TaskID:       wid,
			AgentID:      "react-synthesizer",
			Model:        model,
			Provider:     provider,
			InputTokens:  inTok,
			OutputTokens: outTok,
			Metadata:     map[string]any{"phase": "react_synth"},
		}).Get(recCtx, nil)
		wopts.RecordToolCostEntries(ctx, finalResult, opts.UserID, sessionID, wid)
	}

	return &ReactLoopResult{
		Thoughts:     thoughts,
		Actions:      actions,
		Observations: observations,
		FinalResult:  finalResult.Response,
		TotalTokens:  totalTokens,
		Iterations:   iteration,
		AgentResults: agentResults,
	}, nil
}

// Helper functions
// 辅助函数

// truncateBase64Images removes only base64 image data from observations/actions
// to prevent context overflow. Screenshots are already emitted to UI via TOOL_OBSERVATION events.
// This is safe for all workflows - only removes binary image data, not text content.
// 只移除观测/动作中的 base64 图片数据以防 context 溢出；截图已通过 TOOL_OBSERVATION event 发给 UI。
// 对所有 workflow 都安全：只删二进制图像数据，不动文本内容。
func truncateBase64Images(content string) string {
	// Check for base64 image data patterns (screenshots, images)
	// Common patterns: "screenshot": "iVBOR...", "image": "data:image/png;base64,..."
	// Only targets actual base64 data, not text descriptions
	// 检查 base64 图片数据特征（截图、图片）
	// 常见形式："screenshot": "iVBOR..."、"image": "data:image/png;base64,..."
	// 只针对真正的 base64 数据，不动文本描述
	base64Patterns := []string{
		`"screenshot": "`,
		`"screenshot":"`,
	}

	// [SG2:go6.react.result-not-just-totals] 返回给外层的并不只是汇总数字：ReactLoopResult 带着 thoughts、actions、observations 三个完整切片，加每轮一条 AgentExecutionResult（里面有 ToolExecutions 的工具名、入参、Success/Error），排障需要的过程数据其实都在。
	// 真正缺的是内层：Python 侧一个 Activity 里跑了几轮工具、每个工具重试了几次、被时间上限截断过没有，这些不进结构体；另外 Iterations 记的是完整跑完的轮数，模型在 REASON 里自述完成那一轮没走 iteration++，所以它会比实际问过模型的次数少一。
	result := content
	for _, pattern := range base64Patterns {
		for {
			idx := strings.Index(result, pattern)
			if idx == -1 {
				break
			}
			// Find the start of the base64 data
			// 定位 base64 数据的起始位置
			startIdx := idx + len(pattern)
			// Find the end (closing quote)
			// 定位结束位置（右引号）
			endIdx := strings.Index(result[startIdx:], `"`)
			if endIdx > 500 { // Only truncate if base64 is large (>500 chars = likely actual image) 注：仅当 base64 很大时才截断（>500 字符基本就是真图片）
				// Replace with placeholder, keeping JSON structure valid
				// 用占位符替换，保持 JSON 结构合法
				truncated := result[:startIdx] + "[SCREENSHOT_STORED_SEPARATELY]" + result[startIdx+endIdx:]
				result = truncated
			} else {
				break // Not a base64 image, stop processing this pattern 注：不是 base64 图片，停止处理该 pattern
			}
		}
	}

	return result
}

func getRecentObservations(observations []string, window int) []string {
	if len(observations) <= window {
		// [SG2:go6.react.base64-pattern-break] 这段只认两个字面量：`"screenshot": "` 与 `"screenshot":"`，命中后找右引号，只有长度超过 500 才换成 [SCREENSHOT_STORED_SEPARATELY]，其它图片键名（如 image/data:image）一律不动。
		// 关键在 else 分支：第一次命中的那处若不足 500 字符就直接 break 出内层循环，后面的截图再大也不会被处理——所以同一段文本里先出现一张小截图，就能让整段的大截图全部留在观测里。
		return observations
	}
	return observations[len(observations)-window:]
}

func hasSuccessfulToolExecution(exec []activities.ToolExecution) bool {
	for _, te := range exec {
		if te.Success {
			return true
		}
	}
	return false
}

func isTaskComplete(reasoning string) bool {
	// Simple heuristic - in production would use structured output or LLM
	// 简单启发式——生产环境应改用结构化输出或 LLM
	// [SG2:go6.react.complete-english-substrings] 完成判定是 8 个英文短语的 contains：task complete / problem solved / found the answer / successfully completed / objective achieved / goal reached / finished / done，全部小写后匹配。
	// 而 REASON 的提示词明确要求用用户的语言回答：中文任务说「已完成」一个都命中不了，这条出口等于关闭，循环只能靠轮次耗尽或无进展刹车退出；反向上 done、finished 是别的词的子串，not done yet、unfinished 都会被判成完成。
	lowerReasoning := strings.ToLower(reasoning)
	completionPhrases := []string{
		"task complete",
		"problem solved",
		"found the answer",
		"successfully completed",
		"objective achieved",
		"goal reached",
		"finished",
		"done",
	}

	for _, phrase := range completionPhrases {
		if strings.Contains(lowerReasoning, phrase) {
			return true
		}
	}
	return false
}

// Removed extractToolsFromReasoning - all tool selection is now LLM-driven
// to maintain consistency with the LLM-native architecture
// 已移除 extractToolsFromReasoning：tool 选择全部交给 LLM，以保持 LLM 原生架构的一致性。

// shouldStopReactLoop checks multiple criteria for early termination
// 提前终止判据：① 找到高置信解法；② 最近两轮结果相似（收敛）；③ 最近两轮没有新增引用/信息。
func shouldStopReactLoop(observations []string, thoughts []string, agentResults []activities.AgentExecutionResult, iteration int) bool {
	// Need at least 2 iterations to compare
	// 至少需要 2 轮迭代才能比较
	if iteration < 2 {
		return false
	}

	// Criterion 1: High confidence solution found
	// 判据 1：找到高置信解
	if hasHighConfidenceSolution(observations, thoughts) {
		return true
	}

	// Criterion 2: Last two iterations returned similar results (convergence)
	// 判据 2：最近两轮结果相似（收敛）
	var lastObs, prevObs string
	if len(observations) >= 2 {
		// [SG2:go6.react.early-stop-three-criteria] 提前收的判定是纯函数：输入只有 observations、thoughts、agentResults 三个切片和 iteration，不读时钟、不读外部状态、不额外调模型，所以重放时结论完全一致，也不产生费用。
		// 三条判据是或关系：观测里出现高置信解（hasHighConfidenceSolution）、最后两条观测相似（areSimilar）、最后两轮引用数相等且都大于零且观测长度比在 0.8–1.2；第三条要求两个引用数都非零，所以「一直是零」不算无进展。
		lastObs = observations[len(observations)-1]
		prevObs = observations[len(observations)-2]
		if areSimilar(lastObs, prevObs) {
			return true
		}
	}

	// Criterion 3: No new citations/information in last 2 iterations
	// 判据 3：最近两轮没有新增引用/信息
	if len(agentResults) >= 2 && len(observations) >= 2 {
		lastCitationCount := countCitations(agentResults[len(agentResults)-1])
		prevCitationCount := countCitations(agentResults[len(agentResults)-2])

		// If both iterations have citations and counts are the same, likely no new info
		// 两轮都有引用且数量相同时，很可能没有新增信息
		if lastCitationCount > 0 && prevCitationCount > 0 && lastCitationCount == prevCitationCount {
			// Also check if observation length is similar (not significantly more content)
			// 再检查观测长度是否相近（内容没有明显增多）
			if len(lastObs) > 0 && len(prevObs) > 0 {
				lengthRatio := float64(len(lastObs)) / float64(len(prevObs))
				if lengthRatio > 0.8 && lengthRatio < 1.2 {
					return true
				}
			}
		}
	}

	return false
}

func hasHighConfidenceSolution(observations []string, thoughts []string) bool {
	// Check if we have strong indicators of a solution
	// 检查是否存在明确的解法迹象
	if len(observations) == 0 || len(thoughts) == 0 {
		return false
	}

	// Look for success indicators in recent observations
	// 在最近的观测中寻找成功迹象
	// [SG2:go6.react.high-confidence-is-substring-scan] 这条判据不是复核模型的自述，而是扫观测文本：observations 与 thoughts 都非空时，只取最近 3 条观测，小写后找 success / correct / solved / answer is / found / comprehensive 六个词，命中任意一个就返回「找到解了」。
	// 于是「跑过工具但工具输出里带 success」可以直接终止循环，不需要 REASON 说过完成；反过来中文观测里写「成功」永远命中不了，这条判据对中文任务等于不存在，只剩相似度那条在起作用。
	recentObs := getRecentObservations(observations, 3)
	for _, obs := range recentObs {
		lowerObs := strings.ToLower(obs)
		if strings.Contains(lowerObs, "success") ||
			strings.Contains(lowerObs, "correct") ||
			strings.Contains(lowerObs, "solved") ||
			strings.Contains(lowerObs, "answer is") ||
			strings.Contains(lowerObs, "found") ||
			strings.Contains(lowerObs, "comprehensive") {
			return true
		}
	}

	return false
}

// areSimilar checks if two strings are similar (simple overlap check)
// areSimilar 判断两个字符串是否相似（简单重叠检查）
func areSimilar(s1, s2 string) bool {
	if s1 == s2 {
		return true
	}

	// Check length similarity first
	// 先检查长度是否相近
	// [SG2:go6.react.are-similar-word-overlap] 「两轮相似」是词面比较：先要求两条观测长度比在 0.5–2.0，再把两边小写按空格切词、只把长度大于 3 的词算进重叠，重叠率超过 0.7 就算相似，模板化输出很容易误命中。
	// 分母是第二条的全部词数（含被过滤掉的短词），所以短句、模板化开头、中英混排都会把比例压低或抬高：两段都只重复同一句套话会判相似而提前收工，中文没有空格切词则几乎永远算不相似，只能等轮次耗尽。
	len1, len2 := len(s1), len(s2)
	if len1 == 0 || len2 == 0 {
		return false
	}

	lengthRatio := float64(len1) / float64(len2)
	if lengthRatio < 0.5 || lengthRatio > 2.0 {
		return false
	}

	// Check for high word overlap
	// 检查词的重复度是否够高
	words1 := strings.Fields(strings.ToLower(s1))
	words2 := strings.Fields(strings.ToLower(s2))

	if len(words1) == 0 || len(words2) == 0 {
		return false
	}

	wordSet := make(map[string]bool)
	for _, w := range words1 {
		if len(w) > 3 { // Only consider words longer than 3 chars 注：只统计长度超过 3 的单词
			wordSet[w] = true
		}
	}

	overlap := 0
	for _, w := range words2 {
		if len(w) > 3 && wordSet[w] {
			overlap++
		}
	}

	// If >70% of significant words overlap, consider similar
	// 有效词重叠超过 70% 即视为相似
	overlapRatio := float64(overlap) / float64(len(words2))
	return overlapRatio > 0.7
}

// countCitations counts how many citations are in an agent result
// countCitations 统计 agent 结果中包含多少个引用
func countCitations(result activities.AgentExecutionResult) int {
	// [SG2:go6.react.citation-count-http-strings] 这条判据里的「引用数」只是 web_search 输出里 "http" 出现的次数：countCitations 只扫 Tool == "web_search" 且 Success 的执行，且 Output 必须能断言成 string，否则记 0。
	// 所以 web_fetch、python_executor 产出的链接一律不计，Output 是结构化 map 时也不计；两轮都是 0 时判据 3 不触发（要求双方都大于零），这意味着纯计算类任务永远不会被这条判据提前收掉。
	count := 0
	for _, toolExec := range result.ToolExecutions {
		if toolExec.Tool == "web_search" && toolExec.Success {
			// Rough estimate: count URLs in output
			// 粗略估计：统计输出中的 URL 数量
			if output, ok := toolExec.Output.(string); ok {
				count += strings.Count(output, "http")
			}
		}
	}
	return count
}
