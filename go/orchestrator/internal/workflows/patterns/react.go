/*
[CH02][导读] 全章主战场：一轮 = REASON + ACT 两次独立 Activity，observations 存在 workflow 内存里靠 Event History 重放。
 1. 角色：驱动循环、组装每轮 context、判终止、聚合 token、最后调一次 synthesis。
 2. 必看：ReactLoop（一轮两 Activity）、reasonContext 组装、canComplete 与三重刹车、suggestedTools 的硬编码、ACT 错误分支、synthesisQuery。
 3. 可跳过：truncateBase64Images、RecordToolCostEntries 与 token 记账、PROGRESS 事件发射。
 4. 上下游：上游是 strategies.ReactWorkflow；下游是 activities.ExecuteAgent（再进 Rust/Python）。
*/
/*
[CH07][导读] 循环里的上下文是每轮现拼的：底稿来自 baseContext，增量只有观测、思考、动作三个切片，窗口一截，早期证据就没了。
 1. 角色：ReactLoop 负责组装每轮送给模型的 query 与 context，并在动作执行之后把结果压成一条观测。
 2. 必看：162–174 的 reasonContext 与 reasonQuery（同一份观测带两遍）、605 行的总数截断、594 行的观测拼接（没有单条大小上限）。
 3. 可跳过：truncateBase64Images（846），它只处理两种 screenshot 键名。
 4. 上下游：上游 strategies.ReactWorkflow 传进来的 history 与 baseContext；下游 activities.ExecuteAgent → Rust → Python。
*/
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
/*
[CH02][★核心] 一轮拆成 REASON 与 ACT 两次 Activity，中间隔着一次 Event History 落盘。
 1. 机制：REASON 只产出「下一步做什么」的自然语言，ACT 带着 suggestedTools 去执行；两次调用各有独立的超时与重试。
 2. 收益：进程崩溃后从最后一次 Activity 结果重放，不会重复调用模型——这是把循环放进 Temporal 换来的。
 3. 代价：Go 只看到两次调用的结果，内层 Python 真正跑了几轮工具、失败了几次，它一概不知。
*/
/*
[CH32][导读] 这是本仓的 harness 主循环，本章只看骨架：三阶段怎么转、观测怎么回灌、什么时候提前收。
 1. 必看主干：ReactLoop 的 for 循环、ACT 之后写观测的两处、以及文件末尾的 shouldStopReactLoop。
 2. 可直接跳过：token 记账与计费埋点（ch02 已标）、观测窗口裁剪细节、base64 图片清理工具函数。
 3. 上游是 strategies/react.go 装配好的六个参数，下游是 activities 里的 ExecuteAgent 与 Rust 侧的工具执行。
 4. 读的时候盯住三件事：轮次边界在哪、失败怎么变成观测、谁有权判「可以停了」。
*/
func ReactLoop(
	ctx workflow.Context,
	query string,
	baseContext map[string]any,
	sessionID string,
	history []string,
	config ReactConfig,
	opts Options,
) (*ReactLoopResult, error) {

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

	/*
		[CH02][★核心] 这是唯一的硬边界，而 iteration 在 ACT 之后统一自增，失败也照样加一。
		 1. 细节：ACT 报错只是往 observations 塞一条 Error 文本，随后照常 iteration++，所以不会卡在同一轮死循环。
		 2. 后果：轮次耗尽时不做任何告警，直接进 synthesis，用户拿到的是「基于残缺观测的完整答案」。
		 3. 对照：书里的 TokenBudget 硬停止在代码里不存在——预算只作为单次调用的 max_tokens 传下去，totalTokens 只累加不比较。
	*/
	/*
		[CH32][★核心] 三阶段循环的全部控制流就是这一行 for，没有任何基于预算、耗时或进展的动态收缩。
		 1. 职责：每轮先跑 REASON（只给上下文、不给工具），再跑 ACT（给工具清单），然后把 ACT 的结果写成一条观测，下一轮拼进 prompt 再问一次。
		 2. 收益：REASON 与 ACT 是两次独立 Activity，各自落一次事件历史，所以能分开看到「模型想了什么」和「它动手做了什么」，失败也能分开重试。
		 3. 状态：轮次计数与三个字符串切片全在 workflow 内存里，靠事件历史重放恢复；Activity 那一侧不留任何跨轮状态。
		 4. 重启后：重放到这里按历史里记录的轮次继续，不会从头再想一遍；但 workflow 被人工 reset 时计数归零，前面攒的观测全部作废。
	*/
	for iteration < config.MaxIterations {
		logger.Info("ReAct iteration",
			"iteration", iteration+1,
			"observations_count", len(observations),
		)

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

		/*
			[CH02][★核心] 每轮都重建 context，跨轮只带 observations、thoughts、actions 三个切片。
			 1. 机制：observations 只取最近 ObservationWindow（默认 3）条，早期证据被截断，thoughts/actions 全量。
			 2. 取舍：窗口截断换来上下文可控，代价是长任务会重复搜同一件事——因为关键证据已经被挤出窗口。
			 3. 细节：同一份 observations 既进了 context 又拼进 reasonQuery 字符串，模型看到两份措辞不同的同样内容。
		*/
		reasonContext := make(map[string]any)
		maps.Copy(reasonContext, baseContext)
		reasonContext["query"] = query
		/*
			[CH07][★核心] 每轮的观测窗口默认 3 条（配置里是 5），更早的证据不是被摘要，是被直接丢掉——循环自己不知道丢过什么。
			 1. 机制：取最近观测的函数只做切片尾部截取（885 行），条数不够时原样返回；观测数组本身还在涨，只是送不进 prompt。
			 2. 后果：一个需要六轮才能拼出全貌的任务，第四轮起就看不到第一轮的证据，模型会重复搜同一件事；循环里没有「已查过」的标记，只有被截掉的原文。
			 3. 对照：Anthropic 的工具结果完整保留在消息里，靠整体压缩降 token；这里用固定窗口代替压缩，省了 token，丢了可追溯性。
			 4. 状态：观测只活在 workflow 内存里，靠 Event History 重放恢复；恢复的是被窗口裁过的那份，因为裁剪发生在 workflow 代码里、是确定性的。
		*/
		reasonContext["observations"] = getRecentObservations(observations, config.ObservationWindow)
		reasonContext["thoughts"] = thoughts
		reasonContext["actions"] = actions
		reasonContext["iteration"] = iteration

		reasonQuery := fmt.Sprintf(
			"REASON (1–2 sentences) about the single next action for: %s\nConstraints:\n- Keep response in the same language as the user's query.\n- State exactly what to do, why it's needed, and expected outcome.\n- If external information is required, say 'search'.\nContext: Previous observations: %v",
			query,
			/*
				[CH07][!坑点] 同一份观测在一轮里出现两次：一次作为 context 的 observations 字段，一次被格式化进查询串的结尾。
				 1. 事实：165 行把切片放进 context，170 到 174 行又把同一个切片格式化进查询串；Python 侧会把 context 里的观测追加到 system 尾部，查询串里的那份作为 user 消息，模型看到两段措辞不同的同样内容。
				 2. 成本：同一批观测付两遍 token；窗口三条时影响不大，窗口调到二十条就是双倍上下文。
				 3. 副作用：切片格式化会带上方括号与空格，中文与换行原样保留；一旦某条观测里含指令性文本，它会在 user 消息里以原文出现，注入面比结构化字段更大。
				 4. 规避：只留一处。要么 context 给结构化数组，要么查询串给摘要；两边都给等于让模型自己判断哪份可信。
			*/
			getRecentObservations(observations, config.ObservationWindow),
		)

		var reasonResult activities.AgentExecutionResult
		var err error

		// Execute reasoning with optional budget
		// 在可选 budget 限制下执行推理
		/*
			[CH02][→下一站] 下一站：go/orchestrator/internal/activities/budget.go :: ExecuteAgentWithBudget | 跨边界字段变化：BudgetAgentMax -> Context["max_tokens"]（单次调用上限，不是整个循环的累计预算）
		*/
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
			/*
				[CH07][→下一站] 推理这一步把两份上下文一起送出去：reasonContext 作为结构化字段，reasonQuery 作为用户消息，二者都进同一个 AgentExecutionInput。
				 1. 跨边界：Context 走 proto 的键值树，Query 走普通字符串，History 走 SessionContext；三条路在 Rust 侧合并成一次 Python 请求。
				 2. 下一站：go/orchestrator/internal/activities/agent.go::ExecuteAgent 清洗并转发，最终到 python/llm-service/llm_service/api/agent.py::agent_query 拼成 messages。
				 3. 注意：这里没有单独的 token 预算检查，reasonQuery 超长会一路带到 provider，由 Python 的一百万字符上限兜底。
			*/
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
		/*
			[CH02][★核心] 终止是「模型自述 + 代码复核」双闸，但复核用的是字符串匹配而不是结构化信号。
			 1. 顺序：先由 isTaskComplete 判文本，再被 MinIterations、research 证据门、零观测门依次否决。
			 2. 设计取舍：省掉了让模型输出 JSON 的复杂度，代价是判定完全依赖措辞。
			 3. 影响：终止时机由 prompt 写法决定，改一句提示词就能改变循环长度，这在生产上是不可控变量。
		*/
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
			/*
				[CH02][★核心] 研究模式下「没跑过工具就不许收工」，这是全仓少见的、真正的代码级否决权。
				 1. 条件：必须至少成功执行过一次工具且存在观测，否则把 canComplete 打回 false。
				 2. 设计动机：研究任务最典型的失败是模型凭记忆作答，这道门专门拦它。
				 3. 局限：只认「有没有跑过」，不认「跑得够不够」——一次失败的搜索加上一段编造也能过门。
			*/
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
		actionContext := make(map[string]any)
		maps.Copy(actionContext, baseContext)
		actionContext["query"] = query
		actionContext["current_thought"] = reasonResult.Response
		actionContext["observations"] = getRecentObservations(observations, config.ObservationWindow)

		// Let LLM decide tools - no pattern matching
		// The agent will select appropriate tools based on the action query
		// 由 LLM 决定 tools——不做 pattern matching
		// agent 会依据 action query 选择合适的 tools
		/*
			[CH02][★核心] 工具清单是 Go 硬编码的，不是模型选的，也不是配置。
			 1. 分支：force_research 或带 research_strategy 时给 web_search、web_fetch、python_executor；否则只给 python_executor。
			 2. 后果：想加一个工具必须改这里并重新发版；而这段分支在循环内部，每轮都会重算一次。
			 3. 影响：白名单一路传到 Python 变成 effective_allowed_tools，中途任何一环把它变空，模型就退化成纯聊天。
		*/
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
			/*
				[CH02][!坑点] ACT 的 .Get 返回 error 时，Activity 已按 MaximumAttempts: 3 重试过并最终失败，workflow 再把最终错误压成一条观测继续下一轮。
				 1. 触发条件：模型服务超时、工具进程崩溃、gRPC 连接断开。
				 2. 静默后果：重试粒度是整次 Activity（含内层所有工具调用），不是单次工具；失败原因以自然语言混进 observations，下一轮 REASON 读到的是「Error: …」而不是结构化错误码，已执行的副作用无人回滚。
				 3. 业界做法：瞬时错误应让 Activity 失败并由 Temporal 按策略重试；只有业务性失败才降级成观测，两者必须分开。
				 4. 规避：区分可重试错误（网络/超时）与不可重试错误（参数非法），前者 throw，后者记观测。
			*/
			/*
				[CH32][★核心] 回灌的载体是字符串，不是结构化消息——这一行是整条链上最关键的形状决定。
				 1. 职责：ACT 失败时把错误包成一条 Error 观测追加进切片，然后照常进入下一轮；成功时同样追加一条 Action result。
				 2. 收益：模型下一轮看到的就是一段普通文本，工具输出、错误、它自己说过的话在它眼里没有区别，提示词不需要为每种来源写分支。
				 3. 状态：观测切片在 workflow 内存里，随每轮增长，超过上限时最旧的一批被换成一行计数占位；重放安全，但占位计数会重新累一遍。
				 4. 代价：观测没有结构，也就无法回答「这条证据是哪个工具在第几轮产出的」，除非回头翻事件历史。
			*/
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
				/*
					[CH07][!坑点] 每条观测没有大小上限：工具返回两兆的网页正文，它就原样成为下一条观测，然后被塞进下一轮 prompt。
					 1. 触发条件：抓取工具拿到长页面、命令行输出一大段日志、代码执行器打印了大对象；base64 截断只认 screenshot 这个键，纯文本一律不管。
					 2. 静默后果：单条观测就能把 prompt 顶过窗口，Go 侧在这里没有任何 token 计数把关；模型要么被上游截断，要么注意力被这一条淹没。
					 3. 放大：观测还会被格式化进查询串（173 行），同一份大文本进两次。
					 4. 规避：写入观测之前按字符或 token 截断，并在截断处留标记；或者让工具层返回时就带上「已截断」的元信息。
				*/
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
			/*
				[CH07][★核心] 观测总数卡在 100 条，超了就把最旧的一批换成一行「N 条更早的观测已截断」——保留计数，丢掉内容。
				 1. 机制：608 行算出被丢的条数，609 行生成占位串，610 行重新拼一个切片，占位串永远在第一位；下一次再超，占位串会被当成最旧的一条再被替换，计数因此越滚越偏。
				 2. 后果：循环跑到一百轮以上时，模型看到的第一条观测是一个不断变大的数字，而不是任何证据。
				 3. 状态：这段逻辑在 workflow 里，重放安全（纯内存、无时间、无随机）；但 workflow 被 reset 重跑时计数从零开始，占位串的含义又变一次。
				 4. 对照：业界做法是把旧观测交给摘要模型生成一段有内容的摘要（Anthropic 的压缩就是这样），而不是留一个计数占位符。
			*/
			if len(observations) > config.MaxObservations {
				// Create a summary of oldest observations
				// 为最旧的观测生成摘要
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
				/*
					[CH02][跳过] 此处为按工具记录成本的旁路调用（失败也不影响主链），属于计费埋点，阅读时直接跳过。
				*/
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
		/*
			[CH02][★核心] 提前收敛只有三条判据，且第 2 轮之前一律不判。
			 1. 三条：出现高置信措辞、最近两轮观测高度相似、引用数不再增长。
			 2. 为什么要求 iteration>=2：第一轮没有可比较对象，任何相似度判断都是噪声。
			 3. 后果：判据全部基于文本启发式，误判的代价是提前收工，且没有任何日志区分「真收敛」与「假收敛」。
		*/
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
	logger.Info("Synthesizing final result from ReAct loops")

	/*
		[CH02][★核心] 收尾是第 2N+1 次 LLM 调用，把所有过程一次性塞进一个 prompt。
		 1. 输入：原问题 + 全部 thoughts + actions + observations，没有二次截断，长任务极可能超上下文。
		 2. 后果：超限时由 provider 侧截断或报错，用户拿到的是「答案被削掉一半」，而 workflow 仍记为成功。
		 3. 取舍：合成与推理共用同一 tier，省了配置，代价是不能给「写作」单独选更便宜的模型。
	*/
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

	/*
		[CH02][★核心] 返回给外层的只有汇总数字，这是内外层信息不对称的边界。
		 1. 内容：Iterations、TokensUsed、AgentResults（每轮 REASON+ACT 两条）、最终文本。
		 2. 丢掉的：每轮的工具名、参数、失败原因、内层 Python 的真实轮次，全都没有字段承载。
		 3. 影响：排障只能去翻 Event History 或日志，指标侧也算不出「平均每轮几次工具调用」这种关键比值。
	*/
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
/*
[CH02][跳过] 此处到函数结束为 base64 图片截断工具，只影响截图类工具的输出体积，不影响循环逻辑，直接跳过。
*/
func truncateBase64Images(content string) string {
	// Check for base64 image data patterns (screenshots, images)
	// Common patterns: "screenshot": "iVBOR...", "image": "data:image/png;base64,..."
	// Only targets actual base64 data, not text descriptions
	// 检查 base64 图片数据特征（截图、图片）
	// 常见形式："screenshot": "iVBOR..."、"image": "data:image/png;base64,..."
	// 只针对真正的 base64 数据，不动文本描述
	/*
		[CH07][跳过] 这两行只是两个字面量模式，后面就是找键、找右引号、超过 500 字符才替换，读一眼即可。
		 1. 为什么可以跳：它只影响截图类工具的输出体积，不改变循环的判定与上下文结构。
		 2. 需要记住的只有一条：只有键名恰好是 screenshot 才会命中，其它图片字段一律漏过去。
		 3. 真要看图片体积问题，去看网关的附件外置与 Python 的文本预算，那两处才是大头。
	*/
	base64Patterns := []string{
		`"screenshot": "`,
		`"screenshot":"`,
	}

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

/*
[CH02][!坑点] 完成判定是一张英文子串表，而 REASON 的提示词明确要求用用户的语言回答。
 1. 触发条件：中文（或任何非英文）任务——模型说「已完成」，子串表里没有一个能命中，于是这条「模型自述完成」的出口永远不生效；循环仍可由 MaxIterations 或 shouldStopReactLoop 退出。
 2. 反向误判：「not done yet」含 done，「unfinished」含 finished，模型越解释越容易被判成完成。
 3. 业界做法：完成信号应是结构化字段（finish_reason / 显式 tool call / JSON schema 里的 done 布尔），而不是对自然语言做 contains。
 4. 规避：至少把判定改成语言无关的信号，或让模型在末尾输出一个可解析的终止标记。
*/
func isTaskComplete(reasoning string) bool {
	// Simple heuristic - in production would use structured output or LLM
	// 简单启发式——生产环境应改用结构化输出或 LLM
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
/*
[CH32][★核心] 无进展刹车：三条判据、纯字符串比较、不额外调一次模型。
 1. 职责：每轮末尾问一次要不要提前收；判据是高置信解出现、最近两轮观测相似、最近两轮引用数零增长。
 2. 收益：判断「该不该停」不花钱，也不需要模型配合；第 2 轮之前一律不判，因为一轮没有可比对象。
 3. 状态：只用传进来的三个切片，不读任何外部状态，所以重放时结论完全一致。
 4. 代价：三条判据都是词面启发式，「换一种说法讲同一件事」判不出来，只能等轮次耗尽。
*/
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

/*
[CH32][!避坑] 「找到解了」被拆成两层：模型自述加代码复核，而不是只信模型。
 1. 平时容易这么写：模型说「我完成了」就直接跳出循环，于是一个爱客套的模型第一轮就收工。
 2. 这里要求自述之外还有可核对的痕迹，研究模式下还有更硬的一道：没跑过工具不许停。
 3. 复核用的是英文子串表，中文任务命中不了——这条判据对中文用户基本失效，只剩轮次上限兜底。
 4. 避开的是「模型一句话就结束」，但没避开「换个语言就失效」。
*/
func hasHighConfidenceSolution(observations []string, thoughts []string) bool {
	// Check if we have strong indicators of a solution
	// 检查是否存在明确的解法迹象
	if len(observations) == 0 || len(thoughts) == 0 {
		return false
	}

	// Look for success indicators in recent observations
	// 在最近的观测中寻找成功迹象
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
/*
[CH02][!坑点] 「两轮相似」的判定是词重叠率，短文本与模板化输出都会误命中。
 1. 规则：长度比在 0.5–2.0 之间，且长度 >3 的词重叠超过 70% 即视为相似。
 2. 误判场景：两次搜索都返回同一份网页摘要、或模型两次都用同一句式开头，就会被判成收敛而停。
 3. 代价：停止后再无机会纠正，用户看到的是「查了两轮就放弃」的结果；而真正需要多轮的任务被这条规则砍掉。
 4. 规避：把相似度判断换成「是否获得新信息」（新 URL、新引用、新数值），而不是文本相似。
*/
func areSimilar(s1, s2 string) bool {
	if s1 == s2 {
		return true
	}

	// Check length similarity first
	// 先检查长度是否相近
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
/*
[CH32][→下一站] 刹车要靠「引用有没有增加」判断进展，而引用只可能来自工具结果。
 下一站：rust/agent-core/src/tools.rs :: execute_tool | 跨边界字段变化：Go 侧只传工具名与参数字符串，Rust 侧按名字分流到微虚拟机或本地实现，回来的只有 success/output/error 三个字段。
*/
func countCitations(result activities.AgentExecutionResult) int {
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
