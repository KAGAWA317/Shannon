/*
[CH28][导读] 这是本章的主战场：一个循环、两种提示词、四个判据，六百行里真正的逻辑不到一百行。
 1. 角色：它不执行浏览器动作，只负责「叫 agent、收结果、决定还有没有下一轮」。动作全部发生在 Python 工具与仓库外的浏览器服务里。
 2. 必看：主循环、观测是怎么压出来的、完成与卡死两个判据、以及出错时为什么还继续。
 3. 可跳过：两版提示词构造函数、字符串截断、token 记账，它们是同一条路上的文案与账务细节。
 4. 上下游：上游是 BrowserUseWorkflow 传进来的配置，下游是 agent 执行 activity，再往下才是 Python 工具与 Playwright 服务。
*/
package patterns

import (
	"fmt"
	"maps"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/agents"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	imodels "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/models"
	pricing "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/streaming"
	wopts "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
)

// BrowserConfig controls the browser automation loop behavior
// BrowserConfig 控制浏览器自动化循环的行为
type BrowserConfig struct {
	MaxIterations int // Maximum number of browser action loops 注：浏览器动作循环的最大次数
	ActionTimeout int // Timeout for each action in milliseconds 注：每个动作的超时时间，单位毫秒
}

// CheckPauseFunc is a callback for checking pause/cancel signals during iteration
// CheckPauseFunc 是迭代过程中检查暂停/取消信号的回调
type CheckPauseFunc func(ctx workflow.Context, checkpoint string) error

// BrowserLoopResult contains the results of browser automation
// BrowserLoopResult 包含浏览器自动化的结果
type BrowserLoopResult struct {
	Actions      []string
	Observations []string
	FinalResult  string
	TotalTokens  int
	Iterations   int
	AgentResults []activities.AgentExecutionResult
}

// BrowserLoop executes a unified agent loop for browser automation.
// BrowserLoop 为浏览器自动化执行统一的 agent 循环。
// Unlike ReactLoop which splits REASON and ACT into separate agent calls,
// 与把 REASON 和 ACT 拆成两次独立 agent 调用的 ReactLoop 不同，
// BrowserLoop uses a single agent that reasons and acts together.
// BrowserLoop 使用单个 agent，边推理边执行动作。
//
// This matches modern browser automation approaches (Claude Code, Manus):
// 这与现代浏览器自动化方案（Claude Code、Manus）一致：
// 1. Agent receives: task + current page state + action history
// 1. Agent 收到：task + 当前页面状态 + 动作历史
// 2. Agent reasons about what to do AND executes tools in one call
// 2. Agent 在一次调用中推理该做什么，并执行 tool
// 3. Tool results become observations for next iteration
// 3. tool 的结果成为下一轮的观测
// 4. Repeat until task complete or max iterations
// 4. 重复直到 task 完成或达到最大迭代次数
// 与把 REASON/ACT 拆成两次调用的 ReactLoop 不同，这里用单个 agent 边推理边行动：
// 一次调用里既决定又执行 tool，tool 结果作为下一轮观测，直到 task 完成或达到迭代上限。
/*
[CH28][★核心] 这里和 ReAct 最大的差别是「一轮只叫一次 agent」：推理与动手在同一次调用里完成，不再先问模型想干什么、再拿答案去执行。
 1. 注释把理由写得很直白：拆成推理者与执行者两段，会出现同一动作被调用两次、或者执行者拿不到推理上下文的情况。
 2. 收益是轮次减半、上下文只增一份；代价是 Go 侧失去了对「模型打算做什么」的可见性——只有等这次调用回来，才知道它动了什么。
 3. 这也解释了后面所有判据为什么都靠读响应文本：动作发生在模型服务内部，Go 只拿到一个最终字符串与一份可能为空的工具记录。
*/
func BrowserLoop(
	ctx workflow.Context,
	query string,
	baseContext map[string]any,
	sessionID string,
	history []string,
	config BrowserConfig,
	opts Options,
	checkPause CheckPauseFunc,
) (*BrowserLoopResult, error) {
	logger := workflow.GetLogger(ctx)

	// Set activity options with longer timeout for browser actions
	// 设置 activity options，为浏览器动作留出更长超时
	/*
		[CH28][!避坑] 浏览器动作比普通工具慢一个量级：一次导航要等前端渲染，一次点击要等元素出现，默认的几十秒超时会把正常动作判成失败。
		 1. 这里把单动作的默认值抬到三分钟，并允许调用方覆盖；同时把 activity 重试压到两次，避免一个卡死的页面被反复重放六分钟以上。
		 2. 收益是慢站点能跑完，而真卡住的动作最多耗两次就放弃，把机会留给下一轮换选择器。
		 3. 代价是这个超时是 activity 级的粗粒度闸门，它管不到浏览器服务内部：那边自己还有一层更短的请求超时，两层不一致时错误会先在最内层出现。
	*/
	activityTimeout := 3 * time.Minute
	if config.ActionTimeout > 0 {
		activityTimeout = time.Duration(config.ActionTimeout) * time.Millisecond
	}

	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: activityTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 2,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	// Initialize state
	// 初始化状态
	var observations []string
	var actions []string
	totalTokens := 0
	iteration := 0

	var agentResults []activities.AgentExecutionResult
	promptVersion := workflow.GetVersion(ctx, "browser_agent_prompt_v2", workflow.DefaultVersion, 1)

	// Get workflow ID for SSE events
	// 获取 workflow ID，用于 SSE 事件
	wfID := workflow.GetInfo(ctx).WorkflowExecution.ID
	if baseContext != nil {
		if p, ok := baseContext["parent_workflow_id"].(string); ok && p != "" {
			wfID = p
		}
	}

	// Emit browser automation started
	// 发出浏览器自动化开始事件
	streaming.Get().Publish(wfID, streaming.Event{
		WorkflowID: wfID,
		Type:       "PROGRESS",
		AgentID:    "browser",
		Message:    activities.MsgBrowserStarted(),
		Timestamp:  workflow.Now(ctx),
	})

	// Main unified agent loop
	// 主循环：统一的 agent 循环
	/*
		[CH28][★核心] 循环的边界只有一个整数，没有任何基于 token、时间或进展的动态收缩。
		 1. 每轮开头先查暂停，再发三条进度事件，然后才组装上下文调 agent；也就是说取消请求最多等一轮就能生效。
		 2. 收益是行为可预测、重放稳定：同一份历史跑出来的轮次数一样，不会因为机器快慢而变。
		 3. 代价是「已经明显跑偏」的任务也会跑满十五轮，除非撞上后面的卡死判据；而卡死判据本身是文本匹配，不是语义判断。
	*/
	for iteration < config.MaxIterations {
		// Check for pause/cancel at start of each iteration
		// 每轮迭代开始时检查暂停/取消
		if checkPause != nil {
			if err := checkPause(ctx, fmt.Sprintf("pre_iteration_%d", iteration)); err != nil {
				return &BrowserLoopResult{
					Actions:      actions,
					Observations: observations,
					FinalResult:  "Browser automation paused/cancelled",
					TotalTokens:  totalTokens,
					Iterations:   iteration,
					AgentResults: agentResults,
				}, err
			}
		}

		logger.Info("Browser loop iteration",
			"iteration", iteration+1,
			"observations_count", len(observations),
		)

		agentID := agents.GetAgentName(wfID, iteration)

		// Emit iteration progress
		// 发出迭代进度事件
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       "PROGRESS",
			AgentID:    "browser",
			Message:    activities.MsgBrowserAction(iteration+1, config.MaxIterations),
			Timestamp:  workflow.Now(ctx),
		})

		// Emit agent started
		// 发出 agent 开始事件
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       "AGENT_STARTED",
			AgentID:    agentID,
			Message:    activities.MsgBrowserAnalyzing(),
			Timestamp:  workflow.Now(ctx),
		})

		// Build unified context for single agent call
		// 为单次 agent 调用构建统一上下文
		agentContext := make(map[string]any)
		maps.Copy(agentContext, baseContext)
		agentContext["query"] = query
		agentContext["iteration"] = iteration
		agentContext["previous_actions"] = actions

		// Include recent observations (truncated to prevent context overflow)
		// 带上最近的观测（已截断，避免上下文溢出）
		recentObs := observations
		if len(recentObs) > 5 {
			/*
				[CH28][★核心] 观测只带最近五条进上下文，这是整条链上最狠的一次压缩：更早的页面状态模型再也看不到。
				 1. 动因是上下文预算：每条观测本身已经是截断过的句子，但十五轮乘上多条仍会撑爆窗口，所以先按条数砍。
				 2. 收益是单轮输入可控、费用可估；代价是「第一页上看到的信息」在第某轮之后彻底消失，模型只能靠动作历史里的文字回忆。
				 3. 这也是为什么提示词里反复要求：需要内容就用提取动作重新取一次，而不是指望上下文里还留着。
			*/
			recentObs = recentObs[len(recentObs)-5:]
		}
		/*
			[CH28][★核心] 页面状态是以一个上下文字段的形式回灌的，不是以对话消息、也不是以图片的形式。
			 1. 字段里放的是压缩后的句子数组，与 query、轮次、动作历史并列；模型服务把整个 context 序列化进提示词，模型看到的是「当前状态」一小节。
			 2. 收益是 Go 侧完全掌控模型看到什么：改压缩规则不用动提示词模板，也不会因为消息角色错位导致模型把观测当成用户发言。
			 3. 代价是模型分不清「这是工具返回的」还是「这是用户说的」：所有观测被压成一段无来源标记的文本，提示注入就藏在这条缝里。
		*/
		agentContext["observations"] = recentObs

		// Build the unified prompt that combines reasoning and action
		// 构建把推理与动作合并到一起的统一 prompt
		var agentQuery string
		if promptVersion < 1 {
			agentQuery = buildBrowserAgentPromptV1(query, actions, recentObs, iteration)
		} else {
			agentQuery = buildBrowserAgentPromptV2(query, actions, recentObs, iteration)
		}

		var agentResult activities.AgentExecutionResult
		var err error

		// Browser tools that should be available for this agent
		// 该 agent 可用的浏览器工具
		/*
			[CH28][→下一站] 循环对工具的唯一约束是「只准用这一个」，具体有哪些动作、参数怎么填，全在下一站定义。
			 1. 下一站：python/llm-service/llm_service/tools/builtin/browser_use.py :: BrowserTool._execute_impl ｜ 跨边界字段变化：建议工具名 browser 变成一份带 action 枚举的参数 schema，模型按 schema 填参。
			 2. 注意这里给的是「建议」而不是「白名单」：真正的过滤发生在模型服务侧，Go 只是把名字传下去。
		*/
		browserTools := []string{
			"browser",
		}

		// Execute unified agent (reason + act together)
		// 执行统一 agent（推理 + 动作一体）
		if opts.BudgetAgentMax > 0 {
			err = workflow.ExecuteActivity(ctx,
				constants.ExecuteAgentWithBudgetActivity,
				activities.BudgetedAgentInput{
					AgentInput: activities.AgentExecutionInput{
						Query:            agentQuery,
						AgentID:          agentID,
						Context:          agentContext,
						Mode:             "standard",
						SessionID:        sessionID,
						UserID:           opts.UserID,
						History:          history,
						ParentWorkflowID: wfID,
						SuggestedTools:   browserTools,
					},
					MaxTokens: opts.BudgetAgentMax,
					UserID:    opts.UserID,
					TaskID:    wfID,
					ModelTier: opts.ModelTier,
				}).Get(ctx, &agentResult)
		} else {
			err = workflow.ExecuteActivity(ctx,
				"ExecuteAgent",
				activities.AgentExecutionInput{
					Query:            agentQuery,
					AgentID:          agentID,
					Context:          agentContext,
					Mode:             "standard",
					SessionID:        sessionID,
					UserID:           opts.UserID,
					History:          history,
					ParentWorkflowID: wfID,
					SuggestedTools:   browserTools,
				}).Get(ctx, &agentResult)
		}

		if err != nil {
			logger.Error("Browser agent execution failed", "error", err)
			/*
				[CH28][!避坑] 最省事的写法是 activity 一报错就终止整个任务，于是一次选择器没命中就浪费掉前面所有轮次。
				 1. 这里把错误当成一条观测写进历史，轮次加一后继续下一轮；模型下一轮能看到「上次失败了」，有机会换个选择器或先截图看看。
				 2. 收益是浏览器任务对单步失败有韧性，这类失败本来就是常态而不是异常。
				 3. 代价是失败被消化在循环里，任务最终仍可能成功，过程错误只留在事件流与日志中，事后审计看不到「试错了几次」。
			*/
			observations = append(observations, fmt.Sprintf("Error: %v", err))
			iteration++
			continue
		}

		// Emit agent completed
		// 发出 agent 完成事件
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       "AGENT_COMPLETED",
			AgentID:    agentID,
			Message:    activities.MsgBrowserCompleted(),
			Timestamp:  workflow.Now(ctx),
		})

		totalTokens += agentResult.TokensUsed
		agentResults = append(agentResults, agentResult)

		// Process response - remove base64 screenshot data to prevent context overflow
		// 处理响应 —— 去掉 base64 截图数据，避免上下文溢出
		if strings.TrimSpace(agentResult.Response) != "" {
			/*
				[CH28][★核心] 模型的响应在入历史之前先做一次清洗：把内联的图片数据整段剔掉，只留文字。
				 1. 原因是截图动作会把一整张图的 base64 塞进工具结果，再被模型复述进响应；一轮几十万字符，两轮就把上下文顶满。
				 2. 收益是循环能跑满十五轮而输入不膨胀；代价是模型再也「看不见」页面，只能读文字描述——这正是它需要提取动作的根本原因。
				 3. 图并没有丢：原始截图由工具侧落盘、由事件流发给界面，走的是与上下文完全无关的另一条路。
			*/
			truncatedAction := truncateBase64Images(agentResult.Response)
			actions = append(actions, truncatedAction)

			// Build observation from tool executions (screenshots already emitted via TOOL_OBSERVATION)
			// 从 tool 执行结果构建观测（截图已通过 TOOL_OBSERVATION 发出）
			observation := buildObservationFromTools(agentResult.ToolExecutions)
			if observation != "" {
				observations = append(observations, observation)
			}
		}

		// Limit action/observation history to prevent memory growth
		// 限制动作/观测历史长度，避免内存持续增长
		/*
			[CH28][!避坑] 循环里的历史是有代价的：这些切片会随 workflow 一起进事件历史，每轮都在长，长到一定程度重放与快照都会变慢。
			 1. 这里给动作与观测各设二十条上限，超了就从头部丢；配合只带五条进上下文，形成「历史留二十、模型看五」的双层裁剪。
			 2. 收益是内存与重放开销有上界，跑满十五轮也不会因为历史膨胀而拖慢。
			 3. 代价是最终结果只能从最后一条响应合成，早期关键信息（比如第一次导航的地址）不会出现在结果里。
		*/
		if len(actions) > 20 {
			actions = actions[len(actions)-20:]
		}
		if len(observations) > 20 {
			observations = observations[len(observations)-20:]
		}

		// Record token usage
		// 记录 token 用量
		if opts.BudgetAgentMax <= 0 {
			recordBrowserTokenUsage(ctx, wfID, sessionID, opts, agentID, agentResult)
		}

		iteration++

		// Check for task completion
		// 检查 task 是否完成
		if isBrowserTaskComplete(agentResult) {
			logger.Info("Browser task completed",
				"iteration", iteration,
				"tool_count", len(agentResult.ToolExecutions),
			)
			break
		}

		// Check for no-progress (agent didn't take any action)
		// 检查是否无进展（agent 没有执行任何动作）
		// Use response pattern detection since tools execute in Python
		// tool 在 Python 侧执行，因此用 response 文本 pattern 判断
		// tool 在 Python 侧执行，因此用 response 文本 pattern 判断"是否毫无动作"。
		if !responseIndicatesToolUse(agentResult.Response) {
			logger.Warn("No tool execution detected in response, may be stuck",
				"iteration", iteration,
			)
			// Give agent 2 more chances before breaking
			// 跳出前再给 agent 两次机会
			/*
				[CH28][!避坑] 只靠轮次上限的循环，卡住时会安静地烧满十五轮；这里加了一道「最近两轮有没有真的动过手」的刹车。
				 1. 判据分两层：先看响应文本里有没有工具痕迹，再回看最近两轮的工具记录；两个都没有才跳出，给模型留了两次自我纠正的机会。
				 2. 为什么不用结构化的工具记录：注释写明工具在 Python 服务里执行，Go 结构体未必收得到，所以只能退而求其次读文本。
				 3. 代价是误判：模型换一种说法描述同一个动作，就可能被判成「没动手」而提前结束。
			*/
			if iteration > 2 && !hasRecentToolExecutions(agentResults, 2) {
				logger.Info("No recent tool executions, stopping loop")
				break
			}
		}
	}

	// Emit loop completed
	// 发出循环完成事件
	streaming.Get().Publish(wfID, streaming.Event{
		WorkflowID: wfID,
		Type:       "PROGRESS",
		AgentID:    "browser",
		Message:    activities.MsgBrowserCompleted(),
		Timestamp:  workflow.Now(ctx),
	})

	// Build final result from last agent response
	// 从最后一次 agent 响应构建最终结果
	finalResult := ""
	if len(agentResults) > 0 {
		lastResult := agentResults[len(agentResults)-1]
		finalResult = truncateBase64Images(lastResult.Response)
	}

	// If no useful final result, synthesize from observations
	// 若没有可用的最终结果，则由观测合成
	if strings.TrimSpace(finalResult) == "" && len(observations) > 0 {
		finalResult = fmt.Sprintf("Browser automation completed after %d iterations. Final observations:\n%s",
			iteration, strings.Join(observations[max(0, len(observations)-3):], "\n"))
	}

	return &BrowserLoopResult{
		Actions:      actions,
		Observations: observations,
		FinalResult:  finalResult,
		TotalTokens:  totalTokens,
		Iterations:   iteration,
		AgentResults: agentResults,
	}, nil
}

/*
[CH28][跳过] 此处到该函数结束是第一版提示词，只有老任务重放时才会走到，线上新任务一律用第二版。
 1. 两版差别只有一句：新版把「导航只返回地址与标题」写明了，并提示需要正文时改用提取动作。
 2. 它与主链无关，读第二版即可，阅读时直接跳过。
*/
func buildBrowserAgentPromptV1(query string, actions []string, observations []string, iteration int) string {
	var sb strings.Builder

	sb.WriteString("You are a browser automation agent. Analyze the current page state and take the next action to complete the task.\n\n")
	fmt.Fprintf(&sb, "TASK: %s\n\n", query)

	if len(actions) > 0 {
		sb.WriteString("PREVIOUS ACTIONS:\n")
		for i, a := range actions {
			// Only show last 5 actions to save context
			// 只展示最近 5 个动作，节省上下文
			if i >= len(actions)-5 {
				fmt.Fprintf(&sb, "- %s\n", truncateString(a, 200))
			}
		}
		sb.WriteString("\n")
	}

	if len(observations) > 0 {
		sb.WriteString("CURRENT STATE (from previous tool results):\n")
		for _, obs := range observations {
			fmt.Fprintf(&sb, "- %s\n", truncateString(obs, 300))
		}
		sb.WriteString("\n")
	}

	sb.WriteString("INSTRUCTIONS:\n")
	sb.WriteString("1. Decide what action to take next to progress toward the goal\n")
	sb.WriteString("2. Use the browser tool with the appropriate action parameter (e.g. browser(action=\"navigate\", url=\"...\"), browser(action=\"click\", selector=\"...\"), browser(action=\"screenshot\"))\n")
	sb.WriteString("3. If the task is complete, summarize what was accomplished\n")
	sb.WriteString("4. If you need to see the current page, use browser(action=\"screenshot\")\n")
	sb.WriteString("5. Keep your response concise - focus on the action, not lengthy explanations\n\n")

	return sb.String()
}

func buildBrowserAgentPromptV2(query string, actions []string, observations []string, iteration int) string {
	var sb strings.Builder

	sb.WriteString("You are a browser automation agent. Analyze the current page state and take the next action to complete the task.\n\n")
	fmt.Fprintf(&sb, "TASK: %s\n\n", query)

	if len(actions) > 0 {
		sb.WriteString("PREVIOUS ACTIONS:\n")
		for i, a := range actions {
			// Only show last 5 actions to save context
			// 只展示最近 5 个动作，节省上下文
			if i >= len(actions)-5 {
				fmt.Fprintf(&sb, "- %s\n", truncateString(a, 200))
			}
		}
		sb.WriteString("\n")
	}

	if len(observations) > 0 {
		sb.WriteString("CURRENT STATE (from previous tool results):\n")
		for _, obs := range observations {
			fmt.Fprintf(&sb, "- %s\n", truncateString(obs, 300))
		}
		sb.WriteString("\n")
	}

	sb.WriteString("INSTRUCTIONS:\n")
	sb.WriteString("1. Decide what action to take next to progress toward the goal\n")
	sb.WriteString("2. Use the browser tool with the appropriate action (e.g. browser(action=\"navigate\", url=\"...\"), browser(action=\"extract\", selector=\"...\"), browser(action=\"click\", selector=\"...\"))\n")
	sb.WriteString("3. If you need page content (for reading/summarizing), use browser(action=\"extract\") — browser(action=\"navigate\") only returns url/title\n")
	sb.WriteString("4. If the task is complete, summarize what was accomplished and say \"Task completed\"\n")
	sb.WriteString("5. Keep your response concise - focus on the action, not lengthy explanations\n\n")

	if iteration == 0 {
		sb.WriteString("This is the first iteration. Start by navigating to the target page.\n")
	} else if iteration == 1 {
		sb.WriteString("If the page is loaded, use browser(action=\"extract\") to get the content before summarizing.\n")
	}

	return sb.String()
}

// buildObservationFromTools creates a compact observation string from tool executions
// buildObservationFromTools 从 tool 执行结果构建紧凑的观测字符串
/*
[CH28][★核心] 这张分支表就是本仓的「页面状态模型」：每种动作折成一句固定描述，导航保留标题与地址，提取保留前五百字，其余只报成功。
 1. 也就是说点击之后模型只知道「点过了」，不知道点到了什么、页面变成了什么样；要确认结果只能再发一次提取或截图。
 2. 收益是稳定与便宜：一句话几十个字，不会因为页面 HTML 巨大而失控；失败也只留工具名与一百字错误。
 3. 代价是信息在这里被一次性丢掉，后面无论怎么提示都补不回来；这是本仓与「每轮回灌可交互元素清单」那类做法的分水岭。
*/
func buildObservationFromTools(toolExecs []activities.ToolExecution) string {
	if len(toolExecs) == 0 {
		return ""
	}

	var parts []string
	for _, te := range toolExecs {
		if te.Success {
			output, _ := te.Output.(map[string]any)
			action := ""
			if output != nil {
				if a, ok := output["action"].(string); ok {
					action = a
				}
			}

			switch action {
			case "navigate":
				if output != nil {
					title := output["title"]
					url := output["url"]
					parts = append(parts, fmt.Sprintf("Navigated to: %s (%s)", title, url))
				} else {
					parts = append(parts, "Navigation completed")
				}
			case "click":
				parts = append(parts, "Click action completed")
			case "type":
				parts = append(parts, "Text input completed")
			case "screenshot":
				parts = append(parts, "Screenshot captured (see UI)")
			case "extract":
				if output != nil {
					if content, ok := output["content"].(string); ok {
						parts = append(parts, fmt.Sprintf("Extracted: %s", truncateString(content, 500)))
					} else {
						parts = append(parts, "Content extracted")
					}
				}
			case "scroll":
				parts = append(parts, "Scrolled")
			case "wait":
				parts = append(parts, "Wait completed")
			case "close":
				parts = append(parts, "Browser session closed")
			default:
				parts = append(parts, fmt.Sprintf("%s: success", te.Tool))
			}
		} else {
			parts = append(parts, fmt.Sprintf("%s failed: %s", te.Tool, truncateString(te.Error, 100)))
		}
	}

	return strings.Join(parts, "; ")
}

// isBrowserTaskComplete checks if the browser task should be considered complete
// isBrowserTaskComplete 判断浏览器 task 是否应视为已完成
func isBrowserTaskComplete(result activities.AgentExecutionResult) bool {
	response := strings.ToLower(result.Response)

	// Check for completion phrases - agent explicitly stating task is done
	// 检查完成短语 —— agent 明确表示 task 已完成
	/*
		[CH28][!防学歪] 本仓判定「任务完成」的方式，是看模型这句话里有没有出现「已完成」之类的短语，而不是看页面是否真的到了目标状态。
		 1. 这么写在当时是合理的：Go 侧拿不到页面，工具记录又不可靠，唯一稳定可得的就是响应文本。
		 2. 照抄的风险很直接：模型在完全没打开页面的情况下说一句完成，任务就以成功收尾，截图零张、日志正常；强制工具只能提高它动手的概率，不能在判定处兜底。
		 3. 标准做法是把完成落成可验证的断言（目标地址、期望元素、提取内容非空），由执行侧返回，再让编排层据此收尾。
	*/
	completionPhrases := []string{
		"task complete",
		"task completed",
		"successfully completed",
		"all steps completed",
		"i have completed",
		"have been completed",
	}

	for _, phrase := range completionPhrases {
		if strings.Contains(response, phrase) {
			return true
		}
	}

	// NOTE: We do NOT check for hasToolExecution here because:
	// 注意：这里刻意不检查 hasToolExecution，原因：
	// 1. Tools are executed in Python LLM service, not always tracked in Go struct
	// 1. tool 在 Python LLM 服务中执行，未必记入 Go 结构体
	// 2. The agent might just be reporting tool results, not signaling completion
	// 2. agent 可能只是在汇报 tool 结果，并非宣告完成
	// 这里刻意不检查 hasToolExecution：① tool 在 Python LLM 服务中执行，未必记入 Go 结构体；
	// ② agent 可能只是在汇报 tool 结果，并非宣告完成。
	// 3. Stuck detection is handled separately via hasRecentToolExecutions
	// 3. 卡死检测由 hasRecentToolExecutions 单独处理

	return false
}

// hasToolExecution checks if any tools were executed
// hasToolExecution 检查是否有 tool 被执行
// Note: This checks the Go struct, but tools executed in Python may not be tracked here.
// 注意：这里只检查 Go 结构体，Python 侧执行的 tool 可能未被记录。
// Use responseIndicatesToolUse for more reliable detection.
// 更可靠的判断请用 responseIndicatesToolUse。
// 只检查 Go 结构体，Python 侧执行的 tool 可能未被记录；更可靠的判断请用 responseIndicatesToolUse。
func hasToolExecution(toolExecs []activities.ToolExecution) bool {
	return len(toolExecs) > 0
}

// responseIndicatesToolUse checks if the response contains patterns indicating a browser tool was used
// responseIndicatesToolUse 检查 response 中是否包含表示使用了浏览器 tool 的 pattern
func responseIndicatesToolUse(response string) bool {
	toolPatterns := []string{
		"browser result",
		"action=\"navigate\"",
		"action=\"click\"",
		"action=\"extract\"",
		"action=\"screenshot\"",
		"navigated to",
		"clicked on",
		"screenshot captured",
		"url\":",
		"title\":",
	}

	responseLower := strings.ToLower(response)
	for _, pattern := range toolPatterns {
		if strings.Contains(responseLower, strings.ToLower(pattern)) {
			return true
		}
	}
	return false
}

// hasRecentToolExecutions checks if tools were executed in recent iterations
// hasRecentToolExecutions 检查最近几轮迭代中是否有 tool 被执行
func hasRecentToolExecutions(results []activities.AgentExecutionResult, lookback int) bool {
	start := max(len(results)-lookback, 0)
	for i := start; i < len(results); i++ {
		// Check Go struct first
		// 先检查 Go 结构体
		if hasToolExecution(results[i].ToolExecutions) {
			return true
		}
		// Also check response for tool execution patterns (for Python-executed tools)
		// 再检查 response 中的 tool 执行 pattern（针对 Python 侧执行的 tool）
		if responseIndicatesToolUse(results[i].Response) {
			return true
		}
	}
	return false
}

// truncateString truncates a string to maxLen chars with ellipsis
// truncateString 把字符串截断到 maxLen 个字符并加省略号
/*
[CH28][跳过] 此处到文件末尾是截断与记账两个小函数，纯工具代码，不含任何浏览器语义。
 1. 截断只按长度砍，记账在没有分项用量时按固定比例反推输入输出；两者都不含浏览器语义。
 2. 都不影响主链，阅读时直接跳过。
*/
func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}

// recordBrowserTokenUsage records token usage for browser automation
// recordBrowserTokenUsage 记录浏览器自动化的 token 用量
func recordBrowserTokenUsage(ctx workflow.Context, wfID, sessionID string, opts Options, agentID string, result activities.AgentExecutionResult) {
	inTok := result.InputTokens
	outTok := result.OutputTokens
	if inTok == 0 && outTok == 0 && result.TokensUsed > 0 {
		inTok = result.TokensUsed * 6 / 10
		outTok = result.TokensUsed - inTok
	}

	model := result.ModelUsed
	if strings.TrimSpace(model) == "" {
		if m := pricing.GetPriorityOneModel(opts.ModelTier); m != "" {
			model = m
		}
	}
	provider := result.Provider
	if strings.TrimSpace(provider) == "" {
		provider = imodels.DetectProvider(model)
	}

	recCtx := wopts.WithTokenRecordOptions(ctx)
	_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
		UserID:       opts.UserID,
		SessionID:    sessionID,
		TaskID:       wfID,
		AgentID:      agentID,
		Model:        model,
		Provider:     provider,
		InputTokens:  inTok,
		OutputTokens: outTok,
		Metadata:     map[string]any{"phase": "browser_action"},
	}).Get(recCtx, nil)
	wopts.RecordToolCostEntries(ctx, result, opts.UserID, sessionID, wfID)
}
