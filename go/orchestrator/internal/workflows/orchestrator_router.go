/*
[CH01][导读] 这个文件是全书模式的调度台：同一份输入在这里被分派成不同的 strategy workflow。
 1. 角色：先做早路由（force_research / swarm / browser），再让 decompose 给出模式，最后按策略名分派子 workflow。
 2. 必看：OrchestratorWorkflow（早路由与审批门）、routeStrategyWorkflow（策略名到 workflow 的 switch）、GetVersion 分支（重放兼容）。
 3. 可跳过：browser_use 的 v1 兼容分支、事件发射与 PROGRESS 上报、P2P/swarm 的开关判断。
 4. 上下游：上游是 server.SubmitTask 启的 OrchestratorWorkflow；下游是 strategies.*Workflow，由它们再进 patterns。
*/
/*
[CH10][导读] 规划在这里被触发、被兜底、被路由：一次 activity 调用决定整条任务走 simple 还是 DAG。
 1. 角色：OrchestratorWorkflow 是唯一做「要不要规划、规划失败怎么办、计划交给谁执行」这三件事的地方；预算预检与审批门也在同一段里。
 2. 必看：ExecuteActivity 那处分解调用、紧随其后的失败兜底分支（自造假计划）、预算预检块（产出 budget_agent_max）、simpleByShape/isSimple 判定、以及把计划挂到 input.PreplannedDecomposition 的那一行。
 3. 可跳过：函数前半段的 research_strategy 早路由残留（GetVersion 取值后赋给 _），以及 browser_use v1/v2 兼容分支——后者已有既存注释，不重复。
 4. 上下游：上游是 server.SubmitTask 启动的 workflow；下游是 SimpleTaskWorkflow 或 strategies.DAGWorkflow，两者都从 input 里拿同一份计划。
*/
/*
[CH13][导读] 这个文件回答一个问题：一次提交进来，凭什么落到某个子 workflow 上。它不执行 agent，只做四件事——早路由、规划、预算预检、按策略名分派。
 1. 角色：编排入口的分发器，模板、swarm、research、browser、simple、DAG 六种出口都从这里出门，出口本身永远是一个子 workflow。
 2. 必看：早路由四段的先后（模板、skip_synthesis、swarm、research）、DecomposeTask 那一次调用与失败兜底、预算预检块、末尾 switch 的两条分支、routeStrategyWorkflow 的白名单。
 3. 可跳过：计划摘要的 SSE 事件、分解阶段的 token 记账、浏览器意图的域名表；它们只影响前端呈现与统计口径。
 4. 上下游：上游是 server.SubmitTask 用 ExecuteWorkflow 起它；下游是 strategies 包的各个 workflow，以及本包里的 SimpleTask、Swarm、Agent。
*/
package workflows

import (
	"fmt"
	"maps"
	"os"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	ometrics "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/roles"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/templates"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/strategies"
)

/*
[CH16][导读] 这个文件是全书唯一发生「交接」的地方：它不执行 agent，只决定把控制权交给哪个子 workflow，然后把整包输入递过去。
 1. 角色：分发器。模板、具名 agent、简单、DAG、研究、swarm 六个出口都在这里出门；模板、简单、DAG 与策略分派各发一条 delegation 事件，具名 agent 出口不发。
 2. 必看：模板分支的交接与回落、人工输入信号的代转、具名 agent 路由、简单与 DAG 两条分支的文案与起子 workflow 的顺序。
 3. 可跳过：连续学习路由、研究计划的人工评审块、browser_use 的旧版兼容分支——它们只在特定模式下才走，不影响交接主干。
 4. 上下游：上游是 orchestrator 服务的 SubmitTask；下游是 strategies 包的各个 workflow 与本包的 SimpleTask、Agent、Swarm。
*/
const (
	// DefaultReviewTimeout is how long the workflow waits for human review before timing out.
	// DefaultReviewTimeout 指定 workflow 等待人工审核的时长，超时即放弃。
	DefaultReviewTimeout         = 15 * time.Minute
	ResearchChildWorkflowTimeout = 45 * time.Minute
)

// OrchestratorWorkflow is a thin entrypoint that routes to specialized workflows.
// It performs a single decomposition step, decides the strategy, then delegates
// to an appropriate child workflow. It does not execute agents directly.
// 这是薄入口：只做一次分解、决定策略，然后委派给相应的子 workflow，本身不直接执行 agent。
/*
[CH01][★核心] 书里的自主性分级，在代码里不是 prompt 里的自述，而是这张 switch 白名单。
 1. 决策权归属：模型只在 decompose 阶段给出一个字符串建议，能不能落地取决于这里有没有对应分支；越权建议只是日志里的一行 Warn。
 2. 重放约束：每个行为变化都套了 workflow.GetVersion（如 browser_auto_detect_v2），否则老 history 重放会走进不存在的分支而卡死。
 3. 代价：新增一种模式必须同时改三处（decompose 的枚举、这里的 switch、strategy 实现），模式扩展不是配置而是发版。
*/
func OrchestratorWorkflow(ctx workflow.Context, input TaskInput) (TaskResult, error) {
	logger := workflow.GetLogger(ctx)
	workflowID := workflow.GetInfo(ctx).WorkflowExecution.ID

	logger.Info("Starting OrchestratorWorkflow",
		"query", input.Query,
		"user_id", input.UserID,
		"session_id", input.SessionID,
	)

	// Emit workflow started event with task context
	// 携带 task context 发送 workflow 已开始事件
	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})

	// Initialize control signal handler for pause/resume/cancel
	// 初始化用于 pause/resume/cancel 的 control 信号处理器
	controlHandler := &ControlSignalHandler{
		WorkflowID: workflowID,
		AgentID:    "orchestrator",
		Logger:     logger,
		EmitCtx:    emitCtx,
	}
	controlHandler.Setup(ctx)

	if err := workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflowID,
		EventType:  activities.StreamEventWorkflowStarted,
		AgentID:    "orchestrator",
		Message:    activities.MsgWorkflowStarted(),
		Timestamp:  workflow.Now(ctx),
		Payload: map[string]any{
			"task_context": input.Context, // Include context for frontend 注：把 context 带给前端
		},
	}).Get(ctx, nil); err != nil {
		logger.Warn("Failed to emit workflow started event", "error", err)
	}

	// Start async title generation only if session doesn't have a title yet (non-blocking)
	// Title is generated from query, doesn't need task result, so start early for better UX
	// v2: Check SessionCtx for existing title - more reliable than history length
	// 仅在 session 尚无标题时启动异步标题生成（非阻塞）
	// 标题由 query 生成、不依赖 task 结果，因此尽早启动以改善体验
	// v2：改为检查 SessionCtx 中是否已有标题，比按 history 长度判断更可靠
	titleGateVersion := workflow.GetVersion(ctx, "title_gate_v2", workflow.DefaultVersion, 1)
	needsTitle := true
	if titleGateVersion >= 1 {
		// New behavior: check SessionCtx for existing title
		// 新行为：检查 SessionCtx 中是否已有标题
		if input.SessionCtx != nil {
			if existingTitle, ok := input.SessionCtx["title"].(string); ok && existingTitle != "" {
				needsTitle = false
			}
		}
	} else {
		// Old behavior: check history length (kept for replay compatibility)
		// 旧行为：按 history 长度判断（为兼容重放而保留）
		if len(input.History) > 0 {
			needsTitle = false
		}
	}
	if needsTitle {
		startAsyncTitleGeneration(ctx, input.SessionID, input.Query)
	}

	// Conservative activity options for fast planning
	// 快速规划用的保守 activity 选项
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 60 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	})

	// (Optional) Load router/approval config
	// （可选）加载 router/approval 配置
	var cfg activities.WorkflowConfig
	if err := workflow.ExecuteActivity(actx, activities.GetWorkflowConfig).Get(ctx, &cfg); err != nil {
		// Continue with defaults on failure
		// 失败时继续使用默认值
	}
	simpleThreshold := cfg.SimpleThreshold
	if simpleThreshold == 0 {
		simpleThreshold = 0.3
	}

	templateVersionGate := workflow.GetVersion(ctx, "template_router_v1", workflow.DefaultVersion, 1)
	var templateEntry templates.Entry
	templateFound := false
	templateRequested := false
	var requestedTemplateName, requestedTemplateVersion string
	if templateVersionGate >= 1 {
		requestedTemplateName, requestedTemplateVersion = extractTemplateRequest(input)
		if requestedTemplateName != "" {
			templateRequested = true
			if entry, ok := TemplateRegistry().Find(requestedTemplateName, requestedTemplateVersion); ok {
				templateEntry = entry
				templateFound = true
				if input.Context == nil {
					input.Context = map[string]any{}
				}
				input.Context["template_resolved"] = entry.Key
				input.Context["template_content_hash"] = entry.ContentHash
			}
		}
		if input.DisableAI && !templateFound {
			msg := fmt.Sprintf("requested template '%s' not found", requestedTemplateName)
			if requestedTemplateName == "" {
				msg = "template execution required but no template specified"
			}
			logger.Error("Template requirement cannot be satisfied",
				"template", requestedTemplateName,
				"version", requestedTemplateVersion,
			)
			return TaskResult{
				Success:      false,
				ErrorMessage: msg,
				Metadata: map[string]any{
					"template_requested": requestedTemplateName,
					"template_version":   requestedTemplateVersion,
				},
			}, nil
		}
		if templateRequested && !templateFound {
			logger.Warn("Requested template not found; continuing with heuristic routing",
				"template", requestedTemplateName,
				"version", requestedTemplateVersion,
			)
		}
	}

	learningVersionGate := workflow.GetVersion(ctx, "learning_router_v1", workflow.DefaultVersion, 1)
	/*
		[CH16][跳过] 此处到该 if 块结束为连续学习推荐策略的分支，阅读时直接跳过——它把历史成功率折算成一个策略名，再交给同一个分派函数。
		 1. 值得记的只有一点：推荐出来的策略名如果不在白名单里，只留一行警告然后继续默认路由，不会报错。
		 2. 结论：分支本身没有新的交接语义，真正的交接仍在后面的白名单分派里。
	*/
	if learningVersionGate >= 1 && !templateFound && cfg.ContinuousLearningEnabled {
		if rec, err := recommendStrategy(ctx, input); err == nil && rec != nil && rec.Strategy != "" {
			if input.Context == nil {
				input.Context = map[string]any{}
			}
			input.Context["learning_strategy"] = rec.Strategy
			input.Context["learning_confidence"] = rec.Confidence
			if rec.Source != "" {
				input.Context["learning_source"] = rec.Source
			}
			if result, handled, err := routeStrategyWorkflow(ctx, input, rec.Strategy, "learning", emitCtx, controlHandler); handled {
				return result, err
			}
			logger.Warn("Learning router returned unknown strategy", "strategy", rec.Strategy)
		}
	}

	// Check pause/cancel before routing to child workflow
	// 路由到子 workflow 之前检查 pause/cancel
	if err := controlHandler.CheckPausePoint(ctx, "pre_routing"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// 1) Decompose the task (planning + complexity)
	// 1) 分解 task（规划 + 复杂度）
	/*
		[CH13][★核心] 早路由的第一段就把模板请求截走了：模板命中时一次模型规划都不做，直接起 TemplateWorkflow，而且这一段是全链唯一可以「撤销自己」的路由。
		 1. 顺序即成本：模板、skip_synthesis、swarm、research 依次抢先返回，越靠前的越不消耗规划 token；swarm 与 research 自带规划，再分解一次纯属浪费。
		 2. 可撤销的设计意图：模板子 workflow 报错或返回失败时把命中标记置假，流程继续往下走去分解，而不是把失败直接抛给用户——降级发生在路由层而不是执行层。
		 3. 代价：模板命中意味着这条链没有任何模型参与路由，配置写错时表现为「跑了一个与你描述不符的模板」，日志里只有一行 Warn 留痕。
		 4. 状态：模板名与内容哈希被写回 context，随子 workflow 输入进事件历史，回放时不会再查一次注册表。
	*/
	if templateFound {
		input.TemplateName = templateEntry.Template.Name
		input.TemplateVersion = templateEntry.Template.Version

		templateInput := TemplateWorkflowInput{
			Task:         input,
			TemplateKey:  templateEntry.Key,
			TemplateHash: templateEntry.ContentHash,
		}

		ometrics.WorkflowsStarted.WithLabelValues("TemplateWorkflow", "template").Inc()
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
			EventType:  activities.StreamEventDelegation,
			AgentID:    "orchestrator",
			Message:    activities.MsgHandoffTemplate(templateEntry.Template.Name),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)

		childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		})
		var result TaskResult
		/*
			[CH16][★核心] 交接的宣告与交接本身是两条独立命令，且顺序固定：先发一条 delegation 事件，再走到这一行起子 workflow。
			 1. 前面那条事件的失败被显式吞掉，所以「前端没看到转交提示」不会阻断任务；文案是尽力而为，控制权转移才是主线。
			 2. 顺序不能反：反了就会出现子任务已经开始跑、前端还停在上一屏的几秒空白，而这几秒恰好是用户最想确认有没有人接手的时刻。
			 3. 状态归属：那条事件只是写进 Redis 流的一条消息，不参与任何判定；子 workflow 起没起成功，要看这一行拿到的 Future。
		*/
		templateFuture := workflow.ExecuteChildWorkflow(childCtx, TemplateWorkflow, templateInput)
		var templateExec workflow.Execution
		if err := templateFuture.GetChildWorkflowExecution().Get(childCtx, &templateExec); err != nil {
			return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("Failed to get child execution: %v", err)}, err
		}
		controlHandler.RegisterChildWorkflow(templateExec.ID)
		if err := templateFuture.Get(childCtx, &result); err != nil {
			controlHandler.UnregisterChildWorkflow(templateExec.ID)
			/*
				[CH16][!避坑] 这是全链唯一一处「交接失败还能撤回」的地方：模板子 workflow 报错或返回失败时，把命中标记置假，流程继续往下走 AI 分解。
				 1. 平时写编排容易在这里做成层层兜底：模板坏了退简单、简单坏了退 DAG，每一层都「尽力而为」，最后没人知道实际跑的是哪条路。
				 2. 这段的口径是：模板是可选加速器，坏了可以不用；策略是已经算出来的决定，偷偷换一条会让预算与产物都对不上，所以其他分支一律上抛。
				 3. 开关也在配置里：关掉回落就把错误直接返回，行为可预期，不依赖读代码才知道。
			*/
			if cfg.TemplateFallbackEnabled {
				logger.Warn("Template workflow failed; falling back to AI decomposition", "error", err)
				ometrics.TemplateFallbackTriggered.WithLabelValues("error").Inc()
				ometrics.TemplateFallbackSuccess.WithLabelValues("error").Inc()
				// Allow router to proceed to decomposition path below
				// 允许 router 继续走下方的分解路径
				templateFound = false
			} else {
				result = AddTaskContextToMetadata(result, input.Context)
				return result, err
			}
		} else if !result.Success {
			controlHandler.UnregisterChildWorkflow(templateExec.ID)
			if cfg.TemplateFallbackEnabled {
				logger.Warn("Template workflow returned unsuccessful result; falling back to AI decomposition")
				ometrics.TemplateFallbackTriggered.WithLabelValues("unsuccessful").Inc()
				ometrics.TemplateFallbackSuccess.WithLabelValues("unsuccessful").Inc()
				templateFound = false
			} else {
				scheduleStreamEnd(ctx)
				result = AddTaskContextToMetadata(result, input.Context)
				return result, nil
			}
		} else {
			controlHandler.UnregisterChildWorkflow(templateExec.ID)
			scheduleStreamEnd(ctx)
			result = AddTaskContextToMetadata(result, input.Context)
			return result, nil
		}
	}

	// Early route: skip_synthesis forces SimpleTaskWorkflow, bypassing decomposition.
	// Used by Sagasu NL workflow setup and other flows that produce structured JSON
	// and must not be rewritten by a synthesis LLM call.
	// skip_synthesis 强制走 SimpleTaskWorkflow 并跳过分解，
	// 用于 Sagasu NL 等已产出结构化 JSON、不能被合成 LLM 改写的流程。
	skipSynthesisVersion := workflow.GetVersion(ctx, "skip_synthesis_early_route_v1", workflow.DefaultVersion, 1)
	if skipSynthesisVersion >= 1 && GetContextBool(input.Context, "skip_synthesis") {
		logger.Info("Early route: skip_synthesis forces SimpleTaskWorkflow")

		wfID := workflow.GetInfo(ctx).WorkflowExecution.ID
		input.ParentWorkflowID = wfID

		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: wfID,
			EventType:  activities.StreamEventDelegation,
			AgentID:    "orchestrator",
			Message:    activities.MsgHandoffSimple(),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)

		childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		})
		var result TaskResult
		childFuture := workflow.ExecuteChildWorkflow(childCtx, SimpleTaskWorkflow, input)
		if err := childFuture.Get(ctx, &result); err != nil {
			return TaskResult{Success: false, ErrorMessage: err.Error()}, err
		}
		scheduleStreamEnd(ctx)
		result = AddTaskContextToMetadata(result, input.Context)
		return result, nil
	}

	// Early route: Force SwarmWorkflow bypasses decomposition entirely
	// SwarmWorkflow has its own Lead Agent that does initial planning, so orchestrator-level
	// decomposition is redundant and wastes LLM tokens.
	// SwarmWorkflow 有自己的 Lead Agent 做初始规划，再做一层 orchestrator 分解既冗余又浪费 token。
	forceSwarmVersion := workflow.GetVersion(ctx, "force_swarm_early_route_v1", workflow.DefaultVersion, 1)
	if forceSwarmVersion >= 1 && GetContextBool(input.Context, "force_swarm") {
		logger.Info("Force swarm detected - bypassing orchestrator decomposition, Lead Agent will plan")
		swarmWfID := workflow.GetInfo(ctx).WorkflowExecution.ID
		input.ParentWorkflowID = swarmWfID

		childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		})
		var result TaskResult
		ometrics.WorkflowsStarted.WithLabelValues("SwarmWorkflow", "swarm").Inc()
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: swarmWfID,
			EventType:  activities.StreamEventDelegation,
			AgentID:    "orchestrator",
			Message:    activities.MsgSwarmStarted(),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)
		childFuture := workflow.ExecuteChildWorkflow(childCtx, SwarmWorkflow, input)
		var childExec workflow.Execution
		if err := childFuture.GetChildWorkflowExecution().Get(childCtx, &childExec); err != nil {
			return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("Failed to start SwarmWorkflow: %v", err)}, err
		}
		controlHandler.RegisterChildWorkflow(childExec.ID)

		// HITL: forward human-input signals from parent to SwarmWorkflow child.
		// Uses blocking Receive — goroutine sleeps until a signal arrives (zero polling).
		// Goroutine exits naturally when the workflow context is cancelled (child completes).
		// 用阻塞式 Receive 转发人类输入信号，无轮询；workflow context 取消（子 workflow 结束）时 goroutine 自然退出。
		/*
			[CH16][★核心] 控制权交给子 workflow 之后，信号地址并不会跟着走：前端只知道父的 workflow ID，子 workflow 收不到任何外部信号。
			 1. 这段在父侧开一个阻塞接收的协程，收到人工输入就按子 workflow 的 ID 转发过去；阻塞而不是轮询，没有输入时它一分钱不花。
			 2. 协程的退出靠父上下文取消——子 workflow 结束、父继续往下走时它自然结束，不需要额外的停止信号，也不会泄漏。
			 3. 收益是外部接口保持单入口：调用方永远只面对父 workflow，子 workflow 换了几层都不影响前端；代价是每个跨边界信号都要在这里显式补一条转发。
		*/
		humanInputCh := workflow.GetSignalChannel(ctx, "human-input")
		workflow.Go(ctx, func(gCtx workflow.Context) {
			for {
				var humanMsg map[string]string
				humanInputCh.Receive(gCtx, &humanMsg)
				_ = workflow.SignalExternalWorkflow(gCtx, childExec.ID, "", "human-input", humanMsg).Get(gCtx, nil)
			}
		})

		/*
			[CH16][!避坑] 交接不是「发出去就完事」：父 workflow 从这一行起阻塞，直到子 workflow 结束才拿回控制权，中间不处理任何其他工作。
			 1. 平时写编排容易把交接做成异步投递，然后靠轮询或回调拼结果；这里选择同步等待，是因为父的下一步（收尾、补 context、发结束事件）必须看到结果。
			 2. 代价写在配置里：父关闭策略是「请求取消」，父被终止时会通知子收尾，但子没有机会把半成品交回来——这一层没有断点续传。
			 3. 收益是错误语义简单：子失败就是父失败，错误原样上抛，不会出现「父成功、子还在跑」的中间态。
		*/
		execErr := childFuture.Get(childCtx, &result)
		controlHandler.UnregisterChildWorkflow(childExec.ID)
		if execErr != nil {
			return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("SwarmWorkflow failed: %v", execErr)}, execErr
		}
		scheduleStreamEnd(ctx)
		result = AddTaskContextToMetadata(result, input.Context)
		return result, nil
	}

	// Early route: Force ResearchWorkflow bypasses decomposition entirely
	// ResearchWorkflow has its own query refinement + decompose pipeline, so orchestrator-level
	// decomposition is redundant and wastes LLM tokens.
	// ResearchWorkflow 自带查询精炼 + 分解流水线，再做 orchestrator 分解既冗余又浪费 token。
	if GetContextBool(input.Context, "force_research") {
		logger.Info("Force research detected - bypassing orchestrator decomposition")

		// Inject current date for time awareness (use workflow.Now for Temporal determinism).
		// Version-gated to preserve replay for workflows started before this behavior existed.
		// 用 workflow.Now 保证 Temporal 确定性；加版本闸门，使该行为出现之前启动的 workflow 仍可重放。
		forceResearchDateVersion := workflow.GetVersion(ctx, "force_research_current_date_v1", workflow.DefaultVersion, 1)
		if forceResearchDateVersion >= 1 {
			if _, hasDate := input.Context["current_date"]; !hasDate {
				workflowTime := workflow.Now(ctx)
				input.Context["current_date"] = workflowTime.UTC().Format("2006-01-02")
				input.Context["current_date_human"] = workflowTime.UTC().Format("January 2, 2006")
			}
		}

		// ── HITL: Research Plan Review (optional) ──
		// Check both "require_review: true" (legacy) and "review_plan: manual" (frontend)
		// 同时兼容 "require_review: true"（旧版）与 "review_plan: manual"（前端）两种开关。
		/*
			[CH16][跳过] 此处到研究评审块结束为「研究计划先给人看再执行」的整段逻辑，阅读时直接跳过——它是研究模式专属的人机协作，不是通用交接。
			 1. 只需带走一个事实：评审用一条带 workflow ID 的信号通道加一个定时器做二选一，超时即放弃任务，等待上限被硬编码在十五分钟。
			 2. 结论：这一段与「控制权交给谁」无关，它只是同一个 workflow 内部的等待，读完不增加对交接的理解。
		*/
		requireReview := GetContextBool(input.Context, "require_review") ||
			GetContextString(input.Context, "review_plan") == "manual"
		if requireReview {
			logger.Info("HITL review enabled - generating research plan")

			reviewTimeout := DefaultReviewTimeout
			if t, ok := input.Context["review_timeout"]; ok {
				var seconds int
				switch v := t.(type) {
				case float64:
					seconds = int(v)
				case int:
					seconds = v
				case int32:
					seconds = int(v)
				case int64:
					seconds = int(v)
				case string:
					if parsed, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
						seconds = parsed
					}
				}
				if seconds > 0 {
					reviewTimeout = time.Duration(seconds) * time.Second
				}
			}
			// Safety clamp: keep review wait bounded (docs specify max 15 minutes).
			// 安全兜底：限制审核等待时长上限（文档规定最多 15 分钟）。
			if reviewTimeout > DefaultReviewTimeout {
				reviewTimeout = DefaultReviewTimeout
			}

			// 1) Generate initial research plan via LLM + initialize Redis state
			// 1) 通过 LLM 生成初始 research plan，并初始化 Redis 状态
			var plan activities.ResearchPlanResult
			/*
				[CH19][导读] 本章的人机确认发生在这个文件里，不在研究 workflow 内部：只有请求开了 require_review（或 review_plan=manual）才走这一段——计划先给用户看，用户点了确认才把控制权交给研究流程，没开就直接起研究 workflow。
				 1. 角色：研究模式的前置闸门——生成计划、推给前端、阻塞等待确认，再把确认结果塞进请求上下文，然后才起 ResearchWorkflow。
				 2. 必看：等待确认的那段二选一（信号与计时器）、超时分支怎么收场、确认结果写进哪几个上下文键。
				 3. 可跳过：评审超时时间的解析与钳制，它只决定等多久；以及后面按策略名分派的通用路由逻辑，本章不涉及。
				 4. 上下游：上游是 Gateway 提交进来的查询与会话；下游一是生成计划的 activity（走 LLM 服务的规划端点），二是研究 workflow。
			*/
			planInput := activities.ResearchPlanInput{
				Query:      input.Query,
				Context:    input.Context,
				WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
				SessionID:  input.SessionID,
				UserID:     input.UserID,
				TenantID:   input.TenantID,
				TTL:        reviewTimeout,
			}
			planCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
				StartToCloseTimeout: 60 * time.Second,
				RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
			})
			/*
				[CH19][→下一站] 这里是计划第一次跨进程：Go 侧只把查询与上下文打包，计划的文字完全由 Python 侧的规划端点生成。
				 1. 跨边界字段变化：ResearchPlanInput{Query, Context, WorkflowID, SessionID, UserID, TenantID, TTL} 变成 POST /agent/research-plan 的 {query, context, conversation}。
				 2. 下一站：go/orchestrator/internal/activities/research_plan.go :: GenerateResearchPlan | 跨边界字段变化：Go 结构体转 HTTP JSON，响应回填 Message/Intent/Round，并初始化确认会话。
				 3. 失败语义：这一步失败整单失败，因为没有人看过的计划不允许直接开跑。
			*/
			if err := workflow.ExecuteActivity(planCtx, constants.GenerateResearchPlanActivity, planInput).Get(ctx, &plan); err != nil {
				return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("Failed to generate research plan: %v", err)}, err
			}

			// 2) Emit SSE: plan ready (message already stripped of [RESEARCH_BRIEF] and [INTENT:...])
			// 2) 发送 SSE：plan ready（message 已剥离 [RESEARCH_BRIEF] 与 [INTENT:...]）
			_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
				WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
				EventType:  activities.StreamEventResearchPlanReady,
				AgentID:    "planner",
				Message:    plan.Message,
				Timestamp:  workflow.Now(ctx),
				Payload:    map[string]any{"round": plan.Round, "intent": plan.Intent},
			}).Get(ctx, nil)

			// 3) Wait for user approval Signal or timeout
			// 3) 等待用户批准的 Signal 或超时
			/*
				[CH19][★核心] 确认闸门只有两条路：收到批准信号，或者等到超时；两者互斥，选完就结束等待。
				 1. 信号名带着工作流 ID，所以同一租户并发提交的两个研究任务不会互相收到对方的批准；这是把会话身份编进信号地址，而不是靠载荷里的字段区分。
				 2. 状态归属：等待期间 workflow 只占事件历史，不占线程；进程重启后等待仍在，重放会重新进入同一个选择点。
				 3. 设计意图：把「人要不要看」变成编排层的一个阻塞点，研究流程本身完全不感知人工步骤，因此同一条研究链路既能自动跑也能在确认模式下跑。
				 4. 收益：超时是一个明确结局而不是异常——超时分支会发错误事件与完成事件再返回，前端不会一直停在运行中。
			*/
			sigName := "research-plan-approved-" + workflow.GetInfo(ctx).WorkflowExecution.ID
			ch := workflow.GetSignalChannel(ctx, sigName)
			timerCtx, cancelTimer := workflow.WithCancel(ctx)
			timer := workflow.NewTimer(timerCtx, reviewTimeout)

			var reviewResult activities.ResearchReviewResult
			var timedOut bool

			sel := workflow.NewSelector(ctx)
			sel.AddReceive(ch, func(c workflow.ReceiveChannel, more bool) {
				c.Receive(ctx, &reviewResult)
				cancelTimer() // Cancel the timer so it doesn't linger in Temporal UI 注：取消 timer，避免它一直留在 Temporal UI 上
			})
			sel.AddFuture(timer, func(f workflow.Future) {
				timedOut = true
			})
			sel.Select(ctx)

			/*
				[CH19][!避坑] 平时写人工确认最容易只写一个信号接收：没人点确认，workflow 就永久挂起，占着事件历史与并发配额，直到有人发现。
				 1. 这段用计时器与信号二选一，谁先到谁结束等待；收到信号时立刻取消计时器，避免它继续留在事件历史里干扰排查。
				 2. 超时不是抛错：先发一条错误事件说明超时，再发一条完成事件让前端从运行中状态退出，最后以未成功返回。
				 3. 避开的是静默挂起与前端状态卡死：这两个问题在演示环境都看不出来，只在没有人值守的夜里出现。
				 4. 代价是确认窗口有上限，长会话说服用户改需求需要重新提交；这是拿确定性换掉了无限等待。
			*/
			if timedOut {
				wfID := workflow.GetInfo(ctx).WorkflowExecution.ID
				logger.Warn("HITL review timed out", "workflow_id", wfID)
				_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
					WorkflowID: wfID,
					EventType:  activities.StreamEventErrorOccurred,
					AgentID:    "planner",
					Message:    activities.MsgResearchTimedOut(),
					Timestamp:  workflow.Now(ctx),
				}).Get(ctx, nil)
				// Emit WORKFLOW_COMPLETED so frontend/SSE can transition out of "running"
				// 发送 WORKFLOW_COMPLETED，使前端/SSE 能从 "running" 状态切换出去
				_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
					WorkflowID: wfID,
					EventType:  activities.StreamEventWorkflowCompleted,
					AgentID:    "orchestrator",
					Message:    activities.MsgWorkflowCompleted(),
					Timestamp:  workflow.Now(ctx),
				}).Get(ctx, nil)
				return TaskResult{Success: false, ErrorMessage: "research plan review timed out"}, nil
			}

			// 4) Inject confirmed plan and research brief into context
			// 4) 把确认后的 plan 与 research brief 注入 context
			input.Context["confirmed_plan"] = reviewResult.FinalPlan
			input.Context["review_conversation"] = reviewResult.Conversation
			if reviewResult.ResearchBrief != "" {
				input.Context["research_brief"] = reviewResult.ResearchBrief
			}

			// 5) Emit SSE: plan approved
			// 5) 发送 SSE：plan approved
			_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
				WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
				EventType:  activities.StreamEventResearchPlanApproved,
				AgentID:    "planner",
				Message:    activities.MsgResearchConfirmed(),
				Timestamp:  workflow.Now(ctx),
			}).Get(ctx, nil)

			logger.Info("HITL review approved, continuing with research",
				"conversation_rounds", len(reviewResult.Conversation),
			)
		}
		// ── End HITL review ──

		// Force research still needs token budget preflight so downstream
		// pattern calls use budgeted execution paths and record tool costs.
		// Version-gated: in-flight workflows started before this code must not
		// encounter the new BudgetPreflight activity during replay.
		// 强制研究路径仍需 budget 预检，使下游 pattern 调用走 budget 执行路径并记录 tool 成本；
		// 版本闸门：新代码上线前启动的 workflow 重放时不得遇到新增的 BudgetPreflight activity。
		forceResearchBudgetVersion := workflow.GetVersion(ctx, "force_research_budget_v1", workflow.DefaultVersion, 1)
		if forceResearchBudgetVersion >= 1 && input.UserID != "" {
			est := EstimateTokensWithConfig(activities.DecompositionResult{
				ComplexityScore: 0.5,
				Subtasks:        []activities.Subtask{{ID: "force_research-1"}},
			}, &cfg)
			if res, err := BudgetPreflight(ctx, input, est); err == nil && res != nil {
				if !res.CanProceed {
					scheduleStreamEnd(ctx)
					out := TaskResult{Success: false, ErrorMessage: res.Reason, Metadata: map[string]any{"budget_blocked": true}}
					out = AddTaskContextToMetadata(out, input.Context)
					return out, nil
				}
				if input.Context == nil {
					input.Context = map[string]any{}
				}
				input.Context["budget_remaining"] = res.RemainingTaskBudget
				// ResearchWorkflow distributes budget internally; pass full remaining.
				// ResearchWorkflow 内部自行分配 budget，这里传入全部剩余额度。
				agentMax := res.RemainingTaskBudget
				if v := os.Getenv("TOKEN_BUDGET_PER_AGENT"); v != "" {
					if n, err := strconv.Atoi(v); err == nil && n > 0 && n < agentMax {
						agentMax = n
					}
				}
				if capv, ok := input.Context["token_budget_per_agent"].(int); ok && capv > 0 && capv < agentMax {
					agentMax = capv
				}
				if capv, ok := input.Context["token_budget_per_agent"].(float64); ok && capv > 0 && int(capv) < agentMax {
					agentMax = int(capv)
				}
				// Cap at remaining quota for free-tier users
				// 对免费额度用户按剩余配额封顶
				agentMax = CapBudgetAtQuotaRemaining(ctx, input.TenantID, agentMax)
				input.Context["budget_agent_max"] = agentMax
			}
		}

		// Set parent workflow ID for unified event streaming (must be set before routing)
		// 设置 parent workflow ID 以便统一事件流（必须在路由之前设置）
		parentWorkflowID := workflow.GetInfo(ctx).WorkflowExecution.ID
		input.ParentWorkflowID = parentWorkflowID

		// Emit delegation event
		// 发送 delegation 事件
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: parentWorkflowID,
			EventType:  activities.StreamEventDelegation,
			AgentID:    "orchestrator",
			Message:    activities.MsgWorkflowRouting(),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)

		ometrics.WorkflowsStarted.WithLabelValues("ResearchWorkflow", "force_research").Inc()

		strategiesInput := convertToStrategiesInput(input)
		var strategiesResult strategies.TaskResult
		childOpts := workflow.ChildWorkflowOptions{
			ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		}
		v := workflow.GetVersion(ctx, "research_child_timeout_v1", workflow.DefaultVersion, 1)
		if v >= 1 {
			childOpts.WorkflowExecutionTimeout = ResearchChildWorkflowTimeout
		}
		childCtx := workflow.WithChildOptions(ctx, childOpts)
		researchFuture := workflow.ExecuteChildWorkflow(childCtx, strategies.ResearchWorkflow, strategiesInput)
		var researchExec workflow.Execution
		if err := researchFuture.GetChildWorkflowExecution().Get(childCtx, &researchExec); err != nil {
			return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("Failed to get child execution: %v", err)}, err
		}
		controlHandler.RegisterChildWorkflow(researchExec.ID)
		execErr := researchFuture.Get(childCtx, &strategiesResult)
		controlHandler.UnregisterChildWorkflow(researchExec.ID)

		scheduleStreamEnd(ctx)

		if execErr != nil {
			controlHandler.EmitCancelledIfNeeded(ctx, execErr.Error())
			// Preserve child's failure metadata (e.g. partial_result, phase, token counts)
			// 保留子 workflow 的失败元数据（如 partial_result、phase、token 计数）
			result := convertFromStrategiesResult(strategiesResult)
			result = AddTaskContextToMetadata(result, input.Context)
			return result, execErr
		}
		result := convertFromStrategiesResult(strategiesResult)
		result = AddTaskContextToMetadata(result, input.Context)
		return result, nil
	}

	// Early route: research_strategy context values.
	// Generic research depth hints (quick/standard/deep/academic) are
	// handled by the existing force_research + post-decomposition paths.
	// Enterprise strategies removed in OSS
	// are not available in the OSS version.
	// 早路由：research_strategy 的 context 取值。
	// 通用 research 深度提示（quick/standard/deep/academic）由既有的
	// force_research 与分解后路径处理。
	// 企业版策略在 OSS 中已被移除，
	// 在 OSS 版本中不提供。
	earlyStrategyRouteVersion := workflow.GetVersion(ctx, "research_strategy_early_route_v1", workflow.DefaultVersion, 1)
	/*
		[CH10][跳过] 此处到该行赋值结束为 research_strategy 早路由的历史兼容残留，不影响理解主链，阅读时直接跳过。
		 1. 它做的事：取一个版本号然后赋给 _，注释写明「为兼容 Temporal 重放而保留」；真正的 research 早路由在函数前半段，靠 context 里的 force_research 判断。
		 2. 结论：这一行不改变任何行为，删掉会让老 history 重放走进不存在的分支，所以它必须留着，但不必读。
	*/
	_ = earlyStrategyRouteVersion // Preserved for Temporal replay compatibility 注：为兼容 Temporal 重放而保留

	// 1) Decompose the task (planning + complexity)
	// Add history to context for decomposition to be context-aware
	// 1) 分解 task（规划 + 复杂度）
	// 把 history 加入 context，使分解具备上下文感知
	decompContext := make(map[string]any)
	if input.Context != nil {
		maps.Copy(decompContext, input.Context)
	}
	// Inject current date for time awareness (use workflow.Now for Temporal determinism)
	// Only inject if not already provided (allow user override)
	// 注入当前日期以提供时间感知（用 workflow.Now 保证 Temporal 确定性）
	// 仅在尚未提供时才注入（允许用户覆盖）
	if _, hasDate := decompContext["current_date"]; !hasDate {
		workflowTime := workflow.Now(ctx)
		decompContext["current_date"] = workflowTime.UTC().Format("2006-01-02")
		decompContext["current_date_human"] = workflowTime.UTC().Format("January 2, 2006")
	}
	// Inject P2P flag so decomposition prompt can include produces/consumes fields
	// 注入 P2P 开关，使分解 prompt 能带上 produces/consumes 字段
	if cfg.P2PCoordinationEnabled {
		decompContext["p2p_enabled"] = true
	}
	// Add history for context awareness in decomposition
	// 为分解的上下文感知加入 history
	if len(input.History) > 0 {
		// Convert history to a single string for the decompose endpoint
		// 把 history 拼成单个字符串供 decompose 接口使用
		historyLines := convertHistoryForAgent(input.History)
		decompContext["history"] = strings.Join(historyLines, "\n")
	}

	var decomp activities.DecompositionResult

	// If a single-purpose agent is specified, bypass LLM decomposition entirely.
	// AgentWorkflow is already fully deterministic and self-contained.
	// 若指定了单一用途的 agent，则完全跳过 LLM 分解。
	// AgentWorkflow 本身已完全确定且自包含。
	agentPresent := false
	if input.Context != nil {
		if agentID, ok := input.Context["agent"].(string); ok && agentID != "" {
			agentPresent = true
			logger.Info("Agent specified - bypassing LLM decomposition", "agent_id", agentID)

			// Pass through suggested_tools from API context (e.g., Sagasu sends ["web_search"]
			// for setup conversations so the agent can resolve company names to URLs).
			// 透传 API context 中的 suggested_tools（例如 Sagasu 会传 ["web_search"]
			// 用于 setup 会话，让 agent 能把公司名解析成 URL）。
			var agentTools []string
			if toolsVal, ok := input.Context["suggested_tools"]; ok {
				if arr, ok := toolsVal.([]any); ok {
					for _, v := range arr {
						if s, ok := v.(string); ok {
							agentTools = append(agentTools, s)
						}
					}
				}
			}

			decomp = activities.DecompositionResult{
				Mode:              "simple",
				ComplexityScore:   0.0,
				ExecutionStrategy: "sequential",
				ConcurrencyLimit:  1,
				Subtasks: []activities.Subtask{
					{
						ID:              "task-1",
						Description:     fmt.Sprintf("Execute agent %s", agentID),
						Dependencies:    []string{},
						EstimatedTokens: 0,
						SuggestedTools:  agentTools,
						ToolParameters:  map[string]any{},
					},
				},
				TotalEstimatedTokens: 0,
				TokensUsed:           0,
				InputTokens:          0,
				OutputTokens:         0,
			}
		}
	}

	// Check if a role is specified - if so, bypass LLM decomposition and create simple plan.
	// Role-specific agents have their own internal multi-step logic, so orchestrator-level
	// decomposition is unnecessary and can conflict with role-specific output contracts.
	// 检查是否指定了 role：若有则跳过 LLM 分解，直接生成简单的 plan。
	// role 专属 agent 自带内部多步逻辑，因此 orchestrator 这一层的
	// 分解是多余的，还可能与 role 专属的输出契约冲突。
	rolePresent := false
	if !agentPresent && input.Context != nil {
		if role, ok := input.Context["role"].(string); ok && role != "" {
			rolePresent = true
			roleTools := roles.AllowedTools(role)
			logger.Info("Role specified - bypassing LLM decomposition", "role", role, "tool_count", len(roleTools))

			// Emit ROLE_ASSIGNED event
			// 发送 ROLE_ASSIGNED 事件
			_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
				WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
				EventType:  activities.StreamEventRoleAssigned,
				AgentID:    role,
				Message:    activities.MsgRoleAssigned(role),
				Timestamp:  workflow.Now(ctx),
				Payload: map[string]any{
					"role":       role,
					"tools":      roleTools,
					"tool_count": len(roleTools),
				},
			}).Get(ctx, nil)

			// Create a simple single-subtask plan
			// 生成只含单个 subtask 的简单 plan
			decomp = activities.DecompositionResult{
				Mode:              "simple",
				ComplexityScore:   0.5,
				ExecutionStrategy: "sequential",
				ConcurrencyLimit:  1,
				Subtasks: []activities.Subtask{
					{
						ID:              "task-1",
						Description:     input.Query,
						Dependencies:    []string{},
						EstimatedTokens: 5000,
						SuggestedTools:  append([]string(nil), roleTools...),
						ToolParameters:  map[string]any{}, // Agent constructs from context 注：由 agent 从 context 构造
					},
				},
				TotalEstimatedTokens: 5000,
				TokensUsed:           0, // No LLM call for decomposition 注：分解不调用 LLM
				InputTokens:          0,
				OutputTokens:         0,
			}

			// Check pause/cancel after role assignment - signal may have arrived during setup
			// role 分配后检查 pause/cancel —— 信号可能在 setup 期间就已到达
			if err := controlHandler.CheckPausePoint(ctx, "post_role_assignment"); err != nil {
				return TaskResult{Success: false, ErrorMessage: err.Error()}, err
			}
		}
	}

	// If no role, proceed with normal LLM decomposition
	// 若无 role，则走正常的 LLM 分解
	if !rolePresent && !agentPresent {
		// Emit "Understanding your request" before decomposition
		// 在分解前发送 "Understanding your request"
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
			EventType:  activities.StreamEventProgress,
			AgentID:    "planner",
			Message:    activities.MsgUnderstandingRequest(),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)

		/*
			[CH10][★核心] 整个规划阶段只有一次 activity 调用：60 秒超时、最多 3 次，输入里的工具列表显式传 nil。
			 1. 机制：actx 是 60s/3 次的 activity 选项，而 activity 内部的 HTTP 客户端另有自己的 30s（compose 覆盖为 90s）；两层超时叠加，最坏情况一次规划能拖到三分钟以上，期间任务一直停在「理解你的请求」这一步。
			 2. AvailableTools 传 nil 不是遗漏：注释写明让 llm-service 从 registry 与 role 预设自行推导，所以规划时能看见哪些工具，真相在 Python 侧的注册表里，改编排层配置不会改变它。
			 3. 状态落点：入参与返回值都进 Event History；重放时不会重新调用模型，而是直接读回这份计划——这是规划结果唯一的持久化位置，Postgres 里只有事后一条 token 用量记录。
			 4. 设计取舍：把规划做成 activity 而非 workflow 内部计算，换来「模型只被问一次」；代价是规划与执行之间没有中间检查点，人只能在审批门里整体放行或整体拒绝。
		*/
		if err := workflow.ExecuteActivity(actx, constants.DecomposeTaskActivity, activities.DecompositionInput{
			Query:          input.Query,
			Context:        decompContext,
			AvailableTools: nil, // Let llm-service derive tools from registry + role preset 注：由 llm-service 根据 registry 与 role 预设推导 tool
		}).Get(ctx, &decomp); err != nil {
			/*
				[CH10][!坑点] 规划失败不会让任务失败：这里直接造一个复杂度 0.1 的单子任务计划，继续往下跑。
				 1. 触发条件：Python 返回 503、HTTP 超时、或 JSON 解码失败——三种完全不同的原因在这里合并成同一个 err。
				 2. 静默后果：用户只看到一条「正在分析」的进度事件，最终 status 是 success；一个本该拆成五步的任务被一次性丢给 ReAct，答案质量下降但没有任何错误标记，metadata 里也看不出规划失败过。
				 3. 正常做法：规划失败要么显式失败并告知用户，要么在结果 metadata 里标 planning_failed 并把判定依据带出来，让调用方能区分「真的简单」与「没规划成」。
				 4. 生产写法：把 DecompositionErrors 指标接到告警，并给兜底计划打一个可观测标签——否则这条路径永远静默。
			*/
			logger.Warn("Task decomposition failed, falling back to SimpleTaskWorkflow", "error", err)
			// Emit warning event
			// 发送 warning 事件
			_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
				WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
				EventType:  activities.StreamEventProgress,
				AgentID:    "planner",
				Message:    activities.MsgDecompositionFailed(),
				Timestamp:  workflow.Now(ctx),
			}).Get(ctx, nil)

			// Create fallback decomposition for SimpleTaskWorkflow
			// 为 SimpleTaskWorkflow 构造兜底分解结果
			decomp = activities.DecompositionResult{
				Mode:              "simple",
				ComplexityScore:   0.1, // Low complexity to trigger SimpleTaskWorkflow 注：低复杂度以触发 SimpleTaskWorkflow
				ExecutionStrategy: "sequential",
				CognitiveStrategy: "",
				Subtasks: []activities.Subtask{
					{
						ID:           "1",
						Description:  input.Query,
						TaskType:     "generic",
						Dependencies: []string{},
					},
				},
				TotalEstimatedTokens: 5000,
				TokensUsed:           0, // No LLM call for fallback decomposition 注：兜底分解不调用 LLM
				InputTokens:          0,
				OutputTokens:         0,
			}
			logger.Info("Created fallback decomposition for simple execution", "query", input.Query)
		}

		// Check pause/cancel after decomposition - signal may have arrived during the activity
		// 分解后检查 pause/cancel —— 信号可能在 activity 执行期间到达
		if err := controlHandler.CheckPausePoint(ctx, "post_decomposition"); err != nil {
			return TaskResult{Success: false, ErrorMessage: err.Error()}, err
		}
	}

	// Record decomposition usage if provided
	// 若分解结果带用量信息则记录之
	/*
		[CH13][跳过] 此处到用量记录活动调用结束为规划阶段的记账逻辑，阅读时直接跳过——它把分解那一次模型调用的用量写进 token 流水。
		 1. 输入与输出都没上报时按六四分，模型名为空就留空交给下游按档位反查；这与预算预检是两套账，别把它当配额控制点。
		 2. 结论：改它只影响成本报表的准确度，不影响谁能跑、跑多少。
	*/
	if decomp.TokensUsed > 0 || decomp.InputTokens > 0 || decomp.OutputTokens > 0 {
		inTok := decomp.InputTokens
		outTok := decomp.OutputTokens
		if inTok == 0 && outTok == 0 && decomp.TokensUsed > 0 {
			inTok = int(float64(decomp.TokensUsed) * 0.6)
			outTok = decomp.TokensUsed - inTok
		}
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		recCtx := opts.WithTokenRecordOptions(ctx)
		_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
			UserID:              input.UserID,
			SessionID:           input.SessionID,
			TaskID:              wid,
			AgentID:             "decompose",
			Model:               decomp.ModelUsed,
			Provider:            decomp.Provider,
			InputTokens:         inTok,
			OutputTokens:        outTok,
			CacheReadTokens:     decomp.CacheReadTokens,
			CacheCreationTokens: decomp.CacheCreationTokens,
			Metadata:            map[string]any{"phase": "decompose"},
		}).Get(ctx, nil)
	}

	logger.Info("Routing decision",
		"complexity", decomp.ComplexityScore,
		"mode", decomp.Mode,
		"num_subtasks", len(decomp.Subtasks),
		"cognitive_strategy", decomp.CognitiveStrategy,
	)

	// Emit a human-friendly plan summary with payload (steps + deps)
	// 发送便于人阅读的 plan 摘要，payload 含步骤与依赖
	{
		/*
			[CH13][跳过] 此处到计划摘要事件发出为止是给前端看的展示逻辑，阅读时直接跳过——它把计划摊成步骤与依赖两组数据，只进事件流，不参与任何判定。
			 1. 值得记的只有一处：这是前端「计划已生成」那一屏的唯一来源，删掉不影响任务结果，只影响观感。
			 2. 结论：它既不改变路由，也不改变预算，读它对理解主链没有帮助。
		*/
		steps := make([]map[string]any, 0, len(decomp.Subtasks))
		deps := make([]map[string]string, 0, 4)
		for _, st := range decomp.Subtasks {
			steps = append(steps, map[string]any{
				"id":   st.ID,
				"name": st.Description,
				"type": st.TaskType,
			})
			for _, d := range st.Dependencies {
				deps = append(deps, map[string]string{"from": d, "to": st.ID})
			}
		}
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
			EventType:  activities.StreamEventProgress,
			AgentID:    "planner",
			Message:    activities.MsgPlanCreated(len(steps)),
			Timestamp:  workflow.Now(ctx),
			Payload:    map[string]any{"plan": steps, "deps": deps},
		}).Get(ctx, nil)
	}

	// Propagate the plan to child workflows to avoid a second decompose
	// 把 plan 传给子 workflow，避免二次分解
	/*
		[CH10][→下一站] 计划在这一行从「router 的局部变量」变成「子 workflow 的输入」，此后不再有第二次规划。
		 1. 下一站：go/orchestrator/internal/workflows/strategies/dag.go :: DAGWorkflow | 跨边界字段变化：DecompositionResult（指针） -> strategies.TaskInput.PreplannedDecomposition -> DAGWorkflow 内的一次值拷贝；Temporal 会把它序列化进子 workflow 的输入事件。
		 2. 关键点：正因为这一行，dag.go 里「没有预计划就自己调 DecomposeTask」的分支在正常链路里永不执行，只在 DAGWorkflow 被别的入口直接启动时才有用。
	*/
	input.PreplannedDecomposition = &decomp

	// 1.5) Budget preflight (estimate based on plan)
	// 1.5) budget 预检（按 plan 估算）
	/*
		[CH13][★核心] 预检在路由链上的位置是固定的：排在分解之后（除数要有子任务数），排在审批与形状判据之前（它要给子 workflow 定预算）。
		 1. 它唯一写回 context 的东西是一个整数 agentMax——单次模型调用的输出上限，不是这个 agent 的累计额度，累计由真正执行的那层另记。
		 2. 三道夹紧依次收窄：剩余额度 ÷ 子任务数、环境变量 TOKEN_BUDGET_PER_AGENT、请求 context 里的同名上限，最后再被剩余配额压一次。
		 3. 这个数写进事件历史之后就固定，重放不重算——中途给用户加额度，对已经开跑的任务没有影响。
		 4. 读法：把它当「分派前最后一道改数字的门」，而不是配额控制点；扣账发生在 agent 执行的那次活动里。
	*/
	if input.UserID != "" { // Only check when we have a user scope 注：仅在存在 user 作用域时才检查
		/*
			[CH10][★核心] budget_agent_max 是这一层唯一真正影响执行的数字，而它的来源不是计划里的 token 估算。
			 1. 机制：EstimateTokensWithConfig 按子任务数与复杂度重算一个粗估（不读 TotalEstimatedTokens），随后 agentMax = RemainingTaskBudget / n（n 为子任务数，0 时按 1），再被 TOKEN_BUDGET_PER_AGENT、context 里的 token_budget_per_agent、剩余配额三道依次夹紧。
			 2. 字段变形：这个整数写进 input.Context["budget_agent_max"]，随子 workflow 输入进 Event History，最后在 patterns 层变成 BudgetedAgentInput.MaxTokens——它是单次调用的上限，不是这个 agent 的累计额度。
			 3. 边界：只有 UserID 非空才做预检；匿名调用既不算预算也不写这个键，于是 patterns 层走的是没有 budget 的 ExecuteAgent 分支，两条路径记账方式不同。
			 4. 重启影响：预算值一旦写进 history 就固定，重放不会重算，所以中途调整配额对已在跑的任务无效。
		*/
		est := EstimateTokensWithConfig(decomp, &cfg)
		if res, err := BudgetPreflight(ctx, input, est); err == nil && res != nil {
			if !res.CanProceed {
				// Best-effort title generation even when budget preflight blocks execution
				// 即使 budget 预检拦截执行，也尽力生成标题
				scheduleStreamEnd(ctx)
				out := TaskResult{Success: false, ErrorMessage: res.Reason, Metadata: map[string]any{"budget_blocked": true}}
				out = AddTaskContextToMetadata(out, input.Context)
				return out, nil
			}
			// Pass budget info to child workflows via context
			// 通过 context 把 budget 信息传给子 workflow
			if input.Context == nil {
				input.Context = map[string]any{}
			}
			// Propagate current_date to all child workflows (if not already set)
			// 把 current_date 传给所有子 workflow（若尚未设置）
			if _, hasDate := input.Context["current_date"]; !hasDate {
				workflowTime := workflow.Now(ctx)
				input.Context["current_date"] = workflowTime.UTC().Format("2006-01-02")
				input.Context["current_date_human"] = workflowTime.UTC().Format("January 2, 2006")
			}
			input.Context["budget_remaining"] = res.RemainingTaskBudget
			n := len(decomp.Subtasks)
			if n == 0 {
				n = 1
			}
			agentMax := res.RemainingTaskBudget / n
			// Optional clamp: environment or request context can cap per-agent budget
			// 可选封顶：环境变量或请求 context 可限制单 agent 的 budget
			if v := os.Getenv("TOKEN_BUDGET_PER_AGENT"); v != "" {
				if n, err := strconv.Atoi(v); err == nil && n > 0 && n < agentMax {
					agentMax = n
				}
			}
			if capv, ok := input.Context["token_budget_per_agent"].(int); ok && capv > 0 && capv < agentMax {
				agentMax = capv
			}
			if capv, ok := input.Context["token_budget_per_agent"].(float64); ok && capv > 0 && int(capv) < agentMax {
				agentMax = int(capv)
			}
			// Cap at remaining quota for free-tier users
			// 对免费额度用户按剩余配额封顶
			agentMax = CapBudgetAtQuotaRemaining(ctx, input.TenantID, agentMax)
			input.Context["budget_agent_max"] = agentMax
		}
	}

	// 1.6) Approval gate (optional, config-driven or explicit request)
	// 1.6) 审批闸门（可选，由配置或显式请求触发）
	if cfg.ApprovalEnabled {
		// Override policy thresholds via config if provided
		// Note: current CheckApprovalPolicy uses default thresholds; we gate invocation here
		// 若提供了配置，则用它覆盖策略阈值
		// 注意：当前 CheckApprovalPolicy 使用默认阈值，这里由我们决定是否调用
	}
	/*
		[CH01][★核心] 人工审批是任务级开关，卡在「要不要开始」，而不是「要不要执行某个工具」。
		 1. 位置：在分解与路由之前调用 CheckApprovalPolicy，因此审批通过前不会有任何 activity 跑出去。
		 2. 状态：审批等待发生在 workflow 内（信号/超时），结果进 Event History，重放不会二次打扰人。
		 3. 缺口：没有单次工具级确认——危险工具只能靠候选池过滤，执行时无人复核，这一点与「高危操作双人复核」的生产惯例有距离。
	*/
	if cfg.ApprovalEnabled || input.RequireApproval {
		// Build policy from config
		// 按配置构造 policy
		pol := activities.ApprovalPolicy{
			ComplexityThreshold: cfg.ApprovalComplexityThreshold,
			TokenBudgetExceeded: false,
			RequireForTools:     cfg.ApprovalDangerousTools,
		}
		/*
			[CH13][!避坑] 人工审批卡在「分派之前」而不是卡在某个工具调用之前：审批没通过，一个 activity 都不会跑出去。
			 1. 平时容易踩的雷：把审批做进执行器，任务已经跑了一半才停下来等人，前面的 token 白花，状态还停在运行中，前端无从解释。
			 2. 这里的顺序是：先按配置与请求算出要不要审批，要就发一条审批请求，然后用选择器同时等信号与定时器，谁先到用谁，超时按拒绝处理。
			 3. 等待发生在 workflow 内部，结果与信号都进事件历史，重放不会第二次打扰人；这比用数据库轮询表要稳，也不会因为进程重启丢掉等待中的审批。
			 4. 边界：审批粒度是整份计划而不是单次工具调用——想给高危操作二次确认，得把它拆成独立任务单独挂审批，而不是指望这一层。
		*/
		if need, reason := CheckApprovalPolicyWith(pol, input, decomp); need {
			if ar, err := RequestAndWaitApproval(ctx, input, reason); err != nil {
				// Best-effort title generation even on approval flow errors
				// 即使审批流程出错也尽力生成标题
				scheduleStreamEnd(ctx)
				out := TaskResult{Success: false, ErrorMessage: fmt.Sprintf("approval request failed: %v", err)}
				out = AddTaskContextToMetadata(out, input.Context)
				return out, err
			} else if ar == nil || !ar.Approved {
				msg := reason
				if ar != nil && ar.Feedback != "" {
					msg = ar.Feedback
				}
				// Best-effort title generation even when approval is denied
				// 即使审批被拒也尽力生成标题
				scheduleStreamEnd(ctx)
				out := TaskResult{Success: false, ErrorMessage: fmt.Sprintf("approval denied: %s", msg)}
				out = AddTaskContextToMetadata(out, input.Context)
				return out, nil
			}
		}
	}

	// 2) Routing rules (simple, cognitive, supervisor, dag)
	// Treat as simple ONLY when truly one-shot (no tools, no deps) AND below threshold
	// 仅当真正是一次性 task（无 tool、无依赖）且低于阈值时，才按 simple 处理。
	/*
		[CH13][!避坑] 判断「简单」时不只看复杂度，还要求计划形状真的没有工具、没有依赖——这一步挡掉了路由里最常见的一次误判。
		 1. 平时容易踩的雷：拿一个分数当唯一判据，分数低的请求被送进「单 agent 直接答」的路径，模型手里没有工具，只能把答案编得像真的。
		 2. 这段把工具、依赖、上游产出与消费、工具参数四样任一存在都算「需要工具」，于是带搜索的单步任务会走 DAG 的 pattern 路径，工具白名单才真正生效。
		 3. 一个例外写得很克制：显式指定 role 时不再为它判工具，因为 role 自带白名单——例外只开给一类调用，不是对所有调用放宽。
		 4. 避开的是线上最难查的一类投诉：明明配了搜索工具却答不出现价，而任务状态显示成功。
	*/
	needsTools := false
	for _, st := range decomp.Subtasks {
		if len(st.SuggestedTools) > 0 || len(st.Dependencies) > 0 || len(st.Consumes) > 0 || len(st.Produces) > 0 {
			needsTools = true
			break
		}
		if len(st.ToolParameters) > 0 {
			needsTools = true
			break
		}
	}
	if rolePresent {
		needsTools = false
	}
	simpleByShape := len(decomp.Subtasks) == 0 || (len(decomp.Subtasks) == 1 && !needsTools)
	/*
		[CH10][★核心] 「简单」有两条判据，缺一不可：复杂度低于阈值，并且计划形状真的只有一步。
		 1. 机制：needsTools 在任一子任务带工具、带依赖、带 consumes/produces 或带工具参数时为真；simpleByShape 要求子任务数为 0，或只有一个且不需要工具；两条同时成立才走 SimpleTaskWorkflow。
		 2. 为什么这样切：只看复杂度会把「查一下今天的汇率」判成简单任务而丢掉 web_search；加上形状判据后，单个带工具的子任务会走 DAG 的 pattern 路径，工具白名单才生效。
		 3. 一个例外：rolePresent 时强制 needsTools=false——role 专属 agent 自带工具白名单，编排层不再为它判工具，带 role 的单步任务因此稳定走 simple。
		 4. 后果：simple 路径只把 subtask[0] 的 suggested_tools 传给下游；形状判据已经保证走到这里最多只有一个子任务，不会丢步骤。
	*/
	isSimple := decomp.ComplexityScore < simpleThreshold && simpleByShape

	// Set parent workflow ID for child workflows to use for unified event streaming
	// MUST be set BEFORE any strategy workflow routing to ensure events go to parent
	// 设置 parent workflow ID，供子 workflow 统一事件流使用
	// 必须在任何 strategy workflow 路由之前设置，确保事件发往 parent
	parentWorkflowID := workflow.GetInfo(ctx).WorkflowExecution.ID
	/*
		[CH16][★核心] 交接前必须先把「事件该发到哪个流」写进输入，这一行决定了子 workflow 的输出挂在哪条流上。
		 1. 子 workflow 拿到的不是自己的 ID 而是父的 ID，所有事件都发到父那条流；前端因此只看到一条时间线，而不是父一条、子一条并行。
		 2. 赋值位置很关键：它排在所有策略分派之前，晚一行就会有子 workflow 用空 ID 发事件，那些事件落进一个没人订阅的键。
		 3. 状态归属：这个字段随输入进子 workflow 的事件历史，重放时值不变；它不影响判定，只影响可观测性。
	*/
	input.ParentWorkflowID = parentWorkflowID

	// Route to AgentWorkflow if context.agent is present (single-purpose deterministic agents)
	// context.agent 存在时路由到 AgentWorkflow（单一用途的确定性 agent）
	if input.Context != nil {
		if agentID, ok := input.Context["agent"].(string); ok && agentID != "" {
			logger.Info("Routing to AgentWorkflow based on context.agent", "agent_id", agentID)

			// Convert to agent workflow input
			// 转换为 agent workflow 的输入
			/*
				[CH16][★核心] 这是最彻底的一次交接：控制权整个交给一个按名字选定的 agent，父层只等结果，连策略判定都不做。
				 1. 目标由提交方在 context 里点名，不由计划决定；所以它排在分解之后、策略之前，一旦命中就直接返回，后面所有路由都不执行。
				 2. 载荷换了结构：从任务输入转成 agent 输入，query、context、历史都要重新映射一遍，这一步转错字段不会报错，只会让 agent 看不到上下文。
				 3. 状态：父 workflow 除了一个 Future 之外不持有任何东西，agent 的内部状态全在子 workflow 的事件历史里。
			*/
			agentInput, err := ConvertAgentInputFromTask(input)
			if err != nil {
				logger.Error("Failed to convert agent input", "error", err)
				return TaskResult{Success: false, ErrorMessage: err.Error()}, err
			}

			// Execute AgentWorkflow as child
			// 以子 workflow 形式执行 AgentWorkflow
			childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
				ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
			})
			var agentOutput AgentWorkflowOutput
			err = workflow.ExecuteChildWorkflow(childCtx, AgentWorkflow, *agentInput).Get(ctx, &agentOutput)
			if err != nil {
				return TaskResult{Success: false, ErrorMessage: err.Error()}, err
			}

			return AgentWorkflowOutputToTaskResult(&agentOutput), nil
		}
	}

	// NOTE: force_research is handled in early routing (before decomposition) to avoid
	// redundant LLM calls. See "Early route: Force ResearchWorkflow" block above.
	// 注意：force_research 已在早路由（分解之前）处理，以避免
	// 多余的 LLM 调用；见上方 "Early route: Force ResearchWorkflow" 代码块。

	// Route to BrowserUseWorkflow if browser_use role is present (unified agent loop)
	// 若存在 browser_use role，则路由到 BrowserUseWorkflow（统一的 agent 循环）
	/*
		[CH28][导读] 这个文件前面几章已经讲过主干，本章只读浏览器这一小段：请求凭什么被判成浏览器任务，判完之后又被塞了什么标记。
		 1. 角色：早路由的一站。它在规划之后、认知策略之前，把带浏览器角色的请求直接交给浏览器子 workflow，别人改不了道。
		 2. 必看：显式角色与自动识别两条分支的差别、两条分支都做的同一个动作、以及识别函数到底认哪些地址。
		 3. 可跳过：同文件里的 swarm、research 早路由与事件发射，它们和浏览器无关。
		 4. 上下游：上游是提交请求的 context 与用户 query，下游是 BrowserUseWorkflow；这一跳只改 context，不改 query。
	*/
	browserUseVersion := workflow.GetVersion(ctx, "browser_use_routing_v1", workflow.DefaultVersion, 2)
	if browserUseVersion >= 2 && rolePresent && input.Context != nil {
		if role, ok := input.Context["role"].(string); ok && role == "browser_use" {
			logger.Info("Routing to BrowserUseWorkflow based on browser_use role")
			// Force LLM to use browser tools (prevents hallucinating completion without tool calls)
			// 强制 LLM 使用浏览器工具（防止未调用工具就谎称完成）
			input.Context["force_tools"] = true
			/*
				[CH28][→下一站] 角色判定完就交棒，这里不再做任何浏览器相关的准备，连工具清单都不传。
				 1. 下一站：go/orchestrator/internal/workflows/strategies/browser_use.go :: BrowserUseWorkflow ｜ 跨边界字段变化：context 里多出 role 与 force_tools 两个键，query 与 session 原样透传。
				 2. 注意这一跳是「早路由」，排在认知策略之前；也就是说只要角色被判定，请求里带的策略名就再也改不了走向。
			*/
			if result, handled, err := routeStrategyWorkflow(ctx, input, "browser_use", decomp.Mode, emitCtx, controlHandler); handled {
				return result, err
			}
		}
	} else if browserUseVersion == 1 && rolePresent && input.Context != nil {
		// Legacy: v1 used ReactWorkflow
		// 兼容旧版：v1 使用 ReactWorkflow
		if role, ok := input.Context["role"].(string); ok && role == "browser_use" {
			/*
				[CH01][跳过] 此处到该 if 块结束为 browser_use v1 的兼容分支（旧版走 ReAct），线上已由 v2 取代，阅读时直接跳过。
			*/
			logger.Info("Routing to ReactWorkflow based on browser_use role (legacy v1)")
			input.Context["force_tools"] = true
			if result, handled, err := routeStrategyWorkflow(ctx, input, "react", decomp.Mode, emitCtx, controlHandler); handled {
				return result, err
			}
		}
	}

	// Auto-detect browser intent and assign browser_use role if not already set
	// IMPORTANT: detectBrowserIntent behavior changed significantly (simplified to JS-required domains only)
	// Use a separate changeID to track this behavior change independently from workflow routing
	// detectBrowserIntent 的行为已大幅简化（仅 JS 必需域名），
	// 故用独立 changeID 跟踪，与 workflow 路由解耦。
	autoDetectVersion := workflow.GetVersion(ctx, "browser_auto_detect_v2", workflow.DefaultVersion, 1)
	/*
		[CH28][★核心] 自动识别不是「看起来像网页就用浏览器」，而是一张只有两个域名的白名单；普通网址一律放给分解流程去挑抓取工具。
		 1. 判据在函数末尾：只有微信文章那两个域名返回真，其余 http、https、点 com 全部返回假。注释写明理由是这些站点必须执行 JavaScript 才出内容。
		 2. 收益是成本可控：浏览器一次动作要几秒到几十秒，还占一个独立服务；把默认路径留给 HTTP 抓取，绝大多数请求不必付这个代价。
		 3. 代价是覆盖面极窄：任何同样依赖前端渲染的新站点，在没被加进表之前都会走抓取路径，拿到的是一段空壳 HTML，而系统不会报错。
		 4. 状态：判定只发生在路由这一瞬，结果以 role 写进 context 随 workflow 输入进事件历史，重放时不再重算。
	*/
	if autoDetectVersion >= 1 && !rolePresent && detectBrowserIntent(input.Query) {
		logger.Info("Auto-detected browser intent, assigning browser_use role")
		if input.Context == nil {
			input.Context = map[string]any{}
		}
		input.Context["role"] = "browser_use"
		input.Context["role_auto_detected"] = true
		// Force LLM to use browser tools (prevents hallucinating completion without tool calls)
		// 强制 LLM 使用浏览器工具（防止未调用工具就谎称完成）
		/*
			[CH28][!避坑] 浏览器任务最常见的假成功，是模型不调任何工具、直接写一段「我已经帮你看过页面了」。
			 1. 这里在打角色的同时置一个标记，随 context 一路传到模型服务，最后被翻译成「必须选一个工具」的调用约束，而不是一句劝告。
			 2. 收益是把「有没有真的动手」从提示词层面提到了协议层面：模型这一轮没有工具调用就会被服务端拒绝或重试。
			 3. 代价是模型失去了「只回答不动手」的选项，遇到纯问答类请求也会被迫点一次工具，产生一次无意义的动作与费用。
		*/
		input.Context["force_tools"] = true

		// Emit role assignment event
		// 发送 role 分配事件
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
			EventType:  activities.StreamEventRoleAssigned,
			AgentID:    "browser_use",
			Message:    activities.MsgRoleAssigned("browser_use (auto-detected)"),
			Timestamp:  workflow.Now(ctx),
			Payload: map[string]any{
				"role":          "browser_use",
				"auto_detected": true,
			},
		}).Get(ctx, nil)

		// Use BrowserUseWorkflow for v2+, ReactWorkflow for legacy v1
		// v2+ 使用 BrowserUseWorkflow，旧版 v1 使用 ReactWorkflow
		strategy := "browser_use"
		if browserUseVersion == 1 {
			strategy = "react"
		}
		if result, handled, err := routeStrategyWorkflow(ctx, input, strategy, decomp.Mode, emitCtx, controlHandler); handled {
			return result, err
		}
	}

	// Cognitive program takes precedence if specified
	// 若指定了 cognitive program，则优先使用
	/*
		[CH01][★核心] 认知策略优先于默认路由，但 direct 与 decompose 是「继续往下走」的哨兵，不是策略名。
		 1. 字段变形：LLM 的自由文本 -> decompose 输出结构体字段 -> 小写字符串 -> switch 键，四步全靠约定，没有 enum 校验。
		 2. 设计取舍：把哨兵塞进同一个字段，省了一个 bool，代价是任何新策略名都不能叫 direct。
		 3. 顺序：早路由（browser/research）先于认知策略，所以带 role 的浏览器任务无法被策略字段改道。
	*/
	if decomp.CognitiveStrategy != "" && decomp.CognitiveStrategy != "direct" && decomp.CognitiveStrategy != "decompose" {
		if result, handled, err := routeStrategyWorkflow(ctx, input, decomp.CognitiveStrategy, decomp.Mode, emitCtx, controlHandler); handled {
			return result, err
		}
		/*
			[CH01][!坑点] 模型编出一个不存在的策略名时，系统只会 Warn 一声然后照常跑默认路由。
			 1. 触发条件：decompose 的输出没被 schema 约束，或者提示词里加了一个还没上线的策略名。
			 2. 静默后果：任务用 DAG 跑完、status=success，用户以为用了 ReAct；只有日志里那一行 Warn 能证明策略被丢弃。
			 3. 业界做法：用结构化输出把 strategy 约束成 enum（JSON Schema / function calling），非法值在生成侧就不可能出现，而不是在消费侧兜底。
			 4. 规避：非法值应落一条可见的降级事件进事件流，并把它计入指标，让「策略命中率」成为可观测项。
		*/
		logger.Warn("Unknown cognitive strategy; continuing routing", "strategy", decomp.CognitiveStrategy)
	}

	// Force ResearchWorkflow via context flag (user-facing via CLI and scheduled tasks)
	// Uses GetContextBool to handle both bool and string "true" (proto map<string,string> converts to string)
	// 通过 context 开关强制走 ResearchWorkflow（CLI 与定时任务对用户可见）
	// 用 GetContextBool 兼容 bool 与字符串 "true"（proto 的 map<string,string> 会转成字符串）
	if GetContextBool(input.Context, "force_research") {
		logger.Info("Forcing ResearchWorkflow via context flag")
		if result, handled, err := routeStrategyWorkflow(ctx, input, "research", decomp.Mode, emitCtx, controlHandler); handled {
			return result, err
		}
	}

	// Check if P2P is forced via context
	// 检查是否通过 context 强制启用 P2P
	forceP2P := GetContextBool(input.Context, "force_p2p")
	if forceP2P {
		logger.Info("P2P coordination forced via context flag")
	}

	// NOTE: force_swarm is handled in early routing (before decomposition) to avoid
	// redundant LLM calls. See "Early route: Force SwarmWorkflow" block above.
	// 注意：force_swarm 已在早路由（分解之前）处理，以避免
	// 多余的 LLM 调用；见上方 "Early route: Force SwarmWorkflow" 代码块。

	switch {
	/*
		[CH13][★核心] 决定走单 agent 还是 DAG 的只有这两条分支；书里那棵「子任务多于五个就上 Supervisor」的判定树在本仓不存在，Supervisor 只能由提交时的模式显式点名。
		 1. 判据是两条而不是一条：复杂度低于阈值，并且计划形状真的只有一步；只看复杂度会把「查一下今天的汇率」判成简单任务而丢掉搜索工具。
		 2. 强制 P2P 是唯一能把简单路径排除在外的开关：开了 P2P 就必须走 DAG，因为 agent 之间要互相投递消息，单 agent 没有收件人。
		 3. 少掉 Supervisor 这一档的后果：六步以上的复杂任务默认进 DAG 做扇出，拿不到「运行中动态追加子任务、按邮箱派活」的能力，除非调用方自己指定模式。
		 4. 状态：判定只活在这一瞬，参与判定的复杂度与计划形状已经随计划进了事件历史，重放时按同一份历史重算，结果不会漂。
	*/
	case isSimple && !forceP2P:
		// Check pause/cancel before starting child workflow
		// 启动子 workflow 前检查 pause/cancel
		if err := controlHandler.CheckPausePoint(ctx, "pre_simple_workflow"); err != nil {
			return TaskResult{Success: false, ErrorMessage: err.Error()}, err
		}
		// Keep simple path lightweight as a child for isolation (unless P2P is forced)
		// simple 路径仍以子 workflow 形式保持轻量以便隔离（除非强制启用 P2P）
		var result TaskResult
		ometrics.WorkflowsStarted.WithLabelValues("SimpleTaskWorkflow", "simple").Inc()
		// Emit delegation event
		// 发送 delegation 事件
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: parentWorkflowID,
			EventType:  activities.StreamEventDelegation,
			AgentID:    "orchestrator",
			Message:    activities.MsgHandoffSimple(),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)

		// Pass suggested tools from decomposition to SimpleTaskWorkflow
		// 把分解结果中的 suggested tools 传给 SimpleTaskWorkflow
		/*
			[CH16][★核心] 简单分支的交接只多带两样东西：分解给出的工具白名单与预构造参数，其余字段原样透传。
			 1. 这两样是形状判据的产物：能走到这里说明计划最多一个子任务且不需要工具链，所以直接把那个子任务的建议工具塞进输入，子 workflow 不必再挑一次。
			 2. 文案是固定的一句「处理中」，不写子 workflow 名字；对用户来说这一跳与后面几次跳转没有区别，交接的粒度在界面上被抹平了。
			 3. 状态：工具白名单随输入进子 workflow 的历史，重放时不会重新计算，改分解逻辑只影响新任务。
		*/
		if len(decomp.Subtasks) > 0 && len(decomp.Subtasks[0].SuggestedTools) > 0 {
			input.SuggestedTools = decomp.Subtasks[0].SuggestedTools
			input.ToolParameters = decomp.Subtasks[0].ToolParameters
		}

		childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		})
		/*
			[CH13][→下一站] 简单分支只把第一个子任务的工具与参数传给下游，因为形状判据已经保证走到这里最多只有一个子任务。
			 1. 这一跳之后路由层的活就干完了：子 workflow 自己跑推理循环与合成，父 workflow 只是等结果、补 context、收尾事件。
			 2. 下一站：go/orchestrator/internal/workflows/simple_workflow.go :: SimpleTaskWorkflow | 跨边界字段变化：input.SuggestedTools 与 input.ToolParameters 被 decomp.Subtasks[0] 覆盖，其余字段原样透传。
		*/
		childFuture := workflow.ExecuteChildWorkflow(childCtx, SimpleTaskWorkflow, input)
		var childExec workflow.Execution
		if err := childFuture.GetChildWorkflowExecution().Get(childCtx, &childExec); err != nil {
			return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("Failed to get child execution: %v", err)}, err
		}
		controlHandler.RegisterChildWorkflow(childExec.ID)
		execErr := childFuture.Get(childCtx, &result)
		controlHandler.UnregisterChildWorkflow(childExec.ID)

		// Generate title regardless of success/failure (best-effort)
		// 无论成功与否都生成标题（尽力而为）
		scheduleStreamEnd(ctx)

		if execErr != nil {
			// Emit workflow.cancelled if this was a cancellation (child skipped emission due to SkipSSEEmit)
			// 若本次是取消，则发送 workflow.cancelled（子 workflow 因 SkipSSEEmit 跳过了发送）
			controlHandler.EmitCancelledIfNeeded(ctx, execErr.Error())
			result = AddTaskContextToMetadata(result, input.Context)
			return result, execErr
		}
		// Add task context to metadata for API exposure
		// 把 task context 写入 metadata 以便 API 暴露
		result = AddTaskContextToMetadata(result, input.Context)
		return result, nil

	default:
		// Check pause/cancel before starting child workflow
		// 启动子 workflow 前检查 pause/cancel
		if err := controlHandler.CheckPausePoint(ctx, "pre_dag_workflow"); err != nil {
			return TaskResult{Success: false, ErrorMessage: err.Error()}, err
		}
		// Standard DAG strategy (fan-out/fan-in)
		// 标准 DAG 策略（fan-out/fan-in）
		ometrics.WorkflowsStarted.WithLabelValues("DAGWorkflow", "standard").Inc()
		// Emit delegation event
		// 发送 delegation 事件
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: parentWorkflowID,
			EventType:  activities.StreamEventDelegation,
			AgentID:    "orchestrator",
			Message:    activities.MsgHandoffTeamPlan(),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)
		strategiesInput := convertToStrategiesInput(input)
		var strategiesResult strategies.TaskResult
		childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		})
		/*
			[CH13][→下一站] 默认分支在这里把计划整个交出去：子 workflow 拿到的是已经算好的计划，不会再规划第二次。
			 1. 这一跳的信息损失在 History：workflows 与 strategies 各定义了一份消息结构，转换时只保留角色、正文、时间，消息级元数据被丢掉。
			 2. 下一站：go/orchestrator/internal/workflows/strategies/dag.go :: DAGWorkflow | 跨边界字段变化：workflows.TaskInput.PreplannedDecomposition（指针）→ strategies.TaskInput 同名字段 → DAG 内部值拷贝；计划本身随子 workflow 输入进历史。
		*/
		dagFuture := workflow.ExecuteChildWorkflow(childCtx, strategies.DAGWorkflow, strategiesInput)
		var dagExec workflow.Execution
		if err := dagFuture.GetChildWorkflowExecution().Get(childCtx, &dagExec); err != nil {
			return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("Failed to get child execution: %v", err)}, err
		}
		controlHandler.RegisterChildWorkflow(dagExec.ID)
		execErr := dagFuture.Get(childCtx, &strategiesResult)
		controlHandler.UnregisterChildWorkflow(dagExec.ID)

		// Generate title regardless of success/failure (best-effort)
		// 无论成功与否都生成标题（尽力而为）
		scheduleStreamEnd(ctx)

		if execErr != nil {
			// Emit workflow.cancelled if this was a cancellation (child skipped emission due to SkipSSEEmit)
			// 若本次是取消，则发送 workflow.cancelled（子 workflow 因 SkipSSEEmit 跳过了发送）
			controlHandler.EmitCancelledIfNeeded(ctx, execErr.Error())
			out := AddTaskContextToMetadata(TaskResult{Success: false, ErrorMessage: execErr.Error()}, input.Context)
			return out, execErr
		}
		// Add task context to metadata for API exposure
		// 把 task context 写入 metadata 以便 API 暴露
		result := convertFromStrategiesResult(strategiesResult)
		result = AddTaskContextToMetadata(result, input.Context)
		return result, nil
	}
}

// startAsyncTitleGeneration fires off title generation at workflow start (non-blocking).
// This runs in parallel with the main workflow so users see titles immediately.
// The activity is best-effort with a short timeout and no retries.
// workflow 启动时并行触发标题生成（非阻塞），让用户尽快看到标题；该 activity 尽力而为，timeout 短、无 retry。
func startAsyncTitleGeneration(ctx workflow.Context, sessionID, query string) {
	// Version gate for deterministic replay - new version for async behavior
	// 为确定性重放设版本闸门 —— 异步行为使用新的版本号
	titleVersion := workflow.GetVersion(ctx, "session_title_async_v1", workflow.DefaultVersion, 1)
	if titleVersion < 1 {
		return
	}
	// Skip when sessionID is empty
	// sessionID 为空时跳过
	if sessionID == "" {
		return
	}

	// Fire-and-forget: run title generation in background goroutine
	// fire-and-forget：在后台 goroutine 中执行标题生成
	workflow.Go(ctx, func(gCtx workflow.Context) {
		titleOpts := workflow.ActivityOptions{
			StartToCloseTimeout: 15 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				MaximumAttempts: 1, // Best-effort, don't retry on failure 注：尽力而为，失败不重试
			},
		}
		titleCtx := workflow.WithActivityOptions(gCtx, titleOpts)

		// Execute title generation - errors are ignored (best-effort)
		// 执行标题生成 —— 错误直接忽略（尽力而为）
		/*
			[CH09][→下一站] 标题生成是在 workflow.Go 里异步起的旁路 Activity：15 秒超时、最多 1 次、错误直接丢弃（`_ =` 接住）。
			 1. 位置很关键：它和主流程并行，不阻塞回答；即使用户看到答案时标题还没生成，也不影响任务成功。代价是进程被杀就永远没有标题。
			 2. 下一站：go/orchestrator/internal/activities/session_title.go —— 看它怎么判「已经有标题就跳过」、失败怎么回落到 query 截断，以及标题同时写 Redis 和 Postgres 两份。
		*/
		_ = workflow.ExecuteActivity(titleCtx, "GenerateSessionTitle", activities.GenerateSessionTitleInput{
			SessionID: sessionID,
			Query:     query,
		}).Get(titleCtx, nil)
	})
}

// scheduleStreamEnd emits the STREAM_END event to signal end of workflow processing.
// This should be called at the end of each workflow path.
// scheduleStreamEnd 发送 STREAM_END 事件，标志 workflow 处理结束。
// 应在每条 workflow 路径结束时调用。
func scheduleStreamEnd(ctx workflow.Context) {
	// Version gate for deterministic replay
	// 为确定性重放设版本闸门
	streamEndVersion := workflow.GetVersion(ctx, "stream_end_v1", workflow.DefaultVersion, 1)
	if streamEndVersion < 1 {
		return
	}

	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
		EventType:  activities.StreamEventStreamEnd,
		AgentID:    "orchestrator",
		Message:    activities.MsgStreamEnd(),
		Timestamp:  workflow.Now(ctx),
	}).Get(emitCtx, nil)
}

// convertToStrategiesInput converts workflows.TaskInput to strategies.TaskInput
// convertToStrategiesInput 把 workflows.TaskInput 转换为 strategies.TaskInput
/*
[CH09][导读] 这个函数只有三十行，但它是一条分界线：左边是 workflow 层的 TaskInput，右边是 strategies 层的 TaskInput，History 就在这里换了类型。
 1. 角色：把 workflows.TaskInput 逐字段搬到 strategies.TaskInput，History 从 []workflows.Message 变成 []strategies.Message——两个包各定义了一份结构完全相同的 Message。
 2. 必看：History 的转换循环（role/content/timestamp 三个字段，metadata 丢掉）、以及这个函数被谁调用（路由到 React/Swarm/DAG 之前统一转换）。
 3. 可跳过：其余十几个字段都是一对一赋值，包括 SessionCtx 和 RequireApproval，没有逻辑。
 4. 上下游：上游 server/service.go 组装的 TaskInput（History 已按窗口截好）→ 本文件 → 下游 strategies/react.go 把它拍平成 []string。
*/
func convertToStrategiesInput(input TaskInput) strategies.TaskInput {
	// Convert History messages
	// 转换 History 消息
	/*
		[CH09][★核心] History 在这一跳只保留 role、content、timestamp，消息级的 metadata 被丢掉——包括每条消息的 tokens_used、cost_usd 和附件信息。
		 1. 机制：make 一个等长切片，逐条赋值。没有截断、没有过滤、没有排序——顺序完全取决于 Redis 里那个数组的顺序，也就是 AddMessage 追加的顺序。
		 2. 为什么要有这一跳：workflows 与 strategies 是两个包，不能互相 import 对方的类型，只能各自定义一份再手工搬。类型相同导致编译器不会提醒你漏字段，漏了就静默少信息。
		 3. 后果：到模型那一层，历史里只剩「谁说了什么」。用户上传的附件在 user 消息的 metadata 里，这里丢了，所以下一轮模型看不到上一轮的文件——除非会话 context 里另存了引用。
		 4. 判断依据：要改历史的内容（比如加摘要、加引用），改这一跳最省事；但它跑在 workflow 内部，改完必须保证确定性（不能读时间、不能读随机数），否则重放会分叉。
	*/
	history := make([]strategies.Message, len(input.History))
	for i, msg := range input.History {
		history[i] = strategies.Message{
			Role:      msg.Role,
			Content:   msg.Content,
			Timestamp: msg.Timestamp,
		}
	}

	return strategies.TaskInput{
		Query:                   input.Query,
		UserID:                  input.UserID,
		TenantID:                input.TenantID,
		SessionID:               input.SessionID,
		Context:                 input.Context,
		Mode:                    input.Mode,
		TemplateName:            input.TemplateName,
		TemplateVersion:         input.TemplateVersion,
		DisableAI:               input.DisableAI,
		History:                 history,
		SessionCtx:              input.SessionCtx,
		RequireApproval:         input.RequireApproval,
		ApprovalTimeout:         input.ApprovalTimeout,
		BypassSingleResult:      input.BypassSingleResult,
		ParentWorkflowID:        input.ParentWorkflowID,
		PreplannedDecomposition: input.PreplannedDecomposition,
	}
}

// convertFromStrategiesResult converts strategies.TaskResult to workflows.TaskResult
// convertFromStrategiesResult 把 strategies.TaskResult 转换为 workflows.TaskResult
func convertFromStrategiesResult(result strategies.TaskResult) TaskResult {
	return TaskResult{
		Result:       result.Result,
		Success:      result.Success,
		TokensUsed:   result.TokensUsed,
		ErrorMessage: result.ErrorMessage,
		Metadata:     result.Metadata,
	}
}

func extractTemplateRequest(input TaskInput) (string, string) {
	name := strings.TrimSpace(input.TemplateName)
	version := strings.TrimSpace(input.TemplateVersion)

	if name == "" && input.Context != nil {
		if v, ok := input.Context["template"].(string); ok {
			name = strings.TrimSpace(v)
		}
		// Accept legacy/alias key: template_name
		// 兼容旧版/别名 key：template_name
		if name == "" {
			if v2, ok2 := input.Context["template_name"].(string); ok2 {
				name = strings.TrimSpace(v2)
			}
		}
	}
	if version == "" && input.Context != nil {
		if v, ok := input.Context["template_version"].(string); ok {
			version = strings.TrimSpace(v)
		}
	}
	return name, version
}

/*
[CH13][★核心] 策略名到 workflow 的翻译全仓只有这一处：一个白名单 switch，命中就起子 workflow，没命中就把「这一层没接住」交回调用方。
 1. 三返回值是一份契约：handled 表示这一层接住了，error 表示接住了但失败；调用方只看 handled 决定是否 return，所以新增一种策略只要在这里加一个分支，五个调用点全都不用改。
 2. 白名单之外一律不认：模型在分解阶段建议的策略名若拼错或还没上线，这里返回未接住，任务照常走默认路由，只有上游一行 Warn 能证明建议被丢弃。
 3. 子 workflow 用函数值传递，Temporal 靠函数名折算成类型名回来查注册表；函数改了名字而注册表没跟着改，错误要到起子 workflow 那一刻才出现。
 4. 状态：拿到子 workflow ID 后立刻登记进控制信号处理器，暂停与取消才能穿透到下一层；登记发生在等待结果之前，否则暂停指令会打在空处。
*/
func routeStrategyWorkflow(ctx workflow.Context, input TaskInput, strategy string, mode string, emitCtx workflow.Context, controlHandler *ControlSignalHandler) (TaskResult, bool, error) {
	strategyLower := strings.ToLower(strings.TrimSpace(strategy))
	if strategyLower == "" {
		return TaskResult{}, false, nil
	}

	switch strategyLower {
	case "simple":
		// Check pause/cancel before starting child workflow
		// 启动子 workflow 前检查 pause/cancel
		if controlHandler != nil {
			if err := controlHandler.CheckPausePoint(ctx, "pre_simple_strategy"); err != nil {
				return TaskResult{Success: false, ErrorMessage: err.Error()}, true, err
			}
		}
		var result TaskResult
		ometrics.WorkflowsStarted.WithLabelValues("SimpleTaskWorkflow", mode).Inc()
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
			EventType:  activities.StreamEventDelegation,
			AgentID:    "orchestrator",
			Message:    activities.MsgWorkflowRouting(),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)
		childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		})
		childFuture := workflow.ExecuteChildWorkflow(childCtx, SimpleTaskWorkflow, input)
		var childExecID string
		if controlHandler != nil {
			var childExec workflow.Execution
			if err := childFuture.GetChildWorkflowExecution().Get(childCtx, &childExec); err != nil {
				return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("Failed to get child execution: %v", err)}, true, err
			}
			childExecID = childExec.ID
			controlHandler.RegisterChildWorkflow(childExecID)
		}
		execErr := childFuture.Get(childCtx, &result)
		if controlHandler != nil && childExecID != "" {
			controlHandler.UnregisterChildWorkflow(childExecID)
		}

		// Generate title regardless of success/failure (best-effort)
		// 无论成功与否都生成标题（尽力而为）
		scheduleStreamEnd(ctx)

		if execErr != nil {
			// Emit workflow.cancelled if this was a cancellation (child skipped emission due to SkipSSEEmit)
			// 若本次是取消，则发送 workflow.cancelled（子 workflow 因 SkipSSEEmit 跳过了发送）
			if controlHandler != nil {
				controlHandler.EmitCancelledIfNeeded(ctx, execErr.Error())
			}
			result = AddTaskContextToMetadata(result, input.Context)
			return result, true, execErr
		}
		// Add task context to metadata for API exposure
		// 把 task context 写入 metadata 以便 API 暴露
		result = AddTaskContextToMetadata(result, input.Context)
		return result, true, nil
	/*
		[CH01][→下一站] 下一站：go/orchestrator/internal/workflows/strategies/react.go :: ReactWorkflow | 跨边界字段变化：TaskInput.Mode/Context -> patterns.Options{BudgetAgentMax,SessionID,ModelTier}，工具白名单此时尚未出现
	*/
	case "react", "exploratory", "research", "scientific", "browser_use":
		// Check pause/cancel before starting child workflow
		// 启动子 workflow 前检查 pause/cancel
		if controlHandler != nil {
			if err := controlHandler.CheckPausePoint(ctx, "pre_"+strategyLower+"_workflow"); err != nil {
				return TaskResult{Success: false, ErrorMessage: err.Error()}, true, err
			}
		}
		var wfName string
		var wfFunc any
		switch strategyLower {
		case "react":
			wfName = "ReactWorkflow"
			wfFunc = strategies.ReactWorkflow
		case "exploratory":
			wfName = "ExploratoryWorkflow"
			wfFunc = strategies.ExploratoryWorkflow
		case "research":
			wfName = "ResearchWorkflow"
			wfFunc = strategies.ResearchWorkflow
		case "scientific":
			wfName = "ScientificWorkflow"
			wfFunc = strategies.ScientificWorkflow
		case "browser_use":
			wfName = "BrowserUseWorkflow"
			wfFunc = strategies.BrowserUseWorkflow
		}

		strategiesInput := convertToStrategiesInput(input)
		var strategiesResult strategies.TaskResult
		ometrics.WorkflowsStarted.WithLabelValues(wfName, mode).Inc()
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
			EventType:  activities.StreamEventDelegation,
			AgentID:    "orchestrator",
			Message:    activities.MsgWorkflowRouting(),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)
		childOpts := workflow.ChildWorkflowOptions{
			ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		}
		if wfName == "ResearchWorkflow" {
			v := workflow.GetVersion(ctx, "research_child_timeout_v1", workflow.DefaultVersion, 1)
			if v >= 1 {
				childOpts.WorkflowExecutionTimeout = ResearchChildWorkflowTimeout
			}
		}
		childCtx := workflow.WithChildOptions(ctx, childOpts)
		/*
			[CH16][→下一站] 这一跳是通用交接的收口：策略名先被翻译成函数值，再由 Temporal 按函数名折算成类型名去查注册表，然后起子 workflow。
			 1. 载荷在这里换了一次类型：workflow 层的输入被逐字段搬到 strategies 层，历史消息只保留角色、正文、时间，消息级元数据被丢掉。
			 2. 下一站：go/orchestrator/internal/workflows/strategies/react.go :: ReactWorkflow | 跨边界字段变化：TaskInput.Context 与会话 context 合并成 base context，父 workflow ID 被写进 context 供事件回流。
		*/
		strategyFuture := workflow.ExecuteChildWorkflow(childCtx, wfFunc, strategiesInput)
		var strategyExecID string
		if controlHandler != nil {
			var strategyExec workflow.Execution
			if err := strategyFuture.GetChildWorkflowExecution().Get(childCtx, &strategyExec); err != nil {
				return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("Failed to get child execution: %v", err)}, true, err
			}
			strategyExecID = strategyExec.ID
			controlHandler.RegisterChildWorkflow(strategyExecID)
		}
		execErr := strategyFuture.Get(childCtx, &strategiesResult)
		if controlHandler != nil && strategyExecID != "" {
			controlHandler.UnregisterChildWorkflow(strategyExecID)
		}

		// Generate title regardless of success/failure (best-effort)
		// 无论成功与否都生成标题（尽力而为）
		scheduleStreamEnd(ctx)

		if execErr != nil {
			// Emit workflow.cancelled if this was a cancellation (child skipped emission due to SkipSSEEmit)
			// 若本次是取消，则发送 workflow.cancelled（子 workflow 因 SkipSSEEmit 跳过了发送）
			if controlHandler != nil {
				controlHandler.EmitCancelledIfNeeded(ctx, execErr.Error())
			}
			// Preserve child's failure metadata (e.g. partial_result, phase, token counts)
			// 保留子 workflow 的失败元数据（如 partial_result、phase、token 计数）
			res := convertFromStrategiesResult(strategiesResult)
			res = AddTaskContextToMetadata(res, input.Context)
			return res, true, execErr
		}
		// Add task context to metadata for API exposure
		// 把 task context 写入 metadata 以便 API 暴露
		result := convertFromStrategiesResult(strategiesResult)
		result = AddTaskContextToMetadata(result, input.Context)
		return result, true, nil
	default:
		return TaskResult{}, false, nil
	}
}

func recommendStrategy(ctx workflow.Context, input TaskInput) (*activities.RecommendStrategyOutput, error) {
	startTime := workflow.Now(ctx)

	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 2,
		},
	})

	var rec activities.RecommendStrategyOutput
	err := workflow.ExecuteActivity(actx, activities.RecommendWorkflowStrategy, activities.RecommendStrategyInput{
		SessionID: input.SessionID,
		UserID:    input.UserID,
		TenantID:  input.TenantID,
		Query:     input.Query,
	}).Get(ctx, &rec)

	// Record metrics (fire-and-forget)
	// 记录 metrics（fire-and-forget）
	metricsCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})

	latency := workflow.Now(ctx).Sub(startTime).Seconds()
	strategy := "none"
	source := "none"
	confidence := 0.0
	success := false

	if err == nil && rec.Strategy != "" {
		strategy = rec.Strategy
		source = rec.Source
		confidence = rec.Confidence
		success = true
	}

	workflow.ExecuteActivity(
		metricsCtx,
		"RecordLearningRouterMetrics",
		map[string]any{
			"latency_seconds": latency,
			"strategy":        strategy,
			"source":          source,
			"confidence":      confidence,
			"success":         success,
		},
	)

	if err != nil {
		return nil, err
	}
	return &rec, nil
}

// detectBrowserIntent checks if the query requires browser automation.
// Only returns true for sites that REQUIRE JavaScript rendering.
// Normal URLs go through decomposition which chooses web_fetch/web_search.
// Users can explicitly set role=browser_use for interactive tasks.
// 仅对必须 JS 渲染的站点返回 true；普通 URL 交给分解流程选择 web_fetch/web_search；
// 用户也可显式设置 role=browser_use 做交互式 task。
/*
[CH13][跳过] 此处到文件末尾是浏览器意图的域名判断，阅读时直接跳过——只有微信文章这类必须 JS 渲染的站会返回真，其余地址交给分解去挑工具。
 1. 它只做一件事：命中域名就给请求打上浏览器角色并强制用工具，避免模型不调工具就宣称完成。
 2. 结论：新增站点就是往表里加一行，对路由主干没有任何影响。
*/
func detectBrowserIntent(query string) bool {
	q := strings.ToLower(query)

	// Sites that REQUIRE browser automation (JavaScript rendering)
	// These sites cannot be fetched with simple HTTP - they need a real browser
	// 必须使用浏览器自动化（JavaScript 渲染）的站点
	// 这些站点无法用普通 HTTP 抓取 —— 需要真实浏览器
	jsRequiredDomains := []string{
		"weixin.qq.com",    // WeChat articles (heavy JS) 注：微信文章（JS 很重）
		"mp.weixin.qq.com", // WeChat public accounts 注：微信公众号
		// Add other JS-required domains as discovered
		// 后续发现其他必需 JS 的域名可在此追加
	}
	for _, domain := range jsRequiredDomains {
		if strings.Contains(q, domain) {
			return true
		}
	}

	// All other URLs (including http://, https://, .com, .io, etc.)
	// go through normal decomposition which will choose appropriate tools
	// (web_fetch, web_search, research workflow, etc.)
	// 其余所有 URL（包括 http://、https://、.com、.io 等）
	// 都走正常分解流程，由它挑选合适的 tool
	// （web_fetch、web_search、research workflow 等）
	return false
}
