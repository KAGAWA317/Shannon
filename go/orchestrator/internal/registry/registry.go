/*
[CH13][导读] worker 注册处：把每个 workflow 与 activity 的函数登记进 Temporal 的按名解析表，子 workflow 能起得来全靠这里。
 1. 角色：一份注册清单，按配置决定注册哪些；编排进程启动时对每个队列各调一次。
 2. 必看：核心 workflow 的无条件注册、策略一组、swarm 一组、预算活动的条件注册。
 3. 可跳过：活动注册那一大段（几十个名字），它与本章的路由无关，只决定执行层能调到什么。
 4. 上下游：上游是进程启动时的 worker 构建；下游是 Temporal 服务端的类型名解析。
*/
package registry

import (
	"database/sql"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/session"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/scheduled"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/strategies"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"
	"go.uber.org/zap"
)

// OrchestratorRegistry implements the Registry interface
// OrchestratorRegistry 实现 Registry 接口
type OrchestratorRegistry struct {
	config         *RegistryConfig
	logger         *zap.Logger
	db             *sql.DB
	sessionManager *session.Manager
}

// NewOrchestratorRegistry creates a new registry instance
// NewOrchestratorRegistry 创建一个新的 registry 实例
func NewOrchestratorRegistry(
	config *RegistryConfig,
	logger *zap.Logger,
	db *sql.DB,
	sessionManager *session.Manager,
) *OrchestratorRegistry {
	return &OrchestratorRegistry{
		config:         config,
		logger:         logger,
		db:             db,
		sessionManager: sessionManager,
	}
}

// RegisterWorkflows registers all workflows based on configuration
// RegisterWorkflows 按配置注册所有 workflow
/*
[CH13][★核心] 这张清单是「名字到实现」的唯一登记表：路由层用函数值起子 workflow，Temporal 会把它折算成类型名回来查这张表。
 1. 机制：起子 workflow 时传的是函数引用，SDK 用函数名注册与解析；注册遗漏不会在编译期报错，只在运行到那一行时抛「类型未注册」。
 2. 为什么分无条件与条件两块：核心与策略是主链，必须常在；流式与 swarm 按配置开，省资源也隔离故障面。
 3. 代价：新增一种策略要同时改三处——分解输出的枚举、路由白名单、这张注册表；漏最后一处，症状是子 workflow 起不来而路由日志显示一切正常。
 4. 状态：注册发生在进程启动，是 worker 的静态配置；重新部署才生效，运行中的队列改不了。
*/
func (r *OrchestratorRegistry) RegisterWorkflows(w worker.Worker) error {
	r.logger.Info("Registering workflows")

	// Core workflows - always registered
	// 核心 workflow —— 始终注册
	w.RegisterWorkflow(workflows.OrchestratorWorkflow)
	w.RegisterWorkflow(workflows.SimpleTaskWorkflow)
	w.RegisterWorkflow(workflows.SupervisorWorkflow)
	w.RegisterWorkflow(workflows.TemplateWorkflow)

	// Scheduled task workflow
	// 定时任务 workflow
	w.RegisterWorkflow(scheduled.ScheduledTaskWorkflow)

	// Cognitive workflows that need pattern migration
	// 需要 pattern 迁移的认知类 workflow
	w.RegisterWorkflow(workflows.ExploratoryWorkflow)
	w.RegisterWorkflow(workflows.ScientificWorkflow)
	r.logger.Info("Registered core workflows")

	// Optional workflows based on configuration
	// 按配置启用的可选 workflow
	if r.config.EnableStreamingWorkflows {
		w.RegisterWorkflow(workflows.StreamingWorkflow)
		w.RegisterWorkflow(workflows.ParallelStreamingWorkflow)
		r.logger.Info("Registered streaming workflows")
	}

	// Strategy workflows (pattern-based)
	// Strategy workflow（基于 pattern）
	/*
		[CH13][!避坑] 注册的是函数本身，没有装饰器也没有包装：workflow 一旦被包一层，类型名就变了，历史里的调用对不上。
		 1. 平时容易踩的雷：想加日志、鉴权或统一重试，于是在外层套一个包装函数再注册，结果线上老任务重放全部报「未知类型」，升级即全量失败。
		 2. 正确的加壳位置在函数内部：活动选项、重试策略、超时都在 workflow 代码里设置，注册表只认原始签名。
		 3. 这份清单把「注册什么」与「怎么跑」分开：改行为不用动注册，改注册一定要同步历史。
		 4. 避开的是发布那一刻才暴露、且回滚也不能立刻恢复的一类事故。
	*/
	w.RegisterWorkflow(strategies.DAGWorkflow)
	w.RegisterWorkflow(strategies.ReactWorkflow)
	w.RegisterWorkflow(strategies.ResearchWorkflow)
	w.RegisterWorkflow(strategies.DomainAnalysisWorkflow)
	w.RegisterWorkflow(strategies.BrowserUseWorkflow)
	r.logger.Info("Registered strategy workflows")

	// Agent workflow (single-purpose deterministic agents)
	// Agent workflow（单一用途的确定性 agent）
	w.RegisterWorkflow(workflows.AgentWorkflow)
	r.logger.Info("Registered agent workflow")

	// Swarm agent workflows (persistent multi-turn agents)
	// Swarm agent workflow（持久化多轮 agent）
	w.RegisterWorkflow(workflows.SwarmWorkflow)
	w.RegisterWorkflow(workflows.AgentLoop)
	r.logger.Info("Registered swarm agent workflows")

	// Enterprise features - conditionally compiled
	// 企业版特性 —— 条件编译
	r.registerEnterpriseWorkflows(w)

	r.logger.Info("All workflows registered successfully")
	return nil
}

// RegisterActivities registers all activities based on configuration
// RegisterActivities 按配置注册所有 activity
/*
[CH13][跳过] 此处到文件末尾的活动注册段直接跳过——几十个名字按常量登记，与本章的路由无关，只决定执行层能调到什么。
 1. 唯一与本章相关的是末尾那段条件注册：预算活动不注册时，预检会以「活动未注册」失败，而不是降级成不检查。
 2. 结论：读路由不需要读这一大段，读预检的失败模式时回来查一眼即可。
*/
func (r *OrchestratorRegistry) RegisterActivities(w worker.Worker) error {
	r.logger.Info("Registering activities")

	// Construct activity receiver with dependencies
	// 构造带依赖的 activity receiver
	acts := activities.NewActivities(r.sessionManager, r.logger)

	// Core activities
	// 核心 activity
	w.RegisterActivity(activities.ExecuteAgent)
	w.RegisterActivity(activities.ExecuteSimpleTask) // Consolidated activity for simple tasks 注：普通任务的合并 activity
	w.RegisterActivity(activities.SynthesizeResults)
	// LLM-backed synthesis (can be selected via workflow versioning)
	// 基于 LLM 的汇总（可通过 workflow 版本控制选择）
	w.RegisterActivity(activities.SynthesizeResultsLLM)
	// Reflection activity for quality evaluation
	// 用于质量评估的 reflection activity
	w.RegisterActivity(acts.EvaluateResult)
	// Deep Research 2.0 activities
	// Deep Research 2.0 相关 activity
	w.RegisterActivityWithOptions(acts.EvaluateCoverage, activity.RegisterOptions{Name: "EvaluateCoverage"})
	w.RegisterActivityWithOptions(acts.IntermediateSynthesis, activity.RegisterOptions{Name: "IntermediateSynthesis"})
	w.RegisterActivityWithOptions(acts.GenerateSubqueries, activity.RegisterOptions{Name: "GenerateSubqueries"})
	w.RegisterActivityWithOptions(acts.ExtractFacts, activity.RegisterOptions{Name: "ExtractFacts"})
	w.RegisterActivityWithOptions(acts.DetectEntityLocalization, activity.RegisterOptions{Name: "DetectEntityLocalization"})
	w.RegisterActivityWithOptions(acts.RouteSearch, activity.RegisterOptions{Name: "RouteSearch"})
	w.RegisterActivityWithOptions(acts.MergeSearchResults, activity.RegisterOptions{Name: "MergeSearchResults"})
	// Claim verification activity (Phase 4)
	// Claim 校验 activity（Phase 4）
	w.RegisterActivityWithOptions(acts.VerifyClaimsActivity, activity.RegisterOptions{Name: "VerifyClaimsActivity"})
	// Citation Agent activity (post-synthesis citation injection)
	// Citation Agent activity（汇总后注入引用）
	w.RegisterActivityWithOptions(acts.AddCitations, activity.RegisterOptions{Name: "AddCitations"})
	// Citation V2 activities (Deep Research with Verify batch)
	// Citation V2 activity（带 Verify 批次的 Deep Research）
	w.RegisterActivityWithOptions(acts.AddCitationsWithVerify, activity.RegisterOptions{Name: "AddCitationsWithVerify"})
	w.RegisterActivityWithOptions(acts.VerifyBatch, activity.RegisterOptions{Name: "VerifyBatch"})
	// Configuration activity
	// 配置读取 activity
	w.RegisterActivity(activities.GetWorkflowConfig)
	// Context compression + store
	// 上下文压缩 + 存储
	w.RegisterActivity(activities.CompressAndStoreContext)
	// Compression rate limiting activities
	// 压缩限流 activity
	w.RegisterActivity(acts.CheckCompressionNeeded)
	w.RegisterActivity(acts.UpdateCompressionStateActivity)

	// Vector intelligence activities
	// 向量智能 activity
	w.RegisterActivity(activities.RecordQuery)
	w.RegisterActivity(activities.FetchSessionMemory)
	// Agent-scoped memory activities (agent_memory_v1)
	// agent 维度的 memory activity（agent_memory_v1）
	w.RegisterActivity(activities.FetchAgentMemory)
	w.RegisterActivity(activities.RecordAgentMemory)
	// Semantic memory activities (Phase 1.1)
	// 语义 memory activity（Phase 1.1）
	w.RegisterActivity(activities.FetchSemanticMemory)
	w.RegisterActivity(activities.FetchHierarchicalMemory)

	// Enhanced supervisor memory activities
	// 增强的 supervisor memory activity
	w.RegisterActivity(activities.FetchSupervisorMemory)
	w.RegisterActivity(activities.RecordDecomposition)
	w.RegisterActivity(activities.RecommendWorkflowStrategy)
	w.RegisterActivity(activities.RecordLearningRouterMetrics)
	// Consensus memory for debate pattern
	// 供 debate pattern 使用的共识 memory
	w.RegisterActivity(activities.PersistDebateConsensus)
	w.RegisterActivity(activities.FetchConsensusMemory)

	// Dynamic team authorization
	// 动态 team 授权
	w.RegisterActivity(activities.AuthorizeTeamAction)

	// Forced tool execution (used by auto file_write guard in swarm)
	// 强制 tool 执行（供 swarm 中的自动 file_write 保护使用）
	w.RegisterActivity(activities.ExecuteAgentWithForcedTools)

	// P2P mailbox + workspace (receiver methods)
	// P2P mailbox + workspace（receiver 方法）
	w.RegisterActivityWithOptions(acts.SendAgentMessage, activity.RegisterOptions{Name: constants.SendAgentMessageActivity})
	w.RegisterActivityWithOptions(acts.FetchAgentMessages, activity.RegisterOptions{Name: constants.FetchAgentMessagesActivity})
	w.RegisterActivityWithOptions(acts.WorkspaceAppend, activity.RegisterOptions{Name: constants.WorkspaceAppendActivity})
	w.RegisterActivityWithOptions(acts.WorkspaceList, activity.RegisterOptions{Name: constants.WorkspaceListActivity})
	w.RegisterActivityWithOptions(acts.WorkspaceListAll, activity.RegisterOptions{Name: constants.WorkspaceListAllActivity})
	// Structured protocol wrappers
	// 结构化协议封装
	w.RegisterActivityWithOptions(acts.SendTaskRequest, activity.RegisterOptions{Name: constants.SendTaskRequestActivity})
	w.RegisterActivityWithOptions(acts.SendTaskOffer, activity.RegisterOptions{Name: constants.SendTaskOfferActivity})
	w.RegisterActivityWithOptions(acts.SendTaskAccept, activity.RegisterOptions{Name: constants.SendTaskAcceptActivity})
	// File registry (swarm file tracking)
	// 文件注册表（swarm 文件追踪）
	w.RegisterActivityWithOptions(acts.RegisterFile, activity.RegisterOptions{Name: constants.RegisterFileActivity})
	w.RegisterActivityWithOptions(acts.GetFileRegistry, activity.RegisterOptions{Name: constants.GetFileRegistryActivity})
	// Workspace directory setup
	// workspace 目录初始化
	w.RegisterActivityWithOptions(acts.SetupWorkspaceDirs, activity.RegisterOptions{Name: constants.SetupWorkspaceDirsActivity})
	// TaskList activities (swarm task tracking)
	// TaskList activity（swarm 任务追踪）
	w.RegisterActivityWithOptions(acts.InitTaskList, activity.RegisterOptions{Name: constants.InitTaskListActivity})
	w.RegisterActivityWithOptions(acts.GetTaskList, activity.RegisterOptions{Name: constants.GetTaskListActivity})
	w.RegisterActivityWithOptions(acts.UpdateTaskStatus, activity.RegisterOptions{Name: constants.UpdateTaskStatusActivity})
	w.RegisterActivityWithOptions(acts.CreateTask, activity.RegisterOptions{Name: constants.CreateTaskActivity})
	w.RegisterActivityWithOptions(acts.UpdateTaskDescription, activity.RegisterOptions{Name: constants.UpdateTaskDescriptionActivity})
	w.RegisterActivityWithOptions(acts.ClaimTask, activity.RegisterOptions{Name: constants.ClaimTaskActivity})
	// Lead Agent decision activity
	// Lead Agent 决策 activity
	w.RegisterActivityWithOptions(activities.LeadDecision, activity.RegisterOptions{Name: constants.LeadDecisionActivity})
	w.RegisterActivityWithOptions(activities.ListWorkspaceFiles, activity.RegisterOptions{Name: constants.ListWorkspaceFilesActivity})
	w.RegisterActivityWithOptions(activities.ReadWorkspaceFile, activity.RegisterOptions{Name: constants.ReadWorkspaceFileActivity})
	w.RegisterActivityWithOptions(activities.LeadExecuteTool, activity.RegisterOptions{Name: constants.LeadExecuteToolActivity})

	// Session activities - register with consistent naming
	// Session activity —— 使用一致的命名注册
	w.RegisterActivityWithOptions(acts.DecomposeTask, activity.RegisterOptions{Name: constants.DecomposeTaskActivity})
	w.RegisterActivityWithOptions(acts.RefineResearchQuery, activity.RegisterOptions{Name: constants.RefineResearchQueryActivity})
	// Legacy activity name for Temporal replay compatibility
	// 为 Temporal 重放兼容保留的旧 activity 名称
	w.RegisterActivityWithOptions(acts.AnalyzeComplexity, activity.RegisterOptions{Name: constants.AnalyzeComplexityActivity})
	w.RegisterActivityWithOptions(acts.UpdateSessionResult, activity.RegisterOptions{
		Name: constants.UpdateSessionResultActivity,
	})
	w.RegisterActivityWithOptions(acts.GenerateSessionTitle, activity.RegisterOptions{Name: "GenerateSessionTitle"})

	// HITL Research Review
	// HITL 研究评审
	w.RegisterActivityWithOptions(activities.GenerateResearchPlan, activity.RegisterOptions{Name: constants.GenerateResearchPlanActivity})

	// Schedule activities
	// 调度相关 activity
	scheduleActivities := activities.NewScheduleActivities(r.db, r.config.TemporalClient, r.logger)
	w.RegisterActivityWithOptions(scheduleActivities.RecordScheduleExecutionStart, activity.RegisterOptions{
		Name: "RecordScheduleExecutionStart",
	})
	w.RegisterActivityWithOptions(scheduleActivities.RecordScheduleExecutionComplete, activity.RegisterOptions{
		Name: "RecordScheduleExecutionComplete",
	})
	w.RegisterActivityWithOptions(scheduleActivities.PauseScheduleForQuota, activity.RegisterOptions{
		Name: constants.PauseScheduleForQuotaActivity,
	})
	r.logger.Info("Registered schedule activities")

	// Daemon dispatch activity — always registered for Temporal replay safety.
	// If DaemonHub is nil, the activity returns "not configured" without dispatching.
	// Daemon 派发 activity——为 Temporal 重放安全始终注册。
	// DaemonHub 为 nil 时，该 activity 返回 "not configured" 而不派发。
	daemonActs := scheduled.NewDaemonActivities(r.config.DaemonHub)
	w.RegisterActivityWithOptions(daemonActs.DaemonDispatchActivity, activity.RegisterOptions{
		Name: constants.DaemonDispatchActivity,
	})
	r.logger.Info("Registered daemon dispatch activity", zap.Bool("hub_available", r.config.DaemonHub != nil))

	// Human intervention activities
	// 人工介入 activity
	if r.config.EnableApprovalWorkflows {
		humanActivities := activities.NewHumanInterventionActivities()
		w.RegisterActivityWithOptions(humanActivities.RequestApproval, activity.RegisterOptions{
			Name: constants.RequestApprovalActivity,
		})
		w.RegisterActivityWithOptions(humanActivities.ProcessApprovalResponse, activity.RegisterOptions{
			Name: constants.ProcessApprovalResponseActivity,
		})
		w.RegisterActivityWithOptions(humanActivities.GetApprovalStatus, activity.RegisterOptions{
			Name: constants.GetApprovalStatusActivity,
		})
		r.logger.Info("Registered human intervention activities")
	}

	// Streaming activities
	// 流式 activity
	if r.config.EnableStreamingWorkflows {
		streamingActivities := activities.NewStreamingActivities()
		w.RegisterActivityWithOptions(streamingActivities.StreamExecute, activity.RegisterOptions{
			Name: constants.StreamExecuteActivity,
		})
		w.RegisterActivityWithOptions(streamingActivities.BatchStreamExecute, activity.RegisterOptions{
			Name: constants.BatchStreamExecuteActivity,
		})
		w.RegisterActivityWithOptions(streamingActivities.GetStreamingMetrics, activity.RegisterOptions{
			Name: constants.GetStreamingMetricsActivity,
		})
		r.logger.Info("Registered streaming activities")
	}

	// Swarm agent activity (persistent agent loop step)
	// Swarm agent activity（持久化 agent 循环的单步）
	w.RegisterActivityWithOptions(activities.AgentLoopStep, activity.RegisterOptions{
		Name: constants.AgentLoopStepActivity,
	})

	// Minimal streaming_v1 event emitter (always safe to register)
	// 最简的 streaming_v1 event 发射器（始终可安全注册）
	w.RegisterActivityWithOptions(activities.EmitTaskUpdate, activity.RegisterOptions{
		Name: "EmitTaskUpdate",
	})

	// Pattern metrics activity
	// pattern 指标 activity
	w.RegisterActivityWithOptions(activities.RecordPatternMetrics, activity.RegisterOptions{
		Name: "RecordPatternMetrics",
	})

	// Enterprise features - conditionally compiled
	// 企业版特性 —— 条件编译
	r.registerEnterpriseActivities(w)

	// User-level memory extraction (Phase 2)
	// 用户级 memory 抽取（Phase 2）
	w.RegisterActivity(activities.ExtractMemoryActivity)

	// Agent selection activities (performance-based)
	// agent 选择 activity（基于性能）
	w.RegisterActivity(activities.FetchAgentPerformances)
	w.RegisterActivity(activities.SelectAgentEpsilonGreedy)
	w.RegisterActivity(activities.SelectAgentUCB1)
	w.RegisterActivity(activities.RecordAgentPerformance)

	// Persistence activities for agent and tool executions
	// These use a global dbClient that must be set during initialization
	// agent 与 tool 执行的持久化 activity
	// 它们使用初始化时必须设置的全局 dbClient
	w.RegisterActivity(activities.PersistAgentExecutionStandalone)
	w.RegisterActivity(activities.PersistToolExecutionStandalone)

	// Budget activities
	// 预算 activity
	if r.config.EnableBudgetedWorkflows {
		var budgetActivities *activities.BudgetActivities
		if r.config.DefaultTaskBudget > 0 || r.config.DefaultSessionBudget > 0 {
			budgetActivities = activities.NewBudgetActivitiesWithDefaults(r.db, r.logger, r.config.DefaultTaskBudget, r.config.DefaultSessionBudget)
		} else {
			budgetActivities = activities.NewBudgetActivities(r.db, r.logger)
		}
		w.RegisterActivityWithOptions(budgetActivities.CheckTokenBudget, activity.RegisterOptions{
			Name: constants.CheckTokenBudgetActivity,
		})
		w.RegisterActivityWithOptions(budgetActivities.CheckTokenBudgetWithBackpressure, activity.RegisterOptions{
			Name: constants.CheckTokenBudgetWithBackpressureActivity,
		})
		w.RegisterActivityWithOptions(budgetActivities.CheckTokenBudgetWithCircuitBreaker, activity.RegisterOptions{
			Name: constants.CheckTokenBudgetWithCircuitBreakerActivity,
		})
		w.RegisterActivityWithOptions(budgetActivities.RecordTokenUsage, activity.RegisterOptions{
			Name: constants.RecordTokenUsageActivity,
		})
		w.RegisterActivityWithOptions(budgetActivities.GenerateUsageReport, activity.RegisterOptions{
			Name: constants.GenerateUsageReportActivity,
		})
		// Also register ExecuteAgentWithBudget activity
		// 另外注册 ExecuteAgentWithBudget activity
		w.RegisterActivityWithOptions(budgetActivities.ExecuteAgentWithBudget, activity.RegisterOptions{
			Name: constants.ExecuteAgentWithBudgetActivity,
		})
		w.RegisterActivityWithOptions(budgetActivities.UpdateBudgetPolicy, activity.RegisterOptions{
			Name: constants.UpdateBudgetPolicyActivity,
		})
		r.logger.Info("Registered budget activities")
	}

	r.logger.Info("All activities registered successfully")
	return nil
}

// registerEnterpriseWorkflows is a stub in the open source version.
// registerEnterpriseWorkflows 在开源版本中是空实现。
func (r *OrchestratorRegistry) registerEnterpriseWorkflows(w worker.Worker) {
	// Enterprise workflows (ads research, Sagasu) are not available in OSS.
	// 企业版 workflow（广告研究、Sagasu）在 OSS 中不可用。
}

// registerEnterpriseActivities registers enterprise-only activities (stub in open source).
// registerEnterpriseActivities 注册仅企业版可用的 activity（开源版本为空实现）。
func (r *OrchestratorRegistry) registerEnterpriseActivities(w worker.Worker) {
	// Agent executor activity (single-purpose deterministic agents)
	// Agent executor activity（单一用途的确定性 agent）
	w.RegisterActivityWithOptions(activities.ExecuteAgentActivity, activity.RegisterOptions{
		Name: "ExecuteAgentActivity",
	})
	r.logger.Info("Registered agent executor activity")
}
