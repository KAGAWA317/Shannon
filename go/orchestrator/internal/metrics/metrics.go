package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Workflow metrics
	// 工作流指标
	WorkflowsStarted = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_workflows_started_total",
			Help: "Total number of workflows started",
		},
		[]string{"workflow_type", "mode"},
	)

	WorkflowsCompleted = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_workflows_completed_total",
			Help: "Total number of workflows completed",
		},
		[]string{"workflow_type", "mode", "status"},
	)

	WorkflowDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "shannon_workflow_duration_seconds",
			Help:    "Workflow execution duration in seconds",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"workflow_type", "mode"},
	)

	// Template metrics
	// 模板指标
	TemplatesLoaded = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_template_loaded_total",
			Help: "Total number of templates successfully loaded",
		},
		[]string{"name"},
	)

	// Template fallback metrics
	// 模板回退指标
	TemplateFallbackTriggered = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "template_fallback_triggered_total",
			Help: "Number of times execution fell back from template to AI",
		},
		[]string{"reason"}, // reason: error|unsuccessful 注：取值 error|unsuccessful
	)

	TemplateFallbackSuccess = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "template_fallback_success_total",
			Help: "Number of successful fallbacks from template to AI",
		},
		[]string{"reason"},
	)

	TemplateValidationErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_template_validation_errors_total",
			Help: "Total number of template validation failures",
		},
		[]string{"reason"},
	)

	// Note: Template compilation cache not implemented yet
	// Templates are compiled on-demand; compilation is fast enough
	// that caching provides minimal benefit. May add in future if needed.
	// 注意：模板编译 cache 尚未实现
	// 模板按需编译，编译足够快，
	// cache 收益很小。将来确有需要再加。

	PatternDegraded = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_pattern_degraded_total",
			Help: "Number of times a pattern degraded to a simpler strategy",
		},
		[]string{"from", "to", "template", "node"},
	)

	// Rate control metrics
	// 速率控制指标
	RateLimitDelay = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "shannon_rate_limit_delay_seconds",
			Help:    "Rate limit delay applied per provider and tier",
			Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60},
		},
		[]string{"provider", "tier"},
	)

	// Task metrics
	// 任务指标
	TasksSubmitted = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_tasks_submitted_total",
			Help: "Total number of tasks submitted",
		},
	)

	TaskTokensUsed = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_task_tokens_used",
			Help:    "Number of tokens used per task",
			Buckets: []float64{10, 50, 100, 500, 1000, 5000, 10000},
		},
	)

	TaskCostUSD = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_task_cost_usd",
			Help:    "Cost in USD per task",
			Buckets: []float64{0.001, 0.01, 0.1, 1, 10},
		},
	)

	// Agent metrics
	// Agent 指标
	AgentExecutions = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_agent_executions_total",
			Help: "Total number of agent executions",
		},
		[]string{"agent_id", "mode"},
	)

	AgentExecutionDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "shannon_agent_execution_duration_ms",
			Help:    "Agent execution duration in milliseconds",
			Buckets: []float64{100, 500, 1000, 2000, 5000, 10000, 30000},
		},
		[]string{"agent_id", "mode"},
	)

	// Session metrics
	// 会话指标
	SessionsCreated = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_sessions_created_total",
			Help: "Total number of sessions created",
		},
	)

	SessionsActive = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "shannon_sessions_active",
			Help: "Number of active sessions",
		},
	)

	SessionTokensTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_session_tokens_total",
			Help: "Total tokens used across all sessions",
		},
	)

	// Memory metrics
	// 内存指标
	MemoryFetches = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_memory_fetches_total",
			Help: "Total number of memory fetch operations",
		},
		[]string{"type", "source", "result"}, // type: session/semantic/hierarchical-recent, source: qdrant, result: hit/miss 注：type 取值 session/semantic/hierarchical-recent，source 取值 qdrant，result 取值 hit/miss
		// Note: hierarchical-semantic reuses "semantic" type to avoid double-counting
		// 注意：hierarchical-semantic 复用 "semantic" 类型，避免重复计数
	)

	MemoryItemsRetrieved = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "shannon_memory_items_retrieved",
			Help:    "Number of memory items retrieved per fetch",
			Buckets: []float64{0, 1, 5, 10, 20, 50, 100},
		},
		[]string{"type", "source"},
	)

	// Note: Memory hit rate is calculated via Prometheus query:
	// rate(shannon_memory_fetches_total{result="hit"}[5m]) / rate(shannon_memory_fetches_total[5m])
	// 注意：内存命中率通过 Prometheus 查询计算：
	// rate(shannon_memory_fetches_total{result="hit"}[5m]) / rate(shannon_memory_fetches_total[5m])

	CompressionEvents = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_compression_events_total",
			Help: "Total number of context compression events",
		},
		[]string{"status"}, // status: triggered/skipped/failed 注：取值 triggered/skipped/failed
	)

	CompressionTokensSaved = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_compression_tokens_saved",
			Help:    "Estimated tokens saved by compression per event",
			Buckets: []float64{100, 500, 1000, 2000, 5000, 10000, 20000},
		},
	)

	CompressionRatio = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_compression_ratio",
			Help:    "Compression ratio achieved (original_tokens / compressed_tokens)",
			Buckets: []float64{1.5, 2, 3, 5, 10, 20},
		},
	)

	// gRPC metrics
	// gRPC 指标
	GRPCRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_grpc_requests_total",
			Help: "Total number of gRPC requests",
		},
		[]string{"service", "method", "status"},
	)

	GRPCRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "shannon_grpc_request_duration_seconds",
			Help:    "gRPC request duration in seconds",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"service", "method"},
	)

	// Cache metrics
	// 缓存指标
	CacheHits = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_cache_hits_total",
			Help: "Total number of cache hits",
		},
	)

	// Session cache metrics
	// 会话缓存指标
	SessionCacheHits = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_session_cache_hits_total",
			Help: "Total number of session cache hits",
		},
	)

	SessionCacheMisses = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_session_cache_misses_total",
			Help: "Total number of session cache misses",
		},
	)

	SessionCacheSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "shannon_session_cache_size",
			Help: "Current number of sessions in local cache",
		},
	)

	SessionCacheEvictions = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_session_cache_evictions_total",
			Help: "Total number of sessions evicted from cache",
		},
	)

	CacheMisses = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_cache_misses_total",
			Help: "Total number of cache misses",
		},
	)

	// Vector DB metrics
	// 向量数据库指标
	VectorSearches = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_vector_search_total",
			Help: "Total number of vector searches",
		},
		[]string{"collection", "status"},
	)

	VectorSearchLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "shannon_vector_search_latency_seconds",
			Help:    "Vector search latency in seconds",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"collection"},
	)

	// Pricing fallback metrics
	// 定价回退指标
	PricingFallbacks = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_pricing_fallback_total",
			Help: "Total number of pricing fallbacks (missing/unknown model)",
		},
		[]string{"reason"},
	)

	// Embedding metrics
	// 嵌入指标
	EmbeddingRequests = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_embedding_requests_total",
			Help: "Total number of embedding requests",
		},
		[]string{"model", "status"},
	)

	EmbeddingLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "shannon_embedding_latency_seconds",
			Help:    "Embedding generation latency in seconds",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"model"},
	)

	// Decomposition metrics
	// 分解指标
	DecompositionLatency = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_decomposition_latency_seconds",
			Help:    "Task decomposition latency in seconds",
			Buckets: prometheus.DefBuckets,
		},
	)

	DecompositionErrors = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_decomposition_errors_total",
			Help: "Total number of decomposition errors",
		},
	)

	// Research query refinement metrics
	// 研究查询细化指标
	RefinementLatency = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_refinement_latency_seconds",
			Help:    "Research query refinement latency in seconds",
			Buckets: prometheus.DefBuckets,
		},
	)

	RefinementErrors = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_refinement_errors_total",
			Help: "Total number of research refinement errors",
		},
	)

	// Decomposition pattern metrics
	// 分解模式指标
	DecompositionPatternCacheHits = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_decomposition_pattern_cache_hits_total",
			Help: "Total number of decomposition pattern cache hits",
		},
	)

	DecompositionPatternCacheMisses = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_decomposition_pattern_cache_misses_total",
			Help: "Total number of decomposition pattern cache misses",
		},
	)

	StrategySelectionDistribution = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_strategy_selection_total",
			Help: "Distribution of selected execution strategies",
		},
		[]string{"strategy"},
	)

	// Learning router metrics
	// 学习路由指标
	LearningRouterLatency = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_learning_router_latency_seconds",
			Help:    "Latency of learning router strategy recommendation",
			Buckets: prometheus.DefBuckets,
		},
	)

	LearningRouterRecommendations = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_learning_router_recommendations_total",
			Help: "Total learning router recommendations by strategy and source",
		},
		[]string{"strategy", "source", "success"},
	)

	LearningRouterConfidence = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "shannon_learning_router_confidence",
			Help:    "Confidence score of learning router recommendations",
			Buckets: []float64{0.1, 0.3, 0.5, 0.7, 0.8, 0.9, 0.95, 1.0},
		},
		[]string{"strategy"},
	)

	DecompositionPatternsRecorded = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_decomposition_patterns_recorded_total",
			Help: "Total number of decomposition patterns recorded for learning",
		},
	)

	UserPreferenceInferenceAccuracy = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "shannon_user_preference_inference_accuracy",
			Help: "Accuracy of user preference inference (0-1)",
		},
	)

	// Chunking metrics
	// 分块指标
	ChunksPerQA = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_chunks_per_qa",
			Help:    "Number of chunks created per Q&A pair",
			Buckets: []float64{1, 2, 3, 5, 10, 20, 50},
		},
	)

	ChunkSize = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_chunk_size_tokens",
			Help:    "Size of each chunk in tokens",
			Buckets: []float64{100, 250, 500, 1000, 1500, 2000, 3000},
		},
	)

	ChunkedQAPairs = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_chunked_qa_pairs_total",
			Help: "Total number of Q&A pairs that were chunked",
		},
		[]string{"session_id"},
	)

	RetrievalTokenBudget = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "shannon_retrieval_token_budget",
			Help:    "Token budget used in retrieval",
			Buckets: []float64{100, 500, 1000, 2000, 5000, 10000, 20000},
		},
		[]string{"retrieval_type"},
	)

	ChunkAggregationLatency = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_chunk_aggregation_latency_seconds",
			Help:    "Latency of aggregating chunks during retrieval",
			Buckets: prometheus.DefBuckets,
		},
	)

	// Complexity metrics
	// 复杂度指标
	ComplexityLatency = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "shannon_complexity_latency_seconds",
			Help:    "Complexity analysis latency in seconds",
			Buckets: prometheus.DefBuckets,
		},
	)
	ComplexityErrors = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_complexity_errors_total",
			Help: "Total number of complexity analysis errors",
		},
	)

	MemoryWritesSkipped = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_memory_writes_skipped_total",
			Help: "Total number of memory writes skipped due to filtering",
		},
		[]string{"reason"}, // reason: duplicate, low_value, error 注：取值 duplicate、low_value、error
	)

	// Prompt cache metrics (Anthropic prompt caching)
	// Prompt 缓存指标（Anthropic prompt caching）
	PromptCacheReadTokens = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_prompt_cache_read_tokens_total",
			Help: "Total prompt cache read tokens (Anthropic cache hits)",
		},
		[]string{"provider", "model"},
	)

	PromptCacheCreationTokens = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_prompt_cache_creation_tokens_total",
			Help: "Total prompt cache creation tokens (Anthropic cache writes)",
		},
		[]string{"provider", "model"},
	)

	PromptCacheSavingsUSD = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "shannon_prompt_cache_savings_usd_total",
			Help: "Total USD saved by prompt caching",
		},
	)

	// Model tier selection metrics (regression prevention)
	// 模型档位选择指标（防止回归）
	ModelTierRequested = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_model_tier_requested_total",
			Help: "Total number of times each model tier was requested",
		},
		[]string{"tier"}, // tier: small/medium/large 注：取值 small/medium/large
	)

	ModelTierSelected = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_model_tier_selected_total",
			Help: "Total number of times each model tier was actually selected",
		},
		[]string{"tier", "provider"}, // tier: small/medium/large, provider: openai/anthropic/etc 注：tier 取值 small/medium/large，provider 取值 openai/anthropic/etc
	)

	TierSelectionDrift = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_tier_selection_drift_total",
			Help: "Number of times selected tier differed from requested tier",
		},
		[]string{"requested_tier", "selected_tier", "reason"}, // reason: provider_unavailable/tier_unavailable/fallback 注：取值 provider_unavailable/tier_unavailable/fallback
	)

	ProviderOverrideRequested = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_provider_override_requested_total",
			Help: "Total number of times provider override was requested",
		},
		[]string{"provider"}, // provider: openai/anthropic/google/etc 注：取值 openai/anthropic/google/etc
	)

	ProviderOverrideRespected = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_provider_override_respected_total",
			Help: "Total number of times provider override was successfully respected",
		},
		[]string{"provider"},
	)

	ProviderSelectionDrift = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "shannon_provider_selection_drift_total",
			Help: "Number of times selected provider differed from requested provider",
		},
		[]string{"requested_provider", "selected_provider", "reason"}, // reason: unavailable/rate_limited/fallback 注：取值 unavailable/rate_limited/fallback
	)
)

// RecordWorkflowMetrics records metrics for a completed workflow
// RecordWorkflowMetrics 记录已完成 workflow 的指标
func RecordWorkflowMetrics(workflowType, mode, status string, durationSeconds float64, tokensUsed int, costUSD float64) {
	// [SG2:go6.metrics.catalog] 这个文件没有逻辑，只有一张指标清单和几个 Record 函数：64 个 collector 在包级变量里用 promauto 注册，导入即生效；以为要显式初始化会找不到注册点。
	// 每个指标的标签组合就是成本口径与告警口径的来源；文件末尾几个 Record 函数决定谁在什么时候记账。
	// 下游是 orchestrator 与 gateway 各自的 /metrics 端点，由 Prometheus 定时抓取；上游是 workflow、activity 与 gRPC 服务端业务代码。
	// [SG2:go6.metrics.replay] WorkflowsStarted 在 workflow 函数体里直接自增（编排主流程五处、路由子流程两处、gRPC SubmitTask 一处），而 workflow 代码会被 Temporal 反复重放；当成一次任务一次计数会误判积压。
	// 重放不是异常路径：worker 重启、缓存淘汰、任务重投都会从事件历史重跑一遍代码，同一个 workflow 可能给 started 加好几次，completed 只在收尾记一次。
	// 后果是完成/开始比值长期大于一，看图的人会去查一个并不存在的积压；要在 workflow 里留痕就写 workflow 日志（按事件去重），不要动进程内计数器。
	// [SG2:go6.metrics.completed] WorkflowsCompleted 比 started 多一个 status 维度（成功/失败），但全仓只有一个调用点且类型写死 AgentDAGWorkflow；把它当漏斗分子会算错完成率。
	// 维度是 workflow_type、mode、status 三者相乘；完成侧的 mode 实际只会出现 standard/simple/complex 三种，started 侧另有 template、swarm、force_research。
	// 更根本的错配在类型：started 按 TemplateWorkflow/SwarmWorkflow/ResearchWorkflow/SimpleTaskWorkflow/DAGWorkflow 各打各的，这边写死一个，直接相除没有业务含义；计数器在进程内存，重启归零。
	// [SG2:go6.metrics.mem-skip] 这一段是内存、压缩、缓存、向量库几组指标的定义，形态与前面完全一致；逐条读会耗掉时间但拿不到新结构。
	// 只有一处值得带走：命中率没有专门的指标，作者在注释里写明用两次 rate 相除在 PromQL 里算——能在查询侧算出来的派生值，就不要在代码里再维护一个计数器。
	// [SG2:go6.metrics.session-cardinality] ChunkedQAPairs 是整份清单里唯一按 session_id 打标签的地方，其余标签都是有限枚举；以为基数由代码决定会低估监控成本。
	// session_id 的取值由流量决定，会话有多少时间序列就有多少且永不回收；后果不是慢，是 Prometheus 侧内存与抓取体积随用户量线性上涨。
	// 正确做法是把会话维度留在日志或事件表，指标只保留有界标签（是否切块、块数区间），按会话追查用 workflow_id 查事件。
	// [SG2:go6.metrics.tier-counters] 三个计数器把「要了什么、给了什么、两者是否一致」拆成三条独立序列：Requested 只有 tier，Selected 多 provider，Drift 多 reason；混着看会误判能定位到哪一层。
	// 维度逐层加细，可以分层定位：请求分布 → 落到哪家 → 漂移原因；标签取值写死在注释里（small/medium/large），第四个档位一旦流进来就会多出一条计划外的序列。
	// 三者都是进程内计数器，重启归零、没有持久化；指标只反映速率，不反映历史。
	// [SG2:go6.metrics.drift] TierSelectionDrift 的存在说明设计者预见到「请求档位与最终选中档位不一致」，它要求同时给出请求档、选中档与原因三个维度。
	// 缺一维就无法判断该改配置还是该改上游；单看某一条没有意义，只有漂移占比才能说明映射是否健康。
	// 状态完全在进程内、不落库，选错模型只可能以速率形式被发现、事后无法回溯；而且写它的 RecordTierDrift 目前全仓没有调用点。
	WorkflowsCompleted.WithLabelValues(workflowType, mode, status).Inc()
	WorkflowDuration.WithLabelValues(workflowType, mode).Observe(durationSeconds)

	if tokensUsed > 0 {
		TaskTokensUsed.Observe(float64(tokensUsed))
		// Don't add to SessionTokensTotal here - it's tracked in session updates to avoid double-counting
		// 此处不要累加 SessionTokensTotal——它在 session 更新中统计，避免重复计数
	}

	if costUSD > 0 {
		TaskCostUSD.Observe(costUSD)
	}
}

// RecordAgentMetrics records metrics for an agent execution
// RecordAgentMetrics 记录 agent 执行的指标
func RecordAgentMetrics(agentID, mode string, durationMs float64) {
	// [SG2:go6.metrics.record-workflow] RecordWorkflowMetrics 是 workflow 收尾的唯一记账入口：一次调用同时落完成数、时长、token 直方图与成本直方图，四件事绑在一起以保证同批出现。
	// 函数体注释写明刻意不累加会话级 token 总量（那笔账归会话更新那条路）；同一笔用量被两个计数器各记一次，相加做容量规划时才会发现总量虚高。
	// 入参带 tokensUsed 与 costUSD 而不是自己查——只有调用点知道真实花费，指标层保持无状态；调用点只有一处、类型写死 AgentDAGWorkflow，记完不落库、重启从零开始。
	AgentExecutions.WithLabelValues(agentID, mode).Inc()
	AgentExecutionDuration.WithLabelValues(agentID, mode).Observe(durationMs)
}

// RecordGRPCMetrics records metrics for a gRPC request
// RecordGRPCMetrics 记录 gRPC request 的指标
func RecordGRPCMetrics(service, method, status string, durationSeconds float64) {
	// [SG2:go6.metrics.agent-unwired] RecordAgentMetrics 全仓只有定义、没有调用点，AgentExecutions 与 AgentExecutionDuration 两条序列永远是空的；以为有数可看会白查一轮。
	// 对照：RecordWorkflowMetrics 有一个调用点（gRPC 服务端的 SubmitTask），RecordChunkingMetrics 由检索侧在调。
	// 要么接进执行 activity，要么把函数删掉——留着只会让人以为 agent 级耗时已经在采。
	GRPCRequestsTotal.WithLabelValues(service, method, status).Inc()
	GRPCRequestDuration.WithLabelValues(service, method).Observe(durationSeconds)
}

// RecordSessionTokens increments the session tokens counter
// RecordSessionTokens 递增会话 tokens 计数器
func RecordSessionTokens(tokens int) {
	if tokens > 0 {
		SessionTokensTotal.Add(float64(tokens))
	}
}

// RecordVectorSearchMetrics records vector search metrics
// RecordVectorSearchMetrics 记录向量检索指标
func RecordVectorSearchMetrics(collection, status string, durationSeconds float64) {
	VectorSearches.WithLabelValues(collection, status).Inc()
	if durationSeconds > 0 {
		VectorSearchLatency.WithLabelValues(collection).Observe(durationSeconds)
	}
}

// RecordEmbeddingMetrics records embedding metrics
// RecordEmbeddingMetrics 记录嵌入指标
func RecordEmbeddingMetrics(model, status string, durationSeconds float64) {
	EmbeddingRequests.WithLabelValues(model, status).Inc()
	if durationSeconds > 0 {
		EmbeddingLatency.WithLabelValues(model).Observe(durationSeconds)
	}
}

// RecordChunkingMetrics records metrics for Q&A chunking
// RecordChunkingMetrics 记录 Q&A 分块的指标
func RecordChunkingMetrics(sessionID string, numChunks int, avgChunkSize float64) {
	if numChunks > 1 {
		ChunksPerQA.Observe(float64(numChunks))
		ChunkedQAPairs.WithLabelValues(sessionID).Inc()
	}
	if avgChunkSize > 0 {
		ChunkSize.Observe(avgChunkSize)
	}
}

// RecordRetrievalTokens records the token budget used in retrieval
// RecordRetrievalTokens 记录检索使用的 token budget
func RecordRetrievalTokens(retrievalType string, tokens int) {
	if tokens > 0 {
		RetrievalTokenBudget.WithLabelValues(retrievalType).Observe(float64(tokens))
	}
}

// RecordChunkAggregation records chunk aggregation latency
// RecordChunkAggregation 记录分块聚合延迟
func RecordChunkAggregation(durationSeconds float64) {
	if durationSeconds > 0 {
		ChunkAggregationLatency.Observe(durationSeconds)
	}
}

// RecordModelTierRequest records when a specific tier is requested
// RecordModelTierRequest 记录 request 指定 tier 的 event
func RecordModelTierRequest(tier string) {
	if tier != "" {
		ModelTierRequested.WithLabelValues(tier).Inc()
	}
}

// RecordModelTierSelection records when a specific tier+provider is selected
// RecordModelTierSelection 记录选中特定 tier+provider 的 event
func RecordModelTierSelection(tier, provider string) {
	if tier != "" && provider != "" {
		ModelTierSelected.WithLabelValues(tier, provider).Inc()
	}
}

// RecordTierDrift records when selected tier differs from requested
// RecordTierDrift 记录选中 tier 与 request 不一致的 event
func RecordTierDrift(requestedTier, selectedTier, reason string) {
	if requestedTier != "" && selectedTier != "" && requestedTier != selectedTier {
		TierSelectionDrift.WithLabelValues(requestedTier, selectedTier, reason).Inc()
	}
}

// RecordProviderOverride records when provider override is requested and respected
// RecordProviderOverride 记录 request 的 provider 覆盖被遵从的 event
func RecordProviderOverride(provider string, respected bool) {
	if provider != "" {
		// [SG2:go6.metrics.tier-map] 档位到具体型号的映射不在这份清单里，唯一对外暴露它的地方是 gateway 的 ListLLMModels：返回 id、provider、tier、priority 四个字段。
		// 它有登录态校验（无 auth 直接 401）、支持 ?tier= 过滤，结果按 small/medium/large 再按 priority 排序；tier 取自模型目录，缺省填 medium。
		// 所以指标里的 tier 取值最终由这份目录决定，改目录会让历史序列与当前口径对不上。
		// [SG2:go6.metrics.drift-guard] RecordTierDrift 在自增前加了一道前置条件：两边都非空且不相等才计数；以为所有不一致都会被记下，会漏掉最该发现的那一类。
		// 闸门本身合理——比较两个空值只会造出一条没有信息的序列；但它把「上游根本没传档位、下游自己挑了一个」排除了，这种不算漂移。
		// 更稳的写法是把缺失单独记成一条未知维度，而不是让它悄悄不计入任何桶。
		ProviderOverrideRequested.WithLabelValues(provider).Inc()
		if respected {
			ProviderOverrideRespected.WithLabelValues(provider).Inc()
		}
	}
}

// RecordProviderDrift records when selected provider differs from requested
// RecordProviderDrift 记录选中 provider 与 request 不一致的 event
func RecordProviderDrift(requestedProvider, selectedProvider, reason string) {
	if requestedProvider != "" && selectedProvider != "" && requestedProvider != selectedProvider {
		ProviderSelectionDrift.WithLabelValues(requestedProvider, selectedProvider, reason).Inc()
	}
}

// RecordPromptCacheMetrics records prompt cache token metrics
// RecordPromptCacheMetrics 记录 prompt 缓存 token 指标
func RecordPromptCacheMetrics(provider, model string, readTokens, creationTokens int, savingsUSD float64) {
	if readTokens > 0 {
		PromptCacheReadTokens.WithLabelValues(provider, model).Add(float64(readTokens))
	}
	if creationTokens > 0 {
		PromptCacheCreationTokens.WithLabelValues(provider, model).Add(float64(creationTokens))
	}
	if savingsUSD > 0 {
		PromptCacheSavingsUSD.Add(savingsUSD)
	}
}
