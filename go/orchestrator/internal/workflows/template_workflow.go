package workflows

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metadata"
	ometrics "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/templates"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/patterns"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/patterns/execution"
)

// stripMarkdownJSONWrapper removes a leading markdown code fence when it wraps JSON.
// stripMarkdownJSONWrapper 去掉包裹 JSON 时开头的 markdown 代码围栏。
func stripMarkdownJSONWrapper(s string) string {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return s
	}

	// Find end of first line (```json or ```)
	// 找到第一行的结束位置（```json 或 ```）
	before, after, ok := strings.Cut(trimmed, "\n")
	if !ok {
		return s
	}

	fence := strings.TrimSpace(before)
	lang := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(fence, "```")))
	if lang != "" && lang != "json" {
		return s
	}

	body := strings.TrimSpace(after)
	if !strings.HasSuffix(body, "```") {
		return s
	}
	body = strings.TrimSpace(body[:len(body)-3])
	if body == "" {
		return s
	}
	if body[0] != '{' && body[0] != '[' {
		return s
	}
	return body
}

// TemplateWorkflowInput carries data required to execute a compiled template.
// TemplateWorkflowInput 携带执行已编译模板所需的数据。
type TemplateWorkflowInput struct {
	Task         TaskInput
	TemplateKey  string
	TemplateHash string
}

// TemplateWorkflow executes a pre-defined template plan deterministically.
// TemplateWorkflow 以确定性方式执行预定义的模板计划。
func TemplateWorkflow(ctx workflow.Context, input TemplateWorkflowInput) (TaskResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting TemplateWorkflow",
		"template_key", input.TemplateKey,
		"session_id", input.Task.SessionID,
	)

	// Determine workflow ID for event streaming
	// 确定用于 event 流的 workflow ID
	workflowID := input.Task.ParentWorkflowID
	if workflowID == "" {
		workflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
	}

	// Initialize control signal handler for pause/resume/cancel
	// 初始化用于暂停/恢复/取消的控制 signal handler
	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	controlHandler := &ControlSignalHandler{
		WorkflowID: workflowID,
		AgentID:    "template",
		Logger:     logger,
		EmitCtx:    emitCtx,
	}
	controlHandler.Setup(ctx)

	entry, ok := TemplateRegistry().Get(input.TemplateKey)
	if !ok {
		logger.Error("Template key not found in registry", "template_key", input.TemplateKey)
		return TaskResult{Success: false, ErrorMessage: "template not found"}, fmt.Errorf("template key %s not found", input.TemplateKey)
	}

	if input.TemplateHash != "" && entry.ContentHash != input.TemplateHash {
		logger.Error("Template content hash mismatch",
			"expected", input.TemplateHash,
			"actual", entry.ContentHash,
		)
		return TaskResult{Success: false, ErrorMessage: "template hash mismatch"}, fmt.Errorf("template hash mismatch")
	}

	plan, err := templates.CompileTemplate(entry.Template)
	if err != nil {
		logger.Error("Failed to compile template", "template", entry.Key, "error", err)
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}
	plan.Checksum = entry.ContentHash

	taskInput := input.Task
	if plan.Defaults.RequireApproval != nil {
		taskInput.RequireApproval = *plan.Defaults.RequireApproval
	}
	if taskInput.Context == nil {
		taskInput.Context = map[string]any{}
	}
	taskInput.Context["template_resolved"] = entry.Key
	taskInput.Context["template_content_hash"] = entry.ContentHash

	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	})

	runtime := &templateRuntime{
		Task:         taskInput,
		Plan:         plan,
		Thresholds:   loadPatternThresholds(taskInput.Context),
		NodeResults:  make(map[string]TemplateNodeResult, len(plan.Nodes)),
		NodeOutputs:  make(map[string]string, len(plan.Nodes)),
		AgentResults: make([]activities.AgentExecutionResult, 0, len(plan.Nodes)),
	}

	// Check pause/cancel before execution
	// 执行前检查暂停/取消
	if err := controlHandler.CheckPausePoint(ctx, "pre_execution"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// [SG2:template.serial-fail-fast] 节点按编译出的顺序一个一个跑，任一节点返回 error 就整体 return：不并行，也不产出部分结果。
	// 已花的 token 只留在返回值的 metadata 里；和 DAG 失败后仍合成、仍报成功相反，这里失败就是失败。
	for _, nodeID := range plan.Order {
		node, ok := plan.Nodes[nodeID]
		if !ok {
			return TaskResult{Success: false, ErrorMessage: fmt.Sprintf("node %s missing", nodeID)}, fmt.Errorf("node %s missing", nodeID)
		}
		// [SG2:wf.template-serial-failfast] 循环体一次只跑一个节点，顺序是模板编译时拓扑排序的结果，运行时不会重排；任一节点 err 非空就整体 return，不产出部分结果。
		// 已跑完节点的 token 留在 summaryMetadata 里，失败结果本身的 TokensUsed 是零值——账面上这次执行没有消耗，实际已经花掉。
		// 节点声明的 on_fail（retry / degrade_to / escalate_to）只在编译与校验阶段被读到，执行循环从不查它，配了也不会把中止改成降级。
		result, err := executeTemplateNode(activityCtx, runtime, node)
		if err != nil {
			logger.Error("Template node execution failed",
				"node", node.ID,
				"error", err,
			)
			return TaskResult{Success: false, ErrorMessage: err.Error(), Metadata: runtime.summaryMetadata()}, err
		}
		runtime.RecordNodeResult(node.ID, result)
	}

	finalResult := runtime.FinalResult()
	resultMetadata := runtime.summaryMetadata()

	// Aggregate agent metadata (model, provider, tokens, cost) from template node executions
	// 汇总各模板节点执行产生的 agent 元数据（model、provider、token、cost）
	if len(runtime.AgentResults) > 0 {
		agentMeta := metadata.AggregateAgentMetadata(runtime.AgentResults, 0)
		maps.Copy(resultMetadata, agentMeta)

		// Compute cost estimate if tokens available
		// 有 token 数据时估算成本
		if runtime.TotalTokens > 0 {
			model := ""
			if m, ok := resultMetadata["model"].(string); ok && m != "" {
				model = m
			}
			resultMetadata["cost_usd"] = pricing.CostForTokens(model, runtime.TotalTokens)
		}
	}

	if runtime.Task.SessionID != "" {
		if err := updateTemplateSession(ctx, runtime.Task, runtime.Plan, finalResult, runtime.TotalTokens, runtime.AgentResults); err != nil {
			logger.Warn("Failed to update session for template workflow", "error", err)
		}
	}

	// Check pause/cancel before completion
	// 完成前检查暂停/取消
	if err := controlHandler.CheckPausePoint(ctx, "pre_completion"); err != nil {
		return TaskResult{Success: false, ErrorMessage: err.Error()}, err
	}

	// Emit final clean LLM_OUTPUT for OpenAI-compatible streaming.
	// 发送最终干净的 LLM_OUTPUT，供 OpenAI 兼容的流式输出使用。
	// Agent ID "final_output" signals the streamer to always show this content.
	// Agent ID "final_output" 提示 streamer 始终展示这段内容。
	if finalResult != "" {
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflowID,
			EventType:  activities.StreamEventLLMOutput,
			AgentID:    "final_output",
			Message:    finalResult,
			Timestamp:  workflow.Now(ctx),
			Payload: map[string]any{
				"tokens_used": runtime.TotalTokens,
			},
		}).Get(ctx, nil)
	}

	// Emit WORKFLOW_COMPLETED before returning
	// 返回前发送 WORKFLOW_COMPLETED
	_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflowID,
		EventType:  activities.StreamEventWorkflowCompleted,
		AgentID:    "template",
		Message:    activities.MsgWorkflowCompleted(),
		Timestamp:  workflow.Now(ctx),
	}).Get(ctx, nil)

	return TaskResult{
		Result:     finalResult,
		Success:    true,
		TokensUsed: runtime.TotalTokens,
		Metadata:   resultMetadata,
	}, nil
}

// TemplateNodeResult captures per-node execution details.
// TemplateNodeResult 记录每个节点的执行细节。
type TemplateNodeResult struct {
	Result   string
	Success  bool
	Tokens   int
	Metadata map[string]any
}

type templateRuntime struct {
	Task         TaskInput
	Plan         *templates.ExecutablePlan
	Thresholds   map[patterns.PatternType]int
	NodeResults  map[string]TemplateNodeResult
	NodeOutputs  map[string]string
	AgentResults []activities.AgentExecutionResult
	TotalTokens  int
}

func (rt *templateRuntime) RecordNodeResult(nodeID string, result TemplateNodeResult) {
	rt.NodeResults[nodeID] = result
	rt.NodeOutputs[nodeID] = result.Result
	rt.TotalTokens += result.Tokens
}

func (rt *templateRuntime) FinalResult() string {
	if len(rt.Plan.Order) == 0 {
		return ""
	}
	// [SG2:wf2.template-last-node] 模板的最终答案就是执行顺序里最后一个节点的输出，中间没有汇总或改写步骤：其他节点的结果只进 metadata 和下游占位符，不进最终正文。
	// 给模板末尾加一个节点等于换掉答案；把 template 当「多节点结果汇总」会误判它的输出契约——这是它与 DAG（末尾必过合成）最实质的差别。
	lastID := rt.Plan.Order[len(rt.Plan.Order)-1]
	if res, ok := rt.NodeResults[lastID]; ok {
		return stripMarkdownJSONWrapper(res.Result)
	}
	return ""
}

func (rt *templateRuntime) summaryMetadata() map[string]any {
	nodeSummary := make(map[string]any, len(rt.NodeResults))
	for id, res := range rt.NodeResults {
		nodeSummary[id] = map[string]any{
			"result":   res.Result,
			"success":  res.Success,
			"tokens":   res.Tokens,
			"metadata": res.Metadata,
		}
	}
	return map[string]any{
		"template": map[string]any{
			"name":     rt.Plan.TemplateName,
			"version":  rt.Plan.TemplateVersion,
			"checksum": rt.Plan.Checksum,
			"nodes":    nodeSummary,
		},
	}
}

func executeTemplateNode(ctx workflow.Context, rt *templateRuntime, node templates.ExecutableNode) (TemplateNodeResult, error) {
	nodeContext := mergeContext(rt.Task.Context, node.Metadata)
	nodeContext["template_node_id"] = node.ID
	nodeContext["template_node_type"] = string(node.Type)
	nodeContext["template_results"] = cloneStringMapTruncated(rt.NodeOutputs, 12000)

	history := convertHistoryForAgent(rt.Task.History)
	query := determineNodeQuery(rt.Task.Query, node.Metadata, rt.NodeOutputs, nodeContext)

	switch node.Type {
	case templates.NodeTypeSimple:
		return executeSimpleTemplateNode(ctx, rt, node, nodeContext, history, query)
	case templates.NodeTypeCognitive:
		return executeCognitiveTemplateNode(ctx, rt, node, nodeContext, history, query)
	case templates.NodeTypeDAG:
		return executeDAGTemplateNode(ctx, rt, node, nodeContext, history, query)
	case templates.NodeTypeSupervisor:
		return executeSupervisorTemplateNode(ctx, rt, node, nodeContext, history, query)
	default:
		return TemplateNodeResult{}, fmt.Errorf("unsupported node type: %s", node.Type)
	}
}

func executeSimpleTemplateNode(ctx workflow.Context, rt *templateRuntime, node templates.ExecutableNode, nodeContext map[string]any, history []string, query string) (TemplateNodeResult, error) {
	nodeContext["template_node_strategy"] = string(node.Strategy)
	input := activities.ExecuteSimpleTaskInput{
		Query:            query,
		UserID:           rt.Task.UserID,
		SessionID:        rt.Task.SessionID,
		Context:          nodeContext,
		SessionCtx:       rt.Task.SessionCtx,
		History:          history,
		SuggestedTools:   append([]string(nil), node.ToolsAllowlist...),
		ParentWorkflowID: rt.Task.ParentWorkflowID,
	}

	var result activities.ExecuteSimpleTaskResult
	// [SG2:wf2.template-simple-node] 模板里的 simple 节点就是一次 ExecuteSimpleTask 调用：不分解、不选 pattern，工具白名单由节点声明直接传下去。
	// 下面那道 if !result.Success 挡不住业务失败：ExecuteSimpleTask 把 Success 写死 true，策略拒绝、下游非 2xx 只留下空 Response，模板既不中止也不重试；相邻 cognitive 节点走 pattern 注册表、可能被预算降级，两者别当同一种。
	if err := workflow.ExecuteActivity(ctx, activities.ExecuteSimpleTask, input).Get(ctx, &result); err != nil {
		return TemplateNodeResult{}, err
	}
	// [SG2:wf.template-simple-node-dead-guard] 这道闸门走不到：ExecuteSimpleTask 只在返回 error 时才把 Success 置假，非 error 路径上 Success 写死为 true；err 非空时函数在调用处已经返回，轮不到这个判断。
	// 结果里的 Error 字段也只在失败路径被填，所以「simple node ... failed」这句文案永远不会出现；真失败一律表现为 activity 的 Temporal error。
	if !result.Success {
		return TemplateNodeResult{}, fmt.Errorf("simple node %s failed: %s", node.ID, result.Error)
	}

	agentResult := activities.AgentExecutionResult{
		AgentID:        node.ID,
		Response:       result.Response,
		TokensUsed:     result.TokensUsed,
		ModelUsed:      result.ModelUsed,
		Success:        true,
		ToolExecutions: result.ToolExecutions,
	}
	rt.AgentResults = append(rt.AgentResults, agentResult)

	return TemplateNodeResult{
		Result:  result.Response,
		Success: true,
		Tokens:  result.TokensUsed,
		Metadata: map[string]any{
			"model_used": result.ModelUsed,
			"type":       "simple",
		},
	}, nil
}

func executeCognitiveTemplateNode(ctx workflow.Context, rt *templateRuntime, node templates.ExecutableNode, nodeContext map[string]any, history []string, query string) (TemplateNodeResult, error) {
	registry := patterns.GetRegistry()

	originalStrategy := patterns.PatternType(node.Strategy)
	appliedStrategy := originalStrategy
	if node.BudgetMax > 0 {
		if next, degraded := patterns.DegradeByBudget(originalStrategy, node.BudgetMax, rt.Thresholds); degraded {
			appliedStrategy = next
			workflow.GetLogger(ctx).Info("Pattern degraded due to budget",
				"node", node.ID,
				"from", string(originalStrategy),
				"to", string(appliedStrategy),
				"budget", node.BudgetMax,
			)
			ometrics.PatternDegraded.WithLabelValues(string(originalStrategy), string(appliedStrategy), rt.Plan.TemplateName, node.ID).Inc()
			nodeContext["template_strategy_degraded_from"] = string(originalStrategy)
			nodeContext["template_strategy_degraded_to"] = string(appliedStrategy)
		}
	}

	nodeContext["template_node_strategy"] = string(appliedStrategy)

	pattern, ok := registry.Get(appliedStrategy)
	if !ok {
		return TemplateNodeResult{}, fmt.Errorf("pattern %s not registered", appliedStrategy)
	}

	modelTier := determineModelTierForTemplate(rt.Plan.Defaults.ModelTier, node.Metadata)

	config := make(map[string]any, len(node.Metadata)+2)
	maps.Copy(config, node.Metadata)
	if appliedStrategy != originalStrategy {
		config["degraded_from"] = string(originalStrategy)
		config["degraded_to"] = string(appliedStrategy)
	}

	patternInput := patterns.PatternInput{
		Query:     query,
		Context:   nodeContext,
		History:   history,
		SessionID: rt.Task.SessionID,
		UserID:    rt.Task.UserID,
		Config:    config,
		BudgetMax: node.BudgetMax,
		ModelTier: modelTier,
	}

	patternResult, err := pattern.Execute(ctx, patternInput)
	if err != nil {
		return TemplateNodeResult{}, err
	}

	if len(patternResult.AgentResults) > 0 {
		rt.AgentResults = append(rt.AgentResults, patternResult.AgentResults...)
	}

	metadata := map[string]any{}
	maps.Copy(metadata, patternResult.Metadata)
	metadata["type"] = "cognitive"
	metadata["strategy"] = string(appliedStrategy)
	if appliedStrategy != originalStrategy {
		metadata["degraded_from"] = string(originalStrategy)
	}

	return TemplateNodeResult{
		Result:   patternResult.Result,
		Success:  true,
		Tokens:   patternResult.TokensUsed,
		Metadata: metadata,
	}, nil
}

// expandParallelByTasks generates HybridTasks from a context array using parallel_by.
// For example, if parallel_by="tickers" and context["tickers"]=["NVDA","AAPL"],
// it generates one task per ticker using the prompt_template from metadata.
// All context fields are available for substitution using {field_name} syntax.
// 按 parallel_by 从 context 数组展开 HybridTask：例如 parallel_by="tickers"、
// context["tickers"]=["NVDA","AAPL"] 时，用 metadata 中的 prompt_template 为每个 ticker 生成一个 task；
// 所有 context 字段都可用 {field_name} 语法替换。
func expandParallelByTasks(nodeContext map[string]any, metadata map[string]any, parallelBy string) []execution.HybridTask {
	if nodeContext == nil || parallelBy == "" {
		return nil
	}

	// Get the array from context
	// 从 context 中取出数组
	rawItems := nodeContext[parallelBy]
	if rawItems == nil {
		return nil
	}

	var items []string
	switch v := rawItems.(type) {
	case []string:
		items = v
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok {
				items = append(items, s)
			}
		}
	default:
		return nil
	}

	if len(items) == 0 {
		return nil
	}

	// Get prompt template from metadata
	// 从 metadata 中取出 prompt 模板
	promptTemplate := stringValue(metadata["prompt_template"])
	if promptTemplate == "" {
		promptTemplate = "Process {item}"
	}

	// Only compute replacements for placeholders that actually exist in the template
	// Skip template_results to avoid non-determinism and payload bloat
	// 只为模板中真实存在的占位符计算替换值；跳过 template_results，避免非确定性与载荷膨胀。
	keys := contextKeys(nodeContext)
	relevantKeys := make([]string, 0, len(keys))
	for _, key := range keys {
		if key == "template_results" {
			continue // Skip to avoid non-determinism on replay 注：跳过以避免 replay 时的非确定性
		}
		placeholder := fmt.Sprintf("{%s}", key)
		if strings.Contains(promptTemplate, placeholder) {
			relevantKeys = append(relevantKeys, key)
		}
	}

	tasks := make([]execution.HybridTask, 0, len(items))
	for i, item := range items {
		// Build replacements only for placeholders that exist
		// 只为实际存在的占位符构造替换值
		replacements := make([]string, 0, 4+2*len(relevantKeys))
		replacements = append(replacements, "{ticker}", item, "{item}", item)
		for _, key := range relevantKeys {
			replacements = append(replacements, fmt.Sprintf("{%s}", key), fmt.Sprintf("%v", nodeContext[key]))
		}
		description := strings.NewReplacer(replacements...).Replace(promptTemplate)

		// Include index to prevent ID collisions from duplicates or sanitization
		// 带上索引，避免重复项或清洗后产生 ID 冲突
		tasks = append(tasks, execution.HybridTask{
			ID:          fmt.Sprintf("%s_%d_%s", parallelBy, i, sanitizeID(item)),
			Description: description,
		})
	}

	return tasks
}

func executeDAGTemplateNode(ctx workflow.Context, rt *templateRuntime, node templates.ExecutableNode, nodeContext map[string]any, history []string, query string) (TemplateNodeResult, error) {
	nodeContext["template_node_mode"] = "dag"

	tasks, err := parseHybridTasks(node.Metadata)
	if err != nil {
		return TemplateNodeResult{}, err
	}

	// Check for parallel_by expansion (e.g., parallel_by: "tickers" expands context["tickers"] into tasks)
	// 检查 parallel_by 展开（例如 parallel_by: "tickers" 会把 context["tickers"] 展开成多个 task）
	if len(tasks) == 0 {
		if parallelBy := stringValue(node.Metadata["parallel_by"]); parallelBy != "" {
			tasks = expandParallelByTasks(nodeContext, node.Metadata, parallelBy)
			if len(tasks) == 0 {
				workflow.GetLogger(ctx).Warn("parallel_by configured but produced no tasks - check if context contains the field",
					"node", node.ID,
					"parallel_by", parallelBy,
					"context_keys", contextKeys(nodeContext),
				)
			} else {
				workflow.GetLogger(ctx).Info("Expanded parallel_by tasks",
					"node", node.ID,
					"parallel_by", parallelBy,
					"task_count", len(tasks),
				)
			}
		}
	}

	if len(tasks) == 0 {
		aggregated := aggregateDependencyOutputs(rt, node)
		meta := map[string]any{
			"type": "dag",
			"mode": "aggregate",
		}
		if len(node.DependsOn) > 0 {
			meta["dependencies"] = append([]string(nil), node.DependsOn...)
		}
		return TemplateNodeResult{
			Result:   aggregated,
			Success:  true,
			Tokens:   0,
			Metadata: meta,
		}, nil
	}

	budgetPerAgent := node.BudgetMax
	if value, ok := toInt(node.Metadata["budget_per_agent"]); ok && value > 0 {
		budgetPerAgent = value
	} else if budgetPerAgent == 0 {
		budgetPerAgent = rt.Plan.Defaults.BudgetAgentMax
	}

	maxConcurrency := len(tasks)
	if value, ok := toInt(node.Metadata["max_concurrency"]); ok && value > 0 {
		maxConcurrency = value
	}

	config := execution.HybridConfig{
		MaxConcurrency:           maxConcurrency,
		EmitEvents:               boolValue(node.Metadata["emit_events"]),
		Context:                  nodeContext,
		PassDependencyResults:    boolValue(node.Metadata["pass_dependency_results"]),
		ClearDependentToolParams: boolValue(node.Metadata["clear_dependent_tool_params"]),
	}

	if secs, ok := toInt(node.Metadata["dependency_wait_seconds"]); ok && secs > 0 {
		config.DependencyWaitTimeout = time.Duration(secs) * time.Second
	}

	modelTier := determineModelTierForTemplate(rt.Plan.Defaults.ModelTier, node.Metadata)

	for i := range tasks {
		if strings.TrimSpace(tasks[i].Description) == "" {
			tasks[i].Description = query
		}
		if len(tasks[i].SuggestedTools) == 0 && len(node.ToolsAllowlist) > 0 {
			tasks[i].SuggestedTools = append([]string(nil), node.ToolsAllowlist...)
		}
	}

	result, err := execution.ExecuteHybrid(ctx, tasks, rt.Task.SessionID, history, config, budgetPerAgent, rt.Task.UserID, modelTier)
	if err != nil {
		return TemplateNodeResult{}, err
	}
	if result == nil {
		return TemplateNodeResult{}, fmt.Errorf("hybrid execution returned no result")
	}

	mergedResult, metadata := summariseHybridResult(rt, node, result)
	return TemplateNodeResult{
		Result:   mergedResult,
		Success:  true,
		Tokens:   result.TotalTokens,
		Metadata: metadata,
	}, nil
}

func executeSupervisorTemplateNode(ctx workflow.Context, rt *templateRuntime, node templates.ExecutableNode, nodeContext map[string]any, _ []string, query string) (TemplateNodeResult, error) {
	nodeContext["template_node_mode"] = "supervisor"

	childInput := TaskInput{
		Query:              query,
		UserID:             rt.Task.UserID,
		TenantID:           rt.Task.TenantID,
		SessionID:          rt.Task.SessionID,
		Context:            nodeContext,
		Mode:               rt.Task.Mode,
		History:            rt.Task.History,
		SessionCtx:         rt.Task.SessionCtx,
		RequireApproval:    rt.Task.RequireApproval,
		ApprovalTimeout:    rt.Task.ApprovalTimeout,
		BypassSingleResult: rt.Task.BypassSingleResult,
		ParentWorkflowID:   workflow.GetInfo(ctx).WorkflowExecution.ID,
		SuggestedTools:     append([]string(nil), node.ToolsAllowlist...),
	}

	if tools := stringSlice(node.Metadata["tools_allowlist"]); len(tools) > 0 {
		childInput.SuggestedTools = tools
	}
	if params := mapStringInterface(node.Metadata["tool_parameters"]); params != nil {
		childInput.ToolParameters = params
	}
	if mode := stringValue(node.Metadata["mode"]); mode != "" {
		childInput.Mode = mode
	}
	if approvalRequired, ok := metadataBool(node.Metadata["require_approval"]); ok {
		childInput.RequireApproval = approvalRequired
	}
	if timeout, ok := toInt(node.Metadata["approval_timeout_seconds"]); ok && timeout >= 0 {
		childInput.ApprovalTimeout = timeout
	}

	childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
	})
	var childResult TaskResult
	if err := workflow.ExecuteChildWorkflow(childCtx, SupervisorWorkflow, childInput).Get(childCtx, &childResult); err != nil {
		return TemplateNodeResult{}, err
	}
	if !childResult.Success {
		return TemplateNodeResult{}, fmt.Errorf("supervisor node %s failed: %s", node.ID, childResult.ErrorMessage)
	}

	metadata := map[string]any{
		"type": "supervisor",
	}
	maps.Copy(metadata, childResult.Metadata)

	return TemplateNodeResult{
		Result:   childResult.Result,
		Success:  true,
		Tokens:   childResult.TokensUsed,
		Metadata: metadata,
	}, nil
}

func determineModelTierForTemplate(defaultTier string, metadata map[string]any) string {
	if metadata != nil {
		if v, ok := metadata["model_tier"].(string); ok {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				return trimmed
			}
		}
	}
	tier := strings.TrimSpace(defaultTier)
	if tier == "" {
		tier = "medium"
	}
	return tier
}

func determineNodeQuery(defaultQuery string, metadata map[string]any, nodeOutputs map[string]string, nodeContext map[string]any) string {
	var query string

	if metadata != nil {
		// Check prompt_template first, then query
		// 先看 prompt_template，再看 query
		if v, ok := metadata["prompt_template"].(string); ok {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				query = trimmed
			}
		}
		if query == "" {
			if v, ok := metadata["query"].(string); ok {
				if trimmed := strings.TrimSpace(v); trimmed != "" {
					query = trimmed
				}
			}
		}
	}

	if query == "" {
		return defaultQuery
	}

	// Substitute {node_results} placeholders with actual outputs
	// e.g., {fetch_news_results} -> output from fetch_news node
	// 把 {node_results} 占位符替换为实际输出，例如 {fetch_news_results} → fetch_news 节点的输出。
	nodeIDs := slices.Sorted(maps.Keys(nodeOutputs))
	for _, nodeID := range nodeIDs {
		output := nodeOutputs[nodeID]
		placeholder := fmt.Sprintf("{%s_results}", nodeID)
		query = strings.ReplaceAll(query, placeholder, output)
	}

	// Substitute context field placeholders using sorted keys for determinism
	// 按排序后的 key 替换 context 占位符，保证确定性。
	keys := contextKeys(nodeContext)
	for _, key := range keys {
		placeholder := fmt.Sprintf("{%s}", key)
		if strings.Contains(query, placeholder) {
			query = strings.ReplaceAll(query, placeholder, fmt.Sprintf("%v", nodeContext[key]))
		}
	}

	return query
}

func mergeContext(base map[string]any, overlay map[string]any) map[string]any {
	// [SG2:wf.template-node-metadata-overrides] 节点上下文是 task.Context 与节点 YAML metadata 的浅合并：先拷 base 再拷 overlay，同名键一律取节点声明，嵌套 map 不递归合并、整块替换。
	// 合并结果随后又被写入 template_node_id / template_node_type / template_results，这三个键连节点 metadata 也覆盖不了；model_tier 与 query 另由节点 metadata 直接决定，不走这份合并结果。
	result := make(map[string]any, len(base)+len(overlay))
	maps.Copy(result, base)
	// [SG2:template.node-metadata-overrides] 两个 map 浅合并，overlay 是节点 YAML 的 metadata，后拷贝，同名键一律以节点声明为准。
	// 用户或上游传进来的同名 context（比如 model_tier）会被节点盖掉，节点选模型读的也是合并后的 metadata；查「这个节点为什么换了模型」要回到模板 YAML。
	maps.Copy(result, overlay)
	return result
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}

func cloneStringMapTruncated(in map[string]string, maxChars int) map[string]string {
	if len(in) == 0 {
		return map[string]string{}
	}
	if maxChars <= 0 {
		return cloneStringMap(in)
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = truncateText(v, maxChars)
	}
	return out
}

func truncateText(s string, maxChars int) string {
	if maxChars <= 0 || len(s) <= maxChars {
		return s
	}
	return s[:maxChars] + "\n...[TRUNCATED]"
}

func loadPatternThresholds(context map[string]any) map[patterns.PatternType]int {
	thresholds := patterns.DegradationThresholds()
	if context == nil {
		return thresholds
	}

	raw, ok := context["pattern_degradation_thresholds"]
	if !ok {
		return thresholds
	}

	data, ok := raw.(map[string]any)
	if !ok {
		return thresholds
	}

	for key, value := range data {
		pt := patterns.PatternType(strings.TrimSpace(key))
		if pt == "" {
			continue
		}
		if _, exists := thresholds[pt]; !exists {
			continue
		}
		if iv, ok := toInt(value); ok && iv >= 0 {
			thresholds[pt] = iv
		}
	}
	return thresholds
}

func toInt(v any) (int, bool) {
	switch val := v.(type) {
	case int:
		return val, true
	case int64:
		return int(val), true
	case float64:
		return int(val), true
	case string:
		if val == "" {
			return 0, false
		}
		if n, err := strconv.Atoi(strings.TrimSpace(val)); err == nil {
			return n, true
		}
	}
	return 0, false
}

func parseHybridTasks(metadata map[string]any) ([]execution.HybridTask, error) {
	if metadata == nil {
		return nil, nil
	}
	raw, ok := metadata["tasks"]
	if !ok || raw == nil {
		return nil, nil
	}
	list, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("metadata.tasks must be an array")
	}
	tasks := make([]execution.HybridTask, 0, len(list))
	for i, item := range list {
		entry, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("metadata.tasks[%d] must be an object", i)
		}
		id := stringValue(entry["id"])
		if id == "" {
			return nil, fmt.Errorf("metadata.tasks[%d].id is required", i)
		}
		description := firstNonEmptyString(entry["description"], entry["query"], entry["prompt"])
		tasks = append(tasks, execution.HybridTask{
			ID:             id,
			Description:    description,
			SuggestedTools: stringSlice(preferValue(entry["tools"], entry["tools_allowlist"])),
			ToolParameters: mapStringInterface(entry["tool_parameters"]),
			PersonaID:      stringValue(entry["persona_id"]),
			Role:           stringValue(entry["role"]),
			Dependencies:   stringSlice(entry["depends_on"]),
		})
	}
	return tasks, nil
}

func firstNonEmptyString(values ...any) string {
	for _, v := range values {
		if s := stringValue(v); s != "" {
			return s
		}
	}
	return ""
}

func preferValue(primary, fallback any) any {
	if primary != nil {
		return primary
	}
	return fallback
}

// idSanitizer replaces non-alphanumeric characters (except underscore/hyphen) with underscore
// idSanitizer 把非字母数字字符（下划线与连字符除外）替换为下划线
var idSanitizer = regexp.MustCompile(`[^a-zA-Z0-9_-]`)

func sanitizeID(s string) string {
	return idSanitizer.ReplaceAllString(strings.ToLower(s), "_")
}

func stringValue(v any) string {
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func contextKeys(ctx map[string]any) []string {
	keys := make([]string, 0, len(ctx))
	for k := range ctx {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func stringSlice(v any) []string {
	if v == nil {
		return nil
	}
	switch raw := v.(type) {
	case []string:
		out := make([]string, len(raw))
		for i, s := range raw {
			out[i] = strings.TrimSpace(s)
		}
		return out
	case []any:
		out := make([]string, 0, len(raw))
		for _, item := range raw {
			if s := stringValue(item); s != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		if s := stringValue(v); s != "" {
			return []string{s}
		}
	}
	return nil
}

func mapStringInterface(v any) map[string]any {
	if v == nil {
		return nil
	}
	if m, ok := v.(map[string]any); ok {
		clone := make(map[string]any, len(m))
		maps.Copy(clone, m)
		return clone
	}
	return nil
}

func boolValue(v any) bool {
	if b, ok := metadataBool(v); ok {
		return b
	}
	return false
}

func metadataBool(v any) (bool, bool) {
	switch val := v.(type) {
	case bool:
		return val, true
	case string:
		trimmed := strings.TrimSpace(strings.ToLower(val))
		if trimmed == "" {
			return false, false
		}
		if trimmed == "true" || trimmed == "1" || trimmed == "yes" {
			return true, true
		}
		if trimmed == "false" || trimmed == "0" || trimmed == "no" {
			return false, true
		}
	}
	return false, false
}

func aggregateDependencyOutputs(rt *templateRuntime, node templates.ExecutableNode) string {
	if len(node.DependsOn) == 0 {
		return ""
	}
	var builder strings.Builder
	for _, dep := range node.DependsOn {
		if dep == "" {
			continue
		}
		if res, ok := rt.NodeResults[dep]; ok {
			if builder.Len() > 0 {
				builder.WriteString("\n\n")
			}
			builder.WriteString("[")
			builder.WriteString(dep)
			builder.WriteString("]\n")
			builder.WriteString(res.Result)
		}
	}
	return builder.String()
}

func summariseHybridResult(rt *templateRuntime, node templates.ExecutableNode, result *execution.HybridResult) (string, map[string]any) {
	if result == nil {
		return "", map[string]any{"type": "dag", "mode": "hybrid"}
	}
	ids := make([]string, 0, len(result.Results))
	for id := range result.Results {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var builder strings.Builder
	for _, id := range ids {
		r := result.Results[id]
		if builder.Len() > 0 {
			builder.WriteString("\n\n")
		}
		builder.WriteString("[")
		builder.WriteString(id)
		builder.WriteString("]\n")
		builder.WriteString(r.Response)
		rt.AgentResults = append(rt.AgentResults, r)
	}
	meta := make(map[string]any, len(result.Metadata)+4)
	maps.Copy(meta, result.Metadata)
	meta["type"] = "dag"
	meta["mode"] = "hybrid"
	meta["tasks"] = ids
	if len(node.DependsOn) > 0 {
		meta["dependencies"] = append([]string(nil), node.DependsOn...)
	}
	return builder.String(), meta
}

func updateTemplateSession(ctx workflow.Context, task TaskInput, plan *templates.ExecutablePlan, result string, tokens int, agentResults []activities.AgentExecutionResult) error {
	// Create activity context with proper timeout
	// 创建带合适超时的 activity context
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	})

	usages := make([]activities.AgentUsage, 0, len(agentResults))
	for _, ar := range agentResults {
		usages = append(usages, activities.AgentUsage{
			Model:        ar.ModelUsed,
			Tokens:       ar.TokensUsed,
			InputTokens:  ar.InputTokens,
			OutputTokens: ar.OutputTokens,
		})
	}

	var updateRes activities.SessionUpdateResult
	if err := workflow.ExecuteActivity(activityCtx, constants.UpdateSessionResultActivity, activities.SessionUpdateInput{
		SessionID:  task.SessionID,
		Result:     result,
		TokensUsed: tokens,
		AgentsUsed: len(agentResults),
		AgentUsage: usages,
	}).Get(ctx, &updateRes); err != nil {
		return err
	}

	recordTemplateToVectorStore(ctx, task, plan, result)
	return nil
}

func recordTemplateToVectorStore(ctx workflow.Context, task TaskInput, plan *templates.ExecutablePlan, answer string) {
	// Await result to prevent race condition
	// 等待结果，避免竞态
	activityOpts := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	metadata := map[string]any{
		"workflow":          "template_v1",
		"template_name":     plan.TemplateName,
		"template_version":  plan.TemplateVersion,
		"template_checksum": plan.Checksum,
		"tenant_id":         task.TenantID,
	}
	_ = workflow.ExecuteActivity(ctx,
		activities.RecordQuery,
		activities.RecordQueryInput{
			SessionID: task.SessionID,
			UserID:    task.UserID,
			TenantID:  task.TenantID,
			Query:     task.Query,
			Answer:    answer,
			Model:     determineModelTierForTemplate(plan.Defaults.ModelTier, nil),
			Metadata:  metadata,
			RedactPII: true,
		}).Get(ctx, nil)
}
