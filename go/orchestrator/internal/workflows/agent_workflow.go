package workflows

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// AgentWorkflowInput is the input for AgentWorkflow
// AgentWorkflowInput 是 AgentWorkflow 的 input。
type AgentWorkflowInput struct {
	AgentID  string         `json:"agent_id"`
	Input    map[string]any `json:"input"`
	UserID   string         `json:"user_id"`
	TenantID string         `json:"tenant_id"`
	// Optional: stream output events
	// 可选：流式输出事件。
	Stream bool `json:"stream,omitempty"`
	// ParentWorkflowID is used for unified event streaming when running as child workflow.
	// ParentWorkflowID 用于作为 child workflow 运行时的统一事件流。
	// If set, events are emitted to the parent's workflow ID instead of this workflow's ID.
	// 设置后，事件会发往父 workflow 的 ID，而不是本 workflow 的 ID。
	ParentWorkflowID string `json:"parent_workflow_id,omitempty"`
}

// AgentWorkflowOutput is the output from AgentWorkflow
// AgentWorkflowOutput 是 AgentWorkflow 的 output。
type AgentWorkflowOutput struct {
	Success       bool    `json:"success"`
	Output        any     `json:"output"`
	Error         string  `json:"error,omitempty"`
	AgentID       string  `json:"agent_id"`
	ToolName      string  `json:"tool_name"`
	ExecutionTime int     `json:"execution_time_ms"`
	CostUSD       float64 `json:"cost_usd"`
	TokensUsed    int     `json:"tokens_used,omitempty"`
}

// AgentWorkflow executes a single agent deterministically
// AgentWorkflow 以确定性方式执行单个 agent，
// It wraps a tool call in a Temporal workflow for consistency and observability
// 把 tool 调用包在 Temporal workflow 中，以获得一致性与可观测性。
/*
[CH32][导读] 这个文件是「一个 agent 的一次执行」的完整外壳，五百多行里真正干活的只有一次 Activity 调用。
 1. 必看主干：AgentWorkflow 本体（发事件、调 Activity、收口）、ConvertAgentInputFromTask（入参白名单）、AgentWorkflowOutputToTaskResult（转回 TaskResult）。
 2. 可直接跳过：从 getSchemaProperties 到文件末尾的类型校验与 URL 规范化，纯工具函数；以及 ConvertAgentInputFromTask 里按 agent 名写的那一大段 query 映射分支。
 3. 上游是 orchestrator 的路由层，下游是 activities/agent.go 的 ExecuteAgent；本文件不循环、不选工具、不碰模型。
 4. 先建立边界感：循环在 react.go 或 Rust 侧，这一层只负责把一次执行变成一个可重放的步骤。
*/
func AgentWorkflow(ctx workflow.Context, input AgentWorkflowInput) (*AgentWorkflowOutput, error) {
	logger := workflow.GetLogger(ctx)

	// Use parent workflow ID for event streaming if this is a child workflow,
	// 作为 child workflow 时，事件流使用父 workflow ID，
	// otherwise use own workflow ID. This ensures events appear in parent's SSE stream.
	// 否则使用自己的 workflow ID。这样事件才会出现在父级的 SSE stream 中。
	/*
		[CH32][★核心] 事件流的归属由这里决定：有父 workflow 就用父的 ID，没有才用自己的。
		 1. 职责：agent 作为子 workflow 被拉起时，它产生的每一条 started / error / completed 事件都发往父任务那条流，用户在一个连接里就能看完整棵执行树。
		 2. 收益：流式输出跟着「用户在看哪个任务」走，而不是跟着「谁在执行」走，嵌套多深都不会出现几十条互不相干的流。
		 3. 状态：这个 ID 只是个局部变量，不落任何存储；重放时按输入重新算一遍，结果稳定。
		 4. 代价：父 ID 一旦传错，事件会安静地写进别人的流里，调用方从返回值看不出异常。
	*/
	workflowID := input.ParentWorkflowID
	if workflowID == "" {
		workflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
	}

	logger.Info("AgentWorkflow started",
		"agent_id", input.AgentID,
		"workflow_id", workflowID,
		"own_workflow_id", workflow.GetInfo(ctx).WorkflowExecution.ID,
	)

	// Set up activity options with appropriate timeout
	// 设置 activity 选项及合适的 timeout。
	// LP analyze agents need longer timeouts for full-page captures with OCR
	// LP analyze agent 需要更长的 timeout，以便做带 OCR 的整页截图。
	/*
		[CH32][!避坑] 超时按 agent 类型分档，而不是全仓一个值。
		 1. 平时容易这么写：所有 agent 共用一个五分钟，反正「大部分都够」。
		 2. 这里按 agent 名前缀判断，视觉分析类拿十分钟超时与五分钟心跳，其余保持五分钟。
		 3. 心跳单独设，是因为长任务只要还在报进度就不该被判死；只有连心跳都停了才会重试。
		 4. 避开的是「慢任务被误杀后重试三次、每次都在同一个地方被杀」这种最贵的失败。
	*/
	timeout := 5 * time.Minute
	heartbeat := 3 * time.Minute
	if strings.HasPrefix(input.AgentID, "lp-") {
		timeout = 10 * time.Minute
		heartbeat = 5 * time.Minute
		logger.Info("Using extended timeout for LP agent",
			"agent_id", input.AgentID,
			"start_to_close", timeout.String(),
			"heartbeat", heartbeat.String())
	}

	activityOpts := workflow.ActivityOptions{
		StartToCloseTimeout: timeout,
		HeartbeatTimeout:    heartbeat,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    time.Minute,
			MaximumAttempts:    3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOpts)

	// Emit activity context for progress events
	// 为进度事件准备 activity context。
	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	})

	// Emit workflow started event
	// 发出 workflow started 事件。
	_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflowID,
		EventType:  activities.StreamEventWorkflowStarted,
		AgentID:    input.AgentID,
		Message:    activities.MsgAgentStarted(input.AgentID),
		Timestamp:  workflow.Now(ctx),
		Payload: map[string]any{
			"agent_id": input.AgentID,
		},
	}).Get(ctx, nil)

	// Execute the agent activity
	// 执行 agent activity。
	/*
		[CH32][→下一站] 到这里入参已经齐了，剩下的全部工作交给一次 Activity。
		 下一站：go/orchestrator/internal/activities/agent.go :: ExecuteAgent | 跨边界字段变化：AgentWorkflowInput.Input（map，已过 schema 白名单）→ AgentExecutionInput.Query/Context，agent 名字退化成字符串，从此 Go 侧不再认识任何具体参数的含义。
	*/
	execInput := activities.ExecuteAgentInput{
		AgentID:    input.AgentID,
		Input:      input.Input,
		WorkflowID: workflowID,
		UserID:     input.UserID,
		TenantID:   input.TenantID,
	}

	var execOutput activities.ExecuteAgentOutput
	/*
		[CH32][★核心] 这一行是整个文件的分界线：左边是确定性的编排，右边是不确定的执行。
		 1. 职责：把「一个 agent 跑一次」压成一次 Activity 调用，重试策略是退避系数二、最多三次、单次最长五分钟。
		 2. 收益：workflow 里没有一行会碰网络、模型或文件，事件历史因此可以完整重放；真正的循环与工具调用全在 Activity 里面，崩了由 Temporal 重试。
		 3. 状态：循环的中间状态（第几轮、看过什么）不在这里，它在 Activity 那一侧，workflow 只拿到一个最终结果。
		 4. 重启后：Activity 若已成功，重放直接读历史里的结果；若在途中崩溃，按策略从头再跑一次，之前的轮次白费。
	*/
	err := workflow.ExecuteActivity(ctx, "ExecuteAgentActivity", execInput).Get(ctx, &execOutput)
	if err != nil {
		logger.Error("Agent execution activity failed", "error", err)

		// Emit error event
		// 发出错误事件。
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflowID,
			EventType:  activities.StreamEventErrorOccurred,
			AgentID:    input.AgentID,
			Message:    activities.MsgTaskFailed(err.Error()),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)

		return &AgentWorkflowOutput{
			Success: false,
			Error:   err.Error(),
			AgentID: input.AgentID,
		}, nil
	}

	// Handle agent execution failure (non-activity error)
	// 处理 agent 执行失败（非 activity 错误）。
	if !execOutput.Success {
		logger.Warn("Agent execution returned error", "error", execOutput.Error)

		// Emit error event
		// 发出错误事件。
		_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
			WorkflowID: workflowID,
			EventType:  activities.StreamEventErrorOccurred,
			AgentID:    input.AgentID,
			Message:    activities.MsgTaskFailed(execOutput.Error),
			Timestamp:  workflow.Now(ctx),
		}).Get(ctx, nil)

		return &AgentWorkflowOutput{
			Success:       false,
			Error:         execOutput.Error,
			AgentID:       execOutput.AgentID,
			ToolName:      execOutput.ToolName,
			ExecutionTime: execOutput.ExecutionTime,
		}, nil
	}

	// Emit completion event
	// 发出完成事件。
	_ = workflow.ExecuteActivity(emitCtx, "EmitTaskUpdate", activities.EmitTaskUpdateInput{
		WorkflowID: workflowID,
		EventType:  activities.StreamEventWorkflowCompleted,
		AgentID:    input.AgentID,
		Message:    activities.MsgAgentCompleted(input.AgentID),
		Timestamp:  workflow.Now(ctx),
		Payload: map[string]any{
			"agent_id":       input.AgentID,
			"tool_name":      execOutput.ToolName,
			"execution_time": execOutput.ExecutionTime,
			"cost_usd":       execOutput.CostUSD,
		},
	}).Get(ctx, nil)

	logger.Info("AgentWorkflow completed",
		"agent_id", input.AgentID,
		"tool_name", execOutput.ToolName,
		"execution_time_ms", execOutput.ExecutionTime,
		"cost_usd", execOutput.CostUSD,
	)

	return &AgentWorkflowOutput{
		Success:       true,
		Output:        execOutput.Output,
		AgentID:       execOutput.AgentID,
		ToolName:      execOutput.ToolName,
		ExecutionTime: execOutput.ExecutionTime,
		CostUSD:       execOutput.CostUSD,
		TokensUsed:    execOutput.TokensUsed,
	}, nil
}

// ConvertAgentInputFromTask converts TaskInput to AgentWorkflowInput
// ConvertAgentInputFromTask 把 TaskInput 转换为 AgentWorkflowInput，
// This is used when routing from the orchestrator
// 用于从 orchestrator 路由时。
func ConvertAgentInputFromTask(input TaskInput) (*AgentWorkflowInput, error) {
	if input.Context == nil {
		return nil, fmt.Errorf("context is required for agent workflow")
	}

	agentID, ok := input.Context["agent"].(string)
	if !ok || agentID == "" {
		return nil, fmt.Errorf("agent ID is required in context.agent")
	}

	// Load agent definition to get allowed fields from schema
	// 加载 agent 定义，取得 schema 允许的字段。
	agentDef, err := activities.GetAgentDefinition(agentID)
	if err != nil {
		return nil, fmt.Errorf("failed to load agent definition: %w", err)
	}

	// Build set of allowed fields and their schema definitions
	// 构建允许字段集合及其 schema 定义。
	schemaProperties := getSchemaProperties(agentDef.InputSchema)

	agentInput := make(map[string]any)

	// Merge agent_input from context with type validation.
	// 合并 context 中的 agent_input，并做类型校验。
	if ai, ok := input.Context["agent_input"].(map[string]any); ok && ai != nil {
		for k, v := range ai {
			// Only copy fields that are defined in the agent's schema
			// 只拷贝 agent schema 中定义的字段。
			/*
				[CH32][!避坑] 入参用白名单，只认 agent 自己 schema 里声明过的字段。
				 1. 平时容易这么写：把上游 context 整包拷给 agent，图省事，结果任何能写 context 的调用方都能塞进 schema 里没有的参数。
				 2. 这里先取 agent 定义的 properties，逐个键判断「声明过没有」，再校验类型，两道都过才拷贝。
				 3. 类型不符的字段是静默丢弃的，不报错——调用方传错类型时看到的是「参数没生效」，而不是一条明确的错误。
				 4. 避开的是参数面被上游悄悄放大：agent 的契约只有 schema 那一份。
			*/
			propSchema, allowed := schemaProperties[k]
			if !allowed {
				continue
			}
			// Validate type matches schema
			// 校验类型与 schema 匹配。
			if err := validateSchemaFieldType(k, v, propSchema); err == nil {
				agentInput[k] = v
			}
			// Silently skip fields with wrong type to prevent injection
			// 类型不符的字段静默跳过，防止注入。
		}
	}

	// Copy context fields to agent input, but ONLY if they are defined in the agent's schema
	// AND pass type validation. This prevents arbitrary field injection through context.
	// 只拷贝 agent schema 中定义且类型校验通过的字段，防止通过 context 注入任意字段。
	for field, propSchema := range schemaProperties {
		if v, ok := input.Context[field]; ok {
			if existing, exists := agentInput[field]; !exists || existing == nil {
				// Validate type before accepting
				// 接受前先校验类型。
				if err := validateSchemaFieldType(field, v, propSchema); err == nil {
					agentInput[field] = v
				}
			}
		}
	}

	// If query is provided, map it to the expected primary input for the agent.
	// 提供了 query 时，把它映射到 agent 期望的 primary input。
	// Always map query to primary input field if that field is not already set.
	// 只要该字段尚未设置，就总是把 query 映射到 primary input 字段。
	/*
		[CH32][跳过] 此处到 normalizeAgentInput 调用之前，是按 agent 名把 query 映射到主参数的一大段分支。
		 1. 十几个 case，每个只做「字段没填就把 query 塞进去」，没有跨层语义，读一眼知道有这回事即可。
		 2. 真正值得注意的是它的存在本身：agent 的主参数名不统一才需要这张表，这是契约不统一的补丁。
	*/
	if input.Query != "" {
		switch agentID {
		case "serp-ads":
			if v, ok := agentInput["keywords"]; !ok || v == nil {
				agentInput["keywords"] = input.Query
			}
		case "competitor-discover":
			if v, ok := agentInput["keywords"]; !ok || v == nil {
				agentInput["keywords"] = []string{input.Query}
			}
		case "ads-transparency":
			_, hasAdvertiserID := agentInput["advertiser_id"]
			_, hasDomain := agentInput["domain"]
			if !hasAdvertiserID && !hasDomain {
				agentInput["domain"] = input.Query
			}
		case "lp-visual-analyze":
			if v, ok := agentInput["url"]; !ok || v == nil {
				agentInput["url"] = input.Query
			}
		case "lp-batch-analyze":
			if v, ok := agentInput["urls"]; !ok || v == nil {
				agentInput["urls"] = []string{input.Query}
			}
		case "keyword-extract":
			if v, ok := agentInput["query"]; !ok || v == nil {
				agentInput["query"] = input.Query
			}
		case "browser-screenshot":
			if v, ok := agentInput["url"]; !ok || v == nil {
				agentInput["url"] = input.Query
			}
		// Financial agents
		// 金融类 agent
		case "sec-filings", "twitter-sentiment":
			if v, ok := agentInput["ticker"]; !ok || v == nil {
				agentInput["ticker"] = input.Query
			}
		case "alpaca-news":
			if v, ok := agentInput["symbols"]; !ok || v == nil {
				agentInput["symbols"] = input.Query
			}
		}
	}

	// Agent-specific defaults.
	// agent 专属默认值。
	switch agentID {
	case "competitor-discover":
		if v, ok := agentInput["country"]; !ok || v == nil {
			agentInput["country"] = "us"
		} else if s, ok := v.(string); ok && s == "" {
			agentInput["country"] = "us"
		}
	}

	// Normalize URLs/domains based on agent requirements.
	// This allows users to provide URLs in any format (with or without scheme).
	// 按 agent 需求规范化 URL/域名，允许用户以任意格式提供（带不带 scheme 均可）。
	normalizeAgentInput(agentID, agentInput)

	// Minimal required-field validation for agents that cannot infer parameters from query.
	// 对无法从 query 推断参数的 agent 做最小必填校验。
	switch agentID {
	case "serp-ads":
		kw, ok := agentInput["keywords"].(string)
		if !ok || kw == "" {
			return nil, fmt.Errorf("keywords is required for agent %s", agentID)
		}
	case "competitor-discover":
		if _, ok := agentInput["keywords"]; !ok {
			return nil, fmt.Errorf("keywords is required for agent %s", agentID)
		}
		country, ok := agentInput["country"].(string)
		if !ok || country == "" {
			return nil, fmt.Errorf("country is required for agent %s", agentID)
		}
	case "ad-creative-analyze":
		if v, ok := agentInput["ads"]; !ok || v == nil {
			return nil, fmt.Errorf("ads is required for agent %s (provide context.agent_input.ads)", agentID)
		}
	case "browser-screenshot":
		url, ok := agentInput["url"].(string)
		if !ok || url == "" {
			return nil, fmt.Errorf("url is required for agent %s", agentID)
		}
	case "keyword-extract":
		q, ok := agentInput["query"].(string)
		if !ok || q == "" {
			return nil, fmt.Errorf("query is required for agent %s", agentID)
		}
	case "sec-filings", "twitter-sentiment":
		ticker, ok := agentInput["ticker"].(string)
		if !ok || ticker == "" {
			return nil, fmt.Errorf("ticker is required for agent %s", agentID)
		}
	case "alpaca-news":
		symbols, ok := agentInput["symbols"].(string)
		if !ok || symbols == "" {
			return nil, fmt.Errorf("symbols is required for agent %s", agentID)
		}
	}

	return &AgentWorkflowInput{
		AgentID:          agentID,
		Input:            agentInput,
		UserID:           input.UserID,
		TenantID:         input.TenantID,
		ParentWorkflowID: input.ParentWorkflowID,
	}, nil
}

// AgentWorkflowOutputToTaskResult converts AgentWorkflowOutput to TaskResult
// AgentWorkflowOutputToTaskResult 把 AgentWorkflowOutput 转换为 TaskResult。
func AgentWorkflowOutputToTaskResult(output *AgentWorkflowOutput) TaskResult {
	if !output.Success {
		return TaskResult{
			Success:      false,
			ErrorMessage: output.Error,
		}
	}

	// Convert output to JSON string for result
	// 把 output 转为 JSON 字符串作为 result。
	var resultStr string
	if outputBytes, err := json.Marshal(output.Output); err == nil {
		resultStr = string(outputBytes)
	} else {
		resultStr = fmt.Sprintf("%v", output.Output)
	}

	return TaskResult{
		Success: true,
		Result:  resultStr,
		Metadata: map[string]any{
			"agent_id":       output.AgentID,
			"tool_name":      output.ToolName,
			"execution_time": output.ExecutionTime,
			"cost_usd":       output.CostUSD,
			"tokens_used":    output.TokensUsed,
		},
	}
}

// getSchemaProperties extracts property definitions from an InputSchema
// getSchemaProperties 从 InputSchema 中提取属性定义，
// Returns a map of field name -> property schema for type validation
// 返回 字段名 -> 属性 schema 的 map，用于类型校验。
func getSchemaProperties(schema map[string]any) map[string]map[string]any {
	result := make(map[string]map[string]any)
	if schema == nil {
		return result
	}

	properties, ok := schema["properties"].(map[string]any)
	if !ok {
		return result
	}

	for propName, propDef := range properties {
		if propSchema, ok := propDef.(map[string]any); ok {
			result[propName] = propSchema
		}
	}
	return result
}

// validateSchemaFieldType validates a value against its schema definition
// validateSchemaFieldType 按 schema 定义校验一个值，
// Returns nil if valid, error if type mismatch
// 合法返回 nil，类型不匹配返回 error。
func validateSchemaFieldType(fieldName string, value any, propSchema map[string]any) error {
	if value == nil {
		return nil // nil values are acceptable (will be caught by required check) 注：nil 值可以接受（会由必填校验兜住）
	}

	expectedType, ok := propSchema["type"].(string)
	if !ok {
		return nil // No type specified, allow any 注：未指定类型，任意类型均允许
	}

	actualType := reflect.TypeOf(value)
	valid := false

	switch expectedType {
	case "string":
		_, valid = value.(string)
	case "integer":
		switch v := value.(type) {
		case int, int32, int64:
			valid = true
		case float64:
			// JSON numbers come as float64, accept if whole number
			// JSON 数字会解析为 float64，是整数则接受。
			valid = v == float64(int64(v))
		}
	case "number":
		switch value.(type) {
		case int, int32, int64, float32, float64:
			valid = true
		}
	case "boolean":
		_, valid = value.(bool)
	case "array":
		valid = actualType != nil && actualType.Kind() == reflect.Slice
	case "object":
		_, valid = value.(map[string]any)
	default:
		valid = true // Unknown type, allow 注：未知类型，一律允许
	}

	if !valid {
		return fmt.Errorf("field %s: expected type %s, got %T", fieldName, expectedType, value)
	}
	return nil
}

// normalizeToFullURL ensures a URL has a scheme (https:// by default).
// normalizeToFullURL 确保 URL 带 scheme（默认 https://）。
// Used for tools that require full URLs (browser-screenshot, lp-analyze, lp-batch-analyze).
// 用于要求完整 URL 的 tool（browser-screenshot、lp-analyze、lp-batch-analyze）。
func normalizeToFullURL(input string) string {
	input = strings.TrimSpace(input)
	if input == "" {
		return input
	}
	lower := strings.ToLower(input)
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		return "https://" + input
	}
	return input
}

// normalizeToDomain extracts just the domain from a URL or domain string.
// normalizeToDomain 从 URL 或域名串中只提取域名，
// Used for tools that expect domain-only input (ads-transparency).
// 用于只接受域名输入的 tool（ads-transparency）。
func normalizeToDomain(input string) string {
	input = strings.TrimSpace(input)
	if input == "" {
		return input
	}
	// Remove scheme
	// 去掉 scheme
	input = strings.TrimPrefix(input, "https://")
	input = strings.TrimPrefix(input, "http://")
	// Remove www.
	// 去掉 www.
	input = strings.TrimPrefix(input, "www.")
	// Remove path (everything after first /)
	// 去掉 path（第一个 / 之后的内容）
	if idx := strings.Index(input, "/"); idx > 0 {
		input = input[:idx]
	}
	// Remove query string
	// 去掉 query string
	if idx := strings.Index(input, "?"); idx > 0 {
		input = input[:idx]
	}
	return input
}

// normalizeAgentInput applies URL/domain normalization based on agent type.
// normalizeAgentInput 按 agent 类型做 URL/域名规范化，
// This ensures users can provide URLs in any format and the backend handles it correctly.
// 确保用户可用任意格式提供 URL，由后端正确处理。
func normalizeAgentInput(agentID string, agentInput map[string]any) {
	switch agentID {
	// URL-required tools: ensure full URL with scheme
	// 需要 URL 的 tool：确保是带 scheme 的完整 URL
	case "browser-screenshot", "lp-visual-analyze":
		if url, ok := agentInput["url"].(string); ok && url != "" {
			agentInput["url"] = normalizeToFullURL(url)
		}

	case "lp-batch-analyze":
		if urls, ok := agentInput["urls"].([]any); ok {
			normalized := make([]any, len(urls))
			for i, u := range urls {
				if urlStr, ok := u.(string); ok {
					normalized[i] = normalizeToFullURL(urlStr)
				} else {
					normalized[i] = u
				}
			}
			agentInput["urls"] = normalized
		}
		// Also handle []string case
		// 同时处理 []string 的情况
		if urls, ok := agentInput["urls"].([]string); ok {
			normalized := make([]string, len(urls))
			for i, u := range urls {
				normalized[i] = normalizeToFullURL(u)
			}
			agentInput["urls"] = normalized
		}

	// Domain-only tools: strip scheme and path
	// 只接受域名的 tool：去掉 scheme 与 path
	case "ads-transparency":
		if domain, ok := agentInput["domain"].(string); ok && domain != "" {
			agentInput["domain"] = normalizeToDomain(domain)
		}
	}
}
