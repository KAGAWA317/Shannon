package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/interceptors"
	ometrics "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
)

// DecompositionInput is the input for DecomposeTask activity
// DecompositionInput 是 DecomposeTask activity 的入参
type DecompositionInput struct {
	Query          string         `json:"query"`
	Context        map[string]any `json:"context"`
	AvailableTools []string       `json:"available_tools"`
}

// DecompositionResult is the result from the Python LLM service
// DecompositionResult 是 Python LLM service 返回的结果
type DecompositionResult struct {
    Mode                 string    `json:"mode"`
    ComplexityScore      float64   `json:"complexity_score"`
    Subtasks             []Subtask `json:"subtasks"`
    TotalEstimatedTokens int       `json:"total_estimated_tokens"`
    // Extended planning schema (plan_schema_v2)
    // 扩展的规划 schema（plan_schema_v2）
    ExecutionStrategy string         `json:"execution_strategy"`
    AgentTypes        []string       `json:"agent_types"`
    ConcurrencyLimit  int            `json:"concurrency_limit"`
    TokenEstimates    map[string]int `json:"token_estimates"`
    // Cognitive routing fields for intelligent strategy selection
    // 认知路由字段，供智能选择执行策略使用。
    CognitiveStrategy string  `json:"cognitive_strategy"`
    Confidence        float64 `json:"confidence"`
    FallbackStrategy  string  `json:"fallback_strategy"`
    // Usage and provider/model metadata (optional)
    // 用量与 provider/model 元数据（可选）
    InputTokens         int     `json:"input_tokens"`
    OutputTokens        int     `json:"output_tokens"`
    TokensUsed          int     `json:"total_tokens"`
    CostUSD             float64 `json:"cost_usd"`
    CacheReadTokens     int     `json:"cache_read_tokens"`
    CacheCreationTokens int     `json:"cache_creation_tokens"`
    ModelUsed           string  `json:"model_used"`
    Provider            string  `json:"provider"`
}

// DecomposeTask calls the LLM service to decompose a task into subtasks
// DecomposeTask 调用 LLM service 把 task 分解为 subtasks。
func (a *Activities) DecomposeTask(ctx context.Context, in DecompositionInput) (DecompositionResult, error) {
	// [SG2:ch.decompose.001] 规划期的全部输入只有三样：query、context、工具名列表——而工具名列表这一路断在字段名上，怎么传都到不了 Python。
	// 机制：Go 组请求体时写的是 "tools"，而 Python 的 AgentQuery 只声明了 allowed_tools、没有 alias，Pydantic 默认丢弃多余键；端点里 query.allowed_tools 因此恒为空，一律走「从 registry 自己挑非 dangerous 工具」的分支。四个调用点传 nil 还是空切片都无关紧要。
	// 字段变形：Go 的 Context map 原样进 JSON，其中 history 已被拼成一个长字符串、current_date 已被 workflow.Now 填好；Python 只把它们当提示词素材，不会回流到计划字段里。
	base := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	url := fmt.Sprintf("%s/agent/decompose", base)

	body, _ := json.Marshal(map[string]any{
		"query":   in.Query,
		"context": in.Context,
		"tools":   in.AvailableTools, // Fixed: "tools" not "available_tools" 注：已修正为 "tools"，不是 "available_tools"
		"mode":    "standard",
	})

	// HTTP client with workflow interceptor to inject headers
	// In tests, this might not be in a Temporal context, so we handle it gracefully
	// Timeout configurable via DECOMPOSE_TIMEOUT_SECONDS (default: 30s)
	// 带 workflow interceptor 的 HTTP client，用于注入 headers；测试中可能不在 Temporal context 内，故做容错；
	// timeout 由 DECOMPOSE_TIMEOUT_SECONDS 配置（默认 30s）。
	// [SG2:ch.decompose.002] 客户端超时写死 30 秒，而服务端那次 LLM 调用没有任何超时——超时断的是连接，不是生成。
	// 触发条件：query 长、history 大、或 SMALL 档被换成大模型时，一次规划超过 30 秒很常见；此时 client.Do 返回 timeout，activity 记一次失败并按 3 次上限重试。
	// 静默后果：Python 那边的生成不会因为连接断开而停止，token 照常计费；重试会把同一份 prompt 再发一次，同一份计划可能被计费两三次，日志里只留下一行 failed to call LLM decomposition service。
	timeoutSec := 30
	if v := os.Getenv("DECOMPOSE_TIMEOUT_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			timeoutSec = n
		}
	}
	// Increased default timeout to 30s to accommodate complex system prompts and LLM planning
	// 默认 timeout 提高到 30s，以容纳复杂的 system prompt 与 LLM 规划耗时。
	client := &http.Client{
		Timeout:   time.Duration(timeoutSec) * time.Second,
		Transport: interceptors.NewWorkflowHTTPRoundTripper(nil),
	}

	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		ometrics.DecompositionErrors.Inc()
		return DecompositionResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		ometrics.DecompositionErrors.Inc()
		// [SG2:act2.decompose.retry-replans] 这个 error 就是「可以重试」的信号；重试几次由调用点的 ActivityOptions 决定，不在这个文件里。
		// 请求体只有 query、context、tools、mode 四个键，没有请求 ID：重试发出去的是同一份内容，服务端分不出这是第二次，于是重新规划一遍、再计一次费。
		// 两份计划还可能不一样（模型输出不稳定），而 workflow 只留最后成功的那份，前一次的 token 已经花掉了。
		return DecompositionResult{}, fmt.Errorf("failed to call LLM decomposition service: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		ometrics.DecompositionErrors.Inc()
		return DecompositionResult{}, fmt.Errorf("LLM decomposition service returned status %d", resp.StatusCode)
	}

	var out DecompositionResult
	// [SG2:ch.decompose.003] 计划的形状在这里被原样接收：解码成功就返回，Go 侧不检查子任务标识是否唯一、依赖是否指向存在的任务、并发上限是否合理。
	// 机制：只有三个失败出口——请求发不出去、状态码不在成功区间、JSON 解不开；字段语义一律不校验。
	// 后果：模型写出一个依赖了不存在标识的计划，会顺利通过这一层，也会通过后面的环检测（环检测跳过未知依赖），最终在等待依赖时白等满超时。
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		ometrics.DecompositionErrors.Inc()
		return DecompositionResult{}, fmt.Errorf("failed to decode decomposition response: %w", err)
	}

	// TODO: Assign personas to each subtask when personas package is complete
	// personas 包完成后为每个 subtask 分配 persona
	// logger := activity.GetLogger(ctx)
	// for i := range out.Subtasks {
	//     personaID := personas.SelectPersona(out.Subtasks[i].Description, out.ComplexityScore)
	//     out.Subtasks[i].SuggestedPersona = personaID
	//     logger.Debug("Assigned persona to subtask",
	//         "subtask_id", out.Subtasks[i].ID,
	//         "description", out.Subtasks[i].Description,
	//         "persona", personaID)
	// }

	ometrics.DecompositionLatency.Observe(time.Since(start).Seconds())
	return out, nil
}
