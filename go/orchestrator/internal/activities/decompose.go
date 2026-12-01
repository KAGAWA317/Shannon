/*
[CH10][导读] 这是 Go 侧唯一的规划出口：一个薄 activity，把 query 与 context 打包 POST 给 Python，回来的是整份计划。
 1. 角色：OrchestratorWorkflow 与 DAGWorkflow 都只通过 DecomposeTaskActivity 这一个名字拿到计划；本文件不做任何切分判断，复杂度、子任务、依赖、并发全在 Python 侧由模型产出。
 2. 必看：只有 DecomposeTask 一个函数——组请求体、按环境变量取超时、解码响应并记指标；没有分支判断，重试策略在 activity 选项里而不在这里。
 3. 可跳过：文件末尾被整段注释掉的 persona 分配代码块（紧跟在 return 之前），persona 至今没有实现。
 4. 上下游：上游是 workflows 层的 ExecuteActivity；下游是 Python 的 /agent/decompose；同一份结构体随后被 strategies/dag.go 当作 PreplannedDecomposition 复用，不再二次规划。
*/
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
/*
[CH14][导读] 图的源头在这个薄活动：它把查询与上下文打成一次 HTTP 请求，拿回一整份计划，自己不做任何拆分判断。
 1. 角色：Go 侧唯一的规划出口，路由层与 DAG 都通过同一个活动名拿到计划；子任务数、依赖、并发上限全部由 Python 侧的模型产出。
 2. 必看：请求体三个字段的拼装、超时的环境变量兜底、以及解码后直接返回——中间没有结构校验。
 3. 可跳过：被整段注释掉的 persona 分配代码，它从未执行。
 4. 上下游：上游是工作流层的活动调用，下游是 Python 服务的分解端点；返回的结构体随后被当成预设计划复用，不再二次规划。
*/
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
/*
[CH10][★核心] 规划期的全部输入只有三样：query、context、工具名列表——而工具名列表这一路断在字段名上，怎么传都到不了 Python。
 1. 机制：Go 组请求体时写的是 "tools"，而 Python 的 AgentQuery 只声明了 allowed_tools、没有 alias，Pydantic 默认丢弃多余键；端点里 query.allowed_tools 因此恒为空，一律走「从 registry 自己挑非 dangerous 工具」的分支。四个调用点传 nil 还是空切片都无关紧要。
 2. 字段变形：Go 的 Context map 原样进 JSON，其中 history 已被拼成一个长字符串、current_date 已被 workflow.Now 填好；Python 只把它们当提示词素材，不会回流到计划字段里。
 3. 状态落点：这个 activity 不写任何存储。计划返回后由 workflow 层挂到 input 上，随子 workflow 的输入事件进 Event History；进程重启后靠重放拿回同一份计划，不会重新问模型。
 4. 代价：编排层对「计划长什么样」没有说话权，结构校验只在 Python 的 Pydantic 里做一次，Go 拿到的是一份没有二次校验的结构体。
*/
func (a *Activities) DecomposeTask(ctx context.Context, in DecompositionInput) (DecompositionResult, error) {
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
	/*
		[CH10][!坑点] 客户端超时写死 30 秒，而服务端那次 LLM 调用没有任何超时——超时断的是连接，不是生成。
		 1. 触发条件：query 长、history 大、或 SMALL 档被换成大模型时，一次规划超过 30 秒很常见；此时 client.Do 返回 timeout，activity 记一次失败并按 3 次上限重试。
		 2. 静默后果：Python 那边的生成不会因为连接断开而停止，token 照常计费；重试会把同一份 prompt 再发一次，同一份计划可能被计费两三次，日志里只留下一行 failed to call LLM decomposition service。
		 3. 正常做法：客户端超时应大于服务端 P99，并把 deadline 通过 context 传下去让服务端主动放弃生成；重试只该针对幂等且快速失败的错误。
		 4. 现状：compose 把 DECOMPOSE_TIMEOUT_SECONDS 设成 90 覆盖了这里的 30，说明线上踩过；但服务端仍然没有超时，连接断了照样空转计费。
	*/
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

	/*
		[CH14][→下一站] 请求体里带的是查询、上下文与工具名，回包是一份与 Go 结构体字段对齐的 JSON；这一跳是整条链上唯一的非 Temporal 边界。
		 1. 注意：回包没有 schema 约束，子任务、执行策略、并发上限全由模型自由填写，Go 侧只做解码。
		 2. 下一站：python/llm-service/llm_service/api/agent.py :: decompose_task | 跨边界字段变化：查询与上下文原样进提示词，回包里的子任务、执行策略、并发上限全部由模型自由填写，没有 schema 约束。
	*/
	resp, err := client.Do(req)
	if err != nil {
		ometrics.DecompositionErrors.Inc()
		return DecompositionResult{}, fmt.Errorf("failed to call LLM decomposition service: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		ometrics.DecompositionErrors.Inc()
		return DecompositionResult{}, fmt.Errorf("LLM decomposition service returned status %d", resp.StatusCode)
	}

	/*
		[CH14][★核心] 计划的形状在这里被原样接收：解码成功就返回，Go 侧不检查子任务标识是否唯一、依赖是否指向存在的任务、并发上限是否合理。
		 1. 机制：只有三个失败出口——请求发不出去、状态码不在成功区间、JSON 解不开；字段语义一律不校验。
		 2. 后果：模型写出一个依赖了不存在标识的计划，会顺利通过这一层，也会通过后面的环检测（环检测跳过未知依赖），最终在等待依赖时白等满超时。
		 3. 为什么这样切：规划被当作建议而非合约，校验成本推给了消费侧；而消费侧只做了环检测这一件事。
		 4. 状态：这个活动不写任何存储；计划返回后挂在工作流输入上，随子工作流输入事件进历史，重启后靠重放取回同一份。
	*/
	var out DecompositionResult
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		ometrics.DecompositionErrors.Inc()
		return DecompositionResult{}, fmt.Errorf("failed to decode decomposition response: %w", err)
	}

	/*
		[CH10][跳过] 此处到 return 之前的整段注释代码为 persona 分配的非主线逻辑：它不会执行，也不影响理解主链，阅读时直接跳过。
		 1. 它想做的事：按子任务描述与复杂度挑一个 persona 写进 SuggestedPersona；注释说等 personas 包完成再启用，而全仓没有这个包。
		 2. 结论：Subtask 结构体里虽然有 SuggestedPersona 字段，本 activity 从不给它赋值，dag.go 传给执行层的 PersonaID 因此永远是空串。
	*/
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
	/*
		[CH10][→下一站] 计划从这里跨进程出去，HTTP 是这条链上唯一的非 Temporal 边界。
		 1. 下一站：python/llm-service/llm_service/api/agent.py :: decompose_task | 跨边界字段变化：DecompositionInput{Query,Context,AvailableTools} -> HTTP JSON {query, context, tools, mode}，回包 DecompositionResponse 的 JSON 字段名与 Go 的 DecompositionResult tag 一一对应。
		 2. 注意：Python 侧多出来的字段（token_estimates、confidence、fallback_strategy）在 Go 侧有定义，但下游没有消费者，属于「传了但没人读」的一类。
	*/
	return out, nil
}
