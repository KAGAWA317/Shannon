/*
[CH03][导读] Go 在工具链里的真实职责：搬运名字、补默认值、把参数塞进 context——它不认识任何具体工具。
 1. 角色：ExecuteAgent Activity。决定这次任务允许哪些工具（allowedByRole），把白名单送进 agent-core，并在需要时走 forced-tool 旁路。
 2. 前置：读过 supervisor 的 ActivityOptions；知道 proto 里 AvailableTools 是字符串数组。
 3. 读完应能回答：Go 有没有工具 schema？它怎么校验参数？为什么没有建议工具时反而给了 python_executor？
 4. 去向：看 1022-1050 的默认工具策略，再跳到 1411 的 gRPC 请求字段，最后到 Rust 看白名单在哪落地。
*/
/*
[CH07][导读] 这是整条链上唯一会静默改写用户上下文的地方：键会被丢、字符串会被截、类型会被过滤，而调用方拿不到任何错误。
 1. 角色：ExecuteAgent 在把 context 转成 proto 之前跑一遍清洗；它不校验业务语义，只保证「能序列化、不过长、不含危险类型」。
 2. 必看：validateContext（195）的键长与内部字段黑名单、sanitizeContextValue（255）的字符串截断与类型分派、递归里没有深度上限这件事。
 3. 可跳过：sanitizeToolCall 与 sanitizeToolParameters（327 起），它们清洗的是模型产出的工具调用，不是用户上下文。
 4. 上下游：上游是 patterns 传下来的 Context，下游是 structpb → Rust → Python 的 system 尾部追加段。
*/
package activities

// TODO: Add unit tests for:
//   - ExecuteAgentWithForcedTools (forced tool execution path)
//   - Body field mirroring to prompt_params (generic field mirroring logic)
//   - Error handling when /agent/query HTTP endpoint fails
//   - Session context injection and merging
// TODO：补充以下单元测试：
//   - ExecuteAgentWithForcedTools（强制 tool 执行路径）
//   - Body 字段镜像到 prompt_params（通用字段镜像逻辑）
//   - /agent/query HTTP 端点失败时的错误处理
//   - session context 的注入与合并

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/circuitbreaker"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/config"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/embeddings"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/interceptors"
	agentpb "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pb/agent"
	commonpb "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pb/common"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/policy"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/streaming"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/util"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/vectordb"
	"go.temporal.io/sdk/activity"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/structpb"
)

var (
	policyEngine   policy.Engine
	policyEngineMu sync.RWMutex // Protects policyEngine reads and writes 注：保护 policyEngine 的读写
)

// --- Minimal tool metadata cache (cost_per_use) ---
// --- 最小化的 tool metadata 缓存（cost_per_use）---
type toolCostCacheEntry struct {
	cost      float64
	expiresAt time.Time
}

var toolCostCache sync.Map // key: tool name -> toolCostCacheEntry 注：key：tool 名 -> toolCostCacheEntry

func getToolCostPerUse(ctx context.Context, baseURL, toolName string) float64 {
	// TTL from env (seconds), default 300s
	// TTL 取自环境变量（秒），默认 300s
	ttlSec := getenvInt("MCP_TOOL_COST_TTL_SECONDS", 300)
	if ttlSec <= 0 {
		ttlSec = 300
	}
	if v, ok := toolCostCache.Load(toolName); ok {
		if ent, ok2 := v.(toolCostCacheEntry); ok2 {
			if time.Now().Before(ent.expiresAt) {
				return ent.cost
			}
			toolCostCache.Delete(toolName)
		}
	}
	// Best-effort HTTP fetch with short timeout
	// 尽力而为的 HTTP 拉取，使用较短超时
	url := fmt.Sprintf("%s/tools/%s/metadata", baseURL, toolName)
	client := &http.Client{Timeout: 2 * time.Second, Transport: interceptors.NewWorkflowHTTPRoundTripper(nil)}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0
	}
	var m struct {
		CostPerUse float64 `json:"cost_per_use"`
	}
	if json.NewDecoder(resp.Body).Decode(&m) != nil {
		return 0
	}
	if m.CostPerUse <= 0 {
		return 0
	}
	ent := toolCostCacheEntry{cost: m.CostPerUse, expiresAt: time.Now().Add(time.Duration(ttlSec) * time.Second)}
	toolCostCache.Store(toolName, ent)
	return m.CostPerUse
}

// parseFlexibleFloat attempts to parse a value as float64 from various JSON types
// parseFlexibleFloat 尝试把各种 JSON 类型的值解析为 float64。
func parseFlexibleFloat(v any) (float64, bool) {
	switch val := v.(type) {
	case float64:
		return val, true
	case int:
		return float64(val), true
	case int64:
		return float64(val), true
	case string:
		if f, err := strconv.ParseFloat(val, 64); err == nil {
			return f, true
		}
	}
	return 0, false
}

// parseFlexibleInt attempts to parse a value as int from various JSON types
// parseFlexibleInt 尝试把各种 JSON 类型的值解析为 int。
func parseFlexibleInt(v any) (int, bool) {
	switch val := v.(type) {
	case float64:
		return int(val), true
	case int:
		return val, true
	case int64:
		return int(val), true
	case string:
		if i, err := strconv.Atoi(val); err == nil {
			return i, true
		}
	}
	return 0, false
}

// ensureSessionContext injects session_id and agent_id into context for session-aware tools.
// Handles edge cases: nil context, missing keys, nil values, empty strings, and non-string types.
// This is the single source of truth for session context injection - used by both
// executeAgentCore and ExecuteAgentWithForcedTools.
//
// SECURITY: session_id is ALWAYS overwritten from the authoritative metadata value.
// The context map originates from user-controlled request bodies; allowing a client-supplied
// session_id to survive would let an attacker reference another session's attachments.
// 为 session-aware tool 注入 session_id 与 agent_id，并处理 nil context、缺键、nil 值、空串、非字符串类型；
// 是 executeAgentCore 与 ExecuteAgentWithForcedTools 共用的唯一注入入口。
// 安全：session_id 始终用 metadata 中的权威值覆盖——context 来自用户可控的 request body，
// 若保留客户端传入的 session_id，攻击者就能引用其他 session 的附件。
func ensureSessionContext(ctx map[string]any, sessionID, agentID string) map[string]any {
	if ctx == nil {
		ctx = make(map[string]any)
	}

	// ALWAYS overwrite session_id from the authoritative metadata value.
	// User-controlled context must not be trusted for session identity.
	// 始终用 metadata 中的权威值覆盖 session_id。
	// 不能信任用户可控的 context 来决定 session 身份。
	if sessionID != "" {
		ctx["session_id"] = sessionID
	}

	// Inject agent_id if missing, nil, empty, or wrong type
	// agent_id 缺失、为 nil、为空或类型不对时注入
	if agentID != "" {
		needsInjection := false
		if existing, exists := ctx["agent_id"]; !exists {
			needsInjection = true
		} else if existing == nil {
			needsInjection = true
		} else if s, ok := existing.(string); !ok || strings.TrimSpace(s) == "" {
			needsInjection = true
		}
		if needsInjection {
			ctx["agent_id"] = agentID
		}
	}

	return ctx
}

// validateContext sanitizes user-provided context to prevent injection attacks
// validateContext 清洗用户提供的 context，防止注入攻击。
func validateContext(ctx map[string]any, logger *zap.Logger) map[string]any {
	if ctx == nil {
		return make(map[string]any)
	}

	// Blacklist of internal metadata fields that should never reach the LLM
	// 内部 metadata 字段黑名单：这些字段不应传给 LLM
	internalFields := map[string]bool{
		"budget_agent_max":       true,
		"budget_agent_remaining": true,
		"budget_agent_min":       true,
		"last_tokens_used":       true,
		"total_cost_usd":         true,
		"model_used":             true,
		"provider":               true,
		"total_tokens":           true,
		"input_tokens":           true,
		"output_tokens":          true,
		"prompt_tokens":          true,
		"completion_tokens":      true,
	}

	validated := make(map[string]any, len(ctx))

	for key, value := range ctx {
		if key == "" {
			continue
		}

		// Filter out internal metadata fields
		// 过滤掉内部 metadata 字段
		if internalFields[key] {
			logger.Debug("Filtering internal metadata field from context", zap.String("key", key))
			continue
		}

		/*
			[CH07][★核心] 键长上限是 100 字节，超了就整条丢弃——不是截短键名保留值，是连值一起扔。
			 1. 细节：判断用字节数，日志里却按字符截到 100 再打印；中文键 34 个字就到 100 字节，英文键能到 100 个字符，同一个限制对两种语言的实际宽度不同。
			 2. 后果：用户自定义的长键（比如把一整段 JSON 当键名）会让整条上下文消失，只在日志留一行 Skipping context key exceeding length；请求照常成功，模型只是少了一个输入。
			 3. 嵌套层还有一道：map 内部的键同样卡 100 字节，超了只跳过那一个键（277 行），父 map 保留，所以丢失是局部的、更难看出来的。
			 4. 对照：OpenAI 的 metadata 限制是键 64 字符、值 512 字符，超了返回 400；这里选择了不打断请求，代价是调用方永远不知道丢了什么。
		*/
		if len(key) > 100 {
			keyRunes := []rune(key)
			truncatedKey := key
			if len(keyRunes) > 100 {
				truncatedKey = string(keyRunes[:100])
			}
			logger.Warn("Skipping context key exceeding length", zap.String("key", truncatedKey))
			continue
		}

		// Validate and sanitize values while preserving arbitrary keys
		// 校验并清洗各 value，同时保留任意 key
		/*
			[CH07][!坑点] 这里用「返回空」同时表示两种事——值是 null、值不合法——于是两种都被删掉，调用方无法区分。
			 1. 触发条件：用户传一个显式的 null，或者传了不支持的类型；两条路径都返回空，243 行的判断把键从结果里剔除。
			 2. 静默后果：模型看到的 context 比用户发的少一个键，而删除只写 Debug 日志（生产通常不开）；排查「为什么模型没看到这个参数」时，网关、proto、Rust 三层都看不出问题。
			 3. 语义问题：null 在 JSON 里是有意义的值（显式清空），在这里被解释成「不要这个键」；下游拿到的是「未设置」而不是「设为空」。
			 4. 规避：把「丢弃」做成显式返回值并记进响应 metadata；或者保留 null，用 proto 的空值类型表达。
		*/
		if sanitizedValue := sanitizeContextValue(value, key, logger); sanitizedValue != nil {
			validated[key] = sanitizedValue
		} else {
			logger.Debug("Dropping context key due to unsupported value", zap.String("key", key))
		}
	}

	return validated
}

// sanitizeContextValue validates individual context values
// sanitizeContextValue 校验单个 context value。
func sanitizeContextValue(value any, key string, logger *zap.Logger) any {
	switch v := value.(type) {
	case nil:
		return nil
	case bool:
		return v
	case string:
		// Limit string length to prevent DoS (UTF-8 safe)
		// 限制字符串长度以防 DoS（UTF-8 安全）
		runes := []rune(v)
		/*
			[CH07][★核心] 字符串值超过 10000 个字符就从尾部截断，system_prompt 也在这条规则里——技能正文、用户粘贴的长文档、上游塞的摘要，一视同仁。
			 1. 计数单位：按字符不是按字节，所以中文一万字刚好在界内，英文一万字符也在界内；但一万个中文字大约是 15k token，对 8k 窗口的小档已经超了。
			 2. 后果：截断处没有任何标记，模型看到的是一句戛然而止的话；日志只有一行 Truncating oversized string value，带原长度，不在响应里。
			 3. 连锁：被截的如果是一段 JSON 或代码，下游解析会失败，而失败点离截断点很远，排查时很难联想到这一层。
			 4. 业界做法：Anthropic 的上下文由调用方自己拼，服务端不裁剪；OpenAI 超长直接报 context_length_exceeded。这里的做法是「帮你裁，但不告诉你」。
		*/
		if len(runes) > 10000 {
			logger.Warn("Truncating oversized string value", zap.String("key", key), zap.Int("original_length", len(runes)))
			return string(runes[:10000])
		}
		return v
	case int, int32, int64, float32, float64:
		return v
	case map[string]any:
		// Recursively validate nested maps
		// 递归校验嵌套 map
		sanitized := make(map[string]any)
		for k, nested := range v {
			if len(k) > 100 {
				logger.Warn("Skipping key with excessive length", zap.String("parent_key", key), zap.Int("key_length", len(k)))
				continue
			}
			if sanitizedNested := sanitizeContextValue(nested, k, logger); sanitizedNested != nil {
				sanitized[k] = sanitizedNested
			}
		}
		return sanitized
	case []any:
		return sanitizeSlice(v, key, logger)
	default:
		reflected := reflect.ValueOf(v)
		// Security: Filter out unsafe types that could cause panics or security issues
		// 安全：过滤掉可能引发 panic 或安全问题的类型
		switch reflected.Kind() {
		/*
			[CH07][!坑点] 类型过滤只挡通道、函数、裸指针三种，其它未知类型一律丢弃，而递归没有深度上限。
			 1. 触发条件：context 里出现时间对象、UUID、自定义结构体、字节切片——它们既不是基础类型也不是 map 或 slice，走到默认分支被判成结构体后返回空，键被删。
			 2. 静默后果：网关侧完全看不出来（JSON 解码只会产出 map、slice、字符串、数字、布尔、空值），但只要有一层 Go 代码往 context 里塞了结构体，它就会在这一步消失，只留一行 Warn。
			 3. 另一个缺口：递归对嵌套 map 与 slice 没有深度参数，全文件也搜不到 depth；一个十万层嵌套的 JSON 能把这层递归打爆栈，而 40 MB 的体积限制拦不住这种形状。
			 4. 规避：入口先做深度与节点数限制（比如 32 层、十万节点），未知类型显式报错而不是静默删键；或者只允许 JSON 原生类型并在网关侧校验。
		*/
		case reflect.Chan, reflect.Func, reflect.UnsafePointer:
			logger.Warn("Filtering unsafe type from context (security)",
				zap.String("key", key),
				zap.String("type", fmt.Sprintf("%T", v)),
				zap.String("kind", reflected.Kind().String()))
			return nil
		case reflect.Slice, reflect.Array:
			return sanitizeReflectedSlice(reflected, key, logger)
		case reflect.Map:
			return sanitizeReflectedMap(reflected, key, logger)
		default:
			logger.Warn("Filtering out unsupported context value type",
				zap.String("key", key),
				zap.String("type", fmt.Sprintf("%T", v)))
			return nil
		}
	}
}

// getContextKeys returns keys for logging purposes
// getContextKeys 返回用于日志的 key 列表。
func getContextKeys(ctx map[string]any) []string {
	if ctx == nil {
		return nil
	}
	keys := make([]string, 0, len(ctx))
	for k := range ctx {
		keys = append(keys, k)
	}
	return keys
}

// sanitizeToolCall validates and sanitizes tool call maps before protobuf conversion
// sanitizeToolCall 在转 protobuf 前校验并清洗 tool call map。
func sanitizeToolCall(call map[string]any, logger *zap.Logger) map[string]any {
	if call == nil {
		return nil
	}

	sanitized := make(map[string]any)

	// Validate required "tool" field
	// 校验必需的 "tool" 字段
	if tool, exists := call["tool"]; exists {
		if toolStr, ok := tool.(string); ok && toolStr != "" && len(toolStr) <= 100 {
			sanitized["tool"] = toolStr
		} else {
			logger.Warn("Invalid tool name in tool_call", zap.Any("tool", tool))
			return nil
		}
	} else {
		logger.Warn("Missing required 'tool' field in tool_call")
		return nil
	}

	// Validate "parameters" field if present
	// 若存在 "parameters" 字段则校验
	if params, exists := call["parameters"]; exists {
		if sanitizedParams := sanitizeToolParameters(params, logger); sanitizedParams != nil {
			sanitized["parameters"] = sanitizedParams
		} else {
			logger.Warn("Failed to sanitize tool parameters")
			// Still proceed with empty parameters rather than failing entirely
			// 仍以空 parameters 继续，而不是整体失败
			sanitized["parameters"] = make(map[string]any)
		}
	} else {
		sanitized["parameters"] = make(map[string]any)
	}

	return sanitized
}

// sanitizeToolParameters validates tool parameters recursively
// sanitizeToolParameters 递归校验 tool parameters。
func sanitizeToolParameters(params any, logger *zap.Logger) any {
	switch p := params.(type) {
	case nil:
		return nil
	case bool, string, int, int32, int64, float32, float64:
		return p
	case map[string]any:
		if len(p) > 20 {
			logger.Warn("Tool parameters map too large, truncating", zap.Int("size", len(p)))
			// Take first 20 items only
			// 只取前 20 项
			truncated := make(map[string]any)
			count := 0
			for k, v := range p {
				if count >= 20 {
					break
				}
				if len(k) > 100 {
					continue
				}
				if sanitizedValue := sanitizeToolParameters(v, logger); sanitizedValue != nil {
					truncated[k] = sanitizedValue
				}
				count++
			}
			return truncated
		}

		sanitized := make(map[string]any)
		for k, v := range p {
			if k == "" {
				continue
			}
			if len(k) > 100 {
				runes := []rune(k)
				truncated := k
				if len(runes) > 50 {
					truncated = string(runes[:50]) + "..."
				}
				logger.Warn("Tool parameter key too long, skipping", zap.String("key", truncated))
				continue
			}
			if sanitizedValue := sanitizeToolParameters(v, logger); sanitizedValue != nil {
				sanitized[k] = sanitizedValue
			}
		}
		return sanitized
	case []any:
		return sanitizeToolSlice(p, logger)
	default:
		reflected := reflect.ValueOf(p)
		switch reflected.Kind() {
		case reflect.Slice, reflect.Array:
			return sanitizeToolReflectedSlice(reflected, logger)
		case reflect.Map:
			return sanitizeToolReflectedMap(reflected, logger)
		default:
			logger.Warn("Unsupported tool parameter type", zap.String("type", fmt.Sprintf("%T", p)))
			return nil
		}
	}
}

func sanitizeSlice(values []any, key string, logger *zap.Logger) []any {
	if len(values) > 100 {
		logger.Warn("Truncating oversized array", zap.String("key", key), zap.Int("original_length", len(values)))
		values = values[:100]
	}
	sanitized := make([]any, 0, len(values))
	for idx, item := range values {
		if sanitizedItem := sanitizeContextValue(item, fmt.Sprintf("%s[%d]", key, idx), logger); sanitizedItem != nil {
			sanitized = append(sanitized, sanitizedItem)
		}
	}
	return sanitized
}

func sanitizeReflectedSlice(reflected reflect.Value, key string, logger *zap.Logger) []any {
	length := reflected.Len()
	if length > 100 {
		logger.Warn("Truncating oversized array", zap.String("key", key), zap.Int("original_length", length))
		length = 100
	}
	sanitized := make([]any, 0, length)
	for idx := 0; idx < length; idx++ {
		item := reflected.Index(idx).Interface()
		if sanitizedItem := sanitizeContextValue(item, fmt.Sprintf("%s[%d]", key, idx), logger); sanitizedItem != nil {
			sanitized = append(sanitized, sanitizedItem)
		}
	}
	return sanitized
}

func sanitizeReflectedMap(reflected reflect.Value, key string, logger *zap.Logger) map[string]any {
	if reflected.Type().Key().Kind() != reflect.String {
		logger.Warn("Skipping map with non-string keys", zap.String("key", key), zap.String("type", reflected.Type().String()))
		return nil
	}
	sanitized := make(map[string]any, reflected.Len())
	iter := reflected.MapRange()
	for iter.Next() {
		mapKey := iter.Key().String()
		if mapKey == "" {
			continue
		}
		if len(mapKey) > 100 {
			runes := []rune(mapKey)
			truncated := mapKey
			if len(runes) > 50 {
				truncated = string(runes[:50]) + "..."
			}
			logger.Warn("Map key too long, skipping", zap.String("parent_key", key), zap.String("key", truncated))
			continue
		}
		if sanitizedValue := sanitizeContextValue(iter.Value().Interface(), mapKey, logger); sanitizedValue != nil {
			sanitized[mapKey] = sanitizedValue
		}
	}
	return sanitized
}

func sanitizeToolSlice(values []any, logger *zap.Logger) []any {
	if len(values) > 50 {
		logger.Warn("Tool parameters array too large, truncating", zap.Int("size", len(values)))
		values = values[:50]
	}
	sanitized := make([]any, 0, len(values))
	for _, item := range values {
		if sanitizedItem := sanitizeToolParameters(item, logger); sanitizedItem != nil {
			sanitized = append(sanitized, sanitizedItem)
		}
	}
	return sanitized
}

func sanitizeToolReflectedSlice(reflected reflect.Value, logger *zap.Logger) []any {
	length := reflected.Len()
	if length > 50 {
		logger.Warn("Tool parameters array too large, truncating", zap.Int("size", length))
		length = 50
	}
	sanitized := make([]any, 0, length)
	for idx := 0; idx < length; idx++ {
		if sanitizedItem := sanitizeToolParameters(reflected.Index(idx).Interface(), logger); sanitizedItem != nil {
			sanitized = append(sanitized, sanitizedItem)
		}
	}
	return sanitized
}

func sanitizeToolReflectedMap(reflected reflect.Value, logger *zap.Logger) map[string]any {
	if reflected.Type().Key().Kind() != reflect.String {
		logger.Warn("Unsupported tool parameter map type", zap.String("type", reflected.Type().String()))
		return nil
	}
	sanitized := make(map[string]any, reflected.Len())
	iter := reflected.MapRange()
	for iter.Next() {
		k := iter.Key().String()
		if k == "" {
			continue
		}
		if len(k) > 100 {
			runes := []rune(k)
			truncated := k
			if len(runes) > 50 {
				truncated = string(runes[:50]) + "..."
			}
			logger.Warn("Tool parameter key too long, skipping", zap.String("key", truncated))
			continue
		}
		if sanitizedValue := sanitizeToolParameters(iter.Value().Interface(), logger); sanitizedValue != nil {
			sanitized[k] = sanitizedValue
		}
	}
	return sanitized
}

// InitializePolicyEngine initializes the global policy engine
// InitializePolicyEngine 初始化全局 policy engine。
func InitializePolicyEngine() error {
	config := policy.LoadConfig()
	logger := zap.L()

	engine, err := policy.NewOPAEngine(config, logger)
	if err != nil {
		return fmt.Errorf("failed to create policy engine: %w", err)
	}

	policyEngineMu.Lock()
	policyEngine = engine
	policyEngineMu.Unlock()

	logger.Info("Policy engine initialized",
		zap.Bool("enabled", engine.IsEnabled()),
		zap.String("mode", string(config.Mode)),
		zap.String("path", config.Path),
	)

	return nil
}

// InitializePolicyEngineFromConfig initializes the global policy engine from Shannon config
// InitializePolicyEngineFromConfig 从 Shannon 配置初始化全局 policy engine。
func InitializePolicyEngineFromConfig(shannonPolicyConfig any) error {
	config := policy.LoadConfigFromShannon(shannonPolicyConfig)
	logger := zap.L()

	engine, err := policy.NewOPAEngine(config, logger)
	if err != nil {
		return fmt.Errorf("failed to create policy engine: %w", err)
	}

	policyEngineMu.Lock()
	policyEngine = engine
	policyEngineMu.Unlock()

	logger.Info("Policy engine initialized from Shannon config",
		zap.Bool("enabled", engine.IsEnabled()),
		zap.String("mode", string(config.Mode)),
		zap.String("path", config.Path),
		zap.Bool("fail_closed", config.FailClosed),
		zap.String("environment", config.Environment),
	)

	return nil
}

// InitializePolicyEngineFromShannonConfig initializes from typed Shannon config
// InitializePolicyEngineFromShannonConfig 从类型化的 Shannon 配置初始化。
func InitializePolicyEngineFromShannonConfig(shannonPolicyConfig *config.PolicyConfig) error {
	// Convert Shannon config to map format that LoadConfigFromShannon expects
	// 把 Shannon 配置转换为 LoadConfigFromShannon 期望的 map 格式
	shannonPolicyMap := map[string]any{
		"enabled":     shannonPolicyConfig.Enabled,
		"mode":        shannonPolicyConfig.Mode,
		"path":        shannonPolicyConfig.Path,
		"fail_closed": shannonPolicyConfig.FailClosed,
		"environment": shannonPolicyConfig.Environment,
	}

	// Use LoadConfigFromShannon which properly merges environment variables
	// This ensures emergency kill-switch and canary settings from env vars work
	// 走 LoadConfigFromShannon，它会正确合并环境变量
	// 以保证环境变量中的紧急 kill-switch 与 canary 设置生效
	policyConfig := policy.LoadConfigFromShannon(shannonPolicyMap)

	logger := zap.L()

	engine, err := policy.NewOPAEngine(policyConfig, logger)
	if err != nil {
		return fmt.Errorf("failed to create policy engine: %w", err)
	}

	policyEngineMu.Lock()
	policyEngine = engine
	policyEngineMu.Unlock()

	logger.Info("Policy engine initialized from Shannon config",
		zap.Bool("enabled", engine.IsEnabled()),
		zap.String("mode", string(policyConfig.Mode)),
		zap.String("path", policyConfig.Path),
		zap.Bool("fail_closed", policyConfig.FailClosed),
		zap.String("environment", policyConfig.Environment),
	)

	return nil
}

// GetPolicyEngine returns the global policy engine instance
// GetPolicyEngine 返回全局 policy engine 实例。
func GetPolicyEngine() policy.Engine {
	policyEngineMu.RLock()
	defer policyEngineMu.RUnlock()
	return policyEngine
}

// evaluateAgentPolicy builds policy input and evaluates the agent execution request
// evaluateAgentPolicy 构造 policy 输入并评估 agent 执行请求。
func evaluateAgentPolicy(ctx context.Context, input AgentExecutionInput, logger *zap.Logger) (*policy.Decision, error) {
	// Get environment from active policy engine configuration for consistency
	// 从当前 policy engine 配置取 environment，保持一致
	environment := "dev"
	policyEngineMu.RLock()
	engine := policyEngine
	policyEngineMu.RUnlock()

	if engine != nil && engine.IsEnabled() {
		if env := engine.Environment(); env != "" {
			environment = env
		} else if v := os.Getenv("ENVIRONMENT"); v != "" {
			environment = v
		}
	} else if v := os.Getenv("ENVIRONMENT"); v != "" {
		environment = v
	}

	policyInput := &policy.PolicyInput{
		SessionID:   input.SessionID,
		AgentID:     input.AgentID,
		Query:       input.Query,
		Mode:        input.Mode,
		Context:     input.Context,
		Environment: environment, // Use policy config environment for consistency 注：使用 policy 配置中的 environment 以保持一致
		Timestamp:   time.Now(),
	}

	// Extract additional context if available
	// 若有则提取额外的 context

	// Use authenticated user_id (input.UserID) as primary source for policy.
	// Fall back to context["user_id"] only if input.UserID is empty (legacy paths).
	// policy 以已认证的 user_id（input.UserID）为首要来源。
	// 仅当 input.UserID 为空（legacy 路径）时才回退到 context["user_id"]。
	if input.UserID != "" {
		policyInput.UserID = input.UserID
	} else if userID, ok := input.Context["user_id"].(string); ok {
		policyInput.UserID = userID
	}

	// Extract complexity score if available
	// 若有则提取 complexity score
	if complexityScore, ok := input.Context["complexity_score"].(float64); ok {
		policyInput.ComplexityScore = complexityScore
	}

	// Extract token budget if available
	// 若有则提取 token budget
	if tokenBudget, ok := input.Context["token_budget"].(int); ok {
		policyInput.TokenBudget = tokenBudget
	}

	// Optional: Vector context enrichment with strict timeouts (protect policy latency)
	// 可选：带严格超时的向量 context 增强（保护 policy 延迟）
	if svc := embeddings.Get(); svc != nil {
		if vdb := vectordb.Get(); vdb != nil {
			// Budget total vector time aggressively
			// 严格控制向量环节的总耗时
			vecCtx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
			defer cancel()
			if emb, err := svc.GenerateEmbedding(vecCtx, input.Query, ""); err == nil {
				if sims, err := vdb.FindSimilarQueries(vecCtx, emb, 5); err == nil {
					// Convert to policy.SimilarQuery
					// 转换为 policy.SimilarQuery
					sq := make([]policy.SimilarQuery, 0, len(sims))
					var max float64
					for _, s := range sims {
						if s.Confidence > max {
							max = s.Confidence
						}
						sq = append(sq, policy.SimilarQuery{
							Query:      s.Query,
							Outcome:    s.Outcome,
							Confidence: s.Confidence,
							Timestamp:  s.Timestamp,
						})
					}
					policyInput.SimilarQueries = sq
					policyInput.ContextScore = max
				}
			}
		}
	}

	startTime := time.Now()
	decision, err := engine.Evaluate(ctx, policyInput)
	duration := time.Since(startTime)

	// Record performance metrics
	// 记录性能指标
	policy.RecordEvaluationDuration("agent_execution", duration.Seconds())

	if err != nil {
		policy.RecordError("evaluation_error", "agent_execution")
		return nil, err
	}

	logger.Debug("Policy evaluation completed",
		zap.Bool("allow", decision.Allow),
		zap.String("reason", decision.Reason),
		zap.Duration("duration", duration),
		zap.String("agent_id", input.AgentID),
	)

	return decision, nil
}

// isResearchContext reports whether context requests a research-style tool chain
// (force_research / research_strategy / research_mode)
// isResearchContext 判断 context 是否要求 research 风格的 tool 链（force_research / research_strategy / research_mode 任一为真）。
func isResearchContext(ctx map[string]any) bool {
	if ctx == nil {
		return false
	}
	// Use util.GetContextBool to handle both bool and string "true" (proto map<string,string> converts to string)
	// 用 util.GetContextBool 兼容 bool 与字符串 "true"（proto map<string,string> 会把值转成字符串）
	if util.GetContextBool(ctx, "force_research") {
		return true
	}
	if rs, ok := ctx["research_strategy"].(string); ok && strings.TrimSpace(rs) != "" {
		return true
	}
	rm, ok := ctx["research_mode"].(string)
	return ok && strings.TrimSpace(rm) != ""
}

// roleFromContext extracts the role from context, defaulting to generalist
// roleFromContext 取出 context 中的 role，缺省为 generalist。
func roleFromContext(ctx map[string]any) string {
	if v, ok := ctx["role"].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return "generalist"
}

// executeAgentCore contains the shared logic for executing an agent via gRPC
// This is used by both ExecuteAgent and ExecuteSimpleTask activities to avoid
// activities calling other activities directly
// 两条 activity（ExecuteAgent 与 ExecuteSimpleTask）共用的 gRPC 执行逻辑，避免 activity 之间直接互调。
/*
[CH01][导读] Go 侧最后一个还懂业务语义的地方，再往外就只剩裸 gRPC 与字符串列表。
 1. 角色：把 AgentExecutionInput 变成 ExecuteTaskRequest——推导工具白名单、过策略引擎、填 proto、再把响应翻译回 AgentExecutionResult。
 2. 必看：策略门（deny 的返回形态）、allowedByRole 的三条分支、AgentConfig 组装、streaming/unary 双通道。
 3. 可跳过：personas 死代码、prompt_params 兼容镜像、humanizeToolCall 与截断辅助函数。
 4. 上下游：上游是 patterns/react.go 的 REASON/ACT；下游是 rust agent-core 的 gRPC 服务。
*/
func executeAgentCore(ctx context.Context, input AgentExecutionInput, logger *zap.Logger) (AgentExecutionResult, error) {
	// Ensure we have a valid logger
	// 确保 logger 可用
	if logger == nil {
		logger, _ = zap.NewProduction()
	}

	// Best-effort role extraction for observability
	// 尽力提取 role，用于可观测性
	role := roleFromContext(input.Context)

	// Apply persona settings if specified
	// 若指定了 persona 则应用其设置
	if input.PersonaID != "" {
		// TODO: Re-enable when personas package is complete
		// TODO：personas 包完成后重新启用
		// persona, err := personas.GetPersona(input.PersonaID)
		type Persona struct {
			SystemPrompt string
			Temperature  float64
			TokenBudget  string
			Tools        []string
		}
		var persona *Persona
		/*
			[CH01][跳过] 此处到该 if 块结束为未实现的 personas 分支：err 恒不为 nil，代码永远走不到，纯死代码，直接跳过。
		*/
		err := fmt.Errorf("personas package not yet implemented")
		if err != nil {
			logger.Warn("Failed to load persona, using defaults",
				zap.String("persona_id", input.PersonaID),
				zap.Error(err))
		} else {
			// Apply persona configuration
			// 应用 persona 配置
			if persona.SystemPrompt != "" {
				if input.Context == nil {
					input.Context = make(map[string]any)
				}
				input.Context["system_prompt"] = persona.SystemPrompt
			}

			// Override tools if persona specifies them, but intersect with available tools
			// 若 persona 指定了 tool 则覆盖，但与可用 tool 取交集
			if len(persona.Tools) > 0 {
				// Fetch available tools to intersect with persona tools
				// 拉取可用 tool，与 persona tool 取交集
				availableTools := fetchAvailableTools(ctx)
				intersectedTools := intersectTools(persona.Tools, availableTools)

				if len(intersectedTools) > 0 {
					input.SuggestedTools = intersectedTools
					logger.Debug("Intersected persona tools with available tools",
						zap.Strings("persona_tools", persona.Tools),
						zap.Strings("available_tools", availableTools),
						zap.Strings("intersected_tools", intersectedTools))
				} else {
					logger.Warn("No valid tools after intersection, using all available tools",
						zap.Strings("persona_tools", persona.Tools),
						zap.Strings("available_tools", availableTools))
					// Don't constrain if no tools match
					// 没有匹配的 tool 时不加限制
					input.SuggestedTools = nil
				}
			}

			// Apply temperature setting
			// 应用 temperature 设置
			if persona.Temperature > 0 {
				if input.Context == nil {
					input.Context = make(map[string]any)
				}
				input.Context["temperature"] = persona.Temperature
			}

			// Apply token budget
			// 应用 token budget
			// tokenBudget := personas.GetTokenBudgetValue(persona.TokenBudget)
			tokenBudget := 5000 // Default medium budget 注：默认中等额度
			if input.Context == nil {
				input.Context = make(map[string]any)
			}
			input.Context["max_tokens"] = tokenBudget

			logger.Info("Applied persona settings",
				zap.String("persona_id", input.PersonaID),
				zap.String("agent_id", input.AgentID),
				zap.Int("tools_count", len(persona.Tools)),
				zap.Float64("temperature", persona.Temperature),
				zap.Int("token_budget", tokenBudget))
		}
	}

	logger.Info("Executing agent via gRPC",
		zap.String("agent_id", input.AgentID),
		zap.String("query", input.Query),
		zap.String("persona_id", input.PersonaID),
		zap.Strings("suggested_tools_received", input.SuggestedTools),
		zap.Any("tool_parameters_received", input.ToolParameters),
	)

	// Emit human-readable "agent thinking" event
	// 发出可读的 "agent thinking" 事件
	emitAgentThinkingEvent(ctx, input)

	// Policy check - Phase 0.5: Basic enforcement at agent execution boundary
	// policy 检查 —— Phase 0.5：在 agent 执行边界做基础管控
	policyEngineMu.RLock()
	engine := policyEngine
	policyEngineMu.RUnlock()

	if engine != nil && engine.IsEnabled() {
		decision, err := evaluateAgentPolicy(ctx, input, logger)
		if err != nil {
			logger.Error("Policy evaluation failed", zap.Error(err))
			return AgentExecutionResult{
				AgentID: input.AgentID,
				Role:    role,
				Success: false,
				Error:   fmt.Sprintf("policy evaluation error: %v", err),
			}, fmt.Errorf("policy evaluation failed: %w", err)
		}

		/*
			[CH01][★核心] 策略拒绝时返回 Success=false 但 error=nil——这是刻意的语义选择，不是遗漏。
			 1. 动机：Activity 返回 error 会触发 Temporal 重试，而策略拒绝是确定性结论，重试一万次也一样被拒。
			 2. 后果：workflow 把这次调用当「这一轮没产出」，ReAct 记一条失败观测继续下一轮，直到轮次耗尽。
			 3. 代价：拒绝原因只剩 result.Error 里的一句话，没有结构化错误码，下游无法按原因分流（限流 vs 越权 vs 缺配额）。
		*/
		if !decision.Allow {
			// Check if we're in dry-run mode - if so, don't block execution
			// 检查是否处于 dry-run 模式：是则不阻断执行
			if engine != nil && engine.Mode() == policy.ModeDryRun {
				logger.Info("DRY-RUN: Policy would deny but allowing execution",
					zap.String("reason", decision.Reason),
					zap.String("agent_id", input.AgentID),
					zap.String("session_id", input.SessionID),
					zap.String("mode", "dry-run"),
				)

				// Record dry-run divergence metrics
				// 记录 dry-run 偏差指标
				policy.RecordEvaluation("dry_run_would_deny", "agent_execution", decision.Reason)

				// Continue execution despite policy denial
				// 即使 policy 拒绝也继续执行
			} else {
				// Enforce mode - actually block execution
				// enforce 模式：真正阻断执行
				logger.Warn("Agent execution denied by policy",
					zap.String("reason", decision.Reason),
					zap.String("agent_id", input.AgentID),
					zap.String("session_id", input.SessionID),
					zap.String("mode", "enforce"),
				)

				// Record enforcement metrics
				// 记录管控指标
				policy.RecordEvaluation("deny", "agent_execution", decision.Reason)

				return AgentExecutionResult{
					AgentID: input.AgentID,
					Role:    role,
					Success: false,
					Error:   fmt.Sprintf("denied by policy: %s", decision.Reason),
				}, nil // Don't return error to avoid workflow failure, just deny execution 注：不返回 error 以避免 workflow 失败，只拒绝本次执行
			}
		}

		// Record successful evaluation (allow or dry-run)
		// 记录评估成功（allow 或 dry-run）
		if decision.Allow {
			policy.RecordEvaluation("allow", "agent_execution", decision.Reason)
			logger.Debug("Agent execution allowed by policy",
				zap.String("reason", decision.Reason),
				zap.String("agent_id", input.AgentID),
			)
		}

		// Handle approval requirement (future phase)
		// 处理需人工审批的情况（后续阶段）
		if decision.RequireApproval {
			logger.Info("Policy requires approval for agent execution",
				zap.String("agent_id", input.AgentID),
				zap.String("reason", decision.Reason),
			)
			// TODO: Route to human intervention workflow
			// TODO：接入人工介入 workflow
		}
	}

	addr := os.Getenv("AGENT_CORE_ADDR")
	if addr == "" {
		addr = "agent-core:50051"
	}

	// Create gRPC connection wrapper with circuit breaker
	// 创建带 circuit breaker 的 gRPC 连接封装
	connWrapper := circuitbreaker.NewGRPCConnectionWrapper(addr, "agent-core", logger)

	dialCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	conn, err := connWrapper.DialContext(dialCtx,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(interceptors.WorkflowUnaryClientInterceptor()),
		grpc.WithChainStreamInterceptor(interceptors.WorkflowStreamClientInterceptor()),
	)
	if err != nil {
		return AgentExecutionResult{AgentID: input.AgentID, Role: role, Success: false, Error: fmt.Sprintf("dial agent-core: %v", err)}, err
	}
	defer conn.Close()

	client := agentpb.NewAgentServiceClient(conn)

	// Create gRPC call wrapper with circuit breaker
	// 创建带 circuit breaker 的 gRPC 调用封装
	grpcWrapper := circuitbreaker.NewGRPCWrapper("agent-core-call", "agent-core", logger)

	// Map string mode to enum
	// 把字符串 mode 映射为枚举
	var emode commonpb.ExecutionMode
	switch input.Mode {
	case "simple":
		emode = commonpb.ExecutionMode_EXECUTION_MODE_SIMPLE
	case "complex":
		emode = commonpb.ExecutionMode_EXECUTION_MODE_COMPLEX
	default:
		emode = commonpb.ExecutionMode_EXECUTION_MODE_STANDARD
	}

	// Build session context for agent if available
	// 若有则构造 agent 的 session context
	var sessionCtx *agentpb.SessionContext
	if input.SessionID != "" || len(input.History) > 0 {
		sessionCtx = &agentpb.SessionContext{
			SessionId: input.SessionID,
			History:   input.History,
			UserId:    input.UserID,
			// Context from input already includes merged session context
			// input 中的 context 已包含合并后的 session context
		}
	}

	// Use LLM-suggested tools if provided, otherwise default to python_executor.
	// This prevents hallucination where LLM writes <tool_call> as text without executing.
	// NOTE: This disables agent streaming (see useStreaming below) since tool calls can't stream.
	// Tradeoff: real tool execution > streaming UX.
	// Set DISABLE_DEFAULT_TOOLS=1 to restore the pre-fix behavior (no default tools, streaming enabled).
	// 优先使用 LLM 建议的 tool，否则默认 python_executor，避免 LLM 把 <tool_call> 当纯文本输出而不真正执行；
	// 代价是关闭 agent streaming（tool 调用无法走 streaming），取舍为真实 tool 执行优先于 streaming 体验。
	// DISABLE_DEFAULT_TOOLS=1 可恢复旧行为（不注入默认 tool、保留 streaming）。
	/*
		[CH01][!坑点] 同一个开关，代码默认关、compose 默认开，本地与生产是两个不同的系统。
		 1. 触发条件：不显式设置该变量时，代码默认 0 = 注入 python_executor；而 compose 里默认 1 = 不注入任何工具。
		 2. 静默后果：本地 REASON 能调 Python 执行器，生产不能；同一提示词在两边表现不同，本地复现不了线上的「只会说话不会做事」。
		 3. 业界做法：默认值只留一个真源（配置文件里写死并随代码评审），环境变量只做覆盖；启动时把 effective 配置整体打一条日志。
		 4. 规避：集成测试固定这些开关；把 effective 配置纳入 /healthz 或启动自检输出，让「跑的是哪套配置」可查。
	*/
	/*
		[CH03][!坑点] 一个环境变量决定默认给不给工具，并顺手决定能不能流式输出。
		 1. 触发条件：该变量默认 0，即默认注入 python_executor；设为 1 则允许集合为空。
		 2. 静默后果：翻转它不只改工具可用性，还让流式分支改变——有工具走非流式（为了拿 tool_cost_entries），无工具才走流式；运维只看到今天没有流式了。
		 3. 协议对比：OpenAI / Anthropic 的 tools 是请求级参数，由调用方每次显式给出，不存在进程级默认工具；这里把默认值放在环境变量里，等于让部署环境隐式参与 prompt 构造。
		 4. 规避：默认工具做成显式配置项并写进响应 metadata；把 streaming 与 tools 解耦，流式也透传 metadata。
	*/
	disableDefaultTools := getenvInt("DISABLE_DEFAULT_TOOLS", 0) > 0
	var allowedByRole []string
	if len(input.SuggestedTools) > 0 {
		// LLM has already suggested tools - use them directly
		// LLM 已给出建议 tool，直接使用
		allowedByRole = input.SuggestedTools
		logger.Info("Using LLM-suggested tools",
			zap.Strings("tools", allowedByRole),
			zap.String("agent_id", input.AgentID),
		)
	} else {
		if disableDefaultTools {
			// No tools suggested and default tools are disabled - keep empty to allow direct LLM response + streaming.
			// 无建议 tool 且默认 tool 已关闭：保持为空，让 LLM 直接回答并保留 streaming。
			allowedByRole = []string{}
			logger.Info("No tools suggested; default tools disabled via DISABLE_DEFAULT_TOOLS=1, using direct LLM response",
				zap.String("agent_id", input.AgentID),
			)
		} else {
			// No tools suggested - default to python_executor for computation support.
			// Note: Firecracker VM has no network; only pure computation works.
			// 无建议 tool：默认 python_executor 以支持计算。
			// 注意：Firecracker VM 无网络，只能做纯计算。
			/*
				[CH03][★核心] 没有建议工具被翻译成给一个 python_executor，这是全链路最隐蔽的能力授予。
				 1. 责任边界：Go 只决定名字集合，不检查该工具是否需要参数、是否危险；python_executor 的沙箱与网络限制全在 Python 与 Rust 侧。
				 2. 设计动机：注释写明是为了防止模型把 tool_call 当纯文本输出而不执行——用至少给一个工具来强制走 function calling 分支。
				 3. 副作用：只要该集合非空，流式输出就被强制关闭；于是没有建议工具的任务也失去流式，而调用方无从得知原因。
				 4. 状态落点：该变量是 Activity 内局部变量，随 Activity 结束消失；既没进 Event History，也没进响应 metadata，只有一行 final_tools 日志。
			*/
			allowedByRole = []string{"python_executor"}
			logger.Info("No tools suggested, defaulting to python_executor",
				zap.String("agent_id", input.AgentID),
			)
		}
	}

	// Universal guard: If any web_fetch tool is suggested but web_search is not, add web_search
	// web_fetch tools require URLs that typically come from web_search results
	// 通用兜底：若建议了任一 web_fetch tool 却没有 web_search，则补上 web_search
	// web_fetch 类 tool 需要 URL，而 URL 通常来自 web_search 结果
	hasWebFetch := false
	hasWebSearch := false
	for _, tool := range allowedByRole {
		if tool == "web_fetch" || tool == "web_subpage_fetch" || tool == "web_crawl" {
			hasWebFetch = true
		}
		if tool == "web_search" {
			hasWebSearch = true
		}
	}
	if hasWebFetch && !hasWebSearch {
		allowedByRole = append(allowedByRole, "web_search")
		logger.Info("Added web_search alongside web_fetch to enable URL discovery",
			zap.String("agent_id", input.AgentID),
		)
	}

	// Research mode guard: If web_search is suggested but no fetch tools, add web_fetch
	// This ensures DR policy can execute search→fetch chain even if decomposition only suggested search
	// research 模式兜底：若建议了 web_search 却没有 fetch tool，则补上 web_fetch
	// 以保证即使分解阶段只建议了 search，DR policy 也能执行 search→fetch 链路
	isResearchMode := isResearchContext(input.Context)
	if isResearchMode && hasWebSearch && !hasWebFetch {
		allowedByRole = append(allowedByRole, "web_fetch", "web_subpage_fetch")
		logger.Info("Research mode: Added web_fetch alongside web_search to enable search→fetch chain",
			zap.String("agent_id", input.AgentID),
			zap.Strings("final_tools", allowedByRole),
		)
	}

	// Pass tool parameters to context if provided and valid
	// 若提供了且有效，则把 tool parameters 传入 context
	if len(input.ToolParameters) > 0 {
		toolName, hasToolName := input.ToolParameters["tool"].(string)
		validParams := hasToolName && validateForcedToolParams(toolName, input.ToolParameters)

		// Only pass parameters if they're valid
		// 仅在参数有效时才传递
		if validParams {
			if input.Context == nil {
				input.Context = make(map[string]any)
			}
			input.Context["tool_parameters"] = input.ToolParameters

			// Mirror critical body fields into prompt_params as a resilience fallback
			// This helps Python OpenAPI tools reconstruct the body if arrays get lost upstream.
			// 把关键 body 字段镜像到 prompt_params 作为兜底
			// 帮助 Python OpenAPI tool 在上游丢失数组时重建 body。
			if bodyRaw, ok := input.ToolParameters["body"]; ok {
				if body, ok2 := bodyRaw.(map[string]any); ok2 {
					// Type assert prompt_params with error handling
					// 类型断言 prompt_params 并处理错误
					pp, ok := input.Context["prompt_params"].(map[string]any)
					if !ok {
						// prompt_params is missing or wrong type, create new map
						// prompt_params 缺失或类型不对，新建 map
						logger.Warn("prompt_params missing or invalid type, creating new map",
							zap.String("workflow_id", input.ParentWorkflowID))
						pp = make(map[string]any)
						input.Context["prompt_params"] = pp
					}

					// Safe field allowlist to prevent leaking sensitive data
					// Only mirror fields that are safe for vendor adapters
					// 安全字段白名单，防止泄露敏感数据
					// 只镜像对 vendor adapter 安全的字段
					safeFields := map[string]bool{
						"account_id":   true,
						"tenant_id":    true,
						"user_id":      true,
						"session_id":   true,
						"profile_id":   true,
						"workspace_id": true,
						"project_id":   true,
						"aid":          true, // Application ID 注：应用 ID
						"current_date": true,
						"role":         true,
						"limit":        true,
						"offset":       true,
						"page":         true,
						"page_size":    true,
						"sort":         true,
						"order":        true,
						"filter":       true,
					}

					// Mirror only safe fields from body into prompt_params when missing
					// This enables vendor adapters to access request body fields safely
					// 仅在缺失时把 body 中的安全字段镜像到 prompt_params
					// 使 vendor adapter 能安全访问 request body 字段
					for key, val := range body {
						// Skip fields containing sensitive keywords
						// 跳过含敏感关键词的字段
						keyLower := strings.ToLower(key)
						if strings.Contains(keyLower, "token") ||
							strings.Contains(keyLower, "secret") ||
							strings.Contains(keyLower, "password") ||
							strings.Contains(keyLower, "key") ||
							strings.Contains(keyLower, "credential") {
							continue
						}

						// Only mirror if field is in safe list or already exists
						// 仅在字段在白名单内或已存在时才镜像
						if safeFields[key] {
							if _, exists := pp[key]; !exists {
								pp[key] = val
							}
						}
					}
				}
			}
			logger.Info("Passing valid tool parameters to context",
				zap.String("tool", toolName),
				zap.String("agent_id", input.AgentID),
			)
		} else {
			logger.Info("Skipping invalid/incomplete tool parameters",
				zap.String("tool", toolName),
				zap.String("agent_id", input.AgentID),
				zap.Any("params", input.ToolParameters),
			)
		}
	}

	// Auto-populate tool_calls via /tools/select only if tools were suggested by decomposition
	// Respect the decomposition decision: if no tools suggested, don't override with tool selection
	// 仅当分解阶段建议了 tool 时，才通过 /tools/select 自动填充 tool_calls
	// 尊重分解阶段的决定：未建议 tool 时不改用 tool selection 覆盖
	var selectedToolCalls []map[string]any

	// Detect research-style contexts where we prefer LLM-native tool selection
	// 识别 research 风格 context：这类场景优先走 LLM 原生 tool 选择。
	isResearch := isResearchContext(input.Context)

	// If ANY role is specified, skip /tools/select and use LLM-native function calling.
	// Roles are designed for specialized agents with domain-specific system prompts and tools.
	// The role's specialized prompt understands its tools better than /tools/select's generic LLM.
	// This pattern scales automatically to any new role without code changes.
	// 只要指定了 role 就跳过 /tools/select，改用 LLM 原生 function calling：
	// role 自带领域 system prompt 与 tool 集，比通用选择器更懂自己的 tool；新增 role 无需改代码即可生效。
	disableToolSelectRole := false
	if input.Context != nil {
		if roleVal, ok := input.Context["role"]; ok {
			if roleStr, ok := roleVal.(string); ok && strings.TrimSpace(roleStr) != "" {
				disableToolSelectRole = true
				logger.Info("Role detected - skipping /tools/select (uses native function calling)",
					zap.String("role", roleStr),
					zap.String("agent_id", input.AgentID),
				)
			}
		}
	}

	// Skip tool selection if we already have tool_parameters from decomposition
	// 若已有分解阶段传来的 tool_parameters 则跳过 tool selection
	if !disableToolSelectRole && !isResearch && len(input.SuggestedTools) > 0 && len(allowedByRole) > 0 && len(input.ToolParameters) == 0 {
		if getenvInt("ENABLE_TOOL_SELECTION", 1) > 0 {
			// Only select tools if we have valid parameters or the tool doesn't require them
			// Skip tools that require parameters when none are provided to avoid execution errors
			// 只有在参数有效或该 tool 不需要参数时才选择
			// 未提供参数时跳过需要参数的 tool，避免执行报错
			toolsToSelect := allowedByRole
			if len(input.ToolParameters) == 0 {
				// Filter out tools that require parameters when none are provided
				// 未提供参数时过滤掉需要参数的 tool
				filtered := make([]string, 0, len(allowedByRole))
				for _, tool := range allowedByRole {
					// Skip tools that require specific parameters when none are provided
					// 未提供参数时跳过需要特定参数的 tool
					switch tool {
					case "calculator":
						// Calculator requires an expression parameter
						// calculator 需要 expression 参数
						logger.Info("Skipping calculator tool - no parameters provided",
							zap.String("agent_id", input.AgentID),
						)
						continue
					case "code_executor":
						// Code executor requires wasm_path or wasm_base64
						// code_executor 需要 wasm_path 或 wasm_base64
						logger.Info("Skipping code_executor tool - no parameters provided",
							zap.String("agent_id", input.AgentID),
						)
						continue
					case "python_executor":
						// Python executor requires code parameter
						// python_executor 需要 code 参数
						logger.Info("Skipping python_executor tool - no parameters provided",
							zap.String("agent_id", input.AgentID),
						)
						continue
						// web_search, web_fetch and file_read can work with minimal/inferred parameters
						// so we don't skip them
						// web_search、web_fetch 与 file_read 可用最少/推断的参数工作
						// 因此不跳过它们
					}
					filtered = append(filtered, tool)
				}
				toolsToSelect = filtered
			}
			if len(toolsToSelect) > 0 {
				selectedToolCalls = selectToolsForQuery(ctx, input.Query, toolsToSelect, logger, input.ParentWorkflowID)
				// Emit tool selection events
				// 发出 tool 选择事件
				if len(selectedToolCalls) > 0 {
					emitToolSelectionEvent(ctx, input, selectedToolCalls)
				}
			}
		}
	} else if len(input.SuggestedTools) == 0 {
		logger.Info("No tools suggested by decomposition, skipping tool selection",
			zap.String("agent_id", input.AgentID),
			zap.String("query", input.Query),
		)
	} else if len(input.ToolParameters) > 0 {
		logger.Info("Using tool_parameters from decomposition, skipping tool selection",
			zap.String("agent_id", input.AgentID),
			zap.Any("tool_parameters", input.ToolParameters),
		)
	}

	// Create protobuf struct from context AFTER adding tool_parameters and tool_calls
	// Ensure context is not nil
	// 在加入 tool_parameters 与 tool_calls 之后，再由 context 创建 protobuf struct
	// 确保 context 非 nil
	if input.Context == nil {
		input.Context = make(map[string]any)
	}

	// Inject session_id and agent_id for session-aware tools (browser_use, file_*, etc.)
	// 为 session-aware tool（browser_use、file_* 等）注入 session_id 与 agent_id
	input.Context = ensureSessionContext(input.Context, input.SessionID, input.AgentID)

	// Add user_id to context for agent-core (memory mount, audit).
	// NOTE: Intentionally does NOT overwrite existing context["user_id"].
	// The context map user_id is informational (for policy/vendor adapters).
	// Security-critical user_id (memory mounts) uses TaskMetadata.UserId
	// and SessionContext.user_id, which are set directly from input.UserID.
	// 把 user_id 写入 context 供 agent-core 使用（memory 挂载、审计），且刻意不覆盖已有值；
	// 安全相关的 user_id 走 TaskMetadata.UserId 与 SessionContext.user_id，直接取自 input.UserID。
	if input.UserID != "" {
		if _, exists := input.Context["user_id"]; !exists {
			input.Context["user_id"] = input.UserID
		}
	}

	// Validate and sanitize context before protobuf conversion to prevent injection
	// 转 protobuf 前校验并清洗 context，防止注入
	/*
		[CH07][→下一站] 清洗完立刻转 proto，转换失败就退化成只带 tool_parameters 的空结构——上下文整包丢失，请求继续。
		 1. 失败语义：转换报错时（典型是值里混进 NaN 或无法序列化的类型），1352 行只记 Error，然后用一个空结构顶上；模型收到的是没有 system_prompt、没有 role、没有历史的请求。
		 2. 跨进程：清洗后的 context 进 ExecuteTaskRequest.Context；History 走另一条字段 SessionContext.History（1027 行），两条路在 Rust 的 grpc_server.rs 里重新合并成 context.history 数组。
		 3. 下一站：python/llm-service/llm_service/api/agent.py::agent_query —— 它把 context 里的白名单字段追加到 system 消息尾部，把 history 拆成多轮消息。
	*/
	validatedContext := validateContext(input.Context, logger)
	st, err := structpb.NewStruct(validatedContext)
	if err != nil {
		logger.Error("Failed to create protobuf struct from validated context",
			zap.Error(err),
			zap.Any("original_context_keys", getContextKeys(input.Context)),
			zap.Any("validated_context_keys", getContextKeys(validatedContext)),
		)
		// Try to manually add tool_parameters if present
		// 若存在 tool_parameters 则尝试手动加入
		st = &structpb.Struct{
			Fields: make(map[string]*structpb.Value),
		}
		if tp, ok := input.Context["tool_parameters"]; ok {
			// Convert tool_parameters manually
			// 手动转换 tool_parameters
			if tpMap, ok := tp.(map[string]any); ok {
				tpStruct, err := structpb.NewStruct(tpMap)
				if err == nil {
					st.Fields["tool_parameters"] = structpb.NewStructValue(tpStruct)
					logger.Info("Manually added tool_parameters to protobuf struct")
				} else {
					logger.Error("Failed to convert tool_parameters to protobuf",
						zap.Error(err),
						zap.Any("tool_parameters", tp),
					)
				}
			}
		}
	}

	// If we have selectedToolCalls, inject them as a protobuf ListValue under "tool_calls"
	// 若有 selectedToolCalls，则以 protobuf ListValue 形式注入到 "tool_calls"
	if len(selectedToolCalls) > 0 {
		// Build []*structpb.Value where each element is a StructValue for one call
		// 构造 []*structpb.Value，每个元素是一次调用的 StructValue
		values := make([]*structpb.Value, 0, len(selectedToolCalls))
		for _, call := range selectedToolCalls {
			if call == nil {
				continue
			}

			// Validate tool call structure before protobuf conversion
			// 转 protobuf 前校验 tool call 结构
			sanitizedCall := sanitizeToolCall(call, logger)
			if sanitizedCall == nil {
				logger.Debug("Skipping invalid tool_call after sanitization")
				continue
			}

			// Safely convert to protobuf with additional error handling
			// 安全地转换为 protobuf，并补充错误处理
			func() {
				defer func() {
					if r := recover(); r != nil {
						logger.Error("Panic in tool_call struct conversion",
							zap.Any("panic", r),
							zap.Any("call", sanitizedCall),
						)
					}
				}()

				if cs, err := structpb.NewStruct(sanitizedCall); err == nil {
					values = append(values, structpb.NewStructValue(cs))
				} else {
					logger.Debug("Skipping tool_call due to struct conversion error", zap.Error(err))
				}
			}()
		}
		if len(values) > 0 {
			lv := &structpb.ListValue{Values: values}
			if st.Fields == nil {
				st.Fields = make(map[string]*structpb.Value)
			}
			st.Fields["tool_calls"] = structpb.NewListValue(lv)
			logger.Info("Injected tool_calls into protobuf context",
				zap.Int("num_tool_calls", len(values)),
				zap.String("agent_id", input.AgentID),
			)
		}
	}

	// Agent runtime config derived from env (or can be made dynamic by policy in future)
	// agent 运行时配置取自环境变量（后续也可由 policy 动态设置）
	/*
		[CH01][!坑点] 三层超时互不知情：代码 30 秒、compose 600 秒、外层 Activity 300 秒。
		 1. 事实：gRPC deadline = timeoutSec + 30 秒缓冲；compose 设 600 时 deadline 是 630 秒，而 patterns 里的 Activity StartToCloseTimeout 只有 300 秒。
		 2. 静默后果：Activity 先超时并被重试，可内层 Python 工具循环还在跑；工具被重复执行，成本翻倍，结果可能被后到的那次覆盖。
		 3. 业界做法：内层超时必须严格小于外层（通常取 80%），并把剩余预算作为参数往下传，而不是让每层各自读环境变量。
		 4. 规避：超时只有一个来源（workflow 侧计算后透传），内层只做「剩余时间不足则快速失败」。
	*/
	timeoutSec := getenvInt("AGENT_TIMEOUT_SECONDS", 30)
	memLimitMB := getenvInt("AGENT_MEMORY_LIMIT_MB", 256)

	/*
		[CH01][→下一站] 下一站：rust/agent-core/src/grpc_server.rs :: execute_task | 跨边界字段变化：AvailableTools []string -> proto repeated string -> Vec<String> -> JSON allowed_tools
	*/
	req := &agentpb.ExecuteTaskRequest{
		Metadata: &commonpb.TaskMetadata{ // minimal metadata 注：最小 metadata
			TaskId: fmt.Sprintf("%s-%d", input.AgentID, time.Now().UnixNano()),
			UserId: func() string {
				if input.UserID != "" {
					return input.UserID
				}
				logger.Warn("TaskMetadata.UserId falling back to 'orchestrator'",
					zap.String("agent_id", input.AgentID),
					zap.String("session_id", input.SessionID),
				)
				return "orchestrator"
			}(),
			SessionId: input.SessionID,
		},
		Query:          input.Query,
		Context:        st,
		Mode:           emode,
		SessionContext: sessionCtx,
		/*
			[CH03][★核心] 跨进程只传名字：AvailableTools 是字符串数组，Go 侧不存在任何工具 schema 或参数定义。
			 1. 责任边界：Go 能做的最强校验是名字在白名单里，以及参数 map 的 JSON 可序列化清洗；类型、必填、枚举一概不管。
			 2. 字段变形：ToolParameters 是 map[string]any，经 proto Struct 变成 prost 的键值树，Rust 再转成 serde 的 Map——三次序列化，键名不变、类型信息全丢。
			 3. 后果：structpb 只有 number(double) 一种数值类型，int64 与 float64 都塌成 double（超过 2^53 丢精度），但字符串与数字仍是两种类型；真正的类型裁决留到 Python 的强转与校验。
			 4. 落点：同一请求里的 AgentConfig.MaxIterations=10 也是传了没人用的字段——Rust 从不读取它。
		*/
		AvailableTools: allowedByRole,
		/*
			[CH01][★核心] 这个 Config 块有五个字段，跨过 gRPC 之后只有一个半真正生效。
			 1. 事实：Rust 只读取 timeout_seconds 与 memory_limit_mb（用于沙箱设置）；MaxIterations 在这里写 10，但 Rust 侧从不读它，循环上限其实在 Python。
			 2. 设计问题：proto 是跨语言契约，却没有任何测试保证字段被消费；字段存在即被当作「已配置」是这类系统的通病。
			 3. 影响：调 MaxIterations 不会有任何效果，真正的旋钮是 Python 的 max_tool_iterations 与 Go 的 ReactMaxIterations，两个不同的东西。
		*/
		Config: &agentpb.AgentConfig{
			MaxIterations:  10,
			TimeoutSeconds: int32(timeoutSec),
			EnableSandbox:  true,
			MemoryLimitMb:  int64(memLimitMB),
			EnableLearning: false,
		},
	}

	// Emit LLM prompt (sanitized) using parent workflow ID when provided
	// 发出（已清洗的）LLM prompt，有父 workflow ID 时用它
	wfID := ""
	if input.ParentWorkflowID != "" {
		wfID = input.ParentWorkflowID
	} else if input.Context != nil {
		if v, ok := input.Context["parent_workflow_id"]; ok {
			if s, ok := v.(string); ok && s != "" {
				wfID = s
			}
		}
	}
	if wfID == "" {
		if info := activity.GetInfo(ctx); info.WorkflowExecution.ID != "" {
			wfID = info.WorkflowExecution.ID
		}
	}
	if wfID != "" {
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventLLMPrompt),
			AgentID:    input.AgentID,
			Message:    truncateQuery(input.Query, MaxPromptChars),
			Payload:    map[string]any{"role": role},
			Timestamp:  time.Now(),
		})
	}

	// Create a timeout context for gRPC call - use agent timeout + buffer
	// 为 gRPC 调用创建超时 context —— 用 agent 超时加缓冲
	/*
		[CH02][!坑点] gRPC 等待时间比外层 Activity 的超时还长，超时先发生在错误的层。
		 1. 算术：compose 里 AGENT_TIMEOUT_SECONDS=600 → 这里等 630 秒；而 patterns 的 Activity StartToCloseTimeout 只有 300 秒。
		 2. 静默后果：Activity 先超时并被重试，可内层 Python 的工具循环还在跑；工具重复执行、成本翻倍，两次结果谁生效取决于到达顺序。
		 3. 业界做法：内层等待必须短于外层超时（常见取 80%），并把剩余预算显式传下去，而不是每层各读一个环境变量。
		 4. 规避：超时只在 workflow 侧计算一次，向下传递；内层发现剩余时间不足就快速失败。
	*/
	grpcTimeout := time.Duration(timeoutSec+30) * time.Second // Agent timeout + 30s buffer 注：agent 超时 + 30s 缓冲
	llmServiceURL := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	// MCP_COST_TO_TOKENS: legacy path for tool cost -> token conversion.
	// Superseded by per-tool cost recording via tool_cost_entries in agent metadata.
	// Keep at 0 (disabled) to prevent double-counting with the new path.
	// MCP_COST_TO_TOKENS 是 tool 成本折算 token 的旧路径，已被 metadata 中 tool_cost_entries 的按 tool 计费取代；
	// 保持 0（关闭）以避免与新路径重复计费。
	mcpCostToTokens := getenvInt("MCP_COST_TO_TOKENS", 0)

	// Streaming is opt-in and only used when no tools are required.
	// When tools are present, we force unary so that ExecuteTaskResponse.metadata
	// (carrying tool_cost_entries) is available for budget recording.
	// If this constraint changes, runStreaming must also propagate metadata.
	// streaming 是可选路径，仅在无 tool 时启用；有 tool 时强制走 unary，
	// 以便拿到 ExecuteTaskResponse.metadata（含 tool_cost_entries）用于 budget 记录；若放宽该限制，runStreaming 也必须透传 metadata。
	/*
		[CH02][导读] 这个分支决定一次模型调用走流式还是 unary，而它只看「有没有工具」。
		 1. 角色：有工具、或强制工具调用、或带工具参数时一律关流式，走 unary 一次性收结果。
		 2. 原因：流式响应里拿不到工具级成本明细与完整的 tool_executions，Streaming 只在纯对话场景才有意义。
		 3. 后果：ReAct 的每一轮都必然走 unary，于是「流式输出」这个卖点在有工具的任务上等于不存在；SSE 里看到的是事件，不是 token。
		 4. 上下游：上游是 patterns 传入的 SuggestedTools；下游是 runStreaming / runUnary 两个闭包。
	*/
	useStreaming := getenvInt("ENABLE_AGENT_STREAMING", 1) > 0
	if len(allowedByRole) > 0 || len(selectedToolCalls) > 0 || len(input.ToolParameters) > 0 {
		useStreaming = false
	}

	runStreaming := func() (AgentExecutionResult, error) {
		callStart := time.Now()
		grpcCtx, grpcCancel := context.WithTimeout(ctx, grpcTimeout)
		defer grpcCancel()

		var stream agentpb.AgentService_StreamExecuteTaskClient
		err := grpcWrapper.Execute(grpcCtx, func() error {
			var execErr error
			stream, execErr = client.StreamExecuteTask(grpcCtx, req)
			return execErr
		})
		if err != nil {
			return AgentExecutionResult{}, err
		}

		var outBuilder strings.Builder
		finalMessage := ""
		partialBuf := strings.Builder{}
		partialChunk := getenvInt("PARTIAL_PUBLISH_CHARS", 1)
		if partialChunk <= 0 {
			partialChunk = 1
		}

		flushPartial := func() {
			if wfID == "" || partialBuf.Len() == 0 {
				return
			}
			msg := partialBuf.String()
			partialBuf.Reset()
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventLLMPartial),
				AgentID:    input.AgentID,
				Message:    msg,
				Timestamp:  time.Now(),
			})
		}

		tokens := 0
		model := ""
		provider := ""
		promptTokens := 0
		completionTokens := 0
		costUsd := 0.0
		cacheReadTokens := 0
		cacheCreationTokens := 0
		cacheCreation1hTokens := 0
		toolsUsed := []string{}
		toolExecs := []ToolExecution{}
		success := true
		toolCostUsd := 0.0
		toolTokenBump := 0
		seenTools := map[string]struct{}{}
		streamScreenshotIdx := 0
		var streamScreenshotPaths []string

		for {
			upd, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				// Flush any buffered content before returning error
				// 返回错误前先冲刷已缓冲内容
				flushPartial()
				return AgentExecutionResult{}, recvErr
			}

			if delta := upd.GetDelta(); delta != "" {
				outBuilder.WriteString(delta)
				partialBuf.WriteString(delta)
				if partialBuf.Len() >= partialChunk {
					flushPartial()
				}
			}

			if tr := upd.GetToolResult(); tr != nil {
				toolName := tr.GetToolId()
				if toolName == "usage_metrics" && tr.Output != nil {
					if m, ok := tr.Output.AsInterface().(map[string]any); ok {
						// Use flexible parsing to handle int/float/string from JSON
						// 用灵活解析兼容 JSON 中的 int/float/string
						if v, ok := parseFlexibleInt(m["total_tokens"]); ok {
							tokens = v
						}
						if v, ok := parseFlexibleInt(m["input_tokens"]); ok {
							promptTokens = v
						}
						if v, ok := parseFlexibleInt(m["output_tokens"]); ok {
							completionTokens = v
						}
						if v, ok := parseFlexibleFloat(m["cost_usd"]); ok {
							costUsd = v
						}
						if v, ok2 := m["model"].(string); ok2 && v != "" {
							model = v
						}
						if v, ok2 := m["provider"].(string); ok2 && v != "" {
							provider = v
						}
						if v, ok := parseFlexibleInt(m["cache_read_tokens"]); ok {
							cacheReadTokens = v
						}
						if v, ok := parseFlexibleInt(m["cache_creation_tokens"]); ok {
							cacheCreationTokens = v
						}
						if v, ok := parseFlexibleInt(m["cache_creation_1h_tokens"]); ok {
							cacheCreation1hTokens = v
						}
					}
				} else {
					output := any(nil)
					if tr.Output != nil {
						output = tr.Output.AsInterface()
					}

					// Emit TOOL_OBSERVATION event with human-readable message
					// 发出带可读消息的 TOOL_OBSERVATION 事件
					if wfID != "" && toolName != "" {
						var msg string
						if tr.Status == commonpb.StatusCode_STATUS_CODE_OK {
							// Format output for human-readable message
							// 把 output 格式化为可读消息
							outputStr := ""
							if output != nil {
								if str, ok := output.(string); ok {
									outputStr = str
								} else if bytes, err := json.Marshal(output); err == nil {
									outputStr = string(bytes)
								}
							}
							msg = MsgToolCompleted(toolName, outputStr)
						} else {
							msg = MsgToolFailed(toolName)
						}

						payload := map[string]any{
							"tool":    toolName,
							"success": tr.Status == commonpb.StatusCode_STATUS_CODE_OK,
						}
						if toolName == "browser" && output != nil && input.SessionID != "" {
							if outputMap, ok := output.(map[string]any); ok {
								// Case 1: Python already persisted
								// 情况 1：Python 侧已落盘
								if pathVal, ok2 := outputMap["screenshot_path"].(string); ok2 && pathVal != "" {
									streamScreenshotPaths = append(streamScreenshotPaths, pathVal)
									if wfID != "" {
										streaming.Get().Publish(wfID, streaming.Event{
											WorkflowID: wfID,
											Type:       string(StreamEventScreenshotSaved),
											AgentID:    input.AgentID,
											Payload: map[string]any{
												"screenshot_path": pathVal,
												"session_id":      input.SessionID,
											},
											Timestamp: time.Now(),
										})
									}
									payload["output"] = output
								} else if b64, hasScreenshot := outputMap["screenshot"]; hasScreenshot {
									// Case 2: base64 present, persist from Go
									// 情况 2：有 base64，由 Go 侧持久化
									if b64Str, ok2 := b64.(string); ok2 {
										if relPath := persistScreenshot(logger, input.SessionID, wfID, streamScreenshotIdx, b64Str); relPath != "" {
											streamScreenshotPaths = append(streamScreenshotPaths, relPath)
											outputMap["screenshot"] = fmt.Sprintf("[stored:%s]", relPath)
											outputMap["screenshot_path"] = relPath
											output = outputMap
											if wfID != "" {
												streaming.Get().Publish(wfID, streaming.Event{
													WorkflowID: wfID,
													Type:       string(StreamEventScreenshotSaved),
													AgentID:    input.AgentID,
													Payload: map[string]any{
														"screenshot_path": relPath,
														"session_id":      input.SessionID,
													},
													Timestamp: time.Now(),
												})
											}
											streamScreenshotIdx++
										}
									}
									payload["output"] = output
								}
							}
						} else if toolName == "browser" && output != nil {
							if outputMap, ok := output.(map[string]any); ok {
								if _, hasScreenshot := outputMap["screenshot"]; hasScreenshot {
									payload["output"] = output
								}
							}
						}
						if tr.ErrorMessage != "" {
							payload["error"] = tr.ErrorMessage
						}

						streaming.Get().Publish(wfID, streaming.Event{
							WorkflowID: wfID,
							Type:       string(StreamEventToolObs),
							AgentID:    input.AgentID,
							Message:    msg,
							Payload:    payload,
							Timestamp:  time.Now(),
						})
					}

					toolExecs = append(toolExecs, ToolExecution{
						Tool:       toolName,
						Success:    tr.Status == commonpb.StatusCode_STATUS_CODE_OK,
						Output:     output,
						Error:      tr.ErrorMessage,
						DurationMs: tr.GetExecutionTimeMs(),
					})

					if toolName != "" {
						// Track unique tools
						// 统计去重后的 tool
						if _, ok := seenTools[toolName]; !ok {
							seenTools[toolName] = struct{}{}
							toolsUsed = append(toolsUsed, toolName)
						}

						// Apply MCP cost-to-token bump (parity with unary path)
						// 应用 MCP 成本折算 token 的增量（与 unary 路径保持一致）
						if mcpCostToTokens > 0 {
							if costPerUse := getToolCostPerUse(ctx, llmServiceURL, toolName); costPerUse > 0 {
								toolCostUsd += costPerUse
								toolTokenBump += int(math.Round(costPerUse * float64(mcpCostToTokens)))
							}
						}
					}
				}
			}

			if upd.Message != "" && upd.State == agentpb.AgentState_AGENT_STATE_COMPLETED {
				finalMessage = upd.Message
			}
			if upd.State == agentpb.AgentState_AGENT_STATE_FAILED {
				success = false
			}
		}

		// Flush any buffered partials
		// 冲刷所有已缓冲的 partial
		flushPartial()

		out := strings.TrimSpace(finalMessage)
		if out == "" {
			out = strings.TrimSpace(outBuilder.String())
		}

		duration := time.Since(callStart).Milliseconds()
		if tokens == 0 && promptTokens+completionTokens > 0 {
			tokens = promptTokens + completionTokens
		}

		// Fallback: if provider is still empty, use provider_override from context when present
		// 兜底：provider 仍为空时，若 context 中有 provider_override 则使用它
		if provider == "" && input.Context != nil {
			if v, ok := input.Context["provider_override"].(string); ok {
				if pv := strings.TrimSpace(strings.ToLower(v)); pv != "" {
					provider = pv
				}
			}
		}

		if model == "" && input.Context != nil {
			if v, ok := input.Context["model_override"].(string); ok {
				if mv := strings.TrimSpace(v); mv != "" {
					model = mv
				}
			}
		}

		// Note: toolsUsed already deduplicated via seenTools map during collection (line 1371-1373)
		// 注意：toolsUsed 在收集时已通过 seenTools map 去重（见 1371-1373 行）

		if costUsd == 0 && (promptTokens > 0 || completionTokens > 0) {
			costUsd = pricing.CostForSplitWithCache(model, promptTokens, completionTokens,
				cacheReadTokens, cacheCreationTokens, cacheCreation1hTokens, provider)
		} else if costUsd == 0 && tokens > 0 {
			costUsd = pricing.CostForTokens(model, tokens)
		}

		// Add tool costs (MCP cost bump)
		// 计入 tool 成本（MCP cost bump）
		costUsd += toolCostUsd
		tokens += toolTokenBump

		// Emit LLM_OUTPUT event with usage metadata in Payload
		// 发出 LLM_OUTPUT 事件，Payload 中携带 usage metadata
		if wfID != "" && out != "" {
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventLLMOutput),
				AgentID:    input.AgentID,
				Message:    truncateQuery(out, MaxLLMOutputChars),
				Payload: map[string]any{
					"tokens_used":              tokens,
					"model_used":               model,
					"provider":                 provider,
					"input_tokens":             promptTokens,
					"output_tokens":            completionTokens,
					"cost_usd":                 costUsd,
					"duration_ms":              duration,
					"role":                     role,
					"cache_read_tokens":        cacheReadTokens,
					"cache_creation_tokens":    cacheCreationTokens,
					"cache_creation_5m_tokens": cacheCreationTokens - cacheCreation1hTokens,
					"cache_creation_1h_tokens": cacheCreation1hTokens,
				},
				Timestamp: time.Now(),
			})
		}

		return AgentExecutionResult{
			AgentID:               input.AgentID,
			Role:                  role,
			Response:              out,
			TokensUsed:            tokens,
			ModelUsed:             model,
			Provider:              provider,
			InputTokens:           promptTokens,
			OutputTokens:          completionTokens,
			CacheReadTokens:       cacheReadTokens,
			CacheCreationTokens:   cacheCreationTokens,
			CacheCreation1hTokens: cacheCreation1hTokens,
			DurationMs:            duration,
			Success:               success,
			Error:                 "",
			ToolsUsed:             toolsUsed,
			ToolExecutions:        toolExecs,
			ScreenshotPaths:       streamScreenshotPaths,
		}, nil
	}

	runUnary := func() (AgentExecutionResult, error) {
		callStart := time.Now()
		grpcCtx, grpcCancel := context.WithTimeout(ctx, grpcTimeout)
		defer grpcCancel()

		var resp *agentpb.ExecuteTaskResponse
		err := grpcWrapper.Execute(grpcCtx, func() error {
			var execErr error
			resp, execErr = client.ExecuteTask(grpcCtx, req)
			return execErr
		})
		if err != nil {
			return AgentExecutionResult{}, err
		}

		out := strings.TrimSpace(resp.GetResult())
		duration := time.Since(callStart).Milliseconds()
		if resp.GetMetrics() != nil && resp.GetMetrics().LatencyMs > 0 {
			duration = resp.GetMetrics().LatencyMs
		}

		tokens := 0
		model := ""
		provider := ""
		promptTokens := 0
		completionTokens := 0
		costUsd := 0.0
		cacheReadTokens := 0
		cacheCreationTokens := 0
		cacheCreation1hTokens := 0

		if mu := resp.GetMetrics(); mu != nil && mu.TokenUsage != nil {
			tokens = int(mu.TokenUsage.TotalTokens)
			promptTokens = int(mu.TokenUsage.PromptTokens)
			completionTokens = int(mu.TokenUsage.CompletionTokens)
			costUsd = mu.TokenUsage.CostUsd
			model = mu.TokenUsage.Model
			provider = mu.TokenUsage.Provider
		}
		if tokens == 0 && (promptTokens+completionTokens) > 0 {
			tokens = promptTokens + completionTokens
		}

		toolExecs := []ToolExecution{}
		toolsUsed := []string{}
		seenTools := map[string]struct{}{}
		toolCostUsd := 0.0
		toolTokenBump := 0
		screenshotIdx := 0
		var screenshotPaths []string
		for _, tr := range resp.ToolResults {
			toolName := tr.GetToolId()
			output := any(nil)
			if tr.Output != nil {
				output = tr.Output.AsInterface()
			}

			// Collect/persist browser screenshots
			// 收集/持久化浏览器截图
			if toolName == "browser" && output != nil && input.SessionID != "" {
				if outputMap, ok := output.(map[string]any); ok {
					// Case 1: Python already persisted
					// 情况 1：Python 侧已落盘
					if pathVal, ok2 := outputMap["screenshot_path"].(string); ok2 && pathVal != "" {
						screenshotPaths = append(screenshotPaths, pathVal)
						if wfID != "" {
							streaming.Get().Publish(wfID, streaming.Event{
								WorkflowID: wfID,
								Type:       string(StreamEventScreenshotSaved),
								AgentID:    input.AgentID,
								Payload: map[string]any{
									"screenshot_path": pathVal,
									"session_id":      input.SessionID,
								},
								Timestamp: time.Now(),
							})
						}
					} else if b64, hasScreenshot := outputMap["screenshot"]; hasScreenshot {
						// Case 2: base64 present, persist from Go
						// 情况 2：有 base64，由 Go 侧持久化
						if b64Str, ok2 := b64.(string); ok2 {
							if relPath := persistScreenshot(logger, input.SessionID, wfID, screenshotIdx, b64Str); relPath != "" {
								screenshotPaths = append(screenshotPaths, relPath)
								outputMap["screenshot"] = fmt.Sprintf("[stored:%s]", relPath)
								outputMap["screenshot_path"] = relPath
								output = outputMap
								if wfID != "" {
									streaming.Get().Publish(wfID, streaming.Event{
										WorkflowID: wfID,
										Type:       string(StreamEventScreenshotSaved),
										AgentID:    input.AgentID,
										Payload: map[string]any{
											"screenshot_path": relPath,
											"session_id":      input.SessionID,
										},
										Timestamp: time.Now(),
									})
								}
								screenshotIdx++
							}
						}
					}
				}
			}

			toolExecs = append(toolExecs, ToolExecution{
				Tool:       toolName,
				Success:    tr.Status == commonpb.StatusCode_STATUS_CODE_OK,
				Output:     output,
				Error:      tr.ErrorMessage,
				DurationMs: tr.GetExecutionTimeMs(),
			})
			if toolName != "" {
				if _, ok := seenTools[toolName]; !ok {
					seenTools[toolName] = struct{}{}
					toolsUsed = append(toolsUsed, toolName)
				}
				if mcpCostToTokens > 0 {
					if costPerUse := getToolCostPerUse(ctx, llmServiceURL, toolName); costPerUse > 0 {
						toolCostUsd += costPerUse
						toolTokenBump += int(math.Round(costPerUse * float64(mcpCostToTokens)))
					}
				}
			}
		}
		if len(toolsUsed) == 0 {
			for _, tc := range resp.ToolCalls {
				if tc.Name != "" {
					if _, ok := seenTools[tc.Name]; !ok {
						seenTools[tc.Name] = struct{}{}
						toolsUsed = append(toolsUsed, tc.Name)
					}
				}
			}
		}

		// Fallback: if provider is still empty, use provider_override from context when present
		// 兜底：provider 仍为空时，若 context 中有 provider_override 则使用它
		if provider == "" && input.Context != nil {
			if v, ok := input.Context["provider_override"].(string); ok {
				if pv := strings.TrimSpace(strings.ToLower(v)); pv != "" {
					provider = pv
				}
			}
		}

		if model == "" && input.Context != nil {
			if v, ok := input.Context["model_override"].(string); ok {
				if mv := strings.TrimSpace(v); mv != "" {
					model = mv
				}
			}
		}

		if costUsd == 0 && (promptTokens > 0 || completionTokens > 0) {
			costUsd = pricing.CostForSplitWithCache(model, promptTokens, completionTokens,
				cacheReadTokens, cacheCreationTokens, cacheCreation1hTokens, provider)
		} else if costUsd == 0 && tokens > 0 {
			costUsd = pricing.CostForTokens(model, tokens)
		}

		tokens += toolTokenBump
		costUsd += toolCostUsd

		success := resp.Status == commonpb.StatusCode_STATUS_CODE_OK
		errMsg := ""
		if !success && resp.ErrorMessage != "" {
			errMsg = resp.ErrorMessage
		} else if !success {
			errMsg = "agent execution failed"
		}

		if wfID != "" && out != "" {
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventLLMOutput),
				AgentID:    input.AgentID,
				Message:    truncateQuery(out, MaxLLMOutputChars),
				Payload: map[string]any{
					"tokens_used":              tokens,
					"model_used":               model,
					"provider":                 provider,
					"input_tokens":             promptTokens,
					"output_tokens":            completionTokens,
					"cost_usd":                 costUsd,
					"duration_ms":              duration,
					"role":                     role,
					"cache_read_tokens":        cacheReadTokens,
					"cache_creation_tokens":    cacheCreationTokens,
					"cache_creation_5m_tokens": cacheCreationTokens - cacheCreation1hTokens,
					"cache_creation_1h_tokens": cacheCreation1hTokens,
				},
				Timestamp: time.Now(),
			})
		}

		// Extract agent metadata from gRPC response (carries tool_cost_entries, etc.)
		// 从 gRPC 响应中提取 agent metadata（携带 tool_cost_entries 等）
		var resultMetadata map[string]any
		if resp.GetMetadata() != nil {
			resultMetadata = resp.GetMetadata().AsMap()
		}

		// Backfill cache stats from metadata — gRPC TokenUsage proto lacks these
		// fields, but Python's OODA loop returns them in response metadata.
		// 从 metadata 回填缓存统计 —— gRPC TokenUsage proto 缺少这些
		// 字段，而 Python 的 OODA 循环会在响应 metadata 中返回它们。
		if resultMetadata != nil && cacheReadTokens == 0 && cacheCreationTokens == 0 {
			if v, ok := parseFlexibleInt(resultMetadata["cache_read_tokens"]); ok {
				cacheReadTokens = v
			}
			if v, ok := parseFlexibleInt(resultMetadata["cache_creation_tokens"]); ok {
				cacheCreationTokens = v
			}
		}
		if resultMetadata != nil && cacheCreation1hTokens == 0 {
			if v, ok := parseFlexibleInt(resultMetadata["cache_creation_1h_tokens"]); ok {
				cacheCreation1hTokens = v
			}
		}

		// Merge screenshot paths from metadata (Python agent loop persists screenshots
		// and records paths in tool_execution_records — not in gRPC ToolResults)
		// 合并来自 metadata 的截图路径（Python agent 循环会持久化截图
		// 并把路径记在 tool_execution_records，而非 gRPC ToolResults）
		if metaPaths := extractScreenshotPathsFromMetadata(resultMetadata); len(metaPaths) > 0 {
			screenshotPaths = append(screenshotPaths, metaPaths...)
		}

		return AgentExecutionResult{
			AgentID:               input.AgentID,
			Role:                  role,
			Response:              out,
			TokensUsed:            tokens,
			ModelUsed:             model,
			Provider:              provider,
			InputTokens:           promptTokens,
			OutputTokens:          completionTokens,
			CacheReadTokens:       cacheReadTokens,
			CacheCreationTokens:   cacheCreationTokens,
			CacheCreation1hTokens: cacheCreation1hTokens,
			DurationMs:            duration,
			Success:               success,
			Error:                 errMsg,
			ToolsUsed:             toolsUsed,
			ToolExecutions:        toolExecs,
			Metadata:              resultMetadata,
			ScreenshotPaths:     screenshotPaths,
		}, nil
	}

	if useStreaming {
		if res, serr := runStreaming(); serr == nil {
			// Defensive: if streaming returned tool results, metadata (including
			// tool_cost_entries) was not propagated. Log a warning so we can detect
			// if the useStreaming gate ever lets tool-bearing agents through.
			// 防御性检查：streaming 路径若返回了 tool 结果，说明 metadata（含 tool_cost_entries）未传出；
			// 打警告以便发现 useStreaming 门控放行了带 tool 的 agent。
			if len(res.ToolsUsed) > 0 {
				logger.Warn("Streaming path returned tool results; tool_cost_entries not captured",
					zap.Strings("tools_used", res.ToolsUsed),
					zap.String("agent_id", input.AgentID))
			}
			return res, nil
		} else {
			logger.Warn("Streaming execution failed, falling back to unary ExecuteTask", zap.Error(serr))
		}
	}

	return runUnary()
}

// ExecuteAgent is the activity that executes an agent by calling Agent-Core over gRPC
// This is a Temporal activity that wraps the core logic
// intersectTools returns the intersection of two tool lists
// ExecuteAgent 是通过 gRPC 调用 Agent-Core 执行 agent 的 activity。
// 这是一个封装核心逻辑的 Temporal activity。
// intersectTools 返回两个 tool 列表的交集。
func intersectTools(personaTools, availableTools []string) []string {
	// Create a map for fast lookup
	// 建 map 以加速查找
	availableMap := make(map[string]bool)
	for _, tool := range availableTools {
		availableMap[tool] = true
	}

	// Find intersection
	// 求交集
	var result []string
	for _, tool := range personaTools {
		if availableMap[tool] {
			result = append(result, tool)
		}
	}
	return result
}

func ExecuteAgent(ctx context.Context, input AgentExecutionInput) (AgentExecutionResult, error) {
	// Use activity logger for proper Temporal correlation
	// 使用 activity logger 以便 Temporal 正确关联
	activity.GetLogger(ctx).Info("ExecuteAgent activity started",
		"agent_id", input.AgentID,
		"query", input.Query,
	)

	// Use forced tools path if ToolParameters are pre-computed (analytics queries)
	// ToolParameters 已预先算好时（analytics 查询）走 forced tool 路径
	if len(input.ToolParameters) > 0 && len(input.SuggestedTools) > 0 {
		return ExecuteAgentWithForcedTools(ctx, input)
	}

	// Standard execution through agent-core gRPC
	// 通过 agent-core gRPC 的标准执行路径
	logger := zap.L()
	return executeAgentCore(ctx, input, logger)
}

// ExecuteAgentWithForcedTools bypasses agent-core gRPC and calls /agent/query directly
// with forced_tool_calls to avoid serialization issues. Use when ToolParameters are
// pre-computed from decomposition (e.g., analytics queries).
// 绕过 agent-core gRPC，直接调用 /agent/query 并携带 forced_tool_calls 以避免序列化问题；
// 适用于 ToolParameters 已由分解阶段预先算好的场景（如 analytics 查询）。
func ExecuteAgentWithForcedTools(ctx context.Context, input AgentExecutionInput) (AgentExecutionResult, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("ExecuteAgentWithForcedTools activity started",
		"agent_id", input.AgentID,
		"query", input.Query,
		"tool_count", len(input.SuggestedTools),
	)

	// Bail if no tool parameters to use
	// 没有可用 tool parameters 则直接返回
	if len(input.ToolParameters) == 0 {
		logger.Warn("No ToolParameters provided; falling back to regular ExecuteAgent")
		zapLogger := zap.L()
		return executeAgentCore(ctx, input, zapLogger)
	}

	// Determine which tool to execute (typically just one from decomposition)
	// Best-effort role extraction for observability (mirrors executeAgentCore)
	// 确定要执行哪个 tool（通常分解阶段只给一个）
	// 尽力提取 role 用于可观测性（与 executeAgentCore 一致）
	role := roleFromContext(input.Context)

	toolName := ""
	if len(input.SuggestedTools) > 0 {
		toolName = input.SuggestedTools[0]
	} else {
		logger.Error("No SuggestedTools provided with ToolParameters; cannot proceed")
		return AgentExecutionResult{AgentID: input.AgentID, Role: role, Success: false, Error: "No tool specified for forced execution"}, nil
	}

	// Build forced_tool_calls payload for /agent/query
	// Strip metadata keys ("tool", "tool_name") from parameters — they're not actual tool params
	// 为 /agent/query 构造 forced_tool_calls 载荷
	// 从参数中去掉 metadata 键（"tool"、"tool_name"）—— 它们不是真正的 tool 参数
	cleanParams := make(map[string]any, len(input.ToolParameters))
	for k, v := range input.ToolParameters {
		if k != "tool" && k != "tool_name" && k != "name" {
			cleanParams[k] = v
		}
	}

	// Validate required params per tool — fall back to normal agent path if missing
	// 按 tool 校验必需参数 —— 缺失则回退到普通 agent 路径
	if !validateForcedToolParams(toolName, cleanParams) {
		logger.Warn("Forced tool params missing required fields; falling back to agent-core",
			"tool", toolName,
			"clean_params", cleanParams,
		)
		input.ToolParameters = nil // Clear so executeAgentCore doesn't re-enter this path 注：清空以避免 executeAgentCore 再次进入该路径
		zapLogger := zap.L()
		return executeAgentCore(ctx, input, zapLogger)
	}

	forcedToolCalls := []map[string]any{
		{
			"tool":       toolName,
			"parameters": cleanParams,
		},
	}

	// Prepare request to /agent/query
	// 准备发往 /agent/query 的请求
	llmServiceURL := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	url := fmt.Sprintf("%s/agent/query", llmServiceURL)

	// Debug: log session_id before injection
	// 调试：注入前打印 session_id
	logger.Info("ExecuteAgentWithForcedTools: session_id before context injection",
		"session_id", input.SessionID,
		"agent_id", input.AgentID,
	)

	// Inject session_id and agent_id for session-aware tools (browser_use, file_*, etc.)
	// 为 session-aware tool（browser_use、file_* 等）注入 session_id 与 agent_id
	input.Context = ensureSessionContext(input.Context, input.SessionID, input.AgentID)

	// Add user_id to context for agent-core (memory mount, audit).
	// Mirrors the injection in executeAgentCore for parity.
	// 把 user_id 写入 context 供 agent-core 使用（memory 挂载、审计）。
	// 与 executeAgentCore 中的注入保持一致。
	if input.UserID != "" {
		if _, exists := input.Context["user_id"]; !exists {
			input.Context["user_id"] = input.UserID
		}
	}

	// Debug: log context keys after injection
	// 调试：注入后打印 context 的 key
	contextKeys := make([]string, 0, len(input.Context))
	for k := range input.Context {
		contextKeys = append(contextKeys, k)
	}
	logger.Info("ExecuteAgentWithForcedTools: context after session injection",
		"context_keys", contextKeys,
		"has_session_id", input.Context["session_id"] != nil,
	)

	/*
		[CH03][★核心] forced-tool 旁路直接打 /agent/query，这里 nil 会变成 Python 眼里的 None。
		 1. 责任边界：这条路径绕过 agent-core gRPC，自己拼 JSON；Rust 的白名单校验在这条路上完全不生效，唯一约束是 Python 侧的白名单解析。
		 2. 字段变形：经 ExecuteAgent 进入时 SuggestedTools 必非空；直接调度该 activity 时可为 nil，序列化成 null → Pydantic None → 回落 role preset。Go 的空与 Python 的未提供在这里被抹平。
		 3. 后果：该 activity 已单独注册（registry.go:181），workflow 直接调度时 SuggestedTools 可以是空的；一旦为 nil，Python 会回落 role preset 拿到整套角色工具，痕迹只在 info 日志。
		 4. 落点：forced_tool_calls 与 allowed_tools 并列放在同一个 payload，前者先执行、后者约束后续循环。
	*/
	agentQueryPayload := map[string]any{
		"query":             input.Query,
		"context":           input.Context,
		"agent_id":          input.AgentID,
		"allowed_tools":     input.SuggestedTools,
		"forced_tool_calls": forcedToolCalls,
	}

	payloadBytes, err := json.Marshal(agentQueryPayload)
	if err != nil {
		logger.Error("Failed to marshal agent query payload", "error", err)
		return AgentExecutionResult{AgentID: input.AgentID, Role: role, Success: false, Error: "Failed to construct request"}, nil
	}

	// Publish TOOL_INVOKED event
	// Prefer ParentWorkflowID (task ID) for SSE streaming, fall back to Temporal workflow ID
	// 发布 TOOL_INVOKED 事件
	// SSE streaming 优先用 ParentWorkflowID（task ID），否则回退到 Temporal workflow ID
	wfID := ""
	if input.ParentWorkflowID != "" {
		wfID = input.ParentWorkflowID
	} else if info := activity.GetInfo(ctx); info.WorkflowExecution.ID != "" {
		wfID = info.WorkflowExecution.ID
	}

	// Helper to sanitize parameters for event emission
	// 用于在发事件前清洗参数的辅助函数
	sanitizeParams := func(params map[string]any) map[string]any {
		sanitized := make(map[string]any)
		for k, v := range params {
			// Redact common secret keys
			// 脱敏常见密钥键
			keyLower := strings.ToLower(k)
			if strings.Contains(keyLower, "key") ||
				strings.Contains(keyLower, "token") ||
				strings.Contains(keyLower, "secret") ||
				strings.Contains(keyLower, "password") ||
				strings.Contains(keyLower, "auth") {
				sanitized[k] = "[REDACTED]"
			} else if s, ok := v.(string); ok && len(s) > 500 {
				// Truncate long strings
				// 截断过长字符串
				sanitized[k] = s[:500] + "...(truncated)"
			} else {
				sanitized[k] = v
			}
		}
		return sanitized
	}

	if wfID != "" {
		message := humanizeToolCall(toolName, input.ToolParameters)
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventToolInvoked),
			AgentID:    input.AgentID,
			Message:    message,
			Payload: map[string]any{
				"tool":   toolName,
				"params": sanitizeParams(input.ToolParameters),
				"role":   role,
			},
			Timestamp: time.Now(),
		})
	}

	toolStartTime := time.Now()
	// Increased timeout to 10min for deep research agents with many tool calls
	// 超时放宽到 10min，以支持有大量 tool 调用的 deep research agent
	client := &http.Client{Timeout: 10 * time.Minute, Transport: interceptors.NewWorkflowHTTPRoundTripper(nil)}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(payloadBytes)))
	if err != nil {
		logger.Error("Failed to create HTTP request", "error", err)
		// Emit failure observation
		// 发出失败 observation
		if wfID != "" {
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventToolObs),
				AgentID:    input.AgentID,
				Message:    "Tool failed to run",
				Payload: map[string]any{
					"tool":        toolName,
					"success":     false,
					"duration_ms": time.Since(toolStartTime).Milliseconds(),
				},
				Timestamp: time.Now(),
			})
		}
		return AgentExecutionResult{AgentID: input.AgentID, Role: role, Success: false, Error: "Failed to create request"}, nil
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Agent-ID", input.AgentID)

	resp, err := client.Do(req)
	if err != nil {
		logger.Error("HTTP request failed", "error", err)
		// Emit failure observation
		// 发出失败 observation
		if wfID != "" {
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventToolObs),
				AgentID:    input.AgentID,
				Message:    "Tool encountered an error",
				Payload: map[string]any{
					"tool":        toolName,
					"success":     false,
					"duration_ms": time.Since(toolStartTime).Milliseconds(),
					"role":        role,
				},
				Timestamp: time.Now(),
			})
		}
		return AgentExecutionResult{AgentID: input.AgentID, Role: role, Success: false, Error: fmt.Sprintf("Request failed: %v", err)}, nil
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		logger.Error("Non-2xx response from /agent/query", "status", resp.StatusCode)
		// Emit failure observation
		// 发出失败 observation
		if wfID != "" {
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventToolObs),
				AgentID:    input.AgentID,
				Message:    "Tool request failed",
				Payload: map[string]any{
					"tool":        toolName,
					"success":     false,
					"duration_ms": time.Since(toolStartTime).Milliseconds(),
					"role":        role,
				},
				Timestamp: time.Now(),
			})
		}
		return AgentExecutionResult{AgentID: input.AgentID, Role: role, Success: false, Error: fmt.Sprintf("HTTP %d", resp.StatusCode)}, nil
	}

	// Parse response
	// 解析响应
	var agentResponse struct {
		Success      bool           `json:"success"`
		Response     string         `json:"response"`
		TokensUsed   int            `json:"tokens_used"`
		ModelUsed    string         `json:"model_used"`
		Provider     string         `json:"provider"`
		FinishReason string         `json:"finish_reason"`
		Metadata     map[string]any `json:"metadata"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&agentResponse); err != nil {
		logger.Error("Failed to decode /agent/query response", "error", err)
		// Emit failure observation
		// 发出失败 observation
		if wfID != "" {
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventToolObs),
				AgentID:    input.AgentID,
				Message:    "Tool returned an unexpected result",
				Payload: map[string]any{
					"tool":        toolName,
					"success":     false,
					"duration_ms": time.Since(toolStartTime).Milliseconds(),
					"role":        role,
				},
				Timestamp: time.Now(),
			})
		}
		return AgentExecutionResult{AgentID: input.AgentID, Role: role, Success: false, Error: "Failed to parse response"}, nil
	}

	// Prefer role reported by llm-service when available
	// 若 llm-service 返回了 role 则优先使用
	if agentResponse.Metadata != nil {
		if v, ok := agentResponse.Metadata["role"].(string); ok && strings.TrimSpace(v) != "" {
			role = strings.TrimSpace(v)
		}
	}

	// Extract detailed token metrics from metadata
	// 从 metadata 中提取详细的 token 指标
	inputTokens := 0
	outputTokens := 0
	cacheReadTokens := 0
	cacheCreationTokens := 0
	cacheCreation1hTokens := 0
	if agentResponse.Metadata != nil {
		if v, ok := agentResponse.Metadata["input_tokens"].(float64); ok {
			inputTokens = int(v)
		}
		if v, ok := agentResponse.Metadata["output_tokens"].(float64); ok {
			outputTokens = int(v)
		}
		if v, ok := agentResponse.Metadata["cache_read_tokens"].(float64); ok {
			cacheReadTokens = int(v)
		}
		if v, ok := agentResponse.Metadata["cache_creation_tokens"].(float64); ok {
			cacheCreationTokens = int(v)
		}
		if v, ok := agentResponse.Metadata["cache_creation_1h_tokens"].(float64); ok {
			cacheCreation1hTokens = int(v)
		}
	}

	logger.Info("ExecuteAgentWithForcedTools completed",
		"success", agentResponse.Success,
		"tokens", agentResponse.TokensUsed,
		"model", agentResponse.ModelUsed,
		"provider", agentResponse.Provider,
		"input_tokens", inputTokens,
		"output_tokens", outputTokens,
	)

	// Derive actual tool success from metadata.tool_executions when available.
	// agentResponse.Success only reflects whether the HTTP/LLM call succeeded
	// (always true on the happy path), not whether the individual tool succeeded.
	// The per-tool success flag is embedded in metadata["tool_executions"][i]["success"].
	// tool 是否真正成功要看 metadata.tool_executions 中逐项的 success；
	// agentResponse.Success 只表示 HTTP/LLM 调用成功（正常路径恒为 true）。
	toolSuccess := agentResponse.Success
	toolErrMsg := ""
	if agentResponse.Metadata != nil {
		if te, ok := agentResponse.Metadata["tool_executions"].([]any); ok && len(te) > 0 {
			// Find the entry matching our tool name; fall back to first entry if no match.
			// 找到与当前 tool 名匹配的条目；无匹配则回退到第一条。
			var matchedEntry map[string]any
			for _, raw := range te {
				if m, ok2 := raw.(map[string]any); ok2 {
					if name, _ := m["tool"].(string); name == toolName {
						matchedEntry = m
						break
					}
				}
			}
			if matchedEntry == nil {
				// No exact match — use first entry
				// 无精确匹配 —— 使用第一条
				if m, ok2 := te[0].(map[string]any); ok2 {
					matchedEntry = m
				}
			}
			if matchedEntry != nil {
				if s, ok3 := matchedEntry["success"].(bool); ok3 {
					toolSuccess = s
				}
				if e, ok3 := matchedEntry["error"].(string); ok3 && e != "" {
					toolErrMsg = e
				}
			}
		}
	}

	// Publish TOOL_OBSERVATION event with human-readable message
	// 发布带可读消息的 TOOL_OBSERVATION 事件
	if wfID != "" {
		var msg string
		if toolSuccess {
			msg = MsgToolCompleted(toolName, agentResponse.Response)
		} else {
			if toolErrMsg != "" {
				msg = fmt.Sprintf("%s failed", humanizeToolName(toolName))
			} else {
				msg = MsgToolFailed(toolName)
			}
		}
		payload := map[string]any{
			"tool":        toolName,
			"success":     toolSuccess,
			"duration_ms": time.Since(toolStartTime).Milliseconds(),
		}
		if toolErrMsg != "" {
			payload["error"] = toolErrMsg
		}
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventToolObs),
			AgentID:    input.AgentID,
			Message:    msg,
			Payload:    payload,
			Timestamp:  time.Now(),
		})
	}

	// Publish LLM_OUTPUT SSE event with complete metadata
	// 发布携带完整 metadata 的 LLM_OUTPUT SSE 事件
	if wfID != "" && agentResponse.Response != "" {
		// Calculate cost using pricing service
		// 用 pricing 服务计算成本
		var costUsd float64
		if agentResponse.ModelUsed != "" && inputTokens > 0 && outputTokens > 0 {
			costUsd = pricing.CostForSplitWithCache(agentResponse.ModelUsed, inputTokens, outputTokens,
				cacheReadTokens, cacheCreationTokens, cacheCreation1hTokens, agentResponse.Provider)
		}

		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventLLMOutput),
			AgentID:    input.AgentID,
			Message:    truncateQuery(agentResponse.Response, MaxLLMOutputChars),
			Payload: map[string]any{
				"tokens_used":              agentResponse.TokensUsed,
				"model_used":               agentResponse.ModelUsed,
				"provider":                 agentResponse.Provider,
				"input_tokens":             inputTokens,
				"output_tokens":            outputTokens,
				"cost_usd":                 costUsd,
				"cache_read_tokens":        cacheReadTokens,
				"cache_creation_tokens":    cacheCreationTokens,
				"cache_creation_5m_tokens": cacheCreationTokens - cacheCreation1hTokens,
				"cache_creation_1h_tokens": cacheCreation1hTokens,
			},
			Timestamp: time.Now(),
		})
	}

	// Extract tools used + executions from metadata when present
	// 若有则从 metadata 提取 tools used 与 executions
	toolsUsed := []string{toolName}
	var toolExecs []ToolExecution
	if agentResponse.Metadata != nil {
		if tu, ok := agentResponse.Metadata["tools_used"].([]any); ok {
			toolsUsed = toolsUsed[:0]
			for _, t := range tu {
				if s, ok2 := t.(string); ok2 && s != "" {
					toolsUsed = append(toolsUsed, s)
				}
			}
		}
		if te, ok := agentResponse.Metadata["tool_executions"].([]any); ok {
			for _, raw := range te {
				if m, ok2 := raw.(map[string]any); ok2 {
					name, _ := m["tool"].(string)
					success, _ := m["success"].(bool)
					output := m["output"]
					errStr, _ := m["error"].(string)
					inputParams := m["tool_input"]
					// Extract duration_ms from Python llm-service response
					// 从 Python llm-service 响应中提取 duration_ms
					var durationMs int64
					if d, ok3 := m["duration_ms"].(float64); ok3 {
						durationMs = int64(d)
					}
					toolExecs = append(toolExecs, ToolExecution{
						Tool:        name,
						Success:     success,
						Output:      output,
						Error:       errStr,
						DurationMs:  durationMs,
						InputParams: inputParams,
					})
				}
			}
		}
	}

	// Collect browser screenshot paths from tool executions.
	// Two cases: (1) Python already persisted → screenshot_path is set,
	// (2) Direct tool path → screenshot is base64, persist here.
	// 收集浏览器截图路径，分两种情况：Python 侧已落盘（screenshot_path 已设置）与
	// 直接 tool 路径（截图为 base64，需在此持久化）。
	var screenshotPaths []string
	if input.SessionID != "" {
		zapLogger := zap.L()
		screenshotIdx := 0
		for i, te := range toolExecs {
			if te.Tool != "browser" || te.Output == nil {
				continue
			}
			outputMap, ok := te.Output.(map[string]any)
			if !ok {
				continue
			}

			// Case 1: Python already persisted — just collect the path
			// 情况 1：Python 侧已落盘 —— 只收集路径
			if pathVal, ok := outputMap["screenshot_path"].(string); ok && pathVal != "" {
				screenshotPaths = append(screenshotPaths, pathVal)
				if wfID != "" {
					streaming.Get().Publish(wfID, streaming.Event{
						WorkflowID: wfID,
						Type:       string(StreamEventScreenshotSaved),
						AgentID:    input.AgentID,
						Payload: map[string]any{
							"screenshot_path": pathVal,
							"session_id":      input.SessionID,
						},
						Timestamp: time.Now(),
					})
				}
				continue
			}

			// Case 2: Direct tool path — base64 present, persist from Go
			// 情况 2：直接 tool 路径 —— 有 base64，由 Go 侧持久化
			b64, hasScreenshot := outputMap["screenshot"]
			if !hasScreenshot {
				continue
			}
			b64Str, ok := b64.(string)
			if !ok {
				continue
			}
			relPath := persistScreenshot(zapLogger, input.SessionID, wfID, screenshotIdx, b64Str)
			if relPath == "" {
				continue
			}
			screenshotPaths = append(screenshotPaths, relPath)
			outputMap["screenshot"] = fmt.Sprintf("[stored:%s]", relPath)
			outputMap["screenshot_path"] = relPath
			toolExecs[i].Output = outputMap

			if wfID != "" {
				streaming.Get().Publish(wfID, streaming.Event{
					WorkflowID: wfID,
					Type:       string(StreamEventScreenshotSaved),
					AgentID:    input.AgentID,
					Payload: map[string]any{
						"screenshot_path": relPath,
						"session_id":      input.SessionID,
					},
					Timestamp: time.Now(),
				})
			}
			screenshotIdx++
		}
	}

	// Also scan metadata tool_execution_records for paths from Python agent loop
	// 另外扫描 metadata 的 tool_execution_records，取 Python agent 循环写入的路径
	if metaPaths := extractScreenshotPathsFromMetadata(agentResponse.Metadata); len(metaPaths) > 0 {
		screenshotPaths = append(screenshotPaths, metaPaths...)
	}

	return AgentExecutionResult{
		AgentID:               input.AgentID,
		Role:                  role,
		Success:               agentResponse.Success,
		Response:              agentResponse.Response,
		TokensUsed:            agentResponse.TokensUsed,
		ModelUsed:             agentResponse.ModelUsed,
		Provider:              agentResponse.Provider,
		InputTokens:           inputTokens,
		OutputTokens:          outputTokens,
		CacheReadTokens:       cacheReadTokens,
		CacheCreationTokens:   cacheCreationTokens,
		CacheCreation1hTokens: cacheCreation1hTokens,
		DurationMs:            time.Since(toolStartTime).Milliseconds(),
		ToolsUsed:             toolsUsed,
		ToolExecutions:        toolExecs,
		Metadata:              agentResponse.Metadata,
		ScreenshotPaths:     screenshotPaths,
	}, nil
}

// fetchAvailableTools queries Python LLM service for a list of non-dangerous tools.
// fetchAvailableTools 向 Python LLM 服务查询非危险 tool 列表。
func fetchAvailableTools(ctx context.Context) []string {
	base := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	url := fmt.Sprintf("%s/tools/list?exclude_dangerous=true", base)
	client := &http.Client{Timeout: 5 * time.Second, Transport: interceptors.NewWorkflowHTTPRoundTripper(nil)}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil
	}
	var tools []string
	if err := json.NewDecoder(resp.Body).Decode(&tools); err != nil {
		return nil
	}
	return tools
}

// selectToolsForQuery queries Python LLM service to select appropriate tools for the given query
// and returns structured tool calls that can be executed in parallel by agent-core.
// selectToolsForQuery 向 Python LLM 服务请求为给定 query 选择合适 tool，
// 并返回结构化 tool call，供 agent-core 并行执行。
func selectToolsForQuery(ctx context.Context, query string, availableTools []string, logger *zap.Logger, parentWorkflowID string) []map[string]any {
	base := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	url := fmt.Sprintf("%s/tools/select", base)

	// Prepare request payload compatible with llm-service ToolSelectRequest
	// We pass the task (query), and limit max_tools to a small number to keep execution bounded.
	// 构造与 llm-service ToolSelectRequest 兼容的请求载荷
	// 传入任务（query），并把 max_tools 限制为较小值以约束执行规模。
	payload := map[string]any{
		"task":              query,
		"context":           map[string]any{},
		"exclude_dangerous": true,
		"max_tools":         3,
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		logger.Debug("Failed to marshal tool selection request", zap.Error(err))
		return nil
	}

	client := &http.Client{Timeout: 5 * time.Second, Transport: interceptors.NewWorkflowHTTPRoundTripper(nil)}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(payloadBytes)))
	if err != nil {
		logger.Debug("Failed to create tool selection request", zap.Error(err))
		return nil
	}
	req.Header.Set("Content-Type", "application/json")
	// Prefer parent workflow ID when available for unified event streaming in llm-service
	// 有父 workflow ID 时优先使用，以便 llm-service 统一事件流
	if parentWorkflowID != "" {
		req.Header.Set("X-Parent-Workflow-ID", parentWorkflowID)
	}

	resp, err := client.Do(req)
	if err != nil {
		logger.Debug("Tool selection request failed", zap.Error(err))
		return nil
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		logger.Debug("Tool selection returned non-2xx status", zap.Int("status", resp.StatusCode))
		return nil
	}

	// Parse response: { selected_tools: [...], calls: [{tool_name, parameters}...] }
	// 解析响应：{ selected_tools: [...], calls: [{tool_name, parameters}...] }
	var sel struct {
		SelectedTools []string         `json:"selected_tools"`
		Calls         []map[string]any `json:"calls"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&sel); err != nil {
		logger.Debug("Failed to decode tool selection response", zap.Error(err))
		return nil
	}

	// Transform calls into agent-core format: [{"tool": name, "parameters": {...}}]
	// 把 calls 转成 agent-core 格式：[{"tool": name, "parameters": {...}}]
	out := make([]map[string]any, 0, len(sel.Calls))
	allow := map[string]struct{}{}
	for _, t := range availableTools {
		allow[t] = struct{}{}
	}
	for _, c := range sel.Calls {
		name, _ := c["tool_name"].(string)
		if name == "" {
			continue
		}
		// Enforce role/allowlist from orchestrator
		// 落实 orchestrator 的 role/allowlist 限制
		if len(allow) > 0 {
			if _, ok := allow[name]; !ok {
				continue
			}
		}
		params, _ := c["parameters"].(map[string]any)
		out = append(out, map[string]any{
			"tool":       name,
			"parameters": params,
		})
	}

	logger.Info("Tool selection completed",
		zap.Int("num_tools", len(out)),
		zap.String("query", query),
	)
	return out
}

// getenv returns env var or default
// getenv 返回环境变量或默认值。
func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// getenvInt returns integer env var or default
// getenvInt 返回整型环境变量或默认值。
func getenvInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// emitAgentThinkingEvent emits a human-readable thinking event
// emitAgentThinkingEvent 发出可读的 thinking 事件。
func emitAgentThinkingEvent(ctx context.Context, input AgentExecutionInput) {
	if info := activity.GetInfo(ctx); info.WorkflowExecution.ID != "" {
		// Determine the correct workflow ID for streaming (prefer parent)
		// 确定用于 streaming 的正确 workflow ID（优先父级）
		wfID := ""
		if input.ParentWorkflowID != "" {
			wfID = input.ParentWorkflowID
		} else if input.Context != nil {
			if p, ok := input.Context["parent_workflow_id"].(string); ok && p != "" {
				wfID = p
			}
		}
		if wfID == "" {
			wfID = info.WorkflowExecution.ID
		}

		// Best-effort role extraction for observability
		// 尽力提取 role，用于可观测性
		role := roleFromContext(input.Context)

		message := fmt.Sprintf("Thinking: %s", truncateQuery(input.Query, MaxThinkingChars))
		eventData := EmitTaskUpdateInput{
			WorkflowID: wfID,
			EventType:  StreamEventAgentThinking,
			AgentID:    input.AgentID,
			Message:    message,
			Timestamp:  time.Now(),
		}
		activity.RecordHeartbeat(ctx, eventData)
		// Also publish to Redis Streams for SSE (use parent workflow ID when available)
		// 同时发布到 Redis Streams 供 SSE 使用（有父 workflow ID 时用它）
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: eventData.WorkflowID,
			Type:       string(eventData.EventType),
			AgentID:    eventData.AgentID,
			Message:    eventData.Message,
			Payload: map[string]any{
				"role": role,
			},
			Timestamp: eventData.Timestamp,
		})
	}
}

// emitToolSelectionEvent emits events for selected tools
// emitToolSelectionEvent 为选中的 tool 发出事件。
func emitToolSelectionEvent(ctx context.Context, input AgentExecutionInput, toolCalls []map[string]any) {
	if info := activity.GetInfo(ctx); info.WorkflowExecution.ID != "" {
		// Determine the correct workflow ID for streaming (prefer parent)
		// 确定用于 streaming 的正确 workflow ID（优先父级）
		wfID := ""
		if input.ParentWorkflowID != "" {
			wfID = input.ParentWorkflowID
		} else if input.Context != nil {
			if p, ok := input.Context["parent_workflow_id"].(string); ok && p != "" {
				wfID = p
			}
		}
		if wfID == "" {
			wfID = info.WorkflowExecution.ID
		}

		// Best-effort role extraction for observability
		// 尽力提取 role，用于可观测性
		role := roleFromContext(input.Context)

		for _, call := range toolCalls {
			toolName, _ := call["tool"].(string)
			if toolName == "" {
				continue
			}
			message := humanizeToolCall(toolName, call["parameters"])
			eventData := EmitTaskUpdateInput{
				WorkflowID: wfID,
				EventType:  StreamEventToolInvoked,
				AgentID:    input.AgentID,
				Message:    message,
				Timestamp:  time.Now(),
			}
			activity.RecordHeartbeat(ctx, eventData)
			// Also publish to Redis Streams for SSE (use parent workflow ID when available)
			// 同时发布到 Redis Streams 供 SSE 使用（有父 workflow ID 时用它）
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: eventData.WorkflowID,
				Type:       string(eventData.EventType),
				AgentID:    eventData.AgentID,
				Message:    eventData.Message,
				Payload: map[string]any{
					"tool": toolName,
					"role": role,
				},
				Timestamp: eventData.Timestamp,
			})
		}
	}
}

// humanizeToolCall creates a human-readable description of a tool invocation
// humanizeToolCall 生成 tool 调用的可读描述。
func humanizeToolCall(toolName string, params any) string {
	paramsMap, _ := params.(map[string]any)

	switch toolName {
	case "web_search":
		if query, ok := paramsMap["query"].(string); ok {
			return fmt.Sprintf("Looking this up: '%s'", truncateQuery(query, 50))
		}
		return "Looking this up"
	case "calculator":
		if expr, ok := paramsMap["expression"].(string); ok {
			return fmt.Sprintf("Doing the math: %s", expr)
		}
		return "Doing the math"
	case "python_code", "code_executor", "python_executor":
		return "Running some code"
	case "read_file", "file_reader":
		if path, ok := paramsMap["path"].(string); ok {
			return fmt.Sprintf("Opening file: %s", path)
		}
		return "Opening a file"
	case "web_fetch":
		if url, ok := paramsMap["url"].(string); ok {
			return fmt.Sprintf("Fetching: %s", truncateURL(url))
		}
		return "Fetching a page"
	case "code_reader":
		return "Reviewing code"
	case "file_list":
		return "Listing files"
	case "file_write":
		return "Saving to file"
	case "page_screenshot":
		return "Taking a screenshot"
	case "browser":
		return "Using the browser"
	default:
		return fmt.Sprintf("Using %s", humanizeToolName(toolName))
	}
}

// truncateQuery truncates a query to a specified length (UTF-8 safe)
// truncateQuery 把 query 截断到指定长度（UTF-8 安全）。
func truncateQuery(query string, maxLen int) string {
	runes := []rune(query)
	if len(runes) <= maxLen {
		return query
	}
	return string(runes[:maxLen-3]) + "..."
}

// truncateURL shortens a URL for display (UTF-8 safe)
// truncateURL 缩短 URL 以便展示（UTF-8 安全）。
func truncateURL(url string) string {
	runes := []rune(url)
	if len(runes) <= 50 {
		return url
	}
	// Try to preserve domain by cutting at query parameter boundary
	// 尝试在 query 参数边界处截断以保留域名
	if idx := strings.Index(url, "?"); idx > 0 {
		runesBeforeQuery := []rune(url[:idx])
		if len(runesBeforeQuery) < 50 {
			return url[:idx] + "?..."
		}
	}
	// Otherwise truncate at character boundary
	// 否则按字符边界截断
	return string(runes[:47]) + "..."
}

// validateForcedToolParams checks that required parameters are present for a forced tool call.
// Returns false if the tool has known required params that are missing or empty.
// validateForcedToolParams 检查强制 tool 调用所需的参数是否齐备。
// 若该 tool 有已知必需参数但缺失或为空，返回 false。
func validateForcedToolParams(toolName string, params map[string]any) bool {
	switch toolName {
	case "web_search":
		q, ok := params["query"].(string)
		return ok && strings.TrimSpace(q) != ""
	case "python_executor":
		code, ok := params["code"].(string)
		return ok && strings.TrimSpace(code) != ""
	case "calculator":
		expr, ok := params["expression"].(string)
		return ok && strings.TrimSpace(expr) != ""
	case "code_executor":
		p, hasPath := params["wasm_path"].(string)
		b, hasBase64 := params["wasm_base64"].(string)
		return (hasPath && strings.TrimSpace(p) != "") || (hasBase64 && strings.TrimSpace(b) != "")
	default:
		// Unknown tools: trust decomposition. The purpose of this function is to
		// catch known tools with missing required params, not reject unknown tools.
		// 未知 tool：信任分解阶段。本函数的目的是
		// 捕获已知 tool 缺参的情况，而不是拒绝未知 tool。
		return true
	}
}
