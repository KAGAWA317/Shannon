/*
[CH07][导读] 这个 activity 是 Go 侧唯一跨进程去要摘要的地方：发一次 HTTP、做一次正则脱敏、写一条向量，然后把结果连错误一起塞进返回值。
 1. 角色：把历史交给 llm-service 的 /context/compress，拿回摘要，再写进向量库的 summaries 集合。
 2. 必看：83 行的 8 秒超时、101 行的非 2xx 处理（返回错误字段而不是 error）、160 行的载荷、114 行的脱敏。
 3. 可跳过：202 行起的脱敏正则表，七条规则照表扫一眼即可。
 4. 上下游：上游是各策略 workflow 的 activity 调用；下游是 Python 的 /context/compress 与 Qdrant。
*/
package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/embeddings"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/interceptors"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/vectordb"
	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.uber.org/zap"
)

// CompressContextInput requests summary for long conversation history
// CompressContextInput 用于为过长的对话历史请求一份 summary。
type CompressContextInput struct {
	SessionID string `json:"session_id"`
	TenantID  string `json:"tenant_id,omitempty"`
	// History messages as pairs: {role, content}
	// History 为消息列表，每条消息包含 role 与 content 字段。
	History      []map[string]string `json:"history"`
	TargetTokens int                 `json:"target_tokens"`
	// Parent workflow ID for unified event streaming
	// 父 workflow ID，用于统一 event stream 归属。
	ParentWorkflowID string `json:"parent_workflow_id,omitempty"`
}

// CompressContextResult returns the summary and persistence status
// CompressContextResult 返回 summary 及其持久化状态。
type CompressContextResult struct {
	Summary          string `json:"summary"`
	Stored           bool   `json:"stored"`
	Error            string `json:"error,omitempty"`
	OriginalTokens   int    `json:"original_tokens,omitempty"`   // Token count before compression 注：压缩前的 token 数
	CompressedTokens int    `json:"compressed_tokens,omitempty"` // Token count after compression 注：压缩后的 token 数
}

// CompressAndStoreContext summarizes history via llm-service and stores it in Qdrant
// CompressAndStoreContext 通过 llm-service 生成 history 的 summary，并存入 Qdrant。
func CompressAndStoreContext(ctx context.Context, in CompressContextInput) (CompressContextResult, error) {
	// Use activity logger for Temporal correlation
	// 用 activity logger，便于 Temporal 侧关联日志。
	activity.GetLogger(ctx).Info("Compressing context", "session_id", in.SessionID, "history_length", len(in.History))
	logger := zap.L()
	if len(in.History) == 0 {
		return CompressContextResult{Summary: "", Stored: false}, nil
	}

	// Mark compression triggered
	// 标记已触发 compression。
	metrics.CompressionEvents.WithLabelValues("triggered").Inc()

	// Estimate original tokens from history
	// 估算 history 的原始 token 数。
	originalTokens := 0
	for _, msg := range in.History {
		if content, ok := msg["content"]; ok {
			// Conservative estimate: ~4 chars per token
			// 保守估算：约 4 个字符对应 1 个 token。
			originalTokens += len(content) / 4
		}
	}
	// Add overhead for formatting
	// 追加格式化带来的额外开销。
	originalTokens += len(in.History) * 5

	// Call llm-service /context/compress
	// 调用 llm-service 的 /context/compress。
	base := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	/*
		[CH07][→下一站] 这是 Go 侧唯一一次为「整理上下文」而发起的跨服务调用，请求体只有两个字段：历史与目标大小。
		  1. 跨边界：历史被转成「角色/内容」的对象数组，目标大小是窗口乘 0.375 的整数；响应只读摘要一个字段，其它（节省的 token、用量）全部丢掉。
		  2. 下一站：python/llm-service/llm_service/api/context.py::compress_context —— 它只取最后 20 条消息，用最小档模型生成摘要，再用 64 到 2000 的目标上限做参数校验。
		  3. 注意：请求头只在有父 workflow 时才带 workflow 标识；没有它，这次摘要调用在追踪里是孤立的一跳。
	*/
	url := base + "/context/compress"
	reqBody := map[string]any{
		"messages":      in.History,
		"target_tokens": in.TargetTokens,
	}
	buf, _ := json.Marshal(reqBody)
	/*
		[CH07][★核心] 摘要请求只给 8 秒，而它要跑一次完整的模型生成——这个预算比任何一次普通模型调用都短。
		 1. 事实：客户端超时 8 秒，走的是带 workflow 标识的传输层；Activity 本身是 3 分钟超时、重试两次，所以超时之后 Temporal 会再发一次，每次都重新生成。
		 2. 后果：模型稍慢（长历史加小模型排队）就必然超时，返回一个错误串，workflow 只看到「没有摘要」，静默跳过。
		 3. 成本：重试两次意味着最多三次完整摘要调用，全部失败后什么也没留下，而每次调用都已经花了 token。
		 4. 规避：摘要用独立的、更长的超时（比如 60 秒）并配心跳；或者异步化——先返回，摘要后台生成。
	*/
	client := &http.Client{Timeout: 8 * time.Second, Transport: interceptors.NewWorkflowHTTPRoundTripper(nil)}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(buf))
	if err != nil {
		return CompressContextResult{Summary: "", Stored: false, Error: err.Error()}, nil
	}
	req.Header.Set("Content-Type", "application/json")
	if in.ParentWorkflowID != "" {
		req.Header.Set("X-Parent-Workflow-ID", in.ParentWorkflowID)
	}
	resp, err := client.Do(req)
	if err != nil {
		logger.Warn("Context compress HTTP error", zap.Error(err))
		return CompressContextResult{Summary: "", Stored: false, Error: err.Error()}, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		logger.Warn("Context compress non-2xx", zap.Int("status", resp.StatusCode))
		metrics.CompressionEvents.WithLabelValues("failed").Inc()
		/*
			[CH07][!坑点] 非 2xx 不返回 error，而是把状态码塞进结果字段——Temporal 认为这次 Activity 成功了，不会重试，调用方也拿不到异常。
			  1. 事实：只有网络层错误才走 error 分支，HTTP 的 4xx 与 5xx 全部走这里；返回的 error 是空。
			  2. 静默后果：422（参数校验失败）、500（provider 挂了）、504（网关超时）在 workflow 眼里都是「压缩没产出」，只留一行 Warn；失败计数器会涨，但没人拿它告警。
			  3. 具体触发：Python 要求目标 token 在 64 到 2000 之间，而 Go 传的是窗口乘 0.375（medium 是 12000），FastAPI 直接 422——每次压缩都走这条路。
			  4. 规避：4xx 当永久失败（不重试但要报错），5xx 当可重试错误返回；错误要么进 Temporal，要么进一个能告警的指标，不能只进结构体字段。
		*/
		return CompressContextResult{Summary: "", Stored: false, Error: fmt.Sprintf("status_%d", resp.StatusCode)}, nil
	}
	var out struct {
		Summary string `json:"summary"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		metrics.CompressionEvents.WithLabelValues("failed").Inc()
		return CompressContextResult{Summary: "", Stored: false, Error: err.Error()}, nil
	}

	summary := out.Summary
	// Basic PII redaction for safety (best-effort)
	// 出于安全做基础 PII 脱敏，尽力而为。
	/*
		[CH07][!坑点] 隐私脱敏发生在模型已经读完原文之后——它保护的是向量库，不是这次调用。
		 1. 顺序：历史先原样发给 llm-service，模型看到全部邮箱、手机号、卡号；回来的摘要才过脱敏，然后写进向量库。
		 2. 正则的副作用：电话规则会把订单号、时间戳、版本号一起吃掉；IP 规则会把 1.2.3.4 这类版本号也替换掉，摘要里的关键数字可能变成占位符。
		 3. 覆盖范围：只管邮箱、电话、社保号、信用卡、IPv4、接口密钥、口令七类；姓名、地址、身份证号、护照号都不在列表里。
		 4. 业界做法：脱敏放在发送前（provider 的零保留模式或本地预处理），规则可配置而不是硬编码正则；这里的方向反了。
	*/
	summary = redactPII(summary)
	if summary == "" {
		// No summary produced; count as skipped
		// 未生成 summary，按跳过处理。
		metrics.CompressionEvents.WithLabelValues("skipped").Inc()
		return CompressContextResult{Summary: "", Stored: false, OriginalTokens: originalTokens}, nil
	}

	// Estimate compressed tokens from summary
	// 按 summary 估算压缩后的 token 数。
	compressedTokens := len(summary)/4 + 10 // Conservative estimate + overhead 注：保守估算 + 额外开销

	// Record compression ratio metric if we achieved compression
	// 真正压下来了就记录 compression ratio 指标。
	if originalTokens > 0 && compressedTokens > 0 {
		ratio := float64(originalTokens) / float64(compressedTokens)
		metrics.CompressionRatio.Observe(ratio)
		saved := originalTokens - compressedTokens
		if saved > 0 {
			metrics.CompressionTokensSaved.Observe(float64(saved))
		}
		logger.Info("Context compression completed",
			zap.Int("original_tokens", originalTokens),
			zap.Int("compressed_tokens", compressedTokens),
			zap.Float64("compression_ratio", ratio),
		)
	}

	// Generate embedding for summary and upsert to Qdrant
	// 为 summary 生成 embedding 并 upsert 到 Qdrant。
	if svc := embeddings.Get(); svc != nil {
		if vdb := vectordb.Get(); vdb != nil {
			vec, err := svc.GenerateEmbedding(ctx, summary, "")
			if err != nil {
				logger.Warn("Embedding generation failed for summary", zap.Error(err))
				return CompressContextResult{
					Summary:          summary,
					Stored:           false,
					Error:            "embed_failed",
					OriginalTokens:   originalTokens,
					CompressedTokens: compressedTokens,
				}, nil
			}
			// Generate a deterministic summary ID for deduplication
			// 生成确定性的 summary ID，用于去重。
			summaryID := uuid.New().String()
			/*
				[CH07][★核心] 摘要的落点是向量库的一个点：向量是摘要本身的 embedding，载荷里带会话、租户、内容、时间与一个随机 id。
				 1. 字段：会话 id、租户 id、类型标记 summary、Unix 秒时间戳、摘要正文、随机生成的摘要 id；检索时按会话与租户过滤，按向量相似度排序。
				 2. 集合：配置里的 summaries（默认就叫 summaries）；如果它为空，写入会退到任务向量集合，而检索在它为空时直接返回空——写得进、读不回。
				 3. 前置条件：向量服务与向量库客户端都必须非空；随仓库发布的配置里向量库是关闭的，此时连 embedding 都不生成，直接返回未存储。
				 4. 重启影响：向量库是独立服务，重启 orchestrator 不影响已写入的摘要；但摘要不会回写会话历史，下一轮能不能用上取决于检索是否命中。
			*/
			payload := map[string]any{
				"session_id": in.SessionID,
				"tenant_id":  in.TenantID, // Add tenant_id for filtering 注：加 tenant_id 以便过滤
				// 带上 tenant_id 以便按租户过滤。
				"type":       "summary",
				"timestamp":  time.Now().Unix(),
				"content":    summary,   // Changed from "text" to "content" for consistency 注：由 "text" 改为 "content" 以保持一致
				// 字段由 "text" 改为 "content"，与其他写入保持一致。
				"summary_id": summaryID, // Add summary_id for dedup 注：加 summary_id 以便去重
				// 带 summary_id 以便去重。
			}
			if _, err := vdb.UpsertSummaryEmbedding(ctx, vec, payload); err != nil {
				logger.Warn("Qdrant upsert failed for summary", zap.Error(err))
				return CompressContextResult{
					Summary:          summary,
					Stored:           false,
					Error:            "upsert_failed",
					OriginalTokens:   originalTokens,
					CompressedTokens: compressedTokens,
				}, nil
			}
			return CompressContextResult{
				Summary:          summary,
				Stored:           true,
				OriginalTokens:   originalTokens,
				CompressedTokens: compressedTokens,
			}, nil
		}
	}

	// If no vectordb/embeddings, return summary without storage
	// 没有 vectordb/embeddings 时只返回 summary，不做存储。
	return CompressContextResult{
		Summary:          summary,
		Stored:           false,
		OriginalTokens:   originalTokens,
		CompressedTokens: compressedTokens,
	}, nil
}

// redactPII performs comprehensive PII redaction on summaries
// redactPII 对 summary 做较全面的 PII 脱敏。
func redactPII(s string) string {
	if s == "" {
		return s
	}

	// Email addresses
	// 邮箱地址
	emailRe := regexp.MustCompile(`(?i)[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}`)
	s = emailRe.ReplaceAllString(s, "[REDACTED_EMAIL]")

	// Phone numbers (various formats)
	// 电话号码（多种格式）。
	phoneRe := regexp.MustCompile(`(?i)(\+?\d[\d\s\-()]{8,}\d)`)
	s = phoneRe.ReplaceAllString(s, "[REDACTED_PHONE]")

	// SSN (US Social Security Numbers)
	// SSN（美国社会安全号）。
	ssnRe := regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)
	s = ssnRe.ReplaceAllString(s, "[REDACTED_SSN]")

	// Credit card numbers (basic pattern)
	// 信用卡号（基础模式）。
	ccRe := regexp.MustCompile(`\b(?:\d{4}[-\s]?){3}\d{4}\b`)
	s = ccRe.ReplaceAllString(s, "[REDACTED_CC]")

	// IP addresses (IPv4)
	// IP 地址（IPv4）
	ipRe := regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
	s = ipRe.ReplaceAllString(s, "[REDACTED_IP]")

	// API keys and tokens (common patterns)
	// API key 与 token（常见模式）。
	apiKeyRe := regexp.MustCompile(`(?i)\b(api[_-]?key|apikey|access[_-]?token|bearer|token)[\s:=]+[\w-]{20,}\b`)
	s = apiKeyRe.ReplaceAllString(s, "[REDACTED_API_KEY]")

	// Passwords and secrets (when explicitly mentioned)
	// 密码与密钥（显式出现时）。
	secretRe := regexp.MustCompile(`(?i)\b(password|secret|pwd|passwd)[\s:=]+\S{8,}\b`)
	s = secretRe.ReplaceAllString(s, "[REDACTED_SECRET]")

	return s
}
