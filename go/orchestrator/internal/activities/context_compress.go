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
	// [SG2:go6.compress.file-overview] 这个文件是 Go 侧唯一跨进程要摘要的地方：把历史发给 llm-service 的 /context/compress，拿回一段摘要，做一次正则脱敏，再写成向量库里的一个点；它不读会话也不回写历史。
	// 三处会改变结果：客户端超时 8 秒、非 2xx 只把状态码塞进结果字段、脱敏发生在模型读完原文之后；脱敏正则表在文件末尾，七条规则扫一眼即可。
	activity.GetLogger(ctx).Info("Compressing context", "session_id", in.SessionID, "history_length", len(in.History))
	// [SG2:go6.compress.single-cross-process] 这是 Go 侧唯一一处向 llm-service 要对话摘要的调用：一次 HTTP 打给 /context/compress，回来后对摘要做正则脱敏，再写一条向量，摘要与错误都塞进返回值。
	// 这个函数所有 return 的 error 都是 nil：HTTP 失败、非 2xx、解析失败只写 result.Error 与 Stored=false；调用方按 Summary（多数还看 Stored）决定是否采用，所以失败表现为「这次没压缩」，历史原样继续。
	// 脱敏作用于摘要本身，不只保护向量库：同一份脱敏后的文本也会作为 Summary 返回，被调用方拼进下一轮提示词；发给 Python 的原文没有脱敏。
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
	// [SG2:go6.compress.request-body] 请求体只有两个字段：messages 直接就是输入里的历史对象数组，target_tokens 是窗口乘 0.375 取整；响应只解码 summary 一个字段，tokens_saved 与 model_used 全部丢掉。
	// 0.375 让四个档位分别算出 3000、12000、48000、75000，而 Python 侧要求 64 到 2000，全部超出、每次都被参数校验挡成 422；请求头只在有父 workflow 时才带标识，没有它这次调用在追踪里是孤立的一跳。
	url := base + "/context/compress"
	reqBody := map[string]any{
		"messages":      in.History,
		"target_tokens": in.TargetTokens,
	}
	buf, _ := json.Marshal(reqBody)
	// [SG2:go6.compress.eight-second-timeout] 客户端给这次摘要请求 8 秒，而它要跑一次完整的模型生成，比任何一次普通模型调用都短；活动本身是 3 分钟超时、重试两次，超时后 Temporal 会再发一次，每次都重新生成。
	// 模型稍慢（长历史加小档模型排队）就必然超时，返回一个错误串，上层只看到「没有摘要」；最多三次完整摘要调用白花 token，而这一层除了重试没有别的补救。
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
		// [SG2:go6.compress.non2xx-as-field] 非 2xx 不返回 error，只把 status_%d 塞进结果的 Error 字段，Temporal 因此认定这次活动成功、不会重试；调用方拿不到异常，只能从空摘要反推。
		// 只有网络层错误才走 error 分支；422、500、504 在 workflow 眼里都是「压缩没产出」，失败计数器会涨但没人拿它告警，而 target_tokens 超出 64 到 2000 的范围让每次请求都落在 422 上。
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
	// [SG2:go6.compress.redact-after-llm] 脱敏在模型读完原文之后：历史先原样发给 llm-service，模型看到全部邮箱、手机号、卡号，回来的摘要才过 redactPII 再写进向量库；它保护的是向量库，不是这次调用。
	// 正则会把订单号、时间戳、版本号一起吃掉，摘要里的关键数字可能变成占位符；覆盖只有邮箱、电话、社保号、信用卡、IPv4、接口密钥、口令七类，姓名、地址、身份证号都不在列表里。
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
			// [SG2:go6.compress.summary-point] 摘要在向量库里就是一个点：向量是摘要本身的 embedding，载荷带 session_id、tenant_id、type=summary、Unix 秒时间戳、正文与 summary_id；检索按会话与租户过滤，按相似度排序。
			// 上面那行注释说 summary_id 是「确定性 id 用于去重」，代码是 uuid.New()，真正的点 ID 在 UpsertSummaryEmbedding 里又生成一次，所以既不去重也按 id 找不到；摘要集合名为空时写入退到任务向量集合，检索那边为空则直接返回空。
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
