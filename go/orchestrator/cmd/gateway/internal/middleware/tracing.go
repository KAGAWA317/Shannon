package middleware

import (
	"context"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

// TracingMiddleware provides distributed tracing support
// TracingMiddleware 提供分布式 tracing 支持
type TracingMiddleware struct {
	logger *zap.Logger
}

// NewTracingMiddleware creates a new tracing middleware
// NewTracingMiddleware 创建一个新的 tracing middleware
func NewTracingMiddleware(logger *zap.Logger) *TracingMiddleware {
	return &TracingMiddleware{
		logger: logger,
	}
}

// Middleware returns the HTTP middleware function
// Middleware 返回 HTTP middleware 函数
func (tm *TracingMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// [SG2:go6.gw.mw.trace-order] 可观测生命周期在中间件最前面定型：先算 traceID（取不到才生成）、再无条件新建 spanID、写进请求上下文与响应头、Debug 打一条日志，最后才 next.ServeHTTP。
		// 顺序的意义是 handler 即使 panic 或超时，客户端手里也已经拿到一个可报障的编号；代价是 spanID 从不继承上游 traceparent 的第三段，父子关系在这一跳就断了。
		// 那条请求日志是 Debug 级，而 main.go 用 zap.NewProduction（Info 起），生产环境根本不输出——响应头里的编号在服务端没有任何可检索的落点。
		ctx := r.Context()

		// Extract or generate trace ID
		// 提取或生成 trace ID
		traceID := tm.extractTraceID(r)
		if traceID == "" {
			traceID = tm.generateTraceID()
		}

		// Extract or generate span ID
		// 提取或生成 span ID
		spanID := tm.generateSpanID()

		// Add trace context to request context
		// 把 trace context 注入 request context
		ctx = context.WithValue(ctx, "trace_id", traceID)
		ctx = context.WithValue(ctx, "span_id", spanID)

		// Add trace headers to response
		// 给响应加上 trace 头
		w.Header().Set("X-Trace-ID", traceID)
		w.Header().Set("X-Span-ID", spanID)

		// Log request with trace context
		// 带 trace context 记录请求日志
		tm.logger.Debug("Request received",
			zap.String("trace_id", traceID),
			zap.String("span_id", spanID),
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.String("remote_addr", r.RemoteAddr),
		)

		// Continue with traced request
		// 继续处理带 trace 的请求
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// extractTraceID extracts trace ID from request headers
// extractTraceID 从请求头中提取 trace ID
func (tm *TracingMiddleware) extractTraceID(r *http.Request) string {
	// Check traceparent header (W3C Trace Context)
	// 检查 traceparent 头（W3C Trace Context）。
	if traceparent := r.Header.Get("traceparent"); traceparent != "" {
		// [SG2:go6.gw.mw.local-fake-trace] 这里拿到的是本地假 trace：有 traceparent 就抄它的 trace-id，没有才现场生成 UUID，然后只装进字符串键的上下文，只在 X-Trace-ID 响应头露一面。
		// 它不参与 OTel，没有任何 span 引用它；跨 gRPC 时 grpcmeta 抄的是浏览器原始 traceparent，自己生成的 ID 根本不过去，agent-core 侧也从不做提取。标准做法是入口用 propagator 提取并起服务端 span、强类型键下传、gRPC/Temporal/HTTP 各注入一次；自造请求号可以留，但不能占 trace_id 的位置。
		// [SG2:go6.gw.mw.extract-precedence] 取值优先级是 traceparent → X-Trace-ID → X-Request-ID；traceparent 只要求 split 后段数 ≥2 就取第二段，不校验版本号也不校验 32 位十六进制，后两个头原样采信——任何客户端都能自带 ID 让服务端照着回写响应头与日志，伪造与日志注入都没有闸。
		parts := strings.Split(traceparent, "-")
		if len(parts) >= 2 {
			return parts[1] // trace-id is the second part 注：trace-id 是第二部分
		}
	}

	// Check X-Trace-ID header (custom)
	// 检查 X-Trace-ID 头（自定义）
	if traceID := r.Header.Get("X-Trace-ID"); traceID != "" {
		return traceID
	}

	// Check X-Request-ID header (common alternative)
	// 检查 X-Request-ID 头（常见替代方案）
	if requestID := r.Header.Get("X-Request-ID"); requestID != "" {
		return requestID
	}

	return ""
}

// generateTraceID generates a new trace ID
// generateTraceID 生成新的 trace ID
func (tm *TracingMiddleware) generateTraceID() string {
	return strings.ReplaceAll(uuid.New().String(), "-", "")
}

// generateSpanID generates a new span ID
// generateSpanID 生成新的 span ID
func (tm *TracingMiddleware) generateSpanID() string {
	// Use a shorter ID for spans
	// span 使用更短的 ID。
	id := uuid.New()
	return strings.ReplaceAll(id.String()[:16], "-", "")
}

// ServeHTTP implements http.Handler interface
// ServeHTTP 实现 http.Handler 接口
func (tm *TracingMiddleware) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusNotImplemented)
	w.Write([]byte(`{"error":"Direct access not allowed"}`))
}
