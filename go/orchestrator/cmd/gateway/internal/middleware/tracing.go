/*
[CH22][导读] 名字叫 tracing，实际做的是「请求关联 ID 的分发与回显」，与 OTel 那套没有关系。
 1. 角色：从三种请求头里挑一个 ID，挑不到就自己生成，塞进请求上下文与响应头，然后放行。
 2. 必看：ID 的来源优先级、它被放进上下文的哪种容器、以及那条日志的级别。
 3. 可跳过：生成 ID 的两个小函数与 ServeHTTP 的占位实现，前者只是 UUID 去横线，后者是防误挂的空壳。
 4. 上下游：上游是 HTTP 入口的中间件链，下游是各 handler——但 handler 并不读这个上下文，真正跨服务时走的是另一条路。
*/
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
/*
[CH22][★核心] 一次请求的可观测生命周期在这里起步：先定 ID，再写响应头，再打日志，最后才进业务。
 1. 顺序有讲究：ID 必须在业务之前确定并回写响应头，这样即使 handler 超时或 panic，客户端拿到的响应里也有一个可以拿去报障的编号。
 2. 来源优先级是 traceparent → X-Trace-ID → X-Request-ID，前两个是链路标准，第三个是业界常见的请求号；取不到才自己生成，等于对上层的观测体系做兼容。
 3. 但它只写进请求上下文与响应头，不写进任何出站调用；上下文里用的是字符串键，标准库与静态检查都不认这种方式，跨进程时也没有任何东西会带上它。
*/
func (tm *TracingMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		/*
			[CH22][!防学歪] 这里拿到的只是一个「本地假 trace」：有 traceparent 就抄它的 trace-id，没有才现场生成 UUID，然后装进字符串键的上下文，只在响应头里露过一面。
			 1. 它不参与 OTel，不会被任何 span 引用；跨 gRPC 时携带的是浏览器原始 traceparent，自己生成的这个 ID 根本不过去；agent-core 侧也从来不做提取。
			 2. 照抄会得到「用户报障给你一个 X-Trace-ID，你在链路系统里搜不到、在日志里也搜不到」——那条请求日志还是 Debug 级，生产 logger 是 Info，压根不输出。
			 3. 标准做法只认一套上下文：入口用 propagator 从 traceparent 提取并起服务端 span，用强类型键向下传，gRPC、Temporal、HTTP 三处各注入一次；自造请求号可以留，但只能与 trace_id 并列，不能冒充它。
		*/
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
/*
[CH22][→下一站] 中间件只负责入口；想知道 ID 怎么过 gRPC 这一跳，要去看 handler 组 metadata 的地方。
 1. 下一站：go/orchestrator/cmd/gateway/internal/handlers/grpcmeta.go :: metadataFromRequest ｜ 跨边界字段变化：traceparent 原样抄进 gRPC metadata，不做改写、不新建 span。
 2. 对照点很直接：那边抄的是浏览器的头，这边生成的是自己的 ID，两条线在代码里没有任何交汇——这就是本章说的「关联 ID 不贯穿」的具体位置。
*/
func (tm *TracingMiddleware) extractTraceID(r *http.Request) string {
	// Check traceparent header (W3C Trace Context)
	// 检查 traceparent 头（W3C Trace Context）。
	if traceparent := r.Header.Get("traceparent"); traceparent != "" {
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
