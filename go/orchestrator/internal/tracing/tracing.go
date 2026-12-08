/*
[CH22][导读] 这个文件是 Go 侧 trace 能力的全部：初始化一个 provider，提供三个辅助函数，别指望它有更多。
 1. 角色：把 OTLP exporter 与全局 provider 接起来，然后给出「建 span」「把当前 span 写成请求头」「从请求头解析出 ID」三件工具。
 2. 必看：初始化里对「关闭态」的处理、StartHTTPSpan 的属性与 nil 兜底、以及它没有配置采样器这件事。
 3. 可跳过：W3CTraceparent 与 ParseTraceparent 这对纯字符串函数，格式细节不影响链路是否成立。
 4. 上下游：上游是进程启动时的配置装配，下游只有 embedding 与向量库两个 HTTP 客户端真正在用，gRPC 与 workflow 侧没有调用点。
*/
package tracing

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/semconv/v1.27.0"
	oteltrace "go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

var tracer oteltrace.Tracer

// Config holds tracing configuration
// Config 保存 tracing 配置
type Config struct {
	Enabled      bool   `mapstructure:"enabled"`
	ServiceName  string `mapstructure:"service_name"`
	OTLPEndpoint string `mapstructure:"otlp_endpoint"`
}

// Initialize sets up minimal OTLP tracing
// Initialize 建立最小化的 OTLP tracing
/*
[CH22][!避坑] 平时接 OTel 最容易写成「enabled 才创建 tracer」，结果所有 Start 辅助函数在关闭态解引用空指针，而且只在没配 collector 的环境炸。
 1. 这段在判断 enabled 之前就先拿了一个 tracer 句柄，关闭时直接返回，句柄照样可用——建 span 变成空操作而不是崩溃。
 2. 收益是配置开关不再等于崩溃开关：默认部署（不接 collector）反而是最常被走到的路径，也是测试环境唯一会走的路。
 3. 代价是关闭态下没人提醒你 trace 没生效，只有启动时那条 Info 日志；这属于可接受的取舍，因为观测缺失不该阻断启动。
*/
func Initialize(cfg Config, logger *zap.Logger) error {
	// Always initialize a tracer handle, even if provider is disabled.
	// This ensures Start* helpers never panic when tracing is disabled.
	// 即使 provider 被禁用也始终初始化 tracer 句柄。
	// 这可确保 tracing 禁用时 Start* 辅助函数不会 panic。
	if cfg.ServiceName == "" {
		cfg.ServiceName = "shannon-orchestrator"
	}
	tracer = otel.Tracer(cfg.ServiceName)

	if !cfg.Enabled {
		logger.Info("Tracing disabled")
		return nil
	}

	// Default values
	// 默认值
	if cfg.OTLPEndpoint == "" {
		cfg.OTLPEndpoint = "localhost:4317"
	}

	// Create OTLP exporter
	// 创建 OTLP exporter
	exporter, err := otlptracegrpc.New(
		context.Background(),
		otlptracegrpc.WithEndpoint(cfg.OTLPEndpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return fmt.Errorf("failed to create OTLP exporter: %w", err)
	}

	// Create resource
	// 创建 resource
	res, err := resource.New(context.Background(),
		resource.WithAttributes(
			semconv.ServiceName(cfg.ServiceName),
			semconv.ServiceVersion("1.0.0"),
		),
	)
	if err != nil {
		return fmt.Errorf("failed to create resource: %w", err)
	}

	// Create tracer provider
	// 创建 tracer provider
	tp := trace.NewTracerProvider(
		trace.WithBatcher(exporter),
		trace.WithResource(res),
	)

	// Set global tracer provider and keep tracer handle
	// 设置全局 tracer provider 并保留 tracer 句柄
	otel.SetTracerProvider(tp)
	tracer = otel.Tracer(cfg.ServiceName)

	logger.Info("Tracing initialized", zap.String("endpoint", cfg.OTLPEndpoint))
	return nil
}

// W3CTraceparent generates a W3C traceparent header value
// W3CTraceparent 生成 W3C traceparent 头值
/*
[CH22][跳过] 此处到文件末尾是两个纯字符串函数：一个把当前 span 拼成 traceparent 头，一个把请求头拆回三段，阅读时直接跳过。
 1. 唯一值得记的一点：它们手写了协议格式而不是用 propagator，且只认版本 00——手写格式的代价是将来协议一升级就得改代码，而 propagator 是库的事。
 2. 跳过不影响主线：链路能不能成立，取决于有没有人调用注入与提取，而不取决于这两个函数怎么写。
*/
func W3CTraceparent(ctx context.Context) string {
	span := oteltrace.SpanFromContext(ctx)
	if !span.SpanContext().IsValid() {
		return ""
	}

	sc := span.SpanContext()
	return fmt.Sprintf("00-%s-%s-%02x",
		sc.TraceID().String(),
		sc.SpanID().String(),
		sc.TraceFlags(),
	)
}

// InjectTraceparent adds W3C traceparent header to HTTP request
// InjectTraceparent 向 HTTP request 注入 W3C traceparent 头
/*
[CH22][→下一站] 注入函数只有一个真实用途：把当前 span 的上下文写进出站请求头，让下游服务有机会接上。
 1. 下一站：go/orchestrator/internal/embeddings/service.go :: generateEmbedding ｜ 跨边界字段变化：traceparent 头（版本-链路ID-spanID-标志位四段）。
 2. 同一模式还出现在 go/orchestrator/internal/vectordb/client.go 与 search.go：建 span、发请求、注入头，三行一套，可以对照着看。
*/
func InjectTraceparent(ctx context.Context, req *http.Request) {
	if traceparent := W3CTraceparent(ctx); traceparent != "" {
		req.Header.Set("traceparent", traceparent)
	}
}

// StartSpan creates a new span with the given name
// StartSpan 用给定名称创建新 span
func StartSpan(ctx context.Context, spanName string) (context.Context, oteltrace.Span) {
	return tracer.Start(ctx, spanName)
}

// StartHTTPSpan creates a span for HTTP operations with method and URL
// StartHTTPSpan 为 HTTP 操作创建带 method 与 URL 的 span
/*
[CH22][★核心] span 的创建边界只有一处：Go 进程发出站 HTTP 请求的那一刻；服务端收请求、workflow 推进、Redis 读写都不建 span。
 1. 这样切的收益是很低的接入成本——只包住两个 HTTP 客户端，就能看到「编排层调向量库/embedding 花了多久」，而这恰好是最容易变慢的外部依赖。
 2. 代价是主干不可见：一条用户请求从网关进来，经过 gRPC、Temporal、activity，再到 agent-core，中间没有任何 span，链路图上是几段互不相连的短线。
 3. 采样没有配置：provider 没传 Sampler，SDK 默认全采样，量一上来就只能靠 batch exporter 与后端兜着；这属于「先能看，再谈省」的默认状态。
 4. 状态归属：span 只活在这一次调用的 context 里，进程重启不影响；能不能拼成一条链，取决于上游有没有人把 traceparent 传进来。
*/
func StartHTTPSpan(ctx context.Context, method, url string) (context.Context, oteltrace.Span) {
	if tracer == nil {
		tracer = otel.Tracer("shannon-orchestrator")
	}
	spanName := fmt.Sprintf("HTTP %s", method)
	ctx, span := tracer.Start(ctx, spanName)
	span.SetAttributes(
		semconv.HTTPRequestMethodKey.String(method),
		semconv.URLFull(url),
	)
	return ctx, span
}

// ParseTraceparent parses W3C traceparent header
// ParseTraceparent 解析 W3C traceparent header
func ParseTraceparent(traceparent string) (traceID, spanID string, flags byte, valid bool) {
	parts := strings.Split(traceparent, "-")
	if len(parts) != 4 {
		return "", "", 0, false
	}

	version := parts[0]
	if version != "00" {
		return "", "", 0, false
	}

	traceID = parts[1]
	spanID = parts[2]

	var flagsInt int
	if _, err := fmt.Sscanf(parts[3], "%02x", &flagsInt); err != nil {
		return "", "", 0, false
	}
	flags = byte(flagsInt)

	return traceID, spanID, flags, true
}
