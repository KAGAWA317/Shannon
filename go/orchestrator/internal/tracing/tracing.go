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
func Initialize(cfg Config, logger *zap.Logger) error {
	// Always initialize a tracer handle, even if provider is disabled.
	// This ensures Start* helpers never panic when tracing is disabled.
	// 即使 provider 被禁用也始终初始化 tracer 句柄。
	// 这可确保 tracing 禁用时 Start* 辅助函数不会 panic。
	if cfg.ServiceName == "" {
		// [SG2:go6.trace.scope-minimal] 这个文件是 Go 侧 trace 能力的全部：Initialize 建 provider，W3CTraceparent/InjectTraceparent/ParseTraceparent 三个字符串工具，StartSpan/StartHTTPSpan 两个建 span 入口。
		// 全仓调用点只有 internal/embeddings 与 internal/vectordb 四个文件：gRPC 服务端、workflow 与 activity、Redis 读写都不建 span，链路图天生是几段互不相连的短线。
		// tracer 句柄在判 Enabled 之前就取好，关闭时只提前 return、Start* 退化成空操作，不会解引用空指针；挪进 enabled 分支则会让所有 Start* 在没接 collector 的默认部署与测试环境里 panic。
		// [SG2:go6.trace.handle-before-enabled] tracer 句柄在判 Enabled 之前就取好了：otel.Tracer 返回的是可用句柄而不是 nil，关闭时只是提前 return，Start* 退化成空操作，不会解引用空指针。
		// 把创建挪进 enabled 分支就会反过来：所有 Start* 在关闭态 panic，而且只在没接 collector 的环境炸——默认部署正好是那条路，测试环境也是。
		// 代价是关闭态没人提醒 trace 没生效，只有启动时一行 Info；这是有意的取舍，观测缺失不该阻断启动，但排查「为什么没有链路」时它就是第一嫌疑人。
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
func W3CTraceparent(ctx context.Context) string {
	// [SG2:go6.trace.handwritten-w3c] 这两个纯字符串函数手写了 W3C 格式而不用 propagator：拼装恒发版本 00，解析要求恰好四段、版本必须是 00，标志位按 %02x 读，任何一项不符就判无效。
	// 手写的代价是协议升级要改代码，且解析比规范更严：未来版本的 traceparent 会被整条丢弃，链路在这里静默断开；反方向也窄——span 无效时 W3CTraceparent 返回空串，注入端于是什么都不设。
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
func InjectTraceparent(ctx context.Context, req *http.Request) {
	if traceparent := W3CTraceparent(ctx); traceparent != "" {
		// [SG2:go6.trace.inject-only-outbound] 注入函数只有一个用途：把当前 span 展开成 traceparent 写进出站 HTTP 请求头；span 无效时整头不设，而不是填一个占位值让下游误判。
		// 全仓就四组调用点，都是「建 span → 发请求 → 注入头」三行一套：embeddings 的两个 POST、vectordb 的 query/upsert/search；编排层没有 gRPC 或 Temporal 侧注入，网关那套是另抄入站头。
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
func StartHTTPSpan(ctx context.Context, method, url string) (context.Context, oteltrace.Span) {
	if tracer == nil {
		// [SG2:go6.trace.span-boundary-outbound] span 的创建边界只有出站 HTTP 那一刻：服务端收请求、workflow 推进、activity 执行、Redis 读写都不建 span，主干在链路图上因此不可见。
		// 收益是接入成本极低——只包两个 HTTP 客户端就能回答「调向量库/embedding 花了多久」，而这恰是最容易变慢的外部依赖；代价是能不能拼成一条链全看上游有没有传 traceparent。
		// provider 没传 Sampler，SDK 默认全采样，量一上来只能靠 batch exporter 与后端顶住；StartHTTPSpan 另有 tracer==nil 时新建句柄的分支，覆盖的只是「忘了 Initialize」这一种漏配。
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
