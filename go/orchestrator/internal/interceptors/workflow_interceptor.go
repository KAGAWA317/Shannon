package interceptors

import (
	"context"
	"net/http"

	"go.temporal.io/sdk/activity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// WorkflowHTTPRoundTripper adds workflow metadata to outgoing HTTP requests
// WorkflowHTTPRoundTripper 为出站 HTTP request 附加 workflow metadata
type WorkflowHTTPRoundTripper struct {
	base http.RoundTripper
}

// NewWorkflowHTTPRoundTripper creates a new HTTP interceptor that adds workflow metadata
// NewWorkflowHTTPRoundTripper 创建注入 workflow metadata 的 HTTP 拦截器
func NewWorkflowHTTPRoundTripper(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return &WorkflowHTTPRoundTripper{base: base}
}

// RoundTrip implements http.RoundTripper and injects workflow headers
// RoundTrip 实现 http.RoundTripper 并注入 workflow 相关头
func (w *WorkflowHTTPRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	// Check if we're running in an activity context
	// Handle panic gracefully if not in Temporal context (e.g., during tests)
	// 检查是否运行在 activity context 中
	// 不在 Temporal context 时（如测试中）优雅处理 panic
	func() {
		// [SG2:go6.icpt.http-recover] 取 activity 信息会 panic，所以 HTTP 这条路径把它包进立即执行函数并用 recover 吞掉：不在 Temporal 里就当作没有标识，照常发出站请求。
		// 取舍是出站头属于旁路增强，缺元数据应当表现为「少两个头」而不是把整个 HTTP 客户端带崩；代价是真正配错环境时没有任何提示，只能从下游收到空头反推。
		// gRPC 那两个拦截器没有这层保护：同一个 activity.GetInfo 直接调用，非 Temporal 环境照样 panic——保护只覆盖 RoundTripper，别按「全链路都兜住了」理解。
		defer func() {
			if r := recover(); r != nil {
				// Not in activity context, continue without headers
				// 不在 activity context，不添加头继续执行
			}
		}()

		// [SG2:go6.icpt.metadata-exec-id-only] 跨边界元数据的唯一来源是 activity 上下文，而它只给执行标识、不给身份：workflow id 与 run id 进头，租户、用户、会话一个都没有。
		// 收益是拦截器无状态，不碰数据库也不碰认证服务，任何 activity 零成本拿标识；代价是身份只能走载荷，某个 activity 忘了塞租户字段，下游就不知道在为谁干活且不会报错。
		info := activity.GetInfo(req.Context())
		if info.WorkflowExecution.ID != "" {
			// Add workflow ID and run ID headers
			// 添加 workflow ID 与 run ID 头
			// [SG2:go6.icpt.two-headers-no-tenant] 「跨边界传什么」被简化成两个标识：workflow id 与 run id；租户、用户、会话都不在头上，执行层因此是天然匿名的。
			// 这么简化在 Go 侧自洽：归属校验靠 workflow id 反查 memo 就够；但下游任何按租户计费、限速、隔离缓存的需求都得回查映射表，图省事加共享缓存就是跨租户串数据。
			// 标准做法是把租户当一等字段随每次调用下发、接收侧缺失即拒；现在的形状把「能关联日志」当成了「能定归属」。
			req.Header.Set("X-Workflow-ID", info.WorkflowExecution.ID)
			req.Header.Set("X-Run-ID", info.WorkflowExecution.RunID)
		}
	}()

	return w.base.RoundTrip(req)
}

// WorkflowUnaryClientInterceptor adds workflow metadata to outgoing gRPC requests
// WorkflowUnaryClientInterceptor 为出站 gRPC request 附加 workflow metadata
func WorkflowUnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		// Add workflow metadata if available
// 若可用则附加 workflow 元数据
		info := activity.GetInfo(ctx)
		if info.WorkflowExecution.ID != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "x-workflow-id", info.WorkflowExecution.ID)
			ctx = metadata.AppendToOutgoingContext(ctx, "x-run-id", info.WorkflowExecution.RunID)
		}

		// [SG2:go6.icpt.grpc-no-recover] gRPC 版是 activity 调 agent-core 的实际通道：无 recover 的 activity.GetInfo 直接取上下文，取不到就 panic，且只带 x-workflow-id 与 x-run-id 两个 metadata。
		// 与 HTTP 版的关键差别就是这层保护：RoundTripper 里包了 recover，这里没有，同一段代码在单测或普通进程里调用，HTTP 路径降级、gRPC 路径直接崩。
		// 租户缺席在这里成为事实：执行层收不到任何身份字段，按租户的隔离只能由调用方在载荷里自带，漏了就静默匿名执行。
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// WorkflowStreamClientInterceptor adds workflow metadata to outgoing gRPC streams
// WorkflowStreamClientInterceptor 为出站 gRPC stream 附加 workflow metadata
func WorkflowStreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		// Add workflow metadata if available
// 若可用则附加 workflow 元数据
		info := activity.GetInfo(ctx)
		if info.WorkflowExecution.ID != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "x-workflow-id", info.WorkflowExecution.ID)
			ctx = metadata.AppendToOutgoingContext(ctx, "x-run-id", info.WorkflowExecution.RunID)
		}

		return streamer(ctx, desc, cc, method, opts...)
	}
}
