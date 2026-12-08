/*
[CH26][导读] 这个文件很短，但它是本章的关键证据：跨进程时到底有什么被带出去，看这三段就够了。
 1. 角色：给 activity 里发出的 HTTP 与 gRPC 请求补上 workflow 标识，让下游能把一次调用对回某次执行。
 2. 必看：被带出去的字段清单、这些字段是从哪里取的、以及清单里没有的东西。
 3. 可跳过：HTTP 那个包装器里的异常保护细节，它只影响测试环境不 panic，与传递内容无关。
 4. 上下游：上游是 Temporal 的 activity 上下文，下游是 agent-core 与任意被 activity 调用的 HTTP 服务。
*/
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
		/*
			[CH26][!避坑] 从上下文里取 activity 信息，在非 Temporal 环境里会直接 panic——而这段代码也会被单元测试和普通进程调用。
			 1. 这里的写法是把它包进一个立即执行的函数，用 recover 吞掉 panic，取不到就当作没有标识，照常发请求。
			 2. 避开的是拦截器把整个 HTTP 客户端带崩：出站请求属于旁路增强，缺元数据应当表现为「少两个头」，而不是进程挂掉。
			 3. 代价是真正配错环境时没有任何提示，只能从下游收到的空头反推——这类静默降级要配一条日志才完整。
		*/
		defer func() {
			if r := recover(); r != nil {
				// Not in activity context, continue without headers
				// 不在 activity context，不添加头继续执行
			}
		}()

		/*
			[CH26][★核心] 跨边界元数据的唯一来源是 activity 上下文，它只提供执行标识，不提供身份——这是本章「租户会丢」的第一层原因。
			 1. 设计意图很清楚：下游要的是「这次调用属于哪个 workflow」，而不是「谁发起的」；前者用于关联日志，后者被认为应该由输入载荷携带。
			 2. 收益是拦截器无状态、不需要访问数据库或认证服务，任何一个 activity 都能零成本拿到标识。
			 3. 代价是身份只能走载荷：一旦某个 activity 忘了把租户字段塞进自己的输入结构体，下游就彻底不知道自己在为谁干活，而且不会报错。
		*/
		info := activity.GetInfo(req.Context())
		if info.WorkflowExecution.ID != "" {
			// Add workflow ID and run ID headers
			// 添加 workflow ID 与 run ID 头
			/*
				[CH26][!防学歪] 这里把「跨边界传什么」简化成了两个标识：workflow id 与 run id，租户、用户、会话都没有出现在头上。
				 1. 这么简化在当时是合理的：Go 侧的归属校验靠 workflow id 反查 memo 就够了，执行层也确实不需要知道租户。
				 2. 照抄的风险在下游：任何要在执行层或模型服务侧做「按租户计费、按租户限速、按租户隔离缓存」的需求，都会发现上游什么都没给，只能回查映射表；而一旦有人图省事在那层加一个共享缓存，就是跨租户串数据。
				 3. 标准做法是把租户当一等字段随每次调用下发，并在接收侧强制校验（缺失即拒），而不是靠「需要的时候再反查」。
			*/
			req.Header.Set("X-Workflow-ID", info.WorkflowExecution.ID)
			req.Header.Set("X-Run-ID", info.WorkflowExecution.RunID)
		}
	}()

	return w.base.RoundTrip(req)
}

// WorkflowUnaryClientInterceptor adds workflow metadata to outgoing gRPC requests
// WorkflowUnaryClientInterceptor 为出站 gRPC request 附加 workflow metadata
/*
[CH26][→下一站] gRPC 版本是 activity 调 agent-core 的实际通道，也是「租户消失」这件事真正发生的位置。
 1. 下一站：rust/agent-core/src/ :: 请求入口与执行上下文 ｜ 跨边界字段变化：只有 x-workflow-id 与 x-run-id，没有租户、没有用户、没有会话。
 2. 对照着看更清楚：Go 侧每次提交都把租户写进 memo 与输入结构体，而这里出站只带两个执行标识——所以执行层是天然匿名的，任何按租户的隔离都必须由调用方在载荷里自己带上。
*/
func WorkflowUnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		// Add workflow metadata if available
// 若可用则附加 workflow 元数据
		info := activity.GetInfo(ctx)
		if info.WorkflowExecution.ID != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "x-workflow-id", info.WorkflowExecution.ID)
			ctx = metadata.AppendToOutgoingContext(ctx, "x-run-id", info.WorkflowExecution.RunID)
		}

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
