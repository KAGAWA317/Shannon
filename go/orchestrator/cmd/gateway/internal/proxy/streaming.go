package proxy

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"go.uber.org/zap"
)

// StreamingProxy handles reverse proxying to the admin server for SSE/WebSocket
// StreamingProxy 负责把 SSE/WebSocket 反向代理到 admin server
type StreamingProxy struct {
	proxy  *httputil.ReverseProxy
	target *url.URL
	logger *zap.Logger
}

// NewStreamingProxy creates a new streaming proxy
// NewStreamingProxy 创建新的 streaming proxy
func NewStreamingProxy(adminURL string, logger *zap.Logger) (*StreamingProxy, error) {
	target, err := url.Parse(adminURL)
	if err != nil {
		return nil, err
	}

	proxy := httputil.NewSingleHostReverseProxy(target)

	// Customize the proxy for SSE support
	// 为支持 SSE 定制该 proxy
	sp := &StreamingProxy{
		proxy:  proxy,
		target: target,
		logger: logger,
	}

	// Customize Director to rewrite paths and preserve headers
	// 定制 Director 以重写路径并保留头
	originalDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		originalDirector(req)

		// Rewrite paths: /api/v1/stream/sse -> /stream/sse, /api/v1/blob/* -> /blob/*
		// 重写路径：/api/v1/stream/sse -> /stream/sse，/api/v1/blob/* -> /blob/*
		/*
			[CH06][导读] 网关不生产也不理解事件：它只改路径、摘掉 query 里的凭证、把 flush 拉到最急——SSE 能不能实时，一半取决于这里的 FlushInterval。
			 1. 角色：浏览器与 admin server 之间的透明管道，专服 SSE 与 /blob/ 两类请求。鉴权在 main.go 的 authMiddleware 就做完了，这里只负责削掉 /api/v1 前缀再转发。
			 2. 必看：Director（路径改写加 token/api_key 剥离，注意剥的是 query——EventSource 不能自定义 header，凭证只能放 URL）、ModifyResponse（对 text/event-stream 补 no-cache 与 X-Accel-Buffering，最后一头是给 nginx 看的）、FlushInterval = -1（SSE 实时性总开关，改成任何正数就退化成攒批下发）。
			 3. 可跳过：从 isWebSocketRequest 到文件尾整段跳过——handleWebSocket 只是把请求原样交给同一个 ReverseProxy，没有任何 WebSocket 专属逻辑，名字比实现大。
			 4. 上下游：上游 cmd/gateway/main.go 的 /api/v1/stream/sse 与 GET /api/v1/blob/ 路由 → 本文件 → 下游 httpapi/streaming.go::handleSSE 与 ::handleBlobFetch。
		*/
		req.URL.Path = strings.Replace(req.URL.Path, "/api/v1/stream", "/stream", 1)
		req.URL.Path = strings.Replace(req.URL.Path, "/api/v1/blob", "/blob", 1)

		// Don't forward auth query params upstream (they may appear in logs).
		// Gateway auth middleware validates them before proxying.
		// 不要把 auth query 参数转发到上游（它们可能进入日志）；gateway 的 auth middleware 在代理前已完成校验。
		q := req.URL.Query()
		changed := false
		/*
			[CH06][→下一站] 这里把 token 与 api_key 从 query 里删掉再转发，理由是可能进日志——鉴权已在网关中间件完成，上游不需要也不该看到。
			 1. 注意它删的是 query，不是 header：Authorization 头会原样透传。EventSource 不能自定义 header，所以浏览器只能把凭证放 query，这个剥离就是为 EventSource 兜底。
			 2. 下一站：go/orchestrator/internal/httpapi/streaming.go —— 代理把请求送到之后，真正决定从哪条消息开始推的逻辑在那边。
		*/
		if q.Has("token") {
			q.Del("token")
			changed = true
		}
		if q.Has("api_key") {
			q.Del("api_key")
			changed = true
		}
		if changed {
			req.URL.RawQuery = q.Encode()
		}

		// Preserve important headers
		// 保留重要的头
		req.Host = target.Host

		// Log proxy request
		// 记录代理 request 日志
		logger.Debug("Proxying streaming request",
			zap.String("original_path", req.URL.Path),
			zap.String("target", target.String()),
		)
	}

	// Customize ModifyResponse to ensure SSE works properly
	// 定制 ModifyResponse 以确保 SSE 正常工作
	proxy.ModifyResponse = func(resp *http.Response) error {
		// Ensure proper headers for SSE
		// 为 SSE 补齐必要的头
		if strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
			resp.Header.Set("Cache-Control", "no-cache")
			resp.Header.Set("Connection", "keep-alive")
			resp.Header.Set("X-Accel-Buffering", "no")
		}

		// CORS headers handled by CORS middleware, not here
		// CORS 头由 CORS 中间件处理，不在此处

		return nil
	}

	// Set FlushInterval to 0 for immediate flushing (important for SSE)
	// FlushInterval 设为 -1 表示立即 flush（对 SSE 至关重要）。
	/*
		[CH06][★核心] FlushInterval 设为 -1 是整条 SSE 链路上最关键的一行配置：负值表示每个 Write 立刻 flush，不做任何攒批。
		 1. 机制：Go 的 ReverseProxy 默认会把响应字节缓冲到一定量再写出；对普通 JSON 无所谓，对 SSE 就是事件都产生了但浏览器看不到。改成 -1 后每个事件帧独立下发，配合 admin server 侧 WriteTimeout 置 0 才能长连。
		 2. 配套改动：ModifyResponse 里对 text/event-stream 补 Cache-Control、Connection 与 X-Accel-Buffering 三个头，最后一个是给 nginx 看的，告诉它别再缓冲一层。
		 3. 代价：一帧一次系统调用，高频 LLM_PARTIAL 下 syscall 数量显著上升；这是用 CPU 换延迟的典型取舍，也是为什么高频增量事件不值得落库（见 shouldPersistEvent 对 LLM_PARTIAL 的排除）。
		 4. 业界对照：OpenAI 的流式响应同样要求中间层禁用压缩与缓冲；任何一层（CDN、nginx、服务网格）偷偷攒批，都会让实时退化成一秒一批，而客户端无从察觉。
	*/
	proxy.FlushInterval = -1 // Negative value means flush immediately 注：负值表示立即 flush

	return sp, nil
}

// ServeHTTP handles the HTTP request
// ServeHTTP 处理 HTTP request
func (sp *StreamingProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Check if this is a WebSocket upgrade request
	// 判断是否为 WebSocket 升级 request
	if sp.isWebSocketRequest(r) {
		sp.handleWebSocket(w, r)
		return
	}

	// Handle as regular HTTP/SSE request
	// 按普通 HTTP/SSE request 处理
	sp.proxy.ServeHTTP(w, r)
}

// isWebSocketRequest checks if the request is for WebSocket upgrade
// isWebSocketRequest 判断该 request 是否为 WebSocket 升级请求
/*
[CH06][跳过] 从这里到文件尾整段可以跳过：WebSocket 分支只是把请求原样交给同一个 ReverseProxy。
 1. 它没有专属握手、没有独立缓冲参数，isWebSocketRequest 只判 Upgrade 头是否等于 websocket——名字比实现大。
 2. 真正影响 SSE 的只有三处，都在前面：Director 改路径与摘凭证、ModifyResponse 补三个头、FlushInterval = -1。
*/
func (sp *StreamingProxy) isWebSocketRequest(r *http.Request) bool {
	return strings.ToLower(r.Header.Get("Upgrade")) == "websocket"
}

// handleWebSocket handles WebSocket proxy
func (sp *StreamingProxy) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	// WebSocket requires special handling
	// For simplicity, we'll use the default proxy which handles WebSocket
	// WebSocket 需要特殊处理；为简单起见，直接使用默认 proxy（它已支持 WebSocket）。
	sp.proxy.ServeHTTP(w, r)
}
