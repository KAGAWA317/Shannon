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

	// [SG2:gw2.proxy-no-errorhandler] 这里没有替换 ErrorHandler/ErrorLog：admin server 连不上时走默认实现——标准库 log 打一行、回 502，不经过注入的 zap logger。
	// 对 SSE 更麻烦的是响应已经开始的情况：连接直接断，客户端收不到 ERROR_OCCURRED 帧，只能靠 EventSource 重连去发现。
	// 于是「流断了」在这条链上没有统一的可观测点，排查要看容器 stdout，而不是应用日志。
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
	// [SG2:stream.proxy-role] 网关不生产事件：Director 只改路径（/api/v1/stream → /stream）并摘掉 query 里的凭证，真正的数据由 admin server 的 /stream/sse 产生。
	// 这里改错路径或保留凭证，表现分别是 404 与凭证进上游日志；SSE 的实时性另由 FlushInterval 决定。
	proxy.Director = func(req *http.Request) {
		originalDirector(req)

		// Rewrite paths: /api/v1/stream/sse -> /stream/sse, /api/v1/blob/* -> /blob/*
		// 重写路径：/api/v1/stream/sse -> /stream/sse，/api/v1/blob/* -> /blob/*
		req.URL.Path = strings.Replace(req.URL.Path, "/api/v1/stream", "/stream", 1)
		req.URL.Path = strings.Replace(req.URL.Path, "/api/v1/blob", "/blob", 1)

		// Don't forward auth query params upstream (they may appear in logs).
		// Gateway auth middleware validates them before proxying.
		// 不要把 auth query 参数转发到上游（它们可能进入日志）；gateway 的 auth middleware 在代理前已完成校验。
		q := req.URL.Query()
		changed := false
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
	// [SG2:ch.streaming.001] FlushInterval 设为 -1 是整条 SSE 链路上最关键的一行配置：负值表示每个 Write 立刻 flush，不做任何攒批。
	// 机制：Go 的 ReverseProxy 默认会把响应字节缓冲到一定量再写出；对普通 JSON 无所谓，对 SSE 就是事件都产生了但浏览器看不到。改成 -1 后每个事件帧独立下发，配合 admin server 侧 WriteTimeout 置 0 才能长连。
	// 配套改动：ModifyResponse 里对 text/event-stream 补 Cache-Control、Connection 与 X-Accel-Buffering 三个头，最后一个是给 nginx 看的，告诉它别再缓冲一层。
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
