/*
[CH22][导读] 这个文件是 Rust 侧的观测装配：日志订阅器怎么建、要不要挂 OTel 层、上下文怎么进怎么出。
 1. 角色：启动时决定日志去哪（stdout 还是 collector），并提供一对函数把 traceparent 从头里取出、写回头里。
 2. 必看：可选层的挂法、没有 collector 时的降级分支，以及那两个导出函数在本仓有没有人调用。
 3. 可跳过：文件末尾的单元测试与关机函数，前者只验证初始化不 panic，后者是进程退出时的清理。
 4. 上下游：上游是 main 启动时的一次调用，下游是 HTTP 中间件与 LLM 客户端——但下游那两处目前都没接上。
*/
use opentelemetry::{global, trace::TracerProvider};
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::{trace, Resource};
use opentelemetry_semantic_conventions::resource::{SERVICE_NAME, SERVICE_VERSION};
use std::env;
use std::time::Duration;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::error::{AgentError, AgentResult};

/// Initialize OpenTelemetry tracing with OTLP exporter
/// 初始化 OpenTelemetry 追踪并配置 OTLP 导出器
/*
[CH22][★核心] 初始化做的是一个可选项拼装：日志层永远在，OTel 层取决于有没有配 endpoint，失败就整体降级而不是让进程起不来。
 1. 顺序：先建 exporter 与 provider，再把它包成订阅器的一层，最后一次性安装；这样日志与 trace 共用同一条管道，span 与日志行天然对齐。
 2. 过滤级别来自环境变量，默认只放本服务与 HTTP 框架的 info——这是控制日志体量的第一道闸，也是唯一一道。
 3. 状态归属：订阅器是进程级全局，装一次管一辈子；provider 关机时显式关掉，否则 batch exporter 里没发出去的 span 会随进程消失。
*/
pub fn init_tracing() -> AgentResult<()> {
    // Get configuration from environment
    // 从环境变量读取配置
    let service_name =
        env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "shannon-agent-core".to_string());
    let endpoint = env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| "http://localhost:4317".to_string());
    let enabled = env::var("OTEL_ENABLED")
        .unwrap_or_else(|_| "true".to_string())
        .parse::<bool>()
        .unwrap_or(true);

    if !enabled {
        // Just use basic tracing without OpenTelemetry
        // 仅使用基础 tracing，不接入 OpenTelemetry
        init_basic_tracing()?;
        return Ok(());
    }

    // Create OTLP exporter
    // 创建 OTLP 导出器
    let exporter = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint.clone())
        .with_timeout(Duration::from_secs(3))
        .build()
        .map_err(|e| AgentError::InternalError(format!("Failed to create exporter: {}", e)))?;

    // Build trace provider
    // 构建 trace provider
    let tracer_provider = trace::TracerProvider::builder()
        .with_resource(Resource::new(vec![
            opentelemetry::KeyValue::new(SERVICE_NAME, service_name.clone()),
            opentelemetry::KeyValue::new(SERVICE_VERSION, env!("CARGO_PKG_VERSION")),
        ]))
        .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
        .build();

    // Set global tracer provider
    // 设置全局 tracer provider
    global::set_tracer_provider(tracer_provider.clone());

    // Create OpenTelemetry layer for tracing-subscriber
    // 为 tracing-subscriber 创建 OpenTelemetry layer
    let otel_layer =
        tracing_opentelemetry::layer().with_tracer(tracer_provider.tracer("shannon-agent-core"));

    // Initialize tracing subscriber with OpenTelemetry layer
    // 初始化带 OpenTelemetry layer 的 tracing subscriber
    let subscriber = tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "shannon_agent_core=info,tower_http=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .with(otel_layer);

    subscriber.init();

    tracing::info!(
        service = service_name,
        endpoint = endpoint,
        "OpenTelemetry tracing initialized"
    );

    Ok(())
}

/// Initialize basic tracing without OpenTelemetry
/// 初始化不接入 OpenTelemetry 的基础 tracing
/*
[CH22][!避坑] 观测后端缺失不应该影响服务启动，这段就是那条退路：没有 collector 时只装一个纯日志订阅器，照常干活。
 1. 它在降级分支里才读日志格式环境变量，决定输出 JSON 还是文本——也就是说，接上 OTel 之后日志格式反而没人管了，两边行为不一致。
 2. 收益很实在：本地开发、CI、没配 collector 的部署都能起来，不需要为了跑测试去架一个 Jaeger。
 3. 代价要认：两条路径的日志形态不同，采集规则得写两套；更好的做法是把格式选择提到公共路径，让 trace 只是「多一层」而不是「换一套」。
*/
fn init_basic_tracing() -> AgentResult<()> {
    let subscriber = tracing_subscriber::registry().with(
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| "shannon_agent_core=info,tower_http=info".into()),
    );

    if env::var("LOG_FORMAT").unwrap_or_default() == "json" {
        subscriber
            .with(tracing_subscriber::fmt::layer().json())
            .init();
    } else {
        subscriber.with(tracing_subscriber::fmt::layer()).init();
    }

    Ok(())
}

/// Shutdown OpenTelemetry tracing gracefully
/// 优雅关闭 OpenTelemetry 追踪
pub fn shutdown_tracing() {
    global::shutdown_tracer_provider();
}

/// Extract trace context from HTTP headers for cross-service tracing
/// 从 HTTP 头提取 trace context，实现跨服务追踪
/*
[CH22][★核心] 这是「把上游链路接过来」的那一半，写法完全标准：用 W3C 传播器从头里取出上下文，之后新建的 span 就会挂到同一条链上。
 1. 关键在于它需要有人调用才算数：本仓只有测试调过它，HTTP 中间件与 gRPC 入口都没有接，所以即便上游老老实实传了 traceparent，这里也不会认。
 2. 后果是四层链路在第三层断掉：Go 侧的 span 是独立的根，Rust 侧另起一套，两边永远拼不到一张图里——这不是配置问题，是接线问题。
 3. 收益是这段代码本身可复用：接上中间件只需要一次调用加一次 context 传递，这也是本章建议动手补的第一处。
*/
pub fn extract_trace_context(headers: &http::HeaderMap) -> opentelemetry::Context {
    use opentelemetry::propagation::{Extractor, TextMapPropagator};
    use opentelemetry_sdk::propagation::TraceContextPropagator;

    struct HeaderExtractor<'a>(&'a http::HeaderMap);

    impl<'a> Extractor for HeaderExtractor<'a> {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key).and_then(|v| v.to_str().ok())
        }

        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(|k| k.as_str()).collect()
        }
    }

    let propagator = TraceContextPropagator::new();
    propagator.extract(&HeaderExtractor(headers))
}

/// Inject trace context into HTTP headers for cross-service tracing
/// 将 trace context 注入 HTTP 头，实现跨服务追踪
/// Uses the provided context explicitly
/// 显式使用传入的 context
pub fn inject_trace_context(context: &opentelemetry::Context, headers: &mut http::HeaderMap) {
    use opentelemetry::propagation::{Injector, TextMapPropagator};
    use opentelemetry_sdk::propagation::TraceContextPropagator;

    struct HeaderInjector<'a>(&'a mut http::HeaderMap);

    impl<'a> Injector for HeaderInjector<'a> {
        fn set(&mut self, key: &str, value: String) {
            if let Ok(header_name) = http::header::HeaderName::from_bytes(key.as_bytes()) {
                if let Ok(header_value) = http::header::HeaderValue::from_str(&value) {
                    self.0.insert(header_name, header_value);
                }
            }
        }
    }

    let propagator = TraceContextPropagator::new();
    propagator.inject_context(context, &mut HeaderInjector(headers));
}

/// Inject current active span's trace context into HTTP headers
/// 将当前活跃 span 的 trace context 注入 HTTP 头
/// This is the preferred method as it automatically uses the active span
/// 这是首选方式，因为它会自动使用活跃 span
/*
[CH22][→下一站] 注入这一半写好了却没人用，正好是本章要看的断点：链路在最后一跳消失。
 1. 下一站：rust/agent-core/src/llm_client.rs :: 调用 LLM 前的请求组装 ｜ 跨边界字段变化：traceparent 头——那一行注入被注释掉并标了 TODO。
 2. 对照 Go 侧的同名能力：那边注入是真的在跑，这边是注释；所以从网关到 LLM 服务，完整的一条链从来没有存在过。
*/
pub fn inject_current_trace_context(headers: &mut http::HeaderMap) {
    use opentelemetry::propagation::{Injector, TextMapPropagator};
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    struct HeaderInjector<'a>(&'a mut http::HeaderMap);

    impl<'a> Injector for HeaderInjector<'a> {
        fn set(&mut self, key: &str, value: String) {
            if let Ok(header_name) = http::header::HeaderName::from_bytes(key.as_bytes()) {
                if let Ok(header_value) = http::header::HeaderValue::from_str(&value) {
                    self.0.insert(header_name, header_value);
                }
            }
        }
    }

    // Get the current span's context
    // 获取当前 span 的 context
    let current_span = tracing::Span::current();
    let context = current_span.context();

    let propagator = TraceContextPropagator::new();
    propagator.inject_context(&context, &mut HeaderInjector(headers));
}

/// Get the current trace ID from the active span
/// 从活跃 span 获取当前 trace ID
pub fn get_current_trace_id() -> Option<String> {
    use opentelemetry::trace::TraceContextExt;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    let current_span = tracing::Span::current();
    let context = current_span.context();
    let span = context.span();
    let span_context = span.span_context();

    if span_context.is_valid() {
        Some(format!("{:032x}", span_context.trace_id()))
    } else {
        None
    }
}

/// Create a span that's properly linked to the current trace context
/// 创建一个正确关联当前 trace context 的 span
pub fn create_linked_span(name: &str) -> tracing::Span {
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    let current_span = tracing::Span::current();
    let parent_context = current_span.context();

    // Create a new span with the parent context
    // 基于父 context 创建新 span
    let span = tracing::info_span!("span", name = name);
    span.set_parent(parent_context);
    span
}

/// Create a new span with automatic context propagation
/// 创建一个自动传播 context 的 span
#[macro_export]
macro_rules! span {
    ($name:expr) => {
        tracing::info_span!($name)
    };
    ($name:expr, $($field:tt)*) => {
        tracing::info_span!($name, $($field)*)
    };
}

/// Instrument an async function with a span
/// 为异步函数加上 span 埋点
#[macro_export]
macro_rules! instrument_async {
    ($name:expr, $future:expr) => {
        async move {
            let _span = $crate::span!($name).entered();
            $future.await
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_init_basic_tracing() {
        env::set_var("OTEL_ENABLED", "false");
        let result = init_tracing();
        assert!(result.is_ok());
        env::remove_var("OTEL_ENABLED");
    }

    #[test]
    fn test_header_extraction() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                .parse()
                .unwrap(),
        );

        let _context = extract_trace_context(&headers);
        // Context extracted; no strict assertion necessary in this smoke test.
        // 已提取 context；此冒烟测试无需严格断言。
    }
}
