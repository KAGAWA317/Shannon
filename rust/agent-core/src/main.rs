use shannon_agent_core::tracing as trace_mod;

use anyhow::Result;
use tonic::transport::Server;
use tracing::info;

use shannon_agent_core::grpc_server::proto::agent::agent_service_server::AgentServiceServer;
use shannon_agent_core::grpc_server::AgentServiceImpl;
use shannon_agent_core::sandbox_service::SandboxServiceImpl;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize OpenTelemetry tracing
    // 初始化 OpenTelemetry 追踪
    if let Err(e) = trace_mod::init_tracing() {
        eprintln!("Failed to initialize tracing: {}", e);
        // Fall back to basic logging
        // 回退到基础日志
    }

    info!("Starting Shannon Agent Core service");

    // Load configuration and get metrics port
    // 加载配置并获取指标端口
    let config = shannon_agent_core::config::Config::global().unwrap_or_default();
    let metrics_port = config.metrics.port;

    // Start metrics server
    // 启动指标服务
    tokio::spawn(async move {
        if let Err(e) = shannon_agent_core::metrics::start_metrics_server(metrics_port).await {
            tracing::error!("Failed to start metrics server: {}", e);
        }
    });

    // [SG2:rs2.grpc-addr-hardcoded] 监听地址写死成 0.0.0.0:50051：config 里没有 gRPC 端口这一项，能从配置改的只有 metrics.port（缺省 2113）和 llm.base_url（缺省 http://llm-service:8000）。
    // 0.0.0.0 不是只听回环：能连到这个端口的一方都能提交任务。
    // 误判点：以为换端口靠环境变量或 agent.yaml——这一行没有任何读取点。
    let addr = "0.0.0.0:50051".parse()?;
    let agent_service = AgentServiceImpl::new()?;
    let sandbox_service = SandboxServiceImpl::from_env();
    info!("SandboxService initialized from environment");

    // Build reflection service
    // 构建反射服务
    let reflection_service = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(
            shannon_agent_core::grpc_server::proto::FILE_DESCRIPTOR_SET,
        )
        .build_v1()
        .unwrap();

    info!("Agent Core listening on {} with reflection enabled", addr);

    // [SG2:rs2.port-no-auth-sandbox] Server::builder() 没有 tls_config，也没有加任何 interceptor：50051 是明文，调用方是谁不由凭证决定。
    // 同一个端口还挂了 SandboxService（file_read / file_write / execute_command 等），这些方法用请求里的 session_id、user_id 去定位目录，代码不校验它们属于谁。
    // 误判点：把 50051 当内网可信口——只要连得上，就能自报身份决定读写哪个工作区。
    Server::builder()
        .add_service(AgentServiceServer::new(agent_service))
        .add_service(sandbox_service.into_service())
        .add_service(reflection_service)
        .serve(addr)
        .await?;

    Ok(())
}

// Removed legacy metrics port lookup - now using centralized config::Config
// 已移除旧的指标端口查找逻辑——现在统一使用 config::Config
