import logging

# OpenTelemetry (minimal) instrumentation
# OpenTelemetry（最小化）埋点
import os
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from llm_service.api import (
    agent,
    completions,
    complexity,
    embeddings,
    evaluate,
    health,
    lead,
    mcp_mock,
    memory,
    tools,
    verify,
)
from llm_service.api import (
    context as context_api,
)
from llm_service.api import (
    providers as providers_api,
)
from llm_service.config import Settings
from llm_service.events import EventEmitter, build_default_emitter_from_env
from llm_service.providers import ProviderManager
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import make_asgi_app

# Configure logging
# 配置日志
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Global instances
# 全局实例
settings = Settings()
provider_manager = None


def setup_tracing(app: FastAPI):
    """Initialize OTLP exporter and instrument FastAPI + httpx.

    初始化 OTLP exporter，并为 FastAPI + httpx 埋点。
    """
    try:
        service_name = os.getenv("OTEL_SERVICE_NAME", "shannon-llm-service")
        endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317")

        provider = TracerProvider(
            resource=Resource.create({SERVICE_NAME: service_name})
        )
        exporter = OTLPSpanExporter(endpoint=endpoint, insecure=True)
        provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)

        FastAPIInstrumentor.instrument_app(app)
        HTTPXClientInstrumentor().instrument()
        logger.info(
            "OpenTelemetry tracing initialized",
            extra={"service": service_name, "endpoint": endpoint},
        )
    except Exception as e:
        logger.warning(f"Failed to initialize OpenTelemetry: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage application lifecycle

    管理应用生命周期。
    """
    global provider_manager

    logger.info("Starting Shannon LLM Service")

    # Initialize LLM providers and event emitter
    # Prefer Settings-derived URL; fall back to ADMIN_SERVER or default helper
    # 初始化 LLM provider 与 event emitter
    # 优先使用 Settings 派生的 URL；回退到 ADMIN_SERVER 或默认辅助函数
    emitter = None
    try:
        ingest_url = settings.events_ingest_url
        # If events_ingest_url not explicitly set and ADMIN_SERVER present, derive from it
        # 若未显式设置 events_ingest_url 且存在 ADMIN_SERVER，则由其派生
        if not ingest_url or ingest_url.strip() == "":
            admin = os.getenv("ADMIN_SERVER", "").strip()
            if admin:
                ingest_url = admin.rstrip("/") + "/events"
        token = settings.events_auth_token
        if ingest_url:
            emitter = EventEmitter(ingest_url=ingest_url, auth_token=token)
        else:
            emitter = build_default_emitter_from_env()
    except Exception:
        emitter = build_default_emitter_from_env()
    await emitter.start()
    logger.info(
        "EventEmitter started",
        extra={"ingest_url": getattr(emitter, "ingest_url", "unknown")},
    )
    provider_manager = ProviderManager(settings)
    provider_manager.set_emitter(emitter)
    # [SG2:py2.provider-init-mapping] initialize() 只做一次 _refresh_registry：清空 providers / model_registry / tier_models，再按 manager.registry.providers 重建，不校验 key、不建连接、不发请求。
    # 所以进程起来不等于模型可用：缺 key 的 provider 只是少一项，请求阶段才由 is_configured() 决定走 mock 还是 503；判断可用性要看 /health/ready 的 providers 与 models 两项。
    await provider_manager.initialize()

    # Store in app state
    # 存入 app state
    app.state.providers = provider_manager
    app.state.settings = settings

    # Initialize Redis for attachment resolution
    # 初始化 Redis，用于附件解析
    redis_url = os.getenv("REDIS_URL", "redis://localhost:6379")
    # [SG2:py2.redis-lazy-silent] from_url 只建客户端不建连接，这里没有 ping；REDIS_URL 缺省是 redis://localhost:6379，容器里指向自己。
    # 所以 Redis 不可用时启动照过：只有带 attachments 的请求在 _resolve_attachments 里被 except 成空列表（一条 error 日志），模型收到的是一道没有附件的问题——/health/ready 也只查 providers 与 models。
    app.state.redis = aioredis.from_url(redis_url, decode_responses=False)
    logger.info("Redis client initialized for attachments", extra={"redis_url": redis_url})

    yield

    # Cleanup
    # 清理资源
    logger.info("Shutting down Shannon LLM Service")
    await provider_manager.close()
    await emitter.close()
    if hasattr(app.state, "redis") and app.state.redis:
        await app.state.redis.aclose()


# Create FastAPI app
# 创建 FastAPI app
app = FastAPI(
    title="Shannon LLM Service",
    description="LLM integration service for Shannon platform",
    version="0.1.0",
    lifespan=lifespan,
)

# Initialize tracing after app creation (only if explicitly enabled)
# app 创建后初始化 tracing（仅在显式启用时）
if os.getenv("OTEL_ENABLED", "false").lower() == "true":
    setup_tracing(app)

# Add CORS middleware
# 加入 CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include routers
# 挂载各 router
app.include_router(health.router, prefix="/health", tags=["health"])
app.include_router(completions.router, prefix="/completions", tags=["completions"])
app.include_router(embeddings.router, prefix="/embeddings", tags=["embeddings"])
app.include_router(complexity.router, prefix="/complexity", tags=["complexity"])
# [SG2:py.mount-no-prefix] 挂 agent.router 时没给 prefix，router 自己建的时候也没设，所以对外路径就等于 agent.py 装饰器里那串字符串。
# 同一个文件里 health/completions/embeddings/complexity/memory 五条都写了 prefix，只有这一条和它下面几条不带；想改 URL 只能改装饰器，这一行不会替你补任何段。
app.include_router(agent.router, tags=["agent"])
app.include_router(lead.router, tags=["lead"])
app.include_router(tools.router, tags=["tools"])
app.include_router(evaluate.router, tags=["evaluate"])
app.include_router(verify.router, tags=["verify"])
app.include_router(context_api.router, tags=["context"])
app.include_router(providers_api.router, tags=["providers"])
app.include_router(memory.router, prefix="/memory", tags=["memory"])
app.include_router(mcp_mock.router, tags=["mcp-mock"])

# Mount Prometheus metrics
# 挂载 Prometheus metrics
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


@app.get("/")
async def root():
    """Root endpoint

    根端点。
    """
    return {"service": "Shannon LLM Service", "version": "0.1.0", "status": "running"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app", host="0.0.0.0", port=8000, reload=settings.debug, log_level="info"
    )
