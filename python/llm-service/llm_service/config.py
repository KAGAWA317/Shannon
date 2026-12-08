
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings


# ══════════════════════════════════════════════════════════════════
# [CH31][导读] 服务的全部环境变量入口，本章只关心模型那一小块，其余都是基础设施配置。
#   1. 必看主干：默认档位字段与两个阶段专用型号，它们决定「不传档位时用什么」。
#   2. 可直接跳过：redis、postgres、限流、预算与事件上报，与选型无关。
#   3. 上游是部署时的环境变量与本地 env 文件，下游是各处读取 settings 的代码。
#   4. 读的时候带一个问题：这个字段真的有人读吗。
# ══════════════════════════════════════════════════════════════════
class Settings(BaseSettings):
    """Application settings

    应用配置。
    """

    # Service configuration
    # 服务配置
    debug: bool = Field(default=False, env="DEBUG")
    service_name: str = Field(default="shannon-llm-service", env="SERVICE_NAME")

    # ══════════════════════════════════════════════════════════════════
    # [CH31][跳过] 此处到模型配置之前为 redis、postgres、各家 API key 与区域设置，全是基础设施。
    #   1. 与档位选择没有一行关系，阅读时直接跳到模型配置那一段。
    # ══════════════════════════════════════════════════════════════════
    # Redis configuration
    # Redis 配置
    redis_host: str = Field(default="redis", env="REDIS_HOST")
    redis_port: int = Field(default=6379, env="REDIS_PORT")
    redis_password: str | None = Field(default=None, env="REDIS_PASSWORD")
    redis_ttl_seconds: int = Field(default=3600, env="REDIS_TTL_SECONDS")

    # PostgreSQL configuration
    # PostgreSQL 配置
    postgres_host: str = Field(default="postgres", env="POSTGRES_HOST")
    postgres_port: int = Field(default=5432, env="POSTGRES_PORT")
    postgres_db: str = Field(default="shannon", env="POSTGRES_DB")
    postgres_user: str = Field(default="shannon", env="POSTGRES_USER")
    postgres_password: str = Field(default="shannon", env="POSTGRES_PASSWORD")

    # LLM Provider API keys (optional, can be configured at runtime)
    # LLM provider 的 API key（可选，可在运行时配置）
    openai_api_key: str | None = Field(default=None, env="OPENAI_API_KEY")
    anthropic_api_key: str | None = Field(default=None, env="ANTHROPIC_API_KEY")
    google_api_key: str | None = Field(default=None, env="GOOGLE_API_KEY")
    deepseek_api_key: str | None = Field(default=None, env="DEEPSEEK_API_KEY")
    qwen_api_key: str | None = Field(default=None, env="QWEN_API_KEY")
    aws_access_key: str | None = Field(default=None, env="AWS_ACCESS_KEY_ID")
    aws_secret_key: str | None = Field(default=None, env="AWS_SECRET_ACCESS_KEY")
    aws_region: str = Field(default="us-east-1", env="AWS_REGION")

    # ══════════════════════════════════════════════════════════════════
    # [CH31][★核心] 默认档位在这里有一个字段和一个环境变量，但它是本章最容易被误读的一处。
    #   1. 字段名与部署文件里的默认档位变量都在，看起来很像是全局默认档位的开关。
    #   2. 实际读取方为零：真正的默认值是两处硬编码的最小档，一处在选型门面，一处在 agent 入口。
    #   3. 于是改这个环境变量不会改变任何请求的档位，运维以为调了默认值，实际什么都没发生。
    #   4. 状态归属上它只是一份启动期配置，不参与任何一次请求的选择；要用它，得先把它接进兜底那一步。
    # ══════════════════════════════════════════════════════════════════
    # Model configuration
    # 模型配置
    default_model_tier: str = Field(default="small", env="DEFAULT_MODEL_TIER")
    max_tokens: int = Field(default=2000, env="MAX_TOKENS")
    temperature: float = Field(default=0.7, env="TEMPERATURE")
    # Dedicated models for workflow stages (optional overrides)
    # If set, these take precedence over tier-based selection
    # 为 workflow 各阶段指定专用模型（可选覆盖）
    # ══════════════════════════════════════════════════════════════════
    # [CH31][!避坑] 阶段专用型号是对档位机制的合法逃生口，注释把优先级直接写在了配置里。
    #   1. 平时写这类系统容易只留档位一条路，结果某个特殊阶段永远拿不到合适的模型。
    #   2. 这里给复杂度判断与任务拆解各留一个可选固定型号，设了就绕过档位，没设就照常走档位。
    #   3. 收益是「特殊阶段特殊对待」不需要动选择逻辑，也不会污染其他阶段的档位。
    #   4. 避开的是为了一个阶段把全局默认调大：那会让所有简单任务跟着一起变贵。
    # ══════════════════════════════════════════════════════════════════
    # 若设置，将优先于基于 tier 的选择
    complexity_model_id: str | None = Field(default=None, env="COMPLEXITY_MODEL_ID")
    decomposition_model_id: str | None = Field(
        default=None, env="DECOMPOSITION_MODEL_ID"
    )

    # Cache configuration
    # cache 配置
    enable_cache: bool = Field(default=True, env="ENABLE_CACHE")
    cache_similarity_threshold: float = Field(
        default=0.95, env="CACHE_SIMILARITY_THRESHOLD"
    )

    # Rate limiting
    # rate limit 配置
    rate_limit_requests: int = Field(default=100, env="RATE_LIMIT_REQUESTS")
    rate_limit_window: int = Field(default=60, env="RATE_LIMIT_WINDOW")

    # Tool-specific rate limits (per minute)
    # 各 tool 专属的 rate limit（每分钟）
    web_search_rate_limit: int = Field(default=60, env="WEB_SEARCH_RATE_LIMIT")
    calculator_rate_limit: int = Field(default=1000, env="CALCULATOR_RATE_LIMIT")
    python_executor_rate_limit: int = Field(
        default=30, env="PYTHON_EXECUTOR_RATE_LIMIT"
    )

    # Token budget management
    # token budget 管理
    max_tokens_per_request: int = Field(default=4000, env="MAX_TOKENS_PER_REQUEST")
    max_cost_per_request: float = Field(default=0.10, env="MAX_COST_PER_REQUEST")

    # Event emission to orchestrator
    # 向 orchestrator 上报 event
    enable_llm_events: bool = Field(default=True, env="ENABLE_LLM_EVENTS")
    enable_llm_partials: bool = Field(default=True, env="ENABLE_LLM_PARTIALS")
    partial_chunk_chars: int = Field(default=512, env="PARTIAL_CHUNK_CHARS")
    events_ingest_url: str = Field(
        default="http://orchestrator:8081/events", env="EVENTS_INGEST_URL"
    )
    events_auth_token: str | None = Field(default=None, env="EVENTS_AUTH_TOKEN")

    class Config:
        env_file = ".env"
        case_sensitive = False

    @field_validator('debug', 'enable_cache', 'enable_llm_events', 'enable_llm_partials', mode='before')
    @classmethod
    def strip_bool_strings(cls, v):
        """Strip whitespace from boolean string values before parsing

        解析前去除布尔字符串值的首尾空白。
        """
        if isinstance(v, str):
            return v.strip()
        return v

    @property
    def database_url(self) -> str:
        """Get PostgreSQL database URL

        获取 PostgreSQL 数据库 URL。
        """
        return f"postgresql+asyncpg://{self.postgres_user}:{self.postgres_password}@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

    @property
    def redis_url(self) -> str:
        """Get Redis URL

        获取 Redis URL。
        """
        if self.redis_password:
            return f"redis://:{self.redis_password}@{self.redis_host}:{self.redis_port}"
        return f"redis://{self.redis_host}:{self.redis_port}"
