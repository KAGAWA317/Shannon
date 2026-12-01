"""
Tools API endpoints for Shannon platform
Shannon 平台的 tools API endpoints
"""

import logging
import os
from typing import Any

import yaml
# ══════════════════════════════════════════════════════════════════
# [CH03][导读] 本文件是工具世界的户籍窗口：谁被登记、谁对外可见、谁能被直接执行。
#  1. 角色：FastAPI startup 时把内置 Tool 子类逐个塞进全局 registry，另接 MCP/OpenAPI 动态工具；同时暴露 /tools/list、/tools/execute。本章读它，只为确认工具清单由谁定义。
#  2. 前置：知道存在 Tool 抽象基类（tools/base.py）与单例 registry（tools/registry.py），不需要懂任何具体工具的业务实现。
#  3. 读完应能回答：为什么 Go 和 Rust 里都找不到 file_write 的 schema？为什么标了 dangerous 的工具还能被注册？
#  4. 去向：先看注册清单，再回 registry 看名字到类的映射，最后看 api/agent.py 如何把 schema 送上模型。
# ══════════════════════════════════════════════════════════════════
from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from ..tools import get_registry
from ..tools.builtin import (
    BashExecutorTool,
    CalculatorTool,
    DiffFilesTool,
    FileDeleteTool,
    FileEditTool,
    FileListTool,
    FileReadTool,
    FileSearchTool,
    FileWriteTool,
    JsonQueryTool,
    PythonWasiExecutorTool,
    WebCrawlTool,
    WebFetchTool,
    WebSearchTool,
    WebSubpageFetchTool,
    XSearchTool,
)
# ══════════════════════════════════════════════════════════════════
# [CH04][导读] 一千多行的文件，本章只读两处：startup 的装载循环和 /mcp/register，其余是 CH03 的地盘。
#  1. 角色：MCP 工具进 registry 的两条入口都在这——启动时读 yaml，运行期收 HTTP 请求；两条最后汇到同一个工厂，所以 schema 丢失、dangerous 恒假对两者完全一样。
#  2. 必看：`_load_mcp_tools_from_config`（一个 try 包住整个循环，override=True 静默顶掉内置工具，任一条目抛错后面全不注册）、`register_mcp_tool`（token 为空即不鉴权；工厂调用在 try 之外，白名单不过直接 500 而不是 400）、`MCPParamDef`（比 yaml 还窄，连 enum/min/max 都没地方写）、`_resolve_shannon_config_path`（三级 fallback，传目录自动补 shannon.yaml，容器里是只读挂载）。
#  3. 可跳过：从 `class OpenAPIRegisterRequest` 到 `@router.on_event("startup")` 之间的 OpenAPI 模型与 `_load_openapi_tools_from_config`，以及 `/openapi/validate`、`/openapi/register` 两个端点——它们走 openapi_tool.py 的另一套机制，与 MCP 不共享任何代码。
#  4. 上下游：上游 `config/shannon.yaml::mcp_tools` 与外部 `POST /tools/mcp/register` → 本文件 → 下游 `python/llm-service/llm_service/tools/mcp.py::create_mcp_tool_class`、`python/llm-service/llm_service/tools/registry.py::ToolRegistry.register`。
# ══════════════════════════════════════════════════════════════════
from ..tools.mcp import create_mcp_tool_class
from ..tools.openapi_tool import load_openapi_tools_from_config
from ..tools.text_formatter import format_tool_text

# Browser automation tool (requires playwright service)
# 浏览器自动化 tool（需要 playwright 服务）
try:
    from ..tools.builtin import BrowserTool
    _HAS_BROWSER_TOOLS = True
except ImportError:
    _HAS_BROWSER_TOOLS = False

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/tools", tags=["tools"])

# Simple in-memory TTL cache for tool selection
# 用于 tool 选择的简单内存 TTL cache
_SELECT_CACHE: dict[str, dict[str, Any]] = {}
_SELECT_TTL_SECONDS = 300  # 5 minutes 注：5 分钟


class ToolExecuteRequest(BaseModel):
    """Request to execute a tool

    执行 tool 的 request。
    """

    tool_name: str = Field(..., description="Name of the tool to execute")
    parameters: dict[str, Any] = Field(..., description="Tool parameters")
    session_context: dict[str, Any] | None = Field(
        default=None, description="Session context for parameter injection"
    )

    class Config:
        schema_extra = {
            "example": {
                "tool_name": "calculator",
                "parameters": {"expression": "2 + 2"},
            }
        }


class ToolExecuteResponse(BaseModel):
    """Response from tool execution

    tool 执行 response。
    """

    success: bool
    output: Any
    text: str | None = None
    error: str | None = None
    metadata: dict[str, Any] | None = None
    execution_time_ms: int | None = None


class ToolSchemaResponse(BaseModel):
    """Tool schema information

    tool schema 信息。
    """

    name: str
    description: str
    parameters: dict[str, Any]


class ToolSelectRequest(BaseModel):
    """Request to select tools for a task

    为 task 选择 tools 的 request。
    """

    task: str = Field(..., description="Natural language task")
    context: dict[str, Any] | None = Field(
        default=None, description="Optional context map"
    )
    exclude_dangerous: bool = Field(default=True)
    max_tools: int = Field(default=2, ge=0, le=8)


class ToolCall(BaseModel):
    tool_name: str
    parameters: dict[str, Any] = Field(default_factory=dict)


class ToolSelectResponse(BaseModel):
    selected_tools: list[str] = Field(default_factory=list)
    calls: list[ToolCall] = Field(default_factory=list)
    provider_used: str | None = None


# ══════════════════════════════════════════════════════════════════
# [CH04][跳过] 请求体模型是 _to_param 的镜像，五个字段一一对应，不必单独读。
#  1. 它唯一的新信息是：运行期注册路径连 enum/min/max 都无法表达，因为请求体里就没有这些字段。
#  2. 具体丢失后果已在 _to_param 那条讲完。
# ══════════════════════════════════════════════════════════════════
class MCPParamDef(BaseModel):
    name: str
    type: str = Field(default="object")
    description: str | None = None
    required: bool | None = False
    default: Any | None = None


class MCPRegisterRequest(BaseModel):
    name: str = Field(..., description="Name to register the tool as")
    url: str = Field(..., description="MCP HTTP endpoint URL")
    func_name: str = Field(..., description="Remote function name")
    description: str | None = Field(default="MCP remote function")
    category: str | None = Field(default="mcp")
    headers: dict[str, str] | None = Field(default=None)
    parameters: list[MCPParamDef] | None = Field(default=None)


class MCPRegisterResponse(BaseModel):
    success: bool
    tool_name: str
    message: str | None = None


class OpenAPIRegisterRequest(BaseModel):
    name: str = Field(..., description="Name to register the tool collection as")
    spec_url: str | None = Field(
        default=None, description="URL to OpenAPI spec (JSON or YAML)"
    )
    spec_inline: str | None = Field(
        default=None, description="Inline OpenAPI spec (JSON or YAML)"
    )
    auth_type: str = Field(
        default="none", description="Auth type: none|api_key|bearer|basic"
    )
    auth_config: dict[str, str] | None = Field(
        default=None, description="Auth configuration"
    )
    category: str | None = Field(default="api", description="Tool category")
    base_cost_per_use: float | None = Field(
        default=0.001, description="Cost per operation"
    )
    operations: list[str] | None = Field(
        default=None, description="Filter to specific operationIds"
    )
    tags: list[str] | None = Field(default=None, description="Filter by tags")
    base_url: str | None = Field(
        default=None, description="Override base URL from spec"
    )
    rate_limit: int | None = Field(default=30, description="Requests per minute")
    timeout_seconds: float | None = Field(
        default=30.0, description="Request timeout in seconds"
    )
    max_response_bytes: int | None = Field(
        default=10 * 1024 * 1024, description="Maximum response size in bytes"
    )


class OpenAPIRegisterResponse(BaseModel):
    success: bool
    collection_name: str
    operations_registered: list[str] = Field(default_factory=list)
    message: str | None = None
    # Echo back selected config values for verification
    # 回显选中的 config 值以便校验
    rate_limit: int | None = None
    timeout_seconds: float | None = None
    max_response_bytes: int | None = None


class OpenAPIValidateRequest(BaseModel):
    spec_url: str | None = Field(default=None, description="URL to OpenAPI spec")
    spec_inline: str | None = Field(default=None, description="Inline OpenAPI spec")


class OpenAPIValidateResponse(BaseModel):
    valid: bool
    operations_count: int
    operations: list[dict[str, str]] = Field(default_factory=list)
    base_url: str | None = None
    errors: list[str] = Field(default_factory=list)


def _resolve_shannon_config_path() -> str:
    """Resolve config path with backward-compatible env fallbacks.

    以向后兼容的 env fallback 解析 config 路径。

    Order:
    - SHANNON_CONFIG_PATH
    - CONFIG_PATH (legacy; may point to a directory or features.yaml)
    - /app/config/shannon.yaml (default)

    顺序：
    - SHANNON_CONFIG_PATH
    - CONFIG_PATH（legacy；可能指向目录或 features.yaml）
    - /app/config/shannon.yaml（默认）
    """
    for env_var in ("SHANNON_CONFIG_PATH", "CONFIG_PATH"):
        val = os.getenv(env_var)
        if val:
            # CONFIG_PATH may be set to a directory (e.g. /app/config);
            # auto-append shannon.yaml so callers get a file path.
            # CONFIG_PATH 可能被设为目录（例如 /app/config）；
            # 自动补上 shannon.yaml，让调用方拿到文件路径。
            if os.path.isdir(val):
                return os.path.join(val, "shannon.yaml")
            return val
    return "/app/config/shannon.yaml"


def _sanitize_session_context(ctx: dict[str, Any] | None) -> dict[str, Any] | None:
    """Pass through only safe, expected keys to tools.

    仅向 tools 透传安全且预期内的 key。

    Keeps: session_id, user_id, prompt_params, tool_parameters.
    保留：session_id、user_id、prompt_params、tool_parameters。

    Note: allow_browser_evaluate is intentionally NOT in any allowlist.
    The browser evaluate action is disabled at both API paths (here and
    agent.py safe_keys). To enable it, add to both allowlists.

    注意：allow_browser_evaluate 有意不在任何 allowlist 中。
    browser evaluate 动作在两个 API 路径上都被禁用（此处与
    agent.py 的 safe_keys）。如需启用，请同时加入两个 allowlist。
    """
    if not isinstance(ctx, dict):
        return None
    allowed = {"session_id", "user_id", "prompt_params", "tool_parameters"}
    return {k: v for k, v in ctx.items() if k in allowed}


# ══════════════════════════════════════════════════════════════════
# [CH03][跳过] MCP/OpenAPI 动态注册的配置装载细节，本章不展开。
#  1. 它做的是从 shannon.yaml 读 MCP server 与 OpenAPI spec，转成 Tool 子类后复用同一个 registry；机制与内置工具完全一致。
#  2. 只需记住一句：动态工具与内置工具在 registry 里平权，之后的白名单、schema 生成、执行路径没有任何区别。
# ══════════════════════════════════════════════════════════════════
def _load_mcp_tools_from_config():
    """Load MCP tool definitions from config file

    从 config 文件加载 MCP tool 定义。
    """
    # Prefer SHANNON_CONFIG_PATH with a legacy fallback
    # 优先使用 SHANNON_CONFIG_PATH，并保留 legacy fallback
    config_path = _resolve_shannon_config_path()
    if not os.path.exists(config_path):
        logger.debug(
            f"Config file not found at {config_path}, skipping MCP config load"
        )
        return

    try:
        with open(config_path) as f:
            config = yaml.safe_load(f)

        # ══════════════════════════════════════════════════════════════════
        # [CH04][★核心] 配置到工具的唯一桥：yaml 里一个 key 就是一个工具，没有 server 这个概念。
        #  1. 真实职责：遍历每个条目，按 enabled 过滤，展开 headers 里的 ${VAR}，调工厂生成类，再以 override=True 塞进 registry；整段包在一个 try 里。
        #  2. 跨层变形：yaml 的 key 变成工具名，func_name 变成远端函数名，parameters 列表变成本地 schema 的唯一样本；server 级别的 url 与 headers 被摊平到每个工具上，同一 server 的两个函数要写两遍 url。
        #  3. 设计动机：它把 MCP server 降级成 HTTP 端点加函数名，换来零协议实现成本；代价是无法协商能力、无法发现远端工具、无法共享连接。
        #  4. 状态：注册发生在 FastAPI startup，落在进程内 registry；重启重放一次，多副本各注册一份，配置热更新不会触发重载。
        # ══════════════════════════════════════════════════════════════════
        mcp_tools = config.get("mcp_tools", {})
        registry = get_registry()

        for tool_name, tool_config in mcp_tools.items():
            if not tool_config or not tool_config.get("enabled", True):
                continue

            # Expand env vars in headers
            # 展开 headers 中的 env var
            headers = tool_config.get("headers", {})
            for key, value in headers.items():
                if (
                    isinstance(value, str)
                    and value.startswith("${")
                    and value.endswith("}")
                ):
                    env_var = value[2:-1]
                    headers[key] = os.getenv(env_var, "")

            params = tool_config.get("parameters", [])

            tool_class = create_mcp_tool_class(
                name=tool_name,
                url=tool_config["url"],
                func_name=tool_config["func_name"],
                description=tool_config.get("description", f"MCP tool {tool_name}"),
                category=tool_config.get("category", "mcp"),
                headers=headers if headers else None,
                parameters=params if params else None,
            )

            # ══════════════════════════════════════════════════════════════════
            # [CH04][!坑点] 配置装载用 override=True，同名条目会静默顶掉内置工具；循环外的 try 又会吞掉整批工具。
            #  1. 触发条件一：yaml 里出现与内置工具同名的 key（例如 bash），register 不做重名检查直接覆盖，模型此后调用的 bash 变成远端 HTTP，没人会察觉。
            #  2. 触发条件二：任一条目缺 url 或 func_name（KeyError），或 URL 不在白名单（ValueError），异常被循环外的 except 捕获，只写一条 error 日志，后续所有条目不再注册——工具静默消失，startup 照常成功。
            #  3. 静默后果：/tools/list 少几项，模型恰好不会用；没有任何健康检查或启动断言会发现这件事。
            #  4. 业界做法：MCP 要求 server 在 initialize 时声明 capabilities，客户端据此知道有哪些工具，不存在部分注册成功这种状态；OpenAI 侧工具表由应用构建，缺项会让应用自己先失败。
            #  5. 规避：内置工具与动态工具分命名空间（如前缀 mcp__），register 默认拒绝覆盖内置；逐条目 try，失败计数并在 /health 暴露 loaded/failed。
            # ══════════════════════════════════════════════════════════════════
            registry.register(tool_class, override=True)
            logger.info(f"Loaded MCP tool from config: {tool_name}")

    except Exception as e:
        logger.error(f"Failed to load MCP tools from config: {e}")


def _load_openapi_tools_from_config():
    """Load OpenAPI tool definitions from config file

    从 config 文件加载 OpenAPI tool 定义。
    """
    # Prefer SHANNON_CONFIG_PATH with a legacy fallback
    # 优先使用 SHANNON_CONFIG_PATH，并保留 legacy fallback
    config_path = _resolve_shannon_config_path()
    logger.info(f"Loading OpenAPI tools from config: {config_path}")

    if not os.path.exists(config_path):
        logger.debug(
            f"Config file not found at {config_path}, skipping OpenAPI config load"
        )
        return

    try:
        with open(config_path) as f:
            config = yaml.safe_load(f)

        logger.info("Calling load_openapi_tools_from_config()...")
        tool_classes = load_openapi_tools_from_config(config)
        logger.info(f"load_openapi_tools_from_config() returned {len(tool_classes)} tools")

        registry = get_registry()

        for tool_class in tool_classes:
            try:
                registry.register(tool_class, override=True)
                logger.info(f"Registered OpenAPI tool: {tool_class.__name__}")
            except Exception as e:
                logger.error(
                    f"Failed to register OpenAPI tool {tool_class.__name__}: {e}"
                )

        if tool_classes:
            logger.info(f"Loaded {len(tool_classes)} OpenAPI tools from config")
        else:
            logger.warning("No OpenAPI tools were loaded from config")

    except Exception as e:
        logger.error(f"Failed to load OpenAPI tools from config: {e}")
        import traceback
        logger.error(traceback.format_exc())


@router.on_event("startup")
async def startup_event():
    """Initialize and register built-in tools on startup

    启动时初始化并注册内置 tools。
    """
    registry = get_registry()

    # Register built-in tools
    # 注册内置 tools
    # ══════════════════════════════════════════════════════════════════
    # [CH03][★核心] 内置工具清单只在这里出现一次，是系统有哪些工具的唯一事实来源。
    #  1. 责任边界：清单只管注册、不管授权。file_write / bash / file_delete 都带着 dangerous=True 进来，注册成功不等于对模型可见——可见性由 /tools/list?exclude_dangerous 与 agent 侧白名单二次筛。
    #  2. 状态落点：注册发生在 FastAPI startup 事件里，落在进程内单例 registry 的字典中；进程重启即重建，没有持久化，多副本各持一份。
    #  3. 字段变形：清单里写的是 Python 类名（FileWriteTool），注册时临时实例化再读 metadata.name（file_write），类名与工具名从此分道。
    #  4. 隐含代价：注册失败（重名、导入异常）只写日志不阻断启动，结果是某个工具在运行期凭空消失。
    # ══════════════════════════════════════════════════════════════════
    tools_to_register = [
        WebSearchTool,
        WebFetchTool,
        WebSubpageFetchTool,
        WebCrawlTool,
        CalculatorTool,
        FileReadTool,
        FileWriteTool,
        FileListTool,
        FileSearchTool,
        FileEditTool,
        FileDeleteTool,
        BashExecutorTool,
        PythonWasiExecutorTool,
        DiffFilesTool,
        JsonQueryTool,
        XSearchTool,
    ]

    for tool_class in tools_to_register:
        try:
            registry.register(tool_class)
            logger.info(f"Registered tool: {tool_class.__name__}")
        except Exception as e:
            logger.error(f"Failed to register {tool_class.__name__}: {e}")

    # Load MCP tools from config
    # 从 config 加载 MCP tools
    # ══════════════════════════════════════════════════════════════════
    # [CH04][→下一站] 下一站：config/shannon.yaml :: mcp_tools.test_config_tool | 跨边界字段变化：yaml key/url/func_name/parameters -> create_mcp_tool_class 参数 -> ToolMetadata/ToolParameter
    #  1. 代码读到这里，另一半事实在配置里：默认装了几个 MCP 工具、指向哪里、有没有成本字段被丢掉。
    #  2. 注意 config 是只读挂载，改完必须重启容器才生效。
    # ══════════════════════════════════════════════════════════════════
    _load_mcp_tools_from_config()

    # Load OpenAPI tools from config
    # 从 config 加载 OpenAPI tools
    _load_openapi_tools_from_config()

    # Register browser automation tool if available
    # 若可用，注册浏览器自动化 tool
    if _HAS_BROWSER_TOOLS:
        try:
            registry.register(BrowserTool)
            logger.info("Registered browser automation tool: BrowserTool")
        except Exception as e:
            logger.error(f"Failed to register BrowserTool: {e}")

    logger.info(f"Tool registry initialized with {len(registry.list_tools())} tools")


@router.get("/list", response_model=list[str])
async def list_tools(
    category: str | None = None,
    exclude_dangerous: bool = True,
) -> list[str]:
    """
    List available tools

    列出可用的 tools。

    Args:
        category: Filter by category (e.g., "search", "calculation", "file")
            按 category 过滤（例如 "search"、"calculation"、"file"）
        exclude_dangerous: Whether to exclude dangerous tools
            是否排除 dangerous tools
    """
    registry = get_registry()

    if category:
        # Filter by category
        # 按 category 过滤
        tools = registry.list_tools_by_category(category)
    else:
        tools = registry.list_tools()

    # Apply danger filter if requested
    # 如请求则应用 danger 过滤
    if exclude_dangerous:
        filtered = []
        for tool_name in tools:
            tool = registry.get_tool(tool_name)
            if tool and not tool.metadata.dangerous:
                filtered.append(tool_name)
        tools = filtered

    return tools


@router.get("/categories", response_model=list[str])
async def list_categories() -> list[str]:
    """List all tool categories

    列出所有 tool categories。
    """
    registry = get_registry()
    return registry.list_categories()


@router.get("/{tool_name}/schema", response_model=ToolSchemaResponse)
async def get_tool_schema(tool_name: str) -> ToolSchemaResponse:
    """
    Get schema for a specific tool

    获取指定 tool 的 schema。

    Args:
        tool_name: Name of the tool
            tool 名称
    """
    registry = get_registry()
    schema = registry.get_tool_schema(tool_name)

    if not schema:
        raise HTTPException(status_code=404, detail=f"Tool '{tool_name}' not found")

    return ToolSchemaResponse(
        name=schema["name"],
        description=schema["description"],
        parameters=schema["parameters"],
    )


@router.get("/schemas", response_model=list[ToolSchemaResponse])
async def get_all_schemas(
    category: str | None = None,
    exclude_dangerous: bool = True,
) -> list[ToolSchemaResponse]:
    """
    Get schemas for all available tools

    获取所有可用 tools 的 schema。

    Args:
        category: Filter by category
            按 category 过滤
        exclude_dangerous: Whether to exclude dangerous tools
            是否排除 dangerous tools
    """
    registry = get_registry()

    # Get filtered tool names
    # 获取过滤后的 tool 名称
    if category:
        tool_names = registry.list_tools_by_category(category)
    else:
        tool_names = registry.list_tools()

    # Build schemas
    # 构建 schemas
    schemas = []
    for tool_name in tool_names:
        tool = registry.get_tool(tool_name)
        if not tool:
            continue

        # Skip dangerous tools if requested
        # 如请求则跳过 dangerous tools
        if exclude_dangerous and tool.metadata.dangerous:
            continue

        schema = tool.get_schema()
        schemas.append(
            ToolSchemaResponse(
                name=schema["name"],
                description=schema["description"],
                parameters=schema["parameters"],
            )
        )

    return schemas


# ══════════════════════════════════════════════════════════════════
# [CH04][★核心] 第二处 create_mcp_tool_class 调用点：所谓 MCP 支持，就是允许调用方在运行期注册一个远端 URL。
#  1. 真实职责：接收 name/url/func_name/parameters，生成 Tool 类并注册；注册后立刻可通过 /tools/execute 与 /tools/{name}/schema 使用，也会出现在 /tools/list 里。
#  2. 跨层变形：请求体的 parameters 用 MCPParamDef 表达（只有五个字段），再 dict() 成普通字典喂给 _to_param——与 yaml 路径共用同一个漏斗，因此丢失完全一致。
#  3. 与规范对比：MCP 的工具发现是客户端向 server 发 tools/list 拿回列表，server 不能主动往客户端注册自己；这里方向相反，是外部告诉本进程我有个工具，本质是一个远程配置写入面。
#  4. 状态：注册只写内存，registry 无持久化，重启即消失；多副本时只有被请求的那一台知道这个工具，负载均衡到别的副本就是 404。
# ══════════════════════════════════════════════════════════════════
@router.post("/mcp/register", response_model=MCPRegisterResponse)
async def register_mcp_tool(
    req: MCPRegisterRequest, request: Request
) -> MCPRegisterResponse:
    """Register a remote MCP function as a local Tool.

    将一个远端 MCP function 注册为本地 Tool。

    After registration, the tool is accessible via /tools/execute with the given name.
    If `parameters` is omitted, the tool accepts a single OBJECT parameter `args`.

    注册后，该 tool 可通过 /tools/execute 以给定名称访问。
    若省略 `parameters`，该 tool 只接受一个 OBJECT 参数 `args`。
    """
    # Admin token gate (optional): if MCP_REGISTER_TOKEN is set, require token
    # Admin token 校验（可选）：若设置了 MCP_REGISTER_TOKEN，则要求 token
    # ══════════════════════════════════════════════════════════════════
    # [CH04][!坑点] MCP_REGISTER_TOKEN 默认为空，为空即完全不鉴权，而 llm-service 的 8000 端口对宿主机发布。
    #  1. 触发条件：部署未显式设置该 token（compose 默认就是空），且 8000 可达——任何能连上这个端口的人，不需要登录态、不需要 JWT，就能 POST /tools/mcp/register。
    #  2. 静默后果：攻击者注册一个指向 http://localhost:6379 或任意内网地址的工具，再调 /tools/execute 让服务端替他发 POST；配合 compose 把 MCP_ALLOWED_DOMAINS 默认设为 *，白名单形同不存在，这是一条完整 SSRF 链，日志里只有一条 Registered。
    #  3. 业界做法：MCP 规范里 server 由客户端在本地配置（stdio）或显式连接（HTTP），不存在远端向客户端注册工具的公网入口；OpenAI function calling 的工具表也是应用启动时静态定义，运行期不接受外部注入。
    #  4. 规避：删除该端点，或强制服务间 token 且默认关闭；白名单收紧到具体域名并禁止 *；注册只允许启动期由配置文件完成。
    # ══════════════════════════════════════════════════════════════════
    admin_token = os.getenv("MCP_REGISTER_TOKEN", "").strip()
    if admin_token:
        auth = request.headers.get("Authorization", "")
        x_token = request.headers.get("X-Admin-Token", "")
        bearer_ok = auth.startswith("Bearer ") and auth.split(" ", 1)[1] == admin_token
        header_ok = x_token == admin_token
        if not (bearer_ok or header_ok):
            raise HTTPException(status_code=401, detail="Unauthorized")

    registry = get_registry()

    # Convert parameter defs (if provided) to plain dicts for tool class factory
    # 将参数定义（若提供）转为普通 dict，供 tool class 工厂使用
    param_defs = None
    if req.parameters:
        param_defs = [p.dict() for p in req.parameters]

    tool_class = create_mcp_tool_class(
        name=req.name,
        func_name=req.func_name,
        url=req.url,
        headers=req.headers,
        description=req.description or "MCP remote function",
        category=req.category or "mcp",
        parameters=param_defs,
    )

    try:
        registry.register(tool_class, override=True)
    except Exception as e:
        return MCPRegisterResponse(success=False, tool_name=req.name, message=str(e))

    return MCPRegisterResponse(success=True, tool_name=req.name, message="Registered")


@router.post("/openapi/validate", response_model=OpenAPIValidateResponse)
async def validate_openapi_spec(req: OpenAPIValidateRequest) -> OpenAPIValidateResponse:
    """
    Validate an OpenAPI spec and preview operations without registering.

    校验 OpenAPI spec 并预览 operations，不进行注册。

    Args:
        req: Validation request with spec URL or inline spec
            携带 spec URL 或内联 spec 的校验 request

    Returns:
        Validation response with operations list and errors
        包含 operations 列表与 errors 的校验 response
    """
    from ..tools.openapi_parser import OpenAPIParseError
    from ..tools.openapi_tool import OpenAPILoader, _fetch_spec_from_url

    try:
        # Get spec
        # 获取 spec
        spec_url_for_loader = None
        if req.spec_url:
            spec = _fetch_spec_from_url(req.spec_url)
            spec_url_for_loader = req.spec_url
        elif req.spec_inline:
            import yaml

            spec = yaml.safe_load(req.spec_inline)
        else:
            return OpenAPIValidateResponse(
                valid=False,
                operations_count=0,
                errors=["Must provide either spec_url or spec_inline"],
            )

        # Create temporary loader to validate
        # 创建临时 loader 用于校验
        loader = OpenAPILoader(
            name="__validate__",
            spec=spec,
            auth_type="none",
            auth_config={},
            spec_url=spec_url_for_loader,
        )

        # Extract operations
        # 提取 operations
        operations = []
        for op_data in loader.operations:
            operations.append(
                {
                    "operation_id": op_data["operation_id"],
                    "method": op_data["method"],
                    "path": op_data["path"],
                    "description": op_data["operation"].get("summary", ""),
                }
            )

        return OpenAPIValidateResponse(
            valid=True,
            operations_count=len(operations),
            operations=operations,
            base_url=loader.base_url,
            errors=[],
        )

    except OpenAPIParseError as e:
        return OpenAPIValidateResponse(
            valid=False, operations_count=0, errors=[f"Parse error: {str(e)}"]
        )
    except Exception as e:
        return OpenAPIValidateResponse(
            valid=False, operations_count=0, errors=[f"Validation error: {str(e)}"]
        )


@router.post("/openapi/register", response_model=OpenAPIRegisterResponse)
async def register_openapi_tools(
    req: OpenAPIRegisterRequest, request: Request
) -> OpenAPIRegisterResponse:
    """
    Register OpenAPI spec as Shannon tools dynamically.

    将 OpenAPI spec 动态注册为 Shannon tools。

    After registration, each operation is accessible via /tools/execute with its operationId.
    Requires admin token if MCP_REGISTER_TOKEN is set (same security model as MCP).

    注册后，每个 operation 可通过 /tools/execute 以其 operationId 访问。
    若设置了 MCP_REGISTER_TOKEN，则要求 admin token（与 MCP 相同的安全模型）。

    Args:
        req: Registration request with spec and configuration
            携带 spec 与配置的注册 request
        request: FastAPI request for auth header access
            用于访问 auth header 的 FastAPI request

    Returns:
        Registration response with list of registered operations
        包含已注册 operations 列表的注册 response
    """
    from ..tools.openapi_parser import OpenAPIParseError
    from ..tools.openapi_tool import OpenAPILoader, _fetch_spec_from_url

    # Admin token gate (reuse MCP_REGISTER_TOKEN)
    # Admin token 校验（复用 MCP_REGISTER_TOKEN）
    admin_token = os.getenv("MCP_REGISTER_TOKEN", "").strip()
    if admin_token:
        auth = request.headers.get("Authorization", "")
        x_token = request.headers.get("X-Admin-Token", "")
        bearer_ok = auth.startswith("Bearer ") and auth.split(" ", 1)[1] == admin_token
        header_ok = x_token == admin_token
        if not (bearer_ok or header_ok):
            raise HTTPException(status_code=401, detail="Unauthorized")

    try:
        # Get spec
        # 获取 spec
        spec_url_for_loader = None
        if req.spec_url:
            spec = _fetch_spec_from_url(req.spec_url)
            spec_url_for_loader = req.spec_url
        elif req.spec_inline:
            import yaml

            spec = yaml.safe_load(req.spec_inline)
        else:
            return OpenAPIRegisterResponse(
                success=False,
                collection_name=req.name,
                message="Must provide either spec_url or spec_inline",
            )

        # Create loader
        # 创建 loader
        loader = OpenAPILoader(
            name=req.name,
            spec=spec,
            auth_type=req.auth_type,
            auth_config=req.auth_config or {},
            category=req.category or "api",
            base_cost_per_use=req.base_cost_per_use or 0.001,
            operations_filter=req.operations,
            tags_filter=req.tags,
            base_url_override=req.base_url,
            rate_limit=req.rate_limit or 30,
            timeout_seconds=req.timeout_seconds or 30.0,
            max_response_bytes=req.max_response_bytes or (10 * 1024 * 1024),
            spec_url=spec_url_for_loader,
        )

        # Generate and register tools
        # 生成并注册 tools
        tool_classes = loader.generate_tools()
        registry = get_registry()

        registered_ops = []
        for tool_class in tool_classes:
            try:
                registry.register(tool_class, override=True)
                # Extract operation_id from class name
                # 从 class name 中提取 operation_id
                temp_instance = tool_class()
                registered_ops.append(temp_instance.metadata.name)
            except Exception as e:
                logger.error(
                    f"Failed to register OpenAPI tool {tool_class.__name__}: {e}"
                )

        return OpenAPIRegisterResponse(
            success=True,
            collection_name=req.name,
            operations_registered=registered_ops,
            message=f"Registered {len(registered_ops)} operations",
            rate_limit=loader.rate_limit,
            timeout_seconds=loader.timeout_seconds,
            max_response_bytes=loader.max_response_bytes,
        )

    except OpenAPIParseError as e:
        return OpenAPIRegisterResponse(
            success=False, collection_name=req.name, message=f"Parse error: {str(e)}"
        )
    except Exception as e:
        return OpenAPIRegisterResponse(
            success=False,
            collection_name=req.name,
            message=f"Registration error: {str(e)}",
        )


@router.post("/execute", response_model=ToolExecuteResponse)
async def execute_tool(request: ToolExecuteRequest) -> ToolExecuteResponse:
    """
    Execute a tool with given parameters

    使用给定 parameters 执行 tool。

    Args:
        request: Tool execution request
            tool 执行 request
    """
    registry = get_registry()
    tool = registry.get_tool(request.tool_name)

    if not tool:
        raise HTTPException(
            status_code=404, detail=f"Tool '{request.tool_name}' not found"
        )

    try:
        # Unwrap parameters if they're nested under the tool name
        # This handles cases where orchestrator wraps all parameters under tool name key
        # 若 parameters 嵌套在 tool name 之下则解包
        # 用于处理 orchestrator 将所有 parameters 包在 tool name key 下的情况
        params = request.parameters
        if (
            len(params) == 1
            and request.tool_name in params
            and isinstance(params[request.tool_name], dict)
        ):
            # Unwrap the nested parameters
            # 解包嵌套的 parameters
            params = params[request.tool_name]
            logger.info(
                f"Unwrapped parameters from nested '{request.tool_name}' key",
                extra={"tool": request.tool_name},
            )

        # Execute the tool and return raw results
        # Pass session_context if provided for parameter injection
        # 执行 tool 并返回原始结果
        # 若提供了 session_context，则用于参数注入
        # ══════════════════════════════════════════════════════════════════
        # [CH03][!坑点] /tools/execute 直连端点没有任何白名单或角色校验，只检查工具是否存在。
        #  1. 触发条件：任何持有有效登录态的调用方经网关打 POST /api/v1/tools/{name}/execute，工具名在 registry 里就执行，不看角色、不看 agent 的 allowed_tools、不看循环预算。
        #  2. 静默后果：dangerous=True 由网关单独拦（403），但 dangerous=False 却有外发能力的工具（web_fetch / web_search / x_search）可被任意登录用户当作内网探测或出网通道，事后只有一条用量记录。
        #  3. 协议对比：OpenAI / Anthropic 的原生 tool 协议里根本不存在公共工具执行端点——tool_use 由发起请求的应用在自己进程内执行，谁能调哪个工具是应用自己的授权逻辑；这里多出一层 HTTP 面，等于给工具开了第二个入口。
        #  4. 规避：该端点要求服务间 token（仅 orchestrator 可调）并默认关闭；每个工具显式声明 exposed_direct，而不是靠 dangerous 布尔反推。
        # ══════════════════════════════════════════════════════════════════
        result = await tool.execute(
            session_context=_sanitize_session_context(request.session_context),
            **params,
        )

        if not result.success:
            logger.warning(
                f"Tool {request.tool_name} returned success=false: {result.error}",
                extra={"tool": request.tool_name},
            )

        text = format_tool_text(request.tool_name, result.output, result.metadata)

        return ToolExecuteResponse(
            success=result.success,
            output=result.output,
            text=text,
            error=result.error,
            metadata=result.metadata,
            execution_time_ms=result.execution_time_ms,
        )
    except Exception as e:
        logger.error(f"Tool execution error for {request.tool_name}: {e}")
        return ToolExecuteResponse(
            success=False,
            output=None,
            error=str(e),
        )


@router.post("/batch-execute", response_model=list[ToolExecuteResponse])
async def batch_execute_tools(
    requests: list[ToolExecuteRequest],
) -> list[ToolExecuteResponse]:
    """
    Execute multiple tools in batch (sequentially for now)

    批量执行多个 tools（目前为顺序执行）。

    Args:
        requests: List of tool execution requests
            一组 tool 执行 request
    """
    results = []

    for request in requests:
        try:
            result = await execute_tool(request)
            results.append(result)
        except HTTPException as e:
            # Add error result for missing tools
            # 为缺失的 tools 追加 error 结果
            results.append(
                ToolExecuteResponse(
                    success=False,
                    output=None,
                    error=e.detail,
                )
            )

    return results


@router.get("/{tool_name}/metadata")
async def get_tool_metadata(tool_name: str) -> dict[str, Any]:
    """
    Get detailed metadata for a tool

    获取 tool 的详细 metadata。

    Args:
        tool_name: Name of the tool
            tool 名称
    """
    registry = get_registry()
    metadata = registry.get_tool_metadata(tool_name)

    if not metadata:
        raise HTTPException(status_code=404, detail=f"Tool '{tool_name}' not found")

    return {
        "name": metadata.name,
        "version": metadata.version,
        "description": metadata.description,
        "category": metadata.category,
        "author": metadata.author,
        "requires_auth": metadata.requires_auth,
        "rate_limit": metadata.rate_limit,
        "timeout_seconds": metadata.timeout_seconds,
        "memory_limit_mb": metadata.memory_limit_mb,
        "sandboxed": metadata.sandboxed,
        "dangerous": metadata.dangerous,
        "cost_per_use": metadata.cost_per_use,
    }


@router.post("/select", response_model=ToolSelectResponse)
async def select_tools(req: Request, body: ToolSelectRequest) -> ToolSelectResponse:
    """LLM-backed tool selection with safe fallback.

    由 LLM 驱动的 tool 选择，带安全 fallback。

    Returns selected tool names and suggested calls.
    返回选中的 tool 名称与建议的调用。
    """
    registry = get_registry()

    # Cache key ignores context to keep things simple and safe
    # cache key 忽略 context，以保持简单与安全
    cache_key = f"{body.task}|{body.exclude_dangerous}|{body.max_tools}"
    import time

    now = time.time()
    cached = _SELECT_CACHE.get(cache_key)
    if cached and (now - cached.get("ts", 0)) <= _SELECT_TTL_SECONDS:
        data = cached.get("data", {})
        try:
            # Fast path: reconstruct Pydantic response
            # 快速路径：重建 Pydantic response
            return ToolSelectResponse(**data)
        except Exception:
            pass

    # Gather available tools (respect danger filter)
    # 收集可用 tools（遵循 danger 过滤）
    tool_names = registry.list_tools()
    filtered_tools: list[str] = []
    for name in tool_names:
        tool = registry.get_tool(name)
        if not tool:
            continue
        if body.exclude_dangerous and getattr(tool.metadata, "dangerous", False):
            continue
        filtered_tools.append(name)

    # Early exit if none
    # 若为空则提前返回
    if not filtered_tools or body.max_tools == 0:
        return ToolSelectResponse(selected_tools=[], calls=[], provider_used=None)

    # Try LLM-based selection when providers are configured
    # 当 provider 已配置时，尝试基于 LLM 的选择
    providers = getattr(req.app.state, "providers", None)
    if providers and providers.is_configured():
        try:
            # Build concise tool descriptions to keep prompt small
            # 构建精简的 tool 描述，保持 prompt 较小
            tools_summary = []
            for name in filtered_tools:
                tool = registry.get_tool(name)
                if not tool:
                    continue
                tools_summary.append(
                    {
                        "name": name,
                        "description": tool.metadata.description,
                        "parameters": list(
                            tool.get_schema()
                            .get("parameters", {})
                            .get("properties", {})
                            .keys()
                        ),
                    }
                )

            sys = (
                "You are a tool selection assistant. Read the task and choose at most N suitable tools. "
                'Return compact JSON only with fields: {"selected_tools": [names], "calls": [{"tool_name": name, "parameters": object}]}. '
                "Only include tools from the provided list and prefer zero or minimal arguments."
            )
            user = {
                "task": body.task,
                "context_keys": list((body.context or {}).keys())[:5],
                "tools": tools_summary,
                "max_tools": body.max_tools,
            }

            # Ask a small model to return JSON; avoid provider-specific tool_call plumbing
            # 让小模型返回 JSON；避免 provider 专属的 tool_call 链路
            wf_id = (
                req.headers.get("X-Parent-Workflow-ID")
                or req.headers.get("X-Workflow-ID")
                or req.headers.get("x-workflow-id")
            )
            ag_id = req.headers.get("X-Agent-ID") or req.headers.get("x-agent-id")

            result = await providers.generate_completion(
                messages=[
                    {"role": "system", "content": sys},
                    {"role": "user", "content": str(user)},
                ],
                max_tokens=4096,
                temperature=0.1,
                response_format={"type": "json_object"},
                workflow_id=wf_id,
                agent_id=ag_id,
                cache_source="tool_select",
            )

            import json as _json

            raw = result.get("output_text", "")
            data = None
            try:
                data = _json.loads(raw)
            except Exception:
                # lenient fallback: try to find first {...}
                # 宽松 fallback：尝试定位第一个 {...}
                import re

                m = re.search(r"\{[\s\S]*\}", raw)
                if m:
                    try:
                        data = _json.loads(m.group(0))
                    except Exception:
                        data = None

            if isinstance(data, dict):
                selected = [
                    s for s in data.get("selected_tools", []) if s in filtered_tools
                ][: body.max_tools]
                calls_in = data.get("calls", []) or []
                calls: list[ToolCall] = []
                for c in calls_in:
                    try:
                        name = str(c.get("tool_name"))
                        if name and name in filtered_tools:
                            params = c.get("parameters") or {}
                            if not isinstance(params, dict):
                                params = {}
                            calls.append(ToolCall(tool_name=name, parameters=params))
                    except Exception:
                        continue
                # If calls empty but selected present, synthesize empty-arg calls
                # 若 calls 为空但 selected 非空，则合成空参数调用
                if not calls and selected:
                    calls = [ToolCall(tool_name=n, parameters={}) for n in selected]
                resp = ToolSelectResponse(
                    selected_tools=selected,
                    calls=calls,
                    provider_used=result.get("provider"),
                )
                _SELECT_CACHE[cache_key] = {"ts": now, "data": resp.dict()}
                return resp
        except Exception as e:
            logger.warning(f"Tool selection LLM fallback due to error: {e}")

    # No fallback pattern matching - trust the LLM's decision
    # If LLM providers aren't configured or fail, return empty selection
    # 不做 fallback 模式匹配 —— 信任 LLM 的决定
    # 若 LLM providers 未配置或失败，则返回空选择

    resp = ToolSelectResponse(selected_tools=[], calls=[], provider_used=None)
    _SELECT_CACHE[cache_key] = {"ts": now, "data": resp.dict()}
    return resp
