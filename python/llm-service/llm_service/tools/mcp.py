# ══════════════════════════════════════════════════════════════════
# [CH04][导读] 这是个模具不是工具：每来一条配置就现场造一个 Tool 子类，工具的能力上限在造类那一刻就被钉死。
#  1. 角色：yaml 一行、或 /tools/mcp/register 一个请求体，在这里变成 registry 里的类；MCP 的「发现」退化成「配置里写什么就是什么」，远端换了 schema 本地不会知道。
#  2. 必看：`create_mcp_tool_class`（闭包捕获 name/url/func_name/tool_params，类体执行即建 client，所以白名单不过是在注册时炸而不是调用时）、`_to_param`（远端 schema 只抄五个键，number 落成 OBJECT）、`_McpTool._get_metadata`（dangerous 恒假、成本只认 MCP_COST_<NAME> 环境变量）、`_McpTool._execute_impl`（限流先占名额，再按有没有 schema 决定拆不拆 args，异常统一压成一句 str）。
#  3. 可跳过：从 `_TYPE_MAP = {` 到 `def create_mcp_tool_class(` 的映射表，以及文件末尾 `_McpTool.__name__` 到 `return _McpTool` 两行——前者只服务 _to_param 且已单列跳过条，后者只是改个类名方便日志。
#  4. 上下游：上游 `python/llm-service/llm_service/api/tools.py::_load_mcp_tools_from_config` 与 `python/llm-service/llm_service/api/tools.py::register_mcp_tool` → 本文件 → 下游 `python/llm-service/llm_service/mcp_client.py::HttpStatelessClient._invoke`，产物最后落进 `python/llm-service/llm_service/tools/registry.py::ToolRegistry.register`。
# ══════════════════════════════════════════════════════════════════
from __future__ import annotations

import os
import time
from collections import defaultdict, deque
from typing import Any

from ..mcp_client import HttpStatelessClient
from .base import Tool, ToolMetadata, ToolParameter, ToolParameterType, ToolResult

# ══════════════════════════════════════════════════════════════════
# [CH04][跳过] 六项类型映射表，扫一眼即可，不必记。
#  1. 它只服务 _to_param，且缺 number 与 file 两项，真正的信息损失在上一条已讲完。
#  2. 想确认某个类型会不会被降级，查这张表比追调用链快。
# ══════════════════════════════════════════════════════════════════
_TYPE_MAP = {
    "string": ToolParameterType.STRING,
    "integer": ToolParameterType.INTEGER,
    "float": ToolParameterType.FLOAT,
    "boolean": ToolParameterType.BOOLEAN,
    "array": ToolParameterType.ARRAY,
    "object": ToolParameterType.OBJECT,
}


# ══════════════════════════════════════════════════════════════════
# [CH04][★核心] 远端 schema 到这里被压成五个字段，压缩不可逆。
#  1. 真实职责：只把 name/type/description/required/default 抄进 ToolParameter，其余键一律不读；不解析 properties、不递归、不看 $ref，也没有任何告警。
#  2. 丢失清单：enum、minimum/maximum、pattern、items、additionalProperties、嵌套 properties 全部消失；JSON Schema 的 number 不在类型表里，落成 OBJECT，模型被告知传个对象而远端要的是数字。
#  3. 默认值反向：这里 required 缺省取 False，而 ToolParameter 自身缺省是 True，于是没写 required 的远端参数在本地说成可选，模型 schema 的 required 数组为空，漏参数只能等远端报错。
#  4. 后果链：get_schema 按 ToolParameter 生成 JSON Schema，enum/min/max 从未进入过 ToolParameter，所以模型看到的是只有类型和描述的宽松 schema——不是 provider 丢的，是源头没抄。
#  5. 状态：tool_params 在工厂调用时算一次并被闭包捕获，运行期不变；远端 schema 改了必须重启或重新注册。
# ══════════════════════════════════════════════════════════════════
def _to_param(defn: dict[str, Any]) -> ToolParameter:
    t = str(defn.get("type", "object")).lower()
    return ToolParameter(
        name=str(defn.get("name", "arg")),
        type=_TYPE_MAP.get(t, ToolParameterType.OBJECT),
        description=str(defn.get("description", "")),
        required=bool(defn.get("required", False)),
        default=defn.get("default"),
    )


def create_mcp_tool_class(
    *,
    name: str,
    func_name: str,
    url: str,
    headers: dict[str, str] | None = None,
    description: str = "MCP remote function",
    category: str = "mcp",
    parameters: list[dict[str, Any]] | None = None,
) -> type[Tool]:
    """
    Create a Tool subclass that invokes an MCP HTTP endpoint.
    创建一个调用 MCP HTTP endpoint 的 Tool 子类。

    The generated tool name is `name`; calling it POSTs {function: func_name, args: kwargs}
    to `url` and returns the JSON response as the tool output.
    生成的 tool 名为 `name`；调用时会向 `url` POST {function: func_name, args: kwargs}，
    并将 JSON response 作为 tool 输出返回。
    """

    params = parameters or []
    tool_params = [_to_param(p) for p in params]

    # Simple per-tool rate limiter (process-local)
    # 简单的按 tool 的 rate limiter（进程内）
    _tool_requests: dict[str, deque] = defaultdict(deque)
    _rate_default = int(
        os.getenv("MCP_RATE_LIMIT_DEFAULT", "60")
    )  # requests per minute 注：每分钟请求数

    class _McpTool(Tool):  # type: ignore
        # ══════════════════════════════════════════════════════════════════
        # [CH04][★核心] 客户端在类体里实例化：工厂被调用那一刻就决定这个工具能不能存在。
        #  1. 真实职责：create_mcp_tool_class 每调一次生成一个新类，类体立即构造 HttpStatelessClient，于是 URL 校验、白名单读取、环境变量解析全部发生在创建期，而不是第一次调用时。
        #  2. 修正一个常见误读：它不是模块导入即建连——import 只加载函数定义；副作用点在 startup 调用工厂时（配置路径）与 /tools/mcp/register 请求时（运行期路径）。
        #  3. 跨层变形：url 与 headers 变成 client 实例属性，func_name 被闭包捕获，之后所有工具实例共享同一个 client；headers 的 ${VAR} 展开只发生在配置加载器里，运行期注册路径不展开。
        #  4. 状态落点：client 是类属性、breaker 是模块级字典，两者都活在进程内；重启重建，每个副本各持一份，没有共享。
        # ══════════════════════════════════════════════════════════════════
        _client = HttpStatelessClient(name=name, url=url, headers=headers or {})

        def _get_metadata(self) -> ToolMetadata:
            # Allow per-tool cost via env MCP_COST_<NAME>
            # 允许通过环境变量 MCP_COST_<NAME> 配置单个 tool 成本
            cost_env = f"MCP_COST_{name.upper()}"
            try:
                cost_per_use = float(os.getenv(cost_env, "0.001"))
            except Exception:
                cost_per_use = 0.001
            return ToolMetadata(
                name=name,
                version="1.0.0",
                description=description,
                category=category,
                author="MCP",
                requires_auth=False,
                timeout_seconds=15,
                memory_limit_mb=128,
                sandboxed=False,
                session_aware=False,
                # ══════════════════════════════════════════════════════════════════
                # [CH04][★核心] 一行 dangerous=False 决定了网关对 MCP 工具的全部授权结论：它永远不是危险工具。
                #  1. 真实职责：ToolMetadata 是网关 403 判断的唯一输入，而这里把 dangerous/requires_auth/sandboxed 全部写死；timeout_seconds 与 memory_limit_mb 同样只是元数据，执行路径没有任何代码读它们来约束调用。
                #  2. 为什么危险：一个 MCP 工具可以 POST 到任意被允许的地址，能力上限由远端决定、本地完全不可知；把它标成不危险等于告诉网关任何登录用户都可以直接执行它。
                #  3. 跨层变形：dangerous 从 Python 的 ToolMetadata 出发，经 /tools/{name}/metadata 返回的 JSON 字段到网关的 toolMetadataResponse.Dangerous，网关只在 GET /tools/{name} 与 /tools/{name}/execute 两处读它做 403 判断——中间没有角色、租户、白名单参与。
                #  4. 状态：metadata 在每次实例化时重算，网关侧再缓存 5 分钟；运行期改标记不会立刻生效。
                # ══════════════════════════════════════════════════════════════════
                dangerous=False,
                cost_per_use=cost_per_use,
            )

        def _get_parameters(self) -> list[ToolParameter]:
            # If no schema provided, accept a single OBJECT parameter named "args"
            # 未提供 schema 时，接受单个名为 "args" 的 OBJECT 参数
            return tool_params or [
                ToolParameter(
                    name="args",
                    type=ToolParameterType.OBJECT,
                    description="Arguments object passed to the MCP function",
                    required=False,
                )
            ]

        async def _execute_impl(self, session_context=None, **kwargs) -> ToolResult:
            try:
                # Rate limiting per tool name
                # 按 tool 名 rate limit
                now = time.time()
                dq = _tool_requests[name]
                # ══════════════════════════════════════════════════════════════════
                # [CH04][!坑点] 限流是一个进程内的 deque，60/min 只在单副本单进程内成立。
                #  1. 触发条件：同一工具一分钟内第 61 次调用；计数键是工具名，不看用户也不看 session，一个用户就能吃光所有用户的配额。
                #  2. 静默后果：被限流时返回 success=False 与一段 Rate limit exceeded 文本，模型会把它当成远端故障继续重试，重试继续被拒；多副本部署时实际配额是 60 乘副本数，与配置语义不符。
                #  3. 另一个细节：失败调用也先占名额（append 在 invoke 之前），远端 500 三次就吃掉这一分钟的三个额度。
                #  4. 业界做法：MCP 规范不在协议层定义限流，服务端用 429 加 Retry-After 表达；OpenAI 的 rate limit 以 x-ratelimit-remaining 等响应头暴露配额，客户端据此退避，而不是在本进程里记账。
                #  5. 规避：配额放到 Redis 之类共享计数器，把 429 与 Retry-After 透传成结构化错误，让编排层知道何时可以重试。
                # ══════════════════════════════════════════════════════════════════
                limit = _rate_default if _rate_default > 0 else 60
                # evict old entries
                # 淘汰过期条目
                window = 60.0
                while dq and dq[0] < now - window:
                    dq.popleft()
                if len(dq) >= limit:
                    return ToolResult(
                        success=False,
                        output=None,
                        error=f"Rate limit exceeded: {limit}/min",
                    )
                dq.append(now)

                # If schema not provided, expect a single OBJECT parameter "args"
                # 未提供 schema 时，期望单个 OBJECT 参数 "args"
                call_args: dict[str, Any]
                if tool_params:
                    call_args = kwargs
                else:
                    call_args = kwargs.get("args", {}) or {}
                    if not isinstance(call_args, dict):
                        return ToolResult(
                            success=False, output=None, error="'args' must be an object"
                        )

                result = await self._client._invoke(func_name, **call_args)
                return ToolResult(success=True, output=result)
            except Exception as e:
                # ══════════════════════════════════════════════════════════════════
                # [CH04][→下一站] 下一站：python/llm-service/llm_service/api/tools.py :: _load_mcp_tools_from_config | 跨边界字段变化：yaml mcp_tools 条目 -> create_mcp_tool_class 参数 -> registry 里的 Tool 类
                #  1. 工具层的错误在这里已经收敛成字符串，超时、5xx、熔断、JSON 解析失败全部退化成同一形状，只剩 str(e)。
                #  2. 下一站看这些工具类从哪来、以什么名字进入 registry，以及谁能在运行期再塞一个进来。
                # ══════════════════════════════════════════════════════════════════
                return ToolResult(success=False, output=None, error=str(e))

    _McpTool.__name__ = f"McpTool_{name}"
    return _McpTool
