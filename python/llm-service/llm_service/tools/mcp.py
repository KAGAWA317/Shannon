# [SG2:py6.mcp-tool.class-factory] 这个文件是模具不是工具：每来一条配置就现场造一个 Tool 子类，能力上限在造类那一刻定死；以为有运行期工具发现会误判远端换 schema 的后果。
# 闭包捕获 name/url/func_name/tool_params，类体执行即建 HttpStatelessClient，白名单不过是在注册时炸而不是调用时；远端 schema 改了必须重启或重新注册。
# 三处决定实际行为：_to_param 只抄五个键、metadata 把 dangerous 写死成假、限流在调用之前先占名额。
from __future__ import annotations

import os
import time
from collections import defaultdict, deque
from typing import Any

from ..mcp_client import HttpStatelessClient
from .base import Tool, ToolMetadata, ToolParameter, ToolParameterType, ToolResult

_TYPE_MAP = {
    "string": ToolParameterType.STRING,
    "integer": ToolParameterType.INTEGER,
    "float": ToolParameterType.FLOAT,
    "boolean": ToolParameterType.BOOLEAN,
    "array": ToolParameterType.ARRAY,
    "object": ToolParameterType.OBJECT,
}


def _to_param(defn: dict[str, Any]) -> ToolParameter:
    # [SG2:py6.mcp-tool.type-map-six] 类型映射表只有六项：string/integer/float/boolean/array/object，缺 number 与 file；它是 _to_param 唯一的类型来源，表里没有的类型一律落成 OBJECT——远端声明 number，模型被告知传对象。
    # [SG2:py6.mcp-tool.schema-compaction] _to_param 只把 name/type/description/required/default 五个键抄进 ToolParameter，其余一律不读；丢失清单：enum、minimum/maximum、pattern、items、additionalProperties、嵌套 properties 全都不进本地 schema，也没有告警，以为约束是 provider 丢的会去修错地方。
    # 默认值反向：这里 required 缺省取 False，而 ToolParameter 自身缺省是 True，远端没写 required 的参数在本地说成可选，模型看到的 required 数组为空，漏参数只能等远端报错。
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
        # [SG2:py6.mcp-tool.client-at-class-body] 客户端在类体里实例化，工厂被调那一刻就执行 URL 校验与白名单读取；以为 import 就会建连会找错副作用发生的位置。
        # 副作用点在启动时加载配置与 /tools/mcp/register 请求这两处；headers 的 ${VAR} 展开只在配置加载器里做，运行期注册路径把 headers 原样传下去。
        # url 与 headers 成为 client 实例属性，func_name 被闭包捕获，该工具的所有实例共享同一个 client；client 与 breaker 都活在进程内，每个副本一份。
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
                dangerous=False,
                cost_per_use=cost_per_use,
            )

        def _get_parameters(self) -> list[ToolParameter]:
            # If no schema provided, accept a single OBJECT parameter named "args"
            # 未提供 schema 时，接受单个名为 "args" 的 OBJECT 参数
            # [SG2:py6.mcp-tool.metadata-dangerous-false] 元数据把 dangerous 写死成 False，requires_auth 与 sandboxed 也是 False；这是网关 403 判断的唯一输入，以为还有第二道授权会误判谁能执行 MCP 工具。
            # 工具能 POST 到任意被放行的地址，能力上限由远端决定；标成不危险等于告诉网关任何登录用户都能直接执行它。
            # timeout_seconds=15 与 memory_limit_mb=128 同样只是元数据，执行路径没有代码读它们来约束调用；metadata 每次实例化重算，网关侧再缓存 5 分钟。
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
                # [SG2:py6.mcp-tool.rate-limit-local] 限流是一个进程内 deque，窗口 60 秒、MCP_RATE_LIMIT_DEFAULT 缺省 60；把它当全局配额会算错——多副本实际是 60 乘副本数。
                # 计数键只有工具名，不看用户也不看 session，一个调用方就能吃光所有调用方的配额；被限流返回 success=False 与一句 Rate limit exceeded，模型会当远端故障继续重试。
                # 失败调用也先占名额：dq.append(now) 在 _invoke 之前，远端 500 三次就吃掉这一分钟的三个额度。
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
                # [SG2:py6.mcp-tool.error-collapsed] 工具层把一切异常压成 ToolResult(success=False, error=str(e))，超时、5xx、熔断、JSON 解析失败在这里变成同一种形状；以为能按错误类型分别重试会误判。
                # 调用方只剩一句字符串，没有错误码、没有可否重试的标记；熔断抛出的 circuit_open 文本也只有这一处能看到。
                # 没配 parameters 时参数被改成单个名为 args 的 OBJECT，args 不是 dict 就直接返回 'args' must be an object。
                return ToolResult(success=False, output=None, error=str(e))

    _McpTool.__name__ = f"McpTool_{name}"
    return _McpTool
