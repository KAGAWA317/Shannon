from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

# [SG2:py6.mcp-mock.endpoint] 全仓唯一的 MCP server 侧实现就是一个收 {function, args} 的 POST：认 echo 回 {ok, function, echo}、其余一律 400；按 MCP 协议去找 initialize、tools/list、JSON-RPC 会全部落空。
# 路由 prefix="/mcp"、路径 /mock（:13、:26），在 main.py 无条件 include_router（main.py:187），没有 debug 开关；registry 里注册了工具不代表这条端点在跑，跑没跑只看进程挂没挂这个 router。
# 无状态、无会话：每次请求自带全部上下文，回显的 echo 就是模型看到的原始观察值，中间没有 schema 校验也没有字段裁剪；文件 49 行里近半是注释，有效代码十来行。
router = APIRouter(prefix="/mcp", tags=["mcp-mock"])


class MCPInvokeRequest(BaseModel):
    # [SG2:py6.mcp-mock.args] 请求体只有 function 与 args 两个字段，args 声明成 dict|None 且默认为 None（:22-23）；以为它按工具 schema 校验参数，会把「mock 回显成功」读成「参数传对了」。
    # 空参数与不传等价：回显取 req.args or {}（:41），None、{}、[] 到这里都是同一个空对象，客户端少传参数永远打得通，与工具声明的 schema 无关。
    # 唯一被挡住的是 args 不是对象（pydantic 在进函数前就 422）；dict 内部的键名与类型一律放行，错参数要等真 server 才暴露。
    function: str
    args: dict[str, Any] | None = None


@router.post("/mock")
async def mcp_mock(req: MCPInvokeRequest) -> dict[str, Any]:
    """Simple MCP mock endpoint used for smoke testing.

    - function: name of the function (supports only "echo")
    - args: payload object

    用于冒烟测试的简单 MCP mock endpoint。
    """
    # [SG2:py6.mcp-mock.echo-payload] 返回体 {ok, function, echo} 原样变成工具输出，通用格式化那条路上不做裁剪：dict 直接 json.dumps(indent=2) 后拼成 "test_config_tool result:" 进对话。
    # 大小上限是死的：客户端读了 MCP_MAX_RESPONSE_BYTES（默认 10MB）存进 max_response_bytes（mcp_client.py:99），但 _invoke 全程没有引用它（全仓无读取点），echo 回多大就进多大。
    # 失败才走另一条：result.error 非空时拼 "Error executing <tool>: ..."（agent.py:3535），所以 400 与成功回显在对话里长成两种完全不同的形状。
    if req.function.lower() == "echo":
        return {"ok": True, "function": req.function, "echo": req.args or {}}
    # [SG2:py6.mcp-mock.400-retried] 未知函数在这里返回 400，客户端却把它和网络错误走同一条重试路径：一次确定性失败被打满 3 次、记 3 次熔断失败；以为 4xx 不重试，会低估排障时看到的请求量与失败计数。
    # 触发条件：function 名写错，或远端拒绝参数；_invoke 的 except Exception 不区分状态码（raise_for_status 抛的 HTTPStatusError 一样落进来），每次 br.on_failure，退避按 min(2**(attempt-1)*0.5, 5.0) 走 0.5s、1.0s。
    # 静默后果：熔断阈值默认 5、恢复 60 秒（MCP_CB_FAILURES / MCP_CB_RECOVERY_SECONDS），两次这样的调用就够打开；打开后 circuit_open 也被当失败继续计数，模型只看到最后一次的 400 文本。
    raise HTTPException(status_code=400, detail="Unknown function")
