from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

# ══════════════════════════════════════════════════════════════════
# [CH04][导读] 全仓唯一的 server 侧实现，二十五行，它证明「被叫作 MCP server」只要一个收 {function, args} 的 POST 端点。
#  1. 角色：默认配置指向它，模型每调一次 test_config_tool，请求绕一圈回到同一个进程；router 在 main.py 里无条件挂载，没有 debug 开关，生产一样在。
#  2. 必看：`mcp_mock`（只认 echo，其余一律 400，回显的 {ok, function, echo} 就是模型看到的原始观察值）、`MCPInvokeRequest`（服务端对契约的镜像，args 可空所以客户端不传也能过）、`router`（prefix=/mcp，挂载点和工具注册完全解耦：registry 里有工具不代表这个端点在跑）。
#  3. 可跳过：从 `class MCPInvokeRequest` 到 `@router.post("/mock")` 的模型定义，以及 `mcp_mock` 里那段中英双语 docstring——字段就两个，客户端侧已经讲透。
#  4. 上下游：上游 `python/llm-service/llm_service/mcp_client.py::HttpStatelessClient._invoke` 的 POST（地址来自 `config/shannon.yaml` 的 url） → 本文件 → 下游 `python/llm-service/llm_service/api/agent.py::_execute_and_format_tools`（拼成 test_config_tool result: 前缀的文本进对话）。
# ══════════════════════════════════════════════════════════════════
router = APIRouter(prefix="/mcp", tags=["mcp-mock"])


# ══════════════════════════════════════════════════════════════════
# [CH04][跳过] 请求体模型与那段中英双语 docstring 都不必细读：字段只有 function 与 args 两个，客户端侧已经讲透。
#  1. args 声明为可空且不校验，这正是客户端即使不传参数也能打通的原因，与 schema 无关。
#  2. docstring 复述的「只支持 echo」下一站会直接看到，跳过去不影响链路理解。
# ══════════════════════════════════════════════════════════════════
class MCPInvokeRequest(BaseModel):
    function: str
    args: dict[str, Any] | None = None


@router.post("/mock")
# ══════════════════════════════════════════════════════════════════
# [CH04][→下一站] 下一站：python/llm-service/llm_service/api/agent.py :: 工具观察值拼接 | 跨边界字段变化：{"ok":true,"echo":{...}} -> ToolResult.output -> json.dumps(indent=2) -> 模型消息
#  1. mock 的返回体原样成为工具输出，中间没有任何字段裁剪或大小限制。
#  2. 下一站要看这段 JSON 如何与 test_config_tool result: 前缀一起拼进对话，以及失败时如何变成 Error executing ...。
# ══════════════════════════════════════════════════════════════════
async def mcp_mock(req: MCPInvokeRequest) -> dict[str, Any]:
    """Simple MCP mock endpoint used for smoke testing.

    - function: name of the function (supports only "echo")
    - args: payload object

    用于冒烟测试的简单 MCP mock endpoint。
    """
    if req.function.lower() == "echo":
        return {"ok": True, "function": req.function, "echo": req.args or {}}
    # ══════════════════════════════════════════════════════════════════
    # [CH04][!坑点] 服务端对未知函数返回 400，客户端对 4xx 也打满 3 次尝试，还把熔断计数加了三次。
    #  1. 触发条件：function 名写错，或远端拒绝参数（4xx）；_invoke 的 except 不区分状态码，raise_for_status 抛出的 HTTPStatusError 与网络错误走同一条重试路径。
    #  2. 静默后果：一个确定性失败被打三次（2 次退避 0.5s、1.0s），每次都 on_failure，两个这样的调用就能打开断路器，之后连正常调用也被 circuit_open 挡住；模型只看到最终的 400 文本，不知道中间打了三次。
    #  3. 业界做法：MCP 的 JSON-RPC 错误码区分协议错误与工具错误，客户端不应重试确定性错误；OpenAI SDK 只对 408/429/5xx 重试，4xx 直接抛。
    #  4. 规避：只对连接错误、超时、5xx 与 429 重试；4xx 直接返回并保留 status_code 与 body 摘要。
    # ══════════════════════════════════════════════════════════════════
    raise HTTPException(status_code=400, detail="Unknown function")
