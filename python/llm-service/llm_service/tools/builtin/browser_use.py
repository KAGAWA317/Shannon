"""
Browser Tool for Shannon
Browser tool——Shannon 的浏览器自动化 tool

Single unified tool for browser automation via Playwright.
Uses an `action` parameter to dispatch: navigate, click, type,
screenshot, extract, scroll, wait, close.
通过 Playwright 实现浏览器自动化的单一统一 tool。
使用 `action` 参数进行分发：navigate、click、type、
screenshot、extract、scroll、wait、close。

Sessions are tied to Shannon session_id and auto-cleanup after TTL.
session 与 Shannon 的 session_id 绑定，并在 TTL 之后自动清理。
"""

import base64
import logging
import os
import time
from pathlib import Path
from typing import Any

import aiohttp

from ..base import Tool, ToolMetadata, ToolParameter, ToolParameterType, ToolResult

logger = logging.getLogger(__name__)


def _persist_screenshot(session_id: str, b64_data: str, index: int = 0) -> str | None:
    """Persist base64 PNG screenshot to session workspace.
    将 base64 的 PNG 截图持久化到 session workspace。

    Returns relative path from session root (e.g. 'screenshots/1709312345_0.png'),
    or None on any failure. All errors are non-fatal.
    返回相对于 session 根目录的路径（例如 'screenshots/1709312345_0.png'），
    任何失败时返回 None。所有错误均为非致命错误。
    """
    if not session_id or not b64_data or len(b64_data) < 100:
        return None

    # Validate session_id (prevent path traversal)
    # 校验 session_id（防止路径穿越）
    # ══════════════════════════════════════════════════════════════════
    # [CH28][!避坑] 会话 id 会被直接拼进文件系统路径当目录名，而它来自请求上下文，属于外部可控输入。
    #   1. 这里在落盘前先挡三种情况：含上级目录符号、以点开头、长度超限；任一命中就放弃落盘而不是抛错。
    #   2. 收益是路径穿越被堵在最内层，即使上游某处忘了校验，也写不出会话目录之外的文件。
    #   3. 代价是这里只做了字符串检查，没有做规范化与符号链接检查；目录本身若被替换成链接，这套判断挡不住。
    # ══════════════════════════════════════════════════════════════════
    if ".." in session_id or session_id.startswith(".") or len(session_id) > 128:
        logger.warning("_persist_screenshot: invalid session_id")
        return None

    try:
        image_bytes = base64.b64decode(b64_data)
    except Exception:
        logger.warning("_persist_screenshot: base64 decode failed")
        return None

    base_dir = os.getenv("SHANNON_SESSION_WORKSPACES_DIR", "/tmp/shannon-sessions")
    ts = int(time.time() * 1000)
    filename = f"{ts}_{index}.png"
    rel_path = f"screenshots/{filename}"
    abs_dir = Path(base_dir) / session_id / "screenshots"

    try:
        abs_dir.mkdir(parents=True, exist_ok=True)
        abs_path = abs_dir / filename
        abs_path.write_bytes(image_bytes)
        logger.info(
            f"_persist_screenshot: saved {rel_path} ({len(image_bytes)} bytes) "
            f"for session {session_id}"
        )
        return rel_path
    except Exception as e:
        logger.warning(f"_persist_screenshot: write failed: {e}")
        return None

# Playwright service URL (internal k8s service or local)
# Playwright service 的 URL（集群内部 k8s service 或本地）
PLAYWRIGHT_SERVICE_URL = os.getenv("PLAYWRIGHT_SERVICE_URL", "")

# Timeout for playwright service calls
# playwright service 调用的 timeout
PLAYWRIGHT_TIMEOUT = int(os.getenv("PLAYWRIGHT_TIMEOUT", "60"))

# Actions advertised to the LLM (safe actions only)
# 向 LLM 声明的 action（仅安全 action）
# ══════════════════════════════════════════════════════════════════
# [CH28][★核心] 动作是结构化的：八个固定动词，每个动词带自己的具名参数，模型不能自由发挥写一段自然语言指令。
#   1. 这份元组同时是三样东西：暴露给模型的枚举、运行时分发的白名单、错误信息里回显的合法值；三处共用一份，不会漂。
#   2. 收益是可校验、可审计：每个动作能单独做参数校验、单独限流、单独统计成功率，也能按动作做权限分级。
#   3. 代价是表达力被封顶：网页上大量交互（拖拽、上传、多标签、iframe 内操作）没有对应动词，模型只能绕路或放弃。
# ══════════════════════════════════════════════════════════════════
SAFE_ACTIONS = ("navigate", "click", "type", "screenshot", "extract", "scroll", "wait", "close")

# Actions that require special runtime permission
# 需要特殊运行时权限的 action
GATED_ACTIONS = {"evaluate"}


async def _call_playwright_action(
    session_id: str,
    action: str,
    **kwargs
) -> dict[str, Any]:
    """
    Call the playwright service browser action endpoint.
    调用 playwright service 的浏览器 action 端点。

    Args:
        session_id: Browser session identifier
            浏览器 session 标识
        action: Action type (navigate, click, type, etc.)
            action 类型（navigate、click、type 等）
        **kwargs: Action-specific parameters
            action 特定的参数

    Returns:
        Response dict from playwright service
        playwright service 返回的 response dict
    """
    if not PLAYWRIGHT_SERVICE_URL:
        return {"success": False, "error": "PLAYWRIGHT_SERVICE_URL not configured"}

    # ══════════════════════════════════════════════════════════════════
    # [CH28][★核心] 浏览器不在本进程里跑：这里只是一个 HTTP 客户端，把会话 id 与动作参数 POST 给一个独立部署的服务。
    #   1. 地址来自环境变量，compose 里指向集群内的 playwright-service；仓库里既没有这个服务的源码，也没有它的镜像构建。
    #   2. 收益是隔离与运维都简单：浏览器引擎的依赖、崩溃、内存泄漏都被关在另一个部署单元里，扩缩容与限资源各自独立。
    #   3. 代价是这一跳没有任何身份：请求体只有会话 id 与动作，没有租户、没有用户、没有签名；浏览器服务只能信任调用方，无法自己做授权。
    # ══════════════════════════════════════════════════════════════════
    url = f"{PLAYWRIGHT_SERVICE_URL}/browser/action"

    payload = {
        "session_id": session_id,
        "action": action,
        **kwargs
    }

    timeout = aiohttp.ClientTimeout(total=PLAYWRIGHT_TIMEOUT)

    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, json=payload) as response:
                if response.status != 200:
                    error_text = await response.text()
                    return {
                        "success": False,
                        "error": f"Playwright service error ({response.status}): {error_text[:500]}"
                    }
                return await response.json()
    except aiohttp.ClientError as e:
        logger.error(f"Playwright service request failed: {e}")
        return {
            "success": False,
            "error": f"Failed to connect to browser service: {str(e)}"
        }


# ══════════════════════════════════════════════════════════════════
# [CH28][跳过] 此处到该函数结束是关闭会话：一次 POST、一个错误兜底，没有别的逻辑。
#   1. 它只在动作是 close 时被调用，作用是让浏览器服务提前释放页面，而不是等 TTL 到期。
#   2. 与主链无关，阅读时直接跳过。
# ══════════════════════════════════════════════════════════════════
async def _close_playwright_session(session_id: str) -> dict[str, Any]:
    """Close a playwright browser session.
    关闭 playwright 浏览器 session。"""
    if not PLAYWRIGHT_SERVICE_URL:
        return {"success": False, "error": "PLAYWRIGHT_SERVICE_URL not configured"}

    url = f"{PLAYWRIGHT_SERVICE_URL}/browser/close"

    try:
        timeout = aiohttp.ClientTimeout(total=PLAYWRIGHT_TIMEOUT)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, json={"session_id": session_id}) as response:
                return await response.json()
    except Exception as e:
        logger.error(f"Failed to close browser session: {e}")
        return {"success": False, "error": str(e)}


def _get_session_id(session_context: dict | None, kwargs: dict) -> str:
    """Extract session_id from session_context.
    从 session_context 中提取 session_id。"""
    if session_context and isinstance(session_context, dict):
        session_id = session_context.get("session_id")
        if session_id:
            return session_id

    import uuid
    generated_id = f"browser-{uuid.uuid4().hex[:12]}"
    logger.warning(f"No session_id in session_context, generated: {generated_id}")
    return generated_id


# Required parameters per action (runtime validation)
# 每个 action 的必填参数（运行时校验）
_ACTION_REQUIRED_PARAMS: dict[str, list[str]] = {
    "navigate": ["url"],
    "click": ["selector"],
    "type": ["selector", "text"],
    "screenshot": [],
    "extract": [],
    "scroll": [],
    "wait": [],
    "evaluate": ["script"],
    "close": [],
}


# ══════════════════════════════════════════════════════════════════
# [CH28][导读] 这个文件回答本章最关键的一个问题：模型嘴里的「打开网页、点一下」到底被翻译成了什么。
#   1. 角色：一个统一工具，靠 action 参数分发八种动作；它自己不开浏览器，只把动作转发给仓库外的 Playwright 服务。
#   2. 必看：动作枚举、按动作校验必填参数、高危动作的两道门、截图落盘后如何改写输出。
#   3. 可跳过：参数声明区那一长串字段说明与关闭会话的小函数，都是模板代码。
#   4. 上下游：上游是模型按 schema 生成的工具调用，下游是 Playwright 服务的两个端点。
# ══════════════════════════════════════════════════════════════════
class BrowserTool(Tool):
    """Unified browser automation tool with action-based dispatch.
    基于 action 分发的统一浏览器自动化 tool。"""

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="browser",
            version="2.0.0",
            description=(
                "Browser automation tool. Use the 'action' parameter to specify "
                "what to do: navigate to a URL, click elements, type text, take "
                "screenshots, extract page content, scroll, or wait for elements."
            ),
            category="browser",
            requires_auth=False,
            rate_limit=30,
            timeout_seconds=60,
            cost_per_use=0.001,
            session_aware=True,
        )

    def _get_parameters(self) -> list[ToolParameter]:
        return [
            # --- Core parameter ---
            # --- 核心参数 ---
            ToolParameter(
                name="action",
                type=ToolParameterType.STRING,
                description=(
                    "Browser action to perform. One of: "
                    "navigate (go to URL), "
                    "click (click element by selector), "
                    "type (type text into input), "
                    "screenshot (capture page image), "
                    "extract (get page/element text or HTML), "
                    "scroll (scroll page or element into view), "
                    "wait (wait for element or duration), "
                    "close (end browser session)"
                ),
                required=True,
                enum=list(SAFE_ACTIONS),
            ),
            # --- navigate ---
            # --- 导航 ---
            ToolParameter(
                name="url",
                type=ToolParameterType.STRING,
                description="URL to navigate to (required for action=navigate)",
                required=False,
            ),
            ToolParameter(
                name="wait_until",
                type=ToolParameterType.STRING,
                description="When navigation is done: 'load', 'domcontentloaded', or 'networkidle' (action=navigate)",
                required=False,
                default="domcontentloaded",
            ),
            # --- click ---
            # --- 点击 ---
            ToolParameter(
                name="selector",
                type=ToolParameterType.STRING,
                description="CSS or XPath selector for the target element (action=click/type/extract/scroll/wait)",
                required=False,
            ),
            ToolParameter(
                name="button",
                type=ToolParameterType.STRING,
                description="Mouse button: 'left', 'right', or 'middle' (action=click)",
                required=False,
                default="left",
            ),
            ToolParameter(
                name="click_count",
                type=ToolParameterType.INTEGER,
                description="Number of clicks, 2 for double-click (action=click)",
                required=False,
                default=1,
            ),
            # --- type ---
            # --- 输入 ---
            ToolParameter(
                name="text",
                type=ToolParameterType.STRING,
                description="Text to type into the field (required for action=type)",
                required=False,
            ),
            # --- screenshot ---
            # --- 截图 ---
            ToolParameter(
                name="full_page",
                type=ToolParameterType.BOOLEAN,
                description="Capture full scrollable page (action=screenshot)",
                required=False,
                default=False,
            ),
            # --- extract ---
            # --- 提取 ---
            ToolParameter(
                name="extract_type",
                type=ToolParameterType.STRING,
                description="What to extract: 'text', 'html', or 'attribute' (action=extract)",
                required=False,
                default="text",
            ),
            ToolParameter(
                name="attribute",
                type=ToolParameterType.STRING,
                description="Attribute name to extract when extract_type='attribute' (action=extract)",
                required=False,
            ),
            # --- scroll ---
            # --- 滚动 ---
            ToolParameter(
                name="x",
                type=ToolParameterType.INTEGER,
                description="Horizontal scroll pixels, positive=right (action=scroll)",
                required=False,
                default=0,
            ),
            ToolParameter(
                name="y",
                type=ToolParameterType.INTEGER,
                description="Vertical scroll pixels, positive=down (action=scroll)",
                required=False,
                default=0,
            ),
            # --- shared ---
            # --- 通用 ---
            ToolParameter(
                name="timeout_ms",
                type=ToolParameterType.INTEGER,
                description="Timeout in milliseconds (action=navigate/click/type/wait)",
                required=False,
                default=5000,
            ),
            # --- evaluate (hidden, not in enum) ---
            # --- evaluate（隐藏，不在 enum 中） ---
            ToolParameter(
                name="script",
                type=ToolParameterType.STRING,
                description="JavaScript code to execute (requires special permission)",
                required=False,
            ),
        ]

    async def _execute_impl(
        self, session_context: dict | None = None, **kwargs
    ) -> ToolResult:
        action = kwargs.get("action", "").lower().strip()

        # --- Validate action ---
        # --- 校验 action ---
        all_actions = set(SAFE_ACTIONS) | GATED_ACTIONS
        if action not in all_actions:
            return ToolResult(
                success=False, output=None,
                error=f"Unknown action '{action}'. Valid actions: {', '.join(SAFE_ACTIONS)}",
            )

        # --- Gate dangerous actions ---
        # --- 拦截需要授权的高危 action ---
        # ══════════════════════════════════════════════════════════════════
        # [CH28][!避坑] 任意 JS 执行等于绕过所有动作白名单：一次脚本就能读 cookie、发请求、改页面，浏览器变成远程代码执行入口。
        #   1. 这里做了两道：这个动作不在暴露给模型的枚举里（模型看不到，也就不会主动选），执行时再查一次会话级允许标志，两道都过才下发。
        #   2. 收益是默认部署里这条路径根本不存在，不需要靠提示词劝阻，也不怕模型被诱导。
        #   3. 代价是开关藏得深：要开得同时改会话上下文的透传白名单与调用方，运维无法只靠一个环境变量打开。
        # ══════════════════════════════════════════════════════════════════
        if action in GATED_ACTIONS:
            allow = (
                session_context
                and isinstance(session_context, dict)
                and session_context.get("allow_browser_evaluate")
            )
            if not allow:
                return ToolResult(
                    success=False, output=None,
                    error=f"Action '{action}' is disabled. To enable, add allow_browser_evaluate to session context sanitizer safe_keys in tools.py and agent.py",
                )

        # --- Validate required params for this action ---
        # --- 校验该 action 的必填参数 ---
        required = _ACTION_REQUIRED_PARAMS.get(action, [])
        missing = [p for p in required if not kwargs.get(p)]
        if missing:
            return ToolResult(
                success=False, output=None,
                error=f"Action '{action}' requires parameters: {', '.join(missing)}",
            )

        session_id = _get_session_id(session_context, kwargs)

        # --- Dispatch ---
        # --- 分发 ---
        if action == "close":
            result = await _close_playwright_session(session_id)
            return ToolResult(
                success=result.get("success", False),
                output={"closed": result.get("success", False), "action": "close"},
                error=result.get("error") if not result.get("success") else None,
            )

        # Build action-specific kwargs for playwright
        # 为 playwright 构建 action 特定的 kwargs
        action_kwargs: dict[str, Any] = {}

        if action == "navigate":
            action_kwargs["url"] = kwargs["url"]
            action_kwargs["wait_until"] = kwargs.get("wait_until", "domcontentloaded")
            action_kwargs["timeout_ms"] = kwargs.get("timeout_ms", 30000)
        elif action == "click":
            action_kwargs["selector"] = kwargs["selector"]
            action_kwargs["button"] = kwargs.get("button", "left")
            action_kwargs["click_count"] = kwargs.get("click_count", 1)
            action_kwargs["timeout_ms"] = kwargs.get("timeout_ms", 5000)
        elif action == "type":
            action_kwargs["selector"] = kwargs["selector"]
            action_kwargs["text"] = kwargs["text"]
            action_kwargs["timeout_ms"] = kwargs.get("timeout_ms", 5000)
        elif action == "screenshot":
            action_kwargs["full_page"] = kwargs.get("full_page", False)
        elif action == "extract":
            if kwargs.get("selector"):
                action_kwargs["selector"] = kwargs["selector"]
            action_kwargs["extract_type"] = kwargs.get("extract_type", "text")
            if kwargs.get("attribute"):
                action_kwargs["attribute"] = kwargs["attribute"]
        elif action == "scroll":
            if kwargs.get("selector"):
                action_kwargs["selector"] = kwargs["selector"]
            action_kwargs["x"] = kwargs.get("x", 0)
            action_kwargs["y"] = kwargs.get("y", 0)
        elif action == "wait":
            if kwargs.get("selector"):
                action_kwargs["selector"] = kwargs["selector"]
            action_kwargs["timeout_ms"] = kwargs.get("timeout_ms", 5000)
        elif action == "evaluate":
            action_kwargs["script"] = kwargs["script"]

        # ══════════════════════════════════════════════════════════════════
        # [CH28][→下一站] 参数校验与动作分发到此结束，真正的浏览器操作从这一行出仓库。
        #   1. 下一站：仓库外部署的 Playwright 服务（compose 中的 playwright-service:8002）:: POST /browser/action ｜ 跨边界字段变化：会话 id 加动作名加该动作的参数，变成一份 JSON 请求体；响应回来的是地址、标题、正文或截图。
        #   2. 观察点：这一跳没有重试、没有熔断，连接失败就变成一条工具错误返回给模型，由循环决定要不要再试一次。
        # ══════════════════════════════════════════════════════════════════
        result = await _call_playwright_action(
            session_id=session_id,
            action=action,
            **action_kwargs,
        )

        if not result.get("success"):
            return ToolResult(
                success=False, output=None,
                error=result.get("error", f"{action} failed"),
            )

        # --- Format output per action ---
        # --- 按 action 格式化输出 ---
        output: dict[str, Any] = {"action": action}

        if action == "navigate":
            output["url"] = result.get("url")
            output["title"] = result.get("title")
        elif action == "click":
            output["clicked"] = True
        elif action == "type":
            output["typed"] = True
        elif action == "screenshot":
            b64_screenshot = result.get("screenshot")
            output["url"] = result.get("url")
            output["title"] = result.get("title")
            # Persist to session workspace and replace base64 with path reference
            # 持久化到 session workspace，并将 base64 替换为路径引用
            screenshot_path = None
            if b64_screenshot and session_id:
                screenshot_path = _persist_screenshot(session_id, b64_screenshot)
            if screenshot_path:
                # ══════════════════════════════════════════════════════════════════
                # [CH28][★核心] 截图返回给模型时已经不是图，而是一个「已存到某路径」的占位串；原图被写进会话目录。
                #   1. 落盘失败时才会退回原始 base64，也就是说极端情况下大图仍会进上下文——这是有意的降级，宁可撑上下文也不丢图。
                #   2. 收益是模型上下文里永远只有几十个字符，而界面能通过事件流拿到真图。
                #   3. 代价是模型失去了看图的能力：它无法从截图里读出布局或文字，只能相信提取动作返回的文本。
                # ══════════════════════════════════════════════════════════════════
                output["screenshot"] = f"[stored:{screenshot_path}]"
                output["screenshot_path"] = screenshot_path
            else:
                output["screenshot"] = b64_screenshot
        elif action == "extract":
            output["content"] = result.get("content")
            output["elements"] = result.get("elements")
        elif action == "scroll":
            output["scrolled"] = True
        elif action == "wait":
            output["waited"] = True
        elif action == "evaluate":
            output["result"] = result.get("result")

        output["elapsed_ms"] = result.get("elapsed_ms")

        return ToolResult(success=True, output=output)
