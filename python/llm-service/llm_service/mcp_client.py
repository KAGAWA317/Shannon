from __future__ import annotations

# ══════════════════════════════════════════════════════════════════
# [CH04][导读] 这个文件不是 MCP 客户端：它是一层 httpx 包装，把 {function, args} POST 出去、把 JSON 拿回来，MCP 的握手、能力协商、错误码一行都没有。
#  1. 角色：整条链唯一的跨进程出口——工具层把 kwargs 交给它，它变成一次 POST 打到配置里的 URL，回来的 JSON 不裁剪直接成为模型看到的观察值；文件里那些「加固」全是手写二十行，没有一行来自 MCP SDK。
#  2. 必看：`_invoke`（契约、重试、熔断计数、指标上报全挤在同一个 try 里，所以一次失败会被重复记账）、`_validate_url`（字符串后缀比对加 `*` 短路，唯一的网络边界）、`_SimpleBreaker.allow` 与 `on_failure`（半开只写不读，`circuit_open` 被自己的 except 抓住后又把冷却期续满）、`get_callable_function`（全仓零调用点，工具层绕过它直接调 `_invoke`）。
#  3. 可跳过：从 `class HttpStatelessClient:` 的中英双语 docstring 到 `def __init__` 之前，以及 `finally` 里那三行 metrics——docstring 把构造期做的事又说一遍，指标另有跳过条。
#  4. 上下游：上游 `python/llm-service/llm_service/tools/mcp.py::create_mcp_tool_class`（类体里 new client，构造即校验白名单） → 本文件 → 下游 `python/llm-service/llm_service/api/mcp_mock.py::mcp_mock`（默认配置指向的那个远端）。
# ══════════════════════════════════════════════════════════════════
import asyncio
import os
import time
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import urlparse

import httpx

from .metrics import metrics


# --- Simple per-URL circuit breaker (process-local) ---
# --- 简单的按 URL circuit breaker（进程内）---
class _SimpleBreaker:
    def __init__(self, failure_threshold: int, recovery_timeout: float) -> None:
        self.failure_threshold = max(1, failure_threshold)
        self.recovery_timeout = max(1.0, recovery_timeout)
        self.failures = 0
        self.open_until: float = 0.0
        self.half_open = False

    def allow(self, now: float) -> bool:
        if self.open_until > now:
            return False
        if self.open_until != 0.0 and self.open_until <= now:
            # move to half-open and allow one trial
            # 转入 half-open 并允许一次试探
            self.half_open = True
            self.open_until = 0.0
        return True

    def on_success(self) -> None:
        self.failures = 0
        self.half_open = False
        self.open_until = 0.0

    def on_failure(self, now: float) -> None:
        self.failures += 1
        if self.failures >= self.failure_threshold:
            # ══════════════════════════════════════════════════════════════════
            # [CH04][!坑点] 熔断器的 half_open 字段写了三处、读了零处；打开期间每次失败还会把冷却期续满。
            #  1. 触发条件：远端连续失败到 MCP_CB_FAILURES（默认 5）。注意 MCP_RETRIES=3 在代码里是 3 次尝试（range(1, retries+1)）、只有 2 次退避，且每次失败都 on_failure——两个全失败的请求就够打开（3+3≥5）。
            #  2. 静默后果一：打开后 allow() 返回 False，代码自己抛 httpx.RequestError("circuit_open")，这个异常又被同一个 except 捕获并再次 on_failure，open_until 被重置为 now+60；只要还有流量，冷却期永远续不上，断路器不会自动半开。
            #  3. 顺序也有问题：on_success() 在 resp.json() 之前调用，非 JSON 响应会先把 failures 清零、再记一次失败，计数与调用结果不一致。
            #  4. 业界做法：MCP 官方规范不规定熔断，交给 transport 层；主流库（resilience4j / pybreaker）在半开态用原子计数只放一个探针，且只有探针失败才重置计时，不由每个失败请求续期。
            #  5. 规避：把 circuit_open 排除在重试与 on_failure 之外，半开态用计数器限流，并把熔断状态导出成指标而非只写日志。
            #  5. 规避：把 circuit_open 排除在重试与 on_failure 之外，半开态用计数器限流，并把熔断状态导出成指标而非只写日志。
            # ══════════════════════════════════════════════════════════════════
            self.open_until = now + self.recovery_timeout
            self.half_open = False


_breakers: dict[str, _SimpleBreaker] = {}


# ══════════════════════════════════════════════════════════════════
# [CH04][★核心] 类名里的 Stateless 是这套实现最诚实的一行：没有会话，没有握手，每次调用自带全部上下文。
#  1. 真实职责：把一个 URL 加一个函数名变成可 await 的 callable，除此之外不持有任何远端状态——没有 session id、没有 capability 表、没有连接复用，每次 _invoke 都新建一个 AsyncClient。
#  2. 设计动机：无状态让它在 Temporal 重试与多副本部署下不会出现 session 落在错误进程的问题，代价是丢掉了 MCP 的 initialize 协商能力集与 server 主动通知。
#  3. 跨层变形：工具层的 kwargs 在这里被塞进 args，URL 与 headers 来自配置、函数名来自 yaml 的 func_name，三者都是静态字符串，运行期既不可发现也不可协商。
#  4. 状态落点：唯一跨调用存活的是模块级 _breakers 字典，进程内、按 URL 分键，重启清零；多副本各断各的，不存在共享熔断状态。
# ══════════════════════════════════════════════════════════════════
class HttpStatelessClient:
    """
    Minimal stateless MCP HTTP client with basic hardening.

    - URL allowlist via MCP_ALLOWED_DOMAINS (comma‑separated). Defaults to localhost,127.0.0.1
    - Response size limit via MCP_MAX_RESPONSE_BYTES (default 10 MB)
    - Retries via MCP_RETRIES (default 3)
    - Timeout via MCP_TIMEOUT_SECONDS (default 10s)

    Convention: POST to `url` with JSON body {"function": <name>, "args": {...}} and expect JSON response.

    最小化的无状态 MCP HTTP 客户端，带基础加固。

    - 通过 MCP_ALLOWED_DOMAINS（逗号分隔）配置 URL allowlist，默认 localhost,127.0.0.1
    - 通过 MCP_MAX_RESPONSE_BYTES 限制 response body 大小（默认 10 MB）
    - 通过 MCP_RETRIES 配置 retry 次数（默认 3）
    - 通过 MCP_TIMEOUT_SECONDS 配置 timeout（默认 10s）

    约定：向 `url` 发送 POST，JSON body 为 {"function": <name>, "args": {...}}，
    并期望返回 JSON response。
    """

    def __init__(
        self,
        name: str,
        url: str,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> None:
        self.name = name
        self.url = url
        self.headers = headers or {}
        # Config from env with safe defaults
        # 从环境变量读取配置，带安全默认值
        self.allowed_domains = [
            d.strip()
            for d in os.getenv("MCP_ALLOWED_DOMAINS", "localhost,127.0.0.1").split(",")
            if d.strip()
        ]
        self.max_response_bytes = int(
            os.getenv("MCP_MAX_RESPONSE_BYTES", str(10 * 1024 * 1024))
        )
        self.retries = max(1, int(os.getenv("MCP_RETRIES", "3")))
        self.timeout = float(
            os.getenv(
                "MCP_TIMEOUT_SECONDS", str(timeout if timeout is not None else 10.0)
            )
        )

        self._validate_url()
        # Circuit breaker config
        # circuit breaker 配置
        self.cb_failures = max(1, int(os.getenv("MCP_CB_FAILURES", "5")))
        self.cb_recovery = float(os.getenv("MCP_CB_RECOVERY_SECONDS", "60"))

    def _validate_url(self) -> None:
        host = urlparse(self.url).hostname or ""
        # Wildcard "*" bypasses domain validation (use cautiously in development)
        # 通配符 "*" 会跳过域名校验（开发环境谨慎使用）
        if "*" in self.allowed_domains:
            return
        # Allow exact match or suffix match (subdomains)
        # 允许精确匹配或后缀匹配（子域名）
        # ══════════════════════════════════════════════════════════════════
        # [CH04][★核心] 域名白名单是这套实现唯一的网络边界，语义是后缀匹配加通配符短路。
        #  1. 真实职责：构造期解析 URL 的 hostname，与 MCP_ALLOWED_DOMAINS 逐项比对；规则是精确相等或以 .域名 结尾，所以 a.example.com 能过、example.com.evil.com 过不去。
        #  2. 关键盲点：只比对字面 hostname，不做 DNS 解析与 IP 归属判断，被放行的域名可以解析到任意内网地址；而默认值 localhost,127.0.0.1 恰好覆盖了本机所有端口，注册一个工具去打本机其他服务毫无阻力。
        #  3. 跨层变形：配置项是逗号分隔字符串，进内存变成列表，单项 * 直接短路跳过全部校验——三种形态里只有列表形态真正参与判断。
        #  4. 状态落点：白名单在 HttpStatelessClient 构造时定型，改环境变量必须重启进程；compose 把它默认设成 *，等于默认部署里这道门根本不存在。
        # ══════════════════════════════════════════════════════════════════
        if not any(host == d or host.endswith("." + d) for d in self.allowed_domains):
            raise ValueError(
                f"MCP URL host '{host}' not in allowed domains: {self.allowed_domains}"
            )

    def _client(self) -> httpx.AsyncClient:
        # httpx 0.28+ doesn't support max_response_body_size, using defaults
        # httpx 0.28+ 不支持 max_response_body_size，使用默认值
        # ══════════════════════════════════════════════════════════════════
        # [CH04][!坑点] MCP_MAX_RESPONSE_BYTES 读了、存了、从未使用，10MB 上限实际不存在。
        #  1. 触发条件：远端返回超大 body，或返回非 JSON 文本；代码只把上限读进一个实例字段，随后 _client() 直接返回默认 AsyncClient，注释自己承认 httpx 0.28+ 不再支持 max_response_body_size。
        #  2. 静默后果：resp.json() 一次性把整个 body 读进内存并解析，没有截断、没有流式上限；解析成功后整段 JSON 又经 agent.py 的 json.dumps(indent=2) 原样进 prompt，一次调用就能打爆上下文与内存，且不会有一条超限日志。
        #  3. 业界做法：MCP 规范要求客户端自行约束响应大小与 content-type，实现上通常用 stream 累计字节到阈值即 abort；OpenAI function calling 侧同样要求应用裁剪工具输出后再回填，二者都不会把远端 body 无界塞进模型上下文。
        #  4. 规避：改用 client.stream 累计 aiter_bytes，超阈值直接中断；校验 Content-Type 为 application/json；在 ToolResult.metadata 里记录 truncated 与实际字节数。
        # ══════════════════════════════════════════════════════════════════
        return httpx.AsyncClient(timeout=self.timeout)

    async def _invoke(self, func_name: str, **kwargs: Any) -> Any:
        # ══════════════════════════════════════════════════════════════════
        # [CH04][★核心] 整个所谓 MCP 协议就只有这一行：{function, args} 进，JSON 出。
        #  1. 真实职责：定义客户端与远端之间唯一的契约；远端只要接受这个形状的 POST 就被系统当成 MCP server，函数名不做任何校验、发现或版本检查。
        #  2. 与规范对比：MCP 的 JSON-RPC 2.0 消息是 {jsonrpc, id, method, params}，tools/call 还要带 name 与 arguments、响应按 id 对账；这里没有 id、没有 method、没有 error 对象，HTTP 状态码就是全部错误语义。
        #  3. 能力后果：无法批量、无法取消、无法服务端推送、无法区分工具不存在与参数错——远端返回什么 JSON，就原样成为模型看到的观察值。
        #  4. 状态：payload 完全由调用现场拼出，不缓存、不重放；重试时字节相同且没有幂等键，远端无法识别这是同一次调用的重复。
        # ══════════════════════════════════════════════════════════════════
        payload = {"function": func_name, "args": kwargs}
        status = "error"
        start = time.time()
        try:
            async with self._client() as client:
                # Circuit breaker per URL
                # 按 URL 的 circuit breaker
                br = _breakers.setdefault(
                    self.url, _SimpleBreaker(self.cb_failures, self.cb_recovery)
                )
                for attempt in range(1, self.retries + 1):
                    try:
                        now = time.time()
                        if not br.allow(now):
                            raise httpx.RequestError("circuit_open")
                        resp = await client.post(
                            self.url, json=payload, headers=self.headers
                        )
                        resp.raise_for_status()
                        br.on_success()
                        status = "success"
                        return resp.json()
                    except Exception as e:  # network or HTTP errors 注：网络或 HTTP 错误
                        _ = e  # Reserved for logging 注：预留给日志记录
                        br.on_failure(time.time())
                        if attempt >= self.retries:
                            raise
                        # simple exponential backoff: 0.5, 1.0, 2.0 ...
                        # 简单的指数退避：0.5、1.0、2.0 ...
                        delay = min(2.0 ** (attempt - 1) * 0.5, 5.0)
                        await asyncio.sleep(delay)
        finally:
            duration = time.time() - start
            try:
                # ══════════════════════════════════════════════════════════════════
                # [CH04][跳过] 可观测只有两个 Prometheus 指标，细节不展开。
                #  1. 它记 name/function/status/duration 四个标签，成功失败各一次，status 只有 success 与 error 两个值。
                #  2. 记住一点即可：MCP 调用没有独立 trace span，排障只能靠这两个指标加 error 日志反推。
                #  3. 但 status 在 resp.json() 之前就置成 success：非 JSON 响应会被记成一次成功调用，指标与真实结果相反。
                # ══════════════════════════════════════════════════════════════════
                metrics.record_mcp_request(self.name, func_name, status, duration)
            except Exception:
                pass

    # ══════════════════════════════════════════════════════════════════
    # [CH04][→下一站] 下一站：python/llm-service/llm_service/tools/mcp.py :: create_mcp_tool_class | 跨边界字段变化：模型参数 dict -> Tool._execute_impl 的 kwargs -> payload.args -> 远端 JSON -> ToolResult.output
    #  1. 这里返回的 callable 只是把 kwargs 原样转发，真正决定 kwargs 从哪来、叫什么名字的是工具层的参数声明。
    #  2. 下一站要看的是远端 schema 如何被压成本地 ToolParameter，以及压缩过程中丢了哪些约束。
    # ══════════════════════════════════════════════════════════════════
    async def get_callable_function(
        self, func_name: str
    ) -> Callable[..., Awaitable[Any]]:
        async def _callable(**kwargs: Any) -> Any:
            return await self._invoke(func_name, **kwargs)

        return _callable
