from __future__ import annotations

import asyncio
import os
import time
# [SG2:py6.mcp-client.is-not-mcp] 这个文件不是 MCP 客户端，只是一层 httpx 包装：POST {function, args} 出去、JSON 回来；把它当 MCP SDK 读会以为有握手、能力协商与 JSON-RPC 错误码，实际一行都没有。
# 全文件没有 initialize、没有 session id、没有 tools/list：所谓「发现」发生在配置加载那一刻，远端 schema 只被抄一次。
# _invoke 把契约、重试、熔断计数、指标上报挤在同一个 try 里，一次失败会被重复记账；get_callable_function 全仓零调用点，工具层直接调 _invoke。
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
            # [SG2:py6.mcp-client.breaker-never-half-open] 熔断按 URL 数失败次数，MCP_CB_FAILURES 缺省 5、冷却 60 秒；以为打开后会自己试探恢复会判错——它只会被反复续期，永不半开。
            # MCP_RETRIES 缺省 3 是 3 次尝试（range(1, retries+1)）、只退避 2 次（0.5s、1.0s，单次封顶 5s），每次失败都记账，两个全失败请求 3+3=6 就跨过 5。
            # 打开后 allow() 假 → 自己抛 httpx.RequestError("circuit_open") → 同一个 except 再记一次失败并把 open_until 推成 now+60；half_open 四处赋值、零处读取，on_success() 又在 resp.json() 之前，非 JSON 响应会先清零再记一次失败。
            self.open_until = now + self.recovery_timeout
            self.half_open = False


_breakers: dict[str, _SimpleBreaker] = {}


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
        # [SG2:py7.mcp.stateless-client] 类名里的 Stateless 是这套实现最诚实的一行：每次 _invoke 都 async with self._client() 新建一个 AsyncClient（:134），不持有 session id、不做 initialize 协商、不复用连接；把它当常驻 MCP 会话读，会去找一个根本不存在的握手和状态。
        # 代价是拿不到 capability 集与 server 主动通知，工具清单只能靠配置里写死的 func_name；收益是 Temporal 重试与多副本部署下不会出现会话落在错误进程，重试天然幂等。
        # 唯一跨调用存活的是模块级 _breakers 字典（:50、:137 按 URL 分键），进程内、重启清零、多副本各断各的——整个客户端的共享状态就这一个字典。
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
        # [SG2:py6.mcp-client.hostname-allowlist] 白名单在构造期比对字面 hostname：精确相等或以 .域名 结尾，a.example.com 能过、example.com.evil.com 过不去；当成 IP 层网络策略会误判。
        # 不做 DNS 解析、不看解析后的地址，被放行的域名可以指向任意内网；缺省 localhost,127.0.0.1 覆盖本机所有端口。
        # 配置是逗号分隔字符串，进内存变列表，单项 * 直接短路掉整段校验；白名单在构造时定型，改环境变量必须重启。
        if not any(host == d or host.endswith("." + d) for d in self.allowed_domains):
            raise ValueError(
                f"MCP URL host '{host}' not in allowed domains: {self.allowed_domains}"
            )

    def _client(self) -> httpx.AsyncClient:
        # httpx 0.28+ doesn't support max_response_body_size, using defaults
        # httpx 0.28+ 不支持 max_response_body_size，使用默认值
        # [SG2:py6.mcp-client.response-cap-unused] MCP_MAX_RESPONSE_BYTES 被读成 self.max_response_bytes（缺省 10MB），然后没有任何代码用它——以为响应有 10MB 上限会算错内存与上下文。
        # _client() 直接返回 httpx.AsyncClient(timeout=...)，注释自认 httpx 0.28+ 不再支持 max_response_body_size；resp.json() 一次性把整个 body 读进内存解析，没有截断也没有超限日志。
        # 解析成功的整段 JSON 在工具循环里被 json.dumps(indent=2) 原样拼进上下文（通用分支不按条截断），一次调用就可能打爆窗口。
        return httpx.AsyncClient(timeout=self.timeout)

    async def _invoke(self, func_name: str, **kwargs: Any) -> Any:
        # [SG2:py6.mcp-client.payload-contract] 客户端与远端的全部契约是 payload = {"function": func_name, "args": kwargs} 一行；按 JSON-RPC 去理解会找不到 id/method/params，也没有 error 对象。
        # 函数名不校验、不发现、不查版本，远端接受这个形状就被当成 MCP server；HTTP 状态码是唯一错误语义，工具不存在与参数错分不开。
        # payload 由调用现场拼出，不缓存不重放；重试字节完全相同且没有幂等键，远端无法识别这是同一次调用的重复。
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
                # [SG2:py6.mcp-client.metrics-status-early] MCP 调用只有两个 Prometheus 指标（计数与时长直方图，标签 name/function/status）；只信指标里的 success 会高估成功率。
                # status 在 resp.json() 之前就被置成 success，远端返回非 JSON 时指标记成功、失败计数却加一，两边对不上。
                # 没有独立 trace span，排障只能靠这两个指标加 error 日志反推。
                metrics.record_mcp_request(self.name, func_name, status, duration)
            except Exception:
                pass

    async def get_callable_function(
        self, func_name: str
    ) -> Callable[..., Awaitable[Any]]:
        async def _callable(**kwargs: Any) -> Any:
            # [SG2:py6.mcp-client.callable-passthrough] get_callable_function 返回的 callable 只把 kwargs 原样转进 _invoke，不改名也不校验；以为它做了参数适配会误判类型错误该由谁负责。
            # kwargs 从哪来、叫什么名字由工具层的参数声明决定；全仓没有一处调用这个函数，工具层直接调 _invoke。
            # 字段链是模型参数 dict → 工具层 kwargs → payload.args → 远端 JSON → ToolResult.output，中途没有一层做类型转换或字段改名。
            return await self._invoke(func_name, **kwargs)

        return _callable
