import asyncio
import contextlib
import json
import os
import time
from typing import Any

import httpx


class EventEmitter:
    """Async, non-blocking event emitter posting to orchestrator /events.

    异步、非阻塞的 event emitter，向 orchestrator 的 /events 投递。
    """

    def __init__(
        self,
        ingest_url: str = "http://orchestrator:8081/events",
        auth_token: str | None = None,
        queue_max: int = 1000,
        timeout_seconds: float = 2.0,
    ):
        # [SG2:py6.events.emit-queue] EventEmitter 把事件压成固定 dict 塞进进程内 asyncio 队列（queue_max 缺省 1000、timeout 2 秒），单 worker 每轮 1+50 条合成一次 POST 到 orchestrator 的 /events；当成可靠投递来读，会以为丢了事件至少能看到日志或计数。
        # 队列只在进程内存：多副本各一份、重启清空、没有持久化；start() 没被调用就没有 worker，队列涨到 1000 之后每一条都静默丢弃，进程看起来一切正常。
        # 环境变量只有两个读取点：EVENTS_INGEST_URL（缺省 http://orchestrator:8081/events）与 EVENTS_AUTH_TOKEN（缺省空串转 None，为空就不带 Bearer 头）（:128-129）。
        self.ingest_url = ingest_url
        self.auth_token = auth_token
        self.timeout = timeout_seconds
        self._q: asyncio.Queue = asyncio.Queue(maxsize=queue_max)
        self._task: asyncio.Task | None = None
        self._client: httpx.AsyncClient | None = None

    async def start(self):
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout)
        if self._task is None:
            self._task = asyncio.create_task(self._worker())

    async def close(self):
        if self._task:
            self._task.cancel()
            with contextlib.suppress(Exception):
                await self._task
            self._task = None
        if self._client:
            await self._client.aclose()
            self._client = None

    def emit(
        self,
        workflow_id: str,
        etype: str,
        agent_id: str | None = None,
        message: str = "",
        timestamp: float | None = None,
        payload: dict[str, Any] | None = None,
    ):
        if not workflow_id or not etype:
            return
        ts = timestamp if timestamp is not None else time.time()
        data = {
            "workflow_id": workflow_id,
            "type": etype,
            "agent_id": agent_id or "",
            "message": message or "",
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ts)),
            "payload": payload or {},
        }
        try:
            # [SG2:py6.events.timestamp] 事件时间戳由 time.strftime("%Y-%m-%dT%H:%M:%S", gmtime) 产出，没有 Z 后缀也没有小数秒，不是 RFC3339；以为 Go 侧能解析，会把「时间戳被替换」误读成「Python 的事件总是晚到几十毫秒」。
            # Go 侧 time.Parse(time.RFC3339Nano, e.Timestamp) 失败时不报错也不告警，ts 保留循环开头赋的 time.Now()（events_ingest.go:74-79），真实发生时刻被摄入时刻覆盖。
            # 精度还额外丢一层：格式串只到秒，同一秒内的多条事件在 Go 侧共用同一 ts，与回退值混在一起，跨服务时序无法还原。
            # [SG2:py6.events.silent-drop] emit 只做 put_nowait，队列满就抛 QueueFull 被一个 pass 吞掉：事件消失、不计数、不打日志，调用方连返回值都没有；以为丢了会抛异常，会去上游找一条并不存在的错误路径。
            # 比队列满更早还有一道静默丢：workflow_id 或 type 为空时 emit 直接 return（:63-64），连入队都不做。
            # 消费侧单 worker 先 await 取一条、再 get_nowait 补最多 50 条，一批至多 51 条；只发一条时 POST body 是对象、多条时是数组（:107-110），Go 侧两种形状都接（events_ingest.go:56-67）。
            self._q.put_nowait(data)
        except asyncio.QueueFull:
            pass  # drop silently 注：静默丢弃

    async def _worker(self):
        headers = {"Content-Type": "application/json"}
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"
        while True:
            try:
                batch = [await self._q.get()]
                # small batch drain
                # 小批量取出
                for _ in range(50):
                    try:
                        batch.append(self._q.get_nowait())
                    except asyncio.QueueEmpty:
                        break
                if len(batch) == 1:
                    data = batch[0]
                else:
                    data = batch
                if self._client is None:
                    self._client = httpx.AsyncClient(timeout=self.timeout)
                await self._client.post(
                    self.ingest_url, headers=headers, content=json.dumps(data)
                )
            except asyncio.CancelledError:
                break
            except Exception:
                # [SG2:py6.events.no-retry] 发送失败在这条 except Exception 里被降级成 sleep(0.1) 再取下一批，已经取出的那批不会回队：Python 侧对事件的处理是不重试、不留痕、不影响主流程。
                # 能走进这个 except 的只有传输层错误：post 之后没有 raise_for_status（:113-115），orchestrator 回 401/400/500 一律被当成成功，那批事件连异常都不会有。
                # 400 有个固定来源：Go 侧把 body 限在 10MB（events_ingest.go:50），一批 51 条大 payload 超限就整批丢，Python 侧毫无信号；CancelledError 单独 break，只有它不算失败。
                await asyncio.sleep(0.1)


def build_default_emitter_from_env() -> EventEmitter:
    url = os.getenv("EVENTS_INGEST_URL", "http://orchestrator:8081/events")
    token = os.getenv("EVENTS_AUTH_TOKEN", "") or None
    return EventEmitter(ingest_url=url, auth_token=token)
