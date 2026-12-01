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
        # ══════════════════════════════════════════════════════════════════
        # [CH06][导读] 全链路唯一一个发事件不用 await 的地方，代价是它也是唯一一个丢了事件连日志都不留的地方。
        #  1. 角色：把 LLM 流式回调和 tool observer 的事件压成固定 dict 塞进进程内 asyncio 队列，单 worker 每轮取 1 到 51 条合成一次 POST 到 orchestrator 的 /events；调用方拿不到任何成功或失败信号。
        #  2. 必看：emit（put_nowait 抛 QueueFull 后被一个 pass 吞掉，事件消失且不计数）、_worker（先 await 取一条再补 50 条成批，异常只 sleep 0.1 秒，已取出的那批不回队）、build_default_emitter_from_env（EVENTS_INGEST_URL 与 EVENTS_AUTH_TOKEN 的唯一读取点）。
        #  3. 可跳过：从 start 到 close 可略读——只是 FastAPI lifespan 挂的启停钩子，建 httpx client、起 worker、取消任务，没有事件语义；要动脑子的是 emit 的丢弃分支和 _worker 的 except。
        #  4. 上下游：上游 providers/__init__.py::set_emitter 注入后由流式回调调 emit → 本文件 → 下游 httpapi/events_ingest.go::handleIngest，那里解析时间戳后逐条 Publish 进 Redis。
        # ══════════════════════════════════════════════════════════════════
        queue_max: int = 1000,
        timeout_seconds: float = 2.0,
    ):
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
            # ══════════════════════════════════════════════════════════════════
            # [CH06][!坑点] 这个格式串产出的字符串不是 RFC3339：没有时区后缀、没有小数秒，Go 侧的 time.Parse(time.RFC3339Nano) 必然失败。
            #  1. 实证：把 2026-11-27T01:54:12 这样的值交给 RFC3339Nano 会报 cannot parse 空串 as Z07:00（已用 go run 复现）；events_ingest.go 的解析失败分支回落 time.Now()，于是事件的真实发生时刻被摄入时刻覆盖。
            #   2. 后果：event_logs.timestamp 对 Python 来源的事件全部等于入网时间；同一行的 ts_nano 只是这个回退时刻的纳秒精度版本，两列同源、并不矛盾，但都不是事件真实发生时刻——跨服务时序分析照样失真。
            #  3. 隐蔽性：解析失败不报错、不告警，只在语义上悄悄降级；如果只看 DB 会觉得 Python 的事件总是晚到几十毫秒，其实是时间戳被替换了。
            #  4. 规避：发出端补上 Z 后缀（或用 datetime.isoformat()），接收端在解析失败时记一条 Warn——哪怕只加日志，也能让这类静默降级变得可见。
            # ══════════════════════════════════════════════════════════════════
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ts)),
            "payload": payload or {},
        }
        try:
            # ══════════════════════════════════════════════════════════════════
            # [CH06][★核心] emit 永不阻塞、永不报错：队列满了就 put_nowait 抛 QueueFull，然后被一个 pass 吞掉——事件消失，调用方毫不知情。
            #  1. 机制：maxsize 默认 1000，emit 只做 put_nowait；没有 await、没有背压信号、没有返回值。生产者（LLM 流式回调、tool observer）因此永远不会被事件系统拖慢，也永远不知道丢了什么。
            #  2. 消费侧：单 worker 先 await 取一条，再用 get_nowait 最多补 50 条，凑成一批 POST；批量把每条一次 HTTP 压成最多 51 条一次 HTTP，但没有重试——任何异常只 sleep 0.1 秒，下一轮重新取，已取出的那批直接丢弃。
            #  3. 状态落点：队列在进程内存里。多副本 llm-service 各有一份，进程重启即清空；没有持久化、没有 WAL，因此 python 侧事件天生最多一次，且是很脆的那种。
            #  4. 设计动机：LLM 流式回调里不能 await 网络，否则 token 生成会被事件发送卡住；用丢弃换延迟是合理取舍，问题是丢弃完全静默，连计数器都没有。
            # ══════════════════════════════════════════════════════════════════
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
                # ══════════════════════════════════════════════════════════════════
                # [CH06][→下一站] 这里的 except Exception 把发送失败降级成睡 100 毫秒再来，而已经取出的那批数据不会再被放回队列。
                #  1. 这就是 Python 侧的终局：失败不重试、不留痕、不影响主流程。带着这个印象去读 Go 侧，你会看到同一个设计哲学在服务端被复制了一遍，只是多了 Redis 这个中间层。
                #  2. 下一站：go/orchestrator/internal/activities/stream_events.go —— 看 Go 的 Activity 如何用一行 Publish 完成同样的事，以及事件类型常量为什么集中在那里。
                # ══════════════════════════════════════════════════════════════════
                await asyncio.sleep(0.1)


def build_default_emitter_from_env() -> EventEmitter:
    url = os.getenv("EVENTS_INGEST_URL", "http://orchestrator:8081/events")
    token = os.getenv("EVENTS_AUTH_TOKEN", "") or None
    return EventEmitter(ingest_url=url, auth_token=token)
