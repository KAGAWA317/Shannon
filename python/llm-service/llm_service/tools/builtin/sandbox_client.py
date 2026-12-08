"""
gRPC client for agent-core SandboxService.
agent-core SandboxService 的 gRPC client。

When SHANNON_USE_WASI_SANDBOX=1, file tools proxy to this service
instead of executing locally.
当 SHANNON_USE_WASI_SANDBOX=1 时，文件类 tool 会代理到此服务，
而不是在本地执行。
"""

import logging
import os

import grpc

logger = logging.getLogger(__name__)

# Proto imports - generated from sandbox.proto
# Proto 导入——由 sandbox.proto 生成
try:
    from llm_service.grpc_gen.sandbox import sandbox_pb2, sandbox_pb2_grpc
    _PROTO_AVAILABLE = True
except ImportError:
    _PROTO_AVAILABLE = False


# ══════════════════════════════════════════════════════════════════
# [CH29][导读] 这个文件是文件工具与 Rust 沙箱之间唯一的通道，也是「隔离到底开没开」这个问题的答案所在。
#   1. 角色：把每个文件操作翻译成一次 gRPC 调用，再把四元组结果翻回 Python 的返回值。
#   2. 必看：开关函数、编辑请求带了哪些字段、以及调用失败时它返回什么。
#   3. 可跳过：连接建立与关闭、单例获取，属于接线细节。
#   4. 上下游：上游是四个文件工具，下游是 agent-core 的沙箱服务。
# ══════════════════════════════════════════════════════════════════
class SandboxClient:
    """Client for agent-core SandboxService.
    agent-core SandboxService 的 client。"""

    # Default timeout for gRPC calls (seconds)
    # gRPC 调用的默认 timeout（秒）
    DEFAULT_TIMEOUT = 30
    # Maximum allowed command timeout (prevents DoS via unbounded waits)
    # 允许的最大命令 timeout（防止通过无界等待造成 DoS）
    MAX_COMMAND_TIMEOUT = 60

    def __init__(self, address: str | None = None, timeout: int | None = None):
        self.address = address or os.getenv(
            "AGENT_CORE_ADDR", "agent-core:50051"
        )
        self.timeout = timeout or self.DEFAULT_TIMEOUT
        self._channel: grpc.aio.Channel | None = None
        self._stub = None

    async def _ensure_connected(self):
        """Lazy connection to sandbox service.
        延迟连接到 sandbox service。"""
        if self._channel is None:
            self._channel = grpc.aio.insecure_channel(self.address)
            if _PROTO_AVAILABLE:
                self._stub = sandbox_pb2_grpc.SandboxServiceStub(self._channel)

    async def file_read(
        self,
        session_id: str,
        path: str,
        user_id: str = "",
        max_bytes: int = 0,
        encoding: str = "utf-8",
    ) -> tuple[bool, str, str, dict]:
        """
        Read a file from session workspace.
        从 session workspace 读取文件。

        Returns:
            (success, content, error, metadata)
        """
        logger.debug("Sandbox gRPC file_read request", extra={"session_id": session_id, "path": path, "max_bytes": max_bytes})
        await self._ensure_connected()

        if not _PROTO_AVAILABLE or self._stub is None:
            return (False, "", "Sandbox proto not available", {})

        try:
            request = sandbox_pb2.FileReadRequest(
                session_id=session_id,
                user_id=user_id,
                path=path,
                max_bytes=max_bytes,
                encoding=encoding,
            )
            response = await self._stub.FileRead(request, timeout=self.timeout)
            logger.info("Sandbox gRPC file_read completed", extra={"session_id": session_id, "operation": "file_read", "success": response.success})
            return (
                response.success,
                response.content,
                response.error,
                {
                    "size_bytes": response.size_bytes,
                    "file_type": response.file_type,
                },
            )
        except grpc.RpcError as e:
            logger.info("Sandbox gRPC file_read completed", extra={"session_id": session_id, "operation": "file_read", "success": False})
            return (False, "", f"gRPC error: {e.details()}", {})

    async def file_write(
        self,
        session_id: str,
        path: str,
        content: str,
        user_id: str = "",
        append: bool = False,
        create_dirs: bool = False,
        encoding: str = "utf-8",
    ) -> tuple[bool, int, str, dict]:
        """
        Write a file to session workspace.
        向 session workspace 写入文件。

        Returns:
            (success, bytes_written, error, metadata)
        """
        logger.debug("Sandbox gRPC file_write request", extra={"session_id": session_id, "path": path, "append": append, "content_len": len(content)})
        await self._ensure_connected()

        if not _PROTO_AVAILABLE or self._stub is None:
            return (False, 0, "Sandbox proto not available", {})

        try:
            request = sandbox_pb2.FileWriteRequest(
                session_id=session_id,
                user_id=user_id,
                path=path,
                content=content,
                append=append,
                create_dirs=create_dirs,
                encoding=encoding,
            )
            response = await self._stub.FileWrite(request, timeout=self.timeout)
            logger.info("Sandbox gRPC file_write completed", extra={"session_id": session_id, "operation": "file_write", "success": response.success})
            return (
                response.success,
                response.bytes_written,
                response.error,
                {
                    "absolute_path": response.absolute_path,
                },
            )
        except grpc.RpcError as e:
            logger.info("Sandbox gRPC file_write completed", extra={"session_id": session_id, "operation": "file_write", "success": False})
            return (False, 0, f"gRPC error: {e.details()}", {})

    async def file_list(
        self,
        session_id: str,
        user_id: str = "",
        path: str = "",
        pattern: str = "",
        recursive: bool = False,
        include_hidden: bool = False,
    ) -> tuple[bool, list[dict], str, dict]:
        """
        List files in session workspace.
        列出 session workspace 中的文件。

        Returns:
            (success, entries, error, metadata)
        """
        logger.debug("Sandbox gRPC file_list request", extra={"session_id": session_id, "path": path, "pattern": pattern, "recursive": recursive})
        await self._ensure_connected()

        if not _PROTO_AVAILABLE or self._stub is None:
            return (False, [], "Sandbox proto not available", {})

        try:
            request = sandbox_pb2.FileListRequest(
                session_id=session_id,
                user_id=user_id,
                path=path,
                pattern=pattern,
                recursive=recursive,
                include_hidden=include_hidden,
            )
            response = await self._stub.FileList(request, timeout=self.timeout)
            entries = [
                {
                    "name": e.name,
                    "path": e.path,
                    "is_file": e.is_file,
                    "size_bytes": e.size_bytes,
                    "modified_time": e.modified_time,
                }
                for e in response.entries
            ]
            logger.info("Sandbox gRPC file_list completed", extra={"session_id": session_id, "operation": "file_list", "success": response.success})
            return (
                response.success,
                entries,
                response.error,
                {
                    "file_count": response.file_count,
                    "dir_count": response.dir_count,
                },
            )
        except grpc.RpcError as e:
            logger.info("Sandbox gRPC file_list completed", extra={"session_id": session_id, "operation": "file_list", "success": False})
            return (False, [], f"gRPC error: {e.details()}", {})

    async def file_search(
        self,
        session_id: str,
        query: str,
        path: str = ".",
        max_results: int = 20,
        regex: bool = False,
        include: str = "",
        context_lines: int = 0,
    ) -> tuple[bool, list[dict], str, dict]:
        """
        Search file contents in session workspace.
        在 session workspace 中搜索文件内容。

        Returns:
            (success, matches, error, metadata)
        """
        logger.debug("Sandbox gRPC file_search request", extra={"session_id": session_id, "query": query, "path": path})
        await self._ensure_connected()

        if not _PROTO_AVAILABLE or self._stub is None:
            return (False, [], "Sandbox proto not available", {})

        try:
            request = sandbox_pb2.FileSearchRequest(
                session_id=session_id,
                query=query,
                path=path,
                max_results=max_results,
                regex=regex,
                include=include,
                context_lines=context_lines,
            )
            response = await self._stub.FileSearch(request, timeout=self.timeout)
            matches = []
            for m in response.matches:
                entry = {
                    "file": m.file,
                    "line": m.line,
                    "content": m.content,
                }
                if m.context:
                    entry["context"] = [
                        {"line": c.line, "content": c.content}
                        for c in m.context
                    ]
                matches.append(entry)
            logger.info("Sandbox gRPC file_search completed", extra={"session_id": session_id, "operation": "file_search", "success": response.success})
            return (
                response.success,
                matches,
                response.error,
                {
                    "files_scanned": response.files_scanned,
                    "matches_found": response.matches_found,
                    "truncated": response.truncated,
                },
            )
        except grpc.RpcError as e:
            logger.info("Sandbox gRPC file_search completed", extra={"session_id": session_id, "operation": "file_search", "success": False})
            return (False, [], f"gRPC error: {e.details()}", {})

    async def file_edit(
        self,
        session_id: str,
        path: str,
        old_text: str,
        new_text: str,
        replace_all: bool = False,
    ) -> tuple[bool, str, str, dict]:
        """
        Edit a file in session workspace by replacing text.
        通过替换文本编辑 session workspace 中的文件。

        Returns:
            (success, snippet, error, metadata)
        """
        logger.debug("Sandbox gRPC file_edit request", extra={"session_id": session_id, "path": path})
        await self._ensure_connected()

        if not _PROTO_AVAILABLE or self._stub is None:
            return (False, "", "Sandbox proto not available", {})

        try:
            # ══════════════════════════════════════════════════════════════════
            # [CH29][★核心] 编辑请求过边界时只带五个字段：会话、路径、锚点、替换文本、是否全替换。
            #   1. 对比读与写两个请求都额外带了用户标识，编辑没有——同一个工具集里身份字段并不齐，归属在这条路上只能靠会话推。
            #   2. 收益是协议极简：沙箱侧不需要理解用户、租户、任务，只要按会话找到工作区就能干活。
            #   3. 代价是所有隔离语义都被压进一个会话字符串，谁伪造了它谁就换了一个工作区；而校验这件事在 Python 侧只发生在拼路径那一步。
            #   4. 回程也只有片段与替换次数，沙箱不返回整个文件，所以调用方无法据此判断文件其它部分有没有被动过。
            # ══════════════════════════════════════════════════════════════════
            request = sandbox_pb2.FileEditRequest(
                session_id=session_id,
                path=path,
                old_text=old_text,
                new_text=new_text,
                replace_all=replace_all,
            )
            # ══════════════════════════════════════════════════════════════════
            # [CH29][!避坑] 跨进程调用失败是常态，这里每个方法都把网络异常收成返回值，而不是让它冒出去。
            #   1. gRPC 报错被接住、转成「失败加错误详情」的四元组，调用方不用包异常处理，也不会因为一次抖动打断整个工具循环。
            #   2. 避开的是错误类型泄漏：上层只认成功与失败两种结果，换成异常就会让每个工具各写一套错误处理。
            #   3. 代价是堆栈没了，排障只能靠错误详情与那条结构化日志——所以每次调用都记了会话、操作名与成败三个字段。
            # ══════════════════════════════════════════════════════════════════
            response = await self._stub.FileEdit(request, timeout=self.timeout)
            logger.info("Sandbox gRPC file_edit completed", extra={"session_id": session_id, "operation": "file_edit", "success": response.success})
            return (
                response.success,
                response.snippet,
                response.error,
                {
                    "replacements": response.replacements,
                    "file_size_after": response.file_size_after,
                },
            )
        except grpc.RpcError as e:
            logger.info("Sandbox gRPC file_edit completed", extra={"session_id": session_id, "operation": "file_edit", "success": False})
            return (False, "", f"gRPC error: {e.details()}", {})

    async def file_delete(
        self,
        session_id: str,
        path: str,
        pattern: str = "",
        recursive: bool = False,
    ) -> tuple[bool, int, list[str], str]:
        """
        Delete file(s) or empty directory from session workspace.
        从 session workspace 删除文件或空目录。

        Returns:
            (success, deleted_count, deleted_paths, error)
        """
        logger.debug("Sandbox gRPC file_delete request", extra={"session_id": session_id, "path": path, "pattern": pattern})
        await self._ensure_connected()

        if not _PROTO_AVAILABLE or self._stub is None:
            return (False, 0, [], "Sandbox proto not available")

        try:
            request = sandbox_pb2.FileDeleteRequest(
                session_id=session_id,
                path=path,
                pattern=pattern,
                recursive=recursive,
            )
            response = await self._stub.FileDelete(request, timeout=self.timeout)
            logger.info("Sandbox gRPC file_delete completed", extra={"session_id": session_id, "operation": "file_delete", "success": response.success})
            return (
                response.success,
                response.deleted_count,
                list(response.deleted_paths),
                response.error,
            )
        except grpc.RpcError as e:
            logger.info("Sandbox gRPC file_delete completed", extra={"session_id": session_id, "operation": "file_delete", "success": False})
            return (False, 0, [], f"gRPC error: {e.details()}")

    # ══════════════════════════════════════════════════════════════════
    # [CH29][→下一站] 命令执行是这条路线上唯一不经过文件工具的能力，也是本文件最后一个方法。
    #   1. 下一站：python/llm-service/llm_service/tools/text_formatter.py :: format_tool_text ｜ 跨边界字段变化：success / output / error 三个字段过去，回来的是拼进下一轮 user 消息的一段文本。
    #   2. 观察点：文件类调用回来的是结构化三元组，文本化时每个值超五百字符就截且不打标记——模型分不清原文就这么短还是被截了。
    # ══════════════════════════════════════════════════════════════════
    async def execute_command(
        self,
        session_id: str,
        command: str,
        user_id: str = "",
        timeout_seconds: int = 30,
    ) -> tuple[bool, str, str, int, str, dict]:
        """
        Execute a safe command in session workspace.
        在 session workspace 中执行安全命令。

        Returns:
            (success, stdout, stderr, exit_code, error, metadata)
        """
        logger.debug("Sandbox gRPC execute_command request", extra={"session_id": session_id, "command": command, "timeout_seconds": timeout_seconds})
        await self._ensure_connected()

        if not _PROTO_AVAILABLE or self._stub is None:
            return (False, "", "", 1, "Sandbox proto not available", {})

        try:
            request = sandbox_pb2.CommandRequest(
                session_id=session_id,
                user_id=user_id,
                command=command,
                timeout_seconds=timeout_seconds,
            )
            # Handle timeout: 0 means "use server default" (30s in Rust)
            # 处理 timeout：0 表示“使用服务端默认值”（Rust 侧为 30s）
            # Clamp positive values to prevent DoS via unbounded waits
            # 对正值做上限钳制，防止通过无界等待造成 DoS
            if timeout_seconds <= 0:
                effective_timeout = self.DEFAULT_TIMEOUT  # Match Rust's default 注：与 Rust 的默认值一致
                # 与 Rust 侧的默认值保持一致
            else:
                effective_timeout = min(timeout_seconds, self.MAX_COMMAND_TIMEOUT)
            cmd_timeout = effective_timeout + 5  # Allow 5s buffer for gRPC overhead 注：为 gRPC 开销预留 5s 缓冲
            # 为 gRPC 开销预留 5s buffer
            response = await self._stub.ExecuteCommand(request, timeout=cmd_timeout)
            logger.info("Sandbox gRPC execute_command completed", extra={"session_id": session_id, "operation": "execute_command", "success": response.success})
            return (
                response.success,
                response.stdout,
                response.stderr,
                response.exit_code,
                response.error,
                {
                    "execution_time_ms": response.execution_time_ms,
                },
            )
        except grpc.RpcError as e:
            logger.info("Sandbox gRPC execute_command completed", extra={"session_id": session_id, "operation": "execute_command", "success": False})
            return (False, "", "", 1, f"gRPC error: {e.details()}", {})

    async def close(self):
        """Close the gRPC channel.
        关闭 gRPC channel。"""
        if self._channel:
            await self._channel.close()
            self._channel = None
            self._stub = None


# Singleton client instance
# 单例 client 实例
_client: SandboxClient | None = None


def get_sandbox_client() -> SandboxClient:
    """Get or create the sandbox client singleton.
    获取或创建 sandbox client 单例。"""
    global _client
    if _client is None:
        _client = SandboxClient()
    return _client


def is_sandbox_enabled() -> bool:
    """Check if WASI sandbox is enabled.
    检查是否启用了 WASI sandbox。"""
    # ══════════════════════════════════════════════════════════════════
    # [CH29][★核心] 整个文件层的隔离强度由一个环境变量决定，而且两处的默认值不一样。
    #   1. 代码里的兜底是关：读不到这个变量就按本地实现走，文件直接落在宿主机上，只剩路径白名单这一道。
    #   2. 发布用的编排文件把它显式设成一，所以线上默认走沙箱；本地裸跑与线上行为因此不同，排查时不能互相引用。
    #   3. 这个开关每次调用现读环境变量，进程内没有缓存，也没有中间态——不存在「一部分工具走沙箱」的情况。
    #   4. 判断影响面要看部署方式：只跑 Python 服务不启 agent-core 时，沙箱分支会因为连不上而整体失败，而不是悄悄退回本地。
    # ══════════════════════════════════════════════════════════════════
    return os.getenv("SHANNON_USE_WASI_SANDBOX", "0") in ("1", "true", "yes")
