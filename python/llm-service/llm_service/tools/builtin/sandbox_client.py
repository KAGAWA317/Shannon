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


class SandboxClient:
    """Client for agent-core SandboxService.
    agent-core SandboxService 的 client。"""

    # Default timeout for gRPC calls (seconds)
    # gRPC 调用的默认 timeout（秒）
    # [SG2:py6.sandbox.channel] 这个文件把 file_ops 的六个文件工具翻译成 7 个 gRPC 方法，是 Python 侧唯一自建 SandboxServiceStub 的地方；把它当进程内实现读，会去 file_ops 里找隔离逻辑，永远找不到。
    # 上游是 file_ops.py 的 FileRead/Write/List/Search/Edit/Delete 六个工具，各自在入口判一次 is_sandbox_enabled()，为假就整段改走本地分支。
    # 回程除 execute_command 的六元组外都是四元组，payload 按方法换型（读是文本、写是字节数、列表是数组），file_delete 只用 (success, count, paths, error) 四位；开关判定在模块级 is_sandbox_enabled 里，要改隔离行为得改那里和环境变量。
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
            request = sandbox_pb2.FileEditRequest(
                session_id=session_id,
                path=path,
                old_text=old_text,
                new_text=new_text,
                replace_all=replace_all,
            )
            # [SG2:py6.sandbox.edit-five-fields] 编辑请求过 gRPC 边界只带 session_id/path/old_text/new_text/replace_all 五个字段（:299-305），没有 user_id；以为编辑和读写一样带用户身份，会在沙箱侧按 user 归属或审计，永远拿到空。
            # 身份字段本就不齐：file_read、file_write、file_list、execute_command 的请求体都有 user_id（:85、:131、:177、:394），file_search、file_edit、file_delete 三个都没有；代价是隔离语义全压进 session_id 一个字符串，伪造它就等于换工作区。
            # 回程只有 snippet 与 replacements/file_size_after（:314-322），不返回整个文件，调用方无法判断文件其它部分有没有被动过。
            # [SG2:py6.sandbox.error-sink] 七个方法各自 except grpc.RpcError 后把错误折成失败返回值、不向上抛；以为调用方要包 try/except，会给每个工具多写一套永不触发的错误处理。
            # 七处 except 在 :101/148/204/266/323/362/421，都先 logger.info 记 session_id、operation、success=False 再返回；返回长度随方法不同，execute_command 是六元组，解包不能照抄。
            # 更早还有 proto 短路：_PROTO_AVAILABLE 为假或 stub 为空时直接返回 "Sandbox proto not available"（七处，:79/:125/:171/:228/:288/:344/:388），一次 gRPC 都不发；排障只剩 e.details() 与那条结构化日志，没有 traceback。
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
        # [SG2:py6.sandbox.exec] execute_command 是这条通道上唯一不走文件语义的能力：带 user_id、返回六元组、超时另有上限；按文件类的四元组解包会错位。
        # 返回 (success, stdout, stderr, exit_code, error, {execution_time_ms})，失败分支也凑满六位、exit_code 填 1。
        # 调用超时 = min(timeout_seconds, MAX_COMMAND_TIMEOUT=60) + 5 秒 gRPC 缓冲；timeout_seconds<=0 才回落到 DEFAULT_TIMEOUT=30，close() 是另一个方法、不在 execute_command 里收尾。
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
    # [SG2:py6.sandbox.toggle] 文件工具走沙箱还是走宿主机，只由 is_sandbox_enabled 现读的 SHANNON_USE_WASI_SANDBOX 决定，代码默认是关；拿本地裸跑的行为推线上隔离会反——编排文件默认把它设成开。
    # 真值只有三个：读到 1/true/yes 才算开（:458），其它一律当关；每次调用现读环境变量，进程内不缓存，不存在「一部分工具走沙箱」。
    # 部署侧默认相反：docker-compose.yml:102/352 与 docker-compose.release.yml:109/311 都写 ${SHANNON_USE_WASI_SANDBOX:-1}；关掉时文件落在宿主机、只剩路径白名单，开着但 agent-core 没起则沙箱分支整体失败返回 gRPC error，不会悄悄退回本地。
    return os.getenv("SHANNON_USE_WASI_SANDBOX", "0") in ("1", "true", "yes")
