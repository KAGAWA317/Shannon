"""
# ══════════════════════════════════════════════════════════════════
# [CH29][导读] 本章的主战场：读、写、编辑、删除四个工具，加上路径白名单与会话工作区，全在这一个文件里。
#   1. 角色：文件类工具的落地实现，每个类只管一件操作，安全判断全部下沉到文件顶部那几个私有函数。
#   2. 必看：读侧为什么读回来的不是原文、编辑侧为什么只认字符串锚点、允许目录是怎么一层层算出来的。
#   3. 可跳过：列表与搜索两个类，它们是同一套路径校验的只读变体，篇幅很长但结论与读文件一致。
#   4. 上下游：上游是注册表给的调用与模型给的参数，下游是宿主机文件系统，或者沙箱客户端那条 gRPC。
# ══════════════════════════════════════════════════════════════════
File Operation Tools - Safe file read/write/edit operations with session isolation
文件操作 tool——带 session 隔离的安全文件读/写/编辑操作
"""

import fnmatch
import json
import logging
import os
import re
from pathlib import Path
from typing import Any

import aiofiles
import yaml

from ..base import Tool, ToolMetadata, ToolParameter, ToolParameterType, ToolResult
from .sandbox_client import get_sandbox_client, is_sandbox_enabled

logger = logging.getLogger(__name__)


def _validate_session_id(session_id: str) -> str:
    """Validate session_id to prevent path traversal attacks.
    校验 session_id 以防止路径穿越攻击。

    Args:
        session_id: Raw session ID from request
            request 中的原始 session ID

    Returns:
        Sanitized session ID safe for use in paths
        可安全用于路径的已清理 session ID

    Raises:
        ValueError: If session_id contains path traversal attempts or invalid characters
        当 session_id 包含路径穿越尝试或非法字符时抛出 ValueError
    """
    if not session_id:
        return "default"

    # Limit length to prevent filesystem issues (check early)
    # 限制长度以避免文件系统问题（尽早检查）
    if len(session_id) > 128:
        raise ValueError("Invalid session_id: too long (max 128 chars)")

    # SECURITY: Match Rust validation - ASCII alphanumeric + hyphen + underscore only
    # 安全提示：与 Rust 侧校验保持一致——仅允许 ASCII 字母数字、连字符和下划线
    # This prevents path traversal, hidden files, shell metacharacters, and Unicode tricks
    # 这可防止路径穿越、隐藏文件、shell 元字符以及 Unicode 花招
    # [SG2:py6.fileops.id-charset] 会话标识与用户标识会被直接拼进目录名，这里做的是字符集白名单而不是转义；以为它会清理非法字符会误判失败原因——不合规是直接抛错。
    # 会话标识允许 ASCII 字母数字与 - _ .，长度封顶 128，含两个点或以点开头一律拒绝；用户标识更严，连点都不许。
    # 空会话标识回落成 default，空用户标识直接报错；带冒号或中文的号会在这里失败，这个摩擦力是有意留的。
    if not all(c.isascii() and (c.isalnum() or c in "-_.") for c in session_id):
        raise ValueError(
            "Invalid session_id: must contain only ASCII alphanumeric, hyphen, or underscore"
        )

    # Block path traversal patterns (defense in depth)
    # 拦截路径穿越模式（纵深防御）
    if ".." in session_id or session_id.startswith("."):
        raise ValueError("Invalid session_id: path traversal not allowed")

    return session_id


def _validate_user_id(user_id: str) -> str:
    """Validate user_id to prevent path traversal attacks.
    校验 user_id 以防止路径穿越攻击。

    Args:
        user_id: Raw user ID from request/session context.
            request 或 session context 中的原始 user ID。

    Returns:
        Sanitized user ID safe for filesystem paths.
        可安全用于文件系统路径的已清理 user ID。

    Raises:
        ValueError: If user_id contains traversal attempts or invalid characters.
        当 user_id 包含穿越尝试或非法字符时抛出 ValueError。
    """
    if not isinstance(user_id, str) or not user_id:
        raise ValueError("Invalid user_id: empty")

    if len(user_id) > 128:
        raise ValueError("Invalid user_id: too long (max 128 chars)")

    if not all(c.isascii() and (c.isalnum() or c in "-_") for c in user_id):
        raise ValueError(
            "Invalid user_id: must contain only ASCII alphanumeric, hyphen, or underscore"
        )

    if ".." in user_id or user_id.startswith("."):
        raise ValueError("Invalid user_id: path traversal not allowed")

    return user_id


def _get_session_workspace(session_context: dict | None = None) -> Path:
    """Get or create session workspace directory.
    获取或创建 session workspace 目录。

    Args:
        session_context: Optional session context containing session_id
            可选的 session context，包含 session_id

    Returns:
        Path to session workspace directory (created if needed)
        session workspace 目录的路径（必要时会创建）

    Raises:
        ValueError: If session_id is invalid
        当 session_id 非法时抛出 ValueError
    """
    raw_session_id = (session_context or {}).get("session_id", "default")
    session_id = _validate_session_id(raw_session_id)

    base_dir = Path(
        os.getenv("SHANNON_SESSION_WORKSPACES_DIR", "/tmp/shannon-sessions")
    ).resolve()
    session_workspace = base_dir / session_id

    # Double-check the resolved path is within base_dir (defense in depth)
    # 再次确认解析后的路径位于 base_dir 之内（纵深防御）
    session_workspace_resolved = session_workspace.resolve()
    if not str(session_workspace_resolved).startswith(str(base_dir)):
        raise ValueError("Invalid session_id: path escape attempt detected")

    session_workspace.mkdir(parents=True, exist_ok=True)
    return session_workspace


def _get_allowed_dirs(session_context: dict | None = None) -> list[Path]:
    """Get list of allowed directories for file operations.
    获取文件操作允许的目录列表。

    Args:
        session_context: Optional session context containing session_id
            可选的 session context，包含 session_id

    Returns:
        List of allowed base directories
        允许的基础目录列表
    """
    # [SG2:py6.fileops.allowed-dirs-five-sources] 允许目录不是常量，是这里现拼出来的五路来源：会话工作区、用户记忆目录、环境变量 SHANNON_WORKSPACE、只有开发开关打开时的当前目录、只有显式放行时的 /tmp。
    # 六个文件工具类都拿这份列表判越界，改这里等于改全部工具的可达范围；把它读成一个固定白名单会漏掉后两项默认关闭的开关。
    # 用户记忆目录在首次访问时就地创建，所以「列一次允许目录」这个动作本身带副作用。
    allowed_dirs = [_get_session_workspace(session_context)]

    # Add user persistent memory directory if user_id is available
    # 若存在 user_id 则加入用户持久化 memory 目录
    user_id = (session_context or {}).get("user_id", "")
    if user_id:
        validated_user_id = _validate_user_id(user_id)
        memory_base = Path(
            os.getenv("SHANNON_USER_MEMORY_DIR", "/tmp/shannon-users")
        ).resolve()
        # [SG2:py6.fileops.memory-dir-shared] 允许目录不止会话工作区：用户级记忆目录是第二个，路径是 SHANNON_USER_MEMORY_DIR/<user_id>/memory，跨会话共享；以为隔离覆盖全部路径会误判能读到什么。
        # 同一 user_id 的每次会话落在同一物理目录，首次访问就 mkdir；上一轮写下的笔记下一轮直接能读，不需要数据库。
        # 同一函数还会按环境变量追加 SHANNON_WORKSPACE、显式开启的 cwd 与全局 /tmp，最多五个允许目录；记忆目录在宿主机上，重启不丢、没有过期与容量上限。
        memory_dir = memory_base / validated_user_id / "memory"
        # Create memory dir on first access (Rust MemoryManager may not have run yet)
        # 首次访问时创建 memory 目录（Rust 的 MemoryManager 可能尚未执行）
        memory_dir.mkdir(parents=True, exist_ok=True)
        allowed_dirs.append(memory_dir)

    # Add SHANNON_WORKSPACE if set
    # 若设置了 SHANNON_WORKSPACE 则加入
    if workspace := os.getenv("SHANNON_WORKSPACE"):
        allowed_dirs.append(Path(workspace).resolve())

    # Dev-only: allow cwd when explicitly enabled
    # 仅开发环境：显式启用时允许当前工作目录
    if os.getenv("SHANNON_DEV_ALLOW_CWD") in ("1", "true", "yes"):
        allowed_dirs.append(Path.cwd().resolve())

    # Legacy /tmp support - DISABLED by default for session isolation security
    # 旧版 /tmp 支持——出于 session 隔离安全考虑默认关闭
    # Enable only if explicitly needed via SHANNON_ALLOW_GLOBAL_TMP=1
    # 仅在确有需要时通过 SHANNON_ALLOW_GLOBAL_TMP=1 启用
    if os.getenv("SHANNON_ALLOW_GLOBAL_TMP") in ("1", "true", "yes"):
        allowed_dirs.append(Path("/tmp").resolve())

    return allowed_dirs


def _is_allowed(target: Path, base: Path) -> bool:
    """Check if target path is within base directory.
    检查目标路径是否位于基础目录之内。

    Args:
        target: Path to check (should be resolved)
            待检查的路径（应已 resolve）
        base: Allowed base directory (should be resolved)
            允许的基础目录（应已 resolve）

    Returns:
        True if target is within base, False otherwise
        目标位于基础目录之内时返回 True，否则返回 False
    """
    try:
        # [SG2:py6.fileops.relative-check] 判断越界用 target.relative_to(base)：能相对化就在里面，抛 ValueError 就在外面；以为字符串前缀比较等价会漏掉同前缀兄弟目录。
        # sessions-evil 在字符串前缀下会被当成 sessions 的子目录，相对化则正确判为在外。
        # 前提是两边都已 resolve：读与编辑先 resolve(strict=True)，写用不带 strict 的 resolve，少这一步符号链接指向外面也照样通过。
        target.relative_to(base)
        return True
    except ValueError:
        return False


class FileReadTool(Tool):
    """
    Safe file reading tool with sandboxing support and session isolation
    支持 sandbox 与 session 隔离的安全文件读取 tool
    """

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="file_read",
            version="1.0.0",
            description="Read contents of a file from session workspace",
            category="file",
            author="Shannon",
            requires_auth=False,
            rate_limit=100,
            timeout_seconds=10,
            memory_limit_mb=256,
            sandboxed=True,
            session_aware=True,
            dangerous=False,
            cost_per_use=0.0,
        )

    def _get_parameters(self) -> list[ToolParameter]:
        return [
            ToolParameter(
                name="path",
                type=ToolParameterType.STRING,
                description="Path to the file to read",
                required=True,
            ),
            ToolParameter(
                name="offset",
                type=ToolParameterType.INTEGER,
                description="Line number to start reading from (1-based). Omit to read from beginning.",
                required=False,
                default=0,
            ),
            ToolParameter(
                name="limit",
                type=ToolParameterType.INTEGER,
                description="Maximum number of lines to read. Omit to read entire file.",
                required=False,
                default=0,
            ),
            ToolParameter(
                name="encoding",
                type=ToolParameterType.STRING,
                description="File encoding",
                required=False,
                default="utf-8",
                enum=["utf-8", "ascii", "latin-1"],
            ),
            ToolParameter(
                name="max_size_mb",
                type=ToolParameterType.INTEGER,
                description="Maximum file size in MB to read",
                required=False,
                default=10,
                min_value=1,
                max_value=100,
            ),
        ]

    async def _execute_impl(
        self,
        session_context: dict | None = None,
        observer: Any | None = None,
        **kwargs,
    ) -> ToolResult:
        """
        Read file contents safely with session isolation.
        在 session 隔离下安全地读取文件内容。

        Args:
            session_context: Optional session context containing session_id
                可选的 session context，包含 session_id
            observer: Optional callback for status updates (unused)
                可选的状态更新回调（未使用）
            **kwargs: Tool parameters (path, encoding, max_size_mb)
                tool 参数（path、encoding、max_size_mb）
        """
        file_path = kwargs["path"]
        encoding = kwargs.get("encoding", "utf-8")
        max_size_mb = kwargs.get("max_size_mb", 10)
        offset = kwargs.get("offset", 0)
        limit = kwargs.get("limit", 0)

        # Proxy to WASI sandbox if enabled
        # 若启用了 WASI sandbox 则代理过去
        if is_sandbox_enabled():
            session_id = (session_context or {}).get("session_id", "default")
            user_id = (session_context or {}).get("user_id", "")
            client = get_sandbox_client()
            success, content, error, metadata = await client.file_read(
                session_id=session_id,
                user_id=user_id,
                path=file_path,
                max_bytes=max_size_mb * 1024 * 1024,
                encoding=encoding,
            )
            if success:
                logger.info(
                    "Sandbox file_read success",
                    extra={
                        "session_id": session_id,
                        "path": file_path,
                        "sandbox_enabled": True,
                    },
                )
                # Try to parse JSON/YAML like the Python implementation
                # 与 Python 实现一致，尝试解析 JSON/YAML
                if file_path.endswith(".json"):
                    try:
                        content = json.loads(content)
                    except json.JSONDecodeError:
                        pass
                elif file_path.endswith((".yaml", ".yml")):
                    try:
                        content = yaml.safe_load(content)
                    except yaml.YAMLError:
                        pass
                return ToolResult(
                    success=True,
                    output=content,
                    metadata={"path": file_path, **metadata},
                )
            else:
                logger.warning(
                    "Sandbox file_read failed",
                    extra={
                        "session_id": session_id,
                        "path": file_path,
                        "sandbox_enabled": True,
                        "error": error,
                    },
                )
                return ToolResult(success=False, output=None, error=error)

        # Fall through to Python implementation if sandbox not enabled
        # 若未启用 sandbox，则落到 Python 实现
        try:
            # Validate path
            # 校验路径
            path = Path(file_path)

            # Resolve canonical path to avoid symlink escapes
            # 解析规范路径以避免 symlink 逃逸
            try:
                path_absolute = path.resolve(strict=True)
            except FileNotFoundError:
                return ToolResult(
                    success=False, output=None, error=f"File not found: {file_path}"
                )

            # Get allowed directories based on session context
            # 基于 session context 获取允许的目录
            allowed_dirs = _get_allowed_dirs(session_context)

            if not any(_is_allowed(path_absolute, base) for base in allowed_dirs):
                session_id = (session_context or {}).get("session_id", "default")
                logger.warning(
                    "file_read access denied",
                    extra={
                        "session_id": session_id,
                        "path": str(path_absolute),
                        "sandbox_enabled": is_sandbox_enabled(),
                    },
                )
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Reading {path_absolute} is not allowed. Use session workspace.",
                )

            # Check if it's a file (not directory)
            # 检查是否为文件（而非目录）
            if not path_absolute.is_file():
                return ToolResult(
                    success=False, output=None, error=f"Path is not a file: {file_path}"
                )

            # Check file size
            # 检查文件大小
            file_size_mb = path_absolute.stat().st_size / (1024 * 1024)
            if file_size_mb > max_size_mb:
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"File too large: {file_size_mb:.2f}MB (max: {max_size_mb}MB)",
                )

            # Read file
            # 读取文件
            async with aiofiles.open(path, encoding=encoding) as f:
                content = await f.read()

            file_extension = path.suffix.lower()
            total_lines = content.count("\n") + (1 if content and not content.endswith("\n") else 0)

            # Apply offset/limit for line-range reads
            # 对按行范围读取应用 offset/limit
            # [SG2:py6.fileops.read-not-verbatim] 带 offset 或 limit 时返回的是加了行号的视图，整篇读时又按扩展名把内容解析成对象；以为读到的就是原文、可以原样写回会丢内容。
            # 行号是六位右对齐加制表符，每行还做了 rstrip——缩进保留、行尾空格没了；.json 走 json.loads、.yaml/.yml 走 yaml.safe_load，注释、键顺序、引号风格在解析那刻消失。
            # 解析失败会静默退回原始字符串且不留标记，同一份读结果可能是对象也可能是文本；写侧只有整篇覆盖与追加，读一半再整篇写回会删掉没读到的部分且不报错。
            if offset > 0 or limit > 0:
                lines = content.splitlines(keepends=True)
                start = max(0, offset - 1)  # 1-based to 0-based 注：1-based 转为 0-based
                end = start + limit if limit > 0 else len(lines)
                selected = lines[start:end]
                # Format with line numbers
                # 附加行号格式化
                numbered = []
                for i, line in enumerate(selected, start=start + 1):
                    numbered.append(f"{i:>6}\t{line.rstrip()}")
                parsed_content = "\n".join(numbered)
            else:
                # Full file read — detect and parse structured formats
                # 完整读取文件——检测并解析结构化格式
                parsed_content = content
                if file_extension == ".json":
                    try:
                        parsed_content = json.loads(content)
                    except json.JSONDecodeError:
                        pass
                elif file_extension in [".yaml", ".yml"]:
                    try:
                        parsed_content = yaml.safe_load(content)
                    except yaml.YAMLError:
                        pass

            session_id = (session_context or {}).get("session_id", "default")
            logger.info(
                "file_read success",
                extra={
                    "session_id": session_id,
                    "path": str(path_absolute),
                    "sandbox_enabled": is_sandbox_enabled(),
                },
            )
            metadata = {
                "path": str(path_absolute),
                "size_bytes": path_absolute.stat().st_size,
                "encoding": encoding,
                "file_type": file_extension,
                "total_lines": total_lines,
            }
            if offset > 0:
                metadata["offset"] = offset
            if limit > 0:
                metadata["limit"] = limit
            return ToolResult(
                success=True,
                output=parsed_content,
                metadata=metadata,
            )

        except UnicodeDecodeError:
            return ToolResult(
                success=False,
                output=None,
                error=f"Unable to decode file with encoding: {encoding}",
            )
        except Exception as e:
            return ToolResult(
                success=False, output=None, error=f"Error reading file: {str(e)}"
            )


class FileWriteTool(Tool):
    """
    Safe file writing tool with sandboxing support and session isolation
    支持 sandbox 与 session 隔离的安全文件写入 tool
    """

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="file_write",
            version="1.0.0",
            description="Write content to a file in session workspace",
            category="file",
            author="Shannon",
            requires_auth=True,  # Writing requires auth 注：写操作需要鉴权
            # 写入操作需要 authentication
            rate_limit=50,
            timeout_seconds=10,
            memory_limit_mb=256,
            sandboxed=True,
            session_aware=True,
            dangerous=True,  # File writing is potentially dangerous 注：写文件存在潜在危险
            # 文件写入具有潜在危险
            cost_per_use=0.001,
        )

    def _get_parameters(self) -> list[ToolParameter]:
        return [
            ToolParameter(
                name="path",
                type=ToolParameterType.STRING,
                description="Path where to write the file",
                required=True,
            ),
            ToolParameter(
                name="content",
                type=ToolParameterType.STRING,
                description="Content to write to the file",
                required=True,
            ),
            ToolParameter(
                name="mode",
                type=ToolParameterType.STRING,
                description="Write mode: 'overwrite' replaces existing file, 'append' adds to end",
                required=False,
                default="overwrite",
                enum=["overwrite", "append"],
            ),
            ToolParameter(
                name="encoding",
                type=ToolParameterType.STRING,
                description="File encoding",
                required=False,
                default="utf-8",
                enum=["utf-8", "ascii", "latin-1"],
            ),
            ToolParameter(
                name="create_dirs",
                type=ToolParameterType.BOOLEAN,
                description="Create parent directories if they don't exist",
                required=False,
                default=True,
            ),
        ]

    async def _execute_impl(
        self,
        session_context: dict | None = None,
        observer: Any | None = None,
        **kwargs,
    ) -> ToolResult:
        """
        Write content to file safely with session isolation.
        在 session 隔离下安全地将内容写入文件。

        Args:
            session_context: Optional session context containing session_id
                可选的 session context，包含 session_id
            observer: Optional callback for status updates (unused)
                可选的状态更新回调（未使用）
            **kwargs: Tool parameters (path, content, mode, encoding, create_dirs)
                tool 参数（path、content、mode、encoding、create_dirs）
        """
        file_path = kwargs["path"]
        content = kwargs["content"]
        mode = kwargs.get("mode", "overwrite")
        encoding = kwargs.get("encoding", "utf-8")
        create_dirs = kwargs.get("create_dirs", True)

        # Proxy to WASI sandbox if enabled
        # 若启用了 WASI sandbox 则代理过去
        if is_sandbox_enabled():
            session_id = (session_context or {}).get("session_id", "default")
            user_id = (session_context or {}).get("user_id", "")
            client = get_sandbox_client()
            success, bytes_written, error, metadata = await client.file_write(
                session_id=session_id,
                user_id=user_id,
                path=file_path,
                content=content,
                append=(mode == "append"),
                create_dirs=create_dirs,
                encoding=encoding,
            )
            if success:
                logger.info(
                    "Sandbox file_write success",
                    extra={
                        "session_id": session_id,
                        "path": file_path,
                        "sandbox_enabled": True,
                        "content_length": len(content),
                    },
                )
                return ToolResult(
                    success=True,
                    output=file_path,
                    metadata={
                        "path": file_path,
                        "size_bytes": bytes_written,
                        "mode": mode,
                        "encoding": encoding,
                        "created_dirs": create_dirs,
                        **metadata,
                    },
                )
            else:
                logger.warning(
                    "Sandbox file_write failed",
                    extra={
                        "session_id": session_id,
                        "path": file_path,
                        "sandbox_enabled": True,
                        "error": error,
                    },
                )
                return ToolResult(success=False, output=None, error=error)

        # Fall through to Python implementation if sandbox not enabled
        # 若未启用 sandbox，则落到 Python 实现
        try:
            path = Path(file_path)

            # Canonicalize to avoid symlink escapes (don't use strict=True for writes)
            # 规范化路径以避免 symlink 逃逸（写操作不要使用 strict=True）
            path_absolute = path.resolve()

            # Get allowed directories based on session context
            # 基于 session context 获取允许的目录
            allowed_dirs = _get_allowed_dirs(session_context)

            if not any(_is_allowed(path_absolute, base) for base in allowed_dirs):
                session_id = (session_context or {}).get("session_id", "default")
                logger.warning(
                    "file_write access denied",
                    extra={
                        "session_id": session_id,
                        "path": str(path_absolute),
                        "sandbox_enabled": is_sandbox_enabled(),
                    },
                )
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Writing to {path_absolute} is not allowed. Use session workspace.",
                )

            # Create parent directories if requested
            # 按请求创建父目录
            if create_dirs:
                path.parent.mkdir(parents=True, exist_ok=True)
            elif not path.parent.exists():
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Parent directory does not exist: {path.parent}",
                )

            # Determine write mode
            # 确定写入模式
            write_mode = "w" if mode == "overwrite" else "a"

            # Write file
            # 写入文件
            async with aiofiles.open(path, mode=write_mode, encoding=encoding) as f:
                await f.write(content)

            # Get file stats after writing
            # 写入后获取文件状态
            stats = path.stat()

            session_id = (session_context or {}).get("session_id", "default")
            logger.info(
                "file_write success",
                extra={
                    "session_id": session_id,
                    "path": str(path),
                    "sandbox_enabled": is_sandbox_enabled(),
                    "content_length": len(content),
                },
            )
            return ToolResult(
                success=True,
                output=str(path),
                metadata={
                    "path": str(path),
                    "size_bytes": stats.st_size,
                    "mode": mode,
                    "encoding": encoding,
                    "created_dirs": create_dirs,
                },
            )

        except Exception as e:
            return ToolResult(
                success=False, output=None, error=f"Error writing file: {str(e)}"
            )


class FileListTool(Tool):
    """
    List files in a directory with session isolation
    在 session 隔离下列出目录中的文件
    """

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="file_list",
            version="1.0.0",
            description="List files in a directory within session workspace",
            category="file",
            author="Shannon",
            requires_auth=False,
            rate_limit=100,
            timeout_seconds=5,
            memory_limit_mb=128,
            sandboxed=True,
            session_aware=True,
            dangerous=False,
            cost_per_use=0.0,
        )

    def _get_parameters(self) -> list[ToolParameter]:
        return [
            ToolParameter(
                name="path",
                type=ToolParameterType.STRING,
                description="Directory path to list",
                required=True,
            ),
            ToolParameter(
                name="pattern",
                type=ToolParameterType.STRING,
                description="File pattern to match (e.g., '*.txt', '*.py')",
                required=False,
                default="*",
            ),
            ToolParameter(
                name="recursive",
                type=ToolParameterType.BOOLEAN,
                description="List files recursively in subdirectories",
                required=False,
                default=False,
            ),
            ToolParameter(
                name="include_hidden",
                type=ToolParameterType.BOOLEAN,
                description="Include hidden files (starting with .)",
                required=False,
                default=False,
            ),
        ]

    async def _execute_impl(
        self,
        session_context: dict | None = None,
        observer: Any | None = None,
        **kwargs,
    ) -> ToolResult:
        """
        List files in directory with session isolation.
        在 session 隔离下列出目录中的文件。

        Args:
            session_context: Optional session context containing session_id
                可选的 session context，包含 session_id
            observer: Optional callback for status updates (unused)
                可选的状态更新回调（未使用）
            **kwargs: Tool parameters (path, pattern, recursive, include_hidden)
                tool 参数（path、pattern、recursive、include_hidden）
        """
        dir_path = kwargs["path"]
        pattern = kwargs.get("pattern", "*")
        recursive = kwargs.get("recursive", False)
        include_hidden = kwargs.get("include_hidden", False)

        # Proxy to WASI sandbox if enabled
        # 若启用了 WASI sandbox 则代理过去
        if is_sandbox_enabled():
            session_id = (session_context or {}).get("session_id", "default")
            user_id = (session_context or {}).get("user_id", "")
            client = get_sandbox_client()
            success, entries, error, metadata = await client.file_list(
                session_id=session_id,
                user_id=user_id,
                path=dir_path,
                pattern=pattern,
                recursive=recursive,
                include_hidden=include_hidden,
            )
            if success:
                logger.info(
                    "Sandbox file_list success",
                    extra={
                        "session_id": session_id,
                        "path": dir_path,
                        "sandbox_enabled": True,
                    },
                )
                return ToolResult(
                    success=True,
                    output=entries,
                    metadata={
                        "directory": dir_path,
                        "pattern": pattern,
                        "recursive": recursive,
                        **metadata,
                    },
                )
            else:
                logger.warning(
                    "Sandbox file_list failed",
                    extra={
                        "session_id": session_id,
                        "path": dir_path,
                        "sandbox_enabled": True,
                        "error": error,
                    },
                )
                return ToolResult(success=False, output=None, error=error)

        # Fall through to Python implementation if sandbox not enabled
        # 若未启用 sandbox，则落到 Python 实现
        try:
            # [SG2:py6.fileops.sandbox-shortcut] file_list 里沙箱开关一开就直接返回，本地路径校验与允许目录检查根本不执行；以为两条路走同一套校验会误判隔离由谁负责。
            # 同一份参数原样交给 SandboxClient.file_list（path/pattern/recursive/include_hidden 加 session_id/user_id），失败只回一句 error。
            # 成功时把 pattern、recursive 与沙箱返回的 metadata 合并后返回；旧注释把这一步写成 file_edit，实际所在函数是 file_list。
            path = Path(dir_path)

            # Resolve and validate path
            # 解析并校验路径
            try:
                path_absolute = path.resolve(strict=True)
            except FileNotFoundError:
                return ToolResult(
                    success=False, output=None, error=f"Directory not found: {dir_path}"
                )

            # Get allowed directories based on session context
            # 基于 session context 获取允许的目录
            allowed_dirs = _get_allowed_dirs(session_context)

            if not any(_is_allowed(path_absolute, base) for base in allowed_dirs):
                session_id = (session_context or {}).get("session_id", "default")
                logger.warning(
                    "file_list access denied",
                    extra={
                        "session_id": session_id,
                        "path": str(path_absolute),
                        "sandbox_enabled": is_sandbox_enabled(),
                    },
                )
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Listing {path_absolute} is not allowed. Use session workspace.",
                )

            if not path_absolute.is_dir():
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Path is not a directory: {dir_path}",
                )

            # List files
            # 列出文件
            files = []

            if recursive:
                # Use rglob for recursive search
                # 递归搜索使用 rglob
                file_iter = path.rglob(pattern)
            else:
                file_iter = path.glob(pattern)

            for file_path in file_iter:
                # Skip hidden files if not requested
                # 未要求时跳过隐藏文件
                if not include_hidden and file_path.name.startswith("."):
                    continue

                if file_path.is_file():
                    files.append(
                        {
                            "name": file_path.name,
                            "path": str(file_path),
                            "size_bytes": file_path.stat().st_size,
                            "is_file": True,
                        }
                    )
                elif file_path.is_dir():
                    files.append(
                        {
                            "name": file_path.name,
                            "path": str(file_path),
                            "is_file": False,
                        }
                    )

            session_id = (session_context or {}).get("session_id", "default")
            logger.info(
                "file_list success",
                extra={
                    "session_id": session_id,
                    "path": str(path),
                    "sandbox_enabled": is_sandbox_enabled(),
                },
            )
            return ToolResult(
                success=True,
                output=files,
                metadata={
                    "directory": str(path),
                    "pattern": pattern,
                    "recursive": recursive,
                    "file_count": sum(1 for f in files if f["is_file"]),
                    "dir_count": sum(1 for f in files if not f["is_file"]),
                },
            )

        except Exception as e:
            return ToolResult(
                success=False, output=None, error=f"Error listing directory: {str(e)}"
            )


# Binary file extensions to skip during content search
# 内容搜索时需要跳过的二进制扩展名
_BINARY_EXTENSIONS = frozenset({
    ".png", ".jpg", ".jpeg", ".gif", ".bmp", ".ico", ".svg", ".webp",
    ".mp3", ".mp4", ".wav", ".avi", ".mov", ".mkv", ".flac",
    ".zip", ".tar", ".gz", ".bz2", ".xz", ".7z", ".rar",
    ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
    ".exe", ".dll", ".so", ".dylib", ".o", ".a", ".pyc", ".pyo",
    ".wasm", ".class", ".jar",
    ".sqlite", ".db", ".bin", ".dat",
})


class FileSearchTool(Tool):
    """
    Search file contents in the workspace for a text query (grep equivalent).
    在 workspace 中按文本查询搜索文件内容（等价于 grep）。
    Returns matching lines with file paths and line numbers.
    返回匹配行及其文件路径与行号。
    """

    # Safety limits
    # 安全限制
    _MAX_QUERY_LENGTH = 200
    _MAX_FILES_TO_SCAN = 1000
    _MAX_FILE_SIZE_BYTES = 500 * 1024  # 500KB 注：500KB
    _MAX_CONTEXT_LINES = 5

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="file_search",
            version="1.0.0",
            description="Search file contents in the workspace for a text query (grep equivalent). Returns matching lines with file paths and line numbers.",
            category="file",
            author="Shannon",
            requires_auth=False,
            rate_limit=50,
            timeout_seconds=15,
            memory_limit_mb=256,
            sandboxed=True,
            session_aware=True,
            dangerous=False,
            cost_per_use=0.0,
        )

    def _get_parameters(self) -> list[ToolParameter]:
        return [
            ToolParameter(
                name="query",
                type=ToolParameterType.STRING,
                description="Text to search for (case-insensitive, max 200 chars)",
                required=True,
            ),
            ToolParameter(
                name="path",
                type=ToolParameterType.STRING,
                description="Directory to search in (default: workspace root)",
                required=False,
                default=".",
            ),
            ToolParameter(
                name="max_results",
                type=ToolParameterType.INTEGER,
                description="Maximum matching lines to return (default: 20)",
                required=False,
                default=20,
            ),
            ToolParameter(
                name="regex",
                type=ToolParameterType.BOOLEAN,
                description="Treat query as a regular expression (default: false)",
                required=False,
                default=False,
            ),
            ToolParameter(
                name="include",
                type=ToolParameterType.STRING,
                description="Glob pattern to filter files (e.g., '*.py', '*.txt')",
                required=False,
                default=None,
            ),
            ToolParameter(
                name="context_lines",
                type=ToolParameterType.INTEGER,
                description="Number of lines before/after each match to include (0-5, default: 0)",
                required=False,
                default=0,
            ),
        ]

    async def _execute_impl(
        self,
        session_context: dict | None = None,
        observer: Any | None = None,
        **kwargs,
    ) -> ToolResult:
        """
        Search file contents for a text query with session isolation.
        在 session 隔离下按文本查询搜索文件内容。

        Args:
            session_context: Optional session context containing session_id
                可选的 session context，包含 session_id
            observer: Optional callback for status updates (unused)
                可选的状态更新回调（未使用）
            **kwargs: Tool parameters (query, path, max_results)
                tool 参数（query、path、max_results）
        """
        query = kwargs.get("query", "")
        search_path = kwargs.get("path", ".")
        max_results = kwargs.get("max_results", 20)
        use_regex = kwargs.get("regex", False)
        include = kwargs.get("include", None)
        context_lines = min(kwargs.get("context_lines", 0), self._MAX_CONTEXT_LINES)

        # Proxy to WASI sandbox if enabled
        # 若启用了 WASI sandbox 则代理过去
        if is_sandbox_enabled():
            session_id = (session_context or {}).get("session_id", "default")
            client = get_sandbox_client()
            success, matches, error, metadata = await client.file_search(
                session_id=session_id,
                query=query,
                path=search_path,
                max_results=max_results,
                regex=use_regex,
                include=include or "",
                context_lines=context_lines,
            )
            if success:
                logger.info("Sandbox file_search success", extra={"session_id": session_id, "query": query, "sandbox_enabled": True})
                return ToolResult(success=True, output=matches, metadata={"query": query, "directory": search_path, **metadata})
            else:
                logger.warning("Sandbox file_search failed", extra={"session_id": session_id, "query": query, "sandbox_enabled": True, "error": error})
                return ToolResult(success=False, output=None, error=error)

        # Validate query
        # 校验查询
        if not query or not query.strip():
            return ToolResult(
                success=False, output=None, error="Search query cannot be empty"
            )

        if len(query) > self._MAX_QUERY_LENGTH:
            return ToolResult(
                success=False,
                output=None,
                error=f"Search query too long (max {self._MAX_QUERY_LENGTH} chars)",
            )

        # Compile regex or prepare substring matcher
        # 编译正则或准备子串匹配器
        if use_regex:
            try:
                pattern = re.compile(query, re.IGNORECASE)
            except re.error as e:
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Invalid regex pattern: {e}",
                )
            def match_fn(line: str) -> bool:
                return pattern.search(line) is not None
        else:
            query_lower = query.lower()

            def match_fn(line: str) -> bool:
                return query_lower in line.lower()

        try:
            # Resolve workspace directory
            # 解析 workspace 目录
            workspace = _get_session_workspace(session_context)

            # Resolve search path relative to workspace
            # 相对于 workspace 解析搜索路径
            if search_path in (".", "", None):
                search_dir = workspace
            else:
                search_dir = (workspace / search_path).resolve()

            # Verify search dir is within allowed directories
            # 校验搜索目录位于允许的目录之内
            allowed_dirs = _get_allowed_dirs(session_context)
            if not any(_is_allowed(search_dir, base) for base in allowed_dirs):
                session_id = (session_context or {}).get("session_id", "default")
                logger.warning(
                    "file_search access denied",
                    extra={
                        "session_id": session_id,
                        "path": str(search_dir),
                        "sandbox_enabled": is_sandbox_enabled(),
                    },
                )
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Searching {search_dir} is not allowed. Use session workspace.",
                )

            if not search_dir.exists():
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Directory not found: {search_path}",
                )

            if not search_dir.is_dir():
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Path is not a directory: {search_path}",
                )

            # Walk files and search contents
            # 遍历文件并搜索内容
            matches = []
            files_scanned = 0

            for file_path in sorted(search_dir.rglob("*")):
                if len(matches) >= max_results:
                    break

                if files_scanned >= self._MAX_FILES_TO_SCAN:
                    break

                # Skip directories
                # 跳过目录
                if not file_path.is_file():
                    continue

                # Skip hidden files/directories
                # 跳过隐藏文件/目录
                parts = file_path.relative_to(search_dir).parts
                if any(part.startswith(".") for part in parts):
                    continue

                # Skip binary files by extension
                # 按扩展名跳过二进制文件
                if file_path.suffix.lower() in _BINARY_EXTENSIONS:
                    continue

                # Apply include glob filter on filename
                # 按文件名应用 include glob 过滤
                if include and not fnmatch.fnmatch(file_path.name, include):
                    continue

                # Skip files that are too large
                # 跳过过大的文件
                try:
                    if file_path.stat().st_size > self._MAX_FILE_SIZE_BYTES:
                        continue
                except OSError:
                    continue

                files_scanned += 1

                # Read and search file contents
                # 读取并搜索文件内容
                try:
                    async with aiofiles.open(
                        file_path, encoding="utf-8", errors="ignore"
                    ) as f:
                        if context_lines > 0:
                            # Read all lines for context support
                            # 为支持 context 而读取全部行
                            all_lines = [
                                ln.rstrip("\n\r") async for ln in f
                            ]
                            for line_idx, line in enumerate(all_lines):
                                if match_fn(line):
                                    rel_path = str(
                                        file_path.relative_to(workspace)
                                    )
                                    start = max(0, line_idx - context_lines)
                                    end = min(
                                        len(all_lines),
                                        line_idx + context_lines + 1,
                                    )
                                    ctx = [
                                        {
                                            "line": start + i + 1,
                                            "content": all_lines[start + i],
                                        }
                                        for i in range(end - start)
                                    ]
                                    matches.append(
                                        {
                                            "file": rel_path,
                                            "line": line_idx + 1,
                                            "content": line,
                                            "context": ctx,
                                        }
                                    )
                                    if len(matches) >= max_results:
                                        break
                        else:
                            line_num = 0
                            async for line in f:
                                line_num += 1
                                if match_fn(line.rstrip("\n\r")):
                                    rel_path = str(
                                        file_path.relative_to(workspace)
                                    )
                                    matches.append(
                                        {
                                            "file": rel_path,
                                            "line": line_num,
                                            "content": line.rstrip("\n\r"),
                                        }
                                    )
                                    if len(matches) >= max_results:
                                        break
                except (UnicodeDecodeError, OSError, PermissionError):
                    # Skip files that can't be read as text
                    # 跳过无法按文本读取的文件
                    continue

            session_id = (session_context or {}).get("session_id", "default")
            logger.info(
                "file_search success",
                extra={
                    "session_id": session_id,
                    "query": query,
                    "path": str(search_dir),
                    "files_scanned": files_scanned,
                    "matches_found": len(matches),
                    "sandbox_enabled": is_sandbox_enabled(),
                },
            )

            return ToolResult(
                success=True,
                output=matches,
                metadata={
                    "query": query,
                    "directory": str(search_dir),
                    "files_scanned": files_scanned,
                    "matches_found": len(matches),
                    "max_results": max_results,
                    "truncated": len(matches) >= max_results,
                },
            )

        except Exception as e:
            return ToolResult(
                success=False,
                output=None,
                error=f"Error searching files: {str(e)}",
            )


class FileEditTool(Tool):
    """
    Edit file contents by replacing exact text matches.
    通过替换精确文本匹配来编辑文件内容。
    Supports insert (anchor + new text), delete (old_text → empty), and replace.
    支持插入（anchor + 新文本）、删除（old_text → 空）以及替换。
    Uses string matching (not line numbers) for safe concurrent edits.
    使用字符串匹配（而非行号）以保证并发编辑安全。
    """

    _MAX_OLD_TEXT_LENGTH = 10000
    _MAX_NEW_TEXT_LENGTH = 50000
    _MAX_FILE_SIZE_BYTES = 10 * 1024 * 1024  # 10MB 注：10MB

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="file_edit",
            version="1.0.0",
            description=(
                "Edit a file by replacing exact text. Use old_text to match existing content "
                "and new_text to replace it. Set new_text to empty string to delete. "
                "old_text must match exactly one location in the file (unless replace_all=true)."
            ),
            category="file",
            author="Shannon",
            requires_auth=True,
            rate_limit=50,
            timeout_seconds=10,
            memory_limit_mb=256,
            sandboxed=True,
            session_aware=True,
            dangerous=True,
            cost_per_use=0.001,
        )

    def _get_parameters(self) -> list[ToolParameter]:
        return [
            ToolParameter(
                name="path",
                type=ToolParameterType.STRING,
                description="Path to the file to edit",
                required=True,
            ),
            ToolParameter(
                name="old_text",
                type=ToolParameterType.STRING,
                description="Exact text to find and replace. Must match file content exactly (including whitespace/indentation).",
                required=True,
            ),
            ToolParameter(
                name="new_text",
                type=ToolParameterType.STRING,
                description="Text to replace old_text with. Use empty string to delete the matched text.",
                required=True,
            ),
            ToolParameter(
                name="replace_all",
                type=ToolParameterType.BOOLEAN,
                description="Replace all occurrences (default: false, requires unique match)",
                required=False,
                default=False,
            ),
        ]

    async def _execute_impl(
        self,
        session_context: dict | None = None,
        observer: Any | None = None,
        **kwargs,
    ) -> ToolResult:
        file_path = kwargs["path"]
        old_text = kwargs["old_text"]
        new_text = kwargs["new_text"]
        replace_all = kwargs.get("replace_all", False)

        if not old_text:
            return ToolResult(success=False, output=None, error="old_text cannot be empty")

        if old_text == new_text:
            return ToolResult(success=False, output=None, error="old_text and new_text are identical")

        if len(old_text) > self._MAX_OLD_TEXT_LENGTH:
            return ToolResult(
                success=False, output=None,
                error=f"old_text too long ({len(old_text)} chars, max {self._MAX_OLD_TEXT_LENGTH})",
            )
        if len(new_text) > self._MAX_NEW_TEXT_LENGTH:
            return ToolResult(
                success=False, output=None,
                error=f"new_text too long ({len(new_text)} chars, max {self._MAX_NEW_TEXT_LENGTH})",
            )

        # Proxy to WASI sandbox if enabled
        # 若启用了 WASI sandbox 则代理过去
        if is_sandbox_enabled():
            session_id = (session_context or {}).get("session_id", "default")
            client = get_sandbox_client()
            success, snippet, error, metadata = await client.file_edit(
                session_id=session_id,
                path=file_path,
                old_text=old_text,
                new_text=new_text,
                replace_all=replace_all,
            )
            if success:
                logger.info("Sandbox file_edit success", extra={"session_id": session_id, "path": file_path, "sandbox_enabled": True})
                return ToolResult(success=True, output={"message": f"Replaced {metadata.get('replacements', 1)} occurrence(s)", "snippet": snippet}, metadata={"path": file_path, **metadata})
            else:
                logger.warning("Sandbox file_edit failed", extra={"session_id": session_id, "path": file_path, "sandbox_enabled": True, "error": error})
                return ToolResult(success=False, output=None, error=error)

        try:
            path = Path(file_path)

            # Resolve and validate path
            # 解析并校验路径
            try:
                path_absolute = path.resolve(strict=True)
            except FileNotFoundError:
                return ToolResult(success=False, output=None, error=f"File not found: {file_path}")

            allowed_dirs = _get_allowed_dirs(session_context)
            if not any(_is_allowed(path_absolute, base) for base in allowed_dirs):
                return ToolResult(
                    success=False, output=None,
                    error=f"Editing {path_absolute} is not allowed. Use session workspace.",
                )

            if not path_absolute.is_file():
                return ToolResult(success=False, output=None, error=f"Not a file: {file_path}")

            if path_absolute.stat().st_size > self._MAX_FILE_SIZE_BYTES:
                return ToolResult(
                    success=False, output=None,
                    error=f"File too large (max {self._MAX_FILE_SIZE_BYTES // (1024*1024)}MB)",
                )

            # Read current content
            # 读取当前内容
            async with aiofiles.open(path_absolute, encoding="utf-8") as f:
                content = await f.read()

            # Count occurrences
            # 统计出现次数
            count = content.count(old_text)

            if count == 0:
                # Provide context to help the agent fix the match
                # 提供 context 以帮助 agent 修正匹配
                # [SG2:py6.fileops.edit-anchor-count] 编辑的全部安全性压在 content.count(old_text) 上：零次失败、多次且没开全替换也失败；以为这里会做模糊匹配或最近邻会误判它的容错。
                # 零命中把锚点前 100 字符回显给模型（换行显式写成 \n）；多次命中提示补更多上下文或开 replace_all。
                # 数的是字符串不是行，同一个词在注释和代码里都出现也会被算成多处；代价是模型必须精确复现空白与缩进。
                snippet = old_text[:100].replace("\n", "\\n")
                return ToolResult(
                    success=False, output=None,
                    error=f"old_text not found in file. No match for: {snippet}...",
                )

            if count > 1 and not replace_all:
                return ToolResult(
                    success=False, output=None,
                    error=(
                        f"old_text matches {count} locations. "
                        "Provide more surrounding context to make the match unique, "
                        "or set replace_all=true to replace all occurrences."
                    ),
                )

            # Perform replacement
            # 执行替换
            if replace_all:
                new_content = content.replace(old_text, new_text)
            else:
                new_content = content.replace(old_text, new_text, 1)

            # Write back
            # 写回文件
            async with aiofiles.open(path_absolute, mode="w", encoding="utf-8") as f:
                # [SG2:py6.fileops.edit-no-version-check] 「并发安全」在这里只是「不依赖行号」：读全文、数字符串、整篇写回，中间没有锁、没有版本号、不比修改时间；以为它有冲突检测会误判并发写的结果。
                # 两个执行同时改同一文件的不同区域，后写的把先写的整段盖掉，两次都返回成功。
                # 字符串匹配只挡得住「锚点被别人改过」（那时零命中报错），挡不住「锚点没动、文件其它部分变了」。
                await f.write(new_content)

            session_id = (session_context or {}).get("session_id", "default")
            logger.info(
                "file_edit success",
                extra={
                    "session_id": session_id,
                    "path": str(path_absolute),
                    "replacements": count if replace_all else 1,
                },
            )

            # Show a snippet around the edit for confirmation
            # 展示编辑位置附近的片段以便确认
            edit_pos = new_content.find(new_text) if new_text else content.find(old_text)
            context_start = max(0, edit_pos - 50)
            context_end = min(len(new_content), edit_pos + len(new_text) + 50) if new_text else min(len(content), edit_pos + 50)
            snippet = new_content[context_start:context_end] if new_text else "(text deleted)"

            return ToolResult(
                success=True,
                output={
                    "message": f"Replaced {count if replace_all else 1} occurrence(s)",
                    "snippet": snippet,
                },
                metadata={
                    "path": str(path_absolute),
                    "replacements": count if replace_all else 1,
                    "old_length": len(old_text),
                    "new_length": len(new_text),
                    "file_size_after": len(new_content),
                },
            )

        except UnicodeDecodeError:
            return ToolResult(success=False, output=None, error="File is not valid UTF-8")
        except Exception as e:
            return ToolResult(success=False, output=None, error=f"Error editing file: {str(e)}")


class FileDeleteTool(Tool):
    """
    Delete file(s) or empty directories from the session workspace.
    从 session workspace 删除文件或空目录。
    Supports glob patterns for batch deletion. Cannot delete non-empty directories.
    支持用 glob 模式批量删除。无法删除非空目录。
    Only operates within /workspace — /memory/ paths are rejected.
    仅在 /workspace 内操作——/memory/ 路径会被拒绝。
    """

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="file_delete",
            version="1.0.0",
            description=(
                "Delete a file, empty directory, or batch of files matching a glob pattern "
                "from the session workspace. Cannot delete non-empty directories or /memory/ paths."
            ),
            category="file",
            author="Shannon",
            requires_auth=True,
            rate_limit=50,
            timeout_seconds=10,
            memory_limit_mb=256,
            sandboxed=True,
            session_aware=True,
            dangerous=True,
            cost_per_use=0.001,
        )

    def _get_parameters(self) -> list[ToolParameter]:
        return [
            ToolParameter(
                name="path",
                type=ToolParameterType.STRING,
                description="Path to delete (file or empty directory). When pattern is set, this is the base directory to search in.",
                required=True,
            ),
            ToolParameter(
                name="pattern",
                type=ToolParameterType.STRING,
                description="Glob pattern for batch deletion (e.g. '*.tmp', '*.log'). When set, deletes all matching files under path.",
                required=False,
                default="",
            ),
            ToolParameter(
                name="recursive",
                type=ToolParameterType.BOOLEAN,
                description="Search subdirectories when using pattern (default: false)",
                required=False,
                default=False,
            ),
        ]

    async def _execute_impl(
        self,
        session_context: dict | None = None,
        observer: Any | None = None,
        **kwargs,
    ) -> ToolResult:
        target_path = kwargs["path"]
        pattern = kwargs.get("pattern", "")
        recursive = kwargs.get("recursive", False)

        # Proxy to WASI sandbox if enabled
        # 若启用了 WASI sandbox 则代理过去
        if is_sandbox_enabled():
            session_id = (session_context or {}).get("session_id", "default")
            client = get_sandbox_client()
            success, deleted_count, deleted_paths, error = await client.file_delete(
                session_id=session_id,
                path=target_path,
                pattern=pattern,
                recursive=recursive,
            )
            if success:
                logger.info(
                    "Sandbox file_delete success",
                    extra={
                        "session_id": session_id,
                        "path": target_path,
                        "deleted_count": deleted_count,
                        "sandbox_enabled": True,
                    },
                )
                return ToolResult(
                    success=True,
                    output={
                        "message": f"Deleted {deleted_count} item(s)",
                        "deleted_paths": deleted_paths,
                    },
                    metadata={
                        "path": target_path,
                        "pattern": pattern,
                        "deleted_count": deleted_count,
                    },
                )
            else:
                logger.warning(
                    "Sandbox file_delete failed",
                    extra={
                        "session_id": session_id,
                        "path": target_path,
                        "sandbox_enabled": True,
                        "error": error,
                    },
                )
                return ToolResult(success=False, output=None, error=error)

        # Local filesystem fallback — workspace only (not memory)
        # 本地文件系统兜底——仅限 workspace（不含 memory）
        # Explicit /memory/ guard — matches Rust hard-reject pattern (sandbox_service.rs:1223)
        # 显式 /memory/ 防护——与 Rust 的硬拒绝模式一致（sandbox_service.rs:1223）
        if target_path.startswith("/memory/") or target_path.startswith("/memory") \
                or target_path.startswith("memory/") or target_path == "memory":
            return ToolResult(
                success=False,
                output=None,
                error="Deleting from /memory/ is not allowed. file_delete only works in workspace.",
            )
        try:
            workspace = _get_session_workspace(session_context)

            # [SG2:py6.fileops.delete-memory-guard] file_delete 在本地分支开头单独挡了记忆目录：路径以 /memory/、/memory、memory/ 开头或等于 memory 直接失败；以为写入与编辑也有这道会误判谁能改记忆。
            # 写入与编辑走允许目录清单，记忆目录是放行的；删除的本地分支只用会话工作区，记忆目录本来也过不了越界检查，这道判断是更早的第二层。
            # 它只在本地分支生效，沙箱开着时删除交给沙箱客户端；它比的是原始路径字符串，绝对路径 /memory/... 正是靠它挡住——工作区拼接对绝对路径不起作用。
            if pattern:
                # Glob batch mode
                # glob 批量模式
                base_dir = (workspace / target_path).resolve()
                if not _is_allowed(base_dir, workspace):
                    return ToolResult(
                        success=False,
                        output=None,
                        error=f"Deleting from {target_path} is not allowed. Use session workspace.",
                    )
                if not base_dir.is_dir():
                    return ToolResult(
                        success=False,
                        output=None,
                        error=f"Base path is not a directory: {target_path}",
                    )

                if recursive:
                    matches = list(base_dir.rglob(pattern))
                else:
                    matches = list(base_dir.glob(pattern))

                # Filter to workspace-allowed paths only
                # 仅保留 workspace 允许的路径
                matches = [m for m in matches if _is_allowed(m.resolve(), workspace)]

                # Sort by depth descending so files are deleted before parent dirs
                # 按深度降序排序，确保先删文件再删父目录
                matches.sort(key=lambda p: len(p.parts), reverse=True)

                deleted_paths = []
                for match in matches:
                    try:
                        if match.is_file() or match.is_symlink():
                            match.unlink()
                            deleted_paths.append(str(match.relative_to(workspace)))
                        elif match.is_dir():
                            # Only delete empty directories
                            # 仅删除空目录
                            try:
                                match.rmdir()
                                deleted_paths.append(str(match.relative_to(workspace)))
                            except OSError:
                                pass  # Non-empty directory, skip 注：非空目录，跳过
                                # 非空目录，跳过
                    except OSError:
                        continue

                session_id = (session_context or {}).get("session_id", "default")
                logger.info(
                    "file_delete glob success",
                    extra={
                        "session_id": session_id,
                        "path": target_path,
                        "pattern": pattern,
                        "deleted_count": len(deleted_paths),
                    },
                )
                return ToolResult(
                    success=True,
                    output={
                        "message": f"Deleted {len(deleted_paths)} item(s)",
                        "deleted_paths": deleted_paths,
                    },
                    metadata={
                        "path": target_path,
                        "pattern": pattern,
                        "deleted_count": len(deleted_paths),
                    },
                )
            else:
                # Single target mode
                # 单一目标模式
                path = (workspace / target_path).resolve()
                if not _is_allowed(path, workspace):
                    return ToolResult(
                        success=False,
                        output=None,
                        error=f"Deleting {target_path} is not allowed. Use session workspace.",
                    )

                if not path.exists():
                    # Idempotent: not-found is success
                    # 幂等：未找到即视为成功
                    return ToolResult(
                        success=True,
                        output={"message": "Path does not exist (nothing to delete)", "deleted_paths": []},
                        metadata={"path": target_path, "deleted_count": 0},
                    )

                rel_path = str(path.relative_to(workspace))

                if path.is_file() or path.is_symlink():
                    path.unlink()
                elif path.is_dir():
                    try:
                        path.rmdir()  # Only empty directories 注：只删空目录
                        # 仅空目录
                    except OSError:
                        return ToolResult(
                            success=False,
                            output=None,
                            error=f"Directory is not empty: {target_path}. Delete files inside first.",
                        )
                else:
                    return ToolResult(
                        success=False,
                        output=None,
                        error=f"Unsupported file type: {target_path}",
                    )

                session_id = (session_context or {}).get("session_id", "default")
                logger.info(
                    "file_delete success",
                    extra={
                        "session_id": session_id,
                        "path": target_path,
                        "deleted": rel_path,
                    },
                )
                return ToolResult(
                    success=True,
                    output={
                        "message": f"Deleted: {rel_path}",
                        "deleted_paths": [rel_path],
                    },
                    metadata={"path": target_path, "deleted_count": 1},
                )

        except Exception as e:
            return ToolResult(
                success=False, output=None, error=f"Error deleting file: {str(e)}"
            )
