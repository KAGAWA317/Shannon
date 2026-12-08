"""
Session-aware file operations tool that tracks files created/modified in a session
session-aware 的文件操作 tool，跟踪 session 中创建/修改的文件
"""

import os
from pathlib import Path

import aiofiles

from llm_service.tools.base import (
    Tool,
    ToolMetadata,
    ToolParameter,
    ToolParameterType,
    ToolResult,
)


# ══════════════════════════════════════════════════════════════════
# [CH29][导读] 这是另一套写文件的工具，功能与主实现重叠，差别只在它顺手记了一笔「这次会话产出了哪些文件」。
#   1. 角色：会话级产物清单的维护者，写文件是手段，记账才是它存在的理由。
#   2. 必看：清单存在哪、什么时候追加、以及它与主实现相比少了哪些检查。
#   3. 可跳过：列表工具里那段按通配符过滤再逐个取文件大小的循环，纯展示。
#   4. 上下游：上游是调用方传进来的会话上下文，下游是同一块文件系统——它不经过沙箱客户端。
# ══════════════════════════════════════════════════════════════════
class SessionFileWriteTool(Tool):
    """
    Session-aware file write tool that tracks files created during a session.
    session-aware 的文件写入 tool，跟踪 session 期间创建的文件。
    Useful for maintaining context about what files were created/modified in a conversation.
    用于维护对话中创建/修改了哪些文件的 context。
    """

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="session_file_write",
            version="1.0.0",
            description="Write content to a file with session tracking",
            category="file",
            session_aware=True,  # This tool is session-aware 注：该工具具备 session 感知
            # 该 tool 是 session-aware 的
            sandboxed=True,
            rate_limit=100,
        )

    def _get_parameters(self) -> list[ToolParameter]:
        return [
            ToolParameter(
                name="path",
                type=ToolParameterType.STRING,
                description="File path to write to",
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
                description="Write mode: 'w' for overwrite, 'a' for append",
                required=False,
                default="w",
                enum=["w", "a"],
            ),
        ]

    async def _execute_impl(
        self, session_context: dict | None = None, **kwargs
    ) -> ToolResult:
        """
        Write to a file and track it in session context.
        写入文件并在 session context 中记录。
        """
        path = kwargs["path"]
        content = kwargs["content"]
        mode = kwargs.get("mode", "w")

        try:
            # Create parent directories if they don't exist
            # 若父目录不存在则创建
            file_path = Path(path)
            file_path.parent.mkdir(parents=True, exist_ok=True)

            # Write the file
            # 写入文件
            async with aiofiles.open(path, mode) as f:
                await f.write(content)

            # Track in session context if available
            # 若存在 session context 则进行记录
            session_info = {}
            if session_context:
                session_id = session_context.get("session_id", "unknown")
                # ══════════════════════════════════════════════════════════════════
                # [CH29][★核心] 会话产物清单不是扫目录扫出来的，是写的时候顺手往上下文里追加的。
                #   1. 每次写入成功后把路径塞进上下文里的一个列表，重复写同一个文件不会重复记，最后把条数与会话标识一起回给调用方。
                #   2. 收益是不用猜：目录里可能混着别的会话、别的进程写的东西，靠扫描无法区分归属，靠记账则天然只包含本会话的动作。
                #   3. 代价是这份清单只活在调用方传进来的那个字典里，进程重启、请求结束、上下文没被持久化，清单就没了——它是一份尽力而为的旁路记录。
                #   4. 另一个代价是记账与写盘不是一件事：写成功而记账失败、或者上下文根本没传时，文件在磁盘上，清单里没有。
                # ══════════════════════════════════════════════════════════════════
                files_created = session_context.get("files_created", [])

                # Add this file to the session's created files list
                # 将该文件加入 session 的已创建文件列表
                # ══════════════════════════════════════════════════════════════════
                # [CH29][!避坑] 想知道「这次会话产出了什么」，最容易想到的办法是遍历工作区目录看修改时间。
                #   1. 这里反过来做：写的时候记，读的时候只读记录，完全不碰目录。
                #   2. 避开的是归属判断错误：同一个工作区可能被多次会话、多个进程写过，按时间筛会把别人的产物算进来，也会漏掉本会话没改过的旧文件。
                #   3. 代价是记录可能不全，所以列表工具对每一条还会再确认一次文件是否真的存在，把「记了但已删」的情况标出来。
                # ══════════════════════════════════════════════════════════════════
                if path not in files_created:
                    files_created.append(path)

                session_info = {
                    "session_id": session_id,
                    "files_in_session": len(files_created),
                    "session_user": session_context.get("user_id", "unknown"),
                }

            return ToolResult(
                success=True,
                output=f"Successfully wrote {len(content)} bytes to {path}",
                metadata={
                    "path": path,
                    "size": len(content),
                    "mode": mode,
                    "session_tracked": bool(session_context),
                    **session_info,
                },
            )

        except Exception as e:
            return ToolResult(
                success=False, output=None, error=f"Failed to write file: {str(e)}"
            )


class SessionFileListTool(Tool):
    """
    List files created or modified during the current session.
    列出当前 session 期间创建或修改的文件。
    """

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="session_file_list",
            version="1.0.0",
            description="List all files created/modified in the current session",
            category="file",
            session_aware=True,
            sandboxed=True,
            rate_limit=100,
        )

    def _get_parameters(self) -> list[ToolParameter]:
        return [
            ToolParameter(
                name="filter_pattern",
                type=ToolParameterType.STRING,
                description="Optional glob pattern to filter files",
                required=False,
                default="*",
            ),
        ]

    async def _execute_impl(
        self, session_context: dict | None = None, **kwargs
    ) -> ToolResult:
        """
        List files from session context.
        从 session context 中列出文件。
        """
        filter_pattern = kwargs.get("filter_pattern", "*")

        if not session_context:
            return ToolResult(
                success=True,
                output="No session context available",
                metadata={"files": [], "session_tracked": False},
            )

        try:
            files_created = session_context.get("files_created", [])

            # Apply filter if provided
            # 若提供了 filter 则应用
            if filter_pattern and filter_pattern != "*":
                from fnmatch import fnmatch

                # ══════════════════════════════════════════════════════════════════
                # [CH29][跳过] 此处到文件末尾是清单的展示逻辑，非主线，阅读时直接跳过。
                #   1. 它只做三件事：按通配符过滤、逐个取文件大小、拼一句「找到几个文件」。
                #   2. 没有会话上下文时它返回成功加空列表，而不是报错——这类只读工具宁可空着也不打断主流程。
                # ══════════════════════════════════════════════════════════════════
                files_created = [f for f in files_created if fnmatch(f, filter_pattern)]

            # Get file info for each file
            # 获取每个文件的信息
            file_info = []
            for file_path in files_created:
                if os.path.exists(file_path):
                    stat = os.stat(file_path)
                    file_info.append(
                        {"path": file_path, "size": stat.st_size, "exists": True}
                    )
                else:
                    file_info.append({"path": file_path, "exists": False})

            return ToolResult(
                success=True,
                output=f"Found {len(file_info)} files in session",
                metadata={
                    "files": file_info,
                    "session_id": session_context.get("session_id", "unknown"),
                    "total_files": len(files_created),
                    "matched_files": len(file_info),
                    "session_tracked": True,
                },
            )

        except Exception as e:
            return ToolResult(
                success=False,
                output=None,
                error=f"Failed to list session files: {str(e)}",
            )
