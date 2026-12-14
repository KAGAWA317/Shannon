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


class SessionFileWriteTool(Tool):
    """
    Session-aware file write tool that tracks files created during a session.
    session-aware 的文件写入 tool，跟踪 session 期间创建的文件。
    Useful for maintaining context about what files were created/modified in a conversation.
    用于维护对话中创建/修改了哪些文件的 context。
    """

    def _get_metadata(self) -> ToolMetadata:
        # [SG2:py6.session-file.sandbox-claim] 写文件工具的 metadata 声明 sandboxed=True、session_aware=True（:37-44），但实现是 aiofiles 直接写 path、还先 mkdir(parents=True)（:86-91）；以为这个声明会被执行，会误判它和 file_ops 一样受沙箱与路径白名单约束。
        # 全仓没有任何代码读 sandboxed 去决定走向：它只在工具列表接口里被原样回显，不构成约束；本文件也不 import sandbox_client，没有 is_sandbox_enabled 分支。
        # 静默后果：路径写错不会报越界，而是先建出一串目录再写入；回显写的是 len(content) 字符数却标成 bytes，中文按字算。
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
                files_created = session_context.get("files_created", [])

                # Add this file to the session's created files list
                # 将该文件加入 session 的已创建文件列表
                # [SG2:py6.session-file.track] 写成功后才把 path 追加进 session_context 的 files_created 列表，清单是记账记出来的、不是扫目录扫出来的；以为传了上下文就会自动持久化，下次调用会发现清单里只剩刚写的那一个。
                # files_created = session_context.get("files_created", [])（:105）拿的是调用方字典里的那个列表对象，原地 append 才算数；键不存在时拿到的是新建临时列表，append 后没有写回 session_context，整份记录随这次调用丢弃，files_in_session 恒为 1。
                # 去重只比原样字符串（:115-116）：./a.txt 与 a.txt 各记一条；mode="a" 的追加写也同样记成 created，不区分新建与追加；回给调用方的是 session_id、files_in_session、session_user 三个字段（:118-122）。
                # [SG2:py6.session-file.ledger-read] 块本身插在写分支里（:110-114 位于 session_info 与 append 之间），讲的却是清单的读法；把它当写路径的说明读，会去这里找记账逻辑，实际记账在 :115-116。
                # 列表工具只取 session_context["files_created"]（:187），一次目录遍历都没有；逐条 os.path.exists 复核（:204-211），已删的记 {"path":…, "exists": False} 且不带 size 键，按 size 取值会 KeyError。
                # 记进上下文的 path 是写入时的原样字符串，列表侧不解引用也不校验归属：任何被塞进清单的路径都会连 st_size 一起回给调用方（:206-208），这条工具本身就是一条读文件系统元数据的旁路。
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

                # [SG2:py6.session-file.list-filter] 这段是清单的展示层：按通配符过滤、逐条取 st_size、拼一句 Found N files 就返回；当成纯格式化跳过，会漏掉 metadata 里 total_files 与 matched_files 恒等这一条（两者都是过滤后的长度）。
                # 过滤只在 filter_pattern 非空且不等于 "*" 时才做（:191），用的是 fnmatch 不是 glob：* 可跨 / 匹配，"*.py" 命中任意深度的 .py，"sub/*" 同样命中 sub/a/b.py。
                # 无 session_context 时直接 success=True、output="No session context available"、metadata 里 files=[] 且 session_tracked=False（:179-184），不抛错；只看 success 会把这当成「本会话确实没产出文件」。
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
