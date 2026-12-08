"""
Bash Executor Tool - Execute allowlisted commands with session isolation
Bash Executor tool——在 session 隔离下执行 allowlist 内的命令

Design note: Uses asyncio.create_subprocess_exec() with shell=False + an allowlist
of binaries to avoid shell injection. Blocklists alone are not sufficient.
设计说明：使用 asyncio.create_subprocess_exec() 配合 shell=False 与二进制 allowlist，
以避免 shell 注入。仅靠 blocklist 并不充分。
"""

import asyncio
import os
import shlex
from pathlib import Path
from typing import Any

from ..base import Tool, ToolMetadata, ToolParameter, ToolParameterType, ToolResult
from .file_ops import _validate_session_id


# ══════════════════════════════════════════════════════════════════
# [CH25][导读] 这是本章最需要警惕的一个文件：它执行任意命令，但跑在宿主机上，不在沙箱里。
#   1. 角色：把一条命令字符串变成宿主机上的一个子进程，靠「不经过 shell + 二进制白名单 + 工作目录 + 精简环境变量」约束。
#   2. 必看：白名单里到底有哪些可执行文件（python、node、git 都在），以及从校验到起进程的完整顺序。
#   3. 可跳过：参数定义与各类错误分支，形态固定。
#   4. 上下游：上游是工具注册表与角色 preset，下游是宿主机的操作系统——这条链上没有任何虚拟化。
# ══════════════════════════════════════════════════════════════════
class BashExecutorTool(Tool):
    """Execute allowlisted commands in a session workspace (shell=False).
    在 session workspace 中执行 allowlist 内的命令（shell=False）。

    Security model:
    安全模型：
    - Uses shell=False to prevent shell injection
      - 使用 shell=False 防止 shell 注入
    - Allowlist of approved binaries only
      - 仅允许 allowlist 中批准的二进制
    - Blocks shell metacharacters as defense-in-depth
      - 拦截 shell 元字符作为纵深防御
    - Executes in session-isolated workspace directory
      - 在 session 隔离的 workspace 目录中执行
    - Timeout enforcement to prevent hanging commands
      - 强制 timeout 以防止命令挂起
    """

    # Safe environment variables to pass to subprocesses
    # 传递给子进程的安全环境变量
    # SECURITY: Do NOT add API keys, tokens, or credentials here
    # 安全提示：切勿在此添加 API key、token 或凭据
    # ══════════════════════════════════════════════════════════════════
    # [CH25][!避坑] 环境变量是白名单传递，不是整体继承；并且家目录被改写成了会话工作区。
    #   1. 平时最容易图省事直接继承整个环境，于是模型写一行打印环境变量的代码，就把所有密钥打出来了。
    #   2. 这里只挑系统必需项与构建工具变量，凭据类一个都不在；注释里还专门写明「不要把密钥、令牌、凭据加进来」。
    #   3. 改家目录的收益是双份：工具把配置写到用户目录时落在工作区里（会话内可见、可清理），同时避免污染真实的家目录。
    #   4. 边界：白名单里的 PATH 仍指向宿主机的可执行目录，所以「允许的可执行文件」到底解析到哪个文件，取决于宿主机的 PATH。
    # ══════════════════════════════════════════════════════════════════
    SAFE_ENV_VARS = {
        # System essentials
        # 系统必需项
        "PATH",
        "HOME",
        "USER",
        "SHELL",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TERM",
        "TZ",
        # Build tools
        # 构建工具
        "GOPATH",
        "GOROOT",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "NODE_PATH",
        "NPM_CONFIG_PREFIX",
        "PYTHONPATH",
        "VIRTUAL_ENV",
        # Git (no tokens)
        # Git（不含 token）
        "GIT_AUTHOR_NAME",
        "GIT_AUTHOR_EMAIL",
        "GIT_COMMITTER_NAME",
        "GIT_COMMITTER_EMAIL",
        # Shannon session context (safe)
        # Shannon session context（安全项）
        "SHANNON_SESSION_ID",
        "SHANNON_SESSION_WORKSPACES_DIR",
    }

    # Keep this small and boring; expand via config/env only if needed
    # 保持精简、无惊喜；仅在确有需要时通过 config/env 扩展
    # NOTE: 'env' command removed - exposes all environment variables including secrets
    # 注意：已移除 'env' 命令——它会暴露包括 secret 在内的所有环境变量
    ALLOWED_BINARIES = {
        "git",
        "ls",
        "pwd",
        "rg",
        "cat",
        "head",
        "tail",
        "wc",
        "grep",
        "find",
        "go",
        "cargo",
        "pytest",
        "python",
        "python3",
        "node",
        "npm",
        "make",
        "echo",
        "which",
        "mkdir",
        "rm",
        "cp",
        "mv",
        "touch",
        "diff",
        "sort",
        "uniq",
    }

    # Disallow shell metacharacters (defense-in-depth on top of shell=False)
    # 禁止 shell 元字符（在 shell=False 之上再加一层纵深防御）
    DISALLOWED_SUBSTRINGS = ["|", ";", "&&", "||", ">", "<", "$(", "`", "\n", "\r", "$(("]

    def _get_metadata(self) -> ToolMetadata:
        return ToolMetadata(
            name="bash",
            version="1.0.0",
            description="Execute allowlisted commands with output capture in a session workspace. Uses shell=False for security.",
            category="system",
            author="Shannon",
            requires_auth=True,
            rate_limit=20,  # 20 executions per minute 注：每分钟 20 次执行
            timeout_seconds=30,
            memory_limit_mb=512,
            # ══════════════════════════════════════════════════════════════════
            # [CH25][!防学歪] 这个工具的元数据写着「不在沙箱里」，同时标了危险——两个字段描述的是不同的事，别把它们当成同一层保证。
            #   1. 现状：没有文件系统 jail、没有命名空间、没有资源隔离；隔离只有工作目录、环境变量、可执行文件名单三样，而名单里包含 python 与 node。
            #   2. 照抄会出的事：看到「有白名单、有工作目录、不经过 shell」就以为这是沙箱，然后把 bash 开给多租户——任意租户都能以服务进程身份读整台机器上的文件。
            #   3. 标准做法：要么把它换到容器或 microVM 里执行（本仓的 firecracker 模式就是这个方向），要么明确它只在单租户可信环境开放，并把这条前提写进文档。
            # ══════════════════════════════════════════════════════════════════
            sandboxed=False,  # Runs on the host (not WASI) 注：在宿主机上运行（非 WASI）
            session_aware=True,
            dangerous=True,  # Command execution is inherently dangerous 注：命令执行本身即为危险操作
            cost_per_use=0.002,
        )

    # ══════════════════════════════════════════════════════════════════
    # [CH25][跳过] 从参数定义到执行函数之前是工具的入参 schema，只是把命令与超时暴露给模型，阅读时直接跳过。
    #   1. 唯一的信息量在超时的上下限：默认十秒、最大三十，和元数据里的三十秒对得上。
    #   2. 跳过它不影响理解白名单怎么匹配、进程怎么起。
    #   3. 真要看参数强转规则，去 tools/base.py，不在这里。
    # ══════════════════════════════════════════════════════════════════
    def _get_parameters(self) -> list[ToolParameter]:
        return [
            ToolParameter(
                name="command",
                type=ToolParameterType.STRING,
                description="Command to execute. Must start with an allowed binary (git, ls, python, etc.).",
                required=True,
            ),
            ToolParameter(
                name="timeout",
                type=ToolParameterType.INTEGER,
                description="Command timeout in seconds (max 30)",
                required=False,
                default=10,
                min_value=1,
                max_value=30,
            ),
        ]

    async def _execute_impl(
        self,
        session_context: dict | None = None,
        observer: Any | None = None,
        **kwargs,
    ) -> ToolResult:
        """Execute command safely with session isolation.
        在 session 隔离下安全执行命令。

        Args:
            session_context: Optional session context containing session_id
                可选的 session context，包含 session_id
            observer: Optional callback for status updates (unused)
                可选的状态更新回调（未使用）
            **kwargs: Tool parameters (command, timeout)
                tool 参数（command、timeout）

        Returns:
            ToolResult with stdout, stderr, and exit_code
            包含 stdout、stderr 和 exit_code 的 ToolResult
        """
        command = kwargs["command"]
        timeout = kwargs.get("timeout", 10)

        # Check for shell metacharacters (defense-in-depth)
        # 检查 shell 元字符（纵深防御）
        for substr in self.DISALLOWED_SUBSTRINGS:
            if substr in command:
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Shell features are not allowed. Found '{substr}' in command.",
                )

        # Parse args (shell=False execution)
        # 解析参数（以 shell=False 方式执行）
        try:
            argv = shlex.split(command)
        except ValueError as e:
            return ToolResult(
                success=False,
                output=None,
                error=f"Invalid command quoting: {str(e)}",
            )

        if not argv:
            return ToolResult(success=False, output=None, error="Empty command")

        # Check if binary is in allowlist
        # 检查二进制是否在 allowlist 中
        binary = argv[0]
        # ══════════════════════════════════════════════════════════════════
        # [CH25][★核心] 白名单匹配发生在切词之后、起进程之前：拿切出来的第一个词去比一个固定集合，不在里面就直接返回失败。
        #   1. 为什么必须先切词：命令是一整串字符串，引号语义要先处理掉；先切再比，才能保证比的是真正的可执行名，而不是某个前缀或带路径的变体。
        #   2. 为什么白名单不是黑名单：黑名单要枚举所有危险命令，永远漏；白名单只枚举允许的，漏了就是功能不可用，会立刻被发现。
        #   3. 但粒度是「可执行文件」不是「子命令」：git 允许，git 能做的事就都允许；python 允许，任意代码就都允许。这一层的安全性完全取决于名单里放了什么。
        #   4. 状态归属：名单是类属性，进程启动即固定，运行期不能按用户或租户变化。
        # ══════════════════════════════════════════════════════════════════
        if binary not in self.ALLOWED_BINARIES:
            allowed_list = ", ".join(sorted(self.ALLOWED_BINARIES))
            return ToolResult(
                success=False,
                output=None,
                error=f"Command '{binary}' is not allowed. Allowed commands: {allowed_list}",
            )

        # Determine working directory (session workspace)
        # 确定工作目录（session workspace）
        raw_session_id = (session_context or {}).get("session_id", "default")
        try:
            session_id = _validate_session_id(raw_session_id)
        except ValueError as e:
            return ToolResult(
                success=False,
                output=None,
                error=str(e),
                metadata={"command": command},
            )

        base_dir = Path(
            os.getenv("SHANNON_SESSION_WORKSPACES_DIR", "/tmp/shannon-sessions")
        ).resolve()
        # ══════════════════════════════════════════════════════════════════
        # [CH25][→下一站] 工作目录拼出来之后，这个工具剩下的部分就是起进程、等结果、超时杀掉。
        #   1. 下一站：python/llm-service/llm_service/tools/registry.py :: filter_tools_for_agent | 跨边界字段变化：工具的危险标记从工具类传到注册表，再传到网关的 403 判断。
        #   2. 关键落差：filter_tools_for_agent 无生产调用者；真正生效的是 filter_tools_by_task_type，危险检查只在补位那一步；默认不走任务过滤时，preset 的允许名单就是全集，bash 照样能进候选池。
        #   3. 也就是说「默认不给」和「永远不给」是两件事，读下一站时要盯住那个全集是怎么来的。
        # ══════════════════════════════════════════════════════════════════
        workspace = base_dir / session_id

        # Defense in depth: verify resolved path is within base_dir
        # 纵深防御：校验解析后的路径位于 base_dir 之内
        workspace_resolved = workspace.resolve()
        if not str(workspace_resolved).startswith(str(base_dir)):
            return ToolResult(
                success=False,
                output=None,
                error="Invalid session_id: path escape attempt detected",
                metadata={"command": command},
            )

        workspace.mkdir(parents=True, exist_ok=True)

        try:
            # Create subprocess with shell=False (using create_subprocess_exec, not shell)
            # 以 shell=False 创建子进程（使用 create_subprocess_exec，而非 shell）
            # This is the safe pattern - no shell interpretation of arguments
            # 这是安全模式——参数不会被 shell 解释
            # SECURITY: Only pass safe env vars to prevent secret exfiltration
            # 安全提示：仅传递安全环境变量，防止 secret 外泄
            # API keys, tokens, and credentials are NOT passed to subprocesses
            # API key、token 和凭据不会传递给子进程
            safe_env = {
                k: v for k, v in os.environ.items()
                if k in self.SAFE_ENV_VARS
            }
            # Override HOME to isolate subprocess and add session context
            # 覆盖 HOME 以隔离子进程，并注入 session context
            safe_env["HOME"] = str(workspace)
            safe_env["SHANNON_SESSION_ID"] = session_id

            # ══════════════════════════════════════════════════════════════════
            # [CH25][★核心] 起进程这一步用了三个约束：不经过 shell、工作目录指向会话工作区、环境变量只保留白名单里的。
            #   1. 数据怎么跨层：命令字符串在 Python 里被切成参数数组，直接交给操作系统；没有中间解释器，所以分号、管道、命令替换即使漏过前面的检查也不会被当成语法。
            #   2. 收益：注入这个类别被结构性消除，剩下的风险是「允许的程序本身能干什么」，那是名单的问题，不是转义的问题。
            #   3. 状态归属：子进程生命周期绑在这次调用上，超时就杀掉；工作目录里的文件留在宿主机上，跨请求存活。
            #   4. 边界：工作目录只是「默认目录」，不是「只能访问这个目录」——子进程仍能按绝对路径访问整台机器。
            # ══════════════════════════════════════════════════════════════════
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=str(workspace),
                env=safe_env,
            )

            try:
                stdout, stderr = await asyncio.wait_for(
                    proc.communicate(), timeout=timeout
                )
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
                return ToolResult(
                    success=False,
                    output=None,
                    error=f"Command timed out after {timeout} seconds",
                    metadata={
                        "command": argv,
                        "working_dir": str(workspace),
                        "timed_out": True,
                    },
                )

            stdout_str = stdout.decode("utf-8", errors="replace")
            stderr_str = stderr.decode("utf-8", errors="replace")

            return ToolResult(
                success=proc.returncode == 0,
                output={
                    "stdout": stdout_str,
                    "stderr": stderr_str,
                    "exit_code": proc.returncode,
                },
                error=stderr_str if proc.returncode != 0 else None,
                metadata={
                    "command": argv,
                    "working_dir": str(workspace),
                    "exit_code": proc.returncode,
                    "timed_out": False,
                },
            )

        except FileNotFoundError:
            return ToolResult(
                success=False,
                output=None,
                error=f"Command '{binary}' not found in PATH",
            )
        except PermissionError:
            return ToolResult(
                success=False,
                output=None,
                error=f"Permission denied executing '{binary}'",
            )
        except Exception as e:
            return ToolResult(
                success=False,
                output=None,
                error=f"Execution error: {str(e)}",
            )
