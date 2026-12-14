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
        # [SG2:py6.bash-not-sandboxed] sandboxed=False 与 dangerous=True 说的是两件事：前者是「没有文件系统 jail、没有命名空间、没有资源隔离」，后者是「按能力必须挡在默认候选池外」。
        # 真正的约束只有工作目录、环境变量、可执行文件名单三样，而名单里包含 python 与 node；把「有白名单、有工作目录、不过 shell」当成沙箱，就会把 bash 开给多租户。
        # 要真隔离只能换执行面（本仓 firecracker 模式就是这个方向），或明确它只用于单租户可信环境并把这条前提写进文档。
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
            sandboxed=False,  # Runs on the host (not WASI) 注：在宿主机上运行（非 WASI）
            session_aware=True,
            dangerous=True,  # Command execution is inherently dangerous 注：命令执行本身即为危险操作
            cost_per_use=0.002,
        )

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
        # [SG2:py6.bash-env-allowlist] 子进程的环境变量不是整体继承，而是从 SAFE_ENV_VARS 里逐个取，HOME 被改写成会话工作区；模型看不到宿主机上其余的变量。
        # 但 PATH 本身就在白名单里、仍指向宿主机目录，所以「允许的可执行文件」最终解析到哪个二进制由宿主机 PATH 决定，不由这份名单决定。
        # 改白名单时要注意：删掉 PATH 会让所有命令找不到；留着 PATH 就等于把「执行什么」的一半决定权交回宿主机。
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
        if binary not in self.ALLOWED_BINARIES:
            allowed_list = ", ".join(sorted(self.ALLOWED_BINARIES))
            return ToolResult(
                success=False,
                output=None,
                error=f"Command '{binary}' is not allowed. Allowed commands: {allowed_list}",
            )

        # Determine working directory (session workspace)
        # 确定工作目录（session workspace）
        # [SG2:py6.bash-allowlist-argv0] 白名单比的不是整条命令而是切词后的 argv[0]：shlex.split 之后取第一个词，不在 ALLOWED_BINARIES 里就返回失败并附上全部允许项。
        # 它前面还有一道原始字符串扫描：出现竖线、分号、&&、||、重定向符、美元括号、反引号或换行就直接拒绝，连引号里的分号也算，所以带这些字符的参数根本发不进来。
        # 粒度是可执行文件不是子命令：git 放行等于 git 的一切放行，python 放行等于任意代码放行；名单是类属性，进程起来就固定，运行期不能按租户变化。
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
        workspace = base_dir / session_id

        # Defense in depth: verify resolved path is within base_dir
        # 纵深防御：校验解析后的路径位于 base_dir 之内
        # [SG2:py6.bash-filter-dead-code] 危险标记挡不住这个工具进候选池：能挡的 filter_tools_for_agent 全仓没有调用者，真正在跑的是按任务类型过滤的 filter_tools_by_task_type。
        # 那条路径还要两个前提：context.tool_filtering_enabled 为真，且候选工具多于 5 个；默认不满足，preset 给的允许名单就是全集，bash 照样可选。
        # 而且按任务类型过滤全程不读 dangerous 字段，所以 dangerous=True 只影响对外清单与显式排除，不影响循环里能不能调它。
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
                # [SG2:py6.bash-exec-no-shell] 起进程用 create_subprocess_exec：argv 数组直接交给操作系统，cwd 指向会话工作区，env 只留白名单，没有 shell、没有中间解释器。
                # 所以分号、管道、命令替换即使漏过前面的检查也不会被当成语法，注入这一类被结构性消除，剩下的风险是允许的程序本身能干什么；工作目录只是默认目录，不是只能访问这个目录，子进程仍能按绝对路径读写整台机器。
                # 超时走 wait_for 加 proc.kill()，杀的是直接子进程，它自己再起的孙子进程不保证一起结束。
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
