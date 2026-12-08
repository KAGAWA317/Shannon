//! Safe command implementations for WASI sandbox.
//! WASI sandbox 的安全命令实现。
//!
//! These commands are implemented natively in Rust instead of spawning
//! 这些命令用 Rust 原生实现，而非启动
//! shell processes, eliminating shell injection risks entirely.
//! shell 进程，从而彻底消除 shell 注入风险。

use anyhow::{anyhow, Result};
use std::path::{Path, PathBuf};
use tracing::debug;

/// Safe commands that can be executed in the sandbox.
/// 可在 sandbox 中执行的安全命令。
#[derive(Debug, Clone)]
/*
[CH25][导读] 这是「命令白名单」在 Rust 侧的全部实现：十四个命令，一个枚举，零次 fork。
 1. 角色：把「执行一条命令」变成「解析成一个枚举值，再调用对应的 Rust 函数」，从根上取消 shell 这个解释器。
 2. 必看：首 token 的匹配方式与各命令的小参数解析器，以及路径解析函数——所有路径都要从它过。
 3. 可跳过：每个命令的具体读写实现（列目录的排序、查找的 glob 匹配），形态一致；文件末尾的测试也只覆盖解析。
 4. 上下游：上游是 sandbox_service 的命令执行入口（gRPC 命令通道），下游是宿主机文件系统。
*/
pub enum SafeCommand {
    /// List directory contents
    /// 列出目录内容
    Ls {
        path: String,
        all: bool,  // -a: show hidden
        long: bool, // -l: long format
    },
    /// Print file contents
    /// 输出文件内容
    Cat { path: String },
    /// Print first N lines
    /// 输出前 N 行
    Head { path: String, lines: usize },
    /// Print last N lines
    /// 输出后 N 行
    Tail { path: String, lines: usize },
    /// Count lines/words/bytes
    /// 统计行数/词数/字节数
    Wc { path: String },
    /// Create directory
    /// 创建目录
    Mkdir { path: String, parents: bool },
    /// Remove file or directory
    /// 删除文件或目录
    Rm { path: String, recursive: bool },
    /// Copy file
    /// 复制文件
    Cp { src: String, dst: String },
    /// Move/rename file
    /// 移动/重命名文件
    Mv { src: String, dst: String },
    /// Create empty file
    /// 创建空文件
    Touch { path: String },
    /// Print working directory
    /// 输出当前工作目录
    Pwd,
    /// Print text
    /// 输出文本
    Echo { text: String },
    /// Search for pattern in files
    /// 在文件中搜索模式
    Grep {
        pattern: String,
        path: String,
        ignore_case: bool,
    },
    /// Find files by name
    /// 按名称查找文件
    Find { path: String, name: String },
}

impl SafeCommand {
    /// Shell metacharacters that indicate command injection attempts
    /// 可能表示命令注入尝试的 shell 元字符
    /*
    	[CH25][!避坑] 元字符先拒、再切词，顺序反了就给注入留了窗口。
    	 1. 常见写法是先按空格切、再逐段检查，于是带管道的命令会被切成多段，检查逻辑只看到其中一段，很容易漏。
    	 2. 这里在切词之前对整串做子串拒绝：管道、分号、重定向、命令替换、反引号、换行，任何位置出现都直接报错，不给后续解析器解释的机会。
    	 3. 避开的是「参数里藏一个换行，第二行是另一条命令」——所有基于字符串的命令执行最经典的一刀。
    */
    const DANGEROUS_PATTERNS: &'static [&'static str] =
        &["|", ";", "&&", "||", ">", "<", ">>", "$(", "`", "\n", "\r"];

    /// Parse a command string into a SafeCommand.
    /// 将命令字符串解析为 SafeCommand。
    /*
    	[CH25][★核心] 白名单的匹配方式是「精确等于」：按空格切开，第一个词必须在十四个字面量里，其余参数交给各自的小解析器。
    	 1. 为什么这样够：没有通配、没有前缀匹配、没有 PATH 查找，所以 /bin/rm、./ls、命令串这些变体连表达都表达不出来——它根本不认「一条命令串」这个概念。
    	 2. 元字符检查只是纵深防御：真正的保证来自「解析不出枚举值就没有命令可执行」，而不是那张黑名单；黑名单挡不住所有变形，不能当边界用。
    	 3. 代价与收益：加一条命令要写一个解析器加一个执行器，命令集永远长不大；换来的是不存在注入这个类别，因为没有任何解释器在解析字符串。
    	 4. 状态归属：解析是纯函数，不碰文件系统，同一串输入永远得到同一个枚举值，可以放心在测试里断言。
    */
    pub fn parse(input: &str) -> Result<SafeCommand> {
        // First, reject any dangerous shell metacharacters
        // 先拒绝任何危险的 shell 元字符
        for pattern in Self::DANGEROUS_PATTERNS {
            if input.contains(pattern) {
                return Err(anyhow!("Shell metacharacter not allowed: {}", pattern));
            }
        }

        let parts: Vec<&str> = input.split_whitespace().collect();
        if parts.is_empty() {
            return Err(anyhow!("Empty command"));
        }

        let cmd = parts[0];
        let args = &parts[1..];

        match cmd {
            "ls" => Self::parse_ls(args),
            "cat" => Self::parse_cat(args),
            "head" => Self::parse_head(args),
            "tail" => Self::parse_tail(args),
            "wc" => Self::parse_wc(args),
            "mkdir" => Self::parse_mkdir(args),
            "rm" => Self::parse_rm(args),
            "cp" => Self::parse_cp(args),
            "mv" => Self::parse_mv(args),
            "touch" => Self::parse_touch(args),
            "pwd" => Ok(SafeCommand::Pwd),
            "echo" => Ok(SafeCommand::Echo {
                text: args.join(" "),
            }),
            "grep" => Self::parse_grep(args),
            "find" => Self::parse_find(args),
            _ => Err(anyhow!("Command not allowed: {}", cmd)),
        }
    }

    fn parse_ls(args: &[&str]) -> Result<SafeCommand> {
        let mut path = ".".to_string();
        let mut all = false;
        let mut long = false;

        for arg in args {
            if arg.starts_with('-') {
                if arg.contains('a') {
                    all = true;
                }
                if arg.contains('l') {
                    long = true;
                }
            } else {
                path = arg.to_string();
            }
        }

        Ok(SafeCommand::Ls { path, all, long })
    }

    fn parse_cat(args: &[&str]) -> Result<SafeCommand> {
        if args.is_empty() {
            return Err(anyhow!("cat requires a file path"));
        }
        Ok(SafeCommand::Cat {
            path: args[0].to_string(),
        })
    }

    fn parse_head(args: &[&str]) -> Result<SafeCommand> {
        let mut path = String::new();
        let mut lines = 10;

        let mut i = 0;
        while i < args.len() {
            if args[i] == "-n" && i + 1 < args.len() {
                lines = args[i + 1].parse().unwrap_or(10);
                i += 2;
            } else if !args[i].starts_with('-') {
                path = args[i].to_string();
                i += 1;
            } else {
                i += 1;
            }
        }

        if path.is_empty() {
            return Err(anyhow!("head requires a file path"));
        }
        Ok(SafeCommand::Head { path, lines })
    }

    fn parse_tail(args: &[&str]) -> Result<SafeCommand> {
        let mut path = String::new();
        let mut lines = 10;

        let mut i = 0;
        while i < args.len() {
            if args[i] == "-n" && i + 1 < args.len() {
                lines = args[i + 1].parse().unwrap_or(10);
                i += 2;
            } else if !args[i].starts_with('-') {
                path = args[i].to_string();
                i += 1;
            } else {
                i += 1;
            }
        }

        if path.is_empty() {
            return Err(anyhow!("tail requires a file path"));
        }
        Ok(SafeCommand::Tail { path, lines })
    }

    fn parse_wc(args: &[&str]) -> Result<SafeCommand> {
        let path = args.iter().find(|a| !a.starts_with('-'));
        match path {
            Some(p) => Ok(SafeCommand::Wc {
                path: p.to_string(),
            }),
            None => Err(anyhow!("wc requires a file path")),
        }
    }

    fn parse_mkdir(args: &[&str]) -> Result<SafeCommand> {
        let mut path = String::new();
        let mut parents = false;

        for arg in args {
            if *arg == "-p" {
                parents = true;
            } else if !arg.starts_with('-') {
                path = arg.to_string();
            }
        }

        if path.is_empty() {
            return Err(anyhow!("mkdir requires a path"));
        }
        Ok(SafeCommand::Mkdir { path, parents })
    }

    fn parse_rm(args: &[&str]) -> Result<SafeCommand> {
        let mut path = String::new();
        let mut recursive = false;

        for arg in args {
            if arg.contains('r') && arg.starts_with('-') {
                recursive = true;
            } else if !arg.starts_with('-') {
                path = arg.to_string();
            }
        }

        if path.is_empty() {
            return Err(anyhow!("rm requires a path"));
        }
        Ok(SafeCommand::Rm { path, recursive })
    }

    fn parse_cp(args: &[&str]) -> Result<SafeCommand> {
        let non_flag: Vec<&str> = args
            .iter()
            .filter(|a| !a.starts_with('-'))
            .copied()
            .collect();
        if non_flag.len() < 2 {
            return Err(anyhow!("cp requires source and destination"));
        }
        Ok(SafeCommand::Cp {
            src: non_flag[0].to_string(),
            dst: non_flag[1].to_string(),
        })
    }

    fn parse_mv(args: &[&str]) -> Result<SafeCommand> {
        let non_flag: Vec<&str> = args
            .iter()
            .filter(|a| !a.starts_with('-'))
            .copied()
            .collect();
        if non_flag.len() < 2 {
            return Err(anyhow!("mv requires source and destination"));
        }
        Ok(SafeCommand::Mv {
            src: non_flag[0].to_string(),
            dst: non_flag[1].to_string(),
        })
    }

    fn parse_touch(args: &[&str]) -> Result<SafeCommand> {
        let path = args.iter().find(|a| !a.starts_with('-'));
        match path {
            Some(p) => Ok(SafeCommand::Touch {
                path: p.to_string(),
            }),
            None => Err(anyhow!("touch requires a path")),
        }
    }

    fn parse_grep(args: &[&str]) -> Result<SafeCommand> {
        let mut pattern = String::new();
        let mut path = String::new();
        let mut ignore_case = false;

        let mut i = 0;
        while i < args.len() {
            if args[i] == "-i" {
                ignore_case = true;
                i += 1;
            } else if !args[i].starts_with('-') {
                if pattern.is_empty() {
                    pattern = args[i].to_string();
                } else {
                    path = args[i].to_string();
                }
                i += 1;
            } else {
                i += 1;
            }
        }

        if pattern.is_empty() || path.is_empty() {
            return Err(anyhow!("grep requires pattern and file path"));
        }
        Ok(SafeCommand::Grep {
            pattern,
            path,
            ignore_case,
        })
    }

    fn parse_find(args: &[&str]) -> Result<SafeCommand> {
        let mut path = ".".to_string();
        let mut name = String::new();

        let mut i = 0;
        while i < args.len() {
            if args[i] == "-name" && i + 1 < args.len() {
                name = args[i + 1].to_string();
                i += 2;
            } else if !args[i].starts_with('-') {
                path = args[i].to_string();
                i += 1;
            } else {
                i += 1;
            }
        }

        Ok(SafeCommand::Find { path, name })
    }

    /// Execute the command within a workspace directory.
    /// 在工作区目录内执行命令。
    /*
    	[CH25][→下一站] 命令对象有了，接下来看谁在什么上下文里调用它、工作区从哪来。
    	 1. 下一站：rust/agent-core/src/sandbox_service.rs :: execute_command | 跨边界字段变化：CommandRequest 的会话、用户、命令、超时四个字段进，CommandResponse 的成败、输出、退出码出。
    	 2. 注意失败语义：解析失败不抛 gRPC 错误，而是返回 success=false 加一句错误文本——调用方看到的是「命令没成功」，不是「请求非法」。
    	 3. 这条通道和 python_executor 那条是两套：一个执行命令字符串，一个执行代码，共用的只有工作区。
    */
    pub fn execute(&self, workspace: &Path) -> Result<CommandOutput> {
        self.execute_with_memory(workspace, None)
    }

    /// Execute the command with optional memory workspace access for /memory paths.
    /// 执行命令，可选提供记忆工作区以访问 /memory 路径。
    pub fn execute_with_memory(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
    ) -> Result<CommandOutput> {
        debug!("Executing {:?} in {:?}", self, workspace);

        match self {
            SafeCommand::Ls { path, all, long } => {
                self.exec_ls(workspace, memory_workspace, path, *all, *long)
            }
            SafeCommand::Cat { path } => self.exec_cat(workspace, memory_workspace, path),
            SafeCommand::Head { path, lines } => {
                self.exec_head(workspace, memory_workspace, path, *lines)
            }
            SafeCommand::Tail { path, lines } => {
                self.exec_tail(workspace, memory_workspace, path, *lines)
            }
            SafeCommand::Wc { path } => self.exec_wc(workspace, memory_workspace, path),
            SafeCommand::Mkdir { path, parents } => {
                self.exec_mkdir(workspace, memory_workspace, path, *parents)
            }
            SafeCommand::Rm { path, recursive } => {
                self.exec_rm(workspace, memory_workspace, path, *recursive)
            }
            SafeCommand::Cp { src, dst } => self.exec_cp(workspace, memory_workspace, src, dst),
            SafeCommand::Mv { src, dst } => self.exec_mv(workspace, memory_workspace, src, dst),
            SafeCommand::Touch { path } => self.exec_touch(workspace, memory_workspace, path),
            SafeCommand::Pwd => Ok(CommandOutput::success(
                workspace.to_string_lossy().to_string(),
            )),
            SafeCommand::Echo { text } => Ok(CommandOutput::success(text.clone())),
            SafeCommand::Grep {
                pattern,
                path,
                ignore_case,
            } => self.exec_grep(workspace, memory_workspace, pattern, path, *ignore_case),
            SafeCommand::Find { path, name } => {
                self.exec_find(workspace, memory_workspace, path, name)
            }
        }
    }

    /// Check if the command touches the /memory mount.
    /// 判断命令是否涉及 /memory 挂载点。
    pub fn uses_memory(&self) -> bool {
        match self {
            Self::Ls { path, .. }
            | Self::Cat { path }
            | Self::Head { path, .. }
            | Self::Tail { path, .. }
            | Self::Wc { path }
            | Self::Mkdir { path, .. }
            | Self::Rm { path, .. }
            | Self::Touch { path }
            | Self::Grep { path, .. } => Self::is_memory_path(path),
            Self::Cp { src, dst } | Self::Mv { src, dst } => {
                Self::is_memory_path(src) || Self::is_memory_path(dst)
            }
            Self::Find { path, .. } => Self::is_memory_path(path),
            Self::Pwd | Self::Echo { .. } => false,
        }
    }

    fn is_memory_path(path: &str) -> bool {
        path == "/memory" || path.starts_with("/memory/")
    }

    /*
    	[CH25][★核心] 所有路径都必须经过这个函数，它做三件事：剥掉客人视角的前缀、拒绝绝对路径、规范化之后比前缀。
    	 1. 顺序是关键：先规范化工作区拿到可信基准，再拼用户给的相对路径；目标存在就把目标也规范化后比前缀，目标不存在就退一步校验父目录。
    	 2. 为什么不能先比字符串：带上一串上跳的相对路径在字符串层面确实以工作区开头，规范化后才露出真面目；工作区里放一个指向根目录的软链同理。
    	 3. 收益：读、写、列目录、查找全部共用这一道关卡，任何命令想越界都在同一处被拦，不用每个执行函数各写一遍。
    	 4. 边界：它只管「路径落在哪」，不管「这个路径该不该给这个用户」——那层在会话目录划分里。
    */
    fn resolve_path(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        relative: &str,
    ) -> Result<PathBuf> {
        let canonical_workspace = workspace
            .canonicalize()
            .unwrap_or_else(|_| workspace.to_path_buf());

        // Support paths that explicitly target the Firecracker mount.
        // 支持显式指向 Firecracker 挂载点的路径。
        let normalized = relative
            .strip_prefix("/workspace/")
            .or_else(|| relative.strip_prefix("/workspace"))
            .unwrap_or(relative);

        // Support memory mount when explicitly requested.
        // 显式 request 时支持记忆挂载点。
        if Self::is_memory_path(normalized) {
            /*
            	[CH25][!避坑] 访问用户记忆目录必须有 user_id，没有就明确拒绝，而不是退回工作区或静默读空。
            	 1. 平时容易写成「拿不到用户就按匿名处理，给个默认目录」——结果是所有匿名调用共享同一个记忆目录，一个人写的另一个人能读到。
            	 2. 这里的判定放在两处：命令层判断有没有引用记忆路径，服务层在没有 user_id 时直接返回失败，两边都要求显式身份。
            	 3. 避开的是「默认值即权限」：默认目录一旦存在，就变成一条不需要认证的读写通道。
            */
            if memory_workspace.is_none() {
                return Err(anyhow!("Cannot resolve /memory path without user_id"));
            }

            let memory_workspace = memory_workspace.expect("Checked above");
            let canonical_memory = memory_workspace
                .canonicalize()
                .unwrap_or_else(|_| memory_workspace.to_path_buf());
            let memory_subpath = normalized
                .strip_prefix("/memory/")
                .or_else(|| normalized.strip_prefix("/memory"))
                .unwrap_or("");

            if memory_subpath.is_empty() {
                return Ok(canonical_memory);
            }

            if memory_subpath.contains("..") {
                return Err(anyhow!("Path traversal not allowed in /memory"));
            }

            let target = canonical_memory.join(memory_subpath);
            if target.exists() {
                let canonical = target.canonicalize()?;
                if !canonical.starts_with(&canonical_memory) {
                    return Err(anyhow!("Path escapes memory directory"));
                }
                return Ok(canonical);
            }

            if let Some(parent) = target.parent() {
                if parent.exists() {
                    let canonical_parent = parent.canonicalize()?;
                    if !canonical_parent.starts_with(&canonical_memory) {
                        return Err(anyhow!("Path escapes memory directory"));
                    }
                }
            }

            return Ok(target);
        }

        // Canonicalize workspace first to handle symlinks (e.g., /var -> /private/var on macOS)
        // 先规范化工作区以处理符号链接（例如 macOS 上 /var -> /private/var）
        let target = if normalized.is_empty() {
            canonical_workspace.clone()
        } else {
            // Security: Reject absolute paths in the workspace namespace after normalization.
            // 安全：归一化后拒绝工作区命名空间中的绝对路径。
            let req_path = Path::new(normalized);
            if req_path.is_absolute() {
                return Err(anyhow!("Absolute paths are not allowed"));
            }

            canonical_workspace.join(normalized)
        };

        // For existing paths, canonicalize
        // 对已存在的路径执行规范化
        if target.exists() {
            let canonical = target.canonicalize()?;
            if !canonical.starts_with(&canonical_workspace) {
                return Err(anyhow!("Path escapes workspace"));
            }
            return Ok(canonical);
        }

        // For non-existing paths, validate parent
        // 对不存在的路径，校验其父目录
        if let Some(parent) = target.parent() {
            if parent.exists() {
                let canonical_parent = parent.canonicalize()?;
                if !canonical_parent.starts_with(&canonical_workspace) {
                    return Err(anyhow!("Path escapes workspace"));
                }
            }
        }

        Ok(target)
    }

    /*
    	[CH25][跳过] 从这里到文件末尾是十四个命令的具体实现和解析测试，形态完全一致，阅读时直接跳过。
    	 1. 它们只回答「怎么读一个目录、怎么按名字找文件」，不回答「谁能读、读到哪」；安全边界全在解析与路径解析两个函数里。
    	 2. 唯一值得回来看的是删除与复制移动的实现，如果要确认「删目录是否递归」「跨目录复制是否也过路径校验」。
    	 3. 跳过它们不影响理解白名单怎么匹配、越权在哪被拦。
    */
    fn exec_ls(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        path: &str,
        all: bool,
        long: bool,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;

        if !target.is_dir() {
            return Err(anyhow!("Not a directory: {}", path));
        }

        let mut entries = Vec::new();
        for entry in std::fs::read_dir(&target)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_string();

            // Skip hidden files unless -a
            // 除非指定 -a，否则跳过隐藏文件
            if !all && name.starts_with('.') {
                continue;
            }

            if long {
                let meta = entry.metadata()?;
                let size = meta.len();
                let file_type = if meta.is_dir() { "d" } else { "-" };
                entries.push(format!("{} {:>10} {}", file_type, size, name));
            } else {
                entries.push(name);
            }
        }

        entries.sort();
        Ok(CommandOutput::success(entries.join("\n")))
    }

    fn exec_cat(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        path: &str,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;
        let content = std::fs::read_to_string(&target)?;
        Ok(CommandOutput::success(content))
    }

    fn exec_head(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        path: &str,
        lines: usize,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;
        let content = std::fs::read_to_string(&target)?;
        let output: String = content.lines().take(lines).collect::<Vec<_>>().join("\n");
        Ok(CommandOutput::success(output))
    }

    fn exec_tail(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        path: &str,
        lines: usize,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;
        let content = std::fs::read_to_string(&target)?;
        let all_lines: Vec<&str> = content.lines().collect();
        let start = all_lines.len().saturating_sub(lines);
        let output = all_lines[start..].join("\n");
        Ok(CommandOutput::success(output))
    }

    fn exec_wc(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        path: &str,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;
        let content = std::fs::read_to_string(&target)?;
        let lines = content.lines().count();
        let words = content.split_whitespace().count();
        let bytes = content.len();
        Ok(CommandOutput::success(format!(
            "{:>8} {:>8} {:>8} {}",
            lines, words, bytes, path
        )))
    }

    fn exec_mkdir(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        path: &str,
        parents: bool,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;

        if parents {
            std::fs::create_dir_all(&target)?;
        } else {
            std::fs::create_dir(&target)?;
        }
        Ok(CommandOutput::success(String::new()))
    }

    fn exec_rm(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        path: &str,
        recursive: bool,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;

        if target.is_dir() {
            if recursive {
                std::fs::remove_dir_all(&target)?;
            } else {
                std::fs::remove_dir(&target)?;
            }
        } else {
            std::fs::remove_file(&target)?;
        }
        Ok(CommandOutput::success(String::new()))
    }

    fn exec_cp(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        src: &str,
        dst: &str,
    ) -> Result<CommandOutput> {
        let src_path = self.resolve_path(workspace, memory_workspace, src)?;
        let dst_path = self.resolve_path(workspace, memory_workspace, dst)?;
        std::fs::copy(&src_path, &dst_path)?;
        Ok(CommandOutput::success(String::new()))
    }

    fn exec_mv(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        src: &str,
        dst: &str,
    ) -> Result<CommandOutput> {
        let src_path = self.resolve_path(workspace, memory_workspace, src)?;
        let dst_path = self.resolve_path(workspace, memory_workspace, dst)?;
        std::fs::rename(&src_path, &dst_path)?;
        Ok(CommandOutput::success(String::new()))
    }

    fn exec_touch(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        path: &str,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;
        if !target.exists() {
            std::fs::File::create(&target)?;
        }
        Ok(CommandOutput::success(String::new()))
    }

    fn exec_grep(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        pattern: &str,
        path: &str,
        ignore_case: bool,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;
        let content = std::fs::read_to_string(&target)?;

        let matches: Vec<&str> = content
            .lines()
            .filter(|line| {
                if ignore_case {
                    line.to_lowercase().contains(&pattern.to_lowercase())
                } else {
                    line.contains(pattern)
                }
            })
            .collect();

        Ok(CommandOutput::success(matches.join("\n")))
    }

    fn exec_find(
        &self,
        workspace: &Path,
        memory_workspace: Option<&Path>,
        path: &str,
        name: &str,
    ) -> Result<CommandOutput> {
        let target = self.resolve_path(workspace, memory_workspace, path)?;
        let mut results = Vec::new();

        fn walk(dir: &Path, name: &str, workspace: &Path, results: &mut Vec<String>) -> Result<()> {
            if dir.is_dir() {
                for entry in std::fs::read_dir(dir)? {
                    let entry = entry?;
                    let entry_path = entry.path();
                    let entry_name = entry.file_name().to_string_lossy().to_string();

                    if name.is_empty() || entry_name.contains(name) || glob_match(name, &entry_name)
                    {
                        let relative = entry_path.strip_prefix(workspace).unwrap_or(&entry_path);
                        results.push(relative.to_string_lossy().to_string());
                    }

                    if entry_path.is_dir() {
                        walk(&entry_path, name, workspace, results)?;
                    }
                }
            }
            Ok(())
        }

        walk(&target, name, workspace, &mut results)?;
        results.sort();
        Ok(CommandOutput::success(results.join("\n")))
    }
}

/// Simple glob matching for find command (no regex to avoid DoS).
/// find 命令的简单 glob 匹配（不用正则，避免 DoS）。
fn glob_match(pattern: &str, name: &str) -> bool {
    if pattern.is_empty() {
        return true;
    }
    glob_match_recursive(pattern.as_bytes(), name.as_bytes())
}

/// Recursive glob matcher without regex (prevents ReDoS attacks).
/// 不使用正则的递归 glob 匹配器（防止 ReDoS 攻击）。
fn glob_match_recursive(pattern: &[u8], name: &[u8]) -> bool {
    match (pattern.first(), name.first()) {
        (None, None) => true,
        (Some(b'*'), _) => {
            // '*' matches zero or more characters
            // '*' 匹配零个或多个字符
            glob_match_recursive(&pattern[1..], name)
                || (!name.is_empty() && glob_match_recursive(pattern, &name[1..]))
        }
        (Some(b'?'), Some(_)) => {
            // '?' matches exactly one character
            // '?' 精确匹配一个字符
            glob_match_recursive(&pattern[1..], &name[1..])
        }
        (Some(p), Some(n)) if *p == *n => glob_match_recursive(&pattern[1..], &name[1..]),
        _ => false,
    }
}

/// Output from a command execution.
/// 命令执行的输出。
#[derive(Debug, Clone)]
pub struct CommandOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
}

impl CommandOutput {
    pub fn success(stdout: String) -> Self {
        Self {
            stdout,
            stderr: String::new(),
            exit_code: 0,
        }
    }

    pub fn error(stderr: String) -> Self {
        Self {
            stdout: String::new(),
            stderr,
            exit_code: 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_parse_ls() {
        let cmd = SafeCommand::parse("ls").unwrap();
        assert!(matches!(cmd, SafeCommand::Ls { .. }));
    }

    #[test]
    fn test_parse_ls_with_flags() {
        let cmd = SafeCommand::parse("ls -la /path").unwrap();
        if let SafeCommand::Ls { path, all, long } = cmd {
            assert_eq!(path, "/path");
            assert!(all);
            assert!(long);
        } else {
            panic!("Expected Ls command");
        }
    }

    #[test]
    fn test_parse_cat() {
        let cmd = SafeCommand::parse("cat foo.txt").unwrap();
        if let SafeCommand::Cat { path } = cmd {
            assert_eq!(path, "foo.txt");
        } else {
            panic!("Expected Cat command");
        }
    }

    #[test]
    fn test_parse_head() {
        let cmd = SafeCommand::parse("head -n 5 foo.txt").unwrap();
        if let SafeCommand::Head { path, lines } = cmd {
            assert_eq!(path, "foo.txt");
            assert_eq!(lines, 5);
        } else {
            panic!("Expected Head command");
        }
    }

    #[test]
    fn test_reject_dangerous_command() {
        // rm is allowed but validation happens at execution time
        // rm 本身允许解析，实际校验发生在执行时
        assert!(SafeCommand::parse("rm -rf /").is_ok());
        assert!(SafeCommand::parse("curl http://evil.com").is_err());
        assert!(SafeCommand::parse("bash -c 'echo pwned'").is_err());
        assert!(SafeCommand::parse("wget http://evil.com").is_err());
        assert!(SafeCommand::parse("python -c 'print(1)'").is_err());
    }

    #[test]
    fn test_execute_ls() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        std::fs::write(workspace.join("file1.txt"), "hello").unwrap();
        std::fs::write(workspace.join("file2.txt"), "world").unwrap();

        let cmd = SafeCommand::parse("ls").unwrap();
        let output = cmd.execute(workspace).unwrap();

        assert_eq!(output.exit_code, 0);
        assert!(output.stdout.contains("file1.txt"));
        assert!(output.stdout.contains("file2.txt"));
    }

    #[test]
    fn test_execute_cat() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        std::fs::write(workspace.join("test.txt"), "hello world").unwrap();

        let cmd = SafeCommand::parse("cat test.txt").unwrap();
        let output = cmd.execute(workspace).unwrap();

        assert_eq!(output.exit_code, 0);
        assert_eq!(output.stdout, "hello world");
    }

    #[test]
    fn test_execute_cat_memory_mount() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("workspace");
        let memory = temp.path().join("memory");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&memory).unwrap();
        std::fs::write(memory.join("MEMORY.md"), "memory note").unwrap();

        let cmd = SafeCommand::parse("cat /memory/MEMORY.md").unwrap();
        let output = cmd.execute_with_memory(&workspace, Some(&memory)).unwrap();

        assert_eq!(output.exit_code, 0);
        assert_eq!(output.stdout, "memory note");
    }

    #[test]
    fn test_execute_memory_path_without_mount() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        let cmd = SafeCommand::parse("cat /memory/MEMORY.md").unwrap();
        let result = cmd.execute_with_memory(workspace, None);

        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err().to_string(),
            "Cannot resolve /memory path without user_id"
        );
    }

    #[test]
    fn test_execute_head() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        std::fs::write(
            workspace.join("lines.txt"),
            "line1\nline2\nline3\nline4\nline5",
        )
        .unwrap();

        let cmd = SafeCommand::parse("head -n 3 lines.txt").unwrap();
        let output = cmd.execute(workspace).unwrap();

        assert_eq!(output.exit_code, 0);
        assert_eq!(output.stdout, "line1\nline2\nline3");
    }

    #[test]
    fn test_execute_tail() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        std::fs::write(
            workspace.join("lines.txt"),
            "line1\nline2\nline3\nline4\nline5",
        )
        .unwrap();

        let cmd = SafeCommand::parse("tail -n 2 lines.txt").unwrap();
        let output = cmd.execute(workspace).unwrap();

        assert_eq!(output.exit_code, 0);
        assert_eq!(output.stdout, "line4\nline5");
    }

    #[test]
    fn test_execute_mkdir_and_touch() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        let cmd = SafeCommand::parse("mkdir -p subdir/nested").unwrap();
        cmd.execute(workspace).unwrap();
        assert!(workspace.join("subdir/nested").is_dir());

        let cmd = SafeCommand::parse("touch subdir/nested/file.txt").unwrap();
        cmd.execute(workspace).unwrap();
        assert!(workspace.join("subdir/nested/file.txt").exists());
    }

    #[test]
    fn test_execute_cp_and_mv() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        std::fs::write(workspace.join("original.txt"), "content").unwrap();

        let cmd = SafeCommand::parse("cp original.txt copy.txt").unwrap();
        cmd.execute(workspace).unwrap();
        assert!(workspace.join("copy.txt").exists());
        assert_eq!(
            std::fs::read_to_string(workspace.join("copy.txt")).unwrap(),
            "content"
        );

        let cmd = SafeCommand::parse("mv copy.txt moved.txt").unwrap();
        cmd.execute(workspace).unwrap();
        assert!(!workspace.join("copy.txt").exists());
        assert!(workspace.join("moved.txt").exists());
    }

    #[test]
    fn test_execute_grep() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        std::fs::write(
            workspace.join("data.txt"),
            "Hello World\nfoo bar\nHello Again",
        )
        .unwrap();

        let cmd = SafeCommand::parse("grep Hello data.txt").unwrap();
        let output = cmd.execute(workspace).unwrap();

        assert_eq!(output.exit_code, 0);
        assert!(output.stdout.contains("Hello World"));
        assert!(output.stdout.contains("Hello Again"));
        assert!(!output.stdout.contains("foo bar"));
    }

    #[test]
    fn test_execute_grep_ignore_case() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        std::fs::write(workspace.join("data.txt"), "HELLO\nhello\nHeLLo").unwrap();

        let cmd = SafeCommand::parse("grep -i hello data.txt").unwrap();
        let output = cmd.execute(workspace).unwrap();

        assert_eq!(output.exit_code, 0);
        let lines: Vec<&str> = output.stdout.lines().collect();
        assert_eq!(lines.len(), 3);
    }

    #[test]
    fn test_path_escape_rejected() {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path();

        let cmd = SafeCommand::parse("cat ../../../etc/passwd").unwrap();
        let result = cmd.execute(workspace);

        assert!(result.is_err());
    }

    #[test]
    fn test_glob_match() {
        assert!(glob_match("*.txt", "file.txt"));
        assert!(glob_match("file.*", "file.txt"));
        assert!(glob_match("*.py", "test.py"));
        assert!(!glob_match("*.txt", "file.py"));
    }
}
