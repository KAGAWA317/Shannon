use anyhow::{Context, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tracing::{debug, info, warn};
use wasmtime::*;
use wasmtime_wasi::pipe::{MemoryInputPipe, MemoryOutputPipe};
use wasmtime_wasi::{DirPerms, FilePerms, WasiCtxBuilder};

use crate::config::Config;
use crate::metrics::{TOOL_DURATION, TOOL_EXECUTIONS};

/// WASI-enabled sandbox with proper isolation
/// 具备完整隔离能力的 WASI sandbox
#[derive(Clone)]
/*
[CH20][导读] 这个结构体就是「隔离」二字的全部内容：一组路径、一组环境变量、一组资源上限、一个超时。
 1. 角色：把安全策略表达成配置——允许读哪些目录、允不允许读环境变量、内存与表各多少、跑多久算超时。
 2. 必看：`with_config`（默认值从哪来）、`execute_wasm_with_args`（校验、挂载、执行、回收的全流程）、`validate_permissions`（启动时的兜底检查）。
 3. 可跳过：`#[cfg(test)]` 那一整个模块，以及一串只改单个字段的构造方法。
 4. 上下游：上游是 grpc_server 克隆出来的每请求实例；下游是 wasmtime 的引擎与存储，它自己不碰网络、不碰数据库。
*/
/*
[CH25][导读] 这个文件是「不可信代码在哪跑」的最终答案：把一段字节装进 wasmtime，再给它一个被裁剪过的世界。
 1. 角色：建沙箱、配能力、挂目录、设上限、跑模块，全章四条防线里最内层的那条。
 2. 必看：执行入口里从校验到挂载的顺序，以及三个挂载分支各自的权限差别——只读白名单、会话工作区读写、用户记忆目录读写。
 3. 可跳过：文件末尾的单元测试，只证明这套配置能跑起来，不解释隔离为什么这样设计。
 4. 上下游：上游是 tools.rs 的 code_executor 分支（模块字节与 argv 都从工具调用参数里来），下游是 wasmtime 引擎与宿主机文件系统。
*/
pub struct WasiSandbox {
    engine: Arc<Engine>,
    allowed_paths: Vec<PathBuf>,
    allow_env_access: bool,
    env_vars: HashMap<String, String>,
    memory_limit: usize,
    fuel_limit: u64,
    execution_timeout: Duration,
    table_elements_limit: usize,
    instances_limit: usize,
    tables_limit: usize,
    memories_limit: usize,
    /// Session workspace path for read-write access (mounted at /workspace)
    /// 用于读写访问的 session 工作区路径（挂载到 /workspace）
    session_workspace: Option<PathBuf>,
    /// User memory workspace path for persistent read-write access (mounted at /memory)
    /// 用于持久化读写访问的用户记忆工作区路径（挂载到 /memory）
    memory_workspace: Option<PathBuf>,
}

impl WasiSandbox {
    pub fn new() -> Result<Self> {
        let app_config = Config::global().unwrap_or_default();
        Self::with_config(&app_config)
    }

    pub fn with_config(app_config: &Config) -> Result<Self> {
        // Create wasmtime engine with security-focused configuration
        // 创建面向安全的 wasmtime 引擎配置
        let mut wasm_config = wasmtime::Config::new();

        // Enable necessary features for WASI
        // 启用 WASI 所需特性
        wasm_config.wasm_reference_types(true);
        wasm_config.wasm_bulk_memory(true);
        wasm_config.consume_fuel(true);

        // Security settings - enable epoch interruption for timeouts
        // 安全设置：启用 epoch 中断以实现 timeout 控制
        /*
        	[CH20][★核心] 纪元中断是「能杀死一个死循环」的唯一手段：引擎每隔一段时间递增计数，运行中的 wasm 在下一个检查点被强制退出。
        	 1. 普通超时只能让等待方放弃，代码还在跑；一个无限循环就能把一个核占满，而且越积越多。
        	 2. 这也是执行隔离必须在 Rust 的原因之一：Go 能抢占纯 Go 循环（1.14+ 异步抢占），但叫不停一次阻塞的系统调用或 cgo，更叫不停另一个进程里的代码。
        	 3. 状态：中断只影响本次执行，引擎与沙箱模板不受影响，下一次请求照常。
        */
        wasm_config.epoch_interruption(true);
        wasm_config.memory_guard_size(64 * 1024 * 1024); // 64MB guard
        wasm_config.parallel_compilation(false); // Reduce resource usage

        let engine = Arc::new(Engine::new(&wasm_config)?);

        Ok(Self {
            engine,
            allowed_paths: app_config
                .wasi
                .allowed_paths
                .iter()
                .map(PathBuf::from)
                .collect(),
            allow_env_access: false,
            env_vars: HashMap::new(),
            memory_limit: app_config.wasi.memory_limit_bytes,
            fuel_limit: app_config.wasi.max_fuel,
            execution_timeout: app_config.wasi_timeout(),
            // Python WASM requires larger table limits (5413+ elements)
            // Python WASM 需要更大的 table 上限（5413+ 个元素）
            table_elements_limit: 10000, // Increased for Python WASM
            instances_limit: 10,
            tables_limit: 10,
            memories_limit: 4,
            session_workspace: None,
            memory_workspace: None,
        })
    }

    #[allow(dead_code)]
    pub fn allow_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.allowed_paths.push(path.into());
        self
    }

    pub fn set_execution_timeout(mut self, timeout: Duration) -> Self {
        self.execution_timeout = timeout;
        self
    }

    pub fn allow_env_access(mut self, allow: bool) -> Self {
        self.allow_env_access = allow;
        self
    }

    pub fn set_env(mut self, key: String, value: String) -> Self {
        self.env_vars.insert(key, value);
        self
    }

    pub fn set_memory_limit(mut self, bytes: usize) -> Self {
        self.memory_limit = bytes;
        self
    }

    /// Set the session workspace path for read-write file access.
    /// 设置用于读写文件访问的 session 工作区路径。
    /// The workspace will be mounted at `/workspace` inside the WASI sandbox.
    /// 该工作区会挂载到 WASI sandbox 内的 `/workspace`。
    pub fn with_session_workspace(mut self, workspace_path: PathBuf) -> Self {
        self.session_workspace = Some(workspace_path);
        self
    }

    /// Get the session workspace path if set.
    /// 返回已设置的 session 工作区路径。
    pub fn session_workspace(&self) -> Option<&PathBuf> {
        self.session_workspace.as_ref()
    }

    /// Set the user memory workspace path for persistent read-write file access.
    /// 设置用于持久化读写文件访问的用户记忆工作区路径。
    /// The workspace will be mounted at `/memory` inside the WASI sandbox.
    /// 该工作区会挂载到 WASI sandbox 内的 `/memory`。
    pub fn with_memory_workspace(mut self, memory_path: PathBuf) -> Self {
        self.memory_workspace = Some(memory_path);
        self
    }

    #[allow(dead_code)]
    pub fn set_table_elements_limit(mut self, elems: usize) -> Self {
        self.table_elements_limit = elems;
        self
    }

    #[allow(dead_code)]
    pub fn set_instances_limit(mut self, n: usize) -> Self {
        self.instances_limit = n;
        self
    }

    #[allow(dead_code)]
    pub fn set_tables_limit(mut self, n: usize) -> Self {
        self.tables_limit = n;
        self
    }

    #[allow(dead_code)]
    pub fn set_memories_limit(mut self, n: usize) -> Self {
        self.memories_limit = n;
        self
    }

    pub async fn execute_wasm(&self, wasm_bytes: &[u8], input: &str) -> Result<String> {
        self.execute_wasm_with_args(wasm_bytes, input, None).await
    }

    /*
    	[CH25][★核心] 这是沙箱唯一的执行入口，它把「校验—挂载—限额—运行—收尾」串成一条不能跳步的顺序。
    	 1. 数据怎么跨层：模块字节、argv、stdin 三样都从工具调用参数进来；进来先过权限校验、五十兆大小、wasm 魔数、模块声明的内存上限，四道都过才编译。
    	 2. 收益：最便宜的检查排在最前，编译这种不可逆的消耗排在最后——一个超大或伪造的模块在付出编译代价之前就被拒掉。
    	 3. 状态归属：沙箱对象本身无状态，配置在构造时就定型；每次执行新建 store 与 WASI 上下文，请求结束即丢，重启后不残留任何执行痕迹。
    	 4. 收尾：计时器靠一次性通知停表，不等下一个心跳，所以一次执行不会因为超时机制多挂最多一百毫秒。
    */
    pub async fn execute_wasm_with_args(
        &self,
        wasm_bytes: &[u8],
        input: &str,
        argv: Option<Vec<String>>,
    ) -> Result<String> {
        info!("Executing WASM with WASI isolation (argv: {:?})", argv);
        let start = Instant::now();

        // Validate permissions first
        // 先校验权限
        self.validate_permissions()
            .context("Permission validation failed")?;

        // Validate WASM module
        // 校验 WASM 模块
        /*
        	[CH20][!避坑] 编译之前先卡大小：超过五十兆的模块直接拒绝，连编译都不做。
        	 1. 编译是不可逆的资源消耗，一个超大模块能把编译线程占住很久；先看长度是最便宜的拒绝方式。
        	 2. 紧接着还校验魔数，防止把任意二进制当模块送进来触发解析器的边缘路径。
        	 3. 顺序值得抄：先看大小、再看格式、最后才编译，越便宜的检查越靠前。
        */
        if wasm_bytes.len() > 50 * 1024 * 1024 {
            return Err(anyhow::anyhow!(
                "WASM module too large: {} bytes",
                wasm_bytes.len()
            ));
        }

        if wasm_bytes.len() < 4 || &wasm_bytes[0..4] != b"\0asm" {
            return Err(anyhow::anyhow!("Invalid WASM module format"));
        }

        // Pre-validate module memory maximums against configured limit (best-effort)
        // 预校验模块声明的内存上限是否超过配置限制（尽力而为）
        // If the module declares a memory maximum larger than allowed, reject early.
        // 若模块声明的内存上限超过允许值，则提前拒绝。
        // Note: This does not replace runtime enforcement but prevents obviously unsafe modules.
        // 注意：这不能替代运行时强制限制，但可拦截明显不安全的模块。
        {
            let tmp_module = Module::new(&self.engine, wasm_bytes)
                .context("Failed to compile WASM module for inspection")?;
            let mut exceeds = false;
            for export in tmp_module.exports() {
                if let ExternType::Memory(mem_ty) = export.ty() {
                    if let Some(max_pages) = mem_ty.maximum() {
                        let max_bytes = (max_pages as usize) * (64 * 1024);
                        if max_bytes > self.memory_limit {
                            exceeds = true;
                            break;
                        }
                    }
                }
            }
            if exceeds {
                return Err(anyhow::anyhow!(
                    "WASM module declares memory larger than allowed (limit={} bytes)",
                    self.memory_limit
                ));
            }
        }

        // Clone data needed for the blocking task
        // 克隆阻塞 task 所需的数据
        let wasm_bytes = wasm_bytes.to_vec();
        let input = input.to_string();
        let argv = argv.clone();
        let engine = self.engine.clone();
        let memory_limit = self.memory_limit;
        let table_elements_limit = self.table_elements_limit;
        let instances_limit = self.instances_limit;
        let memories_limit = self.memories_limit;
        let tables_limit = self.tables_limit;
        let fuel_limit = self.fuel_limit;
        let execution_timeout = self.execution_timeout;
        let allowed_paths = self.allowed_paths.clone();
        let env_vars = self.env_vars.clone();
        let allow_env_access = self.allow_env_access;
        let session_workspace = self.session_workspace.clone();
        let memory_workspace = self.memory_workspace.clone();

        // Start epoch ticker for timeout enforcement with cancellation support
        // 启动 epoch 计时器以执行 timeout 控制，并支持取消
        /*
        	[CH20][★核心] 计时器拿的是引擎的弱引用，不是强引用：请求结束、引擎被回收时，定时器自己退出，不会拖住生命周期。
        	 1. 这是常被忽略的一处：定时器如果持强引用，沙箱对象就永远不释放，跑得越久内存越高。
        	 2. 停表用的是一次性通知，执行结束立刻发，不用等下一个周期——否则每次请求都要多等最多一个心跳。
        	 3. 一百毫秒的粒度意味着超时精度在这个量级，配置成秒级的超时足够用。
        */
        let engine_weak = Arc::downgrade(&self.engine);
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
        let ticker_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        if let Some(engine) = engine_weak.upgrade() {
                            engine.increment_epoch();
                        } else {
                            break; // Engine dropped, stop ticking
                        }
                    }
                    _ = &mut stop_rx => {
                        break; // Stop requested after execution completes
                    }
                }
            }
        });

        // Run the WASM execution in a blocking thread to avoid async runtime conflicts
        // 在阻塞线程中执行 WASM，避免与异步运行时冲突
        let result = tokio::task::spawn_blocking(move || -> Result<String> {
            // Create WASI context with security-focused configuration
            // 创建面向安全的 WASI context
            /*
            	[CH20][★核心] 能力是「默认全关、逐项打开」：不继承环境变量、不继承标准输入输出、不预开任何目录。
            	 1. 这与常见的「先全开再关掉危险项」相反，安全性来自默认值而不是黑名单——漏掉一项的后果是少一个能力，不是多一个后门。
            	 2. 网络能力压根没有对应开关：这套接口不提供套接字，调用会返回「功能未实现」，这层隔离是靠「没有」实现的。
            	 3. 后果：任何需要网络的操作都必须回到宿主侧做，不能塞进沙箱里的脚本。
            */
            let mut wasi_builder = WasiCtxBuilder::new();

            // Configure argv if provided (needed for Python WASM and other interpreters)
            // 若提供 argv 则进行配置（Python WASM 等解释器需要）
            if let Some(args) = argv {
                debug!("WASI: Setting argv: {:?}", args);
                wasi_builder.args(&args);
            }

            // Explicitly disable network access for security
            // 出于安全考虑，显式禁用网络访问
            // WASI preview1 does not provide network capabilities by default.
            // WASI preview1 默认不提供网络能力。
            // Network socket operations will fail with ENOSYS (function not implemented).
            // 网络 socket 操作会以 ENOSYS（功能未实现）失败。
            // This is enforced at the WASI capability level - no TCP/UDP/HTTP operations are possible.
            // 该限制在 WASI 能力层强制执行——无法进行任何 TCP/UDP/HTTP 操作。
            // Future WASI preview2 network proposals will require explicit opt-in.
            // 未来的 WASI preview2 网络提案需要显式开启。

            // Additional security: Don't inherit environment and stdio by default
            // 额外安全措施：默认不继承环境变量和标准输入输出
            // Note: WasiCtxBuilder doesn't inherit by default, we only add what we explicitly allow
            // 注意：WasiCtxBuilder 默认不继承，仅添加显式允许的内容

            // Configure environment variables (disabled by default for security)
            // 配置环境变量（出于安全默认禁用）
            if allow_env_access {
                for (key, value) in &env_vars {
                    wasi_builder.env(key, value);
                }
                debug!("WASI: Allowed {} environment variables", env_vars.len());
            }

            // Configure filesystem access with read-only permissions by default
            // 配置文件系统访问，默认只读权限
            for allowed_path in &allowed_paths {
                // Canonicalize path to prevent symlink escapes
                // 规范化路径，防止符号链接逃逸
                let canonical_path = match allowed_path.canonicalize() {
                    Ok(path) => path,
                    Err(e) => {
                        warn!(
                            "WASI: Failed to canonicalize path {:?}: {}",
                            allowed_path, e
                        );
                        continue;
                    }
                };

                // Verify the canonical path matches expected canonical form
                // 校验规范化路径与预期形式一致
                // This prevents symlink attacks that could escape the sandbox
                // 防止可能逃出 sandbox 的符号链接攻击
                // On macOS, /tmp is a symlink to /private/tmp, so we handle that case
                // macOS 上 /tmp 是指向 /private/tmp 的符号链接，需单独处理
                let expected_canonical = {
                    #[cfg(target_os = "macos")]
                    {
                        // macOS: /tmp is a symlink to /private/tmp
                        // macOS：/tmp 是指向 /private/tmp 的符号链接
                        // Rewrite /tmp/foo → /private/tmp/foo for comparison
                        // 比较时将 /tmp/foo 改写为 /private/tmp/foo
                        if let Ok(suffix) = allowed_path.strip_prefix("/tmp") {
                            std::path::PathBuf::from("/private/tmp").join(suffix)
                        } else {
                            allowed_path.clone()
                        }
                    }
                    #[cfg(not(target_os = "macos"))]
                    {
                        allowed_path.clone()
                    }
                };

                if canonical_path != expected_canonical {
                    warn!(
                        "WASI: Path {:?} resolves to {:?}, expected {:?}. Rejecting non-canonical allowed_path.",
                        allowed_path, canonical_path, expected_canonical
                    );
                    continue;
                }

                if canonical_path.exists() && canonical_path.is_dir() {
                    /*
                    	[CH20][★核心] 目录先规范化再比较，比较通过才挂载；挂载权限是只读，读写只留给两个固定的访客路径。
                    	 1. 规范化挡住的是符号链接逃逸：不做这一步，白名单里写一个普通目录，攻击者把软链指到根目录就能读全盘。
                    	 2. 只读白名单与读写工作区是两套权限：工具需要读依赖、写自己的产物，但绝不该改到系统目录。
                    	 3. 路径不存在时是跳过而不是报错，保证配置里多写一项不会让整个服务起不来。
                    */
                    wasi_builder.preopened_dir(
                        canonical_path.clone(),
                        canonical_path.to_string_lossy(),
                        DirPerms::READ,  // Read-only directory access
                        FilePerms::READ, // Read-only file access
                    )?;
                    debug!(
                        "WASI: Allowed read-only directory access to {:?} (canonical: {:?})",
                        allowed_path, canonical_path
                    );
                }
            }

            // Mount session workspace with read-write permissions
            // 以读写权限挂载 session 工作区
            /*
            	[CH25][★核心] 会话工作区是整份配置里唯一按会话划分的读写挂载点，而且同一个目录挂了两次：一次叫 /workspace，一次叫点号。
            	 1. 为什么两次：WASI 没有 chdir，进程的当前目录由预打开的那个点号决定；解释器里的相对路径只有挂到点号上才解析得到。
            	 2. 权限边界：白名单目录一律只读，读写只给这个会话目录和用户记忆目录——工具要写产物，但绝不该改到系统目录。
            	 3. 状态归属：目录在宿主机上，跨请求存活；沙箱只是每次执行时把同一路径重新挂进去，所以「会话内文件持久」是文件系统的性质，不是沙箱的记忆。
            	 4. 隔离粒度是会话：两个会话是两个目录，靠 workspace.rs 的校验保证不会互相指到对方。
            */
            if let Some(workspace) = &session_workspace {
                if workspace.exists() && workspace.is_dir() {
                    // Canonicalize to prevent symlink escapes
                    // 规范化路径，防止符号链接逃逸
                    let canonical_workspace = workspace.canonicalize().map_err(|e| {
                        anyhow::anyhow!("Failed to canonicalize workspace {:?}: {}", workspace, e)
                    })?;

                    wasi_builder.preopened_dir(
                        canonical_workspace.clone(),
                        "/workspace",        // Guest path - always /workspace
                        DirPerms::all(),     // Read + write + create directories
                        FilePerms::all(),    // Read + write files
                    )?;
                    // Also mount as "." so relative paths in python_executor resolve
                    // 同时挂载为 "."，使 python_executor 中的相对路径
                    // to the workspace directory (WASI has no chdir syscall; CWD is
                    // 解析到工作区目录（WASI 没有 chdir 系统调用，CWD 由
                    // determined by the preopened "." mapping).
                    // 预打开的 "." 映射决定）。
                    wasi_builder.preopened_dir(
                        canonical_workspace.clone(),
                        ".",
                        DirPerms::all(),
                        FilePerms::all(),
                    )?;
                    info!(
                        "WASI: Mounted session workspace {:?} at /workspace and . with read-write access",
                        canonical_workspace
                    );
                } else {
                    warn!(
                        "WASI: Session workspace {:?} does not exist or is not a directory",
                        workspace
                    );
                }
            }

            // Mount user memory workspace with read-write permissions
            // 以读写权限挂载用户记忆工作区
            if let Some(ref memory_path) = memory_workspace {
                if memory_path.exists() && memory_path.is_dir() {
                    let canonical_memory = memory_path.canonicalize().map_err(|e| {
                        anyhow::anyhow!("Failed to canonicalize memory workspace {:?}: {}", memory_path, e)
                    })?;

                    wasi_builder.preopened_dir(
                        canonical_memory.clone(),
                        "/memory",           // Guest path - always /memory
                        DirPerms::all(),     // Read + write + create directories
                        FilePerms::all(),    // Read + write files
                    )?;
                    info!(
                        "WASI: Mounted user memory {:?} at /memory with read-write access",
                        canonical_memory
                    );
                } else {
                    warn!(
                        "WASI: User memory workspace {:?} does not exist or is not a directory",
                        memory_path
                    );
                }
            }

            // Configure stdin/stdout/stderr using in-memory pipes for isolation and capture
            // 用内存管道配置 stdin/stdout/stderr，实现隔离并捕获输出
            let stdin_pipe = MemoryInputPipe::new(input.as_bytes().to_vec());
            /*
            	[CH20][!避坑] 标准输出走内存管道，而且有固定上限：一个打印死循环最多把这一兆填满，不会把进程内存吃光。
            	 1. 这是沙箱里最容易被忽略的放大器：代码受内存限制，但输出是写到宿主缓冲区的，不受 wasm 内存上限约束。
            	 2. 输入也是内存管道，意味着没有交互式标准输入，脚本只能一次性读完——这限制了能跑的程序类型，也挡住了卡住等输入的死锁。
            	 3. 上限到了之后写入会失败，脚本看到的是普通输入输出错误，不会意识到自己被截断。
            */
            let stdout_pipe = MemoryOutputPipe::new(1024 * 1024); // 1MB buffer
            let stderr_pipe = MemoryOutputPipe::new(1024 * 1024);

            // Keep clones to read after execution
            // 保留克隆，便于执行后读取
            let stdout_reader = stdout_pipe.clone();
            let stderr_reader = stderr_pipe.clone();

            wasi_builder
                .stdin(stdin_pipe)
                .stdout(stdout_pipe)
                .stderr(stderr_pipe);

            // Build a Preview1 context to use with the core wasm Linker
            // 构建 Preview1 context，供核心 wasm Linker 使用
            let wasi_ctx = wasi_builder.build_p1();

            // Build store limits to enforce memory/table/instance caps
            // 构建 store 限制，强制执行内存/表/实例上限
            /*
            	[CH20][★核心] 上限是在存储对象上强制的：内存、表元素、实例数、内存段数、表数，各自独立，且增长失败不触发陷阱。
            	 1. 内存上限还有一道前置检查：模块自己声明的最大值如果超过配置，编译完就拒绝，不必等到运行。
            	 2. 增长失败不触发陷阱的选择意味着脚本里的分配会拿到失败返回值，可以优雅报错而不是整个实例崩掉。
            	 3. 这些上限加起来才是「一个请求最多能占多少资源」，单看内存一项会低估。
            */
            let store_limits = wasmtime::StoreLimitsBuilder::new()
                .memory_size(memory_limit)
                .table_elements(table_elements_limit)
                .instances(instances_limit)
                .memories(memories_limit)
                .tables(tables_limit)
                .trap_on_grow_failure(false)
                .build();

            // Host context containing WASI and limits for the store
            // 宿主 context，包含 WASI 与 store 限制
            struct HostCtx {
                wasi: wasmtime_wasi::preview1::WasiP1Ctx,
                limits: wasmtime::StoreLimits,
            }

            // Compile module
            // 编译模块
            let module = Module::new(&engine, &wasm_bytes).map_err(|e| {
                warn!("WASI: Failed to compile WASM module: {}", e);
                anyhow::anyhow!("Failed to compile WASM module: {}", e)
            })?;

            // Create store with WASI context and resource limits
            // 创建带 WASI context 和资源限制的 store
            let mut store = Store::new(
                &engine,
                HostCtx {
                    wasi: wasi_ctx,
                    limits: store_limits,
                },
            );
            // Attach limiter for memory/table growth
            // 挂载限制器，控制内存/表增长
            store.limiter(|host| &mut host.limits);

            // Set fuel limit for CPU control
            // 设置 fuel 上限以控制 CPU 消耗
            store
                .set_fuel(fuel_limit)
                .context("Failed to set fuel limit")?;

            // TODO: Add memory limits via StoreLimits once lifetime issues are resolved
            // TODO：待生命周期问题解决后，通过 StoreLimits 增加内存限制
            // For now, we rely on the memory guard size set in engine config (64MB)
            // 目前依赖引擎配置中的内存保护大小（64MB）
            debug!(
                "WASI: Memory limit configured via engine guard size: {}MB",
                64
            );

            // Set epoch deadline for timeout control
            // 设置 epoch 截止点以实现 timeout 控制
            let deadline_ticks = (execution_timeout.as_millis() / 100) as u64;
            store.set_epoch_deadline(deadline_ticks);

            // Create linker and add WASI so modules with WASI imports run correctly
            // 创建 linker 并加入 WASI，使带 WASI 导入的模块可正常运行
            let mut linker: Linker<HostCtx> = Linker::new(&engine);
            wasmtime_wasi::preview1::add_to_linker_sync(&mut linker, |t: &mut HostCtx| &mut t.wasi)
                .context("Failed to add WASI to linker")?;

            // Execute the module
            // 执行模块
            let instance = linker.instantiate(&mut store, &module).map_err(|e| {
                warn!("WASI: Failed to instantiate WASM module: {}", e);
                anyhow::anyhow!("Failed to instantiate WASM module: {}", e)
            })?;

            // Try to call _start (WASI main entry point)
            // 尝试调用 _start（WASI 主入口）
            let execution_result = if let Some(start_func) = instance.get_func(&mut store, "_start")
            {
                debug!("WASI: Found _start function, executing module with security limits");
                start_func.call(&mut store, &[], &mut [])
            } else {
                warn!("WASI: No _start function found in module");
                return Err(anyhow::anyhow!("WASM module has no _start entry point"));
            };

            // Handle execution result
            // 处理执行结果
            match execution_result {
                Ok(_) => {
                    debug!("WASI: Module executed successfully within security constraints");
                    // Read captured stdout (best-effort)
                    // 读取捕获的 stdout（尽力而为）
                    let out_bytes = stdout_reader.contents();
                    let out = String::from_utf8_lossy(out_bytes.as_ref()).to_string();
                    if let Some(tool_executions) = TOOL_EXECUTIONS.get() {
                        tool_executions
                            .with_label_values(&["wasi", "success"])
                            .inc();
                    }
                    if let Some(tool_duration) = TOOL_DURATION.get() {
                        tool_duration
                            .with_label_values(&["wasi"])
                            .observe(start.elapsed().as_secs_f64());
                    }
                    Ok(out)
                }
                Err(e) => {
                    warn!("WASI: Module execution failed: {}", e);
                    let err_bytes = stderr_reader.contents();
                    let err_out = String::from_utf8_lossy(err_bytes.as_ref()).to_string();
                    let error_msg = format!("[WASI] Execution failed: {}\n{}", e, err_out);
                    if let Some(tool_executions) = TOOL_EXECUTIONS.get() {
                        tool_executions.with_label_values(&["wasi", "error"]).inc();
                    }
                    if let Some(tool_duration) = TOOL_DURATION.get() {
                        tool_duration
                            .with_label_values(&["wasi"])
                            .observe(start.elapsed().as_secs_f64());
                    }
                    Err(anyhow::anyhow!(error_msg))
                }
            }
        })
        .await
        .context("WASM execution task panicked")?;

        // Stop epoch ticker
        // 停止 epoch 计时器
        /*
        	[CH25][→下一站] 执行结束、计时器停掉之后，这个函数只剩把结果往上抛；沙箱内部的失败到这儿已经被压成一段字符串。
        	 1. 下一站：rust/agent-core/src/grpc_server.rs :: execute_direct_tool | 跨边界字段变化：ToolResult 的成败与错误文本被翻成 gRPC Status。
        	 2. 值得注意：超时、越权、编译失败在这一层已经分不清，上层只看到一个字符串；要区分得回来查日志。
        	 3. 这也解释了为什么限流与熔断必须包在更外层：这一层只知道自己失败了，不知道失败该算谁的账。
        */
        let _ = stop_tx.send(());

        // Wait for ticker to stop
        // 等待计时器退出
        let _ = ticker_handle.await;

        result
    }

    /*
    	[CH25][!避坑] 校验不是启动期一次性的：每次 ExecuteTask 请求进来时 grpc_server 先非致命 warn 一次，执行入口再校验一次，配置错误分两档——目录不存在只警告，存在但不是目录直接报错。
    	 1. 平时容易犯的错是全忽略或全抛错：全忽略会让挂载静默失效，沙箱里少一个目录，脚本报「文件不存在」，排查方向全跑偏。
    	 2. 分档的道理：目录暂时不存在可能是部署顺序问题（卷还没挂上），值得容忍；路径写成了文件则是配置错误，越早炸越好。
    	 3. 避开的是「安全配置静默降级」——隔离少了一层，服务却照常启动，线上没有人知道。
    */
    pub fn validate_permissions(&self) -> Result<()> {
        for path in &self.allowed_paths {
            if !path.exists() {
                warn!("WASI: Allowed path does not exist: {:?}", path);
            } else if !path.is_dir() {
                return Err(anyhow::anyhow!(
                    "WASI: Allowed path is not a directory: {:?}",
                    path
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
/*
[CH20][跳过] 从这里到文件末尾是沙箱的单元测试：构造最小模块、验证创建与配置、验证工作区挂载。
 1. 它们证明的是「这套配置能跑起来」，不解释隔离为什么这样设计，读主链时可以直接跳过。
 2. 真要改沙箱参数时再回来，这里的用例是最快的回归入口。
*/
mod tests {
    use super::*;

    // Minimal wasm binary exporting an empty `_start` function.
    // 导出空 `_start` 函数的最小 wasm 二进制。
    // (module (type (func)) (func (type 0)) (export "_start" (func 0)) (code (func)))
    const MINIMAL_WASM: &[u8] = &[
        0x00, 0x61, 0x73, 0x6d, // \0asm
        0x01, 0x00, 0x00, 0x00, // version 1
        // Type section: id=1, size=4, count=1, functype 0x60, 0 params, 0 results
        0x01, 0x04, 0x01, 0x60, 0x00, 0x00,
        // Function section: id=3, size=2, count=1, type index=0
        0x03, 0x02, 0x01, 0x00,
        // Export section: id=7, size=10, count=1, name len=6, name="_start", kind=func(0), index=0
        0x07, 0x0a, 0x01, 0x06, 0x5f, 0x73, 0x74, 0x61, 0x72, 0x74, 0x00, 0x00,
        // Code section: id=10, size=4, count=1, body size=2, locals=0, end=0x0b
        0x0a, 0x04, 0x01, 0x02, 0x00, 0x0b,
    ];

    #[tokio::test]
    async fn test_wasi_sandbox_creation() {
        let sandbox = WasiSandbox::new().unwrap();
        assert!(sandbox.validate_permissions().is_ok());
    }

    #[tokio::test]
    async fn test_wasi_sandbox_configuration() {
        let sandbox = WasiSandbox::new()
            .unwrap()
            .allow_env_access(true)
            .set_env("TEST_VAR".to_string(), "test_value".to_string())
            .set_execution_timeout(Duration::from_secs(60));

        assert!(sandbox.allow_env_access);
        assert_eq!(sandbox.env_vars.get("TEST_VAR").unwrap(), "test_value");
        assert_eq!(sandbox.execution_timeout, Duration::from_secs(60));
    }

    #[tokio::test]
    async fn test_wasi_sandbox_with_session_workspace() {
        let temp_dir = std::env::temp_dir().join("wasi-test-workspace");
        std::fs::create_dir_all(&temp_dir).unwrap();

        let sandbox = WasiSandbox::new()
            .unwrap()
            .with_session_workspace(temp_dir.clone());

        assert!(sandbox.session_workspace().is_some());
        assert_eq!(sandbox.session_workspace().unwrap(), &temp_dir);

        // Cleanup
        // 清理
        std::fs::remove_dir_all(&temp_dir).ok();
    }

    #[tokio::test]
    async fn test_wasi_executes_minimal_wasm() {
        let sandbox = WasiSandbox::new().unwrap();
        let out = sandbox
            .execute_wasm(MINIMAL_WASM, "")
            .await
            .expect("minimal wasm should execute successfully");
        assert!(out.is_empty(), "expected empty stdout, got: {}", out);
    }
}
