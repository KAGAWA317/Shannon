use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status};
use tracing::{debug, error, info, warn};

// FSM removed; Rust acts as an enforcement gateway
// FSM 已移除；Rust 侧仅作为执行约束网关
use crate::enforcement::RequestEnforcer;
use crate::llm_client::LLMClient;
use crate::memory::MemoryPool;

#[cfg(feature = "wasi")]
use crate::wasi_sandbox::WasiSandbox;

use crate::memory_manager::MemoryManager;
use crate::workspace::WorkspaceManager;

// Include the generated proto code
// 引入生成的 proto 代码
#[allow(clippy::enum_variant_names)]
pub mod proto {
    pub mod agent {
        tonic::include_proto!("shannon.agent");
    }
    #[allow(clippy::enum_variant_names)]
    pub mod common {
        tonic::include_proto!("shannon.common");
    }

    // Export file descriptor for reflection
    // 导出文件描述符，供反射使用
    pub const FILE_DESCRIPTOR_SET: &[u8] =
        tonic::include_file_descriptor_set!("shannon_descriptor");
}

use proto::agent::agent_service_server::{AgentService, AgentServiceServer};
use proto::agent::*;

/// Type alias for sandbox override parameter.
/// sandbox 覆盖参数的类型别名。
/// When wasi feature is enabled, carries a WasiSandbox with session workspace mounted.
/// 启用 wasi feature 时携带已挂载 session 工作区的 WasiSandbox。
/// When wasi is disabled, this is just a unit type.
/// 未启用 wasi 时仅为 unit 类型。
#[cfg(feature = "wasi")]
type SandboxOverride = WasiSandbox;
#[cfg(not(feature = "wasi"))]
type SandboxOverride = ();

// Streaming limits to prevent resource exhaustion
// streaming 上限，防止资源耗尽
// [SG2:rs2.stream-1mb-cap] 流式回答在内存里攒成 buffer，硬上限 1_000_000 字节；一元路径没有这个上限，长答案只会在流式这边被截。
// 超限结束的是这次流消费，错误以一帧 Err（resource_exhausted）送出：RPC 头早已发出，订阅方要读到这一帧才知道答案不完整。
// 误判点：以为超限会重试或续传——已发出的 delta 留在客户端，buffer 里放不下的部分直接丢弃。
const MAX_STREAM_BUFFER_SIZE: usize = 1_000_000; // 1MB max buffer size
const DEFAULT_STREAM_TIMEOUT_SECS: u64 = 600; // 10 minutes default timeout

pub struct AgentServiceImpl {
    memory_pool: MemoryPool,
    #[cfg(feature = "wasi")]
    sandbox: WasiSandbox,
    start_time: std::time::Instant,
    llm: std::sync::Arc<LLMClient>,
    enforcer: std::sync::Arc<RequestEnforcer>,
}

impl Default for AgentServiceImpl {
    fn default() -> Self {
        // Default implementation uses unwrap - should only be used in tests
        // 默认实现使用 unwrap，仅应在测试中使用
        Self::new().expect("Failed to create AgentServiceImpl in Default trait")
    }
}

// Thread safety: AgentServiceImpl is Send + Sync because:
// 线程安全：AgentServiceImpl 满足 Send + Sync，原因如下：
// - memory_pool: MemoryPool uses Arc<RwLock<>> internally for thread safety
// - memory_pool：MemoryPool 内部使用 Arc<RwLock<>> 保证线程安全
// - sandbox: WasiSandbox uses Arc<Engine> for thread safety and contains only basic types
// - sandbox：WasiSandbox 用 Arc<Engine> 保证线程安全，且只包含基础类型
//            that are Send/Sync, with methods thread-safe for concurrent execution
//            这些类型满足 Send/Sync，其方法可安全并发调用
// - start_time: std::time::Instant is Send + Sync
// - start_time：std::time::Instant 满足 Send + Sync
//
// Both MemoryPool and WasiSandbox automatically implement Send + Sync since all their
// MemoryPool 和 WasiSandbox 的所有字段均为 Send + Sync，因此自动实现 Send + Sync，
// fields are Send + Sync, so AgentServiceImpl also automatically implements them.
// AgentServiceImpl 也随之自动实现这两个 trait。

impl AgentServiceImpl {
    pub fn new() -> anyhow::Result<Self> {
        // Get sweep interval from environment or use default of 10 seconds
        // 从环境变量读取清理间隔，默认 10 秒
        let sweep_interval_ms = std::env::var("MEMORY_SWEEP_INTERVAL_MS")
            .unwrap_or_else(|_| "10000".to_string())
            .parse()
            .unwrap_or(10000);

        Ok(Self {
            memory_pool: MemoryPool::new(512).start_sweeper(sweep_interval_ms), // 512MB memory pool with sweeper
            #[cfg(feature = "wasi")]
            sandbox: WasiSandbox::new()?,
            start_time: std::time::Instant::now(),
            llm: std::sync::Arc::new(LLMClient::new(None)?),
            enforcer: std::sync::Arc::new(RequestEnforcer::from_global()?),
        })
    }

    pub fn into_service(self) -> AgentServiceServer<Self> {
        AgentServiceServer::new(self)
    }

    /// LLM-native direct tool execution - bypass FSM entirely
    /// LLM 原生的直接 tool 执行——完全绕过 FSM
    /// Execute a single tool directly with an optional sandbox override for session workspace.
    /// 直接执行单个 tool，可选传入 session 工作区的 sandbox 覆盖。
    async fn execute_direct_tool(
        &self,
        tool_params: &prost_types::Value,
        req: &ExecuteTaskRequest,
        sandbox_override: Option<SandboxOverride>,
    ) -> Result<Response<ExecuteTaskResponse>, Status> {
        use crate::tools::{ToolCall, ToolExecutor};
        use prost_types::{Struct, Value};
        use std::collections::HashMap;

        info!("Executing LLM-suggested tool directly");

        // Extract tool parameters from prost Value (strict: must include tool + args)
        // 从 prost Value 中提取 tool 参数（严格模式：必须包含 tool 与参数）
        let (tool_name, parameters) = match &tool_params.kind {
            Some(prost_types::value::Kind::StructValue(s)) => {
                let parse_tool_name = |v: &Value| {
                    v.kind
                        .as_ref()
                        .and_then(|k| match k {
                            prost_types::value::Kind::StringValue(s) if !s.trim().is_empty() => {
                                Some(s.trim().to_string())
                            }
                            _ => None,
                        })
                };

                // [SG2:rs.tool-name-inferred] 三个字段都缺时，只要 available_tools 恰好一个，就用列表里那个名字补上，不报 invalid_argument。
                // 条件是「恰好一个」而不是「非空」：两个以上仍然报错；所以「没写工具名」不等于一定失败。
                let tool_name = s
                    .fields
                    .get("tool")
                    .and_then(parse_tool_name)
                    .or_else(|| s.fields.get("tool_name").and_then(parse_tool_name))
                    .or_else(|| s.fields.get("name").and_then(parse_tool_name))
                    .or_else(|| {
                        if req.available_tools.len() == 1 {
                            req.available_tools.first().cloned()
                        } else {
                            None
                        }
                    })
                    .ok_or_else(|| {
                        Status::invalid_argument(
                            "tool_parameters missing required 'tool' string field",
                        )
                    })?;

                let mut params = HashMap::new();
                if let Some(prost_types::value::Kind::StructValue(pst)) = s
                    .fields
                    .get("parameters")
                    .and_then(|v| v.kind.as_ref())
                {
                    for (k, v) in pst.fields.iter() {
                        let json_val = prost_to_json_recursive(v);
                        params.insert(k.clone(), json_val);
                    }
                }

                // Enforce allowed tools if provided in request
                // 若 request 提供了可用 tool 白名单，则强制校验
                // [SG2:ch.grpc-server.001] execute_direct_tool 的白名单校验只在列表非空时生效：available_tools 为空时整个判断被跳过，任何工具名都能过这一关。
                // 空列表等于不做这项检查，而不是禁止所有工具；是否真能执行退回到 Python 侧注册表与 schema 校验，中间这层看着像权限控制，在空列表场景下不起作用。
                // 只校验名字是否在请求的可用列表里，不校验参数、调用次数与轮次；参数合法性留给 Python。
                // [SG2:ch.grpc-server.002] 同一份白名单校验在 execute_tool_calls、execute_task 与 execute_direct_tool 各有一份；这一支在列表为空时 fail-open。
                // 责任边界：只校验名字是否在请求的可用列表里，不校验参数、不校验调用次数、不看循环第几轮；参数合法性留给 Python。
                // 关键条件：前置的取反判断意味着空列表等于不限制，而不是全部禁止；Go 侧集合为空时，任何幻觉出来的工具名都能畅通无阻地进到执行层。
                if !req.available_tools.is_empty() && !req.available_tools.contains(&tool_name) {
                    return Err(Status::permission_denied(format!(
                        "Tool '{}' is not allowed for this request",
                        tool_name
                    )));
                }
                // Helper function for recursive prost Value to JSON conversion
                // 递归将 prost Value 转为 JSON 的辅助函数
                fn prost_to_json_recursive(prost_val: &prost_types::Value) -> serde_json::Value {
                    match prost_val.kind.as_ref() {
                        Some(prost_types::value::Kind::StringValue(s)) => {
                            serde_json::Value::String(s.clone())
                        }
                        Some(prost_types::value::Kind::NumberValue(n)) => {
                            serde_json::Value::Number(
                                serde_json::Number::from_f64(*n)
                                    .unwrap_or_else(|| serde_json::Number::from(0)),
                            )
                        }
                        Some(prost_types::value::Kind::BoolValue(b)) => serde_json::Value::Bool(*b),
                        Some(prost_types::value::Kind::NullValue(_)) => serde_json::Value::Null,
                        Some(prost_types::value::Kind::ListValue(list)) => {
                            serde_json::Value::Array(
                                list.values
                                    .iter()
                                    .map(|v| prost_to_json_recursive(v))
                                    .collect(),
                            )
                        }
                        Some(prost_types::value::Kind::StructValue(st)) => {
                            // Recursive convert nested struct
                            // 递归转换嵌套 struct
                            let mut map = serde_json::Map::new();
                            for (k, v) in &st.fields {
                                map.insert(k.clone(), prost_to_json_recursive(v));
                            }
                            serde_json::Value::Object(map)
                        }
                        None => serde_json::Value::Null,
                    }
                }

                // Convert fields (except metadata fields) to JSON params
                // 将除 metadata 字段外的其余字段转为 JSON 参数
                for (key, value) in &s.fields {
                    if key == "tool" || key == "tool_name" || key == "name" || key == "parameters" {
                        continue;
                    }
                    let json_val = prost_to_json_recursive(value);
                    params.insert(key.clone(), json_val);
                }

                // Strict: do NOT infer parameters from req.query; require LLM-provided args
                // 严格模式：不从 req.query 推断参数，必须由 LLM 提供参数
                if tool_name == "calculator" && !params.contains_key("expression") {
                    return Err(Status::invalid_argument(
                        "calculator requires 'expression' parameter",
                    ));
                }

                (tool_name, params)
            }
            _ => {
                return Err(Status::invalid_argument(
                    "tool_parameters must be an object",
                ));
            }
        };

        // Create and execute tool call
        // 构造并执行 tool 调用
        let tool_call = ToolCall {
            tool_name: tool_name.clone(),
            parameters,
            call_id: Some(format!(
                "llm-direct-{}",
                chrono::Utc::now().timestamp_millis()
            )),
        };

        #[cfg(feature = "wasi")]
        let tool_executor = {
            let sandbox = sandbox_override.unwrap_or_else(|| self.sandbox.clone());
            ToolExecutor::new_with_wasi(Some(sandbox), None)
        };
        #[cfg(not(feature = "wasi"))]
        let tool_executor = {
            let _ = sandbox_override; // Suppress unused warning
            ToolExecutor::new_with_wasi(None, None)
        };

        // Build context with session_id for Firecracker (defense-in-depth: try multiple sources)
        // 为 Firecracker 构建含 session_id 的 context（纵深防御：尝试多个来源）
        let tool_context = {
            let mut ctx = req.context.clone().unwrap_or_default();

            // Try to get session_id from multiple sources (priority order)
            // 从多个来源按优先级获取 session_id
            let session_id = if let Some(session_ctx) = &req.session_context {
                if !session_ctx.session_id.is_empty() {
                    info!(
                        "execute_direct_tool: using session_id from session_context={}",
                        session_ctx.session_id
                    );
                    Some(session_ctx.session_id.clone())
                } else {
                    None
                }
            } else {
                None
            }
            .or_else(|| {
                // Fallback: try metadata.session_id
                // 兜底：尝试 metadata.session_id
                req.metadata.as_ref().and_then(|m| {
                    if !m.session_id.is_empty() {
                        info!(
                            "execute_direct_tool: using session_id from metadata={}",
                            m.session_id
                        );
                        Some(m.session_id.clone())
                    } else {
                        None
                    }
                })
            });

            if let Some(sid) = session_id {
                ctx.fields.insert(
                    "session_id".to_string(),
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::StringValue(sid)),
                    },
                );
            } else {
                warn!("execute_direct_tool: no session_id found in session_context or metadata");
            }
            ctx
        };

        // Measure execution time
        // 记录执行耗时
        let start_time = std::time::Instant::now();
        match tool_executor
            .execute_tool(&tool_call, Some(&tool_context))
            .await
        {
            Ok(tool_result) => {
                let execution_time_ms = start_time.elapsed().as_millis() as i64;
                // Prefer a simple, user-facing response: if the tool output
                // 优先返回简洁的面向用户文本：若 tool 输出包含顶层 "result"，
                // contains a top-level "result" or is a primitive, surface that;
                // 或本身是基础类型，则直接返回该值；
                // otherwise fall back to compact JSON string.
                // 否则回退为紧凑的 JSON 字符串。
                let result_text = extract_simple_text_from_json(&tool_result.output);

                // Convert parameters back to Struct for response
                // 将参数转回 Struct 用于 response
                fn to_prost_value(v: &serde_json::Value) -> Value {
                    match v {
                        serde_json::Value::Null => Value {
                            kind: Some(prost_types::value::Kind::NullValue(0)),
                        },
                        serde_json::Value::Bool(b) => Value {
                            kind: Some(prost_types::value::Kind::BoolValue(*b)),
                        },
                        serde_json::Value::Number(n) => Value {
                            kind: Some(prost_types::value::Kind::NumberValue(
                                n.as_f64().unwrap_or(0.0),
                            )),
                        },
                        serde_json::Value::String(s) => Value {
                            kind: Some(prost_types::value::Kind::StringValue(s.clone())),
                        },
                        serde_json::Value::Array(arr) => Value {
                            kind: Some(prost_types::value::Kind::ListValue(
                                prost_types::ListValue {
                                    values: arr.iter().map(to_prost_value).collect(),
                                },
                            )),
                        },
                        serde_json::Value::Object(map) => Value {
                            kind: Some(prost_types::value::Kind::StructValue(Struct {
                                fields: map
                                    .iter()
                                    .map(|(k, v)| (k.clone(), to_prost_value(v)))
                                    .collect(),
                            })),
                        },
                    }
                }

                let params_struct = Struct {
                    fields: tool_call
                        .parameters
                        .iter()
                        .map(|(k, v)| (k.clone(), to_prost_value(v)))
                        .collect(),
                };

                // Build tool_call and tool_result for response
                // 构造 response 中的 tool_call 与 tool_result
                let resp_tool_call = proto::common::ToolCall {
                    name: tool_call.tool_name.clone(),
                    parameters: Some(params_struct),
                    tool_id: tool_call.tool_name.clone(),
                };

                let resp_tool_result = proto::common::ToolResult {
                    tool_id: tool_call.tool_name.clone(),
                    output: Some(to_prost_value(&tool_result.output)),
                    status: if tool_result.success {
                        proto::common::StatusCode::Ok.into()
                    } else {
                        proto::common::StatusCode::Error.into()
                    },
                    error_message: tool_result.error.clone().unwrap_or_default(),
                    execution_time_ms,
                };

                info!("LLM-native tool execution completed: {}", tool_name);

                // Post-execution workspace size check (safety valve)
                // 执行后的工作区大小检查（安全阀）
                if let Some(session_ctx) = &req.session_context {
                    let sid = &session_ctx.session_id;
                    if !sid.is_empty() {
                        let wm = WorkspaceManager::from_env();
                        match wm.get_workspace_size(sid) {
                            Ok(size_bytes) => {
                                let size_mb = size_bytes / (1024 * 1024);
                                // Default 500MB; override via WORKSPACE_MAX_SIZE_MB
                                // 默认 500MB，可通过 WORKSPACE_MAX_SIZE_MB 覆盖
                                let max_mb: u64 = std::env::var("WORKSPACE_MAX_SIZE_MB")
                                    .ok()
                                    .and_then(|v| v.parse().ok())
                                    .unwrap_or(500);
                                if size_mb > max_mb {
                                    warn!(
                                        "Workspace for session {} exceeds limit: {}MB > {}MB",
                                        sid, size_mb, max_mb
                                    );
                                }
                            }
                            Err(e) => {
                                debug!("Could not check workspace size for {}: {}", sid, e);
                            }
                        }
                    }
                }

                // [SG2:rs.latency-hardcoded] metrics.latency_ms 在这里固定填 100，不是这次工具调用的实测值：同一个作用域里已经量出 execution_time_ms 并写进了 ToolResult，唯独没有写进 metrics。
                // 另外两条 LLM 响应（建议工具路径与最终回复）同样写死 100，只有多工具批次把各条耗时累加后填进来。
                // 拿这个字段做延迟看板、超时判断或容量估算只会看到一条常数直线，还会和同响应里 ToolResult.execution_time_ms 对不上。
                let response = ExecuteTaskResponse {
                    task_id: req
                        .metadata
                        .as_ref()
                        .map(|m| m.task_id.clone())
                        .unwrap_or_default(),
                    status: if tool_result.success {
                        proto::common::StatusCode::Ok.into()
                    } else {
                        proto::common::StatusCode::Error.into()
                    },
                    result: result_text,
                    tool_calls: vec![resp_tool_call],
                    tool_results: vec![resp_tool_result],
                    metrics: Some(proto::common::ExecutionMetrics {
                        latency_ms: 100,
                        token_usage: None, // No LLM tokens used for direct tool execution
                        cache_hit: false,
                        cache_score: 0.0,
                        agents_used: 0, // Direct execution, no agents
                        mode: req.mode,
                    }),
                    error_message: tool_result.error.unwrap_or_default(),
                    final_state: if tool_result.success {
                        proto::agent::AgentState::Completed.into()
                    } else {
                        proto::agent::AgentState::Failed.into()
                    },
                    metadata: None, // direct tool execution — no agent metadata
                };

                tracing::info!(
                    "ExecuteTaskResponse (direct tool): token_usage=None, tool={}, ms={}",
                    tool_name,
                    execution_time_ms
                );
                Ok(Response::new(response))
            }
            Err(e) => {
                let execution_time_ms = start_time.elapsed().as_millis() as i64;
                error!(
                    "LLM-native tool execution failed in {}ms: {}",
                    execution_time_ms, e
                );
                Err(Status::internal(format!("Tool execution failed: {}", e)))
            }
        }
    }

    /// Execute a sequence of tool calls provided by Python in context.tool_calls
    /// 执行 Python 通过 context.tool_calls 提供的 tool 调用序列
    /// Execute a sequence of tool calls with an optional sandbox override for session workspace.
    /// 执行 tool 调用序列，可选传入 session 工作区的 sandbox 覆盖。
    async fn execute_tool_calls(
        &self,
        list: &prost_types::ListValue,
        req: &ExecuteTaskRequest,
        sandbox_override: Option<SandboxOverride>,
    ) -> Result<Response<ExecuteTaskResponse>, Status> {
        use crate::tools::{ToolCall, ToolExecutor};
        use prost_types::Value;
        use std::collections::HashMap;

        fn to_json(v: &Value) -> serde_json::Value {
            crate::grpc_server::prost_value_to_json(v)
        }

        // Resolve the effective sandbox once: prefer override, fall back to default
        // 一次性确定生效的 sandbox：优先用覆盖值，否则回退到默认
        #[cfg(feature = "wasi")]
        let effective_sandbox = sandbox_override.unwrap_or_else(|| self.sandbox.clone());
        #[cfg(not(feature = "wasi"))]
        let _ = sandbox_override; // Suppress unused warning

        #[cfg(feature = "wasi")]
        let tool_executor = ToolExecutor::new_with_wasi(Some(effective_sandbox.clone()), None);
        #[cfg(not(feature = "wasi"))]
        let tool_executor = ToolExecutor::new_with_wasi(None, None);
        let mut tool_calls_vec = Vec::new();
        let mut tool_results_vec = Vec::new();
        let mut overall_status = proto::common::StatusCode::Ok.into();
        let mut last_output = serde_json::Value::Null;

        let mut cumulative_ms: i64 = 0;
        let mut failure_msgs: Vec<String> = Vec::new();
        let total = list.values.len();

        // Optional secondary allowlist from context (defense-in-depth)
        // 可选的 context 二级白名单（纵深防御）
        let mut ctx_allowed: Option<std::collections::HashSet<String>> = None;
        if let Some(ctx) = &req.context {
            if let Some(val) = ctx.fields.get("allowed_tools") {
                if let Some(prost_types::value::Kind::ListValue(lv)) = &val.kind {
                    let mut s = std::collections::HashSet::new();
                    for v in &lv.values {
                        if let Some(prost_types::value::Kind::StringValue(name)) = &v.kind {
                            s.insert(name.clone());
                        }
                    }
                    // [SG2:ch.grpc-server.006] 执行期工具名的第二道闸在这里定形：只有集合非空才建 ctx_allowed，空列表等于没配，下面 if let Some(ref allow) 的检查整段跳过。
                    // 第一道闸是 req.available_tools，空列表也跳过；两道都只在调用方真的给了名单时才拦，任何一道为空，工具名就直落到 Python 的注册表。
                    // 并行预解析与串行循环各用一次这个集合，两处都不看参数与调用次数。
                    if !s.is_empty() {
                        ctx_allowed = Some(s);
                    }
                }
            }
        }

        // [SG2:rs2.tool-parallelism-shadow] 一次请求里的多个工具默认逐个跑：只有环境变量 TOOL_PARALLELISM 解析出大于 1、且工具数大于 1，才走并行分支；缺省 1，取值夹在 1 到 32。
        // 并发度不读配置：config 里 tools.max_concurrent_executions（缺省 5，features 文件能覆盖）在整个 crate 里没有读取点，改它不会改变这里的执行形状。
        // 误判点：以为「配了 5 就是 5 并发」——实际取决于进程 env，两个副本给不同的值就有两种并发。
        // Parallel fan-out (bounded) when enabled via env TOOL_PARALLELISM>1
        // 当环境变量 TOOL_PARALLELISM>1 时启用有界并行 fan-out

        if std::env::var("TOOL_PARALLELISM")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(1)
            > 1
            && total > 1
        {
            use std::sync::Arc;
            use tokio::sync::Semaphore;

            // Determine parallelism and clamp
            // 确定并行度并做上下限裁剪
            let parallelism = std::env::var("TOOL_PARALLELISM")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .map(|n| n.clamp(1, 32))
                .unwrap_or(1);
            let semaphore = Arc::new(Semaphore::new(parallelism));

            // Pre-parse items and enforce allowlist prior to spawning
            // 预先解析条目并在启动 task 前校验白名单
            let mut parsed: Vec<(usize, String, HashMap<String, serde_json::Value>)> =
                Vec::with_capacity(total);
            for (idx, item) in list.values.iter().enumerate() {
                let (tool_name, params_map) = match &item.kind {
                    Some(prost_types::value::Kind::StructValue(s)) => {
                        let tool = s
                            .fields
                            .get("tool")
                            .and_then(|v| v.kind.as_ref())
                            .and_then(|k| match k {
                                prost_types::value::Kind::StringValue(s) => Some(s.clone()),
                                _ => None,
                            })
                            .ok_or_else(|| {
                                Status::invalid_argument(
                                    "tool_calls[*] missing 'tool' string field",
                                )
                            })?;
                        // [SG2:rs.parallel-precheck] 并发分支在 spawn 之前先把所有条目解析并校验完：任何一条越权或缺字段都直接 return，整批一个都不执行。
                        // 校验发生在取信号量与起任务之前；串行分支是逐条校验逐条执行，同一个错误在两条分支上的后果不同。
                        if !req.available_tools.is_empty() && !req.available_tools.contains(&tool) {
                            return Err(Status::permission_denied(format!(
                                "Tool '{}' is not allowed for this request",
                                tool
                            )));
                        }
                        if let Some(ref allow) = ctx_allowed {
                            if !allow.contains(&tool) {
                                return Err(Status::permission_denied(format!(
                                    "Tool '{}' is not permitted by context",
                                    tool
                                )));
                            }
                        }
                        let mut params = HashMap::new();
                        if let Some(par_v) = s.fields.get("parameters") {
                            if let Some(prost_types::value::Kind::StructValue(pst)) = &par_v.kind {
                                for (k, v) in &pst.fields {
                                    params.insert(
                                        k.clone(),
                                        crate::grpc_server::prost_value_to_json(v),
                                    );
                                }
                            }
                        }
                        (tool, params)
                    }
                    _ => {
                        return Err(Status::invalid_argument(
                            "tool_calls elements must be objects",
                        ))
                    }
                };
                parsed.push((idx, tool_name, params_map));
            }

            struct ItemRes {
                tool_name: String,
                params_map: HashMap<String, serde_json::Value>,
                success: bool,
                output: serde_json::Value,
                error: String,
                dur_ms: i64,
            }

            // Pre-allocate results without requiring Clone on ItemRes
            // 预分配结果槽位，避免要求 ItemRes 实现 Clone
            let mut results: Vec<Option<ItemRes>> = (0..total).map(|_| None).collect();
            let wall_start = std::time::Instant::now();
            let mut handles = Vec::with_capacity(total);
            for (idx, tool_name, params_map) in parsed.into_iter() {
                let permit = semaphore.clone().acquire_owned().await.map_err(|e| {
                    tonic::Status::internal(format!("Failed to acquire semaphore permit: {}", e))
                })?;
                #[cfg(feature = "wasi")]
                let sandbox = effective_sandbox.clone();
                #[cfg(not(feature = "wasi"))]
                let sandbox = ();
                let tool_name_c = tool_name.clone();
                let params_map_c = params_map.clone();
                // Build context with session_id for Firecracker (defense-in-depth: try multiple sources)
                // 为 Firecracker 构建含 session_id 的 context（纵深防御：尝试多个来源）
                let context_c = {
                    let mut ctx = req.context.clone().unwrap_or_default();

                    // Try to get session_id from multiple sources (priority order)
                    // 从多个来源按优先级获取 session_id
                    let session_id = if let Some(session_ctx) = &req.session_context {
                        if !session_ctx.session_id.is_empty() {
                            Some(session_ctx.session_id.clone())
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                    .or_else(|| {
                        // Fallback: try metadata.session_id
                        // 兜底：尝试 metadata.session_id
                        req.metadata.as_ref().and_then(|m| {
                            if !m.session_id.is_empty() {
                                Some(m.session_id.clone())
                            } else {
                                None
                            }
                        })
                    });

                    if let Some(sid) = session_id {
                        ctx.fields.insert(
                            "session_id".to_string(),
                            prost_types::Value {
                                kind: Some(prost_types::value::Kind::StringValue(sid)),
                            },
                        );
                    }
                    Some(ctx)
                };
                let jh = tokio::spawn(async move {
                    let _p = permit;
                    let exec = ToolExecutor::new_with_wasi(Some(sandbox), None);
                    // [SG2:rs.call-id-is-name] 这里给 ToolCall 的 call_id 留空：请求里的 tool_calls 条目只有 tool 与 parameters，没有可沿用的调用 ID。
                    // 回给 Go 的 ToolCall.tool_id 与 ToolResult.tool_id 都填工具名，协议里没有别的关联字段；同一轮同名工具调两次，两段结果只能按数组顺序对。
                    let call = ToolCall {
                        tool_name: tool_name_c.clone(),
                        parameters: params_map_c.clone(),
                        call_id: None,
                    };
                    let start = std::time::Instant::now();
                    let outcome = exec.execute_tool(&call, context_c.as_ref()).await;
                    let dur_ms = start.elapsed().as_millis() as i64;
                    match outcome {
                        Ok(res) => ItemRes {
                            tool_name: tool_name_c,
                            params_map: params_map_c,
                            success: res.success,
                            output: res.output,
                            error: res.error.unwrap_or_default(),
                            dur_ms,
                        },
                        Err(e) => ItemRes {
                            tool_name: tool_name_c,
                            params_map: params_map_c,
                            success: false,
                            output: serde_json::Value::Null,
                            error: e.to_string(),
                            dur_ms: 0,
                        },
                    }
                });
                handles.push((idx, jh));
            }

            for (idx, jh) in handles {
                match jh.await {
                    Ok(item) => {
                        results[idx] = Some(item);
                    }
                    Err(e) => {
                        results[idx] = Some(ItemRes {
                            tool_name: "unknown".to_string(),
                            params_map: HashMap::new(),
                            success: false,
                            output: serde_json::Value::Null,
                            error: format!("join error: {}", e),
                            dur_ms: 0,
                        });
                    }
                }
            }

            // Build response in original order
            // 按原始顺序构建 response
            let mut tool_calls_vec = Vec::with_capacity(total);
            let mut tool_results_vec = Vec::with_capacity(total);
            let mut overall_status = proto::common::StatusCode::Ok.into();
            let mut failure_msgs: Vec<String> = Vec::new();
            let mut cumulative_ms: i64 = 0;
            for r in results.into_iter().flatten() {
                cumulative_ms += r.dur_ms;
                if !r.success {
                    overall_status = proto::common::StatusCode::Error.into();
                    if !r.error.is_empty() {
                        failure_msgs.push(format!("{}: {}", r.tool_name, r.error));
                    }
                }
                let tc_params_struct = prost_types::Struct {
                    fields: r
                        .params_map
                        .iter()
                        .map(|(k, v)| {
                            (
                                k.clone(),
                                crate::grpc_server::prost_value_to_json_to_prost(v),
                            )
                        })
                        .collect(),
                };
                let tc = proto::common::ToolCall {
                    name: r.tool_name.clone(),
                    parameters: Some(tc_params_struct),
                    tool_id: r.tool_name.clone(),
                };
                let tr = proto::common::ToolResult {
                    tool_id: r.tool_name.clone(),
                    output: Some(crate::grpc_server::prost_value_to_json_to_prost(&r.output)),
                    status: if r.success {
                        proto::common::StatusCode::Ok.into()
                    } else {
                        proto::common::StatusCode::Error.into()
                    },
                    error_message: r.error,
                    execution_time_ms: r.dur_ms,
                };
                tool_calls_vec.push(tc);
                tool_results_vec.push(tr);
            }

            let result_text = if let Some(last) = tool_results_vec.last() {
                match &last.output {
                    Some(v) => extract_simple_text_from_prost(v),
                    None => String::new(),
                }
            } else {
                String::new()
            };

            let succeeded = overall_status == proto::common::StatusCode::Ok as i32;
            let wall_ms = wall_start.elapsed().as_millis() as i64;
            info!(
                "Multi-tool execution complete: tools={}, sum_ms={}, wall_ms={}, failures={}",
                tool_calls_vec.len(),
                cumulative_ms,
                wall_ms,
                failure_msgs.len()
            );
            let response = ExecuteTaskResponse {
                task_id: req
                    .metadata
                    .as_ref()
                    .map(|m| m.task_id.clone())
                    .unwrap_or_default(),
                status: overall_status,
                result: result_text,
                tool_calls: tool_calls_vec,
                tool_results: tool_results_vec,
                metrics: Some(proto::common::ExecutionMetrics {
                    latency_ms: cumulative_ms,
                    token_usage: None,
                    cache_hit: false,
                    cache_score: 0.0,
                    agents_used: 0,
                    mode: req.mode,
                }),
                error_message: if failure_msgs.is_empty() {
                    String::new()
                } else {
                    failure_msgs.join("; ")
                },
                final_state: if succeeded {
                    proto::agent::AgentState::Completed.into()
                } else {
                    proto::agent::AgentState::Failed.into()
                },
                metadata: None, // multi-tool direct execution — no agent metadata
            };
            tracing::info!(
                "ExecuteTaskResponse (multi-tool): token_usage=None, tools={}, cumulative_ms={}",
                response.tool_calls.len(),
                cumulative_ms
            );
            return Ok(Response::new(response));
        }
        for (idx, item) in list.values.iter().enumerate() {
            let (tool_name, params_map) = match &item.kind {
                Some(prost_types::value::Kind::StructValue(s)) => {
                    let tool = s
                        .fields
                        .get("tool")
                        .and_then(|v| v.kind.as_ref())
                        .and_then(|k| match k {
                            prost_types::value::Kind::StringValue(s) => Some(s.clone()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            Status::invalid_argument("tool_calls[*] missing 'tool' string field")
                        })?;

                    // [SG2:rs.serial-partial-exec] 串行分支把白名单校验放在循环体里：第 N 条被拒就地 return Err，前 N-1 条工具已经跑完，写文件等副作用都已发生。
                    // 工具自身失败（execute_tool 返回 Err 或 success=false）不中断循环，后面的条目继续跑，最后整批只给一个 status=Error，成功的那几条仍留在 tool_results 里——调用方拿到的是「部分成功」。
                    // 忽略这点会把 permission_denied 当成「一条都没跑」，或把 status=Error 当成「全部失败」；实际执行到哪条只能逐条看 tool_results 的 status。
                    if !req.available_tools.is_empty() && !req.available_tools.contains(&tool) {
                        return Err(Status::permission_denied(format!(
                            "Tool '{}' is not allowed for this request",
                            tool
                        )));
                    }
                    if let Some(ref allow) = ctx_allowed {
                        if !allow.contains(&tool) {
                            return Err(Status::permission_denied(format!(
                                "Tool '{}' is not permitted by context",
                                tool
                            )));
                        }
                    }

                    let mut params = HashMap::new();
                    if let Some(par_v) = s.fields.get("parameters") {
                        if let Some(prost_types::value::Kind::StructValue(pst)) = &par_v.kind {
                            for (k, v) in &pst.fields {
                                params.insert(k.clone(), to_json(v));
                            }
                        }
                    }
                    (tool, params)
                }
                _ => {
                    return Err(Status::invalid_argument(
                        "tool_calls elements must be objects",
                    ))
                }
            };

            let call = ToolCall {
                tool_name: tool_name.clone(),
                parameters: params_map.clone(),
                call_id: None,
            };
            debug!("Executing tool {}/{}: {}", idx + 1, total, tool_name);

            // Build context with session_id for Firecracker (defense-in-depth: try multiple sources)
            // 为 Firecracker 构建含 session_id 的 context（纵深防御：尝试多个来源）
            let tool_context = {
                let mut ctx = req.context.clone().unwrap_or_default();

                // Try to get session_id from multiple sources (priority order)
                // 从多个来源按优先级获取 session_id
                let session_id = if let Some(session_ctx) = &req.session_context {
                    if !session_ctx.session_id.is_empty() {
                        Some(session_ctx.session_id.clone())
                    } else {
                        None
                    }
                } else {
                    None
                }
                .or_else(|| {
                    // Fallback: try metadata.session_id
                    // 兜底：尝试 metadata.session_id
                    req.metadata.as_ref().and_then(|m| {
                        if !m.session_id.is_empty() {
                            Some(m.session_id.clone())
                        } else {
                            None
                        }
                    })
                });

                if let Some(sid) = session_id {
                    ctx.fields.insert(
                        "session_id".to_string(),
                        prost_types::Value {
                            kind: Some(prost_types::value::Kind::StringValue(sid)),
                        },
                    );
                }
                ctx
            };

            let start = std::time::Instant::now();
            match tool_executor.execute_tool(&call, Some(&tool_context)).await {
                Ok(res) => {
                    let dur = start.elapsed().as_millis() as i64;
                    last_output = res.output.clone();
                    cumulative_ms += dur;
                    if !res.success {
                        overall_status = proto::common::StatusCode::Error.into();
                        if let Some(err) = &res.error {
                            failure_msgs.push(format!("{}: {}", tool_name, err));
                        }
                    }

                    // Build response artifacts
                    // 构造 response 所需的结构
                    let tc_params_struct = prost_types::Struct {
                        fields: params_map
                            .iter()
                            .map(|(k, v)| {
                                (
                                    k.clone(),
                                    crate::grpc_server::prost_value_to_json_to_prost(v),
                                )
                            })
                            .collect(),
                    };
                    let tc = proto::common::ToolCall {
                        name: tool_name.clone(),
                        parameters: Some(tc_params_struct),
                        tool_id: tool_name.clone(),
                    };
                    let tr = proto::common::ToolResult {
                        tool_id: tool_name.clone(),
                        output: Some(crate::grpc_server::prost_value_to_json_to_prost(
                            &res.output,
                        )),
                        status: if res.success {
                            proto::common::StatusCode::Ok.into()
                        } else {
                            proto::common::StatusCode::Error.into()
                        },
                        error_message: res.error.clone().unwrap_or_default(),
                        execution_time_ms: dur,
                    };
                    tool_calls_vec.push(tc);
                    tool_results_vec.push(tr);
                }
                Err(e) => {
                    let dur = start.elapsed().as_millis() as i64;
                    overall_status = proto::common::StatusCode::Error.into();
                    failure_msgs.push(format!("{}: {}", tool_name, e));
                    let tc_params_struct = prost_types::Struct {
                        fields: params_map
                            .iter()
                            .map(|(k, v)| {
                                (
                                    k.clone(),
                                    crate::grpc_server::prost_value_to_json_to_prost(v),
                                )
                            })
                            .collect(),
                    };
                    let tc = proto::common::ToolCall {
                        name: tool_name.clone(),
                        parameters: Some(tc_params_struct),
                        tool_id: tool_name.clone(),
                    };
                    let tr = proto::common::ToolResult {
                        tool_id: tool_name.clone(),
                        output: None,
                        status: proto::common::StatusCode::Error.into(),
                        error_message: e.to_string(),
                        execution_time_ms: dur,
                    };
                    tool_calls_vec.push(tc);
                    tool_results_vec.push(tr);
                }
            }
        }

        let succeeded = overall_status == proto::common::StatusCode::Ok as i32;
        info!(
            "Multi-tool execution complete: tools={}, total_ms={}, failures={}",
            tool_calls_vec.len(),
            cumulative_ms,
            failure_msgs.len()
        );
        let response = ExecuteTaskResponse {
            task_id: req
                .metadata
                .as_ref()
                .map(|m| m.task_id.clone())
                .unwrap_or_default(),
            status: overall_status,
            result: extract_simple_text_from_json(&last_output),
            tool_calls: tool_calls_vec,
            tool_results: tool_results_vec,
            metrics: Some(proto::common::ExecutionMetrics {
                latency_ms: cumulative_ms,
                token_usage: None,
                cache_hit: false,
                cache_score: 0.0,
                agents_used: 0,
                mode: req.mode,
            }),
            error_message: if failure_msgs.is_empty() {
                String::new()
            } else {
                failure_msgs.join("; ")
            },
            final_state: if succeeded {
                proto::agent::AgentState::Completed.into()
            } else {
                proto::agent::AgentState::Failed.into()
            },
            metadata: None, // multi-tool direct execution — no agent metadata
        };
        Ok(Response::new(response))
    }
}

#[tonic::async_trait]
impl AgentService for AgentServiceImpl {
    async fn execute_task(
        &self,
        request: Request<ExecuteTaskRequest>,
    ) -> Result<Response<ExecuteTaskResponse>, Status> {
        // [SG2:ch.grpc-server.007] 限流、熔断、单请求超时都包在执行外面，而且是在 Rust 侧包：它要覆盖单个工具、工具序列、模型调用三种执行形态。
        // 放在 Go 侧只能管到 activity 这一层，绕过 activity 的调用会漏；放在执行入口前面，任何路径都逃不掉。
        // 三种失败在这里被压成同一类资源耗尽，再往上翻成 429；这是刻意的：调用方对这三种的反应都是退避。
        // [SG2:ch.grpc-server.008] 「没有建议工具」这件事在跨语言时被压成 None，而 None 与空数组在语义上并不等价。
        // 变形链：Go 的空 repeated -> Rust 的空 Vec -> has_suggested_tools=false -> tools_option=None -> query_agent 用 unwrap_or_default 变成空 Vec -> JSON 里是 allowed_tools: []。
        // 后果：Python 收到的是「显式空列表」而不是「没指定」，走的是「一个工具都不要」的分支，role preset 永远不会被触发。
        let req = request.into_inner();
        info!("Executing task: {}", req.query);

        // Validate sandbox permissions early (non-fatal). Ensures WASI sandbox wiring is active.
        // 尽早校验 sandbox 权限（非致命），确保 WASI sandbox 接线已生效。
        #[cfg(feature = "wasi")]
        if let Err(e) = self.sandbox.validate_permissions() {
            tracing::warn!("WASI sandbox permission validation warning: {}", e);
        }

        // Extract session context if available
        // 若存在 session context 则提取
        if let Some(session_ctx) = &req.session_context {
            info!(
                "Processing with session context: session_id={}",
                session_ctx.session_id
            );
            debug!("Session history length: {}", session_ctx.history.len());
        }

        // Extract user_id from session_context (primary) or metadata (fallback)
        // 从 session_context（主）或 metadata（兜底）提取 user_id
        let mut user_id = req
            .session_context
            .as_ref()
            .map(|ctx| ctx.user_id.clone())
            .unwrap_or_default();
        if user_id.is_empty() {
            user_id = req
                .metadata
                .as_ref()
                .and_then(|m| {
                    if m.user_id.is_empty() || m.user_id == "orchestrator" {
                        None
                    } else {
                        Some(m.user_id.clone())
                    }
                })
                .unwrap_or_default();
        }
        if !user_id.is_empty() {
            info!(user_id = %user_id, "Extracted user_id for memory mount");
        }

        // Get session_id from session_context for workspace mounting
        // 从 session_context 获取 session_id，用于挂载工作区
        #[cfg(feature = "wasi")]
        let session_workspace = if let Some(session_ctx) = &req.session_context {
            let session_id = &session_ctx.session_id;
            if !session_id.is_empty() {
                match WorkspaceManager::from_env().get_workspace(session_id) {
                    Ok(workspace) => {
                        info!(
                            "WASI: Using session workspace for session_id={}",
                            session_id
                        );
                        Some(workspace)
                    }
                    Err(e) => {
                        warn!(
                            "WASI: Failed to get workspace for session_id={}: {}",
                            session_id, e
                        );
                        None
                    }
                }
            } else {
                None
            }
        } else {
            info!("WASI: No session_context - workspace not mounted (read-only sandbox)");
            None
        };

        // Construct user memory workspace from user_id
        // 根据 user_id 构造用户记忆工作区
        #[cfg(feature = "wasi")]
        let memory_workspace = if !user_id.is_empty() {
            match MemoryManager::from_env().get_memory_dir(&user_id) {
                Ok(memory_dir) => {
                    info!(user_id = %user_id, "WASI: Using memory workspace: {:?}", memory_dir);
                    Some(memory_dir)
                }
                Err(e) => {
                    warn!(user_id = %user_id, "WASI: Failed to get memory workspace: {}", e);
                    None
                }
            }
        } else {
            None
        };

        // Configure sandbox from request config (timeouts, memory, workspace)
        // 根据 request 配置设置 sandbox（timeout、内存、工作区）
        #[cfg(feature = "wasi")]
        // [SG2:ch.grpc-server.003] 沙箱是按请求克隆的，不是进程级单例：模板只存配置，工作区与记忆目录在每次请求里按会话标识与用户标识现算。
        // 直接后果是隔离粒度等于请求：两个租户并发时各拿各的读写目录，谁也看不到谁的文件。
        // 状态全部落在磁盘目录上，不落在 Rust 进程内存里；进程重启后唯一还在的是那些目录，沙箱本身没有任何跨请求残留。
        let mut _sandbox = self.sandbox.clone();
        #[cfg(not(feature = "wasi"))]
        let mut _sandbox = ();
        #[cfg(feature = "wasi")]
        {
            // Apply session workspace if available
            // 若有 session 工作区则应用
            if let Some(workspace) = session_workspace {
                _sandbox = _sandbox.with_session_workspace(workspace);
            }
            // Apply user memory workspace if available
            // 若有用户记忆工作区则应用
            if let Some(ref mw) = memory_workspace {
                _sandbox = _sandbox.with_memory_workspace(mw.clone());
            }
            // Apply config overrides
            // 应用配置覆盖项
            if let Some(cfg) = &req.config {
                // [SG2:ch.grpc-server.005] 请求里带的配置只有两个字段被真正采纳：超时与内存上限；其余字段传过来也只是躺在结构里。
                // 这说明跨层契约是「按需收窄」的：Go 能表达更多，Rust 只认它敢执行的那部分，剩下的静默忽略。
                // 收窄的方向是对的——让调用方能调大超时是必要的，让调用方能改挂载路径则是把沙箱钥匙交出去。
                if cfg.timeout_seconds > 0 {
                    _sandbox = _sandbox.set_execution_timeout(std::time::Duration::from_secs(
                        cfg.timeout_seconds as u64,
                    ));
                }
                if cfg.memory_limit_mb > 0 {
                    _sandbox =
                        _sandbox.set_memory_limit((cfg.memory_limit_mb as usize) * 1024 * 1024);
                }
            }
        }
        #[cfg(not(feature = "wasi"))]
        let _ = &req.config; // Avoid unused variable warning

        // Check for multi-tool sequence first
        // 优先检查是否为多 tool 调用序列
        info!("Request context: {:?}", req.context);
        // [SG2:rs.exit-order] 一元入口先看 context：只要 tool_calls 是非空列表，就直接执行工具并 return，模型这一轮没有机会被调用。
        // 顺序就是优先级：它排在 tool_parameters 与模型调用之前，走到这里，后面三支都不会执行，所以同一个请求只会走一条。
        if let Some(context) = &req.context {
            info!(
                "Context fields available: {:?}",
                context.fields.keys().collect::<Vec<_>>()
            );
            // Pre-execution workspace quota check (prevent DoS before tool runs)
            // 执行前检查工作区配额（在 tool 运行前防止 DoS）
            // [SG2:rs.quota-inside-context] 这段检查排在 tool_calls 与 tool_parameters 两条工具分支之前，量的却是 WorkspaceManager 里这个 session 已经落盘的总字节数：本次工具还没跑，这一轮要写多少不在数里。
            // 于是它拦下的是「现在已经超了」而不是「这次写完会超」：size_mb 按整数除法取整后到 WORKSPACE_MAX_SIZE_MB 就回 resource_exhausted，刚好压线的请求照样执行、把工作区推过上限，要等下一次请求才被拒。
            // 它又套在 if let Some(context) 与 session_id 非空两层门里，且只有一元 execute_task 有这段预检；stream_execute_task 全程不碰工作区大小。
            if let Some(session_ctx) = &req.session_context {
                let sid = &session_ctx.session_id;
                if !sid.is_empty() {
                    let wm = WorkspaceManager::from_env();
                    if let Ok(size_bytes) = wm.get_workspace_size(sid) {
                        let size_mb = size_bytes / (1024 * 1024);
                        let max_mb: u64 = std::env::var("WORKSPACE_MAX_SIZE_MB")
                            .ok()
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(500);
                        if size_mb >= max_mb {
                            warn!(
                                "Workspace quota exceeded before tool execution: session={} {}MB >= {}MB",
                                sid, size_mb, max_mb
                            );
                            return Err(Status::resource_exhausted(format!(
                                "Session workspace quota exceeded: {}MB >= {}MB limit",
                                size_mb, max_mb
                            )));
                        }
                    }
                }
            }

            if let Some(tc_list) = context.fields.get("tool_calls") {
                if let Some(prost_types::value::Kind::ListValue(list)) = &tc_list.kind {
                    info!("Detected tool_calls list; executing (parallelism may apply)");
                    let key = req
                        .metadata
                        .as_ref()
                        .map(|m| m.user_id.clone())
                        .unwrap_or_else(|| "anonymous".to_string());
                    let est = req.query.len().saturating_div(4);
                    let enforcer = self.enforcer.clone();
                    let list = list.clone();
                    #[cfg(feature = "wasi")]
                    let sandbox_for_calls: Option<SandboxOverride> = Some(_sandbox.clone());
                    #[cfg(not(feature = "wasi"))]
                    let sandbox_for_calls: Option<SandboxOverride> = None;

                    let result = enforcer
                        .enforce(&key, est, || async {
                            // [SG2:rs2.status-flattened] 工具执行返回的 Status 在这里先被压成一段字符串，再交给上面的 match 用字符串相等去认原因；认不出的都落到 internal。
                            // 白名单拒绝（permission_denied）与缺 tool 字段（invalid_argument）因此到调用方都是 INTERNAL，和「Rust 自己出错」分不开。
                            // 误判点：以为越权会被 4xx 语义回绝——只有 request_timeout、rate_limit_exceeded、circuit_breaker_open、token_limit_exceeded 这四个字符串能保住类别。
                            self.execute_tool_calls(&list, &req, sandbox_for_calls)
                                .await
                                .map_err(|e| anyhow::anyhow!(e.to_string()))
                        })
                        .await;
                    return result.map_err(|e| match e.to_string().as_str() {
                        "request_timeout" => Status::deadline_exceeded("timeout"),
                        "rate_limit_exceeded" => Status::resource_exhausted("rate_limited"),
                        "circuit_breaker_open" => Status::unavailable("circuit_open"),
                        "token_limit_exceeded" => Status::resource_exhausted("token_limit"),
                        _ => Status::internal(e.to_string()),
                    });
                }
            }
            // [SG2:rs.exit-tool-params] context 里带 tool_parameters 时，Rust 直接执行指定的那一个工具，不请求模型；这条路径没有 token 用量。
            // 它是执行链上唯一按名字调工具的地方；白名单校验在 execute_direct_tool 里，且只在 available_tools 非空时生效，空列表等于放行任何名字。
            // ENFORCEMENT: Check for tool parameters and execute tools directly
            // 强制执行：检查 tool 参数并直接执行 tool

            if let Some(tool_params) = context.fields.get("tool_parameters") {
                info!(
                    "ENFORCING tool execution from orchestration parameters - bypassing LLM choice"
                );
                let key = req
                    .metadata
                    .as_ref()
                    .map(|m| m.user_id.clone())
                    .unwrap_or_else(|| "anonymous".to_string());
                let est = req.query.len().saturating_div(4);
                let enforcer = self.enforcer.clone();
                let tp = tool_params.clone();
                #[cfg(feature = "wasi")]
                let sandbox_for_tool: Option<SandboxOverride> = Some(_sandbox.clone());
                #[cfg(not(feature = "wasi"))]
                let sandbox_for_tool: Option<SandboxOverride> = None;

                let result = enforcer
                    .enforce(&key, est, || async {
                        self.execute_direct_tool(&tp, &req, sandbox_for_tool)
                            .await
                            .map_err(|e| anyhow::anyhow!(e.to_string()))
                    })
                    .await;
                return result.map_err(|e| match e.to_string().as_str() {
                    "request_timeout" => Status::deadline_exceeded("timeout"),
                    "rate_limit_exceeded" => Status::resource_exhausted("rate_limited"),
                    "circuit_breaker_open" => Status::unavailable("circuit_open"),
                    "token_limit_exceeded" => Status::resource_exhausted("token_limit"),
                    _ => Status::internal(e.to_string()),
                });
            }
        }

        // Check if we have suggested tools from decomposition
        // 检查分解阶段是否给出了建议 tool
        // [SG2:rs.simple-tools-collapse] 这里把「有没有建议工具」压成一个布尔：空列表与「没指定」从此不可区分。
        // 布尔为真时后面拿到的是 Some(可用列表)，为假时才是 None；把它读成「tools_option 只会是 None」会把非空列表那一支也误判成不传工具。
        // [SG2:ch.grpc-server.004] 这一个布尔把「未指定工具」和「工具为空」合并成同一件事，后面再也分不开。
        // 链路：Go 侧只要没建议工具就传空 repeated → 这里 true/false 直接由长度决定 → tools_option 变 None → query_agent 用 unwrap_or_default 变空 Vec。
        // 后果：JSON 里永远出现 allowed_tools 字段，Python 收到的是显式空列表而不是「未指定」，role preset 分支永远走不到。
        let has_suggested_tools = !req.available_tools.is_empty();

        // Simple/Standard mode -> Use tool-enabled LLM if tools suggested, otherwise direct LLM
        // Simple/Standard 模式：若有建议 tool 则走带 tool 的 LLM，否则直接调用 LLM
        match req.mode() {
            proto::common::ExecutionMode::Simple | proto::common::ExecutionMode::Standard => {
                if has_suggested_tools {
                    info!("Tool-enabled LLM query path for simple/standard with suggested tools: {:?}", req.available_tools);
                } else {
                    info!("Direct LLM query path (no tools) for simple/standard");
                }

                let llm = self.llm.clone();

                // Merge minimal context (history to summary string if present)
                // 合并最小 context（若存在历史则汇总为字符串）
                let mut ctx_json = serde_json::json!({});
                if let Some(ctx) = &req.context {
                    // pass-through Struct -> serde_json
                    // 将 Struct 原样转换为 serde_json
                    let mut map = serde_json::Map::new();
                    for (k, v) in &ctx.fields {
                        map.insert(k.clone(), prost_value_to_json(v));
                    }
                    ctx_json = serde_json::Value::Object(map);
                }

                if let Some(session_ctx) = &req.session_context {
                    if !session_ctx.history.is_empty() {
                        let hist = session_ctx
                            .history
                            .iter()
                            .map(|s| serde_json::Value::String(s.clone()))
                            .collect::<Vec<serde_json::Value>>();
                        if let Some(obj) = ctx_json.as_object_mut() {
                            obj.insert("history".to_string(), serde_json::Value::Array(hist));
                        }
                    }
                }

                let mode_str = match req.mode() {
                    proto::common::ExecutionMode::Simple => "simple",
                    proto::common::ExecutionMode::Standard => "standard",
                    proto::common::ExecutionMode::Complex => "complex",
                    _ => "standard",
                };
                let key = req
                    .metadata
                    .as_ref()
                    .map(|m| m.user_id.clone())
                    .unwrap_or_else(|| "anonymous".to_string());
                let est = req.query.len().saturating_div(4);
                let enforcer = self.enforcer.clone();
                let q = req.query.clone();
                let ctx = ctx_json.clone();

                // Pass suggested tools to LLM if available
                // 若有建议 tool 则传给 LLM
                let tools_option = if has_suggested_tools {
                    Some(req.available_tools.clone())
                } else {
                    None
                };

                let agent_result = enforcer
                    .enforce(&key, est, || async {
                        llm.query_agent(&q, "agent-core", mode_str, Some(ctx), tools_option.clone())
                            .await
                            .map_err(|e| anyhow::anyhow!(e.to_string()))
                    })
                    .await
                    .map_err(|e| match e.to_string().as_str() {
                        "request_timeout" => Status::deadline_exceeded("timeout"),
                        "rate_limit_exceeded" => Status::resource_exhausted("rate_limited"),
                        "circuit_breaker_open" => Status::unavailable("circuit_open"),
                        "token_limit_exceeded" => Status::resource_exhausted("token_limit"),
                        _ => Status::internal(e.to_string()),
                    })?;

                let (meta_tool_calls, meta_tool_results) =
                    tool_meta_to_proto(&agent_result.metadata);
                let proto_metadata = serde_json_to_prost_struct(&agent_result.metadata);
                let usage = agent_result.usage;
                let result = agent_result.response;

                // Save values for logging before move
                // 在 move 之前保存用于日志的值
                let log_provider = usage.provider.clone();
                let log_model = usage.model.clone();
                let log_tokens = usage.total_tokens;

                let response = ExecuteTaskResponse {
                    task_id: req
                        .metadata
                        .as_ref()
                        .map(|m| m.task_id.clone())
                        .unwrap_or_default(),
                    status: proto::common::StatusCode::Ok.into(),
                    result,
                    tool_calls: meta_tool_calls,
                    tool_results: meta_tool_results,
                    metrics: Some(proto::common::ExecutionMetrics {
                        latency_ms: 100,
                        token_usage: Some(proto::common::TokenUsage {
                            prompt_tokens: usage.prompt_tokens as i32,
                            completion_tokens: usage.completion_tokens as i32,
                            total_tokens: usage.total_tokens as i32,
                            cost_usd: usage.cost_usd,
                            model: usage.model,
                            provider: usage.provider,
                            tier: match req.mode() {
                                proto::common::ExecutionMode::Simple => {
                                    proto::common::ModelTier::Small.into()
                                }
                                proto::common::ExecutionMode::Complex => {
                                    proto::common::ModelTier::Large.into()
                                }
                                _ => proto::common::ModelTier::Medium.into(),
                            },
                        }),
                        cache_hit: false,
                        cache_score: 0.0,
                        agents_used: 1,
                        mode: req.mode,
                    }),
                    error_message: String::new(),
                    final_state: proto::agent::AgentState::Completed.into(),
                    metadata: proto_metadata,
                };

                tracing::info!(
                    "ExecuteTaskResponse (LLM): provider={}, model={}, tokens={} (suggested-tools path)",
                    log_provider,
                    log_model,
                    log_tokens
                );
                return Ok(Response::new(response));
            }
            _ => {}
        }

        // Complex or unspecified -> LLM path with enforcement and optional context
        // Complex 或未指定模式：走带执行约束和可选 context 的 LLM 路径
        if has_suggested_tools {
            info!(
                "Tool-enabled LLM query path for complex with suggested tools: {:?}",
                req.available_tools
            );
        } else {
            info!("Direct LLM query path (no tools) for complex");
        }

        let llm = self.llm.clone();
        let key = req
            .metadata
            .as_ref()
            .map(|m| m.user_id.clone())
            .unwrap_or_else(|| "anonymous".to_string());
        let est = req.query.len().saturating_div(4);
        let enforcer = self.enforcer.clone();
        let mode_str = match req.mode() {
            proto::common::ExecutionMode::Complex => "complex",
            proto::common::ExecutionMode::Simple => "simple",
            _ => "standard",
        };
        // [SG2:rs.complex-history-only] Complex 分支只从 session 历史建 context，没有像 Simple/Standard 那样遍历 req.context。
        // 同一个请求改一下 mode，role、system_prompt、allowed_tools 这些键就到不了 Python；这是代码写出来的形状，不是运行期偶发。
        // Build minimal context from session history
        // 由 session 历史构建最小 context

        let mut ctx_json = serde_json::json!({});
        if let Some(session_ctx) = &req.session_context {
            if !session_ctx.history.is_empty() {
                let hist = session_ctx
                    .history
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect::<Vec<serde_json::Value>>();
                if let Some(obj) = ctx_json.as_object_mut() {
                    obj.insert("history".to_string(), serde_json::Value::Array(hist));
                }
            }
        }
        let q = req.query.clone();

        // Pass suggested tools to LLM for complex mode as well
        // complex 模式同样将建议 tool 传给 LLM
        let tools_option = if has_suggested_tools {
            Some(req.available_tools.clone())
        } else {
            None
        };

        let agent_result = enforcer
            .enforce(&key, est, || async {
                llm.query_agent(
                    &q,
                    "agent-core",
                    mode_str,
                    Some(ctx_json),
                    tools_option.clone(),
                )
                .await
                .map_err(|e| anyhow::anyhow!(e.to_string()))
            })
            .await
            .map_err(|e| match e.to_string().as_str() {
                "request_timeout" => Status::deadline_exceeded("timeout"),
                "rate_limit_exceeded" => Status::resource_exhausted("rate_limited"),
                "circuit_breaker_open" => Status::unavailable("circuit_open"),
                "token_limit_exceeded" => Status::resource_exhausted("token_limit"),
                _ => Status::internal(e.to_string()),
            })?;

        let (meta_tool_calls, meta_tool_results) = tool_meta_to_proto(&agent_result.metadata);
        let proto_metadata = serde_json_to_prost_struct(&agent_result.metadata);
        let usage = agent_result.usage;
        let result = agent_result.response;

        // Save values for logging before move
        // 在 move 之前保存用于日志的值
        let log_provider = usage.provider.clone();
        let log_model = usage.model.clone();
        let log_tokens = usage.total_tokens;

        let response = ExecuteTaskResponse {
            task_id: req
                .metadata
                .as_ref()
                .map(|m| m.task_id.clone())
                .unwrap_or_default(),
            status: proto::common::StatusCode::Ok.into(),
            result,
            tool_calls: meta_tool_calls,
            tool_results: meta_tool_results,
            metrics: Some(proto::common::ExecutionMetrics {
                latency_ms: 100,
                token_usage: Some(proto::common::TokenUsage {
                    prompt_tokens: usage.prompt_tokens as i32,
                    completion_tokens: usage.completion_tokens as i32,
                    total_tokens: usage.total_tokens as i32,
                    cost_usd: usage.cost_usd,
                    model: usage.model,
                    provider: usage.provider,
                    tier: match req.mode() {
                        proto::common::ExecutionMode::Simple => {
                            proto::common::ModelTier::Small.into()
                        }
                        proto::common::ExecutionMode::Complex => {
                            proto::common::ModelTier::Large.into()
                        }
                        _ => proto::common::ModelTier::Medium.into(),
                    },
                }),
                cache_hit: false,
                cache_score: 0.0,
                agents_used: 1,
                mode: req.mode,
            }),
            error_message: String::new(),
            final_state: proto::agent::AgentState::Completed.into(),
            metadata: proto_metadata,
        };

        tracing::info!(
            "ExecuteTaskResponse (LLM final): provider={}, model={}, tokens={}",
            log_provider,
            log_model,
            log_tokens
        );
        Ok(Response::new(response))
    }

    async fn stream_execute_task(
        &self,
        request: Request<ExecuteTaskRequest>,
    ) -> Result<Response<Self::StreamExecuteTaskStream>, Status> {
        let req = request.into_inner();
        info!("Stream executing task: {}", req.query);

        let (tx, rx) = mpsc::channel(128);

        let task_id = req
            .metadata
            .as_ref()
            .map(|m| m.task_id.clone())
            .unwrap_or_else(|| "stream-task".to_string());
        let llm = self.llm.clone();

        // Build minimal JSON context (including session history)
        // 构建最小 JSON context（包含 session 历史）
        let mut ctx_json = serde_json::json!({});
        if let Some(ctx) = &req.context {
            let mut map = serde_json::Map::new();
            for (k, v) in &ctx.fields {
                map.insert(k.clone(), prost_value_to_json(v));
            }
            ctx_json = serde_json::Value::Object(map);
        }
        if let Some(session_ctx) = &req.session_context {
            if !session_ctx.history.is_empty() {
                let hist = session_ctx
                    .history
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect::<Vec<serde_json::Value>>();
                if let Some(obj) = ctx_json.as_object_mut() {
                    obj.insert("history".to_string(), serde_json::Value::Array(hist));
                }
            }
        }

        let mode_str = match req.mode() {
            proto::common::ExecutionMode::Simple => "simple",
            proto::common::ExecutionMode::Complex => "complex",
            _ => "standard",
        };

        // Extract stream timeout from request config; fall back to default
        // 从 request 配置读取 stream timeout，缺省时用默认值
        let stream_timeout_secs = req
            .config
            .as_ref()
            .and_then(|cfg| {
                if cfg.timeout_seconds > 0 {
                    Some(cfg.timeout_seconds as u64)
                } else {
                    None
                }
            })
            .unwrap_or(DEFAULT_STREAM_TIMEOUT_SECS);

        tokio::spawn(async move {
            let _ = tx
                .send(Ok(TaskUpdate {
                    task_id: task_id.clone(),
                    state: proto::agent::AgentState::Planning.into(),
                    message: "Starting task execution".to_string(),
                    tool_call: None,
                    tool_result: None,
                    progress: 0.0,
                    delta: String::new(),
                }))
                .await;

            let tools_option = if req.available_tools.is_empty() {
                None
            } else {
                Some(req.available_tools.clone())
            };

            // [SG2:rs.stream-direct-llm] 这条路径没有 enforcer，也没有 tool_calls/tool_parameters 分支，请求直接进 stream_query_agent。
            // 它和一元调的是同一族方法、同一个 /agent/query 地址，区别只在请求体的 stream 为 true、响应按行读。
            match llm
                .stream_query_agent(
                    &req.query,
                    "agent-core",
                    mode_str,
                    Some(ctx_json),
                    tools_option,
                )
                .await
            {
                Ok(mut stream) => {
                    let mut buffer = String::new();
                    // Wrap stream consumption in timeout to prevent hanging
                    // 为 stream 消费加上 timeout，防止长时间无响应
                    let stream_result = tokio::time::timeout(
                        std::time::Duration::from_secs(stream_timeout_secs),
                        async {
                            while let Some(item) = stream.next().await {
                                match item {
                                    Ok(chunk) => {
                                        if let Some(d) = chunk.delta.clone() {
                                            // Check buffer size limit before appending
                                            // 追加前检查缓冲区大小上限
                                            if buffer.len() + d.len() > MAX_STREAM_BUFFER_SIZE {
                                                return Err(Status::resource_exhausted(
                                                    format!("Response exceeds maximum size of {} bytes", MAX_STREAM_BUFFER_SIZE)
                                                ));
                                            }
                                            buffer.push_str(&d);
                                            let _ = tx
                                                .send(Ok(TaskUpdate {
                                                    task_id: task_id.clone(),
                                                    state: proto::agent::AgentState::Executing.into(),
                                                    message: String::new(),
                                                    tool_call: None,
                                                    tool_result: None,
                                                    progress: 0.0,
                                                    delta: d,
                                                }))
                                                .await;
                                        }

                                if let Some(final_msg) = chunk.final_message {
                                    let final_text = if final_msg.response.is_empty() {
                                        buffer.clone()
                                    } else {
                                        final_msg.response
                                    };
                                    // Attach usage metadata when available so downstream can track budgets
                                    // 有 usage metadata 时附带返回，便于下游跟踪 budget
                                    let usage_result = {
                                        let has_usage = final_msg.total_tokens.is_some()
                                            || final_msg.input_tokens.is_some()
                                            || final_msg.output_tokens.is_some()
                                            || final_msg.cost_usd.is_some()
                                            || final_msg.model_used.is_some()
                                            || final_msg.provider.is_some();
                                        if has_usage {
                                            // Validate token values are within reasonable bounds
                                            // 校验 token 值处于合理范围内
                                            let validate_tokens = |val: Option<u32>| -> Option<u32> {
                                                val.filter(|&t| t > 0 && t < 10_000_000)
                                            };
                                            let validate_cost = |val: Option<f64>| -> Option<f64> {
                                                val.filter(|&c| c >= 0.0 && c < 10000.0)
                                            };

                                            let usage_json = serde_json::json!({
                                                "total_tokens": validate_tokens(final_msg.total_tokens),
                                                "input_tokens": validate_tokens(final_msg.input_tokens),
                                                "output_tokens": validate_tokens(final_msg.output_tokens),
                                                "cost_usd": validate_cost(final_msg.cost_usd),
                                                "model": final_msg.model_used.clone().unwrap_or_default(),
                                                "provider": final_msg.provider.clone().unwrap_or_default(),
                                            });
                                            Some(proto::common::ToolResult {
                                                tool_id: "usage_metrics".to_string(),
                                                output: Some(crate::grpc_server::prost_value_to_json_to_prost(
                                                    &usage_json,
                                                )),
                                                status: proto::common::StatusCode::Ok.into(),
                                                error_message: String::new(),
                                                execution_time_ms: 0,
                                            })
                                        } else {
                                            None
                                        }
                                    };
                                    let _ = tx
                                        .send(Ok(TaskUpdate {
                                            task_id: task_id.clone(),
                                            state: proto::agent::AgentState::Completed.into(),
                                            message: final_text,
                                            tool_call: None,
                                            tool_result: usage_result,
                                            progress: 1.0,
                                            delta: String::new(),
                                        }))
                                        .await;
                                    return Ok(());
                                }
                            }
                            Err(e) => {
                                let _ = tx.send(Err(Status::internal(e.to_string()))).await;
                                break;
                            }
                        }
                    }

                    // If stream ends without an explicit final chunk, emit completion with buffered text
                    // 若 stream 结束时没有显式 final 分片，则用已缓冲文本发送完成 event
                    // [SG2:rs.stream-disconnect-ignored] 这条 Completed 用的是 let _ = tx.send(...)：客户端提前断开时 rx 已被丢掉，send 立刻返回 Err，这段带 buffer 的完成 event 一个字都没送出去，服务端也不吭声。
                    // 丢掉之后闭包照常返回 Ok(())，外层 match 落进「正常完成」那一支；调用方那边只看到流被关闭，分不出是收全了还是半句都没收到。
                    // 这个 spawn 里每一处 tx.send 都写成 let _（模型流报错、超时、外层错误同此）：断连造成的发送失败在任何路径上都不留日志，只能从连接侧看出来。
                    let _ = tx
                        .send(Ok(TaskUpdate {
                            task_id: task_id.clone(),
                            state: proto::agent::AgentState::Completed.into(),
                            message: buffer,
                            tool_call: None,
                            tool_result: None,
                            progress: 1.0,
                            delta: String::new(),
                        }))
                        .await;
                    Ok(())
                        },
                    )
                    .await;

                    // Handle timeout result
                    // 处理 timeout 结果
                    match stream_result {
                        Ok(Ok(())) => {
                            // Stream completed successfully
                            // stream 正常完成
                        }
                        Ok(Err(e)) => {
                            let _ = tx.send(Err(e)).await;
                        }
                        Err(_) => {
                            let _ = tx
                                .send(Err(Status::deadline_exceeded(format!(
                                    "Stream timeout after {} seconds",
                                    stream_timeout_secs
                                ))))
                                .await;
                        }
                    }
                }
                Err(e) => {
                    let _ = tx.send(Err(Status::internal(e.to_string()))).await;
                }
            }
        });

        Ok(Response::new(
            tokio_stream::wrappers::ReceiverStream::new(rx) as Self::StreamExecuteTaskStream,
        ))
    }

    type StreamExecuteTaskStream =
        tokio_stream::wrappers::ReceiverStream<Result<TaskUpdate, Status>>;

    async fn get_capabilities(
        &self,
        _request: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<GetCapabilitiesResponse>, Status> {
        debug!("Getting agent capabilities");

        let response = GetCapabilitiesResponse {
            supported_tools: {
                let mut tools = vec![
                    "web_search".to_string(),
                    "database_query".to_string(),
                ];
                // C1: Only advertise code execution tools if an executor backend is available
                // C1：仅在存在执行器后端时才对外声明代码执行 tool
                let wasm_path = std::env::var("PYTHON_WASI_WASM_PATH")
                    .unwrap_or_else(|_| "/opt/wasm-interpreters/python-3.11.4.wasm".to_string());
                let firecracker_mode = std::env::var("PYTHON_EXECUTOR_MODE")
                    .map(|v| v.to_lowercase())
                    .unwrap_or_default();
                if std::path::Path::new(&wasm_path).exists() || firecracker_mode == "firecracker" {
                    tools.push("code_executor".to_string());
                    tools.push("firecracker_executor".to_string());
                }
                tools
            },
            supported_modes: vec![
                proto::common::ExecutionMode::Simple.into(),
                proto::common::ExecutionMode::Standard.into(),
                proto::common::ExecutionMode::Complex.into(),
            ],
            max_memory_mb: 512,
            max_concurrent_tasks: 10,
            version: env!("CARGO_PKG_VERSION").to_string(),
        };

        Ok(Response::new(response))
    }

    async fn health_check(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        debug!("Health check requested");

        let (current_memory, max_memory) = self.memory_pool.get_usage_stats().await;
        let memory_usage_percent = (current_memory as f64 / max_memory as f64) * 100.0;

        let response = HealthCheckResponse {
            healthy: true,
            message: "Agent core is healthy".to_string(),
            uptime_seconds: self.start_time.elapsed().as_secs() as i64,
            active_tasks: 0, // Would track this in production
            memory_usage_percent,
        };

        Ok(Response::new(response))
    }

    async fn discover_tools(
        &self,
        _request: Request<DiscoverToolsRequest>,
    ) -> Result<Response<DiscoverToolsResponse>, Status> {
        debug!("Tool discovery requested");

        // [SG2:rs.registry-not-wired] 服务的工具发现是桩：这里永远返回空数组，get_tool_capability 也永远返回 None。
        // ToolRegistry 在 src 里没有一处 new()，只有测试构造它；它既不给这个接口供数据，也不参与运行路径。
        let response = DiscoverToolsResponse {
            tools: vec![], // Stub implementation
        };

        Ok(Response::new(response))
    }

    async fn get_tool_capability(
        &self,
        _request: Request<GetToolCapabilityRequest>,
    ) -> Result<Response<GetToolCapabilityResponse>, Status> {
        debug!("Tool capability requested");

        let response = GetToolCapabilityResponse {
            tool: None, // Stub implementation
        };

        Ok(Response::new(response))
    }
}

// Helper: convert prost_types::Value to serde_json::Value for passing context to Python
// 辅助函数：将 prost_types::Value 转为 serde_json::Value，便于把 context 传给 Python
fn tool_meta_to_proto(
    meta: &Option<serde_json::Value>,
) -> (Vec<proto::common::ToolCall>, Vec<proto::common::ToolResult>) {
    if let Some(meta_val) = meta {
        if let Some(exec_list) = meta_val.get("tool_executions").and_then(|v| v.as_array()) {
            let mut calls = Vec::new();
            let mut results = Vec::new();
            for exec in exec_list {
                let tool_name = exec
                    .get("tool")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if tool_name.is_empty() {
                    continue;
                }
                let output_val = exec
                    .get("output")
                    .map(crate::grpc_server::prost_value_to_json_to_prost);
                let status = if exec
                    .get("success")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
                {
                    proto::common::StatusCode::Ok.into()
                } else {
                    proto::common::StatusCode::Error.into()
                };
                let err_msg = exec
                    .get("error")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let duration_ms = exec
                    .get("duration_ms")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);

                calls.push(proto::common::ToolCall {
                    name: tool_name.clone(),
                    parameters: None,
                    tool_id: tool_name.clone(),
                });
                results.push(proto::common::ToolResult {
                    tool_id: tool_name,
                    output: output_val,
                    status,
                    error_message: err_msg,
                    execution_time_ms: duration_ms,
                });
            }
            return (calls, results);
        }
    }
    (Vec::new(), Vec::new())
}

pub fn prost_value_to_json(v: &prost_types::Value) -> serde_json::Value {
    use prost_types::value::Kind::*;
    match v.kind.as_ref() {
        Some(NullValue(_)) => serde_json::Value::Null,
        Some(BoolValue(b)) => serde_json::Value::Bool(*b),
        Some(NumberValue(n)) => serde_json::json!(*n),
        Some(StringValue(s)) => serde_json::Value::String(s.clone()),
        Some(ListValue(lv)) => {
            serde_json::Value::Array(lv.values.iter().map(prost_value_to_json).collect())
        }
        Some(StructValue(st)) => {
            let mut map = serde_json::Map::new();
            for (k, v) in &st.fields {
                map.insert(k.clone(), prost_value_to_json(v));
            }
            serde_json::Value::Object(map)
        }
        None => serde_json::Value::Null,
    }
}

// Helper: convert serde_json::Value back to prost_types::Value
// 辅助函数：将 serde_json::Value 转回 prost_types::Value
fn prost_value_to_json_to_prost(v: &serde_json::Value) -> prost_types::Value {
    use prost_types::value::Kind;
    match v {
        serde_json::Value::Null => prost_types::Value {
            kind: Some(Kind::NullValue(0)),
        },
        serde_json::Value::Bool(b) => prost_types::Value {
            kind: Some(Kind::BoolValue(*b)),
        },
        serde_json::Value::Number(n) => prost_types::Value {
            kind: Some(Kind::NumberValue(n.as_f64().unwrap_or(0.0))),
        },
        serde_json::Value::String(s) => prost_types::Value {
            kind: Some(Kind::StringValue(s.clone())),
        },
        serde_json::Value::Array(arr) => prost_types::Value {
            kind: Some(Kind::ListValue(prost_types::ListValue {
                values: arr.iter().map(prost_value_to_json_to_prost).collect(),
            })),
        },
        serde_json::Value::Object(map) => prost_types::Value {
            kind: Some(Kind::StructValue(prost_types::Struct {
                fields: map
                    .iter()
                    .map(|(k, v)| (k.clone(), prost_value_to_json_to_prost(v)))
                    .collect(),
            })),
        },
    }
}

/// Convert `Option<serde_json::Value>` (expected Object) to `Option<prost_types::Struct>`.
/// 将 `Option<serde_json::Value>`（预期为 Object）转换为 `Option<prost_types::Struct>`。
/// Used to forward agent metadata (including tool_cost_entries) through gRPC responses.
/// 用于通过 gRPC response 透传 agent metadata（包括 tool_cost_entries）。
fn serde_json_to_prost_struct(meta: &Option<serde_json::Value>) -> Option<prost_types::Struct> {
    match meta {
        Some(serde_json::Value::Object(map)) => Some(prost_types::Struct {
            fields: map
                .iter()
                .map(|(k, v)| (k.clone(), prost_value_to_json_to_prost(v)))
                .collect(),
        }),
        Some(other) => {
            tracing::debug!(
                "serde_json_to_prost_struct: metadata is not an object (type={:?}), skipping",
                other
            );
            None
        }
        None => None,
    }
}

// Helper: produce a simple, user-facing string from a serde_json::Value.
// 辅助函数：从 serde_json::Value 生成简洁的面向用户字符串。
// - If it's a primitive (string/number/bool), stringify it directly
// - 基础类型（string/number/bool）直接转字符串
// - If it's an object with a "result" field, surface that field (recursively)
// - 含 "result" 字段的对象则递归返回该字段
// - If null/array/other objects, fall back to compact JSON string or empty
// - null/数组/其他对象则回退为紧凑 JSON 字符串或空串
fn extract_simple_text_from_json(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => String::new(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Array(_) => v.to_string(),
        serde_json::Value::Object(map) => {
            if let Some(inner) = map.get("result") {
                return extract_simple_text_from_json(inner);
            }
            v.to_string()
        }
    }
}

// Helper: same as above, but starting from prost_types::Value
// 辅助函数：同上，但入参为 prost_types::Value
fn extract_simple_text_from_prost(v: &prost_types::Value) -> String {
    let json = prost_value_to_json(v);
    extract_simple_text_from_json(&json)
}
