use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use tracing::{info, instrument};

/// Tool capability metadata
/// tool 能力 metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCapability {
    pub id: String,
    pub name: String,
    pub description: String,
    pub category: String,
    pub input_schema: serde_json::Value,
    pub output_schema: serde_json::Value,
    pub required_permissions: Vec<String>,
    pub estimated_duration_ms: u64,
    pub is_dangerous: bool,
    pub version: String,
    pub author: String,
    pub tags: Vec<String>,
    pub examples: Vec<ToolExample>,
    pub rate_limit: Option<RateLimit>,
    pub cache_ttl_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolExample {
    pub description: String,
    pub input: serde_json::Value,
    pub output: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimit {
    pub requests_per_minute: u32,
    pub requests_per_hour: u32,
}

/// Tool discovery request
/// tool 发现 request
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDiscoveryRequest {
    pub query: Option<String>,
    pub categories: Option<Vec<String>>,
    pub tags: Option<Vec<String>>,
    pub exclude_dangerous: Option<bool>,
    pub max_results: Option<usize>,
}

/// Tool discovery response
/// tool 发现 response
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDiscoveryResponse {
    pub tools: Vec<ToolCapability>,
}

/// Tool registry for capability management
/// 用于能力管理的 tool 注册表
pub struct ToolRegistry {
    tools: Arc<RwLock<HashMap<String, ToolCapability>>>,
}

/*
[CH32][导读] 工具能力清单，三百多行里两百行是字面量定义，真正的逻辑只有「按条件筛出几个」。
 1. 必看主干：discover_tools 的过滤条件、register_tool 的写入、以及每个能力上声明的权限与危险标记。
 2. 可直接跳过：init_default_tools 里那几个工具的 schema 字面量，看一两个知道格式即可。
 3. 上游是 agent-core 启动时的初始化，下游是工具发现接口；它不执行任何工具，也不参与调用时的放行判断。
 4. 一句话定位：这是工具的名片盒，不是工具的门禁。
*/
impl ToolRegistry {
    pub fn new() -> Self {
        let mut registry = Self {
            tools: Arc::new(RwLock::new(HashMap::new())),
        };

        // Initialize with default tools
        // 初始化默认 tool
        registry.init_default_tools();
        registry
    }

    /*
    	[CH32][跳过] 此处到 impl 结束前是几个工具的能力字面量：名字、描述、输入输出 schema、示例、限流。
    	 1. 两百行左右全是常量，没有分支也没有副作用，看头两个知道字段含义就够。
    	 2. 唯一值得记的是「危险」这个标记只挂在能执行代码或访问文件系统的工具上，其余一律为假。
    */
    fn init_default_tools(&mut self) {
        // Calculator tool
        // calculator tool
        let calculator = ToolCapability {
            id: "calculator".to_string(),
            name: "Calculator".to_string(),
            description: "Perform mathematical calculations".to_string(),
            category: "calculation".to_string(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "expression": {
                        "type": "string",
                        "description": "Mathematical expression to evaluate"
                    }
                },
                "required": ["expression"]
            }),
            output_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "result": {
                        "type": "number"
                    }
                }
            }),
            required_permissions: vec![],
            estimated_duration_ms: 100,
            is_dangerous: false,
            version: "1.0.0".to_string(),
            author: "shannon-core".to_string(),
            tags: vec!["math".to_string(), "calculation".to_string()],
            examples: vec![ToolExample {
                description: "Simple addition".to_string(),
                input: serde_json::json!({"expression": "2 + 2"}),
                output: serde_json::json!({"result": 4}),
            }],
            rate_limit: None,
            cache_ttl_ms: Some(3600000), // 1 hour
        };

        // Web search tool
        // 网页搜索 tool
        let web_search = ToolCapability {
            id: "web_search".to_string(),
            name: "Web Search".to_string(),
            description: "Search the web for information".to_string(),
            category: "search".to_string(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Search query"
                    },
                    "max_results": {
                        "type": "integer",
                        "description": "Maximum number of results"
                    }
                },
                "required": ["query"]
            }),
            output_schema: serde_json::json!({
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "title": {"type": "string"},
                        "url": {"type": "string"},
                        "snippet": {"type": "string"}
                    }
                }
            }),
            required_permissions: vec!["internet".to_string()],
            estimated_duration_ms: 2000,
            is_dangerous: false,
            version: "1.0.0".to_string(),
            author: "shannon-core".to_string(),
            tags: vec![
                "search".to_string(),
                "web".to_string(),
                "internet".to_string(),
            ],
            examples: vec![],
            rate_limit: Some(RateLimit {
                requests_per_minute: 60,
                requests_per_hour: 1000,
            }),
            cache_ttl_ms: Some(600000), // 10 minutes
        };

        // Code executor tool (WASI)
        // 代码执行器 tool（WASI）
        let code_executor = ToolCapability {
            id: "code_executor".to_string(),
            name: "Code Executor".to_string(),
            description: "Execute code in a secure WASI sandbox".to_string(),
            category: "code".to_string(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "wasm_path": {
                        "type": "string",
                        "description": "Path to WASM module"
                    },
                    "wasm_base64": {
                        "type": "string",
                        "description": "Base64-encoded WASM module"
                    },
                    "stdin": {
                        "type": "string",
                        "description": "Standard input for the program"
                    }
                }
            }),
            output_schema: serde_json::json!({
                "type": "string",
                "description": "Program output"
            }),
            required_permissions: vec!["wasi".to_string(), "filesystem".to_string()],
            estimated_duration_ms: 5000,
            is_dangerous: true,
            version: "1.0.0".to_string(),
            author: "shannon-core".to_string(),
            tags: vec![
                "code".to_string(),
                "wasi".to_string(),
                "sandbox".to_string(),
            ],
            examples: vec![],
            rate_limit: Some(RateLimit {
                requests_per_minute: 10,
                requests_per_hour: 100,
            }),
            cache_ttl_ms: None,
        };

        // Firecracker executor tool (microVM)
        // Firecracker 执行器 tool（microVM）
        let firecracker_executor = ToolCapability {
            id: "firecracker_executor".to_string(),
            name: "Firecracker Executor".to_string(),
            description: "Execute Python code inside a Firecracker microVM".to_string(),
            category: "code".to_string(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "code": {
                        "type": "string",
                        "description": "Python source code to execute"
                    },
                    "session_id": {
                        "type": "string",
                        "description": "Optional session ID for workspace mapping"
                    },
                    "timeout_seconds": {
                        "type": "integer",
                        "description": "Execution timeout in seconds"
                    }
                },
                "required": ["code"]
            }),
            output_schema: serde_json::json!({
                "type": "string",
                "description": "Program stdout"
            }),
            required_permissions: vec!["firecracker".to_string(), "filesystem".to_string()],
            estimated_duration_ms: 10000,
            is_dangerous: true,
            version: "0.1.0".to_string(),
            author: "shannon-core".to_string(),
            tags: vec![
                "code".to_string(),
                "firecracker".to_string(),
                "sandbox".to_string(),
            ],
            examples: vec![],
            rate_limit: Some(RateLimit {
                requests_per_minute: 10,
                requests_per_hour: 100,
            }),
            cache_ttl_ms: None,
        };

        self.register_tool(calculator);
        self.register_tool(web_search);
        self.register_tool(code_executor);
        self.register_tool(firecracker_executor);
    }

    /// Register a new tool capability
    /// 注册新的 tool 能力
    #[instrument(skip(self, capability), fields(tool_id = %capability.id))]
    /*
    	[CH32][!防学歪] 权限字段声明得很完整，但全仓没有一处读它。
    	 1. 现状：每个工具能力上都填了 required_permissions（internet、wasi、filesystem、firecracker），注册时原样存进表里，之后没有代码取出来比对。
    	 2. 后果：这份字段目前只是文档。谁照着它以为权限已经受控，就会在一个实际没有门禁的系统上做安全假设。
    	 3. 标准做法：要么让执行入口拿这份声明去核对沙箱实际具备的能力，要么把字段删掉——留一份没人执行的权限表比没有更危险。
    	 4. 本仓真正的控制点在别处：能不能开网络、能不能写盘由创建沙箱时的白名单决定，与这份声明无关。
    */
    pub fn register_tool(&self, capability: ToolCapability) {
        let mut tools = self.tools.write().unwrap();
        info!(
            "Registering tool: {} ({})",
            capability.id, capability.category
        );
        tools.insert(capability.id.clone(), capability);
    }

    /// Get a specific tool capability
    /// 获取指定 tool 的能力信息
    pub fn get_tool(&self, tool_id: &str) -> Option<ToolCapability> {
        let tools = self.tools.read().unwrap();
        tools.get(tool_id).cloned()
    }

    /// List all available tools
    /// 列出所有可用 tool
    pub fn list_all_tools(&self) -> Vec<ToolCapability> {
        let tools = self.tools.read().unwrap();
        tools.values().cloned().collect()
    }

    /// Discover tools based on query and filters
    /// 按查询和过滤条件发现 tool
    #[instrument(skip(self, request))]
    /*
    	[CH32][★核心] 准入在这一层只有一个判据：要不要把危险工具剔掉。
    	 1. 职责：按请求里的过滤条件从内存表筛出一批能力描述返回，唯一的硬条件是那个布尔开关，命中就把危险工具整条剔除。
    	 2. 收益：候选池与执行彻底分开——被筛掉的工具模型根本看不到，也就不会去调，比「调的时候再拒绝」省一轮往返。
    	 3. 状态：整张表在 agent-core 进程内存里，启动时由默认定义填好；进程重启就重建，运行期动态注册的条目全部丢失。
    	 4. 代价：候选池只是建议，模型若从别处知道了工具名仍然能直接调——真正的边界在执行入口，不在这里。
    */
    pub fn discover_tools(&self, request: ToolDiscoveryRequest) -> Vec<ToolCapability> {
        let tools = self.tools.read().unwrap();
        let mut matching_tools = Vec::new();

        for tool in tools.values() {
            // Apply filters
            // 应用过滤条件
            if let Some(exclude_dangerous) = request.exclude_dangerous {
                if exclude_dangerous && tool.is_dangerous {
                    continue;
                }
            }

            if let Some(categories) = &request.categories {
                if !categories.contains(&tool.category) {
                    continue;
                }
            }

            if let Some(tags) = &request.tags {
                let has_tag = tags.iter().any(|t| tool.tags.contains(t));
                if !has_tag {
                    continue;
                }
            }

            // Calculate relevance score
            // 计算相关度评分
            let mut matches = false;

            if let Some(query) = &request.query {
                let query_lower = query.to_lowercase();

                if tool.name.to_lowercase().contains(&query_lower)
                    || tool.description.to_lowercase().contains(&query_lower)
                    || tool.category.to_lowercase().contains(&query_lower)
                    || tool
                        .tags
                        .iter()
                        .any(|t| t.to_lowercase().contains(&query_lower))
                {
                    matches = true;
                }
            } else {
                matches = true; // No query means match all
            }

            if matches {
                matching_tools.push(tool.clone());
            }
        }

        // Apply max_results limit if specified
        // 若指定则限制最大结果数
        if let Some(max) = request.max_results {
            matching_tools.truncate(max);
        }

        matching_tools
    }

    /// Get statistics about registered tools
    /// 获取已注册 tool 的统计信息
    pub fn get_stats(&self) -> HashMap<String, usize> {
        let tools = self.tools.read().unwrap();
        let mut stats = HashMap::new();

        stats.insert("total".to_string(), tools.len());

        // Count by category
        // 按类别统计
        let mut category_counts: HashMap<String, usize> = HashMap::new();
        for tool in tools.values() {
            *category_counts.entry(tool.category.clone()).or_insert(0) += 1;
        }

        for (category, count) in category_counts {
            stats.insert(format!("category_{}", category), count);
        }

        stats
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}
