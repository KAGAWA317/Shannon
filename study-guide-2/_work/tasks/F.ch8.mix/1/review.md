
## rust/agent-core/src/grpc_server.rs  (15 blocks)  SG2 marks: 59:rs2.stream-1mb-cap, 569:rs2.tool-parallelism-shadow, 1247:rs.exit-order, 1310:rs2.status-flattened, 1327:rs.exit-tool-params, 1373:rs.simple-tools-collapse, 1549:rs.complex-history-only, 1734:rs.stream-direct-llm

### B01 L1-7 ['[CH03]'] standalone=True
    1| /*
    2| [CH03][导读] 工具名的最后一道机械闸门在 Rust：它只比对字符串，不理解工具语义。
    3|  1. 角色：agent-core 的 gRPC 服务。收到可用工具列表与待执行的 tool_calls 后，在 spawn 之前逐个比对名字，越界直接拒绝。
    4|  2. 前置：知道 Go 传来的可用工具是字符串数组；知道 proto 里 tool_calls 是 Struct 列表。
    5|  3. 读完应能回答：全链路哪一层真正会因为工具名不在白名单而失败？空列表意味着什么？
    6|  4. 去向：本章读到这里闭环；再往下是网关的直连执行旁路，属于绕过这道闸门的反例。
    7| */
    8| use tokio::sync::mpsc;
    9| use tokio_stream::StreamExt;
   10| use tonic::{Request, Response, Status};
   11| use tracing::{debug, error, info, warn};
   12| 
   13| // FSM removed; Rust acts as an enforcement gateway
   14| // FSM 已移除；Rust 侧仅作为执行约束网关
   15| use crate::enforcement::RequestEnforcer;
   16| use crate::llm_client::LLMClient;

### B02 L98-104 ['[CH02]'] standalone=True
   98| /*
   99| [CH02][导读] Rust 这一层在 ReAct 里只做一件事：把 Go 的这一轮请求翻译成一次受控的模型调用，再把结果原样传回。
  100|  1. 角色：反序列化 ExecuteTaskRequest、把 tools_option 交给 llm_client、把响应连同 tool_executions 与 token 用量翻回 proto。
  101|  2. 必看：execute_task（循环的一次边界）、has_suggested_tools 与 tools_option（三态坍缩发生处）、available_tools 校验（空列表即全放行）、cfg 覆盖（只认 timeout 与 memory）。
  102|  3. 可跳过：metrics 与 TokenUsage 拼装、prost_to_json_recursive 结构转换、沙箱预热逻辑。
  103|  4. 上下游：上游是 Go 的 ExecuteAgent；下游是 llm_client 的 POST /agent/query，也就是 Python 内层工具循环的入口。
  104| */
  105| impl AgentServiceImpl {
  106|     pub fn new() -> anyhow::Result<Self> {
  107|         // Get sweep interval from environment or use default of 10 seconds
  108|         // 从环境变量读取清理间隔，默认 10 秒
  109|         let sweep_interval_ms = std::env::var("MEMORY_SWEEP_INTERVAL_MS")
  110|             .unwrap_or_else(|_| "10000".to_string())
  111|             .parse()
  112|             .unwrap_or(10000);
  113| 

### B03 L192-198 ['[CH01]'] standalone=True
  192|                 /*
  193|                 	[CH01][!坑点] 这是全链路唯一真正的越权拦截，但它只在白名单非空时生效。
  194|                 	 1. 触发条件：available_tools 为空（未指定工具）时该判断整体跳过，任何工具名都能通过这一关。
  195|                 	 2. 静默后果：是否真能执行退回到 Python 侧注册表与 schema 校验；中间这层「看着像权限控制」的代码在空列表场景下是装饰。
  196|                 	 3. 业界做法：授权判断应与「有没有配置白名单」解耦——默认拒绝、显式放行（deny by default），而不是空集合等于全开。
  197|                 	 4. 规避：把空集合显式解释为「无权限」并在 Go 侧就写清楚；同时给该分支加指标，避免长期无人发现它从未拦截过。
  198|                 */
  199|                 /*
  200|                 	[CH03][★核心] 这是唯一会因为工具名越权而返回错误的地方，但它 fail-open。
  201|                 	 1. 责任边界：只校验名字是否在请求的可用列表里，不校验参数、不校验调用次数、不看循环第几轮；参数合法性留给 Python。
  202|                 	 2. 关键条件：前置的取反判断意味着空列表等于不限制，而不是全部禁止；Go 侧集合为空时，任何幻觉出来的工具名都能畅通无阻地进到执行层。
  203|                 	 3. 字段变形：tool_parameters 里缺 tool 字段直接判非法，而可用列表为空时又取第一个候选名兜底——同一个请求里两套不同的缺省策略。
  204|                 	 4. 落点：校验发生在并行 fan-out 的预解析阶段，因此是启动前拒绝，不会出现执行一半才报越权。
  205|                 */
  206|                 if !req.available_tools.is_empty() && !req.available_tools.contains(&tool_name) {
  207|                     return Err(Status::permission_denied(format!(

### B04 L199-205 ['[CH03]'] standalone=True
  199|                 /*
  200|                 	[CH03][★核心] 这是唯一会因为工具名越权而返回错误的地方，但它 fail-open。
  201|                 	 1. 责任边界：只校验名字是否在请求的可用列表里，不校验参数、不校验调用次数、不看循环第几轮；参数合法性留给 Python。
  202|                 	 2. 关键条件：前置的取反判断意味着空列表等于不限制，而不是全部禁止；Go 侧集合为空时，任何幻觉出来的工具名都能畅通无阻地进到执行层。
  203|                 	 3. 字段变形：tool_parameters 里缺 tool 字段直接判非法，而可用列表为空时又取第一个候选名兜底——同一个请求里两套不同的缺省策略。
  204|                 	 4. 落点：校验发生在并行 fan-out 的预解析阶段，因此是启动前拒绝，不会出现执行一半才报越权。
  205|                 */
  206|                 if !req.available_tools.is_empty() && !req.available_tools.contains(&tool_name) {
  207|                     return Err(Status::permission_denied(format!(
  208|                         "Tool '{}' is not allowed for this request",
  209|                         tool_name
  210|                     )));
  211|                 }
  212|                 // Helper function for recursive prost Value to JSON conversion
  213|                 // 递归将 prost Value 转为 JSON 的辅助函数
  214|                 /*

### B05 L214-218 ['[CH03]'] standalone=True
  214|                 /*
  215|                 	[CH03][跳过] prost Value 与 serde_json::Value 的递归搬运，纯类型转换噪音。
  216|                 	 1. 两种类型系统逐层匹配（字符串/数字/布尔/空/列表/结构），没有业务判断；读它不会增加对工具链的理解。
  217|                 	 2. 只需知道一点：数字统一用 f64 承载，整数在 Rust 侧可能变成浮点，这也是参数类型信息在跨语言途中最先丢失的地方。
  218|                 */
  219|                 fn prost_to_json_recursive(prost_val: &prost_types::Value) -> serde_json::Value {
  220|                     match prost_val.kind.as_ref() {
  221|                         Some(prost_types::value::Kind::StringValue(s)) => {
  222|                             serde_json::Value::String(s.clone())
  223|                         }
  224|                         Some(prost_types::value::Kind::NumberValue(n)) => {
  225|                             serde_json::Value::Number(
  226|                                 serde_json::Number::from_f64(*n)
  227|                                     .unwrap_or_else(|| serde_json::Number::from(0)),

### B06 L613-619 ['[CH02]'] standalone=True
  613|                         /*
  614|                         	[CH02][!坑点] 执行期的工具名校验，在列表为空时整体跳过——看着像权限控制，其实是种条件开关。
  615|                         	 1. 触发条件：available_tools 为空（例如 DISABLE_DEFAULT_TOOLS=1 且本轮没建议工具）。
  616|                         	 2. 静默后果：模型若凭记忆调出一个工具名，这一层直接放行，是否真的能执行退回到 Python 注册表；两层的拒绝语义不一致。
  617|                         	 3. 业界做法：授权应默认拒绝，空集合表示「无权限」；而不是把空集合当成「不做检查」。
  618|                         	 4. 规避：把空集合显式解释为拒绝，或在 Go 侧保证永不下发空名单；同时给该分支加指标，避免它长期只是装饰。
  619|                         */
  620|                         if !req.available_tools.is_empty() && !req.available_tools.contains(&tool) {
  621|                             return Err(Status::permission_denied(format!(
  622|                                 "Tool '{}' is not allowed for this request",
  623|                                 tool
  624|                             )));
  625|                         }
  626|                         if let Some(ref allow) = ctx_allowed {
  627|                             if !allow.contains(&tool) {
  628|                                 return Err(Status::permission_denied(format!(

### B07 L1086-1092 ['[CH01]'] standalone=True
 1086| /*
 1087| [CH01][导读] Rust 这一层是信任边界：它不信 Go 传来的任何东西，只把请求翻译成一次受控的模型调用。
 1088|  1. 角色：反序列化 proto、做工具名白名单校验、套限流/熔断、调 LLM Service、再把结果翻回 proto。
 1089|  2. 必看：execute_task（入口）、has_suggested_tools（三态坍缩发生处）、available_tools 校验（唯一真正的越权拦截）、cfg 覆盖（只认两个字段）。
 1090|  3. 可跳过：metrics 与 TokenUsage 拼装、prost_to_json_recursive 这类结构转换辅助、沙箱预热逻辑。
 1091|  4. 上下游：上游是 Go 的 ExecuteTask gRPC；下游是 llm_client 的 HTTP /agent/query。
 1092| */
 1093| /*
 1094| [CH20][导读] 这个 impl 块是 Rust 对外的全部：一个 `execute_task`、一个流式变体，外加能力、健康、工具发现三个只读方法；Python 的文件工具在 `SHANNON_USE_WASI_SANDBOX=1` 时走另一个 SandboxService。
 1095|  1. 角色：执行边界——反序列化、挂载沙箱、过限流熔断、调 Python、把结果翻回 proto；它只覆盖经 agent-core 的那条执行路径，Python 自带的 `python_executor` 不经这里。
 1096|  2. 必看：沙箱克隆与工作区挂载那一段、配置覆盖只认两个字段的那段、以及 enforcer 包住执行的那段。
 1097|  3. 可跳过：指标打点、token 用量拼装、proto 与 JSON 的递归转换，它们只改形状不改走向。
 1098|  4. 上下游：上游是 Go 的 `ExecuteTask` gRPC；下游是模型客户端的 HTTP 与工具执行器的 WASM 沙箱。
 1099| */
 1100| impl AgentService for AgentServiceImpl {
 1101|     async fn execute_task(

### B08 L1093-1099 ['[CH20]'] standalone=True
 1093| /*
 1094| [CH20][导读] 这个 impl 块是 Rust 对外的全部：一个 `execute_task`、一个流式变体，外加能力、健康、工具发现三个只读方法；Python 的文件工具在 `SHANNON_USE_WASI_SANDBOX=1` 时走另一个 SandboxService。
 1095|  1. 角色：执行边界——反序列化、挂载沙箱、过限流熔断、调 Python、把结果翻回 proto；它只覆盖经 agent-core 的那条执行路径，Python 自带的 `python_executor` 不经这里。
 1096|  2. 必看：沙箱克隆与工作区挂载那一段、配置覆盖只认两个字段的那段、以及 enforcer 包住执行的那段。
 1097|  3. 可跳过：指标打点、token 用量拼装、proto 与 JSON 的递归转换，它们只改形状不改走向。
 1098|  4. 上下游：上游是 Go 的 `ExecuteTask` gRPC；下游是模型客户端的 HTTP 与工具执行器的 WASM 沙箱。
 1099| */
 1100| impl AgentService for AgentServiceImpl {
 1101|     async fn execute_task(
 1102|         &self,
 1103|         request: Request<ExecuteTaskRequest>,
 1104|     ) -> Result<Response<ExecuteTaskResponse>, Status> {
 1105|         let req = request.into_inner();
 1106|         info!("Executing task: {}", req.query);
 1107| 
 1108|         // Validate sandbox permissions early (non-fatal). Ensures WASI sandbox wiring is active.

### B09 L1200-1205 ['[CH20]'] standalone=True
 1200|         /*
 1201|         	[CH20][★核心] 沙箱是按请求克隆的，不是进程级单例：模板只存配置，工作区与记忆目录在每次请求里按会话标识与用户标识现算。
 1202|         	 1. 直接后果是隔离粒度等于请求：两个租户并发时各拿各的读写目录，谁也看不到谁的文件。
 1203|         	 2. 状态全部落在磁盘目录上，不落在 Rust 进程内存里；进程重启后唯一还在的是那些目录，沙箱本身没有任何跨请求残留。
 1204|         	 3. 代价是每请求都要做目录规范化与预打开；反过来把模板改成全局单例，第一个请求的挂载就会泄漏给所有人。
 1205|         */
 1206|         let mut _sandbox = self.sandbox.clone();
 1207|         #[cfg(not(feature = "wasi"))]
 1208|         let mut _sandbox = ();
 1209|         #[cfg(feature = "wasi")]
 1210|         {
 1211|             // Apply session workspace if available
 1212|             // 若有 session 工作区则应用
 1213|             if let Some(workspace) = session_workspace {
 1214|                 _sandbox = _sandbox.with_session_workspace(workspace);

### B10 L1224-1229 ['[CH20]'] standalone=True
 1224|                 /*
 1225|                 	[CH20][★核心] 请求里带的配置只有两个字段被真正采纳：超时与内存上限；其余字段传过来也只是躺在结构里。
 1226|                 	 1. 这说明跨层契约是「按需收窄」的：Go 能表达更多，Rust 只认它敢执行的那部分，剩下的静默忽略。
 1227|                 	 2. 收窄的方向是对的——让调用方能调大超时是必要的，让调用方能改挂载路径则是把沙箱钥匙交出去。
 1228|                 	 3. 读代码时别假设「传了就生效」，这一层只对白名单里的字段负责。
 1229|                 */
 1230|                 if cfg.timeout_seconds > 0 {
 1231|                     _sandbox = _sandbox.set_execution_timeout(std::time::Duration::from_secs(
 1232|                         cfg.timeout_seconds as u64,
 1233|                     ));
 1234|                 }
 1235|                 if cfg.memory_limit_mb > 0 {
 1236|                     _sandbox =
 1237|                         _sandbox.set_memory_limit((cfg.memory_limit_mb as usize) * 1024 * 1024);
 1238|                 }

### B11 L1271-1276 ['[CH20]'] standalone=True
 1271|                             /*
 1272|                             	[CH20][→下一站] 工作区超限在这里被拒绝，而且是在工具执行之前——先量目录大小，再决定要不要跑。
 1273|                             	 1. 顺序很重要：跑完再检查等于让一次写入把磁盘塞满，拒绝已经没有意义。
 1274|                             	 2. 错误码选资源耗尽而不是参数错误，是为了让它一路翻成 429，客户端退避而不是改请求。
 1275|                             	 3. 下一站：go/orchestrator/cmd/gateway/internal/handlers/task.go :: sendError | 跨边界字段变化：gRPC 资源耗尽状态 -> activity 错误 -> workflow 失败 -> HTTP 429，消息体只剩一句配额超限。
 1276|                             */
 1277|                             return Err(Status::resource_exhausted(format!(
 1278|                                 "Session workspace quota exceeded: {}MB >= {}MB limit",
 1279|                                 size_mb, max_mb
 1280|                             )));
 1281|                         }
 1282|                     }
 1283|                 }
 1284|             }
 1285| 

### B12 L1302-1307 ['[CH20]'] standalone=True
 1302|                     /*
 1303|                     	[CH20][★核心] 限流、熔断、单请求超时都包在执行外面，而且是在 Rust 侧包——因为它要覆盖所有执行形态：单个工具、工具序列、模型调用。
 1304|                     	 1. 放在 Go 侧就只能管到 activity 这一层，绕过 activity 的调用会漏；放在执行入口前面，任何路径都逃不掉。
 1305|                     	 2. 三种失败在这里被压成同一类资源耗尽，再往上翻成 429；这是刻意的：调用方对这三种的反应都是退避。
 1306|                     	 3. 代价是错误信息丢掉细节，排查时要知道原始原因得看这一层的日志。
 1307|                     */
 1308|                     let result = enforcer
 1309|                         .enforce(&key, est, || async {
 1310|                             // [SG2:rs2.status-flattened] 工具执行返回的 Status 在这里先被压成一段字符串，再交给上面的 match 用字符串相等去认原因；认不出的都落到 internal。
 1311|                             // 白名单拒绝（permission_denied）与缺 tool 字段（invalid_argument）因此到调用方都是 INTERNAL，和「Rust 自己出错」分不开。
 1312|                             // 误判点：以为越权会被 4xx 语义回绝——只有 request_timeout、rate_limit_exceeded、circuit_breaker_open、token_limit_exceeded 这四个字符串能保住类别。
 1313|                             self.execute_tool_calls(&list, &req, sandbox_for_calls)
 1314|                                 .await
 1315|                                 .map_err(|e| anyhow::anyhow!(e.to_string()))
 1316|                         })

### B13 L1367-1372 ['[CH02]'] standalone=True
 1367|         /*
 1368|         	[CH02][★核心] 这一个布尔把「未指定工具」和「工具为空」合并成同一件事，后面再也分不开。
 1369|         	 1. 链路：Go 侧只要没建议工具就传空 repeated → 这里 true/false 直接由长度决定 → tools_option 变 None → query_agent 用 unwrap_or_default 变空 Vec。
 1370|         	 2. 后果：JSON 里永远出现 allowed_tools 字段，Python 收到的是显式空列表而不是「未指定」，role preset 分支永远走不到。
 1371|         	 3. 影响：想靠「不传工具」让模型用默认角色工具集，这条路上做不到；只能在 Go 侧显式列出名单。
 1372|         */
 1373|         // [SG2:rs.simple-tools-collapse] 这里把工具列表压成一个布尔：空列表与「没指定」从此不可区分，后面 tools_option 只会是 None。
 1374|         // 下一层 query_agent 用 unwrap_or_default 把 None 变回空 Vec，JSON 里永远出现 allowed_tools: []，Python 的角色预设分支因此到不了。
 1375|         let has_suggested_tools = !req.available_tools.is_empty();
 1376| 
 1377|         // Simple/Standard mode -> Use tool-enabled LLM if tools suggested, otherwise direct LLM
 1378|         // Simple/Standard 模式：若有建议 tool 则走带 tool 的 LLM，否则直接调用 LLM
 1379|         match req.mode() {
 1380|             proto::common::ExecutionMode::Simple | proto::common::ExecutionMode::Standard => {
 1381|                 if has_suggested_tools {

### B14 L1433-1438 ['[CH01]'] standalone=True
 1433|                 /*
 1434|                 	[CH01][★核心] 「没有建议工具」这件事在跨语言时被压成 None，而 None 与空数组在语义上并不等价。
 1435|                 	 1. 变形链：Go 的空 repeated -> Rust 的空 Vec -> has_suggested_tools=false -> tools_option=None -> query_agent 用 unwrap_or_default 变成空 Vec -> JSON 里是 allowed_tools: []。
 1436|                 	 2. 后果：Python 收到的是「显式空列表」而不是「没指定」，走的是「一个工具都不要」的分支，role preset 永远不会被触发。
 1437|                 	 3. 设计代价：三态（未指定/空/有值）在两次语言转换里丢了两态，任何依赖「缺省」语义的逻辑都无法表达。
 1438|                 */
 1439|                 let tools_option = if has_suggested_tools {
 1440|                     Some(req.available_tools.clone())
 1441|                 } else {
 1442|                     None
 1443|                 };
 1444| 
 1445|                 let agent_result = enforcer
 1446|                     .enforce(&key, est, || async {
 1447|                         /*

### B15 L1447-1449 ['[CH01]'] standalone=True
 1447|                         /*
 1448|                         	[CH01][→下一站] 下一站：rust/agent-core/src/llm_client.rs :: query_agent | 跨边界字段变化：Option<Vec<String>> -> tools: Vec<Cow<str>> -> JSON 键 allowed_tools（None 在此坍缩为空数组）
 1449|                         */
 1450|                         llm.query_agent(&q, "agent-core", mode_str, Some(ctx), tools_option.clone())
 1451|                             .await
 1452|                             .map_err(|e| anyhow::anyhow!(e.to_string()))
 1453|                     })
 1454|                     .await
 1455|                     .map_err(|e| match e.to_string().as_str() {
 1456|                         "request_timeout" => Status::deadline_exceeded("timeout"),
 1457|                         "rate_limit_exceeded" => Status::resource_exhausted("rate_limited"),
 1458|                         "circuit_breaker_open" => Status::unavailable("circuit_open"),

## rust/agent-core/src/llm_client.rs  (2 blocks)  SG2 marks: 133:rs2.http-no-retry, 155:rs.query-agent-url, 266:rs2.success-false-as-ok, 489:rs2.token-split-fabricated

### B16 L16-22 ['[CH01]'] standalone=True
   16| /*
   17| [CH01][导读] 这个结构体就是 Go→Rust→Python 这条链上最后的契约快照，字段名与 JSON 键并不一一对应。
   18|  1. 角色：组装发往 llm-service 的 /agent/query 请求体，并用 serde 改名字段（tools -> allowed_tools）。
   19|  2. 必看：AgentQuery 定义、query_agent 里的 tools_vec 构造、max_tokens 的默认 16384。
   20|  3. 可跳过：tier 推导与 trace header 传播，属可观测性细节。
   21|  4. 上下游：上游是 grpc_server 的 tools_option；下游是 Python 的 AgentQuery 模型。
   22| */
   23| pub struct AgentQuery<'a> {
   24|     pub query: Cow<'a, str>,
   25|     pub context: serde_json::Value,
   26|     pub agent_id: Cow<'a, str>,
   27|     pub mode: Cow<'a, str>,
   28|     /*
   29|     	[CH01][★核心] 这里把三态彻底压成两态：Option 在 unwrap_or_default 之后只剩「有值」与「空」。
   30|     	 1. 证据：query_agent 的 tools_vec = tools.unwrap_or_default().into_iter().map(Cow::Owned).collect()，None 与 Some(vec![]) 从此不可区分。
   31|     	 2. 后果：Python 侧 Optional[list[str]] 的 None 分支（意思是「用 role preset」）在这条路径上永远走不到，只能走「显式空」。

### B17 L28-33 ['[CH01]'] standalone=True
   28|     /*
   29|     	[CH01][★核心] 这里把三态彻底压成两态：Option 在 unwrap_or_default 之后只剩「有值」与「空」。
   30|     	 1. 证据：query_agent 的 tools_vec = tools.unwrap_or_default().into_iter().map(Cow::Owned).collect()，None 与 Some(vec![]) 从此不可区分。
   31|     	 2. 后果：Python 侧 Optional[list[str]] 的 None 分支（意思是「用 role preset」）在这条路径上永远走不到，只能走「显式空」。
   32|     	 3. 教训：跨语言接口里凡是「缺省」都有语义，序列化时该用 skip_serializing_if 保留缺失态，而不是在构造阶段就抹平。
   33|     */
   34|     #[serde(rename = "allowed_tools")]
   35|     pub tools: Vec<Cow<'a, str>>,
   36|     pub max_tokens: u32,
   37|     pub temperature: f32,
   38|     pub model_tier: Cow<'a, str>,
   39|     pub stream: bool,
   40| }
   41| 
   42| #[derive(Debug, Deserialize)]

## rust/agent-core/src/wasi_sandbox.rs  (14 blocks)  SG2 marks: 232:rs2.module-compiled-twice, 576:rs2.epoch-shared-clock

### B18 L18-24 ['[CH20]'] standalone=True
   18| /*
   19| [CH20][导读] 这个结构体就是「隔离」二字的全部内容：一组路径、一组环境变量、一组资源上限、一个超时。
   20|  1. 角色：把安全策略表达成配置——允许读哪些目录、允不允许读环境变量、内存与表各多少、跑多久算超时。
   21|  2. 必看：`with_config`（默认值从哪来）、`execute_wasm_with_args`（校验、挂载、执行、回收的全流程）、`validate_permissions`（启动时的兜底检查）。
   22|  3. 可跳过：`#[cfg(test)]` 那一整个模块，以及一串只改单个字段的构造方法。
   23|  4. 上下游：上游是 grpc_server 克隆出来的每请求实例；下游是 wasmtime 的引擎与存储，它自己不碰网络、不碰数据库。
   24| */
   25| /*
   26| [CH25][导读] 这个文件是「不可信代码在哪跑」的最终答案：把一段字节装进 wasmtime，再给它一个被裁剪过的世界。
   27|  1. 角色：建沙箱、配能力、挂目录、设上限、跑模块，全章四条防线里最内层的那条。
   28|  2. 必看：执行入口里从校验到挂载的顺序，以及三个挂载分支各自的权限差别——只读白名单、会话工作区读写、用户记忆目录读写。
   29|  3. 可跳过：文件末尾的单元测试，只证明这套配置能跑起来，不解释隔离为什么这样设计。
   30|  4. 上下游：上游是 tools.rs 的 code_executor 分支（模块字节与 argv 都从工具调用参数里来），下游是 wasmtime 引擎与宿主机文件系统。
   31| */
   32| pub struct WasiSandbox {
   33|     engine: Arc<Engine>,

### B19 L25-31 ['[CH25]'] standalone=True
   25| /*
   26| [CH25][导读] 这个文件是「不可信代码在哪跑」的最终答案：把一段字节装进 wasmtime，再给它一个被裁剪过的世界。
   27|  1. 角色：建沙箱、配能力、挂目录、设上限、跑模块，全章四条防线里最内层的那条。
   28|  2. 必看：执行入口里从校验到挂载的顺序，以及三个挂载分支各自的权限差别——只读白名单、会话工作区读写、用户记忆目录读写。
   29|  3. 可跳过：文件末尾的单元测试，只证明这套配置能跑起来，不解释隔离为什么这样设计。
   30|  4. 上下游：上游是 tools.rs 的 code_executor 分支（模块字节与 argv 都从工具调用参数里来），下游是 wasmtime 引擎与宿主机文件系统。
   31| */
   32| pub struct WasiSandbox {
   33|     engine: Arc<Engine>,
   34|     allowed_paths: Vec<PathBuf>,
   35|     allow_env_access: bool,
   36|     env_vars: HashMap<String, String>,
   37|     memory_limit: usize,
   38|     fuel_limit: u64,
   39|     execution_timeout: Duration,
   40|     table_elements_limit: usize,

### B20 L71-76 ['[CH20]'] standalone=True
   71|         /*
   72|         	[CH20][★核心] 纪元中断是「能杀死一个死循环」的唯一手段：引擎每隔一段时间递增计数，运行中的 wasm 在下一个检查点被强制退出。
   73|         	 1. 普通超时只能让等待方放弃，代码还在跑；一个无限循环就能把一个核占满，而且越积越多。
   74|         	 2. 这也是执行隔离必须在 Rust 的原因之一：Go 能抢占纯 Go 循环（1.14+ 异步抢占），但叫不停一次阻塞的系统调用或 cgo，更叫不停另一个进程里的代码。
   75|         	 3. 状态：中断只影响本次执行，引擎与沙箱模板不受影响，下一次请求照常。
   76|         */
   77|         wasm_config.epoch_interruption(true);
   78|         wasm_config.memory_guard_size(64 * 1024 * 1024); // 64MB guard
   79|         wasm_config.parallel_compilation(false); // Reduce resource usage
   80| 
   81|         let engine = Arc::new(Engine::new(&wasm_config)?);
   82| 
   83|         Ok(Self {
   84|             engine,
   85|             allowed_paths: app_config

### B21 L185-191 ['[CH25]'] standalone=True
  185|     /*
  186|     	[CH25][★核心] 这是沙箱唯一的执行入口，它把「校验—挂载—限额—运行—收尾」串成一条不能跳步的顺序。
  187|     	 1. 数据怎么跨层：模块字节、argv、stdin 三样都从工具调用参数进来；进来先过权限校验、五十兆大小、wasm 魔数、模块声明的内存上限，四道都过才编译。
  188|     	 2. 收益：最便宜的检查排在最前，编译这种不可逆的消耗排在最后——一个超大或伪造的模块在付出编译代价之前就被拒掉。
  189|     	 3. 状态归属：沙箱对象本身无状态，配置在构造时就定型；每次执行新建 store 与 WASI 上下文，请求结束即丢，重启后不残留任何执行痕迹。
  190|     	 4. 收尾：计时器靠一次性通知停表，不等下一个心跳，所以一次执行不会因为超时机制多挂最多一百毫秒。
  191|     */
  192|     pub async fn execute_wasm_with_args(
  193|         &self,
  194|         wasm_bytes: &[u8],
  195|         input: &str,
  196|         argv: Option<Vec<String>>,
  197|     ) -> Result<String> {
  198|         info!("Executing WASM with WASI isolation (argv: {:?})", argv);
  199|         let start = Instant::now();
  200| 

### B22 L208-213 ['[CH20]'] standalone=True
  208|         /*
  209|         	[CH20][!避坑] 编译之前先卡大小：超过五十兆的模块直接拒绝，连编译都不做。
  210|         	 1. 编译是不可逆的资源消耗，一个超大模块能把编译线程占住很久；先看长度是最便宜的拒绝方式。
  211|         	 2. 紧接着还校验魔数，防止把任意二进制当模块送进来触发解析器的边缘路径。
  212|         	 3. 顺序值得抄：先看大小、再看格式、最后才编译，越便宜的检查越靠前。
  213|         */
  214|         if wasm_bytes.len() > 50 * 1024 * 1024 {
  215|             return Err(anyhow::anyhow!(
  216|                 "WASM module too large: {} bytes",
  217|                 wasm_bytes.len()
  218|             ));
  219|         }
  220| 
  221|         if wasm_bytes.len() < 4 || &wasm_bytes[0..4] != b"\0asm" {
  222|             return Err(anyhow::anyhow!("Invalid WASM module format"));

### B23 L278-283 ['[CH20]'] standalone=True
  278|         /*
  279|         	[CH20][★核心] 计时器拿的是引擎的弱引用，不是强引用：请求结束、引擎被回收时，定时器自己退出，不会拖住生命周期。
  280|         	 1. 这是常被忽略的一处：定时器如果持强引用，沙箱对象就永远不释放，跑得越久内存越高。
  281|         	 2. 停表用的是一次性通知，执行结束立刻发，不用等下一个周期——否则每次请求都要多等最多一个心跳。
  282|         	 3. 一百毫秒的粒度意味着超时精度在这个量级，配置成秒级的超时足够用。
  283|         */
  284|         let engine_weak = Arc::downgrade(&self.engine);
  285|         let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
  286|         let ticker_handle = tokio::spawn(async move {
  287|             let mut interval = tokio::time::interval(Duration::from_millis(100));
  288|             loop {
  289|                 tokio::select! {
  290|                     _ = interval.tick() => {
  291|                         if let Some(engine) = engine_weak.upgrade() {
  292|                             engine.increment_epoch();

### B24 L309-314 ['[CH20]'] standalone=True
  309|             /*
  310|             	[CH20][★核心] 能力是「默认全关、逐项打开」：不继承环境变量、不继承标准输入输出、不预开任何目录。
  311|             	 1. 这与常见的「先全开再关掉危险项」相反，安全性来自默认值而不是黑名单——漏掉一项的后果是少一个能力，不是多一个后门。
  312|             	 2. 网络能力压根没有对应开关：这套接口不提供套接字，调用会返回「功能未实现」，这层隔离是靠「没有」实现的。
  313|             	 3. 后果：任何需要网络的操作都必须回到宿主侧做，不能塞进沙箱里的脚本。
  314|             */
  315|             let mut wasi_builder = WasiCtxBuilder::new();
  316| 
  317|             // Configure argv if provided (needed for Python WASM and other interpreters)
  318|             // 若提供 argv 则进行配置（Python WASM 等解释器需要）
  319|             if let Some(args) = argv {
  320|                 debug!("WASI: Setting argv: {:?}", args);
  321|                 wasi_builder.args(&args);
  322|             }
  323| 

### B25 L399-404 ['[CH20]'] standalone=True
  399|                     /*
  400|                     	[CH20][★核心] 目录先规范化再比较，比较通过才挂载；挂载权限是只读，读写只留给两个固定的访客路径。
  401|                     	 1. 规范化挡住的是符号链接逃逸：不做这一步，白名单里写一个普通目录，攻击者把软链指到根目录就能读全盘。
  402|                     	 2. 只读白名单与读写工作区是两套权限：工具需要读依赖、写自己的产物，但绝不该改到系统目录。
  403|                     	 3. 路径不存在时是跳过而不是报错，保证配置里多写一项不会让整个服务起不来。
  404|                     */
  405|                     wasi_builder.preopened_dir(
  406|                         canonical_path.clone(),
  407|                         canonical_path.to_string_lossy(),
  408|                         DirPerms::READ,  // Read-only directory access
  409|                         FilePerms::READ, // Read-only file access
  410|                     )?;
  411|                     debug!(
  412|                         "WASI: Allowed read-only directory access to {:?} (canonical: {:?})",
  413|                         allowed_path, canonical_path

### B26 L420-426 ['[CH25]'] standalone=True
  420|             /*
  421|             	[CH25][★核心] 会话工作区是整份配置里唯一按会话划分的读写挂载点，而且同一个目录挂了两次：一次叫 /workspace，一次叫点号。
  422|             	 1. 为什么两次：WASI 没有 chdir，进程的当前目录由预打开的那个点号决定；解释器里的相对路径只有挂到点号上才解析得到。
  423|             	 2. 权限边界：白名单目录一律只读，读写只给这个会话目录和用户记忆目录——工具要写产物，但绝不该改到系统目录。
  424|             	 3. 状态归属：目录在宿主机上，跨请求存活；沙箱只是每次执行时把同一路径重新挂进去，所以「会话内文件持久」是文件系统的性质，不是沙箱的记忆。
  425|             	 4. 隔离粒度是会话：两个会话是两个目录，靠 workspace.rs 的校验保证不会互相指到对方。
  426|             */
  427|             if let Some(workspace) = &session_workspace {
  428|                 if workspace.exists() && workspace.is_dir() {
  429|                     // Canonicalize to prevent symlink escapes
  430|                     // 规范化路径，防止符号链接逃逸
  431|                     let canonical_workspace = workspace.canonicalize().map_err(|e| {
  432|                         anyhow::anyhow!("Failed to canonicalize workspace {:?}: {}", workspace, e)
  433|                     })?;
  434| 
  435|                     wasi_builder.preopened_dir(

### B27 L494-499 ['[CH20]'] standalone=True
  494|             /*
  495|             	[CH20][!避坑] 标准输出走内存管道，而且有固定上限：一个打印死循环最多把这一兆填满，不会把进程内存吃光。
  496|             	 1. 这是沙箱里最容易被忽略的放大器：代码受内存限制，但输出是写到宿主缓冲区的，不受 wasm 内存上限约束。
  497|             	 2. 输入也是内存管道，意味着没有交互式标准输入，脚本只能一次性读完——这限制了能跑的程序类型，也挡住了卡住等输入的死锁。
  498|             	 3. 上限到了之后写入会失败，脚本看到的是普通输入输出错误，不会意识到自己被截断。
  499|             */
  500|             let stdout_pipe = MemoryOutputPipe::new(1024 * 1024); // 1MB buffer
  501|             let stderr_pipe = MemoryOutputPipe::new(1024 * 1024);
  502| 
  503|             // Keep clones to read after execution
  504|             // 保留克隆，便于执行后读取
  505|             let stdout_reader = stdout_pipe.clone();
  506|             let stderr_reader = stderr_pipe.clone();
  507| 
  508|             wasi_builder

### B28 L519-524 ['[CH20]'] standalone=True
  519|             /*
  520|             	[CH20][★核心] 上限是在存储对象上强制的：内存、表元素、实例数、内存段数、表数，各自独立，且增长失败不触发陷阱。
  521|             	 1. 内存上限还有一道前置检查：模块自己声明的最大值如果超过配置，编译完就拒绝，不必等到运行。
  522|             	 2. 增长失败不触发陷阱的选择意味着脚本里的分配会拿到失败返回值，可以优雅报错而不是整个实例崩掉。
  523|             	 3. 这些上限加起来才是「一个请求最多能占多少资源」，单看内存一项会低估。
  524|             */
  525|             let store_limits = wasmtime::StoreLimitsBuilder::new()
  526|                 .memory_size(memory_limit)
  527|                 .table_elements(table_elements_limit)
  528|                 .instances(instances_limit)
  529|                 .memories(memories_limit)
  530|                 .tables(tables_limit)
  531|                 .trap_on_grow_failure(false)
  532|                 .build();
  533| 

### B29 L651-656 ['[CH25]'] standalone=True
  651|         /*
  652|         	[CH25][→下一站] 执行结束、计时器停掉之后，这个函数只剩把结果往上抛；沙箱内部的失败到这儿已经被压成一段字符串。
  653|         	 1. 下一站：rust/agent-core/src/grpc_server.rs :: execute_direct_tool | 跨边界字段变化：ToolResult 的成败与错误文本被翻成 gRPC Status。
  654|         	 2. 值得注意：超时、越权、编译失败在这一层已经分不清，上层只看到一个字符串；要区分得回来查日志。
  655|         	 3. 这也解释了为什么限流与熔断必须包在更外层：这一层只知道自己失败了，不知道失败该算谁的账。
  656|         */
  657|         let _ = stop_tx.send(());
  658| 
  659|         // Wait for ticker to stop
  660|         // 等待计时器退出
  661|         let _ = ticker_handle.await;
  662| 
  663|         result
  664|     }
  665| 

### B30 L666-671 ['[CH25]'] standalone=True
  666|     /*
  667|     	[CH25][!避坑] 校验不是启动期一次性的：每次 ExecuteTask 请求进来时 grpc_server 先非致命 warn 一次，执行入口再校验一次，配置错误分两档——目录不存在只警告，存在但不是目录直接报错。
  668|     	 1. 平时容易犯的错是全忽略或全抛错：全忽略会让挂载静默失效，沙箱里少一个目录，脚本报「文件不存在」，排查方向全跑偏。
  669|     	 2. 分档的道理：目录暂时不存在可能是部署顺序问题（卷还没挂上），值得容忍；路径写成了文件则是配置错误，越早炸越好。
  670|     	 3. 避开的是「安全配置静默降级」——隔离少了一层，服务却照常启动，线上没有人知道。
  671|     */
  672|     pub fn validate_permissions(&self) -> Result<()> {
  673|         for path in &self.allowed_paths {
  674|             if !path.exists() {
  675|                 warn!("WASI: Allowed path does not exist: {:?}", path);
  676|             } else if !path.is_dir() {
  677|                 return Err(anyhow::anyhow!(
  678|                     "WASI: Allowed path is not a directory: {:?}",
  679|                     path
  680|                 ));

### B31 L688-692 ['[CH20]'] standalone=True
  688| /*
  689| [CH20][跳过] 从这里到文件末尾是沙箱的单元测试：构造最小模块、验证创建与配置、验证工作区挂载。
  690|  1. 它们证明的是「这套配置能跑起来」，不解释隔离为什么这样设计，读主链时可以直接跳过。
  691|  2. 真要改沙箱参数时再回来，这里的用例是最快的回归入口。
  692| */
  693| mod tests {
  694|     use super::*;
  695| 
  696|     // Minimal wasm binary exporting an empty `_start` function.
  697|     // 导出空 `_start` 函数的最小 wasm 二进制。
  698|     // (module (type (func)) (func (type 0)) (export "_start" (func 0)) (code (func)))
  699|     const MINIMAL_WASM: &[u8] = &[
  700|         0x00, 0x61, 0x73, 0x6d, // \0asm
  701|         0x01, 0x00, 0x00, 0x00, // version 1

## rust/agent-core/src/enforcement.rs  (5 blocks)  SG2 marks: 56:rs2.redis-fail-closed, 122:rs.enforce-four-gates

### B32 L15-21 ['[CH25]'] standalone=True
   15| /*
   16| [CH25][导读] 这个文件是「资源治理」的全部：一个请求在执行前要过的四道闸，以及三份内存里的状态。
   17|  1. 角色：估算上限、每用户令牌桶、滚动窗口熔断、整体超时，四件事按固定顺序串在一个入口里。
   18|  2. 必看：四道闸的顺序与失败记账方式，以及三份状态各存在哪里（进程内还是 Redis）。
   19|  3. 可跳过：令牌桶补充、滚动窗口裁剪的具体实现，都是标准算法，看签名就够。
   20|  4. 上下游：上游是 gRPC 服务端的两个执行入口（工具调用列表、直接指定工具），下游是真实的工具执行与模型调用。
   21| */
   22| pub struct RequestEnforcer {
   23|     cfg: EnforcementConfig,
   24|     // Simple per-key token bucket for rate limiting
   25|     // 简单的每 key token 桶 rate limit
   26|     buckets: Arc<Mutex<HashMap<String, TokenBucket>>>,
   27|     // Simple per-key rolling window circuit breaker
   28|     // 简单的每 key 滚动窗口 circuit breaker
   29|     breakers: Arc<Mutex<HashMap<String, RollingWindow>>>,
   30|     // Optional distributed limiter

### B33 L77-82 ['[CH25]'] standalone=True
   77|     /*
   78|     	[CH25][★核心] 熔断的判据是「样本够了才看错误率」：请求数不到下限就直接放行，够了才拿滚动窗口里的失败比例比阈值。
   79|     	 1. 为什么要下限：冷启动或低流量时一次失败就是百分之百，直接熔断会把正常请求挡在门外；样本不足时放行是刻意的保守。
   80|     	 2. 状态归属：窗口是每键一个按时间裁剪的队列，存在进程内存里，重启归零，多副本之间不共享——所以熔断在这个系统里是单副本行为。
   81|     	 3. 收益与代价：一个用户的坏请求不会拖垮整个进程，但也不会因为另一个副本健康就被整体放行；代价是同一用户在负载均衡下体验不一致。
   82|     */
   83|     fn cb_allow(&self, key: &str) -> bool {
   84|         let mut guard = self.breakers.lock().unwrap();
   85|         let win = guard.entry(key.to_string()).or_insert_with(|| {
   86|             RollingWindow::new(self.cfg.circuit_breaker_rolling_window_secs as usize)
   87|         });
   88|         if win.total < self.cfg.circuit_breaker_min_requests as usize {
   89|             return true; // not enough data
   90|         }
   91|         win.error_rate() < self.cfg.circuit_breaker_error_threshold

### B34 L102-108 ['[CH25]'] standalone=True
  102|     /*
  103|     	[CH25][★核心] 四道闸的顺序是有讲究的：先做最便宜的估算比较，再碰可能要走网络的限流，最后才把整个执行包进超时。
  104|     	 1. 数据怎么跨层：限流键是用户 ID，估算值是输入字符串长度除以四；两个都来自 gRPC 元数据与请求文本，不来自真实用量。
  105|     	 2. 收益：包在「执行」外面而不是包在「某一次工具调用」里，所以工具序列、单工具、直接执行三种形态被同一条超时与同一份熔断统计覆盖。
  106|     	 3. 状态归属：令牌桶与熔断窗口都在进程内存的哈希表里，重启清零，多副本各算各的；配了 Redis 才变成跨副本共享的令牌桶。
  107|     	 4. 失败语义：超时和下游错误都记一次失败，所以熔断看的是「用户视角的失败率」，不是下游返回码。
  108|     */
  109|     pub async fn enforce<F, Fut, T>(&self, key: &str, est_tokens: usize, f: F) -> Result<T>
  110|     where
  111|         F: FnOnce() -> Fut,
  112|         Fut: std::future::Future<Output = Result<T>>,
  113|     {
  114|         // token ceiling (estimation only)
  115|         // token 上限（仅按估算）
  116|         /*
  117|         	[CH25][!防学歪] 这里的 token 上限比的是「输入字符串长度除以四」，不是真实 token 用量，也不是累计消耗。

### B35 L116-121 ['[CH25]'] standalone=True
  116|         /*
  117|         	[CH25][!防学歪] 这里的 token 上限比的是「输入字符串长度除以四」，不是真实 token 用量，也不是累计消耗。
  118|         	 1. 也就是说：它只能拦住「一条特别长的输入」，拦不住「短输入触发很多轮工具调用」；轮次由 Go 侧的上限管，两边不是一套账。
  119|         	 2. 照抄到新项目会出的事：把这个上限当成本护栏，上线后发现账单和它完全对不上——真正的花费发生在下游多轮调用里，这一层根本看不见。
  120|         	 3. 标准做法是把「估算闸」和「计量闸」分开：入口按估算快速拒绝明显过大的请求，真实用量由拿到响应的那一层累加回写，两者不要共用一个字段名。
  121|         */
  122|         // [SG2:rs.enforce-four-gates] 四道闸按从便宜到贵的顺序排：估算 token、令牌桶、熔断，最后才把整个执行包进超时。
  123|         // 估算值是输入长度除以四，不是真实用量；它拦得住超长输入，拦不住短输入触发很多轮工具调用。
  124|         if est_tokens > self.cfg.per_request_max_tokens {
  125|             if let Some(c) = ENFORCEMENT_DROPS.get() {
  126|                 c.with_label_values(&["token_limit"]).inc();
  127|             }
  128|             return Err(anyhow!("token_limit_exceeded"));
  129|         }
  130| 

### B36 L247-252 ['[CH25]'] standalone=True
  247| /*
  248| [CH25][跳过] 从这里到文件末尾是三个数据结构的实现：Redis 的 Lua 令牌桶、进程内令牌桶、滚动窗口，都是标准算法。
  249|  1. 只有一处值得带走：Redis 版本把「取令牌」写成一段 Lua，读改写在一个原子操作里完成，避免多副本并发下的超发。
  250|  2. 其余部分看签名即可，不影响理解限流在哪一层、状态存在哪。
  251|  3. 跳过它们不影响判断「越权路径有几层在拦」。
  252| */
  253| struct TokenBucket {
  254|     capacity: f64,
  255|     tokens: f64,
  256|     refill_rate_per_sec: f64,
  257|     last_refill: Instant,
  258| }
  259| 
  260| impl TokenBucket {
  261|     fn new(rps: f64) -> Self {

## rust/agent-core/src/main.rs  (0 blocks)  SG2 marks: 36:rs2.grpc-addr-hardcoded, 55:rs2.port-no-auth-sandbox

## go/orchestrator/cmd/gateway/main.go  (0 blocks)  SG2 marks: 291:gw.route-register

## go/orchestrator/cmd/gateway/internal/handlers/task.go  (0 blocks)  SG2 marks: 591:gw.submit-required-query, 643:gw.grpc-call, 672:gw.submit-response-ids, 810:gw.stream-submit-201, 907:gw.status-db-enrich, 1026:gw2.list-limit-fallback

## go/orchestrator/cmd/gateway/internal/handlers/tools.go  (5 blocks)  SG2 marks: 397:gw2.tool-raw-forward

### B37 L1-7 ['[CH03]'] standalone=True
    1| /*
    2| [CH03][导读] 网关是工具的第二个入口，也是唯一一个只靠布尔标记做授权的入口。
    3|  1. 角色：暴露工具列表/详情/执行三个端点，做登录态校验、危险工具拦截、代理到 Python 的 /tools/execute，并记一次用量。
    4|  2. 前置：知道 Python 的 /tools/execute 不做白名单校验；知道网关中间件里的 Idempotency-Key 只作用于任务提交，不作用于工具。
    5|  3. 读完应能回答：一个登录用户能不能直接执行 file_write？拦住它的是策略还是标记？
    6|  4. 去向：与 Rust 的白名单对照，本章的三处校验、三种语义到此集齐。
    7| */
    8| package handlers
    9| 
   10| import (
   11| 	"bytes"
   12| 	"context"
   13| 	"encoding/json"
   14| 	"fmt"
   15| 	"io"
   16| 	"net/http"

### B38 L304-310 ['[CH03]'] standalone=True
  304| 	/*
  305| 		[CH03][★核心] 网关的授权模型只有一条：工具 metadata 里的危险标记加有效登录态。
  306| 		 1. 责任边界：没有角色白名单、没有按租户的工具授权、没有对工具调用次数的限制；危险判定来自 Python registry，网关只读缓存。
  307| 		 2. 静默后果：危险标记是全局静态布尔，不区分调用者——标了否的工具任何租户的任意用户都能执行，标了是的工具连管理员也走不通这条路，只能绕回 agent。
  308| 		 3. 字段变形：metadata 由工具详情端点拉取并缓存，运行期改标记不会立刻生效，缓存与真实授权状态可能短暂不一致。
  309| 		 4. 落点：授权结果不写审计表，只写一条用量记录；事后追责看不到谁被拒绝过。
  310| 	*/
  311| 	if meta.Dangerous {
  312| 		h.sendError(w, "Tool not available via direct execution", http.StatusForbidden)
  313| 		return
  314| 	}
  315| 
  316| 	// Parse request body
  317| 	// 解析 request body
  318| 	var req toolExecuteRequest
  319| 	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {

### B39 L338-343 ['[CH03]'] standalone=True
  338| 	/*
  339| 		[CH03][→下一站] 网关把 HTTP body 改写成 Python 的请求结构，字段名与语义都变。
  340| 		 1. 传入：arguments 与 session_id；传出：tool_name、parameters、session_context。
  341| 		 2. 字段变化：arguments 改名为 parameters，结构不变；session_context 只保留 user_id 与 session_id，tenant_id 会被 Python 的 sanitizer 丢弃。
  342| 		 3. 下一站：Python 用 **parameters 直接展开进 Tool.execute，因此这里多一个键就会触发 Unknown parameters 失败。
  343| 	*/
  344| 	proxyBody := toolExecuteProxyRequest{
  345| 		ToolName:       toolName,
  346| 		Parameters:     req.Arguments,
  347| 		SessionContext: sessionCtx,
  348| 	}
  349| 
  350| 	bodyBytes, err := json.Marshal(proxyBody)
  351| 	if err != nil {
  352| 		h.sendError(w, "Internal error", http.StatusInternalServerError)

### B40 L358-364 ['[CH03]'] standalone=True
  358| 	/*
  359| 		[CH03][!坑点] 直连路径绕过白名单、绕过循环预算，还换了一套结果文本。
  360| 		 1. 触发条件：走工具执行端点而不是让 agent 调用；请求直接代理到 Python 的 /tools/execute，中间没有 allowed_tools、没有 Rust 校验。
  361| 		 2. 静默后果：同一工具在两条路径上行为不同——直连不受最大调用次数约束，可以无限次打；返回文本还被 text_formatter 截到 6000 字符并剥掉 metadata。
  362| 		 3. 协议对比：OpenAI / Anthropic 都没有工具执行 HTTP 端点这一概念，工具执行是应用内部行为；这里把内部能力直接暴露成 API，安全边界从 prompt 加白名单退化成布尔标记。
  363| 		 4. 规避：该端点要求服务间 token 且默认关闭；把危险标记升级为调用者角色白名单，并在网关记拒绝审计。
  364| 	*/
  365| 	proxyURL := h.llmServiceURL + "/tools/execute"
  366| 	proxyReq, err := http.NewRequestWithContext(ctx, http.MethodPost, proxyURL, bytes.NewReader(bodyBytes))
  367| 	if err != nil {
  368| 		h.sendError(w, "Internal error", http.StatusInternalServerError)
  369| 		return
  370| 	}
  371| 	proxyReq.Header.Set("Content-Type", "application/json")
  372| 	proxyReq.Header.Set("X-User-ID", userCtx.UserID.String())
  373| 	proxyReq.Header.Set("X-Tenant-ID", userCtx.TenantID.String())

### B41 L434-438 ['[CH03]'] standalone=True
  434| 	/*
  435| 		[CH03][跳过] 用量与配额记账（把 cost_usd 折成 synthetic_tokens），属于计费章节。
  436| 		 1. 逻辑是先取响应 metadata 的 cost_usd，取不到就用工具 metadata 的 cost_per_use，再折成 token 记账。
  437| 		 2. 与工具调用协议无关，可以整段跳过。
  438| 	*/
  439| 	go h.recordToolUsage(userCtx.UserID, userCtx.TenantID, requestID, toolName, syntheticTokens, costUSD)
  440| 
  441| 	h.logger.Info("Tool executed",
  442| 		zap.String("tool", toolName),
  443| 		zap.String("request_id", requestID),
  444| 		zap.String("user_id", userCtx.UserID.String()),
  445| 		zap.Bool("success", proxyResp.Success),
  446| 		zap.Int("tokens", syntheticTokens),
  447| 	)

## go/orchestrator/cmd/gateway/internal/handlers/session.go  (7 blocks)  SG2 marks: 1252:gw2.sessions-total-fallback

### B42 L173-179 ['[CH09]'] standalone=True
  173| /*
  174| [CH09][导读] 前端看到的「会话」和 workflow 用的「会话」不是同一份数据：这个 1651 行的文件全部在查 Postgres，一次都不读 Redis 里的 history。
  175|  1. 角色：会话列表、会话详情、历史轮次、事件回放、改标题、删会话。数据来自 sessions（元数据）、task_executions（每一轮）、event_logs（一轮里的细粒度事件）三张表。
  176|  2. 必看：GetSession（元数据 + token 从 task_executions 聚合）、GetSessionEvents（一个 task 拼成一轮，事件按 workflow_id 归组）、GetSessionHistory（只给 query/result，不给消息）、DeleteSession（软删 + 清 Redis + 清 workspace）。
  177|  3. 可跳过：UpdateSessionTitle 的控制字符清洗、cleanupWorkspace 的 HTTP 调用、extractTurnAttachmentsFromTaskMetadata 的字段白名单——都是边角。
  178|  4. 上下游：上游是浏览器 /api/v1/sessions* → 本文件 → 下游 Postgres 三张表（只读）+ Redis（只删不留）。和 orchestrator 的 gRPC session 服务没有调用关系。
  179| */
  180| func (h *SessionHandler) GetSession(w http.ResponseWriter, r *http.Request) {
  181| 	ctx := r.Context()
  182| 
  183| 	// Get user context from auth middleware
  184| 	// 从 auth 中间件取出用户 context
  185| 	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
  186| 	if !ok {
  187| 		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
  188| 		return

### B43 L280-280 ['[CH09]'] standalone=False
  280| 					[CH09][★核心] 会话用了多少 token，是以 task_executions 的聚合为准的，Redis 只在一条 task 记录都没有时兜底。
  281| 					 1. 机制：先 SUM(cache_aware_total_tokens)，结果大于 0 就用它；等于 0 才去读 Redis 的 total_tokens_used。注释写得很直白：很多 workflow 往 Redis 写的是不含 prompt cache 的数，只有 DB 这条路径能反映真实成本。
  282| 					 2. 为什么这么绕：session.TotalTokensUsed 是 Redis 里的累加值，由 activities/session.go 每次任务结束更新一次；task_executions 是每个任务一行、由 task_writer 落库。两条链路各写各的，没有对账。
  283| 					 3. 代价：同一个数在两个地方，语义不同（含不含 cache、含不含失败任务），前端拿到哪个取决于查询走哪条分支。会话刚创建、还没有 task 行时看到的是 Redis 的实时值；第一条 task 落库后突然跳一下。
  284| 					 4. 判断依据：要「现在花了多少」看 Redis，要「账单是多少」看 DB。代码选了后者作为主路径，是对的——但这个选择没写在任何接口文档里。
  285| 				*/
  286| 				SELECT COALESCE(SUM(cache_aware_total_tokens), 0)::int FROM task_executions
  287| 				WHERE (session_id = $1 OR session_id = $2) AND user_id = $3 AND tenant_id = $4
  288| 			`, session.ID, extID, userCtx.UserID.String(), userCtx.TenantID)
  289| 		} else {

### B44 L417-423 ['[CH09]'] standalone=True
  417| /*
  418| [CH09][!坑点] /history 返回的不是对话消息，是任务清单：每轮只有 query、result、token、耗时，没有 assistant 的原始回复，也没有 system 消息。
  419|  1. 触发条件：前端调 GET /api/v1/sessions/{id}/history 想拿聊天记录。它查的是 task_executions，一行一轮，`result` 是最终汇总后的答案，不是模型逐字输出。
  420|  2. 后果：多轮对话里那些「中间轮次的完整回答」「工具调用过程」「用户当时上传的附件正文」都不在这里。想要细节必须再调 /events 拿 event_logs，两边的时间线还得自己对。
  421|  3. 结构原因：Postgres 里根本没有 messages 表（001_initial_schema.sql 只有 sessions，没有 session_messages）。对话消息只存在 Redis 的 session JSON 里，而 Redis 那份是给模型用、不是给前端用的。
  422|  4. 业界对照：OpenAI conversations API 的 items 是持久的、可分页的、和模型输入同一份；这里前端历史与模型上下文是两套数据、两条读路径、两种粒度，一旦 Redis 过期就只剩任务级摘要。
  423| */
  424| // GetSessionHistory handles GET /api/v1/sessions/{sessionId}/history
  425| // GetSessionHistory 处理 GET /api/v1/sessions/{sessionId}/history
  426| func (h *SessionHandler) GetSessionHistory(w http.ResponseWriter, r *http.Request) {
  427| 	ctx := r.Context()
  428| 
  429| 	// Get user context from auth middleware
  430| 	// 从 auth 中间件取出用户 context
  431| 	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
  432| 	if !ok {

### B45 L771-775 ['[CH09]'] standalone=True
  771| 	/*
  772| 		[CH09][→下一站] 一轮里的细节全部来自 event_logs，按 workflow_id IN (...) 一次性捞回，再把 LLM_PARTIAL 排掉——那是流式增量，一条回复能有上百条。
  773| 		 1. 这里有个隐含依赖：event_logs 的写入是异步批量的（streaming/manager.go 的 persistWorker），任务刚结束时可能还没落库，前端立刻刷新会看到这一轮 events 是空的、final_output 只能靠 result 兜。
  774| 		 2. 下一站：go/orchestrator/internal/workflows/orchestrator_router.go —— 换到写路径。前端读的是 DB，模型读的是 Redis；Redis 里的 history 是在提交任务时被取出来塞进 workflow 的。
  775| 	*/
  776| 	// Build IN clause for workflows
  777| 	// 为 workflow 构建 IN 条件
  778| 	wfIDs := make([]string, 0, len(turnRows))
  779| 	for _, t := range turnRows {
  780| 		wfIDs = append(wfIDs, t.WorkflowID)
  781| 	}
  782| 
  783| 	// Map of workflow_id -> []Event
  784| 	// workflow_id -> []Event 的映射

### B46 L857-863 ['[CH09]'] standalone=True
  857| 		/*
  858| 			[CH09][★核心] 「第几轮」这个概念不在任何表里，是查出来的：task_executions 每行算一轮，按 started_at 排序，再把这个 workflow 的 event_logs 挂上去。
  859| 			 1. 机制：先分页取 turnRows（limit 默认 10，最大 100，offset 按轮），再用 sqlx.In 把这些 workflow_id 一次性查 event_logs（排除 LLM_PARTIAL），在内存里按 workflow_id 分桶。
  860| 			 2. 字段拼装：user_query 取 task_executions.query；final_output 先取 result，为空则回退到该轮第一条 LLM_OUTPUT 的 message，并显式排除 agent_id=title_generator（它的输出是标题不是答案）。
  861| 			 3. 上限：单次请求事件总数封顶 5000，超了直接 413 并提示减小 limit——因为事件是整轮全量返回的，没有二级分页。
  862| 			 4. 状态落点：这个接口完全是读时组装，没有物化的 turns 表。所以「历史」的排序、轮次编号、最终答案都依赖 event_logs 没丢、task_executions 有行；两者任一缺失，前端就少一轮或空一轮。
  863| 		*/
  864| 		// Final output fallback: result -> first LLM_OUTPUT message -> ""
  865| 		// Exclude title_generator agent as its output is the session title, not task result
  866| 		// 最终输出兜底顺序：result → 首条 LLM_OUTPUT 消息 → 空串；排除 title_generator agent，它的输出是 session 标题而非 task 结果。
  867| 		final := strings.TrimSpace(t.Result.String)
  868| 		if final == "" {
  869| 			for _, e := range evs {
  870| 				if e.Type == "LLM_OUTPUT" && strings.TrimSpace(e.Message) != "" && e.AgentID != "title_generator" {
  871| 					final = e.Message
  872| 					break

### B47 L1376-1380 ['[CH09]'] standalone=True
 1376| 	/*
 1377| 		[CH09][跳过] 改标题这段的主体是清洗：先 TrimSpace，再按 rune 剔掉控制字符、零宽空格、BOM，最后限制 60 个字符。
 1378| 		 1. 值得记的只有两个数：60 是硬上限（与 activities/session_title.go 的 maxTitleLength 一致），超了返回 400 而不是截断；空标题也返回 400。
 1379| 		 2. 其余（strings.Map 的实现、二次 TrimSpace 校验）照表扫过即可，没有业务语义。
 1380| 	*/
 1381| 	title = strings.Map(func(r rune) rune {
 1382| 		if unicode.IsControl(r) || r == '\u200B' || r == '\uFEFF' {
 1383| 			return -1 // Remove control characters, zero-width space, and BOM 注：移除控制字符、零宽空格与 BOM
 1384| 		}
 1385| 		return r
 1386| 	}, title)
 1387| 
 1388| 	// Re-check after sanitization
 1389| 	// 清洗后重新校验

### B48 L1660-1664 ['[CH09]'] standalone=True
 1660| /*
 1661| [CH09][跳过] 删会话时顺带清沙箱工作区：POST 到 firecracker-executor 的 /workspace/cleanup，30 秒超时，失败只 Warn。
 1662|  1. 值得记的边界：workspace 目录名用的是 external_id（有的话），不是 sessions.id；路径要过 buildWorkspacePath 防穿越，校验失败就跳过清理而不是让删除失败。
 1663|  2. 整段可以跳过——它不影响会话数据，最坏情况是磁盘上留一份目录，等 cron 再扫。
 1664| */
 1665| func (h *SessionHandler) cleanupWorkspace(ctx context.Context, sessionID, workspacePath string) error {
 1666| 	reqBody, err := json.Marshal(map[string]string{
 1667| 		"session_id":     sessionID,
 1668| 		"workspace_path": workspacePath,
 1669| 	})
 1670| 	if err != nil {
 1671| 		return fmt.Errorf("failed to marshal request: %w", err)
 1672| 	}
 1673| 

## go/orchestrator/cmd/gateway/internal/handlers/memory.go  (5 blocks)  SG2 marks: 26:gw2.memory-default-dir

### B49 L43-49 ['[CH08]'] standalone=True
   43| /*
   44| [CH08][导读] 231 行两个端点，是磁盘记忆唯一对外的窗口；它读的是 /tmp/shannon-users/<uid>/memory/，和 Qdrant 没有任何关系。
   45|  1. 角色：ListMemoryFiles 列目录（GET /api/v1/memory/files），DownloadMemoryFile 取单个文件（GET /api/v1/memory/files/{path...}），路由挂在 cmd/gateway/main.go:615 与 :629。
   46|  2. 必看：user_id 只来自 auth.UserContext（memory.go:42-48）、目录不存在返回空列表而不是 404（:84-89）、下载路径的三重校验（:135、:162-177）。
   47|  3. 可跳过：FileInfo/ListFilesResponse/DownloadResponse 三个结构体，它们复用 workspace.go 的定义，字段与前端契约一致。
   48|  4. 上下游：上游浏览器 → 网关鉴权中间件 → 本文件 → 下游 os.ReadDir / os.ReadFile 读挂载卷 shannon-users。
   49| */
   50| func (h *MemoryHandler) ListMemoryFiles(w http.ResponseWriter, r *http.Request) {
   51| 	ctx := r.Context()
   52| 	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
   53| 	if !ok {
   54| 		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
   55| 		return
   56| 	}
   57| 
   58| 	/*

### B50 L58-64 ['[CH08]'] standalone=True
   58| 	/*
   59| 		[CH08][★核心] 用户隔离靠一行：user_id 只从 token 解出来的 UserContext 拿，URL 里没有任何用户标识可传——这是这套 API 唯一正确的设计决定。
   60| 		 1. 机制：之后所有路径都是 filepath.Join(memoryBaseDir, userID, "memory")，再 Abs 后用前缀比较确认没逃出基目录（memory.go:67-80）；user_id 本身再过一次 validateMemoryUserID（:52）。
   61| 		 2. 纵深防御的层次：UUID 格式本身不含 / 和 ..，但代码仍按「格式可能变」来校验（:226-230 直接复用 workspace 的 session 校验）；基目录比较则防的是拼接逻辑出错。
   62| 		 3. 与抽取端的对称性：写入端用 validUserID（memory_extract.go:62）限制为字母数字加 -_，读取端用同一套字符集；两端不一致就会出现「写得进去但读不出来」的目录。
   63| 		 4. 状态落点：只读，不产生任何状态；连访问日志都只是 logger.Info（:60-63、:149-152）。
   64| 	*/
   65| 	userID := userCtx.UserID.String()
   66| 
   67| 	// Validate user_id for filesystem safety (UUID format is always safe, but defense in depth)
   68| 	// 校验 user_id 以保证文件系统安全（UUID 格式本身安全，这里是纵深防御）。
   69| 	if err := validateMemoryUserID(userID); err != nil {
   70| 		h.logger.Error("Invalid user_id from auth context", zap.String("user_id", userID), zap.Error(err))
   71| 		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
   72| 		return
   73| 	}

### B51 L164-168 ['[CH08]'] standalone=True
  164| 	/*
  165| 		[CH08][→下一站] 下载端点的目录拼接在第二次出现的位置（memory.go:147），与列表端点完全一致；两个端点共用一套路径规则。
  166| 		 1. 磁盘这条线到此闭环：写入只有 ExtractMemoryActivity 一条（外加沙箱内 agent 自己写），读出是沙箱挂载加这两个 HTTP 端点，中间没有数据库。
  167| 		 2. 下一站：go/orchestrator/internal/activities/supervisor_memory.go —— 第三套东西：看起来像「记忆」，其实是每次调用现算的策略视图，背后是 Qdrant 加 agent_executions 聚合。
  168| 	*/
  169| 	memoryDir := filepath.Join(h.memoryBaseDir, userID, "memory")
  170| 
  171| 	h.logger.Info("Downloading memory file",
  172| 		zap.String("user_id", userID),
  173| 		zap.String("file_path", filePath),
  174| 	)
  175| 
  176| 	// Reuse the workspace download pattern (text vs binary, path escape checks)
  177| 	// 复用 workspace 的下载逻辑（区分文本/二进制、路径逃逸检查）。

### B52 L178-184 ['[CH08]'] standalone=True
  178| 	/*
  179| 		[CH08][!坑点] 下载端点不限制扩展名、不限制大小：MEMORY.md、triples.jsonl、以及 agent 自己写进 /memory 的任何文件都能整份读进内存再回包。
  180| 		 1. 触发条件：目录里出现大文件即可——沙箱内 agent 可以往 /memory 写（rust/agent-core/src/sandbox_service.rs:399，单用户配额 10MB），抽取路径写 markdown 没有配额。
  181| 		 2. 后果一：os.ReadFile 全量读入（memory.go:198），10MB 文件会变成进程内 10MB 加 base64 后的 13MB 字符串（:213），同时打给客户端；并发几个请求就是内存峰值。
  182| 		 3. 后果二：二进制走 base64、文本走原文（:210-214），响应是 JSON 而非流式，前端拿到的是「文件内容字符串」而不是文件——大文件既慢又占内存。
  183| 		 4. 业界对照：对象存储的下载接口一定是流式加 Range 加大小上限；这里是把文件系统当 KV 读。规避：加扩展名白名单（.md/.jsonl）、加大小上限、改成 io.Copy 流式返回。
  184| 	*/
  185| 	h.downloadFileFromDir(w, memoryDir, filePath)
  186| }
  187| 
  188| // downloadFileFromDir reads a file from a directory with security checks.
  189| // downloadFileFromDir 在带安全检查的前提下从目录读取文件。
  190| func (h *MemoryHandler) downloadFileFromDir(w http.ResponseWriter, baseDir, filePath string) {
  191| 	fullPath := filepath.Join(baseDir, filePath)
  192| 
  193| 	absPath, err := filepath.Abs(fullPath)

### B53 L255-259 ['[CH08]'] standalone=True
  255| /*
  256| [CH08][跳过] 这个函数只有一行转发：validateWorkspaceSessionID(userID)，字符集与 workspace 的 session_id 共用一套。
  257|  1. 记住结论即可：它挡的是路径字符，不挡越权；越权防护在前面那一步（user_id 来自 token）。
  258|  2. 想改规则只有一处：workspace.go 里的 validateWorkspaceSessionID，改它会同时影响 workspace 与 memory 两个模块。
  259| */
  260| func validateMemoryUserID(userID string) error {
  261| 	// UUIDs from auth context are always safe (hex + hyphens),
  262| 	// but validate defensively in case format changes.
  263| 	// auth context 里的 UUID 本身安全（十六进制 + 连字符），仍做防御性校验以防格式变化。
  264| 	return validateWorkspaceSessionID(userID)
  265| }
  266| 

## go/orchestrator/cmd/gateway/internal/middleware/ratelimit.go  (12 blocks)  SG2 marks: 271:gw2.ratelimit-utc-day

### B54 L1-7 ['[CH24]'] standalone=True
    1| /*
    2| [CH24][导读] 网关的配额闸门：按身份选档位，按三个时间窗口计数，超了就返回 429。
    3|  1. 角色：挂在认证之后、业务 handler 之前，读认证中间件放进 ctx 的用户上下文；它自己不认识 token。
    4|  2. 必看：限流 key 怎么选（按 key 还是按人）、三个窗口如何各自计数、Redis 出错时的默认动作。
    5|  3. 可跳过：默认档位表与配置文件加载，那些只是数值。
    6|  4. 上下游：上游是 auth 中间件与 Redis，下游是 429 响应与配额头；它不改写请求，也不参与业务重试。
    7| */
    8| /*
    9| [CH26][导读] 这是本章唯一真正会在请求前拦人的地方，也是「配额隔离」这个问题最接近落地的实现。
   10|  1. 角色：按三个时间窗口给每个主体计数，超限返回 429 并带重试时间；档位来自租户套餐，计数对象却是用户。
   11|  2. 必看：桶的键是怎么拼的、档位从哪来、以及取不到租户时的处理。
   12|  3. 可跳过：配置加载、响应头拼装与那个只返回错误的占位处理器，它们是接线细节。
   13|  4. 上下游：上游是认证中间件写进上下文的身份与套餐，下游是 Redis 里的计数器与所有业务路由。
   14| */
   15| package middleware
   16| 

### B55 L8-14 ['[CH26]'] standalone=True
    8| /*
    9| [CH26][导读] 这是本章唯一真正会在请求前拦人的地方，也是「配额隔离」这个问题最接近落地的实现。
   10|  1. 角色：按三个时间窗口给每个主体计数，超限返回 429 并带重试时间；档位来自租户套餐，计数对象却是用户。
   11|  2. 必看：桶的键是怎么拼的、档位从哪来、以及取不到租户时的处理。
   12|  3. 可跳过：配置加载、响应头拼装与那个只返回错误的占位处理器，它们是接线细节。
   13|  4. 上下游：上游是认证中间件写进上下文的身份与套餐，下游是 Redis 里的计数器与所有业务路由。
   14| */
   15| package middleware
   16| 
   17| import (
   18| 	"context"
   19| 	"encoding/json"
   20| 	"fmt"
   21| 	"net/http"
   22| 	"os"
   23| 	"time"

### B56 L63-67 ['[CH24]'] standalone=True
   63| /*
   64| [CH24][跳过] 此处到 `LoadRateLimitConfig` 之前是五档默认配额表，纯数值，阅读时直接跳过。
   65|  1. 只有一处值得记：档位名与租户套餐、API key 档位共用一套字符串，改名字要三处一起改。
   66|  2. 跳过它不影响理解限流怎么计数、怎么拒绝。
   67| */
   68| func DefaultRateLimitConfig() *RateLimitConfig {
   69| 	return &RateLimitConfig{
   70| 		Tiers: map[string]TierLimits{
   71| 			"free":       {RequestsPerMinute: 60, RequestsPerHour: 1000, RequestsPerDay: 10000},
   72| 			"pro":        {RequestsPerMinute: 200, RequestsPerHour: 5000, RequestsPerDay: 50000},
   73| 			"max":        {RequestsPerMinute: 300, RequestsPerHour: 10000, RequestsPerDay: 100000},
   74| 			"enterprise": {RequestsPerMinute: 500, RequestsPerHour: 20000, RequestsPerDay: 200000},
   75| 			"admin":      {RequestsPerMinute: 1000, RequestsPerHour: 100000, RequestsPerDay: 1000000},
   76| 		},

### B57 L133-137 ['[CH24]'] standalone=True
  133| 		/*
  134| 			[CH24][→下一站] 限流能工作的前提是认证中间件已经把身份放进了 ctx，这里就是两条链的接缝。
  135| 			 1. 下一站：go/orchestrator/internal/auth/middleware.go :: HTTPMiddleware ｜ 跨边界字段变化：Authorization / X-API-Key → UserContext{UserID, TenantID, APIKeyID, APIKeyTier, TenantPlan}。
  136| 			 2. 注意这里取不到上下文时是 401 而不是跳过：路由装配顺序错了（限流挂在认证前面）会表现为全部请求 401，而不是限流失效。
  137| 		*/
  138| 		userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
  139| 		if !ok {
  140| 			rl.logger.Warn("Rate limit check: missing user context",
  141| 				zap.String("path", r.URL.Path))
  142| 			rl.sendUnauthorizedError(w, "Authentication required")
  143| 			return
  144| 		}
  145| 
  146| 		// Reject if tenant_id is missing (prevents bypass)

### B58 L147-152 ['[CH26]'] standalone=True
  147| 		/*
  148| 			[CH26][!避坑] 取不到租户时最省事的写法是「当成免费档继续走」，那等于给所有身份异常的请求发一张不限次的通行证。
  149| 			 1. 这段的处理是直接拒绝：身份缺失、租户为空都返回未认证，连档位都不去猜。
  150| 			 2. 避开的是降级成提权：中间件顺序错、配置缺失、开发模式残留，任何一种都会让请求落到默认档，而默认档通常是最宽松的那个。
  151| 			 3. 代价是这类请求在监控上表现为 401 陡增，需要能区分「用户没登录」与「中间件接错了」——两者都长这样。
  152| 		*/
  153| 		if userCtx.TenantID == uuid.Nil {
  154| 			rl.logger.Warn("Rate limit check: missing tenant_id",
  155| 				zap.String("user_id", userCtx.UserID.String()),
  156| 				zap.String("path", r.URL.Path))
  157| 			rl.sendUnauthorizedError(w, "Tenant context required")
  158| 			return
  159| 		}
  160| 
  161| 		// Determine rate limit key and tier

### B59 L167-172 ['[CH24]'] standalone=True
  167| 			/*
  168| 				[CH24][★核心] 限流的第一层决策是「按谁计数」：用 API key 调的按 key 分桶，用 JWT 调的按用户分桶。
  169| 				 1. 这样分的原因：一把 key 可能被一个团队的多个成员共用，按用户分会把同一份配额算到不同人头上；而网页登录没有 key 概念，只能按人。
  170| 				 2. 档位不来自 key 本身，而是 key 上记录的档位或租户套餐，空值兜底为 free——也就是说提权发生在数据层，不在这段代码里。
  171| 				 3. 状态归属：计数落在 Redis 的固定窗口 key 里，网关副本之间共享；副本重启不影响已用量，窗口到期自动清零。
  172| 			*/
  173| 			rateLimitKey = fmt.Sprintf("ratelimit:key:%s", userCtx.APIKeyID.String())
  174| 			tier = userCtx.APIKeyTier
  175| 		} else {
  176| 			// Per-user rate limiting for JWT auth
  177| 			/*
  178| 				[CH26][★核心] 计数桶按用户切，档位按租户给：这是一个刻意的不对称，也是本章最容易被误读的一段。
  179| 				 1. 效果是「租户套餐决定每人多少」，而不是「整个租户一共多少」：同一个租户下十个用户，实际可用额度是套餐的十倍；API key 那条路更细，按每个 key 单独计。
  180| 				 2. 这么设计的收益是公平性与实现简单：不需要为租户维护共享计数器，单用户的突发不会影响同事；限流键也天然分散，Redis 上没有热点。
  181| 				 3. 代价是租户级的总量控制完全缺失：想做「这个客户每月最多这么多」必须另建一层按租户的聚合计数，而这一层在本仓不存在。

### B60 L177-182 ['[CH26]'] standalone=True
  177| 			/*
  178| 				[CH26][★核心] 计数桶按用户切，档位按租户给：这是一个刻意的不对称，也是本章最容易被误读的一段。
  179| 				 1. 效果是「租户套餐决定每人多少」，而不是「整个租户一共多少」：同一个租户下十个用户，实际可用额度是套餐的十倍；API key 那条路更细，按每个 key 单独计。
  180| 				 2. 这么设计的收益是公平性与实现简单：不需要为租户维护共享计数器，单用户的突发不会影响同事；限流键也天然分散，Redis 上没有热点。
  181| 				 3. 代价是租户级的总量控制完全缺失：想做「这个客户每月最多这么多」必须另建一层按租户的聚合计数，而这一层在本仓不存在。
  182| 			*/
  183| 			rateLimitKey = fmt.Sprintf("ratelimit:user:%s", userCtx.UserID.String())
  184| 			tier = userCtx.TenantPlan
  185| 		}
  186| 
  187| 		// Default to "free" tier if not set
  188| 		if tier == "" {
  189| 			tier = "free"
  190| 		}
  191| 

### B61 L223-227 ['[CH26]'] standalone=True
  223| /*
  224| [CH26][→下一站] 档位到限额的映射在这里收口，默认值写死在代码里，配置文件可以覆盖；这是「按套餐分层」的最后一步。
  225|  1. 下一站：go/orchestrator/internal/budget/manager.go :: CheckBudget ｜ 跨边界字段变化：租户套餐 → 用户/会话预算——注意这一跳里没有任何租户字段，预算管理器全文件不认识租户。
  226|  2. 由此可以回答本章的配额问题：请求次数按用户限、token 预算按会话限、月度 token 额度只写在表里没人执行；三段各管各的，没有一层在做「整个租户还剩多少」。
  227| */
  228| func (rl *RateLimiter) getLimitsForTier(tier string) TierLimits {
  229| 	if limits, ok := rl.config.Tiers[tier]; ok {
  230| 		return limits
  231| 	}
  232| 	// Fall back to free tier
  233| 	if limits, ok := rl.config.Tiers["free"]; ok {
  234| 		return limits
  235| 	}
  236| 	// Ultimate fallback

### B62 L245-250 ['[CH24]'] standalone=True
  245| /*
  246| [CH24][★核心] 三个窗口是并列的硬约束，不是「分钟超了才看小时」的短路判断。
  247|  1. 实现：每个窗口用自己的起点做 key，先自增再设过期，然后拿返回值与该窗口上限比较；任一窗口越界就返回 429，并带上那个窗口的名字。
  248|  2. 顺序的副作用：计数发生在判断之前，但任一处越界就立即返回，排在后面的窗口不再计数。所以分钟超限的请求不会消耗小时/天配额，只有小时超限时分钟计数已经被加上——不存在「打爆分钟就烧掉日配额」。
  249|  3. 收益：固定窗口实现便宜、可预测，跨副本一致；代价是窗口边界处的突刺，以及没有平滑速率。
  250| */
  251| func (rl *RateLimiter) checkAllWindows(ctx context.Context, baseKey string, limits TierLimits) (allowed bool, info RateLimitInfo) {
  252| 	now := time.Now()
  253| 
  254| 	// Define windows to check
  255| 	windows := []struct {
  256| 		name     string
  257| 		duration time.Duration
  258| 		limit    int
  259| 	}{

### B63 L283-288 ['[CH24]'] standalone=True
  283| 			/*
  284| 				[CH24][!避坑] Redis 报错时限流选择放行，只留一条 Error 日志。
  285| 				 1. 平时容易写成「检查失败就拒绝」，看似安全，实际是把缓存故障放大成全站不可用——限流器成了单点。
  286| 				 2. 这里的取舍很明确：限流是保护后端的手段，不是身份判断；基础设施坏了的时候，宁可让请求过去，也不能让所有用户一起 429。
  287| 				 3. 配套的是另一边更严：拿不到用户或租户直接 401。两处默认值相反，判据是「这次失败是否说明调用方不可信」。
  288| 			*/
  289| 			/*
  290| 				[CH26][!避坑] 限流器跑在所有业务请求的前面，它自己一旦变成强依赖，Redis 抖一下就会把整个网关拖垮。
  291| 				 1. 这段在计数失败时选择跳过这个窗口、继续往下走，只留一条错误日志——也就是故障期限流失效，而不是拒绝服务。
  292| 				 2. 收益是把「保护组件」从单点变成旁路：它坏了最坏结果是限流失效，不是全站 429。
  293| 				 3. 代价要显式认下来：这段时间里没有超额保护，事后也补不回来；所以这条路径的日志必须能被单独告警，否则等于悄悄关掉了限流。
  294| 			*/
  295| 			continue // Fail open on Redis errors
  296| 		}
  297| 

### B64 L289-294 ['[CH26]'] standalone=True
  289| 			/*
  290| 				[CH26][!避坑] 限流器跑在所有业务请求的前面，它自己一旦变成强依赖，Redis 抖一下就会把整个网关拖垮。
  291| 				 1. 这段在计数失败时选择跳过这个窗口、继续往下走，只留一条错误日志——也就是故障期限流失效，而不是拒绝服务。
  292| 				 2. 收益是把「保护组件」从单点变成旁路：它坏了最坏结果是限流失效，不是全站 429。
  293| 				 3. 代价要显式认下来：这段时间里没有超额保护，事后也补不回来；所以这条路径的日志必须能被单独告警，否则等于悄悄关掉了限流。
  294| 			*/
  295| 			continue // Fail open on Redis errors
  296| 		}
  297| 
  298| 		remaining := max(window.limit-int(count), 0)
  299| 
  300| 		// Update info based on window
  301| 		switch window.name {
  302| 		case "minute":
  303| 			info.RemainingMinute = remaining

### B65 L369-372 ['[CH26]'] standalone=True
  369| /*
  370| [CH26][跳过] 此处到文件末尾是占位处理器与配置读取函数，阅读时直接跳过。
  371|  1. 占位实现无条件返回限流错误，是为了让这个类型满足处理器接口却不会被误挂到路由上；配置读取只在构造时用一次。
  372| */
  373| func (rl *RateLimiter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
  374| 	rl.sendRateLimitError(w, "minute")
  375| }
  376| 
  377| // GetConfig returns the rate limit configuration (for testing/debugging)
  378| func (rl *RateLimiter) GetConfig() *RateLimitConfig {
  379| 	return rl.config
  380| }
  381| 

## go/orchestrator/cmd/gateway/internal/middleware/auth.go  (0 blocks)  SG2 marks: 170:gw.query-token-scope, 238:gw2.auth-token-prefix

## go/orchestrator/cmd/gateway/internal/openai/session.go  (5 blocks)  SG2 marks: 167:gw2.openai-session-error-swallow

### B66 L84-88 ['[CH09]'] standalone=True
   84| /*
   85| [CH09][跳过] 后台 touch worker：从 50 容量的 channel 里取 session id，读出来、LastUsedAt 设成现在、MessageCount 加一、SET 回去，TTL 重置成 24 小时。
   86|  1. 队列满就 Debug 日志丢弃；set 的 error 直接不处理。所以 message_count 是个近似值，也没人会读它做判断。
   87|  2. 整段可以跳过：它不影响会话解析结果，也不影响历史内容。唯一值得注意的是它会把 TTL 续回 24 小时——活跃会话的映射不会过期。
   88| */
   89| func (sm *SessionManager) touchWorker() {
   90| 	for {
   91| 		select {
   92| 		case req := <-sm.touchCh:
   93| 			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
   94| 			sm.doTouchSession(ctx, req.sessionID)
   95| 			cancel()
   96| 		case <-sm.stopCh:
   97| 			return

### B67 L134-140 ['[CH09]'] standalone=True
  134| /*
  135| [CH09][导读] OpenAI 兼容层的 session 只做一件事：把「一个 OpenAI 客户端」映射到「一个 Shannon session ID」。它自己不存对话。
  136|  1. 角色：读 X-Session-ID，没有就从请求内容推导一个；查 Redis 的 openai:session:<sid> 拿映射；发现归属不符就新建一个并标记 collision。
  137|  2. 必看：deriveSessionID（userID + system 前 200 字 + 首条 user 前 100 字的 sha256 前 16 位）、getOrCreateSession（shannon-<userID>-<sid> 这个拼接）、TTL 24 小时。
  138|  3. 可跳过：touchWorker 与 enqueueTouchSession 的有界队列——只更新 last_used_at 和 message_count，丢了不影响任何一轮对话。
  139|  4. 上下游：上游 /v1/chat/completions 的 handler → 本文件 → 下游 translator 把 ShannonSession 填进 SubmitTaskRequest.metadata.session_id。
  140| */
  141| func (sm *SessionManager) ResolveSession(
  142| 	ctx context.Context,
  143| 	providedSessionID string,
  144| 	userID, tenantID string,
  145| 	req *ChatCompletionRequest,
  146| ) (*SessionResult, error) {
  147| 	result := &SessionResult{}
  148| 
  149| 	// Case 1: No session provided - derive from request

### B68 L255-261 ['[CH09]'] standalone=True
  255| 	/*
  256| 		[CH09][★核心] 没带 X-Session-ID 时，会话 ID 是从请求内容算出来的：userID + system 消息前 200 字 + 第一条 user 消息前 100 字，sha256 取前 16 个十六进制字符，加前缀 oai-。
  257| 		 1. 效果：同一个用户、同样的开场白，每次请求都落到同一个会话——客户端什么都不用做就有了多轮记忆。换一句开场白就是一个新会话，哪怕问的是同一件事。
  258| 		 2. 代价：会话边界由「前 100 个字」决定，非常脆。用户在第一次请求里多打一个空格、或者 system prompt 带时间戳，会话就分裂成两个，历史全丢，而客户端不会收到任何提示。
  259| 		 3. 为什么这么设计：OpenAI 的 /v1/chat/completions 是无状态的，客户端每次都把完整 messages 发上来；服务端如果严格照做就该无状态。这里想要「有记忆」又不想改协议，只能靠内容指纹猜。
  260| 		 4. 业界对照：OpenAI 的 Responses API 用 previous_response_id 显式串接，Anthropic 要求客户端每次带全量 messages。两种都让调用方明确表达「这是不是同一段对话」，而内容哈希是猜。
  261| 	*/
  262| 	hash := hex.EncodeToString(h.Sum(nil))[:16]
  263| 	return "oai-" + hash
  264| }
  265| 
  266| // generateSessionID creates a new unique session ID
  267| // generateSessionID 生成新的唯一 session ID
  268| func (sm *SessionManager) generateSessionID() string {
  269| 	return "oai-" + uuid.New().String()[:8]
  270| }

### B69 L295-299 ['[CH09]'] standalone=True
  295| 	/*
  296| 		[CH09][→下一站] 两层 session 的全部关系就是这一行字符串：shannon-<userID>-<openaiSessionID>。它不是一个已存在的会话，只是一个 ID。
  297| 		 1. 这个 ID 不是 UUID，所以 orchestrator 建 sessions 行时会走「生成内部 UUID、把 external_id 塞进 context」那条分支；之后所有按 external_id 的查找都靠它。同一段对话在 Redis 是 session:shannon-xxx、在 PG 是另一个 UUID 加 context.external_id。
  298| 		 2. 下一站：python/llm-service/llm_service/api/agent.py —— 历史最终变成模型输入的地方。看那串「role: content」怎么被解析回 messages，以及 system 消息去哪了。
  299| 	*/
  300| 	shannonSID = fmt.Sprintf("shannon-%s-%s", userID, sessionID)
  301| 	info = &SessionInfo{
  302| 		SessionID:    sessionID,
  303| 		UserID:       userID,
  304| 		TenantID:     tenantID,
  305| 		ShannonSID:   shannonSID,
  306| 		CreatedAt:    time.Now(),
  307| 		LastUsedAt:   time.Now(),
  308| 		MessageCount: 0,

### B70 L323-329 ['[CH09]'] standalone=True
  323| 	/*
  324| 		[CH09][!坑点] 映射表 TTL 24 小时，而它指向的 Shannon session 是 30 天。两个过期时间各自独立，中间那 29 天是一条走不回去的路。
  325| 		 1. 触发条件：客户端隔了一天半再用同一个 X-Session-ID 请求。映射 key 已过期，getSessionInfo 返回 nil，代码走「session 不存在——用提供的 ID 新建」分支，重新拼一个 shannon-<user>-<sid>。
  326| 		 2. 后果：拼出来的 Shannon ID 和一天前完全一样（纯字符串拼接，没有随机成分），所以 Redis 里那份 30 天的 session 其实还在，历史居然接上了。真正丢的是 last_used_at / message_count 这些统计，以及「这是一个新会话」的判断。
  327| 		 3. 反过来更糟的情况：客户端不带 X-Session-ID，靠内容哈希推导。改了开场白就是新会话；TTL 到期后同一个哈希又会重新创建映射，但指向的 Shannon session 还在——两个不同时期的对话被接成一段。
  328| 		 4. 规避：让映射 TTL 不短于会话 TTL，或者在映射里存 Shannon 创建时间，重建时判断是否复用；最简单的做法是要求客户端显式带 X-Session-ID 并在响应头回写（现在只在新建/冲突时才回写）。
  329| 	*/
  330| 	if err := sm.redis.Set(ctx, key, data, sm.ttl).Err(); err != nil {
  331| 		return "", false, fmt.Errorf("failed to store session: %w", err)
  332| 	}
  333| 
  334| 	sm.logger.Debug("Created new OpenAI session",
  335| 		zap.String("session_id", sessionID),
  336| 		zap.String("shannon_sid", shannonSID),
  337| 		zap.String("user_id", userID),
  338| 	)

## go/orchestrator/cmd/gateway/internal/proxy/streaming.go  (4 blocks)  SG2 marks: 28:gw2.proxy-no-errorhandler, 44:stream.proxy-role

### B71 L51-57 ['[CH06]'] standalone=True
   51| 		/*
   52| 			[CH06][导读] 网关不生产也不理解事件：它只改路径、摘掉 query 里的凭证、把 flush 拉到最急——SSE 能不能实时，一半取决于这里的 FlushInterval。
   53| 			 1. 角色：浏览器与 admin server 之间的透明管道，专服 SSE 与 /blob/ 两类请求。鉴权在 main.go 的 authMiddleware 就做完了，这里只负责削掉 /api/v1 前缀再转发。
   54| 			 2. 必看：Director（路径改写加 token/api_key 剥离，注意剥的是 query——EventSource 不能自定义 header，凭证只能放 URL）、ModifyResponse（对 text/event-stream 补 no-cache 与 X-Accel-Buffering，最后一头是给 nginx 看的）、FlushInterval = -1（SSE 实时性总开关，改成任何正数就退化成攒批下发）。
   55| 			 3. 可跳过：从 isWebSocketRequest 到文件尾整段跳过——handleWebSocket 只是把请求原样交给同一个 ReverseProxy，没有任何 WebSocket 专属逻辑，名字比实现大。
   56| 			 4. 上下游：上游 cmd/gateway/main.go 的 /api/v1/stream/sse 与 GET /api/v1/blob/ 路由 → 本文件 → 下游 httpapi/streaming.go::handleSSE 与 ::handleBlobFetch。
   57| 		*/
   58| 		req.URL.Path = strings.Replace(req.URL.Path, "/api/v1/stream", "/stream", 1)
   59| 		req.URL.Path = strings.Replace(req.URL.Path, "/api/v1/blob", "/blob", 1)
   60| 
   61| 		// Don't forward auth query params upstream (they may appear in logs).
   62| 		// Gateway auth middleware validates them before proxying.
   63| 		// 不要把 auth query 参数转发到上游（它们可能进入日志）；gateway 的 auth middleware 在代理前已完成校验。
   64| 		q := req.URL.Query()
   65| 		changed := false
   66| 		/*

### B72 L66-70 ['[CH06]'] standalone=True
   66| 		/*
   67| 			[CH06][→下一站] 这里把 token 与 api_key 从 query 里删掉再转发，理由是可能进日志——鉴权已在网关中间件完成，上游不需要也不该看到。
   68| 			 1. 注意它删的是 query，不是 header：Authorization 头会原样透传。EventSource 不能自定义 header，所以浏览器只能把凭证放 query，这个剥离就是为 EventSource 兜底。
   69| 			 2. 下一站：go/orchestrator/internal/httpapi/streaming.go —— 代理把请求送到之后，真正决定从哪条消息开始推的逻辑在那边。
   70| 		*/
   71| 		if q.Has("token") {
   72| 			q.Del("token")
   73| 			changed = true
   74| 		}
   75| 		if q.Has("api_key") {
   76| 			q.Del("api_key")
   77| 			changed = true
   78| 		}
   79| 		if changed {

### B73 L114-120 ['[CH06]'] standalone=True
  114| 	/*
  115| 		[CH06][★核心] FlushInterval 设为 -1 是整条 SSE 链路上最关键的一行配置：负值表示每个 Write 立刻 flush，不做任何攒批。
  116| 		 1. 机制：Go 的 ReverseProxy 默认会把响应字节缓冲到一定量再写出；对普通 JSON 无所谓，对 SSE 就是事件都产生了但浏览器看不到。改成 -1 后每个事件帧独立下发，配合 admin server 侧 WriteTimeout 置 0 才能长连。
  117| 		 2. 配套改动：ModifyResponse 里对 text/event-stream 补 Cache-Control、Connection 与 X-Accel-Buffering 三个头，最后一个是给 nginx 看的，告诉它别再缓冲一层。
  118| 		 3. 代价：一帧一次系统调用，高频 LLM_PARTIAL 下 syscall 数量显著上升；这是用 CPU 换延迟的典型取舍，也是为什么高频增量事件不值得落库（见 shouldPersistEvent 对 LLM_PARTIAL 的排除）。
  119| 		 4. 业界对照：OpenAI 的流式响应同样要求中间层禁用压缩与缓冲；任何一层（CDN、nginx、服务网格）偷偷攒批，都会让实时退化成一秒一批，而客户端无从察觉。
  120| 	*/
  121| 	proxy.FlushInterval = -1 // Negative value means flush immediately 注：负值表示立即 flush
  122| 
  123| 	return sp, nil
  124| }
  125| 
  126| // ServeHTTP handles the HTTP request
  127| // ServeHTTP 处理 HTTP request
  128| func (sp *StreamingProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
  129| 	// Check if this is a WebSocket upgrade request

### B74 L143-147 ['[CH06]'] standalone=True
  143| /*
  144| [CH06][跳过] 从这里到文件尾整段可以跳过：WebSocket 分支只是把请求原样交给同一个 ReverseProxy。
  145|  1. 它没有专属握手、没有独立缓冲参数，isWebSocketRequest 只判 Upgrade 头是否等于 websocket——名字比实现大。
  146|  2. 真正影响 SSE 的只有三处，都在前面：Director 改路径与摘凭证、ModifyResponse 补三个头、FlushInterval = -1。
  147| */
  148| func (sp *StreamingProxy) isWebSocketRequest(r *http.Request) bool {
  149| 	return strings.ToLower(r.Header.Get("Upgrade")) == "websocket"
  150| }
  151| 
  152| // handleWebSocket handles WebSocket proxy
  153| func (sp *StreamingProxy) handleWebSocket(w http.ResponseWriter, r *http.Request) {
  154| 	// WebSocket requires special handling
  155| 	// For simplicity, we'll use the default proxy which handles WebSocket
  156| 	// WebSocket 需要特殊处理；为简单起见，直接使用默认 proxy（它已支持 WebSocket）。

## go/orchestrator/internal/server/service.go  (0 blocks)  SG2 marks: 138:orch2.svc-payload-trim, 186:orch2.svc-start-error-codes, 666:submit.workflow-id-expr, 809:cross.history-window, 855:orch.taskinput-build, 995:orch.mode-precedence, 1089:submit.execute-workflow, 1119:orch.db-pk, 1164:svc.watch-persist, 1171:submit.response-build, 1210:svc.status-temporal-first

## go/orchestrator/internal/registry/registry.go  (0 blocks)  SG2 marks: 113:registry.register-simple, 299:orch2.registry.literal-names, 385:orch2.registry.enterprise-not-stub

## go/orchestrator/main.go  (3 blocks)  SG2 marks: 447:orch.grpc-port-fixed, 837:orch.per-worker-registry

### B75 L51-57 ['[CH13]'] standalone=True
   51| /*
   52| [CH13][导读] 进程装配：连 Temporal、起 gRPC 与 HTTP、建一次注册表、按队列起 worker。本章只关心最后一件事，因为它决定了预算账本有几份。
   53|  1. 角色：把所有组件接起来并阻塞等退出信号；路由逻辑一行都不在这里。
   54|  2. 必看：起 worker 的那个闭包、优先级队列与单队列两条分支、注册表只建一次但注册对每个 worker 各调一次。
   55|  3. 可跳过：配置加载、数据库迁移、健康检查、优雅退出的信号处理。
   56|  4. 上下游：上游是容器启动；下游是注册表与本进程的 worker。
   57| */
   58| func main() {
   59| 	// Create a root context for background services
   60| 	// 为后台服务创建根 context
   61| 	ctx := context.Background()
   62| 	// Initialize logger
   63| 	// 初始化 logger
   64| 	logger, err := zap.NewProduction()
   65| 	if err != nil {
   66| 		log.Fatalf("Failed to initialize logger: %v", err)

### B76 L808-814 ['[CH13]'] standalone=True
  808| 		/*
  809| 			[CH13][!防学歪] 预算是「进程内计数 + 进程外流水」的混合账本：计数在内存里，流水写库，两者从不互相校正；照抄到多副本部署会直接失效。
  810| 			 1. 这样妥协的原因：为了省掉每次预检一次数据库往返，额度累计放在内存 map 里，只有用量流水落库；单进程单队列时这是划算的。
  811| 			 2. 照抄会出什么问题：四个队列 worker 就是四份计数，多副本更是各算各的——同一个用户的额度被放大若干倍，配额形同虚设；进程重启计数归零，长任务能反复透支。
  812| 			 3. 标准做法：账本放共享存储（Redis 计数器或数据库带条件的原子更新），预检与扣账走同一次原子操作，本地只留缓存。
  813| 			 4. 判断依据：凡是花掉就回不来的资源（token、额度、并发席位），计数必须与消费方同生命周期；放在进程内等于把配额交给了重启。
  814| 		*/
  815| 		orchestratorRegistry := registry.NewOrchestratorRegistry(
  816| 			registryConfig,
  817| 			logger,
  818| 			dbClient.GetDB(),
  819| 			orchestratorService.SessionManager(),
  820| 		)
  821| 
  822| 		/*
  823| 			[CH13][★核心] worker 的数量由队列数决定：默认一个队列一个 worker，开了优先级队列就是四个，每个 worker 都完整注册同一套 workflow 与活动。

### B77 L822-828 ['[CH13]'] standalone=True
  822| 		/*
  823| 			[CH13][★核心] worker 的数量由队列数决定：默认一个队列一个 worker，开了优先级队列就是四个，每个 worker 都完整注册同一套 workflow 与活动。
  824| 			 1. 机制：注册表只建一次，但注册函数对每个 worker 各调一次；注册函数内部每次都会新建一份活动集合，其中包含预算账本。
  825| 			 2. 收益：优先级隔离靠换队列名实现而不是加参数——低优先级任务堵在低优先级队列，不影响高优先级出队，灰度也靠换队列。
  826| 			 3. 代价：同一进程里的四份活动集合各自持有一份内存账本，额度计数不共享；任务被哪个队列消费，就只在那份账本上累加。
  827| 			 4. 状态：worker 的并发上限来自环境变量，默认十活动十工作流；重启后没跑完的任务由 Temporal 重新投递，但那几份账本从零开始。
  828| 		*/
  829| 		startWorker := func(queue string, actSize, wfSize int) worker.Worker {
  830| 			wk := worker.New(tClient, queue, worker.Options{
  831| 				MaxConcurrentActivityExecutionSize:     actSize,
  832| 				MaxConcurrentWorkflowTaskExecutionSize: wfSize,
  833| 			})
  834| 			if err := orchestratorRegistry.RegisterWorkflows(wk); err != nil {
  835| 				logger.Error("Failed to register workflows", zap.String("queue", queue), zap.Error(err))
  836| 			}
  837| 			// [SG2:orch.per-worker-registry] 注册表是共享的，但每个 Worker 都会各自调一次注册；优先级队列开启时会有多个 Worker。