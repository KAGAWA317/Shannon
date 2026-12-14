# SUMMARY — C.orchestrator.core / 尝试 1

任务 ID：C.orchestrator.core ｜ 角色 C ｜ 证据：`findings.jsonl`（94 条，行号已逐条回读校验）

---

## 0. 先纠正一个路径前提

任务描述写「go/orchestrator 的启动入口（cmd/ 下 main.go）」。实际不符：

- `go/orchestrator/cmd/` 下只有 `gateway/`，那是 **HTTP 网关进程**，它做的事是 `grpc.Dial(ORCHESTRATOR_GRPC)` 去连编排服务（`cmd/gateway/main.go:131-141`）。
- 编排服务真正的入口是 **`go/orchestrator/main.go`**（973 行），`server.RegisterOrchestratorServiceServer` 在 `main.go:513` 调用，`grpc.NewServer` 在 `main.go:508`，`worker.New` 在 `main.go:828`。

下文全部按 `go/orchestrator/main.go` 讲。行号为当前含 `[SG2:]` 批注的工作树，仅供定位参考。

---

## 1. 启动装配：谁先起、谁在等谁

### 1.1 顺序（自上而下，同一 goroutine）

| 步骤 | 位置 | 行为 |
|---|---|---|
| logger + 配置默认值 | 64-102 | `cfg.Load()` 失败只 Warn；`WORKFLOW_SYNTH_BYPASS_SINGLE` / `TOOL_PARALLELISM` / `ENABLE_TOOL_SELECTION` 会被反写进环境变量 |
| 模板注册表 | 104-122 | 路径来自 `TEMPLATES_PATH`，否则 `config/workflows` + 容器内 `/app/config/workflows` |
| 健康管理器 + admin HTTP | 133-169 | **先于数据库和 Temporal 启动**，失败组件不影响 `/health` 回答 |
| 数据库 | 173-200 | `db.NewClient` 失败 `Fatal`；`activities.SetGlobalDBClient` 是全局单例 |
| 配置管理器 | 206-393 | **在后台 goroutine**，成功才 `close(cfgReady)` |
| 等配置 | 397 | `<-cfgReady`，**无超时** |
| 构造 service | 414 | Temporal client 传 `nil` |
| gRPC 监听 + 注册 + Serve | 447-527 | 端口 `:50052` 硬编码 |
| Temporal client | 686-716 | 后台 goroutine，无限重试 |
| 注册表 + worker | 773-889 | 依赖 Temporal client 就绪 |

### 1.2 三个必须知道的条件

**(a) `<-cfgReady` 是一个没有超时的闸门。**
`newConfigManager` 失败、`Start` 失败、`Initialize` 失败，三条路径都只 `logger.Warn` 后 `return`，都不 `close(cfgReady)`（main.go:208-231）。主 goroutine 停在 397 行，后面的 gRPC 监听一行都执行不到。
此时 **admin HTTP 已经在 166 行 `ListenAndServe` 成功**，`/health` 会正常返回。也就是说：探活绿灯、业务端口从未打开。
后面 461 行那个带 5 秒超时的 `select` 是给认证初始化用的第二道等待，它掩盖不了 397 行的死等。

**(b) gRPC 端口不是配置项。**
`net.Listen("tcp", ":50052")`（447）没有走 `getEnvOrDefault`，没有 `ORCHESTRATOR_GRPC_PORT` 之类的变量。换端口只能改代码。
对照：admin HTTP 端口走 `HEALTH_PORT`（默认 8081）。但注意 545-549 行在服务**已经监听之后**才把 `healthPort` 重新赋成 `shCfg.Health.Port`，改动只影响后面日志和 approvals 注册时打印的数字，不影响实际监听端口；而且 `Addr` 是在 goroutine 内读这个变量，与主 goroutine 的重新赋值构成数据竞争。

**(c) 健康检查只在 HTTP 侧，gRPC 侧没有。**
`reflection.Register` 有（520），`grpc_health_v1` 没有。HTTP 侧四个路径：`/health`、`/health/ready`、`/health/live`、`/health/detailed`（`internal/health/http.go:32-35`）。
检查器注册了四个：数据库（195）、Redis（614）、Agent Core（658）、LLM 服务（667）。其中 Redis 检查器嵌在 `SessionManager().RedisWrapper() != nil` 里，会话管理器没建起来就一个都不注册。

### 1.3 Temporal client 的两段等待

```
TCP 预检：最多 60 次，DialTimeout 2s，失败 sleep 1s（690-698）
SDK Dial：for attempt := 1; ; attempt++ —— 无上限（703-711）
          退避 = min(attempt, 15) 秒
```

预检 60 次用完不管通不通都往下走，真正卡人的是 SDK Dial 的无限循环。这个 goroutine 没有 context 取消，只能随进程退出。在它成功之前，`SubmitTask` 一律返回 `Unavailable`（service.go:434）。

---

## 2. Worker 与队列：注册表建一次，注册调 N 次

**开关判定**（main.go:775）只认 `on` / `1` / `true`，大小写不敏感，其余（含空）都是单队列。

| 模式 | 队列名 | 活动/工作流并发默认 |
|---|---|---|
| 单队列 | `shannon-tasks` | `WORKER_ACT`=10 / `WORKER_WF`=10 |
| 优先级 | `shannon-tasks-critical` / `-high` / `shannon-tasks` / `-low` | 12/12、10/10、8/8、4/4 |

三个 workflow 开关在启动处硬编码为 `true`（main.go:780-782）：预算、流式、审批。配置改不动它们；配置只能改默认预算值，且 session 预算写死为任务预算的 4 倍（794）。

**关键结构**：`orchestratorRegistry` 只 `NewOrchestratorRegistry` 一次（813），但 `startWorker` 闭包里对**每个** worker 各调一次 `RegisterWorkflows` / `RegisterActivities`（832、835）。而 `RegisterActivities` 内部每次都会 `activities.NewActivities(...)` 新建一份 receiver（registry.go:134）。所以优先级模式下进程里有四份 activity 实例，各自持有自己的内存状态（预算账本就在其中）。任务被哪个队列消费，就只在那一份账本上累加。

注册失败只 `logger.Error`，worker 照样 `Run`（833-844）。后果是带着不完整注册表的 worker 会上线，症状推迟到运行期「类型未注册」。

优雅退出只 `w.Stop()` 一个 worker（main.go:903）——`w` 只保存了 normal 那个句柄（873），另外三个是 `_ =` 丢弃的，靠 `worker.InterruptCh()` 收到的信号退出。

**注册名怎么来**：`w.RegisterActivity(activities.ExecuteSimpleTask)`（registry.go:141）没有传名字，Temporal SDK 取函数值完整名字的最后一段，得到 `ExecuteSimpleTask`。workflow 侧 `ExecuteActivity` 用同一个函数值，按同一套规则生成名字，两边才对得上。一旦改成字符串别名注册，匹配就断在这里。显式命名的那些（如 `constants.SendAgentMessageActivity`）不受此影响。

`RegisterWorkflows` / `RegisterActivities` 都恒定 `return nil`，没有任何校验分支；`w.RegisterWorkflow` 本身不返回错误，重名注册会 panic。

---

## 3. SubmitTask：输入是怎么拼出来的

### 3.1 身份（458-489）

1. `auth.GetUserContext(ctx)` 成功 → 用它。
2. 唯一例外：上下文用户是默认 dev 用户 `00000000-0000-0000-0000-000000000002` 且请求带了 `userId` → 用请求里的（468）。
3. 取不到上下文 → `userID` 与 `tenantID` 都直接采信 gRPC metadata（482、488），没有二次校验。

`tenantID` 没有那个 dev 例外分支，始终跟随认证上下文。

### 3.2 会话（498-671）

- `dbSessionID`（给 Postgres）与 `runtimeSessionID`（给 Redis 与 workflow 输入）是两个变量，但**所有赋值路径都让它们相等**：别名解析（533-534）、新建（629-630）、直接取回。双变量目前是冗余，不是分流。
- `req.Metadata.sessionId` 非空时先 `GetSession`；取不到且有 DB 时按 `sessions.context->>'external_id'` 反查一次别名（523-539）。
- 归属校验：`sess.UserID != userID` → 把 `sess` 置空、强制新建，**不返回错误**（550-561）。用「上下文丢了」换「不泄漏会话是否存在」。
- Postgres 的 `CreateSession` 失败只 Warn（662-668），继续走。它只为外键完整性存在。
- 用户这一轮的消息在起 workflow **之前**写进 Redis 历史（726-736），失败只 Warn。

### 3.3 历史窗口（844-894）

优先级（每一级只在上一级结果为 0 时生效）：

1. `context.history_window_size`
2. `use_case_preset == "debugging"` → `HISTORY_WINDOW_DEBUG_MESSAGES` > 配置 `ContextWindowDebugging` > 75
3. `HISTORY_WINDOW_MESSAGES`
4. 配置 `ContextWindowDefault` > 50
5. 最后 `clamp(desiredWindow, 5, 200)`

交给 workflow 的是 `sess.GetRecentHistory(historySize)` —— 最近 N 条，不是全量。窗口按条数裁，不按 token。

### 3.4 模板与开关（795-842）

`template` / `template_version` / `disable_ai` 三个键：**labels 优先，context 补充**。
一个不对称：`disable_ai` 的 context 回退只在 labels 解析结果为 `false` 时执行，所以 labels 显式写 `false` 挡不住 context 里的 `true`。

### 3.5 TaskInput（949-963）

```
Query / UserID / TenantID / SessionID = runtimeSessionID
Context = ctxMap（已 structpb 往返一次，数字变浮点）
History = convertHistoryForWorkflow(history)
SessionCtx = sess.Context（持久 context，不是本轮 sessionContext）
RequireApproval = req.RequireApproval
ApprovalTimeout = 1800（写死 30 分钟）
Mode = ""  ← 此处留空
```

`Mode` 留空很重要：紧接着的载荷预检（980）看到的是空 Mode，`setMode` 要到 1160 之后才赋值。

`BypassSingleResult` 代码默认 `true`（969），有 provider 时以 provider 为准。provider 在 main.go:428-443 装配，优先级是：`workflowRuntime` → `shCfg.Workflow.BypassSingleResult` 覆盖 → `WORKFLOW_SYNTH_BYPASS_SINGLE` 再覆盖。

### 3.6 载荷预检（980-999）

`enforceTaskInputPayloadLimit(&input, 1536*1024)`。把整个输入序列化测体积；超限从**最老**的消息开始丢，丢到空仍超限才返回 `InvalidArgument`。
裁剪只改这一次的 `input.History`，不写回 Redis 会话；下一轮上下文变小时历史会自动变长回来。

### 3.7 路由：mode → workflowOverride → queue → wfFn

**mode 变量**（1005-1015）：只有两个来源——`req.ManualDecomposition.Mode`，或默认 `STANDARD`。请求里没有独立 mode 字段。

**队列**（1049-1095）：
- 默认 `shannon-tasks`。
- 仅当 `PRIORITY_QUEUES` 开启且 `labels.priority` 命中 `critical`/`high`/`low` 才换队列；`normal` 与非法值都落回 `shannon-tasks`（非法值还会把 `priority` 重置为 normal）。
- 开关关闭时 label 只写一条 Debug 日志，队列不变。

**workflowOverride**（1099-1111）：
- `labels.workflow` 优先，整串小写后直接用（**不 TrimSpace**，带空格会落到 default 分支被当未知值）。
- 没有 `labels.workflow` 时才看 `labels.mode`，且只识别四个词：`supervisor`、`simple` → 直接设 workflowOverride；`complex`、`standard` → 设 `forcedModeLabel`。

**wfFn 候选**（1166-1195）：

| 条件 | workflowType | wfFn | input.Mode |
|---|---|---|---|
| override = `supervisor` | SupervisorWorkflow | `workflows.SupervisorWorkflow` | `supervisor` |
| override = `simple` | SimpleTaskWorkflow | `workflows.SimpleTaskWorkflow` | `simple` |
| override = `""` 或 `dag`，且 forcedModeLabel=`complex` 或（无 label 且 mode=COMPLEX） | OrchestratorWorkflow | `workflows.OrchestratorWorkflow` | `complex` |
| 同上但非 complex | OrchestratorWorkflow | 同上 | `standard` |
| 其它任意值 | OrchestratorWorkflow | 同上 | `standard`（只 Warn） |

一个容易误判的组合：`labels.mode = "standard"` 会把 `ManualDecomposition.Mode = COMPLEX` 也压回 `standard`，因为 `forcedModeLabel` 非空后第二个条件 `forcedModeLabel == ""` 不成立。

`setMode`（1160-1164）一次写三处：`input.Mode`（给 workflow）、`modeStr`（给数据库与指标）、`memo["mode"]`（给查询侧）。

### 3.8 启动与落库（1202-1288）

```
ExecuteWorkflow(ctx, workflowOptions, wfFn, input)
  ↓ 失败 → workflowStartStatusError → 直接返回（库里没有任何记录）
  ↓ 成功
SaveTaskExecution(initial)   ← 同步，失败只 Warn
go watchAndPersist(GetID(), GetRunID())
```

`StartWorkflowOptions` 只设了三项：`ID`、`TaskQueue`、`Memo`（1150 行可能再加 `CronSchedule`）。**没有**设 WorkflowExecutionTimeout / WorkflowRunTimeout / RetryPolicy。

初始行内容：
```
ID         = uuid.New()            ← 随机，与 workflowID 无关
WorkflowID = workflowExecution.GetID()
SessionID  = dbSessionID
Mode       = modeStr               ← standard/supervisor/simple/complex
Status     = "RUNNING"
Metadata   = {"task_context": <ctxMap 的副本>}
```

注释自己承认了顺序问题（1259-1264）：先启 workflow 再写行。两步之间进程崩溃 = workflow 在跑、库里没有行，后面 `token_usage` 的外键会失败，用量与成本丢失。

### 3.9 响应各字段来源（1295-1306）

proto 只有五个字段：

| 字段 | 值 | 说明 |
|---|---|---|
| `WorkflowId` | `workflowID`（本地拼的字符串） | |
| `TaskId` | `workflowExecution.GetID()` | 正常路径下与上一行**完全相同** |
| `Status` | 常量 `STATUS_CODE_OK` | 只表示「启动请求被接受」 |
| `Message` | `"Task submitted successfully. Session: <sessionID>"` | session 只在这里出现 |
| `Decomposition.Mode` | `mode`（proto 枚举） | 不是 `modeStr`；与库里存的字符串取值空间不同 |
| `Decomposition.ComplexityScore` | `0.5` 硬编码 | 真实分数由 workflow 内部判定，不回写 |

**响应里没有 session_id 字段**。调用方要拿会话只能解析 `Message` 文本，或回看自己请求里传的值。

---

## 4. 标识关系（本节是任务要求的重点核实）

### 4.1 五个标识

| 名称 | 生成处 | 值 | 去向 |
|---|---|---|---|
| `workflowID` | service.go:742 | `task-<userID>-<Unix 秒>` | Temporal workflow ID；`task_executions.workflow_id`；API 的 task_id |
| `workflowExecution.GetID()` | Temporal 回读 | 同上 | `response.TaskId`、初始行的 `WorkflowID` |
| `workflowExecution.GetRunID()` | Temporal 生成 | 每次运行一个 UUID | 只给 `watchAndPersist` 定位；不出现在响应里 |
| `task_executions.id` | service.go:1230 `uuid.New()` | **随机 UUID** | 数据库主键；不对外暴露；`token_usage.task_id` 外键指向它 |
| `SessionID` | 请求或 Redis 新建 | 调用方给的字符串或服务端生成 | `TaskInput.SessionID`（runtimeSessionID）、`task_executions.session_id`（dbSessionID）、memo |

### 4.2 关系结论

1. **`response.TaskId == response.WorkflowId`，恒等。** 两个字段来源同一个字符串，客户端拿哪个都一样。
2. **数据库主键 ≠ task_id。** 主键是另一套随机 UUID。所以「拿 task_id 去查主键」在任何地方都不成立。
3. **所有查询键都是 `workflow_id`。** `getTaskStatusFromDB` 是 `WHERE workflow_id = $1`（service.go:3144），`watchAndPersist` 的 UPDATE 也是 `WHERE workflow_id = $1`（3061），`token_usage` 的关联是 `JOIN task_executions te ON tu.task_id = te.id`（1775）——注意这里 join 的是**主键**，说明 token_usage 存的是主键而不是 workflowID。
4. **主键在 upsert 时被数据库改写。** `SaveTaskExecution` 是 `INSERT ... ON CONFLICT (workflow_id) DO UPDATE ... RETURNING id` + `Scan(&task.ID)`（task_writer.go:140-181）。首次插入用调用方给的 UUID；后续 upsert 传进来的新 UUID 被丢弃，`RETURNING id` 把真实主键写回结构体。所以同一条任务的主键稳定，但只在 `SaveTaskExecution` 内部可见。
5. **`GetRunID()` 只影响「看哪一次运行」。** `GetTaskStatus` 的 `DescribeWorkflowExecution(ctx, req.TaskId, "")` 传空 runID = 取最新一次（1347）。`watchAndPersist` 用提交时那次 runID 盯住特定运行（2977、2985）。一个 workflow 若 `Continue-As-New`，这两处就会看到不同的 run。
6. **SessionID 在两个地方各存一份，且当前恒等。** `TaskInput.SessionID` 与 `task_executions.session_id` 在所有赋值路径下相等。但 `SaveTaskExecution` 的 `ON CONFLICT` 分支**不更新** `session_id`（task_writer.go:140-161 的 SET 列表里没有它），所以库里的值永远是首次写入的那个。

### 4.3 一个由此产生的实际后果

`workflowID` 用秒级时间戳且无随机成分。同一用户同一秒提交两次 → 同一个 ID → 第二次被 Temporal 唯一性约束拒绝。跨秒重提则变成两个互不相干的任务。这不是幂等键，注释里也没声称它是。

---

## 5. GetTaskStatus：读路径

### 5.1 主路径

```
DescribeWorkflowExecution(ctx, req.TaskId, "")
  ├─ 成功 → memo 租户闸门 → 状态映射 → 终态则取结果 + 落库 → 响应
  └─ 失败 → 仅 serviceerror.NotFound 且 dbClient != nil → getTaskStatusFromDB
            其余错误 → Internal / NotFound
```

`workflowID := req.TaskId`（1391）——函数内部直接把请求参数当 workflowID 用，后面所有 SQL 都用它。这条路径完全依赖「task_id 就是 workflow_id」这个约定。

**没有 `temporalClient == nil` 检查。** 对比：`SubmitTask` 有（434），`RecordTokenUsage` 有（3490），`watchAndPersist` 有（2951），`GetTaskStatus` 没有。启动窗口内（gRPC 已监听、Temporal 还在 dial）调用这个接口，会命中空接口。gRPC 默认不 recover panic。

### 5.2 状态映射（1397-1502）

| Temporal 状态 | 对外状态 |
|---|---|
| COMPLETED | COMPLETED |
| RUNNING | RUNNING，但会再查一次控制状态，`IsPaused` 为真则改报 PAUSED |
| TIMED_OUT | TIMEOUT |
| FAILED / TERMINATED | FAILED |
| CANCELED | CANCELLED |
| CONTINUED_AS_NEW | RUNNING |
| 其它 | RUNNING |

RUNNING 分支里还有一段竞态缓解（1424-1483）：如果流里已经发出完成事件而 Temporal 仍报 RUNNING，就在 300ms 预算内重试 Describe 最多 3 次（间隔 50/100ms），只有 Temporal 确认非 RUNNING 才改状态。300ms 用尽仍返回 RUNNING。

### 5.3 终态与写入（1508-2148）

- 终态集合：COMPLETED / FAILED / TIMEOUT / CANCELLED。**只有 COMPLETED 去 `GetWorkflow(...).Get(...)` 取返回值**（1517）；其它终态 result 为空，错误原因另行获取。
- 取结果失败不改变状态，只把错误塞进 `result.ErrorMessage`（1525）。
- 落库前会做三件补全：从 memo 读 user_id/tenant_id/session_id/query/mode；从 result.Metadata 读 model/provider/token 明细；从 `token_usage` 聚合覆盖（1904-1970，仅在聚合值非零时覆盖）。
- 有一个 60/40 的估算兜底：明细缺失但有总数时，把总数按 60% prompt / 40% completion 拆（1688-1691）。这是估算，不是实测。
- **写入走 `QueueWrite`，不是同步 `SaveTaskExecution`**（2113）。函数返回时数据库可能还没更新。`QueueWrite` 在队列满时会在调用方 goroutine 里同步执行，此时阻塞的是这次 gRPC 请求；两条路径都返回 `nil`，所以 2125 行 `if err != nil` 的警告分支实际不可达。
- 响应只有 TaskId / Status / Progress / Result / Metrics（2272-2278）。`Progress` 恒为 0。没有 session_id。

### 5.4 数据库回退（3122-3208）

`WHERE workflow_id = $1 LIMIT 1`，取 status/result/error_message/query/session_id/mode/model_used/provider/token 明细/total_cost_usd/tenant_id —— 但**只填 TaskId / Status / Result / ErrorMessage 四个字段返回**，其余扫出来就丢弃（注释说明网关会自己补指标）。

状态映射只认四个值：

```
COMPLETED → COMPLETED
FAILED    → FAILED
CANCELLED → CANCELLED
TIMEOUT   → TIMEOUT
其余（含 RUNNING、PAUSED） → UNSPECIFIED
```

这条兜底的语义是「Temporal 保留期已过」，正常情况下行都是终态。但如果 `watchAndPersist` 早退导致库里停在 RUNNING，从这个接口看会变成 **UNSPECIFIED**，而不是 RUNNING——排查时容易误判。

租户校验只在 `tenant_id` 列非空时生效（3165），空值放行。

---

## 6. watchAndPersist：终态补写

### 6.1 它依附谁

`go s.watchAndPersist(...)`（service.go:1288）——**属于 orchestrator 进程的一个普通 goroutine**，不属于 workflow，不在 Temporal 里，没有持久化、没有重试队列、没有补偿。进程重启它就没了。而且它只在 `s.dbClient != nil` 时才启动。

它内部所有 context 都是 `context.Background()` 派生，不挂请求 ctx，也不挂进程退出信号。

### 6.2 循环结构

```
const pollInterval = 5 * time.Minute
const maxConsecutiveErrors = 12

for {
    waitCtx(5min) → GetWorkflow(...).Get(waitCtx, &tmp)   ← 阻塞等，最多 5 分钟
    descCtx(30s)  → DescribeWorkflowExecution(...)

    Describe 失败 → consecutiveErrors++；到 12 就 return；否则 sleep 30s 后 continue
    Describe 成功 → consecutiveErrors = 0

    非终态 → continue（不等，直接下一轮 Get）
    终态   → 落库
}
```

**`pollInterval` 不是 sleep，是 `Get` 的超时。** workflow 正常完成时 `Get` 立即返回，循环不会等满 5 分钟；只有一直没完成才会 5 分钟醒一次。`Get` 返回的结果被丢进 `any` 类型的 `tmp` 后不再使用——它只借这个调用等完成，不解析内容。

**放弃窗口不是一个固定值。** 代码注释说「约 1 小时」，但每轮还包含最多 5 分钟的 `Get` 阻塞：

- workflow 已关闭、Describe 一直失败 → 12 × 30s ≈ 6 分钟
- workflow 在跑、Describe 一直失败 → 12 × (5min + 30s) ≈ 66 分钟

**`consecutiveErrors` 只统计 Describe 失败**，且成功一次就归零（3002）。所以长期 RUNNING 的 workflow 永远不会触发这个上限，间歇性失败也永远不会放弃。

### 6.3 落库三步（3049-3114）

**第一步：SQL UPDATE**

```sql
UPDATE task_executions
SET status = $2, completed_at = $3, duration_ms = COALESCE(duration_ms, $4)
WHERE workflow_id = $1
  AND status NOT IN ('COMPLETED', 'FAILED')
```

只改三列。排除列表只有 COMPLETED 和 FAILED —— **CANCELLED 与 TIMEOUT 不在里面**，后续看门狗仍可覆盖它们；而 COMPLETED/FAILED 一旦写入就再也不会被这条语句改动。`duration_ms` 用 `COALESCE` 保留原值。

**第二步：调自己**

```go
s.GetTaskStatus(persistCtx, &pb.GetTaskStatusRequest{TaskId: workflowID})
```

看门狗不直接写结果，而是把整个 `GetTaskStatus` 读逻辑再跑一遍，靠它去完成结果、token 聚合、response 的写入（走 `QueueWrite`）。这次调用**不带认证上下文**，所以 memo 与 DB 那两道租户闸门都会被放行。

**第三步：最多 6 轮确认**

每轮查库看 `total_tokens` 或 `result` 是否非空，为空就再调一次 `GetTaskStatus` 并 `sleep 2s`。每轮都会再排一次异步写。确认失败只记 Debug。

一个预算问题：`persistCtx` 是 30 秒，从第一步一直复用到第三步。第三步 6 轮 × 2 秒 sleep 就是 12 秒，加上两次 GetTaskStatus 的耗时，后几轮很可能撞上 deadline 过期——而 `time.Sleep` 不感知 context，会照睡。

### 6.4 与读路径的关系

`watchAndPersist` 死了，库里就停在 RUNNING，但 API 因为读的是 Temporal 仍然显示成功——两个视图长期不一致。这正好是 5.4 里 `UNSPECIFIED` 那个坑的成因。

---

## 7. SaveTaskExecution：写入语义

```go
INSERT INTO task_executions (...) VALUES (...)
ON CONFLICT (workflow_id) DO UPDATE SET
    status, completed_at, result, error_message,
    model_used, provider, total_tokens, prompt_tokens, completion_tokens,
    total_cost_usd, duration_ms, agents_used, tools_invoked, cache_hits,
    complexity_score,
    response = COALESCE(EXCLUDED.response, task_executions.response),
    metadata,
    tenant_id = COALESCE(EXCLUDED.tenant_id, task_executions.tenant_id),
    cache_read_tokens, cache_creation_tokens, cache_aware_total_tokens
RETURNING id
```

- **唯一键是 `workflow_id`**，不是主键。
- **冲突时更新 22 个字段，不更新 `id`、`user_id`、`session_id`、`query`、`mode`、`started_at`、`created_at`、`trigger_type`、`schedule_id`。** 这些固定为首次写入的值。也就是说：一条任务的 session、query、mode 一旦写下就不再改。
- `response` 与 `tenant_id` 用 `COALESCE` 保护已有值，其余是直接覆盖。
- `CacheAwareTotalTokens` 为 0 时按 `prompt + completion + cache_read + cache_creation` 回填（164-167）。
- Metadata 与 Response 都做 JSON 往返深拷贝，注释说明是为了避免「concurrent map iteration and map write」panic。
- `trigger_type` 为空时默认 `"api"`。

两个调用点语义不同：提交时是**同步**调用（`service.go:1265`，为了 token_usage 外键先成立）；终态时是**异步队列**（`QueueWrite`，容量 1000 / 10 worker，满时同步 fallback）。

---

## 8. 读这批代码时最容易踩的三个误判

1. **把 `task_id` 当数据库主键。** 它不是。主键是另一套 UUID，查询一律走 `workflow_id`。
2. **把「提交成功」当「任务会完成」。** `Status: STATUS_CODE_OK` 只表示 Temporal 接受了启动请求。真正决定终态的是 Temporal，把终态写进库的是那个 goroutine。
3. **把 `GET /health` 绿灯当「服务可用」。** admin HTTP 在 gRPC 之前启动，`<-cfgReady` 死等时它照样返回 200。

---

## 9. 候选批注锚点建议（6 个）

格式按 brief §7：`// [SG2:<id>] <第一句解释>`，放在语句上方、保持原缩进。
建议 ID 均为全仓未使用的新 ID。

| # | 文件 | 函数 | 精确语句（锚点原文） | 建议 ID | 为什么值得锚 |
|---|---|---|---|---|---|
| 1 | `go/orchestrator/main.go` | `main` | `<-cfgReady` | `boot.config-gate-blocks` | 无超时死等；配置初始化失败时 gRPC 永不启动，而 `/health` 已经是通的。旧 CH13 导读把「配置加载」列为可跳过，正好漏掉这个后果 |
| 2 | `go/orchestrator/main.go` | `startWorker`（闭包） | `if err := orchestratorRegistry.RegisterWorkflows(wk); err != nil {` | `boot.per-worker-registry` | 注册表建一次、注册调 N 次 → N 份 activity 实例；且失败只记 Error 仍让 worker 上路 |
| 3 | `go/orchestrator/main.go` | `main` | `lis, err := net.Listen("tcp", ":50052")` | `boot.grpc-port-fixed` | 端口硬编码，与同文件 `HEALTH_PORT` 的可配置形成对比；换端口必须改代码 |
| 4 | `go/orchestrator/internal/server/service.go` | `SubmitTask` | `taskID := uuid.New()` | `submit.db-pk-independent` | 全链最易误读处：主键是随机 UUID，与返回给客户端的 task_id（= workflowID）无关；现有 SG2 批注讲了 ID 字符串与响应，没讲主键 |
| 5 | `go/orchestrator/internal/server/service.go` | `watchAndPersist` | `const pollInterval = 5 * time.Minute` | `watch.poll-is-timeout` | 它是 `Get` 的超时不是 sleep；因此「12 次失败 ≈ 1 小时」的注释只在 workflow 已关闭时成立，在跑时约 66 分钟 |
| 6 | `go/orchestrator/internal/server/service.go` | `getTaskStatusFromDB` | `pbStatus = pb.TaskStatus_TASK_STATUS_UNSPECIFIED` | `status.db-status-unspecified` | 库里停在 RUNNING 的行从这个接口看是 UNSPECIFIED；与看门狗早退叠加时，排查会指向错误方向 |

补充说明（不单列锚点，供主代理判断）：
- `service.go:1347` 的 `DescribeWorkflowExecution` 可以锚一个 `status.no-nil-guard`（与 434 行的检查形成对照），但它与 #6 主题重叠，二选一即可。
- `service.go:742` 已有 `[SG2:submit.workflow-id-expr]`，不要再加同义批注。
- `registry.go:139` 已有 `[SG2:registry.register-simple]`，讲清了注册名生成，不需要重复。

---

## 10. 未解决项

1. **`cfgReady` 死等的实际可观测行为未运行验证。** 结论来自读代码：三条失败路径都不 close，397 行无超时。要确认需要故意让配置目录不可读后启动进程，本次禁止启动服务，未做。
2. **`healthPort` 的数据竞争是否真的触发，取决于 goroutine 调度。** 代码层面 `Addr` 在 goroutine 内读、`healthPort` 在主 goroutine 写，构成竞争；实际是否观察到端口不一致无法离线判定。
3. **`credential` 分支：认证拦截器是否允许无上下文请求到达 SubmitTask / GetTaskStatus**，决定 488 行的 metadata 回落是否可被外部利用。拦截器实现在 `internal/auth`，不在本任务范围，未读。
4. **`workflowStartStatusError` 未覆盖 `serviceerror.AlreadyStarted`。** 同一秒重复提交会走到 `status.FromError` 或 `Internal`，具体映射成哪个 code 需要看 Temporal SDK 的错误包装方式，未运行验证。
5. **`watchAndPersist` 与并发 `GetTaskStatus` 同时写同一条记录的相互覆盖关系**未逐场景推演；目前只确认 UPDATE 的排除列表不含 CANCELLED/TIMEOUT。
6. **`QueueWrite` 队列满时同步 fallback 的具体触发频率**取决于负载，无法离线估计。

---

## 11. 复验方法

```bash
cd /d/F/ZedProjects/Shannon

# 1. 确认入口不是 cmd/
ls go/orchestrator/cmd/                     # 只有 gateway
grep -n "func main()" go/orchestrator/main.go

# 2. 启动装配关键行
sed -n '397p;447p;508p;513p;520p' go/orchestrator/main.go
sed -n '775p;813p;832p;835p' go/orchestrator/main.go

# 3. 标识关系
sed -n '742p;1230p;1233p;1288p;1296,1297p' go/orchestrator/internal/server/service.go
sed -n '140p;181p' go/orchestrator/internal/db/task_writer.go

# 4. 查询键
sed -n '1347p;1391p' go/orchestrator/internal/server/service.go
sed -n '3144p;3061p' go/orchestrator/internal/server/service.go

# 5. 看门狗参数
sed -n '2959p;2967p;2977p;3051p' go/orchestrator/internal/server/service.go

# 6. 回退状态映射
sed -n '3176,3187p' go/orchestrator/internal/server/service.go

# 7. 健康检查只在 HTTP 侧
grep -rn "grpc_health" --include=*.go go/orchestrator/    # 无输出
sed -n '32,35p' go/orchestrator/internal/health/http.go
```

证据逐条回读：`findings.jsonl` 每行的 `line` 已用脚本比对过该行原文，94/94 命中。
