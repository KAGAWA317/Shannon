无冲突

入口：`study-guide-2/index.html` → `01-architecture/index.html`、`03-gateway/index.html`、`04-orchestrator/index.html`、`02-traces/simple-task.html`（`02-traces/submit.html` 不存在，按派工改用 `simple-task.html`）。四页逐段对读，再把五个事实对回源码，没有出现「甲说 X、乙说非 X，且至少一边与源码不符」的情况。

| 对齐的事实 | 四页怎么讲 | 源码核对 |
|---|---|---|
| 谁选 workflow | 03：网关在 `Labels` 里只放一个 `mode`，交给下游决定根 workflow；04：服务端先看 `labels["workflow"]`，键不存在才看 `labels["mode"]`，且网关普通提交只写 `mode`；02：这次没指定，启动的是 `OrchestratorWorkflow`；01：由 Orchestrator 拼 ID 并调 `ExecuteWorkflow` | `go/orchestrator/internal/server/service.go:1001` 先读 `labels["workflow"]`；`:1003` 才落到 `mode`；`:1062` 起按 override 选 `SupervisorWorkflow`/`SimpleTaskWorkflow`/`OrchestratorWorkflow`。网关侧 `go/orchestrator/cmd/gateway/internal/handlers/task.go:434-444` 只写 `mode` 一个 label |
| `ComplexityScore` 的值与来源 | 只有 02 明确讲：提交响应 `Decomposition` 里的 `0.5` 是占位值，不能据此判断路由器选了哪个分支；01/03/04 没有给出另一个值或另一种来源 | `service.go:1184` 固定写 `ComplexityScore: 0.5`，注释写明实际分数在 workflow 执行期间确定；真正分解由 `go/orchestrator/internal/activities/decompose.go:62` 调 Python `/agent/decompose` 产生 |
| `WorkflowId`/`TaskId`/`SessionID` 何时产生 | 03：`task_id` 与 `workflow_id` 是同一个字符串，缺 `session_id` 时由网关当场生成 UUID；02：`TaskId` 取执行句柄 ID、`WorkflowId` 取启动选项字符串，数据库主键是另一个 UUID；04：`taskID := uuid.New()` 是 `task_executions` 主键、`task_id` 来自执行句柄；01：`task_executions.id` 为 uuid 主键、`workflow_id` 唯一 | `service.go:672` 用 `task-<userID>-<unix>` 拼 workflow ID；`:1125` 另生 `uuid.New()` 主键；`:1178-1179` `WorkflowId: workflowID`、`TaskId: workflowExecution.GetID()`；`task.go:603-604` 缺 `session_id` 时生成 UUID；`:683-684` 两个响应头 |
| 同步保存失败与 workflow 已启动的先后 | 04：`ExecuteWorkflow` 报错直接返回；启动成功且 `dbClient` 非空才同步尝试 `SaveTaskExecution`，保存失败只记警告，仍启动 `watchAndPersist`；02：同样先启动，有数据库时同步尝试保存 `RUNNING`，写失败不撤销已接受的启动，也不阻止观察者启动 | `service.go:1095` `ExecuteWorkflow`；`:1153` `SaveTaskExecution`；`:1170` `go s.watchAndPersist` |
| HTTP 200 与最终结果 | 03：200 只说明 orchestrator 接受了启动请求，任务在 Temporal 上，与这个 HTTP 连接无关；02：200 只说明提交成功，工作流可能已在跑也可能还没被 Worker 领走，不能说明模型已被调用；01：网关只等 gRPC 应答，答案要另发查询或订阅 | `task.go:645` 同步 `SubmitTask`；`:683-690` 设头后写 200，body 只有提交回执；执行结果由另一次 `GetTaskStatus` 读取（`service.go:1205` 起） |

另外核对过一处容易误读的地方：01 的会话表把 `Session` 的创建者写成 `session.Manager`/`db.Client`，03 说网关在缺 `session_id` 时生成 UUID。两句说的是不同对象——网关只生成 ID 字符串（`task.go:604`），orchestrator 用这个 ID 建/取会话记录（`service.go:552` `CreateSessionWithID`）；不构成互相否定，所以不计冲突。
