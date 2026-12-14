# D.simple.ids.a — Simple Task 路径上的标识关系

**结论：是同一个值。`task_id` 与 `workflow_id` 相等，但它们都不是数据库主键。**

> 注：本次派工的子代理自报完成却未落盘任何文件（`D.simple.ids.a/1/` 原为空目录）。本目录三个文件由主代理按它返回的结论逐条重新核实后补写，证据 ID 对应下文表格。

## 相等的机制

不是「约定同名」，是同一条赋值链：

1. `service.go:740` 生成一个字符串：`workflowID := fmt.Sprintf("task-%s-%d", userID, time.Now().Unix())`
2. `service.go:1128` 把它塞进 Temporal 启动选项：`StartWorkflowOptions{ID: workflowID, ...}`
3. `service.go:1198` 启动执行，拿到句柄
4. `service.go:1288-1289` 同时写进两个字段：
   ```go
   WorkflowId: workflowID,
   TaskId:     workflowExecution.GetID(),
   ```
5. Temporal SDK 的 `GetID()` 返回的就是 `StartWorkflowOptions.ID`（已在模块缓存 `go.temporal.io/sdk@v1.31.0` 中核实），所以两者必然相同。

**所以「相等」不是巧合，是因为代码把同一个变量写了两遍。**

## 不相等的东西

| 对比 | 结果 | 原因 |
|---|---|---|
| task_id vs `task_executions.id` | **不等** | 主键是 `taskID := uuid.New()`（service.go:1226），随机 UUID，从不返回给客户端 |
| task_id vs Temporal Run ID | **不等** | Run ID 由 Temporal 服务端生成，只传给 `watchAndPersist`，不落库、不返回 |
| session_id vs workflow_id | **不等** | workflow ID 是 `task-<userID>-<unix秒>`，完全不引用 session |

## session_id 是另一条链

- gateway 收到请求时，如果客户端没带 `session_id`，当场 `uuid.New().String()` 生成（task.go:688）。
- 生成后放进 gRPC 的 `TaskMetadata.SessionId`（task.go:721），同时原样写回响应头 `X-Session-ID`（task.go:799）。
- orchestrator 用它去查/建会话；只有当 metadata 里的值为空时，`CreateSession` 才会自己生成一个（manager.go:110）。
- 落库位置是 `task_executions.session_id`，与会话存储里的会话键是同一个值。

**它是「这一段对话」的标识，不是「这一次执行」的标识。** 同一个 session 下多次提交会产生不同的 task_id。

## 一处必须纠正的旧批注

`task.go:682-687` 有一段旧教学块 `[CH16][★核心]`，其中第 3 条写：

> 「这个 ID 同时是 Redis 会话键、Postgres 会话主键、Temporal workflow ID 的来源，一处生成、三处使用。」

**「Temporal workflow ID 的来源」这句是错的。** workflow ID 由 `task-<userID>-<unix秒>` 生成，与 session ID 无关（见上表 E-D.ids.004）。另外两项（Redis 会话键、会话主键）成立。

这段属于「旧批注与新解释冲突」，登记在 `_work/changes/` 的旧块清单里，新版不得引用它，并应在清理阶段按 §7.2 处理。

## 证据表

| 证据 ID | 路径 | 符号 | 原文片段 | 结论 |
|---|---|---|---|---|
| E-D.ids.001 | go/orchestrator/cmd/gateway/internal/handlers/task.go | TaskResponse | `TaskID    string    \`json:"task_id"\`` | 响应体只有一个任务字段，没有 workflow_id |
| E-D.ids.002 | 同上 | TaskHandler.SubmitTask | `TaskID:    resp.TaskId,` | 响应体的 task_id 直接取自 gRPC 的 TaskId |
| E-D.ids.003 | go/orchestrator/internal/server/service.go | SubmitTask | `TaskId:     workflowExecution.GetID(),` | task_id 的唯一来源是执行句柄 |
| E-D.ids.004 | 同上 | SubmitTask | `workflowID := fmt.Sprintf("task-%s-%d", userID, time.Now().Unix())` | workflow ID 与 session 无关 |
| E-D.ids.005 | 同上 | SubmitTask | `ID: workflowID,` | 启动选项里的 ID 就是那个变量 |
| E-D.ids.006 | 同上 | SubmitTask | `WorkflowId: workflowID,` | 响应里的 workflow_id 是同一变量 |
| E-D.ids.007 | 同上 | SubmitTask | `workflowOptions := client.StartWorkflowOptions{` | 选项构造处，确认 ID 字段名 |
| E-D.ids.008 | migrations/postgres/002_persistence_tables.sql | CREATE TABLE task_executions | `workflow_id VARCHAR(255) UNIQUE NOT NULL,` | 库里的业务键是 workflow_id |
| E-D.ids.009 | go/orchestrator/cmd/gateway/internal/handlers/task.go | SubmitTask | `if req.SessionID == "" {` | session 缺失时才生成 |
| E-D.ids.010 | 同上 | SubmitTask | `req.SessionID = uuid.New().String()` | 生成方式 |
| E-D.ids.011 | 同上 | SubmitTask | `w.Header().Set("X-Session-ID", req.SessionID)` | 响应头写的是 gateway 本地值 |
| E-D.ids.012 | go/orchestrator/internal/server/service.go | SubmitTask | `go s.watchAndPersist(workflowExecution.GetID(), workflowExecution.GetRunID())` | Run ID 只交给看门狗 |
| E-D.ids.013 | 同上 | watchAndPersist | `func (s *OrchestratorService) watchAndPersist(` | 看门狗签名，接收 runID |
| E-D.ids.014 | migrations/postgres/002_persistence_tables.sql | CREATE TABLE task_executions | `id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),` | 主键是独立 UUID 列 |
| E-D.ids.015 | go/orchestrator/internal/server/service.go | SubmitTask | `taskID := uuid.New()` | 主键由 orchestrator 现生成 |
| E-D.ids.016 | go/orchestrator/cmd/gateway/internal/handlers/task.go | SubmitTask | `[CH16][★核心] ... Temporal workflow ID 的来源` | 旧批注的错误说法，需纠正 |
| E-D.ids.017 | go/orchestrator/internal/server/service.go | SubmitTask | `runtimeSessionID = sess.ID` | orchestrator 侧可能改写 session |
| E-D.ids.018 | go/orchestrator/internal/server/service.go | GetTaskStatus | `DescribeWorkflowExecution(ctx, req.TaskId, "")` | 查询时 task_id 被当 workflow ID 用 |
| E-D.ids.019 | go/orchestrator/cmd/gateway/internal/handlers/task.go | GetTaskStatus | `WorkflowID: resp.TaskId, // Same as task_id` | 查询响应把两者写成同值 |

## 快照

- HEAD `cf77a039fd4c518fc33950b223c6e4b4c070d99c`
- task.go `c0ab63c199a62ab7647ec07cbef266bd228c08457299a7a1a19092bf1edb6ee7`
- service.go `e68c50f60f6ce8f2221922556e12609d6417ea792471ffc07f1fe5699ae6bc5b`
- task_writer.go `585d93506afbbc24786aaba55d55eeaa13bd31a427b064e8d2bd7ec006f1e804`
- 002_persistence_tables.sql `d21ac1564a2746b449d7181fde368a314fa33307c72c31ecfb4d2186a88d9fc8`
- manager.go `bbeea781b79db41296b13dbf99018a87225f27775e246c6b34f9efbe1e1e6024`

## 未解决项

- `task_executions` 是否存在存储 Run ID 的列：离线检索 `migrations/postgres/*.sql` 未见 `run_id` 列。结论按「不持久化」记录。
- 会话存储的具体后端（Redis 键名 vs DB sessions 表）在本次范围内只确认了调用点，未逐键核对。
