# G.orch.density / 1 — 批注草稿小结

## 交付

| 文件 | 条数 | 说明 |
|---|---|---|
| `go/orchestrator/internal/server/service.go` | 2 | 启动失败的 gRPC 码映射；启动前按字节裁历史 |
| `go/orchestrator/internal/workflows/orchestrator_router.go` | 2 | 子执行 ID 从执行句柄取、不是 task_id；skip_synthesis 早路由无子流程注册 |
| `go/orchestrator/internal/workflows/simple_workflow.go` | 2 | 事件的 5 秒/单次预算与任务预算分家；agent_execution id 必须走 SideEffect |
| `go/orchestrator/internal/workflows/control/handler.go` | 1 | 广播前复制切片：`future.Get` 会让出执行权 |
| `go/orchestrator/internal/registry/registry.go` | 2 | 字面量注册 vs 函数值注册；`registerEnterpriseActivities` 不是空桩 |
| `go/orchestrator/internal/streaming/manager.go` | 1 | 流 24h / 计数器 48h 的 TTL 不对称导致号回头 |
| 合计 | **10** | targets 同为 10，一一配对 |

按纠偏要求，每文件 ≤3 条，没有为凑数补写；每条都写了条件、后果、忽略会误判什么。

## 每条对应的页面步骤

| note_id | 页面 / step | 覆盖情况 |
|---|---|---|
| orch2.svc-start-error-codes | 03-gateway s6、04-orchestrator s6 | 未覆盖该决策（两页都不讲错误码映射） |
| orch2.svc-payload-trim | 09-cross-cutting s1 | 未覆盖（s1 只讲按条数取窗口，这是之后第二道按字节裁剪） |
| orch2.router.child-exec-id | — | 未覆盖 |
| orch2.router.skip-synthesis-route | 02-simple-task s7 | 部分覆盖（s7 只讲三种入口怎么选，不讲暂停语义） |
| orch2.simple.emit-budget | 02-streaming s2 / 06-activities s4 | 部分覆盖（两页只讲 activity 侧返回 nil，不讲 workflow 侧预算） |
| orch2.simple.side-effect-id | — | 未覆盖 |
| orch2.control.child-slice-copy | 05-workflows s6（相邻主题） | 未覆盖（s6 讲检查点让出，不讲广播路径） |
| orch2.registry.literal-names | 01-architecture s1 | 部分覆盖（s1 只讲函数值/类型名对齐） |
| orch2.registry.enterprise-not-stub | — | 未覆盖 |
| orch2.stream.seq-ttl | 09-cross-cutting s5（相邻主题） | 未覆盖（s5 讲 INCR 拿号，不讲 TTL） |

## 建议新增步骤（不声称已覆盖）

1. **04-orchestrator**（新 step，放在 s6 之后）："启动失败变成哪个 gRPC 码"——context 超时/取消先判，serviceerror 只映射三种，`NotFound`/`AlreadyStarted` 落成 500，客户端据此决定要不要重试。对应 `orch2.svc-start-error-codes`。
2. **09-cross-cutting**（新 step，放在 s1 之后）："历史被切两次：先按条数，再按字节"——超过 preflight 上限时从最老的一条丢起，接口仍返回成功、只留一条 Warn，且每轮全量重算（O(n²)）。对应 `orch2.svc-payload-trim`。
3. **05-workflows**（新 step，放在 s1 之前或 s2 之后）："子流程的地址不是 task_id"——子选项没写 WorkflowID，ID 由 SDK 生成，只能取执行句柄再注册给 controlHandler；不注册就暂停不到子流程。对应 `orch2.router.child-exec-id`。
4. **02-simple-task s7 补一句**（不新增步骤）：命中 `skip_synthesis` 的早路由在分解之前返回，且没有 RegisterChildWorkflow、父流程之后无检查点，所以这条路上暂停不生效。对应 `orch2.router.skip-synthesis-route`。
5. **02-streaming s2 补一句**：workflow 侧发事件用的是 5 秒/单次预算，结果全吞；事件缺失≠任务失败。对应 `orch2.simple.emit-budget`。
6. **05-workflows**（新 step，放在 s3 之后）："重放时随机值必须来自历史"——agent_execution id 用 SideEffect 固定，否则重放换 id，纯 INSERT 会插第二行。对应 `orch2.simple.side-effect-id`。
7. **05-workflows**（新 step，放在 s6 之后）："广播前为什么先复制"——协作式调度下没有并发写，但 `future.Get` 会让出执行权，别的协程可能同时注销子流程。对应 `orch2.control.child-slice-copy`。
8. **01-architecture s1 补一句**：同一张注册表里还有字面量注册（`"EmitTaskUpdate"`、`"RecordPatternMetrics"`、`"GenerateSessionTitle"`），改错名只在运行时报 `unable to find activity type`。对应 `orch2.registry.literal-names`。
9. **01-architecture**（新 step，放在 s1 之后）："注释说企业版、其实每个 worker 都注册"——`registerEnterpriseActivities` 无条件注册 `ExecuteAgentActivity`。对应 `orch2.registry.enterprise-not-stub`。
10. **09-cross-cutting**（新 step，放在 s5 之后）："计数器的 TTL 比流长一天"——空闲超 48 小时后号从 1 重来，撞 `event_logs` 唯一索引后静默丢弃。对应 `orch2.stream.seq-ttl`。

## 复验方法

```bash
cd D:/F/ZedProjects/Shannon
# 1) before 整行唯一 + 目标行独占（每条 count==1）
python - <<'PY'
import json,os
b="D:/F/ZedProjects/Shannon/"
n=json.load(open(b+"study-guide-2/_work/tasks/G.orch.density/1/notes.fragment.json",encoding="utf-8"))
t=json.load(open(b+"study-guide-2/_work/tasks/G.orch.density/1/targets.fragment.json",encoding="utf-8"))
for x in n:
    L=open(b+x["file"],encoding="utf-8").read().split("\n")
    print(x["note_id"], sum(1 for l in L if l==x["before"]))
for y in t:
    s=open(b+y["path"],encoding="utf-8").read()
    print(y["target_id"], s.count(y["snippet"]))
PY
# 2) kind 与 AST 一致（condition/assign/call 全部核对过）
cd study-guide-2/_work/tasks/G.orch.density/1 && GO111MODULE=off go run ast_probe2.go
# 3) 源码与页面未被改动：只看，不应出现 orch2.
grep -rn "orch2\." --include="*.go" D:/F/ZedProjects/Shannon/go/   # 期望：无输出
git -C D:/F/ZedProjects/Shannon status --porcelain study-guide-2/content
```

## 未解决 / 边界

- 仓库没有 `internal/bus/` 或 `internal/events/`；事件总线取 `internal/streaming/manager.go`（Publish + Redis Stream + 订阅扇出），符合任务"自行定位 1 个文件"。
- "worker 心跳"在本仓库没有应用层实现：Temporal worker 的心跳由 SDK 负责，活动级 `RecordHeartbeat` 只在 `internal/activities/{streaming,agent_executor}.go`，不在本任务 6 个文件里。因此没有硬写一条"心跳"批注，避免虚构。
- `config/` 与 `study-guide-2/content/` 未改动；本目录只新增 4 个文件（PROGRESS/notes/targets/SUMMARY）加一个只读 AST 探针脚本。