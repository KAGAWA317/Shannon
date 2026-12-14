# I.review.0106 — 01-architecture / 06-activities 独立审校报告

- 审校对象：`study-guide-2/01-architecture/index.html`、`study-guide-2/06-activities/index.html`
  （及 `content/pages/01-architecture.json`、`06-activities.json`）
- 基准源码：`D:/F/ZedProjects/Shannon`（工作树，含 SG2 批注）
- 审校时间：2026-12-12 21:52–22:05 (UTC+8)
- 身份：I 组独立审校，未参与编写；本次未改动源码与页面，未做 Git 写

## 结论

| 页面 | 结论 | 摘要 |
|---|---|---|
| 01-architecture | **REWORK** | 端口表、生命周期表、三处语句本身正确；但 s1/s3 的 `path:line` 落在错误行（139/141、1353/1355 应为 113/115、1204/1206），代码按钮一个落到 `VerifyBatch` 注册、一个落到 `}` |
| 06-activities | **REWORK** | 六个 step 行号全部命中；但职责分组表引用了两个不存在的文件（`agent_forced.go`、`decomposition.go`），s6「后续动作不同」与源码不符 |

统计：**10 个待修问题**（P1×5、P2×2、P3×3），另有 7 条 info 记录通过项。

## 01-architecture 逐项

### 服务/端口表 — 通过
逐行对到配置/代码，无错值：

| 角色 | 页面 | 证据 |
|---|---|---|
| Gateway | HTTP :8080 | `deploy/compose/docker-compose.release.yml:48` |
| Orchestrator | gRPC :50052；admin :8081；metrics :2112 | `release.yml:198-200`、`config/shannon.yaml:14-15`、`METRICS_PORT=2112` |
| agent-core | gRPC :50051；metrics :2113 | `release.yml:119-120`、`config/shannon.yaml:310` |
| llm-service | HTTP :8000 | `release.yml:332` |
| playwright-service | HTTP :8002，profiles: browser | `docker-compose.yml:387,397` |
| Temporal | gRPC :7233 | `release.yml:37` |
| Postgres / Redis | 5432 / 6379 | `release.yml:62,75` |

小瑕：小标题写「五个进程角色」，表内进程行有 6 个（含可选 playwright）——若「五个」指核心五角色，建议表注点明（I-16）。

### 对象生命周期表 — 通过（一处待补出处）
- `task_executions`：`id UUID PK`、`workflow_id UNIQUE`，分区建表语句只存在于注释（`002_persistence_tables.sql:9-11,222`）→「永久、未启用分区删除」成立。
- Workflow：memo 的 `tenant_id`/`mode` 在 `server/service.go:1226`、`1049`。
- Session：`config/shannon.go:614` 默认 `30 * 24h`；`session/manager.go:38`；Redis 存整份 JSON、`history` 上限 500（`manager.go:80`）。
- Agent：`config/agents.yaml` + `agent_executions`（`002:49-51`，`ON DELETE CASCADE`）。
- ToolResult：`tool_executions`（`002:80-83`，级联）成立；**「可选 Qdrant」未找到写路径**（`persistence.go`/`task_writer.go` 只写表；`record_query.go:269` 的 Qdrant 写入是 query embedding）→ I-09。

### 三个 step
| step | 两按钮不同行 | 行号命中 | 语句 |
|---|---|---|---|
| s1 注册表 | 是（139/141） | **否**：现为 113/115；139 是 Citation V2 注释，141 是 `VerifyBatch` 注册 | 「SDK 取函数名最后一段」正确；「改成字符串别名注册就会断」过绝对（同文件 141 行即字符串名注册）→ I-12 |
| s2 Rust→Python | 是（1256/1258） | 是：批注 / `async def agent_query(...)` | 正确；Rust 侧 `/agent/query` 确有两处（`llm_client.rs:154`、`316`） |
| s3 查询先 Temporal | 是（1353/1355） | **否**：现为 1204/1206；1353 是 `statusOut = ...RUNNING`，1355 是 `}` | 语句正确（先 `DescribeWorkflowExecution`，仅 NotFound 回库） |

### 其余
- 7 步交接顺序与代码一致（`POST /api/v1/tasks`、`SubmitTask`、`ExecuteWorkflow`、`shannon-tasks` 队列 + 同进程 Worker：`server/service.go:939`、`main.go:830`）。
- 站内链接 0 断链；上/下一站正常（首页 ↔ 执行链路）。

## 06-activities 逐项

### 职责分组表 — 两处文件名不存在
- 「执行」行写 `agent_forced.go`：目录中无此文件，`ExecuteAgentWithForcedTools` 在 `agent.go:2258`（I-06）。
- 「分解与合成」行写 `decomposition.go`：实际是 `decompose.go`（`DecomposeTask` 在 `decompose.go:78`）（I-07）。
- 其余行成立：`semantic_memory.go`、`session_memory.go`、`record_query.go`、`budget.go`（`RecordTokenUsage:252`、`ExecuteAgentWithBudget:367`）、`stream_events.go`、`persistence.go`（`PersistToolExecutionStandalone:71`）。
- 开头「53 个 .go 文件」与 `ls` 计数一致。

### 六个 step — 行号全对，一处语句要改
| step | 行号 | 结论 |
|---|---|---|
| s1 默认 python_executor | 1124 / 1127 | 命中；`allowedByRole = []string{"python_executor"}`，条件为「无建议工具」 |
| s2 流式开关 | 1591 / 1596 | 命中；`useStreaming := getenvInt("ENABLE_AGENT_STREAMING", 1) > 0`，`allowedByRole/selectedToolCalls/ToolParameters` 任一非空即 false |
| s3 预算截断 | 431 / 535 | 命中；`result.TokensUsed = input.MaxTokens`（426-434），随后 `RecordUsage` |
| s4 事件无条件 nil | 127 / 142 | 命中；`Publish` 无返回值，末尾 `return nil` |
| s5 持久化静默 | 156 / 183 | 命中；`QueueWrite` 失败只记日志，`return nil` |
| s6 forced-tools 重复 | 104 / 412 | 命中；但「后续动作不同」不成立——两处分支相同（`ExecuteAgentWithForcedTools` / `executeAgentCore`），差异在 budget 之后截断 TokensUsed（I-10） |

提示语问题：s6 两个按钮跨 `simple_task.go` 与 `budget.go`，渲染出的 hint 却写「两个入口用同一套路径」（I-11）。

### 导航
- 0 断链；上一站 `05-workflows` 正常；**下一站缺失**（`next: null`），而 `07-agent-core` 存在且其 `prev` 也为 null → 06→07 断链（I-14）。

## 无脚本可读性
`loc` 文本由 `tools/pages.py:110-113` 服务端渲染为 `路径:行号`，关 JS 仍可读；01 三处、06 六处均存在。但 01 s1/s3 的行号内容错位，等于可读而不可信。

## 重要背景：审校期间源码被重写（I-17）
- 两页构建于 **21:32:14**；`registry.go`、`service.go` 于 **21:54:31** 被重写（删除 CH 大段注释、插入 SG2 短注），行号分别漂移 **-26 / -149**。
- 站点中引用这两个文件的按钮共 **42 处**，不只本页受影响。
- 建议：源码批注稳定后重跑 verify-targets 再重建这两页；或把 `path:line` 换成符号锚点，避免注释增删导致全站错位。

## 复现方式
```bash
# 1) 逐按钮取行号并打印该行内容
python - <<'PY'
import re,os
root=r"D:/F/ZedProjects/Shannon"
for page in ["study-guide-2/01-architecture/index.html","study-guide-2/06-activities/index.html"]:
    html=open(os.path.join(root,page),encoding="utf-8").read()
    for p,l in re.findall(r'data-path="([^"]+)" data-line="(\d+)"',html):
        line=open(os.path.join(root,p),encoding="utf-8").read().split("\n")[int(l)-1]
        print(page.split('/')[1], p, l, line.strip()[:90])
PY

# 2) 文件名核对
ls go/orchestrator/internal/activities | grep -E 'agent_forced|decomposition'   # 无输出
```

## 交付物
- `PROGRESS.md`：逐项进度
- `issues.jsonl`：17 行（10 待修 + 7 通过/备注）
- `REPORT.md`：本文件
