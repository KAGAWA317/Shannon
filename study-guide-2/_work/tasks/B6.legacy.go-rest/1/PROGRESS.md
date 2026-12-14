# B6.legacy.go-rest / 1 — 旧 Gemini 教学注释清理分类

范围：`go/orchestrator/internal/**`（排除 `internal/workflows/`）+ `go/orchestrator/cmd/**` 全部；只读源码，未改任何 `.go` 文件。

- 输入清单：`study-guide-2/_work/reports/legacy-blocks.jsonl`（647 行，本范围命中 **255** 条）
- 指纹校验：255/255 与当前工作树逐块一致（`sha256(块原文 + "\n")`，0 漂移），另 4 条清单漏收的原始字符串内块也已补记并校验
- 分类口径：delete=纯导航；rewrite=有机制/条件/字段/坑点需先写 SG2；reuse=已被现存 SG2 覆盖；hold=无法安全落点（原始字符串内等）；not_legacy=非旧标记
- 本范围 47 个文件里**没有任何一个**含 `[SG2:...]` 批注，故 reuse=0（唯一例外是清单漏收的 `handlers/session.go:278` 原始字符串块，其事实已由 `[SG2:ch.session.003/004/005]` 覆盖，但位置只能 hold）

## 进度

| 项 | 值 |
|---|---|
| 总块数（输入 255 + 补扫 4） | 259 |
| 已处理 | 259 |
| delete | 41 |
| reuse | 0 |
| rewrite | 214 |
| hold | 4 |
| not_legacy | 0 |

## git blame 抽查（全部 255 块逐块核对，非抽样）

| commit | 日期 | 主题 | 块数 |
|---|---|---|---|
| 425bf56 | 2026-12-08 | docs(study-guide): 补齐 ch16–ch32 源码导读注释与 Zed 联动导读页 | 142 |
| ad5ec4c | 2026-12-01 | docs: 新增 study-guide 学习笔记，源码补充中英双语导读注释 | 113 |

两条都是 KAGAWA317 的 study-guide 文档批次提交，说明这些块与 SG2 属同一批 Gemini 教学注释，非正常文档注释。

## 按文件统计

| 文件 | delete | rewrite | hold | 合计 |
|---|---|---|---|---|
| `go/orchestrator/cmd/gateway/internal/handlers/daemon.go` | 2 | 4 | 0 | 6 |
| `go/orchestrator/cmd/gateway/internal/handlers/session.go` | 0 | 0 | 1 | 1 |
| `go/orchestrator/cmd/gateway/internal/handlers/skills.go` | 0 | 5 | 0 | 5 |
| `go/orchestrator/cmd/gateway/internal/middleware/tracing.go` | 1 | 3 | 0 | 4 |
| `go/orchestrator/internal/activities/citation_agent.go` | 2 | 4 | 0 | 6 |
| `go/orchestrator/internal/activities/compression_activities.go` | 1 | 4 | 0 | 5 |
| `go/orchestrator/internal/activities/consensus_memory.go` | 1 | 4 | 0 | 5 |
| `go/orchestrator/internal/activities/context_compress.go` | 0 | 6 | 0 | 6 |
| `go/orchestrator/internal/activities/evaluate.go` | 1 | 3 | 0 | 4 |
| `go/orchestrator/internal/activities/intermediate_synthesis.go` | 1 | 2 | 0 | 3 |
| `go/orchestrator/internal/activities/memory_extract.go` | 0 | 7 | 0 | 7 |
| `go/orchestrator/internal/activities/p2p.go` | 1 | 6 | 0 | 7 |
| `go/orchestrator/internal/activities/research_plan.go` | 1 | 3 | 0 | 4 |
| `go/orchestrator/internal/activities/research_refine.go` | 1 | 2 | 0 | 3 |
| `go/orchestrator/internal/activities/session.go` | 1 | 5 | 0 | 6 |
| `go/orchestrator/internal/activities/session_title.go` | 0 | 5 | 0 | 5 |
| `go/orchestrator/internal/activities/stream_messages.go` | 1 | 3 | 0 | 4 |
| `go/orchestrator/internal/activities/subquery_generator.go` | 2 | 3 | 0 | 5 |
| `go/orchestrator/internal/activities/supervisor_memory.go` | 0 | 6 | 2 | 8 |
| `go/orchestrator/internal/activities/synthesis.go` | 2 | 7 | 0 | 9 |
| `go/orchestrator/internal/activities/synthesis_templates.go` | 2 | 2 | 0 | 4 |
| `go/orchestrator/internal/agents/names.go` | 1 | 2 | 0 | 3 |
| `go/orchestrator/internal/auth/jwt.go` | 1 | 3 | 0 | 4 |
| `go/orchestrator/internal/auth/middleware.go` | 2 | 8 | 0 | 10 |
| `go/orchestrator/internal/budget/manager.go` | 0 | 11 | 0 | 11 |
| `go/orchestrator/internal/circuitbreaker/circuit_breaker.go` | 1 | 6 | 0 | 7 |
| `go/orchestrator/internal/daemon/approvals.go` | 1 | 3 | 0 | 4 |
| `go/orchestrator/internal/daemon/claims.go` | 2 | 4 | 0 | 6 |
| `go/orchestrator/internal/daemon/conn_handler.go` | 2 | 5 | 0 | 7 |
| `go/orchestrator/internal/daemon/dispatch_bridge.go` | 1 | 4 | 0 | 5 |
| `go/orchestrator/internal/daemon/hub.go` | 2 | 5 | 0 | 7 |
| `go/orchestrator/internal/db/event_log.go` | 0 | 2 | 1 | 3 |
| `go/orchestrator/internal/degradation/manager.go` | 1 | 4 | 0 | 5 |
| `go/orchestrator/internal/degradation/strategy.go` | 1 | 3 | 0 | 4 |
| `go/orchestrator/internal/httpapi/streaming.go` | 0 | 4 | 0 | 4 |
| `go/orchestrator/internal/interceptors/workflow_interceptor.go` | 1 | 4 | 0 | 5 |
| `go/orchestrator/internal/metrics/metrics.go` | 1 | 11 | 0 | 12 |
| `go/orchestrator/internal/policy/engine.go` | 2 | 4 | 0 | 6 |
| `go/orchestrator/internal/server/session_service.go` | 1 | 4 | 0 | 5 |
| `go/orchestrator/internal/session/manager.go` | 0 | 6 | 0 | 6 |
| `go/orchestrator/internal/skills/loader.go` | 0 | 5 | 0 | 5 |
| `go/orchestrator/internal/skills/models.go` | 0 | 4 | 0 | 4 |
| `go/orchestrator/internal/skills/paths.go` | 0 | 4 | 0 | 4 |
| `go/orchestrator/internal/skills/registry.go` | 0 | 7 | 0 | 7 |
| `go/orchestrator/internal/tracing/tracing.go` | 0 | 5 | 0 | 5 |
| `go/orchestrator/internal/vectordb/client.go` | 0 | 6 | 0 | 6 |
| `go/orchestrator/internal/vectordb/search.go` | 1 | 4 | 0 | 5 |
| `go/orchestrator/internal/vectordb/validation.go` | 0 | 2 | 0 | 2 |

## hold 清单（4 条，全部因位于 Go 原始字符串内）

- `go/orchestrator/cmd/gateway/internal/handlers/session.go:278-284` — 标记在原始字符串内，删除会改变 SQL 常量：该注释块整段位于反引号原始字符串（传给 db.GetContext 的 SQL）之中，删注释等于改写查询字面量；且同一事实已由 [SG2:ch.session.003/004/005] 覆盖，但位置决定只能 hold。
- `go/orchestrator/internal/activities/supervisor_memory.go:395-401` — 标记在原始字符串内，删除会改变 SQL 常量：该注释块整段位于 Go 反引号原始字符串（传给 db.GetContext/ExecContext 的 SQL）之中，删注释等于改写查询字面量，故 hold。
- `go/orchestrator/internal/activities/supervisor_memory.go:409-415` — 标记在原始字符串内，删除会改变 SQL 常量：该注释块整段位于 Go 反引号原始字符串（传给 db.GetContext/ExecContext 的 SQL）之中，删注释等于改写查询字面量，故 hold。
- `go/orchestrator/internal/db/event_log.go:52-58` — 标记在原始字符串内，删除会改变 SQL 常量：该注释块整段位于 Go 反引号原始字符串（传给 db.GetContext/ExecContext 的 SQL）之中，删注释等于改写查询字面量，故 hold。

## 备注

- 块内行号/数字有漂移或自相矛盾的，已在对应 `reason`/`facts` 里注明（例：compression 阈值表实为 8000/32000/128000/200000；memory_extract 行号 527→572、282→313；session/manager.go 527 行→565 行；scientific 阈值 0.75→0.85）。
- `rewrite` 的 facts 只写与代码对得上的事实，块里说错的地方按代码取值并在 facts 末尾注明。
