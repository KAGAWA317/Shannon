# B6.cover.gateway — Gateway + Orchestrator 关键决定覆盖表

范围：`go/orchestrator/cmd/gateway/`（HTTP 入口、中间件、handler、proxy、OpenAI 兼容层）+ `go/orchestrator/internal/{server,registry,streaming,db,session,auth,interceptors,tracing,metrics,httpapi,policy}`。
只读源码，未参考任何 study-guide-2 页面，未改动任何源码。

## 计数

| 项 | 数量 |
|---|---|
| 关键决定总数 | **40** |
| covered_accurate | **16** |
| covered_partial | **4** |
| covered_wrong | **2** |
| missing | **18** |

按模块：gateway 23 条，orchestrator 17 条。gateway 里有 3 条指向 `internal/auth`、`internal/session` 的代码，因为它们的语义只在网关这条链上才被触发（API key 档位、会话缓存命中）。

按严重度：high 25 / med 14 / low 1（low 只有 proxy ErrorHandler 一条，其余不凑数）。

## 现有 SG2 的基线

- `cmd/gateway/` 内 SG2 批注 **34** 条；`internal/server` **11**、`internal/registry` **3**、`internal/streaming` **13**（合计 26）。
- `internal/db`、`internal/session`、`internal/auth`、`internal/interceptors`、`internal/tracing`、`internal/metrics`、`internal/httpapi`、`internal/policy` 里 SG2 批注为 **0**——本次 18 条 missing 里有 9 条出自这些目录。
- 另有大量 `[CH06]/[CH09]/[CH22]/[CH24]/[CH26]/[CH32]` 章节块注释（如 `auth/middleware.go`、`httpapi/streaming.go`、`metrics/metrics.go`）。本表只核对 SG2，所以这些位置若 SG2 缺位仍记为 missing，但报告在此标注：读者并非完全无解释，缺的是 SG2 层的口径。

## 最严重的 5 个缺口

1. **`GET /api/v1/tasks/{id}/events` 没有归属校验**（`handlers/task.go:1142`）。只按 `workflow_id` 查 `event_logs`，既不查 `user_id` 也不查 `tenant_id`，也不先向 orchestrator 确认归属。任意登录用户拿到/猜到 workflow ID 即可读到别的租户的完整事件流（含 agent 输出）。同一文件里 `SendSwarmMessage` 反而做了 `SELECT tenant_id, session_id FROM task_executions` 的显式校验，说明这是遗漏而非设计。

2. **`session.Manager.GetSession` 的本地缓存命中绕过租户检查**（`session/manager.go:227`）。租户比对只写在「从 Redis 反序列化」那条路径上；缓存命中直接 `return session, nil`，并且返回的是共享指针。同一个 session ID 在两条路径上隔离强度不同，且调用方改动会影响其它并发请求。

3. **`APIKeyTier` 被写死为 `"free"`，API key 永远停在免费档**（`auth/service.go:503`）。这是对现有 SG2 `ch.ratelimit.001` 的反证——它说「档位不来自 key 本身，而是 key 上记录的档位或租户套餐……提权发生在数据层」。实际是 Go 字面量；`api_keys.rate_limit_per_hour` 被 SELECT 出来后从未参与限流。`ValidateAPIKey` 同时每请求打 3 条 SELECT + 1 条审计 INSERT，且 `last_used` 更新在队列满时直接丢弃。

4. **`SaveTaskExecution` 的 `ON CONFLICT (workflow_id)` 无条件覆盖 status**（`db/task_writer.go:141`）。只有 `response` 用了 `COALESCE`，`status / total_tokens / total_cost_usd` 全部取 `EXCLUDED`。配合 `GetTaskStatus` 在**读**路径上 `QueueWrite` 写库（`server/service.go:1972`），任何一次终态轮询都可能把行改回旧值；`watchAndPersist` 的 `AND status NOT IN ('COMPLETED','FAILED')` 守卫（`service.go:2908`）只挡住两个终态，`CANCELLED`/`TIMEOUT` 仍会被覆盖。

5. **admin 的 `/stream/sse` 与 `/blob/` 完全没有鉴权**（`httpapi/streaming.go:97`、`:55`）。SSE 只要求 `workflow_id`，blob 只要求 key 以 `shannon:blob:` 开头（key 里就是 workflow ID），且 blob 回包带 `Cache-Control: private, max-age=604800`。网关的 OpenAI 流式路径还**直连**这个端点。整条 SSE 链上唯一没有身份的一跳，恰好是数据出口。

## 两条 covered_wrong 的反证

- `gw2.list-limit-fallback`（`task.go:1026`）称「传 limit=500 拿回 20 条、响应里没有任何提示」。反证：`GET /api/v1/tasks` 在 `main.go:323-333` 挂了 `validationMiddleware`，`validation.go:135` 对 `n > maxLimit(100)` 直接 `400 Invalid limit parameter`。handler 里 `if limit <= 0 || limit > 100 { limit = 20 }` 对这条路由**不可达**（对 `GET /tasks` 是死代码，对 `/events` 的 200 上限同理）。
- `ch.ratelimit.001`（`middleware/ratelimit.go:140`）关于档位来源的论断，见上面缺口 3。

## 四条 covered_partial 的偏差

- `gw.status-db-enrich`：讲了「补了哪些字段、失败只 Warn」，没讲这条 SQL 没有 user/tenant 条件（与缺口 1 同源）。
- `ch.streaming.001`：只讲 `FlushInterval=-1` 与 admin 侧 `WriteTimeout=0` 的配合，没讲 `main.go:1020` 这个 `WriteTimeout: 0` 作用在整台 server 上，所有普通接口也失去了写超时。
- `ch.session.004/005`：机制讲对了，但边界写成「Redis 只在一条 task 记录都没有时兜底」；代码是 `if dbErr == nil && aggregatedTokens > 0`，有行但聚合为 0 时同样退回 Redis。另外 004 与 005 是**同一段文字重复两次**（`session.go:174` 与 `:177`），ID 不同内容相同。
- `cross.seq-incr`：讲了 seq 失败保持零值，没讲后果——多帧 `id: 0`，SSE 的 `Last-Event-ID` 去重与续传会退化。

## 附：结构性问题（不计入 40 条）

- `ch.session.001/002` 在 `handlers/session.go` 与 `openai/session.go` 各出现一次，**note_id 重复**，无法唯一映射到一条批注。
- `ch.session.004` 与 `ch.session.005` 文字完全相同。
- `internal/policy`、`internal/metrics`、`internal/tracing` 已有质量很高的 `[CHxx]` 块注释，SG2 层是空的——若要补，应引用而非重写。

## 产物

- `decisions.jsonl`：40 行，每行一个 JSON；`evidence` 字段由脚本从源文件对应行**直接截取**（≤80 字符），非手写。
