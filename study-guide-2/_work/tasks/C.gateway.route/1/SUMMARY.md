# SUMMARY — C.gateway.route（Gateway HTTP 接入层）

核对对象：当前工作树（9 个源文件已带 SG2 批注；行号以当前文件为准）。
本文件只写能指回 findings.jsonl 的结论；每条后括注证据 ID。

## 1. 路由注册：没有框架，逐条手写

网关用标准库 `http.ServeMux`（Go 1.22 的「方法 + 路径」模式），没有 chi/gin，也没有全局 `Use()` 链。每条路由自己把中间件一层层包起来，所以「哪些路由有哪几层」必须一条条读，不能从一个地方推断全局策略。E-gw.001

提交相关的两条：

| 路由 | handler | 中间件（外→内） | 证据 |
|---|---|---|---|
| `POST /api/v1/tasks` | `SubmitTask` | tracing → auth → validation → rateLimiter → idempotency | E-gw.002 |
| `POST /api/v1/tasks/stream` | `SubmitTaskAndGetStreamURL` | 同上五层 | E-gw.003 |

读路径并不对称：

- `GET /api/v1/tasks/{id}` → 只有 tracing → auth → validation，**没有限流、没有幂等**。E-gw.004
- `GET /api/v1/tasks/{id}/stream` → 同上三层，SSE 入口不经过限流。E-gw.005
- `GET /api/v1/tasks/{id}/control-state` 反而是 GET 里少见的带 rateLimiter 的一条。E-gw.047
- 取消/暂停/恢复（POST）都是五层齐全，和提交一致。E-gw.046
- `/health`、`/readiness`、`/metrics`、`/openapi.json`、`POST /auth/register`、`POST /auth/refresh` 完全不套中间件。E-gw.048

最外层只有一个 CORS 包装 `corsMiddleware(mux)`，它包住整个 mux，所以 OPTIONS 预检在鉴权之前就 200 返回，不消耗限流额度。E-gw.010 / E-gw.043

## 2. 五层中间件各自做什么、失败长什么样

**tracing（最外）**：从 `traceparent` → `X-Trace-ID` → `X-Request-ID` 取一个 ID，取不到就生成；写进字符串键的 context，并把 `X-Trace-ID`/`X-Span-ID` 设到响应头，然后无条件放行。这一层不会产生任何 4xx/5xx。E-gw.012

要点：这个 ID 只在响应头和 Debug 日志里出现，不进 gRPC metadata——真正跨进程传的是客户端自己带的 `traceparent`（`withGRPCMetadata` 原样抄）。E-gw.045

**auth**：取 token 的顺序是 `X-API-Key` → `Authorization: Bearer` → query（仅 SSE）；没带 → 401 `{"error":"Authentication required"}`，带了但校验失败 → 401 `{"error":"Invalid token"}`，两者都带 `WWW-Authenticate: Bearer realm="Shannon API"`，且都不调用 next。E-gw.009

query 取 token 只对 `GET` 且路径前缀为 `/api/v1/stream/` 或 `/v1/ws/` 开放。`GET /api/v1/tasks/{id}/stream` 不匹配这两个前缀，所以浏览器 EventSource 直接连它会拿到 401——能用的地址是 `/api/v1/stream/sse?api_key=...`。E-gw.039

**GATEWAY_SKIP_AUTH 的两道闸**：

1. 启动时：环境变量非空就只打一条 Warn，不再让 features.yaml 的 `gateway.skip_auth` 覆盖；只有环境变量为空时才把配置值写回环境变量。E-gw.006
2. 请求时：`skipAuth == "1"` 还必须 `ENVIRONMENT` 是 development/dev/test 才放行；否则不仅不放行，还按 401 拒绝并打 SECURITY WARNING——只设 skip 而环境名不对，等于把整个网关锁死（空字符串也落入拒绝分支）。E-gw.007

放行时不是清空身份，而是伪造一个 admin 上下文：默认 user/tenant 是固定 UUID，可被 `x-user-id`/`x-tenant-id` 头覆盖（必须是合法 UUID），并置 `AuthBypassed`。这个身份直接决定下游租户归属，也决定限流桶和幂等键。E-gw.008

**validation**：按「方法 + 路径」分支校验参数（分页、status 白名单、last_event_id、路径 ID 正则）。**POST /api/v1/tasks 与 POST /api/v1/tasks/stream 不命中任何 case，等于直接放行**——提交请求的字段校验全部发生在 handler 里。E-gw.013 / E-gw.014

**rateLimiter**：先从 ctx 取 `UserContext`，取不到 401 `Authentication required`；`TenantID` 为零值 401 `Tenant context required`（这两种 401 的 body 是 `{"error":"Unauthorized","message":...}`，没有 WWW-Authenticate 头）。档位只在这之后才可能降级为 free。E-gw.020

限流键分两种：API key 调用按 `ratelimit:key:{APIKeyID}`、档位取 `APIKeyTier`；否则按 `ratelimit:user:{UserID}`、档位取 `TenantPlan`。也就是「计数按主体、档位按套餐」，没有租户级共享配额。E-gw.019

三个固定窗口（minute/hour/day）依次 INCR 再比较，任一超限立即 429 并带 `Retry-After` 与 `{error,message,window}`。计数先于判断，被拒的请求也已经 +1。E-gw.021

Redis 计数失败时该窗口 `continue`（fail open），只打 Error 日志：限流器故障不会把全站打成 429，代价是这段时间没有限额。E-gw.022

**idempotency（最内）**：只处理 POST，且必须带 `Idempotency-Key` 头，否则原样放行。键 = sha256(幂等键 + userID + URL 路径 + 原始 body) 前 16 位，前缀 `idempotency:`；换用户、换路径、换 body 都不命中同一条缓存。E-gw.015 / E-gw.016

只有 2xx 会被缓存（TTL 24h）；命中时回放原状态码/头/体，并加 `X-Idempotency-Cached: true`。因为幂等在最内层，重放请求照样要过鉴权、照样计一次限流。E-gw.017

两个必须说清的限定：其一，这是「事后回放」不是并发去重——没有 SETNX/锁，两个并发的相同请求都会穿透到 orchestrator 各提交一次；其二，回放的头里包含第一次响应当时的 `X-Trace-ID`，重放响应带的 trace 号属于第一次请求。E-gw.017 / E-gw.018

## 3. SubmitTask：解析 → 转换 → gRPC → 响应 → 错误映射

1. 从 ctx 取 `UserContext`，取不到 401；给 body 套 40MB 的 `MaxBytesReader`（`attachments.MaxMultimodalBodyBytes`）。E-gw.023 / E-gw.050
2. `json.Decode` 失败 → 400 `Invalid request body: ...`。E-gw.023
3. 唯一必填字段是 `query`；若 `context.attachments` 是非空数组，query 可为空并被替换成占位文本 `[User sent file attachments]`（其它类型不算附件，仍然 400）。E-gw.024
4. 没传 `session_id` 就当场生成 UUID，随 `X-Session-ID` 回传，并写进 `Metadata.SessionId`；下游分不清「新会话」和「没传」。E-gw.025
5. 内联 base64 附件在转发前抽到 Redis，context 里只留引用；这一步失败 400，任务不提交。E-gw.051
6. 组装 gRPC 请求时只显式装 5 个字段：`Metadata.UserId/TenantId/SessionId/Labels` 与 `Query`。userId/tenantId 来自鉴权中间件，不是请求体字段。E-gw.026
7. `applyTaskContextAndLabels` 承担全部字段转换与校验：skill 展开（未知 400 / disabled 400 / dangerous 且非 admin|owner 且无 `skills:dangerous` 则 403）、`model_tier` 只认 small/medium/large、`provider_override` 13 家白名单、`research_strategy` 四档、`max_iterations` 1..50、`max_concurrent_agents` 1..20、`mode` 写进 labels 而不是 context。任一失败直接写 4xx 并返回 false，SubmitTask 随即 return，不发 gRPC。E-gw.027 / E-gw.052 / E-gw.053 / E-gw.054 / E-gw.055
8. context map 用 `structpb.NewStruct` 转成 proto Struct；转换失败只 Warn，`grpcReq.Context` 保持 nil，请求继续——即上下文丢了但任务照跑。E-gw.028
9. 提交前 `withGRPCMetadata` 把 `X-API-Key`、`Authorization`、`traceparent` 和 user/tenant ID 写进 gRPC metadata。E-gw.045
10. **真正的交接点是 `resp, err := h.orchClient.SubmitTask(ctx, grpcReq)`**。网关同步等这一次 RPC 的应答，拿到的是任务标识而不是结果；之后不再持有任何东西。E-gw.029
11. 错误映射只有三条：`InvalidArgument` → 400（透传 st.Message()）、`ResourceExhausted` → 429（固定文案 `Rate limit exceeded`）、其余（含非 status 错误）→ 500。下游新增错误码不会自动出现，一律落 500。E-gw.030
12. 成功响应：200 + `TaskResponse{task_id, status(resp.Status.String()), message, created_at(网关 time.Now())}`；`workflow_id` 与 `session_id` 只在响应头 `X-Workflow-ID` / `X-Session-ID`，body 里没有。E-gw.031 / E-gw.056

一个浏览器侧的后果：CORS 的 Expose-Headers 列表里没有 `X-Workflow-ID`，所以前端 JS 读不到这个头，只能用 body 里的 `task_id`（本仓约定两者同值）。E-gw.044

## 4. 三个变体与普通提交的差异

**SubmitTaskAndGetStreamURL（POST /api/v1/tasks/stream）**：解析、补会话、附件外置、字段转换、错误映射与 SubmitTask 完全同构，差别只在返回：成功是 **201 Created**，body 只有 `{workflow_id, task_id, stream_url}`，另加 `Link: <...>; rel=stream`；`stream_url` 指向 `/api/v1/stream/sse?workflow_id=...`，**不是** `/api/v1/tasks/{id}/stream`。它自己不等结果、不维持长连接。E-gw.032 / E-gw.033

**GetTaskStatus（GET /api/v1/tasks/{id}）**：先调 gRPC `GetTaskStatus`，请求体只有 `TaskId`；`NotFound` → 404，其余 → 500。拿到状态后再**直连 Postgres** 查 `task_executions WHERE workflow_id = $1 LIMIT 1`，补 query/session/mode/model/provider/token 用量/cost/response/metadata；扫描失败只 Warn，响应仍 200。proto 没有时间戳，`created_at`/`updated_at` 被填成当前时间，不代表任务真实时间。E-gw.034 / E-gw.035 / E-gw.036

两条查询都只按 ID 过滤，**本层不带 tenant/user 条件**；真正的归属校验在下游 `service.go::GetTaskStatus`，而且是有条件的：只有 Temporal memo 里存在租户字段时才比较，memo 缺失就静默放行（该文件另属其他任务范围，此处仅作边界说明）。E-gw.034 / E-gw.035

**StreamTask（GET /api/v1/tasks/{id}/stream）**：函数体只有「取 id → 拼 URL → 复制 types/last_event_id → 307」。它不订阅、不写任何 SSE 帧，也不自己查权限（靠前面三层中间件）。307 之后是一次全新请求，要重新过中间件与鉴权。E-gw.037 / E-gw.058

事件内容的真正来源：网关把 `/api/v1/stream/sse` 反向代理到 `ADMIN_SERVER`（默认 `http://orchestrator:8081`），转发前把路径改写成 `/stream/sse`、删掉 query 里的 token/api_key，`FlushInterval = -1` 保证每帧立即 flush；admin 侧 `handleSSE` 只认 query 里的 `workflow_id`。E-gw.040 / E-gw.041 / E-gw.042 / E-gw.059

因此三者的「状态来源」并不相同：提交只拿标识；状态查询是 Temporal（DB 兜底）+ 网关直连 DB 补元数据；流式是 admin server 按 workflow_id 回放并订阅事件。

## 5. 候选批注锚点（供批注组使用）

1. `go/orchestrator/cmd/gateway/main.go` :: `main` :: `tracingMiddleware(authMiddleware(validationMiddleware(rateLimiter(idempotencyMiddleware(http.HandlerFunc(taskHandler.SubmitTask)))))` 这一串嵌套调用的首行（现 325 行区域） — 建议 ID `gw.chain-order`。语义：顺序即语义，幂等在最内层意味着重放也要过鉴权与限流。
2. `go/orchestrator/cmd/gateway/internal/middleware/validation.go` :: `(*ValidationMiddleware).Middleware` :: `switch {` 的 case 列表（31 行起） — 建议 ID `gw.validation-noop-post`。语义：这张表里没有 POST /api/v1/tasks，提交体的校验在 handler，不在这里。
3. `go/orchestrator/cmd/gateway/internal/middleware/idempotency.go` :: `(*IdempotencyMiddleware).Middleware` :: `if recorder.statusCode >= 200 && recorder.statusCode < 300 {`（145 行） — 建议 ID `gw.idem-replay-only`。语义：缓存的是「已完成响应」，不是并发锁；失败不缓存，重试可穿透。
4. `go/orchestrator/cmd/gateway/internal/handlers/task.go` :: `(*TaskHandler).StreamTask` :: `http.Redirect(w, r, redirectURL, http.StatusTemporaryRedirect)`（1342 行） — 建议 ID `gw.stream-redirect`。语义：这个 SSE 入口只做 307，真正的订阅在 admin 的 /stream/sse，重定向后要重新鉴权。
5. `go/orchestrator/cmd/gateway/internal/handlers/task.go` :: `(*TaskHandler).SubmitTask` :: `resp, err := h.orchClient.SubmitTask(ctx, grpcReq)`（753 行） — 建议 ID `gw.submit-handoff`。语义：HTTP 与 orchestrator 的唯一交接点，返回的是标识不是结果。该行已有 `[SG2:gw.grpc-call]`，若要复用需先合并而非新增。
6. `go/orchestrator/cmd/gateway/internal/middleware/auth.go` :: `(*AuthMiddleware).Middleware` :: `if skipAuth == "1" {` 后的 ENVIRONMENT 判断（49 行） — 建议 ID `gw.skipauth-second-gate`。语义：skip 只是第一道闸，环境名不对会被反锁成 401。

## 6. 未解决 / 边界

- admin server `handleSSE` 的回放与订阅实现（`internal/httpapi/streaming.go` 全文、`streaming/manager.go`）本次只确认入口与参数契约，未逐行核对。
- `service.go` 的 memo 条件租户校验、`DefaultShannonConfig()` 里 `SkipAuth: true` 的默认值影响面，均属其他任务范围，本文件仅作边界提示。
- 前端是否直接用 EventSource 连 `/api/v1/stream/sse`（而非 `/api/v1/tasks/{id}/stream`）只能从代码约束推断，未核对前端源码。

## 7. 复验方法

```bash
cd /d/F/ZedProjects/Shannon
# 1) 证据条数与格式（每行应可 json.loads，snippet<=120，line 处能匹配原文）
python - <<'PY'
import json
rows=[json.loads(l) for l in open("study-guide-2/_work/tasks/C.gateway.route/1/findings.jsonl",encoding="utf-8")]
print(len(rows), max(len(r["snippet"]) for r in rows))
PY
# 2) 中间件顺序：直接看嵌套字面
sed -n '320,390p' go/orchestrator/cmd/gateway/main.go
# 3) skip-auth 两道闸
sed -n '54,71p' go/orchestrator/cmd/gateway/main.go
sed -n '43,56p' go/orchestrator/cmd/gateway/internal/middleware/auth.go
# 4) 确认工作树未被本任务改动（应仍只有 9 个 M，均来自既有 SG2 批注）
git status --short
```
