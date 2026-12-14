# C.cross.mechanisms / 尝试 1 — 进度

任务：模块 09（跨层机制）追清晰：上下文/历史、记忆读写、存储缓存、预算、流式事件、控制信号、超时取消重试恢复、可观测性。
规则：只读源码，不改业务文件，不 Git 写，不启服务。产物仅在本目录。

## 范围清单（8 条机制）
1. [x] 上下文与历史：TaskInput.History / SessionCtx / convertHistoryForAgent / Python 侧 history — E-cross.001–016
2. [x] 记忆读写：semantic_memory.go / session_memory.go / record_query.go — E-cross.017–025
3. [x] 存储与缓存：db 写队列 / event_log / Redis 用点 / 缓存失效 — E-cross.042–044, 052–058
4. [x] 预算：budget.go 两条路径 / 幂等键 / 跨尝试重复计入 — E-cross.026–032
5. [x] 流式事件：stream_events.go → streaming.Manager.Publish → Redis Stream / 通知流 / 落库 / Gateway SSE — E-cross.033–041, 045–051
6. [x] 控制信号：workflows/control/handler.go 暂停/取消；SkipSSEEmit — E-cross.059–069
7. [x] 超时/取消/重试/重放/恢复：ActivityOptions / MaximumAttempts / watchAndPersist — E-cross.070–076
8. [x] 可观测性：日志/指标/usage 字段，真实值 vs 硬编码（Rust latency_ms=100）— E-cross.077–083

## 步骤
- [x] 建目录 + PROGRESS.md
- [x] 读源码（分 8 条机制，边读边追加 findings.jsonl）→ 83 条
- [x] 行号回验：所有 line 字段用 grep -n 对齐当前工作树
- [x] SUMMARY.md（含 8 个批注锚点建议 + 未解决项）

## 产出
- findings.jsonl：83 行（E-cross.001–083）
- SUMMARY.md：8 条机制 + 8 个候选批注锚点 + 4 条未解决项
