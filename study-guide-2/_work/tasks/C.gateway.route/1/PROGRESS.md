# PROGRESS — C.gateway.route / attempt 1

任务：读透 Shannon Gateway HTTP 接入层并落盘证据（只读，不改源码）。
基线：工作树 9 个源文件已带 SG2 批注；行号一律以当前工作树为准。

## 范围
1. `go/orchestrator/cmd/gateway/main.go` — /api/v1/tasks、/api/v1/tasks/stream 路由注册；中间件真实嵌套顺序；GATEWAY_SKIP_AUTH 两道闸
2. `go/orchestrator/cmd/gateway/internal/handlers/task.go` — SubmitTask / SubmitTaskAndGetStreamURL / GetTaskStatus / StreamTask
3. `go/orchestrator/cmd/gateway/internal/middleware/` — 幂等键作用范围、限流键、鉴权失败形态
   （注意：brief 写的 `internal/middleware/` 在仓库中不存在；实际位于 `cmd/gateway/internal/middleware/`）

## 步骤
- [x] 读 brief.md v2，确认禁止项
- [x] 创建输出目录 + PROGRESS.md
- [ ] 定位 main.go 路由注册与中间件装配
- [ ] 逐层核对中间件实现（tracing/auth/validation/ratelimit/idempotency）
- [ ] 核对 GATEWAY_SKIP_AUTH 两处判定
- [ ] 读 SubmitTask 全函数（解析→转换→gRPC→响应→错误映射）
- [ ] 读 SubmitTaskAndGetStreamURL / GetTaskStatus / StreamTask
- [ ] 走完 SSE 路径（StreamTask 的订阅来源与转发）
- [ ] 写 SUMMARY.md（含 3-6 个候选批注锚点）

## 约束
不启动服务、不联网、不做 Git 写操作、不改任何源码。每核实一层立即 append findings.jsonl。
