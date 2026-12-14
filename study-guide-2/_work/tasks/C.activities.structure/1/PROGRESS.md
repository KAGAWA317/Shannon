# PROGRESS — C.activities.structure / attempt 1

任务：清点 `go/orchestrator/internal/activities/` 全部 .go 文件与导出 activity，按职责分组；
精读 simple_task.go / agent.go / budget.go / semantic_memory.go / stream_messages.go / persistence.go。

## 状态（全部完成）

- [x] 建目录、读 brief v2
- [x] inventory.json（53 文件 → 7 个职责组，含已注册名、副作用、重试边界）
- [x] simple_task.go（E-act.006..012）
- [x] agent.go（E-act.013..035）
- [x] budget.go（E-act.036..051）
- [x] semantic_memory.go（E-act.052..057）
- [x] 事件：stream_events.go + streaming/manager.go Publish（E-act.058..061）
- [x] persistence.go（E-act.062..067）
- [x] SUMMARY.md（含 8 个锚点建议）

## 结果计数

- 文件：53；行数：24381
- 已注册 activity 名：84 处
- findings：67 条（E-act.001..E-act.067，snippet 最长 119 字符）

## 备注

- `stream_messages.go` 不是事件出口，是 `Msg*` 文案工厂；真正出口是 `stream_events.go::EmitTaskUpdate` → `streaming.Manager.Publish`（Redis Stream）。SUMMARY 第 7 节已说明这处与任务描述的偏差。

## 约束

不改源码、不 Git 写、不启服务、不联网。只写 `study-guide-2/_work/tasks/C.activities.structure/1/`。
