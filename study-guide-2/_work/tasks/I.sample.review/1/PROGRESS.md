# I.sample.review / 1 — 进度

## 已核实（上一轮）

- brief v2 规则全文（178 行）
- `git diff` 全量：9 个文件、36 行新增、0 行删除；全部为整行 `//` 或 `#` 的 `[SG2:...]` 注释
- 网关路由 `POST /api/v1/tasks`：main.go:324-336 五层嵌套 tracing → auth → validation → ratelimit → idempotency → SubmitTask；main.go:240-244 闭包构造
- `handlers/task.go` SubmitTask 638-808
- `server/service.go`：workflowID 表达式 742、workflow 类型 switch 1167-1195、ExecuteWorkflow 1202、write-on-submit 1209-1239
- `orchestrator_router.go`：三条进入 SimpleTaskWorkflow 的路径（318-336 skip_synthesis 早路由、1349 case isSimple、1645/1656 mode 路由），isSimple 计算 1144

## 待办（本轮）

- [ ] simple_workflow.go：`.Get` / ActivityOptions / ParentWorkflowID
- [ ] simple_task.go：全分支
- [ ] registry.go
- [ ] GetTaskStatus / watchAndPersist
- [ ] llm_client.rs
- [ ] agent.py agent_query
- [ ] simple-task.html 18 step 逐条核对
- [ ] 页面断链 / 无脚本可读性 / 控制台 / 明暗主题 / 窄屏
- [ ] 文字质量
- [ ] issues.jsonl / REPORT.md

## 边界

只写本目录；不改源码、不改页面、不做 Git 写操作、不启服务。
