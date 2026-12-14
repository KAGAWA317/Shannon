# PROGRESS — C.orchestrator.core / 尝试 1

任务：读透 Orchestrator 启动装配、gRPC 方法、Temporal 客户端与 Worker 注册、
SubmitTask / GetTaskStatus / watchAndPersist / SaveTaskExecution 行为与标识关系。

## 阶段清单

- [x] 读 brief.md（v2），确认禁止项：不改源码、不做 Git 写、不启服务、不联网
- [x] 确认路径：真实入口是 go/orchestrator/main.go；cmd/ 下只有 gateway（HTTP 进程）
- [x] P1 读 go/orchestrator/main.go：监听端口、gRPC 注册、Temporal client、Worker、健康检查
- [x] P2 读 internal/registry/registry.go：队列、workflow/activity 注册名
- [x] P3 读 internal/server/service.go：SubmitTask 全分支（433-1319）
- [x] P4 读 GetTaskStatus（1330-2280）/ watchAndPersist（2950-3116）/ getTaskStatusFromDB（3122-3208）
- [x] P5 读 db/task_writer.go SaveTaskExecution 与 db/client.go QueueWrite
- [x] P6 核实 WorkflowId / TaskId / GetRunID / DB 主键 / SessionID 关系
- [x] P7 写 SUMMARY.md + 6 个候选锚点
- [x] P8 逐条回读校验 findings 行号（94/94 命中）

## 产物

- PROGRESS.md（本文件）
- findings.jsonl：94 条，格式 {id,path,scope,kind,snippet,line,supports,limits}
- SUMMARY.md：启动装配、SubmitTask 全分支、标识关系表、watchAndPersist、写入语义、6 个锚点、未解决项、复验命令

## 关键发现（滚动）

1. 入口不是 cmd/；gRPC 端口 :50052 硬编码（main.go:447）。
2. `<-cfgReady`（main.go:397）无超时，配置初始化三条失败路径都不 close → 进程死等，
   而 admin HTTP 已监听，/health 仍返回 200。
3. task_executions 主键是独立随机 UUID（service.go:1230），API 的 task_id 是 workflowID，
   两者无关；所有查询走 workflow_id 列。
4. response.TaskId == response.WorkflowId，恒等；session_id 只出现在 Message 文本里。
5. watchAndPersist 的 pollInterval 是 Get 的超时不是 sleep；放弃窗口 6-66 分钟而非固定 1 小时。
6. GetTaskStatus 缺 temporalClient nil 检查（对比 SubmitTask:434）。
7. getTaskStatusFromDB 对 RUNNING/PAUSED 返回 UNSPECIFIED。
8. SaveTaskExecution 冲突时不更新 session_id/user_id/query/mode/started_at。

## 说明

- 行号仅作参考，最终行号由主代理工具重算。
- 记录时区分：代码默认值 / 配置覆盖 / 运行时传值。
- 未改任何源码，未做 Git 写操作，未启动服务，未联网。

## 观察（滚动）

- service.go 当前 4029 行、registry.go 412 行；brief §11 记的是 4019 / 410，
  差值来自已应用的 [SG2:] 批注。这印证工作树是批注后基线，行号不可直接沿用旧记录。
