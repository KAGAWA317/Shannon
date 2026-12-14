# I.review.0106 — 独立审校进度

范围：`study-guide-2/01-architecture/index.html`、`study-guide-2/06-activities/index.html`
及对应 `content/pages/01-architecture.json`、`06-activities.json`。

审校员：I 组独立审校（未参与编写）
任务目录：`study-guide-2/_work/tasks/I.review.0106/1/`

审校时段：2026-12-12 21:52–22:05 (UTC+8)

## 检查项

| # | 项 | 状态 | 结论 |
|---|---|---|---|
| 0 | 建目录 / 写 PROGRESS | DONE | — |
| 1 | 01 服务/端口表（gateway 8080 / orchestrator 50052,8081 / agent-core 50051 / llm-service 8000 / temporal 7233） | DONE | 通过（I-01） |
| 2 | 01 对象生命周期表（Task/Workflow/Run/Session/Agent/Message/ToolResult 创建者与存储） | DONE | 通过；ToolResult「可选 Qdrant」待补出处（I-02 / I-09） |
| 3 | 01 三个 step：两按钮不同行 + 语句正确（registry 注册名 / Rust→Python /agent/query / 查询先读 Temporal） | DONE | s1、s3 行号失效（I-03 / I-04）；s2 通过（I-05） |
| 4 | 06 职责分组表（执行/分解合成/记忆会话/预算/事件/存储/其他） | DONE | `agent_forced.go`、`decomposition.go` 不存在（I-06 / I-07） |
| 5 | 06 六个 step：默认 python_executor / 流式开关 / 预算截断 / 事件无条件 nil / 持久化队列 / forced-tools 重复判定 | DONE | 行号全对（I-08）；s6「后续动作不同」不成立（I-10）；跨文件 hint 错（I-11） |
| 6 | 站内链接、上/下一站 | DONE | 0 断链；06 缺下一站（I-14） |
| 7 | 无脚本时 path:line 可读（note/code target 解析） | DONE | 机制成立（I-15），但受 I-03/I-04 影响 |
| 8 | 写 REPORT.md + 统计 | DONE | 01 REWORK / 06 REWORK |

## 统计
- 待修 10：P1×5（I-03、I-04、I-06、I-07、I-17）、P2×2（I-10、I-14）、P3×3（I-09、I-11、I-12）
- 通过/备注 7：I-01、I-02、I-05、I-08、I-13、I-15、I-16

## 备注
- 审校期间（21:54:31）`registry.go`、`service.go` 被外部重写，行号 -26/-149；页面构建于 21:32:14，故 01 s1/s3 失效。详见 REPORT.md（I-17）。

问题单：`issues.jsonl`（17 行）；报告：`REPORT.md`。
