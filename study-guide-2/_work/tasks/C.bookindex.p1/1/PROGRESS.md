# C.bookindex.p1 — 原书第 1–15 章「本地实现对应」证据表

任务 ID：C.bookindex.p1（角色 C）
尝试号：1
开始时间：2026-12-12

## 协议
1. 先建目录 + PROGRESS.md（本文件）。
2. 每章一行，追加到 `rows.jsonl`（JSONL，UTF-8，一行一对象）。
3. 最后写 `SUMMARY.md`。

## 分类口径
- `direct`：有可直接指出的实现（真实文件 + 符号）。
- `partial`：部分对应，或只在某条执行路径/某个 provider 生效。
- `concept`：只有概念相关的代码（命名/注释/数据结构），无对应机制。
- `not_found`：已检索但未发现（必须写 `searched`）。
- `out_of_scope`：桌面/部署/外部产品等仓库范围外。

## 章节清单（01–15）
01 Agent 的本质 / 02 ReAct 循环 / 03 工具调用基础 / 04 MCP 协议详解 /
05 Skills 技能系统 / 06 Hooks 与事件系统 / 07 上下文工程 / 08 记忆架构 /
09 多轮对话设计 / 10 Planning 模式 / 11 Reflection 模式 / 12 Chain-of-Thought /
13 编排基础 / 14 DAG 工作流 / 15 Swarm 模式

## 进度
- [x] 读取 brief v2、建目录、建 PROGRESS.md
- [x] 读 6 个 C 组 SUMMARY.md（gateway/orchestrator/workflows/activities/rust/python，只作线索）
- [x] 逐章 rg + 打开命中文件确认（55 条 evidence 全部路径+符号校验通过）
- [x] rows.jsonl 15 行（章号 1–15 连续唯一）
- [x] SUMMARY.md

## 结论
- direct 13（01,02,03,05,07,08,09,10,11,12,13,14,15）
- partial 2（04 MCP 只有 HTTP 代理；06 有事件流、无用户 Hooks）
- concept 0 / not_found 0 / out_of_scope 0

## 关键文件（本人打开确认）
- go/orchestrator/internal/workflows/patterns/{react.go,reflection.go,chain_of_thought.go,registry.go}
- go/orchestrator/internal/workflows/strategies/{react.go,dag.go}
- go/orchestrator/internal/workflows/{orchestrator_router.go,swarm_workflow.go}
- go/orchestrator/internal/activities/{agent.go,decompose.go,semantic_memory.go,memory_extract.go,evaluate.go,lead.go,compression_activities.go,context_compress.go,stream_events.go}
- go/orchestrator/internal/{skills/*.go,session/*.go,streaming/manager.go,policy/engine.go,vectordb/search.go}
- go/orchestrator/cmd/gateway/internal/handlers/{task.go,skills.go}、cmd/gateway/main.go
- python/llm-service/llm_service/{mcp_client.py,tools/{base.py,registry.py,mcp.py},api/{agent.py,tools.py}}
- rust/agent-core/src/{tools.rs,tool_registry.rs,grpc_server.rs}
