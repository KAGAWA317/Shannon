# C.bookindex.p3 — 原书第 31–45 章本地实现对应表

任务 ID：C.bookindex.p3｜角色 C（只读仓库，不写源码）
输出目录：study-guide-2/_work/tasks/C.bookindex.p3/1/

## 规则
- 只读仓库；不改源码；不 Git 写；不联网；不启服务。
- 每章一行追加到 rows.jsonl，最后写 SUMMARY.md。
- 分类：direct | partial | concept | not_found | out_of_scope

## 进度
- [x] 读 brief.md (v2)
- [x] 读 6 份 C 组 SUMMARY.md（activities.structure / orchestrator.core / python.llm / workflows.route / rust.core / simple.module）
- [x] 全仓定向搜索（tier / harness / agent loop / compress / truncate / tool result / defer / cache / watchdog / loop detect / parallel tool / computer）
- [x] 逐章亲自打开命中文件核对（39 个唯一文件）
- [x] rows.jsonl 15 行（json.loads 逐行验证）
- [x] 证据路径与符号脚本校验（85 条证据、82 条带符号，全部命中）
- [x] SUMMARY.md
- 状态：**已完成**

## 结果
- 分类计数：direct 7 / partial 7 / out_of_scope 1 / concept 0 / not_found 0
- direct：31、34、35、39、40、41、44
- partial：33、36、37、38、42、43、45
- out_of_scope：32（OpenClaw，源码树零命中）

## 产物
- `rows.jsonl` — 15 行，每行 chapter/title/class/mechanisms/evidence/routes/diff/confidence/searched
- `SUMMARY.md` — 逐章表、五处最大差异、6 条未解决项、复验命令
- `PROGRESS.md` — 本文件

## 章节清单
31 分层模型策略 / 32 OpenClaw 时代 / 33 Building on the Harness — Kocoro /
34 从 DAG 到 Agent Loop / 35 上下文压缩 / 36 Tool Result 预算与外溢 /
37 分层压缩 / 38 Deferred Tool Loading 与 Tool Search / 39 Prompt Cache 稳定性 /
40 持久化 Agent Loop / 41 运行中操控 Agent / 42 Agent 超时与 Watchdog /
43 卡循环检测 / 44 并行工具执行 / 45 Computer Use 上下文管理
