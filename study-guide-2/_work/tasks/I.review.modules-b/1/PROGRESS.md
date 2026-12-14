# I.review.modules-b / attempt 1 — 进度

任务：独立审校 07-agent-core、08-llm-service、09-cross-cutting、10-tradeoffs、11-book-index 五页与书章索引。
角色：I 组审校，未参与编写。只写本目录；不改源码/页面；不做 Git 写；不启服务。

## 审校对象

| 页面 | 内容源 | 依赖 |
|---|---|---|
| study-guide-2/07-agent-core/index.html | content/pages/07-agent-core.json | targets.json、notes.json、rust/agent-core/src/grpc_server.rs、llm_client.rs |
| study-guide-2/08-llm-service/index.html | content/pages/08-llm-service.json | targets.json、notes.json、python/llm-service/llm_service/api/agent.py |
| study-guide-2/09-cross-cutting/index.html | content/pages/09-cross-cutting.json | targets.json、notes.json、budget/memory/streaming 相关源码 |
| study-guide-2/10-tradeoffs/index.html | content/pages/10-tradeoffs.json | E.tradeoffs items.jsonl、源码 |
| study-guide-2/11-book-index/index.html | content/pages/11-book-index.json | 45 章 rows、源码证据 |

## 检查清单

- [ ] 先读源码基线：grpc_server.rs execute_task 四出口；python agent.py query/loop；budget/memory/streaming
- [ ] E.tradeoffs items.jsonl
- [ ] 45 章 rows 与书章索引唯一性/分类/证据
- [ ] 07：流式 vs 非流式是否同一条；Complex 只读 history 的不对称；usage 伪装 tool_result
- [ ] 08：query/loop 事实、条件、行号
- [ ] 09：机制是否从产生点写到消费点
- [ ] 10：是否把判断写成作者动机
- [ ] 11：45 章唯一、分类与证据相符
- [ ] 双入口行号与站内链接
- [ ] 每页一个问题行 → issues.jsonl
- [ ] REPORT.md（每页 PASS/REWORK + 统计）

## 进展日志

- [start] 读 brief.md v2、content/README.md；建立本目录。
