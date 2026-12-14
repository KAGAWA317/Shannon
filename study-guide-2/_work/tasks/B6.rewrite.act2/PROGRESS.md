# B6.rewrite.act2 — activities 剩余 rewrite 块

范围：`study-guide-2/_work/reports/legacy-blocks.jsonl` 中 `classification=='rewrite'`、未 applied、path 以
`go/orchestrator/internal/activities/` 开头的块。

- 过滤后 45 块；其中 3 块（`lb-eb653db556` context_compress.go、`lb-1553e7a18f`/`lb-4cd38c28ef` evaluate.go）
  已在 `B6.rewrite.act/1/draft.jsonl` 起草，本批不重复，故本批实做 **42 块**。
- 任务点名的 citation_agent.go / intermediate_synthesis.go / memory_extract.go / consensus_memory.go /
  compression_activities.go 的 rewrite 块均已 applied，不在本批。

## 进度

| 文件 | 块数 | 已起草 |
|---|---|---|
| synthesis.go | 7 | 7 |
| session.go | 5 | 5 |
| session_title.go | 5 | 5 |
| p2p.go | 6 | 0 |
| supervisor_memory.go | 6 | 0 |
| research_plan.go | 3 | 0 |
| stream_messages.go | 3 | 0 |
| subquery_generator.go | 3 | 0 |
| research_refine.go | 2 | 0 |
| synthesis_templates.go | 2 | 0 |

合计：17 / 42。

## 已核出的旧块错误（改写时已修正）

- synthesis.go「跳过」块把 `filterLowQuality` 的低质行过滤算进 `sanitizeAgentOutput` 那一段；实际本段做的是
  剥 XML tool 标签 + 整节删除 `## Sources` + 删裸 URL/链接行。
- synthesis.go 兜底块称「兜底会发一条恢复事件」；四个调用点里 `read body failed` 那条是
  `fallback(false, …)`，不发 ErrorRecovery，前端看不出降级。
- session.go 导读块称「唯一往会话里写东西的地方」；同轮 `session_title.go` 也写同一份 session JSON。
- session.go 截断块称 manager 侧是 1000；manager 默认值其实是 500，1000 来自 `config/shannon.yaml`。
- session_title.go 块称 `MaximumAttempts=1` 在本文件；实际在 `orchestrator_router.go` 的调用点。

## 约定

- 首行 `// [SG2:go6.<短名>] …`；续行只写条件/字段变形/静默后果/失败分支，不带 `[SG2:`。
- 每条 2–3 行，每行 ≤230 字符；不写「下一站 / 第几步 / 旧行号 / HTML 路径」。
- 行号已因前批插入而漂移，全部按内容 grep 定位后再核数。
