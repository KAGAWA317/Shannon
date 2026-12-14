# F.wf2.check / 1 — 进度

## 目标
复查 P5b-wf-final 批次已落地的 11 条 `wf2.*` 批注事实，以及这些批注相邻旧教学块（含 `[CHnn]`）的陈述是否与当前源码一致；产出 `review.jsonl`（逐条 note_id + 相对文件:符号 + 实证 + 上下文 + 更正建议）与 `SUMMARY.md`。只读源码，不改任何业务文件。

## 输入
- 规则：`Shannon-Study-Guide-2-DeepSeek.md` §2/5/6/7；`study-guide-2/_work/brief.md`
- 计划：`study-guide-2/_work/changes/P5b-wf-final/plan.json`（11 条 insert_note，全部 wf2.*）
- 应用记录：`study-guide-2/_work/changes/P5b-wf-final/applied.json/P5b-wf-final/applied.json`（steps/files 为空数组，与工作树实际不符，另行记录）

## 待复查 11 条
| # | note_id | 文件 | 当前行 |
|---|---|---|---|
| 1 | wf2.dag-strategy-failopen | strategies/dag.go | 361 |
| 2 | wf2.dag-success-despite-failure | strategies/dag.go | 1090 |
| 3 | wf2.research-early-exit | strategies/research.go | 5600 |
| 4 | wf2.research-subquery-budget | strategies/research.go | 5709 |
| 5 | wf2.swarm-failed-counted | swarm_workflow.go | 2835 |
| 6 | wf2.swarm-target-grows | swarm_workflow.go | 3511 |
| 7 | wf2.swarm-sweep-complete | swarm_workflow.go | 3953 |
| 8 | wf2.template-last-node | template_workflow.go | 265 |
| 9 | wf2.template-simple-node | template_workflow.go | 331 |
| 10 | wf2.wrap-reflection-budget | patterns/wrappers.go | 345 |
| 11 | wf2.wrap-reflection-swallow | patterns/wrappers.go | 364 |

## 状态
- [x] 读规则文件、brief、plan.json、applied.json
- [x] 确认 11 条批注均已在工作树（git diff 可见，全部为纯插入）
- [ ] 逐条读实现与调用者取证
- [ ] 相邻旧块（含 [CH11]）范围与证据登记
- [ ] 写 review.jsonl
- [ ] 写 SUMMARY.md
