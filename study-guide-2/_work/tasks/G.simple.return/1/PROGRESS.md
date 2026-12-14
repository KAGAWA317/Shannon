# G.simple.return — 进度

任务：补齐 `02-traces/simple-task` 样板「结果回传」段落（Activity.Get 之后 → 父流程消费与返回）。
只写本目录，不改正式文件。

## 状态

- [x] 读上级指南 §2/5/6/7/9/10、brief.md
- [x] 读 I.simple.restart/1/issues.jsonl（23 条）
- [x] 读样板当前稿 content/pages/02-simple-task.json（18 步，末段 s15-s18 为跨语言与查询）
- [ ] 读 simple_workflow.go 全文并定位结果构造、持久化、用量、尽力副作用
- [ ] 读父流程（orchestrator_router.go）如何消费子流程结果并返回
- [ ] 读错误判别（activity error vs 业务 Success=false）
- [ ] 核对 notes.json / targets.json 现有 note 是否覆盖，确定复用或新建
- [ ] 写 blocks.json（blocks 数组，anchor 用 result-*）
- [ ] 写 notes.fragment.json / targets.fragment.json（草案）
- [ ] 写 EVIDENCE.md
