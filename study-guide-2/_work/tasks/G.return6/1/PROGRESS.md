# G.return6 — 进度与交付

任务：续接 `G.simple.return/1/EVIDENCE.md`，对照实码补 `02-simple-task` 中 `s13`/`s14` 与 `s17` 之间的结果回传；只写本目录。

## 状态

- [x] 读 brief、总控 §2/5/6/9、当前 `02-simple-task.json`、`notes.json`/`targets.json`
- [x] 核对 `simple_task.go`、`simple_workflow.go`、`orchestrator_router.go`、`helpers.go`、`opts.go`、`service.go` 边界
- [x] 写 `blocks.json`（1 个 h2 + 5 个 step，位置 s14→s17）
- [x] 写 `targets.fragment.json`（3 条新目标；2 条复用）
- [x] 写 `notes.fragment.json`（5 条批注建议）
- [x] 写 `EVIDENCE.md`（19 条证据 + 缺口 + 合并步骤）
- [x] `guide.py locate --strict` 实测 3/3 新目标可解析（355/614/1160）
- [x] `annotate.py plan` 预演 5/5 批注插入点唯一（未应用）
- [ ] 主代理合并 blocks/targets/notes 并 build（本任务不做）

## 已知缺口

- 父流程 `.Get` 与 `return result, err` 无紧邻唯一批注锚点；`router.simple-result-return` 落在分支内唯一注释（1130 行），距代码目标约 30 行。详见 `EVIDENCE.md` §3。
- `blocks.json` 引用的 5 个 note_id 尚未进源码；合并批注前 `build` 会按预期报 `INVALID_STEP`。
