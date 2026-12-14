# G.wf3.b — swarm 3 + template 2 + wrappers 2 SG2 批注草稿

## 范围
只写本目录（`study-guide-2/_work/tasks/G.wf3.b/1/`）：`notes.fragment.json`、`targets.fragment.json`、`PROGRESS.md`。
不改源码、不改页面、不 Git 写。

## 计划
1. [x] 建目录 + PROGRESS.md
2. [x] notes.fragment.json 先写 1 条占位
3. [x] 扩到 7 条（swarm 3 / template 2 / wrappers 2）
4. [x] targets.fragment.json 7 条，snippet 与 before 同串同缩进
5. [x] 自校：JSON 可解析、7/7、ID 不重
6. [x] 本地预演：merge.py notes → annotate.py plan（未 apply）

## 条目清单
| # | note_id | file | kind | scope |
|---|---------|------|------|-------|
| 1 | wf2.swarm-failed-counted | swarm_workflow.go | assign | SwarmWorkflow |
| 2 | wf2.swarm-target-grows | swarm_workflow.go | assign | SwarmWorkflow |
| 3 | wf2.swarm-sweep-complete | swarm_workflow.go | condition | SwarmWorkflow |
| 4 | wf2.template-last-node | template_workflow.go | assign | FinalResult |
| 5 | wf2.template-simple-node | template_workflow.go | call | executeSimpleTemplateNode |
| 6 | wf2.wrap-reflection-budget | wrappers.go | assign | (file scope) |
| 7 | wf2.wrap-reflection-swallow | wrappers.go | return | (file scope) |

## 校验记录
- JSON 均可解析；notes 7 / targets 7；note_id 唯一 7 个，与 target_id 一一对应，snippet==before。
- 7 个锚点在各自文件中 `count==1`：原始子串与 strip 后整行相等两种口径都是 1。
- `merge.py notes` → ok, ops=7, problems=[]。
- `annotate.py plan` → ok=True, problems=[]；7 条全部 INSERT，缩进与锚点行一致（3/5/3/1/1/1/2 个 tab）。
- `content/targets.json` 无 target_id 冲突；三个源文件无同 ID 的 `[SG2:]` 残留。

## 备注
- wrappers 两条落在 `reflectionPattern.Execute` 内，但该文件有 5 个同名 `Execute` 方法，工具的作用域扫描只命中第一个（reactPattern），故按任务要求改用文件级 scope：`{"allow_file_scope": true}`。
- 未做 targets 合并、未 apply、未更新 `content/notes.json`，留给批次总控。
- wrappers.go 两条锚点前后仍有旧 [CH11] 教学块；本任务不动源码，删不删由批次决定。
- 每条 2 行中文，首行 `// [SG2:<id>] `，不写行号、不引旧 [CH]。
