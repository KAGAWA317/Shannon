# G.query6 / 1 进度

- 角色：G（HTML 内容稿，只交稿，不改源码、不改共享清单）。
- 已读：`study-guide-2/_work/brief.md`（v3 规则全文）、父级 `Shannon-Study-Guide-2-DeepSeek.md` §2/5/6/9、`_work/reports/R6/input.json`、`_work/state.json`、`content/pages/02-simple-task.json`、`content/targets.json`、`content/notes.json`。
- 现有产物核查：本目录此前不存在（无旧产物可保留）；目标页 35 个 block，`s17` 为最后一个 step，其后是 h2「这条路线最容易读错的四处」+ 4 行表格。`s17` 现状 `note_target == code_target == svc.status-temporal-first`，两个入口指同一行，不满足双跳转规则。
- 入站链接核查：`content/pages/00-index.json` 的表格行「任务结束了，查询和持久化仍有区别」→ `02-traces/simple-task.html#s17`；目标页 figure caption 里也有 `[用户查询与后台保存](#s17)`。因此保留 `s17` 这个 id 不动，新块插在它之后。
- 快照核对：`go/orchestrator/cmd/gateway/internal/handlers/task.go` = `1890b7e7…bb89`、`go/orchestrator/internal/server/service.go` = `be0433af…2d5d`、`go/orchestrator/cmd/gateway/main.go` = `1bbbf023…ef70`，与 R6 input.json 一致（未漂移）。
- 本轮交付：
  1. `evidence.jsonl`：查询链（gateway handler → gRPC → service）与观察者（watchAndPersist 两处转调、退出条件）逐条证据。
  2. `blocks.json`：插在 `s17` 之后的 step 数组（含一条同名调用 callout），每步一对 note/code 目标。
  3. `targets.fragment.json`：新增锚点；复用的既有锚点单独标注，不重复登记。
  4. `ANNOTATIONS.md`：整行批注计划（插入位置、前后锚点原文、预置 SHA-256、逆向操作）。
- 未做（按边界）：未改任何源码、未改 `content/*.json`、未跑服务/探针、未做 Git 写、未触碰旧站 `study-guide/`。
