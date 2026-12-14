# PROGRESS — I.simple.restart（attempt 1）

任务：独立从普通任务的真实调用点还原「路由 → 下游 → 返回」，再检查当前首页、`02-traces/simple-task.html` 与双入口是否匹配，查样板验收证据缺口。
规则：`_work/brief.md` v2、总控 Prompt §9.4 / §10 / §11.3。只写本目录；Git 只读；不启服务、不联网、不安装、不读凭据、不控制桌面。

## 步骤计划

1. 基线核对：HEAD、工作树改动范围、页面与内容源 hash、工具清单（只读）。
2. 独立还原调用链（不看作者稿，先自己读源码）：
   - 路由注册与中间件 → Handler → gRPC 发起点
   - `SubmitTask`：workflow 选择、`ExecuteWorkflow`、初始写库、响应、观察者
   - `OrchestratorWorkflow` 三条进 Simple 的入口与提前返回
   - `SimpleTaskWorkflow` → `ExecuteSimpleTask` → `executeAgentCore` → Rust → Python → 返回消费
   - 查询与后台保存（`GetTaskStatus` / `watchAndPersist`）
3. 页面事实核对：逐 step 把页面文字与真实语句比对；重点查条件、先后、谁等谁、返回值。
4. 首页 / 路线总览 / 双入口匹配：链接可达、每步两个按钮、note 目标命中 `[SG2:]`、code 目标落在所讲语句、两按钮不同行。
5. 证据缺口：静态语义检查、真实浏览器（`file:`）、真实 Zed 点击三层是否分别有记录；命令启动 / 注册表 / 无头解析是否被当成点击。
6. 按 §11.3 写 `issues.jsonl`，再写 `REPORT.md`。

## 状态

- [x] 步骤 1 基线核对
- [x] 步骤 2 独立还原
- [x] 步骤 3 页面事实
- [x] 步骤 4 入口匹配
- [x] 步骤 5 证据缺口
- [x] 步骤 6 报告

## 记录

1. 基线：HEAD `cf77a039`；审校开始（00:05 快照）`git diff --stat` 38 files +273/−749；结束时 40 files +296/−750（另一代理 00:22/00:25 加入 `template_workflow.go`、`patterns/wrappers.go` 与 grpc_server.rs 批注）；`study-guide-2/` 未跟踪；页面 `02-traces/simple-task.html` sha256 `ba013fec…`；18 步引用的 10 个目标文件 hash 与 00:05 快照逐一相同。
2. 独立还原（先读源码，未参考作者稿）：
   - `main.go:293` 注册 → 5 层中间件 → `task.go:645` gRPC `SubmitTask` → `task.go:683-690` HTTP 200。
   - `service.go:668` workflowID；`:997-1009` labels 优先级；`:1059-1087` workflow 选择；`:1091` ExecuteWorkflow；`:1102-1167` 同步写库 + `watchAndPersist`；`:1173-1184` gRPC 响应。
   - `orchestrator_router.go`：template/learning/skip_synthesis/force_swarm/force_research 早路由 → 分解 → agent/browser/cognitive/force_p2p → `:1124 case isSimple && !forceP2P` → 子 `SimpleTaskWorkflow`。
   - `simple_workflow.go:332-342` 发起 activity 并 `.Get`；`simple_task.go:106-110` 分支；`agent.go:1118-1123/1583-1586/1925-1934/2177-2194` 选路；`grpc_server.rs:1101/1450`；`llm_client.rs:157/248-258`；`agent.py:1248/1258`。
   - 返回：`simple_workflow.go:363-481` 持久化副作用；`:733-738` TaskResult；`service.go:1212/1219/1365-1378/1972` 查询与写库；`:2803-2960` watchAndPersist。
3. 静态核对（自写脚本，未用生成器输出）：
   - `check_entries.py`：18 步 / 36 按钮；note 首行全部命中；code 行全部为真实语句；两按钮无同行；loc 文本与 data 属性一致。
   - `check_note_paths.py`：123 条 note 映射全部唯一命中。
   - `check_preflight.py`：浏览器 preflight 的 18 步与 HTML 逐项一致。
   - `check_deletions2.py`：749 条删除行全部位于 HEAD 注释块内；新增 273 行全部为注释。
4. 链接：首页 29、总览 34、路线页 65 个 href，0 断链；六条路线与 11 个模块页均存在。
5. 证据缺口：
   - 第三层真实 Zed：`P5-recovery/editor.json` status=UNCONFIRMED；两次 s11 尝试标题不符、path/line/text 为 null。`zed-format.md` 4 个样本是协议/命令行启动，不是页面点击。
   - 第二层浏览器：`browser-preflight-139.json`、`nojs-preflight-139.json`、`P5-recovery/{interaction,layout,navigation}.json` 与当前 hash 一致，但未在 VERIFICATION/RESUME/state 登记。
   - 第一层静态：`targets-report` 150/150、notes 0 failed；但 `strict.json` 148/150（2 个 SCOPE_NOT_FOUND），`final-stats.json` 数字自相矛盾。
6. 结论：**REWORK**。3 major（时间线误导、缺「把答案带回来」段、Zed 第三层未确认）、7 medium（含工作树未冻结/单字改旧注释）、10 low、3 info，共 23 条，见 `issues.jsonl`。
