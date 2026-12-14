# I.simple.restart — Simple Task 样板重审（attempt 1）

范围：`study-guide-2/index.html`、`study-guide-2/02-traces/index.html`、`study-guide-2/02-traces/simple-task.html`、`content/pages/02-simple-task.json`、`content/targets.json`、`content/notes.json`，以及它们引用的 Go/Rust/Python 源码与三层验收记录。
方法：先独立读源码还原调用链（不看作者稿），再逐 step 对照页面文字与真实语句；双入口用自写脚本回源码核对；证据缺口按「事实/页面、浏览器、真实 Zed」分开判定。
限制：未改源码/页面/工具；Git 只读；未启服务、未联网、未安装、未读凭据、未控制桌面。

## 结论：REWORK

样板的主链大部分事实成立，18 步双入口静态全部命中，链接 0 断链，源码保护成立。但有 3 个 major：

1. 页面把「HTTP 200 时模型还没被调用」写成绝对事实，并把提交与执行画成固定先后，正好违反 §10「不能让读者以为 HTTP 回包之后工作流才必然开始」；页面自己的总结表也与该句矛盾。
2. 缺 §10 阶段 2 明确要求的「把答案带回来」阅读段：没有讲 activity 结果如何形成 `SimpleTaskWorkflow` 的 `TaskResult`、用量如何回传、哪些副作用只是尽力完成。
3. 第三层真实 Zed 双入口抽验未确认：`P5-recovery/editor.json` 两次尝试都 `UNCONFIRMED`，观察到的窗口标题与预期文件不符；`zed-format.md` 的样本是协议/命令行启动，不是页面按钮点击。按 §9.4/§13 不能判 PASS。

## 一、独立还原的调用链（先读源码）

普通任务从 `POST /api/v1/tasks` 进入，实际链路如下（行号只作本次定位，最终以工具重算为准）：

1. **注册与中间件**：`cmd/gateway/main.go:293` 注册；外层到内层为 tracing → auth → validation → ratelimit → idempotency（`:294-305`）。幂等在最里层，命中缓存时鉴权与限流已执行（`middleware/idempotency.go:81-132`）。
2. **Handler → gRPC**：`handlers/task.go:645` `h.orchClient.SubmitTask`；成功后写 `X-Workflow-ID`/`X-Session-ID`，body 只有 `task_id/status/message/created_at`（`:672-690`）。流式入口 `:777` 调同一 gRPC 方法，回 201 + `stream_url`（`:817-821`）。
3. **服务端提交**：`server/service.go:668` 拼 `task-<userID>-<unix秒>`；`:997-1009` `labels["workflow"]` 优先于 `labels["mode"]`；`:1059-1087` 选择 workflow（simple 直接作为根）；`:1091` `ExecuteWorkflow`；`:1102-1167` 同步写库（失败只 Warn）并 `go watchAndPersist`；`:1173-1184` gRPC 响应。
4. **路由**：`orchestrator_router.go` 先查 template（命中则在 `:196-253` 启动 TemplateWorkflow）；未命中时先看 learning 路由（`:167-180`，受 `ContinuousLearningEnabled` 控制）；再依次过 `skip_synthesis`（`:262-290`）、`force_swarm`（`:293-342`）、`force_research`（`:345-588`）；分解后还有 `context.agent`（`:988-1013`）、browser role（`:1025-1044`）、auto-detect（`:1049-1088`）、cognitive strategy（`:1090-1095`）、`force_p2p`（`:1111-1113`）；最后 `:1124 case isSimple && !forceP2P`，以子 workflow 启动 `SimpleTaskWorkflow`。`isSimple` 由 `:978-979` 计算：复杂度严格小于阈值，且零子任务或「一个且不需要工具」。
5. **SimpleTaskWorkflow**：`:37-40` 用 `ParentWorkflowID` 或自身执行 ID 决定事件归属；`:83-89` 设置 2 分钟、`MaximumAttempts:2`；`:332-342` `ExecuteActivity(...).Get` 发起并等待。
6. **Activity**：`activities/simple_task.go:67-71` 先 `Context` 后 `SessionCtx` 合并；`:106-110` 两项都非空走 `ExecuteAgentWithForcedTools`，否则 `executeAgentCore`；`:114-137` 错误返回 `Success:false+error`，成功返回 `Success:true`（写死）。
7. **Agent 选路**：`activities/agent.go:1095-1123` 默认 `allowedByRole=["python_executor"]`（`DISABLE_DEFAULT_TOOLS` 默认 0）；`:1583-1586` 工具/选中调用/工具参数任一非空即关闭流式；`:1925-1934` `ExecuteTask`（unary）；`:2177-2194` 流式失败回退 unary；`:993-999` 策略拒绝返回 `Success:false` 且 error=nil。
8. **Rust**：`grpc_server.rs:1101 execute_task`，Simple/Standard 分支在 `:1450` 调 `query_agent`；`llm_client.rs:157` 拼 `/agent/query`，`:248-258` 非 2xx 返回 `Err`。
9. **Python**：`api/agent.py:1248` 路由 `/agent/query`，`:1258 agent_query` 一轮内处理工具循环并返回。
10. **返回**：`simple_workflow.go:363-481` 在 `result.Success` 时持久化 agent execution；`RecordQuery`/`RecordTokenUsage` 用 `_ = ...Get`，`UpdateSession` 失败只 Warn；`:733-738` 形成 `TaskResult{Result, Success:true, TokensUsed}`。
11. **查询与保存**：`service.go:1212` 先 Describe；`:1219-1220` 仅 NotFound 回退 DB；`:1365-1378` COMPLETED 时取 workflow result；`:1972` 通过 `QueueWrite` 写 `task_executions`；`:2803-2960` `watchAndPersist` 5 分钟轮询、连续 12 次错误放弃，终态时自己也会调 `GetTaskStatus`。

## 二、页面事实核对（18 步）

| 步 | 结论 | 关键依据 |
|---|---|---|
| s1 五层中间件 | PASS | `main.go:293-305`；63 条路由；幂等最里层 |
| s2 Handler→gRPC | 基本 PASS，文字偏窄（I-012） | `task.go:645`；流式 201 在 `:817-821` |
| s3 workflow ID | PASS | `service.go:668`；`workflowOptions` 未设 reuse policy（`:1021-1025`） |
| s4 ExecuteWorkflow | PASS（缺 dbClient 条件，I-011） | `:1091`；写库失败只 Warn `:1149-1155` |
| s5 用户拿到什么 | **REWORK**（I-004） | 用户 HTTP body 只有 4 字段（`task.go:504-509`）；Decomposition 只在 gRPC 响应（`service.go:1173-1184`） |
| s6 watchAndPersist | PASS（缺 dbClient 条件，I-011） | `:1164-1166`；`:2803-2960` |
| s7 三种入口 | **REWORK**（I-005/I-006/I-013） | `router:1124` 含 `!forceP2P`；还有 `routeStrategyWorkflow` 的 simple 分支（`:1369`）与多条早路由 |
| s8 ParentWorkflowID | PASS | `simple_workflow.go:37-40` |
| s9 发起并等待 | PASS | `:332-342`，代码目标落在 `.Get` |
| s10 合并 context | PASS | `simple_task.go:67-71`，SessionCtx 后拷贝 |
| s11 强制工具条件 | **REWORK**（I-007） | `simple_task.go:106`；本路线两项必为空 |
| s12 else 调谁 | 基本 PASS（I-010 措辞） | `:109` `executeAgentCore` |
| s13 错误返回 | PASS | `:114-120`；`MaximumAttempts:2` 在 `simple_workflow.go:83-89` |
| s14 成功 Success 写死 | 基本 PASS（I-009 非 2xx 说法） | `:128-137`；策略拒绝 `agent.go:995-999` |
| s15 Rust 发什么 | **REWORK**（I-008） | `llm_client.rs:157`；本路线默认 unary，页面未讲选路/回退 |
| s16 Python 一轮 | 基本 PASS（I-014 绝对化） | `agent.py:1248/1258` |
| s17 查询先问 Temporal | PASS（缺写库说明，I-003） | `service.go:1212/1219/1972` |
| s18 注册名 | PASS | `registry.go:113-115` |

另有两条整页级问题：提交/执行时间线误导（I-001，major）、缺「把答案带回来」段（I-002，major）。

## 三、首页、总览与双入口匹配

- 首页 `index.html` 的 hero「从一次普通任务开始」→ `02-traces/simple-task.html`；总览 `02-traces/index.html` 的「普通任务」也指向同一页；路线页面包屑/上一站/下一站均指回这两页。
- 链接解析：首页 29、总览 34、路线页 65 个 `href`，按页面目录解析全部存在，断链 0；六条路线与 11 个模块页都在。
- 双入口：路线页 18 个 step、36 个按钮；每个 step 的 note 行与 code 行都不同；note 首行全部命中对应 `[SG2:*]`；code 行全部是真实语句（s18 行尾带普通注释，前缀匹配）；`loc` 展示文本、`data-copy`、`data-path:data-line` 三者一致。
- 首页对双入口的描述（note 跳到解释第一行、code 跳到所讲语句）与实际按钮行为一致。
- 浏览器 preflight 记录的 18 步运行时 `href` 与 HTML 的 `data-*` 逐项一致（`check_preflight.py`，0 mismatch）。

## 四、三层验收证据缺口（分开判定）

### 第一层：静态语义

- `targets-report.json`：150/150 命中、0 重复、notes 123/0 失败；我另用 `check_note_paths.py` 复核 123 条 note 映射，全部唯一命中。
- `strict.json`：**148/150**，2 个 `SCOPE_NOT_FOUND`（`swarm.spawn-cap`、`swarm.terminal` 缺 `scope.function`）。`scoped-check.json` 才是 150/150。RESUME 的「150/150」只在 scoped 模式成立（I-016）。
- `final-stats.json`：`notes=123`、`notes_ok=124`、`notes_failed=1`，与 targets-report（123/0）矛盾，且该文件不是工具产出（I-015）。
- **工作树未冻结**：审校开始（00:05 快照）38 文件 +273/−749；结束时（00:26）40 文件 +296/−750，`template_workflow.go` 与 `patterns/wrappers.go` 在 00:22 被另一代理加入，`grpc_server.rs` 在 00:25 新增批注并把一处既有 `[CH02]` 注释改了一个字（I-023）。我已把这 18 步引用的 10 个目标文件逐一与 00:05 快照比 hash，全部未变，因此本文的行号与落点核对仍对应该快照；但全局统计与 strict/targets 报告不再代表同一时刻，阶段 5 必须重新冻结后重跑。

### 第二层：真实浏览器

- 存在与当前页面 hash 一致的记录：`browser-preflight-139.json`（18 页、runtime href、`err:[]`、`resources:0`、`local:true`）、`nojs-preflight-139.json`（simple-task manual=36）、`P5-recovery/interaction.json`（主题 auto/light/dark、tab、复制失败提示）、`layout.json`（540/1180 宽无横向溢出、SVG 文本无交叠）、`navigation.json`（18 页可达、0 无效链接）。
- 但这些文件没有在 `VERIFICATION.md`、`RESUME.md`、`state.json` 登记，也没写浏览器/配置与是否真实渲染；控制台错误只以 `err:[]` 体现。它们能支持「自动化 DOM/href 检查」，不能单独证明「桌面浏览器人工验收」（I-019）。
- 结论：第二层**部分成立**，需补登记与控制台/分屏记录。

### 第三层：本机真实 Zed

- `P5-recovery/editor.json`：`status=UNCONFIRMED`；两次 s11 尝试（note 期望 `simple_task.go:104`、condition 期望 `:106`）的 `observed_title` 分别是 `Shannon — index.html` 与 `Shannon — grpc_server.rs`，`observed_path/line/text` 全为 `null`，结果写「无法确认，不计通过」。
- `zed-format.md` 的 4 个成功样本是协议/命令行启动（含临时文件），不是从页面按钮点击；`VERIFICATION.md` §3.5 也自认「样板：未完成逐按钮实测」。
- 结论：第三层**未通过/未确认**（I-018，major）。不能把「命令能启动」「注册表存在」「浏览器弹出确认」当成点击成功。

## 五、问题单（摘要，逐条见 `issues.jsonl`）

| ID | 严重性 | 位置 | 现象 | 应修 |
|---|---|---|---|---|
| I-001 | major | simple-task.html:22/:25/:175 | 「HTTP 200 时模型还没被调用」绝对化，与自己的总结表矛盾 | 改成「启动请求被接受，工作流可能已在跑」 |
| I-002 | major | simple-task.html 全页 | 缺「把答案带回来」段（TaskResult/用量/尽力而为副作用） | 增加 1-2 步并给双入口 |
| I-003 | medium | s6/s17 | 无查询+观察者+写库的同一张时序图 | 增加图，标出共用 GetTaskStatus/QueueWrite |
| I-004 | medium | s5 | 把 gRPC 响应当用户 HTTP body（Decomposition/workflow_id） | 分开写两层响应 |
| I-005 | medium | s7 | 「三条互斥」不完整，早路由未列 | 补第四条与早路由条件 |
| I-006 | medium | s7 | 文字漏 `!forceP2P` | 补条件 |
| I-007 | medium | s11/s12 | 强制工具分支在本路线不可达 | 说明两项必为空、总走 else |
| I-008 | medium | s15 | 未讲本路线 unary 选路与流式回退 | 补 RPC 选路/回退 |
| I-009 | low | s14 | 「非 2xx」会变成 error，不是 Success=false | 删除或改写 |
| I-010 | low | s12 | forced-tools 会回退调 executeAgentCore | 改「兄弟」措辞 |
| I-011 | low | s4/s6/s17 | 未写 `dbClient != nil` 条件 | 加限定 |
| I-012 | low | s2 | 「只做三件事」漏请求转换 | 补 session/附件/标签 |
| I-013 | low | callout | 「没有预设计划」对本入口恒真 | 删除或改写 |
| I-014 | low | s16 | 「请求之间不共享状态」绝对化 | 限定会话状态 |
| I-015 | low | final-stats.json | notes 数字自相矛盾 | 用工具输出重写 |
| I-016 | low | strict.json | strict 148/150 | 补 scope 或区分 strict/scoped |
| I-017 | low | brief §0.1.5 | 9 vs 40 文件（审校结束时） | 更新 brief |
| I-018 | major | editor.json / VERIFICATION §3.5 | 真实 Zed 未确认 | 重做点击并记录 path/line/text |
| I-019 | low | preflight 记录 | 未登记、未标浏览器 | 登记并补控制台/分屏 |
| I-020 | info | simple-task.html | 18 步双入口静态通过 | - |
| I-021 | info | 首页/总览/路线页 | 链接 0 断链 | - |
| I-022 | info | git diff | 源码保护成立（40 文件 +296/−750，新增/删除均为注释，除 I-023 一处） | - |
| I-023 | medium | grpc_server.rs:614 / 工作树 | 审校期间未冻结：38→40 文件；既有 `[CH02]` 注释被单字改动（个→种） | 确认来源；误改恢复，旧块重写走计划 |

统计：23 条 = major 3、medium 7、low 10、info 3。

## 六、未解决项

- 真实 Zed 第三层没有通过样本；本机当前无法在本次只读/不控制桌面的约束下重做点击，只能给出人工核查顺序（见下）。
- 学习路由 `rec.Strategy == "simple"` 是否会在真实部署中出现，取决于 `ContinuousLearningEnabled` 与历史 `agent_executions.strategy` 数据；本次只按代码路径判定「枚举不完整」，未启动服务验证。
- `ExecuteAgentWithForcedTools` 是否还有本树外的调用方，未审计；本树内 3 个 `ExecuteSimpleTask` 调用点已逐一核对。
- 旧 Gemini 教学块的归属未逐块重验，只验证了删除行全部位于注释块内；归属依赖 `_work/changes/*` 的计划。

## 七、复验方法（只读）

```bash
cd D:/F/ZedProjects/Shannon
python study-guide-2/_work/tasks/I.simple.restart/1/check_entries.py
python study-guide-2/_work/tasks/I.simple.restart/1/check_note_paths.py
python study-guide-2/_work/tasks/I.simple.restart/1/check_preflight.py
python study-guide-2/_work/tasks/I.simple.restart/1/check_deletions2.py
python study-guide-2/tools/guide.py verify-targets \
  --targets study-guide-2/content/targets.json \
  --notes study-guide-2/content/notes.json \
  --out study-guide-2/_work/tasks/I.simple.restart/1/targets-recheck.json
git status --porcelain && git diff --stat
```

人工 Zed 核查顺序（第三层）：在真实浏览器打开 `study-guide-2/02-traces/simple-task.html`，先点 s11「阅读源码批注」（期望 `activities/simple_task.go:104`），再点「直达关键代码」（期望 `:106`）；记录 Zed 窗口路径、状态栏行号与该行内容；再抽 s9（`simple_workflow.go:330` / `:342`）、s15（`llm_client.rs:155` / `:157`）、s16（`agent.py:1256` / `:1258`）。看不到实际文件或光标就写「未实测」，不得以命令启动替代。
