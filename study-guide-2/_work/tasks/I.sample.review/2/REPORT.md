# I.sample.review — Simple Task 样板复审（attempt 2）

范围：仅 6 项收窄检查（s5 响应、s3 批注措辞、18 步事实、链接/双入口、源码保护、文字）。
方法：页面 JSON 与生成后的 HTML 对照；逐条回读源码；链接用脚本解析；diff 逐行检查。
未修改源码、页面，未执行 Git 写操作，未启动服务。

## 结论：REWORK

不是空手结论：18 步的绝大部分事实成立，双入口与源码保护也干净；但有 1 处中等级事实表述与源码语义不符，另有 2 处低等级过度绝对化。改 3 句话即可。

## 统计

| 项 | 数值 |
|---|---|
| step 总数 | 18 |
| 双入口对数 | 18（36 个按钮） |
| 两按钮同行数 | 0 |
| 站内断链数 | 0 |
| 源码保护问题数 | 0 |
| 文字问题数 | 0（step 内） |
| 问题单条数 | 3（medium 1、low 2） |

## 六项检查

1. **s5 响应描述 — PASS。** `service.go:1295-1306` 实际只构造 `WorkflowId/TaskId/Status/Message/Decomposition{Mode, ComplexityScore: 0.5}`；proto 123-129 字段一致。页面写明「预估 0.5 分」并在 after 明确「写死为 0.5，是提交时的占位值；真正的路由分数在 workflow 里另有计算」，符合要求。补充（info）：`Decomposition.Mode` 取的是局部 `mode`，默认 `EXECUTION_MODE_STANDARD`，`setMode` 不改它，所以它不是实际路由结果；页面没有把它当路由用，无须改。
2. **s3 批注措辞 — 批注 PASS，页面不一致（I-003）。** `workflowOptions` 未设 `WorkflowIDReusePolicy`，默认 `AllowDuplicateFailedOnly`；枚举注释允许上一次终态为 terminated/cancelled/timed out/failed 时复用 ID，因此「第一次失败时允许重新启动」成立。`[SG2:submit.workflow-id-expr]` 已写成条件式（「只要第一次仍在运行或已经成功……拒绝（第一次已失败时允许重试）」）。但页面 s3.after 仍写无条件「Temporal 会拒绝第二次启动」，需同步为有条件。
3. **18 步事实 — 基本成立，3 处需修。** 逐条核对：s1 五层中间件顺序与 63 条路由、s2 201+stream_url、s4 写库失败仅 Warn、s6 goroutine 进程归属、s8 ParentWorkflowID、s10 maps.Copy 顺序、s11/s12 forced-tools 条件与 else 调用、s13 Success:false+error 与 MaximumAttempts:2、s14 Success 写死 true、s15 两处 `/agent/query`、s16 无跨请求状态、s17 仅 NotFound 回退 DB、s18 函数值注册，均能从源码直接读出。
   - I-003（medium）s3 无条件拒绝。
   - I-004（low）s7「计划形状只有一步」漏掉零子任务：`simpleByShape` 允许 `len==0 || (len==1 && !needsTools)`。
   - I-005（low）s9「重放不会重新调模型」绝对化：只有结果已落历史才成立；崩溃在 activity 完成前会重试（MaximumAttempts:2）。
4. **链接与双入口 — PASS。** 四个文件共 91 个 `<a>`（22 个唯一 href、6 个纯锚点、0 外链），按目录解析全部存在，断链 0。18 个 step 各两个按钮，`(data-target,data-path,data-line)` 无一对相同；note target 均能命中源码 `[SG2:*]`，`simple.await-result`、`simple.call-core` 由 `content/targets.json` 的 snippet 解析，非断链。
5. **源码保护 — PASS。** `git diff --stat`：9 files changed, 36 insertions(+), 0 deletions；逐行检查 36 条新增行全部为整行 `//` 或 `#` 注释；无业务逻辑/测试/配置/协议文件改动；`study-guide/` 无变化（仅 `study-guide-2/` 未跟踪）。
6. **文字 — PASS。** 抽查 s2/s5/s9/s13/s17：均为机制解释，无逐行翻译注释、无「赋能/抓手/闭环/收敛」、无练习题/最小实现/伪代码。总结表一次「数据库只是兜底」属技术性 fallback 表述，不在 step 内，不计问题。

## 需修改

- s3.after：加「除非第一次已异常结束（失败/终止/取消/超时）」。
- s7.after：改为「最多一个子任务，且该子任务不需要工具」。
- s9.after：限定「结果已写入历史时」不会重调模型。

## 未解决

- s14「下游被策略拒绝」对应的 Python 具体拒绝路径未逐行追到（非 2xx 已在 `agent.go:2493` 证实）；不影响该步结论。
- s16「请求之间不共享状态」按 handler 结构判断，未审计 provider 级全局缓存。

## 复验结论

**PASS**（2026-12-12，I 组复验，未参与编写）

只复验 I-003 / I-004 / I-005 三处页面修正与构建状态，详证见同目录 `RECHECK.md`。

| 问题 | 结论 | 证据 |
|---|---|---|
| I-003（s3 无条件拒绝） | **PASS** | `service.go:1129-1133` `workflowOptions` 仅 `ID/TaskQueue/Memo`，全仓无 `WorkflowIDReusePolicy`；默认 `ALLOW_DUPLICATE_FAILED_ONLY`，枚举注释（`go.temporal.io/api@v1.43.0/enums/v1/workflow.pb.go:57-59`）允许 terminated/cancelled/timed out/failed 后复用；新文案已落地 `02-traces/simple-task.html:158`。 |
| I-004（s7 漏掉零子任务） | **PASS** | `orchestrator_router.go:1136` `simpleByShape := len(...) == 0 \|\| (len(...) == 1 && !needsTools)` 逐字一致，`:1144` 组合复杂度阈值，`:1349` 为实际分支；新文案已落地 `simple-task.html:162`。 |
| I-005（s9 重放绝对化） | **PASS** | `simple_workflow.go:83-89` `MaximumAttempts:2`、`:329-339` `ExecuteActivity(...).Get`；页面已区分「已进历史→直接读回」与「未落历史→重新调度」，与 s13.after 一致；新文案已落地 `simple-task.html:164`。 |

- 构建：`python study-guide-2/tools/guide.py check-html` → `ok: true`，`errors: 0`（pages 6、targets 54）；3 条 `NO_TARGET_ATTRS` warning 落在三个非 step 页面，非本次引入。
- 页面 diff 未复核内容之外的东西；本次复验未改源码、未改页面、未做 Git 写、未启服务；`issues.jsonl` 只改写了这三条 `recheck` 字段。
- 残留（范围外）：`simple_workflow.go:328` 批注仍把「重放读历史」写成无条件，与 I-005 同源但属源码批注，未改，留作者决定。
