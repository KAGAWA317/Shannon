# 恢复点 | SG2 v4 / B6：全仓旧块清理与决定覆盖复核进行中

按总控全文、`_work/brief.md`、本文件、`_work/state.json`、当前证据和实际工作树的顺序核查。旧句柄不是持久状态。以 `_work/baseline.json` 为初始保护基线，不能用 HEAD 替换本地内容。

## v4 / B6 接续状态（2026-12-13）

- 已重新完整读取总控 v4（538 行）；重点规则为 §4.2–4.5、§7.2–7.4、§11.4、§13 与批次 B6。原始保护基线 `_work/baseline.json` 保留，不以后续快照替代。
- 当前工作树：`study/reading-guide`，HEAD `cf77a039fd4c518fc33950b223c6e4b4c070d99c`。暂存区为空；旧版 `study-guide/` 与 `.gitignore` 无改动。R8 之后源码及 `study-guide-2/` 已有有效修改，均继续保留，不重开已完成页面。
- 旧候选清单 `_work/reports/legacy-blocks.jsonl` 有 647 条，但条目状态仍全为 `pending`，不代表按 v4 完成了语法边界、归属、事实去向或独审。需基于当前工作树重新枚举并审计既往删除。
- B6 新要求：全仓独立分类旧块；回查历史删除批次；从真实源码独立建立关键决定覆盖表（包含页面未引用的重要实现）；独立审校现有 SG2；由主代理维护 `_work/reports/legacy-blocks.jsonl`、`_work/reports/decision-coverage.jsonl`，子代理仅写独占任务目录。
- **B6 冻结输入**：`_work/reports/B6-current/input.json`，`snapshot_id` `da06cc049f265b1fc99859432b874a40cf049ba26b39d1c281ea354642aae0d2`（419 个源文件，105 个含旧标记，42 个含 SG2）。
- **已派并行任务**：`B6.legacy.workflows`（253 块）、`B6.legacy.go-rest`（~255 块）、`B6.legacy.python`（113 块）、`B6.history.audit`（历史删除审计）、`B6.cover.gateway`、`B6.cover.workflows`、`B6.cover.runtime`（决定覆盖 + 现有批注事实审查）。
- **已完成的独立审校**：第二批 7 页，15 条问题（high 4 / med 9 / low 1 / 误报 1），14 条已修，误报 1 条不改；问题单 `_work/reports/B6-current/review-issues-2.md`。修后复验：171/171 目标、157 映射、18 页 0 error 0 warning、test 50/50、`git diff --check` 为 0。
- **旧块处置进度（本轮实测）**：清单 647 块，已判定 405（delete 53 / rewrite 340 / reuse 6 / hold 6），待分类 242（全在 `go/orchestrator/internal/workflows`，因子代理中断，已让原代理续作）。
- **已落盘 75 块**：rust 26 块全部完成——插入 22 条 `rs3.*` 批注（`B6-rust-insert-v2`）后删除 22 块旧块（`B6-rust-delete-v2`）+ 4 块纯导航（`B6-rust-delete-v1`）；另有 Go/Python 49 块纯导航（`B6-delete-nav-1`，30,222 字节）。**rust 目录旧标记已清零**，21 个文件 tree-sitter 全部解析通过。
- **验证**：删除后 `go build -buildvcs=false ./...` 退出 0；Python 全量 `ast.parse` 无错；rust 60 条 SG2 批注 ID 无重复。
- **待处理 318 条 rewrite**（Go 223 / Python 95），已派 4 个子代理产出 SG2 正文草稿（`B6.rewrite.act` / `.svc` / `.daemon` / `.py`），草稿只写 `draft.jsonl`，锚点由 `tools/b6_build_plan.py` 自动探测，主代理串行落盘。
- **新增工具**：`tools/b6_manifest.py`（合并分类/统计/生成删除计划）、`tools/b6_build_plan.py`（草稿→自动找锚点→可预演计划）、`tools/b6_mark_applied.py`（批次回写处置表）。
- **批注 ID 撞名已修**：全仓 16 个跨文件重复 ID（`ch.agent.001–005/008–014`、`ch.manager.001–002`、`ch.session.001–002`）按前缀改为 `py.ch-agent.*` / `py.ch-manager.*` / `gw.ch-session.*`；这 16 个 ID 均未被 `notes.json` 或页面引用，改名不动页面。改后全仓 **307 条 / 307 唯一 / dup 0**。
- **浏览器层与书章表已独审**：`_work/reports/B6-current/audit-browser-bookindex.md`。18 页 1128 链接 / 202 个运行时 zed 链接 / 0 畸形 / 0 死锚 / 0 外链 / 导航 18-18；45 章齐全无重号、依据列无空、抽查 21 章判错 2 条已修（`truncateBase64Images` 与 `persistScreenshot` 均被指到调用点而非定义处；`GetVersion`「74 处」实测 76，已改为「70+」）。未测项：`zed://` 是否真唤起 Zed、剪贴板端到端。
- 复验：171/171 目标、157 映射、18 页 0 error 0 warning / 202 目标、test 50/50。
- **决定覆盖表已建（§11.4 第二份清单）**：`_work/reports/decision-coverage.jsonl`，143 条（gateway 那份子代理未落盘，已让原代理补写）。分布：covered_accurate 54 / partial 10 / **covered_wrong 8（已修 6）** / missing 71 → 尚未闭合缺口 73 条（high 36 / med 37）。
- **6 条「现有批注讲错」已逐条取证并修正**：① `ch.dag.013` 与 `ch.dag.012` 正文逐字重复且锚在 `citationsToStructuredMap` 里（内容属 `executeParallelPattern`）→ 删除前者；② `ch.swarm-workflow.009`「最多五轮」→ 循环条件 `<= 5` 实跑 6 轮，页面同步改；③ `ch.agent.008`「外层只有 300 秒」→ 实际 `agentStartToCloseTimeout` 默认 10 分钟、`human_in_loop` 放宽到 48 小时；④ `rs2.token-split-fabricated`「相加等于 total」→ `(total/3, total*2/3)` 整数除法余数丢弃，total=5 得 4；⑤ `ch.wasi-sandbox.001`「唯一手段」→ 除 epoch 还有 `consume_fuel`/`set_fuel`；⑥ `ch.registry.002`「只在一处被读」→ `api/tools.py` 另有读取点。
- **改写流水线已跑通规模批**：`B6-rewrite-act-1` 27 条插入（子代理草稿，逐条核对源码并标出与旧 facts 的偏差）+ 27 块删除；Go 编译通过。
- **历史快照（已过期，勿引用）**：处置表 652 行、applied 206 块、源码 `[CH` 标记行 455（本轮起点 605）、SG2 唯一批注 432 条 / dup 0。
- **`svc` / `daemon` / `py` 三个草稿代理没有产出**：它们把时间全花在读源码核数值上，回执是验证摘要而非草稿，`draft.jsonl` 从未创建。已据此改派并**在指令里写明「逐块闭环：读块→核 1–2 个数值→立刻 append→下一块，不要预读整文件」**。
- **`b6_build_plan.py` 已加固**：`annotate.py` 在早期错误（`ANCHOR_AMBIGUOUS`/`UNSAFE_POSITION`）时**不写 `--out` 文件**，旧版把它当成"无候选"继续；现改为跳过 `package/import/var/const/type/func` 声明、遇 `func` 下探函数体首语句、并加 `header_anchor()` 处理文件头部块。定锚成功率从 19/28 提到 24/28。
- **本轮新落 95 条**：`B6-rw-bmc-2` 24 + `B6-rw-authvec-2` 41 + `B6-rw-dmn-2` 30 插入，`B6-rw-del-1` 一次删除 95 块；Go 编译退出 0。
- **定锚失败待人工**：bmc 4 条、authvec 8 条、dmn 2 条、py2 3 条（17 条），原因集中在结构体字段、SQL 原始字符串内部、以及块后无安全语句——需人工指定锚点，不能靠机械探测。
- **旧块分类已 100% 完成**：`b6_manifest.py merge` 后 652/652 全部有判定（delete 74 / rewrite 565 / reuse 7 / hold 6），pending 归零。10 条冲突全部是我的重切值覆盖子代理旧判定，merge 按「已判定不覆盖」保留了我的值。
- **当前实数（权威）**：清单 652 行、applied **498** 块、rewrite 未落 **125**（Go 122 / Py 3）、delete 93、reuse 11、hold 6、源码 `[CH` 标记行 **165**（本轮起点 605）、SG2 唯一批注 **650** 条 / dup 0。
- **本轮累计落盘**：rust 26 + 纯导航 53 + insql 3 + recut 5+6 + act 27+27 + gap 4 + bmc 24 + authvec 41 + dmn 30 + 统一删 95 + py2 22+22 + pyt 29+29 + 改判删 11 + last2 2+2 ≈ **270 块**已有批次回执。
- **`covered_wrong` 归零**：8 条「现有批注讲错」全部修完。最后两条是 gateway 域：`ch.ratelimit.001`（说档位来自数据层，实际 `auth/service.go:503` 写死 `APIKeyTier:"free"`）、`gw2.list-limit-fallback`（说 `limit=500` 拿回 20 条，实际 `validation.go:31-32` 强制 1..100 直接 400，handler 兜底在 HTTP 上不可达）。
- **14 条「定不出锚点」的不是 rewrite 而是分类错**：逐条读后改判 9 delete（纯导航）+ 2 reuse（事实已被 `go6.budget.ledger` 覆盖）+ 2 rewrite（已写 `go6.dispatch-ack-regardless`、`go6.policy-input-no-tools`）+ 1 hold。
- **另 2 条 hold 已重切为 rewrite**：`lb-82224e2b3c`（react.go 244-250→244-248，末两行是代码自带双语注释）、`lb-ddd018b01c`（exploratory.go 348-353→348-352，末行是 `finalConfidence = 0.8`）。
- **剩余 5 条 hold 都是真不可动**：3 条在 Go 反引号 SQL 字符串内（删会改字符串）、1 条 `models.go` 全是类型声明无语句起点、1 条 `memory.py` 在 `_SYSTEM_PROMPT` 三引号内随 prompt 发给模型。
- **子代理误报已澄清**：authvec 称「auth 目录字面量被替换成 `***`、当前不可编译」——实测那是读工具的脱敏显示，源码里唯一的 `***` 是 `gateway/internal/middleware/auth.go:244` 的 `return "***"` 兜底；`go build ./...` 多次退出 0。
- **py3 只交了 5 条、剩 20 条没写**（sandbox_client 5 条已落盘并删块）；已重派 `B6.rewrite.py4` 接手 session_file/mcp_mock/events/context/providers，并在指令里加了「允许改判：纯导航就在 `note` 里标 delete，不要硬写空泛批注」。
- **又一轮改判**：`lb-4b77971ede`（agent.py）→ reuse（`py.budget-after-exec` 已覆盖）；`lb-a9439c568d`（bash_executor 导读）→ reuse（`py6.bash-not-sandboxed` 已讲「跑在宿主机无虚拟化」）；`lb-57facfabaf` → rewrite 并已写 `py6.bash-env-allowlist`（环境变量按白名单取、HOME 改写为会话工作区、但 PATH 仍在白名单里所以解析权归宿主机）；`lb-3f5e10f44b` → delete（参数 schema 跳过）。
- **Py 侧未落盘的文件分布**：base.py 9、`__init__.py` 5、mcp_mock 4、events 4、session_file 4、context 3、memory 2、tools.py 1、mcp_client 1、browser_use 1、registry 1（其中 20 条已交 py4，base.py 9 + 其余 6 条待派）。
- **剩余主线**：291 条 rewrite 未落（Go 196 / Py 95）、242 条 workflows 未分类、73 条覆盖缺口（high 36）；4 个草稿代理仅 `act` 交了 30 条，`svc`/`daemon` 未落盘、`py` 空文件。
- **`act` 代理失败但不丢数据**：它在第 30 条后陷入复述循环被截断，已落盘的 30 条完整可用（27 条成功定锚并落盘）。据此把后续草稿任务压到每批 28–30 条、按文件切分（`B6.rewrite.bmc` / `.authvec` / `.dmn` / `.pyt` 已派）。
- **4 条 high 覆盖缺口已补批注**（`B6-gap-notes-1`，4/4 INSERT，Go 编译通过）：`go6.task-writer-status-overwrite`（upsert 无条件覆盖 status，旧写者能把 COMPLETED 改回 RUNNING）、`go6.budget-synthetic-tool-tokens`（每个 tool_cost_entry 默认记 7500 输出 token、输入 0）、`go6.simple-record-query-unconditional`（RecordQuery 只判 SessionID，失败答案也进 task_embeddings）、`go6.swarm-promote-failed`（合成前把 Success=false 但有 Response 的 agent 就地改成 true）。
- 覆盖表状态：covered 54 / partial 10 / fixed 6 / covered_new 3 / open_gap 70（high 33）。`SaveTaskExecution` 那条属 gateway 表，需等该子代理补写后再入表。
- **历史删除审计已做，结论见 `_work/reports/B6-current/history-deletion-audit.md`**：
  - **受保护内容无损：成立**。`git diff -U0 HEAD` 的删除行按连续段分组共 485 段，**每一段都含 `[CH` 旧块**；纯普通注释段 0、含代码段 0。业务代码/双语注释/文档字符串均未被删。
  - 子代理报的「157 条事实缺失 / 12 处疑误删 / 11 块普通注释误删」**不采信**：其 `deletion-audit.jsonl` 417 行中 341 行 `block_first_line` 为空却仍给出判定；「普通注释」计数把旧块的 `/*`/`*/` 外框算了进去。我自己写的 bigram 代理同样不可靠（把我逐块读过的 `B6-delete-nav-1` 判成 missing）。
  - 回执缺陷已记录：`R8d-a0ad5a02`（wrappers.go 6 块）、`R8d-4b9cf26b`、`R8d-python_llm-service_l` 记 REMOVE 但块仍在源码（批次未落地，非丢失）；`P5b-wf-final` 回执是目录；18 批只有 plan；95 组重复计数（回执 490 vs 唯一 395）。
  - **未完成项按待核保留、不声称清零**：历史删除块的事实是否仍被解释，需逐块阅读；建议下一步只抽「带 ★核心/!坑点 且无配对插入」的 20 条，报告抽查数与真丢失数。
- 仍未完成：第三批独审（01/02 系列之外剩余页面与源码批注全量）、旧块分类结果合并成正式处置表、按表执行迁移与删除、最终两份清单与验收。
- 本轮已同步 brief 的 v4 派工边界；state 需记录新快照及 B6 任务/队列。新增清单初版、子代理分类与独立审校均待核验，不能把派工或计划算作完成。

## 当前已核实的输入

- `KAGAWA317/Shannon`，`study/reading-guide`，`cf77a039fd4c518fc33950b223c6e4b4c070d99c`。冻结快照 `_work/reports/P5b-recovery/snapshot-25.json`：`e9880f8ceedc3fcbe2b80366682ef4d70b29da32fb5104b707ba8a1535536145`。此后若改页面或工具，以后续同批报告为准。
- P5b-wf-final 已写入 11 条，实际日志 `_work/changes/P5b-wf-final/P5b-wf-final/applied.json`。先前误建 `applied.json/` 子目录内记录无有效操作。R-indent-fix 修正 5 个文件 26 行。均不得重放。
- Git 40 个源码文件变化，+296/−750；工作树有 129 个唯一 SG2 标记（Go 92 / Rust 18 / Python 19），134 条映射。不是所有差异都已归属。暂存区、旧站与 `.gitignore` 未见变化。
- `_work/targets-report.json` 严格定位 161/161、映射 134/134；`_work/reports/P5b-recovery/tool-regression.json` 是 27 项导读工具回归，非业务测试。新构建器重建 18 页（首页、11 个模块含 02 总览、6 条路线）。`check-html-figures.json`：97 步、194 个入口，0 错误，3 个无源码步骤导航页警告。样板 25 步，提交/执行/查询三张图。

## 仍需解决

1. 重新查任务归属与落盘稿件，补样板模型请求、结果回传、用户查询、控制与实际双入口。新站点与旧审校不能混用。`_work/tasks/G.bookgap/1` 是 19 章的候选材料，不代表补好了直达链接。
2. `git diff --check` 在 `rust/agent-core/src/grpc_server.rs:614` 报空格后 tab。与 P5 快照不同，隔离这一处旧注释，勿格式化或覆盖。独立审计 P5 未登记项、P5b 与缩进批次；确认注释边界、文档与字节保护。
3. 编辑器层已在 R8 补证：真实触发 `zed://file/D:/F/ZedProjects/Shannon/python/llm-service/llm_provider/anthropic_provider.py:1342:1`，Zed 标题由 `Shannon` 变为 `Shannon — anthropic_provider.py`，状态栏光标 `1342:1` 与批注首行一致，文件 SHA-256 未变（`1fb65c84…`）。其余步骤沿用同一构造方式（路径由页面 `data-path/data-line` 提供），未逐个点开。
4. 模块、路线、书章、导航和各自的独审均未全部通过。
5. R8 收尾事实（最新）：源码批注 264 条（132 条由旧 CH 改写，去重 5 对）；旧 CH 24 个（15 个带核心/坑点，锚点过不了语句起点检查）；页面 18/101/202；verify 171/171、check-html 0 error、test 50/50；审校问题单 16 条全修。已独审：03/04/05/06/07/08/09/11；待独审：01/02 系列/10（已派）。

## 离线命令（仓库根 Git Bash，逐项检查退出码）

```bash
export GOWORK=off GOPROXY=off GOTOOLCHAIN=local PYTHONDONTWRITEBYTECODE=1
python study-guide-2/tools/guide.py test
python study-guide-2/tools/guide.py verify-targets --strict --targets study-guide-2/content/targets.json --notes study-guide-2/content/notes.json --out study-guide-2/_work/targets-report.json
python study-guide-2/tools/guide.py build
python study-guide-2/tools/guide.py check-html --out study-guide-2/_work/reports/check-html.json
git --no-optional-locks status -sb
git --no-optional-locks diff --check
```

## 保护红线（任何接手者都要遵守）

- 不写业务逻辑；只允许加 `[SG2:]` 整行批注与处理已证实的旧 Gemini 教学块。
- 不做任何 Git 写操作。
- 不启动服务 / Docker / 真实 DB / 真实模型 API。
- 不修改 `study-guide/` 与 `.gitignore`。
- 不泄露凭据；敏感值写 `[REDACTED]`。
