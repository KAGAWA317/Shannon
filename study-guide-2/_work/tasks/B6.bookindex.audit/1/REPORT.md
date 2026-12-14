# B6 · 11-book-index 反查表独立核验报告

核验对象：
- 源数据 `study-guide-2/content/pages/11-book-index.json`（23 blocks，10 个 Part 表 + 1 张分类说明表）
- 生成页 `study-guide-2/11-book-index/index.html`
- 上游取证行 `study-guide-2/_work/tasks/C.bookindex.p{1,2,3}/1/rows.jsonl`（生成器 `tools/build_bookindex.py` 的输入，含完整 evidence 数组）

纪律：只读，未修改任何 content / HTML / rows.jsonl；只写本任务目录。

## 1. 完整性

| 检查项 | 结论 |
|---|---|
| 章数 | 45（表行数 2+4+3+3+4+4+3+3+4+7+12 = 45） |
| 编号 1–45 | 齐全，缺号 = [] |
| 重号 | 无，duplicates = [] |
| 章号越界 / 非数字 | 无 |
| Part 归属 | 10 个 Part 与 `build_bookindex.py` 的 PARTS 区间完全一致（1-2/3-6/7-9/10-12/13-16/17-19/20-22/23-26/27-33/34-45） |
| 依据列为空 | 0 行（生成器 `load_rows` 对 `NO_EVIDENCE` 直接拒生成，与实测一致） |
| 页面与源一致 | JSON 与 HTML 同为 45 行、同 44 条可直达链接，无二次转义 |

## 2. 分类分布

| 分类 | 章数 | 占比 |
|---|---|---|
| 有直接实现 | 32 | 71.1% |
| 部分对应 | 12 | 26.7% |
| 仅概念相关 | 0 | 0% |
| 当前检索范围未发现 | 0 | 0% |
| 仓库范围外 | 1（CH32 OpenClaw 时代） | 2.2% |

「有直接实现」占七成偏高，但对本书结构是合理的：45 章里有 25 章（模式/编排/预算/上下文工程）本就对应本仓真实存在的 workflow 与 activity，其余被明确降级为「部分对应」（MCP、Hooks、Computer Use、Agentic Coding、Tool Result 外溢、分层压缩、Deferred Tool Loading、超时、卡循环、CU 上下文管理），唯一纯外部话题标成「仓库范围外」。抽查未发现把「仅概念相关」拔高成「有直接实现」的情况。

## 3. 链接有效性

44 条 Markdown 链接全部解析到真实文件（`os.path.exists`），且 44 个 `#sN` 锚点在目标 HTML 中都存在（`id="sN"`）；页面 HTML 侧 69 条相对 href 无一失效。bad_links = 0。

## 4. 抽查（21 章）

逐条比对「本地机制 / 依据」与真实代码，均为 pass，除下列 2 条：

| 章 | 结论 | 证据 |
|---|---|---|
| 01 Agent 的本质 | pass | `activities/agent.go:822` `err := fmt.Errorf("personas package not yet implemented")` 恒非 nil，else 分支（830-884）为死代码，与「persona 分支是死代码」完全一致 |
| 02 ReAct 循环 | pass | `patterns/react.go:290/621/833` 只 `totalTokens +=`，无比较；`for iteration < config.MaxIterations`；`ObservationWindow` 默认 3 |
| 04 MCP 协议 | pass | `mcp_client.py:160` `_invoke` 仅 POST `{function,args}`，`:164` 注释明写无 jsonrpc/id/method |
| 06 Hooks 与事件 | pass | `streaming/manager.go:436 Publish`、`:177 Subscribe` 存在；全仓无用户注册 PreToolUse/PostToolUse（仅注释对照 Claude Code） |
| 08 记忆架构 | pass | `activities/semantic_memory.go:213 maxTotal := 10` + `:215` 硬截 |
| 12 Chain-of-Thought | pass | `chain_of_thought.go:226 parseReasoningSteps`、`:235 calculateReasoningConfidence`、`MaxSteps` 仅作 `make` 容量（98-99） |
| 17 Tree-of-Thoughts | pass | `tree_of_thoughts.go:490-537` `evaluateThought` 形参 `method` 全程未读，纯关键词加减分 |
| 18 Debate | pass | `debate.go:697 moderateDebate` 直接 `return synthesizePositions(...)`；`:715` 自评记票、`:716` 仍比 confidence |
| 21 Temporal | pass（计数漂移） | `GetVersion(` 实测 76 处，页面写「74 处」——机制成立，数字滞后 2 |
| 22 可观测性 | pass | `metrics.go` 64 个 `promauto.New*`（「六十多个」成立）；`RecordWorkflowMetrics` 全仓唯一调用点 `server/service.go:2128` 且硬编码 `"AgentDAGWorkflow"` |
| 23 Token 预算 | pass | `budget/manager.go:278 HardLimit:false` 默认、`:319` 软限只告警；`activities/budget.go:643 UpdateBudgetPolicy` 仅打日志返回 nil |
| 25 安全执行 | pass | `sandbox_client.py:458` 缺省 `"0"`，`deploy/compose/*.yml` 才 `${...:-1}` |
| 26 多租户 | pass | `migrations/postgres/003_authentication.sql:25` `auth.tenants`、`:52/:69` `tenant_id UUID NOT NULL REFERENCES ... ON DELETE CASCADE` |
| 31 分层模型策略 | pass | `config/models.yaml:27 model_tiers`；`manager.py:417 _translate_unified_config`、`:894 _select_provider` |
| 32 OpenClaw 时代 | pass | 标「仓库范围外」，唯一依据 `study-guide/ch32.html` 确实存在且确为旧导读产物，非源码——分类与证据口径自洽 |
| 35 上下文压缩 | pass | `context_compress.go` 窗口×0.375；`api/context.py:30 target_tokens = Field(..., ge=64, le=2000)`，与「永远 422」的推断一致 |
| 36 Tool Result 预算外溢 | **wrong** | 「部分对应」结论成立；但 evidence 第 3 条 `go/orchestrator/internal/activities/agent.go::persistScreenshot` 指向错误——该函数定义在 `activities/screenshot_persist.go:20`，agent.go 只在 1677/1932/2681 调用 |
| 40 持久化 Agent Loop | pass | `swarm_workflow.go:1770 maxHistoryTurns = 15`、`:1772 history[:2] + 末 13`；`agent_loop.go:81 AgentLoopTurn` |
| 43 卡循环检测 | pass | `react.go:1012 shouldStopReactLoop`、`:1049 0.8<ratio<1.2`、`:1100 areSimilar` |
| 44 并行工具执行 | pass | `grpc_server.rs:550` `TOOL_PARALLELISM>1` 才并行、`:565 n.clamp(1,32)`、`:567 Semaphore`；`main.go:78-81` 只写环境变量 |
| 45 CU 上下文管理 | **wrong** | 页面可见依据 `patterns/browser.go::truncateBase64Images` 指向错误——定义在 `patterns/react.go:908`，browser.go 仅 :312/:395 调用（正确条目藏在 evidence 第 4 条）；同章 `activities/agent.go::persistScreenshot` 亦为误指（实为 `screenshot_persist.go:20`） |

未抽查章（24 章）：03/05/07/09/10/11/13/14/15/16/19/20/24/27/28/29/30/33/34/37/38/39/41/42 —— 已做机械校验（文件存在、符号在文中出现），未逐条读实现。

## 5. 需修正条目

1. **CH45**（P1，必改）：`browser.go::truncateBase64Images` → `go/orchestrator/internal/workflows/patterns/react.go::truncateBase64Images`；同时把 `activities/agent.go::persistScreenshot` → `activities/screenshot_persist.go::persistScreenshot`。当前写法会让读者在 browser.go 里只找到调用点，找不到实现。
2. **CH36**（P2）：evidence 内 `activities/agent.go::persistScreenshot` → `activities/screenshot_persist.go::persistScreenshot`（页面只显示前 2 条，暂未外露，但底稿需修）。
3. **CH21**（P3，非阻断）：差异列的「74 处 GetVersion」实测为 76 处，建议改成「70+ 处」这类不随代码漂移的口径。
4. 其余 42 章无需修改；分类口径（含唯一「仓库范围外」）与链接无问题。

## 6. 产出

- `chapters.jsonl`：45 行，字段 chapter/part/title/basis_class/basis_claim/link/link_ok/spot_check/evidence
- `REPORT.md`：本文件
