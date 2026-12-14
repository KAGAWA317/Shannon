# R.zed/1 · 本机真实 Zed 双跳抽验报告

> 对应总控 §9.4 第三层「本机真实 Zed 抽验」。所有结论来自本机真实点击后 Zed 窗口的可读状态，不是推测。
> 机器可读明细：`_work/tasks/R.zed/1/zed-samples.json`（21 条）。

## 1. 结论

| 结果 | 条数 |
|---|---|
| PASS | 21 |
| FAIL | 0 |
| UNCONFIRMED | 0 |

- 共 **10 组**（1 组 = 同一页面同一 step 的两个按钮各点一次）+ 1 条换页佐证点击，合计 21 次真实点击。
- 总控要求的类型全部覆盖：Go 声明 / Go 条件 / Go 调用 / Go 等待、Rust、Python、深层页面（`09-cross-cutting`）、同名调用消歧（`ExecuteSimpleTask` 的两处不同文件落点）、共享文件被多页引用（`service.go:1093` 从两个不同页面打到同一行）。

## 2. 环境

- Zed `1.32.0+stable.402 (5304912)`，`D:/E/Zed/Zed.exe`，协议 `zed://` 已注册。
- 仓库根 `D:/F/ZedProjects/Shannon`；页面用 `file:` 直接打开，无本地服务。
- 点击用的浏览器：独立 Edge 实例（单独 `--user-data-dir`，不碰用户日常 Edge 配置），窗口可见（headed），CDP 下发 `Input.dispatchMouseEvent` 完成真实鼠标点击。
- 链接由页面自身 `assets/guide.js` 的 `buildZedUrl()` 生成，本次点到的是页面上的 `<a href="zed://...">`，不是手工拼的 URL。

## 3. 观测方法

每次点击后：

1. 取 Zed 窗口标题（`Shannon — <文件名>`）确认前台文件已切换；
2. 对 Zed 窗口截图，读**编辑区面包屑**（仓库相对路径 + 所在函数/结构）与**右下角光标位置**（`行:列`，形如 `1095:1`、`Ln 1095, Col 1`）；
3. 用仓库文件同一行号的内容逐条比对 `line_text`——21 条全部一致（脚本校验，0 处不符）。

**已知局限（如实记录）**：Zed 的 AccessKit/UIA 只暴露标题栏，抓不到编辑器文本与选区，所以行号只能靠光标读数 + 面包屑，不是从 DOM/DB 读出来的程序化位置。Zed 的 `recent_navigation_history` 只存路径与访问序号，不含行号，无法作为行号证据。

## 4. 覆盖矩阵

| # | 类型 | 页面 | step | 「阅读源码批注」→ | 「直达关键代码」→ | 结果 |
|---|---|---|---|---|---|---|
| 1 | Python | `08-llm-service/index.html` | s1 | `python/llm-service/main.py:177` | `…:179` | PASS / PASS |
| 2 | Go 调用 | `03-gateway/index.html` | s1 | `go/orchestrator/cmd/gateway/main.go:293` | `…:295` (`mux.Handle`) | PASS / PASS |
| 3 | Go 条件 + 深层页 | `09-cross-cutting/index.html` | s3 | `go/orchestrator/internal/streaming/manager.go:818` | `…:820` (`if isCriticalEvent`) | PASS / PASS |
| 4 | 同名消歧 A | `05-workflows/index.html` | s3 | `…/workflows/simple_workflow.go:335` | `…:347` (`}).Get`) | PASS / PASS |
| 5 | 同名消歧 B | `01-architecture/index.html` | s1 | `…/registry/registry.go:113` | `…:115` (`RegisterActivity(activities.ExecuteSimpleTask)`) | PASS / PASS |
| 6 | 共享文件 | `02-traces/simple-task.html` | s4 | `…/server/service.go:1093` | `…:1095` (`ExecuteWorkflow`) | PASS / PASS |
| 6b | 共享文件（换页佐证） | `04-orchestrator/index.html` | s6 | 同一 `service.go:1093` | — | PASS |
| 7 | Rust | `07-agent-core/index.html` | s6 | `rust/agent-core/src/grpc_server.rs:1674` | `…:1752` (`tool_id: "usage_metrics"`) | PASS / PASS |
| 8 | Go 声明 | `02-traces/dag.html` | s5 | `…/orchestrator_router.go:983` | `…:987` (`isSimple := …`) | PASS / PASS |
| 9 | Go 等待 | `02-traces/research.html` | s5 | `…/strategies/research.go:5331` | `…:5328` (`}).Get(ctx, &synthesis)`) | PASS / PASS |
| 10 | Go 返回/包装层 | `02-traces/dag.html` | s3 | `…/strategies/dag.go:1217` | `…:1220` (`return nil, 0`) | PASS / PASS |

### 同名调用消歧的具体读法

`ExecuteSimpleTask` 这个符号在页面上出现两处、落在两个不同文件，两次点击各自落到正确的那一处：

- `05-workflows s3` → `go/orchestrator/internal/workflows/simple_workflow.go:335`，面包屑 `… > func SimpleTaskWorkflow`（这是 workflow 里的调用点）；
- `01-architecture s1` → `go/orchestrator/internal/registry/registry.go:115`，面包屑 `… > func (r *OrchestratorRegistry) RegisterActivities`（这是 worker 注册点）。

两次落点文件不同、所在函数不同，没有出现「同名就跳到第一个匹配」的串档。

### 共享文件的读法

`go/orchestrator/internal/server/service.go` 被 5 个页面引用（01-architecture / 02-traces-simple-task / 02-traces-streaming / 04-orchestrator / 09-cross-cutting）。本轮从 `02-traces/simple-task.html s4` 与 `04-orchestrator/index.html s6` 两个不同页面点「阅读源码批注」，都落到同一行 `service.go:1093`，面包屑都指向 `func (s *OrchestratorService) SubmitTask`。

## 5. 失败项

本轮 **0 条 FAIL**。过程中出现过两次「看起来失败」的读数，查明都是观测侧问题，不是页面或链接问题，记录如下以免误判：

| 现象 | 真实原因 | 处置 |
|---|---|---|
| `main.go` 首次点击后光标读成 `300:5`（期望 295） | Zed 窗口当时已被最小化（`IsIconic=True`），窗口截图拿到的是旧帧，行号是上一次会话遗留的位置 | `ShowWindow(SW_RESTORE)` 恢复后重测，`293:1` / `295:1` 均正确 |
| `main.py` 注释按钮读成 `174:44`（期望 177:1） | 同上，最小化期间的陈旧帧 | 恢复窗口后重测为 `177:1` |

这两条不属于产品缺陷，但说明**抽验必须在 Zed 窗口非最小化时读数**，否则会读到旧值。

## 6. 抽验期间发现的仓库侧变化（供总控参考）

页面文件在本次抽验期间**被并发重建**，同一按钮的 `data-line` 发生了位移，因此本轮所有 `expected` 一律以**点击瞬间页面 DOM 里的 `data-line`** 为准（`cdp.py` 每次点击前读 DOM 并打印）。

观察到的位移：

- `02-traces/dag.html s5`：`orchestrator_router.go` 984→**983**，985→**987**
- `02-traces/dag.html s3`：`dag.go` 1222→**1220**
- `07-agent-core s6`：`grpc_server.rs` 1680→**1674**，1758→**1752**

补充：抽验开始时 `02-traces/dag.html s3` 的「直达关键代码」一度指向 `dag.go:1222`，而该行当时是**空行**（真正的 `return nil, 0` 在 1220）。重建后该按钮已改为指向 1220，本轮实测落点正确。这条如果再次出现，属于注释定位缺陷，不是 Zed 链接问题。

## 7. 未覆盖的类型及原因

| 未覆盖 | 原因 |
|---|---|
| `dag.go` / `template_workflow.go` 里的 `ExecuteSimpleTask` 调用点 | 页面没有指向这两行的按钮（`dag.go` 只有 117/332/1037/1217-1220 这几个落点，`template_workflow.go` 完全没有按钮）。同名消歧改用 `simple_workflow.go`（调用点）与 `registry.go`（注册点）两处，同样证明不会串档。 |
| 无协议 / 协议未注册时的回退提示（`data-zed-unavailable` 的 toast） | 需要临时动系统协议注册，违反本次硬约束（不动系统协议）。 |
| 带空格/中文路径的仓库内文件 | 仓库内没有这类文件；该类编码已在 `_work/zed-format.md` 的样本 4 单独验证过，不在本轮页面范围内。 |
| 列号（`:col`）落点 | 页面按钮只写 `data-line`，`guide.js` 默认 `col=1`，产品路径上不存在非 1 列的真实点击。 |

## 8. 副作用声明

- **没有保存任何 Zed 缓冲区**，没有修改 Zed 设置，没有改系统协议注册。
- 未编辑仓库任何源码/页面文件；只新增 `_work/tasks/R.zed/1/` 下的两个产物。
- 工具侧临时动作（已还原）：
  - `hermes config set browser.headed true`（为了起有头浏览器做真实点击），抽验结束后已 `unset`，读回为默认 `false`；
  - 在**独立的临时浏览器 profile**（`edge_rzed`，非用户日常 Edge）里勾选了「始终允许 `file://` 在关联的应用中打开此类链接」，仅对该临时 profile 生效；抽验结束后该 Edge 实例已关闭。
