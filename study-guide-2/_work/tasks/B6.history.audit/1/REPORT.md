# B6 历史删除批次审计报告

范围：`study-guide-2/_work/changes/*`（185 个批次目录，174 份 applied.json 回执，181 份 plan.json）。只读；未修改源码、未重放任何批次、未做 Git 写操作。

## 0. 结论摘要

| 指标 | 值 | 依据 |
|---|---:|---|
| 批次数 | 185 | `changes/` 下目录数（其中 8 个把 applied.json 误建成目录，内嵌一层回执） |
| 有删除的批次 | 77 | applied.json 中 status=REMOVE 的 step |
| 纯删除批次（同批零插入） | 77 | 无任何批次在同一回执里同时含 INSERT 与 REMOVE |
| 删除操作数（回执） | 490 | 77 批 REMOVE step 合计 |
| 唯一物理块（去重后） | 395 | 同块被两个批次重复删除 95 次 |
| 事实无承接（missing） | 157 | 同文件无 SG2 复述该块主张 |
| 只能算部分承接（uncertain） | 65 | 同文件 SG2 涉及同一区域但未复述主张 |
| 有承接（covered） | 173 | SG2 复述同一主张 / 纯导航 |
| 误删普通注释 | 11 块 / 28 行 | 双语普通注释被一并圈入 fingerprint 并实际删除 |
| 非注释行删除 | 0 | git diff HEAD 中 2437 行删除全部落在注释内 |

## 1. 方法

- 删除事实以 **applied.json** 为准（status=REMOVE）；块原文取自 **plan.json** 的 `remove_block.fingerprint`（applied.json 只存字节数与 sha256，无原文）。
- 归属校验：162 个批次的 applied.steps 与 plan.ops **逐条同序对齐**（长度与 op 类型完全一致）；`P5b-wf-final` 回执 0 步（RESUME 已记为误建目录，无效）。
- 落地校验：把 fingerprint 归一化（CRLF→LF）后在**当前源码**中查找。找不到 = 已删除；找到 = 未落地。
- 事实承接判定：在当前源码同文件的 `[SG2:...]` 批注里找复述（块首句大 bi-gram 重合度 + 代码符号重合 + 人工核对）。`content/notes.json` 只有 `{path,note_id,target_id}` 指针，不含正文，故承接只能落在源码 SG2 上。
- 非注释误删判定：对 34 个改动文件用 difflib 做行级 old→new 对齐，再按语言注释状态机判定每一删除行是否在注释内。

## 2. 逐批删除清单（77 批，合计 490 次删除）

同批插入恒为 0：本次工作树里 **不存在** 任何“同一批次先 insert 再 remove”的回执。承接是拆成两批做的——`R8i-*` / `R8i2-*` / `R8sv-*`（85 个纯插入批次，221 条插入）先落批注，`R8d-*` / `R8d2..7-*` 再单独删除。下表“配对插入批”按 8 位哈希后缀匹配。

| batch | 删除块 | 同批插入 | 触及文件 | 配对插入批 |
|---|---:|---:|---:|---|
| `R8-ch-scaffold` | 109 | 0 | 29 | — |
| `C-legacy-router` | 48 | 0 | 1 | — |
| `C-legacy-service` | 31 | 0 | 1 | — |
| `C-legacy-task` | 26 | 0 | 1 | — |
| `R8-ch-skip` | 17 | 0 | 9 | — |
| `R8d-b48ee133` | 16 | 0 | 1 | `R8i-b48ee133` |
| `R8d-065c2a92` | 14 | 0 | 1 | `R8sv-065c2a92` |
| `R8d-go_orchestrator_inte` | 12 | 0 | 1 | — |
| `R8d-fb224562` | 11 | 0 | 1 | `R8sv-fb224562` |
| `R8d-c9dfc5ac` | 10 | 0 | 1 | `R8sv-c9dfc5ac` |
| `R8d-7450df16` | 9 | 0 | 1 | `R8sv-7450df16` |
| `C-legacy-stack` | 8 | 0 | 6 | — |
| `R8d-92e17a51` | 8 | 0 | 1 | `R8i2-92e17a51` |
| `R8d4-ceb83f49` | 8 | 0 | 1 | — |
| `R8d4-e3a807d3` | 8 | 0 | 1 | — |
| `R8d-a0ad5a02` | 6 | 0 | 1 | — |
| `R8d-aa63eec0` | 6 | 0 | 1 | `R8i2-aa63eec0` |
| `R8d4-0922ccd8` | 6 | 0 | 1 | — |
| `R8d4-34fc446c` | 6 | 0 | 1 | — |
| `C-legacy-main` | 5 | 0 | 1 | — |
| `R8d-dae5b86c` | 5 | 0 | 1 | — |
| `R8d3-a70d5d0d` | 5 | 0 | 1 | — |
| `R8d5-dd09ec17` | 5 | 0 | 1 | — |
| `R8d7-be93a65d` | 5 | 0 | 1 | — |
| `C-legacy-registry` | 4 | 0 | 1 | — |
| `R8d-82585ad9` | 4 | 0 | 1 | `R8i-82585ad9` |
| `R8d-94719095` | 4 | 0 | 1 | `R8i2-94719095` |
| `R8d-bcfa1d8d` | 4 | 0 | 1 | `R8i-bcfa1d8d` |
| `R8d4-0e4861dd` | 4 | 0 | 1 | — |
| `R8d5-76ede93c` | 4 | 0 | 1 | — |
| `R8d-4b9cf26b` | 3 | 0 | 1 | `R8i2-4b9cf26b` |
| `R8d-7863710a` | 3 | 0 | 1 | `R8i2-7863710a` |
| `R8d-808653ae` | 3 | 0 | 1 | `R8i2-808653ae` |
| `R8d-b255739e` | 3 | 0 | 1 | `R8i-b255739e` |
| `R8d-rust_agent-core_src_` | 3 | 0 | 1 | — |
| `R8d4-6ab31466` | 3 | 0 | 1 | — |
| `R8d4-d5528398` | 3 | 0 | 1 | — |
| `R8d4-deb4f557` | 3 | 0 | 1 | — |
| `R8d4-dfdaf787` | 3 | 0 | 1 | — |
| `R8d5-1f6f7686` | 3 | 0 | 1 | — |
| `R8d7-ae50ff5b` | 3 | 0 | 1 | — |
| `R8d-59467475` | 2 | 0 | 1 | `R8i2-59467475` |
| `R8d-68a84916` | 2 | 0 | 1 | `R8i-68a84916` |
| `R8d-f22223d3` | 2 | 0 | 1 | `R8i-f22223d3` |
| `R8d-go_orchestrator_cmd_` | 2 | 0 | 1 | — |
| `R8d-go_orchestrator_main` | 2 | 0 | 1 | — |
| `R8d-python_llm-service_l` | 2 | 0 | 1 | — |
| `R8d4-7e599ee3` | 2 | 0 | 1 | — |
| `R8d4-876e99f3` | 2 | 0 | 1 | — |
| `R8d4-fd161818` | 2 | 0 | 1 | — |
| `R8d5-3e82585b` | 2 | 0 | 1 | — |
| `R8d5-90cebde1` | 2 | 0 | 1 | — |
| `R8d6-01c6f608` | 2 | 0 | 1 | — |
| `R8d7-95b02b19` | 2 | 0 | 1 | — |
| `R8d-245545b6` | 1 | 0 | 1 | `R8i-245545b6` |
| `R8d-b844794c` | 1 | 0 | 1 | — |
| `R8d2-5445a1cc` | 1 | 0 | 1 | — |
| `R8d2-5632b8b7` | 1 | 0 | 1 | — |
| `R8d2-8c985c30` | 1 | 0 | 1 | — |
| `R8d2-becff38d` | 1 | 0 | 1 | — |
| `R8d4-bdf72ef9` | 1 | 0 | 1 | — |
| `R8d5-06174dbc` | 1 | 0 | 1 | — |
| `R8d5-1478c124` | 1 | 0 | 1 | — |
| `R8d5-1bfcb1c9` | 1 | 0 | 1 | — |
| `R8d5-59d90db5` | 1 | 0 | 1 | — |
| `R8d5-62bd8baa` | 1 | 0 | 1 | — |
| `R8d5-868bb5fd` | 1 | 0 | 1 | — |
| `R8d5-eb84fca4` | 1 | 0 | 1 | — |
| `R8d5-f9c0c8c8` | 1 | 0 | 1 | — |
| `R8d6-7a76b942` | 1 | 0 | 1 | — |
| `R8d6-861c50fe` | 1 | 0 | 1 | — |
| `R8d7-0b28b43a` | 1 | 0 | 1 | — |
| `R8d7-0d5430c7` | 1 | 0 | 1 | — |
| `R8d7-33d8b5e5` | 1 | 0 | 1 | — |
| `R8d7-4a8da040` | 1 | 0 | 1 | — |
| `R8d7-c92fa073` | 1 | 0 | 1 | — |
| `R8d7-fb4aba54` | 1 | 0 | 1 | — |

## 3. 事实承接（395 个唯一块）

| 批次族 | 块数 | covered | uncertain | missing |
|---|---:|---:|---:|---:|
| C-legacy-*（旧块直接删除，无改写） | 122 | 25 | 16 | 81 |
| R8-ch-*（“纯读法脚手架/纯导航”批量删除） | 128 | 10 | 45 | 73 |
| R8d*/R8sv*（先插 SG2 再删） | 143 | 136 | 4 | 3 |
| 其他 | 2 | 2 | 0 | 0 |

**R8d 系列（143 块）实质被承接**：136 covered；其 SG2 批注多数是块首句的改写，例如 `ch.dag.003` 与 `[CH14][★核心] 计划里的图从来没有被算成「层」…` 首句逐字一致（`go/orchestrator/internal/workflows/strategies/dag.go:347`）。

**C-legacy 系列（122 块，零插入）与 R8-ch 脚手架（128 块）是缺口集中区**：所在文件的 SG2 数量远少于被删块数。`orchestrator_router.go` 删 49 块、现存 5 条批注；`service.go` 删 31 块、现存 11 条；`task.go` 删 26 块、现存 6 条；`main.go` 删 5 块、现存 1 条。

### 3.1 具体 missing 案例（路径 + 原块首行 + 最近的 SG2）

- `go/orchestrator/cmd/gateway/main.go:145`（HEAD 行号）原块：[CH05][★核心] 技能只在进程启动时加载一次，没有文件监听、没有 reload 端点 —— 该文件当前最近 SG2 是 `gw.route-register`（`go/orchestrator/cmd/gateway/main.go:291`），主题不同，判 **missing**。
- `go/orchestrator/cmd/gateway/main.go:159`（HEAD 行号）原块：[CH05][!坑点] 同一段代码两种错误哲学：解析失败只 Warn，收敛失败直接 Fatal —— 该文件当前最近 SG2 是 `gw.route-register`（`go/orchestrator/cmd/gateway/main.go:291`），主题不同，判 **missing**。
- `go/orchestrator/internal/workflows/orchestrator_router.go:858`（HEAD 行号）原块：[CH10][★核心] 整个规划阶段只有一次 activity 调用：60 秒超时、最多 3 次 —— 该文件当前最近 SG2 是 `router.role-complexity`（`go/orchestrator/internal/workflows/orchestrator_router.go:714`），主题不同，判 **missing**。
- `go/orchestrator/internal/workflows/orchestrator_router.go:1068`（HEAD 行号）原块：[CH01][★核心] 人工审批是任务级开关，卡在「要不要开始」 —— 该文件当前最近 SG2 是 `router.simple-shape`（`go/orchestrator/internal/workflows/orchestrator_router.go:975`），主题不同，判 **missing**。
- `go/orchestrator/internal/workflows/orchestrator_router.go:1548`（HEAD 行号）原块：[CH09][★核心] History 在这一跳只保留 role、content、timestamp —— 该文件当前最近 SG2 是 `router.simple-branch`（`go/orchestrator/internal/workflows/orchestrator_router.go:1122`），主题不同，判 **missing**。
- `go/orchestrator/internal/workflows/orchestrator_router.go:1245`（HEAD 行号）原块：[CH28][★核心] 自动识别…是一张只有两个域名的白名单 —— 该文件当前最近 SG2 是 `router.simple-branch`（`go/orchestrator/internal/workflows/orchestrator_router.go:1122`），主题不同，判 **missing**。
- `go/orchestrator/cmd/gateway/internal/handlers/task.go:694`（HEAD 行号）原块：[CH16][★核心] 附件在转发前必须离开请求体 —— 该文件当前最近 SG2 是 `gw.stream-submit-201`（`go/orchestrator/cmd/gateway/internal/handlers/task.go:810`），主题不同，判 **missing**。
- `go/orchestrator/cmd/gateway/internal/handlers/task.go:1795`（HEAD 行号）原块：[CH07][★核心] base64 解码这一步同时决定三件事：谁能进来、进来多大、文件名长什么样 —— 该文件当前最近 SG2 是 `gw2.list-limit-fallback`（`go/orchestrator/cmd/gateway/internal/handlers/task.go:1026`），主题不同，判 **missing**。
- `go/orchestrator/internal/server/service.go:2934`（HEAD 行号）原块：[CH01][★核心] 看门狗用 GetWorkflow 阻塞等待 + Describe 判定终态 —— 该文件当前最近 SG2 是 `svc.status-temporal-first`（`go/orchestrator/internal/server/service.go:1210`），主题不同，判 **missing**。

## 4. 误删普通注释（这是唯一确认的“内容误删”）

11 个 `remove_block` 的 fingerprint 把 CH 教学块**前面的双语普通注释**一并圈进去，实际删掉 28 行普通注释。已逐条在 `git diff HEAD` 里确认删除、并在当前文件里确认注释已消失而业务代码仍在：

| 路径 | 被删的普通注释 | 批次 |
|---|---|---|
| `python/llm-service/llm_service/tools/builtin/browser_use.py` | `# Validate session_id (prevent path traversal)` / `# 校验 session_id（防止路径穿越）` | `R8d-bcfa1d8d` |
| `python/llm-service/llm_service/tools/builtin/browser_use.py` | `# Actions advertised to the LLM (safe actions only)` / `# 向 LLM 声明的 action（仅安全 action）` | `R8d-bcfa1d8d` |
| `python/llm-service/llm_service/tools/builtin/browser_use.py` | `# --- Gate dangerous actions ---` / `# --- 拦截需要授权的高危 action ---` | `R8d-bcfa1d8d` |
| `python/llm-service/llm_service/api/tools.py` | `# Admin token gate (optional)…` / `# Admin token 校验（可选）…` | `R8d-dae5b86c` |
| `python/llm-service/llm_service/api/tools.py` | `# Execute the tool and return raw results` / `# Pass session_context…` 共 4 行 | `R8d-dae5b86c` |
| `python/llm-service/llm_service/api/tools.py` | `# Load MCP tools from config` / `# 从 config 加载 MCP tools` | `R8-ch-scaffold` |
| `python/llm-service/llm_service/api/agent.py` | `# Total budget cap across all text attachments` 等 2 组共 4 行 | `R8d3-a70d5d0d` |
| `python/llm-service/llm_service/api/agent.py` | `# Only use preset if: …` 共 6 行 | `R8d7-be93a65d` |
| `python/llm-service/llm_provider/manager.py` | `# Try fallback provider if available` / `# 若有可用的 fallback provider 则尝试` | `R8-ch-scaffold` |
| `python/llm-service/llm_service/tools/registry.py` | `# Find all Python files` / `# 查找所有 Python 文件` | `R8-ch-scaffold` |

另有 1 处**未执行的高危计划**：`R8-ch-del1` 的 `remove_block` fingerprint 在 `*/` 之后继续圈入 **398 行真实代码**（`case reflect.Chan, reflect.Func, reflect.UnsafePointer:`、`logger.Warn(...)`、递归分支等），该批无 applied.json 未执行，代码完好。若当时执行，会直接删掉上下文类型过滤逻辑。

## 5. 回执与源码不一致（10 处）

10 个 step 记录 `status=REMOVE` 且带 `bytes_removed`，但块仍在源码里（fingerprint 缩进与当时文件不一致导致未匹配）。结论：这些块**没有丢**，但 490 这个数字里有 10 次是空转，去重后真正落地的唯一块是 395。清单见 `deletion-audit.jsonl` 中 `issue=receipt_says_removed_but_still_in_source` 的行。

## 6. 非注释行：零删除

- `git diff --numstat HEAD`：34 个源码文件，+750 / −2437。
- 逐行状态机判定：**2437 行删除全部位于注释内**（Go/Rust `/* */`、`//`；Python `#`、三引号），非注释行 0、空行 0。
- 因此没有删到业务逻辑、SQL 字符串或文档字符串。已知的 `session.go` SQL 原始字符串里的旧 `[CH09]` 标记仍在（`go/orchestrator/cmd/gateway/internal/handlers/session.go:279`），旁边的 SG2 `ch.session.004/005/003` 已承接同一事实，与“曾正确拒绝删除”的记录一致。
- 反向核对：34 个文件中 8 个只有新增（0 删除），其余 26 个的删除行数与 git 完全一致。

## 7. 重复删除（95 次）

同一 (文件, 块指纹) 被两个批次各记一次删除，共 95 组（如 `R8d-065c2a92` 与 `R8d4-e3a807d3` 都删 `swarm_workflow.go` 同一批块）。不影响源码，但会让“删除块数”虚高，统计时应按指纹去重。

## 8. 未解决项

1. `C-legacy-*` 122 块、`R8-ch-*` 128 块的 missing/uncertain 只做到“同文件 SG2 无复述”的文本+符号级判定；其中部分事实可能只存在于 HTML 页面，未逐条比对页面正文（任务口径只要求源码 SG2 / notes.json）。
2. `P5b-wf-final` 回执 0 步、`P4-G-*` 等 18 个批次只有 plan 没有 applied；无法从回执证明其是否执行，本报告只统计有回执的删除。
3. 10 处“回执说删了但还在”的块，无法从现有记录判断是写入失败还是后续被恢复。
4. `R8-ch-del1` 的 398 行代码级 fingerprint 只此一例，未穷举所有未执行 plan 的边界错误。

产物：`deletion-audit.jsonl`（395 条块记录 + 22 条问题记录）、`index.json`、`blocks8.json`、`noncomment.json`、`batch_table.json`、`worktree.diff`。
