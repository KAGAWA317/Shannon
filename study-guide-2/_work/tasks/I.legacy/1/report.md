# I.legacy 独立审校报告（旧块清理 659 条）

- 审校对象：`study-guide-2/_work/reports/legacy-blocks.jsonl`（659 条：rewrite 539 / delete 98 / reuse 13 / not_legacy 9）
- 审校方式：**只读**。仅用 `git show HEAD:<path>`、`git diff -U0/-U2/-U3 HEAD`、`git grep`、文件读取与 Python 统计；未修改任何源码、未改处置表、未执行 Git 写操作、未跑服务。
- 基线：工作区 140 个文件相对 `HEAD`（cf77a03）有未提交改动，因此 `git show HEAD:<path>` 即清理前的版本，可直接用于复原旧块。
- 产物：本文件 + `findings.jsonl`（54 条，逐条含 block_id / kind / evidence / verdict）

---

## 0. 结论

**REWORK**

抽样 30 条（10 delete / 15 rewrite / 5 reuse）中 **8 条真有问题**（26.7%）：5 条 `missing_landing`、3 条 `receipt_mismatch`。
但真正决定结论的不是抽样比例，而是全量统计里的两个系统性缺陷：

1. **Python 侧「先插后删」把刚写好的 SG2 注一起删掉**：161 个含 INSERT 的批次共 795 条 insert 步，**55 条（6.9%）的 `note_id` 在源码里不存在**；对应 **50 个 rewrite 块的注全部丢失、而旧块已删** —— 等于「只删未写」。最重的三处：`api/context.py`（3 块丢失后文件内 SG2 归零）、`config.py`（2 块丢失后归零）、`text_formatter.py`（6 块丢失只剩 1 条）。
2. **普通双语注释被连带删除**：140 个改动文件的 1015 个连续删除段里，45 行不属于任何旧块指纹；剔除被 SG2 原位改写的 12 行后，仍有 **33 行普通注释/docstring 彻底消失**，其中 `simple_task.go`、`skills/models.go`、`dag.go` 三处的注释内容没有被任何 SG2 注复述。

归属层面反而是干净的：**653 条带 remove 指纹的旧块，其文本 100% 能在 HEAD 中原样找到**（653/653），没有一条误判为 Gemini 旧注；9 条 `not_legacy` 也全部确在字符串/docstring 内。

---

## 1. 归属与边界（第 1 项）

### 1.1 指纹约定已复原

`fingerprint_sha256 = sha256( HEAD 文件中 start..end 行以 CRLF 连接 + 末尾再补一个 CRLF )`，且与表内 `bytes` 字段同时吻合。

例：`lb-2b5e89b898`（hub.go 187-188）→ `8eb15912d870d1ac…`，`bytes=246`，完全一致。
（注：`plan.json` 里的 `fingerprint` 是含 `/*` `*/` 的整段文本，与表内 `fingerprint_sha256` 的取法不同，二者不可直接对比——早期误判即源于此。）

### 1.2 全量结果

| 项 | 数 |
|---|---|
| 有 `fingerprint_sha256` 的记录 | 652 |
| 指纹精确命中 HEAD | **622（95.4%）** |
| 不命中 | 30（4.6%） |
| 缺 `fingerprint_sha256` 字段 | 7 |
| 带 remove 指纹的块，旧块文本能在 HEAD 原样找到 | **653 / 653** |

30 条不命中的成因（逐条复原过）：

- **22 条是纯行号漂移**：块文本在 HEAD 里完好，只是整体后移，`delta` 从 1 到 70 行不等。例：`wrappers.go` 记 75-79 实际在 94-98（delta 19）；`agent.py` 记 2254-2259 实际 2313-2318（delta 59）；`agent.py` 记 2513-2518 实际 2583-2588（delta 70）。
- **8 条是 Python 块的边框约定**：`# ═══` 上边框算在块外，导致记录比实际少一行（如 `mcp_mock.py` 记 43-48，实际 42-48）。
- 结论：**不是误归属，是行号过期**。块的文本、文件、归属都对。

### 1.3 抽样 30 条逐条判定

| # | block_id | 类别 | 文件:行 | 判定 |
|---|---|---|---|---|
| 1 | lb-2b5e89b898 | delete | hub.go:187-188 | ok |
| 2 | lb-d72c8f034d | delete | tools/base.py:7-12 | ok |
| 3 | lb-bd54cadced | delete | tracing.rs:2-7 | ok |
| 4 | lb-57c5e12d21 | delete | patterns/registry.go:9-13 | ok |
| 5 | lb-a97bfbbf48 | delete | file_ops.py:718-721 | ok |
| 6 | lb-7d52f2da7d | delete | workspace.rs:16-21 | ok |
| 7 | lb-6f859fb8d8 | delete | degrade.go:75-78 | ok（reason 描述有误） |
| 8 | lb-3f5e10f44b | delete | bash_executor.py:154-158 | ok |
| 9 | lb-6d852e2ca2 | delete | safe_commands.rs:546-550 | ok |
| 10 | lb-aaccd18d50 | delete | middleware/tracing.go:2-6 | ok |
| 11 | lb-cd92fc3ae0 | rewrite | skills/paths.go:44-48 | ok |
| 12 | lb-a0c8e18144 | rewrite | mcp_mock.py:43-48 | **missing_landing** |
| 13 | lb-60faef967e | rewrite | tool_registry.rs:315-320 | ok（一条子事实缺） |
| 14 | lb-d69b8ed6ca | rewrite | scientific.go:103-107 | **missing_landing**（部分） |
| 15 | lb-d9fdc0b024 | rewrite | sandbox_client.py:367-370 | **missing_landing**（部分） |
| 16 | lb-a75dc47c78 | rewrite | safe_commands.rs:91-96 | ok |
| 17 | lb-879dde757a | rewrite | context_compress.go:85-88 | ok |
| 18 | lb-95a22ff0af | rewrite | llm_provider/base.py:210-215 | ok |
| 19 | lb-95fe4b7ddb | rewrite | safe_commands.rs:17-22 | ok |
| 20 | lb-501f208e66 | rewrite | activities/session.go:139-143 | ok |
| 21 | lb-1d3dabab56 | rewrite | text_formatter.py:58-63 | **missing_landing** |
| 22 | lb-6af4999629 | rewrite | tool_registry.rs:84-87 | ok |
| 23 | lb-af22d261d5 | rewrite | skills/registry.go:261-263 | ok |
| 24 | lb-2561bf3ad4 | rewrite | file_ops.py:1647-1651 | ok |
| 25 | lb-98b5a67efe | rewrite | safe_commands.rs:80-84 | ok |
| 26 | lb-aa57114d72 | reuse | budget/manager.go:2-6 | **receipt_mismatch** |
| 27 | lb-e757cd013c | reuse | api/agent.py:76-84 | **receipt_mismatch** |
| 28 | lb-4cd38c28ef | reuse | activities/evaluate.go:57-61 | **missing_landing**（部分） |
| 29 | lb-e6336714dd | reuse | llm_provider/manager.py:1208-1215 | **receipt_mismatch** |
| 30 | lb-ae7b2d0969 | reuse | execution/parallel.go:2-6 | ok |

补充：`lb-6f859fb8d8`（degrade.go）的 reason 写「整块仅角色/必看/可跳过…无机制事实」，但块里明确写了「降级是循环不是查表」「budget<=0 原样返回」——**删除结果正确**（事实确由 `go6.degrade.loop-not-one-step` 承接），**但 reason 的事实描述是错的**，属于处置表自述不可信，不影响源码。

---

## 2. 事实去向（第 2 项）

### 2.1 全量

- 535 个块声明了 `note_id`（来自 plan 的 insert 步）。
- **485 个块至少一条注落地；50 个块的注全部丢失，而旧块已删**。

丢失分布（按文件）：

| 丢失块数 | 现存 SG2 | 文件 |
|---|---|---|
| 6 | 1 | `tools/text_formatter.py` |
| 5 | 3 | `mcp_client.py` |
| 4 | 6 | `api/completions.py` |
| 4 | 3 | `tools/mcp.py` |
| 4 | 5 | `tools/builtin/file_ops.py` |
| 3 | 1 | `tools/builtin/session_file.py` |
| 3 | 1 | `events.py` |
| 3 | **0** | `api/context.py` |
| 3 | 33 | `api/agent.py` |
| 3 | 2 | `tools/builtin/sandbox_client.py` |
| 2 | 2 | `api/mcp_mock.py` |
| 2 | 3 | `providers/__init__.py` |
| 2 | **0** | `config.py` |
| 1 | — | 其余 6 个文件各 1 块 |

### 2.2 根因（可复现）

不是「没写」，而是**写了又被删**：

1. `B6-py4-final` 等批次先 `insert_note`（applied.json 记录 20 条 INSERT 全部成功）；
2. 随后配对的 `B6-py4-del` 抓 `remove_block` 指纹时，**指纹里已经包含刚插入的 SG2 行**（见 `B6-py4-del/plan.json` 中 `lb-a0c8e18144` 的 fingerprint，`[SG2:py6.mcp-mock.400-retried]` 三行赫然在内）；
3. 删除时按指纹整段删，**旧块与 SG2 注一起消失**。

项目自己也已发现这一点：`study-guide-2/_work/reports/B8/lost-py-0.jsonl` 逐条记录了 `removed_in: B6-py4-del/applied.json` 等同类丢失（我的统计与其口径独立、结论一致）。

### 2.3 抽样中的具体缺口

- `lb-a0c8e18144`：`py6.mcp-mock.400-retried` 全仓零命中；现存 `py6.mcp-mock.args` / `echo-payload` 讲的是请求体与响应体大小，**不讲「4xx 被重试 3 次、熔断计数加 3」**——这条事实现在无处可寻。
- `lb-1d3dabab56`：`py6.textformatter.dispatch-table` 零命中；`text_formatter.py` 只剩 `direct-endpoint-only`，**按工具名查表 / 剥键 / 截断这一整套事实全丢**。
- `lb-d69b8ed6ca`：landing `go6.sci.cot-config-effects` 存在，但只讲两个开关；块内「MaxSteps 取自 ScientificMaxHypotheses、三处默认值叠加」**已被压缩掉**——对照 `study-guide-2/_work/tasks/B7.audit.rules/1/snapshot/.../scientific.go:572`，该注原本有这一句。
- `lb-d9fdc0b024`：`py6.sandbox.exec` 覆盖了六元组，但块内「文本化每个值超 500 字符就截、不打标记」无承接（`py6.textformatter.value-500` 在丢失清单里）。
- `lb-4cd38c28ef`（reuse）：`go6.evaluate.two-tier-score` 只讲「两档 0.3/0.85、硬编码」，**不讲「0.85 高于所有 strategy 阈值 → retryCount 恒为 0、重写分支是死代码」**，而这正是该块的核心结论。

---

## 3. 普通注释保护（第 3 项）

### 3.1 10 个被删块所在文件：逐段干净

`git diff -U0 HEAD -- <file>` 取**连续删除段**（非单行），把每段每行与「该文件所有 remove 指纹的行集合」求差：

| 文件 | 连续删除段 | 含非旧块行 |
|---|---|---|
| middleware/tracing.go | 4 | 0 |
| daemon/hub.go | 7 | 0 |
| patterns/degrade.go | 4 | 0 |
| patterns/registry.go | 10 | 0 |
| tools/base.py | 6 | 0 |
| builtin/bash_executor.py | 7 | 0 |
| builtin/file_ops.py | 9 | 0 |
| safe_commands.rs | 7 | 0 |
| tracing.rs | 5 | 0 |
| workspace.rs | 4 | 0 |
| （加测）llm_service/config.py | 4 | 0 |

**这 11 个文件 65 段删除，全部由旧块行组成，没有一行普通注释或代码被连带删除。** 每段也都含 `[CH`/`★核心`/`!坑点`/`!避坑`/`跳过`/`导读`/`→下一站` 等旧标记。

### 3.2 全量 140 个改动文件：33 行普通注释真丢了

1015 个连续删除段中，45 行不属于任何旧块指纹；其中 12 行以「合并成一行」或「改写措辞」的形式仍在（如 `types.go` 的三组双语 doc comment 被合并为 `// TaskInput represents … / workflow 的输入契约…`），**剩余 33 行彻底消失**：

| 文件 | 丢失内容 | 是否被 SG2 复述 |
|---|---|---|
| `activities/simple_task.go` | `// Return the complete result including details needed for persistence` + 中文（2 组 4 行） | **否**，替换进去的是讲 `Success: true` 的 `simple.success-construct` |
| `skills/models.go` | `// Skill represents a parsed skill definition from a markdown file.` + 中文 | **否**，替换进去的是 `go6.skills.frontmatter-four-effective` |
| `strategies/dag.go` | `// Emit WORKFLOW_COMPLETED before returning` + 中文 | **否**，替换进去的是 `wf2.dag-success-despite-failure`；当前 dag.go 已无注释说明那次 `EmitTaskUpdate` 是 WORKFLOW_COMPLETED |
| `grpc_server.rs` | `// Parallel fan-out (bounded)…`、`// ENFORCEMENT: Check for tool parameters…`、`// Build minimal context from session history` 三组双语 | 是（`rs2.tool-parallelism-shadow`、`rs.exit-tool-params`、`rs.complex-history-only`），但双语原文消失 |
| `llm_client.rs` | `/// Falls back to 1/3 : 2/3 estimate…` + 中文 | 是（`rs2.token-split-fabricated`），双语原文消失 |
| `orchestrator_router.go` | 仅中文半句 `// 生成只含单个 subtask 的简单 plan`（英文行保留） | 是（`router.role-complexity`），双语对照被拆散 |
| `api/agent.py` | 15 行（`#  1. 机制：render_system_prompt…` 等） | 是（改写为不带序号的 `# 机制：…`，内容保留） |

**业务代码没有被误删**（唯一的越界样本见 3.3）。

### 3.3 一条未执行的越界切块（潜在风险）

`R8-ch-del1/plan.json` 有一条 `block_id: null` 的 `remove_block`，其 `fingerprint` 从 `[CH07][!坑点]` 注释一直延伸到函数体，含 `case reflect.Chan…`、`return nil`、`getContextKeys` 整个函数等约 30 行业务代码。

该批次**只有 plan.json、没有 applied.json**，`agent.go:295` 的代码仍在，故**未造成实际损失**。但这是一颗地雷：一旦按该 plan 执行，会删掉业务代码。

---

## 4. 9 条 `not_legacy`（第 4 项）

逐条确认：**全部在字符串/docstring 内，全部仍保留在工作区，全部 landing 存在**。

| block_id | 文件:行 | 容器 | landing | 存在 |
|---|---|---|---|---|
| lb-extra-sql-session-token | session.go:278-284 | Go 反引号 SQL | ch.session.003 | ✓ |
| lb-extra-sql-strategy-groupby | supervisor_memory.go:396-405 | Go 反引号 SQL | go6.insql-strategy-stats-groupby | ✓ |
| lb-extra-sql-strategy-or-scope | supervisor_memory.go:409-415 | Go 反引号 SQL | go6.insql-strategy-or-scope | ✓ |
| lb-extra-sql-eventlog-seq | db/event_log.go:51-58 | Go 反引号 SQL | go6.insql-eventlog-seq-zero | ✓ |
| lb-extra-memorypy-39 | api/memory.py:38-44 | Python 三引号 `_SYSTEM_PROMPT` | py7.memory.policy-in-prompt | ✓ |
| lb-late-lead-tiers | lead_protocol.py:531-537 | Python 三引号 `LEAD_SYSTEM_PROMPT` | py6.lead.model-tier-by-verb | ✓ |
| lb-late-lead-verbs | lead_protocol.py:539-545 | 同上 | py6.lead.model-tier-by-verb | ✓ |
| lb-late-lead-default | lead_protocol.py:549-555 | 同上 | py6.lead.model-tier-by-verb | ✓ |
| lb-late-fileops | file_ops.py:2-8 | Python 模块 docstring | py6.fileops.allowed-dirs-five-sources | ✓ |

验证方式：Go 用「该行之前反引号计数为奇数」，Python 用「该行之前三引号计数为奇数」，9/9 命中；再逐条回读工作区确认文本仍在。

两点提示：

1. `lead_protocol.py` 的三条是**真的被拼进 system prompt 发给模型**的教学注释（上下文可见 `spawn_agent`/`assign_task` 的 JSON 示例紧邻其后）。按规则不删是对的（删了会改提示词），但这属于**产品级提示词污染**，应另行按产品需求清理，不要留在「旧块」这个篮子里。
2. `lb-late-fileops` 的 reason 写「删除会改变程序行为」，对模块 docstring 而言只改 `__doc__`，措辞偏强，建议改为「改动模块 docstring 内容」。

---

## 5. 回执可信度（第 5 项）

| 批次 | plan ops | applied steps | 源码实际 | 判定 |
|---|---|---|---|---|
| `B6-delete-nav-1` | 49 | 49（全 REMOVE） | 49/49 块已消失 | **一致** |
| `B6-rw-gwm2-1` | 4 | 4（全 INSERT） | 4/4 注在 daemon.go | **一致** |
| `B6-rust-delete-v2` | 22 | 22（全 REMOVE） | 22/22 块已消失 | **一致** |
| `B6-py4-final` | 20 | 20（全 INSERT） | **仅 6/20 注存在，13 条不存在** | **不一致** |
| `B6-late-del-1` | 3 | 3（全 REMOVE） | 3/3 块已消失 | **一致** |

全量：161 个含 INSERT 的批次共 795 条 insert 步，**55 条（6.9%）的注在源码中不存在**，集中在：

- `B6-rw-pyt-3`：19/29 丢失
- `B6-py4-final`：13/20
- `B6-rw-py2-1`：7/22
- `B6-rw-py5-10`：4/12
- `B6-recut-insert`：3/5
- `B6-rw-py3-1`：3/5

全部是 Python 侧的「先插后删」配对批次，与第 2 节的根因同源。

**回执的问题不是「数不上」，而是「数得上但结果被自己撤销」**：`applied.json` 的 `new_sha256` 链是自洽的（逐 op 首尾相接），但链的终点不是当前工作区——后续 `-del` 批次把插入结果删掉了，而回执没有任何「被后续批次覆盖」的标记。

---

## 6. 建议动作（按优先级，本次未执行任何修改）

1. **修 `-del` 批次的指纹取法**：`remove_block` 的 fingerprint 必须只含旧块文本，不能把随后插入的 `[SG2:…]` 行算进去（当前 `B6-py4-del`、`B6-rw-pyt-3-del`、`B6-rw-py2-1-del`、`B6-rw-py5-10` 均含此问题）。
2. **重做 50 个块的 insert**，优先 `api/context.py`（0 条注）、`config.py`（0 条）、`text_formatter.py`（6 块只剩 1 条）。可参照 `study-guide-2/_work/reports/B8/lost-py-0.jsonl` 里保留的 `previous_plan.lines` 原文直接重插。
3. **补回 3 处被异题 SG2 顶掉的普通注释**：`simple_task.go` 的返回值说明、`skills/models.go` 的 `Skill` 类型说明、`dag.go` 的「返回前发 WORKFLOW_COMPLETED」。
4. **给 `R8-ch-del1` 那条 block_id 为 null 的越界 op 重新切块**（现在含 30 行业务代码）。
5. **重算处置表行号**：30 条 `start/end` 已过期（4.6%），建议以 `fingerprint_sha256` 为准，或按当前 HEAD 重扫；同时补齐 `lb-late-*` 三条 delete 的 `fingerprint_sha256`/`status`/`decided_by`。
6. **修 landing 命名空间**：`lb-e757cd013c`（`ch.agent.009` → `py.ch-agent.009`）、`lb-e6336714dd`（`ch.manager.002` → `py.ch-manager.002`）、`lb-aa57114d72`（reason 引用的 `go6.budget.ledger` 不存在，应指向 `go6.budget.record-usage` + `store-usage`）。
7. **`lead_protocol.py` 提示词内的教学注释**按产品需求单独清理，不计入旧块处置。

---

## 7. findings.jsonl 索引

54 条，`kind` 分布：

- `ok` 36
- `receipt_mismatch` 9
- `missing_landing` 6
- `protected_content_lost` 3

其中针对抽样 30 条的是 I.legacy-01 ~ I.legacy-30，其余 24 条为全量/专项核验（普通注释保护、9 条 not_legacy、5 个批次回执、指纹复原、缺字段）。
