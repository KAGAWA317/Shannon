# SUMMARY — C.bookindex.p2 / 尝试 1

任务：C.bookindex.p2｜角色 C｜为原书第 16–30 章建立本地实现对应表。
产物：`rows.jsonl`（15 行，一章一行）、本文件、`PROGRESS.md`。
范围：只读仓库（`D:/F/ZedProjects/Shannon`，分支 `study/reading-guide`），未改源码、未 Git 写、未联网、未启服务。

## 0. 结论速览

- 15 章里 **12 章 direct、3 章 partial**，没有 not_found，也没有 out_of_scope。
- 三章 partial 的共同原因是「原书讲的是产品能力，本地只有一层支撑」：
  - **28 Computer Use**：只有浏览器自动化，没有桌面级鼠标键盘/坐标操作。
  - **29 Agentic Coding**：只有编码工具集（文件/命令/Python）+ 通用 ReAct，没有编码专用编排。
  - **30 Background Agents**：只有 daemon + 定时 workflow + 补写库 goroutine，没有自主后台 agent。
- 最容易被误判的一处是 **19 与 27 共用同一个函数**：`ResearchWorkflow`。19 说的是 research→synthesis 这条链，27 说的是 deep 档位（迭代循环 + 覆盖评估 + DR 2.0 来源配置），两者在代码里是同一个 workflow 加不同配置。
- 旧版 `[CH16]`–`[CH30]` 批注可作为线索，但**不能当结论**：本次逐条打开源码复核，其中 CH20 的「三层」在仓库里其实有两套互不重合的分层（文档层 vs 部署层），见第 3 节。

## 1. 分类计数

| 分类 | 数量 | 章节 |
|---|---|---|
| direct | 12 | 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27 |
| partial | 3 | 28, 29, 30 |
| concept | 0 | — |
| not_found | 0 | — |
| out_of_scope | 0 | — |

置信度：high 12、medium 3（27、29、30）、low 0。
证据条数：100 条，全部为「仓库相对路径::符号」；已用脚本校验文件存在且符号末段在该文件中命中，0 失败。

## 2. 逐章对应表

| 章 | 标题 | 分类 | 主实现位置 | 一句话差异 |
|---|---|---|---|---|
| 16 | Handoff 机制 | direct | `workflows/orchestrator_router.go`、`strategies/types.go`、`supervisor_workflow.go` | 交接载荷无专用字段，靠 `TaskInput` 整包透传；宣告事件与交接本身是两条命令 |
| 17 | Tree-of-Thoughts | direct | `patterns/tree_of_thoughts.go` | 评分是关键词加减分，`EvaluationMethod` 取值不影响行为 |
| 18 | Debate 模式 | direct | `patterns/debate.go`、`activities/consensus_memory.go` | 只有辩手调模型；投票是自评置信度，票数表不参与决策 |
| 19 | Research-Synthesis | direct | `strategies/research.go`、`activities/synthesis.go` 等 | 合成不是一个可独立调用的服务，只是 ResearchWorkflow 的一个阶段 |
| 20 | 三层架构设计 | direct | `docs/multi-agent-workflow-architecture.md`、`orchestrator_router.go`、`patterns/registry.go`、`rust/.../grpc_server.rs` | 文档的三层（Router/Strategies/Patterns）与部署的四段（Gateway/Orchestrator/AgentCore/LLM）不是同一套划分 |
| 21 | Temporal 工作流 | direct | `workflows/control/handler.go`、`simple_workflow.go`、`registry/registry.go` | 版本闸门让上线前创建的执行永久没有暂停能力；ContinueAsNew 只做检查不执行 |
| 22 | 可观测性 | direct | `metrics/metrics.go`、`tracing/tracing.go`、`migrations/004_event_logs.sql` | 指标自增写在 workflow 体内，重放会重复计数；started/completed 类型对不上 |
| 23 | Token 预算控制 | direct | `budget/manager.go`、`activities/budget.go`、`workflows/middleware_budget.go` | 账本在进程内存；HardLimit 默认 false 只告警不拒绝；Python 侧默认也不执行 |
| 24 | 策略治理 | direct | `policy/engine.go`、`policy/config.go`、`config/opa/policies/*.rego` | 策略粒度只到「任务能不能开工」，看不到工具名与参数 |
| 25 | 安全执行 | direct | `rust/.../wasi_sandbox.rs`、`safe_commands.rs`、`enforcement.rs`、`bash_executor.py` | 隔离强度由 `SHANNON_USE_WASI_SANDBOX` 决定，代码默认关、编排默认开 |
| 26 | 多租户设计 | direct | `migrations/003_authentication.sql`、`auth/middleware.go`、`server/service.go` | 没有 RLS；业务表 tenant_id 可空；跨进程只传 workflow 标识不传身份 |
| 27 | Deep Research | direct | `openai/registry.go`、`strategies/research.go`、`activities/coverage_evaluator.go`、`roles/deep_research/` | 没有独立 DeepResearchWorkflow，deep 是 ResearchWorkflow 的一个档位 |
| 28 | Computer Use | partial | `tools/builtin/browser_use.py`、`patterns/browser.go`、`strategies/browser_use.go` | 只有浏览器八动作，无桌面级 computer use |
| 29 | Agentic Coding | partial | `roles/presets.py`、`tools/builtin/file_ops.py`、`bash_executor.py`、`sandbox_client.py` | 工具齐但没有编码专用阶段机/仓库索引/测试回修 |
| 30 | Background Agents | partial | `internal/daemon/*`、`workflows/scheduled/*`、`service.go::watchAndPersist` | 被动领任务的 daemon + 定时 workflow + 补库 goroutine，无自主后台代理 |

## 3. 三条需要写进正文的边界

### 3.1 19 与 27 的分界

两章共用一个 `ResearchWorkflow`（`strategies/research.go:2427`）。可区分的只有三样：

1. **档位**：`research_strategy` 取 quick/standard/deep/academic，deep 与 academic 才启用更严格的抓取比例（0.7）与更多迭代轮次。
2. **迭代开关**：`iterative_research_enabled` + `iterative_max_iterations`（1..5，`shannon-deep-research` 别名给 3），由 `EvaluateCoverage` 的 `ShouldContinue` 驱动补查。
3. **外部别名**：OpenAI 兼容层的 `shannon-deep-research` 把这三项连同 `force_research` 一起注入，这是「Deep Research 作为产品」的唯一入口标记。

所以写 19 时应停在「研究→综合」的通用链，写 27 时必须点到迭代循环与来源类型配置；否则两章会写成同一篇。

### 3.2 20 的两套「三层」

- `docs/multi-agent-workflow-architecture.md` 明写 three-layer = Orchestrator Router → Strategy Workflows → Patterns Library，这是**同一进程内的包分层**。
- 实际部署是 Gateway（HTTP 边缘）→ Orchestrator（Temporal worker）→ Agent-Core（Rust 沙箱/限流）→ LLM service（Python 模型与工具），**四段进程**。

两者不是同一件事。写「三层架构」时必须先声明按哪套划分，否则读者按部署图找不到「Patterns 层」这个进程。

### 3.3 28/29/30 为什么是 partial 而不是 direct

- **28**：动作空间是八个浏览器动词（`SAFE_ACTIONS`），没有鼠标坐标、桌面截图、窗口管理；`evaluate` 还要两道闸才放行。这是 browser use，不是 computer use。
- **29**：能力由 `developer` 角色 preset 的六个工具 + 通用 ReAct 组合而成；没有 plan→edit→test→iterate 的阶段机、没有仓库索引、没有 patch 校验，编辑只认字符串锚点。
- **30**：`daemon.Hub` 管的是**被动连接**的客户端（claim 消息、执行、回传），`ScheduledTaskWorkflow` 是定时触发的普通 workflow，`watchAndPersist` 只是补写数据库的 goroutine。三者都不具备自触发与自定目标。

## 4. 未解决项

1. **第 27 章的目标语义只能推断到「档位 + 迭代」这一层**。原书若把 Deep Research 定义为「带自我反思的开放式长任务」，本地只有覆盖评估这一种反馈信号，没有开放式目标分解；无法离线确认书中边界，故置信度标 medium。
2. **第 29 章的「Agentic Coding」是否还要求仓库级理解**（多文件重构、依赖图、测试驱动回修）无法从本仓库确认；本地只有单文件锚点编辑 + 命令执行，若书中强调仓库级，应下调为 concept。
3. **第 30 章未核对 daemon 客户端本体**（`desktop/` 与 `clients/` 下的 daemon 实现只看了 orchestrator 侧 Hub 与协议），因此「daemon 是不是 agent」这一判断只基于服务端的消息类型（claim/progress/reply/approval），未读客户端执行逻辑。
4. **`patterns/registry.go` 的 `ensemble` 常量**（`PatternEnsemble`）没有实现体，出现在常量表里但没有注册；若原书第 17/18 章提到 ensemble 类模式，本地对应为「只有名字」。
5. **`UpdateBudgetPolicy` 是空实现**（`activities/budget.go`），第 23 章若讲「动态调整预算策略」，本地只能算有接口无行为。
6. 各章的 `routes` 是按当前代码的调用点整理的，未对每条路径做运行验证（本任务禁止启服务）。

## 5. 复验方法

```bash
cd /d/F/ZedProjects/Shannon

# 1. 行数与章节完整性
python - <<'PY'
import json
rows=[json.loads(l) for l in open("study-guide-2/_work/tasks/C.bookindex.p2/1/rows.jsonl",encoding="utf-8")]
print(len(rows), sorted(r["chapter"] for r in rows))
PY

# 2. 证据路径与符号存在性
python - <<'PY'
import json,os
rows=[json.loads(l) for l in open("study-guide-2/_work/tasks/C.bookindex.p2/1/rows.jsonl",encoding="utf-8")]
for r in rows:
    for e in r["evidence"]:
        p,s=e.split("::",1)
        assert os.path.exists(p), p
        t=open(p,encoding="utf-8",errors="replace").read()
        last=[x for x in s.replace("::"," ").replace("."," ").split() if x][-1]
        assert last in t, (p,s)
print("evidence ok")
PY

# 3. 关键分界点抽查
rg -n 'shannon-deep-research|iterative_research_enabled' go/orchestrator/cmd/gateway/internal/openai/registry.go
rg -n 'SAFE_ACTIONS|GATED_ACTIONS' python/llm-service/llm_service/tools/builtin/browser_use.py
rg -n 'func TreeOfThoughts|func evaluateThought' go/orchestrator/internal/workflows/patterns/tree_of_thoughts.go
rg -n 'func (h \*Hub) Dispatch|func (cm \*ClaimManager) TryClaim' go/orchestrator/internal/daemon/*.go
rg -n 'three-layer' docs/multi-agent-workflow-architecture.md
```
