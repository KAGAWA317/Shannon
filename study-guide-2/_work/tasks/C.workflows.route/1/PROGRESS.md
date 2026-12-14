# PROGRESS — C.workflows.route / 尝试 1

任务：Workflow 层路由与策略（OrchestratorWorkflow 分支、SimpleTaskWorkflow、DAG/Research/Swarm/Template、control 暂停取消）
规则：只读源码、不 Git 写、不启服务、不联网。所有产物仅落在本目录。

## 状态：已完成（122 条证据，全部逐行核对）

## 已完成步骤

- [x] 1. 定位真实路径与行数。修正：`research.go` 不在 `internal/workflows/` 下，实际在 `internal/workflows/strategies/research.go`（7812 行）。其余：router 1878、simple 820、dag 1519、swarm 4453、template 1075、control/handler 351。
- [x] 2. router：模板 / 学习路由 / pre_routing / skip_synthesis / force_swarm / force_research / research_strategy 残留 / 分解 / 预算 / 审批 / agent / browser（显式 + 自动）/ 认知策略 / 重复 force_research（不可达）/ switch 两分支，全部记录前置条件与提前返回形式。
- [x] 3. agentPresent / rolePresent / AllowedTools / needsTools / simpleByShape / isSimple 的判定链与相互作用；确认 role 计划 0.5 vs 阈值 0.3 导致 role 任务在缺省配置下走 DAG。
- [x] 4. simple_workflow.go：workflowID 来源 → 记忆/压缩 → 4 个检查点 → ExecuteSimpleTask + .Get → err 分支 → SideEffect+持久化 → RecordQuery/会话 → 综合判定 → token 记账 → 三条事件 → TaskResult。
- [x] 5. strategies/dag.go：PreplannedDecomposition 复用、环检测、再判简、hasDependencies/execStrategy 三路、并发覆盖、执行器吞错、合成三级决策、反思、返回；并读了 patterns/execution/hybrid.go 的收集与等待（E-wf.072~075）。
- [x] 6. strategies/research.go / swarm_workflow.go / template_workflow.go：入口条件、循环与调度、终止判据。
- [x] 7. control/handler.go：版本闸门、并发信号循环、Sleep(0)、Await 暂停、CanceledError、子流程广播、EmitCancelledIfNeeded；确认 workflows.ControlSignalHandler 是类型别名（控制信号入口唯一）。
- [x] 8. SUMMARY.md + 8 个候选批注锚点。

## 自检

- findings.jsonl 122 行，每行的 snippet 首行都在标注行 ±4 行内逐字命中（脚本核对，0 例外）。
- 所有 snippet 长度 ≤118 字符。
- 未修改任何源码；未执行任何 git 写操作。

## 已知未覆盖

1. `EvaluateCoverage` / `IntermediateSynthesis` 的 activity 内部实现（Go 侧「覆盖 <0.5 必须继续」的实际位置）。
2. `roles.AllowedTools` 的白名单表。
3. Python 侧 decompose 对 `Consumes`/`Produces` 的填充。
4. `executeDAGTemplateNode` / `executeSupervisorTemplateNode` 内部。
5. swarm `AgentLoop`（539 行起）内部逐轮逻辑。
