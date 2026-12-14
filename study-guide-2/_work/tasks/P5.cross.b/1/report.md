发现 1 处冲突

### 冲突 1｜05-workflows 说四条路线共用同一个控制处理器，Swarm 页说 Swarm 根本没有暂停/取消检查点
- 页面甲：05-workflows/index.html 「四条路线共享同一个 activity 池、同一个控制处理器，但「谁规划、跑几轮、什么时候停」完全不同。」
- 页面乙：02-traces/swarm.html 「Swarm 主循环里没有暂停/取消检查点。运行中能收到的只有 `agent:<id>:shutdown` 这个信号，它在每个 AgentLoop 的每轮开头以非阻塞方式读一次……所以想停一场 swarm，要么在进入 router 之前拦下，要么逐个 agent 发关停信号，不能指望一个全局暂停键。」
- 源码：go/orchestrator/internal/workflows/swarm_workflow.go:3-21 的 import 块里没有 `internal/workflows/control`，全文件检索不到 `CheckPausePoint` / `control.SignalHandler`；它响应中断只靠 3131 行 `fmt.Sprintf("agent:%s:shutdown", af.ID)`。对照 go/orchestrator/internal/workflows/strategies/dag.go:66 `controlHandler := &control.SignalHandler{`，DAG、Research（research.go:2456）、Template（template_workflow.go:92）、simple（simple_workflow.go:58）都装了。
- 哪边错：甲（05-workflows）
- 应改成：四条路线共用一个 activity 池；控制处理器只有 DAG / Research / Template / simple 安装，Swarm 不装、也没有暂停/取消检查点（router 只登记它的子流程并转发 human-input）。

其余列出的对齐点（SimpleThreshold 缺省 0.3 且判定用严格小于、needsTools 的判据与 role 重置、DAG 的 hybrid→sequential→parallel 分流、Research 与 router 对分解失败的不同处理、Research 的 3/5 轮上限、并发上限取自配置字段且计划值整体覆盖、research 路径的 1..20 钳制）逐条对过源码，各页说法一致，没有再发现第二处矛盾。
