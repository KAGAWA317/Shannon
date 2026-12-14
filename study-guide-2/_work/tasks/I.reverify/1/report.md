# I.reverify — 三页 REWORK 复验

**总结：`03-gateway` PASS｜`09-cross-cutting` PASS｜`10-tradeoffs` PASS（残留 1 处偏 1 行，建议 `orchestrator_router.go:969` 改 `970`）**

复验口径：只看当前工作区源码 + 当前构建产物。三份 `index.html` 时间戳均为 2026-12-14 04:32，晚于对应 `content/pages/*.json`（12-13 23:21/23:22），且 HTML 内已含新文案、旧文案已消失，说明成品确实是按修正后的源重建的。

---

## 1）`03-gateway` —— skip-auth 触发条件

**判定：PASS**（两段条件已分开，数值全对；另有 2 处措辞级瑕疵，不影响结论）

### 源码事实

**(a) 启动期** — `go/orchestrator/cmd/gateway/main.go:47-64`

```go
47|	var gatewaySkipAuthDefault *bool
48|	if featuresCfg, err := cfg.Load(); err != nil {
49|		logger.Warn("Failed to load feature configuration", zap.Error(err))
50|	} else if featuresCfg != nil && featuresCfg.Gateway.SkipAuth != nil {
51|		gatewaySkipAuthDefault = featuresCfg.Gateway.SkipAuth
52|	}
53|	if envVal := os.Getenv("GATEWAY_SKIP_AUTH"); envVal != "" {
54|		logger.Warn("Environment variable overrides gateway authentication setting",
...
58|	} else if gatewaySkipAuthDefault != nil {
59|		if *gatewaySkipAuthDefault {
60|			_ = os.Setenv("GATEWAY_SKIP_AUTH", "1")
61|		} else {
62|			_ = os.Setenv("GATEWAY_SKIP_AUTH", "0")
63|		}
64|	}
```

- 环境变量非空 → 只打一条 Warn（54-57），**不做归一化、不做校验，值原样留给请求期**；`features.yaml` 的 `gateway.skip_auth` 不再被采用。
- 环境变量为空 → 用 features 默认值回写 `"1"` / `"0"`（60 / 62）。

**(b) 请求期** — `go/orchestrator/cmd/gateway/internal/middleware/auth.go:44,49`

```go
44|		skipAuth := strings.TrimSpace(os.Getenv("GATEWAY_SKIP_AUTH"))
49|		if skipAuth == "1" {
```

严格 `== "1"`（仅前置 TrimSpace），`true` / `yes` / `0` 都不跳。

**(c) ENVIRONMENT 白名单** — 同文件 `52`，拒绝分支 `57`

```go
52|			if env != "development" && env != "dev" && env != "test" {
53|				m.logger.Error("SECURITY WARNING: GATEWAY_SKIP_AUTH enabled in non-development environment", ...
57|				m.sendUnauthorized(w, "Authentication required")
```

白名单恰为 `development` / `dev` / `test`；`env` 为空串时不等于三者中任何一个 → 落拒绝分支（401 + SECURITY WARNING）。

放行分支（`70-93`）确认「伪造身份」而非「清空身份」：默认 `…0002` / `…0001` 两个固定 UUID，`x-user-id` / `x-tenant-id` 可覆盖，`Role: "admin"`、`AuthBypassed: true`。

### 页面文本对照

`content/pages/03-gateway.json` blocks[6]（warn callout，已进入 `03-gateway/index.html`）：

> 启动期和请求期是两段不同的条件。启动时只要 `GATEWAY_SKIP_AUTH` 非空就不再读 `features.yaml` 的 `gateway.skip_auth`（只打一条 Warn），但值原样传下去；请求期只有值严格等于 `1` 才跳过鉴权，`true`／`yes`／`0` 都不跳——`features.yaml` 关掉时 main 会把它写成 `0`，仍然非空却不生效。值等于 `1` 时还要求 `ENVIRONMENT` 是 `development`、`dev` 或 `test`，不满足就按 401 拒绝并打 SECURITY WARNING，`ENVIRONMENT` 为空也落在拒绝分支。放行时不是清空身份，而是伪造一个 admin 上下文（默认固定 UUID，可被 `x-user-id`、`x-tenant-id` 头覆盖）……

逐项对：两段已分开 ✓；「非空 → 不采用 features 值、只 Warn、值原样传」✓；「严格等于 1」✓；「`true`/`yes`/`0` 不跳」✓；「features 关掉写 `0`，非空但不生效」✓；白名单三值 ✓；空 ENVIRONMENT 落拒绝 ✓；401 + SECURITY WARNING ✓。旧说法（「非空就跳过鉴权」）在 JSON 与 HTML 里均已不存在。

### 残留瑕疵（措辞级，不构成 REWORK）

1. 「非空就**不再读** `features.yaml` 的 `gateway.skip_auth`」——`main.go:48` 的 `cfg.Load()` 是无条件执行的，文件仍会被读（失败还会多打一条 `main.go:49` 的 Warn），只是该键的值不再被采用。建议改为「不再采用」。
2. 「只打一条 Warn」——若 `cfg.Load()` 失败，启动期会有两条 Warn（49 与 54）。

---

## 2）`09-cross-cutting` —— 重试表里 `orchestrator_router.go` 的行

**判定：PASS**

### 源码事实（`go/orchestrator/internal/workflows/orchestrator_router.go`）

| 行 | 变量 / 用途 | StartToCloseTimeout | MaximumAttempts |
|---|---|---|---:|
| 47-49 | `emitCtx` —— 全部 `EmitTaskUpdate`（62、203、274…） | `5 * time.Second` | `1` |
| 104-106 | `actx` —— `GetWorkflowConfig`（112）、`DecomposeTaskActivity`（764） | `60 * time.Second` | `3` |
| 1526-1532 | `recommendStrategy` 内 `actx` —— `RecommendWorkflowStrategy`（1534） | `10 * time.Second` | `2` |

原句：

```go
47|	emitCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
48|		StartToCloseTimeout: 5 * time.Second,
49|		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
...
104|	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
105|		StartToCloseTimeout: 60 * time.Second,
106|		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
...
1526|	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
1527|		StartToCloseTimeout: 10 * time.Second,
1528|		RetryPolicy: &temporal.RetryPolicy{
1529|			MaximumAttempts: 2,
```

`DecomposeTaskActivity` 确认用的是 104 那个 `actx`：`764| if err := workflow.ExecuteActivity(actx, constants.DecomposeTaskActivity, ...)`，且 104 与 764 同在 `OrchestratorWorkflow`（35-1246）内，中间无 `actx` 重定义（全文仅 104、1526 两处 `actx :=`，1526 属 `recommendStrategy`）。

### 页面文本对照（`09-cross-cutting.json` blocks[35]）

| 页面行 | 页面值 | 源码 | 结果 |
|---|---|---|---|
| `orchestrator_router.go` 事件发送 | 5 秒 / 1 | 47-49 | ✓ |
| `orchestrator_router.go` 配置读取与 DecomposeTaskActivity | 60 秒 / 3 | 104-106 | ✓ |
| `orchestrator_router.go` recommendStrategy | 10 秒 / 2 | 1526-1532 | ✓ |

旧版那一整行「—/1 失败不重试」在 JSON 与 `09-cross-cutting/index.html` 中均已不存在，HTML 里三条 `<code>orchestrator_router.go</code>` 行齐备。

旁证（同表其余行也仍然对）：`patterns/react.go:70-73` 5 分钟 / 3 ✓；`simple_workflow.go:86-89` 2 分钟 / 2 ✓；`simple_workflow.go:51-53` 5 秒 / 1 ✓。

备注（非缺陷）：该表不是穷举。`orchestrator_router.go` 另有 `413-415` `planCtx` 60 秒/3（`GenerateResearchPlanActivity`）、`1263-1266` `titleOpts` 15 秒/1、`1292-1294` `emitCtx` 5 秒/1、`1543-1545` `metricsCtx` 2 秒/1 未入表；页面未声称穷举，不影响正确性。

---

## 3）`10-tradeoffs` —— 正文手写 `文件:行号`

**判定：PASS**（6 处中 5 处精确命中；1 处偏 1 行，落在紧邻上一行、讲同一条规则的注释上）

页面正文实际有 **7 处**行号引用：6 处带文件名 + 1 处裸 `:525`（承前指 `simple_workflow.go`）。

| # | 页面写的 | 该行实际内容 | 是否命中 |
|---|---|---|---|
| 1 | `service.go:1064` | `case "supervisor":`（`go/orchestrator/internal/server/service.go`，`switch workflowOverride` 分支） | ✅ 命中 |
| 2 | `supervisor_workflow.go:480` | `dagFuture := workflow.ExecuteChildWorkflow(ctx, strategies.DAGWorkflow, strategiesInput)` | ✅ 命中（`strategiesInput` 由 475 行 `convertToStrategiesInput(input)` 生成；`PreplannedDecomposition` 只在 `orchestrator_router.go:870` 被赋值、并由 `1335` 的 `convertToStrategiesInput` 透传，supervisor 这条路两者都不经过，故为 nil，DAG 会二次分解） |
| 3 | `orchestrator_router.go:969` | `// 仅当真正是一次性 task（无 tool、无依赖）且低于阈值时，才按 simple 处理。`（注释行；`needsTools := false` 在 **970**） | ❌ 偏 1 行 |
| 4 | `strategies/dag.go:180` | `needsTools := false` | ✅ 命中 |
| 5 | `supervisor_workflow.go:453` | `needsTools := false` | ✅ 命中 |
| 6 | `simple_workflow.go:368` | `if result.Success {`（其下 369-375 才建 `persistOpts` 并写 `agent_executions`） | ✅ 命中（页面说的「是否写 COMPLETED 行」正是这个门） |
| 7 | 裸 `:525`（= `simple_workflow.go`） | `if !needsSynthesis && !skipSynthesis {` | ✅ 命中 |

唯一未精确命中的是第 3 处。原文：

```go
967|	// 2) Routing rules (simple, cognitive, supervisor, dag)
968|	// Treat as simple ONLY when truly one-shot (no tools, no deps) AND below threshold
969|	// 仅当真正是一次性 task（无 tool、无依赖）且低于阈值时，才按 simple 处理。
970|	needsTools := false
971|	for _, st := range decomp.Subtasks {
```

对照同句的另两处引用（`strategies/dag.go:180`、`supervisor_workflow.go:453` 都精确指向 `needsTools := false` 语句本身），可见作者的约定是「指语句」，故 router 这处应为 **970**。

偏移成因（推断，非作者算错）：`orchestrator_router.go` 的 mtime 是 `2026-12-14 03:02:58`，晚于页面 JSON 的 `2026-12-13 23:21:40`；源码在页面写完后又被编辑（删除了一段 6 行 `/* … */` 批注、新增 SG2 批注），行号随之移动。其余 5 处未受影响。

**应改成什么**：`orchestrator_router.go:969` → `orchestrator_router.go:970`（只改这一个数字，其余 6 处不动）。

---

## 附：本轮未改动任何文件

源码、页面 JSON、构建产物均只读；本报告为唯一新增文件。
