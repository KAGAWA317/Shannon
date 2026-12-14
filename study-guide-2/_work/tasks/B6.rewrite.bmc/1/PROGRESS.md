# B6.rewrite.bmc — SG2 批注草稿

范围：`go/orchestrator/internal/budget/`(11)、`metrics/`(11)、`circuitbreaker/`(6)，共 28 块（全为 classification=rewrite）。

## 状态

- 已写：28/28
- 每条 note 2–3 行，首行带 `[SG2:go6.<短名>]`，续行无 ID；最长行 147 字符（上限 230）
- 全部 source_checked=true；数值断言逐条回源码核对

## 落点

| 目录 | 块数 | note_id 前缀 |
|---|---|---|
| budget | 11 | go6.budget.* |
| circuitbreaker | 6 | go6.cb.* |
| metrics | 11 | go6.metrics.* |

## 与 facts 的差异（已按源码改正）

- `go6.budget.precheck`：facts 写「四个标识」，实际签名是 ctx + user/session/task + estimatedTokens。
- `go6.budget.threshold-event`：facts 写事件四个字段，实际 payload 六个（多 level、budget_type）；流的保留量补为 256 条 / 24h。
- `go6.budget.record-usage`：补幂等 TTL = 1h（manager.go:189）。
- `go6.budget.backpressure`：补阈值 0.8 与上限 5000ms、五档具体数值。
- `go6.metrics.completed`：facts 的 mode 枚举不准，完成侧只有 standard/simple/complex。
- `go6.metrics.tier-map`：补 401、`?tier=` 过滤、按 tier+priority 排序、缺省 medium。
- `go6.metrics.catalog`：「六十多个」精确为 64。
- 去掉 facts 里「下一站 / 旧行号」表述，改为讲跨边界字段与失败分支。

## 未决

- `go6.metrics.drift` 与 `go6.metrics.drift-guard` 都指出 `RecordTierDrift` 无调用点（另发现 `RecordModelTierSelection` 同样无调用点），是否算「指标未接线」需总控决定是否单开一条。
