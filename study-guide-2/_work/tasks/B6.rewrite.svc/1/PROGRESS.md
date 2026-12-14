# B6.rewrite.svc/1 — go/internal 服务层旧块改写

范围：`go/orchestrator/internal/{budget,metrics,auth,circuitbreaker,session,vectordb,skills}/`
只读源码，产出 `draft.jsonl`（SG2 批注正文草稿）。

## 输入
`_work/reports/legacy-blocks.jsonl` → 过滤 `classification=='rewrite'` 且 path 命中上述 7 个目录：**77 块**，13 个文件。

| 文件 | 块数 |
|---|---|
| auth/jwt.go | 3 |
| auth/middleware.go | 8 |
| budget/manager.go | 11 |
| circuitbreaker/circuit_breaker.go | 6 |
| metrics/metrics.go | 11 |
| session/manager.go | 6 |
| skills/loader.go | 5 |
| skills/models.go | 4 |
| skills/paths.go | 4 |
| skills/registry.go | 7 |
| vectordb/client.go | 6 |
| vectordb/search.go | 4 |
| vectordb/validation.go | 2 |

## 进度
- [x] 过滤 + 汇总 facts 到 `_review.txt`
- [ ] 逐文件回源码核对 facts（数值型断言优先：默认值/超时/上限/TTL/桶大小/降级）
- [ ] 写 draft.jsonl（每块 2–3 行，≤230 字符）
- [ ] 自检：ID 唯一、续行无 `[SG2:`、字符数、禁用词

## 规则备忘
- note_id 统一 `go6.` 前缀；首行自带 ID，续行不写 `[SG2:`。
- 每条 ≤230 字符；禁「赋能/抓手/闭环/收敛/兜底/多维信号/自适应/解耦」。
- 不写「下一站/第几步/旧行号/HTML 路径」。
- facts 与代码不符时以代码为准，在 `note` 里说明。
