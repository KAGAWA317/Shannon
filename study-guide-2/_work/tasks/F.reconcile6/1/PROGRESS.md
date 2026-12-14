# F.reconcile6 — 进度

任务：承接 `F.reconcile.P5/1/PROGRESS.md`，以 `F.legacy.plan/1/blocks.jsonl` 的 47 个 `rewrite` 为准，逐条对照当前 Go 实现，判定 `resolved_by`（真实 SG2 ID）/ `dropped`（明确理由）/ `gap`（缺失决策，给就地批注建议）。只评这 47 条，不重新删块，不重复评纯删项。

## 边界

- 只写 `study-guide-2/_work/tasks/F.reconcile6/1/`。
- 不改源码、页面、共享清单；不启服务、不安装、不联网；Git 只读。
- 每条结论回到当前文件的语句核对，不凭块标题推断。

## 冻结输入（已核）

- HEAD `cf77a039`；快照 `_work/reports/R6/input.json`（2026-12-13T01:10:10+08:00）。
- 五个目标文件当前 SHA-256 与 R6 快照逐一致：

| 文件 | SHA-256（前 8/后 4） | 一致 |
|---|---|---|
| `go/orchestrator/cmd/gateway/internal/handlers/task.go` | `1890b7e7…bb89` | 是 |
| `go/orchestrator/cmd/gateway/main.go` | `1bbbf023…ef70` | 是 |
| `go/orchestrator/internal/registry/registry.go` | `73b21f32…26c6` | 是 |
| `go/orchestrator/internal/server/service.go` | `be0433af…2d5d` | 是 |
| `go/orchestrator/internal/workflows/orchestrator_router.go` | `d8ba3b49…1189` | 是 |

- `blocks.jsonl` 114 行：`delete` 67、`rewrite` 47。本任务只评 47 个 rewrite。
- 47 个 `fingerprint_exact` 在当前五个文件中全部不存在；47 个计划 `note_id` 也都不在源码中（P5 已核，本轮复核一致）。

## 判定口径

- `resolved_by`：现有真实 SG2 批注（任意文件）已经覆盖同一决策，给出 ID 与行号。
- `dropped`：计划文本的核心断言与当前落点不符；或同一决策已在页面正文/表格、未删的旧教学块中以同等具体度写明，再加会重复；或并入相邻批注。
- `gap`：以上都不成立，且该决策符合 §7.1（不明显的前置条件、生命周期、跨层语义、错误后还能不能继续、看似相同却不同的状态）。每条给出 `note_id`、前后锚点原文、缩进与两到三行白话草稿。

## 清单

| # | 项 | 状态 |
|---|---|---|
| 1 | 建目录、落 PROGRESS.md | 完成 |
| 2 | 复核冻结输入与 47 条 rewrite 指纹 | 完成 |
| 3 | task.go 13 条逐条核当前源码 | 完成（6 gap / 6 dropped / 1 resolved_by） |
| 4 | main.go 2 条 | 完成（1 gap / 1 dropped） |
| 5 | registry.go 2 条 | 完成（1 gap / 1 dropped） |
| 6 | service.go 14 条 | 完成（6 gap / 3 dropped / 5 resolved_by） |
| 7 | orchestrator_router.go 16 条 | 完成（7 gap / 8 dropped / 1 resolved_by） |
| 8 | `reconciliation.jsonl`（按文件分批追加，47 行） | 完成 |
| 9 | `SUMMARY.md` | 完成 |

## 校验记录

- 47 行与计划 47 个 rewrite 的 `note_id`、`file`、`line_start/line_end` 逐条一致，无缺、无重、无多。
- 21 条 gap 的 `anchor_before` 在目标文件唯一匹配；`anchor_after` 紧跟其后（脚本逐条验证）。
- 122 条 `evidence.quote` 全部是对应文件/页面当前文本的原文子串；代码类证据的首行号与引文对应。
- 建议 `note_id` 21 个互不重复，且都不与现有 129 个 SG2 ID 冲突。

## 已确认事实（滚动）

- 五个目标文件已无 `[CHnn]` 旧块（`grep -c` 均为 0）；但 `internal/skills/{models,registry,loader,paths}.go`、`python/.../api/agent.py`、`workflows/middleware_approval.go` 等文件仍有旧块，部分决策原样留在那里。
- 当前五个文件的 SG2 批注共 26 条：task.go 6、main.go 1、registry.go 3、service.go 11、orchestrator_router.go 5。
- 页面侧 `content/pages/*.json` 已覆盖不少决策（03 页提交/错误映射、04 页启动/落库、05 页 17 道闸门、11 页书章映射），判定 dropped 时逐条给出页面位置。
