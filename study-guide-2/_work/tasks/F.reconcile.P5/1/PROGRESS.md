# F.reconcile.P5 — 进度

任务：把 `_work/tasks/F.legacy.plan/1/blocks.jsonl` 中原计划标为 `rewrite` 的块，逐条对照**当前工作树实现**与 SG2（源码批注 + 页面），判定「已被谁承接 / 可弃 / 真实缺口」，并为确有价值且未覆盖的决定给出合规插入点与白话草稿。

## 边界

- 只写 `study-guide-2/_work/tasks/F.reconcile.P5/1/`。
- 不改源码、页面、共享清单；不启服务、不安装、不联网、不读凭据；Git 只读。
- 不凭块标题推断，每条都回到当前文件里的语句核对。

## 冻结输入

- HEAD `cf77a039`，brief v3（2026-12-13）。
- 冻结快照：`_work/reports/P5b-recovery/snapshot-25.json`（2026-12-13T00:58:56+08:00）。
- 五个目标文件当前 SHA-256 与快照逐一致（已核，见下表）。

| 文件 | 快照 SHA-256 | 当前一致 |
|---|---|---|
| `go/orchestrator/cmd/gateway/internal/handlers/task.go` | `1890b7e7…bb89` | 是 |
| `go/orchestrator/cmd/gateway/main.go` | `1bbbf023…ef70` | 是 |
| `go/orchestrator/internal/registry/registry.go` | `73b21f32…26c6` | 是 |
| `go/orchestrator/internal/server/service.go` | `be0433af…2d5d` | 是 |
| `go/orchestrator/internal/workflows/orchestrator_router.go` | `d8ba3b49…1189` | 是 |

## 清单

| # | 项 | 状态 |
|---|---|---|
| 1 | 建目录、落 PROGRESS.md | 完成 |
| 2 | 核 47 个 rewrite 块：指纹是否已消失、note_id 是否已存在 | 完成（47/47 已删除，0 个 note_id 存在） |
| 3 | 查明删除来源（哪个批次、只删未重写） | 完成（C-legacy-{task,main,registry,service,router} 的 REMOVE 批次） |
| 4 | task.go 13 条逐条核当前源码 | 进行中 |
| 5 | main.go 2 条 | 待做 |
| 6 | registry.go 2 条 | 待做 |
| 7 | service.go 14 条 | 待做 |
| 8 | orchestrator_router.go 16 条 | 待做 |
| 9 | 写 reconciliation.jsonl（按文件分批追加） | 待做 |
| 10 | 写 SUMMARY.md | 待做 |

## 已确认事实（滚动记录）

- `blocks.jsonl` 共 114 行：`delete` 67、`rewrite` 47。
- 47 个 rewrite 的 `fingerprint_exact` 在当前五个文件中**全部不存在**；47 个计划 `note_id` 也**全部不存在**于源码。
- 删除来源：`_work/changes/C-legacy-task|main|registry|service|router/plan-resolved.json` 记录的是 `REMOVE` 操作（只删，无 INSERT），即旧计划被「只删不重写」的批次取代。
- 页面侧 `content/notes.json` 未引用这 47 个 ID，因此不存在因缺失批注而断链的按钮。
