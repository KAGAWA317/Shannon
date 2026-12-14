# B6 历史删除批次审计 — PROGRESS

任务：回查 study-guide-2 历史上所有 remove_block 批次，判断是否有知识丢失 / 误删非注释行。
纪律：只读源码与 changes/；只写本目录。

## 步骤

- [x] 1. 摸清 applied.json / plan.json 结构
  - `changes/*/applied.json`：158 个为文件，8 个误建成目录（内部再套 `<batch>/applied.json`）→ 共 174 个回执。
  - applied steps 只有 `status: REMOVE/INSERT` + bytes/sha，**没有原文**；plan.json 的 `remove_block` op 才有 `fingerprint`（整块原文）+ `reason`。
  - plan 侧合计 `remove_block` 633 / `insert_note` 357；applied 侧 `REMOVE` 490 / `INSERT` 221 / `ALREADY_APPLIED` 5。
- [x] 2. 建全量索引：batch → {plan ops, applied steps, files}（162 批 applied 与 plan 逐条同序对齐）
- [x] 3. 逐批统计 删除块数 / 配套插入数 → 77 个有删除的批次，同批插入恒为 0
- [x] 4. 每个被删块回查当前源码 SG2 → covered 173 / uncertain 65 / missing 157
- [x] 5. 非注释行误删检查 → 2437 行删除全部在注释内，非注释 0
- [x] 6. 产出 deletion-audit.jsonl（395 块 + 22 问题）/ REPORT.md

## 完成结论

- 批次 185；有删除 77 批；同批插入恒为 0（插入在 85 个 R8i*/R8sv* 批次单独做，共 221 条）。
- 删除回执 490 次 → 去重 395 个唯一块（95 组重复删除）。
- 缺口集中在 C-legacy-*（122 块，missing 81）与 R8-ch-*（128 块，missing 73 / uncertain 45）；R8d*（先插后删）143 块，136 covered。
- 误删普通注释：11 块把双语普通注释圈进 fingerprint，实际删 28 行（git diff 逐条确认）。
- 高危计划：R8-ch-del1 的 fingerprint 跨过 `*/` 圈入 398 行真实代码；该批无回执，未执行。
- 回执不实：10 处 status=REMOVE 但块仍在源码（缩进导致未匹配）。
- 未改动 changes/ 与源码（该目录本身是 untracked 历史产物）。

## 环境备注
- Windows + git-bash；python 可用。
- `changes/C-legacy-*` 与 `P5-density-52`、`P5b-wf-final` 的 applied.json 是目录（历史脚本 bug），读取时需下钻一层。
