# SG2 v4 接续

最近记录 2026-12-14T06:38:52+08:00。本文件只写当前真实状态，不写计划。

## 实数（全部实测）

| 项 | 值 |
|---|---|
| SG2 批注 | **907** 条唯一 ID（行数=ID数，无重复） |
| 批注质量 | 含禁用词 **0**、超 3 行 **0** |
| 决定覆盖 | **143/143**，无 review **0** |
| 旧块处置 | 659 条 = rewrite 539 / delete 98 / reuse 13 / not_legacy 9；待核 **0**；rewrite 无 landing **0** |
| rewrite 承接强度 | 1:1 精确 33 + 同/跨文件定注 10 + 批次级候选 496 |
| 源码 `[CHnn]` | **9** 处，全在字符串/docstring 内（§7.2 误报，已配承接批注） |
| 目标校验 | 171/171、157 notes、0 重复 |
| 页面 | 18 页 / 101 步 / 144 唯一位置 / 202 目标 / **0 error 0 warning** |
| 用例 | **61/61**（60/60 为上一轮快照；新增 61 号 Zed 路径回环用例后以 DONE 为准） |
| 业务逻辑零改动 | `comment_only=140 needs_review=0`；两口径 diff 同为 `+2467/−6513` |
| 文档绑定 | Go/Python/Rust 均 0 处 SG2 混进声明文档组 |
| Zed 真点 | **21 次 / 10 组，PASS 21 FAIL 0** |

## 已完成的最近一轮（防重复劳动）

- 5 处 `[SG2:]` 混进 Go 声明文档组（signals.go ×2、types.go ×3）已移到原生文档之前 + 空行隔开
- 三次行尾翻转已按 HEAD 行尾复原（9 + 2 个纯 LF 文件）
- 26 行普通中英注释已恢复，丢失数归零
- 56 条被 `-del` 批次连带删掉的批注已写回（851→907）
- 书章 45 章全部核过，11 处描述与源码不符已改；统计行 30/14/1 与逐行一致
- 三页 REWORK（03-gateway / 09-cross-cutting / 10-tradeoffs）已由独立复验员判定 **PASS**，残留的 `orchestrator_router.go:969` 已改 970 并重建
- 浏览器视觉 6 项（明暗 / 窄屏 / 长路径 / 键盘焦点 / SVG 越界 / 复制回退）实测通过

## 已知的、不该再动的三处保留

1. 9 处 `[CHnn]` 在 SQL 字符串 / 模型提示词 / docstring 内 —— 删了会改程序行为
2. 496 条改写的承接是**批次级**证据（回执无 `block_id`）——`landing_rule` 已写明强度，不要伪造成 1:1
3. 202 个链接中 Zed 实点 21 个 —— 不要声称全部点过

## 复跑命令

```bash
python study-guide-2/tools/guide.py verify-targets \
  --targets study-guide-2/content/targets.json \
  --notes study-guide-2/content/notes.json --strict \
  --out study-guide-2/_work/targets-report.json
python study-guide-2/tools/guide.py build
python study-guide-2/tools/guide.py check-html
python study-guide-2/tools/guide.py test
```
