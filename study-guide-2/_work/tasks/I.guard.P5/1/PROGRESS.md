# I.guard.P5 — 38 个已改源码文件的内容保护与批注位置独立审校

- 任务：`I.guard.P5`，尝试 1，角色 I（独立审校，未参与编写）
- 仓库：`D:/F/ZedProjects/Shannon`，分支 `study/reading-guide`，HEAD `cf77a039`（只读 git）
- 审校对象：工作树中 `git diff` 显示的 **38 个已改源文件**（+273 / −749），即截至批次 `P5-density-52` 的全部源码改动
- 保护基线：`_work/baseline.json`（启动干净树）＋ `_work/RESUME.md` 声明的“38 文件当前状态为新基线”
- 产物目录：`study-guide-2/_work/tasks/I.guard.P5/1/`（本目录，唯一写入范围）
- 约束：不改源码、不改共享文件、不联网、不安装、不启服务、不读凭据、不做 Git 写

## 检查项与状态

| # | 检查 | 状态 |
|---|---|---|
| 0 | 建目录 / 落 PROGRESS.md | DONE |
| 1 | 盘点 38 文件、HEAD 与工作树双侧 hash / 行尾 / BOM / 文件尾换行 | RUNNING |
| 2 | 逐文件行级差异分解：删除段、插入段 | PENDING |
| 3 | 删除段对照 `changes/*/plan.json` 的旧块删除指纹（含未记录删除） | PENDING |
| 4 | 插入段对照已记录 `insert_note` 计划（含未记录插入、重复 ID） | PENDING |
| 5 | 等价证明：HEAD 去掉已删段 == 当前去掉已插段（逐字节） | PENDING |
| 6 | 批注位置：缩进是否与锚点一致（重复缩进） | PENDING |
| 7 | 批注位置：是否插在表达式/续行/文档与声明之间 | PENDING |
| 8 | 旧块堆叠：SG2 块是否直接压在残留旧块上、是否有残片 | PENDING |
| 9 | 语言层校验：Go 词法/AST、Python AST、Rust 词法（未编译） | PENDING |
| 10 | 计划 hash 链是否闭合（最后一笔 new_sha256 == 当前 hash） | PENDING |
| 11 | 产出 `issues.jsonl`、`evidence.json`、`REPORT.md` | PENDING |

## 进度日志

- 23:55 读取 `brief.md` v2、总控 Prompt §7/§11、`baseline.json`、`RESUME.md`、`state.json`、`legacy-blocks.md`。
- 23:58 确认 `git diff --numstat`：38 文件，+273 / −749；`changes/` 下 6 个 C-legacy 批、13 个 P2/P4/P5 插入批。
- 00:05 记录一个记录层缺陷：`changes/C-legacy-*/applied.json` 与 `changes/P5-density-52/applied.json` 实际是**目录**，真日志在 `<batch>/applied.json/<batch>/applied.json`，与 §12 约定的路径不一致。
- 00:10 写 `verify_guard.py`（可重跑；只读 git + 只读文件，输出 evidence/summary JSON）。

## 复验方式

```bash
cd /d/F/ZedProjects/Shannon
python study-guide-2/_work/tasks/I.guard.P5/1/verify_guard.py
```
