# I.guard.P5b — 5 个 Workflow 文件 P5b / R-indent-fix 逐字节逆向等价与注释边界独立核验

- 任务：`I.guard.P5b`，尝试 1，角色 I（独立审校，未参与编写、未参与应用）
- 仓库：`D:/F/ZedProjects/Shannon`，分支 `study/reading-guide`，HEAD `cf77a039`（只读 git）
- 写入范围：仅本目录 `study-guide-2/_work/tasks/I.guard.P5b/1/`
- 约束：不改源码、不改共享文件、不联网、不安装、不启服务、不跑业务、不写 Git、不读凭据
- 核验对象：
  1. 批次 `P5b-wf-final`：5 个 Workflow 文件、11 条插入、22 行 SG2 批注
  2. 批次 `R-indent-fix`：同 5 文件、26 行行首空白改写（其中 22 行是 P5b 批注，4 行是既有批注）
  3. `rust/agent-core/src/grpc_server.rs:614` 旧注释相对 P5 快照的漂移（只读核实，不修）
- 只读输入：`_work/changes/P5b-wf-final/{plan.json,plan-resolved.json,P5b-wf-final/applied.json}`、`_work/changes/P5b-wf-final/applied.json/`（误建目录）、`_work/changes/R-indent-fix/applied.json`、`_work/reports/P5-recovery/snapshot.json`

## 检查项与状态

| # | 检查 | 状态 |
|---|---|---|
| 0 | 读 brief v2、总控 §2/7/11，建目录、落 PROGRESS.md | DONE |
| 1 | 记录层盘点：外层 applied.json 目录 / 空回执 / 真回执 / 各副本 hash | RUNNING |
| 2 | P5b 计划链：plan / plan-resolved / applied 的 11 op 字段与 hash 链 | PENDING |
| 3 | R-indent-fix 记录：5 文件 before/after、26 行 from/to | PENDING |
| 4 | 精确字节逆变换：当前 → 逆 R-indent → 逆 P5b 插入 → 基线 hash | PENDING |
| 5 | 正向重放：基线 → 逐 op 插入（逐 op hash）→ R-indent → 当前 hash | PENDING |
| 6 | 注释边界：2 行块、ID 唯一、缩进=锚点、紧贴锚点语句、非行尾 | PENDING |
| 7 | 插入位置语义：是否在表达式/续行/文档与声明之间 | PENDING |
| 8 | Go 词法/AST 补充校验（不编译、不联网） | PENDING |
| 9 | Rust 漂移：HEAD+P4-G.rust+P5-density-52 重建 P5 快照 hash；精确 diff | PENDING |
| 10 | snapshot.json 自哈希 8ae635ea 的语义核验 | PENDING |
| 11 | 产出 evidence.jsonl / issues.jsonl / REPORT.md | PENDING |

## 进度日志

- 00:45 读 brief v2、总控 §2/7/11；确认 5 文件当前 hash 与 R-indent-fix after 一致；确认 `P5b-wf-final/applied.json` 是**目录**，内含空回执（steps=0）与 plan-resolved 副本；真回执在 `P5b-wf-final/P5b-wf-final/applied.json`（11 步，00:18:55）。
- 00:50 确认 P5-recovery 快照中 dag/research/swarm 三个 hash 与 P5b 的 before 一致；template/wrappers 不在快照清单，基线用 P5b 计划 before hash，另与 HEAD 比对。
- 00:55 发现 grpc_server.rs 当前 hash 46b28c9a 与快照 f557d94c 不同；git diff 定位到第 614 行旧 `[CH02][!坑点]` 注释一处字符改动（个→种），mtime 00:25:53 晚于 P5b/R-indent-fix；I.simple.restart 已登记现象但未定源。

## 复验方式

```bash
cd /d/F/ZedProjects/Shannon
python study-guide-2/_work/tasks/I.guard.P5b/1/verify_p5b.py
```
