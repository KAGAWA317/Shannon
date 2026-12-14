# C.bookindex.p2 — 原书 16–30 章 → 本地实现对应表

任务：为原书第 16–30 章逐章建立本地实现对应表（分类 / 机制 / 证据 / 路线 / 差异 / 置信度）。
约束：只读仓库，不改源码，不 Git 写，不联网，不启服务。

## 章节名单
16 Handoff 机制；17 Tree-of-Thoughts；18 Debate 模式；19 Research-Synthesis；20 三层架构设计；
21 Temporal 工作流；22 可观测性；23 Token 预算控制；24 策略治理；25 安全执行；26 多租户设计；
27 Deep Research；28 Computer Use；29 Agentic Coding；30 Background Agents。

## 分类定义
- direct：本地有同名/同职责的完整实现，链路可追。
- partial：有部分对应（某个子机制存在，或只在一层实现）。
- concept：只有概念/命名/文档痕迹，无实现链路。
- not_found：搜过但没有命中。
- out_of_scope：原书讲的是别的东西（云端产品/非本仓库范畴）。

## 进度
- [x] 建目录 + PROGRESS.md
- [x] 读六个 C 组 SUMMARY.md（activities.structure / workflows.route / orchestrator.core / gateway.route / python.llm / rust.core / simple.module）
- [x] 全仓 rg 关键词：handoff / delegation / tot / tree_of_thought / debate / consensus / research / synthesis /
      temporal / GetVersion / observability / metrics / tracing / event_logs / budget / policy / opa / sandbox /
      wasi / enforcement / tenant / deep_research / computer.use / browser / coding / daemon / watchAndPersist
- [x] 旧 `[CHnn]` 批注作为线索盘点（CH16–CH30），逐条打开源码复核，未直接采信旧批注结论
- [x] 逐章亲自打开命中文件，记录符号级证据
- [x] rows.jsonl 15 行（16–30）
- [x] 证据校验：15 行 schema 通过；所有文件路径存在；每个 `::符号` 末段均在该文件中命中（100 条证据，0 失败）
- [x] SUMMARY.md

## 复核脚本
```bash
python - <<'PY'
import json,os
p="study-guide-2/_work/tasks/C.bookindex.p2/1/rows.jsonl"
rows=[json.loads(l) for l in open(p,encoding="utf-8")]
print(len(rows),[r["chapter"] for r in rows])
for r in rows:
    for e in r["evidence"]:
        path,sym=e.split("::",1); assert os.path.exists(path), path
PY
```
