#!/usr/bin/env python3
"""build_bookindex.py — 把书章取证行生成 11 模块页内容源。

输入：study-guide-2/_work/tasks/C.bookindex.p{1,2,3}/1/rows.jsonl
输出：study-guide-2/content/pages/11-book-index.json

只做机械汇总；分类与证据来自取证行，生成器不改写结论。
缺章、重复章、分类非法、证据为空都会报错并拒绝生成。
"""

from __future__ import annotations

import json
import os
import sys

PARTS = [
    ("Part 1", "Agent 与循环", range(1, 3)),
    ("Part 2", "工具、协议与扩展", range(3, 7)),
    ("Part 3", "上下文、记忆与多轮", range(7, 10)),
    ("Part 4", "规划、反思与推理", range(10, 13)),
    ("Part 5", "编排、DAG 与 Swarm", range(13, 17)),
    ("Part 6", "搜索、辩论与研究合成", range(17, 20)),
    ("Part 7", "架构、Temporal 与可观测性", range(20, 23)),
    ("Part 8", "预算、治理、安全与多租户", range(23, 27)),
    ("Part 9", "研究与 Agent 产品形态", range(27, 34)),
    ("Part 10", "Agent Loop 与上下文工程", range(34, 46)),
]

TITLES = {
    1: "Agent 的本质", 2: "ReAct 循环", 3: "工具调用基础", 4: "MCP 协议详解",
    5: "Skills 技能系统", 6: "Hooks 与事件系统", 7: "上下文工程", 8: "记忆架构",
    9: "多轮对话设计", 10: "Planning 模式", 11: "Reflection 模式", 12: "Chain-of-Thought",
    13: "编排基础", 14: "DAG 工作流", 15: "Swarm 模式", 16: "Handoff 机制",
    17: "Tree-of-Thoughts", 18: "Debate 模式", 19: "Research-Synthesis",
    20: "三层架构设计", 21: "Temporal 工作流", 22: "可观测性", 23: "Token 预算控制",
    24: "策略治理", 25: "安全执行", 26: "多租户设计", 27: "Deep Research",
    28: "Computer Use", 29: "Agentic Coding", 30: "Background Agents",
    31: "分层模型策略", 32: "OpenClaw 时代", 33: "Building on the Harness — Kocoro",
    34: "从 DAG 到 Agent Loop", 35: "上下文压缩", 36: "Tool Result 预算与外溢",
    37: "分层压缩", 38: "Deferred Tool Loading 与 Tool Search", 39: "Prompt Cache 稳定性",
    40: "持久化 Agent Loop", 41: "运行中操控 Agent", 42: "Agent 超时与 Watchdog",
    43: "卡循环检测", 44: "并行工具执行", 45: "Computer Use 上下文管理",
}

LABELS = {
    "direct": "有直接实现",
    "partial": "部分对应",
    "concept": "仅概念相关",
    "not_found": "当前检索范围未发现",
    "out_of_scope": "仓库范围外",
}

# 章 → 已存在的阅读步骤。只挂已经生成的页面；没挂的等模块页齐了再补。
# 路径相对 11-book-index/index.html 所在目录。
CHAPTER_LINKS = {
    1: [("../01-architecture/index.html#s2", "跨语言的最后一跳：Rust 交给 Python"), ("../02-traces/simple-task.html#s16", "Python /agent/query 一轮")],
    3: [("../02-traces/tools.html#s4", "模型选出的调用在 Python 串行执行"), ("../08-llm-service/index.html#s5", "工具结果回灌的两条文本")],
    6: [("../06-activities/index.html#s4", "事件发送不看成败")],
    7: [("../09-cross-cutting/index.html#s1", "历史窗口按条数尾部切片")],
    8: [("../09-cross-cutting/index.html#s2", "三路记忆合并后只留十条")],
    9: [("../09-cross-cutting/index.html#s1", "历史窗口按条数尾部切片"), ("../02-traces/simple-task.html#s10", "Activity 合并请求与会话 context")],
    10: [("../05-workflows/index.html#s4", "预设计划拷贝，缺失才分解"), ("../02-traces/dag.html#s1", "DAG 复用预设计划")],
    13: [("../05-workflows/index.html#s1", "选路第一道：形状与阈值"), ("../02-traces/simple-task.html#s7", "谁决定走 Simple：三种入口")],
    14: [("../05-workflows/index.html#s5", "三路执行器：有依赖就 hybrid"), ("../02-traces/dag.html#s4", "失败子任务标完成、不写结果")],
    15: [("../02-traces/swarm.html#s1", "每轮只推进「一步」"), ("../02-traces/swarm.html#s3", "完成数达到预期才收口")],
    16: [("../02-traces/simple-task.html#s8", "父子流程的事件归属"), ("../04-orchestrator/index.html#s3", "TaskInput 整包成型")],
    19: [("../02-traces/research.html#s5", "合成是最后一道，不是可选的"), ("../02-traces/research.html#s4", "覆盖度评估决定要不要再来一轮")],
    20: [("../01-architecture/index.html#s2", "跨语言的最后一跳：Rust 交给 Python")],
    21: [("../02-traces/simple-task.html#s4", "执行交给 Temporal：接受不等于开始"), ("../02-traces/simple-task.html#s9", "发起 Activity 与 .Get 等待")],
    22: [("../09-cross-cutting/index.html#s5", "事件顺序号来自一次 INCR"), ("../09-cross-cutting/index.html#s3", "事件队列满了就丢")],
    23: [("../06-activities/index.html#s3", "预算超了是截断，不是拒绝"), ("../09-cross-cutting/index.html#s4", "幂等键带 attempt 的记账")],
    25: [("../07-agent-core/index.html#s5", "enforcer 包的是整段执行")],
    27: [("../02-traces/research.html#s4", "覆盖度评估决定要不要再来一轮"), ("../02-traces/research.html#s2", "迭代上限是「补查几轮」")],
    30: [("../04-orchestrator/index.html#s6", "启动、落库、看门狗是三件事"), ("../02-traces/simple-task.html#s6", "提交后起 goroutine 盯执行")],
    34: [("../05-workflows/index.html#s5", "三路执行器：有依赖就 hybrid"), ("../02-traces/swarm.html#s1", "每轮只推进「一步」")],
    36: [("../08-llm-service/index.html#s4", "三个进程内预算计数器，判在执行之后")],
    37: [("../09-cross-cutting/index.html#s1", "提交侧：窗口按条数裁剪"), ("../09-cross-cutting/index.html#s2", "记忆侧：合并后硬截十条")],
    40: [("../02-traces/swarm.html#s1", "每轮只推进「一步」，状态留在 workflow")],
    41: [("../05-workflows/index.html#s6", "检查点先判断取消，再决定是否等待恢复"), ("../09-cross-cutting/index.html#s6", "库里 PAUSED 时任务可能还在跑")],
    42: [("../07-agent-core/index.html#s5", "enforcer 的整体超时"), ("../04-orchestrator/index.html#s6", "看门狗只补终态")],
    44: [("../02-traces/tools.html#s4", "模型选出的调用在 Python 串行执行")],
}


def load_rows(root):
    rows = {}
    problems = []
    for part in (1, 2, 3):
        p = os.path.join(root, "study-guide-2", "_work", "tasks", "C.bookindex.p%d" % part, "1", "rows.jsonl")
        if not os.path.exists(p):
            problems.append({"part": part, "error": "ROWS_MISSING", "path": p})
            continue
        for ln in open(p, encoding="utf-8"):
            ln = ln.strip()
            if not ln:
                continue
            try:
                r = json.loads(ln)
            except Exception as e:
                problems.append({"part": part, "error": "BAD_JSON", "detail": str(e), "line": ln[:80]})
                continue
            ch = r.get("chapter")
            if ch in rows:
                problems.append({"part": part, "error": "DUPLICATE_CHAPTER", "chapter": ch})
                continue
            if r.get("class") not in LABELS:
                problems.append({"part": part, "error": "BAD_CLASS", "chapter": ch, "class": r.get("class")})
                continue
            if not r.get("evidence"):
                problems.append({"part": part, "error": "NO_EVIDENCE", "chapter": ch})
                continue
            rows[ch] = r
    missing = [c for c in range(1, 46) if c not in rows]
    if missing:
        problems.append({"error": "MISSING_CHAPTERS", "chapters": missing})
    return rows, problems


def _links_for(chapter):
    links = CHAPTER_LINKS.get(chapter) or []
    if not links:
        return ""
    parts = ["[%s](%s)" % (label, href) for href, label in links]
    return "可直达：" + "；".join(parts) + "。"


def table_for(chapters, rows):
    out_rows = []
    for c in chapters:
        r = rows[c]
        routes = "；".join(r.get("routes") or []) or "—"
        ev = r.get("evidence") or []
        ev_text = "；".join(ev[:2])
        if len(ev) > 2:
            ev_text += "；另 %d 条" % (len(ev) - 2)
        out_rows.append([
            "**%02d** %s" % (c, TITLES[c]),
            LABELS[r["class"]],
            r.get("mechanisms") or "",
            (r.get("diff") or "") + ("（路线：%s）" % routes if routes != "—" else ""),
            _links_for(c) + ev_text,
        ])
    return out_rows


def build(root):
    rows, problems = load_rows(root)
    if problems:
        print(json.dumps({"ok": False, "problems": problems}, ensure_ascii=False, indent=2))
        return 1

    counts = {k: sum(1 for r in rows.values() if r["class"] == k) for k in LABELS}
    blocks = [
        {"type": "callout", "variant": "key", "title": "这张表怎么用",
         "text": "先按你手上的问题找章，再看「本地机制」与「相符或差异」：一致的地方给出可跳转的实现，不一致的地方直接写清差在哪。这里的分类只说明仓库里能做到什么程度，不评价原书。"},
        {"type": "table", "head": ["对应程度", "含义"], "rows": [
            ["有直接实现", "能指到具体 workflow、activity、函数或配置，行为与章节主题一致"],
            ["部分对应", "只覆盖章节的一部分，或只在某条路径生效；差异写在同行的「相符或差异」里"],
            ["仅概念相关", "仓库里有同主题的代码，但不是章节描述的那种机制"],
            ["当前检索范围未发现", "已按列出的范围检索；不等于仓库永远没有"],
            ["仓库范围外", "属于外部产品、生态或部署环境，本仓库不承载"],
        ]},
        {"type": "p", "text": "本次统计：有直接实现 %d 章，部分对应 %d 章，仅概念相关 %d 章，当前检索范围未发现 %d 章，仓库范围外 %d 章。" % (
            counts["direct"], counts["partial"], counts["concept"], counts["not_found"], counts["out_of_scope"])},
    ]

    for part_name, part_title, rng in PARTS:
        blocks.append({"type": "h2", "text": "%s · %s" % (part_name, part_title)})
        blocks.append({
            "type": "table",
            "head": ["章", "对应程度", "本地机制", "相符或差异（含适用路线）", "依据"],
            "rows": table_for(list(rng), rows),
            "caption": "依据列是取证时命中的仓库相对路径与符号；行号会随代码移动，需要定位时用模块页的双入口。",
        })

    page = {
        "id": "11-book-index",
        "path": "study-guide-2/11-book-index/index.html",
        "module": "11",
        "nav_order": 10,
        "nav_title": "11 原书索引",
        "title": "原书 45 章反查：本地实现到哪一步",
        "lede": "这张表按原书章节反查本地代码：哪一章有直接实现、哪一章只对上一部分、哪一章在这个仓库里找不到。它是索引，不是 45 篇读书笔记。",
        "crumbs": [["首页", "study-guide-2/index.html"], ["原书索引", None]],
        "prev": None,
        "next": None,
        "blocks": blocks,
    }
    out = os.path.join(root, "study-guide-2", "content", "pages", "11-book-index.json")
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(page, f, ensure_ascii=False, indent=2)
        f.write("\n")
    print(json.dumps({"ok": True, "chapters": len(rows), "counts": counts,
                      "page": os.path.relpath(out, root).replace("\\", "/")},
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(build(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))
