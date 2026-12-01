#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""build_interview_html.py — 把 interview-build/fragments/*.html 拼成单页面试手册。

  python3 build_interview_html.py            # 拼装 + 全部硬检 + 截图冒烟
  python3 build_interview_html.py --check-only
  python3 build_interview_html.py --no-browser

复用 study-guide/build/stitch_and_check.py 的词法器与渲染器（tok-* 高亮 + 不可选中行号栏），
不重复实现高亮。产出 study-guide/interview-compromises.html 与 interview-build/check_report.json。
"""
import argparse
import html
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]          # IdeaProjects/Shannon
SG = ROOT / "study-guide"
BUILD = SG / "build"

sys.path.insert(0, str(BUILD))
import stitch_and_check as sc  # noqa: E402  （复用 highlight / render_code / transform_code）

OUT = SG / "interview-compromises.html"
FRAG = HERE / "fragments"
FIND = HERE / "findings"
CSS = [BUILD / "common.css", HERE / "interview.css"]
REPORT = HERE / "check_report.json"

DOMAINS = ["A", "B", "C", "D", "E", "F"]
DOMAIN_TITLES = {
    "A": "任务编排与状态持久化",
    "B": "Agent 核心循环与推理模式",
    "C": "工具调用与外部协议",
    "D": "上下文工程与记忆架构",
    "E": "流式事件与人机交互",
    "F": "预算控制、安全策略与超时治理",
}
JARGON = ["三态坍缩", "读模型", "真源", "语义流失", "把布尔当三态用", "降级成文本",
          "省了重试丢了语义", "视图漂移", "协议裸奔", "伪协议", "幂等语义缺失",
          "坍缩", "心智模型", "赋能", "闭环打通"]

ZED_RE = re.compile(r'<a class="zed-link" href="zed://file/([^"]+?):(\d+)">')
ABS = "Users/kristifler/IdeaProjects/Shannon/"


# ---------------- 拼装 ----------------
def read_css():
    return "\n\n".join(p.read_text(encoding="utf-8") for p in CSS)


def frag(name):
    p = FRAG / name
    if not p.exists():
        raise SystemExit("缺少片段：%s" % p)
    return p.read_text(encoding="utf-8")


def page(body):
    return """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Shannon 架构妥协面试手册 · 22 条高频追问</title>
<style>
%s
</style>
</head>
<body>
<main class="page iv-page">
%s
<footer class="foot">Shannon 架构妥协面试手册 · 所有行号对应当前工作区源码 · 单页离线</footer>
</main>
</body>
</html>
""" % (read_css(), body)


def build():
    parts = [frag("00_header_overview.html")]
    for d in DOMAINS:
        parts.append(frag("domain_%s.html" % d))
    body = "\n".join(parts)
    body = sc.repo_relative_copy_paths(sc.transform_code(body))
    # 复制路径只显示相对路径，zed href 保持绝对路径
    OUT.write_text(page(body), encoding="utf-8")
    return OUT


# ---------------- 校验 ----------------
def code_line_ok(path, lno):
    fp = ROOT / path
    if not fp.exists():
        return False, "文件不存在"
    lines = fp.read_text(encoding="utf-8", errors="replace").splitlines()
    if not (0 < lno <= len(lines)):
        return False, "行号越界（文件共 %d 行）" % len(lines)
    cur = lines[lno - 1]
    s = cur.strip()
    if not s:
        return False, "指向空行"
    if s.startswith(("//", "#", "/*", "*", "--")):
        return False, "指向注释行"
    if s in ("}", ")", "]", "},", "),"):
        return False, "指向纯闭合行"
    return True, cur


def check_anchors(errs, stats):
    """findings 里的每个 anchor 必须与源码该行逐字一致。"""
    seen, ids = {}, []
    total = 0
    for d in DOMAINS:
        p = FIND / ("domain_%s.json" % d)
        if not p.exists():
            errs.append("缺少 findings/domain_%s.json" % d)
            continue
        data = json.loads(p.read_text(encoding="utf-8"))
        items = data.get("items", [])
        stats["domains"][d] = {"items": len(items), "titles": []}
        if not (2 <= len(items) <= 4):
            errs.append("域 %s 条目数 %d，应为 2-4" % (d, len(items)))
        for it in items:
            total += 1
            iid = it.get("id", "")
            ids.append(iid)
            stats["domains"][d]["titles"].append("%s %s" % (iid, it.get("title_zh", "")))
            if iid in seen:
                errs.append("条目 id 重复：%s" % iid)
            seen[iid] = True
            for k in ("title_zh", "severity", "shannon_what", "shannon_why",
                      "risk", "standard_what", "compare_rows", "talking_points"):
                if not it.get(k):
                    errs.append("%s 缺字段 %s" % (iid, k))
            if len(it.get("talking_points") or []) < 3:
                errs.append("%s 面试话术少于 3 句" % iid)
            if len(it.get("compare_rows") or []) < 3:
                errs.append("%s 对比表少于 3 行" % iid)
            anchors = it.get("anchors") or []
            if not (2 <= len(anchors) <= 4):
                errs.append("%s anchor 数 %d，应为 2-4" % (iid, len(anchors)))
            for a in anchors:
                path, lno = a.get("path", ""), int(a.get("line") or 0)
                at = (a.get("anchor_text") or "").strip()
                ok, cur = code_line_ok(path, lno)
                if not ok:
                    errs.append("%s anchor %s:%d %s" % (iid, path, lno, cur))
                    continue
                if at and at != cur.strip():
                    errs.append("%s anchor %s:%d 文本不符\n    期望: %s\n    实际: %s"
                                % (iid, path, lno, at[:120], cur.strip()[:120]))
    stats["items_total"] = total
    if not (15 <= total <= 22):
        errs.append("条目总数 %d，应在 15-22" % total)
    if len(set(ids)) != len(ids):
        pass
    return total


def check_html(doc, errs, warns, stats):
    text = re.sub(r"<(script|style)[^>]*>[\s\S]*?</\1>", " ", doc, flags=re.I)
    text = re.sub(r"<[^>]+>", " ", text)
    norm = re.sub(r"\s+", "", text)

    # 结构：6 域 × 2-4 卡 × 4 段
    secs = re.findall(r'<section class="iv-domain" id="dom-([a-f])"', doc)
    if secs != [d.lower() for d in DOMAINS]:
        errs.append("域 section 顺序/数量不对：%s" % secs)
    cards = re.findall(r'<article class="iv-card" id="([a-f]\d+)">', doc)
    stats["cards"] = cards
    if len(cards) != stats.get("items_total"):
        errs.append("卡片数 %d ≠ findings 条目数 %d" % (len(cards), stats.get("items_total")))
    for cid in cards:
        blk = doc.split('id="%s"' % cid, 1)[1].split("</article>", 1)[0]
        for n in ("①", "②", "③", "④"):
            if n not in blk:
                errs.append("卡片 %s 缺第 %s 段" % (cid, n))
    for d in DOMAINS:
        if ('id="dom-%s"' % d.lower()) not in doc:
            errs.append("缺域锚点 dom-%s" % d.lower())

    # zed 链接
    links = ZED_RE.findall(doc)
    ok = 0
    for path, lno in links:
        rel = path[len(ABS):] if path.startswith(ABS) else path
        good, why = code_line_ok(rel, int(lno))
        if good:
            ok += 1
        else:
            errs.append("zed 链接 %s:%s %s" % (rel, lno, why))
    stats["zed_links"], stats["zed_ok"] = len(links), ok
    if len(links) < len(cards) * 2:
        errs.append("zed 链接 %d 条，少于卡片数×2（%d）" % (len(links), len(cards) * 2))

    # 代码块
    codes = sc.CODE_RE.findall(doc)
    stats["code_blocks"] = len(codes)
    lang_count = {}
    go_ok = sc.has_go()
    for lang, raw in codes:
        lang_count[lang] = lang_count.get(lang, 0) + 1
        src = html.unescape(re.sub(r"<[^>]+>", "", raw))
        if lang == "go":
            if go_ok:
                good, err = go_snippet_check(src)
                if not good:
                    errs.append("Go 代码块校验失败: " + err.replace("\n", " ")[:200])
            else:
                warns.append("本机无 go，跳过 Go 编译校验")
        elif lang == "json":
            try:
                json.loads(src)
            except ValueError as e:
                errs.append("JSON 代码块解析失败: %s" % e)
        elif lang in ("python", "py"):
            errs.append("出现 Python 代码块（禁用）")
    stats["code_langs"] = lang_count
    if lang_count.get("go", 0) < 1:
        errs.append("没有 Go 参考代码块")
    if lang_count.get("json", 0) < 2:
        errs.append("JSON Payload 对照块少于 2")

    stripped = re.sub(r'<div class="code-wrap">[\s\S]*?</code></pre></div>', "", doc)
    if "<pre" in stripped:
        errs.append("存在裸 <pre>（%d 处）" % stripped.count("<pre"))
    for i, blk in enumerate(re.findall(r'<details class="code-box"[^>]*>([\s\S]*?)</details>', doc)):
        if "tok-" not in blk:
            errs.append("code-box #%d 无 tok- 高亮" % (i + 1))
    if doc.count('class="code-wrap"') and 'data-line="1"' not in doc:
        errs.append("代码块缺行号栏 .ln/data-line")
    if "ln" in doc and 'user-select: none' not in doc:
        errs.append("行号栏未禁止选中")

    # 全内联
    probe = doc.replace("http://www.w3.org/2000/svg", "")
    if "http://" in probe or "https://" in probe:
        errs.append("存在外链 URL")
    if "<script" in doc or "<img" in doc:
        errs.append("存在 script/img 标签")
    if "伪代码" in text:
        errs.append("出现「伪代码」")

    # 表格必须被 .tw 包裹
    for m in re.finditer(r"<table\b", doc):
        if 'class="tw"' not in doc[max(0, m.start() - 300):m.start()]:
            errs.append("table 未被 .tw 包裹（位置 %d）" % m.start())

    # 写死超宽
    css = read_css()
    for m in re.finditer(r"(?<![-.\w])width\s*:\s*(\d{2,})px", css):
        if int(m.group(1)) > 360:
            errs.append("CSS 写死超宽 width:%spx" % m.group(1))
    for m in re.finditer(r'style="[^"]*?(?<![-.\w])(min-width|width)\s*:\s*(\d{2,})px', doc):
        if int(m.group(2)) > 360:
            errs.append("内联写死超宽 %spx" % m.group(2))

    # 禁用黑话
    hits = [w for w in JARGON if w in text]
    if hits:
        warns.append("禁用黑话命中: " + "、".join(hits))
    stats["jargon_hits"] = hits

    # 段落厚度：每条 shannon_what 至少在正文出现一次主题词不便自动判定，
    # 退化为字数下限（全页正文汉字数 / 卡片数）。
    cjk = len(re.findall(r"[\u4e00-\u9fff]", norm))
    stats["cjk_chars"] = cjk
    if cards and cjk / len(cards) < 700:
        warns.append("每条平均汉字 %.0f，偏薄（建议 ≥700）" % (cjk / len(cards)))
    return stats


def go_snippet_check(code):
    """gofmt 语法校验；带 package main 且含 func main 的整文件再跑一次 go build。"""
    first = ""
    for ln in code.splitlines():
        s = ln.strip()
        if not s or s.startswith(("//", "/*", "*")):
            continue
        first = s
        break
    if first.startswith("package "):
        src = code
    elif re.match(r"(func|type|var|const|import)\b", first):
        src = "package p\n\n" + code
    else:
        src = "package p\n\nfunc _snippet() {\n" + code + "\n}\n"

    tmpdir = Path(tempfile.mkdtemp(prefix="ivgo-"))
    path = tmpdir / "main.go"
    path.write_text(src, encoding="utf-8")
    try:
        r = subprocess.run(["gofmt", "-e", str(path)], stdout=subprocess.DEVNULL,
                           stderr=subprocess.PIPE)
        if r.returncode != 0:
            return False, r.stderr.decode("utf-8", "replace").strip()
        if src.startswith("package main") and "func main(" in src:
            b = subprocess.run(["go", "build", "-o", str(tmpdir / "out"), str(path)],
                               cwd=str(tmpdir), stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE,
                               env={"PATH": "/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin",
                                    "HOME": str(Path.home()), "GO111MODULE": "auto"})
            if b.returncode != 0:
                return False, "go build: " + b.stderr.decode("utf-8", "replace").strip()
        return True, ""
    finally:
        for f in sorted(tmpdir.rglob("*"), reverse=True):
            f.unlink(missing_ok=True) if f.is_file() else None
        tmpdir.rmdir()


# ---------------- 浏览器冒烟 ----------------
CHROME = Path("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")


def browser_smoke():
    if not CHROME.exists():
        return {"mode": "none", "reason": "未找到 Chrome"}
    shotdir = HERE / "shots"
    shotdir.mkdir(exist_ok=True)
    shots, ok = [], True
    for w in (390, 1000):
        out = shotdir / ("interview_%d.png" % w)
        r = subprocess.run([str(CHROME), "--headless=new", "--disable-gpu",
                            "--hide-scrollbars", "--no-first-run",
                            "--no-default-browser-check",
                            "--user-data-dir=" + str(shotdir / "profile"),
                            "--window-size=%d,1200" % w,
                            "--virtual-time-budget=1500",
                            "--screenshot=" + str(out), OUT.as_uri()],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=90)
        good = r.returncode == 0 and out.exists() and out.stat().st_size > 2000
        ok = ok and good
        shots.append({"file": str(out.relative_to(HERE)), "viewport": [w, 1200], "ok": good})
    return {"mode": "headless-screenshot", "shots": shots, "ok": ok}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check-only", action="store_true")
    ap.add_argument("--no-browser", action="store_true")
    a = ap.parse_args()

    errs, warns = [], []
    stats = {"domains": {}}
    if not a.check_only:
        p = build()
        print("拼装完成: %s (%.1f KB)" % (p.relative_to(ROOT), p.stat().st_size / 1024))

    check_anchors(errs, stats)
    doc = OUT.read_text(encoding="utf-8")
    check_html(doc, errs, warns, stats)
    if not a.no_browser:
        stats["browser"] = browser_smoke()

    report = {"errors": errs, "warnings": warns,
              "totals": {"errors": len(errs), "warnings": len(warns),
                         "items": stats.get("items_total", 0),
                         "cards": len(stats.get("cards", [])),
                         "zed_links": stats.get("zed_links", 0),
                         "code_blocks": stats.get("code_blocks", 0)},
              "stats": stats}
    REPORT.write_text(json.dumps(report, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")

    for d in DOMAINS:
        info = stats["domains"].get(d, {})
        print("域 %s: %d 条" % (d, info.get("items", 0)))
        for t in info.get("titles", []):
            print("    " + t)
    print("cards=%d zed=%s/%s code=%s" % (len(stats.get("cards", [])),
                                          stats.get("zed_ok"), stats.get("zed_links"),
                                          stats.get("code_langs")))
    for w in warns:
        print("  ~ " + w)
    for e in errs:
        print("  ! " + e)
    print("totals: errors=%d warnings=%d -> %s"
          % (len(errs), len(warns), REPORT.relative_to(ROOT)))
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
