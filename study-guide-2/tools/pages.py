"""pages.py — 把 content/ 下的内容源渲染成离线 HTML。

设计约束（来自总控 Prompt 第 8、9 节）：

1. 生成物必须能双击在 file: 下打开，不依赖网络、不依赖服务。
2. 每个页面精确写入「从本页目录到仓库根」的相对路径，交给 assets/guide.js
   在运行时拼 zed:// 链接。成品里不出现任何本机盘符。
3. 每个阅读步骤固定两个入口：批注首行、关键语句。行号由 build 阶段从
   最终源码解析得出，内容源只写稳定 ID，不写行号。
4. 脚本不可用时，页面上仍有可手选的 `路径:行号` 文本。

内容源格式见 content/README.md。本模块只做渲染，不做定位——定位交给
tools/lib/targets.py，build 时把解析结果作为 report 传进来。
"""

from __future__ import annotations

import html
import json
import os
import re
from typing import Any

from lib.errors import GuideError
from lib.source import resolve_rel


# --------------------------------------------------------------------------
# 基础工具
# --------------------------------------------------------------------------

def esc(text: Any) -> str:
    """HTML 转义。所有正文默认走这里，只有明确要发原始 HTML 的块才绕过。"""
    if text is None:
        return ""
    return html.escape(str(text), quote=True)


def repo_root_prefix(page_path: str) -> str:
    """从页面仓库相对路径算「回到仓库根」的相对前缀。

    study-guide-2/index.html              -> "../"
    study-guide-2/02-traces/simple.html   -> "../../"
    study-guide-2/02-traces/x/y.html      -> "../../../"
    """
    p = page_path.replace("\\", "/").lstrip("/")
    depth = p.count("/")
    return "../" * depth


def site_root_prefix(page_path: str) -> str:
    """从页面算「回到 study-guide-2/」的相对前缀（样式和脚本在这里）。

    study-guide-2/index.html              -> ""
    study-guide-2/02-traces/simple.html   -> "../"
    study-guide-2/02-traces/x/y.html      -> "../../"
    """
    p = page_path.replace("\\", "/").lstrip("/")
    depth = p.count("/") - 1
    return "../" * max(depth, 0)


def page_href(from_path: str, to_path: str) -> str:
    """页面之间的相对链接（都相对仓库根）。"""
    frm = from_path.replace("\\", "/").split("/")[:-1]
    to = to_path.replace("\\", "/")
    common = 0
    to_parts = to.split("/")
    while common < len(frm) and common < len(to_parts) - 1 and frm[common] == to_parts[common]:
        common += 1
    up = "../" * (len(frm) - common)
    return up + "/".join(to_parts[common:])


def inline_md(text: str) -> str:
    """极小的行内标记：`code`、**bold**、[text](href)。

    只支持这三种——内容源里不需要更复杂的东西，支持越少越不容易出错。
    """
    if text is None:
        return ""
    out = esc(text)
    out = re.sub(r"`([^`]+)`", r"<code>\1</code>", out)
    out = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", out)
    out = re.sub(
        r"\[([^\]]+)\]\(([^)]+)\)",
        lambda m: '<a href="%s">%s</a>' % (m.group(2), m.group(1)),
        out,
    )
    return out


# --------------------------------------------------------------------------
# 双跳转按钮
# --------------------------------------------------------------------------

def target_block(spec: dict, report: dict, loc_text_default: str = "") -> str:
    """渲染一个步骤的两个入口。

    spec:   {note_target, code_target}，只接受稳定 ID
    report: verify-targets 的输出，用来查行号
    """
    code = resolve_code(spec, report)
    note = resolve_note(spec, report)

    parts = ['<div class="targets">']
    if note:
        parts.append(
            '<a class="btn btn-note" href="#" data-path="%s" data-line="%d" '
            'data-kind="note" data-target="%s">阅读源码批注</a>'
            % (esc(note["path"]), note["line"], esc(note["id"]))
        )
        parts.append(
            '<code class="loc" data-copy="%s:%d">%s:%d</code>'
            % (esc(note["path"]), note["line"], esc(note["path"]), note["line"])
        )
    if code:
        parts.append(
            '<a class="btn btn-code" href="#" data-path="%s" data-line="%d" '
            'data-kind="%s" data-target="%s">直达关键代码</a>'
            % (esc(code["path"]), code["line"], esc(code.get("kind") or "code"),
               esc(code["id"]))
        )
        parts.append(
            '<code class="loc" data-copy="%s:%d">%s:%d</code>'
            % (esc(code["path"]), code["line"], esc(code["path"]), code["line"])
        )
    if note and code:
        parts.append(
            '<p class="hint">未能打开 Zed 时，可手动复制对应的 <code>路径:行号</code>。</p>'
        )
    elif loc_text_default:
        parts.append('<p class="hint">%s</p>' % esc(loc_text_default))
    parts.append("</div>")
    return "".join(parts)


def _index_report(report: dict) -> tuple[dict, dict]:
    codes, notes = {}, {}
    for r in (report or {}).get("results", []) or []:
        if r.get("ok") and not r.get("skipped"):
            codes[r.get("target_id")] = {
                "path": r.get("path"),
                "line": r.get("line"),
                "kind": r.get("kind"),
                "id": r.get("target_id"),
            }
    for n in (report or {}).get("notes", []) or []:
        if n.get("ok"):
            notes[n.get("note_id")] = {
                "path": n.get("path"),
                "line": n.get("line"),
                "id": n.get("note_id"),
            }
    return codes, notes


def resolve_code(spec: dict, report: dict) -> dict | None:
    codes, _ = _index_report(report)
    return codes.get(spec.get('code_target'))


def resolve_note(spec: dict, report: dict) -> dict | None:
    _, notes = _index_report(report)
    return notes.get(spec.get('note_target'))


def _validate_pages(pages, report, study_dir):
    codes, notes = _index_report(report)
    paths, ids = set(), set()
    if not pages:
        raise GuideError('EMPTY_SITE', '内容源没有页面')
    for page in pages:
        path = page.get('path', '')
        if (not path.startswith(study_dir + '/') or not path.endswith('.html')
                or any(s in ('', '.', '..', '_work', 'content', 'tools', 'assets') for s in path.split('/'))
                or any(c in path for c in (':', chr(92), '#', '?')) or path.casefold() in paths
                or not page.get('id') or page['id'] in ids):
            raise GuideError('INVALID_PAGE', '页面路径或 ID 无效、越界或重复', page=path)
        paths.add(path.casefold())
        ids.add(page['id'])
        seen = set()
        for b in page.get('blocks', []):
            if b.get('type') != 'step':
                continue
            sid = b.get('id')
            n, c = notes.get(b.get('note_target')), codes.get(b.get('code_target'))
            if (not sid or sid in seen or not n or not c or 'code' in b or 'note' in b
                    or (n['path'], n['line']) == (c['path'], c['line'])):
                raise GuideError('INVALID_STEP', '步骤缺失、重复或没有两个独立的已解析目标',
                                 page=path, step=sid, note=b.get('note_target'), target=b.get('code_target'))
            seen.add(sid)


# --------------------------------------------------------------------------
# 内容块
# --------------------------------------------------------------------------

def render_table(blk: dict) -> str:
    head = blk.get("head") or []
    rows = blk.get("rows") or []
    out = ['<div class="table-wrap"><table>']
    if head:
        out.append("<thead><tr>")
        for h in head:
            out.append("<th>%s</th>" % inline_md(h))
        out.append("</tr></thead>")
    out.append("<tbody>")
    for row in rows:
        out.append("<tr>")
        for cell in row:
            out.append("<td>%s</td>" % inline_md(cell))
        out.append("</tr>")
    out.append("</tbody></table></div>")
    if blk.get("caption"):
        out.append('<p class="hint">%s</p>' % inline_md(blk["caption"]))
    return "".join(out)


def render_callout(blk: dict) -> str:
    variant = blk.get("variant") or ""
    cls = "callout" + (" " + esc(variant) if variant else "")
    title = blk.get("title")
    body = inline_md(blk.get("text") or "")
    out = ['<div class="%s">' % cls]
    if title:
        out.append('<span class="callout-title">%s</span>' % inline_md(title))
    out.append("<p>%s</p></div>" % body)
    return "".join(out)


def render_step_index(steps):
    if not steps:
        return ''
    links = ''.join('<li><a href="#%s">%s</a></li>' %
                    (esc(s['id']), esc(s.get('title', '').replace('`', ''))) for s in steps)
    return ('<details class="step-index" id="step-index"><summary>本页目录 · %d 站</summary>'
            '<nav aria-label="本页目录"><ol>%s</ol></nav></details>') % (len(steps), links)


def render_neighbors(steps, index):
    previous, following = '', ''
    if index:
        previous = '<a href="#%s" aria-label="上一站：%s">← 上一站</a>' % (
            esc(steps[index - 1]['id']), esc(steps[index - 1].get('title', '')))
    if index + 1 < len(steps):
        following = '<a href="#%s" aria-label="下一站：%s">下一站 →</a>' % (
            esc(steps[index + 1]['id']), esc(steps[index + 1].get('title', '')))
    return ('<nav class="station-nav" aria-label="本页阅读顺序">%s'
            '<a class="station-index" href="#step-index">目录 · %d / %d</a>%s</nav>'
            % (previous, index + 1, len(steps), following))


def render_step(blk: dict, report: dict, neighbors: str = "") -> str:
    sid = blk.get("id") or ""
    out = ['<section class="step" id="%s">' % esc(sid)]
    out.append("<h2>%s</h2>" % inline_md(blk.get("title") or ""))

    for para in blk.get("text") or []:
        out.append("<p>%s</p>" % inline_md(para))

    if blk.get("branch"):
        b = blk["branch"]
        out.append('<div class="branch"><span class="branch-when">%s</span>%s</div>'
                   % (inline_md(b.get("when") or ""), inline_md(b.get("text") or "")))

    if blk.get("note_target") or blk.get("code_target") or blk.get("code") or blk.get("note"):
        out.append(target_block(blk, report))

    if blk.get("skip"):
        out.append('<p class="hint">这次先跳过：%s</p>' % inline_md(blk["skip"]))

    for para in blk.get("after") or []:
        out.append("<p>%s</p>" % inline_md(para))

    if blk.get("figure"):
        out.append(render_figure(blk["figure"]))

    out.append(neighbors)
    out.append("</section>")
    return "".join(out)


_ASSETS_DIR = None


def render_figure(fig: dict) -> str:
    svg = fig.get("svg") or ""
    if not svg and fig.get("file"):
        # 从 assets/ 内联进来：这样 CSS 变量（明暗主题）仍然生效，
        # 也不会有 <img> 引用 SVG 时取不到 currentColor 的问题。
        base = _ASSETS_DIR
        if not base:
            raise ValueError("figure.file 需要 build_all 先设置 assets 目录")
        with open(resolve_rel(base, fig["file"]), "r", encoding="utf-8") as f:
            svg = f.read()
    cap = fig.get("caption") or ""
    out = ['<figure>']
    if fig.get("scroll"):
        out.append('<div class="diagram-scroll">')
    out.append(svg)
    if fig.get("scroll"):
        out.append("</div>")
    if cap:
        out.append("<figcaption>%s</figcaption>" % inline_md(cap))
    out.append("</figure>")
    return "".join(out)


def render_excerpt(blk: dict) -> str:
    head = blk.get("head") or ""
    code = blk.get("code") or ""
    out = ['<div class="excerpt">']
    if head:
        out.append('<div class="excerpt-head"><span>%s</span></div>' % esc(head))
    out.append("<pre><code>%s</code></pre></div>" % esc(code))
    return "".join(out)


def render_grid(blk: dict, page_path: str) -> str:
    items = blk.get("items") or []
    out = ['<div class="grid">']
    for it in items:
        href = it.get("href")
        if not href:
            target = "#"
        elif href.startswith("study-guide-2/"):
            # 站点根相对写法 → 按当前页面换算
            target = page_href(page_path, href)
        else:
            # 内容源也可以直接写「相对站点根」的链接（如 02-traces/index.html），
            # 这里补上从当前页到站点根的相对前缀，深层页面才不会解析错。
            target = site_root_prefix(page_path) + href
        out.append(
            '<a class="card" href="%s"><span class="card-title">%s</span>'
            '<span class="card-desc">%s</span></a>'
            % (esc(target), inline_md(it.get("title")), inline_md(it.get("desc")))
        )
    out.append("</div>")
    return "".join(out)


def render_blocks(blocks: list, report: dict, page_path: str = "") -> str:
    steps = [b for b in blocks or [] if b.get('type') == 'step']
    index = 0
    out = [render_step_index(steps)] if steps else []
    for blk in blocks or []:
        t = blk.get("type")
        if t == "h2":
            out.append("<h2>%s</h2>" % inline_md(blk.get("text")))
        elif t == "h3":
            out.append("<h3>%s</h3>" % inline_md(blk.get("text")))
        elif t == "h4":
            out.append("<h4>%s</h4>" % inline_md(blk.get("text")))
        elif t == "p":
            out.append("<p>%s</p>" % inline_md(blk.get("text")))
        elif t == "lede":
            out.append('<p class="lede">%s</p>' % inline_md(blk.get("text")))
        elif t == "ul":
            out.append("<ul>" + "".join("<li>%s</li>" % inline_md(x) for x in blk.get("items") or []) + "</ul>")
        elif t == "ol":
            out.append("<ol>" + "".join("<li>%s</li>" % inline_md(x) for x in blk.get("items") or []) + "</ol>")
        elif t == "table":
            out.append(render_table(blk))
        elif t == "callout":
            out.append(render_callout(blk))
        elif t == "grid":
            out.append(render_grid(blk, page_path))
        elif t == "step":
            out.append(render_step(blk, report, render_neighbors(steps, index)))
            index += 1
        elif t == "figure":
            out.append(render_figure(blk))
        elif t == "excerpt":
            out.append(render_excerpt(blk))
        elif t == "hr":
            out.append("<hr>")
        elif t == "html":
            # 只给构建器自己用（图、外来片段），内容源应尽量避免
            out.append(blk.get("text") or "")
        else:
            raise ValueError("未知内容块类型：%r" % (t,))
    return "\n".join(out)


# --------------------------------------------------------------------------
# 站点骨架
# --------------------------------------------------------------------------

def _nav_items(site: dict, current: str, page_path: str, pages: list) -> str:
    """侧边栏由实际存在的页面推导，保证不出现空链接。"""
    by_module: dict[str, list] = {}
    for pg in pages:
        by_module.setdefault(pg.get("module") or "", []).append(pg)

    out = []
    for mod in site.get("modules", []):
        mid = mod.get("id")
        items = sorted(by_module.get(mid, []), key=lambda p: p.get("nav_order", 0))
        if not items:
            continue
        out.append("<h2>%s</h2><ul>" % esc(mod.get("nav_title") or mod.get("title") or ""))
        for pg in items:
            href = page_href(page_path, pg["path"])
            cur = ' aria-current="page"' if pg["path"] == current else ""
            out.append('<li><a href="%s"%s>%s</a></li>' % (esc(href), cur, esc(pg.get("nav_title") or pg["title"])))
        out.append("</ul>")
    return "".join(out)


def _top_nav(site: dict, page_path: str, pages: list | None = None) -> str:
    """顶栏只链接实际存在的页面，没生成的模块暂不挂空链接。"""
    existing = {pg["path"] for pg in pages} if pages else None
    out = []
    for item in site.get("top_nav", []) or []:
        if existing is not None and item["path"] not in existing and item["path"] != page_path:
            continue
        href = page_href(page_path, item["path"])
        out.append('<a href="%s">%s</a>' % (esc(href), esc(item["label"])))
    return "".join(out)


def _crumbs(crumbs: list, page_path: str) -> str:
    if not crumbs:
        return ""
    parts = []
    for i, c in enumerate(crumbs):
        label, target = c[0], c[1]
        if target:
            parts.append('<a href="%s">%s</a>' % (esc(page_href(page_path, target)), esc(label)))
        else:
            parts.append("<strong>%s</strong>" % esc(label))
        if i < len(crumbs) - 1:
            parts.append("<span>/</span>")
    return '<nav class="crumbs" aria-label="面包屑">%s</nav>' % "".join(parts)


def render_page(page: dict, site: dict, report: dict, pages: list | None = None) -> str:
    path = page["path"]
    root = repo_root_prefix(path)      # 到仓库根：给 data-repo-root 用
    site_root = site_root_prefix(path)  # 到 study-guide-2/：给样式和脚本用
    body = render_blocks(page.get("blocks") or [], report, path)

    stepnav = ['<nav class="stepnav">']
    prev = page.get("prev")
    nxt = page.get("next")
    if prev:
        stepnav.append('<a rel="prev" href="%s">← %s</a>' % (esc(page_href(path, prev["path"])), esc(prev["label"])))
    if nxt:
        stepnav.append('<a rel="next" class="next" href="%s">%s →</a>' % (esc(page_href(path, nxt["path"])), esc(nxt["label"])))
    stepnav.append("</nav>")

    return f"""<!doctype html>
<html lang="zh-CN" data-repo-root="{esc(root)}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{esc(page.get('title',''))} · {esc(site.get('title','Shannon 源码研读'))}</title>
<link rel="stylesheet" href="{esc(site_root)}assets/style.css">
</head>
<body>
<a class="skip" href="#main">跳到正文</a>
<header class="topbar"><div class="topbar-inner">
<a class="brand" href="{esc(site_root)}index.html">Shannon 源码研读 <span>Study Guide 2</span></a>
<nav class="topnav">{_top_nav(site, path, pages)}</nav>
<button class="theme-btn" type="button" data-theme-toggle>主题：跟随系统</button>
</div></header>
<div class="layout">
<nav class="sidebar" aria-label="站内导航">{_nav_items(site, path, path, pages or [page])}</nav>
<main id="main">
{_crumbs(page.get('crumbs') or [], path)}
<article class="prose">
<h1>{esc(page.get('title',''))}</h1>
{('<p class="lede">%s</p>' % inline_md(page['lede'])) if page.get('lede') else ''}
{body}
</article>
{''.join(stepnav)}
</main>
</div>
<script src="{esc(site_root)}assets/guide.js"></script>
</body>
</html>
"""


# --------------------------------------------------------------------------
# 构建入口
# --------------------------------------------------------------------------

def load_json(path: str) -> Any:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def build_all(repo_root: str, study_dir: str, *, report: dict) -> dict:
    """只渲染调用方已经核对过的快照，不二次加载磁盘报告。"""
    study_abs = resolve_rel(repo_root, study_dir)
    content = os.path.join(study_abs, "content")
    global _ASSETS_DIR
    _ASSETS_DIR = os.path.join(study_abs, "assets")
    site = load_json(os.path.join(content, "site.json"))

    pages_dir = os.path.join(content, "pages")
    pages = []
    for name in sorted(os.listdir(pages_dir)):
        if name.endswith(".json"):
            pages.append(load_json(os.path.join(pages_dir, name)))

    _validate_pages(pages, report, study_dir)
    # 先验证所有输出路径及整站内容。最后一页有错也不会覆盖第一份文件。
    pending = []
    for page in pages:
        out_rel = page['path'][len(study_dir) + 1:]
        out_abs = resolve_rel(study_abs, out_rel, must_exist=False)
        html_text = render_page(page, site, report, pages)
        pending.append((out_rel, out_abs, html_text))

    written = []
    for out_rel, out_abs, html_text in pending:
        os.makedirs(os.path.dirname(out_abs), exist_ok=True)
        with open(out_abs, 'w', encoding='utf-8', newline='\n') as f:
            f.write(html_text)
        written.append({'page': out_rel, 'bytes': len(html_text.encode('utf-8'))})
    return {'ok': True, 'written': written, 'pages': len(written)}
