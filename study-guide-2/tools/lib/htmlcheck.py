"""check-html：只读检查成品 HTML 的双跳转属性与离线约束。

检查项（对应 brief 第 8、9 节）：
1. data-path / data-line / data-kind / data-target 是否齐全——只要一个元素带了其中任意
   一个属性，就必须四个齐全；否则双跳转按钮会缺一半信息。
2. 展示文本里的 `path:line` 是否与 data-line 一致——按钮上写着 `xxx.go:104`、
   属性却是 106，读者会被带到错行。
3. 从该页面目录到仓库根目录的相对路径（末尾 `/`）是否正确，所有相对链接是否真实存在。
4. 是否出现 `D:/`、`C:/` 这类硬编码绝对路径。
5. 是否把 http(s):// 或 //cdn 当资源加载（离线双击必须可用）。
6. 页面之间能否互相到达（简单链接图）。

只读：不修改任何文件。
"""

import os
import re
import json
from html.parser import HTMLParser
from urllib.parse import unquote

from .errors import GuideError, PATH_ESCAPE
from .source import resolve_rel

_DATA_ATTRS = ("data-path", "data-line", "data-kind", "data-target")
_VOID = {"br", "img", "hr", "input", "meta", "link", "source", "area", "base", "col", "embed", "track", "wbr"}
_URL_ATTRS = ("href", "src", "srcset", "poster", "data", "action")
_PATH_LINE_RE = re.compile(r"([A-Za-z0-9_./\\-]+\.(?:go|py|rs)):(\d+)")
_DRIVE_RE = re.compile(r"\b[A-Za-z]:/")
_REMOTE_RE = re.compile(r"(?:^|[\s(\"'=])((?:https?:)?//[^\s\"'()<>]+)")
_CSS_URL_RE = re.compile(r"url\(\s*['\"]?([^'\")]+)['\"]?\s*\)")


class _Collector(HTMLParser):
    """把每个元素的属性与它自己的文本收集起来（用于 path:line 一致性检查）。"""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.elements = []
        self.stack = []
        self.links = []
        self.inline_urls = []
        self._style_depth = 0

    def handle_starttag(self, tag, attrs):
        d = {}
        for k, v in attrs:
            d[k.lower()] = v if v is not None else ""
        node = {"tag": tag, "attrs": d, "text": [], "line": self.getpos()[0]}
        node['step'] = next((x['attrs'].get('id') for x in reversed(self.stack)
                             if x['tag']=='section' and 'step' in x['attrs'].get('class','').split()), None)
        self.elements.append(node)
        for k in _URL_ATTRS:
            if k in d:
                self.links.append((tag, k, d[k], self.getpos()[0]))
        if tag not in _VOID:
            self.stack.append(node)
        if tag in ("style", "script"):
            self._style_depth += 1

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in _VOID and self.stack and self.stack[-1]["tag"] == tag:
            self.stack.pop()

    def handle_endtag(self, tag):
        if tag in ("style", "script"):
            self._style_depth = max(0, self._style_depth - 1)
        for i in range(len(self.stack) - 1, -1, -1):
            if self.stack[i]["tag"] == tag:
                node = self.stack.pop(i)
                if self.stack:
                    self.stack[-1]["text"].extend(node["text"])
                break

    def handle_data(self, data):
        if self._style_depth:
            for m in _CSS_URL_RE.finditer(data):
                self.inline_urls.append(m.group(1))
        if self.stack:
            self.stack[-1]["text"].append(data)
            if len(self.stack) > 1:
                # 文本同时归给祖先，便于「按钮外层 div 的文案」也能被检查到
                self.stack[0]["text"].append(data)


def _rel_root_prefix(page_rel):
    """页面目录到仓库根：返回 '../' * depth（仓库根本身是 ''）。"""
    d = os.path.dirname(page_rel.replace("\\", "/"))
    depth = 0 if d in ("", ".") else len([x for x in d.split("/") if x])
    return "../" * depth


def _scan_pages(root, target):
    base = resolve_rel(root, target, must_exist=True)
    if not os.path.isdir(base):
        raise GuideError("BAD_TARGET", "check-html 需要一个目录", path=target)
    pages = []
    for dirpath, dirnames, filenames in os.walk(base):
        dirnames[:] = sorted(d for d in dirnames if d not in ("_work", "tools", "node_modules", ".git"))
        for fn in sorted(filenames):
            if fn.lower().endswith((".html", ".htm")):
                abs_path = os.path.join(dirpath, fn)
                rel = os.path.relpath(abs_path, root).replace("\\", "/")
                pages.append(rel)
    return sorted(pages)


def _line_matches(actual, want):
    """源码行是否命中了 want 这个片段。

    snippet 可能是整行、也可能是语句里的一段（夹具里就有只写条件的写法），
    所以用「包含」判断；行尾的原生注释、行首的 if/for 前缀都不会误杀。
    注意：这里只校验数据源已经选定的那一行，不做检索，所以包含不会放宽定位。
    """
    return bool(want) and want in actual


def check_html(root, target="study-guide-2"):
    pages = _scan_pages(root, target)
    errors = []
    warnings = []
    page_reports = []
    graph = {}
    parsed = {}

    for rel in pages:
        abs_path = resolve_rel(root, rel)
        with open(abs_path, "r", encoding="utf-8-sig", errors="replace") as f:
            html = f.read()
        col = _Collector()
        col.feed(html)
        col.close()
        parsed[rel] = col

        p_err = []
        p_warn = []
        root_prefix = _rel_root_prefix(rel)

        # ---- 1) data-* 四件套 ----
        tagged = []
        for el in col.elements:
            present = [k for k in _DATA_ATTRS if k in el["attrs"]]
            if not present:
                continue
            tagged.append(el)
            missing = [k for k in _DATA_ATTRS if k not in el["attrs"]]
            if missing:
                p_err.append({
                    "code": "DATA_INCOMPLETE", "line": el["line"], "tag": el["tag"],
                    "missing": missing,
                    "message": "<%s> 缺 %s（双跳转需要 path/line/kind/target 四项齐全）" % (
                        el["tag"], "/".join(missing)),
                })
        if not tagged:
            p_warn.append({"code": "NO_TARGET_ATTRS",
                           "message": "页面里没有任何 data-path/data-line 元素（可能还不是成品页）"})

        # ---- 2) 展示文本里的 path:line 与 data-line 一致 ----
        for el in tagged:
            line_attr = el["attrs"].get("data-line")
            path_attr = (el["attrs"].get("data-path") or "").replace("\\", "/")
            text = " ".join("".join(el["text"]).split())
            if not re.fullmatch(r'[1-9][0-9]*',line_attr or ''):
                p_err.append({'code':'BAD_LINE','line':el['line'],'message':'行号须为正整数'})
                continue
            if not text:
                continue
            for m in _PATH_LINE_RE.finditer(text):
                shown_path = m.group(1).replace("\\", "/")
                shown_line = int(m.group(2))
                if path_attr and not (shown_path.endswith(path_attr) or path_attr.endswith(shown_path)):
                    continue
                if shown_line != int(line_attr or 0):
                    p_err.append({
                        "code": "LINE_MISMATCH", "line": el["line"], "tag": el["tag"],
                        "data_line": line_attr, "shown": m.group(0),
                        "message": "按钮文案写 %s，data-line 却是 %s" % (m.group(0), line_attr),
                    })

        # ---- 2b) 反读源码：data-line 必须真的落在它声称的那句上 ----
        # 不依赖 build 的正确性：独立打开最终源码，按 kind 核对。
        targets_by_id = {}
        tpath = os.path.join(root, "study-guide-2", "content", "targets.json")
        if os.path.isfile(tpath):
            try:
                with open(tpath, encoding="utf-8") as fh:
                    for t in json.load(fh):
                        if t.get("target_id"):
                            targets_by_id[t["target_id"]] = t
            except (ValueError, OSError):
                targets_by_id = {}
        if targets_by_id:
            srccache = {}

            def _srclines(rel_path):
                if rel_path not in srccache:
                    try:
                        with open(os.path.join(root, rel_path), "rb") as fh:
                            raw = fh.read().decode("utf-8", "replace")
                        srccache[rel_path] = raw.replace("\r\n", "\n").split("\n")
                    except OSError:
                        srccache[rel_path] = None
                return srccache[rel_path]

            for el in tagged:
                kind = (el["attrs"].get("data-kind") or "").strip()
                tid = (el["attrs"].get("data-target") or "").strip()
                spath = (el["attrs"].get("data-path") or "").replace("\\", "/")
                sline = el["attrs"].get("data-line")
                if not spath or not re.fullmatch(r"[1-9][0-9]*", sline or ""):
                    continue
                lines = _srclines(spath)
                if lines is None:
                    p_err.append({"code": "SRC_MISSING", "line": el["line"], "file": spath,
                                  "message": "按钮指向的源码文件不存在：%s" % spath})
                    continue
                ln = int(sline)
                if ln > len(lines):
                    p_err.append({"code": "SRC_LINE_OOR", "line": el["line"], "file": spath,
                                  "src_line": ln, "file_lines": len(lines),
                                  "message": "data-line=%d 超出文件行数 %d" % (ln, len(lines))})
                    continue
                actual = lines[ln - 1].strip()
                t = targets_by_id.get(tid) or {}
                if kind == "note":
                    nid = t.get("note_id")
                    if nid and ("[SG2:%s]" % nid) not in actual:
                        p_err.append({
                            "code": "NOTE_LINE_MISMATCH", "line": el["line"], "file": spath,
                            "src_line": ln, "note_id": nid, "actual": actual[:90],
                            "message": "批注按钮指向的这一行不是 [SG2:%s] 首行" % nid})
                else:
                    # 多行 snippet 允许按钮落在其中任意一行（§9.1：讲等待就定位 .Get 那个 token）。
                    # 行尾可能带原生中英注释，用前缀匹配放行。
                    wants = [" ".join(x.split()) for x in (t.get("snippet") or "").split("\n")]
                    wants = [w for w in wants if w]
                    got = " ".join(actual.split())
                    if wants and not any(_line_matches(got, w) for w in wants):
                        p_err.append({
                            "code": "CODE_LINE_MISMATCH", "line": el["line"], "file": spath,
                            "src_line": ln, "want": wants[0][:90], "actual": got[:90],
                            "message": "代码按钮指向的这一行与 target 声明的语句不符"})

        # ---- 3) 相对根路径 + 相对链接存在性 ----
        declared_root = None
        for el in col.elements:
            # 渲染器把仓库根写在 <html data-repo-root="…">；也接受 data-root 写法。
            if "data-repo-root" in el["attrs"]:
                declared_root = el["attrs"]["data-repo-root"]
                break
            if "data-root" in el["attrs"]:
                declared_root = el["attrs"]["data-root"]
                break
        if declared_root is not None:
            if declared_root != root_prefix:
                p_err.append({
                    "code": "ROOT_PREFIX_WRONG", "declared": declared_root, "expected": root_prefix,
                    "message": "data-repo-root=%r，但从本页目录到仓库根应为 %r" % (declared_root, root_prefix),
                })
        elif root_prefix:
            p_warn.append({"code": "NO_DATA_ROOT",
                           "message": "页面在子目录（应为 %r）但没有 data-repo-root 声明" % root_prefix})

        local_links = []
        for tag, attr, url, ln in col.links:
            u = (url or "").strip()
            if not u:
                continue
            if u.startswith("#") or u.startswith("mailto:") or u.startswith("javascript:"):
                continue
            if _REMOTE_RE.match(u) or u.startswith("//"):
                p_err.append({"code": "REMOTE_RESOURCE", "line": ln, "url": u,
                              "message": "离线页面引用了远程资源：%s" % u})
                continue
            if _DRIVE_RE.match(u) or u.startswith("file:"):
                p_err.append({"code": "HARDCODED_ABS_PATH", "line": ln, "url": u,
                              "message": "硬编码绝对路径：%s" % u})
                continue
            if u.startswith("/"):
                p_err.append({"code": "ABSOLUTE_WEB_PATH", "line": ln, "url": u,
                              "message": "以 / 开头的路径在 file: 下会指向盘符根：%s" % u})
                continue
            local_links.append((u, ln))

        for u, ln in local_links:
            clean = unquote(u.split("#", 1)[0].split("?", 1)[0])
            if not clean:
                continue
            tgt = os.path.normpath(os.path.join(os.path.dirname(abs_path), clean.replace("/", os.sep)))
            if not os.path.exists(tgt):
                p_err.append({"code": "BROKEN_LINK", "line": ln, "url": u,
                              "message": "相对链接指向的文件不存在：%s" % u})
            if clean.endswith(".html") or clean.endswith(".htm"):
                tgt_rel = os.path.relpath(tgt, root).replace("\\", "/")
                graph.setdefault(rel, set()).add(tgt_rel)

        # ---- 4) 硬编码盘符（正文/属性里出现即算）----
        for m in _DRIVE_RE.finditer(html):
            frag = html[max(0, m.start() - 30):m.start() + 40].replace("\n", " ")
            p_err.append({"code": "HARDCODED_ABS_PATH", "fragment": frag.strip(),
                          "message": "页面里出现盘符路径：%s" % frag.strip()})

        # ---- 5) 内联 CSS/JS 里的远程 URL ----
        for u in col.inline_urls:
            if _REMOTE_RE.match(u) or u.startswith("//"):
                p_err.append({"code": "REMOTE_RESOURCE", "url": u,
                              "message": "内联样式里引用了远程资源：%s" % u})

        # 去重（同一页可能重复命中同一片段）
        seen = set()
        uniq = []
        for e in p_err:
            key = (e.get("code"), e.get("line"), e.get("url"), e.get("fragment"), e.get("message"))
            if key in seen:
                continue
            seen.add(key)
            uniq.append(e)
        errors.extend([dict(e, page=rel) for e in uniq])
        warnings.extend([dict(w, page=rel) for w in p_warn])
        page_reports.append({
            "path": rel,
            "root_prefix": root_prefix,
            "data_root": declared_root,
            "targets": len(tagged),
            "errors": len(uniq),
            "warnings": len(p_warn),
        })

    # ---- 6) 链接图可达性 ----
    entry = None
    for cand in ("study-guide-2/index.html", "index.html"):
        if cand in pages:
            entry = cand
            break
    reachable = set()
    if entry:
        stack = [entry]
        while stack:
            cur = stack.pop()
            if cur in reachable:
                continue
            reachable.add(cur)
            for nxt in graph.get(cur, ()):
                if nxt in pages and nxt not in reachable:
                    stack.append(nxt)
        orphans = [p for p in pages if p not in reachable]
        if orphans:
            warnings.append({
                "code": "UNREACHABLE_PAGES",
                "message": "%d 个页面从 index.html 走不到" % len(orphans),
                "pages": orphans,
            })
    elif pages:
        warnings.append({"code": "NO_INDEX", "message": "没有找到 index.html，无法检查页面可达性"})
    else:
        warnings.append({"code": "NO_PAGES",
                         "message": "目录 %s 下没有 .html 文件（成品还没生成？）" % target})

    entries, steps = [], 0
    if target.replace(chr(92), '/').rstrip('/') == 'study-guide-2':
        from .published import audit
        entries, steps = audit(root, 'study-guide-2', parsed, errors)
        for warning in warnings[:]:
            if warning['code'] in ('UNREACHABLE_PAGES','NO_INDEX','NO_PAGES'):
                warnings.remove(warning)
                errors.append(warning)
            elif warning['code'] == 'NO_TARGET_ATTRS':
                warnings.remove(warning)  # 导航页允许零步骤；正文缺步骤由 STEP_SET 拦截。
        for row in page_reports:
            for tag, group in [('errors',errors),('warnings',warnings)]:
                row[tag] = sum(e.get('page') == row['path'] for e in group)
    return {
        'entries': entries,
        "ok": not errors,
        "dir": target,
        "summary": {
            "pages": len(pages),
            "steps": steps,
            "unique_locations": len({(e['path'],e['line']) for e in entries}),
            "errors": len(errors),
            "warnings": len(warnings),
            "targets": sum(p["targets"] for p in page_reports),
        },
        "entry": entry,
        "pages": page_reports,
        "errors": errors,
        "warnings": warnings,
        "link_graph": {k: sorted(v) for k, v in sorted(graph.items())},
    }
