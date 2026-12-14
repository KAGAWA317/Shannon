"""定位核心：把 target 规格解析成唯一一行。

判定顺序（每一步失败都直接报错，不回退）：
1. 路径安全 → PATH_ESCAPE
2. 文件存在 / 可解析 → FILE_NOT_FOUND / PARSE_ERROR
3. 快照哈希（target 带 file_sha256 时）→ SNIPPET_CHANGED
4. 作用域（package + function + receiver）→ SCOPE_NOT_FOUND
5. 片段在作用域内出现 0 次 → ZERO_MATCH
6. 片段落在注释/字符串里 → 不算命中
7. 语句类型不符 → KIND_MISMATCH
8. 多个候选 → AMBIGUOUS

关于「包含关系」：if 语句的文本天然包含它体内的语句，同一个片段会同时命中
外层 if 和里层语句。这里只保留**最内层**的候选，避免把嵌套结构误判成歧义；
但类型过滤放在最内层判定**之后**——否则「把赋值说成 declaration」会悄悄跳到函数头。
"""

import os

from .errors import (GuideError, AMBIGUOUS, KIND_MISMATCH, PATH_ESCAPE,
                     SCOPE_NOT_FOUND, SNIPPET_CHANGED, ZERO_MATCH, BAD_TARGET,
                     UNSUPPORTED, KINDS)
from .match import Matcher, normalize_snippet
from .source import SourceFile, resolve_rel, norm_rel
from . import lang_go, lang_py, lang_rust

_LANG_BY_EXT = {".go": "go", ".py": "py", ".rs": "rust"}
_BUILDERS = {"go": lang_go.build_model, "py": lang_py.build_model, "rust": lang_rust.build_model}


class Cand:
    __slots__ = ("stmt", "start", "end")

    def __init__(self, stmt, start, end):
        self.stmt = stmt
        self.start = start
        self.end = end


def infer_lang(path, lang=None):
    if lang:
        l = str(lang).strip().lower()
        l = {"python": "py", "golang": "go", "rust": "rust"}.get(l, l)
        if l not in _BUILDERS:
            raise GuideError(UNSUPPORTED, "不支持的 lang: %s" % lang, path=path)
        return l
    ext = os.path.splitext(path)[1].lower()
    if ext in _LANG_BY_EXT:
        return _LANG_BY_EXT[ext]
    raise GuideError(UNSUPPORTED, "无法从扩展名推断语言，请显式给 lang", path=path)


def validate_target(t):
    """检查 target 规格的必填字段与形状。"""
    if not isinstance(t, dict):
        raise GuideError(BAD_TARGET, "target 必须是 JSON 对象")
    for k in ("path", "snippet"):
        if not t.get(k):
            raise GuideError(BAD_TARGET, "target 缺少 %s" % k, target_id=t.get("target_id"))
    if not t.get("kind"):
        raise GuideError(BAD_TARGET, "target 缺少 kind", target_id=t.get("target_id"))
    kind = str(t["kind"]).strip().lower()
    if kind not in KINDS:
        raise GuideError(BAD_TARGET, "kind 只能是 %s，收到 %s" % ("/".join(KINDS), t["kind"]),
                         target_id=t.get("target_id"))
    scope = t.get("scope")
    if scope is not None and not isinstance(scope, dict):
        raise GuideError(BAD_TARGET, "scope 必须是对象", target_id=t.get("target_id"))
    return kind


def _name_match(scope_name, want):
    """作用域名匹配：Python 允许只写方法名（末段）。"""
    if scope_name == want:
        return True
    if "." in scope_name and "." not in want:
        return scope_name.rsplit(".", 1)[-1] == want
    return False


def _norm_type(s):
    s = (s or "").strip()
    for ch in "*&[] ":
        s = s.replace(ch, "")
    if "<" in s:
        s = s.split("<", 1)[0]
    return s.replace("-", "_")


def resolve_scope(model, scope, strict=False):
    """返回 (Scope 或 None, 说明)。None 表示全文件范围。"""
    scope = scope or {}
    pkg = (scope.get("package") or "").strip()
    if pkg:
        mp = model.package or ""
        ok = (pkg == mp) or (model.lang == "py" and mp.endswith("." + pkg)) \
            or (model.lang == "rust" and _norm_type(pkg) == _norm_type(mp))
        if not ok:
            raise GuideError(SCOPE_NOT_FOUND, "包/模块不符：target=%s file=%s" % (pkg, mp),
                             package=pkg, file_package=mp)
    fn = (scope.get("function") or "").strip()
    recv = (scope.get("receiver") or "").strip()
    if not fn:
        if strict and not scope.get("allow_file_scope"):
            raise GuideError(SCOPE_NOT_FOUND,
                             "strict 模式要求 scope.function；文件级目标请显式写 allow_file_scope: true")
        return None
    cands = [s for s in model.scopes if not s.is_module and _name_match(s.name, fn)]
    if recv:
        cands = [s for s in cands if _norm_type(s.receiver) == _norm_type(recv)]
    if not cands:
        raise GuideError(
            SCOPE_NOT_FOUND, "文件 %s 里没有函数 %s%s" % (
                model.path, fn, ("(receiver %s)" % recv) if recv else ""),
            function=fn, receiver=recv,
            available=[s.name for s in model.scopes if not s.is_module][:40],
        )
    if len(cands) > 1:
        raise GuideError(
            AMBIGUOUS, "同名作用域有 %d 个，请补 receiver 或写全名" % len(cands),
            candidates=[{"scope": s.name, "receiver": s.receiver, "line": s.header_line} for s in cands],
        )
    return cands[0]


def _statements_for(model, scope):
    """取出要搜索的语句集合；全文件范围时去重（嵌套作用域会重复同一段语句）。"""
    if scope is not None:
        return list(scope.statements)
    seen = set()
    out = []
    for st in model.file_decls + [s for sc in model.scopes for s in sc.statements]:
        key = (st.start, st.end)
        if key in seen:
            continue
        seen.add(key)
        out.append(st)
    return out


def _innermost(cands):
    """只保留最内层候选：丢掉「包含别的候选」的外层容器语句。

    if/for 的语句文本天然包含体内的语句，同一个片段会同时命中外层与里层；
    保留外层会让行号落到 if 的起始行，与「讲哪条语句」不符。
    """
    keep = []
    for c in cands:
        is_container = False
        for o in cands:
            if o is c:
                continue
            if (o.stmt.start, o.stmt.end) == (c.stmt.start, c.stmt.end):
                continue  # 同一范围的不同候选（例如同一条语句里出现两次）保留为歧义
            if c.stmt.start <= o.stmt.start and o.stmt.end <= c.stmt.end:
                is_container = True
                break
        if not is_container:
            keep.append(c)
    return keep


def _accepts(cand, kind, want_decl_type):
    """候选是否满足 target 声明的语句类型。

    wait 不是语句类型，而是「语句里含阻塞调用」：
      1. 优先取片段范围内的等待 token（.Get/.Recv/.Wait/.await）；
      2. 片段只写了调用头时，若整条语句只有**一个**等待点，就用它——讲等待本来就该
         跳到 .Get 那一行，而不是多行调用的首行；
      3. 语句里多个等待点而片段没指名 → 不收，让它报 KIND_MISMATCH/AMBIGUOUS，
         绝不猜「第一个」。
    """
    st = cand.stmt
    if kind == "wait":
        inside = [w for w in st.wait_tokens if cand.start <= w[1] < cand.end]
        if inside:
            return {"token": inside[0], "source": "snippet"}
        uniq = {}
        for w in st.wait_tokens:
            uniq.setdefault(w[1], w)
        if len(uniq) == 1:
            only = list(uniq.values())[0]
            return {"token": only, "source": "statement"}
        return None
    if st.kind != kind:
        return None
    if kind == "declaration" and want_decl_type:
        if (st.decl_type or "") != want_decl_type:
            return None
    return {}


def _cand_brief(src, c, limit=200):
    text = src.slice(c.start, c.end).replace("\n", " ")
    if len(text) > limit:
        text = text[:limit] + "…"
    return {
        "line": src.line_of(c.start),
        "end_line": src.line_of(max(c.start, c.end - 1)),
        "kind": c.stmt.kind,
        "node": c.stmt.node,
        "decl_type": c.stmt.decl_type,
        "text": text,
        "statement_start_line": c.stmt.start_line,
    }


def locate(target, root, strict=False):
    """解析单个 target，返回结果 dict；失败抛 GuideError。

    外层统一补 target_id/path：诊断必须能指回是哪一个 target 失败的。
    """
    tid = target.get("target_id") or "" if isinstance(target, dict) else ""
    try:
        return _locate(target, root, strict)
    except GuideError as e:
        e.extra.setdefault("target_id", tid)
        if isinstance(target, dict) and target.get("path"):
            e.extra.setdefault("path", str(target.get("path")))
        raise


def _locate(target, root, strict=False):
    kind = validate_target(target)
    tid = target.get("target_id") or ""
    # 先做路径安全检查（PATH_ESCAPE），再推断语言：否则 `../../etc/passwd` 会因为
    # 没有扩展名被误报成 UNSUPPORTED，把「越界」这件事掩盖掉。
    rel = norm_rel(target["path"])
    resolve_rel(root, rel)                      # PATH_ESCAPE / FILE_NOT_FOUND
    lang = infer_lang(rel, target.get("lang"))
    src = SourceFile(root, rel)

    # 快照哈希：计划里带的 hash 与当前文件不一致，说明源码变过，必须重新核片段
    want_sha = (target.get("file_sha256") or "").strip().lower()
    if want_sha and want_sha != src.sha256:
        raise GuideError(SNIPPET_CHANGED, "文件 SHA-256 与 target 记录不一致",
                         target_id=tid, path=rel, expected=want_sha, actual=src.sha256)

    model = _BUILDERS[lang](src)
    scope = resolve_scope(model, target.get("scope"), strict=strict)
    snippet = normalize_snippet(target.get("snippet"))
    want_decl_type = (target.get("decl_type") or "").strip().lower()

    stmts = _statements_for(model, scope)
    matcher = Matcher(src.text)
    hits, mode = matcher.find(target.get("snippet"))

    matches = []
    rejected = {"comment": 0, "string": 0, "no_statement": 0}
    for (s, e) in hits:
        if model.comments.contains(s):
            rejected["comment"] += 1
            continue
        if model.strings.contains(s, strict=True):
            rejected["string"] += 1
            continue
        owners = [st for st in stmts if st.start <= s and e <= st.end]
        if not owners:
            rejected["no_statement"] += 1
            continue
        for st in owners:
            matches.append(Cand(st, s, e))

    if not matches:
        raise GuideError(
            ZERO_MATCH,
            "作用域内找不到片段（原文出现 %d 次，其中注释 %d / 字符串 %d / 不在任何语句内 %d）" % (
                len(hits), rejected["comment"], rejected["string"], rejected["no_statement"]),
            target_id=tid, path=rel, snippet=snippet, occurrences=len(hits),
            rejected=rejected, scope=scope.name if scope else "",
        )

    core = _innermost(matches)
    kinded = []
    for c in core:
        acc = _accepts(c, kind, want_decl_type)
        if acc is not None:          # {} 表示「类型匹配」，不能用真假判断
            kinded.append((c, acc))

    if not kinded:
        raise GuideError(
            KIND_MISMATCH,
            "片段命中的语句类型与 target 声明不符：要求 %s，实际 %s" % (
                kind, "/".join(sorted({c.stmt.kind for c in core}))),
            target_id=tid, path=rel, wanted_kind=kind,
            wanted_decl_type=want_decl_type or None,
            candidates=[_cand_brief(src, c) for c in core],
        )
    if len(kinded) > 1:
        raise GuideError(
            AMBIGUOUS, "作用域内有 %d 处同类型命中，无法唯一定位" % len(kinded),
            target_id=tid, path=rel,
            candidates=[_cand_brief(src, c) for c, _ in kinded],
        )

    cand, acc = kinded[0]
    st = cand.stmt
    line = src.line_of(cand.start)
    end_line = src.line_of(max(cand.start, cand.end - 1))
    wait_token = None
    if kind == "wait":
        # 讲等待要跳到 .Get/.Recv/.Wait 这一行，而不是整个调用表达式的首行
        tok = acc["token"]
        name, off, tline = tok[0], tok[1], tok[2]
        line = tline
        end_line = tline
        wait_token = {"name": name, "line": tline, "col": _col_of(src, off),
                      "resolved_from": acc["source"]}

    res = {
        "ok": True,
        "target_id": tid,
        "path": rel,
        "line": line,
        "end_line": end_line,
        "col": _col_of(src, cand.start),
        "scope": scope.name if scope else "",
        "package": model.package,
        "kind": kind,
        "decl_type": st.decl_type or None,
        "matched_text": src.slice(cand.start, cand.end),
        "line_text": src.line_text(line),
        "statement": {
            "kind": st.kind, "node": st.node,
            "start_line": st.start_line, "end_line": st.end_line,
            "text": (st.text[:400] + "…") if len(st.text) > 400 else st.text,
        },
        "file_sha256": src.sha256,
        "candidates": 1,
        "candidates_total": len(matches),
        "confidence": model.confidence,
        "match_mode": mode,
    }
    if mode == "loose":
        # 片段和源码的空格位置不一致（多半是跨行代码被连成一行），如实标出
        res["warnings"] = ["MATCH_MODE_LOOSE: 片段按「删除全部空白」匹配，源码里的空白位置与片段不同"]
    if wait_token:
        res["wait_token"] = wait_token
    if len(core) > 1:
        # 片段本身在作用域里多处出现，靠 kind 唯一确定——必须显式说明，不能悄悄选一个
        res["disambiguated_by"] = "kind"
        res["candidates_after_kind"] = 1
    if lang == "rust":
        res.setdefault("warnings", []).append(
            "RUST_LEXICAL_ONLY: 本定位器用词法扫描；Rust 语法树与编译检查另记，不以定位成功代替编译")
    if strict:
        res["strict"] = True
    return res


def _col_of(src, off):
    """字符偏移 -> 1 基字符列。"""
    ln = src.line_of(off)
    return off - src.line_starts[ln - 1] + 1
