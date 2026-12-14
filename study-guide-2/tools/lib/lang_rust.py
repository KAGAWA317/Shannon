"""Rust 适配器：没有 Rust 工具链，只能做词法扫描。

必须做对的三件事（做错就会把注释/字符串当成代码）：
1. `//` 行注释、`/* */` **可嵌套**块注释；
2. 普通字符串（含转义）、字节串 `b"..."`、C 串 `c"..."`、原始串 `r"..."` / `r#"..."#` / `br##"..."##`；
3. 字符字面量 `'a'`、`'\\n'`、`'\\''` 与生命周期 `'a` 的区别——把 `&'a str` 当成字符字面量，
   会把后面一大段代码吞进字符串。

作用域用花括号深度确定，语句按「语句起始关键字」分类，并在 `--strict` 下如实标注
confidence=lexical：这只证明结构形状，不证明能编译。
"""

import bisect
import re

from .errors import GuideError, PARSE_ERROR
from .match import RangeSet
from .model import FileModel, Scope, Statement

# 原始字符串：可选 b/c 前缀 + r + 若干 # + 引号
_RAW = re.compile(r'(?:b|c)?r(#*)"')
_IDENT_START = re.compile(r"[A-Za-z_\u0080-\uffff]")
_IDENT_CONT = re.compile(r"[0-9A-Za-z_\u0080-\uffff]")

# 语句起始关键字 -> 类型
_KW_KIND = {
    "let": "assign",
    "if": "condition", "match": "condition", "while": "condition",
    "for": "condition", "loop": "condition",
    "return": "return",
    "fn": "declaration", "struct": "declaration", "enum": "declaration",
    "union": "declaration", "trait": "declaration", "impl": "declaration",
    "mod": "declaration", "const": "declaration", "static": "declaration",
    "type": "declaration", "use": "declaration", "extern": "declaration",
    "macro_rules": "declaration", "pub": "declaration",
}
_KW_DECL_TYPE = {
    "fn": "func", "struct": "struct", "enum": "enum", "union": "union",
    "trait": "trait", "impl": "impl", "mod": "mod", "const": "const",
    "static": "static", "type": "type", "use": "use", "extern": "extern",
    "macro_rules": "macro", "pub": "pub",
}
_WAIT_ATTRS = {"await", "recv", "wait", "join", "result"}


class Token:
    __slots__ = ("kind", "value", "start", "end")

    def __init__(self, kind, value, start, end):
        self.kind = kind
        self.value = value
        self.start = start
        self.end = end

    def __repr__(self):
        return "Token(%s,%r,%d)" % (self.kind, self.value, self.start)


def _skip_block_comment(text, i):
    """嵌套块注释：/* /* */ */ 必须配平。"""
    n = len(text)
    depth = 0
    while i < n:
        if text.startswith("/*", i):
            depth += 1
            i += 2
        elif text.startswith("*/", i):
            depth -= 1
            i += 2
            if depth == 0:
                return i
        else:
            i += 1
    return n


def _skip_string(text, i):
    """普通字符串，处理反斜杠转义（\\" 不算结束）。"""
    n = len(text)
    j = i + 1
    while j < n:
        c = text[j]
        if c == "\\":
            j += 2
            continue
        if c == '"':
            return j + 1
        j += 1
    return n


def _skip_raw(text, i, hashes):
    """原始字符串：以 "### 结尾，内部无反斜杠转义。"""
    n = len(text)
    j = i + 1
    close = '"' + "#" * hashes
    k = text.find(close, j)
    return n if k < 0 else k + len(close)


def _scan_char_or_lifetime(text, i):
    """区分字符字面量与生命周期。

    返回 (结束位置, 是否字符字面量)。
    """
    n = len(text)
    j = i + 1
    if j >= n:
        return n, False
    if text[j] == "\\":
        # 转义：\n \t \\ \' \" \0 \xNN \u{...}
        k = j + 1
        if k < n and text[k] == "u" and k + 1 < n and text[k + 1] == "{":
            m = text.find("}", k)
            k = (m + 1) if m >= 0 else k + 2
        elif k < n and text[k] == "x":
            k += 3
        else:
            k += 1
        if k < n and text[k] == "'":
            return k + 1, True
        return k, True
    # 单字符字面量 'a'
    if j + 1 < n and text[j + 1] == "'" and text[j] != "'":
        return j + 2, True
    # 其余当生命周期：'a / 'static
    k = j
    while k < n and _IDENT_CONT.match(text[k]):
        k += 1
    return (k if k > j else i + 1), False


def lex(text):
    """返回 (tokens, comment_ranges, string_ranges)。"""
    toks = []
    comments = []
    strings = []
    i = 0
    n = len(text)
    while i < n:
        c = text[i]
        if c in " \t\r\n":
            i += 1
            continue
        if text.startswith("//", i):
            j = text.find("\n", i)
            j = n if j < 0 else j
            comments.append((i, j))
            i = j
            continue
        if text.startswith("/*", i):
            j = _skip_block_comment(text, i)
            comments.append((i, j))
            i = j
            continue
        m = _RAW.match(text, i)
        if m and (i == 0 or not _IDENT_CONT.match(text[i - 1])):
            j = _skip_raw(text, m.end() - 1, len(m.group(1)))
            strings.append((i, j))
            toks.append(Token("str", text[i:j], i, j))
            i = j
            continue
        if c == '"':
            j = _skip_string(text, i)
            strings.append((i, j))
            toks.append(Token("str", text[i:j], i, j))
            i = j
            continue
        if c in "bc" and i + 1 < n and text[i + 1] == '"':
            j = _skip_string(text, i + 1)
            strings.append((i, j))
            toks.append(Token("str", text[i:j], i, j))
            i = j
            continue
        if c == "'":
            j, is_char = _scan_char_or_lifetime(text, i)
            if is_char:
                strings.append((i, j))
                toks.append(Token("char", text[i:j], i, j))
            else:
                toks.append(Token("lifetime", text[i:j], i, j))
            i = j
            continue
        if _IDENT_START.match(c):
            j = i + 1
            while j < n and _IDENT_CONT.match(text[j]):
                j += 1
            toks.append(Token("ident", text[i:j], i, j))
            i = j
            continue
        if c.isdigit():
            j = i + 1
            while j < n and (_IDENT_CONT.match(text[j]) or text[j] in "._"):
                j += 1
            toks.append(Token("num", text[i:j], i, j))
            i = j
            continue
        for op in ("->", "=>", "::", "..=", "...", "..", "&&", "||", "==", "!=", "<=", ">=", "+=", "-=", "*=", "/="):
            if text.startswith(op, i):
                toks.append(Token("punct", op, i, i + len(op)))
                i += len(op)
                break
        else:
            toks.append(Token("punct", c, i, i + 1))
            i += 1
    return toks, comments, strings


def _find_body_open(toks, start_idx, end_idx):
    """从 fn 名字之后找函数体 `{`；遇到 `;` 说明是 trait 里的无体声明。"""
    paren = 0
    for k in range(start_idx, end_idx):
        v = toks[k].value
        if v in ("(", "["):
            paren += 1
        elif v in (")", "]"):
            paren -= 1
        elif v == "{" and paren <= 0:
            return k
        elif v == ";" and paren <= 0:
            return -1
    return -1


def _match_brace(toks, open_idx, end_idx):
    depth = 0
    for k in range(open_idx, end_idx):
        v = toks[k].value
        if v == "{":
            depth += 1
        elif v == "}":
            depth -= 1
            if depth == 0:
                return k
    return end_idx - 1


def _stmt_keyword(toks, s_idx, e_idx):
    """跳过 `#[...]` 属性，返回语句真正的起始关键字。"""
    k = s_idx
    while k <= e_idx:
        if toks[k].value == "#":
            k += 1
            if k <= e_idx and toks[k].value == "[":
                depth = 0
                while k <= e_idx:
                    if toks[k].value == "[":
                        depth += 1
                    elif toks[k].value == "]":
                        depth -= 1
                        if depth == 0:
                            k += 1
                            break
                    k += 1
            continue
        if toks[k].value == "pub":
            # pub(crate) 形式
            k += 1
            if k <= e_idx and toks[k].value == "(":
                depth = 0
                while k <= e_idx:
                    if toks[k].value == "(":
                        depth += 1
                    elif toks[k].value == ")":
                        depth -= 1
                        if depth == 0:
                            k += 1
                            break
                    k += 1
            continue
        if toks[k].value in ("async", "unsafe", "const", "extern") and k + 1 <= e_idx:
            # `async fn` / `unsafe impl` / `const fn`：把修饰词吃掉，但 const 本身也是声明
            nxt = toks[k + 1].value
            if nxt in ("fn", "impl", "trait", "struct", "enum", "unsafe", "extern", "move", "{"):
                if toks[k].value == "const" and nxt == "{":
                    return "const"
                k += 1
                continue
        return toks[k].value
    return ""


def _split_statements(toks, body_open, body_close):
    """按花括号深度与 `;` 切分函数体语句，返回 [(start_idx, end_idx)]。"""
    out = []
    depth = 0
    s = None
    i = body_open + 1
    while i < body_close:
        t = toks[i]
        if depth == 0 and s is None:
            s = i
        if t.value == "fn" and depth == 0:
            # 嵌套 fn item（只在最外层语句深度处理）：整段算一条声明语句，体内不再切分。
            # impl 块内的 fn 交给正常花括号计数，否则会把整个 impl 语句的起点弄丢。
            b = _find_body_open(toks, i + 1, body_close)
            if b > 0:
                c = _match_brace(toks, b, body_close + 1)
                out.append((s if s is not None else i, c))
                s = None
                i = c + 1
                continue
        if t.value == "{":
            depth += 1
        elif t.value == "}":
            depth -= 1
            if depth <= 0:
                depth = 0
                nxt = toks[i + 1].value if i + 1 < body_close else None
                if nxt in (";", "else", ".", "?", "as", ")"):
                    pass
                else:
                    if s is not None:
                        out.append((s, i))
                    s = None
        elif t.value == ";" and depth == 0:
            if s is not None:
                out.append((s, i))
            s = None
        i += 1
    if s is not None:
        out.append((s, body_close - 1))
    return out


def _wait_tokens(toks, s_idx, e_idx, src):
    res = []
    for k in range(s_idx, min(e_idx + 1, len(toks))):
        t = toks[k]
        if t.kind != "ident":
            continue
        if t.value == "await":
            res.append(("await", t.start, src.line_of(t.start)))
        elif t.value in _WAIT_ATTRS and k > 0 and toks[k - 1].value == ".":
            res.append((t.value, t.start, src.line_of(t.start)))
    return res


def build_model(src):
    toks, comments, strings = lex(src.text)
    if not toks:
        raise GuideError(PARSE_ERROR, "Rust 文件里没有可识别 token", path=src.rel)
    model = FileModel(path=src.rel, lang="rust", package=_crate_name(src.rel), confidence="lexical")
    model.comments = RangeSet(comments)
    model.strings = RangeSet(strings)
    model.notes.append("Rust 无工具链：仅词法扫描，不保证能编译")

    n = len(toks)
    depth = 0
    containers = []  # [(depth_at_open, name)]
    fn_spans = []    # [(name, container, fn_tok_idx, body_open, body_close)]

    for i, t in enumerate(toks):
        if t.value == "{":
            depth += 1
        elif t.value == "}":
            depth -= 1
            while containers and containers[-1][0] > depth:
                containers.pop()
        elif t.value in ("impl", "trait") and t.kind == "ident":
            name = _container_name(toks, i, n)
            if name:
                containers.append((depth + 1, name))
        elif t.value == "fn" and t.kind == "ident":
            if i + 1 < n and toks[i + 1].kind == "ident":
                name = toks[i + 1].value
                b = _find_body_open(toks, i + 2, n)
                if b > 0:
                    c = _match_brace(toks, b, n)
                    container = containers[-1][1] if containers else ""
                    fn_spans.append((name, container, i, b, c))

    for name, container, fn_idx, b, c in fn_spans:
        sc = Scope(
            name=name, package=model.package, receiver=container,
            start=toks[b].start, end=toks[c].end,
            start_line=src.line_of(toks[b].start), end_line=src.line_of(toks[c].start),
            header_line=src.line_of(toks[fn_idx].start),
        )
        # 函数声明本身可定位（kind=declaration）；起点往前吃掉 pub/async/unsafe 等修饰词
        decl_idx = _modifier_start(toks, fn_idx)
        sc.statements.append(Statement(
            kind="declaration", node="fn", start=toks[decl_idx].start, end=toks[c].end,
            start_line=src.line_of(toks[decl_idx].start), end_line=src.line_of(toks[c].start),
            decl_type="func", text=src.slice(toks[decl_idx].start, toks[c].end),
        ))
        for s_idx, e_idx in _split_statements(toks, b, c):
            kw = _stmt_keyword(toks, s_idx, e_idx)
            kind = _KW_KIND.get(kw)
            if kind is None:
                # 无关键字：含调用括号当 call，否则当赋值/其他动作
                kind = "call" if any(toks[k].value == "(" for k in range(s_idx, e_idx + 1)) else "assign"
            if kw == "else":
                kind = "condition"
            st_start = toks[s_idx].start
            st_end = toks[e_idx].end
            sc.statements.append(Statement(
                kind=kind, node=kw or "expr", start=st_start, end=st_end,
                start_line=src.line_of(st_start), end_line=src.line_of(toks[e_idx].start),
                wait_tokens=_wait_tokens(toks, s_idx, e_idx, src),
                decl_type=_KW_DECL_TYPE.get(kw, ""),
                text=src.slice(st_start, st_end),
            ))
        model.scopes.append(sc)

    # 文件级声明：不在任何 fn 体内的声明语句（struct/enum/impl/trait/use/const/static/type/mod）
    fn_ranges = [(toks[b].start, toks[c].end) for _, _, _, b, c in fn_spans]
    for s_idx, e_idx in _split_statements(toks, -1, n):
        st_start = toks[s_idx].start
        if any(a <= st_start < z for a, z in fn_ranges):
            continue
        kw = _stmt_keyword(toks, s_idx, e_idx)
        if kw not in _KW_KIND or _KW_KIND[kw] != "declaration":
            continue
        model.file_decls.append(Statement(
            kind="declaration", node=kw, start=st_start, end=toks[e_idx].end,
            start_line=src.line_of(st_start), end_line=src.line_of(toks[e_idx].start),
            decl_type=_KW_DECL_TYPE.get(kw, ""), text=src.slice(st_start, toks[e_idx].end),
        ))
    return model


def _modifier_start(toks, fn_idx):
    """从 `fn` 往前吃掉 pub/async/unsafe/const/extern，让 `pub async fn` 也能被整体命中。"""
    i = fn_idx
    while i > 0 and toks[i - 1].value in ("pub", "async", "unsafe", "const", "extern"):
        i -= 1
    return i


def _container_name(toks, i, n):
    """impl<T> Foo<T> for Bar -> Bar；impl Foo -> Foo。"""
    idents = []
    angle = 0
    saw_for = False
    for k in range(i + 1, min(i + 40, n)):
        v = toks[k].value
        if v == "<":
            angle += 1
        elif v == ">":
            angle -= 1
        elif v == "{":
            break
        elif toks[k].kind == "ident" and angle <= 0:
            if v == "for":
                saw_for = True
                idents = []
                continue
            if v in ("dyn", "mut", "where"):
                continue
            idents.append(v)
    if not idents:
        return ""
    return idents[-1] if saw_for else idents[0]


def _crate_name(rel):
    p = rel.replace("\\", "/")
    parts = [x for x in p.split("/") if x]
    if parts and parts[0] == "rust":
        parts = parts[1:]
    if "src" in parts:
        parts = parts[:parts.index("src")]
    return parts[0] if parts else ""
