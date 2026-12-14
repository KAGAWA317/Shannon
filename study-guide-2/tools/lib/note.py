"""check-note：校验 [SG2:<id>] 批注锚点。

首行格式（brief 第 7 节）：
    <普通整行注释符><空格>[SG2:<稳定语义ID>]<空格><第一句解释>

只认「注释符后面紧跟 [SG2:...]」的行；行尾批注、文档字符串里的同名字样都不算。
同一个 ID 在文件里必须唯一：0 处是 NOTE_NOT_FOUND，多处是 NOTE_DUPLICATE。
"""

import re

from .errors import GuideError, NOTE_NOT_FOUND, NOTE_DUPLICATE
from .source import SourceFile

_NOTE_RE = re.compile(r"^(\s*)(//|#)(\s*)\[SG2:([^\]]+)\]\s*(.*)$")
_ID_RE = re.compile(r"^[a-z0-9][a-z0-9.-]*$")

# 语言 -> 允许的整行注释符
_STYLE = {".go": "//", ".rs": "//", ".py": "#"}


def _line_comments(src):
    """只收词法上从行首空白之后开始的普通单行注释。"""
    import io
    import tokenize
    from .lang_go import goast_json
    from .lang_rust import lex
    if src.rel.endswith('.go'):
        rows = goast_json(src.abs).get('comments') or []
        return {c['sl'] for c in rows if c['sl'] == c['el'] and
                c['sc'] == len(src.line_text(c['sl'])) - len(src.line_text(c['sl']).lstrip(' \t')) + 1}
    if src.rel.endswith('.py'):
        try:
            return {t.start[0] for t in tokenize.generate_tokens(io.StringIO(src.text).readline)
                    if t.type == tokenize.COMMENT and not t.line[:t.start[1]].strip()}
        except (SyntaxError, tokenize.TokenError) as exc:
            raise GuideError('PARSE_ERROR', str(exc), path=src.rel) from exc
    if src.rel.endswith('.rs'):
        return {src.line_of(a) for a, _ in lex(src.text)[1] if src.text.startswith('//', a)
                and not src.text[src.text.rfind('\n', 0, a) + 1:a].strip()}
    return set()


def find_notes(src, note_id):
    """返回该 note_id 的所有命中行 [(lineno, 原文)]。"""
    hits = []
    allowed = _line_comments(src)
    style = '#' if src.rel.endswith('.py') else '//'
    for i, line in enumerate(src.text.split("\n"), start=1):
        m = _NOTE_RE.match(line)
        if (m and i in allowed and m.group(2) == style and m.group(3) == ' ' and
                m.group(4) == note_id and _ID_RE.fullmatch(note_id) and
                line.lstrip().startswith(style + ' [SG2:' + note_id + '] ') and m.group(5).strip()):
            hits.append((i, line.rstrip("\r")))
    return hits


def check_note(spec, root):
    if not isinstance(spec, dict):
        raise GuideError("BAD_TARGET", "note 规格必须是对象 {path, note_id}")
    path = spec.get("path")
    note_id = (spec.get("note_id") or "").strip()
    if not path or not note_id:
        raise GuideError("BAD_TARGET", "note 需要 path 与 note_id", note=spec)

    src = SourceFile(root, path)
    hits = find_notes(src, note_id)
    if not hits:
        raise GuideError(NOTE_NOT_FOUND, "文件里没有 [SG2:%s] 批注行" % note_id,
                         path=src.rel, note_id=note_id)
    if len(hits) > 1:
        raise GuideError(NOTE_DUPLICATE, "[SG2:%s] 出现 %d 次，必须唯一" % (note_id, len(hits)),
                         path=src.rel, note_id=note_id,
                         lines=[{"line": ln, "text": tx.strip()} for ln, tx in hits])

    line_no, text = hits[0]
    m = _NOTE_RE.match(text)
    warnings = []

    ext = "." + src.rel.rsplit(".", 1)[-1].lower() if "." in src.rel else ""
    want = _STYLE.get(ext)
    got = m.group(2)
    if want and got != want:
        warnings.append("注释符不符：%s 文件应使用 %s，这里用了 %s" % (ext, want, got))
    if not _ID_RE.match(note_id):
        warnings.append("note_id 只允许小写字母/数字/点/短横线：%s" % note_id)
    if not (m.group(5) or "").strip():
        warnings.append("批注首行缺少解释文字（[SG2:id] 之后应当直接跟第一句解释）")
    # 首行解释必须与 ID 同行（不做行尾批注的另一面：解释也要在首行）
    res = {
        "ok": True,
        "path": src.rel,
        "note_id": note_id,
        "line": line_no,
        "text": text,
        "indent": m.group(1),
        "comment": got,
        "body": (m.group(5) or "").strip(),
        "occurrences": 1,
        "file_sha256": src.sha256,
        "file_lines": src.line_count,
        "encoding": src.encoding,
        "eol": src.eol,
    }
    if warnings:
        res["warnings"] = warnings
    return res
