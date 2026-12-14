"""annotate.py — 源码教学批注的计划、应用与回滚。

设计目标（总控 Prompt 第 7.3 节）：

1. **定基线**：记录每个候选文件的 SHA-256、编码、BOM、行尾、文件尾换行。
2. **先计划**：计划里写清文件、前置 hash、精确插入点、新文本、反向操作。
3. **先预演**：在内存里执行变更，然后「把插入的字节原样去掉」必须和原文件逐字节相同。
4. **再查语义**：插入的每一行都必须是该语言的独立整行注释；不允许行尾批注。
5. **串行应用**：写前重新核对 hash；写后记录新 hash 与变更状态。
6. **可逆且可重复**：同一计划再跑一次不得重复插入。

只做整行插入。删除旧教学块是另一类操作，必须单独取证（git blame + 完整块边界），
本模块刻意不提供「按行号范围删」的通用入口，只提供显式的 remove_block 并强制要求
块边界与被删文本的指纹。

命令行：
    python tools/annotate.py plan   --plan <plan.json> --out <plan-resolved.json>
    python tools/annotate.py apply  --plan <plan.json> --changes <dir>
    python tools/annotate.py verify --plan <plan.json>
    python tools/annotate.py rollback --changes <dir> [--yes]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys

COMMENT_PREFIX = {"go": "//", "rust": "//", "python": "#", "py": "#"}

SG2_RE = re.compile(r"^\s*(?://|#)\s*\[SG2:([A-Za-z0-9._-]+)\]")


class AnnotateError(Exception):
    def __init__(self, code, message, detail=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = detail or {}

    def to_dict(self):
        d = {"ok": False, "error": self.code, "message": self.message}
        d.update(self.detail)
        return d


# --------------------------------------------------------------------------
# 文件事实
# --------------------------------------------------------------------------

def read_bytes(path):
    with open(path, "rb") as f:
        return f.read()


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def file_facts(path):
    data = read_bytes(path)
    has_bom = data.startswith(b"\xef\xbb\xbf")
    body = data[3:] if has_bom else data
    crlf = body.count(b"\r\n")
    lf = body.count(b"\n") - crlf
    return {
        "sha256": sha256(data),
        "bytes": len(data),
        "bom": has_bom,
        "eol": "crlf" if crlf > lf else "lf",
        "ends_with_newline": data.endswith(b"\n"),
    }


def split_lines(data):
    """按 \\n 切分，保留每行原来的 \\r。返回 (lines, eol_bytes, trailing_nl)。

    注意：切出来的每段尾部可能还挂着 \\r（CRLF 文件）。这里统一剥掉，
    再由 eol 统一拼回，避免出现 \\r\\r\\n。文件里若混用两种行尾，直接拒绝，
    因为「重拼后逐字节相同」这件事在混合行尾下无法用单一 eol 保证。
    """
    crlf = data.count(b"\r\n")
    lf_only = data.count(b"\n") - crlf
    if crlf and lf_only:
        raise AnnotateError("MIXED_EOL", "文件混用 CRLF 与 LF，拒绝自动改写")
    eol = b"\r\n" if crlf else b"\n"

    parts = data.split(b"\n")
    trailing_nl = data.endswith(b"\n")
    if trailing_nl:
        parts = parts[:-1]
    parts = [p[:-1] if p.endswith(b"\r") else p for p in parts]
    return parts, eol, trailing_nl


def join_lines(parts, eol, trailing_nl):
    out = eol.join(parts)
    if trailing_nl:
        out += eol
    return out


# --------------------------------------------------------------------------
# 定位
# --------------------------------------------------------------------------

def _find_scope_range(lines, lang, function):
    """粗定位函数行范围，用于把同名行收敛到唯一一个函数里。

    Go/Python/Rust 的缩进与花括号规则不同，这里只做「从函数声明开始，
    到缩进回落到声明级别为止」的块扫描，够用且不猜测语义。
    """
    if not function:
        return None
    decl_re = re.compile(
        r"^\s*(func\s+(\([^)]*\)\s*)?" + re.escape(function) + r"\b"
        r"|def\s+" + re.escape(function) + r"\b"
        r"|async\s+def\s+" + re.escape(function) + r"\b"
        r"|(pub\s+)?(async\s+)?fn\s+" + re.escape(function) + r"\b"
        r")"
    )
    start = None
    base_indent = None
    nest = 0  # Python 多行签名：括号未配平前不要用缩进判结束
    for i, raw in enumerate(lines):
        text = raw.decode("utf-8", "replace").rstrip("\r")
        if start is None:
            if decl_re.match(text):
                start = i
                base_indent = len(text) - len(text.lstrip())
                if lang in ("python", "py"):
                    nest = text.count("(") - text.count(")")
        else:
            if lang in ("python", "py") and nest > 0:
                nest += text.count("(") - text.count(")")
                continue
            if not text.strip():
                continue
            indent = len(text) - len(text.lstrip())
            # 花括号语言：遇到与声明同缩进的右括号即视为结束
            if text.strip() in ("}", "};", "})", "})") and indent <= (base_indent or 0):
                return (start, i)
            if lang in ("python", "py"):
                # Python 靠缩进：出现缩进不大于声明且不是装饰器/注释的空行后即结束
                if indent <= (base_indent or 0) and not text.strip().startswith("#"):
                    return (start, i - 1)
    return (start, len(lines) - 1) if start is not None else None


def resolve_insert_index(lines, before_text, scope_function, lang, preceded_by=(), followed_by=()):
    """找到「内容等于 before_text」的唯一一行，返回 (index, indent_str)。"""
    needle = before_text.strip()
    hits = []
    for i, raw in enumerate(lines):
        text = raw.decode("utf-8", "replace").rstrip("\r")
        if text.strip() == needle:
            hits.append(i)

    scope = _find_scope_range(lines, lang, scope_function) if scope_function else None
    if scope_function and scope is None:
        raise AnnotateError('SCOPE_NOT_FOUND', '找不到指定函数：%s' % scope_function)
    lo, hi = scope or (0, len(lines) - 1)
    def adjacent(i):
        a, b = i - len(preceded_by), i + 1 + len(followed_by)
        if a < lo or b > hi + 1:
            return False
        nearby = lines[a:i] + lines[i + 1:b]
        return [s.decode('utf-8').strip() for s in nearby] == [
            s.strip() for s in (*preceded_by, *followed_by)]
    hits = [i for i in hits if adjacent(i)]

    if len(hits) == 0:
        raise AnnotateError("ANCHOR_NOT_FOUND",
                            "找不到待插入的那一行：%r（作用域=%s）" % (needle, scope_function or "全文件"))
    if len(hits) > 1:
        raise AnnotateError("ANCHOR_AMBIGUOUS",
                            "锚点命中 %d 行，需要更长的原文或更窄的作用域" % len(hits),
                            {"candidates": [i + 1 for i in hits]})

    idx = hits[0]
    text = lines[idx].decode("utf-8", "replace").rstrip("\r")
    indent = text[: len(text) - len(text.lstrip())]
    return idx, indent


def existing_notes(lines, note_id):
    out = []
    for i, raw in enumerate(lines):
        text = raw.decode("utf-8", "replace").rstrip("\r")
        m = SG2_RE.match(text)
        if m and m.group(1) == note_id:
            out.append(i)
    return out


# --------------------------------------------------------------------------
# 计划校验
# --------------------------------------------------------------------------

def _lang(rel):
    return {'.py': 'python', '.rs': 'rust', '.go': 'go'}.get(os.path.splitext(rel)[1])


def _source(root, rel):
    if (not rel or not _lang(rel) or ':' in rel or '\\' in rel or
            any(part in ('', '.', '..', 'vendor', 'third_party', 'generated', 'study-guide',
                         'study-guide-2', '.git') for part in rel.split('/')) or
            rel.endswith(('.pb.go', '_test.go', '_pb2.py', '_pb2_grpc.py'))):
        raise AnnotateError('PATH_ESCAPE', str(rel))
    path = os.path.abspath(os.path.join(root, rel))
    if os.path.normcase(os.path.realpath(path)) != os.path.normcase(path) or not os.path.isfile(path):
        raise AnnotateError('UNSAFE_SOURCE', rel)
    if re.search(rb'(?im)^\s*(?://|#)\s*(?:Code generated|@generated)', read_bytes(path)[:2048]):
        raise AnnotateError('GENERATED_SOURCE', rel)
    return path


def validate_plan(root, plan):
    ops = plan.get("ops") or []
    problems = []
    warnings = []
    if not ops:
        problems.append({'error': 'EMPTY_PLAN'})

    seen_ids = {}
    for n, op in enumerate(ops):
        rel = op.get("file")
        if not op.get("op"):
            problems.append({"op": n, "error": "MISSING_OP"})
            continue
        if op["op"] not in ("insert_note", "remove_block"):
            problems.append({"op": n, "error": "UNKNOWN_OP", "value": op["op"]})
            continue

        try:
            abs_path = _source(root, rel)
        except AnnotateError as e:
            problems.append({'op': n, 'error': e.code, 'file': rel})
            continue
        facts = file_facts(abs_path)
        if facts['bom'] or op.get('expect_sha256') != facts['sha256']:
            problems.append({'op': n, 'error': 'BOM' if facts['bom'] else 'SHA_MISMATCH',
                             'file': rel, 'actual': facts['sha256']})
        if op['op'] == 'remove_block' and not op.get('reason'):
            problems.append({'op': n, 'error': 'MISSING_REASON'})

        if op["op"] == "insert_note":
            nid = op.get("note_id") or ""
            if not re.fullmatch(r"[a-z0-9][a-z0-9.-]*", nid):
                problems.append({"op": n, "error": "BAD_NOTE_ID", "note_id": nid})
            prior = [k for k, v in seen_ids.items() if v == nid]
            if prior:
                problems.append({"op": n, "error": "DUPLICATE_NOTE_ID_IN_PLAN", "note_id": nid})
            seen_ids[n] = nid

            payload = op.get("lines") or []
            if not payload:
                problems.append({"op": n, "error": "EMPTY_NOTE", "note_id": nid})
                continue
            lang = op.get("lang") or op.get("lang_guess") or "go"
            prefix = COMMENT_PREFIX.get(lang)
            if not prefix or COMMENT_PREFIX.get(_lang(rel)) != prefix or (lang == 'go') != rel.endswith('.go'):
                problems.append({"op": n, "error": "UNKNOWN_LANG", "lang": lang})
            else:
                first = payload[0].strip()
                stripped = first[len(prefix):].strip() if first.startswith(prefix) else first
                if not first.startswith(prefix + " [SG2:%s] " % nid):
                    problems.append({"op": n, "error": "FIRST_LINE_MUST_CARRY_ID",
                                     "note_id": nid, "first": first[:80]})
                for k, ln in enumerate(payload):
                    if "\n" in ln or "\r" in ln:
                        problems.append({"op": n, "error": "EMBEDDED_NEWLINE", "line": k})
                    if not ln.strip().startswith(prefix + " ") or (k and "[SG2:" in ln):
                        problems.append({"op": n, "error": "NOT_A_COMMENT_LINE", "line": k,
                                         "text": ln[:80]})

    return {"ok": not problems, "ops": len(ops), "problems": problems, "warnings": warnings}


# --------------------------------------------------------------------------
# 预演
# --------------------------------------------------------------------------

def _check_edit(rel, before, after, index, count, insert):
    from lib.guard import verify_edit
    from lib.errors import GuideError
    try:
        return verify_edit(rel, before, after, index, count, insert)
    except (SyntaxError, ImportError, ValueError, GuideError) as exc:
        raise AnnotateError('UNSAFE_POSITION', '%s: %s' % (rel, str(exc)[:170])) from exc


def simulate(root, plan):
    """在内存里执行全部操作并做逐字节可逆校验。返回每步的详细结果。"""
    results = []
    files = {}      # abs_path -> 当前内容
    originals = {}  # abs_path -> 原始内容

    for n, op in enumerate(plan.get("ops") or []):
        rel = op["file"]
        abs_path = os.path.abspath(os.path.join(root, rel))
        if abs_path not in files:
            files[abs_path] = read_bytes(abs_path)
            originals[abs_path] = files[abs_path]
        if sha256(originals[abs_path]) != op.get('expect_sha256'):
            raise AnnotateError('SHA_MISMATCH', rel)
        orig = files[abs_path]

        parts, eol, trailing = split_lines(orig)
        lang = op.get("lang") or ("python" if rel.endswith(".py") else "rust" if rel.endswith(".rs") else "go")

        if op["op"] == "insert_note":
            nid = op["note_id"]
            dup = existing_notes(parts, nid)
            if dup:
                raise AnnotateError('NOTE_ALREADY_PRESENT', '已有 ID 需原批次完整回执：' + nid)
            idx, indent = resolve_insert_index(parts, op['before'], (op.get('scope') or {}).get('function'),
                                               lang, op.get('preceded_by', []), op.get('followed_by', []))
            payload = op["lines"]
            new_lines = []
            for ln in payload:
                # 统一由 anchor 缩进决定层级：fragment 里可能已带缩进，
                # 直接拼接会写出两倍缩进（曾发生 13 处）。
                new_lines.append((indent + ln.lstrip(" \t")).encode("utf-8") + eol)

            inserted = b"".join(new_lines)
            head = b"".join(p + eol for p in parts[:idx])
            tail = orig[len(head):]
            candidate = head + inserted + tail

            # 可逆性：把插入的字节原样去掉，必须还原成原文件
            if candidate[:len(head)] + candidate[len(head) + len(inserted):] != orig:
                raise AnnotateError("REVERSIBILITY_FAILED", "插入后无法逐字节还原：%s" % rel)

            files[abs_path] = candidate
            results.append({
                "op": n, "status": "INSERT", "note_id": nid, "file": rel,
                "syntax": _check_edit(rel, orig, candidate, idx, len(payload), True),
                "insert_at_line": idx + 1, "indent": repr(indent),
                "lines_added": len(payload),
                "orig_sha256": sha256(orig), "new_sha256": sha256(candidate),
            })

        elif op["op"] == "remove_block":
            # 必须给被删文本的精确指纹，不接受「按行号删」
            target = (op.get("fingerprint") or "").encode("utf-8")
            if not target:
                raise AnnotateError("MISSING_FINGERPRINT", "remove_block 必须提供 fingerprint")
            occurrences = orig.count(target)
            if occurrences != 1:
                raise AnnotateError("FINGERPRINT_NOT_UNIQUE",
                                    "被删文本在文件中出现 %d 次" % occurrences)
            idx = orig.find(target)
            if (idx and orig[idx-1:idx] != b'\n') or not target.endswith(eol):
                raise AnnotateError('PARTIAL_BLOCK', rel)
            if not re.search(rb'\[CH[0-9]{2}\]', target):
                raise AnnotateError('UNVERIFIED_LEGACY', rel)
            body = target.strip()
            prefix = COMMENT_PREFIX[_lang(rel)].encode()
            blines = body.splitlines()
            # Go 的块注释以第一个 */ 结束，正文 glob 不是第二个块；Rust 支持嵌套，保守拒绝。
            block_ok = (prefix == b'//' and body.startswith(b'/*') and
                        not body.startswith((b'/**',b'/*!')) and body.endswith(b'*/') and
                        body.find(b'*/',2) == len(body)-2 and
                        (rel.endswith('.go') or body.count(b'/*') == 1))
            # 独立单行只认这一行；多行只收完整教学横幅，不能向外扩张到相邻普通注释。
            stripped = [ln.strip() for ln in blines]
            frame = prefix + b' ' + '═'.encode('utf-8')
            marked = prefix + b' [CH'
            one_line = len(stripped)==1 and stripped[0].startswith(marked)
            framed = (len(stripped)>=3 and stripped[0]==stripped[-1] and
                      stripped[0].startswith(frame) and stripped[1].startswith(marked) and
                      all(re.fullmatch(re.escape(prefix)+rb' +[0-9]+[.] +.+', ln)
                          for ln in stripped[2:-1]))
            if (b'[SG2:' in body or len(re.findall(rb'\[CH[0-9]{2}\]',body)) != 1 or
                    not (one_line or framed or block_ok)):
                raise AnnotateError('MIXED_BLOCK', rel)
            candidate = orig[:idx] + orig[idx + len(target):]
            # 可逆性：把原片段按原位插回，必须逐字节还原。
            # 不能用 candidate + target（那只对 EOF 删除成立）。
            if candidate[:idx] + target + candidate[idx:] != orig:
                raise AnnotateError("REVERSIBILITY_FAILED", "删除后无法还原：%s" % rel)
            files[abs_path] = candidate
            results.append({
                "op": n, "status": "REMOVE", "file": rel,
                "syntax": _check_edit(rel, orig, candidate, orig[:idx].count(b'\n'), target.count(b'\n'), False),
                "bytes_removed": len(target), "offset": idx,
                "orig_sha256": sha256(orig), "new_sha256": sha256(candidate),
            })

    return {"ok": True, "steps": results, "files": files, "originals": originals}


# --------------------------------------------------------------------------
# 应用
# --------------------------------------------------------------------------

def _directory(root, changes, batch):
    if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9._-]*', batch or ''):
        raise AnnotateError('INVALID_BATCH', '需要明确的批次 ID')
    folder = os.path.abspath(os.path.join(changes, batch))
    allowed = os.path.join(os.path.realpath(root), 'study-guide-2', '_work')
    if (not os.path.normcase(folder).startswith(os.path.normcase(allowed + os.sep)) or
            os.path.normcase(os.path.realpath(folder)) != os.path.normcase(folder)):
        raise AnnotateError('PATH_ESCAPE', '批次须位于 study-guide-2/_work 内')
    return folder


def _replace(path, expected, data):
    import tempfile
    import shutil
    # 在同一卷准备文件。替换前重新读取实际内容，绝不盲写或覆盖冲突。
    with tempfile.NamedTemporaryFile(dir=os.path.dirname(path), prefix='.sg2-', delete=False) as f:
        tmp = f.name
        try:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        except Exception:
            f.close()
            os.unlink(tmp)
            raise
    try:
        if os.path.lexists(path):
            if os.path.islink(path) or expected is None or read_bytes(path) != expected:
                raise AnnotateError('DRIFT_BEFORE_WRITE', os.path.basename(path))
            shutil.copymode(path, tmp)
        elif expected is not None:
            raise AnnotateError('DRIFT_BEFORE_WRITE', os.path.basename(path))
        os.replace(tmp, path)
        if read_bytes(path) != data:
            raise AnnotateError('WRITE_VERIFY_FAILED', os.path.basename(path))
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def _json_bytes(obj):
    return (json.dumps(obj, ensure_ascii=False, indent=2) + '\n').encode('utf-8')


def _load(path):
    if os.path.islink(path) or not os.path.isfile(path):
        raise AnnotateError('NO_APPLIED_LOG', os.path.basename(path))
    return json.loads(read_bytes(path))


def _require(condition, label):
    if not condition:
        raise AnnotateError('INVALID_RECEIPT', label)


def _reverse(ops, steps, rel, data, dry_run):
    # 用每一步写入时的坐标逆序重建，不扫描邻接的普通注释。
    details = []
    for n in reversed(range(len(ops))):
        op, step = ops[n], steps[n]
        if op['file'] != rel:
            continue
        _require(step.get('op') == n and step.get('file') == rel and
                 step.get('new_sha256') == sha256(data), '步骤输出不符：%s:%s' % (rel, n))
        if op['op'] == 'insert_note':
            pos = step['insert_at_line'] - 1
            count, nid = len(op['lines']), op['note_id']
            parts, eol, trailing = split_lines(data)
            _require(step['status'] == 'INSERT' and step['note_id'] == nid and
                     count == step['lines_added'] and count > 0 and
                     existing_notes(parts, nid) == [pos] and pos + count < len(parts), nid)
            anchor = parts[pos + count].decode('utf-8')
            indent = anchor[:len(anchor) - len(anchor.lstrip(' \t'))]
            actual = parts[pos:pos + count]
            expected = [(indent + s.lstrip(' \t')).encode('utf-8') for s in op['lines']]
            _require(anchor.strip() == op['before'].strip() and actual == expected and
                     all(s.lstrip().startswith(COMMENT_PREFIX[_lang(rel)].encode()) for s in actual), nid)
            data = join_lines(parts[:pos] + parts[pos + count:], eol, trailing)
            details.append(dict(file=rel, note_id=nid, status='ROLLBACK', lines=count, dry_run=dry_run))
        elif op['op'] == 'remove_block':
            offset, block = step.get('offset'), op['fingerprint'].encode('utf-8')
            _require(step['status'] == 'REMOVE' and step['bytes_removed'] == len(block) and
                     isinstance(offset, int) and 0 <= offset <= len(data), '缺少可证实的原位偏移：' + rel)
            data = data[:offset] + block + data[offset:]
            details.append(dict(file=rel, status='RESTORE_BLOCK', bytes=len(block), dry_run=dry_run))
        else:
            raise AnnotateError('UNKNOWN_OP', str(n))
        _require(step['orig_sha256'] == sha256(data), '步骤前置哈希不符：%s:%s' % (rel, n))
    return data, details


def _inspect(root, plan, log, batch, dry_run, resume=False):
    ops, steps, entries = plan.get('ops'), log.get('steps'), log.get('files')
    _require(batch == plan['batch'] == log['batch'] and ops and steps and entries and
             len(ops) == len(steps), '批次名或步骤数不符')
    by_name = {item['file']: item for item in entries}
    _require(len(by_name) == len(entries) and set(by_name) == {o['file'] for o in ops}, '文件清单不完整')
    paths, staged, report = set(), [], []
    for entry in entries:
        rel = entry['file']
        path = _source(root, rel)
        _require(os.path.normcase(path) not in paths, '文件重复')
        paths.add(os.path.normcase(path))
        cur = read_bytes(path)
        if resume and sha256(cur) == entry['before']:
            staged.append((path, cur, None))
            continue
        if sha256(cur) != entry['after']:
            raise AnnotateError('DRIFT_BLOCKS_ROLLBACK', rel, {'expected': entry['after'], 'actual': sha256(cur)})
        orig, details = _reverse(ops, steps, rel, cur, dry_run)
        _require(sha256(orig) == entry['before'] and all(o.get('expect_sha256') == entry['before']
                 for o in ops if o['file'] == rel), '批次前置哈希不符：' + rel)
        staged.append((path, cur, orig))
        report.extend(details)
    return staged, report


def _commit(staged):
    touched = []
    try:
        for path, before, after in staged:
            if after is not None:
                _replace(path, before, after)
                touched.append((path, before, after))
    except Exception:
        for path, before, after in reversed(touched):
            if read_bytes(path) == after:
                _replace(path, after, before)
        raise


def apply_plan(root, plan, changes_dir):
    batch = plan.get('batch')
    folder = _directory(root, changes_dir, batch)
    receipt, manifest, pending = [os.path.join(folder, fn) for fn in ('applied.json', 'plan.json', 'pending.json')]
    if os.path.lexists(receipt):
        _require(_load(manifest) == plan, '批次 ID 已占用且计划不同')
        log = _load(receipt)
        _inspect(root, plan, log, batch, True)
        return dict(ok=True, batch=batch, status='ALREADY_APPLIED', files=[], steps=log['steps'])
    if os.path.lexists(pending):
        _require(_load(manifest) == plan, '存在另一项待核验写入')
        log = _load(pending)
        staged, _ = _inspect(root, plan, log, batch, True, resume=True)
        if all(after is not None for path, cur, after in staged):
            _replace(receipt, None, _json_bytes(log))
            return dict(ok=True, status='RECOVERED_RECEIPT', **log)
        if any(after is not None for path, cur, after in staged):
            raise AnnotateError('PARTIAL_BATCH', '部分写入，先预演本批 rollback，再决定是否撤销。')
    v = validate_plan(root, plan)
    if not v['ok']:
        raise AnnotateError('PLAN_INVALID', '计划未通过预审', {'problems': v['problems']})
    sim = simulate(root, plan)
    staged, written = [], []
    for path, candidate in sim['files'].items():
        orig = sim['originals'][path]
        rel = os.path.relpath(path, root).replace('\\', '/')
        back, _ = _reverse(plan['ops'], sim['steps'], rel, candidate, True)
        _require(orig == back and orig == read_bytes(path), rel)
        staged.append((path, orig, candidate))
        written.append(dict(file=rel, before=sha256(orig), after=sha256(candidate), status='WRITTEN'))
    log = dict(batch=batch, steps=sim['steps'], files=written)
    os.makedirs(folder, exist_ok=True)
    for path, content in ((manifest, plan), (pending, log)):
        if os.path.lexists(path):
            _require(_load(path) == content, '预备日志或计划冲突')
        else:
            _replace(path, None, _json_bytes(content))
    _commit(staged)
    _inspect(root, plan, log, batch, True)
    _replace(receipt, None, _json_bytes(log))
    return dict(ok=True, changes_dir=folder, **log)


def rollback(root, changes_dir, batch, dry_run=True):
    folder = _directory(root, changes_dir, batch)
    receipt = os.path.join(folder, 'applied.json')
    pending = not os.path.lexists(receipt)
    log = _load(os.path.join(folder, 'pending.json') if pending else receipt)
    plan = _load(os.path.join(folder, 'plan.json'))
    staged, report = _inspect(root, plan, log, batch, dry_run, resume=pending)
    if not dry_run:
        _commit(reversed(staged))
    return dict(ok=True, batch=batch, dry_run=dry_run, pending=pending, steps=report)


# CLI
# --------------------------------------------------------------------------

def main(argv=None):
    ap = argparse.ArgumentParser(description="源码教学批注的计划/应用/回滚")
    ap.add_argument("cmd", choices=["plan", "apply", "verify", "rollback"])
    ap.add_argument("--repo", default=".")
    ap.add_argument("--plan", default=None)
    ap.add_argument("--changes", default="study-guide-2/_work/changes")
    ap.add_argument("--batch", default=None)
    ap.add_argument("--out", default=None)
    ap.add_argument("--yes", action="store_true", help="rollback 时真正执行")
    a = ap.parse_args(argv)

    root = os.path.realpath(a.repo)  # Windows 临时目录可能使用 8.3 短名

    def emit(obj):
        text = json.dumps(obj, ensure_ascii=False, indent=1)
        if a.out:
            with open(a.out, "w", encoding="utf-8") as f:
                f.write(text)
            print("已写入 %s" % a.out)
        else:
            print(text)

    try:
        if a.cmd in ("plan", "verify", "apply"):
            if not a.plan:
                raise AnnotateError("MISSING_PLAN", "需要 --plan")
            with open(a.plan, "r", encoding="utf-8") as f:
                plan = json.load(f)

            if a.cmd == "plan":
                v = validate_plan(root, plan)
                sim = simulate(root, plan) if v["ok"] else {"steps": []}
                merged = {
                    "ok": v["ok"],
                    "batch": plan.get("batch"),
                    "problems": v["problems"],
                    "steps": sim.get("steps", []),
                    "reversible": True,
                }
                emit(merged)
                return 0 if v["ok"] else 1

            if a.cmd == "verify":
                v = validate_plan(root, plan)
                emit({"ok": v["ok"], "problems": v["problems"]})
                return 0 if v["ok"] else 1

            res = apply_plan(root, plan, os.path.join(root, a.changes))
            emit(res)
            return 0

        if a.cmd == "rollback":
            if not a.batch:
                raise AnnotateError("MISSING_BATCH", "需要 --batch")
            res = rollback(root, os.path.join(root, a.changes), a.batch, dry_run=not a.yes)
            emit(res)
            return 0

    except (ValueError, KeyError, IndexError, TypeError, OSError) as e:
        print(json.dumps(dict(ok=False, error='INVALID_INPUT', message=str(e)[:200]), ensure_ascii=False))
        return 2
    except AnnotateError as e:
        print(json.dumps(e.to_dict(), ensure_ascii=False, indent=1))
        return 2


if __name__ == "__main__":
    sys.exit(main())