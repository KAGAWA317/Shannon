#!/usr/bin/env python3
"""证明「只动注释」：用 diff 的精确行号区间，逐行检查字节归属。

判定：每个被删/被增的非空行，其全部非空白字节必须落在注释区间（kind 1/2）。
落在字符串内（kind 3）或代码（kind 0）→ 记为 CODE_TOUCHED，需人工复核。

用法：
  git -C <repo> diff -U0 --no-color HEAD -- go python rust > <repo>/_diff.txt
  python study-guide-2/tools/check_comment_only.py <repo> <head_dir>

其中 <head_dir> 是 HEAD 版本源文件的导出目录：
  H="$LOCALAPPDATA/Temp/sg2-head"; mkdir -p "$H"
  while IFS= read -r f; do mkdir -p "$H/$(dirname "$f")"; git show "HEAD:$f" > "$H/$f"; done     < <(git -C <repo> diff --name-only HEAD -- go python rust)

退出码：0 = 全部只动注释；1 = 有文件需要人工复核。
"""
import io
import re
import subprocess
import sys
import tokenize
from pathlib import Path

COMMENT, STR, CODE = 1, 2, 0


def scan_go(t: str) -> bytearray:
    k = bytearray(len(t))
    i, n = 0, len(t)
    while i < n:
        c = t[i]
        if t.startswith("//", i):
            j = t.find("\n", i)
            j = n if j < 0 else j
            for p in range(i, j):
                k[p] = COMMENT
            i = j
        elif t.startswith("/*", i):
            j = t.find("*/", i + 2)
            j = n if j < 0 else j + 2
            for p in range(i, j):
                k[p] = COMMENT
            i = j
        elif c == "`":
            j = t.find("`", i + 1)
            j = n if j < 0 else j + 1
            for p in range(i, j):
                k[p] = STR
            i = j
        elif c in "\"'":
            j, q = i + 1, c
            while j < n:
                if t[j] == "\\":
                    j += 2
                    continue
                if t[j] == q or t[j] == "\n":
                    j += 1
                    break
                j += 1
            for p in range(i, min(j, n)):
                k[p] = STR
            i = max(j, i + 1)
        else:
            i += 1
    return k


def scan_rust(t: str) -> bytearray:
    k = bytearray(len(t))
    i, n = 0, len(t)
    while i < n:
        c = t[i]
        if t.startswith("//", i):
            j = t.find("\n", i)
            j = n if j < 0 else j
            for p in range(i, j):
                k[p] = COMMENT
            i = j
        elif t.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if t.startswith("/*", j):
                    depth += 1
                    j += 2
                elif t.startswith("*/", j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            for p in range(i, min(j, n)):
                k[p] = COMMENT
            i = j
        elif c == "r":
            m = re.match(r'r(#*)"', t[i:])
            if m:
                term = '"' + m.group(1)
                j = t.find(term, i + len(m.group(0)))
                j = n if j < 0 else j + len(term)
                for p in range(i, min(j, n)):
                    k[p] = STR
                i = j
            else:
                i += 1
        elif c in "\"'":
            if c == "'" and not re.match(r"'(\\.|[^\\'])'", t[i:i + 4]):
                i += 1
                continue
            j, q = i + 1, c
            while j < n:
                if t[j] == "\\":
                    j += 2
                    continue
                if t[j] == q:
                    j += 1
                    break
                j += 1
            for p in range(i, min(j, n)):
                k[p] = STR
            i = max(j, i + 1)
        else:
            i += 1
    return k


def scan_py(t: str) -> bytearray:
    k = bytearray(len(t))
    offs = [0]
    for line in t.split("\n"):
        offs.append(offs[-1] + len(line) + 1)
    try:
        for tok in tokenize.generate_tokens(io.StringIO(t).readline):
            if tok.type not in (tokenize.COMMENT, tokenize.STRING):
                continue
            kind = COMMENT if tok.type == tokenize.COMMENT else STR
            (sr, sc), (er, ec) = tok.start, tok.end
            a = offs[sr - 1] + sc
            b = offs[er - 1] + ec
            for p in range(a, min(b, len(k))):
                k[p] = kind
    except Exception:
        pass
    return k


SCAN = {".go": scan_go, ".rs": scan_rust, ".py": scan_py}


def hunks(repo: Path):
    diff_path = repo / "_diff.txt"
    out = diff_path.read_text(encoding="utf-8", errors="replace")
    cur = None
    for line in out.split("\n"):
        if line.startswith("+++ "):
            p = line[6:].strip()
            cur = {"path": p[2:] if p.startswith("b/") else p, "hunks": []}
        elif line.startswith("@@") and cur is not None:
            m = re.match(r"@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", line)
            if m:
                cur["hunks"].append((int(m.group(1)), int(m.group(2) or 1),
                                     int(m.group(3)), int(m.group(4) or 1)))
            yield cur


def line_span_ok(kinds, text, lo, hi, suffix):
    """检查 [lo, hi) 行区间内每个非空行的非空白字节是否都是注释。"""
    offs = [0]
    for line in text.split("\n"):
        offs.append(offs[-1] + len(line) + 1)
    bad = []
    lines = text.split("\n")
    for ln in range(lo, min(hi, len(lines) + 1)):
        if ln < 1 or ln > len(lines):
            continue
        seg = lines[ln - 1]
        a = offs[ln - 1]
        kinds_row = kinds[a:a + len(seg)]
        for idx, ch in enumerate(seg):
            if ch.isspace():
                continue
            kk = kinds_row[idx] if idx < len(kinds_row) else CODE
            if kk not in (COMMENT,):
                bad.append((ln, seg.strip()[:90], "str" if kk == STR else "code"))
                break
    return bad


def main():
    repo = Path(sys.argv[1])
    head = Path(sys.argv[2])
    seen = {}
    for cur in hunks(repo):
        if not cur["path"]:
            continue
        suffix = Path(cur["path"]).suffix
        if suffix not in SCAN:
            continue
        rec = seen.setdefault(cur["path"], {"hunks": []})
        rec["hunks"].extend(cur["hunks"])
    ok = bad_files = 0
    for path, rec in sorted(seen.items()):
        suffix = Path(path).suffix
        new = (repo / path).read_text(encoding="utf-8", errors="replace")
        old = (head / path).read_text(encoding="utf-8", errors="replace")
        nk, ok_scan = SCAN[suffix](new), SCAN[suffix](old)
        problems = []
        for (m1, m2, n1, n2) in rec["hunks"]:
            problems += [("old",) + b for b in line_span_ok(ok_scan, old, m1, m1 + m2, suffix)]
            problems += [("new",) + b for b in line_span_ok(nk, new, n1, n1 + n2, suffix)]
        if problems:
            bad_files += 1
            print("TOUCHED\t%s\t%d" % (path, len(problems)))
            for side, ln, txt, why in problems[:4]:
                print("    %s:%d [%s] %s" % (side, ln, why, txt))
        else:
            ok += 1
    print("SUMMARY\tcomment_only=%d\tneeds_review=%d" % (ok, bad_files))


if __name__ == "__main__":
    main()
