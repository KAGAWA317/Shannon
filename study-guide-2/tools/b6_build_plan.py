#!/usr/bin/env python
"""把「改写草稿」变成可预演的 insert_note 计划。

为什么需要它
------------
改写 600+ 个旧块时，最容易失败的不是写正文，而是**锚点**：旧块下面紧跟的
常常是声明行、结构体字面量的字段、多行调用的续行，或者干脆在字符串里。
手工挑锚点会让整批 apply 因一个 op 报 UNSAFE_POSITION 而全部不落盘。

这个工具把选锚点变成机械过程：从旧块末尾往下依次试候选行，用 annotate.py
的**预演**当裁判，第一个通过的就是锚点；全部不通过就记为阻塞，交人工判断。

输入（JSONL，一行一条草稿）
--------------------------
  {"block_id": "lb-xxxx", "note_id": "gw2.xxx", "lines": ["// [SG2:...] 首句", "// 续行"]}

* `lines` 首行必须自带 `// [SG2:<note_id>] ` 或 `# [SG2:<note_id>] `。
* 语言与前缀按目标文件后缀自动判定，草稿里的前缀会被校正。
* 每行不得含换行符。

输出
----
  plan.json（可直接交给 annotate.py plan / apply）
  draft-report.jsonl（每条草稿的落点、尝试次数、结果）

用法
----
  python study-guide-2/tools/b6_build_plan.py \
    --draft study-guide-2/_work/tasks/B6.rewrite.gw/1/draft.jsonl \
    --manifest study-guide-2/_work/reports/legacy-blocks.jsonl \
    --batch B6-rewrite-gw-1 \
    --out study-guide-2/_work/changes/B6-rewrite-gw-1/plan.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
WORK = REPO / "study-guide-2" / "_work"
ANNOTATE = REPO / "study-guide-2" / "tools" / "annotate.py"
PREFIX = {".go": "//", ".rs": "//", ".py": "#"}
LANG = {".go": "go", ".rs": "rust", ".py": "python"}

SKIP_START = ("//", "#", "/*", "*", "}", ")", "]", "},", ");",
              "package ", "import ", "import(", "var ", "const ", "type ", "func ",
              "defer ", "case ", "default:", "select {", "switch ")

# 声明行前缀：遇到这些不试，但如果它是 func 就下探到函数体首语句
DECL_PREFIX = ("func ", "func(", "package ", "import ", "import(", "var ", "const ", "type ")


def body_first_statement(src: list[str], decl_index: int, limit: int = 40) -> int | None:
    """从 func 声明行向下找到函数体的第一条语句行号。"""
    depth = 0
    opened = False
    for i in range(decl_index, min(decl_index + limit, len(src))):
        line = src[i]
        for ch in line:
            if ch == "{":
                depth += 1
                opened = True
            elif ch == "}":
                depth -= 1
        if opened and depth == 1 and "{" in "".join(src[decl_index:i + 1]):
            # 已进入函数体：找下一条非空、非注释、非声明续行的语句
            for j in range(i + 1, min(i + limit, len(src))):
                s = src[j].strip()
                if not s or s.startswith(("//", "#", "/*", "*")):
                    continue
                if s.startswith(DECL_PREFIX) or s.endswith(("{", ",", "(")):
                    continue
                return j
            return None
        if depth < 0:
            return None
    return None


def header_anchor(src: list[str], start: int) -> int | None:
    """文件头部块（包注释/import/type 之后）：定位第一个顶层 func 的函数体首语句。"""
    i = start
    while i < len(src):
        s = src[i].strip()
        if s.startswith("func ") or s.startswith("func("):
            return body_first_statement(src, i)
        i += 1
    return None


def candidates(src: list[str], start: int, window: int, cap: int) -> list[int]:
    """生成候选锚点行号（0 基）：先试文件头部的首函数体，再顺序找语句。"""
    out: list[int] = []
    h = header_anchor(src, start)
    if h is not None:
        out.append(h)
    i = start
    end = min(start + window, len(src))
    while i < end and len(out) < cap:
        s = src[i].strip()
        if not s or s.startswith(("//", "#", "/*", "*")):
            i += 1
            continue
        if s.startswith(DECL_PREFIX):
            i += 1
            continue
        if s in ("}", ")", "]", "},", ");") or s.endswith(("{", ",", "(", "`")):
            # if/for/switch 等以 { 结尾的仍是合法语句起点，不要跳过
            if s.endswith("{") and s.startswith(("if ", "for ", "switch ", "select ", "go ", "defer ", "else if ")):
                out.append(i)
                i += 1
                continue
            i += 1
            continue
        if 'json:"' in s or s.startswith('"'):
            i += 1
            continue
        out.append(i)
        i += 1
    # 去重保序
    seen, uniq = set(), []
    for x in out:
        if x not in seen:
            seen.add(x)
            uniq.append(x)
    return uniq


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(x) for x in path.read_text(encoding="utf-8-sig").splitlines() if x.strip()]


def normalise_lines(raw_lines: list[str], note_id: str, prefix: str) -> tuple[list[str], str | None]:
    """统一注释前缀，校验首行带 ID、续行不带。"""
    if not raw_lines:
        return [], "empty-lines"
    out = []
    for i, ln in enumerate(raw_lines):
        if "\n" in ln or "\r" in ln:
            return [], "embedded-newline"
        body = ln.lstrip()
        for p in ("//", "#"):
            if body.startswith(p):
                body = body[len(p):].lstrip()
                break
        if i == 0:
            want = "[SG2:%s] " % note_id
            if not body.startswith("[SG2:"):
                body = want + body
            elif not body.startswith(want):
                return [], "first-line-id-mismatch"
            out.append("%s %s" % (prefix, body))
        else:
            if "[SG2:" in body:
                return [], "continuation-carries-id"
            out.append("%s %s" % (prefix, body) if body else prefix)
    return out, None


def probe(op: dict, tmpdir: Path) -> tuple[bool, str]:
    pp = tmpdir / "p.json"
    po = tmpdir / "o.json"
    pp.write_text(json.dumps({"batch": "probe", "ops": [op]}, ensure_ascii=False), encoding="utf-8")
    if po.exists():
        po.unlink()
    subprocess.run([sys.executable, str(ANNOTATE), "plan", "--plan", str(pp), "--out", str(po)],
                   capture_output=True, text=True, cwd=str(REPO))
    if not po.exists():
        return False, "no-output"
    d = json.loads(po.read_text(encoding="utf-8"))
    if d.get("ok"):
        return True, "ok"
    err = d.get("error")
    if not err:
        probs = d.get("problems") or []
        err = (probs[0].get("error") if probs and isinstance(probs[0], dict) else None) or "problems"
    return False, str(err)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--draft", required=True)
    ap.add_argument("--manifest", default=str(WORK / "reports" / "legacy-blocks.jsonl"))
    ap.add_argument("--batch", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--max-candidates", type=int, default=10)
    ap.add_argument("--window", type=int, default=45)
    args = ap.parse_args(argv)

    drafts = read_jsonl(Path(args.draft))
    manifest = {r["block_id"]: r for r in read_jsonl(Path(args.manifest))}
    tmpdir = Path(os.environ.get("TMPDIR") or WORK / "_probe")
    tmpdir.mkdir(parents=True, exist_ok=True)

    cache: dict[str, bytes] = {}
    ops, report = [], []
    for d in drafts:
        bid = d.get("block_id")
        nid = d.get("note_id")
        m = manifest.get(bid)
        if not m or not nid:
            report.append({"block_id": bid, "note_id": nid, "result": "unknown-block"})
            continue
        rel = m["path"]
        suffix = Path(rel).suffix
        if suffix not in PREFIX:
            report.append({"block_id": bid, "result": "unsupported-ext"})
            continue
        lines_note, err = normalise_lines(d.get("lines") or [], nid, PREFIX[suffix])
        if err:
            report.append({"block_id": bid, "note_id": nid, "result": err})
            continue
        raw = cache.get(rel) or (REPO / rel).read_bytes()
        cache[rel] = raw
        text = raw.decode("utf-8")
        src = text.split("\n")
        sha = hashlib.sha256(raw).hexdigest()

        # 行号可能因同文件其它块被删而漂移：先按 first 文本重新定位块尾
        end_hint = m["end"]
        needle = (m.get("first") or "").strip()[:36]
        if needle:
            cur = end_hint - 1
            if not (0 <= cur < len(src) and needle in src[cur]):
                hits = [i for i, ln in enumerate(src) if needle in ln]
                if len(hits) == 1:
                    # 从该标记行向下找到块尾（连续注释行）
                    j = hits[0]
                    while j + 1 < len(src):
                        j += 1
                        if "*/" in src[j]:
                            break
                    end_hint = j + 1
                    report.append({"block_id": bid, "note_id": nid, "file": rel,
                                   "result": "relocated", "relocated": True, "new_end": end_hint})

        placed = None
        last = "no-candidate"
        for i in candidates(src, end_hint, args.window, args.max_candidates):
            op = {"file": rel, "lang": LANG[suffix], "op": "insert_note", "note_id": nid,
                  "lines": lines_note, "before": src[i], "expect_sha256": sha, "block_id": bid}
            ok, why = probe(op, tmpdir)
            last = why
            if ok:
                placed = (op, i + 1)
                break
        if placed:
            ops.append(placed[0])
            report.append({"block_id": bid, "note_id": nid, "file": rel,
                           "anchor_line": placed[1], "result": "ok"})
        else:
            report.append({"block_id": bid, "note_id": nid, "file": rel, "result": "unplaced",
                           "last_error": last})

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"batch": args.batch, "ops": ops}, ensure_ascii=False, indent=1),
                   encoding="utf-8")
    rep = out.parent / "draft-report.jsonl"
    rep.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in report), encoding="utf-8")

    ok_n = sum(1 for r in report if r.get("result") == "ok")
    print("drafts=%d placed=%d unplaced=%d -> %s" % (len(drafts), ok_n, len(drafts) - ok_n, out))
    for r in report:
        if r.get("result") != "ok":
            print("  SKIP %-16s %-10s %s" % (r.get("block_id"), r.get("result"), r.get("last_error", "")))
    return 0 if ok_n else 4


if __name__ == "__main__":
    sys.exit(main())
