#!/usr/bin/env python3
"""merge.py — 把 G/F 组的内容稿合并进正式 content/，并生成批注计划。

只做机械合并与基础校验；真正的定位/语法/字节校验仍由 guide.py 与 annotate.py 完成。

用法（仓库根）：
    python study-guide-2/tools/merge.py pages   --draft _work/tasks/G.x/1/page.json [...]
    python study-guide-2/tools/merge.py targets --fragment _work/tasks/G.x/1/targets.fragment.json [...]
    python study-guide-2/tools/merge.py notes   --fragment _work/tasks/G.x/1/notes.fragment.json [...] \
        --batch B3-pages-1 --out _work/changes/B3-pages-1/plan.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

SG2_RE = re.compile(r"\[SG2:([A-Za-z0-9._-]+)\]")
BLOCK_TYPES = {"h2", "h3", "h4", "p", "lede", "ul", "ol", "table", "callout",
               "figure", "excerpt", "step", "grid", "hr", "html"}
TARGET_KINDS = {"decl", "declaration", "call", "condition", "assign", "return", "wait"}
LANGS = {"go", "rust", "python", "py", "yaml", "sql", "proto"}


class MergeError(Exception):
    pass


def load(path):
    with open(path, "r", encoding="utf-8-sig") as f:
        return json.load(f)


def dump(path, obj):
    os.makedirs(os.path.dirname(os.path.abspath(path)) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write("\n")


def sha256_file(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


# ------------------------------------------------------------------ pages
def cmd_pages(args, root):
    study = os.path.join(root, "study-guide-2")
    site = load(os.path.join(study, "content", "site.json"))
    mod_ids = {m["id"] for m in site.get("modules", [])}
    existing = {}
    pdir = os.path.join(study, "content", "pages")
    for name in os.listdir(pdir):
        if name.endswith(".json"):
            pg = load(os.path.join(pdir, name))
            existing[pg.get("id")] = name

    written, problems = [], []
    for draft in args.draft:
        pg = load(draft)
        pid = pg.get("id")
        path = (pg.get("path") or "").replace("\\", "/")
        mod = pg.get("module")
        if not pid or not path or not mod:
            problems.append({"draft": draft, "error": "MISSING_FIELD", "need": "id/path/module"})
            continue
        if not path.startswith("study-guide-2/"):
            problems.append({"draft": draft, "error": "BAD_PATH", "path": path})
            continue
        if mod not in mod_ids:
            problems.append({"draft": draft, "error": "UNKNOWN_MODULE", "module": mod})
            continue
        for k in ("title", "blocks"):
            if k not in pg:
                problems.append({"draft": draft, "error": "MISSING_FIELD", "need": k})
                break
        else:
            names, step_ids = set(), set()
            for b in pg.get("blocks") or []:
                t = b.get("type")
                if t not in BLOCK_TYPES:
                    problems.append({"draft": draft, "error": "BAD_BLOCK", "type": t})
                    break
                if t == "step":
                    sid = b.get("id")
                    if not sid or sid in step_ids:
                        problems.append({"draft": draft, "error": "BAD_STEP_ID", "id": sid})
                        break
                    step_ids.add(sid)
                    if not b.get("note_target") or not b.get("code_target"):
                        problems.append({"draft": draft, "error": "STEP_TARGET_MISSING", "id": sid})
                        break
                names.add(t)
            else:
                out = os.path.join(pdir, "%s.json" % pid)
                dump(out, pg)
                written.append({"id": pid, "page": os.path.relpath(out, root).replace("\\", "/")})
    result = {"ok": not problems, "written": written, "problems": problems}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 1


# ---------------------------------------------------------------- targets
def _target_key(t):
    return (t.get("path"), t.get("kind"), json.dumps(t.get("scope") or {}, sort_keys=True),
            (t.get("snippet") or "").strip(), (t.get("parent_condition") or ""))


def cmd_targets(args, root):
    path = os.path.join(root, "study-guide-2", "content", "targets.json")
    targets = load(path)
    by_id = {t["target_id"]: t for t in targets}
    added, skipped, problems = [], [], []
    for frag in args.fragment:
        items = load(frag)
        if isinstance(items, dict) and "targets" in items:
            items = items["targets"]
        for it in items:
            tid = it.get("target_id")
            if not tid or not it.get("path") or not it.get("snippet"):
                problems.append({"fragment": frag, "error": "MISSING_FIELD", "target": tid})
                continue
            if it.get("kind") not in TARGET_KINDS:
                problems.append({"fragment": frag, "error": "BAD_KIND", "target": tid, "kind": it.get("kind")})
                continue
            if it.get("lang") not in LANGS:
                problems.append({"fragment": frag, "error": "BAD_LANG", "target": tid, "lang": it.get("lang")})
                continue
            if not (it.get("scope") or {}).get("function") and not (it.get("scope") or {}).get("allow_file_scope"):
                problems.append({"fragment": frag, "error": "MISSING_SCOPE", "target": tid})
                continue
            if tid in by_id:
                if _target_key(by_id[tid]) == _target_key(it):
                    skipped.append(tid)
                else:
                    problems.append({"fragment": frag, "error": "TARGET_CONFLICT", "target": tid})
                continue
            targets.append(it)
            by_id[tid] = it
            added.append(tid)
    if not problems:
        dump(path, targets)
    result = {"ok": not problems, "added": added, "skipped": skipped, "problems": problems,
              "total": len(targets)}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 1


# ------------------------------------------------------------------ notes
def cmd_notes(args, root):
    study = os.path.join(root, "study-guide-2")
    ops, problems, seen = [], [], {}
    for frag in args.fragment:
        items = load(frag)
        for it in items:
            op = it.get("op") or "insert_note"
            if op != "insert_note":
                problems.append({"fragment": frag, "error": "UNSUPPORTED_OP", "op": op})
                continue
            rel = (it.get("file") or "").replace("\\", "/")
            nid = it.get("note_id") or ""
            before = it.get("before") or ""
            lines = it.get("lines") or []
            if not rel or not nid or not before or not lines:
                problems.append({"fragment": frag, "error": "MISSING_FIELD", "note_id": nid})
                continue
            if nid in seen:
                problems.append({"fragment": frag, "error": "DUPLICATE_NOTE_ID", "note_id": nid})
                continue
            abs_path = os.path.join(root, rel.replace("/", os.sep))
            if not os.path.exists(abs_path):
                problems.append({"fragment": frag, "error": "FILE_NOT_FOUND", "file": rel})
                continue
            text = open(abs_path, "r", encoding="utf-8", errors="replace").read()
            if SG2_RE.search(text) and ("[SG2:%s]" % nid) in text:
                problems.append({"fragment": frag, "error": "ALREADY_IN_SOURCE", "note_id": nid})
                continue
            occ = text.count(before)
            if occ != 1:
                problems.append({"fragment": frag, "error": "ANCHOR_NOT_UNIQUE", "note_id": nid,
                                 "occurrences": occ})
                continue
            first = lines[0]
            if "[SG2:%s]" % nid not in first:
                problems.append({"fragment": frag, "error": "FIRST_LINE_NO_ID", "note_id": nid})
                continue
            lang = it.get("lang") or ("python" if rel.endswith(".py") else "rust" if rel.endswith(".rs") else "go")
            prefix = "//" if lang in ("go", "rust") else "#"
            for ln in lines:
                if not ln.lstrip().startswith(prefix):
                    problems.append({"fragment": frag, "error": "NOT_COMMENT", "note_id": nid, "line": ln})
                    break
            else:
                seen[nid] = rel
                ops.append({
                    "op": "insert_note", "file": rel, "lang": lang, "note_id": nid,
                    "before": before, "scope": it.get("scope") or {},
                    "lines": lines, "expect_sha256": sha256_file(abs_path),
                    "reason": it.get("reason") or "",
                })
    out = args.out or os.path.join("study-guide-2", "_work", "changes", args.batch or "merge", "plan.json")
    if not os.path.isabs(out):
        out = os.path.join(root, out)
    if not problems:
        dump(out, {"batch": args.batch or "merge", "ops": ops})
    result = {"ok": not problems, "ops": len(ops), "plan": os.path.relpath(out, root).replace("\\", "/"),
              "problems": problems}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 1


def main(argv=None):
    ap = argparse.ArgumentParser(prog="merge.py", description="合并内容稿与批注计划")
    ap.add_argument("--repo", default=None)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("pages")
    p.add_argument("--draft", nargs="+", required=True)
    p.set_defaults(func=cmd_pages)

    p = sub.add_parser("targets")
    p.add_argument("--fragment", nargs="+", required=True)
    p.set_defaults(func=cmd_targets)

    p = sub.add_parser("notes")
    p.add_argument("--fragment", nargs="+", required=True)
    p.add_argument("--batch", default=None)
    p.add_argument("--out", default=None)
    p.set_defaults(func=cmd_notes)

    args = ap.parse_args(argv)
    root = args.repo or os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    if not os.path.exists(os.path.join(root, "study-guide-2")):
        print(json.dumps({"ok": False, "error": "NO_STUDY_DIR", "root": root}, ensure_ascii=False))
        return 1
    try:
        return args.func(args, root)
    except MergeError as e:
        print(json.dumps({"ok": False, "error": str(e)}, ensure_ascii=False))
        return 1


if __name__ == "__main__":
    sys.exit(main())
