#!/usr/bin/env python3
"""B7 rules audit v2: 7 rules + STACKED, with hand-reviewed block boundaries.

Source read-only. Writes only inside this task dir.
"""
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from pathlib import Path

OUT = Path(__file__).resolve().parent

# Hand review of the only ambiguous boundary cases: a 2-3 line SG2 note that is
# visually fused with a pre-existing bilingual (EN + zh) doc-comment pair.
# key = path:line of the SG2 first line, value = true note length in lines.
BLOCK_REVIEW = {
    # note_id -> (true note lines, why)
    "simple.success-construct": (2, "124-127 是 return 语句原有的中英双语 doc"),
    "router.role-complexity": (3, "英文 doc 行与其中文译文是同一对，被批注插在中间"),
    "wf2.dag-success-despite-failure": (2, "末尾两行是双语 doc 对"),
    "py2.forced-400": (2, "末尾两行是双语 doc 对"),
    "rs2.tool-parallelism-shadow": (3, "548-549 是双语 doc 对"),
    "rs.exit-tool-params": (2, "末尾两行是双语 doc 对"),
    "rs.complex-history-only": (2, "末尾两行是双语 doc 对"),
    "rs2.token-split-fabricated": (3, "482-483 是 `///` 双语 doc 对"),
    "rs2.epoch-shared-clock": (3, "537-538 是双语 doc 对"),
}

ID_OK = re.compile(r"^[a-z0-9][a-z0-9.\-]*$")
BANNED = ["赋能", "抓手", "闭环", "收敛", "兜底", "自适应", "解耦"]
# navigation / external-pointer words; 见页面 must not fire inside 看不见页面 etc.
NAV = [
    ("下一站", re.compile(r"下一站")),
    ("第几步", re.compile(r"第几步")),
    ("HTML", re.compile(r"HTML")),
    ("详见第", re.compile(r"详见第")),
    ("见页面", re.compile(r"(?<![看得不到])见页面")),
]
CH_RE = re.compile(r"\[CH\d+\]")
CLAUSE_SEP = re.compile(r"[，,、：:；;—|]")


def load(p):
    if not p.exists():
        return []
    return [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]


def main():
    notes = load(OUT / "notes.jsonl")
    chblocks = load(OUT / "chblocks.jsonl")
    v = []

    def add(kind, n, **extra):
        rec = {"kind": kind, "path": n["path"], "line": n["line"], "note_id": n["note_id"]}
        rec.update(extra)
        v.append(rec)

    # ---- rule 1: note_id charset
    for n in notes:
        nid = n["note_id"]
        if not ID_OK.match(nid):
            add("BAD_NOTE_ID", n, note_id_raw=nid,
                bad_chars=sorted({c for c in nid if not (c.islower() and c.isalpha()) and not c.isdigit() and c not in ".-"}))

    # ---- rule 2: at most 3 lines (hand-reviewed boundaries)
    for n in notes:
        real, why = BLOCK_REVIEW.get(n["note_id"], (n["n_lines"], ""))
        if real > 3:
            add("BLOCK_TOO_LONG", n, n_lines=real, merged_span=n["n_lines"],
                block=f"{n['line']}-{n['line'] + real - 1}")

    # ---- rule 3: [SG2:] only on the first line
    for n in notes:
        for k, c in enumerate(n["cont"]):
            if "[SG2:" in c:
                add("SG2_ON_CONTINUATION", n, cont_line=n["line"] + 1 + k, cont_text=c[:120])

    # ---- rule 4a: first line <= 230 chars
    for n in notes:
        L = len(n["first_line_raw"].strip())
        if L > 230:
            add("FIRST_LINE_TOO_LONG", n, chars=L)

    # ---- rule 4b: one clause only -> cannot carry both "what it does" + "what breaks"
    for n in notes:
        body = n["first_line_text"].strip()
        if not body:
            continue
        if len(body) < 45 and not CLAUSE_SEP.search(body):
            add("SINGLE_CLAUSE_FIRST_LINE", n, chars=len(body), text=body)

    # ---- rule 5: banned words
    for n in notes:
        full = n["first_line_text"] + " " + " ".join(n["cont"])
        for w in BANNED:
            if w in full:
                i = full.find(w)
                add("BANNED_WORD", n, word=w,
                    where="first-line" if w in n["first_line_text"] else "continuation",
                    context=full[max(0, i - 25): i + len(w) + 25])

    # ---- rule 6: navigation / external pointers
    for n in notes:
        full = n["first_line_text"] + " " + " ".join(n["cont"])
        for label, rx in NAV:
            m = rx.search(full)
            if m:
                add("NAV_POINTER", n, word=label,
                    context=full[max(0, m.start() - 25): m.end() + 25])

    # ---- rule 7a: empty note
    for n in notes:
        body = n["first_line_text"].strip()
        if not body or not re.sub(r"[\s\W_]+", "", body):
            add("EMPTY_NOTE", n)

    # ---- rule 7b: duplicate note_id
    by_id = defaultdict(list)
    for n in notes:
        by_id[n["note_id"]].append(n)
    for nid, group in sorted(by_id.items()):
        if len(group) < 2:
            continue
        paths = sorted({g["path"] for g in group})
        v.append({"kind": "DUPLICATE_ID", "path": group[0]["path"], "line": group[0]["line"],
                  "note_id": nid, "count": len(group), "cross_file": len(paths) > 1,
                  "occurrences": [{"path": g["path"], "line": g["line"]} for g in group]})

    # ---- observation (not one of the 7 rules): identical body, different ids
    by_body = defaultdict(list)
    for n in notes:
        b = n["first_line_text"].strip()
        if len(b) >= 25:
            by_body[b].append(n)
    for b, group in by_body.items():
        if len(group) < 2 or len({g["note_id"] for g in group}) < 2:
            continue
        v.append({"kind": "DUPLICATE_BODY", "path": group[0]["path"], "line": group[0]["line"],
                  "note_id": group[0]["note_id"], "severity": "soft", "count": len(group),
                  "note_ids": sorted({g["note_id"] for g in group}),
                  "occurrences": [{"path": g["path"], "line": g["line"], "note_id": g["note_id"]} for g in group],
                  "body_head": b[:80]})

    # ---- STACKED: legacy [CHnn] block 0-1 lines away from an SG2 note
    bp, np_ = defaultdict(list), defaultdict(list)
    for b in chblocks:
        bp[b["path"]].append(b)
    for n in notes:
        np_[n["path"]].append(n)
    seen = set()
    for path, blocks in bp.items():
        for b in blocks:
            for n in np_.get(path, []):
                if n["line"] > b["end"]:
                    gap = n["line"] - b["end"] - 1
                else:
                    gap = b["start"] - n["end_line"] - 1
                if gap < 0 or gap > 1:
                    continue
                key = (path, b["start"], n["line"])
                if key in seen:
                    continue
                seen.add(key)
                v.append({"kind": "STACKED", "path": path, "line": n["line"], "note_id": n["note_id"],
                          "ch_block": f"{b['start']}-{b['end']}", "sg2_block": f"{n['line']}-{n['end_line']}",
                          "gap_lines": gap, "ch_text": b["text"][:100]})

    v.sort(key=lambda r: (r["path"], r["line"], r["kind"]))
    with (OUT / "violations.jsonl").open("w", encoding="utf-8", newline="\n") as f:
        for r in v:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

    hard = [r for r in v if r.get("severity") != "soft"]
    soft = [r for r in v if r.get("severity") == "soft"]
    print(json.dumps({
        "notes": len(notes),
        "records": len(v),
        "hard": len(hard),
        "soft": len(soft),
        "notes_with_hard": len({(r["path"], r["line"]) for r in hard}),
        "by_kind": dict(Counter(r["kind"] for r in v).most_common()),
        "files_with_hard": len({r["path"] for r in hard}),
    }, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
