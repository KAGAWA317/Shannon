#!/usr/bin/env python
"""B6 旧块处置清单的合并与删除计划生成。

设计边界
--------
* 只读源码，只写 `_work/` 下的清单与计划；从不直接改业务源码。
* 真正的落盘仍然走 `annotate.py apply`，本工具只负责把分类结果变成可预演的 plan。
* 删除以「整块原文指纹」为单位，不接受按行号范围删；指纹必须当前文件内唯一，
  且从行首开始、以本文件的行尾结束（`annotate.py` 的硬约束）。
* 分类取值固定为 delete / reuse / rewrite / hold / not_legacy，见总控 §7.2。

子命令
------
  merge   —— 把各子代理的 blocks.jsonl 合并进正式清单，按 block_id 去重，输出统计。
  plans   —— 从正式清单里取可删的块，按文件生成 plan-<file>.json（含 expect_sha256）。
  stats   —— 只读统计：分类分布、按语言、按目录、缺口。

用法
----
  python study-guide-2/tools/b6_manifest.py merge
  python study-guide-2/tools/b6_manifest.py stats
  python study-guide-2/tools/b6_manifest.py plans --kinds delete
"""

from __future__ import annotations

import argparse
import collections
import hashlib
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
WORK = REPO / "study-guide-2" / "_work"
MASTER = WORK / "reports" / "legacy-blocks.jsonl"
KINDS = ("delete", "reuse", "rewrite", "hold", "not_legacy")


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out = []
    for i, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError as e:
            print("skip %s:%d (%s)" % (path.name, i, e), file=sys.stderr)
    return out


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = "".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n" for r in rows)
    path.write_text(body, encoding="utf-8")


def cmd_merge(args) -> int:
    master = _read_jsonl(MASTER)
    if not master:
        print("正式清单不存在或为空：%s" % MASTER, file=sys.stderr)
        return 2
    by_id = {r["block_id"]: r for r in master}
    base_decided = sum(1 for r in master if r.get("classification"))

    sources = sorted(WORK.glob("tasks/B6.legacy.*/*/blocks.jsonl"))
    if not sources:
        print("没有找到任何子代理产出：_work/tasks/B6.legacy.*/*/blocks.jsonl", file=sys.stderr)
        return 3

    merged = 0
    conflicts = []
    for src in sources:
        for row in _read_jsonl(src):
            bid = row.get("block_id")
            if not bid:
                continue
            kind = (row.get("classification") or "").strip()
            if kind not in KINDS:
                conflicts.append((bid, "bad-classification:" + repr(kind)))
                continue
            cur = by_id.get(bid)
            if cur is None:
                conflicts.append((bid, "unknown-block-id"))
                continue
            if cur.get("classification") and cur["classification"] != kind:
                conflicts.append((bid, "conflict:%s!=%s" % (cur["classification"], kind)))
                continue
            cur["classification"] = kind
            cur["reason"] = row.get("reason") or ""
            cur["facts"] = row.get("facts") or []
            cur["landing"] = row.get("landing")
            cur["evidence"] = row.get("evidence") or []
            cur["decided_by"] = src.parent.parent.parent.name
            cur["status"] = "classified"
            merged += 1

    _write_jsonl(MASTER, sorted(by_id.values(), key=lambda r: (r["path"], r["start"])))
    decided = sum(1 for r in by_id.values() if r.get("classification"))
    print("sources=%d merged_rows=%d decided=%d/%d" % (len(sources), merged, decided, len(by_id)))
    if conflicts:
        print("conflicts=%d" % len(conflicts))
        for bid, why in conflicts[:20]:
            print("  %s %s" % (bid, why))
    print("written %s (%.1f KB)" % (MASTER, MASTER.stat().st_size / 1024))
    return 0 if decided > base_decided else 4


def _stats(rows: list[dict]) -> dict:
    decided = [r for r in rows if r.get("classification")]
    return {
        "total": len(rows),
        "decided": len(decided),
        "pending": len(rows) - len(decided),
        "by_kind": dict(collections.Counter(r["classification"] for r in decided)),
        "by_lang": dict(collections.Counter(Path(r["path"]).suffix for r in decided)),
        "by_top": dict(collections.Counter("/".join(r["path"].split("/")[:3]) for r in decided)),
        "rewrite_without_facts": sum(
            1 for r in decided if r["classification"] == "rewrite" and not r.get("facts")
        ),
        "reuse_without_landing": sum(
            1 for r in decided if r["classification"] == "reuse" and not r.get("landing")
        ),
    }


def cmd_stats(args) -> int:
    rows = _read_jsonl(MASTER)
    print(json.dumps(_stats(rows), ensure_ascii=False, indent=1))
    return 0


def _file_eol(raw: bytes) -> bytes:
    return b"\r\n" if b"\r\n" in raw[:4096] else b"\n"


def _block_text(raw: bytes, start: int, end: int) -> bytes | None:
    """按 1-based 行区间取原始字节（保留原行尾）。"""
    parts = raw.split(_file_eol(raw))
    if start < 1 or end > len(parts) or end < start:
        return None
    eol = _file_eol(raw)
    seg = parts[start - 1 : end]
    text = eol.join(seg)
    if start > 1:
        text = text.rstrip(b"\r")
    # 以本文件行尾结束，便于 annotate.py 的边界检查
    if not text.endswith(eol) and end < len(parts):
        text += eol
    return text


def cmd_plans(args) -> int:
    rows = _read_jsonl(MASTER)
    kinds = set(args.kinds.split(","))
    todo = [r for r in rows if r.get("classification") in kinds]
    if not todo:
        print("没有 classification ∈ %s 的块" % sorted(kinds), file=sys.stderr)
        return 2

    outdir = WORK / "changes" / args.batch
    outdir.mkdir(parents=True, exist_ok=True)

    by_file: dict[str, list[dict]] = collections.defaultdict(list)
    for r in todo:
        by_file[r["path"]].append(r)

    made, skipped = [], []
    for rel, blocks in sorted(by_file.items()):
        path = REPO / rel
        raw = path.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        ops = []
        for b in blocks:
            text = _block_text(raw, b["start"], b["end"])
            if text is None:
                skipped.append((rel, b["block_id"], "range-out-of-bounds"))
                continue
            n = raw.count(text)
            if n != 1:
                skipped.append((rel, b["block_id"], "fingerprint-occurrences=%d" % n))
                continue
            idx = raw.find(text)
            if idx and raw[idx - 1 : idx] != b"\n":
                skipped.append((rel, b["block_id"], "not-at-line-start"))
                continue
            if not text.lstrip().startswith((b"//", b"#", b"/*")):
                skipped.append((rel, b["block_id"], "not-a-comment"))
                continue
            ops.append(
                {
                    "file": rel,
                    "lang": {".go": "go", ".rs": "rust", ".py": "python"}[Path(rel).suffix],
                    "op": "remove_block",
                    "fingerprint": text.decode("utf-8"),
                    "reason": "B6 %s: %s" % (b["classification"], (b.get("reason") or "")[:120]),
                    "expect_sha256": sha,
                    "block_id": b["block_id"],
                }
            )
        if not ops:
            continue
        slug = rel.replace("/", "_").replace(".", "-")
        plan = outdir / ("plan-%s.json" % slug)
        plan.write_text(
            json.dumps({"batch": "%s-%s" % (args.batch, hashlib.sha1(rel.encode()).hexdigest()[:8]),
                        "ops": ops}, ensure_ascii=False, indent=1),
            encoding="utf-8",
        )
        made.append((rel, len(ops), plan.name))

    print("files_with_plan=%d ops=%d skipped=%d" % (len(made), sum(m[1] for m in made), len(skipped)))
    for rel, n, name in made:
        print("  %-78s %3d ops  %s" % (rel, n, name))
    if skipped:
        print("skipped:")
        for rel, bid, why in skipped[:40]:
            print("  %s %s %s" % (rel, bid, why))
    return 0 if made else 5


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("merge", help="合并子代理分类结果进正式清单")
    p.set_defaults(func=cmd_merge)

    p = sub.add_parser("stats", help="只读统计")
    p.set_defaults(func=cmd_stats)

    p = sub.add_parser("plans", help="生成删除计划")
    p.add_argument("--kinds", default="delete")
    p.add_argument("--batch", default="B6-delete-1")
    p.set_defaults(func=cmd_plans)

    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
