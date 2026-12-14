#!/usr/bin/env python
"""把已落盘的批次回写到正式清单。

为什么单独做：`legacy-blocks.jsonl` 是验收用的处置表，必须能回答
「这一块最后进了哪个批次、是删了还是改写了」。`annotate.py` 的
`applied.json` 只记字节，不认 block_id 与清单的关系，需要在这里对上。

回写内容（只加字段，不动原有判定）：
  applied       批次名（insert 批次与 delete 批次可能不同，用列表）
  applied_kind  inserted / removed / both
  applied_at    ISO 时间

用法
----
  python study-guide-2/tools/b6_mark_applied.py \
    --batch B6-rust-insert-v2 --kind inserted --ids lb-...,lb-...
  python study-guide-2/tools/b6_mark_applied.py --from-plan study-guide-2/_work/changes/<B>/plan.json
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
MASTER = REPO / "study-guide-2" / "_work" / "reports" / "legacy-blocks.jsonl"


def load() -> list[dict]:
    return [json.loads(x) for x in MASTER.read_text(encoding="utf-8-sig").splitlines() if x.strip()]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--batch", required=True)
    ap.add_argument("--kind", choices=["inserted", "removed", "both"], default="both")
    ap.add_argument("--ids", help="逗号分隔 block_id")
    ap.add_argument("--from-plan", help="从 plan.json 里取每个 op 的 block_id")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    ids: list[str] = []
    if args.ids:
        ids += [x.strip() for x in args.ids.split(",") if x.strip()]
    if args.from_plan:
        plan = json.loads(Path(args.from_plan).read_text(encoding="utf-8"))
        ids += [op["block_id"] for op in plan.get("ops") or [] if op.get("block_id")]
    if not ids:
        print("需要 --ids 或 --from-plan", file=sys.stderr)
        return 2

    rows = load()
    by_id = {r["block_id"]: r for r in rows}
    now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    missing, marked = [], 0
    for bid in dict.fromkeys(ids):
        r = by_id.get(bid)
        if r is None:
            missing.append(bid)
            continue
        batches = r.get("applied") or []
        if isinstance(batches, str):
            batches = [batches]
        if args.batch not in batches:
            batches.append(args.batch)
        r["applied"] = batches
        prev = r.get("applied_kind")
        if prev and prev != args.kind:
            r["applied_kind"] = "both"
        else:
            r["applied_kind"] = args.kind
        r["applied_at"] = now
        r["status"] = "applied" if r.get("classification") in ("delete", "rewrite", "reuse") else r.get("status")
        marked += 1

    if args.dry_run:
        print("dry-run: marked=%d missing=%d" % (marked, len(missing)))
        return 0

    MASTER.write_text("".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n" for r in rows),
                      encoding="utf-8")
    print("marked=%d missing=%d -> %s" % (marked, len(missing), MASTER))
    for m in missing[:10]:
        print("  MISSING", m)
    return 0


if __name__ == "__main__":
    sys.exit(main())
