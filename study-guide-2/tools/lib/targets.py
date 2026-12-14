"""verify-targets：批量解析 targets，并做「双跳转撞车」检测。

brief 第 8 节要求两个入口不能指向同一行。这里能查出来的撞车有三类：
1. 两个 code 目标解析到同一 (path, line)；
2. note 目标（[SG2:id] 批注行）与 code 目标同一行；
3. 同一行是函数声明行，note 与 code 都落在那里（第 2 类的特例，单独给出原因）。

「未测」= 显式标了 skip 的目标，或 notes 里没有配对 target 的条目。
"""

from .errors import GuideError, DUPLICATE_TARGET
from .locate import locate
from .note import check_note

_DECL_NODES = {"FuncDecl", "FunctionDef", "AsyncFunctionDef", "fn", "Spec", "GenDecl"}


def _is_decl(r):
    st = r.get("statement") or {}
    return r.get("kind") == "declaration" or st.get("node") in _DECL_NODES


def verify_targets(root, targets, notes=None, strict=False):
    results = []
    diagnostics = []
    skipped = 0
    if strict:
        from collections import Counter
        ids = Counter(t.get('target_id') for t in targets if isinstance(t, dict))
        if not targets or any(not isinstance(x, str) or not x.strip() or count != 1
                              for x, count in ids.items()) or any(
                not isinstance(t, dict) or t.get('skip') for t in targets):
            diagnostics.append(dict(error='TARGET_INVENTORY', message='严格清单须非空、ID 唯一且不得跳过',
                                    conflicts=[i for i, n in ids.items() if not i or n != 1]))

    for t in targets:
        tid = (t or {}).get("target_id") or ""
        if isinstance(t, dict) and t.get("skip"):
            skipped += 1
            results.append({"ok": True, "skipped": True, "target_id": tid,
                            "path": t.get("path"), "reason": t.get("skip") if isinstance(t.get("skip"), str) else "skip"})
            continue
        try:
            results.append(locate(t, root, strict=strict))
        except GuideError as e:
            d = e.to_dict()
            results.append(d)
            diagnostics.append({
                "target_id": d.get("target_id") or tid,
                "path": d.get("path"),
                "error": d.get("error"),
                "message": d.get("message"),
                "candidates": d.get("candidates"),
            })

    note_results = []
    note_failed = 0
    for n in notes or []:
        try:
            note_results.append(check_note(n, root))
        except GuideError as e:
            d = e.to_dict()
            note_results.append(d)
            note_failed += 1
            diagnostics.append({
                "note_id": d.get("note_id") or (n or {}).get("note_id"),
                "path": d.get("path") or (n or {}).get("path"),
                "error": d.get("error"),
                "message": d.get("message"),
                "lines": d.get("lines"),
            })

    # ---- 配对：notes 条目可以带 target_id，targets 条目也可以带 note_id ----
    # 严格模式按完整映射校验。两个不同的目标可引用同一批注，不能代替彼此的登记。
    if strict:
        def mapping_key(item):
            return tuple((item or {}).get(field) for field in ('target_id', 'note_id', 'path'))
        declared = Counter(mapping_key(t) for t in targets if (t or {}).get('note_id'))
        registered = Counter(mapping_key(n) for n in notes or [])
        for mapping in sorted(declared.keys() | registered.keys(), key=repr):
            if declared[mapping] == registered[mapping] == 1:
                continue
            tid, nid, path = mapping
            note_failed += 1
            diagnostics.append({'error': 'NOTE_MAPPING', 'target_id': tid, 'note_id': nid,
                                'path': path, 'declared': declared[mapping],
                                'registered': registered[mapping],
                                'message': '批注映射缺失、错配或重复，请同时核对两份清单'})

    note_by_target = {}
    for n, r in zip(notes or [], note_results):
        tid = (n or {}).get("target_id")
        if tid:
            note_by_target.setdefault(tid, (n, r))
    for t, r in zip(targets, results):
        if not isinstance(t, dict):
            continue
        nid = t.get("note_id")
        if not nid or t.get("target_id") in note_by_target:
            continue
        for n, nr in zip(notes or [], note_results):
            if (n or {}).get("note_id") == nid and (n or {}).get("path", t.get("path")) == t.get("path"):
                note_by_target[t.get("target_id")] = (n, nr)
                break

    # ---- 撞车检测 ----
    duplicates = []
    seen = {}
    for r in results:
        if not r.get("ok") or r.get("skipped"):
            continue
        key = (r["path"], r["line"])
        if key in seen:
            duplicates.append({
                "error": DUPLICATE_TARGET,
                "reason": "两个 code 目标指向同一行",
                "path": r["path"], "line": r["line"],
                "targets": [seen[key]["target_id"], r["target_id"]],
            })
        else:
            seen[key] = r

    for tid, (n, nr) in note_by_target.items():
        if not nr.get("ok"):
            continue
        key = (nr["path"], nr["line"])
        if key in seen:
            code = seen[key]
            reason = "note 目标与 code 目标指向同一行"
            if _is_decl(code):
                reason = "note 目标与 code 目标都落在函数/类型声明行（两个入口都在函数头）"
            duplicates.append({
                "error": DUPLICATE_TARGET,
                "reason": reason,
                "path": nr["path"], "line": nr["line"],
                "targets": [code["target_id"], tid or nr.get("note_id")],
            })
            continue
        # 批注在声明行的上一行：读者点批注看到注释，再点「直达代码」还是同一个函数头，
        # 中间没有可读的语句。这同样属于「两个入口都在函数头」。
        below = (nr["path"], nr["line"] + 1)
        if below in seen and _is_decl(seen[below]):
            code = seen[below]
            duplicates.append({
                "error": DUPLICATE_TARGET,
                "reason": "note 在函数声明上一行，code 目标就是该函数声明行（两个入口都在函数头）",
                "path": nr["path"], "line": nr["line"] + 1,
                "targets": [code["target_id"], tid or nr.get("note_id")],
            })

    # note 之间撞同一行也要报
    note_seen = {}
    for tid, (n, nr) in note_by_target.items():
        if not nr.get("ok"):
            continue
        key = (nr["path"], nr["line"])
        nid = nr.get("note_id") or (n or {}).get("note_id")
        if key in note_seen and note_seen[key][0] != nid:
            duplicates.append({
                "error": DUPLICATE_TARGET,
                "reason": "两条不同批注指向同一行",
                "path": nr["path"], "line": nr["line"],
                "targets": [note_seen[key][1], tid],
            })
        else:
            note_seen.setdefault(key, (nid, tid))

    ok_count = sum(1 for r in results if r.get("ok") and not r.get("skipped"))
    fail_count = sum(1 for r in results if not r.get("ok"))
    unpaired_notes = [n for n in (notes or []) if not (n or {}).get("target_id")]

    by_error = {}
    for d in diagnostics:
        by_error[d["error"]] = by_error.get(d["error"], 0) + 1

    report = {
        "ok": fail_count == 0 and not duplicates and note_failed == 0 and not diagnostics,
        "summary": {
            "total": len(results),
            "success": ok_count,
            "failed": fail_count,
            "untested": skipped + len(unpaired_notes),
            "skipped": skipped,
            "notes_total": len(note_results),
            "notes_failed": note_failed,
            "duplicates": len(duplicates),
        },
        "errors_by_code": by_error,
        "results": results,
        "notes": note_results,
        "duplicates": duplicates,
        "diagnostics": diagnostics,
    }
    return report
