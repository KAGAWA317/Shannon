"""inventory：只读盘点 go/ python/ rust/ 下的锚点与历史教学标记。

三件事：
1. 已有 [SG2:...] 批注 ID 的全量登记（ID -> 文件:行），重复 ID 单独列出。
2. 历史教学标记 [CHnn][导读] / [★核心] / [!坑点] / [!避坑] / [!防学歪] / [→下一站] / [跳过]
   的文件分布，以及「块边界候选」。**只是候选**：删不删要人结合 git blame 与词法判断，
   本工具不做删除判定（brief 第 12 节）。
3. 每个候选文件的 SHA-256、编码、BOM、行尾风格、文件尾是否有换行。

输出必须可重复：不含时间戳、不含绝对路径、条目按路径排序。
"""

import os
import re

from .errors import GuideError, BASELINE_EXISTS
from .source import decode_source, detect_eol, sha256_bytes

SG2_RE = re.compile(r"\[SG2:([^\]]+)\]")
LEGACY_PATTERNS = [
    ("[CHnn][导读]", re.compile(r"\[CH\d+\]\[导读\]")),
    ("[★核心]", re.compile(r"\[★核心\]")),
    ("[!坑点]", re.compile(r"\[!坑点\]")),
    ("[!避坑]", re.compile(r"\[!避坑\]")),
    ("[!防学歪]", re.compile(r"\[!防学歪\]")),
    ("[→下一站]", re.compile(r"\[→下一站\]")),
    ("[跳过]", re.compile(r"\[跳过\]")),
]
EXTS = {".go", ".py", ".rs"}
SKIP_DIRS = {"vendor", "node_modules", "__pycache__", "target", ".venv", "venv",
             "dist", "build", ".git", ".mypy_cache", ".pytest_cache"}
# 判断「整行是注释」的行首标记（候选级启发式，不是删除授权）
COMMENT_PREFIX = ("//", "#", "/*", "*", "*/", "--")


def guard_baseline(root, out_path, force=False):
    """inventory.baseline.json 是首次基线，重复执行不得覆盖。"""
    base = os.path.normpath(os.path.join(root, "study-guide-2", "_work", "inventory.baseline.json"))
    target = os.path.normpath(os.path.abspath(out_path))
    if target == base and os.path.exists(base) and not force:
        raise GuideError(
            BASELINE_EXISTS,
            "inventory.baseline.json 已存在，拒绝覆盖；请换一个 --out，或确认后加 --force",
            out=out_path,
        )


def iter_sources(root, roots):
    """按路径排序产出 (相对路径, 绝对路径)。"""
    out = []
    for r in roots:
        base = os.path.join(root, r)
        if not os.path.isdir(base):
            continue
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS and not d.startswith("."))
            for fn in sorted(filenames):
                if os.path.splitext(fn)[1].lower() in EXTS:
                    abs_path = os.path.join(dirpath, fn)
                    rel = os.path.relpath(abs_path, root).replace("\\", "/")
                    out.append((rel, abs_path))
    out.sort(key=lambda x: x[0])
    return out


def _comment_mask(lines, lang):
    """逐行判断「这一行是否整行都在注释里」。

    不能用「行首是否是 // 或 #」的简单规则：
    - Rust 的 `#[derive(...)]` 以 `#` 开头，但它是属性，不是注释；
    - `/* ... */` 块注释内部的行以 ` 1. 角色：` 之类开头，却确实是注释。
    所以这里维护块注释状态，按语言区分行注释符。
    """
    mask = []
    in_block = False
    for line in lines:
        s = line.strip()
        if in_block:
            mask.append(True)
            if "*/" in s:
                in_block = False
            continue
        if not s:
            mask.append(False)
            continue
        if lang == "py":
            mask.append(s.startswith("#"))
            continue
        if s.startswith("//"):
            mask.append(True)
        elif s.startswith("/*"):
            mask.append(True)
            if "*/" not in s[2:]:
                in_block = True
        else:
            mask.append(False)
    return mask


def _blocks(lines, mask, marker_lines):
    """把标记行扩展成「连续注释块」候选。

    只回答「如果整块删掉，边界在哪」；块里是否混了普通注释、代码、指令，
    由人再判断（brief 第 12 节：混合块、非独立行一律保留）。
    """
    blocks = []
    used = set()
    for ln in marker_lines:
        if ln in used:
            continue
        i = ln - 1
        start = i
        while start - 1 >= 0 and lines[start - 1].strip() and mask[start - 1]:
            start -= 1
        end = i
        while end + 1 < len(lines) and lines[end + 1].strip() and mask[end + 1]:
            end += 1
        for k in range(start, end + 1):
            used.add(k + 1)
        body = lines[start:end + 1]
        marker_lns = [k + 1 for k in range(start, end + 1)
                      if any(p.search(lines[k]) for _, p in LEGACY_PATTERNS)]
        blocks.append({
            "start_line": start + 1,
            "end_line": end + 1,
            "line_count": end - start + 1,
            "marker_lines": marker_lns,
            "comment_only": all(mask[k] for k in range(start, end + 1) if lines[k].strip()),
            # 标记是否落在整行注释里（不是代码行尾的批注）
            "standalone_marker": all(mask[k] for k in marker_lns),
        })
    blocks.sort(key=lambda b: b["start_line"])
    return blocks


def scan_file(rel, abs_path):
    """读取单个文件，返回它的元信息与命中项。"""
    with open(abs_path, "rb") as f:
        raw = f.read()
    text, enc, bom = decode_source(raw)
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines = lines[:-1]

    sg2 = []
    legacy_hits = {name: [] for name, _ in LEGACY_PATTERNS}
    for i, line in enumerate(lines, start=1):
        for m in SG2_RE.finditer(line):
            sg2.append({"note_id": m.group(1).strip(), "line": i, "text": line.strip()[:200]})
        for name, pat in LEGACY_PATTERNS:
            if pat.search(line):
                legacy_hits[name].append(i)

    marker_lines = sorted({ln for lns in legacy_hits.values() for ln in lns})
    lang = os.path.splitext(rel)[1].lower().lstrip(".")
    mask = _comment_mask(lines, lang)
    return {
        "path": rel,
        "sha256": sha256_bytes(raw),
        "bytes": len(raw),
        "lines": len(lines),
        "encoding": enc,
        "bom": bom,
        "eol": detect_eol(text),
        "ends_with_newline": text.endswith("\n") if text else False,
        "sg2": sg2,
        "legacy": {k: v for k, v in legacy_hits.items() if v},
        "legacy_blocks": _blocks(lines, mask, marker_lines) if marker_lines else [],
    }


def build_inventory(root, roots=None):
    roots = [r.strip() for r in (roots or "go,python,rust").split(",") if r.strip()]
    files = iter_sources(root, roots)

    entries = []
    by_ext = {}
    ids = []
    dup_ids = {}
    marker_file_count = 0
    marker_totals = {name: 0 for name, _ in LEGACY_PATTERNS}
    encodings = {}
    eols = {}
    bom_count = 0
    no_final_newline = 0

    for rel, abs_path in files:
        ext = os.path.splitext(rel)[1].lower().lstrip(".")
        by_ext[ext] = by_ext.get(ext, 0) + 1
        info = scan_file(rel, abs_path)
        encodings[info["encoding"]] = encodings.get(info["encoding"], 0) + 1
        eols[info["eol"]] = eols.get(info["eol"], 0) + 1
        if info["bom"]:
            bom_count += 1
        if not info["ends_with_newline"]:
            no_final_newline += 1

        for s in info["sg2"]:
            ids.append({"note_id": s["note_id"], "path": rel, "line": s["line"],
                        "text": s["text"]})
        if info["legacy"]:
            marker_file_count += 1
            for k, v in info["legacy"].items():
                marker_totals[k] += len(v)
        # 只登记「候选文件」：含 SG2 或含历史标记的
        if info["sg2"] or info["legacy"]:
            entries.append(info)

    seen = {}
    for it in ids:
        seen.setdefault(it["note_id"], []).append(it)
    for nid, lst in seen.items():
        if len(lst) > 1:
            dup_ids[nid] = [{"path": x["path"], "line": x["line"]} for x in lst]

    return {
        "ok": True,
        "tool": "guide.py inventory",
        "roots": roots,
        "skip_dirs": sorted(SKIP_DIRS),
        "counts": {
            "files_scanned": len(files),
            "by_ext": by_ext,
            "files_with_sg2": len({x["path"] for x in ids}),
            "sg2_total": len(ids),
            "files_with_legacy_markers": marker_file_count,
            "legacy_total": sum(marker_totals.values()),
            "bom_files": bom_count,
            "files_without_final_newline": no_final_newline,
        },
        "encodings": encodings,
        "eol_styles": eols,
        "sg2": {
            "ids": ids,
            "duplicate_ids": dup_ids,
        },
        "legacy": {
            "marker_totals": marker_totals,
            "note": "块边界只是候选；是否可删需结合词法、完整上下文与 git blame 判断，本工具不做删除判定",
            "files": [{
                "path": e["path"],
                "sha256": e["sha256"],
                "lines": e["lines"],
                "encoding": e["encoding"],
                "bom": e["bom"],
                "eol": e["eol"],
                "ends_with_newline": e["ends_with_newline"],
                "markers": e["legacy"],
                "blocks": e["legacy_blocks"],
            } for e in entries if e["legacy"]],
        },
        "files": [{
            "path": e["path"],
            "sha256": e["sha256"],
            "bytes": e["bytes"],
            "lines": e["lines"],
            "encoding": e["encoding"],
            "bom": e["bom"],
            "eol": e["eol"],
            "ends_with_newline": e["ends_with_newline"],
            "sg2_count": len(e["sg2"]),
            "legacy_count": sum(len(v) for v in e["legacy"].values()),
        } for e in entries],
    }
