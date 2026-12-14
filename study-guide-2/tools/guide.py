#!/usr/bin/env python3
"""guide.py — Shannon study-guide-2 的离线锚点定位与成品校验工具。

子命令（统一离线入口）：
  locate          把 target 规格（文件+作用域+语句类型+原文片段）解析成唯一一行
  check-note      校验 [SG2:<id>] 批注锚点唯一
  inventory       只读盘点源码里的 [SG2:...] 与历史教学标记
  verify-targets  批量解析 targets 清单并做重复指向检测
  plan            预演批注批次：精确差异、安全性、作用域与回滚可行性（不写源码）
  check-plan      只核对计划（不写任何文件，用退出码表结果）
  apply           应用已预审的批次（唯一写源码入口；重复运行不产生新修改）
  rollback        撤销指定批次，默认预演，--execute 才真正执行
  check           check-html 的别名（保留 check-html 不动）
  check-html      只读检查成品 HTML 的双跳转属性、相对路径、离线约束
  test            跑隔离回归用例，证明工具会拒绝错跳

plan / check-plan / apply / rollback 都是 annotate.py 的薄封装：定位、hash 守卫、
可逆性校验与回执格式全部沿用 annotate.py，这里只做路径归一、参数校验和
「只读命令不得改动源码」的事后核对。

所有路径都相对仓库根解析，逃出仓库根一律拒绝。除 apply 与 rollback --execute 外
只读源码，不写业务文件。用法示例见 study-guide-2/README.md。
"""

import argparse
import json
import os
import subprocess
import sys

# 不在仓库里留 __pycache__：这个目录是要被 review 的产物，不能带编译缓存。
sys.dont_write_bytecode = True

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from lib.errors import GuideError, BASELINE_EXISTS  # noqa: E402
from lib.source import find_repo_root, resolve_rel  # noqa: E402


def _dump(obj, indent=2):
    return json.dumps(obj, ensure_ascii=False, indent=indent)


def _emit(obj, out=None, indent=2):
    text = _dump(obj, indent)
    if out:
        os.makedirs(os.path.dirname(os.path.abspath(out)) or ".", exist_ok=True)
        with open(out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text + "\n")
        print("已写入 %s" % out, file=sys.stderr)
    else:
        sys.stdout.write(text + "\n")


def _load_json_arg(value, what):
    """从文件或 stdin（'-'）读 JSON。"""
    if value == "-":
        raw = sys.stdin.read()
        label = "<stdin>"
    else:
        label = value
        try:
            with open(value, "r", encoding="utf-8-sig") as f:
                raw = f.read()
        except OSError as e:
            raise GuideError("BAD_TARGET", "读不到 %s 文件: %s" % (what, e), source=label)
    try:
        return json.loads(raw)
    except json.JSONDecodeError as e:
        raise GuideError("BAD_TARGET", "%s 不是合法 JSON: %s" % (what, e), source=label)


def _targets_from(data):
    """接受单个对象、数组，或 {"targets": [...]} 三种写法。"""
    if isinstance(data, dict) and "targets" in data and isinstance(data["targets"], list):
        return data["targets"]
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        return [data]
    raise GuideError("BAD_TARGET", "targets 清单必须是对象或数组")


# ---------------------------------------------------------------- locate
def cmd_locate(args, root):
    from lib.locate import locate

    data = _load_json_arg(args.target, "target")
    items = _targets_from(data)
    results = []
    failed = 0
    for t in items:
        try:
            results.append(locate(t, root, strict=args.strict))
        except GuideError as e:
            failed += 1
            results.append(e.to_dict())
    if len(items) == 1 and not isinstance(data, list) and "targets" not in data:
        payload = results[0]
    else:
        payload = {"ok": failed == 0, "count": len(results), "failed": failed, "results": results}
    _emit(payload, args.out)
    return 1 if failed else 0


# ------------------------------------------------------------ check-note
def cmd_check_note(args, root):
    from lib.note import check_note

    if args.note:
        data = _load_json_arg(args.note, "note")
        items = data if isinstance(data, list) else [data]
    else:
        items = [{"path": args.path, "note_id": args.note_id}]

    results = []
    failed = 0
    for it in items:
        try:
            results.append(check_note(it, root))
        except GuideError as e:
            failed += 1
            results.append(e.to_dict())
    if len(items) == 1:
        payload = results[0]
    else:
        payload = {"ok": failed == 0, "count": len(results), "failed": failed, "results": results}
    _emit(payload, args.out)
    return 1 if failed else 0


# ------------------------------------------------------------- inventory
def cmd_inventory(args, root):
    from lib.inventory import build_inventory, guard_baseline

    # --out 按仓库根解析（与其它路径参数一致），保证 baseline 守卫比较的是同一个文件
    out = args.out
    if out and not os.path.isabs(out):
        out = os.path.join(root, out)
    inv = build_inventory(root, roots=args.roots)
    if out:
        guard_baseline(root, out, force=args.force)
        _emit(inv, out)
        return 0
    # 默认只打到 stdout；若基线已存在，提示不要覆盖
    base = os.path.join(root, "study-guide-2", "_work", "inventory.baseline.json")
    if os.path.exists(base):
        print("提示：_work/inventory.baseline.json 已存在，本次未写入任何文件；"
              "如需另存请用 --out <新路径>。", file=sys.stderr)
    _emit(inv)
    return 0


# -------------------------------------------------------- verify-targets
def _manifest_digest(targets, notes):
    import hashlib
    data = json.dumps([targets, notes], ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def _check_build_report(root, study, report):
    from lib.targets import verify_targets

    summary = report.get("summary", {}) if isinstance(report, dict) else {}
    counts = ("failed", "notes_failed", "duplicates", "untested", "skipped")
    if (not isinstance(summary, dict) or not summary or report.get("ok") is not True
            or any(summary.get(key) != 0 for key in counts) or report.get("diagnostics")
            or report.get("duplicates")):
        raise GuideError("INVALID_REPORT", "定位有失败、歧义或未测项，拒绝写入页面", summary=summary)
    content = os.path.join(root, study, "content")
    targets = _targets_from(_load_json_arg(os.path.join(content, "targets.json"), "targets"))
    notes = _load_json_arg(os.path.join(content, "notes.json"), "notes")
    if isinstance(notes, dict):
        notes = notes.get("notes")
    if (not targets or not isinstance(notes, list) or not notes
            or len(targets) != summary.get("total") or len(targets) != summary.get("success")
            or len(notes) != summary.get("notes_total")):
        raise GuideError("INVALID_REPORT", "目标或批注数量不等于正式清单，拒绝构建")
    if report.get("manifest_sha256") != _manifest_digest(targets, notes):
        raise GuideError("STALE_REPORT", "定位清单已经变更，重新运行 verify-targets --strict")
    for group, specs, key in (("results", targets, "target_id"), ("notes", notes, "note_id")):
        rows = report.get(group)
        if not isinstance(rows, list) or len(rows) != len(specs):
            raise GuideError("INVALID_REPORT", "报告缺项", group=group)
        for row, spec in zip(rows, specs):
            if (not isinstance(row, dict) or row.get("ok") is not True or row.get("skipped")
                    or not row.get(key) or row[key] != spec.get(key) or row.get("path") != spec.get("path")
                    or not row.get("file_sha256") or not isinstance(row.get("line"), int) or row["line"] < 1):
                raise GuideError("INVALID_REPORT", "报告条目不完整或顺序与清单不符", group=group, item=spec.get(key))
    # 只从正式清单重新定位，不按报告任意读取路径。笔记与代码各自核对，防止旧行号混入。
    current = verify_targets(root, targets, notes, strict=True)
    if not current["ok"]:
        raise GuideError("STALE_REPORT", "当前源码已不能严格定位", diagnostics=current["diagnostics"])
    for group in ("results", "notes"):
        for saved, found in zip(report[group], current[group]):
            if saved != found:
                raise GuideError("STALE_REPORT", "源码或位置变更，重新运行 verify-targets --strict",
                                 path=found.get("path"), item=found.get("target_id") or found.get("note_id"))


def cmd_verify_targets(args, root):
    from lib.targets import verify_targets

    targets = _targets_from(_load_json_arg(args.targets, "targets"))
    notes = None
    if args.notes:
        nd = _load_json_arg(args.notes, "notes")
        notes = nd.get("notes") if isinstance(nd, dict) and "notes" in nd else nd
    report = verify_targets(root, targets, notes, strict=args.strict)
    report["manifest_sha256"] = _manifest_digest(targets, notes)
    _emit(report, args.out)
    return 0 if report["ok"] else 1


# ------------------------------------------------- 批注计划：annotate.py 薄封装
ANNOTATE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "annotate.py")
DEFAULT_CHANGES = "study-guide-2/_work/changes"
BATCH_RE = r"[A-Za-z0-9][A-Za-z0-9._-]*"
SOURCE_DIRS = ("go", "python", "rust")


def _repo_rel(root, path):
    return os.path.relpath(path, root).replace("\\", "/")


def _guard_out(root, out):
    """--out 相对仓库根解析；报告不得写进源码目录。"""
    if not out:
        return None
    abs_out = os.path.abspath(out if os.path.isabs(out) else os.path.join(root, out))
    for name in SOURCE_DIRS:
        src = os.path.join(os.path.abspath(root), name)
        if os.path.normcase(abs_out).startswith(os.path.normcase(src + os.sep)):
            raise GuideError("BAD_TARGET", "--out 不得指向源码目录：%s" % out)
    return abs_out


def _read_plan(plan_path, label):
    """读计划 JSON；只做结构最小校验，内容预审交给 annotate.py。

    ops 缺失时按空计划处理，让 annotate.py 自己报 EMPTY_PLAN，
    避免这里用更粗的错误码盖掉它的精确诊断。
    """
    try:
        with open(plan_path, "r", encoding="utf-8-sig") as f:
            plan = json.load(f)
    except OSError as e:
        raise GuideError("BAD_TARGET", "读不到 %s: %s" % (label, e))
    except json.JSONDecodeError as e:
        raise GuideError("BAD_TARGET", "%s 不是合法 JSON: %s" % (label, e))
    if not isinstance(plan, dict):
        raise GuideError("BAD_TARGET", "%s 必须是 JSON 对象" % label)
    plan.setdefault("ops", [])
    if not isinstance(plan["ops"], list):
        raise GuideError("BAD_TARGET", "%s 的 ops 必须是数组" % label)
    return plan


def _digest(root, rel):
    """源码当前指纹；路径不安全或不存在时返回可读标记，不抛异常。"""
    from lib.source import resolve_rel, sha256_file

    try:
        path = resolve_rel(root, rel, must_exist=False)
    except GuideError:
        return "<unsafe path>"
    if not os.path.isfile(path):
        return "<missing>"
    return sha256_file(path)


def _snapshot(root, plan):
    return {op["file"]: _digest(root, op["file"])
            for op in plan["ops"]
            if isinstance(op, dict) and isinstance(op.get("file"), str)}


def _must_be_untouched(before, after, label):
    """只读命令的事后核对：业务源码逐字节未变，否则当作工具缺陷报错。"""
    changed = sorted(rel for rel, digest in before.items() if after.get(rel) != digest)
    if changed:
        raise GuideError("SOURCE_MUTATED", "%s 改动了业务源码，已停止" % label, files=changed)


def _run_annotate(root, args):
    """转调 annotate.py，返回 (退出码, 解析后的 JSON)。

    子进程强制 UTF-8，避免中文错误信息在 cp936 控制台下把 JSON 弄坏；
    顺手禁掉子进程的 __pycache__，tools/ 是要被 review 的产物。
    """
    env = dict(os.environ)
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    cmd = [sys.executable, ANNOTATE, "--repo", root] + list(args)
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                           errors="replace", env=env)
    except OSError as e:
        raise GuideError("ANNOTATE_FAILED", "起不了 annotate.py: %s" % e)
    out = (p.stdout or "").strip()
    payload = None
    if out:
        try:
            payload = json.loads(out)
        except json.JSONDecodeError:
            payload = None
    if payload is None:
        raise GuideError("BAD_REPORT", "annotate.py 没有给出 JSON 报告",
                         rc=p.returncode, stdout=out[-800:], stderr=(p.stderr or "")[-800:])
    return p.returncode, payload


def _batch_plan(root, batch, changes):
    """apply/rollback 的计划路径由 <changes>/<batch>/plan.json 推出。"""
    import re

    if not re.fullmatch(BATCH_RE, batch or ""):
        raise GuideError("BAD_BATCH", "批次 ID 只允许字母、数字与 ._-：%r" % batch)
    folder = resolve_rel(root, changes.rstrip("/") + "/" + batch, must_exist=False)
    if not os.path.isdir(folder):
        raise GuideError("BAD_BATCH", "批次目录不存在", path=changes.rstrip("/") + "/" + batch)
    plan_path = os.path.join(folder, "plan.json")
    if not os.path.isfile(plan_path):
        raise GuideError("BAD_BATCH", "批次缺少 plan.json", path=_repo_rel(root, folder))
    return folder, plan_path


def cmd_plan(args, root):
    """预演：默认只把报告打到 stdout，写报告的 --out 也只接收结果文件。"""
    out = _guard_out(root, args.out)
    plan_path = resolve_rel(root, args.plan, must_exist=False)
    if not os.path.isfile(plan_path):
        raise GuideError("BAD_TARGET", "计划文件不存在", path=args.plan)
    plan = _read_plan(plan_path, "plan")
    before = _snapshot(root, plan)
    rc, payload = _run_annotate(root, ["plan", "--plan", plan_path])
    _must_be_untouched(before, _snapshot(root, plan), "plan")
    if isinstance(payload, dict):
        payload["plan_path"] = _repo_rel(root, plan_path)
    _emit(payload, out)
    return rc


def cmd_check_plan(args, root):
    """只核对计划：不写计划解析文件、不写源码，结果看退出码。"""
    plan_path = resolve_rel(root, args.plan, must_exist=False)
    if not os.path.isfile(plan_path):
        raise GuideError("BAD_TARGET", "计划文件不存在", path=args.plan)
    plan = _read_plan(plan_path, "plan")
    before = _snapshot(root, plan)
    rc, payload = _run_annotate(root, ["plan", "--plan", plan_path])
    _must_be_untouched(before, _snapshot(root, plan), "check-plan")
    if isinstance(payload, dict):
        payload["plan_path"] = _repo_rel(root, plan_path)
        payload["checked"] = True
    _emit(payload, _guard_out(root, args.out))
    return rc


def cmd_apply(args, root):
    """唯一写源码入口：只应用已预审且 hash 仍匹配的计划，回执由 annotate.py 落盘。"""
    _folder, plan_path = _batch_plan(root, args.batch, args.changes)
    plan = _read_plan(plan_path, "plan")
    if plan.get("batch") != args.batch:
        raise GuideError("BAD_BATCH", "计划里的批次 ID 与 --batch 不一致",
                         expected=args.batch, actual=plan.get("batch"))
    rc, payload = _run_annotate(root, ["apply", "--plan", plan_path, "--changes", args.changes])
    if isinstance(payload, dict):
        payload["plan_path"] = _repo_rel(root, plan_path)
    _emit(payload, _guard_out(root, args.out))
    return rc


def cmd_rollback(args, root):
    """撤销指定批次；默认预演，--execute 才写盘。"""
    _folder, plan_path = _batch_plan(root, args.batch, args.changes)
    plan = _read_plan(plan_path, "plan")
    cmd = ["rollback", "--changes", args.changes, "--batch", args.batch]
    if args.execute:
        cmd.append("--yes")
    before = _snapshot(root, plan)
    rc, payload = _run_annotate(root, cmd)
    if not args.execute:
        _must_be_untouched(before, _snapshot(root, plan), "rollback（预演）")
    if isinstance(payload, dict):
        payload["plan_path"] = _repo_rel(root, plan_path)
    _emit(payload, _guard_out(root, args.out))
    return rc


# ------------------------------------------------------------ check-html
def cmd_check_html(args, root):
    from lib.htmlcheck import check_html

    report = check_html(root, target=args.dir)
    _emit(report, args.out)
    return 0 if report["ok"] else 1


# ------------------------------------------------------------------ test
def cmd_test(args, root):
    from tests.run_tests import run
    return run(root, verbose=args.verbose, only=args.filter)


# ----------------------------------------------------------------- build
def cmd_build(args, root):
    """用手工核验过的 targets 报告渲染 content/pages/*.json。

    先跑 verify-targets 生成报告；build 只读报告与源码，不猜行号。
    行号缺失或报告过期（报告里的文件 hash 与当前源码不符）时拒绝构建。
    """
    import pages

    if args.study_dir.replace(chr(92), "/").rstrip("/") != "study-guide-2":
        raise GuideError("BAD_TARGET", "仅允许在 study-guide-2 下构建正式页面")
    report_path = os.path.join(root, "study-guide-2", "_work", "targets-report.json")
    if not os.path.isfile(report_path):
        raise GuideError("NO_REPORT", "缺少 _work/targets-report.json；先运行 verify-targets --strict")
    report = _load_json_arg(report_path, "targets-report")
    _check_build_report(root, "study-guide-2", report)
    res = pages.build_all(root, "study-guide-2", report=report)
    _emit(res)
    return 0


def build_parser():
    common = argparse.ArgumentParser(add_help=False)
    # 注意：default=SUPPRESS。子解析器若用普通 default，会把主解析器已经读到的
    # --repo 覆盖成 None（argparse 的已知行为），导致工具悄悄回退到自动探测的仓库根。
    common.add_argument("--repo", default=argparse.SUPPRESS,
                        help="仓库根（默认从 tools/ 位置向上探测）")
    common.add_argument("--out", default=None, help="把 JSON 结果写入该文件而不是 stdout")

    ap = argparse.ArgumentParser(
        prog="guide.py",
        description="Shannon study-guide-2 离线锚点定位与成品校验工具",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="所有路径参数都相对仓库根；拒绝绝对路径与逃出仓库根的路径。",
    )
    ap.add_argument("--repo", default=None, help="仓库根（默认自动探测）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("locate", parents=[common], help="解析单个/多个 target")
    p.add_argument("--target", required=True, help="target JSON 文件，'-' 表示 stdin")
    p.add_argument("--strict", action="store_true", help="strict：要求 scope.function，并标注 Rust 为词法结果")
    p.set_defaults(func=cmd_locate)

    p = sub.add_parser("check-note", parents=[common], help="校验 [SG2:id] 锚点")
    p.add_argument("--note", default=None, help="note JSON 文件（{path,note_id} 或数组）")
    p.add_argument("--path", default=None, help="源文件仓库相对路径")
    p.add_argument("--note-id", default=None, help="note_id")
    p.set_defaults(func=cmd_check_note)

    p = sub.add_parser("inventory", parents=[common], help="只读盘点")
    p.add_argument("--roots", default="go,python,rust", help="逗号分隔的扫描根，默认 go,python,rust")
    p.add_argument("--force", action="store_true", help="允许覆盖已存在的 inventory.baseline.json")
    p.set_defaults(func=cmd_inventory)

    p = sub.add_parser("verify-targets", parents=[common], help="批量校验 targets")
    p.add_argument("--targets", required=True, help="targets 清单 JSON")
    p.add_argument("--notes", default=None, help="notes 清单 JSON")
    p.add_argument("--strict", action="store_true")
    p.set_defaults(func=cmd_verify_targets)

    p = sub.add_parser("check-html", parents=[common], help="检查成品 HTML")
    p.add_argument("--dir", default="study-guide-2", help="要检查的目录（仓库相对），默认 study-guide-2")
    p.set_defaults(func=cmd_check_html)

    # check 是 check-html 的别名；参数与输出完全一致，保留 check-html 不动。
    p = sub.add_parser("check", parents=[common], help="check-html 的别名")
    p.add_argument("--dir", default="study-guide-2", help="要检查的目录（仓库相对），默认 study-guide-2")
    p.set_defaults(func=cmd_check_html)

    p = sub.add_parser("plan", parents=[common], help="预演批注计划（不写源码）")
    p.add_argument("--plan", required=True, help="计划 JSON（仓库相对）")
    p.set_defaults(func=cmd_plan)

    p = sub.add_parser("check-plan", parents=[common], help="只核对计划，用退出码表结果")
    p.add_argument("--plan", required=True, help="计划 JSON（仓库相对）")
    p.set_defaults(func=cmd_check_plan)

    p = sub.add_parser("apply", parents=[common], help="应用已预审批次（唯一写源码入口）")
    p.add_argument("--batch", required=True, help="批次 ID；计划取自 <changes>/<batch>/plan.json")
    p.add_argument("--changes", default=DEFAULT_CHANGES, help="批次根目录，默认 " + DEFAULT_CHANGES)
    p.set_defaults(func=cmd_apply)

    p = sub.add_parser("rollback", parents=[common], help="撤销指定批次（默认预演）")
    p.add_argument("--batch", required=True, help="批次 ID")
    p.add_argument("--changes", default=DEFAULT_CHANGES, help="批次根目录，默认 " + DEFAULT_CHANGES)
    p.add_argument("--execute", action="store_true", help="真正执行；缺省只预演")
    p.set_defaults(func=cmd_rollback)

    p = sub.add_parser("build", parents=[common], help="用 targets 报告渲染 content/pages 为 HTML")
    p.add_argument("--study-dir", default="study-guide-2", help="导读目录（仓库相对）")
    p.set_defaults(func=cmd_build)

    p = sub.add_parser("test", parents=[common], help="跑隔离回归用例")
    p.add_argument("--verbose", action="store_true")
    p.add_argument("--filter", default=None, help="只跑名字包含该子串的用例")
    p.set_defaults(func=cmd_test)
    return ap


def main(argv=None):
    ap = build_parser()
    args = ap.parse_args(argv)
    try:
        root = os.path.abspath(args.repo) if args.repo else find_repo_root(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    except GuideError as e:
        _emit(e.to_dict())
        return 2
    try:
        return args.func(args, root)
    except GuideError as e:
        # 失败一律打到 stdout：不能把错误 JSON 写进 --out，
        # 否则会覆盖调用方期望的结果文件（inventory 的 baseline 就是这么被写坏的）。
        _emit(e.to_dict())
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
