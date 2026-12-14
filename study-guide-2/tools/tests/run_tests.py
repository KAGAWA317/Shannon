#!/usr/bin/env python3
"""guide.py test 的实现：隔离回归用例。

原则：
- 所有用例在**临时目录**里跑（复制真实文件 + fixtures），不碰真实工作树。
- 用例数据只有两种来源：真实源文件的逐字节副本，或 tools/tests/fixtures/ 下
  标注了「定位夹具」的短片段。不创建任何教学版业务实现。
- 每个用例都在验证「工具会拒绝错跳」，而不只是「能跳」。

失败时打印用例名、期望、实际，并返回非 0 退出码。
"""

import json
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
TOOLS = os.path.dirname(HERE)
STUDY = os.path.dirname(TOOLS)
REAL_ROOT = os.path.dirname(STUDY)
FIXTURES = os.path.join(HERE, "fixtures")

# 真实源文件（逐字节复制进沙箱）
GO_REAL = "go/orchestrator/internal/activities/simple_task.go"
GO_WF = "go/orchestrator/internal/workflows/simple_workflow.go"

# 夹具
GO_FIX = "go/fixture/kinds.go"
GO_DUP = "go/fixture/dup.go"
GO_NOTES = "go/fixture/notes.go"
GO_NOTES_DUP = "go/fixture/notes_dup.go"
PY_FIX = "python/fixture/mod.py"
RS_FIX = "rust/fixture/lib.rs"
SITE = "site"

SIMPLE_COND = "len(agentInput.ToolParameters) > 0 && len(agentInput.SuggestedTools) > 0"

# 路径往返的断言脚本：交给 node 执行，被测函数由 t61 从产品 assets/guide.js 原文抽出。
JS_ROUNDTRIP = r"""
function main() {
  const root = 'D:/F/ZedProjects/Shannon';
  const bad = [];
  const cases = [
    ['go/orchestrator/main.go', '普通'],
    ['a/b/c/d/deep.go', '深层'],
    ['docs/中文目录/文件.go', '中文'],
    ['docs/has space/x.go', '空格'],
    ['docs/hash#name/x.go', '井号'],
    ['docs/pct%name/x.go', '字面百分号'],
    ['docs/literal%20name/x.go', '字面%20'],
  ];
  for (const [rel, label] of cases) {
    const u = buildZedUrl(root, rel, 12, 3);
    if (!u) { bad.push(label + ': 被拒绝'); continue; }
    const m = u.match(/^zed:\/\/file\/(.*):(\d+):(\d+)$/);
    if (!m) { bad.push(label + ': 形态不对 ' + u); continue; }
    let back;
    try { back = decodeURIComponent(m[1]); } catch (e) { bad.push(label + ': 解码失败'); continue; }
    if (back !== root + '/' + rel) bad.push(label + ': 还原成 ' + back);
    if (m[2] !== '12' || m[3] !== '3') bad.push(label + ': 行列表错');
  }
  const u1 = buildZedUrl(root, 'x.go', 1, 1);
  if (!/^zed:\/\/file\/D:/.test(u1)) bad.push('盘符没有保持字面：' + u1);
  const mustReject = [
    ['D:/etc/passwd', '盘符注入'],
    ['/abs/x.go', '绝对路径'],
    ['../../etc/passwd', '路径穿越'],
  ];
  for (const [rel, label] of mustReject) {
    if (buildZedUrl(root, rel, 1, 1) !== null) bad.push(label + ' 没被拒绝');
  }
  if (buildZedUrl('', 'x.go', 1, 1) !== null) bad.push('空根没被拒绝');
  if (buildZedUrl(root, 'x.go', 0, 1) !== null) bad.push('行号 0 没被拒绝');
  if (buildZedUrl(root, 'x.go', 'abc', 1) !== null) bad.push('非数字行号没被拒绝');
  if (bad.length) { console.error(JSON.stringify(bad, null, 1)); process.exit(1); }
  console.log('OK');
}
main();
"""



# ---------------------------------------------------------------- 沙箱
def build_sandbox(root):
    """复制真实文件与夹具到临时仓库。只写临时目录。"""
    os.makedirs(root, exist_ok=True)

    def put(rel, data, binary=False):
        dst = os.path.join(root, rel)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        if binary:
            with open(dst, "wb") as f:
                f.write(data)
        else:
            with open(dst, "w", encoding="utf-8", newline="") as f:
                f.write(data)

    # 1) 真实文件：逐字节复制，保证用例跑在真代码上
    with open(os.path.join(REAL_ROOT, GO_REAL), "rb") as f:
        real_go = f.read()
    put(GO_REAL, real_go, binary=True)
    with open(os.path.join(REAL_ROOT, GO_WF), "rb") as f:
        put(GO_WF, f.read(), binary=True)

    # 2) 夹具
    for rel in (GO_FIX, GO_DUP, GO_NOTES, GO_NOTES_DUP, PY_FIX, RS_FIX):
        with open(os.path.join(FIXTURES, rel), "rb") as f:
            put(rel, f.read(), binary=True)
    for dirpath, _dirnames, filenames in os.walk(os.path.join(FIXTURES, SITE)):
        for fn in filenames:
            src = os.path.join(dirpath, fn)
            rel = os.path.relpath(src, FIXTURES).replace("\\", "/")
            with open(src, "rb") as f:
                put(rel, f.read(), binary=True)

    # 3) 由真实文件派生的变体（用于歧义 / 行尾 / 编码用例）
    text = real_go.decode("utf-8").replace("\r\n", "\n")   # 统一成 LF 再加工
    block = ('\tif len(agentInput.ToolParameters) > 0 && len(agentInput.SuggestedTools) > 0 {\n'
             '\t\tagentResult, err = ExecuteAgentWithForcedTools(ctx, agentInput)\n'
             '\t} else {\n'
             '\t\tagentResult, err = executeAgentCore(ctx, agentInput, logger)\n'
             '\t}\n')
    assert block in text, "真实文件结构变了：找不到用于制造歧义的语句块"
    put("go/mutated/simple_task_dup.go", text.replace(block, block + block, 1).encode("utf-8"), binary=True)
    put("go/mutated/simple_task_crlf.go", text.replace("\n", "\r\n").encode("utf-8"), binary=True)
    put("go/mutated/simple_task_lf.go", text.encode("utf-8"), binary=True)

    os.makedirs(os.path.join(root, "study-guide-2", "_work"), exist_ok=True)


class Ctx:
    def __init__(self, root):
        self.root = root
        self.calls = 0

    def guide(self, *args, stdin=None, timeout=180):
        """跑一次 guide.py，返回 (returncode, 解析后的 JSON 或 None, 原始 stdout)。"""
        self.calls += 1
        cmd = [sys.executable, os.path.join(TOOLS, "guide.py"), "--repo", self.root] + list(args)
        p = subprocess.run(cmd, input=stdin, capture_output=True, text=True,
                           encoding="utf-8", errors="replace", timeout=timeout)
        obj = None
        out = (p.stdout or "").strip()
        if out:
            try:
                obj = json.loads(out)
            except json.JSONDecodeError:
                obj = None
        return p.returncode, obj, p.stdout + (("\n[stderr]\n" + p.stderr) if p.stderr.strip() else "")

    def locate(self, target, strict=False):
        args = ["locate", "--target", "-"]
        if strict:
            args.append("--strict")
        return self.guide(*args, stdin=json.dumps(target, ensure_ascii=False))

    def write(self, rel, content):
        dst = os.path.join(self.root, rel)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        with open(dst, "w", encoding="utf-8", newline="") as f:
            f.write(content)
        return dst

    def read(self, rel):
        with open(os.path.join(self.root, rel), "r", encoding="utf-8-sig") as f:
            return f.read()


def target(**kw):
    base = {"target_id": "t", "path": GO_REAL, "kind": "condition",
            "scope": {"package": "activities", "function": "ExecuteSimpleTask"}}
    base.update(kw)
    return base


# ---------------------------------------------------------------- 断言
def need(cond, msg):
    if not cond:
        raise AssertionError(msg)


def need_ok(rc, obj, raw, label=""):
    need(rc == 0 and obj and obj.get("ok"), "%s 期望成功，实际 rc=%s\n%s" % (label, rc, raw[:1500]))
    return obj


def need_err(rc, obj, raw, code, label=""):
    need(rc != 0, "%s 期望失败，实际 rc=0\n%s" % (label, raw[:1500]))
    need(obj is not None, "%s 输出不是 JSON\n%s" % (label, raw[:1500]))
    need(obj.get("error") == code,
         "%s 期望错误码 %s，实际 %s\n%s" % (label, code, obj.get("error"), raw[:1500]))
    return obj


TESTS = []


def test(name):
    def deco(fn):
        TESTS.append((name, fn))
        return fn
    return deco


# ---------------------------------------------------------------- 用例
@test("01_zero_match")
def t01(ctx):
    """零命中：片段在文件里根本不存在。"""
    rc, obj, raw = ctx.locate(target(snippet="if len(agentInput.ToolParameters) > 99 {"))
    e = need_err(rc, obj, raw, "ZERO_MATCH", "零命中")
    need(e.get("occurrences") == 0, "occurrences 应为 0，实际 %r" % e.get("occurrences"))


@test("02_ambiguous")
def t02(ctx):
    """歧义：同一片段在同一函数里出现两次。"""
    rc, obj, raw = ctx.locate(target(path=GO_DUP, snippet="if len(input.Tools) > 0 && len(input.Suggested) > 0 {",
                               scope={"package": "fixture", "function": "Gamma"}))
    e = need_err(rc, obj, raw, "AMBIGUOUS", "重复片段")
    cands = e.get("candidates") or []
    need(len(cands) >= 2, "应列出至少 2 个候选，实际 %r" % cands)
    need(all("line" in c and "text" in c for c in cands), "候选必须带行号与文本：%r" % cands)


@test("03_ambiguous_real_file")
def t03(ctx):
    """歧义（真实文件变体）：把 simple_task.go 的那条 if 复制一份，必须报 AMBIGUOUS。"""
    rc, obj, raw = ctx.locate(target(path="go/mutated/simple_task_dup.go", snippet=SIMPLE_COND))
    need_err(rc, obj, raw, "AMBIGUOUS", "真实文件重复片段")


@test("04_comment_only")
def t04(ctx):
    """只存在于注释里：真实文件里的英文注释片段。"""
    rc, obj, raw = ctx.locate(target(kind="call",
                                     snippet="Use activity logger for proper Temporal correlation"))
    e = need_err(rc, obj, raw, "ZERO_MATCH", "注释片段")
    need((e.get("rejected") or {}).get("comment", 0) >= 1,
         "应当被识别为注释命中，实际 rejected=%r" % e.get("rejected"))


@test("05_comment_and_string_only")
def t05(ctx):
    """只存在于注释 / raw string 里：夹具里的两句假语句。"""
    rc, obj, raw = ctx.locate(target(path=GO_FIX, kind="condition",
                                     scope={"package": "fixture", "function": "Beta"},
                                     snippet="if len(input.Tools) > 8 {"))
    e = need_err(rc, obj, raw, "ZERO_MATCH", "注释假语句")
    need((e.get("rejected") or {}).get("comment", 0) >= 1, "应为注释命中：%r" % e.get("rejected"))

    rc, obj, raw = ctx.locate(target(path=GO_FIX, kind="condition",
                                     scope={"package": "fixture", "function": "Beta"},
                                     snippet="if len(input.Tools) > 7 {"))
    e = need_err(rc, obj, raw, "ZERO_MATCH", "字符串假语句")
    need((e.get("rejected") or {}).get("string", 0) >= 1, "应为字符串命中：%r" % e.get("rejected"))


@test("06_scope_wrong_function")
def t06(ctx):
    """作用域错：函数不在这个文件里。"""
    rc, obj, raw = ctx.locate(target(scope={"package": "activities", "function": "SimpleTaskWorkflow"},
                                     snippet=SIMPLE_COND))
    need_err(rc, obj, raw, "SCOPE_NOT_FOUND", "函数不在文件里")


@test("07_scope_wrong_receiver")
def t07(ctx):
    """作用域错：同名方法在另一个类型上。"""
    rc, obj, raw = ctx.locate(target(path=GO_FIX, kind="return", scope={"package": "fixture",
                                                                       "function": "Close",
                                                                       "receiver": "Server"},
                                     snippet="return nil"))
    need_ok(rc, obj, raw, "Server.Close")
    rc, obj, raw = ctx.locate(target(path=GO_FIX, kind="return",
                                     scope={"package": "fixture", "function": "Close", "receiver": "Other"},
                                     snippet="return nil"))
    need_err(rc, obj, raw, "SCOPE_NOT_FOUND", "错误 receiver")


@test("08_kind_mismatch")
def t08(ctx):
    """语句类型错：把 const 块当成函数声明 / 当成调用。"""
    rc, obj, raw = ctx.locate(target(path=GO_FIX, kind="declaration", decl_type="func",
                                     scope={"package": "fixture"}, snippet="const ("))
    e = need_err(rc, obj, raw, "KIND_MISMATCH", "const 当成 func")
    need(e.get("candidates"), "KIND_MISMATCH 必须列出实际命中的语句：%r" % e)

    rc, obj, raw = ctx.locate(target(path=GO_FIX, kind="call", scope={"package": "fixture"},
                                     snippet="const ("))
    need_err(rc, obj, raw, "KIND_MISMATCH", "const 当成 call")

    rc, obj, raw = ctx.locate(target(path=GO_FIX, kind="declaration", decl_type="const",
                                     scope={"package": "fixture"}, snippet="const ("))
    need_ok(rc, obj, raw, "const 声明")


@test("09_kind_mismatch_body_statement")
def t09(ctx):
    """语句类型错（更隐蔽）：赋值语句被声明成 declaration，不能跳到函数头。"""
    rc, obj, raw = ctx.locate(target(kind="declaration",
                                     snippet="mergedContext := make(map[string]any)"))
    e = need_err(rc, obj, raw, "KIND_MISMATCH", "赋值当成声明")
    need(e.get("candidates") and e["candidates"][0]["kind"] == "assign",
         "实际类型应为 assign：%r" % e.get("candidates"))


@test("10_path_escape")
def t10(ctx):
    """路径穿越：三种写法都必须 PATH_ESCAPE。"""
    for bad in ("../../etc/passwd", "D:/Windows/win.ini", "study-guide-2/../../../etc/passwd"):
        rc, obj, raw = ctx.locate(target(path=bad, kind="call", snippet="root"))
        need_err(rc, obj, raw, "PATH_ESCAPE", "路径穿越 %s" % bad)


@test("11_wait_token_line")
def t11(ctx):
    """多行调用：wait 必须定位到 .Get 所在行，不是调用首行。"""
    text = ctx.read(GO_FIX)
    want_line = None
    for i, line in enumerate(text.split("\n"), start=1):
        if ").Get(ctx, &out)" in line:
            want_line = i
            break
    need(want_line, "夹具里找不到 .Get 行")

    snip = '_ = workflow.ExecuteActivity(ctx, "Load", Input{ID: input.ID},).Get(ctx, &out)'
    rc, obj, raw = ctx.locate(target(path=GO_FIX, kind="wait",
                                     scope={"package": "fixture", "function": "Delta"}, snippet=snip))
    o = need_ok(rc, obj, raw, "wait")
    need(o["line"] == want_line, "wait 应定位到第 %d 行，实际 %d" % (want_line, o["line"]))
    need(o["statement"]["start_line"] < o["line"],
         "语句首行 %d 应早于 .Get 行 %d" % (o["statement"]["start_line"], o["line"]))
    need(o["wait_token"]["name"] == "Get", "wait_token 应为 Get：%r" % o.get("wait_token"))

    rc, obj, raw = ctx.locate(target(path=GO_FIX, kind="assign",
                                     scope={"package": "fixture", "function": "Delta"}, snippet=snip))
    o = need_ok(rc, obj, raw, "assign")
    need(o["line"] == o["statement"]["start_line"],
         "assign 应落在语句首行 %d，实际 %d" % (o["statement"]["start_line"], o["line"]))


@test("12_idempotent")
def t12(ctx):
    """幂等：同一目标解析两次结果完全一致；inventory 两次输出一致。"""
    t = target(snippet=SIMPLE_COND)
    a = ctx.guide("locate", "--target", "-", stdin=json.dumps(t, ensure_ascii=False))[2]
    b = ctx.guide("locate", "--target", "-", stdin=json.dumps(t, ensure_ascii=False))[2]
    need(a == b, "两次 locate 输出不一致")

    ctx.guide("inventory", "--out", "study-guide-2/_work/inv_a.json")
    ctx.guide("inventory", "--out", "study-guide-2/_work/inv_b.json")
    ia = ctx.read("study-guide-2/_work/inv_a.json")
    ib = ctx.read("study-guide-2/_work/inv_b.json")
    need(ia == ib, "两次 inventory 输出不一致")


@test("13_crlf_lf")
def t13(ctx):
    """行尾切换：CRLF 与 LF 必须定位到同一行。"""
    snip = SIMPLE_COND
    rc1, o1, r1 = ctx.locate(target(path="go/mutated/simple_task_lf.go", snippet=snip))
    rc2, o2, r2 = ctx.locate(target(path="go/mutated/simple_task_crlf.go", snippet=snip))
    need_ok(rc1, o1, r1, "LF")
    need_ok(rc2, o2, r2, "CRLF")
    need(o1["line"] == o2["line"], "LF=%d 与 CRLF=%d 行号不一致" % (o1["line"], o2["line"]))
    # 不写死行号：断言解析出来的那一行确实是这条语句。
    got = (o1.get("line_text") or "").strip().replace(" ", "")
    want = snip.strip().replace(" ", "")
    need(want in got, "解析到的行内容不含该片段：%r" % (o1.get("line_text") or ""))


@test("14_python_ast")
def t14(ctx):
    """Python：条件、await、文档字符串里的假语句。"""
    rc, obj, raw = ctx.locate(target(path=PY_FIX, kind="condition",
                                     scope={"function": "load"},
                                     snippet="if len(refs) > 0 and len(session) > 0:"))
    o = need_ok(rc, obj, raw, "py condition")
    need(o["confidence"] == "ast", "Python 应为 ast 置信度：%r" % o["confidence"])

    rc, obj, raw = ctx.locate(target(path=PY_FIX, kind="wait", scope={"function": "load"},
                                     snippet="resolved = await resolve_many(refs, session)"))
    o = need_ok(rc, obj, raw, "py await")
    need(o["wait_token"]["name"] == "await", "等待点应为 await：%r" % o.get("wait_token"))
    need(o["line"] == o["wait_token"]["line"], "wait 行号应等于 await 所在行")

    rc, obj, raw = ctx.locate(target(path=PY_FIX, kind="condition", scope={"function": "load"},
                                     snippet="if len(refs) > 5 and len(session) > 5:"))
    e = need_err(rc, obj, raw, "ZERO_MATCH", "py docstring")
    need((e.get("rejected") or {}).get("string", 0) >= 1, "应为字符串命中：%r" % e.get("rejected"))


@test("15_rust_lexical")
def t15(ctx):
    """Rust：嵌套块注释、原始字符串、生命周期。"""
    rc, obj, raw = ctx.locate(target(path=RS_FIX, kind="assign", scope={"function": "run", "receiver": "Holder"},
                                     snippet="let hidden = request.send().await;"))
    e = need_err(rc, obj, raw, "ZERO_MATCH", "嵌套块注释里的假语句")
    need((e.get("rejected") or {}).get("comment", 0) >= 1, "应为注释命中：%r" % e.get("rejected"))

    rc, obj, raw = ctx.locate(target(path=RS_FIX, kind="assign", scope={"function": "run", "receiver": "Holder"},
                                     snippet="let fake = 1;"))
    e = need_err(rc, obj, raw, "ZERO_MATCH", "原始字符串里的假语句")
    need((e.get("rejected") or {}).get("string", 0) >= 1, "应为字符串命中：%r" % e.get("rejected"))

    rc, obj, raw = ctx.locate(target(path=RS_FIX, kind="declaration", decl_type="struct",
                                     scope={"package": "fixture"}, snippet="pub struct Holder<'a> {"))
    o = need_ok(rc, obj, raw, "生命周期不影响结构识别")
    need(o["confidence"] == "lexical", "Rust 必须标 lexical：%r" % o["confidence"])

    rc, obj, raw = ctx.locate(target(path=RS_FIX, kind="wait", scope={"function": "run", "receiver": "Holder"},
                                     snippet="let response = request.send().await.map_err(|e| {"))
    o = need_ok(rc, obj, raw, "rust await")
    need(o["confidence"] == "lexical", "Rust 必须标 lexical：%r" % o["confidence"])
    need(o["wait_token"]["name"] == "await", "等待点应为 await：%r" % o.get("wait_token"))


@test("16_note_checks")
def t16(ctx):
    """check-note：唯一命中 / 重复 / 缺失。"""
    rc, obj, raw = ctx.guide("check-note", "--path", GO_NOTES, "--note-id", "fixture.alpha")
    o = need_ok(rc, obj, raw, "唯一批注")
    need(o["line"] == 7, "批注应在第 7 行，实际 %d" % o["line"])
    need(o["text"].lstrip().startswith("// [SG2:fixture.alpha]"), "首行全文不对：%r" % o["text"])

    rc, obj, raw = ctx.guide("check-note", "--path", GO_NOTES_DUP, "--note-id", "fixture.dup")
    e = need_err(rc, obj, raw, "NOTE_DUPLICATE", "重复批注")
    need(len(e.get("lines") or []) == 2, "应列出 2 处：%r" % e.get("lines"))

    rc, obj, raw = ctx.guide("check-note", "--path", GO_NOTES, "--note-id", "no.such.note")
    need_err(rc, obj, raw, "NOTE_NOT_FOUND", "缺失批注")


@test("17_verify_targets_duplicate")
def t17(ctx):
    """verify-targets：两个目标指向同一行必须报 DUPLICATE_TARGET。"""
    targets = [
        target(target_id="dup.a", snippet=SIMPLE_COND),
        target(target_id="dup.b", snippet=SIMPLE_COND),
    ]
    rc, obj, raw = ctx.guide("verify-targets", "--targets", "-",
                             stdin=json.dumps({"targets": targets}, ensure_ascii=False))
    need(rc != 0, "重复目标应失败\n%s" % raw[:1200])
    need(obj and obj["summary"]["duplicates"] >= 1, "应检出 duplicates：%s" % raw[:1200])
    need(obj["duplicates"][0]["error"] == "DUPLICATE_TARGET", "错误码应为 DUPLICATE_TARGET")


@test("18_verify_targets_note_collision")
def t18(ctx):
    """verify-targets：note 与 code 都落在函数声明行 → DUPLICATE_TARGET。"""
    targets = [target(target_id="hdr", kind="declaration",
                      snippet="func ExecuteSimpleTask(ctx context.Context, input ExecuteSimpleTaskInput) "
                              "(ExecuteSimpleTaskResult, error) {",
                      note_id="simple.func-header")]
    notes = [{"path": GO_REAL, "note_id": "simple.func-header", "target_id": "hdr"}]
    # 把批注真的写进沙箱文件，模拟「note 落在函数声明行」
    text = ctx.read(GO_REAL)
    text = text.replace("func ExecuteSimpleTask(ctx",
                        "// [SG2:simple.func-header] 夹具批注：故意放在函数声明行\nfunc ExecuteSimpleTask(ctx", 1)
    ctx.write(GO_REAL, text)
    npath = ctx.write("study-guide-2/_work/notes.json", json.dumps({"notes": notes}, ensure_ascii=False))
    rc, obj, raw = ctx.guide("verify-targets", "--targets", "-", "--notes", npath,
                             stdin=json.dumps({"targets": targets}, ensure_ascii=False))
    need(obj and obj["summary"]["duplicates"] >= 1,
         "note 与 code 撞同一行应报重复\n%s" % raw[:1500])
    need("函数头" in obj["duplicates"][0]["reason"] or "同一行" in obj["duplicates"][0]["reason"],
         "原因说明不对：%r" % obj["duplicates"][0])


@test("19_check_html")
def t19(ctx):
    """check-html：缺属性 / 行号不一致 / 硬编码盘符 / 远程资源 / 断链 / 根路径错算。"""
    rc, obj, raw = ctx.guide("check-html", "--dir", SITE)
    need(rc != 0, "有问题的页面应返回非 0\n%s" % raw[:800])
    codes = {e["code"] for e in obj["errors"]}
    for want in ("DATA_INCOMPLETE", "LINE_MISMATCH", "HARDCODED_ABS_PATH",
                 "REMOTE_RESOURCE", "BROKEN_LINK", "ROOT_PREFIX_WRONG"):
        need(want in codes, "缺少 %s 检查，实际命中 %s" % (want, sorted(codes)))
    need(obj["summary"]["pages"] == 2, "应检查 2 个页面，实际 %r" % obj["summary"]["pages"])


@test("20_baseline_not_overwritten")
def t20(ctx):
    """inventory：已存在的 baseline 不得被覆盖。"""
    base = "study-guide-2/_work/inventory.baseline.json"
    ctx.write(base, '{"sentinel": "first-baseline"}\n')
    rc, obj, raw = ctx.guide("inventory", "--out", base)
    need_err(rc, obj, raw, "BASELINE_EXISTS", "覆盖基线")
    need(ctx.read(base) == '{"sentinel": "first-baseline"}\n', "基线文件被改动了")
    # 不带 --out 时仍然只打到 stdout，并提示基线已存在
    rc, obj, raw = ctx.guide("inventory")
    need(rc == 0 and obj and obj["tool"] == "guide.py inventory", "默认输出应到 stdout")
    need("已存在" in raw, "应提示基线已存在：%s" % raw[:300])


@test("21_inventory_counts")
def t21(ctx):
    """inventory：能跑完，且计数与文件系统一致。"""
    rc, obj, raw = ctx.guide("inventory")
    o = need_ok(rc, obj, raw, "inventory")
    need(o["counts"]["files_scanned"] > 0, "扫描文件数应为正")
    need("go" in o["counts"]["by_ext"], "应按扩展名统计：%r" % o["counts"]["by_ext"])
    need(o["sg2"]["ids"], "应登记 [SG2:...] 批注：%r" % o["sg2"]["ids"])
    need(o["sg2"]["duplicate_ids"].get("fixture.dup"),
         "夹具里 fixture.dup 是重复 ID，应被检出：%r" % o["sg2"]["duplicate_ids"])
    need(len(o["sg2"]["duplicate_ids"]["fixture.dup"]) == 2, "重复 ID 应列出 2 处")


@test("22_strict_requires_scope")
def t22(ctx):
    """strict：没有 scope.function 的文件级目标必须显式 allow_file_scope。"""
    rc, obj, raw = ctx.locate({"target_id": "file-scope", "path": GO_FIX, "kind": "declaration",
                               "snippet": "const ("}, strict=True)
    need_err(rc, obj, raw, "SCOPE_NOT_FOUND", "strict 缺 scope")
    rc, obj, raw = ctx.locate({"target_id": "file-scope", "path": GO_FIX, "kind": "declaration",
                               "snippet": "const (", "scope": {"allow_file_scope": True}}, strict=True)
    need_ok(rc, obj, raw, "strict + allow_file_scope")


@test("23_snippet_changed")
def t23(ctx):
    """快照哈希不符：计划里的 hash 与当前文件不一致必须拒绝。"""
    rc, obj, raw = ctx.locate(target(snippet=SIMPLE_COND, file_sha256="0" * 64))
    e = need_err(rc, obj, raw, "SNIPPET_CHANGED", "哈希不符")
    need(e.get("actual") and e["actual"] != "0" * 64, "应给出实际哈希：%r" % e)


def _build_fixture(ctx):
    base = 'study-guide-2/'
    report = base + '_work/targets-report.json'
    targets = ctx.write(base + 'content/targets.json', json.dumps([target(snippet=SIMPLE_COND, note_id='simple.choose-forced-tools')]))
    notes = ctx.write(base + 'content/notes.json', json.dumps([{'target_id': 't', 'note_id': 'simple.choose-forced-tools', 'path': GO_REAL}]))
    ctx.write(base + 'content/site.json', '{}')
    ctx.write(base + 'content/pages/test.json', json.dumps({'id': 'test', 'title': '定位测试', 'path': base + 'index.html', 'blocks': [{'type': 'step', 'id': 's1', 'title': '条件', 'note_target': 'simple.choose-forced-tools', 'code_target': 't'}]}))
    rc, obj, raw = ctx.guide('verify-targets', '--strict', '--targets', targets, '--notes', notes)
    need_ok(rc, obj, raw, '隔离报告')
    ctx.write(report, json.dumps(obj))
    ctx.write(base + 'index.html', 'keep')
    return report, obj


@test('24_build_failed_report')
def t24(ctx):
    path, report = _build_fixture(ctx)
    report['ok'] = False
    report['summary'].update(total=2, failed=1)
    report['results'].append({'ok': False, 'error': 'KIND_MISMATCH', 'target_id': 'not-on-page'})
    ctx.write(path, json.dumps(report))
    need_err(*ctx.guide('build'), 'INVALID_REPORT', '不允许忽略未上页的失败项')
    need(ctx.read('study-guide-2/index.html') == 'keep', '失败不应覆盖页面')


@test('25_build_missing_result')
def t25(ctx):
    path, report = _build_fixture(ctx)
    report['notes'] = []
    report['summary']['notes_total'] = 0
    ctx.write(path, json.dumps(report))
    need_err(*ctx.guide('build'), 'INVALID_REPORT', '报告漏项')
    need(ctx.read('study-guide-2/index.html') == 'keep', '漏项不应覆盖页面')


@test('26_build_changed_spec')
def t26(ctx):
    _build_fixture(ctx)
    ctx.write('study-guide-2/content/targets.json', json.dumps([target(snippet=SIMPLE_COND, kind='return', note_id='simple.choose-forced-tools')]))
    need_err(*ctx.guide('build'), 'STALE_REPORT', 'ID 不变但目标内容已变')
    need(ctx.read('study-guide-2/index.html') == 'keep', '过期不应覆盖页面')


@test('27_build_verified_report')
def t27(ctx):
    _build_fixture(ctx)
    need_ok(*ctx.guide('build'), '完整报告可构建')
    need(ctx.read('study-guide-2/index.html').count('data-target=') == 2, '样板必须恰有两个入口')


def _published(ctx):
    import re
    _, obj = _build_fixture(ctx)
    ctx.write('study-guide-2/assets/style.css', '')
    ctx.write('study-guide-2/assets/guide.js', '')
    need_ok(*ctx.guide('build'), '成品对照')
    path = 'study-guide-2/index.html'
    html = ctx.read(path)
    # 只改临时页面；只保留该页面自带的站内链接。
    html = re.sub(r'href="(?!#|index\.html|assets/)[^"]+\.html"', 'href="index.html"', html)
    ctx.write(path, html)
    return path, html, obj


def _reject_html(ctx, key):
    rc, obj, raw = ctx.guide('check-html')
    need(rc != 0 and obj and any(e['code'] == key and e.get('page') == 'study-guide-2/index.html'
                                  for e in obj.get('errors', [])), '应报告 %s，实际 rc=%s %s' % (key, rc, raw[:340]))


@test('28_published_step_removed')
def t28(ctx):
    import re
    path, html, _ = _published(ctx)
    changed, n = re.subn(r'<section class="step" id="s1">.*?</section>', '', html, flags=re.S)
    need(n == 1, '未找到预期步骤')
    ctx.write(path, changed)
    _reject_html(ctx, 'STEP_SET')


@test('29_published_buttons_swapped')
def t29(ctx):
    import re
    path, html, _ = _published(ctx)
    pair = re.findall(r'<a class="btn btn-.*?</a><code class="loc".*?</code>', html)
    need(len(pair) == 2 and ''.join(pair) in html, '未找到两组入口')
    ctx.write(path, html.replace(''.join(pair), ''.join(reversed(pair))))
    _reject_html(ctx, 'ENTRY_MISMATCH')


@test('30_published_copy_or_visible_line')
def t30(ctx):
    path, html, obj = _published(ctx)
    loc = GO_REAL + ':' + str(obj['results'][0]['line'])
    for loc_format in ('>%s</code>', 'data-copy="%s"'):
        need(loc_format % loc in html, '定位文字夹具不存在')
        ctx.write(path, html.replace(loc_format % loc, loc_format % (GO_REAL + ':1'), 1))
        _reject_html(ctx, 'LOCATION_MISMATCH')


@test('31_published_source_changed')
def t31(ctx):
    _published(ctx)
    src = ctx.read(GO_REAL)
    try:
        ctx.write(GO_REAL, '// 定位夹具：前方新增一行\n' + src)
        _reject_html(ctx, 'SOURCE_CHANGED')
    finally:
        ctx.write(GO_REAL, src)


@test('32_published_bad_fragment')
def t32(ctx):
    path, html, _ = _published(ctx)
    ctx.write(path, html.replace('href="#main"', 'href="#missing-step"'))
    _reject_html(ctx, 'BROKEN_FRAGMENT')


@test('33_published_intact')
def t33(ctx):
    _published(ctx)
    obj = need_ok(*ctx.guide('check-html'), '完整的页面必须通过')
    need(obj['summary'].get('steps') == 1 and len(obj.get('entries', [])) == 2, '应反查一对入口和源码指纹')


@test('34_published_no_note_fallback')
def t34(ctx):
    _build_fixture(ctx)
    p = 'study-guide-2/content/pages/test.json'
    page = json.loads(ctx.read(p))
    page['blocks'][0]['note_target'] = 't'  # 只有代码目标，不能当作批注
    ctx.write(p, json.dumps(page))
    need_err(*ctx.guide('build'), 'INVALID_STEP', '不得用代码行冒充批注')
    need(ctx.read('study-guide-2/index.html') == 'keep', '失败不应覆盖页面')


@test('35_published_invalid_later_page')
def t35(ctx):
    _build_fixture(ctx)
    p = 'study-guide-2/content/pages/zz.json'
    page = json.loads(ctx.read('study-guide-2/content/pages/test.json'))
    page.update(id='other', path='study-guide-2/other/index.html')
    page['blocks'][0].pop('code_target')
    ctx.write(p, json.dumps(page))
    try:
        need_err(*ctx.guide('build'), 'INVALID_STEP', '最后一页缺代码目标')
        need(ctx.read('study-guide-2/index.html') == 'keep', '失败不能留下前半站新页面')
    finally:
        os.remove(os.path.join(ctx.root, p))


@test('36_step_navigation')
def t36(ctx):
    import re
    _build_fixture(ctx)
    name = 'study-guide-2/content/pages/test.json'
    obj = json.loads(ctx.read(name))
    obj['blocks'].append(dict(obj['blocks'][0], id='s2', title='对照'))
    ctx.write(name, json.dumps(obj))
    need_ok(*ctx.guide('build'), '导航构建')
    page = ctx.read('study-guide-2/index.html')
    toc = re.search(r'<details [^>]*id="step-index".*?</details>', page, re.S)
    need(toc and re.findall('href="#([^"]+)"', toc[0]) == ['s1', 's2'], '步骤目录须按内容源顺序生成')
    sections = re.findall(r'<section class="step" .*?</section>', page, re.S)
    need(len(sections)==2 and 'href="#s2"' in sections[0] and 'href="#s1"' in sections[1], '上/下一站缺失')
    need(all('href="#step-index"' in s for s in sections), '每站都应能回到目录')
    need(page.count('class="loc"') == 4 and '未能打开 Zed' in page, '保留分列定位和失败时的说明')


def _annotate(ctx, *args):
    p = subprocess.run([sys.executable, os.path.join(TOOLS, 'annotate.py'), '--repo', ctx.root, *args],
                       capture_output=True, text=True, encoding='utf-8', timeout=30)
    return p.returncode, json.loads(p.stdout) if p.stdout else None, p.stdout + p.stderr


def _legacy_receipt(ctx, batch, names):
    import hashlib
    digest = lambda b: hashlib.sha256(b).hexdigest()
    anchor = '\t// if len(input.Tools) > 8 {'
    base = ctx.read(GO_FIX).replace('\r\n', '\n').replace('\n', '\r\n')
    need(base.count(anchor) == 1, '原注释定位夹具已变')
    ops, steps, files, snapshots = [], [], [], []
    for n, name in enumerate(names):
        nid = 'guard.example-' + str(n)
        lines = ['// [SG2:%s] 批注边界' % nid, '// 第二行']
        marked = base.replace(anchor, ''.join('\t' + line + '\r\n' for line in lines) + anchor)
        path = ctx.write(name, marked)
        before, after = digest(base.encode()), digest(marked.encode())
        ops.append(dict(op='insert_note', file=name, note_id=nid, lines=lines, lang='go',
                        expect_sha256=before, before=anchor.strip(), scope={'function': 'Beta'}))
        steps.append(dict(op=n, file=name, status='INSERT', note_id=nid, lines_added=len(lines),
                          insert_at_line=base[:base.index(anchor)].count('\n') + 1,
                          orig_sha256=before, new_sha256=after))
        files.append(dict(file=name, status='WRITTEN', before=before, after=after))
        snapshots.append((path, base.encode(), marked.encode()))
    folder = 'study-guide-2/_work/changes/' + batch + '/'
    ctx.write(folder + 'plan.json', json.dumps(dict(batch=batch, ops=ops)))
    ctx.write(folder + 'applied.json', json.dumps(dict(batch=batch, steps=steps, files=files)))
    return snapshots


def _raw(path):
    with open(path, 'rb') as stream:
        return stream.read()


@test('37_guard_adjacent_comment')
def t37(ctx):
    batch = 'adjacent'
    (path, original, applied), = _legacy_receipt(ctx, batch, ['go/fixture/adjacent.go'])
    dry = need_ok(*_annotate(ctx, 'rollback', '--batch', batch), '预演')
    need(_raw(path) == applied, '预演改了文件')
    rc, result, raw = _annotate(ctx, 'rollback', '--batch', batch, '--yes')
    need(_raw(path) == original, '相邻原注释或行尾受损：预演行数 %s，执行 rc=%s' % (dry['steps'][0]['lines'], rc))
    need_ok(rc, result, raw, '按批撤销')
    need(dry['steps'][0]['lines'] == 2, '不能按连续注释推断批注范围')


@test('38_guard_all_files_first')
def t38(ctx):
    items = _legacy_receipt(ctx, 'drift', ['go/fixture/before.go', 'go/fixture/later.go'])
    # 第二份文件在原批次之后发生了外部变化。
    with open(items[1][0], 'ab') as stream:
        stream.write(b'// kept\r\n')
    unchanged = [_raw(p) for p, _, _ in items]
    rc, obj, raw = _annotate(ctx, 'rollback', '--batch', 'drift', '--yes')
    need([_raw(p) for p, _, _ in items] == unchanged, '整批预审没结束，已修改前面的文件')
    need_err(rc, obj, raw, 'DRIFT_BLOCKS_ROLLBACK', '后续批次必须阻止回滚')


@test('39_guard_corrupt_receipt')
def t39(ctx):
    (path, _, applied), = _legacy_receipt(ctx, 'bad', ['go/fixture/changed.go'])
    name = 'study-guide-2/_work/changes/bad/applied.json'
    log = json.loads(ctx.read(name))
    log['steps'][0]['orig_sha256'] = '0' * 64
    ctx.write(name, json.dumps(log))
    for mode in [[], ['--yes']]:
        rc, obj, raw = _annotate(ctx, 'rollback', '--batch', 'bad', *mode)
        need(rc and obj and not obj['ok'], '错误的步骤哈希必须在预演和执行中被拒绝')
        need(_raw(path) == applied, '日志不符时不能写入')


def _insert_fixture(ctx, batch, content=None):
    from hashlib import sha256
    name = 'go/fixture/' + batch + '.go'
    src = ctx.read(GO_FIX) if content is None else content
    f = ctx.write(name, src)
    note_id = 'guard.' + batch
    op = dict(file=name, lang='go', op='insert_note', note_id=note_id,
              scope={'function': 'Beta'}, before='if len(input.Tools) > 0 {',
              expect_sha256=sha256(_raw(f)).hexdigest(), lines=['// [SG2:%s] 仅供定位' % note_id])
    return f, dict(batch=batch, ops=[op])


def _run_plan(ctx, plan, mode='apply'):
    path = ctx.write('study-guide-2/_work/' + plan['batch'] + '.json', json.dumps(plan))
    return _annotate(ctx, mode, '--plan', path)


@test('40_guard_second_apply_retains_inverse')
def t40(ctx):
    f, plan = _insert_fixture(ctx, 'twice')
    before = _raw(f)
    need_ok(*_run_plan(ctx, plan), '第一次应用')
    rec = 'study-guide-2/_work/changes/twice/applied.json'
    saved, after = ctx.read(rec), _raw(f)
    need_ok(*_run_plan(ctx, plan), '重复应用')
    need(ctx.read(rec) == saved and _raw(f) == after, '重复应用不得覆盖原逆向日志')
    need_ok(*_annotate(ctx, 'rollback', '--batch', 'twice', '--yes'), '逆向')
    need(_raw(f) == before, '逐字节恢复失败')


@test('41_guard_exact_adjacent_context')
def t41(ctx):
    src = ctx.read(GO_FIX).rstrip('\n')
    needle = '\tif len(input.Tools) > 0 {'
    src = src.replace(needle, needle + '\n\t}\n\t// exact anchor\n' + needle)
    f, plan = _insert_fixture(ctx, 'nearby', src)
    plan['ops'][0]['preceded_by'] = ['// exact anchor']
    need_ok(*_run_plan(ctx, plan), '同名调用应只在前文精确匹配时插入')
    need(b'// exact anchor\n\t// [SG2:guard.nearby]' in _raw(f), '没有贴在所讲语句前')
    need_ok(*_annotate(ctx, 'rollback', '--batch', 'nearby', '--yes'), '无末尾换行')
    need(_raw(f) == src.encode(), '尾部字节变更')


@test('42_guard_missing_scope_and_changed_note')
def t42(ctx):
    f, plan = _insert_fixture(ctx, 'mismatch')
    op = plan['ops'][0]
    op['scope']['function'] = 'Absent'
    need(_run_plan(ctx, plan, 'plan')[0] != 0, '不能把不存在的作用域当全文件')
    op['scope']['function'] = 'Beta'
    need_ok(*_run_plan(ctx, plan), '首次')
    changed = ctx.read(op['file']).replace('仅供定位', '另有修改')
    ctx.write(op['file'], changed)
    need(_run_plan(ctx, plan)[0] != 0 and _raw(f) == changed.encode(), 'ID 存在不能代替字节检查')


@test('43_guard_remove_exact_inverse')
def t43(ctx):
    old = '\t// [CH01][导读] 定位夹具\r\n'
    src = ctx.read(GO_FIX).replace('\tvar agentResult Result', old.rstrip('\r\n') + '\n\tvar agentResult Result')
    f, plan = _insert_fixture(ctx, 'precise', src.replace('\n', '\r\n'))
    original = _raw(f)
    op = plan['ops'][0]
    plan['ops'] = [dict(file=op['file'], op='remove_block', lang='go', fingerprint=old,
                        reason='已核实教学夹具', expect_sha256=op['expect_sha256'])]
    need_ok(*_run_plan(ctx, plan), '移除')
    need(_raw(f) == original.replace(old.encode(), b''), '移除范围')
    need_ok(*_annotate(ctx, 'rollback', '--batch', 'precise', '--yes'), '恢复旧块')
    need(_raw(f) == original, '旧块必须插回原字节偏移')


@test('44_guard_strict_mapping')
def t44(ctx):
    t = target(snippet=SIMPLE_COND, note_id='simple.choose-forced-tools')
    n = dict(target_id='t', note_id=t['note_id'], path=GO_REAL)
    for entries in ([], [dict(n, target_id='other')], [n, n]):
        np = ctx.write('study-guide-2/_work/incomplete.json', json.dumps(entries))
        rc, report, raw = ctx.guide('verify-targets', '--strict', '--targets', '-', '--notes', np,
                                    stdin=json.dumps([t]))
        need(rc and report and not report['ok'] and report['errors_by_code'].get('NOTE_MAPPING'),
             '严格验证必须拒绝漏配、错配或重复配对：%r' % entries)


@test('45_r8_pending_partial_recovery')
def t45(ctx):
    # 仅在临时目录模拟进程在文件替换后、写最终回执前中断。
    a, plan = _insert_fixture(ctx, 'pending')
    b, other = _insert_fixture(ctx, 'other')
    plan['ops'] += other['ops']
    orig = [_raw(a), _raw(b)]
    need_ok(*_run_plan(ctx, plan), '两个文件')
    full = [_raw(a), _raw(b)]
    log = os.path.join(ctx.root, 'study-guide-2', '_work', 'changes', 'pending', 'applied.json')
    os.remove(log)
    ctx.write(plan['ops'][1]['file'], orig[1].decode())
    rc, why, raw = _run_plan(ctx, plan)
    need(rc and why and why.get('error') == 'PARTIAL_BATCH', '中断必须报告已部分写入：' + raw[:200])
    need_ok(*_annotate(ctx, 'rollback', '--batch', 'pending'), '先预演')
    need([_raw(a), _raw(b)] == [full[0], orig[1]], '预演不写')
    need_ok(*_annotate(ctx, 'rollback', '--batch', 'pending', '--yes'), '只逆向实际写入者')
    need([_raw(a), _raw(b)] == orig, '恢复字节不一致')
    need_ok(*_run_plan(ctx, plan), '整批恢复后重试')
    os.remove(log)
    res = need_ok(*_run_plan(ctx, plan), '仅补回执')
    need(res.get('status') == 'RECOVERED_RECEIPT' and [_raw(a), _raw(b)] == full, '补回执不能二次插入')


@test('46_r8_marker_must_be_a_comment')
def t46(ctx):
    bad = []
    for file, text in [('python/fixture/instr.py', '"""\n# [SG2:test.fake] 文字\n"""\n'),
                       ('go/fixture/instr.go', 'package fixture\nvar _ = `\n// [SG2:test.fake] 文字\n`\n'),
                       ('rust/fixture/instr.rs', 'const S:&str = r#"\n// [SG2:test.fake] 文字\n"#;\n'),
                       ('go/fixture/inblock.go', 'package fixture\n/*\n// [SG2:test.fake] 文字\n*/\n')]:
        ctx.write(file, text)
        rc, result, raw = ctx.guide('check-note', '--path', file, '--note-id', 'test.fake')
        if not rc or not result or result.get('error') != 'NOTE_NOT_FOUND':
            bad.append(file)
    need(not bad, '误把字符串或注释块里的标记当成批注首行：%r' % bad)


@test('47_r8_strict_inventory_empty_or_repeated')
def t47(ctx):
    first = target(snippet=SIMPLE_COND)
    other = target(kind='assign', snippet='agentResult, err = executeAgentCore(ctx, agentInput, logger)')
    for items in ([], [first, other], [dict(first, skip=True)], [dict(first, target_id='')]):
        rc, result, raw = ctx.guide('verify-targets', '--strict', '--targets', '-', stdin=json.dumps(items))
        need(rc and result and result.get('errors_by_code', {}).get('TARGET_INVENTORY'),
             '严格模式接受了空清单、重复、跳过或空 ID：%r' % items)


@test('48_r8_unsafe_insert')
def t48(ctx):
    src = ctx.read(GO_FIX).replace('`if len(input.Tools) > 7 {`', '`\nnot a statement\n`')
    for name, fn, before in [('raw', 'Beta', 'not a statement'),
                            ('arg', 'Delta', src.split('workflow.ExecuteActivity(ctx, "Load",\n')[1].splitlines()[0]),
                            ('docs', 'Delta', next(x for x in src.splitlines() if x.startswith('func Delta')))]:
        f, plan = _insert_fixture(ctx, name, src)
        plan['ops'][0].update(scope={'function':fn}, before=before)
        rc, obj, raw = _run_plan(ctx, plan, 'plan')
        need(rc and obj and obj.get('error') == 'UNSAFE_POSITION' and _raw(f)==src.encode(),
             '计划不应准许改动字符串、参数或声明文档：' + name + raw[:140])


@test('49_r8_safe_language_boundaries')
def t49(ctx):
    import hashlib
    for i, (name, lang, body, place, safe) in enumerate([
            ('doc.py','python', '"""\ninside\n"""\nvalue = 3\n', 'inside', False),
            ('arg.py','python', 'value = (\n    3\n)\n', '3', False),
            ('ok.py','python', 'if True:\n    value = 3\n', 'value = 3', True),
            ('raw.rs','rust', 'const S:&str=r#"\ninside\n"#;\n', 'inside', False)]):
        path = lang + '/fixture/' + name
        f = ctx.write(path, body)
        op = dict(op='insert_note', file=path, lang=lang, before=place, note_id='guard.lang',
                  lines=[('#' if lang=='python' else '//') + ' [SG2:guard.lang] 只供定位'],
                  expect_sha256=hashlib.sha256(body.encode()).hexdigest())
        rc, obj, raw = _run_plan(ctx, dict(batch='guard'+str(i), ops=[op]), 'plan')
        need(bool(obj) and (obj.get('ok') if safe else obj.get('error')=='UNSAFE_POSITION'), name+raw[:160])
        need(_raw(f)==body.encode(), '预演不改文件')


@test('50_r8_go_syntax_and_doc_binding')
def t50(ctx):
    src = ctx.read(GO_FIX)
    def digest(text):
        path = ctx.write('go/fixture/doc_binding.go', text)
        from lib.lang_go import goast_json
        data = goast_json(path)
        h = data.get('syntax_sha256')
        need(h and len(h)==64, '缺少 Go 词法与文档指纹')
        return h
    base = digest(src)
    need(base == digest(src.replace('\tvar agentResult Result', '\t// [SG2:test.go-safe] 定位\n\tvar agentResult Result')), '合法整行批注误报')
    need(base == digest(src.replace('\tvar agentResult Result', '\t// [SG2:test.go-safe] 定位\n\t// 第二行\n\tvar agentResult Result')), '多行批注误报')
    need(base != digest(src.replace('MaxRetries = 3', 'MaxRetries = 2')), '常数变化却没识别')
    need(base != digest(src.replace('//go:build ignore', '//go:build linux')), '构建标签变化却没识别')


@test('51_b8_reject_ordinary_comments_around_marker')
def t51(ctx):
    anchor='\tvar agentResult Result'
    for name,old in [('ordinary','\t// original user note\n\t// [CH01][导读] 定位夹具\n'),
                     ('nearby','\t// [CH01][导读] 定位夹具\n\t// [SG2:safe.keep] 不属于旧块\n'),
                     ('mixed','\t/* [CH01] */ /* other */\n')]:
        f, plan = _insert_fixture(ctx,'guard51'+name,ctx.read(GO_FIX).replace(anchor,old+anchor))
        op = plan['ops'][0]
        plan['ops'] = [dict(file=op['file'],op='remove_block',lang='go',fingerprint=old,
                             reason='隔离反例',expect_sha256=op['expect_sha256'])]
        initial = _raw(f)
        rc, report, raw = _run_plan(ctx,plan,'plan')
        need(rc != 0 and _raw(f)==initial, '误放行：'+name)


@test('52_b8_reject_go_doc_or_import_anchor')
def t52(ctx):
    src=ctx.read(GO_FIX).replace('package fixture','package fixture\n\nimport "fmt"').replace('type Server struct{}','// Server existing doc\ntype Server struct{}')
    for i,line in enumerate(('type Server struct{}','import "fmt"')):
        f, plan = _insert_fixture(ctx,'guard52'+str(i),src)
        op = plan['ops'][0]
        op.pop('scope')
        op['before']=line
        need(_run_plan(ctx,plan,'plan')[0] != 0, '不得将 SG2 并入声明文档或附着于 import：'+line)


@test('53_b8_reject_protected_literal_and_stale_span')
def t53(ctx):
    anchor='\tvar agentResult Result'
    for name,src,old in [('literal','\t_ = `\n\t// [CH01][导读] 定位夹具\n\t`\n','\t// [CH01][导读] 定位夹具\n'),
                         ('partial','\t/*\n\t// [CH01][导读] 定位夹具\n\t*/\n','\t// [CH01][导读] 定位夹具\n'),
                         ('ambiguous','\t// [CH01][导读] 定位夹具\n'*2,'\t// [CH01][导读] 定位夹具\n')]:
        f,plan = _insert_fixture(ctx,'guard53'+name,ctx.read(GO_FIX).replace(anchor,src+anchor))
        op=plan['ops'][0]
        plan['ops']=[dict(file=op['file'],op='remove_block',lang='go',fingerprint=old,reason='隔离反例',expect_sha256=op['expect_sha256'])]
        need(_run_plan(ctx,plan,'plan')[0] != 0, '不能按字面内容移除：'+name)


# ------------------------------------------------- 批注批次的统一入口（guide.py）
def _batch_fixture(ctx, batch, name=None):
    """在沙箱里造一个已预审批次：源码副本 + _work/changes/<batch>/plan.json。"""
    from hashlib import sha256
    rel = 'go/fixture/' + (name or batch) + '.go'
    path = ctx.write(rel, ctx.read(GO_FIX))
    note_id = 'guard.' + batch
    plan = dict(batch=batch, ops=[dict(op='insert_note', file=rel, lang='go', note_id=note_id,
                                       scope={'function': 'Beta'}, before='if len(input.Tools) > 0 {',
                                       lines=['// [SG2:%s] 仅供定位' % note_id],
                                       expect_sha256=sha256(_raw(path)).hexdigest())])
    plan_path = ctx.write('study-guide-2/_work/changes/%s/plan.json' % batch, json.dumps(plan))
    return path, plan, plan_path


@test('54_plan_preview_never_writes_source')
def t54(ctx):
    path, _plan, plan_path = _batch_fixture(ctx, 'preview')
    original = _raw(path)
    rel_plan = 'study-guide-2/_work/changes/preview/plan.json'
    need(ctx.read(rel_plan) and plan_path, '计划必须落在沙箱里')

    rc, obj, raw = ctx.guide('plan', '--plan', rel_plan)
    need_ok(rc, obj, raw, '预演')
    need(_raw(path) == original, '预演改了业务源码')
    need(obj.get('batch') == 'preview' and obj.get('reversible') is True, '缺批次或可逆结论：%r' % obj)
    step = (obj.get('steps') or [{}])[0]
    need(step.get('status') == 'INSERT' and step.get('insert_at_line') and step.get('lines_added') == 1,
         '预演必须报出精确插入点：%r' % step)
    need(step.get('orig_sha256') and step.get('new_sha256') and step.get('syntax'),
         '预演必须给出前后 hash 与语法核验：%r' % step)
    need(obj.get('plan_path') == rel_plan, '报告必须标出所用计划：%r' % obj.get('plan_path'))

    # --out 只接收报告：内容必须与 stdout 一致，且源码仍然未变。
    rc, obj2, raw = ctx.guide('plan', '--plan', rel_plan, '--out', 'study-guide-2/_work/preview.resolved.json')
    need(rc == 0, '报告落盘失败 rc=%s\n%s' % (rc, raw[:400]))
    need(_raw(path) == original, '写报告改了业务源码')
    saved = json.loads(ctx.read('study-guide-2/_work/preview.resolved.json'))
    need(saved.get('steps') == obj.get('steps') and saved.get('batch') == 'preview',
         '--out 内容与 stdout 不一致')

    # 报告不能写进源码目录：--out go/... 必须被拒，且源码仍然未变。
    rc, obj, raw = ctx.guide('plan', '--plan', rel_plan, '--out', 'go/orchestrator/resolved.json')
    need(rc != 0 and obj and obj.get('error') == 'BAD_TARGET', '不得把报告写进源码目录：' + raw[:200])
    need(_raw(path) == original, '失败的 --out 不得改动源码')


@test('55_check_plan_reports_by_exit_code')
def t55(ctx):
    path, plan, _plan_path = _batch_fixture(ctx, 'checkplan')
    original = _raw(path)
    rc, obj, raw = ctx.guide('check-plan', '--plan', 'study-guide-2/_work/changes/checkplan/plan.json')
    need_ok(rc, obj, raw, '计划可核对')
    need(obj.get('checked') is True, 'check-plan 必须标明只核对')
    need(_raw(path) == original, 'check-plan 改了源码')

    # hash 漂移：必须用非 0 退出码报告，且不改文件。
    plan['ops'][0]['expect_sha256'] = '0' * 64
    ctx.write('study-guide-2/_work/changes/checkplan/plan.json', json.dumps(plan))
    rc, obj, raw = ctx.guide('check-plan', '--plan', 'study-guide-2/_work/changes/checkplan/plan.json')
    need(rc != 0 and obj and obj.get('ok') is False, '漂移计划必须失败：' + raw[:200])
    need(any(p.get('error') == 'SHA_MISMATCH' for p in obj.get('problems') or []),
         '应指出 SHA_MISMATCH：%r' % obj.get('problems'))
    need(_raw(path) == original, '失败的计划核对改了源码')


@test('56_apply_rejects_wrong_target_and_batch')
def t56(ctx):
    path, plan, _plan_path = _batch_fixture(ctx, 'wrongtarget')
    original = _raw(path)
    folder = 'study-guide-2/_work/changes/wrongtarget'
    for rel, code in [('study-guide-2/tools/guide.py', 'PATH_ESCAPE'),
                      ('go/fixture/absent.go', 'UNSAFE_SOURCE'),
                      ('go/fixture/wrongtarget.go:stream', 'PATH_ESCAPE')]:
        plan['ops'][0]['file'] = rel
        ctx.write(folder + '/plan.json', json.dumps(plan))
        rc, obj, raw = ctx.guide('apply', '--batch', 'wrongtarget')
        need(rc != 0 and obj and obj.get('error') == 'PLAN_INVALID', '错误目标必须被拒：%s %s' % (rel, raw[:200]))
        need(any(p.get('error') == code for p in obj.get('problems') or []),
             '应报告 %s：%r' % (code, obj.get('problems')))
        need(_raw(path) == original, '被拒的计划改了源码')
        need(not os.path.exists(os.path.join(ctx.root, folder, 'applied.json')), '被拒的计划不得留回执')

    # 计划里的批次 ID 与 --batch 不一致：必须早停，不能按计划里的名字另写一份回执。
    path, plan, _ = _batch_fixture(ctx, 'renamed')
    ctx.write('study-guide-2/_work/changes/otherbatch/plan.json', json.dumps(dict(plan, batch='renamed')))
    rc, obj, raw = ctx.guide('apply', '--batch', 'otherbatch')
    need(rc != 0 and obj and obj.get('error') == 'BAD_BATCH', '批次 ID 不符必须被拒：' + raw[:200])
    need(not os.path.exists(os.path.join(ctx.root, 'study-guide-2/_work/changes/otherbatch/applied.json')),
         '不得按计划里的名字落回执')


@test('57_apply_rejects_hash_drift')
def t57(ctx):
    path, _plan, _ = _batch_fixture(ctx, 'hashdrift')
    # 在真实源码副本上添一行普通注释：字节变了，计划里的前置 hash 就失效。
    ctx.write('go/fixture/hashdrift.go', ctx.read('go/fixture/hashdrift.go').rstrip('\n') + '\n// drift\n')
    before = _raw(path)
    rc, obj, raw = ctx.guide('apply', '--batch', 'hashdrift')
    need(rc != 0 and obj and obj.get('error') == 'PLAN_INVALID', 'hash 漂移必须被拒：' + raw[:200])
    need(any(p.get('error') == 'SHA_MISMATCH' for p in obj.get('problems') or []),
         '应指出 SHA_MISMATCH：%r' % obj.get('problems'))
    need(_raw(path) == before, '漂移时不得写入')
    need('[SG2:guard.hashdrift]' not in ctx.read('go/fixture/hashdrift.go'), '不得插入任何批注')


@test('58_apply_twice_is_noop')
def t58(ctx):
    path, _plan, _ = _batch_fixture(ctx, 'twicex')
    original = _raw(path)
    need_ok(*ctx.guide('apply', '--batch', 'twicex'), '首次应用')
    applied = _raw(path)
    receipt = 'study-guide-2/_work/changes/twicex/applied.json'
    saved = ctx.read(receipt)
    need('[SG2:guard.twicex]' in ctx.read('go/fixture/twicex.go'), '首次应用必须写入批注')

    rc, obj, raw = ctx.guide('apply', '--batch', 'twicex')
    need_ok(rc, obj, raw, '重复应用')
    need(obj.get('status') == 'ALREADY_APPLIED' and obj.get('files') == [],
         '重复应用必须报已应用且不改文件：%r' % {k: obj.get(k) for k in ('status', 'files')})
    need(_raw(path) == applied, '重复应用改了源码')
    need(ctx.read(receipt) == saved, '重复应用覆盖了原回执')
    need(ctx.read('go/fixture/twicex.go').count('[SG2:guard.twicex]') == 1, '批注被插了两次')

    need_ok(*ctx.guide('rollback', '--batch', 'twicex', '--execute'), '逐字节撤销')
    need(_raw(path) == original, '撤销后必须与原文逐字节相同')


@test('59_rollback_dry_run_keeps_bytes')
def t59(ctx):
    path, _plan, _ = _batch_fixture(ctx, 'dryrun')
    original = _raw(path)
    need_ok(*ctx.guide('apply', '--batch', 'dryrun'), '先应用')
    applied = _raw(path)
    receipt = 'study-guide-2/_work/changes/dryrun/applied.json'
    saved = ctx.read(receipt)

    rc, obj, raw = ctx.guide('rollback', '--batch', 'dryrun')
    need_ok(rc, obj, raw, '默认预演')
    need(obj.get('dry_run') is True and obj.get('pending') is False, '默认必须是预演：%r' % obj)
    need((obj.get('steps') or [{}])[0].get('status') == 'ROLLBACK', '预演应报出将撤销的步骤')
    need(_raw(path) == applied and ctx.read(receipt) == saved, '预演写了盘')

    rc, obj, raw = ctx.guide('rollback', '--batch', 'dryrun', '--execute')
    need_ok(rc, obj, raw, '执行撤销')
    need(obj.get('dry_run') is False, '--execute 必须真正执行')
    need(_raw(path) == original, '撤销后必须逐字节还原')


@test('60_check_is_check_html_alias')
def t60(ctx):
    _published(ctx)
    rc1, obj1, raw1 = ctx.guide('check')
    rc2, obj2, raw2 = ctx.guide('check-html')
    need(rc1 == rc2 and obj1 == obj2, 'check 与 check-html 的结果必须完全一致')
    # 坏页面同样要用同一个退出码与同一份报告被拒。
    # --out 用沙箱内的绝对路径：check-html 沿用原有语义（相对当前工作目录），
    # 相对路径会把报告写到真实仓库，测试绝不能这么干。
    page = 'study-guide-2/index.html'
    ctx.write(page, ctx.read(page).replace('href="#main"', 'href="#missing-step"'))
    out_a = os.path.join(ctx.root, 'study-guide-2', '_work', 'check.json')
    out_b = os.path.join(ctx.root, 'study-guide-2', '_work', 'check-html.json')
    rc3, obj3, raw3 = ctx.guide('check', '--out', out_a)
    rc4, obj4, raw4 = ctx.guide('check-html', '--out', out_b)
    need(rc3 == rc4 and rc3 != 0 and obj3 == obj4, '别名在失败路径上也要一致')
    need(_raw(out_a) == _raw(out_b), '--out 报告必须逐字节一致')


@test('61_zed_path_roundtrip')
def t61(ctx):
    """Zed 路径往返：中文/空格/#/%/字面 %20/深层都要原样还原，危险路径必须被拒。

    直接执行产品里的 assets/guide.js：从源文件抽出 encodeZedPath 与 buildZedUrl
    原文交给 node 跑，不复制一份实现，也不重写断言里的逻辑。
    node 缺失时明确记为未测并失败，不能静默算通过。
    """
    import shutil as _sh
    node = _sh.which('node')
    need(node is not None, '本机没有 node，这条路径往返未测（不能算通过）')

    src_path = os.path.join(REAL_ROOT, 'study-guide-2', 'assets', 'guide.js')
    need(os.path.isfile(src_path), '找不到产品脚本 %s' % src_path)
    with open(src_path, encoding='utf-8') as f:
        src = f.read()

    def extract(name):
        i = src.find('function ' + name + '(')
        need(i >= 0, 'guide.js 里找不到 function %s' % name)
        j = src.index('{', i)
        depth, k = 0, j
        while k < len(src):
            ch = src[k]
            if ch == '{':
                depth += 1
            elif ch == '}':
                depth -= 1
                if depth == 0:
                    return src[i:k + 1]
            k += 1
        raise AssertionError('function %s 的花括号没闭合' % name)

    fns = extract('encodeZedPath') + '\n' + extract('buildZedUrl')
    js = fns + '\n' + JS_ROUNDTRIP

    script = os.path.join(ctx.root, 'study-guide-2', '_work', 'zedpath_check.js')
    os.makedirs(os.path.dirname(script), exist_ok=True)
    with open(script, 'w', encoding='utf-8', newline='') as f:
        f.write(js)
    p = subprocess.run([node, script], capture_output=True, text=True,
                       encoding='utf-8', errors='replace', timeout=60)
    need(p.returncode == 0, '路径往返检查失败：\n%s' % (p.stderr or p.stdout)[:1200])


# ---------------------------------------------------------------- 运行器
def run(root, verbose=False, only=None):
    import tempfile

    sandbox = tempfile.mkdtemp(prefix="guide-tests-", dir=os.environ.get("TMPDIR") or None)
    ctx = Ctx(sandbox)
    results = []
    try:
        build_sandbox(sandbox)
        for name, fn in TESTS:
            if only and only not in name:
                continue
            try:
                fn(ctx)
                results.append((name, True, ""))
                print("PASS  %s" % name)
            except AssertionError as e:
                results.append((name, False, str(e)))
                print("FAIL  %s\n      %s" % (name, str(e).replace("\n", "\n      ")))
            except Exception as e:  # 工具自身炸了也要如实报
                results.append((name, False, "%s: %s" % (type(e).__name__, e)))
                print("ERROR %s\n      %s: %s" % (name, type(e).__name__, e))
    finally:
        if not verbose:
            shutil.rmtree(sandbox, ignore_errors=True)
        else:
            print("\n沙箱保留在：%s" % sandbox)

    passed = sum(1 for _, ok, _ in results if ok)
    failed = len(results) - passed
    print("\n%d/%d 通过，%d 失败（沙箱：%s）" % (passed, len(results), failed, sandbox if verbose else "已清理"))
    if failed:
        print("\n失败明细：")
        for name, ok, msg in results:
            if not ok:
                print("  - %s: %s" % (name, msg.splitlines()[0] if msg else ""))
        return 1
    return 0
