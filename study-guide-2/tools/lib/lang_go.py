"""Go 语言适配器：调用 tools/goast（go/parser）拿到 AST 结构，再转成统一模型。

为什么不用正则或纯文本扫描：Go 的 `if x := f(); x != nil`、`switch` 的 case 子句、
闭包里的语句，只有 AST 能准确给出「哪条语句、从哪行到哪行」。
goast 只输出结构（行/列 + 节点类型），片段匹配与 kind 判定仍在 Python 侧，
保证三种语言共用同一套匹配规则。
"""

import json
import os
import subprocess
import sys

from .errors import GuideError, PARSE_ERROR, UNSUPPORTED
from .model import FileModel, Scope, Statement
from .match import RangeSet

_HERE = os.path.dirname(os.path.abspath(__file__))
_TOOLS = os.path.dirname(_HERE)
_GOAST_DIR = os.path.join(_TOOLS, "goast")
_BIN_DIR = os.path.join(os.path.dirname(_TOOLS), "_work", "bin")

_EXE = "goast.exe" if os.name == "nt" else "goast"
_BIN = os.path.join(_BIN_DIR, _EXE)

_env_cache = {}


def _go_env():
    """固定成离线、单模块、无 VCS 戳的构建环境。"""
    env = dict(os.environ)
    env.update({
        "GO111MODULE": "on",
        "GOWORK": "off",
        "GOPROXY": "off",       # 明确禁止联网取模块
        "GOFLAGS": "",          # 清掉外部 GOFLAGS，避免 -mod=mod 触发下载
        "CGO_ENABLED": "0",
    })
    return env


def _helper_cmd():
    """优先用预编译产物；没有就编译；编译失败退到 go run。"""
    if _env_cache.get("cmd"):
        return _env_cache["cmd"]
    main_go = os.path.join(_GOAST_DIR, "main.go")
    if os.path.exists(_BIN) and os.path.exists(main_go) and os.path.getmtime(_BIN) >= os.path.getmtime(main_go):
        _env_cache["cmd"] = [_BIN]
        return _env_cache["cmd"]
    if not os.path.exists(main_go):
        raise GuideError(UNSUPPORTED, "缺少 tools/goast/main.go", path=main_go)
    os.makedirs(_BIN_DIR, exist_ok=True)
    build = subprocess.run(
        ["go", "build", "-buildvcs=false", "-o", _BIN, "."],
        cwd=_GOAST_DIR, env=_go_env(), capture_output=True, text=True,
    )
    if build.returncode == 0 and os.path.exists(_BIN):
        _env_cache["cmd"] = [_BIN]
        return _env_cache["cmd"]
    # 退路：go run（同样只读、离线）
    _env_cache["cmd"] = ["go", "run", "-buildvcs=false", "."]
    _env_cache["build_error"] = (build.stderr or "").strip()[:800]
    return _env_cache["cmd"]


def goast_json(abs_path):
    """跑 goast，返回解析后的 JSON。"""
    cmd = _helper_cmd() + ["--path", abs_path.replace("\\", "/")]
    cwd = _GOAST_DIR if cmd[0] == "go" else None
    proc = subprocess.run(cmd, cwd=cwd, env=_go_env(), capture_output=True, text=True, encoding="utf-8")
    out = (proc.stdout or "").strip()
    if not out:
        raise GuideError(PARSE_ERROR, "goast 无输出", stderr=(proc.stderr or "")[:800])
    try:
        data = json.loads(out)
    except json.JSONDecodeError as e:
        raise GuideError(PARSE_ERROR, "goast 输出不是 JSON: %s" % e, stdout=out[:400])
    if not data.get("ok"):
        raise GuideError(PARSE_ERROR, data.get("error") or "goast 解析失败", path=abs_path)
    return data


def _line_indent_offset(src, lineno):
    """返回某行第一个非空白字符的字符偏移（用于把 `func` 关键字当作声明起点）。"""
    text = src.line_text(lineno)
    stripped = len(text) - len(text.lstrip())
    return src.line_starts[lineno - 1] + stripped


def build_model(src):
    """src: SourceFile。返回 FileModel（Go）。"""
    data = goast_json(src.abs)
    model = FileModel(path=src.rel, lang="go", package=data.get("package") or "", confidence="ast")

    comments = []
    for c in data.get("comments") or []:
        comments.append((src.offset_of(c["sl"], c["sc"]), src.offset_of(c["el"], c["ec"])))
    model.comments = RangeSet(comments)
    # 字符串/字符字面量单独登记：raw string 里可以藏一句「看起来像代码」的文字，
    # 不排除就会把字符串内容当成可定位语句。
    strings = []
    for s in data.get("strings") or []:
        strings.append((src.offset_of(s["sl"], s["sc"]), src.offset_of(s["el"], s["ec"])))
    model.strings = RangeSet(strings)

    for fn in data.get("funcs") or []:
        start = src.offset_of(fn["sl"], fn["sc"])
        end = src.offset_of(fn["el"], fn["ec"])
        sc = Scope(
            name=fn["name"], package=model.package, receiver=fn.get("receiver") or "",
            start=start, end=end, start_line=fn["sl"], end_line=fn["el"],
            header_line=fn["line"], is_module=False,
        )
        # 函数声明本身也是一条可定位语句（kind=declaration, decl_type=func）。
        # 范围覆盖整个函数体，因此体内片段会同时命中它和具体语句——由「取最内层」消解。
        decl_start = _line_indent_offset(src, fn["line"])
        decl_end = src.offset_of(fn["el"], fn["ec"]) + 1
        sc.statements.append(Statement(
            kind="declaration", node="FuncDecl", start=decl_start, end=decl_end,
            start_line=fn["line"], end_line=fn["el"], decl_type="func",
            text=src.slice(decl_start, decl_end),
        ))
        for s in fn.get("stmts") or []:
            st_start = src.offset_of(s["sl"], s["sc"])
            st_end = src.offset_of(s["el"], s["ec"])
            waits = []
            for w in s.get("wait") or []:
                woff = src.offset_of(w["line"], w["col"])
                waits.append((w["name"], woff, w["line"]))
            sc.statements.append(Statement(
                kind=s["kind"], node=s["node"], start=st_start, end=st_end,
                start_line=s["sl"], end_line=s["el"], wait_tokens=waits,
                text=src.slice(st_start, st_end),
            ))
        model.scopes.append(sc)

    for d in data.get("decls") or []:
        st_start = src.offset_of(d["sl"], d["sc"])
        st_end = src.offset_of(d["el"], d["ec"])
        model.file_decls.append(Statement(
            kind="declaration", node="GenDecl" if d.get("role") == "decl" else "Spec",
            start=st_start, end=st_end, start_line=d["sl"], end_line=d["el"],
            decl_type=d.get("decl_type") or "", text=src.slice(st_start, st_end),
        ))
    return model
