"""Python 语言适配器：ast 定语句边界，tokenize 定注释与字符串区间。

为什么两个都用：
- ast 给出准确的语句层级与行号，但看不到注释；
- tokenize 能准确区分注释/字符串与代码，用来拒绝「只存在于注释或文档字符串里」的片段。
"""

import ast
import io
import tokenize

from .errors import GuideError, PARSE_ERROR
from .match import RangeSet
from .model import FileModel, Scope, Statement

# 阻塞等待：await 关键字，以及 .result()/.get()/.join()/.wait()/.recv() 这类调用
_WAIT_ATTRS = {"result", "get", "join", "wait", "recv"}


def _classify(node):
    """Python 语句 -> 六种类型之一。"""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef,
                         ast.Import, ast.ImportFrom, ast.Global, ast.Nonlocal)):
        return "declaration"
    if isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign, ast.Delete)):
        return "assign"
    if isinstance(node, (ast.Return,)):
        return "return"
    if isinstance(node, (ast.If, ast.While, ast.For, ast.AsyncFor, ast.Match, ast.Try,
                         ast.Assert)):
        return "condition"
    if isinstance(node, (ast.With, ast.AsyncWith)):
        return "call"
    if isinstance(node, ast.Expr):
        if isinstance(node.value, ast.Call):
            return "call"
        if isinstance(node.value, ast.Await):
            return "call"
        return "expr"
    if isinstance(node, ast.Raise):
        return "call"
    return "stmt"


def _decl_type(node):
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return "func"
    if isinstance(node, ast.ClassDef):
        return "class"
    if isinstance(node, (ast.Import, ast.ImportFrom)):
        return "import"
    if isinstance(node, ast.Global):
        return "global"
    return ""


def _sub_bodies(node):
    """列出该复合语句里属于同一作用域的子语句块。"""
    out = []
    for attr in ("body", "orelse", "finalbody"):
        v = getattr(node, attr, None)
        if isinstance(v, list):
            out.append(v)
    for h in getattr(node, "handlers", []) or []:
        out.append(h.body)
    for c in getattr(node, "cases", []) or []:
        out.append(c.body)
    return out


def _wait_tokens(src, node):
    """找出语句里的等待点：await 关键字位置、.result()/.get() 等属性名位置。"""
    res = []
    for n in ast.walk(node):
        if isinstance(n, ast.Await):
            off = src.offset_of_ast(n.lineno, n.col_offset)
            res.append(("await", off, n.lineno))
        elif isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
            if n.func.attr in _WAIT_ATTRS:
                off = src.offset_of_ast(n.func.end_lineno, n.func.end_col_offset) - len(n.func.attr)
                res.append((n.func.attr, off, n.func.end_lineno))
    res.sort(key=lambda x: x[1])
    return res


def build_model(src):
    try:
        tree = ast.parse(src.text, filename=src.rel)
    except SyntaxError as e:
        raise GuideError(PARSE_ERROR, "Python 语法错误: %s" % e, path=src.rel, line=e.lineno)

    model = FileModel(path=src.rel, lang="py", package=_module_name(src.rel), confidence="ast")

    # ---- 注释与字符串区间（tokenize 的列号是字符列，不是字节列）----
    comments, strings = [], []
    try:
        text_for_tok = src.text if src.text.endswith("\n") else src.text + "\n"
        for tok in tokenize.generate_tokens(io.StringIO(text_for_tok).readline):
            if tok.type == tokenize.COMMENT:
                s = src.line_starts[tok.start[0] - 1] + tok.start[1]
                e = src.line_starts[tok.end[0] - 1] + tok.end[1]
                comments.append((s, e))
            elif tok.type == tokenize.STRING:
                s = src.line_starts[tok.start[0] - 1] + tok.start[1]
                e = src.line_starts[tok.end[0] - 1] + tok.end[1]
                strings.append((s, e))
            elif tok.type == getattr(tokenize, "FSTRING_START", -1):
                # f-string 在 3.12+ 被拆成多段；整体当字符串，但允许片段从引号处开始
                pass
    except (tokenize.TokenError, IndentationError):
        pass
    model.comments = RangeSet(comments)
    model.strings = RangeSet(strings)

    module = Scope(name="<module>", package=model.package, receiver="",
                   start=0, end=len(src.text), start_line=1, end_line=src.line_count,
                   header_line=1, is_module=True)
    model.scopes.append(module)

    _collect(src, model, module, tree.body, prefix="")
    return model


def _module_name(rel):
    """用文件路径推断模块名，仅作展示（package 字段）。

    `python/llm-service/llm_service/api/agent.py` -> `llm_service.api.agent`：
    服务目录 `llm-service` 含短横线，不是合法 Python 包名，直接丢掉。
    """
    p = rel.replace("\\", "/")
    if p.endswith(".py"):
        p = p[:-3]
    parts = [x for x in p.split("/") if x]
    if parts and parts[0] == "python":
        parts = parts[1:]
    while parts and not parts[0].isidentifier():
        parts = parts[1:]
    return ".".join(parts) if parts else ""


def _collect(src, model, scope, body, prefix):
    for node in body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            _emit(src, scope, node, prefix)
            child = Scope(
                name=prefix + node.name, package=model.package, receiver="",
                start=src.offset_of_ast(node.lineno, node.col_offset),
                end=src.offset_of_ast(node.end_lineno, node.end_col_offset),
                start_line=node.lineno, end_line=node.end_lineno, header_line=node.lineno,
            )
            model.scopes.append(child)
            # 函数声明本身也可定位（kind=declaration），范围是整个 def 块
            child.statements.append(Statement(
                kind="declaration", node=type(node).__name__,
                start=src.offset_of_ast(node.lineno, node.col_offset),
                end=src.offset_of_ast(node.end_lineno, node.end_col_offset),
                start_line=node.lineno, end_line=node.end_lineno, decl_type="func",
                text=src.slice(src.offset_of_ast(node.lineno, node.col_offset),
                               src.offset_of_ast(node.end_lineno, node.end_col_offset)),
            ))
            _collect(src, model, child, node.body, prefix=prefix + node.name + ".")
            continue
        if isinstance(node, ast.ClassDef):
            _emit(src, scope, node, prefix)
            # 类体里的非方法语句归到外层作用域；方法自己会建作用域
            _collect(src, model, scope, node.body, prefix=prefix + node.name + ".")
            continue
        _emit(src, scope, node, prefix)
        for sub in _sub_bodies(node):
            _collect(src, model, scope, sub, prefix)


def _emit(src, scope, node, prefix):
    start = src.offset_of_ast(node.lineno, node.col_offset)
    end = src.offset_of_ast(node.end_lineno, node.end_col_offset)
    scope.statements.append(Statement(
        kind=_classify(node), node=type(node).__name__,
        start=start, end=end, start_line=node.lineno, end_line=node.end_lineno,
        wait_tokens=_wait_tokens(src, node), decl_type=_decl_type(node),
        text=src.slice(start, end),
    ))
