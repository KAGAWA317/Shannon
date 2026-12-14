"""在宿主临时目录核验教学变更。只解析，不加载业务模块。"""
import ast
import io
import os
import re
import tempfile
import tokenize
from pathlib import Path


def _go(raw):
    from .lang_go import goast_json
    with tempfile.TemporaryDirectory(prefix='sg2-syntax-',dir=os.environ.get('TMPDIR') or None) as d:
        path = Path(d)/'source.go'
        path.write_bytes(raw)
        info = goast_json(str(path))
    statements = {(n['sl'], n['sc']-1) for f in info['funcs'] for n in f['stmts'] or []}
    # 声明前的整行注释会进入 Go 文档；不要将 GenDecl、Spec 或 import 当作语句。
    comments = {(item['sl'],item['sc']-1) for item in info['comments']}
    return statements, comments, info.get('syntax_sha256'), 'go/parser'


def _py(raw):
    tree = ast.parse(raw, type_comments=True)
    compile(tree, '<sg2>', 'exec', dont_inherit=True)
    statements = {(x.lineno,x.col_offset) for x in ast.walk(tree) if isinstance(x,ast.stmt) and
                  not isinstance(x,(ast.FunctionDef,ast.AsyncFunctionDef,ast.ClassDef))}
    comments = {t.start for t in tokenize.tokenize(io.BytesIO(raw).readline) if t.type == tokenize.COMMENT}
    # type: ignore 的行号随前方注释自然移动，只比标签。
    for item in tree.type_ignores:
        item.lineno = 0
    return statements, comments, ast.dump(tree, include_attributes=False), 'ast + tokenize + compile'


def _rust(raw):
    from tree_sitter import Language, Parser
    import tree_sitter_rust
    parser = Parser(Language(tree_sitter_rust.language()))
    root = parser.parse(raw).root_node
    if root.has_error:
        raise ValueError('Rust 语法树有错误')
    comments, statements, signature = set(), set(), []
    stack = [root]
    while stack:
        node = stack.pop()
        pos = node.start_point.row+1, node.start_point.column
        if node.type in ('line_comment','block_comment'):
            comments.add(pos)
            if node.text.startswith((b'///', b'//!', b'/**', b'/*!')):
                signature.append(node.text)
            continue
        if node.parent and node.parent.type=='block' and node.is_named and node.type in (
                'let_declaration','expression_statement','if_expression','match_expression',
                'call_expression','return_expression','loop_expression','for_expression'):
            statements.add(pos)
        signature.append((node.type, node.text if not node.child_count else None))
        stack.extend(reversed(node.children))
    return statements, comments, signature, 'tree-sitter-rust'


def verify_edit(path, original, candidate, start, count, insert):
    suffix=Path(path).suffix
    if (re.search(rb'(?m)^\s*//(?:go:embed|line\b)|\b(?:include_str|include_bytes|line)!\s*\(', original)
            or (suffix=='.py' and re.search(rb'\b(?:__file__|inspect\.getsource|f_lineno)\b', original))):
        raise ValueError('存在源码自读、嵌入或行号依赖，须另行核查')
    parse = {'.go': _go, '.py': _py, '.rs': _rust}[suffix]
    statements, comments, before, engine = parse(original)
    _, new_comments, after, _ = parse(candidate)
    lines = original.split(b'\n')
    col = len(lines[start])-len(lines[start].lstrip(b' \t'))
    if insert:
        if (start+1,col) not in statements:
            raise ValueError('必须贴在独立语句起点，避开声明、字符串和续行')
        if any((i+1,col) not in new_comments for i in range(start,start+count)):
            raise ValueError('新增内容未全部解析为独立注释')
        previous = lines[start-1].strip() if start else b''
        if previous.startswith((b'//go:',b'//line',b'///',b'//!',b'#[',b'#![',b'@',b'# type:',b'# fmt:',b'# noqa')):
            raise ValueError('相邻的指令或属性需要保留绑定')
    else:
        # 文本看似独立注释，不等于解析器认定它是独立注释。
        if (start+1, col) not in comments:
            raise ValueError('删除起点不是独立注释')
        # 跨行注释的中间行不是注释起点；此处只允许一段完整块。
        # 这里不要求每行都是注释起点——块注释只有首行有起点，逐行查会误杀。
        body = [lines[i].strip() for i in range(start, start + count)]
        line_mark = (b'//' if suffix in ('.go', '.rs') else b'#')
        in_block = False
        for offset, ln in enumerate(body):
            if not in_block and (start+offset+1,len(lines[start+offset])-len(lines[start+offset].lstrip(b' \t'))) not in comments:
                raise ValueError('不能混入非注释或注释内部的内容')
            if in_block:
                if b'*/' in ln:
                    in_block = False
                continue
            if not ln:
                continue
            if ln.startswith(line_mark) or (suffix != '.py' and ln.startswith(b'/*')):
                if suffix != '.py' and ln.startswith(b'/*') and b'*/' not in ln:
                    in_block = True
                continue
            raise ValueError('删除范围含非注释行')
        if in_block:
            raise ValueError('不能只移除一部分多行注释')
    if before != after:
        raise ValueError('语法、文档或指令发生变化')
    return engine
