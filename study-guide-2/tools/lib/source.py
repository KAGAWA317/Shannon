"""源文件读取、路径安全、行/列换算。

关键约束（brief 第 2、3 节 + 任务书「工程约束」）：
- 所有路径参数都相对仓库根解析；绝对路径与逃出仓库根的路径一律 PATH_ESCAPE。
- 行号一律 1 基；列号在内部统一换算成「字符偏移」，避免 UTF-8 中文注释
  让字节偏移与字符偏移错位（Go 的 token.Position.Column 与 Python 的
  ast.col_offset 都是字节列）。
"""

import hashlib
import os
import re

from .errors import GuideError, PATH_ESCAPE, FILE_NOT_FOUND

# 仓库根下的「存在性指纹」：任一命中就认为找到了根
_ROOT_MARKERS = (("go", "orchestrator"), (".git",), ("python", "llm-service"))


def find_repo_root(start=None):
    """从给定目录向上找仓库根；找不到就报错，绝不猜。"""
    here = os.path.abspath(start or os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
    cur = here
    for _ in range(12):
        for marker in _ROOT_MARKERS:
            if os.path.exists(os.path.join(cur, *marker)):
                return cur
        parent = os.path.dirname(cur)
        if parent == cur:
            break
        cur = parent
    raise GuideError("REPO_NOT_FOUND", "找不到仓库根（缺少 go/orchestrator 或 .git）", start=here)


def norm_rel(rel):
    """把用户写的相对路径统一成 a/b/c 形式（接受反斜杠与 ./ 前缀）。"""
    if not isinstance(rel, str) or not rel.strip():
        raise GuideError(PATH_ESCAPE, "路径为空", path=rel)
    s = rel.strip().replace("\\", "/")
    if "\x00" in s:
        raise GuideError(PATH_ESCAPE, "路径含 NUL", path=rel)
    # 绝对路径：盘符、UNC、POSIX 根
    if re.match(r"^[A-Za-z]:", s) or s.startswith("/") or s.startswith("//"):
        raise GuideError(PATH_ESCAPE, "拒绝绝对路径，只接受仓库相对路径", path=rel)
    while s.startswith("./"):
        s = s[2:]
    return s


def resolve_rel(root, rel, must_exist=True):
    """把仓库相对路径解析成绝对路径，并确保没有逃出仓库根。

    `../../etc/passwd` 这类会先被逐段归一化：只要中途上溯越过仓库根就拒绝，
    而不是先拼路径再看结果——这样连「存在与否」都不会泄露。
    """
    s = norm_rel(rel)
    depth = 0
    for part in s.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            depth -= 1
            if depth < 0:
                raise GuideError(PATH_ESCAPE, "路径逃出仓库根", path=rel)
        else:
            depth += 1
    abs_path = os.path.normpath(os.path.join(os.path.abspath(root), s))
    root_norm = os.path.normpath(os.path.abspath(root))
    if abs_path != root_norm and not abs_path.startswith(root_norm + os.sep):
        raise GuideError(PATH_ESCAPE, "路径逃出仓库根", path=rel)
    # 软链接也要挡住：真实路径仍须在仓库内
    real = os.path.realpath(abs_path)
    real_root = os.path.realpath(root_norm)
    if real != real_root and not real.startswith(real_root + os.sep):
        raise GuideError(PATH_ESCAPE, "路径经软链接逃出仓库根", path=rel)
    if must_exist and not os.path.exists(abs_path):
        raise GuideError(FILE_NOT_FOUND, "文件不存在", path=rel)
    return abs_path


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(abs_path):
    with open(abs_path, "rb") as f:
        return sha256_bytes(f.read())


def detect_eol(text):
    """返回 lf / crlf / mixed / none。"""
    crlf = text.count("\r\n")
    lf = text.count("\n") - crlf
    if crlf and lf:
        return "mixed"
    if crlf:
        return "crlf"
    if lf:
        return "lf"
    return "none"


def decode_source(raw):
    """解码源文件，返回 (text, encoding, bom)。

    只做无损解码：UTF-8（含 BOM）优先，其次 GB18030（老中文注释），
    最后用 UTF-8 + replace 兜底并如实报告，绝不假装成功。
    """
    bom = raw.startswith(b"\xef\xbb\xbf")
    body = raw[3:] if bom else raw
    for enc in ("utf-8", "gb18030"):
        try:
            return body.decode(enc), enc, bom
        except UnicodeDecodeError:
            continue
    return body.decode("utf-8", errors="replace"), "utf-8-replace", bom


class SourceFile:
    """一个源文件的只读视图：文本、行表、哈希、行尾风格。"""

    def __init__(self, root, rel):
        self.rel = norm_rel(rel)
        self.abs = resolve_rel(root, self.rel)
        if not os.path.isfile(self.abs):
            # 目录、设备、断链软链接都要给出可读错误，而不是让 open() 抛 traceback
            raise GuideError(FILE_NOT_FOUND, "不是普通文件", path=self.rel)
        try:
            with open(self.abs, "rb") as f:
                self.raw = f.read()
        except OSError as e:
            raise GuideError(FILE_NOT_FOUND, "读取失败: %s" % e, path=self.rel)
        self.sha256 = sha256_bytes(self.raw)
        self.text, self.encoding, self.bom = decode_source(self.raw)
        self.eol = detect_eol(self.text)
        self.ends_with_newline = self.text.endswith("\n") if self.text else False
        # 行首偏移表：line_starts[i] 是第 i+1 行的起始字符偏移
        self.line_starts = [0]
        for i, ch in enumerate(self.text):
            if ch == "\n":
                self.line_starts.append(i + 1)
        self.line_count = len(self.line_starts)

    # ---- 位置换算 ----
    def line_of(self, offset):
        """字符偏移 -> 1 基行号。"""
        lo, hi = 0, len(self.line_starts) - 1
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if self.line_starts[mid] <= offset:
                lo = mid
            else:
                hi = mid - 1
        return lo + 1

    def line_text(self, lineno):
        """取第 lineno 行原文（去掉行尾 \\r\\n），越界返回空串。"""
        if lineno < 1 or lineno > self.line_count:
            return ""
        start = self.line_starts[lineno - 1]
        end = self.line_starts[lineno] if lineno < self.line_count else len(self.text)
        return self.text[start:end].rstrip("\r\n")

    def offset_of(self, lineno, byte_col):
        """(1 基行号, 1 基字节列) -> 字符偏移。Go 的 token.Position.Column 用这套。

        Go 的 token.Position.Column 与 Python 的 ast.col_offset 都按 UTF-8 字节计数，
        这里按行把字节前缀解码回字符数。
        """
        if lineno < 1:
            return 0
        if lineno > self.line_count:
            return len(self.text)
        start = self.line_starts[lineno - 1]
        line = self.line_text(lineno)
        bcol = max(0, byte_col - 1)
        if bcol == 0:
            return start
        prefix = line.encode("utf-8")[:bcol]
        return start + len(prefix.decode("utf-8", errors="ignore"))

    def offset_of_ast(self, lineno, col0):
        """(1 基行号, 0 基字节列) -> 字符偏移。Python 的 ast 用这套。

        ast 的 col_offset / end_col_offset 是 0 基的，直接用 offset_of 会整体偏 1，
        导致语句范围与片段错开一格——表现出来就是「明明在语句里却不算命中」。
        """
        return self.offset_of(lineno, (col0 or 0) + 1)

    def slice(self, start, end):
        return self.text[start:end]
