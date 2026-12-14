"""统一错误类型。

所有子命令失败时都抛 GuideError，由 guide.py 统一转成
{"ok": false, "error": "<CODE>", ...} 并返回非 0 退出码。
"""

# locate 的契约错误码（brief 第 8 节要求的 6 个）
ZERO_MATCH = "ZERO_MATCH"
AMBIGUOUS = "AMBIGUOUS"
SCOPE_NOT_FOUND = "SCOPE_NOT_FOUND"
KIND_MISMATCH = "KIND_MISMATCH"
SNIPPET_CHANGED = "SNIPPET_CHANGED"
PATH_ESCAPE = "PATH_ESCAPE"

# 其余命令用到的补充错误码（locate 也可能用到 FILE_NOT_FOUND / PARSE_ERROR）
FILE_NOT_FOUND = "FILE_NOT_FOUND"
PARSE_ERROR = "PARSE_ERROR"
BAD_TARGET = "BAD_TARGET"
NOTE_NOT_FOUND = "NOTE_NOT_FOUND"
NOTE_DUPLICATE = "NOTE_DUPLICATE"
DUPLICATE_TARGET = "DUPLICATE_TARGET"
HTML_INVALID = "HTML_INVALID"
BASELINE_EXISTS = "BASELINE_EXISTS"
UNSUPPORTED = "UNSUPPORTED"

# 六种可定位的语句类型。wait 不是语句本身，而是「语句内含阻塞调用」，
# 定位到 .Get/.Recv/.Wait/.await 这类 token 所在行。
KINDS = ("declaration", "call", "condition", "assign", "return", "wait")


class GuideError(Exception):
    """带错误码与结构化上下文的异常。"""

    def __init__(self, code, message, **extra):
        super().__init__(message)
        self.code = code
        self.message = message
        self.extra = extra

    def to_dict(self):
        d = {"ok": False, "error": self.code, "message": self.message}
        d.update(self.extra)
        return d
