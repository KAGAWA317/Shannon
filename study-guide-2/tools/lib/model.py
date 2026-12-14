"""三种语言共用的数据模型：作用域、语句、候选命中。"""

from dataclasses import dataclass, field


@dataclass
class Statement:
    """一条语句（或 Rust 里被词法切分出来的一段语句）。"""

    kind: str                 # declaration/call/condition/assign/return/wait/expr/jump/block/stmt
    node: str                 # 节点类型名，仅用于诊断（Go: IfStmt，Python: If，Rust: keyword）
    start: int                # 字符偏移（含）
    end: int                  # 字符偏移（不含）
    start_line: int
    end_line: int
    wait_tokens: list = field(default_factory=list)  # [(name, offset, line)]
    decl_type: str = ""       # declaration 细分：func/type/const/var/import/class/def/let...
    text: str = ""            # 语句原文（供诊断与展示）


@dataclass
class Scope:
    """一个函数/方法（或模块级伪作用域）。"""

    name: str                 # 显示名，如 ExecuteSimpleTask / Class.method
    package: str              # 包/模块名
    receiver: str             # Go 方法接收者、Rust impl 类型；Python 为空
    start: int
    end: int
    start_line: int
    end_line: int
    statements: list = field(default_factory=list)
    header_line: int = 0      # 声明行（函数签名所在行）
    is_module: bool = False


@dataclass
class FileModel:
    """一个源文件的定位模型。"""

    path: str                 # 仓库相对路径
    lang: str
    package: str
    scopes: list = field(default_factory=list)          # [Scope]
    file_decls: list = field(default_factory=list)      # [Statement]（文件级声明，无作用域时使用）
    comments: object = None                             # RangeSet
    strings: object = None                              # RangeSet
    confidence: str = "ast"                             # ast / lexical
    notes: list = field(default_factory=list)

    def all_scopes(self):
        return list(self.scopes)
