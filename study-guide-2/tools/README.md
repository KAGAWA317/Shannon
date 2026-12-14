# study-guide-2 定位与校验工具（`tools/guide.py`）

这套工具解决两件事：

1. **定位**：把「文件 + 所属函数 + 语句类型 + 原文片段」解析成**唯一一行**。给不出唯一结果就报错，
   绝不按「第 N 次出现」「最近一行」「函数第一行」兜底。
2. **校验**：源码批注锚点（`[SG2:...]`）是否唯一、双跳转目标是否撞车、成品 HTML 是否离线可用。

工具只读源码，不写任何业务文件。唯一的写入是：`_work/bin/` 下的 Go 辅助程序、`--out` 指定的输出文件。

---

## 1. 环境与前置

| 项 | 要求 | 说明 |
|---|---|---|
| Python | 3.10+（实测 3.14.9） | 只用标准库；用到 `ast.Match`，故最低 3.10 |
| Go | 1.21+（实测 1.27.4） | 只有 Go 定位需要；首次运行会把 `tools/goast` 编译成 `_work/bin/goast.exe` |
| Rust | **不需要** | 没有工具链，Rust 走词法扫描，结果标 `confidence: "lexical"` |

首次运行 `locate` 一个 Go 目标时会自动 `go build`，约 1 秒；之后直接复用 `_work/bin/goast.exe`。
构建环境被固定为离线（`GOPROXY=off`、`GOWORK=off`、`-buildvcs=false`），不需要联网。

所有命令都在**仓库根**下执行，所有路径参数都是**仓库相对路径**。绝对路径与 `../../` 越界一律
`PATH_ESCAPE`。

---

## 2. 目录结构

```
study-guide-2/tools/
├── guide.py              入口（argparse 子命令）
├── goast/
│   ├── main.go           用 go/parser 导出 AST 结构（stdlib only）
│   └── go.mod            模块名 guide/goast，无依赖
├── lib/
│   ├── errors.py         错误码与 GuideError
│   ├── source.py         路径安全、编码/行尾、行号<->字符偏移
│   ├── match.py          空白归一化、偏移回溯、词边界、注释/字符串排除
│   ├── model.py          Scope / Statement / FileModel
│   ├── lang_go.py        调 goast，转统一模型
│   ├── lang_py.py        ast + tokenize
│   ├── lang_rust.py      自实现词法器 + 花括号作用域
│   ├── locate.py         定位核心（作用域、最内层、类型判定）
│   ├── note.py           check-note
│   ├── inventory.py      inventory
│   ├── targets.py        verify-targets
│   └── htmlcheck.py      check-html
└── tests/
    ├── run_tests.py      23 个隔离回归用例
    └── fixtures/         定位夹具（真实语句的安全摘录，不参与编译）
```

---

## 3. 命令速查

```bash
# 定位单个 target（JSON 文件）
python study-guide-2/tools/guide.py locate --target /tmp/t1.json

# 定位（从 stdin 读，适合脚本管道）
python study-guide-2/tools/guide.py locate --target - < /tmp/t1.json

# 批量定位 + 撞车检测
python study-guide-2/tools/guide.py verify-targets --targets /tmp/targets.json

# 校验批注锚点
python study-guide-2/tools/guide.py check-note \
  --path go/orchestrator/internal/activities/simple_task.go \
  --note-id simple.choose-forced-tools

# 盘点（只打 stdout，不落盘）
python study-guide-2/tools/guide.py inventory

# 首次建立基线（已存在会被拒绝，除非 --force）
python study-guide-2/tools/guide.py inventory --out study-guide-2/_work/inventory.baseline.json

# 检查成品 HTML
python study-guide-2/tools/guide.py check-html
python study-guide-2/tools/guide.py check-html --dir study-guide-2/05-workflows

# 跑回归用例
python study-guide-2/tools/guide.py test
```

退出码：`0` 成功；`1` 业务失败（JSON 里 `ok: false`）；`2` 用法错误。

---

## 4. `locate`

### 4.1 target 规格

```json
{
  "target_id": "simple.choose-forced-tools",
  "path": "go/orchestrator/internal/activities/simple_task.go",
  "lang": "go",
  "kind": "condition",
  "scope": {"package": "activities", "function": "ExecuteSimpleTask"},
  "snippet": "len(agentInput.ToolParameters) > 0 && len(agentInput.SuggestedTools) > 0",
  "parent_condition": null
}
```

| 字段 | 必填 | 说明 |
|---|---|---|
| `target_id` | 建议 | 只用于回显，不参与定位 |
| `path` | 是 | 仓库相对路径；拒绝绝对路径与越界 |
| `lang` | 否 | `go`/`py`/`rust`，缺省按扩展名推断 |
| `kind` | 是 | `declaration` / `call` / `condition` / `assign` / `return` / `wait` |
| `scope.package` | 否 | Go 包名、Python 模块名（可只写末段）、Rust crate 名 |
| `scope.function` | 否 | 函数名；Python 可写 `Class.method`。**省略即全文件范围**（strict 下需 `allow_file_scope: true`） |
| `scope.receiver` | 否 | Go 方法接收者 / Rust `impl` 类型，`*Server` 与 `Server` 等价 |
| `snippet` | 是 | 原文片段，只做空白归一化，大小写与标点必须一致 |
| `decl_type` | 否 | 进一步限定 `declaration`：`func`/`type`/`const`/`var`/`struct`… |
| `file_sha256` | 否 | 计划里记的快照；不一致直接 `SNIPPET_CHANGED` |
| `parent_condition` | 否 | 仅作记录，**不参与判定**。要限定父级条件，请把父条件写进 `snippet` 本身 |

`kind` 的语义：

- `declaration`：函数/方法/类型/变量/常量/import/struct/enum/impl/trait 等声明。
  函数声明本身也算，所以可以定位函数签名行。
- `call`：调用语句（Go 的 `go`/`defer`、Python 的 `with`、Rust 的裸调用都算）。
- `condition`：`if`/`for`/`switch`/`case`/`select`、Python 的 `if/while/for/try/match`、Rust 的 `if/match/while/for/loop`。
- `assign`：`=`/`:=`/复合赋值/自增自减、Python 的赋值与 `del`、Rust 的 `let`。
- `return`：返回语句。
- `wait`：**不是语句类型**，而是「这条语句里含阻塞点」。定位到 `.Get`/`.Recv`/`.Wait`/`<-`/`.await`/
  `.result()` 这些 token 所在行，而不是多行调用的首行。

### 4.2 成功输出

```bash
python study-guide-2/tools/guide.py locate --target /tmp/t1.json
```

```json
{
  "ok": true,
  "target_id": "simple.choose-forced-tools",
  "path": "go/orchestrator/internal/activities/simple_task.go",
  "line": 100,
  "end_line": 100,
  "col": 5,
  "scope": "ExecuteSimpleTask",
  "package": "activities",
  "kind": "condition",
  "decl_type": null,
  "matched_text": "len(agentInput.ToolParameters) > 0 && len(agentInput.SuggestedTools) > 0",
  "line_text": "\tif len(agentInput.ToolParameters) > 0 && len(agentInput.SuggestedTools) > 0 {",
  "statement": {
    "kind": "condition",
    "node": "IfStmt",
    "start_line": 100,
    "end_line": 104,
    "text": "if len(agentInput.ToolParameters) > 0 && len(agentInput.SuggestedTools) > 0 { … }"
  },
  "file_sha256": "e7b05ce857fdd588ccdf8aa86295c6f235d61774a93ca8c3c8b30e550ae7362c",
  "candidates": 1,
  "candidates_total": 2,
  "confidence": "ast",
  "match_mode": "strict"
}
```

字段含义：

- `line`/`end_line`/`col`：**最终行号由本次文件内容重算**，不接受外部传入的行号。
- `statement`：片段所在的那条语句（`start_line` 是语句首行）。`line` 是片段自身的位置，
  两者在多行语句里会不同——这正是 `wait` 要区分的东西。
- `candidates`：过滤后剩下的候选数，成功时恒为 1。`candidates_total`：过滤前的命中数。
  两者不等时会出现 `disambiguated_by: "kind"`，说明「片段本身多处出现，靠语句类型唯一确定」。
- `confidence`：`ast`（Go/Python）或 `lexical`（Rust）。
- `match_mode`：`strict`（折叠连续空白）或 `loose`（删除全部空白，附 `MATCH_MODE_LOOSE` 警告）。

`wait` 成功时会多一个 `wait_token`：

```json
"wait_token": {"name": "Get", "line": 122, "col": 7, "resolved_from": "statement"}
```

`resolved_from: "snippet"` 表示等待点就在片段里；`"statement"` 表示片段只写了调用头，
但整条语句只有一个等待点，于是定位到它（并如实标出来）。

### 4.3 失败输出

```json
{
  "ok": false,
  "error": "AMBIGUOUS",
  "message": "作用域内有 2 处同类型命中，无法唯一定位",
  "target_id": "err.ambiguous",
  "path": "go/orchestrator/internal/activities/simple_task.go",
  "candidates": [
    {"line": 108, "end_line": 108, "kind": "return", "node": "ReturnStmt",
     "decl_type": "", "text": "return ExecuteSimpleTaskResult{", "statement_start_line": 108},
    {"line": 118, "end_line": 118, "kind": "return", "node": "ReturnStmt",
     "decl_type": "", "text": "return ExecuteSimpleTaskResult{", "statement_start_line": 118}
  ]
}
```

| 错误码 | 触发条件 |
|---|---|
| `ZERO_MATCH` | 作用域内找不到片段（`rejected` 会说明是注释、字符串、还是不在任何语句里） |
| `AMBIGUOUS` | 同类型候选多于 1 个；`candidates` 列出每个候选的行号与文本 |
| `SCOPE_NOT_FOUND` | 包名不符、函数不在该文件、receiver 不符；会回显 `available` 函数名 |
| `KIND_MISMATCH` | 片段命中的语句类型与 `kind`/`decl_type` 不符；`candidates` 列出实际类型 |
| `SNIPPET_CHANGED` | target 带 `file_sha256` 且与当前文件不一致 |
| `PATH_ESCAPE` | 绝对路径、`../` 越界、软链接越界 |
| `FILE_NOT_FOUND` | 文件不存在（额外码，不与 `ZERO_MATCH` 混用） |
| `PARSE_ERROR` | 语法错误导致无法建模型 |
| `BAD_TARGET` | target 字段缺失或形状不对 |

### 4.4 判定顺序

1. 路径安全 → `PATH_ESCAPE`
2. 文件存在 → `FILE_NOT_FOUND`
3. 快照哈希 → `SNIPPET_CHANGED`
4. 解析 → `PARSE_ERROR`
5. 作用域 → `SCOPE_NOT_FOUND`
6. 片段出现 0 次 → `ZERO_MATCH`
7. 排除注释/字符串里的命中
8. 取**最内层**语句（`if` 的文本包含它体内的语句，不能因此判成歧义）
9. 类型过滤 → 空集则 `KIND_MISMATCH`
10. 仍多于 1 个 → `AMBIGUOUS`

第 8 步在第 9 步之前是刻意的：先取最内层，才不会出现「把赋值说成 `declaration`，
结果悄悄跳到函数头」——那种情况会老老实实报 `KIND_MISMATCH`，`candidates[0].kind` 写着 `assign`。

### 4.5 三种语言的差异

| | 结构来源 | 注释 | 字符串 | 置信度 |
|---|---|---|---|---|
| Go | `go/parser`（`tools/goast`） | `ast.File.Comments` | `BasicLit` | `ast` |
| Python | `ast` | `tokenize.COMMENT` | `tokenize.STRING` | `ast` |
| Rust | 自实现词法器 | `//`、嵌套 `/* */` | `"…"`、`r#"…"#`、`b"…"`、`c"…"` | `lexical` |

Rust 没有工具链，词法器必须自己处理三件容易出错的事：可嵌套块注释、原始字符串、以及
`'a` 生命周期与 `'a'` 字符字面量的区别（把 `&'a str` 当字符字面量会吞掉后面一大段代码）。
即使处理正确，结果也只是**结构形状**，不证明能编译——所以永远标 `confidence: "lexical"`。

---

## 5. `check-note`

找首行形如 `^\s*(//|#)\s*\[SG2:<note_id>\]` 的行，要求**全文件唯一**。

```bash
python study-guide-2/tools/guide.py check-note \
  --path go/orchestrator/internal/activities/simple_task.go \
  --note-id simple.choose-forced-tools
```

成功：

```json
{
  "ok": true,
  "path": "study-guide-2/tools/tests/fixtures/go/fixture/notes.go",
  "note_id": "fixture.alpha",
  "line": 7,
  "text": "// [SG2:fixture.alpha] 夹具批注：这一行是唯一锚点，用来验证 check-note 能定位首行全文。",
  "indent": "",
  "comment": "//",
  "body": "夹具批注：这一行是唯一锚点，用来验证 check-note 能定位首行全文。",
  "occurrences": 1,
  "file_sha256": "682254479176b4daf87bd29d58bc449e1f54600445ca4e3f5cb987ed3bd57624",
  "file_lines": 12,
  "encoding": "utf-8",
  "eol": "lf"
}
```

失败：`NOTE_NOT_FOUND`（0 处）或 `NOTE_DUPLICATE`（多处，`lines` 列出全部位置）。

`warnings` 会提示：注释符与扩展名不符（`.go` 用了 `#`）、`note_id` 含非法字符、
首行没有解释文字。

也支持一次查多个：

```bash
python study-guide-2/tools/guide.py check-note --note notes.json
# notes.json: [{"path": "...", "note_id": "..."}, ...]
```

---

## 6. `inventory`

只读盘点 `go/ python/ rust/`，输出到 stdout；`--out` 才落盘。

```bash
python study-guide-2/tools/guide.py inventory | python -c "import json,sys; print(json.load(sys.stdin)['counts'])"
```

```json
{"files_scanned": 420, "by_ext": {"go": 244, "py": 135, "rs": 41},
 "files_with_sg2": 0, "sg2_total": 0,
 "files_with_legacy_markers": 130, "legacy_total": 1051,
 "bom_files": 0, "files_without_final_newline": 1}
```

内容：

- `sg2.ids`：全部 `[SG2:...]` → `{note_id, path, line, text}`；`sg2.duplicate_ids` 单独列出重复。
- `legacy.marker_totals`：七种历史标记各自出现多少次。
- `legacy.files[]`：每个含标记的文件 → 标记行号 + `blocks[]` 块边界候选
  （`start_line`/`end_line`/`line_count`/`marker_lines`/`comment_only`/`standalone_marker`）。
- `files[]`：候选文件的 `sha256`、`bytes`、`lines`、`encoding`、`bom`、`eol`、`ends_with_newline`。

**块边界只是候选**。`comment_only` 用语言感知的判定（Rust 的 `#[derive]` 不是注释，
块注释内部的行是注释），但删不删要人结合完整上下文与 `git blame` 判断——工具不做删除判定。

**基线保护**：`_work/inventory.baseline.json` 已存在时，`--out` 指向它会被拒绝（`BASELINE_EXISTS`），
必须显式 `--force`。不带 `--out` 时只打 stdout，并在 stderr 提示基线已存在。

输出不含时间戳与绝对路径，条目按路径排序——**两次运行的 JSON 逐字节相同**。

---

## 7. `verify-targets`

```bash
python study-guide-2/tools/guide.py verify-targets --targets targets.json --notes notes.json
```

```json
{
  "ok": true,
  "summary": {"total": 5, "success": 5, "failed": 0, "untested": 0,
              "skipped": 0, "notes_total": 0, "notes_failed": 0, "duplicates": 0},
  "errors_by_code": {},
  "results": [ … 每个 target 的 locate 结果 … ],
  "notes": [],
  "duplicates": [],
  "diagnostics": []
}
```

- `untested` = 标了 `"skip": true` 的 target + 没有 `target_id` 配对的 note。
- 撞车检测报 `DUPLICATE_TARGET`，三种情形：
  1. 两个 code 目标解析到同一 `(path, line)`；
  2. note 与 code 目标同一行；
  3. note 在函数声明**上一行**、code 目标就是该声明行——读者点完批注再点「直达代码」，
     还是同一个函数头，中间没有可读语句。这是 brief 第 8 节明确禁止的形态。

---

## 8. `check-html`

```bash
python study-guide-2/tools/guide.py check-html
python study-guide-2/tools/guide.py check-html --dir study-guide-2/05-workflows
```

检查项与错误码：

| 码 | 含义 |
|---|---|
| `DATA_INCOMPLETE` | 元素带了 `data-path/line/kind/target` 中任意一个，但没四个齐全 |
| `LINE_MISMATCH` | 展示文本里的 `path:line` 与 `data-line` 不一致 |
| `ROOT_PREFIX_WRONG` | `data-root` 不等于「本页目录 → 仓库根」的实际相对路径 |
| `BROKEN_LINK` | 相对链接指向的文件不存在 |
| `HARDCODED_ABS_PATH` | 出现 `D:/`、`C:/`、`file:` |
| `REMOTE_RESOURCE` | `http(s)://`、`//cdn` 出现在 `href/src/srcset/url()` |
| `ABSOLUTE_WEB_PATH` | 以 `/` 开头的链接（`file:` 下会指到盘符根） |
| `UNREACHABLE_PAGES` | 从 `index.html` 走不到的页面（警告） |
| `NO_PAGES` / `NO_INDEX` | 目录里还没有 HTML / 没有 `index.html`（警告） |

`ok` 只看 `errors`，警告不影响退出码。

---

## 9. `test`

```bash
python study-guide-2/tools/guide.py test
python study-guide-2/tools/guide.py test --filter rust
python study-guide-2/tools/guide.py test --verbose     # 保留沙箱目录便于复查
```

23 个用例，全部在**临时目录**里跑：复制真实 `simple_task.go`（逐字节）、复制 `tests/fixtures/`
下的定位夹具、派生 CRLF/LF/重复片段变体。不碰真实工作树。

覆盖：

| # | 用例 | 证明什么 |
|---|---|---|
| 01 | zero_match | 片段不存在 → `ZERO_MATCH` |
| 02 | ambiguous | 同函数内重复片段 → `AMBIGUOUS` + 候选行号 |
| 03 | ambiguous_real_file | 在真实文件副本上制造重复，同样拒绝 |
| 04 | comment_only | 真实文件里的英文注释 → 不命中 |
| 05 | comment_and_string_only | 注释 / raw string 里的假语句 → 不命中 |
| 06 | scope_wrong_function | 函数在别的文件 → `SCOPE_NOT_FOUND` |
| 07 | scope_wrong_receiver | 同名方法在另一个类型上 → `SCOPE_NOT_FOUND` |
| 08 | kind_mismatch | `const (` 当成函数声明/调用 → `KIND_MISMATCH` |
| 09 | kind_mismatch_body_statement | 赋值说成 `declaration` → 不跳到函数头，报 `KIND_MISMATCH` |
| 10 | path_escape | 三种越界写法 → `PATH_ESCAPE` |
| 11 | wait_token_line | 多行调用的 `wait` 落在 `.Get` 行，`assign` 落在首行 |
| 12 | idempotent | locate/inventory 跑两次输出逐字节相同 |
| 13 | crlf_lf | CRLF 与 LF 定位到同一行 |
| 14 | python_ast | 条件、`await`、文档字符串里的假语句 |
| 15 | rust_lexical | 嵌套块注释、原始字符串、生命周期 |
| 16 | note_checks | 唯一 / 重复 / 缺失 |
| 17 | verify_targets_duplicate | 两个目标同一行 → `DUPLICATE_TARGET` |
| 18 | verify_targets_note_collision | 批注与代码都在函数头 → `DUPLICATE_TARGET` |
| 19 | check_html | 六类 HTML 问题全部检出 |
| 20 | baseline_not_overwritten | 已存在的基线不被覆盖 |
| 21 | inventory_counts | 盘点跑完且重复 ID 被登记 |
| 22 | strict_requires_scope | strict 下文件级目标必须显式声明 |
| 23 | snippet_changed | 快照哈希不符 → `SNIPPET_CHANGED` |

失败时打印用例名、期望、实际，返回非 0。

---

## 10. 已知限制

- **Rust 只到词法层**。`confidence: "lexical"` 表示结构形状对，不表示能编译。宏生成的代码、
  `cfg!` 分支里的代码看不到。
- **闭包/嵌套函数**：Go 的 `func` 字面量与 Rust 的闭包体算在**外层函数**作用域里；
  Python 的嵌套 `def` 自成一个作用域（名字是 `outer.inner`）。同一片段在多处出现时仍然报 `AMBIGUOUS`。
- **`loose` 匹配**：片段被连成一行、与源码空格位置不一致时会退到「删除全部空白」再匹配，
  并在结果里标 `match_mode: "loose"` + 警告。这不是静默回退，但也意味着极少数情况下
  空白差异会被忽略（例如 `var x` 与 `varx` 在 loose 下不可区分）。
- **文件级目标**（不带 `scope.function`）会在全文件范围搜索，包括所有函数体内。
  这类目标容易撞车，`verify-targets` 会报重复。
- **`wait` 的多义**：一条语句里有多个等待点、而片段又没指名时，直接报 `KIND_MISMATCH`，
  不猜「第一个」。
- **Python 的 `#` 与 Go/Rust 的 `//`**：`check-note` 会检查注释符与扩展名是否匹配，只给警告。

---

## 11. 维护 `goast`

`tools/goast/main.go` 只用标准库。改了它之后不需要手动编译：

```bash
rm -f study-guide-2/_work/bin/goast.exe
python study-guide-2/tools/guide.py locate --target /tmp/t1.json   # 自动重新编译
```

`_helper_cmd()` 的逻辑：二进制比 `main.go` 新就用现成的；否则 `go build -buildvcs=false`；
再失败退到 `go run -buildvcs=false`（同样离线）。
