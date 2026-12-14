# H.tools.core / 尝试 1 — 实际执行记录

- 任务 ID：`H.tools.core`
- 角色：H（构建与 Zed 定位工具组）
- 工作树：`D:/F/ZedProjects/Shannon`，分支 `study/reading-guide`，HEAD `cf77a039`
- 环境：Windows 11 + Git Bash，Python 3.14.9，Go 1.27.4，**无 Rust 工具链**
- 写入范围：`study-guide-2/tools/**`、`study-guide-2/_work/bin/`、`study-guide-2/_work/tasks/H.tools.core/1/`
- 业务源码：**零改动**（本工具全部只读源码）

下面每条都是实际跑过的命令与真实输出。JSON 输出里的 `\r\n` 是 Windows 换行，原样保留。

---

## 1. 编译 Go AST 辅助程序

```bash
$ cd study-guide-2/tools/goast && GO111MODULE=on GOWORK=off GOPROXY=off go build -buildvcs=false -o ../../_work/bin/goast.exe .
$ ls -la ../../_work/bin/
total 4604
drwxr-xr-x 1 Administrator 197121       0 12月 12 17:35 .
drwxr-xr-x 1 Administrator 197121       0 12月 12 17:35 ..
-rwxr-xr-x 1 Administrator 197121 4708352 12月 12 17:35 goast.exe
```

（第一次没加 `-buildvcs=false` 时报错，因此工具里固定带上这个 flag：）

```
error obtaining VCS status: fork/exec ...git.exe: Access is denied.
	Use -buildvcs=false to disable VCS stamping.
```

---

## 2. `locate` — 任务书给的原始 target，在真实 simple_task.go 上

`/tmp/t1.json` 内容就是任务书里的示例（`simple.choose-forced-tools`）。

```bash
$ python study-guide-2/tools/guide.py locate --target /tmp/t1.json
EXIT=0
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
    "text": "if len(agentInput.ToolParameters) > 0 && len(agentInput.SuggestedTools) > 0 {\r\n\t\tagentResult, err = ExecuteAgentWithForcedTools(ctx, agentInput)\r\n\t} else {\r\n\t\tagentResult, err = executeAgentCore(ctx, agentInput, logger)\r\n\t}"
  },
  "file_sha256": "e7b05ce857fdd588ccdf8aa86295c6f235d61774a93ca8c3c8b30e550ae7362c",
  "candidates": 1,
  "candidates_total": 2,
  "confidence": "ast",
  "match_mode": "strict"
}
```

`candidates_total: 2` 是因为这条 if 的文本同时命中了外层 `FuncDecl` 语句；取最内层后只剩 1 个，
所以 `candidates: 1`。行号 100 与源文件一致。

---

## 3. `verify-targets` — 5 个真实目标，覆盖 Go / Python / Rust

```bash
$ python study-guide-2/tools/guide.py verify-targets --targets /tmp/real_targets.json
EXIT=0
ok True summary {'total': 5, 'success': 5, 'failed': 0, 'untested': 0, 'skipped': 0, 'notes_total': 0, 'notes_failed': 0, 'duplicates': 0}
  simple.choose-forced-tools -> go/orchestrator/internal/activities/simple_task.go:100 | condition | ast | None | if len(agentInput.ToolParameters) > 0 && len(agentInput.Sugg
  simple.func-header -> go/orchestrator/internal/activities/simple_task.go:48 | declaration | ast | None | func ExecuteSimpleTask(ctx context.Context, input ExecuteSim
  wf.hier-memory-wait -> go/orchestrator/internal/workflows/simple_workflow.go:122 | wait | ast | Get | }).Get(ctx, &hierMemory)
  py.resolve-await -> python/llm-service/llm_service/api/agent.py:152 | wait | ast | await | resolved = await resolver.resolve_many(att_refs, session_id=
  rs.query-await -> rust/agent-core/src/llm_client.rs:237 | wait | lexical | await | let response = request_builder.send().await.map_err(|e| {
duplicates []
```

（上面是 `... | python -c "..."` 摘要器的原样输出；完整 JSON 在 `/tmp/v1.json`。）

关键点：

- `wf.hier-memory-wait` 的语句首行是 114（多行 `workflow.ExecuteActivity(...)`），
  `wait` 定位到 **122** 行的 `.Get` —— 不是调用首行。
- `rs.query-await` 的 `confidence` 是 `lexical`，符合「无 Rust 工具链」的事实。

---

## 4. 错误用例 — 六种拒绝

```bash
$ python study-guide-2/tools/guide.py verify-targets --targets /tmp/err_targets.json
EXIT=1
ok False summary {'total': 6, 'success': 0, 'failed': 6, 'untested': 0, 'skipped': 0, 'notes_total': 0, 'notes_failed': 0, 'duplicates': 0}
by_code {'ZERO_MATCH': 2, 'AMBIGUOUS': 1, 'KIND_MISMATCH': 1, 'SCOPE_NOT_FOUND': 1, 'PATH_ESCAPE': 1}
  err.zero ZERO_MATCH | 作用域内找不到片段（原文出现 0 次，其中注释 0 / 字符串 0 / 不在任何语句内 0）
  err.ambiguous AMBIGUOUS | 作用域内有 2 处同类型命中，无法唯一定位
     line 108 return return ExecuteSimpleTaskResult{
     line 118 return return ExecuteSimpleTaskResult{
  err.kind KIND_MISMATCH | 片段命中的语句类型与 target 声明不符：要求 declaration，实际 assign
  err.scope SCOPE_NOT_FOUND | 文件 go/orchestrator/internal/activities/simple_task.go 里没有函数 SimpleTaskWorkflow
  err.escape PATH_ESCAPE | 路径逃出仓库根
  err.comment ZERO_MATCH | 作用域内找不到片段（原文出现 1 次，其中注释 1 / 字符串 0 / 不在任何语句内 0）
```

`err.ambiguous` 用的片段是 `return ExecuteSimpleTaskResult{`，在真实文件里确实出现两次
（108、118 行），工具没有「取第一个」，而是列出行号后拒绝。

---

## 5. `check-note`

真实文件上（F 组还没写批注，所以必然 0 命中）：

```bash
$ python study-guide-2/tools/guide.py check-note --path go/orchestrator/internal/activities/simple_task.go --note-id simple.choose-forced-tools
EXIT=1
{
  "ok": false,
  "error": "NOTE_NOT_FOUND",
  "message": "文件里没有 [SG2:simple.choose-forced-tools] 批注行",
  "path": "go/orchestrator/internal/activities/simple_task.go",
  "note_id": "simple.choose-forced-tools"
}
```

在工具自带夹具上（唯一命中）：

```bash
$ python study-guide-2/tools/guide.py check-note --path study-guide-2/tools/tests/fixtures/go/fixture/notes.go --note-id fixture.alpha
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

---

## 6. `inventory` — 真实仓库盘点

```bash
$ time python study-guide-2/tools/guide.py inventory > /tmp/inv1.json
real	0m0.372s
EXIT=0
```

```bash
$ python study-guide-2/tools/guide.py inventory | python -c "import json,sys; print(json.load(sys.stdin)['counts'])"
{'files_scanned': 420, 'by_ext': {'go': 244, 'py': 135, 'rs': 41}, 'files_with_sg2': 0, 'sg2_total': 0, 'files_with_legacy_markers': 130, 'legacy_total': 1051, 'bom_files': 0, 'files_without_final_newline': 1}
```

与 `_work/baseline.json` 对得上：Go 244 / Rust 41 / 含历史标记 130 个文件。
Python 是 135 而不是 134，多出来的是 `rust/agent-core/tests/mock_python_server.py`
（`find python -name '*.py'` 只数 `python/` 目录，本工具按三个根目录扫全部三种扩展名）。

标记分布：

```json
"marker_totals": {"[CHnn][导读]": 190, "[★核心]": 373, "[!坑点]": 97, "[!避坑]": 109,
                  "[!防学歪]": 25, "[→下一站]": 138, "[跳过]": 119}
```

块边界候选示例（`rust/agent-core/src/llm_client.rs`）：

```json
{"path": "rust/agent-core/src/llm_client.rs", "lines": 582, "encoding": "utf-8",
 "bom": false, "eol": "crlf", "ends_with_newline": true,
 "markers": {"[CHnn][导读]": [17], "[★核心]": [29]}}
[{"start_line": 16, "end_line": 22, "line_count": 7, "marker_lines": [17], "comment_only": true, "standalone_marker": true},
 {"start_line": 28, "end_line": 33, "line_count": 6, "marker_lines": [29], "comment_only": true, "standalone_marker": true}]
```

16–22 / 28–33 正是源文件里两个 `/* ... */` 块的实际范围。

基线保护：

```bash
$ python study-guide-2/tools/guide.py inventory --out study-guide-2/_work/inventory.baseline.json   # 第二次
EXIT=1
{"ok": false, "error": "BASELINE_EXISTS", "message": "inventory.baseline.json 已存在，拒绝覆盖；请换一个 --out，或确认后加 --force", "out": "..."}
```

---

## 7. `check-html` — 真实目录（成品还没生成）

```bash
$ python study-guide-2/tools/guide.py check-html
{
  "ok": true,
  "dir": "study-guide-2",
  "summary": {"pages": 0, "errors": 0, "warnings": 1, "targets": 0},
  "entry": null,
  "pages": [],
  "errors": [],
  "warnings": [{"code": "NO_PAGES", "message": "目录 study-guide-2 下没有 .html 文件（成品还没生成？）"}],
  "link_graph": {}
}
```

带缺陷的夹具站点上（`tools/tests/fixtures/site`）：

```bash
$ python study-guide-2/tools/guide.py check-html --dir site    # 在测试沙箱里
EXIT=1
codes: ['BROKEN_LINK', 'DATA_INCOMPLETE', 'HARDCODED_ABS_PATH', 'LINE_MISMATCH', 'REMOTE_RESOURCE', 'ROOT_PREFIX_WRONG']
```

---

## 8. `test` — 23 个隔离回归用例

```bash
$ python study-guide-2/tools/guide.py test
EXIT=0
PASS  01_zero_match
PASS  02_ambiguous
PASS  03_ambiguous_real_file
PASS  04_comment_only
PASS  05_comment_and_string_only
PASS  06_scope_wrong_function
PASS  07_scope_wrong_receiver
PASS  08_kind_mismatch
PASS  09_kind_mismatch_body_statement
PASS  10_path_escape
PASS  11_wait_token_line
PASS  12_idempotent
PASS  13_crlf_lf
PASS  14_python_ast
PASS  15_rust_lexical
PASS  16_note_checks
PASS  17_verify_targets_duplicate
PASS  18_verify_targets_note_collision
PASS  19_check_html
PASS  20_baseline_not_overwritten
PASS  21_inventory_counts
PASS  22_strict_requires_scope
PASS  23_snippet_changed

23/23 通过，0 失败（沙箱：已清理）
```

单跑一个：

```bash
$ python study-guide-2/tools/guide.py test --filter rust
PASS  15_rust_lexical

1/1 通过，0 失败（沙箱：已清理）
EXIT=0
```

沙箱里跑的是：真实 `simple_task.go` / `simple_workflow.go` 的逐字节副本 + `tests/fixtures/`
里的定位夹具 + 由真实文件派生的 CRLF/LF/重复片段变体。真实工作树没有被写过。

---

## 9. 性能与自动重建

4019 行的 `service.go` 上定位一个方法声明：

```bash
$ time python study-guide-2/tools/guide.py locate --target /tmp/big.json
True 433 None SubmitTask func (s *OrchestratorService) SubmitTask(ctx context.Context, req *pb.SubmitTaskRequest) (
real	0m0.150s
```

删掉二进制后自动重建（含 `go build`）：

```bash
$ rm -f study-guide-2/_work/bin/goast.exe
$ time python study-guide-2/tools/guide.py locate --target /tmp/t1.json
True 100
real	0m0.867s
```

---

## 10. 过程中修掉的问题（真实记录）

| 现象 | 原因 | 修法 |
|---|---|---|
| `go build` 报 `error obtaining VCS status: Access is denied` | 沙箱里 git 不可执行 | 固定 `-buildvcs=false` |
| 片段明明在语句里却不命中 | Python `ast.col_offset` 是 0 基，Go `Column` 是 1 基，混用导致整体偏 1 | 加 `offset_of_ast()` 单独换算 |
| 命中外层 `if` 而不是内层语句 | 「最内层」判定方向写反了 | 改成「丢掉包含别的候选的外层语句」 |
| `wait` 定位到调用首行 | 只认片段范围内的等待 token | 片段只写调用头且语句只有一个等待点时，定位到该 token 并标 `resolved_from: "statement"` |
| 中文片段结尾是 `：` 就匹配不上 | 词边界把 `\u0080-\uffff` 全当标识符字符 | 改用 `str.isalnum()` |
| 跨行代码连成一行写就匹配不上 | 折叠空白后 `(\n &` ≠ `(&` | 增加 loose 模式（删全部空白）并标 `match_mode` |
| `--repo` 传了却被忽略 | 子解析器的 `default=None` 覆盖了主解析器的值 | 子解析器改 `default=argparse.SUPPRESS` |
| 报错时把错误 JSON 写进 `--out` | 异常处理沿用了 `--out` | 失败一律打到 stdout |

其中「`--repo` 被忽略」这条导致测试第一次运行时误写了真实 `study-guide-2/_work/` 下的
`inventory.baseline.json`、`inv_a.json`、`inv_b.json`。三个文件已删除，`_work/` 现在只剩
原有的 `baseline.json`、`brief.md`、`state.json`、`tasks/`、`reports/`、`changes/`、`bin/`、
`jump-test.html`、`zed-format.md`。修好参数后重跑，测试只在临时目录里写。

---

## 11. 未解决项

- **Rust 只有词法层**。`confidence: "lexical"` 是诚实的上限：没有 `rustc`，不能声称编译通过。
  宏展开、`cfg!` 分支里的代码看不到。
- **Zed 双跳转本身没有端到端验证**。本工具只负责产出准确的 `路径:行号`；
  `zed://` 实际打开由 G 组页面与主代理验收。命令格式已按 baseline 记录
  （`"D:\E\Zed\Zed.exe" "%1"`，CLI 支持 `path:line:column`）。
- **`check-html` 目前跑的是空目录**（成品还没生成），只在夹具站点上验证过六类检出。
  等 G 组产出页面后需要用 `check-html` 复验一次真实页面。
