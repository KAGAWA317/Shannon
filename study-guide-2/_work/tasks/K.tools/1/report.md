# K.tools/1 · guide.py 统一入口补齐 plan / check-plan / apply / rollback / check

## 结论

`study-guide-2/tools/guide.py` 现在覆盖总控 §11.1 要求的全部操作，四个新子命令都是
`annotate.py` 的薄封装（不重写定位、hash 守卫或可逆性逻辑），`check` 是 `check-html`
的别名。回归用例从 53 增至 **60**，`python study-guide-2/tools/guide.py test` 实测
**60/60 通过**（输出见文末）。`annotate.py` 与 `lib/` 未改动一行。

改动文件（仅这三个）：

| 文件 | 变更 |
|---|---|
| `study-guide-2/tools/guide.py` | 新增 `plan` / `check-plan` / `apply` / `rollback` 子命令与 `check` 别名；新增 6 个内部辅助函数 |
| `study-guide-2/tools/tests/run_tests.py` | 新增用例 54–60（7 个），不改动旧用例 |
| `study-guide-2/README.md` | 重写「工具」章节，补「批注批次：预演 → 应用 → 回滚」 |

## 实现要点

- **薄封装**：`_run_annotate()` 用 `sys.executable` 起 `annotate.py` 子进程，透传
  `--repo`；子进程强制 `PYTHONIOENCODING=utf-8`（否则 cp936 控制台会把中文错误信息
  的 JSON 弄坏）并设 `PYTHONDONTWRITEBYTECODE=1`（`tools/` 不留编译缓存）。
  `annotate.py` 的 JSON 报告原样返回，`guide.py` 只额外补 `plan_path`。
- **路径**：`--plan` / `--changes` 一律相对仓库根，走 `lib.source.resolve_rel`，
  绝对路径与 `../` 逃逸照旧 `PATH_ESCAPE`。`--out` 相对仓库根解析，且拒绝写进
  `go/` `python/` `rust/`（`BAD_TARGET`），防止用报告覆盖源码。
- **apply 的计划路径**：由 `--changes/<batch>/plan.json` 推出（默认
  `study-guide-2/_work/changes`）；批次 ID 先按 `[A-Za-z0-9][A-Za-z0-9._-]*` 校验，
  再核对 `plan.json` 里的 `batch` 与 `--batch` 一致，不一致直接 `BAD_BATCH` 早停——
  不能按计划里的名字另写一份回执。
- **只读命令的事后核对**：`plan` / `check-plan` / `rollback`（预演）跑完后，重新读
  `plan.ops[].file` 的 SHA-256 与运行前快照比对，任一文件变了就报
  `SOURCE_MUTATED` 并返回非 0。这是对「只读命令不得写业务源码」的硬核对，
  不依赖被转调实现的自觉。
- **退出码**：直接透传 `annotate.py` 的退出码。`check-plan` 通过=0、被拒=1、
  输入坏=2（`annotate.py` 的 `plan` 验证失败返回 1，异常返回 2）。
- **check 别名**：与 `check-html` 共用 `cmd_check_html`，参数、报告与退出码逐字节一致，
  `check-html` 未做任何改动。

## 子命令实测

### plan

```
$ python study-guide-2/tools/guide.py plan --plan study-guide-2/_work/changes/B6-manual-1/plan.json
$ echo $?
1
```
（该历史批次的源码已被后续重写，`problems[].error = SHA_MISMATCH`，工具拒绝预演。）

隔离副本上的通过路径（沙箱仓库，源码是真实文件的逐字节副本）：

```
$ python study-guide-2/tools/guide.py plan \
    --plan study-guide-2/_work/changes/DEMO-1/plan.json \
    --out study-guide-2/_work/DEMO-1.resolved.json
已写入 .../study-guide-2/_work/DEMO-1.resolved.json      # stderr
rc=0
```

`--out` 里的报告（字段与 `annotate.py plan` 一致）：

```json
{
 "ok": true,
 "batch": "DEMO-1",
 "problems": [],
 "steps": [{
   "op": 0, "status": "INSERT", "note_id": "demo.batch-note",
   "file": "go/orchestrator/internal/activities/simple_task.go",
   "syntax": "go/parser", "insert_at_line": 106, "indent": "'\\t'",
   "lines_added": 1,
   "orig_sha256": "4e46c6d1fdc6bf11…", "new_sha256": "307ec33297d7deb0…"
 }],
 "reversible": true,
 "plan_path": "study-guide-2/_work/changes/DEMO-1/plan.json"
}
```

源码 SHA 运行前后同为 `4e46c6d1fdc6bf11…`：预演不写业务源码。

### check-plan

```
$ python study-guide-2/tools/guide.py check-plan --plan study-guide-2/_work/changes/DEMO-1/plan.json
rc=0   {"ok": true, "batch": "DEMO-1", "problems": [], "steps": [ … 同上 … ],
        "reversible": true, "plan_path": "…/plan.json", "checked": true}
源码 SHA 未变
```

```
$ python study-guide-2/tools/guide.py check-plan --plan study-guide-2/_work/changes/B6-manual-1/plan.json
rc=1
{"ok": false, "batch": "B6-manual-1",
 "problems": [{"op": 0, "error": "SHA_MISMATCH",
               "file": "go/orchestrator/internal/activities/session.go",
               "actual": "6ace343a52ac16ce…"}, …],
 "steps": [], "reversible": true,
 "plan_path": "study-guide-2/_work/changes/B6-manual-1/plan.json", "checked": true}
```

不写文件（不生成 resolved.json，不改源码），结果只看退出码。

### apply

```
$ python study-guide-2/tools/guide.py apply --batch DEMO-1
rc=0
{"ok": true, "changes_dir": ".../changes/DEMO-1", "batch": "DEMO-1",
 "steps": [{"op": 0, "status": "INSERT", "insert_at_line": 106, "lines_added": 1, …}],
 "files": [{"file": "go/orchestrator/internal/activities/simple_task.go",
            "before": "4e46c6d1…", "after": "307ec332…", "status": "WRITTEN"}],
 "plan_path": "study-guide-2/_work/changes/DEMO-1/plan.json"}
源码 SHA 4e46c6d1… → 307ec332…，批注出现在第 106 行前
```

同一计划再跑一次：

```
$ python study-guide-2/tools/guide.py apply --batch DEMO-1
rc=0
{"ok": true, "batch": "DEMO-1", "status": "ALREADY_APPLIED", "files": [],
 "steps": [ … 原步骤原样回放 … ], "plan_path": "…"}
源码 SHA 仍是 307ec332…，applied.json 未被覆盖，批注没有插第二遍
```

被拒的两种情形（沙箱里实测）：

```
# hash 漂移：先给源码加一行普通注释，再 apply
$ python study-guide-2/tools/guide.py apply --batch hashdrift
rc=2
{"ok": false, "error": "PLAN_INVALID",
 "problems": [{"op": 0, "error": "SHA_MISMATCH", "file": "go/fixture/hashdrift.go",
               "actual": "…"}]}
源码逐字节未变，没有 applied.json

# 错误目标：plan.json 指向 study-guide-2/tools/guide.py / 不存在的 go 文件
$ python study-guide-2/tools/guide.py apply --batch wrongtarget
rc=2  {"ok": false, "error": "PLAN_INVALID",
       "problems": [{"op": 0, "error": "PATH_ESCAPE", "file": "study-guide-2/tools/guide.py"}]}
被拒后源码与回执目录都没有变化
```

### rollback

```
$ python study-guide-2/tools/guide.py rollback --batch DEMO-1
rc=0
{"ok": true, "batch": "DEMO-1", "dry_run": true, "pending": false,
 "steps": [{"file": "…/simple_task.go", "note_id": "demo.batch-note",
            "status": "ROLLBACK", "lines": 1, "dry_run": true}],
 "plan_path": "…/plan.json"}
源码 SHA 仍是 307ec332…（预演不写盘）
```

```
$ python study-guide-2/tools/guide.py rollback --batch DEMO-1 --execute
rc=0
{"ok": true, "batch": "DEMO-1", "dry_run": false, "pending": false, "steps": [ … dry_run: false … ]}
源码 SHA 回到 4e46c6d1…，与批次前逐字节相同
```

漂移拦截（在批次之后再改源码，回滚必须整体停下）：`error = DRIFT_BLOCKS_ROLLBACK`，rc=2，文件未写。

### check（别名）

```
$ python study-guide-2/tools/guide.py check --out <abs>/check.json
rc=0
$ python study-guide-2/tools/guide.py check-html --out <abs>/check-html.json
rc=0
$ cmp check.json check-html.json && echo 相同
相同
```

真实仓库当前成品：`{"ok": true, "summary": {"pages": 18, "steps": 101, "unique_locations": 144, "errors": 0, "warnings": 0, "targets": 202}}`。

## 新增用例（54–60）

全部在 `tools/tests/run_tests.py` 的既有沙箱里跑：源码是真实文件的逐字节副本，
计划落在沙箱的 `study-guide-2/_work/changes/<batch>/`，不触碰真实工作树。

| 用例 | 覆盖 |
|---|---|
| `54_plan_preview_never_writes_source` | `plan` 报出精确插入点/前后 hash/语法核验且源码字节不变；`--out` 内容与 stdout 一致；`--out go/...` 被拒 |
| `55_check_plan_reports_by_exit_code` | `check-plan` 通过时 rc=0 且源码不变；`expect_sha256` 改坏后 rc≠0、`problems` 含 `SHA_MISMATCH`、源码不变 |
| `56_apply_rejects_wrong_target_and_batch` | 三类错误目标（`study-guide-2/**`、不存在的 `.go`、含 `:` 的路径）全部 `PLAN_INVALID` 且不留 `applied.json`；计划 batch 与 `--batch` 不符时报 `BAD_BATCH` |
| `57_apply_rejects_hash_drift` | 源码多一行普通注释后 `apply` 报 `PLAN_INVALID`+`SHA_MISMATCH`，不写入、不插批注 |
| `58_apply_twice_is_noop` | 第二次 `apply` 返回 `ALREADY_APPLIED`/`files: []`，源码与 `applied.json` 不变，批注只出现一次；随后 `rollback --execute` 逐字节还原 |
| `59_rollback_dry_run_keeps_bytes` | 默认 `dry_run: true`、`pending: false`，源码与回执都不变；`--execute` 后 `dry_run: false` 且逐字节还原 |
| `60_check_is_check_html_alias` | `check` 与 `check-html` 在通过/失败两条路径上退出码、报告、`--out` 文件全部一致 |

用例数：**53 → 60**（新增 7，旧用例未改）。

## guide.py test 实测

命令：`python study-guide-2/tools/guide.py test`（rc=0）

```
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
PASS  24_build_failed_report
PASS  25_build_missing_result
PASS  26_build_changed_spec
PASS  27_build_verified_report
PASS  28_published_step_removed
PASS  29_published_buttons_swapped
PASS  30_published_copy_or_visible_line
PASS  31_published_source_changed
PASS  32_published_bad_fragment
PASS  33_published_intact
PASS  34_published_no_note_fallback
PASS  35_published_invalid_later_page
PASS  36_step_navigation
PASS  37_guard_adjacent_comment
PASS  38_guard_all_files_first
PASS  39_guard_corrupt_receipt
PASS  40_guard_second_apply_retains_inverse
PASS  41_guard_exact_adjacent_context
PASS  42_guard_missing_scope_and_changed_note
PASS  43_guard_remove_exact_inverse
PASS  44_guard_strict_mapping
PASS  45_r8_pending_partial_recovery
PASS  46_r8_marker_must_be_a_comment
PASS  47_r8_strict_inventory_empty_or_repeated
PASS  48_r8_unsafe_insert
PASS  49_r8_safe_language_boundaries
PASS  50_r8_go_syntax_and_doc_binding
PASS  51_b8_reject_ordinary_comments_around_marker
PASS  52_b8_reject_go_doc_or_import_anchor
PASS  53_b8_reject_protected_literal_and_stale_span
PASS  54_plan_preview_never_writes_source
PASS  55_check_plan_reports_by_exit_code
PASS  56_apply_rejects_wrong_target_and_batch
PASS  57_apply_rejects_hash_drift
PASS  58_apply_twice_is_noop
PASS  59_rollback_dry_run_keeps_bytes
PASS  60_check_is_check_html_alias

60/60 通过，0 失败（沙箱：已清理）
```

## 已知边界

- 源码在历史批次应用后被重写过，`_work/changes/` 下 363 个批次的 `plan.json` 现在跑
  `check-plan` 全部 rc=1 且只含 `SHA_MISMATCH`（逐个实测）。这是 hash 守卫的正常行为：
  旧批次不能复用，要改同一处必须按当前源码重新生成计划。`apply` 对这些旧批次同样会
  拒绝，不会误写。
- `rollback` 要求批次目录里同时有 `plan.json` 与 `applied.json`（或 `pending.json`）；
  这是 `annotate.py` 的契约，`guide.py` 不做放宽。
- `check-html` / `check` 的 `--out` 沿用原有语义（相对当前工作目录），新命令的 `--out`
  才相对仓库根。测试里因此用沙箱内绝对路径，避免写进真实仓库。
