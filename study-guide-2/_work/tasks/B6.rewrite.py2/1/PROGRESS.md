# B6.rewrite.py2 — 进度

范围：`legacy-blocks.jsonl` 中 `classification==rewrite` 且路径属于
`api/completions.py`、`api/agent.py`、`tools/builtin/bash_executor.py`、`tools/builtin/python_wasi_executor.py` 的块。

| 计数 | 数 |
|---|---|
| 范围内块（清单口径） | 28 |
| 已写 SG2 草稿 | 25 |
| 回源码核过数值 | 28 |
| 已有落地 SG2 覆盖、无需再写 | 3 |

## 已处理文件

- `api/completions.py` — 10/10（tier 默认与解析、400 vs 静默回退、sanitize 原地改写、预算与输出上限缺口、指标档位混源、流式 done）
- `api/agent.py` — 5/6，另 1 条由已落地 `py.budget-after-exec` 完全覆盖（默认 3/5/60000、research 20/25/300000、先执行后判定、_get_budget 忽略 0 与负数）
- `tools/builtin/bash_executor.py` — 6/6（宿主机执行、环境变量白名单、超时上下限、argv[0] 白名单、过滤链实况、无 shell 起进程）
- `tools/builtin/python_wasi_executor.py` — 4/4（入口分工、缓存与会话淘汰、stdin 枢纽、跨边界三字段）

## 已有 SG2 覆盖、本批不再写

- `lb-e777d4d8c1` → 已由 `py6.bash-not-sandboxed` 覆盖（sandboxed=False 与 dangerous=True 两件事）
- `lb-ce38bf86ab` → 已由 `py6.wasi-not-dangerous` 覆盖（危险判定跟着执行位置走）
- `lb-4b77971ede` → 已由 `py.budget-after-exec` 覆盖（先执行后判定与三个计数器全部在正文中）

## 与既有批注相邻、落地时需合并

- `py6.agent-fake-assistant-prefix`、`py6.agent-tool-output-as-user-risk` 与已落地 `py.tool-result-as-user-text` 同处循环回灌段；
  建议把这两条并进该条，而不是新增两条形成三连批注。

## 与清单 facts 的出入（已按源码写）

- `stop_reason` 不是「只进日志」：`has_successful_tool or stop_reason != "no_tool_call" or ...` 决定是否再跑解释轮。
- 旧块「危险检查只在补位那一步」不成立：`filter_tools_by_task_type` 全程不读 `dangerous`，唯一读它的 `filter_tools_for_agent` 无调用者。
- completions「不到 300 行」已失效（现 323 行）；多处 evidence 行号已漂移，批注一律不写行号。
- bash 元字符扫描发生在 `shlex.split` 之前，连引号内的分号也会拒 —— facts 未写。
- sanitize 还有一道收尾：清理后失去配对 `tool_result` 的 `tool_calls/tool_use` 也会被摘掉。

## 未解决

- 两个 `py6.*` 批注（bash 131、wasi 123）已在源码落地但 `content/notes.json` 无 `py6.*` 映射，需在落地时补登记，否则 verify 是盲区。
