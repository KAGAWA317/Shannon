# B6.rewrite.py5 / 1 — SG2 批注草稿（Python llm-service：base 契约 + 零散）

输入：`study-guide-2/_work/reports/legacy-blocks.jsonl`，过滤 `classification=='rewrite'`、无 `applied`、`path` 以 `python/` 开头。
命中：**15** 块，已写 **15** 条（`1/draft.jsonl`），全部 `source_checked: true`。

输出字段：`block_id / note_id / lines / source_checked / note`。每条 3 行，首行带 ID，续行不带；最长行 218 字符；ID 前缀 `py7.`（`py6.` 已被 B6.rewrite.py4 占用，`py7.` 在本仓草稿、`content/notes.json`、源码内均零命中）。

## 进度

| 文件 | 目标 | 已写 | 源码核对 |
|---|---|---|---|
| `llm_provider/base.py` | 5 | 5 | 5 |
| `llm_service/tools/base.py` | 4 | 4 | 4 |
| `llm_service/api/memory.py` | 2 | 2 | 2 |
| `llm_service/api/tools.py` | 1 | 1 | 1 |
| `llm_service/mcp_client.py` | 1 | 1 | 1 |
| `llm_service/tools/registry.py` | 1 | 1 | 1 |
| `llm_service/tools/builtin/browser_use.py` | 1 | 1 | 1 |
| 合计 | 15 | 15 | 15 |

`providers/__init__.py` 在本轮过滤口径下没有剩余 rewrite 块（其 5 块已由 B6.rewrite.py4 处理）。

## 清单与实读的偏差（都按实读定稿）

- `tools/base.py` 行号整体偏前约 12 行：清单写 `:508` 取 `param.type.value`，实为 `:496`；`items` 默认 `:502-503`（清单 `:518-519`）；`default` 省略 `:513-514`（清单 `:534`）。
- `mcp_client.py` 旧证据 `:172` 现已是既有 SG2 行，实际 `_invoke` 在 `:129`、`async with self._client()` 在 `:134`、`_breakers` 在 `:50/:137`。
- `api/memory.py` 的 prompt 实为 `:35-75` 共 41 行，旧块说「33 行」，正文未采用该数字。
- `registry.py` 的 dangerous 工具是 **4** 个（`file_write`/`file_edit`/`file_delete`/`bash`），旧块与既有 SG2 都写「三个」。

## 各条要点（都是源码里能指到行的决定）

- `base.py:200/203/276` 三个字段是全仓原生推理的唯一契约面；anthropic 只读 `thinking`（:1198），openai 只读 `reasoning_effort` 且外套 o1/o3/o4 门（:180/:241），`api/agent.py` 全文 0 命中 → 编排链路没接线。
- `generate_cache_key`（:226-241）七项固定 + 两个 `if` 追加；`cache_key` 短路（:221-222）。
- `content_blocks` 只有 anthropic 产出（:1466/:1615），保它要 manager 序列化（:1482-1483）+ 反序列化（:1502）+ API 转发（completions.py:249-250、providers/__init__.py:455-456）三处。
- `sanitize_completion_messages` 合并取后一条（:797-798），`len>1` 才走（:787）；全函数无 thinking 处理。
- `prepare_openai_messages`：有 tool_use 就丢思考块（:1040-1062），没有就走 `translate_content_for_openai` 的「未知类型透传」兜底（:706-709, :1092）→ 两种结局。
- `memory.py` 三处 `worth_remembering=False`（:95/:123/:153）都是 200；`list(data.get("tags"))` 对字符串会逐字符成表。
- `tools.py` startup 无条件注册 + 进程内单例（registry.py:364-370）+ 类名/工具名分道（registry.py:49-55）。
- `registry.py` 危险标记无运行时拦截，过滤只改返回名单不改 `_tools`。
- `tools/base.py`：coerce→validate（:186-187）、异常收敛（:247-253）、未知键硬失败（:365-375）、schema 由声明生成（:495-537）、schema 三形状（anthropic 只取 properties/required，anthropic_provider.py:913-916）。
- `browser_use.py` 远程无身份（:126-130）、成功判定只有 `status != 200`（:137）、错误截 500 字符（:141）。

## 纪律

只读源码；未改任何 `.py`、未改 `content/`、未做 git 写、未 import 业务模块、未启服务；只写本目录 `1/draft.jsonl` 与本文件。

## 待落地（不在本任务范围）

`draft.jsonl` 尚未转成 `notes.fragment.json`/`targets.fragment.json`，也未 `merge`/`plan`/`apply`。落地时要按块重定位锚点：这 15 条的首行 ID 与原块首行不同，锚点需用块外最近的语句行，不能沿用旧块坐标。
