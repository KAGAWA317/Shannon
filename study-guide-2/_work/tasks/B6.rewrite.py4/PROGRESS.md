# B6.rewrite.py4 / 1 — SG2 批注草稿（Python llm-service：session_file / mcp_mock / events / context / providers）

范围（只读源码，未改任何 `.py`；只写本目录）：

- `python/llm-service/llm_service/tools/builtin/session_file.py`（4）
- `python/llm-service/llm_service/api/mcp_mock.py`（4）
- `python/llm-service/llm_service/events.py`（4）
- `python/llm-service/llm_service/api/context.py`（3）
- `python/llm-service/llm_service/providers/__init__.py`（5）

输入：`_work/reports/legacy-blocks.jsonl`，过滤 `classification=='rewrite'` 且 path 命中上述 5 个文件。
命中：**20** 块（同组另有 `providers/__init__.py` 的 2 块 `delete`，不在本任务范围）。

输出：`1/draft.jsonl`，字段 `block_id / note_id / lines / source_checked / note`，必要时加 `classification_suggest`。

## 进度

| 文件 | 目标 | 已写 | 源码核对 |
|---|---|---|---|
| session_file.py | 4 | 4 | 4 |
| mcp_mock.py | 4 | 4 | 4 |
| events.py | 4 | 4 | 4 |
| context.py | 3 | 3 | 3 |
| providers/__init__.py | 5 | 0 | 0 |
| 合计 | 20 | 15 | 15 |

## 写法

- 每条 2–3 行，首行 `# [SG2:py6.<短名>]`，续行同为 `# ` 开头但不带 ID；每行 ≤230 字符。
- 首句＝做了什么 + 忽略会误判什么；续行只写条件、字段变形、静默后果、失败分支。
- 不写「下一站 / 第几步 / 旧行号 / HTML 路径」；`# 源码行号` 只作为核对锚点写进 `note`，不进批注正文。

## 改判

- `lb-07c6d2c8fd`（session_file.py:21-26 导读块）：纯导航（角色／必看／可跳过／上下游），无机制事实 → `classification_suggest: delete`。

## 已核到的关键数值（重写时均回源码确认）

- **session_file**：`files_created` 只在 `:115` append，全文件没有写回 `session_context` → 键不存在时记录必丢；`total_files`／`matched_files` 同为过滤后长度。
- **context**：`target_tokens` 64-2000/缺省 400、只取尾部 20 条、兜底拼最后 10 条截 1000 字符、`ModelTier.SMALL`；Go 侧 `GetModelWindowSize` × 0.375 = 3000/12000/48000/75000，全部超上限 → 每次 422。
- **events**：`queue_max` 缺省 1000、`put_nowait` + `except QueueFull: pass`、worker 1+50 条、`except Exception` 只 sleep 0.1s；**全文件无 `raise_for_status`**，4xx/5xx 不算失败；Go 侧 `RFC3339Nano` 解析失败静默回落 `time.Now()`，body 上限 10MB。
- **mcp_mock / mcp_client**：服务端 echo 之外一律 400；客户端 `retries` 默认 3、退避 0.5s→1.0s、熔断阈值 5、恢复 60s，4xx 不豁免重试；`max_response_bytes`（默认 10MB）在 mcp_client 只赋值无读取点。
