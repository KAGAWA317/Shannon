# B6 legacy python — progress (final)

- scope: `python/` (llm-service) legacy Gemini teaching blocks
- input: `study-guide-2/_work/reports/legacy-blocks.jsonl` filtered `path startswith python/`
- total blocks: 113 — processed: 113
- output: `blocks.jsonl` (one line per block, appended as decided)

## counts

| classification | n |
|---|---|
| delete | 6 |
| reuse | 6 |
| rewrite | 95 |
| hold | 6 |
| not_legacy | 0 |
| **processed** | **113 / 113** |

## per file

| file | blocks | delete | reuse | rewrite | hold |
|---|---|---|---|---|---|
| llm_provider/base.py | 5 | 0 | 0 | 5 | 0 |
| llm_provider/manager.py | 1 | 0 | 1 | 0 | 0 |
| llm_service/config.py | 4 | 1 | 0 | 0 | 3 |
| llm_service/events.py | 4 | 0 | 0 | 4 | 0 |
| llm_service/mcp_client.py | 8 | 0 | 0 | 8 | 0 |
| llm_service/api/agent.py | 11 | 0 | 5 | 6 | 0 |
| llm_service/api/completions.py | 11 | 1 | 0 | 10 | 0 |
| llm_service/api/context.py | 3 | 0 | 0 | 3 | 0 |
| llm_service/api/mcp_mock.py | 4 | 0 | 0 | 4 | 0 |
| llm_service/api/memory.py | 2 | 0 | 0 | 2 | 0 |
| llm_service/api/tools.py | 1 | 0 | 0 | 1 | 0 |
| llm_service/providers/__init__.py | 7 | 2 | 0 | 5 | 0 |
| llm_service/tools/base.py | 6 | 1 | 0 | 4 | 1 |
| llm_service/tools/mcp.py | 7 | 0 | 0 | 7 | 0 |
| llm_service/tools/registry.py | 1 | 0 | 0 | 1 | 0 |
| llm_service/tools/text_formatter.py | 7 | 0 | 0 | 7 | 0 |
| tools/builtin/bash_executor.py | 7 | 0 | 0 | 6 | 1 |
| tools/builtin/browser_use.py | 1 | 0 | 0 | 1 | 0 |
| tools/builtin/file_ops.py | 9 | 1 | 0 | 8 | 0 |
| tools/builtin/python_wasi_executor.py | 5 | 0 | 0 | 4 | 1 |
| tools/builtin/sandbox_client.py | 5 | 0 | 0 | 5 | 0 |
| tools/builtin/session_file.py | 4 | 0 | 0 | 4 | 0 |

## reuse landings (existing SG2 notes inside the block range)

| block | file:line | landing |
|---|---|---|
| lb-e6336714dd | manager.py:1208-1215 | ch.manager.002 |
| lb-e757cd013c | agent.py:76-84 | ch.agent.009 |
| lb-4040340e19 | agent.py:1207-1214 | py.agent-query-entry |
| lb-274fb48e80 | agent.py:1228-1235 | ch.agent.010 |
| lb-8554148f17 | agent.py:1566-1574 | ch.agent.011 |
| lb-7b2d43cee6 | agent.py:6048-6056 | ch.agent.012 |

All 6 ranges include the SG2 note itself (the note sits in the block's tail lines); deletion must keep those note lines.

## holds (6) — boundary, not judgement

- `config.py:25-29`, `:55-62`, `:70-76` — range tails include normal bilingual section headers / a Chinese field comment (`# Redis configuration / # Redis 配置`, `# Model configuration / # 模型配置`, `# 若设置，将优先于基于 tier 的选择`).
- `tools/base.py:294-301` — tail is the bilingual clamp comment (`# Clamp to allowed min/max … / # 按允许的最小/最大值裁剪 …`).
- `bash_executor.py:142-147` — tail is a real code line `sandboxed=False, # Runs on the host …`.
- `python_wasi_executor.py:135-142` — tail is three real `ToolMetadata` assignments.

Re-cut (drop the last 1–2 lines) and these become rewrite/delete; the facts are already recorded in each record.

## provenance (git blame sample, 11 blocks)

- `ad5ec4c` 2026-12-01 “docs: 新增 study-guide 学习笔记，源码补充中英双语导读注释” — base.py:210-215, events.py:72-77, mcp_client.py:51-58, text_formatter.py:77-82, context.py:24-29, mcp.py:34-40, agent.py:76-84.
- `425bf56` 2026-12-08 “docs(study-guide): 补齐 ch16–ch32 源码导读注释与 Zed 联动导读页” — completions.py:115-120, file_ops.py:1449-1454, bash_executor.py:230-235, session_file.py:99-104.

All sampled blocks trace to the two study-guide doc commits, not to feature commits.

## notes / method

- Manifest `fingerprint_sha256` / `bytes` do not match `sha256("\n".join(lines))` (off by exactly the line count — the scan included each line's trailing newline). Values are copied verbatim from the manifest rather than recomputed.
- Every block line was verified with Python's `tokenize`: all 113 ranges consist of COMMENT tokens, so none is docstring/string content. The two ranges that include code lines (`bash_executor:147`, `python_wasi_executor:140-142`) carry inline comments and are held.
- `rewrite` is high because these 导读/跳过 blocks are unusually dense: almost every one states at least one checkable field/limit/mechanism (queue_max=1000, 6000-char cap, 64–2000 token bounds, 60/min deque, 8192 vs 10000 budget), so `delete` was reserved for blocks whose remainder after stripping reading instructions is empty or factually empty.
- Working tree already carries 48 SG2 notes; 9 sit inside/next to these blocks — 6 reuse, 2 rewrite with the note preserved (`api/tools.py:377-378`, `registry.py:244-246`), 1 rewrite where the note covers a different fact (`browser_use.py:122-123`).

## unresolved

1. `memory.py:39` — a `[CH08][★核心]` legacy block lives **inside** `_SYSTEM_PROMPT`'s triple-quoted string (lines 35-…). It is not in the manifest (the scanner skips string content) and cannot be deleted as a comment: it is currently sent to the model as part of the extraction prompt.
2. `agent.py` — the special-protection case (legacy blocks flanking the bilingual module docstring) is already gone from the working tree; `git show HEAD:…` still has them at HEAD lines 1-7 and 13-19, but the manifest (scanned from the working tree) has no entries for them, so they could not be classified here.
3. Six boundary holds above need a re-cut before deletion.
4. Three legacy claims conflict with current code and were corrected in `facts` rather than copied: `completions.py:123-128` (“agent 入口多一档、查不到沿用中档” — actually 3 tiers, falls back to SMALL), `providers/__init__.py:368-371` (“流式不落缓存” — `manager.stream_complete` does read cache), `file_ops.py:805-808` (next station says `SandboxClient.file_edit` but the block sits in `file_list`).
