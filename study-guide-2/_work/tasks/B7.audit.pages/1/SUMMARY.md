# B7 · 18 个导读页 · zed:// 链接与锚点审计（只读）

审计对象是磁盘上已构建的 18 个 HTML（`study-guide-2/<module>/*.html`，没有 `site/` 目录，build 直接写进模块目录），以及 `content/pages/*.json` 的步骤引用。

每个 `a[data-path][data-line]` 按 `assets/guide.js::encodeZedPath()` 复算成 `zed://file/D:/F/ZedProjects/Shannon/<逐段百分号编码路径>:<line>:<col>`；`data-col` 未写入，`guide.js` 回落为 1。行号边界对**当前源码**校验，并与 `_work/targets-report.json`（构建时的定位快照）比对。

| 页面 | 步骤 | zed:// 链接 | note 引用 | target 引用 | 页内锚点 | 其他链接 | 问题 |
|---|---:|---:|---:|---:|---:|---:|---:|
| index.html | 0 | 0 | 0 | 0 | 1 | 32 | 0 |
| 01-architecture/index.html | 3 | 6 | 3 | 3 | 11 | 27 | 2 |
| 02-traces/dag.html | 5 | 10 | 5 | 5 | 19 | 28 | 2 |
| 02-traces/research.html | 5 | 10 | 5 | 5 | 19 | 28 | 0 |
| 02-traces/simple-task.html | 29 | 58 | 29 | 29 | 120 | 30 | 4 |
| 02-traces/streaming.html | 5 | 10 | 5 | 5 | 19 | 27 | 2 |
| 02-traces/swarm.html | 3 | 6 | 3 | 3 | 11 | 28 | 0 |
| 02-traces/tools.html | 6 | 12 | 6 | 6 | 23 | 30 | 7 |
| 02-traces/index.html | 0 | 0 | 0 | 0 | 1 | 33 | 0 |
| 03-gateway/index.html | 6 | 12 | 6 | 6 | 23 | 26 | 0 |
| 04-orchestrator/index.html | 6 | 12 | 6 | 6 | 23 | 28 | 0 |
| 05-workflows/index.html | 6 | 12 | 6 | 6 | 23 | 28 | 0 |
| 06-activities/index.html | 6 | 12 | 6 | 6 | 23 | 29 | 0 |
| 07-agent-core/index.html | 6 | 12 | 6 | 6 | 23 | 25 | 0 |
| 08-llm-service/index.html | 6 | 12 | 6 | 6 | 23 | 27 | 11 |
| 09-cross-cutting/index.html | 6 | 12 | 6 | 6 | 23 | 27 | 0 |
| 10-tradeoffs/index.html | 3 | 6 | 3 | 3 | 11 | 25 | 0 |
| 11-book-index/index.html | 0 | 0 | 0 | 0 | 1 | 69 | 0 |
| **合计** | **101** | **202** | **101** | **101** | **397** | **547** | **28** |

## 结论

| 检查项 | 结果 |
|---|---:|
| 成品页面 / 内容源页面 | 18 / 18 |
| 步骤总数 | 101 |
| zed:// 链接总数（每步 2 个：批注 + 关键语句） | 202 |
| 死锚：note/target 不在清单里 | 0 |
| 死锚：note_id 在源码里找不到 `[SG2:...]` | 2 |
| 行号 / 列号越界 | 0 |
| 路径不存在（含解码后不是文件） | 0 |
| 百分号编码错误 / 解码不一致 | 0 |
| HTML data-line 与构建报告不符 | 0 |
| 行号在界内但内容已漂移（源码在构建后改动） | 26 |
| 页内锚点断链 | 0 |
| 站内/资源链接断链 | 0 |

引用到的源码文件 28 个；源码 `[SG2:*]` 唯一 ID 772 个，`notes.json` 157 条记录 / 132 个唯一 note_id，`targets.json` 171 条。

列号：`pages.py` 只写 `data-path` / `data-line`，**从不写 `data-col`**，`guide.js` 因此把 col 回落为 1 —— 202 条 URL 全部是 `:<line>:1`，不可能越界。构建报告里 `targets` 的 col 范围是 1–49，逐条都 ≤ 自身 `line_text` 长度+1，但这一列目前没有进入成品。

成品新鲜度：`02-traces/swarm.html`（+9 分钟） 的内容源比成品 HTML 新，正文已漂移（步骤与 target 引用仍一致，未造成链接问题），重建时会一并刷新。

> 说明：`_work/targets-report.json` 与 18 个 HTML 都生成于 12-13 14:33，之后 `dag.go`(14:42)、`agent.py`(15:52)、`tools.py`(16:53) 又被改过。行号仍落在文件内（无越界），但其中 26 个链接指向的行已经不是构建时的那一行；2 个批注锚点的 `[SG2:...]` 标记已随重写消失。重新构建前需要重跑 `verify-targets --strict` 刷新报告。


## 逐页明细

### 01-architecture/index.html

- `stale_line` s2: python/llm-service/llm_service/api/agent.py:1213 该行已不是构建时的内容
- `stale_line` s2: python/llm-service/llm_service/api/agent.py:1215 该行已不是构建时的内容

### 02-traces/dag.html

- `stale_line` s3: go/orchestrator/internal/workflows/strategies/dag.go:1216 该行已不是构建时的内容
- `stale_line` s3: go/orchestrator/internal/workflows/strategies/dag.go:1219 该行已不是构建时的内容

### 02-traces/simple-task.html

- `stale_line` s16: python/llm-service/llm_service/api/agent.py:1213 该行已不是构建时的内容
- `stale_line` s16: python/llm-service/llm_service/api/agent.py:1215 该行已不是构建时的内容
- `stale_line` response-consume: python/llm-service/llm_service/api/agent.py:2329 该行已不是构建时的内容
- `stale_line` response-consume: python/llm-service/llm_service/api/agent.py:2331 该行已不是构建时的内容

### 02-traces/streaming.html

- `stale_line` s3: python/llm-service/llm_service/api/agent.py:2123 该行已不是构建时的内容
- `stale_line` s3: python/llm-service/llm_service/api/agent.py:2137 该行已不是构建时的内容

### 02-traces/tools.html

- `note_not_in_source` s1: 源码里没有 [SG2:py.tool-source-explicit]
- `stale_line` s1: python/llm-service/llm_service/api/tools.py:377 该行已不是构建时的内容
- `stale_line` s1: python/llm-service/llm_service/api/tools.py:379 该行已不是构建时的内容
- `stale_line` s4: python/llm-service/llm_service/api/agent.py:2404 该行已不是构建时的内容
- `stale_line` s4: python/llm-service/llm_service/api/agent.py:2406 该行已不是构建时的内容
- `stale_line` s6: python/llm-service/llm_service/api/agent.py:2123 该行已不是构建时的内容
- `stale_line` s6: python/llm-service/llm_service/api/agent.py:2137 该行已不是构建时的内容

### 08-llm-service/index.html

- `note_not_in_source` s2: 源码里没有 [SG2:py.tool-source-explicit]
- `stale_line` s2: python/llm-service/llm_service/api/tools.py:377 该行已不是构建时的内容
- `stale_line` s2: python/llm-service/llm_service/api/tools.py:379 该行已不是构建时的内容
- `stale_line` s3: python/llm-service/llm_service/api/agent.py:2123 该行已不是构建时的内容
- `stale_line` s3: python/llm-service/llm_service/api/agent.py:2137 该行已不是构建时的内容
- `stale_line` s4: python/llm-service/llm_service/api/agent.py:2443 该行已不是构建时的内容
- `stale_line` s4: python/llm-service/llm_service/api/agent.py:2445 该行已不是构建时的内容
- `stale_line` s5: python/llm-service/llm_service/api/agent.py:2404 该行已不是构建时的内容
- `stale_line` s5: python/llm-service/llm_service/api/agent.py:2533 该行已不是构建时的内容
- `stale_line` s6: python/llm-service/llm_service/api/agent.py:4656 该行已不是构建时的内容
- `stale_line` s6: python/llm-service/llm_service/api/agent.py:4688 该行已不是构建时的内容


## 死锚清单（需要改内容源）

| 页面 | 步骤 | 类型 | ID | 路径:行 | 原因 |
|---|---|---|---|---|---|
| 02-traces/tools.html | s1 | note | `py.tool-source-explicit` | `python/llm-service/llm_service/api/tools.py:377` | 源码无 `[SG2:py.tool-source-explicit]` |
| 08-llm-service/index.html | s2 | note | `py.tool-source-explicit` | `python/llm-service/llm_service/api/tools.py:377` | 源码无 `[SG2:py.tool-source-explicit]` |

