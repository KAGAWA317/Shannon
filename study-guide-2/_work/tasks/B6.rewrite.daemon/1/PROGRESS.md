# B6.rewrite.daemon / 1 — SG2 批注草稿（daemon 及周边）

范围（只读源码，不改任何 `.go`；只写本目录）：
`go/orchestrator/internal/{daemon,degradation,policy,tracing,interceptors,server,agents,db,httpapi}/`、
`go/orchestrator/internal/workflows/{agent_workflow.go,agent_selection.go}`、`go/orchestrator/cmd/gateway/`

- 输入：`_work/reports/legacy-blocks.jsonl`（647 行）
- 过滤：`classification=='rewrite'` 且 path 命中上述目录
- 命中：**74** 块 / 19 文件（daemon 18、gateway 12、degradation 7、policy 4、tracing 5、interceptors 4、server 4、agents 2、db 2、httpapi 4、workflows 9）

## 进度

| 项 | 值 |
|---|---|
| 目标块数 | 74 |
| 已写 draft | (更新中) |
| 源码核对通过 | (更新中) |
| note 说明（facts 与代码不符/需修正） | (更新中) |

## 写法约束（brief §5–§7）

- 每条 2–3 行，首行自带 `[SG2:go6.xxx]`，续行不再带 ID
- 首句＝做了什么 + 忽略会误判什么；续行只写条件、字段变形、静默后果、失败分支
- ≤230 字符/条；不写「下一站/第几步/旧行号/HTML 路径」；不用套话
- facts 与当前源码冲突时以代码为准，note 里写明

## 文件

- `1/draft.jsonl` — 逐条 append 的草稿
- `1/PROGRESS.md` — 本文件

## 未解决项

（收尾时汇总）
