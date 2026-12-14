# B6.rewrite.dmn / 1 — SG2 批注草稿（daemon / degradation / policy）

范围（只读源码，未改任何 `.go`；只写本目录）：
`go/orchestrator/internal/{daemon,degradation,policy}/`

- 输入：`_work/reports/legacy-blocks.jsonl`（652 行）
- 过滤：`classification=='rewrite'` 且 path 命中上述三个目录
- 命中：**32** 块 / 8 文件 — daemon 21（claims 4、approvals 3、conn_handler 5、hub 5、dispatch_bridge 4）、degradation 7（manager 4、strategy 3）、policy 4（engine）

## 进度

| 项 | 值 |
|---|---|
| 目标块数 | 32 |
| 已写 draft | 32 |
| 源码核对通过 | 32 |
| 与 facts 冲突需改口径 | 0（均为「facts 未覆盖、代码多一层」，已在 note 记录） |

## 写法

- 每条 2–3 行，首行自带 `// [SG2:go6.<短名>]`，续行不再带 ID；实测最长一行 130 字符
- 首句＝做了什么 + 忽略会误判什么；续行只写条件、字段变形、静默后果、失败分支
- 不写「下一站 / 第几步 / 行号 / HTML 路径」；旧块里的 `→下一站` 信息改写为「跨边界字段与调用方向」，不保留导航句式
- daemon 批次一律保留条件与后果（身份来自鉴权、回复走 Temporal 信号、审批推送失败要把记录放回池子这一族的语义），不压成口号

## 核对到并补进注释的代码事实（facts 未写）

- approvals：`CancelByConn` 单键读/解析失败 `continue`、`Del` 错误被忽略，返回列表可能含实际未删的单
- claims：`ExtendClaim` 对已消失的键返回 0 且不报错（续租「成功」但无人持锁）；续期长度用网关侧 `claimTTL`
- conn_handler：`released, _ :=` 丢弃释放错误；ping 写失败直接终止读循环；完成事件受 `isInitialized` 门控、载荷解析失败则不发
- dispatch_bridge：Stream `MaxLen=10000` 近似裁剪；坏载荷同样 ACK；`h.Dispatch` 错误只落日志
- hub：`pendingMetaTTL=90s`；合并时 `ConnID` 无条件覆盖；`WorkflowID` 超 256 字节静默跳过；`HandleProgress` 续租失败即短路
- degradation：健康循环依赖 `*DefaultStrategy` 类型断言（非默认策略整段空转）；`Stop` 关闭的 `stopCh` 不重建，再 `Start` 的循环立即退出；阈值字段 `degradationThreshold=2` 从未被读
- policy：`enabled = Enabled && Mode != off`；加载失败置 `enabled=false`（除 fail-closed）；缓存键只用 `input.Mode`、不含配置模式，dry-run 改写结果会被缓存 5 分钟；紧急开关落点是 dry-run 而非 off

## 文件

- `1/draft.jsonl` — 32 行，逐块 `block_id / note_id / lines / source_checked / note`
- `1/PROGRESS.md` — 本文件

## 未解决项

- 无阻塞项。报告里 `start/end` 行号与实际行号有偏移（如 claims.go 的块报 56–59，实际 44–49），本次以 `first` 文本定位核对，注释不引用行号，故不影响产出。
