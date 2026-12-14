# I.special8 独立复核摘要（快照 B8 92a625ce）

结论：**REWORK**。整改项集中在批注绑定（12 组 Doc 附着 + 1 处 Rust 文档段被切开）与 2 处旧块残留正文；
受保护文件里的旧标记与本任务无关的字符串内同形标记均**不得按注释清理**。

## 1. 两次引入提交的域外范围（config / protos / migrations）

- `ad5ec4c`：配置 10 块（`config/shannon.yaml` 8、`config/features.yaml` 2）。
- `425bf56`：迁移 SQL 11 块（`003_authentication.sql` 6、`004_event_logs.sql` 5）、proto 5 块（`orchestrator.proto`）。
- 合计 **26 块 / 26 个标记行 / 5 文件**，逐行 blame 全部落在两次提交；均为 `══` 围栏包住的纯注释块，
  边界内无代码、无原有普通注释、无 YAML 块标量 / SQL `$$` 函数体 / proto 字符串混入。
- 目前一块未删（0/26）。语法上可整块分离，但文件属配置、协议、迁移，**无写入权限** → 全部 `hold`，
  只登记不处置；事实若进指南，应在 Go 消费侧用 SG2 复核表述。
- `config/shannon.yaml` 32-38 块内部自相矛盾（第 1/2 条、第 3/4 条重复且说法相反），
  任何事实复用前必须先复核，不能原样搬。

## 2. 9 个字符串内标记（与注释分开）

- 4 个 Go：`session.go:279`、`supervisor_memory.go:390/404`、`event_log.go:52`，均在原始字符串的 SQL 内
  （token 区间 277-287 / 387-414 / 47-59），是 SQL 块注释文字，不是 Go 注释。
- 5 个 Python：`api/memory.py:32`（`_SYSTEM_PROMPT`，28-68）、`roles/swarm/lead_protocol.py:535/543/553`
  （`LEAD_SYSTEM_PROMPT`，26-685）、`tools/builtin/file_ops.py:3`（模块 docstring，1-11）。
- 判定 `not_legacy`（误报）：删除即改运行时 SQL 文本或发给模型的 system prompt；
  prompt 内为中文教学文字，属既存行为内容，另立所有者评审项，不能走注释清理。

## 3. 批注绑定（Go / Python / Rust）

- Go 621 行 SG2 全部是真实注释，776 个 ID 全仓唯一；无一处落在 import 括号内，无 `func` Doc、无 `//go:` 邻接。
- 但 **12 组被 go/parser 认作声明 Doc**：
  - 6 组直接在 `package` 与 `import (` 之间，成为 import GenDecl 的 Doc（skills.go、agent_selection.go、
    middleware_approval.go、tree_of_thoughts.go、persistence_helpers.go、strategies/types.go）；
  - 6 组追加在原双语文档注释之后、`type/const` 之前（skills/models.go、control/signals.go ×2、
    strategies/types.go ×3），`go doc` 会输出 `[SG2:…]` 教学文字。
  - 另 1 组（research.go 5640）在函数内局部 `var` 上方，不产生 Doc 输出，判通过。
- Python 95 条 SG2 全为 COMMENT token；装饰器上方 0、装饰器与目标之间 0、括号续行 0、shebang/coding 邻接 0。
- Rust 60 条中 1 条（llm_client.rs:479）插在 `///` 文档段中间，切开原文档；语符合法但不合 §7.1 位置规则。

## 4. 额外发现（python 域，供主代理排期）

- `api/agent.py:1287-1292` 与 `5852-5856`：旧块标记行已删，正文与闭合围栏残留，其下已有新 SG2 重复同一事实
  （只插未删）。需按 §7.3 先核对承接再单批删除。
- 56 个 Go 注释组内含 2–8 个 SG2 首行（无空行分隔），内容包括一个 Doc 附着组；建议分隔并随 Doc 项一并外移。

## 5. 产物与复验

- `review.jsonl`：55 项（hold 26、not_legacy 9、rework 15、pass/observation 见文件）。
- 证据脚本与原始数据均在本目录：`scan1.py`、`gobind.go/json`、`pybind.py/json`、`stringspans.py`、
  `scan4.py`/`outside-blocks.json`、`scan5.py`、`scan6.py`/`provenance.json`、`godepth.go`、`pydepth.py`、
  `rustbind.json`、`orphans.json`。
- 本任务只读源码，未改任何业务文件、未跑服务、未做 Git 写操作。
