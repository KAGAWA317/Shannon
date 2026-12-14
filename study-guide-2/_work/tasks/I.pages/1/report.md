# 独立审校 I · 7 个模块页 + 书章索引

范围：`01-architecture/`、`03-gateway/`、`04-orchestrator/`、`07-agent-core/`、`08-llm-service/`、`09-cross-cutting/`、`10-tradeoffs/`、`11-book-index/`。
方法：先读源码复现机制，再对照页面正文。8 个页面共 72 个 `data-path/data-line` 落点，已全部用脚本解析并与源码逐条比对；其中 7 个页面有 step，另按每页 ≥3 处抽查正文里**手写**的 `路径:行号`。`11-book-index` 没有 step，改为核 87 条「依据」里的 `路径::符号` 与 44 条站内链接（文件 + 锚点）。
约束：只读。未修改源码、页面、`content/pages/*.json`；产物只在本目录。

## 逐页结论

| 页面 | 结论 | 一句话理由 |
|---|---|---|
| 01-architecture | PASS | 三个 step 的 6 个落点（registry.go:113/115、agent.py:1199/1201、service.go:1214/1216）都指向该步讨论的语句；端口表、对象表逐项对得上源码。仅两处措辞过强（I.pages-01/02），不影响事实主干。 |
| 03-gateway | REWORK | 路由层数、五层顺序、限流/幂等/校验/失败映射逐条核实无误，但「跳过鉴权」那一节把触发条件写成「非空」，实际是严格等于 `1`（I.pages-03，major）；另有「网关不生产事件」的绝对断言被同进程的评审 handler 反证（I.pages-04）。 |
| 04-orchestrator | PASS | 6 个落点全部命中；装配表、启动顺序、`labels.workflow` 优先、`taskID` 与 `task_id` 的分工都对。两处说明性错误是局部的：写队列不是每 Worker 一份（I.pages-05）、Temporal 客户端是无限重试而非「建不起来」（I.pages-06）。 |
| 07-agent-core | PASS | 四个出口的顺序与条件、四道闸的默认值（4096/10rps/30s/20 样本/0.5/30s）、流式无 enforcer、`usage_metrics` 伪 ToolResult 全部对上。三处小偏差：`tx.send` 数量、一个落点落在日志行、工具名三级别名（I.pages-07/08/09）。 |
| 08-llm-service | PASS | 16 个工具类、3/5/60000 与 20/25/300000、两条正则兜底、伪 assistant+user 两条消息、provider 三级覆盖、计价折扣、无请求级超时——逐条与源码一致。只有 `use_preset_tools` 这个例外没写（I.pages-10）。 |
| 09-cross-cutting | REWORK | 八条线的书写/读/丢/恢复都成立，队列容量、索引、`ON CONFLICT`、`GetVersion` 闸门、记忆 10 条截断均核实；但「超时、重试」表把 router 的重试写成 1 次/不重试，实际分解是 60s/3 次、策略推荐 10s/2 次（I.pages-11，major）——这张表正是用来判断「谁在重跑」的。 |
| 10-tradeoffs | REWORK | 十五处取舍的机制本身大多读得对（0.0000005 兜底费率、`Success` 不参与判定、needsTools 三份、四份预算账本），但正文里 6 处手写行号有 5 处随源码漂移了 4–22 行（I.pages-12，major），而这段行号正是页面自己承诺的「Zed 不可用时手动定位」入口；另有两处归属写错（I.pages-13/14）。 |
| 11-book-index | PASS | 45 章行数与「32 有直接实现 / 12 部分对应 / 0 / 0 / 1 仓库范围外」完全对得上；87 条 `路径::符号` 全部文件存在、符号存在；44 条站内链接全部命中文件与 `#sN` 锚点；抽样核 Ch01/02/43/44/45 的机制描述均属实。 |

判定口径：`PASS` = 事实主干成立，遗留问题都是局部措辞或单一落点，可带着 issue 修；`REWORK` = 至少一条 major（读者会据此得出错误结论或走错位置）。没有页面达到 `BLOCKED`（关键实现都读到了，产物齐全）。

## 问题清单（14 条，1 行 1 条见 `issues.jsonl`）

| id | 级别 | 页面 | 位置 | 一句话 |
|---|---|---|---|---|
| I.pages-01 | minor | 01 | s1 | 「改成字符串别名注册就断」过强：同文件 125–137 行就是别名注册，对侧用同名常量，能匹配 |
| I.pages-02 | minor | 01 | 表/图 | 标题「两个共享存储」与配图里的 Qdrant 不一致，表里也没有 Qdrant 行 |
| I.pages-03 | **major** | 03 | skip-auth callout | 触发条件是 `== "1"` 不是「非空」；`true`/`0` 都不跳过，标题的「锁死」只对 `1` 成立 |
| I.pages-04 | minor | 03 | 「这一层不做什么」 | 评审 handler 会 XADD 事件（review.go:356），且持有 llm-service HTTP 客户端 |
| I.pages-05 | minor | 04 | s2 | 「写队列不跨 Worker 共享」反了：QueueWrite 是全局 db.Client 的 1000 容量队列 |
| I.pages-06 | minor | 04 | 装配表 Temporal 行 | Dial 无限重试不退出；就绪前 SubmitTask 返回 Unavailable→500，不是「建不起来」 |
| I.pages-07 | minor | 07 | s6 | 「三处 tx.send」实为 8 处（3 帧 + 5 个错误/收尾帧），都写成 `let _ =` |
| I.pages-08 | minor | 07 | s1 | 按钮落在 1250 的日志行，判据在 1248 |
| I.pages-09 | minor | 07 | s2 after | 工具名有 `tool`/`tool_name`/`name` 三级别名，只写「缺 tool」会误判 |
| I.pages-10 | minor | 08 | 白名单段 | `use_preset_tools=true` 时 `[]` 也会继承 preset，不是「只有 [] 才是不给」 |
| I.pages-11 | **major** | 09 | 超时重试表 | router 分解 60s/3 次、策略推荐 10s/2 次，不是「—/1/不重试」 |
| I.pages-12 | **major** | 10 | 正文 6 处行号 | 5 处漂移 4–22 行（1059→1064、502→480、961→969、475→453、363→368、529→525） |
| I.pages-13 | minor | 10 | 第一节 | needsTools 三份并非逐字相同（router 多 rolePresent 重置）；0.3 属于 isSimpleTask 不属于 needsTools |
| I.pages-14 | minor | 10 | s2 | 落点 131 是 ToolExecutions，`Success: true` 在 127 |

## 已核实、未成问题的重点（供复核对照）

- **03**：`POST /api/v1/tasks` 五层顺序、`/tasks/{id}` 三层、`control-state` 带限流、`timeline` 仅 tracing+auth、`corsMiddleware(mux)` 最外层、OPTIONS 提前 200 不计限流、13 家 provider/4 档策略/1..50/1..20、40MB、`X-Workflow-ID` 未在 CORS expose 列表。
- **07**：四个出口互斥且顺序固定、空数组也进第一支、`available_tools` 空列表 fail-open、`latency_ms: 100` 三处、`max_tokens` 16384 与 `temperature 0.7`、流式 128 通道与 600 秒消费超时、HTTP 客户端 30 秒、compose `LLM_TIMEOUT_SECONDS=360`。
- **08**：16 类清单、`rglob` 发现函数无调用点、流式无 function_call 解析、`forced_tool_calls`+stream→400、stop_reason 四值且不进响应、串行 await 无 gather、计价 10%/125%/200% 与 50%/75%、`selection_strategy.timeout_seconds` 无人读、Anthropic 构造不传 timeout。
- **09**：persistCh 400 / QueueWrite 1000+10 worker、`event_logs` 部分唯一索引与 `ON CONFLICT (workflow_id) DO UPDATE`、Publish 的 256/24h 与 `notifications:global`、五个关键事件类型、`watchAndPersist` 5 分钟/12 次、`status NOT IN ('COMPLETED','FAILED')` 漏掉 CANCELLED、记忆三路合并与 10 条截断、`GetRecentHistory` 前已有 `AddMessage`。
- **11**：45 章与统计完全一致；`path::Symbol` 87 条全部命中；44 条链接全部有效（无假锚点）。

## 未解决项 / 限制

- 运行期行为一律未验证（未跑服务、未调模型）：`tokio` 任务存活时长、reqwest 流式超时是否逐步生效、多副本 session 覆盖频率、四份预算账本的实际偏差、幂等并发是否双放行。页面自己已把这几点标成「未核实」，本次复核同意这些标注，不据此扣分。
- `11-book-index` 的「另 N 条」是软计数（取证时未展示的条目数），离线无法核对，未计入问题。
- 页面 HTML 与 `content/pages/*.json` 一致（同一段文字、同一组 data-line），问题定位到 JSON 源即可复现。
