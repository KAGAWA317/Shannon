# I.review.modules-b — 审校报告

审校对象：07-agent-core、08-llm-service、09-cross-cutting、10-tradeoffs、11-book-index 五页及其内容源（content/pages/07-11.json、targets.json、notes.json）。
角色：I 组独立审校，未参与编写。只写本目录；未改源码/页面；未做 Git 写；未启服务。

## 统计

- 站点页面数：18（check-html ok=true）
- 入口按钮总数：180（每步 2 个，共 90 步）
- 双入口对数：90（note/code 均能解析；targets-report 98 个目标全部命中，notes 71 条全部命中，重复 0）
- 同行数：0（90 对 note/code 全部落在不同行）
- 断链数：0（对 07-11 页含锚点的 href 检查，bad=0；check-html errors=0）
- 问题分级：LOW 1、INFO 4；无 HIGH/MEDIUM
- check-html 的 3 条 warning 均为 NO_TARGET_ATTRS，落在 02-traces/index、11-book-index、站点首页这类导航页，属预期

## 逐页结论

| 页面 | 结论 | 依据 |
|---|---|---|
| 07-agent-core | PASS | s4 修正句与 grpc_server.rs Complex 分支、llm_client.rs allowed_tools 序列化一致；四出口、enforcer 四闸、流式独立函数、配置仅两项生效均与源码相符 |
| 08-llm-service | PASS | 流式分支不解析/不执行工具；query 的 mock 回退与 loop 的 503 不对称；16 类显式清单、discover_tools 无调用点、3/5/60000 与 20/25/300000 预算、四个 stop_reason 均核实 |
| 09-cross-cutting | PASS | 事件三写与两条回放路径、每订阅者 XRead、seq=0 被唯一索引吸收、400/1000 两组队列与满时相反策略、记忆三路合并截到 10 条均核实 |
| 10-tradeoffs | REWORK（LOW） | 15 条取舍与 E.tradeoffs 15 项一一对应，两条 judgment=inference 均带「看起来」与「没有运行验证」；但「没有执行超时与重试策略」漏掉 research 子流程 45 分钟上限（见 I-10-001） |
| 11-book-index | PASS | 45 章 01-45 唯一无缺；分类 32/12/0/0/1 与页内统计一致；依据列非空；链接与锚点全部可解析 |

## 重点复核

1. **07 s4**：Complex 分支只以 session_context.history 建 context，role/system_prompt/max_tokens/model_tier 确实到不了 Python；工具白名单仍由 available_tools → tools_option → query_agent 的 allowed_tools 字段传下去。修正句成立。
2. **08 流式分支**：`if query.stream:` 内只有一次 stream_completion 与事件写出，没有 function_call 解析、没有工具执行、没有结果回灌。
3. **09 事件三写与回放**：Publish 三处写入（workflow 流、终结事件全局通知流、落库队列）与 ReplayFromStreamID/ReplaySince、0-0 全量回放均已核对。
4. **10 inference 限定**：T-001（提交即返回/状态映射）与 T-006（四份预算账本）都写成「看起来……」，并各自补「没有运行验证」；T-013 的并发幂等判断另用「我的判断是」限定。
5. **11 45 章**：脚本核对 rows=45、unique=45、dups=0、missing=0；分类计数与页面声明一致。

## 未解决

- 09 的暂停/取消与超时表只做了页面级抽查，本轮未逐语句复读 PauseTask/CancelTask/SignalHandler。
- 10 的「四份预算账本」「两个同键请求并发都放行」属页面自标的推断，未做运行验证。
- Rust 无工具链，流式取消与 tokio 任务存活时间只能读代码形状。
