# C.python.llm 进度（尝试 1）

任务：读透 Python llm-service：/agent/query 与 /agent/loop 的路由与循环、工具注册与执行、Provider 选择、用量与错误返回、流式差异。

## 规则
- 不改源码、不 Git 写、不启服务、不联网、不调真实模型 API。
- 只写 `study-guide-2/_work/tasks/C.python.llm/1/`。
- 边读边追加 findings.jsonl。

## 清单（已完成）
| 步骤 | 状态 |
|---|---|
| 建目录 + PROGRESS.md | 完成 |
| agent.py 结构测绘（路由/函数索引） | 完成 |
| agent_query 全函数（1258–3102） | 完成 |
| _execute_and_format_tools（3105–3769） | 完成 |
| AgentLoopTurn / AgentLoopStepRequest / AgentLoopStepResponse | 完成 |
| agent_loop_step（4693–4988） | 完成 |
| build_agent_messages / _build_multi_turn_messages | 完成 |
| tools/registry.py 全文 + api/tools.py startup 注册段 | 完成 |
| providers/__init__.py 全文 + providers/base.py | 完成 |
| llm_provider/manager.py（配置、complete、stream、_select_provider） | 完成 |
| llm_provider/base.py（TokenUsage、compute_token_cost、estimate_cost） | 完成 |
| config/models.yaml（tiers / selection / provider_settings / catalog / pricing） | 完成 |
| 流式差异（openai / anthropic 的 chunk 尾包） | 完成 |
| findings.jsonl：116 条，逐条脚本核对 snippet 命中行号 | 完成 |
| SUMMARY.md（含 6 个候选锚点） | 完成 |

## 产物
- `findings.jsonl` — 116 条证据，字段符合规定格式
- `SUMMARY.md` — 结论稿，末尾 6 个候选批注锚点
- `PROGRESS.md` — 本文件
