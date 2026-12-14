# SUMMARY — C.bookindex.p1（原书第 1–15 章本地实现对应表）

任务 ID：C.bookindex.p1 ｜ 角色 C ｜ 尝试 1 ｜ 2026-12-12
产物：`rows.jsonl`（15 行，章号 1–15 连续唯一）

## 方法与证据强度

1. 先读 `study-guide-2/_work/tasks/` 下六个 C 组 SUMMARY.md（gateway / orchestrator / workflows / activities / rust / python）作为线索，不直接引用其结论。
2. 每章用 `rg` 搜关键词（mcp、skill、hook、context、memory、session、plan、reflect、cot、dag、swarm、react、tool 等），再**逐个打开命中文件**确认符号与语句。
3. `rows.jsonl` 共 55 条 evidence，全部经脚本校验：路径存在、符号能在文件中匹配（0 失败）。
4. 行号一律不写进 evidence（brief §4：行号只作参考），定位靠「路径 + 类型/函数/方法」。

## 分类计数

| 分类 | 数量 | 章节 |
|---|---|---|
| direct | 13 | 01,02,03,05,07,08,09,10,11,12,13,14,15 |
| partial | 2 | 04,06 |
| concept | 0 | — |
| not_found | 0 | — |
| out_of_scope | 0 | — |

## 每章一句结论

1. **Agent 的本质（direct）** — 一个 Agent 调用被拆成 Go `ExecuteAgent` → Rust gRPC → Python `/agent/query` 三段，模型、工具、循环、预算四要素齐全，但没有独立的 Agent 运行时对象。
2. **ReAct 循环（direct）** — `patterns/react.go::ReactLoop` 把每轮拆成 REASON、ACT 两次独立 Activity，观测只保留最近窗口；没有 token 预算硬停止。
3. **工具调用基础（direct）** — Python `Tool.get_schema` + `ToolRegistry` 生成并筛选 OpenAI function schema，`/agent/query` 循环执行并把结果回填；Rust 只是可选执行器。
4. **MCP 协议详解（partial）** — 只有 HTTP 无状态代理（POST `{function,args}`），没有 JSON-RPC、能力协商与工具发现；schema 被压缩且 `dangerous` 恒 false。
5. **Skills 技能系统（direct）** — 单文件 Markdown + YAML frontmatter，启动时全量加载进 registry，提交时整篇写进 `context.system_prompt`；无渐进式披露。
6. **Hooks 与事件系统（partial）** — 事件流（Redis Stream → SSE）是真实实现；Hooks 缺席，只有任务级 OPA/Rego 策略门，看不到工具名。
7. **上下文工程（direct）** — 提交时按 5–200 条裁历史，ReAct 每轮现拼 `reasonContext`，超阈值走压缩 activity；估算用字节/4 而非真实分词。
8. **记忆架构（direct）** — `FetchHierarchicalMemory` 合并 recent/semantic/summary 三源并硬截前 10 条；另有 agent 记忆与三元组提取写 Markdown。
9. **多轮对话设计（direct）** — Redis Session 存 History/Context/AgentStates，提交取最近 N 条拼 query，结束追加本轮消息并累计 token；无指代消解。
10. **Planning 模式（direct）** — Python 一次 LLM 调用产出 subtasks/execution_strategy/concurrency_limit，Go 只解码并挂到 `PreplannedDecomposition`，无二次校验。
11. **Reflection 模式（direct）** — `ReflectOnResult` 先本地打分再带反馈重写；`MaxRetries` 数的是评估轮次，实际重写最多 N-1 次。
12. **Chain-of-Thought（direct）** — 靠一段模板要求模型按箭头分步，再用字符串解析步骤；不调用 reasoning 接口，置信度是本地启发式。
13. **编排基础（direct）** — 编排单元是 Temporal workflow：`OrchestratorWorkflow` 四段早路由后分解、按 mode 选策略 workflow，状态经 `GetTaskStatus` 读回。
14. **DAG 工作流（direct）** — `DAGWorkflow` 依赖检测 + 环校验，有依赖强制 hybrid，无依赖才按 execution_strategy 选 parallel/sequential。
15. **Swarm 模式（direct）** — `SwarmWorkflow` 是 Lead 事件循环，`AgentLoop` 是 Worker 的 ReAct 子 workflow，靠 Redis 信箱与工作区共享中间结果。

## 未解决项 / 复核提示

1. **第 4 章口径**：本地 MCP 与规范差异大（无 `initialize`/`tools/list`/JSON-RPC id），只能算 partial。若原书章节重点是协议字段而非「接外部工具」，本地没有对应实现。
2. **第 6 章 Hooks**：全仓未发现用户可注册的 PreToolUse/PostToolUse 脚本钩子；`policy/engine.go` 只是形似。`desktop/` 下若另有 hook UI，属仓库外的桌面产品，未纳入。
3. **第 10 章工具名断链**：依据是 Go 发 `"tools"`、Python `AgentQuery` 只声明 `allowed_tools`（Pydantic 默认忽略多余键）。若 Python 其他层做了别名映射，需再核；本条置信 medium。
4. **第 5 章 swarm 路径**：`build_agent_messages` 不读 `context.system_prompt`，所以带技能的请求被路由到 swarm 后正文不生效；`/agent/query` 路径仍生效。
5. 未检索 `desktop/`、`clients/`、`deploy/` 的业务实现（桌面/客户端/部署，属 out_of_scope）。
6. evidence 不含行号；最终定位由工具按文件内容重算。

## 复验方法

```bash
cd /d/F/ZedProjects/Shannon
python - <<'PY'
import json,io,os
rows=[json.loads(l) for l in io.open('study-guide-2/_work/tasks/C.bookindex.p1/1/rows.jsonl',encoding='utf-8') if l.strip()]
assert [r['chapter'] for r in rows]==list(range(1,16))
for r in rows:
    for ev in r['evidence']:
        p,sym=ev.split('::',1)
        assert os.path.isfile(p), ev
        assert sym.split('.')[-1] in io.open(p,encoding='utf-8',errors='replace').read(), ev
print('ok', len(rows), sum(len(r['evidence']) for r in rows))
PY
```
