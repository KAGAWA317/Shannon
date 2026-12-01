# BRIEF_COMMON — Shannon 架构妥协面试手册 · 所有子代理必读

## 0. 你是谁、在哪
你是本次 HTML 面试手册流水线里的一个子代理。仓库根：`/Users/kristifler/IdeaProjects/Shannon`。
产出目录（可写）：`/Users/kristifler/IdeaProjects/Shannon/study-guide/interview-build/`。

## 1. 硬红线（违反即整份作废）
1. **仓库源码严格只读**。禁止修改任何 `.go` / `.py` / `.rs` / `.yaml` / `.proto` / `.sql` / 配置文件；禁止修改 `study-guide/ch*.html`、`study-guide/index.html`、`study-guide/build/` 下任何已有文件。你只能写本 brief 指派给你的那个路径。
2. **不许编造**。函数名、行号、字段名、返回结构必须来自你亲自读到的源码。行号 = `sed -n '<N>p' <file>` 出来的那一行，必须和 `anchor_text` 逐字一致（去掉首尾空白后）。
3. **只抓大鱼**。收录门槛：如果照抄到自己项目、或在面试里脱口而出，面试官会立刻皱眉追问的**架构设计妥协 / 大模型协议简化 / 可靠性漏洞 / 安全与隔离断层**。
   以下一律不收：环境变量默认值差 1、日志少打字段、命名不统一、死代码、注释没清理、前端 UI 字段对不上、某个 if 少判一个 nil、单测覆盖不足。这些是维护级小毛病，面试不考。
4. **说人话**。禁用以下谜语式压缩黑话（出现即返工）：
   `三态坍缩`、`读模型`、`真源`、`语义流失`、`把布尔当三态用`、`降级成文本`、`省了重试丢了语义`、`视图漂移`、`坍缩`、`投影`（作为名词指代数据副本时）、`收敛`（用于描述对话流程时）、`幂等语义缺失`、`协议裸奔`、`伪协议`、`对齐`（作为动词糊弄时）、`赋能`、`闭环`（作为形容词时）、`心智`、`骨架化`。
   必须写完整因果句，主语和因果摊开。反例/正例：
   - ❌「终态靠外部 goroutine 轮询补写，退避 12 次静默 return，读模型永久悬空。」
   - ✅「Shannon 提交任务后，会在网关进程里顺手起一个后台 goroutine，隔一会儿去问一次 Temporal 这个任务跑完没有，跑完了再把结果写回 Postgres。问题是只要这个进程重启，或者中间连续查失败几次，这个后台协程就悄悄退出了。结果 Temporal 里任务早就成功，数据库里的状态却永远停在 RUNNING。」
5. **不要 DSML / 不要伪工具标记**。用正常的工具调用。不要在正文里输出 `<|DSML|`、`<tool_calls>` 这类字符串。

## 2. 事实来源（按优先级）
1. `study-guide/build/facts/GLOBAL_FACTS.md` —— 已有 20 条跨章事实，含 file:line。**先读它**，很多条目直接可用，但你仍须自己 `sed -n` 复核行号。
2. `study-guide/build/facts/ch01_facts.md` … `ch12_facts.md` —— 12 章事实笔记，共约 200KB，覆盖架构、编排、Agent 循环、工具、上下文、流式、预算、安全。按关键词 grep 定位后再读原文。
3. 源码本身（最高权威）。源码里已有大量 `[CHxx][★核心]` / `[CHxx][!坑点]` 注释块，是前一轮研读留下的，直接指向问题点 —— 但注释里的判断你也要对着代码确认一遍。

## 3. 已确认存在的候选线索（供你起手，不是结论）
- 状态三分：Temporal 持事件历史；Postgres 持业务事实（task_executions / agent_executions / tool_executions / token_usage / event_logs）；Redis 持流式事件与临时 blob（`shannon:workflow:events:<id>` + `:seq`，TTL 24h/48h，见 `go/orchestrator/internal/streaming/manager.go:166,172,513,514`）。
- `go/orchestrator/internal/workflows/patterns/react.go`：停止条件只有 `MaxIterations` 与 `shouldStopReactLoop`；`areSimilar` 是词重叠启发式（约 :927-971）。
- `go/orchestrator/internal/workflows/patterns/chain_of_thought.go:225`：`parseReasoningSteps` 按硬编码分隔符切分；`extractFinalAnswer` 找 `Therefore:`。
- `go/orchestrator/internal/workflows/patterns/reflection.go`：质量分来自 EvaluateResult activity，关闭时回 0.5。
- `python/llm-service/llm_service/mcp_client.py`：httpx POST `{function, args}`，无 JSON-RPC envelope、无 id 对账、无握手。
- `python/llm-service/llm_service/tools/base.py:194-201`：限流是 sleep 不是拒绝；:248-320 参数强转 clamp 且不回告模型。
- `go/orchestrator/internal/activities/agent.go`：工具轮次整包在 Activity 内。
- `go/orchestrator/internal/policy/engine.go`：OPA 策略拒绝的错误形状。

## 4. 输出格式（Wave 1 专用）
写一个 JSON 文件到 `study-guide/interview-build/findings/domain_<X>.json`，结构：

```json
{
  "domain": "A",
  "domain_title": "任务编排与状态持久化",
  "items": [
    {
      "id": "A1",
      "title_zh": "一句话大白话红线（祈使句，20-40 字，例如：不要把工具返回的结果拼成普通文本塞进 user 消息）",
      "severity": "面试必考",
      "shannon_what": "Shannon 实际怎么做的。150-300 字，纯白话完整因果句，含具体函数名/字段名。",
      "shannon_why": "当年为什么这么妥协。40-100 字，要具体（例如：为了让整轮工具调用落在一个 Activity 里有统一超时和重试）。",
      "anchors": [
        {"path": "go/orchestrator/internal/workflows/patterns/react.go", "line": 612,
         "anchor_text": "该行去掉首尾空白后的逐字内容", "what": "这一行证明了什么"}
      ],
      "risk": "照抄到线上的严重后果。100-200 字，要具体到用户能感知的现象。",
      "interview_probes": ["面试官会立刻追问的尖锐问题1", "问题2"],
      "standard_what": "业界正规实现要点。100-250 字，点名具体规范/协议/开源实现（OpenAI tool_calls、Anthropic tool_result、JSON-RPC 2.0、MCP spec、Temporal activity 幂等键等）。",
      "compare_rows": [
        ["对比维度", "Shannon 的做法", "业界正规做法"],
        ["...", "...", "..."]
      ],
      "code_lang": "go",
      "code_hint": "这份参考代码要实现什么，3-5 条要点",
      "json_contrast": "如果本条核心是协议差异，给出要对照的两段 JSON 各是什么；否则空字符串",
      "talking_points": ["面试口语第1句（先肯定场景/初衷）", "第2句（点出问题根因）", "第3句", "第4句（给出自己的改造方案）"]
    }
  ]
}
```

要求：
- `anchors` 至少 2 个、最多 4 个，必须是**不同位置**（不同文件或不同函数），且都是代码行（不能是纯注释行、空行、`}`）。
- `anchor_text` 必须与源码该行逐字一致（我会用脚本核对，不一致直接打回）。
- `compare_rows` 3-5 行（含表头）。
- `talking_points` 3-5 条，每条 20-60 字，口语，不要书面语。
- 每位子代理产出 **2-4 条**，宁缺毋滥。总数必须落在 15-22 之间，所以域内条目少的域给 2 条，多的给 4 条。

## 5. 写完后
在最终回复里只输出一份极简清单：条目 id、标题、anchor 数量、涉及主文件。不要贴 JSON 全文。
如果某个候选线索经核查不成立，在回复里用一行说明「X 不成立：实际代码是 ……」，不要硬凑。
