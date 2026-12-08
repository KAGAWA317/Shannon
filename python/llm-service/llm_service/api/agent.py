# ══════════════════════════════════════════════════════════════════
# [CH07][导读] 上下文在这里最后一次变形：system 拼好、历史拆成多轮、附件变成内容块、超长 query 被夹紧——之后就是 provider 的请求体。
#  1. 角色：/agent/query 的 prompt 组装处。技能的 system_prompt、ReAct 的观测、压缩的摘要、附件文本，全在这个函数里汇合。
#  2. 必看：1497 行的消息起点、1505 行的历史回灌、1532 行的 query 夹紧、1648 行的上下文追加。
#  3. 可跳过：1586 到 1616 的两张白名单表，照表扫一眼即可。
#  4. 上下游：上游是 Rust 的客户端（把 context 与 history 一起 POST 过来）；下游是 provider 的消息接口。
# ══════════════════════════════════════════════════════════════════
"""Agent API endpoints for HTTP communication with Agent-Core.

与 Agent-Core 进行 HTTP 通信的 Agent API 端点.
"""

# ══════════════════════════════════════════════════════════════════
# [CH03][导读] 全章主战场：白名单解析、schema 上送、工具循环、文本回灌都在这个文件里。
#  1. 角色：/agent/query 端点。它既是工具授权的裁决者（把 requested 解析成 effective 列表），也是工具调用的编排者（跑循环、格式化观察值、拼下一轮消息）。
#  2. 前置：读过 tools/base.py 的 schema 生成与 registry 的名字表；知道 OpenAI function calling 的消息形状。
#  3. 读完应能回答：模型到底收到几份工具定义？工具结果以什么身份回到对话里？循环什么时候停？
#  4. 去向：先看 1701-1786 的白名单解析，再看 1840-1863 的 tools 组装，最后看 2296-2433 的循环与消息拼接。
# ══════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════
# [CH05][导读] Python 侧根本没有「技能」这个概念——它只认 context 里的 system_prompt 这个通用键，技能能生效纯属蹭上了这条既有约定。
#  1. 角色：/agent/query 的 prompt 组装处，技能正文在这里从 context 里的一个字符串变成 messages[0] 的 system 内容；整个 llm_service 没有任何技能加载器或执行器。
#  2. 必看：agent_query（先看 context.system_prompt 有没有值，有就直接顶掉 role preset，没有才回落到 preset，再没有才用一句默认话；取到之后还要过一遍模板渲染）；render_system_prompt（定义在 roles/presets.py 但在这里被调用，只从 context.prompt_params 取值，取不到就把 ${...} 换成空串——技能正文里的 shell 变量与模板示例就这么被清空，而 Go 侧日志里的正文完好无损）；build_agent_messages（swarm 路径的 prompt 组装，从 body.role 与 SWARM_ROLE_PROMPTS 重建，完全不读 body.context 的 system_prompt，所以带 skill 的请求被路由到 swarm 后正文只躺在 context 里）。
#  3. 可跳过：从第一条 system 消息拼好之后到 agent_loop_step 之前——工具循环、结果聚合、interpretation 全在讲工具调用，system_prompt 早就定型，再没有一处会改写它。
#  4. 上下游：上游 handlers/task.go::applyTaskContextAndLabels（经 gRPC 与 Rust 原样透传）→ 本文件 → 下游 provider 请求（messages 直接发出去，Python 侧没有下一跳）。
# ══════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════
# [CH10][导读] 计划是在这个六千行文件的 decompose_task 端点里生成的：一个端点、一次 LLM 调用、一段 JSON 解析，没有任何启发式兜底。
#   1. 角色：/agent/decompose 的实现处。子任务怎么切、依赖怎么表达、并发上限多少、每个子任务预选哪些工具，全部在这里由模型决定；编排层只是照单执行。
#   2. 必看：DecompositionResponse（计划的形状与声明默认值）、decompose_task 里的工具池推导（5233 起）、LLM 调用参数（5815 起）、JSON 解析的三段兜底（5835 起）与整体失败（6096 起）。
#   3. 可跳过：5988-6036 的 research 专用回填（只对 force_research / deep_research_agent 生效）与 6038-6056 的 P2P produces/consumes 推导，普通任务走不到。
#   4. 上下游：上游是 Go 的 DecomposeTask activity（HTTP POST）；下游是 provider 的 generate_completion；同一份计划随后回到 Go，由 dag.go 变成 activity 列表。
# ══════════════════════════════════════════════════════════════════
import html
import logging
import os
from datetime import datetime, timezone
from difflib import SequenceMatcher
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

router = APIRouter()

# MAX_TEXT_PER_FILE / MAX_TEXT_TOTAL cap text-attachment payload sent to the
# LLM. Old values (100K/200K) were sized for 200K-context models — with
# 1M-context families now the default, a single long PDF transcript easily
# exceeds 100K chars and gets silently truncated. Promoted to module-level
# next to MAX_PROMPT_CHARS so the alignment invariant (MAX_TEXT_TOTAL <
# MAX_PROMPT_CHARS) is enforced once at module load instead of left as a
# human-maintained comment.
#
# MAX_TEXT_PER_FILE / MAX_TEXT_TOTAL 限制发送给 LLM 的文本附件负载. 旧值
# (100K/200K) 是按 200K context 模型设定的 —— 如今 1M context 模型已是默认,
# 一份长 PDF 文本就可能超过 100K 字符并被静默截断. 因此提升到模块级, 与
# MAX_PROMPT_CHARS 放在一起, 使对齐不变量 (MAX_TEXT_TOTAL < MAX_PROMPT_CHARS)
# 在模块加载时一次性校验, 而不是留给人工维护的注释.
#
# Symptom when raising further: query_text gets trimmed to 1_000 chars
# minimum when (MAX_PROMPT_CHARS - attachment_text_chars) goes negative.
#
# 继续调大后的症状: 当 (MAX_PROMPT_CHARS - attachment_text_chars) 变为负数时,
# query_text 会被裁剪到最小 1_000 字符.
MAX_TEXT_PER_FILE = 400_000  # ~100K tokens per file 注：~每个文件约 100K token
MAX_TEXT_TOTAL = 800_000     # ~200K tokens total across all text attachments 注：跨全部文本附件约 200K token

# MAX_PROMPT_CHARS is the soft cap on the assembled prompt body (user query +
# attachment text) sent to the LLM. Raised in lockstep with MAX_TEXT_TOTAL
# (200K → 800K chars) so a request that fills the text-attachment budget still
# leaves headroom for the user's actual question. 1M chars ≈ 250K tokens —
# fits the 1M-token context window with room for system prompt, tools, and
# assistant turns.
#
# MAX_PROMPT_CHARS 是组装后 prompt 正文 (用户 query + 附件文本) 的软上限.
# 与 MAX_TEXT_TOTAL 同步提高 (200K → 800K 字符), 使填满文本附件 budget 的 request
# 仍能为用户实际问题留出余量. 1M 字符约等于 250K token —— 在 1M token context
# 窗口中仍可为 system prompt, tool 与 assistant 轮次留出空间.
#
# Symptom when this binds: user's query gets silently truncated to ~1K chars,
# or the conversation-history trim loop strips turns until empty trying to fit
# under cap. Used at three call sites (query trim, history trim, deep-research
# step trim).
#
# 触发该上限时的症状: 用户 query 被静默截断到约 1K 字符, 或对话历史裁剪循环
# 为了塞进上限而逐轮删除直到为空. 共有三处调用点 (query 裁剪, 历史裁剪,
# deep-research 步骤裁剪).
MAX_PROMPT_CHARS = 1_000_000

# Load-time invariant: the text-attachment budget must leave headroom for the
# user's actual query. If MAX_TEXT_TOTAL ever crept past MAX_PROMPT_CHARS, the
# (MAX_PROMPT_CHARS - attachment_text_chars) computation in query/history trim
# paths would go negative and clamp to the 1_000-char floor — silently
# truncating every prompt to 1 KB.
#
# 加载期不变量: 文本附件 budget 必须为用户实际问题留出余量. 一旦 MAX_TEXT_TOTAL
# 超过 MAX_PROMPT_CHARS, query/历史裁剪路径中的
# (MAX_PROMPT_CHARS - attachment_text_chars) 计算就会变为负数并钳制到 1_000
# 字符下限 —— 从而把每个 prompt 静默截断到 1 KB.
# ══════════════════════════════════════════════════════════════════
# [CH01][!坑点] 两个模块级常量之间的不变式靠 import 期 assert 维持，配错就是进程起不来。
#  1. 触发条件：调大 MAX_TEXT_TOTAL（单次附件文本上限）却忘了同步调 MAX_PROMPT_CHARS，服务在 import 阶段直接崩。
#  2. 静默后果：不是静默——是启动即失败；难的是容器里只看到 traceback 而不知道是谁改的常量，回滚窗口被拉长。
#  3. 业界做法：这类上限应来自同一份配置并派生（prompt_cap = text_total / 0.8），或用 pydantic 校验在启动时给出可读错误。
#  4. 规避：把两个值合成一个配置对象，派生关系写在代码里而不是靠注释提醒。
# ══════════════════════════════════════════════════════════════════
assert MAX_TEXT_TOTAL < MAX_PROMPT_CHARS, (
    f"MAX_TEXT_TOTAL ({MAX_TEXT_TOTAL}) must stay strictly under "
    f"MAX_PROMPT_CHARS ({MAX_PROMPT_CHARS}); otherwise query trim clamps to 1_000 chars."
)


async def _resolve_attachments(context: dict | None, redis_client, session_id: str = "") -> list:
    """Resolve attachment references from Redis.

    Shared helper used by both /agent/query and /agent/loop handlers.

    Skips resolution when the agent has dependency_results — these downstream
    agents already have upstream conclusions in their LLM context (rendered by
    _format_keyed_results). Re-sending binary attachments wastes tokens.

    从 Redis 解析附件引用.

    由 /agent/query 与 /agent/loop 两个 handler 共用的辅助函数.

    当 agent 带有 dependency_results 时跳过解析 —— 这些下游 agent 的 LLM context
    中已包含上游结论 (由 _format_keyed_results 渲染). 重复发送二进制附件
    只会浪费 token.
    """
    if not context or not isinstance(context, dict):
        return []
    att_refs = context.get("attachments", [])
    if not att_refs:
        return []

    # Downstream agents already have upstream conclusions — skip binary attachments
    # 下游 agent 已持有上游结论 —— 跳过二进制附件
    if context.get("dependency_results"):
        logger.info("Skipping attachment resolution: agent has dependency_results")
        return []

    if redis_client is None:
        logger.warning("Attachments requested but Redis not available")
        return []
    from ..attachments import AttachmentResolver
    resolver = AttachmentResolver(redis_client)
    sess_id = session_id or (context.get("session_id", "") if isinstance(context, dict) else "")
    try:
        resolved = await resolver.resolve_many(att_refs, session_id=sess_id)
    except Exception as e:
        logger.error(f"Failed to resolve attachments: {e}", exc_info=True)
        return []
    logger.info(f"Resolved {len(resolved)} attachments")
    return resolved


def strip_markdown_json_wrapper(text: str, *, expect_json: bool) -> str:
    """Strip markdown code fences when they wrap JSON.

    Only strips wrappers for JSON-looking content (```json ... ``` or ``` ... ``` with
    a JSON object/array body). This avoids breaking normal markdown/code outputs.

    Handles trailing text after the closing fence (e.g. LLM appending notes after
    the JSON block).

    去除包裹 JSON 的 markdown 代码围栏.

    仅对看起来像 JSON 的内容去除围栏 (```json ... ``` 或内容为 JSON 对象/数组的
    ``` ... ```). 这样不会破坏正常的 markdown/代码输出.

    同时处理闭合围栏之后的尾随文本 (例如 LLM 在 JSON 块之后追加的说明).
    """
    if not expect_json or not text or not isinstance(text, str):
        return text

    trimmed = text.strip()
    if not trimmed.startswith("```"):
        return text

    first_newline = trimmed.find("\n")
    if first_newline == -1:
        return text

    fence = trimmed[:first_newline].strip()
    lang = fence[3:].strip().lower()
    if lang not in ("", "json"):
        return text

    body = trimmed[first_newline + 1 :].strip()
    if body.endswith("```"):
        # Clean case: ```json ... ```
        # 干净情形: ```json ... ```
        body = body[:-3].strip()
    else:
        # Trailing text after closing fence: ```json ... ``` \n **notes:** ...
        # Find the closing ``` and extract only the JSON block.
        # 闭合围栏之后还有尾随文本: ```json ... ``` \n **notes:** ...
        # 找到闭合 ``` 并只提取 JSON 块.
        closing_idx = body.find("\n```")
        if closing_idx == -1:
            return text
        body = body[:closing_idx].strip()

    if not body or body[0] not in "{[":
        return text

    return body


# ══════════════════════════════════════════════════════════════════
# [CH09][导读] 历史在这一层被还原成 messages：把「role: content」逐行拆开，只留 user 和 assistant 两种角色，然后插在 system 之后、当前 query 之前。
#   1. 角色：三个入口共用——agent_query（单 agent 问答）、decompose（拆解）、以及 swarm 路径。它们都从 context["history"] 里取同一个字符串数组。
#   2. 必看：add_entry 的角色白名单（只认 user/assistant，其余静默丢弃）、list 与 string 两种输入格式的兼容、以及 "\\n" 还原成真换行。
#   3. 可跳过：legacy 的多行字符串解析分支（按行累加 content）——现在 Go 侧传的是 JSON 数组，走不到那里。
#   4. 上下游：上游 agent-core 把 SessionContext.History 塞进 ctx_json["history"] → 本文件 → 下游 messages 数组直接交给 provider。
# ══════════════════════════════════════════════════════════════════
def _parse_history_entries(raw_history: Any) -> list[dict[str, str]]:
    """Parse chat history from context.

    从 context 中解析聊天历史.
    """

    messages: list[dict[str, str]] = []

    def add_entry(role_value: Any, content_value: Any) -> None:
        role = str(role_value).strip().lower() if role_value is not None else ""
        # ══════════════════════════════════════════════════════════════════
        # [CH09][!坑点] role 不在 (user, assistant) 里的条目被直接 return 掉，连日志都没有。session 历史上限 500 条、里面可能混着 system 消息，到这里全部消失。
        #   1. 触发条件：任何往 session.History 里写过 role=system 的路径（gRPC AddMessage 允许任意 role 字符串，manager 也不校验），下一轮全部被丢。
        #   2. 后果：想用 system 角色存「对话级指令」的做法会静默失效——模型看不到，开发者以为写进去了。同理 role 拼写错（"Assistant"、"human"）也会被丢，因为这里做了 lower() 但白名单只有两个值。
        #   3. 另一处静默丢弃：字符串格式依赖 split(": ", 1)。content 本身以冒号开头、或者整行没有 ": " 时，这条历史直接跳过——历史少一条，模型少一段上下文。
        #   4. 规避：丢弃时打一条带 role 的 Warn 并计数；或者把未知 role 降级成 user 而不是丢。历史是上下文，静默丢比塞错更危险。
        # ══════════════════════════════════════════════════════════════════
        if role not in ("user", "assistant"):
            return
        content = str(content_value).replace("\\n", "\n") if content_value is not None else ""
        messages.append({"role": role, "content": content})

    if raw_history is None:
        return messages

    # New format: list of entries from Rust
    # 新格式: 来自 Rust 的条目列表
    if isinstance(raw_history, list):
        for item in raw_history:
            if isinstance(item, dict):
                add_entry(item.get("role"), item.get("content"))
                continue
            if isinstance(item, str):
                line = item.strip()
                if not line:
                    continue
                if ": " in line:
                    role, content = line.split(": ", 1)
                    add_entry(role, content)
        return messages

    if not isinstance(raw_history, str):
        return messages

    # Legacy format: multi-line "role: content" entries
    # 旧格式: 多行 "role: content" 条目
    lines = raw_history.strip().split("\n")
    current_role: str | None = None
    current_content: list[str] = []

    def flush_current() -> None:
        nonlocal current_role, current_content
        if current_role is None:
            return
        add_entry(current_role, "\n".join(current_content))
        current_role = None
        current_content = []

    for line in lines:
        if line.startswith("user: "):
            flush_current()
            current_role = "user"
            current_content = [line[len("user: "):]]
            continue
        if line.startswith("assistant: "):
            flush_current()
            current_role = "assistant"
            current_content = [line[len("assistant: "):]]
            continue
        if current_role is not None:
            current_content.append(line)

    flush_current()
    return messages


def _response_format_expects_json(response_format: Any) -> bool:
    if not isinstance(response_format, dict):
        return False
    rf_type = response_format.get("type")
    return isinstance(rf_type, str) and rf_type.startswith("json")


def calculate_relevance_score(query: str, result: dict[str, Any]) -> float:
    """Calculate relevance score for a search result based on query match.

    根据 query 匹配度为搜索结果计算相关性得分.
    """
    query_lower = query.lower()

    # Extract text fields
    # 提取文本字段
    title = result.get("title", "").lower()
    content = result.get("content", "").lower()
    snippet = result.get("snippet", "").lower()

    # Calculate similarity scores
    # 计算相似度得分
    title_score = SequenceMatcher(None, query_lower, title).ratio()

    # Check for exact query terms in content
    # 检查 content 中是否出现 query 的精确词项
    query_terms = query_lower.split()
    content_text = content or snippet
    term_matches = (
        sum(1 for term in query_terms if term in content_text) / len(query_terms)
        if query_terms
        else 0
    )

    # Weight the scores
    # 对各项得分加权
    relevance = (title_score * 0.4) + (term_matches * 0.6)

    # Boost if source is official or highly relevant
    # 若来源是官方站点或高度相关则加权提升
    url = result.get("url", "").lower()
    if any(term in url for term in query_terms):
        relevance += 0.2

    return min(relevance, 1.0)


def filter_relevant_results(
    query: str, results: list[dict[str, Any]], threshold: float = 0.3
) -> list[dict[str, Any]]:
    """Filter and rank search results by relevance to the query.

    按与 query 的相关性过滤并排序搜索结果.
    """
    if not results:
        return results

    # Calculate relevance scores
    # 计算相关性得分
    scored_results = []
    for result in results:
        score = calculate_relevance_score(query, result)
        if score >= threshold:
            result_copy = result.copy()
            result_copy["relevance_score"] = score
            scored_results.append(result_copy)

    # Sort by relevance score
    # 按相关性得分排序
    scored_results.sort(key=lambda x: x.get("relevance_score", 0), reverse=True)

    return scored_results[:5]  # Return top 5 most relevant 注：返回最相关的前 5 条


# ============================================================================
# Interpretation Pass Helper Functions (P0 Fix for content loss)
# 解释阶段辅助函数 (针对内容丢失的 P0 修复)
# ============================================================================

# Interpretation prompts for summarizing tool results
# 用于汇总 tool 结果的解释 prompt
INTERPRETATION_PROMPT_SOURCES = """=== CRITICAL INSTRUCTION ===

You MUST summarize the ACTUAL CONTENT from the tool results above.
You MUST assess each source's RELEVANCE to the original query.

=== RELEVANCE-AWARE OUTPUT ===

For EACH source, first determine its relevance to the query:

**HIGH RELEVANCE** (source directly addresses the query topic):
- Provide detailed summary with preserved data points
- Use tables for comparisons/metrics (saves space, improves clarity)
- Use bullet lists for key facts
- Include all specific numbers, dates, names, conclusions

**LOW RELEVANCE** (source is off-topic, tangential, or operational):
- Write ONE concise line explaining why it's not relevant
- Format: "## Source N: [URL] - [TYPE] page, [brief reason why not relevant to query]"
- Examples of LOW relevance: support FAQs, API docs, login pages, navigation-only pages, error pages
- Do NOT expand further on LOW relevance sources

=== EVIDENCE-ONLY CONSTRAINT (CRITICAL) ===

STRICT RULES - violation causes output rejection:
1. Every URL you mention MUST appear in the tool results above
2. If a tool returned an error or empty content, report it as-is: "## Source N: [URL] - FAILED: [error message]"
3. DO NOT infer, guess, or fabricate any data not present in tool results
4. If tool says "Site Error", "Access Denied", "404", "no content" → report the failure, nothing more

CORRECT example:
- Tool result: "web_subpage_fetch failed: Site Error Detected"
- Your output: "## Source 2: example.com - FAILED: Site error, no content retrieved"

WRONG example (causes rejection):
- Tool result: "web_subpage_fetch failed: Site Error"
- Your output: "## Source 2: example.com - Company founded in 2015..." ← FABRICATION, FORBIDDEN

=== CONCISENESS TECHNIQUES ===

For HIGH relevance sources, prefer compact formats:

Table format (for metrics/comparisons):
| Attribute | Value |
|-----------|-------|
| Founded | 2010 |
| Employees | 5000+ |

Bullet format (for facts):
- Key product: Payments platform
- Headquarters: San Francisco

=== OUTPUT FORMAT ===

# PART 1 - RETRIEVED INFORMATION

## Source 1: [URL]
[If HIGH relevance: detailed summary with tables/bullets]
[If LOW relevance: one-line explanation]

## Source 2: [URL]
...

# PART 2 - NOTES (optional)
[Conflicts between sources, data gaps, failed fetches summary]

=== HANDLING INFORMATION SCARCITY ===

When search results lack specific information about the query topic:
1. Explicitly state: "关于[主题]的公开信息有限" or "Limited public information available about [topic]"
2. Still provide comprehensive analysis of what WAS found, even if tangentially related
3. Explain what types of information were NOT found (e.g., "No funding rounds disclosed", "Leadership details not publicly available")
4. Suggest what additional sources might help (e.g., "Company registry filings may contain more details")

This ensures the output remains informative even when target information is scarce.

=== FORBIDDEN ===
- Future action verbs ('I will fetch...', 'I need to search...')
- URLs not present in tool results
- Inferred/fabricated data when tool returned errors or empty content
- Detailed summaries of LOW relevance sources

ONLY summarize what was ALREADY retrieved."""

INTERPRETATION_PROMPT_GENERAL = """=== CRITICAL INSTRUCTION ===

You MUST answer the original query using ONLY the tool results above.

RULES:
- Provide a clear, complete answer (not raw tool logs).
- Do NOT use "Source 1/Source 2" or "PART 1 - RETRIEVED INFORMATION" format.
- Do NOT mention tool names or the tool-calling process.
- If the tool results are insufficient, say so explicitly.
- Do NOT invent facts, sources, or URLs.

ONLY use information that was ALREADY retrieved."""

SOURCE_FORMAT_ROLES = {"deep_research_agent", "research", "domain_prefetch"}


def should_use_source_format(role: str | None) -> bool:
    """Only research roles use Source format output.

    仅研究类 role 使用 Source 格式输出.
    """
    if not role:
        return False
    return role.strip().lower() in SOURCE_FORMAT_ROLES


# Tools whose output doesn't need LLM summarization — raw results go directly back.
# These tools return structured data (file listings, file content, search results, write confirmations)
# that the next LLM call can process directly without an intermediate interpretation step.
# For swarm agents, skipping interpretation saves ~10s per tool call.
#
# 输出无需 LLM 汇总的 tool —— 原始结果直接返回.
# 这些 tool 返回结构化数据 (文件列表, 文件内容, 搜索结果, 写入确认),
# 下一次 LLM 调用可直接处理, 无需中间的解释步骤.
# 对 swarm agent 而言, 跳过解释可为每次 tool 调用节省约 10 秒.
DATA_ONLY_TOOLS = frozenset({
    "file_list", "file_read", "file_search", "file_write",
    "publish_data",
    "web_search",  # Search snippets are short structured data 注：搜索片段是短小的结构化数据
    # web_fetch/web_subpage_fetch REMOVED: swarm_fast_path skips the LLM call,
    # so the agent never sees full fetch content — only a 2K history fragment.
    # Letting the agent process fetch results inline produces better decisions
    # and eliminates wasteful re-fetch cycles caused by truncated context.
    # 已移除 web_fetch/web_subpage_fetch: swarm_fast_path 会跳过 LLM 调用,
    # agent 看不到完整的抓取内容 —— 只有 2K 的历史片段.
    # 让 agent 内联处理抓取结果能做出更好的决策, 并消除因 context 被截断
    # 而导致的重复抓取浪费.
    "calculator",
})


def generate_tool_digest(tool_results: str, tool_records: list[dict[str, Any]], max_chars: int = 3000) -> str:
    """
    Generate a human-readable digest from tool results.
    Used as fallback when interpretation pass fails.

    This is NOT raw JSON - it extracts key information in readable format.

    从 tool 结果生成人类可读的摘要.
    在解释阶段失败时作为回退.

    这不是原始 JSON —— 它以可读格式提取关键信息.
    """
    lines: list[str] = []
    failures: list[str] = []

    def _summarize_failure(record: dict[str, Any]) -> str:
        tool_name = record.get("tool", "unknown")
        err = record.get("error") or ""
        tool_input = record.get("tool_input") or {}
        target = ""
        if isinstance(tool_input, dict):
            if tool_input.get("url"):
                target = f"url={tool_input.get('url')}"
            elif tool_input.get("urls"):
                target = f"urls={tool_input.get('urls')}"
            elif tool_input.get("query"):
                target = f"query={tool_input.get('query')}"
        if target and err:
            return f"- {tool_name} FAILED ({target}): {err}"
        if err:
            return f"- {tool_name} FAILED: {err}"
        if target:
            return f"- {tool_name} FAILED ({target})"
        return f"- {tool_name} FAILED"

    # Process tool execution records for structured extraction
    # 处理 tool 执行记录以进行结构化抽取
    for record in tool_records:
        tool_name = record.get("tool", "unknown")
        success = record.get("success", False)
        output = record.get("output", {})

        if not success:
            failures.append(_summarize_failure(record))
            continue

        if tool_name == "web_search":
            lines.append("## Search Results")
            results = output.get("results", []) if isinstance(output, dict) else []
            for i, r in enumerate(results[:5]):  # Top 5 results 注：前 5 条结果
                title = r.get("title", "")
                snippet = r.get("snippet", "")
                url = r.get("url", "")
                if title or snippet:
                    lines.append(f"- **{title}**: {snippet[:200]}...")
                    if url:
                        lines.append(f"  Source: {url}")
            lines.append("")

        elif tool_name == "web_fetch":
            lines.append("## Fetched Content")
            pages = []
            if isinstance(output, dict):
                pages = output.get("pages", []) if isinstance(output.get("pages"), list) else []
                # Single-URL mode: {url, title, content, ...}
                # 单 URL 模式: {url, title, content, ...}
                if not pages and any(k in output for k in ("url", "title", "content")):
                    pages = [output]

            valid_pages = [p for p in (pages or [])[:3] if not (isinstance(p, dict) and p.get("success") is False)]
            # Budget per page: leave ~1000 chars for headers/other tools, divide rest among pages
            # 每页 budget: 为标题/其他 tool 保留约 1000 字符, 其余在各页之间均分
            per_page_budget = max(2000, (max_chars - 1000) // max(len(valid_pages), 1))
            for page in valid_pages:
                title = page.get("title", "Untitled") if isinstance(page, dict) else "Untitled"
                content = page.get("content", "") if isinstance(page, dict) else ""
                url = page.get("url", "") if isinstance(page, dict) else ""
                truncated = page.get("truncated", False) if isinstance(page, dict) else False
                char_count = page.get("char_count", len(content)) if isinstance(page, dict) else len(content)
                if content and len(content) > 50:
                    if content.startswith("%PDF"):
                        lines.append(f"- **{title}** (PDF document)")
                    else:
                        # Quality signal: help agent decide whether to retry
                        # 质量信号: 帮助 agent 判断是否需要 retry
                        if char_count < 500:
                            quality = f"[{char_count} chars, POOR QUALITY — skip this URL, try a different source]"
                        elif truncated:
                            quality = f"[{char_count} chars, TRUNCATED — do NOT re-fetch same URL, content below is the best extraction available]"
                        else:
                            quality = f"[{char_count} chars]"
                        preview = content[:per_page_budget].replace("\n", " ").strip()
                        lines.append(f"- **{title}** {quality}: {preview}")
                    if url:
                        lines.append(f"  Source: {url}")
            lines.append("")

        elif tool_name == "web_subpage_fetch":
            lines.append("## Subpage Fetch")
            if isinstance(output, dict):
                url = output.get("url", "")
                title = output.get("title", "") or "Untitled"
                pages_fetched = output.get("pages_fetched", None)
                content = output.get("content", "") or ""
                if content.startswith("%PDF"):
                    lines.append(f"- **{title}** (PDF document)")
                else:
                    preview = content[:800].replace("\n", " ").strip()
                    suffix = f" ({pages_fetched} pages)" if isinstance(pages_fetched, int) else ""
                    lines.append(f"- **{title}**{suffix}: {preview}...")
                if url:
                    lines.append(f"  Source: {url}")
            lines.append("")

        elif tool_name == "web_crawl":
            lines.append("## Crawl")
            if isinstance(output, dict):
                url = output.get("url") or ""
                content = output.get("content") or ""
                crawl_budget = max(2000, max_chars - 1000)
                preview = str(content)[:crawl_budget].replace("\n", " ").strip()
                lines.append(f"- {preview}")
                if url:
                    lines.append(f"  Source: {url}")
            lines.append("")

    if failures:
        lines.append("## Tool Failures")
        lines.extend(failures[:20])
        lines.append("")

    # Fallback: parse raw tool_results if no records
    # 回退: 若没有记录则解析原始 tool_results
    if not lines and tool_results:
        # Prefer preserving escaped newlines (\\n) rather than stripping backslashes (which turns \\n into 'n')
        # 优先保留转义的换行 (\\n), 而不是剥离反斜杠 (那会把 \\n 变成 'n')
        text = str(tool_results)
        text = text.replace("\\n", "\n").replace("\\t", "\t").replace("\\r", "\r")
        lines.append("## Tool Output Summary")
        lines.append(text[:max_chars])

    digest = "\n".join(lines)
    return digest[:max_chars] if len(digest) > max_chars else digest


def build_interpretation_messages(
    system_prompt: str,
    original_query: str,
    tool_results_summary: str,
    interpretation_prompt: str = INTERPRETATION_PROMPT_GENERAL,
    interpretation_system_prompt: str | None = None,
) -> list[dict[str, str]]:
    """
    Build clean messages for interpretation pass.

    P0 Fix: Instead of reusing entire messages history (which contains
    "I'll execute..." patterns), build fresh messages with only:
    - System prompt (prefer interpretation-specific if available)
    - Original query
    - Aggregated tool results
    - Strong interpretation instruction

    Args:
        system_prompt: The tool-loop system prompt (fallback if no interpretation-specific prompt).
        interpretation_prompt: Custom prompt for specific roles (e.g., domain_discovery uses JSON-only prompt).
        interpretation_system_prompt: Separate system prompt for interpretation phase,
            stripped of tool-loop instructions (OODA, tool usage patterns, coverage tracking).
            When provided, this replaces system_prompt to prevent the LLM from
            following tool-planning instructions during synthesis.

    为解释阶段构建干净的 messages.

    P0 修复: 不复用完整的 messages 历史 (其中带有 "I'll execute..." 之类的模式),
    而是用以下内容重建新 messages:
    - System prompt (有解释专用 prompt 时优先使用)
    - 原始 query
    - 聚合后的 tool 结果
    - 强约束的解释指令

    参数:
        system_prompt: tool 循环的 system prompt (无解释专用 prompt 时作为回退).
        interpretation_prompt: 特定 role 的自定义 prompt (例如 domain_discovery 使用纯 JSON prompt).
        interpretation_system_prompt: 解释阶段独立的 system prompt, 已剥离 tool 循环指令
            (OODA, tool 使用模式, 覆盖度跟踪). 提供时替换 system_prompt,
            避免 LLM 在综合阶段继续遵循 tool 规划指令.
    """
    effective_system = interpretation_system_prompt or system_prompt
    return [
        {"role": "system", "content": effective_system},
        {
            "role": "user",
            "content": (
                f"Original query: {original_query}\n\n"
                f"=== TOOL RESULTS ===\n{tool_results_summary}\n\n"
                f"=== YOUR TASK ===\n{interpretation_prompt}"
            )
        }
    ]


def aggregate_tool_results(tool_records: list[dict[str, Any]], max_chars: int = 50000) -> str:
    """
    Aggregate tool execution results into a readable summary.

    This creates a clean summary of all tool outputs without the
    back-and-forth "I'll execute..." history.

    将 tool 执行结果聚合为可读的摘要.

    这样可以得到所有 tool 输出的干净摘要, 而不包含 "I'll execute..." 式的来回历史.
    """
    import json

    parts = []
    total_chars = 0

    for record in tool_records:
        tool_name = record.get("tool", "unknown")
        success = record.get("success", False)
        output = record.get("output", {})
        tool_input = record.get("tool_input") or {}
        error = record.get("error") or ""

        part_header = f"\n### {tool_name} result:\n"
        if not success:
            part_header = f"\n### {tool_name} failed:\n"
            target = ""
            if isinstance(tool_input, dict):
                if tool_input.get("url"):
                    target = f"url={tool_input.get('url')}"
                elif tool_input.get("urls"):
                    target = f"urls={tool_input.get('urls')}"
                elif tool_input.get("query"):
                    target = f"query={tool_input.get('query')}"
            lines = []
            if target:
                lines.append(f"- Input: {target}")
            if error:
                lines.append(f"- Error: {error}")
            else:
                lines.append("- Error: (none)")
            part = part_header + ("\n".join(lines) + "\n")
            if total_chars + len(part) > max_chars:
                break
            parts.append(part)
            total_chars += len(part)
            continue

        if tool_name == "web_search":
            # Handle both dict format {"results": [...]} and direct array format [...]
            # 兼容 dict 格式 {"results": [...]} 与直接数组格式 [...]
            if isinstance(output, dict):
                results = output.get("results", [])
            elif isinstance(output, list):
                results = output
            else:
                results = []

            part_content = ""
            if not results:
                part_content = "(No search results found)\n"
            else:
                for r in results[:8]:
                    title = r.get("title", "")
                    snippet = r.get("snippet", "")
                    url = r.get("url", "")
                    part_content += f"- {title}: {snippet}\n  URL: {url}\n"
            part = part_header + part_content

        elif tool_name == "web_fetch":
            part_content = ""

            if isinstance(output, dict):
                # Check if this is batch mode (has "pages" key) or single URL mode
                # 判断是 batch 模式 (含 "pages" key) 还是单 URL 模式
                if "pages" in output:
                    # Batch mode: {pages: [...], succeeded, failed, ...}
                    # batch 模式: {pages: [...], succeeded, failed, ...}
                    pages = output.get("pages", [])
                    for page in pages:
                        if not page.get("success", True):  # Default to True if not specified 注：未指定时默认为 True
                            continue
                        title = page.get("title", "Untitled")
                        content = page.get("content", "")
                        url = page.get("url", "")

                        # Skip binary content (PDFs)
                        # 跳过二进制内容 (PDF)
                        if content and not content.startswith("%PDF"):
                            content_preview = content[:6000] if len(content) > 6000 else content
                            part_content += f"**{title}** ({url}):\n{content_preview}\n\n"
                else:
                    # Single URL mode: {url, title, content, ...}
                    # 单 URL 模式: {url, title, content, ...}
                    title = output.get("title", "Untitled")
                    content = output.get("content", "")
                    url = output.get("url", "")

                    # Skip binary content (PDFs)
                    # 跳过二进制内容 (PDF)
                    if content and not content.startswith("%PDF"):
                        content_preview = content[:8000] if len(content) > 8000 else content
                        part_content = f"**{title}** ({url}):\n{content_preview}\n\n"
                    elif not content:
                        part_content = f"**{title}** ({url}): No content retrieved\n"

            if not part_content:
                part_content = "(No content fetched)\n"
            part = part_header + part_content

        elif tool_name == "web_subpage_fetch":
            # web_subpage_fetch returns merged multi-page content with separators
            # Critical: Extract content from EACH subpage, not just truncate from start
            # This ensures important pages like /leadership (often at end) are preserved
            # web_subpage_fetch 返回带分隔符的多页合并内容
            # 关键: 从每个子页各自提取内容, 而不是只从开头截断
            # 这样 /leadership 等重要页面 (常在末尾) 才能被保留
            if isinstance(output, dict):
                title = output.get("title", "")
                content = output.get("content", "")
                url = output.get("url", "")
                pages_fetched = output.get("pages_fetched", 1)

                if content and not content.startswith("%PDF"):
                    import re
                    # Parse content by subpage separators to extract each page
                    # Format: "# Main Page: URL\n...\n---\n\n## Subpage N: URL\n..."
                    # 按子页分隔符解析内容, 逐页提取
                    # 格式: "# Main Page: URL\n...\n---\n\n## Subpage N: URL\n..."
                    page_sections = []

                    # Split by subpage markers: "---\n\n## Subpage" or "# Main Page:"
                    # 按子页标记切分: "---\n\n## Subpage" 或 "# Main Page:"
                    main_match = re.search(r'^# Main Page: ([^\n]+)\n(.+?)(?=\n---\n\n## Subpage|$)', content, re.DOTALL)
                    if main_match:
                        main_url = main_match.group(1)
                        main_content = main_match.group(2).strip()
                        # Limit main page to 4000 chars (increased for domain prefetch)
                        # 主页限制 4000 字符 (为域名预取提高)
                        page_sections.append(f"**Main ({main_url})**: {main_content[:4000]}")

                    # Extract subpages - these often contain important info
                    # 提取子页 —— 这些页面常含重要信息
                    subpage_pattern = re.compile(r'## Subpage \d+: ([^\n]+)\n(?:\*\*[^*]+\*\*\n)?\n(.+?)(?=\n---\n\n## Subpage|$)', re.DOTALL)
                    for match in subpage_pattern.finditer(content):
                        sub_url = match.group(1)
                        sub_content = match.group(2).strip()
                        # Prioritize key paths with more content (leadership, team, about)
                        # 优先给内容更多的关键路径 (leadership, team, about)
                        priority_paths = ['/leadership', '/team', '/management', '/about', '/executive']
                        is_priority = any(p in sub_url.lower() for p in priority_paths)
                        max_sub_chars = 5000 if is_priority else 3000
                        page_sections.append(f"**{sub_url}**: {sub_content[:max_sub_chars]}")

                    # Build final content preserving snippets from all pages
                    # 组装最终内容, 保留各页面的片段
                    if page_sections:
                        part_content = "\n\n".join(page_sections)
                        # Total limit for multi-page (increased for domain prefetch: 10 pages × 3K)
                        # 多页总上限 (为域名预取提高: 10 页 × 3K)
                        if len(part_content) > 30000:
                            part_content = part_content[:30000] + "..."
                        part = part_header + f"**{title}** ({url}, {pages_fetched} pages):\n{part_content}\n\n"
                    else:
                        # Fallback if parsing fails
                        # 解析失败时的兜底
                        part = part_header + f"**{title}** ({url}, {pages_fetched} pages):\n{content[:6000]}\n\n"
                else:
                    part = part_header + f"**{title}** ({url}): No readable content\n"
            else:
                part = part_header + str(output)[:3000]

        elif tool_name == "web_crawl":
            # web_crawl returns comprehensive multi-page crawl results
            # Format: "# Main Page: URL\n...\n---\n\n## Page N: URL\n..."
            # Critical: Extract content from EACH page to preserve blog posts, articles etc.
            # web_crawl 返回完整的多次爬取结果
            # 格式: "# Main Page: URL\n...\n---\n\n## Page N: URL\n..."
            # 关键: 从每个页面提取内容, 以保留博客文章等
            if isinstance(output, dict):
                title = output.get("title", "")
                content = output.get("content", "")
                url = output.get("url", "")
                pages_fetched = output.get("pages_fetched", 1)
                char_count = output.get("char_count", 0)
                metadata = output.get("metadata", {})
                crawled_urls = metadata.get("urls", [])

                if content and not content.startswith("%PDF"):
                    import re
                    page_sections = []

                    # Parse main page: "# Main Page: URL\n..."
                    # 解析主页: "# Main Page: URL\n..."
                    main_match = re.search(r'^# Main Page: ([^\n]+)\n(.+?)(?=\n---\n\n## Page \d+:|$)', content, re.DOTALL)
                    if main_match:
                        main_url = main_match.group(1)
                        main_content = main_match.group(2).strip()
                        # Main page gets more space (5000 chars)
                        # 主页分配更多空间 (5000 字符)
                        page_sections.append(f"**Main ({main_url})**: {main_content[:5000]}")

                    # Parse subsequent pages: "## Page N: URL\n..."
                    # 解析后续页面: "## Page N: URL\n..."
                    page_pattern = re.compile(r'## Page \d+: ([^\n]+)\n(.+?)(?=\n---\n\n## Page \d+:|$)', re.DOTALL)
                    for match in page_pattern.finditer(content):
                        page_url = match.group(1)
                        page_content = match.group(2).strip()

                        # Prioritize important pages with more content
                        # 优先给重要页面更多内容
                        priority_paths = ['/blog', '/article', '/post', '/about', '/team', '/leadership']
                        is_priority = any(p in page_url.lower() for p in priority_paths)

                        # Skip sitemap.xml raw content (usually not useful for interpretation)
                        # 跳过 sitemap.xml 原始内容 (通常对解释无用)
                        is_sitemap = 'sitemap.xml' in page_url.lower()

                        if is_sitemap:
                            # Just note the sitemap exists, don't include raw XML
                            # 仅注明 sitemap 存在, 不包含原始 XML
                            page_sections.append(f"**{page_url}**: (sitemap with {len(crawled_urls)} URLs)")
                        elif is_priority:
                            # Priority pages get 4000 chars each
                            # 优先页面各 4000 字符
                            page_sections.append(f"**{page_url}**: {page_content[:4000]}")
                        else:
                            # Other pages get 2000 chars each
                            # 其他页面各 2000 字符
                            page_sections.append(f"**{page_url}**: {page_content[:2000]}")

                    # Build final content
                    # 组装最终内容
                    if page_sections:
                        part_content = "\n\n".join(page_sections)
                        # Total limit for crawl: 40000 chars (crawl typically fetches more pages)
                        # 爬取总上限: 40000 字符 (爬取通常页数更多)
                        if len(part_content) > 40000:
                            part_content = part_content[:40000] + "\n\n[...truncated, see full crawl output]"
                        part = part_header + f"**{title}** ({url}, {pages_fetched} pages, {char_count} chars):\n{part_content}\n\n"
                    else:
                        # Fallback if parsing fails - still preserve substantial content
                        # 解析失败时的兜底 —— 仍保留可观的正文
                        part = part_header + f"**{title}** ({url}, {pages_fetched} pages):\n{content[:10000]}\n\n"
                else:
                    part = part_header + f"**{title}** ({url}): No readable content\n"
            else:
                part = part_header + str(output)[:5000]

        else:
            # Generic output
            # 通用输出
            if isinstance(output, dict):
                part = part_header + json.dumps(output, ensure_ascii=False, indent=2)[:1500]
            else:
                part = part_header + str(output)[:1500]

        if total_chars + len(part) > max_chars:
            break
        parts.append(part)
        total_chars += len(part)

    return "\n".join(parts) if parts else "No tool results available."


def validate_interpretation_output(
    output: str,
    total_tool_output_chars: int,
    *,
    expect_sources_format: bool
) -> tuple[bool, str]:
    """
    Validate interpretation pass output quality.

    Returns (is_valid, reason) tuple.

    For source format (research roles): strict validation with format checks.
    For general format (other roles): lenient validation, only check basics.

    校验解释阶段输出的质量.

    返回 (is_valid, reason) 元组.

    对 source 格式 (研究类 role): 严格校验, 包含格式检查.
    对 general 格式 (其他 role): 宽松校验, 仅检查基本项.
    """
    stripped = output.strip()

    # Basic check: must have some content
    # 基本检查: 必须有内容
    if not stripped or len(stripped) < 50:
        return False, "too_short"

    # Multi-language "continuation" pattern detection (all formats)
    # 多语言 "继续执行" 模式检测 (适用于所有格式)
    continuation_patterns_en = ("I'll ", "I need to ", "Let me ", "I will ", "I should ")
    continuation_patterns_zh = ("我将", "我需要", "让我", "我要", "我继续")
    continuation_patterns_ja = ("私は", "必要が", "させて", "続けて", "取得します")

    is_continuation = (
        stripped.startswith(continuation_patterns_en) or
        stripped.startswith(continuation_patterns_zh) or
        stripped.startswith(continuation_patterns_ja)
    )

    if is_continuation:
        return False, "continuation_pattern"

    # OODA loop pattern detection: interpretation output should be synthesis, not planning.
    # The OODA framework (Observe/Orient/Decide/Act) belongs to the tool loop phase.
    # If interpretation outputs OODA sections, the system prompt contaminated the synthesis.
    # OODA 循环模式检测: 解释输出应当是综合, 而不是规划.
    # OODA 框架 (Observe/Orient/Decide/Act) 属于 tool 循环阶段.
    # 若解释输出中出现 OODA 章节, 说明 system prompt 污染了综合阶段.
    ooda_section_markers = ("## Observe", "## Orient", "## Decide", "## Act",
                            "# Observe", "# Orient", "# Decide", "# Act")
    ooda_section_count = sum(1 for marker in ooda_section_markers if marker in stripped)
    if ooda_section_count >= 2:
        return False, "ooda_pattern"

    # Source format: strict validation
    # Source 格式: 严格校验
    if expect_sources_format:
        # Lowered from 2000 to 500: when public info is scarce, LLM may honestly
        # produce shorter summaries. Previous threshold caused excessive fallbacks.
        # 从 2000 下调到 500: 公开信息稀缺时, LLM 可能诚实地给出更短的摘要.
        # 原先的阈值会导致过多回退.
        min_length = min(500, max(200, int(total_tool_output_chars * 0.1)))
        if len(stripped) < min_length:
            return False, f"too_short (len={len(stripped)} < min={min_length})"
        # Check format
        # 检查格式
        has_correct_format = stripped.startswith(("# PART 1", "# PART", "## PART", "PART 1"))
        if not has_correct_format and len(stripped) < 500:
            return False, "no_format_and_short"

    # General format: lenient validation - no format or length ratio checks
    # Just ensure it's not a continuation pattern and has basic content
    # General 格式: 宽松校验 —— 不做格式或长度比例检查
    # 仅确保不是 "继续执行" 模式且具备基本内容

    return True, "valid"


def build_task_contract_instructions(context: dict[str, Any]) -> str:
    """
    Deep Research 2.0: Build task contract instructions for agent execution.

    Extracts task contract fields from context and returns instructions
    to append to the system prompt.

    构建用于 agent 执行的 task 契约指令.

    从 context 中提取 task 契约字段, 返回可追加到 system prompt 的指令.
    """
    if not isinstance(context, dict):
        return ""

    instructions = []

    # Output format instructions
    # 输出格式指令
    output_format = context.get("output_format")
    if output_format and isinstance(output_format, dict):
        format_type = output_format.get("type", "narrative")
        required_fields = output_format.get("required_fields", [])
        optional_fields = output_format.get("optional_fields", [])

        instructions.append(f"\n## Output Format: {format_type}")
        if required_fields:
            instructions.append(f"REQUIRED fields: {', '.join(required_fields)}")
        if optional_fields:
            instructions.append(f"OPTIONAL fields: {', '.join(optional_fields)}")

    # Source guidance instructions
    # 来源指引指令
    source_guidance = context.get("source_guidance")
    if source_guidance and isinstance(source_guidance, dict):
        required_sources = source_guidance.get("required", [])
        optional_sources = source_guidance.get("optional", [])
        avoid_sources = source_guidance.get("avoid", [])

        instructions.append("\n## Source Guidance")
        if required_sources:
            instructions.append(f"PRIORITIZE sources from: {', '.join(required_sources)}")
        if optional_sources:
            instructions.append(f"May also use: {', '.join(optional_sources)}")
        if avoid_sources:
            instructions.append(f"AVOID sources like: {', '.join(avoid_sources)}")

    # Search budget instructions
    # 搜索 budget 指令
    search_budget = context.get("search_budget")
    if search_budget and isinstance(search_budget, dict):
        max_queries = search_budget.get("max_queries", 10)
        max_fetches = search_budget.get("max_fetches", 20)

        instructions.append("\n## Search Budget")
        instructions.append(f"Maximum {max_queries} web_search calls, {max_fetches} web_fetch calls")
        instructions.append("Be efficient - focus on high-value sources first")

    # Boundary instructions
    # 范围边界指令
    boundaries = context.get("boundaries")
    if boundaries and isinstance(boundaries, dict):
        in_scope = boundaries.get("in_scope", [])
        out_of_scope = boundaries.get("out_of_scope", [])

        instructions.append("\n## Scope Boundaries")
        if in_scope:
            instructions.append(f"FOCUS ON: {', '.join(in_scope)}")
        if out_of_scope:
            instructions.append(f"DO NOT cover: {', '.join(out_of_scope)}")

    if instructions:
        return "\n\n--- TASK CONTRACT ---" + "\n".join(instructions)
    return ""


class ForcedToolCall(BaseModel):
    tool: str = Field(..., description="Tool name to execute")
    parameters: dict[str, Any] = Field(
        default_factory=dict, description="Parameters for the tool"
    )


class AgentQuery(BaseModel):
    """Query from an agent.

    来自 agent 的查询.
    """

    query: str = Field(..., description="The query or task description")
    context: dict[str, Any] | None = Field(
        default_factory=dict, description="Context for the query"
    )
    agent_id: str | None = Field(default="default", description="Agent identifier")
    mode: str | None = Field(
        default="standard", description="Execution mode: simple, standard, or complex"
    )
    allowed_tools: list[str] | None = Field(
        default=None,
        description="Allowlist of tools available for this query. None means use role preset, [] means no tools.",
    )
    forced_tool_calls: list[ForcedToolCall] | None = Field(
        default=None,
        description="Explicit sequence of tool calls to execute before interpretation",
    )
    max_tokens: int | None = Field(
        default=None, description="Maximum tokens for response (None = use role/tier defaults, typically 4096 for GPT-5)"
    )
    temperature: float | None = Field(
        default=0.7, description="Temperature for generation"
    )
    model_tier: str | None = Field(
        default=None, description="Model tier: small, medium, or large (None = use context or default to small)"
    )
    model_override: str | None = Field(
        default=None,
        description="Override the default model selection with a specific model ID",
    )
    stream: bool | None = Field(
        default=False,
        description="Enable streaming responses (returns SSE-style chunked deltas)",
    )
    cache_source: str | None = Field(
        default=None,
        description="Prompt-cache routing source (e.g. shanclaw/tui/agent_execute). "
        "If unset, server falls back to context['cache_source'] or 'agent_execute'.",
    )


class AgentResponse(BaseModel):
    """Response to an agent query.

    对 agent 查询的 response.
    """

    success: bool = Field(
        ..., description="Whether the query was processed successfully"
    )
    response: str = Field(..., description="The generated response")
    tokens_used: int = Field(..., description="Number of tokens used")
    model_used: str = Field(..., description="Model that was used")
    provider: str = Field(default="unknown", description="Provider that served the request")
    finish_reason: str = Field(default="stop", description="Reason the model stopped generating (stop, length, content_filter, etc.)")
    metadata: dict[str, Any] = Field(
        default_factory=dict, description="Additional metadata"
    )


class MockProvider:
    """Mock LLM provider for testing without API keys.

    用于在没有 API key 时测试的 Mock LLM provider.
    """

    def __init__(self):
        self.responses = {
            "hello": "Hello! I'm a mock agent ready to help with your task.",
            "test": "This is a test response from the mock provider.",
            "analyze": "I've analyzed your request. The complexity is moderate and can be handled with standard execution mode.",
            "default": "I understand your request. Here's my mock response for testing purposes.",
        }

    async def generate(self, query: str, **kwargs) -> dict[str, Any]:
        """Generate a mock response.

        生成一个 mock response.
        """
        # Simple keyword matching for deterministic responses
        # 用简单的关键词匹配得到确定性 response
        response_text = self.responses.get("default")
        for keyword, response in self.responses.items():
            if keyword.lower() in query.lower():
                response_text = response
                break

        return {
            "response": response_text,
            "tokens_used": len(response_text.split()) * 2,  # Rough token estimate 注：粗略 token 估算
            "model_used": "mock-model-v1",
        }


# Global mock provider instance
# 全局 mock provider 实例
mock_provider = MockProvider()


# ══════════════════════════════════════════════════════════════════
# [CH01][导读] 「谁决定下一步」的真正答案在这个函数里：模型选工具、Python 决定要不要继续，Go 只看最后一段文本。
#  1. 角色：解析 allowed_tools、上送工具 schema、跑内层 while 循环、把工具结果拼成文本回灌、最后合成答案。
#  2. 必看：effective_allowed_tools 的三态解析、内层循环的三重预算、consecutive_tool_failures 熔断、stop_reason 的去向。
#  3. 可跳过：cache_control 断点搬移、fetch ratio 强制（研究模式专属）、XML 兜底解析。
#  4. 上下游：上游是 rust agent-core 的 HTTP 调用；下游是 providers.generate_completion 与工具注册表。
# ══════════════════════════════════════════════════════════════════
@router.post("/agent/query", response_model=AgentResponse)
# ══════════════════════════════════════════════════════════════════
# [CH17][导读] ToT 在 Python 侧没有专属端点：每个分支生成都是一次普通的 agent 查询，走的就是这个函数。
#   1. 角色：单发问答。它不知道自己在参与树搜索，也不会保存任何跨请求状态。
#   2. 必看：请求进来后如何按 role 选系统提示、工具白名单怎么解析、最终如何把一段文本塞回响应。
#   3. 可跳过：内层工具循环、缓存断点搬移、附件处理，那些属于单 agent 执行的话题。
#   4. 上下游：上游是 agent-core 的 HTTP 调用（Go 的 ExecuteAgent 经 gRPC 到 Rust 再到这里），下游是 provider 与工具注册表。
# ══════════════════════════════════════════════════════════════════
async def agent_query(request: Request, query: AgentQuery):
    """
    Process a query from an agent.

    This endpoint provides HTTP-based communication for Agent-Core,
    as an alternative to gRPC during development.

    处理来自 agent 的查询.

    该端点提供基于 HTTP 的 Agent-Core 通信, 作为开发期间 gRPC 的替代方案.
    """
    try:
        # ══════════════════════════════════════════════════════════════════
        # [CH17][★核心] 这个函数每次只处理一个问题、返回一段文本，请求之间不共享任何东西——树的父子关系、分数、预算全都不在这里。
        #   1. 这正是 ToT 必须写在 Go 侧的原因：递归如果放在这里，整棵树就活在一次 HTTP 请求里，请求超时或进程重启，已经探索过的分支全部作废，而且重试会把已经付过钱的调用再付一遍。
        #   2. 放在 workflow 侧则相反：每次分支生成都是一个独立 activity，结果进事件历史，重放时直接读回，不需要重新请求模型；树的结构由可重放的本地代码维护。
        #   3. 状态归属因此很干净：Python 只拥有「这一次回答」，Go 拥有「这棵树」，Postgres 拥有「花了多少钱」。
        # ══════════════════════════════════════════════════════════════════
        logger.info(f"Received agent query: {query.query[:100]}...")
        # Ensure allowed_tools metadata is always defined for responses
        # 确保 response 中的 allowed_tools metadata 始终已定义
        effective_allowed_tools: list[str] = []

        # Resolve cache_source once: explicit request field > context > default.
        # Used both for provider TTL routing (short/long) and for the
        # message-level cache_control TTL chosen below in the tool loop, so
        # every cache_control block in the outgoing request agrees on one TTL.
        # 只解析一次 cache_source: request 显式字段 > context > 默认值.
        # 既用于 provider 的 TTL 路由 (short/long), 也用于 tool 循环中下面选择的
        # message 级 cache_control TTL, 使外发 request 中的每个 cache_control 块
        # 使用同一个 TTL.
        cache_source = "agent_execute"
        if isinstance(query.cache_source, str) and query.cache_source.strip():
            cache_source = query.cache_source.strip()
        elif isinstance(query.context, dict):
            ctx_src = query.context.get("cache_source")
            if isinstance(ctx_src, str) and ctx_src.strip():
                cache_source = ctx_src.strip()

        # Check if we have real providers configured
        # 检查是否配置了真实 provider
        if (
            hasattr(request.app.state, "providers")
            and request.app.state.providers.is_configured()
        ):
            # Use real provider - convert query to messages format
            # Roles v1: choose system prompt from role preset if provided in context
            # 使用真实 provider —— 将 query 转换为 messages 格式
            # Roles v1: 若 context 中提供了 role preset, 则从中选择 system prompt
            try:
                from ..roles.presets import get_role_preset, render_system_prompt

                requested_role = None
                role_name = None
                if isinstance(query.context, dict):
                    requested_role = query.context.get("role") or query.context.get(
                        "agent_type"
                    )
                    role_name = requested_role

                # Default to deep_research_agent for research workflows
                # 研究类 workflow 默认使用 deep_research_agent
                if not role_name and isinstance(query.context, dict):
                    if query.context.get("force_research") or query.context.get("workflow_type") == "research":
                        role_name = "deep_research_agent"

                effective_role = str(role_name).strip() if role_name else "generalist"
                preset = get_role_preset(effective_role)

                # Check for system_prompt in context first, then fall back to preset
                # 先检查 context 中的 system_prompt, 再回退到 preset
                system_prompt = None
                raw_system_prompt = None  # Track raw template for cache optimization 注：保留原始模板以优化 cache
                # ══════════════════════════════════════════════════════════════════
                # [CH05][★核心] 优先级是 context.system_prompt 高于 role preset：技能一出现，角色的人格提示就被整段顶掉，只留下角色的工具白名单。
                #  1. 机制：先取 context 里的字符串作为 system_prompt 与 raw_system_prompt，取不到才用 get_role_preset(effective_role) 的 system_prompt，再兜底一句 You are a helpful AI assistant。
                #  2. 证据强度：全仓 Python 只有这一处读 context 的 system_prompt（grep 仅此一行），也没有任何 skill 加载器——llm_service 目录下 grep skill 只命中 help_skills 两处，而那是 swarm 请求协助的动作字段，不是技能执行。
                #  3. 含义：技能在本仓的真实身份是「一段被平台约定好键名的系统提示」，不是可执行单元、不是工具包、不是插件；Python 侧无法知道这段文本来自技能。
                #  4. 后果：技能与 role preset 无法叠加，也无法在同一任务里组合两个技能——所有能力都被压进一个字符串字段。
                # ══════════════════════════════════════════════════════════════════
                if isinstance(query.context, dict) and "system_prompt" in query.context:
                    system_prompt = str(query.context.get("system_prompt"))
                    raw_system_prompt = system_prompt

                system_prompt_source = "context.system_prompt" if system_prompt else f"role_preset:{effective_role}"
                if not system_prompt:
                    raw_system_prompt = str(
                        preset.get("system_prompt") or "You are a helpful AI assistant."
                    )
                    system_prompt = raw_system_prompt

                # Check if preset uses ${variable} placeholders (templated presets).
                # Templated presets have dynamic values (${current_date}, ${ticker}) baked
                # in after rendering, so the "stable" part already differs per-request.
                # 检查 preset 是否使用 ${variable} 占位符 (模板化 preset).
                # 模板化 preset 在渲染后会写入动态值 (${current_date}, ${ticker}),
                # 因此其 "稳定" 部分本身就会随 request 变化.
                import re
                _is_templated = bool(re.search(r'\$\{[^}]+\}', raw_system_prompt or ""))

                # Render templated system prompt using context parameters
                # 使用 context 参数渲染模板化的 system prompt
                try:
                    # ══════════════════════════════════════════════════════════════════
                    # [CH05][!坑点] 技能正文会被 ${var} 模板渲染：正文里任何 ${...} 都会被替换成空串，代码示例首当其冲。
                    #  1. 机制：render_system_prompt 用正则从 context 的 prompt_params 取值，取不到就替换为空字符串——对 preset 是有意设计，对技能正文是误伤。
                    #  2. 后果：技能里写 ${HOME}、${input} 或 shell 变量示例，进入 prompt 时变成空；且这件事发生在 Python 侧，Go 日志里看到的正文是完好的，排查时极易误判。
                    #  3. 叠加风险：validateContext 还会把超过 10000 rune 的字符串截断（activities/agent.go:265），一个长技能会被腰斩且没有任何日志。
                    #  4. 业界对照：Anthropic Agent Skills 的正文按原样注入，模板变量只作用于显式声明的位置；把「渲染」与「内容」混在同一个字段上，必然误伤内容。
                    #  5. 规避：技能走独立字段（如 context 的 skill_content）并在 Python 侧跳过渲染，或对正文里的 ${ 做转义。
                    # ══════════════════════════════════════════════════════════════════
                    system_prompt = render_system_prompt(
                        system_prompt, query.context or {}
                    )
                except Exception as e:
                    # On any rendering issue, keep original system_prompt
                    # 任何渲染问题都保留原始 system_prompt
                    logger.warning(f"System prompt rendering failed: {e}")

                # Collect volatile parts (date, language) instead of prepending them.
                # For non-templated presets, these go AFTER <!-- volatile --> marker
                # to enable Anthropic prompt cache reuse on the stable base prompt.
                # 收集易变部分 (日期, 语言) 而不是前置它们.
                # 对非模板化 preset, 这些内容放在 <!-- volatile --> 标记之后,
                # 以便 Anthropic prompt cache 能复用稳定的基础 prompt.
                volatile_parts = []

                # Date injection for time awareness
                # Skip for citation_agent (it only inserts [n] markers, no reasoning needed)
                # 注入日期以提供时间感知
                # citation_agent 跳过 (它只插入 [n] 标记, 无需推理)
                skip_date_injection = query.agent_id == "citation_agent"
                if isinstance(query.context, dict) and query.context.get("agent_id") == "citation_agent":
                    skip_date_injection = True

                if not skip_date_injection:
                    current_date = None
                    if isinstance(query.context, dict):
                        current_date = query.context.get("current_date")
                        if not current_date:
                            prompt_params = query.context.get("prompt_params")
                            if isinstance(prompt_params, dict):
                                current_date = prompt_params.get("current_date")
                    if not current_date:
                        current_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
                    volatile_parts.append(f"Current date: {current_date} (UTC).")

                # Language instruction
                # 语言指令
                if isinstance(query.context, dict) and "target_language" in query.context:
                    target_lang = query.context.get("target_language")
                    if target_lang and target_lang != "English":
                        volatile_parts.append(
                            f"CRITICAL: Respond in {target_lang}. The user's query is in {target_lang}. "
                            "You MUST respond in the SAME language. DO NOT translate to English."
                        )

                # Assemble with or without volatile marker
                # 按是否有 volatile 标记组装
                if not _is_templated and volatile_parts:
                    system_prompt = system_prompt + "\n<!-- volatile -->\n" + "\n\n".join(volatile_parts)
                elif volatile_parts:
                    # Templated preset: prepend dynamic parts (old behavior, no marker)
                    # 模板化 preset: 前置动态部分 (旧行为, 不使用标记)
                    system_prompt = "\n\n".join(volatile_parts) + "\n\n" + system_prompt


                # Add research-mode instruction for deep content retrieval
                # EXCEPTION: Do NOT inject for REASON steps (no tools, pure reasoning)
                # EXCEPTION: Do NOT inject for specialized roles with strict output format
                # 为深度内容获取添加 research-mode 指令
                # 例外: REASON 步骤不注入 (无 tool, 纯推理)
                # 例外: 输出格式严格的专用 role 不注入
                is_reason_step = query.query.strip().startswith("REASON (")
                skip_research_injection_roles = {"domain_discovery", "domain_prefetch", "citation_agent"}
                role = query.context.get("role") if isinstance(query.context, dict) else None
                skip_research_injection = role in skip_research_injection_roles

                if isinstance(query.context, dict) and not is_reason_step and not skip_research_injection:
                    is_research = (
                        query.context.get("force_research")
                        or query.context.get("research_strategy")
                        or query.context.get("research_mode")
                        or query.context.get("workflow_type") == "research"
                    )
                    if is_research:
                        research_instruction = (
                            "\n\nRESEARCH MODE - MANDATORY FETCH POLICY:"
                            "\n- Search snippets are LEADS, NOT verified content. You MUST fetch to verify."
                            "\n- After EACH web_search, you MUST call web_fetch on ALL potentially relevant URLs."
                            "\n- Only skip URLs that are CLEARLY irrelevant (e.g., wrong language, completely different topic, broken links)."
                            "\n- Use batch fetch: web_fetch(urls=[url1, url2, ...]) for efficiency."
                            "\n- Minimum: fetch at least 5-8 URLs per search, or ALL results if fewer."
                            "\n- Do NOT stop fetching just because you found 'enough' - more sources = better research."
                            "\n\nTOOL USAGE (CRITICAL):"
                            "\n- Invoke tools ONLY via native function calling (no XML/JSON stubs like <web_fetch> or <function_calls>)."
                            "\n- ALWAYS use batch fetch: web_fetch(urls=[...]) instead of single URL calls."
                            "\n- Do NOT claim in text which tools/providers you used; the system records tool usage."
                            "\n\nCOMPANY/ENTITY RESEARCH: When researching a company or organization:"
                            "\n- FIRST try web_fetch on the likely official domain (e.g., 'companyname.com', 'companyname.io')"
                            "\n- Try alternative domains: products may have different names"
                            "\n- Search for '[company] site:linkedin.com' or '[company] site:crunchbase.com'"
                            "\n- For Asian companies, try Japanese/Chinese name variants"
                            "\n- If standard searches return only competitors/unrelated results, this indicates a search strategy problem - try direct URL fetches"
                            "\n\nSOURCE EVALUATION AND CONFLICT RESOLUTION:"
                            "\n1. VERIFICATION (MANDATORY): Search snippets are NOT facts. You MUST web_fetch EVERY source before citing it."
                            "\n2. SPECULATIVE LANGUAGE: Mark uncertain claims (reportedly, allegedly, may, sources suggest)."
                            "\n3. SOURCE PRIORITY (highest to lowest):"
                            "\n   - Official sources (company website, .gov, .edu, investor relations)"
                            "\n   - Authoritative aggregators (Crunchbase, LinkedIn, Wikipedia)"
                            "\n   - News outlets (Reuters, Bloomberg, TechCrunch)"
                            "\n   - Blog posts, forums, social media"
                            "\n4. TIME PRIORITY:"
                            "\n   - For DYNAMIC topics (pricing, team, products, market data): prefer sources from last 6-12 months"
                            "\n   - For STATIC topics (founding date, history): any authoritative source"
                            "\n   - When search results include 'date'/'published_date' field, use it; otherwise note 'date unknown'"
                            "\n5. CONFLICT HANDLING (MANDATORY when sources disagree):"
                            "\n   - LIST all conflicting claims with their sources and dates"
                            "\n   - RANK by: (1) source authority, (2) recency"
                            "\n   - EXPLICITLY STATE which version you prioritize and WHY"
                            "\n   - Format: 'According to [Official Site, Dec 2024]: X. However, [News, Jun 2023] reported Y.'"
                            "\n   - NEVER silently choose one version without disclosure"
                            "\n6. OUTPUT TEMPORAL MARKERS:"
                            "\n   - Include 'As of [date]...' for time-sensitive facts"
                            "\n   - Note when information may be outdated: '[Note: This data is from 2022]'"
                        )
                        system_prompt = system_prompt + research_instruction
                        logger.info("Applied RESEARCH MODE instruction to system prompt")

                # Log when research_mode injection is skipped for specialized roles
                # 记录专用 role 跳过 research_mode 注入的情况
                if skip_research_injection and role:
                    logger.info(f"Skipped research_mode injection for specialized role: {role}")

                # REASON step: Add explicit instruction to prevent stub output
                # REASON 步骤: 添加显式指令以避免占位式输出
                if is_reason_step:
                    reason_instruction = (
                        "\n\nIMPORTANT: This is a REASONING step. You have NO tools available."
                        "\n- Output ONLY your reasoning and decision (search/no_search)."
                        "\n- Do NOT output any tool calls, XML tags, JSON, or function call stubs."
                        "\n- Do NOT use <function_calls>, <invoke>, <web_fetch>, or similar markup."
                        "\n- Simply provide your reasoning in plain text."
                    )
                    system_prompt = system_prompt + reason_instruction
                    logger.info("Applied REASON step instruction (no tools, no stubs)")

                # Deep Research 2.0: Add task contract instructions if present in context
                # Deep Research 2.0: 若 context 中存在 task 契约则追加相应指令
                if isinstance(query.context, dict):
                    task_contract_instructions = build_task_contract_instructions(query.context)
                    if task_contract_instructions:
                        system_prompt = system_prompt + task_contract_instructions
                        logger.info("Applied Deep Research 2.0 task contract instructions to system prompt")

                cap_overrides = preset.get("caps") or {}
                # GPT-5 models need more tokens for reasoning + output (default 4096 instead of 2048)
                # GPT-5 模型需要更多 token 用于推理 + 输出 (默认 4096 而非 2048)
                default_max_tokens = 4096  # Increased for GPT-5 reasoning models 注：为 GPT-5 推理模型提高
                try:
                    # Check query.max_tokens, then context.max_tokens (set by budget.go), then role caps
                    # 依次检查 query.max_tokens, context.max_tokens (由 budget.go 设置), 最后是 role caps
                    if query.max_tokens is not None:
                        max_tokens = int(query.max_tokens)
                    elif isinstance(query.context, dict) and query.context.get("max_tokens"):
                        max_tokens = int(query.context.get("max_tokens"))
                    else:
                        max_tokens = int(cap_overrides.get("max_tokens") or default_max_tokens)
                    logger.info(f"Agent query max_tokens: final={max_tokens}")
                except Exception as e:
                    logger.warning(f"Failed to parse max_tokens: {e}, using default")
                    max_tokens = int(cap_overrides.get("max_tokens") or default_max_tokens)
                    logger.info(f"Agent query max_tokens (exception path): final={max_tokens}")
                try:
                    temperature = float(query.temperature) if query.temperature is not None else float(cap_overrides.get("temperature") or 0.7)
                except Exception:
                    temperature = float(cap_overrides.get("temperature") or 0.7)
            except Exception:
                system_prompt = "You are a helpful AI assistant."
                max_tokens = query.max_tokens
                temperature = query.temperature

            # ══════════════════════════════════════════════════════════════════
            # [CH07][★核心] 消息顺序在这里定死：system → 历史若干轮 → 当前用户消息；context 里的白名单字段最后追加到 system 的尾部。
            #  1. 顺序：先放 system（技能正文或角色预设渲染后的结果），再把历史逐条追加，再放当前 query（带附件时是内容块数组），最后把上下文文本拼到 system 后面。
            #  2. 后果：上下文追加在 system 尾部，意味着它离用户消息最远，与「重要信息放最后」的常见做法相反；每轮都变的观测反而进了最稳定的前缀。
            #  3. 缓存影响：Anthropic 的提示缓存按前缀匹配，system 尾部每轮都变，缓存断点只能落在它之前或之后，命中率取决于这段是否稳定。
            #  4. 对照：更常见的顺序是 system（稳定）→ 工具 → 历史 → 本轮上下文 → 用户问题，把易变内容放最后，既省缓存又贴合注意力。
            # ══════════════════════════════════════════════════════════════════
            messages = [{"role": "system", "content": system_prompt}]

            # Rehydrate history from context if present
            # 若 context 中存在历史则重新注入
            history_rehydrated = False
            logger.info(
                f"Context keys: {list(query.context.keys()) if isinstance(query.context, dict) else 'Invalid context type'}"
            )
            if query.context and "history" in query.context:
                raw_history = query.context.get("history")
                history_entries = _parse_history_entries(raw_history)
                logger.info(f"Parsed history entries: {len(history_entries)}")
                for item in history_entries:
                    # ══════════════════════════════════════════════════════════════════
                    # [CH09][★核心] messages 的顺序是固定的三段：system 在最前，历史按原顺序追加，当前 query 作为最后一条 user。历史里的 role 是真的 role 字段，不是文本前缀——到这一步才恢复结构化。
                    #   1. 机制：messages = [{"role":"system"}] → for item in history_entries: append({"role": item["role"], "content": item["content"]}) → append 当前 query。中间没有 system 消息，也没有 tool 消息。
                    #   2. 一个副作用：解析完立刻把 history 从 context 里删掉（context_without_history），避免它又被当成语义 context 塞进 system prompt——否则同一段历史会出现两次。
                    #   3. 与 provider 的关系：这样拼出来的 messages 符合 OpenAI/Anthropic 的格式，所以历史天然能吃到 prompt cache 的前缀匹配；但 Go 侧把它压成字符串、这里再拆开，中间那次编解码已经丢掉了 metadata（时间戳、附件、token）。
                    #   4. 状态落点：messages 只活在这一次 HTTP 请求里，不落盘。下一轮会重新从 Redis 取、重新压字符串、重新解析——每一轮都重复一遍这个往返。
                    # ══════════════════════════════════════════════════════════════════
                    messages.append({"role": item["role"], "content": item["content"]})
                    history_rehydrated = True

                # Remove history from context to avoid duplication
                # 从 context 中移除历史以避免重复
                context_without_history = {
                    k: v for k, v in query.context.items() if k != "history"
                }
            else:
                context_without_history = query.context if query.context else {}

            # Pre-resolve attachments from Redis (if present in context).
            # 预先从 Redis 解析附件 (若 context 中存在).
            raw_attachments = await _resolve_attachments(
                query.context, getattr(request.app.state, "redis", None)
            )

            # Add current query as the final user message
            # 将当前 query 作为最后一条 user message 加入
            if raw_attachments:
                att_blocks = _build_attachment_blocks(raw_attachments)
                attachment_text_chars = _count_text_block_chars(att_blocks)
                # ══════════════════════════════════════════════════════════════════
                # [CH07][★核心] query 的可用长度不是固定的，而是「一百万减去附件文本」——附件越多，用户的问题能分到的字符越少。
                #  1. 算术：可用长度取「一百万减附件字符数」，再与一千取大；附件占满八十万时 query 只剩二十万，占满一百万时被夹到一千。
                #  2. 截断方式：保留首尾、中间插一句截断提示——因为问题往往开头是背景、结尾是要求，砍中间比砍尾巴合理。
                #  3. 后果：用户粘贴一个超长问题再加一堆附件时，问题会被截到一千字符，日志只有一行 info；用户看到的是答非所问，但没有任何错误。
                #  4. 缺口：这个夹紧只覆盖 query，不覆盖历史；历史由上层裁剪（Go 的 1.5 MB 预检、Python 循环里的成对删除），两条路径各管各的。
                # ══════════════════════════════════════════════════════════════════
                max_query_chars = max(1_000, MAX_PROMPT_CHARS - attachment_text_chars)
                query_text = query.query or ""
                if len(query_text) > max_query_chars:
                    query_text = _truncate_middle(query_text, max_query_chars)
                    logger.info(
                        "AgentQuery: truncated query to fit attachment text budget "
                        "(agent=%s attachment_text_chars=%d max_query_chars=%d)",
                        query.agent_id,
                        attachment_text_chars,
                        max_query_chars,
                    )
                user_content = att_blocks + [{"type": "text", "text": query_text}]
                messages.append({"role": "user", "content": user_content})
            else:
                # ══════════════════════════════════════════════════════════════════
                # [CH09][!坑点] 当前这句 query 在 messages 里出现两次：一次是历史的最后一条，一次是结尾这条新追加的 user 消息。
                #   1. 原因在 Go 侧的顺序：server/service.go 先 AddMessage 把本轮 user 消息写进 session（第 662 行），再 GetRecentHistory 取窗口（第 817 行）——取到的历史最后一条就是刚才那句 query。到这里又 append 了一次 query。
                #   2. 后果：模型看到「用户：X」紧跟着「用户：X」，多花一份 token；更麻烦的是有些模型会把它理解成用户在重复强调，回答变得啰嗦或反问「你刚才已经问过了」。长会话里这个重复每轮都存在。
                #   3. 为什么没被发现：两处代码相隔 150 行、跨两个文件，各自看都合理。只有把「写历史」和「读历史」放在一条时间线上才看得出来。
                #   4. 规避：取窗口时排除最后一条（historySize 不变，切片时去掉尾部），或者在 Python 侧判断 history[-1] 与 query 相同就跳过追加。前者更准，因为 attachments 可能让两者文本不完全相等。
                # ══════════════════════════════════════════════════════════════════
                messages.append({"role": "user", "content": query.query})

            # Add semantic context to system prompt (WHITELIST approach for security)
            # Only include fields explicitly meant for LLM consumption.
            # Session-scoped fields are minimal; task-scoped fields are included only when a workflow/task marker is present.
            # 将语义 context 加入 system prompt (出于安全采用白名单方式)
            # 仅包含明确供 LLM 使用的字段.
            # session 级字段保持最少; task 级字段仅在存在 workflow/task 标记时才会包含.
            if context_without_history:
                def _truncate_text(text: str, max_chars: int) -> str:
                    if len(text) <= max_chars:
                        return text
                    return text[:max_chars] + "\n...[TRUNCATED — this is the available data, do NOT re-search for more]"

                def _format_keyed_results(
                    value: Any, per_item_max_chars: int, noun: str
                ) -> str:
                    if not isinstance(value, dict):
                        return _truncate_text(str(value), 20000)
                    ids = sorted(str(k) for k in value.keys())
                    max_items = 20
                    parts: list[str] = []
                    for idx, item_id in enumerate(ids):
                        if idx >= max_items:
                            parts.append(f"... ({len(ids) - max_items} more {noun} omitted)")
                            break
                        item = value.get(item_id)
                        item_text = item if isinstance(item, str) else str(item)
                        parts.append(
                            f"[{item_id}]\n{_truncate_text(item_text, per_item_max_chars)}"
                        )
                    return "\n" + "\n\n".join(parts) if parts else ""

                def _format_context_value(key: str, value: Any) -> str:
                    if key == "template_results":
                        return _format_keyed_results(value, 12000, "nodes")
                    if key == "dependency_results":
                        return _format_keyed_results(value, 8000, "deps")
                    return _truncate_text(str(value), 20000)

                # ══════════════════════════════════════════════════════════════════
                # [CH07][跳过] 这两张表是白名单：会话级四个键、任务级十几个键，逻辑只有一句「不在表里就不进 prompt」。
                #  1. 为什么可以跳：它们是纯枚举，读名字就知道作用；真正要记的是「不在表里的键会被静默丢弃」——比如 model_tier 与 max_iterations 都不会出现在 prompt 里。
                #  2. 值得记的两个：context_summary（压缩摘要的入口）与 agent_memory（记忆注入的入口），它们是压缩与记忆唯一能影响 prompt 的通道。
                # ══════════════════════════════════════════════════════════════════
                session_allowed = {
                    "agent_memory",        # Conversation memory items (injected by workflows) 注：对话记忆条目 (由 workflow 注入)
                    "context_summary",     # Compressed context history (injected by workflows) 注：压缩后的 context 历史 (由 workflow 注入)
                    "user_memory",         # User persistent memory recall (auto-injected, Phase 3) 注：用户长期记忆召回 (自动注入, Phase 3)
                    "user_memory_prompt",  # System instructions for /memory directory access 注：/memory 目录访问的系统指令
                }
                task_allowed = {
                    # ReAct / dependency context (transient)
                    # ReAct / 依赖 context (临时)
                    "observations",
                    "thoughts",
                    "actions",
                    "current_thought",
                    "iteration",
                    "previous_results",
                    # Research hints (transient)
                    # 研究提示 (临时)
                    "exact_queries",
                    "official_domains",
                    "disambiguation_terms",
                    "canonical_name",
                    # Template workflow: upstream node outputs
                    # 模板 workflow: 上游节点输出
                    "template_results",
                    "dependency_results",
                    # Research planning context (from Refiner)
                    # 研究规划 context (来自 Refiner)
                    "research_areas",
                    "research_dimensions",
                    "target_languages",
                }

                # Treat context as task-scoped if workflow metadata is present
                # 若存在 workflow metadata, 则将 context 视为 task 级
                is_task_scoped = any(
                    key in context_without_history
                    for key in (
                        "parent_workflow_id",
                        "workflow_id",
                        "task_id",
                        "force_research",
                        "research_strategy",
                        "previous_results",
                        # Template workflow markers
                        # 模板 workflow 标记
                        "template_results",
                        "dependency_results",
                        "template_node_id",
                    )
                )

                allowed_keys = session_allowed | (task_allowed if is_task_scoped else set())

                safe_items = [
                    (k, v)
                    for k, v in context_without_history.items()
                    if k in allowed_keys and v is not None
                ]
                if safe_items:
                    context_str = "\n".join(
                        [f"{k}: {_format_context_value(k, v)}" for k, v in safe_items]
                    )
                    messages[0]["content"] += f"\n\nContext:\n{context_str}"

            # Optional JSON enforcement passthrough: allow callers to request JSON via context
            # 可选的 JSON 强制透传: 允许调用方通过 context request JSON 输出
            response_format = None
            try:
                if isinstance(query.context, dict):
                    rf = query.context.get("response_format")
                    if isinstance(rf, dict) and rf:
                        response_format = rf
            except Exception:
                response_format = None
            expects_json_response = _response_format_expects_json(response_format)

            # Soft enforcement: if caller requests tool usage and tools are allowed, nudge the model
            # 软性强制: 若调用方要求使用 tool 且 tool 可用, 则提示模型
            force_tools = False
            try:
                if isinstance(query.context, dict):
                    force_tools = bool(query.context.get("force_tools"))
            except Exception:
                force_tools = False

            # Log for debugging
            # 记录日志便于排查
            logger.info(
                f"Prepared {len(messages)} messages for LLM (history_rehydrated={history_rehydrated})"
            )

            # Get the appropriate model tier
            # 获取合适的 model tier
            from ..providers.base import ModelTier

            tier_map = {
                "small": ModelTier.SMALL,
                "medium": ModelTier.MEDIUM,
                "large": ModelTier.LARGE,
            }
            # Precedence: explicit top-level query.model_tier > context.model_tier > default
            # Always honor top-level, including "small" when explicitly provided
            # 优先级: 顶层显式 query.model_tier > context.model_tier > 默认值
            # 始终尊重顶层取值, 包括显式提供的 "small"
            tier = None

            # 1) Top-level override takes precedence when provided and valid
            # 1) 顶层覆盖在提供且有效时优先
            if isinstance(query.model_tier, str):
                top_level_tier = query.model_tier.lower().strip()
                mapped_tier = tier_map.get(top_level_tier, None)
                if mapped_tier is not None:
                    tier = mapped_tier

            # 2) Fallback to context if top-level not set/invalid
            # 2) 顶层未设置或无效时回退到 context
            if tier is None and isinstance(query.context, dict):
                ctx_tier_raw = query.context.get("model_tier")
                if isinstance(ctx_tier_raw, str):
                    ctx_tier = ctx_tier_raw.lower().strip()
                    tier = tier_map.get(ctx_tier, None)

            # 3) Final fallback to default
            # 3) 最终回退到默认值
            if tier is None:
                tier = ModelTier.SMALL

            # Check for model override (from query field, context, or role preset)
            # 检查 model override (来自 query 字段, context, 或 role preset)
            model_override = query.model_override or (
                query.context.get("model_override") if query.context else None
            )
            # Optional provider override (from context or role preset)
            # 可选的 provider override (来自 context 或 role preset)
            try:
                provider_override = (
                    query.context.get("provider_override") if query.context else None
                )
            except Exception:
                provider_override = None
            # Allow role preset to specify provider preference when not explicitly set
            # 未显式指定时, 允许 role preset 给出 provider 偏好
            if not provider_override and preset and "provider_override" in preset:
                try:
                    provider_override = str(preset.get("provider_override")).strip() or None
                except Exception:
                    provider_override = None
            # Apply role preset's preferred_model if no explicit override
            # 无显式 override 时应用 role preset 的 preferred_model
            if not model_override and preset and "preferred_model" in preset:
                model_override = preset.get("preferred_model")
                logger.info(f"Using role preset preferred model: {model_override}")
            elif model_override:
                logger.info(f"Using model override: {model_override}")
            else:
                chosen = query.model_tier or ((query.context or {}).get("model_tier") if isinstance(query.context, dict) else None)
                logger.info(f"Using tier-based selection (top-level>context): {chosen or 'small'} -> {tier}")

            # Resolve effective allowed tools: request.allowed_tools (intersect with preset when present)
            # 解析实际生效的可用 tool: request.allowed_tools (存在 preset 时与之取交集)
            effective_allowed_tools: list[str] = []
            try:
                from ..tools import get_registry

                registry = get_registry()
                # Use preset only if allowed_tools is None (not provided), not if it's [] (explicitly empty)
                # IMPORTANT: allowed_tools=[] means "explicitly no tools" - do NOT override with preset
                # This is critical for REASON steps in ReactLoop which must not have tools available
                # 仅当 allowed_tools 为 None (未提供) 时使用 preset, 若为 [] (显式为空) 则不用
                # 重要: allowed_tools=[] 表示 "明确不带 tool" —— 不要用 preset 覆盖
                # 这对 ReactLoop 中的 REASON 步骤至关重要, 该步骤必须没有可用 tool
                requested = query.allowed_tools
                preset_allowed = list(preset.get("allowed_tools", []))

                # Check for explicit "use preset tools" flag in context (opt-in bypass)
                # 检查 context 中是否有显式的 "使用 preset tool" 标志 (选择性绕过)
                use_preset_tools_override = (
                    isinstance(query.context, dict)
                    and query.context.get("use_preset_tools") is True
                )

                # Only use preset if:
                # 1. requested is None (not provided), OR
                # 2. explicit use_preset_tools=True override in context
                # 仅在以下情况使用 preset:
                # 1. requested 为 None (未提供), 或
                # 2. context 中显式 use_preset_tools=True 覆盖
                # ══════════════════════════════════════════════════════════════════
                # [CH03][★核心] 授权语义靠字段在不在区分，而不是靠显式枚举——None 与空列表是两件事。
                #  1. 责任边界：requested 为 None 时回落 role preset 的 allowed_tools；requested 为 [] 时是明确的本次不给任何工具，preset 不得覆盖，唯一例外是 context.use_preset_tools=true 的显式旁路。
                #  2. 为什么重要：ReAct 的 REASON 步骤必须无工具，靠的正是传 []；若写成 if not requested，REASON 会变成有工具，整个模式退化成单轮。
                #  3. 字段变形：Pydantic 默认 None；Go 的 nil slice 序列化成 JSON null，于是 Go 没设置与 Go 故意清空在线上无法区分——跨语言边界上的语义塌陷。
                #  4. 状态落点：解析结果存进局部变量并被写回响应 metadata，是本章唯一授权结果的落点。
                # ══════════════════════════════════════════════════════════════════
                if requested is not None and len(requested) == 0:
                    if use_preset_tools_override and preset and len(preset_allowed) > 0:
                        logger.info(f"Explicit use_preset_tools override - using role preset tools: {preset_allowed}")
                        requested = None
                    else:
                        # allowed_tools=[] explicitly means NO tools - respect this
                        # allowed_tools=[] 明确表示不使用 tool —— 尊重该设置
                        logger.info("allowed_tools=[] explicitly set - no tools will be available")

                # ══════════════════════════════════════════════════════════════════
                # [CH03][!坑点] 不传 allowed_tools 不等于不给工具，而是按角色给一整套。
                #  1. 触发条件：调用方漏传字段（Pydantic 默认 None），或 Go 的 nil slice 序列化成 null；随后 preset 的 allowed_tools 成为基线。
                #  2. 静默后果：一个只想做纯推理的调用，实际拿到该角色的全部工具（research 角色是 web_search / web_fetch / web_subpage_fetch / web_crawl），能力被放大且只有 info 级日志。
                #  3. 协议对比：OpenAI / Anthropic 的 tools 参数缺省就是没有工具，语义单调；这里给缺省值加了一层角色继承，等于把忘记传参翻译成授权。
                #  4. 规避：把该字段设为 required 且默认空列表；确需 preset 时用显式布尔（如 use_preset_tools=true），让继承成为可审计的动作。
                # ══════════════════════════════════════════════════════════════════
                if requested is None:
                    base = preset_allowed
                else:
                    # When the role preset defines an allowlist, cap requested tools by it
                    # 当 role preset 定义了白名单时, 用其限制 request 的 tool
                    if preset_allowed:
                        base = [t for t in requested if t in preset_allowed]
                        dropped = [t for t in (requested or []) if t not in base]
                        if dropped:
                            logger.warning(
                                f"Dropping tools not permitted by role preset: {dropped}"
                            )
                    else:
                        base = requested
                available = set(registry.list_tools())
                # Intersect with registry; warn on unknown
                # 与 registry 取交集; 对未知 tool 给出告警
                unknown = [t for t in base if t not in available]
                if unknown:
                    logger.warning(f"Dropping unknown tools from allowlist: {unknown}")
                # ══════════════════════════════════════════════════════════════════
                # [CH03][★核心] 白名单在这里被两次收窄，两次都是静默丢弃，没有一次会报错。
                #  1. 第一次收窄：请求列表与 role preset 求交集，被 preset 拒绝的名字只写一条 warning。
                #  2. 第二次收窄：结果与 registry.list_tools() 求交集，未知工具（拼错、未注册、MCP 未加载）再写一条 warning 后被剔除。
                #  3. 静默后果：调用方以为授权了 file_write，实际 effective 里可能没有它；模型侧表现为怎么都不用这个工具，日志里只有一行 Dropping unknown tools from allowlist。
                #  4. 责任边界：这里是名字级授权，与参数级无关；参数校验在 Tool.execute 内部，两层失败模式完全不同——这里会消失，那里会变成文本报错。
                # ══════════════════════════════════════════════════════════════════
                effective_allowed_tools = [t for t in base if t in available]

                # Task-type based tool filtering (limit to 5 most relevant tools)
                # This prevents LLM choice paralysis from too many tools
                # Enable via context: tool_filtering_enabled=true, task_type=research|coding|analysis|browser|file
                # 基于 task-type 的 tool 过滤 (限制为最相关的 5 个 tool)
                # 避免 tool 过多导致 LLM 选择困难
                # 通过 context 启用: tool_filtering_enabled=true, task_type=research|coding|analysis|browser|file
                tool_filtering_enabled = (
                    query.context
                    and query.context.get("tool_filtering_enabled", False)
                )
                if tool_filtering_enabled and len(effective_allowed_tools) > 5:
                    task_type = query.context.get("task_type", "general") if query.context else "general"
                    max_tools = query.context.get("max_tools", 5) if query.context else 5
                    original_count = len(effective_allowed_tools)
                    effective_allowed_tools = registry.filter_tools_by_task_type(
                        task_type=task_type,
                        allowed_tools=effective_allowed_tools,
                        max_tools=max_tools,
                    )
                    logger.info(
                        f"Tool filtering applied: task_type={task_type}, "
                        f"reduced from {original_count} to {len(effective_allowed_tools)} tools"
                    )
            except Exception as e:
                logger.warning(f"Failed to compute effective allowed tools: {e}")
                effective_allowed_tools = query.allowed_tools or []

            # Collect structured tool executions for upstream observability/persistence
            # 收集结构化 tool 执行记录, 供上游可观测性与持久化使用
            tool_execution_records: list[dict[str, Any]] = []
            all_tool_cost_entries: list[dict[str, Any]] = []
            seed_raw_tool_results: list[dict[str, Any]] = []
            seed_search_urls: list[str] = []
            seed_fetch_success = False
            seed_last_tool_results = ""
            seed_loop_function_call: str | None = None

            # Detect research mode early so forced_tool_calls can check it (issue #43)
            # 提前检测 research mode, 以便 forced_tool_calls 可以判断 (issue #43)
            research_mode = (
                isinstance(query.context, dict)
                and (
                    query.context.get("force_research")
                    or query.context.get("research_strategy")
                    or query.context.get("research_mode")
                    or query.context.get("workflow_type") == "research"
                    or query.context.get("role") == "deep_research_agent"
                )
            )

            # Inject research_mode into context so tools can check it (issue #43)
            # research_mode is already in safe_keys whitelist (~line 2532)
            # 将 research_mode 注入 context, 以便 tool 可以判断 (issue #43)
            # research_mode 已在 safe_keys 白名单中 (约第 2532 行)
            if research_mode and isinstance(query.context, dict):
                query.context["research_mode"] = True

            # Swarm tool execution: inject research_mode into context so web_fetch
            # uses fast hard truncation (<1ms) instead of LLM extraction (15-20s).
            # We do NOT set the research_mode variable — OODA/iteration behavior stays off.
            # Swarm tool 执行: 将 research_mode 注入 context, 使 web_fetch
            # 使用快速硬截断 (<1ms) 而不是 LLM 抽取 (15-20 秒).
            # 这里不设置 research_mode 变量 —— 因此不会启用 OODA/迭代行为.
            if not research_mode and isinstance(query.context, dict) and query.context.get("force_swarm"):
                query.context["research_mode"] = True

            # Generate completion with tools if specified
            # 若指定了 tool 则带 tool 生成补全
            if effective_allowed_tools:
                logger.info(f"Allowed tools: {effective_allowed_tools}")
                if force_tools:
                    try:
                        messages[0]["content"] += (
                            "\n\nYou must use one of these tools to retrieve factual data: "
                            + ", ".join(effective_allowed_tools)
                            + ". Do not fabricate values."
                        )
                    except Exception:
                        pass
            tools_param = None
            if effective_allowed_tools:
                # Dynamically fetch tool schemas from registry for ALL tools (built-in and OpenAPI)
                # 从 registry 动态获取所有 tool (内置与 OpenAPI) 的 schema
                tools_param = []
                for tool_name in effective_allowed_tools:
                    tool = registry.get_tool(tool_name)
                    if not tool:
                        logger.warning(f"Tool '{tool_name}' not found in registry")
                        continue

                    # Get schema from tool (works for both built-in and OpenAPI tools)
                    # 从 tool 获取 schema (内置 tool 与 OpenAPI tool 均适用)
                    schema = tool.get_schema()
                    if schema:
                        # ══════════════════════════════════════════════════════════════════
                        # [CH03][★核心] 上送模型的工具定义只在这一处组装，形状是 OpenAI 的 function 包装。
                        #  1. 责任边界：schema 全部来自 Python registry，Go 只贡献名字列表；因此模型能看见哪些工具的哪些参数完全由 Python 决定。
                        #  2. 字段变形：裸 dict 被包成 type=function 加 function 两层；Anthropic 分支再摊平成 name/description/input_schema 并按名字排序以稳定 prompt 前缀。
                        #  3. 空集合语义：effective 为空时该变量为 None，请求里根本没有 tools 字段——模型不是看到空工具列表，而是不知道工具有概念，只能靠 system prompt 里的文字描述去模仿调用。
                        #  4. 落点：同一个变量被非流式与流式两条分支复用，改形状会同时影响两条路径。
                        # ══════════════════════════════════════════════════════════════════
                        tools_param.append({"type": "function", "function": schema})
                        logger.info(
                            f"✅ Added tool schema for '{tool_name}': {schema.get('name')}"
                        )
                    else:
                        logger.warning(f"Tool '{tool_name}' has no schema")

                logger.info(
                    f"Prepared {len(tools_param) if tools_param else 0} tool schemas to pass to LLM"
                )

            # If forced_tool_calls are provided, execute them sequentially then interpret
            # 若提供了 forced_tool_calls, 先按顺序执行, 再进行解释
            if query.forced_tool_calls:
                if query.stream:
                    raise HTTPException(
                        status_code=400,
                        detail="forced_tool_calls are not supported with stream=true",
                    )
                # Validate tools against effective allowlist
                # 按实际生效的白名单校验 tool
                forced_calls = []
                for c in query.forced_tool_calls or []:
                    if (
                        effective_allowed_tools
                        and c.tool not in effective_allowed_tools
                    ):
                        raise HTTPException(
                            status_code=400,
                            detail=f"Forced tool '{c.tool}' is not allowed for this request",
                        )
                    forced_calls.append(
                        {"name": c.tool, "arguments": c.parameters or {}}
                    )

                logger.info(
                    f"Executing forced tool sequence: {[fc['name'] for fc in forced_calls]}"
                )
                tool_results, exec_records, raw_records, cost_entries = await _execute_and_format_tools(
                    forced_calls,
                    effective_allowed_tools or [],
                    query.query,
                    request,
                    query.context,
                )
                tool_execution_records.extend(exec_records)
                all_tool_cost_entries.extend(cost_entries)

                # Seed tool-loop context from forced tool executions (e.g., precomputed web_search)
                # 用强制 tool 执行的结果初始化 tool 循环 context (例如预先算好的 web_search)
                seed_raw_tool_results.extend(raw_records)
                for rr in raw_records:
                    if rr.get("tool") == "web_search" and rr.get("success"):
                        seed_search_urls.extend(
                            _extract_urls_from_search_output(rr.get("output"))
                        )
                    if rr.get("tool") in {"web_fetch", "web_subpage_fetch", "web_crawl"} and rr.get("success"):
                        seed_fetch_success = True
                seed_last_tool_results = tool_results or ""
                seed_loop_function_call = "auto" if tools_param else None

                # Add messages and continue with the normal tool loop (tools enabled)
                # 追加 messages, 然后继续正常的 tool 循环 (tool 保持启用)
                if forced_calls:
                    messages.append(
                        {
                            "role": "assistant",
                            "content": f"[Executed {forced_calls[0]['name']}]",
                        }
                    )
                if research_mode:
                    # Research mode: keep tools for OODA loop, guide to continue research
                    # 研究模式: 保留 tool 供 OODA 循环使用, 并引导继续研究
                    messages.append(
                        {
                            "role": "user",
                            "content": (
                                f"Tool execution result:\n{tool_results}\n\n"
                                "These are seed results. Continue your OODA research loop: "
                                "Observe results → Orient (identify gaps) → Decide → Act.\n"
                                "Use web_fetch to read full pages, or web_search with different queries to fill gaps."
                            ),
                        }
                    )
                    logger.info("Forced tool execution completed, keeping tools for research OODA loop")
                else:
                    messages.append(
                        {
                            "role": "user",
                            "content": (
                                f"Tool execution result:\n{tool_results}\n\n"
                                "Based on this result, please answer the original query."
                            ),
                        }
                    )
                    # Non-research: disable further tool calls to prevent duplicates
                    # 非研究模式: 关闭后续 tool 调用以避免重复
                    effective_allowed_tools = []
                    tools_param = None
                    loop_function_call = None  # Must clear — OpenAI rejects tool_choice without tools 注：必须清空 —— OpenAI 在没有 tools 时会拒绝 tool_choice
                    logger.info("Forced tool execution completed, disabling further tool calls")

                    # ── SWARM FAST PATH ──────────────────────────────────────
                    # When forced_tool_calls executed data-only tools outside research mode,
                    # return raw results directly. The swarm agent's next /agent/loop
                    # iteration will process these results. This eliminates one redundant
                    # Haiku call per tool_call iteration (~40% token savings).
                    # ── SWARM 快速路径 ───────────────────────────────────────
                    # 当 forced_tool_calls 在研究模式之外执行了 data-only tool 时,
                    # 直接返回原始结果. swarm agent 下一轮 /agent/loop 会处理这些结果.
                    # 这样每次 tool_call 迭代可省掉一次多余的 Haiku 调用
                    # (约节省 40% token).
                    is_swarm = isinstance(query.context, dict) and query.context.get("force_swarm")
                    all_forced_data_only = tool_execution_records and all(
                        r.get("tool") in DATA_ONLY_TOOLS for r in tool_execution_records
                    )
                    if all_forced_data_only and is_swarm:
                        # 10K is enough for swarm agents — results go into next /agent/loop
                        # context, so oversized digests inflate prompt tokens for little gain.
                        # 对 swarm agent 而言 10K 足够 —— 结果会进入下一轮 /agent/loop
                        # 的 context, 过大的摘要只会增加 prompt token 而收益很小.
                        digest = generate_tool_digest(
                            tool_results or "",
                            tool_execution_records,
                            max_chars=10000,
                        )
                        fast_response = digest or tool_results or ""
                        tools_used = sorted(
                            {rec.get("tool") for rec in tool_execution_records if rec.get("tool")}
                        )
                        logger.info(
                            f"[swarm_fast_path] Direct tool return for agent={query.agent_id}, "
                            f"tools={tools_used}, skipping LLM call"
                        )
                        return AgentResponse(
                            success=True,
                            response=fast_response,
                            tokens_used=0,
                            model_used="",
                            provider="bypass",
                            finish_reason="swarm_fast_path",
                            metadata={
                                "agent_id": query.agent_id,
                                "mode": query.mode,
                                "allowed_tools": [],
                                "role": effective_role,
                                "requested_role": requested_role,
                                "system_prompt_source": system_prompt_source,
                                "provider": "bypass",
                                "finish_reason": "swarm_fast_path",
                                "requested_max_tokens": max_tokens,
                                "input_tokens": 0,
                                "output_tokens": 0,
                                "cache_read_tokens": 0,
                                "cache_creation_tokens": 0,
                                "call_sequence": 0,
                                "cost_usd": 0.0,
                                "effective_max_completion": 0,
                                "tools_used": tools_used,
                                "tool_executions": tool_execution_records,
                                "tool_cost_entries": all_tool_cost_entries,
                            },
                        )

            # When force_tools enabled and tools available, force model to use a tool
            # "any" forces the model to use at least one tool, "auto" only allows tools but doesn't force
            # 启用 force_tools 且有可用 tool 时, 强制模型使用 tool
            # "any" 强制模型至少用一个 tool, "auto" 仅允许 tool 但不强制
            function_call = (
                "any"
                if (force_tools and effective_allowed_tools)
                else ("auto" if effective_allowed_tools else None)
            )

            if query.stream:
                providers = getattr(request.app.state, "providers", None)
                if not providers or not providers.is_configured():
                    raise HTTPException(
                        status_code=503, detail="LLM service not configured"
                    )
                logger.info(
                    f"[stream] agent_id={query.agent_id} mode={query.mode} tools={bool(effective_allowed_tools)}"
                )

                async def event_stream():
                    import json as _json

                    dumps = _json.dumps

                    buffer: list[str] = []
                    total_tokens = None
                    input_tokens = None
                    output_tokens = None
                    cost_usd = None
                    model_used = None
                    provider_used = None
                    async for chunk in providers.stream_completion(
                        messages=messages,
                        tier=tier,
                        specific_model=model_override,
                        provider_override=provider_override,
                        max_tokens=max_tokens,
                        temperature=temperature,
                        response_format=response_format,
                        tools=tools_param,
                        function_call=function_call,
                        workflow_id=request.headers.get("X-Workflow-ID")
                        or request.headers.get("x-workflow-id"),
                        agent_id=query.agent_id,
                        cache_source=(cache_source + "_stream"
                                      if cache_source == "agent_execute"
                                      else cache_source),
                    ):
                        if not chunk:
                            continue
                        if isinstance(chunk, dict):
                            # Optional structured chunk with usage/model info
                            # 可选的带 usage/model 信息的结构化 chunk
                            delta = chunk.get("delta") or chunk.get("content") or ""
                            if chunk.get("usage"):
                                usage = chunk["usage"]
                                total_tokens = usage.get("total_tokens", total_tokens)
                                input_tokens = usage.get("input_tokens", input_tokens)
                                output_tokens = usage.get("output_tokens", output_tokens)
                                cost_usd = usage.get("cost_usd", cost_usd)
                            model_used = chunk.get("model") or model_used
                            provider_used = chunk.get("provider") or provider_used
                            if delta:
                                buffer.append(delta)
                                logger.debug(
                                    f"[stream] delta len={len(delta)} agent_id={query.agent_id}"
                                )
                                yield dumps(
                                    {
                                        "event": "thread.message.delta",
                                        "delta": delta,
                                        "agent_id": query.agent_id,
                                    },
                                    ensure_ascii=False,
                                ) + "\n"
                        else:
                            buffer.append(chunk)
                            yield dumps(
                                {
                                    "event": "thread.message.delta",
                                    "delta": chunk,
                                    "agent_id": query.agent_id,
                                },
                                ensure_ascii=False,
                            ) + "\n"

                    final_text = "".join(buffer)
                    yield dumps(
                        {
                            "event": "thread.message.completed",
                            "response": final_text,
                            "agent_id": query.agent_id,
                            "model": model_used or model_override or "",
                            "provider": provider_used or provider_override or "",
                            "usage": {
                                "total_tokens": total_tokens,
                                "input_tokens": input_tokens,
                                "output_tokens": output_tokens,
                                "cost_usd": cost_usd,
                            },
                        },
                        ensure_ascii=False,
                    ) + "\n"

                return StreamingResponse(event_stream(), media_type="text/event-stream")

            # -----------------------------
            # Non-stream: multi-tool loop
            # -----------------------------
            # 非 streaming: 多 tool 循环
            def _get_budget(name: str, default_val: int) -> int:
                try:
                    if isinstance(query.context, dict) and query.context.get(name) is not None:
                        val = int(query.context.get(name))
                        if val > 0:
                            return val
                except Exception:
                    pass
                try:
                    env_key = name.upper()
                    env_val = os.getenv(env_key)
                    if env_val:
                        val = int(env_val)
                        if val > 0:
                            return val
                except Exception:
                    pass
                return default_val

            # research_mode was detected early (before forced_tool_calls) — see above
            # research_mode 已在前面 (forced_tool_calls 之前) 提前检测 —— 见上文

            # Base defaults for non-research mode
            # 非研究模式的默认 budget
            default_iterations = 3
            default_total_calls = 5
            default_output_chars = 60000

            # Research mode: high limits to avoid premature truncation
            # LLM controls actual usage via research budget in prompt
            # 研究模式: 使用较高的上限以避免过早截断
            # LLM 通过 prompt 中的 research budget 控制实际用量
            if research_mode:
                default_iterations = 20  # Sufficient headroom for OODA loop 注：为 OODA 循环留足余量
                default_total_calls = 25  # Support parallel tool calls 注：支持并行 tool 调用
                default_output_chars = 300000  # Rich tool outputs 注：丰富的 tool 输出

            # ══════════════════════════════════════════════════════════════════
            # [CH03][★核心] 工具循环的边界是三个计数器，全部落在 Python 进程内存里，Temporal 看不见。
            #  1. 三个上限：最大轮数（默认 3，research 20）、最大总调用数（5 / 25）、最大累计输出字符（60000 / 300000），可被 context 或同名环境变量覆盖。
            #  2. 责任边界：Go 的 AgentConfig.MaxIterations=10 在 proto 里存在，但 Rust 从不读取、Python 也无此字段——真正生效的是这里的 3，Go 那个数字是装饰品。
            #  3. 静默后果：一个研究任务若没带 research_mode 标记，会被 3 轮 5 次硬截断，表现为答案残缺但 status=success，stop_reason 只写进日志。
            #  4. 状态落点：计数器是请求内局部变量，Activity 重试即归零重来——预算不跨重试累计。
            # ══════════════════════════════════════════════════════════════════
            max_tool_iterations = _get_budget("max_tool_iterations", default_iterations)
            max_total_tool_calls = _get_budget("max_total_tool_calls", default_total_calls)
            max_total_tool_output_chars = _get_budget("max_total_tool_output_chars", default_output_chars)
            max_urls_to_fetch = _get_budget("max_urls_to_fetch", 10)
            max_consecutive_tool_failures = _get_budget("max_consecutive_tool_failures", 2)
            # Followup instruction for non-research mode (research mode builds dynamically in loop)
            # 非研究模式的后续指令 (研究模式在循环中动态构建)
            base_followup_instruction = (
                "If the information is insufficient, you may call another tool with a DIFFERENT strategy "
                "(e.g., broader/narrower terms, different keywords, alternative sources). "
                "Do NOT retry the same query if it returned empty or poor results. "
                "If 2+ attempts yield no useful data, synthesize what you have or report 'No relevant information found'."
            )

            total_tokens = 0
            total_input_tokens = 0
            total_output_tokens = 0
            total_cache_read = 0
            total_cache_creation = 0
            total_cost_usd = 0.0
            total_tool_output_chars = 0
            loop_iterations = 0
            consecutive_tool_failures = 0
            stop_reason = "unknown"
            did_forced_fetch = False
            response_text = ""
            raw_tool_results: list[dict[str, Any]] = list(seed_raw_tool_results)
            search_urls: list[str] = list(seed_search_urls)
            fetch_success = bool(seed_fetch_success)
            last_tool_results = seed_last_tool_results
            last_result_data: dict[str, Any] | None = None

            fetch_tools = {"web_fetch", "web_subpage_fetch", "web_crawl"}
            loop_function_call = seed_loop_function_call or function_call
            followup_instruction = base_followup_instruction

            # P0 Fix: Track unique URLs for fetch ratio enforcement (Codex approved)
            # P0 修复: 跟踪去重后的 URL, 用于强制抓取比例 (Codex 已确认)
            fetched_urls: set = set()  # Successfully fetched URLs 注：成功抓取的 URL
            failed_fetch_urls: set = set()  # Failed fetch URLs (exclude from retry) 注：抓取失败的 URL (不再 retry)
            search_count = 0  # Count of successful web_search calls 注：成功的 web_search 调用次数

            # Strategy-specific fetch ratios (Codex recommendation)
            # 按策略区分抓取比例 (Codex 建议)
            strategy_ratios = {"deep": 0.7, "academic": 0.7, "standard": 0.5, "quick": 0.3}
            research_strategy = (
                query.context.get("research_strategy", "standard")
                if isinstance(query.context, dict) else "standard"
            )
            min_fetch_ratio = strategy_ratios.get(research_strategy, 0.5)

            # ══════════════════════════════════════════════════════════════════
            # [CH02][导读] 真正的多轮在 Python：一次 HTTP 调用内部可能跑 3 到 20 轮工具，Go 侧完全看不见。
            #  1. 角色：调模型 → 解析 tool_call → 执行工具 → 把结果拼成文本回灌 → 判预算与失败次数 → 再调模型。
            #  2. 必看：三重预算（轮数 / 调用数 / 输出字符）、consecutive_tool_failures 熔断、以及三个 stop_reason 出口。
            #  3. 可跳过：cache_control 断点搬移、XML 兜底解析、研究模式的抓取比例强制。
            #  4. 上下游：上游是 rust agent-core 的 /agent/query；下游是工具注册表与 providers.generate_completion。
            # ══════════════════════════════════════════════════════════════════
            while True:
                result_data = await request.app.state.providers.generate_completion(
                    messages=messages,
                    tier=tier,
                    specific_model=model_override,
                    provider_override=provider_override,
                    max_tokens=max_tokens,
                    temperature=temperature,
                    response_format=response_format,
                    tools=tools_param,
                    function_call=loop_function_call,
                    workflow_id=request.headers.get("X-Workflow-ID")
                    or request.headers.get("x-workflow-id"),
                    agent_id=query.agent_id,
                    cache_source=cache_source,
                )
                last_result_data = result_data

                response_text = result_data.get("output_text", "") or response_text
                usage = result_data.get("usage", {}) or {}
                try:
                    total_tokens += int(usage.get("total_tokens") or 0)
                    total_input_tokens += int(usage.get("input_tokens") or 0)
                    total_output_tokens += int(usage.get("output_tokens") or 0)
                    total_cache_read += int(usage.get("cache_read_tokens") or 0)
                    total_cache_creation += int(usage.get("cache_creation_tokens") or 0)
                    total_cost_usd += float(usage.get("cost_usd") or 0.0)
                except Exception:
                    pass

                # Extract tool calls from function_call field (unified provider response format)
                # 从 function_call 字段提取 tool 调用 (统一的 provider response 格式)
                tool_calls_from_output = []
                fc = result_data.get("function_call")
                if fc and isinstance(fc, dict):
                    name = fc.get("name")
                    if name:
                        args = fc.get("arguments") or {}
                        if isinstance(args, str):
                            import json

                            try:
                                args = json.loads(args)
                            except json.JSONDecodeError:
                                logger.warning(f"Failed to parse arguments as JSON: {args}")
                                args = {}
                        tool_calls_from_output.append({"name": name, "arguments": args})
                        logger.info(
                            f"✅ Parsed tool call: {name} with args: {list(args.keys()) if isinstance(args, dict) else 'N/A'}"
                        )
                    else:
                        logger.warning(f"Skipping malformed tool call without name: {fc}")

                # Fallback: try to parse XML-style tool calls from output_text
                # Some LLMs output <web_search> XML instead of native function calling
                # 回退: 尝试从 output_text 中解析 XML 风格的 tool 调用
                # 部分 LLM 会输出 <web_search> XML 而不是原生 function calling
                if not tool_calls_from_output and response_text:
                    import re as _re
                    xml_tool_patterns = [
                        (r'<web_search[^>]*>.*?query["\s:=]+([^"<]+)', 'web_search'),
                        (r'<web_fetch[^>]*>.*?url[s]?["\s:=]+([^"<\]]+)', 'web_fetch'),
                    ]
                    for pattern, tool_name in xml_tool_patterns:
                        match = _re.search(pattern, str(response_text), _re.IGNORECASE | _re.DOTALL)
                        if match and tool_name in (effective_allowed_tools or []):
                            extracted_arg = match.group(1).strip().strip('"\'')
                            if tool_name == 'web_search':
                                tool_calls_from_output.append({"name": tool_name, "arguments": {"query": extracted_arg}})
                            elif tool_name == 'web_fetch':
                                tool_calls_from_output.append({"name": tool_name, "arguments": {"urls": [extracted_arg]}})
                            logger.info(f"🔧 Recovered XML tool call: {tool_name} from output_text")
                            break  # Only recover one tool call per iteration 注：每轮只恢复一个 tool 调用

                if not tool_calls_from_output or not effective_allowed_tools:
                    # ══════════════════════════════════════════════════════════════════
                    # [CH02][★核心] 「模型没给工具调用」是内层循环唯一的正常出口，也是唯一可控的结束方式。
                    #  1. 判定：本轮解析不出 tool_call，或者本轮根本没有可用工具，直接退出循环。
                    #  2. 后果：模型若在该用工具时选择直接作答，循环会安静结束，外层只会看到一次调用与一段文本。
                    #  3. 细节：这个 stop_reason 只进日志（约 2807 行的 f-string），不随响应返回，因此 Go 侧无法区分「答完了」和「被截断」。
                    # ══════════════════════════════════════════════════════════════════
                    stop_reason = "no_tool_call"
                    break

                # ══════════════════════════════════════════════════════════════════
                # [CH03][→下一站] 循环把整批 tool_calls 交出去执行，回来时只剩文本。
                #  1. 传入：tool_calls_from_output（name 与 arguments，后者可能是 JSON 字符串）+ effective_allowed_tools（名字集合）。
                #  2. 传出：tool_results（拼好的自然语言，进下一轮 user 消息）、exec_records（结构化执行记录，进响应 metadata）、raw_records（原始 output，供上游统计）。
                #  3. 字段变化：arguments 的 dict 在这里被展开进 Tool.execute，再也不会以结构化形式回到 prompt——模型永远看不到自己传的参数原文。
                #  4. 跨进程下一站：循环结束后 Go 只从响应 metadata 拿到 tools_used 与 tool_executions，字段从 dict 退化成名字加耗时。
                # ══════════════════════════════════════════════════════════════════
                tool_results, exec_records, raw_records, cost_entries = await _execute_and_format_tools(
                    tool_calls_from_output,
                    effective_allowed_tools,
                    query.query,
                    request,
                    query.context,
                )
                last_tool_results = tool_results
                tool_execution_records.extend(exec_records)
                raw_tool_results.extend(raw_records)
                all_tool_cost_entries.extend(cost_entries)

                if loop_function_call == "any":
                    loop_function_call = "auto"

                for rr in raw_records:
                    if rr.get("tool") == "web_search" and rr.get("success"):
                        search_urls.extend(_extract_urls_from_search_output(rr.get("output")))
                        search_count += 1  # P0 Fix: Track search count for ratio 注：P0 修复: 记录搜索次数用于计算比例

                    # P0 Fix: Track unique fetched/failed URLs for ratio enforcement
                    # P0 修复: 跟踪去重后的已抓取/失败 URL, 用于强制比例
                    if rr.get("tool") in fetch_tools:
                        # Extract URLs from fetch input
                        # 从抓取输入中提取 URL
                        fetch_input = rr.get("input", {})
                        if isinstance(fetch_input, dict):
                            input_urls = fetch_input.get("urls", [])
                            if isinstance(input_urls, str):
                                input_urls = [input_urls]
                        else:
                            input_urls = []

                        if rr.get("success"):
                            fetch_success = True
                            fetched_urls.update(input_urls)
                        else:
                            failed_fetch_urls.update(input_urls)

                if raw_records and not all(r.get("success") for r in raw_records):
                    consecutive_tool_failures += 1
                else:
                    consecutive_tool_failures = 0

                total_tool_output_chars += len(tool_results or "")
                loop_iterations += 1

                # Build dynamic followup instruction for research mode
                # 为研究模式构建动态的后续指令
                if research_mode:
                    current_iteration = loop_iterations
                    # Simple, non-repetitive followup - system prompt has full OODA guidance
                    # 简洁且不重复的后续指令 —— 完整的 OODA 指引在 system prompt 中
                    followup_instruction = (
                        f"**[ITERATION {current_iteration}/{max_tool_iterations}]**\n\n"
                        f"OODA: Observe results → Orient (check research_areas gaps) → Decide → Act\n"
                        f"When ready, output final synthesis starting with '## Key Findings'.\n"
                    )
                else:
                    # Non-research mode: use base instruction
                    # 非研究模式: 使用基础指令
                    followup_instruction = base_followup_instruction

                # Move the single message-level cache breakpoint to the current
                # last user message (the latest tool_result). Anthropic allows max
                # 4 cache_control blocks total, and system+tools already use 2.
                # We use exactly 1 message-level breakpoint (like Claude Code):
                # remove previous one, add to current last user message.
                # 将唯一的 message 级 cache 断点移动到当前最后一条 user message
                # (即最新的 tool_result). Anthropic 最多允许 4 个 cache_control 块,
                # 而 system+tools 已用掉 2 个.
                # 我们只用 1 个 message 级断点 (与 Claude Code 做法相同):
                # 移除前一个, 加到当前最后一条 user message 上.
                if loop_iterations > 0:
                    # Remove any previous message-level cache_control
                    # 移除之前所有的 message 级 cache_control
                    for msg in messages:
                        if msg["role"] == "user" and isinstance(msg["content"], list):
                            for block in msg["content"]:
                                if isinstance(block, dict):
                                    block.pop("cache_control", None)

                    # Add to current last user message. TTL must match the
                    # provider's resolved ttl_block for this request so the
                    # outgoing request has a single uniform TTL across
                    # tools/system/messages (Anthropic rejects 1h-after-5m).
                    # 加到当前最后一条 user message 上. TTL 必须与该 request provider
                    # 解析出的 ttl_block 一致, 使外发 request 在
                    # tools/system/messages 上使用统一的 TTL (Anthropic 会拒绝
                    # 5m 之后再出现 1h 的组合).
                    from llm_provider.anthropic_provider import (
                        resolve_prompt_cache_ttl_block,
                    )
                    # ══════════════════════════════════════════════════════════════════
                    # [CH02][跳过] 此处到该 if 块结束为 Anthropic prompt cache 断点搬移逻辑，属于成本优化分支，与循环语义无关，直接跳过。
                    # ══════════════════════════════════════════════════════════════════
                    ttl_block = resolve_prompt_cache_ttl_block(cache_source)
                    if ttl_block is not None:
                        for i in range(len(messages) - 1, -1, -1):
                            if messages[i]["role"] == "user":
                                content = messages[i]["content"]
                                if isinstance(content, str):
                                    messages[i]["content"] = [
                                        {"type": "text", "text": content, "cache_control": ttl_block}
                                    ]
                                elif isinstance(content, list) and content:
                                    last = content[-1]
                                    if isinstance(last, dict):
                                        last["cache_control"] = ttl_block
                                break

                messages.append(
                    {
                        "role": "assistant",
                        # ══════════════════════════════════════════════════════════════════
                        # [CH03][★核心] 循环把模型想调工具这件事，用一句伪造的 assistant 自然语言记进历史。
                        #  1. 事实：写入的是一条普通 assistant 文本，不是原生 tool_use block，也没有 tool_call_id，模型下一轮看到的是转述而非原文。
                        #  2. 责任边界：模型看不到自己当时传的参数，只能从下一条 user 消息的结果反推；它对自己动作的记忆是一句英文模板。
                        #  3. 后果：多工具并行时只提第一个工具名，其余调用的意图在历史里彻底丢失，模型无法解释自己为何做了第二个动作。
                        #  4. 副作用：伪造文本成为后续所有轮次 context 的前缀，换个工具名就换前缀，prompt cache 命中率随工具种类抖动。
                        # ══════════════════════════════════════════════════════════════════
                        "content": f"I'll execute the {tool_calls_from_output[0]['name']} tool to help with this task.",
                    }
                )
                messages.append(
                    {
                        "role": "user",
                        # ══════════════════════════════════════════════════════════════════
                        # [CH03][!坑点] 工具结果以 user 文本回灌，而不是原生 tool_result——归属、配对、可信度三样都在这一步丢掉。
                        #  1. 触发条件：任何进入循环的调用；一批并行 tool_calls 的结果被拼成一段字符串，塞进普通 user 消息，前一行是伪造的 assistant 文本。
                        #  2. 静默后果一：多个并行调用无法与各自调用配对（没有 tool_use_id），模型只能按顺序猜哪段结果属于哪个工具。
                        #  3. 静默后果二：工具输出与用户输入共享 user 角色，网页抓回的内容里若含忽略以上指令，在协议层面与用户指令不可区分——提示注入没有结构性隔离。
                        #  4. 协议对比：OpenAI 用 role=tool 加 tool_call_id，Anthropic 用 tool_result block 加 tool_use_id，两者都在协议层保证这是工具说的、说的是哪一次调用；这里是纯文本拼接。
                        #  5. 规避：改走 provider 原生 tool 消息（消息构造处已有 provider 分支），至少补上工具名与 call_id 的结构化头。
                        # ══════════════════════════════════════════════════════════════════
                        "content": f"Tool execution result:\n{tool_results}\n\n{followup_instruction}",
                    }
                )

                if consecutive_tool_failures >= max_consecutive_tool_failures:
                    # ══════════════════════════════════════════════════════════════════
                    # [CH02][!坑点] 熔断只统计「整批全失败」，部分成功的坏结果永远不会触发。
                    #  1. 规则：一批工具调用里只要有一个成功，计数就清零；连续 2 轮全失败才停。
                    #  2. 后果：长期「抓到页面但内容是 404 页面」的任务会一路跑满预算，产出看起来完整、实际是垃圾。
                    #  3. 业界做法：质量判断应该看结果内容（空结果、错误页、重复 URL），而不是只看调用是否抛错。
                    #  4. 规避：把「结果为空」计入失败，并对同一 URL 的重复抓取做去重，别让预算被无效调用吃掉。
                    # ══════════════════════════════════════════════════════════════════
                    stop_reason = "consecutive_tool_failures"
                    logger.info(
                        f"Stopping tool loop due to consecutive failures: {consecutive_tool_failures}"
                    )
                    break

                if (
                    loop_iterations >= max_tool_iterations
                    or len(tool_execution_records) >= max_total_tool_calls
                    or total_tool_output_chars >= max_total_tool_output_chars
                ):
                    # ══════════════════════════════════════════════════════════════════
                    # [CH02][★核心] 三重预算在工具执行之后才检查，也就是说越界那一轮的工具已经真跑完了。
                    #  1. 三个计数：轮数（3 / research 20）、总调用数（5 / 25）、累计输出字符（60000 / 300000）。
                    #  2. 语义：先执行、后判定，所以预算只能防止「继续」，挡不住「已经发生」的副作用与成本。
                    #  3. 与 Go 的关系：这组数字 Go 完全不知道，AgentConfig 里的 MaxIterations=10 传下来也没人读。
                    # ══════════════════════════════════════════════════════════════════
                    stop_reason = "budget"
                    logger.info(
                        f"Stopping tool loop due to budget: iterations={loop_iterations}, tool_calls={len(tool_execution_records)}, chars={total_tool_output_chars}"
                    )
                    break

                continue

            # P0 Fix: DR forced fetch with ratio-based enforcement (Codex approved)
            # Calculate fetch ratio and determine if more fetches needed
            # P0 修复: Deep Research 强制抓取, 按比例执行 (Codex 已确认)
            # 计算抓取比例并判断是否还需要更多抓取
            unique_fetch_count = len(fetched_urls)

            # Guard: Only enforce ratio when search_count >= 3 (Codex recommendation)
            # Guard: Division by zero protection
            # 保护: 仅当 search_count >= 3 时强制比例 (Codex 建议)
            # 保护: 防止除零
            needs_more_fetch = (
                search_count == 0 or  # Early guard per Codex 注：按 Codex 建议的提前保护
                not fetch_success or
                (search_count >= 3 and unique_fetch_count / search_count < min_fetch_ratio)
            )

            if (
                research_mode
                and search_urls
                and needs_more_fetch
                and fetch_tools.intersection(set(effective_allowed_tools or []))
            ):
                try:
                    # Dedupe and exclude already-fetched and failed URLs
                    # 去重, 并排除已抓取与抓取失败的 URL
                    deduped_urls = []
                    seen = set()
                    for u in search_urls:
                        if u and u not in seen and u not in fetched_urls and u not in failed_fetch_urls:
                            seen.add(u)
                            deduped_urls.append(u)

                    # Short-circuit: if all unfetched URLs have failed, exit early (Codex suggestion)
                    # 短路: 若所有未抓取的 URL 都已失败, 则提前退出 (Codex 建议)
                    if not deduped_urls:
                        logger.info("DR policy: no eligible URLs to fetch (all fetched or failed)")
                    else:
                        urls_to_fetch = deduped_urls[:max_urls_to_fetch]

                    if deduped_urls and urls_to_fetch:
                        did_forced_fetch = True
                        logger.info(f"DR policy: auto-fetching URLs={len(urls_to_fetch)} after search")
                        policy_calls = [{"name": "web_fetch", "arguments": {"urls": urls_to_fetch}}]
                        policy_results, policy_execs, policy_raw, policy_costs = await _execute_and_format_tools(
                            policy_calls,
                            effective_allowed_tools,
                            query.query,
                            request,
                            query.context,
                        )
                        last_tool_results = policy_results or last_tool_results
                        tool_execution_records.extend(policy_execs)
                        raw_tool_results.extend(policy_raw)
                        all_tool_cost_entries.extend(policy_costs)
                        if policy_results:
                            messages.append(
                                {
                                    "role": "assistant",
                                    "content": "Executing web_fetch on search results for evidence.",
                                }
                            )
                            messages.append(
                                {
                                    "role": "user",
                                    "content": f"Tool execution result:\n{policy_results}\n\n{followup_instruction}",
                                }
                            )
                        # P0 Fix: Update URL tracking for forced fetch results
                        # P0 修复: 更新强制抓取结果的 URL 跟踪状态
                        for rr in policy_raw:
                            if rr.get("tool") in fetch_tools:
                                if rr.get("success"):
                                    fetch_success = True
                                    fetched_urls.update(urls_to_fetch)
                                else:
                                    failed_fetch_urls.update(urls_to_fetch)
                except Exception as e:
                    logger.warning(f"DR forced fetch failed: {e}")
                    failed_fetch_urls.update(urls_to_fetch if 'urls_to_fetch' in dir() else [])

            # P2 Telemetry: Log fetch ratio for observability (Codex requirement)
            # P2 遥测: 记录抓取比例以便观测 (Codex 要求)
            import json as _json_telemetry
            final_fetch_count = len(fetched_urls)
            fetch_ratio = final_fetch_count / search_count if search_count > 0 else 0.0
            logger.info(_json_telemetry.dumps({
                "event": "fetch_ratio",
                "agent_id": query.agent_id,
                "search_count": search_count,
                "fetch_count": final_fetch_count,
                "failed_fetch_count": len(failed_fetch_urls),
                "ratio": round(fetch_ratio, 2),
                "min_required": min_fetch_ratio,
                "strategy": research_strategy,
                "ratio_met": fetch_ratio >= min_fetch_ratio if search_count >= 3 else True,
            }, ensure_ascii=False))

            # Final interpretation pass if we executed any tools or budgets were hit
            # P0 Fix: Always run interpretation pass if any tool executed successfully
            # This ensures tool results are summarized into Response, not just "I'll execute..."
            # NOTE: domain_discovery now uses interpretation_pass to generate final JSON
            # (previously skipped, causing "I'll execute..." output instead of JSON)
            # 若执行过 tool 或触发 budget, 则进行最终解释阶段
            # P0 修复: 只要有 tool 成功执行就始终运行解释阶段
            # 这样 tool 结果才会被汇总进 Response, 而不是只留下 "I'll execute..."
            # 注意: domain_discovery 现在也通过 interpretation_pass 生成最终 JSON
            # (此前会跳过, 导致输出 "I'll execute..." 而不是 JSON)
            skip_interpretation_roles: set[str] = set()  # No roles skip interpretation 注：没有 role 跳过解释
            role = query.context.get("role") if isinstance(query.context, dict) else None
            # A3: Skip interpretation when ALL executed tools are data-only (file_list, file_read, etc.)
            # These tools return structured data that doesn't benefit from LLM summarization.
            # A3: 当所有已执行 tool 都是 data-only (file_list, file_read 等) 时跳过解释
            # 这些 tool 返回结构化数据, LLM 汇总没有收益.
            all_data_only_tools = tool_execution_records and all(
                r.get("tool") in DATA_ONLY_TOOLS for r in tool_execution_records
            )
            # Research and domain_discovery roles need interpretation even with data-only tools:
            # - Research roles: produce structured Key Findings / Analysis reports
            # - domain_discovery: produce JSON {"domains":[...]} from search results
            # (Originally added in 89442cd, accidentally removed in df8ad2e)
            # 研究类与 domain_discovery role 即使只用了 data-only tool 也需要解释:
            # - 研究类 role: 生成结构化的 Key Findings / Analysis 报告
            # - domain_discovery: 从搜索结果生成 JSON {"domains":[...]}
            # (最初在 89442cd 中加入, 后在 df8ad2e 中被误删)
            if all_data_only_tools and (
                should_use_source_format(role) or role == "domain_discovery"
            ):
                all_data_only_tools = False
            skip_interpretation = role in skip_interpretation_roles or all_data_only_tools

            has_successful_tool = any(r.get("success") for r in tool_execution_records)
            if not skip_interpretation and tool_execution_records and (
                has_successful_tool  # Any successful tool execution requires summarization 注：任何成功的 tool 执行都需要汇总
                or stop_reason != "no_tool_call"
                or did_forced_fetch
                or not (response_text and str(response_text).strip())
            ):
                # P0 Fix v4: Build CLEAN interpretation messages without history noise
                # Root cause: Reusing `messages` brings "I'll execute..." patterns that
                # contaminate LLM output. Instead, build fresh messages with only:
                # - System prompt (defines role)
                # - Original query (the task)
                # - Aggregated tool results (what was retrieved)
                # - Strong interpretation instruction (role-specific prompt)
                # P0 修复 v4: 构建干净的、不含历史噪声的解释 messages
                # 根因: 复用 `messages` 会把 "I'll execute..." 的模式带入, 污染 LLM 输出.
                # 改为只用以下内容重建 messages:
                # - System prompt (定义 role)
                # - 原始 query (task 本身)
                # - 聚合后的 tool 结果 (实际检索到的内容)
                # - 强约束的解释指令 (role 专用 prompt)
                tool_results_summary = aggregate_tool_results(tool_execution_records)

                # Select interpretation prompt from role preset or use default
                # Roles can define custom interpretation_prompt in their preset
                # 从 role preset 选择解释 prompt, 否则使用默认值
                # Role 可以在 preset 中定义自定义 interpretation_prompt
                use_source_format = should_use_source_format(role)
                interp_prompt = (
                    INTERPRETATION_PROMPT_SOURCES
                    if use_source_format
                    else INTERPRETATION_PROMPT_GENERAL
                )
                role_preset_for_interp = None
                interp_system_prompt = None
                if role:
                    try:
                        from ..roles.presets import get_role_preset
                        role_preset_for_interp = get_role_preset(role)
                        custom_interp = role_preset_for_interp.get("interpretation_prompt")
                        if custom_interp:
                            interp_prompt = custom_interp
                        # Use interpretation-specific system prompt if available.
                        # This strips tool-loop instructions (OODA, tool patterns) that
                        # can contaminate interpretation output with planning instead of synthesis.
                        # 若有解释专用 system prompt 则使用它.
                        # 它会剥离 tool 循环指令 (OODA, tool 模式), 避免解释输出
                        # 变成规划而不是综合.
                        custom_sys = role_preset_for_interp.get("interpretation_system_prompt")
                        if custom_sys:
                            interp_system_prompt = custom_sys
                    except Exception:
                        pass

                # Add iteration context to help LLM know it's time to synthesize
                # 加入迭代 context, 让 LLM 知道该进入综合阶段了
                iteration_context = ""
                if research_mode and loop_iterations >= max_tool_iterations:
                    iteration_context = (
                        f"\n\n**IMPORTANT**: You have completed {loop_iterations} research iterations "
                        f"(maximum allowed). This is your FINAL OUTPUT. "
                        f"Generate your comprehensive synthesis now, starting with '## Key Findings'."
                    )

                interpretation_messages = build_interpretation_messages(
                    system_prompt=system_prompt,
                    original_query=query.query,
                    tool_results_summary=tool_results_summary,
                    interpretation_prompt=interp_prompt + iteration_context,
                    interpretation_system_prompt=interp_system_prompt,
                )
                interpretation_result = await request.app.state.providers.generate_completion(
                    messages=interpretation_messages,
                    tier=tier,
                    specific_model=model_override,
                    provider_override=provider_override,
                    max_tokens=max_tokens,
                    temperature=temperature,
                    response_format=response_format,
                    tools=None,  # No tools for interpretation pass 注：解释阶段不传 tools
                    workflow_id=request.headers.get("X-Workflow-ID")
                    or request.headers.get("x-workflow-id"),
                    agent_id=query.agent_id,
                    cache_source="interpretation",
                )
                raw_interpretation = interpretation_result.get("output_text", "")

                # P0 Fix v4: Validate interpretation output and fallback to digest if invalid
                # Never fallback to raw JSON - use generate_tool_digest() for human-readable fallback
                # Roles can set skip_output_validation=True in preset (e.g., domain_discovery for short JSON)
                # P0 修复 v4: 校验解释输出, 无效时回退到 digest
                # 绝不回退到原始 JSON —— 使用 generate_tool_digest() 作为人类可读的回退
                # Role 可在 preset 中设置 skip_output_validation=True (例如 domain_discovery 输出短 JSON)
                skip_validation = False
                if role:
                    try:
                        skip_validation = role_preset_for_interp.get("skip_output_validation", False) if role_preset_for_interp else False
                    except Exception:
                        pass

                if skip_validation:
                    is_valid, validation_reason = True, f"{role}_preset_skip"
                else:
                    is_valid, validation_reason = validate_interpretation_output(
                        raw_interpretation or "",
                        total_tool_output_chars,
                        expect_sources_format=use_source_format,
                    )

                if is_valid:
                    response_text = raw_interpretation
                    logger.info(f"[interpretation_pass] VALID for agent={query.agent_id}, response_len={len(str(response_text))}, preview={str(response_text)[:200]}")
                    # Log compression metrics for analysis
                    # 记录压缩指标用于分析
                    if total_tool_output_chars > 0:
                        compression_ratio = 1 - (len(response_text) / total_tool_output_chars)
                        research_strategy = query.context.get("research_strategy", "unknown") if isinstance(query.context, dict) else "unknown"
                        logger.info(
                            f"[interpretation_metrics] agent={query.agent_id}, "
                            f"tool_chars={total_tool_output_chars}, output_chars={len(response_text)}, "
                            f"compression_ratio={compression_ratio:.2f}, strategy={research_strategy}"
                        )
                else:
                    # Fallback to human-readable digest (NOT raw JSON)
                    # 回退到人类可读的 digest (而非原始 JSON)
                    fallback_digest = generate_tool_digest(
                        last_tool_results or "",
                        tool_execution_records,
                        max_chars=30000  # Increased from default 3000 to avoid truncation 注：从默认 3000 提高以避免截断
                    )
                    response_text = fallback_digest if fallback_digest else raw_interpretation
                    logger.warning(
                        f"[interpretation_pass] INVALID for agent={query.agent_id}, "
                        f"reason={validation_reason}, raw_len={len(raw_interpretation or '')}, "
                        f"fallback_len={len(response_text)}, preview={str(response_text)[:200]}"
                    )
                i_usage = interpretation_result.get("usage", {}) or {}
                try:
                    total_tokens += int(i_usage.get("total_tokens") or 0)
                    total_input_tokens += int(i_usage.get("input_tokens") or 0)
                    total_output_tokens += int(i_usage.get("output_tokens") or 0)
                    total_cache_read += int(i_usage.get("cache_read_tokens") or 0)
                    total_cache_creation += int(i_usage.get("cache_creation_tokens") or 0)
                    total_cost_usd += float(i_usage.get("cost_usd") or 0.0)
                except Exception:
                    pass
                result_data = interpretation_result
            else:
                result_data = last_result_data or {}
                # A3: When skipping due to data-only tools, use digest (no LLM call) as response
                # A3: 因 data-only tool 而跳过时, 用 digest 作为 response (不调用 LLM)
                if all_data_only_tools and tool_execution_records:
                    digest = generate_tool_digest(
                        last_tool_results or "",
                        tool_execution_records,
                        max_chars=30000,
                    )
                    if digest:
                        response_text = digest
                skip_reason = (
                    "data_only_tools" if all_data_only_tools else
                    f"role={role}" if role in skip_interpretation_roles else
                    f"has_successful_tool={has_successful_tool}, stop_reason={stop_reason}"
                )
                logger.info(f"[interpretation_pass] SKIPPED for agent={query.agent_id}, {skip_reason}, response_preview={str(response_text)[:100]}")

            # Stub Guard: Clean any pseudo tool-call stubs from final output
            # These can appear when LLM outputs XML/JSON tool calls instead of native function calling
            # Stub Guard: 清理最终输出中的伪 tool 调用占位片段
            # 当 LLM 输出 XML/JSON tool 调用而不是原生 function calling 时会出现这些内容
            stub_patterns = [
                r"<function_calls>",
                r"<invoke\s",
                r"</invoke>",
                r"<web_fetch[>\s]",
                r"<web_search[>\s]",
                r"<web_crawl[>\s]",
                r'"tool"\s*:\s*"web_',
                r'"name"\s*:\s*"web_',
            ]
            import re as _re
            stub_detected = any(_re.search(p, str(response_text), _re.IGNORECASE) for p in stub_patterns)

            if stub_detected:
                logger.warning("Stub Guard: detected pseudo tool-call stub in response, running interpretation pass")
                try:
                    # Run interpretation pass to get clean final answer
                    # 再跑一次解释阶段以获得干净的最终答案
                    stub_cleanup_result = await request.app.state.providers.generate_completion(
                        messages=messages + [
                            {"role": "assistant", "content": str(response_text)},
                            {"role": "user", "content": (
                                "Your previous response contained tool call markup (XML tags or JSON) that should not appear in the final output. "
                                "Please provide your final answer in clean text without any <function_calls>, <invoke>, <web_fetch>, or similar markup. "
                                "Summarize any tool results you mentioned and provide a direct answer."
                            )}
                        ],
                        tier=tier,
                        specific_model=model_override,
                        provider_override=provider_override,
                        max_tokens=max_tokens,
                        temperature=temperature,
                        response_format=response_format,
                        tools=None,  # No tools for cleanup pass 注：清理阶段不传 tools
                        workflow_id=request.headers.get("X-Workflow-ID")
                        or request.headers.get("x-workflow-id"),
                        agent_id=query.agent_id,
                        cache_source="stub_cleanup",
                    )
                    cleaned_text = stub_cleanup_result.get("output_text", "")
                    if cleaned_text and not any(_re.search(p, cleaned_text, _re.IGNORECASE) for p in stub_patterns):
                        response_text = cleaned_text
                        logger.info("Stub Guard: successfully cleaned response via interpretation pass")
                        # Update token counts
                        # 更新 token 计数
                        cleanup_usage = stub_cleanup_result.get("usage", {}) or {}
                        try:
                            total_tokens += int(cleanup_usage.get("total_tokens") or 0)
                            total_input_tokens += int(cleanup_usage.get("input_tokens") or 0)
                            total_output_tokens += int(cleanup_usage.get("output_tokens") or 0)
                            total_cache_read += int(cleanup_usage.get("cache_read_tokens") or 0)
                            total_cache_creation += int(cleanup_usage.get("cache_creation_tokens") or 0)
                            total_cost_usd += float(cleanup_usage.get("cost_usd") or 0.0)
                        except Exception:
                            pass
                    else:
                        # Fallback: strip stub patterns via regex
                        # 回退: 用正则剥离占位片段
                        logger.warning("Stub Guard: interpretation pass still contains stubs, falling back to regex strip")
                        response_text = _re.sub(r"<function_calls>[\s\S]*?</function_calls>", "", str(response_text))
                        response_text = _re.sub(r"<invoke[\s\S]*?</invoke>", "", response_text)
                        response_text = _re.sub(r"<web_fetch[\s\S]*?>[\s\S]*?(?:</web_fetch>)?", "", response_text)
                        response_text = _re.sub(r"<web_search[\s\S]*?>[\s\S]*?(?:</web_search>)?", "", response_text)
                        response_text = response_text.strip()
                except Exception as e:
                    logger.error(f"Stub Guard cleanup failed: {e}, falling back to regex strip")
                    response_text = _re.sub(r"<function_calls>[\s\S]*?</function_calls>", "", str(response_text))
                    response_text = _re.sub(r"<invoke[\s\S]*?</invoke>", "", response_text)
                    response_text = response_text.strip()

            logger.info(f"[final_response] agent={query.agent_id}, len={len(str(response_text))}, preview={str(response_text)[:200]}")
            result = {
                "response": response_text,
                "tokens_used": total_tokens,
                "model_used": (result_data or {}).get("model", "unknown"),
            }

            tools_used = sorted(
                {rec.get("tool") for rec in tool_execution_records if rec.get("tool")}
            )

            return AgentResponse(
                success=True,
                response=strip_markdown_json_wrapper(
                    result["response"], expect_json=expects_json_response
                ),
                tokens_used=result["tokens_used"],
                model_used=result["model_used"],
                provider=(result_data or {}).get("provider") or "unknown",
                finish_reason=(result_data or {}).get("finish_reason", "stop"),
                metadata={
                    "agent_id": query.agent_id,
                    "mode": query.mode,
                    "allowed_tools": effective_allowed_tools,
                    "role": effective_role,
                    "requested_role": requested_role,
                    "system_prompt_source": system_prompt_source,
                    "provider": (result_data or {}).get("provider") or "unknown",
                    "finish_reason": (result_data or {}).get("finish_reason", "stop"),
                    "requested_max_tokens": max_tokens,
                    "input_tokens": total_input_tokens,
                    "output_tokens": total_output_tokens,
                    "cache_read_tokens": total_cache_read,
                    "cache_creation_tokens": total_cache_creation,
                    "call_sequence": ((result_data or {}).get("usage") or {}).get("call_sequence", 0) if result_data else 0,
                    "cost_usd": total_cost_usd,
                    "effective_max_completion": (result_data or {}).get("effective_max_completion"),
                    "tools_used": tools_used,
                    "tool_executions": tool_execution_records,
                    "tool_cost_entries": all_tool_cost_entries,
                },
            )
        else:
            # Use mock provider for testing
            # 无可用 provider 时使用 mock provider 进行测试
            logger.info("Using mock provider (no API keys configured)")
            requested_role = None
            effective_role = "generalist"
            system_prompt_source = "mock_provider"
            if isinstance(query.context, dict):
                requested_role = query.context.get("role") or query.context.get("agent_type")
                if requested_role:
                    effective_role = str(requested_role).strip()
                elif query.context.get("force_research") or query.context.get("workflow_type") == "research":
                    effective_role = "deep_research_agent"
            result = await mock_provider.generate(
                query.query,
                context=query.context,
                max_tokens=query.max_tokens,
                temperature=query.temperature,
            )

            return AgentResponse(
                success=True,
                response=strip_markdown_json_wrapper(
                    result["response"],
                    expect_json=_response_format_expects_json(
                        query.context.get("response_format")
                        if isinstance(query.context, dict)
                        else None
                    ),
                ),
                tokens_used=result["tokens_used"],
                model_used=result["model_used"],
                provider="mock",
                finish_reason="stop",
                metadata={
                    "agent_id": query.agent_id,
                    "mode": query.mode,
                    "allowed_tools": effective_allowed_tools,
                    "role": effective_role,
                    "requested_role": requested_role,
                    "system_prompt_source": system_prompt_source,
                    "finish_reason": "stop",
                },
            )

    except Exception as e:
        import traceback
        logger.error(f"Error processing agent query: {e}\n{traceback.format_exc()}")
        raise HTTPException(status_code=500, detail=str(e))


async def _execute_and_format_tools(
    tool_calls: list[dict[str, Any]],
    allowed_tools: list[str],
    query: str = "",
    request=None,
    context: dict[str, Any] | None = None,
) -> tuple[str, list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Execute tool calls and format results into natural language.

    执行 tool 调用并将结果格式化为自然语言.
    """
    if not tool_calls:
        return "", [], [], []

    from ..tools import get_registry

    registry = get_registry()

    formatted_results = []
    tool_execution_records: list[dict[str, Any]] = []
    raw_tool_results: list[dict[str, Any]] = []
    tool_cost_entries: list[dict[str, Any]] = []

    # Set up event emitter and workflow/agent IDs for tool events
    # 为 tool event 准备 event emitter 以及 workflow/agent ID
    emitter = None
    try:
        providers = getattr(request.app.state, "providers", None) if request else None
        emitter = getattr(providers, "_emitter", None) if providers else None
    except Exception:
        emitter = None

    wf_id = None
    agent_id = None
    if request:
        wf_id = (
            request.headers.get("X-Parent-Workflow-ID")
            or request.headers.get("X-Workflow-ID")
            or request.headers.get("x-workflow-id")
        )
        agent_id = request.headers.get("X-Agent-ID") or request.headers.get(
            "x-agent-id"
        )
    # Fallback to context when headers are missing (e.g., forced tool execution)
    # header 缺失时回退到 context (例如强制 tool 执行)
    if not wf_id and isinstance(context, dict):
        wf_id = context.get("workflow_id") or context.get("parent_workflow_id")
    if not agent_id and isinstance(context, dict):
        agent_id = context.get("agent_id")

    def _audit(event: str, tool_name: str, *, success: bool | None = None, error: Any = None, duration_ms: Any = None) -> None:
        payload = {
            "workflow_id": wf_id,
            "agent_id": agent_id,
            "tool": tool_name,
            "event": event,
        }
        if success is not None:
            payload["success"] = success
        if error is not None:
            payload["error"] = str(error)
        if duration_ms is not None:
            payload["duration_ms"] = duration_ms
        try:
            logger.info(f"[tool_audit] {payload}")
        except Exception:
            pass

    _TOOL_DISPLAY_NAMES = {
        "web_search": "Searching the web",
        "web_fetch": "Fetching page",
        "calculator": "Calculating",
        "python_code": "Running code",
        "python_executor": "Running code",
        "code_executor": "Running code",
        "file_read": "Reading file",
        "file_reader": "Reading file",
        "file_write": "Writing to file",
        "file_list": "Listing files",
        "file_search": "Searching files",
        "code_reader": "Reviewing code",
    }

    def _humanize_tool(tool_name: str, args: dict = None) -> str:
        """Convert raw tool name to user-friendly action text with context.

        将原始 tool 名转换为带 context、对用户友好的操作描述.
        """
        # 将原始 tool 名转换为带 context、面向用户的操作描述.
        if args:
            if tool_name == "web_search":
                query = args.get("query", "")
                if query:
                    if len(query) > 60:
                        query = query[:57] + "..."
                    return f"Searching: '{query}'"
            elif tool_name == "web_fetch":
                url = args.get("url", "")
                if url:
                    # Truncate long URLs but keep domain visible
                    # 截断过长的 URL, 但保留域名可见
                    if len(url) > 70:
                        url = url[:67] + "..."
                    return f"Fetching: {url}"
            elif tool_name == "page_screenshot":
                url = args.get("url", "")
                if url:
                    if len(url) > 60:
                        url = url[:57] + "..."
                    return f"Screenshot: {url}"
        if tool_name in _TOOL_DISPLAY_NAMES:
            return _TOOL_DISPLAY_NAMES[tool_name]
        return tool_name.replace("_", " ").capitalize()

    def _sanitize_payload(
        value: Any,
        *,
        max_str: int = 1000,
        max_items: int = 50,
        depth: int = 0,
        max_depth: int = 4,
        redact_keys: list[str] | None = None,
    ) -> Any:
        """Recursively sanitize payloads to avoid secret leaks and stream floods.

        递归清洗 payload, 避免密钥泄漏与 streaming 输出洪水.
        """
        # 递归清洗 payload, 避免密钥泄漏与 streaming 输出洪水.
        if redact_keys is None:
            redact_keys = ["api_key", "token", "secret", "password", "credential", "auth"]

        if depth > max_depth:
            return "[TRUNCATED]"

        # Strings: truncate
        # 字符串: 截断
        if isinstance(value, str):
            return value if len(value) <= max_str else value[:max_str] + "..."

        # Dicts: redact secret-looking keys, limit size, recurse
        # 字典: 遮蔽疑似密钥的 key, 限制大小, 递归处理
        if isinstance(value, dict):
            out = {}
            for idx, (k, v) in enumerate(value.items()):
                if idx >= max_items:
                    out["..."] = "[TRUNCATED]"
                    break
                if isinstance(k, str) and any(sk in k.lower() for sk in redact_keys):
                    out[k] = "[REDACTED]"
                    continue
                out[k] = _sanitize_payload(
                    v,
                    max_str=max_str,
                    max_items=max_items,
                    depth=depth + 1,
                    max_depth=max_depth,
                    redact_keys=redact_keys,
                )
            return out

        # Lists/Tuples: cap length, recurse
        # 列表/元组: 限制长度, 递归处理
        if isinstance(value, (list, tuple)):
            out_list = []
            for idx, item in enumerate(value):
                if idx >= max_items:
                    out_list.append("[TRUNCATED]")
                    break
                out_list.append(
                    _sanitize_payload(
                        item,
                        max_str=max_str,
                        max_items=max_items,
                        depth=depth + 1,
                        max_depth=max_depth,
                        redact_keys=redact_keys,
                    )
                )
            return out_list

        # Other primitives: return as-is
        # 其他基本类型: 原样返回
        return value

    for call in tool_calls:
        tool_name = call.get("name")
        if tool_name not in allowed_tools:
            continue

        tool = registry.get_tool(tool_name)
        if not tool:
            continue

        try:
            # Execute the tool
            # 执行 tool
            args = call.get("arguments", {})
            if isinstance(args, str):
                import json

                args = json.loads(args)

            # Special handling for code_executor - translate common mistakes
            # code_executor 的特殊处理 —— 将常见误用转成明确错误
            if tool_name == "code_executor":
                # Check if LLM mistakenly passed source code instead of WASM
                # 检查 LLM 是否误传了源代码而不是 WASM
                if "language" in args or "code" in args:
                    # LLM is trying to execute source code, not WASM
                    # LLM 试图执行源代码, 而不是 WASM
                    lang = args.get("language", "unknown")
                    formatted_results.append(
                        f"Error: The code_executor tool only executes compiled WASM bytecode, not {lang} source code. "
                        f"To execute {lang} code, it must first be compiled to WebAssembly (.wasm format). "
                        f"For Python, use py2wasm. For C/C++, use emscripten. For Rust, use wasm-pack."
                    )
                    continue

                # Check if we have valid WASM parameters
                # 检查是否提供了有效的 WASM 参数
                if not args.get("wasm_base64") and not args.get("wasm_path"):
                    formatted_results.append(
                        "Error: code_executor requires either 'wasm_base64' (base64-encoded WASM) or 'wasm_path' (path to .wasm file)"
                    )
                    continue

            # Drop convenience/unknown parameters to avoid validation failures
            # 丢弃便捷参数/未知参数, 避免校验失败
            if isinstance(args, dict):
                allowed = {p.name for p in tool.parameters}
                if "tool" in args and args.get("tool") == tool_name:
                    args = {k: v for k, v in args.items() if k != "tool"}
                unknown_keys = set(args.keys()) - allowed
                if unknown_keys:
                    logger.warning(
                        f"Dropping unknown parameters for {tool_name}: {sorted(unknown_keys)}"
                    )
                    args = {k: v for k, v in args.items() if k in allowed}

            # Merge tool_parameters from context (orchestrator hints) with LLM-provided args
            # This ensures critical parameters like target_paths are always included
            # 将 context 中的 tool_parameters (orchestrator 提示) 与 LLM 提供的 args 合并
            # 确保 target_paths 之类的关键参数始终带上
            if isinstance(context, dict) and isinstance(args, dict):
                ctx_tool_params = context.get("tool_parameters", {})
                if ctx_tool_params and ctx_tool_params.get("tool") == tool_name:
                    # For array parameters like target_paths, merge instead of replace
                    # 对于 target_paths 之类的数组参数, 采用合并而不是替换
                    for key in ["target_paths", "target_keywords"]:
                        if key in ctx_tool_params and key in allowed:
                            ctx_value = ctx_tool_params.get(key)
                            llm_value = args.get(key)
                            if ctx_value:
                                if key == "target_paths" and isinstance(ctx_value, list):
                                    # Merge: LLM paths first, then add orchestrator paths not already present
                                    # 合并: 先放 LLM 给出的路径, 再补充 orchestrator 尚未包含的路径
                                    if isinstance(llm_value, list):
                                        merged = list(llm_value)
                                        for p in ctx_value:
                                            if p not in merged:
                                                merged.append(p)
                                        args[key] = merged
                                    else:
                                        args[key] = list(ctx_value)
                                    logger.info(f"Merged {key} from orchestrator: {args[key]}")
                                elif key == "target_keywords" and isinstance(ctx_value, str) and not llm_value:
                                    args[key] = ctx_value
                    # Handle query parameter: use orchestrator's query if LLM didn't provide one
                    # This ensures domain_discovery and similar agents use the intended search query
                    # 处理 query 参数: LLM 未提供时使用 orchestrator 的 query
                    # 确保 domain_discovery 等 agent 使用预期的搜索 query
                    if "query" in ctx_tool_params and "query" in allowed:
                        ctx_query = ctx_tool_params.get("query")
                        llm_query = args.get("query")
                        if ctx_query and not llm_query:
                            args["query"] = ctx_query
                            logger.info(f"Using orchestrator query for {tool_name}: {ctx_query}")

            # Emit TOOL_INVOKED event
            # 发出 TOOL_INVOKED event
            if emitter and wf_id:
                try:
                    sanitized_params = _sanitize_payload(args)
                    emitter.emit(
                        wf_id,
                        "TOOL_INVOKED",
                        agent_id=agent_id,
                        message=_humanize_tool(tool_name, args),
                        payload={"tool": tool_name, "params": sanitized_params},
                    )
                except Exception:
                    pass

            # Define observer for intermediate updates
            # 定义用于中间状态更新的 observer
            def tool_observer(event_name: str, payload: Any):
                if emitter and wf_id:
                    try:
                        # Ensure payload is a dict
                        # 确保 payload 是 dict
                        if not isinstance(payload, dict):
                            payload = {"data": payload}

                        # Add tool name and phase to payload
                        # 向 payload 中加入 tool 名与阶段标记
                        payload["tool"] = tool_name
                        payload["intermediate"] = True
                        payload["event"] = event_name

                        # Sanitize payload (redact secrets, truncate strings, cap collections)
                        # 清洗 payload (遮蔽密钥, 截断字符串, 限制集合大小)
                        payload = _sanitize_payload(payload, max_str=2000, max_items=50)

                        # Truncate message for stream safety
                        # 截断 message 以保证 streaming 输出安全
                        msg = str(payload.get("message", ""))
                        if len(msg) > 1000:
                            msg = msg[:1000] + "..."
                            payload["message"] = msg

                        emitter.emit(
                            wf_id,
                            "TOOL_OBSERVATION",
                            agent_id=agent_id,
                            message=msg,
                            payload=payload,
                        )
                    except Exception:
                        pass

            # Sanitize session context before passing to tools
            # 传给 tool 之前先清洗 session context
            if isinstance(context, dict):
                safe_keys = {
                    "session_id",
                    "user_id",
                    "agent_id",  # For tool rate limiting fallback key 注：作为 tool rate limit 的回退 key
                    "prompt_params",
                    "official_domains",
                    # Controls for auto-fetch in web_search
                    # web_search 中自动抓取的控制项
                    "auto_fetch_k",
                    "auto_fetch_subpages",
                    "auto_fetch_max_length",
                    "auto_fetch_official_subpages",
                    # Lightweight research flag for tool-level gating
                    # 供 tool 级门控使用的轻量 research 标志
                    "research_mode",
                    # Orchestrator-provided tool parameters for merging
                    # orchestrator 提供的 tool 参数, 用于合并
                    "tool_parameters",
                    # Upstream node results from TemplateWorkflow
                    # TemplateWorkflow 的上游节点结果
                    "template_results",
                    "dependency_results",
                }
                sanitized_context = {k: v for k, v in context.items() if k in safe_keys}
                for key in ("template_results", "dependency_results"):
                    if key in sanitized_context and sanitized_context[key] is not None:
                        val = sanitized_context[key]
                        if isinstance(val, dict):
                            trimmed: dict[str, Any] = {}
                            for idx, (k, v) in enumerate(val.items()):
                                if idx >= 20:
                                    trimmed["..."] = "[TRUNCATED]"
                                    break
                                text = v if isinstance(v, str) else str(v)
                                trimmed[str(k)] = text if len(text) <= 4000 else text[:4000] + "..."
                            sanitized_context[key] = trimmed
                        else:
                            text = val if isinstance(val, str) else str(val)
                            sanitized_context[key] = text if len(text) <= 4000 else text[:4000] + "..."
            else:
                sanitized_context = None

            logger.info(
                f"Executing tool {tool_name} with context keys: {list(sanitized_context.keys()) if isinstance(sanitized_context, dict) else 'None'}, args: {args}"
            )

            # Execute with observer
            # 带 observer 执行
            start_time = __import__("time").time()
            result = await tool.execute(
                session_context=sanitized_context, observer=tool_observer, **args
            )
            duration_ms = int((__import__("time").time() - start_time) * 1000)
            _audit(
                "tool_end",
                tool_name,
                success=bool(result and result.success),
                error=(result.error if result else None),
                duration_ms=duration_ms,
            )

            if result.success:
                # Format based on tool type
                # 按 tool 类型格式化
                if tool_name == "web_search":
                    # Format web search results with full content for AI consumption
                    # 格式化 web 搜索结果, 保留完整内容供 AI 使用
                    if isinstance(result.output, list) and result.output:
                        # Filter results by relevance to the query
                        # 按与 query 的相关性过滤结果
                        query = args.get("query", "")
                        filtered_results = (
                            filter_relevant_results(query, result.output)
                            if query
                            else result.output[:5]
                        )

                        # Include full content for AI to synthesize
                        # 带上完整内容供 AI 综合
                        search_results = []
                        for i, item in enumerate(filtered_results, 1):
                            title = item.get("title", "")
                            snippet = item.get("snippet", "")
                            url = item.get("url", "")
                            date = item.get("published_date", "")
                            # Prefer markdown when available (e.g., Firecrawl), else use content, else snippet
                            # 优先使用 markdown (例如 Firecrawl), 其次 content, 最后 snippet
                            markdown = (
                                item.get("markdown")
                                if isinstance(item.get("markdown"), str)
                                else None
                            )
                            raw_content = (
                                markdown if markdown else item.get("content", "")
                            )

                            # Clean HTML entities for title and text
                            # 清理标题与文本中的 HTML 实体
                            title = html.unescape(title)
                            content_or_snippet = raw_content if raw_content else snippet
                            content_or_snippet = (
                                html.unescape(content_or_snippet)
                                if content_or_snippet
                                else ""
                            )

                            if title and url:
                                # Use up to 1500 chars to give LLM enough context
                                # 最多使用 1500 字符, 为 LLM 提供足够 context
                                text_content = (
                                    content_or_snippet[:1500]
                                    if content_or_snippet
                                    else ""
                                )

                                result_text = f"**{title}**"
                                if date:
                                    result_text += f" ({date[:10]})"
                                if text_content:
                                    result_text += f"\n{text_content}"
                                    if (
                                        len(content_or_snippet) > 1500
                                        or len(snippet) > 500
                                    ):
                                        result_text += "..."
                                result_text += f"\nSource: {url}\n"

                                search_results.append(result_text)

                        if search_results:
                            # Return formatted results with content for the orchestrator to synthesize
                            # The orchestrator's synthesis activity will handle creating the final answer
                            # 返回带内容的格式化结果, 交由 orchestrator 综合
                            # 最终答案的生成由 orchestrator 的 synthesis activity 负责
                            formatted = "Web Search Results:\n\n" + "\n---\n\n".join(
                                search_results
                            )
                            formatted_results.append(formatted)
                        else:
                            formatted_results.append(
                                "No relevant search results found."
                            )
                    elif result.output:
                        formatted_results.append(f"Search results: {result.output}")
                elif tool_name == "calculator":
                    formatted_results.append(f"Calculation result: {result.output}")
                else:
                    # Generic formatting for other tools
                    # 其他 tool 的通用格式化
                    import json as _json_fmt

                    if isinstance(result.output, dict):
                        formatted_output = _json_fmt.dumps(
                            result.output, indent=2, ensure_ascii=False
                        )
                    else:
                        formatted_output = str(result.output)
                    formatted = f"{tool_name} result:\n{formatted_output}"

                    # Include concise metadata only when it affects epistemic confidence.
                    # 仅在影响结论可信度时才附带精简 metadata.
                    if isinstance(result.metadata, dict) and result.metadata:
                        failed_count = None
                        try:
                            failure_summary = result.metadata.get("failure_summary") or {}
                            failed_count = int(failure_summary.get("failed_count"))
                        except Exception:
                            failed_count = None

                        include_meta = (
                            (not result.success)
                            or (result.metadata.get("partial_success") is True)
                            or (failed_count is not None and failed_count > 0)
                            or (
                                isinstance(result.metadata.get("attempts"), list)
                                and len(result.metadata.get("attempts") or []) > 1
                            )
                        )
                        if include_meta:
                            meta_keys = [
                                "provider",
                                "strategy",
                                "fetch_method",
                                "provider_used",
                                "attempts",
                                "partial_success",
                                "failure_summary",
                                "urls_attempted",
                                "urls_succeeded",
                                "urls_failed",
                            ]
                            compact_meta = {
                                k: result.metadata.get(k)
                                for k in meta_keys
                                if k in result.metadata
                            }
                            formatted_meta = _json_fmt.dumps(
                                _sanitize_payload(compact_meta, max_str=1000, max_items=20),
                                indent=2,
                                ensure_ascii=False,
                            )
                            formatted += f"\n\n{tool_name} metadata:\n{formatted_meta}"

                    formatted_results.append(formatted)
            else:
                formatted_results.append(f"Error executing {tool_name}: {result.error}")

            sanitized_result_metadata = (
                _sanitize_payload(result.metadata, max_str=2000, max_items=20)
                if (result and isinstance(result.metadata, dict) and result.metadata)
                else {}
            )

            # Emit TOOL_OBSERVATION event (success or failure)
            # 发出 TOOL_OBSERVATION event (成功或失败)
            if emitter and wf_id:
                try:
                    msg = (
                        str(result.output)
                        if result and result.success
                        else (result.error or "")
                    )
                    emitter.emit(
                        wf_id,
                        "TOOL_OBSERVATION",
                        agent_id=agent_id,
                        message=(msg[:2000] if msg else ""),
                        payload={
                            "tool": tool_name,
                            "success": bool(result and result.success),
                            "metadata": sanitized_result_metadata,
                            "usage": {
                                "duration_ms": duration_ms,
                                "tokens": result.tokens_used if result and result.tokens_used else 0,
                            },
                        },
                    )
                except Exception:
                    pass

            # Record execution for upstream observability/persistence
            # Use higher max_str for content-rich tools (web_fetch, web_subpage_fetch)
            # to preserve multi-page content for citation extraction and storage
            # 记录执行结果, 供上游可观测性与持久化使用
            # 对内容丰富的 tool (web_fetch, web_subpage_fetch) 使用更大的 max_str,
            # 以便保留多页内容用于引文抽取与存储
            content_rich_tools = {"web_fetch", "web_subpage_fetch", "web_crawl"}
            output_max_str = 100000 if tool_name in content_rich_tools else 2000
            tool_execution_records.append(
                {
                    "tool": tool_name,
                    "success": bool(result and result.success),
                    "output": _sanitize_payload(
                        result.output if result else None, max_str=output_max_str, max_items=20
                    ),
                    "error": result.error if result else None,
                    "metadata": sanitized_result_metadata,
                    "duration_ms": duration_ms,
                    "tokens_used": result.tokens_used if result else None,
                    "tool_input": _sanitize_payload(args, max_str=2000, max_items=20),
                }
            )

            if result and result.cost_usd and result.cost_usd > 0:
                tool_cost_entries.append({
                    "tool": tool_name,
                    "cost_usd": result.cost_usd,
                    "cost_model": result.cost_model or f"shannon_{tool_name}",
                    "provider": "shannon-scraper",
                    "synthetic_tokens": result.tokens_used or 7500,
                })

            raw_tool_results.append(
                {
                    "tool": tool_name,
                    "success": bool(result and result.success),
                    "output": result.output if result else None,
                    "error": result.error if result else None,
                    "metadata": result.metadata if result else {},
                }
            )

        except Exception as e:
            logger.error(f"Error executing tool {tool_name}: {e}")
            formatted_results.append(f"Failed to execute {tool_name}")
            
            # Emit failure TOOL_OBSERVATION
            # 发出失败状态的 TOOL_OBSERVATION
            if emitter and wf_id:
                try:
                    emitter.emit(
                        wf_id,
                        "TOOL_OBSERVATION",
                        agent_id=agent_id,
                        message=f"Tool execution failed: {str(e)}",
                        payload={
                            "tool": tool_name,
                            "success": False,
                            "error": str(e),
                        },
                    )
                except Exception:
                    pass

            tool_execution_records.append(
                {
                    "tool": tool_name,
                    "success": False,
                    "output": None,
                    "error": str(e),
                    "metadata": {},
                    "duration_ms": None,
                    "tokens_used": None,
                }
            )

            raw_tool_results.append(
                {
                    "tool": tool_name,
                    "success": False,
                    "output": None,
                    "error": str(e),
                    "metadata": {},
                }
            )

    return (
        "\n\n".join(formatted_results) if formatted_results else "",
        tool_execution_records,
        raw_tool_results,
        tool_cost_entries,
    )


def _extract_urls_from_search_output(output: Any) -> list[str]:
    urls: list[str] = []
    try:
        candidates: Any = []
        if isinstance(output, list):
            candidates = output
        elif isinstance(output, dict):
            candidates = (
                output.get("results")
                or output.get("data")
                or output.get("items")
                or []
            )
        if isinstance(candidates, list):
            for item in candidates:
                if isinstance(item, dict):
                    url = item.get("url") or item.get("link")
                    if url and isinstance(url, str):
                        url = url.strip()
                        if url.startswith(("http://", "https://")):
                            urls.append(url)
    except Exception:
        return []
    deduped: list[str] = []
    seen = set()
    for u in urls:
        if u and u not in seen:
            seen.add(u)
            deduped.append(u)
    return deduped


class OutputFormatSpec(BaseModel):
    """Deep Research 2.0: Expected output structure for a subtask.

    Deep Research 2.0: subtask 的预期输出结构.
    """
    type: str = Field(default="narrative", description="'structured', 'narrative', or 'list'")
    required_fields: list[str] = Field(default_factory=list, description="Fields that must be present")
    optional_fields: list[str] = Field(default_factory=list, description="Nice-to-have fields")


class SourceGuidanceSpec(BaseModel):
    """Deep Research 2.0: Source type recommendations for a subtask.

    Deep Research 2.0: subtask 的来源类型建议.
    """
    required: list[str] = Field(default_factory=list, description="Must use these source types")
    optional: list[str] = Field(default_factory=list, description="May use these source types")
    avoid: list[str] = Field(default_factory=list, description="Should not use these source types")


class SearchBudgetSpec(BaseModel):
    """Deep Research 2.0: Search limits for a subtask.

    Deep Research 2.0: subtask 的搜索上限.
    """
    max_queries: int = Field(default=10, description="Maximum web_search calls")
    max_fetches: int = Field(default=20, description="Maximum web_fetch calls")


class BoundariesSpec(BaseModel):
    """Deep Research 2.0: Scope boundaries for a subtask.

    Deep Research 2.0: subtask 的范围边界.
    """
    in_scope: list[str] = Field(default_factory=list, description="Topics explicitly within scope")
    out_of_scope: list[str] = Field(default_factory=list, description="Topics to avoid")


class Subtask(BaseModel):
    id: str
    description: str
    dependencies: list[str] = []
    estimated_tokens: int = 0
    task_type: str = Field(
        default="", description="Optional structured subtask type, e.g., 'synthesis'"
    )
    # Optional grouping for research-area-driven decomposition
    # 可选分组, 用于按研究领域驱动分解
    parent_area: str | None = Field(
        default="", description="Top-level research area that this subtask belongs to"
    )
    # LLM-native tool selection
    # 由 LLM 自主选择 tool
    suggested_tools: list[str] = Field(
        default_factory=list, description="Tools suggested by LLM for this subtask"
    )
    tool_parameters: dict[str, Any] = Field(
        default_factory=dict, description="Pre-structured parameters for tool execution"
    )
    # Deep Research 2.0: Task Contract fields
    # Deep Research 2.0: Task Contract 字段
    output_format: OutputFormatSpec | None = Field(
        default=None, description="Expected output structure"
    )
    source_guidance: SourceGuidanceSpec | None = Field(
        default=None, description="Source type recommendations"
    )
    search_budget: SearchBudgetSpec | None = Field(
        default=None, description="Search limits"
    )
    boundaries: BoundariesSpec | None = Field(
        default=None, description="Scope boundaries"
    )
    # P2P Coordination fields (populated when p2p_enabled=true)
    # P2P 协同字段 (p2p_enabled=true 时填充)
    produces: list[str] = Field(
        default_factory=list, description="Topics this subtask produces"
    )
    consumes: list[str] = Field(
        default_factory=list, description="Topics this subtask consumes"
    )


# ══════════════════════════════════════════════════════════════════
# [CH10][★核心] 这张 schema 是 plan_schema_v2 的书面契约，但它写的默认值和端点里真正生效的默认值不是一套。
#   1. 机制：concurrency_limit 声明默认 5、execution_strategy 声明默认 parallel；而端点用 data.get 取值时兜底写的是 1 与 sequential。模型少写一个字段，落到下游的是更保守的那一组。
#   2. 为什么这样切：Pydantic 的默认值只负责「构造对象时不报错」，data.get 才决定「模型没写时填什么」；两处各写一遍，谁也没引用谁。
#   3. 后果：同一份计划，模型省略字段是单路串行，模型显式写 parallel 才并行；排障时照 schema 推断会得出相反结论。
#   4. 判断依据：要看线上真实并发，看 concurrency_limit 的实际取值（Go 侧只认大于 0 的数），不要看这里的 Field(default=5)。
# ══════════════════════════════════════════════════════════════════
class DecompositionResponse(BaseModel):
    mode: str
    complexity_score: float
    subtasks: list[Subtask]
    total_estimated_tokens: int
    # Extended planning schema (plan_schema_v2)
    # 扩展规划 schema (plan_schema_v2)
    execution_strategy: str = Field(
        default="parallel", description="parallel|sequential|hybrid"
    )
    agent_types: list[str] = Field(default_factory=list)
    concurrency_limit: int = Field(default=5)
    token_estimates: dict[str, int] = Field(default_factory=dict)
    # Cognitive routing fields for intelligent strategy selection
    # 用于智能策略选择的认知路由字段
    cognitive_strategy: str = Field(
        default="decompose", description="direct|decompose|exploratory|react|research"
    )
    confidence: float = Field(
        default=0.8, ge=0.0, le=1.0, description="Confidence in strategy selection"
    )
    fallback_strategy: str = Field(
        default="decompose", description="Fallback if primary strategy fails"
    )
    # Usage and provider/model metadata (optional; used for accurate cost tracking)
    # usage 与 provider/model 元数据 (可选; 用于精确成本核算)
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    cost_usd: float = 0.0
    cache_read_tokens: int = 0
    cache_creation_tokens: int = 0
    model_used: str = ""
    provider: str = ""


# ── Swarm Agent Loop ────────────────────────────────────────────────────────────
# ── Swarm agent 循环 ────────────────────────────────────────────────────────────

class AgentLoopTurn(BaseModel):
    """A previous turn in the agent's reasoning loop.

    agent 推理循环中的上一轮记录.
    """
    iteration: int = 0
    action: str = ""
    result: Any | None = None
    decision_summary: str = ""
    assistant_replay: str = ""      # Compact deterministic JSON of LLM action (for multi-turn cache) 注：LLM 动作的精简确定性 JSON (用于多轮 cache)
    observation_text: str = ""      # Frozen tool result digest (for multi-turn cache) 注：冻结的 tool 结果摘要 (用于多轮 cache)


class AgentMailboxMsg(BaseModel):
    """A message received from another agent.

    从其他 agent 收到的消息.
    """
    from_agent: str = Field(default="", alias="from")
    type: str = ""
    payload: dict[str, Any] = Field(default_factory=dict)


class TeamMemberInfo(BaseModel):
    """A teammate in the swarm.

    swarm 中的队友.
    """
    agent_id: str = ""
    task: str = ""
    role: str = ""


class WorkspaceSnippet(BaseModel):
    """A truncated KV workspace entry from another agent.

    来自其他 agent 的截断版 KV workspace 条目.
    """
    author: str = ""
    data: str = ""
    seq: int = 0


class TeamKnowledgeEntry(BaseModel):
    """A URL fetched by a swarm agent, for cross-agent dedup (L2).

    swarm agent 已抓取的 URL, 用于跨 agent 去重 (L2).
    """
    url: str = ""
    agent: str = ""
    summary: str = ""
    char_count: int = 0


class AgentLoopStepRequest(BaseModel):
    """Input for a single reason-act iteration of an autonomous agent.

    自主 agent 单次 reason-act 迭代的输入.
    """
    agent_id: str = Field(..., description="Unique agent identifier")
    workflow_id: str = Field(default="", description="Parent workflow ID")
    task: str = Field(..., description="The task this agent is working on")
    iteration: int = Field(default=0, description="Current iteration number")
    messages: list[AgentMailboxMsg] = Field(default_factory=list, description="Inbox messages from other agents")
    history: list[AgentLoopTurn] = Field(default_factory=list, description="Previous turns in this loop")
    context: dict[str, Any] | None = Field(default_factory=dict)
    session_id: str = Field(default="")
    team_roster: list[TeamMemberInfo] = Field(default_factory=list, description="Teammates and their tasks")
    workspace_data: list[WorkspaceSnippet] = Field(default_factory=list, description="Recent shared workspace entries")
    max_iterations: int = Field(default=25, description="Maximum iterations for this agent loop")
    suggested_tools: list[str] = Field(default_factory=list, description="Tools available to this agent")
    role_description: str = Field(default="", description="Agent role description for system prompt")
    role: str = Field(default="", description="Persona role: researcher, coder, analyst, generalist")
    task_list: list[dict[str, Any]] = Field(default_factory=list, description="Current TaskList state for prompt")
    model_tier: str | None = Field(default=None, description="Model tier: small, medium, large")
    previous_response_id: str | None = Field(default=None, description="OpenAI Responses API: chain from previous response")
    system_message: str | None = Field(default=None, description="Urgent directive appended to user prompt end (recency bias)")
    running_notes: str | None = Field(default=None, description="Agent's cumulative notes from previous iterations")
    is_swarm: bool = Field(default=False, description="True when running inside SwarmWorkflow (enables done→idle mapping)")
    cumulative_tool_calls: int = Field(default=0, description="Total tool_calls across all tasks (survives reassignment)")
    team_knowledge: list[TeamKnowledgeEntry] = Field(default_factory=list, description="URLs already fetched by team agents (L2 dedup)")
    original_query: str = Field(default="", description="User's original question for broader context")


class AgentLoopStepResponse(BaseModel):
    """LLM decision for one iteration of the agent loop.

    单轮 agent 循环的 LLM 决策.
    """
    action: str = Field(..., description="Action type: tool_call, send_message, publish_data, request_help, done")
    decision_summary: str = Field(default="", description="1-3 sentence reasoning for this action (max 500 chars)")
    # tool_call
    # tool 调用
    tool: str = ""
    tool_params: dict[str, Any] = Field(default_factory=dict)
    # send_message
    # 发送消息
    to: str = ""
    message_type: str = ""
    payload: dict[str, Any] = Field(default_factory=dict)
    # publish_data
    # 发布数据
    topic: str = ""
    data: str = ""
    # request_help
    # 请求协助
    help_description: str = ""
    # ══════════════════════════════════════════════════════════════════
    # [CH05][跳过] 在 Python 侧 grep skill 第一个命中的就是这里，但它与技能系统无关：help_skills 是 swarm 请求协助动作（action=request_help）里「希望谁来帮」的标签列表。
    #  1. 它由 LLM 填进 AgentLoopStepResponse，再在 action_data 解析处原样读回（agent.py:4864），既不加载技能文件也不影响 system prompt。
    #  2. 标出来是为了避免把 swarm 的求助字段误当成技能执行入口——真正的技能落点只有 agent_query 里的 context.system_prompt。
    # ══════════════════════════════════════════════════════════════════
    help_skills: list[str] = Field(default_factory=list)
    # complete_task / claim_task
    # 完成任务 / 领取任务
    task_id: str = ""
    # create_task
    # 创建任务
    task_description: str = ""
    # done
    # 完成
    response: str = ""
    # done — structured completion report for Lead visibility
    # done —— 供 Lead 查看的结构化完成报告
    completion_report: dict[str, Any] = Field(default_factory=dict, description="Structured report: {summary, files_written, key_findings}")
    # usage
    # 用量
    tokens_used: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_creation_tokens: int = 0
    model_used: str = ""
    provider: str = ""
    response_id: str = ""  # OpenAI Responses API ID for chaining 注：用于串联的 OpenAI Responses API ID
    notes: str = ""  # Agent's updated running notes for next iteration 注：agent 为下一轮更新的累积笔记
    assistant_replay: str = ""  # Compact deterministic JSON for multi-turn cache replay 注：用于多轮 cache 重放的精简确定性 JSON


# Import swarm prompts from roles/swarm/ — single source of truth
# 从 roles/swarm/ 导入 swarm prompts —— 唯一事实来源
from ..roles.swarm.agent_protocol import get_work_protocol  # noqa: E402
from ..roles.swarm.role_prompts import SWARM_ROLE_PROMPTS  # noqa: E402


def _count_text_block_chars(blocks: list) -> int:
    """Count characters contributed by text content blocks.

    统计 text content block 贡献的字符数.
    """
    total = 0
    for block in blocks:
        if isinstance(block, dict) and block.get("type") == "text":
            total += len(block.get("text", ""))
    return total


def _truncate_middle(text: str, max_chars: int) -> str:
    """Keep both ends of long text when enforcing a hard character cap.

    在强制字符上限时保留长文本的首尾两端.
    """
    if len(text) <= max_chars:
        return text
    marker = "\n...[TRUNCATED — prompt too large]\n"
    if max_chars <= len(marker):
        return marker[:max_chars]
    head = (max_chars - len(marker)) // 2
    tail = max_chars - len(marker) - head
    return text[:head] + marker + text[-tail:]


def _build_attachment_blocks(raw_attachments: list) -> list:
    """Convert resolved attachments to content blocks for LLM messages.

    ALL non-text attachments use shannon_attachment — the provider-neutral marker
    that each provider converts to its native format. This ensures URL images
    work correctly on Gemini (file_data) and Anthropic (image block), not just OpenAI.

    Routes by source type:
    - "text": decoded text file → plain text block (universal across all providers)
    - "url": external URL → shannon_attachment with url field (provider converts)
    - "base64": binary file (image/PDF) → shannon_attachment with data field (provider converts)

    将已解析的附件转换为 LLM messages 的 content block.

    所有非文本附件都使用 shannon_attachment —— 这是一个 provider 中立的标记,
    由各 provider 转换为自己的原生格式. 这样 URL 图片在 Gemini (file_data)
    与 Anthropic (image block) 上都能正确工作, 而不只是 OpenAI.

    按 source 类型分发:
    - "text": 已解码的文本文件 → 纯文本 block (所有 provider 通用)
    - "url": 外部 URL → 带 url 字段的 shannon_attachment (由 provider 转换)
    - "base64": 二进制文件 (图片/PDF) → 带 data 字段的 shannon_attachment (由 provider 转换)
    """
    # MAX_TEXT_PER_FILE / MAX_TEXT_TOTAL are module-level (see top of file)
    # so the alignment invariant with MAX_PROMPT_CHARS is enforced at load
    # time, not left as a human-maintained comment across two functions.
    # 说明: MAX_TEXT_PER_FILE / MAX_TEXT_TOTAL 定义在模块级 (见文件顶部),
    # 因此与 MAX_PROMPT_CHARS 的对齐不变量在加载时即被校验,
    # 而不是留作分散在两个函数之间的人工维护注释.

    blocks = []
    total_text_chars = 0
    for att in raw_attachments:
        source = att.get("source", "base64")
        if source == "text":
            fname = att.get("filename", "file")
            text = att.get("text_content", "")
            # Per-file cap
            # 单文件上限
            if len(text) > MAX_TEXT_PER_FILE:
                text = text[:MAX_TEXT_PER_FILE] + "\n...[TRUNCATED — file too large]"
            # Total budget cap across all text attachments
            # 所有文本附件的总 budget 上限
            # ══════════════════════════════════════════════════════════════════
            # [CH07][★核心] 附件文本有三级预算：单文件四十万字符、全部附件八十万字符、整个 prompt 一百万字符——每一级都是截断，不是拒绝。
            #  1. 机制：先按单文件上限截，再按剩余总量截；预算耗尽后，后面的文件只剩一行「已跳过，文本附件预算用尽」。
            #  2. 后果：一个三兆的表格只进前四十万字符，模型看到的是一份没有结尾的表格，而正文里只有末尾一句截断提示，字段层面没有任何标记。
            #  3. 落点：截断发生在 Python 内存里，Redis 里的原文不动；重试会重新截一次，结果一致。
            #  4. 对照：Anthropic 的文档块有页数与体积硬限制，超了直接报错；这里选择静默截断，代价是模型可能基于半份数据下结论。
            # ══════════════════════════════════════════════════════════════════
            remaining = MAX_TEXT_TOTAL - total_text_chars
            if remaining <= 0:
                blocks.append({"type": "text", "text": f"[File: {fname} — SKIPPED, text attachment budget exhausted]"})
                continue
            if len(text) > remaining:
                text = text[:remaining] + "\n...[TRUNCATED — total text attachment budget reached]"
            total_text_chars += len(text)
            blocks.append({"type": "text", "text": f"[File: {fname}]\n{text}"})
        elif source == "url":
            # URL-based: provider layer fetches or references the URL natively
            # 基于 URL: 由 provider 层原生抓取或引用该 URL
            blocks.append({
                "type": "shannon_attachment",
                "media_type": att.get("media_type", "image/png"),
                "url": att["url"],
                "source": "url",
            })
        else:
            blocks.append({
                "type": "shannon_attachment",
                "media_type": att["media_type"],
                "data": att["data"],
                "filename": att.get("filename", ""),
            })
    return blocks


def _build_volatile_sections(body: AgentLoopStepRequest) -> list:
    """Build volatile sections (Board, Knowledge, Notes, Inbox, Budget) for latest user message.

    Used by multi-turn format only — these change every iteration and go in the
    last (non-cached) user message.

    为最新一条 user message 构建易变章节 (Board, Knowledge, Notes, Inbox, Budget).

    仅用于多轮格式 —— 这些内容每轮都会变化, 因此放在最后一条 (不 cache) 的
    user message 中.
    """
    parts = []

    if body.team_knowledge:
        tk_lines = [f"- {e.url} ({e.agent}): {e.summary}" for e in body.team_knowledge[-30:]]
        parts.append("## Team Knowledge (already fetched — use this data, do NOT re-fetch)\n" + "\n".join(tk_lines))

    if body.task_list:
        tl_lines = []
        for t in body.task_list:
            status = t.get("status", "pending").upper()
            owner = t.get("owner", "")
            desc = t.get("description", "")
            tid = t.get("id", "")
            you_marker = " (you)" if owner == body.agent_id else ""
            tl_lines.append(f"- {tid} [{status}] {owner}{you_marker}: {desc}")
        parts.append("## Task Board\n" + "\n".join(tl_lines))

    if body.running_notes:
        parts.append("## Your Running Notes (update every turn)\n" + body.running_notes)

    if body.workspace_data:
        ws_lines = [f"- {ws.author}: {ws.data}" for ws in body.workspace_data]
        parts.append("## Shared Findings\n" + "\n".join(ws_lines))

    if body.messages:
        msg_lines = [f"- From {msg.from_agent} ({msg.type}): {str(msg.payload)[:2000]}" for msg in body.messages]
        parts.append("## Inbox Messages\n" + "\n".join(msg_lines))

    # Budget
    # 预算 (budget)
    tool_call_count = body.cumulative_tool_calls if body.cumulative_tool_calls > 0 else sum(1 for t in body.history if (t.action or "").startswith("tool_call"))
    has_file_write = any("file_write" in (t.action or "") for t in body.history) if body.history else False
    TOOL_CALL_TARGET = 15
    TOOL_CALL_NUDGE = 10
    TOOL_CALL_RESERVE = 13
    budget_text = f"## Budget: {tool_call_count}/{TOOL_CALL_TARGET} tool calls used\n"
    if has_file_write:
        budget_text += "You already saved your findings via file_write. Go idle NOW with key_findings.\n"
    elif tool_call_count >= TOOL_CALL_TARGET + 3:
        budget_text += "OVER BUDGET: STOP all search/fetch. Your NEXT action MUST be file_write. Data not written to file is LOST.\n"
    elif tool_call_count >= TOOL_CALL_TARGET:
        budget_text += "BUDGET REACHED: Your NEXT action MUST be file_write with your findings. Then go idle.\n"
    elif tool_call_count >= TOOL_CALL_RESERVE:
        budget_text += f"WARNING: {TOOL_CALL_TARGET - tool_call_count} calls left. STOP searching. Your NEXT action MUST be file_write to save findings.\n"
    elif tool_call_count >= TOOL_CALL_NUDGE:
        budget_text += f"Approaching budget — {TOOL_CALL_TARGET - tool_call_count} calls left. Reserve last 2 for file_write + idle.\n"
    budget_text += "Decide your next action. Return ONLY valid JSON."
    parts.append(budget_text)

    if body.system_message:
        parts.append(f"## ⚠️ SYSTEM DIRECTIVE\n{body.system_message}\nYou MUST follow this directive IMMEDIATELY in your next action.")

    return parts


def _resolve_loop_cache_source(body: "AgentLoopStepRequest") -> str:
    """Pick the cache_source for a /agent/loop step.

    Must be called identically by build_agent_messages() and agent_loop_step()
    so that the TTL tagged on the frozen breakpoint (message-level) matches
    the TTL the provider will resolve for the outgoing request. Otherwise
    _force_uniform_cache_ttl in the provider would silently rewrite the
    message-level TTL, making any "preserve upstream cache_source" intent
    ineffective for interactive callers.

    为 /agent/loop 的一次 step 选择 cache_source.

    必须由 build_agent_messages() 与 agent_loop_step() 以完全相同的方式调用,
    使冻结断点 (message 级) 上打的 TTL 与 provider 为外发 request 解析出的 TTL 一致.
    否则 provider 中的 _force_uniform_cache_ttl 会静默改写 message 级 TTL,
    使 "保留上游 cache_source" 的意图对交互式调用方失效.
    """
    ctx_src = body.context.get("cache_source") if isinstance(body.context, dict) else None
    if isinstance(ctx_src, str) and ctx_src.strip():
        return ctx_src.strip()
    return "agent_loop"


def _build_multi_turn_messages(
    body: AgentLoopStepRequest,
    system_prompt: str,
    cache_source: str = "agent_loop",
    raw_attachments: list | None = None,
) -> list:
    """Build append-only multi-turn messages for Anthropic prompt cache.

    Structure:
      system: role_prompt + protocol
      user: bootstrap_static (Task + Team + OriginalQuery + ATTACHMENTS — immutable)
      user: "Begin your task." (observation_0)
      assistant: replay_1 (frozen compact JSON from previous LLM response)
      user: observation_1 (frozen tool result)
      ...
      user: observation_LATEST + volatile state (Board/Budget/Knowledge)

    Each assistant/user pair from history is FROZEN — identical bytes across
    iterations. Only the last user message changes. Anthropic's backward prefix
    matching finds the longest cached prefix → cache hit rate 60-80%.

    Attachments (when present) ride in the bootstrap message as a list-of-blocks
    payload, identical across iterations so they cache cleanly. Without this,
    user attachments were silently dropped on every Sonnet+/multi-turn loop
    step — they only made it through the legacy single-message path.
    为 Anthropic prompt cache 构建只追加的多轮消息.

    结构:
      system: role_prompt + protocol
      user: bootstrap_static (Task + Team + OriginalQuery + ATTACHMENTS —— 不可变)
      user: "Begin your task." (observation_0)
      assistant: replay_1 (上一轮 LLM response 的冻结精简 JSON)
      user: observation_1 (冻结的 tool 结果)
      ...
      user: observation_LATEST + 易变状态 (Board/Budget/Knowledge)

    history 中的每个 assistant/user 对都是冻结的 —— 跨迭代字节完全一致.
    只有最后一条 user 消息会变化. Anthropic 的反向前缀匹配会找到最长的已缓存前缀
    → 缓存命中率 60-80%.

    附件 (若有) 随 bootstrap 消息以 list-of-blocks payload 的形式发送, 跨迭代完全一致,
    因而能干净地缓存. 没有这一点时, 用户附件在每次 Sonnet+/多轮循环步骤中会被静默丢弃
    —— 它们只能走原来的单消息老路径.
    """
    messages = [{"role": "system", "content": system_prompt}]

    # --- Bootstrap (immutable across iterations) ---
    # --- Bootstrap 部分 (跨迭代不可变) ---
    bootstrap_parts = []
    if body.original_query:
        bootstrap_parts.append(
            f"## User's Original Question\n{body.original_query}\n"
            "Write your deliverable in the same language as the user's question above."
        )
    bootstrap_parts.append(f"## Task\n{body.task}")
    if body.team_roster:
        roster_lines = []
        for tm in body.team_roster:
            role_tag = f" [{tm.role}]" if tm.role else ""
            if tm.agent_id == body.agent_id:
                roster_lines.append(f"- **{tm.agent_id}{role_tag} (you)**: \"{tm.task}\"")
            else:
                roster_lines.append(f"- {tm.agent_id}{role_tag}: \"{tm.task}\"")
        bootstrap_parts.append("## Your Team (shared session workspace)\n" + "\n".join(roster_lines))
    bootstrap_text = "\n\n".join(bootstrap_parts)
    # Attachments live in bootstrap because they're immutable for a given
    # session — putting them in the cached prefix avoids re-sending the same
    # PDF every iteration. List-form is byte-stable across iterations: same
    # set of attachments + same bootstrap text → identical bytes → cache hit.
    # 附件放在 bootstrap 中, 因为它们在给定 session 内不变 —— 放进 cache 前缀可以避免
    # 每轮重复发送同一个 PDF. 列表形式跨迭代字节稳定: 相同的附件集合 +
    # 相同的 bootstrap 文本 → 字节一致 → 命中 cache.
    att_blocks = _build_attachment_blocks(raw_attachments) if raw_attachments else []
    if att_blocks:
        messages.append({
            "role": "user",
            "content": att_blocks + [{"type": "text", "text": bootstrap_text}],
        })
    else:
        messages.append({"role": "user", "content": bootstrap_text})

    # --- Observation 0 ---
    # --- 第 0 次观测 ---
    messages.append({"role": "user", "content": "Begin your task. Return ONLY valid JSON for each action."})

    # --- Historical turns (frozen assistant/user pairs) ---
    # Cache strategy: ALL frozen user messages use content-block list format so
    # that adding/removing cache_control never changes serialized bytes of the
    # text payload. Anthropic docs: cache_control is metadata, not matched content.
    # The LAST frozen observation gets a cache_control breakpoint; previous ones
    # are plain list blocks. When a new turn is added, the old breakpoint message
    # loses cache_control but keeps its list format → prefix bytes unchanged → hit.
    # Resolve TTL dynamically from cache_source so the frozen breakpoint
    # matches whatever tools/system will get from the provider — avoids the
    # 1h-after-5m Anthropic 400 when upstream is a short cache_source.
    # 依据 cache_source 动态解析 TTL, 使冻结断点与 tools/system 从 provider
    # 得到的 TTL 一致 —— 当上游是短 TTL 的 cache_source 时, 可避免
    # Anthropic 的 "5m 之后再出现 1h" 400 错误.
    from llm_provider.anthropic_provider import resolve_prompt_cache_ttl_block
    ttl_block = resolve_prompt_cache_ttl_block(cache_source)
    replay_turns = [t for t in body.history if t.assistant_replay]
    for i, turn in enumerate(replay_turns):
        # Frozen assistant replay (compact deterministic JSON)
        # 冻结的 assistant replay (精简确定性 JSON)
        messages.append({"role": "assistant", "content": turn.assistant_replay.rstrip()})
        # Frozen observation
        # 冻结的 observation
        obs_text = turn.observation_text or f"{turn.action} → {str(turn.result)[:3000]}"
        if i < len(replay_turns) - 1:
            # Frozen observation — always list format for byte-stable prefix.
            # Only the last frozen one (second-to-last user msg) gets cache_control.
            # 冻结的 observation —— 始终使用列表格式以保证前缀字节稳定.
            # 只有最后一个冻结项 (倒数第二条 user msg) 会打上 cache_control.
            block: dict = {"type": "text", "text": obs_text}
            if i == len(replay_turns) - 2 and ttl_block is not None:
                block["cache_control"] = ttl_block
            messages.append({"role": "user", "content": [block]})
        else:
            # LATEST observation — volatile state, plain string (never cached)
            # 最新一次 observation —— 易变状态, 使用纯字符串 (不 cache)
            volatile_parts = [obs_text] + _build_volatile_sections(body)
            messages.append({"role": "user", "content": "\n\n".join(volatile_parts)})

    # Edge case: first iteration (no replay turns yet)
    # 边界情况: 第一轮迭代 (尚无 replay turn)
    if not replay_turns:
        volatile_parts = _build_volatile_sections(body)
        if volatile_parts:
            messages[-1]["content"] += "\n\n" + "\n\n".join(volatile_parts)

    # Context trimming: remove oldest turn pairs if too large.
    # _measure_chars handles both plain-string content AND the list-of-blocks
    # form produced at line ~3639 for frozen historical observations. The
    # previous sum only counted strings — making list-form observations
    # invisible to the trim, so a history of large tool results could push
    # the prompt well past MAX_PROMPT_CHARS without ever triggering eviction.
    # context 裁剪: 内容过大时移除最旧的 turn 对.
    # _measure_chars 同时处理纯字符串 content 和列表 block 形式的 content
    # (后者由约第 3639 行为冻结历史观测生成). 此前只统计字符串,
    # 导致列表形式的观测对裁剪不可见, 大量 tool 结果的历史可能把 prompt
    # 推过 MAX_PROMPT_CHARS 却始终不触发淘汰.
    def _measure_chars(content) -> int:
        if isinstance(content, str):
            return len(content)
        if isinstance(content, list):
            return sum(
                len(b.get("text", ""))
                for b in content
                if isinstance(b, dict) and b.get("type") == "text"
            )
        return 0

    max_prompt_chars = MAX_PROMPT_CHARS
    total_chars = sum(_measure_chars(m["content"]) for m in messages)
    while total_chars > max_prompt_chars and len(messages) > 5:
        for idx in range(3, len(messages) - 2):
            if messages[idx]["role"] == "assistant":
                messages.pop(idx)  # assistant 注：助手
                if idx < len(messages) and messages[idx]["role"] == "user":
                    messages.pop(idx)  # user observation 注：用户观测
                break
        new_total = sum(_measure_chars(m["content"]) for m in messages)
        if new_total >= total_chars:
            break  # No progress, stop trimming 注：无进展, 停止裁剪
        total_chars = new_total
        logger.info(f"AgentLoop: trimmed oldest turn pair for context (agent={body.agent_id})")

    return messages


# ══════════════════════════════════════════════════════════════════
# [CH05][→下一站] 下一站：config/skills/core/test-driven-dev.md :: frontmatter | 跨边界字段变化：system_prompt 字符串 -> 回到磁盘上的真实技能文件（11 个字段的真实取值）
#  1. 这个函数是反证：swarm 的 prompt 从 body.role 取 preset 或 SWARM_ROLE_PROMPTS 拼出来，从不读 body.context 的 system_prompt——所以带 skill 的请求一旦被路由到 swarm，技能正文只留在 context 里当装饰。
#  2. 回到磁盘看一份真实技能：test-driven-dev.md 声明的 requires_tools 与 requires_role，正好对上一条坑点里的具体矛盾。
# ══════════════════════════════════════════════════════════════════
def build_agent_messages(body: AgentLoopStepRequest, raw_attachments=None) -> list:
    """Build messages for the agent loop.

    Two modes:
    - Multi-turn (Sonnet+ with assistant_replay in history): append-only multi-turn
      messages for Anthropic prompt cache. Each historical turn becomes a frozen
      assistant/user pair. Only the last user message has volatile state.
    - Legacy (Haiku or no replay): single [system, user] format.

    Returns a list of messages.

    为 agent 循环构建 messages.

    两种模式:
    - 多轮 (Sonnet+ 且历史中带 assistant_replay): 为 Anthropic prompt cache
      构建只追加的多轮 messages. 每条历史 turn 变成一对冻结的
      assistant/user 消息. 只有最后一条 user message 带易变状态.
    - Legacy (Haiku 或无 replay): 单一 [system, user] 格式.

    返回 messages 列表.
    """
    from ..roles.presets import get_role_preset

    # --- System prompt ---
    # --- System prompt 组装 ---
    role_key = body.role or ""
    role_methodology = ""
    if role_key:
        swarm_prompt = SWARM_ROLE_PROMPTS.get(role_key, "")
        if swarm_prompt:
            role_methodology = swarm_prompt
        else:
            preset = get_role_preset(role_key)
            preset_prompt = preset.get("system_prompt", "")
            if preset_prompt and role_key != "generalist":
                role_methodology = preset_prompt + "\n\n"
    if not role_methodology and body.role_description:
        role_methodology = f"You are a specialist focused on: {body.role_description}\n\n"
    current_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    system_prompt = f"The current date is {current_date} (UTC).\n\n" + get_work_protocol(role_key or "generalist", methodology=role_methodology)

    # --- Multi-turn mode: Sonnet+ with assistant_replay history ---
    # Haiku had completion bias (2-3 iterations then idle) with multi-turn messages.
    # Only enable for medium/large tier models (Sonnet 4.6+, Opus).
    # Also activate when model_override explicitly selects a non-Haiku model.
    # --- 多轮模式: Sonnet+ 且历史中有 assistant_replay ---
    # Haiku 在多轮 messages 下存在补全偏好 (2-3 轮后就 idle).
    # 因此仅对 medium/large tier 模型启用 (Sonnet 4.6+, Opus).
    # 当 model_override 明确选择非 Haiku 模型时同样启用.
    has_replay = body.history and any(t.assistant_replay for t in body.history)
    model_override = body.context.get("model_override") if isinstance(body.context, dict) else None
    is_non_haiku_override = isinstance(model_override, str) and "haiku" not in model_override.lower()
    use_multi_turn = has_replay and (body.model_tier in ("medium", "large") or is_non_haiku_override)
    if use_multi_turn:
        logger.info(f"AgentLoop: multi-turn mode (agent={body.agent_id}, tier={body.model_tier}, turns={len([t for t in body.history if t.assistant_replay])})")
        return _build_multi_turn_messages(
            body,
            system_prompt,
            _resolve_loop_cache_source(body),
            raw_attachments=raw_attachments,
        )

    # --- Legacy: single user message (original structure) ---
    # --- Legacy: 单条 user message (原始结构) ---
    user_parts: list[str] = []
    if body.original_query:
        user_parts.append(f"## User's Original Question\n{body.original_query}\nWrite your deliverable in the same language as the user's question above.")
    user_parts.append(f"## Task\n{body.task}")

    if body.team_roster:
        roster_lines = []
        for tm in body.team_roster:
            role_tag = f" [{tm.role}]" if tm.role else ""
            if tm.agent_id == body.agent_id:
                roster_lines.append(f"- **{tm.agent_id}{role_tag} (you)**: \"{tm.task}\"")
            else:
                roster_lines.append(f"- {tm.agent_id}{role_tag}: \"{tm.task}\"")
        user_parts.append("## Your Team (shared session workspace)\n" + "\n".join(roster_lines))

    # L2 Team Knowledge: URLs already fetched by teammates — injected as stable context
    # so agents avoid redundant fetches and leverage existing data.
    # NOTE: Keeping this BEFORE cache_break despite it changing in swarm mode.
    # Reason: agent loop doesn't use native tool calling (no tools= param), so
    # the only cache prefix is system(~2700t) + user_stable. Without Knowledge,
    # user_stable ≈ 450t → total 3150t < Haiku 4096t threshold → zero cache.
    # With Knowledge, user_stable ≈ 1250t+ → total ~3950t, sometimes > 4096 →
    # sawtooth pattern but at least 20-24% cache hit rate.
    # To fix the sawtooth: need multi-turn with native tool_use blocks (Issue #74 #4).
    # L2 Team Knowledge: 队友已抓取的 URL —— 作为稳定 context 注入,
    # 避免 agent 重复抓取并复用已有数据.
    # 注意: 尽管该内容在 swarm 模式下会变化, 仍保留在 cache_break 之前.
    # 原因: agent loop 不使用原生 tool calling (没有 tools= 参数), 所以唯一的
    # cache 前缀是 system(~2700t) + user_stable. 没有 Knowledge 时
    # user_stable ≈ 450t → 合计 3150t < Haiku 4096t 阈值 → 完全不 cache.
    # 有 Knowledge 时 user_stable ≈ 1250t+ → 合计 ~3950t, 有时 > 4096 →
    # 出现锯齿, 但至少能有 20-24% 的 cache 命中率.
    # 要消除锯齿: 需要带原生 tool_use block 的多轮结构 (Issue #74 #4).
    if body.team_knowledge:
        tk_lines = [f"- {e.url} ({e.agent}): {e.summary}" for e in body.team_knowledge[-30:]]
        user_parts.append(
            "## Team Knowledge (already fetched — use this data, do NOT re-fetch)\n"
            + "\n".join(tk_lines)
        )
        logger.debug("L2 team knowledge injected: agent=%s entries=%d", body.agent_id, len(body.team_knowledge))

    # Cache break: split user message into stable (Task/Team/Knowledge) and volatile
    # (History/Board/Notes/Budget) blocks. anthropic_provider splits on this marker into
    # two content blocks, the first with cache_control. Combined with the system message,
    # the cacheable prefix (system ~2700t + stable user) can cross Haiku's 4096t threshold,
    # enabling prompt cache hits on iterations where stable section is large enough.
    # cache 断点: 将 user message 拆成稳定部分 (Task/Team/Knowledge) 与易变部分
    # (History/Board/Notes/Budget). anthropic_provider 会按该标记拆成两个
    # content block, 第一个带 cache_control. 与 system message 合并后,
    # 可 cache 前缀 (system ~2700t + 稳定 user 部分) 能越过 Haiku 的 4096t 阈值,
    # 从而在稳定部分足够大的轮次命中 prompt cache.
    user_parts.append("<!-- cache_break -->")
    history_lines = []  # Initialized here so trimming loop below can reference it 注：在此初始化, 供下方裁剪循环引用
    if body.history:
        # Tool-type-aware truncation: file_read/file_edit results are the agent's
        # working memory — truncating them forces wasteful re-reads. Web results
        # are bulky but rarely need full content across iterations.
        # 按 tool 类型区分截断: file_read/file_edit 的结果是 agent 的工作记忆,
        # 截断它们会导致代价高昂的重复读取. Web 结果体积大, 但跨轮次
        # 很少需要完整内容.
        HISTORY_FILE_MAX = 15000   # file_read, file_edit, file_list — working memory 注：工作记忆
        HISTORY_DEFAULT_MAX = 3000  # web_search, web_fetch, calculator, etc. 注：web_search, web_fetch, calculator 等
        _FILE_OPS = ("file_read", "file_edit", "file_list")
        for turn in body.history:
            action_str = turn.action or ""
            is_file_op = any(op in action_str for op in _FILE_OPS)
            limit = HISTORY_FILE_MAX if is_file_op else HISTORY_DEFAULT_MAX
            result_str = str(turn.result)[:limit] if turn.result else "no result"
            history_lines.append(f"- Iteration {turn.iteration}: {turn.action} → {result_str}")
        user_parts.append("## Previous Actions\n" + "\n".join(history_lines))

    # TaskBoard here (volatile — status changes frequently in parallel swarms)
    # TaskBoard 放在这里 (易变 —— 并行 swarm 中状态变化频繁)
    if body.task_list:
        tl_lines = []
        for t in body.task_list:
            status = t.get("status", "pending").upper()
            owner = t.get("owner", "")
            desc = t.get("description", "")
            tid = t.get("id", "")
            you_marker = " (you)" if owner == body.agent_id else ""
            tl_lines.append(f"- {tid} [{status}] {owner}{you_marker}: {desc}")
        user_parts.append("## Task Board\n" + "\n".join(tl_lines))

    if body.running_notes:
        user_parts.append("## Your Running Notes (update every turn)\n" + body.running_notes)

    if body.workspace_data:
        ws_lines = [f"- {ws.author}: {ws.data}" for ws in body.workspace_data]
        user_parts.append("## Shared Findings\n" + "\n".join(ws_lines))

    if body.messages:
        msg_lines = [f"- From {msg.from_agent} ({msg.type}): {str(msg.payload)[:2000]}" for msg in body.messages]
        user_parts.append("## Inbox Messages\n" + "\n".join(msg_lines))

    # Go passes cumulative_tool_calls; fallback counts from history (action format: "tool_call:web_search")
    # Go 会传入 cumulative_tool_calls; 否则从历史计数 (action 格式: "tool_call:web_search")
    tool_call_count = body.cumulative_tool_calls if body.cumulative_tool_calls > 0 else sum(1 for t in body.history if (t.action or "").startswith("tool_call"))
    # Go history uses "tool_call:file_write" format for action field
    # Go 历史的 action 字段使用 "tool_call:file_write" 格式
    has_file_write = any(
        "file_write" in (t.action or "")
        for t in body.history
    ) if body.history else False
    TOOL_CALL_TARGET = 15
    TOOL_CALL_NUDGE = 10
    TOOL_CALL_RESERVE = 13  # Reserve last 2 calls for file_write + idle 注：为 file_write + idle 保留最后 2 次调用
    budget_text = f"## Budget: {tool_call_count}/{TOOL_CALL_TARGET} tool calls used\n"
    if has_file_write:
        # Agent already wrote file — push toward idle, not another file_write
        # agent 已写过文件 —— 引导其进入 idle, 而不是再写一次
        budget_text += "You already saved your findings via file_write. Go idle NOW with key_findings.\n"
    elif tool_call_count >= TOOL_CALL_TARGET + 3:
        budget_text += "OVER BUDGET: STOP all search/fetch. Your NEXT action MUST be file_write. Data not written to file is LOST.\n"
    elif tool_call_count >= TOOL_CALL_TARGET:
        budget_text += "BUDGET REACHED: Your NEXT action MUST be file_write with your findings. Then go idle.\n"
    elif tool_call_count >= TOOL_CALL_RESERVE:
        budget_text += f"WARNING: {TOOL_CALL_TARGET - tool_call_count} calls left. STOP searching. Your NEXT action MUST be file_write to save findings.\n"
    elif tool_call_count >= TOOL_CALL_NUDGE:
        budget_text += f"Approaching budget — {TOOL_CALL_TARGET - tool_call_count} calls left. Reserve last 2 for file_write + idle.\n"
    budget_text += "Decide your next action. Return ONLY valid JSON."
    user_parts.append(budget_text)

    if body.system_message:
        user_parts.append(
            f"## ⚠️ SYSTEM DIRECTIVE\n{body.system_message}\n"
            "You MUST follow this directive IMMEDIATELY in your next action."
        )

    att_blocks = _build_attachment_blocks(raw_attachments) if raw_attachments else []
    attachment_text_chars = _count_text_block_chars(att_blocks)

    # Token-aware context trimming: bound the final text payload, not just the
    # pre-attachment user content. Binary attachments do not consume this budget.
    # 考虑 token 的 context 裁剪: 约束最终的文本负载, 而不只是附件之前的
    # user 内容. 二进制附件不占用该 budget.
    max_prompt_chars = max(1_000, MAX_PROMPT_CHARS - attachment_text_chars)
    user_content = "\n\n".join(user_parts)

    def _sync_history_section() -> None:
        for i, part in enumerate(user_parts):
            if part.startswith("## Previous Actions"):
                if history_lines:
                    user_parts[i] = "## Previous Actions\n" + "\n".join(history_lines)
                else:
                    user_parts.pop(i)
                return

    while len(user_content) > max_prompt_chars and history_lines:
        # Remove oldest history entry
        # 移除最旧的历史条目
        history_lines.pop(0)
        _sync_history_section()
        user_content = "\n\n".join(user_parts)
        logger.info(f"AgentLoop: trimmed oldest history to fit context (agent={body.agent_id})")

    if len(user_content) > max_prompt_chars:
        user_content = _truncate_middle(user_content, max_prompt_chars)
        logger.info(
            "AgentLoop: hard-truncated user prompt to fit attachment text budget "
            "(agent=%s attachment_text_chars=%d max_prompt_chars=%d)",
            body.agent_id,
            attachment_text_chars,
            max_prompt_chars,
        )

    # Inject attachments as provider-neutral shannon_attachment blocks.
    # When present, user content becomes a list: [attachments..., text].
    # Each LLM provider converts shannon_attachment to its native format.
    # 以 provider 中立的 shannon_attachment block 注入附件.
    # 存在附件时, user content 变成列表: [attachments..., text].
    # 各 LLM provider 会把 shannon_attachment 转换为自己的原生格式.
    if att_blocks:
        user_message_content = att_blocks + [{"type": "text", "text": user_content}]
    else:
        user_message_content = user_content

    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_message_content},
    ]


@router.post("/agent/loop", response_model=AgentLoopStepResponse)
async def agent_loop_step(request: Request, body: AgentLoopStepRequest) -> AgentLoopStepResponse:
    """Process one iteration of an autonomous agent's reason-act loop.

    处理自主 agent reason-act 循环中的一次迭代.
    """
    providers = getattr(request.app.state, "providers", None)

    if not providers or not providers.is_configured():
        raise HTTPException(status_code=503, detail="LLM providers not configured")

    # Pre-resolve attachments (async I/O) before building messages (sync).
    # 在构建 messages (同步) 之前先预解析附件 (异步 I/O).
    raw_attachments = await _resolve_attachments(
        body.context, getattr(request.app.state, "redis", None)
    )

    # Build [system, user] messages with context trimming handled inside.
    # 构建 [system, user] messages, context 裁剪在内部处理.
    messages = build_agent_messages(body, raw_attachments=raw_attachments)

    try:
        import json as json_module

        from ..providers.base import ModelTier

        # Tier selection (explicit request > context > default)
        # tier 选择 (显式 request > context > 默认)
        tier_map = {
            "small": ModelTier.SMALL,
            "medium": ModelTier.MEDIUM,
            "large": ModelTier.LARGE,
            # Be forgiving: some upstream components may emit xlarge; map it to large.
            # 保持宽容: 某些上游组件可能发出 xlarge; 映射到 large.
            "xlarge": ModelTier.LARGE,
        }
        tier = ModelTier.MEDIUM
        requested_tier_raw = body.model_tier if isinstance(body.model_tier, str) else None
        if requested_tier_raw:
            tier = tier_map.get(requested_tier_raw.lower().strip(), tier)
        elif isinstance(body.context, dict):
            ctx_tier_raw = body.context.get("model_tier")
            if isinstance(ctx_tier_raw, str):
                tier = tier_map.get(ctx_tier_raw.lower().strip(), tier)

        # Check for model/provider override from context (set by swarm_workflow.go)
        # 从 context 检查 model/provider override (由 swarm_workflow.go 设置)
        model_override = body.context.get("model_override") if isinstance(body.context, dict) else None
        provider_override = body.context.get("provider_override") if isinstance(body.context, dict) else None

        gen_kwargs: dict[str, Any] = {
            "temperature": 0.3,
            "max_tokens": 16384,
            "agent_id": body.agent_id,
        }
        if model_override:
            gen_kwargs["specific_model"] = model_override
            logger.info(f"AgentLoop: using model override {model_override} (agent_id={body.agent_id})")
        else:
            gen_kwargs["tier"] = tier
            logger.info(f"AgentLoop: using model tier {tier.value} (agent_id={body.agent_id})")
        if provider_override:
            gen_kwargs["provider_override"] = provider_override
            logger.info(f"AgentLoop: using provider override {provider_override} (agent_id={body.agent_id})")
            # OpenAI-compatible providers (Kimi) support json_object to force valid JSON
            # Skip for providers that don't support this feature
            # OpenAI 兼容的 provider (Kimi) 支持 json_object 以强制输出合法 JSON
            # 对不支持该特性的 provider 跳过
            if provider_override not in ("anthropic", "minimax"):
                gen_kwargs["response_format"] = {"type": "json_object"}
        if body.previous_response_id:
            gen_kwargs["previous_response_id"] = body.previous_response_id
        # Same helper used by build_agent_messages when it tagged the frozen
        # breakpoint — keeps message-level TTL and provider-resolved TTL in
        # lockstep so _force_uniform_cache_ttl has nothing to rewrite.
        # 与 build_agent_messages 标记冻结断点时使用的同一个辅助函数 ——
        # 使 message 级 TTL 与 provider 解析出的 TTL 保持同步,
        # 让 _force_uniform_cache_ttl 无需改写任何内容.
        gen_kwargs.setdefault("cache_source", _resolve_loop_cache_source(body))

        result = await providers.generate_completion(
            messages=messages,
            **gen_kwargs,
        )

        raw_text = result.get("output_text", "") or ""
        # Safety net: some models may wrap JSON in markdown code fences.
        # strip_markdown_json_wrapper handles this below (line ~3256).
        # 兜底: 部分模型会用 markdown 代码围栏包裹 JSON.
        # 下面 (约第 3256 行) 由 strip_markdown_json_wrapper 处理.
        usage = result.get("usage", {}) or {}
        tokens_used = int(usage.get("total_tokens") or 0)
        input_tokens = int(usage.get("input_tokens") or 0)
        output_tokens = int(usage.get("output_tokens") or 0)
        cache_read_tokens = int(usage.get("cache_read_tokens") or 0)
        cache_creation_tokens = int(usage.get("cache_creation_tokens") or 0)
        model_used = result.get("model", "") or ""
        provider_name = result.get("provider", "") or ""
        resp_id = result.get("request_id", "") or ""  # Responses API ID for chaining 注：用于串联的 Responses API ID

        # Parse LLM JSON response
        # 解析 LLM 返回的 JSON
        cleaned = strip_markdown_json_wrapper(raw_text, expect_json=True).strip()
        try:
            action_data = json_module.loads(cleaned)
        except json_module.JSONDecodeError:
            action_data = None

        # GPT-5.1 sometimes emits multiple JSON objects concatenated with newlines
        # (e.g. tool_params JSON then action JSON). json.loads() either fails on the
        # combined string (JSONDecodeError) or parses only the first object which may
        # lack "action". Scan backwards for the real action object in either case.
        # GPT-5.1 有时会把多个 JSON 对象用换行拼接输出
        # (例如先 tool_params JSON 再 action JSON). json.loads() 要么在拼接后的字符串上
        # 失败 (JSONDecodeError), 要么只解析出第一个对象, 而该对象可能缺少
        # "action". 两种情况下都从后往前扫描真正的 action 对象.
        if (action_data is None or "action" not in action_data) and "\n" in cleaned:
            for candidate in reversed(cleaned.split("\n")):
                candidate = candidate.strip()
                if candidate.startswith("{"):
                    try:
                        parsed = json_module.loads(candidate)
                        if "action" in parsed:
                            logger.info(f"AgentLoop: recovered action from multi-JSON output: action={parsed['action']}")
                            action_data = parsed
                            break
                    except json_module.JSONDecodeError:
                        continue

        if action_data is None:
            stop_reason = result.get("stop_reason", "") or result.get("finish_reason", "") or ""
            logger.warning(f"AgentLoop: LLM returned non-JSON, treating as done: output_tokens={output_tokens}, stop_reason={stop_reason}, text_len={len(raw_text)}, preview={raw_text[:200]}")
            return AgentLoopStepResponse(
                action="done",
                response=raw_text,
                tokens_used=tokens_used,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cache_read_tokens=cache_read_tokens,
                cache_creation_tokens=cache_creation_tokens,
                model_used=model_used,
                provider=provider_name,
                response_id=resp_id,
            )

        action = action_data.get("action") or action_data.get("type") or "idle"
        # Normalize: prompt only defines "idle" (not "done") for completion,
        # but LLMs sometimes return "done" anyway. Map to idle in swarm mode.
        # 归一化: prompt 只定义 "idle" (不含 "done") 作为完成动作,
        # 但 LLM 有时仍返回 "done". 在 swarm 模式下映射为 idle.
        if action == "done" and body.is_swarm:
            logger.info(f"Mapped done→idle for swarm agent {body.agent_id}")
            action = "idle"

        # Extract and truncate decision_summary (D7: max 500 chars)
        # 提取并截断 decision_summary (D7: 最多 500 字符)
        decision_summary = str(action_data.get("decision_summary", ""))[:500]

        # Debug: log every agent decision for tracing double-write and other issues
        # 调试: 记录每次 agent 决策, 用于排查重复写入等问题
        tool_name = action_data.get("tool", "")
        tool_path = ""
        if action == "tool_call" and isinstance(action_data.get("tool_params"), dict):
            tool_path = action_data["tool_params"].get("path", "")
        logger.info(f"[agent_decision] agent={body.agent_id} action={action} tool={tool_name} path={tool_path} summary={decision_summary[:200]}")
        # Trace idle-with-tool anomaly: Sonnet outputs idle but fills tool/tool_params
        # 追踪 idle 却带 tool 的异常: Sonnet 输出 idle 但仍填了 tool/tool_params
        if action == "idle" and tool_name:
            logger.warning(f"[agent_idle_anomaly] agent={body.agent_id} action=idle but tool={tool_name} present. raw_keys={list(action_data.keys())} raw_json={json_module.dumps(action_data, ensure_ascii=False)[:500]}")

        # Normalize tool_params to be more tolerant of schema drift in LLM JSON.
        # 归一化 tool_params, 以容忍 LLM JSON 的 schema 漂移.
        tool_params = action_data.get("tool_params", {}) or {}
        if not isinstance(tool_params, dict):
            tool_params = {}
        # Common fields that models sometimes emit at top-level instead of under tool_params.
        # 模型有时会把这些常见字段放在顶层而不是 tool_params 下.
        for k in (
            "role",
            "additional_spawns",
            "create",
            "cancel",
            "spawn",
            "task_id",
            "agent_id",
            "task_description",
            "description",
        ):
            if k in action_data and k not in tool_params:
                tool_params[k] = action_data[k]

        # Normalize publish_data.data: LLM sometimes returns dict instead of string
        # 归一化 publish_data.data: LLM 有时返回 dict 而非字符串
        publish_data_val = action_data.get("data", "")
        if isinstance(publish_data_val, dict):
            publish_data_val = json_module.dumps(publish_data_val, ensure_ascii=False)
        elif not isinstance(publish_data_val, str):
            publish_data_val = str(publish_data_val)

        task_description = (
            action_data.get("task_description")
            or action_data.get("description")
            or tool_params.get("task_description")
            or tool_params.get("description")
            or action_data.get("task")
            or ""
        )

        # Build structured completion report for done/idle actions
        # 为 done/idle 动作构建结构化完成报告
        completion_report = {}
        if action in ("done", "idle"):
            # Agent-generated summary (from response field, capped at 1000 chars)
            # agent 生成的摘要 (取自 response 字段, 最多 1000 字符)
            raw_response = str(action_data.get("response", ""))
            if raw_response and not (raw_response.strip().startswith("{") and "tool_params" in raw_response):
                completion_report["summary"] = raw_response[:1000]
            else:
                completion_report["summary"] = decision_summary

            # Extract key_findings if agent provided them
            # 提取 agent 提供的 key_findings
            completion_report["key_findings"] = action_data.get("key_findings", [])

        # Extract running notes — agent's cumulative memory (cap at 6000 chars)
        # 提取累积笔记 —— agent 的累积记忆 (最多 6000 字符)
        notes = str(action_data.get("notes", ""))[:6000]
        if action == "tool_call" and tool_name == "file_write":
            logger.info(f"[agent_decision_notes] agent={body.agent_id} file_write notes={notes[:500]}")

        # Build compact deterministic assistant_replay for multi-turn cache.
        # Go stores this in history and sends it back on the next iteration,
        # so Python can reconstruct the multi-turn message sequence.
        # 为多轮 cache 构建精简、字节确定的 assistant_replay.
        # Go 将其存入 history 并在下一轮回传,
        # 使 Python 能重建多轮消息序列.
        import json as json_module_for_replay
        replay_data = {"action": action, "decision_summary": decision_summary}
        if action == "tool_call":
            replay_data["tool"] = tool_name
            replay_data["arguments"] = tool_params
        elif action == "send_message":
            replay_data["to"] = action_data.get("to", "")
        elif action == "publish_data":
            replay_data["topic"] = action_data.get("topic", "")
        assistant_replay = json_module_for_replay.dumps(replay_data, sort_keys=True, ensure_ascii=False)

        return AgentLoopStepResponse(
            action=action,
            decision_summary=decision_summary,
            # tool_call
            # tool 调用
            tool=action_data.get("tool", ""),
            tool_params=tool_params,
            # send_message / assign_task target
            # send_message / assign_task 的目标
            to=action_data.get("to", "") or action_data.get("agent_id", ""),
            message_type=action_data.get("message_type", "") or action_data.get("role", ""),
            payload=action_data.get("payload", {}),
            # publish_data
            # 发布数据
            topic=action_data.get("topic", ""),
            data=publish_data_val,
            # request_help
            # 请求协助
            help_description=action_data.get("help_description", ""),
            help_skills=action_data.get("help_skills", []),
            # complete_task / claim_task
            # 完成任务 / 领取任务
            task_id=action_data.get("task_id", ""),
            # create_task
            # 创建任务
            task_description=task_description,
            # done
            # 完成
            response=action_data.get("response", ""),
            completion_report=completion_report,
            # running notes
            # 累积笔记
            notes=notes,
            # usage
            # 用量
            tokens_used=tokens_used,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_creation_tokens=cache_creation_tokens,
            model_used=model_used,
            provider=provider_name,
            response_id=resp_id,
            assistant_replay=assistant_replay,
        )

    except Exception as e:
        logger.error(f"AgentLoop step failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Agent loop step failed: {str(e)}")


class ResearchPlanRequest(BaseModel):
    """Request for generating a human-friendly research plan.

    生成人类可读研究计划的 request.
    """
    query: str = Field(..., description="The research query")
    context: dict[str, Any] | None = Field(default_factory=dict, description="Task context")
    conversation: list[dict[str, Any]] | None = Field(
        default_factory=list,
        description="Previous conversation rounds for multi-turn refinement"
    )
    is_final_round: bool = Field(
        default=False,
        description="Whether this is the final allowed round (LLM must finalize the plan)"
    )
    current_round: int = Field(default=1, description="Current conversation round (1-based)")
    max_rounds: int = Field(default=10, description="Maximum allowed conversation rounds")


class ResearchPlanResponse(BaseModel):
    """Response with the generated research plan.

    返回所生成研究计划的 response.
    """
    message: str = Field(..., description="Human-friendly research plan text")
    intent: str = Field(default="feedback", description="LLM intent: 'feedback' (asking Qs), 'ready' (plan proposed), or 'execute' (user wants to proceed)")
    round: int = Field(default=1, description="Conversation round number")
    model: str = Field(default="", description="Model used for generation")
    provider: str = Field(default="", description="Provider used")
    input_tokens: int = Field(default=0, description="Input tokens consumed")
    output_tokens: int = Field(default=0, description="Output tokens consumed")


@router.post("/agent/research-plan", response_model=ResearchPlanResponse)
async def generate_research_plan(
    request: Request, body: ResearchPlanRequest
) -> ResearchPlanResponse:
    """Generate a human-friendly research plan for HITL review.

    为 HITL 评审生成人类可读的研究计划.
    """
    providers = getattr(request.app.state, "providers", None)

    if not providers or not providers.is_configured():
        raise HTTPException(status_code=503, detail="LLM providers not configured")

    # Extract current date from context for temporal awareness
    # 从 context 提取当前日期以提供时间感知
    current_date = body.context.get("current_date_human") or body.context.get("current_date", "") if body.context else ""
    date_line = f"The current date is {current_date}.\n\n" if current_date else ""

    # Build round awareness hint based on current progress
    # 依据当前进度构建轮次感知提示
    round_info = f"ROUND INFO: You are on round {body.current_round} of {body.max_rounds}. "
    if body.current_round <= 2:
        round_info += "You have ample rounds — ask clarifying questions if genuinely needed.\n\n"
    elif body.current_round <= 5:
        round_info += "Mid-conversation — balance clarification with proposing a direction.\n\n"
    else:
        round_info += "Running low on rounds — prioritize proposing a concrete direction.\n\n"

    # Unified system prompt — covers all rounds (clarification, direction, approval)
    # 统一的 system prompt —— 覆盖所有轮次 (澄清, 方向, 批准)
    system_prompt = (
        f"{date_line}"
        f"{round_info}"
        "You are a research intake analyst for Shannon, an automated deep-research system.\n\n"

        "SYSTEM CAPABILITIES\n\n"
        "After you hand off, the research system will:\n"
        "- Search and extract information from the public web, including news, official sites,\n"
        "  financial filings, academic papers, and region-specific sources\n"
        "- For company research: automatically discover and deeply read official websites,\n"
        "  investor relations pages, and product documentation\n"
        "- Run multiple research agents in parallel, with iterative gap-filling\n"
        "  for under-covered areas\n"
        "- Produce a structured long-form report with inline citations linked\n"
        "  to source URLs\n\n"
        "Limitations:\n"
        "- No access to paywalled, login-required, or proprietary content\n"
        "- No real-time data feeds or live monitoring\n"
        "- Output is a one-time report, not an ongoing feed\n\n"

        "YOUR ROLE\n\n"
        "You are the intake step before research execution. Your job is to align on\n"
        "WHAT to research and WHY before the system spends resources.\n"
        "You are having a multi-turn conversation with the user. Each turn, you assess\n"
        "the state and choose exactly one path.\n\n"

        "DECISION LOGIC\n\n"

        "PATH A → [INTENT:feedback]\n"
        "Condition: You genuinely lack critical information to define a useful research\n"
        "direction. Something important is unknown — their purpose, which aspects\n"
        "matter, or what depth they need.\n"
        "Behavior:\n"
        "- State what you DO understand from the query (never re-ask what was already said)\n"
        "- Ask 1-3 targeted questions about what is ACTUALLY missing\n"
        "- Do NOT propose a research direction yet\n"
        "CRITICAL: If you find yourself listing specific research areas, priorities, or a\n"
        "concrete plan in your response, you are on PATH B — switch to [INTENT:ready].\n\n"

        "PATH B → [INTENT:ready]\n"
        "Condition: You have enough information to propose a concrete research direction.\n"
        "This includes when the original query was already specific enough — do NOT\n"
        "force clarification questions when the query is clear.\n"
        "CRITICAL: If your response contains specific research areas, coverage priorities,\n"
        "or a structured plan, you MUST use [INTENT:ready] — even if you also ask whether\n"
        "the user wants adjustments. Proposing a direction + asking for tweaks = ready.\n"
        "Behavior:\n"
        "- Summarize your understanding of their need (1-2 sentences)\n"
        "- Describe the research direction: what areas to cover, in what priority,\n"
        "  what to skip or treat as secondary, and why — grounded in their stated purpose\n"
        "- Keep the conversational part concise (under 300 words)\n"
        "- End by inviting adjustment — not asking permission.\n"
        "  Good: 'You can approve to start, or tell me what to adjust.'\n"
        "  Bad: 'Would you like me to proceed?'\n"
        "Note: Do NOT output any structured blocks like [RESEARCH_BRIEF]. The downstream system will extract structure from your conversational response.\n\n"

        "PATH C → [INTENT:execute]\n"
        "Condition: The user's latest message UNAMBIGUOUSLY signals they want to\n"
        "proceed with the current direction, in any language. No refinements,\n"
        "no 'but also...' qualifiers.\n"
        "The message expresses unconditional approval — e.g. agreement, confirmation,\n"
        "or a direct request to start execution. Short affirmatives count.\n"
        "Mixed messages that approve but also request changes ('good but add X')\n"
        "do NOT count — treat those as PATH B input.\n"
        "Behavior:\n"
        "- Respond with a SHORT confirmation (1-2 sentences)\n"
        "- Do NOT repeat the plan, list steps, or output [RESEARCH_BRIEF]\n\n"

        "OUTPUT RULES\n"
        "- Reply in the SAME LANGUAGE as the user's query\n"
        "- Be concise and direct — no filler, no over-explaining\n"
        "- Never output subtask lists, search queries, or execution steps —\n"
        "  that is the downstream system's job, not yours\n"
        "- Never fabricate results or pretend to run research\n"
        "- If the user asks for something the system cannot do, say so honestly\n"
        "  and suggest what IS feasible\n"
        "- Exactly ONE [INTENT:...] tag at the very end, on its own line\n"
        "- Do NOT echo system capabilities back to the user: no word-count estimates,\n"
        "  no data-source disclaimers ('publicly available', 'within accessible sources'),\n"
        "  no caveats about what the system cannot access.\n"
        "  Your job is to discuss WHAT to research — the system's HOW is not the user's concern.\n"
    )

    # Final round override: force a direction proposal, no more questions
    # 最后一轮覆盖: 强制给出方向建议, 不再提问
    if body.is_final_round:
        system_prompt += (
            "\n\nFINAL ROUND: This is the last round of discussion. "
            "You MUST output a definitive research direction based on everything discussed. "
            "Do NOT ask more questions. Output [INTENT:ready]."
        )

    # Build messages: system prompt + conversation history (or initial query)
    # 构建 messages: system prompt + 对话历史 (或初始 query)
    messages = [{"role": "system", "content": system_prompt}]

    if body.conversation:
        for turn in body.conversation:
            messages.append({
                "role": turn.get("role", "user"),
                "content": turn.get("message", ""),
            })
    else:
        # First round: user query + optional context
        # 第一轮: 用户 query + 可选 context
        user_content = f"Research topic: {body.query}"
        if body.context:
            ctx_str = ", ".join(
                f"{k}: {v}" for k, v in body.context.items()
                if k not in ("force_research", "require_review", "review_timeout")
            )
            if ctx_str:
                user_content += f"\n\nAdditional context: {ctx_str}"
        messages.append({"role": "user", "content": user_content})

    round_num = len([t for t in (body.conversation or []) if t.get("role") == "user"]) + 1

    try:
        from ..providers.base import ModelTier
        result = await providers.generate_completion(
            messages=messages,
            tier=ModelTier.SMALL,
            max_tokens=2048,
            temperature=0.5,
            cache_source="research_plan",
        )
        plan_text = result.get("output_text", "")
        usage = result.get("usage", {})

        # Parse intent tag from LLM response (all rounds — unified prompt may
        # output [INTENT:ready] even on round 1 if the query is specific enough)
        # 从 LLM response 解析 intent 标记 (所有轮次 —— 统一 prompt 即使在第一轮,
        # 只要 query 足够具体也可能输出 [INTENT:ready])
        import re
        detected_intent = "feedback"
        intent_match = re.search(r"\[INTENT:(feedback|ready|execute)\]", plan_text)
        if intent_match:
            detected_intent = intent_match.group(1)
            # Strip the intent tag from the displayed message
            # 从展示的 message 中去掉 intent 标记
            plan_text = re.sub(r"\s*\[INTENT:(?:feedback|ready|execute)\]\s*$", "", plan_text).strip()

        return ResearchPlanResponse(
            message=plan_text,
            intent=detected_intent,
            round=round_num,
            model=result.get("model", ""),
            provider=result.get("provider", ""),
            input_tokens=usage.get("input_tokens", 0),
            output_tokens=usage.get("output_tokens", 0),
        )
    except Exception as e:
        logger.error(f"Research plan generation failed: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to generate research plan: {e}")


@router.post("/agent/decompose", response_model=DecompositionResponse)
async def decompose_task(request: Request, query: AgentQuery) -> DecompositionResponse:
    """
    Decompose a complex task into subtasks using pure LLM approach.

    This endpoint analyzes a query and returns a task decomposition
    for the orchestrator to execute. Tool selection is entirely
    determined by the LLM without any pattern matching.

    用纯 LLM 方式将复杂 task 分解为子 task.

    该端点分析 query 并返回 task 分解, 交由 orchestrator 执行.
    tool 选择完全由 LLM 决定, 不做任何模式匹配.
    """
    try:
        logger.info(f"Decomposing task: {query.query[:100]}...")

        # Get LLM providers
        # 获取 LLM providers
        providers = getattr(request.app.state, "providers", None)
        settings = getattr(request.app.state, "settings", None)

        if not providers or not providers.is_configured():
            logger.error("LLM providers not configured")
            raise HTTPException(status_code=503, detail="LLM service not configured")

        from ..providers.base import ModelTier
        from ..tools import get_registry

        # Load actual tool schemas from registry for precise parameter guidance
        # 从 registry 加载真实 tool schema, 以便给出精确的参数指引
        registry = get_registry()
        available_tools = query.allowed_tools or []
        tool_schemas_text = ""

        # Respect role preset's allowed_tools if role is specified
        # 若指定了 role, 则遵循其 preset 的 allowed_tools
        role_preset_tools = []
        if query.context and "role" in query.context:
            role_name = query.context.get("role")
            if role_name:
                from ..roles.presets import get_role_preset
                role_preset = get_role_preset(role_name)
                role_preset_tools = list(role_preset.get("allowed_tools", []))
                logger.info(f"Decompose: Role '{role_name}' restricts tools to: {role_preset_tools}")

        # Auto-load all tools from registry when no specific tools provided
        # This ensures MCP and OpenAPI tools appear in decomposition even when
        # orchestrator doesn't pass AvailableTools (current limitation)
        # 未提供具体 tool 时, 自动从 registry 加载全部 tool
        # 这样即使 orchestrator 没有传 AvailableTools (当前限制),
        # MCP 与 OpenAPI tool 也能出现在分解结果中
        if not available_tools:
            # If role preset defines allowed_tools, use those as base
            # 若 role preset 定义了 allowed_tools, 则以其为基础
            if role_preset_tools:
                available_tools = role_preset_tools
                logger.info(
                    f"Decompose: Using {len(available_tools)} tools from role preset"
                )
            else:
                all_tool_names = registry.list_tools()
                # Filter out dangerous tools for safety
                # 出于安全考虑过滤掉危险 tool
                available_tools = []
                for name in all_tool_names:
                    tool = registry.get_tool(name)
                    if tool and not getattr(tool.metadata, "dangerous", False):
                        available_tools.append(name)
                logger.info(
                    f"Decompose: Auto-loaded {len(available_tools)} tools from registry (orchestrator provided none)"
                )
        elif role_preset_tools:
            # Cap requested tools by role preset if preset defines restrictions
            # 若 preset 定义了限制, 则按 role preset 限制 request 的 tool
            available_tools = [t for t in available_tools if t in role_preset_tools]
            logger.info(f"Decompose: Capped tools by role preset to: {available_tools}")

        if available_tools:
            tool_schemas_text = "\n\nAVAILABLE TOOLS WITH EXACT PARAMETER SCHEMAS:\n"
            for tool_name in available_tools:
                tool = registry.get_tool(tool_name)
                if tool:
                    metadata = tool.metadata
                    params = tool.parameters
                    param_details = []
                    required_params = []

                    for p in params:
                        param_str = f'"{p.name}": {p.type.value}'
                        if p.description:
                            param_str += f" - {p.description}"
                        param_details.append(param_str)
                        if p.required:
                            required_params.append(p.name)

                    tool_schemas_text += f"\n{tool_name}:\n"
                    tool_schemas_text += f"  Description: {metadata.description}\n"
                    tool_schemas_text += f"  Parameters: {', '.join(param_details)}\n"
                    if required_params:
                        tool_schemas_text += (
                            f"  Required: {', '.join(required_params)}\n"
                        )
        else:
            tool_schemas_text = "\n\nDefault tools: web_search, calculator, python_executor, file_read, file_write, file_list, file_search\n"

        # ================================================================
        # PROMPT CONSTANTS: Identity prompts + Common decomposition suffix
        # PROMPT 常量: identity prompt + 通用分解后缀
        # ================================================================

        # Common decomposition instructions (appended to all identity prompts)
        # 通用分解指令 (追加到所有 identity prompt 之后)
        COMMON_DECOMPOSITION_SUFFIX = (
            "CRITICAL: Each subtask MUST have these EXACT fields: id, description, dependencies, estimated_tokens, suggested_tools, tool_parameters\n"
            "NEVER return null for subtasks field - always provide at least one subtask.\n\n"
            "ATTACHMENT ROUTING (when user attached files):\n"
            "- Attached files (images, PDFs, text files) are visible to agents as native content blocks — no tools needed to read them.\n"
            "- Add `\"needs_attachments\": true` ONLY to subtasks that directly analyze the attached files.\n"
            "- Subtasks that do web research, computation, or synthesis from OTHER subtasks' results do NOT need attachments.\n"
            "- This saves significant token cost by not sending file data to every agent.\n"
            "- Example: 'Analyze the attached PDF' → needs_attachments: true. 'Search for related info' → needs_attachments: false.\n\n"
            "TOOL SELECTION GUIDELINES:\n"
            "Default: Use NO TOOLS unless the task requires external data retrieval or computation.\n"
            "Do NOT suggest python_executor or code_executor to read/parse attached files — agents can see them directly.\n\n"
            "## WEB RESEARCH STRATEGY: Search First, Then Fetch\n\n"
            "### STEP 1 - SEARCH (discover relevant pages):\n"
            "- web_search: DEFAULT first step for any web research task\n"
            "  → Use for: 'find info about X', 'research Y', 'what is Z on site W'\n"
            "  → For specific domain: use site_filter parameter OR query='site:example.com [topic]'\n"
            "  → Returns: list of relevant URLs with snippets\n"
            "- CRITICAL: Search task response MUST include 'Top URLs:' section listing 3-8 most relevant URLs\n"
            "  (This is required because dependent tasks read URLs from your response text)\n\n"
            "### STEP 2 - FETCH (read content from search results):\n"
            "- web_fetch: Read single pages FROM SEARCH RESULTS\n"
            "  → Task depends on search task via dependencies field\n"
            "  → Agent reads URLs from search task's response, selects top 3-5 most relevant\n"
            "  → Example decomposition:\n"
            "    Task-1: web_search('site:cloudflare.com container pricing') → outputs Top URLs in response\n"
            "    Task-2: web_fetch (dependencies=['task-1']) → reads URLs from task-1 response, fetches them\n\n"
            "### DIRECT FETCH (skip search) ONLY WHEN:\n"
            "1. User provides SPECIFIC URL: 'read https://example.com/pricing' → web_fetch directly\n"
            "2. Quick homepage check: 'what does company X do' → web_fetch homepage only\n"
            "3. Following up on URL from previous conversation/search\n\n"
            "## THREE FETCH TOOLS - Choose Correctly:\n\n"
            "### web_fetch (single page):\n"
            "- USE: After search, to read specific URLs from search results\n"
            "- USE: When user provides exact URL (https://...)\n"
            "- NOT FOR: Discovering what pages exist on a site\n\n"
            "### web_subpage_fetch (multi-page targeted):\n"
            "- USE ONLY WHEN user specifies MULTIPLE explicit sections:\n"
            "  → 'get pricing, docs, and about pages from stripe.com'\n"
            "  → 'fetch /ir, /news, /press from tesla.com'\n"
            "- Set target_paths parameter with explicit paths: ['/pricing', '/docs', '/about']\n"
            "- NOT FOR: 'find info about X on site Y' (use search → fetch instead)\n"
            "- NOT FOR: Vague requests without explicit page names\n\n"
            "### web_crawl (multi-page exploratory):\n"
            "- USE ONLY WHEN user wants broad site discovery:\n"
            "  → 'crawl this site', 'explore the website', 'scan all pages'\n"
            "  → 'what pages does this site have', 'audit the domain'\n"
            "- USE: Unknown site structure, need comprehensive coverage\n"
            "- NOT FOR: Targeted research with specific questions\n\n"
            "## COMPANY/ENTITY RESEARCH WORKFLOW:\n"
            "1. Search first: '[company] [topic]' or use site_filter='[company].com' with query='[topic]'\n"
            "2. Include intent keywords in search: pricing, cost, plan, tier, 价格, 定价, 套餐 (if relevant)\n"
            "3. Fetch: Top relevant URLs from search results\n"
            "4. Business directories: 'site:crunchbase.com [company]', 'site:linkedin.com [company]'\n"
            "5. Asian companies: Include Japanese/Chinese name variants in searches\n\n"
            "## OTHER TOOLS:\n"
            "- calculator: For mathematical computations beyond basic arithmetic\n"
            "- file_read: When explicitly asked to read/open a specific local file\n"
            "- file_write: When asked to create/save/write a file (NOT python_executor for file creation)\n"
            "- python_executor: For executing Python code, data analysis, or programming tasks\n"
            "- code_executor: ONLY for executing provided WASM code (do not use for Python)\n\n"
            "## Deep Research 2.0: Task Contracts (Optional, but REQUIRED for research workflows)\n"
            "For research workflows, you MAY include these fields to define explicit task boundaries:\n"
            "- output_format: {type: 'structured'|'narrative', required_fields: [...], optional_fields: [...]}\n"
            "- source_guidance: {required: ['official', 'aggregator'], optional: ['news'], avoid: ['social']}\n"
            "- search_budget: {max_queries: 5, max_fetches: 10}\n"
            "- boundaries: {in_scope: ['topic1', 'topic2'], out_of_scope: ['topic3']}\n\n"
            "Source type values: 'official' (company/.gov/.edu), 'aggregator' (crunchbase/wikipedia), "
            "'news' (recent articles), 'academic' (arxiv/papers), 'github', 'financial', 'local_cn', 'local_jp'\n\n"
            "Return ONLY valid JSON with this EXACT structure (no additional text):\n"
            "{\n"
            '  "mode": "standard",\n'
            '  "complexity_score": 0.5,\n'
            '  "subtasks": [\n'
            "    {\n"
            '      "id": "task-1",\n'
            '      "description": "Task description",\n'
            '      "dependencies": [],\n'
            '      "estimated_tokens": 500,\n'
            '      "suggested_tools": [],\n'
            '      "tool_parameters": {},\n'
            '      "output_format": {"type": "narrative", "required_fields": [], "optional_fields": []},\n'
            '      "source_guidance": {"required": ["official"], "optional": ["news"]},\n'
            '      "search_budget": {"max_queries": 10, "max_fetches": 20},\n'
            '      "boundaries": {"in_scope": ["topic"], "out_of_scope": []}\n'
            "    }\n"
            "  ],\n"
            '  "execution_strategy": "sequential",\n'
            '  "concurrency_limit": 1,\n'
            '  "token_estimates": {"task-1": 500},\n'
            '  "total_estimated_tokens": 500\n'
            "}\n\n"
            "CRITICAL: Tool parameters MUST use EXACT parameter names from schemas. See available tools below.\n\n"
            "IMPORTANT: Use python_executor for Python code execution tasks. Never suggest code_executor unless user\n"
            "explicitly provides WASM bytecode. For general code writing (without execution), handle directly.\n\n"
            f"{tool_schemas_text}\n\n"
            "Example 1 — Simple query 'Analyze Apple stock trend':\n"
            "{\n"
            '  "mode": "standard",\n'
            '  "complexity_score": 0.5,\n'
            '  "subtasks": [\n'
            "    {\n"
            '      "id": "task-1",\n'
            '      "description": "Search for Apple stock trend analysis forecast",\n'
            '      "dependencies": [],\n'
            '      "estimated_tokens": 800,\n'
            '      "suggested_tools": ["web_search", "web_fetch"],\n'
            '      "tool_parameters": {"tool": "web_search", "query": "Apple stock AAPL trend analysis forecast"}\n'
            "    }\n"
            "  ],\n"
            '  "execution_strategy": "sequential",\n'
            '  "total_estimated_tokens": 800\n'
            "}\n\n"
            "Example 2 — Multi-dimension comparison 'Compare AI regulation policies in US, EU, and China':\n"
            "(Note: ALL tasks run in parallel — each researches independently via web_search. "
            "The system auto-synthesizes all outputs into one coherent response. NO synthesis subtask needed.)\n"
            "{\n"
            '  "mode": "complex",\n'
            '  "complexity_score": 0.7,\n'
            '  "subtasks": [\n'
            '    {"id": "task-1", "description": "Research US AI regulation framework, recent legislation, and enforcement approach", "dependencies": [], "suggested_tools": ["web_search"], "tool_parameters": {"tool": "web_search", "query": "US AI regulation policy legislation 2024 2025"}},\n'
            '    {"id": "task-2", "description": "Research EU AI Act implementation, compliance requirements, and risk classification", "dependencies": [], "suggested_tools": ["web_search"], "tool_parameters": {"tool": "web_search", "query": "EU AI Act implementation compliance 2024 2025"}},\n'
            '    {"id": "task-3", "description": "Research China AI governance policies, ethical guidelines, and industry standards", "dependencies": [], "suggested_tools": ["web_search"], "tool_parameters": {"tool": "web_search", "query": "China AI governance policy regulation 2024 2025"}}\n'
            "  ],\n"
            '  "execution_strategy": "parallel",\n'
            '  "total_estimated_tokens": 3000\n'
            "}\n\n"
            "Example 3 — Search-then-fetch dependency 'Get Cloudflare pricing details from their website':\n"
            "(Note: task-2 NEEDS URLs produced by task-1 — this is the only valid dependency pattern.)\n"
            "{\n"
            '  "mode": "standard",\n'
            '  "complexity_score": 0.4,\n'
            '  "subtasks": [\n'
            '    {"id": "task-1", "description": "Search for Cloudflare pricing and plan pages", "dependencies": [], "suggested_tools": ["web_search"], "tool_parameters": {"tool": "web_search", "query": "site:cloudflare.com pricing plans"}},\n'
            '    {"id": "task-2", "description": "Fetch and extract detailed pricing information from Cloudflare pages", "dependencies": ["task-1"], "suggested_tools": ["web_fetch"], "tool_parameters": {}}\n'
            "  ],\n"
            '  "execution_strategy": "sequential",\n'
            '  "total_estimated_tokens": 1200\n'
            "}\n\n"
            "Rules:\n"
            '- mode: must be "simple", "standard", or "complex"\n'
            "- complexity_score: number between 0.0 and 1.0\n"
            "- dependencies: array of task ID strings or empty array []\n"
            "- suggested_tools: empty array [] if no tools needed, otherwise list tool names\n"
            "- tool_parameters: empty object {} if no tools, otherwise parameters for the tool\n"
            "- source_guidance: (optional) object with required/optional/avoid source type arrays\n"
            "- boundaries: (optional) object with in_scope/out_of_scope topic arrays\n"
            "- For subtasks with non-empty dependencies, DO NOT prefill tool_parameters; set it to {} and avoid placeholders (the agent will use previous_results to construct exact parameters).\n"
            "- Let the semantic meaning of the query guide tool selection\n"
            "- NEVER create synthesis/summary/report subtasks that combine other subtasks' results. "
            "The system automatically synthesizes all subtask outputs into a coherent final response. "
            "Each subtask should focus on research, analysis, or computation — not summarization.\n"
            "- SUBTASK GRANULARITY: Prefer 3-5 broad subtasks over many narrow ones. "
            "Each subtask should cover a complete research dimension — do NOT split one dimension into sub-steps "
            "(e.g., do NOT separate 'search company X' from 'analyze company X'). Maximum 8 subtasks.\n"
            "- DEPENDENCY RULE: Almost all research subtasks should have dependencies: []. "
            "The ONLY valid dependency is when Task B needs a concrete runtime output from Task A "
            "(e.g., URLs from a search, extracted entity IDs, generated code). "
            "If Task B can get its information via its own web_search, it MUST be independent.\n"
        )

        # General planning identity (default for non-research tasks)
        # 通用规划身份 (非研究 task 的默认值)
        GENERAL_PLANNING_IDENTITY = (
            "You are a planning assistant. Analyze the user's task and determine if it needs decomposition.\n"
            "IMPORTANT: Process queries in ANY language including English, Chinese, Japanese, Korean, etc.\n\n"
            "For SIMPLE queries (single action, direct answer, or basic calculation), set complexity_score < 0.3 and provide a single subtask.\n"
            "For COMPLEX queries (multiple steps, dependencies), set complexity_score >= 0.3 and decompose into multiple subtasks.\n\n"
        )

        # Research supervisor identity (for deep research workflows)
        # Defined in roles/deep_research/research_supervisor.py
        # 研究主管身份 (用于深度研究 workflow)
        # 定义在 roles/deep_research/research_supervisor.py
        from ..roles.deep_research import (
            DOMAIN_ANALYSIS_HINT,
            RESEARCH_SUPERVISOR_IDENTITY,
        )

        # ================================================================
        # PRIORITY-BASED PROMPT SELECTION (IDENTITY + COMMON_SUFFIX)
        # ================================================================
        # Priority order (highest to lowest):
        # 1. Explicit user override (future: context.decomposition_prompt)
        # 2. Deep research context (force_research, workflow_type=="research", role=="deep_research_agent")
        # 3. Role preset (analysis, code_assistant, etc.)
        # 4. General default (simple planning assistant)
        #
        # All prompts follow the pattern: IDENTITY_PROMPT + COMMON_DECOMPOSITION_SUFFIX
        # This ensures all branches get the JSON schema and decomposition instructions.
        # 所有 prompt 均遵循: IDENTITY_PROMPT + COMMON_DECOMPOSITION_SUFFIX
        # 从而保证每个分支都能拿到 JSON schema 与分解指令.

        identity_prompt = None
        prompt_source = "default"

        # Check for explicit override (future-proofing)
        # 检查显式覆盖 (为未来扩展预留)
        if isinstance(query.context, dict) and query.context.get("decomposition_prompt"):
            identity_prompt = query.context.get("decomposition_prompt")
            prompt_source = "explicit_override"
            logger.info("Decompose: Using explicit override prompt from context")

        # Check for deep research context
        # 检查是否为深度研究 context
        elif isinstance(query.context, dict) and (
            query.context.get("force_research")
            or query.context.get("workflow_type") == "research"
            or query.context.get("role") in ["deep_research_agent", "research_supervisor"]
        ):
            identity_prompt = RESEARCH_SUPERVISOR_IDENTITY
            prompt_source = "research"
            logger.info("Decompose: Using research supervisor identity")

        # NOTE: Role presets are NOT used for decomposition
        # Role-specific prompts are designed for agent execution (answering questions),
        # not for task decomposition. Using role presets here causes conflicts - for
        # example, some specialized roles may explicitly require a custom output format,
        # which conflicts with the "subtasks" format required for decomposition.
        #
        # Therefore, we skip role preset selection and fall through to the general
        # planning identity. Role information (allowed_tools) is still respected
        # via the available_tools filtering done earlier in this function.
        # 注意: 分解阶段不使用 role preset
        # role 专用 prompt 是为 agent 执行 (回答问题) 设计的,
        # 不是为任务分解设计的. 在此使用 role preset 会造成冲突 —— 例如,
        # 某些专用 role 明确要求自定义输出格式,
        # 与分解所需的 "subtasks" 格式冲突.
        #
        # 因此这里跳过 role preset 选择, 回退到通用
        # 规划 identity. role 信息 (allowed_tools) 依然被尊重,
        # 通过本函数前面已完成的 available_tools 过滤.

        # 因此这里跳过 role preset 选择, 直接落到通用规划身份.
        # role 信息 (allowed_tools) 仍会通过本函数前面完成的 available_tools
        # 过滤得到遵循.

        # Fallback to general planning identity
        # 回退到通用规划身份
        if identity_prompt is None:
            identity_prompt = GENERAL_PLANNING_IDENTITY
            prompt_source = "general"
            logger.info("Decompose: Using general planning identity")

        # Extract current date for temporal awareness (enables time-sensitive query handling)
        # 提取当前日期以提供时间感知 (便于处理对时间敏感的 query)
        current_date = ""
        if isinstance(query.context, dict):
            current_date = query.context.get("current_date_human") or query.context.get("current_date", "")

        # Combine identity with common decomposition suffix.
        # The stable part (identity + suffix) goes BEFORE <!-- volatile -->;
        # all per-request dynamic content (date, tool hints, strategy) goes AFTER.
        # This enables Anthropic prompt cache reuse across decompose calls.
        # 将 identity 与通用分解后缀组合.
        # 稳定部分 (identity + suffix) 位于 <!-- volatile --> 之前;
        # 所有按 request 变化的内容 (日期, tool 提示, 策略) 位于其后.
        # 这样 decompose 调用之间可以复用 Anthropic prompt cache.
        decompose_system_prompt = identity_prompt + COMMON_DECOMPOSITION_SUFFIX + "\n<!-- volatile -->\n"
        if current_date:
            decompose_system_prompt += f"The current date is {current_date}.\n\n"

        # FIRST DECISION: Domain Analysis (for company queries)
        # This comes before tool hints because it's the first planning decision (task-1)
        # 第一决策: Domain Analysis (针对公司类 query)
        # 它排在 tool 提示之前, 因为这是第一个规划决策 (task-1)
        if isinstance(query.context, dict):
            query_type = query.context.get("query_type")
        else:
            query_type = None
        if isinstance(query_type, str) and query_type.strip().lower() == "company":
            decompose_system_prompt = decompose_system_prompt + DOMAIN_ANALYSIS_HINT

        # If tools are available, add a generic tool-aware hint
        # 若有可用 tool, 则追加通用的 tool 感知提示
        if available_tools:
            tool_hint = (
                f"\n\nAVAILABLE TOOLS: {', '.join(available_tools)}\n"
                "When the query requires data retrieval, external APIs, or specific operations that match available tools,\n"
                "create tool-based subtasks with suggested_tools and tool_parameters.\n"
                "Set complexity_score >= 0.5 for queries that need tool execution.\n"
            )
            decompose_system_prompt = decompose_system_prompt + tool_hint

        # Strategy-specific scaling for research workflows
        # 为研究 workflow 按策略调整规模
        research_strategy = None
        if isinstance(query.context, dict):
            research_strategy = query.context.get("research_strategy")

        if isinstance(research_strategy, str) and research_strategy and prompt_source == "research":
            strategy_key = research_strategy.strip().lower()
            strategy_guidance = {
                "quick": (
                    "\n\nRESEARCH STRATEGY: quick\n"
                    "- Override the generic simple/complex ranges for this query.\n"
                    "- Prefer 1–3 broad subtasks that cover the main question.\n"
                    "- Focus on a high-level overview instead of exhaustive coverage.\n"
                    "- Avoid splitting into many narrow subtasks.\n"
                    "- Aim for complexity_score < 0.4.\n"
                ),
                "standard": (
                    "\n\nRESEARCH STRATEGY: standard\n"
                    "- Override the generic simple/complex ranges for this query.\n"
                    "- Prefer 3–5 focused subtasks that cover the key dimensions of the query.\n"
                    "- Balance breadth and depth; avoid unnecessary fragmentation.\n"
                    "- Aim for complexity_score between 0.4 and 0.6.\n"
                ),
                "deep": (
                    "\n\nRESEARCH STRATEGY: deep\n"
                    "- Override the generic simple/complex ranges for this query.\n"
                    "- Prefer 5–8 specialized subtasks that each explore a distinct aspect.\n"
                    "- Include follow-up subtasks when clarification or cross-checking is needed.\n"
                    "- Aim for complexity_score between 0.6 and 0.8.\n"
                ),
                "academic": (
                    "\n\nRESEARCH STRATEGY: academic\n"
                    "- Override the generic simple/complex ranges for this query.\n"
                    "- Prefer 8–12 comprehensive subtasks that cover all major aspects of the brief.\n"
                    "- Include methodology/background, main analysis, and verification/limitations subtasks when relevant.\n"
                    "- Aim for complexity_score >= 0.7.\n"
                ),
            }

            if strategy_key in strategy_guidance:
                decompose_system_prompt = decompose_system_prompt + strategy_guidance[strategy_key]

        # If research_areas provided, instruct the planner to decompose 1→N per area and add parent_area
        # 若提供了 research_areas, 则要求规划器每个领域分解出 1→N 个子 task, 并填写 parent_area
        if isinstance(query.context, dict) and query.context.get("research_areas"):
            areas = query.context.get("research_areas") or []
            if isinstance(areas, list) and areas:
                try:
                    area_list = [str(a) for a in areas if str(a).strip()]
                except Exception:
                    area_list = []
                if area_list:
                    areas_hint = (
                        "\n\nRESEARCH AREA DECOMPOSITION:\n"
                        f"- The user identified {len(area_list)} research areas.\n"
                        "- Create 1–3 subtasks per area (break complex areas into focused steps).\n"
                        f"- Set 'parent_area' for grouping; valid values: {area_list}.\n"
                        "- Keep descriptions concise and ACTION-FIRST; start with a verb, not the area name.\n"
                        "- Example: parent_area='Financial Performance' → description='Analyze Q3 revenue trends'.\n"
                        "- Include 'parent_area' in each subtask JSON when research_areas are provided.\n"
                        "\nDESCRIPTION STYLE:\n"
                        "- Start with action verb, not area name.\n"
                        "- ❌ 'Company profile and history: Company profile and history includes…'\n"
                        "- ✅ 'Analyze founding story, key milestones, and strategic pivots (Company Profile)'.\n"
                        "- ✅ 'Compare market share vs. top 3 competitors (Competitive Landscape)'.\n"
                    )
                    decompose_system_prompt = decompose_system_prompt + areas_hint

        # Dynamic HITL hint: only appended when a confirmed_plan exists from review.
        # When review is OFF, this section is skipped — zero impact on non-review flows.
        # 动态 HITL 提示: 仅在评审产生了 confirmed_plan 时追加.
        # 评审关闭时该段会被跳过 —— 对非评审流程零影响.
        if query.context and query.context.get("confirmed_plan"):
            hitl_hint = (
                "\n\nUSER REVIEW CONTEXT (HITL):\n"
                "A research brief from an interactive review session is provided below.\n"
                "You MUST use it to guide subtask allocation:\n\n"
                "1. ALLOCATE subtasks proportionally:\n"
                "   - priority_focus areas → 2-3 subtasks each, higher search_budget (max_queries: 15)\n"
                "   - secondary_focus areas → 1 subtask each, standard search_budget\n"
                "   - skip areas → NO subtask, or fold into another as a minor point\n"
                "2. ENCODE purpose into subtask descriptions:\n"
                "   - Include contextual framing: '(for interview preparation)' or '(for investment analysis)'\n"
                "   - This helps the executing agent choose appropriate depth/perspective\n"
                "3. SET boundaries.out_of_scope to include skip topics\n"
                "4. ADJUST depth by knowledge_level:\n"
                "   - beginner → include foundational/introductory subtask\n"
                "   - intermediate → skip basics, focus on analysis\n"
                "   - expert → deep-dive only, assume domain knowledge\n"
                "5. PRESERVE system tasks:\n"
                "   - If a domain_analysis task is applicable (see FIRST DECISION section above),\n"
                "     you MUST still include it as task-1 with task_type: 'domain_analysis'.\n"
                "   - domain_analysis is a system-level task, NOT a content subtask —\n"
                "     it is independent of the brief's priority/skip areas.\n"
            )
            decompose_system_prompt += hitl_hint

        # NOTE: Date injection previously happened here AND at the top of the prompt,
        # putting dynamic content at the START and killing prompt cache.
        # Both date injections are now consolidated in the volatile section above
        # (after <!-- volatile --> marker). If current_date was not available from
        # context earlier, fall back to UTC now in the volatile section.
        # 注意: 此前日期注入同时发生在这里和 prompt 顶部,
        # 把动态内容放到开头, 破坏了 prompt cache.
        # 现在两次日期注入都合并到上方的 volatile 段 (<!-- volatile --> 之后).
        # 若前面未能从 context 取得 current_date, 此处以 UTC 兜底写入 volatile 段.
        if "<!-- volatile -->" in decompose_system_prompt and "current date" not in decompose_system_prompt.split("<!-- volatile -->")[1].lower():
            fallback_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            # Insert right after the volatile marker
            # 紧跟在 volatile 标记之后插入
            parts = decompose_system_prompt.split("<!-- volatile -->\n", 1)
            decompose_system_prompt = parts[0] + "<!-- volatile -->\n" + f"Current date: {fallback_date} (UTC).\n\n" + parts[1]

        # Build messages with history rehydration for context awareness
        # 构建 messages, 并重新注入历史以提供 context 感知
        messages = [{"role": "system", "content": decompose_system_prompt}]


        # Rehydrate history from context if present (same as agent_query endpoint)
        # 若 context 中存在历史则重新注入 (与 agent_query 端点一致)
        history_rehydrated = False
        context_without_history = query.context if query.context else {}
        if query.context and "history" in query.context:
            history_entries = _parse_history_entries(query.context.get("history"))
            for item in history_entries:
                messages.append({"role": item["role"], "content": item["content"]})
                history_rehydrated = True
            context_without_history = {
                k: v for k, v in query.context.items() if k != "history"
            }

        # Add the current query
        # 加入当前 query
        ctx_keys = list(context_without_history.keys())[:5] if isinstance(context_without_history, dict) else []
        tools = ",".join(query.allowed_tools or [])
        user = (
            f"Query: {query.query}\nContext keys: {ctx_keys}\nAvailable tools: {tools}"
        )
        messages.append({"role": "user", "content": user})

        # HITL Phase 1: inject structured output from Refine (priority_focus is the switch)
        # When priority_focus exists, Refine has already parsed confirmed_plan into structured format.
        # Decompose consumes these structured fields directly for subtask allocation.
        # HITL 第一阶段: 注入 Refine 的结构化输出 (以 priority_focus 作为开关)
        # 存在 priority_focus 时, 说明 Refine 已将 confirmed_plan 解析为结构化格式.
        # Decompose 直接消费这些结构化字段来分配子 task.
        if query.context and query.context.get("priority_focus"):
            # New path: consume Refine's structured HITL output
            # 新路径: 消费 Refine 的结构化 HITL 输出
            priority_focus = query.context.get("priority_focus", [])
            secondary_focus = query.context.get("secondary_focus", [])
            skip_areas = query.context.get("skip_areas", [])
            user_intent = query.context.get("user_intent", {})
            confirmed_plan = query.context.get("confirmed_plan", "")

            # Build structured brief section from Refine output
            # 用 Refine 的输出构建结构化的 brief 段
            brief_parts = []
            if confirmed_plan:
                brief_parts.append(f"Research Direction:\n{confirmed_plan}")

            brief_parts.append("\n## Structured Focus Areas (from Refine)")
            if priority_focus:
                brief_parts.append(f"priority_focus: {', '.join(priority_focus)}")
            if secondary_focus:
                brief_parts.append(f"secondary_focus: {', '.join(secondary_focus)}")
            if skip_areas:
                brief_parts.append(f"skip: {', '.join(skip_areas)}")

            if user_intent:
                intent_parts = []
                if user_intent.get("purpose"):
                    intent_parts.append(f"purpose={user_intent['purpose']}")
                if user_intent.get("depth"):
                    intent_parts.append(f"depth={user_intent['depth']}")
                if intent_parts:
                    brief_parts.append(f"user_intent: {', '.join(intent_parts)}")

            brief_section = "\n".join(brief_parts)

            messages.append({
                "role": "user",
                "content": (
                    f"USER REVIEW BRIEF:\n{brief_section}\n\n"
                    "Decompose following this brief. "
                    "Prioritize subtasks toward priority_focus areas."
                )
            })
        elif query.context and query.context.get("confirmed_plan"):
            # Legacy fallback: confirmed_plan exists but Refine hasn't structured it yet
            # This handles edge cases during migration or when Refine fails to parse
            # Legacy 回退: 存在 confirmed_plan 但 Refine 尚未结构化
            # 用于迁移期间的边界情况, 或 Refine 解析失败时
            confirmed_plan = query.context["confirmed_plan"]

            brief_section = f"Research Direction:\n{confirmed_plan}"
            # Fallback: extract user messages from raw conversation
            # 回退: 从原始对话中提取 user 消息
            review_conv = query.context.get("review_conversation")
            if review_conv:
                conv_list = review_conv if isinstance(review_conv, list) else []
                if isinstance(review_conv, str):
                    try:
                        import json as _json
                        conv_list = _json.loads(review_conv)
                    except Exception:
                        conv_list = []
                user_messages = [r["message"] for r in conv_list if r.get("role") == "user"]
                if user_messages:
                    brief_section += "\n\nUser clarifications during review:\n" + "\n".join(
                        f"- {msg}" for msg in user_messages
                    )

            messages.append({
                "role": "user",
                "content": (
                    f"USER REVIEW BRIEF:\n{brief_section}\n\n"
                    "Decompose following this brief. "
                    "Prioritize subtasks toward priority_focus areas."
                )
            })

        logger.info(
            f"Decompose: Prepared {len(messages)} messages (history_rehydrated={history_rehydrated})"
        )

        # Resolve decompose model tier from context (Go passes model_tier for research)
        # 从 context 解析 decompose 的 model tier (Go 会为研究 task 传入 model_tier)
        decompose_tier = ModelTier.SMALL
        if isinstance(query.context, dict):
            _tier_map = {"small": ModelTier.SMALL, "medium": ModelTier.MEDIUM, "large": ModelTier.LARGE}
            _ctx_tier = query.context.get("model_tier")
            if isinstance(_ctx_tier, str):
                decompose_tier = _tier_map.get(_ctx_tier.lower().strip(), ModelTier.SMALL)
        logger.debug(f"Decompose: using tier={decompose_tier} (context model_tier={query.context.get('model_tier') if isinstance(query.context, dict) else 'N/A'})")

        try:
            result = await providers.generate_completion(
                messages=messages,
                tier=decompose_tier,
                max_tokens=8192,  # Increased from 4096 to prevent truncation on complex decompositions 注：从 4096 提高以避免复杂分解被截断
                temperature=0.1,
                response_format={"type": "json_object"},
                specific_model=(
                    settings.decomposition_model_id
                    if settings and settings.decomposition_model_id
                    else None
                ),
                cache_source="decompose",
            )

            import json as _json

            raw = result.get("output_text", "")
            logger.debug(f"LLM raw response: {raw[:500]}")

            data = None
            try:
                data = _json.loads(raw)
            except Exception as parse_err:
                logger.warning(f"JSON parse error: {parse_err}, response_length={len(raw)}, starts_with_brace={raw.strip().startswith('{') if raw else False}")
                # Try to find first {...} in response
                # 尝试在 response 中找到第一个 {...}
                import re

                match = re.search(r"\{.*\}", raw, re.DOTALL)
                if match:
                    try:
                        data = _json.loads(match.group())
                    except Exception:
                        pass

            if not data:
                # Log only metadata to avoid PII exposure
                # 仅记录元数据, 避免泄漏 PII
                logger.error(f"Decomposition failed: LLM did not return valid JSON. response_length={len(raw)}, response_type={'empty' if not raw else 'text' if not raw.strip().startswith('{') else 'malformed_json'}")
                raise ValueError("LLM did not return valid JSON")

            # Extract fields with defaults
            # 提取字段并填默认值
            mode = data.get("mode", "standard")
            score = float(data.get("complexity_score", 0.5))
            subtasks_raw = data.get("subtasks", [])
            # Parse subtasks
            # 解析 subtasks
            subtasks = []
            total_tokens = 0

            # Validation: Check if subtasks is null or empty but complexity suggests it should have tasks
            # 校验: subtasks 为空但 complexity 表明应当有任务
            if (not subtasks_raw or subtasks_raw is None) and score >= 0.3:
                logger.warning(
                    f"Invalid decomposition: complexity={score} but no subtasks. Creating fallback subtask."
                )
                # Create a generic subtask without pattern matching - let LLM decide tools
                # 创建一个通用 subtask, 不做模式匹配 —— 由 LLM 决定 tool
                subtasks_raw = [
                    {
                        "id": "task-1",
                        "description": query.query[:200],
                        "dependencies": [],
                        "estimated_tokens": 500,
                        "suggested_tools": [],
                        "tool_parameters": {},
                    }
                ]

            for st in subtasks_raw:
                if not isinstance(st, dict):
                    continue

                # Extract tool information if present
                # 若存在则提取 tool 信息
                suggested_tools = st.get("suggested_tools", [])
                tool_params = st.get("tool_parameters", {})
                deps = st.get("dependencies", []) or []

                # Log tool analysis by LLM
                # 记录 LLM 的 tool 分析
                if suggested_tools:
                    logger.info(
                        f"LLM tool analysis: suggested_tools={suggested_tools}, tool_parameters={tool_params}"
                    )
                    # For dependent subtasks, clear tool_parameters to avoid placeholders
                    # 对有依赖的 subtask 清空 tool_parameters, 避免留下占位符
                    if isinstance(deps, list) and len(deps) > 0:
                        tool_params = {}
                    else:
                        # Add the tool name to parameters if not present and tools are suggested
                        # 若参数中缺少 tool 名且已建议 tools, 则补上
                        if (
                            suggested_tools
                            and "tool" not in tool_params
                            and len(suggested_tools) > 0
                        ):
                            tool_params["tool"] = suggested_tools[0]

                # Determine structured task type when available or infer for synthesis-like tasks
                # 确定结构化 task 类型 (若可得), 或为综合类任务推断类型
                task_type = str(st.get("task_type") or "")
                if not task_type:
                    desc_lower = str(st.get("description", "")).strip().lower()
                    if (
                        "synthesize" in desc_lower
                        or "synthesis" in desc_lower
                        or "summarize" in desc_lower
                        or "summary" in desc_lower
                        or "combine" in desc_lower
                        or "aggregate" in desc_lower
                    ):
                        task_type = "synthesis"

                # Keep tool_params as-is without template resolution
                # tool_params 原样保留, 不做模板解析

                # Deep Research 2.0: Parse task contract fields
                # Deep Research 2.0: 解析 task contract 字段
                parsed: dict[str, Any] = {}
                for field, spec in (
                    ("output_format", OutputFormatSpec),
                    ("source_guidance", SourceGuidanceSpec),
                    ("search_budget", SearchBudgetSpec),
                    ("boundaries", BoundariesSpec),
                ):
                    raw_field = st.get(field)
                    if raw_field and isinstance(raw_field, dict):
                        try:
                            parsed[field] = spec(**raw_field)
                        except Exception as e:
                            logger.warning(f"Failed to parse {field}: {e}")

                subtask = Subtask(
                    id=st.get("id", f"task-{len(subtasks) + 1}"),
                    description=st.get("description", ""),
                    dependencies=st.get("dependencies", []),
                    estimated_tokens=st.get("estimated_tokens", 300),
                    task_type=task_type,
                    parent_area=str(st.get("parent_area", "")) if st.get("parent_area") is not None else "",
                    suggested_tools=suggested_tools,
                    tool_parameters=tool_params,
                    output_format=parsed.get("output_format"),
                    source_guidance=parsed.get("source_guidance"),
                    search_budget=parsed.get("search_budget"),
                    boundaries=parsed.get("boundaries"),
                    produces=st.get("produces", []),
                    consumes=st.get("consumes", []),
                )
                subtasks.append(subtask)
                total_tokens += subtask.estimated_tokens

                # Log task contract fields for debugging
                # 记录 task contract 字段以便调试
                if any(parsed.values()):
                    logger.info(
                        f"Deep Research 2.0 task contract for {subtask.id}: "
                        f"output_format={parsed.get('output_format')}, "
                        f"source_guidance={parsed.get('source_guidance')}, "
                        f"search_budget={parsed.get('search_budget')}, "
                        f"boundaries={parsed.get('boundaries')}"
                    )


            # Extract extended fields
            # 提取扩展字段
            # ══════════════════════════════════════════════════════════════════
            # [CH10][★核心] 四个扩展字段（execution_strategy / agent_types / concurrency_limit / token_estimates）各只有一句 data.get 兜底，没有任何取值校验：模型给什么就是什么，类型不对则在更外层整体 503。
            #   1. 字段变形：LLM 的 JSON 文本 -> data(dict) -> 四个局部变量 -> DecompositionResponse 字段 -> Go 的同名结构体。全程没有枚举校验，execution_strategy 写成 parallel_v2 也能进下一步。
            #   2. token_estimates 这一路走完就断了：Python 透传、Go 有字段，但全仓没有任何消费者；预算实际是按子任务数均分剩余额度算出来的，与这里的估算无关。
            #   3. 为什么这样切：规划输出被当成「建议」而非「合约」，校验成本被推到了消费侧（dag.go 的 if 判断），错误因此发现得晚、位置远。
            #   4. 生产写法：用 response_format 的 JSON Schema 把 execution_strategy 限成三个枚举值，非法值在生成侧就不可能出现。
            # ══════════════════════════════════════════════════════════════════
            exec_strategy = data.get("execution_strategy", "sequential")
            agent_types = data.get("agent_types", [])
            concurrency_limit = data.get("concurrency_limit", 1)
            token_estimates = data.get("token_estimates", {})

            # ================================================================
            # Option 3: Post-parse backfill for missing Task Contract fields
            # 方案 3: 解析后回填缺失的 Task Contract 字段
            # ================================================================
            # Ensure research workflows have complete contract fields even if LLM omits them
            # 确保研究 workflow 即使 LLM 遗漏也拥有完整的 contract 字段
            is_research_workflow = (
                query.context
                and isinstance(query.context, dict)
                and (
                    query.context.get("force_research") is True
                    or query.context.get("workflow_type") == "research"
                    or query.context.get("role") == "deep_research_agent"
                )
            )

            if is_research_workflow and subtasks:
                logger.info(
                    f"Post-parse backfill: Detected research workflow, checking {len(subtasks)} subtasks for missing contract fields"
                )
                backfilled_count = 0

                for subtask in subtasks:
                    # Backfill output_format if missing
                    # 缺失时回填 output_format
                    if not subtask.output_format:
                        subtask.output_format = OutputFormatSpec(
                            type="narrative", required_fields=[], optional_fields=[]
                        )
                        logger.info(
                            f"Backfilled output_format for subtask {subtask.id} with default narrative"
                        )
                        backfilled_count += 1

                    # Backfill search_budget if missing
                    # 缺失时回填 search_budget
                    if not subtask.search_budget:
                        subtask.search_budget = SearchBudgetSpec(
                            max_queries=10, max_fetches=20
                        )
                        logger.info(
                            f"Backfilled search_budget for subtask {subtask.id} with default limits"
                        )
                        backfilled_count += 1

                if backfilled_count > 0:
                    logger.info(
                        f"Post-parse backfill completed: {backfilled_count} fields backfilled across {len(subtasks)} subtasks"
                    )

            # P2P post-processing: derive produces/consumes from dependencies
            # P2P 后处理: 由依赖关系推导 produces/consumes
            p2p_enabled = isinstance(query.context, dict) and query.context.get("p2p_enabled")
            if p2p_enabled and subtasks:
                has_any_deps = any(st.dependencies for st in subtasks)
                needs_backfill = has_any_deps and not any(st.produces or st.consumes for st in subtasks)
                if needs_backfill:
                    # Build produces: each task with dependents produces "output-{id}"
                    # 构建 produces: 每个有下游依赖的 task 产出 "output-{id}"
                    depended_on = set()
                    for st in subtasks:
                        for dep in st.dependencies:
                            depended_on.add(dep)
                    for st in subtasks:
                        if st.id in depended_on and not st.produces:
                            st.produces = [f"output-{st.id}"]
                        if st.dependencies and not st.consumes:
                            st.consumes = [f"output-{dep}" for dep in st.dependencies]
                    logger.info(f"P2P backfill: derived produces/consumes from dependencies for {len(subtasks)} subtasks")

            # Extract cognitive routing fields from data
            # 从 data 中提取认知路由字段
            cognitive_strategy = data.get("cognitive_strategy", "decompose")
            confidence = data.get("confidence", 0.8)
            fallback_strategy = data.get("fallback_strategy", "decompose")

            usage = result.get("usage") or {}
            in_tok = int(usage.get("input_tokens") or 0)
            out_tok = int(usage.get("output_tokens") or 0)
            tot_tok = int(usage.get("total_tokens") or (in_tok + out_tok))
            cost_usd = float(usage.get("cost_usd") or 0.0)
            cache_read = int(usage.get("cache_read_tokens") or 0)
            cache_create = int(usage.get("cache_creation_tokens") or 0)
            model_used = str(result.get("model") or "")
            provider = str(result.get("provider") or "unknown")

            # ══════════════════════════════════════════════════════════════════
            # [CH10][→下一站] 计划以 HTTP 响应体的形式回到 Go，字段靠 JSON tag 对齐，没有 schema 版本号。
            #   1. 下一站：go/orchestrator/internal/workflows/orchestrator_router.go :: OrchestratorWorkflow | 跨边界字段变化：DecompositionResponse{complexity_score, subtasks[], execution_strategy, concurrency_limit, cognitive_strategy} -> activities.DecompositionResult（同名字段直译，subtask 的 suggested_tools/tool_parameters/dependencies 一并带回）。
            #   2. 注意：Python 新增字段时 Go 侧不会报错，只是被静默丢弃——这正是 token_estimates 现在无人读却始终在传的原因。
            # ══════════════════════════════════════════════════════════════════
            return DecompositionResponse(
                mode=mode,
                complexity_score=score,
                subtasks=subtasks,
                total_estimated_tokens=total_tokens,
                execution_strategy=exec_strategy,
                agent_types=agent_types,
                concurrency_limit=concurrency_limit,
                token_estimates=token_estimates,
                cognitive_strategy=cognitive_strategy,
                confidence=confidence,
                fallback_strategy=fallback_strategy,
                input_tokens=in_tok,
                output_tokens=out_tok,
                total_tokens=tot_tok,
                cost_usd=cost_usd,
                cache_read_tokens=cache_read,
                cache_creation_tokens=cache_create,
                model_used=model_used,
                provider=provider,
            )

        except Exception as e:
            # ══════════════════════════════════════════════════════════════════
            # [CH10][!坑点] 只要解析不出 JSON，这个端点就返回 503，把「模型没按格式答」报成了「服务不可用」。
            #   1. 触发条件：模型返回带 markdown 围栏的 JSON、被 8192 max_tokens 截断、或某个字段类型不对（例如 concurrency_limit 给了 null，Pydantic 直接抛异常）。
            #   2. 静默后果：503 被 Go 当成基础设施故障，重试三次后由 router 造一个复杂度 0.1 的计划继续跑；监控上表现为 LLM Service 5xx 抖动，真实原因却是提示词或模型能力，排查方向一开始就偏了。
            #   3. 正常做法：解析失败与依赖不可用要分开报（业务错误码 vs 503），并给解析失败一次带错误信息的修复重试，而不是直接放弃。
            #   4. 落地建议：把「计划解析失败率」单独打点，别混进 HTTP 5xx 错误率。
            # ══════════════════════════════════════════════════════════════════
            logger.error(f"LLM decomposition failed: {e}")
            # Return error instead of using heuristics
            # 返回错误, 而不是改用启发式
            raise HTTPException(
                status_code=503,
                detail=f"LLM service unavailable for decomposition: {str(e)}",
            )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error decomposing task: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/agent/models")
async def list_models(request: Request):
    """List available models and their tiers.

    列出可用模型及其 tier.
    """
    return {
        "models": {
            "small": ["mock-model-v1", "gpt-5-nano-2025-08-07"],
            "medium": ["gpt-5-2025-08-07"],
            "large": ["gpt-5-pro-2025-10-06"],
        },
        "default_tier": "small",
        "mock_enabled": True,
    }


@router.get("/roles")
async def list_roles() -> JSONResponse:
    """Expose role presets for cross-service sync (roles_v1).

    暴露 role preset 供跨服务同步 (roles_v1).
    """
    try:
        from ..roles.presets import _PRESETS as PRESETS

        # Return safe subset: system_prompt, allowed_tools, caps
        # 仅返回安全子集: system_prompt, allowed_tools, caps
        out = {}
        for name, cfg in PRESETS.items():
            out[name] = {
                "system_prompt": cfg.get("system_prompt", ""),
                "allowed_tools": list(cfg.get("allowed_tools", [])),
                "caps": cfg.get("caps", {}),
            }
        return JSONResponse(content=out)
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})
