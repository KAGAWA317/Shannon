"""
Tool text formatters for the /tools/execute API.
用于 /tools/execute API 的 tool 文本格式化器。

Generates LLM-friendly text representations of tool output.
Used by the direct tool execution endpoint (CLI, external clients).
Does NOT affect orchestrated workflows (agent loop has its own formatting).
生成便于 LLM 理解的 tool 输出文本表示。
供直接 tool 执行端点（CLI、外部客户端）使用。
不影响编排 workflow（agent loop 有自己的格式化逻辑）。

Design: A generic fallback handles most tools automatically by stripping
metadata and formatting common output shapes (dicts, lists, scalars).
Per-tool overrides exist only for tools with unusual structures (e.g.
web_search with nested results + relevance filtering).
设计：通用回退逻辑通过剥离 metadata 并格式化常见输出结构（字典、列表、标量）
自动处理大多数 tool。仅对结构特殊的 tool 提供按 tool 覆写（例如
web_search 的嵌套结果与相关性过滤）。
"""

# ══════════════════════════════════════════════════════════════════
# [CH03][导读] 另一套工具结果文本化实现，只服务直连端点，与 agent 循环里那套不是同一份代码。
#  1. 角色：给 /tools/execute 的响应补一个 text 字段，让 CLI 与外部客户端拿到能直接喂给 LLM 的字符串。
#  2. 前置：先读 tools/base.py 的 ToolResult 结构；本文件只消费 output 与 metadata，不碰执行。
#  3. 读完应能回答：同一个工具、同一次执行，为什么网关调用方看到的文本和模型看到的不一样？
#  4. 去向：与 api/agent.py 里的分支格式化对照阅读，两者差异就是本章的坑点之一。
# ══════════════════════════════════════════════════════════════════
import html
import json
import logging
from typing import Any

logger = logging.getLogger(__name__)

# Blocklist: internal metadata keys stripped from output before presenting to LLMs.
# Evolve this set as new tools are added — err on the side of stripping.
# If a key should never reach an LLM (internal routing, debug info, cost fields),
# add it here rather than per-tool.
# 黑名单：呈现给 LLM 前从输出中剥离的内部 metadata 键。
# 新增 tool 时持续演进此集合——宁可多剥离。
# 若某个键绝不应到达 LLM（内部路由、调试信息、成本字段），
# 在此添加，而不是在每个 tool 里处理。
_STRIP_KEYS = frozenset({
    "tool_source", "method", "fetch_method", "status_code", "blocked_reason",
    "provider", "provider_used", "strategy", "attempts", "partial_success",
    "failure_summary", "urls_attempted", "urls_succeeded", "urls_failed",
    "pages_fetched", "truncated", "char_count", "word_count",
    "trade_count", "vwap", "adjusted_close",
    "extracted", "extraction_model", "extraction_tokens", "extraction_cost_usd",
})

# Max total text length
# 文本总长度上限
_MAX_TEXT_LEN = 6000


# ══════════════════════════════════════════════════════════════════
# [CH29][导读] 工具跑完之后模型到底看到什么，由这个文件决定；本章只关心它对文件类结果的加工。
#   1. 角色：把结构化的工具输出压成一段自然语言，按工具名查专用格式化器，查不到就走通用压缩。
#   2. 必看：通用压缩怎么处理字典、哪些键被剥掉、值超长时截在哪。
#   3. 可跳过：搜索与抓取两个专用格式化器，它们处理的是网页结果，与文件无关。
#   4. 上下游：上游是工具返回的结构，下游是下一轮对话里那段文本。
# ══════════════════════════════════════════════════════════════════
def format_tool_text(
    tool_name: str, output: Any, metadata: dict[str, Any] | None = None
) -> str | None:
    """
    Generate an LLM-friendly text representation of tool output.
    生成便于 LLM 理解的 tool 输出文本表示。

    Uses per-tool formatter if registered, otherwise falls back to
    generic formatting. Never raises — returns None on failure.
    若注册了按 tool 格式化器则使用，否则回退到通用格式化。
    从不抛 exception——失败时返回 None。
    """
    # ══════════════════════════════════════════════════════════════════
    # [CH03][★核心] 文本化策略是按工具名查表加通用回退，表里没有的工具自动获得一个合理默认。
    #  1. 责任边界：只做展示层折叠——剥离内部 metadata 键、列表最多 20 条、content 超 3000 字符截断；不改变 ToolResult.output 本体，原始 JSON 仍在响应里。
    #  2. 字段变形：剥离黑名单里的键（provider、attempts、partial_success、truncated 等）在文本里消失，却在结构化 output/metadata 里保留，同一响应里存在两份事实。
    #  3. 设计意图：新工具零成本接入，不写 formatter 也能用；代价是默认格式化对嵌套结构只能压平成键值串。
    #  4. 状态落点：纯函数、无状态、无缓存，任何异常返回 None 由调用方兜底。
    # ══════════════════════════════════════════════════════════════════
    formatter = _FORMATTERS.get(tool_name, _format_generic)
    try:
        result = formatter(output, metadata)
        # ══════════════════════════════════════════════════════════════════
        # [CH03][!坑点] 两套文本化路径给出不同长度、不同字段的结果，取决于你从哪个门进来。
        #  1. 触发条件：同一工具分别经 /tools/execute（本文件，6000 字符上限并剥 metadata）与 agent 工具循环（api/agent.py 的分支格式化，单条不截断，仅受 60000 字符总预算约束）。
        #  2. 静默后果：网关侧调试看到的完整结果其实是截断版，模型看到的是全量（可能几十万字符），两边排障时对不上同一份证据，且都没有 truncated 标记。
        #  3. 协议对比：Anthropic 的 tool_result 由应用原样回填，截断与否必须显式决定并写进 content；OpenAI 同理。这里两处各自截断、都不标注，属于协议之外的私货。
        #  4. 规避：统一成一个 format 入口；截断时在文本尾部追加 [truncated N chars] 并同步 metadata.truncated=true。
        # ══════════════════════════════════════════════════════════════════
        if result and len(result) > _MAX_TEXT_LEN:
            result = result[:_MAX_TEXT_LEN] + "..."
        return result
    except Exception:
        # ══════════════════════════════════════════════════════════════════
        # [CH29][!避坑] 文本化是展示层，它坏掉不应该让一次已经成功的工具调用变成失败。
        #   1. 整个格式化过程包在异常保护里，出任何问题只记一条调试日志并返回空，由调用方决定退回原始输出。
        #   2. 避开的是「工具跑成功了、结果却因为排版代码报错而丢掉」：这类故障只在某个工具返回意料之外的结构时出现，测试很难覆盖。
        #   3. 代价是格式化静默失效时没有告警，只能从「模型看到的是原始结构」这个现象反推。
        # ══════════════════════════════════════════════════════════════════
        logger.debug("text_formatter failed for %s, falling back", tool_name, exc_info=True)
        return None


# ---------------------------------------------------------------------------
# Generic fallback — handles any tool without specific registration
# 通用回退——处理任何未单独注册的 tool
# ---------------------------------------------------------------------------


def _format_generic(output: Any, metadata: dict[str, Any] | None) -> str | None:
    """Format any tool output by stripping metadata keys and presenting content.
    格式化任意 tool 输出：剥离 metadata 键并呈现内容。"""
    if output is None:
        return None

    # Scalar — just stringify
    # 标量——直接转为字符串
    if isinstance(output, (str, int, float, bool)):
        return str(output)

    # List of items — format each
    # 条目列表——逐项格式化
    if isinstance(output, list):
        if not output:
            return "No results."
        parts: list[str] = []
        for i, item in enumerate(output[:20], 1):
            if isinstance(item, dict):
                parts.append(f"{i}. {_format_dict_compact(item)}")
            else:
                parts.append(f"{i}. {str(item)}")
        return "\n".join(parts)

    # Dict — the most common case
    # 字典——最常见的情况
    if isinstance(output, dict):
        return _format_dict_smart(output)

    return str(output)


def _format_items(items: list[Any], empty: str) -> str:
    """Format a list of items as numbered lines (max 20 items).
    把条目列表格式化为带序号的文本（最多 20 条）。"""
    if not items:
        return empty
    return "\n".join(
        f"{i}. {_format_dict_compact(item) if isinstance(item, dict) else item}"
        for i, item in enumerate(items[:20], 1)
    )


def _format_dict_smart(d: dict[str, Any]) -> str:
    """Intelligently format a dict based on its shape.
    根据字典结构智能格式化。"""
    # If it has a 'content' key, it's likely a fetched page / document
    # 若含 'content' 键，很可能是抓取的页面/文档
    if "content" in d and isinstance(d["content"], str):
        parts: list[str] = []
        if d.get("title"):
            parts.append(f"Title: {d['title']}")
        if d.get("url"):
            parts.append(f"URL: {d['url']}")
        content = d["content"]
        if len(content) > 3000:
            content = content[:3000] + "..."
        if parts:
            parts.append("")
        parts.append(content)
        return "\n".join(parts)

    # If it has a 'data' key with a list, format as entries
    # 若含列表类型的 'data' 键，按条目格式化
    if "data" in d and isinstance(d["data"], list):
        return _format_items(d["data"], "No data.")

    # If it has a 'results' key with a list, format as entries
    # 若含列表类型的 'results' 键，按条目格式化
    if "results" in d and isinstance(d["results"], list):
        return _format_items(d["results"], "No results.")

    # Default: strip metadata keys and compact-print remaining
    # 默认：剥离 metadata 键后紧凑打印剩余内容
    return _format_dict_compact(d)


def _format_dict_compact(d: dict[str, Any]) -> str:
    """Format a dict by stripping metadata keys and presenting key: value pairs.
    格式化字典：剥离 metadata 键并呈现 key: value 对。"""
    # ══════════════════════════════════════════════════════════════════
    # [CH29][★核心] 有一批键在文本里被抹掉，但在结构化输出里还在——同一次调用因此存在两份不同的事实。
    #   1. 抹掉的是提供方、尝试次数、是否部分成功、是否被截断这类内部字段，留下的只有内容本身。
    #   2. 收益是模型看到的是干净结果，不会被内部字段带偏；调试与统计仍然能从结构化那一份拿到全量。
    #   3. 代价是两边对不上：排障时看到的文本是被裁剪过的版本，而真正解释「为什么少了一半」的那个字段恰好被抹掉了。
    #   4. 所以判断一条结果可不可信要看结构化那份，不能看喂给模型的那份。
    # ══════════════════════════════════════════════════════════════════
    clean = {k: v for k, v in d.items() if k not in _STRIP_KEYS and v is not None}
    if not clean:
        return "{}"
    # If only one key, just show the value
    # 只有一个键时，直接显示值
    if len(clean) == 1:
        val = next(iter(clean.values()))
        return str(val) if not isinstance(val, dict) else json.dumps(val, ensure_ascii=False)
    # Format as key: value lines, truncating long values
    # 按 key: value 行格式化，截断过长的值
    lines: list[str] = []
    for k, v in clean.items():
        # ══════════════════════════════════════════════════════════════════
        # [CH29][★核心] 编辑成功的回执是一段确认片段，而这段片段在文本化时会按值截断。
        #   1. 字典输出按「键比上值」逐行展开，每个字符串值超过五百字符就砍掉尾部接省略号，嵌套结构先转成一行再同样砍。
        #   2. 收益是回执不会因为改了一大段代码就把上下文撑爆，模型拿到的是「改成功了，附近长这样」。
        #   3. 代价是模型据此复核的片段可能不完整：替换文本很长时，它看到的确认是被截过的，无法凭这段判断整段是否落对。
        #   4. 真正的完整性只能靠再读一次文件来确认，而这一步没有任何地方强制。
        # ══════════════════════════════════════════════════════════════════
        if isinstance(v, str) and len(v) > 500:
            v = v[:500] + "..."
        elif isinstance(v, (dict, list)):
            s = json.dumps(v, ensure_ascii=False)
            if len(s) > 500:
                s = s[:500] + "..."
            v = s
        lines.append(f"{k}: {v}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Per-tool overrides — only for tools with non-obvious output structures
# 按 tool 覆写——仅用于输出结构不直观的 tool
# ---------------------------------------------------------------------------


def _format_web_search(output: Any, metadata: dict[str, Any] | None) -> str | None:
    """Format web_search output — needs custom handling for nested results + html unescape.
    格式化 web_search 输出——需自定义处理嵌套结果与 HTML 反转义。"""
    if not isinstance(output, dict):
        if isinstance(output, list):
            results = output  # fallback scrape path returns bare list 注：fallback 抓取路径返回裸 list
            # 回退抓取路径返回裸列表
        else:
            return None
    else:
        results = output.get("results")
        if not isinstance(results, list):
            return None

    if not results:
        return "No search results found."

    query = output.get("query", "") if isinstance(output, dict) else ""
    lines: list[str] = []
    if query:
        lines.append(f"Search results for: {query}\n")

    for i, item in enumerate(results[:7], 1):
        if not isinstance(item, dict):
            continue
        title = html.unescape(item.get("title", ""))
        url = item.get("url", "")
        snippet = item.get("snippet", "")
        date = item.get("published_date", "")

        raw = item.get("markdown") if isinstance(item.get("markdown"), str) else None
        if not raw:
            raw = item.get("content", "")
        content = html.unescape(raw) if raw else html.unescape(snippet)
        if len(content) > 1500:
            content = content[:1500] + "..."

        entry = f"{i}. {title}"
        if date:
            entry += f" ({date[:10]})"
        entry += f"\n   {url}"
        if content:
            entry += f"\n   {content}"
        lines.append(entry)

    return "\n\n".join(lines)


def _format_web_fetch(output: Any, metadata: dict[str, Any] | None) -> str | None:
    """Format web_fetch — batch scaling + explicit single-URL handling.
    格式化 web_fetch——批量缩放与显式单 URL 处理。

    Content cleaning is firecrawl's job (onlyMainContent + excludeTags).
    This formatter focuses on truncation budget and batch scaling only.
    内容清洗由 firecrawl 负责（onlyMainContent + excludeTags）。
    此格式化器只关注截断 budget 与批量缩放。
    """
    if not isinstance(output, dict):
        return None

    # Multi-URL response has 'pages' key (batch fetch)
    # 多 URL response 含 'pages' 键（批量抓取）
    if "pages" in output and isinstance(output["pages"], list):
        pages = output["pages"]
        num_pages = sum(1 for p in pages if isinstance(p, dict) and p.get("success", False))
        # Scale per-page cap: more pages = less per page to stay within total budget
        # 缩放单页上限：页面越多，单页越少，以控制在总 budget 内
        per_page_cap = min(3000, _MAX_TEXT_LEN // max(num_pages, 1) - 200)

        parts: list[str] = []
        for item in pages:
            if not isinstance(item, dict):
                continue
            if not item.get("success", False):
                parts.append(f"[Failed] {item.get('url', '?')}: {item.get('error', 'unknown')}")
                continue
            title = item.get("title", "")
            url = item.get("url", "")
            # Prefer snippet for batch (already clean, 500 chars) when cap is tight
            # 上限紧张时批量优先使用 snippet（已清洗，500 字符）
            if per_page_cap <= 1500 and item.get("snippet"):
                content = item["snippet"]
            else:
                content = item.get("content", "")
                if len(content) > per_page_cap:
                    content = content[:per_page_cap] + "..."
            entry = f"Title: {title}\nURL: {url}\n\n{content}" if title else f"URL: {url}\n\n{content}"
            parts.append(entry)
        return "\n\n---\n\n".join(parts) if parts else None

    # Single-URL: delegate to generic dict handler (has content/title/url)
    # 单 URL：交给通用字典处理器（含 content/title/url）
    return _format_generic(output, metadata)


# ---------------------------------------------------------------------------
# Registry — per-tool overrides only; all other tools use _format_generic
# 注册表——仅按 tool 覆写；其他 tool 均使用 _format_generic
# ---------------------------------------------------------------------------

_FORMATTERS: dict[str, Any] = {
    "web_search": _format_web_search,
    "web_fetch": _format_web_fetch,
    "web_crawl": _format_web_fetch,
    "web_subpage_fetch": _format_web_fetch,
}
