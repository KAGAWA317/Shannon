import logging

from fastapi import APIRouter, Request
from pydantic import BaseModel, Field

from ..providers.base import ModelTier
from ._json import extract_json_block as _extract_json_block

router = APIRouter()
logger = logging.getLogger(__name__)


class MemoryExtractRequest(BaseModel):
    query: str = Field(..., description="Original user query")
    result: str = Field(..., description="Task result text to extract from")


class MemoryExtractResponse(BaseModel):
    worth_remembering: bool = Field(default=False)
    title: str = Field(default="")
    summary: str = Field(default="")
    content: str = Field(default="")
    suggested_path: str = Field(default="")
    tags: list[str] = Field(default_factory=list)
    triples: list[dict[str, str]] = Field(default_factory=list)


# ══════════════════════════════════════════════════════════════════
# [CH08][导读] 整个「该不该记」的产品决策，就是这 33 行英文 prompt；代码只负责把它发给一个小模型并解析 JSON。
#  1. 角色：/memory/extract 端点，入参 query + result，出参七个字段（worth_remembering/title/summary/content/suggested_path/tags/triples）。
#  2. 必看：system prompt 的两张清单（该记 / 不该记）、generate_completion 的四个硬参数（tier=SMALL、1500 tokens、temperature=0、json_object）、三处 worth_remembering=False 的降级。
#  3. 可跳过：MemoryExtractRequest/Response 两个 pydantic 类——字段与 Go 侧 memory_extract.go:160-168 的解码结构一一对应，没有额外逻辑。
#  4. 上下游：上游 Go 的 ExtractMemoryActivity（memory_extract.go:148）→ 本文件 → 下游 providers.generate_completion（真正的模型调用）。
# ══════════════════════════════════════════════════════════════════
_SYSTEM_PROMPT = """You are a memory extraction specialist. Given a user query and its result, decide whether the result contains knowledge worth persisting to the user's long-term memory.

## When to remember:
# ══════════════════════════════════════════════════════════════════
# [CH08][★核心] 「值不值得记」的判据是五条正向清单加四条负向清单，全部用自然语言写给模型看；代码里没有任何规则引擎兜底。
#  1. 正向：跨会话复现的偏好与决定、可复用的事实知识（实体关系/命名/职责/约束）、会重复出现的架构与配置默认值、具名实体关系、稳定的领域常识。
#  2. 负向：一次性调研、瞬态事实（股价/构建号/时间戳/调试日志/临时 ID）、纯确认、过短或空结果——这四条恰好覆盖了 agent 任务产出的大部分内容，所以「默认不记」是设计意图。
#  3. 结构化要求：除了正文还要输出 triples（h/r/t），并要求 lowercase snake_case、可复用、去重；这是给未来的图谱分析留的口子，而 Go 侧把它写进 triples.jsonl 之后没人读。
#  4. 为什么放在 prompt 而不是代码：判据是语义的，写死规则会漏；代价是判断结果不可复现（换模型、换版本、换温度都会变），且没有任何评估集验证它判得准不准。
# ══════════════════════════════════════════════════════════════════
- User preferences and explicit decisions that recur across sessions
- Reusable factual knowledge (entity relationships, naming, responsibilities, constraints)
- Technical patterns, architecture choices, and configuration defaults that are likely to repeat
- Named entity relationships (people/teams/tools/services/domains and how they connect)
- General domain facts that are broadly reusable and stable over time

## When NOT to remember:
- One-off research findings or ad-hoc experiments
- Transient facts (stock prices, build numbers, timestamps, debug logs, temporary IDs)
- Pure confirmations/acknowledgments without reusable implications
- Very short or empty results

## Extraction target:
Always extract stable facts as a list of triples in the `triples` field.
Each triple is `{"h": "...", "r": "...", "t": "..."}` and should be:
- concise, normalized, and lowercase snake_case where practical
- specific, high-signal, and reusable
- non-duplicate if the same fact appears multiple times

## Response format (JSON only):
{
  "worth_remembering": true/false,
  "title": "Short descriptive title (3-8 words)",
  "summary": "2-3 bullet points (markdown `- ` prefix) capturing the key facts, so an agent can decide whether to read the full file without opening it. Each bullet should be a specific, concrete detail — not a vague description. Max 400 chars total.",
  "content": "Markdown content to persist (key facts, bullet points, etc.)",
  "suggested_path": "filename.md (lowercase, hyphens, no directories)",
  "tags": ["tag1", "tag2"],
  "triples": [{"h": "...", "r": "...", "t": "..."}]
}

If worth_remembering is false, other fields can be empty strings."""


@router.post("/extract", response_model=MemoryExtractResponse)
async def extract_memory(request: Request, body: MemoryExtractRequest):
    """Extract memorable knowledge from a task result.

    从 task 结果中提取值得记住的知识。
    """
    workflow_id = request.headers.get("X-Workflow-ID", "")
    agent_id = request.headers.get("X-Agent-ID", "")

    providers = getattr(request.app.state, "providers", None)

    # If no providers configured, can't extract — return not worth remembering
    # 未配置 provider 时无法提取 —— 直接返回 not worth remembering
    if not providers or not providers.is_configured():
        logger.debug("memory.extract: no providers configured", extra={
            "workflow_id": workflow_id, "agent_id": agent_id,
        })
        return MemoryExtractResponse(worth_remembering=False)

    # Truncate inputs to control cost
    # 截断输入以控制成本
    query = body.query[:1000]
    result = body.result[:4000]

    user_content = f"## User Query:\n{query}\n\n## Task Result:\n{result}"

    try:
        llm_result = await providers.generate_completion(
            messages=[
                {"role": "system", "content": _SYSTEM_PROMPT},
                {"role": "user", "content": user_content},
            ],
            tier=ModelTier.SMALL,
            max_tokens=1500,
            temperature=0.0,
            response_format={"type": "json_object"},
            cache_source="memory_extract",
        )

        raw = llm_result.get("output_text", "")
        data = _extract_json_block(raw)
        if not data:
            logger.warning("memory.extract: failed to parse LLM response", extra={
                "workflow_id": workflow_id, "agent_id": agent_id,
            })
            return MemoryExtractResponse(worth_remembering=False)

        worth = bool(data.get("worth_remembering", False))
        logger.info("memory.extract: done", extra={
            "workflow_id": workflow_id, "agent_id": agent_id,
            "worth_remembering": worth,
            "title": str(data.get("title", ""))[:60],
        })

        return MemoryExtractResponse(
            worth_remembering=worth,
            title=str(data.get("title", "")),
            summary=str(data.get("summary", "")),
            content=str(data.get("content", "")),
            suggested_path=str(data.get("suggested_path", "")),
            tags=list(data.get("tags", [])),
            triples=list(data.get("triples", [])),
        )

    # ══════════════════════════════════════════════════════════════════
    # [CH08][!坑点] 三处失败路径全都返回 worth_remembering=False：没有 provider、JSON 解析不出来、模型调用抛异常——调用方看到的和「模型认为不值得记」完全一样。
    #  1. 三处：memory.py:77-81（providers 未配置）、:104-109（_extract_json_block 返回空）、:128-132（except Exception）。都是 HTTP 200 加一个 false。
    #  2. 后果：Go 侧 skip("not_worth_remembering")（memory_extract.go:174-176）与真正的服务故障共用同一个跳过原因；排查「为什么这个用户没有记忆」时，日志里两种原因长得一样。
    #  3. 放大器：temperature=0 加 json_object 已经能显著降低解析失败率，但 mock/自建 provider 不一定支持 response_format，失败会静默走进 :104 分支。
    #  4. 业界对照：Mem0 的抽取端点会把 LLM 调用失败与「无新增事实」分成两种结果返回，调用方据此决定重试；这里把可重试错误折叠成了正常结果。
    # ══════════════════════════════════════════════════════════════════
    except Exception as e:
        logger.warning("memory.extract: provider error: %s", e, extra={
            "workflow_id": workflow_id, "agent_id": agent_id,
        })
        return MemoryExtractResponse(worth_remembering=False)
