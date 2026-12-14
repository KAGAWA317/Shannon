# [SG2:py6.context.compress] /context/compress 的全部实现就在这一个函数里：一个请求模型、一次 SMALL 档调用、一条没有 provider 时的回退；它不认识 workflow，只认 messages 与 target_tokens，按「压缩整段会话」来读会误判它保留了历史。
# 三个硬边界：target_tokens 夹在 64-2000、缺省 400（:30）；摘要只取尾部 20 条（:74）；模型固定 ModelTier.SMALL、max_tokens 直接用 target_tokens（:92-93）。
# 回退是拼接最后 10 条再截到 1000 字符（:49-54）；messages 为空直接 400（:43-44），provider 抛任何异常一律折成 500（:110-111），中间没有重试。
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

router = APIRouter()


class Message(BaseModel):
    role: str
    content: str


class CompressRequest(BaseModel):
    messages: list[Message]
    # [SG2:py6.context.target-mismatch] target_tokens 被 pydantic 夹在 64-2000，Go 侧塞进来的却是「窗口×0.375」：四档分别算出 3000、12000、48000、75000，请求在进函数体之前就被 422 拒掉。
    # 算术来源：GetModelWindowSize 按档返回 8000/32000/128000/200000（compression_utils.go:53-64），乘 0.375 再取整；没有一档落在 2000 以内，所以这条压缩链一次摘要都没真正生成过。
    # 静默后果：函数体一行不执行，Go 侧只把状态码记进错误字段、返回的 error 仍为空，workflow 当「压缩没产出」跳过；同一字段在 Python 是生成上限 max_tokens，在 Go 是压缩后的目标大小。
    target_tokens: int | None = Field(default=400, ge=64, le=2000)


class CompressResponse(BaseModel):
    summary: str
    tokens_saved: int = 0
    model_used: str = "unknown"
    usage: dict[str, Any] = Field(default_factory=dict)


@router.post("/context/compress", response_model=CompressResponse)
async def compress_context(request: Request, body: CompressRequest) -> CompressResponse:
    providers = getattr(request.app.state, "providers", None)
    if not body.messages:
        raise HTTPException(status_code=400, detail="messages required")

    # If no providers, fallback to heuristic: join and truncate
    # 没有 providers 时退化为启发式：拼接后截断
    if not providers or not providers.is_configured():
        joined = "\n".join([m.content for m in body.messages[-10:]])
        # Very simple heuristic compression
        # 极简的启发式压缩
        summary = joined[: min(len(joined), 1000)]
        if len(joined) > 1000:
            summary += "..."
        return CompressResponse(
            summary=summary, tokens_saved=max(0, len(joined) - len(summary))
        )

    # Build prompt for compact summary
    # 构造用于生成精简摘要的 prompt
    sys = (
        "You compress long conversations into a concise, factual summary. "
        "Capture key decisions, entities, intents, and unresolved items."
    )
    # Use only the last N messages for cost, but summarize older context implicitly
    # 为控制成本只取最后 N 条消息，更早的 context 靠摘要隐含覆盖
    # [SG2:py6.context.tail20] 摘要只取 messages[-20:]（:74），更早的历史连模型都看不到；把它当「压缩全部历史」读，会以为被截掉的对话以某种形式进了摘要，其实既不进摘要也不留原文。
    # prompt 就是这 20 条拼成的「role: content」单串（:75）；系统指令只有一句「保留决策、实体、意图、未决项」（:61-64），没有工具输出、错误、文件路径的取舍规则，全交给模型自由发挥。
    # 回给 Go 的 tokens_saved 是编的：est_original = max(total_tokens*2, 1000)、saved = est_original - total_tokens（:102-103）；摘要为空也照样 200 返回，Go 侧只解码 summary，这两个数没人看。
    recent = body.messages[-20:]
    user = "\n".join([f"{m.role}: {m.content}" for m in recent])

    try:
        from ..providers.base import ModelTier

        wf_id = (
            request.headers.get("X-Parent-Workflow-ID")
            or request.headers.get("X-Workflow-ID")
            or request.headers.get("x-workflow-id")
        )
        ag_id = request.headers.get("X-Agent-ID") or request.headers.get("x-agent-id")

        result = await providers.generate_completion(
            messages=[
                {"role": "system", "content": sys},
                {"role": "user", "content": user},
            ],
            tier=ModelTier.SMALL,
            max_tokens=int(body.target_tokens or 400),
            temperature=0.2,
            workflow_id=wf_id,
            agent_id=ag_id,
            cache_source="context_summary",
        )
        completion = (result.get("output_text") or "").strip()
        usage = result.get("usage", {})
        tokens = usage.get("total_tokens", 0)
        est_original = max(tokens * 2, 1000)  # loose heuristic 注：粗略估算
        saved = max(0, est_original - tokens)
        return CompressResponse(
            summary=completion or "",
            tokens_saved=saved,
            model_used=result.get("model", "unknown"),
            usage=usage,
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
