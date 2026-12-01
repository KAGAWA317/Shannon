# ══════════════════════════════════════════════════════════════════
# [CH07][导读] 这是 /context/compress 的全部实现，90 行：一个请求模型、一次模型调用、一条兜底路径。它不认识 workflow，只认识消息与目标 token 数。
#  1. 角色：接收 Go 传来的历史与目标大小，返回一段摘要；没有可用 provider 时退化成「拼接后截断一千字符」。
#  2. 必看：16 行的目标token 上下界、53 行的「只取最后 20 条」、66 行的最小档模型调用。
#  3. 可跳过：响应里的节省 token 与用量字段，它们是估算值，Go 侧不读。
#  4. 上下游：上游是 context_compress.go；下游是 provider 的生成接口。
# ══════════════════════════════════════════════════════════════════
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

router = APIRouter()


class Message(BaseModel):
    role: str
    content: str


class CompressRequest(BaseModel):
    messages: list[Message]
    # ══════════════════════════════════════════════════════════════════
    # [CH07][!坑点] 目标大小被限制在 64 到 2000，而 Go 侧传的是「窗口乘 0.375」——最小的档位也有 3000，请求在进入函数之前就被 422 拒掉。
    #    1. 算术：small 八千乘 0.375 是 3000，medium 三万二乘 0.375 是 12000，large 是 48000，xlarge 是 75000；没有一档落在 2000 以内。
    #    2. 静默后果：FastAPI 在路由层就返回 422，函数体一行都没执行；Go 侧收到状态码，写进错误字段，返回空 error，workflow 静默跳过——整条压缩链从未真正生成过摘要。
    #    3. 语义混乱：这个字段在 Python 里被当成生成上限（max_tokens），在 Go 里被当成「压缩后的目标大小」，两边对同一个名字的理解不同，才出现量级错配。
    #    4. 规避：拆成两个字段（输出上限与目标大小），并让 Go 传一个不超过模型输出上限的值；或者在 Python 侧夹紧而不是 422。
    # ══════════════════════════════════════════════════════════════════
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
    # ══════════════════════════════════════════════════════════════════
    # [CH07][★核心] 摘要只看最后 20 条消息，更早的历史连模型都看不到——所谓「压缩全部历史」，实际是「总结最近 20 条」。
    #  1. 机制：取消息数组的尾部 20 条，拼成「角色: 内容」的一次性 prompt；前面几百条完全不参与。
    #  2. 后果：一个两百条消息的会话，摘要只覆盖最后二十条；被压掉的那一百八十条从此既不在历史里（如果上层替换了），也不在摘要里。
    #  3. 提示词：系统指令只有一句「压缩成简洁的事实摘要，保留决策、实体、意图、未决项」，没有任何关于工具输出、错误、文件路径的取舍规则，全交给模型自由发挥。
    #  4. 对照：Anthropic 的压缩会把完整历史分段总结，并保留最近一段原始消息；这里只做了一次尾部采样。
    # ══════════════════════════════════════════════════════════════════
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
