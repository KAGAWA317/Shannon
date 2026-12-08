# ══════════════════════════════════════════════════════════════════
# [CH12][导读] 这是原生推理唯一能进门的 HTTP 入口：不到 300 行，不经过编排器、不选工具，把请求体原样翻译成一次 provider 调用。
#   1. 角色：为 OpenAI 兼容客户端提供单次补全，思考配置与推理强度作为可选字段透传，流式与非流式两条路各有一份实现。
#   2. 必看：请求模型的 thinking 与 reasoning_effort 两个字段、非流式透传、流式 done 事件里回传的 content_blocks。
#   3. 可跳过：provider 未配置时的 mock 分支、计时与指标上报、消息清理器的规则细节。
#   4. 上下游：上游网关的 /v1/completions 直通代理（CLI 与 TUI 走这条）→ 本文件 → 下游 provider 管理器与各 provider 实现。
# ══════════════════════════════════════════════════════════════════
import json
import logging
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse
from llm_provider.base import extract_text_from_content, sanitize_completion_messages
from pydantic import BaseModel, Field

from ..metrics import TimedOperation, metrics
from ..providers.base import ModelTier

logger = logging.getLogger(__name__)

router = APIRouter()


# ══════════════════════════════════════════════════════════════════
# [CH31][导读] 请求数据模型就定下了档位的默认值与优先级：这一层给出的两个字段，决定了后面所有选择函数的入参。
#   1. 必看主干：档位字段默认就是最小档、另一个字段可以直接点名具体型号并压过档位，两者都不设时才轮到下游兜底。
#   2. 可直接跳过：消息列表、温度、工具、思考配置等其余字段，它们与选型无关。
#   3. 上游是外部调用方的 JSON，下游是 provider 门面与统一管理器；本文件只做一次字符串到枚举的转换。
#   4. 关键认识：默认值是数据模型给的，不是调用方临时决定，也不是选择函数猜的。
# ══════════════════════════════════════════════════════════════════
class CompletionRequest(BaseModel):
    messages: list[dict[str, Any]]
    model_tier: str | None = Field(
        default="small", description="Model tier: small, medium, large"
    )
    specific_model: str | None = Field(
        default=None, description="Specific model to use"
    )
    temperature: float | None = Field(default=0.7, ge=0.0, le=2.0)
    max_tokens: int | None = Field(default=8192, ge=1, le=32000)
    tools: list[dict] | None = None
    cache_key: str | None = None
    stream: bool | None = Field(default=False, description="Enable SSE streaming")
    thinking: dict[str, Any] | None = Field(default=None, description="Anthropic extended thinking config")
    reasoning_effort: str | None = Field(default=None, description="OpenAI reasoning effort (minimal/low/medium/high)")
    session_id: str | None = Field(default=None, description="Session id; enables cross-turn rolling cache_control marker preservation")
    cache_source: str | None = Field(default=None, description="Call-site origin for prompt-cache TTL routing (e.g. tui, shanclaw, oneshot_cli)")


@router.post("/")
# ══════════════════════════════════════════════════════════════════
# [CH12][★核心] 思考配置与推理强度在这里只做一次搬运：从请求体取出，原样交给 provider 管理器，服务层不解释、不校验、不换算预算。
#   1. 这意味着一份非法的思考配置会被完整地送到 provider，由对方抛 400；本层只在最外层把异常统一包成 500。
#   2. 对比编排路径：同样是这两个字段，走 /agent/query 的那条路上根本不存在，请求模型里没有它们，Go 侧也无从传入。
#   3. 所以「Shannon 支持原生推理」这句话只在直通代理上成立，任何经过 workflow 编排的任务都拿不到它。
#   4. 这也是两条线互不相通的准确含义：不是配置没打开，而是字段在数据模型里就不存在。
# ══════════════════════════════════════════════════════════════════
async def generate_completion(request: Request, body: CompletionRequest):
    """Generate a completion using the LLM service

    使用 LLM 服务生成 completion。
    """
    providers = request.app.state.providers

    # If no providers are configured, return a simple mock response to keep local dev flows working
    # 若未配置任何 provider，则返回简单的 mock response，保证本地开发流程可用
    try:
        # ══════════════════════════════════════════════════════════════════
        # [CH12][跳过] 此处到消息清理之前为本地开发的 mock 分支，阅读时直接跳过——没有配置 provider 时返回一段固定英文和粗略 token 估算。
        #   1. 值得记的只有一处：mock 响应的 usage 用空格分词计数，思考配置在这里被完全忽略，所以本地跑出来的成本数字不能当参考。
        #   2. 结论：它对生产无影响，唯一风险是有人拿本地结果论证「思考没生效」。
        # ══════════════════════════════════════════════════════════════════
        if not providers or not providers.is_configured():
            # Simple deterministic mock based on last user message
            # 基于最后一条用户消息生成简单的确定性 mock
            user_text = ""
            for m in reversed(body.messages or []):
                if m.get("role") == "user":
                    user_text = extract_text_from_content(m.get("content", ""))
                    break
            reply = (
                "(mock) I received your request and would normally ask the configured LLM. "
                "No providers are configured, so this is a placeholder response."
            )
            # Minimal usage estimate
            # 最小化的 usage 估算
            prompt_tokens = max(len(user_text.split()), 1)
            completion_tokens = max(len(reply.split()), 1)
            total_tokens = prompt_tokens + completion_tokens
            result = {
                "provider": "mock",
                "model": "mock-model-v1",
                "output_text": reply,
                "usage": {
                    "input_tokens": prompt_tokens,
                    "output_tokens": completion_tokens,
                    "total_tokens": total_tokens,
                    "cost_usd": 0.0,
                },
                "cache_hit": False,
            }
            return result
    except Exception:
        # If provider check fails unexpectedly, fall through to normal path which will error gracefully
        # 若 provider 检查意外失败，则落回正常路径，由后者优雅报错
        pass

    # Convert tier string to enum
    # 把 tier 字符串转为枚举
    tier = None
    if body.model_tier:
        try:
            # ══════════════════════════════════════════════════════════════════
            # [CH31][★核心] 档位在这行从字符串变成枚举，这是整条链上唯一一次真正做校验的转换。
            #   1. 先转小写再查枚举，所以大小写混写都能过，前后空格不行。
            #   2. 查不到就抛 400 并把原值回给调用方，错误信息里带的是用户写的那个词，不是内部枚举名。
            #   3. 这一层不关心档位对应哪个型号，也不做降级；它只保证进入下游的值一定在枚举里。
            #   4. 位置很关键：校验放在 HTTP 边界，内部调用不经过这里，于是两条路的严格程度不同。
            # ══════════════════════════════════════════════════════════════════
            tier = ModelTier(body.model_tier.lower())
        # ══════════════════════════════════════════════════════════════════
        # [CH31][!防学歪] 同一个非法档位，在这个入口是 400，在 agent 入口是静默降级，两套行为没有共享的归一化函数。
        #   1. 这里是唯一显式拒绝的地方，异常直接变成客户端错误，且把原始值带回给调用方。
        #   2. agent 入口那边维护了一张多一档的映射表，查不到就沿用中档，一路跑下去。
        #   3. 后果是内部组件产出的第四个档位从一个入口进来能跑，从另一个入口进来报错。
        #   4. 标准做法是把解析、校验、归一化收成一个函数，所有入口都调它，未知值统一策略。
        # ══════════════════════════════════════════════════════════════════
        except ValueError:
            raise HTTPException(
                status_code=400, detail=f"Invalid model tier: {body.model_tier}"
            )

    # Defensive sanitization: strip malformed history entries that cause provider 400/500s
    # 防御性清理：剔除会导致 provider 返回 400/500 的畸形历史条目
    original_count = len(body.messages)
    # ══════════════════════════════════════════════════════════════════
    # [CH12][!坑点] 请求体在进入 provider 之前被原地改写，历史里看起来「畸形」的条目会被直接删除，只留一行条数变化的警告。
    #   1. 触发条件：历史里出现工具调用占位串、错误标记、以道歉开头的套话、孤立的工具结果，或者连续两条同角色消息。
    #   2. 静默后果：被删的可能是上一轮真实的工具结果，也可能是携带思考块的 assistant 消息；模型看到的历史比客户端以为的短，回答质量下降而调用方只看到 200。
    #   3. 业界标准：历史是调用方的数据，服务端要么原样转发让 provider 报错，要么返回 400 说明哪条不合法；静默删改会让「我明明发了」变成无法复现的投诉。
    #   4. 生产规避：默认只做警告不改写，或提供一个显式的严格模式开关；确实要删时必须把被删条目的角色与块类型回写进响应头。
    # ══════════════════════════════════════════════════════════════════
    body.messages = sanitize_completion_messages(body.messages)
    if len(body.messages) != original_count:
        logger.warning(
            f"Sanitized completion messages: {original_count} → {len(body.messages)} "
            f"(dropped {original_count - len(body.messages)} malformed entries)"
        )

    # ══════════════════════════════════════════════════════════════════
    # [CH12][!坑点] 分支在这里分成流式与非流式两条路，两条都把思考配置往下传，但没有一条检查最大输出 token 与思考预算的大小关系。
    #   1. 触发条件：请求只带思考配置、不带最大输出 token。本层默认 8192，而上游把自适应思考转成固定预算时用的是 10000。
    #   2. 静默后果：预算大于输出上限的请求会被 provider 直接拒绝，错误信息是参数校验而不是「你的预算超了」，排查时容易去查模型名。
    #   3. 业界标准：Anthropic 明确要求思考预算小于最大输出 token；OpenAI 的推理强度与输出上限由服务端协商，不需要调用方自己对齐。
    #   4. 生产规避：在构造 provider 请求前断言预算小于上限，否则按上限反推一个合法预算并记一条 Warn，别把校验甩给对端。
    # ══════════════════════════════════════════════════════════════════
    if body.stream:
        return StreamingResponse(
            _stream_completion(request, body, providers, tier),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    # ══════════════════════════════════════════════════════════════════
    # [CH31][跳过] 此处到指标上报那几行为计时与用量归集，是纯观测代码。
    #   1. 它只读取响应里的用量与是否命中缓存，再打一条请求指标，不影响档位选择，也不改变返回内容。
    #   2. 阅读时直接跳到文件末尾的流式生成器，那里同样是增量与元数据的搬运。
    # ══════════════════════════════════════════════════════════════════
    with TimedOperation("llm_completion", "llm") as timer:
        try:
            wf_id = (
                request.headers.get("X-Parent-Workflow-ID")
                or request.headers.get("X-Workflow-ID")
                or request.headers.get("x-workflow-id")
            )
            ag_id = request.headers.get("X-Agent-ID") or request.headers.get(
                "x-agent-id"
            )
            # Generate completion
            # 生成 completion
            result = await providers.generate_completion(
                messages=body.messages,
                tier=tier,
                specific_model=body.specific_model,
                temperature=body.temperature,
                max_tokens=body.max_tokens,
                tools=body.tools,
                workflow_id=wf_id,
                agent_id=ag_id,
                thinking=body.thinking,
                reasoning_effort=body.reasoning_effort,
                cache_source=body.cache_source or "completions_proxy",
                session_id=body.session_id,
            )
        except Exception as e:
            metrics.record_error("CompletionError", "llm")
            raise HTTPException(status_code=500, detail=str(e))

    # After timing context exits, record metrics with final duration
    # 在计时 context 退出后，用最终 duration 记录 metrics
    usage = result.get("usage", {}) or {}
    prompt_tokens = usage.get("input_tokens", usage.get("prompt_tokens", 0))
    completion_tokens = usage.get("output_tokens", usage.get("completion_tokens", 0))
    cost = usage.get("cost_usd", usage.get("cost", 0.0))

    # Check if response was cached (manager sets this flag)
    # 检查 response 是否命中 cache（由 manager 设置该标记）
    cache_hit = result.get("cached", False)

    metrics.record_llm_request(
        provider=result.get("provider", "unknown"),
        model=result.get("model", "unknown"),
        # ══════════════════════════════════════════════════════════════════
        # [CH31][!避坑] 请求指标里记的档位是请求方写的那个，不是最终选中的那个。
        #   1. 平时容易这么写：把入参当结果打点，觉得反正一样；一旦发生降级或型号覆盖，两个值就分叉了。
        #   2. 这里 provider 与 model 取自响应（真实结果），唯独档位取自请求体，同一行混了两种来源。
        #   3. 于是大模型用量这类看板会高估：要了大档但被降级到小档的请求，仍然记在大档名下。
        #   4. 避开的方法是把选中结果也带回来，让请求维度与结果维度分开记，而不是省一个字段。
        # ══════════════════════════════════════════════════════════════════
        tier=body.model_tier or "unknown",
        cache_hit=cache_hit,
        duration=timer.duration or 0.0,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        cost=cost,
    )

    return result


# ══════════════════════════════════════════════════════════════════
# [CH12][★核心] 流式路径把文本增量逐条发成 content_delta，最后用一个 done 事件补上完整文本、用量与有序的 content_blocks。
#   1. 思考块不在增量里出现——它们只在 done 事件的 content_blocks 里成组回传，所以流式客户端在结束前看不到任何思考内容。
#   2. 这个设计让「边想边显示」不可能实现：要展示思考过程，只能等整轮结束再一次性渲染。
#   3. done 事件里的用量取的是 provider 最后一块元数据，思考 token 已经并入输出 token，流式与非流式的计费口径一致。
#   4. 异常路径也发 done 与结束标记：中途失败时客户端拿到 error 事件后仍会看到结束符，不会一直挂着连接。
# ══════════════════════════════════════════════════════════════════
async def _stream_completion(request, body, providers, tier):
    """SSE generator for streaming completions.

    用于 streaming completion 的 SSE 生成器。
    """
    import time

    start_time = time.time()
    full_text = ""
    final_meta = None

    try:
        async for chunk in providers.stream_completion(
            messages=body.messages,
            tier=tier,
            specific_model=body.specific_model,
            temperature=body.temperature,
            max_tokens=body.max_tokens,
            tools=body.tools,
            thinking=body.thinking,
            reasoning_effort=body.reasoning_effort,
            cache_source=body.cache_source or "completions_proxy_stream",
            session_id=body.session_id,
        ):
            if isinstance(chunk, str):
                full_text += chunk
                event = {"type": "content_delta", "text": chunk}
                yield f"data: {json.dumps(event)}\n\n"
            elif isinstance(chunk, dict):
                # Final metadata from provider (usage, model, function_calls)
                # provider 返回的最终 metadata（usage、model、function_calls）
                final_meta = chunk

        # Build the done event with full response
        # 构造携带完整响应的 done 事件
        done_event = {
            "type": "done",
            "output_text": full_text,
        }

        if final_meta:
            done_event["provider"] = final_meta.get("provider", "unknown")
            done_event["model"] = final_meta.get("model", "unknown")
            done_event["usage"] = final_meta.get("usage")
            if final_meta.get("finish_reason"):
                done_event["finish_reason"] = final_meta["finish_reason"]
            if final_meta.get("function_call"):
                done_event["function_call"] = final_meta["function_call"]
            if final_meta.get("function_calls"):
                done_event["tool_calls"] = final_meta["function_calls"]
            # Forward the verbatim ordered content_blocks list so
            # streaming clients (TUI, future SSE consumers) round-trip thinking
            # blocks the same way non-stream complete() callers do. ShanClaw's
            # CompleteStream decodes the done event into CompletionResponse via
            # the existing json.Unmarshal — the new field auto-populates.
            # 原样转发有序的 content_blocks 列表，
            # 让 streaming 客户端（TUI、未来的 SSE 消费方）与非流式 complete() 调用方
            # 一样地往返 thinking block。ShanClaw 的
            # CompleteStream 通过现有 json.Unmarshal 把 done 事件解码为 CompletionResponse——
            # 新字段会自动填充。
            if final_meta.get("content_blocks"):
                done_event["content_blocks"] = final_meta["content_blocks"]

        yield f"data: {json.dumps(done_event)}\n\n"
        yield "data: [DONE]\n\n"

        # Record metrics
        # 记录 metrics
        duration = time.time() - start_time
        usage = (final_meta or {}).get("usage", {})
        metrics.record_llm_request(
            provider=(final_meta or {}).get("provider", "unknown"),
            model=(final_meta or {}).get("model", "unknown"),
            tier=body.model_tier or "unknown",
            cache_hit=False,
            duration=duration,
            prompt_tokens=usage.get("input_tokens", 0),
            completion_tokens=usage.get("output_tokens", 0),
            cost=usage.get("cost_usd", 0.0),
        )

    except Exception as e:
        logger.error(f"Streaming completion error: {e}", exc_info=True)
        error_event = {"type": "error", "message": str(e)}
        yield f"data: {json.dumps(error_event)}\n\n"
        yield "data: [DONE]\n\n"
