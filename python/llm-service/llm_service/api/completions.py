import json
import logging
# [SG2:py6.completions-entry] 这里是 /v1/completions 直通入口：一次请求翻成一次 provider 调用，不经过编排器、不选工具，把它当「另一条 agent 路径」会找不到工具循环与预算。
# 两个可选字段 thinking 与 reasoning_effort 原样下传，非流式走 generate_completion、流式走 stream_completion，两处各写一遍，只改一处会让两条路行为分叉。
# 请求体在这一层被原地清理过，拿到 200 不代表客户端发的历史被完整转发；真正的选型与降级都在 provider 管理器里，不在这里。
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse
from llm_provider.base import extract_text_from_content, sanitize_completion_messages
from pydantic import BaseModel, Field

from ..metrics import TimedOperation, metrics
from ..providers.base import ModelTier

logger = logging.getLogger(__name__)

router = APIRouter()


class CompletionRequest(BaseModel):
    # [SG2:py6.completions-tier-defaults] 档位默认值写在请求模型上：model_tier 缺省 small、specific_model 缺省 None，以为「不传就没人选型」会误判后面所有选择函数的入参。
    # specific_model 一旦点名型号就压过档位，两者都不设时才轮到下游按自己的规则挑；本文件只做一次字符串到枚举的转换，不做降级。
    # 同一处还定了 max_tokens 缺省 8192（上限 32000）、temperature 缺省 0.7，调用方不传这些值也照样生效。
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
async def generate_completion(request: Request, body: CompletionRequest):
    """Generate a completion using the LLM service

    使用 LLM 服务生成 completion。
    """
    # [SG2:py6.completions-thinking-passthrough] 思考配置与推理强度在这里只搬不动：从请求体取出，原样交给 provider 管理器，本层不解释、不校验、不换算预算。
    # 非法配置会被完整送到 provider，由对方抛错，而本层在最外层把任何异常统一包成 500，客户端拿到的是 500 而不是 400。
    # 编排路径没有这两个字段（agent.py 全文不出现 thinking 与 reasoning_effort），所以「支持原生推理」只在直通入口成立，不是配置没打开。
    providers = request.app.state.providers

    # If no providers are configured, return a simple mock response to keep local dev flows working
    # 若未配置任何 provider，则返回简单的 mock response，保证本地开发流程可用
    try:
        # [SG2:py6.completions-mock-usage] 没配 provider 时走 mock 分支：返回固定英文，usage 用空格分词计数并至少记 1，思考配置在这条路上完全不被读取。
        # 本地跑出来的 token 与成本数字不能当参考，唯一风险是有人拿它论证「思考没生效」或「成本很低」。
        # provider 检查本身抛异常时被 except 吞掉、落回正常路径，所以「没配置」和「检查失败」表现不同：后者会一路走到下游再报错。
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
            # [SG2:py6.completions-tier-parse-400] 档位在 ModelTier(body.model_tier.lower()) 这一行从字符串变成枚举，本文件只有这一处会拒绝非法档位，跳过它去下游找校验会误判成「非法值也能跑」。
            # 先转小写再查枚举，大小写混写能过，前后空格不行（没有 strip）；查不到抛 ValueError，被包成 400，detail 带用户写的原值而不是内部枚举名。
            # 这一层不关心档位对应哪个型号，也不做降级；校验放在 HTTP 边界，内部调用不经过这里，严格程度按入口而异。
            tier = ModelTier(body.model_tier.lower())
        except ValueError:
            raise HTTPException(
                status_code=400, detail=f"Invalid model tier: {body.model_tier}"
            )

    # Defensive sanitization: strip malformed history entries that cause provider 400/500s
    # 防御性清理：剔除会导致 provider 返回 400/500 的畸形历史条目
    # [SG2:py6.completions-tier-400-vs-fallback] 同一个非法档位，这个入口报 400 并回带原值，agent 入口却静默回退到 ModelTier.SMALL，两套行为没有共享的归一化函数。
    # agent 侧 tier_map 只有 small/medium/large 三档，顶层查不到就看 context.model_tier，还查不到落到 SMALL，请求照常跑完。
    # 后果是内部组件产出的未知档位从一个入口进来报错、从另一个入口进来能跑，且日志里分不清显式写的 small 与回退来的 small。
    original_count = len(body.messages)
    # [SG2:py6.completions-sanitize-inplace] 请求体进 provider 前被原地改写：body.messages 换成清理后的列表，条数变了只写一行 warning，调用方照样收到 200。
    # 删的条件：工具调用占位串、错误标记、以道歉套话开头且短于 500 字符、孤立 tool 结果、连续同角色消息（保留后一条，tool 角色除外）；清理后失去配对 tool_result 的 tool_calls 与 tool_use 也会被摘掉。
    # 被删的可能是上一轮真实工具结果，或挂着思考块的 assistant 消息；连续同角色只留后一条，前一条里的思考块整条消失——所以 200 不代表历史被原样转发。
    body.messages = sanitize_completion_messages(body.messages)
    if len(body.messages) != original_count:
        logger.warning(
            f"Sanitized completion messages: {original_count} → {len(body.messages)} "
            f"(dropped {original_count - len(body.messages)} malformed entries)"
        )

    # [SG2:py6.completions-budget-output-gap] 流式与非流式在这里分叉，两条都把思考配置下传，但没有一条检查思考预算与最大输出 token 的大小关系。
    # 本层 max_tokens 缺省 8192（上限 32000），而 provider 侧把思考预算固定成 10000，只带思考配置不带上限的请求正好撞上。
    # 预算大于输出上限的请求被 provider 当参数错误拒绝，报错不说预算超了，排查容易去查模型名；本层再把它包成 500。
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
        tier=body.model_tier or "unknown",
        cache_hit=cache_hit,
        duration=timer.duration or 0.0,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        cost=cost,
    )

    return result


async def _stream_completion(request, body, providers, tier):
    """SSE generator for streaming completions.

    用于 streaming completion 的 SSE 生成器。
    """
    import time

    # [SG2:py6.completions-metrics-tier-missource] 打点时 provider 与 model 取自响应，tier 却取自请求体 body.model_tier，同一行两种来源，指标里的档位不是生效的档位。
    # 发生降级或型号覆盖时两个值分叉，大模型用量看板会把请求记到大档名下，按档位算的成本与配额都偏高。
    # 流式那条路同样用 body.model_tier 打点，只改一处不改另一处，两条路的指标口径会继续不一致。
    # [SG2:py6.completions-stream-done] 流式把文本增量逐条发成 content_delta，最后用一个 done 事件补完整文本、用量、finish_reason 与有序 content_blocks，再发 [DONE]。
    # 思考块不进增量，只在 done 的 content_blocks 里成组回传，所以边想边显示做不到；done 的用量取 provider 最后一块元数据，思考 token 已并入输出 token，与非流式口径一致。
    # 中途异常则发 error 后仍补一个 [DONE]，客户端不会挂住；这条路的缓存命中在指标里写死为 False，流式请求永远不会显示命中。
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
