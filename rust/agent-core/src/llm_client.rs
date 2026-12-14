use futures::TryStreamExt;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::pin::Pin;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_stream::wrappers::LinesStream;
use tokio_stream::StreamExt;
use tokio_util::io::StreamReader;
use tracing::{debug, info, instrument, warn};

use crate::config::Config;
use crate::error::{AgentError, AgentResult};

#[derive(Debug, Serialize)]
pub struct AgentQuery<'a> {
    pub query: Cow<'a, str>,
    pub context: serde_json::Value,
    pub agent_id: Cow<'a, str>,
    pub mode: Cow<'a, str>,
    #[serde(rename = "allowed_tools")]
    pub tools: Vec<Cow<'a, str>>,
    pub max_tokens: u32,
    pub temperature: f32,
    pub model_tier: Cow<'a, str>,
    pub stream: bool,
}

#[derive(Debug, Deserialize)]
pub struct AgentResponse {
    pub success: bool,
    pub response: String,
    pub tokens_used: u32,
    pub model_used: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default = "default_finish_reason")]
    pub finish_reason: String,
    #[serde(default)]
    pub metadata: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
pub struct StreamResponseLine {
    pub event: Option<String>,
    pub delta: Option<String>,
    pub content: Option<String>,
    pub response: Option<String>,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub finish_reason: Option<String>,
    pub tokens_used: Option<u32>,
    pub input_tokens: Option<u32>,
    pub output_tokens: Option<u32>,
    pub cost_usd: Option<f64>,
    pub usage: Option<StreamUsage>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StreamUsage {
    pub total_tokens: Option<u32>,
    pub input_tokens: Option<u32>,
    pub output_tokens: Option<u32>,
    pub cost_usd: Option<f64>,
    pub model: Option<String>,
    pub provider: Option<String>,
}

#[derive(Debug)]
pub struct StreamFinal {
    pub response: String,
    pub model_used: Option<String>,
    pub provider: Option<String>,
    pub finish_reason: Option<String>,
    pub input_tokens: Option<u32>,
    pub output_tokens: Option<u32>,
    pub total_tokens: Option<u32>,
    pub cost_usd: Option<f64>,
}

#[derive(Debug)]
pub struct StreamChunk {
    pub delta: Option<String>,
    pub final_message: Option<StreamFinal>,
}

fn default_finish_reason() -> String {
    "stop".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenUsage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub total_tokens: u32,
    pub cost_usd: f64,
    pub model: String,
    pub provider: String,
}

pub struct AgentQueryResult {
    pub response: String,
    pub usage: TokenUsage,
    pub metadata: Option<serde_json::Value>,
}

pub struct LLMClient {
    client: Client,
    base_url: String,
}

impl LLMClient {
    pub fn new(base_url: Option<String>) -> AgentResult<Self> {
        let config = Config::global().unwrap_or_default();

        let base_url = base_url.unwrap_or_else(|| {
            std::env::var("LLM_SERVICE_URL").unwrap_or_else(|_| config.llm.base_url.clone())
        });

        // [SG2:rs2.http-no-retry] 整个 agent-core 只有一个 reqwest Client，超时取 llm.request_timeout_secs（缺省 30 秒）；这是「到响应体读完」的总量，流式请求也走它。
        // 转发只发一次：config 里 llm.max_retries（缺省 3）与 retry_delay_ms（缺省 1000）在这个 crate 里没有任何读取点，失败就是失败。
        // 误判点：以为配了重试就会重试，或以为 30 秒只管首字节——stream 那条路的 600 秒上限必须先活过这 30 秒。
        let client = Client::builder()
            .timeout(config.llm_timeout())
            .build()
            .map_err(|e| AgentError::NetworkError(format!("Failed to build HTTP client: {}", e)))?;

        info!("LLM client initialized with base URL: {}", base_url);

        Ok(Self { client, base_url })
    }

    #[instrument(skip(self, context), fields(agent_id = %agent_id, mode = %mode))]
    pub async fn query_agent(
        &self,
        query: &str,
        agent_id: &str,
        mode: &str,
        context: Option<serde_json::Value>,
        tools: Option<Vec<String>>,
    ) -> AgentResult<AgentQueryResult> {
        // [SG2:rs.query-agent-url] 这个文件里另有一处也拼出同样的 /agent/query 地址（在 stream_query_agent 里）。
        // 地址相同不代表请求和消费方式相同：这一处发普通请求、一次读完整响应；那一处按流读取。走哪条要看调用方用的是哪个方法。
        let url = format!("{}/agent/query", self.base_url);

        // Use Cow to avoid unnecessary string allocations
        // 用 Cow 避免不必要的字符串分配
        // [SG2:rs3.tools-none-collapse] tool 列表经 unwrap_or_default 后 None 与 Some(空) 不可区分，Python 的「缺省=用 role preset」分支走不到
        // query_agent 里 tools_vec = tools.unwrap_or_default().into_iter().map(Cow::Owned).collect()，缺失态在构造阶段被抹平
        // Python 侧 Optional[list[str]] 的 None 分支在这条路径上永远不成立
        let tools_vec = tools
            .unwrap_or_default()
            .into_iter()
            .map(Cow::Owned)
            .collect();

        // Determine model_tier, allowing context override
        // 确定 model_tier，允许 context 覆盖
        let ctx_val = context.clone().unwrap_or_else(|| serde_json::json!({}));
        let tier_from_mode = match mode {
            "simple" => "small".to_string(),
            "complex" => "large".to_string(),
            _ => "medium".to_string(),
        };
        let mut effective_tier = tier_from_mode.clone();
        if let Some(obj) = ctx_val.as_object() {
            if let Some(mt) = obj.get("model_tier").and_then(|v| v.as_str()) {
                let mt_l = mt.to_lowercase();
                if mt_l == "small" || mt_l == "medium" || mt_l == "large" {
                    effective_tier = mt_l;
                }
            }
            if let Some(po) = obj.get("provider_override").and_then(|v| v.as_str()) {
                debug!("Provider override present in context: {}", po);
            }
        }

        // Check for max_tokens override in context, otherwise use 16384 default (increased for GPT-5 reasoning models)
        // 检查 context 中是否有 max_tokens 覆盖，否则用 16384 默认值（为 GPT-5 推理模型调大）
        // [SG2:rs.max-tokens-16384] agent-core 每条 LLM 请求都显式带 max_tokens：context 里没有就用 16384，流式那一份同样是 16384。
        // Python 侧 4096 的缺省值在这条路上用不到——请求里总有一个具体数字；评估输出上限与截断风险时要按 16384，不是 4096。
        let max_tokens = if let Some(obj) = ctx_val.as_object() {
            obj.get("max_tokens")
                .and_then(|v| {
                    v.as_u64().or_else(|| {
                        v.as_f64()
                            .filter(|&f| f.is_finite() && f >= 0.0 && f <= u64::MAX as f64)
                            .map(|f| f as u64)
                    })
                })
                .map(|n| n as u32)
                .unwrap_or(16384)
        } else {
            16384
        };

        debug!(
            "LLMClient tier selection: mode_default={}, effective_tier={}, max_tokens={}",
            tier_from_mode, effective_tier, max_tokens
        );

        let request = AgentQuery {
            query: Cow::Borrowed(query),
            context: ctx_val,
            agent_id: Cow::Borrowed(agent_id),
            mode: Cow::Borrowed(mode),
            tools: tools_vec,
            max_tokens,
            temperature: 0.7,
            model_tier: Cow::Owned(effective_tier),
            stream: false,
        };

        debug!("Sending query to LLM service: {:?}", request);

        // Add trace context propagation headers
        // 添加 trace context 传播头
        let headers = http::HeaderMap::new();

        // Use the active span context instead of environment variable
        // 使用活跃 span 的 context，而非环境变量
        // crate::tracing::inject_current_trace_context(&mut headers); // TODO: Fix tracing import

        let mut request_builder = self.client.post(&url).json(&request);

        // Add the trace headers to the request
        // 把 trace 头加入 request
        for (key, value) in headers.iter() {
            if let Ok(header_value) = value.to_str() {
                request_builder = request_builder.header(key.as_str(), header_value);
            }
        }

        let response = request_builder.send().await.map_err(|e| {
            AgentError::NetworkError(format!("Failed to send request to LLM service: {}", e))
        })?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            warn!("LLM service returned error: {} - {}", status, body);

            // Always surface errors for observability (removed dev mock fallback)
            // 错误始终向上抛出，便于观测（已移除开发期 mock 回退）
            return Err(AgentError::HttpError {
                status: status.as_u16(),
                message: format!("LLM service error: {} - {}", status, body),
            });
        }

        let agent_response: AgentResponse = response.json().await.map_err(|e| {
            AgentError::LlmResponseParseError(format!(
                "Failed to parse LLM service response: {}",
                e
            ))
        })?;

        // [SG2:rs2.success-false-as-ok] HTTP 200 但 success:false 时这里不返回 Err：它返回 Ok，正文是 "Error response for: {原问题}"，用量全 0、model 写 error、provider 写 unknown。
        // 上游因此拿到 StatusCode::Ok 与 Completed 终态，唯一能看出失败的是这段文本和一条 warn 日志。
        // 误判点：以为「模型没答成」一定表现为错误——非 2xx 才是 Err，业务失败在这里被翻译成成功。
        if !agent_response.success {
            warn!("LLM service returned unsuccessful response");
            return Ok(AgentQueryResult {
                response: format!("Error response for: {}", query),
                usage: TokenUsage {
                    prompt_tokens: 0,
                    completion_tokens: 0,
                    total_tokens: 0,
                    cost_usd: 0.0,
                    model: "error".to_string(),
                    provider: "unknown".to_string(),
                },
                metadata: agent_response.metadata,
            });
        }

        // Extract real token split from metadata if available (Python sends these)
        // 若 metadata 中有真实的 token 拆分则提取（Python 会传）
        let (prompt_tokens, completion_tokens) = extract_token_split(
            &agent_response.metadata, agent_response.tokens_used
        );

        let token_usage = TokenUsage {
            prompt_tokens,
            completion_tokens,
            total_tokens: agent_response.tokens_used,
            cost_usd: calculate_cost(&agent_response.model_used, agent_response.tokens_used),
            model: agent_response.model_used.clone(),
            provider: agent_response.provider.clone(),
        };

        info!(
            "LLM query successful: {} tokens used, model: {}",
            token_usage.total_tokens, token_usage.model
        );

        Ok(AgentQueryResult {
            response: agent_response.response,
            usage: token_usage,
            metadata: agent_response.metadata,
        })
    }

    #[instrument(skip(self, context), fields(agent_id = %agent_id, mode = %mode))]
    pub async fn stream_query_agent(
        &self,
        query: &str,
        agent_id: &str,
        mode: &str,
        context: Option<serde_json::Value>,
        tools: Option<Vec<String>>,
    ) -> AgentResult<Pin<Box<dyn tokio_stream::Stream<Item = AgentResult<StreamChunk>> + Send>>>
    {
        let url = format!("{}/agent/query", self.base_url);

        let tools_vec = tools
            .unwrap_or_default()
            .into_iter()
            .map(Cow::Owned)
            .collect();

        let ctx_val = context.clone().unwrap_or_else(|| serde_json::json!({}));
        let tier_from_mode = match mode {
            "simple" => "small".to_string(),
            "complex" => "large".to_string(),
            _ => "medium".to_string(),
        };
        let mut effective_tier = tier_from_mode.clone();
        if let Some(obj) = ctx_val.as_object() {
            if let Some(mt) = obj.get("model_tier").and_then(|v| v.as_str()) {
                let mt_l = mt.to_lowercase();
                if mt_l == "small" || mt_l == "medium" || mt_l == "large" {
                    effective_tier = mt_l;
                }
            }
        }

        let max_tokens = if let Some(obj) = ctx_val.as_object() {
            obj.get("max_tokens")
                .and_then(|v| {
                    v.as_u64().or_else(|| {
                        v.as_f64()
                            .filter(|&f| f.is_finite() && f >= 0.0 && f <= u64::MAX as f64)
                            .map(|f| f as u64)
                    })
                })
                .map(|n| n as u32)
                .unwrap_or(16384)
        } else {
            16384
        };

        let request = AgentQuery {
            query: Cow::Borrowed(query),
            context: ctx_val,
            agent_id: Cow::Borrowed(agent_id),
            mode: Cow::Borrowed(mode),
            tools: tools_vec,
            max_tokens,
            temperature: 0.7,
            model_tier: Cow::Owned(effective_tier),
            stream: true,
        };

        let headers = http::HeaderMap::new();
        let mut request_builder = self.client.post(&url).json(&request);
        for (key, value) in headers.iter() {
            if let Ok(header_value) = value.to_str() {
                request_builder = request_builder.header(key.as_str(), header_value);
            }
        }

        let response = request_builder.send().await.map_err(|e| {
            AgentError::NetworkError(format!(
                "Failed to send streaming request to LLM service: {}",
                e
            ))
        })?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            warn!(
                "LLM streaming service returned error: {} - {}",
                status, body
            );

            return Err(AgentError::HttpError {
                status: status.as_u16(),
                message: format!("LLM streaming service error: {} - {}", status, body),
            });
        }

        let byte_stream = response
            .bytes_stream()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e));
        let reader = StreamReader::new(byte_stream);
        let lines = LinesStream::new(BufReader::new(reader).lines());

        let mapped = lines.map(|line_res| match line_res {
            Ok(line) => {
                if line.trim().is_empty() {
                    return Ok(StreamChunk {
                        delta: None,
                        final_message: None,
                    });
                }
                let parsed: StreamResponseLine = serde_json::from_str(&line).map_err(|e| {
                    AgentError::LlmResponseParseError(format!(
                        "Failed to parse stream chunk: {}",
                        e
                    ))
                })?;

                let usage = parsed.usage.clone();

                let is_final = parsed
                    .event
                    .as_deref()
                    .map(|ev| ev == "thread.message.completed")
                    .unwrap_or(false)
                    || parsed.response.is_some();

                let delta = parsed.delta.clone().or(parsed.content.clone());

                let final_message = if is_final {
                    let total_tokens = usage
                        .as_ref()
                        .and_then(|u| u.total_tokens)
                        .or(parsed.tokens_used);
                    let input_tokens = usage
                        .as_ref()
                        .and_then(|u| u.input_tokens)
                        .or(parsed.input_tokens);
                    let output_tokens = usage
                        .as_ref()
                        .and_then(|u| u.output_tokens)
                        .or(parsed.output_tokens);
                    let cost_usd = usage.as_ref().and_then(|u| u.cost_usd).or(parsed.cost_usd);
                    let model_used = parsed
                        .model
                        .or_else(|| usage.as_ref().and_then(|u| u.model.clone()));
                    let provider = parsed
                        .provider
                        .or_else(|| usage.as_ref().and_then(|u| u.provider.clone()));
                    Some(StreamFinal {
                        response: parsed.response.unwrap_or_default(),
                        model_used,
                        provider,
                        finish_reason: parsed.finish_reason,
                        input_tokens,
                        output_tokens,
                        total_tokens,
                        cost_usd,
                    })
                } else {
                    None
                };

                Ok(StreamChunk {
                    delta,
                    final_message,
                })
            }
            Err(e) => Err(AgentError::NetworkError(format!(
                "Stream read error: {}",
                e
            ))),
        });

        Ok(Box::pin(mapped))
    }
    // Complexity analysis removed with FSM
    // 复杂度分析已随 FSM 一并移除
}

/// Extract real input/output token split from agent metadata.
/// 从 agent metadata 中提取真实的输入/输出 token 拆分。
/// Handles both numeric and string-encoded values (Python may serialize either way).
/// 同时兼容数字和字符串编码的值（Python 两种都可能序列化）。
// [SG2:rs2.token-split-fabricated] metadata 里没有同时给出 input_tokens 与 output_tokens 时，拆分按 (total/3, total*2/3) 现算；两式各自向下取整，余数被丢掉，total=5 得 1+3=4，相加并不等于 total。
// 这两个数会作为 prompt_tokens / completion_tokens 回给 Go 的用量记录，而 total 与 cost_usd 取的是另一路数据（tokens_used 与价目表）。
// 误判点：拿这对数字算输入/输出分别计价的账单——它对总数守恒，对拆分不成立。
/// Falls back to 1/3 : 2/3 estimate if metadata is missing or unparseable.
/// metadata 缺失或无法解析时，回退为 1/3 : 2/3 的估算。

fn extract_token_split(metadata: &Option<serde_json::Value>, total: u32) -> (u32, u32) {
    if let Some(meta) = metadata {
        let input = parse_token_value(meta.get("input_tokens"));
        let output = parse_token_value(meta.get("output_tokens"));
        if let (Some(inp), Some(out)) = (input, output) {
            return (inp, out);
        }
    }
    // Fallback: rough estimate
    // 回退：粗略估算
    (total / 3, total * 2 / 3)
}

/// Parse a token count from a JSON value that may be a number or a string.
/// 从可能是数字或字符串的 JSON 值中解析 token 数。
fn parse_token_value(v: Option<&serde_json::Value>) -> Option<u32> {
    v.and_then(|val| {
        val.as_u64()
            .map(|n| n as u32)
            .or_else(|| val.as_str().and_then(|s| s.parse::<u32>().ok()))
    })
}

fn calculate_cost(model: &str, tokens: u32) -> f64 {
    // Try centralized pricing from /app/config/models.yaml (returns model price or default)
    // 优先使用 /app/config/models.yaml 中的集中定价（返回模型价格或默认价）
    if let Some(per_1k) = pricing_cost_per_1k(model) {
        return (tokens as f64 / 1000.0) * per_1k;
    }
    // Fallback to 0.0 for self-hosted/custom models without pricing config
    // 自托管/自定义模型无定价配置时回退为 0.0
    // warn!(
    //     "No pricing found for model '{}' in config/models.yaml - defaulting to $0.00 cost. \
    //      Add pricing configuration if this model should be tracked.",
    //     model
    // );
    0.0
}

fn pricing_cost_per_1k(model: &str) -> Option<f64> {
    use serde::Deserialize;
    use std::collections::HashMap;

    #[derive(Deserialize)]
    struct ModelPrice {
        input_per_1k: Option<f64>,
        output_per_1k: Option<f64>,
        combined_per_1k: Option<f64>,
    }
    #[derive(Deserialize)]
    struct Pricing {
        defaults: Option<Defaults>,
        models: Option<HashMap<String, HashMap<String, ModelPrice>>>,
    }
    #[derive(Deserialize)]
    struct Defaults {
        combined_per_1k: Option<f64>,
    }
    #[derive(Deserialize)]
    struct Root {
        pricing: Option<Pricing>,
    }

    let candidates = [
        std::env::var("MODELS_CONFIG_PATH").unwrap_or_default(),
        "/app/config/models.yaml".to_string(),
        "./config/models.yaml".to_string(),
    ];
    for p in candidates.iter() {
        if p.is_empty() {
            continue;
        }
        // [SG2:rs.pricing-read-per-call] 每次算成本都重新读一遍 models.yaml：候选依次是环境变量给出的路径、/app/config/models.yaml、./config/models.yaml。
        // 没有缓存，磁盘 I/O 与 YAML 解析按一元响应计；三个路径都读不到时返回 None，成本按 0 记。
        let data = std::fs::read_to_string(p);
        if data.is_err() {
            continue;
        }
        if let Ok(root) = serde_yaml::from_str::<Root>(&data.unwrap()) {
            if let Some(pr) = root.pricing {
                if let Some(models) = pr.models {
                    for (_prov, mm) in models.iter() {
                        if let Some(mp) = mm.get(model) {
                            if let Some(c) = mp.combined_per_1k {
                                return Some(c);
                            }
                            // [SG2:rs.cost-average-per-1k] 只有分开的输入/输出单价时，取两者算术平均当作每千 token 的单一价格，再由调用方乘总 token 算成本。
                            // 输入输出价差越大，这个数与真实账单差得越远；同一模型配有 combined_per_1k 时走上面那一支，不会到这里。
                            if let (Some(i), Some(o)) = (mp.input_per_1k, mp.output_per_1k) {
                                return Some((i + o) / 2.0);
                            }
                        }
                    }
                }
                if let Some(def) = pr.defaults {
                    if let Some(c) = def.combined_per_1k {
                        return Some(c);
                    }
                }
            }
        }
    }
    None
}
