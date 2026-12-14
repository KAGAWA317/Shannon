use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use tokio::time::timeout;

use crate::config::{Config, EnforcementConfig};
use crate::metrics::{ENFORCEMENT_ALLOWED, ENFORCEMENT_DROPS};

use redis::aio::ConnectionManager as RedisConnectionManager;
use redis::Script;

#[derive(Clone)]
pub struct RequestEnforcer {
    cfg: EnforcementConfig,
    // Simple per-key token bucket for rate limiting
    // 简单的每 key token 桶 rate limit
    buckets: Arc<Mutex<HashMap<String, TokenBucket>>>,
    // Simple per-key rolling window circuit breaker
    // 简单的每 key 滚动窗口 circuit breaker
    breakers: Arc<Mutex<HashMap<String, RollingWindow>>>,
    // Optional distributed limiter
    // 可选的分布式 rate limiter
    redis: Option<RedisLimiter>,
}

impl RequestEnforcer {
    pub fn new(cfg: EnforcementConfig) -> Self {
        let redis = if let Some(url) = cfg.rate_redis_url.clone() {
            RedisLimiter::new(url, cfg.rate_redis_prefix.clone(), cfg.rate_redis_ttl_secs).ok()
        } else {
            None
        };
        Self {
            cfg,
            buckets: Arc::new(Mutex::new(HashMap::new())),
            breakers: Arc::new(Mutex::new(HashMap::new())),
            redis,
        }
    }

    pub fn from_global() -> Result<Self> {
        let cfg = Config::global()?.enforcement;
        Ok(Self::new(cfg))
    }

    async fn rate_check(&self, key: &str) -> Result<()> {
        // [SG2:rs2.redis-fail-closed] 配了 Redis 就只走 Redis 令牌桶：连接失败或脚本报错都以 Err 冒到 enforce，那里不看原因，统一返回 rate_limit_exceeded。
        // 于是 Redis 不可用等于所有人被限流，指标还记在 rate_limit 上，和真的超速无法区分。
        // 误判点：以为「配 Redis 只是多一层共享」——它替换掉进程内令牌桶，也把 Redis 的可用性变成每个请求的前置条件。
        if let Some(rl) = &self.redis {
            let cap = self.cfg.rate_limit_per_key_rps as f64;
            if rl.try_take(key, cap, cap).await? {
                return Ok(());
            }
            return Err(anyhow!("rate_limit_exceeded"));
        }
        let mut guard = self.buckets.lock().unwrap();
        let bucket = guard
            .entry(key.to_string())
            .or_insert_with(|| TokenBucket::new(self.cfg.rate_limit_per_key_rps as f64));
        if bucket.try_take(1.0) {
            Ok(())
        } else {
            Err(anyhow!("rate_limit_exceeded"))
        }
    }

    fn cb_allow(&self, key: &str) -> bool {
        // [SG2:ch.enforcement.001] 熔断的判据是「样本够了才看错误率」：请求数不到下限就直接放行，够了才拿滚动窗口里的失败比例比阈值。
        // 为什么要下限：冷启动或低流量时一次失败就是百分之百，直接熔断会把正常请求挡在门外；样本不足时放行是刻意的保守。
        // 状态归属：窗口是每键一个按时间裁剪的队列，存在进程内存里，重启归零，多副本之间不共享——所以熔断在这个系统里是单副本行为。
        let mut guard = self.breakers.lock().unwrap();
        let win = guard.entry(key.to_string()).or_insert_with(|| {
            RollingWindow::new(self.cfg.circuit_breaker_rolling_window_secs as usize)
        });
        if win.total < self.cfg.circuit_breaker_min_requests as usize {
            return true; // not enough data
        }
        win.error_rate() < self.cfg.circuit_breaker_error_threshold
    }

    fn cb_record(&self, key: &str, ok: bool) {
        // [SG2:ch.enforcement.003] 四道闸的顺序是有讲究的：先做最便宜的估算比较，再碰可能要走网络的限流，最后才把整个执行包进超时。
        // 数据怎么跨层：限流键是用户 ID，估算值是输入字符串长度除以四；两个都来自 gRPC 元数据与请求文本，不来自真实用量。
        // 收益：包在「执行」外面而不是包在「某一次工具调用」里，所以工具序列、单工具、直接执行三种形态被同一条超时与同一份熔断统计覆盖。
        let mut guard = self.breakers.lock().unwrap();
        let win = guard.entry(key.to_string()).or_insert_with(|| {
            RollingWindow::new(self.cfg.circuit_breaker_rolling_window_secs as usize)
        });
        win.push(ok);
    }

    pub async fn enforce<F, Fut, T>(&self, key: &str, est_tokens: usize, f: F) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        // token ceiling (estimation only)
        // token 上限（仅按估算）
        // [SG2:rs.enforce-four-gates] 四道闸按从便宜到贵的顺序排：估算 token、令牌桶、熔断，最后才把整个执行包进超时。
        // 估算值是输入长度除以四（grpc_server 各处 est = query.len() / 4），不是真实用量；它拦得住超长输入，拦不住短输入触发很多轮工具调用。
        // [SG2:ch.enforcement.002] 这里的 token 上限比的是「输入字符串长度除以四」，不是真实 token 用量，也不是累计消耗。
        // 也就是说：它只能拦住「一条特别长的输入」，拦不住「短输入触发很多轮工具调用」；轮次由 Go 侧的上限管，两边不是一套账。
        // 照抄到新项目会出的事：把这个上限当成本护栏，上线后发现账单和它完全对不上——真正的花费发生在下游多轮调用里，这一层根本看不见。
        if est_tokens > self.cfg.per_request_max_tokens {
            if let Some(c) = ENFORCEMENT_DROPS.get() {
                c.with_label_values(&["token_limit"]).inc();
            }
            return Err(anyhow!("token_limit_exceeded"));
        }

        // rate limit
        // rate limit
        if self.rate_check(key).await.is_err() {
            if let Some(c) = ENFORCEMENT_DROPS.get() {
                c.with_label_values(&["rate_limit"]).inc();
            }
            return Err(anyhow!("rate_limit_exceeded"));
        }

        // circuit breaker
        // circuit breaker
        if !self.cb_allow(key) {
            if let Some(c) = ENFORCEMENT_DROPS.get() {
                c.with_label_values(&["circuit_open"]).inc();
            }
            return Err(anyhow!("circuit_breaker_open"));
        }

        // timeout wrapper
        // timeout 包装
        // [SG2:rs.cb-downstream-errors] 熔断只认这个 Result：超时和 f() 返回的任何 Err 都记一次失败，Ok 记成功，不看错误来自哪里。
        // 白名单拒绝、缺参数这类客户端错误与真正的执行失败同权；同一个 key 的一批坏请求就能把窗口填满，随后的正常请求被挡在外面。
        let res = timeout(Duration::from_secs(self.cfg.per_request_timeout_secs), f()).await;
        match res {
            Err(_) => {
                self.cb_record(key, false);
                if let Some(c) = ENFORCEMENT_DROPS.get() {
                    c.with_label_values(&["timeout"]).inc();
                }
                Err(anyhow!("request_timeout"))
            }
            Ok(Err(e)) => {
                self.cb_record(key, false);
                if let Some(c) = ENFORCEMENT_DROPS.get() {
                    c.with_label_values(&["downstream_error"]).inc();
                }
                Err(e)
            }
            Ok(Ok(v)) => {
                self.cb_record(key, true);
                if let Some(c) = ENFORCEMENT_ALLOWED.get() {
                    c.with_label_values(&["success"]).inc();
                }
                Ok(v)
            }
        }
    }
}

// --- helpers ---
// --- 辅助实现 ---

#[derive(Clone)]
struct RedisLimiter {
    client: redis::Client,
    script: Script,
    prefix: String,
    ttl_ms: usize,
}

impl RedisLimiter {
    fn new(url: String, prefix: String, ttl_secs: u64) -> Result<Self> {
        let client = redis::Client::open(url)?;
        let script = Script::new(
            r#"
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])

local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil then tokens = capacity end
if ts == nil then ts = now_ms end
local delta = now_ms - ts
if delta < 0 then delta = 0 end
local refill = (delta / 1000.0) * rate
tokens = math.min(capacity, tokens + refill)
local allowed = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
end
redis.call('HMSET', key, 'tokens', tokens, 'ts', now_ms)
redis.call('PEXPIRE', key, ttl_ms)
return allowed
        "#,
        );
        Ok(Self {
            client,
            script,
            prefix,
            ttl_ms: (ttl_secs * 1000) as usize,
        })
    }

    async fn try_take(&self, key: &str, capacity: f64, rate_per_sec: f64) -> Result<bool> {
        let k = format!("{}{}", self.prefix, key);
        let now_ms = chrono::Utc::now().timestamp_millis();
        // [SG2:rs.redis-conn-per-check] 每次限流检查都新建一个 RedisConnectionManager：client.clone() 复制的是配置，不是已建立的连接。
        // 连接按请求开、用完就丢，Redis 侧看到的连接数与请求数同阶；限流器自己成了连接放大的地方。
        let mut manager = RedisConnectionManager::new(self.client.clone()).await?;
        let res: i32 = self
            .script
            .key(k)
            .arg(capacity)
            .arg(rate_per_sec)
            .arg(now_ms)
            .arg(1)
            .arg(self.ttl_ms as i64)
            .invoke_async(&mut manager)
            .await?;
        Ok(res == 1)
    }
}

#[derive(Clone, Debug)]
struct TokenBucket {
    capacity: f64,
    tokens: f64,
    refill_rate_per_sec: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(rps: f64) -> Self {
        Self {
            capacity: rps.max(1.0),
            tokens: rps.max(1.0),
            refill_rate_per_sec: rps.max(1.0),
            last_refill: Instant::now(),
        }
    }
    fn try_take(&mut self, amount: f64) -> bool {
        // refill
        // 补充 token
        let elapsed = self.last_refill.elapsed().as_secs_f64();
        let add = elapsed * self.refill_rate_per_sec;
        self.tokens = (self.tokens + add).min(self.capacity);
        self.last_refill = Instant::now();
        if self.tokens >= amount {
            self.tokens -= amount;
            true
        } else {
            false
        }
    }
}

#[derive(Clone, Debug)]
struct RollingWindow {
    window_secs: usize,
    events: VecDeque<(Instant, bool)>,
    total: usize,
    errors: usize,
}

impl RollingWindow {
    fn new(window_secs: usize) -> Self {
        Self {
            window_secs,
            events: VecDeque::new(),
            total: 0,
            errors: 0,
        }
    }
    fn prune(&mut self) {
        let cutoff = Instant::now() - Duration::from_secs(self.window_secs as u64);
        while let Some((t, ok)) = self.events.front().cloned() {
            if t < cutoff {
                self.events.pop_front();
                self.total -= 1;
                if !ok {
                    self.errors -= 1;
                }
            } else {
                break;
            }
        }
    }
    fn push(&mut self, ok: bool) {
        self.prune();
        self.events.push_back((Instant::now(), ok));
        self.total += 1;
        if !ok {
            self.errors += 1;
        }
    }
    fn error_rate(&mut self) -> f64 {
        self.prune();
        if self.total == 0 {
            0.0
        } else {
            self.errors as f64 / self.total as f64
        }
    }
}
