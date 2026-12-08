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
/*
[CH25][导读] 这个文件是「资源治理」的全部：一个请求在执行前要过的四道闸，以及三份内存里的状态。
 1. 角色：估算上限、每用户令牌桶、滚动窗口熔断、整体超时，四件事按固定顺序串在一个入口里。
 2. 必看：四道闸的顺序与失败记账方式，以及三份状态各存在哪里（进程内还是 Redis）。
 3. 可跳过：令牌桶补充、滚动窗口裁剪的具体实现，都是标准算法，看签名就够。
 4. 上下游：上游是 gRPC 服务端的两个执行入口（工具调用列表、直接指定工具），下游是真实的工具执行与模型调用。
*/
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

    /*
    	[CH25][★核心] 熔断的判据是「样本够了才看错误率」：请求数不到下限就直接放行，够了才拿滚动窗口里的失败比例比阈值。
    	 1. 为什么要下限：冷启动或低流量时一次失败就是百分之百，直接熔断会把正常请求挡在门外；样本不足时放行是刻意的保守。
    	 2. 状态归属：窗口是每键一个按时间裁剪的队列，存在进程内存里，重启归零，多副本之间不共享——所以熔断在这个系统里是单副本行为。
    	 3. 收益与代价：一个用户的坏请求不会拖垮整个进程，但也不会因为另一个副本健康就被整体放行；代价是同一用户在负载均衡下体验不一致。
    */
    fn cb_allow(&self, key: &str) -> bool {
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
        let mut guard = self.breakers.lock().unwrap();
        let win = guard.entry(key.to_string()).or_insert_with(|| {
            RollingWindow::new(self.cfg.circuit_breaker_rolling_window_secs as usize)
        });
        win.push(ok);
    }

    /*
    	[CH25][★核心] 四道闸的顺序是有讲究的：先做最便宜的估算比较，再碰可能要走网络的限流，最后才把整个执行包进超时。
    	 1. 数据怎么跨层：限流键是用户 ID，估算值是输入字符串长度除以四；两个都来自 gRPC 元数据与请求文本，不来自真实用量。
    	 2. 收益：包在「执行」外面而不是包在「某一次工具调用」里，所以工具序列、单工具、直接执行三种形态被同一条超时与同一份熔断统计覆盖。
    	 3. 状态归属：令牌桶与熔断窗口都在进程内存的哈希表里，重启清零，多副本各算各的；配了 Redis 才变成跨副本共享的令牌桶。
    	 4. 失败语义：超时和下游错误都记一次失败，所以熔断看的是「用户视角的失败率」，不是下游返回码。
    */
    pub async fn enforce<F, Fut, T>(&self, key: &str, est_tokens: usize, f: F) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        // token ceiling (estimation only)
        // token 上限（仅按估算）
        /*
        	[CH25][!防学歪] 这里的 token 上限比的是「输入字符串长度除以四」，不是真实 token 用量，也不是累计消耗。
        	 1. 也就是说：它只能拦住「一条特别长的输入」，拦不住「短输入触发很多轮工具调用」；轮次由 Go 侧的上限管，两边不是一套账。
        	 2. 照抄到新项目会出的事：把这个上限当成本护栏，上线后发现账单和它完全对不上——真正的花费发生在下游多轮调用里，这一层根本看不见。
        	 3. 标准做法是把「估算闸」和「计量闸」分开：入口按估算快速拒绝明显过大的请求，真实用量由拿到响应的那一层累加回写，两者不要共用一个字段名。
        */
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
/*
[CH25][跳过] 从这里到文件末尾是三个数据结构的实现：Redis 的 Lua 令牌桶、进程内令牌桶、滚动窗口，都是标准算法。
 1. 只有一处值得带走：Redis 版本把「取令牌」写成一段 Lua，读改写在一个原子操作里完成，避免多副本并发下的超发。
 2. 其余部分看签名即可，不影响理解限流在哪一层、状态存在哪。
 3. 跳过它们不影响判断「越权路径有几层在拦」。
*/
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
