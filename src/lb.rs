//! Load balancing across a model alias's targets.
//!
//! Each target keeps live stats: EWMA time-to-first-token, EWMA error rate, in-flight
//! requests and estimated tokens, and remaining provider quota read from rate-limit
//! headers. Targets with repeated failures are ejected by a circuit breaker with
//! exponential cool-down; a 429 with retry-after cools the target for that long.

use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::http::HeaderMap;
use parking_lot::Mutex;
use rand::Rng;

use crate::aws::AwsCreds;
use crate::config::{DegradeOn, Price, ProviderKind, Strategy, Timeouts};
use crate::ir::Family;
use crate::qos::Scheduler;

const FAILURE_THRESHOLD: u32 = 3;
const MAX_COOLDOWN: Duration = Duration::from_secs(60);
const DEFAULT_TTFT_MS: f64 = 300.0;

/// What the client asked for: a chat/generation call (translatable across families), or a
/// same-family passthrough endpoint such as `/v1/embeddings`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Chat,
    Path(&'static str),
}

impl Op {
    /// `gen_ai.operation.name` for tracing.
    pub fn genai_name(self) -> &'static str {
        match self {
            Op::Chat | Op::Path("/v1/responses") => "chat",
            Op::Path("/v1/embeddings") => "embeddings",
            Op::Path("/v1/completions") => "text_completion",
            Op::Path(_) => "count_tokens",
        }
    }

    /// The client API shape, part of the cache key.
    pub fn shape(self, f: crate::ir::Family) -> &'static str {
        match self {
            Op::Chat => f.as_str(),
            Op::Path(p) => p,
        }
    }
}

#[derive(Debug)]
pub struct Provider {
    pub name: String,
    pub kind: ProviderKind,
    pub family: Family,
    pub base_url: String,
    pub api_key: Option<String>,
    pub headers: Vec<(String, String)>,
    pub timeouts: Timeouts,
    pub api_version: String,
    pub aws: Option<AwsCreds>,
    /// Vertex AI OAuth token source (absent in express mode, which uses `api_key`).
    pub gcp: Option<Arc<crate::gcp::GcpAuth>>,
    /// Pooled HTTP client (HTTP/1.1 + HTTP/2 via ALPN) with this provider's connect timeout.
    pub client: reqwest::Client,
}

impl Provider {
    pub fn new(name: &str, kind: ProviderKind, base_url: &str) -> Self {
        Self {
            name: name.into(),
            kind,
            family: kind.family(),
            base_url: base_url.into(),
            api_key: None,
            headers: vec![],
            timeouts: Timeouts::default(),
            api_version: "2024-10-21".into(),
            aws: None,
            gcp: None,
            client: reqwest::Client::new(),
        }
    }

    /// Whether this provider can serve `op`.
    pub fn supports(&self, op: Op) -> bool {
        match op {
            Op::Chat => true,
            Op::Path(_) => matches!(
                self.kind,
                ProviderKind::Openai | ProviderKind::Anthropic | ProviderKind::AzureOpenai
            ),
        }
    }

    pub fn url(&self, model: &str, stream: bool, op: Op) -> String {
        let base = self.base_url.trim_end_matches('/');
        let strip_v1 = |p: &str| -> String {
            if base.ends_with("/v1") {
                format!("{base}{}", p.strip_prefix("/v1").unwrap_or(p))
            } else {
                format!("{base}{p}")
            }
        };
        match (self.kind, op) {
            (ProviderKind::Openai, Op::Chat) => strip_v1("/v1/chat/completions"),
            (ProviderKind::Anthropic, Op::Chat) => strip_v1("/v1/messages"),
            (ProviderKind::Openai | ProviderKind::Anthropic, Op::Path(p)) => strip_v1(p),
            (ProviderKind::AzureOpenai, op) => {
                let tail = match op {
                    Op::Chat => "/chat/completions",
                    Op::Path(p) => p.strip_prefix("/v1").unwrap_or(p),
                };
                format!(
                    "{base}/openai/deployments/{model}{tail}?api-version={}",
                    self.api_version
                )
            }
            (ProviderKind::Gemini, _) => {
                let method = if stream {
                    "streamGenerateContent?alt=sse"
                } else {
                    "generateContent"
                };
                let base = if base.ends_with("/v1beta") || base.ends_with("/v1") {
                    base.to_string()
                } else {
                    format!("{base}/v1beta")
                };
                format!("{base}/models/{model}:{method}")
            }
            (ProviderKind::Bedrock, _) => {
                let method = if stream {
                    "invoke-with-response-stream"
                } else {
                    "invoke"
                };
                format!("{base}/model/{}/{method}", crate::aws::uri_encode(model))
            }
            // For Vertex, `base_url` already holds `.../publishers/{publisher}/models`.
            (ProviderKind::Vertex, _) => {
                let method = if stream {
                    "streamGenerateContent?alt=sse"
                } else {
                    "generateContent"
                };
                format!("{base}/{model}:{method}")
            }
            (ProviderKind::VertexAnthropic, _) => {
                let method = if stream {
                    "streamRawPredict"
                } else {
                    "rawPredict"
                };
                format!("{base}/{model}:{method}")
            }
        }
    }
}

#[derive(Debug, Default)]
struct Stats {
    ewma_ttft_ms: Option<f64>,
    ewma_err: f64,
    consecutive_failures: u32,
    open_until: Option<Instant>,
    quota_frac: Option<f64>,
    wrr_current: i64,
}

#[derive(Debug)]
pub struct Target {
    pub id: String,
    pub provider: Arc<Provider>,
    pub model: String,
    pub weight: u32,
    pub tier: u32,
    pub price: Option<Price>,
    inflight: AtomicU64,
    inflight_tokens: AtomicU64,
    stats: Mutex<Stats>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TargetView {
    pub ewma_ttft_ms: Option<f64>,
    pub ewma_err: f64,
    pub healthy: bool,
    pub inflight: u64,
    pub quota_frac: Option<f64>,
}

impl Target {
    pub fn new(provider: Arc<Provider>, model: String, weight: u32, tier: u32) -> Self {
        Self {
            id: format!("{}/{}", provider.name, model),
            provider,
            model,
            weight,
            tier,
            price: None,
            inflight: AtomicU64::new(0),
            inflight_tokens: AtomicU64::new(0),
            stats: Mutex::new(Stats::default()),
        }
    }

    pub fn with_price(mut self, price: Option<Price>) -> Self {
        self.price = price;
        self
    }

    /// Dollar cost of a finished request on this target (0 if no price is configured).
    pub fn cost(&self, u: &crate::ir::Usage) -> f64 {
        self.price.map_or(0.0, |p| {
            p.cost(u.input_tokens, u.cached_input_tokens, u.output_tokens)
        })
    }

    pub fn view(&self) -> TargetView {
        let s = self.stats.lock();
        TargetView {
            ewma_ttft_ms: s.ewma_ttft_ms,
            ewma_err: s.ewma_err,
            healthy: s.open_until.is_none_or(|t| Instant::now() >= t),
            inflight: self.inflight.load(Ordering::Relaxed),
            quota_frac: s.quota_frac,
        }
    }

    fn healthy(&self, now: Instant) -> bool {
        self.stats.lock().open_until.is_none_or(|t| now >= t)
    }

    fn score(&self) -> f64 {
        let s = self.stats.lock();
        let ttft = s.ewma_ttft_ms.unwrap_or(DEFAULT_TTFT_MS).max(1.0);
        let load = 1.0 + self.inflight.load(Ordering::Relaxed) as f64;
        let err = 1.0 + 4.0 * s.ewma_err;
        // De-prioritise targets near their provider quota before they start returning 429s.
        let quota = match s.quota_frac {
            Some(f) if f < 0.2 => 1.0 + (0.2 - f) * 50.0,
            _ => 1.0,
        };
        ttft * load * err * quota / self.weight as f64
    }

    pub fn record_success(&self, ttft: Duration) {
        let mut s = self.stats.lock();
        let ms = ttft.as_secs_f64() * 1000.0;
        s.ewma_ttft_ms = Some(match s.ewma_ttft_ms {
            Some(prev) => prev * 0.8 + ms * 0.2,
            None => ms,
        });
        s.ewma_err *= 0.8;
        s.consecutive_failures = 0;
        s.open_until = None;
    }

    pub fn record_failure(&self, retry_after: Option<Duration>) {
        let mut s = self.stats.lock();
        s.ewma_err = s.ewma_err * 0.8 + 0.2;
        s.consecutive_failures += 1;
        let now = Instant::now();
        let mut until = None;
        if let Some(ra) = retry_after {
            until = Some(now + ra.min(MAX_COOLDOWN));
        }
        if s.consecutive_failures >= FAILURE_THRESHOLD {
            let exp = (s.consecutive_failures - FAILURE_THRESHOLD).min(6);
            let cool = (Duration::from_secs(1) * 2u32.pow(exp)).min(MAX_COOLDOWN);
            until = Some(until.map_or(now + cool, |u: Instant| u.max(now + cool)));
        }
        if until.is_some() {
            s.open_until = until;
        }
    }

    /// Update remaining-quota fraction from provider rate-limit headers.
    pub fn record_quota(&self, headers: &HeaderMap) {
        if let Some(f) = quota_fraction(self.provider.family, headers) {
            self.stats.lock().quota_frac = Some(f);
        }
    }
}

fn header_f64(h: &HeaderMap, k: &str) -> Option<f64> {
    h.get(k)?.to_str().ok()?.trim().parse().ok()
}

/// Smallest remaining/limit ratio over the provider's rate-limit headers.
pub fn quota_fraction(family: Family, h: &HeaderMap) -> Option<f64> {
    let pairs: &[(&str, &str)] = match family {
        Family::Gemini => &[],
        Family::Openai => &[
            ("x-ratelimit-remaining-tokens", "x-ratelimit-limit-tokens"),
            (
                "x-ratelimit-remaining-requests",
                "x-ratelimit-limit-requests",
            ),
        ],
        Family::Anthropic => &[
            (
                "anthropic-ratelimit-tokens-remaining",
                "anthropic-ratelimit-tokens-limit",
            ),
            (
                "anthropic-ratelimit-input-tokens-remaining",
                "anthropic-ratelimit-input-tokens-limit",
            ),
            (
                "anthropic-ratelimit-output-tokens-remaining",
                "anthropic-ratelimit-output-tokens-limit",
            ),
            (
                "anthropic-ratelimit-requests-remaining",
                "anthropic-ratelimit-requests-limit",
            ),
        ],
    };
    pairs
        .iter()
        .filter_map(|(r, l)| {
            let (r, l) = (header_f64(h, r)?, header_f64(h, l)?);
            (l > 0.0).then(|| (r / l).clamp(0.0, 1.0))
        })
        .reduce(f64::min)
}

/// `retry-after` (seconds) or `retry-after-ms`.
pub fn retry_after(h: &HeaderMap) -> Option<Duration> {
    if let Some(ms) = header_f64(h, "retry-after-ms") {
        return Some(Duration::from_secs_f64(ms.max(0.0) / 1000.0));
    }
    header_f64(h, "retry-after").map(|s| Duration::from_secs_f64(s.max(0.0)))
}

/// RAII in-flight counter for a target.
pub struct InflightGuard {
    target: Arc<Target>,
    tokens: u64,
}

impl InflightGuard {
    pub fn new(target: Arc<Target>, tokens: u64) -> Self {
        target.inflight.fetch_add(1, Ordering::Relaxed);
        target.inflight_tokens.fetch_add(tokens, Ordering::Relaxed);
        Self { target, tokens }
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.target.inflight.fetch_sub(1, Ordering::Relaxed);
        self.target
            .inflight_tokens
            .fetch_sub(self.tokens, Ordering::Relaxed);
    }
}

pub struct Pool {
    pub alias: String,
    pub strategy: Strategy,
    pub max_attempts: u32,
    pub targets: Vec<Arc<Target>>,
    pub scheduler: Option<Arc<Scheduler>>,
    pub degrade_to: Option<String>,
    pub degrade_on: Vec<DegradeOn>,
    pub adaptive: Option<AdaptiveLimit>,
    pub hedge_after: Option<Duration>,
    pub cache: Option<crate::config::ModelCache>,
}

/// AIMD controller for a pool's concurrency limit.
#[derive(Debug)]
pub struct AdaptiveLimit {
    pub min: u32,
    pub max: u32,
    current: Mutex<f64>,
}

impl AdaptiveLimit {
    pub fn new(min: u32, max: u32, start: u32) -> Self {
        Self {
            min,
            max,
            current: Mutex::new(start.clamp(min, max) as f64),
        }
    }

    /// Returns the new integer limit. Overload (429/529/timeout) cuts by 30%; success adds 1/limit,
    /// i.e. about +1 per limit's worth of successful requests.
    pub fn update(&self, overload: bool) -> u32 {
        let mut c = self.current.lock();
        *c = if overload {
            (*c * 0.7).floor()
        } else {
            *c + 1.0 / c.max(1.0)
        };
        *c = c.clamp(self.min as f64, self.max as f64);
        *c as u32
    }
}

impl Pool {
    pub fn degrades_on(&self, d: DegradeOn) -> Option<&str> {
        let alias = self.degrade_to.as_deref()?;
        (self.degrade_on.is_empty() || self.degrade_on.contains(&d)).then_some(alias)
    }

    /// Conservative cost estimate: the most expensive primary-tier target.
    pub fn estimate_usd(&self, input: u64, output: u64) -> f64 {
        let tier = self.targets.iter().map(|t| t.tier).min().unwrap_or(0);
        self.targets
            .iter()
            .filter(|t| t.tier == tier)
            .filter_map(|t| t.price.map(|p| p.cost(input, 0, output)))
            .fold(0.0, f64::max)
    }

    /// Feed an attempt outcome to the adaptive limiter, if enabled.
    pub fn feedback(&self, overload: bool) {
        if let (Some(a), Some(s)) = (&self.adaptive, &self.scheduler) {
            let new = a.update(overload);
            if new != s.limit() {
                s.set_limit(new);
                metrics::gauge!("kaproxy_pool_limit", "model" => self.alias.clone())
                    .set(new as f64);
            }
        }
    }

    /// Pick the next target, skipping `tried`. Uses the lowest tier that has a healthy
    /// candidate; if nothing is healthy, falls back to any untried target.
    pub fn pick(&self, tried: &[usize], affinity: Option<u64>) -> Option<usize> {
        let now = Instant::now();
        let untried: Vec<usize> = (0..self.targets.len())
            .filter(|i| !tried.contains(i))
            .collect();
        if untried.is_empty() {
            return None;
        }
        let healthy: Vec<usize> = untried
            .iter()
            .copied()
            .filter(|&i| self.targets[i].healthy(now))
            .collect();
        let pool = if healthy.is_empty() {
            &untried
        } else {
            &healthy
        };
        let tier = pool.iter().map(|&i| self.targets[i].tier).min()?;
        let cands: Vec<usize> = pool
            .iter()
            .copied()
            .filter(|&i| self.targets[i].tier == tier)
            .collect();
        if cands.len() == 1 {
            return Some(cands[0]);
        }
        Some(match self.strategy {
            Strategy::LatencyScore => {
                let mut rng = rand::rng();
                let a = cands[rng.random_range(0..cands.len())];
                let mut b = cands[rng.random_range(0..cands.len() - 1)];
                if b == a {
                    b = cands[cands.len() - 1];
                }
                if self.targets[a].score() <= self.targets[b].score() {
                    a
                } else {
                    b
                }
            }
            Strategy::LeastInflight => *cands
                .iter()
                .min_by(|&&a, &&b| {
                    let la = (self.targets[a].inflight_tokens.load(Ordering::Relaxed) + 1) as f64
                        / self.targets[a].weight as f64;
                    let lb = (self.targets[b].inflight_tokens.load(Ordering::Relaxed) + 1) as f64
                        / self.targets[b].weight as f64;
                    la.total_cmp(&lb)
                })
                .unwrap(),
            Strategy::WeightedRoundRobin => {
                // Smooth weighted round-robin (as in nginx).
                let total: i64 = cands.iter().map(|&i| self.targets[i].weight as i64).sum();
                let mut best = cands[0];
                let mut best_val = i64::MIN;
                for &i in &cands {
                    let mut s = self.targets[i].stats.lock();
                    s.wrr_current += self.targets[i].weight as i64;
                    if s.wrr_current > best_val {
                        best_val = s.wrr_current;
                        best = i;
                    }
                }
                self.targets[best].stats.lock().wrr_current -= total;
                best
            }
            Strategy::Affinity => {
                let key = affinity.unwrap_or_else(|| rand::rng().random());
                *cands
                    .iter()
                    .max_by(|&&a, &&b| {
                        rendezvous(key, &self.targets[a])
                            .total_cmp(&rendezvous(key, &self.targets[b]))
                    })
                    .unwrap()
            }
        })
    }
}

/// Weighted rendezvous hashing score.
fn rendezvous(key: u64, t: &Target) -> f64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut h);
    t.id.hash(&mut h);
    let u = (h.finish() as f64 + 1.0) / (u64::MAX as f64 + 2.0);
    t.weight as f64 / -u.ln()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provider(name: &str) -> Arc<Provider> {
        Arc::new(Provider::new(name, ProviderKind::Openai, "http://x"))
    }

    fn pool(strategy: Strategy, spec: &[(u32, u32)]) -> Pool {
        Pool {
            alias: "m".into(),
            strategy,
            max_attempts: 3,
            targets: spec
                .iter()
                .enumerate()
                .map(|(i, &(w, tier))| {
                    Arc::new(Target::new(provider(&format!("p{i}")), "m".into(), w, tier))
                })
                .collect(),
            scheduler: None,
            degrade_to: None,
            degrade_on: vec![],
            adaptive: None,
            hedge_after: None,
            cache: None,
        }
    }

    #[test]
    fn endpoints() {
        let url = |kind, base: &str, model, stream, op| {
            Provider::new("a", kind, base).url(model, stream, op)
        };
        use ProviderKind::*;
        assert_eq!(
            url(Openai, "https://api.openai.com", "m", false, Op::Chat),
            "https://api.openai.com/v1/chat/completions"
        );
        assert_eq!(
            url(Openai, "http://vllm:8000/v1/", "m", false, Op::Chat),
            "http://vllm:8000/v1/chat/completions"
        );
        assert_eq!(
            url(
                Openai,
                "http://vllm:8000/v1",
                "m",
                false,
                Op::Path("/v1/embeddings")
            ),
            "http://vllm:8000/v1/embeddings"
        );
        assert_eq!(
            url(Anthropic, "https://api.anthropic.com", "m", true, Op::Chat),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            url(
                AzureOpenai,
                "https://x.openai.azure.com",
                "gpt4o-prod",
                false,
                Op::Chat
            ),
            "https://x.openai.azure.com/openai/deployments/gpt4o-prod/chat/completions?api-version=2024-10-21"
        );
        assert_eq!(
            url(
                AzureOpenai,
                "https://x.openai.azure.com",
                "emb",
                false,
                Op::Path("/v1/embeddings")
            ),
            "https://x.openai.azure.com/openai/deployments/emb/embeddings?api-version=2024-10-21"
        );
        assert_eq!(
            url(
                Gemini,
                "https://generativelanguage.googleapis.com",
                "gemini-3-pro",
                true,
                Op::Chat
            ),
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-3-pro:streamGenerateContent?alt=sse"
        );
        assert_eq!(
            url(
                Bedrock,
                "https://bedrock-runtime.eu-central-1.amazonaws.com",
                "anthropic.claude-v1:0",
                false,
                Op::Chat
            ),
            "https://bedrock-runtime.eu-central-1.amazonaws.com/model/anthropic.claude-v1%3A0/invoke"
        );
    }

    #[test]
    fn smooth_wrr_respects_weights() {
        let p = pool(Strategy::WeightedRoundRobin, &[(3, 0), (1, 0)]);
        let picks: Vec<usize> = (0..8).map(|_| p.pick(&[], None).unwrap()).collect();
        assert_eq!(picks.iter().filter(|&&i| i == 0).count(), 6);
    }

    #[test]
    fn tiers_and_failover_order() {
        let p = pool(Strategy::LatencyScore, &[(1, 0), (1, 1)]);
        assert_eq!(p.pick(&[], None), Some(0));
        assert_eq!(p.pick(&[0], None), Some(1));
        assert_eq!(p.pick(&[0, 1], None), None);
    }

    #[test]
    fn circuit_breaker_ejects_and_fallback_takes_over() {
        let p = pool(Strategy::LatencyScore, &[(1, 0), (1, 1)]);
        for _ in 0..FAILURE_THRESHOLD {
            p.targets[0].record_failure(None);
        }
        assert!(!p.targets[0].view().healthy);
        assert_eq!(p.pick(&[], None), Some(1));
        p.targets[0].record_success(Duration::from_millis(10));
        assert_eq!(p.pick(&[], None), Some(0));
    }

    #[test]
    fn retry_after_cools_target_immediately() {
        let p = pool(Strategy::LatencyScore, &[(1, 0), (1, 0)]);
        p.targets[0].record_failure(Some(Duration::from_secs(5)));
        for _ in 0..20 {
            assert_eq!(p.pick(&[], None), Some(1));
        }
    }

    #[test]
    fn latency_score_prefers_fast_target() {
        let p = pool(Strategy::LatencyScore, &[(1, 0), (1, 0)]);
        p.targets[0].record_success(Duration::from_millis(50));
        p.targets[1].record_success(Duration::from_millis(900));
        for _ in 0..20 {
            assert_eq!(p.pick(&[], None), Some(0));
        }
    }

    #[test]
    fn quota_headroom_lowers_preference() {
        let p = pool(Strategy::LatencyScore, &[(1, 0), (1, 0)]);
        p.targets[0].record_success(Duration::from_millis(100));
        p.targets[1].record_success(Duration::from_millis(200));
        let mut h = HeaderMap::new();
        h.insert("x-ratelimit-remaining-tokens", "1000".parse().unwrap());
        h.insert("x-ratelimit-limit-tokens", "100000".parse().unwrap());
        p.targets[0].record_quota(&h);
        assert_eq!(p.targets[0].view().quota_frac, Some(0.01));
        for _ in 0..20 {
            assert_eq!(p.pick(&[], None), Some(1));
        }
    }

    #[test]
    fn affinity_is_sticky() {
        let p = pool(Strategy::Affinity, &[(1, 0), (1, 0), (1, 0)]);
        let first = p.pick(&[], Some(42)).unwrap();
        for _ in 0..10 {
            assert_eq!(p.pick(&[], Some(42)), Some(first));
        }
    }

    #[test]
    fn aimd_cuts_and_grows() {
        let a = AdaptiveLimit::new(2, 20, 10);
        assert_eq!(a.update(true), 7);
        assert_eq!(a.update(true), 4);
        assert_eq!(a.update(true), 2);
        assert_eq!(a.update(true), 2, "never below min");
        for _ in 0..40 {
            a.update(false);
        }
        let l = a.update(false);
        assert!((8..=10).contains(&l), "grew to {l}");
    }

    #[test]
    fn parses_retry_after_and_anthropic_quota() {
        let mut h = HeaderMap::new();
        h.insert("retry-after", "2".parse().unwrap());
        assert_eq!(retry_after(&h), Some(Duration::from_secs(2)));
        h.insert(
            "anthropic-ratelimit-tokens-remaining",
            "50".parse().unwrap(),
        );
        h.insert("anthropic-ratelimit-tokens-limit", "100".parse().unwrap());
        h.insert(
            "anthropic-ratelimit-requests-remaining",
            "9".parse().unwrap(),
        );
        h.insert("anthropic-ratelimit-requests-limit", "10".parse().unwrap());
        assert_eq!(quota_fraction(Family::Anthropic, &h), Some(0.5));
    }
}
