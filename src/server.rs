//! HTTP front end and the request pipeline:
//! authenticate -> authorize -> estimate -> admit -> schedule (QoS) -> route -> translate
//! -> upstream with failover -> stream back -> settle.

use std::convert::Infallible;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use axum::Extension;
use axum::body::{Body, Bytes};
use std::collections::HashMap;

use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::StreamExt;
use metrics::{counter, histogram};
use metrics_exporter_prometheus::PrometheusHandle;
use serde_json::{Value, json};
use tracing::{Instrument, field::Empty};

use crate::adapters::{self, StreamDecoder, StreamEncoder};
use crate::auth::{AuthError, JwksCache, KeyStore, PeerIdentity, Principal};
use crate::cache::{self, Mode as CacheMode, ResponseCache};
use crate::config::ProviderKind;
use crate::config::{Class, DegradeOn, Strategy};
use crate::ir::{Family, Request, StreamEvent, Usage};
use crate::lb::{self, InflightGuard, Op, Target};
use crate::policy::RequestFacts;
use crate::qos::Permit;
use crate::ratelimit::{self, Admission, Cost, Rejection};
use crate::runtime::Runtime;
use crate::sse::{SseEvent, SseParser, frame};

pub struct AppState {
    pub runtime: ArcSwap<Runtime>,
    pub metrics: Option<PrometheusHandle>,
    /// Keys created or revoked at runtime; survives reloads.
    pub keys: KeyStore,
    pub jwks: JwksCache,
    /// Config file, for `POST /admin/reload`.
    pub config_path: Option<std::path::PathBuf>,
    /// Response cache; survives reloads (its size is fixed at startup).
    pub cache: Arc<ResponseCache>,
    /// Semantic index over cached responses; survives reloads.
    pub semantic: Arc<crate::semantic::Semantic>,
    /// Cluster link health, when cluster mode is on.
    pub cluster: std::sync::OnceLock<Arc<crate::cluster::Status>>,
}

impl AppState {
    pub fn new(rt: Runtime) -> Arc<Self> {
        Self::with(rt, KeyStore::default(), None)
    }

    pub fn with(rt: Runtime, keys: KeyStore, config_path: Option<std::path::PathBuf>) -> Arc<Self> {
        Arc::new(Self {
            cache: Arc::new(ResponseCache::new(&rt.cache_store)),
            semantic: Arc::new(crate::semantic::Semantic::new(&rt.cache_store.semantic)),
            cluster: Default::default(),
            runtime: ArcSwap::from_pointee(rt),
            metrics: crate::metrics::install(),
            keys,
            jwks: JwksCache::default(),
            config_path,
        })
    }

    pub async fn authenticate(
        &self,
        rt: &Runtime,
        headers: &HeaderMap,
        peer: Option<&PeerIdentity>,
    ) -> Result<Principal, GwError> {
        rt.auth
            .authenticate(headers, peer, &self.keys, &self.jwks)
            .await
            .map_err(|e| {
                let msg = match e {
                    AuthError::Missing => "missing API key or credentials".to_string(),
                    AuthError::Invalid(m) => m,
                };
                GwError::new(StatusCode::UNAUTHORIZED, "authentication_error", msg)
            })
    }
}

/// Re-read the config file and swap the runtime atomically. In-flight requests keep the
/// runtime they started with.
pub fn reload(s: &AppState) -> anyhow::Result<()> {
    use anyhow::Context;
    let path = s.config_path.as_ref().context("no config file to reload")?;
    let cfg = crate::config::Config::load(path)?;
    let rt = Runtime::build_from(&cfg, Some(&s.runtime.load()))?;
    s.runtime.store(Arc::new(rt));
    tracing::info!(path = %path.display(), "config reloaded");
    Ok(())
}

pub fn router(state: Arc<AppState>) -> Router {
    let limit = state.runtime.load().defaults.max_body_bytes;
    let a2a_limit = state.runtime.load().a2a.max_body_bytes;
    let a2a_card = get(crate::a2a::card);
    Router::new()
        .route("/a2a", get(crate::a2a::list))
        .route(
            "/a2a/{agent}",
            get(crate::a2a::card)
                .post(crate::a2a::post)
                .layer(DefaultBodyLimit::max(a2a_limit)),
        )
        .route("/a2a/{agent}/.well-known/agent-card.json", a2a_card.clone())
        .route("/a2a/{agent}/.well-known/agent.json", a2a_card)
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/messages", post(messages))
        .route("/mcp", post(crate::mcp::handle).get(crate::mcp::no_stream))
        .route(
            "/mcp/{server}",
            post(crate::mcp::handle).get(crate::mcp::no_stream),
        )
        .route(
            "/v1/messages/count_tokens",
            passthrough(Family::Anthropic, "/v1/messages/count_tokens"),
        )
        .route(
            "/v1/embeddings",
            passthrough(Family::Openai, "/v1/embeddings"),
        )
        .route(
            "/v1/responses",
            passthrough(Family::Openai, "/v1/responses"),
        )
        .route(
            "/v1/completions",
            passthrough(Family::Openai, "/v1/completions"),
        )
        .route("/v1beta/models/{*rest}", post(gemini))
        .route("/v1/realtime", get(crate::realtime::openai))
        .route("/ws/{method}", get(crate::realtime::gemini))
        .route("/v1/models", get(models))
        .route("/healthz", get(|| async { "ok" }))
        .route("/metrics", get(metrics_handler))
        .merge(crate::admin::routes(state.clone()))
        .layer(DefaultBodyLimit::max(limit))
        .with_state(state)
}

type Peer = Option<Extension<PeerIdentity>>;

async fn chat_completions(
    State(s): State<Arc<AppState>>,
    peer: Peer,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle(
        s,
        Family::Openai,
        Op::Chat,
        peer.map(|p| p.0),
        headers,
        body,
    )
    .await
}

async fn messages(
    State(s): State<Arc<AppState>>,
    peer: Peer,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle(
        s,
        Family::Anthropic,
        Op::Chat,
        peer.map(|p| p.0),
        headers,
        body,
    )
    .await
}

/// Same-family passthrough endpoints. Only targets speaking `family` are used.
fn passthrough(family: Family, path: &'static str) -> axum::routing::MethodRouter<Arc<AppState>> {
    post(
        move |State(s): State<Arc<AppState>>, peer: Peer, headers: HeaderMap, body: Bytes| async move {
            handle(s, family, Op::Path(path), peer.map(|p| p.0), headers, body).await
        },
    )
}

/// Gemini clients: `POST /v1beta/models/{model}:generateContent` or `:streamGenerateContent`.
/// The model and stream flag come from the path; they are put into the body for the pipeline.
async fn gemini(
    State(s): State<Arc<AppState>>,
    peer: Peer,
    Path(rest): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    mut headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some((model, method)) = rest.rsplit_once(':') else {
        return GwError::new(
            StatusCode::NOT_FOUND,
            "not_found_error",
            "expected models/{model}:{method}",
        )
        .into_response(Family::Gemini);
    };
    let stream = match method {
        "generateContent" => false,
        "streamGenerateContent" => true,
        other => {
            return GwError::new(
                StatusCode::NOT_FOUND,
                "not_found_error",
                format!("unsupported method `{other}`"),
            )
            .into_response(Family::Gemini);
        }
    };
    if let Some(k) = q.get("key")
        && let Ok(v) = HeaderValue::from_str(k)
    {
        headers.insert("x-goog-api-key", v);
    }
    let mut v: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            return GwError::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                format!("invalid JSON: {e}"),
            )
            .into_response(Family::Gemini);
        }
    };
    v["model"] = json!(model);
    v["stream"] = json!(stream);
    let body = Bytes::from(serde_json::to_vec(&v).unwrap());
    handle(
        s,
        Family::Gemini,
        Op::Chat,
        peer.map(|p| p.0),
        headers,
        body,
    )
    .await
}

async fn metrics_handler(State(s): State<Arc<AppState>>) -> Response {
    match &s.metrics {
        Some(h) => h.render().into_response(),
        None => (StatusCode::NOT_FOUND, "metrics recorder not installed").into_response(),
    }
}

/// Model catalog filtered by the caller's permissions. Anthropic-shaped when the
/// client sends `anthropic-version`, OpenAI-shaped otherwise.
async fn models(State(s): State<Arc<AppState>>, peer: Peer, headers: HeaderMap) -> Response {
    let rt = s.runtime.load_full();
    let anthropic = headers.contains_key("anthropic-version");
    let family = if anthropic {
        Family::Anthropic
    } else {
        Family::Openai
    };
    let p = match s
        .authenticate(&rt, &headers, peer.as_ref().map(|p| &p.0))
        .await
    {
        Ok(p) => p,
        Err(e) => return e.into_response(family),
    };
    let ids: Vec<&String> = rt.pools.keys().filter(|m| p.allows(m)).collect();
    if anthropic {
        Json(json!({
            "data": ids.iter().map(|id| json!({"type": "model", "id": id, "display_name": id, "created_at": "1970-01-01T00:00:00Z"})).collect::<Vec<_>>(),
            "has_more": false,
            "first_id": ids.first(),
            "last_id": ids.last(),
        }))
        .into_response()
    } else {
        Json(json!({
            "object": "list",
            "data": ids.iter().map(|id| json!({"id": id, "object": "model", "created": 0, "owned_by": "kaproxy"})).collect::<Vec<_>>(),
        }))
        .into_response()
    }
}

#[derive(Debug)]
pub struct GwError {
    pub(crate) status: StatusCode,
    pub(crate) kind: String,
    pub(crate) message: String,
    pub(crate) retry_after: Option<Duration>,
    /// Raw upstream body to pass through unchanged (same family only).
    raw: Option<Bytes>,
}

impl GwError {
    pub(crate) fn new(status: StatusCode, kind: &str, message: impl Into<String>) -> Self {
        Self {
            status,
            kind: kind.to_string(),
            message: message.into(),
            retry_after: None,
            raw: None,
        }
    }

    pub(crate) fn retry_after(mut self, d: Option<Duration>) -> Self {
        self.retry_after = d;
        self
    }

    pub(crate) fn into_response(self, family: Family) -> Response {
        let body = match self.raw {
            Some(b) => b,
            None => {
                Bytes::from(adapters::error_body(family, &self.kind, &self.message).to_string())
            }
        };
        let mut r = Response::builder()
            .status(self.status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .unwrap();
        if let Some(d) = self.retry_after {
            let secs = d.as_secs_f64().ceil().max(1.0) as u64;
            r.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(secs));
        }
        r
    }
}

pub(crate) fn kind_for_status(s: StatusCode) -> &'static str {
    match s.as_u16() {
        400 | 413 | 422 => "invalid_request_error",
        401 => "authentication_error",
        403 => "permission_error",
        404 => "not_found_error",
        429 => "rate_limit_error",
        503 | 529 => "overloaded_error",
        _ => "api_error",
    }
}

async fn handle(
    s: Arc<AppState>,
    family: Family,
    op: Op,
    peer: Option<PeerIdentity>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let span = tracing::info_span!(
        "gen_ai.request",
        otel.name = op.genai_name(),
        otel.kind = "server",
        otel.status_code = Empty,
        gen_ai.operation.name = op.genai_name(),
        gen_ai.request.model = Empty,
        gen_ai.response.model = Empty,
        gen_ai.provider.name = Empty,
        gen_ai.usage.input_tokens = Empty,
        gen_ai.usage.output_tokens = Empty,
        http.response.status_code = Empty,
        kaproxy.tenant = Empty,
        kaproxy.app = Empty,
        kaproxy.class = Empty,
        kaproxy.target = Empty,
        kaproxy.cache = Empty,
        kaproxy.queue_ms = Empty,
        kaproxy.outcome = Empty,
    );
    crate::telemetry::adopt_parent(&span, &headers);
    let r = pipeline(s, family, op, peer, headers, body)
        .instrument(span.clone())
        .await;
    match r {
        Ok(r) => {
            span.record("http.response.status_code", r.status().as_u16());
            r
        }
        Err(e) => {
            span.record("http.response.status_code", e.status.as_u16());
            span.record("otel.status_code", "ERROR");
            e.into_response(family)
        }
    }
}

/// Everything recorded once a request finishes, on success, error or client disconnect.
struct Settle {
    admission: Admission,
    usage: Usage,
    estimate: Cost,
    actual_usd: Option<f64>,
    principal: Arc<Principal>,
    alias: String,
    class: Class,
    target: String,
    outcome: &'static str,
    start: Instant,
    span: tracing::Span,
    _permit: Option<Permit>,
    _inflight: Option<InflightGuard>,
}

impl Drop for Settle {
    fn drop(&mut self) {
        let actual = if self.usage.total() > 0 {
            Cost {
                tokens: self.usage.total(),
                usd: self.actual_usd.unwrap_or(self.estimate.usd),
            }
        } else {
            self.estimate
        };
        self.admission.settle(actual);
        let p = &self.principal;
        let labels = [
            ("tenant", p.tenant.to_string()),
            ("app", p.app.to_string()),
            ("model", self.alias.clone()),
            ("class", self.class.as_str().to_string()),
        ];
        counter!(
            "kaproxy_requests_total",
            &[&labels[..], &[("outcome", self.outcome.to_string())]].concat()
        )
        .increment(1);
        counter!(
            "kaproxy_tokens_total",
            &[&labels[..], &[("kind", "input".to_string())]].concat()
        )
        .increment(self.usage.input_tokens);
        counter!(
            "kaproxy_tokens_total",
            &[&labels[..], &[("kind", "output".to_string())]].concat()
        )
        .increment(self.usage.output_tokens);
        counter!(
            "kaproxy_tokens_total",
            &[&labels[..], &[("kind", "cached_input".to_string())]].concat()
        )
        .increment(self.usage.cached_input_tokens);
        counter!("kaproxy_cost_microusd_total", &labels[..]).increment((actual.usd * 1e6) as u64);
        let dur = self.start.elapsed();
        self.span
            .record("gen_ai.usage.input_tokens", self.usage.input_tokens);
        self.span
            .record("gen_ai.usage.output_tokens", self.usage.output_tokens);
        self.span.record("kaproxy.outcome", self.outcome);
        if !self.target.is_empty() {
            self.span.record("kaproxy.target", self.target.as_str());
        }
        if self.outcome != "ok" {
            self.span.record("otel.status_code", "ERROR");
        }
        histogram!("kaproxy_request_duration_seconds", &labels[..]).record(dur.as_secs_f64());
        tracing::info!(
            tenant = %p.tenant, app = %p.app, key = %p.key_id, model = %self.alias, target = %self.target,
            class = self.class.as_str(), outcome = self.outcome,
            input_tokens = self.usage.input_tokens, output_tokens = self.usage.output_tokens,
            estimated_tokens = self.estimate.tokens, cost_usd = actual.usd, duration_ms = dur.as_millis() as u64,
            "request settled"
        );
    }
}

/// Answer from the response cache. Hits use no budget and are counted as `cache_hit`.
fn cache_hit(
    e: &cache::Entry,
    p: &Principal,
    alias: &str,
    class: Class,
    start: Instant,
    span: &tracing::Span,
    similarity: Option<f32>,
) -> Response {
    let result = if similarity.is_some() {
        "semantic_hit"
    } else {
        "hit"
    };
    counter!("kaproxy_cache_total", "model" => alias.to_string(), "result" => result).increment(1);
    counter!(
        "kaproxy_requests_total",
        "tenant" => p.tenant.to_string(), "app" => p.app.to_string(), "model" => alias.to_string(),
        "class" => class.as_str(), "outcome" => "cache_hit"
    )
    .increment(1);
    span.record(
        "kaproxy.cache",
        if similarity.is_some() {
            "semantic"
        } else {
            "hit"
        },
    );
    span.record("kaproxy.outcome", "cache_hit");
    tracing::info!(
        tenant = %p.tenant, app = %p.app, key = %p.key_id, model = %alias, target = %e.target,
        class = class.as_str(), outcome = "cache_hit", duration_ms = start.elapsed().as_millis() as u64,
        "request settled"
    );
    let mut b = Response::builder()
        .status(StatusCode::OK)
        .header(
            "x-kaproxy-cache",
            if similarity.is_some() {
                "semantic"
            } else {
                "hit"
            },
        )
        .header("x-kaproxy-class", class.as_str())
        .header("x-kaproxy-attempts", "0");
    if let Some(sim) = similarity {
        b = b.header("x-kaproxy-cache-similarity", format!("{sim:.4}"));
    }
    if let Ok(v) = HeaderValue::from_str(&e.target) {
        b = b.header("x-kaproxy-target", v);
    }
    b = if e.stream {
        b.header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
    } else {
        b.header(header::CONTENT_TYPE, "application/json")
    };
    b.body(Body::from(e.body.clone())).unwrap()
}

pub(crate) fn header_str<'a>(h: &'a HeaderMap, k: &str) -> Option<&'a str> {
    h.get(k).and_then(|v| v.to_str().ok())
}

fn affinity_key(h: &HeaderMap, p: &Principal, body: &Value) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    if let Some(k) = header_str(h, "x-kaproxy-affinity") {
        k.hash(&mut hasher);
    } else {
        // Same app + same prompt prefix -> same upstream, so provider prompt caches stay warm.
        p.app_key.hash(&mut hasher);
        body.get("system").map(|v| v.to_string()).hash(&mut hasher);
        body.get("messages")
            .and_then(|m| m.get(0))
            .map(|v| v.to_string())
            .hash(&mut hasher);
    }
    hasher.finish()
}

enum AttemptError {
    /// Try the next target.
    Retryable(GwError),
    /// Return to the client now.
    Fatal(GwError),
}

async fn pipeline(
    s: Arc<AppState>,
    family: Family,
    op: Op,
    peer: Option<PeerIdentity>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, GwError> {
    let start = Instant::now();
    let rt = s.runtime.load_full();

    // 1. Authenticate.
    let mut principal = s.authenticate(&rt, &headers, peer.as_ref()).await?;

    // 2. Parse what routing needs; keep the full value for passthrough.
    let body_v: Value = serde_json::from_slice(&body).map_err(|e| {
        GwError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            format!("invalid JSON: {e}"),
        )
    })?;
    let alias = body_v
        .get("model")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            GwError::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "missing field `model`",
            )
        })?
        .to_string();
    let stream = body_v
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let span = tracing::Span::current();
    span.record("gen_ai.request.model", alias.as_str());
    span.record("kaproxy.tenant", &*principal.tenant);
    span.record("kaproxy.app", &*principal.app);

    // 3. Authorize.
    if !principal.allows(&alias) {
        return Err(GwError::new(
            StatusCode::FORBIDDEN,
            "permission_error",
            format!(
                "app `{}` is not allowed to use model `{alias}`",
                principal.app_key
            ),
        ));
    }
    // 3b. Per-app policy (declarative limits and CEL rules), and end user from the body.
    if !principal.policy.is_empty() {
        let facts = RequestFacts::from_body(&body_v, body.len());
        if let Err(m) = principal.policy.check(&principal, &facts) {
            counter!("kaproxy_policy_denied_total", "app" => principal.app_key.to_string())
                .increment(1);
            return Err(GwError::new(StatusCode::FORBIDDEN, "permission_error", m));
        }
        if principal.end_user.is_none() {
            principal.end_user = facts.user.map(Arc::from);
        }
    } else if principal.end_user.is_none() && rt.end_user_limits.contains_key(&principal.app_key) {
        principal.end_user = body_v
            .get("user")
            .or_else(|| body_v.get("metadata").and_then(|m| m.get("user_id")))
            .and_then(Value::as_str)
            .map(Arc::from);
    }
    let principal = Arc::new(principal);
    let pool = rt.pools.get(&alias).ok_or_else(|| {
        GwError::new(
            StatusCode::NOT_FOUND,
            "not_found_error",
            format!("model `{alias}` not found"),
        )
    })?;

    // 4. QoS class and deadline. A request may lower its class, never raise it.
    let class = principal
        .class
        .lower_to(header_str(&headers, "x-kaproxy-class").and_then(Class::parse));
    let class_cfg = rt.qos.class(class);
    span.record("kaproxy.class", class.as_str());

    // 4b. Response cache: an exact repeat of a cacheable request is answered from memory,
    //     without admission or an upstream call.
    let cache_sink = match &pool.cache {
        Some(c) if !stream || c.streams => {
            let mode = CacheMode::from_headers(&headers);
            let key = (mode != CacheMode::Bypass)
                .then(|| ResponseCache::key(c, &principal, &alias, op.shape(family), &body_v));
            if mode == CacheMode::Use
                && let Some(k) = &key
            {
                if let Some(e) = s.cache.get(k) {
                    return Ok(cache_hit(&e, &principal, &alias, class, start, &span, None));
                }
                counter!("kaproxy_cache_total", "model" => alias.clone(), "result" => "miss")
                    .increment(1);
            }
            // 4c. Semantic cache (opt-in): embed the prompt and look for a close enough entry.
            let mut pending = None;
            if let Some(sc) = &c.semantic
                && key.is_some()
                && op == Op::Chat
                && let Some((text, part)) = crate::semantic::split(
                    ResponseCache::scope_id(c, &principal),
                    sc.embed,
                    &alias,
                    family,
                    &body_v,
                    sc.max_input_bytes,
                )
            {
                match embed(&rt, sc, &text).await {
                    Ok(vec) => {
                        if mode == CacheMode::Use {
                            if let Some((k, sim)) =
                                s.semantic.index.lookup(&part, &vec, sc.threshold)
                                && let Some(e) = s.semantic.resolve(&s.cache, &part, &k).await
                            {
                                return Ok(cache_hit(
                                    &e,
                                    &principal,
                                    &alias,
                                    class,
                                    start,
                                    &span,
                                    Some(sim),
                                ));
                            }
                            counter!("kaproxy_cache_total", "model" => alias.clone(), "result" => "semantic_miss")
                                .increment(1);
                        }
                        pending = Some(crate::semantic::Pending {
                            sem: s.semantic.clone(),
                            part,
                            vec,
                        });
                    }
                    Err(e) => {
                        counter!("kaproxy_cache_total", "model" => alias.clone(), "result" => "semantic_error")
                            .increment(1);
                        tracing::warn!(model = %alias, error = %e, "semantic cache: embedding failed; treating as a miss");
                    }
                }
            }
            key.map(|key| cache::Sink {
                cache: s.cache.clone(),
                key,
                ttl: c.ttl,
                semantic: pending,
            })
        }
        _ => None,
    };
    let cache_header = if pool.cache.is_some() {
        Some(if cache_sink.is_some() {
            "miss"
        } else {
            "bypass"
        })
    } else {
        None
    };
    span.record("kaproxy.cache", cache_header.unwrap_or("off"));
    let max_wait = header_str(&headers, "x-kaproxy-deadline-ms")
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(class_cfg.max_queue_ms, |d| d.min(class_cfg.max_queue_ms));
    let deadline = start + Duration::from_millis(max_wait);

    // 5. Estimate cost: ~4 bytes per input token plus the output budget, priced at the
    //    pool's most expensive primary target.
    let max_out = body_v
        .get("max_tokens")
        .or_else(|| body_v.get("max_completion_tokens"))
        .or_else(|| body_v.get("max_output_tokens"))
        .or_else(|| {
            body_v
                .get("generationConfig")
                .and_then(|g| g.get("maxOutputTokens"))
        })
        .and_then(Value::as_u64)
        .unwrap_or(match op {
            // Input-only endpoints produce no output tokens.
            Op::Path("/v1/embeddings") | Op::Path("/v1/messages/count_tokens") => 0,
            _ => rt.defaults.estimate_max_tokens,
        });
    let est_in = body.len() as u64 / 4;
    let mut pool = pool;
    let mut alias = alias;
    let mut degraded_from: Option<String> = None;
    let mut cost = Cost {
        tokens: est_in + max_out,
        usd: pool.estimate_usd(est_in, max_out),
    };

    // 6. Admission: tenant and app buckets, dollar budgets, concurrency. Waits for refill
    //    if the deadline allows; degrades to a cheaper alias when the budget is short.
    let limiters = rt.limiters_for(&principal);
    let admission = loop {
        match ratelimit::admit(&limiters, cost, deadline).await {
            Ok(a) => break a,
            Err(Rejection::Budget(w)) => {
                if degraded_from.is_none()
                    && let Some(to) = pool.degrades_on(DegradeOn::Budget)
                    && let Some(p2) = rt.pools.get(to)
                {
                    counter!("kaproxy_degraded_total", "model" => alias.clone(), "reason" => "budget").increment(1);
                    degraded_from = Some(std::mem::replace(&mut alias, to.to_string()));
                    pool = p2;
                    cost.usd = pool.estimate_usd(est_in, max_out);
                    continue;
                }
                counter!("kaproxy_admission_rejected_total", "reason" => "budget").increment(1);
                return Err(GwError::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limit_error",
                    format!("dollar budget for `{}` exhausted", principal.app_key),
                )
                .retry_after(Some(w)));
            }
            Err(Rejection::Rate(w)) => {
                counter!("kaproxy_admission_rejected_total", "reason" => "rate").increment(1);
                return Err(GwError::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limit_error",
                    format!(
                        "token or request budget for `{}` exhausted",
                        principal.app_key
                    ),
                )
                .retry_after(Some(w)));
            }
            Err(Rejection::Concurrency) => {
                counter!("kaproxy_admission_rejected_total", "reason" => "concurrency")
                    .increment(1);
                return Err(GwError::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limit_error",
                    format!("too many concurrent requests for `{}`", principal.app_key),
                )
                .retry_after(Some(Duration::from_secs(1))));
            }
        }
    };

    // 7. Scheduling: take a free slot, degrade to an alias with a free slot, or queue by class.
    let queue_start = Instant::now();
    let mut permit = None;
    if let Some(sched) = &pool.scheduler {
        permit = sched.try_acquire();
        if permit.is_none()
            && degraded_from.is_none()
            && let Some(to) = pool.degrades_on(DegradeOn::Saturated)
            && let Some(p2) = rt.pools.get(to)
        {
            let p2_permit = match &p2.scheduler {
                Some(s2) => s2.try_acquire().map(Some),
                None => Some(None),
            };
            if let Some(p2_permit) = p2_permit {
                counter!("kaproxy_degraded_total", "model" => alias.clone(), "reason" => "saturated").increment(1);
                degraded_from = Some(std::mem::replace(&mut alias, to.to_string()));
                pool = p2;
                permit = p2_permit;
            }
        }
        if permit.is_none()
            && let Some(sched) = &pool.scheduler
        {
            permit = Some(
                sched
                    .acquire(class, &principal.app_key, cost.tokens, deadline)
                    .await
                    .map_err(|_| {
                        counter!("kaproxy_queue_timeouts_total", "class" => class.as_str())
                            .increment(1);
                        GwError::new(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "overloaded_error",
                            format!(
                                "model `{alias}` is saturated and the {} queue deadline passed",
                                class.as_str()
                            ),
                        )
                        .retry_after(Some(Duration::from_secs(1)))
                    })?,
            );
        }
    }
    let queue_wait = queue_start.elapsed();
    histogram!("kaproxy_queue_wait_seconds", "class" => class.as_str())
        .record(queue_wait.as_secs_f64());
    span.record("kaproxy.queue_ms", queue_wait.as_millis() as u64);
    // A degraded answer is not stored under the alias the client asked for.
    let cache_sink = cache_sink.filter(|_| degraded_from.is_none());
    let mut cache_sink = cache_sink;

    let mut settle = Settle {
        admission,
        usage: Usage::default(),
        estimate: cost,
        actual_usd: None,
        principal: principal.clone(),
        alias: alias.clone(),
        class,
        target: String::new(),
        outcome: "error",
        start,
        span: span.clone(),
        _permit: permit,
        _inflight: None,
    };

    let affinity =
        (pool.strategy == Strategy::Affinity).then(|| affinity_key(&headers, &principal, &body_v));
    let client_include_usage = body_v
        .get("stream_options")
        .and_then(|o| o.get("include_usage"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let ctx = BodyCtx {
        family,
        op,
        body: &body_v,
        stream,
        client_include_usage,
        anthropic_max_tokens: rt.defaults.anthropic_max_tokens,
    };
    let mut ir: Option<Request> = None;
    // Targets that cannot serve this endpoint are excluded up front (passthrough endpoints
    // need a same-family target; Bedrock and Gemini only serve chat).
    let mut tried: Vec<usize> = (0..pool.targets.len())
        .filter(|&i| {
            let p = &pool.targets[i].provider;
            !p.supports(op) || (matches!(op, Op::Path(_)) && p.family != family)
        })
        .collect();
    let excluded = tried.len();
    if excluded == pool.targets.len() {
        return Err(GwError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            format!("model `{alias}` has no target that supports this endpoint"),
        ));
    }
    let mut last_err = None;
    let attempts = pool.max_attempts as usize + excluded;
    let hedge = pool.hedge_after.filter(|_| class == Class::Interactive);

    // 8. Route with failover. Retries happen only before the first byte reaches the client.
    while tried.len() < attempts {
        let Some(idx) = pool.pick(&tried, affinity) else {
            break;
        };
        tried.push(idx);
        let target = pool.targets[idx].clone();
        let up_body = ctx.build(&target, &mut ir)?;
        let first = attempt(
            &target,
            &headers,
            up_body,
            target.provider.family == family,
            stream,
            family,
            op,
        );

        let (target, result) = match hedge {
            Some(h) if tried.len() < attempts => {
                tokio::pin!(first);
                tokio::select! {
                    r = &mut first => (target.clone(), r),
                    _ = tokio::time::sleep(h) => match pool.pick(&tried, affinity) {
                        None => (target.clone(), first.await),
                        Some(i2) => {
                            tried.push(i2);
                            let t2 = pool.targets[i2].clone();
                            let b2 = ctx.build(&t2, &mut ir)?;
                            counter!("kaproxy_hedged_total", "model" => alias.clone()).increment(1);
                            let second = attempt(&t2, &headers, b2, t2.provider.family == family, stream, family, op);
                            tokio::pin!(second);
                            tokio::select! {
                                r = &mut first => match r {
                                    Ok(_) | Err(AttemptError::Fatal(_)) => (target.clone(), r),
                                    Err(AttemptError::Retryable(e)) => {
                                        tracing::warn!(error = %e.message, "hedged attempt failed");
                                        (t2.clone(), second.await)
                                    }
                                },
                                r = &mut second => match r {
                                    Ok(_) | Err(AttemptError::Fatal(_)) => (t2.clone(), r),
                                    Err(AttemptError::Retryable(e)) => {
                                        tracing::warn!(error = %e.message, "hedged attempt failed");
                                        (target.clone(), first.await)
                                    }
                                },
                            }
                        }
                    },
                }
            }
            _ => (target.clone(), first.await),
        };

        match result {
            Ok(ok) => {
                pool.feedback(false);
                counter!("kaproxy_upstream_attempts_total", "target" => target.id.clone(), "result" => "ok").increment(1);
                settle.target = target.id.clone();
                settle._inflight = Some(ok.inflight);
                span.record("gen_ai.provider.name", target.provider.kind.genai_name());
                span.record("gen_ai.response.model", target.model.as_str());
                let same = target.provider.family == family;
                let mut resp = match ok.kind {
                    OkKind::Full { body, usage } => {
                        if let Some(sink) = cache_sink.take()
                            && sink.store(body.clone(), false, &target.id)
                        {
                            counter!("kaproxy_cache_total", "model" => alias.clone(), "result" => "store").increment(1);
                        }
                        settle.usage = usage;
                        settle.actual_usd = Some(target.cost(&usage));
                        settle.outcome = "ok";
                        drop(settle);
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(body))
                            .unwrap()
                    }
                    OkKind::Stream { first, rest, ttft } => {
                        histogram!("kaproxy_ttft_seconds", "target" => target.id.clone())
                            .record(ttft.as_secs_f64());
                        let st = StreamState::new(
                            family,
                            &target.provider,
                            same,
                            &alias,
                            client_include_usage,
                            op,
                        );
                        let idle = Duration::from_millis(target.provider.timeouts.idle_ms);
                        let body = stream_body(
                            st,
                            settle,
                            target.clone(),
                            first,
                            rest,
                            idle,
                            cache_sink.take(),
                        );
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "text/event-stream")
                            .header(header::CACHE_CONTROL, "no-cache")
                            .body(body)
                            .unwrap()
                    }
                };
                let h = resp.headers_mut();
                h.insert(
                    "x-kaproxy-target",
                    HeaderValue::from_str(&target.id).unwrap_or(HeaderValue::from_static("?")),
                );
                h.insert(
                    "x-kaproxy-attempts",
                    HeaderValue::from(tried.len() - excluded),
                );
                h.insert("x-kaproxy-class", HeaderValue::from_static(class.as_str()));
                h.insert(
                    "x-kaproxy-queue-ms",
                    HeaderValue::from(queue_wait.as_millis() as u64),
                );
                if let Some(from) = &degraded_from
                    && let Ok(v) = HeaderValue::from_str(&format!("{from} -> {alias}"))
                {
                    h.insert("x-kaproxy-degraded", v);
                }
                if let Some(c) = cache_header {
                    h.insert("x-kaproxy-cache", HeaderValue::from_static(c));
                }
                return Ok(resp);
            }
            Err(AttemptError::Retryable(e)) => {
                let overload = matches!(e.status.as_u16(), 429 | 503 | 504 | 529);
                pool.feedback(overload);
                counter!("kaproxy_upstream_attempts_total", "target" => target.id.clone(), "result" => "retry").increment(1);
                tracing::warn!(target = %target.id, status = %e.status, error = %e.message, "upstream attempt failed");
                last_err = Some(e);
            }
            Err(AttemptError::Fatal(e)) => {
                counter!("kaproxy_upstream_attempts_total", "target" => target.id.clone(), "result" => "client_error").increment(1);
                settle.target = target.id.clone();
                settle.outcome = "upstream_client_error";
                return Err(e);
            }
        }
    }

    settle.outcome = "upstream_failed";
    Err(match last_err {
        Some(mut e) => {
            if e.status.is_server_error() || e.status == StatusCode::REQUEST_TIMEOUT {
                e.message = format!(
                    "all upstream attempts for `{alias}` failed; last error: {}",
                    e.message
                );
                e.status = StatusCode::BAD_GATEWAY;
                e.kind = "api_error".into();
                e.raw = None;
            }
            e
        }
        None => GwError::new(
            StatusCode::BAD_GATEWAY,
            "api_error",
            format!("no upstream available for `{alias}`"),
        ),
    })
}

/// Embed `text` with the semantic cache's embedding alias, with failover across its targets
/// and an overall deadline. Returns a unit vector.
async fn embed(
    rt: &Runtime,
    sc: &crate::config::SemanticCache,
    text: &str,
) -> Result<Vec<f32>, String> {
    let started = Instant::now();
    let deadline = tokio::time::Instant::from_std(started + Duration::from_millis(sc.timeout_ms));
    let pool = rt
        .pools
        .get(&sc.embedding_model)
        .ok_or_else(|| format!("unknown embedding model `{}`", sc.embedding_model))?;
    let op = Op::Path("/v1/embeddings");
    let mut tried: Vec<usize> = (0..pool.targets.len())
        .filter(|&i| {
            let p = &pool.targets[i].provider;
            !p.supports(op) || p.family != Family::Openai
        })
        .collect();
    let excluded = tried.len();
    let attempts = pool.max_attempts as usize + excluded;
    let mut last = format!(
        "`{}` has no OpenAI-compatible embeddings target",
        sc.embedding_model
    );
    let none = HeaderMap::new();
    while tried.len() < attempts {
        let Some(idx) = pool.pick(&tried, None) else {
            break;
        };
        tried.push(idx);
        let target = &pool.targets[idx];
        let body = json!({"model": target.model, "input": text});
        let r = tokio::time::timeout_at(
            deadline,
            attempt(target, &none, body, true, false, Family::Openai, op),
        )
        .await;
        match r {
            Err(_) => {
                last = format!("timed out after {} ms", sc.timeout_ms);
                break;
            }
            Ok(Ok(AttemptOk {
                kind: OkKind::Full { body, .. },
                ..
            })) => {
                histogram!("kaproxy_semantic_embed_seconds", "model" => sc.embedding_model.clone())
                    .record(started.elapsed().as_secs_f64());
                let v: Value = serde_json::from_slice(&body).map_err(|e| e.to_string())?;
                let mut vec: Vec<f32> = v
                    .pointer("/data/0/embedding")
                    .and_then(Value::as_array)
                    .ok_or("embedding response has no data[0].embedding")?
                    .iter()
                    .map(|x| x.as_f64().unwrap_or(0.0) as f32)
                    .collect();
                if !crate::semantic::normalize(&mut vec) {
                    return Err("embedding is empty or zero".into());
                }
                return Ok(vec);
            }
            Ok(Ok(_)) => last = "unexpected streamed embedding response".into(),
            Ok(Err(AttemptError::Retryable(e))) => last = e.message,
            Ok(Err(AttemptError::Fatal(e))) => return Err(e.message),
        }
    }
    Err(last)
}

/// Everything needed to build an upstream body for any target.
struct BodyCtx<'a> {
    family: Family,
    op: Op,
    body: &'a Value,
    stream: bool,
    client_include_usage: bool,
    anthropic_max_tokens: u64,
}

impl BodyCtx<'_> {
    fn build(&self, target: &Target, ir: &mut Option<Request>) -> Result<Value, GwError> {
        if target.provider.family == self.family {
            let mut b = self.body.clone();
            b["model"] = json!(target.model);
            if self.stream
                && self.op == Op::Chat
                && self.family == Family::Openai
                && !self.client_include_usage
            {
                // Ask for usage so admission can reconcile; the usage chunk is stripped on the way back.
                b["stream_options"] = json!({"include_usage": true});
            }
            return Ok(b);
        }
        if ir.is_none() {
            let decoded = adapters::decode_request(self.family, self.body)
                .map_err(|e| GwError::new(StatusCode::BAD_REQUEST, "invalid_request_error", e))?;
            if !decoded.dropped.is_empty() {
                tracing::debug!(dropped = ?decoded.dropped, "fields dropped in translation");
            }
            *ir = Some(decoded);
        }
        Ok(adapters::encode_request(
            target.provider.family,
            ir.as_ref().unwrap(),
            &target.model,
            self.anthropic_max_tokens,
        ))
    }
}

enum OkKind {
    Full {
        body: Bytes,
        usage: Usage,
    },
    Stream {
        first: Bytes,
        rest: futures::stream::BoxStream<'static, reqwest::Result<Bytes>>,
        ttft: Duration,
    },
}

struct AttemptOk {
    kind: OkKind,
    inflight: InflightGuard,
}

fn upstream_error(
    target_family: Family,
    client_family: Family,
    status: StatusCode,
    body: &[u8],
) -> GwError {
    let v: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let msg = adapters::error_message(&v)
        .unwrap_or_else(|| String::from_utf8_lossy(body).chars().take(500).collect());
    let mut e = GwError::new(status, kind_for_status(status), format!("upstream: {msg}"));
    if target_family == client_family && v.is_object() {
        e.raw = Some(Bytes::copy_from_slice(body));
    }
    e
}

/// Build the HTTP request for one target: URL, provider auth, and per-provider body tweaks.
fn upstream_request(
    target: &Target,
    client_headers: &HeaderMap,
    mut body: Value,
    same: bool,
    stream: bool,
    op: Op,
    gcp_token: Option<reqwest::header::HeaderValue>,
) -> Result<reqwest::RequestBuilder, GwError> {
    let p = &target.provider;
    let url = p.url(&target.model, stream, op);
    let beta = same
        .then(|| header_str(client_headers, "anthropic-beta"))
        .flatten();
    match p.kind {
        ProviderKind::Gemini | ProviderKind::Vertex => {
            if let Some(o) = body.as_object_mut() {
                o.remove("model");
                o.remove("stream");
            }
        }
        ProviderKind::VertexAnthropic => {
            if let Some(o) = body.as_object_mut() {
                o.remove("model");
                o.insert("anthropic_version".into(), json!("vertex-2023-10-16"));
            }
        }
        ProviderKind::Bedrock => {
            if let Some(o) = body.as_object_mut() {
                o.remove("model");
                o.remove("stream");
                o.insert("anthropic_version".into(), json!("bedrock-2023-05-31"));
                if let Some(b) = beta {
                    o.insert(
                        "anthropic_beta".into(),
                        json!(b.split(',').map(str::trim).collect::<Vec<_>>()),
                    );
                }
            }
        }
        _ => {}
    }
    let bytes = serde_json::to_vec(&body).unwrap();
    let mut rb = p
        .client
        .post(&url)
        .header(header::CONTENT_TYPE, "application/json");
    match p.kind {
        ProviderKind::Openai => {
            if let Some(k) = &p.api_key {
                rb = rb.bearer_auth(k);
            }
        }
        ProviderKind::AzureOpenai => {
            if let Some(k) = &p.api_key {
                rb = rb.header("api-key", k);
            }
        }
        ProviderKind::Gemini => {
            if let Some(k) = &p.api_key {
                rb = rb.header("x-goog-api-key", k);
            }
        }
        ProviderKind::Vertex | ProviderKind::VertexAnthropic => {
            match gcp_token {
                Some(t) => rb = rb.header(header::AUTHORIZATION, t),
                None => {
                    if let Some(k) = &p.api_key {
                        rb = rb.header("x-goog-api-key", k);
                    }
                }
            }
            if let Some(b) = beta
                && p.kind == ProviderKind::VertexAnthropic
            {
                rb = rb.header("anthropic-beta", b);
            }
        }
        ProviderKind::Anthropic => {
            if let Some(k) = &p.api_key {
                rb = rb.header("x-api-key", k);
            }
            let version = same
                .then(|| header_str(client_headers, "anthropic-version"))
                .flatten()
                .unwrap_or("2023-06-01");
            rb = rb.header("anthropic-version", version);
            if let Some(b) = beta {
                rb = rb.header("anthropic-beta", b);
            }
        }
        ProviderKind::Bedrock => {
            let creds = p.aws.as_ref().ok_or_else(|| {
                GwError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "api_error",
                    "bedrock provider without AWS credentials",
                )
            })?;
            let parsed = reqwest::Url::parse(&url).map_err(|e| {
                GwError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "api_error",
                    e.to_string(),
                )
            })?;
            let host = match parsed.port() {
                Some(port) => format!("{}:{port}", parsed.host_str().unwrap_or("")),
                None => parsed.host_str().unwrap_or("").to_string(),
            };
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let (amz_date, date) = crate::aws::amz_dates(now);
            let mut signed = vec![
                ("content-type".to_string(), "application/json".to_string()),
                ("host".to_string(), host),
                ("x-amz-date".to_string(), amz_date.clone()),
            ];
            if let Some(t) = &creds.session_token {
                signed.push(("x-amz-security-token".to_string(), t.clone()));
            }
            let auth = crate::aws::sign(
                creds,
                "bedrock",
                "POST",
                parsed.path(),
                "",
                &signed,
                &bytes,
                &amz_date,
                &date,
            );
            rb = rb
                .header("x-amz-date", amz_date)
                .header(header::AUTHORIZATION, auth);
            if let Some(t) = &creds.session_token {
                rb = rb.header("x-amz-security-token", t);
            }
            if stream {
                rb = rb.header(header::ACCEPT, "application/vnd.amazon.eventstream");
            }
        }
    }
    for (k, v) in &p.headers {
        rb = rb.header(k, v);
    }
    if crate::telemetry::enabled() {
        let mut h = reqwest::header::HeaderMap::new();
        crate::telemetry::inject(&tracing::Span::current(), &mut h);
        rb = rb.headers(h);
    }
    Ok(rb.body(bytes))
}

/// One upstream attempt inside a client span (connect to first byte, or the full body).
async fn attempt(
    target: &Arc<Target>,
    client_headers: &HeaderMap,
    up_body: Value,
    same: bool,
    stream: bool,
    client_family: Family,
    op: Op,
) -> Result<AttemptOk, AttemptError> {
    let span = tracing::info_span!(
        "gen_ai.upstream",
        otel.name = format!("{} {}", op.genai_name(), target.model),
        otel.kind = "client",
        otel.status_code = Empty,
        gen_ai.operation.name = op.genai_name(),
        gen_ai.provider.name = target.provider.kind.genai_name(),
        gen_ai.request.model = target.model.as_str(),
        kaproxy.target = target.id.as_str(),
        http.response.status_code = Empty,
    );
    let r = attempt_inner(
        target,
        client_headers,
        up_body,
        same,
        stream,
        client_family,
        op,
    )
    .instrument(span.clone())
    .await;
    match &r {
        Ok(_) => {
            span.record("http.response.status_code", 200);
        }
        Err(AttemptError::Retryable(e) | AttemptError::Fatal(e)) => {
            span.record("http.response.status_code", e.status.as_u16());
            span.record("otel.status_code", "ERROR");
        }
    }
    r
}

async fn attempt_inner(
    target: &Arc<Target>,
    client_headers: &HeaderMap,
    up_body: Value,
    same: bool,
    stream: bool,
    client_family: Family,
    op: Op,
) -> Result<AttemptOk, AttemptError> {
    let p = &target.provider;
    let tm = &p.timeouts;
    let inflight = InflightGuard::new(target.clone(), 0);
    let gcp_token = match &p.gcp {
        // Cached: one atomic load. Only a cold or expired cache waits for the token endpoint.
        Some(auth) => match auth.header().await {
            Ok(t) => Some(t),
            Err(e) => {
                target.record_failure(None);
                return Err(AttemptError::Retryable(GwError::new(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    format!("{}: {e}", target.id),
                )));
            }
        },
        None => None,
    };
    let rb = match upstream_request(target, client_headers, up_body, same, stream, op, gcp_token) {
        Ok(rb) => rb,
        Err(e) => return Err(AttemptError::Fatal(e)),
    };

    let started = Instant::now();
    let first_deadline =
        started + Duration::from_millis(if stream { tm.ttft_ms } else { tm.request_ms });
    let retry = |e: GwError| AttemptError::Retryable(e);

    let resp = match tokio::time::timeout_at(first_deadline.into(), rb.send()).await {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => {
            target.record_failure(None);
            return Err(retry(GwError::new(
                StatusCode::BAD_GATEWAY,
                "api_error",
                format!("connect to {}: {e}", target.id),
            )));
        }
        Err(_) => {
            target.record_failure(None);
            return Err(retry(GwError::new(
                StatusCode::GATEWAY_TIMEOUT,
                "api_error",
                format!("{} timed out", target.id),
            )));
        }
    };
    target.record_quota(resp.headers());
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);

    if !status.is_success() {
        let ra = lb::retry_after(resp.headers());
        let body = tokio::time::timeout(Duration::from_secs(10), resp.bytes())
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default();
        let e = upstream_error(p.family, client_family, status, &body).retry_after(ra);
        // Failover on overload, server errors and target misconfiguration; return client errors as-is.
        let failover = matches!(status.as_u16(), 401 | 403 | 404 | 408 | 409 | 429)
            || status.is_server_error();
        if failover {
            target.record_failure(ra);
            return Err(retry(e));
        }
        return Err(AttemptError::Fatal(e));
    }

    if !stream {
        let bytes = match tokio::time::timeout_at(first_deadline.into(), resp.bytes()).await {
            Ok(Ok(b)) => b,
            _ => {
                target.record_failure(None);
                return Err(retry(GwError::new(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    format!("{} body read failed", target.id),
                )));
            }
        };
        let v: Value = match serde_json::from_slice(&bytes) {
            Ok(v) => v,
            Err(_) => {
                target.record_failure(None);
                return Err(retry(GwError::new(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    format!("{} returned invalid JSON", target.id),
                )));
            }
        };
        target.record_success(started.elapsed());
        let usage = match op {
            Op::Chat => adapters::usage_from_response(p.family, &v),
            Op::Path(_) => generic_usage(&v),
        };
        let body = if same {
            bytes
        } else {
            let r = adapters::decode_response(p.family, &v)
                .map_err(|e| retry(GwError::new(StatusCode::BAD_GATEWAY, "api_error", e)))?;
            Bytes::from(adapters::encode_response(client_family, &r, &target.model).to_string())
        };
        return Ok(AttemptOk {
            kind: OkKind::Full { body, usage },
            inflight,
        });
    }

    // Streaming: wait for the first body chunk before committing to this target.
    let mut rest = resp.bytes_stream().boxed();
    let first = match tokio::time::timeout_at(first_deadline.into(), rest.next()).await {
        Ok(Some(Ok(b))) => b,
        Ok(_) => {
            target.record_failure(None);
            return Err(retry(GwError::new(
                StatusCode::BAD_GATEWAY,
                "api_error",
                format!("{} closed the stream early", target.id),
            )));
        }
        Err(_) => {
            target.record_failure(None);
            return Err(retry(GwError::new(
                StatusCode::GATEWAY_TIMEOUT,
                "api_error",
                format!("{} time-to-first-token timeout", target.id),
            )));
        }
    };
    let ttft = started.elapsed();
    target.record_success(ttft);
    Ok(AttemptOk {
        kind: OkKind::Stream { first, rest, ttft },
        inflight,
    })
}

/// Per-stream translation / tap state.
enum Framing {
    Sse(SseParser),
    AwsEventStream(crate::aws::EventStreamParser),
}

struct StreamState {
    client: Family,
    passthrough: bool,
    /// Passthrough endpoint: read usage generically (`usage` or `response.usage`).
    generic_usage: bool,
    strip_usage_chunk: bool,
    parser: Framing,
    decoder: StreamDecoder,
    encoder: Option<StreamEncoder>,
    usage: Usage,
    saw_done: bool,
    saw_error: bool,
}

impl StreamState {
    fn new(
        client: Family,
        upstream: &crate::lb::Provider,
        passthrough: bool,
        model: &str,
        include_usage: bool,
        op: Op,
    ) -> Self {
        Self {
            client,
            passthrough,
            generic_usage: matches!(op, Op::Path(_)),
            strip_usage_chunk: passthrough
                && op == Op::Chat
                && client == Family::Openai
                && !include_usage,
            parser: if upstream.kind == ProviderKind::Bedrock {
                Framing::AwsEventStream(crate::aws::EventStreamParser::new())
            } else {
                Framing::Sse(SseParser::new())
            },
            decoder: StreamDecoder::new(upstream.family),
            encoder: (!passthrough).then(|| StreamEncoder::new(client, model, include_usage)),
            usage: Usage::default(),
            saw_done: false,
            saw_error: false,
        }
    }

    fn on_event(&mut self, ev: SseEvent, out: &mut Vec<Bytes>) {
        if self.generic_usage {
            if ev.data.contains("usage")
                && let Ok(v) = serde_json::from_str::<Value>(&ev.data)
            {
                self.usage.merge(&generic_usage(&v));
            }
            out.push(frame(ev.event.as_deref(), &ev.data));
            return;
        }
        let events = self.decoder.feed(&ev);
        for e in &events {
            match e {
                StreamEvent::Usage(u) => self.usage.merge(u),
                StreamEvent::Done => self.saw_done = true,
                StreamEvent::Error { .. } => self.saw_error = true,
                _ => {}
            }
        }
        if self.passthrough {
            if self.strip_usage_chunk && is_usage_only_chunk(&ev.data) {
                return;
            }
            out.push(frame(ev.event.as_deref(), &ev.data));
        } else if let Some(enc) = self.encoder.as_mut() {
            for e in events {
                out.extend(enc.encode(e));
            }
        }
    }

    fn feed(&mut self, chunk: &[u8]) -> Vec<Bytes> {
        let mut out = Vec::new();
        let evs = match &mut self.parser {
            Framing::Sse(p) => p.feed(chunk),
            Framing::AwsEventStream(p) => p.feed(chunk),
        };
        for ev in evs {
            self.on_event(ev, &mut out);
        }
        out
    }

    fn finish(&mut self) -> Vec<Bytes> {
        let mut out = Vec::new();
        let evs = match &mut self.parser {
            Framing::Sse(p) => p.finish(),
            Framing::AwsEventStream(_) => vec![],
        };
        for ev in evs {
            self.on_event(ev, &mut out);
        }
        if !self.saw_done
            && !self.saw_error
            && let Some(enc) = self.encoder.as_mut()
        {
            out.extend(enc.encode(StreamEvent::Done));
        }
        out
    }

    fn error(&mut self, kind: &str, message: &str) -> Vec<Bytes> {
        self.saw_error = true;
        match self.encoder.as_mut() {
            Some(enc) => enc.encode(StreamEvent::Error {
                kind: kind.into(),
                message: message.into(),
            }),
            None => {
                let body = adapters::error_body(self.client, kind, message).to_string();
                match self.client {
                    Family::Openai | Family::Gemini => vec![frame(None, &body)],
                    Family::Anthropic => vec![frame(Some("error"), &body)],
                }
            }
        }
    }
}

/// Usage from any OpenAI-style body: `usage` or `response.usage`, with either
/// prompt/completion or input/output token names.
pub fn generic_usage(v: &Value) -> Usage {
    let u = match v
        .get("usage")
        .filter(|u| u.is_object())
        .or_else(|| v.get("response").and_then(|r| r.get("usage")))
    {
        Some(u) if u.is_object() => u,
        _ => return Usage::default(),
    };
    let g = |a: &str, b: &str| {
        u.get(a)
            .or_else(|| u.get(b))
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };
    Usage {
        input_tokens: g("prompt_tokens", "input_tokens"),
        output_tokens: g("completion_tokens", "output_tokens"),
        cached_input_tokens: u
            .get("prompt_tokens_details")
            .or_else(|| u.get("input_tokens_details"))
            .and_then(|d| d.get("cached_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0),
    }
}

fn is_usage_only_chunk(data: &str) -> bool {
    if !data.contains("\"usage\"") {
        return false;
    }
    serde_json::from_str::<Value>(data).is_ok_and(|v| {
        v.get("choices")
            .and_then(Value::as_array)
            .is_some_and(|c| c.is_empty())
            && v.get("usage").is_some_and(|u| !u.is_null())
    })
}

fn stream_body(
    mut st: StreamState,
    mut settle: Settle,
    target: Arc<Target>,
    first: Bytes,
    mut rest: futures::stream::BoxStream<'static, reqwest::Result<Bytes>>,
    idle: Duration,
    cache_sink: Option<cache::Sink>,
) -> Body {
    // Bytes sent to the client, kept only while caching this stream is still possible.
    let mut kept: Option<Vec<u8>> = cache_sink.as_ref().map(|_| Vec::new());
    let max_keep = cache_sink.as_ref().map_or(0, |s| s.cache.max_entry());
    macro_rules! keep {
        ($b:expr) => {
            if let Some(k) = kept.as_mut() {
                if k.len() + $b.len() > max_keep {
                    kept = None;
                } else {
                    k.extend_from_slice(&$b);
                }
            }
        };
    }
    // If the client goes away, the stream is dropped and this outcome is recorded.
    settle.outcome = "client_disconnected";
    let s = async_stream::stream! {
        for b in st.feed(&first) {
            keep!(b);
            yield Ok::<Bytes, Infallible>(b);
        }
        let mut failed = false;
        loop {
            match tokio::time::timeout(idle, rest.next()).await {
                Ok(Some(Ok(chunk))) => {
                    for b in st.feed(&chunk) {
                        keep!(b);
                        yield Ok(b);
                    }
                }
                Ok(None) => break,
                Ok(Some(Err(e))) => {
                    // After the first byte, failover is unsafe: end with a clean error event.
                    for b in st.error("api_error", &format!("upstream stream broke: {e}")) {
                        yield Ok(b);
                    }
                    failed = true;
                    break;
                }
                Err(_) => {
                    for b in st.error("api_error", "upstream stream idle timeout") {
                        yield Ok(b);
                    }
                    failed = true;
                    break;
                }
            }
        }
        if !failed {
            for b in st.finish() {
                keep!(b);
                yield Ok(b);
            }
        }
        if !failed && !st.saw_error
            && let (Some(sink), Some(k)) = (cache_sink, kept)
        {
            sink.store(Bytes::from(k), true, &target.id);
            counter!("kaproxy_cache_total", "model" => settle.alias.clone(), "result" => "store").increment(1);
        }
        settle.usage = st.usage;
        settle.actual_usd = Some(target.cost(&st.usage));
        settle.outcome = if failed || st.saw_error { "stream_error" } else { "ok" };
        drop(settle);
    };
    Body::from_stream(s)
}
