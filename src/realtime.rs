//! Realtime (WebSocket) proxying.
//!
//! - OpenAI Realtime: `GET /v1/realtime?model=<alias>` to OpenAI-family targets (OpenAI and
//!   compatible servers at `/v1/realtime`, Azure OpenAI at `/openai/v1/realtime`).
//! - Gemini Live: `GET /ws/google.ai.generativelanguage.{v1beta|v1alpha}.GenerativeService.BidiGenerateContent`
//!   to Gemini targets. The alias comes from the client's first (`setup`) message.
//!
//! A session goes through the same steps as an HTTP request: authenticate, authorize
//! (allowed models and policy), admit (request, token and dollar buckets plus a concurrency
//! slot held for the whole session), schedule by QoS class (a pool slot held for the whole
//! session), route with failover over the upstream WebSocket handshake. Frames are then
//! relayed unchanged in both directions. Usage reports from upstream (`response.done` for
//! OpenAI, `usageMetadata` per turn for Gemini) are metered as they arrive, including audio
//! tokens, and charged to the buckets live. A session whose dollar budget runs out is closed
//! with code 1008 after the frame that used it up.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::Extension;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode, header};
use axum::response::Response;
use futures::{SinkExt, StreamExt};
use hyper_util::rt::TokioIo;
use metrics::{counter, gauge, histogram};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{self, Message};

use crate::auth::{PeerIdentity, Principal};
use crate::config::{Class, DegradeOn, Price, ProviderKind, RealtimeConfig};
use crate::ir::Family;
use crate::lb::{InflightGuard, Target};
use crate::policy::RequestFacts;
use crate::qos::Permit;
use crate::ratelimit::{self, Admission, Cost, Limiter, Rejection};
use crate::runtime::Runtime;
use crate::server::{AppState, GwError, header_str, kind_for_status};

/// Which realtime protocol the client speaks. Frames are never translated between them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Proto {
    Openai,
    Gemini,
}

impl Proto {
    fn serves(self, k: ProviderKind) -> bool {
        match self {
            Proto::Openai => matches!(k, ProviderKind::Openai | ProviderKind::AzureOpenai),
            Proto::Gemini => k == ProviderKind::Gemini,
        }
    }
    fn as_str(self) -> &'static str {
        match self {
            Proto::Openai => "openai",
            Proto::Gemini => "gemini",
        }
    }
}

/// Any bidirectional byte stream (plain TCP or TLS).
pub trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}
type UpWs = WebSocketStream<Pin<Box<dyn Io>>>;
type ClientWs = WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>;

fn ws_config() -> WebSocketConfig {
    // Realtime events are small JSON frames or base64 audio chunks; flush every send.
    WebSocketConfig::default()
        .max_message_size(Some(32 << 20))
        .max_frame_size(Some(16 << 20))
}

type Peer = Option<Extension<PeerIdentity>>;

/// Validate a WebSocket upgrade request and return its `Sec-WebSocket-Accept` value.
fn accept_key(h: &HeaderMap) -> Result<String, GwError> {
    let upgrade = header_str(h, "upgrade").is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    let version = header_str(h, "sec-websocket-version") == Some("13");
    match (upgrade, version, h.get("sec-websocket-key")) {
        (true, true, Some(k)) => Ok(derive_accept_key(k.as_bytes())),
        _ => Err(GwError::new(
            StatusCode::UPGRADE_REQUIRED,
            "invalid_request_error",
            "expected a WebSocket upgrade (HTTP/1.1, Upgrade: websocket, Sec-WebSocket-Version: 13)",
        )),
    }
}

fn switching(accept: &str, protocol: Option<&str>) -> axum::http::response::Builder {
    let mut b = Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "upgrade")
        .header("sec-websocket-accept", accept);
    if let Some(p) = protocol {
        b = b.header("sec-websocket-protocol", p);
    }
    b
}

/// `GET /v1/realtime?model=<alias>`: OpenAI Realtime. The key may be sent as a bearer token,
/// `x-api-key`, or (browsers) the `openai-insecure-api-key.<key>` subprotocol.
pub async fn openai(
    State(s): State<Arc<AppState>>,
    peer: Peer,
    Query(q): Query<HashMap<String, String>>,
    req: Request<Body>,
) -> Response {
    let (mut parts, _) = req.into_parts();
    let span = session_span(Proto::Openai, &parts.headers);
    match openai_open(&s, peer.map(|p| p.0), &q, &mut parts, span.clone()).await {
        Ok(r) => r,
        Err(e) => {
            span.record("http.response.status_code", e.status.as_u16());
            span.record("otel.status_code", "ERROR");
            e.into_response(Family::Openai)
        }
    }
}

async fn openai_open(
    s: &Arc<AppState>,
    peer: Option<PeerIdentity>,
    q: &HashMap<String, String>,
    parts: &mut axum::http::request::Parts,
    span: tracing::Span,
) -> Result<Response, GwError> {
    let start = Instant::now();
    let accept = accept_key(&parts.headers)?;
    let mut headers = parts.headers.clone();
    // Browser clients cannot set headers, so OpenAI accepts the key and beta flag as subprotocols.
    let protocols: Vec<String> = header_str(&headers, "sec-websocket-protocol")
        .map(|v| v.split(',').map(|p| p.trim().to_string()).collect())
        .unwrap_or_default();
    if !headers.contains_key(header::AUTHORIZATION)
        && !headers.contains_key("x-api-key")
        && let Some(k) = protocols
            .iter()
            .find_map(|p| p.strip_prefix("openai-insecure-api-key."))
        && let Ok(v) = HeaderValue::from_str(&format!("Bearer {k}"))
    {
        headers.insert(header::AUTHORIZATION, v);
    }
    let beta = header_str(&headers, "openai-beta")
        .map(str::to_string)
        .or_else(|| {
            protocols
                .iter()
                .find_map(|p| p.strip_prefix("openai-beta."))
                .map(|b| b.replacen('-', "=", 1))
        });
    let protocol = protocols
        .iter()
        .any(|p| p == "realtime")
        .then_some("realtime");
    let alias = q
        .get("model")
        .or_else(|| q.get("deployment"))
        .cloned()
        .ok_or_else(|| {
            GwError::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "missing query parameter `model`",
            )
        })?;
    let on_upgrade = parts
        .extensions
        .remove::<hyper::upgrade::OnUpgrade>()
        .ok_or_else(|| {
            GwError::new(
                StatusCode::UPGRADE_REQUIRED,
                "invalid_request_error",
                "connection cannot be upgraded (use HTTP/1.1)",
            )
        })?;

    let rt = s.runtime.load_full();
    let principal = s
        .authenticate(&rt, &headers, peer.as_ref())
        .instrument_in(&span)
        .await?;
    let up = UpstreamCtx {
        headers: &headers,
        beta: beta.as_deref(),
        gemini_version: "v1beta",
    };
    let (mut sess, ws) = open(
        &rt,
        principal,
        alias,
        Proto::Openai,
        &headers,
        &up,
        start,
        &span,
    )
    .instrument_in(&span)
    .await?;

    let mut b = switching(&accept, protocol);
    let h = b.headers_mut().unwrap();
    h.insert(
        "x-kaproxy-target",
        HeaderValue::from_str(&sess.target.id).unwrap_or(HeaderValue::from_static("?")),
    );
    h.insert(
        "x-kaproxy-class",
        HeaderValue::from_static(sess.class.as_str()),
    );
    h.insert("x-kaproxy-attempts", HeaderValue::from(sess.attempts));
    h.insert(
        "x-kaproxy-queue-ms",
        HeaderValue::from(sess.queue_wait.as_millis() as u64),
    );
    if let Some(d) = &sess.degraded_from
        && let Ok(v) = HeaderValue::from_str(&format!("{d} -> {}", sess.alias))
    {
        h.insert("x-kaproxy-degraded", v);
    }
    let cfg = rt.realtime.clone();
    tokio::spawn(async move {
        match on_upgrade.await {
            Ok(io) => {
                let client = WebSocketStream::from_raw_socket(
                    TokioIo::new(io),
                    Role::Server,
                    Some(ws_config()),
                )
                .await;
                relay(client, ws, &mut sess, &cfg).await;
            }
            Err(e) => {
                sess.outcome = "client_error";
                tracing::warn!(error = %e, "realtime client upgrade failed");
                drop(sess);
            }
        }
    });
    Ok(b.body(Body::empty()).unwrap())
}

/// Gemini Live (`BidiGenerateContent`). The key may be `?key=`, `x-goog-api-key` or a bearer
/// token; the alias is the `setup.model` of the client's first message (`models/<alias>`).
pub async fn gemini(
    State(s): State<Arc<AppState>>,
    peer: Peer,
    Path(method): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    req: Request<Body>,
) -> Response {
    let start = Instant::now();
    let (mut parts, _) = req.into_parts();
    let version = match method.as_str() {
        "google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent" => "v1beta",
        "google.ai.generativelanguage.v1alpha.GenerativeService.BidiGenerateContent" => "v1alpha",
        _ => {
            return GwError::new(
                StatusCode::NOT_FOUND,
                "not_found_error",
                format!("unsupported Live method `{method}`"),
            )
            .into_response(Family::Gemini);
        }
    };
    let span = session_span(Proto::Gemini, &parts.headers);
    let accept = match accept_key(&parts.headers) {
        Ok(a) => a,
        Err(e) => return e.into_response(Family::Gemini),
    };
    let mut headers = parts.headers.clone();
    if let Some(k) = q.get("key")
        && let Ok(v) = HeaderValue::from_str(k)
    {
        headers.insert("x-goog-api-key", v);
    }
    let Some(on_upgrade) = parts.extensions.remove::<hyper::upgrade::OnUpgrade>() else {
        return GwError::new(
            StatusCode::UPGRADE_REQUIRED,
            "invalid_request_error",
            "connection cannot be upgraded (use HTTP/1.1)",
        )
        .into_response(Family::Gemini);
    };
    let rt = s.runtime.load_full();
    // Authenticate before the upgrade so a bad key gets a plain 401.
    let principal = match s
        .authenticate(&rt, &headers, peer.map(|p| p.0).as_ref())
        .instrument_in(&span)
        .await
    {
        Ok(p) => p,
        Err(e) => {
            span.record("http.response.status_code", e.status.as_u16());
            return e.into_response(Family::Gemini);
        }
    };
    tokio::spawn(async move {
        let io = match on_upgrade.await {
            Ok(io) => io,
            Err(e) => return tracing::warn!(error = %e, "realtime client upgrade failed"),
        };
        let mut client =
            WebSocketStream::from_raw_socket(TokioIo::new(io), Role::Server, Some(ws_config()))
                .await;
        let setup_wait = Duration::from_millis(rt.realtime.setup_timeout_ms);
        let first = tokio::time::timeout(setup_wait, async {
            while let Some(m) = client.next().await {
                match m {
                    Ok(Message::Text(t)) => return Some(t.as_bytes().to_vec()),
                    Ok(Message::Binary(b)) => return Some(b.to_vec()),
                    Ok(Message::Ping(_) | Message::Pong(_)) => continue,
                    _ => return None,
                }
            }
            None
        })
        .await;
        let Ok(Some(first)) = first else {
            return close(&mut client, CloseCode::Policy, "expected a setup message").await;
        };
        let mut setup: Value = match serde_json::from_slice(&first) {
            Ok(v) => v,
            Err(e) => {
                return close(
                    &mut client,
                    CloseCode::Invalid,
                    &format!("invalid JSON: {e}"),
                )
                .await;
            }
        };
        let Some(model) = setup
            .pointer("/setup/model")
            .and_then(Value::as_str)
            .map(|m| m.strip_prefix("models/").unwrap_or(m).to_string())
        else {
            return close(
                &mut client,
                CloseCode::Policy,
                "first message must be `setup` with a `model`",
            )
            .await;
        };
        let up = UpstreamCtx {
            headers: &headers,
            beta: None,
            gemini_version: version,
        };
        let opened = open(
            &rt,
            principal,
            model,
            Proto::Gemini,
            &headers,
            &up,
            start,
            &span,
        )
        .instrument_in(&span)
        .await;
        let (mut sess, mut ws) = match opened {
            Ok(x) => x,
            Err(e) => {
                span.record("http.response.status_code", e.status.as_u16());
                span.record("otel.status_code", "ERROR");
                return close(&mut client, close_code(e.status), &e.message).await;
            }
        };
        setup["setup"]["model"] = json!(format!("models/{}", sess.target.model));
        if ws.send(Message::text(setup.to_string())).await.is_err() {
            sess.outcome = "upstream_failed";
            return close(
                &mut client,
                CloseCode::Error,
                "upstream closed during setup",
            )
            .await;
        }
        relay(client, ws, &mut sess, &rt.realtime).await;
    });
    switching(&accept, None).body(Body::empty()).unwrap()
}

fn close_code(s: StatusCode) -> CloseCode {
    match s.as_u16() {
        400 => CloseCode::Invalid,
        401 | 403 | 404 => CloseCode::Policy,
        429 | 503 => CloseCode::Again,
        _ => CloseCode::Error,
    }
}

/// Close reasons are limited to 123 bytes.
fn reason(s: &str) -> tungstenite::Utf8Bytes {
    let mut end = s.len().min(123);
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string().into()
}

async fn close<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<S>,
    code: CloseCode,
    msg: &str,
) {
    let _ = ws
        .send(Message::Close(Some(CloseFrame {
            code,
            reason: reason(msg),
        })))
        .await;
    let _ = tokio::time::timeout(Duration::from_secs(2), ws.close(None)).await;
}

fn session_span(proto: Proto, headers: &HeaderMap) -> tracing::Span {
    use tracing::field::Empty;
    let span = tracing::info_span!(
        "gen_ai.realtime",
        otel.name = "realtime",
        otel.kind = "server",
        otel.status_code = Empty,
        gen_ai.operation.name = "realtime",
        gen_ai.request.model = Empty,
        gen_ai.response.model = Empty,
        gen_ai.provider.name = Empty,
        gen_ai.usage.input_tokens = Empty,
        gen_ai.usage.output_tokens = Empty,
        http.response.status_code = Empty,
        kaproxy.protocol = proto.as_str(),
        kaproxy.tenant = Empty,
        kaproxy.app = Empty,
        kaproxy.class = Empty,
        kaproxy.target = Empty,
        kaproxy.queue_ms = Empty,
        kaproxy.outcome = Empty,
    );
    crate::telemetry::adopt_parent(&span, headers);
    span
}

trait InstrumentIn: Sized + std::future::Future {
    fn instrument_in(self, span: &tracing::Span) -> tracing::instrument::Instrumented<Self> {
        tracing::Instrument::instrument(self, span.clone())
    }
}
impl<F: std::future::Future> InstrumentIn for F {}

/// What the upstream handshake needs from the client request.
struct UpstreamCtx<'a> {
    headers: &'a HeaderMap,
    beta: Option<&'a str>,
    gemini_version: &'a str,
}

/// An open session: everything held until it ends, and what is settled when it does.
struct Session {
    principal: Arc<Principal>,
    alias: String,
    degraded_from: Option<String>,
    class: Class,
    target: Arc<Target>,
    proto: Proto,
    attempts: usize,
    queue_wait: Duration,
    start: Instant,
    span: tracing::Span,
    limiters: Vec<Arc<Limiter>>,
    admission: Admission,
    estimate: Cost,
    meter: Meter,
    outcome: &'static str,
    client_msgs: u64,
    _permit: Option<Permit>,
    _inflight: InflightGuard,
    _active: ActiveGuard,
}

struct ActiveGuard(Proto);
impl ActiveGuard {
    fn new(p: Proto) -> Self {
        gauge!("kaproxy_realtime_sessions_active", "protocol" => p.as_str()).increment(1.0);
        Self(p)
    }
}
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        gauge!("kaproxy_realtime_sessions_active", "protocol" => self.0.as_str()).decrement(1.0);
    }
}

#[allow(clippy::too_many_arguments)]
async fn open(
    rt: &Runtime,
    mut principal: Principal,
    alias: String,
    proto: Proto,
    headers: &HeaderMap,
    up: &UpstreamCtx<'_>,
    start: Instant,
    span: &tracing::Span,
) -> Result<(Session, UpWs), GwError> {
    span.record("gen_ai.request.model", alias.as_str());
    span.record("kaproxy.tenant", &*principal.tenant);
    span.record("kaproxy.app", &*principal.app);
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
    if !principal.policy.is_empty() {
        let facts = RequestFacts::from_body(&json!({"model": alias, "stream": true}), 0);
        if let Err(m) = principal.policy.check(&principal, &facts) {
            counter!("kaproxy_policy_denied_total", "app" => principal.app_key.to_string())
                .increment(1);
            return Err(GwError::new(StatusCode::FORBIDDEN, "permission_error", m));
        }
        if principal.end_user.is_none() {
            principal.end_user = facts.user.map(Arc::from);
        }
    }
    let principal = Arc::new(principal);
    let not_found = |a: &str| {
        GwError::new(
            StatusCode::NOT_FOUND,
            "not_found_error",
            format!("model `{a}` not found"),
        )
    };
    let mut pool = rt.pools.get(&alias).ok_or_else(|| not_found(&alias))?;
    let class = principal
        .class
        .lower_to(header_str(headers, "x-kaproxy-class").and_then(Class::parse));
    span.record("kaproxy.class", class.as_str());
    let class_cfg = rt.qos.class(class);
    let max_wait = header_str(headers, "x-kaproxy-deadline-ms")
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(class_cfg.max_queue_ms, |d| d.min(class_cfg.max_queue_ms));
    let deadline = start + Duration::from_millis(max_wait);

    // Admission: the session's reservation, plus one request and a concurrency slot.
    let est = rt.realtime.estimate_tokens;
    let mut alias = alias;
    let mut degraded_from = None;
    let mut cost = Cost {
        tokens: est,
        usd: pool.estimate_usd(est / 2, est / 2),
    };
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
                    cost.usd = pool.estimate_usd(est / 2, est / 2);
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

    // Scheduling: a session holds one of the pool's `max_inflight` slots while it is open.
    let queue_start = Instant::now();
    let mut permit = None;
    if let Some(sched) = &pool.scheduler {
        permit = sched.try_acquire();
        if permit.is_none() {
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

    // Route with failover over the handshake.
    let mut tried: Vec<usize> = (0..pool.targets.len())
        .filter(|&i| !proto.serves(pool.targets[i].provider.kind))
        .collect();
    let excluded = tried.len();
    if excluded == pool.targets.len() {
        return Err(GwError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            format!(
                "model `{alias}` has no target that serves {} realtime sessions",
                proto.as_str()
            ),
        ));
    }
    let attempts = pool.max_attempts as usize + excluded;
    let mut last_err = None;
    while tried.len() < attempts {
        let Some(idx) = pool.pick(&tried, None) else {
            break;
        };
        tried.push(idx);
        let target = pool.targets[idx].clone();
        match connect(&target, proto, up).await {
            Ok((ws, took)) => {
                pool.feedback(false);
                target.record_success(took);
                counter!("kaproxy_upstream_attempts_total", "target" => target.id.clone(), "result" => "ok").increment(1);
                span.record("gen_ai.provider.name", target.provider.kind.genai_name());
                span.record("gen_ai.response.model", target.model.as_str());
                span.record("kaproxy.target", target.id.as_str());
                let price = target.price;
                let sess = Session {
                    principal,
                    alias,
                    degraded_from,
                    class,
                    proto,
                    attempts: tried.len() - excluded,
                    queue_wait,
                    start,
                    span: span.clone(),
                    limiters,
                    admission,
                    estimate: cost,
                    meter: Meter::new(proto, price),
                    outcome: "ok",
                    client_msgs: 0,
                    _permit: permit,
                    _inflight: InflightGuard::new(target.clone(), cost.tokens),
                    _active: ActiveGuard::new(proto),
                    target,
                };
                return Ok((sess, ws));
            }
            Err((retry, e)) => {
                let overload = matches!(e.status.as_u16(), 429 | 503 | 504 | 529);
                pool.feedback(overload);
                if !retry {
                    counter!("kaproxy_upstream_attempts_total", "target" => target.id.clone(), "result" => "client_error").increment(1);
                    return Err(e);
                }
                target.record_failure(e.retry_after);
                counter!("kaproxy_upstream_attempts_total", "target" => target.id.clone(), "result" => "retry").increment(1);
                tracing::warn!(target = %target.id, status = %e.status, error = %e.message, "realtime upstream handshake failed");
                last_err = Some(e);
            }
        }
    }
    Err(match last_err {
        Some(mut e) => {
            if e.status.is_server_error() || e.status == StatusCode::REQUEST_TIMEOUT {
                e.message = format!(
                    "all upstream attempts for `{alias}` failed; last error: {}",
                    e.message
                );
                e.status = StatusCode::BAD_GATEWAY;
                e.kind = "api_error".into();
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

/// The upstream WebSocket URL for a target.
pub fn upstream_url(target: &Target, proto: Proto, gemini_version: &str) -> String {
    let p = &target.provider;
    let base = p.base_url.trim_end_matches('/');
    let base = if let Some(r) = base.strip_prefix("https://") {
        format!("wss://{r}")
    } else if let Some(r) = base.strip_prefix("http://") {
        format!("ws://{r}")
    } else {
        base.to_string()
    };
    let enc = |s: &str| -> String {
        reqwest::Url::parse_with_params("ws://x/", &[("model", s)])
            .map(|u| u.query().unwrap_or_default().to_string())
            .unwrap_or_default()
    };
    match (proto, p.kind) {
        (Proto::Gemini, _) => {
            let root = ["/v1beta", "/v1alpha", "/v1"]
                .iter()
                .find_map(|s| base.strip_suffix(s))
                .unwrap_or(&base);
            format!(
                "{root}/ws/google.ai.generativelanguage.{gemini_version}.GenerativeService.BidiGenerateContent"
            )
        }
        (_, ProviderKind::AzureOpenai) => {
            format!("{base}/openai/v1/realtime?{}", enc(&target.model))
        }
        _ => {
            let root = base.strip_suffix("/v1").unwrap_or(&base);
            format!("{root}/v1/realtime?{}", enc(&target.model))
        }
    }
}

fn tls_config() -> Arc<rustls::ClientConfig> {
    static CFG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    CFG.get_or_init(|| {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let mut c = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("tls versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
        c.alpn_protocols = vec![b"http/1.1".to_vec()];
        Arc::new(c)
    })
    .clone()
}

/// Open the upstream WebSocket. `Err((retryable, error))`.
async fn connect(
    target: &Target,
    proto: Proto,
    up: &UpstreamCtx<'_>,
) -> Result<(UpWs, Duration), (bool, GwError)> {
    let t0 = Instant::now();
    let p = &target.provider;
    let url = upstream_url(target, proto, up.gemini_version);
    let internal = |m: String| {
        (
            false,
            GwError::new(StatusCode::INTERNAL_SERVER_ERROR, "api_error", m),
        )
    };
    let mut req = url
        .as_str()
        .into_client_request()
        .map_err(|e| internal(format!("bad upstream url {url}: {e}")))?;
    let h = req.headers_mut();
    let hv = |v: &str| HeaderValue::from_str(v).map_err(|e| internal(e.to_string()));
    match p.kind {
        ProviderKind::Openai => {
            if let Some(k) = &p.api_key {
                h.insert(header::AUTHORIZATION, hv(&format!("Bearer {k}"))?);
            }
            if let Some(b) = up.beta {
                h.insert("openai-beta", hv(b)?);
            }
        }
        ProviderKind::AzureOpenai => {
            if let Some(k) = &p.api_key {
                h.insert("api-key", hv(k)?);
            }
            if let Some(b) = up.beta {
                h.insert("openai-beta", hv(b)?);
            }
        }
        ProviderKind::Gemini => {
            if let Some(k) = &p.api_key {
                h.insert("x-goog-api-key", hv(k)?);
            }
        }
        _ => {}
    }
    for (k, v) in &p.headers {
        if let (Ok(k), Ok(v)) = (
            header::HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            h.insert(k, v);
        }
    }
    if let Some(ua) = up.headers.get(header::USER_AGENT) {
        h.insert(header::USER_AGENT, ua.clone());
    }
    if crate::telemetry::enabled() {
        crate::telemetry::inject(&tracing::Span::current(), h);
    }

    let uri = req.uri().clone();
    let host = uri.host().unwrap_or_default().to_string();
    let tls = uri.scheme_str() == Some("wss");
    let port = uri.port_u16().unwrap_or(if tls { 443 } else { 80 });
    let retry =
        |status: StatusCode, m: String| (true, GwError::new(status, kind_for_status(status), m));
    let connect_to = Duration::from_millis(p.timeouts.connect_ms);
    let tcp = tokio::time::timeout(
        connect_to,
        tokio::net::TcpStream::connect((host.as_str(), port)),
    )
    .await
    .map_err(|_| {
        retry(
            StatusCode::GATEWAY_TIMEOUT,
            format!("connect to {host}:{port} timed out"),
        )
    })?
    .map_err(|e| {
        retry(
            StatusCode::BAD_GATEWAY,
            format!("connect to {host}:{port}: {e}"),
        )
    })?;
    let _ = tcp.set_nodelay(true);
    let io: Pin<Box<dyn Io>> = if tls {
        let name = rustls::pki_types::ServerName::try_from(host.clone())
            .map_err(|e| internal(format!("bad host {host}: {e}")))?;
        let s = tokio::time::timeout(
            connect_to,
            tokio_rustls::TlsConnector::from(tls_config()).connect(name, tcp),
        )
        .await
        .map_err(|_| {
            retry(
                StatusCode::GATEWAY_TIMEOUT,
                "TLS handshake timed out".into(),
            )
        })?
        .map_err(|e| retry(StatusCode::BAD_GATEWAY, format!("TLS: {e}")))?;
        Box::pin(s)
    } else {
        Box::pin(tcp)
    };
    let hs = tokio::time::timeout(
        Duration::from_millis(p.timeouts.ttft_ms),
        tokio_tungstenite::client_async_with_config(req, io, Some(ws_config())),
    )
    .await
    .map_err(|_| {
        retry(
            StatusCode::GATEWAY_TIMEOUT,
            "upstream WebSocket handshake timed out".into(),
        )
    })?;
    match hs {
        Ok((ws, resp)) => {
            target.record_quota(resp.headers());
            Ok((ws, t0.elapsed()))
        }
        Err(tungstenite::Error::Http(resp)) => {
            let status = resp.status();
            let body = resp.body().as_deref().unwrap_or_default();
            let v: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let msg = crate::adapters::error_message(&v)
                .unwrap_or_else(|| String::from_utf8_lossy(body).chars().take(300).collect());
            let mut e = GwError::new(status, kind_for_status(status), format!("upstream: {msg}"));
            e.retry_after = crate::lb::retry_after(resp.headers());
            let retryable = matches!(status.as_u16(), 401 | 403 | 404 | 408 | 409 | 429)
                || status.is_server_error();
            Err((retryable, e))
        }
        Err(e) => Err(retry(
            StatusCode::BAD_GATEWAY,
            format!("upstream WebSocket: {e}"),
        )),
    }
}

/// Token counts of a realtime session, including audio.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RtUsage {
    /// All input tokens (text, audio, image), including cached ones.
    pub input: u64,
    /// Portion of `input` that is audio (cached or not).
    pub audio_input: u64,
    /// Portion of `input` served from the provider cache.
    pub cached_input: u64,
    /// Portion of `cached_input` that is audio.
    pub cached_audio_input: u64,
    /// All output tokens (text and audio, plus thinking).
    pub output: u64,
    /// Portion of `output` that is audio.
    pub audio_output: u64,
}

impl RtUsage {
    pub fn total(&self) -> u64 {
        self.input + self.output
    }
    fn add(&mut self, o: &RtUsage) {
        self.input += o.input;
        self.audio_input += o.audio_input;
        self.cached_input += o.cached_input;
        self.cached_audio_input += o.cached_audio_input;
        self.output += o.output;
        self.audio_output += o.audio_output;
    }
    fn max(&mut self, o: &RtUsage) {
        self.input = self.input.max(o.input);
        self.audio_input = self.audio_input.max(o.audio_input);
        self.cached_input = self.cached_input.max(o.cached_input);
        self.cached_audio_input = self.cached_audio_input.max(o.cached_audio_input);
        self.output = self.output.max(o.output);
        self.audio_output = self.audio_output.max(o.audio_output);
    }

    /// Dollar cost. Cached input (text or audio) uses the cached price; audio uses the audio
    /// prices, which default to the text prices.
    pub fn cost(&self, p: &Price) -> f64 {
        let cached = p.cached_input_per_mtok.unwrap_or(p.input_per_mtok * 0.1);
        let audio_in = p.audio_input_per_mtok.unwrap_or(p.input_per_mtok);
        let audio_out = p.audio_output_per_mtok.unwrap_or(p.output_per_mtok);
        let cached_text = self.cached_input.saturating_sub(self.cached_audio_input);
        let audio_uncached = self.audio_input.saturating_sub(self.cached_audio_input);
        let text_uncached = self
            .input
            .saturating_sub(self.audio_input)
            .saturating_sub(cached_text);
        let text_out = self.output.saturating_sub(self.audio_output);
        (text_uncached as f64 * p.input_per_mtok
            + audio_uncached as f64 * audio_in
            + self.cached_input as f64 * cached
            + text_out as f64 * p.output_per_mtok
            + self.audio_output as f64 * audio_out)
            / 1_000_000.0
    }
}

/// OpenAI `response.done` -> `response.usage`.
pub fn openai_usage(v: &Value) -> Option<RtUsage> {
    let u = v.pointer("/response/usage")?;
    let n = |p: &str| u.pointer(p).and_then(Value::as_u64).unwrap_or(0);
    Some(RtUsage {
        input: n("/input_tokens"),
        audio_input: n("/input_token_details/audio_tokens"),
        cached_input: n("/input_token_details/cached_tokens"),
        cached_audio_input: n("/input_token_details/cached_tokens_details/audio_tokens"),
        output: n("/output_tokens"),
        audio_output: n("/output_token_details/audio_tokens"),
    })
}

/// Gemini Live `usageMetadata`.
pub fn gemini_usage(v: &Value) -> Option<RtUsage> {
    let u = v.get("usageMetadata")?;
    let n = |k: &str| u.get(k).and_then(Value::as_u64).unwrap_or(0);
    let audio = |k: &str| {
        u.get(k)
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter(|d| d.get("modality").and_then(Value::as_str) == Some("AUDIO"))
                    .filter_map(|d| d.get("tokenCount").and_then(Value::as_u64))
                    .sum()
            })
            .unwrap_or(0)
    };
    Some(RtUsage {
        input: n("promptTokenCount") + n("toolUsePromptTokenCount"),
        audio_input: audio("promptTokensDetails"),
        cached_input: n("cachedContentTokenCount"),
        cached_audio_input: audio("cacheTokensDetails"),
        output: n("responseTokenCount") + n("thoughtsTokenCount"),
        audio_output: audio("responseTokensDetails"),
    })
}

fn find(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// Reads usage out of upstream frames without parsing the (mostly audio) frames that carry none.
pub struct Meter {
    proto: Proto,
    price: Option<Price>,
    /// Committed usage for the session.
    pub usage: RtUsage,
    /// Gemini: usage seen in the current turn, committed at `turnComplete`.
    turn: Option<RtUsage>,
    pub reports: u64,
    pub upstream_msgs: u64,
    pub upstream_bytes: u64,
}

impl Meter {
    pub fn new(proto: Proto, price: Option<Price>) -> Self {
        Self {
            proto,
            price,
            usage: RtUsage::default(),
            turn: None,
            reports: 0,
            upstream_msgs: 0,
            upstream_bytes: 0,
        }
    }

    pub fn usd(&self) -> f64 {
        self.price.map_or(0.0, |p| self.usage.cost(&p))
    }

    /// Observe one upstream data frame. Returns true when committed usage changed.
    pub fn observe(&mut self, data: &[u8]) -> bool {
        self.upstream_msgs += 1;
        self.upstream_bytes += data.len() as u64;
        match self.proto {
            Proto::Openai => {
                // Event `type` comes first (after an optional `event_id`), so large audio
                // deltas are rejected by looking at their head only.
                let head = &data[..data.len().min(256)];
                let hit = if find(head, b"\"type\"") {
                    find(head, b"\"response.done\"")
                } else {
                    find(data, b"\"response.done\"")
                };
                if !hit {
                    return false;
                }
                let Ok(v) = serde_json::from_slice::<Value>(data) else {
                    return false;
                };
                if v.get("type").and_then(Value::as_str) != Some("response.done") {
                    return false;
                }
                match openai_usage(&v) {
                    Some(u) => {
                        self.usage.add(&u);
                        self.reports += 1;
                        true
                    }
                    None => false,
                }
            }
            Proto::Gemini => {
                // `usageMetadata` and `turnComplete` arrive in small messages or at the tail
                // of large ones (proto field order), so big audio chunks are checked at the end.
                let tail = if data.len() > 8192 {
                    &data[data.len() - 2048..]
                } else {
                    data
                };
                let has_usage = find(tail, b"\"usageMetadata\"");
                let has_done = find(tail, b"\"turnComplete\"");
                if !has_usage && !has_done {
                    return false;
                }
                let Ok(v) = serde_json::from_slice::<Value>(data) else {
                    return false;
                };
                if let Some(u) = gemini_usage(&v) {
                    // Several reports in one turn describe the same turn: keep the largest.
                    self.turn.get_or_insert_with(RtUsage::default).max(&u);
                }
                let done = v
                    .pointer("/serverContent/turnComplete")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if done { self.commit_turn() } else { false }
            }
        }
    }

    /// Commit the open Gemini turn (also called when the session ends mid-turn).
    pub fn commit_turn(&mut self) -> bool {
        match self.turn.take() {
            Some(u) => {
                self.usage.add(&u);
                self.reports += 1;
                true
            }
            None => false,
        }
    }
}

/// Why a relay ended.
enum End {
    ClientClosed(Option<CloseFrame>),
    UpstreamClosed(Option<CloseFrame>),
    ClientGone,
    UpstreamGone,
    Budget,
    MaxDuration,
    Idle,
}

impl Session {
    fn charge(&self) -> Cost {
        Cost {
            tokens: self.meter.usage.total(),
            usd: self.meter.usd(),
        }
    }

    /// Charge live usage once it exceeds the reservation. Returns true if a dollar budget
    /// is now exhausted.
    fn update(&mut self) -> bool {
        let a = self.charge();
        let c = self.admission.charged();
        if a.tokens > c.tokens || a.usd > c.usd {
            self.admission.settle(Cost {
                tokens: a.tokens.max(c.tokens),
                usd: a.usd.max(c.usd),
            });
        }
        self.limiters
            .iter()
            .any(|l| l.usd_available().is_some_and(|v| v < 0.0))
    }
}

fn sendable(f: Option<CloseFrame>) -> Option<CloseFrame> {
    // 1005, 1006 and 1015 must never be sent on the wire.
    f.map(|f| match u16::from(f.code) {
        1005 | 1006 | 1015 => CloseFrame {
            code: CloseCode::Error,
            reason: f.reason,
        },
        _ => f,
    })
}

async fn relay(client: ClientWs, upstream: UpWs, sess: &mut Session, cfg: &RealtimeConfig) {
    let (mut c_tx, mut c_rx) = client.split();
    let (mut u_tx, mut u_rx) = upstream.split();
    let t0 = Instant::now();
    let last = AtomicU64::new(0);
    let client_msgs = AtomicU64::new(0);
    let touch = || last.store(t0.elapsed().as_millis() as u64, Ordering::Relaxed);
    let proto = sess.proto;

    let end = {
        let c2u = async {
            while let Some(m) = c_rx.next().await {
                let Ok(m) = m else { return End::ClientGone };
                touch();
                match m {
                    Message::Text(_) | Message::Binary(_) => {
                        client_msgs.fetch_add(1, Ordering::Relaxed);
                        if u_tx.send(m).await.is_err() {
                            return End::UpstreamGone;
                        }
                    }
                    Message::Close(f) => return End::ClientClosed(f),
                    _ => {}
                }
            }
            End::ClientGone
        };
        let u2c = async {
            while let Some(m) = u_rx.next().await {
                let Ok(m) = m else { return End::UpstreamGone };
                touch();
                let changed = match &m {
                    Message::Text(t) => sess.meter.observe(t.as_bytes()),
                    Message::Binary(b) => sess.meter.observe(b),
                    Message::Close(f) => return End::UpstreamClosed(f.clone()),
                    _ => continue,
                };
                if c_tx.send(m).await.is_err() {
                    return End::ClientGone;
                }
                if changed && sess.update() {
                    return End::Budget;
                }
            }
            End::UpstreamGone
        };
        let idle = async {
            if cfg.idle_timeout_secs == 0 {
                return std::future::pending().await;
            }
            let limit = cfg.idle_timeout_secs * 1000;
            let tick = Duration::from_millis((limit / 10).clamp(1000, 30_000));
            loop {
                tokio::time::sleep(tick).await;
                let now = t0.elapsed().as_millis() as u64;
                if now.saturating_sub(last.load(Ordering::Relaxed)) >= limit {
                    return End::Idle;
                }
            }
        };
        let max = tokio::time::sleep(Duration::from_secs(cfg.max_session_secs));
        tokio::select! {
            e = c2u => e,
            e = u2c => e,
            e = idle => e,
            _ = max => End::MaxDuration,
        }
    };
    sess.client_msgs = client_msgs.load(Ordering::Relaxed);

    let policy_close = |msg: &str| {
        Some(CloseFrame {
            code: CloseCode::Policy,
            reason: reason(msg),
        })
    };
    let (to_client, to_upstream, outcome, notice): (
        Option<CloseFrame>,
        Option<CloseFrame>,
        &str,
        Option<&str>,
    ) = match end {
        End::ClientClosed(f) => (None, sendable(f), "ok", None),
        End::UpstreamClosed(f) => {
            let ok = f.as_ref().is_none_or(|f| f.code == CloseCode::Normal);
            (
                sendable(f),
                None,
                if ok { "ok" } else { "upstream_closed" },
                None,
            )
        }
        End::ClientGone => (None, None, "client_disconnected", None),
        End::UpstreamGone => (
            Some(CloseFrame {
                code: CloseCode::Error,
                reason: reason("upstream connection lost"),
            }),
            None,
            "upstream_failed",
            None,
        ),
        End::Budget => (
            policy_close("dollar budget exhausted"),
            Some(CloseFrame {
                code: CloseCode::Normal,
                reason: "".into(),
            }),
            "budget_exhausted",
            Some("dollar budget exhausted; session closed"),
        ),
        End::MaxDuration => (
            policy_close("maximum session length reached"),
            Some(CloseFrame {
                code: CloseCode::Normal,
                reason: "".into(),
            }),
            "max_duration",
            None,
        ),
        End::Idle => (
            Some(CloseFrame {
                code: CloseCode::Normal,
                reason: reason("idle timeout"),
            }),
            Some(CloseFrame {
                code: CloseCode::Normal,
                reason: "".into(),
            }),
            "idle_timeout",
            None,
        ),
    };
    sess.outcome = outcome;
    let wrap_up = async {
        if let (Some(n), Proto::Openai) = (notice, proto) {
            let ev = json!({"type": "error", "error": {"type": "rate_limit_error", "code": "budget_exhausted", "message": n}});
            let _ = c_tx.send(Message::text(ev.to_string())).await;
        }
        if let Some(f) = to_client {
            let _ = c_tx.send(Message::Close(Some(f))).await;
        }
        let _ = c_tx.close().await;
        match to_upstream {
            Some(f) => {
                let _ = u_tx.send(Message::Close(Some(f))).await;
            }
            None => {
                let _ = u_tx
                    .send(Message::Close(Some(CloseFrame {
                        code: CloseCode::Normal,
                        reason: "".into(),
                    })))
                    .await;
            }
        }
        let _ = u_tx.close().await;
    };
    let _ = tokio::time::timeout(Duration::from_secs(2), wrap_up).await;
}

impl Drop for Session {
    fn drop(&mut self) {
        self.meter.commit_turn();
        let actual = self.charge();
        // Settle to real usage when upstream reported it (or never produced a response);
        // otherwise keep at least the reservation, since usage of a cut-off turn is unknown.
        if self.meter.reports > 0 || self.meter.upstream_msgs <= 2 {
            self.admission.settle(actual);
        } else {
            let c = self.admission.charged();
            self.admission.settle(Cost {
                tokens: actual.tokens.max(c.tokens),
                usd: actual.usd.max(c.usd),
            });
        }
        let u = self.meter.usage;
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
        for (kind, n) in [
            ("input", u.input),
            ("output", u.output),
            ("cached_input", u.cached_input),
            ("audio_input", u.audio_input),
            ("audio_output", u.audio_output),
        ] {
            if n > 0 || kind == "input" || kind == "output" {
                counter!(
                    "kaproxy_tokens_total",
                    &[&labels[..], &[("kind", kind.to_string())]].concat()
                )
                .increment(n);
            }
        }
        let usd = self.admission.charged().usd;
        counter!("kaproxy_cost_microusd_total", &labels[..]).increment((usd * 1e6) as u64);
        let proto = self.proto.as_str();
        counter!("kaproxy_realtime_sessions_total", "protocol" => proto, "outcome" => self.outcome)
            .increment(1);
        counter!("kaproxy_realtime_messages_total", "protocol" => proto, "direction" => "client")
            .increment(self.client_msgs);
        counter!("kaproxy_realtime_messages_total", "protocol" => proto, "direction" => "upstream")
            .increment(self.meter.upstream_msgs);
        let dur = self.start.elapsed();
        histogram!("kaproxy_realtime_session_seconds", "protocol" => proto)
            .record(dur.as_secs_f64());
        self.span.record("gen_ai.usage.input_tokens", u.input);
        self.span.record("gen_ai.usage.output_tokens", u.output);
        self.span.record("kaproxy.outcome", self.outcome);
        if !matches!(self.outcome, "ok" | "client_disconnected") {
            self.span.record("otel.status_code", "ERROR");
        }
        tracing::info!(
            tenant = %p.tenant, app = %p.app, key = %p.key_id, model = %self.alias, target = %self.target.id,
            class = self.class.as_str(), protocol = proto, outcome = self.outcome,
            input_tokens = u.input, output_tokens = u.output, audio_input_tokens = u.audio_input,
            audio_output_tokens = u.audio_output, cached_input_tokens = u.cached_input,
            estimated_tokens = self.estimate.tokens, cost_usd = usd,
            client_messages = self.client_msgs, upstream_messages = self.meter.upstream_msgs,
            duration_ms = dur.as_millis() as u64,
            "realtime session settled"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn price() -> Price {
        Price {
            input_per_mtok: 4.0,
            output_per_mtok: 16.0,
            cached_input_per_mtok: Some(0.4),
            audio_input_per_mtok: Some(32.0),
            audio_output_per_mtok: Some(64.0),
        }
    }

    #[test]
    fn upstream_urls() {
        let t = |kind, base: &str, model: &str| {
            Target::new(
                Arc::new(crate::lb::Provider::new("p", kind, base)),
                model.into(),
                1,
                0,
            )
        };
        let u = |kind, base, proto| upstream_url(&t(kind, base, "gpt-realtime"), proto, "v1beta");
        assert_eq!(
            u(
                ProviderKind::Openai,
                "https://api.openai.com",
                Proto::Openai
            ),
            "wss://api.openai.com/v1/realtime?model=gpt-realtime"
        );
        assert_eq!(
            u(ProviderKind::Openai, "http://vllm:8000/v1/", Proto::Openai),
            "ws://vllm:8000/v1/realtime?model=gpt-realtime"
        );
        assert_eq!(
            u(
                ProviderKind::AzureOpenai,
                "https://r.openai.azure.com",
                Proto::Openai
            ),
            "wss://r.openai.azure.com/openai/v1/realtime?model=gpt-realtime"
        );
        assert_eq!(
            u(
                ProviderKind::Gemini,
                "https://generativelanguage.googleapis.com/v1beta",
                Proto::Gemini
            ),
            "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
        );
    }

    #[test]
    fn openai_usage_and_cost() {
        let ev = json!({"type": "response.done", "event_id": "e1", "response": {"usage": {
            "total_tokens": 1700, "input_tokens": 1200, "output_tokens": 500,
            "input_token_details": {"text_tokens": 200, "audio_tokens": 1000, "cached_tokens": 600,
                "cached_tokens_details": {"text_tokens": 100, "audio_tokens": 500}},
            "output_token_details": {"text_tokens": 100, "audio_tokens": 400}}}});
        let mut m = Meter::new(Proto::Openai, Some(price()));
        assert!(!m.observe(br#"{"type":"response.audio.delta","delta":"AAAA"}"#));
        assert!(m.observe(ev.to_string().as_bytes()));
        let u = m.usage;
        assert_eq!(
            (
                u.input,
                u.audio_input,
                u.cached_input,
                u.output,
                u.audio_output
            ),
            (1200, 1000, 600, 500, 400)
        );
        // text in 100 uncached, audio in 500 uncached, cached 600, text out 100, audio out 400
        let want = (100.0 * 4.0 + 500.0 * 32.0 + 600.0 * 0.4 + 100.0 * 16.0 + 400.0 * 64.0) / 1e6;
        assert!((m.usd() - want).abs() < 1e-12);
        assert!(m.observe(ev.to_string().as_bytes()));
        assert_eq!(m.usage.input, 2400);
    }

    #[test]
    fn openai_ignores_mentions_in_audio_payloads() {
        let mut m = Meter::new(Proto::Openai, None);
        let big = format!(
            r#"{{"type":"response.output_audio_transcript.delta","delta":"{}\"response.done\""}}"#,
            "x".repeat(1000)
        );
        assert!(!m.observe(big.as_bytes()));
        assert_eq!(m.usage, RtUsage::default());
    }

    #[test]
    fn gemini_turn_usage() {
        let mut m = Meter::new(Proto::Gemini, None);
        let audio = json!({"serverContent": {"modelTurn": {"parts": [{"inlineData": {"mimeType": "audio/pcm", "data": "A".repeat(20000)}}]}}});
        assert!(!m.observe(audio.to_string().as_bytes()));
        let usage = json!({"usageMetadata": {"promptTokenCount": 300, "responseTokenCount": 120, "totalTokenCount": 420,
            "promptTokensDetails": [{"modality": "AUDIO", "tokenCount": 250}, {"modality": "TEXT", "tokenCount": 50}],
            "responseTokensDetails": [{"modality": "AUDIO", "tokenCount": 120}]}});
        assert!(!m.observe(usage.to_string().as_bytes()));
        assert!(m.observe(br#"{"serverContent":{"turnComplete":true}}"#));
        assert_eq!(
            (
                m.usage.input,
                m.usage.audio_input,
                m.usage.output,
                m.usage.audio_output
            ),
            (300, 250, 120, 120)
        );
        // Usage at the tail of a large message is still found.
        let mut tail = audio.clone();
        tail["serverContent"]["turnComplete"] = json!(true);
        tail["usageMetadata"] = json!({"promptTokenCount": 10, "responseTokenCount": 5});
        assert!(m.observe(tail.to_string().as_bytes()));
        assert_eq!(m.usage.total(), 435);
    }
}
