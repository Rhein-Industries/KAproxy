//! A2A gateway: exposes upstream Agent2Agent (JSON-RPC 2.0 over HTTP, protocol 0.3) agents
//! behind `/a2a/{agent}` with the same auth and policy model as the MCP gateway.
//!
//! Agent cards are rewritten so clients only ever talk to the gateway: the card's `url`
//! points at `/a2a/{agent}`, skills are filtered by the app's skill globs, and the upstream
//! security schemes are replaced by the gateway's bearer scheme.
//!
//! Task isolation is stateless. Every task id and context id that leaves the gateway is
//! suffixed with `~` and a truncated HMAC-SHA256 over (kind, `tenant/app`, agent, upstream id)
//! keyed by the gateway secret. Ids coming back from a client are verified and stripped
//! before they reach the upstream, so an app can never name a task another app created, and
//! any instance sharing the secret can serve any request.

use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::Poll;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use futures::{Stream, StreamExt};
use hmac::{Hmac, Mac};
use metrics::{counter, histogram};
use parking_lot::Mutex;
use serde_json::{Map, Value, json};
use sha2::Sha256;
use tracing::Instrument;

use crate::auth::{AuthError, PeerIdentity, Principal};
use crate::config::{A2aAgentConfig, AppA2a, Config, Limits};
use crate::ratelimit::{self, Cost, Limiter, Rejection};
use crate::server::AppState;
use crate::sse::{SseParser, frame};

type HmacSha = Hmac<Sha256>;

pub const SEP: &str = "__";
/// Separates an upstream id from its signature.
const ID_SEP: char = '~';
const MAC_LEN: usize = 16;
const MAC_B64_LEN: usize = 22;
const MAX_CARD_BYTES: usize = 1 << 20;
const MAX_RESPONSE_BYTES: usize = 16 << 20;
/// Largest single SSE event accepted from an upstream.
const MAX_EVENT_BYTES: usize = 8 << 20;

// JSON-RPC / A2A error codes.
const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const INTERNAL: i64 = -32603;
const GATEWAY: i64 = -32000;
const TASK_NOT_FOUND: i64 = -32001;
const PUSH_NOT_SUPPORTED: i64 = -32003;

/// `*` matches any run of characters; everything else is literal.
fn glob(p: &str, s: &str) -> bool {
    let parts: Vec<&str> = p.split('*').collect();
    if parts.len() == 1 {
        return p == s;
    }
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    if s.len() < first.len() + last.len() || !s.starts_with(first) || !s.ends_with(last) {
        return false;
    }
    let mut rest = &s[first.len()..s.len() - last.len()];
    for mid in &parts[1..parts.len() - 1] {
        match rest.find(mid) {
            Some(i) => rest = &rest[i + mid.len()..],
            None => return false,
        }
    }
    true
}

pub struct AppAccess {
    all_agents: bool,
    agents: Vec<String>,
    allow: Vec<String>,
    deny: Vec<String>,
    push: bool,
    /// `calls_per_min`; registered with the runtime as `{tenant}/{app}#a2a` for cluster sync.
    pub(crate) limiter: Option<Arc<Limiter>>,
}

impl AppAccess {
    fn new(c: &AppA2a) -> Self {
        Self {
            all_agents: c.agents.iter().any(|s| s == "*"),
            agents: c.agents.clone(),
            allow: c.allow_skills.clone(),
            deny: c.deny_skills.clone(),
            push: c.allow_push_notifications,
            limiter: c.calls_per_min.map(|n| {
                Arc::new(Limiter::from_limits(&Limits {
                    requests_per_min: Some(n),
                    ..Default::default()
                }))
            }),
        }
    }

    pub fn agent_allowed(&self, a: &str) -> bool {
        self.all_agents || self.agents.iter().any(|x| x == a)
    }

    fn filters_skills(&self) -> bool {
        !self.allow.is_empty() || !self.deny.is_empty()
    }

    /// `full` is `agent__skill`.
    pub fn skill_allowed(&self, full: &str) -> bool {
        !self.deny.iter().any(|g| glob(g, full))
            && (self.allow.is_empty() || self.allow.iter().any(|g| glob(g, full)))
    }

    fn skill_ok(&self, agent: &str, s: &Value) -> bool {
        s["id"]
            .as_str()
            .is_some_and(|id| self.skill_allowed(&format!("{agent}{SEP}{id}")))
    }

    /// False when the card lists skills and every one of them is denied.
    fn any_skill(&self, agent: &str, card: &Value) -> bool {
        if !self.filters_skills() {
            return true;
        }
        match card["skills"].as_array() {
            Some(sk) if !sk.is_empty() => sk.iter().any(|s| self.skill_ok(agent, s)),
            _ => true,
        }
    }
}

/// Signs and verifies task and context ids.
#[derive(Clone)]
pub struct IdSigner {
    mac: HmacSha,
}

fn process_secret() -> &'static [u8; 32] {
    static S: OnceLock<[u8; 32]> = OnceLock::new();
    S.get_or_init(rand::random)
}

impl IdSigner {
    fn new(secret: &[u8]) -> Self {
        Self {
            mac: HmacSha::new_from_slice(secret).expect("hmac accepts any key length"),
        }
    }

    fn keyed(&self, kind: u8, app: &str, agent: &str, raw: &str) -> HmacSha {
        let mut m = self.mac.clone();
        m.update(&[kind]);
        m.update(app.as_bytes());
        m.update(&[0]);
        m.update(agent.as_bytes());
        m.update(&[0]);
        m.update(raw.as_bytes());
        m
    }

    pub fn sign(&self, kind: u8, app: &str, agent: &str, raw: &str) -> String {
        let tag = self.keyed(kind, app, agent, raw).finalize().into_bytes();
        let mut s = String::with_capacity(raw.len() + 1 + MAC_B64_LEN);
        s.push_str(raw);
        s.push(ID_SEP);
        B64.encode_string(&tag[..MAC_LEN], &mut s);
        s
    }

    /// The upstream id inside `id`, if `id` was signed for this app and agent.
    pub fn verify<'a>(&self, kind: u8, app: &str, agent: &str, id: &'a str) -> Option<&'a str> {
        let (raw, t) = id.rsplit_once(ID_SEP)?;
        if t.len() != MAC_B64_LEN {
            return None;
        }
        let mut tag = [0u8; MAC_LEN + 2];
        let n = B64.decode_slice(t, &mut tag).ok()?;
        if n != MAC_LEN {
            return None;
        }
        self.keyed(kind, app, agent, raw)
            .verify_truncated_left(&tag[..MAC_LEN])
            .ok()?;
        Some(raw)
    }

    /// Per-app namespace for context ids the client made up itself.
    fn scope(&self, app: &str, agent: &str) -> String {
        let tag = self.keyed(b's', app, agent, "").finalize().into_bytes();
        B64.encode(&tag[..9])
    }
}

const TASK: u8 = b't';
const CTX: u8 = b'c';

/// Id rewriting for one app and agent.
#[derive(Clone)]
struct Ids {
    s: IdSigner,
    app: Arc<str>,
    agent: Arc<str>,
}

fn rpc_error(code: i64, msg: impl Into<String>) -> (i64, String) {
    (code, msg.into())
}

impl Ids {
    fn task_in(&self, v: &mut Value) -> Result<(), (i64, String)> {
        match v {
            Value::String(id) => match self.s.verify(TASK, &self.app, &self.agent, id) {
                Some(raw) => {
                    *id = raw.to_string();
                    Ok(())
                }
                None => Err(rpc_error(TASK_NOT_FOUND, "task not found")),
            },
            Value::Null => Ok(()),
            _ => Err(rpc_error(INVALID_PARAMS, "task id must be a string")),
        }
    }

    fn ctx_in(&self, v: &mut Value) -> Result<(), (i64, String)> {
        match v {
            Value::String(id) => {
                *id = match self.s.verify(CTX, &self.app, &self.agent, id) {
                    Some(raw) => raw.to_string(),
                    // A context id the client chose: keep it out of other apps' contexts.
                    None => format!("{id}@{}", self.s.scope(&self.app, &self.agent)),
                };
                Ok(())
            }
            Value::Null => Ok(()),
            _ => Err(rpc_error(INVALID_PARAMS, "contextId must be a string")),
        }
    }

    fn msg_in(&self, m: &mut Value) -> Result<(), (i64, String)> {
        let Some(o) = m.as_object_mut() else {
            return Err(rpc_error(
                INVALID_PARAMS,
                "params.message must be an object",
            ));
        };
        if let Some(t) = o.get_mut("taskId") {
            self.task_in(t)?;
        }
        if let Some(c) = o.get_mut("contextId") {
            self.ctx_in(c)?;
        }
        if let Some(r) = o.get_mut("referenceTaskIds") {
            match r {
                Value::Array(a) => {
                    for t in a {
                        self.task_in(t)?;
                    }
                }
                Value::Null => {}
                _ => {
                    return Err(rpc_error(
                        INVALID_PARAMS,
                        "referenceTaskIds must be an array",
                    ));
                }
            }
        }
        Ok(())
    }

    fn out(&self, kind: u8, o: &mut Map<String, Value>, key: &str) {
        if let Some(Value::String(s)) = o.get_mut(key) {
            *s = self.s.sign(kind, &self.app, &self.agent, s);
        }
    }

    fn msg_out(&self, m: &mut Value) {
        let Some(o) = m.as_object_mut() else { return };
        self.out(TASK, o, "taskId");
        self.out(CTX, o, "contextId");
        if let Some(Value::Array(a)) = o.get_mut("referenceTaskIds") {
            for t in a {
                if let Value::String(s) = t {
                    *s = self.s.sign(TASK, &self.app, &self.agent, s);
                }
            }
        }
    }

    fn status_out(&self, o: &mut Map<String, Value>) {
        if let Some(m) = o.get_mut("status").and_then(|s| s.get_mut("message")) {
            self.msg_out(m);
        }
    }

    /// Sign the ids in a `result`: a Task, Message, status or artifact update event, or
    /// one or more TaskPushNotificationConfigs.
    fn result_out(&self, r: &mut Value) {
        match r {
            Value::Array(a) => a.iter_mut().for_each(|v| self.result_out(v)),
            Value::Object(o) => match o.get("kind").and_then(Value::as_str) {
                Some("task") => {
                    self.out(TASK, o, "id");
                    self.out(CTX, o, "contextId");
                    self.status_out(o);
                    if let Some(Value::Array(h)) = o.get_mut("history") {
                        h.iter_mut().for_each(|m| self.msg_out(m));
                    }
                }
                Some("message") => self.msg_out(r),
                Some("status-update") => {
                    self.out(TASK, o, "taskId");
                    self.out(CTX, o, "contextId");
                    self.status_out(o);
                }
                Some("artifact-update") => {
                    self.out(TASK, o, "taskId");
                    self.out(CTX, o, "contextId");
                }
                _ => self.out(TASK, o, "taskId"),
            },
            _ => {}
        }
    }

    /// Verify and strip the ids a client sent, and apply the push-notification policy.
    fn request_in(
        &self,
        method: &str,
        params: &mut Value,
        push: bool,
    ) -> Result<(), (i64, String)> {
        let no_push = || {
            rpc_error(
                PUSH_NOT_SUPPORTED,
                "push notifications are not allowed for this app",
            )
        };
        let Some(p) = params.as_object_mut() else {
            return Err(rpc_error(INVALID_PARAMS, "params must be an object"));
        };
        match method {
            "message/send" | "message/stream" => {
                if !push
                    && p.get("configuration")
                        .and_then(|c| c.get("pushNotificationConfig"))
                        .is_some_and(|v| !v.is_null())
                {
                    return Err(no_push());
                }
                match p.get_mut("message") {
                    Some(m) => self.msg_in(m),
                    None => Err(rpc_error(INVALID_PARAMS, "params.message is required")),
                }
            }
            m if m.starts_with("tasks/pushNotificationConfig/") && !push => Err(no_push()),
            "tasks/pushNotificationConfig/set" => match p.get_mut("taskId") {
                Some(t @ Value::String(_)) => self.task_in(t),
                _ => Err(rpc_error(INVALID_PARAMS, "params.taskId is required")),
            },
            _ => match p.get_mut("id") {
                Some(t @ Value::String(_)) => self.task_in(t),
                _ => Err(rpc_error(INVALID_PARAMS, "params.id is required")),
            },
        }
    }
}

/// A fixed label for each method we forward; `None` for methods we refuse.
fn method_info(m: &str) -> Option<(&'static str, bool)> {
    Some(match m {
        "message/send" => ("message/send", false),
        "message/stream" => ("message/stream", true),
        "tasks/get" => ("tasks/get", false),
        "tasks/cancel" => ("tasks/cancel", false),
        "tasks/resubscribe" => ("tasks/resubscribe", true),
        "tasks/pushNotificationConfig/set" => ("tasks/pushNotificationConfig/set", false),
        "tasks/pushNotificationConfig/get" => ("tasks/pushNotificationConfig/get", false),
        "tasks/pushNotificationConfig/list" => ("tasks/pushNotificationConfig/list", false),
        "tasks/pushNotificationConfig/delete" => ("tasks/pushNotificationConfig/delete", false),
        _ => return None,
    })
}

/// Replace `${VAR}` with the environment variable's value.
fn expand_env(s: &str) -> Result<String> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find("${") {
        out.push_str(&rest[..i]);
        let after = &rest[i + 2..];
        let Some(j) = after.find('}') else {
            bail!("unterminated `${{` in `{s}`");
        };
        let var = &after[..j];
        out.push_str(&std::env::var(var).with_context(|| format!("env var {var} is not set"))?);
        rest = &after[j + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn origin(url: &str) -> Result<&str> {
    let scheme_end = url.find("://").context("url needs a scheme")? + 3;
    let end = url[scheme_end..]
        .find(['/', '?', '#'])
        .map_or(url.len(), |i| scheme_end + i);
    Ok(&url[..end])
}

struct CachedCard {
    expires: Instant,
    card: Arc<Value>,
}

pub struct Agent {
    pub name: Arc<str>,
    url: String,
    card_url: String,
    headers: reqwest::header::HeaderMap,
    timeout: Duration,
    card_ttl: Duration,
    client: reqwest::Client,
    card: Mutex<Option<CachedCard>>,
    card_lock: tokio::sync::Mutex<()>,
}

impl Agent {
    fn new(name: &str, c: &A2aAgentConfig) -> Result<Self> {
        let ctx = || format!("a2a agent `{name}`");
        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(e) = &c.token_env {
            let t =
                std::env::var(e).with_context(|| format!("{}: env var {e} is not set", ctx()))?;
            headers.insert(
                header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {t}"))
                    .with_context(|| format!("{}: invalid token", ctx()))?,
            );
        }
        for (k, v) in &c.headers {
            let v = expand_env(v).with_context(ctx)?;
            headers.insert(
                reqwest::header::HeaderName::from_bytes(k.as_bytes())
                    .with_context(|| format!("{}: invalid header name `{k}`", ctx()))?,
                HeaderValue::from_str(&v)
                    .with_context(|| format!("{}: invalid value for header `{k}`", ctx()))?,
            );
        }
        let card_url = match &c.card_url {
            Some(u) => u.clone(),
            None => format!(
                "{}/.well-known/agent-card.json",
                origin(&c.url).with_context(ctx)?
            ),
        };
        let timeout = Duration::from_millis(c.timeout_ms);
        Ok(Self {
            name: Arc::from(name),
            url: c.url.clone(),
            card_url,
            headers,
            timeout,
            card_ttl: Duration::from_millis(c.card_ttl_ms),
            client: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .read_timeout(timeout)
                .pool_idle_timeout(Duration::from_secs(90))
                .tcp_nodelay(true)
                .build()?,
            card: Mutex::new(None),
            card_lock: tokio::sync::Mutex::new(()),
        })
    }

    fn cached(&self, fresh_only: bool) -> Option<Arc<Value>> {
        self.card
            .lock()
            .as_ref()
            .filter(|c| !fresh_only || c.expires > Instant::now())
            .map(|c| c.card.clone())
    }

    /// The upstream agent card, cached for `card_ttl_ms`. A stale card is served (and
    /// retried every 5 s) while the upstream cannot be reached.
    pub async fn card(&self) -> Result<Arc<Value>, String> {
        if let Some(c) = self.cached(true) {
            return Ok(c);
        }
        let _g = self.card_lock.lock().await;
        if let Some(c) = self.cached(true) {
            return Ok(c);
        }
        match self.fetch_card().await {
            Ok(v) => {
                let v = Arc::new(v);
                *self.card.lock() = Some(CachedCard {
                    expires: Instant::now() + self.card_ttl,
                    card: v.clone(),
                });
                Ok(v)
            }
            Err(e) => {
                let mut g = self.card.lock();
                match g.as_mut() {
                    Some(c) => {
                        tracing::warn!(agent = %self.name, error = %e, "a2a card refresh failed; serving stale card");
                        c.expires = Instant::now() + self.card_ttl.min(Duration::from_secs(5));
                        Ok(c.card.clone())
                    }
                    None => Err(e),
                }
            }
        }
    }

    async fn fetch_card(&self) -> Result<Value, String> {
        let resp = self
            .client
            .get(&self.card_url)
            .headers(self.headers.clone())
            .timeout(self.timeout.min(Duration::from_secs(10)))
            .send()
            .await
            .map_err(|e| format!("agent `{}` card: {}", self.name, e.without_url()))?;
        if !resp.status().is_success() {
            return Err(format!(
                "agent `{}` card: HTTP {}",
                self.name,
                resp.status()
            ));
        }
        let b = read_limited(resp, MAX_CARD_BYTES)
            .await
            .map_err(|e| format!("agent `{}` card: {e}", self.name))?;
        match serde_json::from_slice::<Value>(&b) {
            Ok(v @ Value::Object(_)) => Ok(v),
            _ => Err(format!("agent `{}` card is not a JSON object", self.name)),
        }
    }
}

async fn read_limited(resp: reqwest::Response, max: usize) -> Result<Bytes, String> {
    match resp.content_length() {
        Some(n) if n as usize > max => return Err("response too large".into()),
        // Known length within bounds: hyper enforces the framing.
        Some(_) => return resp.bytes().await.map_err(|e| e.without_url().to_string()),
        None => {}
    }
    let mut s = resp.bytes_stream();
    let mut buf = bytes::BytesMut::new();
    while let Some(c) = s.next().await {
        let c = c.map_err(|e| e.without_url().to_string())?;
        if buf.len() + c.len() > max {
            return Err("response too large".into());
        }
        buf.extend_from_slice(&c);
    }
    Ok(buf.freeze())
}

pub struct A2aHub {
    pub agents: BTreeMap<String, Arc<Agent>>,
    pub apps: HashMap<Arc<str>, AppAccess>,
    signer: IdSigner,
    public_url: Option<String>,
    pub max_body_bytes: usize,
}

impl A2aHub {
    pub fn build(cfg: &Config) -> Result<Self> {
        let mut agents = BTreeMap::new();
        for (name, c) in &cfg.a2a_agents {
            agents.insert(name.clone(), Arc::new(Agent::new(name, c)?));
        }
        let mut apps = HashMap::new();
        for t in &cfg.tenants {
            for a in &t.apps {
                if let Some(m) = &a.a2a {
                    apps.insert(Arc::from(format!("{}/{}", t.id, a.id)), AppAccess::new(m));
                }
            }
        }
        let g = &cfg.a2a_gateway;
        let signer = match &g.task_secret_env {
            Some(e) => {
                let s = std::env::var(e)
                    .with_context(|| format!("a2a_gateway: env var {e} is not set"))?;
                if s.len() < 32 {
                    bail!("a2a_gateway: the secret in {e} must be at least 32 bytes");
                }
                IdSigner::new(s.as_bytes())
            }
            None => IdSigner::new(process_secret()),
        };
        Ok(Self {
            agents,
            apps,
            signer,
            public_url: g
                .public_url
                .as_ref()
                .map(|u| u.trim_end_matches('/').to_string()),
            max_body_bytes: g.max_body_bytes,
        })
    }

    fn base_url(&self, headers: &HeaderMap, tls: bool) -> String {
        if let Some(u) = &self.public_url {
            return u.clone();
        }
        let h = |n: &str| headers.get(n).and_then(|v| v.to_str().ok());
        let proto = match h("x-forwarded-proto") {
            Some(p @ ("http" | "https")) => p,
            _ if tls => "https",
            _ => "http",
        };
        let host = h("x-forwarded-host")
            .or_else(|| h("host"))
            .filter(|s| {
                !s.is_empty()
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-.:[]_".contains(&b))
            })
            .unwrap_or("localhost");
        format!("{proto}://{host}")
    }
}

/// The card as this app sees it, or `None` if every skill is denied.
fn rewrite_card(card: &Value, agent: &str, base: &str, access: &AppAccess) -> Option<Value> {
    let mut c = card.clone();
    let o = c.as_object_mut()?;
    if let Some(Value::Array(sk)) = o.get_mut("skills")
        && access.filters_skills()
    {
        let n = sk.len();
        sk.retain(|s| access.skill_ok(agent, s));
        if n > 0 && sk.is_empty() {
            return None;
        }
    }
    let url = format!("{base}/a2a/{agent}");
    o.insert(
        "additionalInterfaces".into(),
        json!([{"url": url, "transport": "JSONRPC"}]),
    );
    o.insert("url".into(), Value::String(url));
    o.insert("preferredTransport".into(), json!("JSONRPC"));
    o.insert(
        "securitySchemes".into(),
        json!({"kaproxy": {"type": "http", "scheme": "bearer", "description": "KAproxy app key or JWT"}}),
    );
    o.insert("security".into(), json!([{"kaproxy": []}]));
    o.insert("supportsAuthenticatedExtendedCard".into(), json!(false));
    // Signatures cover the upstream card and no longer match.
    o.remove("signatures");
    if !access.push
        && let Some(Value::Object(cap)) = o.get_mut("capabilities")
    {
        cap.insert("pushNotifications".into(), json!(false));
    }
    Some(c)
}

fn json_response(status: StatusCode, v: &Value) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        v.to_string(),
    )
        .into_response()
}

fn rpc_err(status: StatusCode, id: &Value, code: i64, msg: &str) -> Response {
    json_response(
        status,
        &json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": msg}}),
    )
}

type Peer = Option<axum::Extension<PeerIdentity>>;

async fn authenticate(
    s: &AppState,
    rt: &crate::runtime::Runtime,
    headers: &HeaderMap,
    peer: &Peer,
) -> Result<Principal, Response> {
    match rt
        .auth
        .authenticate(headers, peer.as_ref().map(|p| &p.0), &s.keys, &s.jwks)
        .await
    {
        Ok(p) => Ok(p),
        Err(e) => {
            let m = match e {
                AuthError::Missing => "missing API key or credentials".to_string(),
                AuthError::Invalid(m) => m,
            };
            let mut r = rpc_err(StatusCode::UNAUTHORIZED, &Value::Null, GATEWAY, &m);
            r.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
            Err(r)
        }
    }
}

fn not_found(agent: &str) -> Response {
    rpc_err(
        StatusCode::NOT_FOUND,
        &Value::Null,
        GATEWAY,
        &format!("a2a agent `{agent}` not found"),
    )
}

/// `GET /a2a`: the cards of every agent this app may use.
pub async fn list(State(s): State<Arc<AppState>>, peer: Peer, headers: HeaderMap) -> Response {
    let rt = s.runtime.load_full();
    let p = match authenticate(&s, &rt, &headers, &peer).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    let hub = &rt.a2a;
    let Some(access) = hub.apps.get(&p.app_key) else {
        return json_response(StatusCode::OK, &json!([]));
    };
    let base = hub.base_url(&headers, rt.tls.is_some());
    let agents: Vec<_> = hub
        .agents
        .values()
        .filter(|a| access.agent_allowed(&a.name))
        .collect();
    let cards = futures::future::join_all(agents.iter().map(|a| a.card())).await;
    let mut out = Vec::with_capacity(cards.len());
    for (a, c) in agents.iter().zip(cards) {
        match c {
            Ok(c) => out.extend(rewrite_card(&c, &a.name, &base, access)),
            Err(e) => {
                tracing::warn!(agent = %a.name, error = %e, "a2a card fetch failed; skipping agent")
            }
        }
    }
    json_response(StatusCode::OK, &Value::Array(out))
}

/// `GET /a2a/{agent}` and `GET /a2a/{agent}/.well-known/agent-card.json` (or `agent.json`).
pub async fn card(
    State(s): State<Arc<AppState>>,
    peer: Peer,
    Path(agent): Path<String>,
    headers: HeaderMap,
) -> Response {
    let rt = s.runtime.load_full();
    let p = match authenticate(&s, &rt, &headers, &peer).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    let hub = &rt.a2a;
    let (Some(access), Some(up)) = (hub.apps.get(&p.app_key), hub.agents.get(&agent)) else {
        return not_found(&agent);
    };
    if !access.agent_allowed(&agent) {
        return not_found(&agent);
    }
    match up.card().await {
        Ok(c) => match rewrite_card(
            &c,
            &agent,
            &hub.base_url(&headers, rt.tls.is_some()),
            access,
        ) {
            Some(c) => json_response(StatusCode::OK, &c),
            None => not_found(&agent),
        },
        Err(e) => {
            tracing::warn!(agent = %agent, error = %e, "a2a card fetch failed");
            rpc_err(
                StatusCode::BAD_GATEWAY,
                &Value::Null,
                GATEWAY,
                &format!("agent `{agent}` card unavailable"),
            )
        }
    }
}

/// Metrics and the audit line for one call, emitted when dropped (also when a client
/// abandons a stream).
struct Done {
    t0: Instant,
    p: Arc<Principal>,
    agent: Arc<str>,
    method: &'static str,
    outcome: &'static str,
    span: tracing::Span,
}

impl Drop for Done {
    fn drop(&mut self) {
        let p = &self.p;
        let d = self.t0.elapsed();
        counter!("kaproxy_a2a_requests_total", "tenant" => p.tenant.to_string(), "app" => p.app.to_string(),
            "agent" => self.agent.to_string(), "method" => self.method, "outcome" => self.outcome)
        .increment(1);
        histogram!("kaproxy_a2a_request_duration_seconds", "agent" => self.agent.to_string(), "method" => self.method)
            .record(d.as_secs_f64());
        if self.outcome != "ok" {
            self.span.record("error.type", self.outcome);
        }
        tracing::info!(tenant = %p.tenant, app = %p.app, key = %p.key_id, agent = %self.agent,
            method = self.method, outcome = self.outcome, duration_ms = d.as_millis() as u64, "a2a call");
    }
}

/// `POST /a2a/{agent}`: forward one JSON-RPC request.
pub async fn post(
    State(s): State<Arc<AppState>>,
    peer: Peer,
    Path(agent): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let rt = s.runtime.load_full();
    let p = match authenticate(&s, &rt, &headers, &peer).await {
        Ok(p) => Arc::new(p),
        Err(r) => return r,
    };
    let hub = &rt.a2a;
    let Some(access) = hub.apps.get(&p.app_key) else {
        return rpc_err(
            StatusCode::FORBIDDEN,
            &Value::Null,
            GATEWAY,
            &format!("app `{}` has no A2A access", p.app_key),
        );
    };
    let Some(up) = hub.agents.get(&agent) else {
        tracing::info!(tenant = %p.tenant, app = %p.app, key = %p.key_id, agent = ?agent, outcome = "not_found", "a2a call");
        return not_found(&agent);
    };
    let mut done = Done {
        t0: Instant::now(),
        p: p.clone(),
        agent: up.name.clone(),
        method: "other",
        outcome: "denied",
        span: tracing::Span::none(),
    };
    if !access.agent_allowed(&agent) {
        return not_found(&agent);
    }
    if body.len() > hub.max_body_bytes {
        done.outcome = "too_large";
        return rpc_err(
            StatusCode::PAYLOAD_TOO_LARGE,
            &Value::Null,
            INVALID_REQUEST,
            "request body too large",
        );
    }
    let mut msg: Value = match serde_json::from_slice(&body) {
        Ok(v @ Value::Object(_)) => v,
        Ok(_) => {
            done.outcome = "invalid";
            return rpc_err(
                StatusCode::BAD_REQUEST,
                &Value::Null,
                INVALID_REQUEST,
                "expected one JSON-RPC request object",
            );
        }
        Err(e) => {
            done.outcome = "invalid";
            return rpc_err(
                StatusCode::BAD_REQUEST,
                &Value::Null,
                PARSE_ERROR,
                &format!("parse error: {e}"),
            );
        }
    };
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let Some(method) = msg.get("method").and_then(Value::as_str) else {
        done.outcome = "invalid";
        return rpc_err(StatusCode::OK, &id, INVALID_REQUEST, "missing `method`");
    };
    let Some((method, streams)) = method_info(method) else {
        done.outcome = "unsupported";
        return rpc_err(
            StatusCode::OK,
            &id,
            METHOD_NOT_FOUND,
            &format!("method `{method}` is not supported by the gateway"),
        );
    };
    done.method = method;
    let ids = Ids {
        s: hub.signer.clone(),
        app: p.app_key.clone(),
        agent: up.name.clone(),
    };
    let params = msg
        .as_object_mut()
        .map(|o| o.entry("params").or_insert_with(|| json!({})));
    if let Some(params) = params
        && let Err((code, m)) = ids.request_in(method, params, access.push)
    {
        done.outcome = if code == TASK_NOT_FOUND {
            "task_not_found"
        } else {
            "denied"
        };
        return rpc_err(StatusCode::OK, &id, code, &m);
    }
    if access.filters_skills() {
        match up.card().await {
            Ok(c) if !access.any_skill(&agent, &c) => return not_found(&agent),
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(agent = %agent, error = %e, "a2a card fetch failed; refusing call");
                done.outcome = "upstream_error";
                return rpc_err(
                    StatusCode::BAD_GATEWAY,
                    &id,
                    INTERNAL,
                    &format!("agent `{agent}` card unavailable"),
                );
            }
        }
    }

    let _admission = match &access.limiter {
        Some(l) => match ratelimit::try_admit(std::slice::from_ref(l), Cost::default()) {
            Ok(a) => Some(a),
            Err(r) => {
                done.outcome = "rate_limited";
                let wait = match r {
                    Rejection::Rate(w) | Rejection::Budget(w) => w,
                    Rejection::Concurrency => Duration::from_secs(1),
                };
                let mut resp = json_response(
                    StatusCode::TOO_MANY_REQUESTS,
                    &json!({"jsonrpc": "2.0", "id": id, "error": {"code": GATEWAY,
                        "message": format!("A2A rate limit for `{}` reached", p.app_key),
                        "data": {"retry_after_ms": wait.as_millis() as u64}}}),
                );
                resp.headers_mut().insert(
                    header::RETRY_AFTER,
                    HeaderValue::from(wait.as_secs().max(1)),
                );
                return resp;
            }
        },
        None => None,
    };
    let span = tracing::info_span!(
        "invoke_agent",
        otel.name = format!("invoke_agent {agent}"),
        otel.kind = "client",
        gen_ai.operation.name = "invoke_agent",
        gen_ai.agent.name = &*up.name,
        a2a.method = method,
        kaproxy.tenant = &*p.tenant,
        kaproxy.app = &*p.app,
        error.type = tracing::field::Empty,
    );
    crate::telemetry::adopt_parent(&span, &headers);
    done.span = span.clone();

    let mut rb = up
        .client
        .post(&up.url)
        .headers(up.headers.clone())
        .header(header::CONTENT_TYPE, "application/json")
        .header(
            header::ACCEPT,
            if streams {
                "text/event-stream"
            } else {
                "application/json"
            },
        )
        .body(serde_json::to_vec(&msg).unwrap_or_default());
    if !streams {
        rb = rb.timeout(up.timeout);
    }
    for h in ["x-a2a-extensions", "a2a-extensions"] {
        if let Some(v) = headers.get(h) {
            rb = rb.header(h, v.clone());
        }
    }
    if crate::telemetry::enabled() {
        let mut h = reqwest::header::HeaderMap::new();
        crate::telemetry::inject(&span, &mut h);
        rb = rb.headers(h);
    }
    let resp = match rb.send().instrument(span.clone()).await {
        Ok(r) => r,
        Err(e) => {
            done.outcome = if e.is_timeout() {
                "timeout"
            } else {
                "upstream_error"
            };
            return rpc_err(
                StatusCode::BAD_GATEWAY,
                &id,
                INTERNAL,
                &format!("agent `{agent}` unreachable: {}", e.without_url()),
            );
        }
    };
    if !resp.status().is_success() {
        done.outcome = "upstream_error";
        return rpc_err(
            StatusCode::BAD_GATEWAY,
            &id,
            INTERNAL,
            &format!("agent `{agent}`: HTTP {}", resp.status()),
        );
    }
    let sse = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|c| c.starts_with("text/event-stream"));
    if sse {
        done.outcome = "client_closed";
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .body(Body::from_stream(InSpan {
                s: Box::pin(sse_rewrite(resp, ids, id, done)),
                span,
            }))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    let b = match read_limited(resp, MAX_RESPONSE_BYTES)
        .instrument(span.clone())
        .await
    {
        Ok(b) => b,
        Err(e) => {
            done.outcome = "upstream_error";
            return rpc_err(
                StatusCode::BAD_GATEWAY,
                &id,
                INTERNAL,
                &format!("agent `{agent}`: {e}"),
            );
        }
    };
    let mut v: Value = match serde_json::from_slice(&b) {
        Ok(v @ Value::Object(_)) => v,
        _ => {
            done.outcome = "upstream_error";
            return rpc_err(
                StatusCode::BAD_GATEWAY,
                &id,
                -32006,
                &format!("agent `{agent}` sent an invalid JSON-RPC response"),
            );
        }
    };
    match v.get_mut("result") {
        Some(r) => {
            ids.result_out(r);
            done.outcome = "ok";
        }
        None => done.outcome = "agent_error",
    }
    json_response(StatusCode::OK, &v)
}

/// Rewrite the ids in each event of an upstream SSE stream as it arrives.
fn sse_rewrite(
    resp: reqwest::Response,
    ids: Ids,
    rpc_id: Value,
    done: Done,
) -> impl Stream<Item = Result<Bytes, std::io::Error>> {
    async_stream::stream! {
        let mut done = done;
        let mut p = SseParser::new();
        let mut body = resp.bytes_stream();
        let mut pending = 0usize;
        let mut failed = None;
        while let Some(chunk) = body.next().await {
            let chunk = match chunk {
                Ok(c) => c,
                Err(e) => {
                    failed = Some(if e.is_timeout() { "timeout" } else { "upstream_error" });
                    break;
                }
            };
            pending += chunk.len();
            let evs = p.feed(&chunk);
            if evs.is_empty() {
                if pending > MAX_EVENT_BYTES {
                    failed = Some("upstream_error");
                    break;
                }
                continue;
            }
            pending = 0;
            let mut out = Vec::with_capacity(chunk.len() + 64);
            for ev in evs {
                out.extend_from_slice(&rewrite_event(&ids, ev.event.as_deref(), &ev.data));
            }
            yield Ok(Bytes::from(out));
        }
        match failed {
            None => {
                for ev in p.finish() {
                    yield Ok(rewrite_event(&ids, ev.event.as_deref(), &ev.data));
                }
                done.outcome = "ok";
            }
            Some(o) => {
                done.outcome = o;
                let e = json!({"jsonrpc": "2.0", "id": rpc_id, "error": {"code": INTERNAL,
                    "message": format!("agent `{}` stream ended unexpectedly", ids.agent)}});
                yield Ok(frame(None, &e.to_string()));
            }
        }
    }
}

fn rewrite_event(ids: &Ids, event: Option<&str>, data: &str) -> Bytes {
    match serde_json::from_str::<Value>(data) {
        Ok(mut v) => {
            if let Some(r) = v.get_mut("result") {
                ids.result_out(r);
            }
            frame(event, &v.to_string())
        }
        Err(_) => frame(event, data),
    }
}

/// Enters `span` around every poll, so upstream reads are attributed to the call's span.
struct InSpan<S> {
    s: Pin<Box<S>>,
    span: tracing::Span,
}

impl<S: Stream> Stream for InSpan<S> {
    type Item = S::Item;
    fn poll_next(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Option<S::Item>> {
        let this = self.get_mut();
        let _e = this.span.enter();
        this.s.as_mut().poll_next(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(app: &str) -> Ids {
        Ids {
            s: IdSigner::new(b"0123456789abcdef0123456789abcdef"),
            app: Arc::from(app),
            agent: Arc::from("a"),
        }
    }

    #[test]
    fn globs() {
        assert!(glob("*", "a__b"));
        assert!(glob("a__*", "a__x"));
        assert!(!glob("a__*", "b__x"));
        assert!(!glob("ab*ba", "aba"));
    }

    #[test]
    fn ids_roundtrip_and_isolate() {
        let a = ids("t/a");
        let b = ids("t/b");
        let signed = a.s.sign(TASK, "t/a", "a", "task-1");
        assert_eq!(a.s.verify(TASK, "t/a", "a", &signed), Some("task-1"));
        assert_eq!(b.s.verify(TASK, "t/b", "a", &signed), None);
        assert_eq!(a.s.verify(CTX, "t/a", "a", &signed), None);
        assert_eq!(a.s.verify(TASK, "t/a", "other", &signed), None);
        for bad in [
            "",
            "~",
            "task-1",
            "task-1~",
            "task-1~AAAAAAAAAAAAAAAAAAAAAA",
            "x~é",
        ] {
            assert_eq!(a.s.verify(TASK, "t/a", "a", bad), None);
        }

        let mut r = json!({"kind": "task", "id": "t1", "contextId": "c1",
            "status": {"state": "working", "message": {"kind": "message", "taskId": "t1", "contextId": "c1"}},
            "history": [{"kind": "message", "taskId": "t1", "referenceTaskIds": ["t0"]}]});
        a.result_out(&mut r);
        let mut req = json!({"id": r["id"]});
        a.request_in("tasks/get", &mut req, false).unwrap();
        assert_eq!(req["id"], "t1");
        let mut req = json!({"id": r["id"]});
        assert_eq!(
            b.request_in("tasks/get", &mut req, false).unwrap_err().0,
            TASK_NOT_FOUND
        );
        let mut m = r["history"][0].clone();
        a.msg_in(&mut m).unwrap();
        assert_eq!(m["referenceTaskIds"][0], "t0");
        let mut m = json!({"message": {"contextId": "mine"}});
        a.request_in("message/send", &mut m, false).unwrap();
        let ctx_a = m["message"]["contextId"].as_str().unwrap().to_string();
        let mut m = json!({"message": {"contextId": "mine"}});
        b.request_in("message/send", &mut m, false).unwrap();
        assert_ne!(ctx_a, m["message"]["contextId"]);
        let mut m = json!({"message": {}, "configuration": {"pushNotificationConfig": {"url": "http://x"}}});
        assert_eq!(
            a.request_in("message/send", &mut m, false).unwrap_err().0,
            PUSH_NOT_SUPPORTED
        );
        assert!(a.request_in("message/send", &mut m, true).is_ok());
    }

    #[test]
    fn env_expansion_and_origin() {
        unsafe { std::env::set_var("KAP_A2A_T", "v") };
        assert_eq!(expand_env("Bearer ${KAP_A2A_T}!").unwrap(), "Bearer v!");
        assert!(expand_env("${KAP_A2A_NOPE}").is_err());
        assert!(expand_env("${x").is_err());
        assert_eq!(origin("https://h:1/a/b?q").unwrap(), "https://h:1");
        assert_eq!(origin("http://h").unwrap(), "http://h");
    }
}
