//! MCP gateway: one Streamable-HTTP endpoint (`POST /mcp`) that aggregates the tools of the
//! upstream MCP servers an app may use, with per-tool authorization, rate limits, credential
//! injection, metrics and traces. `POST /mcp/{server}` exposes a single server unprefixed.
//!
//! Tools and prompts are named `server__name` on the aggregated endpoint. Resource URIs are
//! namespaced as `kaproxy://{server}/{original uri}` (the original URI verbatim, so the
//! mapping is a plain prefix that also works for RFC 6570 `uriTemplate`s); see [`ns_uri`].
//! The gateway keeps its own session with each upstream (initialize, `Mcp-Session-Id`,
//! re-initialize on 404) and is stateless towards clients, so any gateway instance can serve
//! any client request.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use metrics::{counter, histogram};
use parking_lot::{Mutex, RwLock};
use serde_json::{Value, json};
use tracing::Instrument;

use crate::auth::{AuthError, Principal};
use crate::config::{AppMcp, Config, Limits, McpServerConfig};
use crate::ratelimit::{self, Cost, Limiter, Rejection};
use crate::server::AppState;
use crate::sse::SseParser;

pub const SEP: &str = "__";
/// Scheme of namespaced resource URIs on the aggregated endpoint.
pub const URI_SCHEME: &str = "kaproxy://";
/// How long `initialize` waits for upstream sessions to learn their capabilities.
const INIT_WAIT: Duration = Duration::from_secs(3);
const PROTOCOLS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];

#[derive(Debug)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
}

impl RpcError {
    fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }
    fn json(&self) -> Value {
        let mut e = json!({"code": self.code, "message": self.message});
        if let Some(d) = &self.data {
            e["data"] = d.clone();
        }
        e
    }
}

/// `*` matches any run of characters; everything else is literal.
fn glob(p: &str, s: &str) -> bool {
    let parts: Vec<&str> = p.split('*').collect();
    if parts.len() == 1 {
        return p == s;
    }
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    if !s.starts_with(first)
        || !s[first.len()..].ends_with(last)
        || s.len() < first.len() + last.len()
    {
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

/// `kaproxy://{server}/{uri}`: the upstream URI is kept verbatim after the first `/` that
/// follows the server name, so [`split_uri`] reverses it exactly and template variables keep
/// their meaning.
pub fn ns_uri(server: &str, uri: &str) -> String {
    format!("{URI_SCHEME}{server}/{uri}")
}

/// Inverse of [`ns_uri`]: `(server, original uri)`.
pub fn split_uri(uri: &str) -> Option<(&str, &str)> {
    let (server, rest) = uri.strip_prefix(URI_SCHEME)?.split_once('/')?;
    (!server.is_empty()).then_some((server, rest))
}

/// Allow and deny globs over `server__item`.
#[derive(Default)]
pub struct Globs {
    allow: Vec<String>,
    deny: Vec<String>,
}

impl Globs {
    fn new(allow: &[String], deny: &[String]) -> Self {
        Self {
            allow: allow.to_vec(),
            deny: deny.to_vec(),
        }
    }

    pub fn allows(&self, full: &str) -> bool {
        !self.deny.iter().any(|g| glob(g, full))
            && (self.allow.is_empty() || self.allow.iter().any(|g| glob(g, full)))
    }

    /// Like [`Self::allows`] for `server__item`, without allocating when there are no globs.
    fn allows_in(&self, server: &str, item: &str) -> bool {
        self.allow.is_empty() && self.deny.is_empty()
            || self.allows(&format!("{server}{SEP}{item}"))
    }

    fn denies_all(&self) -> bool {
        self.deny.iter().any(|g| g == "*")
    }
}

pub struct AppAccess {
    all_servers: bool,
    servers: Vec<String>,
    pub tools: Globs,
    pub prompts: Globs,
    pub resources: Globs,
    limiter: Option<Arc<Limiter>>,
}

impl AppAccess {
    fn new(c: &AppMcp) -> Self {
        Self {
            all_servers: c.servers.iter().any(|s| s == "*"),
            servers: c.servers.clone(),
            tools: Globs::new(&c.allow_tools, &c.deny_tools),
            prompts: Globs::new(&c.allow_prompts, &c.deny_prompts),
            resources: Globs::new(&c.allow_resources, &c.deny_resources),
            limiter: c.calls_per_min.map(|n| {
                Arc::new(Limiter::from_limits(&Limits {
                    requests_per_min: Some(n),
                    ..Default::default()
                }))
            }),
        }
    }

    pub fn server_allowed(&self, s: &str) -> bool {
        self.all_servers || self.servers.iter().any(|x| x == s)
    }
}

/// The list methods, each cached per upstream.
#[derive(Clone, Copy, PartialEq, Eq)]
enum List {
    Tools = 0,
    Prompts = 1,
    Resources = 2,
    Templates = 3,
}

impl List {
    fn method(self) -> &'static str {
        match self {
            List::Tools => "tools/list",
            List::Prompts => "prompts/list",
            List::Resources => "resources/list",
            List::Templates => "resources/templates/list",
        }
    }
    /// Key of the item array in the result.
    fn key(self) -> &'static str {
        match self {
            List::Tools => "tools",
            List::Prompts => "prompts",
            List::Resources => "resources",
            List::Templates => "resourceTemplates",
        }
    }
    /// Field that identifies an item.
    fn field(self) -> &'static str {
        match self {
            List::Tools | List::Prompts => "name",
            List::Resources => "uri",
            List::Templates => "uriTemplate",
        }
    }
    /// Server capability required (tools are always queried).
    fn capability(self) -> Option<&'static str> {
        match self {
            List::Tools => None,
            List::Prompts => Some("prompts"),
            List::Resources | List::Templates => Some("resources"),
        }
    }
}

/// The forwarded, policy-checked methods.
#[derive(Clone, Copy)]
enum Op {
    Tool,
    Prompt,
    Resource,
}

impl Op {
    fn method(self) -> &'static str {
        match self {
            Op::Tool => "tools/call",
            Op::Prompt => "prompts/get",
            Op::Resource => "resources/read",
        }
    }
    fn noun(self) -> &'static str {
        match self {
            Op::Tool => "tool",
            Op::Prompt => "prompt",
            Op::Resource => "resource",
        }
    }
}

type Cached = Mutex<Option<(Instant, Arc<Vec<Value>>)>>;

struct Session {
    id: Option<String>,
    version: String,
    /// The upstream's `capabilities` from its `initialize` result.
    caps: Value,
}

pub struct Upstream {
    pub name: String,
    url: String,
    token: Option<String>,
    headers: BTreeMap<String, String>,
    timeout: Duration,
    list_ttl: Duration,
    max_response: usize,
    client: reqwest::Client,
    session: RwLock<Option<Arc<Session>>>,
    init_lock: tokio::sync::Mutex<()>,
    lists: [Cached; 4],
    next_id: AtomicU64,
}

impl Upstream {
    fn new(name: &str, c: &McpServerConfig, max_response: usize) -> Result<Self> {
        let token = match &c.token_env {
            Some(e) => Some(
                std::env::var(e)
                    .with_context(|| format!("mcp server `{name}`: env var {e} is not set"))?,
            ),
            None => None,
        };
        Ok(Self {
            name: name.to_string(),
            url: c.url.clone(),
            token,
            headers: c.headers.clone(),
            timeout: Duration::from_millis(c.timeout_ms),
            list_ttl: Duration::from_millis(c.tools_ttl_ms),
            max_response,
            client: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .pool_idle_timeout(Duration::from_secs(90))
                .build()?,
            session: RwLock::new(None),
            init_lock: tokio::sync::Mutex::new(()),
            lists: Default::default(),
            next_id: AtomicU64::new(1),
        })
    }

    fn request(&self, s: Option<&Session>, body: &Value) -> reqwest::RequestBuilder {
        let mut rb = self
            .client
            .post(&self.url)
            .timeout(self.timeout)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json, text/event-stream")
            .body(serde_json::to_vec(body).unwrap());
        if let Some(t) = &self.token {
            rb = rb.bearer_auth(t);
        }
        for (k, v) in &self.headers {
            rb = rb.header(k, v);
        }
        if let Some(s) = s {
            if let Some(id) = &s.id {
                rb = rb.header("mcp-session-id", id);
            }
            rb = rb.header("mcp-protocol-version", &s.version);
        }
        if crate::telemetry::enabled() {
            let mut h = reqwest::header::HeaderMap::new();
            crate::telemetry::inject(&tracing::Span::current(), &mut h);
            rb = rb.headers(h);
        }
        rb
    }

    /// Read a JSON-RPC response to `id` from a JSON or SSE body of at most `max` bytes.
    async fn read(resp: reqwest::Response, id: u64, max: usize) -> Result<Value, RpcError> {
        let sse = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|c| c.starts_with("text/event-stream"));
        let matches = |v: &Value| v.get("id").and_then(Value::as_u64) == Some(id);
        let too_big = || RpcError::new(-32603, format!("upstream response exceeds {max} bytes"));
        if !sse {
            if resp.content_length().is_some_and(|n| n > max as u64) {
                return Err(too_big());
            }
            let mut buf = Vec::new();
            let mut body = resp.bytes_stream();
            while let Some(chunk) = body.next().await {
                let chunk =
                    chunk.map_err(|e| RpcError::new(-32603, format!("upstream body: {e}")))?;
                if buf.len() + chunk.len() > max {
                    return Err(too_big());
                }
                buf.extend_from_slice(&chunk);
            }
            let v: Value = serde_json::from_slice(&buf)
                .map_err(|e| RpcError::new(-32603, format!("upstream sent invalid JSON: {e}")))?;
            return match v {
                Value::Array(a) => a.into_iter().find(matches),
                v => Some(v),
            }
            .ok_or_else(|| RpcError::new(-32603, "upstream response has no matching id"));
        }
        let mut p = SseParser::new();
        let mut body = resp.bytes_stream();
        let mut seen = 0usize;
        while let Some(chunk) = body.next().await {
            let chunk =
                chunk.map_err(|e| RpcError::new(-32603, format!("upstream stream: {e}")))?;
            seen += chunk.len();
            if seen > max {
                return Err(too_big());
            }
            for ev in p.feed(&chunk) {
                if let Ok(v) = serde_json::from_str::<Value>(&ev.data)
                    && matches(&v)
                {
                    return Ok(v);
                }
            }
        }
        Err(RpcError::new(
            -32603,
            "upstream stream ended without a response",
        ))
    }

    async fn ensure_session(&self) -> Result<Arc<Session>, RpcError> {
        if let Some(s) = self.session.read().clone() {
            return Ok(s);
        }
        let _g = self.init_lock.lock().await;
        if let Some(s) = self.session.read().clone() {
            return Ok(s);
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let init = json!({"jsonrpc": "2.0", "id": id, "method": "initialize", "params": {
            "protocolVersion": PROTOCOLS[0],
            "capabilities": {},
            "clientInfo": {"name": "kaproxy", "version": env!("CARGO_PKG_VERSION")},
        }});
        let resp = self.request(None, &init).send().await.map_err(|e| {
            RpcError::new(
                -32603,
                format!("mcp server `{}` unreachable: {e}", self.name),
            )
        })?;
        if !resp.status().is_success() {
            return Err(RpcError::new(
                -32603,
                format!(
                    "mcp server `{}` initialize: HTTP {}",
                    self.name,
                    resp.status()
                ),
            ));
        }
        let sid = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let v = Self::read(resp, id, self.max_response).await?;
        if let Some(e) = v.get("error") {
            return Err(RpcError::new(
                -32603,
                format!("mcp server `{}` initialize: {e}", self.name),
            ));
        }
        let version = v["result"]["protocolVersion"]
            .as_str()
            .unwrap_or(PROTOCOLS[0])
            .to_string();
        let caps = v["result"]["capabilities"].clone();
        let s = Arc::new(Session {
            id: sid,
            version,
            caps,
        });
        let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        let _ = self.request(Some(&s), &note).send().await;
        *self.session.write() = Some(s.clone());
        Ok(s)
    }

    /// Call `method` upstream and return its `result`.
    pub async fn rpc(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        for attempt in 0..2 {
            let s = self.ensure_session().await?;
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let msg = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
            let resp =
                self.request(Some(&s), &msg).send().await.map_err(|e| {
                    RpcError::new(-32603, format!("mcp server `{}`: {e}", self.name))
                })?;
            if resp.status() == StatusCode::NOT_FOUND && s.id.is_some() && attempt == 0 {
                // Session expired upstream: start a new one and retry once.
                *self.session.write() = None;
                continue;
            }
            if !resp.status().is_success() {
                return Err(RpcError::new(
                    -32603,
                    format!("mcp server `{}`: HTTP {}", self.name, resp.status()),
                ));
            }
            let v = Self::read(resp, id, self.max_response).await?;
            if let Some(e) = v.get("error") {
                return Err(RpcError {
                    code: e["code"].as_i64().unwrap_or(-32603),
                    message: e["message"]
                        .as_str()
                        .unwrap_or("upstream error")
                        .to_string(),
                    data: e.get("data").cloned(),
                });
            }
            return Ok(v.get("result").cloned().unwrap_or(Value::Null));
        }
        Err(RpcError::new(
            -32603,
            "mcp session could not be re-established",
        ))
    }

    /// The server's tools, prompts, resources or templates (all pages), cached for
    /// `tools_ttl_ms`. Prompts and resources are not asked of a server that does not
    /// advertise the capability.
    async fn list(&self, k: List) -> Result<Arc<Vec<Value>>, RpcError> {
        let cache = &self.lists[k as usize];
        if let Some((at, t)) = cache.lock().as_ref()
            && at.elapsed() < self.list_ttl
        {
            return Ok(t.clone());
        }
        if let Some(cap) = k.capability()
            && self.ensure_session().await?.caps.get(cap).is_none()
        {
            let none = Arc::new(Vec::new());
            *cache.lock() = Some((Instant::now(), none.clone()));
            return Ok(none);
        }
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..100 {
            let params = match &cursor {
                Some(c) => json!({"cursor": c}),
                None => json!({}),
            };
            let r = self.rpc(k.method(), params).await?;
            if let Some(t) = r[k.key()].as_array() {
                all.extend(t.iter().cloned());
            }
            cursor = r["nextCursor"].as_str().map(str::to_string);
            if cursor.is_none() {
                break;
            }
        }
        let all = Arc::new(all);
        *cache.lock() = Some((Instant::now(), all.clone()));
        Ok(all)
    }
}

#[derive(Default)]
pub struct McpHub {
    pub servers: BTreeMap<String, Arc<Upstream>>,
    pub apps: HashMap<Arc<str>, AppAccess>,
}

impl McpHub {
    pub fn build(cfg: &Config) -> Result<Self> {
        let mut servers = BTreeMap::new();
        for (name, c) in &cfg.mcp_servers {
            servers.insert(
                name.clone(),
                Arc::new(Upstream::new(name, c, cfg.defaults.max_body_bytes)?),
            );
        }
        let mut apps = HashMap::new();
        for t in &cfg.tenants {
            for a in &t.apps {
                if let Some(m) = &a.mcp {
                    apps.insert(Arc::from(format!("{}/{}", t.id, a.id)), AppAccess::new(m));
                }
            }
        }
        Ok(Self { servers, apps })
    }
}

fn http_error(status: StatusCode, msg: &str) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32001, "message": msg}})
            .to_string(),
    )
        .into_response()
}

/// `POST /mcp` (all servers, prefixed names) and `POST /mcp/{server}` (one server).
pub async fn handle(
    State(s): State<Arc<AppState>>,
    peer: Option<axum::Extension<crate::auth::PeerIdentity>>,
    only: Option<Path<String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let rt = s.runtime.load_full();
    let principal = match rt
        .auth
        .authenticate(&headers, peer.as_ref().map(|p| &p.0), &s.keys, &s.jwks)
        .await
    {
        Ok(p) => p,
        Err(AuthError::Missing) => {
            return http_error(StatusCode::UNAUTHORIZED, "missing API key or credentials");
        }
        Err(AuthError::Invalid(m)) => return http_error(StatusCode::UNAUTHORIZED, &m),
    };
    let Some(access) = rt.mcp.apps.get(&principal.app_key) else {
        return http_error(
            StatusCode::FORBIDDEN,
            &format!("app `{}` has no MCP access", principal.app_key),
        );
    };
    let only = only.map(|p| p.0);
    if let Some(o) = &only
        && (!rt.mcp.servers.contains_key(o) || !access.server_allowed(o))
    {
        return http_error(
            StatusCode::NOT_FOUND,
            &format!("mcp server `{o}` not found"),
        );
    }
    let msg: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                [(header::CONTENT_TYPE, "application/json")],
                json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32700, "message": format!("parse error: {e}")}}).to_string(),
            )
                .into_response();
        }
    };
    let ctx = Ctx {
        hub: &rt.mcp,
        access,
        principal: &principal,
        only: only.as_deref(),
    };
    let out = match msg {
        Value::Array(msgs) => {
            let rs = futures::future::join_all(msgs.iter().map(|m| ctx.message(m))).await;
            let rs: Vec<Value> = rs.into_iter().flatten().collect();
            (!rs.is_empty()).then_some(Value::Array(rs))
        }
        m => ctx.message(&m).await,
    };
    match out {
        Some(v) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            Body::from(v.to_string()),
        )
            .into_response(),
        // Only notifications or responses: accepted, nothing to return.
        None => StatusCode::ACCEPTED.into_response(),
    }
}

/// `GET /mcp`: no server-initiated stream (allowed by the spec).
pub async fn no_stream() -> Response {
    (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "POST")]).into_response()
}

struct Ctx<'a> {
    hub: &'a McpHub,
    access: &'a AppAccess,
    principal: &'a Principal,
    only: Option<&'a str>,
}

impl Ctx<'_> {
    fn servers(&self) -> impl Iterator<Item = &Arc<Upstream>> {
        self.hub.servers.values().filter(|u| {
            self.only.is_none_or(|o| o == u.name) && self.access.server_allowed(&u.name)
        })
    }

    /// Name of a tool or prompt as this endpoint shows it.
    fn exposed(&self, server: &str, name: &str) -> String {
        match self.only {
            Some(_) => name.to_string(),
            None => format!("{server}{SEP}{name}"),
        }
    }

    /// Resource URI (or URI template) as this endpoint shows it.
    fn ns(&self, server: &str, uri: &str) -> String {
        match self.only {
            Some(_) => uri.to_string(),
            None => ns_uri(server, uri),
        }
    }

    /// `(server, upstream name)` of an exposed tool or prompt name.
    fn route_name(&self, name: &str) -> Option<(String, String)> {
        match self.only {
            Some(o) => Some((o.to_string(), name.to_string())),
            None => name
                .split_once(SEP)
                .map(|(s, t)| (s.to_string(), t.to_string())),
        }
    }

    /// `(server, upstream uri)` of an exposed resource URI.
    fn route_uri(&self, uri: &str) -> Option<(String, String)> {
        match self.only {
            Some(o) => Some((o.to_string(), uri.to_string())),
            None => split_uri(uri).map(|(s, u)| (s.to_string(), u.to_string())),
        }
    }

    /// Namespace resource URIs inside content blocks (`resource_link`, embedded `resource`).
    fn ns_content(&self, server: &str, c: &mut Value) {
        if self.only.is_some() {
            return;
        }
        let slot = match c.get("type").and_then(Value::as_str) {
            Some("resource_link") => c.get_mut("uri"),
            Some("resource") => c.get_mut("resource").and_then(|r| r.get_mut("uri")),
            _ => None,
        };
        if let Some(slot) = slot
            && let Some(u) = slot.as_str()
        {
            *slot = json!(ns_uri(server, u));
        }
    }

    fn globs(&self, op: Op) -> &Globs {
        match op {
            Op::Tool => &self.access.tools,
            Op::Prompt => &self.access.prompts,
            Op::Resource => &self.access.resources,
        }
    }

    async fn message(&self, m: &Value) -> Option<Value> {
        let id = m.get("id")?.clone();
        let Some(method) = m.get("method").and_then(Value::as_str) else {
            return None; // a response from the client; nothing to do
        };
        let params = m.get("params").cloned().unwrap_or(json!({}));
        let r = self.dispatch(method, params).await;
        Some(match r {
            Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
            Err(e) => json!({"jsonrpc": "2.0", "id": id, "error": e.json()}),
        })
    }

    async fn dispatch(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        match method {
            "initialize" => Ok(self.initialize(&params).await),
            "ping" => Ok(json!({})),
            "tools/list" => self.list(List::Tools).await,
            "tools/call" => self.call(params).await,
            "prompts/list" => self.list(List::Prompts).await,
            "prompts/get" => self.get_prompt(params).await,
            "resources/list" => self.list(List::Resources).await,
            "resources/templates/list" => self.list(List::Templates).await,
            "resources/read" => self.read_resource(params).await,
            // `resources/subscribe` and `unsubscribe` need a server-initiated stream, which
            // the gateway does not offer; they fall through to method-not-found.
            _ => Err(RpcError::new(
                -32601,
                format!("method `{method}` not supported"),
            )),
        }
    }

    /// Advertises `prompts` and `resources` only when an allowed server offers them (or
    /// could not be asked in time) and the app's policy does not deny them all.
    async fn initialize(&self, params: &Value) -> Value {
        let asked = params["protocolVersion"].as_str().unwrap_or(PROTOCOLS[0]);
        let v = PROTOCOLS
            .iter()
            .find(|p| **p == asked)
            .unwrap_or(&PROTOCOLS[0]);
        let servers: Vec<_> = self.servers().cloned().collect();
        let sessions = futures::future::join_all(servers.iter().map(|u| async move {
            tokio::time::timeout(INIT_WAIT, u.ensure_session())
                .await
                .ok()
                .and_then(Result::ok)
        }))
        .await;
        let offered = |cap: &str| {
            sessions
                .iter()
                .any(|s| s.as_ref().is_none_or(|s| s.caps.get(cap).is_some()))
        };
        let mut caps = json!({"tools": {"listChanged": false}});
        if offered("prompts") && !self.access.prompts.denies_all() {
            caps["prompts"] = json!({"listChanged": false});
        }
        if offered("resources") && !self.access.resources.denies_all() {
            caps["resources"] = json!({"subscribe": false, "listChanged": false});
        }
        json!({
            "protocolVersion": v,
            "capabilities": caps,
            "serverInfo": {"name": "kaproxy", "version": env!("CARGO_PKG_VERSION")},
        })
    }

    async fn list(&self, k: List) -> Result<Value, RpcError> {
        let servers: Vec<_> = self.servers().cloned().collect();
        let lists = futures::future::join_all(servers.iter().map(|u| u.list(k))).await;
        let globs = match k {
            List::Tools => &self.access.tools,
            List::Prompts => &self.access.prompts,
            List::Resources | List::Templates => &self.access.resources,
        };
        let field = k.field();
        let mut out = Vec::new();
        for (u, r) in servers.iter().zip(lists) {
            match r {
                Ok(items) => {
                    for it in items.iter() {
                        let Some(id) = it[field].as_str() else {
                            continue;
                        };
                        if !globs.allows_in(&u.name, id) {
                            continue;
                        }
                        let shown = match k {
                            List::Tools | List::Prompts => self.exposed(&u.name, id),
                            List::Resources | List::Templates => self.ns(&u.name, id),
                        };
                        let mut it = it.clone();
                        it[field] = json!(shown);
                        out.push(it);
                    }
                }
                Err(e) => {
                    tracing::warn!(server = %u.name, method = k.method(), error = %e.message, "mcp list failed; skipping server");
                }
            }
        }
        let mut res = serde_json::Map::new();
        res.insert(k.key().to_string(), Value::Array(out));
        Ok(Value::Object(res))
    }

    async fn call(&self, mut params: Value) -> Result<Value, RpcError> {
        let name = params["name"]
            .as_str()
            .ok_or_else(|| RpcError::new(-32602, "tools/call needs `name`"))?
            .to_string();
        let Some((server, tool)) = self.route_name(&name) else {
            return Err(RpcError::new(-32602, format!("unknown tool `{name}`")));
        };
        params["name"] = json!(tool);
        let mut r = self
            .forward(Op::Tool, &server, &tool, &name, params)
            .await?;
        if let Some(cs) = r.get_mut("content").and_then(Value::as_array_mut) {
            for c in cs {
                self.ns_content(&server, c);
            }
        }
        Ok(r)
    }

    async fn get_prompt(&self, mut params: Value) -> Result<Value, RpcError> {
        let name = params["name"]
            .as_str()
            .ok_or_else(|| RpcError::new(-32602, "prompts/get needs `name`"))?
            .to_string();
        let Some((server, prompt)) = self.route_name(&name) else {
            return Err(RpcError::new(-32602, format!("unknown prompt `{name}`")));
        };
        params["name"] = json!(prompt);
        let mut r = self
            .forward(Op::Prompt, &server, &prompt, &name, params)
            .await?;
        if let Some(ms) = r.get_mut("messages").and_then(Value::as_array_mut) {
            for m in ms {
                if let Some(c) = m.get_mut("content") {
                    self.ns_content(&server, c);
                }
            }
        }
        Ok(r)
    }

    async fn read_resource(&self, mut params: Value) -> Result<Value, RpcError> {
        let uri = params["uri"]
            .as_str()
            .ok_or_else(|| RpcError::new(-32602, "resources/read needs `uri`"))?
            .to_string();
        let Some((server, orig)) = self.route_uri(&uri) else {
            return Err(RpcError::new(
                -32602,
                format!("unknown resource `{uri}`: expected {URI_SCHEME}{{server}}/{{uri}}"),
            ));
        };
        params["uri"] = json!(orig);
        let mut r = self
            .forward(Op::Resource, &server, &orig, &uri, params)
            .await?;
        if self.only.is_none()
            && let Some(cs) = r.get_mut("contents").and_then(Value::as_array_mut)
        {
            for c in cs {
                if let Some(slot) = c.get_mut("uri")
                    && let Some(u) = slot.as_str()
                {
                    *slot = json!(ns_uri(&server, u));
                }
            }
        }
        Ok(r)
    }

    /// Metrics and the audit log line for one forwarded call. Records no arguments.
    fn record(
        &self,
        op: Op,
        server: &str,
        item: &str,
        outcome: &'static str,
        dur: Option<Duration>,
    ) {
        let p = self.principal;
        let ms = dur.map(|d| d.as_millis() as u64);
        match op {
            Op::Tool => {
                counter!("kaproxy_mcp_calls_total", "tenant" => p.tenant.to_string(), "app" => p.app.to_string(),
                    "server" => server.to_string(), "tool" => item.to_string(), "outcome" => outcome)
                .increment(1);
                tracing::info!(tenant = %p.tenant, app = %p.app, key = %p.key_id, server, tool = item, outcome,
                    duration_ms = ms, "mcp tool call");
            }
            Op::Prompt => {
                counter!("kaproxy_mcp_prompt_gets_total", "tenant" => p.tenant.to_string(), "app" => p.app.to_string(),
                    "server" => server.to_string(), "prompt" => item.to_string(), "outcome" => outcome)
                .increment(1);
                tracing::info!(tenant = %p.tenant, app = %p.app, key = %p.key_id, server, prompt = item, outcome,
                    duration_ms = ms, "mcp prompt get");
            }
            Op::Resource => {
                // No URI label: URIs are unbounded.
                counter!("kaproxy_mcp_resource_reads_total", "tenant" => p.tenant.to_string(), "app" => p.app.to_string(),
                    "server" => server.to_string(), "outcome" => outcome)
                .increment(1);
                tracing::info!(tenant = %p.tenant, app = %p.app, key = %p.key_id, server, uri = item, outcome,
                    duration_ms = ms, "mcp resource read");
            }
        }
    }

    /// Server scope, allow/deny globs and the rate limit, then forward `op` upstream.
    /// `item` is the upstream tool/prompt name or URI; `shown` is what the client sent.
    async fn forward(
        &self,
        op: Op,
        server: &str,
        item: &str,
        shown: &str,
        params: Value,
    ) -> Result<Value, RpcError> {
        let p = self.principal;
        let noun = op.noun();
        let Some(up) = self
            .hub
            .servers
            .get(server)
            .filter(|_| self.access.server_allowed(server))
        else {
            self.record(op, server, item, "not_found", None);
            return Err(RpcError::new(-32602, format!("unknown {noun} `{shown}`")));
        };
        if !self.globs(op).allows_in(server, item) {
            self.record(op, server, item, "denied", None);
            return Err(RpcError::new(
                -32001,
                format!("{noun} `{shown}` is not allowed for app `{}`", p.app_key),
            ));
        }
        let _admission = match &self.access.limiter {
            Some(l) => match ratelimit::try_admit(std::slice::from_ref(l), Cost::default()) {
                Ok(a) => Some(a),
                Err(Rejection::Rate(w)) | Err(Rejection::Budget(w)) => {
                    self.record(op, server, item, "rate_limited", None);
                    let mut e = RpcError::new(
                        -32002,
                        format!("MCP call rate limit for `{}` reached", p.app_key),
                    );
                    e.data = Some(json!({"retry_after_ms": w.as_millis() as u64}));
                    return Err(e);
                }
                Err(Rejection::Concurrency) => {
                    self.record(op, server, item, "rate_limited", None);
                    return Err(RpcError::new(-32002, "too many concurrent MCP calls"));
                }
            },
            None => None,
        };
        let method = op.method();
        let span = match op {
            Op::Tool => {
                let full = format!("{server}{SEP}{item}");
                tracing::info_span!(
                    "execute_tool",
                    otel.name = format!("execute_tool {full}"),
                    otel.kind = "client",
                    gen_ai.operation.name = "execute_tool",
                    gen_ai.tool.name = full.as_str(),
                    mcp.method.name = method,
                    mcp.server = server,
                    kaproxy.tenant = &*p.tenant,
                    kaproxy.app = &*p.app,
                )
            }
            Op::Prompt => {
                let full = format!("{server}{SEP}{item}");
                tracing::info_span!(
                    "mcp",
                    otel.name = format!("{method} {full}"),
                    otel.kind = "client",
                    mcp.method.name = method,
                    gen_ai.prompt.name = full.as_str(),
                    mcp.server = server,
                    kaproxy.tenant = &*p.tenant,
                    kaproxy.app = &*p.app,
                )
            }
            Op::Resource => tracing::info_span!(
                "mcp",
                otel.name = format!("{method} {server}"),
                otel.kind = "client",
                mcp.method.name = method,
                mcp.resource.uri = item,
                mcp.server = server,
                kaproxy.tenant = &*p.tenant,
                kaproxy.app = &*p.app,
            ),
        };
        let t0 = Instant::now();
        let r = up.rpc(method, params).instrument(span).await;
        let dur = t0.elapsed();
        histogram!("kaproxy_mcp_call_duration_seconds", "server" => server.to_string(), "method" => method)
            .record(dur.as_secs_f64());
        let outcome = match &r {
            Ok(v) if v["isError"].as_bool() == Some(true) => "tool_error",
            Ok(_) => "ok",
            Err(_) => "upstream_error",
        };
        self.record(op, server, item, outcome, Some(dur));
        r
    }
}

#[cfg(test)]
mod tests {
    use super::{Globs, glob, ns_uri, split_uri};

    #[test]
    fn globs() {
        assert!(glob("*", "a__b"));
        assert!(glob("gh__*", "gh__list_issues"));
        assert!(!glob("gh__*", "jira__x"));
        assert!(glob("*__delete_*", "gh__delete_repo"));
        assert!(glob("gh__get_*_issue", "gh__get_one_issue"));
        assert!(!glob("gh__get_*_issue", "gh__get_issues"));
        assert!(glob("exact", "exact"));
        assert!(!glob("ab*ba", "aba"));
    }

    #[test]
    fn uri_namespacing_round_trips() {
        for (server, uri) in [
            ("gh", "repo://x/README.md"),
            ("docs", "file:///a/b%20c?q=1#frag"),
            ("s", "https://h/p/{id}{?q}"),
            ("s", ""),
            ("s", "kaproxy://other/x"),
        ] {
            let n = ns_uri(server, uri);
            assert_eq!(split_uri(&n), Some((server, uri)), "{n}");
        }
        assert_eq!(split_uri("file:///x"), None);
        assert_eq!(split_uri("kaproxy://gh"), None);
        assert_eq!(split_uri("kaproxy:///x"), None);
    }

    #[test]
    fn globs_without_rules_allow_everything() {
        let g = Globs::default();
        assert!(g.allows_in("gh", "anything"));
        assert!(!g.denies_all());
        let g = Globs::new(&[], &["*".into()]);
        assert!(g.denies_all() && !g.allows_in("gh", "x"));
        let g = Globs::new(&["gh__repo://*".into()], &[]);
        assert!(g.allows_in("gh", "repo://a") && !g.allows_in("gh", "secret://a"));
    }
}
