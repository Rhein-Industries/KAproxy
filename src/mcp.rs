//! MCP gateway: one Streamable-HTTP endpoint (`POST /mcp`) that aggregates the tools of the
//! upstream MCP servers an app may use, with per-tool authorization, rate limits, credential
//! injection, metrics and traces. `POST /mcp/{server}` exposes a single server unprefixed.
//!
//! Tools are named `server__tool` on the aggregated endpoint. The gateway keeps its own
//! session with each upstream (initialize, `Mcp-Session-Id`, re-initialize on 404) and is
//! stateless towards clients, so any gateway instance can serve any client request.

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

pub struct AppAccess {
    all_servers: bool,
    servers: Vec<String>,
    allow: Vec<String>,
    deny: Vec<String>,
    limiter: Option<Arc<Limiter>>,
}

impl AppAccess {
    fn new(c: &AppMcp) -> Self {
        Self {
            all_servers: c.servers.iter().any(|s| s == "*"),
            servers: c.servers.clone(),
            allow: c.allow_tools.clone(),
            deny: c.deny_tools.clone(),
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

    /// `full` is `server__tool`.
    pub fn tool_allowed(&self, full: &str) -> bool {
        !self.deny.iter().any(|g| glob(g, full))
            && (self.allow.is_empty() || self.allow.iter().any(|g| glob(g, full)))
    }
}

struct Session {
    id: Option<String>,
    version: String,
}

pub struct Upstream {
    pub name: String,
    url: String,
    token: Option<String>,
    headers: BTreeMap<String, String>,
    timeout: Duration,
    tools_ttl: Duration,
    client: reqwest::Client,
    session: RwLock<Option<Arc<Session>>>,
    init_lock: tokio::sync::Mutex<()>,
    tools: Mutex<Option<(Instant, Arc<Vec<Value>>)>>,
    next_id: AtomicU64,
}

impl Upstream {
    fn new(name: &str, c: &McpServerConfig) -> Result<Self> {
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
            tools_ttl: Duration::from_millis(c.tools_ttl_ms),
            client: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .pool_idle_timeout(Duration::from_secs(90))
                .build()?,
            session: RwLock::new(None),
            init_lock: tokio::sync::Mutex::new(()),
            tools: Mutex::new(None),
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

    /// Read a JSON-RPC response to `id` from a JSON or SSE body.
    async fn read(resp: reqwest::Response, id: u64) -> Result<Value, RpcError> {
        let sse = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|c| c.starts_with("text/event-stream"));
        let matches = |v: &Value| v.get("id").and_then(Value::as_u64) == Some(id);
        if !sse {
            let v: Value = resp
                .json()
                .await
                .map_err(|e| RpcError::new(-32603, format!("upstream sent invalid JSON: {e}")))?;
            return match v {
                Value::Array(a) => a.into_iter().find(matches),
                v => Some(v),
            }
            .ok_or_else(|| RpcError::new(-32603, "upstream response has no matching id"));
        }
        let mut p = SseParser::new();
        let mut body = resp.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk =
                chunk.map_err(|e| RpcError::new(-32603, format!("upstream stream: {e}")))?;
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
        let v = Self::read(resp, id).await?;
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
        let s = Arc::new(Session { id: sid, version });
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
            let v = Self::read(resp, id).await?;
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

    /// The server's tools (all pages), cached for `tools_ttl_ms`.
    pub async fn tools(&self) -> Result<Arc<Vec<Value>>, RpcError> {
        if let Some((at, t)) = self.tools.lock().as_ref()
            && at.elapsed() < self.tools_ttl
        {
            return Ok(t.clone());
        }
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..100 {
            let params = match &cursor {
                Some(c) => json!({"cursor": c}),
                None => json!({}),
            };
            let r = self.rpc("tools/list", params).await?;
            if let Some(t) = r["tools"].as_array() {
                all.extend(t.iter().cloned());
            }
            cursor = r["nextCursor"].as_str().map(str::to_string);
            if cursor.is_none() {
                break;
            }
        }
        let all = Arc::new(all);
        *self.tools.lock() = Some((Instant::now(), all.clone()));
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
            servers.insert(name.clone(), Arc::new(Upstream::new(name, c)?));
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

    fn exposed(&self, server: &str, tool: &str) -> String {
        match self.only {
            Some(_) => tool.to_string(),
            None => format!("{server}{SEP}{tool}"),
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
            "initialize" => {
                let asked = params["protocolVersion"].as_str().unwrap_or(PROTOCOLS[0]);
                let v = PROTOCOLS
                    .iter()
                    .find(|p| **p == asked)
                    .unwrap_or(&PROTOCOLS[0]);
                Ok(json!({
                    "protocolVersion": v,
                    "capabilities": {"tools": {"listChanged": false}},
                    "serverInfo": {"name": "kaproxy", "version": env!("CARGO_PKG_VERSION")},
                }))
            }
            "ping" => Ok(json!({})),
            "tools/list" => self.list().await,
            "tools/call" => self.call(params).await,
            "resources/list" => Ok(json!({"resources": []})),
            "resources/templates/list" => Ok(json!({"resourceTemplates": []})),
            "prompts/list" => Ok(json!({"prompts": []})),
            _ => Err(RpcError::new(
                -32601,
                format!("method `{method}` not supported"),
            )),
        }
    }

    async fn list(&self) -> Result<Value, RpcError> {
        let servers: Vec<_> = self.servers().cloned().collect();
        let lists = futures::future::join_all(servers.iter().map(|u| u.tools())).await;
        let mut tools = Vec::new();
        for (u, r) in servers.iter().zip(lists) {
            match r {
                Ok(ts) => {
                    for t in ts.iter() {
                        let Some(name) = t["name"].as_str() else {
                            continue;
                        };
                        if !self.access.tool_allowed(&format!("{}{SEP}{name}", u.name)) {
                            continue;
                        }
                        let mut t = t.clone();
                        t["name"] = json!(self.exposed(&u.name, name));
                        tools.push(t);
                    }
                }
                Err(e) => {
                    tracing::warn!(server = %u.name, error = %e.message, "mcp tools/list failed; skipping server");
                }
            }
        }
        Ok(json!({"tools": tools}))
    }

    async fn call(&self, mut params: Value) -> Result<Value, RpcError> {
        let name = params["name"]
            .as_str()
            .ok_or_else(|| RpcError::new(-32602, "tools/call needs `name`"))?
            .to_string();
        let (server, tool) = match self.only {
            Some(o) => (o.to_string(), name.clone()),
            None => match name.split_once(SEP) {
                Some((s, t)) => (s.to_string(), t.to_string()),
                None => return Err(RpcError::new(-32602, format!("unknown tool `{name}`"))),
            },
        };
        let full = format!("{server}{SEP}{tool}");
        let p = self.principal;
        let deny = |outcome: &'static str, msg: String| {
            counter!("kaproxy_mcp_calls_total", "tenant" => p.tenant.to_string(), "app" => p.app.to_string(),
                "server" => server.clone(), "tool" => tool.clone(), "outcome" => outcome)
            .increment(1);
            tracing::info!(tenant = %p.tenant, app = %p.app, key = %p.key_id, server = %server, tool = %tool, outcome, "mcp tool call");
            msg
        };
        let Some(up) = self
            .hub
            .servers
            .get(&server)
            .filter(|_| self.access.server_allowed(&server))
        else {
            return Err(RpcError::new(
                -32602,
                deny("not_found", format!("unknown tool `{name}`")),
            ));
        };
        if !self.access.tool_allowed(&full) {
            return Err(RpcError::new(
                -32001,
                deny(
                    "denied",
                    format!("tool `{name}` is not allowed for app `{}`", p.app_key),
                ),
            ));
        }
        let _admission = match &self.access.limiter {
            Some(l) => match ratelimit::try_admit(std::slice::from_ref(l), Cost::default()) {
                Ok(a) => Some(a),
                Err(Rejection::Rate(w)) | Err(Rejection::Budget(w)) => {
                    let mut e = RpcError::new(
                        -32002,
                        deny(
                            "rate_limited",
                            format!("tool call rate limit for `{}` reached", p.app_key),
                        ),
                    );
                    e.data = Some(json!({"retry_after_ms": w.as_millis() as u64}));
                    return Err(e);
                }
                Err(Rejection::Concurrency) => {
                    return Err(RpcError::new(
                        -32002,
                        deny("rate_limited", "too many concurrent tool calls".into()),
                    ));
                }
            },
            None => None,
        };
        params["name"] = json!(tool);
        let span = tracing::info_span!(
            "execute_tool",
            otel.name = format!("execute_tool {full}"),
            otel.kind = "client",
            gen_ai.operation.name = "execute_tool",
            gen_ai.tool.name = full.as_str(),
            mcp.server = server.as_str(),
            kaproxy.tenant = &*p.tenant,
            kaproxy.app = &*p.app,
        );
        let t0 = Instant::now();
        let r = up.rpc("tools/call", params).instrument(span).await;
        histogram!("kaproxy_mcp_call_duration_seconds", "server" => server.clone())
            .record(t0.elapsed().as_secs_f64());
        let outcome = match &r {
            Ok(v) if v["isError"].as_bool() == Some(true) => "tool_error",
            Ok(_) => "ok",
            Err(_) => "upstream_error",
        };
        counter!("kaproxy_mcp_calls_total", "tenant" => p.tenant.to_string(), "app" => p.app.to_string(),
            "server" => server.clone(), "tool" => tool.clone(), "outcome" => outcome)
        .increment(1);
        tracing::info!(tenant = %p.tenant, app = %p.app, key = %p.key_id, server = %server, tool = %tool, outcome,
            duration_ms = t0.elapsed().as_millis() as u64, "mcp tool call");
        r
    }
}

#[cfg(test)]
mod tests {
    use super::glob;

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
}
