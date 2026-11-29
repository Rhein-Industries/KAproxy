//! Admin API: live status, runtime key management, config reload, a redacted config view
//! and a metrics snapshot for the admin console. Every `/admin/*` route requires one of
//! `admin.keys` as a bearer token. The built web console is served from `admin.ui_dir` at `/ui/`.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use std::time::Instant;

use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::auth::{DynamicKey, generate_key, hash_key};
use crate::server::{AppState, reload};

static STARTED: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);

pub fn routes(state: Arc<AppState>) -> Router<Arc<AppState>> {
    std::sync::LazyLock::force(&STARTED);
    Router::new()
        .route("/admin/info", get(info))
        .route("/admin/status", get(status))
        .route("/admin/config", get(config_view))
        .route("/admin/metrics", get(metrics_snapshot))
        .route("/admin/keys", get(list_keys).post(create_key))
        .route("/admin/keys/{*id}", delete(revoke_key))
        .route("/admin/reload", post(reload_config))
        .route("/admin/cache", delete(clear_cache))
        .layer(middleware::from_fn_with_state(state, cors))
        .route(
            "/ui",
            get(|| async { axum::response::Redirect::permanent("/ui/") }),
        )
        .route("/ui/", get(ui_index))
        .route("/ui/{*path}", get(ui_file))
}

/// CORS for `/admin/*`, so a console hosted on another origin can call it. Credentials are
/// bearer tokens, never cookies, so no `Allow-Credentials`.
async fn cors(State(s): State<Arc<AppState>>, req: Request, next: Next) -> Response {
    let origin = req.headers().get(header::ORIGIN).cloned();
    let allowed = origin.as_ref().filter(|o| {
        let rt = s.runtime.load();
        let list = &rt.config.admin.cors_origins;
        list.iter()
            .any(|a| a == "*" || o.to_str().is_ok_and(|o| o == a))
    });
    let preflight = req.method() == Method::OPTIONS;
    let mut res = if preflight {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(req).await
    };
    if let Some(o) = allowed {
        let h = res.headers_mut();
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, o.clone());
        h.insert(header::VARY, HeaderValue::from_static("origin"));
        if preflight {
            h.insert(
                header::ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_static("GET, POST, DELETE, OPTIONS"),
            );
            h.insert(
                header::ACCESS_CONTROL_ALLOW_HEADERS,
                HeaderValue::from_static("authorization, content-type"),
            );
            h.insert(
                header::ACCESS_CONTROL_MAX_AGE,
                HeaderValue::from_static("600"),
            );
        }
    }
    res
}

fn deny() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": {"type": "authentication_error", "message": "admin key required"}})),
    )
        .into_response()
}

fn bad(status: StatusCode, msg: impl Into<String>) -> Response {
    (
        status,
        Json(json!({"error": {"type": "invalid_request_error", "message": msg.into()}})),
    )
        .into_response()
}

macro_rules! require_admin {
    ($s:expr, $h:expr) => {
        if !$s.runtime.load().auth.is_admin(&$h) {
            return deny();
        }
    };
}

async fn status(State(s): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    require_admin!(s, headers);
    let rt = s.runtime.load_full();
    let pools: serde_json::Map<String, Value> = rt
        .pools
        .iter()
        .map(|(alias, p)| {
            let snap = p.scheduler.as_ref().map(|s| (s.limit(), s.snapshot()));
            let targets: Vec<Value> = p
                .targets
                .iter()
                .map(|t| {
                    let v = t.view();
                    json!({
                        "id": t.id, "tier": t.tier, "weight": t.weight, "healthy": v.healthy,
                        "ewma_ttft_ms": v.ewma_ttft_ms, "error_rate": v.ewma_err,
                        "inflight": v.inflight, "quota_remaining": v.quota_frac,
                    })
                })
                .collect();
            (
                alias.clone(),
                json!({
                    "strategy": format!("{:?}", p.strategy),
                    "limit": snap.map(|(l, _)| l),
                    "inflight": snap.map(|(_, s)| s.inflight),
                    "queued": snap.map(|(_, s)| json!({
                        "interactive": s.queued[0], "standard": s.queued[1], "batch": s.queued[2], "background": s.queued[3]
                    })),
                    "degrade_to": p.degrade_to,
                    "targets": targets,
                }),
            )
        })
        .collect();
    let limiter = |l: &crate::ratelimit::Limiter| {
        json!({
            "tokens_available": l.tokens.as_ref().map(|b| b.available().floor()),
            "requests_available": l.requests.as_ref().map(|b| b.available().floor()),
            "usd_available": l.usd_available(),
            "inflight": l.inflight.load(std::sync::atomic::Ordering::Relaxed),
        })
    };
    let tenants: serde_json::Map<String, Value> = rt
        .tenant_limits
        .iter()
        .map(|(k, l)| (k.clone(), limiter(l)))
        .collect();
    let apps: serde_json::Map<String, Value> = rt
        .app_limits
        .iter()
        .map(|(k, l)| (k.to_string(), limiter(l)))
        .collect();
    let (cache_entries, cache_bytes) = s.cache.stats();
    Json(json!({
        "pools": pools,
        "tenants": tenants,
        "apps": apps,
        "end_users_tracked": rt.end_user_limiters.len(),
        "cache": { "entries": cache_entries, "bytes": cache_bytes, "semantic": s.semantic.status() },
        "cluster": s.cluster.get().map(|c| c.json()),
    }))
    .into_response()
}

async fn list_keys(State(s): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    require_admin!(s, headers);
    let keys: Vec<Value> = s
        .keys
        .list()
        .into_iter()
        .map(|k| json!({"id": k.id, "app": k.app_key, "expires_at": k.expires_at, "allow_models": k.allow_models, "created_at": k.created_at}))
        .collect();
    Json(json!({ "keys": keys })).into_response()
}

#[derive(Deserialize)]
struct CreateKey {
    tenant: String,
    app: String,
    id: Option<String>,
    expires_in_secs: Option<u64>,
    #[serde(default)]
    allow_models: Vec<String>,
}

async fn create_key(
    State(s): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<CreateKey>,
) -> Response {
    require_admin!(s, headers);
    let rt = s.runtime.load_full();
    let app_key = format!("{}/{}", req.tenant, req.app);
    if rt.auth.app_template(&app_key).is_none() {
        return bad(StatusCode::NOT_FOUND, format!("unknown app `{app_key}`"));
    }
    if let Some(m) = req.allow_models.iter().find(|m| !rt.pools.contains_key(*m)) {
        return bad(StatusCode::BAD_REQUEST, format!("unknown model `{m}`"));
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let key = generate_key();
    let id = req
        .id
        .unwrap_or_else(|| format!("rt-{}", &hash_key(&key)[..8]));
    if s.keys
        .list()
        .iter()
        .any(|k| k.id == id && k.app_key == app_key)
    {
        return bad(
            StatusCode::CONFLICT,
            format!("key id `{id}` already exists for `{app_key}`"),
        );
    }
    let dk = DynamicKey {
        id: id.clone(),
        app_key: app_key.clone(),
        sha256: hash_key(&key),
        expires_at: req.expires_in_secs.map(|e| now + e),
        allow_models: req.allow_models,
        created_at: now,
    };
    if let Err(e) = s.keys.insert(dk.clone()) {
        return bad(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("persisting key store: {e:#}"),
        );
    }
    tracing::info!(app = %app_key, key = %id, "admin created key");
    (
        StatusCode::CREATED,
        Json(json!({"id": id, "app": app_key, "key": key, "expires_at": dk.expires_at})),
    )
        .into_response()
}

async fn revoke_key(
    State(s): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    require_admin!(s, headers);
    match s.keys.revoke(&id) {
        Ok(removed) => {
            tracing::info!(key = %id, "admin revoked key");
            Json(json!({"id": id, "revoked": true, "runtime_key": removed})).into_response()
        }
        Err(e) => bad(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("persisting key store: {e:#}"),
        ),
    }
}

async fn reload_config(State(s): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    require_admin!(s, headers);
    match reload(&s) {
        Ok(()) => Json(json!({"reloaded": true})).into_response(),
        Err(e) => bad(StatusCode::BAD_REQUEST, format!("{e:#}")),
    }
}

async fn clear_cache(State(s): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    require_admin!(s, headers);
    s.cache.clear();
    s.semantic.clear();
    Json(json!({"cleared": true})).into_response()
}

async fn info(State(s): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    require_admin!(s, headers);
    let rt = s.runtime.load_full();
    let c = &rt.config;
    Json(json!({
        "name": "kaproxy",
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_s": STARTED.elapsed().as_secs(),
        "listen": c.listen,
        "config_path": s.config_path.as_ref().map(|p| p.display().to_string()),
        "tls": c.tls.is_some(),
        "cluster": c.cluster.is_some(),
        "telemetry": c.telemetry.is_some(),
        "counts": {
            "providers": c.providers.len(),
            "models": c.models.len(),
            "tenants": c.tenants.len(),
            "apps": c.tenants.iter().map(|t| t.apps.len()).sum::<usize>(),
            "mcp_servers": c.mcp_servers.len(),
            "a2a_agents": c.a2a_agents.len(),
            "runtime_keys": s.keys.list().len(),
        },
    }))
    .into_response()
}

/// `CamelCase` Debug names of config enums as the `snake_case` the YAML uses.
fn snake(v: impl std::fmt::Debug) -> String {
    let mut out = String::new();
    for (i, ch) in format!("{v:?}").chars().enumerate() {
        if ch.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push(ch);
        }
    }
    out
}

fn limits_json(l: &crate::config::Limits) -> Value {
    json!({
        "tokens_per_min": l.tokens_per_min,
        "requests_per_min": l.requests_per_min,
        "max_concurrency": l.max_concurrency,
        "usd_per_day": l.usd_per_day,
        "usd_per_month": l.usd_per_month,
    })
}

fn key_json(k: &crate::config::KeyConfig) -> Value {
    let source = if k.sha256.is_some() {
        "sha256"
    } else if k.key_env.is_some() {
        "env"
    } else {
        "plaintext"
    };
    json!({
        "id": k.id, "source": source, "key_env": k.key_env, "disabled": k.disabled,
        "expires_at": k.expires_at, "allow_models": k.allow_models,
    })
}

fn header_names(h: &std::collections::BTreeMap<String, String>) -> Vec<&String> {
    h.keys().collect()
}

/// The running config with every secret left out: keys show only their id and source,
/// headers only their names, Redis URLs only whether they are set. Environment variable
/// names are shown, since they are not secrets.
async fn config_view(State(s): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    use crate::config::AuthMethod;
    require_admin!(s, headers);
    let rt = s.runtime.load_full();
    let c = &rt.config;
    let providers: serde_json::Map<String, Value> = c
        .providers
        .iter()
        .map(|(n, p)| {
            (
                n.clone(),
                json!({
                    "kind": snake(p.kind),
                    "base_url": p.base_url,
                    "api_version": p.api_version,
                    "region": p.region,
                    "project": p.project,
                    "location": p.location,
                    "credentials_file": p.credentials_file.is_some(),
                    "api_key": p.api_key.is_some() || p.api_key_env.is_some(),
                    "api_key_env": p.api_key_env,
                    "headers": header_names(&p.headers),
                    "timeouts": {
                        "connect_ms": p.timeouts.connect_ms, "ttft_ms": p.timeouts.ttft_ms,
                        "idle_ms": p.timeouts.idle_ms, "request_ms": p.timeouts.request_ms,
                    },
                }),
            )
        })
        .collect();
    let models: serde_json::Map<String, Value> = c
        .models
        .iter()
        .map(|(alias, m)| {
            (
                alias.clone(),
                json!({
                    "strategy": snake(m.strategy),
                    "max_inflight": m.max_inflight,
                    "max_attempts": m.max_attempts,
                    "degrade_to": m.degrade_to,
                    "degrade_on": m.degrade_on.iter().map(snake).collect::<Vec<_>>(),
                    "adaptive": m.adaptive.map(|a| json!({"min": a.min, "max": a.max})),
                    "hedge_after_ms": m.hedge_after_ms,
                    "cache": m.cache.as_ref().map(|k| json!({
                        "ttl_s": k.ttl.as_secs(),
                        "scope": snake(k.scope),
                        "streams": k.streams,
                        "semantic": k.semantic.as_ref().map(|sc| json!({
                            "embedding_model": sc.embedding_model,
                            "threshold": sc.threshold,
                            "embed": snake(sc.embed),
                        })),
                    })),
                    "targets": m.targets.iter().map(|t| json!({
                        "provider": t.provider, "model": t.model, "weight": t.weight, "tier": t.tier,
                        "price": t.price.map(|p| json!({
                            "input_per_mtok": p.input_per_mtok,
                            "output_per_mtok": p.output_per_mtok,
                            "cached_input_per_mtok": p.cached_input_per_mtok,
                        })),
                    })).collect::<Vec<_>>(),
                }),
            )
        })
        .collect();
    let tenants: Vec<Value> = c
        .tenants
        .iter()
        .map(|t| {
            json!({
                "id": t.id,
                "limits": limits_json(&t.limits),
                "apps": t.apps.iter().map(|a| json!({
                    "id": a.id,
                    "class": a.class.as_str(),
                    "limits": limits_json(&a.limits),
                    "end_user_limits": a.end_user_limits.as_ref().map(limits_json),
                    "allow_models": a.allow_models,
                    "keys": a.keys.iter().map(key_json).collect::<Vec<_>>(),
                    "auth": a.auth.iter().map(|m| match m {
                        AuthMethod::Jwt { issuer, audience, jwks_url, hs256_secret_env, user_claim } => json!({
                            "type": "jwt", "issuer": issuer, "audience": audience,
                            "jwks_url": jwks_url, "hs256_secret_env": hs256_secret_env, "user_claim": user_claim,
                        }),
                        AuthMethod::Mtls { subjects } => json!({"type": "mtls", "subjects": subjects}),
                    }).collect::<Vec<_>>(),
                    "policy": {
                        "max_tokens": a.policy.max_tokens,
                        "max_request_bytes": a.policy.max_request_bytes,
                        "allow_tools": a.policy.allow_tools,
                        "deny_tools": a.policy.deny_tools,
                        "stream": a.policy.stream,
                        "rules": a.policy.rules.iter().map(|r| json!({"expr": r.expr, "message": r.message})).collect::<Vec<_>>(),
                    },
                    "mcp": a.mcp.as_ref().map(|m| json!({
                        "servers": m.servers, "allow_tools": m.allow_tools, "deny_tools": m.deny_tools,
                        "calls_per_min": m.calls_per_min,
                    })),
                    "a2a": a.a2a.as_ref().map(|m| json!({
                        "agents": m.agents, "allow_skills": m.allow_skills, "deny_skills": m.deny_skills,
                        "calls_per_min": m.calls_per_min, "allow_push_notifications": m.allow_push_notifications,
                    })),
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    let mcp: serde_json::Map<String, Value> = c
        .mcp_servers
        .iter()
        .map(|(n, m)| {
            (
                n.clone(),
                json!({
                    "url": m.url, "token_env": m.token_env, "headers": header_names(&m.headers),
                    "timeout_ms": m.timeout_ms, "tools_ttl_ms": m.tools_ttl_ms,
                    "isolate_sessions": m.isolate_sessions,
                }),
            )
        })
        .collect();
    let a2a: serde_json::Map<String, Value> = c
        .a2a_agents
        .iter()
        .map(|(n, a)| {
            (
                n.clone(),
                json!({
                    "url": a.url, "card_url": a.card_url, "token_env": a.token_env,
                    "headers": header_names(&a.headers), "timeout_ms": a.timeout_ms,
                    "card_ttl_ms": a.card_ttl_ms,
                }),
            )
        })
        .collect();
    let classes: serde_json::Map<String, Value> = crate::config::Class::ALL
        .iter()
        .map(|cl| {
            let cc = c.qos.class(*cl);
            (
                cl.as_str().to_string(),
                json!({"weight": cc.weight, "max_queue_ms": cc.max_queue_ms}),
            )
        })
        .collect();
    Json(json!({
        "listen": c.listen,
        "providers": providers,
        "models": models,
        "tenants": tenants,
        "qos": { "classes": classes },
        "admin": {
            "keys": c.admin.keys.iter().map(key_json).collect::<Vec<_>>(),
            "key_store": c.admin.key_store,
            "cors_origins": c.admin.cors_origins,
            "ui_dir": c.admin.ui_dir,
        },
        "cache": {
            "max_bytes": c.cache.max_bytes,
            "max_entry_bytes": c.cache.max_entry_bytes,
            "semantic": {
                "max_bytes": c.cache.semantic.max_bytes,
                "redis": c.cache.semantic.redis.is_some(),
            },
        },
        "mcp_servers": mcp,
        "a2a_agents": a2a,
        "cluster": c.cluster.as_ref().map(|cl| json!({
            "redis_url": cl.redis_url.is_some(), "redis_url_env": cl.redis_url_env,
            "prefix": cl.prefix, "sync_interval_ms": cl.sync_interval_ms, "idle_after_s": cl.idle_after_s,
        })),
        "telemetry": c.telemetry.as_ref().map(|t| json!({
            "otlp_endpoint": t.otlp_endpoint, "service_name": t.service_name, "sample_ratio": t.sample_ratio,
        })),
        "tls": c.tls.as_ref().map(|t| json!({"cert": t.cert, "client_ca": t.client_ca.is_some()})),
    }))
    .into_response()
}

/// Counters, gauges and histogram sums and counts from the Prometheus registry, as JSON
/// samples. Histogram buckets are left out; the console derives rates and means itself.
async fn metrics_snapshot(State(s): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    require_admin!(s, headers);
    let text = s.metrics.as_ref().map(|m| m.render()).unwrap_or_default();
    let ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    Json(json!({ "ts_ms": ts_ms, "samples": parse_prometheus(&text) })).into_response()
}

/// Parse Prometheus text exposition lines (`name{a="b",c="d"} value`) except `_bucket` ones.
pub fn parse_prometheus(text: &str) -> Vec<Value> {
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (series, value) = match line.rsplit_once(' ') {
            Some(x) => x,
            None => continue,
        };
        let Ok(value) = value.parse::<f64>() else {
            continue;
        };
        let (name, labels) = match series.split_once('{') {
            Some((n, rest)) => (n, rest.strip_suffix('}').unwrap_or(rest)),
            None => (series, ""),
        };
        if name.ends_with("_bucket") {
            continue;
        }
        let mut map = serde_json::Map::new();
        let mut rest = labels;
        while let Some((k, after)) = rest.split_once("=\"") {
            let mut val = String::new();
            let mut chars = after.char_indices();
            let mut end = after.len();
            while let Some((i, ch)) = chars.next() {
                match ch {
                    '\\' => {
                        if let Some((_, n)) = chars.next() {
                            val.push(match n {
                                'n' => '\n',
                                o => o,
                            });
                        }
                    }
                    '"' => {
                        end = i + 1;
                        break;
                    }
                    o => val.push(o),
                }
            }
            map.insert(
                k.trim_start_matches(',').trim().to_string(),
                Value::String(val),
            );
            rest = &after[end..];
        }
        if !value.is_finite() {
            continue;
        }
        out.push(json!({ "name": name, "labels": map, "value": value }));
    }
    out
}

fn ui_root(s: &AppState) -> Option<std::path::PathBuf> {
    s.runtime
        .load()
        .config
        .admin
        .ui_dir
        .as_ref()
        .map(std::path::PathBuf::from)
}

async fn ui_index(State(s): State<Arc<AppState>>) -> Response {
    serve_ui(&s, "index.html").await
}

async fn ui_file(State(s): State<Arc<AppState>>, Path(path): Path<String>) -> Response {
    serve_ui(&s, &path).await
}

/// Static files of the web console. Paths that name no file fall back to `index.html`, so
/// the console's own routes survive a page reload.
async fn serve_ui(s: &AppState, path: &str) -> Response {
    let Some(root) = ui_root(s) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let rel = std::path::Path::new(path);
    if rel
        .components()
        .any(|c| !matches!(c, std::path::Component::Normal(_)))
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut file = root.join(rel);
    if !tokio::fs::metadata(&file).await.is_ok_and(|m| m.is_file()) {
        file = root.join("index.html");
    }
    let Ok(bytes) = tokio::fs::read(&file).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let ext = file.extension().and_then(|e| e.to_str()).unwrap_or("");
    let ctype = match ext {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json",
        "wasm" => "application/wasm",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "ttf" => "font/ttf",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    };
    let cache = if ext == "html" {
        "no-cache"
    } else {
        "public, max-age=300"
    };
    let mut res = Response::new(Body::from(bytes));
    let h = res.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(ctype));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    res
}
