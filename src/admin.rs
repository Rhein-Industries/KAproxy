//! Admin API: live status, runtime key management and config reload.
//! Every route requires one of `admin.keys` as a bearer token.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::auth::{DynamicKey, generate_key, hash_key};
use crate::server::{AppState, reload};

pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/admin/status", get(status))
        .route("/admin/keys", get(list_keys).post(create_key))
        .route("/admin/keys/{*id}", delete(revoke_key))
        .route("/admin/reload", post(reload_config))
        .route("/admin/cache", delete(clear_cache))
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
