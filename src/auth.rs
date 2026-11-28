//! App authentication: tenant -> app -> credential.
//!
//! Credentials: virtual API keys (SHA-256 hashed, optional expiry and model scope), keys
//! created at runtime through the admin API, OIDC/JWT bearer tokens (HS256 secret or JWKS),
//! and mTLS client certificates (SAN URI such as a SPIFFE ID, SAN DNS, or CN).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, bail};
use axum::http::HeaderMap;
use base64::Engine;
use dashmap::DashMap;
use jsonwebtoken::{DecodingKey, Validation};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::config::{AuthMethod, Class, Config, KeyConfig};
use crate::policy::CompiledPolicy;

/// Who is calling. Cheap to clone: every field is shared.
#[derive(Debug, Clone)]
pub struct Principal {
    pub tenant: Arc<str>,
    pub app: Arc<str>,
    /// `tenant/app`, used as the fairness and limiter key.
    pub app_key: Arc<str>,
    pub key_id: Arc<str>,
    pub class: Class,
    /// Empty = all models allowed.
    pub allow_models: Arc<HashSet<String>>,
    /// Per-key narrowing of `allow_models`.
    pub key_models: Option<Arc<HashSet<String>>>,
    pub end_user: Option<Arc<str>>,
    /// `key`, `jwt` or `mtls`.
    pub via: &'static str,
    pub policy: Arc<CompiledPolicy>,
}

impl Principal {
    pub fn allows(&self, model: &str) -> bool {
        (self.allow_models.is_empty() || self.allow_models.contains(model))
            && self.key_models.as_ref().is_none_or(|k| k.contains(model))
    }
}

/// The peer's client-certificate identities, attached by the TLS listener.
#[derive(Debug, Clone, Default)]
pub struct PeerIdentity {
    pub ids: Vec<String>,
}

pub fn hash_key(key: &str) -> String {
    hex::encode(Sha256::digest(key.as_bytes()))
}

pub fn generate_key() -> String {
    let bytes: [u8; 24] = rand::random();
    format!("kap-{}", hex::encode(bytes))
}

fn parse_expiry(s: &Option<String>) -> Result<Option<SystemTime>> {
    s.as_deref()
        .map(|e| humantime::parse_rfc3339_weak(e).with_context(|| format!("bad expires_at `{e}`")))
        .transpose()
}

fn key_hash(k: &KeyConfig) -> Result<String> {
    Ok(if let Some(h) = &k.sha256 {
        h.to_ascii_lowercase()
    } else if let Some(p) = &k.key {
        hash_key(p)
    } else {
        let var = k
            .key_env
            .as_ref()
            .context("key without sha256, key or key_env")?;
        hash_key(&std::env::var(var).with_context(|| format!("env var {var} for key {}", k.id))?)
    })
}

struct KeyEntry {
    principal: Arc<Principal>,
    expires: Option<SystemTime>,
    /// `tenant/app/key_id`, the id used for revocation.
    global_id: String,
}

enum JwtKeySource {
    Hs(DecodingKey),
    Jwks(String),
}

struct JwtValidator {
    issuer: String,
    audience: Option<String>,
    source: JwtKeySource,
    user_claim: String,
    template: Arc<Principal>,
}

pub struct Authenticator {
    by_hash: HashMap<String, KeyEntry>,
    /// App templates by `tenant/app`, used for runtime keys.
    apps: HashMap<String, Arc<Principal>>,
    jwt: Vec<JwtValidator>,
    mtls: Vec<(String, Arc<Principal>)>,
    admin: HashSet<String>,
}

pub enum AuthError {
    Missing,
    Invalid(String),
}

impl Authenticator {
    pub fn build(cfg: &Config) -> Result<Self> {
        let mut by_hash = HashMap::new();
        let mut apps = HashMap::new();
        let mut jwt = Vec::new();
        let mut mtls = Vec::new();
        for t in &cfg.tenants {
            for a in &t.apps {
                let app_key: Arc<str> = Arc::from(format!("{}/{}", t.id, a.id));
                let template = Arc::new(Principal {
                    tenant: Arc::from(t.id.as_str()),
                    app: Arc::from(a.id.as_str()),
                    app_key: app_key.clone(),
                    key_id: Arc::from(""),
                    class: a.class,
                    allow_models: Arc::new(a.allow_models.iter().cloned().collect()),
                    key_models: None,
                    end_user: None,
                    via: "key",
                    policy: Arc::new(
                        CompiledPolicy::compile(&a.policy)
                            .with_context(|| format!("policy of app `{app_key}`"))?,
                    ),
                });
                apps.insert(app_key.to_string(), template.clone());
                for k in &a.keys {
                    if k.disabled {
                        continue;
                    }
                    let mut p = (*template).clone();
                    p.key_id = Arc::from(k.id.as_str());
                    if !k.allow_models.is_empty() {
                        p.key_models = Some(Arc::new(k.allow_models.iter().cloned().collect()));
                    }
                    let entry = KeyEntry {
                        principal: Arc::new(p),
                        expires: parse_expiry(&k.expires_at)?,
                        global_id: format!("{app_key}/{}", k.id),
                    };
                    if by_hash.insert(key_hash(k)?, entry).is_some() {
                        bail!("key `{}` is configured twice", k.id);
                    }
                }
                for m in &a.auth {
                    match m {
                        AuthMethod::Jwt {
                            issuer,
                            audience,
                            jwks_url,
                            hs256_secret_env,
                            user_claim,
                        } => {
                            let source = match (jwks_url, hs256_secret_env) {
                                (Some(u), _) => JwtKeySource::Jwks(u.clone()),
                                (None, Some(var)) => JwtKeySource::Hs(DecodingKey::from_secret(
                                    std::env::var(var)
                                        .with_context(|| format!("env var {var} for jwt secret"))?
                                        .as_bytes(),
                                )),
                                (None, None) => {
                                    bail!("jwt auth needs jwks_url or hs256_secret_env")
                                }
                            };
                            let mut p = (*template).clone();
                            p.via = "jwt";
                            p.key_id = Arc::from(format!("jwt:{issuer}"));
                            jwt.push(JwtValidator {
                                issuer: issuer.clone(),
                                audience: audience.clone(),
                                source,
                                user_claim: user_claim.clone().unwrap_or_else(|| "sub".into()),
                                template: Arc::new(p),
                            });
                        }
                        AuthMethod::Mtls { subjects } => {
                            for s in subjects {
                                let mut p = (*template).clone();
                                p.via = "mtls";
                                p.key_id = Arc::from(format!("mtls:{s}"));
                                mtls.push((s.clone(), Arc::new(p)));
                            }
                        }
                    }
                }
            }
        }
        let mut admin = HashSet::new();
        for k in &cfg.admin.keys {
            if !k.disabled {
                admin.insert(key_hash(k)?);
            }
        }
        Ok(Self {
            by_hash,
            apps,
            jwt,
            mtls,
            admin,
        })
    }

    pub fn app_template(&self, app_key: &str) -> Option<&Arc<Principal>> {
        self.apps.get(app_key)
    }

    pub fn is_admin(&self, headers: &HeaderMap) -> bool {
        bearer(headers).is_some_and(|k| self.admin.contains(&hash_key(k)))
    }

    /// Resolve the caller. Tries, in order: API key (static, then runtime), JWT, mTLS.
    pub async fn authenticate(
        &self,
        headers: &HeaderMap,
        peer: Option<&PeerIdentity>,
        store: &KeyStore,
        jwks: &JwksCache,
    ) -> Result<Principal, AuthError> {
        let end_user = headers
            .get("x-kaproxy-user")
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .map(Arc::<str>::from);
        let with_user = |p: &Principal, user: Option<Arc<str>>| {
            let mut p = p.clone();
            if user.is_some() {
                p.end_user = user;
            }
            p
        };

        if let Some(token) = bearer(headers) {
            if looks_like_jwt(token) && !self.jwt.is_empty() {
                let (p, claim_user) = self.verify_jwt(token, jwks).await?;
                return Ok(with_user(&p, end_user.or(claim_user)));
            }
            let h = hash_key(token);
            let now = SystemTime::now();
            if let Some(e) = self.by_hash.get(&h) {
                if store.is_revoked(&e.global_id) {
                    return Err(AuthError::Invalid("API key revoked".into()));
                }
                if e.expires.is_some_and(|x| now >= x) {
                    return Err(AuthError::Invalid("API key expired".into()));
                }
                return Ok(with_user(&e.principal, end_user));
            }
            if let Some(dk) = store.get(&h) {
                if dk.expires_at.is_some_and(|x| now >= from_unix(x)) {
                    return Err(AuthError::Invalid("API key expired".into()));
                }
                let Some(t) = self.apps.get(&dk.app_key) else {
                    return Err(AuthError::Invalid(
                        "API key belongs to a removed app".into(),
                    ));
                };
                let mut p = (**t).clone();
                p.key_id = Arc::from(dk.id.as_str());
                if !dk.allow_models.is_empty() {
                    p.key_models = Some(Arc::new(dk.allow_models.iter().cloned().collect()));
                }
                return Ok(with_user(&p, end_user));
            }
            return Err(AuthError::Invalid("invalid API key".into()));
        }

        if let Some(peer) = peer {
            for (subject, p) in &self.mtls {
                if peer.ids.iter().any(|id| id == subject) {
                    return Ok(with_user(p, end_user));
                }
            }
            if !peer.ids.is_empty() {
                return Err(AuthError::Invalid(
                    "client certificate not mapped to any app".into(),
                ));
            }
        }
        Err(AuthError::Missing)
    }

    async fn verify_jwt(
        &self,
        token: &str,
        jwks: &JwksCache,
    ) -> Result<(Principal, Option<Arc<str>>), AuthError> {
        let bad = |m: &str| AuthError::Invalid(format!("invalid token: {m}"));
        let header = jsonwebtoken::decode_header(token).map_err(|e| bad(&e.to_string()))?;
        let payload = token.split('.').nth(1).ok_or_else(|| bad("malformed"))?;
        let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload.trim_end_matches('='))
            .map_err(|_| bad("malformed payload"))?;
        let claims: Value = serde_json::from_slice(&raw).map_err(|_| bad("malformed payload"))?;
        let iss = claims
            .get("iss")
            .and_then(Value::as_str)
            .ok_or_else(|| bad("no iss"))?;
        let mut last = bad("no app accepts this issuer");
        for v in self.jwt.iter().filter(|v| v.issuer == iss) {
            let key = match &v.source {
                JwtKeySource::Hs(k) => k.clone(),
                JwtKeySource::Jwks(url) => {
                    let kid = header.kid.as_deref().unwrap_or("");
                    match jwks.get(url, kid).await {
                        Some(k) => k,
                        None => {
                            last = bad("signing key not found in JWKS");
                            continue;
                        }
                    }
                }
            };
            let mut val = Validation::new(header.alg);
            val.set_issuer(&[&v.issuer]);
            match &v.audience {
                Some(a) => val.set_audience(&[a]),
                None => val.validate_aud = false,
            }
            match jsonwebtoken::decode::<Value>(token, &key, &val) {
                Ok(data) => {
                    let user = data
                        .claims
                        .get(&v.user_claim)
                        .and_then(Value::as_str)
                        .map(Arc::<str>::from);
                    return Ok(((*v.template).clone(), user));
                }
                Err(e) => last = bad(&e.to_string()),
            }
        }
        Err(last)
    }
}

fn from_unix(secs: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("x-api-key")
        .or_else(|| headers.get("x-goog-api-key"))
        .and_then(|v| v.to_str().ok())
        .or_else(|| {
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| {
                    v.strip_prefix("Bearer ")
                        .or_else(|| v.strip_prefix("bearer "))
                })
        })
        .map(str::trim)
        .filter(|k| !k.is_empty())
}

fn looks_like_jwt(t: &str) -> bool {
    t.starts_with("eyJ") && t.bytes().filter(|&b| b == b'.').count() == 2
}

/// JWKS documents, cached per URL. Refetched after an hour, or when a token names an unknown
/// `kid` (at most every 30 s per URL).
#[derive(Default)]
pub struct JwksCache {
    entries: DashMap<String, Arc<JwksEntry>>,
    client: reqwest::Client,
}

struct JwksEntry {
    keys: HashMap<String, DecodingKey>,
    fetched: Instant,
}

impl JwksCache {
    pub async fn get(&self, url: &str, kid: &str) -> Option<DecodingKey> {
        let cached = self.entries.get(url).map(|e| e.clone());
        if let Some(e) = &cached {
            let fresh = e.fetched.elapsed() < Duration::from_secs(3600);
            if let Some(k) = e.keys.get(kid) {
                if fresh {
                    return Some(k.clone());
                }
            } else if e.fetched.elapsed() < Duration::from_secs(30) {
                return None;
            }
        }
        match self.fetch(url).await {
            Ok(entry) => {
                let k = entry.keys.get(kid).cloned();
                self.entries.insert(url.to_string(), Arc::new(entry));
                k
            }
            Err(e) => {
                tracing::warn!(%url, error = %e, "JWKS fetch failed");
                // Serve from a stale cache rather than locking everyone out.
                cached.and_then(|c| c.keys.get(kid).cloned())
            }
        }
    }

    async fn fetch(&self, url: &str) -> Result<JwksEntry> {
        let set: jsonwebtoken::jwk::JwkSet = self
            .client
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let mut keys = HashMap::new();
        for (i, jwk) in set.keys.iter().enumerate() {
            if let Ok(k) = DecodingKey::from_jwk(jwk) {
                let kid = jwk
                    .common
                    .key_id
                    .clone()
                    .unwrap_or_else(|| if i == 0 { String::new() } else { i.to_string() });
                keys.insert(kid, k);
            }
        }
        Ok(JwksEntry {
            keys,
            fetched: Instant::now(),
        })
    }
}

/// A key created through the admin API. Only the hash is stored.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DynamicKey {
    pub id: String,
    pub app_key: String,
    pub sha256: String,
    /// Unix seconds.
    pub expires_at: Option<u64>,
    #[serde(default)]
    pub allow_models: Vec<String>,
    pub created_at: u64,
}

#[derive(Default, Serialize, Deserialize)]
struct StoreFile {
    keys: Vec<DynamicKey>,
    revoked: Vec<String>,
}

/// Runtime keys and revocations. Survives config reloads; persisted to `admin.key_store`.
#[derive(Default)]
pub struct KeyStore {
    keys: DashMap<String, DynamicKey>,
    revoked: DashMap<String, ()>,
    path: Mutex<Option<PathBuf>>,
    /// Changes waiting to be pushed to the cluster (only collected in cluster mode).
    outbox: Mutex<Option<Vec<KeyOp>>>,
}

/// A key-store change, replicated through the cluster backend.
#[derive(Debug, Clone)]
pub enum KeyOp {
    Put(DynamicKey),
    /// Delete a runtime key by hash.
    Del(String),
    /// Revoke a config key by `tenant/app/key_id`.
    Revoke(String),
}

impl KeyStore {
    pub fn open(path: Option<PathBuf>) -> Result<Self> {
        let s = KeyStore::default();
        if let Some(p) = &path
            && p.exists()
        {
            let f: StoreFile = serde_json::from_slice(&std::fs::read(p)?)
                .with_context(|| format!("reading key store {}", p.display()))?;
            for k in f.keys {
                s.keys.insert(k.sha256.clone(), k);
            }
            for r in f.revoked {
                s.revoked.insert(r, ());
            }
        }
        *s.path.lock() = path;
        Ok(s)
    }

    pub fn get(&self, hash: &str) -> Option<DynamicKey> {
        self.keys.get(hash).map(|k| k.clone())
    }

    pub fn is_revoked(&self, global_id: &str) -> bool {
        !self.revoked.is_empty() && self.revoked.contains_key(global_id)
    }

    pub fn list(&self) -> Vec<DynamicKey> {
        let mut v: Vec<_> = self.keys.iter().map(|k| k.clone()).collect();
        v.sort_by(|a, b| a.id.cmp(&b.id));
        v
    }

    pub fn insert(&self, k: DynamicKey) -> Result<()> {
        self.record(KeyOp::Put(k.clone()));
        self.keys.insert(k.sha256.clone(), k);
        self.persist()
    }

    fn record(&self, op: KeyOp) {
        if let Some(o) = self.outbox.lock().as_mut() {
            o.push(op);
        }
    }

    /// Start collecting changes for the cluster backend.
    pub fn enable_outbox(&self) {
        let mut o = self.outbox.lock();
        if o.is_none() {
            *o = Some(Vec::new());
        }
    }

    /// Re-queue a change whose push failed.
    pub fn requeue(&self, op: KeyOp) {
        self.record(op);
    }

    pub fn drain_ops(&self) -> Vec<KeyOp> {
        self.outbox
            .lock()
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Replace the contents with the cluster's view (keeps the local file in step).
    pub fn replace(&self, keys: Vec<DynamicKey>, revoked: Vec<String>) {
        self.keys.retain(|h, _| keys.iter().any(|k| &k.sha256 == h));
        for k in keys {
            self.keys.insert(k.sha256.clone(), k);
        }
        self.revoked.retain(|r, _| revoked.contains(r));
        for r in revoked {
            self.revoked.insert(r, ());
        }
        if let Err(e) = self.persist() {
            tracing::warn!(error = %e, "persisting key store");
        }
    }

    /// Everything currently held, for seeding the cluster backend.
    pub fn snapshot(&self) -> (Vec<DynamicKey>, Vec<String>) {
        (
            self.list(),
            self.revoked.iter().map(|r| r.key().clone()).collect(),
        )
    }

    /// Revoke a runtime key by id, or a config key by `tenant/app/key_id`.
    pub fn revoke(&self, id: &str) -> Result<bool> {
        let gone: Vec<String> = self
            .keys
            .iter()
            .filter(|k| format!("{}/{}", k.app_key, k.id) == id || k.id == id)
            .map(|k| k.sha256.clone())
            .collect();
        for h in &gone {
            self.keys.remove(h);
            self.record(KeyOp::Del(h.clone()));
        }
        let removed = !gone.is_empty();
        if !removed {
            self.revoked.insert(id.to_string(), ());
            self.record(KeyOp::Revoke(id.to_string()));
        }
        self.persist()?;
        Ok(removed)
    }

    fn persist(&self) -> Result<()> {
        let Some(p) = self.path.lock().clone() else {
            return Ok(());
        };
        let f = StoreFile {
            keys: self.list(),
            revoked: self.revoked.iter().map(|r| r.key().clone()).collect(),
        };
        let tmp = p.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(&f)?)?;
        std::fs::rename(&tmp, &p)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> Config {
        Config::parse(&format!(
            r#"
providers: {{ p: {{ kind: openai }} }}
models: {{ m: {{ targets: [{{ provider: p, model: x }}] }}, n: {{ targets: [{{ provider: p, model: y }}] }} }}
tenants:
  - id: acme
    apps:
      - id: bot
        class: interactive
        allow_models: [m, n]
        keys:
          - {{ id: k1, key: secret-1 }}
          - {{ id: k2, sha256: "{}", allow_models: [m] }}
          - {{ id: k3, key: secret-3, disabled: true }}
          - {{ id: k4, key: secret-4, expires_at: "2001-01-01T00:00:00Z" }}
"#,
            hash_key("secret-2")
        ))
        .unwrap()
    }

    fn hdr(k: &str, v: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            v.parse().unwrap(),
        );
        h
    }

    async fn auth(a: &Authenticator, s: &KeyStore, h: HeaderMap) -> Result<Principal, AuthError> {
        a.authenticate(&h, None, s, &JwksCache::default()).await
    }

    #[tokio::test]
    async fn keys_scopes_expiry_and_revocation() {
        let a = Authenticator::build(&cfg()).unwrap();
        let s = KeyStore::default();
        let p = auth(&a, &s, hdr("authorization", "Bearer secret-1"))
            .await
            .ok()
            .unwrap();
        assert_eq!((&*p.tenant, &*p.app, &*p.key_id), ("acme", "bot", "k1"));
        assert!(p.allows("m") && p.allows("n"));

        let p = auth(&a, &s, hdr("x-api-key", "secret-2"))
            .await
            .ok()
            .unwrap();
        assert!(p.allows("m") && !p.allows("n"), "key scope narrows models");

        assert!(
            auth(&a, &s, hdr("x-api-key", "secret-3")).await.is_err(),
            "disabled"
        );
        assert!(
            auth(&a, &s, hdr("x-api-key", "secret-4")).await.is_err(),
            "expired"
        );
        assert!(matches!(
            auth(&a, &s, HeaderMap::new()).await,
            Err(AuthError::Missing)
        ));

        s.revoke("acme/bot/k1").unwrap();
        assert!(
            auth(&a, &s, hdr("x-api-key", "secret-1")).await.is_err(),
            "revoked"
        );
    }

    #[tokio::test]
    async fn runtime_keys_and_end_user() {
        let a = Authenticator::build(&cfg()).unwrap();
        let s = KeyStore::default();
        s.insert(DynamicKey {
            id: "rt1".into(),
            app_key: "acme/bot".into(),
            sha256: hash_key("rt-secret"),
            expires_at: None,
            allow_models: vec![],
            created_at: 0,
        })
        .unwrap();
        let mut h = hdr("x-api-key", "rt-secret");
        h.insert("x-kaproxy-user", "alice".parse().unwrap());
        let p = auth(&a, &s, h).await.ok().unwrap();
        assert_eq!(&*p.key_id, "rt1");
        assert_eq!(p.end_user.as_deref(), Some("alice"));
        assert!(s.revoke("rt1").unwrap());
        assert!(auth(&a, &s, hdr("x-api-key", "rt-secret")).await.is_err());
    }

    #[test]
    fn key_store_persists() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("keys.json");
        let s = KeyStore::open(Some(path.clone())).unwrap();
        s.insert(DynamicKey {
            id: "a".into(),
            app_key: "t/a".into(),
            sha256: "ff".into(),
            expires_at: None,
            allow_models: vec![],
            created_at: 1,
        })
        .unwrap();
        s.revoke("t/a/static").unwrap();
        let s2 = KeyStore::open(Some(path)).unwrap();
        assert!(s2.get("ff").is_some());
        assert!(s2.is_revoked("t/a/static"));
    }

    #[test]
    fn generated_keys_are_unique() {
        assert_ne!(generate_key(), generate_key());
        assert!(generate_key().starts_with("kap-"));
    }
}
