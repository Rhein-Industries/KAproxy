//! Google Cloud auth for Vertex AI.
//!
//! Credentials resolve like Application Default Credentials: an explicit `credentials_file`,
//! then `GOOGLE_APPLICATION_CREDENTIALS`, then gcloud's
//! `application_default_credentials.json`, then the GCE/GKE/Cloud Run metadata server.
//! Service-account keys use the OAuth JWT-bearer grant (RS256), gcloud user credentials use
//! the refresh-token grant.
//!
//! Access tokens are cached behind an `ArcSwap`, so the request path is one atomic load and
//! a refcount bump. A token is refreshed in the background once it enters its refresh window
//! (the last 5 minutes, or the second half of a short-lived token); requests only wait for a
//! fetch when there is no usable token at all, and concurrent waiters share one fetch.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use arc_swap::ArcSwapOption;
use reqwest::header::HeaderValue;
use serde::Deserialize;
use serde_json::Value;

pub const SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const DEFAULT_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);

enum Source {
    ServiceAccount {
        email: String,
        key: jsonwebtoken::EncodingKey,
        key_id: Option<String>,
        token_uri: String,
    },
    AuthorizedUser {
        client_id: String,
        client_secret: String,
        refresh_token: String,
        token_uri: String,
    },
    Metadata {
        url: String,
    },
}

/// Parsed credentials plus the project they belong to, if the file names one.
pub struct Credentials {
    source: Source,
    pub project_id: Option<String>,
    /// Identity used to share one token cache across config reloads.
    cache_key: String,
}

impl Credentials {
    /// Resolve credentials the way ADC does. `file` overrides the environment.
    pub fn resolve(file: Option<&str>) -> Result<Credentials> {
        if let Some(f) = file {
            return Self::from_file(f);
        }
        if let Ok(f) = std::env::var("GOOGLE_APPLICATION_CREDENTIALS")
            && !f.is_empty()
        {
            return Self::from_file(&f);
        }
        let gcloud_dir = std::env::var("CLOUDSDK_CONFIG").ok().or_else(|| {
            std::env::var("HOME")
                .ok()
                .map(|h| format!("{h}/.config/gcloud"))
        });
        if let Some(dir) = gcloud_dir {
            let f = format!("{dir}/application_default_credentials.json");
            if std::path::Path::new(&f).exists() {
                return Self::from_file(&f);
            }
        }
        Ok(Self::metadata())
    }

    /// The metadata server (`GCE_METADATA_HOST` overrides the host, as in Google's SDKs).
    pub fn metadata() -> Credentials {
        let host = std::env::var("GCE_METADATA_HOST")
            .ok()
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| "metadata.google.internal".into());
        let url = format!(
            "http://{host}/computeMetadata/v1/instance/service-accounts/default/token?scopes={SCOPE}"
        );
        Credentials {
            cache_key: format!("metadata:{url}"),
            source: Source::Metadata { url },
            project_id: std::env::var("GOOGLE_CLOUD_PROJECT").ok(),
        }
    }

    pub fn from_file(path: &str) -> Result<Credentials> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading GCP credentials file {path}"))?;
        Self::from_json(&raw).with_context(|| format!("GCP credentials file {path}"))
    }

    pub fn from_json(raw: &str) -> Result<Credentials> {
        #[derive(Deserialize)]
        struct File {
            #[serde(rename = "type")]
            kind: String,
            project_id: Option<String>,
            quota_project_id: Option<String>,
            client_email: Option<String>,
            private_key: Option<String>,
            private_key_id: Option<String>,
            token_uri: Option<String>,
            client_id: Option<String>,
            client_secret: Option<String>,
            refresh_token: Option<String>,
        }
        let f: File = serde_json::from_str(raw).context("invalid JSON")?;
        let token_uri = f.token_uri.unwrap_or_else(|| DEFAULT_TOKEN_URI.into());
        match f.kind.as_str() {
            "service_account" => {
                let email = f
                    .client_email
                    .context("service account without client_email")?;
                let pem = f
                    .private_key
                    .context("service account without private_key")?;
                let key = jsonwebtoken::EncodingKey::from_rsa_pem(pem.as_bytes())
                    .context("service account private_key is not an RSA PEM key")?;
                Ok(Credentials {
                    cache_key: format!("sa:{email}:{token_uri}:{:?}", f.private_key_id),
                    source: Source::ServiceAccount {
                        email,
                        key,
                        key_id: f.private_key_id,
                        token_uri,
                    },
                    project_id: f.project_id,
                })
            }
            "authorized_user" => {
                let refresh_token = f
                    .refresh_token
                    .context("authorized_user without refresh_token")?;
                let client_id = f.client_id.context("authorized_user without client_id")?;
                Ok(Credentials {
                    cache_key: format!(
                        "user:{client_id}:{token_uri}:{}",
                        hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&refresh_token))
                    ),
                    source: Source::AuthorizedUser {
                        client_secret: f.client_secret.unwrap_or_default(),
                        client_id,
                        refresh_token,
                        token_uri,
                    },
                    project_id: f.quota_project_id,
                })
            }
            other => bail!(
                "credential type `{other}` is not supported (use a service_account key, gcloud user credentials, or the metadata server)"
            ),
        }
    }
}

struct Token {
    header: HeaderValue,
    refresh_at: Instant,
    expires_at: Instant,
}

pub struct GcpAuth {
    source: Source,
    http: reqwest::Client,
    token: ArcSwapOption<Token>,
    refreshing: AtomicBool,
    fetch: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for GcpAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match &self.source {
            Source::ServiceAccount { email, .. } => format!("service_account({email})"),
            Source::AuthorizedUser { .. } => "authorized_user".into(),
            Source::Metadata { .. } => "metadata".into(),
        };
        f.debug_struct("GcpAuth").field("source", &kind).finish()
    }
}

/// Token caches by credential identity, so a config reload keeps the current token.
fn registry() -> &'static parking_lot::Mutex<HashMap<String, Weak<GcpAuth>>> {
    static R: OnceLock<parking_lot::Mutex<HashMap<String, Weak<GcpAuth>>>> = OnceLock::new();
    R.get_or_init(Default::default)
}

impl GcpAuth {
    /// Shared auth for these credentials; starts fetching a token if a Tokio runtime is running.
    pub fn shared(creds: Credentials) -> Arc<GcpAuth> {
        let mut reg = registry().lock();
        reg.retain(|_, w| w.strong_count() > 0);
        if let Some(a) = reg.get(&creds.cache_key).and_then(Weak::upgrade) {
            return a;
        }
        let a = Arc::new(GcpAuth {
            source: creds.source,
            http: reqwest::Client::builder()
                .timeout(FETCH_TIMEOUT)
                .build()
                .unwrap_or_default(),
            token: ArcSwapOption::empty(),
            refreshing: AtomicBool::new(false),
            fetch: tokio::sync::Mutex::new(()),
        });
        reg.insert(creds.cache_key, Arc::downgrade(&a));
        drop(reg);
        a.spawn_refresh();
        a
    }

    /// `Authorization` header value for the next request.
    pub async fn header(self: &Arc<Self>) -> Result<HeaderValue, String> {
        let now = Instant::now();
        if let Some(t) = &*self.token.load() {
            if now < t.refresh_at {
                return Ok(t.header.clone());
            }
            if now < t.expires_at {
                self.spawn_refresh();
                return Ok(t.header.clone());
            }
        }
        let _g = self.fetch.lock().await;
        // Another waiter may have fetched while this one queued.
        if let Some(t) = &*self.token.load()
            && Instant::now() < t.expires_at
        {
            return Ok(t.header.clone());
        }
        self.refresh().await
    }

    fn spawn_refresh(self: &Arc<Self>) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.refreshing.swap(true, Ordering::AcqRel) {
            return;
        }
        let me = self.clone();
        rt.spawn(async move {
            {
                let _g = me.fetch.lock().await;
                let fresh = me
                    .token
                    .load()
                    .as_ref()
                    .is_some_and(|t| Instant::now() < t.refresh_at);
                if !fresh && let Err(e) = me.refresh().await {
                    tracing::warn!(error = %e, "GCP token refresh failed");
                }
            }
            me.refreshing.store(false, Ordering::Release);
        });
    }

    async fn refresh(&self) -> Result<HeaderValue, String> {
        let started = Instant::now();
        let (access, ttl) = self.fetch_token().await?;
        let mut header = HeaderValue::try_from(format!("Bearer {access}"))
            .map_err(|_| "GCP token is not a valid header value".to_string())?;
        header.set_sensitive(true);
        let ttl = Duration::from_secs(ttl.max(1));
        let refresh_in = ttl.saturating_sub(Duration::from_secs(300)).max(ttl / 2);
        self.token.store(Some(Arc::new(Token {
            header: header.clone(),
            refresh_at: started + refresh_in,
            expires_at: started + ttl.saturating_sub(Duration::from_secs(10)).max(ttl / 2),
        })));
        Ok(header)
    }

    async fn fetch_token(&self) -> Result<(String, u64), String> {
        let rb = match &self.source {
            Source::ServiceAccount {
                email,
                key,
                key_id,
                token_uri,
            } => {
                let assertion = sign_assertion(email, key, key_id.as_deref(), token_uri)?;
                self.http.post(token_uri).form(&[
                    ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                    ("assertion", assertion.as_str()),
                ])
            }
            Source::AuthorizedUser {
                client_id,
                client_secret,
                refresh_token,
                token_uri,
            } => self.http.post(token_uri).form(&[
                ("grant_type", "refresh_token"),
                ("client_id", client_id),
                ("client_secret", client_secret),
                ("refresh_token", refresh_token),
            ]),
            Source::Metadata { url } => self.http.get(url).header("Metadata-Flavor", "Google"),
        };
        let resp = rb
            .send()
            .await
            .map_err(|e| format!("GCP token request: {e}"))?;
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .map_err(|e| format!("GCP token response: {e}"))?;
        if !status.is_success() {
            let why = body
                .get("error_description")
                .or_else(|| body.get("error"))
                .map(|v| v.to_string())
                .unwrap_or_default();
            return Err(format!("GCP token endpoint returned {status}: {why}"));
        }
        let access = body
            .get("access_token")
            .and_then(Value::as_str)
            .ok_or("GCP token response without access_token")?;
        let ttl = body
            .get("expires_in")
            .and_then(Value::as_u64)
            .unwrap_or(3600);
        Ok((access.to_string(), ttl))
    }
}

fn sign_assertion(
    email: &str,
    key: &jsonwebtoken::EncodingKey,
    key_id: Option<&str>,
    token_uri: &str,
) -> Result<String, String> {
    let iat = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let claims = serde_json::json!({
        "iss": email,
        "scope": SCOPE,
        "aud": token_uri,
        "iat": iat,
        "exp": iat + 3600,
    });
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = key_id.map(str::to_string);
    jsonwebtoken::encode(&header, &claims, key).map_err(|e| format!("signing GCP assertion: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unsupported_types() {
        let e = Credentials::from_json(r#"{"type": "external_account"}"#)
            .err()
            .unwrap();
        assert!(e.to_string().contains("external_account"));
    }

    #[test]
    fn authorized_user_parses() {
        let c = Credentials::from_json(
            r#"{"type": "authorized_user", "client_id": "c", "client_secret": "s", "refresh_token": "r", "quota_project_id": "q"}"#,
        )
        .unwrap();
        assert_eq!(c.project_id.as_deref(), Some("q"));
        assert!(matches!(c.source, Source::AuthorizedUser { .. }));
    }
}
