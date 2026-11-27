//! App authentication: virtual API keys mapped to tenant -> app -> key.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use axum::http::HeaderMap;
use sha2::{Digest, Sha256};

use crate::config::{Class, Config};

#[derive(Debug)]
pub struct Principal {
    pub tenant: String,
    pub app: String,
    pub key_id: String,
    pub class: Class,
    /// Empty = all models allowed.
    pub allow_models: HashSet<String>,
    /// `tenant/app`, used as the fairness key.
    pub app_key: Arc<str>,
}

impl Principal {
    pub fn allows(&self, model: &str) -> bool {
        self.allow_models.is_empty() || self.allow_models.contains(model)
    }
}

pub fn hash_key(key: &str) -> String {
    hex::encode(Sha256::digest(key.as_bytes()))
}

pub fn generate_key() -> String {
    let bytes: [u8; 24] = rand::random();
    format!("kap-{}", hex::encode(bytes))
}

pub struct Authenticator {
    by_hash: HashMap<String, Arc<Principal>>,
}

impl Authenticator {
    pub fn build(cfg: &Config) -> Result<Self> {
        let mut by_hash = HashMap::new();
        for t in &cfg.tenants {
            for a in &t.apps {
                for k in &a.keys {
                    if k.disabled {
                        continue;
                    }
                    let hash = if let Some(h) = &k.sha256 {
                        h.to_ascii_lowercase()
                    } else if let Some(p) = &k.key {
                        hash_key(p)
                    } else {
                        let var = k.key_env.as_ref().unwrap();
                        hash_key(
                            &std::env::var(var)
                                .with_context(|| format!("env var {var} for key {}", k.id))?,
                        )
                    };
                    let p = Arc::new(Principal {
                        tenant: t.id.clone(),
                        app: a.id.clone(),
                        key_id: k.id.clone(),
                        class: a.class,
                        allow_models: a.allow_models.iter().cloned().collect(),
                        app_key: Arc::from(format!("{}/{}", t.id, a.id)),
                    });
                    if by_hash.insert(hash, p).is_some() {
                        bail!("key `{}` is configured twice", k.id);
                    }
                }
            }
        }
        Ok(Self { by_hash })
    }

    /// Accepts `Authorization: Bearer <key>` (OpenAI SDKs) or `x-api-key: <key>` (Anthropic SDKs).
    pub fn authenticate(&self, headers: &HeaderMap) -> Option<Arc<Principal>> {
        let key = headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .or_else(|| {
                headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| {
                        v.strip_prefix("Bearer ")
                            .or_else(|| v.strip_prefix("bearer "))
                    })
            })?
            .trim();
        if key.is_empty() {
            return None;
        }
        self.by_hash.get(&hash_key(key)).cloned()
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
        allow_models: [m]
        keys:
          - {{ id: k1, key: secret-1 }}
          - {{ id: k2, sha256: "{}" }}
          - {{ id: k3, key: secret-3, disabled: true }}
"#,
            hash_key("secret-2")
        ))
        .unwrap()
    }

    #[test]
    fn resolves_keys_from_both_headers() {
        let a = Authenticator::build(&cfg()).unwrap();
        let mut h = HeaderMap::new();
        h.insert("authorization", "Bearer secret-1".parse().unwrap());
        let p = a.authenticate(&h).unwrap();
        assert_eq!(
            (p.tenant.as_str(), p.app.as_str(), p.key_id.as_str()),
            ("acme", "bot", "k1")
        );
        assert!(p.allows("m") && !p.allows("n"));

        let mut h = HeaderMap::new();
        h.insert("x-api-key", "secret-2".parse().unwrap());
        assert_eq!(a.authenticate(&h).unwrap().key_id, "k2");

        let mut h = HeaderMap::new();
        h.insert("x-api-key", "secret-3".parse().unwrap());
        assert!(
            a.authenticate(&h).is_none(),
            "disabled key must not authenticate"
        );
        assert!(a.authenticate(&HeaderMap::new()).is_none());
    }

    #[test]
    fn generated_keys_are_unique() {
        assert_ne!(generate_key(), generate_key());
        assert!(generate_key().starts_with("kap-"));
    }
}
