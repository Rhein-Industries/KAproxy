//! Runtime state built from a validated config. Swapped atomically on reload.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use anyhow::{Context, Result};
use dashmap::DashMap;

use crate::auth::{Authenticator, Principal};
use crate::aws::AwsCreds;
use crate::config::{Class, Config, Defaults, Limits, ProviderKind, QosConfig, TlsConfig};
use crate::lb::{AdaptiveLimit, Pool, Provider, Target};
use crate::qos::Scheduler;
use crate::ratelimit::Limiter;

const MAX_END_USERS: usize = 100_000;

pub struct Runtime {
    pub auth: Authenticator,
    pub pools: BTreeMap<String, Pool>,
    pub tenant_limits: HashMap<String, Arc<Limiter>>,
    pub app_limits: HashMap<Arc<str>, Arc<Limiter>>,
    /// Per-end-user limit templates by `tenant/app`, and the limiters created from them.
    pub end_user_limits: HashMap<Arc<str>, Limits>,
    pub end_user_limiters: DashMap<(Arc<str>, Arc<str>), Arc<Limiter>>,
    pub tls: Option<TlsConfig>,
    pub qos: QosConfig,
    pub defaults: Defaults,
    pub realtime: crate::config::RealtimeConfig,
    pub cache_store: crate::config::CacheStore,
    pub mcp: crate::mcp::McpHub,
}

fn default_base(k: ProviderKind, region: &str) -> String {
    match k {
        ProviderKind::Openai => "https://api.openai.com".into(),
        ProviderKind::Anthropic => "https://api.anthropic.com".into(),
        ProviderKind::Gemini => "https://generativelanguage.googleapis.com".into(),
        ProviderKind::AzureOpenai => String::new(),
        ProviderKind::Bedrock => format!("https://bedrock-runtime.{region}.amazonaws.com"),
        ProviderKind::Vertex | ProviderKind::VertexAnthropic => vertex_host(region),
    }
}

fn vertex_host(location: &str) -> String {
    if location == "global" {
        "https://aiplatform.googleapis.com".into()
    } else {
        format!("https://{location}-aiplatform.googleapis.com")
    }
}

fn first_env(names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|n| std::env::var(n).ok().filter(|v| !v.is_empty()))
}

/// Vertex AI: OAuth token source (unless express mode) and the `.../models` URL prefix.
fn vertex_setup(
    name: &str,
    p: &crate::config::ProviderConfig,
    api_key: Option<&str>,
) -> Result<(Option<Arc<crate::gcp::GcpAuth>>, String)> {
    let anthropic = p.kind == ProviderKind::VertexAnthropic;
    let location = p
        .location
        .clone()
        .or_else(|| first_env(&["GOOGLE_CLOUD_LOCATION", "GOOGLE_CLOUD_REGION"]))
        .unwrap_or_else(|| "global".into());
    let host = p.base_url.clone().unwrap_or_else(|| vertex_host(&location));
    let host = host.trim_end_matches('/');
    let publisher = if anthropic { "anthropic" } else { "google" };
    if api_key.is_some() {
        if anthropic {
            anyhow::bail!("provider `{name}`: vertex_anthropic needs GCP credentials, not api_key");
        }
        // Express mode: API key, no project in the path.
        return Ok((None, format!("{host}/v1/publishers/{publisher}/models")));
    }
    let creds = crate::gcp::Credentials::resolve(p.credentials_file.as_deref())
        .with_context(|| format!("provider `{name}`"))?;
    let project = p
        .project
        .clone()
        .or_else(|| creds.project_id.clone())
        .or_else(|| {
            first_env(&[
                "GOOGLE_CLOUD_PROJECT",
                "GCLOUD_PROJECT",
                "CLOUDSDK_CORE_PROJECT",
            ])
        })
        .with_context(|| format!("provider `{name}`: set `project` for Vertex AI"))?;
    let prefix =
        format!("{host}/v1/projects/{project}/locations/{location}/publishers/{publisher}/models");
    Ok((Some(crate::gcp::GcpAuth::shared(creds)), prefix))
}

fn env_or(name: &Option<String>, default: &str) -> Option<String> {
    std::env::var(name.as_deref().unwrap_or(default))
        .ok()
        .filter(|v| !v.is_empty())
}

impl Runtime {
    pub fn build(cfg: &Config) -> Result<Runtime> {
        let mut providers = HashMap::new();
        for (name, p) in &cfg.providers {
            let api_key = match (&p.api_key, &p.api_key_env) {
                (Some(k), _) => Some(k.clone()),
                (None, Some(var)) => Some(
                    std::env::var(var)
                        .with_context(|| format!("provider `{name}`: env var {var} is not set"))?,
                ),
                (None, None) => None,
            };
            let region = p
                .region
                .clone()
                .or_else(|| std::env::var("AWS_REGION").ok())
                .unwrap_or_else(|| "us-east-1".into());
            let aws = if p.kind == ProviderKind::Bedrock {
                Some(AwsCreds {
                    region: region.clone(),
                    access_key_id: env_or(&p.aws_access_key_id_env, "AWS_ACCESS_KEY_ID")
                        .with_context(|| format!("provider `{name}`: AWS access key id not set"))?,
                    secret_access_key: env_or(
                        &p.aws_secret_access_key_env,
                        "AWS_SECRET_ACCESS_KEY",
                    )
                    .with_context(|| format!("provider `{name}`: AWS secret access key not set"))?,
                    session_token: env_or(&p.aws_session_token_env, "AWS_SESSION_TOKEN"),
                })
            } else {
                None
            };
            let mut gcp = None;
            let base_url = if matches!(p.kind, ProviderKind::Vertex | ProviderKind::VertexAnthropic)
            {
                let (auth, prefix) = vertex_setup(name, p, api_key.as_deref())?;
                gcp = auth;
                prefix
            } else {
                p.base_url
                    .clone()
                    .unwrap_or_else(|| default_base(p.kind, &region))
            };
            if base_url.is_empty() {
                anyhow::bail!("provider `{name}` needs base_url");
            }
            providers.insert(
                name.clone(),
                Arc::new(Provider {
                    name: name.clone(),
                    kind: p.kind,
                    family: p.kind.family(),
                    api_version: p.api_version.clone().unwrap_or_else(|| "2024-10-21".into()),
                    aws,
                    gcp,
                    base_url,
                    api_key,
                    headers: p
                        .headers
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    timeouts: p.timeouts.clone(),
                    client: reqwest::Client::builder()
                        .connect_timeout(std::time::Duration::from_millis(p.timeouts.connect_ms))
                        .pool_idle_timeout(std::time::Duration::from_secs(90))
                        .tcp_nodelay(true)
                        .build()
                        .context("building HTTP client")?,
                }),
            );
        }

        let weights = Class::ALL.map(|c| cfg.qos.class(c).weight);
        let mut pools = BTreeMap::new();
        for (alias, m) in &cfg.models {
            let targets = m
                .targets
                .iter()
                .map(|t| {
                    Arc::new(
                        Target::new(
                            providers[&t.provider].clone(),
                            t.model.clone(),
                            t.weight,
                            t.tier,
                        )
                        .with_price(t.price),
                    )
                })
                .collect();
            pools.insert(
                alias.clone(),
                Pool {
                    alias: alias.clone(),
                    strategy: m.strategy,
                    max_attempts: m.max_attempts.max(1),
                    targets,
                    scheduler: m.max_inflight.map(|n| Scheduler::new(n, weights)),
                    degrade_to: m.degrade_to.clone(),
                    degrade_on: m.degrade_on.clone(),
                    adaptive: m
                        .adaptive
                        .map(|a| AdaptiveLimit::new(a.min, a.max, m.max_inflight.unwrap_or(a.max))),
                    hedge_after: m.hedge_after_ms.map(std::time::Duration::from_millis),
                    cache: m.cache.clone(),
                },
            );
        }

        let mut tenant_limits = HashMap::new();
        let mut app_limits = HashMap::new();
        let mut end_user_limits = HashMap::new();
        for t in &cfg.tenants {
            tenant_limits.insert(t.id.clone(), Arc::new(Limiter::from_limits(&t.limits)));
            for a in &t.apps {
                let key: Arc<str> = Arc::from(format!("{}/{}", t.id, a.id));
                if let Some(l) = &a.end_user_limits {
                    end_user_limits.insert(key.clone(), l.clone());
                }
                app_limits.insert(key, Arc::new(Limiter::from_limits(&a.limits)));
            }
        }

        Ok(Runtime {
            auth: Authenticator::build(cfg)?,
            pools,
            tenant_limits,
            app_limits,
            end_user_limits,
            end_user_limiters: DashMap::new(),
            tls: cfg.tls.clone(),
            qos: cfg.qos.clone(),
            defaults: cfg.defaults.clone(),
            realtime: cfg.realtime.clone(),
            cache_store: cfg.cache.clone(),
            mcp: crate::mcp::McpHub::build(cfg)?,
        })
    }

    /// Limiters that apply to a principal, outermost first.
    pub fn limiters_for(&self, p: &Principal) -> Vec<Arc<Limiter>> {
        let mut v = Vec::with_capacity(3);
        if let Some(l) = self.tenant_limits.get(&*p.tenant) {
            v.push(l.clone());
        }
        if let Some(l) = self.app_limits.get(&p.app_key) {
            v.push(l.clone());
        }
        if let (Some(user), Some(tmpl)) = (&p.end_user, self.end_user_limits.get(&p.app_key)) {
            let key = (p.app_key.clone(), user.clone());
            let l = match self.end_user_limiters.get(&key) {
                Some(l) => l.clone(),
                None => {
                    // Bound memory: idle per-user limiters are cheap to recreate.
                    if self.end_user_limiters.len() > MAX_END_USERS {
                        self.end_user_limiters.retain(|_, l| {
                            l.inflight.load(std::sync::atomic::Ordering::Relaxed) > 0
                        });
                    }
                    self.end_user_limiters
                        .entry(key)
                        .or_insert_with(|| Arc::new(Limiter::from_limits(tmpl)))
                        .clone()
                }
            };
            v.push(l);
        }
        v
    }
}
