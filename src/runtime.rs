//! Runtime state built from a validated config. Swapped atomically on reload.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use anyhow::{Context, Result};

use crate::auth::{Authenticator, Principal};
use crate::config::{Class, Config, Defaults, QosConfig};
use crate::ir::Family;
use crate::lb::{AdaptiveLimit, Pool, Provider, Target};
use crate::qos::Scheduler;
use crate::ratelimit::Limiter;

pub struct Runtime {
    pub auth: Authenticator,
    pub pools: BTreeMap<String, Pool>,
    pub tenant_limits: HashMap<String, Arc<Limiter>>,
    pub app_limits: HashMap<Arc<str>, Arc<Limiter>>,
    pub qos: QosConfig,
    pub defaults: Defaults,
}

fn default_base(f: Family) -> &'static str {
    match f {
        Family::Openai => "https://api.openai.com",
        Family::Anthropic => "https://api.anthropic.com",
    }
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
            providers.insert(
                name.clone(),
                Arc::new(Provider {
                    name: name.clone(),
                    family: p.kind,
                    base_url: p
                        .base_url
                        .clone()
                        .unwrap_or_else(|| default_base(p.kind).to_string()),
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
                },
            );
        }

        let mut tenant_limits = HashMap::new();
        let mut app_limits = HashMap::new();
        for t in &cfg.tenants {
            tenant_limits.insert(t.id.clone(), Arc::new(Limiter::from_limits(&t.limits)));
            for a in &t.apps {
                app_limits.insert(
                    Arc::from(format!("{}/{}", t.id, a.id)),
                    Arc::new(Limiter::from_limits(&a.limits)),
                );
            }
        }

        Ok(Runtime {
            auth: Authenticator::build(cfg)?,
            pools,
            tenant_limits,
            app_limits,
            qos: cfg.qos.clone(),
            defaults: cfg.defaults.clone(),
        })
    }

    /// Limiters that apply to a principal, outermost first.
    pub fn limiters_for(&self, p: &Principal) -> Vec<Arc<Limiter>> {
        let mut v = Vec::with_capacity(2);
        if let Some(l) = self.tenant_limits.get(&p.tenant) {
            v.push(l.clone());
        }
        if let Some(l) = self.app_limits.get(&p.app_key) {
            v.push(l.clone());
        }
        v
    }
}
