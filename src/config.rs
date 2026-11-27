//! Declarative YAML configuration.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::ir::Family;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_listen")]
    pub listen: String,
    #[serde(default)]
    pub defaults: Defaults,
    pub providers: BTreeMap<String, ProviderConfig>,
    #[serde(default)]
    pub tenants: Vec<TenantConfig>,
    pub models: BTreeMap<String, ModelConfig>,
    #[serde(default)]
    pub qos: QosConfig,
}

fn default_listen() -> String {
    "0.0.0.0:8080".into()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Defaults {
    /// Output tokens assumed at admission when a request sets no max_tokens.
    pub estimate_max_tokens: u64,
    /// max_tokens sent to Anthropic when translating a request that set none (Anthropic requires it).
    pub anthropic_max_tokens: u64,
    /// Request body limit in bytes.
    pub max_body_bytes: usize,
}

impl Default for Defaults {
    fn default() -> Self {
        Self {
            estimate_max_tokens: 1024,
            anthropic_max_tokens: 4096,
            max_body_bytes: 32 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConfig {
    /// Wire format the upstream speaks. `openai` covers any Chat Completions compatible server.
    pub kind: Family,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    pub api_key_env: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub timeouts: Timeouts,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Timeouts {
    pub connect_ms: u64,
    /// Streaming: time until the first body chunk. Exceeding it triggers failover.
    pub ttft_ms: u64,
    /// Streaming: max gap between chunks once streaming has started.
    pub idle_ms: u64,
    /// Non-streaming: total time for the upstream response.
    pub request_ms: u64,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            connect_ms: 5_000,
            ttft_ms: 30_000,
            idle_ms: 60_000,
            request_ms: 600_000,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub tokens_per_min: Option<u64>,
    pub requests_per_min: Option<u64>,
    pub max_concurrency: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TenantConfig {
    pub id: String,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub apps: Vec<AppConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    pub id: String,
    #[serde(default)]
    pub class: Class,
    #[serde(default)]
    pub limits: Limits,
    /// Model aliases this app may call. Empty means all.
    #[serde(default)]
    pub allow_models: Vec<String>,
    #[serde(default)]
    pub keys: Vec<KeyConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyConfig {
    pub id: String,
    /// Hex SHA-256 of the key (preferred; generate with `kaproxy hash-key`).
    pub sha256: Option<String>,
    /// Plaintext key (development only).
    pub key: Option<String>,
    /// Read the plaintext key from this environment variable.
    pub key_env: Option<String>,
    #[serde(default)]
    pub disabled: bool,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Class {
    Interactive,
    #[default]
    Standard,
    Batch,
    Background,
}

impl Class {
    pub const ALL: [Class; 4] = [
        Class::Interactive,
        Class::Standard,
        Class::Batch,
        Class::Background,
    ];

    pub fn idx(self) -> usize {
        self as usize
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Class::Interactive => "interactive",
            Class::Standard => "standard",
            Class::Batch => "batch",
            Class::Background => "background",
        }
    }
    pub fn parse(s: &str) -> Option<Class> {
        Class::ALL
            .into_iter()
            .find(|c| c.as_str().eq_ignore_ascii_case(s.trim()))
    }
    /// A request may lower its class, never raise it.
    pub fn lower_to(self, requested: Option<Class>) -> Class {
        match requested {
            Some(r) if r > self => r,
            _ => self,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassConfig {
    /// Weighted-fair-queuing share. 0 means served only when every other class is idle.
    pub weight: u32,
    /// Longest a request of this class may wait for admission and scheduling.
    pub max_queue_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[derive(Default)]
pub struct QosConfig {
    #[serde(default)]
    pub classes: BTreeMap<Class, ClassConfig>,
}

impl QosConfig {
    pub fn class(&self, c: Class) -> ClassConfig {
        self.classes.get(&c).copied().unwrap_or(match c {
            Class::Interactive => ClassConfig {
                weight: 8,
                max_queue_ms: 5_000,
            },
            Class::Standard => ClassConfig {
                weight: 4,
                max_queue_ms: 30_000,
            },
            Class::Batch => ClassConfig {
                weight: 1,
                max_queue_ms: 300_000,
            },
            Class::Background => ClassConfig {
                weight: 0,
                max_queue_ms: 600_000,
            },
        })
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    /// Power-of-two-choices on a latency/load/quota score.
    #[default]
    LatencyScore,
    WeightedRoundRobin,
    LeastInflight,
    /// Weighted rendezvous hashing on a conversation key, for prompt-cache affinity.
    Affinity,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelConfig {
    #[serde(default)]
    pub strategy: Strategy,
    /// Max concurrent upstream requests for this pool. When reached, requests queue by QoS class.
    pub max_inflight: Option<u32>,
    #[serde(default = "default_attempts")]
    pub max_attempts: u32,
    pub targets: Vec<TargetConfig>,
}

fn default_attempts() -> u32 {
    3
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetConfig {
    pub provider: String,
    pub model: String,
    #[serde(default = "default_weight")]
    pub weight: u32,
    /// 0 = primary. Higher tiers are used only when every lower tier is unhealthy or exhausted.
    #[serde(default)]
    pub tier: u32,
}

fn default_weight() -> u32 {
    1
}

impl Config {
    pub fn load(path: &Path) -> Result<Config> {
        let s =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&s)
    }

    pub fn parse(s: &str) -> Result<Config> {
        let cfg: Config = serde_yaml::from_str(s).context("parsing config")?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<()> {
        for (alias, m) in &self.models {
            if m.targets.is_empty() {
                bail!("model `{alias}` has no targets");
            }
            for t in &m.targets {
                if !self.providers.contains_key(&t.provider) {
                    bail!(
                        "model `{alias}` references unknown provider `{}`",
                        t.provider
                    );
                }
                if t.weight == 0 {
                    bail!("model `{alias}` target `{}` has weight 0", t.model);
                }
            }
            if m.max_inflight == Some(0) {
                bail!("model `{alias}` has max_inflight 0");
            }
        }
        let mut tenants = HashSet::new();
        for t in &self.tenants {
            if !tenants.insert(&t.id) {
                bail!("duplicate tenant `{}`", t.id);
            }
            let mut apps = HashSet::new();
            for a in &t.apps {
                if !apps.insert(&a.id) {
                    bail!("duplicate app `{}/{}`", t.id, a.id);
                }
                for m in &a.allow_models {
                    if !self.models.contains_key(m) {
                        bail!("app `{}/{}` allows unknown model `{m}`", t.id, a.id);
                    }
                }
                for k in &a.keys {
                    let n = [k.sha256.is_some(), k.key.is_some(), k.key_env.is_some()]
                        .iter()
                        .filter(|b| **b)
                        .count();
                    if n != 1 {
                        bail!(
                            "key `{}` of app `{}/{}` needs exactly one of sha256, key, key_env",
                            k.id,
                            t.id,
                            a.id
                        );
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_example_config() {
        let cfg = Config::parse(include_str!("../kaproxy.example.yaml")).unwrap();
        assert!(cfg.models.contains_key("chat-default"));
    }

    #[test]
    fn rejects_unknown_provider() {
        let err = Config::parse(
            "providers: {}\nmodels:\n  m:\n    targets: [{provider: nope, model: x}]\n",
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("unknown provider"));
    }

    #[test]
    fn class_can_only_be_lowered() {
        assert_eq!(
            Class::Standard.lower_to(Some(Class::Interactive)),
            Class::Standard
        );
        assert_eq!(Class::Standard.lower_to(Some(Class::Batch)), Class::Batch);
        assert_eq!(Class::Interactive.lower_to(None), Class::Interactive);
    }
}
