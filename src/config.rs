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
    #[serde(default)]
    pub admin: AdminConfig,
    /// Serve HTTPS (and optionally require or accept client certificates).
    pub tls: Option<TlsConfig>,
    /// Response cache storage, shared by every model with `cache` set.
    #[serde(default)]
    pub cache: CacheStore,
    /// OpenTelemetry trace export (read once at startup).
    pub telemetry: Option<TelemetryConfig>,
    /// Share limits, budgets and runtime keys between gateway instances through Redis
    /// (read once at startup).
    pub cluster: Option<ClusterConfig>,
    /// Upstream MCP servers, aggregated behind `POST /mcp`.
    #[serde(default)]
    pub mcp_servers: BTreeMap<String, McpServerConfig>,
    /// Upstream A2A agents, exposed behind `/a2a/{agent}`.
    #[serde(default)]
    pub a2a_agents: BTreeMap<String, A2aAgentConfig>,
    /// Gateway-wide A2A settings.
    #[serde(default)]
    pub a2a_gateway: A2aGatewayConfig,
    /// Realtime (WebSocket) sessions: OpenAI Realtime and Gemini Live.
    #[serde(default)]
    pub realtime: RealtimeConfig,
}

/// Limits for realtime WebSocket sessions.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RealtimeConfig {
    /// Hard cap on one session's length.
    pub max_session_secs: u64,
    /// Close a session after this long without a message in either direction (0 = never).
    pub idle_timeout_secs: u64,
    /// Tokens reserved against the token and dollar buckets when a session opens. Actual
    /// usage replaces the reservation once it is larger, and when the session ends.
    pub estimate_tokens: u64,
    /// How long a Gemini Live client may take to send its `setup` message.
    pub setup_timeout_ms: u64,
}

impl Default for RealtimeConfig {
    fn default() -> Self {
        Self {
            max_session_secs: 3600,
            idle_timeout_secs: 600,
            estimate_tokens: 8192,
            setup_timeout_ms: 10_000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    /// `redis://host:6379/0` or `rediss://...`. Or set `redis_url_env`.
    pub redis_url: Option<String>,
    pub redis_url_env: Option<String>,
    /// Prefix for every Redis key, so several gateways can share one Redis.
    #[serde(default = "default_prefix")]
    pub prefix: String,
    /// How often local buckets are reconciled with the cluster. Cluster-wide limits can be
    /// overshot by roughly this long's worth of traffic from the other instances.
    #[serde(default = "default_sync_ms")]
    pub sync_interval_ms: u64,
    /// Limiters unused locally for this long are not synced (end-user limiters especially).
    #[serde(default = "default_idle_s")]
    pub idle_after_s: u64,
}

fn default_prefix() -> String {
    "kaproxy".into()
}
fn default_sync_ms() -> u64 {
    100
}
fn default_idle_s() -> u64 {
    120
}

impl ClusterConfig {
    pub fn url(&self) -> Result<String> {
        match (&self.redis_url, &self.redis_url_env) {
            (Some(u), _) => Ok(u.clone()),
            (None, Some(e)) => {
                std::env::var(e).with_context(|| format!("cluster: env var {e} is not set"))
            }
            (None, None) => bail!("cluster needs redis_url or redis_url_env"),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct CacheStore {
    /// Total bytes of cached response bodies kept in memory (least recently used are evicted).
    pub max_bytes: u64,
    /// Responses larger than this are not cached.
    pub max_entry_bytes: u64,
    /// Vector index for models with `cache.semantic` set.
    pub semantic: SemanticStore,
}

impl Default for CacheStore {
    fn default() -> Self {
        Self {
            max_bytes: 256 << 20,
            max_entry_bytes: 4 << 20,
            semantic: SemanticStore::default(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SemanticStore {
    /// Total bytes of embedding vectors kept in the in-process index (oldest evicted first).
    pub max_bytes: u64,
    /// Share semantic entries between gateway instances through Redis. Lookups stay
    /// in-process; Redis carries new entries to every instance and holds the bodies.
    pub redis: Option<SemanticRedis>,
}

impl Default for SemanticStore {
    fn default() -> Self {
        Self {
            max_bytes: 64 << 20,
            redis: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticRedis {
    /// Defaults to `cluster.redis_url` / `cluster.redis_url_env`.
    pub redis_url: Option<String>,
    pub redis_url_env: Option<String>,
    /// Defaults to `cluster.prefix`, else `kaproxy`.
    pub prefix: Option<String>,
    /// Entries kept in the shared log that new instances replay on startup.
    #[serde(default = "default_log_len")]
    pub max_log_entries: u64,
}

fn default_log_len() -> u64 {
    100_000
}

impl SemanticRedis {
    pub fn url(&self, cluster: Option<&ClusterConfig>) -> Result<String> {
        match (&self.redis_url, &self.redis_url_env, cluster) {
            (Some(u), _, _) => Ok(u.clone()),
            (None, Some(e), _) => std::env::var(e)
                .with_context(|| format!("cache.semantic.redis: env var {e} is not set")),
            (None, None, Some(c)) => c.url(),
            (None, None, None) => {
                bail!("cache.semantic.redis needs redis_url, redis_url_env or a cluster block")
            }
        }
    }

    pub fn prefix(&self, cluster: Option<&ClusterConfig>) -> String {
        self.prefix
            .clone()
            .or_else(|| cluster.map(|c| c.prefix.clone()))
            .unwrap_or_else(default_prefix)
    }
}

/// Exact-match response cache for one model alias.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelCache {
    /// How long an entry is served, e.g. `10m` or `1h`.
    #[serde(deserialize_with = "de_duration")]
    pub ttl: std::time::Duration,
    /// Who may share an entry: `tenant` (default), `app`, or `global`.
    #[serde(default)]
    pub scope: CacheScope,
    /// Also cache streamed responses and replay them as a stream. Default true.
    #[serde(default = "yes")]
    pub streams: bool,
    /// Also answer requests whose prompt means the same as a cached one (opt-in).
    pub semantic: Option<SemanticCache>,
}

/// Semantic lookup for one alias: on an exact miss, embed the prompt and serve the closest
/// cached response if its cosine similarity is at least `threshold`. Everything except the
/// embedded text (system prompt, earlier turns, tools, sampling parameters, `stream`) must
/// still match exactly.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticCache {
    /// Model alias that serves `/v1/embeddings` (an OpenAI or Azure OpenAI target).
    pub embedding_model: String,
    /// Minimum cosine similarity for a hit, 0 to 1. Default 0.95.
    #[serde(default = "default_threshold")]
    pub threshold: f32,
    /// What to embed: `last_user` (default; earlier turns must match exactly) or
    /// `messages` (the whole conversation text).
    #[serde(default)]
    pub embed: EmbedInput,
    /// Give up on the embedding call after this long and treat the request as a miss.
    #[serde(default = "default_embed_timeout")]
    pub timeout_ms: u64,
    /// Prompts with more text than this skip the semantic lookup.
    #[serde(default = "default_embed_bytes")]
    pub max_input_bytes: usize,
}

fn default_threshold() -> f32 {
    0.95
}
fn default_embed_timeout() -> u64 {
    500
}
fn default_embed_bytes() -> usize {
    16 << 10
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EmbedInput {
    #[default]
    LastUser,
    Messages,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CacheScope {
    #[default]
    Tenant,
    App,
    Global,
}

fn de_duration<'de, D: serde::Deserializer<'de>>(d: D) -> Result<std::time::Duration, D::Error> {
    let s = String::deserialize(d)?;
    humantime::parse_duration(&s).map_err(serde::de::Error::custom)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    /// OTLP/HTTP collector base URL, e.g. `http://otel-collector:4318`. Falls back to
    /// `OTEL_EXPORTER_OTLP_ENDPOINT`.
    pub otlp_endpoint: Option<String>,
    #[serde(default = "default_service")]
    pub service_name: String,
    /// Fraction of new traces to sample (0.0 to 1.0). Requests with a sampled `traceparent`
    /// are always kept.
    #[serde(default = "one")]
    pub sample_ratio: f64,
}

fn default_service() -> String {
    "kaproxy".into()
}
fn one() -> f64 {
    1.0
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdminConfig {
    /// Keys allowed to call `/admin/*`. Same shape as app keys.
    #[serde(default)]
    pub keys: Vec<KeyConfig>,
    /// JSON file where keys created and revoked through the admin API are persisted (hashes only).
    pub key_store: Option<String>,
    /// Origins allowed to call `/admin/*` from a browser (CORS), e.g. a separately hosted
    /// admin console. `"*"` allows any origin. The console served from `ui_dir` needs none.
    #[serde(default)]
    pub cors_origins: Vec<String>,
    /// Directory with the built web admin console (`nsh package --target web`), served at `/ui/`.
    pub ui_dir: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    pub cert: String,
    pub key: String,
    /// CA bundle for client certificates. When set, clients may present a certificate, and apps
    /// with `auth: [{ type: mtls }]` match on it. Clients without one can still use API keys.
    pub client_ca: Option<String>,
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
    /// Most JSON-RPC messages accepted in one MCP batch; larger batches get `-32600`.
    pub mcp_max_batch: usize,
}

impl Default for Defaults {
    fn default() -> Self {
        Self {
            estimate_max_tokens: 1024,
            anthropic_max_tokens: 4096,
            max_body_bytes: 32 * 1024 * 1024,
            mcp_max_batch: 64,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConfig {
    /// `openai` covers any Chat Completions compatible server (vLLM, SGLang, Ollama, Groq...).
    pub kind: ProviderKind,
    pub base_url: Option<String>,
    /// Azure OpenAI `api-version` (default 2024-10-21).
    pub api_version: Option<String>,
    /// Bedrock region (default from AWS_REGION).
    pub region: Option<String>,
    /// Environment variables holding AWS credentials (defaults: AWS_ACCESS_KEY_ID,
    /// AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN).
    pub aws_access_key_id_env: Option<String>,
    pub aws_secret_access_key_env: Option<String>,
    pub aws_session_token_env: Option<String>,
    /// Vertex AI: GCP project (default: the credentials file's `project_id`, then
    /// GOOGLE_CLOUD_PROJECT).
    pub project: Option<String>,
    /// Vertex AI location such as `us-central1`, `europe-west1` or `global` (default:
    /// GOOGLE_CLOUD_LOCATION, then `global`).
    pub location: Option<String>,
    /// Vertex AI: service-account key or gcloud ADC file. Default: Application Default
    /// Credentials (GOOGLE_APPLICATION_CREDENTIALS, gcloud ADC, then the metadata server).
    pub credentials_file: Option<String>,
    pub api_key: Option<String>,
    pub api_key_env: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub timeouts: Timeouts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    Openai,
    Anthropic,
    Gemini,
    /// Azure OpenAI deployments: target `model` is the deployment name.
    AzureOpenai,
    /// Anthropic models on AWS Bedrock (InvokeModel), signed with SigV4.
    Bedrock,
    /// Gemini models on Google Vertex AI (`generateContent`), OAuth via GCP credentials.
    Vertex,
    /// Anthropic models on Google Vertex AI (`rawPredict`), OAuth via GCP credentials.
    VertexAnthropic,
}

impl ProviderKind {
    /// `gen_ai.provider.name` for tracing.
    pub fn genai_name(self) -> &'static str {
        match self {
            ProviderKind::Openai => "openai",
            ProviderKind::Anthropic => "anthropic",
            ProviderKind::Gemini => "gcp.gemini",
            ProviderKind::AzureOpenai => "azure.ai.openai",
            ProviderKind::Bedrock => "aws.bedrock",
            ProviderKind::Vertex | ProviderKind::VertexAnthropic => "gcp.vertex_ai",
        }
    }
    pub fn family(self) -> Family {
        match self {
            ProviderKind::Openai | ProviderKind::AzureOpenai => Family::Openai,
            ProviderKind::Anthropic | ProviderKind::Bedrock | ProviderKind::VertexAnthropic => {
                Family::Anthropic
            }
            ProviderKind::Gemini | ProviderKind::Vertex => Family::Gemini,
        }
    }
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

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub tokens_per_min: Option<u64>,
    pub requests_per_min: Option<u64>,
    pub max_concurrency: Option<u32>,
    /// Rolling 24 h dollar budget (needs `price` on targets).
    pub usd_per_day: Option<f64>,
    /// Rolling 30 day dollar budget.
    pub usd_per_month: Option<f64>,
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
    /// Non-key credentials: JWT/OIDC and mTLS client certificates.
    #[serde(default)]
    pub auth: Vec<AuthMethod>,
    #[serde(default)]
    pub policy: Policy,
    /// Limits applied per end user (from `x-kaproxy-user`, the JWT `user_claim`, or the body's `user`).
    pub end_user_limits: Option<Limits>,
    /// Access to MCP servers through `/mcp`. Without this the app sees no MCP tools.
    pub mcp: Option<AppMcp>,
    /// Access to A2A agents through `/a2a`. Without this the app sees no agents.
    pub a2a: Option<AppA2a>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppMcp {
    /// MCP servers (names under `mcp_servers`) this app may use. `["*"]` for all.
    pub servers: Vec<String>,
    /// Tool globs, as the app sees them (`server__tool`). Empty means all tools of the servers.
    #[serde(default)]
    pub allow_tools: Vec<String>,
    /// Tool globs that are always refused; checked before `allow_tools`.
    #[serde(default)]
    pub deny_tools: Vec<String>,
    /// Prompt globs, as the app sees them (`server__prompt`). Empty means all prompts.
    #[serde(default)]
    pub allow_prompts: Vec<String>,
    /// Prompt globs that are always refused; checked before `allow_prompts`.
    #[serde(default)]
    pub deny_prompts: Vec<String>,
    /// Resource globs over `server__<original upstream URI>` (e.g. `docs__file:///public/*`),
    /// also applied to resource templates' `uriTemplate`. Empty means all resources.
    #[serde(default)]
    pub allow_resources: Vec<String>,
    /// Resource globs that are always refused; checked before `allow_resources`.
    #[serde(default)]
    pub deny_resources: Vec<String>,
    /// Tool calls, `prompts/get` and `resources/read` per minute for this app, across all
    /// MCP servers.
    pub calls_per_min: Option<u64>,
}

/// An upstream MCP server (Streamable HTTP transport).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpServerConfig {
    pub url: String,
    /// Bearer token sent upstream, from this environment variable. Apps never see it.
    pub token_env: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Per-call timeout.
    #[serde(default = "default_mcp_timeout")]
    pub timeout_ms: u64,
    /// How long a server's tool list is cached.
    #[serde(default = "default_mcp_list_ttl")]
    pub tools_ttl_ms: u64,
    /// Keep a separate upstream session per app instead of one shared by every app. Needed
    /// for servers that keep per-session state.
    #[serde(default)]
    pub isolate_sessions: bool,
}

/// Per-app access to A2A agents.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppA2a {
    /// Agents (names under `a2a_agents`) this app may use. `["*"]` for all.
    pub agents: Vec<String>,
    /// Skill globs matched against `agent__skill`. Empty means all skills.
    #[serde(default)]
    pub allow_skills: Vec<String>,
    /// Skill globs that are always hidden; checked before `allow_skills`.
    #[serde(default)]
    pub deny_skills: Vec<String>,
    /// JSON-RPC calls per minute for this app, across all agents.
    pub calls_per_min: Option<u64>,
    /// Allow push notification configs (they make the upstream agent call arbitrary URLs).
    #[serde(default)]
    pub allow_push_notifications: bool,
}

/// An upstream A2A agent (JSON-RPC transport).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct A2aAgentConfig {
    /// The agent's JSON-RPC endpoint.
    pub url: String,
    /// Agent card URL. Defaults to `{origin of url}/.well-known/agent-card.json`.
    pub card_url: Option<String>,
    /// Bearer token sent upstream, from this environment variable. Apps never see it.
    pub token_env: Option<String>,
    /// Extra upstream headers; `${VAR}` is replaced by the environment variable's value.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Timeout for non-streaming calls, and the idle timeout of streams.
    #[serde(default = "default_a2a_timeout")]
    pub timeout_ms: u64,
    /// How long the agent card is cached.
    #[serde(default = "default_a2a_card_ttl")]
    pub card_ttl_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct A2aGatewayConfig {
    /// Base URL written into rewritten agent cards, e.g. `https://gw.example.com`.
    /// Defaults to the request's `x-forwarded-proto` / `host`.
    pub public_url: Option<String>,
    /// Environment variable with the secret that signs task and context ids (at least 32
    /// bytes). Set the same value on every instance of a cluster. Default: random per process.
    pub task_secret_env: Option<String>,
    /// Request body limit for `POST /a2a/{agent}`.
    pub max_body_bytes: usize,
}

impl Default for A2aGatewayConfig {
    fn default() -> Self {
        Self {
            public_url: None,
            task_secret_env: None,
            max_body_bytes: 4 << 20,
        }
    }
}

/// A name that prefixes `__`-separated items: it must not contain `__` or start or end with
/// `_`, or `a_` + `__` + `x` would read as `a` + `__` + `_x`.
fn valid_prefix_name(name: &str) -> bool {
    !name.is_empty()
        && !name.contains("__")
        && !name.starts_with('_')
        && !name.ends_with('_')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn default_a2a_timeout() -> u64 {
    300_000
}
fn default_a2a_card_ttl() -> u64 {
    300_000
}

fn default_mcp_timeout() -> u64 {
    60_000
}
fn default_mcp_list_ttl() -> u64 {
    60_000
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthMethod {
    Jwt {
        issuer: String,
        audience: Option<String>,
        /// Fetch RS/ES/EdDSA keys from this JWKS URL (cached, refreshed on unknown `kid`).
        jwks_url: Option<String>,
        /// Or verify HS256 tokens with a shared secret from this environment variable.
        hs256_secret_env: Option<String>,
        /// Claim that names the end user. Defaults to `sub`.
        user_claim: Option<String>,
    },
    Mtls {
        /// Accepted identities: SAN URIs (SPIFFE IDs), SAN DNS names, or `CN=<common name>`.
        subjects: Vec<String>,
    },
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    /// Cap on requested output tokens.
    pub max_tokens: Option<u64>,
    pub max_request_bytes: Option<usize>,
    /// Requests may only declare these tools (empty = any).
    #[serde(default)]
    pub allow_tools: Vec<String>,
    #[serde(default)]
    pub deny_tools: Vec<String>,
    /// Require `stream: true` or `false`.
    pub stream: Option<bool>,
    /// CEL expressions that must evaluate to true. Variables: `request` (model, max_tokens,
    /// stream, tools, bytes, messages, user) and `principal` (tenant, app, key, class, end_user, via).
    #[serde(default)]
    pub rules: Vec<PolicyRule>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyRule {
    pub expr: String,
    pub message: Option<String>,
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
    /// RFC 3339 time after which the key stops working.
    pub expires_at: Option<String>,
    /// Narrow the app's `allow_models` for this key.
    #[serde(default)]
    pub allow_models: Vec<String>,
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
    /// Alias to route to instead when this pool cannot take the request (see `degrade_on`).
    pub degrade_to: Option<String>,
    /// When to degrade. Defaults to both `budget` and `saturated` if `degrade_to` is set.
    #[serde(default)]
    pub degrade_on: Vec<DegradeOn>,
    /// Adapt `max_inflight` between these bounds with AIMD, driven by 429/529s and timeouts.
    pub adaptive: Option<Adaptive>,
    /// Interactive class only: if the first target has not sent a byte after this long,
    /// race a second target and keep whichever answers first.
    pub hedge_after_ms: Option<u64>,
    /// Exact-match response cache for this alias.
    pub cache: Option<ModelCache>,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DegradeOn {
    /// The app's or tenant's dollar budget cannot afford this pool but can afford `degrade_to`.
    Budget,
    /// This pool has no free slot right now and `degrade_to` does.
    Saturated,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Adaptive {
    pub min: u32,
    pub max: u32,
}

/// USD per million tokens.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Price {
    pub input_per_mtok: f64,
    pub output_per_mtok: f64,
    /// Defaults to 10% of the input price.
    pub cached_input_per_mtok: Option<f64>,
    /// Audio input tokens (realtime sessions). Defaults to the input price.
    pub audio_input_per_mtok: Option<f64>,
    /// Audio output tokens (realtime sessions). Defaults to the output price.
    pub audio_output_per_mtok: Option<f64>,
}

impl Price {
    pub fn cost(&self, input: u64, cached: u64, output: u64) -> f64 {
        let cached_price = self
            .cached_input_per_mtok
            .unwrap_or(self.input_per_mtok * 0.1);
        (input.saturating_sub(cached) as f64 * self.input_per_mtok
            + cached as f64 * cached_price
            + output as f64 * self.output_per_mtok)
            / 1_000_000.0
    }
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
    pub price: Option<Price>,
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
        if let Some(t) = &self.telemetry
            && !(0.0..=1.0).contains(&t.sample_ratio)
        {
            bail!("telemetry.sample_ratio must be between 0 and 1");
        }
        for name in self.mcp_servers.keys() {
            if !valid_prefix_name(name) {
                bail!(
                    "mcp server name `{name}` must be [A-Za-z0-9_-], without `__` and not starting or ending with `_`"
                );
            }
        }
        for name in self.a2a_agents.keys() {
            if !valid_prefix_name(name) {
                bail!(
                    "a2a agent name `{name}` must be [A-Za-z0-9_-], without `__` and not starting or ending with `_`"
                );
            }
        }
        for t in &self.tenants {
            for a in &t.apps {
                if let Some(m) = &a.a2a {
                    for s in &m.agents {
                        if s != "*" && !self.a2a_agents.contains_key(s) {
                            bail!("app `{}/{}` references unknown a2a agent `{s}`", t.id, a.id);
                        }
                    }
                }
            }
        }
        for t in &self.tenants {
            for a in &t.apps {
                if let Some(m) = &a.mcp {
                    for s in &m.servers {
                        if s != "*" && !self.mcp_servers.contains_key(s) {
                            bail!(
                                "app `{}/{}` references unknown mcp server `{s}`",
                                t.id,
                                a.id
                            );
                        }
                    }
                }
            }
        }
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
            if let Some(c) = &m.cache
                && c.ttl.is_zero()
            {
                bail!("model `{alias}`: cache ttl must be > 0");
            }
            if let Some(sc) = m.cache.as_ref().and_then(|c| c.semantic.as_ref()) {
                if sc.embedding_model == *alias || !self.models.contains_key(&sc.embedding_model) {
                    bail!(
                        "model `{alias}`: cache.semantic.embedding_model `{}` is unknown or self",
                        sc.embedding_model
                    );
                }
                if !(sc.threshold > 0.0 && sc.threshold <= 1.0) {
                    bail!("model `{alias}`: cache.semantic.threshold must be in (0, 1]");
                }
            }
            if let Some(d) = &m.degrade_to
                && (d == alias || !self.models.contains_key(d))
            {
                bail!("model `{alias}` degrades to unknown or self alias `{d}`");
            }
            if let Some(a) = m.adaptive {
                if a.min == 0 || a.min > a.max {
                    bail!("model `{alias}`: adaptive needs 0 < min <= max");
                }
                if m.max_inflight.is_none() {
                    bail!("model `{alias}`: adaptive needs max_inflight as the starting limit");
                }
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
                for m in &a.auth {
                    if let AuthMethod::Jwt {
                        jwks_url,
                        hs256_secret_env,
                        issuer,
                        ..
                    } = m
                        && jwks_url.is_some() == hs256_secret_env.is_some()
                    {
                        bail!(
                            "app `{}/{}`: jwt auth for `{issuer}` needs exactly one of jwks_url, hs256_secret_env",
                            t.id,
                            a.id
                        );
                    }
                }
                for k in &a.keys {
                    if let Some(e) = &k.expires_at {
                        humantime::parse_rfc3339_weak(e).with_context(|| {
                            format!("key `{}`: expires_at `{e}` is not RFC 3339", k.id)
                        })?;
                    }
                    for m in &k.allow_models {
                        if !self.models.contains_key(m) {
                            bail!("key `{}` allows unknown model `{m}`", k.id);
                        }
                    }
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
    fn server_and_agent_names_cannot_blur_the_separator() {
        for bad in ["a_", "_a", "a__b", "", "a.b"] {
            for section in ["mcp_servers", "a2a_agents"] {
                let y = format!(
                    "providers: {{}}\nmodels: {{}}\n{section}: {{ \"{bad}\": {{ url: \"http://x/\" }} }}\n"
                );
                assert!(Config::parse(&y).is_err(), "{section} `{bad}` accepted");
            }
        }
        for ok in ["a", "a_b", "a-b", "gh2"] {
            let y = format!(
                "providers: {{}}\nmodels: {{}}\nmcp_servers: {{ \"{ok}\": {{ url: \"http://x/\" }} }}\n"
            );
            Config::parse(&y).unwrap();
        }
    }

    #[test]
    fn price_cost() {
        let p = Price {
            input_per_mtok: 3.0,
            output_per_mtok: 15.0,
            cached_input_per_mtok: None,
            audio_input_per_mtok: None,
            audio_output_per_mtok: None,
        };
        let c = p.cost(1_000_000, 500_000, 100_000);
        assert!((c - (1.5 + 0.15 + 1.5)).abs() < 1e-9);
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
