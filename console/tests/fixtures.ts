// What a small gateway answers, for the console's headless tests.
export const GW = "http://127.0.0.1:8080";

export const info = {
  name: "kaproxy",
  version: "0.1.0",
  uptime_s: 3725,
  listen: "0.0.0.0:8080",
  config_path: "/etc/kaproxy.yaml",
  tls: false,
  cluster: false,
  telemetry: false,
  counts: { providers: 2, models: 1, tenants: 1, apps: 1, mcp_servers: 1, a2a_agents: 0, runtime_keys: 0 },
};

const limits = { tokens_per_min: 100000, requests_per_min: 600, max_concurrency: null, usd_per_day: 50, usd_per_month: null };

export const config = {
  listen: "0.0.0.0:8080",
  providers: {
    openai: { kind: "openai", base_url: null, region: null, project: null, location: null, api_key: true, api_key_env: "OPENAI_API_KEY", headers: [], timeouts: { connect_ms: 5000, ttft_ms: 30000, idle_ms: 60000, request_ms: 600000 } },
    anthropic: { kind: "anthropic", base_url: null, region: null, project: null, location: null, api_key: true, api_key_env: "ANTHROPIC_API_KEY", headers: [], timeouts: { connect_ms: 5000, ttft_ms: 30000, idle_ms: 60000, request_ms: 600000 } },
  },
  models: {
    "chat-default": {
      strategy: "latency_score",
      max_inflight: 64,
      max_attempts: 3,
      degrade_to: null,
      degrade_on: [],
      adaptive: null,
      hedge_after_ms: null,
      cache: { ttl_s: 600, scope: "tenant", streams: true, semantic: null },
      targets: [
        { provider: "anthropic", model: "claude-sonnet", weight: 1, tier: 0, price: { input_per_mtok: 3, output_per_mtok: 15, cached_input_per_mtok: null } },
        { provider: "openai", model: "gpt-4o", weight: 1, tier: 1, price: null },
      ],
    },
  },
  tenants: [
    {
      id: "acme",
      limits,
      apps: [
        {
          id: "support-bot",
          class: "interactive",
          limits,
          end_user_limits: null,
          allow_models: [],
          keys: [{ id: "static", source: "sha256", key_env: null, disabled: false, expires_at: null, allow_models: [] }],
          auth: [],
          policy: { max_tokens: 4096, max_request_bytes: null, allow_tools: [], deny_tools: [], stream: null, rules: [] },
          mcp: { servers: ["github"], allow_tools: [], deny_tools: [], calls_per_min: 60 },
          a2a: null,
        },
      ],
    },
  ],
  qos: {
    classes: {
      interactive: { weight: 8, max_queue_ms: 5000 },
      standard: { weight: 4, max_queue_ms: 30000 },
      batch: { weight: 1, max_queue_ms: 300000 },
      background: { weight: 1, max_queue_ms: 600000 },
    },
  },
  admin: { keys: [{ id: "root", source: "sha256", key_env: null, disabled: false, expires_at: null, allow_models: [] }], key_store: "keys.json", cors_origins: [], ui_dir: null },
  cache: { max_bytes: 268435456, max_entry_bytes: 4194304, semantic: { max_bytes: 67108864, redis: false } },
  mcp_servers: { github: { url: "https://mcp.github.test/mcp", token_env: "GITHUB_TOKEN", headers: [], timeout_ms: 60000, tools_ttl_ms: 60000, isolate_sessions: false } },
  a2a_agents: {},
  cluster: null,
  telemetry: null,
  tls: null,
};

export const status = {
  pools: {
    "chat-default": {
      strategy: "LatencyScore",
      limit: 64,
      inflight: 3,
      queued: { interactive: 0, standard: 1, batch: 0, background: 0 },
      degrade_to: null,
      targets: [
        { id: "anthropic/claude-sonnet", tier: 0, weight: 1, healthy: true, ewma_ttft_ms: 412, error_rate: 0.01, inflight: 3, quota_remaining: 0.8 },
        { id: "openai/gpt-4o", tier: 1, weight: 1, healthy: false, ewma_ttft_ms: 0, error_rate: 0.6, inflight: 0, quota_remaining: 1 },
      ],
    },
  },
  tenants: { acme: { tokens_available: 60000, requests_available: 500, usd_available: 40, inflight: 3 } },
  apps: { "acme/support-bot": { tokens_available: 25000, requests_available: 420, usd_available: 40, inflight: 3 } },
  end_users_tracked: 0,
  cache: { entries: 12, bytes: 48000, semantic: { entries: 0, bytes: 0, redis: null } },
  cluster: null,
};

export const metrics = {
  ts_ms: 1764400000000,
  samples: [
    { name: "kaproxy_requests_total", labels: { tenant: "acme", app: "support-bot", model: "chat-default", class: "interactive", outcome: "ok" }, value: 120 },
    { name: "kaproxy_requests_total", labels: { tenant: "acme", app: "support-bot", model: "chat-default", class: "interactive", outcome: "upstream_failed" }, value: 3 },
    { name: "kaproxy_cost_microusd_total", labels: { tenant: "acme", app: "support-bot", model: "chat-default" }, value: 1250000 },
  ],
};

export function routes(overrides: Record<string, unknown> = {}) {
  return {
    [`GET ${GW}/admin/info`]: { body: info },
    [`GET ${GW}/admin/config`]: { body: config },
    [`GET ${GW}/admin/status`]: { body: status },
    [`GET ${GW}/admin/metrics`]: { body: metrics },
    [`GET ${GW}/admin/keys`]: { body: { keys: [] } },
    ...overrides,
  };
}
