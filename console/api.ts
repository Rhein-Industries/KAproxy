// The gateway's admin API: types of what it answers and one function per call.

export type Limits = {
  tokens_per_min: number | null;
  requests_per_min: number | null;
  max_concurrency: number | null;
  usd_per_day: number | null;
  usd_per_month: number | null;
};

export type Headroom = {
  tokens_available: number | null;
  requests_available: number | null;
  usd_available: number | null;
  inflight: number;
};

export type TargetStatus = {
  id: string;
  tier: number;
  weight: number;
  healthy: boolean;
  ewma_ttft_ms: number;
  error_rate: number;
  inflight: number;
  quota_remaining: number;
};

export type Queued = { interactive: number; standard: number; batch: number; background: number };

export type PoolStatus = {
  strategy: string;
  limit: number | null;
  inflight: number | null;
  queued: Queued | null;
  degrade_to: string | null;
  targets: TargetStatus[];
};

export type Status = {
  pools: Record<string, PoolStatus>;
  tenants: Record<string, Headroom>;
  apps: Record<string, Headroom>;
  end_users_tracked: number;
  cache: {
    entries: number;
    bytes: number;
    semantic: { entries: number; bytes: number; redis: { connected: boolean; received: number; errors: number } | null };
  };
  cluster: { connected: boolean; last_sync_ms_ago: number | null; errors: number; buckets_synced: number } | null;
};

export type Info = {
  name: string;
  version: string;
  uptime_s: number;
  listen: string;
  config_path: string | null;
  tls: boolean;
  cluster: boolean;
  telemetry: boolean;
  counts: {
    providers: number;
    models: number;
    tenants: number;
    apps: number;
    mcp_servers: number;
    a2a_agents: number;
    runtime_keys: number;
  };
};

export type ConfigKey = {
  id: string;
  source: "sha256" | "env" | "plaintext";
  key_env: string | null;
  disabled: boolean;
  expires_at: string | null;
  allow_models: string[];
};

export type AuthMethod =
  | { type: "jwt"; issuer: string; audience: string | null; jwks_url: string | null; hs256_secret_env: string | null; user_claim: string | null }
  | { type: "mtls"; subjects: string[] };

export type AppConfig = {
  id: string;
  class: "interactive" | "standard" | "batch" | "background";
  limits: Limits;
  end_user_limits: Limits | null;
  allow_models: string[];
  keys: ConfigKey[];
  auth: AuthMethod[];
  policy: {
    max_tokens: number | null;
    max_request_bytes: number | null;
    allow_tools: string[];
    deny_tools: string[];
    stream: boolean | null;
    rules: { expr: string; message: string | null }[];
  };
  mcp: { servers: string[]; allow_tools: string[]; deny_tools: string[]; calls_per_min: number | null } | null;
  a2a: { agents: string[]; allow_skills: string[]; deny_skills: string[]; calls_per_min: number | null; allow_push_notifications: boolean } | null;
};

export type TenantConfig = { id: string; limits: Limits; apps: AppConfig[] };

export type Price = { input_per_mtok: number; output_per_mtok: number; cached_input_per_mtok: number | null };

export type ModelConfig = {
  strategy: string;
  max_inflight: number | null;
  max_attempts: number;
  degrade_to: string | null;
  degrade_on: string[];
  adaptive: { min: number; max: number } | null;
  hedge_after_ms: number | null;
  cache: { ttl_s: number; scope: string; streams: boolean; semantic: { embedding_model: string; threshold: number; embed: string } | null } | null;
  targets: { provider: string; model: string; weight: number; tier: number; price: Price | null }[];
};

export type ProviderConfig = {
  kind: string;
  base_url: string | null;
  region: string | null;
  project: string | null;
  location: string | null;
  api_key: boolean;
  api_key_env: string | null;
  headers: string[];
  timeouts: { connect_ms: number; ttft_ms: number; idle_ms: number; request_ms: number };
};

export type GatewayConfig = {
  listen: string;
  providers: Record<string, ProviderConfig>;
  models: Record<string, ModelConfig>;
  tenants: TenantConfig[];
  qos: { classes: Record<string, { weight: number; max_queue_ms: number }> };
  admin: { keys: ConfigKey[]; key_store: string | null; cors_origins: string[]; ui_dir: string | null };
  cache: { max_bytes: number; max_entry_bytes: number; semantic: { max_bytes: number; redis: boolean } };
  mcp_servers: Record<string, { url: string; token_env: string | null; headers: string[]; timeout_ms: number; tools_ttl_ms: number; isolate_sessions: boolean }>;
  a2a_agents: Record<string, { url: string; card_url: string | null; token_env: string | null; headers: string[]; timeout_ms: number; card_ttl_ms: number }>;
  cluster: { redis_url: boolean; redis_url_env: string | null; prefix: string; sync_interval_ms: number; idle_after_s: number } | null;
  telemetry: { otlp_endpoint: string | null; service_name: string; sample_ratio: number } | null;
  tls: { cert: string; client_ca: boolean } | null;
};

export type Sample = { name: string; labels: Record<string, string>; value: number };
export type Metrics = { ts_ms: number; samples: Sample[] };

export type RuntimeKey = {
  id: string;
  app: string;
  expires_at: number | null;
  allow_models: string[];
  created_at: number;
};

export type CreatedKey = { id: string; app: string; key: string; expires_at: number | null };

export type Connection = { url: string; key: string };

/** A failed call: `status` 0 when the gateway could not be reached. */
export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

/** The gateway's address without a trailing slash; empty means the page's own origin (web only). */
export function baseUrl(url: string) {
  return url.trim().replace(/\/+$/, "");
}

async function call<T>(c: Connection, method: string, path: string, body?: unknown, abort?: AbortSignal): Promise<T> {
  let res: Response;
  try {
    res = await fetch(`${baseUrl(c.url)}${path}`, {
      method,
      headers: {
        authorization: `Bearer ${c.key}`,
        ...(body !== undefined ? { "content-type": "application/json" } : {}),
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: abort,
    });
  } catch (e) {
    if ((e as Error).name === "AbortError") throw e;
    throw new ApiError(`Cannot reach ${baseUrl(c.url) || "this server"}: ${(e as Error).message}`, 0);
  }
  const text = await res.text();
  let data: unknown = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = null;
  }
  if (!res.ok) {
    const msg = (data as { error?: { message?: string } } | null)?.error?.message;
    throw new ApiError(res.status === 401 ? "The admin key was refused." : (msg ?? `HTTP ${res.status}`), res.status);
  }
  return data as T;
}

export const api = {
  info: (c: Connection, abort?: AbortSignal) => call<Info>(c, "GET", "/admin/info", undefined, abort),
  status: (c: Connection, abort?: AbortSignal) => call<Status>(c, "GET", "/admin/status", undefined, abort),
  config: (c: Connection, abort?: AbortSignal) => call<GatewayConfig>(c, "GET", "/admin/config", undefined, abort),
  metrics: (c: Connection, abort?: AbortSignal) => call<Metrics>(c, "GET", "/admin/metrics", undefined, abort),
  keys: (c: Connection, abort?: AbortSignal) => call<{ keys: RuntimeKey[] }>(c, "GET", "/admin/keys", undefined, abort),
  createKey: (c: Connection, req: { tenant: string; app: string; id?: string; expires_in_secs?: number; allow_models: string[] }) =>
    call<CreatedKey>(c, "POST", "/admin/keys", req),
  revokeKey: (c: Connection, id: string) =>
    call<{ id: string; revoked: boolean }>(c, "DELETE", `/admin/keys/${id.split("/").map(encodeURIComponent).join("/")}`),
  reload: (c: Connection) => call<{ reloaded: boolean }>(c, "POST", "/admin/reload"),
  clearCache: (c: Connection) => call<{ cleared: boolean }>(c, "DELETE", "/admin/cache"),
};
