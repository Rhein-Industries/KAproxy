// Turns the gateway's counter snapshots into totals and per-second rates.
import type { Metrics, Sample } from "./api";

/** Totals since the gateway started, from one snapshot. */
export type Totals = {
  ts: number;
  requests: number;
  errors: number;
  cacheHits: number;
  tokensIn: number;
  tokensOut: number;
  usd: number;
  rejected: number;
  queueTimeouts: number;
  degraded: number;
  mcpCalls: number;
  a2aRequests: number;
  /** Requests, errors and spend by model alias and by `tenant/app`. */
  byModel: Record<string, { requests: number; errors: number; usd: number }>;
  byApp: Record<string, { requests: number; errors: number; usd: number; tokens: number }>;
  /** Mean time to first token in seconds over the life of the process, by target. */
  ttftByTarget: Record<string, number>;
};

const OK = new Set(["ok", "cache_hit"]);

const sum = (samples: Sample[], name: string, pred: (s: Sample) => boolean = () => true) =>
  samples.reduce((n, s) => (s.name === name && pred(s) ? n + s.value : n), 0);

export function totals(m: Metrics): Totals {
  const s = m.samples;
  const byModel: Totals["byModel"] = {};
  const byApp: Totals["byApp"] = {};
  const model = (alias: string) => (byModel[alias] ??= { requests: 0, errors: 0, usd: 0 });
  const app = (key: string) => (byApp[key] ??= { requests: 0, errors: 0, usd: 0, tokens: 0 });
  for (const x of s) {
    const alias = x.labels.model ?? "";
    const key = x.labels.tenant && x.labels.app ? `${x.labels.tenant}/${x.labels.app}` : "";
    if (x.name === "kaproxy_requests_total") {
      const err = OK.has(x.labels.outcome ?? "") ? 0 : x.value;
      if (alias) {
        model(alias).requests += x.value;
        model(alias).errors += err;
      }
      if (key) {
        app(key).requests += x.value;
        app(key).errors += err;
      }
    } else if (x.name === "kaproxy_cost_microusd_total") {
      if (alias) model(alias).usd += x.value / 1e6;
      if (key) app(key).usd += x.value / 1e6;
    } else if (x.name === "kaproxy_tokens_total" && key) {
      app(key).tokens += x.value;
    }
  }
  const ttftByTarget: Record<string, number> = {};
  for (const x of s) {
    if (x.name !== "kaproxy_ttft_seconds_sum" || !x.labels.target) continue;
    const count = s.find((c) => c.name === "kaproxy_ttft_seconds_count" && c.labels.target === x.labels.target)?.value ?? 0;
    if (count > 0) ttftByTarget[x.labels.target] = x.value / count;
  }
  return {
    ts: m.ts_ms,
    requests: sum(s, "kaproxy_requests_total"),
    errors: sum(s, "kaproxy_requests_total", (x) => !OK.has(x.labels.outcome ?? "")),
    cacheHits: sum(s, "kaproxy_requests_total", (x) => x.labels.outcome === "cache_hit"),
    tokensIn: sum(s, "kaproxy_tokens_total", (x) => x.labels.kind === "input"),
    tokensOut: sum(s, "kaproxy_tokens_total", (x) => x.labels.kind === "output"),
    usd: sum(s, "kaproxy_cost_microusd_total") / 1e6,
    rejected: sum(s, "kaproxy_admission_rejected_total"),
    queueTimeouts: sum(s, "kaproxy_queue_timeouts_total"),
    degraded: sum(s, "kaproxy_degraded_total"),
    mcpCalls: sum(s, "kaproxy_mcp_calls_total"),
    a2aRequests: sum(s, "kaproxy_a2a_requests_total"),
    byModel,
    byApp,
    ttftByTarget,
  };
}

/** Per-second rates between two snapshots (0 across a restart, when counters went back). */
export type Rates = { ts: number; rps: number; eps: number; tps: number; usdPerHour: number };

export function rates(prev: Totals, next: Totals): Rates {
  const dt = Math.max(0.001, (next.ts - prev.ts) / 1000);
  const d = (a: number, b: number) => Math.max(0, b - a) / dt;
  return {
    ts: next.ts,
    rps: d(prev.requests, next.requests),
    eps: d(prev.errors, next.errors),
    tps: d(prev.tokensIn + prev.tokensOut, next.tokensIn + next.tokensOut),
    usdPerHour: d(prev.usd, next.usd) * 3600,
  };
}
