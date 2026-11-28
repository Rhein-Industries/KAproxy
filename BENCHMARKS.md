# Overhead benchmarks

Added latency of the non-streaming passthrough path against an in-process mock upstream,
3,000 sequential requests after warm-up, 4 worker threads, release build:

```sh
cargo test --release --test overhead -- --ignored --nocapture
```

| Change | Added P50 | Added P99 |
|---|---|---|
| Phase 0/1 baseline | 0.18 ms | 0.28 ms |
| QoS phase 2 (budgets, degrade, AIMD, hedging) | 0.16 ms | 0.27 ms |
| Auth (JWT, mTLS, policies, end-user limits, admin API) | 0.19 ms | 0.29 ms |
| Providers (Gemini, Azure, Bedrock, passthrough endpoints) | 0.19 ms | 0.30 ms |
| Response cache + OpenTelemetry spans (cache off for the alias, no exporter) | 0.17 ms | 0.27 ms |
| Cluster mode, Redis sync every 20 ms (A/B against the previous build in the same session: 0.20 / 0.33 ms) | 0.20 ms | 0.31 ms |
| MCP gateway (LLM path; A/B against the cluster build: 0.18 / 0.26 ms) | 0.18 ms | 0.30 ms |
| Vertex AI provider (A/B against the MCP build in the same session, 3 runs each: base 0.11–0.12 / 0.17–0.22 ms, new 0.10–0.12 / 0.20–0.23 ms) | 0.11 ms | 0.22 ms |

Target: under 1 ms added at P99.

The Vertex path itself (Gemini client, service-account OAuth with a cached token, against a mock Vertex endpoint) adds 0.11 to 0.12 ms P50 and 0.20 to 0.23 ms P99 (`cargo test --release --test vertex -- --ignored --nocapture`). The token is one atomic load on the request path; refreshes run in the background.

An MCP tool call through `/mcp/{server}` adds 0.15 to 0.18 ms P50 and about 0.33 ms P99 over calling the mock MCP server directly (`cargo test --release --test mcp -- --ignored --nocapture`).

Run with `KAPROXY_BENCH_REDIS=redis://127.0.0.1:6379` to benchmark with cluster sync running. A noisy host moves these numbers by about ±0.03 ms, so compare builds A/B in the same session.

A cache hit takes 0.11 ms P50 and 0.26 ms P99 end to end, measured from the client with no upstream call (`cache_hit_latency` in the same file). That is faster than one direct request to the in-process mock.
