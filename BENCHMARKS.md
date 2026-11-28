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
| Semantic cache (off for the alias; three A/B runs against the MCP build on a slower host: 0.11 / 0.19 to 0.21 ms) | 0.11 ms | 0.17 to 0.19 ms |
| Vertex AI provider (A/B against the MCP build in the same session, 3 runs each: base 0.11–0.12 / 0.17–0.22 ms, new 0.10–0.12 / 0.20–0.23 ms) | 0.11 ms | 0.22 ms |

Target: under 1 ms added at P99.

The Vertex path itself (Gemini client, service-account OAuth with a cached token, against a mock Vertex endpoint) adds 0.11 to 0.12 ms P50 and 0.20 to 0.23 ms P99 (`cargo test --release --test vertex -- --ignored --nocapture`). The token is one atomic load on the request path; refreshes run in the background.

An MCP tool call through `/mcp/{server}` adds 0.15 to 0.18 ms P50 and about 0.33 ms P99 over calling the mock MCP server directly (`cargo test --release --test mcp -- --ignored --nocapture`).

An A2A `message/send` through `/a2a/{agent}` adds about 0.21 ms P50 and 0.26 to 0.31 ms P99 over calling the mock agent directly (3,000 calls; `cargo test --release --test a2a -- --ignored --nocapture`). The security hardening commit was measured A/B against the plain A2A commit in the same session: 0.21 / 0.31 ms vs 0.21 / 0.26 ms. An earlier run on a quieter host gave 0.08 / 0.22 ms.

After the MCP hardening (batch caps, single-flight list refresh, cluster-synced call limiters), a tool call through `/mcp/{server}` measured 0.20 to 0.23 ms P50 and 0.31 to 0.38 ms P99 on the same host, within the range the pre-hardening build measured there (0.19 to 0.22 / 0.23 to 0.48 ms).

Run with `KAPROXY_BENCH_REDIS=redis://127.0.0.1:6379` to benchmark with cluster sync running. A noisy host moves these numbers by about ±0.03 ms, so compare builds A/B in the same session.

A cache hit takes 0.11 ms P50 and 0.26 ms P99 end to end, measured from the client with no upstream call (`cache_hit_latency` in the same file). That is faster than one direct request to the in-process mock.

A semantic hit takes 0.31 ms P50 and 0.44 to 0.53 ms P99 end to end (`semantic_hit_latency`), including one embedding call to an in-process mock returning 1536 dimensions. Against a real embeddings API, add that API's latency to every exact miss on an alias with `cache.semantic`; `timeout_ms` caps it.

The index scan is exact (no approximate search) over int8 vectors, with AVX2 when the CPU has it (`cargo test --release --lib lookup_scan_cost -- --ignored --nocapture`):

| Entries in one partition x dimensions | Lookup |
|---|---|
| 1,000 x 1536 | 0.07 ms |
| 10,000 x 1536 | 0.87 ms |
| 10,000 x 384 | 0.24 ms |

## Realtime (WebSocket) relay

OpenAI Realtime protocol through `GET /v1/realtime` against an in-process mock upstream that echoes every frame, release build, 4 worker threads shared by client, gateway and mock:

```sh
cargo test --release --test realtime -- --ignored --nocapture
```

| Measurement | Direct | Through the gateway | Added |
|---|---|---|---|
| Session setup P50 / P99 (TCP + upgrade + first event; the gateway also authenticates, admits and opens the upstream socket) | 0.17 / 0.32 ms | 0.38 / 0.62 ms | 0.21 / 0.30 ms |
| Small event round trip P50 / P99 | 0.044 / 0.086 ms | 0.066 / 0.123 ms | 0.022 / 0.038 ms |
| 6.4 KB audio append round trip P50 / P99 | 0.048 / 0.087 ms | 0.078 / 0.131 ms | 0.029 / 0.044 ms |
| 200 concurrent sessions, 6.4 KB frames | 172k frames/s | 81k frames/s (518 MB/s) | |

Each frame through the gateway crosses two sockets instead of one, so on a shared 4-thread host the throughput roughly halves; per-frame added latency stays around 0.03 ms. Usage metering only looks at the first 256 bytes (OpenAI) or last 2 KB (Gemini) of a frame, so audio frames are never parsed.
