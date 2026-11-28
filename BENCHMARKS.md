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

Target: under 1 ms added at P99.

A cache hit takes 0.11 ms P50 and 0.26 ms P99 end to end, measured from the client with no upstream call (`cache_hit_latency` in the same file). That is faster than one direct request to the in-process mock.
