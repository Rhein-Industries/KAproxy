# KAproxy

A QoS-first AI API gateway in Rust. One static binary that sits between your apps and LLM providers and decides **who gets capacity, when, and from which upstream**.

- **App auth**: tenant → app → credential. Credentials can be virtual keys (stored as SHA-256 hashes, with optional expiry and per-key model scope), OIDC/JWT tokens (HS256 or JWKS with RS/ES/EdDSA), or mTLS client certificates (SPIFFE IDs, DNS SANs, CN). Per-app policies use declarative limits plus CEL rules, and limits can apply per end user. An admin API creates and revokes keys at runtime. Provider keys never reach apps.
- **QoS**: priority classes (`interactive`, `standard`, `batch`, `background`) with weighted fair queuing between classes and deficit round-robin between apps inside a class. Token and request budgets per tenant and app, estimated up front and reconciled with real usage. Requests wait for capacity when their deadline allows instead of getting an instant 429.
- **Load balancing**: latency-, load- and quota-aware routing (EWMA time-to-first-token, in-flight requests, error rate, remaining provider quota from rate-limit headers), circuit breakers, tiered fallback, and failover that is only ever done before the first byte reaches the client.
- **Formats and providers**: OpenAI Chat Completions, Anthropic Messages and Gemini `generateContent`, streaming and non-streaming, in any combination. Upstreams can be OpenAI (and any compatible server), Anthropic, Google Gemini, Azure OpenAI, AWS Bedrock (SigV4 signing and the binary event stream are built in) and Google Vertex AI (Gemini and Anthropic models, OAuth from service-account keys, gcloud credentials or the metadata server, with cached tokens). Same-family traffic is passed through; cross-family traffic is translated through a canonical IR (tools, tool results, images, system prompts, stop reasons, usage and cached tokens). Embeddings, the Responses API, legacy completions and Anthropic token counting are passed through to same-family targets.

- **Cost control**: per-target prices, rolling daily and monthly dollar budgets per tenant and app, and a degradation ladder that moves a request to a cheaper or less busy alias instead of rejecting it.
- **Response cache**: exact-match cache per model alias, scoped to the tenant, the app or globally, for streamed and non-streamed responses. A hit is replayed byte for byte, costs no budget and takes about 0.1 ms. Opt-in **semantic cache** per alias: on an exact miss the prompt is embedded and the closest cached answer with cosine similarity above a threshold is served, from an in-process int8 vector index, optionally shared between instances through Redis.
- **Observability**: Prometheus metrics, JSON logs, and OpenTelemetry traces over OTLP/HTTP with GenAI semantic-convention attributes. W3C `traceparent` is continued from the client and passed to the upstream.
- **Cluster mode**: run any number of instances behind a load balancer. Token, request and dollar buckets are shared through Redis, and so are runtime keys and revocations. The request path never waits on Redis: a background sync reconciles every 100 ms by default. Budgets survive restarts, and if Redis goes away each instance keeps enforcing its local view.
- **MCP gateway**: one Streamable HTTP endpoint (`/mcp`) that combines the tools of every upstream MCP server an app may use, named `server__tool`. Access is set per app with server lists, tool allow and deny globs and a tool-call rate limit. The gateway injects upstream credentials, manages upstream sessions, and records metrics, audit logs and `execute_tool` traces. It adds about 0.17 ms per tool call.
- **Adaptive capacity**: AIMD concurrency limits per pool that back off on 429/529s and timeouts, and request hedging for the interactive class.

Design background: [concept doc](https://claude.ai/artifact/Prv5oqc5zgXmMvQnx76LDw).

## Quick start

```sh
cargo build --release
./target/release/kaproxy gen-key            # prints a key and its sha256
cp kaproxy.example.yaml kaproxy.yaml        # put the sha256 under an app's keys
export OPENAI_API_KEY=... ANTHROPIC_API_KEY=...
./target/release/kaproxy check -c kaproxy.yaml
./target/release/kaproxy serve -c kaproxy.yaml
```

Point any SDK at the gateway with your virtual key:

```sh
# OpenAI SDK shape. "chat-default" is a model alias from the config; it may be served by Anthropic.
curl localhost:8080/v1/chat/completions -H "Authorization: Bearer $KAPROXY_KEY" \
  -d '{"model":"chat-default","stream":true,"messages":[{"role":"user","content":"hi"}]}'

# Anthropic SDK shape, same alias, possibly served by OpenAI.
curl localhost:8080/v1/messages -H "x-api-key: $KAPROXY_KEY" -H "anthropic-version: 2023-06-01" \
  -d '{"model":"chat-default","max_tokens":256,"messages":[{"role":"user","content":"hi"}]}'
```

`kill -HUP <pid>` reloads the config atomically. In-flight requests finish on the config they started with; an invalid config is rejected and the old one stays live.

## Endpoints

| Path | Purpose |
|---|---|
| `POST /v1/chat/completions` | OpenAI Chat Completions (stream and non-stream) |
| `POST /v1/messages` | Anthropic Messages (stream and non-stream) |
| `POST /v1beta/models/{alias}:generateContent`, `:streamGenerateContent` | Gemini API shape. The key may be sent as `x-goog-api-key`, a bearer token or `?key=` |
| `POST /v1/embeddings`, `/v1/responses`, `/v1/completions` | OpenAI passthrough to OpenAI-family targets (OpenAI, Azure, compatible servers); usage is metered |
| `POST /v1/messages/count_tokens` | Anthropic passthrough to Anthropic targets |
| `GET /v1/models` | Aliases this key may use (Anthropic shape if `anthropic-version` is sent) |
| `GET /v1/realtime?model={alias}` | OpenAI Realtime over WebSocket, to OpenAI and Azure OpenAI targets. Key as bearer, `x-api-key`, or the browser subprotocol `openai-insecure-api-key.<key>` |
| `GET /ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent` | Gemini Live over WebSocket (also `v1alpha`), to Gemini targets. Key as `?key=`, `x-goog-api-key` or bearer; the alias is `setup.model` (`models/{alias}`) |
| `POST /mcp` | MCP (Streamable HTTP, JSON-RPC) over all MCP servers the app may use; tools are `server__tool` |
| `POST /mcp/{server}` | MCP for one server, with tool names unprefixed |
| `GET /metrics` | Prometheus metrics |
| `GET /healthz` | Liveness |
| `GET /admin/status` | Pools, targets (health, EWMA TTFT, quota), queues, tenant/app headroom |
| `GET/POST /admin/keys`, `DELETE /admin/keys/{id}` | List, create and revoke keys at runtime (config keys are revoked as `tenant/app/key_id`) |
| `POST /admin/reload` | Reload the config file (same as SIGHUP) |
| `DELETE /admin/cache` | Empty the response cache and this instance's semantic index |

Admin routes need one of `admin.keys` as a bearer token. Runtime keys and revocations persist to `admin.key_store` (hashes only) and survive reloads.

Request headers the gateway understands:

| Header | Effect |
|---|---|
| `x-kaproxy-class` | Lower the request's QoS class (it can never be raised above the app's class) |
| `x-kaproxy-deadline-ms` | Max time to wait for admission and scheduling (capped by the class's `max_queue_ms`) |
| `x-kaproxy-affinity` | Explicit key for the `affinity` strategy |
| `x-kaproxy-cache` | `refresh` skips the cache lookup but stores the new response; `bypass` neither reads nor writes. `Cache-Control: no-cache` and `no-store` mean the same. |
| `traceparent` | Continue the client's trace (when tracing is on) |
| `x-kaproxy-user` | End-user id for per-user limits and policies (otherwise the JWT `user_claim`, then the body's `user` / `metadata.user_id`) |

Response headers: `x-kaproxy-target` (provider/model that served it), `x-kaproxy-attempts`, `x-kaproxy-class`, `x-kaproxy-queue-ms`, `x-kaproxy-degraded` (`from -> to`) when the request was moved to another alias, and `x-kaproxy-cache` (`hit`, `semantic`, `miss` or `bypass`) on cached aliases. A semantic hit also carries `x-kaproxy-cache-similarity`.

## How a request flows

1. **Authenticate**: `Authorization: Bearer` or `x-api-key`. A JWT is verified against the issuers configured on apps. Anything else is a hashed key lookup (config keys, then runtime keys), with expiry and revocation checks. With no token, a verified client certificate is matched against `mtls` subjects. The result is a principal: tenant, app, key, class and end user.
2. **Authorize**: the app's `allow_models`, narrowed by the key's `allow_models`, then the app's `policy` (`max_tokens`, `max_request_bytes`, `allow_tools`, `deny_tools`, `stream`, and CEL `rules`). Violations return 403.
3. **Estimate**: about 4 bytes per input token, plus `max_tokens` (or `defaults.estimate_max_tokens`).
   **Cache**: if the alias has `cache` and the client did not opt out, the request is looked up by scope, alias, API shape and canonical body. A hit is answered right away, without admission or an upstream call.
   **Semantic cache**: on an exact miss, if the alias has `cache.semantic`, the last user message (or the whole conversation with `embed: messages`) is embedded through the `embedding_model` alias, and the nearest entry in the same partition is served if its similarity is at least `threshold`. The partition is everything else in the request: scope, alias, API shape, system prompt, earlier turns, tools, sampling parameters and `stream`. Prompts with images, tool calls or more than `max_input_bytes` of text skip this step. If the embedding call fails or exceeds `timeout_ms`, the request carries on as a miss. The embedding computed here is reused to index the response once it completes.
4. **Admit**: tenant and app token buckets, request buckets, dollar budgets and concurrency caps, checked and charged atomically. The dollar estimate uses the most expensive primary target in the pool. If a bucket is short, the request waits for refill when that fits in its deadline. If the dollar budget is short and the pool has `degrade_to`, the request moves to that alias. Otherwise it gets 429 with `retry-after`.
5. **Schedule**: if the model pool has `max_inflight` and is full, the request first tries `degrade_to` (when `degrade_on` includes `saturated`) if that pool has a free slot; otherwise it queues in its class. Classes are served by stride scheduling on estimated tokens (weights default to 8/4/1/0), apps within a class by deficit round-robin. Weight-0 classes run only when the others are idle. If the deadline passes first, the request gets 503 with `retry-after`.
6. **Route**: pick a target in the lowest healthy tier with the pool's strategy.
7. **Translate**: same family means passthrough (only `model` is rewritten); otherwise IR translation.
8. **Upstream with failover**: connect errors, timeouts, 401/403/404/408/409/429/5xx move to the next target. A 429's `retry-after` cools that target; three consecutive failures open its circuit breaker with exponential cool-down. Streaming responses are committed only after the first upstream chunk arrives within `ttft_ms`. After that, a broken or idle stream ends with a clean error event in the client's format. It is never spliced from another upstream.
   With `hedge_after_ms`, an interactive request whose first target has not answered in time is raced against a second target; the loser is cancelled. With `adaptive`, each 429/503/504/529 or timeout cuts the pool's `max_inflight` by 30% and each success raises it by 1/limit, between `min` and `max`.
9. **Settle**: actual usage (from the response, or from stream usage events) replaces the estimate in the buckets; metrics and a structured log line are emitted. For OpenAI passthrough streams the gateway asks upstream for usage and strips that extra chunk if the client did not ask for it.

### Load-balancing strategies

| `strategy` | Behaviour |
|---|---|
| `latency_score` (default) | Power of two choices on `ewma_ttft × (1 + in_flight) × (1 + 4·error_rate) × quota_penalty / weight`. Targets under 20% remaining provider quota are penalised before they start returning 429s. |
| `weighted_round_robin` | Smooth weighted round-robin |
| `least_inflight` | Fewest estimated in-flight tokens per unit of weight |
| `affinity` | Weighted rendezvous hashing on app + system prompt + first message (or `x-kaproxy-affinity`), so conversations keep hitting the same provider prompt cache |

## Configuration

See [`kaproxy.example.yaml`](kaproxy.example.yaml). The main pieces are:

- `providers`: `kind: openai | anthropic | gemini | azure_openai | bedrock`, `base_url`, `api_key` or `api_key_env`, extra `headers`, and `timeouts` (`connect_ms`, `ttft_ms`, `idle_ms`, `request_ms`). Use `kind: openai` for any Chat Completions compatible server (vLLM, SGLang, Ollama's `/v1`, Groq, Mistral and so on). Azure needs `base_url` (the resource endpoint) and takes `api_version`; a target's `model` is the deployment name. Bedrock takes `region` and reads credentials from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` (override the variable names with `aws_*_env`); targets use Bedrock model ids such as `anthropic.claude-sonnet-4-5-v1:0`. Gemini defaults to `generativelanguage.googleapis.com`. `kind: vertex` serves Gemini models and `kind: vertex_anthropic` serves Claude models on Vertex AI (targets use Vertex ids such as `claude-sonnet-4-5@20250929`); both take `project` (default: the key file's `project_id`, then `GOOGLE_CLOUD_PROJECT`), `location` (default `GOOGLE_CLOUD_LOCATION`, then `global`) and an optional `credentials_file`. Without one they use Application Default Credentials: `GOOGLE_APPLICATION_CREDENTIALS`, then gcloud's `application_default_credentials.json`, then the GCE/GKE/Cloud Run metadata server. Access tokens are cached and refreshed in the background 5 minutes before expiry, so requests never wait on the token endpoint once warm; if it is down the target fails over like any other upstream error. `kind: vertex` with `api_key` uses Vertex express mode instead.
- `models`: alias → `strategy`, optional `max_inflight` (enables QoS queuing for that pool), `max_attempts`, `degrade_to` + `degrade_on: [budget, saturated]`, `adaptive: { min, max }`, `hedge_after_ms`, `cache` (`ttl` such as `10m`, `scope: tenant | app | global`, `streams: true`, and optional `semantic: { embedding_model, threshold: 0.95, embed: last_user | messages, timeout_ms: 500, max_input_bytes: 16384 }`), and `targets` with `provider`, `model`, `weight`, `tier` and `price` (`input_per_mtok`, `output_per_mtok`, optional `cached_input_per_mtok`, in USD per million tokens).
- `tenants[]` and `tenants[].apps[]`: `limits` (`tokens_per_min`, `requests_per_min`, `max_concurrency`, `usd_per_day`, `usd_per_month`). Apps also have `class`, `allow_models`, `end_user_limits`, `policy`, `auth` (`{type: jwt, issuer, audience, jwks_url | hs256_secret_env, user_claim}` or `{type: mtls, subjects}`) and `keys` (`sha256`, or `key` / `key_env` for development; optional `expires_at` and `allow_models`).
- `admin`: `keys` and `key_store`.
- `cache`: `max_bytes` (default 256 MiB, LRU-evicted) and `max_entry_bytes` (default 4 MiB). `semantic.max_bytes` (default 64 MiB, oldest evicted first) bounds the vector index; vectors are stored as int8, so a 1536-dimension embedding takes about 1.6 KB. `semantic.redis` (`redis_url`, `redis_url_env`, `prefix`, `max_log_entries`; the URL and prefix default to the `cluster` block's) shares semantic entries between instances: each new entry's body is written to Redis with the entry's TTL and its vector is appended to a capped stream that every instance tails into its local index (new instances replay it on startup). Lookups never wait on Redis; a hit on another instance's entry fetches its body once. This is fixed at startup, and entries survive reloads.
- `mcp_servers`: name → `url` (Streamable HTTP endpoint), `token_env` (bearer token sent upstream), `headers`, `timeout_ms` and `tools_ttl_ms` (how long tool lists are cached). Apps opt in with `mcp: { servers: [github, docs] | ["*"], allow_tools: ["github__list_*"], deny_tools: ["*__delete_*"], calls_per_min: 60 }`.
- `cluster`: `redis_url` (or `redis_url_env`; `rediss://` for TLS), `prefix`, `sync_interval_ms` (default 100) and `idle_after_s` (default 120; limiters unused that long are not synced). Read at startup.
- `telemetry`: `otlp_endpoint` (an OTLP/HTTP collector such as `http://otel-collector:4318`; the standard `OTEL_EXPORTER_OTLP_*` variables also work), `service_name`, and `sample_ratio`. A sampled `traceparent` from the client is always kept. Spans carry `gen_ai.*` attributes plus tenant, app, class, target, queue time, cache result and outcome. Prompts and completions are never recorded.
- `tls`: `cert`, `key`, and optional `client_ca` to accept client certificates. Clients without a certificate can still use keys or JWTs.

CEL rules see `request` (`model`, `max_tokens`, `stream`, `tools`, `bytes`, `messages`, `user`) and `principal` (`tenant`, `app`, `key`, `class`, `end_user`, `via`). For example: `principal.class == 'batch' || request.max_tokens <= 4096`.
- `qos.classes`: `weight` and `max_queue_ms` per class.
- `realtime`: `max_session_secs` (default 3600), `idle_timeout_secs` (default 600, 0 = never), `estimate_tokens` (default 8192, reserved when a session opens) and `setup_timeout_ms` (default 10000, Gemini Live only). Prices take `audio_input_per_mtok` and `audio_output_per_mtok` for realtime audio tokens (default: the text prices).

## Cluster mode

```yaml
cluster:
  redis_url_env: KAPROXY_REDIS_URL
  sync_interval_ms: 100
```

Each instance admits requests against its local buckets, so Redis is never on the request path. Every sync interval, one pipelined round trip per instance sends the net charge of each active limiter to Redis. A Lua script there applies the charge to a shared token bucket, refilled by Redis server time, and returns the shared level, which the instance adopts. Charges made while the sync is in flight are kept. If a sync fails, the charges are queued for the next one.

Runtime keys and revocations made through the admin API are written to a Redis hash and set with a version counter. Every instance reloads its key store when the version changes. The first instance to connect seeds Redis from its local `admin.key_store` file.

Use a Redis that persists to disk (AOF or RDB) if monthly budgets must survive a Redis restart.

## MCP gateway

```yaml
mcp_servers:
  github: { url: "https://mcp.example.com/mcp", token_env: GITHUB_MCP_TOKEN }
  docs:   { url: "http://docs-mcp:8000/mcp" }
tenants:
  - id: acme
    apps:
      - id: agent
        keys: [{ key_env: AGENT_KEY }]
        mcp: { servers: ["*"], deny_tools: ["*__delete_*"], calls_per_min: 120 }
```

Point any MCP client at `https://gateway/mcp` with the app's key as a bearer token. The gateway handles `initialize`, `ping`, `tools/list` and `tools/call`. `tools/list` queries every allowed server concurrently and follows pagination. Results are cached for `tools_ttl_ms`, and a server that fails is skipped rather than failing the whole list. `tools/call` checks the deny globs, then the allow globs, then the rate limit, and forwards the call with the original tool name. A tool that is not allowed returns JSON-RPC error `-32001`, and a rate-limited call returns `-32002` with `retry_after_ms`. Calls the policy refuses never reach the upstream. Resources and prompts are not aggregated yet; their list methods return empty lists.

Towards clients the gateway is stateless: it issues no `Mcp-Session-Id`, so any instance can serve any request. Towards each upstream it keeps one session. It initializes that session lazily, sends `Mcp-Session-Id` and `MCP-Protocol-Version`, starts a new session on a 404, and reads both JSON and SSE responses. Each call produces an `execute_tool` span (`gen_ai.tool.name`, `mcp.server`), a `kaproxy_mcp_calls_total{tenant,app,server,tool,outcome}` count, and an audit log line that names the tool and records no arguments.

## Realtime voice

```sh
# OpenAI SDK / any Realtime client: point the WebSocket URL at the gateway.
wscat -c "ws://localhost:8080/v1/realtime?model=voice" -H "Authorization: Bearer $KAPROXY_KEY"
# Gemini Live: ws://localhost:8080/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent?key=$KAPROXY_KEY
```

A realtime session runs the same pipeline as an HTTP request, once, when it opens: authentication, allowed models and policy, admission (one request, `realtime.estimate_tokens` reserved against the token and dollar buckets, and a concurrency slot held for the whole session), QoS scheduling (with `max_inflight`, a session holds one pool slot until it ends, and new sessions queue by class), `degrade_to` on budget, and routing with failover over the upstream WebSocket handshake. For OpenAI Realtime, rejections are plain HTTP errors before the upgrade (401, 403, 404, 429 with `retry-after`, 503) and the 101 response carries `x-kaproxy-target`, `-class`, `-attempts` and `-queue-ms`. Gemini Live names the model in its first message, so after authentication the gateway upgrades, reads `setup`, and reports later failures as a close frame (1008 policy, 1013 try again later, 1011 upstream error) with the reason.

Frames are then relayed unchanged in both directions; only the Gemini `setup.model` is rewritten to the target model. Provider keys are injected upstream and the client's key never leaves the gateway. Pings are answered on each hop and not forwarded.

Usage is metered live from upstream events: `response.done` usage for OpenAI, and `usageMetadata` per turn (committed at `turnComplete`) for Gemini, including audio and cached tokens. Audio deltas are recognised from their first 256 bytes (OpenAI) or last 2 KB (Gemini) and never parsed, so metering costs almost nothing per frame. Once live usage passes the session's reservation it is charged to the buckets as it accrues, and when a dollar budget (`usd_per_day` / `usd_per_month`) runs out mid-session the gateway forwards the frame that used it up, sends an OpenAI `error` event with code `budget_exhausted`, and closes with 1008. A session ends with code 1008 after `max_session_secs` and with 1000 after `idle_timeout_secs` without messages. When it ends, the buckets settle to actual usage (the reservation is kept if a turn was cut off before upstream reported its usage), and one log line and the usual request, token (`kind` adds `audio_input` and `audio_output`) and cost metrics are recorded.

Not translated: an OpenAI Realtime client cannot be served by a Gemini target or the reverse.

## Metrics

`kaproxy_requests_total{tenant,app,model,class,outcome}`, `kaproxy_tokens_total{…,kind=input|output|cached_input}`, `kaproxy_request_duration_seconds`, `kaproxy_ttft_seconds{target}`, `kaproxy_queue_wait_seconds{class}`, `kaproxy_queue_timeouts_total{class}`, `kaproxy_admission_rejected_total{reason}`, `kaproxy_upstream_attempts_total{target,result}`, `kaproxy_cost_microusd_total{tenant,app,model,class}`, `kaproxy_degraded_total{model,reason}`, `kaproxy_hedged_total{model}`, `kaproxy_pool_limit{model}`, `kaproxy_cache_total{model,result=hit|miss|store|semantic_hit|semantic_miss|semantic_error}`, `kaproxy_semantic_embed_seconds{model}`, `kaproxy_semantic_redis_errors_total`, `kaproxy_cluster_sync_seconds`, `kaproxy_cluster_sync_errors_total`, `kaproxy_mcp_calls_total{tenant,app,server,tool,outcome}`, `kaproxy_mcp_call_duration_seconds{server}`, `kaproxy_realtime_sessions_total{protocol,outcome}`, `kaproxy_realtime_sessions_active{protocol}`, `kaproxy_realtime_session_seconds{protocol}`, `kaproxy_realtime_messages_total{protocol,direction}`.

## Defaults chosen for the concept doc's open questions

These were picked so the work could start. Each is easy to revisit.

| Question | Default in this build |
|---|---|
| Where does it run first? | Self-hosted single binary on a VM or laptop; the Dockerfile builds a distroless image that also runs on Kubernetes. No Helm chart yet. |
| Providers on day one? | OpenAI (and compatible servers), Anthropic, Gemini, Azure OpenAI, Bedrock (Anthropic models) and Vertex AI (Gemini and Anthropic models). The Responses API and embeddings are passthrough only. |
| Realtime voice in v1? | Built in phase 3: OpenAI Realtime and Gemini Live relayed over WebSocket, without translation between them. |
| Budgets for chargeback or external billing? | Internal chargeback: token and dollar budgets per tenant and app, with cost in metrics and logs. No invoicing. |
| hyper + tower or Pingora? | hyper + tower, through axum on the server side and reqwest (hyper, rustls, HTTP/2) for upstreams. |
| Logging policy for prompts? | Prompts and completions are never logged or stored. Logs carry only tenant, app, key id, model, target, class, outcome, token counts and duration. |

## Status against the roadmap

| Item | Status |
|---|---|
| Passthrough proxy, OpenAI + Anthropic, SSE streaming, virtual keys (phase 0) | Done |
| Overhead under 1 ms P99 (phase 0 gate) | Met in-process: about 0.2 ms P50 and 0.3 ms P99 added (`cargo test --release --test overhead -- --ignored --nocapture`) |
| IR + format adapters (phase 1) | Done for OpenAI Chat Completions ↔ Anthropic Messages |
| Pools, latency-aware LB, safe failover (phase 1) | Done |
| Token buckets (phase 1) | Done: hierarchical tenant → app, tokens + requests + concurrency |
| Prometheus, OpenTelemetry traces (phase 1) | Done |
| Exact-match response cache | Done. |
| Semantic (embedding-similarity) cache | Done: per-alias opt-in, in-process int8 index with exact scan, optional Redis sharing. Embedding calls are not charged to app budgets. |
| QoS classes, fair queues, deadlines (phase 2) | Done |
| Dollar budgets, degradation ladder, adaptive (AIMD) limits, hedging (phase 2) | Done |
| JWT/OIDC, mTLS (incl. SPIFFE IDs), CEL policies, key expiry and scopes, end-user limits, admin API (phase 2/3) | Done |
| Gemini, Azure OpenAI, Bedrock, Vertex AI providers; Gemini client API; embeddings/Responses/count_tokens passthrough (phase 3) | Done. Vertex supports chat only (no embeddings or count_tokens passthrough) and no workload identity federation (`external_account`) credentials yet. |
| Redis-backed cluster: shared buckets, budgets and runtime keys (phase 3) | Done. Concurrency caps, circuit breakers and the response cache stay per instance. |
| MCP gateway: tool aggregation, per-tool auth, rate limits (phase 3) | Done. Resource and prompt aggregation and server-initiated streams (`GET /mcp`) are not built yet. |
| Realtime voice: OpenAI Realtime and Gemini Live over WebSocket, session QoS, live usage and budget enforcement (phase 3) | Done. WebRTC and SIP are not proxied, and the two realtime protocols are not translated into each other. |
| A2A (phase 3) | Not built |

Known limitations:

- Passthrough parses and re-serialises the JSON body to rewrite `model`. A lazy byte-level rewrite would save some microseconds.
- Token estimation is a byte heuristic. There is no tokenizer yet.
- Without cluster mode, a config reload or restart resets buckets (dollar budgets included) and balancer stats. In cluster mode buckets live in Redis and survive both.
- Cluster-wide limits can be overshot by up to one sync interval of traffic from the other instances.
- Fields with no equivalent on the other side (for example `response_format`, `top_k`, Anthropic server tools, and reasoning without a signature) are dropped when translating between families and logged at debug level.

## Development

```sh
cargo test                 # unit tests + end-to-end tests against mock OpenAI/Anthropic/Gemini/Azure/Bedrock/Vertex upstreams
cargo clippy --all-targets
cargo test --release --test overhead -- --ignored --nocapture
```

Layout: `src/ir.rs` (canonical IR), `src/adapters/` (per-family codecs), `src/sse.rs`, `src/auth.rs`, `src/ratelimit.rs`, `src/qos.rs` (scheduler), `src/lb.rs` (targets, stats, strategies), `src/server.rs` (pipeline), `src/runtime.rs`, `src/config.rs`.

License: Apache-2.0.
