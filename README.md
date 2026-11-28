# KAproxy

A QoS-first AI API gateway in Rust. One static binary that sits between your apps and LLM providers and decides **who gets capacity, when, and from which upstream**.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/img/architecture-dark.svg">
    <img src="docs/img/architecture-light.svg" width="100%" alt="KAproxy architecture: apps and agents call the gateway with OpenAI, Anthropic, Gemini, MCP, A2A or realtime protocols. The gateway authenticates, authorizes, checks the cache, admits against budgets, schedules by QoS class, routes, translates and calls an upstream with failover. Redis, Prometheus and an OpenTelemetry collector sit beside it.">
  </picture>
</p>

Dashed boxes are features that are in open pull requests and not on `main` yet: realtime voice ([#7](https://github.com/Rhein-Industries/KAproxy/pull/7)), the semantic cache ([#8](https://github.com/Rhein-Industries/KAproxy/pull/8)), Vertex AI ([#9](https://github.com/Rhein-Industries/KAproxy/pull/9)) and the A2A gateway ([#10](https://github.com/Rhein-Industries/KAproxy/pull/10)).

More pictures: [request lifecycle](#how-a-request-flows) · [QoS scheduling](#qos-scheduling) · [failover](#failover) · [formats](#formats-and-translation) · [auth and tenancy](#auth-and-tenancy) · [deployment](#cluster-mode) · [MCP gateway](#mcp-gateway)

- **App auth**: tenant → app → credential. Credentials can be virtual keys (stored as SHA-256 hashes, with optional expiry and per-key model scope), OIDC/JWT tokens (HS256 or JWKS with RS/ES/EdDSA), or mTLS client certificates (SPIFFE IDs, DNS SANs, CN). Per-app policies use declarative limits plus CEL rules, and limits can apply per end user. An admin API creates and revokes keys at runtime. Provider keys never reach apps.
- **QoS**: priority classes (`interactive`, `standard`, `batch`, `background`) with weighted fair queuing between classes and deficit round-robin between apps inside a class. Token and request budgets per tenant and app, estimated up front and reconciled with real usage. Requests wait for capacity when their deadline allows instead of getting an instant 429.
- **Load balancing**: latency-, load- and quota-aware routing (EWMA time-to-first-token, in-flight requests, error rate, remaining provider quota from rate-limit headers), circuit breakers, tiered fallback, and failover that is only ever done before the first byte reaches the client.
- **Formats and providers**: OpenAI Chat Completions, Anthropic Messages and Gemini `generateContent`, streaming and non-streaming, in any combination. Upstreams can be OpenAI (and any compatible server), Anthropic, Google Gemini, Azure OpenAI and AWS Bedrock (SigV4 signing and the binary event stream are built in). Same-family traffic is passed through; cross-family traffic is translated through a canonical IR (tools, tool results, images, system prompts, stop reasons, usage and cached tokens). Embeddings, the Responses API, legacy completions and Anthropic token counting are passed through to same-family targets.

- **Cost control**: per-target prices, rolling daily and monthly dollar budgets per tenant and app, and a degradation ladder that moves a request to a cheaper or less busy alias instead of rejecting it.
- **Response cache**: exact-match cache per model alias, scoped to the tenant, the app or globally, for streamed and non-streamed responses. A hit is replayed byte for byte, costs no budget and takes about 0.1 ms.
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
| `POST /mcp` | MCP (Streamable HTTP, JSON-RPC) over all MCP servers the app may use; tools are `server__tool` |
| `POST /mcp/{server}` | MCP for one server, with tool names unprefixed |
| `GET /metrics` | Prometheus metrics |
| `GET /healthz` | Liveness |
| `GET /admin/status` | Pools, targets (health, EWMA TTFT, quota), queues, tenant/app headroom |
| `GET/POST /admin/keys`, `DELETE /admin/keys/{id}` | List, create and revoke keys at runtime (config keys are revoked as `tenant/app/key_id`) |
| `POST /admin/reload` | Reload the config file (same as SIGHUP) |
| `DELETE /admin/cache` | Empty the response cache |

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

Response headers: `x-kaproxy-target` (provider/model that served it), `x-kaproxy-attempts`, `x-kaproxy-class`, `x-kaproxy-queue-ms`, `x-kaproxy-degraded` (`from -> to`) when the request was moved to another alias, and `x-kaproxy-cache` (`hit`, `miss` or `bypass`) on cached aliases.

## How a request flows

```mermaid
flowchart TD
    REQ(["Request"]) --> AUTH["1 · Authenticate<br/>virtual key, JWT or mTLS"]
    AUTH -- "no valid credential" --> R401["401"]:::err
    AUTH -- "principal" --> AUTHZ["2 · Authorize<br/>allow_models, policy, CEL rules"]
    AUTHZ -- "violation" --> R403["403"]:::err
    AUTHZ -- "allowed" --> CACHE["3 · Estimate, then<br/>look in the cache"]
    CACHE -- "hit" --> HIT(["Replay the stored response<br/>no budget, no upstream call"]):::ok
    CACHE -- "miss or cache off" --> ADMIT["4 · Admit<br/>token, request, dollar and concurrency limits<br/>waits for refill while the deadline allows<br/>moves to degrade_to when dollars run short"]
    ADMIT -- "still no room" --> R429["429 + retry-after"]:::err
    ADMIT -- "charged" --> SCHED["5 · Schedule<br/>is a pool slot free?"]
    SCHED -- "full" --> QUEUE["Try degrade_to,<br/>else queue by QoS class"]
    QUEUE -- "deadline passed" --> R503["503 + retry-after"]:::err
    QUEUE -- "slot granted" --> ROUTE
    SCHED -- "yes" --> ROUTE["6 · Route<br/>pick a target in the<br/>lowest healthy tier"]
    ROUTE --> XLATE["7 · Translate<br/>passthrough or IR"]
    XLATE --> UP["8 · Call upstream"]
    UP -- "retryable error<br/>before the first byte" --> ROUTE
    UP -- "attempts used up" --> R502["502"]:::err
    UP -- "first byte arrived" --> RESP(["Response goes to the client"]):::ok
    RESP --> SETTLE["9 · Settle<br/>real usage replaces the estimate"]

    classDef err fill:#cf222e,stroke:#a40e26,color:#ffffff
    classDef ok fill:#1a7f37,stroke:#116329,color:#ffffff
```

1. **Authenticate**: `Authorization: Bearer` or `x-api-key`. A JWT is verified against the issuers configured on apps. Anything else is a hashed key lookup (config keys, then runtime keys), with expiry and revocation checks. With no token, a verified client certificate is matched against `mtls` subjects. The result is a principal: tenant, app, key, class and end user.
2. **Authorize**: the app's `allow_models`, narrowed by the key's `allow_models`, then the app's `policy` (`max_tokens`, `max_request_bytes`, `allow_tools`, `deny_tools`, `stream`, and CEL `rules`). Violations return 403.
3. **Estimate**: about 4 bytes per input token, plus `max_tokens` (or `defaults.estimate_max_tokens`).
   **Cache**: if the alias has `cache` and the client did not opt out, the request is looked up by scope, alias, API shape and canonical body. A hit is answered right away, without admission or an upstream call.
4. **Admit**: tenant and app token buckets, request buckets, dollar budgets and concurrency caps, checked and charged atomically. The dollar estimate uses the most expensive primary target in the pool. If a bucket is short, the request waits for refill when that fits in its deadline. If the dollar budget is short and the pool has `degrade_to`, the request moves to that alias. Otherwise it gets 429 with `retry-after`.
5. **Schedule**: if the model pool has `max_inflight` and is full, the request first tries `degrade_to` (when `degrade_on` includes `saturated`) if that pool has a free slot; otherwise it queues in its class. Classes are served by stride scheduling on estimated tokens (weights default to 8/4/1/0), apps within a class by deficit round-robin. Weight-0 classes run only when the others are idle. If the deadline passes first, the request gets 503 with `retry-after`.
6. **Route**: pick a target in the lowest healthy tier with the pool's strategy.
7. **Translate**: same family means passthrough (only `model` is rewritten); otherwise IR translation.
8. **Upstream with failover**: connect errors, timeouts, 401/403/404/408/409/429/5xx move to the next target. A 429's `retry-after` cools that target; three consecutive failures open its circuit breaker with exponential cool-down. Streaming responses are committed only after the first upstream chunk arrives within `ttft_ms`. After that, a broken or idle stream ends with a clean error event in the client's format. It is never spliced from another upstream.
   With `hedge_after_ms`, an interactive request whose first target has not answered in time is raced against a second target; the loser is cancelled. With `adaptive`, each 429/503/504/529 or timeout cuts the pool's `max_inflight` by 30% and each success raises it by 1/limit, between `min` and `max`.
9. **Settle**: actual usage (from the response, or from stream usage events) replaces the estimate in the buckets; metrics and a structured log line are emitted. For OpenAI passthrough streams the gateway asks upstream for usage and strips that extra chunk if the client did not ask for it.

### QoS scheduling

A pool with `max_inflight` hands out slots. When all slots are taken, requests wait in their class, and the scheduler decides who gets the next free slot.

```mermaid
flowchart LR
    subgraph Q["Waiting requests, one queue per class"]
        direction TB
        I["<b>interactive</b> · weight 8<br/>app A, app B, app C"]
        S["<b>standard</b> · weight 4<br/>app D, app E"]
        B["<b>batch</b> · weight 1<br/>app F"]
        G["<b>background</b> · weight 0<br/>only when the others are idle"]
    end
    I & S & B & G --> SCH{{"Stride scheduler<br/>shares slots by weight,<br/>counted in estimated tokens"}}
    SCH --> SLOTS["Pool slots<br/>max_inflight,<br/>tuned by AIMD"]
    SLOTS --> T["Targets"]
```

Inside a class, apps take turns by deficit round-robin, so one busy app cannot starve the others. A request that is still queued when its deadline passes gets a 503 with `retry-after`.

The ladder below shows what happens to a request as capacity or budget runs short. Each step is tried before the next.

```mermaid
flowchart LR
    A["Serve now<br/>on the requested alias"] --> B["Wait<br/>for bucket refill or a pool slot,<br/>up to the deadline"]
    B --> C["Degrade<br/>to the cheaper or less busy<br/>degrade_to alias"]
    C --> D["Reject<br/>429 or 503 with retry-after"]:::err
    classDef err fill:#cf222e,stroke:#a40e26,color:#ffffff
```

### Load-balancing strategies

| `strategy` | Behaviour |
|---|---|
| `latency_score` (default) | Power of two choices on `ewma_ttft × (1 + in_flight) × (1 + 4·error_rate) × quota_penalty / weight`. Targets under 20% remaining provider quota are penalised before they start returning 429s. |
| `weighted_round_robin` | Smooth weighted round-robin |
| `least_inflight` | Fewest estimated in-flight tokens per unit of weight |
| `affinity` | Weighted rendezvous hashing on app + system prompt + first message (or `x-kaproxy-affinity`), so conversations keep hitting the same provider prompt cache |

### Failover

Failover only happens before the first byte reaches the client. After that the stream is committed to one upstream.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant K as KAproxy
    participant A as Target A
    participant B as Target B
    C->>K: POST /v1/chat/completions (stream)
    Note over K: Pick A with the pool's strategy
    K->>A: request
    A--xK: 429, retry-after 20
    Note over K,A: A cools down for 20 s.<br/>Three failures in a row open its circuit breaker.
    K->>B: same request, translated for B if needed
    B-->>K: first chunk, within ttft_ms
    Note over K: Committed, no more failover
    K-->>C: 200, x-kaproxy-target: B, x-kaproxy-attempts: 2
    B-->>K: more chunks, then usage
    K-->>C: more chunks, in the client's format
    Note over K: Settle real usage into the budgets
```

With `hedge_after_ms`, an interactive request does not wait for A to fail: if A is slow, B is started in parallel and the first to answer wins.

### Formats and translation

Clients keep the SDK they already use. A request that lands on a provider of the same family is passed through; any other combination goes through the canonical IR.

```mermaid
flowchart LR
    subgraph CL["Client API shape"]
        direction TB
        CO["OpenAI<br/>Chat Completions"]
        CA["Anthropic<br/>Messages"]
        CG["Gemini<br/>generateContent"]
    end
    subgraph UP["Upstream family"]
        direction TB
        PO["OpenAI, Azure OpenAI,<br/>compatible servers"]
        PA["Anthropic,<br/>AWS Bedrock"]
        PG["Google Gemini"]
    end
    CO == "passthrough" ==> PO
    CA == "passthrough" ==> PA
    CG == "passthrough" ==> PG
    CO & CA & CG -. "other family" .-> IR(("Canonical<br/>IR"))
    IR -.-> PO & PA & PG
```

## Auth and tenancy

Every credential belongs to an app, and every app belongs to a tenant. Limits and budgets apply at each level, so a request must fit inside its end user's, its app's and its tenant's allowance. The example below is the shape of [`kaproxy.example.yaml`](kaproxy.example.yaml).

```mermaid
flowchart TD
    T["<b>Tenant</b> acme<br/>2M tokens/min · $5,000/month"]
    T --> A1["<b>App</b> support-bot<br/>interactive · $100/day<br/>policy: max_tokens, deny_tools, CEL"]
    T --> A2["<b>App</b> web-frontend<br/>interactive<br/>per end user: 20k tokens/min"]
    T --> A3["<b>App</b> batch-workers<br/>batch"]
    A1 --> K1(["Virtual key<br/>stored as SHA-256"])
    A2 --> K2(["JWT from your IdP<br/>end user from a claim"])
    A3 --> K3(["mTLS client certificate<br/>SPIFFE ID"])
```

A request carries one credential. Whichever kind it is, the result is the same principal, and everything after that point works on the principal alone.

```mermaid
flowchart LR
    K["Virtual key<br/>Bearer or x-api-key"] --> KC["Hash and look up<br/>config keys, then runtime keys<br/>check expiry and revocation"]
    J["JWT<br/>HS256, or RS/ES/EdDSA via JWKS"] --> JC["Verify signature,<br/>issuer and audience"]
    M["Client certificate<br/>when no token is sent"] --> MC["Match SPIFFE ID, DNS SAN or CN<br/>against the app's subjects"]
    KC & JC & MC --> P(["<b>Principal</b><br/>tenant · app · key · class · end user"])
    P --> Z["Authorize<br/>app allow_models, narrowed by the key<br/>then policy limits and CEL rules"]
    Z --> L["Admit<br/>tenant, app and end-user limits"]
    KC & JC & MC -. "fails" .-> E["401"]:::err
    Z -. "violation" .-> F["403"]:::err
    classDef err fill:#cf222e,stroke:#a40e26,color:#ffffff
```

Provider keys stay inside the gateway. Apps only ever hold their own credential.

## Configuration

See [`kaproxy.example.yaml`](kaproxy.example.yaml). The main pieces are:

- `providers`: `kind: openai | anthropic | gemini | azure_openai | bedrock`, `base_url`, `api_key` or `api_key_env`, extra `headers`, and `timeouts` (`connect_ms`, `ttft_ms`, `idle_ms`, `request_ms`). Use `kind: openai` for any Chat Completions compatible server (vLLM, SGLang, Ollama's `/v1`, Groq, Mistral and so on). Azure needs `base_url` (the resource endpoint) and takes `api_version`; a target's `model` is the deployment name. Bedrock takes `region` and reads credentials from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` (override the variable names with `aws_*_env`); targets use Bedrock model ids such as `anthropic.claude-sonnet-4-5-v1:0`. Gemini defaults to `generativelanguage.googleapis.com`.
- `models`: alias → `strategy`, optional `max_inflight` (enables QoS queuing for that pool), `max_attempts`, `degrade_to` + `degrade_on: [budget, saturated]`, `adaptive: { min, max }`, `hedge_after_ms`, `cache` (`ttl` such as `10m`, `scope: tenant | app | global`, `streams: true`), and `targets` with `provider`, `model`, `weight`, `tier` and `price` (`input_per_mtok`, `output_per_mtok`, optional `cached_input_per_mtok`, in USD per million tokens).
- `tenants[]` and `tenants[].apps[]`: `limits` (`tokens_per_min`, `requests_per_min`, `max_concurrency`, `usd_per_day`, `usd_per_month`). Apps also have `class`, `allow_models`, `end_user_limits`, `policy`, `auth` (`{type: jwt, issuer, audience, jwks_url | hs256_secret_env, user_claim}` or `{type: mtls, subjects}`) and `keys` (`sha256`, or `key` / `key_env` for development; optional `expires_at` and `allow_models`).
- `admin`: `keys` and `key_store`.
- `cache`: `max_bytes` (default 256 MiB, LRU-evicted) and `max_entry_bytes` (default 4 MiB). This is fixed at startup, and entries survive reloads.
- `mcp_servers`: name → `url` (Streamable HTTP endpoint), `token_env` (bearer token sent upstream), `headers`, `timeout_ms` and `tools_ttl_ms` (how long tool lists are cached). Apps opt in with `mcp: { servers: [github, docs] | ["*"], allow_tools: ["github__list_*"], deny_tools: ["*__delete_*"], calls_per_min: 60 }`.
- `cluster`: `redis_url` (or `redis_url_env`; `rediss://` for TLS), `prefix`, `sync_interval_ms` (default 100) and `idle_after_s` (default 120; limiters unused that long are not synced). Read at startup.
- `telemetry`: `otlp_endpoint` (an OTLP/HTTP collector such as `http://otel-collector:4318`; the standard `OTEL_EXPORTER_OTLP_*` variables also work), `service_name`, and `sample_ratio`. A sampled `traceparent` from the client is always kept. Spans carry `gen_ai.*` attributes plus tenant, app, class, target, queue time, cache result and outcome. Prompts and completions are never recorded.
- `tls`: `cert`, `key`, and optional `client_ca` to accept client certificates. Clients without a certificate can still use keys or JWTs.

CEL rules see `request` (`model`, `max_tokens`, `stream`, `tools`, `bytes`, `messages`, `user`) and `principal` (`tenant`, `app`, `key`, `class`, `end_user`, `via`). For example: `principal.class == 'batch' || request.max_tokens <= 4096`.
- `qos.classes`: `weight` and `max_queue_ms` per class.

## Cluster mode

```yaml
cluster:
  redis_url_env: KAPROXY_REDIS_URL
  sync_interval_ms: 100
```

```mermaid
flowchart TB
    APPS["Apps and agents"] --> LB["Load balancer"]
    LB --> GW
    subgraph GW["KAproxy instances, same config, any number"]
        direction LR
        K1["kaproxy 1<br/>local buckets"]
        K2["kaproxy 2<br/>local buckets"]
        K3["kaproxy N<br/>local buckets"]
    end
    GW --> UP["LLM providers<br/>and MCP servers"]
    GW <-. "background sync every 100 ms<br/>never on the request path" .-> R[("Redis<br/>shared buckets, budgets,<br/>runtime keys, revocations")]
    GW -. "OTLP traces" .-> OT["OTel collector"]
    PR["Prometheus"] -. "scrapes /metrics" .-> GW
```

A single instance needs none of this: one binary and one YAML file, with Redis left out.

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

```mermaid
sequenceDiagram
    participant C as MCP client
    participant K as KAproxy /mcp
    participant G as github server
    participant D as docs server
    C->>K: tools/list, with the app's key
    par every allowed server
        K->>G: tools/list
    and
        K->>D: tools/list
    end
    K-->>C: github__… and docs__… tools, filtered by the app's globs
    C->>K: tools/call github__list_issues
    Note over K: deny globs, then allow globs, then rate limit
    K->>G: tools/call list_issues, with the upstream token
    G-->>K: result
    K-->>C: result
    C->>K: tools/call github__delete_repo
    K-->>C: error -32001, the call never reaches the upstream
```

Point any MCP client at `https://gateway/mcp` with the app's key as a bearer token. The gateway handles `initialize`, `ping`, `tools/list` and `tools/call`. `tools/list` queries every allowed server concurrently and follows pagination. Results are cached for `tools_ttl_ms`, and a server that fails is skipped rather than failing the whole list. `tools/call` checks the deny globs, then the allow globs, then the rate limit, and forwards the call with the original tool name. A tool that is not allowed returns JSON-RPC error `-32001`, and a rate-limited call returns `-32002` with `retry_after_ms`. Calls the policy refuses never reach the upstream. Resources and prompts are not aggregated yet; their list methods return empty lists.

Towards clients the gateway is stateless: it issues no `Mcp-Session-Id`, so any instance can serve any request. Towards each upstream it keeps one session. It initializes that session lazily, sends `Mcp-Session-Id` and `MCP-Protocol-Version`, starts a new session on a 404, and reads both JSON and SSE responses. Each call produces an `execute_tool` span (`gen_ai.tool.name`, `mcp.server`), a `kaproxy_mcp_calls_total{tenant,app,server,tool,outcome}` count, and an audit log line that names the tool and records no arguments.

## Metrics

`kaproxy_requests_total{tenant,app,model,class,outcome}`, `kaproxy_tokens_total{…,kind=input|output|cached_input}`, `kaproxy_request_duration_seconds`, `kaproxy_ttft_seconds{target}`, `kaproxy_queue_wait_seconds{class}`, `kaproxy_queue_timeouts_total{class}`, `kaproxy_admission_rejected_total{reason}`, `kaproxy_upstream_attempts_total{target,result}`, `kaproxy_cost_microusd_total{tenant,app,model,class}`, `kaproxy_degraded_total{model,reason}`, `kaproxy_hedged_total{model}`, `kaproxy_pool_limit{model}`, `kaproxy_cache_total{model,result=hit|miss|store}`, `kaproxy_cluster_sync_seconds`, `kaproxy_cluster_sync_errors_total`, `kaproxy_mcp_calls_total{tenant,app,server,tool,outcome}`, `kaproxy_mcp_call_duration_seconds{server}`.

## Defaults chosen for the concept doc's open questions

These were picked so the work could start. Each is easy to revisit.

| Question | Default in this build |
|---|---|
| Where does it run first? | Self-hosted single binary on a VM or laptop; the Dockerfile builds a distroless image that also runs on Kubernetes. No Helm chart yet. |
| Providers on day one? | OpenAI (and compatible servers), Anthropic, Gemini, Azure OpenAI and Bedrock (Anthropic models). The Responses API and embeddings are passthrough only. Vertex comes later. |
| Realtime voice in v1? | No, deferred to phase 3 as the roadmap suggests. |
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
| Exact-match response cache | Done. A semantic (embedding-similarity) cache is not built yet. |
| QoS classes, fair queues, deadlines (phase 2) | Done |
| Dollar budgets, degradation ladder, adaptive (AIMD) limits, hedging (phase 2) | Done |
| JWT/OIDC, mTLS (incl. SPIFFE IDs), CEL policies, key expiry and scopes, end-user limits, admin API (phase 2/3) | Done |
| Gemini, Azure OpenAI, Bedrock providers; Gemini client API; embeddings/Responses/count_tokens passthrough (phase 3) | Done. Vertex AI (OAuth service accounts) is not built yet. |
| Redis-backed cluster: shared buckets, budgets and runtime keys (phase 3) | Done. Concurrency caps, circuit breakers and the response cache stay per instance. |
| MCP gateway: tool aggregation, per-tool auth, rate limits (phase 3) | Done. Resource and prompt aggregation and server-initiated streams (`GET /mcp`) are not built yet. |
| A2A, realtime voice (phase 3) | Not built |

Known limitations:

- Passthrough parses and re-serialises the JSON body to rewrite `model`. A lazy byte-level rewrite would save some microseconds.
- Token estimation is a byte heuristic. There is no tokenizer yet.
- Without cluster mode, a config reload or restart resets buckets (dollar budgets included) and balancer stats. In cluster mode buckets live in Redis and survive both.
- Cluster-wide limits can be overshot by up to one sync interval of traffic from the other instances.
- Fields with no equivalent on the other side (for example `response_format`, `top_k`, Anthropic server tools, and reasoning without a signature) are dropped when translating between families and logged at debug level.

## Development

```sh
cargo test                 # unit tests + end-to-end tests against mock OpenAI/Anthropic/Gemini/Azure/Bedrock upstreams
cargo clippy --all-targets
cargo test --release --test overhead -- --ignored --nocapture
```

Layout: `src/ir.rs` (canonical IR), `src/adapters/` (per-family codecs), `src/sse.rs`, `src/auth.rs`, `src/ratelimit.rs`, `src/qos.rs` (scheduler), `src/lb.rs` (targets, stats, strategies), `src/server.rs` (pipeline), `src/runtime.rs`, `src/config.rs`.

License: Apache-2.0.
