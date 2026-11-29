# KAproxy Console

The admin console for KAproxy, written once in TSX on [Native Shell](https://nsh.dev) and shipped as:

- a **web app**, served by the gateway itself at `/ui/` (or any static host), and
- **native desktop apps** for macOS (AppKit), Linux (GTK 4) and Windows (Win32), with the system's own controls.

It talks to the gateway's admin API (`/admin/*`) with an admin key and polls it every two seconds.

| Page | Shows | Actions |
|---|---|---|
| Overview | Requests, errors, tokens and spend per second with sparklines, cache hit ratio, rejections, pools and the busiest apps | |
| Models | Each pool's capacity, queues per QoS class, and every target's health, TTFT, error rate, in-flight requests, price and provider quota | |
| Tenants & apps | Limits and live headroom (tokens, requests, dollars) per tenant and app; an app's credentials, policy, CEL rules, MCP and A2A access | |
| Keys | Runtime keys and config keys | Create a key (shown once, copy), revoke |
| MCP & A2A | Upstream MCP servers and A2A agents, and which apps may use them | |
| Cache | Exact and semantic cache size and hit ratio, cached aliases | Clear the cache |
| Config | Gateway, admin, providers, QoS classes, the redacted running config as JSON | Reload the config file |

Shortcuts: `Cmd/Ctrl+1` … `7` switch pages.

## Run it

Install the `nsh` command ([installation](https://nsh.dev/docs/installation.md)), 0.7 or later, then from this directory:

```sh
nsh check                        # type check
nsh test                         # headless tests against a stubbed gateway
nsh run                          # this machine's desktop app
nsh run --target web             # in the browser, with hot reload
```

## Ship it

```sh
nsh package --target web --out site   # a static site in "site/KAproxy Console"
nsh package --target macos       # .app (on a Mac)
nsh package --target linux       # .tar.gz (on Linux, GTK 4.14+)
nsh package --target windows     # .zip (on Windows)
```

To serve the web build from the gateway, point `admin.ui_dir` at the site and open `http://<gateway>/ui/`:

```yaml
admin:
  keys: [{ id: root, sha256: "..." }]
  ui_dir: "./console/site/KAproxy Console"
```

Served that way, leave the address empty on the connect screen: the console calls its own origin. A console hosted
elsewhere needs its origin in `admin.cors_origins`. The desktop apps call the gateway directly and need neither.

Gateways and their admin keys are kept on the device (`Storage`: the app's data directory on desktops, the browser's
`localStorage` on the web). Use a dedicated admin key per operator so one can be revoked alone.
