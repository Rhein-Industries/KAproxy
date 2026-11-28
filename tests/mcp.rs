//! MCP gateway end to end against mock MCP servers (JSON + sessions, and SSE without sessions).

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use common::*;
use parking_lot::Mutex;
use serde_json::{Value, json};

#[derive(Clone, Default)]
struct Mcp {
    sse: bool,
    inits: Arc<AtomicU32>,
    /// Session id currently valid (JSON server only).
    session: Arc<Mutex<Option<String>>>,
    calls: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
}

async fn mcp_server(State(m): State<Mcp>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    let v: Value = serde_json::from_slice(&body).unwrap();
    let method = v["method"].as_str().unwrap_or("").to_string();
    if !m.sse
        && headers.get("authorization").and_then(|h| h.to_str().ok()) != Some("Bearer ghtoken")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut new_session = None;
    if method == "initialize" {
        let n = m.inits.fetch_add(1, Ordering::SeqCst) + 1;
        if !m.sse {
            let s = format!("sess-{n}");
            *m.session.lock() = Some(s.clone());
            new_session = Some(s);
        }
    } else if !m.sse {
        let sent = headers
            .get("mcp-session-id")
            .and_then(|h| h.to_str().ok())
            .map(str::to_string);
        if sent != *m.session.lock() {
            return StatusCode::NOT_FOUND.into_response();
        }
    }
    if v.get("id").is_none() {
        return StatusCode::ACCEPTED.into_response();
    }
    m.calls.lock().push((headers.clone(), v.clone()));
    let p = &v["params"];
    let result = match method.as_str() {
        "initialize" if m.sse => {
            json!({"protocolVersion": "2025-03-26", "capabilities": {"tools": {}}, "serverInfo": {"name": "mock"}})
        }
        "initialize" => {
            json!({"protocolVersion": "2025-03-26", "capabilities": {"tools": {}, "prompts": {}, "resources": {}}, "serverInfo": {"name": "mock"}})
        }
        "prompts/list" => match p["cursor"].as_str() {
            None => {
                json!({"prompts": [{"name": "review", "arguments": [{"name": "who"}]}], "nextCursor": "p2"})
            }
            Some(_) => json!({"prompts": [{"name": "secret_prompt"}]}),
        },
        "prompts/get" => json!({"messages": [
            {"role": "user", "content": {"type": "text", "text": format!("{}:{}", p["name"].as_str().unwrap(), p["arguments"])}},
            {"role": "user", "content": {"type": "resource", "resource": {"uri": "repo://x/README.md", "text": "hi"}}},
        ]}),
        "resources/list" => match p["cursor"].as_str() {
            None => {
                json!({"resources": [{"uri": "repo://x/README.md", "name": "readme"}], "nextCursor": "r2"})
            }
            Some(_) => json!({"resources": [{"uri": "secret://token", "name": "token"}]}),
        },
        "resources/templates/list" => json!({"resourceTemplates": [
            {"uriTemplate": "repo://{owner}/{name}/README.md", "name": "readme"},
            {"uriTemplate": "secret://{id}", "name": "secret"},
        ]}),
        "resources/read" if p["uri"] == "repo://big" => {
            json!({"contents": [{"uri": "repo://big", "text": "x".repeat(10_000)}]})
        }
        "resources/read" => {
            json!({"contents": [{"uri": p["uri"], "text": format!("read:{}", p["uri"].as_str().unwrap())}]})
        }
        "tools/list" if m.sse => {
            json!({"tools": [{"name": "search", "inputSchema": {"type": "object"}}]})
        }
        "tools/list" => match p["cursor"].as_str() {
            None => {
                json!({"tools": [{"name": "list_issues", "description": "List", "inputSchema": {"type": "object"}}], "nextCursor": "p2"})
            }
            Some(_) => {
                json!({"tools": [{"name": "delete_repo", "inputSchema": {"type": "object"}}]})
            }
        },
        "tools/call" => {
            let bad = p["arguments"]["q"] == "bad";
            json!({"content": [
                {"type": "text", "text": format!("{}:{}", p["name"].as_str().unwrap(), p["arguments"])},
                {"type": "resource_link", "uri": "repo://x/README.md", "name": "readme"},
            ], "isError": bad})
        }
        _ => return axum::Json(
            json!({"jsonrpc": "2.0", "id": v["id"], "error": {"code": -32601, "message": "nope"}}),
        )
        .into_response(),
    };
    let reply = json!({"jsonrpc": "2.0", "id": v["id"], "result": result});
    let mut r = if m.sse {
        let note = json!({"jsonrpc": "2.0", "method": "notifications/progress", "params": {"progress": 1}});
        Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from(format!(
                "event: message\ndata: {note}\n\nevent: message\ndata: {reply}\n\n"
            )))
            .unwrap()
    } else {
        axum::Json(reply).into_response()
    };
    if let Some(s) = new_session {
        r.headers_mut().insert("mcp-session-id", s.parse().unwrap());
    }
    r
}

async fn spawn_mcp(sse: bool) -> (String, Mcp) {
    let m = Mcp {
        sse,
        ..Default::default()
    };
    let url = spawn(
        Router::new()
            .route("/mcp", post(mcp_server))
            .with_state(m.clone()),
    )
    .await;
    (format!("{url}/mcp"), m)
}

async fn setup() -> (Gateway, Mcp, Mcp) {
    setup_with("").await
}

async fn setup_with(extra: &str) -> (Gateway, Mcp, Mcp) {
    unsafe { std::env::set_var("KAP_T_GH_TOKEN", "ghtoken") };
    let (gh_url, gh) = spawn_mcp(false).await;
    let (docs_url, docs) = spawn_mcp(true).await;
    let gw = gateway(&format!(
        r#"{extra}
providers: {{ o: {{ kind: openai, base_url: "http://127.0.0.1:1" }} }}
models: {{ m: {{ targets: [{{ provider: o, model: x }}] }} }}
mcp_servers:
  gh: {{ url: "{gh_url}", token_env: KAP_T_GH_TOKEN }}
  docs: {{ url: "{docs_url}" }}
tenants:
  - id: t
    apps:
      - id: agent
        keys: [{{ id: k, key: agent-key }}]
        mcp: {{ servers: ["*"], deny_tools: ["*__delete_*"], deny_prompts: ["*__secret_*"], deny_resources: ["gh__secret://*"], calls_per_min: 8 }}
      - id: reader
        keys: [{{ id: k, key: reader-key }}]
        mcp: {{ servers: [gh], allow_prompts: ["gh__review"], allow_resources: ["gh__repo://*"], calls_per_min: 7 }}
      - id: noprompts
        keys: [{{ id: k, key: noprompts-key }}]
        mcp: {{ servers: [gh], deny_prompts: ["*"] }}
      - id: docsonly
        keys: [{{ id: k, key: docs-key }}]
        mcp: {{ servers: [docs] }}
      - id: plain
        keys: [{{ id: k, key: plain-key }}]
"#
    ))
    .await;
    (gw, gh, docs)
}

async fn rpc(gw: &Gateway, path: &str, key: &str, body: Value) -> (u16, Value) {
    let r = gw
        .http
        .post(format!("{}{path}", gw.url))
        .bearer_auth(key)
        .header("accept", "application/json, text/event-stream")
        .json(&body)
        .send()
        .await
        .unwrap();
    let st = r.status().as_u16();
    (st, r.json().await.unwrap_or(Value::Null))
}

fn call(id: u64, name: &str, args: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": name, "arguments": args}})
}

#[tokio::test]
async fn aggregates_tools_with_per_tool_auth() {
    let (gw, gh, docs) = setup().await;

    let (st, v) = rpc(&gw, "/mcp", "agent-key", json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "t"}}})).await;
    assert_eq!(st, 200);
    assert_eq!(v["result"]["protocolVersion"], "2025-03-26");
    let (st, _) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
    )
    .await;
    assert_eq!(st, 202);

    // Both servers, all pages, prefixed, with the denied tool filtered out.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
    )
    .await;
    let mut names: Vec<&str> = v["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, ["docs__search", "gh__list_issues"]);

    // Calls are routed with the original name, the server's token and its session.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        call(3, "gh__list_issues", json!({"repo": "x"})),
    )
    .await;
    assert_eq!(
        v["result"]["content"][0]["text"],
        "list_issues:{\"repo\":\"x\"}"
    );
    let (h, body) = gh.calls.lock().last().unwrap().clone();
    assert_eq!(body["params"]["name"], "list_issues");
    assert_eq!(h["mcp-session-id"], "sess-1");
    assert_eq!(h["mcp-protocol-version"], "2025-03-26");
    assert!(!h.contains_key("x-api-key"));
    // SSE upstream: the matching response is picked out after a progress notification.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        call(4, "docs__search", json!({"q": "bad"})),
    )
    .await;
    assert_eq!(v["result"]["isError"], true);
    assert_eq!(v["id"], 4);

    // Denied tool, unknown tool, unknown server.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        call(5, "gh__delete_repo", json!({})),
    )
    .await;
    assert_eq!(v["error"]["code"], -32001);
    let (_, v) = rpc(&gw, "/mcp", "agent-key", call(6, "nope__x", json!({}))).await;
    assert_eq!(v["error"]["code"], -32602);
    assert_eq!(
        gh.calls
            .lock()
            .iter()
            .filter(|(_, b)| b["params"]["name"] == "delete_repo")
            .count(),
        0
    );

    // calls_per_min: 8. initialize and tools/list reached upstreams (cold sessions and
    // cache), plus two calls; the two denied ones did not count. Four left.
    let mut codes = Vec::new();
    for i in 0..5 {
        let (_, v) = rpc(
            &gw,
            "/mcp",
            "agent-key",
            call(10 + i, "docs__search", json!({"q": "a"})),
        )
        .await;
        codes.push(v["error"]["code"].as_i64().unwrap_or(0));
    }
    assert_eq!(codes, [0, 0, 0, 0, -32002]);

    // Per-app server scope, single-server endpoint, and no MCP access at all.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "docs-key",
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    assert_eq!(v["result"]["tools"].as_array().unwrap().len(), 1);
    let (_, v) = rpc(
        &gw,
        "/mcp/docs",
        "docs-key",
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    assert_eq!(v["result"]["tools"][0]["name"], "search");
    let (_, v) = rpc(
        &gw,
        "/mcp/docs",
        "docs-key",
        call(2, "search", json!({"q": "z"})),
    )
    .await;
    assert_eq!(v["result"]["content"][0]["text"], "search:{\"q\":\"z\"}");
    let (st, _) = rpc(
        &gw,
        "/mcp/gh",
        "docs-key",
        call(3, "list_issues", json!({})),
    )
    .await;
    assert_eq!(st, 404);
    let (st, _) = rpc(
        &gw,
        "/mcp",
        "plain-key",
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    assert_eq!(st, 403);
    let (st, _) = rpc(
        &gw,
        "/mcp",
        "wrong",
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    assert_eq!(st, 401);
    assert_eq!(
        docs.inits.load(Ordering::SeqCst),
        1,
        "one upstream session per server"
    );
}

#[tokio::test]
async fn reinitializes_expired_sessions_and_handles_batches() {
    let (gw, gh, _) = setup().await;
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        call(1, "gh__list_issues", json!({})),
    )
    .await;
    assert!(v["result"].is_object());
    // Upstream forgets the session; the gateway starts a new one and retries.
    *gh.session.lock() = Some("other".into());
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        call(2, "gh__list_issues", json!({})),
    )
    .await;
    assert!(v["result"].is_object(), "{v}");
    assert_eq!(gh.inits.load(Ordering::SeqCst), 2);
    assert_eq!(
        gh.calls.lock().last().unwrap().0["mcp-session-id"],
        "sess-2"
    );

    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        json!([
            {"jsonrpc": "2.0", "id": 7, "method": "ping"},
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": 8, "method": "bogus"},
        ]),
    )
    .await;
    let a = v.as_array().unwrap();
    assert_eq!(a.len(), 2);
    assert_eq!(a[0]["id"], 7);
    assert_eq!(a[1]["error"]["code"], -32601);

    let r = gw
        .http
        .get(format!("{}/mcp", gw.url))
        .bearer_auth("agent-key")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 405);
}

/// Added latency of a proxied tool call (ignored by default):
///   cargo test --release --test mcp -- --ignored --nocapture
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn tool_call_overhead() {
    let (gw, _, _) = setup().await;
    let (docs_url, _) = spawn_mcp(true).await;
    let http = reqwest::Client::new();
    let direct = |i: u64| {
        let http = http.clone();
        let u = docs_url.clone();
        async move {
            http.post(&u)
                .json(&call(i, "search", json!({"q": "a"})))
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
        }
    };
    let n = 2000;
    let (mut d, mut g) = (Vec::with_capacity(n), Vec::with_capacity(n));
    for i in 0..(n as u64 + 200) {
        let t = std::time::Instant::now();
        direct(i).await;
        let dt = t.elapsed();
        let t = std::time::Instant::now();
        gw.http
            .post(format!("{}/mcp/docs", gw.url))
            .bearer_auth("docs-key")
            .json(&call(i, "search", json!({"q": "a"})))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        if i >= 200 {
            d.push(dt);
            g.push(t.elapsed());
        }
    }
    d.sort();
    g.sort();
    let p = |v: &[std::time::Duration], q: f64| v[((v.len() - 1) as f64 * q) as usize];
    println!(
        "mcp tool call added p50 {:?}  p99 {:?}",
        p(&g, 0.5).saturating_sub(p(&d, 0.5)),
        p(&g, 0.99).saturating_sub(p(&d, 0.99))
    );
}

fn req(id: u64, method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

fn field<'a>(v: &'a Value, list: &str, f: &str) -> Vec<&'a str> {
    let mut out: Vec<&str> = v["result"][list]
        .as_array()
        .unwrap_or_else(|| panic!("no {list}: {v}"))
        .iter()
        .map(|t| t[f].as_str().unwrap())
        .collect();
    out.sort();
    out
}

fn upstream_calls(m: &Mcp, method: &str) -> Vec<Value> {
    m.calls
        .lock()
        .iter()
        .filter(|(_, b)| b["method"] == method)
        .map(|(_, b)| b["params"].clone())
        .collect()
}

#[tokio::test]
async fn aggregates_prompts_and_resources() {
    let (gw, gh, docs) = setup().await;
    let init = req(
        1,
        "initialize",
        json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t"}}),
    );

    // Capabilities: advertised only when an allowed server offers them and policy permits.
    let (_, v) = rpc(&gw, "/mcp", "agent-key", init.clone()).await;
    let caps = &v["result"]["capabilities"];
    assert!(
        caps["prompts"].is_object() && caps["resources"].is_object(),
        "{v}"
    );
    assert_eq!(caps["resources"]["subscribe"], false);
    let (_, v) = rpc(&gw, "/mcp", "docs-key", init.clone()).await;
    let caps = &v["result"]["capabilities"];
    assert!(caps["tools"].is_object());
    assert!(
        caps.get("prompts").is_none() && caps.get("resources").is_none(),
        "{v}"
    );
    let (_, v) = rpc(&gw, "/mcp/gh", "noprompts-key", init).await;
    let caps = &v["result"]["capabilities"];
    assert!(
        caps.get("prompts").is_none() && caps["resources"].is_object(),
        "{v}"
    );

    // prompts/list: all pages, prefixed, denied prompt filtered; docs is not asked (no capability).
    let (_, v) = rpc(&gw, "/mcp", "agent-key", req(2, "prompts/list", json!({}))).await;
    assert_eq!(field(&v, "prompts", "name"), ["gh__review"]);
    assert_eq!(v["result"]["prompts"][0]["arguments"][0]["name"], "who");
    assert!(upstream_calls(&docs, "prompts/list").is_empty());
    assert!(upstream_calls(&docs, "resources/list").is_empty());

    // prompts/get routes by prefix, strips it, and namespaces embedded resources.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        req(
            3,
            "prompts/get",
            json!({"name": "gh__review", "arguments": {"who": "ann"}}),
        ),
    )
    .await;
    let ms = &v["result"]["messages"];
    assert_eq!(ms[0]["content"]["text"], "review:{\"who\":\"ann\"}", "{v}");
    assert_eq!(
        ms[1]["content"]["resource"]["uri"],
        "kaproxy://gh/repo://x/README.md"
    );
    assert_eq!(upstream_calls(&gh, "prompts/get")[0]["name"], "review");
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        req(4, "prompts/get", json!({"name": "gh__secret_prompt"})),
    )
    .await;
    assert_eq!(v["error"]["code"], -32001);
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        req(5, "prompts/get", json!({"name": "review"})),
    )
    .await;
    assert_eq!(v["error"]["code"], -32602);
    assert_eq!(upstream_calls(&gh, "prompts/get").len(), 1);

    // Resources and templates: namespaced URIs, denied resource filtered.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        req(6, "resources/list", json!({})),
    )
    .await;
    assert_eq!(
        field(&v, "resources", "uri"),
        ["kaproxy://gh/repo://x/README.md"]
    );
    let listed = v["result"]["resources"][0]["uri"]
        .as_str()
        .unwrap()
        .to_string();
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        req(7, "resources/templates/list", json!({})),
    )
    .await;
    assert_eq!(
        field(&v, "resourceTemplates", "uriTemplate"),
        ["kaproxy://gh/repo://{owner}/{name}/README.md"]
    );

    // Round trip: a listed URI and an expanded template both route back to the original.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        req(8, "resources/read", json!({"uri": listed})),
    )
    .await;
    assert_eq!(v["result"]["contents"][0]["uri"], listed, "{v}");
    assert_eq!(
        v["result"]["contents"][0]["text"],
        "read:repo://x/README.md"
    );
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        req(
            9,
            "resources/read",
            json!({"uri": "kaproxy://gh/repo://a/b%2Fc/README.md?x=1#f"}),
        ),
    )
    .await;
    assert_eq!(
        v["result"]["contents"][0]["text"],
        "read:repo://a/b%2Fc/README.md?x=1#f"
    );
    // Denied, unnamespaced, unknown server: never reach an upstream.
    let before = upstream_calls(&gh, "resources/read").len();
    for (uri, code) in [
        ("kaproxy://gh/secret://token", -32001),
        ("repo://x/README.md", -32602),
        ("kaproxy://nope/repo://x", -32602),
        ("kaproxy://gh", -32602),
    ] {
        let (_, v) = rpc(
            &gw,
            "/mcp",
            "agent-key",
            req(10, "resources/read", json!({"uri": uri})),
        )
        .await;
        assert_eq!(v["error"]["code"], code, "{uri}: {v}");
    }
    assert_eq!(upstream_calls(&gh, "resources/read").len(), before);

    // tools/call results: resource links are namespaced too.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        call(11, "gh__list_issues", json!({})),
    )
    .await;
    assert_eq!(
        v["result"]["content"][1]["uri"],
        "kaproxy://gh/repo://x/README.md"
    );

    // Subscriptions are not offered.
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        req(12, "resources/subscribe", json!({"uri": listed})),
    )
    .await;
    assert_eq!(v["error"]["code"], -32601);
}

#[tokio::test]
async fn single_server_prompts_and_resources_with_allow_lists() {
    let (gw, gh, _) = setup().await;
    // Unprefixed names and original URIs; allow globs filter lists.
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(1, "prompts/list", json!({})),
    )
    .await;
    assert_eq!(field(&v, "prompts", "name"), ["review"]);
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(2, "resources/list", json!({})),
    )
    .await;
    assert_eq!(field(&v, "resources", "uri"), ["repo://x/README.md"]);
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(3, "resources/templates/list", json!({})),
    )
    .await;
    assert_eq!(
        field(&v, "resourceTemplates", "uriTemplate"),
        ["repo://{owner}/{name}/README.md"]
    );

    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(4, "prompts/get", json!({"name": "review"})),
    )
    .await;
    assert_eq!(
        v["result"]["messages"][1]["content"]["resource"]["uri"],
        "repo://x/README.md"
    );
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(5, "resources/read", json!({"uri": "repo://x/README.md"})),
    )
    .await;
    assert_eq!(v["result"]["contents"][0]["uri"], "repo://x/README.md");

    // Not on the allow lists: refused before the upstream.
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(6, "prompts/get", json!({"name": "secret_prompt"})),
    )
    .await;
    assert_eq!(v["error"]["code"], -32001);
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(7, "resources/read", json!({"uri": "secret://token"})),
    )
    .await;
    assert_eq!(v["error"]["code"], -32001);
    assert_eq!(upstream_calls(&gh, "prompts/get").len(), 1);
    assert_eq!(upstream_calls(&gh, "resources/read").len(), 1);

    // The aggregated endpoint applies the same policy, with names prefixed.
    let (_, v) = rpc(&gw, "/mcp", "reader-key", req(8, "prompts/list", json!({}))).await;
    assert_eq!(field(&v, "prompts", "name"), ["gh__review"]);

    // calls_per_min: 7 shared by every request that reaches the upstream: three cold
    // lists, prompts/get and resources/read used five; denials and the cached
    // prompts/list were free.
    let mut codes = Vec::new();
    for i in 0..3 {
        let (_, v) = rpc(
            &gw,
            "/mcp/gh",
            "reader-key",
            req(20 + i, "resources/read", json!({"uri": "repo://y"})),
        )
        .await;
        codes.push(v["error"]["code"].as_i64().unwrap_or(0));
    }
    assert_eq!(codes, [0, 0, -32002]);
}

#[tokio::test]
async fn upstream_responses_are_size_limited() {
    let (gw, _, _) = setup_with("defaults: { max_body_bytes: 4096 }").await;
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(1, "resources/read", json!({"uri": "repo://big"})),
    )
    .await;
    assert_eq!(v["error"]["code"], -32603, "{v}");
    assert!(v["error"]["message"].as_str().unwrap().contains("exceeds"));
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(2, "resources/read", json!({"uri": "repo://small"})),
    )
    .await;
    assert_eq!(v["result"]["contents"][0]["text"], "read:repo://small");
}

#[tokio::test]
async fn batches_are_capped_and_answered_in_order() {
    let (gw, _, _) = setup_with("defaults: { mcp_max_batch: 16 }").await;
    let batch: Vec<Value> = (0..16).map(|i| req(i, "ping", json!({}))).collect();
    let (st, v) = rpc(&gw, "/mcp", "agent-key", json!(batch)).await;
    assert_eq!(st, 200);
    let ids: Vec<u64> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, (0..16).collect::<Vec<_>>());
    // Mixed calls keep request order too, with bounded concurrency.
    let batch: Vec<Value> = (0..12)
        .map(|i| {
            if i % 2 == 0 {
                req(i, "ping", json!({}))
            } else {
                req(i, "tools/list", json!({}))
            }
        })
        .collect();
    let (_, v) = rpc(&gw, "/mcp/gh", "noprompts-key", json!(batch)).await;
    let a = v.as_array().unwrap();
    assert_eq!(a.len(), 12);
    for (i, r) in a.iter().enumerate() {
        assert_eq!(r["id"], i as u64);
    }

    for bad in [
        json!([]),
        json!(
            (0..17)
                .map(|i| req(i, "ping", json!({})))
                .collect::<Vec<_>>()
        ),
    ] {
        let (st, v) = rpc(&gw, "/mcp", "agent-key", bad).await;
        assert_eq!(st, 400);
        assert_eq!(v["error"]["code"], -32600, "{v}");
    }
}

#[tokio::test]
async fn cold_list_cache_is_refreshed_once() {
    let (gw, gh, _) = setup().await;
    let reqs = (0..20).map(|i| {
        rpc(
            &gw,
            "/mcp/gh",
            "noprompts-key",
            req(i, "tools/list", json!({})),
        )
    });
    for (_, v) in futures::future::join_all(reqs).await {
        assert_eq!(field(&v, "tools", "name"), ["delete_repo", "list_issues"]);
    }
    // Two pages, fetched once for twenty concurrent requests.
    assert_eq!(upstream_calls(&gh, "tools/list").len(), 2);
    assert_eq!(gh.inits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn list_and_initialize_count_only_when_they_reach_upstream() {
    let (gw, _, _) = setup().await;
    // reader: calls_per_min 7. The cold prompts/list is charged, cached repeats are not.
    for i in 0..10 {
        let (_, v) = rpc(
            &gw,
            "/mcp/gh",
            "reader-key",
            req(i, "prompts/list", json!({})),
        )
        .await;
        assert_eq!(field(&v, "prompts", "name"), ["review"], "{v}");
    }
    let mut codes = Vec::new();
    for i in 0..7 {
        let (_, v) = rpc(
            &gw,
            "/mcp/gh",
            "reader-key",
            req(20 + i, "resources/read", json!({"uri": "repo://y"})),
        )
        .await;
        codes.push(v["error"]["code"].as_i64().unwrap_or(0));
    }
    assert_eq!(codes, [0, 0, 0, 0, 0, 0, -32002]);
    // Out of budget: a cold list is refused, but a cached one is still served.
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(30, "resources/list", json!({})),
    )
    .await;
    assert_eq!(v["error"]["code"], -32002, "{v}");
    let (_, v) = rpc(
        &gw,
        "/mcp/gh",
        "reader-key",
        req(31, "prompts/list", json!({})),
    )
    .await;
    assert_eq!(field(&v, "prompts", "name"), ["review"]);
}

#[tokio::test]
async fn metric_labels_and_logs_only_carry_known_names() {
    let (gw, _, _) = setup().await;
    let junk = "gh__zz_never_listed_tool\nINFO forged";
    let (_, v) = rpc(&gw, "/mcp", "agent-key", call(1, junk, json!({}))).await;
    assert!(v.get("error").is_some() || v.get("result").is_some());
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        call(2, "zz_no_server__x", json!({})),
    )
    .await;
    assert_eq!(v["error"]["code"], -32602);
    let (_, _) = rpc(&gw, "/mcp", "agent-key", req(3, "tools/list", json!({}))).await;
    let (_, v) = rpc(
        &gw,
        "/mcp",
        "agent-key",
        call(4, "gh__list_issues", json!({})),
    )
    .await;
    assert!(v["result"].is_object());
    let text = gw
        .http
        .get(format!("{}/metrics", gw.url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!text.contains("zz_"), "{text}");
    assert!(text.contains(r#"tool="_unknown""#), "{text}");
    assert!(text.contains(r#"server="_unknown""#), "{text}");
    assert!(text.contains(r#"tool="list_issues""#), "{text}");
}

#[tokio::test]
async fn upstream_errors_do_not_leak_the_url() {
    let gw = gateway(
        r#"
providers: { o: { kind: openai, base_url: "http://127.0.0.1:1" } }
models: { m: { targets: [{ provider: o, model: x }] } }
mcp_servers:
  down: { url: "http://127.0.0.1:1/mcp?token=s3cr3t-in-url" }
tenants:
  - id: t
    apps:
      - id: a
        keys: [{ id: k, key: a-key }]
        mcp: { servers: ["*"] }
"#,
    )
    .await;
    for body in [
        call(1, "down__x", json!({})),
        req(2, "initialize", json!({})),
        req(3, "prompts/get", json!({"name": "down__p"})),
    ] {
        let (_, v) = rpc(&gw, "/mcp", "a-key", body).await;
        let s = v.to_string();
        assert!(!s.contains("s3cr3t") && !s.contains("127.0.0.1"), "{s}");
    }
    let (_, v) = rpc(&gw, "/mcp", "a-key", call(4, "down__x", json!({}))).await;
    assert_eq!(v["error"]["code"], -32603, "{v}");
}

#[tokio::test]
async fn isolated_sessions_are_per_app() {
    unsafe { std::env::set_var("KAP_T_GH_TOKEN", "ghtoken") };
    let (gh_url, gh) = spawn_mcp(false).await;
    let gw = gateway(&format!(
        r#"
providers: {{ o: {{ kind: openai, base_url: "http://127.0.0.1:1" }} }}
models: {{ m: {{ targets: [{{ provider: o, model: x }}] }} }}
mcp_servers:
  gh: {{ url: "{gh_url}", token_env: KAP_T_GH_TOKEN, isolate_sessions: true }}
tenants:
  - id: t
    apps:
      - id: a
        keys: [{{ id: k, key: a-key }}]
        mcp: {{ servers: [gh] }}
      - id: b
        keys: [{{ id: k, key: b-key }}]
        mcp: {{ servers: [gh] }}
"#
    ))
    .await;
    let mut sids = Vec::new();
    for key in ["a-key", "b-key", "a-key", "b-key"] {
        let (_, v) = rpc(&gw, "/mcp", key, call(1, "gh__list_issues", json!({}))).await;
        // The mock keeps only the latest session; older ones get 404 and are renewed.
        assert!(v["result"].is_object(), "{v}");
        sids.push(
            gh.calls.lock().last().unwrap().0["mcp-session-id"]
                .to_str()
                .unwrap()
                .to_string(),
        );
    }
    assert_ne!(sids[0], sids[1], "apps share an upstream session");
    assert!(gh.inits.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn cached_lists_are_capped() {
    async fn huge(body: axum::body::Bytes) -> Response {
        let v: Value = serde_json::from_slice(&body).unwrap();
        if v.get("id").is_none() {
            return StatusCode::ACCEPTED.into_response();
        }
        let result = match v["method"].as_str().unwrap() {
            "initialize" => json!({"protocolVersion": "2025-03-26", "capabilities": {"tools": {}}}),
            _ => {
                let page: u64 = v["params"]["cursor"]
                    .as_str()
                    .map_or(0, |c| c.parse().unwrap());
                let tools: Vec<Value> = (0..4000)
                    .map(|i| json!({"name": format!("t{}", page * 4000 + i)}))
                    .collect();
                json!({"tools": tools, "nextCursor": (page + 1).to_string()})
            }
        };
        axum::Json(json!({"jsonrpc": "2.0", "id": v["id"], "result": result})).into_response()
    }
    let url = spawn(Router::new().route("/mcp", post(huge))).await;
    let gw = gateway(&format!(
        r#"
providers: {{ o: {{ kind: openai, base_url: "http://127.0.0.1:1" }} }}
models: {{ m: {{ targets: [{{ provider: o, model: x }}] }} }}
mcp_servers:
  big: {{ url: "{url}/mcp" }}
tenants:
  - id: t
    apps:
      - id: a
        keys: [{{ id: k, key: a-key }}]
        mcp: {{ servers: ["*"] }}
"#
    ))
    .await;
    let (_, v) = rpc(&gw, "/mcp/big", "a-key", req(1, "tools/list", json!({}))).await;
    assert_eq!(
        v["result"]["tools"].as_array().unwrap().len(),
        kaproxy::mcp::MAX_LIST_ITEMS
    );
}
