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
        "initialize" => {
            json!({"protocolVersion": "2025-03-26", "capabilities": {"tools": {}}, "serverInfo": {"name": "mock"}})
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
            json!({"content": [{"type": "text", "text": format!("{}:{}", p["name"].as_str().unwrap(), p["arguments"])}], "isError": bad})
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
    unsafe { std::env::set_var("KAP_T_GH_TOKEN", "ghtoken") };
    let (gh_url, gh) = spawn_mcp(false).await;
    let (docs_url, docs) = spawn_mcp(true).await;
    let gw = gateway(&format!(
        r#"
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
        mcp: {{ servers: ["*"], deny_tools: ["*__delete_*"], calls_per_min: 5 }}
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

    // calls_per_min: 5. Two calls used, plus two denied ones that did not count; three left.
    let mut codes = Vec::new();
    for i in 0..4 {
        let (_, v) = rpc(
            &gw,
            "/mcp",
            "agent-key",
            call(10 + i, "docs__search", json!({"q": "a"})),
        )
        .await;
        codes.push(v["error"]["code"].as_i64().unwrap_or(0));
    }
    assert_eq!(codes, [0, 0, 0, -32002]);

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
