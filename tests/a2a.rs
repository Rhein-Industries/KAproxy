//! A2A gateway end to end against an in-process mock A2A agent.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use common::*;
use futures::StreamExt;
use parking_lot::Mutex;
use serde_json::{Value, json};

#[derive(Clone, Default)]
struct Agent {
    url: Arc<Mutex<String>>,
    calls: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
    tasks: Arc<Mutex<HashMap<String, Value>>>,
    card_hits: Arc<Mutex<u32>>,
}

async fn card(State(a): State<Agent>) -> Response {
    *a.card_hits.lock() += 1;
    axum::Json(json!({
        "protocolVersion": "0.3.0",
        "name": "Mock bot",
        "description": "test agent",
        "url": format!("{}/rpc", a.url.lock()),
        "preferredTransport": "JSONRPC",
        "version": "1.0.0",
        "capabilities": {"streaming": true, "pushNotifications": true},
        "securitySchemes": {"upstream": {"type": "apiKey", "in": "header", "name": "x-upstream-secret"}},
        "security": [{"upstream": []}],
        "signatures": [{"protected": "x", "signature": "y"}],
        "defaultInputModes": ["text/plain"],
        "defaultOutputModes": ["text/plain"],
        "skills": [
            {"id": "search", "name": "Search", "description": "s", "tags": []},
            {"id": "delete", "name": "Delete", "description": "d", "tags": []}
        ]
    }))
    .into_response()
}

fn task(id: &str, ctx: &str, state: &str, text: &str) -> Value {
    json!({"kind": "task", "id": id, "contextId": ctx,
        "status": {"state": state, "message": {"kind": "message", "role": "agent", "messageId": "m-r",
            "taskId": id, "contextId": ctx, "parts": [{"kind": "text", "text": text}]}},
        "history": [{"kind": "message", "role": "user", "messageId": "m-u", "taskId": id, "contextId": ctx,
            "parts": [{"kind": "text", "text": text}]}]})
}

fn frame(v: &Value) -> String {
    format!("data: {v}\n\n")
}

async fn rpc(State(a): State<Agent>, headers: HeaderMap, body: Bytes) -> Response {
    let v: Value = serde_json::from_slice(&body).unwrap();
    if headers.get("authorization").and_then(|h| h.to_str().ok()) != Some("Bearer agent-secret") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    a.calls.lock().push((headers, v.clone()));
    let id = v["id"].clone();
    let p = &v["params"];
    let ok =
        |r: Value| axum::Json(json!({"jsonrpc": "2.0", "id": id, "result": r})).into_response();
    match v["method"].as_str().unwrap_or("") {
        "message/send" => {
            let n = a.tasks.lock().len() + 1;
            let tid = p["message"]["taskId"]
                .as_str()
                .map_or(format!("task-{n}"), str::to_string);
            let ctx = p["message"]["contextId"]
                .as_str()
                .map_or(format!("ctx-{n}"), str::to_string);
            let text = p["message"]["parts"][0]["text"].as_str().unwrap_or("").to_string();
            let t = task(&tid, &ctx, "completed", &text);
            a.tasks.lock().insert(tid, t.clone());
            ok(t)
        }
        "message/stream" => {
            let n = a.tasks.lock().len() + 1;
            let (tid, ctx) = (format!("task-{n}"), format!("ctx-{n}"));
            a.tasks.lock().insert(tid.clone(), task(&tid, &ctx, "completed", "done"));
            let r = |res: Value| json!({"jsonrpc": "2.0", "id": id, "result": res});
            let first = frame(&r(task(&tid, &ctx, "submitted", "hi")));
            let rest = vec![
                frame(&r(json!({"kind": "status-update", "taskId": tid, "contextId": ctx, "final": false,
                    "status": {"state": "working", "message": {"kind": "message", "role": "agent", "messageId": "m2", "taskId": tid, "contextId": ctx, "parts": [{"kind": "text", "text": "thinking"}]}}}))),
                frame(&r(json!({"kind": "artifact-update", "taskId": tid, "contextId": ctx,
                    "artifact": {"artifactId": "a1", "parts": [{"kind": "text", "text": "result"}]}}))),
                frame(&r(json!({"kind": "status-update", "taskId": tid, "contextId": ctx, "final": true, "status": {"state": "completed"}}))),
            ];
            let s = async_stream::stream! {
                yield Ok::<_, std::io::Error>(Bytes::from(first));
                tokio::time::sleep(Duration::from_millis(400)).await;
                for f in rest {
                    // Split each frame so the gateway sees partial events.
                    let b = f.into_bytes();
                    let mid = b.len() / 2;
                    yield Ok(Bytes::copy_from_slice(&b[..mid]));
                    yield Ok(Bytes::copy_from_slice(&b[mid..]));
                }
            };
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(s))
                .unwrap()
        }
        "tasks/get" => match a.tasks.lock().get(p["id"].as_str().unwrap_or("")) {
            Some(t) => ok(t.clone()),
            None => axum::Json(json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32001, "message": "Task not found"}})).into_response(),
        },
        _ => axum::Json(json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": "nope"}})).into_response(),
    }
}

async fn spawn_agent() -> (String, Agent) {
    let a = Agent::default();
    let url = spawn(
        Router::new()
            .route("/.well-known/agent-card.json", get(card))
            .route("/rpc", post(rpc))
            .with_state(a.clone()),
    )
    .await;
    *a.url.lock() = url.clone();
    (url, a)
}

async fn setup() -> (Gateway, Agent) {
    unsafe {
        std::env::set_var("KAP_T_A2A_TOKEN", "agent-secret");
        std::env::set_var("KAP_T_A2A_TEAM", "team-1");
    }
    let (url, agent) = spawn_agent().await;
    let gw = gateway(&format!(
        r#"
providers: {{ o: {{ kind: openai, base_url: "http://127.0.0.1:1" }} }}
models: {{ m: {{ targets: [{{ provider: o, model: x }}] }} }}
a2a_gateway: {{ public_url: "https://gw.example.com/" }}
a2a_agents:
  bot: {{ url: "{url}/rpc", token_env: KAP_T_A2A_TOKEN, headers: {{ x-team: "${{KAP_T_A2A_TEAM}}" }} }}
  down: {{ url: "http://127.0.0.1:1/rpc" }}
tenants:
  - id: t
    apps:
      - id: a
        keys: [{{ id: k, key: key-a }}]
        a2a: {{ agents: ["*"], deny_skills: ["*__delete"], calls_per_min: 8 }}
      - id: b
        keys: [{{ id: k, key: key-b }}]
        a2a: {{ agents: [bot] }}
      - id: nobot
        keys: [{{ id: k, key: key-nobot }}]
        a2a: {{ agents: [down] }}
      - id: noskills
        keys: [{{ id: k, key: key-noskills }}]
        a2a: {{ agents: [bot], allow_skills: ["bot__translate"] }}
      - id: push
        keys: [{{ id: k, key: key-push }}]
        a2a: {{ agents: [bot], allow_push_notifications: true }}
      - id: plain
        keys: [{{ id: k, key: key-plain }}]
"#
    ))
    .await;
    (gw, agent)
}

async fn call(gw: &Gateway, key: &str, method: &str, params: Value) -> (u16, Value) {
    let r = gw
        .post(
            "/a2a/bot",
            key,
            json!({"jsonrpc": "2.0", "id": 7, "method": method, "params": params}),
        )
        .send()
        .await
        .unwrap();
    let st = r.status().as_u16();
    (st, r.json().await.unwrap_or(Value::Null))
}

async fn get_json(gw: &Gateway, path: &str, key: &str) -> (u16, Value) {
    let r = gw
        .http
        .get(format!("{}{path}", gw.url))
        .bearer_auth(key)
        .send()
        .await
        .unwrap();
    let st = r.status().as_u16();
    (st, r.json().await.unwrap_or(Value::Null))
}

fn send_params(text: &str) -> Value {
    json!({"message": {"kind": "message", "role": "user", "messageId": "m1", "parts": [{"kind": "text", "text": text}]}})
}

#[tokio::test]
async fn cards_are_listed_rewritten_and_filtered() {
    let (gw, agent) = setup().await;
    let (st, v) = get_json(&gw, "/a2a", "key-a").await;
    assert_eq!(st, 200);
    let cards = v.as_array().unwrap();
    assert_eq!(cards.len(), 1, "unreachable agent is skipped: {v}");
    let c = &cards[0];
    assert_eq!(c["url"], "https://gw.example.com/a2a/bot");
    assert_eq!(
        c["additionalInterfaces"][0]["url"],
        "https://gw.example.com/a2a/bot"
    );
    assert_eq!(
        c["securitySchemes"],
        json!({"kaproxy": {"type": "http", "scheme": "bearer", "description": "KAproxy app key or JWT"}})
    );
    assert_eq!(c["security"], json!([{"kaproxy": []}]));
    assert!(c.get("signatures").is_none());
    assert_eq!(c["capabilities"]["pushNotifications"], false);
    let skills: Vec<&str> = c["skills"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["id"].as_str().unwrap())
        .collect();
    assert_eq!(skills, ["search"]);
    let raw = v.to_string();
    assert!(!raw.contains("x-upstream-secret") && !raw.contains(&*agent.url.lock()));

    for path in [
        "/a2a/bot",
        "/a2a/bot/.well-known/agent-card.json",
        "/a2a/bot/.well-known/agent.json",
    ] {
        let (st, v) = get_json(&gw, path, "key-b").await;
        assert_eq!(st, 200, "{path}");
        assert_eq!(v["skills"].as_array().unwrap().len(), 2);
    }
    let (_, v) = get_json(&gw, "/a2a/bot", "key-push").await;
    assert_eq!(v["capabilities"]["pushNotifications"], true);
    assert_eq!(*agent.card_hits.lock(), 1, "card is cached");

    // Without a2a access, an app sees nothing; without credentials, 401.
    assert_eq!(get_json(&gw, "/a2a", "key-plain").await.1, json!([]));
    assert_eq!(get_json(&gw, "/a2a/bot", "key-plain").await.0, 404);
    assert_eq!(get_json(&gw, "/a2a", "wrong").await.0, 401);
}

#[tokio::test]
async fn policy_denies_agents_skills_methods_and_push() {
    let (gw, agent) = setup().await;
    // Agent not in the app's list, and an agent whose every skill is denied.
    assert_eq!(get_json(&gw, "/a2a/bot", "key-nobot").await.0, 404);
    assert_eq!(
        call(&gw, "key-nobot", "message/send", send_params("x"))
            .await
            .0,
        404
    );
    assert_eq!(get_json(&gw, "/a2a/bot", "key-noskills").await.0, 404);
    assert_eq!(
        call(&gw, "key-noskills", "message/send", send_params("x"))
            .await
            .0,
        404
    );
    assert_eq!(
        call(&gw, "key-plain", "message/send", send_params("x"))
            .await
            .0,
        403
    );
    assert_eq!(get_json(&gw, "/a2a/nope", "key-a").await.0, 404);

    let (_, v) = call(
        &gw,
        "key-a",
        "agent/getAuthenticatedExtendedCard",
        json!({}),
    )
    .await;
    assert_eq!(v["error"]["code"], -32601);
    let mut p = send_params("x");
    p["configuration"] = json!({"pushNotificationConfig": {"url": "http://169.254.169.254/"}});
    let (_, v) = call(&gw, "key-a", "message/send", p.clone()).await;
    assert_eq!(v["error"]["code"], -32003);
    let (_, v) = call(
        &gw,
        "key-a",
        "tasks/pushNotificationConfig/set",
        json!({"taskId": "x", "pushNotificationConfig": {"url": "http://x"}}),
    )
    .await;
    assert_eq!(v["error"]["code"], -32003);
    // Allowed when the app opts in.
    let (_, v) = call(&gw, "key-push", "message/send", p).await;
    assert_eq!(v["result"]["kind"], "task");
    // Malformed input never reaches the agent.
    let r = gw
        .http
        .post(format!("{}/a2a/bot", gw.url))
        .bearer_auth("key-a")
        .body("{nope")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    let (_, v) = call(&gw, "key-a", "tasks/get", json!({})).await;
    assert_eq!(v["error"]["code"], -32602);
    assert_eq!(agent.calls.lock().len(), 1);
}

#[tokio::test]
async fn send_injects_credentials_and_signs_ids() {
    let (gw, agent) = setup().await;
    let (st, v) = call(&gw, "key-a", "message/send", send_params("hello")).await;
    assert_eq!(st, 200, "{v}");
    let t = &v["result"];
    assert_eq!(v["id"], 7);
    assert_eq!(t["status"]["message"]["parts"][0]["text"], "hello");
    let tid = t["id"].as_str().unwrap();
    assert!(tid.starts_with("task-1~"), "{tid}");
    assert_eq!(t["status"]["message"]["taskId"], tid);
    assert_eq!(t["history"][0]["taskId"], tid);
    assert!(t["contextId"].as_str().unwrap().starts_with("ctx-1~"));

    let (h, body) = agent.calls.lock().last().unwrap().clone();
    assert_eq!(h["authorization"], "Bearer agent-secret");
    assert_eq!(h["x-team"], "team-1");
    assert!(!format!("{h:?}").contains("key-a"));
    assert_eq!(body["method"], "message/send");

    // Follow-up in the same task and context: ids are unwrapped on the way in.
    let mut p = send_params("again");
    p["message"]["taskId"] = json!(tid);
    p["message"]["contextId"] = t["contextId"].clone();
    let (_, v2) = call(&gw, "key-a", "message/send", p).await;
    assert_eq!(v2["result"]["id"], tid);
    let sent = agent.calls.lock().last().unwrap().1.clone();
    assert_eq!(sent["params"]["message"]["taskId"], "task-1");
    assert_eq!(sent["params"]["message"]["contextId"], "ctx-1");

    let (_, g) = call(&gw, "key-a", "tasks/get", json!({"id": tid})).await;
    assert_eq!(g["result"]["id"], tid);
}

#[tokio::test]
async fn tasks_are_isolated_between_apps() {
    let (gw, agent) = setup().await;
    let (_, v) = call(&gw, "key-a", "message/send", send_params("secret")).await;
    let tid = v["result"]["id"].as_str().unwrap().to_string();
    let n = agent.calls.lock().len();
    // App b, same tenant, same agent: neither the signed id nor the raw upstream id works.
    for id in [tid.as_str(), "task-1", "task-1~AAAAAAAAAAAAAAAAAAAAAA"] {
        let (_, v) = call(&gw, "key-b", "tasks/get", json!({"id": id})).await;
        assert_eq!(v["error"]["code"], -32001, "{id}: {v}");
        let mut p = send_params("x");
        p["message"]["taskId"] = json!(id);
        let (_, v) = call(&gw, "key-b", "message/send", p).await;
        assert_eq!(v["error"]["code"], -32001);
    }
    assert_eq!(
        agent.calls.lock().len(),
        n,
        "foreign ids never reach the agent"
    );
    // A context id an app makes up is namespaced per app.
    for key in ["key-a", "key-b"] {
        let mut p = send_params("x");
        p["message"]["contextId"] = json!("shared");
        call(&gw, key, "message/send", p).await;
    }
    let calls = agent.calls.lock();
    let ctxs: Vec<&str> = calls[n..]
        .iter()
        .map(|(_, b)| b["params"]["message"]["contextId"].as_str().unwrap())
        .collect();
    assert_ne!(ctxs[0], ctxs[1]);
    assert!(ctxs[0].starts_with("shared@"));
}

#[tokio::test]
async fn streams_pass_through_with_signed_ids() {
    let (gw, _) = setup().await;
    let t0 = Instant::now();
    let r = gw
        .post("/a2a/bot", "key-a", json!({"jsonrpc": "2.0", "id": "s1", "method": "message/stream", "params": send_params("hi")}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(
        r.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    let mut body = r.bytes_stream();
    let first = body.next().await.unwrap().unwrap();
    assert!(
        t0.elapsed() < Duration::from_millis(350),
        "first event is not held back"
    );
    let mut all = first.to_vec();
    while let Some(c) = body.next().await {
        all.extend_from_slice(&c.unwrap());
    }
    let mut p = kaproxy::sse::SseParser::new();
    let mut evs = p.feed(&all);
    evs.extend(p.finish());
    let evs: Vec<Value> = evs
        .iter()
        .map(|e| serde_json::from_str(&e.data).unwrap())
        .collect();
    assert_eq!(evs.len(), 4);
    let kinds: Vec<&str> = evs
        .iter()
        .map(|e| e["result"]["kind"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        ["task", "status-update", "artifact-update", "status-update"]
    );
    let tid = evs[0]["result"]["id"].as_str().unwrap();
    assert!(tid.starts_with("task-1~"));
    for e in &evs[1..] {
        assert_eq!(e["id"], "s1");
        assert_eq!(e["result"]["taskId"], tid);
    }
    assert_eq!(evs[1]["result"]["status"]["message"]["taskId"], tid);
    assert_eq!(evs[2]["result"]["artifact"]["parts"][0]["text"], "result");
    assert_eq!(evs[3]["result"]["final"], true);

    let (_, g) = call(&gw, "key-a", "tasks/get", json!({"id": tid})).await;
    assert_eq!(g["result"]["status"]["state"], "completed");
    let (_, g) = call(&gw, "key-b", "tasks/get", json!({"id": tid})).await;
    assert_eq!(g["error"]["code"], -32001);
}

#[tokio::test]
async fn rate_limits_calls() {
    let (gw, _) = setup().await;
    let mut st = Vec::new();
    for _ in 0..9 {
        st.push(call(&gw, "key-a", "message/send", send_params("x")).await.0);
    }
    assert_eq!(st, [200, 200, 200, 200, 200, 200, 200, 200, 429]);
    let r = gw
        .post(
            "/a2a/bot",
            "key-a",
            json!({"jsonrpc": "2.0", "id": 1, "method": "tasks/get", "params": {"id": "x"}}),
        )
        .send()
        .await
        .unwrap();
    // Denied before admission: a bad id does not use up the limit, the limit still holds.
    assert_eq!(r.status(), 200);
    let r = gw.post("/a2a/bot", "key-a", json!({"jsonrpc": "2.0", "id": 1, "method": "message/send", "params": send_params("x")})).send().await.unwrap();
    assert_eq!(r.status(), 429);
    assert!(r.headers().contains_key("retry-after"));
    // Other apps are unaffected.
    assert_eq!(
        call(&gw, "key-b", "message/send", send_params("x")).await.0,
        200
    );
}

/// Added latency of message/send through the gateway (ignored by default):
///   cargo test --release --test a2a -- --ignored --nocapture
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn message_send_overhead() {
    let (gw, _) = setup().await;
    let (url, _) = spawn_agent().await;
    let http = reqwest::Client::new();
    let msg =
        json!({"jsonrpc": "2.0", "id": 1, "method": "message/send", "params": send_params("hi")});
    let n = 3000;
    let (mut d, mut g) = (Vec::with_capacity(n), Vec::with_capacity(n));
    for i in 0..(n + 300) {
        let t = Instant::now();
        http.post(format!("{url}/rpc"))
            .bearer_auth("agent-secret")
            .json(&msg)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let dt = t.elapsed();
        let t = Instant::now();
        gw.post("/a2a/bot", "key-b", msg.clone())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        if i >= 300 {
            d.push(dt);
            g.push(t.elapsed());
        }
    }
    d.sort();
    g.sort();
    let p = |v: &[Duration], q: f64| v[((v.len() - 1) as f64 * q) as usize];
    println!(
        "a2a message/send direct p50 {:?} p99 {:?}; gateway p50 {:?} p99 {:?}; added p50 {:?} p99 {:?}",
        p(&d, 0.5),
        p(&d, 0.99),
        p(&g, 0.5),
        p(&g, 0.99),
        p(&g, 0.5).saturating_sub(p(&d, 0.5)),
        p(&g, 0.99).saturating_sub(p(&d, 0.99))
    );
}
