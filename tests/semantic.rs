//! Semantic response cache, with a mock embeddings server (bag of words, so rewordings
//! with the same words embed identically and different words score lower).

mod common;

use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use common::*;
use serde_json::{Value, json};

const DIMS: usize = 64;

#[derive(Clone, Default)]
struct Embedder {
    calls: Arc<AtomicUsize>,
    fail: Arc<AtomicBool>,
}

fn bag_of_words(text: &str) -> Vec<f32> {
    let mut v = vec![0.0f32; DIMS];
    for w in text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
    {
        let w = w.to_lowercase();
        let h = w
            .bytes()
            .fold(2166136261u32, |h, b| (h ^ b as u32).wrapping_mul(16777619));
        v[h as usize % DIMS] += 1.0;
    }
    v
}

async fn embed_handler(State(e): State<Embedder>, body: axum::Json<Value>) -> Response {
    e.calls.fetch_add(1, Ordering::SeqCst);
    if e.fail.load(Ordering::SeqCst) {
        return (StatusCode::INTERNAL_SERVER_ERROR, "boom").into_response();
    }
    let text = body["input"].as_str().unwrap_or_default();
    axum::Json(json!({
        "object": "list",
        "data": [{"object": "embedding", "index": 0, "embedding": bag_of_words(text)}],
        "usage": {"prompt_tokens": 3, "total_tokens": 3}
    }))
    .into_response()
}

async fn embedder() -> (String, Embedder) {
    let e = Embedder::default();
    let r = Router::new()
        .route("/v1/embeddings", post(embed_handler))
        .with_state(e.clone());
    (spawn(r).await, e)
}

fn cfg(up: &str, emb: &str, semantic: &str, tail: &str) -> String {
    format!(
        r#"
providers:
  o: {{ kind: openai, base_url: "{up}" }}
  e: {{ kind: openai, base_url: "{emb}" }}
models:
  chat:
    cache: {{ ttl: 1m, semantic: {{ embedding_model: emb{semantic} }} }}
    targets: [{{ provider: o, model: gpt }}]
  emb:
    targets: [{{ provider: e, model: text-embedding-3-small }}]
tenants:
  - id: t1
    apps: [{{ id: a, keys: [{{ id: k, key: k1 }}] }}]
  - id: t2
    apps: [{{ id: b, keys: [{{ id: k, key: k2 }}] }}]
{tail}
"#
    )
}

fn req(text: &str) -> Value {
    json!({"model": "chat", "messages": [
        {"role": "system", "content": "Answer briefly."},
        {"role": "user", "content": text}]})
}

async fn call(gw: &Gateway, key: &str, body: Value) -> (String, Option<String>, Value) {
    let r = gw
        .post("/v1/chat/completions", key, body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let h = r.headers()["x-kaproxy-cache"].to_str().unwrap().to_string();
    let sim = r
        .headers()
        .get("x-kaproxy-cache-similarity")
        .map(|v| v.to_str().unwrap().to_string());
    (h, sim, r.json().await.unwrap())
}

#[tokio::test]
async fn rewordings_hit_and_context_partitions() {
    let up = mock(false, Behavior::Ok).await;
    let (emb_url, emb) = embedder().await;
    let gw = gateway(&cfg(&up.url, &emb_url, "", "")).await;

    let (h, _, first) = call(&gw, "k1", req("What is the capital of France?")).await;
    assert_eq!(h, "miss");
    assert_eq!(emb.calls.load(Ordering::SeqCst), 1);
    let body = up.last_body();
    assert_eq!(body["model"], "gpt");

    // Same words, different spelling: semantic hit, no upstream call.
    let (h, sim, again) = call(&gw, "k1", req("what is the capital of france")).await;
    assert_eq!(h, "semantic");
    assert_eq!(sim.as_deref(), Some("1.0000"));
    assert_eq!(again, first);
    assert_eq!(up.hits(), 1);

    // An exact repeat is answered by the exact cache before any embedding call.
    let n = emb.calls.load(Ordering::SeqCst);
    let (h, _, _) = call(&gw, "k1", req("What is the capital of France?")).await;
    assert_eq!(h, "hit");
    assert_eq!(emb.calls.load(Ordering::SeqCst), n);

    // Different words score below the 0.95 default.
    let (h, _, _) = call(&gw, "k1", req("Tell me the capital of France")).await;
    assert_eq!(h, "miss");
    assert_eq!(up.hits(), 2);

    // Anything but the last user text partitions: system prompt, parameters, tenant.
    let mut b = req("what is the capital of france?");
    b["messages"][0]["content"] = json!("Answer at length.");
    assert_eq!(call(&gw, "k1", b).await.0, "miss");
    let mut b = req("what is the capital of france?");
    b["temperature"] = json!(1.5);
    assert_eq!(call(&gw, "k1", b).await.0, "miss");
    assert_eq!(
        call(&gw, "k2", req("what is the capital of france?"))
            .await
            .0,
        "miss"
    );
    assert_eq!(up.hits(), 5);

    // Client controls apply: refresh skips the lookup, bypass skips everything.
    let r = gw
        .post(
            "/v1/chat/completions",
            "k1",
            req("WHAT is the capital of France"),
        )
        .header("x-kaproxy-cache", "refresh")
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");
    let n = emb.calls.load(Ordering::SeqCst);
    let r = gw
        .post(
            "/v1/chat/completions",
            "k1",
            req("capital of France, what is it"),
        )
        .header("x-kaproxy-cache", "bypass")
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "bypass");
    assert_eq!(emb.calls.load(Ordering::SeqCst), n);
    assert_eq!(up.hits(), 7);

    // Non-text prompts skip the semantic step.
    let img = json!({"model": "chat", "messages": [{"role": "user", "content": [
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]}]});
    assert_eq!(call(&gw, "k1", img).await.0, "miss");
    assert_eq!(emb.calls.load(Ordering::SeqCst), n);
}

#[tokio::test]
async fn threshold_and_streams() {
    let up = mock(false, Behavior::Ok).await;
    let (emb_url, _emb) = embedder().await;
    let gw = gateway(&cfg(&up.url, &emb_url, ", threshold: 0.6", "")).await;

    call(&gw, "k1", req("What is the capital of France?")).await;
    let (h, sim, _) = call(&gw, "k1", req("Tell me the capital of France")).await;
    assert_eq!(h, "semantic");
    let sim: f32 = sim.unwrap().parse().unwrap();
    assert!((0.6..1.0).contains(&sim), "{sim}");

    // Streams are their own partition and replay as a stream.
    let mut s = req("Name the largest planet");
    s["stream"] = json!(true);
    let r = gw
        .post("/v1/chat/completions", "k1", s)
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");
    let first = sse_events(r).await;
    let mut s = req("name the LARGEST planet!");
    s["stream"] = json!(true);
    let r = gw
        .post("/v1/chat/completions", "k1", s)
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "semantic");
    assert_eq!(r.headers()["content-type"], "text/event-stream");
    assert_eq!(sse_events(r).await.len(), first.len());
    let (h, _, _) = call(&gw, "k1", req("name the largest planet")).await;
    assert_eq!(
        h, "miss",
        "a non-streamed request does not hit a streamed entry"
    );
    assert_eq!(up.hits(), 3);
}

#[tokio::test]
async fn embedding_failure_is_a_miss() {
    let up = mock(false, Behavior::Ok).await;
    let (emb_url, emb) = embedder().await;
    emb.fail.store(true, Ordering::SeqCst);
    let gw = gateway(&cfg(&up.url, &emb_url, ", timeout_ms: 200", "")).await;
    let (h, _, _) = call(&gw, "k1", req("hello")).await;
    assert_eq!(h, "miss");
    let (h, _, _) = call(&gw, "k1", req("Hello!")).await;
    assert_eq!(h, "miss");
    assert_eq!(up.hits(), 2);

    // A slow embedder is cut off by timeout_ms and the request still goes through.
    let slow = Router::new().route(
        "/v1/embeddings",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            "late"
        }),
    );
    let slow_url = spawn(slow).await;
    let gw = gateway(&cfg(&up.url, &slow_url, ", timeout_ms: 100", "")).await;
    let t = std::time::Instant::now();
    let (h, _, _) = call(&gw, "k1", req("hello")).await;
    assert_eq!(h, "miss");
    assert!(t.elapsed() < Duration::from_secs(2));
}

#[test]
fn config_validation() {
    let bad = cfg("http://x", "http://y", "", "")
        .replace("embedding_model: emb", "embedding_model: nope");
    assert!(
        format!("{:#}", kaproxy::config::Config::parse(&bad).unwrap_err())
            .contains("embedding_model")
    );
    let bad = cfg("http://x", "http://y", ", threshold: 1.5", "");
    assert!(kaproxy::config::Config::parse(&bad).is_err());
}

// ---------------------------------------------------------------------------------------
// Redis sharing (skipped when redis-server is not installed).

struct Redis {
    child: Child,
    port: u16,
}

impl Drop for Redis {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn redis() -> Option<Redis> {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .ok()?
        .local_addr()
        .ok()?
        .port();
    let child = Command::new("redis-server")
        .args([
            "--port",
            &port.to_string(),
            "--save",
            "",
            "--appendonly",
            "no",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    for _ in 0..100 {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return Some(Redis { child, port });
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    None
}

async fn node(y: &str) -> Gateway {
    let gw = gateway(y).await;
    let c = kaproxy::config::Config::parse(y).unwrap();
    kaproxy::semantic::Share::new(c.cache.semantic.redis.as_ref().unwrap(), c.cluster.as_ref())
        .unwrap()
        .spawn(&gw.state.semantic);
    gw
}

#[tokio::test]
async fn instances_share_entries_through_redis() {
    let Some(r) = redis() else {
        eprintln!("redis-server not installed; skipping");
        return;
    };
    let up = mock(false, Behavior::Ok).await;
    let (emb_url, _emb) = embedder().await;
    let tail = format!(
        "cache: {{ semantic: {{ redis: {{ redis_url: \"redis://127.0.0.1:{}\", prefix: \"t{}\" }} }} }}",
        r.port, r.port
    );
    let y = cfg(&up.url, &emb_url, "", &tail);
    let a = node(&y).await;
    let b = node(&y).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (h, _, first) = call(&a, "k1", req("How many legs does a spider have?")).await;
    assert_eq!(h, "miss");
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Instance b never saw the request, but has the vector from the shared log and fetches
    // the body from Redis.
    let (h, _, got) = call(&b, "k1", req("how many legs does a spider have")).await;
    assert_eq!(h, "semantic");
    assert_eq!(got, first);
    assert_eq!(up.hits(), 1);

    // A new instance replays the log on startup.
    let c = node(&y).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (h, _, _) = call(&c, "k1", req("How many LEGS does a spider have")).await;
    assert_eq!(h, "semantic");
    assert_eq!(up.hits(), 1);
    let st = c.state.semantic.status();
    assert_eq!(st["redis"]["connected"], true);
    assert!(st["entries"].as_u64().unwrap() >= 1);
}
