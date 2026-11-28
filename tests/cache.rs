//! Exact-match response cache.

mod common;

use common::*;
use serde_json::{Value, json};

const KEY: &str = "k1";

fn cfg(url: &str, extra: &str) -> String {
    format!(
        r#"
providers:
  o: {{ kind: openai, base_url: "{url}" }}
models:
  cached:
    cache: {{ ttl: 1m{extra} }}
    targets: [{{ provider: o, model: gpt }}]
  plain:
    targets: [{{ provider: o, model: gpt }}]
tenants:
  - id: t1
    apps:
      - {{ id: a, keys: [{{ id: k, key: k1 }}] }}
      - {{ id: b, keys: [{{ id: k, key: k2 }}] }}
  - id: t2
    apps:
      - {{ id: c, keys: [{{ id: k, key: k3 }}] }}
"#
    )
}

fn req(model: &str, stream: bool, text: &str) -> Value {
    json!({"model": model, "stream": stream, "messages": [{"role": "user", "content": text}]})
}

#[tokio::test]
async fn repeats_are_served_from_cache_per_tenant() {
    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&cfg(&up.url, "")).await;

    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", false, "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");
    let first: Value = r.json().await.unwrap();
    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", false, "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "hit");
    assert_eq!(r.headers()["x-kaproxy-target"], "o/gpt");
    assert_eq!(r.json::<Value>().await.unwrap(), first);
    assert_eq!(up.hits(), 1);

    // Same tenant, other app: shared. Other tenant: not shared.
    let r = gw
        .post("/v1/chat/completions", "k2", req("cached", false, "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "hit");
    let r = gw
        .post("/v1/chat/completions", "k3", req("cached", false, "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");
    assert_eq!(up.hits(), 2);

    // Different prompt or uncached alias goes upstream.
    gw.post("/v1/chat/completions", KEY, req("cached", false, "other"))
        .send()
        .await
        .unwrap();
    let r = gw
        .post("/v1/chat/completions", KEY, req("plain", false, "hi"))
        .send()
        .await
        .unwrap();
    assert!(r.headers().get("x-kaproxy-cache").is_none());
    assert_eq!(up.hits(), 4);

    // Client controls: refresh skips the read but stores; bypass does neither.
    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", false, "hi"))
        .header("cache-control", "no-cache")
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");
    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", false, "hi"))
        .header("x-kaproxy-cache", "bypass")
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "bypass");
    assert_eq!(up.hits(), 6);

    // The same prompt in the Anthropic shape is a separate entry, translated once.
    let anth = json!({"model": "cached", "max_tokens": 10, "messages": [{"role": "user", "content": "hi"}]});
    for expect in ["miss", "hit"] {
        let r = gw
            .http
            .post(format!("{}/v1/messages", gw.url))
            .header("x-api-key", KEY)
            .json(&anth)
            .send()
            .await
            .unwrap();
        assert_eq!(r.headers()["x-kaproxy-cache"], expect);
        assert_eq!(r.json::<Value>().await.unwrap()["type"], "message");
    }
    assert_eq!(up.hits(), 7);

    // Admin clear empties it.
    gw.state.cache.clear();
    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", false, "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");
}

#[tokio::test]
async fn streams_are_replayed_and_failures_are_not_cached() {
    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&cfg(&up.url, ", scope: app")).await;

    let a = gw
        .post("/v1/chat/completions", KEY, req("cached", true, "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(a.headers()["x-kaproxy-cache"], "miss");
    let a = a.bytes().await.unwrap();
    let b = gw
        .post("/v1/chat/completions", KEY, req("cached", true, "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(b.headers()["x-kaproxy-cache"], "hit");
    assert_eq!(b.headers()["content-type"], "text/event-stream");
    assert_eq!(b.bytes().await.unwrap(), a, "replayed byte for byte");
    assert_eq!(up.hits(), 1);
    // The stream and non-stream forms are separate entries.
    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", false, "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");

    // scope: app means another app in the same tenant does not share.
    let r = gw
        .post("/v1/chat/completions", "k2", req("cached", true, "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");
    r.bytes().await.unwrap();

    // A stream that breaks is not stored.
    up.set(Behavior::BreakMidStream);
    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", true, "broken"))
        .send()
        .await
        .unwrap();
    let _ = r.bytes().await;
    up.set(Behavior::Ok);
    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", true, "broken"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");
    r.bytes().await.unwrap();

    // Upstream errors are not stored either.
    up.set(Behavior::Status(400, None));
    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", false, "bad"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    up.set(Behavior::Ok);
    let r = gw
        .post("/v1/chat/completions", KEY, req("cached", false, "bad"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-kaproxy-cache"], "miss");
}
