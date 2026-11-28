//! Phase 2 QoS: dollar budgets, degradation, adaptive limits and hedging.

mod common;

use std::time::{Duration, Instant};

use common::*;
use serde_json::{Value, json};

const KEY: &str = "test-key";

fn body() -> Value {
    json!({"model": "chat", "messages": [{"role": "user", "content": "hi"}]})
}

fn yaml(providers: &str, models: &str, app_limits: &str) -> String {
    format!(
        "providers:\n{providers}models:\n{models}tenants:\n  - id: acme\n    apps:\n      - id: bot\n        class: interactive\n        limits: {{ {app_limits} }}\n        keys: [{{ id: k1, key: {KEY} }}]\n"
    )
}

fn provider(name: &str, url: &str) -> String {
    format!("  {name}: {{ kind: openai, base_url: \"{url}\", timeouts: {{ ttft_ms: 2000 }} }}\n")
}

#[tokio::test]
async fn over_budget_degrades_to_cheaper_alias() {
    let pricey = mock(false, Behavior::Ok).await;
    let cheap = mock(false, Behavior::Ok).await;
    let providers = provider("a", &pricey.url) + &provider("b", &cheap.url);
    let models = "  chat:\n    degrade_to: cheap\n    targets: [{ provider: a, model: big, price: { input_per_mtok: 1000, output_per_mtok: 1000 } }]\n  cheap:\n    targets: [{ provider: b, model: small, price: { input_per_mtok: 0.1, output_per_mtok: 0.4 } }]\n";
    let gw = gateway(&yaml(&providers, models, "usd_per_day: 0.5")).await;
    let r = gw
        .post("/v1/chat/completions", KEY, body())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-kaproxy-degraded"], "chat -> cheap");
    assert_eq!(r.headers()["x-kaproxy-target"], "b/small");
    assert_eq!(pricey.hits(), 0);
}

#[tokio::test]
async fn over_budget_without_degrade_is_429() {
    let up = mock(false, Behavior::Ok).await;
    let models = "  chat:\n    targets: [{ provider: a, model: big, price: { input_per_mtok: 1000, output_per_mtok: 1000 } }]\n";
    let gw = gateway(&yaml(&provider("a", &up.url), models, "usd_per_day: 0.5")).await;
    let r = gw
        .post("/v1/chat/completions", KEY, body())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 429);
    let v: Value = r.json().await.unwrap();
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("dollar budget")
    );
}

#[tokio::test]
async fn actual_cost_is_settled_not_the_estimate() {
    // Estimate: ~1030 tokens at $100/Mtok ≈ $0.10. Actual: 13 tokens ≈ $0.0013.
    // With a $0.15 budget, a second request only fits if the first was refunded.
    let up = mock(false, Behavior::Ok).await;
    let models = "  chat:\n    targets: [{ provider: a, model: m, price: { input_per_mtok: 100, output_per_mtok: 100 } }]\n";
    let gw = gateway(&yaml(&provider("a", &up.url), models, "usd_per_day: 0.15")).await;
    for _ in 0..3 {
        let r = gw
            .post("/v1/chat/completions", KEY, body())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }
}

#[tokio::test]
async fn saturated_pool_degrades_instead_of_queueing() {
    let slow = mock(false, Behavior::Delay(Duration::from_millis(300))).await;
    let other = mock(false, Behavior::Ok).await;
    let providers = provider("a", &slow.url) + &provider("b", &other.url);
    let models = "  chat:\n    max_inflight: 1\n    degrade_to: spare\n    degrade_on: [saturated]\n    targets: [{ provider: a, model: main }]\n  spare:\n    targets: [{ provider: b, model: spare }]\n";
    let gw = std::sync::Arc::new(gateway(&yaml(&providers, models, "")).await);
    let g2 = gw.clone();
    let hold = tokio::spawn(async move {
        g2.post("/v1/chat/completions", KEY, body())
            .send()
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let t = Instant::now();
    let r = gw
        .post("/v1/chat/completions", KEY, body())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-kaproxy-degraded"], "chat -> spare");
    assert!(
        t.elapsed() < Duration::from_millis(200),
        "should not have queued"
    );
    assert_eq!(hold.await.unwrap().headers()["x-kaproxy-target"], "a/main");
}

#[tokio::test]
async fn hedging_races_a_second_target() {
    let slow = mock(false, Behavior::Delay(Duration::from_millis(600))).await;
    let fast = mock(false, Behavior::Ok).await;
    let providers = provider("a", &slow.url) + &provider("b", &fast.url);
    let models = "  chat:\n    hedge_after_ms: 50\n    targets:\n      - { provider: a, model: slow }\n      - { provider: b, model: fast, tier: 1 }\n";
    let gw = gateway(&yaml(&providers, models, "")).await;
    let t = Instant::now();
    let r = gw
        .post("/v1/chat/completions", KEY, body())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-kaproxy-target"], "b/fast");
    assert!(t.elapsed() < Duration::from_millis(400));
    assert_eq!(slow.hits(), 1);
    // Non-interactive requests never hedge.
    let r = gw
        .post("/v1/chat/completions", KEY, body())
        .header("x-kaproxy-class", "batch")
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-target"], "a/slow");
}

#[tokio::test]
async fn adaptive_limit_backs_off_on_429() {
    let up = mock(false, Behavior::Status(429, None)).await;
    let models = "  chat:\n    max_inflight: 10\n    adaptive: { min: 1, max: 20 }\n    targets: [{ provider: a, model: m }]\n";
    let gw = gateway(&yaml(&provider("a", &up.url), models, "")).await;
    let limit = || {
        gw.state.runtime.load().pools["chat"]
            .scheduler
            .as_ref()
            .unwrap()
            .limit()
    };
    assert_eq!(limit(), 10);
    let r = gw
        .post("/v1/chat/completions", KEY, body())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 429);
    assert_eq!(limit(), 7);
    up.set(Behavior::Ok);
    for _ in 0..30 {
        gw.post("/v1/chat/completions", KEY, body())
            .send()
            .await
            .unwrap();
    }
    assert!(limit() >= 9, "limit recovered to {}", limit());
}
