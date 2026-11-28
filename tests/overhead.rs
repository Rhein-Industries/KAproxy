//! Overhead benchmark (ignored by default):
//!   cargo test --release --test overhead -- --ignored --nocapture
//! Measures added latency of the passthrough path against an in-process mock upstream.

mod common;

use std::time::{Duration, Instant};

use common::*;
use serde_json::json;

fn pct(v: &mut [Duration], p: f64) -> Duration {
    v.sort();
    v[((v.len() as f64 - 1.0) * p) as usize]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn passthrough_overhead() {
    let up = mock(false, Behavior::Ok).await;
    let yaml = format!(
        "providers: {{ p: {{ kind: openai, base_url: \"{}\" }} }}\nmodels: {{ chat: {{ targets: [{{ provider: p, model: m }}] }} }}\ntenants: [{{ id: t, apps: [{{ id: a, limits: {{ tokens_per_min: 1000000000 }}, keys: [{{ id: k, key: bench }}] }}] }}]\n",
        up.url
    );
    // KAPROXY_BENCH_REDIS=redis://... measures with cluster sync running.
    let yaml = match std::env::var("KAPROXY_BENCH_REDIS") {
        Ok(u) => format!("{yaml}cluster: {{ redis_url: \"{u}\", sync_interval_ms: 20 }}\n"),
        Err(_) => yaml,
    };
    let gw = gateway(&yaml).await;
    if let Some(c) = &kaproxy::config::Config::parse(&yaml).unwrap().cluster {
        kaproxy::cluster::Cluster::new(c)
            .unwrap()
            .spawn(gw.state.clone());
        println!("cluster mode on");
    }
    let body = json!({"model": "chat", "messages": [{"role": "user", "content": "hi"}]});
    let direct_body = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]});
    let http = reqwest::Client::new();
    let n = 3000;
    for _ in 0..200 {
        gw.post("/v1/chat/completions", "bench", body.clone())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        http.post(format!("{}/v1/chat/completions", up.url))
            .json(&direct_body)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
    }
    let (mut direct, mut via) = (Vec::with_capacity(n), Vec::with_capacity(n));
    for _ in 0..n {
        let t = Instant::now();
        http.post(format!("{}/v1/chat/completions", up.url))
            .json(&direct_body)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        direct.push(t.elapsed());
        let t = Instant::now();
        gw.post("/v1/chat/completions", "bench", body.clone())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        via.push(t.elapsed());
    }
    let (d50, d99) = (pct(&mut direct, 0.5), pct(&mut direct, 0.99));
    let (v50, v99) = (pct(&mut via, 0.5), pct(&mut via, 0.99));
    println!("direct  p50 {d50:?}  p99 {d99:?}");
    println!("gateway p50 {v50:?}  p99 {v99:?}");
    println!(
        "added   p50 {:?}  p99 {:?}",
        v50.saturating_sub(d50),
        v99.saturating_sub(d99)
    );
}

/// Total latency of a cache hit (no upstream call), measured end to end from the client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn cache_hit_latency() {
    let up = mock(false, Behavior::Ok).await;
    let yaml = format!(
        "providers: {{ p: {{ kind: openai, base_url: \"{}\" }} }}\nmodels: {{ chat: {{ cache: {{ ttl: 1h }}, targets: [{{ provider: p, model: m }}] }} }}\ntenants: [{{ id: t, apps: [{{ id: a, keys: [{{ id: k, key: bench }}] }}] }}]\n",
        up.url
    );
    let gw = gateway(&yaml).await;
    let body = json!({"model": "chat", "messages": [{"role": "user", "content": "hi"}]});
    for _ in 0..200 {
        gw.post("/v1/chat/completions", "bench", body.clone())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
    }
    let mut v = Vec::with_capacity(3000);
    for _ in 0..3000 {
        let t = Instant::now();
        gw.post("/v1/chat/completions", "bench", body.clone())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        v.push(t.elapsed());
    }
    assert_eq!(up.hits(), 1);
    println!(
        "cache hit p50 {:?}  p99 {:?}",
        pct(&mut v, 0.5),
        pct(&mut v, 0.99)
    );
}

/// Total latency of a semantic hit: exact miss, one embedding call to an in-process mock,
/// index scan, response from memory. A real embedding API adds its own round trip on top.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn semantic_hit_latency() {
    use axum::routing::post;
    let up = mock(false, Behavior::Ok).await;
    let emb = axum::Router::new().route(
        "/v1/embeddings",
        post(|| async {
            let v: Vec<f32> = (0..1536).map(|i| ((i * 7919) % 101) as f32).collect();
            axum::Json(json!({"data": [{"embedding": v}]}))
        }),
    );
    let emb_url = spawn(emb).await;
    let yaml = format!(
        "providers: {{ p: {{ kind: openai, base_url: \"{}\" }}, e: {{ kind: openai, base_url: \"{emb_url}\" }} }}\nmodels: {{ chat: {{ cache: {{ ttl: 1h, semantic: {{ embedding_model: emb }} }}, targets: [{{ provider: p, model: m }}] }}, emb: {{ targets: [{{ provider: e, model: x }}] }} }}\ntenants: [{{ id: t, apps: [{{ id: a, keys: [{{ id: k, key: bench }}] }}] }}]\n",
        up.url
    );
    let gw = gateway(&yaml).await;
    let seed = json!({"model": "chat", "messages": [{"role": "user", "content": "hi"}]});
    gw.post("/v1/chat/completions", "bench", seed)
        .send()
        .await
        .unwrap();
    let body = json!({"model": "chat", "messages": [{"role": "user", "content": "hello"}]});
    let mut v = Vec::with_capacity(3000);
    for i in 0..3200 {
        let t = Instant::now();
        let r = gw
            .post("/v1/chat/completions", "bench", body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.headers()["x-kaproxy-cache"], "semantic");
        r.bytes().await.unwrap();
        if i >= 200 {
            v.push(t.elapsed());
        }
    }
    assert_eq!(up.hits(), 1);
    println!(
        "semantic hit p50 {:?}  p99 {:?}",
        pct(&mut v, 0.5),
        pct(&mut v, 0.99)
    );
}
