//! OpenTelemetry: client trace context is continued, propagated upstream, and spans are
//! exported over OTLP/HTTP. Separate binary because it installs a global subscriber.

mod common;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::routing::post;
use common::*;
use parking_lot::Mutex;
use serde_json::json;

const TRACE: &str = "0af7651916cd43dd8448eb211c80319c";

#[tokio::test]
async fn traces_continue_client_context_and_export() {
    let got: Arc<Mutex<Vec<Bytes>>> = Default::default();
    let collector = spawn(
        Router::new()
            .route(
                "/v1/traces",
                post(
                    |State(g): State<Arc<Mutex<Vec<Bytes>>>>, b: Bytes| async move {
                        g.lock().push(b);
                        ""
                    },
                ),
            )
            .with_state(got.clone()),
    )
    .await;
    let tcfg = kaproxy::config::TelemetryConfig {
        otlp_endpoint: Some(collector),
        service_name: "kaproxy-test".into(),
        sample_ratio: 0.0, // only the client's sampled parent keeps this trace
    };
    let guard = kaproxy::telemetry::init(kaproxy::telemetry::provider(Some(&tcfg)).unwrap());
    assert!(kaproxy::telemetry::enabled());

    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&format!(
        "providers:\n  o: {{ kind: openai, base_url: \"{}\" }}\nmodels:\n  m:\n    targets: [{{ provider: o, model: gpt }}]\ntenants:\n  - id: t\n    apps:\n      - {{ id: a, keys: [{{ id: k, key: k1 }}] }}\n",
        up.url
    ))
    .await;
    let r = gw
        .post(
            "/v1/chat/completions",
            "k1",
            json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]}),
        )
        .header("traceparent", format!("00-{TRACE}-b7ad6b7169203331-01"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let tp = up.last_headers()["traceparent"]
        .to_str()
        .unwrap()
        .to_string();
    assert!(tp.starts_with(&format!("00-{TRACE}-")), "{tp}");
    assert!(
        !tp.contains("b7ad6b7169203331"),
        "upstream gets the gateway's own span id"
    );

    let guard = tokio::task::spawn_blocking(move || {
        guard.flush();
        guard
    })
    .await
    .unwrap();
    let mut body = Vec::new();
    for _ in 0..50 {
        body = got.lock().concat();
        if !body.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let trace = hex::decode(TRACE).unwrap();
    let has = |needle: &[u8]| body.windows(needle.len()).any(|w| w == needle);
    assert!(has(&trace), "exported spans carry the client's trace id");
    for s in [
        "chat gpt",
        "gen_ai.usage.input_tokens",
        "kaproxy.queue_ms",
        "gen_ai.request.model",
        "gen_ai.provider.name",
        "gen_ai.usage.input_tokens",
        "kaproxy-test",
        "o/gpt",
    ] {
        assert!(has(s.as_bytes()), "missing {s}");
    }
    assert!(!has(b"hi\""), "prompt text is never exported");
    tokio::task::spawn_blocking(move || drop(guard))
        .await
        .unwrap();
}
