//! Vertex AI end to end: Gemini and Anthropic publishers, service-account JWT grant,
//! gcloud user credentials, the metadata server, express mode, token caching, and failover
//! when the token endpoint is down.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use common::*;
use parking_lot::Mutex;
use serde_json::{Value, json};

const KEY: &str = "test-key";
const PRIV: &str = include_str!("fixtures/vertex_test_key.pem");
const PUB: &str = include_str!("fixtures/vertex_test_key.pub.pem");

type Hits = Arc<Mutex<Vec<(String, HeaderMap, Value)>>>;

#[derive(Clone, Default)]
struct Mock {
    hits: Hits,
    /// Token endpoint calls, by form `grant_type` (or `metadata`).
    token_calls: Arc<Mutex<Vec<(String, HeaderMap, String)>>>,
    token_fail: Arc<AtomicUsize>,
}

fn sse_body(frames: Vec<String>) -> Response {
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from(frames.concat()))
        .unwrap()
}

async fn vertex_models(
    State(m): State<Mock>,
    Path((project, location, publisher, rest)): Path<(String, String, String, String)>,
    RawQuery(q): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let path = format!(
        "{project}/{location}/{publisher}/{rest}?{}",
        q.unwrap_or_default()
    );
    m.hits.lock().push((path, headers, v));
    reply(&publisher, &rest)
}

async fn express_models(
    State(m): State<Mock>,
    Path((publisher, rest)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    m.hits
        .lock()
        .push((format!("express/{publisher}/{rest}"), headers, v));
    reply(&publisher, &rest)
}

fn reply(publisher: &str, rest: &str) -> Response {
    let c = |ev: Option<&str>, v: Value| match ev {
        Some(e) => format!("event: {e}\ndata: {v}\n\n"),
        None => format!("data: {v}\r\n\r\n"),
    };
    match (publisher, rest.rsplit(':').next().unwrap_or("")) {
        ("google", "streamGenerateContent") => sse_body(vec![
            c(None, json!({"candidates": [{"content": {"role": "model", "parts": [{"text": "from "}]}}]})),
            c(None, json!({"candidates": [{"content": {"role": "model", "parts": [{"text": "vertex"}]}, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 2}})),
        ]),
        ("google", _) => axum::Json(json!({
            "candidates": [{"content": {"role": "model", "parts": [{"text": "from vertex"}]}, "finishReason": "STOP"}],
            "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 2}
        }))
        .into_response(),
        ("anthropic", "streamRawPredict") => sse_body(vec![
            c(Some("message_start"), json!({"type": "message_start", "message": {"id": "m", "type": "message", "role": "assistant", "model": "claude", "content": [], "usage": {"input_tokens": 4, "output_tokens": 0}}})),
            c(Some("content_block_start"), json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}})),
            c(Some("content_block_delta"), json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "claude on vertex"}})),
            c(Some("content_block_stop"), json!({"type": "content_block_stop", "index": 0})),
            c(Some("message_delta"), json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 3}})),
            c(Some("message_stop"), json!({"type": "message_stop"})),
        ]),
        ("anthropic", _) => axum::Json(json!({
            "id": "m", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "claude on vertex"}], "stop_reason": "end_turn",
            "usage": {"input_tokens": 4, "output_tokens": 3}
        }))
        .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn token(State(m): State<Mock>, headers: HeaderMap, body: String) -> Response {
    let grant = body
        .split('&')
        .find_map(|kv| kv.strip_prefix("grant_type="))
        .unwrap_or("")
        .to_string();
    m.token_calls.lock().push((grant, headers, body));
    if m.token_fail.load(Ordering::Relaxed) > 0 {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(json!({"error": "unavailable"})),
        )
            .into_response();
    }
    axum::Json(
        json!({"access_token": "ya29.test-token", "expires_in": 3599, "token_type": "Bearer"}),
    )
    .into_response()
}

async fn metadata_token(
    State(m): State<Mock>,
    RawQuery(q): RawQuery,
    headers: HeaderMap,
) -> Response {
    m.token_calls
        .lock()
        .push(("metadata".into(), headers, q.unwrap_or_default()));
    axum::Json(json!({"access_token": "ya29.metadata", "expires_in": 3599, "token_type": "Bearer"}))
        .into_response()
}

async fn vertex_mock() -> (String, Mock) {
    let m = Mock::default();
    let r = Router::new()
        .route(
            "/v1/projects/{project}/locations/{location}/publishers/{publisher}/models/{*rest}",
            post(vertex_models),
        )
        .route(
            "/v1/publishers/{publisher}/models/{*rest}",
            post(express_models),
        )
        .route("/token", post(token))
        .route(
            "/computeMetadata/v1/instance/service-accounts/default/token",
            get(metadata_token),
        )
        .with_state(m.clone());
    (spawn(r).await, m)
}

fn cfg(providers: &str, targets: &str) -> String {
    format!(
        "providers:\n{providers}models:\n  chat:\n    targets:\n{targets}tenants:\n  - id: t\n    apps:\n      - id: a\n        keys: [{{ id: k, key: {KEY} }}]\n"
    )
}

fn chat(stream: bool) -> Value {
    json!({"model": "chat", "stream": stream, "messages": [{"role": "system", "content": "sys"}, {"role": "user", "content": "hi"}]})
}

fn write_creds(dir: &tempfile::TempDir, name: &str, v: Value) -> String {
    let p = dir.path().join(name);
    std::fs::write(&p, v.to_string()).unwrap();
    p.to_string_lossy().into_owned()
}

fn service_account(url: &str, email: &str) -> Value {
    json!({
        "type": "service_account",
        "project_id": "sa-project",
        "private_key_id": "kid-1",
        "private_key": PRIV,
        "client_email": email,
        "token_uri": format!("{url}/token"),
    })
}

#[tokio::test]
async fn gemini_on_vertex_with_service_account() {
    let (url, m) = vertex_mock().await;
    let dir = tempfile::tempdir().unwrap();
    let creds = write_creds(
        &dir,
        "sa.json",
        service_account(&url, "gw@sa-project.iam.gserviceaccount.com"),
    );
    let gw = gateway(&cfg(
        &format!("  v: {{ kind: vertex, base_url: \"{url}\", location: europe-west4, credentials_file: \"{creds}\" }}\n"),
        "      - { provider: v, model: gemini-2.5-flash }\n",
    ))
    .await;

    // OpenAI client, non-streaming, translated to generateContent.
    for _ in 0..3 {
        let v: Value = gw
            .post("/v1/chat/completions", KEY, chat(false))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(v["choices"][0]["message"]["content"], "from vertex", "{v}");
        assert_eq!(v["usage"]["prompt_tokens"], 5);
    }
    {
        let h = m.hits.lock();
        let (path, headers, body) = h.last().unwrap();
        // Project comes from the key file when the provider sets none.
        assert_eq!(
            path,
            "sa-project/europe-west4/google/gemini-2.5-flash:generateContent?"
        );
        assert_eq!(headers["authorization"], "Bearer ya29.test-token");
        assert!(body.get("model").is_none());
        assert_eq!(body["systemInstruction"]["parts"][0]["text"], "sys");
    }

    // OpenAI client, streaming.
    let evs = sse_events(
        gw.post("/v1/chat/completions", KEY, chat(true))
            .send()
            .await
            .unwrap(),
    )
    .await;
    let text: String = evs
        .iter()
        .filter_map(|e| serde_json::from_str::<Value>(&e.data).ok())
        .filter_map(|v| {
            v["choices"][0]["delta"]["content"]
                .as_str()
                .map(str::to_string)
        })
        .collect();
    assert_eq!(text, "from vertex");
    assert_eq!(evs.last().unwrap().data, "[DONE]");
    assert_eq!(
        m.hits.lock().last().unwrap().0,
        "sa-project/europe-west4/google/gemini-2.5-flash:streamGenerateContent?alt=sse"
    );

    // Gemini client: same family, passed through with model and stream stripped.
    let r = gw
        .http
        .post(format!("{}/v1beta/models/chat:generateContent", gw.url))
        .header("x-goog-api-key", KEY)
        .json(&json!({"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(
        v["candidates"][0]["content"]["parts"][0]["text"],
        "from vertex"
    );

    // One token fetch for all five requests: the JWT-bearer grant, signed RS256 by the key.
    let calls = m.token_calls.lock();
    assert_eq!(calls.len(), 1, "token must be cached");
    let (grant, _, body) = &calls[0];
    assert_eq!(
        grant,
        "urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer"
    );
    let assertion = body
        .split('&')
        .find_map(|kv| kv.strip_prefix("assertion="))
        .unwrap();
    let mut val = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
    val.set_audience(&[format!("{url}/token")]);
    let tok = jsonwebtoken::decode::<Value>(
        assertion,
        &jsonwebtoken::DecodingKey::from_rsa_pem(PUB.as_bytes()).unwrap(),
        &val,
    )
    .unwrap();
    assert_eq!(tok.header.kid.as_deref(), Some("kid-1"));
    assert_eq!(tok.claims["iss"], "gw@sa-project.iam.gserviceaccount.com");
    assert_eq!(
        tok.claims["scope"],
        "https://www.googleapis.com/auth/cloud-platform"
    );
}

#[tokio::test]
async fn anthropic_on_vertex_with_gcloud_user_credentials() {
    let (url, m) = vertex_mock().await;
    let dir = tempfile::tempdir().unwrap();
    let creds = write_creds(
        &dir,
        "adc.json",
        json!({"type": "authorized_user", "client_id": "cid", "client_secret": "csecret",
               "refresh_token": "rt-1", "token_uri": format!("{url}/token")}),
    );
    let gw = gateway(&cfg(
        &format!("  va: {{ kind: vertex_anthropic, base_url: \"{url}\", project: my-proj, location: global, credentials_file: \"{creds}\" }}\n"),
        "      - { provider: va, model: \"claude-sonnet-4-5@20250929\" }\n",
    ))
    .await;

    // Anthropic client, streaming: passthrough to streamRawPredict.
    let r = gw
        .http
        .post(format!("{}/v1/messages", gw.url))
        .header("x-api-key", KEY)
        .header("anthropic-beta", "context-1m-2025-08-07")
        .json(&json!({"model": "chat", "max_tokens": 20, "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let evs = sse_events(r).await;
    assert_eq!(evs.first().unwrap().event.as_deref(), Some("message_start"));
    assert_eq!(evs.last().unwrap().event.as_deref(), Some("message_stop"));
    assert!(evs.iter().any(|e| e.data.contains("claude on vertex")));
    {
        let h = m.hits.lock();
        let (path, headers, body) = h.last().unwrap();
        assert_eq!(
            path,
            "my-proj/global/anthropic/claude-sonnet-4-5@20250929:streamRawPredict?"
        );
        assert_eq!(headers["authorization"], "Bearer ya29.test-token");
        assert_eq!(headers["anthropic-beta"], "context-1m-2025-08-07");
        assert_eq!(body["anthropic_version"], "vertex-2023-10-16");
        assert_eq!(body["stream"], true);
        assert!(body.get("model").is_none());
    }

    // OpenAI client, non-streaming: translated to rawPredict.
    let v: Value = gw
        .post("/v1/chat/completions", KEY, chat(false))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        v["choices"][0]["message"]["content"], "claude on vertex",
        "{v}"
    );
    assert_eq!(v["usage"]["completion_tokens"], 3);
    assert!(m.hits.lock().last().unwrap().0.ends_with(":rawPredict?"));

    let calls = m.token_calls.lock();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "refresh_token");
    assert!(calls[0].2.contains("refresh_token=rt-1"));
    assert!(calls[0].2.contains("client_secret=csecret"));
}

#[tokio::test]
async fn metadata_server_and_express_mode() {
    let (url, m) = vertex_mock().await;
    let host = url.strip_prefix("http://").unwrap().to_string();
    // The only test in this binary that resolves credentials from the environment.
    unsafe {
        std::env::set_var("GCE_METADATA_HOST", &host);
        std::env::set_var("GOOGLE_APPLICATION_CREDENTIALS", "");
        std::env::set_var("CLOUDSDK_CONFIG", "/nonexistent");
    }
    let gw = gateway(&cfg(
        &format!(
            "  md: {{ kind: vertex, base_url: \"{url}\", project: p, location: us-central1 }}\n  ex: {{ kind: vertex, base_url: \"{url}\", api_key: express-key }}\n"
        ),
        "      - { provider: md, model: gemini-a }\n      - { provider: ex, model: gemini-b, tier: 1 }\n",
    ))
    .await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    {
        let h = m.hits.lock();
        let (path, headers, _) = h.last().unwrap();
        assert_eq!(path, "p/us-central1/google/gemini-a:generateContent?");
        assert_eq!(headers["authorization"], "Bearer ya29.metadata");
    }
    {
        let calls = m.token_calls.lock();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "metadata");
        assert_eq!(calls[0].1["metadata-flavor"], "Google");
        assert!(
            calls[0]
                .2
                .contains("scopes=https://www.googleapis.com/auth/cloud-platform")
        );
    }

    // Express mode: API key header, no project in the path, no OAuth.
    let gw = gateway(&cfg(
        &format!("  ex: {{ kind: vertex, base_url: \"{url}\", api_key: express-key }}\n"),
        "      - { provider: ex, model: gemini-b }\n",
    ))
    .await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let h = m.hits.lock();
    let (path, headers, _) = h.last().unwrap();
    assert_eq!(path, "express/google/gemini-b:generateContent");
    assert_eq!(headers["x-goog-api-key"], "express-key");
    assert!(headers.get("authorization").is_none());
}

#[tokio::test]
async fn token_endpoint_down_fails_over() {
    let (url, m) = vertex_mock().await;
    m.token_fail.store(1, Ordering::Relaxed);
    let dir = tempfile::tempdir().unwrap();
    let creds = write_creds(
        &dir,
        "sa.json",
        service_account(&url, "down@sa-project.iam.gserviceaccount.com"),
    );
    let backup = mock(false, Behavior::Ok).await;
    let gw = gateway(&cfg(
        &format!(
            "  v: {{ kind: vertex, base_url: \"{url}\", project: p, credentials_file: \"{creds}\" }}\n  o: {{ kind: openai, base_url: \"{}\" }}\n",
            backup.url
        ),
        "      - { provider: v, model: gemini-x }\n      - { provider: o, model: gpt, tier: 1 }\n",
    ))
    .await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(backup.hits(), 1);
    assert!(m.hits.lock().is_empty(), "no Vertex call without a token");

    // Only target, token endpoint down: a 502 that names the cause.
    let gw = gateway(&cfg(
        &format!("  v: {{ kind: vertex, base_url: \"{url}\", project: p, credentials_file: \"{creds}\" }}\n"),
        "      - { provider: v, model: gemini-x }\n",
    ))
    .await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 502);
    let v: Value = r.json().await.unwrap();
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("GCP token endpoint returned 503"),
        "{v}"
    );

    // Recovers once the endpoint is back.
    m.token_fail.store(0, Ordering::Relaxed);
    let r = gw
        .post("/v1/chat/completions", KEY, chat(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}

#[test]
fn config_errors() {
    let bad = |p: &str| {
        let cfg =
            kaproxy::config::Config::parse(&cfg(p, "      - { provider: v, model: m }\n")).unwrap();
        kaproxy::runtime::Runtime::build(&cfg)
            .err()
            .unwrap()
            .to_string()
    };
    let e = bad("  v: { kind: vertex_anthropic, api_key: k }\n");
    assert!(e.contains("needs GCP credentials"), "{e}");
    let e = bad("  v: { kind: vertex, credentials_file: /nonexistent/sa.json }\n");
    assert!(e.contains("provider `v`"), "{e}");
}

/// Added latency on the Vertex path with a cached OAuth token (ignored by default):
///   cargo test --release --test vertex -- --ignored --nocapture
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn vertex_overhead() {
    use std::time::{Duration, Instant};
    fn pct(v: &mut [Duration], p: f64) -> Duration {
        v.sort();
        v[((v.len() as f64 - 1.0) * p) as usize]
    }
    let (url, m) = vertex_mock().await;
    let dir = tempfile::tempdir().unwrap();
    let creds = write_creds(
        &dir,
        "sa.json",
        service_account(&url, "bench@sa-project.iam.gserviceaccount.com"),
    );
    let gw = gateway(&format!(
        "providers: {{ v: {{ kind: vertex, base_url: \"{url}\", project: p, location: us-central1, credentials_file: \"{creds}\" }} }}\nmodels: {{ chat: {{ targets: [{{ provider: v, model: g }}] }} }}\ntenants: [{{ id: t, apps: [{{ id: a, limits: {{ tokens_per_min: 1000000000 }}, keys: [{{ id: k, key: bench }}] }}] }}]\n"
    ))
    .await;
    let body = json!({"contents": [{"role": "user", "parts": [{"text": "hi"}]}]});
    let via_url = format!("{}/v1beta/models/chat:generateContent", gw.url);
    let direct_url = format!(
        "{url}/v1/projects/p/locations/us-central1/publishers/google/models/g:generateContent"
    );
    let http = reqwest::Client::new();
    let via = || {
        http.post(&via_url)
            .header("x-goog-api-key", "bench")
            .json(&body)
    };
    let direct = || {
        http.post(&direct_url)
            .bearer_auth("ya29.test-token")
            .json(&body)
    };
    for _ in 0..200 {
        via().send().await.unwrap().bytes().await.unwrap();
        direct().send().await.unwrap().bytes().await.unwrap();
    }
    let n = 3000;
    let (mut d, mut g) = (Vec::with_capacity(n), Vec::with_capacity(n));
    for _ in 0..n {
        let t = Instant::now();
        direct().send().await.unwrap().bytes().await.unwrap();
        d.push(t.elapsed());
        let t = Instant::now();
        let r = via().send().await.unwrap();
        assert_eq!(r.status(), 200);
        r.bytes().await.unwrap();
        g.push(t.elapsed());
    }
    assert_eq!(m.token_calls.lock().len(), 1);
    let (d50, d99) = (pct(&mut d, 0.5), pct(&mut d, 0.99));
    let (g50, g99) = (pct(&mut g, 0.5), pct(&mut g, 0.99));
    println!("direct  p50 {d50:?}  p99 {d99:?}");
    println!("gateway p50 {g50:?}  p99 {g99:?}");
    println!(
        "added   p50 {:?}  p99 {:?}",
        g50.saturating_sub(d50),
        g99.saturating_sub(d99)
    );
}
