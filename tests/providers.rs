//! Providers end to end: Gemini (both directions), Azure OpenAI, Bedrock (SigV4 + event
//! stream), and same-family passthrough endpoints (embeddings, responses, count_tokens).

mod common;

use std::sync::Arc;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Path, RawQuery, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use base64::Engine;
use common::*;
use parking_lot::Mutex;
use serde_json::{Value, json};

type Hits = Arc<Mutex<Vec<(String, HeaderMap, Value)>>>;

const KEY: &str = "test-key";

fn sse_body(frames: Vec<String>) -> Response {
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from(frames.concat()))
        .unwrap()
}

async fn record(hits: &Hits, path: String, headers: HeaderMap, body: &Bytes) -> Value {
    let v: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    hits.lock().push((path, headers, v.clone()));
    v
}

async fn gemini_mock() -> (String, Hits) {
    let hits: Hits = Default::default();
    let r = Router::new()
        .route(
            "/v1beta/models/{*rest}",
            post(|State(h): State<Hits>, Path(rest): Path<String>, RawQuery(q): RawQuery, headers: HeaderMap, body: Bytes| async move {
                record(&h, format!("{rest}?{}", q.unwrap_or_default()), headers, &body).await;
                if rest.ends_with(":streamGenerateContent") {
                    let c = |v: Value| format!("data: {v}\r\n\r\n");
                    sse_body(vec![
                        c(json!({"candidates": [{"content": {"role": "model", "parts": [{"text": "Hel"}]}}], "modelVersion": "g"})),
                        c(json!({"candidates": [{"content": {"role": "model", "parts": [{"text": "lo"}]}}]})),
                        c(json!({"candidates": [{"content": {"role": "model", "parts": [{"text": ""}]}, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 2}})),
                    ])
                } else {
                    axum::Json(json!({
                        "candidates": [{"content": {"role": "model", "parts": [{"text": "Hello"}]}, "finishReason": "STOP"}],
                        "usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 2}, "modelVersion": "g"
                    }))
                    .into_response()
                }
            }),
        )
        .with_state(hits.clone());
    (spawn(r).await, hits)
}

/// OpenAI-compatible mock for Azure paths and passthrough endpoints.
async fn openai_extra_mock() -> (String, Hits) {
    let hits: Hits = Default::default();
    let r = Router::new()
        .route(
            "/openai/deployments/{*rest}",
            post(|State(h): State<Hits>, Path(rest): Path<String>, RawQuery(q): RawQuery, headers: HeaderMap, body: Bytes| async move {
                record(&h, format!("{rest}?{}", q.unwrap_or_default()), headers, &body).await;
                axum::Json(json!({"id": "c", "object": "chat.completion", "model": "dep",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "from azure"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}}))
            }),
        )
        .route(
            "/v1/embeddings",
            post(|State(h): State<Hits>, headers: HeaderMap, body: Bytes| async move {
                let v = record(&h, "embeddings".into(), headers, &body).await;
                axum::Json(json!({"object": "list", "model": v["model"], "data": [{"object": "embedding", "index": 0, "embedding": [0.1, 0.2]}],
                    "usage": {"prompt_tokens": 4, "total_tokens": 4}}))
            }),
        )
        .route(
            "/v1/responses",
            post(|State(h): State<Hits>, headers: HeaderMap, body: Bytes| async move {
                record(&h, "responses".into(), headers, &body).await;
                let e = |name: &str, v: Value| format!("event: {name}\ndata: {v}\n\n");
                sse_body(vec![
                    e("response.created", json!({"type": "response.created", "response": {"id": "resp_1"}})),
                    e("response.output_text.delta", json!({"type": "response.output_text.delta", "delta": "Hi"})),
                    e("response.completed", json!({"type": "response.completed", "response": {"id": "resp_1", "usage": {"input_tokens": 5, "output_tokens": 1}}})),
                ])
            }),
        )
        .with_state(hits.clone());
    (spawn(r).await, hits)
}

async fn bedrock_mock() -> (String, Hits) {
    let hits: Hits = Default::default();
    let r = Router::new()
        .route(
            "/model/{*rest}",
            post(|State(h): State<Hits>, Path(rest): Path<String>, headers: HeaderMap, body: Bytes| async move {
                record(&h, rest.clone(), headers, &body).await;
                if rest.ends_with("/invoke-with-response-stream") {
                    let events = [
                        json!({"type": "message_start", "message": {"id": "msg_b", "type": "message", "role": "assistant", "model": "claude", "content": [], "usage": {"input_tokens": 9, "output_tokens": 1}}}),
                        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "from bedrock"}}),
                        json!({"type": "content_block_stop", "index": 0}),
                        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 3}}),
                        json!({"type": "message_stop"}),
                    ];
                    let mut out = Vec::new();
                    for e in events {
                        let payload = json!({"bytes": base64::engine::general_purpose::STANDARD.encode(e.to_string())}).to_string();
                        out.extend(kaproxy::aws::encode_frame(&[(":message-type", "event"), (":event-type", "chunk")], payload.as_bytes()));
                    }
                    // Deliver in odd-sized pieces to exercise the frame parser.
                    let pieces: Vec<Result<Bytes, std::io::Error>> = out.chunks(37).map(|c| Ok(Bytes::copy_from_slice(c))).collect();
                    Response::builder()
                        .header("content-type", "application/vnd.amazon.eventstream")
                        .body(Body::from_stream(futures::stream::iter(pieces)))
                        .unwrap()
                } else {
                    axum::Json(json!({"id": "msg_b", "type": "message", "role": "assistant", "model": "claude",
                        "content": [{"type": "text", "text": "from bedrock"}], "stop_reason": "end_turn",
                        "usage": {"input_tokens": 9, "output_tokens": 3}}))
                    .into_response()
                }
            }),
        )
        .with_state(hits.clone());
    (spawn(r).await, hits)
}

fn cfg(providers: &str, targets: &str) -> String {
    format!(
        "providers:\n{providers}models:\n  chat:\n    targets:\n{targets}tenants:\n  - id: t\n    apps:\n      - id: a\n        keys: [{{ id: k, key: {KEY} }}]\n"
    )
}

fn chat(stream: bool) -> Value {
    json!({"model": "chat", "stream": stream, "messages": [{"role": "system", "content": "sys"}, {"role": "user", "content": "hi"}]})
}

#[tokio::test]
async fn openai_client_to_gemini_upstream() {
    let (url, hits) = gemini_mock().await;
    let gw = gateway(&cfg(
        &format!("  g: {{ kind: gemini, base_url: \"{url}\", api_key: gkey }}\n"),
        "      - { provider: g, model: gemini-x }\n",
    ))
    .await;
    let v: Value = gw
        .post("/v1/chat/completions", KEY, chat(false))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["choices"][0]["message"]["content"], "Hello");
    assert_eq!(v["usage"]["prompt_tokens"], 7);
    {
        let h = hits.lock();
        let (path, headers, body) = h.last().unwrap();
        assert_eq!(path, "gemini-x:generateContent?");
        assert_eq!(headers["x-goog-api-key"], "gkey");
        assert_eq!(body["systemInstruction"]["parts"][0]["text"], "sys");
        assert!(body.get("model").is_none());
    }
    let r = gw
        .post("/v1/chat/completions", KEY, chat(true))
        .send()
        .await
        .unwrap();
    let evs = sse_events(r).await;
    let text: String = evs
        .iter()
        .filter(|e| e.data != "[DONE]")
        .filter_map(|e| serde_json::from_str::<Value>(&e.data).ok())
        .filter_map(|c| {
            c["choices"][0]["delta"]["content"]
                .as_str()
                .map(str::to_string)
        })
        .collect();
    assert_eq!(text, "Hello");
    assert_eq!(evs.last().unwrap().data, "[DONE]");
    assert_eq!(
        hits.lock().last().unwrap().0,
        "gemini-x:streamGenerateContent?alt=sse"
    );
}

#[tokio::test]
async fn gemini_client_to_openai_and_gemini_upstreams() {
    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&cfg(
        &format!("  o: {{ kind: openai, base_url: \"{}\" }}\n", up.url),
        "      - { provider: o, model: gpt }\n",
    ))
    .await;
    let body = json!({"systemInstruction": {"parts": [{"text": "sys"}]}, "contents": [{"role": "user", "parts": [{"text": "hi"}]}], "generationConfig": {"maxOutputTokens": 50}});
    let r = gw
        .http
        .post(format!("{}/v1beta/models/chat:generateContent", gw.url))
        .header("x-goog-api-key", KEY)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(
        v["candidates"][0]["content"]["parts"][0]["text"],
        "Hello world"
    );
    assert_eq!(v["usageMetadata"]["promptTokenCount"], 11);
    assert_eq!(up.last_body()["messages"][0]["content"], "sys");
    assert_eq!(up.last_body()["max_completion_tokens"], 50);

    // Streaming, key in the query string as Google SDKs allow.
    let r = gw
        .http
        .post(format!(
            "{}/v1beta/models/chat:streamGenerateContent?alt=sse&key={KEY}",
            gw.url
        ))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let evs = sse_events(r).await;
    let chunks: Vec<Value> = evs
        .iter()
        .map(|e| serde_json::from_str(&e.data).unwrap())
        .collect();
    let text: String = chunks
        .iter()
        .filter_map(|c| {
            c["candidates"][0]["content"]["parts"][0]["text"]
                .as_str()
                .map(str::to_string)
        })
        .collect();
    assert_eq!(text, "Hello world");
    assert_eq!(
        chunks.last().unwrap()["candidates"][0]["finishReason"],
        "STOP"
    );

    // Gemini -> Gemini is passthrough: model and stream are stripped from the body.
    let (gurl, ghits) = gemini_mock().await;
    let gw = gateway(&cfg(
        &format!("  g: {{ kind: gemini, base_url: \"{gurl}\" }}\n"),
        "      - { provider: g, model: gemini-x }\n",
    ))
    .await;
    let r = gw
        .http
        .post(format!("{}/v1beta/models/chat:generateContent", gw.url))
        .header("x-goog-api-key", KEY)
        .json(&body)
        .send()
        .await
        .unwrap();
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["candidates"][0]["content"]["parts"][0]["text"], "Hello");
    let sent = ghits.lock().last().unwrap().2.clone();
    assert!(sent.get("model").is_none() && sent.get("stream").is_none());
    assert_eq!(sent["generationConfig"]["maxOutputTokens"], 50);
}

#[tokio::test]
async fn azure_openai_deployment_urls_and_key_header() {
    let (url, hits) = openai_extra_mock().await;
    let gw = gateway(&cfg(
        &format!("  az: {{ kind: azure_openai, base_url: \"{url}\", api_key: azkey, api_version: 2025-01-01 }}\n"),
        "      - { provider: az, model: gpt4o-prod }\n",
    ))
    .await;
    let v: Value = gw
        .post("/v1/chat/completions", KEY, chat(false))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["choices"][0]["message"]["content"], "from azure");
    let h = hits.lock();
    let (path, headers, _) = h.last().unwrap();
    assert_eq!(path, "gpt4o-prod/chat/completions?api-version=2025-01-01");
    assert_eq!(headers["api-key"], "azkey");
    assert!(headers.get("authorization").is_none());
}

#[tokio::test]
async fn bedrock_signed_invoke_and_event_stream() {
    unsafe {
        std::env::set_var("KAP_T_AKID", "AKIDTEST");
        std::env::set_var("KAP_T_SECRET", "secret");
    }
    let (url, hits) = bedrock_mock().await;
    let gw = gateway(&cfg(
        &format!("  br: {{ kind: bedrock, base_url: \"{url}\", region: eu-central-1, aws_access_key_id_env: KAP_T_AKID, aws_secret_access_key_env: KAP_T_SECRET, aws_session_token_env: KAP_T_NONE }}\n"),
        "      - { provider: br, model: \"anthropic.claude-test-v1:0\" }\n",
    ))
    .await;
    // Anthropic client, streaming: event stream re-framed as SSE.
    let r = gw
        .http
        .post(format!("{}/v1/messages", gw.url))
        .header("x-api-key", KEY)
        .header("anthropic-beta", "tools-2024")
        .json(&json!({"model": "chat", "max_tokens": 20, "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let evs = sse_events(r).await;
    let names: Vec<&str> = evs.iter().filter_map(|e| e.event.as_deref()).collect();
    assert_eq!(names.first(), Some(&"message_start"));
    assert_eq!(names.last(), Some(&"message_stop"));
    assert!(evs.iter().any(|e| e.data.contains("from bedrock")));
    {
        let h = hits.lock();
        let (path, headers, body) = h.last().unwrap();
        assert_eq!(
            path,
            "anthropic.claude-test-v1:0/invoke-with-response-stream"
        );
        let auth = headers["authorization"].to_str().unwrap();
        assert!(
            auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDTEST/"),
            "{auth}"
        );
        assert!(auth.contains("/eu-central-1/bedrock/aws4_request"));
        assert!(headers.contains_key("x-amz-date"));
        assert_eq!(body["anthropic_version"], "bedrock-2023-05-31");
        assert_eq!(body["anthropic_beta"], json!(["tools-2024"]));
        assert!(body.get("model").is_none() && body.get("stream").is_none());
    }
    // OpenAI client, non-streaming: translated.
    let v: Value = gw
        .post("/v1/chat/completions", KEY, chat(false))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["choices"][0]["message"]["content"], "from bedrock");
    assert_eq!(v["usage"]["completion_tokens"], 3);
    // OpenAI client, streaming from Bedrock: translated from the event stream.
    let evs = sse_events(
        gw.post("/v1/chat/completions", KEY, chat(true))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert!(evs.iter().any(|e| e.data.contains("from bedrock")));
    assert_eq!(evs.last().unwrap().data, "[DONE]");
}

#[tokio::test]
async fn passthrough_endpoints_use_same_family_targets() {
    let (url, hits) = openai_extra_mock().await;
    let anth = mock(true, Behavior::Ok).await;
    let gw = gateway(&cfg(
        &format!("  a: {{ kind: anthropic, base_url: \"{}\" }}\n  o: {{ kind: openai, base_url: \"{url}\", api_key: okey }}\n", anth.url),
        "      - { provider: a, model: claude }\n      - { provider: o, model: text-embed, tier: 1 }\n",
    ))
    .await;
    // Embeddings skip the Anthropic primary and go straight to the OpenAI target.
    let r = gw
        .post(
            "/v1/embeddings",
            KEY,
            json!({"model": "chat", "input": "hello"}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-kaproxy-attempts"], "1");
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["data"][0]["embedding"][1], 0.2);
    assert_eq!(hits.lock().last().unwrap().2["model"], "text-embed");
    assert_eq!(anth.hits(), 0);

    // Responses API streams through untouched (no injected stream_options).
    let r = gw
        .post(
            "/v1/responses",
            KEY,
            json!({"model": "chat", "input": "hi", "stream": true}),
        )
        .send()
        .await
        .unwrap();
    let evs = sse_events(r).await;
    assert_eq!(
        evs.last().unwrap().event.as_deref(),
        Some("response.completed")
    );
    assert!(
        hits.lock()
            .last()
            .unwrap()
            .2
            .get("stream_options")
            .is_none()
    );

    // count_tokens goes to the Anthropic target only.
    let gw2 = gateway(&cfg(
        &format!("  o: {{ kind: openai, base_url: \"{url}\" }}\n"),
        "      - { provider: o, model: x }\n",
    ))
    .await;
    let r = gw2
        .post(
            "/v1/messages/count_tokens",
            KEY,
            json!({"model": "chat", "messages": []}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400, "no Anthropic target");
}

#[test]
fn generic_usage_reads_both_shapes() {
    use kaproxy::server::generic_usage;
    let u = generic_usage(&json!({"usage": {"prompt_tokens": 3, "completion_tokens": 4}}));
    assert_eq!((u.input_tokens, u.output_tokens), (3, 4));
    let u = generic_usage(
        &json!({"type": "response.completed", "response": {"usage": {"input_tokens": 5, "output_tokens": 6, "input_tokens_details": {"cached_tokens": 2}}}}),
    );
    assert_eq!(
        (u.input_tokens, u.output_tokens, u.cached_input_tokens),
        (5, 6, 2)
    );
}
