#![allow(dead_code)]
//! Mock OpenAI / Anthropic upstreams and helpers to run the gateway in-process.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use parking_lot::Mutex;
use serde_json::{Value, json};

use kaproxy::config::Config;
use kaproxy::runtime::Runtime;
use kaproxy::server::{AppState, router};
use kaproxy::sse::{SseEvent, SseParser};

#[derive(Clone, Debug)]
pub enum Behavior {
    Ok,
    /// Respond OK after a delay (before headers).
    Delay(Duration),
    Status(u16, Option<u64>),
    /// Never send the first byte.
    Stall,
    /// Stream one chunk, then drop the connection.
    BreakMidStream,
}

pub struct Mock {
    pub url: String,
    pub hits: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
    pub behavior: Arc<Mutex<Behavior>>,
}

impl Mock {
    pub fn hits(&self) -> usize {
        self.hits.lock().len()
    }
    pub fn last_body(&self) -> Value {
        self.hits.lock().last().unwrap().1.clone()
    }
    pub fn last_headers(&self) -> HeaderMap {
        self.hits.lock().last().unwrap().0.clone()
    }
    pub fn set(&self, b: Behavior) {
        *self.behavior.lock() = b;
    }
}

#[derive(Clone)]
struct MockState {
    anthropic: bool,
    hits: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
    behavior: Arc<Mutex<Behavior>>,
}

pub async fn spawn(router: Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    format!("http://{addr}")
}

pub async fn mock(anthropic: bool, behavior: Behavior) -> Mock {
    let st = MockState {
        anthropic,
        hits: Default::default(),
        behavior: Arc::new(Mutex::new(behavior)),
    };
    let path = if anthropic {
        "/v1/messages"
    } else {
        "/v1/chat/completions"
    };
    let r = Router::new()
        .route(path, post(mock_handler))
        .with_state(st.clone());
    Mock {
        url: spawn(r).await,
        hits: st.hits,
        behavior: st.behavior,
    }
}

/// Split frames into small pieces so the gateway's SSE parser sees partial events.
fn chunked(frames: Vec<String>) -> Body {
    let mut pieces: Vec<Result<Bytes, std::io::Error>> = Vec::new();
    for f in frames {
        let b = f.into_bytes();
        let mid = b.len() / 2;
        pieces.push(Ok(Bytes::copy_from_slice(&b[..mid])));
        pieces.push(Ok(Bytes::copy_from_slice(&b[mid..])));
    }
    Body::from_stream(futures::stream::iter(pieces))
}

fn sse(event: Option<&str>, data: &Value) -> String {
    match event {
        Some(e) => format!("event: {e}\ndata: {data}\n\n"),
        None => format!("data: {data}\n\n"),
    }
}

async fn mock_handler(State(st): State<MockState>, headers: HeaderMap, body: Bytes) -> Response {
    let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    st.hits.lock().push((headers, v.clone()));
    let behavior = st.behavior.lock().clone();
    match behavior {
        Behavior::Status(code, ra) => {
            let mut r = (
                StatusCode::from_u16(code).unwrap(),
                axum::Json(json!({"error": {"type": "mock_error", "message": format!("mock status {code}")}})),
            )
                .into_response();
            if let Some(s) = ra {
                r.headers_mut().insert("retry-after", s.into());
            }
            return r;
        }
        Behavior::Stall => {
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
        Behavior::Delay(d) => tokio::time::sleep(d).await,
        _ => {}
    }
    let model = v["model"].as_str().unwrap_or("").to_string();
    let stream = v["stream"].as_bool().unwrap_or(false);
    let tools = v.get("tools").is_some();

    if matches!(behavior, Behavior::BreakMidStream) {
        let first = if st.anthropic {
            sse(
                Some("message_start"),
                &json!({"type": "message_start", "message": {"id": "msg_1", "model": model, "usage": {"input_tokens": 3, "output_tokens": 0}}}),
            )
        } else {
            sse(
                None,
                &json!({"id": "c1", "model": model, "choices": [{"index": 0, "delta": {"content": "Hel"}}]}),
            )
        };
        let s = async_stream::stream! {
            yield Ok::<_, std::io::Error>(Bytes::from(first));
            tokio::time::sleep(Duration::from_millis(50)).await;
            yield Err(std::io::Error::other("boom"));
        };
        return Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from_stream(s))
            .unwrap();
    }

    let mut rl = HeaderMap::new();
    if st.anthropic {
        rl.insert(
            "anthropic-ratelimit-tokens-remaining",
            "90000".parse().unwrap(),
        );
        rl.insert(
            "anthropic-ratelimit-tokens-limit",
            "100000".parse().unwrap(),
        );
    } else {
        rl.insert("x-ratelimit-remaining-tokens", "90000".parse().unwrap());
        rl.insert("x-ratelimit-limit-tokens", "100000".parse().unwrap());
    }

    let resp = match (st.anthropic, stream) {
        (false, false) => {
            let mut msg = json!({"role": "assistant", "content": "Hello world"});
            if tools {
                msg = json!({"role": "assistant", "content": null, "tool_calls": [{"id": "call_1", "type": "function", "function": {"name": "get_weather", "arguments": "{\"city\":\"Paris\"}"}}]});
            }
            axum::Json(json!({
                "id": "chatcmpl-1", "object": "chat.completion", "model": model,
                "choices": [{"index": 0, "message": msg, "finish_reason": if tools {"tool_calls"} else {"stop"}}],
                "usage": {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13, "prompt_tokens_details": {"cached_tokens": 4}}
            }))
            .into_response()
        }
        (true, false) => {
            let mut content = vec![json!({"type": "text", "text": "Hello world"})];
            if tools {
                content.push(json!({"type": "tool_use", "id": "toolu_1", "name": "get_weather", "input": {"city": "Paris"}}));
            }
            axum::Json(json!({
                "id": "msg_1", "type": "message", "role": "assistant", "model": model, "content": content,
                "stop_reason": if tools {"tool_use"} else {"end_turn"}, "stop_sequence": null,
                "usage": {"input_tokens": 20, "output_tokens": 5, "cache_read_input_tokens": 0}
            }))
            .into_response()
        }
        (false, true) => {
            let c = |delta: Value, fr: Value| {
                sse(
                    None,
                    &json!({"id": "chatcmpl-1", "object": "chat.completion.chunk", "model": model, "choices": [{"index": 0, "delta": delta, "finish_reason": fr}]}),
                )
            };
            let mut frames = vec![c(json!({"role": "assistant", "content": ""}), Value::Null)];
            if tools {
                frames.push(c(json!({"tool_calls": [{"index": 0, "id": "call_1", "type": "function", "function": {"name": "get_weather", "arguments": ""}}]}), Value::Null));
                frames.push(c(
                    json!({"tool_calls": [{"index": 0, "function": {"arguments": "{\"city\":"}}]}),
                    Value::Null,
                ));
                frames.push(c(
                    json!({"tool_calls": [{"index": 0, "function": {"arguments": "\"Paris\"}"}}]}),
                    Value::Null,
                ));
                frames.push(c(json!({}), json!("tool_calls")));
            } else {
                frames.push(c(json!({"content": "Hello"}), Value::Null));
                frames.push(c(json!({"content": " world"}), Value::Null));
                frames.push(c(json!({}), json!("stop")));
            }
            if v["stream_options"]["include_usage"] == true {
                frames.push(sse(None, &json!({"id": "chatcmpl-1", "object": "chat.completion.chunk", "model": model, "choices": [], "usage": {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}})));
            }
            frames.push("data: [DONE]\n\n".into());
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(chunked(frames))
                .unwrap()
        }
        (true, true) => {
            let mut frames = vec![
                sse(
                    Some("message_start"),
                    &json!({"type": "message_start", "message": {"id": "msg_1", "type": "message", "role": "assistant", "model": model, "content": [], "stop_reason": null, "usage": {"input_tokens": 20, "output_tokens": 1}}}),
                ),
                sse(
                    Some("content_block_start"),
                    &json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                ),
                sse(Some("ping"), &json!({"type": "ping"})),
                sse(
                    Some("content_block_delta"),
                    &json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hello"}}),
                ),
                sse(
                    Some("content_block_delta"),
                    &json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": " world"}}),
                ),
                sse(
                    Some("content_block_stop"),
                    &json!({"type": "content_block_stop", "index": 0}),
                ),
            ];
            if tools {
                frames.push(sse(Some("content_block_start"), &json!({"type": "content_block_start", "index": 1, "content_block": {"type": "tool_use", "id": "toolu_1", "name": "get_weather", "input": {}}})));
                frames.push(sse(Some("content_block_delta"), &json!({"type": "content_block_delta", "index": 1, "delta": {"type": "input_json_delta", "partial_json": "{\"city\":"}})));
                frames.push(sse(Some("content_block_delta"), &json!({"type": "content_block_delta", "index": 1, "delta": {"type": "input_json_delta", "partial_json": "\"Paris\"}"}})));
                frames.push(sse(
                    Some("content_block_stop"),
                    &json!({"type": "content_block_stop", "index": 1}),
                ));
            }
            frames.push(sse(Some("message_delta"), &json!({"type": "message_delta", "delta": {"stop_reason": if tools {"tool_use"} else {"end_turn"}}, "usage": {"output_tokens": 5}})));
            frames.push(sse(Some("message_stop"), &json!({"type": "message_stop"})));
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(chunked(frames))
                .unwrap()
        }
    };
    let mut resp = resp;
    resp.headers_mut().extend(rl);
    resp
}

pub struct Gateway {
    pub url: String,
    pub state: Arc<AppState>,
    pub http: reqwest::Client,
}

pub async fn gateway(yaml: &str) -> Gateway {
    let cfg = Config::parse(yaml).unwrap();
    let state = AppState::new(Runtime::build(&cfg).unwrap());
    let url = spawn(router(state.clone())).await;
    Gateway {
        url,
        state,
        http: reqwest::Client::new(),
    }
}

impl Gateway {
    pub fn post(&self, path: &str, key: &str, body: Value) -> reqwest::RequestBuilder {
        self.http
            .post(format!("{}{}", self.url, path))
            .bearer_auth(key)
            .json(&body)
    }
}

pub async fn sse_events(resp: reqwest::Response) -> Vec<SseEvent> {
    let bytes = resp.bytes().await.unwrap();
    let mut p = SseParser::new();
    let mut ev = p.feed(&bytes);
    ev.extend(p.finish());
    ev
}
