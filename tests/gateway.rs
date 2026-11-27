//! End-to-end tests: real HTTP through the gateway to mock OpenAI and Anthropic upstreams.

mod common;

use std::time::{Duration, Instant};

use common::*;
use serde_json::{Value, json};

const KEY: &str = "test-key";

fn cfg(models: &str, extra_app: &str) -> String {
    format!(
        r#"
providers: {{}}
models:
{models}
tenants:
  - id: acme
    apps:
      - id: bot
        class: interactive
        keys: [{{ id: k1, key: {KEY} }}]
{extra_app}
"#
    )
}

/// Build a config with providers pointing at mocks. `targets` = (provider kind, url, tier, extra).
fn config_for(targets: &[(&str, &str, u32)], model_extra: &str, extra_app: &str) -> String {
    let mut providers = String::new();
    let mut tlist = String::new();
    for (i, (kind, url, tier)) in targets.iter().enumerate() {
        providers.push_str(&format!(
            "  p{i}: {{ kind: {kind}, base_url: \"{url}\", api_key: upstream-secret-{i}, timeouts: {{ ttft_ms: 300, idle_ms: 300 }} }}\n"
        ));
        tlist.push_str(&format!(
            "      - {{ provider: p{i}, model: up-model-{i}, tier: {tier} }}\n"
        ));
    }
    let models = format!("  chat:\n{model_extra}    targets:\n{tlist}");
    cfg(&models, extra_app).replace("providers: {}\n", &format!("providers:\n{providers}"))
}

fn chat_body(stream: bool) -> Value {
    json!({
        "model": "chat", "stream": stream,
        "messages": [{"role": "system", "content": "be brief"}, {"role": "user", "content": "hi"}]
    })
}

fn messages_body(stream: bool) -> Value {
    json!({
        "model": "chat", "stream": stream, "max_tokens": 64,
        "system": "be brief",
        "messages": [{"role": "user", "content": "hi"}]
    })
}

fn weather_tool_openai() -> Value {
    json!([{"type": "function", "function": {"name": "get_weather", "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}}}])
}

#[tokio::test]
async fn openai_passthrough_non_streaming() {
    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&config_for(&[("openai", &up.url, 0)], "", "")).await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-kaproxy-target"], "p0/up-model-0");
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["choices"][0]["message"]["content"], "Hello world");
    // Upstream saw the provider key (not the app key) and the target model name.
    assert_eq!(
        up.last_headers()["authorization"],
        "Bearer upstream-secret-0"
    );
    assert_eq!(up.last_body()["model"], "up-model-0");
    assert_eq!(up.last_body()["messages"][0]["role"], "system");
}

#[tokio::test]
async fn openai_client_to_anthropic_upstream() {
    let up = mock(true, Behavior::Ok).await;
    let gw = gateway(&config_for(&[("anthropic", &up.url, 0)], "", "")).await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["object"], "chat.completion");
    assert_eq!(v["choices"][0]["message"]["content"], "Hello world");
    assert_eq!(v["choices"][0]["finish_reason"], "stop");
    assert_eq!(v["usage"]["prompt_tokens"], 20);
    assert_eq!(v["usage"]["completion_tokens"], 5);

    let sent = up.last_body();
    assert_eq!(sent["system"], "be brief");
    assert_eq!(sent["max_tokens"], 4096);
    assert_eq!(sent["messages"][0]["role"], "user");
    assert_eq!(up.last_headers()["x-api-key"], "upstream-secret-0");
    assert_eq!(up.last_headers()["anthropic-version"], "2023-06-01");
}

#[tokio::test]
async fn openai_client_streams_tool_call_from_anthropic() {
    let up = mock(true, Behavior::Ok).await;
    let gw = gateway(&config_for(&[("anthropic", &up.url, 0)], "", "")).await;
    let mut body = chat_body(true);
    body["tools"] = weather_tool_openai();
    body["stream_options"] = json!({"include_usage": true});
    let r = gw
        .post("/v1/chat/completions", KEY, body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["content-type"], "text/event-stream");
    let evs = sse_events(r).await;
    assert_eq!(evs.last().unwrap().data, "[DONE]");
    let chunks: Vec<Value> = evs
        .iter()
        .filter(|e| e.data != "[DONE]")
        .map(|e| serde_json::from_str(&e.data).unwrap())
        .collect();
    let text: String = chunks
        .iter()
        .filter_map(|c| c["choices"][0]["delta"]["content"].as_str())
        .collect();
    assert_eq!(text, "Hello world");
    let args: String = chunks
        .iter()
        .filter_map(|c| c["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"].as_str())
        .collect();
    assert_eq!(args, "{\"city\":\"Paris\"}");
    let start = chunks
        .iter()
        .find(|c| c["choices"][0]["delta"]["tool_calls"][0]["id"] == "toolu_1")
        .unwrap();
    assert_eq!(
        start["choices"][0]["delta"]["tool_calls"][0]["function"]["name"],
        "get_weather"
    );
    assert!(
        chunks
            .iter()
            .any(|c| c["choices"][0]["finish_reason"] == "tool_calls")
    );
    let usage = chunks.iter().find(|c| c["usage"].is_object()).unwrap();
    assert_eq!(usage["usage"]["completion_tokens"], 5);
    assert_eq!(usage["usage"]["prompt_tokens"], 20);
    // Translated tool definition reached Anthropic in its own shape.
    assert_eq!(up.last_body()["tools"][0]["input_schema"]["type"], "object");
}

#[tokio::test]
async fn anthropic_client_streams_from_openai_upstream() {
    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&config_for(&[("openai", &up.url, 0)], "", "")).await;
    let r = gw
        .http
        .post(format!("{}/v1/messages", gw.url))
        .header("x-api-key", KEY)
        .header("anthropic-version", "2023-06-01")
        .json(&messages_body(true))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let evs = sse_events(r).await;
    let names: Vec<&str> = evs.iter().map(|e| e.event.as_deref().unwrap()).collect();
    assert_eq!(
        names,
        vec![
            "message_start",
            "content_block_start",
            "content_block_delta",
            "content_block_delta",
            "content_block_stop",
            "message_delta",
            "message_stop"
        ]
    );
    let text: String = evs
        .iter()
        .filter(|e| e.event.as_deref() == Some("content_block_delta"))
        .map(|e| {
            serde_json::from_str::<Value>(&e.data).unwrap()["delta"]["text"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(text, "Hello world");
    let delta: Value = serde_json::from_str(&evs[5].data).unwrap();
    assert_eq!(delta["delta"]["stop_reason"], "end_turn");
    assert_eq!(delta["usage"]["output_tokens"], 2);
    // OpenAI upstream got the system prompt as a message and usage reporting turned on.
    let sent = up.last_body();
    assert_eq!(
        sent["messages"][0],
        json!({"role": "system", "content": "be brief"})
    );
    assert_eq!(sent["max_completion_tokens"], 64);
    assert_eq!(sent["stream_options"]["include_usage"], true);
}

#[tokio::test]
async fn anthropic_client_non_streaming_tool_use_from_openai() {
    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&config_for(&[("openai", &up.url, 0)], "", "")).await;
    let mut body = messages_body(false);
    body["tools"] = json!([{"name": "get_weather", "input_schema": {"type": "object"}}]);
    let r = gw
        .http
        .post(format!("{}/v1/messages", gw.url))
        .header("x-api-key", KEY)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["type"], "message");
    assert_eq!(v["stop_reason"], "tool_use");
    assert_eq!(v["content"][0]["type"], "tool_use");
    assert_eq!(v["content"][0]["input"]["city"], "Paris");
    assert_eq!(v["usage"]["input_tokens"], 7); // 11 prompt - 4 cached
    assert_eq!(v["usage"]["cache_read_input_tokens"], 4);
    assert_eq!(
        up.last_body()["tools"][0]["function"]["name"],
        "get_weather"
    );
}

#[tokio::test]
async fn anthropic_passthrough_streaming_forwards_events() {
    let up = mock(true, Behavior::Ok).await;
    let gw = gateway(&config_for(&[("anthropic", &up.url, 0)], "", "")).await;
    let r = gw
        .http
        .post(format!("{}/v1/messages", gw.url))
        .header("x-api-key", KEY)
        .header("anthropic-version", "2023-06-01")
        .header("anthropic-beta", "some-beta")
        .json(&messages_body(true))
        .send()
        .await
        .unwrap();
    let evs = sse_events(r).await;
    // Passthrough keeps upstream events, including ping.
    assert!(evs.iter().any(|e| e.event.as_deref() == Some("ping")));
    assert_eq!(evs.last().unwrap().event.as_deref(), Some("message_stop"));
    assert_eq!(up.last_headers()["anthropic-beta"], "some-beta");
}

#[tokio::test]
async fn openai_passthrough_stream_strips_injected_usage_chunk() {
    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&config_for(&[("openai", &up.url, 0)], "", "")).await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(true))
        .send()
        .await
        .unwrap();
    let evs = sse_events(r).await;
    assert_eq!(up.last_body()["stream_options"]["include_usage"], true);
    assert!(
        evs.iter().all(|e| !e.data.contains("\"choices\":[]")),
        "usage chunk leaked to client"
    );
    assert_eq!(evs.last().unwrap().data, "[DONE]");
}

#[tokio::test]
async fn fails_over_on_5xx_to_next_target() {
    let bad = mock(false, Behavior::Status(500, None)).await;
    let good = mock(true, Behavior::Ok).await;
    let gw = gateway(&config_for(
        &[("openai", &bad.url, 0), ("anthropic", &good.url, 1)],
        "",
        "",
    ))
    .await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-kaproxy-attempts"], "2");
    assert_eq!(r.headers()["x-kaproxy-target"], "p1/up-model-1");
    assert_eq!(bad.hits(), 1);
    assert_eq!(good.hits(), 1);
}

#[tokio::test]
async fn retry_after_429_cools_target() {
    let limited = mock(false, Behavior::Status(429, Some(30))).await;
    let other = mock(false, Behavior::Ok).await;
    let gw = gateway(&config_for(
        &[("openai", &limited.url, 0), ("openai", &other.url, 1)],
        "",
        "",
    ))
    .await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-kaproxy-attempts"], "2");
    // Second request skips the cooled primary entirely.
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-attempts"], "1");
    assert_eq!(limited.hits(), 1);
    assert_eq!(other.hits(), 2);
}

#[tokio::test]
async fn client_errors_are_not_retried() {
    let up = mock(false, Behavior::Status(400, None)).await;
    let other = mock(false, Behavior::Ok).await;
    let gw = gateway(&config_for(
        &[("openai", &up.url, 0), ("openai", &other.url, 1)],
        "",
        "",
    ))
    .await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["error"]["message"], "mock status 400"); // same family: upstream body passed through
    assert_eq!(other.hits(), 0);
}

#[tokio::test]
async fn all_targets_down_returns_502_in_client_format() {
    let a = mock(false, Behavior::Status(503, None)).await;
    let gw = gateway(&config_for(&[("openai", &a.url, 0)], "", "")).await;
    let r = gw
        .http
        .post(format!("{}/v1/messages", gw.url))
        .header("x-api-key", KEY)
        .json(&messages_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 502);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["type"], "error");
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("all upstream attempts")
    );
}

#[tokio::test]
async fn ttft_timeout_fails_over() {
    let slow = mock(false, Behavior::Stall).await;
    let fast = mock(false, Behavior::Ok).await;
    let gw = gateway(&config_for(
        &[("openai", &slow.url, 0), ("openai", &fast.url, 1)],
        "",
        "",
    ))
    .await;
    let t = Instant::now();
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(true))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-kaproxy-target"], "p1/up-model-1");
    let evs = sse_events(r).await;
    assert_eq!(evs.last().unwrap().data, "[DONE]");
    assert!(t.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn mid_stream_failure_ends_with_error_event() {
    let up = mock(true, Behavior::BreakMidStream).await;
    let other = mock(true, Behavior::Ok).await;
    let gw = gateway(&config_for(
        &[("anthropic", &up.url, 0), ("anthropic", &other.url, 1)],
        "",
        "",
    ))
    .await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(true))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let evs = sse_events(r).await;
    // No failover after the first byte: the client gets a clean error, not a spliced answer.
    assert_eq!(other.hits(), 0);
    let errs: Vec<&kaproxy::sse::SseEvent> = evs
        .iter()
        .filter(|e| e.data.contains("\"error\""))
        .collect();
    assert_eq!(errs.len(), 1, "events: {evs:?}");
    assert_eq!(evs.last().unwrap().data, "[DONE]");
}

#[tokio::test]
async fn auth_and_authorization() {
    let up = mock(false, Behavior::Ok).await;
    let extra = "      - id: limited\n        allow_models: [other]\n        keys: [{ id: k2, key: limited-key }]";
    let yaml = config_for(&[("openai", &up.url, 0)], "", extra).replace(
        "models:\n",
        "models:\n  other:\n    targets: [{ provider: p0, model: x }]\n",
    );
    let gw = gateway(&yaml).await;

    let r = gw
        .post("/v1/chat/completions", "wrong", chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let r = gw
        .post("/v1/chat/completions", "limited-key", chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let mut b = chat_body(false);
    b["model"] = json!("nope");
    let r = gw
        .post("/v1/chat/completions", KEY, b)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    assert_eq!(up.hits(), 0);

    // Model list is filtered per app and shaped per client family.
    let v: Value = gw
        .http
        .get(format!("{}/v1/models", gw.url))
        .bearer_auth("limited-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["data"].as_array().unwrap().len(), 1);
    assert_eq!(v["data"][0]["id"], "other");
    let v: Value = gw
        .http
        .get(format!("{}/v1/models", gw.url))
        .header("x-api-key", KEY)
        .header("anthropic-version", "2023-06-01")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["data"][0]["type"], "model");
    assert_eq!(v["data"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn app_token_budget_returns_429_with_retry_after() {
    let up = mock(false, Behavior::Ok).await;
    let yaml = config_for(&[("openai", &up.url, 0)], "", "").replace(
        "class: interactive\n",
        "class: interactive\n        limits: { tokens_per_min: 1500 }\n",
    );
    let gw = gateway(&yaml).await;
    // Each request is estimated at ~1024 output tokens + input; settles at 13 actual.
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    // Refund happened at settle: a second request fits again.
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    // A request that needs more than is left is rejected when its deadline is too short to wait for refill.
    let mut big = chat_body(false);
    big["max_tokens"] = json!(1490);
    let r = gw
        .post("/v1/chat/completions", KEY, big.clone())
        .header("x-kaproxy-deadline-ms", "100")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 429);
    assert!(r.headers().contains_key("retry-after"));
    // With the class's default deadline (interactive: 5 s) it queues for refill instead.
    let t = Instant::now();
    let r = gw
        .post("/v1/chat/completions", KEY, big)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(t.elapsed() >= Duration::from_millis(500));
}

#[tokio::test]
async fn saturated_pool_serves_interactive_before_batch() {
    let up = mock(false, Behavior::Delay(Duration::from_millis(150))).await;
    let extra = "      - id: etl\n        class: batch\n        keys: [{ id: k3, key: etl-key }]";
    let gw = gateway(&config_for(
        &[("openai", &up.url, 0)],
        "    max_inflight: 1\n",
        extra,
    ))
    .await;
    let gw = std::sync::Arc::new(gw);

    let order = std::sync::Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let send = |key: &'static str, label: String, delay_ms: u64| {
        let gw = gw.clone();
        let order = order.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            let r = gw
                .post("/v1/chat/completions", key, chat_body(false))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 200);
            order.lock().push(label);
        })
    };
    // First batch request takes the only slot; then 3 batch and 3 interactive queue up.
    let mut hs = vec![send("etl-key", "batch-0".into(), 0)];
    for i in 1..4 {
        hs.push(send("etl-key", format!("batch-{i}"), 30));
    }
    for i in 0..3 {
        hs.push(send(KEY, format!("interactive-{i}"), 60));
    }
    for h in hs {
        h.await.unwrap();
    }
    let order = order.lock().clone();
    assert_eq!(order[0], "batch-0");
    let first_four_after: Vec<&String> = order[1..5].iter().collect();
    let interactive_early = first_four_after
        .iter()
        .filter(|s| s.starts_with("interactive"))
        .count();
    assert_eq!(interactive_early, 3, "order: {order:?}");
}

#[tokio::test]
async fn queue_deadline_returns_503() {
    let up = mock(false, Behavior::Delay(Duration::from_millis(400))).await;
    let gw = std::sync::Arc::new(
        gateway(&config_for(
            &[("openai", &up.url, 0)],
            "    max_inflight: 1\n",
            "",
        ))
        .await,
    );
    let g2 = gw.clone();
    let hold = tokio::spawn(async move {
        g2.post("/v1/chat/completions", KEY, chat_body(false))
            .send()
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .header("x-kaproxy-deadline-ms", "50")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 503);
    assert!(r.headers().contains_key("retry-after"));
    assert_eq!(hold.await.unwrap().status(), 200);
}

#[tokio::test]
async fn class_header_can_lower_but_not_raise() {
    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&config_for(&[("openai", &up.url, 0)], "", "")).await;
    let r = gw
        .post("/v1/chat/completions", KEY, chat_body(false))
        .header("x-kaproxy-class", "batch")
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-class"], "batch");
    let extra = "      - id: etl\n        class: batch\n        keys: [{ id: k3, key: etl-key }]";
    let gw = gateway(&config_for(&[("openai", &up.url, 0)], "", extra)).await;
    let r = gw
        .post("/v1/chat/completions", "etl-key", chat_body(false))
        .header("x-kaproxy-class", "interactive")
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-kaproxy-class"], "batch");
}

#[tokio::test]
async fn metrics_endpoint_reports_requests() {
    let up = mock(false, Behavior::Ok).await;
    let gw = gateway(&config_for(&[("openai", &up.url, 0)], "", "")).await;
    gw.post("/v1/chat/completions", KEY, chat_body(false))
        .send()
        .await
        .unwrap();
    let text = gw
        .http
        .get(format!("{}/metrics", gw.url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(text.contains("kaproxy_requests_total"), "{text}");
    assert!(text.contains("kaproxy_tokens_total"));
}
