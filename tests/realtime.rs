//! Realtime WebSocket proxying (OpenAI Realtime and Gemini Live) against in-process mock
//! upstreams. The benchmark is ignored by default:
//!   cargo test --release --test realtime -- --ignored --nocapture
#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use kaproxy::config::Config;
use kaproxy::runtime::Runtime;
use kaproxy::server::{AppState, router};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Default)]
struct Seen {
    /// (path and query, headers) of each upstream handshake.
    handshakes: Vec<(String, Vec<(String, String)>)>,
    /// Text messages the upstream received.
    msgs: Vec<String>,
}

struct MockWs {
    url: String,
    seen: Arc<Mutex<Seen>>,
}

impl MockWs {
    fn header(&self, i: usize, name: &str) -> Option<String> {
        self.seen.lock().handshakes[i]
            .1
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    }
}

fn openai_done(input: u64, audio_in: u64, output: u64, audio_out: u64) -> Value {
    json!({"type": "response.done", "event_id": "ev_9", "response": {"id": "resp_1", "status": "completed", "usage": {
        "total_tokens": input + output, "input_tokens": input, "output_tokens": output,
        "input_token_details": {"text_tokens": input - audio_in, "audio_tokens": audio_in, "cached_tokens": 0},
        "output_token_details": {"text_tokens": output - audio_out, "audio_tokens": audio_out}}}})
}

/// A mock realtime upstream. `fail_status` rejects every handshake with that status.
/// OpenAI mode: `session.created` on connect; `response.create` -> audio delta + `response.done`;
/// anything else is echoed. Gemini mode: `setup` -> `setupComplete`; `clientContent` -> audio,
/// `usageMetadata`, `turnComplete`; anything else is echoed.
async fn mock_ws(gemini: bool, fail_status: Option<u16>) -> MockWs {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let seen: Arc<Mutex<Seen>> = Default::default();
    let s2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = l.accept().await.unwrap();
            tcp.set_nodelay(true).unwrap();
            let seen = s2.clone();
            tokio::spawn(async move {
                let cb = |req: &Request, resp: Response| -> Result<Response, ErrorResponse> {
                    let pq = req
                        .uri()
                        .path_and_query()
                        .map(|p| p.to_string())
                        .unwrap_or_default();
                    let hs = req
                        .headers()
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
                        .collect();
                    seen.lock().handshakes.push((pq, hs));
                    match fail_status {
                        Some(s) => {
                            let mut r = ErrorResponse::new(Some(
                                r#"{"error":{"message":"mock overloaded"}}"#.to_string(),
                            ));
                            *r.status_mut() = axum::http::StatusCode::from_u16(s).unwrap();
                            Err(r)
                        }
                        None => Ok(resp),
                    }
                };
                let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(tcp, cb).await else {
                    return;
                };
                if !gemini {
                    let _ = ws
                        .send(Message::text(
                            json!({"type": "session.created", "session": {"id": "sess_1"}})
                                .to_string(),
                        ))
                        .await;
                }
                while let Some(Ok(m)) = ws.next().await {
                    match m {
                        Message::Text(t) => {
                            seen.lock().msgs.push(t.to_string());
                            if !gemini && t.contains("response.create") {
                                let delta = json!({"type": "response.output_audio.delta", "delta": "A".repeat(4000)});
                                ws.send(Message::text(delta.to_string())).await.unwrap();
                                ws.send(Message::text(
                                    openai_done(1200, 1000, 500, 400).to_string(),
                                ))
                                .await
                                .unwrap();
                            } else if gemini && t.contains("\"setup\"") {
                                ws.send(Message::text(r#"{"setupComplete":{}}"#))
                                    .await
                                    .unwrap();
                            } else if gemini && t.contains("clientContent") {
                                let audio = json!({"serverContent": {"modelTurn": {"parts": [{"inlineData": {"mimeType": "audio/pcm;rate=24000", "data": "A".repeat(20000)}}]}}});
                                ws.send(Message::binary(audio.to_string().into_bytes()))
                                    .await
                                    .unwrap();
                                let usage = json!({"usageMetadata": {"promptTokenCount": 300, "responseTokenCount": 120, "totalTokenCount": 420,
                                    "promptTokensDetails": [{"modality": "AUDIO", "tokenCount": 250}, {"modality": "TEXT", "tokenCount": 50}],
                                    "responseTokensDetails": [{"modality": "AUDIO", "tokenCount": 120}]}});
                                ws.send(Message::binary(usage.to_string().into_bytes()))
                                    .await
                                    .unwrap();
                                ws.send(Message::binary(
                                    br#"{"serverContent":{"turnComplete":true}}"#.to_vec(),
                                ))
                                .await
                                .unwrap();
                            } else {
                                ws.send(Message::Text(t)).await.unwrap();
                            }
                        }
                        Message::Binary(b) => ws.send(Message::Binary(b)).await.unwrap(),
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            });
        }
    });
    MockWs { url, seen }
}

struct Gw {
    addr: String,
    state: Arc<AppState>,
}

async fn gateway(yaml: &str) -> Gw {
    use axum::serve::ListenerExt;
    let cfg = Config::parse(yaml).unwrap();
    let state = AppState::new(Runtime::build(&cfg).unwrap());
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let l = l.tap_io(|t| {
        let _ = t.set_nodelay(true);
    });
    let r = router(state.clone());
    tokio::spawn(async move { axum::serve(l, r).await.unwrap() });
    Gw { addr, state }
}

async fn dial(
    url: &str,
    headers: &[(&str, &str)],
) -> Result<Ws, tokio_tungstenite::tungstenite::Error> {
    let mut req = url.into_client_request().unwrap();
    for (k, v) in headers {
        req.headers_mut().insert(
            axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            v.parse().unwrap(),
        );
    }
    tokio_tungstenite::connect_async(req)
        .await
        .map(|(ws, _)| ws)
}

async fn dial_resp(
    url: &str,
    headers: &[(&str, &str)],
) -> Result<(Ws, axum::http::HeaderMap), tokio_tungstenite::tungstenite::Error> {
    let mut req = url.into_client_request().unwrap();
    for (k, v) in headers {
        req.headers_mut().insert(
            axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            v.parse().unwrap(),
        );
    }
    tokio_tungstenite::connect_async(req)
        .await
        .map(|(ws, r)| (ws, r.headers().clone()))
}

async fn next_text(ws: &mut Ws) -> Value {
    loop {
        match tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .unwrap()
        {
            Some(Ok(Message::Text(t))) => return serde_json::from_str(&t).unwrap(),
            Some(Ok(Message::Binary(b))) => return serde_json::from_slice(&b).unwrap(),
            Some(Ok(Message::Close(f))) => {
                return json!({"__close": f.map(|f| (u16::from(f.code), f.reason.to_string()))});
            }
            Some(Ok(_)) => continue,
            other => panic!("unexpected {other:?}"),
        }
    }
}

fn price() -> &'static str {
    "price: { input_per_mtok: 4, output_per_mtok: 16, audio_input_per_mtok: 32, audio_output_per_mtok: 64 }"
}

/// Dollar cost of `openai_done(1200, 1000, 500, 400)` at `price()`.
const TURN_USD: f64 = (200.0 * 4.0 + 1000.0 * 32.0 + 100.0 * 16.0 + 400.0 * 64.0) / 1e6;

fn openai_yaml(up: &str, extra_app: &str) -> String {
    format!(
        "providers: {{ oa: {{ kind: openai, base_url: \"{up}\", api_key: sk-upstream }} }}\n\
         models: {{ voice: {{ targets: [{{ provider: oa, model: gpt-realtime, {} }}] }} }}\n\
         tenants: [{{ id: t, apps: [{{ id: a, class: interactive, keys: [{{ id: k, key: rk }}]{extra_app} }}] }}]\n",
        price()
    )
}

async fn wait_settled() {
    // Sessions settle in a spawned task after the close handshake.
    tokio::time::sleep(Duration::from_millis(150)).await;
}

#[tokio::test]
async fn openai_relay_meters_usage() {
    let up = mock_ws(false, None).await;
    let gw = gateway(&openai_yaml(&up.url, ", limits: { usd_per_day: 10 }")).await;
    let (mut ws, h) = dial_resp(
        &format!("ws://{}/v1/realtime?model=voice", gw.addr),
        &[
            ("authorization", "Bearer rk"),
            ("openai-beta", "realtime=v1"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(h["x-kaproxy-target"], "oa/gpt-realtime");
    assert_eq!(h["x-kaproxy-class"], "interactive");
    assert_eq!(next_text(&mut ws).await["type"], "session.created");

    // Echo passes frames through unchanged.
    let upd = json!({"type": "session.update", "session": {"voice": "alloy"}});
    ws.send(Message::text(upd.to_string())).await.unwrap();
    assert_eq!(next_text(&mut ws).await, upd);

    ws.send(Message::text(r#"{"type":"response.create"}"#))
        .await
        .unwrap();
    assert_eq!(
        next_text(&mut ws).await["type"],
        "response.output_audio.delta"
    );
    assert_eq!(next_text(&mut ws).await["type"], "response.done");
    ws.close(None).await.unwrap();
    wait_settled().await;

    // Upstream saw the provider key, the target model and the beta header.
    assert_eq!(
        up.seen.lock().handshakes[0].0,
        "/v1/realtime?model=gpt-realtime"
    );
    assert_eq!(up.header(0, "authorization").unwrap(), "Bearer sk-upstream");
    assert_eq!(up.header(0, "openai-beta").unwrap(), "realtime=v1");

    let rt = gw.state.runtime.load();
    let spent = 10.0 - rt.app_limits["t/a"].usd_available().unwrap();
    assert!(
        (spent - TURN_USD).abs() < 1e-4,
        "spent {spent}, want {TURN_USD}"
    );
}

#[tokio::test]
async fn openai_browser_subprotocol_auth() {
    let up = mock_ws(false, None).await;
    let gw = gateway(&openai_yaml(&up.url, "")).await;
    let (mut ws, h) = dial_resp(
        &format!("ws://{}/v1/realtime?model=voice", gw.addr),
        &[(
            "sec-websocket-protocol",
            "realtime, openai-insecure-api-key.rk, openai-beta.realtime-v1",
        )],
    )
    .await
    .unwrap();
    assert_eq!(h["sec-websocket-protocol"], "realtime");
    assert_eq!(next_text(&mut ws).await["type"], "session.created");
    assert_eq!(up.header(0, "openai-beta").unwrap(), "realtime=v1");
    // The client's key never reaches the upstream.
    assert!(up.header(0, "sec-websocket-protocol").is_none());
}

#[tokio::test]
async fn openai_rejections_are_http_errors() {
    let up = mock_ws(false, None).await;
    let yaml = openai_yaml(&up.url, ", allow_models: [other]").replace(
        "models: { voice:",
        "models: { other: { targets: [{ provider: oa, model: x }] }, voice:",
    );
    let gw = gateway(&yaml).await;
    let base = format!("ws://{}/v1/realtime", gw.addr);
    let status = |r: Result<Ws, tokio_tungstenite::tungstenite::Error>| match r {
        Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => resp.status().as_u16(),
        Err(e) => panic!("{e}"),
        Ok(_) => 101,
    };
    assert_eq!(status(dial(&format!("{base}?model=voice"), &[]).await), 401);
    assert_eq!(
        status(
            dial(
                &format!("{base}?model=voice"),
                &[("authorization", "Bearer nope")]
            )
            .await
        ),
        401
    );
    assert_eq!(
        status(
            dial(
                &format!("{base}?model=voice"),
                &[("authorization", "Bearer rk")]
            )
            .await
        ),
        403
    );
    assert_eq!(up.seen.lock().handshakes.len(), 0);
}

#[tokio::test]
async fn session_holds_a_concurrency_slot() {
    let up = mock_ws(false, None).await;
    let gw = gateway(&openai_yaml(&up.url, ", limits: { max_concurrency: 1 }")).await;
    let url = format!("ws://{}/v1/realtime?model=voice", gw.addr);
    let auth = [("authorization", "Bearer rk")];
    let mut first = dial(&url, &auth).await.unwrap();
    match dial(&url, &auth).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => assert_eq!(r.status(), 429),
        other => panic!("expected 429, got {:?}", other.map(|_| ())),
    }
    first.close(None).await.unwrap();
    wait_settled().await;
    dial(&url, &auth).await.unwrap();
}

#[tokio::test]
async fn handshake_failover() {
    let bad = mock_ws(false, Some(503)).await;
    let good = mock_ws(false, None).await;
    let yaml = format!(
        "providers: {{ bad: {{ kind: openai, base_url: \"{}\" }}, good: {{ kind: openai, base_url: \"{}\" }} }}\n\
         models: {{ voice: {{ targets: [{{ provider: bad, model: m }}, {{ provider: good, model: m, tier: 1 }}] }} }}\n\
         tenants: [{{ id: t, apps: [{{ id: a, keys: [{{ id: k, key: rk }}] }}] }}]\n",
        bad.url, good.url
    );
    let gw = gateway(&yaml).await;
    let (mut ws, h) = dial_resp(
        &format!("ws://{}/v1/realtime?model=voice", gw.addr),
        &[("authorization", "Bearer rk")],
    )
    .await
    .unwrap();
    assert_eq!(h["x-kaproxy-target"], "good/m");
    assert_eq!(h["x-kaproxy-attempts"], "2");
    assert_eq!(next_text(&mut ws).await["type"], "session.created");
    assert_eq!(bad.seen.lock().handshakes.len(), 1);
}

#[tokio::test]
async fn budget_exhaustion_closes_session() {
    let up = mock_ws(false, None).await;
    // Enough for the reservation and one turn, not for two.
    let gw = gateway(&openai_yaml(&up.url, ", limits: { usd_per_day: 0.1 }")).await;
    let yaml_cfg = gw.state.runtime.load();
    assert!(yaml_cfg.realtime.estimate_tokens > 0);
    let mut ws = dial(
        &format!("ws://{}/v1/realtime?model=voice", gw.addr),
        &[("authorization", "Bearer rk")],
    )
    .await
    .unwrap();
    assert_eq!(next_text(&mut ws).await["type"], "session.created");
    let mut closed = None;
    for _ in 0..5 {
        ws.send(Message::text(r#"{"type":"response.create"}"#))
            .await
            .unwrap();
        loop {
            let v = next_text(&mut ws).await;
            if let Some(c) = v.get("__close") {
                closed = Some(c.clone());
                break;
            }
            if v["type"] == "error" {
                assert_eq!(v["error"]["code"], "budget_exhausted");
            }
            if v["type"] == "response.done" {
                break;
            }
        }
        if closed.is_some() {
            break;
        }
    }
    let c = closed.expect("session was not closed");
    assert_eq!(c[0], 1008);
    wait_settled().await;
    let left = gw.state.runtime.load().app_limits["t/a"]
        .usd_available()
        .unwrap();
    assert!(left < 0.0);
    // New sessions are refused while the budget is spent.
    match dial(
        &format!("ws://{}/v1/realtime?model=voice", gw.addr),
        &[("authorization", "Bearer rk")],
    )
    .await
    {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => assert_eq!(r.status(), 429),
        other => panic!("expected 429, got {:?}", other.map(|_| ())),
    }
}

#[tokio::test]
async fn gemini_live_relay() {
    let up = mock_ws(true, None).await;
    let yaml = format!(
        "providers: {{ g: {{ kind: gemini, base_url: \"{}\", api_key: g-upstream }} }}\n\
         models: {{ live: {{ targets: [{{ provider: g, model: gemini-live-x, {} }}] }} }}\n\
         tenants: [{{ id: t, apps: [{{ id: a, limits: {{ usd_per_day: 10 }}, keys: [{{ id: k, key: rk }}] }}] }}]\n",
        up.url,
        price()
    );
    let gw = gateway(&yaml).await;
    let path = "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
    let mut ws = dial(&format!("ws://{}{path}?key=rk", gw.addr), &[])
        .await
        .unwrap();
    ws.send(Message::text(json!({"setup": {"model": "models/live", "generationConfig": {"responseModalities": ["AUDIO"]}}}).to_string()))
        .await
        .unwrap();
    assert!(next_text(&mut ws).await.get("setupComplete").is_some());
    ws.send(Message::text(json!({"clientContent": {"turns": [{"role": "user", "parts": [{"text": "hi"}]}], "turnComplete": true}}).to_string()))
        .await
        .unwrap();
    assert!(
        next_text(&mut ws)
            .await
            .pointer("/serverContent/modelTurn")
            .is_some()
    );
    assert!(next_text(&mut ws).await.get("usageMetadata").is_some());
    assert_eq!(
        next_text(&mut ws)
            .await
            .pointer("/serverContent/turnComplete"),
        Some(&json!(true))
    );
    ws.close(None).await.unwrap();
    wait_settled().await;

    let seen = up.seen.lock();
    assert_eq!(seen.handshakes[0].0, path);
    let setup: Value = serde_json::from_str(&seen.msgs[0]).unwrap();
    assert_eq!(setup["setup"]["model"], "models/gemini-live-x");
    assert_eq!(
        setup["setup"]["generationConfig"]["responseModalities"][0],
        "AUDIO"
    );
    assert!(
        seen.handshakes[0]
            .1
            .iter()
            .any(|(k, v)| k == "x-goog-api-key" && v == "g-upstream")
    );
    drop(seen);
    // 50 text in, 250 audio in, 120 audio out.
    let want = (50.0 * 4.0 + 250.0 * 32.0 + 120.0 * 64.0) / 1e6;
    let spent = 10.0
        - gw.state.runtime.load().app_limits["t/a"]
            .usd_available()
            .unwrap();
    assert!((spent - want).abs() < 1e-4, "spent {spent}, want {want}");
}

#[tokio::test]
async fn gemini_errors_close_with_reason() {
    let up = mock_ws(true, None).await;
    let yaml = format!(
        "providers: {{ g: {{ kind: gemini, base_url: \"{}\" }} }}\n\
         models: {{ live: {{ targets: [{{ provider: g, model: m }}] }} }}\n\
         tenants: [{{ id: t, apps: [{{ id: a, keys: [{{ id: k, key: rk }}] }}] }}]\n",
        up.url
    );
    let gw = gateway(&yaml).await;
    let path = "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
    match dial(&format!("ws://{}{path}?key=bad", gw.addr), &[]).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => assert_eq!(r.status(), 401),
        other => panic!("expected 401, got {:?}", other.map(|_| ())),
    }
    let mut ws = dial(&format!("ws://{}{path}?key=rk", gw.addr), &[])
        .await
        .unwrap();
    ws.send(Message::text(r#"{"setup":{"model":"models/nope"}}"#))
        .await
        .unwrap();
    let v = next_text(&mut ws).await;
    assert_eq!(v["__close"][0], u16::from(CloseCode::Policy));
    assert!(v["__close"][1].as_str().unwrap().contains("not found"));
}

// ---------------------------------------------------------------- benchmark

fn pct(v: &mut [Duration], p: f64) -> Duration {
    v.sort();
    v[((v.len() as f64 - 1.0) * p) as usize]
}

async fn rtt(ws: &mut Ws, msg: &Message, n: usize) -> Vec<Duration> {
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let t = Instant::now();
        ws.send(msg.clone()).await.unwrap();
        loop {
            match ws.next().await.unwrap().unwrap() {
                Message::Text(_) | Message::Binary(_) => break,
                _ => continue,
            }
        }
        out.push(t.elapsed());
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn realtime_overhead() {
    let up = mock_ws(false, None).await;
    let gw = gateway(&format!(
        "providers: {{ oa: {{ kind: openai, base_url: \"{}\" }} }}\nmodels: {{ voice: {{ targets: [{{ provider: oa, model: m }}] }} }}\n\
         tenants: [{{ id: t, apps: [{{ id: a, limits: {{ tokens_per_min: 1000000000 }}, keys: [{{ id: k, key: bench }}] }}] }}]\n",
        up.url
    ))
    .await;
    let direct_url = format!("{}/v1/realtime?model=m", up.url.replace("http://", "ws://"));
    let via_url = format!("ws://{}/v1/realtime?model=voice", gw.addr);
    let auth = [("authorization", "Bearer bench")];

    // Session setup (TCP + upgrade, plus auth, admission and the upstream handshake via the gateway).
    let (mut d_open, mut v_open) = (vec![], vec![]);
    for i in 0..600 {
        let t = Instant::now();
        let mut ws = dial(&direct_url, &auth).await.unwrap();
        next_text(&mut ws).await;
        let d = t.elapsed();
        let _ = ws.close(None).await;
        let t = Instant::now();
        let mut ws = dial(&via_url, &auth).await.unwrap();
        next_text(&mut ws).await;
        let v = t.elapsed();
        let _ = ws.close(None).await;
        if i >= 100 {
            d_open.push(d);
            v_open.push(v);
        }
    }
    println!(
        "session setup   direct p50 {:?} p99 {:?} | gateway p50 {:?} p99 {:?}",
        pct(&mut d_open, 0.5),
        pct(&mut d_open, 0.99),
        pct(&mut v_open, 0.5),
        pct(&mut v_open, 0.99)
    );

    let mut direct = dial(&direct_url, &auth).await.unwrap();
    next_text(&mut direct).await;
    let mut via = dial(&via_url, &auth).await.unwrap();
    next_text(&mut via).await;
    let small =
        Message::text(json!({"type": "input_audio_buffer.commit", "event_id": "e"}).to_string());
    // 100 ms of 24 kHz 16-bit PCM, base64: a typical input_audio_buffer.append.
    let audio = Message::text(
        json!({"type": "input_audio_buffer.append", "audio": "A".repeat(6400)}).to_string(),
    );
    for (name, msg) in [("small event  ", &small), ("6.4 KB audio ", &audio)] {
        rtt(&mut direct, msg, 500).await;
        rtt(&mut via, msg, 500).await;
        let (mut d, mut v) = (vec![], vec![]);
        for _ in 0..10 {
            d.extend(rtt(&mut direct, msg, 500).await);
            v.extend(rtt(&mut via, msg, 500).await);
        }
        let (d50, d99, v50, v99) = (
            pct(&mut d, 0.5),
            pct(&mut d, 0.99),
            pct(&mut v, 0.5),
            pct(&mut v, 0.99),
        );
        println!(
            "{name} round trip direct p50 {d50:?} p99 {d99:?} | gateway p50 {v50:?} p99 {v99:?} | added p50 {:?} p99 {:?}",
            v50.saturating_sub(d50),
            v99.saturating_sub(d99)
        );
    }

    // Throughput: 200 concurrent sessions, each streaming 6.4 KB frames as fast as echoes return.
    for (name, url) in [("direct ", &direct_url), ("gateway", &via_url)] {
        let n_sess = 200;
        let per = 200;
        let t = Instant::now();
        let mut tasks = vec![];
        for _ in 0..n_sess {
            let url = url.clone();
            let msg = audio.clone();
            tasks.push(tokio::spawn(async move {
                let mut ws = dial(&url, &[("authorization", "Bearer bench")])
                    .await
                    .unwrap();
                next_text(&mut ws).await;
                rtt(&mut ws, &msg, per).await;
                let _ = ws.close(None).await;
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let el = t.elapsed();
        let frames = (n_sess * per * 2) as f64;
        println!(
            "throughput {name} {n_sess} sessions: {:.0} frames/s ({:.0} MB/s relayed)",
            frames / el.as_secs_f64(),
            frames * 6.4e3 / 1e6 / el.as_secs_f64()
        );
    }
}
