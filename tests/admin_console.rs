//! Admin endpoints the console uses: info, the redacted config view, the metrics snapshot,
//! CORS and the static web console.

mod common;

use common::*;
use serde_json::{Value, json};

fn body() -> Value {
    json!({"model": "chat", "messages": [{"role": "user", "content": "hi"}]})
}

fn yaml(up: &str, ui_dir: &str) -> String {
    format!(
        r#"providers:
  p: {{ kind: openai, base_url: "{up}", api_key: sk-provider-secret, headers: {{ x-org: org-secret }} }}
models:
  chat: {{ strategy: least_inflight, targets: [{{ provider: p, model: m, price: {{ input_per_mtok: 1.0, output_per_mtok: 2.0 }} }}] }}
tenants:
  - id: acme
    limits: {{ usd_per_day: 10 }}
    apps:
      - id: bot
        class: interactive
        keys: [{{ id: static, key: plaintext-app-key }}]
admin:
  keys: [{{ id: root, key: admin-key }}]
  cors_origins: ["https://console.example"]
  ui_dir: "{ui_dir}"
"#
    )
}

#[tokio::test]
async fn console_endpoints() {
    let up = mock(false, Behavior::Ok).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("index.html"), "<html>console</html>").unwrap();
    std::fs::create_dir(dir.path().join("assets")).unwrap();
    std::fs::write(dir.path().join("assets/app.js"), "console.log(1)").unwrap();
    std::fs::write(dir.path().parent().unwrap().join("secret.txt"), "nope").ok();
    let gw = gateway(&yaml(&up.url, &dir.path().display().to_string())).await;
    let http = reqwest::Client::new();
    let url = &gw.url;

    // A request so the metrics have something in them.
    let r = gw
        .post("/v1/chat/completions", "plaintext-app-key", body())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    for path in ["/admin/info", "/admin/config", "/admin/metrics"] {
        let r = http.get(format!("{url}{path}")).send().await.unwrap();
        assert_eq!(r.status(), 401, "{path} needs the admin key");
    }

    let info: Value = http
        .get(format!("{url}/admin/info"))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(info["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(info["counts"]["apps"], 1);
    assert_eq!(info["counts"]["models"], 1);

    let cfg: Value = http
        .get(format!("{url}/admin/config"))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let text = cfg.to_string();
    for secret in [
        "sk-provider-secret",
        "org-secret",
        "plaintext-app-key",
        "admin-key",
    ] {
        assert!(!text.contains(secret), "config view leaks {secret}");
    }
    assert_eq!(cfg["providers"]["p"]["api_key"], true);
    assert_eq!(cfg["providers"]["p"]["headers"], json!(["x-org"]));
    assert_eq!(cfg["models"]["chat"]["strategy"], "least_inflight");
    assert_eq!(
        cfg["models"]["chat"]["targets"][0]["price"]["output_per_mtok"],
        2.0
    );
    assert_eq!(cfg["tenants"][0]["limits"]["usd_per_day"], 10.0);
    assert_eq!(cfg["tenants"][0]["apps"][0]["class"], "interactive");
    assert_eq!(
        cfg["tenants"][0]["apps"][0]["keys"][0]["source"],
        "plaintext"
    );
    assert_eq!(cfg["qos"]["classes"]["batch"]["weight"], 1);

    let m: Value = http
        .get(format!("{url}/admin/metrics"))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let samples = m["samples"].as_array().unwrap();
    assert!(
        samples.iter().any(|s| s["name"] == "kaproxy_requests_total"
            && s["labels"]["app"] == "bot"
            && s["value"].as_f64().unwrap() >= 1.0),
        "requests counter present: {m}"
    );
    assert!(
        samples
            .iter()
            .all(|s| !s["name"].as_str().unwrap().ends_with("_bucket"))
    );

    // CORS: allowed origin gets headers, preflight answers without auth; others get none.
    let r = http
        .request(reqwest::Method::OPTIONS, format!("{url}/admin/status"))
        .header("origin", "https://console.example")
        .header("access-control-request-method", "GET")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 204);
    assert_eq!(
        r.headers()["access-control-allow-origin"],
        "https://console.example"
    );
    assert!(
        r.headers()["access-control-allow-headers"]
            .to_str()
            .unwrap()
            .contains("authorization")
    );
    let r = http
        .get(format!("{url}/admin/status"))
        .header("origin", "https://evil.example")
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(r.headers().get("access-control-allow-origin").is_none());

    // Static console with SPA fallback and no path traversal.
    let r = http.get(format!("{url}/ui/")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(
        r.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/html")
    );
    assert_eq!(r.text().await.unwrap(), "<html>console</html>");
    let r = http
        .get(format!("{url}/ui/assets/app.js"))
        .send()
        .await
        .unwrap();
    assert!(
        r.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/javascript")
    );
    let r = http
        .get(format!("{url}/ui/pools/chat"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.text().await.unwrap(), "<html>console</html>");
    let r = http
        .get(format!("{url}/ui/..%2Fsecret.txt"))
        .send()
        .await
        .unwrap();
    assert_ne!(r.text().await.unwrap(), "nope");
}

#[test]
fn prometheus_parser() {
    let text = "# HELP x\nkaproxy_requests_total{app=\"a\\\"b\",outcome=\"ok\"} 3\nkaproxy_ttft_seconds_bucket{le=\"0.1\"} 1\nkaproxy_pool_limit 8\n";
    let s = kaproxy::admin::parse_prometheus(text);
    assert_eq!(s.len(), 2);
    assert_eq!(s[0]["labels"]["app"], "a\"b");
    assert_eq!(s[0]["labels"]["outcome"], "ok");
    assert_eq!(s[1]["name"], "kaproxy_pool_limit");
    assert_eq!(s[1]["value"], 8.0);
}
