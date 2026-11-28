//! Cluster mode against a real redis-server (skipped when the binary is not installed).

mod common;

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use common::*;
use kaproxy::cluster::Cluster;
use kaproxy::config::Config;
use serde_json::{Value, json};

struct Redis {
    child: Child,
    port: u16,
}

impl Drop for Redis {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn redis() -> Option<Redis> {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .ok()?
        .local_addr()
        .ok()?
        .port();
    let child = Command::new("redis-server")
        .args([
            "--port",
            &port.to_string(),
            "--save",
            "",
            "--appendonly",
            "no",
            "--bind",
            "127.0.0.1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    for _ in 0..100 {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return Some(Redis { child, port });
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    None
}

fn yaml(up: &str, port: u16) -> String {
    format!(
        r#"
providers: {{ o: {{ kind: openai, base_url: "{up}" }} }}
models: {{ m: {{ targets: [{{ provider: o, model: gpt }}] }} }}
tenants:
  - id: t
    apps:
      - id: a
        limits: {{ requests_per_min: 10 }}
        keys: [{{ id: k, key: k1 }}, {{ id: k2, key: second }}]
admin:
  keys: [{{ id: root, key: admin-key }}]
cluster:
  redis_url: "redis://127.0.0.1:{port}"
  prefix: "test{port}"
  sync_interval_ms: 20
"#
    )
}

async fn node(y: &str) -> Gateway {
    let gw = gateway(y).await;
    let cfg = Config::parse(y).unwrap();
    Cluster::new(cfg.cluster.as_ref().unwrap())
        .unwrap()
        .spawn(gw.state.clone());
    gw
}

async fn call(gw: &Gateway, key: &str) -> u16 {
    gw.post(
        "/v1/chat/completions",
        key,
        json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .header("x-kaproxy-deadline-ms", "0")
    .send()
    .await
    .unwrap()
    .status()
    .as_u16()
}

async fn settle() {
    tokio::time::sleep(Duration::from_millis(150)).await;
}

#[tokio::test]
async fn limits_and_keys_are_shared_and_survive_restarts() {
    let Some(r) = redis() else {
        eprintln!("redis-server not installed; skipping");
        return;
    };
    let up = mock(false, Behavior::Ok).await;
    let y = yaml(&up.url, r.port);
    let (a, b) = (node(&y).await, node(&y).await);
    settle().await;

    // 10 requests/min across the cluster: 6 on A, then B has only 4 left.
    for _ in 0..6 {
        assert_eq!(call(&a, "k1").await, 200);
    }
    settle().await;
    let on_b: Vec<u16> = futures::future::join_all((0..6).map(|_| call(&b, "k1"))).await;
    assert_eq!(on_b.iter().filter(|&&s| s == 200).count(), 4, "{on_b:?}");
    assert_eq!(on_b.iter().filter(|&&s| s == 429).count(), 2);

    // A fresh instance (a restart) picks up the shared state instead of starting full.
    let c = node(&y).await;
    settle().await;
    assert_eq!(call(&c, "k1").await, 429);

    // Keys created on A work on B; a config key revoked on B is refused on A.
    let created: Value = a
        .http
        .post(format!("{}/admin/keys", a.url))
        .bearer_auth("admin-key")
        .json(&json!({"tenant": "t", "app": "a", "id": "rt"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let new_key = created["key"].as_str().unwrap().to_string();
    settle().await;
    assert!(b.state.keys.list().iter().any(|k| k.id == "rt"));
    assert_eq!(
        call(&b, &new_key).await,
        429,
        "authenticated (limit still exhausted)"
    );
    assert_eq!(call(&b, "nope").await, 401);
    let st = b
        .http
        .delete(format!("{}/admin/keys/t/a/k2", b.url))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap()
        .status();
    assert!(st.is_success());
    settle().await;
    assert_eq!(call(&a, "second").await, 401);

    let status: Value = a
        .http
        .get(format!("{}/admin/status", a.url))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["cluster"]["connected"], true);
}

#[tokio::test]
async fn keeps_serving_when_redis_goes_away() {
    let Some(r) = redis() else {
        return;
    };
    let up = mock(false, Behavior::Ok).await;
    let y = yaml(&up.url, r.port);
    let a = node(&y).await;
    settle().await;
    assert_eq!(call(&a, "k1").await, 200);
    drop(r);
    settle().await;
    // Local enforcement continues: 9 more fit, the 11th does not.
    for _ in 0..9 {
        assert_eq!(call(&a, "k1").await, 200);
    }
    assert_eq!(call(&a, "k1").await, 429);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(a.state.cluster.get().unwrap().json()["connected"], false);
}
