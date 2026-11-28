//! Auth end to end: JWT (HS256 and JWKS/ES256), policies, end-user limits, admin API, mTLS.

mod common;

use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use common::*;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde_json::{Value, json};

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn body() -> Value {
    json!({"model": "chat", "messages": [{"role": "user", "content": "hi"}]})
}

fn base(up: &str, apps: &str) -> String {
    format!(
        "providers: {{ p: {{ kind: openai, base_url: \"{up}\" }} }}\nmodels: {{ chat: {{ targets: [{{ provider: p, model: m }}] }}, other: {{ targets: [{{ provider: p, model: o }}] }} }}\ntenants:\n  - id: acme\n    apps:\n{apps}"
    )
}

#[tokio::test]
async fn jwt_hs256_with_end_user_limits() {
    unsafe { std::env::set_var("KAP_TEST_JWT_SECRET", "s3cret") };
    let up = mock(false, Behavior::Ok).await;
    let apps = "      - id: web\n        auth: [{ type: jwt, issuer: https://login.acme.test, audience: kaproxy, hs256_secret_env: KAP_TEST_JWT_SECRET, user_claim: email }]\n        end_user_limits: { requests_per_min: 1 }\n";
    let gw = gateway(&base(&up.url, apps)).await;
    let tok = |email: &str, aud: &str, exp: u64| {
        encode(
            &Header::new(Algorithm::HS256),
            &json!({"iss": "https://login.acme.test", "aud": aud, "exp": exp, "email": email}),
            &EncodingKey::from_secret(b"s3cret"),
        )
        .unwrap()
    };
    let r = gw
        .post(
            "/v1/chat/completions",
            &tok("alice@acme", "kaproxy", now() + 600),
            body(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    // Same user again: per-user limit of 1 rpm.
    let r = gw
        .post(
            "/v1/chat/completions",
            &tok("alice@acme", "kaproxy", now() + 600),
            body(),
        )
        .header("x-kaproxy-deadline-ms", "10")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 429);
    // Another user is unaffected.
    let r = gw
        .post(
            "/v1/chat/completions",
            &tok("bob@acme", "kaproxy", now() + 600),
            body(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    // Wrong audience, expired, or bad signature are rejected.
    for t in [
        tok("x", "other-aud", now() + 600),
        tok("x", "kaproxy", now() - 600),
        encode(
            &Header::new(Algorithm::HS256),
            &json!({"iss": "https://login.acme.test", "aud": "kaproxy", "exp": now() + 600}),
            &EncodingKey::from_secret(b"wrong"),
        )
        .unwrap(),
    ] {
        let r = gw
            .post("/v1/chat/completions", &t, body())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 401);
    }
}

#[tokio::test]
async fn jwt_es256_from_jwks() {
    let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let raw = kp.public_key_raw(); // 0x04 || x || y
    let b64 = |b: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b);
    let jwks = json!({"keys": [{"kty": "EC", "crv": "P-256", "kid": "k1", "alg": "ES256", "use": "sig", "x": b64(&raw[1..33]), "y": b64(&raw[33..65])}]});
    let jwks_router = axum::Router::new().route(
        "/jwks",
        axum::routing::get(move || {
            let j = jwks.clone();
            async move { axum::Json(j) }
        }),
    );
    let jwks_url = spawn(jwks_router).await + "/jwks";

    let up = mock(false, Behavior::Ok).await;
    let apps = format!(
        "      - id: svc\n        auth: [{{ type: jwt, issuer: idp, jwks_url: \"{jwks_url}\" }}]\n"
    );
    let gw = gateway(&base(&up.url, &apps)).await;
    let mut h = Header::new(Algorithm::ES256);
    h.kid = Some("k1".into());
    let key = EncodingKey::from_ec_pem(kp.serialize_pem().as_bytes()).unwrap();
    let t = encode(
        &h,
        &json!({"iss": "idp", "sub": "svc-a", "exp": now() + 600}),
        &key,
    )
    .unwrap();
    let r = gw
        .post("/v1/chat/completions", &t, body())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    h.kid = Some("unknown".into());
    let t = encode(&h, &json!({"iss": "idp", "exp": now() + 600}), &key).unwrap();
    let r = gw
        .post("/v1/chat/completions", &t, body())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
}

#[tokio::test]
async fn policies_deny_with_403() {
    let up = mock(false, Behavior::Ok).await;
    let apps = "      - id: bot\n        keys: [{ id: k, key: kk }]\n        policy:\n          max_tokens: 100\n          deny_tools: [shell]\n          rules:\n            - { expr: \"request.messages <= 2\", message: \"conversation too long for this app\" }\n";
    let gw = gateway(&base(&up.url, apps)).await;
    let mut b = body();
    assert_eq!(
        gw.post("/v1/chat/completions", "kk", b.clone())
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    b["max_tokens"] = json!(1000);
    assert_eq!(
        gw.post("/v1/chat/completions", "kk", b)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let mut b = body();
    b["tools"] = json!([{"type": "function", "function": {"name": "shell", "parameters": {}}}]);
    assert_eq!(
        gw.post("/v1/chat/completions", "kk", b)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let mut b = body();
    b["messages"] = json!([{"role": "user", "content": "1"}, {"role": "assistant", "content": "2"}, {"role": "user", "content": "3"}]);
    let r = gw
        .post("/v1/chat/completions", "kk", b)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["error"]["message"], "conversation too long for this app");
    assert_eq!(up.hits(), 1);
}

#[tokio::test]
async fn admin_api_keys_status_and_reload() {
    let up = mock(false, Behavior::Ok).await;
    let apps = "      - id: bot\n        keys: [{ id: static, key: static-key }]\nadmin:\n  keys: [{ id: root, key: admin-key }]\n";
    let yaml = base(&up.url, apps);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kaproxy.yaml");
    std::fs::write(&path, &yaml).unwrap();
    let cfg = kaproxy::config::Config::parse(&yaml).unwrap();
    let state = kaproxy::server::AppState::with(
        kaproxy::runtime::Runtime::build(&cfg).unwrap(),
        kaproxy::auth::KeyStore::open(Some(dir.path().join("keys.json"))).unwrap(),
        Some(path.clone()),
    );
    let url = spawn(kaproxy::server::router(state)).await;
    let http = reqwest::Client::new();

    assert_eq!(
        http.get(format!("{url}/admin/status"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        http.get(format!("{url}/admin/status"))
            .bearer_auth("static-key")
            .send()
            .await
            .unwrap()
            .status(),
        401
    );

    let r: Value = http
        .post(format!("{url}/admin/keys"))
        .bearer_auth("admin-key")
        .json(&json!({"tenant": "acme", "app": "bot", "id": "ci", "allow_models": ["chat"]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let new_key = r["key"].as_str().unwrap().to_string();
    let call = |key: String, model: &'static str| {
        let http = http.clone();
        let url = url.clone();
        async move {
            let mut b = body();
            b["model"] = json!(model);
            http.post(format!("{url}/v1/chat/completions"))
                .bearer_auth(key)
                .json(&b)
                .send()
                .await
                .unwrap()
                .status()
        }
    };
    assert_eq!(call(new_key.clone(), "chat").await, 200);
    assert_eq!(
        call(new_key.clone(), "other").await,
        403,
        "key scoped to chat"
    );

    let list: Value = http
        .get(format!("{url}/admin/keys"))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["keys"][0]["id"], "ci");
    assert!(!list.to_string().contains(&new_key), "secret never listed");

    let st: Value = http
        .get(format!("{url}/admin/status"))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st["pools"]["chat"]["targets"][0]["id"], "p/m");

    // Revoke runtime key and a config key.
    http.delete(format!("{url}/admin/keys/ci"))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap();
    assert_eq!(call(new_key, "chat").await, 401);
    http.delete(format!("{url}/admin/keys/acme/bot/static"))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap();
    assert_eq!(call("static-key".into(), "chat").await, 401);

    // Reload picks up a new key; revocations persist across it.
    std::fs::write(
        &path,
        yaml.replace(
            "{ id: static, key: static-key }",
            "{ id: static, key: static-key }, { id: k2, key: second-key }",
        ),
    )
    .unwrap();
    let r = http
        .post(format!("{url}/admin/reload"))
        .bearer_auth("admin-key")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(call("second-key".into(), "chat").await, 200);
    assert_eq!(call("static-key".into(), "chat").await, 401);
    std::fs::write(&path, "not: [valid").unwrap();
    assert_eq!(
        http.post(format!("{url}/admin/reload"))
            .bearer_auth("admin-key")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(
        call("second-key".into(), "chat").await,
        200,
        "bad reload keeps old config"
    );
}

#[tokio::test]
async fn mtls_client_certificates_map_to_apps() {
    use rcgen::{
        BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, SanType,
    };
    let mut ca_params = CertificateParams::new(vec![]).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "test ca");
    let ca = CertifiedIssuer::self_signed(ca_params, KeyPair::generate().unwrap()).unwrap();

    let server_key = KeyPair::generate().unwrap();
    let server_cert = CertificateParams::new(vec!["localhost".into()])
        .unwrap()
        .signed_by(&server_key, &ca)
        .unwrap();
    let client_key = KeyPair::generate().unwrap();
    let mut cp = CertificateParams::new(vec![]).unwrap();
    cp.subject_alt_names = vec![SanType::URI(
        "spiffe://acme.test/ns/prod/sa/worker".try_into().unwrap(),
    )];
    cp.distinguished_name.push(DnType::CommonName, "worker");
    let client_cert = cp.signed_by(&client_key, &ca).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let w = |n: &str, c: String| {
        let p = dir.path().join(n);
        std::fs::write(&p, c).unwrap();
        p.to_string_lossy().to_string()
    };
    let (cert, key, ca_path) = (
        w("s.pem", server_cert.pem()),
        w("s.key", server_key.serialize_pem()),
        w("ca.pem", ca.pem()),
    );

    let up = mock(false, Behavior::Ok).await;
    let apps = "      - id: worker\n        auth: [{ type: mtls, subjects: [\"spiffe://acme.test/ns/prod/sa/worker\"] }]\n      - id: bot\n        keys: [{ id: k, key: kk }]\n";
    let yaml = base(&up.url, apps)
        + &format!("tls: {{ cert: \"{cert}\", key: \"{key}\", client_ca: \"{ca_path}\" }}\n");
    let cfg = kaproxy::config::Config::parse(&yaml).unwrap();
    let tls = kaproxy::tls::server_config(cfg.tls.as_ref().unwrap()).unwrap();
    let state = kaproxy::server::AppState::new(kaproxy::runtime::Runtime::build(&cfg).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(kaproxy::tls::serve(
        listener,
        kaproxy::server::router(state),
        tls,
        std::future::pending(),
    ));
    let url = format!("https://localhost:{port}/v1/chat/completions");

    let root = reqwest::Certificate::from_pem(ca.pem().as_bytes()).unwrap();
    let ident = reqwest::Identity::from_pem(
        format!("{}{}", client_cert.pem(), client_key.serialize_pem()).as_bytes(),
    )
    .unwrap();
    let with_cert = reqwest::Client::builder()
        .add_root_certificate(root.clone())
        .identity(ident)
        .build()
        .unwrap();
    let no_cert = reqwest::Client::builder()
        .add_root_certificate(root)
        .build()
        .unwrap();

    let r = with_cert.post(&url).json(&body()).send().await.unwrap();
    assert_eq!(r.status(), 200, "{:?}", r.text().await);
    assert_eq!(
        no_cert
            .post(&url)
            .json(&body())
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        no_cert
            .post(&url)
            .bearer_auth("kk")
            .json(&body())
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
}
