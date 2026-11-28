//! AWS support for Bedrock: SigV4 request signing and the `vnd.amazon.eventstream` framing.

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use crate::sse::SseEvent;

#[derive(Debug, Clone)]
pub struct AwsCreds {
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

fn hmac(key: &[u8], data: &str) -> Vec<u8> {
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("any key length");
    m.update(data.as_bytes());
    m.finalize().into_bytes().to_vec()
}

/// RFC 3986 encoding as SigV4 wants it (unreserved characters kept).
pub fn uri_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// `20150830T123600Z` and `20150830` for a Unix time.
pub fn amz_dates(unix: u64) -> (String, String) {
    let t = std::time::UNIX_EPOCH + std::time::Duration::from_secs(unix);
    let s = humantime::format_rfc3339_seconds(t).to_string(); // 2015-08-30T12:36:00Z
    let compact: String = s.chars().filter(|c| c.is_ascii_alphanumeric()).collect(); // 20150830T123600Z
    (compact.clone(), compact[..8].to_string())
}

/// Sign a request. `path` is the path as sent on the wire (already percent-encoded once);
/// `headers` are the headers to sign as lowercase (name, value), `host` included.
/// Returns the `Authorization` header value.
#[allow(clippy::too_many_arguments)]
pub fn sign(
    creds: &AwsCreds,
    service: &str,
    method: &str,
    path: &str,
    query: &str,
    headers: &[(String, String)],
    body: &[u8],
    amz_date: &str,
    date: &str,
) -> String {
    let mut hs: Vec<(String, String)> = headers
        .iter()
        .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    hs.sort();
    let canonical_headers: String = hs.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers = hs
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");
    // Non-S3 services: each path segment is encoded again on top of the wire encoding.
    let canonical_uri = path
        .split('/')
        .map(uri_encode)
        .collect::<Vec<_>>()
        .join("/");
    let payload_hash = hex::encode(Sha256::digest(body));
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let scope = format!("{date}/{}/{service}/aws4_request", creds.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );
    let k = hmac(format!("AWS4{}", creds.secret_access_key).as_bytes(), date);
    let k = hmac(&k, &creds.region);
    let k = hmac(&k, service);
    let k = hmac(&k, "aws4_request");
    let sig = hex::encode(hmac(&k, &string_to_sign));
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={sig}",
        creds.access_key_id
    )
}

/// Incremental decoder for `application/vnd.amazon.eventstream`. Bedrock
/// `invoke-with-response-stream` chunks carry `{"bytes": "<base64 provider event>"}`;
/// those are unwrapped into SSE-like events named after the inner `type`.
#[derive(Default)]
pub struct EventStreamParser {
    buf: Vec<u8>,
}

impl EventStreamParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        self.buf.extend_from_slice(chunk);
        let mut out = Vec::new();
        loop {
            if self.buf.len() < 12 {
                break;
            }
            let total = u32::from_be_bytes(self.buf[0..4].try_into().unwrap()) as usize;
            let hlen = u32::from_be_bytes(self.buf[4..8].try_into().unwrap()) as usize;
            if total < 16 || hlen > total - 16 {
                // Corrupt framing: drop everything rather than loop forever.
                self.buf.clear();
                out.push(error_event("malformed event stream frame"));
                break;
            }
            if self.buf.len() < total {
                break;
            }
            let msg: Vec<u8> = self.buf.drain(..total).collect();
            let headers = parse_headers(&msg[12..12 + hlen]);
            let payload = &msg[12 + hlen..total - 4];
            let get = |k: &str| {
                headers
                    .iter()
                    .find(|(n, _)| n == k)
                    .map(|(_, v)| v.as_str())
            };
            match get(":message-type") {
                Some("event") => {
                    let v: serde_json::Value = serde_json::from_slice(payload).unwrap_or_default();
                    if let Some(b64) = v.get("bytes").and_then(|b| b.as_str()) {
                        use base64::Engine;
                        if let Ok(inner) = base64::engine::general_purpose::STANDARD.decode(b64) {
                            let data = String::from_utf8_lossy(&inner).to_string();
                            let event = serde_json::from_str::<serde_json::Value>(&data)
                                .ok()
                                .and_then(|j| {
                                    j.get("type").and_then(|t| t.as_str()).map(str::to_string)
                                });
                            out.push(SseEvent { event, data });
                        }
                    }
                }
                Some("exception") | Some("error") => {
                    let msg = String::from_utf8_lossy(payload).to_string();
                    let kind = get(":exception-type")
                        .or(get(":error-code"))
                        .unwrap_or("api_error")
                        .to_string();
                    let v: serde_json::Value =
                        serde_json::from_str(&msg).unwrap_or(serde_json::json!({"message": msg}));
                    let m = v
                        .get("message")
                        .and_then(|m| m.as_str())
                        .unwrap_or("upstream error");
                    out.push(SseEvent {
                        event: Some("error".into()),
                        data: serde_json::json!({"type": "error", "error": {"type": kind, "message": m}}).to_string(),
                    });
                }
                _ => {}
            }
        }
        out
    }
}

fn error_event(msg: &str) -> SseEvent {
    SseEvent {
        event: Some("error".into()),
        data: serde_json::json!({"type": "error", "error": {"type": "api_error", "message": msg}})
            .to_string(),
    }
}

/// Only string headers (type 7) matter for Bedrock; others are skipped by length.
fn parse_headers(mut b: &[u8]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    while !b.is_empty() {
        let nlen = b[0] as usize;
        if b.len() < 1 + nlen + 1 {
            break;
        }
        let name = String::from_utf8_lossy(&b[1..1 + nlen]).to_string();
        let ty = b[1 + nlen];
        b = &b[2 + nlen..];
        let skip = match ty {
            0 | 1 => 0,
            2 => 1,
            3 => 2,
            4 => 4,
            5 | 8 => 8,
            9 => 16,
            6 | 7 => {
                if b.len() < 2 {
                    break;
                }
                let l = u16::from_be_bytes([b[0], b[1]]) as usize;
                if b.len() < 2 + l {
                    break;
                }
                if ty == 7 {
                    out.push((name, String::from_utf8_lossy(&b[2..2 + l]).to_string()));
                }
                2 + l
            }
            _ => break,
        };
        if b.len() < skip {
            break;
        }
        b = &b[skip..];
    }
    out
}

/// Build one event-stream frame (used by tests and mocks).
pub fn encode_frame(headers: &[(&str, &str)], payload: &[u8]) -> Vec<u8> {
    let mut h = Vec::new();
    for (k, v) in headers {
        h.push(k.len() as u8);
        h.extend_from_slice(k.as_bytes());
        h.push(7);
        h.extend_from_slice(&(v.len() as u16).to_be_bytes());
        h.extend_from_slice(v.as_bytes());
    }
    let total = 12 + h.len() + payload.len() + 4;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.extend_from_slice(&(h.len() as u32).to_be_bytes());
    let prelude_crc = crc32fast::hash(&out);
    out.extend_from_slice(&prelude_crc.to_be_bytes());
    out.extend_from_slice(&h);
    out.extend_from_slice(payload);
    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn creds() -> AwsCreds {
        AwsCreds {
            region: "us-east-1".into(),
            access_key_id: "AKIDEXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
        }
    }

    /// AWS SigV4 test suite, `post-vanilla`.
    #[test]
    fn sigv4_post_vanilla() {
        let auth = sign(
            &creds(),
            "service",
            "POST",
            "/",
            "",
            &[
                ("host".into(), "example.amazonaws.com".into()),
                ("x-amz-date".into(), "20150830T123600Z".into()),
            ],
            b"",
            "20150830T123600Z",
            "20150830",
        );
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b"
        );
    }

    #[test]
    fn amz_date_format() {
        assert_eq!(
            amz_dates(1440938160),
            ("20150830T123600Z".into(), "20150830".into())
        );
    }

    #[test]
    fn event_stream_roundtrip_split() {
        use base64::Engine;
        let inner =
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}"#;
        let payload =
            serde_json::json!({"bytes": base64::engine::general_purpose::STANDARD.encode(inner)})
                .to_string();
        let f = encode_frame(
            &[(":message-type", "event"), (":event-type", "chunk")],
            payload.as_bytes(),
        );
        let mut p = EventStreamParser::new();
        let (a, b) = f.split_at(7);
        assert!(p.feed(a).is_empty());
        let evs = p.feed(b);
        assert_eq!(evs[0].event.as_deref(), Some("content_block_delta"));
        assert_eq!(evs[0].data, inner);
        let ex = encode_frame(
            &[
                (":message-type", "exception"),
                (":exception-type", "throttlingException"),
            ],
            br#"{"message":"slow down"}"#,
        );
        let evs = p.feed(&ex);
        assert!(evs[0].data.contains("throttlingException") && evs[0].data.contains("slow down"));
    }
}
