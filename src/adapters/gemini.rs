//! Google Gemini (AI Studio / Vertex) `generateContent` adapter.

use std::collections::HashMap;

use bytes::Bytes;
use serde_json::{Map, Value, json};

use crate::ir::*;
use crate::sse::{SseEvent, frame};

/// JSON Schema keywords Gemini's OpenAPI-subset schema rejects.
const UNSUPPORTED_SCHEMA_KEYS: &[&str] = &[
    "$schema",
    "$id",
    "additionalProperties",
    "$defs",
    "definitions",
    "$comment",
];

fn clean_schema(v: &Value) -> Value {
    match v {
        Value::Object(m) => Value::Object(
            m.iter()
                .filter(|(k, _)| !UNSUPPORTED_SCHEMA_KEYS.contains(&k.as_str()))
                .map(|(k, v)| (k.clone(), clean_schema(v)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(clean_schema).collect()),
        o => o.clone(),
    }
}

fn parts_text(parts: &Value) -> String {
    parts
        .as_array()
        .map(|ps| {
            ps.iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("")
        })
        .unwrap_or_default()
}

pub fn decode_request(body: &Value) -> Result<Request, String> {
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let contents = body
        .get("contents")
        .and_then(Value::as_array)
        .ok_or("missing field `contents`")?;
    let mut dropped = Vec::new();
    let mut messages: Vec<Message> = Vec::new();
    // Gemini function calls may lack ids; give them stable ones and map responses by name.
    let mut last_call_id: HashMap<String, String> = HashMap::new();
    let mut n = 0usize;
    for c in contents {
        let role = match c.get("role").and_then(Value::as_str) {
            Some("model") => Role::Assistant,
            _ => Role::User,
        };
        let mut parts = Vec::new();
        for p in c
            .get("parts")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if let Some(t) = p.get("text").and_then(Value::as_str) {
                if p.get("thought").and_then(Value::as_bool) == Some(true) {
                    parts.push(Part::Reasoning {
                        text: t.to_string(),
                        signature: None,
                    });
                } else {
                    parts.push(Part::Text(t.to_string()));
                }
            } else if let Some(d) = p.get("inlineData") {
                parts.push(Part::Image(ImageSource::Base64 {
                    media_type: d
                        .get("mimeType")
                        .and_then(Value::as_str)
                        .unwrap_or("image/png")
                        .to_string(),
                    data: d
                        .get("data")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                }));
            } else if let Some(d) = p.get("fileData") {
                parts.push(Part::Image(ImageSource::Url(
                    d.get("fileUri")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                )));
            } else if let Some(fc) = p.get("functionCall") {
                let name = fc
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let id = fc
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        n += 1;
                        format!("call_{name}_{n}")
                    });
                last_call_id.insert(name.clone(), id.clone());
                parts.push(Part::ToolCall {
                    id,
                    name,
                    arguments: fc
                        .get("args")
                        .cloned()
                        .unwrap_or_else(|| json!({}))
                        .to_string(),
                });
            } else if let Some(fr) = p.get("functionResponse") {
                let name = fr.get("name").and_then(Value::as_str).unwrap_or("");
                let call_id = fr
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| last_call_id.get(name).cloned())
                    .unwrap_or_else(|| name.to_string());
                let resp = fr.get("response").cloned().unwrap_or(Value::Null);
                let content = match resp.get("content").or_else(|| resp.get("result")) {
                    Some(Value::String(s)) => s.clone(),
                    _ => resp.to_string(),
                };
                parts.push(Part::ToolResult {
                    call_id,
                    content,
                    is_error: resp.get("error").is_some(),
                });
            } else {
                dropped.push("unsupported part".to_string());
            }
        }
        messages.push(Message {
            role,
            content: parts,
        });
    }

    let tools: Vec<Tool> = body
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .flat_map(|t| {
            t.get("functionDeclarations")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        })
        .map(|f| Tool {
            name: f
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            description: f
                .get("description")
                .and_then(Value::as_str)
                .map(str::to_string),
            parameters: f
                .get("parameters")
                .or_else(|| f.get("parametersJsonSchema"))
                .cloned()
                .unwrap_or_else(|| json!({"type": "object"})),
        })
        .collect();
    let fcc = body
        .get("toolConfig")
        .and_then(|t| t.get("functionCallingConfig"));
    let tool_choice = fcc.and_then(|c| match c.get("mode").and_then(Value::as_str) {
        Some("AUTO") => Some(ToolChoice::Auto),
        Some("NONE") => Some(ToolChoice::None),
        Some("ANY") => match c.get("allowedFunctionNames").and_then(Value::as_array) {
            Some(n) if n.len() == 1 => n[0].as_str().map(|s| ToolChoice::Tool(s.to_string())),
            _ => Some(ToolChoice::Required),
        },
        _ => None,
    });
    let gc = body.get("generationConfig").cloned().unwrap_or(Value::Null);
    for k in [
        "responseMimeType",
        "responseSchema",
        "topK",
        "candidateCount",
        "thinkingConfig",
    ] {
        if gc.get(k).is_some() {
            dropped.push(k.to_string());
        }
    }
    if body.get("safetySettings").is_some() {
        dropped.push("safetySettings".into());
    }
    Ok(Request {
        model,
        system: body
            .get("systemInstruction")
            .map(|s| parts_text(s.get("parts").unwrap_or(&Value::Null)))
            .filter(|s| !s.is_empty()),
        messages,
        tools,
        tool_choice,
        parallel_tool_calls: None,
        max_tokens: gc.get("maxOutputTokens").and_then(Value::as_u64),
        temperature: gc.get("temperature").and_then(Value::as_f64),
        top_p: gc.get("topP").and_then(Value::as_f64),
        stop: gc
            .get("stopSequences")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        stream: body.get("stream").and_then(Value::as_bool).unwrap_or(false),
        user: None,
        dropped,
    })
}

fn inline(src: &ImageSource) -> Value {
    match src {
        ImageSource::Base64 { media_type, data } => {
            json!({"inlineData": {"mimeType": media_type, "data": data}})
        }
        ImageSource::Url(u) => {
            let mime = if u.ends_with(".png") {
                "image/png"
            } else if u.ends_with(".webp") {
                "image/webp"
            } else {
                "image/jpeg"
            };
            json!({"fileData": {"mimeType": mime, "fileUri": u}})
        }
    }
}

/// Body for `models/{model}:generateContent`. The model goes in the URL, not the body.
pub fn encode_request(req: &Request) -> Value {
    let names: HashMap<&str, &str> = req
        .messages
        .iter()
        .flat_map(|m| &m.content)
        .filter_map(|p| match p {
            Part::ToolCall { id, name, .. } => Some((id.as_str(), name.as_str())),
            _ => None,
        })
        .collect();
    let mut contents: Vec<Value> = Vec::new();
    for m in &req.messages {
        let role = if m.role == Role::User {
            "user"
        } else {
            "model"
        };
        let mut parts = Vec::new();
        for p in &m.content {
            match p {
                Part::Text(t) if !t.is_empty() => parts.push(json!({"text": t})),
                Part::Image(src) => parts.push(inline(src)),
                Part::ToolCall {
                    name, arguments, ..
                } => {
                    let args: Value = serde_json::from_str(arguments).unwrap_or_else(|_| json!({}));
                    parts.push(json!({"functionCall": {"name": name, "args": args}}))
                }
                Part::ToolResult {
                    call_id, content, ..
                } => {
                    let name = names
                        .get(call_id.as_str())
                        .copied()
                        .unwrap_or(call_id.as_str());
                    let response = serde_json::from_str::<Value>(content)
                        .ok()
                        .filter(Value::is_object)
                        .unwrap_or_else(|| json!({"content": content}));
                    parts.push(json!({"functionResponse": {"name": name, "response": response}}))
                }
                _ => {}
            }
        }
        if parts.is_empty() {
            continue;
        }
        if let Some(last) = contents.last_mut()
            && last["role"] == role
        {
            last["parts"].as_array_mut().unwrap().extend(parts);
            continue;
        }
        contents.push(json!({"role": role, "parts": parts}));
    }
    let mut out = json!({"contents": contents});
    if let Some(s) = &req.system {
        out["systemInstruction"] = json!({"parts": [{"text": s}]});
    }
    if !req.tools.is_empty() {
        let decls: Vec<Value> = req
            .tools
            .iter()
            .map(|t| {
                let mut d = json!({"name": t.name, "parameters": clean_schema(&t.parameters)});
                if let Some(desc) = &t.description {
                    d["description"] = json!(desc);
                }
                d
            })
            .collect();
        out["tools"] = json!([{"functionDeclarations": decls}]);
        if let Some(tc) = &req.tool_choice {
            out["toolConfig"] = json!({"functionCallingConfig": match tc {
                ToolChoice::Auto => json!({"mode": "AUTO"}),
                ToolChoice::None => json!({"mode": "NONE"}),
                ToolChoice::Required => json!({"mode": "ANY"}),
                ToolChoice::Tool(n) => json!({"mode": "ANY", "allowedFunctionNames": [n]}),
            }});
        }
    }
    let mut gc = Map::new();
    if let Some(m) = req.max_tokens {
        gc.insert("maxOutputTokens".into(), json!(m));
    }
    if let Some(t) = req.temperature {
        gc.insert("temperature".into(), json!(t));
    }
    if let Some(t) = req.top_p {
        gc.insert("topP".into(), json!(t));
    }
    if !req.stop.is_empty() {
        gc.insert("stopSequences".into(), json!(req.stop));
    }
    if !gc.is_empty() {
        out["generationConfig"] = Value::Object(gc);
    }
    out
}

pub fn usage_from(v: &Value) -> Usage {
    let Some(u) = v.get("usageMetadata") else {
        return Usage::default();
    };
    let g = |k: &str| u.get(k).and_then(Value::as_u64).unwrap_or(0);
    Usage {
        input_tokens: g("promptTokenCount"),
        // Thinking tokens are billed as output.
        output_tokens: g("candidatesTokenCount") + g("thoughtsTokenCount"),
        cached_input_tokens: g("cachedContentTokenCount"),
    }
}

fn stop_from(s: &str) -> StopReason {
    match s {
        "STOP" => StopReason::EndTurn,
        "MAX_TOKENS" => StopReason::MaxTokens,
        "SAFETY" | "RECITATION" | "BLOCKLIST" | "PROHIBITED_CONTENT" | "SPII" => {
            StopReason::ContentFilter
        }
        o => StopReason::Other(o.to_string()),
    }
}

fn stop_to(s: &StopReason) -> &str {
    match s {
        StopReason::EndTurn | StopReason::StopSequence | StopReason::ToolUse => "STOP",
        StopReason::MaxTokens => "MAX_TOKENS",
        StopReason::ContentFilter => "SAFETY",
        StopReason::Other(o) => o.as_str(),
    }
}

fn candidate_parts(v: &Value) -> Vec<Value> {
    v.get("candidates")
        .and_then(|c| c.get(0))
        .and_then(|c| c.get("content"))
        .and_then(|c| c.get("parts"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

pub fn decode_response(v: &Value) -> Result<Response, String> {
    let cand = v.get("candidates").and_then(|c| c.get(0)).ok_or_else(|| {
        v.get("promptFeedback")
            .map_or("response has no candidates".to_string(), |f| {
                format!("prompt blocked: {f}")
            })
    })?;
    let mut content = Vec::new();
    let mut has_call = false;
    for (i, p) in candidate_parts(v).iter().enumerate() {
        if let Some(t) = p.get("text").and_then(Value::as_str) {
            if p.get("thought").and_then(Value::as_bool) == Some(true) {
                content.push(Part::Reasoning {
                    text: t.to_string(),
                    signature: None,
                });
            } else {
                content.push(Part::Text(t.to_string()));
            }
        } else if let Some(fc) = p.get("functionCall") {
            has_call = true;
            let name = fc
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            content.push(Part::ToolCall {
                id: fc
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("call_{name}_{i}")),
                name,
                arguments: fc
                    .get("args")
                    .cloned()
                    .unwrap_or_else(|| json!({}))
                    .to_string(),
            });
        }
    }
    let mut stop = cand
        .get("finishReason")
        .and_then(Value::as_str)
        .map_or(StopReason::EndTurn, stop_from);
    if has_call && stop == StopReason::EndTurn {
        stop = StopReason::ToolUse;
    }
    Ok(Response {
        id: v
            .get("responseId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        model: v
            .get("modelVersion")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        content,
        stop,
        usage: usage_from(v),
    })
}

fn usage_json(u: &Usage) -> Value {
    json!({
        "promptTokenCount": u.input_tokens,
        "candidatesTokenCount": u.output_tokens,
        "totalTokenCount": u.total(),
        "cachedContentTokenCount": u.cached_input_tokens,
    })
}

pub fn encode_response(r: &Response, model: &str) -> Value {
    let parts: Vec<Value> = r
        .content
        .iter()
        .filter_map(|p| match p {
            Part::Text(t) => Some(json!({"text": t})),
            Part::ToolCall { name, arguments, .. } => Some(json!({"functionCall": {"name": name, "args": serde_json::from_str::<Value>(arguments).unwrap_or_else(|_| json!({}))}})),
            _ => None,
        })
        .collect();
    json!({
        "candidates": [{"content": {"role": "model", "parts": parts}, "finishReason": stop_to(&r.stop), "index": 0}],
        "usageMetadata": usage_json(&r.usage),
        "modelVersion": model,
        "responseId": r.id,
    })
}

/// Decodes upstream `streamGenerateContent?alt=sse` chunks into IR events.
#[derive(Default)]
pub struct StreamDecoder {
    started: bool,
    tools: usize,
    saw_call: bool,
}

impl StreamDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, ev: &SseEvent) -> Vec<StreamEvent> {
        let mut out = Vec::new();
        let v: Value = match serde_json::from_str(&ev.data) {
            Ok(v) => v,
            Err(_) => return out,
        };
        if let Some(e) = v.get("error") {
            out.push(StreamEvent::Error {
                kind: e
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("api_error")
                    .to_string(),
                message: e
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("upstream error")
                    .to_string(),
            });
            return out;
        }
        if !self.started {
            self.started = true;
            out.push(StreamEvent::Start {
                id: v
                    .get("responseId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                model: v
                    .get("modelVersion")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            });
        }
        for p in candidate_parts(&v) {
            if let Some(t) = p.get("text").and_then(Value::as_str) {
                if p.get("thought").and_then(Value::as_bool) == Some(true) {
                    out.push(StreamEvent::ReasoningDelta(t.to_string()));
                } else if !t.is_empty() {
                    out.push(StreamEvent::TextDelta(t.to_string()));
                }
            } else if let Some(fc) = p.get("functionCall") {
                // Gemini sends each call whole.
                let index = self.tools;
                self.tools += 1;
                self.saw_call = true;
                let name = fc
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                out.push(StreamEvent::ToolCallStart {
                    index,
                    id: fc
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("call_{name}_{index}")),
                    name,
                });
                out.push(StreamEvent::ToolCallArgsDelta {
                    index,
                    partial: fc
                        .get("args")
                        .cloned()
                        .unwrap_or_else(|| json!({}))
                        .to_string(),
                });
            }
        }
        let u = usage_from(&v);
        if u != Usage::default() {
            out.push(StreamEvent::Usage(u));
        }
        if let Some(fr) = v
            .get("candidates")
            .and_then(|c| c.get(0))
            .and_then(|c| c.get("finishReason"))
            .and_then(Value::as_str)
        {
            let mut s = stop_from(fr);
            if self.saw_call && s == StopReason::EndTurn {
                s = StopReason::ToolUse;
            }
            out.push(StreamEvent::Stop(s));
        }
        out
    }
}

/// Encodes IR events as Gemini SSE chunks. Tool calls are buffered until complete,
/// because Gemini clients expect whole `functionCall` parts.
pub struct StreamEncoder {
    model: String,
    id: String,
    pending: Vec<(String, String)>,
    stop: Option<StopReason>,
    usage: Usage,
    finished: bool,
}

impl StreamEncoder {
    pub fn new(model: &str) -> Self {
        Self {
            model: model.to_string(),
            id: uuid::Uuid::new_v4().simple().to_string(),
            pending: Vec::new(),
            stop: None,
            usage: Usage::default(),
            finished: false,
        }
    }

    fn chunk(&self, parts: Vec<Value>, finish: Option<&str>, usage: bool) -> Bytes {
        let mut cand = json!({"content": {"role": "model", "parts": parts}, "index": 0});
        if let Some(f) = finish {
            cand["finishReason"] = json!(f);
        }
        let mut v =
            json!({"candidates": [cand], "modelVersion": self.model, "responseId": self.id});
        if usage {
            v["usageMetadata"] = usage_json(&self.usage);
        }
        frame(None, &v.to_string())
    }

    fn flush_tools(&mut self) -> Option<Bytes> {
        if self.pending.is_empty() {
            return None;
        }
        let parts = self
            .pending
            .drain(..)
            .map(|(name, args)| json!({"functionCall": {"name": name, "args": serde_json::from_str::<Value>(&args).unwrap_or_else(|_| json!({}))}}))
            .collect();
        Some(self.chunk(parts, None, false))
    }

    pub fn encode(&mut self, ev: StreamEvent) -> Vec<Bytes> {
        let mut out = Vec::new();
        if self.finished {
            return out;
        }
        match ev {
            StreamEvent::Start { .. } | StreamEvent::ReasoningDelta(_) => {}
            StreamEvent::TextDelta(t) => {
                out.extend(self.flush_tools());
                out.push(self.chunk(vec![json!({"text": t})], None, false));
            }
            StreamEvent::ToolCallStart { name, .. } => self.pending.push((name, String::new())),
            StreamEvent::ToolCallArgsDelta { index, partial } => {
                let n = self.pending.len();
                // Indexes are ordinals; pending holds the calls not yet flushed, in order.
                if let Some(p) = self.pending.get_mut(index.min(n.saturating_sub(1))) {
                    p.1.push_str(&partial);
                }
            }
            StreamEvent::Usage(u) => self.usage.merge(&u),
            StreamEvent::Stop(s) => self.stop = Some(s),
            StreamEvent::Error { kind, message } => {
                out.push(frame(None, &error_body(&kind, &message).to_string()));
                self.finished = true;
            }
            StreamEvent::Done => {
                out.extend(self.flush_tools());
                let stop = self.stop.clone().unwrap_or(StopReason::EndTurn);
                out.push(self.chunk(vec![], Some(stop_to(&stop)), true));
                self.finished = true;
            }
        }
        out
    }
}

pub fn error_body(kind: &str, message: &str) -> Value {
    let code = match kind {
        "authentication_error" => 401,
        "permission_error" => 403,
        "not_found_error" => 404,
        "rate_limit_error" => 429,
        "invalid_request_error" => 400,
        "overloaded_error" => 503,
        _ => 500,
    };
    json!({"error": {"code": code, "message": message, "status": kind}})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_with_tools() {
        let body = json!({
            "systemInstruction": {"parts": [{"text": "sys"}]},
            "contents": [
                {"role": "user", "parts": [{"text": "weather?"}]},
                {"role": "model", "parts": [{"functionCall": {"name": "get_weather", "args": {"city": "Paris"}}}]},
                {"role": "user", "parts": [{"functionResponse": {"name": "get_weather", "response": {"temp": 20}}}]}
            ],
            "tools": [{"functionDeclarations": [{"name": "get_weather", "parameters": {"type": "object"}}]}],
            "toolConfig": {"functionCallingConfig": {"mode": "ANY"}},
            "generationConfig": {"maxOutputTokens": 99, "stopSequences": ["X"]}
        });
        let r = decode_request(&body).unwrap();
        assert_eq!(r.system.as_deref(), Some("sys"));
        assert_eq!(r.max_tokens, Some(99));
        assert_eq!(r.tool_choice, Some(ToolChoice::Required));
        let Part::ToolCall { id, .. } = &r.messages[1].content[0] else {
            panic!()
        };
        let Part::ToolResult {
            call_id, content, ..
        } = &r.messages[2].content[0]
        else {
            panic!()
        };
        assert_eq!(id, call_id, "functionResponse mapped to the call by name");
        assert_eq!(content, "{\"temp\":20}");

        let out = encode_request(&r);
        assert_eq!(
            out["contents"][2]["parts"][0]["functionResponse"]["name"],
            "get_weather"
        );
        assert_eq!(
            out["contents"][2]["parts"][0]["functionResponse"]["response"]["temp"],
            20
        );
        assert_eq!(out["generationConfig"]["maxOutputTokens"], 99);
    }

    #[test]
    fn strips_unsupported_schema_keys() {
        let s = clean_schema(
            &json!({"$schema": "x", "type": "object", "additionalProperties": false, "properties": {"a": {"type": "string", "additionalProperties": true}}}),
        );
        assert_eq!(
            s,
            json!({"type": "object", "properties": {"a": {"type": "string"}}})
        );
    }

    #[test]
    fn stream_decode_and_encode() {
        let mut d = StreamDecoder::new();
        let ev = |s: Value| SseEvent {
            event: None,
            data: s.to_string(),
        };
        let a = d.feed(&ev(json!({"candidates": [{"content": {"parts": [{"text": "Hi"}]}}], "usageMetadata": {"promptTokenCount": 5}})));
        assert!(matches!(a[0], StreamEvent::Start { .. }));
        assert_eq!(a[1], StreamEvent::TextDelta("Hi".into()));
        let b = d.feed(&ev(json!({"candidates": [{"content": {"parts": [{"functionCall": {"name": "f", "args": {"x": 1}}}]}, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 3}})));
        assert!(b.contains(&StreamEvent::Stop(StopReason::ToolUse)));

        let mut e = StreamEncoder::new("m");
        let mut frames = Vec::new();
        for x in a.into_iter().chain(b) {
            frames.extend(e.encode(x));
        }
        frames.extend(e.encode(StreamEvent::Done));
        let all: String = frames
            .iter()
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect();
        assert!(
            all.contains("\"functionCall\":{\"args\":{\"x\":1},\"name\":\"f\"}")
                || all.contains("\"name\":\"f\"")
        );
        assert!(all.contains("\"finishReason\":\"STOP\""));
        assert!(all.contains("\"candidatesTokenCount\":3"));
    }
}
