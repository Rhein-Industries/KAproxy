//! Anthropic Messages adapter.

use std::collections::HashMap;

use bytes::Bytes;
use serde_json::{Value, json};

use crate::ir::*;
use crate::sse::{SseEvent, frame};

fn blocks_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Array(bs) => bs
            .iter()
            .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|b| b.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

pub fn decode_request(body: &Value) -> Result<Request, String> {
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .ok_or("missing field `model`")?
        .to_string();
    let raw = body
        .get("messages")
        .and_then(Value::as_array)
        .ok_or("missing field `messages`")?;
    let mut dropped = Vec::new();
    let mut messages: Vec<Message> = Vec::new();

    for m in raw {
        let role = match m.get("role").and_then(Value::as_str) {
            Some("user") => Role::User,
            Some("assistant") => Role::Assistant,
            Some(o) => return Err(format!("unsupported message role `{o}`")),
            None => return Err("message without role".into()),
        };
        let mut parts = Vec::new();
        match m.get("content") {
            Some(Value::String(s)) => parts.push(Part::Text(s.clone())),
            Some(Value::Array(blocks)) => {
                for b in blocks {
                    match b.get("type").and_then(Value::as_str) {
                        Some("text") => parts.push(Part::Text(
                            b.get("text")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                        )),
                        Some("image") => {
                            let src = b.get("source").unwrap_or(&Value::Null);
                            let s = match src.get("type").and_then(Value::as_str) {
                                Some("base64") => ImageSource::Base64 {
                                    media_type: src
                                        .get("media_type")
                                        .and_then(Value::as_str)
                                        .unwrap_or("image/png")
                                        .to_string(),
                                    data: src
                                        .get("data")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_string(),
                                },
                                _ => ImageSource::Url(
                                    src.get("url")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_string(),
                                ),
                            };
                            parts.push(Part::Image(s));
                        }
                        Some("tool_use") => parts.push(Part::ToolCall {
                            id: b
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            name: b
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            arguments: b
                                .get("input")
                                .cloned()
                                .unwrap_or_else(|| json!({}))
                                .to_string(),
                        }),
                        Some("tool_result") => parts.push(Part::ToolResult {
                            call_id: b
                                .get("tool_use_id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            content: blocks_text(b.get("content").unwrap_or(&Value::Null)),
                            is_error: b.get("is_error").and_then(Value::as_bool).unwrap_or(false),
                        }),
                        Some("thinking") => parts.push(Part::Reasoning {
                            text: b
                                .get("thinking")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            signature: b
                                .get("signature")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                        }),
                        Some(o) => dropped.push(format!("content block `{o}`")),
                        None => {}
                    }
                }
            }
            _ => {}
        }
        messages.push(Message {
            role,
            content: parts,
        });
    }

    let mut tools = Vec::new();
    if let Some(ts) = body.get("tools").and_then(Value::as_array) {
        for t in ts {
            match t.get("input_schema") {
                Some(schema) => tools.push(Tool {
                    name: t
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    description: t
                        .get("description")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    parameters: schema.clone(),
                }),
                None => dropped.push(format!(
                    "server tool `{}`",
                    t.get("type").and_then(Value::as_str).unwrap_or("unknown")
                )),
            }
        }
    }

    let mut parallel_tool_calls = None;
    let tool_choice = body.get("tool_choice").and_then(|tc| {
        if tc.get("disable_parallel_tool_use").and_then(Value::as_bool) == Some(true) {
            parallel_tool_calls = Some(false);
        }
        match tc.get("type").and_then(Value::as_str) {
            Some("auto") => Some(ToolChoice::Auto),
            Some("any") => Some(ToolChoice::Required),
            Some("none") => Some(ToolChoice::None),
            Some("tool") => tc
                .get("name")
                .and_then(Value::as_str)
                .map(|n| ToolChoice::Tool(n.to_string())),
            _ => None,
        }
    });

    for key in ["top_k", "thinking"] {
        if body.get(key).is_some_and(|v| !v.is_null()) {
            dropped.push(key.to_string());
        }
    }

    let system = match body.get("system") {
        None | Some(Value::Null) => None,
        Some(v) => Some(blocks_text(v)).filter(|s| !s.is_empty()),
    };

    Ok(Request {
        model,
        system,
        messages,
        tools,
        tool_choice,
        parallel_tool_calls,
        max_tokens: body.get("max_tokens").and_then(Value::as_u64),
        temperature: body.get("temperature").and_then(Value::as_f64),
        top_p: body.get("top_p").and_then(Value::as_f64),
        stop: body
            .get("stop_sequences")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        stream: body.get("stream").and_then(Value::as_bool).unwrap_or(false),
        user: body
            .get("metadata")
            .and_then(|m| m.get("user_id"))
            .and_then(Value::as_str)
            .map(str::to_string),
        dropped,
    })
}

fn image_block(src: &ImageSource) -> Value {
    match src {
        ImageSource::Base64 { media_type, data } => {
            json!({"type": "image", "source": {"type": "base64", "media_type": media_type, "data": data}})
        }
        ImageSource::Url(u) => json!({"type": "image", "source": {"type": "url", "url": u}}),
    }
}

pub fn encode_request(req: &Request, model: &str, default_max_tokens: u64) -> Value {
    let mut msgs: Vec<Value> = Vec::new();
    for m in &req.messages {
        let mut blocks = Vec::new();
        // Anthropic wants tool_result blocks first in a user turn.
        for p in &m.content {
            if let Part::ToolResult {
                call_id,
                content,
                is_error,
            } = p
            {
                let mut b =
                    json!({"type": "tool_result", "tool_use_id": call_id, "content": content});
                if *is_error {
                    b["is_error"] = json!(true);
                }
                blocks.push(b);
            }
        }
        for p in &m.content {
            match p {
                Part::Text(t) if !t.is_empty() => blocks.push(json!({"type": "text", "text": t})),
                Part::Image(src) => blocks.push(image_block(src)),
                Part::ToolCall {
                    id,
                    name,
                    arguments,
                } => {
                    let input: Value =
                        serde_json::from_str(arguments).unwrap_or_else(|_| json!({}));
                    blocks.push(json!({"type": "tool_use", "id": id, "name": name, "input": input}))
                }
                Part::Reasoning {
                    text,
                    signature: Some(sig),
                } => blocks.push(json!({"type": "thinking", "thinking": text, "signature": sig})),
                _ => {}
            }
        }
        if blocks.is_empty() {
            continue;
        }
        let role = if m.role == Role::User {
            "user"
        } else {
            "assistant"
        };
        // Merge consecutive same-role turns.
        if let Some(last) = msgs.last_mut()
            && last["role"] == role
        {
            last["content"].as_array_mut().unwrap().extend(blocks);
            continue;
        }
        msgs.push(json!({"role": role, "content": blocks}));
    }

    let mut out = json!({
        "model": model,
        "messages": msgs,
        "max_tokens": req.max_tokens.unwrap_or(default_max_tokens),
    });
    if let Some(s) = &req.system {
        out["system"] = json!(s);
    }
    if !req.tools.is_empty() {
        out["tools"] = req
            .tools
            .iter()
            .map(|t| {
                let mut v = json!({"name": t.name, "input_schema": t.parameters});
                if let Some(d) = &t.description {
                    v["description"] = json!(d);
                }
                v
            })
            .collect();
        let mut tc = match &req.tool_choice {
            Some(ToolChoice::None) => json!({"type": "none"}),
            Some(ToolChoice::Required) => json!({"type": "any"}),
            Some(ToolChoice::Tool(n)) => json!({"type": "tool", "name": n}),
            Some(ToolChoice::Auto) | None => json!({"type": "auto"}),
        };
        if req.parallel_tool_calls == Some(false) {
            tc["disable_parallel_tool_use"] = json!(true);
        }
        if req.tool_choice.is_some() || req.parallel_tool_calls == Some(false) {
            out["tool_choice"] = tc;
        }
    }
    if let Some(t) = req.temperature {
        out["temperature"] = json!(t);
    }
    if let Some(t) = req.top_p {
        out["top_p"] = json!(t);
    }
    if !req.stop.is_empty() {
        out["stop_sequences"] = json!(req.stop);
    }
    if let Some(u) = &req.user {
        out["metadata"] = json!({"user_id": u});
    }
    if req.stream {
        out["stream"] = json!(true);
    }
    out
}

pub fn usage_of(u: &Value) -> Usage {
    let g = |k: &str| u.get(k).and_then(Value::as_u64).unwrap_or(0);
    let cached = g("cache_read_input_tokens");
    let base = g("input_tokens");
    let input = if base + cached + g("cache_creation_input_tokens") > 0 {
        base + cached + g("cache_creation_input_tokens")
    } else {
        0
    };
    Usage {
        input_tokens: input,
        output_tokens: g("output_tokens"),
        cached_input_tokens: cached,
    }
}

pub fn usage_from(v: &Value) -> Usage {
    v.get("usage").map(usage_of).unwrap_or_default()
}

fn usage_json(u: &Usage) -> Value {
    json!({
        "input_tokens": u.input_tokens.saturating_sub(u.cached_input_tokens),
        "output_tokens": u.output_tokens,
        "cache_read_input_tokens": u.cached_input_tokens,
        "cache_creation_input_tokens": 0,
    })
}

fn stop_from(s: Option<&str>) -> StopReason {
    match s {
        Some("end_turn") | None => StopReason::EndTurn,
        Some("max_tokens") => StopReason::MaxTokens,
        Some("tool_use") => StopReason::ToolUse,
        Some("stop_sequence") => StopReason::StopSequence,
        Some("refusal") => StopReason::ContentFilter,
        Some(o) => StopReason::Other(o.to_string()),
    }
}

fn stop_to(s: &StopReason) -> &str {
    match s {
        StopReason::EndTurn => "end_turn",
        StopReason::MaxTokens => "max_tokens",
        StopReason::ToolUse => "tool_use",
        StopReason::StopSequence => "stop_sequence",
        StopReason::ContentFilter => "refusal",
        StopReason::Other(o) => o.as_str(),
    }
}

pub fn decode_response(v: &Value) -> Result<Response, String> {
    let blocks = v
        .get("content")
        .and_then(Value::as_array)
        .ok_or("response has no content")?;
    let mut content = Vec::new();
    for b in blocks {
        match b.get("type").and_then(Value::as_str) {
            Some("text") => content.push(Part::Text(
                b.get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            )),
            Some("tool_use") => content.push(Part::ToolCall {
                id: b
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                name: b
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                arguments: b
                    .get("input")
                    .cloned()
                    .unwrap_or_else(|| json!({}))
                    .to_string(),
            }),
            Some("thinking") => content.push(Part::Reasoning {
                text: b
                    .get("thinking")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                signature: b
                    .get("signature")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            }),
            _ => {}
        }
    }
    Ok(Response {
        id: v
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        model: v
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        content,
        stop: stop_from(v.get("stop_reason").and_then(Value::as_str)),
        usage: usage_from(v),
    })
}

fn msg_id(id: &str) -> String {
    if id.starts_with("msg_") {
        id.to_string()
    } else {
        format!("msg_{}", uuid::Uuid::new_v4().simple())
    }
}

pub fn encode_response(r: &Response, model: &str) -> Value {
    let content: Vec<Value> = r
        .content
        .iter()
        .filter_map(|p| match p {
            Part::Text(t) => Some(json!({"type": "text", "text": t})),
            Part::ToolCall {
                id,
                name,
                arguments,
            } => Some(json!({
                "type": "tool_use", "id": id, "name": name,
                "input": serde_json::from_str::<Value>(arguments).unwrap_or_else(|_| json!({}))
            })),
            Part::Reasoning {
                text,
                signature: Some(sig),
            } => Some(json!({"type": "thinking", "thinking": text, "signature": sig})),
            _ => None,
        })
        .collect();
    json!({
        "id": msg_id(&r.id),
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": content,
        "stop_reason": stop_to(&r.stop),
        "stop_sequence": null,
        "usage": usage_json(&r.usage),
    })
}

/// Decodes upstream Anthropic SSE into IR events.
#[derive(Default)]
pub struct StreamDecoder {
    /// Anthropic block index -> tool ordinal.
    tool_blocks: HashMap<u64, usize>,
    next_tool: usize,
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
        let ty = v
            .get("type")
            .and_then(Value::as_str)
            .or(ev.event.as_deref())
            .unwrap_or("");
        match ty {
            "message_start" => {
                let m = v.get("message").unwrap_or(&Value::Null);
                out.push(StreamEvent::Start {
                    id: m
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    model: m
                        .get("model")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                });
                let u = m.get("usage").map(usage_of).unwrap_or_default();
                if u != Usage::default() {
                    out.push(StreamEvent::Usage(u));
                }
            }
            "content_block_start" => {
                let idx = v.get("index").and_then(Value::as_u64).unwrap_or(0);
                let b = v.get("content_block").unwrap_or(&Value::Null);
                match b.get("type").and_then(Value::as_str) {
                    Some("tool_use") => {
                        let ord = self.next_tool;
                        self.next_tool += 1;
                        self.tool_blocks.insert(idx, ord);
                        out.push(StreamEvent::ToolCallStart {
                            index: ord,
                            id: b
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            name: b
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                        });
                    }
                    Some("text") => {
                        if let Some(t) = b
                            .get("text")
                            .and_then(Value::as_str)
                            .filter(|t| !t.is_empty())
                        {
                            out.push(StreamEvent::TextDelta(t.to_string()));
                        }
                    }
                    _ => {}
                }
            }
            "content_block_delta" => {
                let idx = v.get("index").and_then(Value::as_u64).unwrap_or(0);
                let d = v.get("delta").unwrap_or(&Value::Null);
                match d.get("type").and_then(Value::as_str) {
                    Some("text_delta") => out.push(StreamEvent::TextDelta(
                        d.get("text")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                    )),
                    Some("input_json_delta") => {
                        if let Some(&ord) = self.tool_blocks.get(&idx) {
                            let p = d.get("partial_json").and_then(Value::as_str).unwrap_or("");
                            if !p.is_empty() {
                                out.push(StreamEvent::ToolCallArgsDelta {
                                    index: ord,
                                    partial: p.to_string(),
                                });
                            }
                        }
                    }
                    Some("thinking_delta") => out.push(StreamEvent::ReasoningDelta(
                        d.get("thinking")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                    )),
                    _ => {}
                }
            }
            "message_delta" => {
                if let Some(u) = v.get("usage") {
                    out.push(StreamEvent::Usage(usage_of(u)));
                }
                if let Some(s) = v
                    .get("delta")
                    .and_then(|d| d.get("stop_reason"))
                    .and_then(Value::as_str)
                {
                    out.push(StreamEvent::Stop(stop_from(Some(s))));
                }
            }
            "message_stop" => out.push(StreamEvent::Done),
            "error" => {
                let e = v.get("error").unwrap_or(&Value::Null);
                out.push(StreamEvent::Error {
                    kind: e
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("api_error")
                        .to_string(),
                    message: e
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("upstream error")
                        .to_string(),
                });
            }
            _ => {}
        }
        out
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BlockKind {
    Text,
    Tool,
}

/// Encodes IR events as Anthropic Messages SSE for the client.
pub struct StreamEncoder {
    id: String,
    model: String,
    started: bool,
    open: Option<(usize, BlockKind)>,
    next_index: usize,
    tool_blocks: HashMap<usize, usize>,
    stop: Option<StopReason>,
    usage: Usage,
    finished: bool,
}

impl StreamEncoder {
    pub fn new(model: &str) -> Self {
        Self {
            id: format!("msg_{}", uuid::Uuid::new_v4().simple()),
            model: model.to_string(),
            started: false,
            open: None,
            next_index: 0,
            tool_blocks: HashMap::new(),
            stop: None,
            usage: Usage::default(),
            finished: false,
        }
    }

    fn ev(name: &str, v: Value) -> Bytes {
        frame(Some(name), &v.to_string())
    }

    fn ensure_started(&mut self, out: &mut Vec<Bytes>) {
        if !self.started {
            self.started = true;
            out.push(Self::ev(
                "message_start",
                json!({"type": "message_start", "message": {
                    "id": self.id, "type": "message", "role": "assistant", "model": self.model,
                    "content": [], "stop_reason": null, "stop_sequence": null,
                    "usage": usage_json(&self.usage)
                }}),
            ));
        }
    }

    fn close(&mut self, out: &mut Vec<Bytes>) {
        if let Some((idx, _)) = self.open.take() {
            out.push(Self::ev(
                "content_block_stop",
                json!({"type": "content_block_stop", "index": idx}),
            ));
        }
    }

    fn open_block(&mut self, kind: BlockKind, block: Value, out: &mut Vec<Bytes>) -> usize {
        self.close(out);
        let idx = self.next_index;
        self.next_index += 1;
        out.push(Self::ev(
            "content_block_start",
            json!({"type": "content_block_start", "index": idx, "content_block": block}),
        ));
        self.open = Some((idx, kind));
        idx
    }

    pub fn encode(&mut self, ev: StreamEvent) -> Vec<Bytes> {
        let mut out = Vec::new();
        if self.finished {
            return out;
        }
        match ev {
            StreamEvent::Start { .. } => self.ensure_started(&mut out),
            StreamEvent::TextDelta(t) => {
                self.ensure_started(&mut out);
                let idx = match self.open {
                    Some((i, BlockKind::Text)) => i,
                    _ => self.open_block(
                        BlockKind::Text,
                        json!({"type": "text", "text": ""}),
                        &mut out,
                    ),
                };
                out.push(Self::ev(
                    "content_block_delta",
                    json!({"type": "content_block_delta", "index": idx, "delta": {"type": "text_delta", "text": t}}),
                ));
            }
            // Cross-family reasoning has no signature, so it cannot be replayed to Anthropic: drop it.
            StreamEvent::ReasoningDelta(_) => {}
            StreamEvent::ToolCallStart { index, id, name } => {
                self.ensure_started(&mut out);
                let idx = self.open_block(
                    BlockKind::Tool,
                    json!({"type": "tool_use", "id": id, "name": name, "input": {}}),
                    &mut out,
                );
                self.tool_blocks.insert(index, idx);
            }
            StreamEvent::ToolCallArgsDelta { index, partial } => {
                if let Some(&idx) = self.tool_blocks.get(&index) {
                    out.push(Self::ev(
                        "content_block_delta",
                        json!({"type": "content_block_delta", "index": idx, "delta": {"type": "input_json_delta", "partial_json": partial}}),
                    ));
                }
            }
            StreamEvent::Usage(u) => self.usage.merge(&u),
            StreamEvent::Stop(s) => self.stop = Some(s),
            StreamEvent::Error { kind, message } => {
                out.push(Self::ev("error", error_body(&kind, &message)));
                self.finished = true;
            }
            StreamEvent::Done => {
                self.ensure_started(&mut out);
                self.close(&mut out);
                let stop = self.stop.clone().unwrap_or(StopReason::EndTurn);
                out.push(Self::ev(
                    "message_delta",
                    json!({"type": "message_delta",
                           "delta": {"stop_reason": stop_to(&stop), "stop_sequence": null},
                           "usage": usage_json(&self.usage)}),
                ));
                out.push(Self::ev("message_stop", json!({"type": "message_stop"})));
                self.finished = true;
            }
        }
        out
    }
}

pub fn error_body(kind: &str, message: &str) -> Value {
    json!({"type": "error", "error": {"type": kind, "message": message}})
}

pub fn error_message(v: &Value) -> Option<String> {
    v.get("error")
        .and_then(|e| e.get("message"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_and_encode_request() {
        let body = json!({
            "model": "m", "max_tokens": 100,
            "system": [{"type": "text", "text": "sys"}],
            "messages": [
                {"role": "user", "content": "hi"},
                {"role": "assistant", "content": [{"type": "tool_use", "id": "t1", "name": "f", "input": {"a": 1}}]},
                {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": "ok"}]}, {"type": "text", "text": "and?"}]}
            ],
            "tools": [{"name": "f", "input_schema": {"type": "object"}}, {"type": "web_search_20250305", "name": "web_search"}],
            "tool_choice": {"type": "any", "disable_parallel_tool_use": true},
            "top_k": 5
        });
        let r = decode_request(&body).unwrap();
        assert_eq!(r.system.as_deref(), Some("sys"));
        assert_eq!(r.tools.len(), 1);
        assert_eq!(r.tool_choice, Some(ToolChoice::Required));
        assert_eq!(r.parallel_tool_calls, Some(false));
        assert!(r.dropped.iter().any(|d| d.contains("web_search")));
        assert!(r.dropped.contains(&"top_k".to_string()));
        assert_eq!(
            r.messages[1].content[0],
            Part::ToolCall {
                id: "t1".into(),
                name: "f".into(),
                arguments: "{\"a\":1}".into()
            }
        );
        let out = encode_request(&r, "up", 4096);
        assert_eq!(out["messages"][2]["content"][0]["type"], "tool_result");
        assert_eq!(out["messages"][1]["content"][0]["input"]["a"], 1);
        assert_eq!(out["tool_choice"]["disable_parallel_tool_use"], true);
    }

    #[test]
    fn usage_includes_cache() {
        let u = usage_of(
            &json!({"input_tokens": 10, "cache_read_input_tokens": 90, "output_tokens": 5}),
        );
        assert_eq!(
            u,
            Usage {
                input_tokens: 100,
                output_tokens: 5,
                cached_input_tokens: 90
            }
        );
        assert_eq!(usage_json(&u)["input_tokens"], 10);
    }
}
