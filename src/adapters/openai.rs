//! OpenAI Chat Completions adapter.

use bytes::Bytes;
use serde_json::{Value, json};

use crate::ir::*;
use crate::sse::{SseEvent, frame};

fn text_of(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

fn image_from_url(url: &str) -> ImageSource {
    if let Some(rest) = url.strip_prefix("data:")
        && let Some((meta, data)) = rest.split_once(',')
        && let Some(media_type) = meta.strip_suffix(";base64")
    {
        return ImageSource::Base64 {
            media_type: media_type.to_string(),
            data: data.to_string(),
        };
    }
    ImageSource::Url(url.to_string())
}

fn push_message(messages: &mut Vec<Message>, role: Role, parts: Vec<Part>) {
    if parts.is_empty() {
        return;
    }
    // Merge consecutive same-role messages (tool results following each other, etc.).
    if let Some(last) = messages.last_mut()
        && last.role == role
    {
        last.content.extend(parts);
        return;
    }
    messages.push(Message {
        role,
        content: parts,
    });
}

pub fn decode_request(body: &Value) -> Result<Request, String> {
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .ok_or("missing field `model`")?
        .to_string();
    let raw_messages = body
        .get("messages")
        .and_then(Value::as_array)
        .ok_or("missing field `messages`")?;
    let mut system: Vec<String> = Vec::new();
    let mut messages = Vec::new();
    let mut dropped = Vec::new();

    for m in raw_messages {
        let role = m.get("role").and_then(Value::as_str).unwrap_or("");
        let content = m.get("content").unwrap_or(&Value::Null);
        match role {
            "system" | "developer" => system.push(text_of(content)),
            "user" => {
                let mut parts = Vec::new();
                match content {
                    Value::String(s) => parts.push(Part::Text(s.clone())),
                    Value::Array(items) => {
                        for it in items {
                            match it.get("type").and_then(Value::as_str) {
                                Some("text") => parts.push(Part::Text(
                                    it.get("text")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_string(),
                                )),
                                Some("image_url") => {
                                    let url = it
                                        .get("image_url")
                                        .and_then(|u| u.get("url").or(Some(u)))
                                        .and_then(Value::as_str)
                                        .unwrap_or("");
                                    parts.push(Part::Image(image_from_url(url)));
                                }
                                Some(other) => dropped.push(format!("content part `{other}`")),
                                None => {}
                            }
                        }
                    }
                    _ => {}
                }
                push_message(&mut messages, Role::User, parts);
            }
            "assistant" => {
                let mut parts = Vec::new();
                if let Some(r) = m.get("reasoning_content").and_then(Value::as_str) {
                    parts.push(Part::Reasoning {
                        text: r.to_string(),
                        signature: None,
                    });
                }
                let t = text_of(content);
                if !t.is_empty() {
                    parts.push(Part::Text(t));
                }
                if let Some(calls) = m.get("tool_calls").and_then(Value::as_array) {
                    for c in calls {
                        let f = c.get("function").unwrap_or(&Value::Null);
                        parts.push(Part::ToolCall {
                            id: c
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            name: f
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            arguments: f
                                .get("arguments")
                                .and_then(Value::as_str)
                                .unwrap_or("{}")
                                .to_string(),
                        });
                    }
                }
                push_message(&mut messages, Role::Assistant, parts);
            }
            "tool" | "function" => {
                let part = Part::ToolResult {
                    call_id: m
                        .get("tool_call_id")
                        .or_else(|| m.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    content: text_of(content),
                    is_error: false,
                };
                push_message(&mut messages, Role::User, vec![part]);
            }
            other => return Err(format!("unsupported message role `{other}`")),
        }
    }

    let tools = body
        .get("tools")
        .and_then(Value::as_array)
        .map(|ts| {
            ts.iter()
                .filter_map(|t| {
                    let f = t.get("function")?;
                    Some(Tool {
                        name: f.get("name")?.as_str()?.to_string(),
                        description: f
                            .get("description")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        parameters: f
                            .get("parameters")
                            .cloned()
                            .unwrap_or_else(|| json!({"type": "object"})),
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    let tool_choice = body.get("tool_choice").and_then(|tc| match tc {
        Value::String(s) => match s.as_str() {
            "auto" => Some(ToolChoice::Auto),
            "none" => Some(ToolChoice::None),
            "required" => Some(ToolChoice::Required),
            _ => None,
        },
        Value::Object(_) => tc
            .get("function")
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
            .map(|n| ToolChoice::Tool(n.to_string())),
        _ => None,
    });

    let stop = match body.get("stop") {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
        _ => vec![],
    };

    for key in [
        "response_format",
        "logprobs",
        "n",
        "seed",
        "presence_penalty",
        "frequency_penalty",
        "logit_bias",
    ] {
        if body.get(key).is_some_and(|v| !v.is_null()) {
            dropped.push(key.to_string());
        }
    }

    Ok(Request {
        model,
        system: if system.is_empty() {
            None
        } else {
            Some(system.join("\n\n"))
        },
        messages,
        tools,
        tool_choice,
        parallel_tool_calls: body.get("parallel_tool_calls").and_then(Value::as_bool),
        max_tokens: body
            .get("max_completion_tokens")
            .or_else(|| body.get("max_tokens"))
            .and_then(Value::as_u64),
        temperature: body.get("temperature").and_then(Value::as_f64),
        top_p: body.get("top_p").and_then(Value::as_f64),
        stop,
        stream: body.get("stream").and_then(Value::as_bool).unwrap_or(false),
        user: body.get("user").and_then(Value::as_str).map(str::to_string),
        dropped,
    })
}

fn image_url(src: &ImageSource) -> String {
    match src {
        ImageSource::Url(u) => u.clone(),
        ImageSource::Base64 { media_type, data } => format!("data:{media_type};base64,{data}"),
    }
}

pub fn encode_request(req: &Request, model: &str) -> Value {
    let mut msgs = Vec::new();
    if let Some(s) = &req.system {
        msgs.push(json!({"role": "system", "content": s}));
    }
    for m in &req.messages {
        match m.role {
            Role::User => {
                // Tool results become separate `tool` messages, emitted before the user's content.
                let mut parts = Vec::new();
                for p in &m.content {
                    match p {
                        Part::ToolResult {
                            call_id, content, ..
                        } => msgs.push(
                            json!({"role": "tool", "tool_call_id": call_id, "content": content}),
                        ),
                        Part::Text(t) => parts.push(json!({"type": "text", "text": t})),
                        Part::Image(src) => parts.push(
                            json!({"type": "image_url", "image_url": {"url": image_url(src)}}),
                        ),
                        _ => {}
                    }
                }
                if !parts.is_empty() {
                    let content = if parts.len() == 1 && parts[0]["type"] == "text" {
                        parts[0]["text"].clone()
                    } else {
                        Value::Array(parts)
                    };
                    msgs.push(json!({"role": "user", "content": content}));
                }
            }
            Role::Assistant => {
                let text: String = m
                    .content
                    .iter()
                    .filter_map(|p| {
                        if let Part::Text(t) = p {
                            Some(t.as_str())
                        } else {
                            None
                        }
                    })
                    .collect();
                let calls: Vec<Value> = m
                    .content
                    .iter()
                    .filter_map(|p| match p {
                        Part::ToolCall {
                            id,
                            name,
                            arguments,
                        } => Some(json!({
                            "id": id, "type": "function",
                            "function": {"name": name, "arguments": arguments}
                        })),
                        _ => None,
                    })
                    .collect();
                let mut msg = json!({"role": "assistant", "content": if text.is_empty() { Value::Null } else { Value::String(text) }});
                if !calls.is_empty() {
                    msg["tool_calls"] = Value::Array(calls);
                }
                msgs.push(msg);
            }
        }
    }
    let mut out = json!({"model": model, "messages": msgs});
    if !req.tools.is_empty() {
        out["tools"] = req
            .tools
            .iter()
            .map(|t| {
                let mut f = json!({"name": t.name, "parameters": t.parameters});
                if let Some(d) = &t.description {
                    f["description"] = json!(d);
                }
                json!({"type": "function", "function": f})
            })
            .collect();
    }
    if let Some(tc) = &req.tool_choice {
        out["tool_choice"] = match tc {
            ToolChoice::Auto => json!("auto"),
            ToolChoice::None => json!("none"),
            ToolChoice::Required => json!("required"),
            ToolChoice::Tool(n) => json!({"type": "function", "function": {"name": n}}),
        };
    }
    if let Some(p) = req.parallel_tool_calls
        && !req.tools.is_empty()
    {
        out["parallel_tool_calls"] = json!(p);
    }
    if let Some(m) = req.max_tokens {
        out["max_completion_tokens"] = json!(m);
    }
    if let Some(t) = req.temperature {
        out["temperature"] = json!(t);
    }
    if let Some(t) = req.top_p {
        out["top_p"] = json!(t);
    }
    if !req.stop.is_empty() {
        out["stop"] = json!(req.stop);
    }
    if let Some(u) = &req.user {
        out["user"] = json!(u);
    }
    if req.stream {
        out["stream"] = json!(true);
        out["stream_options"] = json!({"include_usage": true});
    }
    out
}

pub fn usage_from(v: &Value) -> Usage {
    let u = match v.get("usage") {
        Some(u) if !u.is_null() => u,
        _ => return Usage::default(),
    };
    Usage {
        input_tokens: u.get("prompt_tokens").and_then(Value::as_u64).unwrap_or(0),
        output_tokens: u
            .get("completion_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        cached_input_tokens: u
            .get("prompt_tokens_details")
            .and_then(|d| d.get("cached_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0),
    }
}

fn stop_from(s: Option<&str>) -> StopReason {
    match s {
        Some("stop") | None => StopReason::EndTurn,
        Some("length") => StopReason::MaxTokens,
        Some("tool_calls") | Some("function_call") => StopReason::ToolUse,
        Some("content_filter") => StopReason::ContentFilter,
        Some(o) => StopReason::Other(o.to_string()),
    }
}

fn stop_to(s: &StopReason) -> &str {
    match s {
        StopReason::EndTurn | StopReason::StopSequence => "stop",
        StopReason::MaxTokens => "length",
        StopReason::ToolUse => "tool_calls",
        StopReason::ContentFilter => "content_filter",
        StopReason::Other(o) => o.as_str(),
    }
}

pub fn decode_response(v: &Value) -> Result<Response, String> {
    let choice = v
        .get("choices")
        .and_then(|c| c.get(0))
        .ok_or("response has no choices")?;
    let msg = choice.get("message").ok_or("choice has no message")?;
    let mut content = Vec::new();
    if let Some(r) = msg.get("reasoning_content").and_then(Value::as_str) {
        content.push(Part::Reasoning {
            text: r.to_string(),
            signature: None,
        });
    }
    let t = text_of(msg.get("content").unwrap_or(&Value::Null));
    if !t.is_empty() {
        content.push(Part::Text(t));
    }
    if let Some(calls) = msg.get("tool_calls").and_then(Value::as_array) {
        for c in calls {
            let f = c.get("function").unwrap_or(&Value::Null);
            content.push(Part::ToolCall {
                id: c
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                name: f
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                arguments: f
                    .get("arguments")
                    .and_then(Value::as_str)
                    .unwrap_or("{}")
                    .to_string(),
            });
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
        stop: stop_from(choice.get("finish_reason").and_then(Value::as_str)),
        usage: usage_from(v),
    })
}

fn usage_json(u: &Usage) -> Value {
    json!({
        "prompt_tokens": u.input_tokens,
        "completion_tokens": u.output_tokens,
        "total_tokens": u.total(),
        "prompt_tokens_details": {"cached_tokens": u.cached_input_tokens}
    })
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn chat_id(id: &str) -> String {
    if id.starts_with("chatcmpl") {
        id.to_string()
    } else {
        format!("chatcmpl-{id}")
    }
}

pub fn encode_response(r: &Response, model: &str) -> Value {
    let text: String = r
        .content
        .iter()
        .filter_map(|p| {
            if let Part::Text(t) = p {
                Some(t.as_str())
            } else {
                None
            }
        })
        .collect();
    let reasoning: String = r
        .content
        .iter()
        .filter_map(|p| {
            if let Part::Reasoning { text, .. } = p {
                Some(text.as_str())
            } else {
                None
            }
        })
        .collect();
    let calls: Vec<Value> = r
        .content
        .iter()
        .filter_map(|p| match p {
            Part::ToolCall { id, name, arguments } => {
                Some(json!({"id": id, "type": "function", "function": {"name": name, "arguments": arguments}}))
            }
            _ => None,
        })
        .collect();
    let mut message = json!({"role": "assistant", "content": if text.is_empty() && !calls.is_empty() { Value::Null } else { Value::String(text) }});
    if !calls.is_empty() {
        message["tool_calls"] = Value::Array(calls);
    }
    if !reasoning.is_empty() {
        message["reasoning_content"] = json!(reasoning);
    }
    json!({
        "id": chat_id(&r.id),
        "object": "chat.completion",
        "created": now_secs(),
        "model": model,
        "choices": [{"index": 0, "message": message, "finish_reason": stop_to(&r.stop)}],
        "usage": usage_json(&r.usage),
    })
}

/// Decodes upstream Chat Completions SSE into IR events.
#[derive(Default)]
pub struct StreamDecoder {
    started: bool,
    /// Maps OpenAI tool_call `index` to whether we've emitted its start.
    tools_seen: std::collections::BTreeSet<u64>,
}

impl StreamDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, ev: &SseEvent) -> Vec<StreamEvent> {
        let mut out = Vec::new();
        if ev.data.trim() == "[DONE]" {
            out.push(StreamEvent::Done);
            return out;
        }
        let v: Value = match serde_json::from_str(&ev.data) {
            Ok(v) => v,
            Err(_) => return out,
        };
        if let Some(err) = v.get("error") {
            out.push(StreamEvent::Error {
                kind: err
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("api_error")
                    .to_string(),
                message: err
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
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                model: v
                    .get("model")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            });
        }
        if let Some(choice) = v.get("choices").and_then(|c| c.get(0)) {
            let delta = choice.get("delta").unwrap_or(&Value::Null);
            if let Some(r) = delta.get("reasoning_content").and_then(Value::as_str)
                && !r.is_empty()
            {
                out.push(StreamEvent::ReasoningDelta(r.to_string()));
            }
            if let Some(t) = delta.get("content").and_then(Value::as_str)
                && !t.is_empty()
            {
                out.push(StreamEvent::TextDelta(t.to_string()));
            }
            if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
                for c in calls {
                    let idx = c.get("index").and_then(Value::as_u64).unwrap_or(0);
                    let f = c.get("function").unwrap_or(&Value::Null);
                    if self.tools_seen.insert(idx) {
                        out.push(StreamEvent::ToolCallStart {
                            index: idx as usize,
                            id: c
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            name: f
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                        });
                    }
                    if let Some(a) = f.get("arguments").and_then(Value::as_str)
                        && !a.is_empty()
                    {
                        out.push(StreamEvent::ToolCallArgsDelta {
                            index: idx as usize,
                            partial: a.to_string(),
                        });
                    }
                }
            }
            if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
                out.push(StreamEvent::Stop(stop_from(Some(fr))));
            }
        }
        let u = usage_from(&v);
        if u != Usage::default() {
            out.push(StreamEvent::Usage(u));
        }
        out
    }
}

/// Encodes IR events as Chat Completions SSE for the client.
pub struct StreamEncoder {
    id: String,
    model: String,
    created: u64,
    include_usage: bool,
    started: bool,
    stop: Option<StopReason>,
    usage: Usage,
    finished: bool,
}

impl StreamEncoder {
    pub fn new(model: &str, include_usage: bool) -> Self {
        Self {
            id: format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
            model: model.to_string(),
            created: now_secs(),
            include_usage,
            started: false,
            stop: None,
            usage: Usage::default(),
            finished: false,
        }
    }

    fn chunk(&self, delta: Value, finish: Option<&str>) -> Bytes {
        let v = json!({
            "id": self.id, "object": "chat.completion.chunk", "created": self.created, "model": self.model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]
        });
        frame(None, &v.to_string())
    }

    fn ensure_started(&mut self, out: &mut Vec<Bytes>) {
        if !self.started {
            self.started = true;
            out.push(self.chunk(json!({"role": "assistant", "content": ""}), None));
        }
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
                out.push(self.chunk(json!({"content": t}), None));
            }
            StreamEvent::ReasoningDelta(t) => {
                self.ensure_started(&mut out);
                out.push(self.chunk(json!({"reasoning_content": t}), None));
            }
            StreamEvent::ToolCallStart { index, id, name } => {
                self.ensure_started(&mut out);
                out.push(self.chunk(
                    json!({"tool_calls": [{"index": index, "id": id, "type": "function", "function": {"name": name, "arguments": ""}}]}),
                    None,
                ));
            }
            StreamEvent::ToolCallArgsDelta { index, partial } => {
                out.push(self.chunk(
                    json!({"tool_calls": [{"index": index, "function": {"arguments": partial}}]}),
                    None,
                ));
            }
            StreamEvent::Usage(u) => self.usage.merge(&u),
            StreamEvent::Stop(s) => self.stop = Some(s),
            StreamEvent::Error { kind, message } => {
                out.push(frame(None, &error_body(&kind, &message).to_string()));
                out.push(frame(None, "[DONE]"));
                self.finished = true;
            }
            StreamEvent::Done => {
                self.ensure_started(&mut out);
                let stop = self.stop.clone().unwrap_or(StopReason::EndTurn);
                out.push(self.chunk(json!({}), Some(stop_to(&stop))));
                if self.include_usage {
                    let v = json!({
                        "id": self.id, "object": "chat.completion.chunk", "created": self.created,
                        "model": self.model, "choices": [], "usage": usage_json(&self.usage)
                    });
                    out.push(frame(None, &v.to_string()));
                }
                out.push(frame(None, "[DONE]"));
                self.finished = true;
            }
        }
        out
    }
}

pub fn error_body(kind: &str, message: &str) -> Value {
    json!({"error": {"message": message, "type": kind, "param": null, "code": kind}})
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
    fn decodes_tools_and_tool_results() {
        let body = json!({
            "model": "m", "stream": true, "max_tokens": 50, "stop": "END",
            "messages": [
                {"role": "system", "content": "be nice"},
                {"role": "user", "content": [{"type": "text", "text": "hi"}, {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]},
                {"role": "assistant", "content": null, "tool_calls": [{"id": "c1", "type": "function", "function": {"name": "f", "arguments": "{\"x\":1}"}}]},
                {"role": "tool", "tool_call_id": "c1", "content": "42"},
            ],
            "tools": [{"type": "function", "function": {"name": "f", "parameters": {"type": "object"}}}],
            "tool_choice": "required"
        });
        let r = decode_request(&body).unwrap();
        assert_eq!(r.system.as_deref(), Some("be nice"));
        assert_eq!(r.messages.len(), 3);
        assert_eq!(
            r.messages[0].content[1],
            Part::Image(ImageSource::Base64 {
                media_type: "image/png".into(),
                data: "AAAA".into()
            })
        );
        assert_eq!(
            r.messages[2].content[0],
            Part::ToolResult {
                call_id: "c1".into(),
                content: "42".into(),
                is_error: false
            }
        );
        assert_eq!(r.tool_choice, Some(ToolChoice::Required));
        assert_eq!(r.stop, vec!["END"]);
        assert_eq!(r.max_tokens, Some(50));

        let back = encode_request(&r, "up");
        assert_eq!(back["messages"][3]["role"], "tool");
        assert_eq!(back["stream_options"]["include_usage"], true);
        assert_eq!(back["model"], "up");
    }

    #[test]
    fn stream_decoder_handles_tool_deltas() {
        let mut d = StreamDecoder::new();
        let ev = |s: &str| SseEvent {
            event: None,
            data: s.into(),
        };
        let e1 = d.feed(&ev(r#"{"id":"x","model":"m","choices":[{"delta":{"tool_calls":[{"index":0,"id":"c","function":{"name":"f","arguments":""}}]}}]}"#));
        assert_eq!(
            e1[1],
            StreamEvent::ToolCallStart {
                index: 0,
                id: "c".into(),
                name: "f".into()
            }
        );
        let e2 = d.feed(&ev(r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#));
        assert_eq!(
            e2,
            vec![
                StreamEvent::ToolCallArgsDelta {
                    index: 0,
                    partial: "{}".into()
                },
                StreamEvent::Stop(StopReason::ToolUse)
            ]
        );
        assert_eq!(d.feed(&ev("[DONE]")), vec![StreamEvent::Done]);
    }
}
