//! Wire-format adapters. Each family converts between its JSON/SSE shapes and the IR.

pub mod anthropic;
pub mod gemini;
pub mod openai;

use bytes::Bytes;
use serde_json::Value;

use crate::ir::{Family, Request, Response, StreamEvent, Usage};
use crate::sse::SseEvent;

pub fn decode_request(f: Family, body: &Value) -> Result<Request, String> {
    match f {
        Family::Openai => openai::decode_request(body),
        Family::Anthropic => anthropic::decode_request(body),
        Family::Gemini => gemini::decode_request(body),
    }
}

pub fn encode_request(f: Family, req: &Request, model: &str, default_max_tokens: u64) -> Value {
    match f {
        Family::Openai => openai::encode_request(req, model),
        Family::Anthropic => anthropic::encode_request(req, model, default_max_tokens),
        Family::Gemini => gemini::encode_request(req),
    }
}

pub fn decode_response(f: Family, v: &Value) -> Result<Response, String> {
    match f {
        Family::Openai => openai::decode_response(v),
        Family::Anthropic => anthropic::decode_response(v),
        Family::Gemini => gemini::decode_response(v),
    }
}

pub fn encode_response(f: Family, r: &Response, model: &str) -> Value {
    match f {
        Family::Openai => openai::encode_response(r, model),
        Family::Anthropic => anthropic::encode_response(r, model),
        Family::Gemini => gemini::encode_response(r, model),
    }
}

pub fn usage_from_response(f: Family, v: &Value) -> Usage {
    match f {
        Family::Openai => openai::usage_from(v),
        Family::Anthropic => anthropic::usage_from(v),
        Family::Gemini => gemini::usage_from(v),
    }
}

pub fn error_body(f: Family, kind: &str, message: &str) -> Value {
    match f {
        Family::Openai => openai::error_body(kind, message),
        Family::Anthropic => anthropic::error_body(kind, message),
        Family::Gemini => gemini::error_body(kind, message),
    }
}

pub fn error_message(v: &Value) -> Option<String> {
    // All three families nest the message under `error.message`.
    openai::error_message(v).or_else(|| anthropic::error_message(v))
}

pub enum StreamDecoder {
    Openai(openai::StreamDecoder),
    Anthropic(anthropic::StreamDecoder),
    Gemini(gemini::StreamDecoder),
}

impl StreamDecoder {
    pub fn new(f: Family) -> Self {
        match f {
            Family::Openai => Self::Openai(openai::StreamDecoder::new()),
            Family::Anthropic => Self::Anthropic(anthropic::StreamDecoder::new()),
            Family::Gemini => Self::Gemini(gemini::StreamDecoder::new()),
        }
    }
    pub fn feed(&mut self, ev: &SseEvent) -> Vec<StreamEvent> {
        match self {
            Self::Openai(d) => d.feed(ev),
            Self::Anthropic(d) => d.feed(ev),
            Self::Gemini(d) => d.feed(ev),
        }
    }
}

pub enum StreamEncoder {
    Openai(openai::StreamEncoder),
    Anthropic(anthropic::StreamEncoder),
    Gemini(gemini::StreamEncoder),
}

impl StreamEncoder {
    pub fn new(f: Family, model: &str, include_usage: bool) -> Self {
        match f {
            Family::Openai => Self::Openai(openai::StreamEncoder::new(model, include_usage)),
            Family::Anthropic => Self::Anthropic(anthropic::StreamEncoder::new(model)),
            Family::Gemini => Self::Gemini(gemini::StreamEncoder::new(model)),
        }
    }
    pub fn encode(&mut self, ev: StreamEvent) -> Vec<Bytes> {
        match self {
            Self::Openai(e) => e.encode(ev),
            Self::Anthropic(e) => e.encode(ev),
            Self::Gemini(e) => e.encode(ev),
        }
    }
}
