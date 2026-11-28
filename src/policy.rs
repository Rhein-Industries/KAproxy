//! Per-app request policies: declarative limits plus CEL rules compiled at config load.

use anyhow::{Result, anyhow};
use cel_interpreter::{Context, Program};
use serde::Serialize;
use serde_json::Value;

use crate::auth::Principal;
use crate::config::Policy;

/// The request facts policies can see. Built once per request, only when the app has a policy.
#[derive(Debug, Serialize)]
pub struct RequestFacts {
    pub model: String,
    pub max_tokens: Option<u64>,
    pub stream: bool,
    pub tools: Vec<String>,
    pub bytes: usize,
    pub messages: usize,
    pub user: Option<String>,
}

impl RequestFacts {
    pub fn from_body(body: &Value, bytes: usize) -> Self {
        let tools = body
            .get("tools")
            .and_then(Value::as_array)
            .map(|ts| {
                ts.iter()
                    .filter_map(|t| {
                        t.get("function")
                            .and_then(|f| f.get("name"))
                            .or_else(|| t.get("name"))
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .collect()
            })
            .unwrap_or_default();
        Self {
            model: body
                .get("model")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            max_tokens: body
                .get("max_tokens")
                .or_else(|| body.get("max_completion_tokens"))
                .and_then(Value::as_u64),
            stream: body.get("stream").and_then(Value::as_bool).unwrap_or(false),
            tools,
            bytes,
            messages: body
                .get("messages")
                .and_then(Value::as_array)
                .map_or(0, Vec::len),
            user: body
                .get("user")
                .or_else(|| body.get("metadata").and_then(|m| m.get("user_id")))
                .and_then(Value::as_str)
                .map(str::to_string),
        }
    }
}

#[derive(Serialize)]
struct PrincipalFacts<'a> {
    tenant: &'a str,
    app: &'a str,
    key: &'a str,
    class: &'a str,
    end_user: Option<&'a str>,
    via: &'a str,
}

struct Rule {
    program: Program,
    source: String,
    message: Option<String>,
}

#[derive(Default)]
pub struct CompiledPolicy {
    max_tokens: Option<u64>,
    max_request_bytes: Option<usize>,
    allow_tools: Vec<String>,
    deny_tools: Vec<String>,
    stream: Option<bool>,
    rules: Vec<Rule>,
}

impl std::fmt::Debug for CompiledPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledPolicy")
            .field("rules", &self.rules.len())
            .finish()
    }
}

impl CompiledPolicy {
    pub fn compile(p: &Policy) -> Result<Self> {
        let mut rules = Vec::new();
        for r in &p.rules {
            let program =
                Program::compile(&r.expr).map_err(|e| anyhow!("CEL rule `{}`: {e}", r.expr))?;
            rules.push(Rule {
                program,
                source: r.expr.clone(),
                message: r.message.clone(),
            });
        }
        Ok(Self {
            max_tokens: p.max_tokens,
            max_request_bytes: p.max_request_bytes,
            allow_tools: p.allow_tools.clone(),
            deny_tools: p.deny_tools.clone(),
            stream: p.stream,
            rules,
        })
    }

    pub fn is_empty(&self) -> bool {
        self.max_tokens.is_none()
            && self.max_request_bytes.is_none()
            && self.allow_tools.is_empty()
            && self.deny_tools.is_empty()
            && self.stream.is_none()
            && self.rules.is_empty()
    }

    /// `Err(message)` when the request violates the policy.
    pub fn check(&self, p: &Principal, r: &RequestFacts) -> Result<(), String> {
        if let (Some(max), Some(asked)) = (self.max_tokens, r.max_tokens)
            && asked > max {
                return Err(format!(
                    "max_tokens {asked} exceeds this app's limit of {max}"
                ));
            }
        if let Some(max) = self.max_request_bytes
            && r.bytes > max {
                return Err(format!(
                    "request of {} bytes exceeds this app's limit of {max}",
                    r.bytes
                ));
            }
        if let Some(s) = self.stream
            && r.stream != s {
                return Err(format!("this app must use stream={s}"));
            }
        for t in &r.tools {
            if self.deny_tools.contains(t) {
                return Err(format!("tool `{t}` is not allowed for this app"));
            }
            if !self.allow_tools.is_empty() && !self.allow_tools.contains(t) {
                return Err(format!("tool `{t}` is not in this app's allow list"));
            }
        }
        if self.rules.is_empty() {
            return Ok(());
        }
        let mut ctx = Context::default();
        ctx.add_variable("request", r).map_err(|e| e.to_string())?;
        ctx.add_variable(
            "principal",
            PrincipalFacts {
                tenant: &p.tenant,
                app: &p.app,
                key: &p.key_id,
                class: p.class.as_str(),
                end_user: p.end_user.as_deref(),
                via: p.via,
            },
        )
        .map_err(|e| e.to_string())?;
        for rule in &self.rules {
            match rule.program.execute(&ctx) {
                Ok(cel_interpreter::Value::Bool(true)) => {}
                Ok(_) => {
                    return Err(rule
                        .message
                        .clone()
                        .unwrap_or_else(|| format!("request denied by policy `{}`", rule.source)));
                }
                Err(e) => return Err(format!("policy `{}` failed: {e}", rule.source)),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PolicyRule;
    use serde_json::json;
    use std::sync::Arc;

    fn principal() -> Principal {
        Principal {
            tenant: Arc::from("acme"),
            app: Arc::from("bot"),
            app_key: Arc::from("acme/bot"),
            key_id: Arc::from("k1"),
            class: crate::config::Class::Batch,
            allow_models: Arc::default(),
            key_models: None,
            end_user: Some(Arc::from("alice")),
            via: "key",
            policy: Arc::default(),
        }
    }

    #[test]
    fn declarative_limits_and_tools() {
        let pol = CompiledPolicy::compile(&Policy {
            max_tokens: Some(100),
            deny_tools: vec!["shell".into()],
            ..Default::default()
        })
        .unwrap();
        let ok = RequestFacts::from_body(&json!({"model": "m", "max_tokens": 50}), 10);
        assert!(pol.check(&principal(), &ok).is_ok());
        let big = RequestFacts::from_body(&json!({"model": "m", "max_tokens": 500}), 10);
        assert!(
            pol.check(&principal(), &big)
                .unwrap_err()
                .contains("max_tokens")
        );
        let tool = RequestFacts::from_body(
            &json!({"model": "m", "tools": [{"type": "function", "function": {"name": "shell"}}]}),
            10,
        );
        assert!(
            pol.check(&principal(), &tool)
                .unwrap_err()
                .contains("shell")
        );
    }

    #[test]
    fn cel_rules() {
        let pol = CompiledPolicy::compile(&Policy {
            rules: vec![
                PolicyRule {
                    expr: "principal.class == 'batch' || !request.stream".into(),
                    message: None,
                },
                PolicyRule {
                    expr: "!('web_search' in request.tools) || principal.end_user == 'alice'"
                        .into(),
                    message: Some("only alice may search".into()),
                },
            ],
            ..Default::default()
        })
        .unwrap();
        let r = RequestFacts::from_body(
            &json!({"model": "m", "stream": true, "tools": [{"name": "web_search"}]}),
            1,
        );
        assert!(pol.check(&principal(), &r).is_ok());
        let mut p = principal();
        p.end_user = Some(Arc::from("bob"));
        assert_eq!(pol.check(&p, &r).unwrap_err(), "only alice may search");
        assert!(
            CompiledPolicy::compile(&Policy {
                rules: vec![PolicyRule {
                    expr: "((".into(),
                    message: None
                }],
                ..Default::default()
            })
            .is_err()
        );
    }
}
