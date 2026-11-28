//! Logging and OpenTelemetry tracing setup, plus W3C trace context propagation.
//!
//! Spans follow the OpenTelemetry GenAI semantic conventions where they apply
//! (`gen_ai.operation.name`, `gen_ai.request.model`, `gen_ai.provider.name`,
//! `gen_ai.usage.input_tokens`, ...). Prompts and completions are never recorded.

use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use axum::http::HeaderMap;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

use crate::config::TelemetryConfig;

static ENABLED: AtomicBool = AtomicBool::new(false);

/// True once an OTLP exporter is installed; propagation is skipped otherwise.
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// Keeps the tracer provider alive; flushes pending spans when dropped.
pub struct Guard(Option<SdkTracerProvider>);

impl Guard {
    pub fn flush(&self) {
        if let Some(p) = &self.0 {
            let _ = p.force_flush();
        }
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = p.shutdown();
        }
    }
}

/// Build the OTLP tracer provider if telemetry is configured (or `OTEL_EXPORTER_OTLP_ENDPOINT`
/// is set). Returns `None` when tracing export is off.
pub fn provider(cfg: Option<&TelemetryConfig>) -> Result<Option<SdkTracerProvider>> {
    let env = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .ok()
        .or_else(|| std::env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").ok());
    let endpoint = cfg.and_then(|c| c.otlp_endpoint.clone());
    if endpoint.is_none() && env.is_none() {
        if cfg.is_some() {
            tracing::warn!(
                "telemetry configured without otlp_endpoint or OTEL_EXPORTER_OTLP_ENDPOINT; tracing export is off"
            );
        }
        return Ok(None);
    }
    let mut b = opentelemetry_otlp::SpanExporter::builder().with_http();
    if let Some(ep) = endpoint {
        let ep = ep.trim_end_matches('/');
        b = b.with_endpoint(if ep.ends_with("/v1/traces") {
            ep.to_string()
        } else {
            format!("{ep}/v1/traces")
        });
    }
    let exporter = b.build().context("building OTLP span exporter")?;
    let ratio = cfg.map_or(1.0, |c| c.sample_ratio);
    let service = cfg.map_or("kaproxy".to_string(), |c| c.service_name.clone());
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            ratio,
        ))))
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(service)
                .build(),
        )
        .build();
    Ok(Some(provider))
}

/// Install JSON logs (filtered by `RUST_LOG`, default `info`) and, if given, the OTel layer.
/// Call once per process.
pub fn init(provider: Option<SdkTracerProvider>) -> Guard {
    let fmt = tracing_subscriber::fmt::layer()
        .json()
        .with_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()));
    let otel = provider.as_ref().map(|p| {
        opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
        // Gateway spans are at info level; keep them regardless of the log filter.
        tracing_opentelemetry::layer()
            .with_tracer(p.tracer("kaproxy"))
            .with_filter(EnvFilter::new("kaproxy=info"))
    });
    let _ = tracing_subscriber::registry()
        .with(fmt)
        .with(otel)
        .try_init();
    ENABLED.store(provider.is_some(), Ordering::Relaxed);
    Guard(provider)
}

struct HeaderExtractor<'a>(&'a HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }
    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|k| k.as_str()).collect()
    }
}

struct HeaderInjector<'a>(&'a mut reqwest::header::HeaderMap);

impl Injector for HeaderInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let (Ok(k), Ok(v)) = (
            reqwest::header::HeaderName::from_bytes(key.as_bytes()),
            reqwest::header::HeaderValue::from_str(&value),
        ) {
            self.0.insert(k, v);
        }
    }
}

/// Continue the client's trace (`traceparent` / `tracestate`) in `span`.
pub fn adopt_parent(span: &tracing::Span, headers: &HeaderMap) {
    if !enabled() || !headers.contains_key("traceparent") {
        return;
    }
    let cx = TraceContextPropagator::new().extract(&HeaderExtractor(headers));
    let _ = span.set_parent(cx);
}

/// Add `traceparent` for `span` to an upstream request.
pub fn inject(span: &tracing::Span, headers: &mut reqwest::header::HeaderMap) {
    if !enabled() {
        return;
    }
    let cx = span.context();
    TraceContextPropagator::new().inject_context(&cx, &mut HeaderInjector(headers));
}
