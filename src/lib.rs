//! KAproxy: a QoS-first AI API gateway.

pub mod a2a;
pub mod adapters;
pub mod admin;
pub mod auth;
pub mod aws;
pub mod cache;
pub mod cluster;
pub mod config;
pub mod gcp;
pub mod ir;
pub mod lb;
pub mod mcp;
pub mod metrics;
pub mod policy;
pub mod qos;
pub mod ratelimit;
pub mod realtime;
pub mod runtime;
pub mod semantic;
pub mod server;
pub mod sse;
pub mod telemetry;
pub mod tls;
