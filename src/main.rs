use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use kaproxy::auth::KeyStore;
use kaproxy::config::Config;
use kaproxy::runtime::Runtime;
use kaproxy::server::{AppState, router};

#[derive(Parser)]
#[command(name = "kaproxy", version, about = "QoS-first AI API gateway")]
struct Cli {
    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the gateway (default).
    Serve {
        #[arg(short, long, default_value = "kaproxy.yaml", env = "KAPROXY_CONFIG")]
        config: PathBuf,
    },
    /// Validate a config file and exit.
    Check {
        #[arg(short, long, default_value = "kaproxy.yaml")]
        config: PathBuf,
    },
    /// Print the SHA-256 to put in a key's `sha256` field.
    HashKey { key: String },
    /// Generate a new random virtual key and its hash.
    GenKey,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    if !matches!(cli.cmd, None | Some(Cmd::Serve { .. })) {
        kaproxy::telemetry::init(None);
    }
    match cli.cmd.unwrap_or(Cmd::Serve {
        config: std::env::var_os("KAPROXY_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("kaproxy.yaml")),
    }) {
        Cmd::HashKey { key } => println!("{}", kaproxy::auth::hash_key(&key)),
        Cmd::GenKey => {
            let k = kaproxy::auth::generate_key();
            println!("key:    {k}\nsha256: {}", kaproxy::auth::hash_key(&k));
        }
        Cmd::Check { config } => {
            let cfg = Config::load(&config)?;
            Runtime::build(&cfg)?;
            println!(
                "{}: ok ({} models, {} tenants)",
                config.display(),
                cfg.models.len(),
                cfg.tenants.len()
            );
        }
        Cmd::Serve { config } => serve(config).await?,
    }
    Ok(())
}

async fn serve(path: PathBuf) -> Result<()> {
    let cfg = Config::load(&path)?;
    let _telemetry =
        kaproxy::telemetry::init(kaproxy::telemetry::provider(cfg.telemetry.as_ref())?);
    let listen = cfg.listen.clone();
    let keys = KeyStore::open(cfg.admin.key_store.clone().map(PathBuf::from))?;
    let state = AppState::with(Runtime::build(&cfg)?, keys, Some(path));
    if let Some(c) = &cfg.cluster {
        kaproxy::cluster::Cluster::new(c)?.spawn(state.clone());
    }
    if let Some(r) = &cfg.cache.semantic.redis {
        kaproxy::semantic::Share::new(r, cfg.cluster.as_ref())?.spawn(&state.semantic);
    }
    spawn_reload(state.clone());
    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .with_context(|| format!("binding {listen}"))?;
    match &cfg.tls {
        Some(t) => {
            let tls = kaproxy::tls::server_config(t)?;
            tracing::info!(%listen, mtls = t.client_ca.is_some(), "kaproxy listening (https)");
            kaproxy::tls::serve(listener, router(state), tls, shutdown()).await?;
        }
        None => {
            tracing::info!(%listen, "kaproxy listening");
            // Small realtime frames and SSE chunks must not wait on Nagle's algorithm.
            use axum::serve::ListenerExt;
            let listener = listener.tap_io(|tcp| {
                let _ = tcp.set_nodelay(true);
            });
            axum::serve(listener, router(state))
                .with_graceful_shutdown(shutdown())
                .await?;
        }
    }
    Ok(())
}

/// Reload config on SIGHUP. In-flight requests keep the runtime they started with.
fn spawn_reload(state: Arc<AppState>) {
    #[cfg(unix)]
    tokio::spawn(async move {
        let mut hup = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) {
            Ok(s) => s,
            Err(e) => return tracing::error!(error = %e, "cannot install SIGHUP handler"),
        };
        while hup.recv().await.is_some() {
            if let Err(e) = kaproxy::server::reload(&state) {
                tracing::error!(
                    error = format!("{e:#}"),
                    "config reload failed; keeping previous config"
                );
            }
        }
    });
}

async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
    tracing::info!("shutting down");
}
