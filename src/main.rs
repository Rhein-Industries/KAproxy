use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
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
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .json()
        .init();

    let cli = Cli::parse();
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
    let listen = cfg.listen.clone();
    let state = AppState::new(Runtime::build(&cfg)?);
    spawn_reload(state.clone(), path);
    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .with_context(|| format!("binding {listen}"))?;
    tracing::info!(%listen, "kaproxy listening");
    axum::serve(listener, router(state))
        .with_graceful_shutdown(shutdown())
        .await?;
    Ok(())
}

/// Reload config on SIGHUP. In-flight requests keep the runtime they started with.
fn spawn_reload(state: Arc<AppState>, path: PathBuf) {
    #[cfg(unix)]
    tokio::spawn(async move {
        let mut hup = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) {
            Ok(s) => s,
            Err(e) => return tracing::error!(error = %e, "cannot install SIGHUP handler"),
        };
        while hup.recv().await.is_some() {
            match Config::load(&path).and_then(|c| Runtime::build(&c)) {
                Ok(rt) => {
                    state.runtime.store(Arc::new(rt));
                    tracing::info!(path = %path.display(), "config reloaded");
                }
                Err(e) => tracing::error!(
                    error = format!("{e:#}"),
                    "config reload failed; keeping previous config"
                ),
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
