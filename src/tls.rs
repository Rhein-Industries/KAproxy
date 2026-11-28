//! HTTPS listener with optional client-certificate (mTLS) identities.

use std::sync::Arc;

use anyhow::{Context, Result};
use axum::Router;
use axum::body::Body;
use axum::http::Request;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use rustls::ServerConfig;
use rustls::pki_types::CertificateDer;
use rustls::server::WebPkiClientVerifier;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;

use crate::auth::PeerIdentity;
use crate::config::TlsConfig;

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn load_certs(path: &str) -> Result<Vec<CertificateDer<'static>>> {
    let pem = std::fs::read(path).with_context(|| format!("reading {path}"))?;
    rustls_pemfile::certs(&mut &pem[..])
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing certificates in {path}"))
}

pub fn server_config(cfg: &TlsConfig) -> Result<Arc<ServerConfig>> {
    let certs = load_certs(&cfg.cert)?;
    let key_pem = std::fs::read(&cfg.key).with_context(|| format!("reading {}", cfg.key))?;
    let key = rustls_pemfile::private_key(&mut &key_pem[..])?
        .with_context(|| format!("no private key in {}", cfg.key))?;
    let builder =
        ServerConfig::builder_with_provider(provider()).with_safe_default_protocol_versions()?;
    let builder = match &cfg.client_ca {
        Some(ca) => {
            let mut roots = rustls::RootCertStore::empty();
            for c in load_certs(ca)? {
                roots.add(c)?;
            }
            // Clients without a certificate are still accepted; they authenticate with keys or JWTs.
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider())
                .allow_unauthenticated()
                .build()?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let mut sc = builder.with_single_cert(certs, key)?;
    sc.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(sc))
}

/// Identities from a verified client certificate: SAN URIs (e.g. SPIFFE IDs), SAN DNS names
/// and `CN=<common name>`.
pub fn peer_identity(certs: &[CertificateDer<'_>]) -> PeerIdentity {
    let mut ids = Vec::new();
    if let Some(leaf) = certs.first()
        && let Ok((_, cert)) = x509_parser::parse_x509_certificate(leaf) {
            if let Ok(Some(san)) = cert.subject_alternative_name() {
                for n in &san.value.general_names {
                    match n {
                        x509_parser::extensions::GeneralName::URI(u) => ids.push(u.to_string()),
                        x509_parser::extensions::GeneralName::DNSName(d) => ids.push(d.to_string()),
                        _ => {}
                    }
                }
            }
            for cn in cert.subject().iter_common_name() {
                if let Ok(s) = cn.as_str() {
                    ids.push(format!("CN={s}"));
                }
            }
        }
    PeerIdentity { ids }
}

pub async fn serve(
    listener: TcpListener,
    router: Router,
    tls: Arc<ServerConfig>,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<()> {
    let acceptor = TlsAcceptor::from(tls);
    tokio::pin!(shutdown);
    loop {
        let (stream, remote) = tokio::select! {
            r = listener.accept() => r?,
            _ = &mut shutdown => return Ok(()),
        };
        let acceptor = acceptor.clone();
        let router = router.clone();
        tokio::spawn(async move {
            let _ = stream.set_nodelay(true);
            let tls = match acceptor.accept(stream).await {
                Ok(t) => t,
                Err(e) => return tracing::debug!(%remote, error = %e, "TLS handshake failed"),
            };
            let peer = tls
                .get_ref()
                .1
                .peer_certificates()
                .map(peer_identity)
                .unwrap_or_default();
            let svc = tower::service_fn(move |mut req: Request<hyper::body::Incoming>| {
                req.extensions_mut().insert(peer.clone());
                router.clone().oneshot(req.map(Body::new))
            });
            if let Err(e) = Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(TokioIo::new(tls), TowerToHyperService::new(svc))
                .await
            {
                tracing::debug!(%remote, error = %e, "connection error");
            }
        });
    }
}
