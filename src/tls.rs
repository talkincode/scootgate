//! Verified TLS client configuration for proxy and Provider connections.

use anyhow::Context;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::PrivateKeyDer;
use std::io::BufReader;
use std::sync::Arc;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::TlsConnector;
use tracing::warn;

pub fn init_crypto() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn load_certs(path: &str) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let data = std::fs::read(path).with_context(|| format!("read cert {path}"))?;
    let mut reader = BufReader::new(&data[..]);
    let certs = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parse certs {path}"))?;
    anyhow::ensure!(!certs.is_empty(), "no certificates in {path}");
    Ok(certs)
}

fn load_key(path: &str) -> anyhow::Result<PrivateKeyDer<'static>> {
    let data = std::fs::read(path).with_context(|| format!("read key {path}"))?;
    let mut reader = BufReader::new(&data[..]);
    rustls_pemfile::private_key(&mut reader)
        .with_context(|| format!("parse key {path}"))?
        .ok_or_else(|| anyhow::anyhow!("no private key in {path}"))
}

fn root_store() -> rustls::RootCertStore {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Err(error) = add_extra_roots_from_env(&mut roots) {
        warn!(%error, "failed to load extra TLS root certificates");
    }
    roots
}

pub fn client_connector() -> TlsConnector {
    init_crypto();
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(root_store())
        .with_no_client_auth();
    TlsConnector::from(Arc::new(config))
}

/// Server-side TLS acceptor for API listener ingress. Enforces TLS 1.2+
/// and speaks HTTP/1.1 only (no ALPN h2).
pub fn server_acceptor(cert: &str, key: &str) -> anyhow::Result<TlsAcceptor> {
    init_crypto();
    let config = rustls::ServerConfig::builder_with_protocol_versions(&[
        &rustls::version::TLS12,
        &rustls::version::TLS13,
    ])
    .with_no_client_auth()
    .with_single_cert(load_certs(cert)?, load_key(key)?)
    .context("build server TLS config")?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

fn add_extra_roots_from_env(roots: &mut rustls::RootCertStore) -> anyhow::Result<()> {
    let Some(paths) = std::env::var_os("SCOOTGATE_EXTRA_CA_CERTS") else {
        return Ok(());
    };

    for path in std::env::split_paths(&paths) {
        let path = path
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("non-utf8 extra CA path"))?;
        for cert in load_certs(path)? {
            roots
                .add(cert)
                .with_context(|| format!("add extra CA cert {path}"))?;
        }
    }
    Ok(())
}
