//! Proxy-only backend connections through a configured remote upstream proxy endpoint.
//!
//! Every ScootGate-to-provider connection is established through the upstream HTTP
//! CONNECT or SOCKS5 listener configured in `[egress]`, authenticated with a
//! dedicated ScootGate service identity. There is intentionally no direct dial
//! path and no way to disable TLS certificate validation: when the proxy is
//! unreachable or refuses the tunnel, the connection fails closed.

use base64::Engine;
use serde::Deserialize;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_rustls::rustls::pki_types::ServerName;

use crate::io::IoStream;

#[cfg(test)]
#[path = "../../tests/common/mod.rs"]
pub(super) mod test_tls;

const MAX_PROXY_RESPONSE_HEAD_BYTES: usize = 8 * 1024;
const MAX_EGRESS_CONNECT_TIMEOUT_MS: u64 = 60_000;

/// Remote upstream proxy protocol carrying ScootGate egress.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EgressKind {
    HttpConnect,
    Socks5,
}

/// Required ScootGate egress boundary: the remote upstream proxy endpoint, the dedicated
/// service identity, and the tunnel handshake budget. TLS certificate
/// validation is always on for `tls = true`; there is no skip switch.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EgressConfig {
    pub kind: EgressKind,
    /// Remote proxy listener as `host:port`; the host may be a DNS name.
    pub addr: String,
    /// Dedicated upstream proxy account for this ScootGate; never a shared user login.
    pub username: String,
    pub password: String,
    /// Wrap the proxy connection in TLS (certificate validation mandatory).
    #[serde(default)]
    pub tls: bool,
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
}

fn default_connect_timeout_ms() -> u64 {
    10_000
}

impl EgressConfig {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        let (host, port) = split_host_port(&self.addr).ok_or_else(|| {
            anyhow::anyhow!(
                "ScootGate egress.addr must be host:port, got {:?}",
                self.addr
            )
        })?;
        anyhow::ensure!(
            !host.is_empty() && port > 0,
            "ScootGate egress.addr must be host:port with a non-zero port, got {:?}",
            self.addr
        );
        anyhow::ensure!(
            !self.username.trim().is_empty(),
            "ScootGate egress.username must not be empty (dedicated service identity required)"
        );
        anyhow::ensure!(
            !self.password.trim().is_empty(),
            "ScootGate egress.password must not be empty (dedicated service identity required)"
        );
        anyhow::ensure!(
            (1..=MAX_EGRESS_CONNECT_TIMEOUT_MS).contains(&self.connect_timeout_ms),
            "ScootGate egress.connect_timeout_ms must be in 1..={MAX_EGRESS_CONNECT_TIMEOUT_MS}"
        );
        Ok(())
    }

    fn connect_timeout(&self) -> Duration {
        Duration::from_millis(self.connect_timeout_ms)
    }
}

fn split_host_port(addr: &str) -> Option<(&str, u16)> {
    let (host, port) = addr.rsplit_once(':')?;
    Some((host, port.parse().ok()?))
}

/// Tunnel factory for provider connections. Holds the only way out of the
/// ScootGate: through the configured upstream proxy.
pub struct EgressClient {
    config: EgressConfig,
}

impl EgressClient {
    pub fn new(config: EgressConfig) -> Self {
        EgressClient { config }
    }

    pub fn kind(&self) -> EgressKind {
        self.config.kind
    }

    pub fn addr(&self) -> &str {
        &self.config.addr
    }

    /// Opens a tunnel to `host:port` through the configured upstream proxy. The
    /// whole dial + TLS + proxy handshake is bounded by
    /// `egress.connect_timeout_ms`. Fails closed: any proxy error is returned
    /// as-is and never retried against the provider directly.
    pub async fn connect(&self, host: &str, port: u16) -> anyhow::Result<Box<dyn IoStream>> {
        let timeout = self.config.connect_timeout();
        match tokio::time::timeout(timeout, self.handshake(host, port)).await {
            Ok(result) => result,
            Err(_) => anyhow::bail!(
                "egress tunnel to {host}:{port} via {} timed out after {timeout:?}",
                self.config.addr
            ),
        }
    }

    async fn handshake(&self, host: &str, port: u16) -> anyhow::Result<Box<dyn IoStream>> {
        let stream = self.dial_proxy().await?;
        match self.config.kind {
            EgressKind::HttpConnect => self.http_connect(stream, host, port).await,
            EgressKind::Socks5 => self.socks5_connect(stream, host, port).await,
        }
    }

    /// TCP-connect to the upstream proxy, wrapping in verified TLS when enabled.
    async fn dial_proxy(&self) -> anyhow::Result<Box<dyn IoStream>> {
        let (proxy_host, proxy_port) = split_host_port(&self.config.addr)
            .ok_or_else(|| anyhow::anyhow!("bad egress addr {:?}", self.config.addr))?;
        let tcp = crate::resolver::tcp_connect(proxy_host, proxy_port)
            .await
            .map_err(|e| anyhow::anyhow!("dial egress proxy {}: {e}", self.config.addr))?;
        let _ = tcp.set_nodelay(true);
        if !self.config.tls {
            return Ok(Box::new(tcp));
        }
        // Certificate validation is mandatory: the verifying connector is the
        // only one this module can reach for.
        let connector = crate::tls::client_connector();
        let server_name = ServerName::try_from(proxy_host)
            .map_err(|e| anyhow::anyhow!("bad egress sni {proxy_host}: {e}"))?
            .to_owned();
        let stream = connector
            .connect(server_name, tcp)
            .await
            .map_err(|e| anyhow::anyhow!("egress proxy tls {}: {e}", self.config.addr))?;
        Ok(Box::new(stream))
    }

    async fn http_connect(
        &self,
        mut stream: Box<dyn IoStream>,
        host: &str,
        port: u16,
    ) -> anyhow::Result<Box<dyn IoStream>> {
        let token = base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{}", self.config.username, self.config.password));
        let request = format!(
            "CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\nProxy-Authorization: Basic {token}\r\nProxy-Connection: keep-alive\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await?;

        let head = crate::util::read_http_head(&mut stream, MAX_PROXY_RESPONSE_HEAD_BYTES).await?;
        if !crate::util::http_2xx(&head) {
            let text = String::from_utf8_lossy(&head);
            let line = text.lines().next().unwrap_or("");
            anyhow::bail!("egress proxy refused CONNECT {host}:{port}: {line}");
        }
        Ok(stream)
    }

    async fn socks5_connect(
        &self,
        mut stream: Box<dyn IoStream>,
        host: &str,
        port: u16,
    ) -> anyhow::Result<Box<dyn IoStream>> {
        // Offer username/password only: the dedicated service identity is
        // required, so an anonymous tunnel is never negotiated.
        stream.write_all(&[0x05, 0x01, 0x02]).await?;
        let mut method = [0u8; 2];
        stream.read_exact(&mut method).await?;
        anyhow::ensure!(method[0] == 0x05, "egress proxy bad socks version");
        anyhow::ensure!(
            method[1] == 0x02,
            "egress proxy did not accept username/password auth (method {:#x})",
            method[1]
        );

        let user = self.config.username.as_bytes();
        let pass = self.config.password.as_bytes();
        anyhow::ensure!(
            user.len() <= 255 && pass.len() <= 255,
            "egress credentials too long for socks5"
        );
        let mut auth = Vec::with_capacity(3 + user.len() + pass.len());
        auth.push(0x01);
        auth.push(user.len() as u8);
        auth.extend_from_slice(user);
        auth.push(pass.len() as u8);
        auth.extend_from_slice(pass);
        stream.write_all(&auth).await?;
        let mut auth_reply = [0u8; 2];
        stream.read_exact(&mut auth_reply).await?;
        anyhow::ensure!(
            auth_reply[1] == 0x00,
            "egress proxy rejected the ScootGate service identity"
        );

        let target = host.as_bytes();
        anyhow::ensure!(target.len() <= 255, "egress target hostname too long");
        let mut request = vec![0x05u8, 0x01, 0x00, 0x03, target.len() as u8];
        request.extend_from_slice(target);
        request.extend_from_slice(&port.to_be_bytes());
        stream.write_all(&request).await?;

        let mut reply = [0u8; 4];
        stream.read_exact(&mut reply).await?;
        anyhow::ensure!(
            reply[1] == 0x00,
            "egress proxy refused socks connect {host}:{port} (reply {:#x})",
            reply[1]
        );
        match reply[3] {
            0x01 => {
                let mut bound = [0u8; 4 + 2];
                stream.read_exact(&mut bound).await?;
            }
            0x04 => {
                let mut bound = [0u8; 16 + 2];
                stream.read_exact(&mut bound).await?;
            }
            0x03 => {
                let mut len = [0u8; 1];
                stream.read_exact(&mut len).await?;
                let mut bound = vec![0u8; len[0] as usize + 2];
                stream.read_exact(&mut bound).await?;
            }
            other => anyhow::bail!("egress proxy bad bound address type {other:#x}"),
        }
        Ok(stream)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::test_tls;

    const USERNAME: &str = "gate-egress-service";
    const PASSWORD: &str = "gate-egress-password";

    fn config(kind: EgressKind, addr: SocketAddr) -> EgressConfig {
        EgressConfig {
            kind,
            addr: addr.to_string(),
            username: USERNAME.to_string(),
            password: PASSWORD.to_string(),
            tls: false,
            connect_timeout_ms: 2_000,
        }
    }

    fn parse(input: &str) -> Result<EgressConfig, toml::de::Error> {
        toml::from_str(input)
    }

    async fn expect_connect_err(
        client: &EgressClient,
        host: &str,
        port: u16,
        what: &str,
    ) -> anyhow::Error {
        match client.connect(host, port).await {
            Ok(_) => panic!("{what}: tunnel unexpectedly established"),
            Err(error) => error,
        }
    }

    #[test]
    fn egress_config_requires_a_dedicated_service_identity_and_sane_bounds() {
        let valid = parse(
            r#"
kind = "http_connect"
addr = "proxy.internal:8080"
username = "gate-egress"
password = "secret"
"#,
        )
        .expect("valid egress config parses");
        valid.validate().expect("valid egress config validates");
        assert_eq!(valid.kind, EgressKind::HttpConnect);
        assert!(!valid.tls);
        assert_eq!(valid.connect_timeout_ms, 10_000);

        for (name, input) in [
            (
                "unknown-kind",
                r#"
kind = "direct"
addr = "proxy.internal:8080"
username = "gate-egress"
password = "secret"
"#,
            ),
            (
                "cert-skip-knob-rejected",
                r#"
kind = "http_connect"
addr = "proxy.internal:8080"
username = "gate-egress"
password = "secret"
skip_cert_verify = true
"#,
            ),
        ] {
            assert!(parse(input).is_err(), "{name} must fail to parse");
        }

        for (name, input, expected) in [
            (
                "missing-port",
                r#"
kind = "http_connect"
addr = "proxy.internal"
username = "gate-egress"
password = "secret"
"#,
                "host:port",
            ),
            (
                "zero-port",
                r#"
kind = "http_connect"
addr = "proxy.internal:0"
username = "gate-egress"
password = "secret"
"#,
                "non-zero port",
            ),
            (
                "empty-username",
                r#"
kind = "http_connect"
addr = "proxy.internal:8080"
username = " "
password = "secret"
"#,
                "egress.username",
            ),
            (
                "empty-password",
                r#"
kind = "socks5"
addr = "proxy.internal:1080"
username = "gate-egress"
password = ""
"#,
                "egress.password",
            ),
            (
                "zero-timeout",
                r#"
kind = "http_connect"
addr = "proxy.internal:8080"
username = "gate-egress"
password = "secret"
connect_timeout_ms = 0
"#,
                "connect_timeout_ms",
            ),
            (
                "unbounded-timeout",
                r#"
kind = "http_connect"
addr = "proxy.internal:8080"
username = "gate-egress"
password = "secret"
connect_timeout_ms = 60001
"#,
                "connect_timeout_ms",
            ),
        ] {
            let error = parse(input)
                .expect("shape parses")
                .validate()
                .expect_err(&format!("{name} must fail validation"))
                .to_string();
            assert!(
                error.contains(expected),
                "{name}: expected {expected:?} in {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn http_connect_egress_tunnels_bytes_with_the_service_identity() {
        let proxy = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let proxy_addr = proxy.local_addr().expect("proxy addr");
        let expected_basic =
            base64::engine::general_purpose::STANDARD.encode(format!("{USERNAME}:{PASSWORD}"));
        let server = tokio::spawn(async move {
            let (mut stream, _) = proxy.accept().await.expect("accept");
            let head = crate::util::read_http_head(&mut stream, 8192)
                .await
                .expect("read CONNECT");
            let head = String::from_utf8_lossy(&head).to_string();
            assert!(
                head.starts_with("CONNECT provider.example.com:443 HTTP/1.1\r\n"),
                "unexpected CONNECT head: {head}"
            );
            assert!(
                head.contains(&format!("Proxy-Authorization: Basic {expected_basic}")),
                "missing dedicated service identity in: {head}"
            );
            stream
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await
                .expect("write 200");
            let mut payload = [0u8; 5];
            stream.read_exact(&mut payload).await.expect("read payload");
            assert_eq!(&payload, b"hello");
            stream.write_all(b"world").await.expect("echo");
        });

        let client = EgressClient::new(config(EgressKind::HttpConnect, proxy_addr));
        let mut tunnel = client
            .connect("provider.example.com", 443)
            .await
            .expect("tunnel established");
        tunnel.write_all(b"hello").await.expect("send");
        let mut reply = [0u8; 5];
        tunnel.read_exact(&mut reply).await.expect("receive");
        assert_eq!(&reply, b"world");
        server.await.expect("proxy task");
    }

    #[tokio::test]
    async fn socks5_egress_tunnels_bytes_with_the_service_identity() {
        let proxy = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let proxy_addr = proxy.local_addr().expect("proxy addr");
        let server = tokio::spawn(async move {
            let (mut stream, _) = proxy.accept().await.expect("accept");
            let mut greeting = [0u8; 3];
            stream.read_exact(&mut greeting).await.expect("greeting");
            assert_eq!(greeting, [0x05, 0x01, 0x02], "must offer userpass only");
            stream.write_all(&[0x05, 0x02]).await.expect("select auth");

            let mut header = [0u8; 2];
            stream.read_exact(&mut header).await.expect("auth header");
            assert_eq!(header[0], 0x01);
            let mut user = vec![0u8; header[1] as usize];
            stream.read_exact(&mut user).await.expect("username");
            let mut pass_len = [0u8; 1];
            stream.read_exact(&mut pass_len).await.expect("pass len");
            let mut pass = vec![0u8; pass_len[0] as usize];
            stream.read_exact(&mut pass).await.expect("password");
            assert_eq!(user, USERNAME.as_bytes());
            assert_eq!(pass, PASSWORD.as_bytes());
            stream.write_all(&[0x01, 0x00]).await.expect("auth ok");

            let mut request = [0u8; 5];
            stream.read_exact(&mut request).await.expect("request");
            assert_eq!(&request[..4], &[0x05, 0x01, 0x00, 0x03]);
            let mut target = vec![0u8; request[4] as usize + 2];
            stream.read_exact(&mut target).await.expect("target");
            assert_eq!(&target[..request[4] as usize], b"provider.example.com");
            stream
                .write_all(&[0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                .await
                .expect("reply");

            let mut payload = [0u8; 4];
            stream.read_exact(&mut payload).await.expect("payload");
            assert_eq!(&payload, b"ping");
            stream.write_all(b"pong").await.expect("echo");
        });

        let client = EgressClient::new(config(EgressKind::Socks5, proxy_addr));
        let mut tunnel = client
            .connect("provider.example.com", 443)
            .await
            .expect("tunnel established");
        tunnel.write_all(b"ping").await.expect("send");
        let mut reply = [0u8; 4];
        tunnel.read_exact(&mut reply).await.expect("receive");
        assert_eq!(&reply, b"pong");
        server.await.expect("proxy task");
    }

    #[tokio::test]
    async fn proxy_refusal_fails_closed_without_dialing_the_provider() {
        // A live "provider" that must never see a connection.
        let provider = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind provider");
        let provider_addr = provider.local_addr().expect("provider addr");
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        tokio::spawn(async move {
            while provider.accept().await.is_ok() {
                seen.fetch_add(1, Ordering::SeqCst);
            }
        });

        let proxy = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let proxy_addr = proxy.local_addr().expect("proxy addr");
        tokio::spawn(async move {
            let (mut stream, _) = proxy.accept().await.expect("accept");
            let _ = crate::util::read_http_head(&mut stream, 8192).await;
            let _ = stream
                .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                .await;
        });

        let client = EgressClient::new(config(EgressKind::HttpConnect, proxy_addr));
        let error = expect_connect_err(
            &client,
            "127.0.0.1",
            provider_addr.port(),
            "refused tunnel must fail",
        )
        .await;
        assert!(
            error.to_string().contains("403"),
            "error must surface the proxy refusal: {error}"
        );

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            0,
            "provider must never be dialed directly"
        );
    }

    #[tokio::test]
    async fn socks5_identity_rejection_fails_closed() {
        let proxy = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let proxy_addr = proxy.local_addr().expect("proxy addr");
        tokio::spawn(async move {
            let (mut stream, _) = proxy.accept().await.expect("accept");
            let mut greeting = [0u8; 3];
            let _ = stream.read_exact(&mut greeting).await;
            let _ = stream.write_all(&[0x05, 0x02]).await;
            let mut header = [0u8; 2];
            let _ = stream.read_exact(&mut header).await;
            let mut rest = vec![0u8; 512];
            let _ = stream.read(&mut rest).await;
            let _ = stream.write_all(&[0x01, 0x01]).await;
        });

        let client = EgressClient::new(config(EgressKind::Socks5, proxy_addr));
        let error = expect_connect_err(
            &client,
            "provider.example.com",
            443,
            "rejected identity must fail",
        )
        .await;
        assert!(
            error.to_string().contains("service identity"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn unresponsive_proxy_is_bounded_by_the_connect_timeout() {
        let proxy = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let proxy_addr = proxy.local_addr().expect("proxy addr");
        tokio::spawn(async move {
            // Accept and hold the connection without ever answering.
            let (stream, _) = proxy.accept().await.expect("accept");
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(stream);
        });

        let mut short = config(EgressKind::HttpConnect, proxy_addr);
        short.connect_timeout_ms = 200;
        let client = EgressClient::new(short);
        let started = std::time::Instant::now();
        let error = expect_connect_err(
            &client,
            "provider.example.com",
            443,
            "handshake must time out",
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "timeout was not bounded"
        );
        assert!(
            error.to_string().contains("timed out"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn tls_egress_refuses_untrusted_proxy_certificates() {
        crate::tls::init_crypto();
        let dir = std::env::temp_dir().join(format!("scootgate-egress-tls-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create tls fixture dir");
        let cert_path = dir.join("cert.pem");
        let key_path = dir.join("key.pem");
        std::fs::write(&cert_path, test_tls::TEST_CERT).expect("write cert");
        std::fs::write(&key_path, test_tls::TEST_KEY).expect("write key");
        let acceptor = crate::tls::server_acceptor(
            cert_path.to_str().expect("cert path"),
            key_path.to_str().expect("key path"),
        )
        .expect("test acceptor");
        let _ = std::fs::remove_dir_all(&dir);
        let proxy = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let proxy_addr = proxy.local_addr().expect("proxy addr");
        tokio::spawn(async move {
            let (stream, _) = proxy.accept().await.expect("accept");
            // Handshake fails at the client; just attempt the accept.
            let _ = acceptor.accept(stream).await;
        });

        let mut tls_config = config(EgressKind::HttpConnect, proxy_addr);
        tls_config.addr = format!("localhost:{}", proxy_addr.port());
        tls_config.tls = true;
        let client = EgressClient::new(tls_config);
        let error = expect_connect_err(
            &client,
            "provider.example.com",
            443,
            "self-signed proxy certificate must be rejected",
        )
        .await;
        assert!(
            error.to_string().contains("tls"),
            "unexpected error: {error}"
        );
    }
}
