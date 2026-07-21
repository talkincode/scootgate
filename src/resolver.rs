//! System DNS resolution used to reach the configured upstream egress proxy.

use std::io;
use std::net::{IpAddr, SocketAddr};
use tokio::net::TcpStream;

async fn resolve(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }

    let addrs: Vec<_> = tokio::net::lookup_host((host, port)).await?.collect();
    if addrs.is_empty() {
        return Err(io::Error::other(format!(
            "resolve {host}:{port}: no addresses"
        )));
    }
    Ok(addrs)
}

/// Resolve and connect, trying every returned address before failing.
pub async fn tcp_connect(host: &str, port: u16) -> io::Result<TcpStream> {
    let addrs = resolve(host, port).await?;
    let mut last_error = None;
    for addr in addrs {
        match TcpStream::connect(addr).await {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error
        .unwrap_or_else(|| io::Error::other(format!("connect {host}:{port}: no addresses"))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn literal_ip_does_not_require_dns() {
        assert_eq!(
            resolve("127.0.0.1", 8080).await.unwrap(),
            vec!["127.0.0.1:8080".parse().unwrap()]
        );
    }
}
