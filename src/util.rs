//! HTTP framing helpers used by the API listener and egress connector.

use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};

pub async fn read_http_head<S>(stream: &mut S, cap: usize) -> io::Result<Vec<u8>>
where
    S: AsyncRead + Unpin,
{
    let (mut head, remainder) = read_http_head_with_remainder(stream, cap).await?;
    head.extend_from_slice(&remainder);
    Ok(head)
}

pub async fn read_http_head_with_remainder<S>(
    stream: &mut S,
    cap: usize,
) -> io::Result<(Vec<u8>, Vec<u8>)>
where
    S: AsyncRead + Unpin,
{
    let mut buffer = Vec::with_capacity(1024);
    let mut chunk = [0_u8; 1024];
    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok((buffer, Vec::new()));
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(start) = find_sub(&buffer, b"\r\n\r\n") {
            let end = start + 4;
            if end > cap {
                return Err(header_too_large());
            }
            let remainder = buffer.split_off(end);
            return Ok((buffer, remainder));
        }
        if buffer.len() > cap {
            return Err(header_too_large());
        }
    }
}

fn find_sub(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|part| part == needle)
}

pub fn http_2xx(head: &[u8]) -> bool {
    let line_end = find_sub(head, b"\r\n").unwrap_or(head.len());
    let line = String::from_utf8_lossy(&head[..line_end]);
    let mut parts = line.split_whitespace();
    let _version = parts.next();
    matches!(parts.next(), Some(code) if code.starts_with('2'))
}

fn header_too_large() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "header too large")
}
