//! Object-safe duplex stream abstraction shared by plain TCP and TLS egress.

use tokio::io::{AsyncRead, AsyncWrite};

pub trait IoStream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send + ?Sized> IoStream for T {}
