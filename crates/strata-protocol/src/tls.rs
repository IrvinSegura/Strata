//! TLS for client and peer connections, with [`rustls`](tokio_rustls::rustls).
//!
//! A server presents a certificate chain and key read from PEM files; clients and other
//! members check it against the certificate authorities in a PEM file of their own. The
//! name checked is the host part of the address dialed, a DNS name or an IP address, so
//! the certificate must list it among its subject alternative names.

use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::rustls::{self, RootCertStore};
use tokio_rustls::{TlsAcceptor, TlsConnector, client, server};

pub use tokio_rustls::rustls::{ClientConfig, ServerConfig};

/// TLS settings that could not be loaded.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TlsError {
    /// A PEM file could not be read or holds nothing usable.
    #[error("{path}: {reason}")]
    File {
        /// The file.
        path: String,
        /// What is wrong with it.
        reason: String,
    },
    /// The certificates and key do not make a valid configuration.
    #[error("invalid TLS configuration: {0}")]
    Config(#[from] rustls::Error),
}

fn file_error(path: &Path, reason: &impl ToString) -> TlsError {
    TlsError::File {
        path: path.display().to_string(),
        reason: reason.to_string(),
    }
}

/// `ring` rather than rustls's default `aws-lc-rs`, whose C build needs `CMake`. rustls
/// deprecates it only because it lacks post-quantum key exchange.
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn read_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|err| file_error(path, &err))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| file_error(path, &err))?;
    if certs.is_empty() {
        return Err(file_error(path, &"no certificate in the file"));
    }
    Ok(certs)
}

/// A server configuration presenting the certificate chain in `cert` with the private
/// key in `key`, both PEM files.
///
/// # Errors
///
/// [`TlsError`] if a file cannot be read or the key does not match.
pub fn server_config(cert: &Path, key: &Path) -> Result<Arc<ServerConfig>, TlsError> {
    let certs = read_certs(cert)?;
    let key = PrivateKeyDer::from_pem_file(key).map_err(|err| file_error(key, &err))?;
    let config = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    Ok(Arc::new(config))
}

/// A client configuration that trusts the certificate authorities in `ca`, a PEM file.
///
/// # Errors
///
/// [`TlsError`] if the file cannot be read or holds no valid certificate.
pub fn client_config(ca: &Path) -> Result<Arc<ClientConfig>, TlsError> {
    let mut roots = RootCertStore::empty();
    for cert in read_certs(ca)? {
        roots.add(cert)?;
    }
    let config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

/// The name a certificate must carry for a server dialed at `addr` (`host:port`).
///
/// # Errors
///
/// [`io::ErrorKind::InvalidInput`] if the host is neither a DNS name nor an IP address.
pub fn server_name(addr: &str) -> io::Result<ServerName<'static>> {
    let host = match addr.rsplit_once(':') {
        Some((host, port)) if port.parse::<u16>().is_ok() => host,
        _ => addr,
    };
    let host = host.trim_start_matches('[').trim_end_matches(']');
    ServerName::try_from(host.to_owned()).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{host} is not a valid TLS server name: {err}"),
        )
    })
}

/// Runs the client side of a TLS handshake over `tcp`, checking the server's
/// certificate for `addr`.
///
/// # Errors
///
/// Any I/O or TLS failure, as an [`io::Error`].
pub async fn connect(config: Arc<ClientConfig>, addr: &str, tcp: TcpStream) -> io::Result<Stream> {
    let name = server_name(addr)?;
    let stream = TlsConnector::from(config).connect(name, tcp).await?;
    Ok(Stream::Client(Box::new(stream)))
}

/// Runs the server side of a TLS handshake over `tcp`.
///
/// # Errors
///
/// Any I/O or TLS failure, as an [`io::Error`].
pub async fn accept(config: Arc<ServerConfig>, tcp: TcpStream) -> io::Result<Stream> {
    let stream = TlsAcceptor::from(config).accept(tcp).await?;
    Ok(Stream::Server(Box::new(stream)))
}

/// A connection, encrypted or not.
#[derive(Debug)]
pub enum Stream {
    /// Plain TCP.
    Plain(TcpStream),
    /// TLS, as the client.
    Client(Box<client::TlsStream<TcpStream>>),
    /// TLS, as the server.
    Server(Box<server::TlsStream<TcpStream>>),
}

impl Stream {
    /// The TCP connection underneath.
    pub fn tcp(&self) -> &TcpStream {
        match self {
            Stream::Plain(tcp) => tcp,
            Stream::Client(tls) => tls.get_ref().0,
            Stream::Server(tls) => tls.get_ref().0,
        }
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Stream::Client(s) => Pin::new(s).poll_read(cx, buf),
            Stream::Server(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Stream::Client(s) => Pin::new(s).poll_write(cx, buf),
            Stream::Server(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_flush(cx),
            Stream::Client(s) => Pin::new(s).poll_flush(cx),
            Stream::Server(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Stream::Client(s) => Pin::new(s).poll_shutdown(cx),
            Stream::Server(s) => Pin::new(s).poll_shutdown(cx),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_write_vectored(cx, bufs),
            Stream::Client(s) => Pin::new(s).poll_write_vectored(cx, bufs),
            Stream::Server(s) => Pin::new(s).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Stream::Plain(s) => s.is_write_vectored(),
            Stream::Client(s) => s.is_write_vectored(),
            Stream::Server(s) => s.is_write_vectored(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_names_come_from_the_host_part() {
        assert_eq!(
            server_name("db.example.com:7379").unwrap(),
            ServerName::try_from("db.example.com").unwrap()
        );
        assert!(matches!(
            server_name("127.0.0.1:7379").unwrap(),
            ServerName::IpAddress(_)
        ));
        assert!(matches!(
            server_name("[::1]:7379").unwrap(),
            ServerName::IpAddress(_)
        ));
        assert!(server_name("not a name:1").is_err());
    }
}
