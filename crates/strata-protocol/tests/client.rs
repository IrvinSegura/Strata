//! The client against fake servers that misbehave in one way each.

use strata_protocol::{Client, ClientError, HANDSHAKE_LEN, VERSION, handshake};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Starts a one-connection server that reads the handshake and then runs `behave`.
async fn fake_server<F, Fut>(behave: F) -> std::net::SocketAddr
where
    F: FnOnce(TcpStream) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut hello = [0; HANDSHAKE_LEN];
        stream.read_exact(&mut hello).await.unwrap();
        assert_eq!(hello, handshake(VERSION));
        behave(stream).await;
    });
    addr
}

#[tokio::test]
async fn a_server_that_is_not_strata_is_detected() {
    let addr = fake_server(|mut stream| async move {
        stream.write_all(b"HTTP/1.1 400\r\n").await.unwrap();
    })
    .await;
    assert!(matches!(
        Client::connect(addr).await,
        Err(ClientError::NotStrata)
    ));
}

#[tokio::test]
async fn a_server_with_another_version_is_reported() {
    let addr = fake_server(|mut stream| async move {
        stream.write_all(&handshake(VERSION + 1)).await.unwrap();
    })
    .await;
    match Client::connect(addr).await {
        Err(ClientError::VersionMismatch { client, server }) => {
            assert_eq!((client, server), (VERSION, VERSION + 1));
        }
        other => panic!("expected a version mismatch, got {other:?}"),
    }
}

#[tokio::test]
async fn a_connection_closed_mid_request_breaks_the_client() {
    let addr = fake_server(|mut stream| async move {
        stream.write_all(&handshake(VERSION)).await.unwrap();
        // Read the request, then hang up without answering.
        let mut buf = [0; 64];
        let _ = stream.read(&mut buf).await.unwrap();
    })
    .await;
    let mut client = Client::connect(addr).await.unwrap();
    assert!(matches!(client.ping().await, Err(ClientError::Closed)));
    assert!(matches!(client.ping().await, Err(ClientError::Broken)));
}

#[tokio::test]
async fn a_response_to_another_request_is_a_protocol_error() {
    let addr = fake_server(|mut stream| async move {
        stream.write_all(&handshake(VERSION)).await.unwrap();
        let mut buf = [0; 64];
        let _ = stream.read(&mut buf).await.unwrap();
        let mut response = Vec::new();
        strata_protocol::encode_response(999, &strata_protocol::Response::Ok, &mut response)
            .unwrap();
        stream.write_all(&response).await.unwrap();
    })
    .await;
    let mut client = Client::connect(addr).await.unwrap();
    assert!(matches!(client.ping().await, Err(ClientError::Protocol(_))));
}
