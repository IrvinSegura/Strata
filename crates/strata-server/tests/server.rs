//! The server over real TCP connections: requests, protocol errors, limits and shutdown.

use std::sync::Arc;
use std::time::Duration;

use strata_protocol::{
    CasOutcome, Client, ClientError, ErrorCode, HANDSHAKE_LEN, MAX_FRAME_LEN, Request, Response,
    VERSION, decode_response, encode_request, handshake, read_frame,
};
use strata_server::{Config, serve};
use strata_storage::{Db, Durability, MAX_KEY_LEN, MAX_VALUE_LEN, Options};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

/// Long enough for anything a test waits for to happen, short enough to fail fast.
const PATIENCE: Duration = Duration::from_secs(10);

fn options() -> Options {
    Options::default().durability(Durability::Buffered)
}

struct TestServer {
    addr: std::net::SocketAddr,
    db: Arc<Db>,
    dir: TempDir,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl TestServer {
    async fn start(config: Config) -> TestServer {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(dir.path(), &options()).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(serve(listener, Arc::clone(&db), config, async {
            stopped.await.ok();
        }));
        TestServer {
            addr,
            db,
            dir,
            stop,
            task,
        }
    }

    async fn client(&self) -> Client {
        timeout(PATIENCE, Client::connect(self.addr))
            .await
            .expect("connect timed out")
            .unwrap()
    }

    /// Stops the server, waits for it to return, and closes the database.
    async fn shut_down(self) -> TempDir {
        self.stop.send(()).unwrap();
        timeout(PATIENCE, self.task)
            .await
            .expect("server did not stop")
            .unwrap();
        drop(Arc::try_unwrap(self.db).expect("no connection still holds the database"));
        self.dir
    }
}

/// A connection that has completed the handshake, for sending hand-made frames.
async fn raw_connection(server: &TestServer) -> TcpStream {
    let mut stream = TcpStream::connect(server.addr).await.unwrap();
    stream.write_all(&handshake(VERSION)).await.unwrap();
    let mut reply = [0; HANDSHAKE_LEN];
    stream.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply, handshake(VERSION));
    stream
}

/// A frame holding `body`, which need not be a valid request.
fn frame(body: &[u8]) -> Vec<u8> {
    let len = u32::try_from(body.len()).unwrap();
    [&len.to_be_bytes()[..], body].concat()
}

async fn next_response(stream: &mut TcpStream) -> Option<(u64, Response)> {
    let mut buf = Vec::new();
    let more = timeout(PATIENCE, read_frame(stream, &mut buf))
        .await
        .expect("no response")
        .unwrap();
    more.then(|| decode_response(&buf).unwrap())
}

/// Whether the server closed `stream`, reading past anything it sent first.
async fn is_closed(stream: &mut TcpStream) -> bool {
    let mut sink = Vec::new();
    match timeout(PATIENCE, stream.read_to_end(&mut sink)).await {
        Ok(Ok(_)) => true,
        Ok(Err(err)) => err.kind() == std::io::ErrorKind::ConnectionReset,
        Err(_) => false,
    }
}

fn assert_server_error(result: Result<impl std::fmt::Debug, ClientError>, expected: ErrorCode) {
    match result {
        Err(ClientError::Server { code, .. }) => assert_eq!(code, expected),
        other => panic!("expected a {expected} error, got {other:?}"),
    }
}

#[tokio::test]
async fn put_get_and_delete() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;

    client.ping().await.unwrap();
    assert_eq!(client.get(b"k").await.unwrap(), None);
    client.put(b"k", b"v1").await.unwrap();
    client.put(b"k", b"v2").await.unwrap();
    assert_eq!(client.get(b"k").await.unwrap(), Some(b"v2".to_vec()));
    client.put(b"empty", b"").await.unwrap();
    assert_eq!(client.get(b"empty").await.unwrap(), Some(Vec::new()));
    client.delete(b"k").await.unwrap();
    client.delete(b"never-written").await.unwrap();
    assert_eq!(client.get(b"k").await.unwrap(), None);

    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn compare_and_set_writes_only_over_the_expected_value() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;

    // Create only if absent.
    let outcome = client
        .compare_and_set(b"k", None, Some(b"v1"))
        .await
        .unwrap();
    assert_eq!(outcome, CasOutcome::Swapped);
    let outcome = client
        .compare_and_set(b"k", None, Some(b"v2"))
        .await
        .unwrap();
    assert_eq!(outcome, CasOutcome::Mismatch(Some(b"v1".to_vec())));
    // Swap, and a stale swap that changes nothing.
    let outcome = client
        .compare_and_set(b"k", Some(b"v1"), Some(b"v2"))
        .await
        .unwrap();
    assert_eq!(outcome, CasOutcome::Swapped);
    let outcome = client
        .compare_and_set(b"k", Some(b"v1"), Some(b"v3"))
        .await
        .unwrap();
    assert_eq!(outcome, CasOutcome::Mismatch(Some(b"v2".to_vec())));
    assert_eq!(client.get(b"k").await.unwrap(), Some(b"v2".to_vec()));
    // Remove only if unchanged.
    let outcome = client
        .compare_and_set(b"k", Some(b"v2"), None)
        .await
        .unwrap();
    assert_eq!(outcome, CasOutcome::Swapped);
    assert_eq!(client.get(b"k").await.unwrap(), None);
    let outcome = client
        .compare_and_set(b"k", Some(b"v2"), None)
        .await
        .unwrap();
    assert_eq!(outcome, CasOutcome::Mismatch(None));

    assert_server_error(
        client.compare_and_set(b"", None, Some(b"v")).await,
        ErrorCode::InvalidArgument,
    );
    let too_large = vec![0; MAX_VALUE_LEN + 1];
    assert_server_error(
        client.compare_and_set(b"k", Some(&too_large), None).await,
        ErrorCode::InvalidArgument,
    );
    drop(client);
    server.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_compare_and_set_increments_lose_no_update() {
    let server = TestServer::start(Config::default()).await;
    let mut counters = Vec::new();
    for _ in 0..8 {
        let mut client = server.client().await;
        counters.push(tokio::spawn(async move {
            let mut done = 0;
            let mut seen = client.get(b"counter").await.unwrap();
            while done < 25 {
                let next = seen
                    .as_deref()
                    .map_or(0, |v| u64::from_le_bytes(v.try_into().unwrap()))
                    + 1;
                match client
                    .compare_and_set(b"counter", seen.as_deref(), Some(&next.to_le_bytes()))
                    .await
                    .unwrap()
                {
                    CasOutcome::Swapped => {
                        done += 1;
                        seen = Some(next.to_le_bytes().to_vec());
                    }
                    CasOutcome::Mismatch(current) => seen = current,
                }
                // Plain writes to another key run alongside.
                client.put(b"other", &next.to_le_bytes()).await.unwrap();
            }
        }));
    }
    for counter in counters {
        counter.await.unwrap();
    }
    let mut client = server.client().await;
    assert_eq!(
        client.get(b"counter").await.unwrap(),
        Some(200u64.to_le_bytes().to_vec())
    );
    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn reserved_keys_are_refused_and_hidden_from_scans() {
    let server = TestServer::start(Config::default()).await;
    let reserved = strata_server::APPLIED_KEY;
    // Written behind the server's back, as a cluster member's database holds it.
    server.db.put(reserved, b"position").unwrap();
    let mut client = server.client().await;
    client.put(b"visible", b"v").await.unwrap();
    assert_server_error(client.get(reserved).await, ErrorCode::InvalidArgument);
    assert_server_error(client.put(reserved, b"x").await, ErrorCode::InvalidArgument);
    assert_server_error(client.delete(reserved).await, ErrorCode::InvalidArgument);
    assert_server_error(
        client.compare_and_set(reserved, None, Some(b"x")).await,
        ErrorCode::InvalidArgument,
    );
    let (pairs, next) = client.scan(b"", None, 100).await.unwrap();
    assert_eq!(pairs, vec![(b"visible".to_vec(), b"v".to_vec())]);
    assert_eq!(next, None);
    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn acknowledged_writes_survive_a_restart() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;
    client.put(b"durable", b"yes").await.unwrap();
    client.put(b"gone", b"soon").await.unwrap();
    client.delete(b"gone").await.unwrap();
    drop(client);

    let dir = server.shut_down().await;
    let db = Db::open(dir.path(), &options()).unwrap();
    assert_eq!(db.get(b"durable").unwrap(), Some(b"yes".to_vec()));
    assert_eq!(db.get(b"gone").unwrap(), None);
}

#[tokio::test]
async fn the_largest_value_fits_in_a_frame() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;
    let value: Vec<u8> = (0..=250u8).cycle().take(MAX_VALUE_LEN).collect();
    client.put(b"big", &value).await.unwrap();
    assert_eq!(client.get(b"big").await.unwrap(), Some(value));
    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn invalid_arguments_are_reported_and_the_connection_stays_usable() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;

    assert_server_error(client.put(b"", b"v").await, ErrorCode::InvalidArgument);
    assert_server_error(client.get(b"").await, ErrorCode::InvalidArgument);
    let long_key = vec![b'k'; MAX_KEY_LEN + 1];
    assert_server_error(client.get(&long_key).await, ErrorCode::InvalidArgument);
    assert_server_error(client.delete(&long_key).await, ErrorCode::InvalidArgument);
    let too_big = vec![0; MAX_VALUE_LEN + 1];
    assert_server_error(client.put(b"k", &too_big).await, ErrorCode::InvalidArgument);
    client.ping().await.unwrap();

    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn unknown_and_malformed_requests_get_errors_on_a_working_connection() {
    let server = TestServer::start(Config::default()).await;
    let mut stream = raw_connection(&server).await;

    let unknown = [&9u64.to_be_bytes()[..], &[0x7f]].concat();
    stream.write_all(&frame(&unknown)).await.unwrap();
    let (id, response) = next_response(&mut stream).await.unwrap();
    assert_eq!(id, 9);
    assert!(matches!(
        response,
        Response::Error {
            code: ErrorCode::UnknownRequest,
            ..
        }
    ));

    // A get whose key length points past the end of the body.
    let truncated = [
        &10u64.to_be_bytes()[..],
        &[0x02],
        &100u32.to_be_bytes(),
        b"k",
    ]
    .concat();
    stream.write_all(&frame(&truncated)).await.unwrap();
    let (id, response) = next_response(&mut stream).await.unwrap();
    assert_eq!(id, 10);
    assert!(matches!(
        response,
        Response::Error {
            code: ErrorCode::BadRequest,
            ..
        }
    ));

    let mut ping = Vec::new();
    encode_request(11, &Request::Ping, &mut ping).unwrap();
    stream.write_all(&ping).await.unwrap();
    assert_eq!(next_response(&mut stream).await, Some((11, Response::Ok)));

    drop(stream);
    server.shut_down().await;
}

#[tokio::test]
async fn an_oversized_frame_is_answered_then_the_connection_closed() {
    let server = TestServer::start(Config::default()).await;
    let mut stream = raw_connection(&server).await;

    stream
        .write_all(&(MAX_FRAME_LEN + 1).to_be_bytes())
        .await
        .unwrap();
    let (id, response) = next_response(&mut stream).await.unwrap();
    assert_eq!(id, 0);
    assert!(matches!(
        response,
        Response::Error {
            code: ErrorCode::BadRequest,
            ..
        }
    ));
    assert!(is_closed(&mut stream).await);

    drop(stream);
    server.shut_down().await;
}

#[tokio::test]
async fn clients_that_do_not_speak_strata_are_disconnected() {
    let server = TestServer::start(Config::default()).await;

    let mut stream = TcpStream::connect(server.addr).await.unwrap();
    stream.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
    assert!(is_closed(&mut stream).await);

    // A future version is told which version the server speaks.
    let mut stream = TcpStream::connect(server.addr).await.unwrap();
    stream.write_all(&handshake(VERSION + 1)).await.unwrap();
    let mut reply = [0; HANDSHAKE_LEN];
    stream.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply, handshake(VERSION));
    assert!(is_closed(&mut stream).await);

    drop(stream);
    server.shut_down().await;
}

#[tokio::test]
async fn pipelined_requests_are_answered_in_order() {
    let server = TestServer::start(Config::default()).await;
    let mut stream = raw_connection(&server).await;

    let mut batch = Vec::new();
    for i in 0..100u64 {
        let request = Request::Put {
            key: format!("key{i}").into_bytes(),
            value: i.to_be_bytes().to_vec(),
        };
        encode_request(i, &request, &mut batch).unwrap();
    }
    for i in 0..100u64 {
        let request = Request::Get {
            key: format!("key{i}").into_bytes(),
        };
        encode_request(100 + i, &request, &mut batch).unwrap();
    }
    stream.write_all(&batch).await.unwrap();

    for i in 0..100u64 {
        assert_eq!(next_response(&mut stream).await, Some((i, Response::Ok)));
    }
    for i in 0..100u64 {
        let expected = Response::Value(i.to_be_bytes().to_vec());
        assert_eq!(next_response(&mut stream).await, Some((100 + i, expected)));
    }

    drop(stream);
    server.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_clients_see_each_others_writes() {
    let server = TestServer::start(Config::default()).await;
    let mut writers = Vec::new();
    for client_id in 0..8 {
        let mut client = server.client().await;
        writers.push(tokio::spawn(async move {
            for i in 0..50 {
                let key = format!("c{client_id}-{i}");
                client.put(key.as_bytes(), key.as_bytes()).await.unwrap();
            }
        }));
    }
    for writer in writers {
        writer.await.unwrap();
    }

    let mut reader = server.client().await;
    for client_id in 0..8 {
        for i in 0..50 {
            let key = format!("c{client_id}-{i}");
            assert_eq!(
                reader.get(key.as_bytes()).await.unwrap(),
                Some(key.into_bytes())
            );
        }
    }
    drop(reader);
    server.shut_down().await;
}

#[tokio::test]
async fn idle_connections_are_closed() {
    let config = Config::default().idle_timeout(Duration::from_millis(100));
    let server = TestServer::start(config).await;
    let mut client = server.client().await;
    client.ping().await.unwrap();

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(client.ping().await.is_err());

    // A client that never finishes its handshake is closed too.
    let mut silent = TcpStream::connect(server.addr).await.unwrap();
    assert!(is_closed(&mut silent).await);

    server.shut_down().await;
}

#[tokio::test]
async fn clients_past_the_connection_limit_wait_for_a_free_slot() {
    let server = TestServer::start(Config::default().max_connections(1)).await;
    let mut first = server.client().await;
    first.ping().await.unwrap();

    let addr = server.addr;
    let mut second = tokio::spawn(async move { Client::connect(addr).await });
    // The TCP connection is made, but the server does not answer the handshake yet.
    assert!(
        timeout(Duration::from_millis(300), &mut second)
            .await
            .is_err()
    );

    drop(first);
    let mut second = timeout(PATIENCE, second)
        .await
        .expect("the freed slot was not reused")
        .unwrap()
        .unwrap();
    second.ping().await.unwrap();

    drop(second);
    server.shut_down().await;
}

#[tokio::test]
async fn shutdown_closes_idle_connections() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;
    client.put(b"k", b"v").await.unwrap();

    // Shutting down does not wait for the idle client to leave.
    let dir = server.shut_down().await;
    assert!(client.ping().await.is_err());

    let db = Db::open(dir.path(), &options()).unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));
}

#[tokio::test]
async fn scans_return_pages_in_key_order() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;
    for i in 0..25u32 {
        client
            .put(format!("k{i:02}").as_bytes(), &i.to_be_bytes())
            .await
            .unwrap();
    }
    client.delete(b"k05").await.unwrap();
    client.put(b"other", b"x").await.unwrap();

    // Pages of 10 from k00 up to, but excluding, "l".
    let mut start = b"k".to_vec();
    let mut keys = Vec::new();
    let mut pages = 0;
    loop {
        let (pairs, next) = client.scan(&start, Some(b"l"), 10).await.unwrap();
        pages += 1;
        assert!(pairs.len() <= 10);
        keys.extend(pairs.into_iter().map(|(key, _)| key));
        match next {
            Some(next) => start = next,
            None => break,
        }
    }
    let expected: Vec<_> = (0..25u32)
        .filter(|&i| i != 5)
        .map(|i| format!("k{i:02}").into_bytes())
        .collect();
    assert_eq!(keys, expected);
    assert_eq!(pages, 3);

    // No bounds: everything; a limit of zero is refused.
    let (pairs, next) = client.scan(b"", None, 1000).await.unwrap();
    assert_eq!(pairs.len(), 25);
    assert_eq!(next, None);
    let err = client.scan(b"", None, 0).await.unwrap_err();
    assert!(matches!(
        err,
        ClientError::Server {
            code: ErrorCode::InvalidArgument,
            ..
        }
    ));
    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn large_values_split_scan_pages_by_size() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;
    let value = vec![7; 3 * 1024 * 1024];
    for key in [b"a", b"b", b"c"] {
        client.put(key, &value).await.unwrap();
    }
    let (pairs, next) = client.scan(b"", None, 100).await.unwrap();
    assert_eq!(pairs.len(), 1, "a page holds about 4 MiB");
    assert_eq!(next, Some(b"b".to_vec()));
    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn status_reports_the_server_state() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;
    client.put(b"k", b"v").await.unwrap();
    let status: std::collections::BTreeMap<_, _> =
        client.status().await.unwrap().into_iter().collect();
    assert_eq!(status["mode"], "standalone");
    assert_eq!(status["connections"], "1");
    assert!(status["requests"].parse::<u64>().unwrap() >= 1);
    assert!(status.contains_key("cache_capacity"));
    let err = client.add_member(2, "127.0.0.1:1").await.unwrap_err();
    assert!(matches!(
        err,
        ClientError::Server {
            code: ErrorCode::InvalidArgument,
            ..
        }
    ));
    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn clients_need_the_token_and_one_wrong_guess_closes_the_connection() {
    let server = TestServer::start(Config::default().auth_token(b"s3cret")).await;
    let mut client = server.client().await;
    client.ping().await.unwrap();
    let err = client.get(b"k").await.unwrap_err();
    assert!(matches!(
        err,
        ClientError::Server {
            code: ErrorCode::Unauthenticated,
            ..
        }
    ));

    let err = client.auth(b"guess").await.unwrap_err();
    assert!(matches!(
        err,
        ClientError::Server {
            code: ErrorCode::Unauthenticated,
            ..
        }
    ));
    assert!(client.ping().await.is_err(), "the connection is closed");

    let options = strata_protocol::ConnectOptions::new().token("s3cret");
    let mut client = strata_protocol::Client::connect_with(&server.addr.to_string(), &options)
        .await
        .unwrap();
    client.put(b"k", b"v").await.unwrap();
    assert_eq!(client.get(b"k").await.unwrap(), Some(b"v".to_vec()));
    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn checkpoints_copy_the_database_into_the_backup_directory() {
    let backups = tempfile::tempdir().unwrap();
    let server = TestServer::start(Config::default().backup_dir(backups.path())).await;
    let mut client = server.client().await;
    for i in 0..100u32 {
        client.put(&i.to_be_bytes(), b"value").await.unwrap();
    }
    client.checkpoint("nightly-1").await.unwrap();
    client.put(b"later", b"x").await.unwrap();

    for name in ["nightly-1", "../escape", ".hidden", "a/b", ""] {
        if name == "nightly-1" {
            // Taken already.
            let err = client.checkpoint(name).await.unwrap_err();
            assert!(matches!(
                err,
                ClientError::Server {
                    code: ErrorCode::InvalidArgument,
                    ..
                }
            ));
            continue;
        }
        let err = client.checkpoint(name).await.unwrap_err();
        assert!(
            matches!(
                err,
                ClientError::Server {
                    code: ErrorCode::InvalidArgument,
                    ..
                }
            ),
            "{name:?}: {err:?}"
        );
    }
    drop(client);
    server.shut_down().await;

    let copy = Db::open(backups.path().join("nightly-1"), &options()).unwrap();
    assert_eq!(
        copy.get(&42u32.to_be_bytes()).unwrap(),
        Some(b"value".to_vec())
    );
    assert_eq!(copy.get(b"later").unwrap(), None);
}

#[tokio::test]
async fn checkpoints_are_refused_without_a_backup_directory() {
    let server = TestServer::start(Config::default()).await;
    let mut client = server.client().await;
    let err = client.checkpoint("x").await.unwrap_err();
    assert!(matches!(
        err,
        ClientError::Server {
            code: ErrorCode::InvalidArgument,
            ..
        }
    ));
    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn version_2_clients_are_answered_in_their_version() {
    let server = TestServer::start(Config::default()).await;
    let mut stream = TcpStream::connect(server.addr).await.unwrap();
    stream.write_all(&handshake(2)).await.unwrap();
    let mut reply = [0; HANDSHAKE_LEN];
    stream.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply, handshake(2));
    let mut out = Vec::new();
    encode_request(1, &Request::Ping, &mut out).unwrap();
    stream.write_all(&out).await.unwrap();
    assert_eq!(next_response(&mut stream).await, Some((1, Response::Ok)));
    drop(stream);
    server.shut_down().await;
}

/// A certificate authority and a certificate it signed for 127.0.0.1, as PEM files.
fn certificates(
    dir: &std::path::Path,
) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca_params, KeyPair::generate().unwrap()).unwrap();
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["127.0.0.1".to_owned(), "localhost".to_owned()])
        .unwrap()
        .signed_by(&key, &ca)
        .unwrap();
    let paths = (
        dir.join("ca.pem"),
        dir.join("cert.pem"),
        dir.join("key.pem"),
    );
    std::fs::write(&paths.0, ca.pem()).unwrap();
    std::fs::write(&paths.1, cert.pem()).unwrap();
    std::fs::write(&paths.2, key.serialize_pem()).unwrap();
    paths
}

#[tokio::test]
async fn tls_clients_are_served_and_plain_ones_refused() {
    let certs = tempfile::tempdir().unwrap();
    let (ca, cert, key) = certificates(certs.path());
    let tls = strata_protocol::tls::server_config(&cert, &key).unwrap();
    let server = TestServer::start(Config::default().tls(tls)).await;

    let options = strata_protocol::ConnectOptions::new()
        .tls(strata_protocol::tls::client_config(&ca).unwrap());
    let mut client = strata_protocol::Client::connect_with(&server.addr.to_string(), &options)
        .await
        .unwrap();
    client.put(b"k", b"v").await.unwrap();
    assert_eq!(client.get(b"k").await.unwrap(), Some(b"v".to_vec()));

    let plain = timeout(PATIENCE, Client::connect(server.addr))
        .await
        .unwrap();
    assert!(
        matches!(plain, Err(ClientError::TlsRequired)),
        "a plain client is told the server expects TLS: {plain:?}"
    );
    drop(client);
    server.shut_down().await;
}

#[tokio::test]
async fn metrics_are_served_over_http() {
    let metrics = strata_server::Metrics::new();
    let server = TestServer::start(Config::default().metrics(Arc::clone(&metrics))).await;
    let mut client = server.client().await;
    client.put(b"k", b"v").await.unwrap();
    client.get(b"k").await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(strata_server::serve_metrics(
        listener,
        metrics,
        Arc::clone(&server.db),
        None,
        async {
            stopped.await.ok();
        },
    ));
    let get = |path: &'static str| async move {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nhost: x\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        timeout(PATIENCE, stream.read_to_string(&mut answer))
            .await
            .unwrap()
            .unwrap();
        answer
    };
    let body = get("/metrics").await;
    assert!(body.starts_with("HTTP/1.1 200 OK"), "{body}");
    assert!(
        body.contains("strata_requests_total{op=\"put\"} 1\n"),
        "{body}"
    );
    assert!(
        body.contains("strata_requests_total{op=\"get\"} 1\n"),
        "{body}"
    );
    assert!(body.contains("strata_connections_open 1\n"), "{body}");
    assert!(
        body.contains("# TYPE strata_block_cache_hits_total counter"),
        "{body}"
    );
    assert!(get("/health").await.ends_with("\r\n\r\nok\n"));
    assert!(get("/nope").await.starts_with("HTTP/1.1 404"));

    stop.send(()).unwrap();
    timeout(PATIENCE, task).await.unwrap().unwrap();
    drop(client);
    server.shut_down().await;
}
