use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use d_lmdb::DLmdb;
use tempfile::TempDir;

use super::http;
use super::probe_status_endpoint;
use super::read_http_listen_address;

fn free_address() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

/// Writes the config of one node. `peers` is added to the cluster section.
fn write_config(
    dir: &TempDir,
    http: SocketAddr,
    peers: &str,
) -> PathBuf {
    let path = dir.path().join("config.toml");
    let data = dir.path().join("data");
    let text = format!(
        "[cluster]\nnode_id = 1\nlisten_address = \"{}\"\n{peers}\n\n[d-lmdb]\ndata_dir = {data:?}\nmax_value_bytes = 2000\n\n[http]\nlisten_address = \"{http}\"\n\n[raft]\ngeneral_raft_timeout_duration_in_ms = 1000\n",
        free_address()
    );
    std::fs::write(&path, text).unwrap();
    path
}

/// Starts the server and waits until it answers.
async fn start(
    config: &PathBuf,
    ready: bool,
) -> SocketAddr {
    let addr = read_http_listen_address(config).unwrap();
    let db = DLmdb::open_from_file(config).await.unwrap();
    if ready {
        db.wait_ready(Duration::from_secs(10)).await.unwrap();
    }
    tokio::spawn(http::serve(Arc::new(db), addr));
    let started = Instant::now();
    while !tokio::task::spawn_blocking(move || probe_status_endpoint(addr)).await.unwrap() {
        assert!(started.elapsed() < Duration::from_secs(10), "no answer");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    addr
}

/// Returns the status code and the body.
async fn request(
    addr: SocketAddr,
    method: &'static str,
    path: &'static str,
    body: String,
) -> (u16, String) {
    tokio::task::spawn_blocking(move || {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        (status, body.to_owned())
    })
    .await
    .unwrap()
}

/// The load balancer sends writes to the node whose `/primary` returns 200.
#[tokio::test(flavor = "multi_thread")]
async fn test_serve_on_the_leader_answers_health_checks_and_stores_values() {
    let dir = TempDir::new().unwrap();
    let addr = start(&write_config(&dir, free_address(), ""), true).await;
    let get = |path| request(addr, "GET", path, String::new());

    assert_eq!(get("/primary").await.0, 200);
    assert_eq!(get("/replica").await.0, 503);
    let (status, body) = get("/status").await;
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(status, 200);
    assert_eq!(body["leader"]["leader_id"], 1);
    assert_eq!(body["members"], serde_json::json!([1]));

    // A value of exactly the maximum size must not be stopped by the HTTP body limit.
    let value = "v".repeat(2000);
    assert_eq!(request(addr, "PUT", "/kv/a", value.clone()).await.0, 204);
    assert_eq!(get("/kv/a").await, (200, value));
    let too_long = "v".repeat(2001);
    assert_eq!(request(addr, "PUT", "/kv/a", too_long).await.0, 400);
}

/// The other two nodes do not run, so this node cannot become the leader.
#[tokio::test(flavor = "multi_thread")]
async fn test_serve_without_a_leader_is_not_primary() {
    let dir = TempDir::new().unwrap();
    let config = write_config(&dir, free_address(), "");
    let text = std::fs::read_to_string(&config).unwrap();
    let own = text.split("listen_address = \"").nth(1).unwrap().split('"').next().unwrap();
    let peer = |id, address: String| {
        format!("{{ id = {id}, address = \"{address}\", role = 1, status = 3 }}")
    };
    let peers = [
        peer(1, own.to_owned()),
        peer(2, free_address().to_string()),
        peer(3, free_address().to_string()),
    ];
    let cluster = format!("initial_cluster = [{}]\n\n[d-lmdb]", peers.join(", "));
    std::fs::write(&config, text.replace("[d-lmdb]", &cluster)).unwrap();

    let addr = start(&config, false).await;
    assert_eq!(request(addr, "GET", "/primary", String::new()).await.0, 503);
    assert_eq!(request(addr, "GET", "/replica", String::new()).await.0, 200);
    let (_, body) = request(addr, "GET", "/status", String::new()).await;
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["leader"], serde_json::Value::Null);
}

/// Docker restarts the container when this check fails.
#[test]
fn test_probe_status_endpoint_bad_answers_are_unhealthy() {
    assert!(!probe_status_endpoint(free_address()), "nothing listens");
    for (answer, healthy) in [
        (&b"HTTP/1.1 200 OK\r\n\r\n"[..], true),
        (b"HTTP/1.1 500 Internal Server Error\r\n\r\n", false),
        (b"\xff\xfe", false),
        (b"", false),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).unwrap();
            stream.write_all(answer).unwrap();
        });
        assert_eq!(probe_status_endpoint(addr), healthy, "{answer:?}");
        server.join().unwrap();
    }
}

#[test]
fn test_read_http_listen_address_bad_config_returns_error() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("config.toml");
    assert!(read_http_listen_address(&path).is_err(), "no file");
    for bad in ["", "[http]\n", "[http]\nlisten_address = \"localhost\"\n"] {
        std::fs::write(&path, bad).unwrap();
        assert!(read_http_listen_address(&path).is_err(), "{bad:?}");
    }
}
