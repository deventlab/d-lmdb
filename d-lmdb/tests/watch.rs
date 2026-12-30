//! What an application sees through `watch` and `watch_prefix`.

use std::net::TcpListener;
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use d_lmdb::BatchOp;
use d_lmdb::DLmdb;
use d_lmdb::WatchEvent;
use d_lmdb::WatchEventType;
use d_lmdb::WatchEventType::Canceled;
use d_lmdb::WatchEventType::Delete;
use d_lmdb::WatchEventType::Progress;
use d_lmdb::WatchEventType::Put;
use d_lmdb::Watcher;
use tempfile::TempDir;
use tokio::sync::Notify;
use tokio::time::timeout;

const DEADLINE: Duration = Duration::from_secs(20);

/// Opens `count` nodes of one cluster in this process, on free ports.
async fn open_nodes(
    dir: &Path,
    count: usize,
    watch_config: &str,
) -> Vec<DLmdb> {
    let listeners: Vec<TcpListener> =
        (0..count).map(|_| TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<String> =
        listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
    drop(listeners);
    let members: Vec<String> = addresses
        .iter()
        .enumerate()
        .map(|(i, address)| {
            let id = i + 1;
            format!("{{ id = {id}, address = \"{address}\", role = 1, status = 3 }}")
        })
        .collect();

    let mut nodes = Vec::new();
    for (i, address) in addresses.iter().enumerate() {
        let id = i + 1;
        let config = dir.join(format!("node-{id}.toml"));
        std::fs::write(
            &config,
            format!(
                "[cluster]\nnode_id = {id}\nlisten_address = \"{address}\"\n\
                 initial_cluster = [{}]\n\n[lmdb]\ndata_dir = {:?}\nmap_size_gb = 1\n\n\
                 [raft]\ngeneral_raft_timeout_duration_in_ms = 1000\n\n\
                 [raft.watch]\n{watch_config}\n",
                members.join(", "),
                dir.join(format!("data-{id}")),
            ),
        )
        .unwrap();
        nodes.push(DLmdb::open_from_file(&config).await.unwrap());
    }
    for node in &nodes {
        node.wait_ready(DEADLINE).await.unwrap();
    }
    nodes
}

async fn open_node(watch_config: &str) -> (TempDir, DLmdb) {
    let dir = tempfile::tempdir().unwrap();
    let node = open_nodes(dir.path(), 1, watch_config).await.pop().unwrap();
    (dir, node)
}

async fn recv(watcher: &mut Watcher) -> Option<WatchEvent> {
    timeout(DEADLINE, watcher.recv()).await.expect("an event in time").unwrap()
}

/// The next change as (type, key, value).
async fn next(watcher: &mut Watcher) -> (WatchEventType, String, String) {
    let text = |bytes: &Bytes| String::from_utf8(bytes.to_vec()).unwrap();
    loop {
        let event = recv(watcher).await.expect("the watch is open");
        if event.event_type != Progress {
            return (event.event_type, text(&event.key), text(&event.value));
        }
    }
}

fn change(
    event_type: WatchEventType,
    key: &str,
    value: &str,
) -> (WatchEventType, String, String) {
    (event_type, key.into(), value.into())
}

#[tokio::test]
async fn test_watch_put_and_delete_deliver_values_as_written() {
    let (_dir, db) = open_node("").await;
    let mut watcher = db.watch("k").unwrap();

    db.put("other", "x").await.unwrap();
    db.put("k", "plain").await.unwrap();
    db.put_with_ttl("k", "with-ttl", 60).await.unwrap();
    db.delete("k").await.unwrap();

    assert_eq!(next(&mut watcher).await, change(Put, "k", "plain"));
    assert_eq!(next(&mut watcher).await, change(Put, "k", "with-ttl"));
    assert_eq!(next(&mut watcher).await, change(Delete, "k", ""));
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_watch_prefix_batch_delivers_every_change_with_one_revision() {
    let (_dir, db) = open_node("").await;
    let mut watcher = db.watch_prefix("/tasks/").unwrap();
    let insert = |key: &'static str, value: &'static str| BatchOp::Insert {
        key: key.into(),
        value: value.into(),
    };

    db.batch(vec![
        insert("/tasks/1", "a"),
        insert("/runs/1", "not watched"),
        insert("/tasks/2", "b"),
        BatchOp::Delete {
            key: "/tasks/1".into(),
        },
    ])
    .await
    .unwrap();

    let mut events = Vec::new();
    for _ in 0..3 {
        events.push(recv(&mut watcher).await.unwrap());
    }
    let seen: Vec<_> = events.iter().map(|e| (&e.event_type, &e.key[..], &e.value[..])).collect();
    assert_eq!(
        seen,
        [
            (&Put, &b"/tasks/1"[..], &b"a"[..]),
            (&Put, b"/tasks/2", b"b"),
            (&Delete, b"/tasks/1", b""),
        ]
    );
    let revision = db.scan_all(None).unwrap().revision;
    assert!(events.iter().all(|e| e.revision == revision));
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_watch_swap_delivers_event_only_when_applied() {
    let (_dir, db) = open_node("").await;
    let mut watcher = db.watch("k").unwrap();

    assert!(db.put_if_absent("k", "1").await.unwrap());
    assert!(!db.put_if_absent("k", "refused").await.unwrap());
    assert!(!db.compare_and_swap("k", Some("wrong"), "refused").await.unwrap());
    assert!(db.compare_and_swap("k", Some("1"), "2").await.unwrap());

    assert_eq!(next(&mut watcher).await, change(Put, "k", "1"));
    assert_eq!(next(&mut watcher).await, change(Put, "k", "2"));
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_watch_expired_key_delivers_no_event() {
    let (_dir, db) = open_node("").await;
    let mut watcher = db.watch_prefix("/lease/").unwrap();

    db.put_with_ttl("/lease/1", "owner", 1).await.unwrap();
    timeout(DEADLINE, async {
        // This read also removes the expired key.
        while db.get("/lease/1").unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    db.put("/lease/2", "marker").await.unwrap();

    assert_eq!(next(&mut watcher).await, change(Put, "/lease/1", "owner"));
    assert_eq!(next(&mut watcher).await, change(Put, "/lease/2", "marker"));
    db.close().await.unwrap();
}

/// After `Canceled`, a new watch and a scan give the application everything again.
#[tokio::test]
async fn test_watch_full_buffer_delivers_canceled_and_ends() {
    let (_dir, db) = open_node("watcher_buffer_size = 4").await;
    let mut slow = db.watch_prefix("/k/").unwrap();
    let mut last = db.watch("last").unwrap();

    for i in 0..10 {
        db.put(format!("/k/{i}"), "v").await.unwrap();
    }
    db.put("last", "v").await.unwrap();
    // Events are delivered in order, so all earlier ones have been handled by now.
    assert_eq!(next(&mut last).await, change(Put, "last", "v"));

    for i in 0..4 {
        assert_eq!(next(&mut slow).await, change(Put, &format!("/k/{i}"), "v"));
    }
    assert_eq!(next(&mut slow).await.0, Canceled);
    assert!(recv(&mut slow).await.is_none());

    let mut again = db.watch_prefix("/k/").unwrap();
    assert_eq!(db.scan_prefix("/k/", None, None).unwrap().entries.len(), 10);
    db.put("/k/new", "v").await.unwrap();
    assert_eq!(next(&mut again).await, change(Put, "/k/new", "v"));
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_watch_prefix_without_slashes_returns_error() {
    let (_dir, db) = open_node("").await;
    for prefix in ["", "tasks/", "/tasks"] {
        let error = db.watch_prefix(prefix).unwrap_err().to_string();
        assert!(
            error.contains("must start with '/' and end with '/'"),
            "{error}"
        );
    }
    db.close().await.unwrap();
}

/// Waiting for an event or a timer: when the timer fires first, no event is lost.
#[tokio::test]
async fn test_watch_recv_interrupted_in_select_loses_no_event() {
    let (_dir, db) = open_node("").await;
    let mut watcher = db.watch_prefix("/k/").unwrap();
    let keys: Vec<String> = (0..50).map(|i| format!("/k/{i:02}")).collect();

    let interrupted = Notify::new();

    let write = async {
        for key in &keys {
            // Write only after the timer has interrupted a waiting `recv`.
            interrupted.notified().await;
            db.put(key, "v").await.unwrap();
        }
    };
    let read = async {
        let mut seen = Vec::new();
        while seen.len() < keys.len() {
            tokio::select! {
                (_, key, _) = next(&mut watcher) => seen.push(key),
                () = tokio::time::sleep(Duration::from_millis(1)) => interrupted.notify_one(),
            }
        }
        seen
    };
    let (_, seen) = timeout(DEADLINE, async { tokio::join!(write, read) })
        .await
        .expect("all events");

    assert_eq!(seen, keys);
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_watch_node_closed_ends() {
    let (_dir, db) = open_node("").await;
    let mut watcher = db.watch("k").unwrap();
    db.close().await.unwrap();
    assert!(recv(&mut watcher).await.is_none());
}

#[tokio::test]
async fn test_watch_on_follower_delivers_writes_of_the_leader() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = open_nodes(dir.path(), 3, "").await;
    let leader = timeout(DEADLINE, async {
        loop {
            if let Some(leader) = nodes.iter().find(|node| node.is_leader()) {
                return leader;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a leader");
    let mut watchers: Vec<Watcher> = nodes
        .iter()
        .filter(|node| !node.is_leader())
        .map(|node| node.watch_prefix("/tasks/").unwrap())
        .collect();
    assert_eq!(watchers.len(), 2);

    leader.put("/tasks/1", "open").await.unwrap();
    leader.delete("/tasks/1").await.unwrap();

    for watcher in &mut watchers {
        assert_eq!(next(watcher).await, change(Put, "/tasks/1", "open"));
        assert_eq!(next(watcher).await, change(Delete, "/tasks/1", ""));
    }
    for node in nodes {
        node.close().await.unwrap();
    }
}
