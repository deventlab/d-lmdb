//! A key with a time to live: every node must agree on whether it has expired.
//!
//! A TTL of 0 has expired as soon as it is written, so most tests do not have to wait.

use std::time::Duration;

use bytes::Bytes;
use d_lmdb::DLmdb;
use tempfile::TempDir;
use tokio::time::sleep;
use tokio::time::timeout;

use crate::nodes::DEADLINE;
use crate::nodes::open_nodes;

async fn open_node() -> (TempDir, DLmdb) {
    let dir = tempfile::tempdir().unwrap();
    let node = open_nodes(dir.path(), 1, "").await.pop().unwrap();
    (dir, node)
}

/// Waits until all nodes have applied the same entries. No other write may run.
async fn wait_applied(nodes: &[DLmdb]) {
    let position = |node: &DLmdb| node.scan_prefix("no-such-key", None, None).unwrap().revision;
    let same = async {
        while nodes.iter().any(|node| position(node) != position(&nodes[0])) {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(DEADLINE, same).await.expect("all nodes apply the same entries");
}

fn leader(nodes: &[DLmdb]) -> &DLmdb {
    nodes.iter().find(|node| node.is_leader()).expect("a leader")
}

fn on_every_node(
    nodes: &[DLmdb],
    key: &str,
) -> Vec<Option<Bytes>> {
    nodes.iter().map(|node| node.get(key).unwrap()).collect()
}

/// One node was asked for the expired key, the others were not. The next write must still have the
/// same result on all of them.
#[tokio::test]
async fn test_put_if_absent_expired_key_read_on_one_node_all_nodes_store_the_value() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = open_nodes(dir.path(), 3, "").await;
    leader(&nodes).put_with_ttl("a", "1", 0).await.unwrap();
    wait_applied(&nodes).await;
    assert_eq!(leader(&nodes).get("a").unwrap(), None);

    assert!(leader(&nodes).put_if_absent("a", "2").await.unwrap());

    wait_applied(&nodes).await;
    assert_eq!(on_every_node(&nodes, "a"), vec![Some(Bytes::from("2")); 3]);
}

/// A read is not in the Raft log, so it must not change what one node stores.
#[tokio::test]
async fn test_get_expired_key_changes_nothing_on_this_node() {
    let (_dir, db) = open_node().await;
    db.put_with_ttl("a", "1", 0).await.unwrap();
    let before = db.len();

    assert_eq!(db.get("a").unwrap(), None);
    assert_eq!(db.get_linearizable("a").await.unwrap(), None);

    assert_eq!(db.len(), before);
    db.close().await.unwrap();
}

/// A reader sees no key, so a writer must not find one either.
#[tokio::test]
async fn test_put_if_absent_expired_key_never_read_succeeds() {
    let (_dir, db) = open_node().await;
    db.put_with_ttl("a", "1", 0).await.unwrap();

    assert!(db.put_if_absent("a", "2").await.unwrap());

    assert_eq!(db.get("a").unwrap(), Some(Bytes::from("2")));
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_put_if_absent_live_ttl_key_refused() {
    let (_dir, db) = open_node().await;
    db.put_with_ttl("a", "1", 60).await.unwrap();

    assert!(!db.put_if_absent("a", "2").await.unwrap());

    assert_eq!(db.get("a").unwrap(), Some(Bytes::from("1")));
    db.close().await.unwrap();
}

/// The caller compares values. It cannot know that the stored one also has an expiry time.
#[tokio::test]
async fn test_compare_and_swap_live_ttl_key_with_its_value_succeeds() {
    let (_dir, db) = open_node().await;
    db.put_with_ttl("a", "1", 60).await.unwrap();

    assert!(!db.compare_and_swap("a", Some(b"other"), Some(b"2")).await.unwrap());
    assert!(db.compare_and_swap("a", Some(b"1"), Some(b"2")).await.unwrap());

    assert_eq!(db.get("a").unwrap(), Some(Bytes::from("2")));
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_compare_and_swap_expired_key_with_its_old_value_refused() {
    let (_dir, db) = open_node().await;
    db.put_with_ttl("a", "1", 0).await.unwrap();

    assert!(!db.compare_and_swap("a", Some(b"1"), Some(b"2")).await.unwrap());

    assert_eq!(db.get("a").unwrap(), None);
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_compare_and_swap_to_none_live_ttl_key_with_its_value_deletes_it() {
    let (_dir, db) = open_node().await;
    db.put_with_ttl("a", "1", 60).await.unwrap();

    assert!(!db.compare_and_swap("a", Some(b"other"), None).await.unwrap());
    assert!(db.compare_and_swap("a", Some(b"1"), None).await.unwrap());

    assert_eq!(db.get("a").unwrap(), None);
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_compare_and_swap_to_none_expired_key_counts_as_absent() {
    let (_dir, db) = open_node().await;
    db.put_with_ttl("a", "1", 0).await.unwrap();
    db.put_with_ttl("b", "1", 0).await.unwrap();

    assert!(!db.compare_and_swap("a", Some(b"1"), None).await.unwrap());
    assert!(db.compare_and_swap("b", None, None).await.unwrap());
    db.close().await.unwrap();
}

/// A write removes expired keys from disk a moment after it returns.
async fn wait_for_len(
    db: &DLmdb,
    len: usize,
) {
    let started = std::time::Instant::now();
    while db.len() != len {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{} keys left",
            db.len()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Expired keys that nobody reads must not fill the disk.
#[tokio::test]
async fn test_expired_keys_never_read_removed_by_later_writes() {
    let (_dir, db) = open_node().await;
    for n in 0..20 {
        db.put_with_ttl(format!("expired/{n}"), "1", 0).await.unwrap();
    }

    db.put("b", "1").await.unwrap();

    wait_for_len(&db, 1).await;
    db.close().await.unwrap();
}

/// The new value has replaced the expired one, so removing the old one must not touch it.
#[tokio::test]
async fn test_put_over_expired_key_new_value_stays() {
    let (_dir, db) = open_node().await;
    db.put_with_ttl("plain", "1", 0).await.unwrap();
    db.put("plain", "2").await.unwrap();
    db.put_with_ttl("longer", "1", 0).await.unwrap();
    db.put_with_ttl("longer", "2", 60).await.unwrap();

    db.put("b", "1").await.unwrap();

    assert_eq!(db.get("plain").unwrap(), Some(Bytes::from("2")));
    assert_eq!(db.get("longer").unwrap(), Some(Bytes::from("2")));
    db.close().await.unwrap();
}

/// The key was alive when the write was made, and has expired when a node that was down applies the
/// same write. The time of the write counts, not the clock of that node.
#[tokio::test]
async fn test_put_if_absent_applied_late_on_one_node_same_result_as_on_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = open_nodes(dir.path(), 3, "").await;
    let late = nodes.iter().position(|node| !node.is_leader()).unwrap();
    nodes.remove(late).close().await.unwrap();
    leader(&nodes).put_with_ttl("a", "1", 3).await.unwrap();
    assert!(!leader(&nodes).put_if_absent("a", "2").await.unwrap());

    sleep(Duration::from_secs(4)).await;
    let config = dir.path().join(format!("node-{}.toml", late + 1));
    nodes.push(DLmdb::open_from_file(config).await.unwrap());
    wait_applied(&nodes).await;

    assert_eq!(on_every_node(&nodes, "a"), vec![None; 3]);
}
