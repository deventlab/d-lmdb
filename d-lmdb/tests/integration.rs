use std::time::Duration;

use d_lmdb::BatchOp;
use d_lmdb::DLmdb;

/// Opens a single node that listens on a free port, so tests can run side by side
/// and next to anything else on this machine.
async fn open_single_node(dir: &std::path::Path) -> d_lmdb::Result<DLmdb> {
    open_single_node_with(dir, "").await
}

async fn open_single_node_with(
    dir: &std::path::Path,
    lmdb_options: &str,
) -> d_lmdb::Result<DLmdb> {
    let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
    let config_path = dir.join("d-lmdb.toml");
    std::fs::write(
        &config_path,
        format!(
            "[cluster]\nnode_id = 1\nlisten_address = \"127.0.0.1:{port}\"\n\n[lmdb]\ndata_dir = {:?}\n{lmdb_options}\n\n[raft]\ngeneral_raft_timeout_duration_in_ms = 1000\n",
            dir.join("data")
        ),
    )?;
    let db = DLmdb::open_from_file(&config_path).await?;
    db.wait_ready(Duration::from_secs(10)).await?;
    Ok(db)
}

#[tokio::test]
async fn put_and_get_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    db.put(b"hello", b"world").await.unwrap();

    let val = db.get(b"hello").unwrap();
    assert_eq!(val.as_deref(), Some(b"world".as_ref()));

    db.close().await.unwrap();
}

#[tokio::test]
async fn delete_removes_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    db.put(b"key", b"value").await.unwrap();
    db.delete(b"key").await.unwrap();

    let val = db.get(b"key").unwrap();
    assert_eq!(val, None);

    db.close().await.unwrap();
}

#[tokio::test]
async fn compare_and_swap_succeeds_on_match() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    db.put(b"k", b"v1").await.unwrap();

    let swapped = db.compare_and_swap(b"k", Some(b"v1"), b"v2").await.unwrap();
    assert!(swapped);

    let val = db.get(b"k").unwrap();
    assert_eq!(val.as_deref(), Some(b"v2".as_ref()));

    db.close().await.unwrap();
}

#[tokio::test]
async fn compare_and_swap_fails_on_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    db.put(b"k", b"v1").await.unwrap();

    let swapped = db.compare_and_swap(b"k", Some(b"wrong"), b"v2").await.unwrap();
    assert!(!swapped);

    let val = db.get(b"k").unwrap();
    assert_eq!(val.as_deref(), Some(b"v1".as_ref())); // unchanged

    db.close().await.unwrap();
}

#[tokio::test]
async fn rejects_oversized_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    let big_key = vec![b'k'; 512];
    let result = db.put(&big_key, b"v").await;
    assert!(matches!(result, Err(d_lmdb::Error::KeyTooLarge(_))));

    db.close().await.unwrap();
}

#[tokio::test]
async fn rejects_oversized_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    let big_value = vec![0u8; 1024 * 1024 + 1];
    let result = db.put(b"k", &big_value).await;
    assert!(matches!(result, Err(d_lmdb::Error::ValueTooLarge(_))));

    db.close().await.unwrap();
}

/// A rejected write must not enter the Raft log: there it would stop every node.
#[tokio::test]
async fn invalid_writes_are_rejected_and_the_node_keeps_working() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();
    let long = [b'k'; 512];
    let big = vec![0u8; 1024 * 1024 + 1];
    let none = None::<&[u8]>;
    let insert = |key: &[u8], value: &[u8]| BatchOp::Insert {
        key: key.to_vec().into(),
        value: value.to_vec().into(),
    };
    let batch = |op: BatchOp| db.batch(vec![insert(b"in-batch", b"v"), op]);
    let delete = |key: &[u8]| BatchOp::Delete {
        key: key.to_vec().into(),
    };

    let results = [
        ("put", db.put(b"", b"v").await, "empty"),
        ("put", db.put(long, b"v").await, "key"),
        ("put", db.put(b"k", &big).await, "value"),
        (
            "put_with_ttl",
            db.put_with_ttl(b"", b"v", 60).await,
            "empty",
        ),
        ("put_with_ttl", db.put_with_ttl(long, b"v", 60).await, "key"),
        (
            "put_with_ttl",
            db.put_with_ttl(b"k", &big, 60).await,
            "value",
        ),
        (
            "put_if_absent",
            db.put_if_absent(b"", b"v").await.map(drop),
            "empty",
        ),
        (
            "put_if_absent",
            db.put_if_absent(long, b"v").await.map(drop),
            "key",
        ),
        (
            "put_if_absent",
            db.put_if_absent(b"k", &big).await.map(drop),
            "value",
        ),
        (
            "cas",
            db.compare_and_swap(b"", none, b"v").await.map(drop),
            "empty",
        ),
        (
            "cas",
            db.compare_and_swap(long, none, b"v").await.map(drop),
            "key",
        ),
        (
            "cas",
            db.compare_and_swap(b"k", none, &big).await.map(drop),
            "value",
        ),
        ("delete", db.delete(b"").await, "empty"),
        ("delete", db.delete(long).await, "key"),
        ("batch insert", batch(insert(b"", b"v")).await, "empty"),
        ("batch insert", batch(insert(&long, b"v")).await, "key"),
        ("batch insert", batch(insert(b"k", &big)).await, "value"),
        ("batch delete", batch(delete(b"")).await, "empty"),
        ("batch delete", batch(delete(&long)).await, "key"),
    ];
    for (method, result, expected) in results {
        let ok = match expected {
            "empty" => matches!(result, Err(d_lmdb::Error::EmptyKey)),
            "key" => matches!(result, Err(d_lmdb::Error::KeyTooLarge(512))),
            _ => matches!(result, Err(d_lmdb::Error::ValueTooLarge(_))),
        };
        assert!(ok, "{method}, {expected}: {result:?}");
    }

    assert_eq!(db.get(b"in-batch").unwrap(), None);
    assert!(db.get(b"k").unwrap().is_none());
    db.put([b'k'; 511], b"v").await.unwrap();
    db.close().await.unwrap();
}

/// Lowering `max_key_bytes` must not make older, longer keys impossible to delete.
#[tokio::test]
async fn delete_works_for_keys_over_a_lowered_limit() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();
    db.put(b"long-key", b"v").await.unwrap();
    db.put(b"long-key-2", b"v").await.unwrap();
    db.close().await.unwrap();

    let db = open_single_node_with(dir.path(), "max_key_bytes = 4").await.unwrap();
    assert!(db.put(b"long-key", b"v").await.is_err());
    db.delete(b"long-key").await.unwrap();
    db.batch(vec![BatchOp::Delete {
        key: b"long-key-2".to_vec().into(),
    }])
    .await
    .unwrap();
    assert_eq!(db.get(b"long-key").unwrap(), None);
    assert_eq!(db.get(b"long-key-2").unwrap(), None);
    db.close().await.unwrap();
}

// ── TTL semantics (owned entirely by db.rs — LmdbStateMachine never sees TTL) ──

#[tokio::test]
async fn put_with_ttl_returns_value_before_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    db.put_with_ttl(b"session:1", b"user_data", 3600).await.unwrap();

    let val = db.get(b"session:1").unwrap();
    assert_eq!(val.as_deref(), Some(b"user_data".as_ref()));

    db.close().await.unwrap();
}

#[tokio::test]
async fn put_with_ttl_expires_and_is_physically_removed() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    // ttl_secs = 0 -> expires_at is computed as "now" at write time, already
    // expired by the time get() runs a moment later. No sleep needed.
    db.put_with_ttl(b"session:1", b"user_data", 0).await.unwrap();

    let val = db.get(b"session:1").unwrap();
    assert_eq!(val, None);

    // get() must have triggered delete_local — confirm the key is physically
    // gone (len() == 0), not just logically expired but still sitting in LMDB.
    assert!(!db.exists(b"session:1").unwrap());
    assert_eq!(db.len(), 0);

    db.close().await.unwrap();
}

#[tokio::test]
async fn scan_all_excludes_expired_ttl_keys() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    db.put(b"alive", b"ok").await.unwrap();
    db.put_with_ttl(b"dead", b"nope", 0).await.unwrap();

    let scan = db.scan_all(None).unwrap();
    let keys: Vec<&[u8]> = scan.entries.iter().map(|(k, _)| k.as_ref()).collect();
    assert!(keys.contains(&b"alive".as_ref()), "active key must appear");
    assert!(
        !keys.contains(&b"dead".as_ref()),
        "expired key must be excluded"
    );

    db.close().await.unwrap();
}
