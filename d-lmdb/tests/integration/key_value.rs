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
    options: &str,
) -> d_lmdb::Result<DLmdb> {
    let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
    let config_path = dir.join("d-lmdb.toml");
    std::fs::write(
        &config_path,
        format!(
            "[cluster]\nnode_id = 1\nlisten_address = \"127.0.0.1:{port}\"\n\n[d-lmdb]\ndata_dir = {:?}\n{options}\n\n[raft]\ngeneral_raft_timeout_duration_in_ms = 1000\n",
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

    let swapped = db.compare_and_swap(b"k", Some(b"v1"), Some(b"v2")).await.unwrap();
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

    let swapped = db.compare_and_swap(b"k", Some(b"wrong"), Some(b"v2")).await.unwrap();
    assert!(!swapped);

    let val = db.get(b"k").unwrap();
    assert_eq!(val.as_deref(), Some(b"v1".as_ref())); // unchanged

    db.close().await.unwrap();
}

/// Somebody else wrote a new value between our read and our delete.
#[tokio::test]
async fn test_compare_and_swap_to_none_keeps_a_newer_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();
    db.put(b"lock", b"node-1").await.unwrap();
    let read = db.get(b"lock").unwrap();
    db.put(b"lock", b"node-2").await.unwrap();

    assert!(!db.compare_and_swap(b"lock", read.as_deref(), None).await.unwrap());

    assert_eq!(db.get(b"lock").unwrap().unwrap(), "node-2");
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_compare_and_swap_to_none_deletes_the_key_also_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();
    db.put(b"lock", b"node-1").await.unwrap();

    assert!(db.compare_and_swap(b"lock", Some(b"node-1"), None).await.unwrap());

    assert_eq!(db.get(b"lock").unwrap(), None);
    assert_eq!(db.get_linearizable(b"lock").await.unwrap(), None);
    assert_eq!(db.len(), 0);
    db.close().await.unwrap();

    let db = open_single_node(dir.path()).await.unwrap();
    assert_eq!(db.get(b"lock").unwrap(), None);
    assert!(db.put_if_absent(b"lock", b"node-2").await.unwrap());
    db.close().await.unwrap();
}

/// An empty value is a value, not a missing key.
#[tokio::test]
async fn test_compare_and_swap_none_and_empty_value_are_different() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();

    assert!(db.compare_and_swap(b"k", None, Some(b"")).await.unwrap());
    assert_eq!(db.get(b"k").unwrap().unwrap(), "");
    assert!(!db.compare_and_swap(b"k", None, None).await.unwrap());
    assert!(db.compare_and_swap(b"k", Some(b""), None).await.unwrap());

    assert!(!db.compare_and_swap(b"k", Some(b""), None).await.unwrap());
    assert!(db.compare_and_swap(b"k", None, None).await.unwrap());
    assert_eq!(db.len(), 0);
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
            db.compare_and_swap(b"", None, Some(b"v")).await.map(drop),
            "empty",
        ),
        (
            "cas",
            db.compare_and_swap(long, None, Some(b"v")).await.map(drop),
            "key",
        ),
        (
            "cas",
            db.compare_and_swap(b"k", None, Some(&big)).await.map(drop),
            "value",
        ),
        (
            "cas delete",
            db.compare_and_swap(b"", None, None).await.map(drop),
            "empty",
        ),
        (
            "cas delete",
            db.compare_and_swap(long, None, None).await.map(drop),
            "key",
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
    db.put(b"long-key-3", b"v").await.unwrap();
    db.close().await.unwrap();

    let db = open_single_node_with(dir.path(), "max_key_bytes = 4").await.unwrap();
    assert!(db.put(b"long-key", b"v").await.is_err());
    db.delete(b"long-key").await.unwrap();
    db.batch(vec![BatchOp::Delete {
        key: b"long-key-2".to_vec().into(),
    }])
    .await
    .unwrap();
    assert!(db.compare_and_swap(b"long-key-3", Some(b"v"), None).await.unwrap());
    assert_eq!(db.get(b"long-key").unwrap(), None);
    assert_eq!(db.get(b"long-key-2").unwrap(), None);
    assert_eq!(db.get(b"long-key-3").unwrap(), None);
    db.close().await.unwrap();
}

// ── TTL semantics ──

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

    // A read does not delete; the next write does. Confirm the key is physically
    // gone, not just logically expired but still sitting in LMDB.
    assert!(!db.exists(b"session:1").unwrap());
    db.put(b"other", b"v").await.unwrap();
    wait_for_len(&db, 1).await;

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

/// The check must run before Raft starts, so that nothing reads or changes the Raft log either.
#[tokio::test]
async fn test_open_data_of_a_newer_version_returns_error_and_changes_nothing() {
    let written = tempfile::tempdir().unwrap();
    let db = open_single_node(written.path()).await.unwrap();
    db.put("a", "1").await.unwrap();
    db.close().await.unwrap();

    // This process still has the files open, so work on a copy.
    let dir = tempfile::tempdir().unwrap();
    let files = ["data/lmdb/data.mdb", "data/raft/data.mdb"];
    for file in files {
        let copy = dir.path().join(file);
        std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
        std::fs::copy(written.path().join(file), copy).unwrap();
    }
    store_format(&dir.path().join("data/lmdb"), 99);
    let read = || files.map(|file| std::fs::read(dir.path().join(file)).unwrap());
    let before = read();

    let error = open_single_node(dir.path()).await.err().expect("newer data is refused");

    assert!(matches!(error, d_lmdb::Error::Storage(_)), "{error}");
    assert!(read() == before);
}

/// A newer version may also store the Raft log in a new way, so opening it could change it.
#[tokio::test]
async fn test_open_data_of_a_newer_version_does_not_open_the_raft_log() {
    let written = tempfile::tempdir().unwrap();
    let db = open_single_node(written.path()).await.unwrap();
    db.close().await.unwrap();

    // Without a Raft log here, opening it would create the directory.
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(data_dir.join("lmdb")).unwrap();
    std::fs::copy(
        written.path().join("data/lmdb/data.mdb"),
        data_dir.join("lmdb/data.mdb"),
    )
    .unwrap();
    store_format(&data_dir.join("lmdb"), 99);

    let from_path = DLmdb::open(&data_dir).await.err();
    assert!(matches!(from_path, Some(d_lmdb::Error::Storage(_))));
    assert!(!data_dir.join("raft").exists(), "opened by `open`");

    let from_file = open_single_node(dir.path()).await.err();
    assert!(matches!(from_file, Some(d_lmdb::Error::Storage(_))));
    assert!(
        !data_dir.join("raft").exists(),
        "opened by `open_from_file`"
    );
}

fn store_format(
    lmdb_dir: &std::path::Path,
    format: u64,
) {
    use heed::types::Bytes;
    use heed::types::Str;

    let env = unsafe { heed::EnvOpenOptions::new().max_dbs(3).open(lmdb_dir).unwrap() };
    let mut txn = env.write_txn().unwrap();
    let meta = env.open_database::<Str, Bytes>(&txn, Some("meta")).unwrap().unwrap();
    assert!(meta.get(&txn, "format").unwrap().is_some());
    meta.put(&mut txn, "format", &format.to_le_bytes()).unwrap();
    txn.commit().unwrap();
    env.prepare_for_closing().wait();
}

/// Every read must return the value as it was written, without the header that d-lmdb stores, and
/// must not return an expired key.
#[tokio::test]
async fn test_every_read_returns_the_written_values_and_no_expired_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node(dir.path()).await.unwrap();
    assert!(db.is_empty());
    for (key, value) in [
        ("order:1", "paid"),
        ("order:2", "sent"),
        ("order:4", "done"),
    ] {
        db.put(key, value).await.unwrap();
    }
    db.put_with_ttl("order:3", "late", 0).await.unwrap();
    assert!(!db.is_empty());

    let found: Vec<_> = db
        .get_multi(&["order:2", "order:3", "none", "order:1"])
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        found,
        [Some("sent".into()), None, None, Some("paid".into())]
    );

    assert_eq!(
        db.get_linearizable("order:1").await.unwrap().unwrap(),
        "paid"
    );
    assert_eq!(db.get_lease("order:1").await.unwrap().unwrap(), "paid");
    for key in ["order:3", "none"] {
        assert_eq!(db.get_linearizable(key).await.unwrap(), None, "{key}");
        assert_eq!(db.get_lease(key).await.unwrap(), None, "{key}");
    }

    let (first, second, last) = (
        ("order:1", "paid"),
        ("order:2", "sent"),
        ("order:4", "done"),
    );
    let check = |scan: d_lmdb::Result<d_engine::ScanResult>, expected: &[(&str, &str)]| {
        let found = scan.unwrap().entries;
        let expected: Vec<(bytes::Bytes, bytes::Bytes)> = expected
            .iter()
            .map(|(k, v)| (k.to_string().into(), v.to_string().into()))
            .collect();
        assert_eq!(found, expected);
    };
    // The end is not included.
    check(
        db.scan_range("order:1", "order:5", None),
        &[first, second, last],
    );
    check(db.scan_range("order:1", "order:4", None), &[first, second]);
    check(db.scan_range("order:1", "order:5", Some(1)), &[first]);
    check(
        db.scan_range_rev("order:1", "order:5", None),
        &[last, second, first],
    );
    check(db.scan_range_rev("order:1", "order:4", Some(1)), &[second]);
    // The next page starts after the last key of the page before.
    check(
        db.scan_prefix("order:", Some(b"order:1"), Some(1)),
        &[second],
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_single_node_reports_itself_as_leader_and_member() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_single_node_with(dir.path(), "max_value_bytes = 10").await.unwrap();
    assert!(db.is_leader());
    assert_eq!(db.leader().unwrap().leader_id, 1);
    assert_eq!(
        db.cluster_info().members.into_iter().collect::<Vec<u32>>(),
        [1]
    );
    assert_eq!(db.max_value_bytes(), 10);
    db.close().await.unwrap();
}

/// `open` has no config file, so its port is fixed. The test starts itself again with a free port
/// in the environment.
#[test]
fn test_open_without_config_file_keeps_data_after_reopen() {
    const PORT: &str = "RAFT__CLUSTER__LISTEN_ADDRESS";
    if std::env::var(PORT).is_err() {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "key_value::test_open_without_config_file_keeps_data_after_reopen",
            ])
            .env(PORT, format!("127.0.0.1:{port}"))
            // The default of 50 ms is too short for a slow disk.
            .env("RAFT__RAFT__GENERAL_RAFT_TIMEOUT_DURATION_IN_MS", "1000")
            .env_remove("CONFIG_PATH")
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(text.contains("1 passed"), "{output:?}");
        return;
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        for (found, next) in [(None, "1"), (Some("1".into()), "2")] {
            let db = DLmdb::open(dir.path()).await.unwrap();
            db.wait_ready(Duration::from_secs(20)).await.unwrap();
            assert_eq!(db.get_linearizable("k").await.unwrap(), found);
            db.put("k", next).await.unwrap();
            db.close().await.unwrap();
        }
    });
}
