use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use d_engine::ApplyEntry;
use d_engine::BatchOp;
use d_engine::Command;
use d_engine::Error as EngineError;
use d_engine::StateMachine;
use d_engine::state_machine_test::StateMachineBuilder;
use d_engine::state_machine_test::StateMachineTestSuite;
use d_engine::state_machine_test::copy_storage_dir;
use heed::Env;
use heed::EnvOpenOptions;
use heed::RwTxn;
use heed::types::Bytes as LmdbBytes;
use heed::types::Str;
use tempfile::TempDir;

use crate::config::DLmdbConfig;
use crate::config::LMDB_MAX_KEY_BYTES;
use crate::state_machine::DB_META;
use crate::state_machine::FORMAT;
use crate::state_machine::LmdbStateMachine;
use crate::state_machine::META_FORMAT;
use crate::state_machine::kv_table::DB_KV;
use crate::state_machine::u64_from_bytes;
use crate::state_machine::value::Value;

struct LmdbStateMachineBuilder {
    temp_dir: TempDir,
    // How many times `build()` ran: every build gets its own directory.
    builds: std::sync::atomic::AtomicUsize,
    // `Weak`, so that a test can still drop it.
    opened: std::sync::Mutex<std::sync::Weak<LmdbStateMachine>>,
}

impl LmdbStateMachineBuilder {
    fn new() -> Self {
        Self {
            temp_dir: TempDir::new().expect("temp dir"),
            builds: std::sync::atomic::AtomicUsize::new(0),
            opened: Default::default(),
        }
    }

    /// The directory the last `build()` used.
    fn current_dir(&self) -> std::path::PathBuf {
        let n = self.builds.load(std::sync::atomic::Ordering::SeqCst);
        self.temp_dir.path().join(format!("lmdb_{n}"))
    }

    async fn open_current(&self) -> Result<Arc<dyn StateMachine>, EngineError> {
        let config = DLmdbConfig::new(self.temp_dir.path());
        let sm =
            Arc::new(LmdbStateMachine::new(self.current_dir().join("lmdb_sm"), &config).await?);
        *self.opened.lock().unwrap() = Arc::downgrade(&sm);
        Ok(sm)
    }
}

#[async_trait]
impl StateMachineBuilder for LmdbStateMachineBuilder {
    async fn build(&self) -> Result<Arc<dyn StateMachine>, EngineError> {
        self.builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.open_current().await
    }

    async fn reopen(&self) -> Result<Arc<dyn StateMachine>, EngineError> {
        self.open_current().await
    }

    async fn build_from_crash_image(&self) -> Result<Option<Arc<dyn StateMachine>>, EngineError> {
        // Under `temp_dir`, so the image is removed with the builder even if copying fails.
        let image = TempDir::new_in(self.temp_dir.path()).expect("temp dir").keep();
        {
            // No save may run during the copy, or the copy would mix two states.
            let opened = self.opened.lock().unwrap().upgrade();
            let _saving = opened.as_ref().map(|sm| sm.writer.saving.lock().unwrap());
            copy_storage_dir(&self.current_dir().join("lmdb_sm"), &image.join("lmdb_sm"))
                .map_err(|e| EngineError::Fatal(e.to_string()))?;
        }
        let config = DLmdbConfig::new(&image);
        let sm = LmdbStateMachine::new(image.join("lmdb_sm"), &config).await?;
        Ok(Some(Arc::new(sm)))
    }

    async fn cleanup(&self) -> Result<(), EngineError> {
        Ok(())
    }
}

#[tokio::test]
async fn test_lmdb_state_machine_suite() {
    let builder = LmdbStateMachineBuilder::new();
    StateMachineTestSuite::run_all_tests(builder)
        .await
        .expect("LmdbStateMachine must pass all tests");
}

// These tests bypass Raft and drive LmdbStateMachine directly via apply_chunk.
// Reads return the stored bytes; `DLmdb` decodes them (see db_test.rs). Writes look at
// the TTL only to remove expired keys and to compare values.

async fn make_sm() -> (LmdbStateMachine, TempDir) {
    let tmp = TempDir::new().expect("temp dir");
    let config = DLmdbConfig::new(tmp.path());
    let sm = LmdbStateMachine::new(tmp.path().join("lmdb"), &config)
        .await
        .expect("create state machine");
    (sm, tmp)
}

fn insert_entry(
    index: u64,
    key: &[u8],
    encoded_value: Vec<u8>,
) -> ApplyEntry {
    ApplyEntry {
        index,
        term: 1,
        command: Command::Insert {
            key: Bytes::copy_from_slice(key),
            value: Bytes::from(encoded_value),
        },
    }
}

fn cas_entry(
    index: u64,
    key: &[u8],
    expected: Option<&[u8]>,
    value: &[u8],
) -> ApplyEntry {
    ApplyEntry {
        index,
        term: 1,
        command: Command::CompareAndSwap {
            key: Bytes::copy_from_slice(key),
            expected: expected.map(Bytes::copy_from_slice),
            value: Bytes::copy_from_slice(value),
        },
    }
}

fn batch_entry(
    index: u64,
    ops: Vec<d_engine::BatchOp>,
) -> ApplyEntry {
    ApplyEntry {
        index,
        term: 1,
        command: Command::Batch { ops },
    }
}

// ── Write-path transparency (M1/M2) ──────────────────────────────────────────
//
// LmdbStateMachine must store a `value` without a write time unchanged, for ANY write
// command — Insert, CompareAndSwap, or Batch. This is what lets the generic
// StateMachineTestSuite (which writes raw, unwrapped bytes directly) round-trip
// correctly. These payloads are deliberately NOT tagged and some start
// with bytes (0x00 / 0x01) that the old tag-parsing design would have
// misinterpreted as a TTL/raw marker and silently stripped or rejected.

#[tokio::test]
async fn test_insert_stores_value_byte_for_byte_untouched() {
    let (sm, _tmp) = make_sm().await;
    let raw = vec![0x00, 0x41, 0x42, 0x43];
    sm.apply_chunk(&[insert_entry(1, b"k1", raw.clone())]).await.unwrap();
    let result = sm.get(b"k1").unwrap();
    assert_eq!(result, Some(Bytes::from(raw)));
}

#[tokio::test]
async fn test_compare_and_swap_stores_value_byte_for_byte_untouched() {
    let (sm, _tmp) = make_sm().await;
    let raw = vec![0x01, 0x02, 0x03];
    sm.apply_chunk(&[cas_entry(1, b"k1", None, &raw)]).await.unwrap();
    let result = sm.get(b"k1").unwrap();
    assert_eq!(result, Some(Bytes::from(raw)));
}

#[tokio::test]
async fn test_batch_insert_stores_value_byte_for_byte_untouched() {
    let (sm, _tmp) = make_sm().await;
    let raw = vec![0x00];
    sm.apply_chunk(&[batch_entry(
        1,
        vec![d_engine::BatchOp::Insert {
            key: Bytes::from_static(b"k1"),
            value: Bytes::from(raw.clone()),
        }],
    )])
    .await
    .unwrap();
    let result = sm.get(b"k1").unwrap();
    assert_eq!(result, Some(Bytes::from(raw)));
}

// ── TTL: only the data and the entry decide ──────────────────────────────────

/// A value as it is in the Raft log.
fn logged(
    stored: Vec<u8>,
    written_at: u64,
) -> Vec<u8> {
    Value::add_write_time(&stored, written_at)
}

/// Times far in the past: a node that used its own clock would get another result.
#[tokio::test]
async fn test_compare_and_swap_uses_the_write_time_not_the_clock() {
    let stored = Value::encode_ttl(b"1", Some(100));
    for (written_at, swapped) in [(99, false), (100, true)] {
        let (sm, _tmp) = make_sm().await;
        let new = logged(Value::encode_raw(b"2"), written_at);
        let results = sm
            .apply_chunk(&[
                insert_entry(1, b"a", logged(stored.clone(), 70)),
                cas_entry(2, b"a", None, &new),
            ])
            .await
            .unwrap();
        assert_eq!(results[1].succeeded, swapped, "written at {written_at}");
    }
}

/// The state machine of a node upgraded from v0.2.0, which stored `a` with only its expiry time.
/// `None`: the node had already deleted `a`, because v0.2.0 did that when it read an expired key.
async fn upgraded_sm(a: Option<&[u8]>) -> (LmdbStateMachine, TempDir) {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("lmdb");
    std::fs::create_dir(&data_dir).unwrap();
    let env = unsafe { EnvOpenOptions::new().max_dbs(3).open(&data_dir).unwrap() };
    let mut txn = env.write_txn().unwrap();
    let kv = env.create_database::<LmdbBytes, LmdbBytes>(&mut txn, Some(DB_KV)).unwrap();
    if let Some(value) = a {
        kv.put(&mut txn, b"a", value).unwrap();
    }
    txn.commit().unwrap();
    env.prepare_for_closing().wait();

    let sm = LmdbStateMachine::new(data_dir, &DLmdbConfig::new(tmp.path())).await.unwrap();
    (sm, tmp)
}

/// Old data needs no write time: its expiry time is compared with the time of the new write.
#[tokio::test]
async fn test_put_if_absent_after_upgrade_same_result_on_every_node() {
    let old = Value::encode_ttl(b"1", Some(100));
    for (written_at, on_node) in [
        (99, Some(old.as_slice())),
        (101, Some(old.as_slice())),
        (101, None),
    ] {
        let (sm, _tmp) = upgraded_sm(on_node).await;
        let new = logged(Value::encode_raw(b"2"), written_at);

        let results = sm.apply_chunk(&[cas_entry(1, b"a", None, &new)]).await.unwrap();

        let expired = written_at > 100;
        assert_eq!(results[0].succeeded, expired);
        let stored = if expired {
            Value::encode_raw(b"2")
        } else {
            old.clone()
        };
        assert_eq!(sm.get(b"a").unwrap(), Some(Bytes::from(stored)));
    }
}

/// A write that v0.2.0 put in the log has no write time, so the upgrade cannot repair it: the
/// result still depends on whether the node had deleted the expired key. See MIGRATION_GUIDE.md.
#[tokio::test]
async fn test_put_if_absent_logged_before_upgrade_depends_on_the_stored_key() {
    let old = Value::encode_ttl(b"1", Some(100));
    for (on_node, succeeded) in [(Some(old.as_slice()), false), (None, true)] {
        let (sm, _tmp) = upgraded_sm(on_node).await;
        let entry = cas_entry(1, b"a", None, &Value::encode_raw(b"2"));

        let results = sm.apply_chunk(&[entry]).await.unwrap();

        assert_eq!(results[0].succeeded, succeeded);
    }
}

/// More expired keys than both writes remove: the key is still stored, but does not exist.
#[tokio::test]
async fn test_compare_and_swap_expired_key_not_yet_removed_counts_as_absent() {
    let (sm, _tmp) = make_sm().await;
    let expired: Vec<_> = (0..250)
        .map(|n| BatchOp::Insert {
            key: format!("a/{n:03}").into(),
            value: Value::encode_ttl(b"1", Some(100)).into(),
        })
        .collect();
    sm.apply_chunk(&[batch_entry(1, expired)]).await.unwrap();

    let new = logged(Value::encode_raw(b"2"), 200);
    let results = sm
        .apply_chunk(&[
            cas_entry(2, b"a/249", Some(&Value::encode_raw(b"1")), &new),
            cas_entry(3, b"a/248", None, &new),
        ])
        .await
        .unwrap();

    assert_eq!(
        results.iter().map(|r| r.succeeded).collect::<Vec<_>>(),
        [false, true]
    );
}

/// A batch also removes expired keys, and stores its values without the write time.
#[tokio::test]
async fn test_batch_with_write_time_removes_expired_keys() {
    let (sm, _tmp) = make_sm().await;
    let ops = vec![
        BatchOp::Delete {
            key: Bytes::from_static(b"other"),
        },
        BatchOp::Insert {
            key: Bytes::from_static(b"b"),
            value: logged(Value::encode_raw(b"2"), 100).into(),
        },
    ];
    sm.apply_chunk(&[
        insert_entry(1, b"a", logged(Value::encode_ttl(b"1", Some(100)), 70)),
        batch_entry(2, ops),
    ])
    .await
    .unwrap();
    sm.writer.save().unwrap();

    assert_eq!(sm.get(b"a").unwrap(), None);
    assert_eq!(
        sm.get(b"b").unwrap(),
        Some(Bytes::from(Value::encode_raw(b"2")))
    );
}

/// The node that installed the snapshot must remove the same keys as the others.
#[tokio::test]
async fn test_snapshot_install_keeps_removing_expired_keys() {
    use d_engine::server_storage::SnapshotMetadata;

    let (source, tmp) = make_sm().await;
    source
        .apply_chunk(&[insert_entry(
            1,
            b"a",
            logged(Value::encode_ttl(b"1", Some(100)), 70),
        )])
        .await
        .unwrap();
    let dir = tmp.path().join("snapshot");
    let last = source.generate_snapshot_data(dir.clone()).await.unwrap();

    let (target, _tmp) = make_sm().await;
    // Not in the snapshot, so it must also leave the expiry list.
    target
        .apply_chunk(&[insert_entry(1, b"old", Value::encode_ttl(b"1", Some(100)))])
        .await
        .unwrap();
    let metadata = SnapshotMetadata {
        last_included: Some(last),
        checksum: Bytes::from(vec![0; 32]),
    };
    target.apply_snapshot_from_file(&metadata, dir).await.unwrap();
    assert_eq!(target.reader().len(), 1);

    let write = insert_entry(2, b"b", logged(Value::encode_raw(b"2"), 100));
    target.apply_chunk(&[write]).await.unwrap();
    target.writer.save().unwrap();

    assert_eq!(target.get(b"a").unwrap(), None);
    assert_eq!(target.reader().len(), 1);
}

// ── scan filter mechanism (M3) ────────────────────────────────────────────────
//
// LmdbStateMachine doesn't know what TTL is — `filter` is an opaque function
// supplied by the caller. These tests use a toy filter (keep values longer than
// 1 byte, drop the rest) purely to prove the plumbing works: counting/limit
// interact correctly with a caller-supplied decision, and `None` means "no
// filter, return everything verbatim" — what the generic conformance suite
// relies on. TTL-specific filter behavior belongs to db_test.rs.

fn only_long_values(v: &[u8]) -> Option<Vec<u8>> {
    if v.len() > 1 { Some(v.to_vec()) } else { None }
}

#[tokio::test]
async fn test_scan_all_without_filter_returns_values_verbatim() {
    let (sm, _tmp) = make_sm().await;
    sm.apply_chunk(&[insert_entry(1, b"k1", vec![0x00, 0x41])]).await.unwrap();

    let scan = sm.reader().scan_all(None, None::<fn(&[u8]) -> Option<Vec<u8>>>).unwrap();
    assert_eq!(scan.entries.len(), 1);
    assert_eq!(scan.entries[0].1, Bytes::from(vec![0x00, 0x41]));
}

#[tokio::test]
async fn test_scan_all_with_filter_excludes_and_transforms() {
    let (sm, _tmp) = make_sm().await;
    sm.apply_chunk(&[
        insert_entry(1, b"short", vec![0x01]),
        insert_entry(2, b"long", vec![0x01, 0x02]),
    ])
    .await
    .unwrap();

    let scan = sm.reader().scan_all(None, Some(only_long_values)).unwrap();
    let keys: Vec<&[u8]> = scan.entries.iter().map(|(k, _)| k.as_ref()).collect();
    assert_eq!(keys, vec![b"long".as_ref()]);
}

#[tokio::test]
async fn test_scan_all_with_filter_respects_limit_exactly() {
    // limit must count only entries the filter accepts, in a single pass —
    // not "fetch `limit` raw entries, then filter" (which could under-deliver).
    let (sm, _tmp) = make_sm().await;
    sm.apply_chunk(&[
        insert_entry(1, b"k1", vec![0x01]),
        insert_entry(2, b"k2", vec![0x01, 0x02]),
        insert_entry(3, b"k3", vec![0x01]),
        insert_entry(4, b"k4", vec![0x01, 0x02]),
    ])
    .await
    .unwrap();

    let scan = sm.reader().scan_all(Some(2), Some(only_long_values)).unwrap();
    let keys: Vec<&[u8]> = scan.entries.iter().map(|(k, _)| k.as_ref()).collect();
    assert_eq!(keys, vec![b"k2".as_ref(), b"k4".as_ref()]);
}

// ── scan_prefix_bounded correctness tests ────────────────────────────────────
//
// Same empty-key guard as scan_range: an empty prefix must not be handed to
// LMDB as a range bound. This path had zero test coverage before, which is
// why the MDB_BAD_VALSIZE gap here went unnoticed.

#[tokio::test]
async fn test_scan_prefix_returns_empty_for_empty_prefix() {
    let (sm, _tmp) = make_sm().await;
    sm.apply_chunk(&[insert_entry(1, b"user:1", b"alice".to_vec())]).await.unwrap();

    let scan = sm
        .reader()
        .scan_prefix_bounded(b"", None, None, None::<fn(&[u8]) -> Option<Vec<u8>>>)
        .unwrap();
    assert_eq!(scan.entries.len(), 0);
}

#[tokio::test]
async fn test_scan_prefix_returns_matching_keys() {
    let (sm, _tmp) = make_sm().await;
    sm.apply_chunk(&[
        insert_entry(1, b"user:1", b"alice".to_vec()),
        insert_entry(2, b"user:2", b"bob".to_vec()),
        insert_entry(3, b"session:1", b"tok".to_vec()),
    ])
    .await
    .unwrap();

    let scan = sm
        .reader()
        .scan_prefix_bounded(b"user:", None, None, None::<fn(&[u8]) -> Option<Vec<u8>>>)
        .unwrap();
    let keys: Vec<&[u8]> = scan.entries.iter().map(|(k, _)| k.as_ref()).collect();
    assert_eq!(keys, vec![b"user:1".as_ref(), b"user:2".as_ref()]);
}

/// The engine gets the stored bytes; only `DLmdb` decodes them.
#[tokio::test]
async fn test_scan_prefix_by_the_engine_returns_stored_bytes_until_closed() {
    let (sm, _tmp) = make_sm().await;
    let stored = Bytes::from(Value::encode_ttl(b"v", Some(1)));
    let insert = Command::Insert {
        key: "a/1".into(),
        value: stored.clone(),
    };
    sm.apply_chunk(&[ApplyEntry {
        index: 1,
        term: 1,
        command: insert,
    }])
    .await
    .unwrap();

    let scan = StateMachine::scan_prefix(&sm, b"a/").unwrap();
    assert_eq!(scan.entries, [("a/1".into(), stored)]);
    sm.close().unwrap();
    assert!(StateMachine::scan_prefix(&sm, b"a/").is_err());
}

// ── scan_range_rev correctness tests ─────────────────────────────────────────
//
// LMDB rejects zero-length keys as a range bound (MDB_BAD_VALSIZE). scan_range_rev
// guards against an empty `start` by returning an empty result instead of handing
// b"" to LMDB's range API.

#[tokio::test]
async fn test_scan_range_rev_returns_empty_for_empty_start() {
    let (sm, _tmp) = make_sm().await;
    sm.apply_chunk(&[insert_entry(1, b"a", b"1".to_vec())]).await.unwrap();

    let scan = sm
        .reader()
        .scan_range_rev(b"", b"z", None, None::<fn(&[u8]) -> Option<Vec<u8>>>)
        .unwrap();
    assert_eq!(scan.entries.len(), 0);
}

#[tokio::test]
async fn test_scan_range_rev_returns_keys_in_descending_order() {
    let (sm, _tmp) = make_sm().await;
    sm.apply_chunk(&[
        insert_entry(1, b"log:1", b"a".to_vec()),
        insert_entry(2, b"log:2", b"b".to_vec()),
        insert_entry(3, b"log:3", b"c".to_vec()),
    ])
    .await
    .unwrap();

    let scan = sm
        .reader()
        .scan_range_rev(
            b"log:",
            b"log:~",
            None,
            None::<fn(&[u8]) -> Option<Vec<u8>>>,
        )
        .unwrap();
    let keys: Vec<&[u8]> = scan.entries.iter().map(|(k, _)| k.as_ref()).collect();
    assert_eq!(
        keys,
        vec![b"log:3".as_ref(), b"log:2".as_ref(), b"log:1".as_ref()]
    );
}

#[tokio::test]
async fn test_scan_range_rev_respects_limit() {
    let (sm, _tmp) = make_sm().await;
    sm.apply_chunk(&[
        insert_entry(1, b"log:1", b"a".to_vec()),
        insert_entry(2, b"log:2", b"b".to_vec()),
        insert_entry(3, b"log:3", b"c".to_vec()),
    ])
    .await
    .unwrap();

    let scan = sm
        .reader()
        .scan_range_rev(
            b"log:",
            b"log:~",
            Some(2),
            None::<fn(&[u8]) -> Option<Vec<u8>>>,
        )
        .unwrap();
    let keys: Vec<&[u8]> = scan.entries.iter().map(|(k, _)| k.as_ref()).collect();
    assert_eq!(keys, vec![b"log:3".as_ref(), b"log:2".as_ref()]);
}

/// A snapshot exported while entries keep being applied must report exactly the position of the
/// data it contains.
///
/// Entry `n` sets `orders` to `n`, so the value of `orders` in the snapshot is the entry the
/// exported data has reached. A position behind the data makes the installing node replay
/// entries the data already contains, which changes the result of a compare-and-swap; a
/// position ahead of it skips entries for good. d-engine's suite only rejects the second case
/// at `77e706c1`; this test covers both until the suite checks `position == data` (PR #18).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_generate_snapshot_data_during_apply_returns_position_of_exported_data() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use d_engine::server_storage::SnapshotMetadata;

    for attempt in 0..20 {
        let (sm, tmp) = make_sm().await;
        let sm = Arc::new(sm);
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let (sm, stop) = (sm.clone(), stop.clone());
            tokio::spawn(async move {
                let mut n = 1u64;
                while !stop.load(Ordering::Relaxed) {
                    let entry = insert_entry(n, b"orders", n.to_string().into_bytes());
                    sm.apply_chunk(&[entry]).await.expect("apply");
                    n += 1;
                    tokio::task::yield_now().await;
                }
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        let snapshot_dir = tmp.path().join("snapshot");
        let exported = sm
            .generate_snapshot_data(snapshot_dir.clone())
            .await
            .expect("generate snapshot");
        stop.store(true, Ordering::Relaxed);
        writer.await.expect("the writer must not panic");

        // Install the snapshot on an empty node to read the data it carries.
        let target_tmp = TempDir::new().expect("temp dir");
        let config = DLmdbConfig::new(target_tmp.path());
        let target = LmdbStateMachine::new(target_tmp.path().join("lmdb"), &config)
            .await
            .expect("create target state machine");
        let metadata = SnapshotMetadata {
            last_included: Some(exported),
            checksum: Bytes::from(vec![0; 32]),
        };
        target
            .apply_snapshot_from_file(&metadata, snapshot_dir)
            .await
            .expect("install snapshot");
        let data: u64 = target
            .get(b"orders")
            .expect("read orders")
            .map(|v| String::from_utf8_lossy(&v).parse().expect("a number"))
            .unwrap_or(0);

        println!(
            "attempt {attempt}: exported position {}, data {data}",
            exported.index
        );
        assert_eq!(
            exported.index, data,
            "attempt {attempt}: the snapshot says it holds entries up to {}, but its data reaches {data}",
            exported.index
        );
    }
}

/// Installing a snapshot must close the LMDB env it opened on the snapshot directory (#20).
///
/// heed keeps every opened env in a process-wide registry, so dropping the handle does not close
/// it. An env left open holds the snapshot's file and memory map until the process exits, even
/// after d-engine deletes the directory, so every install leaks one.
#[tokio::test]
async fn test_apply_snapshot_from_file_closes_snapshot_env() {
    use d_engine::server_storage::SnapshotMetadata;

    let (source, source_tmp) = make_sm().await;
    source
        .apply_chunk(&[insert_entry(1, b"k", b"v".to_vec())])
        .await
        .expect("apply");
    let snapshot_dir = source_tmp.path().join("snapshot");
    let exported = source
        .generate_snapshot_data(snapshot_dir.clone())
        .await
        .expect("generate snapshot");

    let (target, _target_tmp) = make_sm().await;
    let metadata = SnapshotMetadata {
        last_included: Some(exported),
        checksum: Bytes::from(vec![0; 32]),
    };
    target
        .apply_snapshot_from_file(&metadata, snapshot_dir.clone())
        .await
        .expect("install snapshot");

    let canonical = snapshot_dir.canonicalize().expect("snapshot dir exists");
    assert!(
        heed::env_closing_event(&canonical).is_none(),
        "the snapshot env at {canonical:?} is still open after the install"
    );
}

// ── Storage format (#34) ─────────────────────────────────────────────────────

const NEWER: u64 = FORMAT + 1;

/// Runs `f` on the LMDB files in `dir`, then closes them.
fn edit_files<T>(
    dir: &std::path::Path,
    f: impl FnOnce(&Env, &mut RwTxn) -> T,
) -> T {
    let env = unsafe { EnvOpenOptions::new().max_dbs(3).open(dir).unwrap() };
    let mut txn = env.write_txn().unwrap();
    let result = f(&env, &mut txn);
    txn.commit().unwrap();
    env.prepare_for_closing().wait();
    result
}

fn set_format(
    env: &Env,
    txn: &mut RwTxn,
    format: u64,
) {
    let meta = env.create_database::<Str, LmdbBytes>(txn, Some(DB_META)).unwrap();
    meta.put(txn, META_FORMAT, &format.to_le_bytes()).unwrap();
}

fn stored_format(sm: &LmdbStateMachine) -> Option<u64> {
    let txn = sm.reader.env.read_txn().unwrap();
    sm.reader.meta_db.get(&txn, META_FORMAT).unwrap().map(u64_from_bytes)
}

#[tokio::test]
async fn test_open_new_data_stores_the_format_and_opens_again() {
    let (sm, tmp) = make_sm().await;
    assert_eq!(stored_format(&sm), Some(FORMAT));
    drop(sm);

    let config = DLmdbConfig::new(tmp.path());
    let sm = LmdbStateMachine::new(tmp.path().join("lmdb"), &config).await.unwrap();
    assert_eq!(stored_format(&sm), Some(FORMAT));
}

/// v0.2.0 did not store a format.
#[tokio::test]
async fn test_open_data_from_v0_2_0_stores_the_format_and_keeps_the_data() {
    let value = Value::encode_raw(b"1");

    let (sm, _tmp) = upgraded_sm(Some(&value)).await;

    assert_eq!(stored_format(&sm), Some(FORMAT));
    assert_eq!(sm.get(b"a").unwrap(), Some(Bytes::from(value)));
}

#[tokio::test]
async fn test_open_newer_format_returns_error_and_changes_nothing() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("lmdb");
    std::fs::create_dir(&dir).unwrap();
    edit_files(&dir, |env, txn| {
        let kv = env.create_database::<LmdbBytes, LmdbBytes>(txn, Some(DB_KV)).unwrap();
        kv.put(txn, b"a", &Value::encode_ttl(b"1", Some(100))).unwrap();
        set_format(env, txn, NEWER);
    });
    let before = std::fs::read(dir.join("data.mdb")).unwrap();

    let error = LmdbStateMachine::new(dir.clone(), &DLmdbConfig::new(tmp.path()))
        .await
        .unwrap_err();

    let message = error.to_string();
    assert!(message.contains(&format!("format {NEWER}")), "{message}");
    assert!(message.contains(&format!("up to {FORMAT}")), "{message}");
    assert!(std::fs::read(dir.join("data.mdb")).unwrap() == before);
}

/// A damaged number must not count as an old format, or startup would overwrite it.
#[tokio::test]
async fn test_open_unreadable_format_returns_error() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("lmdb");
    std::fs::create_dir(&dir).unwrap();
    edit_files(&dir, |env, txn| {
        let meta = env.create_database::<Str, LmdbBytes>(txn, Some(DB_META)).unwrap();
        meta.put(txn, META_FORMAT, &[2]).unwrap();
    });

    let result = LmdbStateMachine::new(dir, &DLmdbConfig::new(tmp.path())).await;

    assert!(matches!(result, Err(crate::Error::Storage(_))));
}

/// The node would otherwise replace its data with data it may misread.
#[tokio::test]
async fn test_apply_snapshot_newer_format_returns_error_and_keeps_the_data() {
    use d_engine::server_storage::SnapshotMetadata;

    let (source, tmp) = make_sm().await;
    source.apply_chunk(&[insert_entry(5, b"a", b"new".to_vec())]).await.unwrap();
    let dir = tmp.path().join("snapshot");
    let last = source.generate_snapshot_data(dir.clone()).await.unwrap();
    edit_files(&dir, |env, txn| set_format(env, txn, NEWER));

    let (target, _tmp) = make_sm().await;
    target.apply_chunk(&[insert_entry(1, b"a", b"old".to_vec())]).await.unwrap();
    let metadata = SnapshotMetadata {
        last_included: Some(last),
        checksum: Bytes::from(vec![0; 32]),
    };
    let error = target.apply_snapshot_from_file(&metadata, dir).await.unwrap_err();

    assert!(
        error.to_string().contains(&format!("format {NEWER}")),
        "{error}"
    );
    assert_eq!(target.get(b"a").unwrap(), Some(Bytes::from("old")));
    assert_eq!(target.last_applied().index, 1);
}

// ── Entries that LMDB cannot store ───────────────────────────────────────────

#[tokio::test]
async fn test_lmdb_max_key_bytes_matches_lmdb() {
    let (sm, _tmp) = make_sm().await;
    assert_eq!(sm.reader.env.max_key_size(), LMDB_MAX_KEY_BYTES);
}

/// Every node must skip the same entries, and still apply the ones around them.
#[tokio::test]
async fn test_apply_chunk_invalid_key_skips_only_that_entry() {
    let long = [b'k'; LMDB_MAX_KEY_BYTES + 1];
    let insert = |key: &[u8]| BatchOp::Insert {
        key: Bytes::copy_from_slice(key),
        value: Bytes::from_static(b"v"),
    };
    let delete = |key: &[u8]| BatchOp::Delete {
        key: Bytes::copy_from_slice(key),
    };
    let delete_empty = ApplyEntry {
        index: 2,
        term: 1,
        command: Command::Delete { key: Bytes::new() },
    };
    let invalid = [
        insert_entry(2, b"", b"v".to_vec()),
        insert_entry(2, &long, b"v".to_vec()),
        delete_empty,
        cas_entry(2, b"", None, b"v"),
        cas_entry(2, &long, None, b"v"),
        batch_entry(2, vec![insert(b"in-batch"), insert(b"")]),
        batch_entry(2, vec![insert(b"in-batch"), insert(&long)]),
        batch_entry(2, vec![insert(b"in-batch"), delete(b"")]),
    ];

    for entry in invalid {
        let command = format!("{:?}", entry.command);
        let (sm, _tmp) = make_sm().await;
        let results = sm
            .apply_chunk(&[
                insert_entry(1, b"before", b"v".to_vec()),
                entry,
                insert_entry(3, b"after", b"v".to_vec()),
            ])
            .await
            .unwrap_or_else(|e| panic!("{command}: {e}"));

        let succeeded: Vec<bool> = results.iter().map(|r| r.succeeded).collect();
        assert_eq!(succeeded, [true, false, true], "{command}");
        assert!(sm.get(b"before").unwrap().is_some(), "{command}");
        assert!(sm.get(b"after").unwrap().is_some(), "{command}");
        assert!(sm.get(b"in-batch").unwrap().is_none(), "{command}");
        assert_eq!(sm.last_applied().index, 3, "{command}");
    }
}

/// Older versions apply these, so skipping them would make nodes differ.
#[tokio::test]
async fn test_apply_chunk_delete_of_too_long_key_still_applies_batch() {
    let (sm, _tmp) = make_sm().await;
    let ops = vec![
        BatchOp::Insert {
            key: Bytes::from_static(b"k"),
            value: Bytes::from_static(b"v"),
        },
        BatchOp::Delete {
            key: Bytes::from(vec![b'k'; LMDB_MAX_KEY_BYTES + 1]),
        },
    ];
    let results = sm.apply_chunk(&[batch_entry(1, ops)]).await.unwrap();
    assert!(results[0].succeeded);
    assert!(sm.get(b"k").unwrap().is_some());
}
