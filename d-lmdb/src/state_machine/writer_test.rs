//! The state machine must behave the same whether its writes are already in LMDB or not.

// Holding the lock keeps the background thread from saving during a test.
#![allow(clippy::await_holding_lock)]

use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use d_engine::ApplyEntry;
use d_engine::BatchOp;
use d_engine::Command;
use d_engine::StateMachine;
use d_engine::common::LogId;
use d_engine::state_machine_test::copy_storage_dir;
use tempfile::TempDir;

use crate::config::DLmdbConfig;
use crate::state_machine::LmdbStateMachine;
use crate::state_machine::value::Value;

type Filter = fn(&[u8]) -> Option<&[u8]>;

type Pairs = Vec<(String, String)>;

/// Runs `filter` and counts the calls.
fn counted(
    calls: &Cell<usize>,
    filter: Filter,
) -> impl Fn(&[u8]) -> Option<&[u8]> {
    move |value| {
        calls.set(calls.get() + 1);
        filter(value)
    }
}

const MIB: usize = 1024 * 1024;

const SMALL_BUFFER: usize = 4 * MIB;

/// A small write buffer that the background thread saves only when it is a quarter full.
async fn open_with_small_buffer(dir: &Path) -> LmdbStateMachine {
    let config = DLmdbConfig {
        save_interval: Duration::from_secs(3600),
        max_write_buffer: SMALL_BUFFER,
        ..DLmdbConfig::new(dir)
    };
    LmdbStateMachine::new(dir.join("lmdb"), &config).await.unwrap()
}

async fn open(dir: &Path) -> LmdbStateMachine {
    LmdbStateMachine::new(dir.join("lmdb"), &DLmdbConfig::new(dir)).await.unwrap()
}

/// What a new process finds if this one is killed now. No save may run during the copy, or the copy
/// would mix two states.
async fn open_copy(dir: &Path) -> (LmdbStateMachine, TempDir) {
    let image = TempDir::new().unwrap();
    copy_storage_dir(&dir.join("lmdb"), &image.path().join("lmdb")).unwrap();
    (open(image.path()).await, image)
}

/// Like `open_copy`, for a state machine that may be saving in the background.
async fn open_after_crash(
    sm: &LmdbStateMachine,
    dir: &Path,
) -> (LmdbStateMachine, TempDir) {
    let _saving = sm.writer.saving.lock().unwrap();
    open_copy(dir).await
}

fn entry(
    index: u64,
    command: Command,
) -> ApplyEntry {
    ApplyEntry {
        index,
        term: 1,
        command,
    }
}

fn put(
    index: u64,
    key: &str,
    value: &str,
) -> ApplyEntry {
    entry(
        index,
        Command::Insert {
            key: key.to_owned().into(),
            value: value.to_owned().into(),
        },
    )
}

fn delete(
    index: u64,
    key: &str,
) -> ApplyEntry {
    entry(
        index,
        Command::Delete {
            key: key.to_owned().into(),
        },
    )
}

fn pairs(entries: Vec<(Bytes, Bytes)>) -> Pairs {
    let text = |b: Bytes| String::from_utf8(b.to_vec()).unwrap();
    entries.into_iter().map(|(k, v)| (text(k), text(v))).collect()
}

fn expected(items: &[(&str, &str)]) -> Pairs {
    items.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

/// `a`, `c`, `e`, `g` are in LMDB. Then `a` is deleted, `c` changed, and `b` and `h` are new.
#[tokio::test]
async fn test_reads_before_the_save_return_the_newest_data() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    sm.apply_chunk(&[
        put(1, "a", "1"),
        put(2, "c", "1"),
        put(3, "e", "1"),
        put(4, "g", "1"),
    ])
    .await
    .unwrap();
    sm.writer.save().unwrap();

    let blocked = sm.writer.saving.lock().unwrap();
    let commits = sm.reader.env.info().last_txn_id;
    sm.apply_chunk(&[
        delete(5, "a"),
        put(6, "c", "2"),
        put(7, "b", "2"),
        put(8, "h", "1"),
        put(9, "h", "2"),
        delete(10, "not-there"),
    ])
    .await
    .unwrap();

    let check = || {
        let reader = sm.reader();
        let all = expected(&[("b", "2"), ("c", "2"), ("e", "1"), ("g", "1"), ("h", "2")]);
        assert_eq!(reader.get(b"a").unwrap(), None);
        assert_eq!(reader.get(b"c").unwrap().unwrap(), "2");
        assert_eq!(reader.get(b"e").unwrap().unwrap(), "1");
        assert_eq!(
            sm.get_multi(&["a".into(), "b".into(), "e".into()]).unwrap(),
            [None, Some("2".into()), Some("1".into())]
        );
        assert_eq!(reader.len(), 5);

        let scan = reader.scan_all(None, None::<Filter>).unwrap();
        assert_eq!(scan.revision, 10);
        assert_eq!(pairs(scan.entries), all);
        for limit in 0..=6 {
            let scan = reader.scan_all(Some(limit), None::<Filter>).unwrap();
            assert_eq!(pairs(scan.entries), all[..limit.min(5)]);
        }
        for limit in 0..=6 {
            let scan = reader.scan_range_rev(b"a", b"z", Some(limit), None::<Filter>).unwrap();
            let mut last = all[5 - limit.min(5)..].to_vec();
            last.reverse();
            assert_eq!(pairs(scan.entries), last);
        }
        // The end is not included, whether it is in LMDB or not.
        for (start, end, found) in [("b", "e", 0..2), ("c", "h", 1..4), ("d", "b", 0..0)] {
            let scan = reader.scan_range(start.as_ref(), Some(end.as_ref()), None, None::<Filter>);
            let found = all[found].to_vec();
            assert_eq!(pairs(scan.unwrap().entries), found, "{start}..{end}");
        }
        let scan = reader.scan_prefix_bounded(b"h", None, None, None::<Filter>).unwrap();
        assert_eq!(pairs(scan.entries), expected(&[("h", "2")]));
        let scan = reader.scan_prefix_bounded(b"h", Some(b"h"), None, None::<Filter>).unwrap();
        assert_eq!(pairs(scan.entries), []);
    };

    check();
    assert_eq!(
        sm.reader.env.info().last_txn_id,
        commits,
        "applying must not wait for the disk"
    );
    drop(blocked);
    sm.writer.save().unwrap();
    assert_eq!(sm.reader.env.info().last_txn_id, commits + 1);
    check();
}

#[tokio::test]
async fn test_compare_and_swap_sees_unsaved_writes() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    let _blocked = sm.writer.saving.lock().unwrap();
    let swap = |index, expected: Option<&str>, value: &str| {
        entry(
            index,
            Command::CompareAndSwap {
                key: "lock".into(),
                expected: expected.map(|e| e.to_owned().into()),
                value: value.to_owned().into(),
            },
        )
    };
    let results = sm
        .apply_chunk(&[
            swap(1, None, "A"),
            swap(2, None, "B"),
            swap(3, Some("A"), "B"),
            delete(4, "lock"),
            swap(5, Some("B"), "C"),
            swap(6, None, "D"),
        ])
        .await
        .unwrap();

    let succeeded: Vec<bool> = results.iter().map(|r| r.succeeded).collect();
    assert_eq!(succeeded, [true, false, true, true, false, true]);
    assert_eq!(sm.get(b"lock").unwrap().unwrap(), "D");
}

/// All in one chunk, so no step is saved before the next one.
#[tokio::test]
async fn test_swap_that_deletes_between_other_writes_gives_the_result_of_log_order() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    let blocked = sm.writer.saving.lock().unwrap();
    let raw = |value: &str| Value::encode_raw(value.as_bytes());
    let write = |value: &str| Value::add_write_time(&raw(value), 1);
    let swap = |index, expected: Option<&str>, value: Vec<u8>| {
        entry(
            index,
            Command::CompareAndSwap {
                key: "lock".into(),
                expected: expected.map(|e| raw(e).into()),
                value: value.into(),
            },
        )
    };
    let delete = || Value::encode_delete(1);
    let no_change = || Value::encode_no_change(1);
    let results = sm
        .apply_chunk(&[
            swap(1, None, write("A")),
            swap(2, Some("A"), write("B")),
            swap(3, Some("A"), delete()),
            swap(4, Some("B"), delete()),
            swap(5, Some("B"), delete()),
            swap(6, None, no_change()),
            swap(7, None, write("C")),
            swap(8, None, no_change()),
            swap(9, Some("C"), delete()),
        ])
        .await
        .unwrap();

    let succeeded: Vec<bool> = results.iter().map(|r| r.succeeded).collect();
    assert_eq!(
        succeeded,
        [true, true, false, true, false, true, true, false, true]
    );
    assert_eq!(sm.get(b"lock").unwrap(), None);
    drop(blocked);
    sm.writer.save().unwrap();
    assert_eq!(dump(&sm), []);
}

/// Small random numbers, the same on every run.
struct Rng(u64);

impl Rng {
    fn below(
        &mut self,
        n: u64,
    ) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Random writes and deletes on a few keys, many with a TTL. The write time sometimes goes back, as
/// after a leader change, and is sometimes missing, as in a log from v0.2.0.
fn random_entries(
    rng: &mut Rng,
    count: u64,
) -> Vec<ApplyEntry> {
    let mut entries = Vec::new();
    for index in 1..=count {
        let now = 100 + index / 4;
        let written_at = (now + rng.below(6)).saturating_sub(3);
        let stored = |rng: &mut Rng| {
            let payload = [b'0' + rng.below(3) as u8];
            match rng.below(2) {
                0 => Value::encode_raw(&payload),
                _ => Value::encode_ttl(&payload, Some(now + rng.below(8))),
            }
        };
        let with_time = rng.below(8) > 0;
        let value = |rng: &mut Rng| -> Bytes {
            let stored = stored(rng);
            match with_time {
                true => Value::add_write_time(&stored, written_at).into(),
                false => stored.into(),
            }
        };
        let key = |rng: &mut Rng| Bytes::from(format!("k{}", rng.below(6)));
        let command = match rng.below(10) {
            0..=2 => Command::Insert {
                key: key(rng),
                value: value(rng),
            },
            3..=7 => Command::CompareAndSwap {
                key: key(rng),
                expected: (rng.below(2) == 0).then(|| stored(rng).into()),
                value: match rng.below(5) {
                    0 => Value::encode_delete(written_at).into(),
                    1 => Value::encode_no_change(written_at).into(),
                    _ => value(rng),
                },
            },
            8 => Command::Delete { key: key(rng) },
            _ => Command::Batch {
                ops: vec![
                    BatchOp::Insert {
                        key: key(rng),
                        value: value(rng),
                    },
                    BatchOp::Delete { key: key(rng) },
                    BatchOp::Insert {
                        key: key(rng),
                        value: value(rng),
                    },
                ],
            },
        };
        entries.push(entry(index, command));
    }
    entries
}

/// Every stored byte, also of expired keys.
fn dump(sm: &LmdbStateMachine) -> Vec<(Bytes, Bytes)> {
    sm.reader().scan_all(None, None::<Filter>).unwrap().entries
}

/// Nodes save at different moments. Each must return the same results and store the same data as a
/// node that saves after every entry. A crash in between must not change that.
#[tokio::test]
async fn test_results_do_not_depend_on_when_the_node_saves_or_crashes() {
    for seed in 1..=30u64 {
        let mut rng = Rng(seed * 0x9E37_79B9);
        let entries = random_entries(&mut rng, 120);

        let dir = TempDir::new().unwrap();
        let every_entry = open(dir.path()).await;
        let mut results = Vec::new();
        for entry in &entries {
            let result = every_entry.apply_chunk(std::slice::from_ref(entry)).await.unwrap();
            results.push(result[0].succeeded);
            every_entry.writer.save().unwrap();
        }

        let dir = TempDir::new().unwrap();
        let mut sm = open(dir.path()).await;
        let mut images = Vec::new();
        let mut next = 0;
        while next < entries.len() {
            let end = (next + 1 + rng.below(20) as usize).min(entries.len());
            let applied = sm.apply_chunk(&entries[next..end]).await.unwrap();
            let applied: Vec<bool> = applied.iter().map(|r| r.succeeded).collect();
            assert_eq!(
                applied,
                results[next..end],
                "seed {seed}, from entry {next}"
            );
            next = end;
            match rng.below(4) {
                0 => sm.writer.save().unwrap(),
                1 => {
                    let (restarted, image) =
                        open_after_crash(&sm, images.last().map_or(dir.path(), TempDir::path))
                            .await;
                    sm = restarted;
                    images.push(image);
                    next = sm.last_applied().index as usize;
                }
                _ => {}
            }
        }
        sm.writer.save().unwrap();
        assert_eq!(dump(&sm), dump(&every_entry), "seed {seed}");
    }
}

/// Reading page by page must return the same keys whether they are saved or not. The filter hides
/// some of them, as it does with expired keys.
#[tokio::test]
async fn test_pages_do_not_depend_on_what_is_saved() {
    let filter: Filter = |value| (!value.ends_with(b"0")).then_some(value);
    for seed in 1..=20u64 {
        let mut rng = Rng(seed * 0x9E37_79B9);
        let entries = random_entries(&mut rng, 60);
        let (saved_dir, dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let (saved, sm) = (open(saved_dir.path()).await, open(dir.path()).await);
        // The write time would remove expired keys at different moments.
        let entries: Vec<_> = entries
            .into_iter()
            .map(|mut entry| {
                if let Command::Insert { value, .. } = &mut entry.command {
                    *value = Value::split_write_time(value).1.to_vec().into();
                }
                entry
            })
            .filter(|e| matches!(e.command, Command::Insert { .. } | Command::Delete { .. }))
            .collect();
        let (first, second) = entries.split_at(entries.len() / 2);
        for chunk in [first, second] {
            saved.apply_chunk(chunk).await.unwrap();
        }
        saved.writer.save().unwrap();
        sm.apply_chunk(first).await.unwrap();
        sm.writer.save().unwrap();
        let _blocked = sm.writer.saving.lock().unwrap();
        sm.apply_chunk(second).await.unwrap();

        for limit in 1..=4 {
            let mut after: Option<Bytes> = None;
            loop {
                let page = |sm: &LmdbStateMachine| {
                    let scan = sm.reader().scan_prefix_bounded(
                        b"k",
                        after.as_deref(),
                        Some(limit),
                        Some(filter),
                    );
                    scan.unwrap().entries
                };
                let (expected, found) = (page(&saved), page(&sm));
                assert_eq!(found, expected, "seed {seed}, limit {limit}, {after:?}");
                let Some((last, _)) = found.last() else {
                    break;
                };
                after = Some(last.clone());
            }
        }
    }
}

/// The result of the filter depends on the clock, so a second call could give another answer. And
/// a scan with a limit must not look at every write that is still in memory.
#[tokio::test]
async fn test_scan_calls_the_filter_once_for_each_value_it_needs() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    let _blocked = sm.writer.saving.lock().unwrap();
    let chunk: Vec<_> = (100..200).map(|i| put(i, &format!("k{i}"), "v")).collect();
    sm.apply_chunk(&chunk).await.unwrap();

    for (limit, expected) in [(Some(0), 0), (Some(1), 1), (Some(7), 7), (None, 100)] {
        let calls = Cell::new(0);
        let scan = sm.reader().scan_all(limit, Some(counted(&calls, |v| Some(v)))).unwrap();
        assert_eq!((scan.entries.len(), calls.get()), (expected, expected));
    }
}

/// A scan with limit 0 needs only the revision. It must not read the data: with many expired keys
/// that would be the whole database.
#[tokio::test]
async fn test_scan_with_limit_zero_reads_no_values() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    let chunk: Vec<_> = (1..=100).map(|i| put(i, &format!("k{i}"), "v")).collect();
    sm.apply_chunk(&chunk).await.unwrap();
    sm.writer.save().unwrap();

    let calls = Cell::new(0);
    let hide = counted(&calls, |_| None);
    let forward = sm.reader().scan_all(Some(0), Some(&hide)).unwrap();
    let reverse = sm.reader().scan_range_rev(b"k", b"l", Some(0), Some(&hide)).unwrap();
    for scan in [forward, reverse] {
        assert_eq!(
            (scan.entries.len(), scan.revision, calls.get()),
            (0, 100, 0)
        );
    }
}

/// A scan looks at unsaved values under the lock, also at some that it does not return. Copying
/// large values there would block applying.
#[tokio::test]
async fn test_scan_does_not_copy_unsaved_values() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    let _blocked = sm.writer.saving.lock().unwrap();
    sm.apply_chunk(&[put(1, "k", "value")]).await.unwrap();

    let stored = sm.reader().get(b"k").unwrap().unwrap();
    for limit in [Some(1), None] {
        let scan = sm.reader().scan_all(limit, None::<Filter>).unwrap();
        assert_eq!(
            scan.entries[0].1.as_ptr(),
            stored.as_ptr(),
            "limit {limit:?}"
        );

        let without_first: Filter = |value| Some(&value[1..]);
        let scan = sm.reader().scan_all(limit, Some(without_first)).unwrap();
        assert_eq!(scan.entries[0].1, stored[1..]);
        assert_eq!(
            scan.entries[0].1.as_ptr(),
            stored[1..].as_ptr(),
            "limit {limit:?}"
        );
    }
}

/// The position must never be newer than the data: the missing entries would then be skipped.
#[tokio::test]
async fn test_crash_before_the_save_returns_to_the_saved_position_and_data() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    sm.apply_chunk(&[put(1, "a", "1")]).await.unwrap();
    sm.writer.save().unwrap();

    let blocked = sm.writer.saving.lock().unwrap();
    sm.apply_chunk(&[put(2, "a", "2"), put(3, "b", "2")]).await.unwrap();
    assert_eq!(sm.last_applied().index, 3);

    let (restarted, _image) = open_copy(dir.path()).await;
    assert_eq!(restarted.last_applied(), LogId { index: 1, term: 1 });
    assert_eq!(pairs(dump(&restarted)), expected(&[("a", "1")]));

    restarted.apply_chunk(&[put(2, "a", "2"), put(3, "b", "2")]).await.unwrap();
    assert_eq!(pairs(dump(&restarted)), pairs(dump(&sm)));
    drop(blocked);
}

/// The engine deletes the log up to a snapshot, so everything in it must be on disk.
#[tokio::test]
async fn test_snapshot_contains_unsaved_writes_and_saves_them() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    sm.apply_chunk(&[put(1, "a", "1"), put(2, "b", "1")]).await.unwrap();

    let last = sm.generate_snapshot_data(dir.path().join("snapshot")).await.unwrap();

    assert_eq!(last, LogId { index: 2, term: 1 });
    let (restarted, _image) = open_after_crash(&sm, dir.path()).await;
    assert_eq!(restarted.last_applied(), last);
    assert_eq!(pairs(dump(&restarted)), expected(&[("a", "1"), ("b", "1")]));
}

#[tokio::test]
async fn test_snapshot_install_replaces_unsaved_writes() {
    use d_engine::server_storage::SnapshotMetadata;

    let (source_dir, target_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let source = open(source_dir.path()).await;
    source.apply_chunk(&[put(1, "a", "1"), put(2, "a", "2")]).await.unwrap();
    let path = source_dir.path().join("snapshot");
    let last = source.generate_snapshot_data(path.clone()).await.unwrap();

    let target = open(target_dir.path()).await;
    target.apply_chunk(&[put(1, "old", "1")]).await.unwrap();
    let metadata = SnapshotMetadata {
        last_included: Some(last),
        checksum: Bytes::from(vec![0; 32]),
    };
    target.apply_snapshot_from_file(&metadata, path).await.unwrap();
    target.writer.save().unwrap();

    let scan = target.reader().scan_all(None, None::<Filter>).unwrap();
    assert_eq!(scan.revision, 2);
    assert_eq!(pairs(scan.entries), expected(&[("a", "2")]));
    let (restarted, _image) = open_after_crash(&target, target_dir.path()).await;
    assert_eq!(restarted.last_applied(), last);
}

#[tokio::test]
async fn test_background_thread_saves_without_more_writes() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    for round in 1..=3 {
        sm.apply_chunk(&[put(round, "a", "1")]).await.unwrap();
        let started = Instant::now();
        while open_after_crash(&sm, dir.path()).await.0.last_applied().index < round {
            assert!(started.elapsed() < Duration::from_secs(10));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// A write must be readable as soon as it is applied, while the background thread saves and other
/// threads read.
#[tokio::test(flavor = "multi_thread")]
async fn test_applied_write_is_readable_at_once_while_saving() {
    let dir = TempDir::new().unwrap();
    let sm = Arc::new(open(dir.path()).await);
    let stop = Arc::new(AtomicBool::new(false));
    let saver = std::thread::spawn({
        let (sm, stop) = (sm.clone(), stop.clone());
        move || {
            while !stop.load(Ordering::SeqCst) {
                sm.writer.save().unwrap();
            }
        }
    });
    let reader = std::thread::spawn({
        let (reader, stop) = (sm.reader(), stop.clone());
        move || {
            let mut last = 0;
            while !stop.load(Ordering::SeqCst) {
                let Some(value) = reader.get(b"a").unwrap() else {
                    continue;
                };
                let value: u64 = std::str::from_utf8(&value).unwrap().parse().unwrap();
                assert!(value >= last, "read {value} after {last}");
                last = value;
            }
        }
    });

    for index in 1..=3000u64 {
        let value = index.to_string();
        sm.apply_chunk(&[put(index, "a", &value)]).await.unwrap();
        assert_eq!(sm.get(b"a").unwrap().unwrap(), value);
        let scan = sm.reader().scan_all(None, None::<Filter>).unwrap();
        assert_eq!(scan.revision, index);
        assert_eq!(pairs(scan.entries), expected(&[("a", &value)]));
        if index % 10 == 0 {
            tokio::time::sleep(Duration::from_micros(500)).await;
        }
    }
    stop.store(true, Ordering::SeqCst);
    saver.join().unwrap();
    reader.join().unwrap();
}

#[tokio::test]
async fn test_close_and_drop_save_everything() {
    for close in [true, false] {
        let dir = TempDir::new().unwrap();
        let sm = open(dir.path()).await;
        sm.apply_chunk(&[put(1, "a", "1")]).await.unwrap();
        if close {
            sm.close().unwrap();
        } else {
            drop(sm);
        }
        let (restarted, _image) = open_copy(dir.path()).await;
        assert_eq!(restarted.last_applied().index, 1, "close: {close}");
        assert_eq!(restarted.get(b"a").unwrap().unwrap(), "1");
    }
}

/// LMDB has no space: the node must stop, and lose nothing once it has more space.
#[tokio::test]
async fn test_failed_save_stops_applying_and_keeps_the_saved_position() {
    let dir = TempDir::new().unwrap();
    let config = DLmdbConfig {
        map_size_gb: MIB,
        ..DLmdbConfig::new(dir.path())
    };
    let sm = LmdbStateMachine::new(dir.path().join("lmdb"), &config).await.unwrap();
    sm.apply_chunk(&[put(1, "a", "1")]).await.unwrap();
    sm.writer.save().unwrap();

    let large = "x".repeat(2 * MIB);
    sm.apply_chunk(&[put(2, "b", &large)]).await.unwrap();
    assert!(sm.writer.save().is_err());

    assert!(sm.apply_chunk(&[put(3, "c", "1")]).await.is_err());
    assert!(sm.generate_snapshot_data(dir.path().join("snapshot")).await.is_err());
    assert!(sm.close().is_err());

    let (restarted, _image) = open_after_crash(&sm, dir.path()).await;
    assert_eq!(restarted.last_applied().index, 1);
    restarted.apply_chunk(&[put(2, "b", &large), put(3, "c", "1")]).await.unwrap();
    restarted.writer.save().unwrap();
    assert_eq!(restarted.reader().len(), 3);
}

/// Few writes wait for the interval. Many writes, or one large write, are saved before it ends.
#[tokio::test]
async fn test_background_thread_uses_the_configured_interval_and_buffer_size() {
    let large = "x".repeat(SMALL_BUFFER / 4);
    for first in ["1", &large] {
        let dir = TempDir::new().unwrap();
        let sm = open_with_small_buffer(dir.path()).await;
        sm.apply_chunk(&[put(1, "a", first)]).await.unwrap();
        if first == "1" {
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(
                !sm.reader.buffer().is_empty(),
                "saved before the interval ended"
            );
            sm.apply_chunk(&[put(2, "a", &large)]).await.unwrap();
        }
        let started = Instant::now();
        while !sm.reader.buffer().is_empty() {
            assert!(started.elapsed() < Duration::from_secs(10), "not saved");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// After a restart, the engine can apply the whole log in one chunk.
#[tokio::test]
async fn test_memory_is_limited_within_one_chunk() {
    let dir = TempDir::new().unwrap();
    let mut sm = open_with_small_buffer(dir.path()).await;
    // Without the background thread, only `apply_chunk` can save.
    sm.wake = None;
    sm.thread.take().unwrap().join().unwrap();

    let value = "x".repeat(SMALL_BUFFER / 20);
    let chunk: Vec<_> = (1..=50).map(|index| put(index, "a", &value)).collect();
    sm.apply_chunk(&chunk).await.unwrap();

    let bytes = sm.reader.buffer().bytes();
    assert!(bytes <= SMALL_BUFFER + value.len() + 1024, "{bytes}");
    assert_eq!(sm.last_applied().index, 50);
}

/// A reader can see the first part of a chunk while the rest waits for a save. The engine rejects a
/// snapshot that is newer than `last_applied`, so `last_applied` must include that part.
#[tokio::test(flavor = "multi_thread")]
async fn test_last_applied_includes_the_visible_part_of_a_chunk() {
    let dir = TempDir::new().unwrap();
    let sm = Arc::new(open_with_small_buffer(dir.path()).await);
    let blocked = sm.writer.saving.lock().unwrap();
    let value = "x".repeat(SMALL_BUFFER / 20);
    let chunk: Vec<_> = (1..=30).map(|index| put(index, "a", &value)).collect();
    let applying = tokio::spawn({
        let sm = sm.clone();
        async move { sm.apply_chunk(&chunk).await.map(|_| ()) }
    });

    let started = Instant::now();
    let visible = loop {
        let revision = sm.reader().scan_all(Some(0), None::<Filter>).unwrap().revision;
        if revision > 0 {
            break revision;
        }
        assert!(started.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    assert!(visible < 30);
    assert_eq!(sm.last_applied().index, visible);

    drop(blocked);
    applying.await.unwrap().unwrap();
    assert_eq!(sm.last_applied().index, 30);
}

/// LMDB allows 126 reading threads. With more, a read fails, but the node must not stop.
#[tokio::test]
async fn test_compare_and_swap_works_when_all_reader_slots_are_used() {
    let dir = TempDir::new().unwrap();
    let sm = open(dir.path()).await;
    sm.apply_chunk(&[put(1, "a", "1")]).await.unwrap();
    sm.writer.save().unwrap();

    // A thread keeps its slot until it ends.
    let (ready, stop) = (Arc::new(Barrier::new(141)), Arc::new(Barrier::new(141)));
    let readers: Vec<_> = (0..140)
        .map(|_| {
            let (reader, ready, stop) = (sm.reader(), ready.clone(), stop.clone());
            std::thread::spawn(move || {
                let failed = reader.get(b"a").is_err();
                ready.wait();
                stop.wait();
                failed
            })
        })
        .collect();
    ready.wait();
    // A new thread, because this one may already have a slot.
    let results = std::thread::scope(|scope| {
        let apply = || {
            let swap = Command::CompareAndSwap {
                key: "a".into(),
                expected: Some("1".into()),
                value: "2".into(),
            };
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            runtime.block_on(sm.apply_chunk(&[entry(2, swap)]))
        };
        scope.spawn(apply).join().unwrap()
    });
    stop.wait();
    let failed: Vec<bool> = readers.into_iter().map(|r| r.join().unwrap()).collect();
    assert!(failed.contains(&true), "not all slots were used");

    assert!(results.unwrap()[0].succeeded);
    assert_eq!(sm.get(b"a").unwrap().unwrap(), "2");
}

/// A save that panicked may have lost writes. Saving a newer position would skip them for good.
#[tokio::test]
async fn test_panic_during_a_save_stops_the_node() {
    let dir = TempDir::new().unwrap();
    let sm = Arc::new(open(dir.path()).await);
    let other = sm.clone();
    let panicked = std::thread::spawn(move || {
        let _saving = other.writer.saving.lock();
        panic!("expected by this test");
    });
    assert!(panicked.join().is_err());

    assert!(sm.apply_chunk(&[put(1, "a", "1")]).await.is_err());
    assert!(sm.writer.save().is_err());
}

#[tokio::test]
async fn test_memory_is_limited_across_chunks() {
    const WRITES: u64 = 100;
    let dir = TempDir::new().unwrap();
    let sm = open_with_small_buffer(dir.path()).await;
    let value = "x".repeat(SMALL_BUFFER / 20);
    for index in 1..=WRITES {
        sm.apply_chunk(&[put(index, "a", &value)]).await.unwrap();
        let bytes = sm.reader.buffer().bytes();
        assert!(bytes <= SMALL_BUFFER + value.len() + 1024, "{bytes}");
    }
    assert_eq!(sm.reader().len(), 1);
}
