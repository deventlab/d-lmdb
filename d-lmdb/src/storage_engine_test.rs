use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use bytes::Bytes;
use d_engine::Error as EngineError;
use d_engine::StorageEngine;
use d_engine::common::Entry;
use d_engine::common::EntryPayload;
use d_engine::common::LogId;
use d_engine::state_machine_test::copy_storage_dir;
use d_engine::storage_engine_test::StorageEngineBuilder;
use d_engine::storage_engine_test::StorageEngineTestSuite;
use tempfile::TempDir;

use crate::storage_engine::LmdbStorageEngine;

const TEST_LOG_SIZE: usize = 128 * 1024 * 1024;

struct LmdbStorageEngineBuilder {
    temp_dir: TempDir,
    // Each build() gets its own directory, so it starts empty.
    builds: AtomicUsize,
}

impl LmdbStorageEngineBuilder {
    fn new() -> Self {
        Self {
            temp_dir: TempDir::new().expect("temp dir"),
            builds: AtomicUsize::new(0),
        }
    }

    fn current_dir(&self) -> PathBuf {
        let n = self.builds.load(Ordering::SeqCst);
        self.temp_dir.path().join(format!("raft-{n}"))
    }
}

#[async_trait]
impl StorageEngineBuilder for LmdbStorageEngineBuilder {
    type Engine = LmdbStorageEngine;

    async fn build(&self) -> Result<Arc<Self::Engine>, EngineError> {
        self.builds.fetch_add(1, Ordering::SeqCst);
        self.reopen().await
    }

    async fn reopen(&self) -> Result<Arc<Self::Engine>, EngineError> {
        Ok(Arc::new(LmdbStorageEngine::new(
            self.current_dir(),
            TEST_LOG_SIZE,
        )?))
    }

    async fn build_from_crash_image(&self) -> Result<Option<Arc<Self::Engine>>, EngineError> {
        let image = self.temp_dir.path().join(format!(
            "crash-image-{}",
            self.builds.load(Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&image);
        copy_storage_dir(&self.current_dir(), &image)?;
        Ok(Some(Arc::new(LmdbStorageEngine::new(
            image,
            TEST_LOG_SIZE,
        )?)))
    }

    async fn cleanup(&self) -> Result<(), EngineError> {
        Ok(())
    }
}

#[tokio::test]
async fn test_lmdb_storage_engine_suite() {
    let builder = LmdbStorageEngineBuilder::new();
    StorageEngineTestSuite::run_all_tests(builder)
        .await
        .expect("LmdbStorageEngine must pass all tests");
}

/// Saves one large entry to disk.
async fn append(
    engine: &LmdbStorageEngine,
    index: u64,
) -> std::io::Result<()> {
    let entry = Entry {
        index,
        term: 1,
        payload: Some(EntryPayload::command(Bytes::from(vec![7u8; 64 * 1024]))),
    };
    engine.persist_entries(vec![entry]).await?;
    engine.flush()
}

/// A full log rejects entries, also after a restart. Restarting with more space must accept entries
/// again and keep the earlier ones.
///
/// Each open uses a copy of the directory: LMDB does not open one directory twice in a process
/// with different sizes, and a copy is what a new process would see.
#[tokio::test]
async fn test_full_log_restarted_with_more_space_accepts_entries_again() {
    const MIB: usize = 1024 * 1024;
    let root = TempDir::new().expect("temp dir");
    let full = root.path().join("full");

    let engine = LmdbStorageEngine::new(full.clone(), MIB).unwrap();
    let mut last = 0;
    while append(&engine, last + 1).await.is_ok() {
        last += 1;
        assert!(last < 32, "a 1 MiB log must not hold 2 MiB");
    }
    assert!(last > 0);

    let same_size = root.path().join("same-size");
    copy_storage_dir(&full, &same_size).unwrap();
    let engine = LmdbStorageEngine::new(same_size, MIB).unwrap();
    assert!(append(&engine, last + 1).await.is_err());

    let more_space = root.path().join("more-space");
    copy_storage_dir(&full, &more_space).unwrap();
    let engine = LmdbStorageEngine::new(more_space, 16 * MIB).unwrap();
    append(&engine, last + 1).await.unwrap();
    assert_eq!(
        engine.get_entries(1..=last + 1).unwrap().len() as u64,
        last + 1
    );
}

fn open_log(dir: &TempDir) -> LmdbStorageEngine {
    LmdbStorageEngine::new(dir.path().join("raft"), TEST_LOG_SIZE).unwrap()
}

fn entries(
    range: std::ops::RangeInclusive<u64>,
    term: u64,
) -> Vec<Entry> {
    range
        .map(|index| Entry {
            index,
            term,
            payload: Some(EntryPayload::command(Bytes::from(index.to_string()))),
        })
        .collect()
}

/// (index, term) of every entry the log returns.
fn stored(engine: &LmdbStorageEngine) -> Vec<(u64, u64)> {
    engine
        .get_entries(0..=u64::MAX)
        .unwrap()
        .iter()
        .map(|e| (e.index, e.term))
        .collect()
}

/// (index, term) of every entry a new process would find after a crash.
fn stored_after_crash(dir: &TempDir) -> Vec<(u64, u64)> {
    let image = TempDir::new().unwrap();
    copy_storage_dir(&dir.path().join("raft"), image.path()).unwrap();
    stored(&LmdbStorageEngine::new(image.path().to_path_buf(), TEST_LOG_SIZE).unwrap())
}

fn with_term(
    range: std::ops::RangeInclusive<u64>,
    term: u64,
) -> Vec<(u64, u64)> {
    range.map(|index| (index, term)).collect()
}

/// LMDB waits for the disk on every commit, so the number of commits is the number of waits.
fn commits(engine: &LmdbStorageEngine) -> usize {
    engine.env.info().last_txn_id
}

#[tokio::test]
async fn test_many_appends_share_one_disk_flush() {
    let dir = TempDir::new().unwrap();
    let engine = open_log(&dir);
    let before = commits(&engine);

    for i in 1..=10 {
        engine.persist_entries(entries(i..=i, 1)).await.unwrap();
    }
    assert_eq!(
        commits(&engine),
        before,
        "an append must not wait for the disk"
    );

    engine.flush().unwrap();
    assert_eq!(commits(&engine), before + 1);
    assert_eq!(stored_after_crash(&dir), with_term(1..=10, 1));

    engine.flush().unwrap();
    assert_eq!(commits(&engine), before + 1, "nothing new to save");
}

#[tokio::test]
async fn test_entries_not_flushed_yet_are_readable() {
    let dir = TempDir::new().unwrap();
    let engine = open_log(&dir);
    engine.persist_entries(entries(1..=3, 1)).await.unwrap();
    engine.flush().unwrap();
    engine.persist_entries(entries(4..=6, 1)).await.unwrap();

    assert_eq!(engine.last_index(), 6);
    assert_eq!(stored(&engine), with_term(1..=6, 1));
    let middle: Vec<u64> = engine.get_entries(2..=5).unwrap().iter().map(|e| e.index).collect();
    assert_eq!(middle, [2, 3, 4, 5]);
}

/// The removed tail must not come back with the next flush.
#[tokio::test]
async fn test_truncate_removes_flushed_and_unflushed_entries() {
    for from in [3, 5, 6, 8] {
        let dir = TempDir::new().unwrap();
        let engine = open_log(&dir);
        engine.persist_entries(entries(1..=4, 1)).await.unwrap();
        engine.flush().unwrap();
        engine.persist_entries(entries(5..=7, 1)).await.unwrap();

        engine.truncate(from).await.unwrap();
        assert_eq!(engine.last_index(), from - 1);
        engine.persist_entries(entries(from..=9, 2)).await.unwrap();
        engine.flush().unwrap();

        let expected = [with_term(1..=from - 1, 1), with_term(from..=9, 2)].concat();
        assert_eq!(engine.last_index(), 9);
        assert_eq!(stored(&engine), expected, "truncate from {from}");
        assert_eq!(stored_after_crash(&dir), expected, "truncate from {from}");
    }
}

/// Purged entries must not come back with the next flush.
#[tokio::test]
async fn test_purge_removes_flushed_and_unflushed_entries() {
    for cutoff in [2, 4, 6, 7] {
        let dir = TempDir::new().unwrap();
        let engine = open_log(&dir);
        engine.persist_entries(entries(1..=4, 1)).await.unwrap();
        engine.flush().unwrap();
        engine.persist_entries(entries(5..=7, 1)).await.unwrap();

        let boundary = LogId {
            index: cutoff,
            term: 1,
        };
        engine.purge(boundary).await.unwrap();
        let expected = with_term(cutoff + 1..=7, 1);
        let last = if cutoff == 7 { 0 } else { 7 };
        assert_eq!(engine.last_index(), last);
        engine.flush().unwrap();

        assert_eq!(engine.last_index(), last);
        assert_eq!(engine.load_purge_boundary().unwrap(), Some(boundary));
        assert_eq!(stored(&engine), expected, "purge up to {cutoff}");
        assert_eq!(stored_after_crash(&dir), expected, "purge up to {cutoff}");
    }
}

/// Leaves LMDB no free space, so that the next change fails.
fn use_up_space(engine: &LmdbStorageEngine) {
    let rtxn = engine.env.read_txn().unwrap();
    let page_size = engine.log_db.stat(&rtxn).unwrap().page_size as usize;
    drop(rtxn);
    let pages = engine.env.info().last_page_number + 1;
    // SAFETY: no transaction is open.
    unsafe { engine.env.resize(pages * page_size).unwrap() };
}

/// Entries that a failed purge or truncate did not remove must stay, or the log would have a hole
/// after a restart.
#[tokio::test]
async fn test_failed_purge_or_truncate_leaves_no_hole_in_the_log() {
    for purge in [true, false] {
        let dir = TempDir::new().unwrap();
        let engine = open_log(&dir);
        engine.persist_entries(entries(1..=4, 1)).await.unwrap();
        engine.flush().unwrap();
        engine.persist_entries(entries(5..=8, 1)).await.unwrap();

        use_up_space(&engine);
        let result = if purge {
            engine.purge(LogId { index: 6, term: 1 }).await
        } else {
            engine.truncate(3).await
        };
        assert!(result.is_err());
        assert_eq!(engine.last_index(), 8);
        // SAFETY: no transaction is open.
        unsafe { engine.env.resize(TEST_LOG_SIZE).unwrap() };
        drop(engine);

        assert_eq!(
            stored_after_crash(&dir),
            with_term(1..=8, 1),
            "purge: {purge}"
        );
    }
}

/// A save that panicked may have lost entries, so nothing newer may be saved after it.
#[tokio::test]
async fn test_flush_after_a_panic_during_a_save_fails() {
    let dir = TempDir::new().unwrap();
    let engine = Arc::new(open_log(&dir));
    let other = engine.clone();
    let panicked = std::thread::spawn(move || {
        let _disk = other.disk_lock.lock();
        panic!("expected by this test");
    });
    assert!(panicked.join().is_err());

    engine.persist_entries(entries(1..=1, 1)).await.unwrap();
    assert!(engine.flush().is_err());
}

/// A later flush must not report success for entries an earlier one failed to save.
#[tokio::test]
async fn test_flush_after_a_failed_flush_fails_again() {
    const MIB: usize = 1024 * 1024;
    let dir = TempDir::new().unwrap();
    let engine = LmdbStorageEngine::new(dir.path().join("raft"), MIB).unwrap();
    let too_big = Entry {
        index: 1,
        term: 1,
        payload: Some(EntryPayload::command(Bytes::from(vec![7u8; 2 * MIB]))),
    };

    let _ = engine.persist_entries(vec![too_big]).await;
    assert!(engine.flush().is_err());
    assert!(engine.flush().is_err());
}

/// The engine flushes on another thread while it appends and truncates. When `flush` returns,
/// everything written before it must be on disk, also if the other thread was saving it.
#[tokio::test]
async fn test_flush_from_two_threads_keeps_the_log_correct() {
    let dir = TempDir::new().unwrap();
    let engine = Arc::new(open_log(&dir));
    let stop = Arc::new(AtomicBool::new(false));
    let flusher = std::thread::spawn({
        let (engine, stop) = (engine.clone(), stop.clone());
        move || {
            while !stop.load(Ordering::SeqCst) {
                engine.flush().unwrap();
            }
        }
    });

    let mut expected: Vec<(u64, u64)> = Vec::new();
    for round in 1..=100u64 {
        // Replace the last two entries, as a new leader would.
        let from = (expected.len() as u64).saturating_sub(1).max(1);
        engine.truncate(from).await.unwrap();
        expected.truncate(from as usize - 1);
        for index in from..from + 5 {
            engine.persist_entries(entries(index..=index, round)).await.unwrap();
            expected.push((index, round));
        }
        engine.flush().unwrap();

        let rtxn = engine.env.read_txn().unwrap();
        assert_eq!(
            engine.log_db.len(&rtxn).unwrap(),
            expected.len() as u64,
            "round {round}"
        );
    }
    stop.store(true, Ordering::SeqCst);
    flusher.join().unwrap();

    assert_eq!(stored(&engine), expected);
    assert_eq!(stored_after_crash(&dir), expected);
}
