use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use bytes::Bytes;
use d_engine::Error as EngineError;
use d_engine::StorageEngine;
use d_engine::common::Entry;
use d_engine::common::EntryPayload;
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

async fn append(
    engine: &LmdbStorageEngine,
    index: u64,
) -> std::io::Result<()> {
    let entry = Entry {
        index,
        term: 1,
        payload: Some(EntryPayload::command(Bytes::from(vec![7u8; 64 * 1024]))),
    };
    engine.persist_entries(vec![entry]).await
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
