use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use d_engine::Error as EngineError;
use d_engine::state_machine_test::copy_storage_dir;
use d_engine::storage_engine_test::StorageEngineBuilder;
use d_engine::storage_engine_test::StorageEngineTestSuite;
use tempfile::TempDir;

use crate::storage_engine::LmdbStorageEngine;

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
        Ok(Arc::new(LmdbStorageEngine::new(self.current_dir())?))
    }

    async fn build_from_crash_image(&self) -> Result<Option<Arc<Self::Engine>>, EngineError> {
        let image = self.temp_dir.path().join(format!(
            "crash-image-{}",
            self.builds.load(Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&image);
        copy_storage_dir(&self.current_dir(), &image)?;
        Ok(Some(Arc::new(LmdbStorageEngine::new(image)?)))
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
