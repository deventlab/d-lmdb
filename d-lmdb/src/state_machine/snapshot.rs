//! Exports and installs snapshots.

use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use d_engine::common::LogId;
use d_engine::server_storage::SnapshotMetadata;
use heed::CompactionOption;
use heed::Database;
use heed::Env;
use heed::EnvFlags;
use heed::EnvOpenOptions;
use heed::RoTxn;
use heed::types::Bytes as LmdbBytes;
use tracing::info;

use crate::state_machine::DB_META;
use crate::state_machine::LmdbStateMachine;
use crate::state_machine::META_LAST_APPLIED_INDEX;
use crate::state_machine::META_LAST_APPLIED_TERM;
use crate::state_machine::check_format;
use crate::state_machine::kv_table::DB_KV;
use crate::state_machine::kv_table::KvTable;
use crate::state_machine::u64_from_bytes;

impl LmdbStateMachine {
    pub(super) async fn export_snapshot(
        &self,
        new_snapshot_dir: PathBuf,
    ) -> io::Result<LogId> {
        tokio::fs::create_dir_all(&new_snapshot_dir).await?;

        let writer = self.writer.clone();
        let env = self.reader.env.clone();
        let map_size = self.map_size;
        let snapshot_dir = new_snapshot_dir.clone();
        // `apply_chunk` keeps running during the copy, so the position is read from the copy
        // itself: it was committed in the same transaction as the data the copy holds.
        let position = tokio::task::spawn_blocking(move || {
            // The engine deletes old log entries after a snapshot, so what they wrote must be on
            // disk first.
            writer.save()?;
            env.copy_to_file(snapshot_dir.join("data.mdb"), CompactionOption::Enabled)
                .map_err(io::Error::other)?;
            Self::read_snapshot_position(&snapshot_dir, map_size)
        })
        .await
        .map_err(io::Error::other)??;

        info!(?new_snapshot_dir, "Snapshot generated");
        Ok(position)
    }

    pub(super) async fn install_snapshot(
        &self,
        metadata: &SnapshotMetadata,
        snapshot_path: PathBuf,
    ) -> io::Result<()> {
        let result = tokio::task::spawn_blocking({
            let writer = self.writer.clone();
            let env = self.reader.env.clone();
            let kv = self.writer.kv;
            let meta_db = self.reader.meta_db;
            let map_size = self.map_size;
            let metadata = metadata.clone();
            move || {
                // Otherwise a read would mix the snapshot with older unsaved writes.
                writer.save()?;
                Self::restore_blocking(env, kv, meta_db, map_size, metadata, snapshot_path)
            }
        })
        .await
        .map_err(io::Error::other)?;

        // Update in-memory atomics after blocking I/O completes.
        if result.is_ok()
            && let Some(last) = metadata.last_included
        {
            self.last_applied_index.store(last.index, Ordering::SeqCst);
            self.last_applied_term.store(last.term, Ordering::SeqCst);
        }

        result
    }

    /// Opens a snapshot directory read-only and without a lock file, runs `f`, and closes the env
    /// on every path. heed keeps every opened env in a process-wide registry, so dropping the
    /// handle does not close it: the file and its memory map would stay open until the process
    /// exits, even after the directory is deleted (#20).
    fn with_snapshot_env<T>(
        snapshot_dir: &Path,
        map_size: usize,
        f: impl FnOnce(&Env) -> io::Result<T>,
    ) -> io::Result<T> {
        let snap_env = unsafe {
            EnvOpenOptions::new()
                .map_size(map_size)
                .max_dbs(3)
                .flags(EnvFlags::READ_ONLY | EnvFlags::NO_LOCK)
                .open(snapshot_dir)
                .map_err(io::Error::other)?
        };
        let result = f(&snap_env);
        snap_env.prepare_for_closing().wait();
        result
    }

    fn snapshot_meta(
        snap_env: &Env,
        rtxn: &RoTxn,
    ) -> io::Result<Database<heed::types::Str, LmdbBytes>> {
        snap_env
            .open_database(rtxn, Some(DB_META))
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("snapshot missing meta database"))
    }

    /// Reads the applied position stored in a copied database.
    fn read_snapshot_position(
        snapshot_dir: &Path,
        map_size: usize,
    ) -> io::Result<LogId> {
        Self::with_snapshot_env(snapshot_dir, map_size, |snap_env| {
            let rtxn = snap_env.read_txn().map_err(io::Error::other)?;
            let meta_db = Self::snapshot_meta(snap_env, &rtxn)?;
            let read = |key| -> io::Result<u64> {
                Ok(meta_db
                    .get(&rtxn, key)
                    .map_err(io::Error::other)?
                    .map(u64_from_bytes)
                    .unwrap_or(0))
            };
            Ok(LogId {
                index: read(META_LAST_APPLIED_INDEX)?,
                term: read(META_LAST_APPLIED_TERM)?,
            })
        })
    }

    // All blocking LMDB I/O for snapshot restore runs on tokio's blocking thread pool.
    // Takes owned/copied handles so it can be moved into spawn_blocking without borrowing self.
    fn restore_blocking(
        env: Env,
        kv: KvTable,
        meta_db: Database<heed::types::Str, LmdbBytes>,
        map_size: usize,
        metadata: SnapshotMetadata,
        snapshot_path: PathBuf,
    ) -> io::Result<()> {
        Self::with_snapshot_env(&snapshot_path, map_size, |snap_env| {
            let snap_rtxn = snap_env.read_txn().map_err(io::Error::other)?;
            check_format(Self::snapshot_meta(snap_env, &snap_rtxn)?, &snap_rtxn)
                .map_err(io::Error::other)?;
            let snap_kv: Database<LmdbBytes, LmdbBytes> = snap_env
                .open_database(&snap_rtxn, Some(DB_KV))
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("snapshot missing kv database"))?;

            // Clear current KV and copy from snapshot in a single write txn.
            let mut wtxn = env.write_txn().map_err(io::Error::other)?;
            kv.clear(&mut wtxn).map_err(io::Error::other)?;

            for item in snap_kv.iter(&snap_rtxn).map_err(io::Error::other)? {
                let (k, v) = item.map_err(io::Error::other)?;
                kv.put(&mut wtxn, k, v).map_err(io::Error::other)?;
            }

            // Persist last_applied inside the same write txn — atomic with the data restore.
            if let Some(last) = metadata.last_included {
                meta_db
                    .put(
                        &mut wtxn,
                        META_LAST_APPLIED_INDEX,
                        &last.index.to_le_bytes(),
                    )
                    .map_err(io::Error::other)?;
                meta_db
                    .put(&mut wtxn, META_LAST_APPLIED_TERM, &last.term.to_le_bytes())
                    .map_err(io::Error::other)?;
            }

            wtxn.commit().map_err(io::Error::other)
        })?;
        info!(?snapshot_path, "Snapshot applied");
        Ok(())
    }
}
