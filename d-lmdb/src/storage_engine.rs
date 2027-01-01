use std::collections::BTreeMap;
use std::io;
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use d_engine::HardState;
use d_engine::StorageEngine;
use d_engine::common::Entry;
use d_engine::common::LogId;
use heed::Database;
use heed::Env;
use heed::EnvOpenOptions;
use heed::types::Bytes as LmdbBytes;
use prost::Message;
use tracing::error;

const DB_LOG: &str = "log";
const DB_META: &str = "meta";

const KEY_HARD_STATE: &[u8] = b"hard_state";
const KEY_PURGE_BOUNDARY: &[u8] = b"purge_boundary";

#[derive(Debug)]
pub(crate) struct LmdbStorageEngine {
    env: Env,
    log_db: Database<LmdbBytes, LmdbBytes>,
    meta_db: Database<LmdbBytes, LmdbBytes>,
    last_index: AtomicU64,
    /// Entries that are not on disk yet. `flush` saves them all in one commit.
    buffered: Mutex<BTreeMap<u64, Entry>>,
    /// Held while the stored log changes, so `flush` cannot bring back entries that `truncate` or
    /// `purge` removed. Lock it before `buffered`.
    disk_lock: Mutex<()>,
}

impl LmdbStorageEngine {
    pub(crate) fn new(
        raft_dir: PathBuf,
        map_size: usize,
    ) -> io::Result<Self> {
        std::fs::create_dir_all(&raft_dir)?;

        let env = unsafe {
            EnvOpenOptions::new()
                .map_size(map_size)
                .max_dbs(2)
                .open(&raft_dir)
                .map_err(io::Error::other)?
        };

        let (log_db, meta_db, last_index) = {
            let mut wtxn = env.write_txn().map_err(io::Error::other)?;
            let log_db: Database<LmdbBytes, LmdbBytes> =
                env.create_database(&mut wtxn, Some(DB_LOG)).map_err(io::Error::other)?;
            let meta_db: Database<LmdbBytes, LmdbBytes> =
                env.create_database(&mut wtxn, Some(DB_META)).map_err(io::Error::other)?;

            // Recover last_index by reading the last key in the log DB.
            let last_index = log_db
                .last(&wtxn)
                .map_err(io::Error::other)?
                .and_then(|(k, _)| {
                    let arr: [u8; 8] = k.try_into().ok()?;
                    Some(u64::from_be_bytes(arr))
                })
                .unwrap_or(0);

            wtxn.commit().map_err(io::Error::other)?;
            (log_db, meta_db, last_index)
        };

        Ok(Self {
            env,
            log_db,
            meta_db,
            last_index: AtomicU64::new(last_index),
            buffered: Mutex::default(),
            disk_lock: Mutex::default(),
        })
    }

    fn lock_disk(&self) -> io::Result<MutexGuard<'_, ()>> {
        self.disk_lock
            .lock()
            .map_err(|_| io::Error::other("a change of the Raft log did not finish"))
    }

    fn buffered(&self) -> MutexGuard<'_, BTreeMap<u64, Entry>> {
        // No code that holds this lock can leave the map half changed.
        self.buffered.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn save(
        &self,
        entries: &BTreeMap<u64, Entry>,
    ) -> io::Result<()> {
        let mut wtxn = self.env.write_txn().map_err(io::Error::other)?;
        for (index, entry) in entries {
            self.log_db
                .put(&mut wtxn, &index.to_be_bytes(), &entry.encode_to_vec())
                .map_err(io::Error::other)?;
        }
        wtxn.commit().map_err(io::Error::other)
    }
}

impl Drop for LmdbStorageEngine {
    /// A normal stop keeps every entry, also those the engine did not flush.
    fn drop(&mut self) {
        if let Err(e) = self.flush() {
            error!("Could not save the last Raft log entries: {e}");
        }
    }
}

#[async_trait]
impl StorageEngine for LmdbStorageEngine {
    async fn persist_entries(
        &self,
        entries: Vec<Entry>,
    ) -> io::Result<()> {
        let Some(max_index) = entries.iter().map(|e| e.index).max() else {
            return Ok(());
        };
        self.buffered().extend(entries.into_iter().map(|e| (e.index, e)));
        self.last_index.fetch_max(max_index, Ordering::SeqCst);
        Ok(())
    }

    fn get_entries(
        &self,
        range: RangeInclusive<u64>,
    ) -> io::Result<Vec<Entry>> {
        let _disk = self.lock_disk()?;
        let rtxn = self.env.read_txn().map_err(io::Error::other)?;

        let start = range.start().to_be_bytes();

        let scan_range = (
            std::ops::Bound::Included(start.as_slice()),
            std::ops::Bound::Unbounded,
        );

        let mut entries = Vec::new();
        for result in self.log_db.range(&rtxn, &scan_range).map_err(io::Error::other)? {
            let (k, v) = result.map_err(io::Error::other)?;
            let arr: [u8; 8] = k.try_into().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid log key length")
            })?;
            let idx = u64::from_be_bytes(arr);
            if idx > *range.end() {
                break;
            }
            let entry =
                Entry::decode(v).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            entries.push(entry);
        }
        // The engine truncates before it replaces an entry, so unsaved entries always come after the
        // stored ones.
        entries.extend(self.buffered().range(range).map(|(_, e)| e.clone()));
        Ok(entries)
    }

    async fn purge(
        &self,
        cutoff_index: LogId,
    ) -> io::Result<()> {
        let _disk = self.lock_disk()?;
        // Compute end key: first key AFTER cutoff (exclusive upper bound).
        let start = 0u64.to_be_bytes();
        let end = cutoff_index.index.saturating_add(1).to_be_bytes();

        let mut wtxn = self.env.write_txn().map_err(io::Error::other)?;

        let del_range = (
            std::ops::Bound::Included(start.as_slice()),
            std::ops::Bound::Excluded(end.as_slice()),
        );
        self.log_db.delete_range(&mut wtxn, &del_range).map_err(io::Error::other)?;

        // Persist purge boundary for crash recovery (BufferedRaftLog reads this on restart).
        let encoded = cutoff_index.encode_to_vec();
        self.meta_db
            .put(&mut wtxn, KEY_PURGE_BOUNDARY, &encoded)
            .map_err(io::Error::other)?;

        wtxn.commit().map_err(io::Error::other)?;

        // Only after the commit: if it fails, these entries must still be saved later.
        self.buffered().retain(|index, _| *index > cutoff_index.index);

        // If that removed every entry, none is stored any more: report 0, as a restart would.
        // Only clear it while it is still covered by the cutoff, so a newer append is kept.
        let _ = self.last_index.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |last| {
            (last <= cutoff_index.index).then_some(0)
        });
        Ok(())
    }

    async fn truncate(
        &self,
        from_index: u64,
    ) -> io::Result<()> {
        let _disk = self.lock_disk()?;
        let start = from_index.to_be_bytes();

        let mut wtxn = self.env.write_txn().map_err(io::Error::other)?;

        let del_range = (
            std::ops::Bound::Included(start.as_slice()),
            std::ops::Bound::Unbounded,
        );
        self.log_db.delete_range(&mut wtxn, &del_range).map_err(io::Error::other)?;

        // Recompute last_index from the new tail.
        let new_last = self
            .log_db
            .last(&wtxn)
            .map_err(io::Error::other)?
            .and_then(|(k, _)| {
                let arr: [u8; 8] = k.try_into().ok()?;
                Some(u64::from_be_bytes(arr))
            })
            .unwrap_or(0);

        wtxn.commit().map_err(io::Error::other)?;
        // Only after the commit, as in `purge`.
        let mut buffered = self.buffered();
        buffered.retain(|index, _| *index < from_index);
        let last_buffered = buffered.keys().next_back().copied();
        self.last_index.store(last_buffered.unwrap_or(new_last), Ordering::SeqCst);
        Ok(())
    }

    fn last_index(&self) -> u64 {
        self.last_index.load(Ordering::SeqCst)
    }

    fn load_purge_boundary(&self) -> io::Result<Option<LogId>> {
        let rtxn = self.env.read_txn().map_err(io::Error::other)?;
        match self.meta_db.get(&rtxn, KEY_PURGE_BOUNDARY).map_err(io::Error::other)? {
            Some(bytes) => LogId::decode(bytes)
                .map(Some)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
            None => Ok(None),
        }
    }

    fn save_hard_state(
        &self,
        state: &HardState,
    ) -> io::Result<()> {
        let serialized = state.encode_to_vec();
        let mut wtxn = self.env.write_txn().map_err(io::Error::other)?;
        self.meta_db
            .put(&mut wtxn, KEY_HARD_STATE, &serialized)
            .map_err(io::Error::other)?;
        wtxn.commit().map_err(io::Error::other)?;
        Ok(())
    }

    fn load_hard_state(&self) -> io::Result<Option<HardState>> {
        let rtxn = self.env.read_txn().map_err(io::Error::other)?;
        match self.meta_db.get(&rtxn, KEY_HARD_STATE).map_err(io::Error::other)? {
            Some(bytes) => {
                let state = HardState::decode(bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                Ok(Some(state))
            }
            None => Ok(None),
        }
    }

    fn flush(&self) -> io::Result<()> {
        // Taken first: if another thread is saving entries, wait until they are on disk.
        let _disk = self.lock_disk()?;
        let mut entries = std::mem::take(&mut *self.buffered());
        if entries.is_empty() {
            return Ok(());
        }

        // LMDB waits for the disk before the commit returns.
        let result = self.save(&entries);
        if result.is_err() {
            // Keep them, so the next flush does not report them as saved.
            let mut buffered = self.buffered();
            entries.append(&mut buffered);
            *buffered = entries;
        }
        result
    }
}

#[cfg(test)]
#[path = "storage_engine_test.rs"]
mod storage_engine_test;
