use std::io;
use std::ops::RangeInclusive;
use std::path::PathBuf;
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

const DB_LOG: &str = "log";
const DB_META: &str = "meta";

const KEY_HARD_STATE: &[u8] = b"hard_state";
const KEY_PURGE_BOUNDARY: &[u8] = b"purge_boundary";

const WAL_MAP_SIZE: usize = 128 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct LmdbStorageEngine {
    env: Env,
    log_db: Database<LmdbBytes, LmdbBytes>,
    meta_db: Database<LmdbBytes, LmdbBytes>,
    last_index: AtomicU64,
}

impl LmdbStorageEngine {
    pub(crate) fn new(raft_dir: PathBuf) -> io::Result<Self> {
        std::fs::create_dir_all(&raft_dir)?;

        let env = unsafe {
            EnvOpenOptions::new()
                .map_size(WAL_MAP_SIZE)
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
        })
    }
}

#[async_trait]
impl StorageEngine for LmdbStorageEngine {
    async fn persist_entries(
        &self,
        entries: Vec<Entry>,
    ) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }

        let mut max_index = 0u64;
        let mut wtxn = self.env.write_txn().map_err(io::Error::other)?;

        for entry in &entries {
            let key = entry.index.to_be_bytes();
            let value = entry.encode_to_vec();
            self.log_db.put(&mut wtxn, &key, &value).map_err(io::Error::other)?;
            max_index = max_index.max(entry.index);
        }

        wtxn.commit().map_err(io::Error::other)?;
        self.last_index.fetch_max(max_index, Ordering::SeqCst);
        Ok(())
    }

    fn get_entries(
        &self,
        range: RangeInclusive<u64>,
    ) -> io::Result<Vec<Entry>> {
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
        Ok(entries)
    }

    async fn purge(
        &self,
        cutoff_index: LogId,
    ) -> io::Result<()> {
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
        self.last_index.store(new_last, Ordering::SeqCst);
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
        // Nothing to do: every write above commits an LMDB transaction, and LMDB
        // syncs it to disk before the commit returns.
        Ok(())
    }
}

#[cfg(test)]
#[path = "storage_engine_test.rs"]
mod storage_engine_test;
