//! The state machine: applies log entries and stores the keys and values.
//!
//! [`apply`] puts a write into the [`WriteBuffer`]. [`LmdbWriter`] saves it to LMDB later.
//! [`LmdbReader`] reads from both.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::RwLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread::JoinHandle;

use async_trait::async_trait;
use bytes::Bytes;
use d_engine::ApplyEntry;
use d_engine::ApplyResult;
use d_engine::ScanResult;
use d_engine::StateMachine;
use d_engine::common::LogId;
use d_engine::server_storage::SnapshotMetadata;
use heed::Database;
use heed::EnvOpenOptions;
use heed::RoTxn;
use heed::types::Bytes as LmdbBytes;
use tracing::error;
use tracing::info;

use crate::config::DLmdbConfig;
use crate::state_machine::kv_table::KvTable;
use crate::state_machine::write_buffer::WriteBuffer;
use crate::state_machine::writer::LmdbWriter;

mod apply;
mod kv_table;
mod reader;
mod snapshot;
mod value;
mod write_buffer;
mod writer;

pub(crate) use reader::LmdbReader;
pub(crate) use value::Value;

const DB_META: &str = "meta";

const META_FORMAT: &str = "format";
const META_LAST_APPLIED_INDEX: &str = "last_applied_index";
const META_LAST_APPLIED_TERM: &str = "last_applied_term";

/// The storage format this version writes. Add 1 when the format of the stored data, or of the
/// values in the Raft log, changes. Older versions then refuse to open the data.
const FORMAT: u64 = 1;

#[derive(Debug)]
pub(crate) struct LmdbStateMachine {
    reader: LmdbReader,
    writer: Arc<LmdbWriter>,
    /// Wakes the background thread. Dropping it ends the thread.
    wake: Option<mpsc::Sender<()>>,
    thread: Option<JoinHandle<()>>,
    /// Set by `close()`. Once set, every read and write through the engine returns an error.
    closed: AtomicBool,

    last_applied_index: AtomicU64,
    last_applied_term: AtomicU64,

    map_size: usize,
}

impl LmdbStateMachine {
    fn ensure_serving(&self) -> io::Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(io::Error::other("state machine stopped"));
        }
        Ok(())
    }

    pub(crate) async fn new(
        data_dir: PathBuf,
        config: &DLmdbConfig,
    ) -> crate::Result<Self> {
        tokio::fs::create_dir_all(&data_dir).await?;

        let env = unsafe {
            EnvOpenOptions::new().map_size(config.map_size_gb).max_dbs(3).open(&data_dir)?
        };

        let (kv, meta_db, last_applied_index, last_applied_term) = {
            let mut wtxn = env.write_txn()?;
            let meta_db: Database<heed::types::Str, LmdbBytes> =
                env.create_database(&mut wtxn, Some(DB_META))?;
            check_format(meta_db, &wtxn)?;
            meta_db.put(&mut wtxn, META_FORMAT, &FORMAT.to_le_bytes())?;
            let kv = KvTable::open(&env, &mut wtxn)?;

            let index =
                meta_db.get(&wtxn, META_LAST_APPLIED_INDEX)?.map(u64_from_bytes).unwrap_or(0);
            let term = meta_db.get(&wtxn, META_LAST_APPLIED_TERM)?.map(u64_from_bytes).unwrap_or(0);

            wtxn.commit()?;
            (kv, meta_db, index, term)
        };

        info!(
            last_applied_index,
            last_applied_term,
            ?data_dir,
            "LmdbStateMachine opened"
        );

        let reader = LmdbReader {
            env,
            kv_db: kv.values(),
            meta_db,
            buffer: Arc::new(RwLock::new(WriteBuffer::new(config.max_write_buffer))),
            has_buffered: Arc::default(),
        };
        let writer = Arc::new(LmdbWriter {
            reader: reader.clone(),
            kv,
            saving: Mutex::default(),
            interval: config.save_interval,
        });
        let (wake, woken) = mpsc::channel();
        let thread = std::thread::Builder::new().name("d-lmdb-save".into()).spawn({
            let writer = writer.clone();
            move || writer.run(woken)
        })?;

        Ok(Self {
            reader,
            writer,
            wake: Some(wake),
            thread: Some(thread),
            closed: AtomicBool::new(false),
            last_applied_index: AtomicU64::new(last_applied_index),
            last_applied_term: AtomicU64::new(last_applied_term),
            map_size: config.map_size_gb,
        })
    }

    /// A reader on the same LMDB data, for local reads after the engine owns the state machine.
    pub(crate) fn reader(&self) -> LmdbReader {
        self.reader.clone()
    }

    fn update_last_applied(
        &self,
        last_applied: LogId,
    ) {
        self.last_applied_index.store(last_applied.index, Ordering::SeqCst);
        self.last_applied_term.store(last_applied.term, Ordering::SeqCst);
    }
}

/// Returns an error if a newer version wrote this data, or if the format number is damaged. Data from
/// v0.2.0 has no format number.
fn check_format(
    meta_db: Database<heed::types::Str, LmdbBytes>,
    txn: &RoTxn,
) -> crate::Result<()> {
    let Some(stored) = meta_db.get(txn, META_FORMAT)? else {
        return Ok(());
    };
    match stored.try_into().map(u64::from_le_bytes) {
        Ok(stored) if stored <= FORMAT => Ok(()),
        Ok(stored) => Err(crate::Error::Storage(format!(
            "the data has format {stored}, but this d-lmdb supports up to {FORMAT}; use a newer d-lmdb version"
        ))),
        Err(_) => Err(crate::Error::Storage(
            "the format number of the data is damaged".into(),
        )),
    }
}

impl Drop for LmdbStateMachine {
    fn drop(&mut self) {
        self.wake = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        if let Err(e) = self.writer.save() {
            error!("Could not save applied writes to LMDB on drop: {e}");
        }
    }
}

#[async_trait]
impl StateMachine for LmdbStateMachine {
    fn close(&self) -> io::Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.writer.save()
    }

    fn get(
        &self,
        key_buffer: &[u8],
    ) -> io::Result<Option<Bytes>> {
        self.ensure_serving()?;
        self.reader.get(key_buffer)
    }

    fn get_multi(
        &self,
        keys: &[Bytes],
    ) -> io::Result<Vec<Option<Bytes>>> {
        self.ensure_serving()?;
        self.reader.get_multi(keys)
    }

    async fn apply_chunk(
        &self,
        chunk: &[ApplyEntry],
    ) -> io::Result<Vec<ApplyResult>> {
        self.ensure_serving()?;
        self.apply(chunk)
    }

    fn last_applied(&self) -> LogId {
        LogId {
            index: self.last_applied_index.load(Ordering::SeqCst),
            term: self.last_applied_term.load(Ordering::SeqCst),
        }
    }

    async fn apply_snapshot_from_file(
        &self,
        metadata: &SnapshotMetadata,
        snapshot_path: PathBuf,
    ) -> io::Result<()> {
        self.install_snapshot(metadata, snapshot_path).await
    }

    async fn generate_snapshot_data(
        &self,
        new_snapshot_dir: PathBuf,
    ) -> io::Result<LogId> {
        self.export_snapshot(new_snapshot_dir).await
    }

    fn scan_prefix(
        &self,
        prefix: &[u8],
    ) -> io::Result<ScanResult> {
        // No filter: this is the generic StateMachine trait method that the
        // conformance test suite calls directly — must stay byte-transparent.
        self.ensure_serving()?;
        self.reader
            .scan_prefix_bounded(prefix, None, None, None::<fn(&[u8]) -> Option<Vec<u8>>>)
    }
}

fn lmdb_err(e: heed::Error) -> io::Error {
    io::Error::other(e)
}

fn u64_from_bytes(b: &[u8]) -> u64 {
    let arr: [u8; 8] = b.try_into().unwrap_or([0u8; 8]);
    u64::from_le_bytes(arr)
}

#[cfg(test)]
#[path = "state_machine_test.rs"]
mod state_machine_test;
