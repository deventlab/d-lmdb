use std::collections::VecDeque;
use std::io;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::sync::RwLockReadGuard;
use std::sync::RwLockWriteGuard;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use d_engine::ApplyEntry;
use d_engine::ApplyResult;
use d_engine::BatchOp;
use d_engine::Command;
use d_engine::ScanResult;
use d_engine::StateMachine;
use d_engine::common::LogId;
use d_engine::server_storage::SnapshotMetadata;
use heed::CompactionOption;
use heed::Database;
use heed::Env;
use heed::EnvFlags;
use heed::EnvOpenOptions;
use heed::MdbError;
use heed::RoTxn;
use heed::types::Bytes as LmdbBytes;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::config::DLmdbConfig;
use crate::config::LMDB_MAX_KEY_BYTES;
use crate::state_machine::kv_table::DB_KV;
use crate::state_machine::kv_table::KvTable;
use crate::state_machine::write_buffer::Batch;
use crate::state_machine::write_buffer::Change;
use crate::state_machine::write_buffer::Write;
use crate::state_machine::write_buffer::WriteBuffer;

mod kv_table;
mod value;
mod write_buffer;

pub(crate) use value::Value;

const DB_META: &str = "meta";

const META_FORMAT: &str = "format";
const META_LAST_APPLIED_INDEX: &str = "last_applied_index";
const META_LAST_APPLIED_TERM: &str = "last_applied_term";

/// The storage format this version writes. Add 1 when the format of the stored data, or of the
/// values in the Raft log, changes. Older versions then refuse to open the data.
const FORMAT: u64 = 1;

/// Reads the data directly, without going through d-engine: LMDB plus the writes that are not saved
/// there yet. `DLmdb` keeps one, taken from the state machine before the engine owns it; a clone
/// opens no new file, it shares the `Env`.
#[derive(Debug, Clone)]
pub(crate) struct LmdbReader {
    env: Env,
    kv_db: Database<LmdbBytes, LmdbBytes>,
    meta_db: Database<heed::types::Str, LmdbBytes>,
    buffer: Arc<RwLock<WriteBuffer>>,
    /// Lets `get` skip the lock when everything is in LMDB. Changed only under the `buffer` lock.
    has_buffered: Arc<AtomicBool>,
}

/// Saves applied writes to LMDB. The only place that writes to it, besides a snapshot install.
#[derive(Debug)]
struct Saver {
    reader: LmdbReader,
    kv: KvTable,
    /// Only one save at a time. Lock it before `buffer`.
    saving: Mutex<()>,
    /// How long the background thread collects writes before a save.
    interval: Duration,
}

impl Saver {
    /// Returns when every write applied before this call is on disk.
    fn save(&self) -> io::Result<()> {
        let _saving = self.saving.lock().map_err(|_| unfinished_save())?;
        let Some(batch) = self.reader.buffer_mut().take() else {
            return Ok(());
        };
        let result = self.write(&batch).map_err(lmdb_err);
        let mut buffer = self.reader.buffer_mut();
        match &result {
            Ok(()) => {
                buffer.mark_saved(batch);
                self.reader.has_buffered.store(!buffer.is_empty(), Ordering::SeqCst);
            }
            Err(e) => buffer.put_back(batch, e.to_string()),
        }
        result
    }

    /// Data and position are in one transaction, so after a crash the position is exactly the last
    /// entry whose effects are in the database.
    fn write(
        &self,
        batch: &Batch,
    ) -> heed::Result<()> {
        let mut wtxn = self.reader.env.write_txn()?;
        for write in &batch.writes {
            if let Some(written_at) = write.written_at {
                self.kv.remove_expired(&mut wtxn, written_at)?;
            }
            for (key, value) in &write.changes {
                match value {
                    Some(value) => self.kv.put(&mut wtxn, key, value)?,
                    None => self.kv.delete(&mut wtxn, key)?,
                }
            }
        }
        let LogId { index, term } = batch.position;
        let meta_db = self.reader.meta_db;
        meta_db.put(&mut wtxn, META_LAST_APPLIED_INDEX, &index.to_le_bytes())?;
        meta_db.put(&mut wtxn, META_LAST_APPLIED_TERM, &term.to_le_bytes())?;
        wtxn.commit()
    }

    /// Runs on its own thread until the state machine is dropped.
    fn run(
        &self,
        wake: mpsc::Receiver<()>,
    ) {
        while wake.recv().is_ok() {
            // Collect more writes, so that they share one disk flush.
            if !self.reader.buffer().is_large()
                && wake.recv_timeout(self.interval) == Err(mpsc::RecvTimeoutError::Disconnected)
            {
                return;
            }
            if let Err(e) = self.save() {
                error!("Could not save applied writes to LMDB: {e}");
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct LmdbStateMachine {
    reader: LmdbReader,
    saver: Arc<Saver>,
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
        let saver = Arc::new(Saver {
            reader: reader.clone(),
            kv,
            saving: Mutex::default(),
            interval: config.save_interval,
        });
        let (wake, woken) = mpsc::channel();
        let thread = std::thread::Builder::new().name("d-lmdb-save".into()).spawn({
            let saver = saver.clone();
            move || saver.run(woken)
        })?;

        Ok(Self {
            reader,
            saver,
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

    pub(crate) fn update_last_applied(
        &self,
        last_applied: LogId,
    ) {
        self.last_applied_index.store(last_applied.index, Ordering::SeqCst);
        self.last_applied_term.store(last_applied.term, Ordering::SeqCst);
    }
}

impl LmdbStateMachine {
    /// Returns `false` if a compare-and-swap did not match.
    ///
    /// The result may depend only on the stored data and the entry, never on the clock of this
    /// node or on what is already saved. Otherwise the nodes would store different data.
    fn apply_command<'a>(
        &'a self,
        mut buffer: RwLockWriteGuard<'a, WriteBuffer>,
        position: LogId,
        command: &Command,
    ) -> io::Result<(bool, RwLockWriteGuard<'a, WriteBuffer>)> {
        let written_at = write_time(command);
        let applied = match command {
            Command::CompareAndSwap { key, expected, .. } => {
                let mut stored = self.reader.get_to_apply(&buffer, key)?;
                if stored.as_deref().is_some_and(|v| buffer.removal_matters(v, written_at)) {
                    buffer = self.save_within_chunk(buffer)?;
                    stored = self.reader.get_to_apply(&buffer, key)?;
                }
                swap_matches(stored.as_deref(), expected.as_deref(), written_at)
            }
            _ => true,
        };
        let changes = if applied {
            changes(command)
        } else {
            Vec::new()
        };
        self.add_to_buffer(
            &mut buffer,
            position,
            Write {
                written_at,
                changes,
            },
        );
        Ok((applied, buffer))
    }

    /// Saves in the middle of a chunk. This releases the lock, so a reader can see the entries
    /// applied so far. That is also a correct state.
    fn save_within_chunk<'a>(
        &'a self,
        buffer: RwLockWriteGuard<'a, WriteBuffer>,
    ) -> io::Result<RwLockWriteGuard<'a, WriteBuffer>> {
        // Before the lock is released: a snapshot must not be newer than `last_applied`.
        self.update_last_applied(buffer.position());
        drop(buffer);
        self.saver.save()?;
        Ok(self.reader.buffer_mut())
    }

    fn add_to_buffer(
        &self,
        buffer: &mut WriteBuffer,
        position: LogId,
        write: Write,
    ) {
        self.reader.has_buffered.store(true, Ordering::SeqCst);
        if buffer.add(position, write)
            && let Some(wake) = &self.wake
        {
            // Fails only if the thread has ended. Then the limit, `close` or drop starts a save.
            let _ = wake.send(());
        }
    }

    /// Opens a snapshot directory read-only and without a lock file, runs `f`, and closes the env
    /// on every path. heed keeps every opened env in a process-wide registry, so dropping the
    /// handle does not close it: the file and its memory map would stay open until the process
    /// exits, even after the directory is deleted (#20).
    fn with_snapshot_env<T>(
        snapshot_dir: &std::path::Path,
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
        snapshot_dir: &std::path::Path,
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
        snapshot_path: std::path::PathBuf,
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

/// Whether LMDB can apply this command. If not, every node skips it; stopping would repeat after
/// each restart.
///
/// Do not use `max_key_bytes` here: it can differ between nodes, and then their data would too.
fn has_valid_keys(command: &Command) -> bool {
    let can_write = |key: &[u8]| (1..=LMDB_MAX_KEY_BYTES).contains(&key.len());
    // LMDB accepts deleting a key that is too long; it just finds nothing.
    let can_delete = |key: &[u8]| !key.is_empty();
    match command {
        Command::Insert { key, .. } | Command::CompareAndSwap { key, .. } => can_write(key),
        Command::Delete { key } => can_delete(key),
        Command::Batch { ops } => ops.iter().all(|op| match op {
            BatchOp::Insert { key, .. } => can_write(key),
            BatchOp::Delete { key } => can_delete(key),
        }),
        Command::Noop => true,
    }
}

/// When the leader received this write. Deletes carry no time.
fn write_time(command: &Command) -> Option<u64> {
    match command {
        Command::Insert { value, .. } | Command::CompareAndSwap { value, .. } => {
            Value::split_write_time(value).0
        }
        Command::Batch { ops } => ops.iter().find_map(|op| match op {
            BatchOp::Insert { value, .. } => Value::split_write_time(value).0,
            BatchOp::Delete { .. } => None,
        }),
        Command::Delete { .. } | Command::Noop => None,
    }
}

/// What the command stores and deletes. The values are stored without the write time.
fn changes(command: &Command) -> Vec<Change> {
    let put = |key: &Bytes, value: &Bytes| {
        let stored = value.slice_ref(Value::split_write_time(value).1);
        (key.clone(), Some(stored))
    };
    match command {
        Command::Insert { key, value } | Command::CompareAndSwap { key, value, .. } => {
            vec![put(key, value)]
        }
        Command::Delete { key } => vec![(key.clone(), None)],
        Command::Batch { ops } => ops
            .iter()
            .map(|op| match op {
                BatchOp::Insert { key, value } => put(key, value),
                BatchOp::Delete { key } => (key.clone(), None),
            })
            .collect(),
        Command::Noop => Vec::new(),
    }
}

/// Compares the values the caller sees: an expired key does not exist, and the expiry time is not
/// part of the value. Entries without a write time are compared byte for byte.
fn swap_matches(
    stored: Option<&[u8]>,
    expected: Option<&[u8]>,
    written_at: Option<u64>,
) -> bool {
    let Some(written_at) = written_at else {
        return stored == expected;
    };
    let visible = |encoded| match Value::decode(encoded) {
        Ok(Value::Ttl { expires_at, .. }) if expires_at <= written_at => None,
        Ok(Value::Raw(payload) | Value::Ttl { payload, .. }) => Some(payload),
        Err(()) => Some(encoded),
    };
    stored.and_then(visible) == expected.and_then(visible)
}

impl Drop for LmdbStateMachine {
    fn drop(&mut self) {
        self.wake = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        if let Err(e) = self.saver.save() {
            error!("Could not save applied writes to LMDB on drop: {e}");
        }
    }
}

impl LmdbReader {
    fn buffer(&self) -> RwLockReadGuard<'_, WriteBuffer> {
        self.buffer.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn buffer_mut(&self) -> RwLockWriteGuard<'_, WriteBuffer> {
        self.buffer.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Both parts of the data at one moment. The transaction must start under the lock: a write
    /// leaves `buffer` only after it is in LMDB, so it is always in at least one of them.
    fn view(&self) -> io::Result<(RwLockReadGuard<'_, WriteBuffer>, RoTxn<'_>)> {
        let buffer = self.buffer();
        let rtxn = self.read_txn()?;
        Ok((buffer, rtxn))
    }

    fn read_txn(&self) -> io::Result<RoTxn<'_>> {
        self.env.read_txn().map_err(lmdb_err)
    }

    fn get_in(
        &self,
        buffer: &WriteBuffer,
        rtxn: &RoTxn,
        key: &[u8],
    ) -> io::Result<Option<Bytes>> {
        if let Some(value) = buffer.get(key) {
            return Ok(value.clone());
        }
        self.get_saved(rtxn, key)
    }

    /// Like `get_in`, but also works when reading threads use all reader slots of LMDB. An error
    /// while applying would stop the node.
    fn get_to_apply(
        &self,
        buffer: &WriteBuffer,
        key: &[u8],
    ) -> io::Result<Option<Bytes>> {
        match self.env.read_txn() {
            // A write transaction needs no slot, but it waits for a running save.
            Err(heed::Error::Mdb(MdbError::ReadersFull)) => {
                let wtxn = self.env.write_txn().map_err(lmdb_err)?;
                self.get_in(buffer, &wtxn, key)
            }
            rtxn => self.get_in(buffer, &rtxn.map_err(lmdb_err)?, key),
        }
    }

    fn get_saved(
        &self,
        rtxn: &RoTxn,
        key: &[u8],
    ) -> io::Result<Option<Bytes>> {
        let value = self.kv_db.get(rtxn, key).map_err(lmdb_err)?;
        Ok(value.map(Bytes::copy_from_slice))
    }

    /// Number of keys.
    pub(crate) fn len(&self) -> usize {
        self.count().unwrap_or(0)
    }

    fn count(&self) -> io::Result<usize> {
        let (buffer, rtxn) = self.view()?;
        let mut count = self.kv_db.len(&rtxn).map_err(lmdb_err)? as usize;
        for (key, value) in buffer.range(Bound::Unbounded, None) {
            let saved = self.kv_db.get(&rtxn, key).map_err(lmdb_err)?.is_some();
            match (saved, value.is_some()) {
                (false, true) => count += 1,
                (true, false) => count -= 1,
                _ => {}
            }
        }
        Ok(count)
    }

    /// The position of the last applied entry, from the same moment as the data, so a scan never
    /// reports a position newer or older than the entries it returns.
    fn revision(
        &self,
        buffer: &WriteBuffer,
        rtxn: &RoTxn,
    ) -> io::Result<u64> {
        let saved = self
            .meta_db
            .get(rtxn, META_LAST_APPLIED_INDEX)
            .map_err(lmdb_err)?
            .map(u64_from_bytes)
            .unwrap_or(0);
        // After a restart or a snapshot install, the saved position is the newer one.
        Ok(saved.max(buffer.position().index))
    }

    pub(crate) fn get(
        &self,
        key: &[u8],
    ) -> io::Result<Option<Bytes>> {
        if !self.has_buffered.load(Ordering::SeqCst) {
            return self.get_saved(&self.read_txn()?, key);
        }
        let (buffer, rtxn) = self.view()?;
        self.get_in(&buffer, &rtxn, key)
    }

    /// Reads every key at one moment, so all values come from the same state.
    fn get_multi(
        &self,
        keys: &[Bytes],
    ) -> io::Result<Vec<Option<Bytes>>> {
        let (buffer, rtxn) = self.view()?;
        keys.iter().map(|k| self.get_in(&buffer, &rtxn, k)).collect()
    }

    /// Calls `f` for every key in `[start, end)`, in order, until it returns `false`. Returns the
    /// revision of the data.
    fn for_each(
        &self,
        start: Bound<&[u8]>,
        end: Option<&[u8]>,
        mut f: impl FnMut(&[u8], &[u8]) -> bool,
    ) -> io::Result<u64> {
        let (buffer, rtxn) = self.view()?;
        let revision = self.revision(&buffer, &rtxn)?;
        // Copied, so that a long scan does not block writes.
        let changed: Vec<Change> =
            buffer.range(start, end).map(|(k, v)| (k.clone(), v.clone())).collect();
        drop(buffer);
        let mut changed = changed.into_iter().peekable();

        let range = (start, Bound::Unbounded::<&[u8]>);
        for item in self.kv_db.range(&rtxn, &range).map_err(lmdb_err)? {
            let (key, value) = item.map_err(lmdb_err)?;
            if end.is_some_and(|end| key >= end) {
                break;
            }
            while let Some((k, v)) = changed.next_if(|(k, _)| k.as_ref() < key) {
                if let Some(v) = v
                    && !f(&k, &v)
                {
                    return Ok(revision);
                }
            }
            let go_on = match changed.next_if(|(k, _)| k.as_ref() == key) {
                Some((_, Some(newer))) => f(key, &newer),
                Some((_, None)) => true,
                None => f(key, value),
            };
            if !go_on {
                return Ok(revision);
            }
        }
        for (k, v) in changed {
            if let Some(v) = v
                && !f(&k, &v)
            {
                break;
            }
        }
        Ok(revision)
    }

    /// LMDB rejects a zero-length key as a range bound (MDB_BAD_VALSIZE). Every
    /// scan method that takes a caller-supplied start/prefix must guard on it
    /// before touching `kv_db` — this is the single place that constructs the
    /// "matched nothing" result, so no call site duplicates the ScanResult shape.
    /// `scan_all` is exempt: it never constructs a start key at all (`Bound::Unbounded`).
    fn empty_key_guard(&self) -> io::Result<ScanResult> {
        let (buffer, rtxn) = self.view()?;
        Ok(ScanResult {
            entries: vec![],
            revision: self.revision(&buffer, &rtxn)?,
        })
    }

    /// Every forward scan goes through here.
    ///
    /// Does not know or care what TTL/wire-tagging means — `filter` is a black box
    /// supplied by the caller (`db.rs`): `None` means "every entry counts, return it
    /// verbatim" (this is what the generic `StateMachine` conformance suite exercises,
    /// since it never passes a filter); `Some(f)` means "call `f(raw_value)` for each
    /// candidate — `None` back means discard without counting, `Some(payload)` means
    /// count it and return `payload`". Deciding validity and producing the final
    /// value happen in the same call, so a `limit` of N always yields exactly N
    /// entries when N are available, in a single pass — no post-hoc filtering that
    /// could under-deliver.
    fn scan_range_core<F>(
        &self,
        start: std::ops::Bound<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
        filter: Option<F>,
    ) -> io::Result<ScanResult>
    where
        F: Fn(&[u8]) -> Option<Vec<u8>>,
    {
        let cap = limit.unwrap_or(usize::MAX);
        let mut entries = Vec::new();
        let revision = self.for_each(start, end, |k, v| {
            if entries.len() >= cap {
                return false;
            }
            let value = match &filter {
                Some(f) => f(v).map(Bytes::from),
                None => Some(Bytes::copy_from_slice(v)),
            };
            if let Some(value) = value {
                entries.push((Bytes::copy_from_slice(k), value));
            }
            entries.len() < cap
        })?;

        Ok(ScanResult { entries, revision })
    }

    /// Scan keys in `[start, end)`, returning at most `limit` entries.
    pub(crate) fn scan_range<F>(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        filter: Option<F>,
    ) -> io::Result<ScanResult>
    where
        F: Fn(&[u8]) -> Option<Vec<u8>>,
    {
        if start.is_empty() {
            return self.empty_key_guard();
        }

        self.scan_range_core(Bound::Included(start), end, limit, filter)
    }

    /// Scan all keys, returning at most `limit` entries.
    pub(crate) fn scan_all<F>(
        &self,
        limit: Option<usize>,
        filter: Option<F>,
    ) -> io::Result<ScanResult>
    where
        F: Fn(&[u8]) -> Option<Vec<u8>>,
    {
        self.scan_range_core(Bound::Unbounded, None, limit, filter)
    }

    /// Scan keys sharing `prefix`, optionally starting after `after` (exclusive) for pagination.
    pub(crate) fn scan_prefix_bounded<F>(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: Option<usize>,
        filter: Option<F>,
    ) -> io::Result<ScanResult>
    where
        F: Fn(&[u8]) -> Option<Vec<u8>>,
    {
        if prefix.is_empty() {
            return self.empty_key_guard();
        }

        let end = next_prefix(prefix);
        let start = match after {
            Some(a) => Bound::Excluded(a),
            None => Bound::Included(prefix),
        };
        self.scan_range_core(start, end.as_deref(), limit, filter)
    }

    /// Scan keys in `[start, end)` in descending order, returning at most `limit` entries.
    ///
    /// Scans forward with a sliding window of size `limit`, so memory usage is
    /// O(limit), not O(range size). Full range is always traversed on disk.
    pub(crate) fn scan_range_rev<F>(
        &self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        filter: Option<F>,
    ) -> io::Result<ScanResult>
    where
        F: Fn(&[u8]) -> Option<Vec<u8>>,
    {
        if start.is_empty() {
            return self.empty_key_guard();
        }

        let cap = limit.unwrap_or(usize::MAX);
        let mut window: VecDeque<(Bytes, Bytes)> = VecDeque::new();
        let revision = self.for_each(Bound::Included(start), Some(end), |k, v| {
            let candidate = match &filter {
                Some(f) => f(v),
                None => Some(v.to_vec()),
            };
            if let Some(payload) = candidate {
                if window.len() >= cap {
                    window.pop_front();
                }
                window.push_back((Bytes::copy_from_slice(k), Bytes::from(payload)));
            }
            true
        })?;

        let entries: Vec<_> = window.into_iter().rev().collect();
        Ok(ScanResult { entries, revision })
    }
}

#[async_trait]
impl StateMachine for LmdbStateMachine {
    fn close(&self) -> io::Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.saver.save()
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
        if self.saver.saving.is_poisoned() {
            return Err(unfinished_save());
        }
        // Locked for the whole chunk, so a reader sees all of it or nothing. The exception is
        // `save_within_chunk`.
        let mut buffer = self.reader.buffer_mut();
        if let Some(error) = buffer.failure() {
            return Err(io::Error::other(error.to_owned()));
        }

        let mut results = Vec::with_capacity(chunk.len());
        for entry in chunk {
            // Checked for every entry: a chunk has no size limit.
            if buffer.is_full() {
                buffer = self.save_within_chunk(buffer)?;
            }
            let position = LogId {
                index: entry.index,
                term: entry.term,
            };
            let applied;
            if has_valid_keys(&entry.command) {
                (applied, buffer) = self.apply_command(buffer, position, &entry.command)?;
            } else {
                warn!(index = entry.index, "Skipped an entry with an invalid key");
                let nothing = Write {
                    written_at: None,
                    changes: Vec::new(),
                };
                self.add_to_buffer(&mut buffer, position, nothing);
                applied = false;
            }
            results.push(if applied {
                ApplyResult::success(entry.index)
            } else {
                ApplyResult::failure(entry.index)
            });
        }
        if !chunk.is_empty() {
            self.update_last_applied(buffer.position());
        }
        Ok(results)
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
        snapshot_path: std::path::PathBuf,
    ) -> io::Result<()> {
        let result = tokio::task::spawn_blocking({
            let saver = self.saver.clone();
            let env = self.reader.env.clone();
            let kv = self.saver.kv;
            let meta_db = self.reader.meta_db;
            let map_size = self.map_size;
            let metadata = metadata.clone();
            move || {
                // Otherwise a read would mix the snapshot with older unsaved writes.
                saver.save()?;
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

    async fn generate_snapshot_data(
        &self,
        new_snapshot_dir: std::path::PathBuf,
    ) -> io::Result<LogId> {
        tokio::fs::create_dir_all(&new_snapshot_dir).await?;

        let saver = self.saver.clone();
        let env = self.reader.env.clone();
        let map_size = self.map_size;
        let snapshot_dir = new_snapshot_dir.clone();
        // `apply_chunk` keeps running during the copy, so the position is read from the copy
        // itself: it was committed in the same transaction as the data the copy holds.
        let position = tokio::task::spawn_blocking(move || {
            // The engine deletes old log entries after a snapshot, so what they wrote must be on
            // disk first.
            saver.save()?;
            env.copy_to_file(snapshot_dir.join("data.mdb"), CompactionOption::Enabled)
                .map_err(io::Error::other)?;
            Self::read_snapshot_position(&snapshot_dir, map_size)
        })
        .await
        .map_err(io::Error::other)??;

        info!(?new_snapshot_dir, "Snapshot generated");
        Ok(position)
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

// ---- helpers ----------------------------------------------------------------

/// A save that panicked may have lost writes. Saving a newer position would skip them for good.
fn unfinished_save() -> io::Error {
    io::Error::other("saving applied writes did not finish")
}

fn lmdb_err(e: heed::Error) -> io::Error {
    io::Error::other(e)
}
fn u64_from_bytes(b: &[u8]) -> u64 {
    let arr: [u8; 8] = b.try_into().unwrap_or([0u8; 8]);
    u64::from_le_bytes(arr)
}

/// Returns the lexicographic successor of `prefix` (the smallest byte string > prefix
/// that is not a prefix of prefix), or None if prefix ends with 0xFF bytes.
fn next_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut next = prefix.to_vec();
    loop {
        match next.last_mut() {
            None => return None,
            Some(b) if *b < 0xFF => {
                *b += 1;
                return Some(next);
            }
            Some(_) => {
                next.pop();
            }
        }
    }
}

#[cfg(test)]
#[path = "state_machine_test.rs"]
mod state_machine_test;

#[cfg(test)]
#[path = "writer_test.rs"]
mod writer_test;
