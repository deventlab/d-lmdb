use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::io;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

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
use heed::RoTxn;
use heed::RwTxn;
use heed::types::Bytes as LmdbBytes;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::config::DLmdbConfig;
use crate::config::LMDB_MAX_KEY_BYTES;
use crate::kv_table::DB_KV;
use crate::kv_table::KvTable;
use crate::wire::Value;

const DB_META: &str = "meta";

const META_FORMAT: &str = "format";
const META_LAST_APPLIED_INDEX: &str = "last_applied_index";
const META_LAST_APPLIED_TERM: &str = "last_applied_term";

/// The storage format this version writes. Add 1 when the format of the stored data, or of the
/// values in the Raft log, changes. Older versions then refuse to open the data.
const FORMAT: u64 = 1;

/// Reads the LMDB data directly, without going through d-engine. `DLmdb` keeps one, taken from
/// the state machine before the engine owns it; a clone opens no new file, it shares the `Env`.
#[derive(Debug, Clone)]
pub(crate) struct LmdbReader {
    env: Env,
    kv_db: Database<LmdbBytes, LmdbBytes>,
    meta_db: Database<heed::types::Str, LmdbBytes>,
}

#[derive(Debug)]
pub(crate) struct LmdbStateMachine {
    reader: LmdbReader,
    /// All changes to the data go through this table.
    kv: KvTable,
    /// Set by `close()`. Once set, every read and write through the engine returns an error.
    closed: AtomicBool,

    last_applied_index: AtomicU64,
    last_applied_term: AtomicU64,

    // In-memory term cache: log_index → term. Populated during apply_chunk.
    // Not persisted across restarts (reconstructed from Raft log on recovery).
    entry_terms: Mutex<BTreeMap<u64, u64>>,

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

        Ok(Self {
            reader: LmdbReader {
                env,
                kv_db: kv.values(),
                meta_db,
            },
            kv,
            closed: AtomicBool::new(false),
            last_applied_index: AtomicU64::new(last_applied_index),
            last_applied_term: AtomicU64::new(last_applied_term),
            entry_terms: Mutex::new(BTreeMap::new()),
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

    pub(crate) fn persist_last_applied(
        &self,
        last_applied: LogId,
    ) -> io::Result<()> {
        let mut wtxn = self.reader.env.write_txn().map_err(lmdb_err)?;
        self.reader
            .meta_db
            .put(
                &mut wtxn,
                META_LAST_APPLIED_INDEX,
                &last_applied.index.to_le_bytes(),
            )
            .map_err(lmdb_err)?;
        self.reader
            .meta_db
            .put(
                &mut wtxn,
                META_LAST_APPLIED_TERM,
                &last_applied.term.to_le_bytes(),
            )
            .map_err(lmdb_err)?;
        wtxn.commit().map_err(lmdb_err)?;
        self.update_last_applied(last_applied);
        Ok(())
    }
}

impl LmdbStateMachine {
    /// Returns `false` if a compare-and-swap did not match.
    ///
    /// The result may depend only on the stored data and the entry, never on the clock of this
    /// node. Otherwise the nodes would store different data.
    fn apply_command(
        &self,
        wtxn: &mut RwTxn,
        command: &Command,
    ) -> heed::Result<bool> {
        if let Some(written_at) = write_time(command) {
            self.kv.remove_expired(wtxn, written_at)?;
        }
        match command {
            Command::Insert { key, value } => {
                self.kv.put(wtxn, key, Value::split_write_time(value).1)?;
            }
            Command::Delete { key } => self.kv.delete(wtxn, key)?,
            Command::CompareAndSwap {
                key,
                expected,
                value,
            } => {
                let (written_at, value) = Value::split_write_time(value);
                if !swap_matches(self.kv.get(wtxn, key)?, expected.as_deref(), written_at) {
                    return Ok(false);
                }
                self.kv.put(wtxn, key, value)?;
            }
            Command::Batch { ops } => {
                for op in ops {
                    match op {
                        BatchOp::Insert { key, value } => {
                            self.kv.put(wtxn, key, Value::split_write_time(value).1)?;
                        }
                        BatchOp::Delete { key } => self.kv.delete(wtxn, key)?,
                    }
                }
            }
            Command::Noop => {}
        }
        Ok(true)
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
        let log_id = self.last_applied();
        if let Err(e) = self.persist_last_applied(log_id) {
            error!("LmdbStateMachine: failed to persist last_applied on drop: {e}");
        }
    }
}

impl LmdbReader {
    /// Number of keys.
    pub(crate) fn len(&self) -> usize {
        let rtxn = match self.env.read_txn() {
            Ok(t) => t,
            Err(_) => return 0,
        };
        self.kv_db.len(&rtxn).unwrap_or(0) as usize
    }

    /// The position of the last applied entry, read in the same transaction as the data, so a
    /// scan never reports a position newer or older than the entries it returns.
    fn revision(
        &self,
        rtxn: &RoTxn,
    ) -> io::Result<u64> {
        Ok(self
            .meta_db
            .get(rtxn, META_LAST_APPLIED_INDEX)
            .map_err(lmdb_err)?
            .map(u64_from_bytes)
            .unwrap_or(0))
    }

    pub(crate) fn get(
        &self,
        key: &[u8],
    ) -> io::Result<Option<Bytes>> {
        let rtxn = self.env.read_txn().map_err(lmdb_err)?;
        let value = self.kv_db.get(&rtxn, key).map_err(lmdb_err)?;
        Ok(value.map(Bytes::copy_from_slice))
    }

    /// Reads every key in one transaction, so all values come from the same state.
    fn get_multi(
        &self,
        keys: &[Bytes],
    ) -> io::Result<Vec<Option<Bytes>>> {
        let rtxn = self.env.read_txn().map_err(lmdb_err)?;
        keys.iter()
            .map(|k| {
                let value = self.kv_db.get(&rtxn, k).map_err(lmdb_err)?;
                Ok(value.map(Bytes::copy_from_slice))
            })
            .collect()
    }

    /// LMDB rejects a zero-length key as a range bound (MDB_BAD_VALSIZE). Every
    /// scan method that takes a caller-supplied start/prefix must guard on it
    /// before touching `kv_db` — this is the single place that constructs the
    /// "matched nothing" result, so no call site duplicates the ScanResult shape.
    /// `scan_all` is exempt: it never constructs a start key at all (`Bound::Unbounded`).
    fn empty_key_guard(&self) -> io::Result<ScanResult> {
        let rtxn = self.env.read_txn().map_err(lmdb_err)?;
        Ok(ScanResult {
            entries: vec![],
            revision: self.revision(&rtxn)?,
        })
    }

    /// Single point of contact with `kv_db.range()` for every forward scan variant.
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
        let rtxn = self.env.read_txn().map_err(lmdb_err)?;
        let revision = self.revision(&rtxn)?;
        let cap = limit.unwrap_or(usize::MAX);
        let mut entries = Vec::new();

        let range = (start, Bound::Unbounded::<&[u8]>);
        let iter = self.kv_db.range(&rtxn, &range).map_err(lmdb_err)?;

        for result in iter {
            if entries.len() >= cap {
                break;
            }
            let (k, v) = result.map_err(lmdb_err)?;
            if let Some(e) = end
                && k >= e
            {
                break;
            }
            match &filter {
                Some(f) => {
                    if let Some(payload) = f(v) {
                        entries.push((Bytes::copy_from_slice(k), Bytes::from(payload)));
                    }
                }
                None => {
                    entries.push((Bytes::copy_from_slice(k), Bytes::copy_from_slice(v)));
                }
            }
        }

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

        let rtxn = self.env.read_txn().map_err(lmdb_err)?;
        let revision = self.revision(&rtxn)?;
        let cap = limit.unwrap_or(usize::MAX);

        let range = (Bound::Included(start), Bound::Excluded(end));
        let iter = self.kv_db.range(&rtxn, &range).map_err(lmdb_err)?;

        let mut window: VecDeque<(Bytes, Bytes)> = VecDeque::new();
        for result in iter {
            let (k, v) = result.map_err(lmdb_err)?;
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
        }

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
        // Data and the applied position are committed together by each apply_chunk; writing the
        // position again here is harmless, then force the OS to flush everything.
        self.persist_last_applied(self.last_applied())?;
        self.reader.env.force_sync().map_err(io::Error::other)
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
        let mut wtxn = self.reader.env.write_txn().map_err(io::Error::other)?;
        let mut results = Vec::with_capacity(chunk.len());
        let mut highest: Option<LogId> = None;

        for entry in chunk {
            let applied = if has_valid_keys(&entry.command) {
                self.apply_command(&mut wtxn, &entry.command).map_err(lmdb_err)?
            } else {
                warn!(index = entry.index, "Skipped an entry with an invalid key");
                false
            };
            let result = if applied {
                ApplyResult::success(entry.index)
            } else {
                ApplyResult::failure(entry.index)
            };

            results.push(result);

            // Track term for this index (in-memory, not persisted across restarts).
            self.entry_terms
                .lock()
                .expect("entry_terms lock poisoned")
                .insert(entry.index, entry.term);

            highest = Some(LogId {
                index: entry.index,
                term: entry.term,
            });
        }

        // The position is committed in the same transaction as the data, so after a crash it is
        // exactly the last entry whose effects are in the database.
        if let Some(log_id) = highest {
            self.reader
                .meta_db
                .put(
                    &mut wtxn,
                    META_LAST_APPLIED_INDEX,
                    &log_id.index.to_le_bytes(),
                )
                .map_err(io::Error::other)?;
            self.reader
                .meta_db
                .put(
                    &mut wtxn,
                    META_LAST_APPLIED_TERM,
                    &log_id.term.to_le_bytes(),
                )
                .map_err(io::Error::other)?;
        }

        wtxn.commit().map_err(io::Error::other)?;

        if let Some(log_id) = highest {
            self.update_last_applied(log_id);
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
            let env = self.reader.env.clone();
            let kv = self.kv;
            let meta_db = self.reader.meta_db;
            let map_size = self.map_size;
            let metadata = metadata.clone();
            move || Self::restore_blocking(env, kv, meta_db, map_size, metadata, snapshot_path)
        })
        .await
        .map_err(io::Error::other)?;

        // Update in-memory atomics after blocking I/O completes.
        if result.is_ok() {
            if let Some(last) = metadata.last_included {
                self.last_applied_index.store(last.index, Ordering::SeqCst);
                self.last_applied_term.store(last.term, Ordering::SeqCst);
            }
            self.entry_terms.lock().expect("entry_terms poisoned").clear();
        }

        result
    }

    async fn generate_snapshot_data(
        &self,
        new_snapshot_dir: std::path::PathBuf,
    ) -> io::Result<LogId> {
        tokio::fs::create_dir_all(&new_snapshot_dir).await?;

        let env = self.reader.env.clone();
        let map_size = self.map_size;
        let snapshot_dir = new_snapshot_dir.clone();
        // `apply_chunk` keeps running during the copy, so the position is read from the copy
        // itself: it was committed in the same transaction as the data the copy holds.
        let position = tokio::task::spawn_blocking(move || {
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
