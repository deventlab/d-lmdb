use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use d_engine::BatchOp;
use d_engine::ClientApi;
use d_engine::EmbeddedEngine;
use d_engine::LeaderInfo;
use d_engine::MembershipSnapshot;
use d_engine::RaftNodeConfig;
use d_engine::ScanResult;
use tokio::sync::watch::Receiver;

use crate::Error;
use crate::Result;
use crate::config::DLmdbConfig;
use crate::config::LMDB_MAX_KEY_BYTES;
use crate::db::lock::DataDirLock;
use crate::db::time::unix_now_secs;
use crate::raft_log::LmdbStorageEngine;
use crate::state_machine::LmdbReader;
use crate::state_machine::LmdbStateMachine;
use crate::state_machine::Value;

mod lock;
mod time;
mod watch;

pub use watch::Watcher;

type Inner = EmbeddedEngine;

/// A distributed key-value database.
///
/// d-engine (Raft) handles write consensus; reads bypass Raft and go directly
/// to the local LMDB instance. No external servers, no sidecars.
///
/// ```rust,ignore
/// let db = DLmdb::open("./data").await?;
/// db.wait_ready(Duration::from_secs(5)).await?;
///
/// db.put(b"user:1", b"alice").await?;
/// let val = db.get(b"user:1")?;  // sync, no await
/// ```
pub struct DLmdb {
    inner: Inner,
    reader: LmdbReader,
    _data_dir_lock: DataDirLock,
    max_key_bytes: usize,
    max_value_bytes: usize,
}

impl DLmdb {
    /// Open (or create) a d-lmdb node.
    pub async fn open_from_file(config_path: impl AsRef<Path>) -> Result<Self> {
        let path_str = config_path
            .as_ref()
            .to_str()
            .ok_or_else(|| Error::Path("path is not valid UTF-8".into()))?;

        let dlmdb_config = DLmdbConfig::from_file(path_str)?;

        let data_dir_lock = DataDirLock::acquire(&dlmdb_config.data_dir)?;

        let raft_dir = dlmdb_config.data_dir.join("raft");
        let lmdb_dir = dlmdb_config.data_dir.join("lmdb");

        // Checks the data format, so it comes before the Raft log is opened.
        let state_machine = LmdbStateMachine::new(lmdb_dir, &dlmdb_config).await?;
        let storage_engine = Arc::new(LmdbStorageEngine::new(
            raft_dir,
            dlmdb_config.raft_log_size,
        )?);
        // The engine owns `state_machine` from here on; local reads go through this reader.
        let reader = state_machine.reader();

        let engine = EmbeddedEngine::start_custom(
            &dlmdb_config.data_dir,
            storage_engine,
            state_machine,
            Some(path_str),
        )
        .await?;

        Ok(Self {
            inner: engine,
            reader,
            _data_dir_lock: data_dir_lock,
            max_key_bytes: dlmdb_config.max_key_bytes,
            max_value_bytes: dlmdb_config.max_value_bytes,
        })
    }
    /// Open (or create) a d-lmdb node.
    pub async fn open(data_path: impl AsRef<Path>) -> Result<Self> {
        let path_str = data_path.as_ref();
        let raft_dir = path_str.join("raft");
        let lmdb_dir = path_str.join("lmdb");

        let dlmdb_config = DLmdbConfig::new(path_str);

        let data_dir_lock = DataDirLock::acquire(path_str)?;

        // Checks the data format, so it comes before the Raft log is opened.
        let state_machine = LmdbStateMachine::new(lmdb_dir, &dlmdb_config).await?;
        let storage_engine = Arc::new(LmdbStorageEngine::new(
            raft_dir,
            dlmdb_config.raft_log_size,
        )?);
        // The engine owns `state_machine` from here on; local reads go through this reader.
        let reader = state_machine.reader();

        let raft_config = RaftNodeConfig::new()?;

        let engine =
            EmbeddedEngine::start_node(path_str, storage_engine, state_machine, raft_config)
                .await?;

        Ok(Self {
            inner: engine,
            reader,
            _data_dir_lock: data_dir_lock,
            max_key_bytes: dlmdb_config.max_key_bytes,
            max_value_bytes: dlmdb_config.max_value_bytes,
        })
    }

    /// Block until this node has elected a leader and is ready to serve writes.
    pub async fn wait_ready(
        &self,
        timeout: Duration,
    ) -> Result<()> {
        self.inner.wait_ready(timeout).await?;
        Ok(())
    }

    // ---- sync reads: bypass Raft, local data only ---------------------------

    /// Eventual read. Not guaranteed to reflect the latest committed write.
    pub fn get(
        &self,
        key: impl AsRef<[u8]>,
    ) -> Result<Option<Bytes>> {
        self.fetch_local(key.as_ref())
    }

    /// Eventual read. Not guaranteed to reflect the latest committed write.
    pub fn exists(
        &self,
        key: impl AsRef<[u8]>,
    ) -> Result<bool> {
        Ok(self.fetch_local(key.as_ref())?.is_some())
    }

    /// Eventual read. Not guaranteed to reflect the latest committed write.
    pub fn get_multi<K: AsRef<[u8]>>(
        &self,
        keys: &[K],
    ) -> Result<Vec<Option<Bytes>>> {
        keys.iter().map(|k| self.fetch_local(k.as_ref())).collect()
    }

    /// Raw bytes from the local state machine, then `decode_present`.
    fn fetch_local(
        &self,
        key: &[u8],
    ) -> Result<Option<Bytes>> {
        let raw = self.reader.get(key)?;
        decode_present(raw)
    }

    /// Number of stored keys. Eventual read — may lag behind the leader.
    ///
    /// Expired keys count until a later write removes them from disk. This happens when that write
    /// is saved, by default about 100 ms later. A `delete`, or a batch of only deletes, removes none.
    pub fn len(&self) -> usize {
        self.reader.len()
    }

    /// Eventual read — may lag behind the leader.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Eventual read. Not guaranteed to reflect the latest committed write.
    ///
    /// Bounded scan: returns at most `limit` entries. If `entries.len() == limit`,
    /// the result may be truncated. Pass `None` to scan without a cap (may load
    /// large datasets into memory).
    ///
    /// Skips expired keys. If there are many, a scan with a small `limit` can also be slow.
    pub fn scan_all(
        &self,
        limit: Option<usize>,
    ) -> Result<ScanResult> {
        Ok(self.reader.scan_all(limit, Some(decode_for_scan))?)
    }

    /// Eventual read. Not guaranteed to reflect the latest committed write.
    ///
    /// Bounded scan: returns at most `limit` entries. If `entries.len() == limit`,
    /// the result may be truncated. `after` is an exclusive lower bound for
    /// pagination — pass the last key from the previous page to continue scanning.
    ///
    /// Skips expired keys. If there are many, a scan with a small `limit` can also be slow.
    pub fn scan_prefix(
        &self,
        prefix: impl AsRef<[u8]>,
        after: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<ScanResult> {
        Ok(self
            .reader
            .scan_prefix_bounded(prefix.as_ref(), after, limit, Some(decode_for_scan))?)
    }

    /// Eventual read. Not guaranteed to reflect the latest committed write.
    ///
    /// Scans keys in `[start, end)`, sorted ascending. Bounded scan: returns at
    /// most `limit` entries. If `entries.len() == limit`, the result may be truncated.
    ///
    /// Skips expired keys. If there are many, a scan with a small `limit` can also be slow.
    pub fn scan_range(
        &self,
        start: impl AsRef<[u8]>,
        end: impl AsRef<[u8]>,
        limit: Option<usize>,
    ) -> Result<ScanResult> {
        Ok(self.reader.scan_range(
            start.as_ref(),
            Some(end.as_ref()),
            limit,
            Some(decode_for_scan),
        )?)
    }

    /// Eventual read. Not guaranteed to reflect the latest committed write.
    ///
    /// Scans keys in `[start, end)` in descending order. Bounded scan: returns at
    /// most `limit` entries. If `entries.len() == limit`, the result may be truncated.
    ///
    /// Skips expired keys. If there are many, a scan with a small `limit` can also be slow.
    pub fn scan_range_rev(
        &self,
        start: impl AsRef<[u8]>,
        end: impl AsRef<[u8]>,
        limit: Option<usize>,
    ) -> Result<ScanResult> {
        Ok(self.reader.scan_range_rev(
            start.as_ref(),
            end.as_ref(),
            limit,
            Some(decode_for_scan),
        )?)
    }

    // ---- async linearizable read: Raft ReadIndex round-trip ----------------

    /// Linearizable read. Reflects all writes committed before this call.
    pub async fn get_linearizable(
        &self,
        key: impl AsRef<[u8]>,
    ) -> Result<Option<Bytes>> {
        let key = key.as_ref();
        let raw = self.inner.client().get_linearizable(key).await?;
        decode_present(raw)
    }

    // ---- async lease read: leader-lease optimized, still strongly consistent ----

    /// Lease read. Same guarantee as `get_linearizable`, faster when the leader's
    /// lease is valid. Lease duration is a d-engine startup config, not d-lmdb's.
    pub async fn get_lease(
        &self,
        key: impl AsRef<[u8]>,
    ) -> Result<Option<Bytes>> {
        let key = key.as_ref();
        let raw = self.inner.client().get_lease(key).await?;
        decode_present(raw)
    }

    // ---- async writes: Raft consensus ---------------------------------------

    /// Write a key-value pair. Strongly consistent (goes through Raft leader).
    pub async fn put(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<()> {
        validate_key(key.as_ref(), self.max_key_bytes)?;
        validate_value(value.as_ref(), self.max_value_bytes)?;

        self.inner.client().put(key, encode_raw_now(value.as_ref())).await?;
        Ok(())
    }

    /// Write `key`/`value` with an expiry. Reads stop returning the key after `ttl_secs`; a later
    /// write removes it from disk. A `delete`, or a batch of only deletes, does not. Needs synced
    /// clocks on all nodes.
    pub async fn put_with_ttl(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        ttl_secs: u64,
    ) -> Result<()> {
        validate_key(key.as_ref(), self.max_key_bytes)?;
        validate_value(value.as_ref(), self.max_value_bytes)?;

        let now = unix_now_secs();
        let encoded = Value::encode_ttl(value.as_ref(), Some(now.saturating_add(ttl_secs)));
        self.inner.client().put(key, Value::add_write_time(&encoded, now)).await?;
        Ok(())
    }

    /// Apply a batch of inserts/deletes atomically through Raft.
    pub async fn batch(
        &self,
        ops: Vec<BatchOp>,
    ) -> Result<()> {
        for op in &ops {
            match op {
                BatchOp::Insert { key, value } => {
                    validate_key(key, self.max_key_bytes)?;
                    validate_value(value, self.max_value_bytes)?;
                }
                BatchOp::Delete { key } => validate_key(key, LMDB_MAX_KEY_BYTES)?,
            }
        }

        let encoded: Vec<BatchOp> = ops
            .into_iter()
            .map(|op| match op {
                BatchOp::Insert { key, value } => BatchOp::Insert {
                    key,
                    value: encode_raw_now(&value).into(),
                },
                BatchOp::Delete { key } => BatchOp::Delete { key },
            })
            .collect();
        self.inner.client().batch(encoded).await?;
        Ok(())
    }

    /// Delete a key.
    pub async fn delete(
        &self,
        key: impl AsRef<[u8]>,
    ) -> Result<()> {
        // Not `max_key_bytes`: after lowering it, longer keys must still be deletable.
        validate_key(key.as_ref(), LMDB_MAX_KEY_BYTES)?;

        self.inner.client().delete(key).await?;
        Ok(())
    }

    /// Insert `key` only if it does not already exist. Returns `true` if inserted.
    ///
    /// A key that had expired when you called this does not exist.
    pub async fn put_if_absent(
        &self,
        key: impl AsRef<[u8]> + Send,
        value: impl AsRef<[u8]> + Send,
    ) -> Result<bool> {
        validate_key(key.as_ref(), self.max_key_bytes)?;
        validate_value(value.as_ref(), self.max_value_bytes)?;

        Ok(self
            .inner
            .client()
            .compare_and_swap(key, None::<&[u8]>, encode_raw_now(value.as_ref()))
            .await?)
    }

    /// Changes `key` only if it still has the `expected` value. Returns `true` if it had, and
    /// `false` if it had not; then nothing was changed. The comparison and the change are one atomic
    /// step.
    ///
    /// `None` means that the key does not exist:
    ///
    /// | `expected` | `new_value` | Meaning |
    /// |---|---|---|
    /// | `None` | `Some` | create the key if it does not exist |
    /// | `Some` | `Some` | change the value if it is still the same |
    /// | `Some` | `None` | delete the key if its value is still the same |
    /// | `None` | `None` | change nothing, only tell whether the key does not exist |
    ///
    /// A key that had expired when you called this does not exist. The new value has no expiry, also
    /// when the old one had one.
    ///
    /// ```rust,no_run
    /// # async fn example(db: d_lmdb::DLmdb) -> d_lmdb::Result<()> {
    /// // Release a lock, but only if it is still ours.
    /// if !db.compare_and_swap("lock", Some(b"node-1"), None).await? {
    ///     println!("the lock was not ours any more");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn compare_and_swap(
        &self,
        key: impl AsRef<[u8]> + Send,
        expected: Option<&[u8]>,
        new_value: Option<&[u8]>,
    ) -> Result<bool> {
        let enc_new = match new_value {
            Some(value) => {
                validate_key(key.as_ref(), self.max_key_bytes)?;
                validate_value(value, self.max_value_bytes)?;
                encode_raw_now(value)
            }
            None => {
                // The same limit as in `delete`.
                validate_key(key.as_ref(), LMDB_MAX_KEY_BYTES)?;
                match expected {
                    Some(_) => Value::encode_delete(unix_now_secs()),
                    // It succeeds only if there is no key to delete.
                    None => Value::encode_no_change(unix_now_secs()),
                }
            }
        };
        let enc_expected = expected.map(Value::encode_raw);
        Ok(self
            .inner
            .client()
            .compare_and_swap(key, enc_expected.as_deref(), enc_new)
            .await?)
    }

    // ---- watch: changes applied by this node ----------------------------------

    /// Watch one key for changes. Works on every node, also on a follower.
    ///
    /// You get changes made after this call. A change made just before it may also arrive.
    /// See [`Watcher`] for a full example.
    pub fn watch(
        &self,
        key: impl AsRef<[u8]>,
    ) -> Result<Watcher> {
        Ok(Watcher::new(self.inner.client().watch(key)?))
    }

    /// Watch all keys under a prefix. The rest is the same as for [`watch`](Self::watch).
    ///
    /// # Errors
    ///
    /// The prefix must start and end with `/`, for example `/tasks/`.
    pub fn watch_prefix(
        &self,
        prefix: impl AsRef<[u8]>,
    ) -> Result<Watcher> {
        Ok(Watcher::new(self.inner.client().watch_prefix(prefix)?))
    }

    /// Returns the current leader, or `None` if no leader is elected yet.
    pub fn leader(&self) -> Option<LeaderInfo> {
        self.inner.leader_info()
    }

    /// Check if current node is leader or not.
    pub fn is_leader(&self) -> bool {
        self.inner.is_leader()
    }

    /// Tells you when the leader changes, so you do not have to call
    /// [`is_leader`](Self::is_leader) again and again. Works on every node.
    ///
    /// The value is the current leader, or `None` while there is none. `changed()` sleeps until the
    /// value changes. It returns an error when the node was closed.
    ///
    /// Compare the `term`, not only the `leader_id`. You only see the latest value. If this node
    /// loses the lead and wins it again before you look, only the `term` is different, and another
    /// node may have written in between.
    ///
    /// When this node becomes the leader, call [`get_linearizable`](Self::get_linearizable) once
    /// for any key before you use [`scan_prefix`](Self::scan_prefix). The scan then shows every
    /// write that an earlier leader has acknowledged.
    ///
    /// ```rust,no_run
    /// # async fn example(db: d_lmdb::DLmdb) {
    /// const MY_NODE_ID: u32 = 1; // `node_id` in the config file of this node
    ///
    /// let mut leader = db.watch_leader();
    /// tokio::spawn(async move {
    ///     let mut working_in_term = None;
    ///     loop {
    ///         let current = *leader.borrow_and_update();
    ///         let my_term = current.filter(|l| l.leader_id == MY_NODE_ID).map(|l| l.term);
    ///         if my_term != working_in_term {
    ///             if working_in_term.is_some() {
    ///                 println!("stop the job");
    ///             }
    ///             if my_term.is_some() {
    ///                 println!("read the data again, then start the job");
    ///             }
    ///             working_in_term = my_term;
    ///         }
    ///         if leader.changed().await.is_err() {
    ///             println!("the node was closed: stop the job");
    ///             break;
    ///         }
    ///     }
    /// });
    /// # }
    /// ```
    ///
    /// # What it does not tell you
    ///
    /// - **That the old leader has stopped its job.** It can learn of the change later, so for a
    ///   short time two nodes may run the job. Save results with
    ///   [`compare_and_swap`](Self::compare_and_swap), so that only one of them counts.
    /// - **That this node stopped because of an error.** The value then stays as it was.
    pub fn watch_leader(&self) -> Receiver<Option<LeaderInfo>> {
        self.inner.leader_change_notifier()
    }

    /// Returns a snapshot of the current cluster membership.
    pub fn cluster_info(&self) -> MembershipSnapshot {
        self.inner.watch_membership().borrow().clone()
    }

    /// The configured max value size in bytes. Exposed so callers building a
    /// layer on top (e.g. an HTTP request body limit) can reuse this instead
    /// of duplicating it as a separate config value.
    pub fn max_value_bytes(&self) -> usize {
        self.max_value_bytes
    }

    /// Gracefully stop the node.
    pub async fn close(self) -> Result<()> {
        self.inner.stop().await?;
        Ok(())
    }
}

// ---- live-read decode -----------------------------------------------------------

/// Outcome of decoding a stored value against the current time.
#[derive(Debug, PartialEq, Eq)]
enum DecodedValue {
    /// Present and live: payload with the wire envelope stripped.
    Present(Bytes),
    /// Present in storage but past its TTL — logically absent.
    Expired,
}

/// Decodes a raw stored value and applies TTL semantics. Pure — no I/O.
fn decode_live_value(
    raw: &[u8],
    now_secs: u64,
) -> Result<DecodedValue> {
    match Value::decode(raw) {
        Ok(Value::Raw(payload)) => Ok(DecodedValue::Present(Bytes::copy_from_slice(payload))),
        Ok(Value::Ttl {
            expires_at,
            payload,
        }) => {
            if expires_at <= now_secs {
                Ok(DecodedValue::Expired)
            } else {
                Ok(DecodedValue::Present(Bytes::copy_from_slice(payload)))
            }
        }
        Err(_) => Err(Error::Storage("corrupt value: invalid tag byte".into())),
    }
}

/// Shared by all point reads. A read never deletes: it is not in the Raft log, so only this node
/// would lose the key.
fn decode_present(raw: Option<Bytes>) -> Result<Option<Bytes>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    match decode_live_value(&raw, unix_now_secs())? {
        DecodedValue::Present(payload) => Ok(Some(payload)),
        DecodedValue::Expired => Ok(None),
    }
}

/// A value without expiry, as it goes into the Raft log.
fn encode_raw_now(payload: &[u8]) -> Vec<u8> {
    Value::add_write_time(&Value::encode_raw(payload), unix_now_secs())
}

// ---- scan filter --------------------------------------------------------------

/// Decides whether a raw `kv_db` value is live, and what to return for it.
/// `LmdbStateMachine` treats this as an opaque function — it has no idea what
/// a "tag byte" or "expires_at" is. `None` drops the entry (expired, or an
/// unrecognized/corrupt tag); `Some(payload)` keeps it, already stripped of
/// the wire envelope.
fn decode_for_scan(raw: &[u8]) -> Option<&[u8]> {
    match Value::decode(raw) {
        Ok(Value::Raw(payload)) => Some(payload),
        Ok(Value::Ttl {
            expires_at,
            payload,
        }) if expires_at > unix_now_secs() => Some(payload),
        _ => None,
    }
}

// ---- guards -----------------------------------------------------------------

fn validate_key(
    key: &[u8],
    max: usize,
) -> Result<()> {
    if key.is_empty() {
        return Err(Error::EmptyKey);
    }
    if key.len() > max {
        return Err(Error::KeyTooLarge(key.len()));
    }
    Ok(())
}

fn validate_value(
    value: &[u8],
    max: usize,
) -> Result<()> {
    if value.len() > max {
        return Err(Error::ValueTooLarge(value.len()));
    }
    Ok(())
}

#[cfg(test)]
#[path = "db_test.rs"]
mod db_test;
