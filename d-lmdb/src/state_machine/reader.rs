//! Reads the newest data: LMDB plus the writes that are not saved there yet.

use std::collections::VecDeque;
use std::io;
use std::ops::Bound;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::sync::RwLockReadGuard;
use std::sync::RwLockWriteGuard;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use d_engine::ScanResult;
use heed::Database;
use heed::Env;
use heed::MdbError;
use heed::RoTxn;
use heed::types::Bytes as LmdbBytes;

use crate::state_machine::META_LAST_APPLIED_INDEX;
use crate::state_machine::lmdb_err;
use crate::state_machine::u64_from_bytes;
use crate::state_machine::write_buffer::Change;
use crate::state_machine::write_buffer::WriteBuffer;

/// Reads the data directly, without going through d-engine: LMDB plus the writes that are not saved
/// there yet. `DLmdb` keeps one, taken from the state machine before the engine owns it; a clone
/// opens no new file, it shares the `Env`.
#[derive(Debug, Clone)]
pub(crate) struct LmdbReader {
    pub(super) env: Env,
    pub(super) kv_db: Database<LmdbBytes, LmdbBytes>,
    pub(super) meta_db: Database<heed::types::Str, LmdbBytes>,
    pub(super) buffer: Arc<RwLock<WriteBuffer>>,
    /// Lets `get` skip the lock when everything is in LMDB. Changed only under the `buffer` lock.
    pub(super) has_buffered: Arc<AtomicBool>,
}

impl LmdbReader {
    pub(super) fn buffer(&self) -> RwLockReadGuard<'_, WriteBuffer> {
        self.buffer.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn buffer_mut(&self) -> RwLockWriteGuard<'_, WriteBuffer> {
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
    pub(super) fn get_to_apply(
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
    pub(super) fn get_multi(
        &self,
        keys: &[Bytes],
    ) -> io::Result<Vec<Option<Bytes>>> {
        let (buffer, rtxn) = self.view()?;
        keys.iter().map(|k| self.get_in(&buffer, &rtxn, k)).collect()
    }

    /// Calls `f` with every key in `[start, end)` and its value, in order, until it returns `false`.
    /// Returns the revision of the data.
    ///
    /// `filter` returns the part of the value to read, or hides the key by returning `None`. It must
    /// return a slice of its input; another slice panics. With a `limit`, `f` must return `false`
    /// on the `limit`-th key or earlier.
    fn for_each<F>(
        &self,
        start: Bound<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
        filter: Option<F>,
        mut f: impl FnMut(&[u8], Bytes) -> bool,
    ) -> io::Result<u64>
    where
        F: Fn(&[u8]) -> Option<&[u8]>,
    {
        // An unsaved value is shared, not copied: this can run under the lock.
        let visible = |value: &Bytes| match &filter {
            Some(filter) => filter(value).map(|part| value.slice_ref(part)),
            None => Some(value.clone()),
        };
        let visible_saved = |value| match &filter {
            Some(filter) => filter(value).map(Bytes::copy_from_slice),
            None => Some(Bytes::copy_from_slice(value)),
        };
        let (buffer, rtxn) = self.view()?;
        let revision = self.revision(&buffer, &rtxn)?;
        // A copy of the list, not of the values, so that a long scan does not block writes.
        let changes = buffer.range(start, end);
        let changed: Box<dyn Iterator<Item = Change>> = match limit {
            Some(limit) => Box::new(first_changes(changes, limit, visible).into_iter()),
            // Filtered later, without the lock: these can be many.
            None => {
                let all: Vec<Change> = changes.map(|(k, v)| (k.clone(), v.clone())).collect();
                Box::new(all.into_iter().map(|(k, v)| (k, v.and_then(|v| visible(&v)))))
            }
        };
        drop(buffer);
        let mut changed = changed.peekable();

        let range = (start, Bound::Unbounded::<&[u8]>);
        for item in self.kv_db.range(&rtxn, &range).map_err(lmdb_err)? {
            let (key, value) = item.map_err(lmdb_err)?;
            if end.is_some_and(|end| key >= end) {
                break;
            }
            while let Some((k, v)) = changed.next_if(|(k, _)| k.as_ref() < key) {
                if let Some(v) = v
                    && !f(&k, v)
                {
                    return Ok(revision);
                }
            }
            let value = match changed.next_if(|(k, _)| k.as_ref() == key) {
                Some((_, newer)) => newer,
                None => visible_saved(value),
            };
            if let Some(value) = value
                && !f(key, value)
            {
                return Ok(revision);
            }
        }
        for (k, v) in changed {
            if let Some(v) = v
                && !f(&k, v)
            {
                break;
            }
        }
        Ok(revision)
    }

    /// A result without entries, and the current revision.
    ///
    /// LMDB rejects a zero-length key as a range bound (MDB_BAD_VALSIZE), so every scan method that
    /// takes a start or a prefix must return this for an empty one. `scan_all` has no start key.
    fn empty_result(&self) -> io::Result<ScanResult> {
        let (buffer, rtxn) = self.view()?;
        Ok(ScanResult {
            entries: vec![],
            revision: self.revision(&buffer, &rtxn)?,
        })
    }

    /// Every forward scan goes through here.
    ///
    /// Does not know or care what a TTL or a tag byte means — `filter` is a black box
    /// supplied by the caller (`DLmdb`): `None` means "every entry counts, return it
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
        F: Fn(&[u8]) -> Option<&[u8]>,
    {
        if limit == Some(0) {
            return self.empty_result();
        }

        let cap = limit.unwrap_or(usize::MAX);
        let mut entries = Vec::new();
        let revision = self.for_each(start, end, limit, filter, |k, v| {
            entries.push((Bytes::copy_from_slice(k), v));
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
        F: Fn(&[u8]) -> Option<&[u8]>,
    {
        if start.is_empty() {
            return self.empty_result();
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
        F: Fn(&[u8]) -> Option<&[u8]>,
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
        F: Fn(&[u8]) -> Option<&[u8]>,
    {
        if prefix.is_empty() {
            return self.empty_result();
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
    /// Scans forward and keeps only the last `limit` entries. The full range is always read.
    pub(crate) fn scan_range_rev<F>(
        &self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        filter: Option<F>,
    ) -> io::Result<ScanResult>
    where
        F: Fn(&[u8]) -> Option<&[u8]>,
    {
        if start.is_empty() || limit == Some(0) {
            return self.empty_result();
        }

        let cap = limit.unwrap_or(usize::MAX);
        let mut window: VecDeque<(Bytes, Bytes)> = VecDeque::new();
        // The last keys are wanted, so nothing can be left out.
        let revision = self.for_each(Bound::Included(start), Some(end), None, filter, |k, v| {
            if window.len() >= cap {
                window.pop_front();
            }
            window.push_back((Bytes::copy_from_slice(k), v));
            true
        })?;

        let entries: Vec<_> = window.into_iter().rev().collect();
        Ok(ScanResult { entries, revision })
    }
}

/// The first changes, up to the one that gives the `limit`-th visible value. A scan with this limit
/// never goes beyond it. The values are the visible ones; `None` hides the key.
fn first_changes<'a>(
    changes: impl Iterator<Item = (&'a Bytes, &'a Option<Bytes>)>,
    limit: usize,
    visible: impl Fn(&Bytes) -> Option<Bytes>,
) -> Vec<Change> {
    let mut found = 0;
    let mut first = Vec::new();
    for (key, value) in changes {
        if found == limit {
            break;
        }
        let value = value.as_ref().and_then(&visible);
        found += usize::from(value.is_some());
        first.push((key.clone(), value));
    }
    first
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
#[path = "reader_test.rs"]
mod reader_test;
