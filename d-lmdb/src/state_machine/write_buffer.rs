//! Applied writes that are not in LMDB yet.
//!
//! They are already in the Raft log on disk, so applying them does not wait for the disk again. A
//! background thread saves them to LMDB. After a crash, d-engine applies the missing ones again.

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use d_engine::common::LogId;

use crate::state_machine::kv_table::expires_at;

#[cfg(test)]
#[path = "write_buffer_test.rs"]
mod write_buffer_test;

/// Memory that each write and each change needs, besides the key and the value. An estimate.
const OVERHEAD: usize = 128;

/// A key and its new value, or `None` if the key was deleted.
pub(crate) type Change = (Bytes, Option<Bytes>);

/// One log entry, reduced to what it changes.
#[derive(Debug)]
pub(crate) struct Write {
    pub(crate) written_at: Option<u64>,
    pub(crate) changes: Vec<Change>,
}

/// Writes to save together, in log order.
#[derive(Debug)]
pub(crate) struct Batch {
    pub(crate) writes: Vec<Write>,
    /// The last log entry that these writes include.
    pub(crate) position: LogId,
    bytes: usize,
}

#[derive(Debug, Default)]
pub(crate) struct WriteBuffer {
    /// The size at which applying waits for a save.
    max_bytes: usize,
    writes: Vec<Write>,
    /// The newest change of each key, and the index of its log entry.
    latest: BTreeMap<Bytes, (u64, Option<Bytes>)>,
    position: LogId,
    /// Whether something was added since the last [`Self::take`].
    dirty: bool,
    bytes: usize,
    /// The newest write time that is not saved yet. Saving it can remove expired keys.
    newest_write_time: Option<u64>,
    /// Why saving failed. The node must stop then.
    failure: Option<String>,
}

impl WriteBuffer {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            ..Self::default()
        }
    }

    /// Returns `true` if the background thread must be told.
    pub(crate) fn add(
        &mut self,
        position: LogId,
        write: Write,
    ) -> bool {
        let (was_dirty, was_large) = (self.dirty, self.is_large());
        self.dirty = true;
        self.position = position;
        self.newest_write_time = self.newest_write_time.max(write.written_at);
        for (key, value) in &write.changes {
            self.bytes += OVERHEAD + key.len() + value.as_ref().map_or(0, Bytes::len);
            self.latest.insert(key.clone(), (position.index, value.clone()));
        }
        self.bytes += OVERHEAD;
        self.writes.push(write);
        !was_dirty || (!was_large && self.is_large())
    }

    /// The writes to save now. They stay readable until [`Self::mark_saved`].
    pub(crate) fn take(&mut self) -> Option<Batch> {
        if !self.dirty {
            return None;
        }
        self.dirty = false;
        Some(Batch {
            writes: std::mem::take(&mut self.writes),
            position: self.position,
            bytes: std::mem::take(&mut self.bytes),
        })
    }

    /// The batch is in LMDB now.
    pub(crate) fn mark_saved(
        &mut self,
        batch: Batch,
    ) {
        self.latest.retain(|_, (index, _)| *index > batch.position.index);
        self.newest_write_time = self.writes.iter().filter_map(|w| w.written_at).max();
    }

    /// The batch could not be saved. Keep it, so that no later save skips it.
    pub(crate) fn put_back(
        &mut self,
        mut batch: Batch,
        error: String,
    ) {
        batch.writes.append(&mut self.writes);
        self.writes = batch.writes;
        self.bytes += batch.bytes;
        self.dirty = true;
        self.failure = Some(error);
    }

    pub(crate) fn failure(&self) -> Option<&str> {
        self.failure.as_deref()
    }

    /// Whether to save now, without waiting for the interval. At a quarter of the limit, so that
    /// the save usually ends before the buffer is full.
    pub(crate) fn is_large(&self) -> bool {
        self.bytes >= self.max_bytes / 4
    }

    /// Whether applying must wait for a save.
    pub(crate) fn is_full(&self) -> bool {
        self.bytes >= self.max_bytes
    }

    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Whether every changed key is in LMDB.
    pub(crate) fn is_empty(&self) -> bool {
        self.latest.is_empty()
    }

    pub(crate) fn position(&self) -> LogId {
        self.position
    }

    /// `None` if the key has no unsaved change, `Some(None)` if it was deleted.
    pub(crate) fn get(
        &self,
        key: &[u8],
    ) -> Option<&Option<Bytes>> {
        self.latest.get(key).map(|(_, value)| value)
    }

    /// The newest change of each key from `start` up to, but not including, `end`.
    pub(crate) fn range<'a>(
        &'a self,
        start: Bound<&'a [u8]>,
        end: Option<&'a [u8]>,
    ) -> impl Iterator<Item = (&'a Bytes, &'a Option<Bytes>)> {
        self.latest
            .range::<[u8], _>((start, Bound::Unbounded))
            .take_while(move |(key, _)| end.is_none_or(|end| key.as_ref() < end))
            .map(|(key, (_, value))| (key, value))
    }

    /// Saving can remove an expired value. Returns `true` if a compare-and-swap could get another
    /// result after that. The caller must then save first, so that every node gets the same result.
    pub(crate) fn removal_matters(
        &self,
        stored: &[u8],
        written_at: Option<u64>,
    ) -> bool {
        let Some(expires_at) = expires_at(stored) else {
            return false;
        };
        self.newest_write_time.is_some_and(|newest| expires_at <= newest)
            && written_at.is_none_or(|written_at| written_at < expires_at)
    }
}
