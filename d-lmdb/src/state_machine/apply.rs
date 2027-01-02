//! Applies log entries. They go to the [`WriteBuffer`]; `LmdbWriter` saves them to LMDB later.

use std::io;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use d_engine::ApplyEntry;
use d_engine::ApplyResult;
use d_engine::BatchOp;
use d_engine::Command;
use d_engine::common::LogId;
use parking_lot::RwLockWriteGuard;
use tracing::warn;

use crate::config::LMDB_MAX_KEY_BYTES;
use crate::state_machine::LmdbStateMachine;
use crate::state_machine::Value;
use crate::state_machine::write_buffer::Change;
use crate::state_machine::write_buffer::Write;
use crate::state_machine::write_buffer::WriteBuffer;
use crate::state_machine::writer::unfinished_save;

impl LmdbStateMachine {
    /// Does the work of `StateMachine::apply_chunk`, which d-engine calls with committed entries.
    pub(super) fn apply(
        &self,
        chunk: &[ApplyEntry],
    ) -> io::Result<Vec<ApplyResult>> {
        if self.writer.saving.is_poisoned() {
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
        self.writer.save()?;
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

/// When the client made this write. A `delete` and a batch of only deletes carry no time.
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
        Command::CompareAndSwap { key, value, .. } if Value::is_delete(value) => {
            vec![(key.clone(), None)]
        }
        Command::CompareAndSwap { value, .. } if Value::is_no_change(value) => Vec::new(),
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
