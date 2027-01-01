//! Writes the write buffer to LMDB.

use std::io;
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use d_engine::common::LogId;
use tracing::error;

use crate::state_machine::LmdbReader;
use crate::state_machine::META_LAST_APPLIED_INDEX;
use crate::state_machine::META_LAST_APPLIED_TERM;
use crate::state_machine::kv_table::KvTable;
use crate::state_machine::lmdb_err;
use crate::state_machine::write_buffer::Batch;

#[cfg(test)]
#[path = "writer_test.rs"]
mod writer_test;

/// Saves applied writes to LMDB. The only place that writes to it, besides a snapshot install.
#[derive(Debug)]
pub(super) struct LmdbWriter {
    pub(super) reader: LmdbReader,
    pub(super) kv: KvTable,
    /// Only one save at a time. Lock it before `buffer`.
    pub(super) saving: Mutex<()>,
    /// How long the background thread collects writes before a save.
    pub(super) interval: Duration,
}

impl LmdbWriter {
    /// Returns when every write applied before this call is on disk.
    pub(super) fn save(&self) -> io::Result<()> {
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
    pub(super) fn run(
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

/// A save that panicked may have lost writes. Saving a newer position would skip them for good.
pub(super) fn unfinished_save() -> io::Error {
    io::Error::other("saving applied writes did not finish")
}
