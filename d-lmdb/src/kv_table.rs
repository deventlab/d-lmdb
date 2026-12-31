//! The stored keys and values, and a list of the keys with a TTL ordered by expiry time.
//!
//! Every write goes through [`KvTable`], so the list always matches the values.

use heed::Database;
use heed::DatabaseFlags;
use heed::Env;
use heed::RoTxn;
use heed::RwTxn;
use heed::types::Bytes as LmdbBytes;

use crate::wire::Value;

#[cfg(test)]
#[path = "kv_table_test.rs"]
mod kv_table_test;

pub(crate) const DB_KV: &str = "kv";
const DB_EXPIRY: &str = "expiry";

/// How many expired keys one write may remove, so that it never takes too long.
///
/// All nodes must use the same number, or their data would differ.
const MAX_REMOVED_PER_WRITE: usize = 100;

#[derive(Debug, Clone, Copy)]
pub(crate) struct KvTable {
    values: Database<LmdbBytes, LmdbBytes>,
    /// Expiry time (big-endian) -> all keys that expire then.
    ///
    /// The key is the value here because LMDB keys are at most 511 bytes: a time plus a long key
    /// would not fit.
    by_expiry: Database<LmdbBytes, LmdbBytes>,
}

impl KvTable {
    pub(crate) fn open(
        env: &Env,
        wtxn: &mut RwTxn,
    ) -> heed::Result<Self> {
        let values = env.create_database(wtxn, Some(DB_KV))?;
        let is_new = env.open_database::<LmdbBytes, LmdbBytes>(wtxn, Some(DB_EXPIRY))?.is_none();
        let by_expiry = env
            .database_options()
            .types::<LmdbBytes, LmdbBytes>()
            .flags(DatabaseFlags::DUP_SORT)
            .name(DB_EXPIRY)
            .create(wtxn)?;
        let table = Self { values, by_expiry };
        if is_new {
            table.list_existing_keys(wtxn)?;
        }
        Ok(table)
    }

    /// For data written by a version without the expiry list.
    fn list_existing_keys(
        &self,
        wtxn: &mut RwTxn,
    ) -> heed::Result<()> {
        let mut found = Vec::new();
        for item in self.values.iter(wtxn)? {
            let (key, value) = item?;
            if let Some(expires_at) = expires_at(value) {
                found.push((expires_at, key.to_vec()));
            }
        }
        for (expires_at, key) in found {
            self.by_expiry.put(wtxn, &expires_at.to_be_bytes(), &key)?;
        }
        Ok(())
    }

    pub(crate) fn values(&self) -> Database<LmdbBytes, LmdbBytes> {
        self.values
    }

    pub(crate) fn get<'t>(
        &self,
        txn: &'t RoTxn,
        key: &[u8],
    ) -> heed::Result<Option<&'t [u8]>> {
        self.values.get(txn, key)
    }

    pub(crate) fn put(
        &self,
        wtxn: &mut RwTxn,
        key: &[u8],
        value: &[u8],
    ) -> heed::Result<()> {
        self.unlist(wtxn, key)?;
        self.values.put(wtxn, key, value)?;
        if let Some(expires_at) = expires_at(value) {
            self.by_expiry.put(wtxn, &expires_at.to_be_bytes(), key)?;
        }
        Ok(())
    }

    pub(crate) fn delete(
        &self,
        wtxn: &mut RwTxn,
        key: &[u8],
    ) -> heed::Result<()> {
        self.unlist(wtxn, key)?;
        self.values.delete(wtxn, key)?;
        Ok(())
    }

    pub(crate) fn clear(
        &self,
        wtxn: &mut RwTxn,
    ) -> heed::Result<()> {
        self.values.clear(wtxn)?;
        self.by_expiry.clear(wtxn)
    }

    /// Removes keys that had expired at `written_at`, oldest first.
    pub(crate) fn remove_expired(
        &self,
        wtxn: &mut RwTxn,
        written_at: u64,
    ) -> heed::Result<()> {
        for _ in 0..MAX_REMOVED_PER_WRITE {
            let key = match self.by_expiry.first(wtxn)? {
                Some((expires_at, key)) if expires_at <= &written_at.to_be_bytes()[..] => {
                    key.to_vec()
                }
                _ => break,
            };
            self.delete(wtxn, &key)?;
        }
        Ok(())
    }

    /// Takes `key` off the expiry list, if its current value has a TTL.
    fn unlist(
        &self,
        wtxn: &mut RwTxn,
        key: &[u8],
    ) -> heed::Result<()> {
        if let Some(expires_at) = self.values.get(wtxn, key)?.and_then(expires_at) {
            self.by_expiry.delete_one_duplicate(wtxn, &expires_at.to_be_bytes(), key)?;
        }
        Ok(())
    }
}

fn expires_at(value: &[u8]) -> Option<u64> {
    match Value::decode(value) {
        Ok(Value::Ttl { expires_at, .. }) => Some(expires_at),
        _ => None,
    }
}
