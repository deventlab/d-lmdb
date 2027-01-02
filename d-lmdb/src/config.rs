use std::num::NonZeroU32;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use config::Config;
use config::ConfigError;
use config::File;
use serde::Deserialize;

use crate::Error;
use crate::Result;

/// The longest key LMDB can store.
pub(crate) const LMDB_MAX_KEY_BYTES: usize = 511;

/// Configuration for a `DLmdb` node: data location, LMDB map size, and key/value size limits.
#[derive(Deserialize)]
pub(crate) struct DLmdbConfig {
    /// Root directory for all persisted data (Raft WAL + LMDB state machine)
    pub(crate) data_dir: PathBuf,
    /// LMDB memory-map size in bytes. Must be larger than the total dataset.
    /// Default: 10 GiB — adjust for your expected data volume.
    #[serde(default = "default_map_size_gb")]
    pub(crate) map_size_gb: usize,
    /// Space for the Raft log, in bytes. The log shrinks only after a snapshot, and the node stops
    /// when it is full. Default: 1 GiB.
    pub(crate) raft_log_size: usize,

    /// How long the background thread collects applied writes before it saves them to LMDB. Writes
    /// wait longer if the previous save is still running. A longer time means fewer disk flushes, but
    /// more log entries to apply again after a crash. Nodes can use different values. Default:
    /// 100 ms.
    pub(crate) save_interval: Duration,
    /// With this many bytes of writes not saved yet, applying waits for a save. A save starts at a
    /// quarter of it. Memory use is higher: while a save runs, as much again can arrive, and LMDB
    /// keeps every page it changes in memory. Default: 32 MiB.
    pub(crate) max_write_buffer: usize,

    /// Maximum accepted key size in bytes, from 1 to 511. Default: 511.
    pub(crate) max_key_bytes: usize,
    /// Maximum accepted value size in bytes. Default: 1MB.
    pub(crate) max_value_bytes: usize,
}

impl DLmdbConfig {
    /// Build a config with default map size and key/value limits, rooted at `data_path`.
    pub(crate) fn new(data_path: impl AsRef<Path>) -> Self {
        Self {
            data_dir: data_path.as_ref().to_path_buf(),
            map_size_gb: 10 * 1024 * 1024 * 1024, //10 GiB
            raft_log_size: mib_to_bytes(default_raft_log_size_mb()),
            save_interval: millis(default_save_interval_ms()),
            max_write_buffer: mib_to_bytes(default_max_write_buffer_mb()),
            max_key_bytes: default_max_key_bytes(),
            max_value_bytes: default_max_value_bytes(),
        }
    }

    /// Load a config from a TOML/YAML/JSON file (see [`config`] crate for supported formats).
    pub(crate) fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path_str = path
            .as_ref()
            .to_str()
            .ok_or_else(|| Error::Path("path is not valid UTF-8".into()))?;

        let file = Config::builder().add_source(File::with_name(path_str)).build()?;
        // v0.2.0 used `[lmdb]`. In a file with both sections, its settings would be ignored.
        if file.get_table("lmdb").is_ok() {
            return Err(Error::ConfigError(ConfigError::Message(
                "[lmdb] is now called [d-lmdb], move its settings there".into(),
            )));
        }
        let root: DLmdbFileRoot = file.try_deserialize()?;
        let max_key_bytes = root.dlmdb.max_key_bytes;
        if !(1..=LMDB_MAX_KEY_BYTES).contains(&max_key_bytes) {
            return Err(Error::ConfigError(ConfigError::Message(format!(
                "max_key_bytes must be from 1 to {LMDB_MAX_KEY_BYTES}, got {max_key_bytes}"
            ))));
        }
        Ok(Self {
            data_dir: root.dlmdb.data_dir,
            map_size_gb: root.dlmdb.map_size_gb * 1024 * 1024 * 1024,
            raft_log_size: mib_to_bytes(root.dlmdb.raft_log_size_mb),
            save_interval: millis(root.dlmdb.save_interval_ms),
            max_write_buffer: mib_to_bytes(root.dlmdb.max_write_buffer_mb),
            max_key_bytes,
            max_value_bytes: root.dlmdb.max_value_bytes,
        })
    }
}

#[derive(Deserialize)]
struct DLmdbFileSection {
    data_dir: PathBuf,
    #[serde(default = "default_map_size_gb")]
    map_size_gb: usize,
    #[serde(default = "default_raft_log_size_mb")]
    raft_log_size_mb: NonZeroU32,
    #[serde(default = "default_save_interval_ms")]
    save_interval_ms: NonZeroU32,
    #[serde(default = "default_max_write_buffer_mb")]
    max_write_buffer_mb: NonZeroU32,
    #[serde(default = "default_max_key_bytes")]
    max_key_bytes: usize,
    #[serde(default = "default_max_value_bytes")]
    max_value_bytes: usize,
}

#[derive(Deserialize)]
struct DLmdbFileRoot {
    #[serde(rename = "d-lmdb")]
    dlmdb: DLmdbFileSection,
}

fn default_map_size_gb() -> usize {
    10
}

/// default 1 GiB
fn default_raft_log_size_mb() -> NonZeroU32 {
    const { NonZeroU32::new(1024).unwrap() }
}

/// default 100 ms
fn default_save_interval_ms() -> NonZeroU32 {
    const { NonZeroU32::new(100).unwrap() }
}

/// default 32 MiB
fn default_max_write_buffer_mb() -> NonZeroU32 {
    const { NonZeroU32::new(32).unwrap() }
}

fn millis(ms: NonZeroU32) -> Duration {
    Duration::from_millis(ms.get().into())
}

fn mib_to_bytes(mib: NonZeroU32) -> usize {
    mib.get() as usize * 1024 * 1024
}

/// default 511, the longest key LMDB can store
fn default_max_key_bytes() -> usize {
    LMDB_MAX_KEY_BYTES
}

/// default 1MB
fn default_max_value_bytes() -> usize {
    1024 * 1024
}

#[cfg(test)]
#[path = "config_test.rs"]
mod config_test;
