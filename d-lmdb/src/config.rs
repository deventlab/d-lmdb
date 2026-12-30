use std::num::NonZeroU32;
use std::path::Path;
use std::path::PathBuf;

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

        let root: DLmdbFileRoot = Config::builder()
            .add_source(File::with_name(path_str))
            .build()?
            .try_deserialize()?;
        let max_key_bytes = root.lmdb.max_key_bytes;
        if !(1..=LMDB_MAX_KEY_BYTES).contains(&max_key_bytes) {
            return Err(Error::ConfigError(ConfigError::Message(format!(
                "max_key_bytes must be from 1 to {LMDB_MAX_KEY_BYTES}, got {max_key_bytes}"
            ))));
        }
        Ok(Self {
            data_dir: root.lmdb.data_dir,
            map_size_gb: root.lmdb.map_size_gb * 1024 * 1024 * 1024,
            raft_log_size: mib_to_bytes(root.lmdb.raft_log_size_mb),
            max_key_bytes,
            max_value_bytes: root.lmdb.max_value_bytes,
        })
    }
}

#[derive(Deserialize)]
struct LmdbFileSection {
    data_dir: PathBuf,
    #[serde(default = "default_map_size_gb")]
    map_size_gb: usize,
    #[serde(default = "default_raft_log_size_mb")]
    raft_log_size_mb: NonZeroU32,
    #[serde(default = "default_max_key_bytes")]
    max_key_bytes: usize,
    #[serde(default = "default_max_value_bytes")]
    max_value_bytes: usize,
}

#[derive(Deserialize)]
struct DLmdbFileRoot {
    lmdb: LmdbFileSection,
}

fn default_map_size_gb() -> usize {
    10
}

/// default 1 GiB
fn default_raft_log_size_mb() -> NonZeroU32 {
    const { NonZeroU32::new(1024).unwrap() }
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
