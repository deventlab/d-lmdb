use std::time::Duration;

use super::DLmdbConfig;
use super::LMDB_MAX_KEY_BYTES;

const MIB: usize = 1024 * 1024;

fn load(options: &str) -> crate::Result<DLmdbConfig> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d-lmdb.toml");
    std::fs::write(&path, format!("[d-lmdb]\ndata_dir = \"data\"\n{options}\n")).unwrap();
    DLmdbConfig::from_file(&path)
}

#[test]
fn test_config_raft_log_size_set_in_file_is_used() {
    assert_eq!(
        load("raft_log_size_mb = 256").unwrap().raft_log_size,
        256 * MIB
    );
}

#[test]
fn test_config_raft_log_size_not_set_is_one_gib() {
    assert_eq!(load("").unwrap().raft_log_size, 1024 * MIB);
    assert_eq!(DLmdbConfig::new("data").raft_log_size, 1024 * MIB);
}

/// LMDB takes 0 as "use my default" of 1 MiB, which a few writes would fill.
#[test]
fn test_config_raft_log_size_zero_is_rejected() {
    assert!(load("raft_log_size_mb = 0").is_err());
}

#[test]
fn test_config_save_options_set_in_file_are_used() {
    let config = load("save_interval_ms = 20\nmax_write_buffer_mb = 8").unwrap();
    assert_eq!(config.save_interval, Duration::from_millis(20));
    assert_eq!(config.max_write_buffer, 8 * MIB);
}

#[test]
fn test_config_save_options_not_set_are_the_same_with_and_without_a_file() {
    for config in [load("").unwrap(), DLmdbConfig::new("data")] {
        assert_eq!(config.save_interval, Duration::from_millis(100));
        assert_eq!(config.max_write_buffer, 32 * MIB);
    }
}

/// The section was called `[lmdb]` in v0.2.0. The error must name the new section. With both
/// sections, the old settings must not be ignored.
#[test]
fn test_config_old_section_name_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let old = "[lmdb]\ndata_dir = \"data\"\nmax_value_bytes = 64\n";
    for new in ["", "[d-lmdb]\ndata_dir = \"data\"\n"] {
        std::fs::write(&path, format!("{old}{new}")).unwrap();
        let error = DLmdbConfig::from_file(&path).err().expect("rejected");
        assert!(
            error.to_string().contains("[lmdb] is now called [d-lmdb]"),
            "{error}"
        );
    }
}

/// 0 would mean a disk flush for every write, or a thread that never rests.
#[test]
fn test_config_save_options_zero_are_rejected() {
    assert!(load("save_interval_ms = 0").is_err());
    assert!(load("max_write_buffer_mb = 0").is_err());
}

#[test]
fn test_config_max_key_bytes_not_set_is_lmdb_limit() {
    assert_eq!(load("").unwrap().max_key_bytes, LMDB_MAX_KEY_BYTES);
    assert_eq!(DLmdbConfig::new("data").max_key_bytes, LMDB_MAX_KEY_BYTES);
}

/// A larger limit would let in keys that LMDB cannot store.
#[test]
fn test_config_max_key_bytes_outside_lmdb_limit_is_rejected() {
    assert_eq!(load("max_key_bytes = 1").unwrap().max_key_bytes, 1);
    assert_eq!(load("max_key_bytes = 511").unwrap().max_key_bytes, 511);
    for bad in [0, 512] {
        let error = load(&format!("max_key_bytes = {bad}")).err().expect("rejected");
        assert!(error.to_string().contains("max_key_bytes"), "{error}");
    }
}
