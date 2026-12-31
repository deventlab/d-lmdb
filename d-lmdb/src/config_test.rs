use super::DLmdbConfig;
use super::LMDB_MAX_KEY_BYTES;

const MIB: usize = 1024 * 1024;

fn load(lmdb_options: &str) -> crate::Result<DLmdbConfig> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d-lmdb.toml");
    std::fs::write(
        &path,
        format!("[lmdb]\ndata_dir = \"data\"\n{lmdb_options}\n"),
    )
    .unwrap();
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
