use super::DLmdbConfig;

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
