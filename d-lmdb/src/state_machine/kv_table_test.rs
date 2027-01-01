use heed::Env;
use heed::EnvOpenOptions;
use heed::RoTxn;
use heed::types::Bytes as LmdbBytes;
use tempfile::TempDir;

use super::DB_KV;
use super::KvTable;
use super::MAX_REMOVED_PER_WRITE;
use crate::config::LMDB_MAX_KEY_BYTES;
use crate::state_machine::value::Value;

fn open_env() -> (Env, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let env = unsafe { EnvOpenOptions::new().max_dbs(3).open(dir.path()).unwrap() };
    (env, dir)
}

fn ttl(expires_at: u64) -> Vec<u8> {
    Value::encode_ttl(b"v", Some(expires_at))
}

/// The expiry list, in order.
fn listed(
    table: &KvTable,
    txn: &RoTxn,
) -> Vec<(u64, Vec<u8>)> {
    table
        .by_expiry
        .iter(txn)
        .unwrap()
        .map(|item| {
            let (time, key) = item.unwrap();
            (u64::from_be_bytes(time.try_into().unwrap()), key.to_vec())
        })
        .collect()
}

/// An old entry left on the list would delete the new value.
#[test]
fn test_put_and_delete_keep_only_the_current_expiry_listed() {
    let (env, _dir) = open_env();
    let mut txn = env.write_txn().unwrap();
    let table = KvTable::open(&env, &mut txn).unwrap();

    table.put(&mut txn, b"a", &ttl(10)).unwrap();
    table.put(&mut txn, b"b", &ttl(10)).unwrap();
    table.put(&mut txn, b"a", &ttl(20)).unwrap();
    assert_eq!(
        listed(&table, &txn),
        [(10, b"b".to_vec()), (20, b"a".to_vec())]
    );

    table.put(&mut txn, b"a", &Value::encode_raw(b"v")).unwrap();
    table.delete(&mut txn, b"b").unwrap();
    assert_eq!(listed(&table, &txn), []);
}

#[test]
fn test_remove_expired_removes_up_to_and_including_the_write_time() {
    let (env, _dir) = open_env();
    let mut txn = env.write_txn().unwrap();
    let table = KvTable::open(&env, &mut txn).unwrap();
    // 255 and 256 are in the wrong order if the time is not stored big-endian.
    for (key, expires_at) in [(b"a", 255), (b"b", 256), (b"c", 257)] {
        table.put(&mut txn, key, &ttl(expires_at)).unwrap();
    }
    table.put(&mut txn, b"d", &Value::encode_raw(b"v")).unwrap();

    table.remove_expired(&mut txn, 256).unwrap();

    let left: Vec<_> = [b"a", b"b", b"c", b"d"]
        .into_iter()
        .filter(|key| table.values.get(&txn, *key).unwrap().is_some())
        .collect();
    assert_eq!(left, [b"c", b"d"]);
    assert_eq!(listed(&table, &txn), [(257, b"c".to_vec())]);
}

#[test]
fn test_remove_expired_stops_at_the_limit_and_continues_later() {
    let (env, _dir) = open_env();
    let mut txn = env.write_txn().unwrap();
    let table = KvTable::open(&env, &mut txn).unwrap();
    for n in 0..MAX_REMOVED_PER_WRITE + 1 {
        table.put(&mut txn, n.to_string().as_bytes(), &ttl(1)).unwrap();
    }

    table.remove_expired(&mut txn, 1).unwrap();
    assert_eq!(table.values.len(&txn).unwrap(), 1);
    table.remove_expired(&mut txn, 1).unwrap();
    assert_eq!(table.values.len(&txn).unwrap(), 0);
}

#[test]
fn test_longest_key_can_expire() {
    let (env, _dir) = open_env();
    let mut txn = env.write_txn().unwrap();
    let table = KvTable::open(&env, &mut txn).unwrap();
    let key = [b'k'; LMDB_MAX_KEY_BYTES];
    table.put(&mut txn, &key, &ttl(1)).unwrap();

    table.remove_expired(&mut txn, 1).unwrap();

    assert_eq!(table.values.get(&txn, &key).unwrap(), None);
}

/// Data from v0.2.0 has no expiry list. Without it, those keys would stay on disk forever.
#[test]
fn test_open_lists_keys_stored_by_an_older_version() {
    let (env, _dir) = open_env();
    let mut txn = env.write_txn().unwrap();
    let old = env.create_database::<LmdbBytes, LmdbBytes>(&mut txn, Some(DB_KV)).unwrap();
    old.put(&mut txn, b"a", &ttl(1)).unwrap();
    old.put(&mut txn, b"b", &Value::encode_raw(b"v")).unwrap();

    let table = KvTable::open(&env, &mut txn).unwrap();

    assert_eq!(listed(&table, &txn), [(1, b"a".to_vec())]);
}
