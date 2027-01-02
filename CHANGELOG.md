# Changelog

All notable changes to this project will be documented in this file.

---

## [v0.3.0] - 2026-XX-XX

### Upgrading from v0.2.0

- **No rolling upgrade.** Stop all nodes, upgrade them, then start them again. See [MIGRATION_GUIDE.md](./MIGRATION_GUIDE.md#upgrading-to-v030).
- **Rename `[lmdb]` to `[d-lmdb]` in the config file.** The node does not start with the old name.
- **Check `max_key_bytes`.** A value of 0 or over 511 now stops the node at startup.

### Fixed

- **Nodes could store different data after a key expired** (#16). A read deleted the expired key on one node only, so a later `put_if_absent` could succeed there and fail on the others. All nodes now use the time of the write to decide whether a key has expired.
- **`put_if_absent` and `compare_and_swap` with TTL keys** (#16): an expired key now counts as absent, and a key that has not expired can be swapped by its value.
- **Expired keys that nobody read stayed on disk** (#16). Each write now removes up to 100 of them; a `delete`, or a batch of only deletes, removes none.
- **An invalid key could stop the whole cluster** (#30). Empty keys and keys over 511 bytes now return an error.
- **An older version could open newer data and lose values** (#34). d-lmdb now returns an error if the data, or a snapshot from another node, has a newer format.
- **Memory use grew with every write** (#36), until the node restarted or installed a snapshot.
- **Writes waited for the disk too often** (#38). Writes that arrive together now share one disk flush, and LMDB is updated in the background. A write still returns success only after a majority of nodes have it on disk.
- **`scan_range_rev` with a limit of 0 returned one entry** (#38). It now returns none.

### Added

- **Watch a key or a prefix** (#27): `watch` and `watch_prefix`.
- **Know when the leader changes** (#29): `watch_leader`.
- **Raft log size** (#25): `raft_log_size_mb` in `[d-lmdb]`, default 1024.
- **Delete a key only if it is unchanged** (#42): `compare_and_swap(key, Some(b"old"), None)`. Use it only after all nodes run v0.3.0.
- **Save settings** (#38): `save_interval_ms`, default 100, and `max_write_buffer_mb`, default 32, in `[d-lmdb]`.

### Breaking changes

- The config section `[lmdb]` is now `[d-lmdb]` (#38).
- `compare_and_swap` takes `Option<&[u8]>` for both values (#42). Write `Some(b"new")` instead of `b"new"`.
- `max_key_bytes` must be 1 to 511 (#30).
- An empty key returns the new error `Error::EmptyKey` (#30).
- Reads no longer remove expired keys, so `len()` counts them until a later write removes them. A `delete`, or a batch of only deletes, does not (#16).
