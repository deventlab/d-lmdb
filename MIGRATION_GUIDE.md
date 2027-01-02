# Migration Guide for d-lmdb

## Upgrading to v0.3.0

v0.2.0 and v0.3.0 nodes cannot run in the same cluster: v0.2.0 does not understand the new writes in the Raft log.

1. In the config file, rename the section `[lmdb]` to `[d-lmdb]`.
2. If `max_key_bytes` is set, it must be 1 to 511. Change it or remove it.
3. If you store many keys with a TTL, make sure `map_size_gb` leaves free space. The first start adds a list of these keys, and fails if it does not fit.
4. Stop all nodes.
5. Upgrade all nodes with their new config files, then start them.

`compare_and_swap` now takes `Option<&[u8]>` for both values. Write `Some(b"new")` instead of `b"new"`, and `Some(b"old")` instead of `Some("old")`. After all nodes run v0.3.0, you can delete an unchanged key with `compare_and_swap(key, Some(b"old"), None)`.

Do not go back to v0.2.0 with the same data: it starts without an error, but values can be lost. From v0.3.0 on, d-lmdb does not open data in a format newer than it supports. If you see this error, use a newer d-lmdb version.

If you use TTL, keep the clocks of all nodes in sync, for example with NTP.

The upgrade does not repair data that already differs between nodes (#16). This can affect keys that had a TTL in v0.2.0 and were then written again. After the upgrade, and before your application writes again, write each of these keys once more, even if all nodes return the same value, because reads do not show the expiry time:

- `put_with_ttl` if the key must expire. Use the time it has left, not the original TTL.
- `put` if it must not expire
- `delete` if it should be gone
