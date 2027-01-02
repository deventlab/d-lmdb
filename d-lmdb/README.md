# d-lmdb

---

d-lmdb is for Rust developers who want LMDB as their storage engine, with
distributed fault tolerance built in. It replicates LMDB across nodes (via
Raft consensus): reads stay local and synchronous, writes are replicated and
strongly consistent.

## Migration from LMDB

Most read code doesn't change:

```rust
// LMDB (before)
let val = txn.get(db, &key)?;

// d-lmdb (after)
let val = db.get(&key)?;   // still sync, still local
```

The one change that cannot be avoided: writes are async. d-lmdb must run inside a Tokio async runtime, because
committing a write means coordinating with other nodes through Raft before returning to the caller.
Reads are synchronous and can be called from any context.

```rust
// d-lmdb writes
db.put(b"user:1", b"alice").await?;
db.delete(b"user:1").await?;
```

## API

```rust
// Open a node
let db = DLmdb::open("./data").await?;                   // single-node: just a data directory
let db = DLmdb::open_from_file("config.toml").await?;    // multi-node: config declares peers
db.wait_ready(Duration::from_secs(5)).await?;             // block until a leader is elected

// Reads — sync, no await, bypass Raft entirely
let val  = db.get(b"user:1")?;
let ok   = db.exists(b"user:1")?;
let n    = db.len();
let many = db.get_multi(&[b"k1", b"k2"])?;

// Scans — sync, bounded
let all  = db.scan_all(Some(1000))?;
let page = db.scan_prefix(b"user:", None, Some(100))?;
let next = db.scan_prefix(b"user:", Some(last_key), Some(100))?;  // pagination
let rng  = db.scan_range(b"user:2024:", b"user:2025:", Some(500))?;
let rev  = db.scan_range_rev(b"log:", b"log:~", Some(20))?;       // last 20, descending

// Linearizable read — async, one Raft round trip
let val = db.get_linearizable(b"key").await?;

// Writes — async, go through Raft
db.put(b"key", b"value").await?;
db.put_with_ttl(b"session:1", b"token", 3600).await?;      // expires after ttl_secs
db.delete(b"key").await?;
db.put_if_absent(b"lock", b"owner").await?;                 // returns bool
db.compare_and_swap(b"k", Some(b"old"), Some(b"new")).await?;   // returns bool
db.compare_and_swap(b"lock", Some(b"owner"), None).await?;      // delete only if unchanged
db.batch(vec![
    BatchOp::Insert { key: b"a".to_vec(), value: b"1".to_vec() },
    BatchOp::Delete { key: b"b".to_vec() },
]).await?;

// Watch — get told when a key changes, on any node
let mut watcher = db.watch(b"config")?;                     // one key
let mut watcher = db.watch_prefix(b"/tasks/")?;             // must start and end with '/'
while let Some(event) = watcher.recv().await? { /* Put, Delete, Canceled or Progress */ }

// Leader — get told when it changes, on any node
let mut leader = db.watch_leader();                         // holds Option<LeaderInfo>
leader.changed().await?;                                    // returns an error when the node was closed

// Cluster / lifecycle
db.leader();           // Option<LeaderInfo>
db.is_leader();        // bool
db.cluster_info();     // MembershipSnapshot
db.close().await?;     // graceful shutdown
```

## Read Consistency

d-lmdb exposes the tradeoff explicitly:

| Method                  | Consistency  | When to use                                                   |
| ----------------------- | ------------ | ------------------------------------------------------------- |
| `get(key)`              | Eventual     | Default — local read, may lag the leader by replication delay |
| `get_linearizable(key)` | Linearizable | When you need read-your-writes after a concurrent write       |

## TTL and clocks

TTL uses the system clock. Keep the clocks of all nodes in sync, for example with NTP.
If a clock is wrong, keys can expire too early or too late. Keys without a TTL are not affected.

Reads do not return expired keys. Later writes remove them from disk; a `delete`, or a batch of only deletes, does not.

## Watch

A watch tells you that a key changed, so you do not have to scan all the time.

1. Call `watch_prefix("/tasks/")`.
2. Scan `/tasks/` once, to find what is already there.
3. Call `recv()` in a loop to get each new change.
4. If you receive `Canceled`, some changes were missed. Start again from step 1.

A watch can miss changes without telling you, for example when a node was offline and catches up. So also scan from time to time, for example once a minute.

You are not told when a key expires.

See the documentation of `Watcher` for a complete example.

## Run a job only on the leader

`watch_leader()` tells you when the leader changes, so you do not have to call `is_leader()` again and again.

1. Look at the current value. If this node leads, read your data again and start the job. If not, stop it.
2. Wait for `changed()`, then do step 1 again. Compare the `term`, not only the `leader_id`: this node may have lost the lead and won it again.
3. If `changed()` returns an error, the node was closed. Stop the job.

To read your data as the new leader, call `get_linearizable` once for any key, then scan. The scan then shows every write that an earlier leader has acknowledged.

For a short time after a change, two nodes may run the job, because the old leader can learn of the change later. Save results with `compare_and_swap`, so that only one of them counts.

If a node stops because of an error, it is not told. The other nodes still choose a new leader and are told.

See the documentation of `watch_leader` for a complete example.

## Architecture

d-engine runs **embedded** — no separate server process. Reads bypass consensus entirely and use the local data: LMDB, plus committed writes that are still in memory.

```txt
Your Process
    │
    ├─ db.get(key)  ─────────────────────────► local LMDB  (sync, local read)
    │
    └─ db.put(key, val) ──► d-engine Raft ──► local LMDB  (async, replicated)
                             leader election
                             log replication
                             quorum commit
```

Both the Raft WAL and the KV state machine use LMDB, in two independent environments:

```txt
data_dir/
├── raft/   ← LMDB env for Raft log + hard state
└── lmdb/   ← LMDB env for user KV data
```

## Features

- Strongly consistent writes via Raft — no split-brain
- Sync reads from local LMDB — no network round trip
- Linearizable reads available on demand via `get_linearizable`
- Single storage engine: LMDB only, for both Raft log and KV data
- Embedded mode — runs inside your process, no separate server to operate

## Save settings

Applied writes stay in memory for a short time before they are saved to LMDB. No acknowledged write is lost in a crash: the Raft log already has it. You can change this in `[d-lmdb]`:

| Option                | Default | Meaning                                                                                                                                                                                                                   |
| --------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `save_interval_ms`    | 100     | How long writes are collected before a save starts. It starts earlier when many are waiting, and later if the previous save is still running. A longer time means fewer disk flushes, but a slower restart after a crash. |
| `max_write_buffer_mb` | 32      | When this much is waiting, new writes wait too. The node can use several times this memory. Lower it if memory is short.                                                                                                  |

## Failure Behavior

- If no leader is elected yet, writes block until `wait_ready()` completes or timeout.
- If the leader is unreachable, `put()`/`delete()` return an error — the caller must retry.
- If the Raft log is full, the node stops and writes return an error. Raise `raft_log_size_mb` in `[d-lmdb]` (default 1024) and restart the process; acknowledged writes are kept.
- A key must be 1 to 511 bytes, and a value at most 1 MiB by default. Other writes return an error and change nothing. You can lower the key limit with `max_key_bytes`, or change the value limit with `max_value_bytes`, in `[d-lmdb]`.
- Reads never fail due to leader unavailability (they bypass Raft entirely).
