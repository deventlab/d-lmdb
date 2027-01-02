# d-lmdb-server

---

d-lmdb-server is for developers who want distributed, LMDB-backed key-value
storage as a standalone service — no Rust, no embedding, no client library.

It wraps [d-lmdb](../d-lmdb) behind HTTP+JSON: writes go through Raft
consensus and are replicated across nodes, reads stay local by default.

Run it as a standalone service and talk to it over plain HTTP from any language.

> **Docker image**: `deventlab/d-lmdb` | **Service name**: `d-lmdb-server`
> The image name is kept short; the service name matches the server binary.

## Quick Start

### Single node

```bash
docker rm -f d-lmdb 2>/dev/null   # clean up from a previous run
docker run -d --name d-lmdb -p 8080:8080 -v d-lmdb-data:/data deventlab/d-lmdb
sleep 3                            # wait for bootstrap
curl -s -o /dev/null -w 'PUT: %{http_code}\n' -X PUT localhost:8080/kv/hello -d world
# PUT: 204
curl "localhost:8080/kv/hello"
# world
```

No config needed for the first run. A single-node TOML is auto-generated
on first start. Mount a custom config at `/etc/dlmdb/config.toml` or set
`-e CONFIG=/path` to override.

### 3-node HA cluster

```bash
git clone https://github.com/deventlab/d-lmdb.git && cd d-lmdb
docker pull deventlab/d-lmdb:latest
docker tag deventlab/d-lmdb:latest d-lmdb-server:compose   # compose uses this local tag
docker compose down -v 2>/dev/null
docker compose up -d
sleep 10   # wait for leader election + HAProxy health checks
```

**Verify the cluster is healthy:**

```bash
# All 3 nodes running?
docker compose ps

# Find the leader (one returns 200, the others 503)
curl -s -o /dev/null -w 'node1: %{http_code}\n' localhost:18081/primary
curl -s -o /dev/null -w 'node2: %{http_code}\n' localhost:18082/primary
curl -s -o /dev/null -w 'node3: %{http_code}\n' localhost:18083/primary

# Write and read through HAProxy (linearizable — avoids stale follower)
curl -s -o /dev/null -w 'PUT: %{http_code}\n' -X PUT localhost:8080/kv/hello -d world
curl "localhost:8080/kv/hello?level=linearizable"
```

**See it survive a leader crash:**

```bash
docker compose kill -s KILL node1   # replace with whichever node is leader
sleep 5
curl -s -o /dev/null -w 'PUT: %{http_code}\n' -X PUT localhost:8080/kv/post-failover -d alive
curl "localhost:8080/kv/post-failover?level=linearizable"
# alive — client never had to know anything changed
```

`compose/smoke-test.sh` automates this entire walkthrough including failover.

## API

| Method   | Path        |                                                  |
| -------- | ----------- | ------------------------------------------------ |
| `PUT`    | `/kv/{key}` | Write, body = raw value bytes. `204` on success. |
| `GET`    | `/kv/{key}` | Read. `200` + raw body, or `404`.                |
| `DELETE` | `/kv/{key}` | Delete. `204` — idempotent.                      |
| `GET`    | `/primary`  | `200` on leader, else `503`.                     |
| `GET`    | `/replica`  | `200` on follower, else `503`.                   |
| `GET`    | `/status`   | `{leader, members, learners, committed_index}`.  |

**`GET ?level=`** picks read consistency:

| `level`             | Meaning                                                                                  |
| ------------------- | ---------------------------------------------------------------------------------------- |
| absent / `eventual` | Local read, fast, may be briefly stale. Default.                                         |
| `linearizable`      | Confirmed via Raft — always current, slower. Requires the leader.                        |
| `lease`             | Leader-lease optimized — as current as linearizable, but faster when the lease is valid. |

## Errors

Every non-2xx response is JSON: `{"error":"...","leader_hint":{...},"trace_id":"..."}`.
`leader_hint` and `trace_id` are included only when relevant; extractor-level
rejections are normalized into the same shape.

- `400` = client error, for example a key longer than 511 bytes
- `503` = not leader / cluster unavailable / write timed out, retry. A write that timed out may or may not have been applied: check before you retry it.
- `500` = server error; check `trace_id` in logs

## Config (`config.toml`, see `config.example.toml`)

```toml
[cluster]
node_id = 1
listen_address = "0.0.0.0:9081"
db_root_dir = "/data/raft"
log_dir = "/data/logs"
# initial_cluster = [...]   # required for multi-node; see compose/node1/config.toml

[d-lmdb]
data_dir = "/data/lmdb"
map_size_gb = 10
raft_log_size_mb = 1024
save_interval_ms = 100
max_write_buffer_mb = 32

[http]
listen_address = "0.0.0.0:8080"
```

`raft_log_size_mb` is the space for the Raft log. The log shrinks only after a
snapshot, by default every 10,000 entries, so large values need more space. A
node whose log is full stops and keeps its data: raise the value and restart it.
Nodes with the same settings fill up together, so raise it on all of them.

Applied writes are collected in memory for `save_interval_ms`, or less when many
are waiting, and then saved to LMDB. They wait longer if the previous save is still
running. A longer time means fewer disk flushes, but a slower restart after a
crash. No acknowledged write is lost: the Raft log already has it.

When `max_write_buffer_mb` of writes are waiting, new writes wait too. The node
can use several times this memory, most of all with many small writes to random
keys. Lower it if memory is short. Each node can use its own values.

Path via `d-lmdb-server serve --config <path>`, or the `CONFIG` env var
(what Docker uses). `d-lmdb-server healthcheck` probes `/status`.

## High Availability

Put a load balancer in front of an odd number of nodes (3+). Route
`PUT`/`DELETE` and `GET ?level=linearizable|lease` to whichever node's
`/primary` returns `200`. Plain `GET` can be round-robined across live
nodes because reads stay local by default. `compose/haproxy.cfg` is a
working reference; `compose/smoke-test.sh` proves the failover story.
