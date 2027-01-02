# d-lmdb

![status](https://img.shields.io/badge/status-beta-yellow)
[![CI](https://github.com/deventlab/d-lmdb/actions/workflows/ci.yml/badge.svg)](https://github.com/deventlab/d-lmdb/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/deventlab/d-lmdb/graph/badge.svg)](https://codecov.io/gh/deventlab/d-lmdb)
[![Docker Pulls](https://img.shields.io/docker/pulls/deventlab/d-lmdb)](https://hub.docker.com/r/deventlab/d-lmdb)
![Static Badge](https://img.shields.io/badge/license-MIT%20%7C%20Apache--2.0-blue)
[![DeepWiki](https://img.shields.io/badge/DeepWiki-d--lmdb-blue.svg?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAACwAAAAyCAYAAAAnWDnqAAAAAXNSR0IArs4c6QAAA05JREFUaEPtmUtyEzEQhtWTQyQLHNak2AB7ZnyXZMEjXMGeK/AIi+QuHrMnbChYY7MIh8g01fJoopFb0uhhEqqcbWTp06/uv1saEDv4O3n3dV60RfP947Mm9/SQc0ICFQgzfc4CYZoTPAswgSJCCUJUnAAoRHOAUOcATwbmVLWdGoH//PB8mnKqScAhsD0kYP3j/Yt5LPQe2KvcXmGvRHcDnpxfL2zOYJ1mFwrryWTz0advv1Ut4CJgf5uhDuDj5eUcAUoahrdY/56ebRWeraTjMt/00Sh3UDtjgHtQNHwcRGOC98BJEAEymycmYcWwOprTgcB6VZ5JK5TAJ+fXGLBm3FDAmn6oPPjR4rKCAoJCal2eAiQp2x0vxTPB3ALO2CRkwmDy5WohzBDwSEFKRwPbknEggCPB/imwrycgxX2NzoMCHhPkDwqYMr9tRcP5qNrMZHkVnOjRMWwLCcr8ohBVb1OMjxLwGCvjTikrsBOiA6fNyCrm8V1rP93iVPpwaE+gO0SsWmPiXB+jikdf6SizrT5qKasx5j8ABbHpFTx+vFXp9EnYQmLx02h1QTTrl6eDqxLnGjporxl3NL3agEvXdT0WmEost648sQOYAeJS9Q7bfUVoMGnjo4AZdUMQku50McDcMWcBPvr0SzbTAFDfvJqwLzgxwATnCgnp4wDl6Aa+Ax283gghmj+vj7feE2KBBRMW3FzOpLOADl0Isb5587h/U4gGvkt5v60Z1VLG8BhYjbzRwyQZemwAd6cCR5/XFWLYZRIMpX39AR0tjaGGiGzLVyhse5C9RKC6ai42ppWPKiBagOvaYk8lO7DajerabOZP46Lby5wKjw1HCRx7p9sVMOWGzb/vA1hwiWc6jm3MvQDTogQkiqIhJV0nBQBTU+3okKCFDy9WwferkHjtxib7t3xIUQtHxnIwtx4mpg26/HfwVNVDb4oI9RHmx5WGelRVlrtiw43zboCLaxv46AZeB3IlTkwouebTr1y2NjSpHz68WNFjHvupy3q8TFn3Hos2IAk4Ju5dCo8B3wP7VPr/FGaKiG+T+v+TQqIrOqMTL1VdWV1DdmcbO8KXBz6esmYWYKPwDL5b5FA1a0hwapHiom0r/cKaoqr+27/XcrS5UwSMbQAAAABJRU5ErkJggg==)](https://deepwiki.com/deventlab/d-lmdb)

## What This Is

d-lmdb is a key-value store that keeps a copy of your data on every node. It uses [LMDB](https://www.symas.com/lmdb) for storage and [d-engine](https://github.com/DEventLab/d-engine) for replication. Use it inside your Rust program, or as a server over HTTP.

## Choose your path

|           | `d-lmdb` (library)                                       | `d-lmdb-server` (service)                         |
| --------- | -------------------------------------------------------- | ------------------------------------------------- |
| You are   | writing Rust, embedding the store in your process        | running any language, want a standalone service   |
| You get   | in-process calls, no HTTP hop                            | HTTP+JSON over the network, standalone deployment |
| Trade-off | replicated writes add a network round-trip vs plain LMDB | one extra HTTP hop vs embedded `d-lmdb`           |

→ Rust, embedded: [`d-lmdb/README.md`](./d-lmdb/README.md)  
→ HTTP, standalone: [`d-lmdb-server/README.md`](./d-lmdb-server/README.md)

---

## What this solves

- **Replication → High Availability.** d-engine adds an optional replicated write path, turning a single-node embedded store into a quorum-tolerant system.
- **Durable writes.** A write returns success only after a majority of nodes have it on disk, in the Raft log.

## What this doesn't solve

- **Write throughput will not improve.** A local LMDB write is one fsync; a d-lmdb write pays a network round-trip plus a quorum fsync — this trades latency and throughput for availability and consistency.
- **No sharding.** d-engine replicates data, it doesn't partition it — every node stores the full dataset. If your data doesn't fit on one node's LMDB, d-lmdb won't help.
- **LMDB's own constraints are untouched.** d-lmdb wraps LMDB, it doesn't fix it — map-size limits, single-writer-per-node, and long-lived-reader map growth are all still there.

## Repository layout

- [`d-lmdb/`](./d-lmdb) — the Rust library
- [`d-lmdb-server/`](./d-lmdb-server) — the HTTP server binary + Docker image
- [`compose/`](./compose) — 3-node HA cluster reference (HAProxy + smoke test)
- [`examples/`](./examples) — runnable single-node / three-node examples using the library directly
- [`power-loss-test/`](./power-loss-test) — cuts the power of three nodes while clients write

## Project Status

**Beta.** Ready to try in your project. The API can still change before 1.0.

- **Tested here:** nodes killed again and again with `kill -9` while clients write, a full Raft log, restarts and snapshots.
- **Simulated here:** all nodes lose power at once while clients write, see [`power-loss-test/`](./power-loss-test). It does not cover faulty disks.
- **Tested in d-engine, with its own storage:** network partitions, frozen nodes and power loss. See its [guarantees](https://github.com/DEventLab/d-engine/blob/main/GUARANTEES.md).
- **Not tested yet with d-lmdb itself:** network partitions and frozen nodes.

Test it with your own workload before you store important data. Issues, discussions, and PRs are welcome.

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option. Built on [d-engine](https://github.com/DEventLab/d-engine) (Apache-2.0 / MIT) and [LMDB](https://www.symas.com/lmdb) (OpenLDAP Public License) — see [NOTICES](NOTICES).
