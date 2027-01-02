# Power-loss test

Three d-lmdb nodes lose power again and again while clients write. Afterwards, every write that a client was told had succeeded must still be there, and all nodes must hold the same data.

```sh
make power-loss-test
```

It needs Docker and runs a privileged container, because it creates a virtual disk. The Linux kernel must support device mapper. The first run also compiles d-lmdb. The build stays in a Docker volume; `docker volume rm d-lmdb-power-loss` deletes it.

## How it works

1. The data of all nodes is on a virtual disk.
2. While clients write, the disk starts to refuse every read and write. Then all nodes are killed.
3. The disk comes back with only the data that had reached it. Data that was only in memory is lost.
4. The nodes start again, and the clients go on.

`make power-loss-test NO_SYNC=1` breaks the Raft log on purpose: it no longer waits for the disk. This run passes only if the test finds a write that is lost on all nodes or on one of them.

`D_LMDB_CRASH_ROUNDS` sets the number of power losses, 20 by default.

## Not covered

- A disk that says data is saved when it is not.
- A disk that writes only part of a block.
- Data that reached the disk but is still in the cache of the disk itself.
- Other file systems than ext4, or a separate disk for each node. Here all nodes share one.
- Power loss on macOS. The nodes run on Linux.
