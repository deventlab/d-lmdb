#!/bin/sh
# Runs inside the container, see README.md.
set -eu

export D_LMDB_TEST_DISK=/mnt/power-loss
export CARGO_TARGET_DIR=/cache/target CARGO_HOME=/cache/cargo
here=$(dirname "$0")
test=power_loss::test_acked_writes_power_lost_on_all_nodes_survive
run_test() {
    cargo test --locked -p d-lmdb --test robustness -- \
        --ignored --exact --nocapture $test
}

# Without this, a renamed test would not run, and cargo would still report success.
cargo test --locked -p d-lmdb --test robustness -- --ignored --list | grep -x "$test: test"
trap '"$here/disk.sh" remove' EXIT
trap 'exit 1' INT TERM
"$here/disk.sh" create

# Check the disk itself: a cut must lose exactly what was not synced.
echo saved > $D_LMDB_TEST_DISK/synced
sync
echo lost > $D_LMDB_TEST_DISK/not-synced
"$here/disk.sh" cut
"$here/disk.sh" restore
if [ ! -s $D_LMDB_TEST_DISK/synced ] || [ -s $D_LMDB_TEST_DISK/not-synced ]; then
    echo "FAIL: the virtual disk does not behave like a power loss"
    exit 1
fi

if [ "${NO_SYNC:-}" != 1 ]; then
    run_test
    exit
fi

gcc -shared -fPIC -O1 -o /tmp/no-sync.so "$here/no-sync.c" -ldl
if LD_PRELOAD=/tmp/no-sync.so run_test > /tmp/out 2>&1; then
    cat /tmp/out
    echo "FAIL: the Raft log did not wait for the disk, and the test did not notice"
    exit 1
fi
cat /tmp/out
# A write can also be lost on one node only.
if ! grep -qE "^(acknowledged write lost|nodes 1 and [23] differ)" /tmp/out; then
    echo "FAIL: the test failed, but not because a write was lost"
    exit 1
fi
echo "ok: the test notices lost writes"
