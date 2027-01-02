#!/bin/sh
# A virtual disk that can lose power. Needs root, run it only in the test container.
#
#   disk.sh create    make the disk and mount it
#   disk.sh cut       from now on every read and write fails, as if the power was gone
#   disk.sh restore   bring the disk back with only the data it had at the cut
#   disk.sh remove    unmount the disk and delete it
set -eu
# Every command is short. Ctrl-C must not stop it halfway, or parts of the disk stay behind.
trap '' INT TERM

# Containers share the kernel, so each one needs its own name.
NAME=d-lmdb-power-loss-$(hostname)
DEVICE=/dev/mapper/$NAME
IMAGE=/var/tmp/$NAME.img
MOUNT=${D_LMDB_TEST_DISK:?}
STATE=/var/tmp/$NAME.loop

# --nolockfs: without it, Linux first writes everything in memory to the disk.
use_table() {
    dmsetup load $NAME --table "$1"
    dmsetup suspend --noudevsync --nolockfs $NAME
    dmsetup resume --noudevsync $NAME
}

good_table() {
    loop=$(cat $STATE)
    echo "0 $(blockdev --getsz "$loop") linear $loop 0"
}

case $1 in
create)
    truncate -s 4G $IMAGE
    number=$(losetup -f | tr -dc 0-9)
    [ -e "/dev/loop$number" ] || mknod "/dev/loop$number" b 7 "$number"
    losetup "/dev/loop$number" $IMAGE
    echo "/dev/loop$number" > $STATE
    dmsetup create --noudevsync $NAME --table "$(good_table)"
    rm -f $DEVICE
    # shellcheck disable=SC2046
    mknod $DEVICE b $(dmsetup info -c --noheadings --separator ' ' -o major,minor $NAME)
    mkfs.ext4 -q $DEVICE
    mkdir -p "$MOUNT"
    mount $DEVICE "$MOUNT"
    ;;
cut)
    use_table "0 $(blockdev --getsz $DEVICE) error"
    ;;
restore)
    # The disk is still cut here, so what is only in memory is lost.
    umount "$MOUNT"
    use_table "$(good_table)"
    blockdev --flushbufs $DEVICE
    mount $DEVICE "$MOUNT"
    ;;
remove)
    # A stop in the middle of a cut leaves the disk suspended, and umount would hang.
    dmsetup resume --noudevsync $NAME || true
    # After Ctrl-C the nodes may still be stopping. Linux then removes the disk when they are gone.
    umount --lazy "$MOUNT" || true
    dmsetup remove --noudevsync --deferred $NAME || true
    losetup -d "$(cat $STATE)" || true
    rm -f $IMAGE $STATE
    ;;
*)
    echo "unknown command: $1" >&2
    exit 2
    ;;
esac
