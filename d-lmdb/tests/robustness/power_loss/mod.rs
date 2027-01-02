//! All nodes lose power at once. See `README.md` in this directory.

use crate::cluster::NODES;
use crate::run::NEW_KEYS_AND_SWAPS;
use crate::run::Run;
use crate::run::rounds;

/// Unlike a kill, this also loses what the operating system had not written to the disk yet.
#[test]
#[ignore = "needs a virtual disk, run `make power-loss-test`"]
fn test_acked_writes_power_lost_on_all_nodes_survive() {
    let mut run = Run::start("power loss", &NEW_KEYS_AND_SWAPS);
    for _ in 0..rounds(20) {
        run.sleep_up_to(1_000);
        run.cluster.lose_power();
        (0..NODES).for_each(|node| run.cluster.restart(node));
        run.writers.wait_acked(1);
    }
    run.verify();
}
