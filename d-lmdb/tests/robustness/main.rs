//! Three nodes under constant writes while something breaks them.
//!
//! No acknowledged write may be lost, and all nodes must end with the same data.
//!
//! `D_LMDB_CRASH_SEED` repeats the choice of nodes and delays of a run, but not its exact timing.
//! `D_LMDB_CRASH_ROUNDS` sets the number of rounds.

mod cluster;
mod kill;
mod power_loss;
mod run;

/// Not a test: the body of each node process, see `cluster::run_node`.
#[test]
#[ignore = "started by the other tests as a node process"]
fn cluster_node_process() {
    cluster::run_node();
}
