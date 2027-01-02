//! Nodes are killed with SIGKILL, or the Raft log of one or all nodes has no space left.
//!
//! After a kill, the operating system still saves what the node had written. Only `power_loss`
//! loses that too.

use std::thread;
use std::time::Duration;

use crate::cluster::Cluster;
use crate::cluster::DEFAULT_LOG_MB;
use crate::cluster::NODES;
use crate::cluster::SNAPSHOT_EVERY;
use crate::cluster::Work;
use crate::cluster::history::Op;
use crate::cluster::history::Outcome;
use crate::cluster::wait_for;
use crate::run::NEW_KEYS_AND_SWAPS;
use crate::run::Run;
use crate::run::rounds;

/// 64 KiB values fill a log of this size after about 100 writes.
const SMALL_LOG_MB: usize = 8;
const LARGE_VALUES: [Work; 4] = [Work::NewKeys {
    value_bytes: 64 * 1024,
}; 4];

#[test]
fn test_acked_writes_follower_killed_repeatedly_survive() {
    let mut run = Run::start("follower", &NEW_KEYS_AND_SWAPS);
    for _ in 0..rounds(15) {
        run.sleep_up_to(600);
        let follower = (run.cluster.leader() + 1 + run.random(NODES - 1)) % NODES;
        run.cluster.kill(follower);
        run.sleep_up_to(300);
        run.cluster.restart(follower);
        run.cluster.wait_caught_up(follower);
    }
    run.verify();
}

/// The other two nodes must also go on accepting writes while the old leader is down.
#[test]
fn test_acked_writes_leader_killed_repeatedly_survive() {
    let mut run = Run::start("leader", &NEW_KEYS_AND_SWAPS);
    for _ in 0..rounds(10) {
        run.sleep_up_to(600);
        let leader = run.cluster.leader();
        run.cluster.kill(leader);
        run.writers.wait_acked(1);
        run.cluster.restart(leader);
        run.cluster.wait_caught_up(leader);
    }
    run.verify();
}

/// `watch_leader` tells a node that it leads. One linearizable read and a scan must then show every
/// write that the killed leader has acknowledged.
#[test]
fn test_new_leader_told_by_watch_reads_all_acked_writes_of_the_killed_one() {
    let cluster = Cluster::start();
    for round in 0..rounds(4) {
        let old = cluster.leader();
        let mut ops = cluster.write_burst(old, &round.to_string());
        cluster.kill(old);

        let read = cluster.first_read_of_new_leader(old);

        ops.retain(|op| op.outcome == Outcome::Acked);
        assert!(!ops.is_empty(), "round {round}: no write was acknowledged");
        for op in ops {
            assert_eq!(
                read.get(&op.key),
                Some(&op.value),
                "round {round}, {}",
                op.key
            );
        }
        cluster.restart(old);
        cluster.wait_caught_up(old);
    }
}

/// The node is down until the others have purged the entries it needs, and is killed once more
/// while it catches up.
#[test]
fn test_acked_writes_node_returns_after_log_purge_survive() {
    let mut run = Run::start("snapshot", &NEW_KEYS_AND_SWAPS);
    for _ in 0..rounds(4) {
        let follower = (run.cluster.leader() + 1 + run.random(NODES - 1)) % NODES;
        let installed = run.cluster.snapshots_installed(follower);
        run.cluster.kill(follower);

        let others: Vec<usize> = (0..NODES).filter(|n| *n != follower).collect();
        let created: Vec<usize> =
            others.iter().map(|n| run.cluster.snapshots_created(*n)).collect();
        run.writers.wait_acked(2 * SNAPSHOT_EVERY);
        wait_for("two new snapshots on both other nodes", || {
            others
                .iter()
                .zip(&created)
                .all(|(n, before)| run.cluster.snapshots_created(*n) >= before + 2)
                .then_some(())
        });

        run.cluster.restart(follower);
        run.sleep_up_to(1_500);
        run.cluster.kill(follower);
        run.cluster.restart(follower);
        run.cluster.wait_caught_up(follower);
        assert!(
            run.cluster.snapshots_installed(follower) > installed,
            "the node caught up without a snapshot, so this round tested nothing"
        );
    }
    run.verify();
}

/// The node is down while keys are deleted that it still has. It learns of the first deletes from a
/// snapshot, of the later ones from the log.
#[test]
fn test_swaps_that_delete_while_a_node_is_down_all_nodes_end_equal() {
    let cluster = Cluster::start();
    let leader = cluster.leader();
    let follower = (leader + 1) % NODES;
    let write_keys = |name: &str| {
        let mut ops = cluster.write_burst(leader, name);
        ops.retain(|op| op.outcome == Outcome::Acked);
        ops
    };
    // Deletes every second key. A wrong value must not delete the others.
    let delete_half = |ops: &[Op]| {
        for pair in ops.chunks_exact(2) {
            let (gone, kept) = (&pair[0], &pair[1]);
            let delete = |op: &Op, value| cluster.delete_if_unchanged(leader, &op.key, value);
            assert_eq!(delete(gone, &gone.value), Outcome::Acked);
            assert_eq!(delete(kept, "other"), Outcome::Refused);
        }
    };
    let many = write_keys("many");
    let few = write_keys("few");
    let few = &few[..4];
    cluster.wait_caught_up(follower);

    let installed = cluster.snapshots_installed(follower);
    cluster.kill(follower);
    delete_half(&many);
    cluster.restart(follower);
    cluster.wait_caught_up(follower);
    assert!(
        cluster.snapshots_installed(follower) > installed,
        "the node caught up without a snapshot"
    );

    let installed = cluster.snapshots_installed(follower);
    cluster.kill(follower);
    delete_half(few);
    cluster.restart(follower);
    cluster.wait_caught_up(follower);
    assert_eq!(
        cluster.snapshots_installed(follower),
        installed,
        "the node caught up from a snapshot, not from the log"
    );

    for (node, dump) in cluster.converged_dumps().iter().enumerate() {
        for ops in [&many[..], few] {
            for pair in ops.chunks_exact(2) {
                assert_eq!(dump.get(&pair[0].key), None, "node {node}");
                assert_eq!(dump.get(&pair[1].key), Some(&pair[1].value), "node {node}");
            }
        }
    }
}

/// Four writers swap values of the same few records.
#[test]
fn test_acked_swaps_random_node_killed_survive_and_never_replace_a_value_twice() {
    let mut run = Run::start("swaps", &[Work::SwapRecords { records: 3 }; 4]);
    for _ in 0..rounds(12) {
        run.sleep_up_to(600);
        let node = run.random(NODES);
        run.cluster.kill(node);
        run.sleep_up_to(1_500);
        run.cluster.restart(node);
        run.cluster.wait_caught_up(node);
    }
    run.verify();
}

/// With every node killed at once, a loss is harder to hide behind a copy from another node.
#[test]
fn test_acked_writes_all_nodes_killed_together_survive() {
    let mut run = Run::start("all", &NEW_KEYS_AND_SWAPS);
    for _ in 0..rounds(10) {
        run.sleep_up_to(1_000);
        thread::scope(|scope| {
            for node in 0..NODES {
                let cluster = &run.cluster;
                scope.spawn(move || cluster.kill(node));
            }
        });
        (0..NODES).for_each(|node| run.cluster.restart(node));
        run.writers.wait_acked(1);
    }
    run.verify();
}

/// The two other nodes go on. The full node stops again after a restart, until its log may grow.
#[test]
fn test_acked_writes_follower_log_full_survive_and_more_space_recovers_it() {
    fill_log_of_one_node("follower log full", |leader| leader != 0);
}

/// As above, but the writes must first move to a new leader.
#[test]
fn test_acked_writes_leader_log_full_survive_and_more_space_recovers_it() {
    fill_log_of_one_node("leader log full", |leader| leader == 0);
}

/// Only node 0 has a small log; `leader` says whether node 0 leads when the log fills.
fn fill_log_of_one_node(
    name: &'static str,
    leader: fn(usize) -> bool,
) {
    let cluster = Cluster::start_without_snapshots([SMALL_LOG_MB, DEFAULT_LOG_MB, DEFAULT_LOG_MB]);
    cluster.elect(leader);
    let run = Run::on(cluster, name, &LARGE_VALUES);

    wait_for("the log to be full", || {
        run.cluster.log_full(0).then_some(())
    });
    run.writers.wait_acked(20);

    run.cluster.kill(0);
    run.cluster.restart(0);
    wait_for("the log to be full again", || {
        run.cluster.log_full(0).then_some(())
    });
    run.writers.wait_acked(20);

    run.cluster.kill(0);
    run.cluster.configure(0, DEFAULT_LOG_MB);
    run.cluster.restart(0);
    run.cluster.wait_caught_up(0);
    run.verify_writes();
}

/// Nodes with the same settings hold the same log, so they fill up together.
#[test]
fn test_acked_writes_all_logs_full_survive_and_more_space_recovers_the_cluster() {
    let cluster = Cluster::start_without_snapshots([SMALL_LOG_MB; NODES]);
    cluster.elect(|_| true);
    let run = Run::on(cluster, "all logs full", &LARGE_VALUES);
    let full = || (0..NODES).filter(|node| run.cluster.log_full(*node)).count();

    // The first restart changes nothing, the second one gives every log more space.
    for log_mb in [SMALL_LOG_MB, DEFAULT_LOG_MB] {
        wait_for("a majority of the logs to be full", || {
            (full() > NODES / 2).then_some(())
        });
        thread::sleep(Duration::from_secs(1));
        let acked = run.writers.acked();
        thread::sleep(Duration::from_secs(2));
        println!(
            "{}: {} logs full after {acked} acknowledged writes",
            run.name,
            full()
        );
        assert_eq!(
            run.writers.acked(),
            acked,
            "a write was acknowledged without a majority"
        );

        (0..NODES).for_each(|node| run.cluster.kill(node));
        for node in 0..NODES {
            run.cluster.configure(node, log_mb);
            run.cluster.restart(node);
        }
    }
    run.writers.wait_acked(20);
    run.verify_writes();
}
