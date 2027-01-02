//! Three nodes under constant writes while nodes are killed with SIGKILL.
//!
//! No acknowledged write may be lost, and all nodes must end with the same data. A killed process
//! keeps what the operating system had already accepted, so this says nothing about power loss.
//!
//! The same must hold when the Raft log of one or all nodes has no space left.
//!
//! `D_LMDB_CRASH_SEED` repeats the choice of nodes and delays of a run, but not its exact timing.
//! `D_LMDB_CRASH_ROUNDS` sets the number of rounds.

mod cluster;

use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::SystemTime;

use cluster::Cluster;
use cluster::DEFAULT_LOG_MB;
use cluster::NODES;
use cluster::Ports;
use cluster::SNAPSHOT_EVERY;
use cluster::Work;
use cluster::Writers;
use cluster::history::Dump;
use cluster::history::Kind;
use cluster::history::Op;
use cluster::history::Outcome;
use cluster::history::Unconfirmed;
use cluster::history::check;
use cluster::wait_for;

const NEW_KEYS_AND_SWAPS: [Work; 4] = [
    Work::NewKeys { value_bytes: 200 },
    Work::NewKeys { value_bytes: 200 },
    Work::SwapRecords { records: 2 },
    Work::SwapRecords { records: 2 },
];

/// 64 KiB values fill a log of this size after about 100 writes.
const SMALL_LOG_MB: usize = 8;
const LARGE_VALUES: [Work; 4] = [Work::NewKeys {
    value_bytes: 64 * 1024,
}; 4];

/// Not a test: the body of each node process, see `cluster::run_node`.
#[test]
#[ignore = "started by the other tests as a node process"]
fn cluster_node_process() {
    cluster::run_node();
}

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

// ---- one run ----------------------------------------------------------------

struct Run {
    name: &'static str,
    seed: u64,
    state: u64,
    cluster: Arc<Cluster>,
    writers: Writers,
}

impl Run {
    fn start(
        name: &'static str,
        work: &[Work],
    ) -> Self {
        Self::on(Cluster::start(), name, work)
    }

    fn on(
        cluster: Cluster,
        name: &'static str,
        work: &[Work],
    ) -> Self {
        let seed = env_number("D_LMDB_CRASH_SEED").unwrap_or_else(|| {
            SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_nanos() as u64
        });
        println!("{name}: seed={seed}");
        let cluster = Arc::new(cluster);
        let writers = Writers::start(&cluster, work);
        writers.wait_acked(1);
        Self {
            name,
            seed,
            state: seed,
            cluster,
            writers,
        }
    }

    /// SplitMix64.
    fn random(
        &mut self,
        below: usize,
    ) -> usize {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % below as u64) as usize
    }

    fn sleep_up_to(
        &mut self,
        millis: usize,
    ) {
        thread::sleep(Duration::from_millis(self.random(millis) as u64));
    }

    /// Also requires that snapshots were taken during the run.
    fn verify(self) {
        let cluster = self.cluster.clone();
        self.verify_writes();
        let created: usize = (0..NODES).map(|n| cluster.snapshots_created(n)).sum();
        assert!(created > 0, "no snapshot was created, so none was covered");
    }

    fn verify_writes(self) {
        let ops = self.writers.finish();
        let dumps = self.cluster.converged_dumps();
        let count = |outcome| ops.iter().filter(|op| op.outcome == outcome).count();
        let summary = format!(
            "{}: seed={} acked={} refused={} not_leader={} unknown={} {}",
            self.name,
            self.seed,
            count(Outcome::Acked),
            count(Outcome::Refused),
            count(Outcome::NotLeader),
            count(Outcome::Unknown),
            self.cluster.report(),
        );
        println!("{summary}");
        let unconfirmed = check(&ops, &dumps).unwrap_or_else(|e| panic!("{e}\n{summary}"));
        println!("{}: done without confirmation: {unconfirmed:?}", self.name);

        assert_check_notices_damage(&ops, &dumps);
    }
}

/// The same check must fail once the real result is damaged.
fn assert_check_notices_damage(
    ops: &[Op],
    dumps: &[Dump],
) {
    let acked = ops.iter().rfind(|op| op.outcome == Outcome::Acked).unwrap();

    let mut lost = dumps.to_vec();
    lost.iter_mut().for_each(|dump| drop(dump.remove(&acked.key)));
    check(ops, &lost).expect_err("a lost write must be noticed");

    let mut different = dumps.to_vec();
    different[NODES - 1].insert(acked.key.clone(), "damaged".to_string());
    check(ops, &different).expect_err("a node with other data must be noticed");
}

fn rounds(default: u64) -> u64 {
    env_number("D_LMDB_CRASH_ROUNDS").unwrap_or(default)
}

fn env_number(name: &str) -> Option<u64> {
    let value = std::env::var(name).ok()?;
    Some(value.parse().unwrap_or_else(|_| panic!("{name} must be a number, got {value}")))
}

// ---- the harness itself -----------------------------------------------------

/// A killed node does not listen. Another cluster must still not get its port: nodes of two
/// clusters would then talk to each other.
#[test]
fn test_ports_claim_while_no_node_listens_never_shared() {
    let first = Ports::claim(0);
    let second = Ports::claim(0);
    assert!(first.nodes.iter().all(|port| !second.nodes.contains(port)));
}

// ---- the check itself -------------------------------------------------------

fn swap(
    expected: Option<&str>,
    value: &str,
    outcome: Outcome,
) -> Op {
    Op {
        key: "record".to_string(),
        kind: Kind::Cas {
            expected: expected.map(str::to_string),
        },
        value: value.to_string(),
        outcome,
    }
}

fn check_record(
    ops: &[Op],
    value: &str,
) -> Result<Unconfirmed, String> {
    let dump = Dump::from([("record".to_string(), value.to_string())]);
    check(ops, &vec![dump; NODES])
}

#[test]
fn test_check_valid_swaps_accepted_and_unconfirmed_ones_counted() {
    let ops = [
        swap(None, "a", Outcome::Acked),
        swap(Some("a"), "b", Outcome::Unknown),
        swap(Some("b"), "c", Outcome::NotLeader),
        swap(Some("c"), "d", Outcome::Acked),
        swap(Some("a"), "e", Outcome::Unknown),
        swap(Some("a"), "f", Outcome::Refused),
    ];
    let unconfirmed = Unconfirmed {
        unknown: 1,
        not_leader: 1,
    };
    assert_eq!(check_record(&ops, "d"), Ok(unconfirmed));
}

#[test]
fn test_check_same_value_replaced_twice_rejected() {
    let ops = [
        swap(None, "a", Outcome::Acked),
        swap(Some("a"), "b", Outcome::Acked),
        swap(Some("a"), "c", Outcome::Acked),
    ];
    let error = check_record(&ops, "c").unwrap_err();
    assert!(error.contains("acknowledged write lost"), "{error}");
}

#[test]
fn test_check_refused_swap_present_rejected() {
    let ops = [
        swap(None, "a", Outcome::Acked),
        swap(Some("a"), "b", Outcome::Refused),
    ];
    let error = check_record(&ops, "b").unwrap_err();
    assert!(error.contains("reported as not done"), "{error}");
}

#[test]
fn test_check_value_never_written_rejected() {
    let ops = [swap(None, "a", Outcome::Acked)];
    let error = check_record(&ops, "z").unwrap_err();
    assert!(error.contains("never written"), "{error}");
}
