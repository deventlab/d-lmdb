//! One run: clients write while a test breaks the nodes. Then every write is checked.

use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::SystemTime;

use crate::cluster::Cluster;
use crate::cluster::NODES;
use crate::cluster::Work;
use crate::cluster::Writers;
use crate::cluster::history::Dump;
use crate::cluster::history::Op;
use crate::cluster::history::Outcome;
use crate::cluster::history::check;

pub const NEW_KEYS_AND_SWAPS: [Work; 4] = [
    Work::NewKeys { value_bytes: 200 },
    Work::NewKeys { value_bytes: 200 },
    Work::SwapRecords { records: 2 },
    Work::SwapRecords { records: 2 },
];

pub struct Run {
    pub name: &'static str,
    seed: u64,
    state: u64,
    pub cluster: Arc<Cluster>,
    pub writers: Writers,
}

impl Run {
    pub fn start(
        name: &'static str,
        work: &[Work],
    ) -> Self {
        Self::on(Cluster::start(), name, work)
    }

    pub fn on(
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
    pub fn random(
        &mut self,
        below: usize,
    ) -> usize {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % below as u64) as usize
    }

    pub fn sleep_up_to(
        &mut self,
        millis: usize,
    ) {
        thread::sleep(Duration::from_millis(self.random(millis) as u64));
    }

    /// Also requires that snapshots were taken during the run.
    pub fn verify(self) {
        let cluster = self.cluster.clone();
        self.verify_writes();
        let created: usize = (0..NODES).map(|n| cluster.snapshots_created(n)).sum();
        assert!(created > 0, "no snapshot was created, so none was covered");
    }

    pub fn verify_writes(self) {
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

pub fn rounds(default: u64) -> u64 {
    env_number("D_LMDB_CRASH_ROUNDS").unwrap_or(default)
}

fn env_number(name: &str) -> Option<u64> {
    let value = std::env::var(name).ok()?;
    Some(value.parse().unwrap_or_else(|_| panic!("{name} must be a number, got {value}")))
}
