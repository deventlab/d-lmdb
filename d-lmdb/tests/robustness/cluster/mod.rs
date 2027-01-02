//! A three-node cluster of real processes that tests can kill with SIGKILL.
//!
//! A node process is this same test binary, started again to run only `NODE_TEST`. The test sends
//! it one command per line on stdin and reads one answer per line from stdout.

pub mod history;

#[cfg(test)]
mod cluster_test;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::net::TcpListener;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::Child;
use std::process::ChildStdin;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::RwLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use d_lmdb::ClientApiError;
use d_lmdb::DLmdb;
use d_lmdb::Error;
use d_lmdb::ErrorCode;
use d_lmdb::LeaderInfo;
use history::Dump;
use history::Kind;
use history::Op;
use history::Outcome;
use tempfile::TempDir;

pub const NODES: usize = 3;
/// Small, so that kills also land while a snapshot is written or the log is purged.
pub const SNAPSHOT_EVERY: usize = 100;
pub const DEFAULT_LOG_MB: usize = 1024;
/// The name of the test function that calls `run_node`.
pub const NODE_TEST: &str = "cluster_node_process";
const NODE_CONFIG_ENV: &str = "D_LMDB_TEST_NODE_CONFIG";
/// Where `power_loss/disk.sh` has mounted its virtual disk. Node data goes there if it is set.
const DISK_ENV: &str = "D_LMDB_TEST_DISK";

/// Start of the keys that `Cluster::write_burst` writes.
const BURST_PREFIX: &str = "/burst/";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
/// How long the cluster may take to elect, to catch up or to become equal. Longer is a failure.
pub const DEADLINE: Duration = Duration::from_secs(30);

// ---- node process -----------------------------------------------------------

/// Body of the node process. Ends when stdin closes, so it never outlives the test.
pub fn run_node() {
    let config = std::env::var(NODE_CONFIG_ENV)
        .expect("this is the node process of the crash tests, it cannot run on its own");
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_max_level(tracing_subscriber::filter::LevelFilter::INFO)
        .init();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        // Read stdin before opening the node: a full pipe would block the test.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        thread::spawn(move || {
            for line in std::io::stdin().lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let db = Arc::new(DLmdb::open_from_file(&config).await.expect("open the node"));
        // The test harness has printed "test ... " without a newline before this point.
        answer("\n0 ready");
        while let Some(line) = rx.recv().await {
            let db = db.clone();
            tokio::spawn(async move {
                let (id, command) = line.split_once(' ').expect("request id");
                answer(&format!("{id} {}", execute(&db, command).await));
            });
        }
    });
    std::process::exit(0);
}

/// One write call, so that answers of concurrent commands never mix.
fn answer(line: &str) {
    let mut out = std::io::stdout().lock();
    out.write_all(format!("{line}\n").as_bytes()).unwrap();
    out.flush().unwrap();
}

async fn execute(
    db: &DLmdb,
    command: &str,
) -> String {
    let parts: Vec<&str> = command.split(' ').collect();
    let result = match parts[..] {
        ["put", key, value] => db.put(key, value).await.map(|()| "ok".to_string()),
        ["cas", key, "-", new] => db.put_if_absent(key, new).await.map(|done| done.to_string()),
        ["cas", key, expected, new] => {
            let (expected, new) = (expected.as_bytes(), new.as_bytes());
            db.compare_and_swap(key, Some(expected), Some(new))
                .await
                .map(|done| done.to_string())
        }
        ["cas-delete", key, expected] => db
            .compare_and_swap(key, Some(expected.as_bytes()), None)
            .await
            .map(|done| done.to_string()),
        ["read", key] => db.get_linearizable(key).await.map(|value| match value {
            Some(value) => format!("value {}", String::from_utf8_lossy(&value)),
            None => "none".to_string(),
        }),
        ["status"] => position(db).map(|applied| format!("status {} {applied}", db.is_leader())),
        ["dump"] => db.scan_all(None).map(|scan| dump(db, scan.revision, &scan.entries)),
        ["read-as-new-leader", old, me] => {
            read_as_new_leader(db, old.parse().unwrap(), me.parse().unwrap()).await
        }
        _ => panic!("unknown command: {command}"),
    };
    result.unwrap_or_else(|error| match error {
        Error::Client(ClientApiError::Network {
            code: ErrorCode::NotLeader,
            ..
        }) => "not-leader".to_string(),
        error => format!("error {error:?}").replace('\n', " "),
    })
}

/// A scan leaves out values that it cannot read, so compare it with the number of stored keys.
fn dump(
    db: &DLmdb,
    revision: u64,
    entries: &[(Bytes, Bytes)],
) -> String {
    let stored = db.len();
    let unchanged = position(db).is_ok_and(|now| now == revision);
    if unchanged && stored != entries.len() {
        return format!("error {stored} keys, but {} readable", entries.len());
    }
    dump_line(revision, entries)
}

/// The scan matches nothing; it is a cheap way to read the applied position.
fn position(db: &DLmdb) -> d_lmdb::Result<u64> {
    Ok(db.scan_prefix("no-such-key", None, Some(1))?.revision)
}

fn dump_line(
    revision: u64,
    entries: &[(Bytes, Bytes)],
) -> String {
    let mut line = format!("dump {revision}");
    for (key, value) in entries {
        let key = String::from_utf8_lossy(key);
        write!(line, " {key}={}", String::from_utf8_lossy(value)).unwrap();
    }
    line
}

/// What an application does that runs its job on the leader: wait until this node leads, do one
/// linearizable read, then scan. Answers "follower" when another node leads.
async fn read_as_new_leader(
    db: &DLmdb,
    old: u32,
    me: u32,
) -> d_lmdb::Result<String> {
    let mut leader = db.watch_leader();
    loop {
        let new = |leader: &Option<LeaderInfo>| leader.is_some_and(|l| l.leader_id != old);
        let leader = leader.wait_for(new).await.expect("the node is open").unwrap();
        if leader.leader_id != me {
            return Ok("follower".to_string());
        }
        // Fails if this node has already lost the lead again.
        if db.get_linearizable("no-such-key").await.is_ok() {
            let scan = db.scan_prefix(BURST_PREFIX, None, None)?;
            return Ok(dump_line(scan.revision, &scan.entries));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---- one running process ----------------------------------------------------

/// Requests waiting for an answer; `None` once the process has closed its stdout.
type Pending = Arc<Mutex<Option<HashMap<u64, mpsc::Sender<String>>>>>;

struct Process {
    child: Mutex<Child>,
    stdin: Mutex<ChildStdin>,
    pending: Pending,
    next_id: AtomicU64,
}

impl Process {
    fn start(
        config: &PathBuf,
        log: File,
    ) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NODE_TEST, "--ignored", "--nocapture"])
            .env(NODE_CONFIG_ENV, config)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log)
            .spawn()
            .expect("start a node process");
        let stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let pending: Pending = Arc::new(Mutex::new(Some(HashMap::new())));

        let waiting = pending.clone();
        thread::spawn(move || {
            let mut line = String::new();
            // A line cut off by the kill has no newline and is not an answer.
            while stdout.read_line(&mut line).is_ok_and(|n| n > 0) && line.ends_with('\n') {
                if let Some((id, text)) = line.trim_end().split_once(' ')
                    && let Ok(id) = id.parse::<u64>()
                    && let Some(map) = waiting.lock().unwrap().as_mut()
                    && let Some(sender) = map.remove(&id)
                {
                    let _ = sender.send(text.to_string());
                }
                line.clear();
            }
            *waiting.lock().unwrap() = None;
        });

        Self {
            child: Mutex::new(child),
            stdin: Mutex::new(stdin),
            pending,
            next_id: AtomicU64::new(1),
        }
    }

    /// `None` when no answer came: the process died or took too long.
    fn request(
        &self,
        command: &str,
    ) -> Option<String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel();
        self.pending.lock().unwrap().as_mut()?.insert(id, tx);
        self.stdin
            .lock()
            .unwrap()
            .write_all(format!("{id} {command}\n").as_bytes())
            .ok()?;
        rx.recv_timeout(REQUEST_TIMEOUT).ok()
    }
}

// ---- cluster ----------------------------------------------------------------

/// What a run did, printed with every result.
#[derive(Default, Debug)]
pub struct Kills {
    pub total: usize,
    /// Kills that left an unfinished snapshot behind.
    pub during_snapshot: usize,
}

pub struct Cluster {
    root: Option<TempDir>,
    ports: Ports,
    snapshot_every: usize,
    slots: [RwLock<Option<Arc<Process>>>; NODES],
    starts: [AtomicUsize; NODES],
    kills: Mutex<Kills>,
}

#[derive(Clone, Copy, Debug)]
pub struct Status {
    pub leader: bool,
    pub applied: u64,
}

impl Cluster {
    /// Starts three nodes that take a snapshot every `SNAPSHOT_EVERY` entries.
    pub fn start() -> Self {
        Self::start_nodes([DEFAULT_LOG_MB; NODES], SNAPSHOT_EVERY)
    }

    /// Starts three nodes that take no snapshot during a test, so their logs only grow.
    pub fn start_without_snapshots(log_mb: [usize; NODES]) -> Self {
        Self::start_nodes(log_mb, 1_000_000)
    }

    fn start_nodes(
        log_mb: [usize; NODES],
        snapshot_every: usize,
    ) -> Self {
        let cluster = Self {
            root: Some(TempDir::new().unwrap()),
            ports: Ports::claim(std::process::id() as usize),
            snapshot_every,
            slots: Default::default(),
            starts: Default::default(),
            kills: Default::default(),
        };
        for (node, log_mb) in log_mb.into_iter().enumerate() {
            cluster.configure(node, log_mb);
            cluster.restart(node);
        }
        cluster.leader();
        cluster
    }

    /// Writes the config file of a node, which it reads at its next start.
    pub fn configure(
        &self,
        node: usize,
        log_mb: usize,
    ) {
        let members: Vec<String> = (1..=NODES)
            .map(|id| {
                let port = self.ports.nodes[id - 1];
                format!("{{ id = {id}, address = \"127.0.0.1:{port}\", role = 1, status = 3 }}")
            })
            .collect();
        let id = node + 1;
        let config = format!(
            "[cluster]\nnode_id = {id}\nlisten_address = \"127.0.0.1:{}\"\n\
             initial_cluster = [{}]\n\n\
             [d-lmdb]\ndata_dir = {:?}\nmap_size_gb = 1\nraft_log_size_mb = {log_mb}\n\n\
             [raft]\ngeneral_raft_timeout_duration_in_ms = 1000\n\n\
             [raft.snapshot]\nmax_log_entries_before_snapshot = {}\n\
             retained_log_entries = 10\n",
            self.ports.nodes[node],
            members.join(", "),
            self.data_dir(node),
            self.snapshot_every,
        );
        std::fs::write(self.path(format!("node-{id}.toml")), config).unwrap();
    }

    fn path(
        &self,
        name: String,
    ) -> PathBuf {
        self.root.as_ref().unwrap().path().join(name)
    }

    fn data_dir(
        &self,
        node: usize,
    ) -> PathBuf {
        let name = format!("data-{}", node + 1);
        match std::env::var_os(DISK_ENV) {
            Some(disk) => PathBuf::from(disk).join(name),
            None => self.path(name),
        }
    }

    /// Starts the process and returns at once; the node may need time to join.
    pub fn restart(
        &self,
        node: usize,
    ) {
        let start = self.starts[node].fetch_add(1, Ordering::SeqCst);
        let log = File::create(self.path(format!("node-{}-{start}.log", node + 1))).unwrap();
        let process = Process::start(&self.path(format!("node-{}.toml", node + 1)), log);
        let old = self.slots[node].write().unwrap().replace(Arc::new(process));
        assert!(old.is_none(), "node {} is already running", node + 1);
    }

    /// Kills the process with SIGKILL and waits until it is gone.
    pub fn kill(
        &self,
        node: usize,
    ) {
        let process = self.slots[node].write().unwrap().take().expect("node is running");
        let mut child = process.child.lock().unwrap();
        if let Some(status) = child.try_wait().unwrap() {
            panic!("node {} had stopped by itself: {status}", node + 1);
        }
        child.kill().unwrap();
        assert_eq!(child.wait().unwrap().signal(), Some(9));
        self.count_kill(node);
    }

    fn count_kill(
        &self,
        node: usize,
    ) {
        let mut kills = self.kills.lock().unwrap();
        kills.total += 1;
        let snapshots = self.data_dir(node).join("snapshots");
        let unfinished = std::fs::read_dir(snapshots).is_ok_and(|mut dir| {
            dir.any(|e| e.unwrap().file_name().to_string_lossy().starts_with(".d-engine-tmp-"))
        });
        kills.during_snapshot += usize::from(unfinished);
    }

    /// Cuts the disk of all nodes while they write, then kills them. What was only in memory is gone.
    pub fn lose_power(&self) {
        // Otherwise the next start would hide that a node had stopped.
        (0..NODES).for_each(|node| self.assert_not_stopped(node));
        power_loss_disk("cut");
        for slot in &self.slots {
            let process = slot.write().unwrap().take().expect("node is running");
            let mut child = process.child.lock().unwrap();
            // A node may already have stopped because its disk failed.
            child.kill().unwrap();
            child.wait().unwrap();
        }
        power_loss_disk("restore");
        (0..NODES).for_each(|node| self.count_kill(node));
    }

    fn request(
        &self,
        node: usize,
        command: &str,
    ) -> Option<String> {
        let process = self.slots[node].read().unwrap().clone()?;
        process.request(command)
    }

    fn is_running(
        &self,
        node: usize,
    ) -> bool {
        self.slots[node].read().unwrap().is_some()
    }

    pub fn status(
        &self,
        node: usize,
    ) -> Option<Status> {
        let answer = self.request(node, "status")?;
        match answer.split(' ').collect::<Vec<_>>()[..] {
            ["status", leader, applied] => Some(Status {
                leader: leader == "true",
                applied: applied.parse().unwrap(),
            }),
            _ => panic!("node {}: {answer}", node + 1),
        }
    }

    /// The node that leads. Right after an election two nodes may claim it for a moment.
    pub fn leader(&self) -> usize {
        wait_for("exactly one leader", || {
            let leaders: Vec<usize> =
                (0..NODES).filter(|n| self.status(*n).is_some_and(|s| s.leader)).collect();
            (leaders.len() == 1).then(|| leaders[0])
        })
    }

    /// Kills leaders until `wanted` accepts the new one, then waits for all nodes to follow it.
    pub fn elect(
        &self,
        wanted: impl Fn(usize) -> bool,
    ) {
        wait_for("the wanted node to lead", || {
            let leader = self.leader();
            if wanted(leader) {
                return Some(());
            }
            self.kill(leader);
            self.leader();
            self.restart(leader);
            self.wait_caught_up(leader);
            None
        });
        (0..NODES).for_each(|node| self.wait_caught_up(node));
    }

    /// Waiting for a node that has stopped by itself is useless: fail at once and say so.
    fn assert_not_stopped(
        &self,
        node: usize,
    ) {
        let process = self.slots[node].read().unwrap().clone().expect("node is running");
        let status = process.child.lock().unwrap().try_wait().unwrap();
        assert!(
            status.is_none(),
            "node {} stopped by itself: {status:?}",
            node + 1
        );
    }

    /// Waits until `node` has applied everything the other nodes have applied by now.
    pub fn wait_caught_up(
        &self,
        node: usize,
    ) {
        let target = (0..NODES)
            .filter(|n| *n != node)
            .filter_map(|n| self.status(n))
            .map(|s| s.applied)
            .max()
            .expect("another node is running");
        wait_for(&format!("node {} to reach {target}", node + 1), || {
            self.assert_not_stopped(node);
            self.status(node).filter(|s| s.applied >= target)
        });
    }

    /// The content of all nodes, once they have applied the same entries. No writer may run.
    pub fn converged_dumps(&self) -> Vec<Dump> {
        wait_for("all nodes to be at the same position", || {
            (0..NODES).for_each(|node| self.assert_not_stopped(node));
            let status: Option<Vec<u64>> =
                (0..NODES).map(|n| Some(self.status(n)?.applied)).collect();
            let status = status?;
            if status.iter().any(|applied| *applied != status[0]) {
                return None;
            }
            let dumps: Option<Vec<(u64, Dump)>> = (0..NODES).map(|n| self.dump(n)).collect();
            let dumps = dumps?;
            dumps
                .iter()
                .all(|(applied, _)| *applied == dumps[0].0)
                .then(|| dumps.into_iter().map(|(_, dump)| dump).collect())
        })
    }

    fn dump(
        &self,
        node: usize,
    ) -> Option<(u64, Dump)> {
        let answer = self.request(node, "dump")?;
        Some(Self::parse_dump(node, &answer))
    }

    /// Many writes at once to one node. `name` makes their keys and values unique.
    pub fn write_burst(
        &self,
        node: usize,
        name: &str,
    ) -> Vec<Op> {
        let write = |writer: usize| -> Vec<Op> {
            (0..50)
                .map(|n| {
                    let id = format!("{name}/{writer}/{n}");
                    put(self, node, format!("{BURST_PREFIX}{id}"), id)
                })
                .collect()
        };
        thread::scope(|scope| {
            let writers: Vec<_> = (0..8).map(|w| scope.spawn(move || write(w))).collect();
            writers.into_iter().flat_map(|writer| writer.join().unwrap()).collect()
        })
    }

    /// Deletes `key` if it still has the value `expected`.
    pub fn delete_if_unchanged(
        &self,
        node: usize,
        key: &str,
        expected: &str,
    ) -> Outcome {
        outcome(self.request(node, &format!("cas-delete {key} {expected}")))
    }

    /// What the node that leads after `old` was killed reads first. See `read_as_new_leader`.
    pub fn first_read_of_new_leader(
        &self,
        old: usize,
    ) -> Dump {
        wait_for("a new leader to read", || {
            let ask = |node: usize| {
                let answer = self.request(
                    node,
                    &format!("read-as-new-leader {} {}", old + 1, node + 1),
                )?;
                (answer != "follower").then(|| Self::parse_dump(node, &answer).1)
            };
            // Both at once: each answers only after the election.
            thread::scope(|scope| {
                let asked: Vec<_> = (0..NODES)
                    .filter(|node| *node != old)
                    .map(|node| scope.spawn(move || ask(node)))
                    .collect();
                asked.into_iter().find_map(|thread| thread.join().unwrap())
            })
        })
    }

    fn parse_dump(
        node: usize,
        answer: &str,
    ) -> (u64, Dump) {
        let mut parts = answer.split(' ');
        assert_eq!(parts.next(), Some("dump"), "node {}: {answer}", node + 1);
        let applied = parts.next().unwrap().parse().unwrap();
        let entries = parts
            .map(|entry| entry.split_once('=').expect("key=value"))
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        (applied, entries)
    }

    /// How often `text` appears in the logs of one node, over all its starts.
    pub fn count_in_logs(
        &self,
        node: usize,
        text: &str,
    ) -> usize {
        (0..self.starts[node].load(Ordering::SeqCst))
            .map(|start| self.path(format!("node-{}-{start}.log", node + 1)))
            .map(|log| std::fs::read_to_string(log).unwrap().matches(text).count())
            .sum()
    }

    pub fn snapshots_created(
        &self,
        node: usize,
    ) -> usize {
        self.count_in_logs(node, "Snapshot generated")
    }

    /// Calls `write` until every node but the killed `down` has taken two new snapshots. Their logs
    /// then no longer have the entries that `down` needs next.
    pub fn write_until_logs_purged(
        &self,
        down: usize,
        write: impl Fn(),
    ) {
        let others: Vec<usize> = (0..NODES).filter(|node| *node != down).collect();
        let before: Vec<usize> = others.iter().map(|node| self.snapshots_created(*node)).collect();
        wait_for("two new snapshots on both other nodes", || {
            write();
            let mut nodes = others.iter().zip(&before);
            nodes
                .all(|(node, before)| self.snapshots_created(*node) >= before + 2)
                .then_some(())
        });
    }

    /// Snapshots received from the leader and installed.
    pub fn snapshots_installed(
        &self,
        node: usize,
    ) -> usize {
        self.count_in_logs(node, "Snapshot applied")
    }

    /// Whether the node, since its last start, stopped because its Raft log had no space left.
    pub fn log_full(
        &self,
        node: usize,
    ) -> bool {
        let start = self.starts[node].load(Ordering::SeqCst) - 1;
        let log = self.path(format!("node-{}-{start}.log", node + 1));
        std::fs::read_to_string(log)
            .unwrap()
            .lines()
            .any(|line| line.contains("WAL fsync failed") && line.contains("MapFull"))
    }

    pub fn report(&self) -> String {
        let sum = |count: &dyn Fn(usize) -> usize| (0..NODES).map(count).sum::<usize>();
        let kills = self.kills.lock().unwrap();
        format!(
            "kills={} kills_during_snapshot={} snapshots_created={} snapshots_installed={}",
            kills.total,
            kills.during_snapshot,
            sum(&|n| self.snapshots_created(n)),
            sum(&|n| self.snapshots_installed(n)),
        )
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for slot in &self.slots {
            if let Some(process) = slot.write().unwrap_or_else(|e| e.into_inner()).take() {
                let mut child = process.child.lock().unwrap_or_else(|e| e.into_inner());
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        if thread::panicking() {
            let path = self.root.take().unwrap().keep();
            eprintln!("node data and logs kept in {}", path.display());
            // CI does not keep these files, so print what is needed to find the cause.
            for node in 0..NODES {
                let start = self.starts[node].load(Ordering::SeqCst).saturating_sub(1);
                let name = format!("node-{}-{start}.log", node + 1);
                let log = std::fs::read_to_string(path.join(&name)).unwrap_or_default();
                let lines: Vec<&str> = log.lines().collect();
                let last = lines[lines.len().saturating_sub(100)..].join("\n");
                eprintln!("---- last lines of {name} ----\n{last}");
            }
        }
    }
}

fn power_loss_disk(command: &str) {
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/robustness/power_loss/disk.sh"
    );
    let status = Command::new(script).arg(command).status().expect("run disk.sh");
    assert!(status.success(), "disk.sh {command}: {status}");
}

/// Polls until `check` returns a value; not doing so within `DEADLINE` fails the test.
pub fn wait_for<T>(
    what: &str,
    mut check: impl FnMut() -> Option<T>,
) -> T {
    let started = Instant::now();
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(started.elapsed() < DEADLINE, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// The ports of one cluster. No other cluster gets them while this value lives, not even the port
/// of a killed node.
pub struct Ports {
    pub nodes: [u16; NODES],
    /// Keeps the first port of the block in use, which marks the whole block as taken.
    _guard: TcpListener,
}

impl Ports {
    /// Takes the first free block, starting the search at block number `start`.
    pub fn claim(start: usize) -> Self {
        // Below the ports the OS uses for outgoing connections. Otherwise a connection could take
        // the port of a killed node before it restarts.
        const FIRST_PORT: usize = 20_000;
        const BLOCKS: usize = 3_000;
        let bind = |port: u16| TcpListener::bind(("127.0.0.1", port));
        (0..BLOCKS)
            .find_map(|n| {
                let first = (FIRST_PORT + (start + n) % BLOCKS * (NODES + 1)) as u16;
                let guard = bind(first).ok()?;
                let nodes = std::array::from_fn(|node| first + 1 + node as u16);
                nodes.iter().all(|port| bind(*port).is_ok()).then_some(Self {
                    nodes,
                    _guard: guard,
                })
            })
            .expect("a free block of ports")
    }
}

// ---- writers ----------------------------------------------------------------

/// What each writer does until it is stopped.
#[derive(Clone, Copy)]
pub enum Work {
    /// Every write goes to a new key.
    NewKeys { value_bytes: usize },
    /// Read a record, then swap in a new value. Writers share `records` records.
    SwapRecords { records: usize },
}

pub struct Writers {
    cluster: Arc<Cluster>,
    stop: Arc<AtomicBool>,
    acked: Arc<AtomicUsize>,
    threads: Vec<JoinHandle<Vec<Op>>>,
}

impl Writers {
    pub fn start(
        cluster: &Arc<Cluster>,
        work: &[Work],
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let acked = Arc::new(AtomicUsize::new(0));
        let threads = work
            .iter()
            .enumerate()
            .map(|(id, work)| {
                let (cluster, stop, acked) = (cluster.clone(), stop.clone(), acked.clone());
                let work = *work;
                thread::spawn(move || write_until_stopped(id, work, &cluster, &stop, &acked))
            })
            .collect();
        Self {
            cluster: cluster.clone(),
            stop,
            acked,
            threads,
        }
    }

    pub fn acked(&self) -> usize {
        self.acked.load(Ordering::SeqCst)
    }

    /// Waits for `count` new acknowledged writes, not counting requests already on their way.
    pub fn wait_acked(
        &self,
        count: usize,
    ) {
        let target = self.acked() + self.threads.len() + count;
        wait_for(&format!("{count} acknowledged writes"), || {
            (self.acked() >= target).then_some(())
        });
    }

    /// Stops all writers, then writes one more key that must be acknowledged.
    pub fn finish(mut self) -> Vec<Op> {
        self.stop.store(true, Ordering::SeqCst);
        let threads = std::mem::take(&mut self.threads);
        let mut ops: Vec<Op> =
            threads.into_iter().flat_map(|t| t.join().expect("writer")).collect();
        let mut attempt = 0;
        wait_for("a final acknowledged write", || {
            attempt += 1;
            let op = put(
                &self.cluster,
                attempt % NODES,
                format!("final/{attempt}"),
                format!("final-{attempt}"),
            );
            let done = op.outcome == Outcome::Acked;
            ops.push(op);
            done.then_some(())
        });
        ops
    }
}

/// When a test fails, the writers must let go of the cluster, or its nodes and logs are not
/// handled by `Cluster::drop`.
impl Drop for Writers {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

fn write_until_stopped(
    writer: usize,
    work: Work,
    cluster: &Cluster,
    stop: &AtomicBool,
    acked: &AtomicUsize,
) -> Vec<Op> {
    let mut ops = Vec::new();
    let mut node = writer % NODES;
    let mut n = 0usize;
    while !stop.load(Ordering::SeqCst) {
        n += 1;
        let op = cluster.is_running(node).then(|| match work {
            Work::NewKeys { value_bytes } => Some(put(
                cluster,
                node,
                format!("new/{writer}/{n}"),
                format!("{writer}-{n}-{}", "x".repeat(value_bytes)),
            )),
            Work::SwapRecords { records } => swap(
                cluster,
                node,
                format!("record/{}", n % records),
                format!("{writer}-{n}"),
            ),
        });
        let op = op.flatten();
        let answered = op
            .as_ref()
            .is_some_and(|op| matches!(op.outcome, Outcome::Acked | Outcome::Refused));
        if op.as_ref().is_some_and(|op| op.outcome == Outcome::Acked) {
            acked.fetch_add(1, Ordering::SeqCst);
        }
        ops.extend(op);
        if !answered {
            node = (node + 1) % NODES;
            thread::sleep(Duration::from_millis(10));
        }
    }
    ops
}

fn put(
    cluster: &Cluster,
    node: usize,
    key: String,
    value: String,
) -> Op {
    let outcome = outcome(cluster.request(node, &format!("put {key} {value}")));
    Op {
        key,
        kind: Kind::Put,
        value,
        outcome,
    }
}

/// `None` when the read before the swap failed, so nothing was written.
fn swap(
    cluster: &Cluster,
    node: usize,
    key: String,
    value: String,
) -> Option<Op> {
    let current = cluster.request(node, &format!("read {key}"))?;
    let expected = match current.split_once(' ') {
        Some(("value", current)) => Some(current.to_string()),
        None if current == "none" => None,
        _ => return None,
    };
    let old = expected.as_deref().unwrap_or("-");
    let outcome = outcome(cluster.request(node, &format!("cas {key} {old} {value}")));
    Some(Op {
        key,
        kind: Kind::Cas { expected },
        value,
        outcome,
    })
}

fn outcome(answer: Option<String>) -> Outcome {
    match answer.as_deref() {
        Some("ok" | "true") => Outcome::Acked,
        Some("false") => Outcome::Refused,
        Some("not-leader") => Outcome::NotLeader,
        _ => Outcome::Unknown,
    }
}
