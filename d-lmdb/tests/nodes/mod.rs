//! Opens the nodes of one cluster in the test process.

use std::net::TcpListener;
use std::path::Path;
use std::time::Duration;

use d_lmdb::DLmdb;

pub const DEADLINE: Duration = Duration::from_secs(20);

/// Opens `count` nodes of one cluster in this process, on free ports.
pub async fn open_nodes(
    dir: &Path,
    count: usize,
    watch_config: &str,
) -> Vec<DLmdb> {
    let listeners: Vec<TcpListener> =
        (0..count).map(|_| TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<String> =
        listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
    drop(listeners);
    let members: Vec<String> = addresses
        .iter()
        .enumerate()
        .map(|(i, address)| {
            let id = i + 1;
            format!("{{ id = {id}, address = \"{address}\", role = 1, status = 3 }}")
        })
        .collect();

    let mut nodes = Vec::new();
    for (i, address) in addresses.iter().enumerate() {
        let id = i + 1;
        let config = dir.join(format!("node-{id}.toml"));
        std::fs::write(
            &config,
            format!(
                "[cluster]\nnode_id = {id}\nlisten_address = \"{address}\"\n\
                 initial_cluster = [{}]\n\n[d-lmdb]\ndata_dir = {:?}\nmap_size_gb = 1\n\n\
                 [raft]\ngeneral_raft_timeout_duration_in_ms = 1000\n\n\
                 [raft.watch]\n{watch_config}\n",
                members.join(", "),
                dir.join(format!("data-{id}")),
            ),
        )
        .unwrap();
        nodes.push(DLmdb::open_from_file(&config).await.unwrap());
    }
    for node in &nodes {
        node.wait_ready(DEADLINE).await.unwrap();
    }
    nodes
}
