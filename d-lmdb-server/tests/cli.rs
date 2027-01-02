//! Runs the real program, as Docker does.

use std::net::TcpListener;
use std::path::Path;
use std::process::Child;
use std::process::Command;
use std::time::Duration;
use std::time::Instant;

/// Stops the server also when the test fails.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn run(
    command: &str,
    config: &Path,
) -> Command {
    let mut program = Command::new(env!("CARGO_BIN_EXE_d-lmdb-server"));
    program.args([command, "--config"]).arg(config);
    program
}

/// Docker reads only the exit code of `healthcheck`.
#[test]
fn test_healthcheck_succeeds_only_while_the_server_runs() {
    let dir = tempfile::tempdir().unwrap();
    let address = || TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let config = dir.path().join("config.toml");
    let text = format!(
        "[cluster]\nnode_id = 1\nlisten_address = \"{}\"\n\n[d-lmdb]\ndata_dir = {:?}\n\n[http]\nlisten_address = \"{}\"\n",
        address(),
        dir.path().join("data"),
        address()
    );
    std::fs::write(&config, text).unwrap();
    let healthy = || run("healthcheck", &config).status().unwrap().success();
    assert!(!healthy(), "not started yet");

    let server = Server(run("serve", &config).current_dir(dir.path()).spawn().unwrap());
    let started = Instant::now();
    while !healthy() {
        assert!(started.elapsed() < Duration::from_secs(20), "not healthy");
        std::thread::sleep(Duration::from_millis(50));
    }

    drop(server);
    assert!(!healthy(), "stopped");
}
