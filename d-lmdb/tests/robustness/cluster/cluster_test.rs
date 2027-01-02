use super::Ports;

/// A killed node does not listen. Another cluster must still not get its port: nodes of two
/// clusters would then talk to each other.
#[test]
fn test_ports_claim_while_no_node_listens_never_shared() {
    let first = Ports::claim(0);
    let second = Ports::claim(0);
    assert!(first.nodes.iter().all(|port| !second.nodes.contains(port)));
}
