//! What the clients were told, and the check that compares it with what the nodes hold.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

#[cfg(test)]
#[path = "history_test.rs"]
mod history_test;

/// All live keys of one node.
pub type Dump = BTreeMap<String, String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The client was told the write succeeded.
    Acked,
    /// A compare-and-swap answered `false`.
    Refused,
    /// The node answered `NotLeader`. A leader also answers this for writes already in its log when
    /// it steps down, so the write may still happen.
    NotLeader,
    /// Any other error, a timeout or a killed node: the write may or may not have happened.
    Unknown,
}

#[derive(Clone, Debug)]
pub enum Kind {
    /// Each key is written by one put only.
    Put,
    Cas {
        expected: Option<String>,
    },
}

/// One write attempt. `value` is unique over the whole history.
#[derive(Clone, Debug)]
pub struct Op {
    pub key: String,
    pub kind: Kind,
    pub value: String,
    pub outcome: Outcome,
}

/// Writes that happened although the client was not told so.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Unconfirmed {
    pub unknown: usize,
    pub not_leader: usize,
}

/// Checks every acknowledged write against the state of all nodes.
pub fn check(
    ops: &[Op],
    dumps: &[Dump],
) -> Result<Unconfirmed, String> {
    for (i, dump) in dumps.iter().enumerate().skip(1) {
        if let Some(key) = first_difference(&dumps[0], dump) {
            return Err(format!(
                "nodes 1 and {} differ at {key}: {:?} / {:?}",
                i + 1,
                dumps[0].get(key),
                dump.get(key)
            ));
        }
    }
    let state = &dumps[0];

    let mut by_key: BTreeMap<&str, Vec<&Op>> = BTreeMap::new();
    let mut values = HashSet::new();
    for op in ops {
        if !values.insert(&op.value) {
            return Err(format!("test error: value {} is not unique", op.value));
        }
        by_key.entry(&op.key).or_default().push(op);
    }
    if let Some(key) = state.keys().find(|k| !by_key.contains_key(k.as_str())) {
        return Err(format!("{key} was never written"));
    }

    let mut unconfirmed = Unconfirmed::default();
    for (key, ops) in by_key {
        let applied = applied_ops(key, &ops, state.get(key))?;
        for op in &ops {
            let happened = applied.contains(op.value.as_str());
            match (op.outcome, happened) {
                (Outcome::Acked, false) => {
                    return Err(format!("acknowledged write lost: {op:?}"));
                }
                (Outcome::Refused, true) => {
                    return Err(format!("write reported as not done, but it was: {op:?}"));
                }
                (Outcome::Unknown, true) => unconfirmed.unknown += 1,
                (Outcome::NotLeader, true) => unconfirmed.not_leader += 1,
                _ => {}
            }
        }
    }
    Ok(unconfirmed)
}

/// Values this key has had, walking back from the current one: each swap names the value it
/// replaced. A swap that is not on this path did not happen, or its effect was overwritten.
fn applied_ops<'a>(
    key: &str,
    ops: &[&'a Op],
    current: Option<&String>,
) -> Result<HashSet<&'a str>, String> {
    let by_value: HashMap<&str, &Op> = ops.iter().map(|op| (op.value.as_str(), *op)).collect();
    let mut applied = HashSet::new();
    let mut next = current.map(String::as_str);
    while let Some(value) = next {
        let op = *by_value
            .get(value)
            .ok_or_else(|| format!("{key} holds a value that was never written: {value}"))?;
        if !applied.insert(op.value.as_str()) {
            return Err(format!("{key} returned to an earlier value: {value}"));
        }
        next = match &op.kind {
            Kind::Put => None,
            Kind::Cas { expected } => expected.as_deref(),
        };
    }
    Ok(applied)
}

fn first_difference<'a>(
    a: &'a Dump,
    b: &'a Dump,
) -> Option<&'a String> {
    a.iter()
        .find(|(k, v)| b.get(*k) != Some(v))
        .map(|(k, _)| k)
        .or_else(|| b.keys().find(|k| !a.contains_key(*k)))
}
