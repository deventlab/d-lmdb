use super::Dump;
use super::Kind;
use super::Op;
use super::Outcome;
use super::Unconfirmed;
use super::check;
use crate::cluster::NODES;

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
