use bytes::Bytes;

use super::first_changes;

/// Reading one key must not copy every write that is still in memory.
#[test]
fn test_first_changes_stops_after_the_limit() {
    let key = |i: u32| Bytes::from(format!("k{i:04}"));
    // 0 is deleted, 1 is hidden, the rest is visible.
    let changes: Vec<(Bytes, Option<Bytes>)> =
        (0..1000).map(|i| (key(i), (i > 0).then(|| i.to_string().into()))).collect();
    let first = |limit| {
        let visible = |v: &[u8]| (v != b"1").then(|| Bytes::copy_from_slice(v));
        first_changes(changes.iter().map(|(k, v)| (k, v)), limit, visible)
    };

    assert_eq!(first(0), []);
    assert_eq!(
        first(1),
        [(key(0), None), (key(1), None), (key(2), Some("2".into()))]
    );
    assert_eq!(first(2).len(), 4);
    assert_eq!(first(usize::MAX).len(), 1000);
}
