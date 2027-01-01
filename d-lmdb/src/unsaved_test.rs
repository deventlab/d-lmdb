use bytes::Bytes;
use d_engine::common::LogId;

use super::SAVE_BYTES;
use super::Unsaved;
use super::Write;

/// The background thread is told once when there is something to save, and once when it is a lot.
#[test]
fn test_add_tells_the_thread_only_when_needed() {
    let mut unsaved = Unsaved::default();
    let add = |unsaved: &mut Unsaved, index, size| {
        let position = LogId { index, term: 1 };
        let changes = vec![(Bytes::from("a"), Some(vec![0; size].into()))];
        unsaved.add(
            position,
            Write {
                written_at: None,
                changes,
            },
        )
    };
    assert!(add(&mut unsaved, 1, 1));
    assert!(!add(&mut unsaved, 2, 1));
    assert!(add(&mut unsaved, 3, SAVE_BYTES));
    assert!(!add(&mut unsaved, 4, 1));

    let batch = unsaved.take().unwrap();
    assert!(add(&mut unsaved, 5, 1), "written during a save");
    unsaved.mark_saved(batch);
    assert!(
        unsaved.get(b"a").is_some(),
        "the newer write is not saved yet"
    );
    let batch = unsaved.take().unwrap();
    unsaved.mark_saved(batch);
    assert!(unsaved.get(b"a").is_none());
    assert!(unsaved.take().is_none());
}
