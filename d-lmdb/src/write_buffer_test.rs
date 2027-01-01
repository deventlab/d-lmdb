use bytes::Bytes;
use d_engine::common::LogId;

use super::SAVE_BYTES;
use super::Write;
use super::WriteBuffer;

/// The background thread is told once when there is something to save, and once when it is a lot.
#[test]
fn test_add_tells_the_thread_only_when_needed() {
    let mut buffer = WriteBuffer::default();
    let add = |buffer: &mut WriteBuffer, index, size| {
        let position = LogId { index, term: 1 };
        let changes = vec![(Bytes::from("a"), Some(vec![0; size].into()))];
        buffer.add(
            position,
            Write {
                written_at: None,
                changes,
            },
        )
    };
    assert!(add(&mut buffer, 1, 1));
    assert!(!add(&mut buffer, 2, 1));
    assert!(add(&mut buffer, 3, SAVE_BYTES));
    assert!(!add(&mut buffer, 4, 1));

    let batch = buffer.take().unwrap();
    assert!(add(&mut buffer, 5, 1), "written during a save");
    buffer.mark_saved(batch);
    assert!(
        buffer.get(b"a").is_some(),
        "the newer write is not saved yet"
    );
    let batch = buffer.take().unwrap();
    buffer.mark_saved(batch);
    assert!(buffer.get(b"a").is_none());
    assert!(buffer.take().is_none());
}
