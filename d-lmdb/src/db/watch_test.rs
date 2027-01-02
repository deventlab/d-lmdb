use bytes::Bytes;
use d_engine::WatchEvent;
use d_engine::WatchEventType;

use super::decode_event;
use crate::Error;
use crate::state_machine::Value;

fn event(
    event_type: WatchEventType,
    value: impl Into<Bytes>,
) -> WatchEvent {
    WatchEvent {
        event_type,
        key: Bytes::from_static(b"k"),
        value: value.into(),
        prev_value: None,
        revision: 7,
    }
}

#[test]
fn test_decode_event_put_strips_all_headers() {
    let raw = Value::encode_raw(b"v");
    let expired = Value::encode_ttl(b"v", Some(1));
    let logged = Value::add_write_time(&raw, 1);
    for stored in [raw, expired, logged] {
        let decoded = decode_event(event(WatchEventType::Put, stored)).unwrap().unwrap();
        assert_eq!(decoded.value, "v");
        assert_eq!((decoded.key, decoded.revision), (Bytes::from("k"), 7));
    }
}

/// d-engine reports every successful compare-and-swap as a `Put`.
#[test]
fn test_decode_event_swap_that_deletes_becomes_delete() {
    let logged = Value::encode_delete(1);
    let decoded = decode_event(event(WatchEventType::Put, logged)).unwrap().unwrap();
    assert_eq!(decoded.event_type, WatchEventType::Delete);
    assert!(decoded.value.is_empty());
    assert_eq!((decoded.key, decoded.revision), (Bytes::from("k"), 7));
}

#[test]
fn test_decode_event_swap_that_changes_nothing_is_dropped() {
    let logged = Value::encode_no_change(1);
    assert!(decode_event(event(WatchEventType::Put, logged)).unwrap().is_none());
}

/// These carry no value, so there is no header; decoding them would fail.
#[test]
fn test_decode_event_without_value_passes_through() {
    for event_type in [
        WatchEventType::Delete,
        WatchEventType::Canceled,
        WatchEventType::Progress,
    ] {
        let decoded = decode_event(event(event_type.clone(), Bytes::new())).unwrap().unwrap();
        assert_eq!(decoded.event_type, event_type);
        assert!(decoded.value.is_empty());
    }
}

/// The caller must learn about damaged data; skipping the event would hide it.
#[test]
fn test_decode_event_corrupt_value_returns_error() {
    for stored in [&b""[..], b"\xffv", b"\x01short"] {
        let result = decode_event(event(WatchEventType::Put, stored));
        assert!(matches!(result, Err(Error::Storage(_))), "{result:?}");
    }
}
