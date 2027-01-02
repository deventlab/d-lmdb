//! Watch: tells an application that a key changed.

use std::fmt;

use d_engine::WatchEvent;
use d_engine::WatchEventType;
use d_engine::WatcherHandle;

use crate::Error;
use crate::Result;
use crate::state_machine::Value;

#[cfg(test)]
#[path = "watch_test.rs"]
mod watch_test;

/// Receives the changes of one key or prefix. Dropping it ends the watch.
///
/// Created by [`DLmdb::watch`](crate::DLmdb::watch) and
/// [`DLmdb::watch_prefix`](crate::DLmdb::watch_prefix).
///
/// # How to use it
///
/// ```rust,no_run
/// # use d_lmdb::{DLmdb, WatchEventType};
/// # async fn example(db: DLmdb) -> d_lmdb::Result<()> {
/// loop {
///     // 1. Watch first, so that no write is missed while scanning.
///     let mut watcher = db.watch_prefix("/tasks/")?;
///
///     // 2. Scan once, to find what is already there.
///     let tasks = db.scan_prefix("/tasks/", None, None)?;
///     for (key, value) in &tasks.entries {
///         println!("found {key:?} = {value:?}");
///     }
///
///     // 3. Wait for new changes.
///     while let Some(event) = watcher.recv().await? {
///         match event.event_type {
///             // The scan has already returned changes up to `tasks.revision`.
///             WatchEventType::Put if event.revision > tasks.revision => {
///                 println!("new {:?} = {:?}", event.key, event.value);
///             }
///             // 4. Some changes were missed: start again.
///             WatchEventType::Canceled => break,
///             _ => {}
///         }
///     }
/// }
/// # }
/// ```
///
/// # What it does not tell you
///
/// - **Some missed changes.** For example, a node that was offline and catches up may skip events
///   without sending `Canceled`. So also scan from time to time.
/// - **That a key expired.**
/// - **That the node stopped because of an error.** The watch then stays open and silent.
pub struct Watcher {
    handle: WatcherHandle,
}

impl Watcher {
    pub(crate) fn new(handle: WatcherHandle) -> Self {
        Self { handle }
    }

    /// Waits for the next event. Returns `None` when the watch has ended: after `Canceled`, or
    /// because the node was closed.
    ///
    /// | Event | Meaning |
    /// |---|---|
    /// | `Put` | `key` was written; `value` is what was written |
    /// | `Delete` | `key` was deleted, or did not exist; `value` is empty |
    /// | `Canceled` | You received too slowly and missed changes; this is the last event |
    /// | `Progress` | Sent regularly to show that the watch is alive; ignore it |
    ///
    /// All changes of one batch have the same `revision`. `prev_value` is always `None`.
    ///
    /// You can use this in `tokio::select!` without losing events.
    ///
    /// # Errors
    ///
    /// The stored value is damaged. You can call `recv` again to get the next event.
    pub async fn recv(&mut self) -> Result<Option<WatchEvent>> {
        while let Some(event) = self.handle.receiver_mut().recv().await {
            if let Some(event) = decode_event(event)? {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }
}

impl fmt::Debug for Watcher {
    fn fmt(
        &self,
        f: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        f.debug_struct("Watcher")
            .field("key", self.handle.key())
            .field("is_prefix", &self.handle.is_prefix())
            .finish_non_exhaustive()
    }
}

/// Removes the headers from the value. Only `Put` carries a value.
///
/// d-engine reports every successful compare-and-swap as a `Put`, also one that deleted the key or
/// changed nothing. Returns `None` if nothing changed.
fn decode_event(mut event: WatchEvent) -> Result<Option<WatchEvent>> {
    if event.event_type == WatchEventType::Put && Value::is_no_change(&event.value) {
        return Ok(None);
    }
    if event.event_type == WatchEventType::Put && Value::is_delete(&event.value) {
        event.event_type = WatchEventType::Delete;
        event.value.clear();
    }
    if event.event_type == WatchEventType::Put {
        let payload = match Value::decode(Value::split_write_time(&event.value).1) {
            Ok(Value::Raw(payload) | Value::Ttl { payload, .. }) => event.value.slice_ref(payload),
            Err(()) => return Err(Error::Storage("corrupt value: invalid tag byte".into())),
        };
        event.value = payload;
    }
    Ok(Some(event))
}
