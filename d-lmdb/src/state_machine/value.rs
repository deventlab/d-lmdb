//! The format of a value. The state machine defines it: it needs the times in it to decide whether
//! a key has expired. The Raft log stores these bytes without reading them.
//!
//! # Stored value
//!
//! The first byte is a tag that tells the layout:
//!
//!   [0x00][payload...]                              no TTL
//!   [0x01][expires_at: u64 big-endian][payload...]  TTL
//!
//! # Write time
//!
//! In the Raft log, the time of the write comes first:
//!
//!   [0x02][written_at: u64 big-endian][stored value...]
//!
//! All nodes use it to decide whether a key has expired, so they get the same result. It is
//! removed before the value is stored.
//!
//! # Compare-and-swap without a new value
//!
//! In the Raft log, a compare-and-swap must have a new value. These two special values are not
//! stored:
//!
//!   [0x02][written_at: u64 big-endian][0x03]  delete the key
//!   [0x02][written_at: u64 big-endian][0x04]  change nothing, only compare

#[cfg(test)]
#[path = "value_test.rs"]
mod value_test;

const TAG_RAW: u8 = 0x00;
const TAG_TTL: u8 = 0x01;
const TAG_WRITE_TIME: u8 = 0x02;
const TAG_DELETE: u8 = 0x03;
const TAG_NO_CHANGE: u8 = 0x04;

const TTL_HEADER_LEN: usize = 1 + 8; // tag + u64 expires_at
const WRITE_TIME_HEADER_LEN: usize = 1 + 8; // tag + u64 written_at

pub enum Value<'a> {
    Raw(&'a [u8]),
    Ttl { expires_at: u64, payload: &'a [u8] },
}

impl<'a> Value<'a> {
    /// Wrap a plain value.
    pub(crate) fn encode_raw(payload: &[u8]) -> Vec<u8> {
        let mut buf = Vec::with_capacity(1 + payload.len());
        buf.push(TAG_RAW);
        buf.extend_from_slice(payload);
        buf
    }

    /// Wrap a value with absolute expiry (Unix secs).
    pub(crate) fn encode_ttl(
        payload: &[u8],
        expires_at: Option<u64>,
    ) -> Vec<u8> {
        let Some(ts) = expires_at else {
            return Self::encode_raw(payload);
        };
        let mut buf = Vec::with_capacity(TTL_HEADER_LEN + payload.len());
        buf.push(TAG_TTL);
        buf.extend_from_slice(&ts.to_be_bytes());
        buf.extend_from_slice(payload);
        buf
    }

    /// Prefix an encoded value with the time of the write (Unix secs).
    pub(crate) fn add_write_time(
        encoded: &[u8],
        written_at: u64,
    ) -> Vec<u8> {
        let mut buf = Vec::with_capacity(WRITE_TIME_HEADER_LEN + encoded.len());
        buf.push(TAG_WRITE_TIME);
        buf.extend_from_slice(&written_at.to_be_bytes());
        buf.extend_from_slice(encoded);
        buf
    }

    /// Split a value from the Raft log into the time of the write and the value to store.
    /// Entries written by older versions have no time.
    pub(crate) fn split_write_time(logged: &[u8]) -> (Option<u64>, &[u8]) {
        match logged.split_first_chunk::<WRITE_TIME_HEADER_LEN>() {
            Some(([TAG_WRITE_TIME, time @ ..], encoded)) => {
                (Some(u64::from_be_bytes(*time)), encoded)
            }
            _ => (None, logged),
        }
    }

    /// The new value of a compare-and-swap that deletes the key.
    pub(crate) fn encode_delete(written_at: u64) -> Vec<u8> {
        Self::add_write_time(&[TAG_DELETE], written_at)
    }

    /// Whether a value from the Raft log was made by [`Self::encode_delete`].
    pub(crate) fn is_delete(logged: &[u8]) -> bool {
        matches!(Self::split_write_time(logged), (Some(_), [TAG_DELETE]))
    }

    /// The new value of a compare-and-swap that only compares.
    pub(crate) fn encode_no_change(written_at: u64) -> Vec<u8> {
        Self::add_write_time(&[TAG_NO_CHANGE], written_at)
    }

    /// Whether a value from the Raft log was made by [`Self::encode_no_change`].
    pub(crate) fn is_no_change(logged: &[u8]) -> bool {
        matches!(Self::split_write_time(logged), (Some(_), [TAG_NO_CHANGE]))
    }

    /// Decode stored bytes back into an Envelope.
    /// Returns Err if the tag byte is unrecognized.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Value<'_>, ()> {
        match bytes.first() {
            Some(&TAG_RAW) => Ok(Value::Raw(&bytes[1..])),
            Some(&TAG_TTL) => {
                if bytes.len() < TTL_HEADER_LEN {
                    return Err(());
                }
                let expires_at = u64::from_be_bytes(bytes[1..9].try_into().unwrap());
                Ok(Value::Ttl {
                    expires_at,
                    payload: &bytes[TTL_HEADER_LEN..],
                })
            }
            _ => Err(()),
        }
    }
}
