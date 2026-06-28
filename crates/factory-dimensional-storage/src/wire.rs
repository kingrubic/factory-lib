//! The **folded advisory wire** (GH #198 D3b): the changed-`{buckets, caps}`
//! broadcast + the full-`{buckets, caps}` resync snapshot.
//!
//! These messages are *advisory* UI data — the universe-wide pool aggregates
//! that live nowhere else (player deposit/withdraw + cap changes can't be
//! derived client-side from the replicated segment ops). They ride **no**
//! lockstep wire and carry **no** determinism (design §5/§6); the registry is
//! never on the wire (server-only, §3.3). The messages fold into this crate —
//! there is no separate `-protocol` crate (decided 2026-06-28) — and stay
//! opaque to `factory-server` / `factory-protocol` (carried as a `Vec<u8>`
//! payload the embedder routes to the [`DimensionalPoolMirror`]).
//!
//! Framing: a little-endian [`DIMENSIONAL_WIRE_VERSION`] (`u16`) prefix, then
//! the rkyv-encoded [`DimensionalMessage`]. No gzip (the payloads are tiny) and
//! no magic (the embedder routes these to the right handler). The version is a
//! defensive belt-and-suspenders check; the embedder still owns the connect-
//! time compatibility decision (out-of-band ⇒ embedder-owned, see
//! `out-of-band-consumers.md`).
//!
//! [`DimensionalPoolMirror`]: crate::DimensionalPoolMirror

use factory_types::ItemType;
use rkyv::rancor::Error as RancorError;
use rkyv::util::AlignedVec;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::DimensionalStorage;

/// Version of the folded advisory wire. Bump on any breaking change to the
/// `DimensionalMessage` layout. **Independent of**
/// `factory_protocol::PROTOCOL_VERSION` (the advisory wire is not a
/// `factory-protocol` type) and of
/// [`DIMENSIONAL_SAVE_VERSION`](crate::DIMENSIONAL_SAVE_VERSION) (a separate
/// artifact).
pub const DIMENSIONAL_WIRE_VERSION: u16 = 1;

/// One advisory wire message. The client [`DimensionalPoolMirror`] decodes it
/// and updates its `{buckets, caps}` view; nothing else interprets it.
///
/// [`DimensionalPoolMirror`]: crate::DimensionalPoolMirror
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Debug, Clone, PartialEq, Eq)]
pub(crate) enum DimensionalMessage {
    /// A **full** snapshot — every bucket balance + every soft cap. Sent
    /// per-client at welcome / full-resync so a late-joiner starts from the
    /// authoritative aggregate. The mirror REPLACE-applies it.
    Snapshot {
        /// `(item, balance)` for every allocated bucket.
        buckets: Vec<(ItemType, u64)>,
        /// `(item, cap)` for every item with a soft cap.
        caps: Vec<(ItemType, u64)>,
    },
    /// A **delta** — only the buckets / caps that changed since the last flush.
    /// Bucket values are absolute (idempotent merge); a cap of `None` means the
    /// cap was cleared (back to unlimited). Broadcast on the
    /// [`DIMENSIONAL_BROADCAST_INTERVAL`](crate::DIMENSIONAL_BROADCAST_INTERVAL)
    /// cadence.
    Delta {
        /// `(item, new_balance)` for each changed bucket.
        buckets: Vec<(ItemType, u64)>,
        /// `(item, new_cap_or_cleared)` for each changed cap.
        caps: Vec<(ItemType, Option<u64>)>,
    },
}

/// Encode a [`DimensionalMessage`] into a versioned payload (`u16` version
/// prefix + rkyv body).
pub(crate) fn encode(msg: &DimensionalMessage) -> Vec<u8> {
    let body = rkyv::to_bytes::<RancorError>(msg)
        .expect("dimensional advisory wire rkyv serialization is infallible");
    let mut out = Vec::with_capacity(2 + body.len());
    out.extend_from_slice(&DIMENSIONAL_WIRE_VERSION.to_le_bytes());
    out.extend_from_slice(&body);
    out
}

/// Decode a payload produced by [`encode`]. Rejects a truncated payload or a
/// [`DIMENSIONAL_WIRE_VERSION`] mismatch.
pub(crate) fn decode(bytes: &[u8]) -> Result<DimensionalMessage, DimensionalWireError> {
    if bytes.len() < 2 {
        return Err(DimensionalWireError::Truncated);
    }
    let version = u16::from_le_bytes([bytes[0], bytes[1]]);
    if version != DIMENSIONAL_WIRE_VERSION {
        return Err(DimensionalWireError::VersionMismatch {
            found: version,
            expected: DIMENSIONAL_WIRE_VERSION,
        });
    }
    // A `&[u8]` slice carries no rkyv alignment guarantee; copy the body into a
    // 16-byte-aligned buffer before the checked decode (mirrors
    // `factory_addon_types::decode_addon_frame`).
    let mut aligned = AlignedVec::<16>::new();
    aligned.extend_from_slice(&bytes[2..]);
    rkyv::from_bytes::<DimensionalMessage, RancorError>(&aligned)
        .map_err(|e| DimensionalWireError::Rkyv(e.to_string()))
}

impl DimensionalStorage {
    /// Encode a **full** advisory snapshot of the pool (`{buckets, caps}`) for a
    /// resyncing / late-joining client (design §5). The registry is **not**
    /// included — it is server-only and never replicated (§3.3). Sent per-client
    /// after the universe context at welcome / full-resync.
    pub fn encode_snapshot(&self) -> Vec<u8> {
        encode(&DimensionalMessage::Snapshot {
            buckets: self.pool().bucket_entries(),
            caps: self.pool().cap_entries(),
        })
    }

    /// Drain the dirty set and encode the advisory **delta** of changed
    /// `{buckets, caps}`, or `None` if nothing changed since the last flush.
    /// Called by the server bridge on the
    /// [`DIMENSIONAL_BROADCAST_INTERVAL`](crate::DIMENSIONAL_BROADCAST_INTERVAL)
    /// cadence. Bucket / cap values are read **after** this tick's settle, so
    /// they are the current absolute committed values (idempotent on the mirror).
    pub fn take_advisory_delta(&mut self) -> Option<Vec<u8>> {
        let (dirty_buckets, dirty_caps) = self.pool_mut().take_dirty();
        if dirty_buckets.is_empty() && dirty_caps.is_empty() {
            return None;
        }
        let buckets = dirty_buckets
            .into_iter()
            .map(|item| (item, self.pool().balance(item)))
            .collect();
        let caps = dirty_caps
            .into_iter()
            .map(|item| (item, self.pool().cap(item)))
            .collect();
        Some(encode(&DimensionalMessage::Delta { buckets, caps }))
    }
}

/// Error from decoding an advisory wire payload
/// ([`DimensionalPoolMirror::apply_advisory`](crate::DimensionalPoolMirror::apply_advisory)).
#[derive(Debug)]
pub enum DimensionalWireError {
    /// Payload is shorter than the 2-byte version header.
    Truncated,
    /// Version prefix does not match [`DIMENSIONAL_WIRE_VERSION`].
    VersionMismatch {
        /// The version found in the payload header.
        found: u16,
        /// The version this build expects ([`DIMENSIONAL_WIRE_VERSION`]).
        expected: u16,
    },
    /// rkyv failed to validate / deserialize the message body.
    Rkyv(String),
}

impl std::fmt::Display for DimensionalWireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DimensionalWireError::Truncated => {
                write!(
                    f,
                    "dimensional advisory payload truncated (< 2-byte header)"
                )
            }
            DimensionalWireError::VersionMismatch { found, expected } => write!(
                f,
                "dimensional advisory wire version mismatch: found {found}, expected {expected}"
            ),
            DimensionalWireError::Rkyv(msg) => {
                write!(f, "dimensional advisory wire rkyv error: {msg}")
            }
        }
    }
}

impl std::error::Error for DimensionalWireError {}

#[cfg(test)]
mod tests {
    use super::*;

    const IRON: ItemType = 1;
    const COPPER: ItemType = 2;

    #[test]
    fn snapshot_round_trips() {
        let msg = DimensionalMessage::Snapshot {
            buckets: vec![(IRON, 100), (COPPER, 50)],
            caps: vec![(IRON, 1000)],
        };
        let bytes = encode(&msg);
        assert_eq!(decode(&bytes).unwrap(), msg);
    }

    #[test]
    fn delta_round_trips_with_cleared_cap() {
        let msg = DimensionalMessage::Delta {
            buckets: vec![(IRON, 7)],
            caps: vec![(IRON, Some(500)), (COPPER, None)],
        };
        let bytes = encode(&msg);
        assert_eq!(decode(&bytes).unwrap(), msg);
    }

    #[test]
    fn decode_rejects_truncated() {
        assert!(matches!(
            decode(&[0u8]),
            Err(DimensionalWireError::Truncated)
        ));
    }

    #[test]
    fn decode_rejects_version_mismatch() {
        let mut bytes = encode(&DimensionalMessage::Delta {
            buckets: vec![(IRON, 1)],
            caps: vec![],
        });
        bytes[0] = bytes[0].wrapping_add(1);
        assert!(matches!(
            decode(&bytes),
            Err(DimensionalWireError::VersionMismatch { expected, .. }) if expected == DIMENSIONAL_WIRE_VERSION
        ));
    }

    #[test]
    fn encode_snapshot_reflects_pool() {
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 42);
        ds.set_cap(COPPER, 9);
        let bytes = ds.encode_snapshot();
        let DimensionalMessage::Snapshot { buckets, caps } = decode(&bytes).unwrap() else {
            panic!("expected a snapshot");
        };
        assert_eq!(buckets, vec![(IRON, 42)]);
        assert_eq!(caps, vec![(COPPER, 9)]);
    }

    #[test]
    fn take_advisory_delta_drains_dirty() {
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 10);
        ds.set_cap(IRON, 100);
        let bytes = ds.take_advisory_delta().expect("dirty changes present");
        let DimensionalMessage::Delta { buckets, caps } = decode(&bytes).unwrap() else {
            panic!("expected a delta");
        };
        assert_eq!(buckets, vec![(IRON, 10)]);
        assert_eq!(caps, vec![(IRON, Some(100))]);
        // The dirty set is drained — a second call with no changes is `None`.
        assert!(ds.take_advisory_delta().is_none());
    }

    #[test]
    fn delta_separates_bucket_and_cap_dirty() {
        // A bucket-only change must not drag a `None` cap entry along.
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 5);
        let bytes = ds.take_advisory_delta().unwrap();
        let DimensionalMessage::Delta { buckets, caps } = decode(&bytes).unwrap() else {
            panic!("expected a delta");
        };
        assert_eq!(buckets, vec![(IRON, 5)]);
        assert!(caps.is_empty(), "no cap changed → empty cap delta");
    }
}
