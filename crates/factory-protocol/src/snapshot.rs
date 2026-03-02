//! Protocol messages for world state snapshots.
//!
//! Used for initial client sync on connect and resync after drift.
//! Snapshot types are stubs — full implementation deferred to Phase 5
//! when segment serialization is added.

use super::mutation::MutationScheduled;
use factory_types::{SegmentId, Ticks};
use rkyv::{Archive, Deserialize, Serialize};

/// Full world state snapshot for initial sync or resync.
///
/// Sent after `ServerWelcome` on client connect, and when a client
/// drifts beyond the resync threshold.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct WorldSnapshot {
    /// The tick this snapshot represents.
    pub tick: Ticks,
    /// Serialized segment states.
    pub segments: Vec<SegmentSnapshot>,
    // Phase 5: Add power, drone, fluid, research snapshots here.
    /// Pending mutations that haven't completed yet.
    /// Client needs these to queue for future application.
    pub pending_mutations: Vec<MutationScheduled>,
}

/// Serialized state of a single segment.
///
/// The `data` field contains the segment serialized as opaque bytes.
/// The format is intentionally unspecified at the protocol level to allow
/// the serialization format to evolve (serde+bincode, rkyv, etc.).
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SegmentSnapshot {
    /// Which segment this snapshot represents.
    pub segment_id: SegmentId,
    /// Serialized segment data (format-agnostic).
    pub data: Vec<u8>,
}
