//! Protocol messages for world-scoped power-topology mutations.
//!
//! Sibling wire family to [`mutation`](crate::mutation). Power topology ops
//! mutate world-scoped power-network state (connect / disconnect / attach /
//! detach / lifecycle) and run through a parallel scheduling queue so both
//! families apply deterministically at the same pre-tick slot.
//!
//! # Message Flow
//!
//! 1. Client sends [`PowerTopologyRequest`] with ops + metadata.
//! 2. Server validates world-membership of every ref, schedules, and broadcasts
//!    [`PowerTopologyScheduled`] to all clients (or sends
//!    [`PowerTopologyRejected`] to the originating client).
//! 3. At `apply_at_tick`, server applies and includes [`AppliedPowerTopology`]
//!    in `ServerTick::power_topology_applied`.
//! 4. All clients apply the same ops at the same tick (deterministic).

use factory_types::{SegmentId, Ticks, WorldId};
use rkyv::{Archive, Deserialize, Serialize};

pub use factory_core::world::{
    ActivePowerBufferIdRef, EnergyBufferIdRef, PassiveConsumerIdRef, PassiveGeneratorIdRef,
    PowerIdMappings, PowerNodeIdRef, PowerTopologyOp,
};

use crate::mutation::{CommitMode, OperationFailureInfo};

// =============================================================================
// Client → Server
// =============================================================================

/// Client requests a world-scoped power-topology mutation.
///
/// Carries `world_id` at the top level (unlike [`MutationRequest`](crate::mutation::MutationRequest)
/// which is segment-scoped). Each [`PowerTopologyOp`] carries its own
/// segment where relevant — the top-level `world_id` is the validation
/// scope for every ref in the op list.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct PowerTopologyRequest {
    /// Client-local ID for matching the server's response. Monotonically
    /// increasing per client session. Shares the `u64` id space with
    /// `MutationRequest::request_id` so collisions are impossible.
    pub request_id: u64,
    /// World whose power topology is being mutated.
    pub world_id: WorldId,
    /// The ops to apply.
    pub ops: Vec<PowerTopologyOp>,
    /// Per-op opaque metadata (indexed parallel to `ops`). Core protocol
    /// treats as opaque bytes; game layer encodes/decodes game-specific data.
    pub op_metadata: Vec<Option<Vec<u8>>>,
    /// How to commit this batch.
    /// `Atomic` (default): all-or-nothing — any op failure rejects the batch.
    /// `BestEffort`: apply what succeeds, report per-op failures.
    pub commit_mode: CommitMode,
}

// =============================================================================
// Server → All Clients (broadcast)
// =============================================================================

/// Server confirms a power-topology request and schedules it for all clients.
///
/// Broadcast to ALL clients. The originating client matches by `request_id`
/// and treats it as an ack. Other clients treat `request_id` as opaque.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct PowerTopologyScheduled {
    /// Echoed from the originating client's request.
    pub request_id: u64,
    /// World whose power topology is being mutated.
    pub world_id: WorldId,
    /// The ops (same as request, possibly normalized).
    pub ops: Vec<PowerTopologyOp>,
    /// Passthrough op metadata from the request.
    pub op_metadata: Vec<Option<Vec<u8>>>,
    /// Tick when the server validated and accepted the request.
    pub accepted_at_tick: Ticks,
    /// Tick when all clients apply the ops atomically.
    pub apply_at_tick: Ticks,
    /// Commit mode (passthrough).
    pub commit_mode: CommitMode,
}

/// A power-topology request that has been applied by the server at the
/// current tick.
///
/// Included in `ServerTick::power_topology_applied` on the tick when the
/// ops take effect. Carries `id_mappings` so clients can resolve
/// pending-in-batch refs to the real ids/generations allocated by the
/// server.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct AppliedPowerTopology {
    pub request_id: u64,
    pub world_id: WorldId,
    pub ops: Vec<PowerTopologyOp>,
    pub op_metadata: Vec<Option<Vec<u8>>>,
    /// Pending→real id mappings for each creation op.
    pub id_mappings: PowerIdMappings,
    /// Per-op failures for best-effort commits. Each entry is
    /// `(op_index, failure_info)` where `op_index` is the position in `ops`.
    /// Empty for atomic commits.
    pub op_failures: Vec<(u32, OperationFailureInfo)>,
}

// =============================================================================
// Server → Originating Client Only
// =============================================================================

/// Server rejects a power-topology request. Unicast to originating client.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct PowerTopologyRejected {
    /// Echoed from the client's request.
    pub request_id: u64,
    /// Why the request was rejected.
    pub error: PowerTopologyErrorKind,
}

/// Categories of power-topology rejection errors.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
#[non_exhaustive]
pub enum PowerTopologyErrorKind {
    /// The target world does not exist.
    WorldNotFound { world_id: WorldId },
    /// A ref in the request pointed at a different world than the request's
    /// declared `world_id`. `op_index` is the position in `ops`.
    CrossWorld {
        op_index: u32,
        ref_world: WorldId,
        request_world: WorldId,
    },
    /// An entity attach/detach op named a segment whose world differs from
    /// the request's `world_id`.
    EntityCrossWorld {
        op_index: u32,
        segment: SegmentId,
        request_world: WorldId,
    },
    /// A `PendingInBatch(index)` ref named an index past the number of
    /// creation ops of that kind earlier in the request.
    UnresolvedPendingInBatch { op_index: u32, kind: PowerIdKind },
    /// An `Existing` ref's claimed generation did not match the server's
    /// per-slot sidecar, or the slot was freed without reuse.
    StaleReference {
        op_index: u32,
        kind: PowerIdKind,
        claimed_gen: u16,
        actual_gen: Option<u16>,
    },
    /// An op failed structural validation (e.g., duplicate connection,
    /// entity already attached, consumer not on a network).
    InvalidOperation { op_index: u32, reason: String },
    /// Structural failure from the underlying core apply path.
    ApplyFailed { op_index: u32, reason: String },
    /// Client is not subscribed to the target world.
    WorldNotAssigned { world_id: WorldId },
}

/// Which kind of power id a ref was pointing at — used by
/// [`PowerTopologyErrorKind::StaleReference`] and
/// [`PowerTopologyErrorKind::UnresolvedPendingInBatch`].
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PowerIdKind {
    PowerNode,
    PassiveGenerator,
    EnergyBuffer,
    PassiveConsumer,
    ActivePowerBuffer,
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::PowerNodeId;

    macro_rules! roundtrip {
        ($value:expr, $ty:ty) => {{
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&$value).unwrap();
            rkyv::from_bytes::<$ty, rkyv::rancor::Error>(&bytes).unwrap()
        }};
    }

    #[test]
    fn power_topology_request_roundtrip_empty() {
        let req = PowerTopologyRequest {
            request_id: 7,
            world_id: WorldId(0),
            ops: vec![],
            op_metadata: vec![],
            commit_mode: CommitMode::Atomic,
        };
        let rt = roundtrip!(req, PowerTopologyRequest);
        assert_eq!(rt.request_id, 7);
        assert!(rt.ops.is_empty());
    }

    #[test]
    fn power_topology_request_roundtrip_with_ops() {
        let req = PowerTopologyRequest {
            request_id: 1,
            world_id: WorldId(0),
            ops: vec![
                PowerTopologyOp::AddPowerNode,
                PowerTopologyOp::AddPowerNode,
                PowerTopologyOp::ConnectPowerNodes {
                    a: PowerNodeIdRef::PendingInBatch(0),
                    b: PowerNodeIdRef::PendingInBatch(1),
                },
            ],
            op_metadata: vec![None, None, Some(vec![42])],
            commit_mode: CommitMode::BestEffort,
        };
        let rt = roundtrip!(req, PowerTopologyRequest);
        assert_eq!(rt.ops.len(), 3);
        assert_eq!(rt.op_metadata[2].as_deref(), Some(&[42u8][..]));
    }

    #[test]
    fn power_topology_scheduled_roundtrip() {
        let msg = PowerTopologyScheduled {
            request_id: 99,
            world_id: WorldId(0),
            ops: vec![PowerTopologyOp::DisconnectPowerNodes {
                a: PowerNodeIdRef::existing(
                    factory_types::PowerNodeRef::new(WorldId(0), PowerNodeId(1)),
                    0,
                ),
                b: PowerNodeIdRef::existing(
                    factory_types::PowerNodeRef::new(WorldId(0), PowerNodeId(2)),
                    0,
                ),
            }],
            op_metadata: vec![None],
            accepted_at_tick: 100,
            apply_at_tick: 101,
            commit_mode: CommitMode::Atomic,
        };
        let rt = roundtrip!(msg, PowerTopologyScheduled);
        assert_eq!(rt.request_id, 99);
        assert_eq!(rt.apply_at_tick, 101);
    }

    #[test]
    fn applied_power_topology_roundtrip() {
        let msg = AppliedPowerTopology {
            request_id: 42,
            world_id: WorldId(0),
            ops: vec![PowerTopologyOp::AddPowerNode],
            op_metadata: vec![None],
            id_mappings: PowerIdMappings {
                power_nodes: vec![(0, PowerNodeId(5), 0)],
                ..Default::default()
            },
            op_failures: vec![],
        };
        let rt = roundtrip!(msg, AppliedPowerTopology);
        assert_eq!(rt.id_mappings.power_nodes.len(), 1);
        assert_eq!(rt.id_mappings.power_nodes[0].1, PowerNodeId(5));
    }

    #[test]
    fn power_topology_rejected_roundtrip() {
        let msg = PowerTopologyRejected {
            request_id: 13,
            error: PowerTopologyErrorKind::CrossWorld {
                op_index: 0,
                ref_world: WorldId(1),
                request_world: WorldId(0),
            },
        };
        let rt = roundtrip!(msg, PowerTopologyRejected);
        match rt.error {
            PowerTopologyErrorKind::CrossWorld {
                op_index,
                ref_world,
                request_world,
            } => {
                assert_eq!(op_index, 0);
                assert_eq!(ref_world, WorldId(1));
                assert_eq!(request_world, WorldId(0));
            }
            _ => panic!("expected CrossWorld"),
        }
    }
}
