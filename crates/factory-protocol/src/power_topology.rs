//! Protocol messages for world-scoped power-topology mutations.
//!
//! Sibling wire family to [`mutation`](crate::mutation). Power topology ops
//! mutate world-scoped power-network state (connect / disconnect / attach /
//! detach / lifecycle) and run through a parallel scheduling queue so both
//! families apply deterministically at the same pre-tick slot.
//!
//! # Message Flow
//!
//! 1. Client sends [`WorldMutationRequest`] with ops.
//! 2. Server validates world-membership of every ref, schedules, and broadcasts
//!    [`WorldMutationScheduled`] to all clients (or sends
//!    [`WorldMutationRejected`] to the originating client).
//! 3. At `apply_at_tick`, server applies and includes [`AppliedWorldMutation`]
//!    in `ServerTick::world_mutations_applied`.
//! 4. All clients apply the same ops at the same tick (deterministic).

use crate::{ScheduledMutationHandle, ScheduledMutationOrigin};
use factory_types::{Ticks, WorldId};
use rkyv::{Archive, Deserialize, Serialize};

pub use factory_core::world::{
    ActivePowerBufferIdRef, EnergyBufferIdRef, PassiveConsumerIdRef, PassiveGeneratorIdRef,
    PowerIdKind, PowerNodeIdRef, PowerTopologyOp, WorldIdMappings, WorldMutationErrorKind, WorldOp,
};

// =============================================================================
// Client → Server
// =============================================================================

/// Client requests a world-scoped power-topology mutation.
///
/// Carries `world_id` at the top level (unlike [`SegmentMutationRequest`](crate::mutation::SegmentMutationRequest)
/// which is segment-scoped). Each [`PowerTopologyOp`] carries its own
/// segment where relevant — the top-level `world_id` is the validation
/// scope for every ref in the op list.
///
/// Commit semantics are best-effort per-op: the server applies every op
/// that survives validation at apply time, and any that fail surface in
/// [`AppliedWorldMutation::op_failures`]. There is no all-or-nothing
/// mode — upper layers that want all-or-nothing guarantees must submit
/// batches they've already locally validated via
/// `validate_power_topology_ops`, or treat any non-empty `op_failures`
/// as a full-batch failure themselves.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct WorldMutationRequest {
    /// Client-local ID for matching the server's response. Monotonically
    /// increasing per client session. Shares the `u64` id space with
    /// `SegmentMutationRequest::request_id` so collisions are impossible.
    pub request_id: u64,
    /// World whose power topology is being mutated.
    pub world_id: WorldId,
    /// The ops to apply. Today every variant is `WorldOp::PowerTopology(...)`;
    /// future world-scoped categories slot in as new `WorldOp` variants.
    pub ops: Vec<WorldOp>,
}

// =============================================================================
// Server → All Clients (broadcast)
// =============================================================================

/// Server confirms a power-topology request and schedules it for all clients.
///
/// Broadcast to ALL clients. The originating client (if any) matches by
/// `request_id` and treats it as an ack; other clients queue the entry
/// for apply. Non-originators can also inspect [`Self::origin`] to
/// distinguish player-driven requests from server-driven ones (see sibling
/// [`crate::mutation::SegmentMutationScheduled`]).
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct WorldMutationScheduled {
    /// Echoed from the originating client's request. `0` for server-
    /// originated requests.
    pub request_id: u64,
    /// Unique identifier for this scheduled entry. Shared id space with
    /// [`crate::mutation::SegmentMutationScheduled::handle`] so either family's
    /// handle can be cancelled via the same [`crate::CancelScheduledMutation`]
    /// wire message.
    pub handle: ScheduledMutationHandle,
    /// Origin of this scheduled request. See sibling
    /// [`crate::mutation::SegmentMutationScheduled::origin`].
    pub origin: ScheduledMutationOrigin,
    /// World whose power topology is being mutated.
    pub world_id: WorldId,
    /// The ops (same as request, possibly normalized).
    pub ops: Vec<WorldOp>,
    /// Tick when the server validated and accepted the request.
    pub accepted_at_tick: Ticks,
    /// Tick when all clients apply the ops.
    pub apply_at_tick: Ticks,
}

impl factory_types::ScheduledMutation for WorldMutationScheduled {
    fn scheduled_handle(&self) -> ScheduledMutationHandle {
        self.handle
    }
}

/// A power-topology request that has been applied by the server at the
/// current tick.
///
/// Included in `ServerTick::world_mutations_applied` on the tick when the
/// ops take effect. Carries `id_mappings` so clients can resolve
/// pending-in-batch refs to the real ids/generations allocated by the
/// server.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct AppliedWorldMutation {
    pub request_id: u64,
    pub world_id: WorldId,
    pub ops: Vec<WorldOp>,
    /// Pending→real id mappings for each creation op.
    pub id_mappings: WorldIdMappings,
    /// Per-op failures. Each entry is `(op_index, error)` where
    /// `op_index` is the position in `ops`. Empty if every op
    /// committed cleanly.
    pub op_failures: Vec<(u32, WorldMutationErrorKind)>,
}

// =============================================================================
// Server → Originating Client Only
// =============================================================================

/// Server rejects a power-topology request. Unicast to originating client.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct WorldMutationRejected {
    /// Echoed from the client's request.
    pub request_id: u64,
    /// Why the request was rejected.
    pub error: WorldMutationErrorKind,
}

// `WorldMutationErrorKind` and `PowerIdKind` live in
// `factory_core::world::power_wire_ops` so the validator and apply
// executor can produce them directly. Re-exported at the top of this
// module for protocol callers.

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
        let req = WorldMutationRequest {
            request_id: 7,
            world_id: WorldId(0),
            ops: crate::world_ops![],
        };
        let rt = roundtrip!(req, WorldMutationRequest);
        assert_eq!(rt.request_id, 7);
        assert!(rt.ops.is_empty());
    }

    #[test]
    fn power_topology_request_roundtrip_with_ops() {
        let req = WorldMutationRequest {
            request_id: 1,
            world_id: WorldId(0),
            ops: crate::world_ops![
                PowerTopologyOp::AddPowerNode,
                PowerTopologyOp::AddPowerNode,
                PowerTopologyOp::ConnectPowerNodes {
                    a: PowerNodeIdRef::PendingInBatch(0),
                    b: PowerNodeIdRef::PendingInBatch(1),
                },
            ],
        };
        let rt = roundtrip!(req, WorldMutationRequest);
        assert_eq!(rt.ops.len(), 3);
    }

    #[test]
    fn world_mutations_scheduled_roundtrip() {
        use crate::{ClientId, ScheduledMutationHandle, ScheduledMutationOrigin};

        let msg = WorldMutationScheduled {
            request_id: 99,
            handle: ScheduledMutationHandle(31),
            origin: ScheduledMutationOrigin::Client(ClientId(2)),
            world_id: WorldId(0),
            ops: crate::world_ops![PowerTopologyOp::DisconnectPowerNodes {
                a: PowerNodeIdRef::existing(
                    factory_types::PowerNodeRef::new(WorldId(0), PowerNodeId(1)),
                    0,
                ),
                b: PowerNodeIdRef::existing(
                    factory_types::PowerNodeRef::new(WorldId(0), PowerNodeId(2)),
                    0,
                ),
            }],
            accepted_at_tick: 100,
            apply_at_tick: 101,
        };
        let rt = roundtrip!(msg, WorldMutationScheduled);
        assert_eq!(rt.request_id, 99);
        assert_eq!(rt.handle.0, 31);
        assert!(matches!(
            rt.origin,
            ScheduledMutationOrigin::Client(ClientId(2))
        ));
        assert_eq!(rt.apply_at_tick, 101);
    }

    #[test]
    fn world_mutations_scheduled_server_origin_roundtrip() {
        use crate::{ScheduledMutationHandle, ScheduledMutationOrigin};

        let msg = WorldMutationScheduled {
            request_id: 0,
            handle: ScheduledMutationHandle(777),
            origin: ScheduledMutationOrigin::Server,
            world_id: WorldId(0),
            ops: crate::world_ops![],
            accepted_at_tick: 100,
            apply_at_tick: 105,
        };
        let rt = roundtrip!(msg, WorldMutationScheduled);
        assert_eq!(rt.handle.0, 777);
        assert!(matches!(rt.origin, ScheduledMutationOrigin::Server));
    }

    #[test]
    fn applied_power_topology_roundtrip() {
        let msg = AppliedWorldMutation {
            request_id: 42,
            world_id: WorldId(0),
            ops: crate::world_ops![PowerTopologyOp::AddPowerNode],
            id_mappings: WorldIdMappings {
                power_nodes: vec![(0, PowerNodeId(5), 0)],
                ..Default::default()
            },
            op_failures: vec![],
        };
        let rt = roundtrip!(msg, AppliedWorldMutation);
        assert_eq!(rt.id_mappings.power_nodes.len(), 1);
        assert_eq!(rt.id_mappings.power_nodes[0].1, PowerNodeId(5));
    }

    #[test]
    fn power_topology_rejected_roundtrip() {
        let msg = WorldMutationRejected {
            request_id: 13,
            error: WorldMutationErrorKind::CrossWorld {
                op_index: 0,
                ref_world: WorldId(1),
                request_world: WorldId(0),
            },
        };
        let rt = roundtrip!(msg, WorldMutationRejected);
        match rt.error {
            WorldMutationErrorKind::CrossWorld {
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
