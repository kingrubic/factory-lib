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

use crate::{ScheduledMutationHandle, ScheduledMutationOrigin};
use factory_types::{Ticks, WorldId};
use rkyv::{Archive, Deserialize, Serialize};

pub use factory_core::world::{
    ActivePowerBufferIdRef, EnergyBufferIdRef, PassiveConsumerIdRef, PassiveGeneratorIdRef,
    PowerIdKind, PowerIdMappings, PowerNodeIdRef, PowerTopologyErrorKind, PowerTopologyOp,
};

// =============================================================================
// Client → Server
// =============================================================================

/// Client requests a world-scoped power-topology mutation.
///
/// Carries `world_id` at the top level (unlike [`MutationRequest`](crate::mutation::MutationRequest)
/// which is segment-scoped). Each [`PowerTopologyOp`] carries its own
/// segment where relevant — the top-level `world_id` is the validation
/// scope for every ref in the op list.
///
/// Commit semantics are best-effort per-op: the server applies every op
/// that survives validation at apply time, and any that fail surface in
/// [`AppliedPowerTopology::op_failures`]. There is no all-or-nothing
/// mode — upper layers that want all-or-nothing guarantees must submit
/// batches they've already locally validated via
/// `validate_power_topology_ops`, or treat any non-empty `op_failures`
/// as a full-batch failure themselves.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct PowerTopologyRequest {
    /// Client-local ID for matching the server's response. Monotonically
    /// increasing per client session. Shares the `u64` id space with
    /// `MutationRequest::request_id` so collisions are impossible.
    pub request_id: u64,
    /// Optional client-pre-assigned [`ScheduledMutationHandle`]. See
    /// [`crate::mutation::MutationRequest::handle`] for the shared
    /// allocation contract (prefix ownership, fallback semantics on
    /// `None`).
    ///
    /// The handle enables [`crate::CancelScheduledMutation`] on
    /// power-topology entries. Cross-batch entity refs
    /// (`*IdRef::PendingInScheduled`) are **NOT** supported for
    /// `PowerTopologyOp` as of Phase 9b — the B3 cross-batch-ref
    /// variant only lives on the segment-scoped wire ref enums
    /// (`FactoryIdRef`, `StorageIdRef`, `RouterIdRef`, `BeltIdRef`,
    /// `StationIdRef`, `FluidNodeIdRef`, `FluidTankIdRef`,
    /// `PassiveFluidSourceIdRef`). `PowerNodeIdRef` and its siblings
    /// support only `Existing` and `PendingInBatch`.
    pub handle: Option<ScheduledMutationHandle>,
    /// World whose power topology is being mutated.
    pub world_id: WorldId,
    /// The ops to apply.
    pub ops: Vec<PowerTopologyOp>,
    /// Per-op opaque metadata (indexed parallel to `ops`). Core protocol
    /// treats as opaque bytes; game layer encodes/decodes game-specific data.
    pub op_metadata: Vec<Option<Vec<u8>>>,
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
/// [`crate::mutation::MutationScheduled`]).
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct PowerTopologyScheduled {
    /// Echoed from the originating client's request. `0` for server-
    /// originated requests.
    pub request_id: u64,
    /// Unique identifier for this scheduled entry. Shared id space with
    /// [`crate::mutation::MutationScheduled::handle`] so either family's
    /// handle can be cancelled via the same [`crate::CancelScheduledMutation`]
    /// wire message.
    pub handle: ScheduledMutationHandle,
    /// Origin of this scheduled request. See sibling
    /// [`crate::mutation::MutationScheduled::origin`].
    pub origin: ScheduledMutationOrigin,
    /// World whose power topology is being mutated.
    pub world_id: WorldId,
    /// The ops (same as request, possibly normalized).
    pub ops: Vec<PowerTopologyOp>,
    /// Passthrough op metadata from the request.
    pub op_metadata: Vec<Option<Vec<u8>>>,
    /// Tick when the server validated and accepted the request.
    pub accepted_at_tick: Ticks,
    /// Tick when all clients apply the ops.
    pub apply_at_tick: Ticks,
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
    /// Per-op failures. Each entry is `(op_index, error)` where
    /// `op_index` is the position in `ops`. Empty if every op
    /// committed cleanly.
    pub op_failures: Vec<(u32, PowerTopologyErrorKind)>,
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

// `PowerTopologyErrorKind` and `PowerIdKind` live in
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
        let req = PowerTopologyRequest {
            request_id: 7,
            handle: None,
            world_id: WorldId(0),
            ops: vec![],
            op_metadata: vec![],
        };
        let rt = roundtrip!(req, PowerTopologyRequest);
        assert_eq!(rt.request_id, 7);
        assert!(rt.ops.is_empty());
        assert!(rt.handle.is_none());
    }

    #[test]
    fn power_topology_request_roundtrip_with_handle() {
        let req = PowerTopologyRequest {
            request_id: 2,
            handle: Some(crate::ScheduledMutationHandle::new(3, 11)),
            world_id: WorldId(0),
            ops: vec![],
            op_metadata: vec![],
        };
        let rt = roundtrip!(req, PowerTopologyRequest);
        let h = rt.handle.expect("handle preserved");
        assert_eq!(h.prefix(), 3);
        assert_eq!(h.seq(), 11);
    }

    #[test]
    fn power_topology_request_roundtrip_with_ops() {
        let req = PowerTopologyRequest {
            request_id: 1,
            handle: None,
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
        };
        let rt = roundtrip!(req, PowerTopologyRequest);
        assert_eq!(rt.ops.len(), 3);
        assert_eq!(rt.op_metadata[2].as_deref(), Some(&[42u8][..]));
    }

    #[test]
    fn power_topology_scheduled_roundtrip() {
        use crate::{ClientId, ScheduledMutationHandle, ScheduledMutationOrigin};

        let msg = PowerTopologyScheduled {
            request_id: 99,
            handle: ScheduledMutationHandle(31),
            origin: ScheduledMutationOrigin::Client(ClientId(2)),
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
        };
        let rt = roundtrip!(msg, PowerTopologyScheduled);
        assert_eq!(rt.request_id, 99);
        assert_eq!(rt.handle.0, 31);
        assert!(matches!(
            rt.origin,
            ScheduledMutationOrigin::Client(ClientId(2))
        ));
        assert_eq!(rt.apply_at_tick, 101);
    }

    #[test]
    fn power_topology_scheduled_server_origin_roundtrip() {
        use crate::{ScheduledMutationHandle, ScheduledMutationOrigin};

        let msg = PowerTopologyScheduled {
            request_id: 0,
            handle: ScheduledMutationHandle(777),
            origin: ScheduledMutationOrigin::Server,
            world_id: WorldId(0),
            ops: vec![],
            op_metadata: vec![],
            accepted_at_tick: 100,
            apply_at_tick: 105,
        };
        let rt = roundtrip!(msg, PowerTopologyScheduled);
        assert_eq!(rt.handle.0, 777);
        assert!(matches!(rt.origin, ScheduledMutationOrigin::Server));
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
