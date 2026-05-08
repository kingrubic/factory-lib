//! Network protocol messages for factory-lib client/server communication.
//!
//! This crate defines the wire format for minimal-sync lockstep simulation:
//! - Server runs full Universe simulation authoritatively
//! - Clients run local simulation of their assigned segment graph
//! - Server only sends what clients can't compute locally
//!
//! Uses rkyv for zero-copy deserialization.

pub mod mutation;
pub mod power_topology;
pub mod resolver;

pub use factory_core::world::{PowerTopologyOp, WorldOp};

/// Build a `Vec<WorldOp>` from a comma-separated list of
/// [`PowerTopologyOp`] expressions. Wraps each in
/// [`WorldOp::PowerTopology`].
#[macro_export]
macro_rules! world_ops {
    () => { ::std::vec::Vec::<$crate::WorldOp>::new() };
    ( $( $op:expr ),+ $(,)? ) => {
        ::std::vec![ $( $crate::WorldOp::PowerTopology($op) ),+ ]
    };
}

/// Liveness / drift threshold: ticks of silence (no `ClientTickAck`)
/// after which the server unilaterally disconnects a client, and the
/// bound the client uses to garbage-collect its local
/// [`resolver::HandleMappingLookup`] mirror.
///
/// Lives on the wire-contract layer so server and client share one
/// source of truth. At 32 TPS, `480` ticks = 15 seconds. A client that
/// drifts past this point is no longer supported — the server will
/// disconnect it, and any still-live cross-batch ref the client is
/// holding in its handle-mappings mirror is stale by definition.
///
/// # u16 generation sidecar precondition (#76)
///
/// The per-entity generation sidecars used for wire-ABA validation are
/// `u16`. ABA correctness requires that no client's view can be stale
/// enough for the generation field to wrap past the server's current
/// value. Concretely:
///
/// ```text
/// LIVENESS_TIMEOUT_TICKS × max_per_slot_reuse_per_tick < u16::MAX / 2 (= 32767)
/// ```
///
/// At `480`, this allows up to ~68 reuses of the same slot per tick
/// before the precondition breaks — wildly above any realistic
/// factory-sim workload.
///
/// **If you raise `LIVENESS_TIMEOUT_TICKS`, re-check this math.** If
/// the product ever approaches `u16::MAX / 2`, widen the affected
/// sidecar fields (currently `Segment::fluid_network_generations:
/// Vec<u16>`) and the matching `generation` fields on the wire-format
/// `*IdRef::External { generation }` variants to `u32` *before* bumping
/// the threshold.
pub const LIVENESS_TIMEOUT_TICKS: Ticks = 480;

/// Tick below which a terminal handle-index entry can be dropped.
/// Returns the largest `apply_at_tick` that is old enough to be pruned
/// under the [`LIVENESS_TIMEOUT_TICKS`] retention window. Shared between
/// the server's handle-index GC and the client's `handle_mappings` GC
/// so both participants retain for exactly the same window — any entry
/// older than this can't be referenced by a still-connected participant
/// (its originator, if any, would be past the liveness timeout).
///
/// `saturating_sub` keeps the cutoff at 0 during the first
/// `LIVENESS_TIMEOUT_TICKS` ticks of a session (nothing is old enough
/// to prune yet).
pub fn handle_retention_cutoff(current_tick: Ticks) -> Ticks {
    current_tick.saturating_sub(LIVENESS_TIMEOUT_TICKS)
}

use factory_core::drone::messages::{
    CargoDelivery, CargoPickup, DemandExpired, DispatchNotification, DroneReturn,
};
use factory_core::world::WorldIdMappings;
use factory_types::{
    ClientRequestId, FlightId, ItemType, RequestId, SegmentId, StationRef, StationSlotId, Ticks,
    WorldId,
};
use mutation::{
    AppliedSegmentMutation, SegmentIdMappings, SegmentMutationScheduled, UniverseIdMappings,
};
use power_topology::{AppliedWorldMutation, WorldMutationScheduled};
use rkyv::{Archive, Deserialize, Serialize};

// =============================================================================
// Per-handle terminal mappings (scope-typed)
// =============================================================================

/// Per-handle terminal mapping payload, tagged with the wire family that
/// allocated the handle. The B3 cross-batch resolver reads
/// `Segment.segment_id` directly to enforce same-segment refs (§6.3);
/// `World` and `Universe` arms exist so universe-tier ops can land later
/// without further wire breaks.
///
/// `World.mappings` is empty today (world-tier `PowerTopologyOp` carries
/// only `PendingInBatch` refs, never `PendingInScheduled`). The arm is
/// kept structurally so a future world-scoped `PendingInScheduled` lands
/// without a second wire break.
///
/// `Universe.mappings` is empty today (no universe-scoped wire ops
/// exist). Reserved for §6.4.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub enum AppliedMappings {
    Segment {
        segment_id: SegmentId,
        mappings: SegmentIdMappings,
    },
    World {
        world_id: WorldId,
        mappings: WorldIdMappings,
    },
    Universe {
        mappings: UniverseIdMappings,
    },
}

// =============================================================================
// Server -> Client Messages
// =============================================================================

/// Per-tick synchronization message from server to client.
///
/// Contains data the client cannot compute locally:
/// - Cross-segment drone flights entering the client's segment graph
/// - Per-tick segment-targeted drone outputs (Phase 1.5; coexists with the
///   legacy projection until Phase 1.5D's wire break)
/// - Mutations scheduled and applied this tick
/// - Periodic universe-state checksum for desync detection
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ServerTick {
    /// Current simulation tick.
    pub tick: Ticks,
    /// Cross-segment drone flights that will interact with client's segments.
    /// Only includes flights originating from other clients' segments.
    ///
    /// **Phase 1.5 transitional.** This field is the legacy projection that
    /// the Phase 1.5D wire break removes once `drone_outputs` is fully
    /// load-bearing. Until then it is still emitted and ingested via the
    /// legacy path. See `docs/claude/drone-subsystem.md` (Implementation
    /// status).
    pub incoming_drone_flights: Vec<DroneFlightSchedule>,
    /// Per-tick segment-targeted drone outputs filtered to the client's
    /// owned segments. Carries the five drone-network output kinds
    /// (cargo, returns, dispatches, pickups, demand_expirations) wrapped
    /// in [`EnvelopedMessage`] so each one carries a `(SegmentId,
    /// wire_seq)` routing/replay-rejection header. See
    /// `docs/claude/drone-subsystem.md` §5.
    ///
    /// **Phase 1.5A** ships the type and field plumbing. The server does
    /// not yet populate it (default-empty); 1.5C wires the per-client
    /// emit path.
    pub drone_outputs: DroneSegmentOutputs,
    /// Mutations that completed (were applied) at this tick.
    /// Contains ID mappings so clients can resolve pending IDs to actual entity IDs.
    pub segment_mutations_applied: Vec<AppliedSegmentMutation>,
    /// Mutations newly accepted by the server this tick, scheduled for a future `apply_at_tick`.
    /// Broadcast to all clients so they can queue them for deterministic application.
    pub segment_mutations_scheduled: Vec<SegmentMutationScheduled>,
    /// Power-topology requests that completed (were applied) at this tick.
    /// Parallel to [`Self::segment_mutations_applied`] for the power-topology wire family.
    pub world_mutations_applied: Vec<AppliedWorldMutation>,
    /// Power-topology requests newly accepted by the server this tick.
    /// Parallel to [`Self::segment_mutations_scheduled`] for the power-topology wire family.
    pub world_mutations_scheduled: Vec<WorldMutationScheduled>,
    /// Per-World authoritative checksums, emitted every
    /// `CHECKSUM_INTERVAL_TICKS` ticks (empty on off-cadence ticks).
    /// Each entry is `(WorldId, hash)` for the client's subscribed
    /// worlds (filtered server-side from `state.assigned_worlds`). The
    /// client compares each against its local `World::state_hash()` and
    /// emits a `ClientRequestResync` on mismatch or on a structural
    /// divergence (a world the client doesn't know about).
    pub world_checksums: Vec<(WorldId, u64)>,
}

/// Wire wrapper that pairs a drone-output payload with its routing
/// `SegmentId` and a per-universe monotonic emission counter `wire_seq`.
///
/// `wire_seq` is **only** used for old-message rejection at wire ingest
/// (defense-1). It is not a routing key (`SegmentId` is), not a message
/// identifier (`payload.request_id` is, where present), and not a
/// reordering buffer hint (the embedder's transport is responsible for
/// in-order delivery). See `docs/claude/drone-subsystem.md` §6.
///
/// Generic over the payload so the same wrapper applies uniformly to
/// the five drone-output kinds carried by [`DroneSegmentOutputs`].
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq)]
pub struct EnvelopedMessage<T> {
    /// Routing target — must be in the receiving client's
    /// `assigned_segments` for the message to apply.
    pub segment_id: SegmentId,
    /// Per-universe monotonic emission counter. Strictly greater than
    /// the recipient's `last_applied_wire_seq` cursor for the message
    /// to apply.
    pub wire_seq: u32,
    /// The wrapped drone-output payload.
    pub payload: T,
}

/// Per-tick segment-targeted drone outputs, filtered server-side per
/// client to those whose `segment_id` is in the recipient's
/// `assigned_segments`.
///
/// Replaces the legacy `incoming_drone_flights` projection; coexists
/// with it through Phase 1.5C and supersedes it at the Phase 1.5D wire
/// break. Each Vec carries one of the five drone-network output kinds
/// — every message that the server's local `sync_drone_queues` would
/// push to a `Segment.drone_queues` reaches the client owning that
/// segment via the matching field here.
///
/// See `docs/claude/drone-subsystem.md` §5 for the design contract and
/// §8 for the determinism invariant the filter must preserve.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default, PartialEq)]
pub struct DroneSegmentOutputs {
    /// Cargo-pickup notifications targeting supplier segments.
    pub pickups: Vec<EnvelopedMessage<CargoPickup>>,
    /// Cargo-delivery notifications targeting destination segments.
    pub cargo: Vec<EnvelopedMessage<CargoDelivery>>,
    /// Drone-return notifications targeting owner segments.
    pub returns: Vec<EnvelopedMessage<DroneReturn>>,
    /// Dispatch notifications targeting dispatcher segments.
    pub dispatches: Vec<EnvelopedMessage<DispatchNotification>>,
    /// Demand-expired notifications targeting originating-demander
    /// segments.
    pub demand_expirations: Vec<EnvelopedMessage<DemandExpired>>,
}

/// Schedule for a drone flight crossing segment boundaries.
///
/// Sent when a drone from another client's segment will deliver into this
/// client's segment. The client buffers each schedule by `flight_id` (idempotent
/// dedup against repeated emissions) and ingests the cargo into the destination
/// segment's drone queue at the tick matching `arrival_tick`, mirroring the
/// authoritative server-side `process_outbound_arrivals` path.
///
/// `request_id` and `dest_slot` are required to construct the
/// `CargoDelivery` the destination segment expects — these are the same
/// fields the server-side `outbound_arrival_data` projection surfaces.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct DroneFlightSchedule {
    /// Unique flight identifier for tracking. Used by the client as the buffer
    /// dedup key — repeated schedule emissions for the same flight overwrite
    /// the buffer entry rather than duplicating it.
    pub flight_id: FlightId,
    /// Request ID that initiated this flight. Travels with the cargo so the
    /// destination segment can match the delivery to its pending demand.
    pub request_id: RequestId,
    /// Origin station (in another client's segment graph).
    pub origin_station: StationRef,
    /// Destination station (in this client's segment graph).
    pub destination_station: StationRef,
    /// Destination slot inside `destination_station` that receives the cargo.
    pub dest_slot: StationSlotId,
    /// Item type being transported.
    pub cargo_item: ItemType,
    /// Quantity of items being transported.
    pub cargo_count: u16,
    /// Tick when the drone arrives at destination. The client drains and
    /// delivers the cargo when its local `Universe::current_tick()` matches
    /// this value (the same `current_tick` the destination segment's
    /// `process_outbound_arrivals` would match against).
    pub arrival_tick: Ticks,
    /// Tick when the drone departs (after pickup/delivery).
    pub departure_tick: Ticks,
}

/// Welcome message sent after successful connection.
///
/// Contains the client's assigned segment graph and initial tick.
/// Full universe state follows as a separate `UniverseSnapshot` message.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ServerWelcome {
    /// Segments assigned to this client (connected graph via belt edges).
    pub assigned_segments: Vec<SegmentId>,
    /// Worlds assigned to this client. Multi-tenant servers may give each
    /// client a subset of the universe's worlds; clients enumerate this list
    /// to render world-selection UI without having to introspect the full
    /// universe.
    pub assigned_worlds: Vec<WorldId>,
    /// Current tick when client joins.
    pub initial_tick: Ticks,
}

/// Acknowledgment that a [`SubscribeWorld`] request landed: the client now
/// observes the named world's mutations and tick payloads.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct WorldSubscribed {
    pub request_id: ClientRequestId,
    pub world_id: WorldId,
}

/// Reasons a [`SubscribeWorld`] request can be rejected.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscribeRejectionReason {
    /// The world ID does not exist in the server's universe.
    WorldNotFound,
    /// Phase 1 interim guard: the request would leave the client owning a
    /// strict subset of the universe's worlds. Partial-world subscription
    /// exposes cross-segment drone double-delivery / counter-drift bugs
    /// that Phase 1.5 fixes; until then, multi-world clients must
    /// subscribe to every world. Removed by Phase 1.5 (see
    /// `docs/claude/server-roadmap.md`).
    PartialSubscriptionUnsupported,
    /// The server has no record of the requesting `ClientHandle`. Reachable
    /// when a subscribe arrives before `ClientConnected`, after
    /// `ClientDisconnected`, or for a fabricated handle. Surfaces as an
    /// explicit rejection rather than a silent drop so the embedder /
    /// upstream client can observe the contract.
    UnknownClient,
}

/// Negative acknowledgment for a [`SubscribeWorld`] request.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct SubscribeRejected {
    pub request_id: ClientRequestId,
    pub world_id: WorldId,
    pub reason: SubscribeRejectionReason,
}

/// Acknowledgment that an [`UnsubscribeWorld`] request landed: the client
/// no longer observes the named world.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct WorldUnsubscribed {
    pub request_id: ClientRequestId,
    pub world_id: WorldId,
}

// =============================================================================
// Client -> Server Messages
// =============================================================================

/// Initial connection request from client.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ClientHello {
    /// Segment the client wants as their "home" segment.
    /// Server will assign all segments reachable via belt edges.
    pub requested_home_segment: SegmentId,
    /// Protocol version for compatibility checking.
    pub protocol_version: u32,
}

/// Tick acknowledgment from client.
///
/// Sent after client has processed ServerTick and completed local simulation.
/// Server waits for all client acks before advancing to next tick.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ClientTickAck {
    /// Tick that was processed.
    pub tick: Ticks,
}

/// Client request to start observing a world.
///
/// On success the server appends `world_id` to the client's `assigned_worlds`
/// (and recomputes `assigned_segments` from the world's segment set), then
/// emits [`WorldSubscribed`]. On failure (world doesn't exist) it emits
/// [`SubscribeRejected`]. Subsequent broadcast filtering at every fan-out
/// point includes this client when the broadcast's owning world matches.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct SubscribeWorld {
    pub request_id: ClientRequestId,
    pub world_id: WorldId,
}

/// Client request to stop observing a world.
///
/// On success the server removes `world_id` from `assigned_worlds`,
/// recomputes `assigned_segments`, and emits [`WorldUnsubscribed`]. The
/// client stops receiving broadcasts for that world starting on the next
/// tick. Unsubscribing from a world the client wasn't subscribed to is a
/// no-op (still acked).
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct UnsubscribeWorld {
    pub request_id: ClientRequestId,
    pub world_id: WorldId,
}

// =============================================================================
// Protocol Constants
// =============================================================================

/// Current wire protocol version.
///
/// Versions the client/server message format defined in this crate. It is
/// intentionally independent from `factory_core::world::SAVE_VERSION`
/// (which versions the on-disk snapshot format). Both counters are
/// effectively placeholders until there are downstream consumers that
/// need cross-build compatibility — bump when such a consumer appears
/// and begin a changelog here.
pub const PROTOCOL_VERSION: u32 = 4;

// =============================================================================
// Scheduled-mutation identity + origin
// =============================================================================

/// Wire-format client identifier. Carried on
/// [`ScheduledMutationOrigin::Client`] so every client on the broadcast
/// receiver side can see which client originated a given mutation.
///
/// Corresponds 1:1 with factory-server's `ClientHandle(u64)` (a server-
/// internal type) but is a distinct wire type so the protocol crate does
/// not depend on factory-server. Conversions live at the server boundary.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId(pub u64);

// `ScheduledMutationHandle` + `SERVER_ORIGIN_PREFIX` live in
// `factory-types` so `factory-core` can name the type from
// `FactoryIdRef::PendingInScheduled { handle, op_index }` and the
// siblings. Re-exported here so existing `factory_protocol::{…}` import
// paths keep working.
pub use factory_types::{SERVER_ORIGIN_PREFIX, ScheduledMutationHandle};

/// Origin of a scheduled mutation, carried on every broadcast so
/// non-originators can distinguish player-driven mutations from server-
/// driven ones (relevant for animation cues, UI presentation, logging).
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduledMutationOrigin {
    /// Player-originated via a networked client.
    Client(ClientId),
    /// Server-originated via
    /// `ServerSubsystem::schedule_server_mutation` /
    /// `schedule_server_power_topology` (upper-layer game rules, NPC
    /// actions, timed events, construction-drone dispatch).
    Server,
}

/// Why a scheduled mutation was cancelled. Open enum shape so future
/// reasons (drift-triggered rollback etc.) can land without widening
/// every match arm.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancellationReason {
    /// Server-side `cancel_scheduled` call (upper layer game rules).
    ServerRequested,
    /// Originating client submitted [`CancelScheduledMutation`].
    ClientRequested,
    /// The server's deterministic apply of this scheduled entry returned
    /// `Err`. Emitted for server-origin entries only — client-origin
    /// apply failures route to the originator via
    /// [`SegmentMutationRejected`](crate::mutation::SegmentMutationRejected).
    ///
    /// Under lockstep determinism the client's own local apply should
    /// fail the same way deterministically; this broadcast is therefore
    /// **not** the authoritative teardown signal (the client's own
    /// `commit_segment_batch` returning `Err` is). It's a belt-and-
    /// suspenders signal useful for:
    /// - **Desync detection**: if a client's local apply succeeded while
    ///   the server's broadcast says `ApplyFailed`, the state has
    ///   diverged before the next `world_checksums` cadence could catch
    ///   it.
    /// - **Debug breadcrumbs**: the game layer gets a named event
    ///   rather than inferring a failure from a missing
    ///   [`crate::mutation::AppliedSegmentMutation`].
    ApplyFailed,
}

/// Client → server wire message requesting cancellation of a scheduled
/// mutation the client previously submitted.
///
/// Server validates the handle (must identify a scheduled entry that
/// belongs to the submitting client; non-originator and server-origin
/// cancels are silently dropped). On success the server removes the
/// entry and broadcasts
/// [`Cancelled`] to all clients; on failure the server drops the
/// message (no ack — cancel is best-effort).
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct CancelScheduledMutation {
    pub handle: ScheduledMutationHandle,
}

/// Broadcast notification that a scheduled mutation was cancelled before
/// its `apply_at_tick`. Receivers search both their segment and power-
/// topology scheduled queues by handle and drop the matching entry.
///
/// Unified across families (segment + power-topology) because handles are
/// unique across both.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct Cancelled {
    pub handle: ScheduledMutationHandle,
    pub reason: CancellationReason,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_tick_serialization_roundtrip() {
        let tick = ServerTick {
            tick: 100,
            incoming_drone_flights: vec![],
            drone_outputs: DroneSegmentOutputs::default(),
            segment_mutations_applied: vec![],
            segment_mutations_scheduled: vec![],
            world_mutations_applied: vec![],
            world_mutations_scheduled: vec![],
            world_checksums: vec![],
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&tick).unwrap();
        let archived = rkyv::access::<ArchivedServerTick, rkyv::rancor::Error>(&bytes).unwrap();

        assert_eq!(archived.tick, 100);
        assert!(archived.incoming_drone_flights.is_empty());
    }

    #[test]
    fn mutation_cancelled_roundtrip() {
        let msg = Cancelled {
            handle: ScheduledMutationHandle(42),
            reason: CancellationReason::ClientRequested,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&msg).unwrap();
        let rt = rkyv::from_bytes::<Cancelled, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(rt.handle.0, 42);
        assert!(matches!(rt.reason, CancellationReason::ClientRequested));

        let msg2 = Cancelled {
            handle: ScheduledMutationHandle(7),
            reason: CancellationReason::ServerRequested,
        };
        let bytes2 = rkyv::to_bytes::<rkyv::rancor::Error>(&msg2).unwrap();
        let rt2 = rkyv::from_bytes::<Cancelled, rkyv::rancor::Error>(&bytes2).unwrap();
        assert!(matches!(rt2.reason, CancellationReason::ServerRequested));
    }

    #[test]
    fn cancel_scheduled_mutation_roundtrip() {
        let msg = CancelScheduledMutation {
            handle: ScheduledMutationHandle(99),
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&msg).unwrap();
        let rt = rkyv::from_bytes::<CancelScheduledMutation, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(rt.handle.0, 99);
    }

    #[test]
    fn scheduled_mutation_origin_roundtrip() {
        let server_origin = ScheduledMutationOrigin::Server;
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&server_origin).unwrap();
        let rt = rkyv::from_bytes::<ScheduledMutationOrigin, rkyv::rancor::Error>(&bytes).unwrap();
        assert!(matches!(rt, ScheduledMutationOrigin::Server));

        let client_origin = ScheduledMutationOrigin::Client(ClientId(123));
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&client_origin).unwrap();
        let rt = rkyv::from_bytes::<ScheduledMutationOrigin, rkyv::rancor::Error>(&bytes).unwrap();
        match rt {
            ScheduledMutationOrigin::Client(ClientId(n)) => assert_eq!(n, 123),
            _ => panic!("expected Client"),
        }
    }

    #[test]
    fn applied_mappings_roundtrip_preserves_scope() {
        use factory_core::world::WorldIdMappings;
        use factory_types::{FactoryId, PowerNodeId};
        use mutation::{SegmentIdMappings, UniverseIdMappings};

        let segment = AppliedMappings::Segment {
            segment_id: SegmentId::new(7, 1),
            mappings: SegmentIdMappings {
                factories: vec![(0, FactoryId(11), 3)],
                ..Default::default()
            },
        };
        let world = AppliedMappings::World {
            world_id: WorldId(2),
            mappings: WorldIdMappings {
                power_nodes: vec![(0, PowerNodeId(13), 5)],
                ..Default::default()
            },
        };
        let universe = AppliedMappings::Universe {
            mappings: UniverseIdMappings::default(),
        };

        let payload: Vec<(ScheduledMutationHandle, AppliedMappings)> = vec![
            (ScheduledMutationHandle(1), segment),
            (ScheduledMutationHandle(2), world),
            (ScheduledMutationHandle(3), universe),
        ];

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&payload).unwrap();
        let rt = rkyv::from_bytes::<
            Vec<(ScheduledMutationHandle, AppliedMappings)>,
            rkyv::rancor::Error,
        >(&bytes)
        .unwrap();
        assert_eq!(rt.len(), 3);

        match &rt[0].1 {
            AppliedMappings::Segment {
                segment_id,
                mappings,
            } => {
                assert_eq!(*segment_id, SegmentId::new(7, 1));
                assert_eq!(mappings.factories.len(), 1);
                assert_eq!(mappings.factories[0].1, FactoryId(11));
                assert_eq!(mappings.factories[0].2, 3);
            }
            other => panic!("expected Segment, got {other:?}"),
        }
        match &rt[1].1 {
            AppliedMappings::World { world_id, mappings } => {
                assert_eq!(*world_id, WorldId(2));
                assert_eq!(mappings.power_nodes.len(), 1);
                assert_eq!(mappings.power_nodes[0].1, PowerNodeId(13));
            }
            other => panic!("expected World, got {other:?}"),
        }
        assert!(matches!(rt[2].1, AppliedMappings::Universe { .. }));
    }

    #[test]
    fn client_hello_serialization_roundtrip() {
        let hello = ClientHello {
            requested_home_segment: SegmentId::new(42, 0),
            protocol_version: PROTOCOL_VERSION,
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&hello).unwrap();
        let archived = rkyv::access::<ArchivedClientHello, rkyv::rancor::Error>(&bytes).unwrap();

        // Access the inner value of the archived SegmentId
        assert_eq!(archived.requested_home_segment.index, 42);
        assert_eq!(archived.protocol_version, PROTOCOL_VERSION);
    }
}
