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
/// Vec<u16>`) and the matching wire types
/// (`WireFluidNetworkRef::generation`) to `u32` *before* bumping the
/// threshold.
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

use factory_types::{
    ActivePowerBufferId, BeltRef, ConnectionBufferRef, CyclicGeneratorId, DroneNetworkId,
    EnergyBufferId, FactoryRef, FlightId, FluidConsumerRef, FluidNetworkRef, FluidProducerRef,
    FluidTankRef, ItemType, PassiveConsumerId, PassiveFluidSourceRef, PassiveGeneratorId,
    PowerConsumerRef, PowerNetworkId, RouterRef, SegmentId, StationRef, StorageRef, Ticks, WorldId,
};
use mutation::{AppliedMutation, MutationScheduled};
use power_topology::{AppliedPowerTopology, PowerTopologyScheduled};
use rkyv::{Archive, Deserialize, Serialize};

// =============================================================================
// Server -> Client Messages
// =============================================================================

/// Per-tick synchronization message from server to client.
///
/// Contains data the client cannot compute locally:
/// - Cross-segment drone flights entering the client's segment graph
/// - Mutations scheduled and applied this tick
/// - Periodic universe-state checksum for desync detection
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ServerTick {
    /// Current simulation tick.
    pub tick: Ticks,
    /// Cross-segment drone flights that will interact with client's segments.
    /// Only includes flights originating from other clients' segments.
    pub incoming_drone_flights: Vec<DroneFlightSchedule>,
    /// Mutations that completed (were applied) at this tick.
    /// Contains ID mappings so clients can resolve pending IDs to actual entity IDs.
    pub mutations_applied: Vec<AppliedMutation>,
    /// Mutations newly accepted by the server this tick, scheduled for a future `apply_at_tick`.
    /// Broadcast to all clients so they can queue them for deterministic application.
    pub mutations_scheduled: Vec<MutationScheduled>,
    /// Power-topology requests that completed (were applied) at this tick.
    /// Parallel to [`Self::mutations_applied`] for the power-topology wire family.
    pub power_topology_applied: Vec<AppliedPowerTopology>,
    /// Power-topology requests newly accepted by the server this tick.
    /// Parallel to [`Self::mutations_scheduled`] for the power-topology wire family.
    pub power_topology_scheduled: Vec<PowerTopologyScheduled>,
    /// Per-World authoritative checksums, emitted every
    /// `CHECKSUM_INTERVAL_TICKS` ticks (empty on off-cadence ticks).
    /// Each entry is `(WorldId, hash)` for the client's subscribed worlds.
    /// The client compares each against its local per-world hash and emits
    /// a `ClientRequestResync` on mismatch.
    ///
    /// Today the server emits a single `(sole_world_id, Universe::state_hash())`
    /// entry because the execution loop only ticks the single world; per-world
    /// hashing lands with gh #93.
    pub world_checksums: Vec<(WorldId, u64)>,
}

/// Schedule for a drone flight crossing segment boundaries.
///
/// Sent when a drone from another client's segment will deliver to or pick up
/// from this client's segment. The client simulates the flight locally.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct DroneFlightSchedule {
    /// Unique flight identifier for tracking.
    pub flight_id: FlightId,
    /// Origin station (in another client's segment graph).
    pub origin_station: StationRef,
    /// Destination station (in this client's segment graph).
    pub destination_station: StationRef,
    /// Item type being transported.
    pub cargo_item: ItemType,
    /// Quantity of items being transported.
    pub cargo_count: u16,
    /// Tick when the drone arrives at destination.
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
    /// Current tick when client joins.
    pub initial_tick: Ticks,
    /// Server-assigned [`ScheduledMutationHandle`] prefix. The client
    /// composes client-pre-assigned handles as `(prefix << 32) | seq` and
    /// stamps them onto `MutationRequest.handle` / `PowerTopologyRequest.handle`
    /// to support cross-batch entity refs without waiting for
    /// `MutationScheduled` ack. Never zero (zero is reserved for
    /// [`SERVER_ORIGIN_PREFIX`]).
    pub handle_prefix: u32,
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

// =============================================================================
// Wire Refs (wire-ABA validation, #76 umbrella #72)
// =============================================================================

/// Wire-format fluid network reference carrying the client's claimed
/// per-slot generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_fluid_network_ref`, which
/// checks `generation` against the segment's `fluid_network_generations`
/// sidecar and returns an unforgeable `ValidatedFluidNetworkRef` on
/// success or a `StaleRefError` on mismatch.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireFluidNetworkRef {
    pub r: FluidNetworkRef,
    pub generation: u16,
}

/// Wire-format fluid consumer buffer reference carrying the client's
/// claimed per-slot generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_fluid_consumer_ref`, which
/// checks `generation` against the per-slot sidecar inside
/// `FluidConsumerBufferArrays` and returns an unforgeable
/// `ValidatedFluidConsumerRef` on success or a `StaleRefError` on
/// mismatch. See umbrella #72 and issue #90.
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireFluidConsumerRef {
    pub r: FluidConsumerRef,
    pub generation: u16,
}

/// Wire-format fluid producer buffer reference carrying the client's
/// claimed per-slot generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_fluid_producer_ref`. See
/// [`WireFluidConsumerRef`] for the full rationale; this is the
/// symmetric producer-side type. See umbrella #72 and issue #90.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireFluidProducerRef {
    pub r: FluidProducerRef,
    pub generation: u16,
}

/// Wire-format storage reference carrying the client's claimed per-slot
/// generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_storage_ref`, which checks
/// `generation` against the per-slot sidecar inside `StorageArrays` and
/// returns an unforgeable `ValidatedStorageRef` on success or a
/// `StaleRefError` on mismatch. See umbrella #72 and issue #77.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireStorageRef {
    pub r: StorageRef,
    pub generation: u16,
}

/// Wire-format connection-buffer reference carrying the client's claimed
/// per-slot generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_connection_buffer_ref`, which
/// checks `generation` against the per-slot sidecar inside
/// `ConnectionBufferArrays` and returns an unforgeable
/// `ValidatedConnectionBufferRef` on success or a `StaleRefError` on
/// mismatch. See umbrella #72 and issue #78.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireConnectionBufferRef {
    pub r: ConnectionBufferRef,
    pub generation: u16,
}

/// Wire-format router reference carrying the client's claimed per-slot
/// generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_router_ref`, which checks
/// `generation` against the per-slot sidecar inside `RouterArrays` and
/// returns an unforgeable `ValidatedRouterRef` on success or a
/// `StaleRefError` on mismatch. See umbrella #72 and issue #79.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireRouterRef {
    pub r: RouterRef,
    pub generation: u16,
}

/// Wire-format belt reference carrying the client's claimed per-slot
/// generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_belt_ref`, which checks
/// `generation` against the per-slot sidecar inside `BeltSleepArrays`
/// and returns an unforgeable `ValidatedBeltRef` on success or a
/// `StaleRefError` on mismatch. See umbrella #72 and issue #80.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireBeltRef {
    pub r: BeltRef,
    pub generation: u16,
}

/// Wire-format factory reference carrying the client's claimed per-slot
/// generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_factory_ref`, which checks
/// `generation` against the per-slot sidecar inside `FactoryArrays` and
/// returns an unforgeable `ValidatedFactoryRef` on success or a
/// `StaleRefError` on mismatch. See umbrella #72 and issue #81.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireFactoryRef {
    pub r: FactoryRef,
    pub generation: u16,
}

/// Wire-format fluid tank reference carrying the client's claimed
/// per-slot generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_fluid_tank_ref`, which
/// checks `generation` against the per-slot sidecar inside
/// `FluidTankArrays` and returns an unforgeable `ValidatedFluidTankRef`
/// on success or a `StaleRefError` on mismatch. See umbrella #72 and
/// issue #82.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireFluidTankRef {
    pub r: FluidTankRef,
    pub generation: u16,
}

/// Wire-format passive fluid source reference carrying the client's
/// claimed per-slot generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_passive_fluid_source_ref`,
/// which checks `generation` against the per-slot sidecar inside
/// `PassiveFluidSourceArrays` and returns an unforgeable
/// `ValidatedPassiveFluidSourceRef` on success or a `StaleRefError` on
/// mismatch. See umbrella #72 and issue #82.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WirePassiveFluidSourceRef {
    pub r: PassiveFluidSourceRef,
    pub generation: u16,
}

/// Wire-format power consumer reference carrying the client's claimed
/// per-slot generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_power_consumer_ref`, which
/// checks `generation` against the per-slot sidecar inside
/// `StationPowerBuffers` and returns an unforgeable
/// `ValidatedPowerConsumerRef` on success or a `StaleRefError` on
/// mismatch. See umbrella #72 and issue #82.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. Clients today don't address
/// power-buffer slots directly; this type exists for protocol shape
/// consistency and to be ready when a direct slot mutation lands.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WirePowerConsumerRef {
    pub r: PowerConsumerRef,
    pub generation: u16,
}

/// Wire-format station reference carrying the client's claimed per-slot
/// generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_station_ref`, which checks
/// `generation` against the per-slot sidecar inside
/// `SegmentStationArrays` and returns an unforgeable
/// `ValidatedStationRef` on success or a `StaleRefError` on mismatch.
/// See umbrella #72 and issue #83 Part B.
///
/// The sidecar is `u16` wide; ABA correctness requires that no client's
/// view can be stale enough for the field to wrap past the server's
/// value. This is enforced by [`LIVENESS_TIMEOUT_TICKS`].
///
/// No wire handler consumes this type yet. It is defined so that the
/// shape is nailed down for later protocol work.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireStationRef {
    pub r: StationRef,
    pub generation: u16,
}

// =============================================================================
// Universe-level power wire refs (#83)
// =============================================================================
//
// Universe-level power ids are bare ids (no `{ segment, local }` wrapper
// needed — they live directly on `Universe`). The wire refs carry the id
// plus the client's claimed per-slot generation. Server resolves via
// `Universe::validate_*_ref`, which checks against the u16 sidecar inside
// the corresponding SoA container in `universe/power_api.rs`.
//
// No wire handler consumes these yet. TODO(#86).

/// Wire-format energy buffer reference. See umbrella #72 and issue #83.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireEnergyBufferRef {
    pub id: EnergyBufferId,
    pub generation: u16,
}

/// Wire-format passive consumer reference. See umbrella #72 and issue #83.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WirePassiveConsumerRef {
    pub id: PassiveConsumerId,
    pub generation: u16,
}

/// Wire-format active power buffer reference. See umbrella #72 and issue #83.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireActivePowerBufferRef {
    pub id: ActivePowerBufferId,
    pub generation: u16,
}

/// Wire-format passive generator reference. See umbrella #72 and issue #83.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WirePassiveGeneratorRef {
    pub id: PassiveGeneratorId,
    pub generation: u16,
}

/// Wire-format cyclic generator reference. See umbrella #72 and issue #83.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireCyclicGeneratorRef {
    pub id: CyclicGeneratorId,
    pub generation: u16,
}

/// Wire-format power network reference carrying the client's claimed
/// per-slot generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_power_network_ref`, which
/// checks `generation` against `Universe.power_network_generations` and
/// returns an unforgeable `ValidatedPowerNetworkRef` on success or a
/// `StaleRefError` on mismatch. Generation bumps happen when a freed
/// `PowerNetworkId` slot is reused by `PowerNetAlloc` — either through
/// a singleton-network split, a bridge-removal split, or a
/// merge-released slot returned to the free list. See umbrella #72
/// and issue #83 Part B.
///
/// No wire handler consumes this type yet.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WirePowerNetworkRef {
    pub id: PowerNetworkId,
    pub generation: u16,
}

/// Wire-format drone network reference carrying the client's claimed
/// per-slot generation for wire-ABA validation.
///
/// Server resolves this via `Universe::validate_drone_network_ref`. No
/// remove path exists for drone networks today, so the sidecar
/// populates only on fresh allocation (generation stays `0` until a
/// future `remove_drone_network` API lands). See umbrella #72 and
/// issue #83 Part B.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireDroneNetworkRef {
    pub id: DroneNetworkId,
    pub generation: u16,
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
pub const PROTOCOL_VERSION: u32 = 1;

// =============================================================================
// Scheduled-mutation identity + origin (Phase 8)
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

// `ScheduledMutationHandle` + `SERVER_ORIGIN_PREFIX` moved to
// `factory-types` in Phase 9b B3 so `factory-core` can name the type
// from `FactoryIdRef::PendingInScheduled { handle, op_index }` and the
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
    /// apply failures route to the originator via [`MutationRejected`].
    ///
    /// Under lockstep determinism the client's own local apply should
    /// fail the same way deterministically; this broadcast is therefore
    /// **not** the authoritative teardown signal (the client's own
    /// `universe.mutate_segment` returning `Err` is). It's a belt-and-
    /// suspenders signal useful for:
    /// - **Desync detection**: if a client's local apply succeeded while
    ///   the server's broadcast says `ApplyFailed`, the state has
    ///   diverged before the next `world_checksums` cadence could catch
    ///   it.
    /// - **Debug breadcrumbs**: the game layer gets a named event
    ///   rather than inferring a failure from a missing
    ///   [`crate::mutation::AppliedMutation`].
    ApplyFailed,
}

/// Client → server wire message requesting cancellation of a scheduled
/// mutation the client previously submitted.
///
/// Server validates the handle (must identify a scheduled entry, and —
/// per-client scoping lands in Phase 9 — must belong to the submitting
/// client). On success the server removes the entry and broadcasts
/// [`MutationCancelled`] to all clients; on failure the server drops the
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
pub struct MutationCancelled {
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
            mutations_applied: vec![],
            mutations_scheduled: vec![],
            power_topology_applied: vec![],
            power_topology_scheduled: vec![],
            world_checksums: vec![],
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&tick).unwrap();
        let archived = rkyv::access::<ArchivedServerTick, rkyv::rancor::Error>(&bytes).unwrap();

        assert_eq!(archived.tick, 100);
        assert!(archived.incoming_drone_flights.is_empty());
    }

    #[test]
    fn mutation_cancelled_roundtrip() {
        let msg = MutationCancelled {
            handle: ScheduledMutationHandle(42),
            reason: CancellationReason::ClientRequested,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&msg).unwrap();
        let rt = rkyv::from_bytes::<MutationCancelled, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(rt.handle.0, 42);
        assert!(matches!(rt.reason, CancellationReason::ClientRequested));

        let msg2 = MutationCancelled {
            handle: ScheduledMutationHandle(7),
            reason: CancellationReason::ServerRequested,
        };
        let bytes2 = rkyv::to_bytes::<rkyv::rancor::Error>(&msg2).unwrap();
        let rt2 = rkyv::from_bytes::<MutationCancelled, rkyv::rancor::Error>(&bytes2).unwrap();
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
