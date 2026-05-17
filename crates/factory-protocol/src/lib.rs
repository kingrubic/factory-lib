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

use factory_core::drone::messages::{DemandExpired, FlightInfo};
use factory_core::world::WorldIdMappings;
use factory_types::{ClientRequestId, SegmentId, Ticks, WorldId};
use mutation::{AppliedSegmentMutation, SegmentIdMappings, SegmentMutationScheduled};
use power_topology::{AppliedWorldMutation, WorldMutationScheduled};
use rkyv::{Archive, Deserialize, Serialize};

/// Universe-tier boot/replace payload. Re-exported from
/// [`factory_core`] because the inherent extractor and applier methods
/// live on [`factory_core::world::Universe`] — the type must reside in
/// `factory-core` to break the would-be cycle with `factory-protocol`.
/// Wire-format consumers should continue importing it from
/// `factory_protocol` for uniform naming.
pub use factory_core::world::UniverseContext;

/// Phase 2I — per-world snapshot payload. Shipped per subscribed world
/// during full resync (Phase 2J) and subscribe-driven resync flows.
/// Discriminator on `ServerOutput::ResyncComplete` /
/// `ClientInput::ReceiveResyncComplete` (both live in
/// `factory-server` and `factory-client` respectively, downstream of
/// this crate) for the two resync flavors:
///
/// - **Full**: server emitted `SendUniverseContext` followed by a
///   bundle per assigned world. The client jumps `universe.current_tick`
///   to `at_tick` (already done by `apply_universe_context`) and
///   discards every buffered input with effective tick ≤ `at_tick`
///   (already covered by the bundles).
/// - **SubscribeDriven**: server emitted a bundle for the
///   newly-subscribed world only (no `SendUniverseContext`). The
///   client does **not** jump `current_tick` — already-subscribed
///   worlds' segments would be stranded behind the cursor. Instead,
///   buffered `ServerTick`s drain naturally and advance the universe
///   up to `at_tick`; the new world's bundle defers application until
///   `current_tick` reaches `bundle.at_tick`.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResyncKind {
    Full,
    SubscribeDriven,
}

/// Carries the per-world simulation state (power half + segments) plus
/// the wire-format pending-mutation reshipments and pre-snapshot
/// handle mappings so the client can rehydrate its bookkeeping
/// alongside the universe-side state.
///
/// **Universe-side application** uses
/// [`factory_core::world::Universe::apply_world_snapshot`] with the
/// `world_id`, `world`, `segments`, and `active_flights_touching_world`
/// fields. **SimState-side application** consumes the
/// `pending_segment_mutations`, `pending_world_mutations`, and
/// `handle_id_mappings` fields — those decompose into the client's
/// `ClientRequestBookkeeping`. The Phase-2J wire-receive path performs
/// both steps in `handle_world_snapshot_inner`.
///
/// **REPLACE semantics on apply**: every previously-installed segment
/// for the bundle's `world_id` is dropped, the power half is
/// overwritten, and bundle segments install fresh. Coords come from
/// the bundle's `world.coords`, overwriting any placeholder coords
/// from the universe-context apply.
#[derive(Archive, Deserialize, Serialize, Clone)]
pub struct WorldSnapshotBundle {
    pub world_id: WorldId,
    pub world: factory_core::world::WorldSnapshot,
    pub segments: Vec<(SegmentId, factory_core::world::segment::Segment)>,
    /// Universe tick the bundle was extracted at. Phase-2J uses this
    /// to discard buffered `ServerTick`s with `tick <= at_tick`
    /// (already covered by the snapshot).
    pub at_tick: Ticks,
    /// Mutations scheduled for this world but not yet applied. Client
    /// rehydrates its segment-scheduled queue from this list.
    pub pending_segment_mutations: Vec<SegmentMutationScheduled>,
    /// Power-topology requests scheduled for this world but not yet
    /// applied. Client rehydrates its power-topology scheduled queue.
    pub pending_world_mutations: Vec<WorldMutationScheduled>,
    /// Terminal `AppliedMappings` for pre-snapshot handles referenced
    /// by cross-batch refs in [`Self::pending_segment_mutations`].
    /// Client restores these into its local `handle_mappings` mirror
    /// so the resolver can resolve those refs at apply time.
    pub handle_id_mappings: Vec<(ScheduledMutationHandle, AppliedMappings)>,
    /// Render-only projection of in-flight drones touching this
    /// world (`src.world == world_id` or `dst.world == world_id`).
    /// Subscribe-driven resync populates `Universe::active_flights`
    /// from this; full-resync paths use the universe-wide
    /// `UniverseContext.active_flights_projection` instead.
    pub active_flights_touching_world: Vec<factory_core::world::ActiveFlight>,
    /// Pending `DemandExpired` applies whose effect touches this
    /// world (demander_segment.world == world_id, OR src.world /
    /// dst.world == world_id for entries that reference an active
    /// flight). Subscribe-driven resync needs these so the newly-
    /// subscribed world's segments apply cancellations on the same
    /// tick the server does — without them, segment state would
    /// diverge for flights cancelled before the subscribe but
    /// applying after. Full-resync paths carry the universe-wide
    /// map on `UniverseContext.pending_demand_expired_applies`; the
    /// per-world subset here is the parallel for subscribe-driven.
    pub pending_demand_expired_applies_touching_world:
        Vec<factory_core::drone::messages::DemandExpired>,
    /// Per-segment scheduler-facing spatial state (`drone_queues` +
    /// `pending_requests`) for every segment routed to this world.
    /// Pre-B1 this rode embedded in each `Segment` of
    /// [`Self::segments`]; factory-spatial Step 5a-i (Blocker B)
    /// relocated `SegmentSpatialState` off core `Segment` into
    /// `Universe.segment_spatial`, so the per-world resync now carries
    /// it on this sibling — built in the **same**
    /// ascending-`SegmentId` filter/order as [`Self::segments`] (see
    /// `Universe::segment_spatial_touching_world`). Consumed by
    /// `Universe::apply_world_snapshot`; value- and order-identical to
    /// the pre-B1 embedded bytes (PROTOCOL 24→25).
    pub segment_spatial_touching_world: Vec<(SegmentId, factory_core::drone::SegmentSpatialState)>,
}

impl std::fmt::Debug for WorldSnapshotBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Segment doesn't implement Debug; project the bundle's
        // metadata so the wire payload still produces useful Debug
        // output without dragging Debug onto Segment.
        f.debug_struct("WorldSnapshotBundle")
            .field("world_id", &self.world_id)
            .field("at_tick", &self.at_tick)
            .field("segments", &self.segments.len())
            .field(
                "pending_segment_mutations",
                &self.pending_segment_mutations.len(),
            )
            .field(
                "pending_world_mutations",
                &self.pending_world_mutations.len(),
            )
            .field("handle_id_mappings", &self.handle_id_mappings.len())
            .field(
                "active_flights_touching_world",
                &self.active_flights_touching_world.len(),
            )
            .finish()
    }
}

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
    Universe,
}

// =============================================================================
// Server -> Client Messages
// =============================================================================

/// Per-tick synchronization message from server to client.
///
/// Contains data the client cannot compute locally:
/// - Per-tick drone outputs (broadcast-per-flight `FlightInfo` +
///   broadcast-per-flight `DemandExpired`) — the server-authoritative
///   drone subsystem's wire payload (`docs/claude/drone-subsystem.md`
///   §"Phase 1.6 (Path B)").
/// - Mutations scheduled and applied this tick.
/// - Periodic universe-state checksum for desync detection.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ServerTick {
    /// Current simulation tick. Doubles as the replay-rejection cursor
    /// for [`Self::drone_outputs`] — the client drops the bundle if
    /// `tick <= last_drone_apply_tick`. With reliable in-order transport
    /// (TCP/QUIC) and one `ServerTick` per tick, this is sufficient
    /// replay protection; no separate per-message sequence is needed
    /// (see `docs/claude/drone-subsystem.md` §6).
    pub tick: Ticks,
    /// Per-tick drone outputs filtered to the client's
    /// `assigned_worlds`. Carries two kinds: `flights: Vec<FlightInfo>`
    /// (broadcast per flight, derived per-segment locally) and
    /// `demand_expirations: Vec<DemandExpired>` (cancellation /
    /// conversion / age-out signals, broadcast per flight via both
    /// endpoint worlds). Replay rejection runs at the bundle level via
    /// [`Self::tick`]. See `docs/claude/drone-subsystem.md` §"Phase
    /// 1.6 (Path B)".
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

/// Per-tick drone outputs, filtered server-side per client by
/// `assigned_worlds`. Two broadcast-per-flight kinds, both routed via
/// the same per-flight broadcast filter (`assigned_worlds` covers
/// `flight.src.world` or `flight.dst.world`).
///
/// Server-local segments source per-segment effects from `flights` via
/// `Universe::enqueue_flight_events`; clients consume through the same
/// entry-point in `apply_drone_outputs`. Cancellations apply through
/// `Universe::queue_demand_expired_apply` at `expired.apply_at_tick`,
/// stamped by the server at emit time with `T_decide + drone_apply_delay`.
///
/// Replay rejection runs at the bundle level via [`ServerTick::tick`].
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default, PartialEq)]
pub struct DroneSegmentOutputs {
    /// One entry per scheduled flight; delivered to every client
    /// whose `assigned_worlds` covers either `flight.src.world` or
    /// `flight.dst.world`. Server-local segments source per-segment
    /// effects from this list via `Universe::enqueue_flight_events`.
    pub flights: Vec<FlightInfo>,
    /// Cancellation / conversion / age-out signals. Sourced from the
    /// scheduler's `expire_old_demands` (AgedOut) and from
    /// mutation-driven cleanup (`DroneNetwork::cleanup_for_removed_station`
    /// — OwnerKilledOutbound / OwnerKilledReturning / Converted).
    /// Broadcast per-flight: each entry reaches clients whose
    /// `assigned_worlds` covers either endpoint world (resolved from
    /// the server's `active_flights` registry), with AgedOut entries
    /// falling back to `demander_segment.world`. Clients dedupe by
    /// `(network_id, flight_id, disposition)`.
    pub demand_expirations: Vec<DemandExpired>,
}

/// Welcome message sent after successful connection.
///
/// Carries the current server tick. Per Phase 2B, `assigned_worlds`
/// ships empty in perpetuity — the client drives subscription explicitly
/// via `SubscribeWorld`, and the resync stream (`SendUniverseContext` +
/// per-world `SendWorldSnapshot` + `ResyncComplete`) delivers state on
/// demand.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ServerWelcome {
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
    /// The server has no record of the requesting `ClientHandle`. Reachable
    /// when a subscribe arrives before `ClientConnected`, after
    /// `ClientDisconnected`, or for a fabricated handle. Surfaces as an
    /// explicit rejection rather than a silent drop so the embedder /
    /// upstream client can observe the contract.
    UnknownClient,
    /// Phase 2G — the client is in `AwaitingResync` and the server
    /// rejects any ingress until a `ResyncComplete` resets the sync
    /// state. Clients should retry after the resync clears.
    AwaitingResync,
}

/// Negative acknowledgment for a [`SubscribeWorld`] request.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct SubscribeRejected {
    pub request_id: ClientRequestId,
    pub world_id: WorldId,
    pub reason: SubscribeRejectionReason,
}

/// Why a [`WorldUnsubscribed`] message was emitted. Disambiguates
/// user-initiated unsubscribe (the client sent
/// [`UnsubscribeWorld`]) from server-driven world destruction (the
/// server applied a `UniverseOp::RemoveWorld`). Embedders can hook on
/// the reason to surface the right UI affordance.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsubscribeReason {
    /// The client's [`UnsubscribeWorld`] request was acknowledged.
    /// `request_id` matches the client's submission.
    UserRequested,
    /// The world was destroyed server-side via
    /// `UniverseOp::RemoveWorld`. The client did not initiate this;
    /// `request_id` is a server-allocated sentinel
    /// ([`ClientRequestId::NONE`]).
    WorldRemoved,
}

/// Acknowledgment that an [`UnsubscribeWorld`] request landed (or
/// the server destroyed the world): the client no longer observes
/// the named world. The `reason` discriminator tells embedders which
/// case applies.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct WorldUnsubscribed {
    pub request_id: ClientRequestId,
    pub world_id: WorldId,
    pub reason: UnsubscribeReason,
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
/// On success the server appends `world_id` to the client's
/// `assigned_worlds`, then emits [`WorldSubscribed`]. On failure (world
/// doesn't exist) it emits [`SubscribeRejected`]. Subsequent broadcast
/// filtering at every fan-out point includes this client when the
/// broadcast's owning world matches.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct SubscribeWorld {
    pub request_id: ClientRequestId,
    pub world_id: WorldId,
}

/// Client request to stop observing a world.
///
/// On success the server removes `world_id` from `assigned_worlds` and
/// emits [`WorldUnsubscribed`]. The client stops receiving broadcasts
/// for that world starting on the next tick. Unsubscribing from a world
/// the client wasn't subscribed to is a no-op (still acked).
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
///
/// - `25`: factory-spatial Step 5a-i — Blocker B (B1).
///   `SegmentSpatialState` relocated off core `Segment`; `Segment`
///   rides the wire via [`WorldSnapshotBundle::segments`], so its
///   drone-free serialized shape + the new
///   [`WorldSnapshotBundle::segment_spatial_touching_world`] sibling
///   are a PROTOCOL change (paired SAVE 3→4). Pure storage
///   relocation — simulation behavior byte-identical (wake_traj
///   unchanged).
pub const PROTOCOL_VERSION: u32 = 25;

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
/// its `apply_at_tick`. Receivers search their segment, power-topology,
/// and universe-tier (Phase 2C) scheduled queues by handle and drop the
/// matching entry.
///
/// Unified across families (segment + power-topology + universe-tier)
/// because handles are unique across all three.
///
/// **Phase 2F: tick-aligned cancellation.** Clients queue the cancel by
/// [`Self::cancel_at_tick`] and apply it at that tick on their local
/// clock, *not* on receipt. Synchronizes cancellation visuals across
/// clients with different RTTs: every participant tears down the entry
/// at exactly the same tick.
///
/// **Server invariant**: `cancel_at_tick < scheduled.apply_at_tick`.
/// The server-side [`Self::handle`] entry is drained immediately on
/// the cancel call (existing behavior); the broadcast simply tells
/// every client when their local entry should disappear too.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct Cancelled {
    pub handle: ScheduledMutationHandle,
    pub reason: CancellationReason,
    /// Tick at which clients apply this cancellation. Always
    /// strictly less than the scheduled entry's `apply_at_tick` (codex
    /// F11 / Decision 5 — the server validates and rejects with
    /// [`CancelError::TooLate`](../factory_server/enum.CancelError.html)
    /// when the math doesn't hold).
    pub cancel_at_tick: Ticks,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_tick_serialization_roundtrip() {
        let tick = ServerTick {
            tick: 100,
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
        assert!(archived.drone_outputs.flights.is_empty());
    }

    /// Wire round-trip for the `DroneSegmentOutputs` bundle.
    /// Validates that the FlightInfo payload survives rkyv
    /// serialize/deserialize byte-for-byte. Catches schema regressions
    /// on the post-Phase-1.6E wire shape.
    #[test]
    fn drone_segment_outputs_rkyv_roundtrip() {
        use factory_core::drone::messages::{FlightDirection, FlightInfo};
        use factory_spatial_types::GlobalPosition;
        use factory_types::{
            DroneNetworkId, FlightId, RequestId, StationId, StationRef, StationSlotId,
            TransportMode,
        };

        let src = StationRef::new(SegmentId::new(7, 3), StationId(11));
        let dst = StationRef::new(SegmentId::new(8, 3), StationId(12));
        let flight = FlightInfo {
            flight_id: FlightId(99),
            request_id: RequestId::new(2, 5, 99),
            network_id: DroneNetworkId(0),
            src,
            dst,
            direction: FlightDirection::Push,
            transport_mode: TransportMode::Local,
            item_type: 42,
            quantity: 13,
            src_slot: StationSlotId(0),
            dst_slot: StationSlotId(1),
            src_pos: GlobalPosition::at_origin(0, 0),
            dst_pos: GlobalPosition::at_origin(50, 0),
            energy_cost: 100,
            dispatch_tick: 5,
            dst_arrival_tick: 10,
            return_tick: 20,
        };
        let outputs = DroneSegmentOutputs {
            flights: vec![flight],
            demand_expirations: vec![],
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&outputs).unwrap();
        let rt = rkyv::from_bytes::<DroneSegmentOutputs, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(rt.flights.len(), 1);
        assert_eq!(rt.demand_expirations.len(), 0);
        assert_eq!(rt.flights[0], flight);
    }

    #[test]
    fn mutation_cancelled_roundtrip() {
        let msg = Cancelled {
            handle: ScheduledMutationHandle(42),
            reason: CancellationReason::ClientRequested,
            cancel_at_tick: 5,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&msg).unwrap();
        let rt = rkyv::from_bytes::<Cancelled, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(rt.handle.0, 42);
        assert_eq!(rt.cancel_at_tick, 5);
        assert!(matches!(rt.reason, CancellationReason::ClientRequested));

        let msg2 = Cancelled {
            handle: ScheduledMutationHandle(7),
            reason: CancellationReason::ServerRequested,
            cancel_at_tick: 11,
        };
        let bytes2 = rkyv::to_bytes::<rkyv::rancor::Error>(&msg2).unwrap();
        let rt2 = rkyv::from_bytes::<Cancelled, rkyv::rancor::Error>(&bytes2).unwrap();
        assert!(matches!(rt2.reason, CancellationReason::ServerRequested));
        assert_eq!(rt2.cancel_at_tick, 11);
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
        use mutation::SegmentIdMappings;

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
        let universe = AppliedMappings::Universe;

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
        assert!(matches!(rt[2].1, AppliedMappings::Universe));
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
