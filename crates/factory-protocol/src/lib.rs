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
/// # u16 generation sidecar precondition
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

use factory_addon_types::AddonTag;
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

/// The connect-time build-compatibility handshake types,
/// re-exported from `factory-addon-types` so embedders name them uniformly
/// alongside [`ClientHello`] / [`ServerWelcome`], which carry a
/// [`BuildCompat`]. The embedder compares the two ends' descriptors with
/// [`BuildCompat::check_against`] at connect and refuses on a
/// [`BuildCompatMismatch`]. See [`local_build_compat`] for the local
/// descriptor.
pub use factory_addon_types::{BuildCompat, BuildCompatMismatch};

/// Resync-flavor discriminator. Per-world snapshot payloads ship per
/// subscribed world during full resync and subscribe-driven resync
/// flows. Discriminator on `ServerOutput::ResyncComplete` /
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
/// `world_id`, `world`, and `segments` fields. **SimState-side
/// application** consumes the `pending_segment_mutations`,
/// `pending_world_mutations`, and `handle_id_mappings` fields — those
/// decompose into the client's `ClientRequestBookkeeping`. The
/// per-world drone/spatial half ships alongside this bundle as a
/// `factory_drone_protocol::SpatialWorldBundle`; the client
/// wire-receive path applies both in `handle_world_snapshot_inner`.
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
    /// Universe tick the bundle was extracted at. The client resync
    /// path uses this to discard buffered `ServerTick`s with
    /// `tick <= at_tick` (already covered by the snapshot).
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
            .finish()
    }
}

// =============================================================================
// Per-handle terminal mappings (scope-typed)
// =============================================================================

/// Per-handle terminal mapping payload, tagged with the wire family that
/// allocated the handle. The cross-batch resolver reads
/// `Segment.segment_id` directly to enforce same-segment refs
/// (`docs/claude/server-roadmap.md` §6.3); `World` and `Universe` arms
/// exist so universe-tier ops can land later without further wire breaks.
///
/// `World.mappings` is empty today (world-tier `PowerTopologyOp` carries
/// only `PendingInBatch` refs, never `PendingInScheduled`). The arm is
/// kept structurally so a future world-scoped `PendingInScheduled` lands
/// without a second wire break.
///
/// `Universe.mappings` is empty today (no universe-scoped wire ops
/// exist). Reserved for the universe-tier mutation family
/// (`docs/claude/server-roadmap.md` §6.4).
///
/// `SpatialSegment` is the terminal marker for
/// the spatial-wire family (`factory_drone::mutation::SpatialSegmentOp`).
/// Empty-payload by construction: `SpatialSegmentOp` has no `Add*`
/// variants ⇒ no pending→real id remapping ⇒ no resolver lookup. The
/// `segment_id` is retained for diagnostics and to keep the variant
/// structurally symmetric with `Segment` (which also carries it), so a
/// future spatial wire op gaining cross-batch refs lands cleanly. The
/// `HandleMappingLookup` resolver never queries this variant; it falls
/// into the same cross-scope rejection arm as `World` / `Universe`.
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
    /// Spatial-segment family terminal marker.
    /// See enum-level docstring for the empty-payload rationale.
    SpatialSegment {
        segment_id: SegmentId,
    },
}

// =============================================================================
// Server -> Client Messages
// =============================================================================

/// Per-tick synchronization message from server to client.
///
/// Contains data the client cannot compute locally:
/// - Mutations scheduled and applied this tick.
/// - Periodic universe-state checksum for desync detection.
///
/// The per-tick drone outputs (broadcast-per-flight `FlightInfo` +
/// cancel ops) ride the sibling
/// `factory_drone_protocol::SpatialTick` envelope; the embedder
/// ships it alongside this `ServerTick`, paired by `tick`.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ServerTick {
    /// Current simulation tick. Equals the paired
    /// `factory_drone_protocol::SpatialTick::tick`, which carries the
    /// drone-output replay-rejection cursor (`tick <=
    /// last_drone_apply_tick`). With reliable in-order transport
    /// (TCP/QUIC) and one `ServerTick` per tick, this is sufficient
    /// replay protection; no separate per-message sequence is needed
    /// (see `docs/claude/drone-subsystem.md` §6).
    pub tick: Ticks,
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

/// Welcome message sent after successful connection.
///
/// Carries the current server tick. `assigned_worlds`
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
    /// The server build's [`BuildCompat`] descriptor.
    /// The client cross-checks it against its own with
    /// [`BuildCompat::check_against`] and aborts the join on a mismatch —
    /// symmetric with the server's check of [`ClientHello::build_compat`],
    /// so either end can be the one to refuse. The server embedder stamps
    /// it via [`local_build_compat`].
    pub build_compat: BuildCompat,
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
    /// The client is in `AwaitingResync` and the server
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
    /// The client build's [`BuildCompat`] descriptor — the core wire
    /// version plus the compiled addon set's `(tag, wire_version)` vector.
    /// The server embedder compares it against its own
    /// (via [`BuildCompat::check_against`]) at connect and refuses on a
    /// [`BuildCompatMismatch`], so a version-skewed build can't silently
    /// desync lockstep. The client embedder stamps it via
    /// [`local_build_compat`].
    pub build_compat: BuildCompat,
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
/// - `25`: factory-drone Step 5a-i — Blocker B (B1).
///   `SegmentSpatialState` relocated off core `Segment`; `Segment`
///   rides the wire via [`WorldSnapshotBundle::segments`], so its
///   drone-free serialized shape + the (5a-i) per-world
///   `segment_spatial_touching_world` sibling were a PROTOCOL change
///   (paired SAVE 3→4). Pure storage relocation — simulation behavior
///   byte-identical (wake_traj unchanged).
/// - `26`: factory-drone Step 5a-ii — the `Spatial*` protocol/save
///   split. [`WorldSnapshotBundle`] shed its per-world drone/spatial
///   resync surface (`active_flights_touching_world`,
///   `pending_demand_expired_applies_touching_world`, the 5a-i
///   `segment_spatial_touching_world` sibling) into the sibling
///   `factory_drone_protocol::SpatialWorldBundle`; [`ServerTick`]
///   shed `drone_outputs` (and `DroneSegmentOutputs` itself moved
///   verbatim) into `factory_drone_protocol::SpatialTick`. Pure
///   regrouping — `pending_demand_expired_applies` stays
///   `Vec<DemandExpired>` (the element-type change is α / 5b);
///   simulation behavior byte-identical (wake_traj unchanged).
/// - `27`: factory-drone Phase 7a-iii (closed-core boundary) —
///   `SegmentOp::AddStation` carries the widened `StationSpec`. Phase
///   7a-iii relocates the per-station drone reservoir + the
///   `StationConfig` drone-count slice (`local_drones` /
///   `global_drones`) to `factory_drone`'s
///   `SegmentStationSpatialIndex`. `StationSpec` gains 2 new top-level
///   fields (`local_drones: DroneModeConfig`,
///   `global_drones: DroneModeConfig`) so the wire `AddStation` op
///   still carries the data; `StationConfig` shrinks to substrate-only
///   (slots, energy buffer, charge rate, slot-limit-config-id). The
///   rkyv layout of `SegmentOp::AddStation { spec: StationSpec }`
///   changes ⇒ `PROTOCOL_VERSION` bumps. `factory_core::world::SAVE_VERSION`
///   8→9; `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` 4→5
///   (the relocated columns ride the spatial snapshot).
/// - `28`: factory-drone Phase 7b (closed-core boundary, #105) —
///   substrate seam agent-vocab cleanup. `CoreEffect::StationDrone` (with
///   `StationDroneDir`, mode, energy) deleted from
///   `factory-core/src/drone/effect.rs`; replaced by the substrate-only
///   `CoreEffect::PortEnergyWithdraw { node, qty }` (energy half) plus
///   spatial-side `SchedulerEventKind::{Dispatch | Return}` on
///   `factory-drone`'s new `SegmentSpatialState.scheduler_apply_queue`
///   (reservoir + wake half). `EffectKind` renames + reduces:
///   `Dispatch → EnergyWithdraw`, `Pickup → Withdraw`, `Delivery →
///   Deposit`, `Return` dropped. The wire bump tracks the changed
///   `EnqueuedEffect` rkyv shape, which rides
///   `WorldSnapshotBundle.segments` via `Segment.port_state.effect_apply_queue`.
///   `factory_core::world::SAVE_VERSION` 9→10;
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` 5→6
///   (`SegmentSpatialState.scheduler_apply_queue` rides
///   `SpatialSnapshot.segment_spatial`).
/// - `29`: factory-drone Phase 7e Commit B (closed-core boundary, #108)
///   — `SegmentOp::SetStationDroneCount` variant removed from
///   `factory_core::world::wire_ops::SegmentOp`. The variant relocated
///   to `factory_drone_protocol::mutation::SpatialSegmentOp` (Phase
///   7e Commit A `af64cd4` added the destination; Commit B deletes
///   the source). Wire-shape change: archived enum loses a variant
///   ⇒ rkyv layout shifts. `SegmentMutationRequest.operations`,
///   `SegmentMutationScheduled.operations`,
///   `AppliedSegmentMutation.operations` all carry the narrowed
///   `Vec<SegmentOp>`. `factory_core::world::SAVE_VERSION` unchanged;
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` unchanged
///   at 7 (Commit B does NOT yet bundle `AppliedSpatialSegmentMutation`
///   into `SpatialTick` — server/client wire integration deferred to
///   a follow-up commit; the wire op exists in factory-drone-protocol
///   and is directly testable via
///   `factory_drone_protocol::mutation::apply_wire_spatial_segment_batch`
///   but is not yet plumbed through `factory-server` / `factory-client`).
/// - `30`: factory-drone Phase 7e-followup (closed-core boundary, #115)
///   — server/client wire-envelope integration for the relocated
///   `SpatialSegmentOp::SetStationDroneCount`. `AppliedMappings` gains
///   a `SpatialSegment { segment_id }` variant for the spatial-family
///   terminal-entry handle-index transition (empty-payload — no
///   pending→real id remapping since `SpatialSegmentOp` carries no
///   Add* variants). The variant rides
///   `WorldSnapshotBundle.handle_id_mappings` ⇒ rkyv enum shape change.
///   `factory_core::world::SAVE_VERSION` unchanged;
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` 7→8 (the
///   paired `SpatialTick.spatial_segment_mutations_applied` field +
///   `SpatialWorldBundle.pending_spatial_segment_mutations` resync
///   field).
/// - `31`: #118 — substrate-level energy reservation.
///   `CoreEffect::PortEnergyReserve { node, qty }` variant added to the
///   substrate seam; the enum tag-space grows from 4 to 5. `CoreEffect`
///   rides the wire via `WorldSnapshotBundle.segments` /
///   `UniverseSnapshot.segments` →
///   `Segment.port_state.effect_apply_queue: BTreeMap<Ticks, Vec<EnqueuedEffect>>`,
///   so the rkyv archive shape of every `EnqueuedEffect` changes.
///   `factory_core::world::SAVE_VERSION 11 → 12` (the same shape change
///   plus the new `StationPowerBuffers.reserved_energy` SoA column);
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` unchanged
///   (the spatial wire carries `DroneSegmentOutputs{flights,
///   demand_expirations}` and `SegmentSpatialState`, neither of which
///   embeds `CoreEffect`).
/// - `32`: #119 — station-slot reuse ABA defense.
///   `CoreEffect::{PortWithdraw, PortDeposit, PortEnergyWithdraw}`
///   each gain `station_generation: u16` (+2 bytes per variant on the
///   rkyv archive). Same wire path as #118 (`CoreEffect` rides via
///   `UniverseSnapshot.segments` → `effect_apply_queue`).
///   `factory_core::world::SAVE_VERSION 13 → 14` bumps in parallel.
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` unchanged
///   (stamps are LOCAL captures by each peer in `enqueue_flight_events`
///   / `collect_flight_events`; `FlightInfo` is not widened).
/// - `33`: #149 — fluid node-ID reuse hardening. `FluidNodeGraph` gains a
///   `node_free_list: BTreeSet<FluidNodeId>` + `node_generations:
///   Vec<FluidNodeGeneration>` sidecar for deterministic lowest-first slot
///   reuse + ABA defense. The graph rides the wire via `Segment` in
///   `WorldSnapshotBundle.segments` / `UniverseSnapshot.segments`, so its rkyv
///   archive shape changes. `factory_core::world::SAVE_VERSION 15 → 16` bumps
///   in parallel. `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION`
///   unchanged (the fluid node graph is core, not spatial). The wire ref shape
///   is unchanged — `FluidNodeIdRef::External { id, generation }` already
///   carried a `u16` generation; only its value is now meaningful.
/// - `34`: GH #150 review — queued-effect subset enum. `CoreEffect`
///   drops the never-enqueued `PortReserve` / `PortEnergyReserve`
///   variants and `EnqueuedEffect` drops its stored `kind` tag (derived
///   from the payload variant). The queue rides the wire via `Segment`
///   in `WorldSnapshotBundle.segments` / `UniverseSnapshot.segments`.
///   `factory_core::world::SAVE_VERSION 18 → 19` bumps in parallel;
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` unchanged
///   (the substrate queue is core-resident).
/// - `35`: #174 — player-mutation reconfiguration accept-gate (per-op,
///   best-effort apply). `SegmentMutationScheduled` gains
///   `reconfig_rejected: Vec<(u32, Ticks)>` — the `(op_index, retry_after_tick)`
///   pairs the accept-gate rejected (slot mid-reconfiguration); those ops are
///   skipped at apply and surface as `AppliedSegmentMutation::operation_failures`
///   while the rest of the batch applies. The field rides the wire so every
///   peer skips the same ops deterministically, changing the rkyv archive shape
///   of `SegmentMutationScheduled`. `factory_core::world::SAVE_VERSION`
///   unchanged (a transient wire message, never persisted);
///   `SPATIAL_PROTOCOL_VERSION` unchanged (the accept-gate reads the existing
///   server-only, non-serialized `reconfig_locks`). See
///   `docs/claude/reconfiguration-lockout.md`.
/// - `36`: #182 P2 (#184) — generic addon wire envelope. The 6 server-side
///   `Spatial*` wire variants (`ServerInput::ClientSpatialMutation` +
///   `ServerOutput::Send/Broadcast/RejectSpatial*`) and the 5 client-side
///   `ReceiveSpatial*` variants collapse to a small generic tagged-frame
///   family (`SendAddonTick` / `SendAddonUniverseCtx` /
///   `SendAddonWorldSnapshot` / `BroadcastAddonScheduled` /
///   `RejectAddonMutation` / `ClientAddonMutation`, each carrying an
///   `factory_addon_types::AddonTag` + an `rkyv::AlignedVec` payload). The
///   spatial payload *types* are unchanged — only the envelope framing —
///   so `SPATIAL_PROTOCOL_VERSION` and `SAVE_VERSION` are both unchanged.
///   This constant is a dead discipline marker (never runtime-compared; the
///   embedder owns the connect-time check — real version coordination is
///   deferred to P3 #185); the bump records that the envelope shape changed.
/// - `37`: #182 P3 (#185) — version-coordination handshake. The dead
///   `ClientHello.protocol_version: u32` is replaced by a
///   [`BuildCompat`] descriptor (core wire version + the compiled addon
///   set's `(tag, wire_version)` vector), and [`ServerWelcome`] gains the
///   symmetric field, changing both archives' shapes. The constant stops
///   being a dead marker: it is now the `core_version` token
///   [`local_build_compat`] stamps into the descriptor the embedder
///   compares at connect (so a version-skewed addon set refuses instead of
///   silently desyncing lockstep). `SPATIAL_PROTOCOL_VERSION` becomes
///   load-bearing as the spatial addon's wire version (via
///   `factory_drone_protocol::SPATIAL_BUILD_COMPAT_ENTRY`);
///   `SAVE_VERSION` unchanged (handshake data is connect-time only, never
///   persisted, and the sim is untouched). See
///   `docs/plans/addon-decouple-182.md` §8.
/// - `38`: #186 phase 1 — new `WithdrawEnergy` `SegmentOp` variant changes the
///   `SegmentOp` rkyv archive shape. The op debits unreserved energy from a
///   station's energy buffer (the energy analog of `SlotRemoveItems`).
///   `factory_core::world::SAVE_VERSION` unchanged (a transient wire op, never
///   persisted); `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` unchanged
///   (a core wire op, no spatial payload).
/// - `39`: #187 phase 1b — `LocalCoords` drops `z` (the within-world frame is
///   2-D); `StationSpec.coordinates: GlobalPosition` (the `AddStation`
///   core-wire op) reshapes its rkyv archive. `factory_core::world::SAVE_VERSION`
///   and `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` bump in parallel.
/// - `40`: combat-seam fix — the `SegmentOp::WithdrawEnergy` variant (the
///   #186 energy debit against a **drone-station** power buffer) is **removed**,
///   reshaping the `SegmentOp` rkyv archive. Combat turrets now drain their own
///   **active power buffer** (the consumer-priority battery primitive) via the
///   existing world-tier `PowerTopologyOp::DrainActivePowerBuffer`, made
///   best-effort/clamped so it qualifies for the new world-tier `Immediate`
///   apply-latency lane (`factory_server::world_batch_floor`). No new wire
///   field (the lane only changes the server-computed `apply_at_tick`).
///   `factory_core::world::SAVE_VERSION` unchanged (a transient wire op, never
///   persisted; no sim state field changed);
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` unchanged.
/// - `41`: GH #198 D0 — per-slot storage filters. `Storage` gains a sparse
///   `slot_filters: BTreeMap<u32, SlotFilter>` (keyed by slot index), reshaping
///   the core `Storage` rkyv archive that rides the resync `WorldSnapshotBundle`.
///   `factory_core::world::SAVE_VERSION 30 → 31` bumps in parallel;
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` unchanged.
/// - `42`: GH #191 P1a — segment-local consumer-agnostic power buffers.
///   `SegmentOp` gains `{AddPowerBuffer, RemovePowerBuffer,
///   DrainPowerBuffer}` (the drain on the segment `Immediate` lane);
///   `PowerTopologyOp` gains `{AttachPowerBuffer, DetachPowerBuffer}` (node
///   attachment is world-tier, the `AttachToPowerNode` precedent) with the
///   new external-only `SegmentPowerBufferWireRef`; `SegmentIdMappings`
///   gains the `power_buffers` vec. The segment archive riding the resync
///   `WorldSnapshotBundle` reshapes (`Segment.power_buffer_arrays`).
///   `factory_core::world::SAVE_VERSION 35 → 36` bumps in parallel;
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` unchanged (no
///   spatial payload — the drone-side cutover is P1b).
/// - `43`: GH #191 P1b — drone logistics trip energy cut over to the
///   segment power buffers; the station-bound core energy machinery is
///   deleted. `StationSpec` reshapes: `power_network_id` is deleted
///   (it only fed the deleted `StationPowerBuffers` auto-registration)
///   and its embedded `StationConfig` loses `energy_buffer_capacity` /
///   `energy_charge_rate` — which also reshapes every payload
///   embedding `StationSpec` (the `AddStation` op and the construction
///   `FactorySpecKind::Station` ghost specs). The segment archive
///   riding the resync `WorldSnapshotBundle` reshapes
///   (`Segment.power_buffers` deleted; `SegmentStationArrays` loses
///   `power_consumer_ids`). `factory_core::world::SAVE_VERSION
///   36 → 37` and `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION
///   37 → 38` bump in parallel.
/// - `44`: GH #191 P2b — the world-tier active-power-buffer entity family
///   retires (zero consumers after P2a lowered the combat battery and the
///   depot power foot onto segment buffers). `PowerTopologyOp` loses
///   `{Add, Remove, Attach, Detach, Drain}ActivePowerBuffer` and
///   `ActivePowerBufferIdRef`; `WorldIdMappings` loses
///   `active_power_buffers`; `PowerIdKind` loses `ActivePowerBuffer`. The
///   world-tier `Immediate` apply-latency lane (`world_batch_floor`) is
///   pruned with its only op — every remaining `PowerTopologyOp`
///   restructures the network and takes the scheduled floor. The world
///   archive riding the resync `WorldSnapshotBundle` reshapes
///   (`WorldSnapshot` loses `active_power_buffer_arrays` +
///   `node_active_buffers`). `factory_core::world::SAVE_VERSION 38 → 39`
///   bumps in parallel; `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION`
///   unchanged (no spatial payload).
/// - `45`: GH #212 P4 — `SlotBankSpec` (the `SegmentOp::AddSlotBank`
///   payload) folds its four flat consumer fields (`coordinates`,
///   `network_id`, `local_drones`, `global_drones`) into a single opaque
///   `seed: factory_spatial::TransportSeed` the closed core never reads,
///   reshaping the `SegmentOp` rkyv archive. Naming/structure only (no
///   behavior change) — the final step genericizing `factory-core`'s
///   slot-bank wire vocabulary. `factory_core::world::SAVE_VERSION
///   39 → 40` (the ghost `ConstructionSpec` bills embed the spec) and
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION 39 → 40` (the spec
///   rides the spatial wire inside `ConstructionSpec`) bump in parallel.
/// - `46`: GH #211 S2 — the segment-local entity-cap contract reaches the
///   wire. `SegmentMutationErrorKind` gains `EntityCapExceeded { kind:
///   EntityKind }` (the structured "segment full for this family" reject),
///   and `OperationFailureInfo` gains a `detail: Option<SegmentMutationError
///   Kind>` field (populated only for the per-op cap failure, `None` for
///   every other producer) — both reshape the `AppliedSegmentMutation` /
///   `SegmentMutationRejected` rkyv archives. Core-only shape change:
///   `factory_core::world::SAVE_VERSION` (40) and
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` (40) are unchanged
///   (no save-state or spatial payload).
/// - `47`: GH #217 P3 — compiled mode's user-initiated wire trigger. `SegmentOp`
///   gains `CompileSegment` / `DecompileSegment` (the replicated compile /
///   decompile ops — both peers flip at the same apply tick, keeping lockstep),
///   and `SegmentMutationErrorKind` gains `CompileRejected { first:
///   CompileRejectionKind, error_count }` (the compact per-op reject a failed
///   `CompileSegment` produces, carried on `OperationFailureInfo.detail`) — both
///   reshape the `SegmentMutationRequest` / `AppliedSegmentMutation` /
///   `SegmentMutationRejected` rkyv archives. Core-only shape change:
///   `factory_core::world::SAVE_VERSION` (40, compiled state is still Skip until
///   P4) and `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` (40) are
///   unchanged (no save-state or spatial payload).
/// - `48`: GH #217 P4 — compiled mode's state persists + replicates.
///   `factory_core::world::segment::Segment::compiled_state` loses its
///   `#[rkyv(with = Skip)]` (and `CompiledSegmentState` / `ExternalInput` /
///   `ExternalOutput` gain rkyv derives), so the compiled
///   `Option<CompiledSegmentState>` now rides the welcome/full-resync
///   `WorldSnapshotBundle.segments` — a `Segment` archive reshape that reaches
///   the wire because the resync bundle carries `Segment` values directly (no
///   separate re-encode; sweep-complete). No new wire *type* —
///   the `SegmentOp::{CompileSegment, DecompileSegment}` trigger landed in 47.
///   `factory_core::world::SAVE_VERSION 40 → 41` bumps in parallel;
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` (40) is unchanged (no
///   spatial payload).
/// - `49`: GH #217 post-landing architecture review — the eligibility
///   validator regains the locked power-online readiness clause (an offline
///   power-consuming factory rejects compile; frozen compile-instant demand
///   would otherwise under-count its steady-state draw for the whole compiled
///   window). `CompileRejectionKind` gains `FactoryOffline` (appended) — a
///   defensive bump for the enum-shape change riding
///   `SegmentMutationErrorKind::CompileRejected`. No save-state or spatial
///   payload: `SAVE_VERSION` (41) and `SPATIAL_PROTOCOL_VERSION` (40)
///   unchanged.
/// - `50`: GH #143 P1 — the universe config-registry reaches the wire.
///   `UniverseOp` gains `SetSlotLimitConfig { id, config }` (raise-only in
///   v1), `AddSlotLimitConfig { config }` (deterministic `len()`-based mint,
///   read-after-apply), and `SetStackSizeConfig { config }` (unrestricted) —
///   three appended variants carrying the existing rkyv-derived
///   `factory_core::logistics::{SlotLimitConfig, StackSizeConfig}` payloads
///   (already on the wire inside `UniverseContext`), reshaping the
///   `UniverseMutationScheduled` rkyv archive. Server-origin only; the shared
///   `apply_universe_op` body re-validates + (for `SetSlotLimitConfig`) wakes
///   affected segments on both peers. No save-state or spatial payload:
///   `factory_core::world::SAVE_VERSION` (41) and
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` (40) are unchanged.
/// - `51`: GH #222 P1 — compiled-mode fluid coverage. The eligibility validator
///   now admits fluid-touching segments: the blanket
///   `FluidFactoriesInCompiledSegment` reject is renamed to
///   `FluidExecutedFactoriesInCompiledSegment` (narrowed — only *executed*
///   fluid factories reject in v1), and four new `ValidationError` variants
///   guard intermediate fluid factories on frozen networks
///   (`FluidNetworkUnbalanced`, `FluidNetworkUnsatisfied`,
///   `FluidPoolCapacityInsufficient`, `FluidPortDetached`). Each mirrors into
///   `CompileRejectionKind` (reshaped: one rename + four new variants inserted
///   before `FactoryNotReady` — this renumbers the trailing discriminants, but
///   `CompileRejectionKind` is a never-persisted, `BuildCompat`-gated wire type,
///   so the reshape is safe under the PROTOCOL bump),
///   which rides `SegmentMutationErrorKind::CompileRejected` on
///   `OperationFailureInfo.detail` — the enum-shape change is the wire bump. No
///   save-state or spatial payload: the counter-freeze fix (`decompile` rebases
///   the fluid delivery counter) mutates existing field *values* only, so
///   `factory_core::world::SAVE_VERSION` (41) and
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` (40) are unchanged.
/// - `52`: GH #144 — world/segment lifecycle reaches the add-side wire, making
///   the op stream the steady-state topology channel. `UniverseOp` gains two
///   appended variants: `AddWorld { coords }` (deterministic
///   `DenseMap`-allocate mint, read-after-apply) and the payload-free
///   `AddWorldSegment { world_id }` (the apply arm constructs the empty
///   `Segment` shell; content rides the segment tier) — reshaping the
///   `UniverseMutationScheduled` rkyv archive (the wire bump). Server-origin
///   only; the shared `apply_universe_op` body applies both uniformly on every
///   peer (reads only universe-universal state — the worlds map + `next_segment`
///   cursor), seeding the paired spatial state via the new defaulted
///   `ScheduledApplyHook::on_segment_added`. No save-state or spatial payload:
///   the two touched resync seams (`apply_universe_context` becomes
///   world-set-authoritative; the `ResyncComplete { Full }` retained-universe
///   queue clears) change existing-field *behavior* only, so
///   `factory_core::world::SAVE_VERSION` (41) and
///   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` (40) are unchanged.
pub const PROTOCOL_VERSION: u32 = 52;

/// Build the **local** build's [`BuildCompat`] descriptor for the
/// connect-time handshake, binding `core_version` to
/// [`PROTOCOL_VERSION`] so the embedder cannot mis-supply the core token.
///
/// `addons` is the compiled addon set's `(tag, wire_version)` vector **in
/// registration order** — at N=1 the single
/// `factory_drone_protocol::SPATIAL_BUILD_COMPAT_ENTRY`. The matched
/// server and client both call this with the same set (Regime 1), stamp
/// the result into their [`ClientHello`] / [`ServerWelcome`], and compare
/// the two ends with [`BuildCompat::check_against`]; a future
/// `compose_addons!` macro (P4) assembles the vector from the type-level
/// set instead of the caller passing it.
pub fn local_build_compat(addons: Vec<(AddonTag, u32)>) -> BuildCompat {
    BuildCompat::new(PROTOCOL_VERSION, addons)
}

// =============================================================================
// Scheduled-mutation identity + origin
// =============================================================================

// `ClientId`, `ScheduledMutationOrigin`, `ScheduledMutationHandle`, and
// `SERVER_ORIGIN_PREFIX` all live in `factory-types` (the leaf
// primitives crate) so both `factory-protocol` and
// `factory-drone-protocol` can name them without either depending on
// the other. Re-exported here so existing `factory_protocol::{ClientId,
// ScheduledMutationOrigin, ...}` import paths keep working.
pub use factory_types::{
    ClientId, SERVER_ORIGIN_PREFIX, ScheduledMutationHandle, ScheduledMutationOrigin,
};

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
/// and universe-tier scheduled queues by handle and drop the
/// matching entry.
///
/// Unified across families (segment + power-topology + universe-tier)
/// because handles are unique across all three.
///
/// **Tick-aligned cancellation.** Clients queue the cancel by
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
    /// strictly less than the scheduled entry's `apply_at_tick` —
    /// the server validates and rejects with
    /// [`CancelError::TooLate`](../factory_server/enum.CancelError.html)
    /// when the math doesn't hold.
    pub cancel_at_tick: Ticks,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_tick_serialization_roundtrip() {
        let tick = ServerTick {
            tick: 100,
            segment_mutations_applied: vec![],
            segment_mutations_scheduled: vec![],
            world_mutations_applied: vec![],
            world_mutations_scheduled: vec![],
            world_checksums: vec![],
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&tick).unwrap();
        let archived = rkyv::access::<ArchivedServerTick, rkyv::rancor::Error>(&bytes).unwrap();

        assert_eq!(archived.tick, 100);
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
            build_compat: local_build_compat(vec![(AddonTag(0), 19)]),
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&hello).unwrap();
        let archived = rkyv::access::<ArchivedClientHello, rkyv::rancor::Error>(&bytes).unwrap();

        // Access the inner value of the archived SegmentId
        assert_eq!(archived.requested_home_segment.index, 42);
        // The descriptor survives the round-trip: core token == PROTOCOL_VERSION,
        // and the single addon entry (tag 0, wire 19) is preserved in order.
        assert_eq!(archived.build_compat.core_version, PROTOCOL_VERSION);
        assert_eq!(archived.build_compat.addons.len(), 1);
        assert_eq!(archived.build_compat.addons[0].0.0, 0);
        assert_eq!(archived.build_compat.addons[0].1, 19);
    }

    /// Demonstrates the embedder's connect-time check: the
    /// library never compares versions itself, so this stands in for the
    /// out-of-tree networking layer that routes `ClientHello` / builds
    /// `ServerWelcome` and refuses a skewed peer. `local_build_compat`
    /// stamps `core_version = PROTOCOL_VERSION`; the embedder pairs the
    /// compiled addon set's `(tag, wire_version)` entries (at N=1 the
    /// spatial entry) and calls `check_against`.
    #[test]
    fn build_compat_handshake_accepts_matched_and_refuses_skew() {
        let addon_set = vec![(AddonTag(0), 19)];

        // Matched server+client builds (Regime 1) agree by construction.
        let client = local_build_compat(addon_set.clone());
        let server = local_build_compat(addon_set.clone());
        assert_eq!(server.check_against(&client), Ok(()));

        // A client carrying a skewed spatial wire version is refused — the
        // addon-set difference is reported for diagnostics.
        let skewed_client = local_build_compat(vec![(AddonTag(0), 20)]);
        assert!(matches!(
            server.check_against(&skewed_client),
            Err(BuildCompatMismatch::AddonSet { .. })
        ));
    }
}
