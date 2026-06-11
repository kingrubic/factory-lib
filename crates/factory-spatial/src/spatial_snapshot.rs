//! Spatial-tier serialization siblings (factory-spatial Step 5a-ii).
//!
//! Step 5a-i relocated `SegmentSpatialState` off core `Segment` and
//! parked the drone/spatial serialized surface as sibling fields on the
//! monolithic [`UniverseSnapshot`] /
//! [`UniverseContext`](factory_core::world::UniverseContext) /
//! `WorldSnapshotBundle` carriers. Step 5a-ii **regroups** that surface
//! into dedicated `Spatial*` siblings so the core save/wire carriers are
//! drone-free and a sibling `factory-spatial-protocol` crate can expose
//! the spatial half independently (the wire/save split that unblocks the
//! `factory-spatial` crate move in 5c and α in 5b).
//!
//! **Pure regrouping.** Every field keeps its exact type and the
//! producers/consumers ([`SpatialSim::spatial_snapshot`],
//! [`SpatialSim::apply_spatial_snapshot`],
//! [`SpatialSim::spatial_universe_context`],
//! [`SpatialSim::apply_spatial_universe_context`],
//! [`SpatialSim::apply_spatial_world_bundle`]) do the **identical**
//! reads/writes in the **identical order** as the pre-5a-ii monolithic
//! producers/consumers — only grouped into a second rkyv struct + a
//! second wire envelope. As of factory-spatial Step 5b (P-α)
//! `pending_demand_expired_applies` carries the **self-contained**
//! [`CancelOp`] (was `Vec<DemandExpired>`): the cancel/expiry lane is
//! self-contained — `SpatialSim::cancel` reads only the op, never the
//! render-only `active_flights` — and the op rides these carriers so
//! the sweep is lockstep-safe at every `drone_apply_delay` (the
//! round-4 resolution). 5b's wake-behavior is byte-identical at the
//! parity gate (delay=1); the rkyv element type changes (SPATIAL
//! PROTOCOL 1→2 + SAVE 5→6) so `state_hash` / `state_traj` re-records.
//!
//! [`SpatialSim::spatial_snapshot`]: crate::sim::SpatialSim::spatial_snapshot
//! [`SpatialSim::apply_spatial_snapshot`]: crate::sim::SpatialSim::apply_spatial_snapshot
//! [`SpatialSim::spatial_universe_context`]: crate::sim::SpatialSim::spatial_universe_context
//! [`SpatialSim::apply_spatial_universe_context`]: crate::sim::SpatialSim::apply_spatial_universe_context
//! [`SpatialSim::apply_spatial_world_bundle`]: crate::sim::SpatialSim::apply_spatial_world_bundle

use crate::drone_coord::NetworkOutputs;
use crate::network::DroneNetwork;
use crate::segment_spatial_state::SegmentSpatialState;
use crate::sim::ActiveFlight;
use crate::transport_cost::TransportCostConfigRegistry;
use factory_core::world::UniverseSnapshot;
use factory_spatial_types::CancelOp;
use factory_types::{DroneNetworkId, SegmentId, Ticks, WorldId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeMap;
use std::fmt;

/// Save-path spatial sibling of
/// [`UniverseSnapshot`].
///
/// Carries the drone/spatial state that left `UniverseSnapshot` in
/// 5a-ii. Produced by [`SpatialSim::spatial_snapshot`] and consumed by
/// [`SpatialSim::apply_spatial_snapshot`]; paired with the
/// `UniverseSnapshot` in the save blob via `SaveBlob` and in the
/// combined `SpatialSim::state_hash`.
///
/// [`SpatialSim::spatial_snapshot`]: crate::sim::SpatialSim::spatial_snapshot
/// [`SpatialSim::apply_spatial_snapshot`]: crate::sim::SpatialSim::apply_spatial_snapshot
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SpatialSnapshot {
    /// All drone networks with their IDs.
    pub drone_networks: Vec<(DroneNetworkId, DroneNetwork)>,

    /// Per-slot generation sidecar for `DroneNetworkId`. Grows in
    /// lockstep with `drone_networks` and is consulted only at wire
    /// ingress via `Universe::validate_drone_network_ref` (#83 Part B).
    pub drone_network_generations: Vec<u16>,

    /// Transport cost configuration registry.
    pub transport_cost_registry: TransportCostConfigRegistry,

    /// Phase 1.6 wire-propagation budget for drone-flight events.
    /// Persisted so multi-client deployments that configured a
    /// non-default value preserve it across save/load and resync.
    pub drone_apply_delay: Ticks,

    /// Phase 1.6 — pending self-contained [`CancelOp`] applies keyed by their
    /// stamped `apply_at_tick`. Persisted because the per-segment
    /// drone-apply queue (which holds the events these cancellations
    /// need to drop) IS serialized, and re-emitting the cancellation
    /// inside the snapshot keeps the lockstep contract — both sides
    /// drop the queued events at the same tick. Empty whenever the
    /// snapshot is taken between ticks with no pending cancellations.
    pub pending_demand_expired_applies: BTreeMap<Ticks, Vec<CancelOp>>,

    /// Per-segment scheduler-facing spatial state (`drone_queues` +
    /// `pending_requests`), relocated off core `Segment` in
    /// factory-spatial Step 5a-i (Blocker B, B1). Built in the **same
    /// world-major / ascending-`SegmentId`-within-world order** as
    /// [`UniverseSnapshot::segments`]
    /// (`Universe::segment_ids()`), and consumed by
    /// `Universe::apply_spatial_snapshot` into `Universe.segment_spatial`.
    pub segment_spatial: Vec<(SegmentId, SegmentSpatialState)>,

    /// GH #156 (scheduler pipeline) — the decided-but-not-yet-enqueued
    /// scheduler outputs (`SpatialSim::pending_outputs`): the result of
    /// the scheduler worker's run during the last completed tick,
    /// awaiting the next tick's `pre_core` enqueue. `Some` in steady
    /// state on a server; always `None` on a client mirror (mirrors
    /// never schedule). Persisted so a server restored from save
    /// resumes the one-tick-deep pipeline exactly where it stopped —
    /// the worker is always joined before `tick()` returns, so a save
    /// never has an in-flight job to serialize. Server-only scheduling
    /// state: it does NOT ride `SpatialUniverseContext` /
    /// `SpatialWorldBundle` resync.
    pub pending_scheduler_outputs: Option<NetworkOutputs>,
}

/// Resync-wire spatial sibling of
/// [`UniverseContext`](factory_core::world::UniverseContext).
///
/// Shipped alongside `UniverseContext` at welcome (Phase 2B) and on
/// full resync (Phase 2J). Produced by
/// [`SpatialSim::spatial_universe_context`] (bare extractor — leaves
/// [`Self::assigned_worlds`] empty and includes every entry from
/// `SpatialSim::active_flights` in [`Self::active_flights_projection`];
/// per-recipient filtering happens at the server boundary) and
/// consumed by [`SpatialSim::apply_spatial_universe_context`].
///
/// [`Self::assigned_worlds`] and [`Self::last_drone_apply_tick`] are
/// **client-only** concerns: they don't map onto fields of
/// `SpatialSim`, so [`SpatialSim::apply_spatial_universe_context`] does
/// not touch them. The caller (the client's
/// `handle_spatial_universe_context_inner`) reads them off the context
/// and applies them to its `SimState`.
///
/// [`SpatialSim::spatial_universe_context`]: crate::sim::SpatialSim::spatial_universe_context
/// [`SpatialSim::apply_spatial_universe_context`]: crate::sim::SpatialSim::apply_spatial_universe_context
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SpatialUniverseContext {
    /// Cursor for the client-side drone-output replay-rejection check
    /// in `ServerTick::tick`. Stamped at extraction time equal to
    /// `UniverseContext::current_tick`; the receiving client resets
    /// its `last_drone_apply_tick` to this value so any older buffered
    /// `ServerTick` is dropped as a replay. The server-side
    /// `Universe` does not carry a `last_drone_apply_tick` field —
    /// this is a wire convenience for the client's SimState.
    pub last_drone_apply_tick: Ticks,

    /// Drone-network transport-cost registry.
    pub transport_cost_registry: TransportCostConfigRegistry,

    /// All drone networks, ID-paired and serialized byte-for-byte.
    /// `network_config_ids` (the cached `DroneNetworkId →
    /// TransportCostConfigId` map on `SpatialSim`) is *not* carried —
    /// [`SpatialSim::apply_spatial_universe_context`] derives it from
    /// [`DroneNetwork::transport_cost_config_id`] the same way
    /// [`SpatialSim::apply_spatial_snapshot`] does, keeping the cache
    /// and underlying networks impossible to disagree.
    ///
    /// [`SpatialSim::apply_spatial_universe_context`]: crate::sim::SpatialSim::apply_spatial_universe_context
    /// [`SpatialSim::apply_spatial_snapshot`]: crate::sim::SpatialSim::apply_spatial_snapshot
    pub drone_networks: Vec<(DroneNetworkId, DroneNetwork)>,
    /// Per-slot generation sidecar for `DroneNetworkId`, paired with
    /// `drone_networks` (#83 Part B).
    pub drone_network_generations: Vec<u16>,

    /// Phase 1.6 wire-propagation budget for drone-flight events.
    /// Re-applied so multi-client deployments that bumped the default
    /// preserve it across resync.
    pub drone_apply_delay: Ticks,
    /// Phase 1.6 — pending self-contained [`CancelOp`] applies keyed by their
    /// stamped `apply_at_tick`. Carried in full (no per-world filter)
    /// — these are universe-scoped, and resync mid-window must
    /// preserve future-tick entries so the lockstep contract on
    /// cancellation drop-ticks is maintained.
    pub pending_demand_expired_applies: BTreeMap<Ticks, Vec<CancelOp>>,

    /// Render-only projection of in-flight drones (codex C3). Phase 2B
    /// filters per-client to flights where `src.world` or `dst.world`
    /// lies in the recipient's [`Self::assigned_worlds`]; the bare
    /// extractor populates this with every entry from
    /// `Universe::active_flights` (the parent registry is otherwise
    /// never serialized — see its rustdoc).
    pub active_flights_projection: Vec<ActiveFlight>,

    /// Authoritative subscription set for the recipient client (codex
    /// C9). The client overwrites its local mirror on apply, closing
    /// the "subscribe ack arrives during AwaitingResync" race. Filled
    /// per-recipient by Phase 2B's `build_universe_context_snapshot`;
    /// left empty by the bare extractor on `Universe`. Moved here with
    /// [`Self::active_flights_projection`] in 5a-ii because it is the
    /// per-recipient filter key for the projection.
    pub assigned_worlds: Vec<WorldId>,
}

impl fmt::Debug for SpatialUniverseContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpatialUniverseContext")
            .field("last_drone_apply_tick", &self.last_drone_apply_tick)
            .field("drone_networks", &self.drone_networks.len())
            .field("assigned_worlds", &self.assigned_worlds.len())
            .field(
                "active_flights_projection",
                &self.active_flights_projection.len(),
            )
            .finish()
    }
}

/// Per-world resync spatial sibling of `WorldSnapshotBundle`.
///
/// Shipped alongside the core `WorldSnapshotBundle` per subscribed
/// world during full resync (Phase 2J) and subscribe-driven resync
/// flows. The per-segment spatial half + the per-world active-flight
/// projection + the per-world self-contained [`CancelOp`] subset that
/// rode the monolithic `WorldSnapshotBundle` in 5a-i regroup here in
/// 5a-ii (the element type became `CancelOp` in 5b).
///
/// Spatial-side application uses
/// [`SpatialSim::apply_spatial_world_bundle`] for the `active_flights`
/// evict-then-upsert + the `segment_spatial` install; the
/// [`Self::pending_demand_expired_applies_touching_world`] queue path
/// stays in the client (it forwards each entry to
/// `SpatialSim::queue_cancel`, exactly as the pre-5a-ii
/// monolithic-bundle path did).
///
/// [`SpatialSim::apply_spatial_world_bundle`]: crate::sim::SpatialSim::apply_spatial_world_bundle
#[derive(Archive, RkyvDeserialize, RkyvSerialize, Clone)]
pub struct SpatialWorldBundle {
    pub world_id: WorldId,
    /// Universe tick the bundle was extracted at. Mirrors
    /// `WorldSnapshotBundle::at_tick` so the deferred-apply (Phase 2O)
    /// and stale-drop checks on the spatial half match the core half.
    pub at_tick: Ticks,
    /// Render-only projection of in-flight drones touching this world
    /// (`src.world == world_id` or `dst.world == world_id`).
    pub active_flights_touching_world: Vec<ActiveFlight>,
    /// Pending self-contained [`CancelOp`] applies whose effect
    /// touches this world (demander_segment.world == world_id, OR the
    /// op's emission-composed `flight.{src,dst}_segment` world ==
    /// world_id — factory-spatial Step 5b, GC-independent).
    pub pending_demand_expired_applies_touching_world: Vec<CancelOp>,
    /// Per-segment scheduler-facing spatial state (`drone_queues` +
    /// `pending_requests`) for every segment routed to this world,
    /// built in the **same** ascending-`SegmentId` filter/order as
    /// `WorldSnapshotBundle::segments` (see
    /// `Universe::segment_spatial_touching_world`).
    pub segment_spatial_touching_world: Vec<(SegmentId, SegmentSpatialState)>,
    /// Phase 7e-followup (#115): spatial-segment mutations scheduled
    /// for this world but not yet applied. Sibling of
    /// `factory_protocol::WorldSnapshotBundle::pending_segment_mutations`.
    /// Client rehydrates its `scheduled_spatial` queue from this list
    /// on resync (full or subscribe-driven).
    pub pending_spatial_segment_mutations: Vec<crate::mutation::SpatialSegmentMutationScheduled>,
}

impl fmt::Debug for SpatialWorldBundle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpatialWorldBundle")
            .field("world_id", &self.world_id)
            .field("at_tick", &self.at_tick)
            .field(
                "active_flights_touching_world",
                &self.active_flights_touching_world.len(),
            )
            .field(
                "pending_demand_expired_applies_touching_world",
                &self.pending_demand_expired_applies_touching_world.len(),
            )
            .field(
                "segment_spatial_touching_world",
                &self.segment_spatial_touching_world.len(),
            )
            .field(
                "pending_spatial_segment_mutations",
                &self.pending_spatial_segment_mutations.len(),
            )
            .finish()
    }
}

/// Versioned save-blob wrapper pairing the core
/// [`UniverseSnapshot`] with its
/// spatial sibling [`SpatialSnapshot`] (factory-spatial Step 5a-ii).
///
/// `Universe::to_save_bytes` serializes
/// `SaveBlob { self.snapshot(), self.spatial_snapshot() }`;
/// `Universe::from_save_bytes` deserializes the blob, calls
/// `Universe::from_snapshot(blob.universe)`, then
/// `u.apply_spatial_snapshot(blob.spatial)`. `Universe::state_hash`
/// hashes the rkyv bytes of this same blob so the parity oracle's
/// `state_traj` keeps covering the spatial state after it left
/// `UniverseSnapshot`.
#[derive(Archive, RkyvSerialize, RkyvDeserialize)]
pub struct SaveBlob {
    pub universe: UniverseSnapshot,
    pub spatial: SpatialSnapshot,
}
