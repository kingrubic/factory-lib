//! Spatial-tier serialization siblings.
//!
//! The core save/wire carriers ([`UniverseSnapshot`](factory_core::world::UniverseSnapshot) /
//! [`UniverseContext`](factory_core::world::UniverseContext) /
//! `WorldSnapshotBundle`) are drone-free; the drone/spatial serialized
//! surface lives in the dedicated `Spatial*` siblings here, so the
//! sibling `factory-drone-protocol` crate can expose the spatial
//! half independently of `factory-protocol`.
//!
//! Producers/consumers: [`SpatialSim::spatial_snapshot`],
//! [`SpatialSim::apply_spatial_snapshot`],
//! [`SpatialSim::spatial_universe_context`],
//! [`SpatialSim::apply_spatial_universe_context`],
//! [`SpatialSim::apply_spatial_world_bundle`].
//!
//! `pending_demand_expired_applies` carries the **self-contained**
//! [`CancelOp`]: the cancel/expiry lane reads only the op —
//! `SpatialSim::cancel` never reads the render-only `active_flights`
//! registry — and the op rides these carriers so the sweep is
//! lockstep-safe at every `drone_pipeline_delay`.
//!
//! [`SpatialSim::spatial_snapshot`]: crate::sim::SpatialSim::spatial_snapshot
//! [`SpatialSim::apply_spatial_snapshot`]: crate::sim::SpatialSim::apply_spatial_snapshot
//! [`SpatialSim::spatial_universe_context`]: crate::sim::SpatialSim::spatial_universe_context
//! [`SpatialSim::apply_spatial_universe_context`]: crate::sim::SpatialSim::apply_spatial_universe_context
//! [`SpatialSim::apply_spatial_world_bundle`]: crate::sim::SpatialSim::apply_spatial_world_bundle

use crate::construction::{
    ConstructionDepot, ConstructionFlightArrays, ConstructionSubsystem, GhostId,
};
use crate::drone_coord::NetworkOutputs;
use crate::messages::CancelOp;
use crate::network::DroneNetwork;
use crate::segment_spatial_state::SegmentSpatialState;
use crate::sim::ActiveFlight;
use crate::transport_cost::TransportCostConfig;
use crate::transport_cost::TransportCostConfigRegistry;
use factory_types::{DroneNetworkId, ScheduledMutationHandle, SegmentId, Ticks, WorldId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeMap;
use std::fmt;

/// Save-path spatial sibling of
/// [`UniverseSnapshot`](factory_core::world::UniverseSnapshot).
///
/// Carries the drone/spatial half of a save.
/// Produced by [`SpatialSim::spatial_snapshot`] and consumed by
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
    /// ingress via `SpatialSim::validate_drone_network_ref`.
    pub drone_network_generations: Vec<u16>,

    /// Transport cost configuration registry.
    pub transport_cost_registry: TransportCostConfigRegistry,

    /// Wire-propagation budget for drone-flight events.
    /// Persisted so multi-client deployments that configured a
    /// non-default value preserve it across save/load and resync.
    pub drone_pipeline_delay: Ticks,

    /// Pending self-contained [`CancelOp`] applies keyed by their
    /// stamped `apply_at_tick`. Persisted because the per-segment
    /// drone-apply queue (which holds the events these cancellations
    /// need to drop) IS serialized, and re-emitting the cancellation
    /// inside the snapshot keeps the lockstep contract — both sides
    /// drop the queued events at the same tick. Empty whenever the
    /// snapshot is taken between ticks with no pending cancellations.
    pub pending_demand_expired_applies: BTreeMap<Ticks, Vec<CancelOp>>,

    /// Per-segment scheduler-facing spatial state (`drone_queues` +
    /// `pending_requests`). Built in the **same
    /// world-major / ascending-`SegmentId`-within-world order** as
    /// [`UniverseSnapshot::segments`](factory_core::world::UniverseSnapshot::segments)
    /// (`Universe::segment_ids()`), and consumed by
    /// `SpatialSim::apply_spatial_snapshot` into `SpatialSim.segment_spatial`.
    pub segment_spatial: Vec<(SegmentId, SegmentSpatialState)>,

    /// The pipelined scheduler's decided-but-not-yet-enqueued
    /// outputs (`SpatialSim::pending_outputs`): the result of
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

    /// Cross-segment construction-request (ghost) state: the
    /// per-world build queue + construction-drone pool. The whole
    /// (universe-scoped) subsystem rides the save; per-ghost rows ride
    /// the per-segment `segment_spatial`. Empty for a snapshot with no
    /// construction state.
    pub construction: ConstructionSubsystem,

    /// In-flight drone registry (`SpatialSim::active_flights`), re-keyed at
    /// install by `CoreCorrelationId`. Persisted so a **server** restored
    /// mid-flight keeps its bounce-react lookup: `react_to_withdraw_bounces` /
    /// `react_to_deposit_bounces` recover the demander + deliver tick from it,
    /// and a straddling flight's paired `PortDeposit` rides the core
    /// `effect_apply_queue` save — so an empty registry after restore would
    /// skip the withdraw-bounce sweep and fabricate cargo (GH #234). The
    /// self-contained `ActiveFlight` values install with **no** `DroneNetwork`
    /// lookup, so a flight whose owning network was removed pre-save (the
    /// GH #145 constraint) restores intact.
    ///
    /// **Runtime-only in the hash sense.** `SpatialSim::state_hash` serializes
    /// only the `SpatialSnapshotHashable` projection (`Self::into_hashable`
    /// drops this field), so the registry stays out of every `state_hash` /
    /// determinism oracle — a server and a client-mirror hold legitimately
    /// different registries, and the projection is byte-identical to the
    /// pre-#234 hash. It still rides the SAVE (via `AddonSave::save`) and every
    /// direct `apply_spatial_snapshot` restore. Empty for a snapshot with no
    /// in-flight drones.
    pub active_flights: Vec<ActiveFlight>,
}

/// The determinism-hashed projection of [`SpatialSnapshot`]: every field
/// **except** the runtime-only `active_flights` registry.
///
/// `SpatialSim::state_hash` serializes THIS (via
/// [`SpatialSnapshot::into_hashable`]), not the full snapshot, so the in-flight
/// registry — which a server and a client-mirror legitimately hold differently
/// — stays out of every `state_hash` while still riding the SAVE on the parent
/// [`SpatialSnapshot`] (GH #234). Its fields mirror `SpatialSnapshot`'s
/// non-`active_flights` fields 1:1 (same types, same order), so the projected
/// hash is **byte-identical** to the pre-#234 `hash(SpatialSnapshot)` — the
/// parity `state_traj` goldens hold. Serialize-only (it is never deserialized):
/// no `Clone` / `Deserialize` derive.
#[derive(Archive, RkyvSerialize)]
pub(crate) struct SpatialSnapshotHashable {
    pub drone_networks: Vec<(DroneNetworkId, DroneNetwork)>,
    pub drone_network_generations: Vec<u16>,
    pub transport_cost_registry: TransportCostConfigRegistry,
    pub drone_pipeline_delay: Ticks,
    pub pending_demand_expired_applies: BTreeMap<Ticks, Vec<CancelOp>>,
    pub segment_spatial: Vec<(SegmentId, SegmentSpatialState)>,
    pub pending_scheduler_outputs: Option<NetworkOutputs>,
    pub construction: ConstructionSubsystem,
}

impl SpatialSnapshot {
    /// Consumes the snapshot and returns its determinism-hashed projection
    /// ([`SpatialSnapshotHashable`]) — every field except the runtime-only
    /// `active_flights` registry (GH #234).
    ///
    /// The exhaustive destructure below is a **compile-time drift guard**: a
    /// new `SpatialSnapshot` field will fail to compile here until it is
    /// handled — mirrored into `SpatialSnapshotHashable` to hash it, or
    /// bound-and-dropped (like `active_flights`) to keep it hash-excluded —
    /// so a hashable field can never silently escape the hash.
    pub(crate) fn into_hashable(self) -> SpatialSnapshotHashable {
        let SpatialSnapshot {
            drone_networks,
            drone_network_generations,
            transport_cost_registry,
            drone_pipeline_delay,
            pending_demand_expired_applies,
            segment_spatial,
            pending_scheduler_outputs,
            construction,
            active_flights: _,
        } = self;
        SpatialSnapshotHashable {
            drone_networks,
            drone_network_generations,
            transport_cost_registry,
            drone_pipeline_delay,
            pending_demand_expired_applies,
            segment_spatial,
            pending_scheduler_outputs,
            construction,
        }
    }
}

/// Resync-wire spatial sibling of
/// [`UniverseContext`](factory_core::world::UniverseContext).
///
/// Shipped alongside `UniverseContext` at welcome and on
/// full resync. Produced by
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
    /// `drone_networks`.
    pub drone_network_generations: Vec<u16>,

    /// Wire-propagation budget for drone-flight events.
    /// Re-applied so multi-client deployments that bumped the default
    /// preserve it across resync.
    pub drone_pipeline_delay: Ticks,
    /// Pending self-contained [`CancelOp`] applies keyed by their
    /// stamped `apply_at_tick`. Carried in full (no per-world filter)
    /// — these are universe-scoped, and resync mid-window must
    /// preserve future-tick entries so the lockstep contract on
    /// cancellation drop-ticks is maintained.
    pub pending_demand_expired_applies: BTreeMap<Ticks, Vec<CancelOp>>,

    /// Render-only projection of in-flight drones. The server
    /// filters per-client to flights where `src.world` or `dst.world`
    /// lies in the recipient's [`Self::assigned_worlds`]; the bare
    /// extractor populates this with every entry from
    /// `SpatialSim::active_flights` (the parent registry is otherwise
    /// never serialized — see its rustdoc).
    pub active_flights_projection: Vec<ActiveFlight>,

    /// Authoritative subscription set for the recipient client.
    /// The client overwrites its local mirror on apply, closing
    /// the "subscribe ack arrives during AwaitingResync" race. Filled
    /// per-recipient by the server's `build_universe_context_snapshot`;
    /// left empty by the bare extractor. Lives alongside
    /// [`Self::active_flights_projection`] because it is the
    /// per-recipient filter key for the projection.
    pub assigned_worlds: Vec<WorldId>,

    /// Cross-segment construction-request (ghost) state,
    /// carried in full (universe-scoped, no per-recipient filter) so a
    /// resyncing / late-joining client rehydrates the complete build
    /// queue + construction-drone pool — the disconnect-safety
    /// guarantee. Empty for a context with no construction state.
    pub construction: ConstructionSubsystem,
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
/// world during full resync and subscribe-driven resync
/// flows. Carries the per-segment spatial half, the per-world
/// active-flight projection, and the per-world self-contained
/// [`CancelOp`] subset.
///
/// Spatial-side application uses
/// [`SpatialSim::apply_spatial_world_bundle`] for the `active_flights`
/// evict-then-upsert + the `segment_spatial` install; the
/// [`Self::pending_demand_expired_applies_touching_world`] queue path
/// stays in the client (it forwards each entry to
/// `SpatialSim::queue_cancel`).
///
/// [`SpatialSim::apply_spatial_world_bundle`]: crate::sim::SpatialSim::apply_spatial_world_bundle
#[derive(Archive, RkyvDeserialize, RkyvSerialize, Clone)]
pub struct SpatialWorldBundle {
    pub world_id: WorldId,
    /// Universe tick the bundle was extracted at. Mirrors
    /// `WorldSnapshotBundle::at_tick` so the deferred-apply
    /// and stale-drop checks on the spatial half match the core half.
    pub at_tick: Ticks,
    /// Render-only projection of in-flight drones touching this world
    /// (`src.world == world_id` or `dst.world == world_id`).
    pub active_flights_touching_world: Vec<ActiveFlight>,
    /// Pending self-contained [`CancelOp`] applies whose effect
    /// touches this world (demander_segment.world == world_id, OR the
    /// op's emission-composed `flight.{src,dst}_segment` world ==
    /// world_id — read off the op's embedded flight, never the
    /// render-only `active_flights` registry).
    pub pending_demand_expired_applies_touching_world: Vec<CancelOp>,
    /// Per-segment scheduler-facing spatial state (`drone_queues` +
    /// `pending_requests`) for every segment routed to this world,
    /// built in the **same** ascending-`SegmentId` filter/order as
    /// `WorldSnapshotBundle::segments` (see
    /// `Universe::segment_spatial_touching_world`).
    pub segment_spatial_touching_world: Vec<(SegmentId, SegmentSpatialState)>,
    /// Spatial-segment mutations scheduled
    /// for this world but not yet applied. Sibling of
    /// `factory_protocol::WorldSnapshotBundle::pending_segment_mutations`.
    /// Client rehydrates its `scheduled_spatial` queue from this list
    /// on resync (full or subscribe-driven).
    pub pending_spatial_segment_mutations: Vec<crate::mutation::SpatialSegmentMutationScheduled>,
    /// This world's construction build queue: the Intent
    /// ghosts awaiting a drone, in canonical ascending [`GhostId`]
    /// order. The per-world bucket of `ConstructionSubsystem`, shipped
    /// so a subscribe-driven resync (which skips `SpatialUniverseContext`)
    /// rehydrates this world's queue. Empty for a world with no queued
    /// ghosts.
    pub construction_build_queue: Vec<GhostId>,
    /// This world's construction depot (coords, pool, power foot), or
    /// `None` when the world has none placed. The per-world bucket of
    /// `ConstructionSubsystem.depots`.
    pub construction_depot: Option<ConstructionDepot>,
    /// This world's in-flight construction flights. The
    /// per-world bucket of `ConstructionSubsystem.construction_flights`,
    /// shipped so a subscribe-driven resync rehydrates the world's
    /// authoritative construction-flight state. Empty for a world with no
    /// in-flight construction.
    pub construction_flights: ConstructionFlightArrays,
    /// This world's construction build time in ticks, or `0`
    /// when unset. The per-world bucket of
    /// `ConstructionSubsystem.construction_build_times`, shipped so a
    /// subscribe-driven resync rehydrates the world's build time (which sizes
    /// the cancel-of-committed-`Add` window). `0` ≡ today's behavior.
    pub construction_build_time: Ticks,
    /// This world's *stored* construction transport-cost config, or `None`
    /// for the default (absent ≡ default — the normalized storage the
    /// per-world hash also folds). The per-world bucket of
    /// `ConstructionSubsystem.construction_transport_costs`.
    pub construction_transport_cost: Option<TransportCostConfig>,
    /// Client-originated ghost mutations scheduled for this world but not yet
    /// applied. The ghost-family sibling of
    /// `pending_spatial_segment_mutations`; the client rehydrates its
    /// `scheduled_ghost` queue from this list on resync (full or
    /// subscribe-driven), so a placement scheduled-but-not-applied at resync
    /// time still applies at the same `apply_at_tick` as every other peer.
    /// Empty until a client-origin ghost request is in flight.
    pub pending_ghost_mutations: Vec<crate::mutation::GhostMutationScheduled>,
    /// Applied-handle ghost mappings a resyncing/late-joining client needs to
    /// resolve the `PendingInScheduled` cross-batch refs in its reshipped
    /// `pending_ghost_mutations`. The spatial-tier sibling of the
    /// segment family's `WorldSnapshotBundle.handle_id_mappings` — collected from
    /// the reshipped mutations' referenced handles (see
    /// `crate::mutation::collect_ghost_referenced_handles`). Carries
    /// `factory_drone::mutation::GhostIdMappings`, NOT the wire-visible
    /// `factory_protocol::AppliedMappings`, so `factory_protocol::PROTOCOL_VERSION`
    /// needs no bump. Empty unless a reshipped configure carries a pending ref.
    pub ghost_handle_mappings: Vec<(ScheduledMutationHandle, crate::mutation::GhostIdMappings)>,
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
            .field(
                "construction_build_queue",
                &self.construction_build_queue.len(),
            )
            .field("construction_depot", &self.construction_depot)
            .field(
                "construction_flights",
                &self.construction_flights.active_count(),
            )
            .field(
                "pending_ghost_mutations",
                &self.pending_ghost_mutations.len(),
            )
            .field("ghost_handle_mappings", &self.ghost_handle_mappings.len())
            .finish()
    }
}
