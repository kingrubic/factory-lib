//! Universe orchestration for multi-segment simulation.
//!
//! Contains the `Universe` struct that coordinates segments, power networks,
//! and drone logistics into a coherent simulation tick.

use crate::drone::station::StationSlotOps;
use crate::drone::transport_cost::{TransportCostConfig, TransportCostConfigRegistry};
use crate::drone::{
    AppliedPortWithdraw, CancelFlightRef, CancelOp, CoreEffect, CorePort, DroneNetwork, EffectKind,
    EnqueuedEffect, SegmentSpatialState, StationDroneDir, StationInfo, StructuralEvent,
};
use crate::execution::{SimulationPool, ThreadPool};
use crate::fluid::FactoryFluidBufferInfo;
use crate::logistics::{
    ObservedStorageState, RouterInfo, SlotLimitConfig, SlotLimitConfigRegistry, StackSizeConfig,
};
use crate::power::{NetworkStats, PowerNetwork, PowerNodeGraph};
use crate::production::factory::{FactoryBufferInfo, FactoryStatus};
use crate::utils::WakeableArrays;
use crate::utils::dense_map::DenseMap;
use crate::utils::packed_bitmap::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use factory_spatial_types::{DemandExpired, FlightDirection, FlightDisposition, FlightInfo};
use factory_spatial_types::{GlobalPosition, WorldCoords, WorldGeometry};
use factory_types::{
    ActivePowerBufferId, BeltRef, CompactEnergy, ConnectionBufferRef, CyclicGeneratorId,
    DroneNetworkId, EnergyBufferId, FactoryId, FactoryRef, FlightId, FluidEntityId, FluidNodeRef,
    ItemType, PassiveConsumerId, PassiveGeneratorId, PortId, PowerConsumerRef, PowerNetworkId,
    PowerNetworkRef, PowerNodeId, PowerNodeRef, PowerRole, PoweredEntityId, ResearchTypeId,
    RouterRef, SegmentId, SlotLimitConfigId, StationId, StationRef, StationSlotId, StorageRef,
    Ticks, TransportCostConfigId, TransportMode, WorldId,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tracing::info_span;

use super::drone_coord::NetworkOutputs;
use super::segment::Segment;

// CollectedPending and NetworkOutputs structs are in drone_coord.rs

/// The `EffectKind::Return` [`CoreEffect`] from just the owner triple
/// (`src` segment + station + transport mode). Single source of truth
/// for the Return effect shape: [`core_effect_for`]'s `Return` arm
/// delegates here, and [`Universe::cancel`]'s `Converted` re-queue
/// (factory-spatial Step 5b) calls it from the self-contained
/// [`CancelFlightRef`] — so the two are value-identical *by
/// construction* (no hand-copied-literal drift risk). The legacy
/// `core_effect_for(Return,&FlightInfo)` read exactly these three
/// fields (`src.segment`, `src.local`, `transport_mode`; `dir = In`,
/// `energy = 0`), so this is byte-identical.
///
/// [`Universe::cancel`]: Universe::cancel
fn core_effect_for_return(
    src_segment: SegmentId,
    src_station: StationId,
    transport_mode: TransportMode,
) -> CoreEffect {
    CoreEffect::StationDrone {
        owner: CorePort {
            segment: src_segment,
            port: PortId {
                station: src_station,
                slot: StationSlotId(0),
            },
        },
        dir: StationDroneDir::In,
        mode: transport_mode,
        energy: 0,
    }
}

/// Resolves a flight's per-effect [`CoreEffect`] for one [`EffectKind`].
///
/// The endpoint derivation is byte-identical to the legacy
/// `SegmentDroneState::process_drone_event` per-direction `match`
/// arms — the `port`/`owner` segment equals the segment
/// [`Universe::enqueue_flight_events`] routes the effect onto, so the
/// defensive `!= segment` guard in
/// `crate::drone::segment_spatial_state::apply_core_effect` never trips
/// for a correctly-routed enqueue (exactly as before).
fn core_effect_for(kind: EffectKind, flight: &FlightInfo) -> CoreEffect {
    match kind {
        EffectKind::Dispatch => CoreEffect::StationDrone {
            owner: CorePort {
                segment: flight.src.segment,
                port: PortId {
                    station: flight.src.local,
                    slot: StationSlotId(0),
                },
            },
            dir: StationDroneDir::Out,
            mode: flight.transport_mode,
            energy: flight.energy_cost,
        },
        EffectKind::Return => {
            core_effect_for_return(flight.src.segment, flight.src.local, flight.transport_mode)
        }
        EffectKind::Pickup => {
            let (segment, station, slot) = match flight.direction {
                FlightDirection::Push => (flight.src.segment, flight.src.local, flight.src_slot),
                FlightDirection::Pull => (flight.dst.segment, flight.dst.local, flight.dst_slot),
            };
            CoreEffect::PortWithdraw {
                port: CorePort {
                    segment,
                    port: PortId { station, slot },
                },
                item: flight.item_type,
                qty: flight.quantity,
            }
        }
        EffectKind::Delivery => {
            let (segment, station, slot) = match flight.direction {
                FlightDirection::Push => (flight.dst.segment, flight.dst.local, flight.dst_slot),
                FlightDirection::Pull => (flight.src.segment, flight.src.local, flight.src_slot),
            };
            CoreEffect::PortDeposit {
                port: CorePort {
                    segment,
                    port: PortId { station, slot },
                },
                item: flight.item_type,
                qty: flight.quantity,
            }
        }
    }
}

/// Per-disposition cancel-lane effect kind-mask — byte-identical to the
/// legacy `kinds_to_drop` in `apply_demand_expired`.
fn cancel_sweep_kinds(disposition: FlightDisposition) -> &'static [EffectKind] {
    match disposition {
        FlightDisposition::OwnerKilledOutbound => &[
            EffectKind::Dispatch,
            EffectKind::Pickup,
            EffectKind::Delivery,
            EffectKind::Return,
        ],
        FlightDisposition::OwnerKilledReturning => &[EffectKind::Return],
        FlightDisposition::Converted { .. } => {
            &[EffectKind::Pickup, EffectKind::Delivery, EffectKind::Return]
        }
        FlightDisposition::AgedOut => &[],
    }
}

// =============================================================================
// Phase 1.6 — Universe::active_flights render registry
// =============================================================================

/// Universe-level render-only entry tracking one in-flight drone.
///
/// Populated locally on receipt of a [`FlightInfo`] broadcast (server
/// or client) and updated as cancellations / conversions arrive
/// through the [`DemandExpired`] apply path. Read by renderers via
/// [`Universe::active_flights`] / [`Universe::flight`].
///
/// Auto-cleaned past `flight.return_tick + small_margin` by the
/// universe's per-tick maintenance pass — once a flight has returned,
/// the per-segment apply path has already mutated authoritative
/// state, so the render entry has nothing left to advertise.
///
/// Not part of the determinism oracle: the parent
/// [`Universe::active_flights`] field is omitted from
/// `UniverseSnapshot::snapshot` so render-only state stays out of
/// per-world `state_hash`. Re-populated organically as the next
/// tick's [`FlightInfo`] broadcasts arrive after a resync.
///
/// Phase 2: rkyv derives so the universe-context resync payload can
/// ship a projection of in-flight drones to a newly-connected client
/// — see `UniverseContext::active_flights_projection` in
/// `factory-protocol` and the per-world filter on
/// `WorldSnapshotBundle::active_flights_touching_world`.
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ActiveFlight {
    /// Original [`FlightInfo`] broadcast that opened this entry.
    /// Renderers read coordinates / item type / quantity from here;
    /// `dispatch_tick` / `dst_arrival_tick` / `return_tick` drive
    /// interpolation along the leg.
    pub flight: FlightInfo,
    /// Current lifecycle status. Mutates from [`FlightStatus::Active`]
    /// when a [`DemandExpired`] applies.
    pub status: FlightStatus,
}

/// Renderer-visible lifecycle of a flight in [`ActiveFlight`].
///
/// Mirrors the disposition matrix in
/// [`factory_spatial_types::FlightDisposition`]:
///
/// * `Active` — flight in progress per the original `FlightInfo` ticks.
/// * `ConvertedReturning { new_return_tick }` — owner→destination
///   path was cut (dst removed mid-Outbound). Drone is returning home
///   empty along the original outbound travel time.
/// * `Cancelled` — owner removed mid-Outbound; drone never arrives
///   home. Renderer typically fades out the trail.
/// * `DeliveryComplete` — owner removed mid-Returning; cargo was
///   already delivered. Renderer can collapse the trail at the
///   destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum FlightStatus {
    /// Flight is proceeding per the original `FlightInfo` schedule.
    Active,
    /// Mid-Outbound conversion: drone returns home empty at the
    /// adjusted tick.
    ConvertedReturning {
        /// Tick at which the converted drone arrives back at `src`.
        /// Replaces the original `return_tick` for renderer
        /// interpolation.
        new_return_tick: Ticks,
    },
    /// Owner-killed mid-Outbound: cargo lost, drone never returns.
    Cancelled,
    /// Owner-killed mid-Returning: cargo already delivered.
    DeliveryComplete,
}

/// Error for operations that address entities within segments.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SegmentEntityError {
    /// The segment ID was not found.
    SegmentNotFound(SegmentId),
    /// The entity within the segment was not found (storage, factory, etc.).
    EntityNotFound,
    /// Segment belongs to a different world than the facade.
    CrossWorld {
        segment: SegmentId,
        facade_world: WorldId,
    },
}

impl std::fmt::Display for SegmentEntityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SegmentNotFound(id) => write!(f, "segment {:?} not found", id),
            Self::EntityNotFound => write!(f, "entity not found within segment"),
            Self::CrossWorld {
                segment,
                facade_world,
            } => write!(
                f,
                "segment {:?} does not belong to world {}",
                segment, facade_world.0
            ),
        }
    }
}

impl std::error::Error for SegmentEntityError {}

/// Error when inserting an entity with an ID that already exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InsertError<T> {
    pub id: T,
}

impl<T: std::fmt::Debug> std::fmt::Display for InsertError<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "entity with ID {:?} already exists", self.id)
    }
}

impl<T: std::fmt::Debug> std::error::Error for InsertError<T> {}

/// Error returned when adding a segment fails.
#[derive(Debug, Clone)]
pub enum AddSegmentError {
    /// Segment ID already exists (for insert_segment only).
    DuplicateId(SegmentId),
    /// A factory failed to attach to its power node.
    PowerNodeNotFound {
        factory_id: FactoryId,
        power_node_id: PowerNodeId,
    },
}

impl std::fmt::Display for AddSegmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AddSegmentError::DuplicateId(id) => {
                write!(f, "segment with ID {:?} already exists", id)
            }
            AddSegmentError::PowerNodeNotFound {
                factory_id,
                power_node_id,
            } => {
                write!(
                    f,
                    "factory {:?} references non-existent power node {:?}",
                    factory_id, power_node_id
                )
            }
        }
    }
}

impl std::error::Error for AddSegmentError {}

/// Error returned when [`Universe::apply_world_snapshot`] cannot apply
/// the bundle.
#[derive(Debug, Clone)]
pub enum ApplyWorldSnapshotError {
    /// The world bucket has not been minted yet. Expected order:
    /// `apply_universe_context` (full resync) or `ensure_world` (via
    /// `handle_world_subscribed_inner` on subscribe-driven resync)
    /// must run before the bundle apply for this `world_id`.
    WorldNotFound { world_id: WorldId },
}

impl std::fmt::Display for ApplyWorldSnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApplyWorldSnapshotError::WorldNotFound { world_id } => {
                write!(
                    f,
                    "apply_world_snapshot: world {:?} does not exist; \
                     apply_universe_context or ensure_world must run first",
                    world_id
                )
            }
        }
    }
}

impl std::error::Error for ApplyWorldSnapshotError {}

/// Artifacts returned by [`Universe::remove_world_cache`] so callers
/// can drive downstream cleanup (handle-mapping scrub, render-overlay
/// reset, pending-construction drop, etc.) without re-deriving the
/// segment list from the now-removed world.
#[derive(Debug, Clone)]
pub struct RemovedWorldCache {
    /// The world that was removed.
    pub world_id: WorldId,
    /// Segments that belonged to the removed world, in their original
    /// `BTreeSet` (sorted) order. May be empty.
    pub segments: Vec<SegmentId>,
}

/// A power-closed segment group. All segments within a World share
/// power networks and can contain stations in the same drone networks.
/// Cross-World power connections are a type error.
///
/// World owns segments and power networks; drone networks live on
/// `Universe` (cross-world by design). See `docs/claude/multiplayer.md`
/// for the deployment model.
pub struct World {
    /// Unique identifier for this world within the universe.
    /// Set by [`DenseMap::allocate_with`] at construction; immutable thereafter.
    pub(super) id: WorldId,
    /// Position of this world within the Universe coordinate space,
    /// wrapped in [`WorldGeometry`] (factory-spatial extraction Step
    /// 4b). Set at construction, immutable (Worlds can't move). The
    /// public [`World::coords`] accessor still returns the bare
    /// [`WorldCoords`]; `WorldSnapshot.coords` stays `WorldCoords`
    /// (serialized form unchanged — see step4b-design).
    pub(super) geometry: WorldGeometry,
    /// Segment map. **BTreeMap** (not HashMap) so iteration order is deterministic
    /// — required for lockstep multiplayer, since merge phases (drone messages,
    /// research accumulation, power propagation) drain segments in iteration order.
    pub(super) segments: BTreeMap<SegmentId, Arc<Mutex<Segment>>>,
    /// Cached sorted set of segment IDs (updated on add/remove).
    /// BTreeSet provides deterministic iteration order without per-tick sorting.
    pub(super) segment_ids_cache: BTreeSet<SegmentId>,

    // =========================================================================
    // Power networks (world-scoped — Universe holds only the world map).
    // =========================================================================
    pub(super) power_networks: DenseMap<PowerNetworkId, PowerNetwork>,
    pub(super) power_network_generations: Vec<u16>,
    pub(super) power_node_graph: PowerNodeGraph,
    pub(super) energy_buffer_arrays: super::power_api::EnergyBufferArrays,
    pub(super) node_buffers: BTreeMap<PowerNodeId, Vec<EnergyBufferId>>,
    pub(super) passive_consumer_arrays: super::power_api::PassiveConsumerArrays,
    pub(super) node_passive_consumers: BTreeMap<PowerNodeId, Vec<PassiveConsumerId>>,
    pub(super) active_power_buffer_arrays: super::power_api::ActivePowerBufferArrays,
    pub(super) node_active_buffers: BTreeMap<PowerNodeId, Vec<ActivePowerBufferId>>,
    pub(super) passive_generator_arrays: super::power_api::PassiveGeneratorArrays,
    pub(super) node_passive_generators: BTreeMap<PowerNodeId, Vec<PassiveGeneratorId>>,
    pub(super) cyclic_generator_arrays: super::power_api::CyclicGeneratorArrays,
    pub(super) node_cyclic_generators: BTreeMap<PowerNodeId, Vec<CyclicGeneratorId>>,
    /// Registered power cycles (solar, wind, etc.) indexed by `PowerCycleId.0`.
    pub(super) power_cycles: Vec<crate::power::PowerCycle>,
}

impl World {
    /// Creates a new empty world with the given ID and position.
    fn new_with_coords(id: WorldId, coords: WorldCoords) -> Self {
        Self {
            id,
            geometry: WorldGeometry::new(coords),
            segments: BTreeMap::new(),
            segment_ids_cache: BTreeSet::new(),
            power_networks: DenseMap::new(),
            power_network_generations: Vec::new(),
            power_node_graph: PowerNodeGraph::new(),
            energy_buffer_arrays: super::power_api::EnergyBufferArrays::new(),
            node_buffers: BTreeMap::new(),
            passive_consumer_arrays: super::power_api::PassiveConsumerArrays::new(),
            node_passive_consumers: BTreeMap::new(),
            active_power_buffer_arrays: super::power_api::ActivePowerBufferArrays::new(),
            node_active_buffers: BTreeMap::new(),
            passive_generator_arrays: super::power_api::PassiveGeneratorArrays::new(),
            node_passive_generators: BTreeMap::new(),
            cyclic_generator_arrays: super::power_api::CyclicGeneratorArrays::new(),
            node_cyclic_generators: BTreeMap::new(),
            power_cycles: Vec::new(),
        }
    }

    /// Returns this world's ID.
    pub fn id(&self) -> WorldId {
        self.id
    }

    /// Returns this world's position in Universe coordinate space.
    pub fn coords(&self) -> WorldCoords {
        self.geometry.coords
    }

    /// Returns the segment map.
    pub fn segments(&self) -> &BTreeMap<SegmentId, Arc<Mutex<Segment>>> {
        &self.segments
    }

    /// Returns the cached sorted set of segment IDs.
    pub fn segment_ids(&self) -> &BTreeSet<SegmentId> {
        &self.segment_ids_cache
    }

    /// Looks up a segment by ID.
    pub fn segment(&self, id: SegmentId) -> Option<&Arc<Mutex<Segment>>> {
        self.segments.get(&id)
    }

    /// Builds a [`WorldSnapshot`] capturing this world's per-world
    /// power state and coords. Segments are *not* included — they live
    /// on [`Universe`] and are written separately by
    /// [`Universe::snapshot`] into [`UniverseSnapshot::segments`].
    ///
    /// Crate-internal: this is the implementation detail behind
    /// [`Universe::snapshot`] and [`World::state_hash`]. External
    /// callers should not use this directly because the returned value
    /// is incomplete — use [`World::state_hash`] for hashing or
    /// [`Universe::snapshot`] for a round-trippable snapshot.
    ///
    /// [`WorldSnapshot`]: super::snapshot::WorldSnapshot
    /// [`UniverseSnapshot::segments`]: super::snapshot::UniverseSnapshot::segments
    pub(crate) fn snapshot(&self) -> super::snapshot::WorldSnapshot {
        let power_networks: Vec<_> = self
            .power_networks
            .iter()
            .map(|(id, net)| (id, net.clone()))
            .collect();

        super::snapshot::WorldSnapshot {
            coords: self.geometry.coords,
            power_networks,
            power_network_generations: self.power_network_generations.clone(),
            power_node_graph: self.power_node_graph.clone(),
            energy_buffer_arrays: self.energy_buffer_arrays.clone(),
            node_buffers: self.node_buffers.clone(),
            passive_consumer_arrays: self.passive_consumer_arrays.clone(),
            node_passive_consumers: self.node_passive_consumers.clone(),
            active_power_buffer_arrays: self.active_power_buffer_arrays.clone(),
            node_active_buffers: self.node_active_buffers.clone(),
            passive_generator_arrays: self.passive_generator_arrays.clone(),
            node_passive_generators: self.node_passive_generators.clone(),
            cyclic_generator_arrays: self.cyclic_generator_arrays.clone(),
            node_cyclic_generators: self.node_cyclic_generators.clone(),
            power_cycles: self.power_cycles.clone(),
        }
    }

    /// Returns a 64-bit hash of this world's full canonical state —
    /// per-world power state, coords, and every segment owned by this
    /// world. Locks each `Arc<Mutex<Segment>>` in [`World::segments`]
    /// to clone+serialize.
    ///
    /// MVP implementation: serializes the world's [`WorldSnapshot`] +
    /// segment payload via rkyv and hashes the resulting bytes with xxh3.
    /// Correct by construction — anything excluded from `WorldSnapshot`
    /// *and* from `Segment`'s rkyv derives is excluded from the hash. Universe-level state (drone
    /// networks, research, registries, `current_tick`) is intentionally
    /// not covered here; callers that need a universe-wide checksum
    /// should use [`Universe::state_hash`].
    ///
    /// **Quiescence**: call between simulation phases — typically
    /// immediately before or after [`Universe::run`]. `PowerNetwork`
    /// stores cumulative-power counters as `AtomicU64`; calling
    /// `state_hash` mid-phase reads those atomics under a relaxed load
    /// and may return nondeterministic values.
    ///
    /// Intended for per-world lockstep desync detection and
    /// `factory_protocol::ServerTick::world_checksums`. *Canonical-but-slow*:
    /// allocates the full per-world + per-segment serialized buffer on
    /// every call. The incremental cached-hash follow-up is tracked in
    /// gh #67.
    ///
    /// [`WorldSnapshot`]: super::snapshot::WorldSnapshot
    pub fn state_hash(&self) -> u64 {
        // BTreeMap iteration is sorted by key, so segment order is
        // deterministic across runs / threads / hosts.
        let segments: Vec<(SegmentId, super::segment::Segment)> = self
            .segments
            .iter()
            .map(|(&id, seg_arc)| (id, seg_arc.lock().expect("segment lock poisoned").clone()))
            .collect();
        let repr = WorldHashRepr {
            snapshot: self.snapshot(),
            segments,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&repr)
            .expect("WorldHashRepr rkyv serialization is infallible for valid worlds");
        xxhash_rust::xxh3::xxh3_64(&bytes)
    }
}

/// Internal representation hashed by [`World::state_hash`]. Pairs a
/// world's [`WorldSnapshot`] with the segment payload owned by that
/// world. Not part of the save format — never reaches disk or wire.
///
/// [`WorldSnapshot`]: super::snapshot::WorldSnapshot
#[derive(rkyv::Archive, rkyv::Serialize)]
struct WorldHashRepr {
    snapshot: super::snapshot::WorldSnapshot,
    segments: Vec<(SegmentId, super::segment::Segment)>,
}

/// The universe contains all worlds, power networks, drone logistics,
/// research state, and configuration registries.
///
/// Execution order per tick:
/// 1. Generate power from all networks
/// 2. Distribute power to segment-local buffers
/// 3. Run all segments (in parallel when thread pool is available)
pub struct Universe {
    /// Worlds indexed by `WorldId`. A freshly-constructed universe has
    /// **no worlds**; callers allocate them explicitly via [`Universe::add_world`].
    pub(super) worlds: DenseMap<WorldId, World>,
    /// Reverse index: segment ID → owning world ID. Updated on add/remove.
    ///
    /// `BTreeMap` (not `HashMap`) for deterministic iteration order, matching
    /// the rest of the Universe/World-level maps. Iteration only happens on
    /// cold paths (debug dumps, validation); hot-path lookups are O(log n).
    pub(super) segment_to_world: BTreeMap<SegmentId, WorldId>,
    /// Universe-wide ID generation counter for auto-assigned segment IDs.
    /// Lives on `Universe` (not `World`) so that segments minted in different
    /// worlds get distinct IDs — `segment_to_world` keys must be globally unique.
    pub(super) next_segment: usize,

    // Drone logistics
    /// Drone networks indexed by `DroneNetworkId`. **DenseMap with
    /// freelist reuse** (post-#83 Part B). Allocation goes through
    /// `DroneNetAlloc` which wraps `DenseMap::allocate` and bumps
    /// `drone_network_generations[idx]` on reuse. No remove path exists
    /// today; the scaffolding is here for symmetry with `power_networks`
    /// and readiness for a future `remove_drone_network` API.
    pub(super) drone_networks: DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>,
    /// Per-slot generation sidecar for `DroneNetworkId`. See
    /// `power_network_generations` for the access pattern.
    pub(super) drone_network_generations: Vec<u16>,
    /// Cached mapping of drone network ID → transport cost config ID.
    /// Updated on network add and config change, avoiding per-tick mutex locks.
    /// Kept in strict lockstep with `drone_networks`.
    network_config_ids: DenseMap<DroneNetworkId, TransportCostConfigId>,
    /// Per-segment scheduler-facing spatial state
    /// (`SegmentSpatialState` = `drone_queues` + `pending_requests`),
    /// relocated off core `Segment` in factory-spatial Step 5a-i
    /// (Blocker B, B1) so the serialized `Segment` is drone-free.
    ///
    /// **`BTreeMap`, not `DenseMap`**: `SegmentId` is a composite
    /// `{index, generation}` and does **not** implement `DenseId`
    /// (only `define_simple_id!` newtypes do), so `DenseMap<SegmentId,
    /// _>` would not compile. This mirrors the existing per-segment-id
    /// pattern `World.segments: BTreeMap<SegmentId, Arc<Mutex<Segment>>>`
    /// exactly. The interior `Mutex` (no `Arc` — Universe-owned, never
    /// shared into the parallel pool) preserves the `&self` IPC
    /// signatures (`collect_pending_from_segments` etc.): every
    /// `spatial_state` touch is **sequential** (pre-phase effect-drain,
    /// post-phase demand-gen, the scheduler IPC, cancel /
    /// `consume_structural`), so the lock is byte-neutral and
    /// uncontended. Never serialized directly — `snapshot()` / the
    /// per-world bundle extract it into a `Vec<(SegmentId,
    /// SegmentSpatialState)>` in the same world-major /
    /// ascending-`SegmentId`-within-world order as `segment_ids()` /
    /// `all_segments_with_ids()`. `pub(super)` so the scheduler IPC in
    /// the sibling `world::drone_coord` module reaches it (the
    /// established `world`-module field convention).
    pub(super) segment_spatial: BTreeMap<SegmentId, Mutex<SegmentSpatialState>>,
    pub(super) current_tick: Ticks,

    /// Global output stack size configuration.
    ///
    /// Controls how many items are batched into a single stack when buffers
    /// and storages emit items onto belts. Individual entities can override
    /// this via a local `output_stack_size_override`.
    ///
    /// Owned directly by Universe. The sequential path passes `&self.stack_size_config`,
    /// the parallel path clones it into `Arc<StackSizeConfig>` for thread-safe sharing.
    stack_size_config: StackSizeConfig,

    /// Registry of slot limit configurations for storage tiers.
    ///
    /// Storages reference configs by `SlotLimitConfigId`. Multiple storages
    /// can share the same config (same tier). Modifying a config in the
    /// registry is instantly visible to all storages using that ID.
    slot_limit_registry: SlotLimitConfigRegistry,

    /// Registry of transport cost configurations for drone networks.
    ///
    /// Drone networks reference configs by `TransportCostConfigId`. Multiple
    /// networks can share the same config. Modifying a config in the registry
    /// is immediately visible to all networks using that ID on their next
    /// scheduling cycle.
    transport_cost_registry: TransportCostConfigRegistry,

    /// Accumulated research points across all segments and ticks.
    /// Merged from segment-local counters after each tick.
    /// Game code drains this via `drain_research()`.
    research_accumulator: DenseMap<ResearchTypeId, u64>,

    /// Per-research-type caps. When accumulated >= cap, factories producing
    /// that type are treated as output-blocked until the cap is raised or
    /// accumulated research is drained.
    research_caps: DenseMap<ResearchTypeId, u64>,

    /// Bitmap of blocked research type IDs (avoids per-tick allocation).
    /// 256 bits covers the full `ResearchTypeId` (u8) range.
    research_blocked_bitmap: PackedBitmap,

    /// Thread pool for parallel execution.
    ///
    /// Stored as a trait object so callers may inject their own pool (see
    /// [`Universe::new_with_pool`]) — e.g. a rayon-backed adapter that
    /// reuses the game engine's threads. The default backend is
    /// [`ThreadPool`], a per-worker-queue pool that preserves
    /// segment→thread affinity across ticks.
    pub(super) pool: Arc<dyn SimulationPool>,

    /// `true` when this universe is a client-side mirror of an
    /// authoritative server universe. Set at construction by
    /// [`Universe::new_client`] (and the `_with_*` variants) and never
    /// changes for the lifetime of the universe. Server-mode universes
    /// (the default) leave this `false`.
    ///
    /// When set, [`Universe::run`] skips
    /// [`Universe::run_drone_networks_with_pending`] — the drone
    /// scheduler is server-authoritative under the Phase 1.5 design
    /// (see `docs/claude/drone-subsystem.md` §2). Clients receive
    /// per-tick `FlightInfo` + self-contained `CancelOp` payloads on
    /// the wire and apply them through
    /// [`Universe::enqueue_flight_events`] +
    /// [`Universe::queue_cancel`] before
    /// `Universe::run` is called; the scheduler being a no-op on
    /// the client is what makes the wire-applied state and the
    /// server-locally-emitted state byte-identical at the next sync
    /// barrier.
    ///
    /// See `Universe::run` for the call-time gating; the segment-side
    /// pre-phase, parallel ticks, segment post-phase (demand
    /// generation, capacity broadcast), and end-of-tick
    /// `swap_buffers` are all unaffected by the flag — they run
    /// identically on server and client to preserve the
    /// `state_hash()` determinism contract.
    pub(super) is_client_mirror: bool,

    /// Single-tick buffer of mutation-driven `DemandExpired` entries
    /// awaiting emission. Populated outside the scheduler — most
    /// commonly by `apply_commit_side_effects` when a station
    /// removal cleans up the network — and drained at the end of
    /// [`Universe::run_phase2`] into `NetworkOutputs.demand_expirations`
    /// so the existing per-tick channel ships them alongside the
    /// scheduler's age-based expiries. The wire-emit phase then
    /// filters per client and `sync_drone_queues` pushes them into
    /// the demander's `incoming_demand_expirations` queue, releasing
    /// the slot reservation symmetrically on server and client.
    ///
    /// **Never serialized.** Snapshots and wire `UniverseContext`
    /// payloads do not carry this field; [`Universe::snapshot`] and
    /// [`Universe::universe_context_snapshot`] panic if the buffer
    /// is non-empty at capture time. Embedders driving mutation
    /// apply directly (outside `factory-server`'s tick pipeline)
    /// must call [`Universe::run`] after any apply that may have
    /// emitted cleanup entries before capturing a snapshot.
    pending_drone_demand_expirations: Vec<CancelOp>,

    /// Generic structural-event log (factory-spatial Step 5c-i-b, the
    /// deferred `StructuralEventLog` seam). Each `commit_segment_batch`
    /// hand-off (the single `apply_commit_side_effects` site) appends
    /// the commit's `CommitResult.structural_removals` here instead of
    /// consuming them inline; the driver ([`Universe::run`] in 5c-i,
    /// the external `SpatialSim` in 5c-ii) drains + consumes the log
    /// once per tick at tick-start, before `collect_pending_from_segments`.
    /// Byte-identical to per-commit consume: every commit is a
    /// between-tick mutation-ingress (no `commit_segment_batch`
    /// reachable from the closed tick — verified), nothing in the
    /// window observes a prior entry's consume side-effects, the
    /// cleanup stamps are tick-invariant, and the FIFO order matches
    /// the per-commit order (`step5c-design` §3.4 P0–P3). Generic
    /// two-lane seam vocab only (`StructuralEvent`/`DroneNetworkId`) —
    /// no spatial type, no moving state — so it STAYS `factory-core`.
    structural_log: Vec<(StructuralEvent, DroneNetworkId)>,

    /// Phase 1.6 wire-propagation budget for drone-flight events,
    /// in ticks. The scheduler stamps `dispatch_tick = T_decide +
    /// drone_apply_delay` on every emitted [`FlightInfo`]; clients
    /// schedule the per-segment events at that tick so the wire
    /// payload has time to land before the per-segment pre-phase
    /// drains it.
    ///
    /// Floor: 1. With 0 the event would target the same tick the
    /// scheduler runs on, but the server's segment pre-phase
    /// drained the queue earlier in that very tick — so the event
    /// would be stranded. Server-side ingest enforces this floor on
    /// every set; tests can opt for the minimum directly.
    ///
    /// Default: 1 — the right value for listen-host (shared
    /// universe, no wire propagation). Multi-client dedicated
    /// servers should set this to at least the worst-case one-way
    /// network latency in ticks.
    drone_apply_delay: Ticks,

    /// Phase 1.6 — pending [`DemandExpired`] applies, keyed by the
    /// `apply_at_tick` the server stamped them with. Drained at the
    /// start of each tick's segment pre-phase, before any per-flight
    /// drone events fire, so cancellations always sweep stale
    /// queued events ahead of would-be-stale state mutations.
    ///
    /// Each entry's `demander_segment` field is the segment whose
    /// `pending_request` reservation gets released (always carried
    /// so the [`FlightDisposition::AgedOut`] case — which has no
    /// flight — has a target without a flight-registry lookup).
    ///
    /// On the server, populated by `sync_drone_queues` for every
    /// scheduler-emitted or mutation-driven cancellation. On the
    /// client, populated by the wire-ingest path. Both sides apply
    /// at the same `apply_at_tick` — this is the lockstep
    /// determinism contract for cancellations.
    pending_demand_expired_applies: BTreeMap<Ticks, Vec<CancelOp>>,

    /// Phase 1.6 render-only registry of currently active flights.
    ///
    /// Populated on receipt of a [`FlightInfo`] (server-local emit
    /// path AND client wire-ingest path use the same entry-points,
    /// so the registry shape matches across roles), and mutated
    /// through the [`DemandExpired`] apply path. Read by renderers
    /// to draw drones in-flight; the per-segment apply queue is
    /// authoritative for the simulation state itself.
    ///
    /// Keyed by `(network_id, flight_id)` because [`FlightId`] is
    /// network-local in this codebase (see
    /// [`crate::drone::flight::FlightArrays`]). The composite key
    /// keeps server and client lookups symmetric.
    ///
    /// Universe itself isn't `Archive`-derived ([`UniverseSnapshot`]
    /// is the rkyv container); this field is simply omitted from the
    /// snapshot (and therefore from every per-world `state_hash`) to
    /// keep render-only state out of the determinism oracle. The
    /// on-the-wire source of truth is the [`FlightInfo`] /
    /// [`DemandExpired`] stream itself, so post-resync mirrors
    /// converge as the next tick's broadcasts repopulate the entries
    /// that are still in flight.
    ///
    /// [`UniverseSnapshot`]: super::snapshot::UniverseSnapshot
    active_flights: BTreeMap<(DroneNetworkId, FlightId), ActiveFlight>,
}

impl Universe {
    /// Creates a new universe with the specified number of worker threads.
    ///
    /// Uses the default [`ThreadPool`] backend. Callers who want to share
    /// their own threadpool with the simulation (e.g. a game engine's task
    /// pool) should use [`Universe::new_with_pool`] instead.
    ///
    /// # Arguments
    /// * `thread_count` - Number of worker threads. 0 = auto-detect.
    pub fn new_with_threads(thread_count: usize) -> Self {
        let effective_count = if thread_count == 0 {
            std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(1)
        } else {
            thread_count
        };

        Self::new_with_pool(Arc::new(ThreadPool::new(effective_count)))
    }

    /// Creates a new universe backed by a caller-supplied pool.
    ///
    /// Any pool that implements [`SimulationPool`] works — the default
    /// [`ThreadPool`] backend, a rayon-backed adapter, or a custom pool
    /// from the embedder. The pool's worker count is read exactly once
    /// at construction; callers are responsible for keeping it stable
    /// for the lifetime of the `Universe`.
    pub fn new_with_pool(pool: Arc<dyn SimulationPool>) -> Self {
        Self::new_with_pool_and_mode(pool, false)
    }

    /// Internal constructor: builds a universe with the given pool and
    /// `is_client_mirror` flag. The public entry points
    /// ([`Self::new_with_pool`], [`Self::new_client_with_pool`])
    /// dispatch through this helper so the `Self { ... }` initializer
    /// stays in one place.
    fn new_with_pool_and_mode(pool: Arc<dyn SimulationPool>, is_client_mirror: bool) -> Self {
        Self {
            worlds: DenseMap::new(),
            segment_to_world: BTreeMap::new(),
            next_segment: 0,
            drone_networks: DenseMap::new(),
            drone_network_generations: Vec::new(),
            network_config_ids: DenseMap::new(),
            segment_spatial: BTreeMap::new(),
            current_tick: 0,
            stack_size_config: StackSizeConfig::default(),
            slot_limit_registry: SlotLimitConfigRegistry::with_unlimited().0,
            transport_cost_registry: TransportCostConfigRegistry::new(),
            research_accumulator: DenseMap::new(),
            research_caps: DenseMap::new(),
            research_blocked_bitmap: PackedBitmap::new(256),
            pool,
            is_client_mirror,
            pending_drone_demand_expirations: Vec::new(),
            structural_log: Vec::new(),
            active_flights: BTreeMap::new(),
            drone_apply_delay: 1,
            pending_demand_expired_applies: BTreeMap::new(),
        }
    }

    /// Creates a new universe with auto-detected parallelism.
    pub fn new() -> Self {
        Self::new_with_threads(0)
    }

    /// Creates a new universe with sequential execution (single-threaded pool).
    pub fn new_sequential() -> Self {
        Self::new_with_threads(1)
    }

    /// Creates a new client-mirror universe with auto-detected parallelism.
    ///
    /// Sets [`Self::is_client_mirror`], so [`Self::run`] does not advance
    /// drone-network scheduler state. Embedders calling this constructor
    /// are responsible for receiving authoritative per-tick drone outputs
    /// from a server-mode universe and applying them through the
    /// `Universe::ingest_*` siblings before each tick — see
    /// `docs/claude/drone-subsystem.md` §5a for the apply ordering
    /// contract.
    pub fn new_client() -> Self {
        Self::new_client_with_threads(0)
    }

    /// Creates a client-mirror universe with the specified worker
    /// thread count. Mirrors [`Self::new_with_threads`] for the
    /// client-mode flag.
    pub fn new_client_with_threads(thread_count: usize) -> Self {
        let effective_count = if thread_count == 0 {
            std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(1)
        } else {
            thread_count
        };
        Self::new_client_with_pool(Arc::new(ThreadPool::new(effective_count)))
    }

    /// Creates a client-mirror universe backed by a caller-supplied
    /// pool. Mirrors [`Self::new_with_pool`] for the client-mode flag.
    pub fn new_client_with_pool(pool: Arc<dyn SimulationPool>) -> Self {
        Self::new_with_pool_and_mode(pool, true)
    }

    /// Returns `true` if this universe is a client-side mirror (no
    /// drone-network scheduler advance — see [`Self::is_client_mirror`]).
    pub fn is_client_mirror(&self) -> bool {
        self.is_client_mirror
    }

    /// Returns whether parallel execution is enabled (more than 1 worker).
    pub fn is_parallel(&self) -> bool {
        self.pool.worker_count() > 1
    }

    /// Returns the number of worker threads.
    pub fn thread_count(&self) -> usize {
        self.pool.worker_count()
    }

    // =========================================================================
    // World management
    // =========================================================================

    /// Iterates all world IDs in insertion order.
    ///
    /// Prefer this to [`Universe::worlds_iter`] when you only need the IDs,
    /// not `(WorldId, &World)` pairs.
    pub fn worlds(&self) -> impl Iterator<Item = WorldId> + '_ {
        self.worlds.iter().map(|(id, _)| id)
    }

    /// Returns the number of worlds in the universe. A freshly-constructed
    /// universe has zero worlds; allocate them via [`Universe::add_world`].
    pub fn world_count(&self) -> usize {
        self.worlds.len()
    }

    /// Creates a new world at the given position and returns its ID.
    /// Worlds cannot move once created.
    pub fn add_world(&mut self, coords: WorldCoords) -> WorldId {
        self.worlds
            .allocate_with(|id| World::new_with_coords(id, coords))
    }

    /// Ensures a world exists at the given `WorldId`, creating an empty
    /// placeholder world at `coords` if it does not. No-op if the world is
    /// already present (the existing coords are preserved).
    ///
    /// Used by `factory-client` to mirror `ServerWelcome.assigned_worlds`
    /// into the local universe before the authoritative `UniverseSnapshot`
    /// arrives. The snapshot replaces the entire universe on receipt, so
    /// placeholder coords are throwaway.
    pub fn ensure_world(&mut self, world_id: WorldId, coords: WorldCoords) {
        if self.worlds.contains_key(world_id) {
            return;
        }
        self.worlds
            .insert(world_id, World::new_with_coords(world_id, coords));
    }

    /// Drops a world from the local universe data without firing any
    /// cascade. This is the "cache drop" primitive: the world the local
    /// universe was mirroring may still exist on the authoritative side
    /// (the server keeps the world ticking for any other subscribed
    /// client). For actual destructive world removal — which cascades
    /// through every station to cancel in-flight drones — use the
    /// `UniverseOp::RemoveWorld` universe-tier mutation (defined in
    /// `factory-protocol`), whose apply path runs the cascade and
    /// *then* calls this primitive.
    ///
    /// Removes:
    /// - `worlds[world_id]` (the [`World`] struct and all owned
    ///   segments).
    /// - `segment_to_world` entries for every segment in the removed
    ///   world.
    ///
    /// Does NOT touch:
    /// - `drone_networks` (universe-scoped; some networks may still
    ///   serve stations in remaining worlds).
    /// - `active_flights` (render-only registry; entries that
    ///   reference the dropped world's segments are left intact and
    ///   become dangling — readers must no-op gracefully on missing
    ///   segment lookups).
    /// - `pending_demand_expired_applies` /
    ///   `pending_drone_demand_expirations` (universe-scoped apply
    ///   queues; entries targeting the dropped world's segments are
    ///   left intact and become graceful no-ops on apply via
    ///   `segment_arc(...)?` guards downstream).
    ///
    /// Returns the IDs of removed segments so callers can do their own
    /// downstream bookkeeping (the universe-mutation apply path uses
    /// this for the `UniverseOp::RemoveWorld` cascade; the client-side
    /// `NetworkedClient::on_world_removed` uses it to scrub services).
    /// Returns `None` if the world isn't present (idempotent — client
    /// may receive a `RemoveWorld` apply for a world it never
    /// subscribed to).
    pub fn remove_world_cache(&mut self, world_id: WorldId) -> Option<RemovedWorldCache> {
        let world = self.worlds.remove(world_id)?;
        let segments: Vec<SegmentId> = world.segment_ids_cache.iter().copied().collect();
        for seg in &segments {
            self.segment_to_world.remove(seg);
            // Drop the scheduler-facing spatial entry in lockstep
            // (factory-spatial Step 5a-i, Blocker B).
            self.segment_spatial.remove(seg);
        }
        Some(RemovedWorldCache { world_id, segments })
    }

    /// Returns a reference to a world by ID.
    ///
    /// Crate-private escape hatch into the raw [`World`]; external callers
    /// should use [`Universe::world`] (returns a [`WorldRef`]) instead.
    pub(crate) fn world_data(&self, id: WorldId) -> Option<&World> {
        self.worlds.get(id)
    }

    /// Returns a mutable reference to a world by ID.
    ///
    /// Crate-private escape hatch into the raw [`World`]; external callers
    /// should use [`Universe::world_mut`] (returns a [`WorldMut`]) instead.
    pub(crate) fn world_data_mut(&mut self, id: WorldId) -> Option<&mut World> {
        self.worlds.get_mut(id)
    }

    /// Iterates `(WorldId, &World)` over every world in insertion order.
    pub fn worlds_iter(&self) -> impl Iterator<Item = (WorldId, &World)> {
        self.worlds.iter()
    }

    // =========================================================================
    // Segment access (transparent across worlds via reverse index)
    // =========================================================================

    /// Looks up which world owns a segment.
    pub fn world_for_segment(&self, id: SegmentId) -> Option<WorldId> {
        self.segment_to_world.get(&id).copied()
    }

    /// Adds a segment to the specified world with an auto-generated ID.
    pub fn add_segment(
        &mut self,
        world_id: WorldId,
        segment: Segment,
    ) -> Result<SegmentId, AddSegmentError> {
        let id = SegmentId::new(self.next_segment as u16, 0);
        self.next_segment += 1;
        self.insert_segment_internal(world_id, id, segment)?;
        Ok(id)
    }

    /// Inserts a segment with a specific ID into the specified world.
    pub fn insert_segment(
        &mut self,
        world_id: WorldId,
        id: SegmentId,
        segment: Segment,
    ) -> Result<(), AddSegmentError> {
        // Check across ALL worlds for duplicate
        if self.segment_to_world.contains_key(&id) {
            return Err(AddSegmentError::DuplicateId(id));
        }
        // Update next_segment to avoid future collisions
        self.next_segment = self.next_segment.max(id.idx() + 1);
        self.insert_segment_internal(world_id, id, segment)
    }

    /// Internal helper to insert a segment (shared by add/insert methods).
    fn insert_segment_internal(
        &mut self,
        world_id: WorldId,
        id: SegmentId,
        mut segment: Segment,
    ) -> Result<(), AddSegmentError> {
        // Capture the construction-time `SegmentId` *before* `set_id`
        // overwrites it. The legacy `Segment::with_id` ctor seeded the
        // drone-queues request-ID counter with this construction id —
        // NOT the final registered id; `set_id` does not re-seed
        // (segment.rs) — so the relocated seed below (factory-spatial
        // Step 5a-i, Blocker B) must use this same value to stay
        // byte-identical. The request-ID counter feeds `pending_requests`
        // / scheduler ordering, so a different seed would diverge
        // `wake_traj`.
        let construction_seg_id = segment.id();
        // Ensure the segment's internal ID matches the map key
        segment.set_id(id);

        // Collect power node attachments BEFORE inserting.
        // We use index-only factory IDs (generation 0) since these factories are freshly created.
        let mut to_attach = Vec::new();
        for i in 0..segment.factory_arrays().len() {
            // Use generation 0 since factories are created with generation 0
            let factory_id = FactoryId::new(i as u16);
            if let Some(config) = segment.factory_arrays().config(factory_id) {
                // If factory uses power_node_id, collect for attachment
                // Only attach if factory participates in power (consumes or produces)
                if let Some(node_id) = config.power_node_id {
                    debug_assert!(
                        config.power_role.participates(),
                        "Factory {} has power_node_id but doesn't consume or produce power",
                        i
                    );
                    if config.power_role.participates() {
                        to_attach.push((i, node_id));
                    }
                }
                // Factories without power_node_id don't participate in the power
                // node graph. Their network_id (if any) is set directly for
                // segment-level tests that bypass Universe.
            }
        }

        // For factories using power_node_id (that participate in power network):
        // 1. Verify power nodes exist
        // 2. Set network_id directly on segment (before inserting, while we have mutable access)
        // 3. Register theoretical consumption/production in the network for stats reporting
        {
            let w = self.worlds.get(world_id).expect("world not found");
            for (idx, node_id) in &to_attach {
                let Some(_) = w.power_node_graph.network_for_node(*node_id) else {
                    return Err(AddSegmentError::PowerNodeNotFound {
                        factory_id: FactoryId::new(*idx as u16),
                        power_node_id: *node_id,
                    });
                };
            }
        }

        // Set network_id and register capacity (mutable access to world)
        {
            let w = self.worlds.get_mut(world_id).expect("world not found");
            for (idx, node_id) in &to_attach {
                let network_id = w.power_node_graph.network_for_node(*node_id).unwrap();
                let factory_id = FactoryId::new(*idx as u16);
                segment.set_factory_network(factory_id, Some(network_id));

                if let Some(config) = segment.factory_arrays().config(factory_id)
                    && let Some(net) = w.power_networks.get_mut(network_id)
                {
                    match config.power_role {
                        PowerRole::Consumer { power } => net.register_consumer(power),
                        PowerRole::Producer { power } => net.register_fuel_generator(power),
                        PowerRole::None => {}
                    }
                }
            }
        }

        // Insert segment into the target world
        let w = self.worlds.get_mut(world_id).expect("world not found");
        w.segments.insert(id, Arc::new(Mutex::new(segment)));
        w.segment_ids_cache.insert(id);
        // Update reverse index
        self.segment_to_world.insert(id, world_id);

        // Create the segment's scheduler-facing spatial state, keyed by
        // the final registered `id`, in lockstep with `w.segments` /
        // `segment_to_world` (factory-spatial Step 5a-i, Blocker B).
        // The drone-queues request-ID counter is seeded with the
        // **construction-time** SegmentId so the seeded value is
        // byte-identical to the legacy `Segment::with_id` ctor seed.
        // `w`'s borrow ended after the inserts above (NLL); the
        // power-attach loop below re-fetches it.
        let mut spatial = SegmentSpatialState::new();
        spatial
            .drone_queues_mut()
            .seed_request_id_counter(construction_seg_id);
        self.segment_spatial.insert(id, Mutex::new(spatial));

        // Register factories in power node graph (for later detach/query operations)
        // Use FactoryRef for O(1) segment lookup when syncing power network changes
        let w = self.worlds.get_mut(world_id).expect("world not found");
        for (idx, node_id) in to_attach {
            let factory_ref = FactoryRef::new(id, FactoryId::new(idx as u16));
            let _ = w
                .power_node_graph
                .attach_entity(PoweredEntityId::Factory(factory_ref), node_id);
        }

        Ok(())
    }

    /// Returns an Arc to a segment for locking (searches across all worlds).
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        let world_id = self.segment_to_world.get(&id)?;
        self.worlds.get(*world_id)?.segments.get(&id).cloned()
    }

    /// Returns the per-segment scheduler-facing spatial state for
    /// locking, or `None` if no segment with `id` is registered.
    ///
    /// Parallel to [`Self::segment`] (which exposes the segment's
    /// `Arc<Mutex<Segment>>`): `SegmentSpatialState` relocated off
    /// `Segment` into `Universe.segment_spatial` in factory-spatial
    /// Step 5a-i (Blocker B), so callers that previously did
    /// `universe.segment(id)?.lock()?.spatial_state()` now do
    /// `universe.segment_spatial(id)?.lock()?`.
    pub fn segment_spatial(&self, id: SegmentId) -> Option<&Mutex<SegmentSpatialState>> {
        debug_assert!(
            self.pending_drone_demand_expirations.is_empty() && self.structural_log.is_empty(),
            "Universe::segment_spatial(id) raw-accessor read mid-tick — \
             mutation apply populated the drone-cleanup buffer / structural \
             log but `run()` has not yet drained + consumed it; a lock here \
             would observe pre-consume `pending_requests` for a removed \
             station (factory-spatial Step 5c-i-b — see `Universe::snapshot`'s \
             guard). Production reaches `segment_spatial` via direct field \
             access inside `run()` strictly after the tick-start \
             `consume_structural_log` drain; this `pub` accessor is \
             inspection-only and must observe between-tick state — call \
             `run()` first. `debug_assert` (not `assert`): unlike the \
             serialized capture surfaces (`snapshot` / `spatial_snapshot` / \
             `*_context` / `segment_spatial_touching_world`) this raw \
             accessor never feeds `state_hash`/save/wire, so it is not a \
             byte-identity surface — the check is a debug-time contract \
             tripwire, not a release guard."
        );
        self.segment_spatial.get(&id)
    }

    /// Returns the total number of segments across all worlds.
    pub fn segment_count(&self) -> usize {
        self.worlds.iter().map(|(_, w)| w.segments.len()).sum()
    }

    /// Returns a reference to the segment arc (without cloning). Internal use.
    pub(super) fn segment_arc(&self, id: SegmentId) -> Option<&Arc<Mutex<Segment>>> {
        let world_id = self.segment_to_world.get(&id)?;
        self.worlds.get(*world_id)?.segments.get(&id)
    }

    /// Returns an iterator over all segment IDs across all worlds.
    pub fn segment_ids(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.worlds
            .iter()
            .flat_map(|(_, w)| w.segment_ids_cache.iter().copied())
    }

    /// Returns an iterator over all segment arcs across all worlds.
    pub(super) fn all_segment_arcs(&self) -> impl Iterator<Item = &Arc<Mutex<Segment>>> {
        self.worlds.iter().flat_map(|(_, w)| w.segments.values())
    }

    /// Returns an iterator over `(SegmentId, &Arc<Mutex<Segment>>)` pairs across all worlds.
    pub fn all_segments_with_ids(&self) -> impl Iterator<Item = (SegmentId, &Arc<Mutex<Segment>>)> {
        self.worlds
            .iter()
            .flat_map(|(_, w)| w.segments.iter().map(|(&id, arc)| (id, arc)))
    }

    /// Returns true if a segment with this ID exists.
    pub fn has_segment(&self, id: SegmentId) -> bool {
        self.segment_to_world.contains_key(&id)
    }

    // =========================================================================
    // Power API forwarding (universe-scoped lookups; per-world mutation is
    // reached through `world(id)` / `world_mut(id)`)
    // =========================================================================

    /// Returns network statistics for a power network.
    pub fn network_stats(&self, network: PowerNetworkRef) -> Option<NetworkStats> {
        self.world_data(network.world)?.network_stats(network.local)
    }

    /// Returns the network containing the given power node, preserving the world.
    pub fn network_for_node(&self, node: PowerNodeRef) -> Option<PowerNetworkRef> {
        self.world_data(node.world)?
            .network_for_node(node.local)
            .map(|local| PowerNetworkRef::new(node.world, local))
    }

    /// Returns per-network satisfaction values for the specified world.
    pub fn collect_network_satisfactions(&self, world: WorldId) -> Vec<u64> {
        self.world_data(world)
            .expect("world not found")
            .collect_network_satisfactions()
    }

    // =========================================================================
    // Factory Query Methods
    // =========================================================================

    /// Returns per-buffer information for a factory's input and output connections.
    ///
    /// Each slot includes the item filter, current contents, and capacity.
    /// Convenience method that handles segment locking internally.
    /// Returns `None` if the segment or factory doesn't exist.
    pub fn factory_buffer_info(&self, factory: FactoryRef) -> Option<FactoryBufferInfo> {
        self.segment(factory.segment)?
            .lock()
            .ok()?
            .factory_buffer_info(factory.local, &self.slot_limit_registry)
    }

    /// Returns per-buffer information for a factory's fluid inputs and outputs.
    ///
    /// Each slot includes the fluid type, current level, capacity, volume per cycle,
    /// and attached network ID. Returns `None` if the segment or factory doesn't exist.
    pub fn factory_fluid_buffer_info(&self, factory: FactoryRef) -> Option<FactoryFluidBufferInfo> {
        self.segment(factory.segment)?
            .lock()
            .ok()?
            .factory_fluid_buffer_info(factory.local)
    }

    /// Returns the power network ID for a factory.
    ///
    /// Returns `None` if the segment/factory doesn't exist or factory is unpowered.
    pub fn factory_power_network(&self, factory: FactoryRef) -> Option<PowerNetworkRef> {
        let world = self.world_for_segment(factory.segment)?;
        let local = self
            .segment(factory.segment)?
            .lock()
            .ok()?
            .factory_power_network(factory.local)?;
        Some(PowerNetworkRef::new(world, local))
    }

    /// Returns the power satisfaction for a factory.
    ///
    /// Returns `None` if segment/factory doesn't exist.
    /// Returns `POWER_SCALE` (100%) for unpowered factories.
    pub fn factory_satisfaction(&self, factory: FactoryRef) -> Option<u64> {
        Some(
            self.segment(factory.segment)?
                .lock()
                .ok()?
                .factory_satisfaction(factory.local),
        )
    }

    /// Returns the current status of a factory.
    ///
    /// Returns `None` if segment/factory doesn't exist.
    pub fn factory_status(&self, factory: FactoryRef) -> Option<FactoryStatus> {
        self.segment(factory.segment)?
            .lock()
            .ok()?
            .factory_status(factory.local, &self.slot_limit_registry)
    }

    /// Returns network stats for a factory's power network.
    ///
    /// Convenience method that navigates from factory to its network and returns stats.
    /// Returns `None` if segment/factory doesn't exist, factory is unpowered,
    /// or network doesn't exist.
    pub fn factory_network_stats(&self, factory: FactoryRef) -> Option<NetworkStats> {
        let network_id = self.factory_power_network(factory)?;
        self.network_stats(network_id)
    }

    /// Returns the actual joules delivered per tick to a factory.
    ///
    /// This differs from satisfaction: satisfaction is a ratio (0-1024),
    /// while power delivered is the absolute energy amount.
    /// Returns 0 for unpowered factories or if the segment doesn't exist.
    pub fn factory_power_delivered(&self, factory: FactoryRef) -> Option<u64> {
        Some(
            self.segment(factory.segment)?
                .lock()
                .ok()?
                .factory_power_delivered(factory.local),
        )
    }

    /// Returns the number of factories in a segment.
    pub fn factory_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segment(segment)?
                .lock()
                .expect("segment lock poisoned")
                .factory_count(),
        )
    }

    /// Returns the number of alive belts in a segment.
    pub fn belt_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segment(segment)?
                .lock()
                .expect("segment lock poisoned")
                .belt_count(),
        )
    }

    /// Returns the number of storages in a segment.
    pub fn storage_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segment(segment)?
                .lock()
                .expect("segment lock poisoned")
                .storage_count(),
        )
    }

    /// Returns the number of alive routers in a segment.
    pub fn router_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segment(segment)?
                .lock()
                .expect("segment lock poisoned")
                .router_count(),
        )
    }

    // =========================================================================
    // Router Query Methods
    // =========================================================================

    /// Returns connection topology info for a router.
    ///
    /// Returns `None` if the segment or router doesn't exist.
    pub fn router_info(&self, router: RouterRef) -> Option<RouterInfo> {
        self.segment(router.segment)?
            .lock()
            .ok()?
            .router_info(router.local)
    }

    // =========================================================================
    // Storage Query & Manipulation
    // =========================================================================

    /// Returns the total item count in a storage.
    ///
    /// Convenience method to avoid verbose lock chains in tests.
    pub fn storage_item_count(&self, storage: StorageRef) -> Option<u32> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_arrays()
            .get(storage.local)
            .map(|s| s.total_item_count())
    }

    /// Returns the item count for a specific type in a storage.
    ///
    /// Convenience method to avoid verbose lock chains in tests.
    pub fn storage_item_count_by_type(
        &self,
        storage: StorageRef,
        item_type: ItemType,
    ) -> Option<u32> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_arrays()
            .get(storage.local)
            .map(|s| s.item_count(item_type))
    }

    /// Returns full storage state including raw slot contents.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_info(&self, storage: StorageRef) -> Option<ObservedStorageState> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_info(storage.local)
    }

    /// Returns the current sidecar generation for a storage slot, or
    /// `None` if the segment or slot doesn't exist. Public read accessor
    /// for tests and for callers that need to stamp a wire ref.
    pub fn storage_generation(&self, r: StorageRef) -> Option<u16> {
        let seg_arc = self.segment(r.segment)?;
        let segment = seg_arc.lock().ok()?;
        segment.storage_arrays().generation(r.local.idx())
    }

    /// Validates an external `StorageRef` against the server's current
    /// per-slot generation sidecar (#77).
    ///
    /// Returns `Ok(())` when the claimed generation matches the server's
    /// current value for the slot. Returns `StaleRefError::Mismatch` when
    /// the slot is still occupied but the generation differs, and
    /// `StaleRefError::NotFound` when the segment is missing, the slot is
    /// out of range, or the slot is currently tombstoned (freed without
    /// reuse).
    pub(super) fn validate_storage_ref(
        &self,
        r: StorageRef,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<StorageRef>> {
        use super::ref_validation::{StaleRefError, check_tombstoned_generation};
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(segment.storage_arrays(), r, r.local, claimed_generation)
    }

    /// Validates an external `ConnectionBufferRef` against the per-slot
    /// generation sidecar in the segment's `ConnectionBufferArrays` (#78).
    ///
    /// Returns `NotFound` when the segment is missing, the slot is out of
    /// range, or the slot has been tombstoned (freed without reuse).
    /// Returns `Mismatch` when the slot is alive but the caller's claimed
    /// generation does not match the server's current sidecar value.
    //
    // Test-only consumer today — clients address connection buffers
    // through belt/router refs, not directly. Gate comes off when a wire
    // op carries a `ConnectionBufferRef` with claimed generation.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn validate_connection_buffer_ref(
        &self,
        r: ConnectionBufferRef,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<ConnectionBufferRef>> {
        use super::ref_validation::{StaleRefError, check_tombstoned_generation};
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(segment.connection_buffers(), r, r.local, claimed_generation)
    }

    /// Validates an external `RouterRef` against the per-slot generation
    /// sidecar in the segment's `RouterArrays` (#79).
    ///
    /// Returns `NotFound` when the segment is missing, the slot is out of
    /// range, or the slot has been tombstoned (freed without reuse).
    /// Returns `Mismatch` when the slot is alive but the caller's claimed
    /// generation does not match the server's current sidecar value.
    pub(super) fn validate_router_ref(
        &self,
        r: RouterRef,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<RouterRef>> {
        use super::ref_validation::{StaleRefError, check_tombstoned_generation};
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(segment.router_arrays(), r, r.local, claimed_generation)
    }

    /// Validates an external `BeltRef` against the per-slot generation
    /// sidecar in the segment's `BeltSleepArrays` (#80).
    ///
    /// Returns `NotFound` when the segment is missing, the slot is out of
    /// range, or the slot has been tombstoned (freed without reuse).
    /// Returns `Mismatch` when the slot is alive but the caller's claimed
    /// generation does not match the server's current sidecar value.
    pub(super) fn validate_belt_ref(
        &self,
        r: BeltRef,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<BeltRef>> {
        use super::ref_validation::{StaleRefError, check_tombstoned_generation};
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(segment.belt_sleep_arrays(), r, r.local, claimed_generation)
    }

    /// Validates an external `FactoryRef` against the per-slot generation
    /// sidecar in the segment's `FactoryArrays` (#81).
    ///
    /// Returns `NotFound` when the segment is missing, the slot is out of
    /// range, or the slot has been tombstoned (freed without reuse).
    /// Returns `Mismatch` when the slot is alive but the caller's claimed
    /// generation does not match the server's current sidecar value.
    pub(super) fn validate_factory_ref(
        &self,
        r: FactoryRef,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<FactoryRef>> {
        use super::ref_validation::{StaleRefError, check_tombstoned_generation};
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(segment.factory_arrays(), r, r.local, claimed_generation)
    }

    /// Validates an external `PowerConsumerRef` against the server's
    /// current per-slot generation sidecar inside `StationPowerBuffers`
    /// (#82).
    ///
    /// See [`Self::validate_factory_ref`] for the general shape and error
    /// semantics. Clients today address stations via `StationRef`, not via
    /// direct power-buffer slot handles, so wire callers of this validate
    /// are limited to internal cross-segment lookups.
    //
    // Test-only consumer today — see comment on `validate_connection_buffer_ref`
    // for the same shape of "addressed via parent ref" rationale.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn validate_power_consumer_ref(
        &self,
        r: PowerConsumerRef,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<PowerConsumerRef>> {
        use super::ref_validation::{StaleRefError, check_tombstoned_generation};
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(segment.power_buffers(), r, r.local, claimed_generation)
    }

    /// Validates an external `StationRef` against the server's current
    /// per-slot generation sidecar inside `SegmentStationArrays` (#83
    /// Part B).
    ///
    /// See [`Self::validate_factory_ref`] for the general shape and error
    /// semantics.
    pub(super) fn validate_station_ref(
        &self,
        r: StationRef,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<StationRef>> {
        use super::ref_validation::{StaleRefError, check_tombstoned_generation};
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(
            segment.port_state().station_arrays(),
            r,
            r.local,
            claimed_generation,
        )
    }

    /// Validates an external `EnergyBufferId` against the per-slot
    /// generation sidecar in `Universe.energy_buffer_arrays` (#83).
    ///
    /// Returns `NotFound` when the slot is out of range or has been
    /// tombstoned (freed without reuse). Returns `Mismatch` when the
    /// slot is alive but the caller's claimed generation does not match
    /// the server's current sidecar value.
    pub(super) fn validate_energy_buffer_ref(
        &self,
        world: WorldId,
        id: EnergyBufferId,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<EnergyBufferId>> {
        use super::ref_validation::check_tombstoned_generation;
        check_tombstoned_generation(
            &self
                .world_data(world)
                .expect("world not found")
                .energy_buffer_arrays,
            id,
            id,
            claimed_generation,
        )
    }

    /// Validates an external `PassiveConsumerId` against the per-slot
    /// generation sidecar in `Universe.passive_consumer_arrays`. See
    /// [`Self::validate_energy_buffer_ref`] for the shape and error
    /// semantics.
    pub(super) fn validate_passive_consumer_ref(
        &self,
        world: WorldId,
        id: PassiveConsumerId,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<PassiveConsumerId>> {
        use super::ref_validation::check_tombstoned_generation;
        check_tombstoned_generation(
            &self
                .world_data(world)
                .expect("world not found")
                .passive_consumer_arrays,
            id,
            id,
            claimed_generation,
        )
    }

    /// Validates an external `ActivePowerBufferId` against the per-slot
    /// generation sidecar in `Universe.active_power_buffer_arrays`. See
    /// [`Self::validate_energy_buffer_ref`] for the shape and error
    /// semantics.
    pub(super) fn validate_active_power_buffer_ref(
        &self,
        world: WorldId,
        id: ActivePowerBufferId,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<ActivePowerBufferId>> {
        use super::ref_validation::check_tombstoned_generation;
        check_tombstoned_generation(
            &self
                .world_data(world)
                .expect("world not found")
                .active_power_buffer_arrays,
            id,
            id,
            claimed_generation,
        )
    }

    /// Validates an external `PassiveGeneratorId` against the per-slot
    /// generation sidecar in `Universe.passive_generator_arrays`. See
    /// [`Self::validate_energy_buffer_ref`] for the shape and error
    /// semantics.
    pub(super) fn validate_passive_generator_ref(
        &self,
        world: WorldId,
        id: PassiveGeneratorId,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<PassiveGeneratorId>> {
        use super::ref_validation::check_tombstoned_generation;
        check_tombstoned_generation(
            &self
                .world_data(world)
                .expect("world not found")
                .passive_generator_arrays,
            id,
            id,
            claimed_generation,
        )
    }

    /// Validates an external `CyclicGeneratorId` against the per-slot
    /// generation sidecar in `Universe.cyclic_generator_arrays`. See
    /// [`Self::validate_energy_buffer_ref`] for the shape and error
    /// semantics.
    //
    // Test-only consumer today — no wire op for cyclic generators yet.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn validate_cyclic_generator_ref(
        &self,
        world: WorldId,
        id: CyclicGeneratorId,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<CyclicGeneratorId>> {
        use super::ref_validation::check_tombstoned_generation;
        check_tombstoned_generation(
            &self
                .world_data(world)
                .expect("world not found")
                .cyclic_generator_arrays,
            id,
            id,
            claimed_generation,
        )
    }

    /// Validates an external `PowerNetworkId` against the per-slot
    /// generation sidecar in `Universe.power_network_generations` (#83
    /// Part B).
    ///
    /// Returns `NotFound` when the slot is out of range or has been
    /// freed (including absorbed merges, where the DenseMap entry is
    /// released back to the free list). Returns `Mismatch` when the
    /// slot is alive but the caller's claimed generation does not match
    /// the server's current sidecar value.
    //
    // Test-only consumer today — wire ops for power networks aren't
    // exposed yet (clients touch power networks indirectly through
    // generator/buffer/consumer ops).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn validate_power_network_ref(
        &self,
        world: WorldId,
        id: PowerNetworkId,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<PowerNetworkId>> {
        use super::ref_validation::check_dense_map_generation;
        let w = self.world_data(world).expect("world not found");
        check_dense_map_generation(
            &w.power_networks,
            &w.power_network_generations,
            id,
            id,
            claimed_generation,
        )
    }

    /// Validates an external `DroneNetworkId` against the per-slot
    /// generation sidecar in `Universe.drone_network_generations` (#83
    /// Part B).
    ///
    /// See [`Self::validate_power_network_ref`] for the general shape. No
    /// remove path exists for drone networks today, so the `Mismatch`
    /// branch is unreachable via normal operation; tests exercise it by
    /// claiming a non-zero generation on a freshly-allocated slot.
    //
    // Test-only consumer today — drone networks don't have wire ops yet.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn validate_drone_network_ref(
        &self,
        id: DroneNetworkId,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<DroneNetworkId>> {
        use super::ref_validation::check_dense_map_generation;
        check_dense_map_generation(
            &self.drone_networks,
            &self.drone_network_generations,
            id,
            id,
            claimed_generation,
        )
    }

    /// Returns the slot limit config ID for a storage.
    pub fn storage_slot_limit_config_id(&self, storage: StorageRef) -> Option<SlotLimitConfigId> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_slot_limit_config_id(storage.local)
    }

    // The 5 storage write op shims (set_slot, take_slot, move_stack,
    // split_stack, push_stacks) were removed in PR4 — callers route
    // through `Universe::commit_segment_batch` with a
    // `SegmentMutationBatch::storage_*(...)` builder. See PR4
    // section in `docs/claude/overlay.md`.

    // -------------------------------------------------------------------------
    // Drone Logistics
    // -------------------------------------------------------------------------

    /// Adds a drone network with the given transport cost config and returns its ID.
    ///
    /// Allocates via `DroneNetAlloc` (post-#83 Part B), which wraps
    /// `DenseMap::allocate` and bumps `drone_network_generations` on slot
    /// reuse. Keeps `network_config_ids` in strict lockstep.
    pub fn add_drone_network_with_config(
        &mut self,
        transport_cost_config_id: TransportCostConfigId,
    ) -> DroneNetworkId {
        let mut alloc = crate::drone::network::DroneNetAlloc::new(
            &mut self.drone_networks,
            &mut self.drone_network_generations,
        );
        let network = DroneNetwork::new(DroneNetworkId(0), transport_cost_config_id);
        let id = alloc.allocate(network);
        self.network_config_ids.insert(id, transport_cost_config_id);
        id
    }

    /// Adds a drone network with a default transport cost config.
    ///
    /// Registers a default `TransportCostConfig` in the registry and creates
    /// a network referencing it. Convenient for tests and simple setups.
    pub fn add_drone_network(&mut self) -> DroneNetworkId {
        let config_id = self
            .transport_cost_registry
            .add(TransportCostConfig::default());
        self.add_drone_network_with_config(config_id)
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.drone_networks.len()
    }

    /// Iterates `(DroneNetworkId, &Arc<Mutex<DroneNetwork>>)` over every
    /// drone network in `DroneNetworkId` order. Iteration order is stable
    /// across thread counts (DenseMap is index-keyed) — required for
    /// determinism when projecting in-flight cargo for client broadcast.
    pub fn drone_networks_iter(
        &self,
    ) -> impl Iterator<Item = (DroneNetworkId, &Arc<Mutex<DroneNetwork>>)> + '_ {
        self.drone_networks.iter()
    }

    // =========================================================================
    // Phase 1.6 — active_flights render registry
    // =========================================================================

    /// Iterates every currently active flight in deterministic
    /// `(network_id, flight_id)` order.
    ///
    /// Render-only; the per-segment apply queue and the
    /// authoritative `flight_arrays` on each network drive simulation
    /// state. See [`ActiveFlight`] for what each entry carries and
    /// [`FlightStatus`] for lifecycle states.
    pub fn active_flights(&self) -> impl Iterator<Item = &ActiveFlight> + '_ {
        self.active_flights.values()
    }

    /// Looks up a single flight by `(network_id, flight_id)`. Returns
    /// `None` when the flight has been auto-cleaned (past `return_tick
    /// + small_margin`) or never existed in this mirror's view.
    pub fn flight(&self, network_id: DroneNetworkId, flight_id: FlightId) -> Option<&ActiveFlight> {
        self.active_flights.get(&(network_id, flight_id))
    }

    /// Inserts (or replaces) an [`ActiveFlight`] entry. Phase 1.6B/C
    /// ingest paths call this on `FlightInfo` receipt; tests may
    /// also use it directly. Returns the previous entry, if any —
    /// duplicate inserts are a server bug, but we leave detection to
    /// the caller (this method is content-addressable, idempotent
    /// for the same `FlightInfo`).
    pub fn upsert_active_flight(&mut self, flight: FlightInfo) -> Option<ActiveFlight> {
        self.active_flights.insert(
            (flight.network_id, flight.flight_id),
            ActiveFlight {
                flight,
                status: FlightStatus::Active,
            },
        )
    }

    /// Updates the lifecycle status of an existing entry. No-op (and
    /// returns `false`) when the entry has already been cleaned up;
    /// the cancellation apply path is idempotent so this is fine.
    pub fn update_flight_status(
        &mut self,
        network_id: DroneNetworkId,
        flight_id: FlightId,
        status: FlightStatus,
    ) -> bool {
        if let Some(entry) = self.active_flights.get_mut(&(network_id, flight_id)) {
            entry.status = status;
            true
        } else {
            false
        }
    }

    /// Removes the named flight from the registry. Used by the
    /// auto-cleanup pass after `return_tick` and by the explicit
    /// remove path in cancellation flows that no longer need to be
    /// drawn.
    pub fn remove_active_flight(
        &mut self,
        network_id: DroneNetworkId,
        flight_id: FlightId,
    ) -> Option<ActiveFlight> {
        self.active_flights.remove(&(network_id, flight_id))
    }

    /// Drops every flight whose effective end-tick is at or before
    /// `current_tick - margin`. Effective end is `return_tick` for
    /// every status except [`FlightStatus::ConvertedReturning`],
    /// which substitutes `new_return_tick`. Margin gives the
    /// renderer a few ticks of grace for the trail to fade.
    pub fn cleanup_completed_flights(&mut self, current_tick: Ticks, margin: Ticks) {
        let cutoff = current_tick.saturating_sub(margin);
        self.active_flights.retain(|_, entry| {
            let end_tick = match entry.status {
                FlightStatus::ConvertedReturning { new_return_tick } => new_return_tick,
                _ => entry.flight.return_tick,
            };
            end_tick > cutoff
        });
    }

    /// Populates per-segment apply queues with the per-flight events
    /// derived from `flight`, and inserts the flight into
    /// [`Self::active_flights`]. Owner segment (`src`) always
    /// receives Dispatch + Return events; cargo Pickup / Delivery
    /// routing and timing are mode-aware via [`FlightDirection`].
    ///
    /// Called from sync_drone_queues on the server and from
    /// `apply_drone_outputs` on clients. Idempotent against
    /// duplicate calls only by virtue of `upsert_active_flight`'s
    /// replace semantics; queue insertions are NOT deduped, so
    /// callers must invoke this exactly once per flight.
    ///
    /// **Event-tick contract.**
    ///
    /// * **Pickup** always fires on the supplier side at
    ///   `dispatch_tick`. This is the supply commitment: the moment
    ///   the network's scheduler picks this supplier for this
    ///   demand, the slot decrements so subsequent capacity
    ///   broadcasts (and the network's supplier cache) reflect the
    ///   reduced inventory and the scheduler can't over-match
    ///   against the same items. For PUSH the drone physically
    ///   leaves the supplier loaded at this tick; for PULL the
    ///   drone hasn't reached the supplier yet — `dispatch_tick`
    ///   here functions as a reservation tick rather than a
    ///   physical pickup tick.
    ///
    /// * **Delivery** fires on the demander side at the tick the
    ///   drone *physically arrives at the demander with cargo*:
    ///   * `Push`: drone-with-cargo arrives at `dst` at
    ///     `dst_arrival_tick`.
    ///   * `Pull`: drone-with-cargo arrives home at `src` at
    ///     `return_tick`. (For PULL, the drone reached the supplier
    ///     at `dst_arrival_tick` — that's when Pickup logically
    ///     materialised — and only then turns around for the
    ///     return leg.)
    ///
    /// The split fixes a long-standing PULL-direction bug where
    /// the demander appeared to receive cargo at one-way travel
    /// time even though the drone was still flying back. Renderers
    /// can now interpolate the drone's position correctly through
    /// the full round trip on PULL flights.
    pub fn enqueue_flight_events(&mut self, flight: &FlightInfo) {
        // Direction selects which endpoint is supplier vs demander.
        // Pickup tick is always `dispatch_tick` (supply commitment).
        // Delivery tick is direction-dependent — see method docs.
        let (supplier_seg, demander_seg, delivery_tick) = match flight.direction {
            FlightDirection::Push => (
                flight.src.segment,
                flight.dst.segment,
                flight.dst_arrival_tick,
            ),
            FlightDirection::Pull => (flight.dst.segment, flight.src.segment, flight.return_tick),
        };

        // Pre-aggregate per-segment events so each distinct segment
        // takes its `Mutex<Segment>` exactly once. Order within a
        // segment is preserved by the insertion order below. Common
        // intra-segment flights (src == dst, or supplier == owner)
        // collapse into a single lock acquisition.
        let mut per_segment: BTreeMap<SegmentId, Vec<(Ticks, EffectKind)>> = BTreeMap::new();
        per_segment.entry(flight.src.segment).or_default().extend([
            (flight.dispatch_tick, EffectKind::Dispatch),
            (flight.return_tick, EffectKind::Return),
        ]);
        per_segment
            .entry(supplier_seg)
            .or_default()
            .push((flight.dispatch_tick, EffectKind::Pickup));
        per_segment
            .entry(demander_seg)
            .or_default()
            .push((delivery_tick, EffectKind::Delivery));

        for (seg_id, events) in per_segment {
            if let Some(seg_arc) = self.segment_arc(seg_id) {
                let mut seg = seg_arc.lock().expect("segment lock poisoned");
                let port_state = seg.port_state_mut();
                for (tick, kind) in events {
                    port_state.enqueue_effect(
                        tick,
                        EnqueuedEffect {
                            correlation: flight.request_id,
                            kind,
                            effect: core_effect_for(kind, flight),
                        },
                    );
                }
            }
        }

        // Render registry.
        self.upsert_active_flight(*flight);
    }

    /// Phase 2 — returns every pending [`CancelOp`] whose apply will
    /// touch `world_id`'s segments. Used by the per-world resync path:
    /// subscribe-driven resync skips `SendUniverseContext` (which
    /// carries the universe-wide map), so the per-world subset rides
    /// `WorldSnapshotBundle` instead.
    ///
    /// An entry "touches" `world_id` when:
    ///   - `demander_segment.world == world_id`, OR
    ///   - the op's emission-composed flight ref has a `src_segment`
    ///     or `dst_segment` belonging to `world_id` (the apply path
    ///     sweeps both endpoints; both clients need the entry).
    ///
    /// factory-spatial Step 5b — derives `touches_via_flight` from the
    /// **self-contained `CancelOp.flight`**, NOT the render-only
    /// `active_flights` registry. This makes the per-world resync
    /// carrier GC-independent: at `drone_apply_delay ≥ 6` a
    /// still-pending op whose flight's render entry was already GC'd
    /// is still routed to the non-demander endpoint world (the
    /// round-4 resolution's delivery half). Byte-identical at delay=1
    /// (the gate + full-gate resync tests): the render entry is live
    /// there, and `CancelFlightRef` was composed from the same
    /// immutable flight rows as that `FlightInfo`, so the derived
    /// world set is identical. AgedOut (`flight == None`) ⇒
    /// `touches_via_flight = false`, exactly as the legacy
    /// `active_flights.get((nid, FlightId::NONE))` (always `None`)
    /// already yielded.
    pub fn pending_demand_expired_applies_touching_world(
        &self,
        world_id: WorldId,
    ) -> Vec<CancelOp> {
        let mut out: Vec<CancelOp> = Vec::new();
        for entries in self.pending_demand_expired_applies.values() {
            for cancel in entries {
                let demander_world = self.segment_to_world.get(&cancel.demander_segment).copied();
                let touches_via_demander = demander_world == Some(world_id);
                let touches_via_flight = cancel.flight.is_some_and(|f| {
                    self.segment_to_world.get(&f.src_segment).copied() == Some(world_id)
                        || self.segment_to_world.get(&f.dst_segment).copied() == Some(world_id)
                });
                if touches_via_demander || touches_via_flight {
                    out.push(*cancel);
                }
            }
        }
        out
    }

    /// Phase 2 / Step 5a-i — extracts the per-segment
    /// `SegmentSpatialState` for every segment routed to `world_id`,
    /// for the per-world resync bundle (`WorldSnapshotBundle.
    /// segment_spatial_touching_world`).
    ///
    /// Built by scanning `segment_to_world` filtered to `world_id` —
    /// **the identical filter and ascending-`SegmentId` order as
    /// `factory_server::build_world_snapshot_bundle`'s `segments`
    /// builder**, so the bundle's `segments` and
    /// `segment_spatial_touching_world` are consistently ordered.
    /// Mirrors [`Self::pending_demand_expired_applies_touching_world`].
    /// Pre-B1 this state rode inside each `Segment` of
    /// `bundle.segments`; B1 split it onto this sibling.
    pub fn segment_spatial_touching_world(
        &self,
        world_id: WorldId,
    ) -> Vec<(SegmentId, SegmentSpatialState)> {
        assert!(
            self.pending_drone_demand_expirations.is_empty() && self.structural_log.is_empty(),
            "Universe::segment_spatial_touching_world called mid-tick — \
             mutation apply populated the drone-cleanup buffer / structural \
             log but `run()` has not yet drained + consumed it. This \
             per-world resync-bundle capture clones `SegmentSpatialState` \
             (incl. `pending_requests`), which the deferred \
             `consume_structural` retains for a removed station \
             (factory-spatial Step 5c-i-b — see `Universe::snapshot`'s \
             guard for the full rationale). Bundles are only valid \
             between ticks; call `run()` before building a resync bundle."
        );
        self.segment_to_world
            .iter()
            .filter(|(_, wid)| **wid == world_id)
            .map(|(id, _)| {
                (
                    *id,
                    self.segment_spatial
                        .get(id)
                        .expect("segment_to_world entry references a live segment_spatial")
                        .lock()
                        .expect("spatial lock poisoned")
                        .clone(),
                )
            })
            .collect()
    }

    /// Phase 1.6 — schedules a self-contained [`CancelOp`] for
    /// application at `op.apply_at_tick` (factory-spatial Step 5b —
    /// was `queue_demand_expired_apply(DemandExpired)`). The demander's
    /// segment + the emission-composed flight ref are carried inside
    /// the op, so no `active_flights` lookup is needed at apply.
    pub fn queue_cancel(&mut self, op: CancelOp) {
        self.pending_demand_expired_applies
            .entry(op.apply_at_tick)
            .or_default()
            .push(op);
    }

    /// Phase 1.6 — drains and applies every queued [`CancelOp`] whose
    /// `apply_at_tick` matches `current_tick`. Called from the segment
    /// pre-phase before any flight events fire, so cancellations
    /// always sweep stale queued events first. Each op is already
    /// self-contained (factory-spatial Step 5b) ⇒ `cancel()` is called
    /// directly, with **no** `active_flights` read.
    pub fn apply_due_demand_expirations(&mut self, current_tick: Ticks) {
        let due = self
            .pending_demand_expired_applies
            .remove(&current_tick)
            .unwrap_or_default();
        for op in due {
            self.cancel(op);
        }
    }

    /// Phase 1.6 — wire-stable / synchronous-test cancellation ingress.
    /// Idempotent against missing flight-registry entries.
    ///
    /// factory-spatial Step 5b: composes the **self-contained**
    /// [`CancelOp`] from the wire-typed [`DemandExpired`] **plus the
    /// caller-installed `active_flights` entry** (the flight ref the
    /// op now carries), then applies the generic cancel lane via
    /// [`Self::cancel`] (which itself never reads `active_flights`).
    /// This is an *ingress-only, synchronous* read — never the
    /// eliminated drain-time post-enqueue read. The server
    /// scheduler/cleanup path composes at emission from `FlightArrays`
    /// ([`crate::drone::DroneNetwork::cleanup_for_removed_station`]);
    /// the wire client receives the already-self-contained op on the
    /// `DroneSegmentOutputs`/resync carriers (the round-4 resolution).
    /// For a synchronous caller that `upsert_active_flight`s then
    /// calls this with no intervening tick / `sync_drone_queues`, the
    /// read returns exactly that entry ⇒ byte-identical to the legacy
    /// `cancel()` step-3 `active_flights` read. AgedOut
    /// (`flight_id == FlightId::NONE`) ⇒ `flight: None` ⇒ step-2
    /// return (identical).
    pub fn apply_demand_expired(&mut self, expired: &DemandExpired) {
        let flight = self
            .active_flights
            .get(&(expired.network_id, expired.flight_id))
            .map(|af| CancelFlightRef {
                src_segment: af.flight.src.segment,
                dst_segment: af.flight.dst.segment,
                src_station: af.flight.src.local,
                transport_mode: af.flight.transport_mode,
            });
        self.cancel(CancelOp {
            correlation: expired.request_id,
            network_id: expired.network_id,
            flight_id: expired.flight_id,
            demander_segment: expired.demander_segment,
            disposition: expired.disposition,
            apply_at_tick: expired.apply_at_tick,
            flight,
        });
    }

    /// Generic cancel-lane apply (the [`CancelOp`] consumer). Reproduces
    /// the legacy `apply_demand_expired` six steps in the exact same
    /// order, against the generic per-segment effect queue:
    ///
    /// 1. release the demander's correlated `pending_request` (clear
    ///    `reserved_incoming` + wake the station) — skipped for
    ///    `OwnerKilledReturning`; the wake is **conditional** on a
    ///    pending request actually existing;
    /// 2. `AgedOut` stops here (no flight);
    /// 3. pick sweep segments from the **self-contained**
    ///    `op.flight` ref (src/dst), else the demander segment alone
    ///    (factory-spatial Step 5b — no `active_flights` read);
    /// 4. sweep the disposition's effect kinds for this correlation;
    /// 5. `Converted` re-queues a `Return` (`StationDrone{In}`) at
    ///    `new_return_tick` on `op.flight`'s `src` segment;
    /// 6. update the render-registry flight status.
    pub fn cancel(&mut self, op: CancelOp) {
        // 1. Clear demander pending_request reservation. Always run
        //    except for `OwnerKilledReturning` where cargo was
        //    already delivered before the kill. The wake fires ONLY
        //    when a pending request existed (conditional — pinned by
        //    the wake_traj oracle).
        if op.disposition != FlightDisposition::OwnerKilledReturning
            && let Some(seg_arc) = self.segment_arc(op.demander_segment)
        {
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            // Cross-owner: `pending_requests` is the scheduler-facing
            // spatial state, relocated to `Universe.segment_spatial` in
            // factory-spatial Step 5a-i (Blocker B); `station_arrays` is
            // the core port endpoint on `Segment`. The two locks are
            // disjoint by construction and preserve the exact legacy
            // statement order (remove → clear → wake). `BTreeMap::remove`
            // returns the entry by value so the spatial guard drops at
            // the end of the `let` before the port writes. Both touches
            // are sequential (the §2 verified call-graph) ⇒ no
            // contention / deadlock.
            let pending = self
                .segment_spatial
                .get(&op.demander_segment)
                .expect("segment_spatial entry missing for demander")
                .lock()
                .expect("spatial lock poisoned")
                .pending_requests_mut()
                .remove(&op.correlation);
            if let Some(pending) = pending {
                seg.port_state
                    .station_arrays_mut()
                    .slot_clear_incoming_reservation(
                        pending.station_id,
                        pending.slot_id,
                        pending.reserved_quantity,
                    );
                seg.port_state
                    .station_arrays_mut()
                    .wake(pending.station_id, None);
            }
        }

        // 2. AgedOut never had a flight; nothing else to do.
        if op.disposition == FlightDisposition::AgedOut {
            return;
        }

        // 3. Determine which segments to sweep, from the
        //    **self-contained** op (factory-spatial Step 5b — no
        //    `active_flights` read). `op.flight` is the
        //    emission-composed flight ref (always `Some` for
        //    kill/convert; `None` only for `AgedOut`, which already
        //    returned at step 2 — so the `None` arm is unreachable
        //    here, kept as the defensive demander-only fallback,
        //    value-identical to the legacy registry-miss fallback).
        //    `op.flight.{src,dst}_segment` ≡ the
        //    `active_flights[(net,fid)].flight.{src,dst}.segment` the
        //    deleted Read A returned (composed from the same immutable
        //    `FlightArrays` rows; byte-identical at the gate, the
        //    documented motivated+lockstep-safe fix at delay≥6).
        let sweep_segments: Vec<SegmentId> = match op.flight {
            Some(f) if f.src_segment != f.dst_segment => vec![f.src_segment, f.dst_segment],
            Some(f) => vec![f.src_segment],
            None => vec![op.demander_segment],
        };

        // 4. Sweep the disposition's effect kinds for this correlation.
        //    Correlation-keyed sweep == the legacy
        //    `(network_id, flight_id)` + kind filter (one flight ⇒ one
        //    correlation; see `CoreCorrelationId`).
        let kinds_to_drop = cancel_sweep_kinds(op.disposition);
        for seg_id in &sweep_segments {
            if let Some(seg_arc) = self.segment_arc(*seg_id) {
                let mut seg = seg_arc.lock().expect("segment lock poisoned");
                seg.port_state_mut()
                    .sweep_effects(op.correlation, kinds_to_drop);
            }
        }

        // 5. Re-queue Return effect for Converted at the new tick,
        //    from the self-contained `op.flight` (factory-spatial Step
        //    5b — no `active_flights` read). The legacy
        //    `core_effect_for(Return,&FlightInfo)` read only
        //    `src.segment` + `src.local` + `transport_mode` (it
        //    ignored the re-stamped `return_tick`); `core_effect_for`'s
        //    `Return` arm and this both delegate to the shared
        //    `core_effect_for_return`, so the effect is value-identical
        //    to the legacy path by construction.
        if let FlightDisposition::Converted { new_return_tick } = op.disposition
            && let Some(f) = op.flight
            && let Some(seg_arc) = self.segment_arc(f.src_segment)
        {
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            seg.port_state_mut().enqueue_effect(
                new_return_tick,
                EnqueuedEffect {
                    correlation: op.correlation,
                    kind: EffectKind::Return,
                    effect: core_effect_for_return(f.src_segment, f.src_station, f.transport_mode),
                },
            );
        }

        // 6. Update render-registry status.
        let new_status = match op.disposition {
            FlightDisposition::OwnerKilledOutbound => FlightStatus::Cancelled,
            FlightDisposition::OwnerKilledReturning => FlightStatus::DeliveryComplete,
            FlightDisposition::Converted { new_return_tick } => {
                FlightStatus::ConvertedReturning { new_return_tick }
            }
            FlightDisposition::AgedOut => return,
        };
        self.update_flight_status(op.network_id, op.flight_id, new_status);
    }

    /// Cleans up the named drone network's references to a removed
    /// station. Called from `apply_commit_side_effects` for every
    /// station the segment-mutation pipeline tombstoned that was
    /// participating in a drone network — see
    /// [`crate::drone::DroneNetwork::cleanup_for_removed_station`]
    /// for the contract.
    ///
    /// Stamps the cleanup's [`DemandExpired`] entries onto
    /// [`Self::pending_drone_demand_expirations`] so the next
    /// `run_phase2` merges them into `NetworkOutputs.demand_expirations`
    /// alongside the scheduler's age-based expiries. From there
    /// `sync_drone_queues` enqueues each into
    /// `pending_demand_expired_applies` keyed by
    /// `expired.apply_at_tick`, and the wire-emit phase ships per-client
    /// copies via the per-flight broadcast filter for the client's
    /// symmetric cleanup. The shared apply path
    /// (`apply_due_demand_expirations` →  `apply_demand_expired`)
    /// releases the slot reservation on both sides.
    ///
    /// Silently no-ops if `network_id` is unknown (the station's
    /// network was removed in the same mutation, or the id is stale).
    pub(crate) fn cleanup_drone_network_for_removed_station(
        &mut self,
        network_id: DroneNetworkId,
        removed: StationRef,
    ) {
        let Some(arc) = self.drone_networks.get(network_id) else {
            return;
        };
        let drone_apply_delay = self.drone_apply_delay;
        let current_tick = self.current_tick;
        let demand_expirations = {
            let mut net = arc.lock().expect("drone network lock poisoned");
            net.cleanup_for_removed_station(removed, current_tick, drone_apply_delay)
        };
        self.pending_drone_demand_expirations
            .extend(demand_expirations);
    }

    /// Drives the generic [`StructuralEvent`] seam. For each
    /// [`StructuralEvent::PortRemoved`] a segment mutation's
    /// `RemovalOp::Station` recorded (before the slot was tombstoned),
    /// perform — in this exact order — the demander-side
    /// `pending_requests` clear (relocated verbatim from the
    /// mutation-time site) then the universe-level
    /// [`Self::cleanup_drone_network_for_removed_station`]. Called from
    /// [`Self::apply_commit_side_effects`] at the precise synchronous
    /// point the inline `drone_station_removals` loop used to run, so
    /// the clear→cleanup→(later)apply ordering — and thus the
    /// expiry-suppression invariant — is byte-identical to the prior
    /// in-line implementation.
    ///
    /// The cascade path
    /// ([`Self::cascade_drone_state_for_removed_world`]) does **not**
    /// route here — it performs no demander clear today; relocating it
    /// is deferred to the factory-spatial Step-5 wire/save split.
    /// Consumes a single drained structural-log entry (factory-spatial
    /// Step 5c-i-b). The per-entry body is **byte-verbatim** from the
    /// former `commit_result.structural_removals` loop interior — only
    /// the driver moved (the single `apply_commit_side_effects` site
    /// now appends to `structural_log`; [`Self::consume_structural_log`]
    /// drains + calls this once per tick at tick-start). Non-`PortRemoved`
    /// events are a no-op for this entry (was `continue` in the loop).
    fn consume_structural(&mut self, event: StructuralEvent, network_id: DroneNetworkId) {
        let StructuralEvent::PortRemoved(port) = event else {
            return;
        };
        let station_id = port.port.station;
        let station_ref = StationRef {
            segment: port.segment,
            local: station_id,
        };
        // Demander-side clear — relocated verbatim from the
        // mutation-time `RemovalOp::Station` arm. Wakeless
        // `BTreeMap::retain` on the scheduler-facing
        // `pending_requests`, now owned by `Universe.segment_spatial`
        // (factory-spatial Step 5a-i, Blocker B) — its own `Mutex`,
        // trivially disjoint from the station tombstone; strictly
        // precedes the cleanup-emit below so a later `DemandExpired`
        // apply finds the ledger empty (expiry-suppression
        // invariant). The spatial guard drops at the end of this
        // block, before `cleanup_drone_network_for_removed_station`
        // takes `&mut self` — order preserved.
        if let Some(spatial) = self.segment_spatial.get(&port.segment) {
            spatial
                .lock()
                .expect("spatial lock poisoned")
                .pending_requests_mut()
                .retain(|_, pending| pending.station_id != station_id);
        }
        // Network-side cleanup — unchanged dispatch (was the inline
        // `drone_station_removals` loop in
        // `apply_commit_side_effects`).
        self.cleanup_drone_network_for_removed_station(network_id, station_ref);
    }

    /// Drains the generic structural-event log (factory-spatial Step
    /// 5c-i-b). `pub` STAY-core seam: the 5c-ii external `SpatialSim`
    /// driver drains here once per tick at tick-start and consumes the
    /// entries on its own (now spatial-owned) `segment_spatial` /
    /// `drone_networks`. STAY-core vocab only (`StructuralEvent` /
    /// `DroneNetworkId`).
    pub fn drain_structural_log(&mut self) -> Vec<(StructuralEvent, DroneNetworkId)> {
        std::mem::take(&mut self.structural_log)
    }

    /// Drains + consumes the structural-event log once per tick. The
    /// 5c-i driver ([`Universe::run`]) calls this at tick-start, before
    /// `collect_pending_from_segments` (the §3.4 P0–P3 equivalent
    /// synchronous point — byte-identical to the former per-commit
    /// consume). In 5c-ii the external `SpatialSim` driver replaces
    /// this with `drain_structural_log()` + its own per-entry consume.
    fn consume_structural_log(&mut self) {
        for (event, network_id) in self.drain_structural_log() {
            self.consume_structural(event, network_id);
        }
    }

    /// Phase 3D: drives the station-removal cascade for every station
    /// in every segment of `world_id`. For each alive station, this
    /// calls the private `cleanup_drone_network_for_removed_station`
    /// helper which drops the station's pending demands / dispatches /
    /// supplier-cache entries from its drone network and emits
    /// [`DemandExpired`] events for in-flight flights touching the
    /// station (`OwnerKilledOutbound` / `OwnerKilledReturning` /
    /// `Converted`, per the disposition contract in `flight.rs`).
    ///
    /// All emitted entries flow into
    /// `pending_drone_demand_expirations` for the normal `run`-side
    /// drain / broadcast / apply pipeline — including entries whose
    /// `demander_segment` is in the world being removed. Those
    /// intra-world entries become graceful no-ops on apply because
    /// `apply_demand_expired` (and the wire bucketing layer) gate
    /// segment access through `segment_arc(...)?` / `world_for_segment`
    /// lookups that miss for dropped segments. Cross-world entries —
    /// the load-bearing case where the cascade's caller must NOT
    /// suppress — reach the surviving endpoint's world through the
    /// per-flight broadcast filter and apply normally.
    ///
    /// No-ops if `world_id` is unknown. Used by the
    /// `UniverseOp::RemoveWorld` apply path on the **server only**:
    /// `factory_protocol::mutation::apply_universe_op` gates this
    /// call with `if !universe.is_client_mirror()`, consistent with
    /// Phase 1.5's server-authoritative drone subsystem. Client-side
    /// drone-network state converges through the per-flight
    /// `DemandExpired` wire path emitted by the server's `run()`
    /// phase (broadcast filtered to recipients whose `assigned_worlds`
    /// covers either endpoint world of the affected flight).
    ///
    /// [`DemandExpired`]: factory_spatial_types::DemandExpired
    pub fn cascade_drone_state_for_removed_world(&mut self, world_id: WorldId) {
        let Some(world) = self.worlds.get(world_id) else {
            return;
        };

        // Snapshot (station_ref, network_id) pairs in one pass while
        // holding immutable borrows; release before invoking the
        // mut-self cleanup helper.
        let mut to_clean: Vec<(StationRef, DroneNetworkId)> = Vec::new();
        for segment_arc in world.segments.values() {
            let segment = segment_arc.lock().expect("segment lock poisoned");
            let stations = segment.port_state().station_arrays();
            use crate::utils::soa_lifecycle::TombstonedArrays;
            for idx in stations.is_alive().iter_set_bits() {
                let sid = StationId::new(idx as u16);
                let Some(station_ref) = stations.global_id(sid) else {
                    continue;
                };
                let network_id = stations.network_id(sid);
                to_clean.push((station_ref, network_id));
            }
        }

        for (station_ref, network_id) in to_clean {
            self.cleanup_drone_network_for_removed_station(network_id, station_ref);
        }
    }

    // === Transport Cost Configuration ===

    /// Registers a transport cost config and returns its ID.
    ///
    /// Soft-validates that the static-tick floor for the config
    /// strictly exceeds [`Self::drone_apply_delay`]; equality means
    /// the entire flight is in the no-rescind window — flights using
    /// the config cannot be cancelled mid-flight. Logged but not
    /// rejected.
    pub fn add_transport_cost_config(
        &mut self,
        config: TransportCostConfig,
    ) -> TransportCostConfigId {
        self.warn_transport_cost_config_below_apply_delay(&config);
        self.transport_cost_registry.add(config)
    }

    /// Replaces the transport cost config at the given ID.
    ///
    /// Returns `true` if the ID was valid, `false` otherwise.
    /// Soft-validation matches [`Self::add_transport_cost_config`].
    pub fn set_transport_cost_config(
        &mut self,
        id: TransportCostConfigId,
        config: TransportCostConfig,
    ) -> bool {
        self.warn_transport_cost_config_below_apply_delay(&config);
        self.transport_cost_registry.set(id, config)
    }

    /// Phase 1.6 soft validation. Static-tick floors below or equal
    /// to `drone_apply_delay` mean the entire flight lives inside
    /// the no-rescind window; cancellation logic still executes but
    /// the supply chain can't observe a mid-flight kill before the
    /// drone has already landed. We log and continue rather than
    /// reject so existing tests with tiny tick budgets keep passing.
    fn warn_transport_cost_config_below_apply_delay(&self, config: &TransportCostConfig) {
        let min_static = config.local_static_ticks.min(config.global_static_ticks);
        if min_static <= self.drone_apply_delay {
            tracing::warn!(
                "TransportCostConfig static_ticks ({}) at or below drone_apply_delay \
                 ({}); flights using this config cannot be cancelled mid-flight",
                min_static,
                self.drone_apply_delay
            );
        }
    }

    /// Returns the configured wire-propagation budget for drone
    /// flight events. See the field-level docs on
    /// [`Universe::drone_apply_delay`] for semantics.
    pub fn drone_apply_delay(&self) -> Ticks {
        self.drone_apply_delay
    }

    /// Sets the wire-propagation budget for drone flight events.
    /// Clamped to the floor of 1 — a 0-tick budget would strand
    /// events at the same tick the scheduler ran.
    ///
    /// Re-validates every registered [`TransportCostConfig`] so the
    /// soft warning fires for any config whose static-tick floor is
    /// now below the new delay — the failure mode would otherwise be
    /// silent (cancellations land in the no-rescind window from the
    /// next scheduling pass forward without operator notice).
    pub fn set_drone_apply_delay(&mut self, ticks: Ticks) {
        self.drone_apply_delay = ticks.max(1);
        // Re-validate every existing TransportCostConfig against the
        // new delay; cloning the registry view keeps the borrow
        // checker happy across the helper call.
        let configs: Vec<_> = self
            .transport_cost_registry
            .iter()
            .map(|(_, c)| c.clone())
            .collect();
        for config in &configs {
            self.warn_transport_cost_config_below_apply_delay(config);
        }
    }

    /// Sets the transport cost config ID for a drone network.
    ///
    /// This switches which config the network uses for cost calculations.
    /// Useful for upgrading a specific network to a faster config.
    ///
    /// # Panics
    ///
    /// Panics if the network ID is not found.
    pub fn set_drone_network_transport_cost_config(
        &mut self,
        network_id: DroneNetworkId,
        config_id: TransportCostConfigId,
    ) {
        self.drone_networks
            .get(network_id)
            .expect("drone network not found")
            .lock()
            .unwrap()
            .set_transport_cost_config_id(config_id);
        self.network_config_ids.insert(network_id, config_id);
    }

    /// Returns a reference to the transport cost config registry.
    pub fn transport_cost_registry(&self) -> &TransportCostConfigRegistry {
        &self.transport_cost_registry
    }

    // === Station GlobalPosition ===

    /// Gets the coordinates of a drone station.
    ///
    /// Returns None if the segment or station doesn't exist.
    pub fn station_coords(&self, station: StationRef) -> Option<GlobalPosition> {
        self.segment_arc(station.segment)?
            .lock()
            .unwrap()
            .station_coords(station.local)
    }

    /// Returns observed state of a station.
    pub fn station_info(&self, station: StationRef) -> Option<StationInfo> {
        self.segment_arc(station.segment)?
            .lock()
            .unwrap()
            .station_info(station.local)
    }

    /// Returns the number of stations in a segment.
    pub fn station_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segment_arc(segment)?
                .lock()
                .unwrap()
                .port_state()
                .station_arrays()
                .len(),
        )
    }

    /// Returns the current energy buffer level for a station.
    pub fn station_energy_level(&self, station: StationRef) -> Option<CompactEnergy> {
        self.segment_arc(station.segment)?
            .lock()
            .unwrap()
            .station_energy_level(station.local)
    }

    /// Returns (available, in_flight, total) drone counts for a station.
    pub fn station_drone_counts(
        &self,
        station: StationRef,
        mode: TransportMode,
    ) -> Option<(u16, u16, u16)> {
        self.segment_arc(station.segment)?
            .lock()
            .unwrap()
            .station_drone_counts(station.local, mode)
    }

    /// Returns the current universe tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    // -------------------------------------------------------------------------
    // Research Accumulator
    // -------------------------------------------------------------------------

    /// Drains all accumulated research points, resetting the accumulator.
    ///
    /// Returns the accumulated points per research type since the last drain.
    ///
    /// **Phase 2D — Approach A wake decoupling**: this method no longer
    /// wakes research-producing factories when a drain unblocks
    /// previously-capped types. Callers that need a wake (direct test
    /// invocations, upper-layer game rules with no server pipeline)
    /// must call [`Self::wake_research_factories`] explicitly. The
    /// server-driven flow handles the wake via Phase 2E's
    /// `UniverseOp::UpdateResearchBlocked`
    /// apply path on the tick after the drain.
    pub fn drain_research(&mut self) -> DenseMap<ResearchTypeId, u64> {
        std::mem::take(&mut self.research_accumulator)
    }

    /// Returns the current accumulated research points without draining.
    pub fn research_accumulated(&self) -> &DenseMap<ResearchTypeId, u64> {
        &self.research_accumulator
    }

    /// Returns accumulated points for a specific research type.
    pub fn research_points(&self, research_type: ResearchTypeId) -> u64 {
        self.research_accumulator
            .get(research_type)
            .copied()
            .unwrap_or(0)
    }

    // -------------------------------------------------------------------------
    // Research Caps
    // -------------------------------------------------------------------------

    /// Sets a cap for a research type. When accumulated >= cap, factories
    /// producing that type are output-blocked until the cap is raised or
    /// accumulated research is drained.
    ///
    /// **Phase 2D — Approach A wake decoupling**: this method no longer
    /// wakes factories when the cap transitions from blocked to
    /// unblocked. Callers that need a wake (direct test invocations,
    /// upper-layer game rules with no server pipeline) must call
    /// [`Self::wake_research_factories`] explicitly. The server-driven
    /// flow handles the wake via Phase 2E's
    /// `UniverseOp::UpdateResearchBlocked`
    /// apply path on the tick after the cap change, after the pure-
    /// function `proposed_research_blocked_bitmap` detection picks up
    /// the cap-driven bitmap flip.
    pub fn set_research_cap(&mut self, rt: ResearchTypeId, cap: u64) {
        self.research_caps.insert(rt, cap);
    }

    /// Removes a cap for a research type.
    ///
    /// **Phase 2D — Approach A wake decoupling**: this method no longer
    /// wakes factories when the cap removal unblocks a previously-
    /// capped type. See [`Self::set_research_cap`] for the contract.
    pub fn remove_research_cap(&mut self, rt: ResearchTypeId) {
        self.research_caps.remove(rt);
    }

    /// Returns the cap for a research type, or None if uncapped.
    pub fn research_cap(&self, rt: ResearchTypeId) -> Option<u64> {
        self.research_caps.get(rt).copied()
    }

    /// Returns all research caps.
    pub fn research_caps(&self) -> &DenseMap<ResearchTypeId, u64> {
        &self.research_caps
    }

    /// Returns true if a research type is currently at or above its cap.
    pub fn is_research_capped(&self, rt: ResearchTypeId) -> bool {
        if let Some(&cap) = self.research_caps.get(rt) {
            self.research_points(rt) >= cap
        } else {
            false
        }
    }

    /// Returns the authoritative research-blocked bitmap. Phase 2E:
    /// this field is mutated *only* through
    /// [`Self::replace_research_blocked_bitmap`] (driven by the
    /// `UniverseOp::UpdateResearchBlocked` apply path); the inline
    /// recompute in `run_phase2` has been removed.
    pub fn research_blocked_bitmap(&self) -> &PackedBitmap {
        &self.research_blocked_bitmap
    }

    /// Standalone convenience: replaces the authoritative
    /// research-blocked bitmap with the freshly-computed
    /// [`Self::proposed_research_blocked_bitmap`] value. Phase 2E
    /// removed the per-tick inline recompute in `run_phase2`, so
    /// standalone callers (test fixtures, single-player embedders
    /// running `Universe::run` without a server pipeline) must drive
    /// the bitmap update themselves after mutating
    /// caps / accumulator.
    ///
    /// # Panics
    ///
    /// Panics on a client-mirror universe (`is_client_mirror() ==
    /// true`). Networked clients receive bitmap updates from the
    /// server via `UniverseOp::UpdateResearchBlocked`; calling this
    /// method directly would replace the wire-driven value with a
    /// locally-computed one, diverging from server-side state.
    /// Listen-host and dedicated-server universes
    /// (`is_client_mirror() == false`) are the only legitimate
    /// callers.
    pub fn sync_research_blocked_bitmap(&mut self) {
        assert!(
            !self.is_client_mirror,
            "Universe::sync_research_blocked_bitmap called on a \
             client-mirror universe. Networked clients receive \
             bitmap updates via UniverseOp::UpdateResearchBlocked; \
             calling this directly diverges from server state. \
             Use a server-side or single-player universe instead."
        );
        let proposed = self.proposed_research_blocked_bitmap();
        let _ = self.replace_research_blocked_bitmap(proposed);
    }

    /// Phase 2E — swap in a freshly-computed research-blocked bitmap
    /// and return the previous value. Called from
    /// `factory_protocol::mutation::apply_universe_op` on the
    /// `UpdateResearchBlocked` arm; callers iterate the old vs new
    /// pair to drive wake-on-unblock transitions.
    ///
    /// Universe-tier mutation only — direct callers should not exist
    /// outside the apply path; the inline `run_phase2` recompute that
    /// used to mutate this field is gone in 2E.
    pub fn replace_research_blocked_bitmap(&mut self, bitmap: PackedBitmap) -> PackedBitmap {
        std::mem::replace(&mut self.research_blocked_bitmap, bitmap)
    }

    /// Phase 2D — pure-function reader: returns the
    /// research-blocked bitmap *that would be set* if the bitmap were
    /// recomputed right now from the current caps + accumulator. Used
    /// by Phase 2E's server-side detection to decide whether to
    /// schedule a `UniverseOp::UpdateResearchBlocked` op (lives in
    /// `factory-protocol`, named here without a link because
    /// factory-core can't depend on factory-protocol), and by Phase
    /// 2E's apply-time revalidation to check whether the bundled
    /// bitmap still matches the current proposed value (codex C6 /
    /// F4 — drop stale ops).
    ///
    /// Does not mutate the universe and does not touch the
    /// authoritative private `research_blocked_bitmap` field — that
    /// field is only mutated via the `UpdateResearchBlocked` apply
    /// path post-2E. The inline recompute in `run_phase2` survives
    /// for now (removed in 2E).
    pub fn proposed_research_blocked_bitmap(&self) -> PackedBitmap {
        let mut bitmap = PackedBitmap::new(256);
        for (rt, &cap) in &self.research_caps {
            if self.research_accumulator.get(rt).copied().unwrap_or(0) >= cap {
                bitmap.set(rt.0 as usize);
            }
        }
        bitmap
    }

    /// Wakes all factories across all segments that produce a specific
    /// research type.
    ///
    /// **Phase 2D — Approach A wake decoupling**: the cap setters and
    /// [`Self::drain_research`] no longer call this internally. Callers
    /// invoke it explicitly when they need to bring previously-blocked
    /// factories back into the active queue (e.g. after a cap raise on
    /// a standalone universe with no server pipeline; or, on the
    /// server, from Phase 2E's `UpdateResearchBlocked` apply path
    /// after the proposed-bitmap diff fires).
    pub fn wake_research_factories(&mut self, rt: ResearchTypeId) {
        let _span = info_span!("wake_research_factories").entered();
        let next_tick = self.current_tick + 1;
        for segment_arc in self.all_segment_arcs() {
            let mut segment_guard = segment_arc.lock().expect("segment lock poisoned");
            // Explicit reborrow off the MutexGuard so the disjoint field
            // borrows below see a &mut Segment, not a &mut MutexGuard.
            let segment: &mut Segment = &mut segment_guard;
            for fid in segment.factory_arrays.alive_factories().collect::<Vec<_>>() {
                if segment.factory_arrays.config(fid).is_some_and(|c| {
                    c.research_contributions()
                        .iter()
                        .any(|contrib| contrib.research_type == rt)
                }) {
                    let factory_arrays = &mut segment.factory_arrays;
                    let cache_tracking = &mut segment.cache_tracking;
                    factory_arrays.wake(fid, next_tick, Some(cache_tracking));
                }
            }
        }
    }

    /// Returns a reference to the stack size configuration.
    pub fn stack_size_config(&self) -> &StackSizeConfig {
        &self.stack_size_config
    }

    /// Replaces the stack size configuration.
    ///
    /// Avoids handing out `&mut StackSizeConfig` which would hold a `&mut Universe`
    /// borrow and block `run()` for the reference's lifetime.
    pub fn set_stack_size_config(&mut self, config: StackSizeConfig) {
        self.stack_size_config = config;
    }

    // -------------------------------------------------------------------------
    // Slot Limit Config Registry
    // -------------------------------------------------------------------------

    /// Returns the slot limit config registry (read-only).
    ///
    /// Config mutations use [`add_slot_limit_config`](Self::add_slot_limit_config)
    /// and [`set_slot_limit_config`](Self::set_slot_limit_config) instead of
    /// handing out `&mut` references, which would hold a `&mut Universe` borrow
    /// and block `run()` for the reference's lifetime.
    pub fn slot_limit_registry(&self) -> &SlotLimitConfigRegistry {
        &self.slot_limit_registry
    }

    /// Registers a new slot limit config and returns its ID.
    pub fn add_slot_limit_config(&mut self, config: SlotLimitConfig) -> SlotLimitConfigId {
        self.slot_limit_registry.add(config)
    }

    /// Returns a reference to a slot limit config by ID.
    pub fn slot_limit_config(&self, id: SlotLimitConfigId) -> Option<&SlotLimitConfig> {
        self.slot_limit_registry.try_get(id)
    }

    /// Replaces the slot limit config at `id`. Returns `true` if the ID was valid.
    pub fn set_slot_limit_config(
        &mut self,
        id: SlotLimitConfigId,
        config: SlotLimitConfig,
    ) -> bool {
        self.slot_limit_registry.set(id, config)
    }

    // -------------------------------------------------------------------------
    // Segment Mutation
    // -------------------------------------------------------------------------

    /// Applies an owned [`SegmentMutationBatch`] built outside the
    /// segment lock. Single entry point for queued segment mutations;
    /// runs through the private `commit_segment_locked` helper so
    /// post-commit side-effects (power-graph membership, fluid cleanup,
    /// render caches) cannot diverge.
    ///
    /// Lets callers compose mutations imperatively with `?` propagation
    /// and helper-function reuse, then submit the whole batch as one
    /// transaction without holding the segment `Mutex` across user code:
    ///
    /// ```ignore
    /// let mut batch = SegmentMutationBatch::new();
    /// let f = batch.add_factory(spec);
    /// let s = batch.add_storage(StorageSpec::new(100, cfg));
    /// batch.add_edge(PendingEdgeSpec {
    ///     from: BeltEndpointRef::pending_factory(f, 0),
    ///     to:   BeltEndpointRef::pending_storage(s),
    ///     ..
    /// });
    /// let commit = universe.commit_segment_batch(seg, batch).unwrap()?;
    /// let real_factory = commit.factory(f).unwrap();
    /// ```
    ///
    /// Returns [`None`] if `segment` isn't in the universe.
    ///
    /// [`SegmentMutationBatch`]: super::mutation::SegmentMutationBatch
    #[allow(clippy::result_large_err)]
    pub fn commit_segment_batch(
        &mut self,
        segment: SegmentId,
        batch: super::mutation::SegmentMutationBatch,
    ) -> Option<Result<super::mutation::CommitResult, super::mutation::CommitFailures>> {
        self.commit_segment_locked(segment, |seg, registry| {
            super::mutation::SegmentMutation::from_batch(seg, batch).commit(registry)
        })
    }

    /// Locks the segment, runs `f` to produce a [`CommitResult`], releases
    /// the lock, then runs [`apply_commit_side_effects`] for the
    /// world-level bookkeeping (power-node graph membership, power/fluid
    /// offline reports, fluid detachment for removed factories).
    ///
    /// Single source of truth for the segment-mutation lock + post-commit
    /// pipeline. [`commit_segment_batch`] routes through this helper so
    /// post-commit side-effects (power-graph, fluid cleanup, render
    /// caches) cannot diverge across alternative entry points.
    ///
    /// `f` receives a `&mut Segment` and the universe's slot-limit
    /// registry and returns the commit result. Building the
    /// [`SegmentMutation`] is the caller's responsibility —
    /// `commit_segment_batch` uses `SegmentMutation::from_batch(...)`.
    ///
    /// [`apply_commit_side_effects`]: Universe::apply_commit_side_effects
    /// [`CommitResult`]: super::mutation::CommitResult
    /// [`commit_segment_batch`]: Universe::commit_segment_batch
    /// [`SegmentMutation`]: super::mutation::SegmentMutation
    #[allow(clippy::result_large_err)]
    fn commit_segment_locked<F>(
        &mut self,
        segment: SegmentId,
        f: F,
    ) -> Option<Result<super::mutation::CommitResult, super::mutation::CommitFailures>>
    where
        F: FnOnce(
            &mut Segment,
            &SlotLimitConfigRegistry,
        )
            -> Result<super::mutation::CommitResult, super::mutation::CommitFailures>,
    {
        let segment_arc = self.segment_arc(segment)?.clone();

        // Commit while segment is locked, then drop the lock before
        // processing side effects (fluid node cleanup needs to lock
        // segments).
        let result = {
            let mut seg = segment_arc.lock().expect("segment lock poisoned");
            f(&mut seg, &self.slot_limit_registry)
        };

        // Side effects fire for whatever committed — Ok's `CommitResult`
        // or Err's `partial_result`. The segment has been mutated either
        // way.
        let commit_ref: &super::mutation::CommitResult = match &result {
            Ok(r) => r,
            Err(cf) => &cf.partial_result,
        };
        self.apply_commit_side_effects(segment, &segment_arc, commit_ref);

        Some(result)
    }

    /// Applies post-commit side effects for a mutation result: resolves power
    /// network memberships for new factories, processes power/fluid offline
    /// reports, and detaches fluid entities from removed factories.
    fn apply_commit_side_effects(
        &mut self,
        segment: SegmentId,
        segment_arc: &Arc<Mutex<Segment>>,
        commit_result: &super::mutation::CommitResult,
    ) {
        // Resolve the segment's owning world — power state is world-
        // scoped, so all power bookkeeping below must go through this
        // world.
        let world_id = *self
            .segment_to_world
            .get(&segment)
            .expect("segment missing from reverse index");

        // Resolve power_node_id for newly added factories (like insert_segment_internal does).
        // This sets network_id, registers theoretical capacity, and attaches to the node graph.
        {
            let world = self.worlds.get_mut(world_id).expect("world not found");
            let mut seg = segment_arc.lock().expect("segment lock poisoned");
            for factory_id in commit_result
                .added_factories
                .iter()
                .filter_map(|slot| slot.as_ref().map(|(id, _)| *id))
            {
                let power_info = seg.factory_arrays().config(factory_id).and_then(|config| {
                    let node_id = config.power_node_id?;
                    if config.power_role.participates() {
                        Some((node_id, config.power_role))
                    } else {
                        None
                    }
                });
                if let Some((node_id, power_role)) = power_info
                    && let Some(network_id) = world.power_node_graph.network_for_node(node_id)
                {
                    seg.set_factory_network(factory_id, Some(network_id));
                    if let Some(net) = world.power_networks.get_mut(network_id) {
                        match power_role {
                            PowerRole::Consumer { power } => net.register_consumer(power),
                            PowerRole::Producer { power } => net.register_fuel_generator(power),
                            PowerRole::None => {}
                        }
                    }
                }
            }
        }

        // Attach newly added factories to the node graph (needs mutable access to the world).
        {
            let factory_attachments: Vec<(FactoryId, PowerNodeId)> = {
                let seg = segment_arc.lock().expect("segment lock poisoned");
                commit_result
                    .added_factories
                    .iter()
                    .filter_map(|slot| slot.as_ref().map(|(id, _)| *id))
                    .filter_map(|factory_id| {
                        let config = seg.factory_arrays().config(factory_id)?;
                        let node_id = config.power_node_id?;
                        if config.power_role.participates() {
                            Some((factory_id, node_id))
                        } else {
                            None
                        }
                    })
                    .collect()
            };
            let world = self.worlds.get_mut(world_id).expect("world not found");
            for (factory_id, node_id) in factory_attachments {
                let factory_ref = FactoryRef::new(segment, factory_id);
                let _ = world
                    .power_node_graph
                    .attach_entity(PoweredEntityId::Factory(factory_ref), node_id);
            }
        }

        // Process power side effects (segment lock is released)
        let world = self.worlds.get_mut(world_id).expect("world not found");
        for &(network_id, power_output) in &commit_result.power_generators_offline {
            if let Some(net) = world.power_networks.get(network_id) {
                net.report_capacity_offline(power_output);
            }
        }
        for &(network_id, power) in &commit_result.power_consumers_offline {
            if let Some(net) = world.power_networks.get(network_id) {
                net.report_consumer_offline(power);
            }
        }
        for &(network_id, power) in &commit_result.power_generators_removed {
            if let Some(net) = world.power_networks.get_mut(network_id) {
                net.unregister_fuel_generator(power);
            }
        }
        for &(network_id, power) in &commit_result.power_consumers_removed {
            if let Some(net) = world.power_networks.get_mut(network_id) {
                net.unregister_consumer(power);
            }
        }

        // Process fluid consumer/producer removals — networks are on the segment
        {
            let mut seg = segment_arc.lock().expect("segment lock poisoned");
            for &(network_id, rate) in &commit_result.fluid_consumers_offline {
                if let Some(network) = seg.fluid_network_mut(network_id) {
                    network.report_consumption_offline(rate);
                }
            }
            for &(network_id, rate) in &commit_result.fluid_producers_offline {
                if let Some(network) = seg.fluid_network_mut(network_id) {
                    network.report_production_offline(rate);
                }
            }
            // Remove implicit pool capacity from removed producer buffers
            for &(network_id, capacity) in &commit_result.fluid_producer_capacity_removed {
                if let Some(network) = seg.fluid_network_mut(network_id) {
                    network.remove_tank_capacity(capacity);
                }
            }
        }

        // Drone-network cleanup for stations the segment-mutation
        // tombstoned, driven by the generic `StructuralEvent` seam.
        // factory-spatial Step 5c-i-b: instead of consuming inline
        // here, the single `apply_commit_side_effects` hand-off
        // **appends** the commit's `structural_removals` to the
        // Universe-resident `structural_log`; the driver
        // ([`Universe::run`] in 5c-i, the external `SpatialSim` in
        // 5c-ii) drains + consumes it once per tick at tick-start,
        // before `collect_pending_from_segments`. Byte-identical to
        // the former per-commit consume: every `commit_segment_batch`
        // is a between-tick mutation-ingress (no `commit_segment_batch`
        // reachable from the closed tick — verified), nothing in the
        // ingress window observes a prior entry's consume side-effects,
        // `cleanup_for_removed_station` stamps are tick-invariant
        // (`current_tick` constant until tick-end `advance_tick`), and
        // the FIFO `Vec` extend preserves the exact per-commit order —
        // so the demander `pending_requests` clear *then* network-side
        // cleanup *then* (later) `DemandExpired` apply ordering is
        // unchanged (`step5c-design` §3.4 P0–P3). The MANY
        // `commit_segment_batch` callers (incl. the Err `partial_result`
        // path) funnel through this single site transparently. See
        // [`Universe::consume_structural`] / [`Universe::consume_structural_log`]
        // and `crates/factory-core/src/drone/network.rs`'s
        // `cleanup_for_removed_station` for the contract.
        self.structural_log
            .extend(commit_result.structural_removals.iter().copied());

        // Detach fluid entities from segment-local node graph and remove implicit nodes.
        // Collect nodes to remove first, then remove them (to avoid re-entrancy).
        if !commit_result.fluid_port_factories_removed.is_empty() {
            let mut nodes_to_remove = Vec::new();
            {
                let mut seg = segment_arc.lock().expect("segment lock poisoned");
                for &(factory_id, num_inputs, num_outputs) in
                    &commit_result.fluid_port_factories_removed
                {
                    for i in 0..num_inputs {
                        let entity = FluidEntityId::FactoryInput(factory_id, i);
                        if let Some(node) = seg.fluid_node_graph.node_for_entity(entity) {
                            let _ = seg.fluid_node_graph.detach_entity(entity);
                            if seg.fluid_node_graph.entities_on_node(node).is_empty() {
                                nodes_to_remove.push(node);
                            }
                        }
                    }
                    for i in 0..num_outputs {
                        let entity = FluidEntityId::FactoryOutput(factory_id, i);
                        if let Some(node) = seg.fluid_node_graph.node_for_entity(entity) {
                            let _ = seg.fluid_node_graph.detach_entity(entity);
                            if seg.fluid_node_graph.entities_on_node(node).is_empty() {
                                nodes_to_remove.push(node);
                            }
                        }
                    }
                }
            }
            // Remove empty implicit nodes (this calls remove_fluid_node which locks the segment)
            for node in nodes_to_remove {
                let _ = self.remove_fluid_node(FluidNodeRef::new(segment, node));
            }
        }
    }

    /// Removes a segment from the universe.
    ///
    /// This also:
    /// - Unregisters factory power consumers from power networks
    /// - Reports online power generators as going offline
    ///
    /// Returns `true` if the segment was removed, `false` if it didn't exist.
    pub fn remove_segment(&mut self, segment: SegmentId) -> bool {
        let Some(&world_id) = self.segment_to_world.get(&segment) else {
            return false;
        };

        // Unregister power for all factories in this segment. Power
        // networks live on the segment's owning world.
        {
            let world = self.worlds.get_mut(world_id).expect("world not found");
            let segment_arc = world.segments.get(&segment).unwrap().clone();
            let seg = segment_arc.lock().expect("segment lock poisoned");
            for i in 0..seg.factory_arrays().len() {
                let factory_id = FactoryId::new(i as u16);
                if let Some(config) = seg.factory_arrays().config(factory_id)
                    && let Some(network_id) = config.network_id
                {
                    let is_online = seg.factory_arrays().is_online(factory_id);
                    if let Some(net) = world.power_networks.get_mut(network_id) {
                        match config.power_role {
                            PowerRole::Producer { power } => {
                                net.unregister_fuel_generator(power);
                                if is_online {
                                    net.report_capacity_offline(power);
                                }
                            }
                            PowerRole::Consumer { power } => {
                                net.unregister_consumer(power);
                                if is_online {
                                    net.report_consumer_offline(power);
                                }
                            }
                            PowerRole::None => {}
                        }
                    }
                }
            }

            for (network_id, charge_rate) in seg.power_buffers().online_charging_demand() {
                if let Some(net) = world.power_networks.get(network_id) {
                    net.report_consumer_offline(charge_rate);
                }
            }
        }

        // Remove from the owning world + reverse index
        if let Some(w) = self.worlds.get_mut(world_id) {
            w.segments.remove(&segment);
            w.segment_ids_cache.remove(&segment);
        }
        self.segment_to_world.remove(&segment);
        // Drop the scheduler-facing spatial entry in lockstep
        // (factory-spatial Step 5a-i, Blocker B).
        self.segment_spatial.remove(&segment);

        true
    }

    // -------------------------------------------------------------------------
    // Execution
    // -------------------------------------------------------------------------

    /// Run the universe for a single tick.
    ///
    /// The in-tree driver wrapper. Owns the scheduler-facing phases and
    /// delegates the closed deterministic core tick to
    /// `run_closed_tick`:
    /// 1. `prepare_sync_bitmaps` (clear + resize per-tick bitmaps).
    /// 2. collect → `CollectedPending` snapshot (drained ahead of power;
    ///    disjoint from it).
    /// 3. scheduler — runs **sequentially** here, out of the segment
    ///    parallel pass, reading only the frozen snapshot +
    ///    `DroneNetwork` state (`is_client_mirror` gated).
    /// 4. `run_closed_tick` — power → cancel-drain → render-GC →
    ///    effect-drain → ∥segment pass∥ → research-merge → demand-gen →
    ///    cleanup-merge.
    /// 5. `sync_drone_queues` (post-core, pre-`tick++`).
    ///
    /// The segment pass inside `run_closed_tick` is the only remaining
    /// parallelism; the snapshot-pure scheduler is byte-identical
    /// whether run concurrently (old layout) or sequentially.
    ///
    /// After `run()`, per-tick sync bitmaps are available on each segment:
    /// - `executed_factories_bitmap()` / `executed_belts_bitmap()` / `executed_routers_bitmap()`
    /// - `satisfaction_changed_bitmap()` — factories with power or fluid satisfaction changes
    ///
    /// Returns the [`NetworkOutputs`] produced by the drone scheduler.
    /// Server-mode universes use this to drive per-client wire fan-out
    /// (see `docs/claude/drone-subsystem.md` §5). Client-mode universes
    /// (`is_client_mirror == true`) skip the scheduler and return
    /// [`NetworkOutputs::default()`] — the segment-targeted output Vecs
    /// are empty, the `pending_*` input fields still echo back the
    /// drained segment messages.
    pub fn run(&mut self) -> NetworkOutputs {
        // Multi-world is supported. Power networks are world-local
        // (`Cross-World power connections are a type error` — see World
        // docs); drone networks span worlds and live on `Universe`.
        // Phase 1 / 1a iterate worlds; Phase 2 routes per-segment power
        // lookups via `segment_to_world`.
        let _tick_span = info_span!("world_tick", tick = self.current_tick).entered();

        // Stamp the ambient tick for the write-only wake-trace recorder
        // (no-op without `wake-trace`). Every wake fired during this tick —
        // immediate station wakes included (they take no tick argument) — is
        // attributed to the tick being processed.
        crate::utils::wake_trace::set_current_tick(self.current_tick);

        // factory-spatial Step 5c-i-b — structural-event log drain +
        // consume, at tick-start, BEFORE `collect_pending_from_segments`
        // / the scheduler. The single `apply_commit_side_effects`
        // hand-off appended each commit's `structural_removals` here
        // (between-tick mutation-ingress only — no `commit_segment_batch`
        // reachable from the closed tick). Draining + consuming the
        // FIFO batch at this synchronous point is byte-identical to the
        // former per-commit inline consume (`step5c-design` §3.4 P0-P3:
        // nothing in the ingress window observes a prior entry's
        // consume side-effects; the cleanup stamps are
        // `current_tick`-invariant; the scheduler/`collect` below
        // observe the identical `drone_networks`/`pending_requests`).
        // In 5c-ii the external `SpatialSim` driver replaces this with
        // `core.drain_structural_log()` + its own per-entry consume.
        self.consume_structural_log();

        // Prepare per-tick sync bitmaps on all segments (clear + resize).
        // Must happen before the power phase, which sets satisfaction_changed bits.
        for arc in self.all_segment_arcs() {
            arc.lock()
                .expect("segment lock poisoned")
                .prepare_sync_bitmaps();
        }

        // ---- Phase 1: collect → snapshot --------------------------------
        // Drain segment outgoing drone queues into a snapshot, ahead of
        // the closed tick's power phase. `collect` touches only segment
        // `drone_queues` pending buffers; the power phase touches only
        // power networks / satisfaction / power buffers — disjoint
        // state, so collect-before-power is byte-identical to the prior
        // power-before-collect order.
        let collected = self.collect_pending_from_segments();

        // ---- Phase 4: scheduler (sequential, out of run_per_worker) -----
        // The scheduler reads ONLY the frozen `collected` snapshot +
        // `DroneNetwork` state, neither of which the closed tick
        // mutates, and its outputs are consumed only by the post-core
        // `sync_drone_queues` below — so running it sequentially here
        // (instead of concurrently with the segment pass) is
        // byte-identical.
        //
        // `is_client_mirror` gate retained HERE in the wrapper (removal
        // is Step 4): client mirrors skip the scheduler entirely and
        // drop the drained snapshot (they receive authoritative drone
        // outputs on the wire). Holey-id fixed: iterate the real
        // `DroneNetworkId` via `drone_networks_iter` rather than an
        // `enumerate()` index.
        let current_tick = self.current_tick;
        let drone_apply_delay = self.drone_apply_delay;
        let mut outputs = if self.is_client_mirror {
            drop(collected);
            NetworkOutputs::default()
        } else {
            let drone_networks: Vec<(DroneNetworkId, &Arc<Mutex<DroneNetwork>>)> =
                self.drone_networks_iter().collect();
            Self::run_drone_networks_with_pending(
                &drone_networks,
                collected,
                current_tick,
                drone_apply_delay,
                &self.transport_cost_registry,
            )
        };

        // ---- Phase 6: closed deterministic core tick -------------------
        // factory-spatial Step 5c-i-b: the five drone touchpoints that
        // used to interleave inside `run_closed_tick` are now explicit
        // driver-orchestrated phases here, invoked in the EXACT prior
        // interleave around the drone-free, `NetworkOutputs`-free core
        // halves; `current_tick` is constant until tick-end
        // `advance_tick` — byte-identical to the monolithic
        // `run_closed_tick` (`step5c-design` §3.3/§3.5). Order:
        // power/fill -> cancel-drain -> render-GC -> effect-drain ->
        // |segments| -> research-merge -> demand-gen -> cleanup-merge.

        // -- core front half (power + fill active buffers), drone-free.
        self.run_closed_tick_core_pre();

        // -- drone: apply due cancellations BEFORE flight events so
        // cancelled flights' queued events are swept ahead of any state
        // mutation. Server populates the queue from `sync_drone_queues`;
        // clients (Phase 1.6C) from the wire-ingest path.
        self.apply_due_demand_expirations(current_tick);

        // -- drone: auto-cleanup of completed flights — keep the render
        // registry bounded across long sessions. Margin gives renderers
        // a few ticks of grace for the trail to fade.
        const ACTIVE_FLIGHT_RENDER_MARGIN: Ticks = 4;
        self.cleanup_completed_flights(current_tick, ACTIVE_FLIGHT_RENDER_MARGIN);

        // -- core+drone pre-phase: broadcast research-blocked bitmap
        // (core, wakeless `clone_from`) and drain the per-segment effect
        // apply queue (drone). Verbatim from the former `run_closed_tick`
        // pre-phase loop — same `all_segments_with_ids()` order, same
        // per-segment single segment-lock + spatial-lock, same statement
        // order; the deleted `Segment::drain_and_process_drone_events_at`
        // wrapper is inlined statement-for-statement via the byte-neutral
        // 5c-i-a `port_power_parts_mut()` disjoint accessor (the
        // identical refs the wrapper took internally). Drone
        // side-effects flow exclusively through this queue (server-local
        // + client wire-ingest); cancellations applied by
        // `apply_due_demand_expirations` above.
        {
            let _span = info_span!("segment_pre_phase").entered();
            for (seg_id, segment_arc) in self.all_segments_with_ids() {
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                segment.set_research_blocked(&self.research_blocked_bitmap);
                let mut spatial = self
                    .segment_spatial
                    .get(&seg_id)
                    .expect("segment_spatial entry missing")
                    .lock()
                    .expect("spatial lock poisoned");
                let (port, power, id, ctick) = segment.port_power_parts_mut();
                let effects = port.drain_effects_at(current_tick);
                let mut applied_log: Vec<AppliedPortWithdraw> = Vec::new();
                for ee in &effects {
                    crate::drone::segment_spatial_state::apply_core_effect(
                        port,
                        &mut spatial,
                        id,
                        power,
                        ee,
                        &mut applied_log,
                    );
                }
                spatial.rebuild_pickup_broadcasts(&applied_log, ctick);
            }
        }

        // -- core back half (|segment wave| + research merge), drone-free.
        self.run_closed_tick_core_wave();

        // -- drone post-gen: generate outgoing drone messages for the
        // next tick's drone phase. Verbatim from the former
        // `run_closed_tick` post-gen loop — same `all_segments_with_ids()`
        // order as the pre-phase drain; the deleted
        // `Segment::generate_demand_requests` /
        // `maybe_broadcast_capacity_updates` wrappers inlined
        // statement-for-statement via `port_power_parts_mut()`.
        for (seg_id, segment_arc) in self.all_segments_with_ids() {
            let mut segment = segment_arc.lock().expect("segment lock poisoned");
            let mut spatial = self
                .segment_spatial
                .get(&seg_id)
                .expect("segment_spatial entry missing")
                .lock()
                .expect("spatial lock poisoned");
            let (port, power, id, ctick) = segment.port_power_parts_mut();
            crate::drone::segment_spatial_state::generate_demand_requests(
                port,
                &mut spatial,
                id,
                ctick,
                &*power,
                &self.transport_cost_registry,
                &self.network_config_ids,
            );
            crate::drone::segment_spatial_state::maybe_broadcast_capacity_updates(
                port,
                &mut spatial,
                id,
                ctick,
                &*power,
            );
        }

        // -- drone cleanup-merge: drain mutation-driven `CancelOp`
        // entries buffered since the previous tick (station-removal
        // cleanup via `cleanup_drone_network_for_removed_station`) into
        // the existing `demand_expirations` channel so `sync_drone_queues`
        // enqueues them into `pending_demand_expired_applies` AND the
        // wire-emit phase ships per-client copies. Drained
        // unconditionally; the client's redundant wire copy idempotently
        // no-ops on the already-cleared `pending_request`. Strictly
        // after post-gen, before `sync_drone_queues` — the exact prior
        // `run_closed_tick` position.
        outputs
            .demand_expirations
            .extend(std::mem::take(&mut self.pending_drone_demand_expirations));

        // ---- Sync barrier (post-core; pre-`tick++`) --------------------
        // `sync_drone_queues` reads `self.current_tick == N`
        // pre-increment (`drone_coord.rs` — `step5c-design` §3.3 MF1),
        // and borrows `outputs` (Copy element types) so server-mode
        // embedders reuse the returned struct for per-client wire
        // fan-out.
        self.sync_drone_queues(&outputs);

        // ---- Tick clock advance (strictly after `sync_drone_queues`) ---
        self.advance_tick();

        // Per-tick sync bitmaps are now available on each segment:
        // - sync_executed_factories / sync_executed_belts / sync_executed_routers
        //   (populated by drain_due_into during segment.run())
        // - sync_satisfaction_changed
        //   (populated by wake_and_collect_power_changes during the
        //   power phase inside run_closed_tick_core_pre)
        outputs
    }

    // collect_pending_from_segments, run_drone_networks_with_pending are in drone_coord.rs

    /// Runs the **drone-free, `NetworkOutputs`-free** front half of the
    /// closed deterministic core tick (factory-spatial Step 5c-i-b):
    /// PHASE 1 power generation/satisfaction + PHASE 1a fill active
    /// power buffers, per world. `pub` STAY-core seam — in 5c-ii the
    /// external `SpatialSim` driver calls this; it cannot name the
    /// moving `SegmentSpatialState` / `NetworkOutputs` / cancel-lane,
    /// so the five drone touchpoints that used to interleave here are
    /// extracted into explicit driver-orchestrated phases ([`Self::run`]
    /// in 5c-i) at the **exact** prior interleave (`step5c-design`
    /// §3.3/§3.5). Body byte-verbatim from the former `run_closed_tick`
    /// PHASE 1/1a; `current_tick` is bound from `self.current_tick`
    /// (constant until tick-end [`Self::advance_tick`] — identical
    /// value, byte-neutral).
    pub fn run_closed_tick_core_pre(&mut self) {
        let _span = info_span!("closed_tick_core_pre").entered();

        let current_tick = self.current_tick;
        // =====================================================================
        // PHASE 1: Power Generation & Satisfaction Calculation (per world)
        // =====================================================================
        // Single pass per world: wake factories on networks with increased
        // satisfaction, and set bits on each segment's satisfaction_changed
        // bitmap for consumers on networks with any change (for cache sync).
        {
            let _span = info_span!("power_phase").entered();

            // Bind `pool` outside the loop so the per-world `&mut World`
            // borrow stays disjoint from `&self.pool`.
            let pool: &dyn SimulationPool = &*self.pool;
            for (_, dw) in self.worlds.iter_mut() {
                let mut any_cycle_changed = false;
                for cycle in &mut dw.power_cycles {
                    cycle.update(current_tick);
                    any_cycle_changed |= cycle.changed();
                }

                // `update_power_networks` reads cycles from `&self.power_cycles`
                // internally — no separate `cyclic_intensities` Vec needed.
                dw.update_power_networks(any_cycle_changed, current_tick, pool);

                dw.wake_and_collect_power_changes();
            }
        }

        // =====================================================================
        // PHASE 1a: Fill Active Power Buffers (per world)
        // =====================================================================
        {
            for (_, dw) in self.worlds.iter_mut() {
                if dw.active_power_buffer_arrays.alive_count() > 0 {
                    let _span = info_span!("fill_active_power_buffers").entered();
                    dw.fill_active_power_buffers();
                }
                dw.sanity_check_power();
            }
        }
    }

    /// Runs the **drone-free, `NetworkOutputs`-free** back half of the
    /// closed deterministic core tick (factory-spatial Step 5c-i-b):
    /// the `&self` parallel segment wave + research-counter merge. `pub`
    /// STAY-core seam (see [`Self::run_closed_tick_core_pre`]). Body
    /// byte-verbatim from the former `run_closed_tick` parallel-dispatch
    /// and merge-research blocks; `current_tick` / `world_count` are
    /// rebound from `self` (constant during the tick — identical
    /// values, byte-neutral). The drone pre-drain (driver-extracted)
    /// runs strictly before this; the drone post-gen and cleanup-merge
    /// strictly after — the exact prior `run_closed_tick` interleave.
    ///
    /// Execution model:
    /// - Segments are bin-partitioned by `segment_id % worker_count`.
    ///   Each worker locks its bin's segments and runs them. Bins are
    ///   stable as long as the segment set and worker count are
    ///   unchanged, so each segment runs on the same OS thread every
    ///   tick (cache affinity).
    /// - Power networks are held under read-guards for the full pass.
    ///   The guards' lifetimes are captured by the closure via the
    ///   scoped dispatch contract — no `Arc` cloning required.
    pub fn run_closed_tick_core_wave(&mut self) {
        let _span = info_span!("closed_tick_core_wave").entered();
        let current_tick = self.current_tick;

        // Per-segment power lookups read directly off the `&PowerNetwork`
        // ref tables built below — no precomputed `Vec<u64>` snapshots.
        // `PowerNetworkId` is world-local, so each world gets its own
        // `Vec<&PowerNetwork>` indexed by `network_id.0`; per-segment
        // dispatch through `segment_to_world` picks the right one.
        let world_count = self.worlds.capacity();
        // ---- &self parallel dispatch ------------------------------------

        let worker_count = self.pool.worker_count();

        // Partition segment arcs into per-worker bins. Bin entries hold
        // `&Arc<Mutex<Segment>>` (not cloned `Arc`s): the originals live
        // on `self.worlds[wid].segments` and outlive the pool dispatch,
        // so there's no reason to bump refcounts N times per tick.
        //
        // Each bin entry carries the segment's owning `WorldId` so the
        // closure can dispatch power lookups through the right per-world
        // `net_refs_by_world` slice.
        type SegmentBinEntry<'a> = (WorldId, &'a Arc<Mutex<Segment>>);
        let mut segment_bins: Vec<Vec<SegmentBinEntry<'_>>> =
            (0..worker_count).map(|_| Vec::new()).collect();
        for (id, arc) in self.all_segments_with_ids() {
            let world = *self
                .segment_to_world
                .get(&id)
                .expect("segment_to_world out of sync with worlds");
            segment_bins[id.idx() % worker_count].push((world, arc));
        }

        // Drone scheduling is no longer interleaved here — it ran
        // sequentially in `run()` before this closed tick. Every worker
        // now runs only its own segment bin (the segment pass is the
        // sole remaining parallelism).

        // Build per-world index-addressed ref tables pointing directly into
        // each world's `power_networks`. Factories look networks up by
        // `network_id.0` as an index, so arbitrary iteration order would
        // mis-map them. Mutation of any map is a compile error through the
        // `&World` borrow for the lifetime of these tables.
        //
        // `dummy_power` fills slots with no live network. It uses
        // `placeholder_full_satisfaction()` (not `new()`) so consumers attached
        // to non-existent networks are treated as fully satisfied — preserves
        // the prior `collect_network_satisfactions` `POWER_SCALE` default now
        // that segments read satisfaction directly off these refs.
        let dummy_power = PowerNetwork::placeholder_full_satisfaction();
        let mut net_refs_by_world: Vec<Vec<&PowerNetwork>> =
            (0..world_count).map(|_| Vec::new()).collect();
        for (wid, w) in self.worlds.iter() {
            let max_idx = w
                .power_networks
                .keys()
                .map(|id| id.0 as usize + 1)
                .max()
                .unwrap_or(0);
            let mut refs: Vec<&PowerNetwork> = vec![&dummy_power; max_idx];
            for (id, net) in w.power_networks.iter() {
                let i = id.0 as usize;
                if i < max_idx {
                    refs[i] = net;
                }
            }
            net_refs_by_world[wid.idx()] = refs;
        }

        // Pre-bind field references so the closure captures individual
        // fields of `self` rather than `self` itself. This keeps the
        // concurrent borrows of `self.pool` (for `run_per_worker`) and
        // the other fields disjoint.
        let pool: &dyn SimulationPool = &*self.pool;
        let stack_size_config = &self.stack_size_config;
        let slot_limit_registry = &self.slot_limit_registry;
        let segment_bins_ref = &segment_bins;
        let net_refs_by_world_ref: &[Vec<&PowerNetwork>] = &net_refs_by_world;

        {
            let _span = info_span!("parallel_wave").entered();
            pool.run_per_worker(&|worker_idx| {
                for (wid, segment_arc) in &segment_bins_ref[worker_idx] {
                    let mut segment = segment_arc.lock().expect("segment lock poisoned");
                    Self::prepare_and_run_segment(
                        &mut segment,
                        &net_refs_by_world_ref[wid.idx()],
                        current_tick,
                        stack_size_config,
                        slot_limit_registry,
                    );
                }
            });
        }

        // Release the per-world ref tables' borrow on `power_networks`
        // so subsequent &mut self work (research merge, outgoing-request
        // generation) can freely touch other fields.
        drop(net_refs_by_world);

        // ---- &mut self post-work ----------------------------------------

        // Merge research counters produced this tick. Direct field access on
        // `self.worlds` keeps the segment-iteration borrow disjoint from
        // `&mut self.research_accumulator`, so no Vec scratch is needed.
        {
            let _span = info_span!("merge_research_counters").entered();
            for (_, w) in self.worlds.iter() {
                for arc in w.segments.values() {
                    let segment = arc.lock().expect("segment lock poisoned");
                    for (rt, &amount) in segment.research_counters() {
                        *self.research_accumulator.entry(rt).or_insert(0) += amount;
                    }
                }
            }
        }
    }

    /// Advances the simulation clock by one tick (factory-spatial Step
    /// 5c-i-b — the extracted `current_tick.wrapping_add(1)`). `pub`
    /// CORE seam: the driver calls it as the tick-end phase, strictly
    /// AFTER `sync_drone_queues` (which reads `current_tick`
    /// pre-increment — `step5c-design` §3.3 MF1). Value-identical to
    /// the prior end-of-`run` statement.
    pub fn advance_tick(&mut self) {
        self.current_tick = self.current_tick.wrapping_add(1);
    }

    // sync_drone_queues is in drone_coord.rs

    /// Prepares and runs a single segment.
    ///
    /// Caches per-network satisfaction and `power_delivered` from the
    /// shared `&PowerNetwork` refs (no orchestrator-side `Vec<u64>`
    /// scratch), fills station power buffers, emits wake events, and runs
    /// the segment's execution step.
    pub fn prepare_and_run_segment(
        segment: &mut Segment,
        networks: &[&PowerNetwork],
        current_tick: Ticks,
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        // Power setup — populates segment.network_satisfactions and
        // segment.network_power_delivered from `networks`.
        segment.cache_network_state_from_refs(networks, current_tick);

        // Disjoint borrows so `fill_station_buffers` can read the freshly
        // cached satisfactions while also writing to `power_buffers`.
        let satisfactions = &segment.network_satisfactions;
        let woken = segment
            .power_buffers
            .fill_station_buffers(satisfactions, networks);
        for consumer in woken {
            let crate::power::PowerConsumerType::Station(station_id) = consumer;
            segment.wake_station(station_id);
        }

        // Run segment — fluid networks are segment-local and updated within run().
        // Per-tick sync bitmaps are populated during run().
        segment.run(networks, stack_size_config, slot_limit_registry);
    }
}

// =========================================================================
// Universe Snapshot (Serialization / Deserialization)
// =========================================================================

impl Universe {
    /// Creates a serializable snapshot of the entire Universe state.
    ///
    /// Locks all `Arc<Mutex<T>>` / `Arc<RwLock<T>>` wrappers and clones
    /// their contents into owned values. Call during a sync barrier (no
    /// concurrent segment execution) for consistent state.
    pub fn snapshot(&self) -> super::snapshot::UniverseSnapshot {
        assert!(
            self.pending_drone_demand_expirations.is_empty() && self.structural_log.is_empty(),
            "Universe::snapshot called mid-tick — mutation apply populated \
             the drone-cleanup buffer / structural log but `run()` has not \
             yet drained + consumed it (factory-spatial Step 5c-i-b: a \
             station-removal commit appends to `structural_log`; the \
             tick-start drain in `run()` runs `consume_structural`, which \
             then populates + drains `pending_drone_demand_expirations` \
             within that same `run()` — so a capture between a direct \
             apply and the next `run()` would read pre-consume \
             `drone_networks`/`pending_requests`, diverging from the \
             post-consume state HEAD captured at commit time). Snapshots \
             are only valid between ticks; call `run()` before snapshotting."
        );

        let segments: Vec<_> = self
            .segment_ids()
            .map(|id| {
                let seg = self.segment_arc(id).unwrap().lock().unwrap().clone();
                (id, seg)
            })
            .collect();

        let worlds: Vec<_> = self
            .worlds
            .iter()
            .map(|(id, world)| (id, world.snapshot()))
            .collect();

        super::snapshot::UniverseSnapshot {
            worlds,
            segments,
            segment_to_world: self.segment_to_world.clone(),
            current_tick: self.current_tick,
            stack_size_config: self.stack_size_config.clone(),
            slot_limit_registry: self.slot_limit_registry.clone(),
            research_accumulator: self.research_accumulator.clone(),
            research_caps: self.research_caps.clone(),
            research_blocked_bitmap: self.research_blocked_bitmap.clone(),
            next_segment: self.next_segment,
        }
    }

    /// Spatial-tier sibling of [`Self::snapshot`] (factory-spatial Step
    /// 5a-ii). Extracts the drone/spatial serialized surface that left
    /// [`UniverseSnapshot`](super::snapshot::UniverseSnapshot) into a
    /// [`SpatialSnapshot`](super::spatial_snapshot::SpatialSnapshot).
    /// Paired with `snapshot()` in the save blob
    /// (`SaveBlob`) and in the
    /// combined [`Self::state_hash`]. The reads are **identical** to
    /// the pre-5a-ii monolithic `snapshot()` drone reads, in the
    /// **identical** order — only grouped into this second struct.
    pub fn spatial_snapshot(&self) -> super::spatial_snapshot::SpatialSnapshot {
        assert!(
            self.pending_drone_demand_expirations.is_empty() && self.structural_log.is_empty(),
            "Universe::spatial_snapshot called mid-tick — mutation apply \
             populated the drone-cleanup buffer / structural log but \
             `run()` has not yet drained + consumed it (factory-spatial \
             Step 5c-i-b — see `Universe::snapshot`'s guard for the full \
             rationale). Snapshots are only valid between ticks; call \
             `run()` before snapshotting."
        );

        let drone_networks: Vec<_> = self
            .drone_networks
            .iter()
            .map(|(id, arc)| {
                let net = arc.lock().expect("drone network lock poisoned").clone();
                (id, net)
            })
            .collect();

        // Built with the **same `self.segment_ids()` iterator** as
        // `snapshot()`'s `segments` ⇒ identical world-major /
        // ascending-`SegmentId`-within-world order. This is the
        // §2-pinned ordering: the drone bytes simply moved out of each
        // serialized `Segment` into this sibling `Vec` (factory-spatial
        // Step 5a-i, Blocker B) — value- and order-identical.
        let segment_spatial: Vec<_> = self
            .segment_ids()
            .map(|id| {
                let sp = self
                    .segment_spatial
                    .get(&id)
                    .expect("segment_spatial entry missing for live segment")
                    .lock()
                    .expect("spatial lock poisoned")
                    .clone();
                (id, sp)
            })
            .collect();

        super::spatial_snapshot::SpatialSnapshot {
            drone_networks,
            drone_network_generations: self.drone_network_generations.clone(),
            transport_cost_registry: self.transport_cost_registry.clone(),
            drone_apply_delay: self.drone_apply_delay,
            pending_demand_expired_applies: self.pending_demand_expired_applies.clone(),
            segment_spatial,
        }
    }

    /// Builds a [`UniverseContext`] capturing the universe-tier
    /// non-spatial fields. The drone/spatial half ships alongside it as
    /// a [`SpatialUniverseContext`](super::spatial_snapshot::SpatialUniverseContext)
    /// via [`Self::spatial_universe_context`] (factory-spatial Step
    /// 5a-ii).
    ///
    /// `research_accumulator` is intentionally not carried — see the
    /// type-level rustdoc on [`UniverseContext`] for the eventually-
    /// consistent rationale.
    ///
    /// [`UniverseContext`]: super::snapshot::UniverseContext
    pub fn universe_context_snapshot(&self) -> super::snapshot::UniverseContext {
        assert!(
            self.pending_drone_demand_expirations.is_empty() && self.structural_log.is_empty(),
            "Universe::universe_context_snapshot called mid-tick — mutation \
             apply populated the drone-cleanup buffer / structural log but \
             `run()` has not yet drained + consumed it (factory-spatial \
             Step 5c-i-b — see `Universe::snapshot`'s guard for the full \
             rationale). Snapshots are only valid between ticks; call `run()` \
             before snapshotting."
        );

        let worlds: Vec<(WorldId, WorldCoords)> = self
            .worlds
            .iter()
            .map(|(id, world)| (id, world.coords()))
            .collect();

        super::snapshot::UniverseContext {
            current_tick: self.current_tick,
            stack_size_config: self.stack_size_config.clone(),
            slot_limit_registry: self.slot_limit_registry.clone(),
            research_caps: self.research_caps.clone(),
            research_blocked_bitmap: self.research_blocked_bitmap.clone(),
            worlds,
            next_segment: self.next_segment,
        }
    }

    /// Spatial-tier sibling of [`Self::universe_context_snapshot`]
    /// (factory-spatial Step 5a-ii). The bare extractor: leaves
    /// [`SpatialUniverseContext::assigned_worlds`](super::spatial_snapshot::SpatialUniverseContext::assigned_worlds)
    /// empty (per-recipient subscription is server-state, not universe-
    /// state) and fills
    /// [`SpatialUniverseContext::active_flights_projection`](super::spatial_snapshot::SpatialUniverseContext::active_flights_projection)
    /// with the full `Universe::active_flights` registry. Per-client
    /// filtering happens at the server boundary in Phase 2B's
    /// `build_universe_context_snapshot` wrapper. The reads are
    /// **identical** to the pre-5a-ii monolithic
    /// `universe_context_snapshot()` drone reads, in the **identical**
    /// order — only grouped into this second struct + wire envelope.
    ///
    /// [`SpatialUniverseContext`]: super::spatial_snapshot::SpatialUniverseContext
    pub fn spatial_universe_context(&self) -> super::spatial_snapshot::SpatialUniverseContext {
        assert!(
            self.pending_drone_demand_expirations.is_empty() && self.structural_log.is_empty(),
            "Universe::spatial_universe_context called mid-tick — mutation \
             apply populated the drone-cleanup buffer / structural log but \
             `run()` has not yet drained + consumed it (factory-spatial \
             Step 5c-i-b — see `Universe::snapshot`'s guard for the full \
             rationale). Snapshots are only valid between ticks; call `run()` \
             before snapshotting."
        );

        let drone_networks: Vec<(DroneNetworkId, DroneNetwork)> = self
            .drone_networks
            .iter()
            .map(|(id, arc)| (id, arc.lock().expect("drone network lock poisoned").clone()))
            .collect();

        let active_flights_projection: Vec<ActiveFlight> =
            self.active_flights.values().cloned().collect();

        super::spatial_snapshot::SpatialUniverseContext {
            last_drone_apply_tick: self.current_tick,
            transport_cost_registry: self.transport_cost_registry.clone(),
            drone_networks,
            drone_network_generations: self.drone_network_generations.clone(),
            drone_apply_delay: self.drone_apply_delay,
            pending_demand_expired_applies: self.pending_demand_expired_applies.clone(),
            active_flights_projection,
            assigned_worlds: Vec::new(),
        }
    }

    /// REPLACE-semantics apply for a [`UniverseContext`] (Phase 2A, codex
    /// F10). Overwrites every universe-tier field — including the coords
    /// of every world named in `ctx.worlds`, which differs from
    /// [`Self::ensure_world`] (which preserves existing coords). Worlds
    /// present locally but absent from `ctx.worlds` are *not* removed:
    /// world removal is a Phase 3 deliverable (see
    /// `.tmp/server-impl/phase-2-impl-notes.md` §"Out of scope").
    ///
    /// Re-applying the same context is idempotent: the resulting state
    /// matches what was applied, byte-for-byte.
    ///
    /// `research_accumulator` is intentionally left untouched — see the
    /// type-level rustdoc on [`UniverseContext`].
    ///
    /// Per-world simulation state (segments, power networks) is *not*
    /// here; apply it via the per-world bundle path in Phase 2I.
    ///
    /// The drone/spatial half (`transport_cost_registry`,
    /// `drone_networks`, `drone_apply_delay`,
    /// `pending_demand_expired_applies`, `active_flights`) ships
    /// alongside this context as a
    /// [`SpatialUniverseContext`](super::spatial_snapshot::SpatialUniverseContext)
    /// and is applied via [`Self::apply_spatial_universe_context`]
    /// (factory-spatial Step 5a-ii). The two appliers touch disjoint
    /// `Universe` fields, so apply order between them is immaterial.
    ///
    /// [`UniverseContext`]: super::snapshot::UniverseContext
    pub fn apply_universe_context(&mut self, ctx: super::snapshot::UniverseContext) {
        self.current_tick = ctx.current_tick;
        self.stack_size_config = ctx.stack_size_config;
        self.slot_limit_registry = ctx.slot_limit_registry;
        self.research_caps = ctx.research_caps;
        self.research_blocked_bitmap = ctx.research_blocked_bitmap;
        self.next_segment = ctx.next_segment;

        // Worlds: REPLACE coords for each world in ctx; create a new
        // World with empty per-world state if it's missing locally. The
        // segments + power-tier state arrive separately via
        // `WorldSnapshotBundle` (Phase 2I); leaving them empty here is
        // intentional.
        for (world_id, coords) in ctx.worlds {
            if let Some(world) = self.worlds.get_mut(world_id) {
                world.geometry = WorldGeometry::new(coords);
            } else {
                self.worlds
                    .insert(world_id, World::new_with_coords(world_id, coords));
            }
        }

        // Re-route `segment_to_world` for any segment whose owning
        // world disappeared. With REPLACE semantics on coords (not
        // world removal) this is currently a no-op — worlds are never
        // dropped here — but the cleanup keeps the contract honest if
        // a future Phase-3 deletion lands.
        self.segment_to_world
            .retain(|_, world_id| self.worlds.contains_key(*world_id));
    }

    /// Spatial-tier sibling of [`Self::apply_universe_context`]
    /// (factory-spatial Step 5a-ii). REPLACE-applies the drone/spatial
    /// universe-tier half from a
    /// [`SpatialUniverseContext`](super::spatial_snapshot::SpatialUniverseContext).
    /// The writes are **identical** to the pre-5a-ii monolithic
    /// `apply_universe_context` drone writes (the
    /// `network_config_ids` rebuild from
    /// [`DroneNetwork::transport_cost_config_id`] and the
    /// `drone_apply_delay.max(1)` floor are **verbatim**), only split
    /// into this second applier. Touches `Universe` fields disjoint
    /// from `apply_universe_context`, so apply order between them is
    /// immaterial.
    ///
    /// `active_flights` is populated from
    /// `spatial.active_flights_projection` so the render registry is
    /// immediately useful post-resync (it would otherwise rebuild only
    /// as the next tick's [`FlightInfo`] broadcasts arrive).
    ///
    /// `spatial.assigned_worlds` and `spatial.last_drone_apply_tick`
    /// are **client-only** concerns: they don't map onto fields of
    /// `Universe`, so this method does not touch them. The caller (the
    /// client's `handle_spatial_universe_context_inner`) reads them off
    /// the context and applies them to its `SimState`.
    ///
    /// [`SpatialUniverseContext`]: super::spatial_snapshot::SpatialUniverseContext
    pub fn apply_spatial_universe_context(
        &mut self,
        spatial: super::spatial_snapshot::SpatialUniverseContext,
    ) {
        self.transport_cost_registry = spatial.transport_cost_registry;
        // Phase 1.6 floor: never let `drone_apply_delay` slip below 1
        // (matches `Self::apply_spatial_snapshot` and
        // `Self::set_drone_apply_delay`).
        self.drone_apply_delay = spatial.drone_apply_delay.max(1);
        self.pending_demand_expired_applies = spatial.pending_demand_expired_applies;
        // `pending_drone_demand_expirations` is a single-tick transient
        // and is never carried on `SpatialUniverseContext`. The local
        // field remains empty after rehydrate (the snapshot-capture
        // invariant on the server guarantees it was empty at emit time
        // too).
        self.pending_drone_demand_expirations.clear();

        // Drone networks: byte-for-byte rehydrate (mirrors
        // `apply_spatial_snapshot`). Rebuilds the `network_config_ids`
        // cache from each network's `transport_cost_config_id()` rather
        // than carrying it on the wire (see the field-level rustdoc on
        // `SpatialUniverseContext::drone_networks` for the rationale).
        self.drone_networks.clear();
        self.network_config_ids.clear();
        let mut drone_network_generations = spatial.drone_network_generations;
        for (id, network) in spatial.drone_networks {
            self.network_config_ids
                .insert(id, network.transport_cost_config_id());
            self.drone_networks
                .insert(id, Arc::new(Mutex::new(network)));
            grow_generations_to_fit(&mut drone_network_generations, id.idx());
        }
        self.drone_network_generations = drone_network_generations;

        // `active_flights` is render-only. Replace the registry so the
        // post-resync renderer has every flight the server believed
        // was in flight at snapshot time. The cancellation apply path
        // tolerates a missing entry (see `apply_demand_expired`), so a
        // partial projection from a per-client filter is safe.
        self.active_flights.clear();
        for entry in spatial.active_flights_projection {
            self.active_flights
                .insert((entry.flight.network_id, entry.flight.flight_id), entry);
        }
    }

    /// Public setter for [`Self::current_tick`]. Used by the client
    /// `ResyncComplete` apply path (Phase 2J, codex C1) to
    /// unconditionally advance the universe cursor to `T_snap` once
    /// the per-world bundles have landed; before then, the wire path
    /// goes through [`Self::apply_universe_context`] (which sets
    /// `current_tick` to `ctx.current_tick`) and per-tick
    /// `Universe::run` calls. Server-side simulation **must not** use
    /// this — `Universe::run` is the only legitimate advancer of the
    /// tick cursor.
    pub fn set_current_tick(&mut self, tick: Ticks) {
        self.current_tick = tick;
    }

    /// Returns the reverse-index map `SegmentId → owning WorldId`.
    /// Used by Phase 2I's per-world bundle builder to find every
    /// segment routed to a given world.
    pub fn segment_to_world(&self) -> &BTreeMap<SegmentId, WorldId> {
        &self.segment_to_world
    }

    /// Phase 2I — extracts the per-world snapshot slice for
    /// `world_id`. Returns `None` if the world doesn't exist.
    /// Mirrors [`Self::universe_context_snapshot`] for the per-world
    /// payload — the segments and `active_flights` filter are the
    /// caller's job (Phase 2I's `build_world_snapshot_bundle` in
    /// `factory-server`).
    pub fn world_snapshot(&self, world_id: WorldId) -> Option<super::snapshot::WorldSnapshot> {
        Some(self.worlds.get(world_id)?.snapshot())
    }

    /// Phase 2I REPLACE-style applier for one world's per-world
    /// snapshot slice. Mirrors the per-world fan-out in
    /// [`Self::from_snapshot`] but addresses a single `world_id`:
    /// drops every segment currently routed to this world, swaps in
    /// the bundle's power-half state, and installs the bundle's
    /// segments fresh (with `rebuild_derived_state` so transient
    /// scratch fields are reconstructed).
    ///
    /// `world_id` must already exist on the universe (the matching
    /// [`Self::apply_universe_context`] call is the prerequisite — the
    /// universe-context apply mints the world bucket; this apply
    /// fills it). Panics if the world is absent: a Phase-2J resync
    /// stream is expected to deliver the universe-context payload
    /// *before* any per-world bundle.
    ///
    /// **Spatial half (factory-spatial Step 5a-ii)**: the per-world
    /// `active_flights` projection and the per-segment
    /// `SegmentSpatialState` install ride a sibling
    /// [`SpatialWorldBundle`](super::spatial_snapshot::SpatialWorldBundle)
    /// and are applied via [`Self::apply_spatial_world_bundle`], which
    /// the caller invokes **after** this core apply (it reads the
    /// post-apply `segment_to_world` for the flight-evict membership
    /// set). This method returns the `existing_segments` it dropped so
    /// the spatial applier can reproduce the exact evict set without
    /// re-deriving the (now-gone) old segments.
    ///
    /// **Pending mutations and handle mappings (wire payload only)**:
    /// `WorldSnapshotBundle` carries `pending_segment_mutations`,
    /// `pending_world_mutations`, and `handle_id_mappings`. Those are
    /// SimState concerns and the client applies them to its own
    /// bookkeeping; this method consumes only the Universe-side
    /// slice. Phase 2J wires the SimState side.
    pub fn apply_world_snapshot(
        &mut self,
        world_id: WorldId,
        world_snapshot: super::snapshot::WorldSnapshot,
        segments: Vec<(SegmentId, super::segment::Segment)>,
    ) -> Result<Vec<SegmentId>, ApplyWorldSnapshotError> {
        // Verify the world exists up front so we can return a typed
        // error instead of panicking. Subscribe-driven resync minted
        // the bucket via `ensure_world` on the prior
        // `ReceiveWorldSubscribed`; full resync minted it via
        // `apply_universe_context`. A bundle for an unknown world
        // means a misordered or replayed wire stream.
        if !self.worlds.contains_key(world_id) {
            return Err(ApplyWorldSnapshotError::WorldNotFound { world_id });
        }

        // Drop the segment_to_world index entries for the segments
        // currently routed to this world. Iterate-then-drain to avoid
        // a simultaneous read+write on `worlds` / `segment_to_world`.
        // (The lockstep `segment_spatial` drop moved to
        // `apply_spatial_world_bundle` in 5a-ii — disjoint
        // universe-owned map, so final state is order-independent.)
        let existing_segments: Vec<SegmentId> = self
            .worlds
            .get(world_id)
            .map(|w| w.segment_ids_cache.iter().copied().collect())
            .unwrap_or_default();
        for seg_id in &existing_segments {
            self.segment_to_world.remove(seg_id);
        }

        // Update `segment_to_world` for the bundle's segments first
        // so the subsequent `&mut World` borrow stays disjoint from
        // the index for the rest of the function.
        for (id, _) in &segments {
            self.segment_to_world.insert(*id, world_id);
        }

        let world = self
            .worlds
            .get_mut(world_id)
            .expect("checked above via contains_key");
        world.segments.clear();
        world.segment_ids_cache.clear();

        // Replace power half from the bundle (mirrors
        // `from_snapshot`'s per-world block).
        let mut power_network_generations = world_snapshot.power_network_generations;
        world.power_networks = DenseMap::new();
        for (id, network) in world_snapshot.power_networks {
            world.power_networks.insert(id, network);
            grow_generations_to_fit(&mut power_network_generations, id.idx());
        }
        world.power_network_generations = power_network_generations;
        world.power_node_graph = world_snapshot.power_node_graph;
        world.energy_buffer_arrays = world_snapshot.energy_buffer_arrays;
        world.node_buffers = world_snapshot.node_buffers;
        world.passive_consumer_arrays = world_snapshot.passive_consumer_arrays;
        world.node_passive_consumers = world_snapshot.node_passive_consumers;
        world.active_power_buffer_arrays = world_snapshot.active_power_buffer_arrays;
        world.node_active_buffers = world_snapshot.node_active_buffers;
        world.passive_generator_arrays = world_snapshot.passive_generator_arrays;
        world.node_passive_generators = world_snapshot.node_passive_generators;
        world.cyclic_generator_arrays = world_snapshot.cyclic_generator_arrays;
        world.node_cyclic_generators = world_snapshot.node_cyclic_generators;
        world.power_cycles = world_snapshot.power_cycles;
        world.geometry = WorldGeometry::new(world_snapshot.coords);

        // Install bundle segments fresh. World borrow stays alive
        // for the whole loop — no inner re-fetch / unwrap needed.
        for (id, mut segment) in segments {
            segment.rebuild_derived_state();
            world.segments.insert(id, Arc::new(Mutex::new(segment)));
            world.segment_ids_cache.insert(id);
        }

        Ok(existing_segments)
    }

    /// Spatial-tier sibling of [`Self::apply_world_snapshot`]
    /// (factory-spatial Step 5a-ii). Applies the per-world drone/spatial
    /// half from a
    /// [`SpatialWorldBundle`](super::spatial_snapshot::SpatialWorldBundle):
    /// the `active_flights` evict-then-upsert and the per-segment
    /// `SegmentSpatialState` install. The writes are **identical** to
    /// the pre-5a-ii monolithic `apply_world_snapshot` spatial writes,
    /// only split into this second applier.
    ///
    /// **Must be called after** [`Self::apply_world_snapshot`] for the
    /// same `world_id`, passing the `existing_segments` that method
    /// returned: the flight-evict membership set is `existing_segments`
    /// ∪ the post-apply `segment_to_world` entries for `world_id`, and
    /// `apply_world_snapshot` is what populates the latter.
    ///
    /// `active_flights_touching_world` is the Phase-2I-specific render
    /// projection — flights whose `src.world` or `dst.world` matches
    /// `world_id`; each is upserted into `Universe::active_flights`,
    /// mirroring the per-recipient filter from
    /// `apply_spatial_universe_context`. Idempotent on re-apply.
    ///
    /// The bundle's `pending_demand_expired_applies_touching_world` is
    /// **not** consumed here — the client forwards each self-contained
    /// `CancelOp` to [`Self::queue_cancel`] (the pre-5a-ii
    /// monolithic-bundle path, element type now `CancelOp`).
    pub fn apply_spatial_world_bundle(
        &mut self,
        world_id: WorldId,
        existing_segments: &[SegmentId],
        active_flights_touching_world: Vec<ActiveFlight>,
        segment_spatial_touching_world: Vec<(SegmentId, SegmentSpatialState)>,
    ) {
        // Drop the old segments' scheduler-facing spatial entries in
        // lockstep with the `world.segments.clear()` that
        // `apply_world_snapshot` performed (factory-spatial Step 5a-i,
        // Blocker B): pre-B1 this state rode embedded in each `Segment`
        // that REPLACE wipes.
        for seg_id in existing_segments {
            self.segment_spatial.remove(seg_id);
        }

        // Install the bundle's per-segment scheduler-facing spatial
        // state in lockstep with the segments `apply_world_snapshot`
        // installed (factory-spatial Step 5a-i, Blocker B): pre-B1 this
        // rode embedded in each `Segment`; B1 split it onto the
        // bundle's `segment_spatial_touching_world` sibling (built in
        // the same ascending-`SegmentId`/`world_id` order — see
        // `Universe::segment_spatial_touching_world`).
        for (id, sp) in segment_spatial_touching_world {
            self.segment_spatial.insert(id, Mutex::new(sp));
        }

        // Evict pre-existing flight entries touching this world
        // before upsert. Without this, flights that ended /
        // cancelled on the server between snapshot windows persist
        // as ghost entries (renderer iterates `active_flights` and
        // draws drones that no longer exist server-side). Other
        // worlds' projections are intentionally preserved — this
        // apply is per-world, and full-resync uses
        // `apply_spatial_universe_context` which `clear()`s the
        // registry.
        //
        // Test membership against the union of (old segments removed
        // from this world) and (new segments installed by the
        // bundle). Old segments are gone from `segment_to_world` by
        // now (dropped in `apply_world_snapshot`), so we use the
        // explicit `existing_segments` set it returned.
        let mut world_segments: std::collections::BTreeSet<SegmentId> =
            existing_segments.iter().copied().collect();
        // The new segment IDs were inserted into `segment_to_world`
        // by `apply_world_snapshot` pointing to `world_id`; collect
        // them back out for membership testing.
        for (&seg_id, &assigned) in &self.segment_to_world {
            if assigned == world_id {
                world_segments.insert(seg_id);
            }
        }
        self.active_flights.retain(|_, af| {
            !world_segments.contains(&af.flight.src.segment)
                && !world_segments.contains(&af.flight.dst.segment)
        });
        for entry in active_flights_touching_world {
            self.active_flights
                .insert((entry.flight.network_id, entry.flight.flight_id), entry);
        }
    }

    /// Returns a 64-bit hash of the canonical universe state.
    ///
    /// MVP implementation: serializes the combined
    /// `SaveBlob``{ snapshot(),
    /// spatial_snapshot() }` via rkyv and hashes the resulting bytes
    /// with xxh3. Correct by construction — anything excluded from
    /// `UniverseSnapshot` **and** `SpatialSnapshot` (e.g. `#[rkyv(with =
    /// Skip)]` fields and state rebuilt by `rebuild_derived_state`) is
    /// correctly excluded from the hash.
    ///
    /// factory-spatial Step 5a-ii moved the drone/spatial state out of
    /// `UniverseSnapshot` into `SpatialSnapshot`; hashing the combined
    /// blob (the same blob `to_save_bytes` serializes) keeps the parity
    /// oracle's `state_traj` covering the spatial state after the split
    /// (a coverage regression otherwise — `state_traj` re-records once
    /// for this intentional rkyv-shape change).
    ///
    /// Intended for determinism tests and lockstep desync detection.
    /// *Canonical-but-slow*: allocates the full serialized buffer on
    /// every call. An incremental cached-hash follow-up that preserves
    /// this signature is tracked in gh #67.
    pub fn state_hash(&self) -> u64 {
        let blob = super::spatial_snapshot::SaveBlob {
            universe: self.snapshot(),
            spatial: self.spatial_snapshot(),
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&blob)
            .expect("SaveBlob rkyv serialization is infallible for valid worlds");
        xxhash_rust::xxh3::xxh3_64(&bytes)
    }

    /// Returns the per-world hash for a single world, or `None` if no
    /// world with `id` exists. Thin convenience over
    /// [`World::state_hash`] for callers that hold only a [`WorldId`]
    /// (e.g. the desync-detection path on the client side). See
    /// [`World::state_hash`] for coverage and quiescence requirements.
    pub fn world_state_hash(&self, id: WorldId) -> Option<u64> {
        self.worlds.get(id).map(|w| w.state_hash())
    }

    /// Reconstructs a server-mode `Universe` from a deserialized
    /// snapshot. Used for save/load and listen-host single-shared-universe
    /// boot; client-side full-universe rehydrate was decommissioned in
    /// Phase 2L (resync now ships `UniverseContext` + per-world
    /// `WorldSnapshotBundle`s via the Phase-2J stream).
    ///
    /// Wraps segments in `Arc<Mutex<_>>`, networks in `Arc<RwLock<_>>` /
    /// `Arc<Mutex<_>>`, and calls `rebuild_derived_state()` on each segment
    /// to reconstruct scratch/cache fields that were skipped during
    /// serialization.
    ///
    /// Uses sequential execution (single-threaded). Reconstruct via
    /// [`Universe::new_with_threads`] or [`Universe::new_with_pool`]
    /// afterwards if parallel execution is needed.
    pub fn from_snapshot(snapshot: super::snapshot::UniverseSnapshot) -> Self {
        let mut worlds: DenseMap<WorldId, World> = DenseMap::new();

        // Restore each world at its original `WorldId`. `DenseMap::insert`
        // preserves externally-assigned keys, including any free-list gaps
        // that may exist in future once world removal is supported. An
        // empty `snapshot.worlds` round-trips to an empty universe; that's
        // the new contract since `Universe::new` no longer auto-allocates
        // a default world.
        for (world_id, world_snapshot) in snapshot.worlds {
            let mut world = World::new_with_coords(world_id, world_snapshot.coords);

            let mut power_network_generations = world_snapshot.power_network_generations;
            for (id, network) in world_snapshot.power_networks {
                world.power_networks.insert(id, network);
                grow_generations_to_fit(&mut power_network_generations, id.idx());
            }
            world.power_network_generations = power_network_generations;
            world.power_node_graph = world_snapshot.power_node_graph;
            world.energy_buffer_arrays = world_snapshot.energy_buffer_arrays;
            world.node_buffers = world_snapshot.node_buffers;
            world.passive_consumer_arrays = world_snapshot.passive_consumer_arrays;
            world.node_passive_consumers = world_snapshot.node_passive_consumers;
            world.active_power_buffer_arrays = world_snapshot.active_power_buffer_arrays;
            world.node_active_buffers = world_snapshot.node_active_buffers;
            world.passive_generator_arrays = world_snapshot.passive_generator_arrays;
            world.node_passive_generators = world_snapshot.node_passive_generators;
            world.cyclic_generator_arrays = world_snapshot.cyclic_generator_arrays;
            world.node_cyclic_generators = world_snapshot.node_cyclic_generators;
            world.power_cycles = world_snapshot.power_cycles;

            worlds.insert(world_id, world);
        }

        // Route each segment to its owning world via the persisted reverse
        // index. Rebuilds `World::segment_ids_cache` along the way.
        let segment_to_world = snapshot.segment_to_world;
        for (id, mut segment) in snapshot.segments {
            segment.rebuild_derived_state();
            let world_id = segment_to_world.get(&id).copied().unwrap_or_else(|| {
                panic!(
                    "snapshot segment_to_world missing entry for segment {:?}",
                    id
                )
            });
            let world = worlds.get_mut(world_id).unwrap_or_else(|| {
                panic!(
                    "snapshot segment_to_world points segment {:?} at \
                     missing world {:?}",
                    id, world_id
                )
            });
            world.segments.insert(id, Arc::new(Mutex::new(segment)));
            world.segment_ids_cache.insert(id);
        }

        // factory-spatial Step 5a-ii: the drone/spatial state left
        // `UniverseSnapshot` for the sibling `SpatialSnapshot`. This
        // core `from_snapshot` reconstructs a Universe with **empty /
        // floor-default** drone state; the caller follows with
        // `apply_spatial_snapshot(blob.spatial)` (see `from_save_bytes`)
        // to fill it. The empty defaults below match a freshly-`new()`
        // Universe (`drone_apply_delay` floor = 1,
        // `TransportCostConfigRegistry::default()`), so a bare
        // `from_snapshot` (no paired spatial apply) yields a
        // well-formed drone-free universe.
        Self {
            worlds,
            segment_to_world,
            next_segment: snapshot.next_segment,
            drone_networks: DenseMap::new(),
            drone_network_generations: Vec::new(),
            network_config_ids: DenseMap::new(),
            segment_spatial: BTreeMap::new(),
            current_tick: snapshot.current_tick,
            stack_size_config: snapshot.stack_size_config,
            slot_limit_registry: snapshot.slot_limit_registry,
            transport_cost_registry: TransportCostConfigRegistry::default(),
            research_accumulator: snapshot.research_accumulator,
            research_caps: snapshot.research_caps,
            research_blocked_bitmap: snapshot.research_blocked_bitmap,
            pool: Arc::new(ThreadPool::new(1)),
            is_client_mirror: false,
            // Single-tick transient — never carried on the snapshot.
            // The snapshot-capture invariant on the source side
            // guarantees it was empty at capture time.
            pending_drone_demand_expirations: Vec::new(),
            // Structural-log is transient between-tick scratch (drained
            // every tick at tick-start); the snapshot-capture invariant
            // guarantees it was empty at capture time — restore empty.
            structural_log: Vec::new(),
            // `active_flights` is render-only; it's omitted from
            // `UniverseSnapshot`/`SpatialSnapshot` and rebuilds
            // organically from the next `FlightInfo` broadcast.
            // Post-resync, the cancellation apply path tolerates a
            // missing registry entry by walking
            // `expired.demander_segment` (see `apply_demand_expired`).
            active_flights: BTreeMap::new(),
            // Phase 1.6 floor (matches `Universe::new`); overwritten by
            // `apply_spatial_snapshot` with `spatial.drone_apply_delay
            // .max(1)`.
            drone_apply_delay: 1,
            pending_demand_expired_applies: BTreeMap::new(),
        }
    }

    /// Spatial-tier sibling of [`Self::from_snapshot`] (factory-spatial
    /// Step 5a-ii). REPLACE-applies the drone/spatial state from a
    /// [`SpatialSnapshot`](super::spatial_snapshot::SpatialSnapshot)
    /// onto a Universe just reconstructed by `from_snapshot`. The
    /// writes — the `network_config_ids` rebuild from
    /// [`DroneNetwork::transport_cost_config_id`], the
    /// `drone_apply_delay.max(1)` floor, and the `segment_spatial`
    /// rebuild — are **verbatim** the pre-5a-ii monolithic
    /// `from_snapshot` drone reconstruction, only split into this
    /// second applier. `from_save_bytes` calls it immediately after
    /// `from_snapshot(blob.universe)` with `blob.spatial`.
    pub fn apply_spatial_snapshot(&mut self, spatial: super::spatial_snapshot::SpatialSnapshot) {
        let mut drone_networks = DenseMap::new();
        let mut network_config_ids = DenseMap::new();
        let mut drone_network_generations = spatial.drone_network_generations;
        for (id, network) in spatial.drone_networks {
            network_config_ids.insert(id, network.transport_cost_config_id());
            drone_networks.insert(id, Arc::new(Mutex::new(network)));
            grow_generations_to_fit(&mut drone_network_generations, id.idx());
        }
        self.drone_networks = drone_networks;
        self.network_config_ids = network_config_ids;
        self.drone_network_generations = drone_network_generations;
        self.transport_cost_registry = spatial.transport_cost_registry;
        self.drone_apply_delay = spatial.drone_apply_delay.max(1);
        self.pending_demand_expired_applies = spatial.pending_demand_expired_applies;

        // Rebuild `Universe.segment_spatial` from the sibling Vec
        // (factory-spatial Step 5a-i, Blocker B). Pre-B1 this state
        // rode embedded in each serialized `Segment`; now it travels in
        // `spatial.segment_spatial`, keyed back into the per-segment
        // `BTreeMap`. Iteration here is by-id install order only — the
        // IPC always reaches entries by explicit `SegmentId`, never via
        // incidental `segment_spatial` traversal (§2).
        let mut segment_spatial = BTreeMap::new();
        for (id, sp) in spatial.segment_spatial {
            segment_spatial.insert(id, Mutex::new(sp));
        }
        self.segment_spatial = segment_spatial;
    }

    /// Serializes this universe into a self-contained, versioned save blob.
    ///
    /// Returns a `Vec<u8>` containing the 8-byte magic [`SAVE_MAGIC`], a
    /// little-endian [`SAVE_VERSION`], and the gzip-compressed rkyv-encoded
    /// `SaveBlob``{ snapshot(),
    /// spatial_snapshot() }` (factory-spatial Step 5a-ii — the
    /// drone/spatial half rides the `spatial` field). The caller owns
    /// the bytes and chooses the transport (write to disk, stream over
    /// the network, store in a database, etc.). This function does not
    /// touch the filesystem.
    ///
    /// [`SAVE_MAGIC`]: super::snapshot::SAVE_MAGIC
    /// [`SAVE_VERSION`]: super::snapshot::SAVE_VERSION
    pub fn to_save_bytes(&self) -> Result<Vec<u8>, super::snapshot::SaveError> {
        use std::io::Write;

        use super::snapshot::{SAVE_MAGIC, SAVE_VERSION, SaveError};

        let blob = super::spatial_snapshot::SaveBlob {
            universe: self.snapshot(),
            spatial: self.spatial_snapshot(),
        };
        let rkyv_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&blob)
            .map_err(|e| SaveError::Rkyv(e.to_string()))?;

        let mut out = Vec::with_capacity(SAVE_MAGIC.len() + 4 + rkyv_bytes.len() / 2);
        out.extend_from_slice(SAVE_MAGIC);
        out.extend_from_slice(&SAVE_VERSION.to_le_bytes());

        let mut encoder = flate2::write::GzEncoder::new(out, flate2::Compression::default());
        encoder.write_all(&rkyv_bytes)?;
        let out = encoder.finish()?;
        Ok(out)
    }

    /// Reconstructs a `Universe` from a save blob previously produced by
    /// [`Universe::to_save_bytes`].
    ///
    /// Rejects blobs with the wrong magic or a version that does not match
    /// [`SAVE_VERSION`]. The returned universe uses a single-worker thread
    /// pool; reconstruct via [`Universe::new_with_threads`] or
    /// [`Universe::new_with_pool`] to restore parallelism.
    ///
    /// [`SAVE_VERSION`]: super::snapshot::SAVE_VERSION
    pub fn from_save_bytes(bytes: &[u8]) -> Result<Self, super::snapshot::SaveError> {
        use std::io::Read;

        use super::snapshot::{SAVE_MAGIC, SAVE_VERSION, SaveError};
        use super::spatial_snapshot::SaveBlob;

        let header_len = SAVE_MAGIC.len() + 4;
        if bytes.len() < header_len {
            return Err(SaveError::BadMagic);
        }
        if &bytes[..SAVE_MAGIC.len()] != SAVE_MAGIC {
            return Err(SaveError::BadMagic);
        }
        let mut version_bytes = [0u8; 4];
        version_bytes.copy_from_slice(&bytes[SAVE_MAGIC.len()..header_len]);
        let version = u32::from_le_bytes(version_bytes);
        if version != SAVE_VERSION {
            return Err(SaveError::VersionMismatch {
                found: version,
                expected: SAVE_VERSION,
            });
        }

        let mut decoder = flate2::read::GzDecoder::new(&bytes[header_len..]);
        let mut rkyv_bytes = Vec::new();
        decoder.read_to_end(&mut rkyv_bytes)?;

        let blob = rkyv::from_bytes::<SaveBlob, rkyv::rancor::Error>(&rkyv_bytes)
            .map_err(|e| SaveError::Rkyv(e.to_string()))?;
        let mut universe = Self::from_snapshot(blob.universe);
        universe.apply_spatial_snapshot(blob.spatial);
        Ok(universe)
    }
}

impl Default for Universe {
    fn default() -> Self {
        Self::new()
    }
}

/// Ensures `gens[idx]` is a valid slot by zero-extending the Vec if needed.
///
/// Generational sidecars must be at least as long as the highest live id for
/// their container; rkyv-restored snapshots can have shorter sidecars when the
/// snapshot was produced on an older schema.
fn grow_generations_to_fit(gens: &mut Vec<u16>, idx: usize) {
    if gens.len() <= idx {
        gens.resize(idx + 1, 0);
    }
}

#[cfg(test)]
mod storage_sidecar_tests {
    //! Tests for the `StorageArrays` per-slot generation sidecar and
    //! `Universe::validate_storage_ref` (#77). Mirrors the shape of
    //! `fluid_api::sidecar_tests` from the #76 prototype.

    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{SegmentId, StorageId, StorageRef};

    fn storage_spec() -> crate::world::mutation::StorageSpec {
        let (_, cfg) = crate::logistics::SlotLimitConfigRegistry::with_unlimited();
        crate::world::mutation::StorageSpec::new(16, cfg)
    }

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    /// Adds a storage via a mutation batch and returns its `StorageRef`.
    fn add_storage(universe: &Universe, seg_id: SegmentId) -> StorageRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        let pending = mutation.add_storage(storage_spec());
        let result = mutation.commit_default().unwrap();
        let id = result.storage(pending).unwrap();
        StorageRef::new(seg_id, id)
    }

    /// Removes a storage via a mutation batch.
    fn remove_storage(universe: &Universe, r: StorageRef) {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        mutation.remove_storage(r.local);
        mutation.commit_default().unwrap();
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (universe, seg_id) = make_world_with_segment();
        let r = add_storage(&universe, seg_id);
        assert_eq!(universe.storage_generation(r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r0 = add_storage(&universe, seg_id);
        assert_eq!(universe.storage_generation(r0), Some(0));
        remove_storage(&universe, r0);
        let r1 = add_storage(&universe, seg_id);
        assert_eq!(r1.local, r0.local, "free list should reuse the same slot");
        assert_eq!(universe.storage_generation(r1), Some(1));
    }

    #[test]
    fn repeated_reuse_bumps_monotonically() {
        let (universe, seg_id) = make_world_with_segment();
        let mut last = add_storage(&universe, seg_id);
        for expected in 1u16..=4 {
            remove_storage(&universe, last);
            last = add_storage(&universe, seg_id);
            assert_eq!(universe.storage_generation(last), Some(expected));
        }
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r = add_storage(&universe, seg_id);
        universe.validate_storage_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (universe, seg_id) = make_world_with_segment();
        let r = add_storage(&universe, seg_id);
        remove_storage(&universe, r);
        let r_new = add_storage(&universe, seg_id);
        assert_eq!(r_new.local, r.local);
        // Old ref (generation 0) is stale: server is now at 1.
        let err = universe.validate_storage_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let r = add_storage(&universe, seg_id);
        remove_storage(&universe, r);
        // Slot is freed and not yet reused — NotFound.
        let err = universe.validate_storage_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _) = make_world_with_segment();
        let bogus = StorageRef::new(SegmentId::new(999, 0), StorageId::new(0));
        let err = universe.validate_storage_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        // Segment exists but the slot index has never been allocated.
        let bogus = StorageRef::new(seg_id, StorageId::new(42));
        let err = universe.validate_storage_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn rkyv_roundtrip_preserves_sidecar_for_reused_slot() {
        // Exercises the #77 save-format bump: `Segment.storages` is now a
        // `StorageArrays` with per-slot generations in its archived shape.
        // A slot that has been freed and reused must come back from the
        // round trip with generation 1, not 0.
        let (universe, seg_id) = make_world_with_segment();
        let r0 = add_storage(&universe, seg_id);
        remove_storage(&universe, r0);
        let r1 = add_storage(&universe, seg_id);
        assert_eq!(universe.storage_generation(r1), Some(1));

        let bytes = universe.to_save_bytes().unwrap();
        let restored = Universe::from_save_bytes(&bytes).unwrap();
        assert_eq!(
            restored.storage_generation(r1),
            Some(1),
            "sidecar must survive rkyv round-trip",
        );
        // The restored universe should accept the current gen and reject
        // the pre-bump one.
        assert!(restored.validate_storage_ref(r1, 1).is_ok());
        assert!(matches!(
            restored.validate_storage_ref(r1, 0).unwrap_err(),
            StaleRefError::Mismatch { .. },
        ));
    }
}

#[cfg(test)]
mod connection_buffer_sidecar_tests {
    //! Tests for the `ConnectionBufferArrays` per-slot generation sidecar
    //! and `Universe::validate_connection_buffer_ref` (#78). Mirrors the
    //! shape of `storage_sidecar_tests` from the #77 migration.

    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{ConnectionBufferId, ConnectionBufferRef, SegmentId};

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    fn alloc_buffer(universe: &Universe, seg_id: SegmentId) -> ConnectionBufferRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let id = seg.connection_buffers_mut().allocate_input_stack();
        ConnectionBufferRef::new(seg_id, id)
    }

    fn remove_buffer(universe: &Universe, r: ConnectionBufferRef) {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        assert!(seg.connection_buffers_mut().remove(r.local));
    }

    fn current_generation(universe: &Universe, r: ConnectionBufferRef) -> Option<u16> {
        let seg_arc = universe.segment(r.segment)?;
        let seg = seg_arc.lock().unwrap();
        seg.connection_buffers().generation(r.local.idx())
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_buffer(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_buffer(&universe, seg_id);
        assert_eq!(current_generation(&universe, r0), Some(0));
        remove_buffer(&universe, r0);
        let r1 = alloc_buffer(&universe, seg_id);
        assert_eq!(r1.local, r0.local, "free list should reuse the same slot");
        assert_eq!(current_generation(&universe, r1), Some(1));
    }

    #[test]
    fn repeated_reuse_bumps_monotonically() {
        let (universe, seg_id) = make_world_with_segment();
        let mut last = alloc_buffer(&universe, seg_id);
        for expected in 1u16..=4 {
            remove_buffer(&universe, last);
            last = alloc_buffer(&universe, seg_id);
            assert_eq!(current_generation(&universe, last), Some(expected));
        }
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_buffer(&universe, seg_id);
        universe.validate_connection_buffer_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_buffer(&universe, seg_id);
        remove_buffer(&universe, r);
        let r_new = alloc_buffer(&universe, seg_id);
        assert_eq!(r_new.local, r.local);
        // Old ref (generation 0) is stale: server is now at 1.
        let err = universe.validate_connection_buffer_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_buffer(&universe, seg_id);
        remove_buffer(&universe, r);
        // Slot is freed and not yet reused — NotFound.
        let err = universe.validate_connection_buffer_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _) = make_world_with_segment();
        let bogus = ConnectionBufferRef::new(SegmentId::new(999, 0), ConnectionBufferId::new(0));
        let err = universe
            .validate_connection_buffer_ref(bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        // Segment exists but the slot index has never been allocated.
        let bogus = ConnectionBufferRef::new(seg_id, ConnectionBufferId::new(42));
        let err = universe
            .validate_connection_buffer_ref(bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn rkyv_roundtrip_preserves_sidecar_for_reused_slot() {
        // Exercises the #78 save-format bump: `ConnectionBufferId` is now
        // a narrow `u16`, so `BufferRef::Buffer` payloads inside the
        // archived segment shrink. A slot that has been freed and reused
        // must come back from the round trip with generation 1.
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_buffer(&universe, seg_id);
        remove_buffer(&universe, r0);
        let r1 = alloc_buffer(&universe, seg_id);
        assert_eq!(current_generation(&universe, r1), Some(1));

        let bytes = universe.to_save_bytes().unwrap();
        let restored = Universe::from_save_bytes(&bytes).unwrap();
        assert_eq!(
            current_generation(&restored, r1),
            Some(1),
            "sidecar must survive rkyv round-trip",
        );
        // The restored universe should accept the current gen and reject
        // the pre-bump one.
        assert!(restored.validate_connection_buffer_ref(r1, 1).is_ok());
        assert!(matches!(
            restored.validate_connection_buffer_ref(r1, 0).unwrap_err(),
            StaleRefError::Mismatch { .. },
        ));
    }

    #[test]
    fn size_of_connection_buffer_id_is_two_bytes() {
        // Pins the narrowing against accidental regression.
        assert_eq!(core::mem::size_of::<ConnectionBufferId>(), 2);
    }
}

#[cfg(test)]
mod router_sidecar_tests {
    //! Tests for the `RouterArrays` per-slot generation sidecar and
    //! `Universe::validate_router_ref` (#79). Mirrors the shape of
    //! `connection_buffer_sidecar_tests` from #78.

    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{RouterId, RouterRef, SegmentId};

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    fn alloc_router(universe: &Universe, seg_id: SegmentId) -> RouterRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let id = seg.router_arrays.add_buffer_only();
        RouterRef::new(seg_id, id)
    }

    fn remove_router(universe: &Universe, r: RouterRef) {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        assert!(seg.router_arrays.remove(r.local, None).is_some());
    }

    fn current_generation(universe: &Universe, r: RouterRef) -> Option<u16> {
        let seg_arc = universe.segment(r.segment)?;
        let seg = seg_arc.lock().unwrap();
        seg.router_arrays().generation(r.local.idx())
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_router(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_router(&universe, seg_id);
        assert_eq!(current_generation(&universe, r0), Some(0));
        remove_router(&universe, r0);
        let r1 = alloc_router(&universe, seg_id);
        assert_eq!(r1.local, r0.local, "free list should reuse the same slot");
        assert_eq!(current_generation(&universe, r1), Some(1));
    }

    #[test]
    fn repeated_reuse_bumps_monotonically() {
        let (universe, seg_id) = make_world_with_segment();
        let mut last = alloc_router(&universe, seg_id);
        for expected in 1u16..=4 {
            remove_router(&universe, last);
            last = alloc_router(&universe, seg_id);
            assert_eq!(current_generation(&universe, last), Some(expected));
        }
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_router(&universe, seg_id);
        universe.validate_router_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_router(&universe, seg_id);
        remove_router(&universe, r);
        let r_new = alloc_router(&universe, seg_id);
        assert_eq!(r_new.local, r.local);
        let err = universe.validate_router_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_router(&universe, seg_id);
        remove_router(&universe, r);
        let err = universe.validate_router_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _) = make_world_with_segment();
        let bogus = RouterRef::new(SegmentId::new(999, 0), RouterId::new(0));
        let err = universe.validate_router_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let bogus = RouterRef::new(seg_id, RouterId::new(42));
        let err = universe.validate_router_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn rkyv_roundtrip_preserves_sidecar_for_reused_slot() {
        // Exercises the #79 save-format bump: `RouterId` is now a narrow
        // `u16`, so `GraphNode::Router` and `ConnectionTarget::Router`
        // payloads inside the archived segment shrink. A slot that has
        // been freed and reused must come back with generation 1.
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_router(&universe, seg_id);
        remove_router(&universe, r0);
        let r1 = alloc_router(&universe, seg_id);
        assert_eq!(current_generation(&universe, r1), Some(1));

        let bytes = universe.to_save_bytes().unwrap();
        let restored = Universe::from_save_bytes(&bytes).unwrap();
        assert_eq!(
            current_generation(&restored, r1),
            Some(1),
            "sidecar must survive rkyv round-trip",
        );
        assert!(restored.validate_router_ref(r1, 1).is_ok());
        assert!(matches!(
            restored.validate_router_ref(r1, 0).unwrap_err(),
            StaleRefError::Mismatch { .. },
        ));
    }

    #[test]
    fn size_of_router_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<RouterId>(), 2);
    }
}

#[cfg(test)]
mod belt_sidecar_tests {
    //! Tests for the `BeltSleepArrays` per-slot generation sidecar and
    //! `Universe::validate_belt_ref` (#80). Mirrors the shape of
    //! `router_sidecar_tests` from #79. Additional coverage for the
    //! atomicity-with-`wake_at_tick` invariant: a reused slot must not
    //! inherit the prior occupant's wake schedule.
    use super::*;
    use crate::logistics::Belt;
    use crate::utils::WakeableArrays;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{
        BeltDistance, BeltId, BeltRef, BeltSpeed, ITEM_SIZE, SegmentId, TICK_NEVER,
    };

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    fn tiny_belt() -> Belt {
        Belt::new(
            (5 * ITEM_SIZE as u32) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
        )
    }

    fn alloc_belt(universe: &Universe, seg_id: SegmentId) -> BeltRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let id = seg.add_belt(tiny_belt());
        BeltRef::new(seg_id, id)
    }

    fn remove_belt(universe: &Universe, r: BeltRef) {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        assert!(seg.belt_sleep_arrays.remove(r.local, None));
    }

    fn current_generation(universe: &Universe, r: BeltRef) -> Option<u16> {
        let seg_arc = universe.segment(r.segment)?;
        let seg = seg_arc.lock().unwrap();
        seg.belt_sleep_arrays().generation(r.local.idx())
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_belt(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_belt(&universe, seg_id);
        assert_eq!(current_generation(&universe, r0), Some(0));
        remove_belt(&universe, r0);
        let r1 = alloc_belt(&universe, seg_id);
        assert_eq!(r1.local, r0.local, "free list should reuse the same slot");
        assert_eq!(current_generation(&universe, r1), Some(1));
    }

    #[test]
    fn repeated_reuse_bumps_monotonically() {
        let (universe, seg_id) = make_world_with_segment();
        let mut last = alloc_belt(&universe, seg_id);
        for expected in 1u16..=4 {
            remove_belt(&universe, last);
            last = alloc_belt(&universe, seg_id);
            assert_eq!(current_generation(&universe, last), Some(expected));
        }
    }

    #[test]
    fn reused_slot_gets_fresh_wake_at_tick() {
        // Atomicity-with-wake invariant: when a slot is tombstoned, its
        // `wake_at_tick` is reset; when reallocated, `add` re-seeds it
        // from `current_tick + 1`. A new belt occupying a reused slot
        // must never inherit the prior occupant's wake schedule.
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_belt(&universe, seg_id);
        // Schedule r0 far in the future. `wake` has only-if-earlier
        // semantics, so clear the fresh post-add wake first.
        {
            let seg_arc = universe.segment(seg_id).unwrap();
            let mut seg = seg_arc.lock().unwrap();
            seg.belt_sleep_arrays.clear_scheduled_wake(r0.local);
            seg.belt_sleep_arrays.wake(r0.local, 1_000_000, None);
            assert_eq!(seg.belt_sleep_arrays.get_wake_at_tick(r0.local), 1_000_000);
        }
        remove_belt(&universe, r0);
        // After removal, the slot's wake is cleared.
        {
            let seg_arc = universe.segment(seg_id).unwrap();
            let seg = seg_arc.lock().unwrap();
            assert_eq!(
                seg.belt_sleep_arrays.get_wake_at_tick(r0.local),
                TICK_NEVER,
                "tombstoned slot must reset wake_at_tick",
            );
        }
        let r1 = alloc_belt(&universe, seg_id);
        assert_eq!(r1.local, r0.local);
        // The reused slot has a fresh wake from `add` (current_tick + 1),
        // not the stale 1_000_000 schedule from r0.
        let seg_arc = universe.segment(seg_id).unwrap();
        let seg = seg_arc.lock().unwrap();
        let wake = seg.belt_sleep_arrays.get_wake_at_tick(r1.local);
        assert!(
            wake < 1_000_000,
            "reused slot must not inherit stale wake_at_tick (got {wake})",
        );
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_belt(&universe, seg_id);
        universe.validate_belt_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_belt(&universe, seg_id);
        remove_belt(&universe, r);
        let r_new = alloc_belt(&universe, seg_id);
        assert_eq!(r_new.local, r.local);
        let err = universe.validate_belt_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_belt(&universe, seg_id);
        remove_belt(&universe, r);
        let err = universe.validate_belt_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _) = make_world_with_segment();
        let bogus = BeltRef::new(SegmentId::new(999, 0), BeltId::new(0));
        let err = universe.validate_belt_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let bogus = BeltRef::new(seg_id, BeltId::new(42));
        let err = universe.validate_belt_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn rkyv_roundtrip_preserves_sidecar_for_reused_slot() {
        // Exercises the #80 save-format bump: `BeltId` is now a narrow
        // `u16`, so `ExecutionStep::Belt`, `GraphEdge.belt`, and other
        // `BeltId`-bearing payloads shrink. A slot that has been freed
        // and reused must come back with generation 1.
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_belt(&universe, seg_id);
        remove_belt(&universe, r0);
        let r1 = alloc_belt(&universe, seg_id);
        assert_eq!(current_generation(&universe, r1), Some(1));

        let bytes = universe.to_save_bytes().unwrap();
        let restored = Universe::from_save_bytes(&bytes).unwrap();
        assert_eq!(
            current_generation(&restored, r1),
            Some(1),
            "sidecar must survive rkyv round-trip",
        );
        assert!(restored.validate_belt_ref(r1, 1).is_ok());
        assert!(matches!(
            restored.validate_belt_ref(r1, 0).unwrap_err(),
            StaleRefError::Mismatch { .. },
        ));
    }

    #[test]
    fn size_of_belt_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<BeltId>(), 2);
    }
}

#[cfg(test)]
mod factory_sidecar_tests {
    //! Tests for the `FactoryArrays` per-slot generation sidecar and
    //! `Universe::validate_factory_ref` (#81). Mirrors the shape of
    //! `belt_sidecar_tests` from #80. Adds the "live mutation does not
    //! bump the sidecar" assertion called out in the issue body, plus
    //! the atomicity-with-`wake_at_tick` invariant for reused slots.
    use super::*;
    use crate::logistics::SlotLimitConfigRegistry;
    use crate::utils::WakeableArrays;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::mutation::FactorySpec;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{FactoryId, FactoryRef, ItemBatch, SegmentId, TICK_NEVER};

    fn make_world_with_segment() -> (Universe, SegmentId, factory_types::SlotLimitConfigId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id, cfg)
    }

    fn alloc_factory(
        universe: &Universe,
        seg_id: SegmentId,
        cfg: factory_types::SlotLimitConfigId,
    ) -> FactoryRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![],
            10,
            1,
            0,
            cfg,
        ));
        let result = mutation.commit_default().unwrap();
        let id = result.factory(pending).unwrap();
        FactoryRef::new(seg_id, id)
    }

    fn remove_factory(universe: &Universe, r: FactoryRef) {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        mutation.remove_factory(r.local);
        mutation.commit_default().unwrap();
    }

    fn current_generation(universe: &Universe, r: FactoryRef) -> Option<u16> {
        let seg_arc = universe.segment(r.segment)?;
        let seg = seg_arc.lock().unwrap();
        seg.factory_arrays().generation(r.local.idx())
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (universe, seg_id, cfg) = make_world_with_segment();
        let r = alloc_factory(&universe, seg_id, cfg);
        assert_eq!(current_generation(&universe, r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (universe, seg_id, cfg) = make_world_with_segment();
        let r0 = alloc_factory(&universe, seg_id, cfg);
        assert_eq!(current_generation(&universe, r0), Some(0));
        remove_factory(&universe, r0);
        let r1 = alloc_factory(&universe, seg_id, cfg);
        assert_eq!(r1.local, r0.local, "free list should reuse the same slot");
        assert_eq!(current_generation(&universe, r1), Some(1));
    }

    #[test]
    fn repeated_reuse_bumps_monotonically() {
        let (universe, seg_id, cfg) = make_world_with_segment();
        let mut last = alloc_factory(&universe, seg_id, cfg);
        for expected in 1u16..=4 {
            remove_factory(&universe, last);
            last = alloc_factory(&universe, seg_id, cfg);
            assert_eq!(current_generation(&universe, last), Some(expected));
        }
    }

    #[test]
    fn live_mutation_does_not_bump_sidecar() {
        // Per umbrella #72 and #76's bump policy, the sidecar is a pure
        // ABA detector — it tracks slot identity, not entity state.
        // Structural changes to a live factory (recipe change, pause,
        // resume, power-state updates) must not bump the sidecar;
        // bumps happen only on free+reuse of a slot.
        let (universe, seg_id, cfg) = make_world_with_segment();
        let r = alloc_factory(&universe, seg_id, cfg);
        assert_eq!(current_generation(&universe, r), Some(0));

        // Change the recipe on the live factory via the mutation API.
        {
            let seg_arc = universe.segment(seg_id).unwrap();
            let mut seg = seg_arc.lock().unwrap();
            let mut mutation = seg.begin_mutation();
            mutation.set_factory_recipe(
                r.local,
                crate::production::Recipe {
                    input_requirements: vec![ItemBatch {
                        item_type: 2,
                        quantity: 3,
                    }],
                    output_products: vec![],
                    fluid_inputs: vec![],
                    fluid_outputs: vec![],
                    research_contributions: vec![],
                },
                20,
            );
            mutation.commit_default().unwrap();
        }

        assert_eq!(
            current_generation(&universe, r),
            Some(0),
            "recipe change on a live factory must not bump the sidecar",
        );
    }

    #[test]
    fn reused_slot_gets_fresh_wake_at_tick() {
        // Atomicity-with-wake invariant: when a slot is tombstoned its
        // `wake_at_tick` is reset; when reallocated, `add` re-seeds it
        // from `current_tick + 1`. A new factory occupying a reused
        // slot must never inherit the prior occupant's wake schedule.
        let (universe, seg_id, cfg) = make_world_with_segment();
        let r0 = alloc_factory(&universe, seg_id, cfg);
        // Schedule r0 far in the future. `wake` has only-if-earlier
        // semantics, so clear the fresh post-add wake first.
        {
            let seg_arc = universe.segment(seg_id).unwrap();
            let mut seg = seg_arc.lock().unwrap();
            seg.factory_arrays.clear_scheduled_wake(r0.local);
            seg.factory_arrays.wake(r0.local, 1_000_000, None);
            assert_eq!(seg.factory_arrays.get_wake_at_tick(r0.local), 1_000_000);
        }
        remove_factory(&universe, r0);
        // After removal, the slot's wake is cleared.
        {
            let seg_arc = universe.segment(seg_id).unwrap();
            let seg = seg_arc.lock().unwrap();
            assert_eq!(
                seg.factory_arrays.get_wake_at_tick(r0.local),
                TICK_NEVER,
                "tombstoned slot must reset wake_at_tick",
            );
        }
        let r1 = alloc_factory(&universe, seg_id, cfg);
        assert_eq!(r1.local, r0.local);
        // The reused slot has a fresh wake from `add`, not the stale
        // 1_000_000 schedule from r0.
        let seg_arc = universe.segment(seg_id).unwrap();
        let seg = seg_arc.lock().unwrap();
        let wake = seg.factory_arrays.get_wake_at_tick(r1.local);
        assert!(
            wake < 1_000_000,
            "reused slot must not inherit stale wake_at_tick (got {wake})",
        );
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (universe, seg_id, cfg) = make_world_with_segment();
        let r = alloc_factory(&universe, seg_id, cfg);
        universe.validate_factory_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (universe, seg_id, cfg) = make_world_with_segment();
        let r = alloc_factory(&universe, seg_id, cfg);
        remove_factory(&universe, r);
        let r_new = alloc_factory(&universe, seg_id, cfg);
        assert_eq!(r_new.local, r.local);
        let err = universe.validate_factory_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (universe, seg_id, cfg) = make_world_with_segment();
        let r = alloc_factory(&universe, seg_id, cfg);
        remove_factory(&universe, r);
        let err = universe.validate_factory_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _, _) = make_world_with_segment();
        let bogus = FactoryRef::new(SegmentId::new(999, 0), FactoryId::new(0));
        let err = universe.validate_factory_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id, _) = make_world_with_segment();
        let bogus = FactoryRef::new(seg_id, FactoryId::new(42));
        let err = universe.validate_factory_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn rkyv_roundtrip_preserves_sidecar_for_reused_slot() {
        // Exercises the #81 save-format bump: `FactoryId` is now a
        // narrow `u16`, so `ExecutionStep::Node(GraphNode::Factory(_))`
        // and every `FactoryId`-bearing payload shrink. A slot that has
        // been freed and reused must come back with generation 1.
        let (universe, seg_id, cfg) = make_world_with_segment();
        let r0 = alloc_factory(&universe, seg_id, cfg);
        remove_factory(&universe, r0);
        let r1 = alloc_factory(&universe, seg_id, cfg);
        assert_eq!(current_generation(&universe, r1), Some(1));

        let bytes = universe.to_save_bytes().unwrap();
        let restored = Universe::from_save_bytes(&bytes).unwrap();
        assert_eq!(
            current_generation(&restored, r1),
            Some(1),
            "sidecar must survive rkyv round-trip",
        );
        assert!(restored.validate_factory_ref(r1, 1).is_ok());
        assert!(matches!(
            restored.validate_factory_ref(r1, 0).unwrap_err(),
            StaleRefError::Mismatch { .. },
        ));
    }

    #[test]
    fn size_of_factory_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<FactoryId>(), 2);
    }
}

#[cfg(test)]
mod power_consumer_sidecar_tests {
    //! Tests for the `StationPowerBuffers` per-slot generation sidecar
    //! and `Universe::validate_power_consumer_ref` (#82). `PowerConsumerId`
    //! is a segment-local buffer-slot handle for stations; clients
    //! don't hold `PowerConsumerRef` directly today, so this module
    //! exercises the container via the segment API rather than a
    //! mutation path. Includes a `live_mutation_does_not_bump_sidecar`
    //! case (using `consume_amount` as the live mutator). No
    //! `WakeableArrays` impl, so the `reused_slot_gets_fresh_wake_at_tick`
    //! case from prior migrations is omitted.
    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{PowerConsumerId, PowerConsumerRef, PowerNetworkId, SegmentId, StationId};

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    fn alloc_consumer(universe: &Universe, seg_id: SegmentId) -> PowerConsumerRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let id = seg.power_buffers_mut().add_station_consumer(
            Some(PowerNetworkId(0)),
            1_000,
            100,
            StationId::new(0),
        );
        drop(seg);
        PowerConsumerRef::new(seg_id, id)
    }

    fn remove_consumer(universe: &Universe, r: PowerConsumerRef) {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.power_buffers_mut().remove_consumer(r.local);
    }

    fn current_generation(universe: &Universe, r: PowerConsumerRef) -> Option<u16> {
        let seg_arc = universe.segment(r.segment)?;
        let seg = seg_arc.lock().unwrap();
        seg.power_buffers().generation(r.local.idx())
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_consumer(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_consumer(&universe, seg_id);
        remove_consumer(&universe, r0);
        let r1 = alloc_consumer(&universe, seg_id);
        assert_eq!(r1.local, r0.local, "free list should reuse the same slot");
        assert_eq!(current_generation(&universe, r1), Some(1));
    }

    #[test]
    fn repeated_reuse_bumps_monotonically() {
        let (universe, seg_id) = make_world_with_segment();
        let mut last = alloc_consumer(&universe, seg_id);
        for expected in 1u16..=4 {
            remove_consumer(&universe, last);
            last = alloc_consumer(&universe, seg_id);
            assert_eq!(current_generation(&universe, last), Some(expected));
        }
    }

    #[test]
    fn live_mutation_does_not_bump_sidecar() {
        // Per umbrella #72's bump policy, the sidecar is a pure ABA
        // detector — it tracks slot identity, not entity state.
        // Mutating a live consumer's data columns (add_energy /
        // consume_amount) must not bump the sidecar; bumps happen only
        // on free+reuse of a slot.
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_consumer(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));

        {
            let seg_arc = universe.segment(seg_id).unwrap();
            let mut seg = seg_arc.lock().unwrap();
            let buffers = seg.power_buffers_mut();
            buffers.add_energy(r.local, 500);
            assert!(buffers.consume_amount(r.local, 200));
        }

        assert_eq!(
            current_generation(&universe, r),
            Some(0),
            "live mutation on a power consumer must not bump the sidecar",
        );
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_consumer(&universe, seg_id);
        universe.validate_power_consumer_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_consumer(&universe, seg_id);
        remove_consumer(&universe, r);
        let r_new = alloc_consumer(&universe, seg_id);
        assert_eq!(r_new.local, r.local);
        let err = universe.validate_power_consumer_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_consumer(&universe, seg_id);
        remove_consumer(&universe, r);
        let err = universe.validate_power_consumer_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _) = make_world_with_segment();
        let bogus = PowerConsumerRef::new(SegmentId::new(999, 0), PowerConsumerId::new(0));
        let err = universe.validate_power_consumer_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let bogus = PowerConsumerRef::new(seg_id, PowerConsumerId::new(42));
        let err = universe.validate_power_consumer_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn size_of_power_consumer_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<PowerConsumerId>(), 2);
    }
}

#[cfg(test)]
mod station_sidecar_tests {
    //! Tests for the `SegmentStationArrays` per-slot generation sidecar
    //! and `Universe::validate_station_ref`. `StationId` is a narrow `u16`
    //! segment-local slot index.
    //!
    //! Stations use the standard `TombstonedArrays` lifecycle: `add`
    //! consumes freed slots from `free_list` (bumping the per-slot
    //! generation on reuse) and `remove_station` tombstones in place.
    //! The `NotFound` branch catches stale refs to tombstoned slots and
    //! the `Mismatch` branch catches stale refs to reused slots.
    use super::*;
    use crate::drone::config::{StationConfig, StationSlotConfig};
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_spatial_types::GlobalPosition;
    use factory_types::{DroneNetworkId, SegmentId, SlotLimitConfigId, StationId, StationRef};

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    fn test_station_config() -> StationConfig {
        StationConfig::new(
            vec![
                StationSlotConfig::supply(1, 100, false),
                StationSlotConfig::demand(2, 100),
            ],
            SlotLimitConfigId(0),
        )
        .with_drones(1)
        .with_energy_buffer_capacity(1_000)
        .with_charge_rate(10)
    }

    fn alloc_station(universe: &Universe, seg_id: SegmentId) -> StationRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.add_station(
            test_station_config(),
            GlobalPosition::at_origin(0, 0),
            DroneNetworkId(0),
            None,
        )
    }

    fn remove_station(universe: &Universe, r: StationRef) -> bool {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.port_state_mut()
            .station_arrays_mut()
            .remove_station(r.local, None)
    }

    fn current_generation(universe: &Universe, r: StationRef) -> Option<u16> {
        let seg_arc = universe.segment(r.segment)?;
        let seg = seg_arc.lock().unwrap();
        seg.port_state().station_arrays().generation(r.local.idx())
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_station(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));
    }

    #[test]
    fn remove_tombstones_slot_without_bumping() {
        // `remove_station` marks the slot dead but does not bump the
        // sidecar — the bump happens on reuse. A tombstoned-but-unreused
        // slot keeps its pre-remove generation.
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_station(&universe, seg_id);
        assert!(remove_station(&universe, r));
        assert_eq!(
            current_generation(&universe, r),
            Some(0),
            "tombstoned slot should keep its pre-remove generation until reuse",
        );
    }

    #[test]
    fn reuse_bumps_generation_and_reuses_slot_index() {
        // After remove + add, `add` pops the freed slot from the
        // `free_list` and bumps `generations[idx]` via `wrapping_add(1)`.
        // The reused slot has the same index as the removed slot but a
        // distinct generation, enabling wire-ABA detection through
        // `validate_station_ref`.
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_station(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));

        assert!(remove_station(&universe, r));

        let r2 = alloc_station(&universe, seg_id);
        assert_eq!(
            r2.local, r.local,
            "min-first reuse should hand back the same slot index",
        );
        assert_eq!(
            current_generation(&universe, r2),
            Some(1),
            "reuse should bump the generation sidecar",
        );
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_station(&universe, seg_id);
        universe.validate_station_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_station(&universe, seg_id);
        assert!(remove_station(&universe, r));
        let err = universe.validate_station_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _) = make_world_with_segment();
        let bogus = StationRef::new(SegmentId::new(999, 0), StationId::new(0));
        let err = universe.validate_station_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let bogus = StationRef::new(seg_id, StationId::new(42));
        let err = universe.validate_station_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_generation_mismatch_on_reused_slot() {
        // Real ABA path: allocate a slot, capture its generation, remove
        // it, allocate a new station (which reuses the slot and bumps
        // the generation), then try to validate the old ref. The slot
        // index still matches but the claimed generation is stale, so
        // validation hits `Mismatch`.
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_station(&universe, seg_id);
        let stale_generation = current_generation(&universe, r).unwrap();
        assert!(remove_station(&universe, r));
        let r2 = alloc_station(&universe, seg_id);
        assert_eq!(
            r2.local, r.local,
            "min-first reuse should hand back the same slot index",
        );

        let err = universe
            .validate_station_ref(r, stale_generation)
            .unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }

        // The new ref with the current generation validates cleanly.
        assert!(universe.validate_station_ref(r2, 1).is_ok());
    }

    #[test]
    fn compact_tail_drops_trailing_tombstones() {
        // Previously unreachable: `SegmentStationArrays` used
        // `compact = unsupported`, which panicked. After the stations
        // refactor, `compact_tail` walks every parallel column (including
        // the per-station `Vec<StationSlots>`) and drops trailing dead
        // slots.
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_station(&universe, seg_id);
        let r1 = alloc_station(&universe, seg_id);
        let r2 = alloc_station(&universe, seg_id);

        // Tombstone the trailing two.
        assert!(remove_station(&universe, r1));
        assert!(remove_station(&universe, r2));

        {
            let seg_arc = universe.segment(seg_id).unwrap();
            let mut seg = seg_arc.lock().unwrap();
            let arrays = seg.port_state_mut().station_arrays_mut();
            arrays.compact_tail();
            assert_eq!(arrays.len(), 1);
            assert_eq!(arrays.alive_count(), 1);
            assert_eq!(arrays.dead_count(), 0);
        }

        // r0 still validates; r1/r2 are now out of range.
        assert!(universe.validate_station_ref(r0, 0).is_ok());
        let err = universe.validate_station_ref(r1, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn rkyv_roundtrip_preserves_sidecar() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_station(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));

        let bytes = universe.to_save_bytes().unwrap();
        let restored = Universe::from_save_bytes(&bytes).unwrap();
        assert_eq!(
            current_generation(&restored, r),
            Some(0),
            "sidecar must survive rkyv round-trip",
        );
        assert!(restored.validate_station_ref(r, 0).is_ok());
    }

    #[test]
    fn size_of_station_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<StationId>(), 2);
    }
}

#[cfg(test)]
mod world_network_sidecar_tests {
    //! Tests for the `PowerNetworkId` and `DroneNetworkId` generation
    //! sidecars on `Universe` (#83 Part B). Both migrated from monotonic
    //! counters to `DenseMap::allocate` + sidecar bump via
    //! `PowerNetAlloc` / `DroneNetAlloc`. The power network path
    //! additionally exercises the merge-releases-absorbed-slot flow —
    //! before #83 Part B, absorbed networks leaked in `power_networks`
    //! as dead memory.
    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{DroneNetworkId, PowerNetworkId, SegmentId};

    // ---------- PowerNetworkId ----------

    fn make_world() -> (Universe, WorldId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        // Most power-network tests also need a segment (for factories
        // that might later attach to nodes). Add one.
        let _: SegmentId = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, world)
    }

    fn current_power_generation(universe: &Universe, id: PowerNetworkId) -> Option<u16> {
        universe
            .world_data(WorldId(0))
            .unwrap()
            .power_network_generations
            .get(id.idx())
            .copied()
    }

    #[test]
    fn power_fresh_allocate_starts_at_generation_zero() {
        let (mut universe, world) = make_world();
        let node = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let net = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(node.local)
            .expect("singleton network");
        assert_eq!(current_power_generation(&universe, net), Some(0));
    }

    #[test]
    fn power_merge_releases_absorbed_slot_and_bumps_on_reuse() {
        // Connect two singleton power nodes: the merge removes the
        // absorbed network from `power_networks`, returning its slot
        // to the free list. The next `add_power_node` reuses that slot
        // and the sidecar bumps to generation 1.
        let (mut universe, world) = make_world();
        let a = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let b = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let net_a = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(a.local)
            .unwrap();
        let net_b = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(b.local)
            .unwrap();
        assert_ne!(net_a, net_b);
        assert_eq!(current_power_generation(&universe, net_a), Some(0));
        assert_eq!(current_power_generation(&universe, net_b), Some(0));

        let result = universe
            .world_mut(a.world)
            .unwrap()
            .connect_power_nodes(a, b)
            .unwrap();
        let survivor = result.connection.resulting_network;
        let absorbed = result
            .connection
            .absorbed_network
            .expect("equal-size merge absorbs");
        assert_ne!(survivor, absorbed);

        // The absorbed slot is no longer present in power_networks.
        assert!(
            !universe
                .world_data(WorldId(0))
                .unwrap()
                .power_networks
                .contains_key(absorbed)
        );
        // The survivor is still alive with its pre-merge generation.
        assert!(
            universe
                .world_data(WorldId(0))
                .unwrap()
                .power_networks
                .contains_key(survivor)
        );
        assert_eq!(current_power_generation(&universe, survivor), Some(0));

        // Allocate a new node. PowerNetAlloc pops the freed slot and
        // bumps its generation to 1.
        let c = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let net_c = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(c.local)
            .unwrap();
        assert_eq!(
            net_c.idx(),
            absorbed.idx(),
            "free list should reuse the absorbed slot",
        );
        assert_eq!(current_power_generation(&universe, net_c), Some(1));
    }

    #[test]
    fn power_same_slot_repeat_reuse_bumps_monotonically() {
        // Repeatedly reuse the *same* slot via merge+realloc. Tracks
        // one specific slot index to avoid the DenseMap free-list
        // "pop smallest first" nondeterminism that made a multi-slot
        // variant of this test flaky.
        let (mut universe, world) = make_world();

        // Prime: create a slot we can watch. After this merge, `watch`
        // is the reused slot index for the rest of the test.
        let a = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let b = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let result = universe
            .world_mut(a.world)
            .unwrap()
            .connect_power_nodes(a, b)
            .unwrap();
        let _ = result.connection.absorbed_network.unwrap();
        let c = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let watch = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(c.local)
            .unwrap();
        assert_eq!(current_power_generation(&universe, watch), Some(1));

        // Each iteration: free `watch` by merging it into another
        // network, then the next add should reuse `watch.idx()` again
        // (it's the lowest freed slot). Generation climbs 1 per iter.
        for expected in 2u16..=4 {
            // Add a fresh singleton to give us a merge partner.
            let partner = {
                let __w = world;
                factory_types::PowerNodeRef::new(
                    __w,
                    universe.world_mut(__w).unwrap().add_power_node(),
                )
            };
            let partner_net = universe
                .world_data(WorldId(0))
                .unwrap()
                .power_node_graph
                .network_for_node(partner.local)
                .unwrap();
            // Find a node currently in the `watch` network to merge from.
            let watch_node_local = *universe
                .world_data(WorldId(0))
                .unwrap()
                .power_node_graph
                .nodes_in_network(watch)
                .first()
                .expect("watch network should have at least one node");
            let watch_node = PowerNodeRef::new(world, watch_node_local);
            // Merge watch → partner. Tiebreaker keeps larger network; if
            // equal, keeps lower id. We need `watch` to lose.
            let result = universe
                .world_mut(watch_node.world)
                .unwrap()
                .connect_power_nodes(watch_node, partner)
                .unwrap();
            let absorbed = result.connection.absorbed_network.unwrap();
            // Skip iterations where the tiebreaker saved `watch`.
            if absorbed != watch {
                // `partner_net`'s slot was released instead; the
                // invariant we care about still holds on `watch`'s
                // current occupant, but the iteration expectation
                // doesn't. Undo: re-allocate to drain the freelist
                // and continue.
                let _ = partner_net;
                continue;
            }
            // Reallocate — should reuse watch.idx() as the smallest
            // freed slot and bump its generation.
            let next = {
                let __w = world;
                factory_types::PowerNodeRef::new(
                    __w,
                    universe.world_mut(__w).unwrap().add_power_node(),
                )
            };
            let next_net = universe
                .world_data(WorldId(0))
                .unwrap()
                .power_node_graph
                .network_for_node(next.local)
                .unwrap();
            assert_eq!(
                next_net.idx(),
                watch.idx(),
                "iter {expected}: expected same slot reuse",
            );
            assert_eq!(
                current_power_generation(&universe, next_net),
                Some(expected),
                "iter {expected}: reused slot should bump to {expected}",
            );
        }
    }

    #[test]
    fn power_validate_accepts_current_generation() {
        let (mut universe, world) = make_world();
        let node = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let net = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(node.local)
            .unwrap();
        universe.validate_power_network_ref(world, net, 0).unwrap();
    }

    #[test]
    fn power_validate_rejects_merged_slot_with_not_found() {
        let (mut universe, world) = make_world();
        let a = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let b = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let net_a = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(a.local)
            .unwrap();
        let net_b = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(b.local)
            .unwrap();
        let result = universe
            .world_mut(a.world)
            .unwrap()
            .connect_power_nodes(a, b)
            .unwrap();
        let absorbed = result.connection.absorbed_network.unwrap();

        // The absorbed network is no longer in power_networks, so its
        // old stale ref resolves to NotFound.
        let err = universe
            .validate_power_network_ref(world, absorbed, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
        // The survivor is still valid.
        let survivor = if absorbed == net_a { net_b } else { net_a };
        assert!(
            universe
                .validate_power_network_ref(world, survivor, 0)
                .is_ok()
        );
    }

    #[test]
    fn power_validate_rejects_generation_mismatch_after_reuse() {
        // After a merge + reuse, validating the old ref against its
        // old (now stale) generation must return Mismatch, because the
        // slot is alive but the sidecar has advanced.
        let (mut universe, world) = make_world();
        let a = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let b = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let result = universe
            .world_mut(a.world)
            .unwrap()
            .connect_power_nodes(a, b)
            .unwrap();
        let absorbed = result.connection.absorbed_network.unwrap();

        // Reuse the slot by adding a new singleton.
        let c = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let net_c = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(c.local)
            .unwrap();
        assert_eq!(net_c.idx(), absorbed.idx());

        let err = universe
            .validate_power_network_ref(world, net_c, 0)
            .unwrap_err();
        match err {
            StaleRefError::Mismatch {
                claimed_generation,
                current_generation,
                ..
            } => {
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn power_validate_rejects_out_of_range_with_not_found() {
        let (universe, world) = make_world();
        let bogus = PowerNetworkId::new(99);
        let err = universe
            .validate_power_network_ref(world, bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn power_rkyv_roundtrip_preserves_sidecar() {
        let (mut universe, world) = make_world();
        let a = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let b = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        universe
            .world_mut(a.world)
            .unwrap()
            .connect_power_nodes(a, b)
            .unwrap();
        let c = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let net_c = universe
            .world_data(WorldId(0))
            .unwrap()
            .power_node_graph
            .network_for_node(c.local)
            .unwrap();
        assert_eq!(current_power_generation(&universe, net_c), Some(1));

        let bytes = universe.to_save_bytes().unwrap();
        let restored = Universe::from_save_bytes(&bytes).unwrap();
        assert_eq!(
            current_power_generation(&restored, net_c),
            Some(1),
            "power network sidecar must survive rkyv round-trip",
        );
        assert!(restored.validate_power_network_ref(world, net_c, 1).is_ok());
        assert!(matches!(
            restored
                .validate_power_network_ref(world, net_c, 0)
                .unwrap_err(),
            StaleRefError::Mismatch { .. },
        ));
    }

    // ---------- DroneNetworkId ----------

    fn current_drone_generation(universe: &Universe, id: DroneNetworkId) -> Option<u16> {
        universe.drone_network_generations.get(id.idx()).copied()
    }

    #[test]
    fn drone_fresh_allocate_starts_at_generation_zero() {
        let mut universe = Universe::new();
        let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let id = universe.add_drone_network();
        assert_eq!(current_drone_generation(&universe, id), Some(0));
    }

    #[test]
    fn drone_multiple_allocates_grow_sidecar_without_bumping() {
        let mut universe = Universe::new();
        let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let a = universe.add_drone_network();
        let b = universe.add_drone_network();
        let c = universe.add_drone_network();
        assert_eq!(current_drone_generation(&universe, a), Some(0));
        assert_eq!(current_drone_generation(&universe, b), Some(0));
        assert_eq!(current_drone_generation(&universe, c), Some(0));
        assert_eq!(universe.drone_network_generations.len(), 3);
    }

    #[test]
    fn drone_validate_accepts_current_generation() {
        let mut universe = Universe::new();
        let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let id = universe.add_drone_network();
        universe.validate_drone_network_ref(id, 0).unwrap();
    }

    #[test]
    fn drone_validate_rejects_generation_mismatch_on_live_slot() {
        // With no remove path today, synthesize a mismatch by claiming
        // a non-zero generation on a freshly-allocated slot.
        let mut universe = Universe::new();
        let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let id = universe.add_drone_network();
        let err = universe.validate_drone_network_ref(id, 7).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                claimed_generation,
                current_generation,
                ..
            } => {
                assert_eq!(claimed_generation, 7);
                assert_eq!(current_generation, 0);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn drone_validate_rejects_out_of_range_with_not_found() {
        let mut universe = Universe::new();
        let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let bogus = DroneNetworkId::new(99);
        let err = universe.validate_drone_network_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn drone_rkyv_roundtrip_preserves_sidecar() {
        let mut universe = Universe::new();
        let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let a = universe.add_drone_network();
        let b = universe.add_drone_network();

        let bytes = universe.to_save_bytes().unwrap();
        let restored = Universe::from_save_bytes(&bytes).unwrap();
        assert_eq!(current_drone_generation(&restored, a), Some(0));
        assert_eq!(current_drone_generation(&restored, b), Some(0));
        assert!(restored.validate_drone_network_ref(a, 0).is_ok());
        assert!(restored.validate_drone_network_ref(b, 0).is_ok());
    }
}

#[cfg(test)]
mod world_power_sidecar_tests {
    //! Tests for the per-slot generation sidecars on the five universe-level
    //! power tombstoned SoA containers and their
    //! `Universe::validate_*_ref` helpers (#83). These containers live on
    //! `Universe` directly (not on a segment), so validation does not need
    //! a segment lookup. Mirrors the shape of prior sidecar test
    //! modules; the bump-on-reuse + Validated ref flow is covered for
    //! each id in turn.
    use super::*;
    use crate::power::PowerCycle;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{
        ActivePowerBufferId, CyclicGeneratorId, EnergyBufferId, PassiveConsumerId,
        PassiveGeneratorId,
    };

    // -------------------------------------------------------------------
    // EnergyBufferId
    // -------------------------------------------------------------------

    #[test]
    fn energy_buffer_fresh_allocate_starts_at_generation_zero() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let id = universe.world_mut(world).unwrap().add_energy_buffer(1_000);
        assert_eq!(
            universe
                .world_data(WorldId(0))
                .unwrap()
                .energy_buffer_arrays
                .generation(id.idx()),
            Some(0)
        );
        universe.validate_energy_buffer_ref(world, id, 0).unwrap();
    }

    #[test]
    fn energy_buffer_slot_reuse_bumps_generation() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let id0 = universe.world_mut(world).unwrap().add_energy_buffer(1_000);
        universe
            .world_mut(world)
            .unwrap()
            .remove_energy_buffer(id0)
            .unwrap();
        let id1 = universe.world_mut(world).unwrap().add_energy_buffer(2_000);
        assert_eq!(id1.idx(), id0.idx(), "free list should reuse the slot");
        assert_eq!(
            universe
                .world_data(WorldId(0))
                .unwrap()
                .energy_buffer_arrays
                .generation(id1.idx()),
            Some(1)
        );

        let err = universe
            .validate_energy_buffer_ref(world, id0, 0)
            .unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(r, id0);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch"),
        }
        assert!(universe.validate_energy_buffer_ref(world, id1, 1).is_ok());
    }

    #[test]
    fn energy_buffer_validate_rejects_tombstoned_slot() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let id = universe.world_mut(world).unwrap().add_energy_buffer(1_000);
        universe
            .world_mut(world)
            .unwrap()
            .remove_energy_buffer(id)
            .unwrap();
        let err = universe
            .validate_energy_buffer_ref(world, id, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn energy_buffer_validate_rejects_out_of_range_slot() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let bogus = EnergyBufferId::new(42);
        let err = universe
            .validate_energy_buffer_ref(world, bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    // -------------------------------------------------------------------
    // PassiveConsumerId
    // -------------------------------------------------------------------

    #[test]
    fn passive_consumer_slot_reuse_bumps_generation() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let id0 = universe.world_mut(world).unwrap().add_passive_consumer(100);
        universe
            .world_mut(world)
            .unwrap()
            .remove_passive_consumer(id0)
            .unwrap();
        let id1 = universe.world_mut(world).unwrap().add_passive_consumer(200);
        assert_eq!(id1.idx(), id0.idx());
        assert_eq!(
            universe
                .world_data(WorldId(0))
                .unwrap()
                .passive_consumer_arrays
                .generation(id1.idx()),
            Some(1)
        );
        let err = universe
            .validate_passive_consumer_ref(world, id0, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::Mismatch { .. }));
        universe
            .validate_passive_consumer_ref(world, id1, 1)
            .unwrap();
    }

    #[test]
    fn passive_consumer_validate_rejects_out_of_range_slot() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let bogus = PassiveConsumerId::new(99);
        let err = universe
            .validate_passive_consumer_ref(world, bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    // -------------------------------------------------------------------
    // PassiveGeneratorId
    // -------------------------------------------------------------------

    #[test]
    fn passive_generator_slot_reuse_bumps_generation() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let id0 = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(100);
        universe
            .world_mut(world)
            .unwrap()
            .remove_passive_generator(id0)
            .unwrap();
        let id1 = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(200);
        assert_eq!(id1.idx(), id0.idx());
        assert_eq!(
            universe
                .world_data(WorldId(0))
                .unwrap()
                .passive_generator_arrays
                .generation(id1.idx()),
            Some(1)
        );
        assert!(matches!(
            universe
                .validate_passive_generator_ref(world, id0, 0)
                .unwrap_err(),
            StaleRefError::Mismatch { .. }
        ));
        universe
            .validate_passive_generator_ref(world, id1, 1)
            .unwrap();
    }

    #[test]
    fn passive_generator_validate_rejects_out_of_range_slot() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let bogus = PassiveGeneratorId::new(7);
        let err = universe
            .validate_passive_generator_ref(world, bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    // -------------------------------------------------------------------
    // CyclicGeneratorId
    // -------------------------------------------------------------------

    #[test]
    fn cyclic_generator_slot_reuse_bumps_generation() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let node = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let cycle = universe
            .world_mut(node.world)
            .unwrap()
            .add_power_cycle(PowerCycle::solar(1_000, 100, 200, 800, 900, 1));
        let id0 = universe
            .world_mut(node.world)
            .unwrap()
            .add_cyclic_generator(node, cycle, 100)
            .unwrap();
        universe
            .world_mut(world)
            .unwrap()
            .remove_cyclic_generator(id0)
            .unwrap();
        let id1 = universe
            .world_mut(node.world)
            .unwrap()
            .add_cyclic_generator(node, cycle, 200)
            .unwrap();
        assert_eq!(id1.idx(), id0.idx());
        assert_eq!(
            universe
                .world_data(WorldId(0))
                .unwrap()
                .cyclic_generator_arrays
                .generation(id1.idx()),
            Some(1)
        );
        assert!(matches!(
            universe
                .validate_cyclic_generator_ref(world, id0, 0)
                .unwrap_err(),
            StaleRefError::Mismatch { .. }
        ));
        universe
            .validate_cyclic_generator_ref(world, id1, 1)
            .unwrap();
    }

    #[test]
    fn cyclic_generator_validate_rejects_out_of_range_slot() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let bogus = CyclicGeneratorId::new(3);
        let err = universe
            .validate_cyclic_generator_ref(world, bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    // -------------------------------------------------------------------
    // ActivePowerBufferId
    // -------------------------------------------------------------------

    #[test]
    fn active_power_buffer_slot_reuse_bumps_generation() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let id0 = universe
            .world_mut(world)
            .unwrap()
            .add_active_power_buffer(1_000, 100);
        universe
            .world_mut(world)
            .unwrap()
            .remove_active_power_buffer(id0)
            .unwrap();
        let id1 = universe
            .world_mut(world)
            .unwrap()
            .add_active_power_buffer(2_000, 200);
        assert_eq!(id1.idx(), id0.idx());
        assert_eq!(
            universe
                .world_data(WorldId(0))
                .unwrap()
                .active_power_buffer_arrays
                .generation(id1.idx()),
            Some(1)
        );
        assert!(matches!(
            universe
                .validate_active_power_buffer_ref(world, id0, 0)
                .unwrap_err(),
            StaleRefError::Mismatch { .. }
        ));
        universe
            .validate_active_power_buffer_ref(world, id1, 1)
            .unwrap();
    }

    #[test]
    fn active_power_buffer_validate_rejects_out_of_range_slot() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let bogus = ActivePowerBufferId::new(5);
        let err = universe
            .validate_active_power_buffer_ref(world, bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    // -------------------------------------------------------------------
    // Id size sanity checks
    // -------------------------------------------------------------------

    #[test]
    fn world_power_id_sizes_are_four_bytes() {
        // Universe-level power ids are u32-indexed (no generation field).
        assert_eq!(core::mem::size_of::<EnergyBufferId>(), 4);
        assert_eq!(core::mem::size_of::<PassiveConsumerId>(), 4);
        assert_eq!(core::mem::size_of::<ActivePowerBufferId>(), 4);
        assert_eq!(core::mem::size_of::<PassiveGeneratorId>(), 4);
        assert_eq!(core::mem::size_of::<CyclicGeneratorId>(), 4);
    }
}

#[cfg(test)]
mod universe_context_tests {
    //! Phase 2A — `UniverseContext` extraction / apply round trip.
    //!
    //! Universe-tier state lifts cleanly off the server-mode `Universe`,
    //! ships through rkyv, and reapplies onto a fresh client-mode
    //! `Universe` with no observable difference. World per-segment /
    //! power state is *not* covered here — that's the per-world bundle's
    //! job (Phase 2I).
    use super::*;
    use crate::world::snapshot::UniverseContext;
    use crate::world::spatial_snapshot::SpatialUniverseContext;
    use factory_spatial_types::WorldCoords;
    use factory_types::ResearchTypeId;

    fn seeded_server_universe() -> Universe {
        let mut universe = Universe::new();
        let w0 = universe.add_world(WorldCoords::new(1, 2, 3));
        let _w1 = universe.add_world(WorldCoords::new(-4, 5, 6));
        // Touch enough universe-tier state to differentiate from a
        // freshly constructed client universe.
        universe.set_research_cap(ResearchTypeId(0), 1_000);
        universe.set_research_cap(ResearchTypeId(2), 42);
        universe.set_drone_apply_delay(3);
        let _net = universe.add_drone_network();
        // Stash a flight in the active_flights registry so the
        // projection round-trip has something to carry. Build the
        // FlightInfo directly (bypassing the scheduler) — this test
        // exercises the wire shape, not the simulation.
        use factory_spatial_types::GlobalPosition;
        use factory_spatial_types::{FlightDirection, FlightInfo};
        use factory_types::{
            FlightId, RequestId, StationId, StationRef, StationSlotId, TransportMode,
        };
        let src = StationRef::new(SegmentId::new(0, 0), StationId(1));
        let dst = StationRef::new(SegmentId::new(1, 0), StationId(2));
        let flight = FlightInfo {
            flight_id: FlightId(1),
            request_id: RequestId::new(0, 0, 1),
            network_id: DroneNetworkId(0),
            src,
            dst,
            direction: FlightDirection::Push,
            transport_mode: TransportMode::Local,
            item_type: 7,
            quantity: 2,
            src_slot: StationSlotId(0),
            dst_slot: StationSlotId(0),
            src_pos: GlobalPosition::at_origin(0, 0),
            dst_pos: GlobalPosition::at_origin(10, 0),
            energy_cost: 5,
            dispatch_tick: 0,
            dst_arrival_tick: 4,
            return_tick: 8,
        };
        universe.active_flights.insert(
            (flight.network_id, flight.flight_id),
            ActiveFlight {
                flight,
                status: FlightStatus::Active,
            },
        );
        // Force-advance the cursor to a non-zero tick so
        // `last_drone_apply_tick` and `current_tick` come back equal.
        universe.set_current_tick(17);
        let _ = w0;
        universe
    }

    /// Server universe → context → fresh client universe; assert
    /// universe-tier fields match. Per-world simulation state is
    /// intentionally not covered (Phase 2I).
    #[test]
    fn universe_context_round_trip() {
        let server = seeded_server_universe();
        let ctx = server.universe_context_snapshot();
        // factory-spatial Step 5a-ii: the drone/spatial universe-tier
        // fields (`drone_apply_delay`, `drone_networks`,
        // `network_config_ids`/`active_flights` projection) moved off
        // `UniverseContext` onto the sibling `SpatialUniverseContext`.
        // Round-trip + apply BOTH halves so the drone assertions below
        // still exercise genuine wire survival (the two appliers touch
        // disjoint fields; order between them is immaterial).
        let spatial = server.spatial_universe_context();

        // rkyv round-trip the payload — this is what'll happen over
        // the wire in Phase 2B.
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&ctx).unwrap();
        let rt: UniverseContext =
            rkyv::from_bytes::<UniverseContext, rkyv::rancor::Error>(&bytes).unwrap();
        let spatial_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&spatial).unwrap();
        let spatial_rt: SpatialUniverseContext =
            rkyv::from_bytes::<SpatialUniverseContext, rkyv::rancor::Error>(&spatial_bytes)
                .unwrap();

        let mut client = Universe::new_client();
        client.apply_universe_context(rt);
        client.apply_spatial_universe_context(spatial_rt);

        assert_eq!(client.current_tick, server.current_tick);
        assert_eq!(
            client.research_caps.get(ResearchTypeId(0)),
            Some(&1_000),
            "research caps must survive round-trip",
        );
        assert_eq!(client.research_caps.get(ResearchTypeId(2)), Some(&42));
        assert_eq!(client.research_caps.get(ResearchTypeId(1)), None);
        assert_eq!(client.drone_apply_delay, server.drone_apply_delay);
        assert_eq!(client.next_segment, server.next_segment);
        assert_eq!(
            client.drone_networks.len(),
            server.drone_networks.len(),
            "drone networks rehydrate byte-for-byte",
        );
        assert_eq!(
            client.network_config_ids.len(),
            server.network_config_ids.len(),
            "network_config_ids cache rebuilds from drone_networks on apply",
        );
        assert_eq!(
            client.worlds.len(),
            server.worlds.len(),
            "world metadata round-trips",
        );
        for (id, server_world) in server.worlds.iter() {
            let client_world = client.worlds.get(id).expect("world present after apply");
            assert_eq!(
                client_world.coords(),
                server_world.coords(),
                "coords for world {:?} survive round-trip",
                id,
            );
        }
        assert_eq!(
            client.active_flights.len(),
            1,
            "active_flights_projection rehydrates the render registry",
        );
        assert_eq!(
            client.research_blocked_bitmap.count_ones(),
            server.research_blocked_bitmap.count_ones(),
        );
    }

    /// Re-applying the same context produces no observable change in
    /// universe-tier fields (idempotence — codex F10).
    #[test]
    fn universe_context_idempotent_double_apply() {
        let server = seeded_server_universe();
        let ctx = server.universe_context_snapshot();

        let mut client = Universe::new_client();
        client.apply_universe_context(ctx.clone());
        let tick_after_first = client.current_tick;
        let networks_after_first = client.drone_networks.len();
        let flights_after_first = client.active_flights.len();

        client.apply_universe_context(ctx);
        assert_eq!(client.current_tick, tick_after_first);
        assert_eq!(client.drone_networks.len(), networks_after_first);
        assert_eq!(client.active_flights.len(), flights_after_first);
    }

    /// REPLACE semantics: applying a context that names an existing
    /// world with different coords overwrites the local coords. This
    /// is the contract that differentiates `apply_universe_context`
    /// from `ensure_world` (which preserves existing coords).
    #[test]
    fn universe_context_apply_replaces_world_coords() {
        let mut client = Universe::new_client();
        let w = client.add_world(WorldCoords::new(0, 0, 0));

        let mut ctx = client.universe_context_snapshot();
        // Mutate the world entry in the context to a different coord.
        let coords_in = WorldCoords::new(99, -42, 7);
        for entry in ctx.worlds.iter_mut() {
            if entry.0 == w {
                entry.1 = coords_in;
            }
        }

        client.apply_universe_context(ctx);
        assert_eq!(
            client.worlds.get(w).unwrap().coords(),
            coords_in,
            "apply must overwrite world coords (REPLACE, not ensure)",
        );
    }

    /// Worlds present in the context but missing locally are minted
    /// with empty per-world state. The per-world simulation slice
    /// (segments, power networks) arrives later via
    /// `WorldSnapshotBundle` in Phase 2I; the placeholder world is
    /// just the metadata bucket.
    #[test]
    fn universe_context_apply_creates_missing_world() {
        let server = seeded_server_universe();
        let ctx = server.universe_context_snapshot();

        let mut client = Universe::new_client();
        assert_eq!(client.worlds.len(), 0);
        client.apply_universe_context(ctx);
        assert_eq!(client.worlds.len(), server.worlds.len());
        for (id, server_world) in server.worlds.iter() {
            assert_eq!(
                client.worlds.get(id).unwrap().coords(),
                server_world.coords(),
            );
        }
    }

    /// `set_current_tick` advances the universe cursor unconditionally.
    /// Used by the client `ResyncComplete` apply path (Phase 2J) once
    /// the per-world bundles have landed.
    #[test]
    fn set_current_tick_advances_cursor() {
        let mut client = Universe::new_client();
        assert_eq!(client.current_tick, 0);
        client.set_current_tick(123);
        assert_eq!(client.current_tick, 123);
    }

    /// The bare spatial extractor leaves `assigned_worlds` empty —
    /// that field is filled per-recipient by Phase 2B's server-side
    /// wrapper (`build_spatial_universe_context_snapshot`).
    /// factory-spatial Step 5a-ii relocated it onto
    /// `SpatialUniverseContext`.
    #[test]
    fn bare_extractor_leaves_assigned_worlds_empty() {
        let server = seeded_server_universe();
        let spatial = server.spatial_universe_context();
        assert!(spatial.assigned_worlds.is_empty());
    }

    /// `last_drone_apply_tick` is stamped equal to `current_tick` at
    /// extraction time (now on `SpatialUniverseContext`, 5a-ii). The
    /// receiving client uses it to reject older buffered drone outputs
    /// as replays.
    #[test]
    fn bare_extractor_stamps_last_drone_apply_tick_equal_to_current_tick() {
        let server = seeded_server_universe();
        let spatial = server.spatial_universe_context();
        assert_eq!(spatial.last_drone_apply_tick, server.current_tick);
    }

    /// `drone_apply_delay` floors at 1 on apply, mirroring the floor
    /// in `Universe::set_drone_apply_delay` and the rehydrate path in
    /// `apply_spatial_snapshot`. factory-spatial Step 5a-ii relocated
    /// the field + the `.max(1)` floor onto
    /// `apply_spatial_universe_context`.
    #[test]
    fn apply_universe_context_floors_drone_apply_delay() {
        let server = seeded_server_universe();
        let mut spatial = server.spatial_universe_context();
        spatial.drone_apply_delay = 0;

        let mut client = Universe::new_client();
        client.apply_spatial_universe_context(spatial);
        assert_eq!(client.drone_apply_delay, 1, "floor must clamp to 1");
    }
}
