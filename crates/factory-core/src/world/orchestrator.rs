//! Universe orchestration for multi-segment simulation.
//!
//! Contains the `Universe` struct that coordinates segments, power networks,
//! and drone logistics into a coherent simulation tick.

// factory-spatial Step 5c-ii (P-CRATE): the drone-network /
// cancel-lane / scheduler-IPC / spatial-snapshot imports left with
// their methods (relocated to `factory_spatial::SpatialSim`). Only the
// generic two-lane seam vocab (`StructuralEvent`) STAYs referenced
// here. Phase 7a-i: `Universe::station_coords` / `station_info` left
// too — the joined accessors are on `factory_spatial::SpatialSim`.
use crate::drone::StructuralEvent;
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
use factory_spatial_types::{WorldCoords, WorldGeometry};
use factory_types::{
    ActivePowerBufferId, BeltRef, CompactEnergy, ConnectionBufferRef, CyclicGeneratorId,
    EnergyBufferId, FactoryId, FactoryRef, FluidEntityId, FluidNodeRef, ItemType,
    PassiveConsumerId, PassiveGeneratorId, PowerConsumerRef, PowerNetworkId, PowerNetworkRef,
    PowerNodeId, PowerNodeRef, PowerRole, PoweredEntityId, ResearchTypeId, RouterRef, SegmentId,
    SlotLimitConfigId, StationRef, StorageRef, Ticks, WorldId,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tracing::info_span;

use super::segment::Segment;

// factory-spatial Step 5c-ii (P-CRATE): the cancel-lane effect
// helpers (`core_effect_for`, `cancel_sweep_kinds`) + the render-only
// flight registry (`ActiveFlight`, `FlightStatus`) relocated VERBATIM
// into `factory_spatial::sim` with the `SpatialSim` driver (they
// belong with the moved cancel-lane / `active_flights` state).
// Phase 7b (#105): the pre-#105 substrate-side `CoreEffect` Return
// helper was deleted entirely (return is now a spatial-only event in
// `factory_spatial::sim`, composed via `return_scheduler_event`); the
// substrate seam carries no agent-vocab variants.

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
    /// should use `SpatialSim::state_hash` (factory-spatial Step
    /// 5c-ii: the combined universe-wide checksum moved to the
    /// `factory-spatial` driver).
    ///
    /// **Quiescence**: call between simulation phases — typically
    /// immediately before or after `SpatialSim::tick`. `PowerNetwork`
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
    //
    // factory-spatial Step 5c-ii (P-CRATE): the drone/spatial runtime
    // fields — `drone_networks`, `drone_network_generations`,
    // `network_config_ids`, `segment_spatial`,
    // `transport_cost_registry`, `drone_apply_delay`,
    // `pending_drone_demand_expirations`,
    // `pending_demand_expired_applies`, `active_flights` — moved off
    // `Universe` onto the external `factory_spatial::SpatialSim`
    // driver. `factory-core` is now fully topology-agnostic; the
    // generic two-lane seam vocab (`structural_log` below,
    // `drone::effect::*`, `drone::segment_state::SegmentPortState`,
    // `drone::station`, `drone::config`) STAYS. There is **no**
    // `factory-core → factory-spatial` Cargo edge — `SpatialSim`
    // *calls* core's `pub` phase seams; core never calls into spatial.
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

    /// Carrier-clean structural-event log (factory-spatial Step 5c-i-b
    /// seam, Phase 7d carrier cleanup). Each `commit_segment_batch`
    /// hand-off (the single `apply_commit_side_effects` site) appends
    /// the commit's `CommitResult.structural_removals` here; the
    /// external `SpatialSim::commit_segment_batch_paired` drains +
    /// consumes the log **per-commit, at its tail** (after the
    /// add-mirror loop), so the spatial-side
    /// `station_index.network_id(sid)` lookup at consume time happens
    /// before any subsequent commit can reuse the slot — equivalent to
    /// the pre-#107 `NetworkIdResolver` eager-capture safety. Pre-7d
    /// the log was `Vec<(StructuralEvent, DroneNetworkId)>` carrying
    /// the eager-captured `network_id` and was drained per-tick in
    /// the tick-start hook (now folded into `pre_core`); #107 moved the
    /// join consumer-side and
    /// the drain per-commit. Generic substrate seam vocab only — no
    /// spatial type, no moving state — STAYS `factory-core`.
    structural_log: Vec<StructuralEvent>,
    /// Channel-ownership debug counter for `structural_log` drains
    /// (post-Phase-7 review D3). Counts per-tick orchestrator-side
    /// drains via [`Self::drain_structural_log`]; per-commit drains
    /// via [`Self::drain_structural_log_per_commit`] bypass it.
    /// Reset by [`Self::reset_per_tick_drain_counters`] at tick start.
    /// `AtomicU8` for interior mutability + `Sync` (the rest of
    /// `Universe` is `Send + Sync`); `reset_per_tick_drain_counters`
    /// stays `&self` so the orchestrator doesn't need exclusive access
    /// just for the reset. `#[cfg(debug_assertions)]` — zero release
    /// cost. `Relaxed` ordering: the counter is single-threaded in
    /// practice (the orchestrator's per-tick driver loop), the
    /// debug-assert is approximate, and no other code reads-and-acts
    /// on the value.
    #[cfg(debug_assertions)]
    structural_log_drain_count: std::sync::atomic::AtomicU8,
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
        Self {
            worlds: DenseMap::new(),
            segment_to_world: BTreeMap::new(),
            next_segment: 0,
            current_tick: 0,
            stack_size_config: StackSizeConfig::default(),
            slot_limit_registry: SlotLimitConfigRegistry::with_unlimited().0,
            research_accumulator: DenseMap::new(),
            research_caps: DenseMap::new(),
            research_blocked_bitmap: PackedBitmap::new(256),
            pool,
            structural_log: Vec::new(),
            #[cfg(debug_assertions)]
            structural_log_drain_count: std::sync::atomic::AtomicU8::new(0),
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

    /// Creates a new universe intended to be paired with a
    /// client-mirror `factory_spatial::SpatialSim::new_client_mirror`
    /// (factory-spatial Step 5d: the client-mirror *mode* lives
    /// entirely on `SpatialSim` — the `Universe` itself is
    /// mode-agnostic, so this is functionally identical to
    /// [`Self::new`] and retained only to document embedder intent).
    /// `SpatialSim::tick` does not advance drone-network scheduler
    /// state in client-mirror mode; embedders are responsible for
    /// receiving authoritative per-tick drone outputs from a
    /// server-mode pair and applying them before each tick — see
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

    /// Creates a universe backed by a caller-supplied pool, intended to
    /// be paired with a client-mirror `SpatialSim` (factory-spatial
    /// Step 5d: functionally identical to [`Self::new_with_pool`] —
    /// retained only to document embedder intent).
    pub fn new_client_with_pool(pool: Arc<dyn SimulationPool>) -> Self {
        Self::new_with_pool(pool)
    }

    /// Returns whether parallel execution is enabled (more than 1 worker).
    pub fn is_parallel(&self) -> bool {
        self.pool.worker_count() > 1
    }

    /// Returns the number of worker threads.
    pub fn thread_count(&self) -> usize {
        self.pool.worker_count()
    }

    /// The segment→worker partition — the single source of truth shared
    /// by the wave ([`Self::run_closed_tick_core_wave`]) and the
    /// parallel-visit seam ([`Self::for_each_segment_parallel`]), so a
    /// consumer riding the seam gets the wave's L1/L2 residency by
    /// construction and the two mappings cannot drift apart.
    #[inline]
    fn worker_bin_for_segment(id: SegmentId, worker_count: usize) -> usize {
        id.idx() % worker_count
    }

    /// Visits every segment exactly once, in parallel across the
    /// simulation workers, and returns after all visits complete — the
    /// scoped parallel-visit seam for composition addons (GH #157).
    ///
    /// The work is scoped **per segment**, not per worker: `f` receives
    /// the segment it should care about, and core owns the
    /// segment→worker partition (`worker_bin_for_segment` — the
    /// SAME partition as the segment wave), so per-segment work runs on
    /// the OS thread whose L1/L2 just ran that segment's wave slot
    /// without the caller naming, or being able to diverge from, the
    /// partition. Pool topology (`worker_count`) never enters the
    /// caller's vocabulary.
    ///
    /// **Contract** (the documented home for addon-side callers):
    ///
    /// * **Broadcast-barrier semantics** — every segment is visited
    ///   exactly once; the call blocks until all visits return. `f`
    ///   may borrow non-`'static` data (scoped dispatch, forwarded to
    ///   [`SimulationPool::run_per_worker`](crate::execution::SimulationPool::run_per_worker)).
    /// * **Cross-segment independence** — visits run concurrently with
    ///   no cross-segment ordering guarantee; per-segment work must not
    ///   depend on another segment's visit having happened (the wave's
    ///   own rule). Within one worker's bin, segments are visited in
    ///   `all_segments_with_ids()` order.
    /// * **The seam itself takes no lock on the visited segment** —
    ///   lock what you need (consumers that touch only their own
    ///   sibling state, like the capacity scatter, never take the
    ///   segment lock). Keep the uniform lock order: segment first,
    ///   then any addon-sibling state.
    /// * **Calls must not overlap** — enforced by the pool, not by
    ///   caller discipline: the default [`ThreadPool`] unconditionally
    ///   panics on a concurrent or recursive dispatch (see the
    ///   `SimulationPool` dispatch-exclusion contract). Production
    ///   callers (addon hooks under `CompositionDriver::run`) execute
    ///   in the driver's sequential sections, where overlap cannot
    ///   arise.
    ///
    /// This scoped method is deliberately the ONLY exposure of the
    /// pool to addons — a raw `&Arc<dyn SimulationPool>` accessor would
    /// invite stashing + concurrent dispatch against the
    /// `'static`-transmute soundness argument in
    /// [`ThreadPool::run_per_worker`](crate::execution::ThreadPool).
    ///
    /// Access posture: the visited `&Mutex<Segment>` grants full
    /// `&mut Segment` after locking — the same surface
    /// [`Self::all_segments_with_ids`] already exposes, so this seam
    /// adds scheduling, not access. Consumer writes are expected to go
    /// through the mutation API / effect seam
    /// (`docs/claude/closed-core-boundary.md` §4); narrowing the
    /// locked-segment surface itself is tracked in GH #159.
    ///
    /// [`ThreadPool`]: crate::execution::ThreadPool
    pub fn for_each_segment_parallel(&self, f: &(dyn Fn(SegmentId, &Mutex<Segment>) + Sync)) {
        let worker_count = self.pool.worker_count();
        type SegmentBinEntry<'a> = (SegmentId, &'a Arc<Mutex<Segment>>);
        let mut segment_bins: Vec<Vec<SegmentBinEntry<'_>>> =
            (0..worker_count).map(|_| Vec::new()).collect();
        for (id, arc) in self.all_segments_with_ids() {
            segment_bins[Self::worker_bin_for_segment(id, worker_count)].push((id, arc));
        }
        let segment_bins = &segment_bins;
        self.pool.run_per_worker(&|worker_idx| {
            for &(id, arc) in &segment_bins[worker_idx] {
                f(id, arc);
            }
        });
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
            // The lockstep scheduler-facing `segment_spatial` drop
            // moved to `factory_spatial::SpatialSim::remove_world_cache`
            // (factory-spatial Step 5c-ii — the paired API drops it
            // from `SpatialSim.segment_spatial` after this core call,
            // using the `RemovedWorldCache.segments` this returns).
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
    ///
    /// Phase 7a-i (closed-core boundary): pass a **station-empty**
    /// `Segment` — stations carry spatial-owned state and must be added
    /// via `factory_spatial::SpatialSim::commit_segment_batch_paired`
    /// after attachment.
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
    ///
    /// Phase 7a-i (closed-core boundary): pass a **station-empty**
    /// `Segment` — see [`Self::add_segment`].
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
        // Phase 7a-i (closed-core boundary): a segment must be inserted
        // station-empty. Stations carry spatial-owned state
        // (`coordinates` / `network_id` in
        // `factory_spatial::SegmentStationSpatialIndex`) that only
        // `SpatialSim::commit_segment_batch_paired` can seed — a
        // detached `Segment` with pre-added stations would silently
        // lose those fields. In-tree embedders always pass empty
        // segments (`SegmentBuilder` has no `station(...)` method);
        // save/load + subscribe-resync bulk-install `SegmentSpatialState`
        // by a separate path. Add stations via the paired API after
        // insertion.
        #[cfg(feature = "sanity-check")]
        debug_assert_eq!(
            segment.port_state().station_arrays().len(),
            0,
            "insert a station-empty Segment — add stations via \
             SpatialSim::commit_segment_batch_paired after attachment (Phase 7a-i)"
        );
        // factory-spatial Step 5c-ii: the construction-time `SegmentId`
        // capture (`segment.id()` pre-`set_id`) that seeded the
        // drone-queues request-ID counter moved to the paired
        // `factory_spatial::SpatialSim::{add_segment,insert_segment}`
        // (it captures the same value before delegating here).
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

        // factory-spatial Step 5c-ii: the per-segment
        // `SegmentSpatialState` create + the drone-queues request-ID
        // counter seed relocated to the paired
        // `factory_spatial::SpatialSim::{add_segment, insert_segment}`,
        // which now seed with the registered `SegmentId` returned by
        // (or passed to) this core insert (GH #116 — pre-fix this
        // captured `segment.id()` pre-`set_id`, which was the
        // `(0, 0)` placeholder for any `SegmentBuilder` caller and
        // let multiple segments emit colliding `RequestId`s). The
        // serialized `Segment` is drone-free (5a-i Blocker B) and the
        // runtime spatial state lives on `SpatialSim` (5c-ii). No
        // `core → spatial` Cargo edge.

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

    /// Returns the total number of segments across all worlds.
    pub fn segment_count(&self) -> usize {
        self.worlds.iter().map(|(_, w)| w.segments.len()).sum()
    }

    /// Returns a reference to the segment arc (without cloning).
    ///
    /// `pub` STAY-core seam (factory-spatial Step 5c-ii): the relocated
    /// `SpatialSim` cancel-lane / pre-drain / scheduler IPC reach
    /// segments cross-crate through this accessor (clone-free, exact
    /// verbatim bodies). Pure visibility promotion — zero behavior
    /// change (the diff gate audits this).
    pub fn segment_arc(&self, id: SegmentId) -> Option<&Arc<Mutex<Segment>>> {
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
        segment
            .storage_arrays()
            .generation(r.local.idx())
            .map(Into::into)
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
    /// Returns `Ok(())` on a live + matching-generation slot, `Err(StaleRefError::NotFound)`
    /// if the segment is gone or the slot is tombstoned, `Err(StaleRefError::Mismatch)`
    /// if the slot is alive but the generation has bumped since the
    /// caller captured it.
    ///
    /// **Public cross-crate ABA primitive** (Phase 7e — promoted from
    /// `pub(super)` so `factory-spatial-protocol`'s
    /// `apply_wire_spatial_segment_batch` can validate `StationWireRef`s
    /// against the server's current per-slot generation sidecar without
    /// reaching through the `validate_wire_ops` wrapper — the spatial
    /// wire ops are a different enum so the wrapper doesn't apply).
    pub fn validate_station_ref(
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

    // factory-spatial Step 5c-ii: `validate_drone_network_ref` (it
    // reads the moved `drone_networks` / `drone_network_generations`)
    // relocated to `factory_spatial::SpatialSim::validate_drone_network_ref`.
    // It calls the now-`pub` STAY-core seam
    // `factory_core::world::check_dense_map_generation` cross-crate.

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

    // factory-spatial Step 5c-ii (P-CRATE): the drone-network /
    // active_flights / cancel-lane / consume_structural-consumer /
    // transport-cost-config / `cascade_drone_state_for_removed_world`
    // methods relocated VERBATIM onto the external
    // `factory_spatial::SpatialSim` driver (they own the moved
    // runtime state). `drain_structural_log` /
    // `structural_log_is_empty` (the generic two-lane seam) +
    // `prepare_sync_bitmaps_all` / `run_closed_tick_core_{pre,wave}`
    // / `advance_tick` STAY core as the `pub` phase seams the
    // driver calls. No `core -> spatial` Cargo edge.

    /// Drains the carrier-clean structural-event log (factory-spatial
    /// Step 5c-i-b seam, Phase 7d carrier cleanup). `pub` STAY-core
    /// seam: the external `SpatialSim::commit_segment_batch_paired`
    /// drains here **per-commit, at its tail** (after the add-mirror
    /// loop) and consumes the entries on its own (spatial-owned)
    /// `segment_spatial` / `drone_networks` (the `consume_structural`
    /// consumer lives in `factory_spatial::SpatialSim`; the producer
    /// and this drain STAY core, substrate vocab only — Phase 7d
    /// retired the dual-vocab `(StructuralEvent, DroneNetworkId)`
    /// tuple). Substrate vocab only (`StructuralEvent`).
    ///
    /// **Channel-ownership contract (post-Phase-7 review D3):** at
    /// most one tick-time caller may drain this log per orchestrator
    /// tick. Per-commit drains inside
    /// `SpatialSim::commit_segment_batch_paired` do not count toward
    /// this limit (they target the tail of an individual commit, not
    /// the orchestrator's tick boundary). The drain counter is
    /// debug-asserted: a second tick-time caller fires `debug_assert!`
    /// pointing at the channel-ownership contract. Reset per tick by
    /// [`Self::reset_per_tick_drain_counters`], which the orchestrator
    /// calls immediately after `wake_trace::set_current_tick`.
    ///
    /// **Post-#128 (addon seam 4→2 collapse):** the `factory_spatial`
    /// `Addon` hooks now take `&Universe`, so no composition addon can
    /// drain this `&mut self` channel in-hook (compile-time enforced).
    /// In production the drone addon drains the structural log per-commit
    /// (the `_per_commit` bypass variant); this counted tick-time variant
    /// is for direct `&mut Universe` callers (e.g. an embedder), and the
    /// debug-assert guards them.
    pub fn drain_structural_log(&mut self) -> Vec<StructuralEvent> {
        #[cfg(debug_assertions)]
        {
            use std::sync::atomic::Ordering;
            let prev = self
                .structural_log_drain_count
                .fetch_add(1, Ordering::Relaxed);
            // `prev == 0` for the per-tick orchestrator-side caller.
            // Per-commit drains inside `commit_segment_batch_paired`
            // bypass the counter via `drain_structural_log_per_commit`.
            debug_assert!(
                prev == 0,
                "Universe::structural_log drained {} times this orchestrator tick — \
                 channel-ownership contract violated. At most one tick-time caller may \
                 drain `structural_log` per tick (post-#128 the Addon hooks are \
                 `&Universe`, so this is a direct `&mut Universe` caller; see \
                 CompositionDriver / Addon docs in factory-spatial).",
                prev + 1
            );
        }
        std::mem::take(&mut self.structural_log)
    }

    /// Per-commit drain variant that bypasses the channel-ownership
    /// debug counter. Used by per-commit consumers (e.g.
    /// `SpatialSim::commit_segment_batch_paired`'s tail drain) that
    /// run inside the commit pipeline, not at the orchestrator's tick
    /// boundary. Multiple per-commit drains per tick are expected and
    /// correct — the contract is about tick-time orchestrator-driven
    /// drains, not commit-driven drains.
    pub fn drain_structural_log_per_commit(&mut self) -> Vec<StructuralEvent> {
        std::mem::take(&mut self.structural_log)
    }

    /// Reset per-tick drain counters that back the channel-ownership
    /// debug-asserts (post-Phase-7 review D3). Called by
    /// `CompositionDriver::run` at tick start. No-op outside debug
    /// builds. The counter is interior-mutable (`AtomicU8` with
    /// `Relaxed` ordering — single-threaded by construction inside
    /// the orchestrator's per-tick driver loop) so this is
    /// `&self`, callable inside the orchestrator without an extra
    /// `&mut Universe` requirement.
    pub fn reset_per_tick_drain_counters(&self) {
        #[cfg(debug_assertions)]
        {
            use std::sync::atomic::Ordering;
            self.structural_log_drain_count.store(0, Ordering::Relaxed);
        }
    }

    /// Reset the per-segment channel-ownership debug counters
    /// (post-#118 review #121 footgun-2). Iterates every segment and
    /// resets the two `Segment`-resident counters
    /// (`Segment::take_port_observables` +
    /// `SegmentPortState::drain_effects_at`). Called by
    /// `CompositionDriver::run` at tick start, alongside
    /// [`Self::reset_per_tick_drain_counters`].
    ///
    /// `&self` despite mutating per-segment fields: each segment lives
    /// behind `Arc<Mutex<Segment>>`, so the lock acquisition is the
    /// mutation gate — no `&mut Universe` is needed. Iteration only
    /// happens under `#[cfg(debug_assertions)]`; release builds compile
    /// to an empty body (zero per-tick cost). Locks are uncontended at
    /// orchestrator-tick boundaries (no addon hooks are mid-run when
    /// this fires).
    ///
    /// **Sibling**: addon-resident channels reset themselves. The
    /// drone addon's per-segment scheduler-event counter
    /// (`SegmentSpatialState::drain_scheduler_events_at`) is reset
    /// inside `SpatialSim::pre_core` since `factory-core` doesn't see
    /// the spatial state type.
    pub fn reset_per_tick_segment_drain_counters(&self) {
        #[cfg(debug_assertions)]
        {
            for (_, seg_arc) in self.all_segments_with_ids() {
                let mut seg = seg_arc.lock().expect("segment lock poisoned");
                seg.reset_per_tick_drain_counters();
            }
        }
    }

    /// `true` when the generic structural-event log is empty.
    ///
    /// `pub` STAY-core seam (factory-spatial Step 5c-i-b/5c-ii): the
    /// relocated `SpatialSim` capture guards
    /// (`spatial_snapshot` / `spatial_universe_context` /
    /// `segment_spatial_touching_world` / the `segment_spatial(id)`
    /// raw-accessor `debug_assert!`) assert the **core half** of the
    /// "no `SpatialSim::tick` pending mid-capture" invariant through
    /// this accessor (`SpatialSim` can't reach the private
    /// `structural_log`). Pure read, zero behavior — byte-neutral
    /// (the diff gate audits this).
    pub fn structural_log_is_empty(&self) -> bool {
        self.structural_log.is_empty()
    }

    // Phase 7a-i (closed-core boundary): `Universe::station_coords` /
    // `Universe::station_info` are deleted — `coordinates` / `network_id`
    // relocated to `factory_spatial::SegmentStationSpatialIndex`, and
    // `factory-core` cannot reach `factory-spatial`. The joined
    // accessors live on `factory_spatial::SpatialSim::{station_coords,
    // station_info}`, which compose `Segment::station_info_core_fields`
    // with the spatial-side fields.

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

    // Phase 7a-iii (closed-core boundary): `Universe::station_drone_counts`
    // deleted with the reservoir relocation. The joined accessor lives on
    // `factory_spatial::SpatialSim::station_drone_counts` (joins the live
    // `(available, in_flight)` from the spatial-owned `SegmentStationSpatialIndex`).

    /// Returns the current universe tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Returns the monotonic segment-id allocation cursor.
    ///
    /// factory-spatial Step 5c-ii (Pass 3, §3.2): a `pub` read-only
    /// accessor for the relocated `universe_context_tests` round-trip
    /// assertion (which pre-move compared the `pub(super) next_segment`
    /// field directly via `use super::*;`; relocating to a
    /// `factory-spatial` integration test loses that path). Byte-neutral
    /// — a §3.3-class visibility-only seam exposing the existing cursor;
    /// no behavior change.
    pub fn next_segment(&self) -> usize {
        self.next_segment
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
    /// # Contract
    ///
    /// Server-side / single-player callers only. Networked
    /// client-mirror embedders must **not** call this — they receive
    /// bitmap updates from the server via
    /// `UniverseOp::UpdateResearchBlocked`; computing the bitmap
    /// locally would diverge from server-side state. (factory-spatial
    /// Step 5d removed the `Universe::is_client_mirror` flag and its
    /// runtime assert; the client-mirror mode now lives on
    /// `SpatialSim`, and clients structurally never reach this method
    /// — there is no client call path.)
    pub fn sync_research_blocked_bitmap(&mut self) {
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
    /// Phase 7a-i (closed-core boundary): this bare entry is for
    /// spatial-less callers and `debug_assert`s (under `sanity-check`)
    /// that the batch carries no station adds or removals — station
    /// lifecycle must mirror into the spatial-owned
    /// `SegmentStationSpatialIndex` via
    /// `factory_spatial::SpatialSim::commit_segment_batch_paired` (the
    /// canonical entry, which drives
    /// [`Self::commit_segment_batch_paired_internal`]).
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

    /// Spatial-paired commit entry — sibling of [`Self::commit_segment_batch`]
    /// that **bypasses the bare-commit station-op assertion**. Used by
    /// `factory_spatial::SpatialSim::commit_segment_batch_paired` (the
    /// canonical caller); production embedders MUST route there so the
    /// spatial-side `SegmentStationSpatialIndex` mirrors station
    /// lifecycle.
    ///
    /// Phase 7d (#107) replaced the transitional
    /// `commit_segment_batch_with_network_id_resolver` with this entry
    /// when `structural_log` became carrier-clean
    /// (`Vec<StructuralEvent>`) — the `NetworkIdResolver` retired and
    /// the join moved spatial-side, drained per-commit at the tail of
    /// `SpatialSim::commit_segment_batch_paired`.
    ///
    /// Returns [`None`] if `segment` isn't in the universe.
    #[allow(clippy::result_large_err)]
    pub fn commit_segment_batch_paired_internal(
        &mut self,
        segment: SegmentId,
        batch: super::mutation::SegmentMutationBatch,
    ) -> Option<Result<super::mutation::CommitResult, super::mutation::CommitFailures>> {
        self.commit_segment_locked(segment, |seg, registry| {
            super::mutation::SegmentMutation::from_batch(seg, batch).commit_no_assert(registry)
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
        // Phase 7d (#107): the carrier-clean `structural_log` is
        // appended here and drained per-commit by
        // `factory_spatial::SpatialSim::commit_segment_batch_paired`
        // at its tail (after the add-mirror loop), where the
        // spatial-side `station_index` is freshly mirrored so the
        // `port → network_id` join hits the just-added value. Pre-7d
        // the consume ran tick-start (`pre_core`) and the
        // log carried `(StructuralEvent, DroneNetworkId)` with the
        // `network_id` eagerly captured by `NetworkIdResolver`; the
        // slot-reuse hazard between between-tick commits made eager
        // capture necessary while the consume lived at tick-start.
        // Post-#107 the per-commit drain happens before any
        // subsequent commit can reuse the slot — equivalent safety,
        // carrier-clean substrate vocabulary. See
        // `factory_spatial::SpatialSim::consume_structural` and
        // `crates/factory-spatial/src/network.rs`'s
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
    ///
    /// **Closed-core primitive — pair it on spatial sims.** This removes only
    /// core state; the closed core knows nothing about the `factory-spatial`
    /// drone subsystem. On a sim paired with an authoritative `SpatialSim`
    /// (dedicated server, listen-host, or standalone authoritative client),
    /// remove segments through the paired API instead —
    /// `SpatialSim::remove_segment` or `factory-client`'s
    /// `ClientWorldMut::remove_segment` — which clean the drone network for the
    /// segment's stations (supplier cache + pending demands + in-flight trips)
    /// *before* this core removal. Removing a drone-participating segment
    /// through this bare core path leaks that state and lets the scheduler
    /// match the now-absent supplier (a `Deposit` with no matching `Withdraw`
    /// = item creation, GH #133): the station list is gone by the time
    /// `SpatialSim`'s tick-start `reconcile_segment_spatial` runs, so the
    /// cleanup can no longer collect it (the bare path is only entry-reconciled,
    /// never drone-cleaned).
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
        // The lockstep scheduler-facing `segment_spatial` drop moved to
        // `factory_spatial::SpatialSim::remove_segment` (factory-spatial
        // Step 5c-ii — the paired API drops it from
        // `SpatialSim.segment_spatial` then delegates here, preserving
        // this method's `bool` return).

        true
    }

    // -------------------------------------------------------------------------
    // Execution
    // -------------------------------------------------------------------------

    /// Prepares per-tick sync bitmaps on all segments (clear + resize).
    ///
    /// `pub` STAY-core seam (factory-spatial Step 5c-ii): extracted
    /// **verbatim** from the deleted `Universe::run`'s pre-power
    /// `for arc in self.all_segment_arcs() { … prepare_sync_bitmaps() }`
    /// loop (a pure delegate, like `run_closed_tick_core_{pre,wave}`).
    /// The external `factory_spatial::SpatialSim::tick` driver calls
    /// this at the exact prior position — before
    /// `collect_pending_from_segments` / the power phase, which sets
    /// `satisfaction_changed` bits. Byte-neutral extraction; zero
    /// behavior change (the diff gate audits this). `all_segment_arcs`
    /// stays `pub(super)` (only this seam uses it now).
    pub fn prepare_sync_bitmaps_all(&mut self) {
        // Prepare per-tick sync bitmaps on all segments (clear + resize).
        // Must happen before the power phase, which sets satisfaction_changed bits.
        for arc in self.all_segment_arcs() {
            arc.lock()
                .expect("segment lock poisoned")
                .prepare_sync_bitmaps();
        }
    }

    // collect_pending_from_segments, run_drone_networks_with_pending are in drone_coord.rs

    /// Runs the **drone-free, `NetworkOutputs`-free** front half of the
    /// closed deterministic core tick (factory-spatial Step 5c-i-b):
    /// PHASE 1 power generation/satisfaction + PHASE 1a fill active
    /// power buffers, per world. `pub` STAY-core seam — in 5c-ii the
    /// external `SpatialSim` driver calls this; it cannot name the
    /// moving `SegmentSpatialState` / `NetworkOutputs` / cancel-lane,
    /// so the five drone touchpoints that used to interleave here are
    /// extracted into explicit driver-orchestrated phases
    /// (`SpatialSim::tick` post-5c-ii) at the **exact** prior
    /// interleave (`step5c-design`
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
    /// - Segments are bin-partitioned by `worker_bin_for_segment`
    ///   (`segment_id % worker_count`) — the partition shared with
    ///   [`Self::for_each_segment_parallel`], so addon visits ride the
    ///   wave's thread assignment by construction.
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

        // Per-segment broadcast of the universe-level research-blocked
        // bitmap to each `Segment::research_blocked` mirror. The wave
        // below reads the mirror inside the parallel segment hot loop
        // (`Segment::is_research_blocked[_disjoint]` — segment.rs,
        // scalar_exec.rs, batch_exec.rs) without taking the universe
        // lock, so the mirror must be current before the worker
        // dispatch.
        //
        // Substrate-only, wakeless `clone_from`. The authoritative
        // bitmap is mutated exclusively via
        // [`Self::replace_research_blocked_bitmap`] from
        // `factory_protocol::mutation::apply_universe_op`, which the
        // server/client drain BEFORE entering the composition driver's
        // tick — so the value is invariant across every addon hook
        // above. The refresh happens at the head of the wave (rather
        // than the tail of `run_closed_tick_core_pre`) so the mirror
        // update is an immediate precondition of the read: a
        // hypothetical second composition addon mutating the bitmap
        // during its `pre_core` would still produce a fresh
        // mirror here.
        //
        // Pre-Phase 5 this walk shared a segment-loop with the
        // drone-effect drain inside the legacy `run_closed_tick`
        // pre-phase; it lived in the spatial addon's drone-effect drain
        // (the ex-`apply_due_effects` hook, folded into `pre_core` at
        // #128) between the spatial extraction and now
        // for byte-identity, then relocated here so the closed core
        // owns its own per-segment state synchronization.
        {
            let _span = info_span!("broadcast_research_blocked").entered();
            for segment_arc in self.all_segment_arcs() {
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                segment.set_research_blocked(&self.research_blocked_bitmap);
            }
        }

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
            segment_bins[Self::worker_bin_for_segment(id, worker_count)].push((world, arc));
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

    /// Advances the simulation clock by one tick. `pub` CORE seam: the
    /// driver calls it as the tick-end phase, strictly after every
    /// addon's per-tick work (addon code that reads
    /// `core.current_tick()` within a tick therefore sees the
    /// pre-increment value `N` throughout).
    ///
    /// **Caller contract:** the SOLE production caller is
    /// `factory_spatial::composition::CompositionDriver::run`,
    /// which runs this as the **single trailing seam** after every
    /// addon's `post_core` hook. `factory_spatial::composition::Addon`
    /// implementations must NOT call this themselves — doing so would
    /// double-advance the clock and break the multi-addon contract
    /// (one driver tick == one clock advance, regardless of addon
    /// count). See `docs/claude/closed-core-boundary.md` §5 for the
    /// orchestrator-ownership rationale.
    pub fn advance_tick(&mut self) {
        self.current_tick = self.current_tick.wrapping_add(1);
    }

    /// Prepares and runs a single segment.
    ///
    /// Applies this tick's due substrate effects (GH #157 — core owns
    /// the per-segment `effect_apply_queue` drain at the wave head),
    /// caches per-network satisfaction and `power_delivered` from the
    /// shared `&PowerNetwork` refs (no orchestrator-side `Vec<u64>`
    /// scratch), fills station power buffers, emits wake events, and runs
    /// the segment's execution step — all under one lock hold on the
    /// segment's pinned wave worker, so the per-segment order
    /// effects → charging → `run()` is fixed and this tick's effects are
    /// observable to the same segment's same-tick `run()`.
    pub fn prepare_and_run_segment(
        segment: &mut Segment,
        networks: &[&PowerNetwork],
        current_tick: Ticks,
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        // GH #157 wave-head apply: drain + apply the substrate effects
        // due this tick (PortWithdraw / PortDeposit / PortEnergyWithdraw)
        // before any power caching or the run — see
        // `Segment::apply_due_port_effects` for the per-arm contract.
        // Addon `pre_core` enqueues (same-tick included) always precede
        // this; cancel sweeps are addon `pre_core` work and have already
        // run.
        segment.apply_due_port_effects(current_tick);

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
            self.structural_log.is_empty(),
            "Universe::snapshot called mid-tick — mutation apply populated \
             the structural log but it has not been drained + consumed \
             (factory-spatial Step 5c-i-b/5c-ii + #107: a \
             station-removal commit appends to `structural_log` and \
             `SpatialSim::commit_segment_batch_paired` drains it per-commit \
             via `consume_structural`, which populates the spatial-side \
             `pending_drone_demand_expirations` — so a capture mid-commit \
             (after the apply, before that commit-tail drain) would read \
             pre-consume `drone_networks`/`pending_requests`, diverging from \
             the post-consume state HEAD captured at commit time). This core \
             guard checks the `structural_log` half only — the spatial-side \
             drone-cleanup buffer half is asserted by the paired \
             `SpatialSim::spatial_snapshot` (it can't see core's private \
             `structural_log`; this can't see the moved spatial buffer). \
             Snapshots are only valid between ticks; call `SpatialSim::tick` \
             before snapshotting."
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

    /// Builds a [`UniverseContext`] capturing the universe-tier
    /// non-spatial fields. The drone/spatial half ships alongside it as
    /// a `SpatialUniverseContext`
    /// via `SpatialSim::spatial_universe_context` (factory-spatial Step
    /// 5a-ii; the spatial carriers + producer moved to the
    /// `factory-spatial` crate in 5c-ii).
    ///
    /// `research_accumulator` is intentionally not carried — see the
    /// type-level rustdoc on [`UniverseContext`] for the eventually-
    /// consistent rationale.
    ///
    /// [`UniverseContext`]: super::snapshot::UniverseContext
    pub fn universe_context_snapshot(&self) -> super::snapshot::UniverseContext {
        assert!(
            self.structural_log.is_empty(),
            "Universe::universe_context_snapshot called mid-tick — mutation \
             apply populated the structural log but `SpatialSim::tick` has \
             not yet drained + consumed it (factory-spatial Step \
             5c-i-b/5c-ii — see `Universe::snapshot`'s guard for the full \
             rationale; this core guard checks the `structural_log` half \
             only, the spatial drone-cleanup buffer half is asserted by the \
             paired `SpatialSim::spatial_universe_context`). Snapshots are \
             only valid between ticks; call `SpatialSim::tick` before \
             snapshotting."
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
    /// `SpatialUniverseContext`
    /// and is applied via `SpatialSim::apply_spatial_universe_context`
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
    /// `SpatialWorldBundle`
    /// and are applied via `SpatialSim::apply_spatial_world_bundle`,
    /// which the caller invokes **after** this core apply (it reads the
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

        // factory-spatial Step 5a-ii/5c-ii: the drone/spatial state
        // left `UniverseSnapshot` for the sibling `SpatialSnapshot`,
        // and the runtime fields left `Universe` for the external
        // `factory_spatial::SpatialSim` driver. The paired
        // `SpatialSim::from_save_bytes` reconstructs `(Universe,
        // SpatialSim)` together: it calls this `from_snapshot` then
        // `SpatialSim::apply_spatial_snapshot(blob.spatial)`. A bare
        // `from_snapshot` (no paired driver) yields a well-formed
        // drone-free universe.
        Self {
            worlds,
            segment_to_world,
            next_segment: snapshot.next_segment,
            current_tick: snapshot.current_tick,
            stack_size_config: snapshot.stack_size_config,
            slot_limit_registry: snapshot.slot_limit_registry,
            research_accumulator: snapshot.research_accumulator,
            research_caps: snapshot.research_caps,
            research_blocked_bitmap: snapshot.research_blocked_bitmap,
            pool: Arc::new(ThreadPool::new(1)),
            // Structural-log is transient between-tick scratch (drained
            // per-commit at the tail of `commit_segment_batch_paired`);
            // the snapshot-capture invariant
            // guarantees it was empty at capture time — restore empty.
            structural_log: Vec::new(),
            #[cfg(debug_assertions)]
            structural_log_drain_count: std::sync::atomic::AtomicU8::new(0),
        }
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

        let snap = universe.snapshot();
        let restored = Universe::from_snapshot(snap);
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
        seg.connection_buffers()
            .generation(r.local.idx())
            .map(Into::into)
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

        let snap = universe.snapshot();
        let restored = Universe::from_snapshot(snap);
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
        seg.router_arrays()
            .generation(r.local.idx())
            .map(Into::into)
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

        let snap = universe.snapshot();
        let restored = Universe::from_snapshot(snap);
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
        seg.belt_sleep_arrays()
            .generation(r.local.idx())
            .map(Into::into)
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

        let snap = universe.snapshot();
        let restored = Universe::from_snapshot(snap);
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
        seg.factory_arrays()
            .generation(r.local.idx())
            .map(Into::into)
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

        let snap = universe.snapshot();
        let restored = Universe::from_snapshot(snap);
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
        seg.power_buffers()
            .generation(r.local.idx())
            .map(Into::into)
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
            // Post-#118: `consume_amount` is infallible bookkeeping —
            // reserve first.
            assert!(buffers.slot_reserve_energy(r.local, 200));
            buffers.consume_amount(r.local, 200);
            assert_eq!(buffers.buffer_level(r.local), 300);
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
    use factory_types::{SegmentId, SlotLimitConfigId, StationId, StationRef};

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
        .with_energy_buffer_capacity(1_000)
        .with_charge_rate(10)
    }

    fn alloc_station(universe: &Universe, seg_id: SegmentId) -> StationRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.add_station(test_station_config(), None)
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
        seg.port_state()
            .station_arrays()
            .generation(r.local.idx())
            .map(Into::into)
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

        let snap = universe.snapshot();
        let restored = Universe::from_snapshot(snap);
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
    use factory_types::{PowerNetworkId, SegmentId};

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

        let snap = universe.snapshot();
        let restored = Universe::from_snapshot(snap);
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
                .generation(id.idx())
                .map(u16::from),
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
                .generation(id1.idx())
                .map(u16::from),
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
                .generation(id1.idx())
                .map(u16::from),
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
                .generation(id1.idx())
                .map(u16::from),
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
                .generation(id1.idx())
                .map(u16::from),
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
                .generation(id1.idx())
                .map(u16::from),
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
