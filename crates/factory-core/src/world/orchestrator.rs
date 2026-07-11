//! Universe orchestration for multi-segment simulation.
//!
//! Contains the `Universe` struct that coordinates segments, power networks,
//! and consumer logistics into a coherent simulation tick.

// The consumer-network / cancel-lane / scheduler-IPC / spatial-snapshot
// machinery lives on `factory_drone::SpatialSim`; only the generic
// two-lane seam vocab (`StructuralEvent`) is referenced here. There is
// no `Universe`-level slot-bank coordinate / joined-info accessor — the
// joined accessors are on `factory_drone::SpatialSim`.
use crate::execution::{SimulationPool, ThreadPool};
use crate::fluid::FactoryFluidBufferInfo;
use crate::logistics::{
    ObservedStorageState, RouterInfo, SlotLimitConfig, SlotLimitConfigRegistry, StackSizeConfig,
};
use crate::port::StructuralEvent;
use crate::power::{NetworkStats, PowerNetwork, PowerNodeGraph};
use crate::production::factory::{FactoryBufferInfo, FactoryStatus};
use crate::utils::WakeableArrays;
use crate::utils::dense_map::DenseMap;
use crate::utils::packed_bitmap::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use factory_spatial::{WorldCoords, WorldGeometry};
use factory_types::{
    BeltId, BeltRef, ConnectionBufferRef, CyclicGeneratorId, EnergyBufferId, EntityKind, FactoryId,
    FactoryRef, FluidEntityId, FluidNodeRef, ItemType, PassiveConsumerId, PassiveGeneratorId,
    PowerBufferRef, PowerNetworkId, PowerNetworkRef, PowerNodeId, PowerNodeRef, PowerRole,
    PoweredEntityId, ResearchTypeId, RouterRef, SegmentId, SlotBankId, SlotBankRef,
    SlotLimitConfigId, StorageId, StorageRef, Ticks, WorldId,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tracing::info_span;

use super::segment::{Segment, SegmentEntityCounts};

// The cancel-lane effect helpers (`core_effect_for`,
// `cancel_sweep_kinds`) + the render-only flight registry
// (`ActiveFlight`, `FlightStatus`) live in `factory_drone::sim` with
// the `SpatialSim` driver (they belong with the cancel-lane /
// `active_flights` state). There is no substrate-side `CoreEffect`
// Return variant — return is a spatial-only event in
// `factory_drone::sim`, composed via `return_scheduler_event`; the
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
    /// The segment-id space is exhausted. `add_segment` would mint
    /// index `>= u16::MAX` (the `SegmentId::NONE` sentinel), or `insert_segment`
    /// supplied index `== u16::MAX`. The top `u16` slot is reserved as the
    /// `NONE` sentinel and can never name a live segment.
    IdSpaceExhausted,
    /// A detached `Segment` carried a container already over
    /// [`SEGMENT_LOCAL_ID_CAP`](factory_types::SEGMENT_LOCAL_ID_CAP) rows and
    /// was rejected at attach. Names the first over-cap family.
    EntityCapExceeded { kind: EntityKind },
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
            AddSegmentError::IdSpaceExhausted => {
                write!(
                    f,
                    "segment-id space exhausted: index would collide with the \
                     SegmentId::NONE sentinel (u16::MAX)"
                )
            }
            AddSegmentError::EntityCapExceeded { kind } => {
                write!(
                    f,
                    "detached segment carries an over-cap {:?} container (> {} rows)",
                    kind,
                    factory_types::SEGMENT_LOCAL_ID_CAP
                )
            }
        }
    }
}

impl std::error::Error for AddSegmentError {}

/// Error returned when adding a world fails.
///
/// The sole failure is world-id-space exhaustion — the mirror of the
/// [`AddSegmentError::IdSpaceExhausted`] segment-mint guard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddWorldError {
    /// The world-id space is exhausted: the next auto-minted index would
    /// be `>= u16::MAX` (the [`WorldId::NONE`](factory_types::WorldId)
    /// sentinel). The top `u16` slot is reserved as the `NONE` sentinel and
    /// can never name a live world; at 65 535 live worlds the next mint is
    /// rejected rather than corrupting the id space.
    IdSpaceExhausted,
}

impl std::fmt::Display for AddWorldError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AddWorldError::IdSpaceExhausted => {
                write!(
                    f,
                    "world-id space exhausted: index would collide with the \
                     WorldId::NONE sentinel (u16::MAX)"
                )
            }
        }
    }
}

impl std::error::Error for AddWorldError {}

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
/// power networks and can contain slot banks in the same consumer
/// networks. Cross-World power connections are a type error.
///
/// World owns segments and power networks; consumer networks live on
/// the driver-side `SpatialSim` (cross-world by design). See
/// `docs/claude/multiplayer.md` for the deployment model.
pub struct World {
    /// Unique identifier for this world within the universe.
    /// Set by [`DenseMap::allocate_with`] at construction; immutable thereafter.
    pub(super) id: WorldId,
    /// Position of this world within the Universe coordinate space,
    /// wrapped in [`WorldGeometry`]. Set at construction, immutable
    /// (Worlds can't move). The public [`World::coords`] accessor
    /// returns the bare [`WorldCoords`]; `WorldSnapshot.coords` is
    /// `WorldCoords` (the geometry wrapper is not serialized).
    pub(super) geometry: WorldGeometry,
    /// Segment map. **BTreeMap** (not HashMap) so iteration order is deterministic
    /// — required for lockstep multiplayer, since merge phases (consumer messages,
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
    /// Node index for the segment-resident consumer-agnostic power buffers
    /// — the `node_buffers` sibling, keyed to cross-segment
    /// refs because the SoA rows live on segments. Maintained at
    /// attach/detach/node-removal + the segment-batch remove sweep; consumed
    /// by the network-split component walk.
    pub(super) node_segment_power_buffers: BTreeMap<PowerNodeId, Vec<PowerBufferRef>>,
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
            node_segment_power_buffers: BTreeMap::new(),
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
            node_segment_power_buffers: self.node_segment_power_buffers.clone(),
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
    /// *and* from `Segment`'s rkyv derives is excluded from the hash. Universe-level state (consumer
    /// networks, research, registries, `current_tick`) is intentionally
    /// not covered here; callers that need a universe-wide checksum
    /// should use `SpatialSim::state_hash` (the combined universe-wide
    /// checksum lives on the driver side).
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
    /// every call (#97 tracks deduplicating / skipping this work at the
    /// broadcast layer).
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

/// The deterministic re-attempt cadence for sticky-intent segments (1 second
/// at 32 TPS). A decompiled sticky segment is re-attempted only on the tick
/// where `current_tick % STICKY_RECOMPILE_INTERVAL_TICKS == segment_id.idx() %
/// STICKY_RECOMPILE_INTERVAL_TICKS` — the per-segment stagger spreads validator
/// work across the interval, and both inputs are replicated so every peer picks
/// the same tick. The value trades attempt cost (one eligibility + plan-pass
/// dry run per candidate per interval) against recompile responsiveness; it is
/// **not** per-segment configurable (a recorded non-goal).
pub const STICKY_RECOMPILE_INTERVAL_TICKS: Ticks = 32;

/// The universe contains all worlds, power networks, consumer logistics,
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
    /// Index of segments currently in compiled mode: the narrowed
    /// visit set for [`Universe::drain_segment_decompile_events`], replacing
    /// its all-segment per-tick sweep.
    ///
    /// Maintenance contract — every way a segment can (stop) being compiled:
    /// - **insert**: the two sanctioned compile sites — the commit choke point
    ///   (`commit_segment_locked`, where a `UserRequested` compile lands) AND
    ///   the sticky-recompile attempt pass (`attempt_sticky_recompiles`, which
    ///   inserts on its own success, bypassing the choke point) — plus segment
    ///   insertion/restore (`insert_segment_internal`, `apply_world_snapshot`,
    ///   `from_snapshot`) when the segment carries `compiled_state`;
    /// - **remove**: the drain's self-clean ONLY, plus segment/world teardown
    ///   (`remove_segment`, `remove_world_cache`, `apply_world_snapshot`'s
    ///   replaced set). ALL decompiles — user ops and the coarse hook (which
    ///   land at the commit choke point) as much as `run_compiled`'s
    ///   `CompiledOutcome` and the power-topology hooks (which don't) — leave
    ///   a pending event in the segment's log, so the entry must survive
    ///   until the next drain visits, takes the events, and drops it.
    ///   Removing at decompile time would orphan the event.
    ///
    /// Deliberately absent from `UniverseSnapshot` (rebuilt from each
    /// segment's `compiled_state` at restore) and from `state_hash` —
    /// determinism-inert bookkeeping, exactly like `segment_ids_cache`.
    pub(super) compiled_segments: BTreeSet<SegmentId>,

    /// Candidate index for the sticky-recompile attempt pass: every segment
    /// whose `compile_intent == Sticky`. Derived state — **never serialized or
    /// hashed** (`Skip`-class, exactly like `compiled_segments`); rebuilt at
    /// the same restore/install seams from each segment's `compile_intent`.
    /// Maintained by a **post-commit reconcile-from-state** at the Universe
    /// choke point (`commit_segment_locked` — insert on `Sticky`, remove on
    /// `OneShot`), uniform across arm / disarm / partial-failure / the
    /// already-compiled no-op path, so no `&mut Universe` is needed inside the
    /// op arms (which hold only `&mut Segment`). The attempt pass iterates this
    /// in ascending `SegmentId` and filters `!is_compiled()` live — a
    /// sticky-but-compiled entry costs one bool read.
    ///
    /// Maintenance contract mirrors `compiled_segments`: insert at the commit
    /// choke point + the three install/restore seams (`insert_segment_internal`,
    /// `apply_world_snapshot`, `from_snapshot`) when a segment carries
    /// `Sticky`; remove at segment/world teardown (`remove_segment`,
    /// `remove_world_cache`) + `apply_world_snapshot`'s replaced set. No
    /// drain-time self-clean (unlike `compiled_segments`): membership tracks
    /// intent, not compile status.
    pub(super) sticky_segments: BTreeSet<SegmentId>,

    // Consumer logistics
    //
    // The consumer/spatial runtime state (the consumer networks,
    // `network_config_ids`, `segment_spatial`,
    // `transport_cost_registry`, the cancel queues, the render-only
    // `active_flights` registry) lives on the external
    // `factory_drone::SpatialSim` driver, not on `Universe`.
    // `factory-core` is fully topology-agnostic; the
    // generic two-lane seam vocab (`structural_log` below,
    // `port::effect::*`, `port::state::SegmentPortState`,
    // `port::slot_bank`, `port::config`) is core-owned. There is **no**
    // `factory-core →` consumer Cargo edge — `SpatialSim`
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

    /// Carrier-clean structural-event log. Each `commit_segment_batch`
    /// hand-off (the single `apply_commit_side_effects` site) appends
    /// the commit's `CommitResult.structural_removals` here; the
    /// external `SpatialSim::commit_segment_batch_paired` drains +
    /// consumes the log **per-commit, at its tail** (after the
    /// add-mirror loop), so the spatial-side slot-bank `network_id`
    /// lookup at consume time happens
    /// before any subsequent commit can reuse the slot. Generic
    /// substrate seam vocab only — the events carry no spatial type
    /// (consumers do their own joins at consume time).
    structural_log: Vec<StructuralEvent>,
    /// Channel-ownership debug counter for `structural_log` drains.
    /// Counts per-tick orchestrator-side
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
            compiled_segments: BTreeSet::new(),
            sticky_segments: BTreeSet::new(),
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
    /// client-mirror `factory_drone::SpatialSim::new_client_mirror`
    /// (the client-mirror *mode* lives
    /// entirely on `SpatialSim` — the `Universe` itself is
    /// mode-agnostic, so this is functionally identical to
    /// [`Self::new`] and exists only to document embedder intent).
    /// `SpatialSim::tick` does not advance the consumer-network
    /// scheduler state in client-mirror mode; embedders are responsible
    /// for receiving authoritative per-tick consumer outputs from a
    /// server-mode pair and applying them before each tick — see
    /// `docs/claude/spatial-boundary.md` for the apply ordering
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
    /// be paired with a client-mirror `SpatialSim` (functionally
    /// identical to [`Self::new_with_pool`] —
    /// exists only to document embedder intent).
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
    /// scoped parallel-visit seam for composition addons.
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
    ///
    /// Infallible boot/setup convenience: **panics** on world-id-space
    /// exhaustion (65 535 live worlds — see [`Self::add_world_checked`]),
    /// which no realistic boot fixture reaches. Mid-session, networked-mode
    /// topology growth must ride `UniverseOp::AddWorld` (in `factory-protocol`)
    /// on the lockstep wire — a direct `add_world` desyncs every connected
    /// client (no channel announces the new `WorldId`, so clients cannot
    /// subscribe; reconnect is the only path).
    pub fn add_world(&mut self, coords: WorldCoords) -> WorldId {
        self.add_world_checked(coords)
            .expect("world-id space exhausted (65 535 live worlds)")
    }

    /// Fallible mint: the id-space-guarded primitive
    /// [`Self::add_world`] delegates to, and the apply-time authority for
    /// `UniverseOp::AddWorld` (in `factory-protocol`).
    ///
    /// Mirrors the segment-mint guard ([`Self::add_segment`]'s
    /// `IdSpaceExhausted` arm): rejects an allocation whose index would
    /// collide with the [`WorldId::NONE`](factory_types::WorldId) sentinel
    /// (`u16::MAX`) rather than corrupting the id space. Every mint ingress
    /// funnels through here, so no path can silently name the sentinel.
    pub fn add_world_checked(&mut self, coords: WorldCoords) -> Result<WorldId, AddWorldError> {
        if !self.can_add_world() {
            return Err(AddWorldError::IdSpaceExhausted);
        }
        Ok(self
            .worlds
            .allocate_with(|id| World::new_with_coords(id, coords)))
    }

    /// Whether a fresh [`Self::add_world`] / [`Self::add_world_checked`] can
    /// mint without colliding with the `WorldId::NONE` sentinel.
    /// `false` at 65 535 live worlds. The server's schedule-time `AddWorld`
    /// validation reads this for a loud early error; the apply-time
    /// deterministic authority is [`Self::add_world_checked`].
    pub fn can_add_world(&self) -> bool {
        self.worlds.peek_next_index() < u16::MAX as usize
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
    /// through every slot bank to cancel in-flight trips — use the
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
    /// - the spatial-side consumer networks (universe-scoped; some
    ///   networks may still serve slot banks in remaining worlds).
    /// - `active_flights` (render-only registry; entries that
    ///   reference the dropped world's segments are left intact and
    ///   become dangling — readers must no-op gracefully on missing
    ///   segment lookups).
    /// - `pending_demand_expired_applies` /
    ///   the paired spatial-side demand-expiry queue (universe-scoped apply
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
            // the dropped world's segments leave the compiled + sticky indices.
            self.compiled_segments.remove(seg);
            self.sticky_segments.remove(seg);
            // The scheduler-facing `segment_spatial` entries are not
            // dropped here — the paired
            // `factory_drone::SpatialSim::remove_world_cache` drops
            // them from `SpatialSim.segment_spatial` after this core
            // call, using the `RemovedWorldCache.segments` this returns.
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

    /// Whether a world with `world_id` is present in the universe.
    ///
    /// The `UniverseOp::AddWorldSegment` apply arm (in `factory-protocol`)
    /// re-checks this **before** `add_segment`: the target world
    /// may have been removed in the schedule→apply window, and `add_segment`
    /// panics on a missing world. A miss maps to a deterministic no-op-warn
    /// on every peer.
    pub fn world_exists(&self, world_id: WorldId) -> bool {
        self.worlds.contains_key(world_id)
    }

    /// Adds a segment to the specified world with an auto-generated ID.
    ///
    /// Pass a **bank-empty**
    /// `Segment` — slot banks carry spatial-owned state and must be added
    /// via `factory_drone::SpatialSim::commit_segment_batch_paired`
    /// after attachment.
    ///
    /// Boot/setup API: mid-session use in networked mode silently desyncs
    /// clients (no channel announces the new `SegmentId`). Mid-session
    /// segment creation rides `UniverseOp::AddWorldSegment` (in
    /// `factory-protocol`; topology) + the segment-tier op channel (content);
    /// the shared apply body pairs the spatial seed via
    /// `ScheduledApplyHook::on_segment_added`.
    pub fn add_segment(
        &mut self,
        world_id: WorldId,
        segment: Segment,
    ) -> Result<SegmentId, AddSegmentError> {
        // Entity-cap gate: the next auto-minted index must stay
        // below `u16::MAX`, which is reserved as the `SegmentId::NONE`
        // sentinel. At `next_segment == u16::MAX` the `as u16` cast would mint
        // the sentinel (and the following add would wrap to index 0), so error
        // before minting rather than corrupting the segment id space.
        if self.next_segment >= u16::MAX as usize {
            return Err(AddSegmentError::IdSpaceExhausted);
        }
        let id = SegmentId::new(self.next_segment as u16, 0);
        self.next_segment += 1;
        self.insert_segment_internal(world_id, id, segment)?;
        Ok(id)
    }

    /// Inserts a segment with a specific ID into the specified world.
    ///
    /// Pass a **bank-empty**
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
        // Entity-cap gate: reject the reserved `SegmentId::NONE`
        // index (u16::MAX). Explicit ids arrive via restore / client resync;
        // installing a segment at the sentinel slot must be unrepresentable.
        // (`add_segment` already guards its auto-mint; this covers the explicit
        // `insert_segment` route.)
        if id.idx() == u16::MAX as usize {
            return Err(AddSegmentError::IdSpaceExhausted);
        }
        // Entity-cap gate: reject a detached `Segment` whose
        // containers are already over the per-family cap — a `with_id`/`new`
        // caller supplied an over-cap `Vec`, or a corrupt restore. O(#families)
        // live-count reads; covers every route into a `Universe`, present and
        // future. Fresh / under-cap segments (the only in-tree inputs, incl.
        // restore) pass for free.
        if let Some(kind) = segment.first_over_cap_container() {
            return Err(AddSegmentError::EntityCapExceeded { kind });
        }
        // A segment must be inserted
        // bank-empty. Slot banks carry spatial-owned state
        // (`coordinates` / `network_id` in the spatial-owned
        // per-segment spatial index) that only
        // `SpatialSim::commit_segment_batch_paired` can seed — a
        // detached `Segment` with pre-added slot banks would silently
        // lose those fields. In-tree embedders always pass empty
        // segments (`SegmentBuilder` has no slot-bank method);
        // save/load + subscribe-resync bulk-install `SegmentSpatialState`
        // by a separate path. Add slot banks via the paired API after
        // insertion.
        #[cfg(feature = "sanity-check")]
        debug_assert_eq!(
            segment.port_state().slot_banks().len(),
            0,
            "insert a bank-empty Segment — add slot_banks via \
             SpatialSim::commit_segment_batch_paired after attachment"
        );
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
        let inserted_compiled = segment.is_compiled();
        let inserted_sticky =
            segment.compile_intent() == super::compiled_state::CompileIntent::Sticky;
        let w = self.worlds.get_mut(world_id).expect("world not found");
        w.segments.insert(id, Arc::new(Mutex::new(segment)));
        w.segment_ids_cache.insert(id);
        // Update reverse index
        self.segment_to_world.insert(id, world_id);
        // an inserted segment can already carry `compiled_state` / a `Sticky`
        // intent (clone/restore-built fixtures) — index both like the restore
        // seams do.
        if inserted_compiled {
            self.compiled_segments.insert(id);
        }
        if inserted_sticky {
            self.sticky_segments.insert(id);
        }

        // The per-segment `SegmentSpatialState` create + the
        // consumer-queue request-ID counter seed live on the paired
        // `factory_drone::SpatialSim::{add_segment, insert_segment}`,
        // which seed with the registered `SegmentId` returned by
        // (or passed to) this core insert — seeding from a pre-`set_id`
        // placeholder id would let multiple segments emit colliding
        // `RequestId`s. The serialized `Segment` carries no consumer
        // state and the runtime spatial state lives on `SpatialSim`. No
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
    /// `pub` (not `pub(crate)`) because the
    /// `SpatialSim` cancel-lane / pre-drain / scheduler IPC reach
    /// segments cross-crate through this accessor (clone-free).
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

    /// Drains every segment's per-tick decompile-event log, returning a
    /// `(segment, reason)` for each compiled→interpreted flip since the last
    /// drain and leaving each log empty.
    ///
    /// **Determinism-inert** — the logs are `Skip`ped and excluded from
    /// `PartialEq`/`state_hash`, so this is a pure render/UX surface. It is the
    /// single centralized drain every embedder tick calls: the networked
    /// mirror and listen host surface the reasons as
    /// `SegmentDecompiled` events; a **dedicated server calls it and discards**
    /// so the logs (fed by `run_compiled`, the coarse `commit_inner` hook, and
    /// the power-topology hooks) cannot grow unbounded on the authoritative
    /// process. Every tick MUST call it exactly once.
    ///
    /// Visits only the `compiled_segments` index — a segment can hold
    /// undrained events only if it has been compiled since the last drain,
    /// and both sanctioned compile sites (the commit choke point and the
    /// sticky-recompile attempt pass) insert it there. Entries **self-clean**
    /// here: a visited segment that is no longer
    /// compiled (decompiled between drains by `run_compiled`, the coarse
    /// hook, or a power-topology hook) is dropped from the index after its
    /// events are taken, so a segment that stays interpreted costs nothing.
    pub fn drain_segment_decompile_events(
        &mut self,
    ) -> Vec<(SegmentId, super::compiled_state::DecompileReason)> {
        let mut events = Vec::new();
        let mut stale: Vec<SegmentId> = Vec::new();
        for &segment_id in &self.compiled_segments {
            let Some(seg_arc) = self.segment_arc(segment_id) else {
                stale.push(segment_id);
                continue;
            };
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            for reason in seg.take_decompile_events() {
                events.push((segment_id, reason));
            }
            if !seg.is_compiled() {
                stale.push(segment_id);
            }
        }
        for segment_id in stale {
            self.compiled_segments.remove(&segment_id);
        }
        events
    }

    /// Drains this tick's per-segment **compile**-event logs (the mirror of
    /// [`Self::drain_segment_decompile_events`]): every interpreted→compiled
    /// flip's [`CompileTrigger`](super::compiled_state::CompileTrigger),
    /// surfaced by the networked mirror / listen host as `SegmentCompiled`, or
    /// discarded on a dedicated server.
    ///
    /// Visits the same `compiled_segments` index (every compile — commit choke
    /// point OR the sticky attempt pass — inserts the segment there before the
    /// post-tick drain). **Does NOT self-clean the index** — that is the
    /// decompile drain's job. **MUST be called before
    /// `drain_segment_decompile_events` each tick**: the decompile drain drops
    /// now-interpreted segments from `compiled_segments`, so draining compiles
    /// *after* it would strand the compile event of a segment that compiled and
    /// decompiled in the same tick (the mutate+compile cosmetic quirk).
    pub fn drain_segment_compile_events(
        &mut self,
    ) -> Vec<(SegmentId, super::compiled_state::CompileTrigger)> {
        let mut events = Vec::new();
        for &segment_id in &self.compiled_segments {
            let Some(seg_arc) = self.segment_arc(segment_id) else {
                continue;
            };
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            for trigger in seg.take_compile_events() {
                events.push((segment_id, trigger));
            }
        }
        events
    }

    /// The sticky-recompile **attempt pass** — the deterministic path back to
    /// "auto" without a heuristic in core.
    ///
    /// Runs on both peers at a pinned per-tick position: **after every
    /// scheduled drain** (Segment, spatial-segment, ghost, power-topology — so
    /// no schedulable mutation can invalidate a passed gate) and **immediately
    /// before `CompositionDriver::run`**. For every sticky candidate whose
    /// staggered cadence fires this tick and that is currently interpreted, it
    /// runs the gate (`Segment::attempt_sticky_compile`: full eligibility THEN
    /// the shared plan-pass pre-check) and, on success, compiles the segment
    /// (`StickyRecompile`) and inserts it into `compiled_segments` — this pass
    /// is the **second sanctioned compile site**, so it must maintain that
    /// index itself (the commit choke point never sees this compile). Without
    /// the insert a self-healed segment's compile + next decompile events
    /// strand forever.
    ///
    /// Determinism: attempt timing is `f(current_tick, segment_id, intent,
    /// is_compiled)`; the outcome is eligibility + the shared pre-check over
    /// hashed segment/registry state; the compile effect is the same transition
    /// a wire compile performs. Candidates iterate in ascending `SegmentId`
    /// (the `BTreeSet` order every other cross-segment pass uses). A segment
    /// that compiles then aborts on its first tick (a phase-locked oscillation)
    /// has its zero-lifetime event pair suppressed in `Segment::run`.
    pub fn attempt_sticky_recompiles(&mut self) {
        let current_tick = self.current_tick;
        // Cadence filter. Overflow-safe modular form (no `tick + stagger` sum —
        // `Ticks = u32` end-of-space would debug-panic on the add). Collected
        // first (ascending `SegmentId`) so the compile + index insert below can
        // take `&mut self` without holding the `sticky_segments` borrow.
        let candidates: Vec<SegmentId> = self
            .sticky_segments
            .iter()
            .copied()
            .filter(|sid| {
                current_tick % STICKY_RECOMPILE_INTERVAL_TICKS
                    == (sid.idx() as Ticks) % STICKY_RECOMPILE_INTERVAL_TICKS
            })
            .collect();

        for sid in candidates {
            // Clone the arc so no `self.worlds` borrow is held across the
            // compile + `compiled_segments` insert below.
            let Some(seg_arc) = self.segment_arc(sid).cloned() else {
                continue;
            };
            let compiled = {
                let mut seg = seg_arc.lock().expect("segment lock poisoned");
                // Filter compiled entries live — a sticky segment stays a
                // candidate while compiled (one bool read per interval).
                if seg.is_compiled() {
                    continue;
                }
                seg.attempt_sticky_compile(&self.slot_limit_registry)
            };
            if compiled {
                self.compiled_segments.insert(sid);
            }
        }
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

    /// Returns the live (non-tombstoned) entity counts for a segment — one per
    /// [`EntityKind`](factory_types::EntityKind) family plus the shared
    /// [`SEGMENT_LOCAL_ID_CAP`](factory_types::SEGMENT_LOCAL_ID_CAP); `None` if
    /// the segment is unknown. Unlike the raw `*_count` accessors (which report
    /// the high-water length *including* tombstones), these are the live counts
    /// the entity-cap contract measures headroom against —
    /// `counts.headroom(kind)` gives a family's remaining mint capacity.
    pub fn segment_entity_counts(&self, segment: SegmentId) -> Option<SegmentEntityCounts> {
        Some(
            self.segment(segment)?
                .lock()
                .expect("segment lock poisoned")
                .entity_counts(),
        )
    }

    /// Read-only compiled-mode eligibility check for `segment`:
    /// `Some(Ok(()))` if the segment could compile right now, `Some(Err(errors))`
    /// with the full [`ValidationError`](super::validation::ValidationError) list
    /// if not, `None` if the segment isn't in this universe. The client-side
    /// pre-submit validator behind `WorldRef::can_compile` — a mirror holds the
    /// same segment arrays as the server, so this reads identically on both. The
    /// wire-carried `SegmentOp::CompileSegment` remains the authoritative
    /// decision (validated at apply); this is the preview an embedder runs to
    /// gate the compile button / show the reason before submitting.
    pub fn segment_can_compile(
        &self,
        segment: SegmentId,
    ) -> Option<Result<(), Vec<super::validation::ValidationError>>> {
        let seg = self.segment(segment)?;
        let guard = seg.lock().expect("segment lock poisoned");
        Some(guard.can_compile(self.slot_limit_registry()))
    }

    /// The segment's standing compile intent
    /// ([`CompileIntent`](super::compiled_state::CompileIntent)), or `None` if
    /// the segment isn't in this universe. Behind `WorldRef::compile_intent`.
    pub fn segment_compile_intent(
        &self,
        segment: SegmentId,
    ) -> Option<super::compiled_state::CompileIntent> {
        let seg = self.segment(segment)?;
        let guard = seg.lock().expect("segment lock poisoned");
        Some(guard.compile_intent())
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

    /// Returns the current sidecar generation for a segment power-buffer
    /// slot, or `None` if the segment or slot doesn't exist. The mechanical
    /// mirror of [`Self::storage_generation`] for the consumer-agnostic
    /// `PowerBufferArrays` family — a read accessor for callers that need to
    /// stamp a wire ref (e.g. `PowerTopologyOp::AttachPowerBuffer`) at
    /// link-time.
    ///
    /// **Liveness-blind**, exactly like `storage_generation`: a
    /// tombstoned-but-not-yet-reused slot returns its retained generation
    /// (`Some`), not `None`; `None` means a missing segment or an
    /// out-of-range slot index. This matches the stamping use-case — a
    /// caller stamps the returned value onto a wire ref, and the apply-time
    /// authority for liveness is the generation-plus-node re-gate inside
    /// `World::attach_power_buffer` (the op applies ticks after
    /// acceptance), not this snapshot read. `validate_power_buffer_ref` is
    /// the client-side pre-submission validator only — it does not run at
    /// apply.
    pub fn power_buffer_generation(&self, r: PowerBufferRef) -> Option<u16> {
        let seg_arc = self.segment(r.segment)?;
        let segment = seg_arc.lock().ok()?;
        segment
            .power_buffer_arrays()
            .generation_of(r.local)
            .map(|g| g.raw())
    }

    /// Validates an external `StorageRef` against the server's current
    /// per-slot generation sidecar.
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

    /// Validates an external `PowerBufferRef` (a consumer-agnostic segment
    /// power buffer) against the per-slot generation sidecar in
    /// the segment's `PowerBufferArrays`. Same contract as
    /// `Self::validate_storage_ref` (private sibling).
    ///
    /// `pub` (not `pub(super)`): the spatial wire pipeline's
    /// slot-bank power-source arm
    /// (`factory_drone::mutation::apply_wire_spatial_segment_batch`)
    /// validates the linked buffer cross-crate — the same posture as
    /// [`Self::validate_slot_bank_ref`].
    pub fn validate_power_buffer_ref(
        &self,
        r: PowerBufferRef,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<PowerBufferRef>> {
        use super::ref_validation::{StaleRefError, check_tombstoned_generation};
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(
            segment.power_buffer_arrays(),
            r,
            r.local,
            claimed_generation,
        )
    }

    /// Validates an external `ConnectionBufferRef` against the per-slot
    /// generation sidecar in the segment's `ConnectionBufferArrays`.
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
    /// sidecar in the segment's `RouterArrays`.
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
    /// sidecar in the segment's `BeltSleepArrays`.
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
    /// sidecar in the segment's `FactoryArrays`.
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

    /// Validates an external `SlotBankRef` against the server's current
    /// per-slot generation sidecar inside `SlotBankArrays`.
    ///
    /// Returns `Ok(())` on a live + matching-generation slot, `Err(StaleRefError::NotFound)`
    /// if the segment is gone or the slot is tombstoned, `Err(StaleRefError::Mismatch)`
    /// if the slot is alive but the generation has bumped since the
    /// caller captured it.
    ///
    /// **Public cross-crate ABA primitive** (`pub` rather than
    /// `pub(super)` so the spatial wire protocol crate's
    /// `apply_wire_spatial_segment_batch` can validate slot-bank wire refs
    /// against the server's current per-slot generation sidecar without
    /// reaching through the `validate_wire_ops` wrapper — the spatial
    /// wire ops are a different enum so the wrapper doesn't apply).
    pub fn validate_slot_bank_ref(
        &self,
        r: SlotBankRef,
        claimed_generation: u16,
    ) -> Result<(), super::ref_validation::StaleRefError<SlotBankRef>> {
        use super::ref_validation::{StaleRefError, check_tombstoned_generation};
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(
            segment.port_state().slot_banks(),
            r,
            r.local,
            claimed_generation,
        )
    }

    /// Validates an external `EnergyBufferId` against the per-slot
    /// generation sidecar in `Universe.energy_buffer_arrays`.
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
    /// generation sidecar in `Universe.power_network_generations`.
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

    // The consumer-network ref validator lives on
    // `factory_drone::SpatialSim` (it reads the spatial-owned consumer
    // networks + their generation sidecar) and calls the
    // `pub` core helper
    // `factory_core::world::check_dense_map_generation` cross-crate.

    /// Returns the slot limit config ID for a storage.
    pub fn storage_slot_limit_config_id(&self, storage: StorageRef) -> Option<SlotLimitConfigId> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_slot_limit_config_id(storage.local)
    }

    // There are no storage write op shims (set_slot, take_slot,
    // move_stack, split_stack, push_stacks) on `Universe` — callers
    // route through `Universe::commit_segment_batch` with a
    // `SegmentMutationBatch::storage_*(...)` builder. See
    // `docs/claude/overlay.md`.

    // -------------------------------------------------------------------------
    // Consumer Logistics
    // -------------------------------------------------------------------------

    // The consumer-network / active_flights / cancel-lane /
    // consume_structural-consumer / transport-cost-config /
    // removed-world-cascade methods live on the
    // external `factory_drone::SpatialSim` driver (it owns the
    // spatial runtime state). `drain_structural_log` /
    // `structural_log_is_empty` (the generic two-lane seam) +
    // `prepare_sync_bitmaps_all` / `run_closed_tick_core_{pre,wave}`
    // / `advance_tick` are the `pub` core phase seams the
    // driver calls. No `core -> spatial` Cargo edge.

    /// Drains the carrier-clean structural-event log. `pub` cross-crate
    /// seam: the external `SpatialSim::commit_segment_batch_paired`
    /// drains here **per-commit, at its tail** (after the add-mirror
    /// loop) and consumes the entries on its own (spatial-owned)
    /// `segment_spatial` / consumer networks (the `consume_structural`
    /// consumer lives in `factory_drone::SpatialSim`; the producer
    /// and this drain are core-owned). Substrate vocab only
    /// (`StructuralEvent`).
    ///
    /// **Channel-ownership contract:** at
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
    /// The `factory_drone`
    /// `Addon` hooks take `&Universe`, so no composition addon can
    /// drain this `&mut self` channel in-hook (compile-time enforced).
    /// In production the spatial addon drains the structural log per-commit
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
                 drain `structural_log` per tick (the Addon hooks are \
                 `&Universe`, so this is a direct `&mut Universe` caller; see \
                 CompositionDriver / Addon docs in the driver crate).",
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
    /// debug-asserts. Called by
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

    /// Reset the per-segment channel-ownership debug counters.
    /// Iterates every segment and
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
    /// spatial addon's per-segment scheduler-event counter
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
    /// `pub` cross-crate seam: the
    /// `SpatialSim` capture guards
    /// (`spatial_snapshot` / `spatial_universe_context` /
    /// `segment_spatial_touching_world` / the `segment_spatial(id)`
    /// raw-accessor `debug_assert!`) assert the **core half** of the
    /// "no `SpatialSim::tick` pending mid-capture" invariant through
    /// this accessor (`SpatialSim` can't reach the private
    /// `structural_log`).
    pub fn structural_log_is_empty(&self) -> bool {
        self.structural_log.is_empty()
    }

    // There is no `Universe`-level joined slot-bank coordinate / info
    // accessor — `coordinates` / `network_id` live on the spatial-owned
    // per-segment spatial index, and `factory-core` cannot reach the
    // driver crate. The joined accessors live on the driver-side
    // `factory_drone::SpatialSim`, which composes `Segment::slot_bank_info`
    // with the spatial-side fields.

    /// Returns the number of slot banks in a segment.
    pub fn slot_bank_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segment_arc(segment)?
                .lock()
                .unwrap()
                .port_state()
                .slot_banks()
                .len(),
        )
    }

    // There is no `Universe`-level slot-bank energy accessor — a slot
    // bank carries no core energy state; trip energy lives on
    // the linked segment `PowerBufferArrays` row
    // (`Segment::power_buffer_arrays`).

    // There is no `Universe`-level slot-bank agent-count accessor — the
    // transport-agent reservoir is spatial-owned. The joined accessor
    // lives on the driver-side `factory_drone::SpatialSim` (joins the
    // live `(available, in_flight)` from the spatial-owned per-segment
    // spatial index).

    /// Returns the current universe tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Returns the monotonic segment-id allocation cursor.
    ///
    /// `pub` read-only accessor: the `pub(super)` field itself is not
    /// reachable from outside the crate, and the driver crate's
    /// `universe_context` integration test asserts the round-trip on
    /// it cross-crate.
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
    /// **Wake decoupling**: this method does not
    /// wake research-producing factories when a drain unblocks
    /// previously-capped types. Callers that need a wake (direct test
    /// invocations, upper-layer game rules with no server pipeline)
    /// must call [`Self::wake_research_factories`] explicitly. The
    /// server-driven flow handles the wake via the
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
    /// **Wake decoupling**: this method does not
    /// wake factories when the cap transitions from blocked to
    /// unblocked. Callers that need a wake (direct test invocations,
    /// upper-layer game rules with no server pipeline) must call
    /// [`Self::wake_research_factories`] explicitly. The server-driven
    /// flow handles the wake via the
    /// `UniverseOp::UpdateResearchBlocked`
    /// apply path on the tick after the cap change, after the pure-
    /// function `proposed_research_blocked_bitmap` detection picks up
    /// the cap-driven bitmap flip.
    pub fn set_research_cap(&mut self, rt: ResearchTypeId, cap: u64) {
        self.research_caps.insert(rt, cap);
    }

    /// Removes a cap for a research type.
    ///
    /// **Wake decoupling**: this method does not
    /// wake factories when the cap removal unblocks a previously-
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

    /// Returns the authoritative research-blocked bitmap. This field
    /// is mutated *only* through
    /// [`Self::replace_research_blocked_bitmap`] (driven by the
    /// `UniverseOp::UpdateResearchBlocked` apply path); the tick loop
    /// never recomputes it.
    pub fn research_blocked_bitmap(&self) -> &PackedBitmap {
        &self.research_blocked_bitmap
    }

    /// Standalone convenience: replaces the authoritative
    /// research-blocked bitmap with the freshly-computed
    /// [`Self::proposed_research_blocked_bitmap`] value. The tick loop
    /// never recomputes the bitmap, so
    /// standalone callers (test fixtures, single-player embedders
    /// running the sim without a server pipeline) must drive
    /// the bitmap update themselves after mutating
    /// caps / accumulator.
    ///
    /// # Contract
    ///
    /// Server-side / single-player callers only. Networked
    /// client-mirror embedders must **not** call this — they receive
    /// bitmap updates from the server via
    /// `UniverseOp::UpdateResearchBlocked`; computing the bitmap
    /// locally would diverge from server-side state. (There is no
    /// `Universe`-level client-mirror flag or runtime assert — the
    /// client-mirror mode lives on
    /// `SpatialSim`, and clients structurally never reach this method
    /// — there is no client call path.)
    pub fn sync_research_blocked_bitmap(&mut self) {
        let proposed = self.proposed_research_blocked_bitmap();
        let _ = self.replace_research_blocked_bitmap(proposed);
    }

    /// Swaps in a freshly-computed research-blocked bitmap
    /// and returns the previous value. Called from
    /// `factory_protocol::mutation::apply_universe_op` on the
    /// `UpdateResearchBlocked` arm; callers iterate the old vs new
    /// pair to drive wake-on-unblock transitions.
    ///
    /// Universe-tier mutation only — direct callers should not exist
    /// outside the apply path.
    pub fn replace_research_blocked_bitmap(&mut self, bitmap: PackedBitmap) -> PackedBitmap {
        std::mem::replace(&mut self.research_blocked_bitmap, bitmap)
    }

    /// Pure-function reader: returns the
    /// research-blocked bitmap *that would be set* if the bitmap were
    /// recomputed right now from the current caps + accumulator. Used
    /// by the server-side detection to decide whether to
    /// schedule a `UniverseOp::UpdateResearchBlocked` op (lives in
    /// `factory-protocol`, named here without a link because
    /// factory-core can't depend on factory-protocol), and by the
    /// apply-time revalidation to check whether the bundled
    /// bitmap still matches the current proposed value (stale ops are
    /// dropped).
    ///
    /// Does not mutate the universe and does not touch the
    /// authoritative private `research_blocked_bitmap` field — that
    /// field is only mutated via the `UpdateResearchBlocked` apply
    /// path.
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
    /// **Wake decoupling**: the cap setters and
    /// [`Self::drain_research`] do not call this internally. Callers
    /// invoke it explicitly when they need to bring previously-blocked
    /// factories back into the active queue (e.g. after a cap raise on
    /// a standalone universe with no server pipeline; or, on the
    /// server, from the `UpdateResearchBlocked` apply path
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

    /// Wakes every factory and belt in each segment that references the
    /// slot-limit config `id` (via a live storage, a live factory output
    /// buffer, or a live slot bank citing it). The single side effect of a
    /// `UniverseOp::SetSlotLimitConfig` apply.
    ///
    /// A raise that would unblock a **sleeping** producer — a factory
    /// stalled on a full output slot, a belt stalled feeding a
    /// slot-limit-full storage or slot-bank port buffer — otherwise leaves
    /// it asleep until an unrelated material event: a silent stall, the
    /// exact class the wake-correctness discipline exists for. The config
    /// mutators are wake-free and no wake path keys off a config change, so
    /// the wake rides the apply arm directly (unlike research, which derives
    /// its wake from the `UpdateResearchBlocked` bitmap diff).
    ///
    /// **All three citers are scanned.** A `SlotLimitConfigId` is cited by
    /// storages (`Storage::slot_limit_config_id`), factory output buffers
    /// (the factory-level id), and slot-bank / drone-station ports
    /// (`SlotBankConfig::slot_limit_config_id`, which gates the port's
    /// connection-buffer item limits and propagates bank→buffer at
    /// `SetSlotLimitConfigId`, so the bank config is the citer of record).
    /// Omitting the slot-bank citer would leave a belt feeding a
    /// slot-limit-full port buffer silently stalled after a raise — the
    /// blanket belt wake below re-engages it once the segment is detected.
    /// The drone-facing side has its own drone-drain wake backstop.
    ///
    /// **Blanket per-affected-segment wake**: computing the exact
    /// blocked-pusher set (the factory → belt → storage/port targeting
    /// graph) buys nothing for a rare one-shot op; a spuriously-woken entity
    /// re-evaluates once and re-sleeps. Storages carry no wake schedule and
    /// need no wake; routers are relays that re-engage when their belts wake.
    ///
    /// **Determinism**: segments iterate in `all_segment_arcs` order (world
    /// then segment id — world is a `DenseMap` walked in index order, segment
    /// is a `BTreeMap` walked in key order, never a `HashMap`) and entities
    /// in SoA index order, so server and every client wake the identical set
    /// at the same tick. `wake` is min-wins per entity, so wake order within
    /// the sweep does not affect the resulting schedule either way.
    pub fn wake_slot_limit_config_consumers(&mut self, id: SlotLimitConfigId) {
        let _span = info_span!("wake_slot_limit_config_consumers").entered();
        let next_tick = self.current_tick + 1;
        for segment_arc in self.all_segment_arcs() {
            let mut segment_guard = segment_arc.lock().expect("segment lock poisoned");
            // Explicit reborrow off the MutexGuard so the disjoint field
            // borrows below see a &mut Segment, not a &mut MutexGuard.
            let segment: &mut Segment = &mut segment_guard;

            // Affected iff a live storage, a live factory output buffer, or a
            // live slot bank cites `id`. `get(sid)` / `alive_factories` /
            // the is-alive bitmap skip tombstones (a tombstoned bank's config
            // is `default()`, which must not spuriously match).
            let storage_cites = (0..segment.storages.len()).any(|idx| {
                segment
                    .storages
                    .get(StorageId::new(idx as u16))
                    .is_some_and(|s| s.slot_limit_config_id() == id)
            });
            let factory_cites = segment
                .factory_arrays
                .alive_factories()
                .any(|fid| segment.factory_arrays.slot_limit_config_id(fid) == id);
            let slot_bank_cites = {
                let banks = segment.port_state.slot_banks();
                banks.is_alive_bitmap().iter_set_bits().any(|idx| {
                    banks
                        .config(SlotBankId::new(idx as u16))
                        .is_some_and(|c| c.slot_limit_config_id == id)
                })
            };
            if !(storage_cites || factory_cites || slot_bank_cites) {
                continue;
            }

            // Config-raise decompile hook: slot limits are an anti-monotone
            // eligibility input for a priority-bearing compiled segment — a
            // raise toward unlimited re-enters the starvation regime the
            // priority-router eligibility rules reject
            // (`PriorityOutputUnbackpressured`), yet the raise applies at the
            // universe tier and never touches `commit_inner`'s coarse hook. So
            // decompile any compiled segment with a priority output whose target
            // factory cites the raised config. Coarse is sound: raises are rare
            // one-shot ops and a spurious decompile errs safe — the segment
            // stays interpreted (legible via `SegmentDecompiled`) until the user
            // re-compiles. The event drains through `compiled_segments`, which
            // this decompile leaves populated for the next drain. This
            // whole-segment borrow precedes the field-split blanket wake below.
            if segment.is_compiled()
                && segment.graph_edges().iter().any(|edge| {
                    let (Some(from), Some(to)) = (edge.from.as_ref(), edge.to.as_ref()) else {
                        return false;
                    };
                    from.kind() == super::graph::GraphConnectionKind::RouterPriorityOutput
                        && matches!(
                            to.node(),
                            super::graph::GraphNode::Factory(fid)
                                if segment.factory_arrays.slot_limit_config_id(fid) == id
                        )
                })
            {
                segment.decompile(super::compiled_state::DecompileReason::SlotLimitConfigRaised);
            }

            // Blanket wake: every live factory and every live belt in the
            // affected segment. Disjoint field borrows (factories /
            // belt-sleep / cache are distinct fields) share the cache_tracking
            // borrow across both loops.
            let belt_count = segment.belts.len();
            let fids: Vec<FactoryId> = segment.factory_arrays.alive_factories().collect();
            let factory_arrays = &mut segment.factory_arrays;
            let belt_sleep_arrays = &mut segment.belt_sleep_arrays;
            let cache_tracking = &mut segment.cache_tracking;
            for fid in fids {
                factory_arrays.wake(fid, next_tick, Some(cache_tracking));
            }
            for belt_idx in 0..belt_count {
                let belt_id = BeltId::new(belt_idx as u16);
                if belt_sleep_arrays.is_valid(belt_id) {
                    belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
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
    ///
    /// **Boot-fixture API.** Safe before any client connects (the value
    /// rides `UniverseContext` at welcome). A **mid-session** change in
    /// networked mode silently desyncs every connected client — their copy
    /// never changes and per-world `state_hash` diverges on the next
    /// evaluation that reads the config. Mid-session config changes MUST ride
    /// `UniverseOp::SetStackSizeConfig` (defined in `factory-protocol`) or
    /// clients silently desync.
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
    ///
    /// **Boot-fixture API.** Safe before any client connects (the registry
    /// rides `UniverseContext` at welcome). A **mid-session** add in
    /// networked mode silently desyncs every connected client — their
    /// registry never grows the new id. Mid-session registry growth MUST
    /// ride `UniverseOp::AddSlotLimitConfig` (defined in `factory-protocol`)
    /// or clients silently desync.
    pub fn add_slot_limit_config(&mut self, config: SlotLimitConfig) -> SlotLimitConfigId {
        self.slot_limit_registry.add(config)
    }

    /// Returns a reference to a slot limit config by ID.
    pub fn slot_limit_config(&self, id: SlotLimitConfigId) -> Option<&SlotLimitConfig> {
        self.slot_limit_registry.try_get(id)
    }

    /// Replaces the slot limit config at `id`. Returns `true` if the ID was valid.
    ///
    /// **Boot-fixture API.** Safe before any client connects (the registry
    /// rides `UniverseContext` at welcome). A **mid-session** replace in
    /// networked mode silently desyncs every connected client — their copy
    /// of the config never changes and per-world `state_hash` diverges on
    /// the next evaluation that reads it. Mid-session config changes MUST
    /// ride `UniverseOp::SetSlotLimitConfig` (defined in `factory-protocol`;
    /// raise-only in v1) or clients silently desync.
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
    /// This bare entry is for
    /// spatial-less callers and `debug_assert`s (under `sanity-check`)
    /// that the batch carries no slot-bank adds or removals — slot-bank
    /// lifecycle must mirror into the spatial-owned per-segment spatial
    /// index via
    /// `factory_drone::SpatialSim::commit_segment_batch_paired` (the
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
    /// that **bypasses the bare-commit slot-bank-op assertion**. Used by
    /// `factory_drone::SpatialSim::commit_segment_batch_paired` (the
    /// canonical caller); production embedders MUST route there so the
    /// spatial-side per-segment spatial index mirrors slot-bank
    /// lifecycle.
    ///
    /// The `structural_log` this fills is carrier-clean
    /// (`Vec<StructuralEvent>`) — the spatial-side join happens at
    /// consume time, drained per-commit at the tail of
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

    /// Scheduled-apply counterpart of
    /// [`Self::commit_segment_batch_paired_internal`] — applies under
    /// [`super::mutation::ApplyContext::Scheduled`] so slot retypes
    /// (item-type / mode) are accepted by the op-gate. Driven by
    /// `factory_drone::SpatialSim::commit_segment_batch_paired_scheduled`,
    /// which is the sole production caller (the shared wire executor
    /// `factory_protocol::apply_wire_segment_batch` routes through it).
    ///
    /// Internal: the scheduled-mutation seam, not a casually selectable flag.
    #[doc(hidden)]
    #[allow(clippy::result_large_err)]
    pub fn commit_segment_batch_paired_internal_scheduled(
        &mut self,
        segment: SegmentId,
        batch: super::mutation::SegmentMutationBatch,
    ) -> Option<Result<super::mutation::CommitResult, super::mutation::CommitFailures>> {
        self.commit_segment_locked(segment, |seg, registry| {
            super::mutation::SegmentMutation::from_batch(seg, batch)
                .commit_no_assert_with_context(registry, super::mutation::ApplyContext::Scheduled)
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
        let (result, is_compiled, is_sticky) = {
            let mut seg = segment_arc.lock().expect("segment lock poisoned");
            let result = f(&mut seg, &self.slot_limit_registry);
            (
                result,
                seg.is_compiled(),
                seg.compile_intent() == super::compiled_state::CompileIntent::Sticky,
            )
        };

        // Compiled-segment index maintenance: a `UserRequested` compile
        // applies inside a commit, so this choke point inserts (the sticky
        // attempt pass is the other sanctioned compile site — it inserts
        // itself). Deliberately NO
        // remove on the decompile direction (user op / coarse hook): the
        // decompile event is still sitting in the segment's log, and the
        // drain must visit the segment once more to surface it — the drain's
        // self-clean drops the entry after taking the events.
        if is_compiled {
            self.compiled_segments.insert(segment);
        }

        // Sticky-candidate index maintenance: reconcile-from-state off the
        // just-committed `compile_intent` (the op arms set it: arm on a sticky
        // compile / already-compiled no-op, clear on a user decompile). Uniform
        // across arm, disarm, partial-failure (a rejected sticky compile never
        // armed), and the no-op path — no delta plumbing, and no `&mut Universe`
        // reaches the segment-locked op arms.
        if is_sticky {
            self.sticky_segments.insert(segment);
        } else {
            self.sticky_segments.remove(&segment);
        }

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
        // Drop the world-side node-index entries for removed
        // consumer-agnostic power buffers. The displaced charging
        // demand already rode `power_consumers_offline` above.
        for &(buffer_id, node_id) in &commit_result.removed_power_buffers {
            if node_id.is_none() {
                continue;
            }
            if let Some(refs) = world.node_segment_power_buffers.get_mut(&node_id) {
                refs.retain(|r| !(r.segment == segment && r.local == buffer_id));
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

        // Consumer-network cleanup for slot banks the segment-mutation
        // tombstoned, driven by the generic `StructuralEvent` seam.
        // The carrier-clean `structural_log` is
        // appended here and drained per-commit by
        // `factory_drone::SpatialSim::commit_segment_batch_paired`
        // at its tail (after the add-mirror loop), where the
        // spatial-side slot-bank index is freshly mirrored so the
        // `port → network_id` join hits the just-added value. The
        // per-commit drain happens before any subsequent commit can
        // reuse the slot, so the consumer-side join can't land on a
        // reused slot's new occupant. See
        // `factory_drone::SpatialSim::consume_structural` and the
        // driver's removed-slot-bank network cleanup for the contract.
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
    /// core state; the closed core knows nothing about the driver's
    /// transport subsystem. On a sim paired with an authoritative `SpatialSim`
    /// (dedicated server, listen-host, or standalone authoritative client),
    /// remove segments through the paired API instead —
    /// `SpatialSim::remove_segment` or `factory-client`'s
    /// `ClientWorldMut::remove_segment` — which clean the consumer network for the
    /// segment's slot banks (supplier cache + pending demands + in-flight trips)
    /// *before* this core removal. Removing a consumer-participating segment
    /// through this bare core path leaks that state and lets the scheduler
    /// match the now-absent supplier (a `Deposit` with no matching `Withdraw`
    /// = item creation): the slot-bank list is gone by the time
    /// `SpatialSim`'s tick-start `reconcile_segment_spatial` runs, so the
    /// cleanup can no longer collect it (the bare path is only entry-reconciled,
    /// never consumer-cleaned).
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

            for (network_id, charge_rate) in seg.power_buffer_arrays().online_charging_demand() {
                if let Some(net) = world.power_networks.get(network_id) {
                    net.report_consumer_offline(charge_rate);
                }
            }
        }

        // Remove from the owning world + reverse index (+ the compiled +
        // sticky indices — a dead id must not linger in the drain's visit set
        // or the attempt pass's candidate set).
        self.compiled_segments.remove(&segment);
        self.sticky_segments.remove(&segment);
        if let Some(w) = self.worlds.get_mut(world_id) {
            w.segments.remove(&segment);
            w.segment_ids_cache.remove(&segment);
            // Sweep the world-side power-buffer node index of refs
            // into the removed segment. The buffers die with their segment,
            // but `node_segment_power_buffers` is world-level and serialized
            // in `WorldSnapshot`, so whole-segment teardown must prune it the
            // way single-buffer removal does (the `removed_power_buffers`
            // retain in the commit wrapper). Left unpruned, stale refs
            // accumulate across segment churn and — if the `SegmentId` is
            // later reused via `insert_segment` — could alias a live buffer
            // at a topology rewrite. The displaced charging demand was already
            // reported offline via `online_charging_demand()` above.
            w.node_segment_power_buffers.retain(|_node, refs| {
                refs.retain(|r| r.segment != segment);
                !refs.is_empty()
            });
        }
        self.segment_to_world.remove(&segment);
        // The scheduler-facing `segment_spatial` entry is not dropped
        // here — the paired `factory_drone::SpatialSim::remove_segment`
        // drops it from
        // `SpatialSim.segment_spatial` then delegates here, preserving
        // this method's `bool` return.

        true
    }

    // -------------------------------------------------------------------------
    // Execution
    // -------------------------------------------------------------------------

    /// Prepares per-tick sync bitmaps on all segments (clear + resize).
    ///
    /// `pub` cross-crate phase seam: the external
    /// `factory_drone::SpatialSim::tick` driver calls this before
    /// `SpatialSim::collect_pending_from_segments` / the power phase,
    /// which sets `satisfaction_changed` bits. `all_segment_arcs`
    /// stays `pub(super)` (only this seam uses it).
    pub fn prepare_sync_bitmaps_all(&mut self) {
        // Prepare per-tick sync bitmaps on all segments (clear + resize).
        // Must happen before the power phase, which sets satisfaction_changed bits.
        for arc in self.all_segment_arcs() {
            arc.lock()
                .expect("segment lock poisoned")
                .prepare_sync_bitmaps();
        }
    }

    // collect_pending_from_segments / the consumer-network run pass
    // are scheduler-side (`factory_drone::SpatialSim`).

    /// Runs the **consumer-free, `NetworkOutputs`-free** front half of the
    /// closed deterministic core tick:
    /// PHASE 1 power generation/satisfaction, per world. (Power-buffer
    /// charging is no longer a `core_pre` phase — since it runs at the
    /// per-segment wave head in `prepare_and_run_segment`.) `pub`
    /// cross-crate phase seam — the
    /// external `SpatialSim` driver calls this; core cannot name
    /// `SegmentSpatialState` / `NetworkOutputs` / the cancel-lane,
    /// so the consumer phases are driver-orchestrated around the core
    /// seams (`SpatialSim::tick`). `current_tick` is bound from
    /// `self.current_tick`
    /// (constant until tick-end [`Self::advance_tick`]).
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

                dw.sanity_check_power();
            }
        }
    }

    /// Runs the **consumer-free, `NetworkOutputs`-free** back half of the
    /// closed deterministic core tick:
    /// the `&self` parallel segment wave + research-counter merge. `pub`
    /// cross-crate phase seam (see [`Self::run_closed_tick_core_pre`]).
    /// `current_tick` / `world_count` are
    /// bound from `self` (constant during the tick). The driver runs
    /// the consumer pre-drain
    /// strictly before this; the consumer post-gen and cleanup-merge
    /// strictly after.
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

        // Consumer scheduling is not interleaved here — it is
        // driver-orchestrated outside this closed wave. Every worker
        // runs only its own segment bin (the segment pass is the
        // sole parallelism in this method).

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
    /// `factory_drone::composition::CompositionDriver::run`,
    /// which runs this as the **single trailing seam** after every
    /// addon's `post_core` hook. `factory_drone::composition::Addon`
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
    /// Applies this tick's due substrate effects (core owns
    /// the per-segment `effect_apply_queue` drain at the wave head),
    /// caches per-network satisfaction and `power_delivered` from the
    /// shared `&PowerNetwork` refs (no orchestrator-side `Vec<u64>`
    /// scratch), fills the segment power buffers, and runs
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
        // Wave-head apply: drain + apply the substrate effects
        // due this tick (PortWithdraw / PortDeposit / PowerBufferDrain)
        // before any power caching or the run — see
        // `Segment::apply_due_port_effects` for the per-arm contract.
        // Addon `pre_core` enqueues (same-tick included) always precede
        // this; cancel sweeps are addon `pre_core` work and have already
        // run.
        segment.apply_due_port_effects(current_tick);

        // Power setup — populates segment.network_satisfactions and
        // segment.network_power_delivered from `networks`.
        segment.cache_network_state_from_refs(networks, current_tick);

        // Consumer-agnostic power buffers charge at the wave
        // head — after the substrate-effect apply (drains observable to
        // the same-tick fill), before `run()`. No wake arm. Disjoint
        // borrows: the fill reads the freshly cached satisfactions
        // while writing to `power_buffer_arrays`. This is the exact
        // position (and formula) the deleted slot-bank power-buffer fill
        // held, so charge trajectories are tick-identical across the
        // cutover.
        let satisfactions = &segment.network_satisfactions;
        segment
            .power_buffer_arrays
            .fill_power_buffers(satisfactions, networks);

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
             (a \
             bank-removal commit appends to `structural_log` and \
             `SpatialSim::commit_segment_batch_paired` drains it per-commit \
             via `consume_structural`, which populates the spatial-side \
             demand-expiry queue — so a capture mid-commit \
             (after the apply, before that commit-tail drain) would read \
             pre-consume consumer-network / pending-request state, diverging from \
             the post-consume state HEAD captured at commit time). This core \
             guard checks the `structural_log` half only — the spatial-side \
             consumer-cleanup buffer half is asserted by the paired \
             `SpatialSim::spatial_snapshot` (it can't see core's private \
             `structural_log`; this can't see the spatial buffer). \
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
    /// non-spatial fields. The consumer/spatial half ships alongside it as
    /// a `SpatialUniverseContext`
    /// via `SpatialSim::spatial_universe_context`.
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
             not yet drained + consumed it \
             (see `Universe::snapshot`'s guard for the full \
             rationale; this core guard checks the `structural_log` half \
             only, the spatial consumer-cleanup buffer half is asserted by the \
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

    /// REPLACE-installs the universe-tier state (cursor, configs,
    /// research, the world *set* + coords) from a resync/welcome context.
    ///
    /// Overwrites every universe-tier field — including the coords of every
    /// world named in `ctx.worlds`, which differs from [`Self::ensure_world`]
    /// (which preserves existing coords). Re-applying the same context is
    /// idempotent: the resulting state matches what was applied,
    /// byte-for-byte. `research_accumulator` is intentionally left untouched
    /// — see the type-level rustdoc on [`UniverseContext`]. Per-world
    /// simulation state (segments, power networks) is *not* here; apply it
    /// via the per-world bundle path ([`Self::apply_world_snapshot`]).
    ///
    /// The consumer/spatial half (`transport_cost_registry`, the consumer
    /// networks, the pipeline-delay config, `pending_demand_expired_applies`,
    /// `active_flights`) ships alongside this context as a
    /// `SpatialUniverseContext` and is applied via
    /// `SpatialSim::apply_spatial_universe_context`. The two appliers touch
    /// disjoint state, so apply order between them is immaterial.
    ///
    /// **— authoritative world set**: the context's world list is
    /// the authoritative membership, not merely a per-world coords update.
    /// Any locally-present world the context omits is **removed** (via the
    /// pure [`Self::remove_world_cache`] primitive — no station cascade;
    /// that rode the server's `UniverseOp::RemoveWorld` apply, and a client
    /// converges flight state through the per-flight cancel wire), and the
    /// removed caches are returned so the client caller can pair the
    /// addon-side spatial scrub + per-world bookkeeping cleanup. This closes
    /// the full-resync straddle race: a client whose resync spans a
    /// `RemoveWorld` apply would otherwise keep a ghost world (the applier
    /// never used to drop worlds), which — once `AddWorld` lands — silently
    /// diverges the deterministic mint (`DenseMap`'s lowest-free / mex index)
    /// from the server. Welcome-time apply returns an empty vec (the universe
    /// is fresh — nothing local to remove).
    ///
    /// [`UniverseContext`]: super::snapshot::UniverseContext
    #[must_use = "the returned worlds were dropped from the core; a client caller \
                  must pair each with the addon-side scrub \
                  (SpatialSim::scrub_removed_world_addon_state) + per-world bookkeeping \
                  cleanup or leak that state"]
    pub fn apply_universe_context(
        &mut self,
        ctx: super::snapshot::UniverseContext,
    ) -> Vec<RemovedWorldCache> {
        self.current_tick = ctx.current_tick;
        self.stack_size_config = ctx.stack_size_config;
        self.slot_limit_registry = ctx.slot_limit_registry;
        self.research_caps = ctx.research_caps;
        self.research_blocked_bitmap = ctx.research_blocked_bitmap;
        self.next_segment = ctx.next_segment;

        // Capture the authoritative world-id set before consuming
        // `ctx.worlds`, so the removal pass below can drop every
        // locally-present world the context omits.
        let ctx_world_ids: std::collections::BTreeSet<WorldId> =
            ctx.worlds.iter().map(|(id, _)| *id).collect();

        // Worlds: REPLACE coords for each world in ctx; create a new
        // World with empty per-world state if it's missing locally. The
        // segments + power-tier state arrive separately via
        // `WorldSnapshotBundle`; leaving them empty here is
        // intentional.
        for (world_id, coords) in ctx.worlds {
            if let Some(world) = self.worlds.get_mut(world_id) {
                world.geometry = WorldGeometry::new(coords);
            } else {
                self.worlds
                    .insert(world_id, World::new_with_coords(world_id, coords));
            }
        }

        // remove every locally-present world absent from the
        // context. `remove_world_cache` is the cache-drop primitive (no
        // station cascade — the server already ran it; a client converges
        // flight state through the per-flight cancel wire) and scrubs the
        // removed world's `segment_to_world` entries. Snapshot the local
        // ids first to avoid aliasing the `&mut self` remove call.
        let mut removed = Vec::new();
        let local_world_ids: Vec<WorldId> = self.worlds.iter().map(|(id, _)| id).collect();
        for world_id in local_world_ids {
            if !ctx_world_ids.contains(&world_id)
                && let Some(cache) = self.remove_world_cache(world_id)
            {
                removed.push(cache);
            }
        }

        // Belt-and-suspenders: `remove_world_cache` already scrubbed the
        // removed worlds' `segment_to_world` entries, so this retain now
        // only catches a segment whose owning world vanished by some other
        // route. Kept for defense-in-depth.
        self.segment_to_world
            .retain(|_, world_id| self.worlds.contains_key(*world_id));

        removed
    }

    /// Public setter for [`Self::current_tick`]. Used by the client
    /// `ResyncComplete` apply path to
    /// unconditionally advance the universe cursor to `T_snap` once
    /// the per-world bundles have landed; before then, the wire path
    /// goes through [`Self::apply_universe_context`] (which sets
    /// `current_tick` to `ctx.current_tick`) and per-tick
    /// advances. Server-side simulation **must not** use
    /// this — [`Self::advance_tick`] (driven by
    /// `CompositionDriver::run`) is the only legitimate advancer of
    /// the tick cursor.
    pub fn set_current_tick(&mut self, tick: Ticks) {
        self.current_tick = tick;
    }

    /// Returns the reverse-index map `SegmentId → owning WorldId`.
    /// Used by the per-world bundle builder to find every
    /// segment routed to a given world.
    pub fn segment_to_world(&self) -> &BTreeMap<SegmentId, WorldId> {
        &self.segment_to_world
    }

    /// Extracts the per-world snapshot slice for
    /// `world_id`. Returns `None` if the world doesn't exist.
    /// Mirrors [`Self::universe_context_snapshot`] for the per-world
    /// payload — the segments and `active_flights` filter are the
    /// caller's job (`build_world_snapshot_bundle` in
    /// `factory-server`).
    pub fn world_snapshot(&self, world_id: WorldId) -> Option<super::snapshot::WorldSnapshot> {
        Some(self.worlds.get(world_id)?.snapshot())
    }

    /// REPLACE-style applier for one world's per-world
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
    /// fills it). Returns `ApplyWorldSnapshotError::WorldNotFound` if
    /// the world is absent: a resync
    /// stream is expected to deliver the universe-context payload
    /// *before* any per-world bundle.
    ///
    /// **Spatial half**: the per-world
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
    /// slice.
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
        // (The scheduler-facing `segment_spatial` drop happens in
        // `SpatialSim::apply_spatial_world_bundle` — a disjoint
        // spatial-owned map, so final state is order-independent.)
        let existing_segments: Vec<SegmentId> = self
            .worlds
            .get(world_id)
            .map(|w| w.segment_ids_cache.iter().copied().collect())
            .unwrap_or_default();
        for seg_id in &existing_segments {
            self.segment_to_world.remove(seg_id);
            // the replaced segments leave the compiled + sticky indices; the
            // bundle's segments re-enter below from their own
            // compiled_state / compile_intent.
            self.compiled_segments.remove(seg_id);
            self.sticky_segments.remove(seg_id);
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
        world.node_segment_power_buffers = world_snapshot.node_segment_power_buffers;
        world.passive_generator_arrays = world_snapshot.passive_generator_arrays;
        world.node_passive_generators = world_snapshot.node_passive_generators;
        world.cyclic_generator_arrays = world_snapshot.cyclic_generator_arrays;
        world.node_cyclic_generators = world_snapshot.node_cyclic_generators;
        world.power_cycles = world_snapshot.power_cycles;
        world.geometry = WorldGeometry::new(world_snapshot.coords);

        // Install bundle segments fresh. World borrow stays alive
        // for the whole loop — no inner re-fetch / unwrap needed.
        // (`self.slot_limit_registry` is a disjoint field from
        // `self.worlds`, so the restore-eligibility check reads it while the
        // `world` borrow is live.)
        let slot_limit_registry = &self.slot_limit_registry;
        let mut restored_compiled: Vec<SegmentId> = Vec::new();
        let mut restored_sticky: Vec<SegmentId> = Vec::new();
        for (id, mut segment) in segments {
            segment.rebuild_derived_state();
            // Late-join resync trusts the serialized `compiled_state`; under
            // `sanity-check` this hard-fails corrupt bytes rather than silently
            // decompiling one peer. No-op in release.
            segment.debug_assert_restored_compiled_eligibility(slot_limit_registry);
            if segment.is_compiled() {
                restored_compiled.push(id);
            }
            if segment.compile_intent() == super::compiled_state::CompileIntent::Sticky {
                restored_sticky.push(id);
            }
            world.segments.insert(id, Arc::new(Mutex::new(segment)));
            world.segment_ids_cache.insert(id);
        }
        // index the bundle's compiled + sticky segments (world borrow ends
        // above; both indices are disjoint Universe fields anyway).
        self.compiled_segments.extend(restored_compiled);
        self.sticky_segments.extend(restored_sticky);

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
    /// boot; there is no client-side full-universe rehydrate
    /// (resync ships `UniverseContext` + per-world
    /// `WorldSnapshotBundle`s).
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
            world.node_segment_power_buffers = world_snapshot.node_segment_power_buffers;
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
        // rebuild the compiled-segment + sticky-candidate indices from each
        // segment's restored `compiled_state` / `compile_intent` (neither index
        // is itself serialized).
        let mut compiled_segments: BTreeSet<SegmentId> = BTreeSet::new();
        let mut sticky_segments: BTreeSet<SegmentId> = BTreeSet::new();
        for (id, mut segment) in snapshot.segments {
            segment.rebuild_derived_state();
            // Restore trusts the serialized `compiled_state`; under
            // `sanity-check` this hard-fails corrupt bytes rather than silently
            // decompiling one peer. No-op in release.
            segment.debug_assert_restored_compiled_eligibility(&snapshot.slot_limit_registry);
            if segment.is_compiled() {
                compiled_segments.insert(id);
            }
            if segment.compile_intent() == super::compiled_state::CompileIntent::Sticky {
                sticky_segments.insert(id);
            }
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

        // The consumer/spatial state lives in the sibling
        // `SpatialSnapshot`,
        // and the runtime fields live on the external
        // `factory_drone::SpatialSim` driver. The paired
        // `SpatialSim::from_save_bytes` reconstructs `(Universe,
        // SpatialSim)` together: it calls this `from_snapshot` then
        // `SpatialSim::apply_spatial_snapshot(blob.spatial)`. A bare
        // `from_snapshot` (no paired driver) yields a well-formed
        // consumer-free universe.
        Self {
            worlds,
            segment_to_world,
            next_segment: snapshot.next_segment,
            compiled_segments,
            sticky_segments,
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
mod compiled_segment_index_tests {
    //! `Universe::compiled_segments` maintenance: population at the
    //! commit choke point + the restore seams, self-clean at the drain
    //! (never at decompile time — the pending decompile event must survive
    //! until the next drain visits), teardown scrub.

    use super::*;
    use crate::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
    use crate::utils::builders::{FactoryBuilder, SegmentBuilder};
    use crate::world::compiled_state::DecompileReason;
    use crate::world::mutation::SegmentMutationBatch;
    use factory_types::ItemType;

    const PRODUCT: ItemType = 3;
    const CYCLE: u16 = 5;

    /// A universe holding one compile-eligible segment (primed to mid-cycle
    /// standalone, then installed — mirrors `restore_tests`' fixture).
    fn universe_with_eligible_segment() -> (Universe, SegmentId) {
        let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = SegmentBuilder::new()
            .with_id(SegmentId::new(0, 0))
            .factory(FactoryBuilder::source(PRODUCT, 1, CYCLE))
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build();
        let config = StackSizeConfig::default();
        for _ in 0..8 {
            segment.prepare_sync_bitmaps();
            segment.run(&[], &config, &registry);
        }
        let mut universe = Universe::new_sequential();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let seg_id = universe.add_segment(world, segment).unwrap();
        (universe, seg_id)
    }

    #[test]
    fn index_population_and_drain_self_clean() {
        let (mut universe, seg_id) = universe_with_eligible_segment();
        assert!(!universe.compiled_segments.contains(&seg_id));

        // Compile via the commit choke point → indexed.
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(false);
        universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists")
            .expect("compile commits");
        assert!(
            universe.compiled_segments.contains(&seg_id),
            "compile-at-commit must index the segment"
        );

        // Compiling produces no decompile events; the entry stays.
        assert!(universe.drain_segment_decompile_events().is_empty());
        assert!(universe.compiled_segments.contains(&seg_id));

        // Decompile via commit: the entry MUST survive until the drain —
        // removing it at decompile time would orphan the pending
        // UserRequested event still sitting in the segment's log.
        let mut batch = SegmentMutationBatch::new();
        batch.decompile_segment();
        universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists")
            .expect("decompile commits");
        assert!(
            universe.compiled_segments.contains(&seg_id),
            "a decompiled entry must survive until its events are drained"
        );

        // The narrowed drain surfaces the event, then self-cleans the entry.
        let events = universe.drain_segment_decompile_events();
        assert_eq!(events, vec![(seg_id, DecompileReason::UserRequested)]);
        assert!(
            !universe.compiled_segments.contains(&seg_id),
            "the drain must self-clean a no-longer-compiled entry"
        );
        assert!(universe.drain_segment_decompile_events().is_empty());
    }

    #[test]
    fn index_rebuilt_from_snapshot_and_scrubbed_on_removal() {
        let (mut universe, seg_id) = universe_with_eligible_segment();
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(false);
        universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists")
            .expect("compile commits");

        // Restore rebuilds the index from each segment's compiled_state (the
        // index itself is never serialized).
        let mut restored = Universe::from_snapshot(universe.snapshot());
        assert!(
            restored.compiled_segments.contains(&seg_id),
            "from_snapshot must rebuild the compiled-segment index"
        );

        // Teardown scrubs: a removed segment leaves the drain's visit set.
        assert!(restored.remove_segment(seg_id));
        assert!(!restored.compiled_segments.contains(&seg_id));
    }

    // -------------------------------------------------------------------------
    // Sticky-candidate index (`Universe::sticky_segments`): reconcile-from-
    // state at the commit choke point, restore rebuild, teardown scrub.
    // -------------------------------------------------------------------------

    use crate::world::compiled_state::CompileIntent;

    /// The post-commit reconcile tracks BOTH transitions off `compile_intent`:
    /// a `CompileSegment { sticky: true }` arms the index; a later
    /// `DecompileSegment` clears it (pins the reconcile — dropping it strands
    /// the intent out of the candidate set).
    #[test]
    fn sticky_index_reconcile_tracks_arm_and_disarm() {
        let (mut universe, seg_id) = universe_with_eligible_segment();
        assert!(!universe.sticky_segments.contains(&seg_id));

        // Arm.
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(true);
        universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists")
            .expect("sticky compile commits");
        assert!(
            universe.sticky_segments.contains(&seg_id),
            "a sticky compile must arm the candidate index"
        );
        assert_eq!(
            universe.segment_compile_intent(seg_id),
            Some(CompileIntent::Sticky)
        );

        // Disarm via user decompile.
        let mut batch = SegmentMutationBatch::new();
        batch.decompile_segment();
        universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists")
            .expect("decompile commits");
        assert!(
            !universe.sticky_segments.contains(&seg_id),
            "a user decompile must clear the candidate index"
        );
        assert_eq!(
            universe.segment_compile_intent(seg_id),
            Some(CompileIntent::OneShot)
        );
    }

    /// The no-op upgrade path: `sticky: true` on an ALREADY-compiled segment is
    /// a success (`Ok`), so it still arms; a later `sticky: false` re-compile
    /// does NOT disarm (asymmetric on purpose).
    #[test]
    fn sticky_index_arms_on_noop_and_never_disarms_on_oneshot_recompile() {
        let (mut universe, seg_id) = universe_with_eligible_segment();

        // One-shot compile first — compiled, but not sticky.
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(false);
        universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists")
            .expect("compile commits");
        assert!(!universe.sticky_segments.contains(&seg_id));

        // `sticky: true` on the already-compiled segment (a no-op `Ok`) arms.
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(true);
        universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists")
            .expect("no-op sticky compile commits");
        assert!(
            universe.sticky_segments.contains(&seg_id),
            "sticky: true on an already-compiled segment must upgrade-in-place"
        );

        // A plain `sticky: false` re-compile must NOT strip the standing intent.
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(false);
        universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists")
            .expect("one-shot re-compile commits");
        assert!(
            universe.sticky_segments.contains(&seg_id),
            "a sticky: false re-compile must never disarm a standing intent"
        );
    }

    /// A partial-failure batch (a sticky compile REJECTED mid-batch) leaves the
    /// index unchanged — the op arm arms only on a compile that returned `Ok`.
    #[test]
    fn sticky_index_unchanged_on_rejected_compile() {
        // A freshly built, un-primed source sits at `remaining == 0` — the
        // readiness rule rejects compiling it (`FactoryNotReady`).
        let (_registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let segment = SegmentBuilder::new()
            .with_id(SegmentId::new(0, 0))
            .factory(FactoryBuilder::source(PRODUCT, 1, CYCLE))
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build();
        let mut universe = Universe::new_sequential();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let seg_id = universe.add_segment(world, segment).unwrap();

        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(true);
        let result = universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists");
        assert!(
            result.is_err(),
            "an un-primed sticky compile must be rejected per-op"
        );
        assert!(
            !universe.sticky_segments.contains(&seg_id),
            "a rejected sticky compile must not arm the index"
        );
        assert_eq!(
            universe.segment_compile_intent(seg_id),
            Some(CompileIntent::OneShot)
        );
    }

    /// `from_snapshot` rebuilds the sticky index from each segment's
    /// `compile_intent` (never serialized as an index), and teardown scrubs it.
    #[test]
    fn sticky_index_rebuilt_from_snapshot_and_scrubbed_on_removal() {
        let (mut universe, seg_id) = universe_with_eligible_segment();
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(true);
        universe
            .commit_segment_batch(seg_id, batch)
            .expect("segment exists")
            .expect("sticky compile commits");

        // The intent rides the serialized `Segment` (it is a hashed field, not
        // inside `compiled_state`), so `from_snapshot` rebuilds the sticky
        // index from `compile_intent` — separately from `compiled_segments`.
        let mut restored = Universe::from_snapshot(universe.snapshot());
        assert!(
            restored.sticky_segments.contains(&seg_id),
            "from_snapshot must rebuild the sticky-candidate index"
        );

        assert!(restored.remove_segment(seg_id));
        assert!(!restored.sticky_segments.contains(&seg_id));
    }
}

#[cfg(test)]
mod storage_sidecar_tests {
    //! Tests for the `StorageArrays` per-slot generation sidecar and
    //! `Universe::validate_storage_ref`. Mirrors the shape of
    //! `fluid_api::sidecar_tests`.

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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
    fn segment_entity_counts_reports_live_counts_and_headroom() {
        use factory_types::{EntityKind, SEGMENT_LOCAL_ID_CAP};
        let (universe, seg_id) = make_world_with_segment();

        // Empty segment: every family at 0, full headroom, shared cap.
        let counts = universe.segment_entity_counts(seg_id).unwrap();
        assert_eq!(counts.storage, 0);
        assert_eq!(counts.cap, SEGMENT_LOCAL_ID_CAP);
        assert_eq!(counts.headroom(EntityKind::Storage), SEGMENT_LOCAL_ID_CAP);

        // Add two storages, remove one → the live count excludes the tombstone
        // (unlike the raw `storage_count`, which reports the high-water length).
        let r0 = add_storage(&universe, seg_id);
        let _r1 = add_storage(&universe, seg_id);
        remove_storage(&universe, r0);
        let counts = universe.segment_entity_counts(seg_id).unwrap();
        assert_eq!(counts.storage, 1, "live count excludes the tombstone");
        assert_eq!(
            universe.storage_count(seg_id),
            Some(2),
            "raw count includes it"
        );
        assert_eq!(
            counts.headroom(EntityKind::Storage),
            SEGMENT_LOCAL_ID_CAP - 1
        );

        // Unknown segment → None.
        assert!(
            universe
                .segment_entity_counts(SegmentId::new(9999, 0))
                .is_none()
        );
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
        // `Segment.storages` is a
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
    //! and `Universe::validate_connection_buffer_ref`. Mirrors the
    //! shape of `storage_sidecar_tests`.

    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{ConnectionBufferId, ConnectionBufferRef, SegmentId};

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        // `ConnectionBufferId` is
        // a narrow `u16` in `BufferRef::Buffer` payloads of the
        // archived segment shape. A slot that has been freed and reused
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
    //! `Universe::validate_router_ref`. Mirrors the shape of
    //! `connection_buffer_sidecar_tests`.

    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{RouterId, RouterRef, SegmentId};

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        // `RouterId` is a narrow
        // `u16` in `GraphNode::Router` / `ConnectionTarget::Router`
        // payloads of the archived segment shape. A slot that has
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
    //! `Universe::validate_belt_ref`. Mirrors the shape of
    //! `router_sidecar_tests`. Additional coverage for the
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        // `BeltId` is a narrow
        // `u16` in `ExecutionStep::Belt`, `GraphEdge.belt`, and other
        // `BeltId`-bearing archived payloads. A slot that has been freed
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
    //! `Universe::validate_factory_ref`. Mirrors the shape of
    //! `belt_sidecar_tests`. Adds the "live mutation does not
    //! bump the sidecar" assertion, plus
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        // Per the sidecar bump policy, the sidecar is a pure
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
        // `FactoryId` is a
        // narrow `u16` in `ExecutionStep::Node(GraphNode::Factory(_))`
        // and every `FactoryId`-bearing archived payload. A slot that has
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
mod slot_bank_sidecar_tests {
    //! Tests for the `SlotBankArrays` per-slot generation sidecar
    //! and `Universe::validate_slot_bank_ref`. `SlotBankId` is a narrow `u16`
    //! segment-local slot index.
    //!
    //! Slot banks use the standard `TombstonedArrays` lifecycle: `add`
    //! consumes freed slots from `free_list` (bumping the per-slot
    //! generation on reuse) and `remove_slot_bank` tombstones in place.
    //! The `NotFound` branch catches stale refs to tombstoned slots and
    //! the `Mismatch` branch catches stale refs to reused slots.
    use super::*;
    use crate::port::config::{SlotBankConfig, SlotConfig};
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{SegmentId, SlotBankId, SlotBankRef, SlotLimitConfigId};

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    fn test_slot_bank_config() -> SlotBankConfig {
        SlotBankConfig::new(
            vec![
                SlotConfig::supply(1, 100, false),
                SlotConfig::demand(2, 100),
            ],
            SlotLimitConfigId(0),
        )
    }

    fn alloc_slot_bank(universe: &Universe, seg_id: SegmentId) -> SlotBankRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.add_slot_bank(test_slot_bank_config())
    }

    fn remove_slot_bank(universe: &Universe, r: SlotBankRef) -> bool {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.port_state_mut()
            .slot_banks_mut()
            .remove_slot_bank(r.local, None)
    }

    fn current_generation(universe: &Universe, r: SlotBankRef) -> Option<u16> {
        let seg_arc = universe.segment(r.segment)?;
        let seg = seg_arc.lock().unwrap();
        seg.port_state()
            .slot_banks()
            .generation(r.local.idx())
            .map(Into::into)
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_slot_bank(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));
    }

    #[test]
    fn remove_tombstones_slot_without_bumping() {
        // `remove_slot_bank` marks the slot dead but does not bump the
        // sidecar — the bump happens on reuse. A tombstoned-but-unreused
        // slot keeps its pre-remove generation.
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_slot_bank(&universe, seg_id);
        assert!(remove_slot_bank(&universe, r));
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
        // `validate_slot_bank_ref`.
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_slot_bank(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));

        assert!(remove_slot_bank(&universe, r));

        let r2 = alloc_slot_bank(&universe, seg_id);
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
        let r = alloc_slot_bank(&universe, seg_id);
        universe.validate_slot_bank_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_slot_bank(&universe, seg_id);
        assert!(remove_slot_bank(&universe, r));
        let err = universe.validate_slot_bank_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _) = make_world_with_segment();
        let bogus = SlotBankRef::new(SegmentId::new(999, 0), SlotBankId::new(0));
        let err = universe.validate_slot_bank_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world_with_segment();
        let bogus = SlotBankRef::new(seg_id, SlotBankId::new(42));
        let err = universe.validate_slot_bank_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_generation_mismatch_on_reused_slot() {
        // Real ABA path: allocate a slot, capture its generation, remove
        // it, allocate a new slot bank (which reuses the slot and bumps
        // the generation), then try to validate the old ref. The slot
        // index still matches but the claimed generation is stale, so
        // validation hits `Mismatch`.
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_slot_bank(&universe, seg_id);
        let stale_generation = current_generation(&universe, r).unwrap();
        assert!(remove_slot_bank(&universe, r));
        let r2 = alloc_slot_bank(&universe, seg_id);
        assert_eq!(
            r2.local, r.local,
            "min-first reuse should hand back the same slot index",
        );

        let err = universe
            .validate_slot_bank_ref(r, stale_generation)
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
        assert!(universe.validate_slot_bank_ref(r2, 1).is_ok());
    }

    #[test]
    fn compact_tail_drops_trailing_tombstones() {
        // `compact_tail` must walk every parallel column of
        // `SlotBankArrays` (including the per-bank
        // `Vec<SlotBank>`) and drop trailing dead slots — a column
        // skipped by the walk would desync the arrays and trip this
        // test.
        let (universe, seg_id) = make_world_with_segment();
        let r0 = alloc_slot_bank(&universe, seg_id);
        let r1 = alloc_slot_bank(&universe, seg_id);
        let r2 = alloc_slot_bank(&universe, seg_id);

        // Tombstone the trailing two.
        assert!(remove_slot_bank(&universe, r1));
        assert!(remove_slot_bank(&universe, r2));

        {
            let seg_arc = universe.segment(seg_id).unwrap();
            let mut seg = seg_arc.lock().unwrap();
            let arrays = seg.port_state_mut().slot_banks_mut();
            arrays.compact_tail();
            assert_eq!(arrays.len(), 1);
            assert_eq!(arrays.alive_count(), 1);
            assert_eq!(arrays.dead_count(), 0);
        }

        // r0 still validates; r1/r2 are now out of range.
        assert!(universe.validate_slot_bank_ref(r0, 0).is_ok());
        let err = universe.validate_slot_bank_ref(r1, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn rkyv_roundtrip_preserves_sidecar() {
        let (universe, seg_id) = make_world_with_segment();
        let r = alloc_slot_bank(&universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));

        let snap = universe.snapshot();
        let restored = Universe::from_snapshot(snap);
        assert_eq!(
            current_generation(&restored, r),
            Some(0),
            "sidecar must survive rkyv round-trip",
        );
        assert!(restored.validate_slot_bank_ref(r, 0).is_ok());
    }

    #[test]
    fn size_of_slot_bank_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<SlotBankId>(), 2);
    }
}

#[cfg(test)]
mod world_network_sidecar_tests {
    //! Tests for the `PowerNetworkId` generation sidecar on the
    //! per-world power-network store (`DenseMap::allocate` + sidecar
    //! bump via `PowerNetAlloc`). The consumer-network-id sibling is
    //! spatial-owned and tested in the driver crate's network-sidecar
    //! tests. The power
    //! network path additionally exercises the
    //! merge-releases-absorbed-slot flow — skipping the release would
    //! leak absorbed networks in `power_networks` as dead memory.
    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{PowerNetworkId, SegmentId};

    // ---------- PowerNetworkId ----------

    fn make_world() -> (Universe, WorldId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
    //! `Universe::validate_*_ref` helpers. These containers live on
    //! `Universe` directly (not on a segment), so validation does not need
    //! a segment lookup. Mirrors the shape of prior sidecar test
    //! modules; the bump-on-reuse + Validated ref flow is covered for
    //! each id in turn.
    use super::*;
    use crate::power::PowerCycle;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{CyclicGeneratorId, EnergyBufferId, PassiveConsumerId, PassiveGeneratorId};

    // -------------------------------------------------------------------
    // EnergyBufferId
    // -------------------------------------------------------------------

    #[test]
    fn energy_buffer_fresh_allocate_starts_at_generation_zero() {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let bogus = CyclicGeneratorId::new(3);
        let err = universe
            .validate_cyclic_generator_ref(world, bogus, 0)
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
        assert_eq!(core::mem::size_of::<PassiveGeneratorId>(), 4);
        assert_eq!(core::mem::size_of::<CyclicGeneratorId>(), 4);
    }
}

#[cfg(test)]
mod segment_id_cap_tests {
    //! Entity-cap contract: the universe segment-id lane.
    use super::*;
    use crate::utils::builders::SegmentBuilder;

    fn universe_with_world() -> (Universe, WorldId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        (universe, world)
    }

    #[test]
    fn add_segment_rejects_at_id_space_cap() {
        let (mut universe, world) = universe_with_world();
        // Drive the auto-mint counter to the sentinel boundary. The next
        // `add_segment` would mint index `u16::MAX` (`SegmentId::NONE`).
        universe.next_segment = u16::MAX as usize;
        let seg = SegmentBuilder::new().build_for_world(&universe, world);
        let err = universe.add_segment(world, seg).unwrap_err();
        assert!(matches!(err, AddSegmentError::IdSpaceExhausted));
    }

    #[test]
    fn add_segment_succeeds_one_below_the_cap() {
        // The 65,535th index (u16::MAX - 1) is the last valid segment id.
        let (mut universe, world) = universe_with_world();
        universe.next_segment = u16::MAX as usize - 1;
        let seg = SegmentBuilder::new().build_for_world(&universe, world);
        let id = universe.add_segment(world, seg).unwrap();
        assert_eq!(id.idx(), u16::MAX as usize - 1);
    }

    #[test]
    fn insert_segment_rejects_none_sentinel_index() {
        // Index `u16::MAX` is the reserved `SegmentId::NONE` sentinel; an
        // explicit insert must reject it.
        let (mut universe, world) = universe_with_world();
        let seg = SegmentBuilder::new().build_for_world(&universe, world);
        let none_id = SegmentId::new(u16::MAX, 0);
        let err = universe.insert_segment(world, none_id, seg).unwrap_err();
        assert!(matches!(err, AddSegmentError::IdSpaceExhausted));
    }
}

#[cfg(test)]
mod slot_limit_config_ops_tests {
    //! the universe config-registry wire-op mechanism (core half):
    //! the `wake_slot_limit_config_consumers` blanket wake (D3) and the three
    //! direct config mutators (previously zero-coverage at the `Universe`
    //! layer).
    use super::*;
    use crate::logistics::Belt;
    use crate::logistics::storage::Storage;
    use crate::port::SlotBankConfig;
    use crate::utils::builders::{FactoryBuilder, SegmentBuilder};
    use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE, TICK_NEVER};

    fn universe_with_world() -> (Universe, WorldId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        (universe, world)
    }

    fn add_segment(universe: &mut Universe, world: WorldId) -> SegmentId {
        universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(universe, world),
            )
            .unwrap()
    }

    fn tiny_belt() -> Belt {
        Belt::new(
            (5 * ITEM_SIZE as u32) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
        )
    }

    /// Adds a belt and forces it asleep (`wake_at_tick = TICK_NEVER`),
    /// undoing the fresh wake `add_belt` seeds. Returns its id.
    fn add_sleeping_belt(universe: &Universe, seg_id: SegmentId) -> BeltId {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let bid = seg.add_belt(tiny_belt());
        seg.belt_sleep_arrays.clear_scheduled_wake(bid);
        assert_eq!(
            seg.belt_sleep_arrays.get_wake_at_tick(bid),
            TICK_NEVER,
            "belt should start asleep"
        );
        bid
    }

    fn belt_wake_at(universe: &Universe, seg_id: SegmentId, bid: BeltId) -> Ticks {
        let seg_arc = universe.segment(seg_id).unwrap();
        let seg = seg_arc.lock().unwrap();
        seg.belt_sleep_arrays.get_wake_at_tick(bid)
    }

    // -------------------------------------------------------------------------
    // wake_slot_limit_config_consumers (D3)
    // -------------------------------------------------------------------------

    #[test]
    fn wake_affects_only_segments_citing_the_config_via_storage() {
        let (mut universe, world) = universe_with_world();
        let seg_a = add_segment(&mut universe, world);
        let seg_b = add_segment(&mut universe, world);

        // seg_a's storage cites config 7; seg_b's cites config 9.
        {
            let a = universe.segment(seg_a).unwrap();
            a.lock()
                .unwrap()
                .storages
                .add(Storage::new(4, SlotLimitConfigId(7)));
            let b = universe.segment(seg_b).unwrap();
            b.lock()
                .unwrap()
                .storages
                .add(Storage::new(4, SlotLimitConfigId(9)));
        }
        let belt_a = add_sleeping_belt(&universe, seg_a);
        let belt_b = add_sleeping_belt(&universe, seg_b);

        universe.wake_slot_limit_config_consumers(SlotLimitConfigId(7));

        // current_tick is 0 for a fresh universe → the wake targets tick 1.
        assert_eq!(
            belt_wake_at(&universe, seg_a, belt_a),
            universe.current_tick() + 1,
            "belt in the citing segment must wake"
        );
        assert_eq!(
            belt_wake_at(&universe, seg_b, belt_b),
            TICK_NEVER,
            "belt in the non-citing segment must stay asleep"
        );
    }

    #[test]
    fn wake_detects_factory_buffer_citing_the_config() {
        let (mut universe, world) = universe_with_world();
        let seg = add_segment(&mut universe, world);

        // A factory (no storage) citing config 3 makes the segment affected.
        {
            let s = universe.segment(seg).unwrap();
            let mut guard = s.lock().unwrap();
            FactoryBuilder::source(1, 1, 5).add_to(&mut guard.factory_arrays, SlotLimitConfigId(3));
        }
        let belt = add_sleeping_belt(&universe, seg);

        universe.wake_slot_limit_config_consumers(SlotLimitConfigId(3));
        assert_eq!(
            belt_wake_at(&universe, seg, belt),
            universe.current_tick() + 1,
            "a factory-buffer citation must mark the segment affected"
        );
    }

    #[test]
    fn wake_is_noop_when_nothing_cites_the_config() {
        let (mut universe, world) = universe_with_world();
        let seg = add_segment(&mut universe, world);
        {
            let s = universe.segment(seg).unwrap();
            s.lock()
                .unwrap()
                .storages
                .add(Storage::new(4, SlotLimitConfigId(1)));
        }
        let belt = add_sleeping_belt(&universe, seg);

        // No entity cites config 42 → no wake anywhere.
        universe.wake_slot_limit_config_consumers(SlotLimitConfigId(42));
        assert_eq!(belt_wake_at(&universe, seg, belt), TICK_NEVER);
    }

    #[test]
    fn wake_detects_slot_bank_citing_the_config() {
        // A slot bank (drone-station port) — no storage, no factory — citing
        // config 4 makes the segment affected: the bank's slot_limit_config_id
        // governs its connection-buffer item limits, so a belt feeding a full
        // port buffer sleeps on it. Without slot-bank detection this segment
        // would be skipped and the belt left silently stalled after a raise.
        let (mut universe, world) = universe_with_world();
        let seg = add_segment(&mut universe, world);
        {
            let s = universe.segment(seg).unwrap();
            let mut guard = s.lock().unwrap();
            guard.add_slot_bank(SlotBankConfig::new(vec![], SlotLimitConfigId(4)));
        }
        let belt = add_sleeping_belt(&universe, seg);

        universe.wake_slot_limit_config_consumers(SlotLimitConfigId(4));
        assert_eq!(
            belt_wake_at(&universe, seg, belt),
            universe.current_tick() + 1,
            "a slot-bank citation must mark the segment affected",
        );
    }

    #[test]
    fn wake_ignores_slot_bank_citing_a_different_config() {
        // Negative twin: a slot bank citing config 4 is NOT woken by a raise
        // of config 5 (the detection keys on the specific id).
        let (mut universe, world) = universe_with_world();
        let seg = add_segment(&mut universe, world);
        {
            let s = universe.segment(seg).unwrap();
            let mut guard = s.lock().unwrap();
            guard.add_slot_bank(SlotBankConfig::new(vec![], SlotLimitConfigId(4)));
        }
        let belt = add_sleeping_belt(&universe, seg);

        universe.wake_slot_limit_config_consumers(SlotLimitConfigId(5));
        assert_eq!(belt_wake_at(&universe, seg, belt), TICK_NEVER);
    }

    // -------------------------------------------------------------------------
    // Direct config mutators (zero-coverage closure)
    // -------------------------------------------------------------------------

    #[test]
    fn add_slot_limit_config_mints_sequential_ids_readable_back() {
        // `Universe::new()` may seed a default config, so mint two and assert
        // they are consecutive + read back — not that they start at 0.
        let mut universe = Universe::new();
        let id0 = universe.add_slot_limit_config(SlotLimitConfig::new(10));
        let id1 = universe.add_slot_limit_config(SlotLimitConfig::new(20));
        assert_eq!(id1.0, id0.0 + 1, "ids mint consecutively (len()-based)");
        assert_eq!(universe.slot_limit_config(id0).unwrap().default_limit(), 10);
        assert_eq!(universe.slot_limit_config(id1).unwrap().default_limit(), 20);
    }

    #[test]
    fn set_slot_limit_config_replaces_and_reports_validity() {
        let mut universe = Universe::new();
        let id = universe.add_slot_limit_config(SlotLimitConfig::new(10));
        assert!(universe.set_slot_limit_config(id, SlotLimitConfig::new(64)));
        assert_eq!(universe.slot_limit_config(id).unwrap().default_limit(), 64);
        // An unregistered id is a no-op returning false.
        assert!(!universe.set_slot_limit_config(SlotLimitConfigId(999), SlotLimitConfig::new(5)));
    }

    #[test]
    fn set_stack_size_config_replaces_readable_back() {
        let mut universe = Universe::new();
        universe.set_stack_size_config(StackSizeConfig::new(8));
        assert_eq!(universe.stack_size_config().default_size(), 8);
    }
}

#[cfg(test)]
mod world_lifecycle_144_tests {
    //! core mechanism: the `add_world` id-space guard (D3) + the D9
    //! world-set reconcile in `apply_universe_context`.
    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use factory_spatial::WorldCoords;

    #[test]
    fn add_world_checked_mints_reuses_and_reports_capacity() {
        let mut u = Universe::new();
        assert!(u.can_add_world());
        let w0 = u.add_world_checked(WorldCoords::default()).unwrap();
        let w1 = u.add_world_checked(WorldCoords::default()).unwrap();
        assert_ne!(w0, w1);
        // Removing w0 frees its slot; the next mint reuses it (DenseMap
        // lowest-free), so a RemoveWorld→AddWorld cycle re-mints the same id
        // (D2 / D6 latest-binding).
        u.remove_world_cache(w0);
        let w2 = u.add_world_checked(WorldCoords::default()).unwrap();
        assert_eq!(w2, w0, "freed slot reused lowest-first");
        assert!(u.can_add_world());
    }

    #[test]
    fn apply_universe_context_removes_absent_worlds_and_scrubs_segments() {
        // A 2-world universe with a segment in each.
        let mut u = Universe::new();
        let wa = u.add_world(WorldCoords::default());
        let wb = u.add_world(WorldCoords::new(1, 0, 0));
        let sa = u
            .add_segment(wa, SegmentBuilder::new().build_for_world(&u, wa))
            .unwrap();
        let sb = u
            .add_segment(wb, SegmentBuilder::new().build_for_world(&u, wb))
            .unwrap();
        assert_eq!(u.world_for_segment(sa), Some(wa));
        assert_eq!(u.world_for_segment(sb), Some(wb));

        // A context that omits wb (as if the server removed it before the
        // snapshot). D9: apply must drop wb and scrub its segment.
        let mut ctx = u.universe_context_snapshot();
        ctx.worlds.retain(|(id, _)| *id != wb);

        let removed = u.apply_universe_context(ctx);
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].world_id, wb);
        assert!(removed[0].segments.contains(&sb));
        assert!(!u.world_exists(wb), "absent world dropped");
        assert!(u.world_exists(wa), "surviving world kept");
        assert_eq!(
            u.world_for_segment(sb),
            None,
            "removed world's segment scrubbed from segment_to_world"
        );
        assert_eq!(u.world_for_segment(sa), Some(wa), "surviving segment kept");
    }

    #[test]
    fn apply_universe_context_reconcile_yields_server_matching_mint() {
        // The straddle premise (D2/D9): after a RemoveWorld the server's next
        // AddWorld re-mints the freed slot; a client that kept a ghost world
        // would diverge. The reconcile drops the ghost so both mint alike.
        let mut server = Universe::new();
        let wa = server.add_world(WorldCoords::default());
        let _wb = server.add_world(WorldCoords::new(1, 0, 0));
        server.remove_world_cache(wa); // server drops wa
        let ctx = server.universe_context_snapshot(); // holds only wb

        // Client held BOTH worlds pre-straddle.
        let mut client = Universe::new();
        let cwa = client.add_world(WorldCoords::default());
        let _cwb = client.add_world(WorldCoords::new(1, 0, 0));
        assert_eq!(cwa, wa, "peers mint identically pre-straddle");

        let removed = client.apply_universe_context(ctx);
        assert_eq!(removed.len(), 1, "the ghost world is reconciled away");
        assert_eq!(removed[0].world_id, wa);

        // Both peers now mint: identical WorldId (the reconciled mex / freed
        // slot). Neuter check: without the D9 removal the client would keep
        // wa occupied and mint the next-higher index, diverging here.
        let server_next = server.add_world(WorldCoords::default());
        let client_next = client.add_world(WorldCoords::default());
        assert_eq!(server_next, client_next, "mint parity after reconcile");
        assert_eq!(server_next, wa, "freed slot reused");
    }

    #[test]
    fn apply_universe_context_welcome_path_removes_nothing() {
        // Welcome-time apply: a fresh universe receiving a populated context
        // has nothing locally present to remove (D9 boundary).
        let mut source = Universe::new();
        let _wa = source.add_world(WorldCoords::default());
        let _wb = source.add_world(WorldCoords::new(1, 0, 0));
        let ctx = source.universe_context_snapshot();

        let mut fresh = Universe::new();
        let removed = fresh.apply_universe_context(ctx);
        assert!(removed.is_empty(), "welcome apply removes nothing");
        assert_eq!(fresh.world_count(), 2);
    }

    #[test]
    fn add_world_segment_shell_inserts_into_valid_world() {
        // The AddWorldSegment apply arm inserts a `Segment::empty()` shell.
        // Pin that an empty shell attaches with no power/bank/cap failure.
        let mut u = Universe::new();
        let w = u.add_world(WorldCoords::default());
        let id = u.add_segment(w, Segment::empty()).unwrap();
        assert_eq!(u.world_for_segment(id), Some(w));
        assert!(u.world_exists(w));
    }
}
