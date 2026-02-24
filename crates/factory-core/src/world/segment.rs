use crate::drone::SegmentDroneState;
use crate::drone::station::StationConfig;
use crate::execution::{
    BatchExecutionMetrics, BatchGroup, BatchLayer, BatchLocation, BatchSchedule, BatchStep,
    BatchType, ExecutionStep, LayerStep, SccBlock, partition_into_batches,
};
use crate::fluid::{FactoryFluidBufferInfo, FluidBufferArrays};
use crate::logistics::belt_endpoints::{BeltEndpoints, SinkEndpoint};
use crate::logistics::buffer::{
    BeltSource, BufferRef, BufferSlotInfo, ConnectionBuffer, ConnectionBufferArrays,
    ConnectionBufferId,
};
use crate::logistics::config::SlotLimitConfig;
use crate::logistics::{
    Belt, BeltClassificationResult, BeltRunResult, BeltSleepArrays, MultiStack,
    ObservedStorageState, RouterArrays, RouterInfo, SlotLimitConfigRegistry, Stack,
    StackSizeConfig, Storage, StorageMode,
};
use crate::power::{PowerNetwork, StationPowerBuffers};
use crate::production::FactoryArrays;
use crate::production::factory::{
    BufferParams, BufferResizeResult, FactoryBufferConfig, FactoryBufferInfo, FactoryBufferPort,
    FactoryConfig, FactoryStatus, FluidBufferResizeResult, Recipe, RecipeChangeError,
    SetRecipeResult,
};
use crate::utils::packed_bitmap::PackedBitmap;
use crate::utils::{TombstonedArrays, WakeableArrays};
use crate::world::graph::{GraphEdge, GraphNode};
pub use factory_types::NodeId;
use factory_types::{
    BeltId, CompactFluidVolume, Coordinates, DroneNetworkId, FactoryId, FluidNetworkId,
    PowerNetworkId, RouterId, SegmentId, SegmentLocalStationId, SlotLimitConfigId, StationRef,
    StationSlotId, StorageId, Ticks,
};
use fixedbitset::FixedBitSet;
use std::collections::{HashMap, HashSet};
use tracing::trace_span;

/// A deferred fluid network report collected during segment execution.
///
/// Accumulated in `Segment::fluid_reports` during `execute_factory_batch`,
/// then processed by World in `prepare_and_run_segment` after `run()` returns.
#[derive(Debug, Clone, Copy)]
pub struct FluidReport {
    pub network_id: FluidNetworkId,
    pub rate: u64,
    pub kind: FluidReportKind,
}

/// The kind of fluid network state change to report.
#[derive(Debug, Clone, Copy)]
pub enum FluidReportKind {
    ConsumptionOnline,
    ConsumptionOffline,
    ProductionOnline,
    ProductionOffline,
}

// Re-export DisplacedStack for use in DisplacedItems
pub use crate::production::factory::DisplacedStack;

/// Displaced items from a factory recipe change.
///
/// This is the segment-level result, containing only displaced items.
/// Buffer IDs are not exposed since the segment handles buffer management internally.
#[derive(Debug, Clone, Default)]
pub struct DisplacedItems {
    /// Items displaced from input buffers.
    pub inputs: Vec<DisplacedStack>,
    /// Items displaced from output buffers.
    pub outputs: Vec<DisplacedStack>,
}

mod batch_exec;
mod graph_algorithms;
mod scalar_exec;
mod topology;
use graph_algorithms::{SccAnalysis, analyze_scc_dag, tarjan_scc};

/// Sentinel value for `belt_to_graph_edge` slots with no associated edge.
/// Uses `usize::MAX` instead of `Option<usize>` to keep entries at 8 bytes (vs 16).
pub(crate) const NO_EDGE: usize = usize::MAX;

/// Topology-derived belt execution cache entry.
///
/// Rebuilt when topology changes and reused by hot belt execution loops.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct BeltIoTopologyCacheEntry {
    /// Pre-resolved source-side buffer reference.
    pub from_buffer: Option<BufferRef>,
    /// Pre-resolved sink-side buffer reference.
    pub to_buffer: Option<BufferRef>,
    /// Wake target when transfer succeeds (downstream consumer).
    pub wake_on_transfer: Option<GraphNode>,
    /// Wake target when an item newly reaches front (downstream consumer).
    pub wake_on_front_item: Option<GraphNode>,
    /// Wake target when space newly opens at back (upstream producer).
    pub wake_on_back_space: Option<GraphNode>,
}

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    /// This segment's ID (for StationRef construction).
    id: SegmentId,
    /// Belts in this segment. Belts are AoS since it's a factorio-style implementation.
    pub(super) belts: Vec<Belt>,
    /// Storages in this segment.
    pub(super) storages: Vec<Storage>,
    /// SoA router execution state (parallel arrays for hot-path performance).
    pub(super) router_arrays: RouterArrays,
    /// Segment-local power buffers for all power consumers.
    pub(super) power_buffers: StationPowerBuffers,
    /// Segment-local fluid buffers for factory fluid I/O.
    pub(super) fluid_buffers: FluidBufferArrays,
    /// SoA factory execution state (parallel arrays for hot-path performance).
    pub(super) factory_arrays: FactoryArrays,
    /// Unified connection buffer arrays for all belt endpoints.
    pub(super) connection_buffers: ConnectionBufferArrays,
    /// SoA belt sleep/wake state (parallel arrays for hot-path performance).
    pub(super) belt_sleep_arrays: BeltSleepArrays,
    /// Current simulation tick (for lazy evaluation scheduling).
    pub(super) current_tick: Ticks,

    // === Execution Order ===
    /// Pre-computed topological execution order (sources first, sinks last).
    /// Used for building batch schedule.
    pub(super) execution_order: Vec<ExecutionStep>,
    /// If true, execution_order needs to be recomputed (topology changed).
    pub(super) order_dirty: bool,

    // === Segment-Local Drone Logistics (for parallel execution) ===
    /// Segment-local drone logistics state (stations, queues, pending requests).
    drone_state: SegmentDroneState,

    // === Batch Execution ===
    /// Pre-computed batch schedule for grouping independent components.
    /// Rebuilt when topology changes (alongside execution_order).
    pub(super) batch_schedule: BatchSchedule,
    /// Accumulated metrics for batch execution (reset manually or per-run).
    pub(super) batch_metrics: BatchExecutionMetrics,
    /// Pre-computed upstream belts for each factory (edges where to.node == Factory(id)).
    /// Indexed by FactoryId.0 for O(1) lookup, replacing O(E) edge scans.
    pub(super) factory_to_upstream_belts: Vec<Vec<BeltId>>,
    /// Pre-computed downstream belts for each factory (edges where from.node == Factory(id)).
    /// Indexed by FactoryId.0 for O(1) lookup, replacing O(E) edge scans.
    pub(super) factory_to_downstream_belts: Vec<Vec<BeltId>>,
    /// Pre-computed upstream belts for each storage (edges where to.node == Storage(id)).
    /// Indexed by StorageId.idx() for O(1) lookup, replacing O(E) edge scans.
    pub(super) storage_to_upstream_belts: Vec<Vec<BeltId>>,
    /// Pre-computed downstream belts for each storage (edges where from.node == Storage(id)).
    /// Indexed by StorageId.idx() for O(1) lookup, replacing O(E) edge scans.
    pub(super) storage_to_downstream_belts: Vec<Vec<BeltId>>,
    /// Pre-computed upstream belts for each router (edges where to.node == Router(id)).
    /// Indexed by RouterId.idx() for O(1) lookup, replacing O(E) edge scans.
    pub(super) router_to_upstream_belts: Vec<Vec<BeltId>>,
    /// Pre-computed downstream belts for each router (edges where from.node == Router(id)).
    /// Indexed by RouterId.idx() for O(1) lookup, replacing O(E) edge scans.
    pub(super) router_to_downstream_belts: Vec<Vec<BeltId>>,
    /// Reusable belt classification result (avoids per-tick allocation).
    pub(super) belt_classification: BeltClassificationResult,
    /// Reusable buffer for belt I/O results (avoids per-tick allocation).
    pub(super) belt_io_results: Vec<(BeltId, BeltRunResult)>,
    /// Reusable scratch bitset for fast-forward completed factory tracking.
    /// Avoids per-batch allocation in `execute_factory_batch`.
    pub(super) ff_completed_scratch: FixedBitSet,
    /// Reusable scratch vectors for factory batch partition phase.
    /// Avoids per-batch allocation in `execute_factory_batch`.
    pub(super) factory_completing_scratch: Vec<FactoryId>,
    pub(super) factory_idle_scratch: Vec<FactoryId>,
    pub(super) factory_mid_cycle_scratch: Vec<FactoryId>,
    pub(super) factory_no_power_scratch: Vec<FactoryId>,
    pub(super) factory_mid_cycle_sat_scratch: Vec<(FactoryId, u64)>,

    // === Power Satisfaction ===
    /// Cached network satisfaction ratios (0-1024), indexed by PowerNetworkId.
    /// Updated by World before each run() call.
    pub(super) network_satisfactions: Vec<u64>,
    /// Cumulative power delivered per network at current tick.
    /// Indexed by PowerNetworkId. Updated by World before each run() call.
    pub(super) network_power_delivered: Vec<u64>,
    /// True when `set_network_power_delivered` was called (World path).
    /// When false, `run_batched` rebuilds from the networks slice each tick.
    network_power_delivered_set_by_world: bool,

    // === Fluid Satisfaction ===
    /// Cached fluid network satisfaction ratios (0-1024), indexed by FluidNetworkId.
    /// Updated by World before each run() call.
    pub(super) fluid_satisfactions: Vec<u64>,
    /// Cumulative fluid delivered per network at current tick.
    /// Indexed by FluidNetworkId. Updated by World before each run() call.
    pub(super) fluid_delivered: Vec<u64>,
    /// True when `set_fluid_delivered` was called (World path).
    fluid_delivered_set_by_world: bool,
    /// Net pool drain rate per network in FLUID_SCALE units.
    /// Positive when consumption > production (pool draining, producer buffers
    /// can clear). Zero when production >= consumption (pool stable/filling).
    /// Used by producer drain prediction to schedule timed wakes.
    pub(super) fluid_pool_drain_rates: Vec<u64>,
    /// Deferred fluid network reports from batch execution.
    /// Accumulated during `execute_factory_batch` Phase 4, processed by World
    /// in `prepare_and_run_segment` after `run()` returns.
    pub(super) fluid_reports: Vec<FluidReport>,

    // === Unified Graph Representation ===
    /// Unified graph edges including router connections.
    /// This is the primary source of truth for topology; edges and router belt lists
    /// are derived caches.
    pub(super) graph_edges: Vec<GraphEdge>,
    /// Maps belt ID index to graph edge index for O(1) lookup.
    /// Indexed by `BeltId.idx()`. `NO_EDGE` sentinel means no edge for that belt slot.
    pub(super) belt_to_graph_edge: Vec<usize>,
    /// Maps station slot to execution order index for O(1) wake bitmap lookup.
    pub(super) station_slot_to_order_index: HashMap<(SegmentLocalStationId, StationSlotId), usize>,
    /// Precomputed input belts for each station slot (belts that feed into slot).
    pub(super) station_slot_input_belts:
        HashMap<(SegmentLocalStationId, StationSlotId), Vec<BeltId>>,
    /// Precomputed output belts for each station slot (belts that slot feeds into).
    pub(super) station_slot_output_belts:
        HashMap<(SegmentLocalStationId, StationSlotId), Vec<BeltId>>,

    // === Pre-computed Belt Endpoint Flags ===
    /// Cached bitmap: belt at index `bid.idx()` has an input source.
    /// Rebuilt when topology changes (in `recompute_execution_order`).
    pub(super) belt_has_input_cache: PackedBitmap,
    /// Cached bitmap: belt at index `bid.idx()` has an output sink.
    /// Rebuilt when topology changes (in `recompute_execution_order`).
    pub(super) belt_has_output_cache: PackedBitmap,
    /// Cached belt I/O endpoint and wake data, indexed by `BeltId.idx()`.
    /// Rebuilt when topology changes (in `recompute_execution_order`).
    pub(super) belt_io_topology_cache: Vec<BeltIoTopologyCacheEntry>,

    // === Router Belt Endpoint Overrides ===
    /// Explicit source nodes for router input belts (from router EdgeSpecs).
    /// Used when belts don't appear in regular edges.
    router_belt_sources: HashMap<BeltId, GraphNode>,
    /// Explicit destination nodes for router output belts (from router EdgeSpecs).
    /// Used when belts don't appear in regular edges.
    router_belt_destinations: HashMap<BeltId, GraphNode>,

    // === Per-Tick Sync Bitmaps ===
    /// Factories that executed this tick. Cleared at the start of each run().
    /// Read by batch_exec (for due-set filtering) and by the client caching layer.
    pub(super) sync_executed_factories: PackedBitmap,
    /// Belts that executed this tick. Cleared at the start of each run().
    pub(super) sync_executed_belts: PackedBitmap,
    /// Routers that executed this tick. Cleared at the start of each run().
    pub(super) sync_executed_routers: PackedBitmap,
    /// Factories whose power satisfaction changed this tick (may overlap with executed).
    /// Set by the power phase before run(), cleared at the start of each run().
    pub(super) sync_satisfaction_changed: PackedBitmap,

    // === Compiled Execution State ===
    /// State for compiled (mega-factory) execution mode.
    /// When Some, segment is in compiled mode and skips intermediate factory execution.
    compiled_state: Option<super::compiled_state::CompiledSegmentState>,
}

impl PartialEq for Segment {
    fn eq(&self, other: &Self) -> bool {
        // Compare core execution state (functionally identical)
        // Skip derived/cached data like indices, order, batch schedules, etc.
        // Note: We skip comparing id because two segments can be functionally
        // identical even with different IDs (used for determinism testing)

        // Core time
        self.current_tick == other.current_tick

            // Primary state: belts and storages
            && self.belts == other.belts
            && self.storages == other.storages

            // SoA execution state
            && self.factory_arrays == other.factory_arrays
            && self.router_arrays == other.router_arrays
            && self.belt_sleep_arrays == other.belt_sleep_arrays

            // Connection buffers (buffered items between components)
            && self.connection_buffers == other.connection_buffers

            // Power state
            && self.power_buffers == other.power_buffers
            && self.network_satisfactions == other.network_satisfactions
            && self.network_power_delivered == other.network_power_delivered

            // Fluid state
            && self.fluid_buffers == other.fluid_buffers
            && self.fluid_satisfactions == other.fluid_satisfactions
            && self.fluid_delivered == other.fluid_delivered

            // Drone logistics state
            && self.drone_state == other.drone_state

        // Note: We intentionally skip:
        // - execution_order, wake_bitmap, order_dirty (derived from topology)
        // - *_to_order_index maps (cached indices)
        // - batch_schedule, batch_metrics (execution optimization, not state)
        // - factory_to_upstream_belts, factory_to_downstream_belts (cached)
        // - storage_to_upstream_belts, storage_to_downstream_belts (cached)
        // - router_to_upstream_belts, router_to_downstream_belts (cached)
        // - graph_edges, belt_to_graph_edge (topology, should be same by construction)
        // - belt_has_input_cache, belt_has_output_cache, belt_io_topology_cache (cached topology)
        // - station_slot_* maps (cached topology)
        // - router_belt_sources, router_belt_destinations (cached topology)
        // - ff_completed_scratch, factory_*_scratch (reusable scratch buffers, not state)
        // - compiled_state (compilation is deterministic given same input state)
    }
}

impl Segment {
    /// Creates a new segment with an assigned ID.
    ///
    /// Factories and routers must be created with their respective arrays before calling this.
    /// The factory_arrays and router_arrays parameters should contain the execution state.
    ///
    /// The segment_id is used for constructing StationRef when adding stations.
    pub fn with_id(
        segment: SegmentId,
        belts: Vec<Belt>,
        factory_arrays: FactoryArrays,
        router_arrays: RouterArrays,
        storages: Vec<Storage>,
        connection_buffers: ConnectionBufferArrays,
        graph_edges: Vec<GraphEdge>,
    ) -> Self {
        // Build belt-to-graph-edge index (dense Vec indexed by BeltId.idx())
        let mut belt_to_graph_edge: Vec<usize> = vec![NO_EDGE; belts.len()];
        for (idx, edge) in graph_edges.iter().enumerate() {
            if edge.belt.idx() < belt_to_graph_edge.len() {
                belt_to_graph_edge[edge.belt.idx()] = idx;
            }
        }

        // Power buffers are used for stations only (factories use network satisfaction directly)
        let power_buffers = StationPowerBuffers::new();

        let belt_count = belts.len();
        let factory_count = factory_arrays.len();
        let router_count = router_arrays.len();

        // Initialize belt sleep arrays with default state (wake at tick 1)
        let mut belt_sleep_arrays = BeltSleepArrays::new();
        for _belt in &belts {
            belt_sleep_arrays.add();
        }

        let mut segment = Self {
            id: segment,
            belts,
            storages,
            router_arrays,
            power_buffers,
            fluid_buffers: FluidBufferArrays::new(),
            factory_arrays,
            connection_buffers,
            belt_sleep_arrays,
            current_tick: 0,
            // Execution order (will be computed below)
            execution_order: Vec::new(),
            order_dirty: true,
            // Segment-local drone logistics
            drone_state: SegmentDroneState::new(),
            // Batch execution (will be computed below alongside execution_order)
            batch_schedule: BatchSchedule::default(),
            batch_metrics: BatchExecutionMetrics::default(),
            // Entity-to-belt indices (will be computed below)
            factory_to_upstream_belts: Vec::new(),
            factory_to_downstream_belts: Vec::new(),
            storage_to_upstream_belts: Vec::new(),
            storage_to_downstream_belts: Vec::new(),
            router_to_upstream_belts: Vec::new(),
            router_to_downstream_belts: Vec::new(),
            belt_classification: BeltClassificationResult::default(),
            belt_io_results: Vec::new(),
            ff_completed_scratch: FixedBitSet::new(),
            factory_completing_scratch: Vec::new(),
            factory_idle_scratch: Vec::new(),
            factory_mid_cycle_scratch: Vec::new(),
            factory_no_power_scratch: Vec::new(),
            factory_mid_cycle_sat_scratch: Vec::new(),
            // Power satisfaction (populated by World before run)
            network_satisfactions: Vec::new(),
            network_power_delivered: Vec::new(),
            network_power_delivered_set_by_world: false,
            // Fluid satisfaction (populated by World before run)
            fluid_satisfactions: Vec::new(),
            fluid_delivered: Vec::new(),
            fluid_delivered_set_by_world: false,
            fluid_pool_drain_rates: Vec::new(),
            fluid_reports: Vec::new(),
            // Unified graph representation
            graph_edges,
            belt_to_graph_edge,
            station_slot_to_order_index: HashMap::new(),
            station_slot_input_belts: HashMap::new(),
            station_slot_output_belts: HashMap::new(),
            // Belt endpoint caches (rebuilt in recompute_execution_order)
            belt_has_input_cache: PackedBitmap::new(belt_count),
            belt_has_output_cache: PackedBitmap::new(belt_count),
            belt_io_topology_cache: vec![BeltIoTopologyCacheEntry::default(); belt_count],
            // Router belt endpoint overrides (set via set_router_belt_endpoints)
            router_belt_sources: HashMap::new(),
            router_belt_destinations: HashMap::new(),
            // Per-tick sync bitmaps (pre-allocated, cleared each run())
            sync_executed_factories: PackedBitmap::new(factory_count),
            sync_executed_belts: PackedBitmap::new(belt_count),
            sync_executed_routers: PackedBitmap::new(router_count),
            sync_satisfaction_changed: PackedBitmap::new(factory_count),
            // Compiled execution state (starts in interpreted mode)
            compiled_state: None,
        };

        // Build the initial execution order (also computes router belt membership)
        segment.recompute_execution_order();

        segment
    }

    /// Creates a new segment with a default ID of 0.
    ///
    /// For explicit segment IDs (needed for StationRef construction), use `with_id`.
    pub fn new(
        belts: Vec<Belt>,
        factory_arrays: FactoryArrays,
        router_arrays: RouterArrays,
        storages: Vec<Storage>,
        connection_buffers: ConnectionBufferArrays,
        graph_edges: Vec<GraphEdge>,
    ) -> Self {
        Self::with_id(
            SegmentId::new(0, 0),
            belts,
            factory_arrays,
            router_arrays,
            storages,
            connection_buffers,
            graph_edges,
        )
    }

    /// Sets explicit source/destination nodes for router belts.
    ///
    /// This is used for belts created via router EdgeSpecs where the non-router
    /// endpoint is known at build time but not discoverable from regular edges.
    /// After setting, triggers a rebuild of graph edges and execution order.
    pub fn set_router_belt_endpoints(
        &mut self,
        sources: HashMap<BeltId, GraphNode>,
        destinations: HashMap<BeltId, GraphNode>,
    ) {
        self.router_belt_sources = sources;
        self.router_belt_destinations = destinations;
        // Mark as dirty to trigger rebuild
        self.order_dirty = true;
        // Immediately rebuild (caller expects graph edges to be updated)
        self.recompute_execution_order();
    }

    /// Returns the number of factories in this segment.
    pub fn factory_count(&self) -> usize {
        self.factory_arrays.len()
    }

    /// Returns a reference to the router arrays in this segment.
    pub fn router_arrays(&self) -> &RouterArrays {
        &self.router_arrays
    }

    /// Returns a mutable reference to the router arrays in this segment.
    pub fn router_arrays_mut(&mut self) -> &mut RouterArrays {
        &mut self.router_arrays
    }

    /// Returns a mutable reference to the connection buffer arrays.
    pub fn connection_buffers_mut(&mut self) -> &mut ConnectionBufferArrays {
        &mut self.connection_buffers
    }

    /// Returns a reference to the connection buffer arrays.
    pub fn connection_buffers(&self) -> &ConnectionBufferArrays {
        &self.connection_buffers
    }

    /// Returns a reference to the storages in this segment.
    pub fn storages(&self) -> &[Storage] {
        &self.storages
    }

    /// Adds a storage container to the segment.
    ///
    /// Returns the StorageId for the newly added storage.
    /// This marks the execution order as dirty.
    pub fn add_storage(&mut self, storage: Storage) -> StorageId {
        let id = StorageId::new(self.storages.len() as u32, 0);
        self.storages.push(storage);
        self.order_dirty = true;
        id
    }

    /// Returns observed storage state including raw slot contents.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_info(&self, storage_id: StorageId) -> Option<ObservedStorageState> {
        self.storages
            .get(storage_id.idx())
            .map(|s| s.observe(storage_id))
    }

    /// Places a stack at a specific slot index, returning any displaced or overflow stack.
    ///
    /// Same-type merges up to stack limit; different-type swaps; appends to empty slots.
    /// Handles transition flags for wake propagation on the next tick.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_set_slot(
        &mut self,
        storage_id: StorageId,
        index: usize,
        stack: Stack,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Option<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let config = registry.get(storage.slot_limit_config_id());
        let was_empty = storage.is_empty();
        let was_full = storage.is_full();
        let result = storage.set_slot(index, stack, config);
        if was_empty && !storage.is_empty() {
            storage.set_became_non_empty();
        }
        if was_full && !storage.is_full() {
            storage.set_became_non_full();
        }
        Some(result)
    }

    /// Removes and returns the stack at a specific slot index.
    ///
    /// Handles transition flags for wake propagation on the next tick.
    ///
    /// Returns outer `None` if the storage ID is out of range.
    /// Returns inner `None` if the slot index is empty.
    pub fn storage_take_slot(
        &mut self,
        storage_id: StorageId,
        index: usize,
    ) -> Option<Option<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let was_full = storage.is_full();
        let result = storage.take_slot(index);
        if was_full && !storage.is_full() {
            storage.set_became_non_full();
        }
        Some(result)
    }

    /// Sets the extraction mode (FIFO or LIFO) for a storage.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn set_storage_mode(&mut self, storage_id: StorageId, mode: StorageMode) -> Option<()> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        storage.set_mode(mode);
        Some(())
    }

    /// Returns the slot limit config ID for a storage.
    pub fn storage_slot_limit_config_id(&self, storage_id: StorageId) -> Option<SlotLimitConfigId> {
        self.storages
            .get(storage_id.idx())
            .map(|s| s.slot_limit_config_id())
    }

    /// Sets the slot limit config ID for a storage (e.g., for tier upgrades).
    pub fn set_storage_slot_limit_config_id(
        &mut self,
        storage_id: StorageId,
        config_id: SlotLimitConfigId,
    ) -> Option<()> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        storage.set_slot_limit_config_id(config_id);
        Some(())
    }

    /// Moves a stack from one slot to another within a storage.
    ///
    /// Same-type merges (overflow stays at source), different-type swaps, moves to empty.
    /// A full merge frees a slot, so we set `became_non_full` if the storage was full.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_move_stack(
        &mut self,
        storage_id: StorageId,
        from: usize,
        to: usize,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Option<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let config = registry.get(storage.slot_limit_config_id());
        let was_full = storage.is_full();
        let result = storage.move_stack(from, to, config);
        if was_full && !storage.is_full() {
            storage.set_became_non_full();
        }
        Some(result)
    }

    /// Splits items from one slot into another within a storage.
    ///
    /// Fails silently if: from is empty, count >= from.item_count, to has different type.
    /// Merges into same-type target up to stack limit.
    /// No transition flags — this is a rearrangement, not an item count change.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_split_stack(
        &mut self,
        storage_id: StorageId,
        from: usize,
        count: u16,
        to: usize,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Option<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let config = registry.get(storage.slot_limit_config_id());
        Some(storage.split_stack(from, count, to, config))
    }

    /// Pushes multiple stacks into storage. Returns any stacks that could not fit.
    ///
    /// Handles transition flags for wake propagation on the next tick.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_push_stacks(
        &mut self,
        storage_id: StorageId,
        stacks: &[Stack],
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Vec<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let config = registry.get(storage.slot_limit_config_id());
        let was_empty = storage.is_empty();
        let result = storage.push_stacks(stacks, config);
        if was_empty && !storage.is_empty() {
            storage.set_became_non_empty();
        }
        Some(result)
    }

    /// Pulls items from storage as stacks.
    ///
    /// Handles transition flags for wake propagation on the next tick.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_pull(
        &mut self,
        storage_id: StorageId,
        max_stacks: u32,
        stack_size: u16,
    ) -> Option<Vec<MultiStack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let was_full = storage.is_full();
        let result = storage.pull(max_stacks, stack_size);
        if was_full && !storage.is_full() {
            storage.set_became_non_full();
        }
        Some(result)
    }

    /// Pushes a stack into a factory's connection buffer.
    ///
    /// The buffer is identified by a [`FactoryBufferPort`] (input/output + port index),
    /// which matches recipe slot ordering.
    ///
    /// Respects the buffer's item filter — returns the full item count as leftover
    /// if the filter rejects the item type. Wakes the factory on the next tick so it
    /// can re-evaluate whether to start a cycle.
    ///
    /// Returns the number of items that could **not** fit (0 = fully accepted).
    /// Returns `None` if the factory doesn't exist or the port index is out of range.
    pub fn factory_buffer_push(
        &mut self,
        factory_id: FactoryId,
        port: FactoryBufferPort,
        stack: Stack,
    ) -> Option<u16> {
        let buffer_id = self.factory_arrays.resolve_buffer_port(factory_id, port)?;
        let buf = self.connection_buffers.get_mut(buffer_id)?;
        let leftover = match buf {
            ConnectionBuffer::InputItem(b) => b.inc_item_count(stack.item_type, stack.item_count),
            ConnectionBuffer::OutputItem(b) => b.inc_item_count(stack.item_type, stack.item_count),
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => return None,
        };
        self.factory_arrays.wake(factory_id, self.current_tick + 1);
        Some(leftover)
    }

    /// Pulls items from a factory's connection buffer.
    ///
    /// The buffer is identified by a [`FactoryBufferPort`] (input/output + port index),
    /// which matches recipe slot ordering.
    ///
    /// Returns the pulled `Stack`, or `None` (inner) if the buffer is empty.
    /// Returns `None` (outer) if the factory doesn't exist or the port index is out of range.
    ///
    /// Wakes the factory on the next tick so it can re-evaluate its state.
    pub fn factory_buffer_pull(
        &mut self,
        factory_id: FactoryId,
        port: FactoryBufferPort,
        count: u16,
    ) -> Option<Option<Stack>> {
        let buffer_id = self.factory_arrays.resolve_buffer_port(factory_id, port)?;
        let buf = self.connection_buffers.get_mut(buffer_id)?;
        let item_type = match buf {
            ConnectionBuffer::InputItem(b) => b.current_item_type(),
            ConnectionBuffer::OutputItem(b) => b.current_item_type(),
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => return None,
        };
        let Some(item_type) = item_type else {
            return Some(None);
        };
        let leftover = match buf {
            ConnectionBuffer::InputItem(b) => b.dec_item_count(count),
            ConnectionBuffer::OutputItem(b) => b.dec_item_count(count),
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => unreachable!(),
        };
        let pulled = count - leftover;
        if pulled == 0 {
            return Some(None);
        }
        self.factory_arrays.wake(factory_id, self.current_tick + 1);
        Some(Some(Stack::new(item_type, pulled)))
    }

    /// Marks the execution order as dirty, requiring recomputation.
    /// Begins a batched mutation transaction on this segment.
    ///
    /// Returns a mutation handle that can be used to queue additions and removals.
    /// Changes are applied atomically when `commit()` is called on the handle.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut mutation = segment.begin_mutation();
    /// let factory = mutation.add_factory(spec);
    /// let storage = mutation.add_storage(StorageSpec::new(100, slot_limit_config_id));
    /// mutation.add_edge(PendingEdgeSpec { ... });
    /// let result = mutation.commit()?;
    /// ```
    pub fn begin_mutation(&mut self) -> super::mutation::SegmentMutation<'_> {
        super::mutation::SegmentMutation::new(self)
    }

    /// Returns a reference to the belts in this segment.
    pub fn belts(&self) -> &[Belt] {
        &self.belts
    }

    /// Returns a reference to the batch execution metrics.
    pub fn batch_metrics(&self) -> &BatchExecutionMetrics {
        &self.batch_metrics
    }

    /// Resets the batch execution metrics to zero.
    pub fn reset_batch_metrics(&mut self) {
        self.batch_metrics.reset();
    }

    /// Adds a standalone belt (for router use, without a connecting edge).
    /// Returns the belt ID.
    pub fn add_belt(&mut self, belt: Belt) -> BeltId {
        let belt_id = self.belt_sleep_arrays.add();
        let idx = belt_id.idx();
        if idx < self.belts.len() {
            // Reusing a tombstoned slot
            self.belts[idx] = belt;
        } else {
            // Appending a new slot
            self.belts.push(belt);
        }
        self.order_dirty = true;
        belt_id
    }

    /// Adds a GraphEdge for a belt that already exists in the segment.
    ///
    /// This is the preferred method for the graph-unified model, as it directly
    /// creates a GraphEdge without going through the legacy Edge type.
    pub fn add_graph_edge(&mut self, graph_edge: GraphEdge) {
        let belt_id = graph_edge.belt;
        let edge_idx = self.graph_edges.len();
        if belt_id.idx() >= self.belt_to_graph_edge.len() {
            self.belt_to_graph_edge.resize(belt_id.idx() + 1, NO_EDGE);
        }
        self.belt_to_graph_edge[belt_id.idx()] = edge_idx;
        self.graph_edges.push(graph_edge);
        self.order_dirty = true;
    }

    /// Returns a mutable reference to the belts vector.
    /// Use with caution - prefer add_belt/add_edge for proper bookkeeping.
    pub fn belts_mut(&mut self) -> &mut Vec<Belt> {
        &mut self.belts
    }

    // =========================================================================
    // Entity Counts and Iterators (for rendering)
    // =========================================================================

    /// Returns the number of alive (non-tombstoned) belts.
    pub fn belt_count(&self) -> usize {
        self.belt_sleep_arrays.alive_count()
    }

    /// Returns the number of storages in this segment.
    pub fn storage_count(&self) -> usize {
        self.storages.len()
    }

    /// Returns the number of alive (non-tombstoned) routers.
    pub fn router_count(&self) -> usize {
        self.router_arrays.alive_count()
    }

    /// Returns connection topology info for a router.
    ///
    /// Returns `None` if the router ID is invalid.
    pub fn router_info(&self, router_id: RouterId) -> Option<RouterInfo> {
        self.router_arrays.router_info(router_id)
    }

    /// Returns an iterator over alive (non-tombstoned) belt IDs and references.
    ///
    /// Use this for rendering or querying all active belts in a segment.
    pub fn alive_belts(&self) -> impl Iterator<Item = (BeltId, &Belt)> + '_ {
        self.belts.iter().enumerate().filter_map(|(i, belt)| {
            let generation = self.belt_sleep_arrays.generation(i);
            let id = BeltId::new(i as u32, generation);
            if self.belt_sleep_arrays.is_valid(id) {
                Some((id, belt))
            } else {
                None
            }
        })
    }

    /// Returns this segment's ID.
    pub fn id(&self) -> SegmentId {
        self.id
    }

    /// Sets this segment's ID.
    ///
    /// Used internally by World when inserting a segment with an auto-generated ID.
    pub(crate) fn set_id(&mut self, id: SegmentId) {
        self.id = id;
    }

    /// Returns a reference to the segment-local drone state.
    pub fn drone_state(&self) -> &SegmentDroneState {
        &self.drone_state
    }

    /// Returns a mutable reference to the segment-local drone state.
    pub fn drone_state_mut(&mut self) -> &mut SegmentDroneState {
        &mut self.drone_state
    }

    // =========================================================================
    // Compiled Execution (Mega-Factory Mode)
    // =========================================================================

    /// Returns true if the segment is currently in compiled mode.
    pub fn is_compiled(&self) -> bool {
        self.compiled_state.is_some()
    }

    /// Returns the compiled state if in compiled mode.
    pub fn compiled_state(&self) -> Option<&super::compiled_state::CompiledSegmentState> {
        self.compiled_state.as_ref()
    }

    /// Checks if the segment can be compiled.
    ///
    /// Returns Ok(()) if eligible, or Err with validation errors if not.
    pub fn can_compile(&self) -> Result<(), Vec<super::validation::ValidationError>> {
        let eligibility = super::validation::validate_compilation_eligibility(self);
        if eligibility.is_eligible {
            Ok(())
        } else {
            Err(eligibility.errors)
        }
    }

    /// Compiles the segment for optimized execution.
    ///
    /// When compiled, intermediate factories are skipped while preserving
    /// externally observable behavior. Internal state is frozen.
    ///
    /// Returns Ok(()) on success, or Err with validation errors if compilation fails.
    pub fn compile(&mut self) -> Result<(), Vec<super::validation::ValidationError>> {
        // Already compiled?
        if self.is_compiled() {
            return Ok(());
        }

        // Validate eligibility
        let eligibility = super::validation::validate_compilation_eligibility(self);
        if !eligibility.is_eligible {
            return Err(eligibility.errors);
        }

        // Snapshot factory phases
        let factory_phases = super::validation::snapshot_factory_phases(self);

        // Snapshot router state
        let router_state = super::validation::snapshot_router_state(self);

        // Get current power delivered for phase restoration
        let power_delivered_at_compile = eligibility
            .power_network_id
            .and_then(|id| self.network_power_delivered.get(id.0 as usize).copied())
            .unwrap_or(0);

        // Create compiled state
        let compiled_state = super::compiled_state::CompiledSegmentState {
            power_network_id: eligibility.power_network_id,
            source_factories: eligibility.source_factories,
            exit_factories: eligibility.exit_factories,
            executed_factories: eligibility.executed_factories,
            intermediate_factories: eligibility.intermediate_factories,
            compilation_tick: self.current_tick,
            factory_phases,
            router_state,
            power_delivered_at_compile,
            external_outputs: eligibility.external_outputs,
            external_inputs: eligibility.external_inputs,
        };

        self.compiled_state = Some(compiled_state);
        Ok(())
    }

    /// Decompiles the segment back to interpreted mode.
    ///
    /// Restores factory phases and router state, then wakes all components
    /// for the next tick.
    pub fn decompile(&mut self, reason: super::compiled_state::DecompileReason) {
        let Some(compiled) = self.compiled_state.take() else {
            return;
        };

        tracing::debug!(
            tick = self.current_tick,
            reason = %reason,
            "Decompiling segment"
        );

        // Restore factory phases with power-weighted progression
        let current_power_delivered = compiled
            .power_network_id
            .and_then(|id| self.network_power_delivered.get(id.0 as usize).copied())
            .unwrap_or(0);

        // Calculate elapsed power work since compilation
        let power_delta =
            current_power_delivered.saturating_sub(compiled.power_delivered_at_compile);

        // Restore factory remaining_ticks using power-weighted progression
        for (&fid, &snapshot_remaining) in &compiled.factory_phases {
            // For now, just restore the snapshot value
            // In a full implementation, we'd apply power_delta to calculate actual progress
            self.factory_arrays
                .set_remaining_ticks_in_cycle(fid, snapshot_remaining);

            // Wake factory for next tick
            self.factory_arrays.wake(fid, self.current_tick + 1);
        }

        // Restore router state
        for (&rid, snapshot) in &compiled.router_state {
            if self.router_arrays.is_valid(rid) {
                self.router_arrays.set_rr_indices(
                    rid,
                    snapshot.input_rr_index,
                    snapshot.output_rr_index,
                );
                // Wake router for next tick
                self.router_arrays.wake(rid, self.current_tick + 1);
            }
        }

        // Wake all belts for next tick
        for belt_idx in 0..self.belts.len() {
            self.belt_sleep_arrays
                .wake(BeltId::new(belt_idx as u32, 0), self.current_tick + 1);
        }

        // Mark execution order as potentially dirty since we're resuming interpreted mode
        self.order_dirty = true;

        // Suppress unused variable warning for power_delta
        let _ = power_delta;
    }

    // =========================================================================
    // Station Management (Segment-Local Drone Logistics)
    // =========================================================================

    /// Adds a station to this segment and returns its global ID.
    ///
    /// This method:
    /// 1. Registers a power consumer for the station with segment power buffers
    /// 2. Adds the station to segment-local station arrays
    /// 3. Returns the StationRef for network communication
    pub fn add_station(
        &mut self,
        config: StationConfig,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
        power_network_id: Option<PowerNetworkId>,
    ) -> StationRef {
        // Register station as power consumer using the segment-local index
        let local_idx = self.drone_state.station_arrays().len() as u32;
        let consumer_id = self.power_buffers.add_station_consumer(
            power_network_id,
            config.energy_buffer_capacity,
            SegmentLocalStationId(local_idx),
        );

        // Add to station arrays with segment ID for StationRef construction
        let local =
            self.drone_state
                .add_station(self.id, config, coordinates, network_id, consumer_id);

        StationRef {
            segment: self.id,
            local,
        }
    }

    // =========================================================================
    // Drone Logistics - Wrapper Methods
    // =========================================================================

    /// Processes incoming cargo deliveries from the drone network.
    pub fn drain_incoming_cargo(&mut self) {
        self.drone_state.drain_incoming_cargo(self.id);
    }

    /// Processes cargo pickup notifications from the drone network.
    pub fn drain_incoming_pickups(&mut self) {
        self.drone_state
            .drain_incoming_pickups(self.id, self.current_tick, &self.power_buffers);
    }

    /// Processes drone return notifications.
    pub fn drain_drone_returns(&mut self) {
        self.drone_state.drain_drone_returns(self.id);
    }

    /// Processes incoming dispatch notifications from the network.
    pub fn drain_incoming_dispatches(&mut self) {
        self.drone_state
            .drain_incoming_dispatches(self.id, &mut self.power_buffers);
    }

    /// Generates demand requests for all demanding stations.
    pub fn generate_demand_requests(&mut self) {
        self.drone_state
            .generate_demand_requests(self.id, self.current_tick, &self.power_buffers);
    }

    /// Broadcasts capacity updates for supply slots (periodic, every N ticks).
    pub fn maybe_broadcast_capacity_updates(&mut self) {
        self.drone_state.maybe_broadcast_capacity_updates(
            self.id,
            self.current_tick,
            &self.power_buffers,
        );
    }

    /// Runs this segment for a single tick using batched execution.
    ///
    /// Execution order:
    /// 1. Check if segment should run (O(1) skip check)
    /// 2. Recompute execution order if topology changed
    /// 3. Advance global tick counter
    /// 4. Process deferred wake events → set is_awake in SoA
    /// 5. Process pending wake events → set is_awake in SoA
    /// 6. Process factory timed wakes (drain_due_into populates sync bitmaps)
    /// 7. Execute components in topological layers with batching
    ///
    /// The `networks` parameter allows power-generating factories to report
    /// online/offline transitions atomically during execution.
    ///
    /// **Sync bitmaps are additive** — `run()` only sets bits on the
    /// `sync_executed_*` and `sync_satisfaction_changed` bitmaps.
    /// Callers must call [`prepare_sync_bitmaps()`] before `run()` to clear
    /// and resize all bitmaps. `World::run()` does this automatically.
    ///
    /// After `run()` returns, per-tick sync bitmaps are available for consumers:
    /// - [`executed_factories_bitmap()`] — factories that ran this tick
    /// - [`executed_belts_bitmap()`] — belts that ran this tick
    /// - [`executed_routers_bitmap()`] — routers that ran this tick
    /// - [`satisfaction_changed_bitmap()`] — factories with power satisfaction changes
    pub fn run(
        &mut self,
        networks: &[&PowerNetwork],
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        let _span = trace_span!("segment_run", segment_id = self.id.idx()).entered();

        if self.compiled_state.is_some() {
            // Run in compiled mode
            match self.run_compiled(networks, slot_limit_registry) {
                Ok(()) => {}
                Err(reason) => {
                    // Need to decompile
                    self.decompile(reason);
                    // Continue with interpreted execution for this tick
                    self.run_interpreted(networks, stack_size_config, slot_limit_registry);
                }
            }
        } else {
            // Run in interpreted mode
            self.run_interpreted(networks, stack_size_config, slot_limit_registry);
        }

        self.sanity_check(slot_limit_registry);
    }

    /// Compiled execution mode (optimized steady-state).
    ///
    /// In compiled mode, only executed factories run (sources, exits, power generators).
    /// Intermediate factories and routers are skipped; their state is frozen.
    ///
    /// External I/O is processed directly with storage (bypassing belts).
    ///
    /// Sets bits on `sync_executed_factories` for executed factories.
    /// Returns `Ok(())` on success, `Err(reason)` if decompilation is needed.
    fn run_compiled(
        &mut self,
        networks: &[&PowerNetwork],
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> Result<(), super::compiled_state::DecompileReason> {
        let _phase = tracing::trace_span!("run_compiled").entered();

        let compiled = match self.compiled_state.as_ref() {
            Some(c) => c,
            None => return Ok(()),
        };

        // 1. Advance global tick counter + clear transient state
        self.current_tick = self.current_tick.wrapping_add(1);
        self.fluid_reports.clear();

        // 2. Check power satisfaction
        let satisfaction = if let Some(network_id) = compiled.power_network_id {
            let sat = self
                .network_satisfactions
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);

            if sat == 0 {
                return Err(super::compiled_state::DecompileReason::NoPower);
            }
            sat
        } else {
            1024 // Full satisfaction if no power network
        };

        // Clone data needed for execution to avoid borrow issues
        let executed_factories: Vec<FactoryId> = compiled.executed_factories.clone();
        let external_outputs = compiled.external_outputs.clone();

        // Suppress unused variable warnings (networks used for power_delivered in future)
        let _ = networks;

        // 3. Execute each factory using power-scaled progression
        for &fid in &executed_factories {
            // Decrement remaining ticks (power scaling applied via satisfaction)
            let remaining = self.factory_arrays.remaining_ticks_in_cycle(fid);
            let ticks_to_advance = if satisfaction >= 1024 {
                1 // Full power or more
            } else if satisfaction > 0 {
                // Partial power - advance proportionally (may be 0 for low satisfaction)
                satisfaction / 1024
            } else {
                0
            };

            if remaining > 0 {
                let new_remaining =
                    (remaining as u64).saturating_sub(ticks_to_advance.max(1)) as Ticks;
                self.factory_arrays
                    .set_remaining_ticks_in_cycle(fid, new_remaining);
            }

            // Check if factory completed a cycle
            let remaining = self.factory_arrays.remaining_ticks_in_cycle(fid);
            if remaining == 0 {
                // Factory completed - emit outputs directly to storage
                if let Some(outputs) = external_outputs.get(&fid) {
                    for output in outputs {
                        // Deposit items directly to storage using push()
                        // push() returns overflow count (items that didn't fit)
                        let storage = &mut self.storages[output.storage.idx()];
                        let config = slot_limit_registry.get(storage.slot_limit_config_id());
                        let overflow = storage.push(output.item_type, output.quantity, config);
                        if overflow > 0 {
                            // Storage is full - decompile to allow proper backpressure handling
                            return Err(super::compiled_state::DecompileReason::StorageOverflow {
                                factory: fid,
                                storage: output.storage,
                                item_type: output.item_type,
                            });
                        }
                    }
                }

                // Start new cycle
                let ticks_per_cycle = self.factory_arrays.ticks_per_cycle(fid) as Ticks;
                self.factory_arrays
                    .set_remaining_ticks_in_cycle(fid, ticks_per_cycle);
            }
        }

        // Set bits on sync bitmap for executed factories
        for &fid in &executed_factories {
            self.sync_executed_factories.set(fid.idx());
        }

        // In compiled mode, only factories are executed (no belts/routers).
        // satisfaction_changed is populated by World::run() after segment execution.
        Ok(())
    }

    /// Interpreted execution mode (per-tick component execution).
    ///
    /// This is the original run() implementation, used when the segment
    /// is not compiled or has been decompiled.
    ///
    /// Populates `sync_executed_*` bitmaps for client cache sync.
    fn run_interpreted(
        &mut self,
        networks: &[&PowerNetwork],
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        let _phase = tracing::trace_span!("run_interpreted").entered();
        // 1. Check if segment should run
        // (Skip this check for now - always run to maintain backward compatibility)

        // 2. Recompute execution order if topology changed
        if self.order_dirty {
            self.recompute_execution_order();
        }

        // 3. Advance global tick counter + clear transient state
        self.current_tick = self.current_tick.wrapping_add(1);
        self.fluid_reports.clear();

        // 4. Collect components due to run this tick (sets bits on sync bitmaps)
        //    Work set is fixed at tick start - no mid-tick additions
        self.process_factory_timed_wakes();
        self.process_belt_timed_wakes();
        self.process_router_timed_wakes();

        // Track belt timed wakes for SIMD viability analysis
        self.batch_metrics.belts_timed_wakes += self.sync_executed_belts.count_ones() as u64;

        // 5. Execute components using batched execution
        //    run_batched reads sync_executed_* bitmaps for due-set membership
        self.run_batched(networks, stack_size_config, slot_limit_registry);
    }

    /// Verifies all internal invariants of the segment, panicking when something is inconsistent.
    ///
    /// Delegates to per-component sanity checks and validates cross-cutting structural consistency.
    /// This is only compiled when the `sanity-check` feature is enabled.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self, slot_limit_registry: &SlotLimitConfigRegistry) {
        // === Component-level checks ===

        // 1. All alive belts
        for (_id, belt) in self.alive_belts() {
            belt.sanity_check();
        }

        // 2. All storages
        for storage in &self.storages {
            let config = slot_limit_registry.get(storage.slot_limit_config_id());
            storage.sanity_check(config);
        }

        // 3. Connection buffer pool
        self.connection_buffers.sanity_check(slot_limit_registry);

        // 4. Factory arrays
        self.factory_arrays.sanity_check();

        // 4b. Fluid buffer arrays
        self.fluid_buffers.sanity_check();

        // 5. Router arrays (needs connection_buffers for buffer ID validation)
        self.router_arrays.sanity_check(&self.connection_buffers);

        // === Cross-cutting structural consistency ===

        // 6. Belt sleep arrays length matches belts
        debug_assert_eq!(
            self.belts.len(),
            self.belt_sleep_arrays.len(),
            "belts.len()={} != belt_sleep_arrays.len()={}",
            self.belts.len(),
            self.belt_sleep_arrays.len()
        );

        // 7. Belt-to-graph-edge index length matches belts
        debug_assert_eq!(
            self.belt_to_graph_edge.len(),
            self.belts.len(),
            "belt_to_graph_edge.len()={} != belts.len()={}",
            self.belt_to_graph_edge.len(),
            self.belts.len()
        );

        // 8. Graph edges reference valid belt indices
        for (edge_idx, edge) in self.graph_edges.iter().enumerate() {
            debug_assert!(
                edge.belt.idx() < self.belts.len(),
                "graph_edge[{}].belt index {} out of bounds (belts.len()={})",
                edge_idx,
                edge.belt.idx(),
                self.belts.len()
            );
        }

        // 9. Belt endpoint cache sizes match
        debug_assert!(
            self.belt_has_input_cache.len() >= self.belts.len(),
            "belt_has_input_cache.len()={} < belts.len()={}",
            self.belt_has_input_cache.len(),
            self.belts.len()
        );
        debug_assert!(
            self.belt_has_output_cache.len() >= self.belts.len(),
            "belt_has_output_cache.len()={} < belts.len()={}",
            self.belt_has_output_cache.len(),
            self.belts.len()
        );
        debug_assert_eq!(
            self.belt_io_topology_cache.len(),
            self.belts.len(),
            "belt_io_topology_cache.len()={} != belts.len()={}",
            self.belt_io_topology_cache.len(),
            self.belts.len()
        );
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self, _slot_limit_registry: &SlotLimitConfigRegistry) {}

    /// Wakes a graph node for a specific tick.
    ///
    /// Dispatches to the appropriate SoA arrays based on node type.
    fn wake_graph_node(&mut self, node: GraphNode, tick: Ticks) {
        match node {
            GraphNode::Factory(fid) => self.factory_arrays.wake(fid, tick),
            GraphNode::Storage(_) => {
                // Storages are passive - no wake state needed
            }
            GraphNode::Router(rid) => self.router_arrays.wake(rid, tick),
            GraphNode::StationSlot(_, _) => {
                // Station slots wake is handled separately
            }
        }
    }

    /// Wakes belt neighbors of a storage based on transition flags.
    ///
    /// Checks the storage's `became_non_empty` / `became_non_full` transition flags,
    /// clears them, and wakes the appropriate neighboring belts for the next tick.
    /// Used by both batch and scalar execution paths.
    pub(super) fn wake_storage_neighbors(&mut self, storage_id: StorageId, current_tick: Ticks) {
        let storage = &mut self.storages[storage_id.idx()];
        let wake_downstream = storage.became_non_empty();
        let wake_upstream = storage.became_non_full();
        storage.clear_transition_flags();

        if !wake_downstream && !wake_upstream {
            return;
        }

        let sid_idx = storage_id.idx();
        let next_tick = current_tick + 1;

        if wake_downstream
            && let Some(downstream_belts) = self.storage_to_downstream_belts.get(sid_idx)
        {
            for &belt_id in downstream_belts {
                // Skip waking full belts - they can't pull anything anyway
                if let Some(belt) = self.belts.get(belt_id.idx())
                    && belt.is_full()
                {
                    continue;
                }
                self.belt_sleep_arrays.wake(belt_id, next_tick);
                self.batch_metrics.belts_event_wakes += 1;
            }
        }

        if wake_upstream && let Some(upstream_belts) = self.storage_to_upstream_belts.get(sid_idx) {
            for &belt_id in upstream_belts {
                self.belt_sleep_arrays.wake(belt_id, next_tick);
                self.batch_metrics.belts_event_wakes += 1;
            }
        }
    }

    /// Wakes a station (marks as awake for current tick).
    ///
    /// Note: Station arrays still use the is_awake model (not yet migrated to wake_at_tick).
    pub fn wake_station(&mut self, station_id: SegmentLocalStationId) {
        self.drone_state.station_arrays_mut().wake(station_id);
    }

    /// Sets the coordinates for a station in this segment.
    pub fn set_station_coords(&mut self, station_id: SegmentLocalStationId, coords: Coordinates) {
        self.drone_state
            .station_arrays_mut()
            .set_coordinates(station_id, coords);
    }

    /// Gets the coordinates of a station in this segment.
    ///
    /// Returns None if the station does not exist.
    pub fn station_coords(&self, station_id: SegmentLocalStationId) -> Option<Coordinates> {
        if (station_id.0 as usize) < self.drone_state.station_arrays().len() {
            Some(self.drone_state.station_arrays().coordinates(station_id))
        } else {
            None
        }
    }

    /// Clears and resizes all per-tick sync bitmaps to match current entity counts.
    ///
    /// Must be called at the start of each tick, before the power phase sets
    /// bits on `sync_satisfaction_changed` and before `run()` populates the
    /// executed bitmaps. Handles entities added via mutation since the last tick.
    pub fn prepare_sync_bitmaps(&mut self) {
        self.sync_executed_factories
            .clear_and_resize(self.factory_arrays.len());
        self.sync_executed_belts
            .clear_and_resize(self.belt_sleep_arrays.len());
        self.sync_executed_routers
            .clear_and_resize(self.router_arrays.len());
        self.sync_satisfaction_changed
            .clear_and_resize(self.factory_arrays.len());
    }

    /// Called by World during the power phase before segment execution.
    pub fn wake_and_collect_power_changed(
        &mut self,
        networks_to_wake: &HashSet<PowerNetworkId>,
        networks_changed: &HashSet<PowerNetworkId>,
    ) {
        let next_tick = self.current_tick + 1;

        for i in 0..self.factory_arrays.len() {
            let fid = FactoryId::new(i as u32, 0);
            let Some(config) = self.factory_arrays.config(fid) else {
                continue;
            };
            let Some(network_id) = config.network_id else {
                continue;
            };
            let is_consumer = config.power_role.is_consumer();
            let should_wake = networks_to_wake.contains(&network_id);
            let changed = is_consumer && networks_changed.contains(&network_id);
            // Drop config borrow before mutable wake call
            if should_wake {
                self.factory_arrays.wake(fid, next_tick);
            }
            if changed {
                self.sync_satisfaction_changed.set(i);
            }
        }
    }

    /// Wakes factories with active fluid wake thresholds on a given network.
    ///
    /// Called by World when a fluid network's satisfaction increases. Only
    /// factories that previously set a threshold (because they were blocked
    /// on fluid input/output) are woken — others are unaffected.
    pub fn targeted_fluid_wake(&mut self, network_id: FluidNetworkId) {
        use factory_types::FluidConsumerId;
        use factory_types::FluidProducerId;

        let next_tick = self.current_tick + 1;

        // Wake consumer-blocked factories whose threshold is on this network.
        // We check threshold *existence* only, not level vs threshold, because
        // consumer levels aren't up-to-date until flush_consumers() runs inside
        // the factory execution path. The threshold here acts as a "subscription"
        // marker — the factory will flush, re-check levels, and re-set thresholds
        // if still starved.
        for i in 0..self.fluid_buffers.consumer_count() {
            let cid = FluidConsumerId(i as u32);
            if self.fluid_buffers.consumer_network_id(cid) == Some(network_id)
                && self.fluid_buffers.consumer_has_wake_threshold(cid)
                && let Some(owner) = self.fluid_buffers.factory_for_consumer(cid)
            {
                self.factory_arrays.wake(owner, next_tick);
            }
        }

        // Wake producer-blocked factories whose threshold is on this network
        for i in 0..self.fluid_buffers.producer_count() {
            let pid = FluidProducerId(i as u32);
            if self.fluid_buffers.producer_network_id(pid) == Some(network_id)
                && self.fluid_buffers.producer_has_wake_threshold(pid)
                && let Some(owner) = self.fluid_buffers.producer_owner(pid)
            {
                self.factory_arrays.wake(owner, next_tick);
            }
        }
    }

    /// Process factory timed wakes into the sync bitmap.
    ///
    /// Sets bits in `sync_executed_factories` for factories with
    /// `wake_at_tick <= current_tick`. Uses bitmap-accelerated scan.
    pub(super) fn process_factory_timed_wakes(&mut self) {
        let _span = trace_span!("process_factory_timed_wakes").entered();
        let current_tick = self.current_tick;
        self.factory_arrays
            .drain_due_into(current_tick, &mut self.sync_executed_factories);
    }

    /// Process belt timed wakes into the sync bitmap.
    ///
    /// Sets bits in `sync_executed_belts` for belts with
    /// `wake_at_tick <= current_tick`. Uses bitmap-accelerated scan.
    pub(super) fn process_belt_timed_wakes(&mut self) {
        let _span = trace_span!("process_belt_timed_wakes").entered();
        let current_tick = self.current_tick;
        self.belt_sleep_arrays
            .drain_due_into(current_tick, &mut self.sync_executed_belts);
    }

    /// Process router timed wakes into the sync bitmap.
    ///
    /// Sets bits in `sync_executed_routers` for routers with
    /// `wake_at_tick <= current_tick`. Uses bitmap-accelerated scan.
    pub(super) fn process_router_timed_wakes(&mut self) {
        let _span = trace_span!("process_router_timed_wakes").entered();
        let current_tick = self.current_tick;
        self.router_arrays
            .drain_due_into(current_tick, &mut self.sync_executed_routers);
    }

    /// Returns a reference to the segment's power buffers.
    pub fn power_buffers(&self) -> &StationPowerBuffers {
        &self.power_buffers
    }

    /// Returns a mutable reference to the segment's power buffers.
    pub fn power_buffers_mut(&mut self) -> &mut StationPowerBuffers {
        &mut self.power_buffers
    }

    /// Sets the network satisfaction ratios for this segment.
    ///
    /// Called by World before each run() to cache satisfaction values.
    /// Index corresponds to PowerNetworkId.
    pub fn set_network_satisfactions(&mut self, satisfactions: &[u64]) {
        self.network_satisfactions.clear();
        self.network_satisfactions.extend_from_slice(satisfactions);
    }

    /// Returns the satisfaction ratio for a factory's power network.
    ///
    /// Power satisfaction is determined by `PowerRole`:
    /// - `PowerRole::consumer(watts)` with `network_id: Some(id)` → lookup network satisfaction
    /// - `PowerRole::consumer(watts)` with `network_id: None` → 0 (NoPower - no network attached)
    /// - `PowerRole::producer(watts)` or `PowerRole::None` → POWER_SCALE (100%, power-independent)
    ///
    /// Returns 0 if the factory's network doesn't exist (invalid state).
    pub fn factory_satisfaction(&self, factory_id: FactoryId) -> u64 {
        use crate::power::POWER_SCALE;

        if let Some(config) = self.factory_arrays.config(factory_id)
            && config.power_role.is_consumer()
        {
            // Consumer factory - must have a network to get power
            if let Some(network_id) = config.network_id {
                return self
                    .network_satisfactions
                    .get(network_id.0 as usize)
                    .copied()
                    .unwrap_or(0); // Non-existent network = 0% satisfaction
            } else {
                return 0; // Consumer with no network = NoPower
            }
        }
        POWER_SCALE // Not a consumer (None or Producer) = 100% satisfied
    }

    /// Returns the minimum fluid satisfaction across all fluid inputs for a factory.
    ///
    /// Returns `FLUID_SCALE` (1024) if the factory has no fluid inputs.
    /// Returns 0 if any fluid input has no network assigned.
    pub fn factory_fluid_satisfaction(&self, factory_id: FactoryId) -> u64 {
        use crate::fluid::FLUID_SCALE;

        let Some(config) = self.factory_arrays.config(factory_id) else {
            return FLUID_SCALE;
        };
        if config.fluid_inputs.is_empty() {
            return FLUID_SCALE;
        }

        config
            .fluid_inputs
            .iter()
            .map(|req| {
                if let Some(network_id) = req.network_id {
                    self.fluid_satisfactions
                        .get(network_id.0 as usize)
                        .copied()
                        .unwrap_or(0)
                } else {
                    0 // No network = no fluid
                }
            })
            .min()
            .unwrap_or(FLUID_SCALE)
    }

    /// Returns consumer factory IDs that are on any of the given power networks.
    ///
    /// Used to find factories that need cache sync when network satisfaction changes.
    pub fn consumer_factories_on_networks(&self, networks: &[PowerNetworkId]) -> Vec<FactoryId> {
        if networks.is_empty() {
            return Vec::new();
        }
        let network_set: HashSet<PowerNetworkId> = networks.iter().copied().collect();
        let mut result = Vec::new();
        for i in 0..self.factory_arrays.len() {
            let fid = FactoryId::new(i as u32, 0);
            if let Some(config) = self.factory_arrays.config(fid)
                && config.power_role.is_consumer()
                && config
                    .network_id
                    .is_some_and(|id| network_set.contains(&id))
            {
                result.push(fid);
            }
        }
        result
    }

    /// Sets the network power_delivered values for this segment.
    ///
    /// Called by World before each run() to cache power accounting values.
    /// Index corresponds to PowerNetworkId.
    pub fn set_network_power_delivered(&mut self, power_delivered: &[u64]) {
        self.network_power_delivered.clear();
        self.network_power_delivered
            .extend_from_slice(power_delivered);
        self.network_power_delivered_set_by_world = true;
    }

    /// Returns a reference to the segment's fluid buffer arrays.
    pub fn fluid_buffers(&self) -> &FluidBufferArrays {
        &self.fluid_buffers
    }

    /// Returns a mutable reference to the segment's fluid buffer arrays.
    pub fn fluid_buffers_mut(&mut self) -> &mut FluidBufferArrays {
        &mut self.fluid_buffers
    }

    /// Sets the fluid satisfaction ratios for all fluid networks.
    /// Called by World before segment execution.
    pub fn set_fluid_satisfactions(&mut self, satisfactions: &[u64]) {
        self.fluid_satisfactions.clear();
        self.fluid_satisfactions.extend_from_slice(satisfactions);
    }

    /// Sets the cumulative fluid delivered for all fluid networks.
    /// Called by World before segment execution.
    pub fn set_fluid_delivered(&mut self, delivered: &[u64]) {
        self.fluid_delivered.clear();
        self.fluid_delivered.extend_from_slice(delivered);
        self.fluid_delivered_set_by_world = true;
    }

    /// Sets the per-network pool drain rates (in FLUID_SCALE units).
    /// Called by World before segment execution.
    pub fn set_fluid_pool_drain_rates(&mut self, rates: &[u64]) {
        self.fluid_pool_drain_rates.clear();
        self.fluid_pool_drain_rates.extend_from_slice(rates);
    }

    /// Returns accumulated fluid network reports from batch execution.
    ///
    /// Reports are cleared at the start of the next `run()` call, preserving
    /// the Vec's heap allocation across ticks.
    pub fn fluid_reports(&self) -> &[FluidReport] {
        &self.fluid_reports
    }

    /// Accumulates per-network producer level totals into the caller's array.
    ///
    /// Delegates to `FluidBufferArrays::sum_producer_levels_by_network`.
    pub(crate) fn sum_producer_levels_by_network(&self, totals: &mut [u64]) {
        self.fluid_buffers.sum_producer_levels_by_network(totals);
    }

    /// Applies proportional producer buffer deductions and inline wake checks.
    ///
    /// Uses disjoint field borrows to access `fluid_buffers` (for deduction)
    /// and `factory_arrays` (for waking) simultaneously without conflict.
    pub(crate) fn apply_proportional_producer_drain(
        &mut self,
        remaining_accepted: &mut [u64],
        remaining_total: &mut [u64],
    ) {
        let next_tick = self.current_tick + 1;
        let fluid_buffers = &mut self.fluid_buffers;
        let factory_arrays = &mut self.factory_arrays;

        fluid_buffers.apply_proportional_drain(remaining_accepted, remaining_total, |fid| {
            factory_arrays.wake(fid, next_tick);
        });
    }

    /// Returns the cumulative power delivered for a factory's power network.
    ///
    /// Returns 0 if the factory has no power requirement.
    pub fn factory_power_delivered(&self, factory_id: FactoryId) -> u64 {
        if let Some(config) = self.factory_arrays.config(factory_id)
            && let Some(network_id) = config.network_id
        {
            return self
                .network_power_delivered
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
        }
        0 // No power requirement = no power tracking
    }

    /// Returns the power network ID for a factory, if it uses power.
    ///
    /// Convenience method for navigating from factory to its power network.
    /// Returns `None` if:
    /// - Factory ID is invalid
    /// - Factory has no power requirement (unpowered factory)
    pub fn factory_power_network(&self, factory_id: FactoryId) -> Option<PowerNetworkId> {
        self.factory_arrays
            .config(factory_id)
            .and_then(|c| c.network_id)
    }

    /// Returns per-buffer information for a factory's input and output connections.
    ///
    /// Each slot includes the buffer ID, item filter, current contents, and capacity.
    /// Buffer ordering matches recipe slot ordering.
    ///
    /// Returns `None` if the factory doesn't exist.
    pub fn factory_buffer_info(&self, factory_id: FactoryId) -> Option<FactoryBufferInfo> {
        self.factory_arrays
            .buffer_info(factory_id, &self.connection_buffers)
    }

    /// Returns [`BufferSlotInfo`] for a single connection buffer by its raw ID.
    ///
    /// Works for both input and output item buffers. Returns `None` for
    /// invalid IDs or stack buffers (which belong to routers, not factories).
    pub fn buffer_slot_info(&self, buffer_id: ConnectionBufferId) -> Option<BufferSlotInfo> {
        self.connection_buffers.get(buffer_id)?.item_slot_info()
    }

    /// Returns per-buffer fluid information for a factory's fluid inputs and outputs.
    ///
    /// Each slot includes the fluid type, current level, capacity, volume per cycle,
    /// and network connection. Buffer ordering matches recipe slot ordering.
    ///
    /// Returns `None` if the factory doesn't exist.
    pub fn factory_fluid_buffer_info(
        &self,
        factory_id: FactoryId,
    ) -> Option<FactoryFluidBufferInfo> {
        self.factory_arrays
            .fluid_buffer_info(factory_id, &self.fluid_buffers)
    }

    /// Returns the fluid network satisfaction ratio for a given network.
    ///
    /// Returns a value in `0..=1024` where 1024 means 100% satisfied.
    /// Returns 0 if the network ID is out of range.
    pub fn fluid_network_satisfaction(&self, network_id: FluidNetworkId) -> u64 {
        self.fluid_satisfactions
            .get(network_id.0 as usize)
            .copied()
            .unwrap_or(0)
    }

    /// Returns the current status of a factory.
    ///
    /// Useful for diagnostics and UI display to show what a factory is doing.
    /// Returns `None` if the factory ID is invalid.
    pub fn factory_status(&self, factory_id: FactoryId) -> Option<FactoryStatus> {
        if !self.factory_arrays.is_valid(factory_id) {
            return None;
        }

        // Check no-recipe first - factory is completely idle
        if let Some(config) = self.factory_arrays.config(factory_id)
            && config.is_no_recipe()
        {
            return Some(FactoryStatus::NoRecipe);
        }

        // Check power first
        let satisfaction = self.factory_satisfaction(factory_id);
        if satisfaction == 0 {
            return Some(FactoryStatus::NoPower);
        }

        // Check mid-cycle
        let remaining = self.factory_arrays.remaining_ticks_in_cycle(factory_id);
        if remaining > 0 {
            return Some(FactoryStatus::InCycle);
        }

        // Check I/O using existing classification logic
        if !self
            .factory_arrays
            .can_start_cycle_from_config(factory_id, &self.connection_buffers)
        {
            // Determine if input or output is the issue
            let output_bufs: Vec<_> = self
                .factory_arrays
                .output_buffer_ids(factory_id)
                .iter()
                .filter_map(|&id| self.connection_buffers.get(id)?.as_output_item())
                .collect();
            let outputs_full = !output_bufs.is_empty()
                && output_bufs.iter().all(|buf| {
                    buf.item_limit() > 0 && buf.buffered_item_count() >= buf.item_limit()
                });
            if outputs_full {
                return Some(FactoryStatus::OutputsFull);
            }
            return Some(FactoryStatus::WaitingForInputs);
        }

        Some(FactoryStatus::Ready)
    }

    /// Returns a reference to the segment's factory arrays (SoA execution state).
    pub fn factory_arrays(&self) -> &FactoryArrays {
        &self.factory_arrays
    }

    /// Returns a mutable reference to the segment's factory arrays.
    pub fn factory_arrays_mut(&mut self) -> &mut FactoryArrays {
        &mut self.factory_arrays
    }

    /// Adds a factory with pre-allocated buffers based on recipe requirements.
    ///
    /// Factories own their internal buffers. This method allocates input buffers
    /// based on `input_requirements.len()` and output buffers based on
    /// `output_products.len()` in the config.
    ///
    /// # Arguments
    /// * `config` - Factory configuration (inputs, outputs, power)
    /// * `ticks_per_cycle` - Duration of one production cycle
    /// * `buffer_config` - Buffer capacity settings
    ///
    /// # Returns
    /// The `FactoryId` of the newly created factory.
    pub fn add_factory_with_buffers(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: u16,
        buffer_config: FactoryBufferConfig,
        slot_limit_config: &SlotLimitConfig,
    ) -> FactoryId {
        self.factory_arrays.add_with_buffers(
            config,
            ticks_per_cycle,
            buffer_config,
            slot_limit_config,
            &mut self.connection_buffers,
        )
    }

    /// Resizes factory buffers to the target counts.
    ///
    /// Independent of recipe. Removes buffers from the tail when shrinking
    /// (displacing items), appends new buffers when growing.
    ///
    /// # Errors
    /// Returns `RecipeChangeError::InvalidFactory` if the factory ID is invalid.
    pub fn resize_factory_buffers(
        &mut self,
        id: FactoryId,
        target_inputs: usize,
        target_outputs: usize,
        slot_limit_config: &SlotLimitConfig,
        buffer_params: BufferParams,
    ) -> Result<BufferResizeResult, RecipeChangeError> {
        self.factory_arrays.resize_buffers(
            id,
            target_inputs,
            target_outputs,
            &mut self.connection_buffers,
            slot_limit_config,
            buffer_params,
        )
    }

    /// Resizes a factory's fluid consumer and producer buffers.
    ///
    /// Mirrors `resize_factory_buffers` for fluid buffers. Independent of recipe.
    ///
    /// # Errors
    /// Returns `RecipeChangeError::InvalidFactory` if the factory ID is invalid.
    pub fn resize_fluid_buffers(
        &mut self,
        id: FactoryId,
        target_consumers: usize,
        target_producers: usize,
        consumer_capacity: CompactFluidVolume,
        producer_capacity: CompactFluidVolume,
    ) -> Result<FluidBufferResizeResult, RecipeChangeError> {
        self.factory_arrays.resize_fluid_buffers(
            id,
            target_consumers,
            target_producers,
            &mut self.fluid_buffers,
            consumer_capacity,
            producer_capacity,
        )
    }

    /// Sets or changes the recipe on a factory.
    ///
    /// Requires that the factory already has enough input/output buffers and
    /// fluid consumer/producer buffers (via `resize_factory_buffers` /
    /// `resize_fluid_buffers` or factory creation). Updates buffer filters,
    /// fluid buffer properties, and rebuilds fluid config.
    ///
    /// # Errors
    /// - `InvalidFactory` if the factory ID is invalid
    /// - `InsufficientInputBuffers` if not enough input buffers
    /// - `InsufficientOutputBuffers` if not enough output buffers
    /// - `InsufficientFluidConsumerBuffers` if not enough fluid consumer buffers
    /// - `InsufficientFluidProducerBuffers` if not enough fluid producer buffers
    pub fn set_factory_recipe(
        &mut self,
        id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: u16,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> Result<SetRecipeResult, RecipeChangeError> {
        let slot_limit_config =
            slot_limit_registry.get(self.factory_arrays.slot_limit_config_id(id));
        let result = self.factory_arrays.set_recipe(
            id,
            recipe,
            ticks_per_cycle,
            &mut self.connection_buffers,
            slot_limit_config,
            &mut self.fluid_buffers,
            &self.fluid_delivered,
            self.current_tick,
        )?;
        // Wake upstream belts feeding the factory's input buffers.
        // The recipe change updates buffer filters, so belts that were
        // sleeping due to filter rejection may now be able to drain.
        let input_ids: Vec<ConnectionBufferId> = self.factory_arrays.input_buffer_ids(id).to_vec();
        if !input_ids.is_empty() {
            self.wake_belts_feeding_buffers(&input_ids);
        }
        Ok(result)
    }

    /// Clears a factory's recipe, returning it to the no-recipe (idle) state.
    ///
    /// Sets all factory buffers to reject-all and returns any displaced items.
    /// Buffers themselves are preserved. Use `resize_factory_buffers` separately
    /// to remove them.
    ///
    /// # Errors
    /// - `InvalidFactory` if the factory ID is invalid
    /// - `NoRecipeToChange` if the factory has no recipe
    pub fn clear_factory_recipe(
        &mut self,
        id: FactoryId,
    ) -> Result<Vec<DisplacedStack>, RecipeChangeError> {
        // Collect buffer IDs before clearing (recipe is still available)
        let input_ids: Vec<_> = self.factory_arrays.input_buffer_ids(id).to_vec();
        let output_ids: Vec<_> = self.factory_arrays.output_buffer_ids(id).to_vec();

        self.factory_arrays.clear_recipe(id)?;

        // Set all buffers to reject-all and collect displaced items
        let mut displaced = Vec::new();
        for &buf_id in input_ids.iter().chain(output_ids.iter()) {
            if let Some(buf) = self.connection_buffers.get_mut(buf_id)
                && let Some(stack) = buf.set_reject_all()
            {
                displaced.push(DisplacedStack {
                    item_type: stack.item_type,
                    count: stack.item_count,
                    buffer_id: buf_id,
                });
            }
        }

        // Wake upstream belts so they observe the filter change
        if !input_ids.is_empty() {
            self.wake_belts_feeding_buffers(&input_ids);
        }

        // clear_recipe sets wake_at_tick = TICK_NEVER. Wake the factory once
        // so it appears in the executed bitmap on the next tick and caches sync.
        // The execution loop skips NoRecipe factories (batch_exec.rs:605),
        // so this is a no-op beyond the cache sync.
        self.factory_arrays.wake(id, self.current_tick + 1);
        Ok(displaced)
    }

    /// Wakes belts whose output endpoint feeds into any of the given buffers.
    ///
    /// Used when buffer filters change (via `set_factory_recipe` or `clear_factory_recipe`)
    /// to unblock belts that were sleeping due to filter rejection.
    fn wake_belts_feeding_buffers(&mut self, buffer_ids: &[ConnectionBufferId]) {
        let next_tick = self.current_tick + 1;
        for edge in &self.graph_edges {
            if let Some(ref to) = edge.to
                && let BufferRef::Buffer(buf_id) = to.buffer
                && buffer_ids.contains(&buf_id)
            {
                self.belt_sleep_arrays.wake(edge.belt, next_tick);
            }
        }
    }

    /// Returns a reference to the segment's belt sleep arrays (SoA execution state).
    pub fn belt_sleep_arrays(&self) -> &BeltSleepArrays {
        &self.belt_sleep_arrays
    }

    /// Returns a mutable reference to the segment's belt sleep arrays.
    pub fn belt_sleep_arrays_mut(&mut self) -> &mut BeltSleepArrays {
        &mut self.belt_sleep_arrays
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    // === Per-Tick Sync Bitmap Accessors ===

    /// Returns the bitmap of factories that executed this tick.
    ///
    /// Populated by `run()`. Use `iter_set_bits()` to iterate executed indices.
    /// Reconstruct generational IDs via `factory_arrays().generations()[idx]`.
    pub fn executed_factories_bitmap(&self) -> &PackedBitmap {
        &self.sync_executed_factories
    }

    /// Returns the bitmap of belts that executed this tick.
    pub fn executed_belts_bitmap(&self) -> &PackedBitmap {
        &self.sync_executed_belts
    }

    /// Returns the bitmap of routers that executed this tick.
    pub fn executed_routers_bitmap(&self) -> &PackedBitmap {
        &self.sync_executed_routers
    }

    /// Returns the bitmap of factories whose power satisfaction changed this tick.
    ///
    /// Set by the World power phase before `run()`. May overlap with
    /// `executed_factories_bitmap()`.
    pub fn satisfaction_changed_bitmap(&self) -> &PackedBitmap {
        &self.sync_satisfaction_changed
    }

    /// Sets the current tick. Used for deserialization.
    pub fn set_current_tick(&mut self, tick: Ticks) {
        self.current_tick = tick;
        // Sleep states are now serialized/deserialized, so components preserve their
        // exact state from serialization and will behave identically.
    }

    /// Check if belt has an input source (node outputs to belt).
    #[inline]
    pub fn belt_has_input(&self, belt_id: BeltId) -> bool {
        self.belt_has_input_cache.get(belt_id.idx())
    }

    /// Check if belt has an output sink (belt outputs to node).
    #[inline]
    pub fn belt_has_output(&self, belt_id: BeltId) -> bool {
        self.belt_has_output_cache.get(belt_id.idx())
    }

    /// Rebuild belt topology-derived execution caches from graph edges.
    /// Called after topology changes (in `recompute_execution_order`).
    fn rebuild_belt_topology_caches(&mut self) {
        let len = self.belts.len();
        self.belt_has_input_cache.clear_and_resize(len);
        self.belt_has_output_cache.clear_and_resize(len);
        self.belt_io_topology_cache.clear();
        self.belt_io_topology_cache
            .resize(len, BeltIoTopologyCacheEntry::default());

        for ge in &self.graph_edges {
            let idx = ge.belt.idx();
            if idx >= len {
                continue;
            }
            if ge.from.as_ref().is_some_and(|f| f.kind().is_output()) {
                self.belt_has_input_cache.set(idx);
            }
            if ge.to.as_ref().is_some_and(|t| t.kind().is_input()) {
                self.belt_has_output_cache.set(idx);
            }

            let entry = &mut self.belt_io_topology_cache[idx];
            entry.from_buffer = ge.from_buffer();
            entry.to_buffer = ge.to_buffer();
            entry.wake_on_transfer = ge
                .to
                .as_ref()
                .map(|to| to.node())
                .filter(|node| !matches!(node, GraphNode::StationSlot(_, _)));
            entry.wake_on_front_item = ge
                .wake_on_front_item()
                .filter(|node| !matches!(node, GraphNode::StationSlot(_, _)));
            entry.wake_on_back_space = ge
                .wake_on_back_space()
                .filter(|node| !matches!(node, GraphNode::StationSlot(_, _)));
        }
    }

    // === Unified Graph Edge Methods ===

    /// Returns a reference to the graph edges.
    pub fn graph_edges(&self) -> &[GraphEdge] {
        &self.graph_edges
    }

    /// Returns a mutable reference to the graph edge for a belt.
    ///
    /// Used by mutation commit to reconnect dangling belt ends.
    /// Validates that the edge's stored BeltId matches the requested one (generation check).
    pub(crate) fn graph_edge_mut(&mut self, belt_id: BeltId) -> Option<&mut GraphEdge> {
        let &edge_idx = self.belt_to_graph_edge.get(belt_id.idx())?;
        if edge_idx == NO_EDGE {
            return None;
        }
        let edge = self.graph_edges.get_mut(edge_idx)?;
        if edge.belt != belt_id {
            return None;
        }
        Some(edge)
    }

    /// Returns a reference to the belt-to-graph-edge index map.
    #[cfg(test)]
    pub fn belt_to_graph_edge(&self) -> &[usize] {
        &self.belt_to_graph_edge
    }

    // === Execution Order and Batch Schedule Methods ===

    /// Recomputes the execution order based on the current topology.
    /// Uses Tarjan's SCC algorithm to handle cycles, then topologically sorts.
    pub(super) fn recompute_execution_order(&mut self) {
        let _span = tracing::trace_span!("recompute_execution_order").entered();

        // Rebuild unified graph edges from current topology (edges + router arrays)
        self.build_graph_edges();

        // Refresh entity-to-belt indices (topology may have changed)
        self.compute_factory_belt_indices();
        self.compute_storage_belt_indices();
        self.compute_router_belt_indices();

        // Refresh station slot adjacency (topology may have changed)
        self.derive_station_slot_adjacency();

        // Build adjacency list for the dependency graph
        // Vertices: all components (nodes, belts, routers)
        // Edges: dependency relationships (A -> B means A must run before B)
        let (graph, vertex_to_step, step_to_vertex) = self.build_dependency_graph();

        // Run Tarjan's SCC algorithm
        let sccs = tarjan_scc(&graph);

        // Single BFS traversal to compute both topological order and layer assignments
        let Some(analysis) = analyze_scc_dag(&graph, &sccs) else {
            // Empty graph - clear everything
            self.execution_order.clear();
            self.rebuild_station_slot_index();
            self.rebuild_belt_topology_caches();
            self.batch_schedule = BatchSchedule::default();
            self.order_dirty = false;
            return;
        };

        // Flatten SCCs using sorted order, sorting by ID within each SCC for determinism
        self.execution_order.clear();
        for &scc_idx in &analysis.sorted_sccs {
            let mut components: Vec<ExecutionStep> =
                sccs[scc_idx].iter().map(|&v| vertex_to_step[v]).collect();
            components.sort_by_key(|s| s.ordering_key());
            self.execution_order.extend(components);
        }

        // Build batch structure and get sorted execution order.
        let (batch_layers, scc_blocks, new_execution_order) =
            self.build_batch_schedule_structure(&sccs, &step_to_vertex, &analysis);

        // Apply the sorted execution order
        self.execution_order = new_execution_order;

        // Rebuild station slot index for O(1) lookup (must be after execution_order is set)
        self.rebuild_station_slot_index();

        // Build order_to_batch mapping (must be after execution_order is finalized)
        let order_to_batch =
            self.build_order_to_batch_mapping(&batch_layers, &scc_blocks, &step_to_vertex);

        // Assemble final batch schedule
        self.batch_schedule = BatchSchedule {
            layers: batch_layers,
            scc_blocks,
            order_to_batch,
        };

        // Rebuild belt endpoint + wake caches for O(1) hot-path lookups
        self.rebuild_belt_topology_caches();

        self.order_dirty = false;
    }

    // === Batch Execution Schedule ===

    /// Builds the batch schedule structure using pre-computed SCC analysis.
    ///
    /// Uses the topological layers from SccAnalysis to group components and
    /// partitions them into batches that can execute together.
    ///
    /// Returns `(batch_layers, scc_blocks, new_execution_order)`.
    /// The new_execution_order is derived from sorted layer steps and aligns
    /// wake_bitmap indices with batch contiguity for optimal batching.
    ///
    /// Note: `order_to_batch` must be built AFTER applying the new execution order.
    fn build_batch_schedule_structure(
        &self,
        sccs: &[Vec<usize>],
        step_to_vertex: &HashMap<ExecutionStep, usize>,
        analysis: &SccAnalysis,
    ) -> (Vec<BatchLayer>, Vec<SccBlock>, Vec<ExecutionStep>) {
        if sccs.is_empty() {
            return (Vec::new(), Vec::new(), Vec::new());
        }

        // Use pre-computed mappings from single BFS traversal
        let vertex_to_scc = &analysis.vertex_to_scc;
        let scc_layers = &analysis.scc_layers;
        let num_layers = scc_layers.iter().copied().max().unwrap_or(0) + 1;

        // Group components by layer
        let mut layer_belts: Vec<Vec<BeltId>> = vec![vec![]; num_layers];
        let mut layer_routers: Vec<Vec<RouterId>> = vec![vec![]; num_layers];
        let mut layer_factories: Vec<Vec<FactoryId>> = vec![vec![]; num_layers];
        let mut layer_storages: Vec<Vec<StorageId>> = vec![vec![]; num_layers];
        let mut layer_step_order: Vec<Vec<LayerStep>> = vec![vec![]; num_layers];

        // Track which SCCs have been added as blocks
        let mut scc_to_block: HashMap<usize, usize> = HashMap::new();
        let mut scc_blocks: Vec<SccBlock> = Vec::new();
        // Temporary storage for SCC component IDs (for batching later)
        let mut scc_belts: Vec<Vec<BeltId>> = Vec::new();
        let mut scc_routers: Vec<Vec<RouterId>> = Vec::new();
        let mut scc_factories: Vec<Vec<FactoryId>> = Vec::new();
        let mut scc_step_order: Vec<Vec<ExecutionStep>> = Vec::new();

        for step in &self.execution_order {
            let Some(&vertex) = step_to_vertex.get(step) else {
                continue;
            };
            let scc_idx = vertex_to_scc[vertex];
            let layer_idx = scc_layers[scc_idx];

            // SCC with size > 1 becomes a single block in the layer
            if sccs[scc_idx].len() > 1 {
                let block_idx = *scc_to_block.entry(scc_idx).or_insert_with(|| {
                    let idx = scc_blocks.len();
                    scc_blocks.push(SccBlock::default());
                    scc_belts.push(Vec::new());
                    scc_routers.push(Vec::new());
                    scc_factories.push(Vec::new());
                    scc_step_order.push(Vec::new());
                    idx
                });

                // Collect component IDs for batching later
                scc_step_order[block_idx].push(*step);
                match step {
                    ExecutionStep::Belt(bid) => {
                        scc_belts[block_idx].push(*bid);
                    }
                    ExecutionStep::Node(GraphNode::Router(rid)) => {
                        scc_routers[block_idx].push(*rid);
                    }
                    ExecutionStep::Node(GraphNode::Factory(fid)) => {
                        scc_factories[block_idx].push(*fid);
                    }
                    ExecutionStep::Node(GraphNode::Storage(sid)) => {
                        scc_blocks[block_idx].storages.push(*sid);
                    }
                    ExecutionStep::Node(GraphNode::StationSlot(..)) => {}
                }

                // Add SCC block reference to layer if not already there
                let layer_step = LayerStep::SccBlock(block_idx);
                if layer_step_order[layer_idx].last() != Some(&layer_step) {
                    layer_step_order[layer_idx].push(layer_step);
                }
                continue;
            }

            // Single-component SCC: add to layer for batching
            match step {
                ExecutionStep::Belt(bid) => layer_belts[layer_idx].push(*bid),
                ExecutionStep::Node(GraphNode::Router(rid)) => layer_routers[layer_idx].push(*rid),
                ExecutionStep::Node(GraphNode::Factory(fid)) => {
                    layer_factories[layer_idx].push(*fid)
                }
                ExecutionStep::Node(GraphNode::Storage(sid)) => {
                    layer_storages[layer_idx].push(*sid)
                }
                ExecutionStep::Node(GraphNode::StationSlot(..)) => {}
            }
            layer_step_order[layer_idx].push(LayerStep::Scalar(*step));
        }

        // Build batches for SCC blocks (same approach as layers)
        // All components can batch together - racing is deterministic since components are sorted by ID
        for block_idx in 0..scc_blocks.len() {
            let belt_batches = partition_into_batches(
                &scc_belts[block_idx],
                &scc_belts[block_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );
            let router_batches = partition_into_batches(
                &scc_routers[block_idx],
                &scc_routers[block_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );

            // Factories: assume all independent within SCC
            let factory_batches = if scc_factories[block_idx].is_empty() {
                vec![]
            } else {
                vec![BatchGroup::new(scc_factories[block_idx].clone())]
            };

            // Build lookup maps for sorting
            let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
            for (batch_idx, batch) in belt_batches.iter().enumerate() {
                for &bid in &batch.ids {
                    belt_to_batch.insert(bid, batch_idx);
                }
            }

            let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
            for (batch_idx, batch) in factory_batches.iter().enumerate() {
                for &fid in &batch.ids {
                    factory_to_batch.insert(fid, batch_idx);
                }
            }

            let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
            for (batch_idx, batch) in router_batches.iter().enumerate() {
                for &rid in &batch.ids {
                    router_to_batch.insert(rid, batch_idx);
                }
            }

            // Sort SCC steps to group batchable components contiguously
            scc_step_order[block_idx].sort_by_key(|step| {
                Self::execution_step_sort_key(
                    step,
                    &belt_to_batch,
                    &factory_to_batch,
                    &router_to_batch,
                )
            });

            // Build SCC block steps (similar to build_layer_steps but simpler)
            let steps = self.build_scc_steps(
                &scc_step_order[block_idx],
                &belt_batches,
                &factory_batches,
                &router_batches,
            );

            scc_blocks[block_idx].belt_batches = belt_batches;
            scc_blocks[block_idx].factory_batches = factory_batches;
            scc_blocks[block_idx].router_batches = router_batches;
            scc_blocks[block_idx].steps = steps;
        }

        // Build batch layers
        // Layer step ordering: Components are reordered within each layer to maximize batching.
        // This changes execution order from the original topological sort but maintains determinism
        // since components are sorted by ID within each batch. SCC blocks execute at the end of each layer.
        let mut batch_layers = Vec::with_capacity(num_layers);
        for layer_idx in 0..num_layers {
            let belt_batches = partition_into_batches(
                &layer_belts[layer_idx],
                &layer_belts[layer_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );
            let router_batches = partition_into_batches(
                &layer_routers[layer_idx],
                &layer_routers[layer_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );

            // Factories: assume all independent (no shared connections within a layer)
            let factory_batches = if layer_factories[layer_idx].is_empty() {
                vec![]
            } else {
                vec![BatchGroup::new(layer_factories[layer_idx].clone())]
            };

            // Build lookup maps for batch membership (needed for sorting)
            let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
            for (batch_idx, batch) in belt_batches.iter().enumerate() {
                for &bid in &batch.ids {
                    belt_to_batch.insert(bid, batch_idx);
                }
            }

            let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
            for (batch_idx, batch) in factory_batches.iter().enumerate() {
                for &fid in &batch.ids {
                    factory_to_batch.insert(fid, batch_idx);
                }
            }

            let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
            for (batch_idx, batch) in router_batches.iter().enumerate() {
                for &rid in &batch.ids {
                    router_to_batch.insert(rid, batch_idx);
                }
            }

            // Sort layer steps to group batchable components contiguously.
            // This enables batching even when execution_order interleaves different component types.
            layer_step_order[layer_idx].sort_by_key(|step| {
                Self::layer_step_sort_key(step, &belt_to_batch, &factory_to_batch, &router_to_batch)
            });

            // Convert LayerStep -> BatchStep
            let steps = self.build_layer_steps(
                &layer_step_order[layer_idx],
                &belt_batches,
                &factory_batches,
                &router_batches,
                &layer_storages[layer_idx],
            );

            batch_layers.push(BatchLayer {
                belt_batches,
                router_batches,
                factory_batches,
                storages: layer_storages[layer_idx].clone(),
                steps,
            });
        }

        // Build new execution_order from sorted layer/SCC steps.
        // This aligns wake_bitmap indices with batch contiguity for optimal batching.
        let mut new_execution_order = Vec::with_capacity(self.execution_order.len());

        for layer_steps in &layer_step_order {
            for step in layer_steps {
                match step {
                    LayerStep::Scalar(exec_step) => {
                        new_execution_order.push(*exec_step);
                    }
                    LayerStep::SccBlock(block_idx) => {
                        // Add all steps from the sorted SCC block
                        for scc_step in &scc_step_order[*block_idx] {
                            new_execution_order.push(*scc_step);
                        }
                    }
                }
            }
        }

        (batch_layers, scc_blocks, new_execution_order)
    }

    /// Computes a sort key for a LayerStep to group batchable components contiguously.
    ///
    /// Sort order: (ComponentType, BatchIndex, ComponentId)
    /// - Belts first (type 0), then Factories (1), Routers (2), Storages (3), StationSlots (4)
    /// - SCC blocks last (type 5)
    /// - Within each type, components are grouped by their batch index
    /// - Within each batch, components are sorted by ID for determinism
    fn layer_step_sort_key(
        step: &LayerStep,
        belt_to_batch: &HashMap<BeltId, usize>,
        factory_to_batch: &HashMap<FactoryId, usize>,
        router_to_batch: &HashMap<RouterId, usize>,
    ) -> (u8, usize, u64) {
        match step {
            LayerStep::Scalar(exec) => match exec {
                ExecutionStep::Belt(bid) => {
                    let batch = belt_to_batch.get(bid).copied().unwrap_or(usize::MAX);
                    (0, batch, bid.idx() as u64)
                }
                ExecutionStep::Node(GraphNode::Factory(fid)) => {
                    let batch = factory_to_batch.get(fid).copied().unwrap_or(usize::MAX);
                    (1, batch, fid.idx() as u64)
                }
                ExecutionStep::Node(GraphNode::Router(rid)) => {
                    let batch = router_to_batch.get(rid).copied().unwrap_or(usize::MAX);
                    (2, batch, rid.idx() as u64)
                }
                ExecutionStep::Node(GraphNode::Storage(sid)) => (3, 0, sid.idx() as u64),
                ExecutionStep::Node(GraphNode::StationSlot(station_id, slot_idx)) => {
                    // Deterministic tie-breaker: combine station and slot indices
                    let key = ((station_id.0 as u64) << 32) | (slot_idx.0 as u64);
                    (4, 0, key)
                }
            },
            LayerStep::SccBlock(idx) => (5, *idx, 0), // SCC blocks last
        }
    }

    /// Computes a sort key for an ExecutionStep (used for SCC internal batching).
    ///
    /// Same logic as `layer_step_sort_key` but operates on ExecutionStep directly.
    fn execution_step_sort_key(
        step: &ExecutionStep,
        belt_to_batch: &HashMap<BeltId, usize>,
        factory_to_batch: &HashMap<FactoryId, usize>,
        router_to_batch: &HashMap<RouterId, usize>,
    ) -> (u8, usize, u64) {
        match step {
            ExecutionStep::Belt(bid) => {
                let batch = belt_to_batch.get(bid).copied().unwrap_or(usize::MAX);
                (0, batch, bid.idx() as u64)
            }
            ExecutionStep::Node(GraphNode::Factory(fid)) => {
                let batch = factory_to_batch.get(fid).copied().unwrap_or(usize::MAX);
                (1, batch, fid.idx() as u64)
            }
            ExecutionStep::Node(GraphNode::Router(rid)) => {
                let batch = router_to_batch.get(rid).copied().unwrap_or(usize::MAX);
                (2, batch, rid.idx() as u64)
            }
            ExecutionStep::Node(GraphNode::Storage(sid)) => (3, 0, sid.idx() as u64),
            ExecutionStep::Node(GraphNode::StationSlot(station_id, slot_idx)) => {
                // Deterministic tie-breaker: combine station and slot indices
                let key = ((station_id.0 as u64) << 32) | (slot_idx.0 as u64);
                (4, 0, key)
            }
        }
    }

    /// Builds batch steps for an SCC block from sorted execution steps.
    ///
    /// Similar to `build_layer_steps` but simpler - no nested SCC blocks.
    fn build_scc_steps(
        &self,
        order: &[ExecutionStep],
        belt_batches: &[BatchGroup<BeltId>],
        factory_batches: &[BatchGroup<FactoryId>],
        router_batches: &[BatchGroup<RouterId>],
    ) -> Vec<BatchStep> {
        // Build lookup maps
        let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
        for (batch_idx, batch) in belt_batches.iter().enumerate() {
            for &bid in &batch.ids {
                belt_to_batch.insert(bid, batch_idx);
            }
        }

        let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
        for (batch_idx, batch) in factory_batches.iter().enumerate() {
            for &fid in &batch.ids {
                factory_to_batch.insert(fid, batch_idx);
            }
        }

        let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
        for (batch_idx, batch) in router_batches.iter().enumerate() {
            for &rid in &batch.ids {
                router_to_batch.insert(rid, batch_idx);
            }
        }

        // Classify steps
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum StepKind {
            Belt(BeltId, Option<usize>),
            Factory(FactoryId, Option<usize>),
            Router(RouterId, Option<usize>),
            Storage(StorageId),
            Other,
        }

        let classified: Vec<StepKind> = order
            .iter()
            .map(|step| match step {
                ExecutionStep::Belt(bid) => StepKind::Belt(*bid, belt_to_batch.get(bid).copied()),
                ExecutionStep::Node(GraphNode::Factory(fid)) => {
                    StepKind::Factory(*fid, factory_to_batch.get(fid).copied())
                }
                ExecutionStep::Node(GraphNode::Router(rid)) => {
                    StepKind::Router(*rid, router_to_batch.get(rid).copied())
                }
                ExecutionStep::Node(GraphNode::Storage(sid)) => StepKind::Storage(*sid),
                ExecutionStep::Node(GraphNode::StationSlot(..)) => StepKind::Other,
            })
            .collect();

        // Find contiguous runs and emit batch steps
        let mut steps = Vec::new();
        let mut i = 0;

        while i < classified.len() {
            match classified[i] {
                StepKind::Belt(bid, Some(batch_idx)) => {
                    let run_start = i;
                    let mut run_ids = vec![bid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Belt(next_bid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_bid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    let batch = &belt_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::BeltBatch(batch_idx));
                    } else {
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Belt(bid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Belt(*bid)));
                            }
                        }
                    }
                }
                StepKind::Belt(bid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Belt(bid)));
                    i += 1;
                }
                StepKind::Factory(fid, Some(batch_idx)) => {
                    let run_start = i;
                    let mut run_ids = vec![fid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Factory(next_fid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_fid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    let batch = &factory_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::FactoryBatch(batch_idx));
                    } else {
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Factory(fid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Factory(*fid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Factory(fid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Factory(
                        fid,
                    ))));
                    i += 1;
                }
                StepKind::Router(rid, Some(batch_idx)) => {
                    let run_start = i;
                    let mut run_ids = vec![rid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Router(next_rid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_rid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    let batch = &router_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::RouterBatch(batch_idx));
                    } else {
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Router(rid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Router(*rid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Router(rid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Router(
                        rid,
                    ))));
                    i += 1;
                }
                StepKind::Storage(sid) => {
                    steps.push(BatchStep::Storage(sid));
                    i += 1;
                }
                StepKind::Other => {
                    i += 1;
                }
            }
        }

        steps
    }

    /// Converts LayerStep sequence into BatchStep sequence.
    ///
    /// Only batches **contiguous** runs of the same component type that belong
    /// to the same conflict-free batch. This preserves the stable order from
    /// execution_order - non-contiguous batch members are emitted as scalars.
    fn build_layer_steps(
        &self,
        order: &[LayerStep],
        belt_batches: &[BatchGroup<BeltId>],
        factory_batches: &[BatchGroup<FactoryId>],
        router_batches: &[BatchGroup<RouterId>],
        _storages: &[StorageId],
    ) -> Vec<BatchStep> {
        // Build lookup maps for batch membership
        let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
        for (batch_idx, batch) in belt_batches.iter().enumerate() {
            for &bid in &batch.ids {
                belt_to_batch.insert(bid, batch_idx);
            }
        }

        let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
        for (batch_idx, batch) in factory_batches.iter().enumerate() {
            for &fid in &batch.ids {
                factory_to_batch.insert(fid, batch_idx);
            }
        }

        let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
        for (batch_idx, batch) in router_batches.iter().enumerate() {
            for &rid in &batch.ids {
                router_to_batch.insert(rid, batch_idx);
            }
        }

        // First pass: identify contiguous runs and their batch membership
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum StepKind {
            Belt(BeltId, Option<usize>),       // (id, batch_idx)
            Factory(FactoryId, Option<usize>), // (id, batch_idx)
            Router(RouterId, Option<usize>),   // (id, batch_idx)
            Storage(StorageId),
            SccBlock(usize),
            Other,
        }

        let classified: Vec<StepKind> = order
            .iter()
            .map(|step| match step {
                LayerStep::Scalar(exec) => match exec {
                    ExecutionStep::Belt(bid) => {
                        StepKind::Belt(*bid, belt_to_batch.get(bid).copied())
                    }
                    ExecutionStep::Node(GraphNode::Router(rid)) => {
                        StepKind::Router(*rid, router_to_batch.get(rid).copied())
                    }
                    ExecutionStep::Node(GraphNode::Factory(fid)) => {
                        StepKind::Factory(*fid, factory_to_batch.get(fid).copied())
                    }
                    ExecutionStep::Node(GraphNode::Storage(sid)) => StepKind::Storage(*sid),
                    ExecutionStep::Node(GraphNode::StationSlot(..)) => StepKind::Other,
                },
                LayerStep::SccBlock(idx) => StepKind::SccBlock(*idx),
            })
            .collect();

        // Second pass: find contiguous runs of same batch and emit appropriately
        let mut steps = Vec::new();
        let mut i = 0;

        while i < classified.len() {
            match classified[i] {
                StepKind::Belt(bid, Some(batch_idx)) => {
                    // Look for contiguous belt steps in the same batch
                    let run_start = i;
                    let mut run_ids = vec![bid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Belt(next_bid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_bid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    // Only emit as batch if we captured the entire batch contiguously
                    let batch = &belt_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::BeltBatch(batch_idx));
                    } else {
                        // Emit as individual scalars to preserve order
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Belt(bid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Belt(*bid)));
                            }
                        }
                    }
                }
                StepKind::Belt(bid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Belt(bid)));
                    i += 1;
                }
                StepKind::Factory(fid, Some(batch_idx)) => {
                    // Look for contiguous factory steps in the same batch
                    let run_start = i;
                    let mut run_ids = vec![fid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Factory(next_fid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_fid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    // Only emit as batch if we captured the entire batch contiguously
                    let batch = &factory_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::FactoryBatch(batch_idx));
                    } else {
                        // Emit as individual scalars to preserve order
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Factory(fid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Factory(*fid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Factory(fid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Factory(
                        fid,
                    ))));
                    i += 1;
                }
                StepKind::Router(rid, Some(batch_idx)) => {
                    // Look for contiguous router steps in the same batch
                    let run_start = i;
                    let mut run_ids = vec![rid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Router(next_rid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_rid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    // Only emit as batch if we captured the entire batch contiguously
                    let batch = &router_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::RouterBatch(batch_idx));
                    } else {
                        // Emit as individual scalars to preserve order
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Router(rid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Router(*rid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Router(rid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Router(
                        rid,
                    ))));
                    i += 1;
                }
                StepKind::Storage(sid) => {
                    steps.push(BatchStep::Storage(sid));
                    i += 1;
                }
                StepKind::SccBlock(idx) => {
                    steps.push(BatchStep::SccBlock(idx));
                    i += 1;
                }
                StepKind::Other => {
                    // Skip station slots
                    i += 1;
                }
            }
        }

        steps
    }

    /// Builds the order_to_batch mapping from execution_order index to batch location.
    fn build_order_to_batch_mapping(
        &self,
        layers: &[BatchLayer],
        scc_blocks: &[SccBlock],
        _step_to_vertex: &HashMap<ExecutionStep, usize>,
    ) -> Vec<BatchLocation> {
        let mut order_to_batch = vec![BatchLocation::default(); self.execution_order.len()];

        // Build reverse lookup: step -> order index
        let mut step_to_order: HashMap<ExecutionStep, usize> = HashMap::new();
        for (idx, step) in self.execution_order.iter().enumerate() {
            step_to_order.insert(*step, idx);
        }

        // Map components in layers
        for (layer_idx, layer) in layers.iter().enumerate() {
            // Belt batches
            for (batch_idx, batch) in layer.belt_batches.iter().enumerate() {
                for (idx_in_batch, &bid) in batch.ids.iter().enumerate() {
                    let step = ExecutionStep::Belt(bid);
                    if let Some(&order_idx) = step_to_order.get(&step) {
                        order_to_batch[order_idx] = BatchLocation {
                            layer_idx,
                            batch_type: BatchType::Belt,
                            batch_idx,
                            idx_in_batch,
                        };
                    }
                }
            }

            // Factory batches
            for (batch_idx, batch) in layer.factory_batches.iter().enumerate() {
                for (idx_in_batch, &fid) in batch.ids.iter().enumerate() {
                    let step = ExecutionStep::Node(GraphNode::Factory(fid));
                    if let Some(&order_idx) = step_to_order.get(&step) {
                        order_to_batch[order_idx] = BatchLocation {
                            layer_idx,
                            batch_type: BatchType::Factory,
                            batch_idx,
                            idx_in_batch,
                        };
                    }
                }
            }

            // Router batches
            for (batch_idx, batch) in layer.router_batches.iter().enumerate() {
                for (idx_in_batch, &rid) in batch.ids.iter().enumerate() {
                    let step = ExecutionStep::Node(GraphNode::Router(rid));
                    if let Some(&order_idx) = step_to_order.get(&step) {
                        order_to_batch[order_idx] = BatchLocation {
                            layer_idx,
                            batch_type: BatchType::Router,
                            batch_idx,
                            idx_in_batch,
                        };
                    }
                }
            }

            // Storages
            for (idx, &sid) in layer.storages.iter().enumerate() {
                let step = ExecutionStep::Node(GraphNode::Storage(sid));
                if let Some(&order_idx) = step_to_order.get(&step) {
                    order_to_batch[order_idx] = BatchLocation {
                        layer_idx,
                        batch_type: BatchType::Storage,
                        batch_idx: idx,
                        idx_in_batch: 0,
                    };
                }
            }
        }

        // Map components in SCC blocks
        for (block_idx, block) in scc_blocks.iter().enumerate() {
            for (step_idx, batch_step) in block.steps.iter().enumerate() {
                if let BatchStep::Scalar(step) = batch_step
                    && let Some(&order_idx) = step_to_order.get(step)
                {
                    order_to_batch[order_idx] = BatchLocation {
                        layer_idx: usize::MAX, // SCC blocks don't have a single layer
                        batch_type: BatchType::LinearScc,
                        batch_idx: block_idx,
                        idx_in_batch: step_idx,
                    };
                }
            }
        }

        // Debug assertion: all entries should be mapped (no Unknown batch types)
        debug_assert!(
            order_to_batch
                .iter()
                .all(|loc| loc.batch_type != BatchType::Unknown),
            "build_order_to_batch_mapping: found unmapped entries in order_to_batch"
        );

        order_to_batch
    }

    /// Returns a reference to the batch schedule.
    pub fn batch_schedule(&self) -> &BatchSchedule {
        &self.batch_schedule
    }
}

/// Gets endpoints for Storage -> Storage edge using split_at_mut.
fn storage_pair_endpoints<'a>(
    storages: &'a mut [Storage],
    from_id: StorageId,
    to_id: StorageId,
    stack_size_config: &'a StackSizeConfig,
    slot_limit_registry: &'a SlotLimitConfigRegistry,
) -> BeltEndpoints<'a> {
    if from_id.idx() == to_id.idx() {
        // Same storage, can't borrow twice
        return BeltEndpoints {
            input: None,
            output: SinkEndpoint::Disconnected,
            stack_size_config,
        };
    }

    let (from_idx, to_idx) = (from_id.idx(), to_id.idx());
    if from_idx < to_idx {
        let (left, right) = storages.split_at_mut(to_idx);
        let input = left.get_mut(from_idx).map(|s| s as &mut dyn BeltSource);
        let output = match right.first_mut() {
            Some(s) => {
                let config = slot_limit_registry.get(s.slot_limit_config_id());
                SinkEndpoint::Storage { storage: s, config }
            }
            None => SinkEndpoint::Disconnected,
        };
        BeltEndpoints {
            input,
            output,
            stack_size_config,
        }
    } else {
        let (left, right) = storages.split_at_mut(from_idx);
        let input = right.first_mut().map(|s| s as &mut dyn BeltSource);
        let output = match left.get_mut(to_idx) {
            Some(s) => {
                let config = slot_limit_registry.get(s.slot_limit_config_id());
                SinkEndpoint::Storage { storage: s, config }
            }
            None => SinkEndpoint::Disconnected,
        };
        BeltEndpoints {
            input,
            output,
            stack_size_config,
        }
    }
}

// =============================================================================
// GraphEdge-based endpoint resolution (unified router support)
// =============================================================================

/// Simplified endpoint resolution using the shared buffer arrays.
///
/// This function resolves belt endpoints in ~15 lines instead of 200+ by using
/// the `BufferRef` stored in `GraphEdge.from_buffer` and `to_buffer`. All buffers
/// (except Storage which acts as direct source/sink) are looked up from the
/// `ConnectionBufferArrays`.
///
/// Storage nodes are special: they act as direct BeltSource/SinkEndpoint::Storage without
/// a buffer wrapper, so they use `BufferRef::Storage(StorageId)`.
///
/// If either endpoint is dangling (None), returns None for that endpoint.
#[inline]
#[cfg(test)]
fn endpoints_for_graph_edge<'a>(
    edge: &GraphEdge,
    buffers: &'a mut ConnectionBufferArrays,
    storages: &'a mut [Storage],
    stack_size_config: &'a StackSizeConfig,
    slot_limit_registry: &'a SlotLimitConfigRegistry,
) -> BeltEndpoints<'a> {
    endpoints_for_buffer_refs(
        edge.from_buffer(),
        edge.to_buffer(),
        buffers,
        storages,
        stack_size_config,
        slot_limit_registry,
    )
}

/// Resolves a connection buffer to a `SinkEndpoint`.
///
/// `InputItem` buffers get the `ItemBuffer` variant. `InputStack` buffers get
/// the simpler `StackBuffer` variant. Output buffers are never sinks.
#[inline]
fn make_sink_endpoint<'a>(buf: &'a mut ConnectionBuffer) -> SinkEndpoint<'a> {
    match buf {
        ConnectionBuffer::InputStack(b) => SinkEndpoint::StackBuffer(b),
        ConnectionBuffer::InputItem(b) => SinkEndpoint::ItemBuffer(b),
        // Output buffers are never sinks
        _ => SinkEndpoint::Disconnected,
    }
}

/// Resolve belt endpoints from pre-extracted buffer references.
///
/// This is the core endpoint resolution logic, separated from `endpoints_for_graph_edge`
/// so callers can pre-extract `BufferRef` values and avoid cloning full `GraphEdge` structs.
#[inline]
fn endpoints_for_buffer_refs<'a>(
    from_buffer: Option<BufferRef>,
    to_buffer: Option<BufferRef>,
    buffers: &'a mut ConnectionBufferArrays,
    storages: &'a mut [Storage],
    stack_size_config: &'a StackSizeConfig,
    slot_limit_registry: &'a SlotLimitConfigRegistry,
) -> BeltEndpoints<'a> {
    match (from_buffer, to_buffer) {
        // Both connected in buffers - need safe pair access
        (Some(BufferRef::Buffer(from_id)), Some(BufferRef::Buffer(to_id))) => {
            let (source, sink) = buffers.get_pair_mut(from_id, to_id);
            BeltEndpoints {
                input: source.map(|b| b as &mut dyn BeltSource),
                output: match sink {
                    Some(b) => make_sink_endpoint(b),
                    None => SinkEndpoint::Disconnected,
                },
                stack_size_config,
            }
        }
        // Both storage - need safe pair access
        (Some(BufferRef::Storage(from_id)), Some(BufferRef::Storage(to_id))) => {
            storage_pair_endpoints(
                storages,
                from_id,
                to_id,
                stack_size_config,
                slot_limit_registry,
            )
        }
        // Buffer -> Storage - disjoint borrows
        (Some(BufferRef::Buffer(from_id)), Some(BufferRef::Storage(to_id))) => {
            let input = buffers.source_mut(from_id);
            let output = match storages.get_mut(to_id.idx()) {
                Some(s) => {
                    let config = slot_limit_registry.get(s.slot_limit_config_id());
                    SinkEndpoint::Storage { storage: s, config }
                }
                None => SinkEndpoint::Disconnected,
            };
            BeltEndpoints {
                input,
                output,
                stack_size_config,
            }
        }
        // Storage -> Buffer - disjoint borrows
        (Some(BufferRef::Storage(from_id)), Some(BufferRef::Buffer(to_id))) => {
            let input = storages
                .get_mut(from_id.idx())
                .map(|s| s as &mut dyn BeltSource);
            let output = match buffers.get_mut(to_id) {
                Some(b) => make_sink_endpoint(b),
                None => SinkEndpoint::Disconnected,
            };
            BeltEndpoints {
                input,
                output,
                stack_size_config,
            }
        }
        // Dangling source (from is None)
        (None, Some(BufferRef::Buffer(to_id))) => {
            let output = match buffers.get_mut(to_id) {
                Some(b) => make_sink_endpoint(b),
                None => SinkEndpoint::Disconnected,
            };
            BeltEndpoints {
                input: None,
                output,
                stack_size_config,
            }
        }
        (None, Some(BufferRef::Storage(to_id))) => {
            let output = match storages.get_mut(to_id.idx()) {
                Some(s) => {
                    let config = slot_limit_registry.get(s.slot_limit_config_id());
                    SinkEndpoint::Storage { storage: s, config }
                }
                None => SinkEndpoint::Disconnected,
            };
            BeltEndpoints {
                input: None,
                output,
                stack_size_config,
            }
        }
        // Dangling sink (to is None)
        (Some(BufferRef::Buffer(from_id)), None) => BeltEndpoints {
            input: buffers.source_mut(from_id),
            output: SinkEndpoint::Disconnected,
            stack_size_config,
        },
        (Some(BufferRef::Storage(from_id)), None) => BeltEndpoints {
            input: storages
                .get_mut(from_id.idx())
                .map(|s| s as &mut dyn BeltSource),
            output: SinkEndpoint::Disconnected,
            stack_size_config,
        },
        // Both dangling
        (None, None) => BeltEndpoints::disconnected(stack_size_config),
    }
}

#[cfg(test)]
mod buffer_endpoint_tests {
    use super::*;
    use crate::logistics::buffer::BufferFilter;
    use crate::logistics::{BufferRef, ConnectionBufferArrays, ConnectionBufferId, Storage};
    use crate::world::graph::{
        GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
    };

    #[test]
    fn test_buffer_to_buffer_endpoints() {
        // Test that two buffers can be resolved via endpoints_for_graph_edge
        let mut buffers = ConnectionBufferArrays::new();
        let slot_cfg = SlotLimitConfig::new(10);
        let from_id = buffers.allocate_output_item(
            SlotLimitConfigId(0),
            &slot_cfg,
            Some(1),
            BufferFilter::RejectAll,
        );
        let to_id =
            buffers.allocate_input_item(SlotLimitConfigId(0), &slot_cfg, BufferFilter::RejectAll);

        let from_node = GraphNode::Factory(FactoryId::new(0, 0));
        let to_node = GraphNode::Factory(FactoryId::new(1, 0));
        let edge = GraphEdge::new(
            BeltId::new(0, 0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
                BufferRef::Buffer(from_id),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
                BufferRef::Buffer(to_id),
            ),
        );

        let mut storages: Vec<Storage> = vec![];
        let config = StackSizeConfig::default();
        let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        assert!(endpoints.input.is_some(), "from_buffer should resolve");
        assert!(
            !endpoints.output.is_disconnected(),
            "to_buffer should resolve"
        );
    }

    #[test]
    fn test_buffer_to_storage_endpoints() {
        // Test mixed buffer and storage endpoints
        let mut buffers = ConnectionBufferArrays::new();
        let slot_cfg = SlotLimitConfig::new(10);
        let from_id = buffers.allocate_output_item(
            SlotLimitConfigId(0),
            &slot_cfg,
            Some(1),
            BufferFilter::RejectAll,
        );

        let storage_id = StorageId::new(0, 0);
        let from_node = GraphNode::Factory(FactoryId::new(0, 0));
        let to_node = GraphNode::Storage(storage_id);
        let edge = GraphEdge::new(
            BeltId::new(0, 0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
                BufferRef::Buffer(from_id),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
                BufferRef::Storage(storage_id),
            ),
        );

        let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut storages = vec![Storage::new(1000, cfg)];
        let config = StackSizeConfig::default();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        assert!(endpoints.input.is_some(), "buffer should resolve");
        assert!(
            !endpoints.output.is_disconnected(),
            "storage should resolve"
        );
    }

    #[test]
    fn test_storage_to_buffer_endpoints() {
        // Test storage source to buffer sink
        let mut buffers = ConnectionBufferArrays::new();
        let slot_cfg = SlotLimitConfig::new(10);
        let to_id =
            buffers.allocate_input_item(SlotLimitConfigId(0), &slot_cfg, BufferFilter::RejectAll);

        let storage_id = StorageId::new(0, 0);
        let from_node = GraphNode::Storage(storage_id);
        let to_node = GraphNode::Factory(FactoryId::new(0, 0));
        let edge = GraphEdge::new(
            BeltId::new(0, 0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
                BufferRef::Storage(storage_id),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
                BufferRef::Buffer(to_id),
            ),
        );

        let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut storages = vec![Storage::new(1000, cfg)];
        let config = StackSizeConfig::default();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        assert!(endpoints.input.is_some(), "storage should resolve");
        assert!(!endpoints.output.is_disconnected(), "buffer should resolve");
    }

    #[test]
    fn test_storage_to_storage_endpoints() {
        // Test storage to storage (via split_at_mut internally)
        let buffers = ConnectionBufferArrays::new();

        let from_storage_id = StorageId::new(0, 0);
        let to_storage_id = StorageId::new(1, 0);
        let from_node = GraphNode::Storage(from_storage_id);
        let to_node = GraphNode::Storage(to_storage_id);
        let edge = GraphEdge::new(
            BeltId::new(0, 0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
                BufferRef::Storage(from_storage_id),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
                BufferRef::Storage(to_storage_id),
            ),
        );

        let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut storages = vec![Storage::new(1000, cfg), Storage::new(1000, cfg)];
        let mut buffers = buffers;
        let config = StackSizeConfig::default();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        assert!(endpoints.input.is_some(), "from storage should resolve");
        assert!(
            !endpoints.output.is_disconnected(),
            "to storage should resolve"
        );
    }

    #[test]
    fn test_router_buffer_endpoints() {
        // Test that router buffers resolve correctly
        let mut buffers = ConnectionBufferArrays::new();
        let from_id = buffers.allocate_output_stack();
        let to_id = buffers.allocate_input_stack();

        let from_node = GraphNode::Router(RouterId::new(0, 0));
        let to_node = GraphNode::Router(RouterId::new(1, 0));
        let edge = GraphEdge::new(
            BeltId::new(0, 0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(from_node, GraphConnectionKind::RouterPriorityOutput, 0),
                BufferRef::Buffer(from_id),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(to_node, GraphConnectionKind::RouterPriorityInput, 0),
                BufferRef::Buffer(to_id),
            ),
        );

        let mut storages: Vec<Storage> = vec![];
        let config = StackSizeConfig::default();
        let registry = SlotLimitConfigRegistry::new();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        assert!(
            endpoints.input.is_some(),
            "router output buffer should resolve"
        );
        assert!(
            !endpoints.output.is_disconnected(),
            "router input buffer should resolve"
        );
    }

    #[test]
    fn test_invalid_buffer_id_returns_none() {
        // Test that invalid buffer IDs return None
        let mut buffers = ConnectionBufferArrays::new();
        let invalid_id = ConnectionBufferId::new(999, 0); // Non-existent

        let from_node = GraphNode::Factory(FactoryId::new(0, 0));
        let to_node = GraphNode::Factory(FactoryId::new(1, 0));
        let edge = GraphEdge::new(
            BeltId::new(0, 0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
                BufferRef::Buffer(invalid_id),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
                BufferRef::Buffer(invalid_id),
            ),
        );

        let mut storages: Vec<Storage> = vec![];
        let config = StackSizeConfig::default();
        let registry = SlotLimitConfigRegistry::new();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        // Invalid IDs should return None
        assert!(
            endpoints.input.is_none(),
            "invalid buffer ID should return None"
        );
        assert!(
            endpoints.output.is_disconnected(),
            "invalid buffer ID should return None"
        );
    }

    // =========================================================================
    // Dangling Endpoint Resolution Tests
    // =========================================================================

    #[test]
    fn dangling_from_source_resolves_source_only() {
        let mut buffers = ConnectionBufferArrays::new();
        let slot_cfg = SlotLimitConfig::new(10);
        let from_id = buffers.allocate_output_item(
            SlotLimitConfigId(0),
            &slot_cfg,
            Some(1),
            BufferFilter::RejectAll,
        );

        let from_node = GraphNode::Factory(FactoryId::new(0, 0));
        let edge = GraphEdge::dangling_from_source(
            BeltId::new(0, 0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
                BufferRef::Buffer(from_id),
            ),
        );

        let mut storages: Vec<Storage> = vec![];
        let config = StackSizeConfig::default();
        let registry = SlotLimitConfigRegistry::new();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        assert!(endpoints.input.is_some(), "source buffer should resolve");
        assert!(
            endpoints.output.is_disconnected(),
            "dangling sink should be None"
        );
    }

    #[test]
    fn dangling_to_sink_resolves_sink_only() {
        let mut buffers = ConnectionBufferArrays::new();
        let slot_cfg = SlotLimitConfig::new(10);
        let to_id =
            buffers.allocate_input_item(SlotLimitConfigId(0), &slot_cfg, BufferFilter::RejectAll);

        let to_node = GraphNode::Factory(FactoryId::new(0, 0));
        let edge = GraphEdge::dangling_to_sink(
            BeltId::new(0, 0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
                BufferRef::Buffer(to_id),
            ),
        );

        let mut storages: Vec<Storage> = vec![];
        let config = StackSizeConfig::default();
        let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        assert!(endpoints.input.is_none(), "dangling source should be None");
        assert!(
            !endpoints.output.is_disconnected(),
            "sink buffer should resolve"
        );
    }

    #[test]
    fn disconnected_edge_resolves_nothing() {
        let mut buffers = ConnectionBufferArrays::new();
        let edge = GraphEdge::disconnected(BeltId::new(0, 0));

        let mut storages: Vec<Storage> = vec![];
        let config = StackSizeConfig::default();
        let registry = SlotLimitConfigRegistry::new();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        assert!(
            endpoints.input.is_none(),
            "disconnected source should be None"
        );
        assert!(
            endpoints.output.is_disconnected(),
            "disconnected sink should be None"
        );
    }

    #[test]
    fn dangling_source_with_storage_resolves_storage_only() {
        let buffers = ConnectionBufferArrays::new();
        let storage_id = StorageId::new(0, 0);

        let from_node = GraphNode::Storage(storage_id);
        let edge = GraphEdge::dangling_from_source(
            BeltId::new(0, 0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
                BufferRef::Storage(storage_id),
            ),
        );

        let mut buffers = buffers;
        let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut storages = vec![Storage::new(1000, cfg)];
        let config = StackSizeConfig::default();
        let endpoints =
            endpoints_for_graph_edge(&edge, &mut buffers, &mut storages, &config, &registry);

        assert!(endpoints.input.is_some(), "storage source should resolve");
        assert!(
            endpoints.output.is_disconnected(),
            "dangling sink should be None"
        );
    }
}

#[cfg(test)]
mod dangling_wake_tests {
    use super::*;
    use crate::logistics::buffer::BufferFilter;
    use crate::logistics::{Belt, BufferRef, ConnectionBufferArrays, RouterArrays, Stack};
    use crate::production::FactoryArrays;
    use crate::world::graph::{
        GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
    };
    use factory_types::{BeltDistance, ITEM_SIZE};

    /// Creates a minimal segment with a single belt and a dangling edge.
    /// The belt has an item on it at the back (not yet at front).
    /// Returns the segment and a matching registry containing the buffer config.
    fn segment_with_dangling_belt(dangling_end: &str) -> (Segment, SlotLimitConfigRegistry) {
        let belt_id = BeltId::new(0, 0);
        let factory_id = FactoryId::new(0, 0);

        // Create a belt with an item
        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 4, 128); // length=512, speed=128
        belt.add_item(Stack::new(1, 1));

        // Create a factory with a buffer for the connected end
        let mut buffers = ConnectionBufferArrays::new();
        let factory_node = GraphNode::Factory(factory_id);

        let mut registry = SlotLimitConfigRegistry::new();
        let config_id = registry.add(SlotLimitConfig::new(10));
        let slot_cfg = registry.get(config_id);

        let edge = match dangling_end {
            "sink" => {
                // Source connected to factory output, sink dangling
                let buf_id = buffers.allocate_output_item(
                    config_id,
                    slot_cfg,
                    Some(1),
                    BufferFilter::RejectAll,
                );
                GraphEdge::dangling_from_source(
                    belt_id,
                    GraphEndpoint::new(
                        GraphConnectionHandle::new(factory_node, GraphConnectionKind::Output, 0),
                        BufferRef::Buffer(buf_id),
                    ),
                )
            }
            "source" => {
                // Source dangling, sink connected to factory input
                let buf_id =
                    buffers.allocate_input_item(config_id, slot_cfg, BufferFilter::RejectAll);
                GraphEdge::dangling_to_sink(
                    belt_id,
                    GraphEndpoint::new(
                        GraphConnectionHandle::new(factory_node, GraphConnectionKind::Input, 0),
                        BufferRef::Buffer(buf_id),
                    ),
                )
            }
            "both" => GraphEdge::disconnected(belt_id),
            _ => unreachable!(),
        };

        let factory_arrays = FactoryArrays::new();

        let segment = Segment::new(
            vec![belt],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            buffers,
            vec![edge],
        );
        (segment, registry)
    }

    #[test]
    fn dangling_sink_belt_runs_without_panic() {
        let (mut segment, registry) = segment_with_dangling_belt("sink");
        let networks: Vec<&crate::power::PowerNetwork> = vec![];

        // Run for several ticks - belt should advance items without crashing
        // and wake propagation should skip the missing sink endpoint
        for _ in 0..10 {
            segment.prepare_sync_bitmaps();
            segment.run(&networks, &StackSizeConfig::default(), &registry);
        }

        // Belt should have executed (item stalled at front since no output)
        let belt = &segment.belts()[0];
        assert_eq!(
            belt.empty_space_front(),
            0,
            "item should stall at front on dangling-sink belt"
        );
    }

    #[test]
    fn dangling_source_belt_runs_without_panic() {
        let (mut segment, registry) = segment_with_dangling_belt("source");
        let networks: Vec<&crate::power::PowerNetwork> = vec![];

        // Run for several ticks - belt should advance items without crashing
        // and wake propagation should skip the missing source endpoint
        for _ in 0..10 {
            segment.prepare_sync_bitmaps();
            segment.run(&networks, &StackSizeConfig::default(), &registry);
        }

        // Belt has an output (factory input buffer) so item may have been transferred.
        // The key assertion is that no panic occurred from wake propagation on None source.
        let belt_id = factory_types::BeltId::new(0, 0);
        assert!(
            segment.belt_sleep_arrays().last_computed_tick(belt_id) > 0,
            "belt should have been executed at least once"
        );
    }

    #[test]
    fn disconnected_belt_runs_without_panic() {
        let (mut segment, registry) = segment_with_dangling_belt("both");
        let networks: Vec<&crate::power::PowerNetwork> = vec![];

        // Run for several ticks - belt should advance items without crashing
        // and wake propagation should skip both missing endpoints
        for _ in 0..10 {
            segment.prepare_sync_bitmaps();
            segment.run(&networks, &StackSizeConfig::default(), &registry);
        }

        // Belt should have executed (item stalled at front since no output)
        let belt = &segment.belts()[0];
        assert_eq!(
            belt.empty_space_front(),
            0,
            "item should stall at front on disconnected belt"
        );
    }
}
