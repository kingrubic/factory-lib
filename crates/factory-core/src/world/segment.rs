use crate::execution::{BatchExecutionMetrics, BatchSchedule, ExecutionStep};
use crate::fluid::{
    FluidBuffers, FluidNetwork, FluidNodeGraph, FluidTankArrays, PassiveFluidSourceArrays,
};
use crate::logistics::belt_endpoints::{BeltEndpoints, SinkEndpoint};
use crate::logistics::buffer::{BeltSource, BufferRef, ConnectionBuffer, ConnectionBufferArrays};
use crate::logistics::{
    Belt, BeltClassificationResult, BeltRunResult, BeltSleepArrays, RouterArrays, RouterInfo,
    SlotLimitConfigRegistry, StackSizeConfig, Storage, StorageArrays,
};
use crate::port::config::SlotBankConfig;
use crate::port::{
    CoreCorrelationId, CoreEffect, DepositBounce, PortObservable, SegmentPortState, SlotBankInfo,
    SlotInfo,
};
use crate::power::{PowerBufferArrays, PowerNetwork};
use crate::production::FactoryArrays;
use crate::utils::FlatVecMap;
use crate::utils::cache_tracking::ArenaLens;
use crate::utils::dense_map::DenseMap;
use crate::utils::packed_bitmap::PackedBitmap;
use crate::utils::{CacheTracking, TombstonedArrays, WakeableArrays};
use crate::world::graph::{GraphEdge, GraphNode};
pub use factory_types::NodeId;
use factory_types::{
    BeltId, DenseId, EntityKind, FactoryId, FluidNetworkId, ResearchTypeId, RouterId, SegmentId,
    SlotBankGeneration, SlotBankId, SlotBankRef, SlotId, StorageId, TICK_NEVER, Ticks,
};
use fixedbitset::FixedBitSet;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::{BTreeMap, HashMap};
use tracing::trace_span;

/// A deferred fluid network report collected during segment execution.
///
/// Accumulated in `Segment::fluid_reports` during `execute_factory_batch`,
/// then processed by Universe in `prepare_and_run_segment` after `run()` returns.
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

/// Maintains the `fluid_network_generations` sidecar after a
/// `DenseMap::allocate` call. Fresh slot → push `0`. Reused slot →
/// `wrapping_add(1)`. See `docs/claude/id-generation.md` for the `u16`
/// wraparound rationale.
///
/// Invariant: after this call, `generations.len() == entries.len()` of the
/// backing `DenseMap`.
#[inline]
pub(crate) fn bump_generation_on_allocate(generations: &mut Vec<u16>, id: FluidNetworkId) {
    let idx = id.to_index();
    if idx == generations.len() {
        generations.push(0);
    } else {
        debug_assert!(
            idx < generations.len(),
            "fluid_network_generations sidecar out of sync: idx={idx} len={}",
            generations.len(),
        );
        generations[idx] = generations[idx].wrapping_add(1);
    }
}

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
mod fluid;
mod graph_algorithms;
mod power;
mod queries;
#[cfg(all(test, feature = "sanity-check"))]
mod restore_tests;
mod sanity;
mod scalar_exec;
mod schedule;
mod topology;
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

/// Live (non-tombstoned) entity counts for one segment, one field per
/// `EntityKind` family plus the shared `SEGMENT_LOCAL_ID_CAP`.
///
/// Returned by `Segment::entity_counts`. Every field is a *live* count
/// (tombstoned slots excluded) — unlike the raw `*_count()` accessors that
/// report the high-water length. Use `headroom` to turn a count into the
/// remaining mint capacity for the entity-cap contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentEntityCounts {
    /// Live `FactoryArrays` rows.
    pub factory: usize,
    /// Live `BeltSleepArrays` rows.
    pub belt: usize,
    /// Live `RouterArrays` rows.
    pub router: usize,
    /// Live `StorageArrays` rows.
    pub storage: usize,
    /// Live `ConnectionBufferArrays` rows.
    pub connection_buffer: usize,
    /// Live `SlotBankArrays` rows.
    pub slot_bank: usize,
    /// Live `PowerBufferArrays` rows.
    pub power_buffer: usize,
    /// Live `FluidConsumerBufferArrays` rows.
    pub fluid_consumer_buffer: usize,
    /// Live `FluidProducerBufferArrays` rows.
    pub fluid_producer_buffer: usize,
    /// Live `FluidTankArrays` rows.
    pub fluid_tank: usize,
    /// Live `PassiveFluidSourceArrays` rows.
    pub fluid_source: usize,
    /// Live `FluidNodeGraph` nodes.
    pub fluid_node: usize,
    /// Live `fluid_networks` entries.
    pub fluid_network: usize,
    /// The shared per-family cap (`SEGMENT_LOCAL_ID_CAP`); identical for every
    /// field above.
    pub cap: usize,
}

impl SegmentEntityCounts {
    /// Returns the live count for a given `EntityKind`.
    pub fn get(&self, kind: EntityKind) -> usize {
        match kind {
            EntityKind::Factory => self.factory,
            EntityKind::Belt => self.belt,
            EntityKind::Router => self.router,
            EntityKind::Storage => self.storage,
            EntityKind::ConnectionBuffer => self.connection_buffer,
            EntityKind::SlotBank => self.slot_bank,
            EntityKind::PowerBuffer => self.power_buffer,
            EntityKind::FluidConsumerBuffer => self.fluid_consumer_buffer,
            EntityKind::FluidProducerBuffer => self.fluid_producer_buffer,
            EntityKind::FluidTank => self.fluid_tank,
            EntityKind::FluidSource => self.fluid_source,
            EntityKind::FluidNode => self.fluid_node,
            EntityKind::FluidNetwork => self.fluid_network,
        }
    }

    /// Returns the remaining mint capacity for a given `EntityKind` — how many
    /// more entities of that family this segment can hold before the
    /// `SEGMENT_LOCAL_ID_CAP` contract rejects the next mint. Saturating,
    /// so a (below-cap-unreachable) over-count yields `0` rather than wrapping.
    pub fn headroom(&self, kind: EntityKind) -> usize {
        self.cap.saturating_sub(self.get(kind))
    }
}

/// Outcome of a single compiled-mode tick ([`Segment::run_compiled`]).
///
/// The three variants correspond to the two decompile timings compiled mode
/// distinguishes: a **pre-apply** abort leaves the segment byte-identical to
/// its pre-tick state (the interpreted fallback then runs this tick), while a
/// **post-apply** decompile lets the compiled tick complete first (the tick has
/// advanced and side effects applied, so interpreted resumes *next* tick).
enum CompiledOutcome {
    /// Clean compiled tick; stay compiled.
    Ok,
    /// A pre-apply pre-check failed with no side effects (not even a tick
    /// advance). Decompile and run interpreted this same tick.
    AbortBeforeApply(super::compiled_state::DecompileReason),
    /// The compiled tick completed (tick advanced, side effects applied, any
    /// storage-push remainder landed in the frozen factory output buffer) but a
    /// runtime invariant requires decompile. Decompile without re-running
    /// interpreted; interpreted resumes next tick.
    DecompileAfterApply(super::compiled_state::DecompileReason),
}

/// A segment of the factory that can execute independently given borrowed boundary buffers.
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct Segment {
    /// This segment's ID (for SlotBankRef construction).
    id: SegmentId,
    /// Belts in this segment. Belts are AoS since it's a factorio-style implementation.
    pub(super) belts: Vec<Belt>,
    /// Storages in this segment.
    ///
    /// `StorageArrays` is a tombstoned SoA container with a
    /// per-slot generation sidecar. See [`crate::logistics::storage_arrays`]
    /// for the lifecycle atomicity contract; use `storages.add` / `.remove`
    /// / `.items_mut` rather than poking the field directly.
    pub(super) storages: StorageArrays,
    /// SoA router execution state (parallel arrays for hot-path performance).
    pub(super) router_arrays: RouterArrays,
    /// Segment-local **consumer-agnostic** power buffers: placeable
    /// energy stores charged ∝ satisfaction, drained by out-of-core consumers
    /// through generation-gated best-effort drains. No consumer identity, no
    /// reservation state in core. See `crate::power::power_buffer`.
    pub(super) power_buffer_arrays: PowerBufferArrays,
    /// Segment-local fluid buffers for factory fluid I/O.
    pub(super) fluid_buffers: FluidBuffers,
    /// Fluid networks owned by this segment.
    ///
    /// **DenseMap** (Vec-backed sparse ID store) for two reasons:
    /// - Deterministic iteration order on the tick path. The fluid phase in
    ///   `batch_exec.rs` iterates this map to advance networks, collect
    ///   dirty IDs, and wake blocked factories; HashMap iteration would be
    ///   seeded per-process and desync lockstep peers.
    /// - Matches how power networks are stored (`DenseMap` on `World`).
    ///   DenseMap is the right storage for this access pattern (sparse
    ///   monotonic `u16` IDs, O(1) lookup, cache-friendly iteration,
    ///   idiomatic across the rest of the crate).
    pub(super) fluid_networks: DenseMap<FluidNetworkId, FluidNetwork>,
    /// Per-slot generation sidecar for `fluid_networks`. Indexed by
    /// `FluidNetworkId::to_index()`. Grows in lockstep with
    /// `fluid_networks.entries`; a fresh slot starts at `0`, and every reuse
    /// of a freed slot via `FluidNetAlloc::allocate` increments its entry
    /// (`wrapping_add(1)`). Used by `Universe::validate_fluid_network_ref` to
    /// reject wire requests whose claimed generation is stale. Bumps only on
    /// free+reuse — merges do not bump the survivor.
    pub(super) fluid_network_generations: Vec<u16>,
    /// Fluid tank SoA arrays for tanks on this segment's networks.
    pub(super) fluid_tanks: FluidTankArrays,
    /// Fluid passive source SoA arrays for sources on this segment's networks.
    pub(super) fluid_sources: PassiveFluidSourceArrays,
    /// Fluid node graph (topology + entity attachments) for this segment.
    pub(super) fluid_node_graph: FluidNodeGraph,
    /// SoA factory execution state (parallel arrays for hot-path performance).
    pub(super) factory_arrays: FactoryArrays,
    /// Unified connection buffer arrays for all belt endpoints.
    pub(super) connection_buffers: ConnectionBufferArrays,
    /// SoA belt sleep/wake state (parallel arrays for hot-path performance).
    pub(super) belt_sleep_arrays: BeltSleepArrays,
    /// Current simulation tick (for lazy evaluation scheduling).
    pub(super) current_tick: Ticks,

    // === Execution Order (derived — rebuilt on deserialization) ===
    /// Pre-computed topological execution order (sources first, sinks last).
    /// Used for building batch schedule.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) execution_order: Vec<ExecutionStep>,
    /// If true, execution_order needs to be recomputed (topology changed).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) order_dirty: bool,

    // === Segment-Local Consumer Logistics (for parallel execution) ===
    /// Segment-local belt-coupled **core port endpoint**: slot-bank
    /// storage + the generic effect-apply queue.
    ///
    /// `pub` (not `pub(super)`) because the `factory_drone::SpatialSim`
    /// cancel lane accesses this field directly cross-crate (disjoint
    /// field borrow — `seg.port_state.slot_banks_mut()`).
    pub port_state: SegmentPortState,
    // Segment-local **scheduler-facing** state (`SegmentSpatialState` =
    // consumer IPC queues + the pending-request reservation ledger) does
    // not live on `Segment` — it lives in `SpatialSim.segment_spatial`
    // keyed by `SegmentId`, so the serialized `Segment` is consumer-free.

    // === Batch Execution (derived — rebuilt on deserialization) ===
    /// Pre-computed batch schedule for grouping independent components.
    /// Rebuilt when topology changes (alongside execution_order).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) batch_schedule: BatchSchedule,
    /// Accumulated metrics for batch execution (reset manually or per-run).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) batch_metrics: BatchExecutionMetrics,
    /// **Tick-time** wake channel — the per-segment per-tick log of
    /// [`PortObservable`] events from tick-time wake sites (the
    /// observable carries transition bits + field values).
    ///
    /// **Counterpart**: the commit-time half lives on
    /// `crate::world::mutation::CommitResult.port_observables` (a
    /// return-value field on the bare commit path; bare callers
    /// ignore it harmlessly). Same observable type, two different
    /// ownership/drain regimes — split because commingling on
    /// `Segment` leaked across bare-commit boundaries and tripped the
    /// `SpatialSim::pre_core` sanity-check.
    ///
    /// **Tick-time push sites (2)**:
    /// * `wake_slot_neighbors` upstream branch (only when
    ///   `wake_upstream == became_non_full` is true at the per-slot
    ///   destructive consume).
    /// * `wake_slot_bank` (unconditional per call, sole caller
    ///   `prepare_and_run_segment` for power-buffer-charged slot banks).
    ///
    /// **Drain**: `factory_drone::SpatialSim::post_core` calls
    /// `take_port_observables()` per segment before
    /// `generate_demand_requests` reads spatial `is_awake`, and
    /// applies the spatial-side slot-bank wake
    /// per event.
    ///
    /// Empty at every tick boundary by construction (filled in
    /// `run_closed_tick_core_wave`, drained in `post_core`, both
    /// inside one `CompositionDriver::run`). `#[rkyv(with = Skip)]`
    /// ⇒ excluded from snapshot / save / `state_hash`. The
    /// sanity-check assert in `SpatialSim::pre_core`
    /// enforces "empty at tick start" via
    /// [`Self::port_observables_len_for_sanity_check`].
    ///
    /// **Visibility**: `pub(super)` for core-local push callers; the
    /// cross-crate drain uses the `pub fn take_port_observables(&mut self)`
    /// method accessor below, not a `pub` field.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) port_observables: Vec<PortObservable>,
    /// Channel-ownership debug counter for [`Self::take_port_observables`].
    /// Counts per-tick drains; reset
    /// by [`Self::reset_per_tick_drain_counters`] (driver-invoked via
    /// [`crate::world::Universe::reset_per_tick_segment_drain_counters`]
    /// at tick start). A second tick-time call fires `debug_assert!`
    /// pointing at the channel-ownership contract: each core→addon
    /// channel has **exactly one** consuming addon per orchestrator
    /// tick (see `factory_drone::composition::Addon`); a second
    /// drainer silently gets an empty Vec (`mem::take` semantics)
    /// without this guard. `#[cfg(debug_assertions)]` — zero release
    /// cost. `#[rkyv(with = Skip)]` — excluded from save / `state_hash`
    /// (transient runtime invariant, not part of canonical state).
    /// Plain `u8` (not `AtomicU8`): increment+drain takes `&mut self`,
    /// reset takes `&mut self` after locking the parent `Mutex<Segment>`.
    #[cfg(debug_assertions)]
    #[rkyv(with = rkyv::with::Skip)]
    port_observables_drain_count: u8,
    /// The per-tick applied-withdraw log — one
    /// `(SlotBankId, SlotBankGeneration)` record per `CoreEffect::PortWithdraw`
    /// the wave-head [`Self::apply_due_port_effects`] applied. The record
    /// is the withdrawn-from supplier slot bank plus the ABA stamp the apply
    /// arm already validated (`slot_bank_aba_ok`); the spatial addon
    /// re-snapshots that slot bank's capacity live in `post_core`, so the
    /// log carries only the identity, not captured field values. Sibling
    /// channel to [`Self::port_observables`] with the same lifecycle:
    /// filled during `run_closed_tick_core_wave` (the wave-head apply),
    /// drained once per tick by the spatial addon's `post_core`
    /// (`take_applied_port_withdraws()` →
    /// `segment_spatial_state::rebuild_pickup_broadcasts`), empty at every
    /// tick boundary by construction.
    ///
    /// Feeds the **advisory** supplier-cache freshness rebroadcast; the
    /// ordering-critical signal is the post-Dispatch transport-agent-count read
    /// (PUSH race surface), and the cargo over-commit gate is the
    /// commit-time reservation, not this channel.
    ///
    /// `#[rkyv(with = Skip)]` ⇒ excluded from snapshot / save /
    /// `state_hash` (pure within-tick scratch). The sanity-check assert
    /// in `SpatialSim::pre_core` enforces "empty at tick start" via
    /// [`Self::applied_port_withdraws_len_for_sanity_check`].
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) applied_port_withdraws: Vec<(SlotBankId, SlotBankGeneration)>,
    /// Channel-ownership debug counter for
    /// [`Self::take_applied_port_withdraws`] (same shape as
    /// [`Self::port_observables_drain_count`]). Reset by
    /// [`Self::reset_per_tick_drain_counters`].
    #[cfg(debug_assertions)]
    #[rkyv(with = rkyv::with::Skip)]
    applied_port_withdraws_drain_count: u8,
    /// The per-tick deposit-bounce log — one [`DepositBounce`] record per
    /// `CoreEffect::PortDeposit` the wave-head
    /// [`Self::apply_due_port_effects`] could not land because the
    /// demander slot was **re-typed** since the flight was scheduled
    /// (live slot, wrong item type). The deposit-side analog of
    /// [`Self::applied_port_withdraws`]: on a bounce the deposit
    /// applies no `add_items` and skips the wake, reporting here instead
    /// of committing a cross-item phantom. Filled during
    /// `run_closed_tick_core_wave` (the wave-head apply), drained once
    /// per tick by the spatial addon's `post_core`
    /// (`take_deposit_bounces()` → the server-authoritative
    /// bounce-react: PUSH carry-home redirect / PULL drop; the client
    /// drains-and-discards, reacting to the wire `BouncedRedeposit`
    /// instead), empty at every tick boundary by construction.
    ///
    /// `#[rkyv(with = Skip)]` ⇒ excluded from snapshot / save /
    /// `state_hash` (pure within-tick scratch). The sanity-check assert
    /// in `SpatialSim::pre_core` enforces "empty at tick start" via
    /// [`Self::deposit_bounces_len_for_sanity_check`].
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) deposit_bounces: Vec<DepositBounce>,
    /// Channel-ownership debug counter for
    /// [`Self::take_deposit_bounces`] (same shape as
    /// [`Self::applied_port_withdraws_drain_count`]). Reset by
    /// [`Self::reset_per_tick_drain_counters`].
    #[cfg(debug_assertions)]
    #[rkyv(with = rkyv::with::Skip)]
    deposit_bounces_drain_count: u8,
    /// The per-tick withdraw-bounce log — one [`CoreCorrelationId`] per
    /// `CoreEffect::PortWithdraw` the wave-head
    /// [`Self::apply_due_port_effects`] could not apply because the
    /// supplier slot was **re-typed** since the flight was scheduled (the
    /// cross-item withdraw guard). The supplier-side analog of
    /// [`Self::deposit_bounces`]: on a bounce the withdraw
    /// removes nothing and releases the stale outgoing reservation,
    /// reporting the bare `correlation` here so the spatial addon can
    /// sweep the paired (still-pending, future-keyed) `PortDeposit` before
    /// it fabricates phantom cargo at the demander. Only the correlation
    /// is needed — the addon recovers the demander segment from its flight
    /// row. Filled during `run_closed_tick_core_wave`, drained once per
    /// tick by the addon's `post_core` (`take_withdraw_bounces()`), empty
    /// at every tick boundary by construction.
    ///
    /// `#[rkyv(with = Skip)]` ⇒ excluded from snapshot / save /
    /// `state_hash`. The `SpatialSim::pre_core` sanity-check enforces
    /// "empty at tick start" via
    /// [`Self::withdraw_bounces_len_for_sanity_check`].
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) withdraw_bounces: Vec<CoreCorrelationId>,
    /// Channel-ownership debug counter for
    /// [`Self::take_withdraw_bounces`]. Reset by
    /// [`Self::reset_per_tick_drain_counters`].
    #[cfg(debug_assertions)]
    #[rkyv(with = rkyv::with::Skip)]
    withdraw_bounces_drain_count: u8,
    /// Pre-computed upstream belts for each factory (edges where to.node == Factory(id)).
    /// Indexed by FactoryId.0 for O(1) lookup, replacing O(E) edge scans.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) factory_to_upstream_belts: FlatVecMap<BeltId>,
    /// Pre-computed downstream belts for each factory (edges where from.node == Factory(id)).
    /// Indexed by FactoryId.0 for O(1) lookup, replacing O(E) edge scans.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) factory_to_downstream_belts: FlatVecMap<BeltId>,
    /// Pre-computed upstream belts for each storage (edges where to.node == Storage(id)).
    /// Indexed by StorageId.idx() for O(1) lookup, replacing O(E) edge scans.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) storage_to_upstream_belts: FlatVecMap<BeltId>,
    /// Pre-computed downstream belts for each storage (edges where from.node == Storage(id)).
    /// Indexed by StorageId.idx() for O(1) lookup, replacing O(E) edge scans.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) storage_to_downstream_belts: FlatVecMap<BeltId>,
    /// Pre-computed upstream belts for each router (edges where to.node == Router(id)).
    /// Indexed by RouterId.idx() for O(1) lookup, replacing O(E) edge scans.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) router_to_upstream_belts: FlatVecMap<BeltId>,
    /// Pre-computed downstream belts for each router (edges where from.node == Router(id)).
    /// Indexed by RouterId.idx() for O(1) lookup, replacing O(E) edge scans.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) router_to_downstream_belts: FlatVecMap<BeltId>,
    /// Reusable belt classification result (avoids per-tick allocation).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) belt_classification: BeltClassificationResult,
    /// Reusable buffer for belt I/O results (avoids per-tick allocation).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) belt_io_results: Vec<(BeltId, BeltRunResult)>,
    /// Reusable scratch bitset for fast-forward completed factory tracking.
    /// Avoids per-batch allocation in `execute_factory_batch`.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) ff_completed_scratch: FixedBitSet,
    /// Reusable scratch vectors for factory batch partition phase.
    /// Avoids per-batch allocation in `execute_factory_batch`.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) factory_completing_scratch: Vec<FactoryId>,
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) factory_idle_scratch: Vec<FactoryId>,
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) factory_mid_cycle_scratch: Vec<FactoryId>,
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) factory_no_power_scratch: Vec<FactoryId>,
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) factory_mid_cycle_sat_scratch: Vec<(FactoryId, u64)>,
    /// Factories that completed their cycle but couldn't emit (output blocked).
    /// Persists across ticks so the partition logic routes them back to
    /// `completing_this_tick` for emission retry instead of `process_idle_factories`.
    /// Serialized (not skipped) because losing it causes product loss on restore.
    pub(super) emission_pending: PackedBitmap,

    // === Power Satisfaction ===
    /// Cached network satisfaction ratios (0-1024), indexed by PowerNetworkId.
    /// Updated by Universe before each run() call.
    pub(super) network_satisfactions: Vec<u64>,
    /// Cumulative power delivered per network at current tick.
    /// Indexed by PowerNetworkId. Updated by Universe before each run() call.
    pub(super) network_power_delivered: Vec<u64>,
    /// True when `cache_network_state_from_refs` was called (Universe path).
    /// When false, `run_batched` rebuilds from the networks slice each tick.
    network_power_delivered_set_by_world: bool,

    // === Fluid Execution Caches (derived — rebuilt each tick from owned networks) ===
    /// Cached fluid satisfaction ratios, indexed by FluidNetworkId.
    /// Rebuilt at the start of each `run_batched()` from `self.fluid_networks`.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) fluid_satisfactions: Vec<u64>,
    /// Cumulative fluid delivered per network at current tick.
    /// Rebuilt at the start of each `run_batched()` from `self.fluid_networks`.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) fluid_delivered: Vec<u64>,
    /// Net pool drain rate per network in FLUID_SCALE units.
    /// Rebuilt at the start of each `run_batched()` from `self.fluid_networks`.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) fluid_pool_drain_rates: Vec<u64>,
    /// Reusable scratch buffers for fluid flow phase (avoids per-tick allocation).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) fluid_drain_totals: Vec<u64>,
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) fluid_drain_accepted: Vec<u64>,
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) fluid_drain_remaining: Vec<u64>,
    /// Accumulates actual (capacity-clamped) consumer fills per network during
    /// `flush_consumers`. Withdrawn from pools in `run_fluid_post_execution`.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) delivery_fill_totals: Vec<u64>,
    /// Deferred fluid network reports from batch execution.
    /// Accumulated during `execute_factory_batch` Phase 4, processed after `run()`.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) fluid_reports: Vec<FluidReport>,
    /// Tracks which factories have had their fluid production rate reported to
    /// the network.  Production is reported only after the first cycle completes
    /// and fluid is actually deposited (deferred reporting).  Persistent so that
    /// offline reports are emitted correctly after reload.
    pub(super) fluid_production_reported: PackedBitmap,
    /// Reusable scratch for fluid wake/satisfaction-changed network IDs.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) fluid_networks_scratch: Vec<FluidNetworkId>,
    /// Reusable scratch for a second set of fluid network IDs (e.g., networks_changed).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) fluid_networks_scratch2: Vec<FluidNetworkId>,
    /// Segment-local research point accumulator for the current tick.
    /// Incremented during factory cycle completions, cleared at tick start.
    /// Read by Universe after segment execution to merge into global accumulator.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) research_counters: DenseMap<ResearchTypeId, u64>,
    /// Bitmap of research type IDs that are currently at their cap.
    /// Set by Universe before each `run()` call. Factories producing a blocked
    /// research type are treated as output-blocked.
    research_blocked: PackedBitmap,

    // === Unified Graph Representation ===
    /// Unified graph edges including router connections.
    /// This is the primary source of truth for topology; edges and router belt lists
    /// are derived caches.
    pub(super) graph_edges: Vec<GraphEdge>,
    /// Maps belt ID index to graph edge index for O(1) lookup.
    /// Indexed by `BeltId.idx()`. `NO_EDGE` sentinel means no edge for that belt slot.
    pub(super) belt_to_graph_edge: Vec<usize>,
    /// Maps slot to execution order index for O(1) wake bitmap lookup.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) slot_to_order_index: HashMap<(SlotBankId, SlotId), usize>,
    /// Precomputed input belts for each slot (belts that feed into slot).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) slot_input_belts: HashMap<(SlotBankId, SlotId), Vec<BeltId>>,
    /// Precomputed output belts for each slot (belts that slot feeds into).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) slot_output_belts: HashMap<(SlotBankId, SlotId), Vec<BeltId>>,

    // === Pre-computed Belt Endpoint Flags (derived — rebuilt on deserialization) ===
    /// Cached bitmap: belt at index `bid.idx()` has an input source.
    /// Rebuilt when topology changes (in `recompute_execution_order`).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) belt_has_input_cache: PackedBitmap,
    /// Cached bitmap: belt at index `bid.idx()` has an output sink.
    /// Rebuilt when topology changes (in `recompute_execution_order`).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) belt_has_output_cache: PackedBitmap,
    /// Cached belt I/O endpoint and wake data, indexed by `BeltId.idx()`.
    /// Rebuilt when topology changes (in `recompute_execution_order`).
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) belt_io_topology_cache: Vec<BeltIoTopologyCacheEntry>,

    // === Per-Tick Sync Bitmaps (derived — rebuilt on deserialization) ===
    /// Factories that executed this tick. Cleared at the start of each run().
    /// Read by batch_exec (for due-set filtering) and by the client caching layer.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) sync_executed_factories: PackedBitmap,
    /// Belts that executed this tick. Cleared at the start of each run().
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) sync_executed_belts: PackedBitmap,
    /// Routers that executed this tick. Cleared at the start of each run().
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) sync_executed_routers: PackedBitmap,
    /// Factories whose power or fluid satisfaction changed this tick (may overlap with executed).
    /// Set by the power phase before run(), cleared at the start of each run().
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) sync_satisfaction_changed: PackedBitmap,
    /// Per-segment client-cache tracking signal bundle: dirty +
    /// removed bitmaps for every entity kind, plus the recipe-resize-
    /// only `factory_buffer_ids_changed` bitmap. See
    /// [`CacheTracking`] for the full table. Disjoint from the
    /// `sync_executed_*` execution dispatch tables above (mutation-time
    /// dirty marks must NOT cause spurious execution).
    ///
    /// Lifecycle: resized (not cleared) in `prepare_sync_bitmaps` so
    /// mutation-time bits set before `run()` survive, then cleared in
    /// `clear_dirty_bitmaps` after `sync_entities` consumes them.
    /// Server-only builds (no `client-cache-tracking` feature) compile
    /// every mutator on this struct to a no-op and pay only the ~288
    /// bytes/segment of empty bitmap headers.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) cache_tracking: CacheTracking,

    // === Compiled Execution State ===
    /// State for compiled (mega-factory) execution mode.
    /// When Some, segment is in compiled mode and skips intermediate factory execution.
    ///
    /// **Persisted.** Rides the save blob and the welcome/full-resync
    /// `Segment` snapshot (rkyv-derived, NOT `Skip`ped) and is included in
    /// `PartialEq`/`state_hash` so peers must agree on compile status — a
    /// replicated compile trigger flips both peers at the same apply tick, and
    /// every decompile is deterministic sim-internal logic. Restore trusts the
    /// serialized value (eligibility invariance under compiled execution); see
    /// `debug_assert_restored_compiled_eligibility`.
    compiled_state: Option<super::compiled_state::CompiledSegmentState>,

    /// Standing compile intent: `OneShot` (default) or `Sticky`. **NOT inside
    /// `compiled_state`** — it must survive decompile so a sticky segment can
    /// deterministically re-attempt compilation while interpreted.
    ///
    /// **Persisted + replicated** (archived, NOT `Skip`ped): included in
    /// `PartialEq`/`eq_diff`/`state_hash` (peers must agree) and rides the
    /// welcome/full-resync `Segment` bundle wholesale — restore/late-join
    /// inherit the intent with no separate resync path. Armed by
    /// `CompileSegment { sticky: true }`; cleared only by an explicit
    /// `DecompileSegment` op (every sim-internal decompile leaves it set). See
    /// [`CompileIntent`](super::compiled_state::CompileIntent).
    compile_intent: super::compiled_state::CompileIntent,

    /// Depletion horizon: the earliest tick at which a finite
    /// `ExternalInput` storage could deplete and force a `SourceInputDepleted`
    /// decompile. `TICK_NEVER` when the segment is not compiled or has no
    /// external inputs. **Determinism-inert derived data** — recomputed at
    /// compile / restore / storage-mutation, so it is `Skip`ped by rkyv AND
    /// excluded from `PartialEq`/hash (the #219 precondition: the moment this
    /// gates execution or triggers decompile it must instead become
    /// hashed/serialized state). In v1 it is a scheduling/UX projection only:
    /// the authoritative conservation backstop is `run_compiled`'s per-tick
    /// pre-checks, which run every tick regardless of this value.
    #[rkyv(with = rkyv::with::Skip)]
    compiled_depletion_check_at: Ticks,

    /// Per-tick decompile-event log: every `decompile()` that
    /// actually flips a compiled segment back to interpreted pushes its
    /// `DecompileReason` here. Both peers compute decompiles identically
    /// (replicated compile trigger + deterministic runtime/mutation
    /// decompiles), so this is mirror-reproduced — no wire. Lifecycle mirrors
    /// the cache-tracking dirty bitmaps: mutation-time reasons (the coarse
    /// hook / power-topology hook, applied BEFORE `prepare_sync_bitmaps`)
    /// must survive prepare, so this is NOT cleared there — the consumer
    /// drains it (`take_decompile_events`) after reading. Transient per-tick
    /// output: `Skip`ped and excluded from `PartialEq`/hash.
    #[rkyv(with = rkyv::with::Skip)]
    sync_decompile_events: Vec<super::compiled_state::DecompileReason>,

    /// Per-tick compile-event log: the mirror of `sync_decompile_events`.
    /// Every `compile()` that actually flips an interpreted segment to
    /// compiled pushes its `CompileTrigger` here (past the no-op guard). Drained
    /// per tick — before the decompile drain — into
    /// `ClientOutput::SegmentCompiled` (networked mirror) /
    /// `LocalClientEvent::SegmentCompiled` (listen host), discarded on a
    /// dedicated server. Both peers compute the same compiles, so this is
    /// mirror-reproduced — no wire. Same lifecycle as the decompile log:
    /// mutation-time triggers (the commit choke point's `UserRequested`
    /// compile) must survive `prepare_sync_bitmaps`, so this is NOT cleared
    /// there; the consumer drains it. Transient per-tick output: `Skip`ped and
    /// excluded from `PartialEq`/hash.
    #[rkyv(with = rkyv::with::Skip)]
    sync_compile_events: Vec<super::compiled_state::CompileTrigger>,

    // === Compiled-mode scratch (transient, refilled in run_compiled) ===
    /// Per-tick push sequence in apply order: one `(storage, item_type,
    /// quantity)` per completer output, appended in completer × output order —
    /// exactly the order the apply pass will push. Held on `Segment` so the Vec
    /// capacity persists across ticks. Stable-sorted by `StorageId` just before
    /// the 3a admission pre-check so each storage's pushes form a contiguous run
    /// still in apply order; `Storage::can_accept_all` then replays that run and
    /// so cannot drift from the executor (a per-`(storage, item_type)`
    /// check double-counts empty slots shared by distinct item types). Cleared
    /// at the start and end of each `run_compiled` call; meaningful only inside.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) compiled_push_sequence: Vec<(StorageId, factory_types::ItemType, u16)>,
    /// Per-tick cumulative drain demand by `(storage, item_type)`, aggregated
    /// via `add_demand`. Drain availability is order-independent (each item type
    /// draws from its own slots), so — unlike the push side — this needs no
    /// ordered replay. Sorted by key (binary-search insert); same
    /// clear-at-start-and-end lifecycle as the other compiled scratch.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) compiled_drain_demand: Vec<((StorageId, factory_types::ItemType), u32)>,
    /// Per-tick list of factories that complete a cycle this tick. In
    /// `executed_factories` order (which is sorted by `FactoryId.idx()`),
    /// so iteration is deterministic. Cleared at the start and end of
    /// each `run_compiled` call.
    #[rkyv(with = rkyv::with::Skip)]
    pub(super) compiled_completers: Vec<FactoryId>,
}

impl Segment {
    /// Test/debug helper: returns the names of `Segment` fields whose values
    /// differ between `self` and `other`, using the same set of fields as
    /// `PartialEq`. Empty slice means the segments are equal. Useful for
    /// narrowing down snapshot / determinism round-trip test failures.
    pub fn eq_diff(&self, other: &Self) -> Vec<&'static str> {
        let mut diffs = Vec::new();
        if self.current_tick != other.current_tick {
            diffs.push("current_tick");
        }
        if self.belts != other.belts {
            diffs.push("belts");
        }
        if self.storages != other.storages {
            diffs.push("storages");
        }
        if self.factory_arrays != other.factory_arrays {
            diffs.push("factory_arrays");
        }
        if self.router_arrays != other.router_arrays {
            diffs.push("router_arrays");
        }
        if self.belt_sleep_arrays != other.belt_sleep_arrays {
            diffs.push("belt_sleep_arrays");
        }
        if self.connection_buffers != other.connection_buffers {
            diffs.push("connection_buffers");
        }
        if self.power_buffer_arrays != other.power_buffer_arrays {
            diffs.push("power_buffer_arrays");
        }
        if self.network_satisfactions != other.network_satisfactions {
            diffs.push("network_satisfactions");
        }
        if self.network_power_delivered != other.network_power_delivered {
            diffs.push("network_power_delivered");
        }
        if self.fluid_buffers != other.fluid_buffers {
            diffs.push("fluid_buffers");
        }
        if self.fluid_networks != other.fluid_networks {
            diffs.push("fluid_networks");
        }
        if self.port_state != other.port_state {
            diffs.push("port_state");
        }
        if self.compiled_state != other.compiled_state {
            diffs.push("compiled_state");
        }
        if self.compile_intent != other.compile_intent {
            diffs.push("compile_intent");
        }
        diffs
    }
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
            && self.power_buffer_arrays == other.power_buffer_arrays
            && self.network_satisfactions == other.network_satisfactions
            && self.network_power_delivered == other.network_power_delivered

            // Fluid state — buffers AND networks. `fluid_networks` carries
            // conserved pool stock + the lazily-committed, tick-stamped delivery
            // counter (rebased at decompile); it rides the rkyv archive
            // and therefore `state_hash`, so structural equality must cover it
            // too (else `assert_worlds_eq` is vacuous for the freeze/rebase).
            && self.fluid_buffers == other.fluid_buffers
            && self.fluid_networks == other.fluid_networks

            // Consumer logistics state (port endpoint only; the
            // scheduler-facing `SegmentSpatialState` lives on
            // `SpatialSim.segment_spatial`).
            && self.port_state == other.port_state

            // Compiled-mode state: persisted + replicated, so peers
            // must agree on compile status. `CompiledSegmentState: PartialEq`.
            && self.compiled_state == other.compiled_state

            // Standing compile intent: persisted + replicated (survives
            // decompile), so peers must agree — a sticky segment recompiles
            // deterministically off it.
            && self.compile_intent == other.compile_intent

        // Note: We intentionally skip:
        // - execution_order, wake_bitmap, order_dirty (derived from topology)
        // - *_to_order_index maps (cached indices)
        // - batch_schedule, batch_metrics (execution optimization, not state)
        // - factory_to_upstream_belts, factory_to_downstream_belts (cached)
        // - storage_to_upstream_belts, storage_to_downstream_belts (cached)
        // - router_to_upstream_belts, router_to_downstream_belts (cached)
        // - graph_edges, belt_to_graph_edge (topology, should be same by construction)
        // - belt_has_input_cache, belt_has_output_cache, belt_io_topology_cache (cached topology)
        // - slot_* maps (cached topology)
        // - ff_completed_scratch, factory_*_scratch (reusable scratch buffers, not state)
        // - emission_pending is NOT skipped — it is persistent cross-tick state (serialized)
        // - compiled_state is NOT skipped — persisted + replicated, compared above
        // - compile_intent is NOT skipped — persisted + replicated, compared above
        // - compiled_depletion_check_at, sync_decompile_events, sync_compile_events
        //   (determinism-inert derived/per-tick data — recomputed/reproduced
        //   on both peers, never hashed or serialized; see their field docs)
    }
}

impl Segment {
    /// Creates a new segment with an assigned ID.
    ///
    /// Factories and routers must be created with their respective arrays before calling this.
    /// The factory_arrays and router_arrays parameters should contain the execution state.
    ///
    /// The segment_id is used for constructing SlotBankRef when adding slot banks.
    pub fn with_id(
        segment: SegmentId,
        belts: Vec<Belt>,
        factory_arrays: FactoryArrays,
        router_arrays: RouterArrays,
        storages: Vec<Storage>,
        connection_buffers: ConnectionBufferArrays,
        graph_edges: Vec<GraphEdge>,
    ) -> Self {
        // Entity-cap gate: every caller-supplied collection must be
        // within the per-family cap. The `belt_sleep_arrays`/`storage_arrays`
        // append loops below (and the pre-built factory/router/buffer arrays)
        // would wrap past the `u16::MAX` `NONE` sentinel on an over-cap input,
        // silently corrupting the id space. A release-mode `assert!` (not
        // `debug_assert!`) makes that loud at the corruption point on this cold
        // construction path. `insert_segment_internal` re-validates at attach.
        const CAP: usize = factory_types::SEGMENT_LOCAL_ID_CAP;
        assert!(
            belts.len() <= CAP,
            "Segment::with_id: {} belts exceeds SEGMENT_LOCAL_ID_CAP ({CAP})",
            belts.len(),
        );
        assert!(
            storages.len() <= CAP,
            "Segment::with_id: {} storages exceeds SEGMENT_LOCAL_ID_CAP ({CAP})",
            storages.len(),
        );
        assert!(
            factory_arrays.len() <= CAP,
            "Segment::with_id: {} factories exceeds SEGMENT_LOCAL_ID_CAP ({CAP})",
            factory_arrays.len(),
        );
        assert!(
            router_arrays.len() <= CAP,
            "Segment::with_id: {} routers exceeds SEGMENT_LOCAL_ID_CAP ({CAP})",
            router_arrays.len(),
        );
        assert!(
            connection_buffers.len() <= CAP,
            "Segment::with_id: {} connection buffers exceeds SEGMENT_LOCAL_ID_CAP ({CAP})",
            connection_buffers.len(),
        );

        // Build belt-to-graph-edge index (dense Vec indexed by BeltId.idx())
        let mut belt_to_graph_edge: Vec<usize> = vec![NO_EDGE; belts.len()];
        for (idx, edge) in graph_edges.iter().enumerate() {
            if edge.belt.idx() < belt_to_graph_edge.len() {
                belt_to_graph_edge[edge.belt.idx()] = idx;
            }
        }

        let belt_count = belts.len();
        let factory_count = factory_arrays.len();
        let router_count = router_arrays.len();

        // Initialize belt sleep arrays with default state (wake at tick 1).
        // current_tick = 0 during construction, so wake_at = 1, lct = 0.
        let mut belt_sleep_arrays = BeltSleepArrays::new();
        for _belt in &belts {
            belt_sleep_arrays.add(0);
        }

        let mut storage_arrays = StorageArrays::new();
        for s in storages {
            storage_arrays.add(s);
        }

        let mut segment = Self {
            id: segment,
            belts,
            storages: storage_arrays,
            router_arrays,
            power_buffer_arrays: PowerBufferArrays::new(),
            fluid_buffers: FluidBuffers::new(),
            fluid_networks: DenseMap::new(),
            fluid_network_generations: Vec::new(),
            fluid_tanks: FluidTankArrays::new(),
            fluid_sources: PassiveFluidSourceArrays::new(),
            fluid_node_graph: FluidNodeGraph::new(),
            factory_arrays,
            connection_buffers,
            belt_sleep_arrays,
            current_tick: 0,
            // Execution order (will be computed below)
            execution_order: Vec::new(),
            order_dirty: true,
            // Segment-local consumer logistics (port endpoint only; the
            // scheduler-facing spatial state lives on
            // `SpatialSim.segment_spatial`).
            port_state: SegmentPortState::new(),
            // Batch execution (will be computed below alongside execution_order)
            batch_schedule: BatchSchedule::default(),
            batch_metrics: BatchExecutionMetrics::default(),
            // Tick-time wake channel. Tick-time pushes only —
            // commit-time observables ride
            // `CommitResult.port_observables` (return-value Vec).
            // Empty at every tick boundary; drained in
            // `SpatialSim::post_core` via `take_port_observables()`.
            port_observables: Vec::new(),
            #[cfg(debug_assertions)]
            port_observables_drain_count: 0,
            // Per-tick applied-withdraw log (sibling channel to
            // `port_observables`, same lifecycle — filled by the
            // wave-head apply, drained in `SpatialSim::post_core`).
            applied_port_withdraws: Vec::new(),
            #[cfg(debug_assertions)]
            applied_port_withdraws_drain_count: 0,
            // Per-tick deposit-bounce log, sibling of
            // `applied_port_withdraws`, same lifecycle.
            deposit_bounces: Vec::new(),
            #[cfg(debug_assertions)]
            deposit_bounces_drain_count: 0,
            // Per-tick withdraw-bounce log, sibling of
            // `deposit_bounces`, same lifecycle.
            withdraw_bounces: Vec::new(),
            #[cfg(debug_assertions)]
            withdraw_bounces_drain_count: 0,
            // Entity-to-belt indices (will be computed below)
            factory_to_upstream_belts: FlatVecMap::new(),
            factory_to_downstream_belts: FlatVecMap::new(),
            storage_to_upstream_belts: FlatVecMap::new(),
            storage_to_downstream_belts: FlatVecMap::new(),
            router_to_upstream_belts: FlatVecMap::new(),
            router_to_downstream_belts: FlatVecMap::new(),
            belt_classification: BeltClassificationResult::default(),
            belt_io_results: Vec::new(),
            ff_completed_scratch: FixedBitSet::new(),
            factory_completing_scratch: Vec::new(),
            factory_idle_scratch: Vec::new(),
            factory_mid_cycle_scratch: Vec::new(),
            factory_no_power_scratch: Vec::new(),
            factory_mid_cycle_sat_scratch: Vec::new(),
            emission_pending: PackedBitmap::default(),
            // Power satisfaction (populated by Universe before run)
            network_satisfactions: Vec::new(),
            network_power_delivered: Vec::new(),
            network_power_delivered_set_by_world: false,
            // Fluid execution caches (rebuilt each tick from owned networks)
            fluid_satisfactions: Vec::new(),
            fluid_delivered: Vec::new(),
            fluid_pool_drain_rates: Vec::new(),
            // Fluid flow phase scratch buffers (reused across ticks)
            fluid_drain_totals: Vec::new(),
            fluid_drain_accepted: Vec::new(),
            fluid_drain_remaining: Vec::new(),
            delivery_fill_totals: Vec::new(),
            // Fluid reports (deferred during batch execution)
            fluid_reports: Vec::new(),
            fluid_production_reported: PackedBitmap::default(),
            fluid_networks_scratch: Vec::new(),
            fluid_networks_scratch2: Vec::new(),
            research_counters: DenseMap::new(),
            research_blocked: PackedBitmap::new(256),
            // Unified graph representation
            graph_edges,
            belt_to_graph_edge,
            slot_to_order_index: HashMap::new(),
            slot_input_belts: HashMap::new(),
            slot_output_belts: HashMap::new(),
            // Belt endpoint caches (rebuilt in recompute_execution_order)
            belt_has_input_cache: PackedBitmap::new(belt_count),
            belt_has_output_cache: PackedBitmap::new(belt_count),
            belt_io_topology_cache: vec![BeltIoTopologyCacheEntry::default(); belt_count],
            // Per-tick sync bitmaps (pre-allocated, cleared each run())
            sync_executed_factories: PackedBitmap::new(factory_count),
            sync_executed_belts: PackedBitmap::new(belt_count),
            sync_executed_routers: PackedBitmap::new(router_count),
            sync_satisfaction_changed: PackedBitmap::new(factory_count),
            // Cache-tracking bitmaps default to len 0 — `prepare_sync_bitmaps`
            // grows each one to match its underlying arena length on the
            // first tick, and the `mark_*` helpers auto-resize defensively
            // for entities added between tick boundaries before the next
            // `prepare_sync_bitmaps` runs.
            cache_tracking: CacheTracking::default(),
            // Compiled execution state (starts in interpreted mode)
            compiled_state: None,
            compile_intent: super::compiled_state::CompileIntent::OneShot,
            compiled_depletion_check_at: TICK_NEVER,
            sync_decompile_events: Vec::new(),
            sync_compile_events: Vec::new(),
            compiled_push_sequence: Vec::new(),
            compiled_drain_demand: Vec::new(),
            compiled_completers: Vec::new(),
        };

        // No scheduler state is seeded here — the consumer-queue
        // request-ID counter is seeded scheduler-side
        // (`SpatialSim::seed_segment_spatial_inner`) with the full
        // registered SegmentId (index + generation), so in-flight
        // messages to a tombstoned segment can't collide with a later
        // allocation that reuses the same index.

        // Build the initial execution order (also computes router belt membership)
        segment.recompute_execution_order();

        segment
    }

    /// Creates a new segment with a default ID of 0.
    ///
    /// For explicit segment IDs (needed for SlotBankRef construction), use `with_id`.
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

    /// Creates an empty, entity-free segment (default ID of 0).
    ///
    /// The topology shell the `AddWorldSegment` apply arm inserts (the
    /// payload-free topology op in `factory-protocol`): no belts / factories /
    /// routers / storages / connection buffers / graph edges — and,
    /// critically, no slot banks (banks carry spatial-owned state only the
    /// paired spatial commit can seed, so the empty shell keeps the
    /// `insert_segment_internal` bank-empty precondition + power-node gate
    /// vacuous, which is why the wire op is payload-free and applies uniformly
    /// on skeletal mirrors). Content arrives afterwards via the segment-tier
    /// op channel.
    pub fn empty() -> Self {
        Self::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        )
    }

    /// Rebuilds all derived/cached state after deserialization.
    ///
    /// Skipped fields (execution order, batch schedule, topology caches, sync bitmaps,
    /// scratch buffers) are all reconstructed from the serialized core state.
    /// Must be called after rkyv deserialization before the segment can execute.
    pub fn rebuild_derived_state(&mut self) {
        let belt_count = self.belts.len();
        let factory_count = self.factory_arrays.len();
        let router_count = self.router_arrays.len();

        // Resize sync bitmaps to match entity counts
        self.sync_executed_factories = PackedBitmap::new(factory_count);
        self.sync_executed_belts = PackedBitmap::new(belt_count);
        self.sync_executed_routers = PackedBitmap::new(router_count);
        self.sync_satisfaction_changed = PackedBitmap::new(factory_count);
        // CacheTracking is reset to default; `prepare_sync_bitmaps` on
        // the next tick grows each bitmap to the right arena size.
        self.cache_tracking = CacheTracking::default();
        // Compiled-mode sidecars: `compiled_state` now rides the
        // snapshot, so a deserialized segment may be compiled. The depletion
        // horizon is determinism-inert derived data (`Skip`ped, never
        // serialized), so recompute it from the restored external
        // inputs + live storage contents; `recompute_...` yields `TICK_NEVER`
        // when the restored segment is interpreted. The per-tick decompile log
        // is transient output — clear it. Restore trusts the serialized
        // `compiled_state`; the eligibility corruption check that backstops that
        // trust runs at the restore call sites (which hold the slot-limit
        // registry) via `debug_assert_restored_compiled_eligibility`.
        self.recompute_compiled_depletion_horizon();
        self.sync_decompile_events.clear();
        // `compile_intent` is serialized (survives restore) — do NOT reset it.
        // The per-tick compile-event log is transient output; clear it.
        self.sync_compile_events.clear();

        // Mark topology as dirty so recompute_execution_order runs fully
        self.order_dirty = true;

        // Rebuild execution order, batch schedule, entity-to-belt indices,
        // slot adjacency, and belt topology caches
        self.recompute_execution_order();
    }

    /// Returns the factory-arena high-water length, **including tombstoned
    /// (removed-but-not-compacted) slots**. For the live count — and the
    /// remaining entity-cap headroom — use
    /// `Segment::entity_counts().factory` (or `factory_arrays().alive_count()`).
    pub fn factory_count(&self) -> usize {
        self.factory_arrays.len()
    }

    /// Returns the research points accumulated during this tick.
    /// Cleared at the start of each `run()` call.
    pub fn research_counters(&self) -> &DenseMap<ResearchTypeId, u64> {
        &self.research_counters
    }

    /// Refreshes the per-segment mirror of the universe-level
    /// research-blocked bitmap. Called once per tick from
    /// `Universe::run_closed_tick_core_wave`'s broadcast prelude,
    /// immediately before the parallel segment dispatch reads the
    /// mirror via [`Self::is_research_blocked`].
    pub(crate) fn set_research_blocked(&mut self, blocked: &PackedBitmap) {
        self.research_blocked.clone_from(blocked);
    }

    /// Returns true if the factory produces a research type that is currently capped.
    pub(crate) fn is_research_blocked(&self, fid: FactoryId) -> bool {
        Self::is_research_blocked_disjoint(&self.research_blocked, &self.factory_arrays, fid)
    }

    /// Returns true if the factory completed a cycle whose output could not be
    /// emitted (output-blocked) and is therefore awaiting delivery. Persistent
    /// cross-tick state (serialized); read by compile-eligibility validation to
    /// reject compiling over an executed factory with an undelivered emission.
    pub(super) fn has_emission_pending(&self, fid: FactoryId) -> bool {
        self.emission_pending.get(fid.idx())
    }

    /// Disjoint-borrow form of [`is_research_blocked`] for callers that already
    /// hold borrows on other `Segment` fields and cannot reborrow `&self`.
    pub(super) fn is_research_blocked_disjoint(
        research_blocked: &PackedBitmap,
        factory_arrays: &FactoryArrays,
        fid: FactoryId,
    ) -> bool {
        if !research_blocked.any() {
            return false;
        }
        factory_arrays.config(fid).is_some_and(|c| {
            c.research_contributions()
                .iter()
                .any(|contrib| research_blocked.get(contrib.research_type.0 as usize))
        })
    }

    /// Returns a reference to the router arrays in this segment.
    pub fn router_arrays(&self) -> &RouterArrays {
        &self.router_arrays
    }

    /// Returns a reference to the connection buffer arrays.
    pub fn connection_buffers(&self) -> &ConnectionBufferArrays {
        &self.connection_buffers
    }

    /// Test-only mutable accessor for the connection buffer arrays.
    ///
    /// Production code routes buffer allocation through factory/router
    /// mutations; this hook exists so `connection_buffer_sidecar_tests`
    /// can drive the slot lifecycle directly.
    #[cfg(test)]
    pub(crate) fn connection_buffers_mut(&mut self) -> &mut ConnectionBufferArrays {
        &mut self.connection_buffers
    }

    /// Marks the execution order as dirty, requiring recomputation.
    /// Begins a batched mutation on this segment.
    ///
    /// Returns a mutation handle that can be used to queue additions and removals.
    /// Queued changes are applied (best-effort per-op) when `commit()` is called on the handle.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut mutation = segment.begin_mutation();
    /// let factory = mutation.add_factory(spec);
    /// let storage = mutation.add_storage(StorageSpec::new(100, slot_limit_config_id));
    /// mutation.add_edge(PendingEdgeSpec { ... });
    /// let result = mutation.commit(&registry)?;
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

    /// Adds a standalone belt (for router use, without a connecting edge).
    /// Returns the belt ID.
    pub(in crate::world) fn add_belt(&mut self, belt: Belt) -> BeltId {
        let belt_id = self.belt_sleep_arrays.add(self.current_tick);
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

    /// Adds a `GraphEdge` for a belt that already exists in the segment.
    ///
    /// Registers the edge in `graph_edges` and updates `belt_to_graph_edge`
    /// so the belt can be looked up by ID.
    pub(in crate::world) fn add_graph_edge(&mut self, graph_edge: GraphEdge) {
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

    /// Returns the number of storage slots in this segment, including
    /// tombstoned ones. Use `alive_storage_count` for live-only counts.
    pub fn storage_count(&self) -> usize {
        self.storages.len()
    }

    /// Returns the number of alive (non-tombstoned) storages.
    pub fn alive_storage_count(&self) -> usize {
        self.storages.alive_count()
    }

    /// Returns the number of alive (non-tombstoned) routers.
    pub fn router_count(&self) -> usize {
        self.router_arrays.alive_count()
    }

    /// Returns the live (non-tombstoned) entity counts for this segment — one
    /// per `EntityKind` family — plus the shared per-family
    /// `SEGMENT_LOCAL_ID_CAP`. Cold path (mutation/query only): reads each
    /// container's live count, skipping tombstoned slots.
    ///
    /// Companion to the entity-cap contract: `counts.headroom(kind)`
    /// gives the remaining mint capacity for a family. The raw `*_count()`
    /// accessors (e.g. `factory_count`) report the high-water length including
    /// tombstones and are unsuitable for headroom.
    pub fn entity_counts(&self) -> SegmentEntityCounts {
        SegmentEntityCounts {
            factory: self.factory_arrays.alive_count(),
            belt: self.belt_sleep_arrays.alive_count(),
            router: self.router_arrays.alive_count(),
            storage: self.storages.alive_count(),
            connection_buffer: self.connection_buffers.alive_count(),
            slot_bank: self.port_state.slot_banks().alive_count(),
            power_buffer: self.power_buffer_arrays.alive_count(),
            fluid_consumer_buffer: self.fluid_buffers.consumers.alive_count(),
            fluid_producer_buffer: self.fluid_buffers.producers.alive_count(),
            fluid_tank: self.fluid_tanks.alive_count(),
            fluid_source: self.fluid_sources.alive_count(),
            fluid_node: self.fluid_node_graph.alive_node_count(),
            fluid_network: self.fluid_networks.len(),
            cap: factory_types::SEGMENT_LOCAL_ID_CAP,
        }
    }

    /// Returns the first entity family whose live row count exceeds
    /// [`SEGMENT_LOCAL_ID_CAP`](factory_types::SEGMENT_LOCAL_ID_CAP), or `None`
    /// if every family is within the cap.
    ///
    /// A count above the cap means the container minted an id `>=` the
    /// `NONE` sentinel (u16::MAX) — corruption. Used at the detached-segment
    /// attach boundary (`Universe::insert_segment_internal`) to reject
    /// an over-cap `Segment` before it enters a `Universe`. Cold path;
    /// O(#families) live-count reads.
    pub(crate) fn first_over_cap_container(&self) -> Option<EntityKind> {
        let counts = self.entity_counts();
        EntityKind::ALL
            .into_iter()
            .find(|&kind| counts.get(kind) > counts.cap)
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
            let id = BeltId::new(i as u16);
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
    /// Used internally by Universe when inserting a segment with an auto-generated ID.
    pub(crate) fn set_id(&mut self, id: SegmentId) {
        self.id = id;
    }

    /// Returns a reference to the segment-local port state.
    pub fn port_state(&self) -> &SegmentPortState {
        &self.port_state
    }

    /// Returns a mutable reference to the segment-local port state.
    pub fn port_state_mut(&mut self) -> &mut SegmentPortState {
        &mut self.port_state
    }

    /// Disjoint field-borrow of the port state plus the segment-local
    /// consumer-agnostic power buffers,
    /// segment id, and current tick — the inputs the `segment_state`
    /// consumer free fns take simultaneously. A single accessor performs
    /// the disjoint borrow core-side so a cross-crate caller can drive
    /// them without a `&mut self` whole-borrow conflict.
    pub fn port_power_parts_mut(
        &mut self,
    ) -> (
        &mut SegmentPortState,
        &mut PowerBufferArrays,
        SegmentId,
        Ticks,
    ) {
        (
            &mut self.port_state,
            &mut self.power_buffer_arrays,
            self.id,
            self.current_tick,
        )
    }

    // =========================================================================
    // Fluid Networks
    // =========================================================================

    /// Returns a reference to a fluid network owned by this segment.
    pub fn fluid_network(&self, id: FluidNetworkId) -> Option<&FluidNetwork> {
        self.fluid_networks.get(id)
    }

    /// Returns a mutable reference to a fluid network owned by this segment.
    pub fn fluid_network_mut(&mut self, id: FluidNetworkId) -> Option<&mut FluidNetwork> {
        self.fluid_networks.get_mut(id)
    }

    /// Inserts a fluid network into this segment.
    ///
    /// Grows `fluid_network_generations` to cover the inserted slot if
    /// needed (intermediate slots start at generation `0`). The existing
    /// generation at the target slot is preserved if it is already sized —
    /// client-sync and deserialization paths land here.
    pub(crate) fn insert_fluid_network(&mut self, id: FluidNetworkId, network: FluidNetwork) {
        let idx = id.to_index();
        if idx >= self.fluid_network_generations.len() {
            self.fluid_network_generations.resize(idx + 1, 0);
        }
        self.fluid_networks.insert(id, network);
        debug_assert_eq!(
            self.fluid_network_generations.len(),
            self.fluid_networks.capacity(),
            "fluid_network_generations sidecar desynced from fluid_networks after insert",
        );
    }

    /// Allocates a fluid network at the lowest available slot (reusing
    /// previously-freed IDs before extending the backing storage).
    ///
    /// Bumps `fluid_network_generations[idx]` on slot reuse and pushes a
    /// fresh `0` on new-slot allocation.
    pub(crate) fn allocate_fluid_network(&mut self, network: FluidNetwork) -> FluidNetworkId {
        debug_assert!(
            self.fluid_networks.len() < factory_types::SEGMENT_LOCAL_ID_CAP,
            "FluidNetworkId space exhausted: allocate would mint the NONE sentinel"
        );
        let id = self.fluid_networks.allocate(network);
        bump_generation_on_allocate(&mut self.fluid_network_generations, id);
        debug_assert_eq!(
            self.fluid_network_generations.len(),
            self.fluid_networks.capacity(),
            "fluid_network_generations sidecar desynced from fluid_networks after allocate",
        );
        id
    }

    /// Removes a fluid network from this segment.
    ///
    /// Does **not** bump the sidecar. The bump is deferred to the next
    /// `allocate` that reuses the freed slot — strict "bump only on
    /// free+reuse" policy.
    pub(crate) fn remove_fluid_network(&mut self, id: FluidNetworkId) -> Option<FluidNetwork> {
        self.fluid_networks.remove(id)
    }

    /// Returns the current generation of the given fluid network slot, or
    /// `None` if the slot index is out of range for the sidecar. Used by
    /// `Universe::validate_fluid_network_ref` and tests.
    pub fn fluid_network_generation(&self, id: FluidNetworkId) -> Option<u16> {
        self.fluid_network_generations.get(id.to_index()).copied()
    }

    /// Returns a reference to the segment's fluid tank arrays.
    pub fn fluid_tanks(&self) -> &FluidTankArrays {
        &self.fluid_tanks
    }

    /// Returns a mutable reference to the segment's fluid tank arrays.
    ///
    /// Core-internal (`pub(crate)`): the only callers are the fluid segment
    /// helpers in `world::fluid_api`, which mint `FluidTankId`s under the
    /// entity-cap gate. Kept off the public surface so no external
    /// crate can reach `FluidTankArrays::add` outside a guarded ingress.
    pub(crate) fn fluid_tanks_mut(&mut self) -> &mut FluidTankArrays {
        &mut self.fluid_tanks
    }

    /// Returns a reference to the segment's passive fluid source arrays.
    pub fn fluid_sources(&self) -> &PassiveFluidSourceArrays {
        &self.fluid_sources
    }

    /// Returns a mutable reference to the segment's passive fluid source arrays.
    ///
    /// Core-internal (`pub(crate)`): see [`Self::fluid_tanks_mut`] — the only
    /// callers are the `world::fluid_api` segment helpers minting
    /// `PassiveFluidSourceId`s under the entity-cap gate.
    pub(crate) fn fluid_sources_mut(&mut self) -> &mut PassiveFluidSourceArrays {
        &mut self.fluid_sources
    }

    /// Returns an iterator over all fluid network IDs owned by this segment.
    pub fn fluid_network_ids(&self) -> impl Iterator<Item = FluidNetworkId> + '_ {
        self.fluid_networks.keys()
    }

    /// Returns a reference to the segment's fluid node graph.
    pub fn fluid_node_graph(&self) -> &FluidNodeGraph {
        &self.fluid_node_graph
    }

    // No public `fluid_node_graph_mut`: it reached `FluidNodeGraph::add_node`
    // (a `u16` node/network mint) outside every guarded ingress and had zero
    // callers anywhere. Core code takes a disjoint field
    // borrow of `self.fluid_node_graph` directly; the sanctioned node-mint
    // ingress is `Segment::fluid_graph_add_node` (entity-cap gated).

    /// Adds a fluid node to the segment's graph. The new singleton network is
    /// materialized in `fluid_networks` by the allocator at the same instant.
    ///
    /// Uses a disjoint field borrow so `FluidNetAlloc` can hold a mutable
    /// reference to `fluid_networks` while the graph mutates.
    ///
    /// Entity-cap gated: a node-add mints exactly one fluid node **and**
    /// one singleton fluid network, so both caps are checked up front. The
    /// network side is pre-checked here (`Err(EntityKind::FluidNetwork)`) so the
    /// infallible allocator seam is never reached at the cap; the node side is
    /// the fallible [`FluidNodeGraph::add_node`] (`Err(EntityKind::FluidNode)`
    /// on `None`). On either error
    /// nothing is minted — zero partial materialization. This is the single
    /// sanctioned node-mint chokepoint; every ingress (the `AddFluidNode` arm,
    /// the implicit-node connect helpers, `connect_factory_fluid_ports`) funnels
    /// through it and maps the `EntityKind` onto its own error surface.
    pub(super) fn fluid_graph_add_node(
        &mut self,
    ) -> Result<(factory_types::FluidNodeId, FluidNetworkId), EntityKind> {
        if !self.fluid_networks_have_headroom(1) {
            return Err(EntityKind::FluidNetwork);
        }
        let segment_id = self.id;
        let Self {
            fluid_node_graph,
            fluid_networks,
            fluid_network_generations,
            ..
        } = self;
        let mut alloc =
            crate::fluid::FluidNetAlloc::new(fluid_networks, fluid_network_generations, segment_id);
        fluid_node_graph
            .add_node(&mut alloc)
            .ok_or(EntityKind::FluidNode)
    }

    /// Returns `true` if `fluid_networks` can materialize `n` more fluid
    /// networks without minting the `u16::MAX` `NONE` sentinel.
    ///
    /// `DenseMap::len` is the live-entry count; free-list reuse means the exact
    /// available mint capacity is `SEGMENT_LOCAL_ID_CAP - len`, so
    /// `len + n <= cap` is the exact multi-mint gate. Used by every op/API that
    /// materializes fluid networks (node-add singleton, remove/disconnect
    /// component recompute, the direct `add_fluid_network`).
    pub(crate) fn fluid_networks_have_headroom(&self, n: usize) -> bool {
        self.fluid_networks.len() + n <= factory_types::SEGMENT_LOCAL_ID_CAP
    }

    /// Removes a fluid node from the segment's graph, minting fresh networks
    /// for any surviving components via the allocator.
    pub(super) fn fluid_graph_remove_node(
        &mut self,
        node_id: factory_types::FluidNodeId,
    ) -> Result<crate::fluid::FluidNodeRemovalResult, crate::fluid::FluidNodeError> {
        let segment_id = self.id;
        let Self {
            fluid_node_graph,
            fluid_networks,
            fluid_network_generations,
            ..
        } = self;
        let mut alloc =
            crate::fluid::FluidNetAlloc::new(fluid_networks, fluid_network_generations, segment_id);
        fluid_node_graph.remove_node(node_id, &mut alloc)
    }

    /// Disconnects two fluid nodes. On a split the allocator mints (and
    /// materializes) the new network for the detached component.
    pub(super) fn fluid_graph_disconnect_nodes(
        &mut self,
        a: factory_types::FluidNodeId,
        b: factory_types::FluidNodeId,
    ) -> Result<crate::fluid::FluidDisconnectionResult, crate::fluid::FluidNodeError> {
        let segment_id = self.id;
        let Self {
            fluid_node_graph,
            fluid_networks,
            fluid_network_generations,
            ..
        } = self;
        let mut alloc =
            crate::fluid::FluidNetAlloc::new(fluid_networks, fluid_network_generations, segment_id);
        fluid_node_graph.disconnect_nodes(a, b, &mut alloc)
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
    pub fn can_compile(
        &self,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> Result<(), Vec<super::validation::ValidationError>> {
        let eligibility =
            super::validation::validate_compilation_eligibility(self, slot_limit_registry);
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
    ///
    /// **Two sanctioned compile sites on a universe-resident segment**: the
    /// commit choke point (`SegmentOp::CompileSegment` /
    /// `SegmentMutationBatch::compile_segment` — the `UserRequested` path) and
    /// the sticky-recompile attempt pass (`Universe::attempt_sticky_recompiles`
    /// — the `StickyRecompile` path). BOTH feed the `Universe` compiled-segment
    /// index that scopes the compile/decompile-event drains — the commit choke
    /// inserts after the batch, the attempt pass inserts on its own success.
    /// Calling this directly on a segment inside a `Universe` through neither
    /// site bypasses the index, and the segment's later events would never
    /// surface. Direct calls are for standalone segments (tests, tooling) only.
    ///
    /// A successful interpreted→compiled transition (past the already-compiled
    /// no-op below) pushes `trigger` onto the compile-event log.
    pub fn compile(
        &mut self,
        slot_limit_registry: &SlotLimitConfigRegistry,
        trigger: super::compiled_state::CompileTrigger,
    ) -> Result<(), Vec<super::validation::ValidationError>> {
        // Already compiled? No transition, no event (the no-op is a success;
        // `CompileSegment`'s op arm still arms intent on this path).
        if self.is_compiled() {
            return Ok(());
        }

        // Validate eligibility
        let eligibility =
            super::validation::validate_compilation_eligibility(self, slot_limit_registry);
        if !eligibility.is_eligible {
            return Err(eligibility.errors);
        }

        // Create compiled state. No factory-phase or router-state snapshots
        // are needed: `run_compiled` advances phases bit-exactly with
        // interpreted mode and updates lazy-compute accounting per executed
        // factory each tick, so `decompile()` simply preserves the current
        // state instead of restoring a stale compile-time snapshot.
        let compiled_state = super::compiled_state::CompiledSegmentState {
            power_network_id: eligibility.power_network_id,
            source_factories: eligibility.source_factories,
            exit_factories: eligibility.exit_factories,
            executed_factories: eligibility.executed_factories,
            intermediate_factories: eligibility.intermediate_factories,
            compilation_tick: self.current_tick,
            external_outputs: eligibility.external_outputs,
            external_inputs: eligibility.external_inputs,
        };

        self.compiled_state = Some(compiled_state);

        // Record the compile trigger for the per-tick observability surface —
        // the mirror of `decompile`'s event push, funnelled here (past the
        // no-op guard) so both the `UserRequested` commit path and the
        // `StickyRecompile` attempt pass are covered with no per-site plumbing.
        // A zero-lifetime sticky compile (aborts on its first tick) retracts
        // this entry in `run`'s `AbortBeforeApply` arm.
        tracing::debug!(
            tick = self.current_tick,
            trigger = ?trigger,
            "Compiling segment"
        );
        self.sync_compile_events.push(trigger);

        // Seed the depletion horizon from the just-captured
        // external inputs + current storage contents. Recomputed thereafter
        // on every storage mutation (the `mark_storage_dirty` poke) and at
        // the tail of each compiled tick's apply pass.
        self.recompute_compiled_depletion_horizon();

        // Client render-freeze poke: compiled mode skips the fluid
        // tick, so a fluid-bearing factory's buffer cache must stop
        // interpolating (fill/drain rate → 0). The buffer cache is
        // dirty-driven and compile bypasses the wake heap, so mark every
        // fluid-bearing factory dirty once here — the symmetric counterpart of
        // decompile's wake loop (`wake` folds in the dirty mark). No-op on
        // server-only builds (`client-cache-tracking` off). Collect first to
        // avoid borrowing `factory_arrays` while calling `mark_factory_dirty`.
        let fluid_factories: Vec<FactoryId> = (0..self.factory_arrays.len())
            .map(|i| FactoryId::new(i as u16))
            .filter(|&fid| {
                self.factory_arrays.is_valid(fid)
                    && (!self.factory_arrays.fluid_consumer_ids(fid).is_empty()
                        || !self.factory_arrays.fluid_producer_ids(fid).is_empty())
            })
            .collect();
        for fid in fluid_factories {
            self.mark_factory_dirty(fid);
        }
        Ok(())
    }

    /// The segment-side sticky-recompile **attempt**: the read-only gate
    /// (full eligibility THEN the shared plan-pass pre-check over a
    /// *prospective* compiled state) followed by the compile on success.
    /// Returns `true` iff the segment compiled this call. The caller
    /// (`Universe::attempt_sticky_recompiles`) has already checked
    /// `!is_compiled()` and does the `compiled_segments` index insert.
    ///
    /// The two-stage gate is why sticky recompilation does not flap.
    /// Eligibility alone under-gates: it deliberately excludes storage
    /// contents / power satisfaction / research caps, but `run_compiled`'s plan
    /// pass aborts on exactly those — so an eligibility-only attempt on a
    /// browned-out network would compile then `AbortBeforeApply`-decompile the
    /// same tick, every cadence hit, forever. Running the SAME
    /// [`Self::compiled_plan_precheck`] the runtime uses closes every *steady*
    /// blocked case (persistent brownout / empty source / full exit — their
    /// stale-by-one-tick reads are equally blocked); only an input oscillation
    /// phase-locked to the cadence still slips through, and that residual's
    /// zero-lifetime event pair is suppressed in `run`.
    pub(super) fn attempt_sticky_compile(
        &mut self,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> bool {
        debug_assert!(
            !self.is_compiled(),
            "attempt gate must filter already-compiled segments"
        );
        // 1. Full eligibility (deliberately excludes storage / power /
        //    research — the under-gate the plan pass below closes).
        let eligibility =
            super::validation::validate_compilation_eligibility(self, slot_limit_registry);
        if !eligibility.is_eligible {
            return false;
        }
        // 2. Build the prospective compiled state (the exact shape `compile`
        //    would install; move the eligibility fields — `compile` re-derives
        //    them) and dry-run the first compiled tick's plan pass against it.
        //    Compile only if it would NOT immediately abort.
        let prospective = super::compiled_state::CompiledSegmentState {
            power_network_id: eligibility.power_network_id,
            source_factories: eligibility.source_factories,
            exit_factories: eligibility.exit_factories,
            executed_factories: eligibility.executed_factories,
            intermediate_factories: eligibility.intermediate_factories,
            compilation_tick: self.current_tick,
            external_outputs: eligibility.external_outputs,
            external_inputs: eligibility.external_inputs,
        };
        let mut completers = Vec::new();
        let mut push_sequence = Vec::new();
        let mut drain_demand = Vec::new();
        if Self::compiled_plan_precheck(
            &prospective,
            &self.factory_arrays,
            &self.storages,
            &self.network_satisfactions,
            &self.network_power_delivered,
            &self.research_blocked,
            slot_limit_registry,
            &mut completers,
            &mut push_sequence,
            &mut drain_demand,
        )
        .is_err()
        {
            return false;
        }
        // Both gates passed — compile with the `StickyRecompile` trigger.
        // `compile` re-validates eligibility; nothing mutated the segment since
        // the check above (single-threaded `&mut self`), so it cannot fail.
        self.compile(
            slot_limit_registry,
            super::compiled_state::CompileTrigger::StickyRecompile,
        )
        .expect("sticky attempt compiles only after a passing eligibility check");
        true
    }

    /// Decompiles the segment back to interpreted mode.
    ///
    /// Preserves the current factory and router state — `run_compiled`
    /// advances phases bit-exactly with interpreted mode and updates
    /// `last_computed_tick`/`last_observed_power` per executed factory each
    /// tick, so the post-decompile state is already a valid interpreted
    /// resume point. We only need to: clear `compiled_state`, wake the
    /// components that bypassed the wake heap during compiled execution,
    /// and mark the execution order dirty.
    ///
    /// Pushes `reason` onto the decompile-event log — the single funnel every
    /// decompile site routes through. The one exception is the zero-lifetime
    /// suppression in `run`'s `AbortBeforeApply` arm (a sticky compile that
    /// aborts on its first tick), which calls the private `decompile_suppressed`
    /// to perform the identical transition without the event push.
    pub fn decompile(&mut self, reason: super::compiled_state::DecompileReason) {
        self.decompile_inner(reason, true);
    }

    /// Decompiles WITHOUT pushing a decompile event — the zero-lifetime
    /// suppression seam. Used only by `run`'s `AbortBeforeApply` arm when a
    /// sticky-triggered compile aborts on its very first tick: the compile
    /// event is retracted from the log there and this skips the matching
    /// decompile push, so the never-survived pair produces nothing on both
    /// peers. Every other field mutation (fluid rebase, wake, horizon clear) is
    /// identical to [`Self::decompile`].
    fn decompile_suppressed(&mut self, reason: super::compiled_state::DecompileReason) {
        self.decompile_inner(reason, false);
    }

    fn decompile_inner(
        &mut self,
        reason: super::compiled_state::DecompileReason,
        push_event: bool,
    ) {
        let Some(compiled) = self.compiled_state.take() else {
            return;
        };

        tracing::debug!(
            tick = self.current_tick,
            reason = %reason,
            "Decompiling segment"
        );

        // Record the decompile reason for the per-tick observability surface
        //. This is the single funnel every decompile site routes
        // through (the coarse mutation hook, `run_compiled`'s runtime
        // triggers, the power-topology hook), so logging here structurally
        // covers all of them — no per-site plumbing, no missed site. Guarded
        // by the `take()` above: a no-op decompile of an already-interpreted
        // segment logs nothing. Skipped only for zero-lifetime suppression
        // (`push_event == false`).
        if push_event {
            self.sync_decompile_events.push(reason);
        }

        // The depletion horizon is meaningful only while compiled; clear it
        // so a stale value can never be surfaced against interpreted state.
        self.compiled_depletion_check_at = TICK_NEVER;

        // Rebase every owned fluid network's lazily-committed delivery counter
        // across the frozen window `[compilation_tick, now]`. Compiled
        // mode skipped the whole fluid tick, so nothing was delivered during the
        // window — but the counter must be committed up to the compile tick
        // first (the un-committed pre-compile span is real fill owed to
        // consumers) and then rebased to `now`, or post-decompile flushes
        // swallow legitimate fill. See `FluidNetwork::rebase_across_freeze`.
        let compile_tick = compiled.compilation_tick;
        let now = self.current_tick;
        for network in self.fluid_networks.values_mut() {
            network.rebase_across_freeze(compile_tick, now);
        }

        // Wake every factory that was in the executed set (their next-cycle
        // wake schedule was bypassed by compiled mode) and every intermediate
        // factory (whose pending wake schedule may be stale relative to the
        // current tick). Belt and router schedules likewise didn't advance,
        // so wake them too. `wake` folds in the cache dirty mark.
        let next_tick = self.current_tick + 1;
        for &fid in compiled
            .executed_factories
            .iter()
            .chain(compiled.intermediate_factories.iter())
        {
            self.factory_arrays
                .wake(fid, next_tick, Some(&mut self.cache_tracking));
        }
        for rid_idx in 0..self.router_arrays.len() {
            let rid = RouterId::new(rid_idx as u16);
            if self.router_arrays.is_valid(rid) {
                self.router_arrays
                    .wake(rid, next_tick, Some(&mut self.cache_tracking));
            }
        }
        // Disjoint borrows on the belt path because `belt_sleep_arrays.wake`
        // takes `&mut Option<&mut CacheTracking>` and we want to share the
        // cache_tracking borrow across the loop body.
        let belt_sleep_arrays = &mut self.belt_sleep_arrays;
        let cache_tracking = &mut self.cache_tracking;
        for belt_idx in 0..self.belts.len() {
            let belt_id = BeltId::new(belt_idx as u16);
            if belt_sleep_arrays.is_valid(belt_id) {
                belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
            }
        }

        // Mark execution order as potentially dirty since we're resuming interpreted mode
        self.order_dirty = true;
    }

    // =========================================================================
    // Compiled-mode depletion horizon + decompile observability
    // =========================================================================

    /// Absolute tick at which a single `ExternalInput` depletes: the
    /// `(cycles_available + 1)`-th cycle completion after `now`, where the
    /// completing factory can no longer drain a full `quantity`.
    ///
    /// A compiled executed factory completes (and drains) in `remaining`
    /// ticks, then every `period` ticks after that. `cycles_available =
    /// contents / quantity` drains succeed; the next completion depletes.
    /// So the depletion tick is `now + remaining + cycles_available * period`.
    /// A 0-`quantity` input never depletes (`TICK_NEVER`). Saturating math:
    /// an over-full reservoir simply reports `TICK_NEVER`.
    #[inline]
    fn input_depletion_tick(
        now: Ticks,
        remaining: u16,
        period: u16,
        contents: u32,
        quantity: u16,
    ) -> Ticks {
        if quantity == 0 {
            return TICK_NEVER;
        }
        let cycles_available = contents / quantity as u32;
        now.saturating_add(remaining as Ticks)
            .saturating_add(cycles_available.saturating_mul(period as Ticks))
    }

    /// Segment depletion horizon = min over every `ExternalInput` of its
    /// [`Self::input_depletion_tick`]. `TICK_NEVER` when there are no external
    /// inputs. Static (disjoint refs) so both the `&mut self` recompute and
    /// `run_compiled` (which already holds `&compiled.external_inputs`) can
    /// call it without re-borrowing `compiled_state`.
    ///
    /// v1 recomputes the full min rather than incrementally patching the
    /// touched storage (incremental maintenance is parked
    /// in #219). It is deliberately conservative-but-cheap: `external_inputs`
    /// is small, and the value is determinism-inert UX/scheduling data.
    fn compute_depletion_horizon(
        now: Ticks,
        external_inputs: &BTreeMap<FactoryId, Vec<super::compiled_state::ExternalInput>>,
        factory_arrays: &FactoryArrays,
        storages: &StorageArrays,
    ) -> Ticks {
        let mut horizon = TICK_NEVER;
        for (&fid, inputs) in external_inputs {
            let remaining = factory_arrays.remaining_ticks_in_cycle(fid);
            let period = factory_arrays.ticks_per_cycle(fid);
            for input in inputs {
                let contents = storages.items()[input.storage.idx()].item_count(input.item_type);
                horizon = horizon.min(Self::input_depletion_tick(
                    now,
                    remaining,
                    period,
                    contents,
                    input.quantity,
                ));
            }
        }
        horizon
    }

    /// Recomputes [`Self::compiled_depletion_horizon`] from live storage
    /// contents + factory cycle phases. `TICK_NEVER` when not compiled.
    /// Called at compile and from the `mark_storage_dirty` poke (the update
    /// points); `run_compiled` updates it inline post-apply from its already
    /// borrowed `external_inputs`.
    fn recompute_compiled_depletion_horizon(&mut self) {
        self.compiled_depletion_check_at = match self.compiled_state.as_ref() {
            Some(c) => Self::compute_depletion_horizon(
                self.current_tick,
                &c.external_inputs,
                &self.factory_arrays,
                &self.storages,
            ),
            None => TICK_NEVER,
        };
    }

    /// The compiled-mode depletion horizon: the earliest tick at which a
    /// finite external-input storage is projected to deplete and force a
    /// `SourceInputDepleted` decompile. `None` when the segment is not
    /// compiled or has no finite external inputs ("projected stable
    /// indefinitely"). Determinism-inert UX/scheduling projection only (see
    /// the field doc) — the per-tick pre-checks remain authoritative.
    pub fn compiled_depletion_horizon(&self) -> Option<Ticks> {
        match self.compiled_depletion_check_at {
            TICK_NEVER => None,
            t => Some(t),
        }
    }

    /// This tick's decompile-event log: the reasons for every
    /// compiled→interpreted flip since the last [`Self::take_decompile_events`]
    /// drain. Read-only; the consumer drains via `take_decompile_events`.
    pub fn decompile_events(&self) -> &[super::compiled_state::DecompileReason] {
        &self.sync_decompile_events
    }

    /// Drains this tick's decompile-event log, returning the accumulated
    /// reasons and leaving the buffer empty. The per-tick consumer (the
    /// client's `sync_entities`) calls this after reading so mutation-time +
    /// run-time reasons for the tick are reported exactly once; the buffer
    /// then re-accumulates from the next tick's mutations. Capacity is
    /// retained across the drain.
    pub fn take_decompile_events(&mut self) -> Vec<super::compiled_state::DecompileReason> {
        std::mem::take(&mut self.sync_decompile_events)
    }

    /// This tick's compile-event log: the trigger for every
    /// interpreted→compiled flip since the last [`Self::take_compile_events`]
    /// drain (the mirror of [`Self::decompile_events`]). Read-only.
    pub fn compile_events(&self) -> &[super::compiled_state::CompileTrigger] {
        &self.sync_compile_events
    }

    /// Drains this tick's compile-event log (the mirror of
    /// [`Self::take_decompile_events`]). The per-tick consumer drains it
    /// **before** the decompile log so the compiled-segment index it reads is
    /// not yet self-cleaned by the decompile drain. Capacity is retained.
    pub fn take_compile_events(&mut self) -> Vec<super::compiled_state::CompileTrigger> {
        std::mem::take(&mut self.sync_compile_events)
    }

    /// The segment's standing compile intent (`OneShot` / `Sticky`). Read via
    /// `WorldRef::compile_intent`; armed/cleared by the `CompileSegment` /
    /// `DecompileSegment` op arms.
    pub fn compile_intent(&self) -> super::compiled_state::CompileIntent {
        self.compile_intent
    }

    /// Sets the standing compile intent. Called by the compile-control op arms
    /// (`CompileSegment { sticky: true }` arms `Sticky`; `DecompileSegment`
    /// clears to `OneShot` unconditionally, before the possibly-no-op
    /// `decompile`). The `Universe` sticky-candidate index is reconciled from
    /// this value at the commit choke point — no delta plumbing.
    pub(super) fn set_compile_intent(&mut self, intent: super::compiled_state::CompileIntent) {
        self.compile_intent = intent;
    }

    // =========================================================================
    // Slot-Bank Management (Segment-Local Consumer Logistics)
    // =========================================================================

    /// Adds a slot bank to this segment and returns its global ID.
    ///
    /// Pure port-endpoint add: since a slot bank carries no core
    /// energy state — trip energy lives on a segment-local
    /// [`PowerBufferArrays`] row the spatial addon links via its
    /// per-bank `power_source` config (the slot-bank power-source wire
    /// op), so there is no power-consumer registration here.
    pub(in crate::world) fn add_slot_bank(&mut self, config: SlotBankConfig) -> SlotBankRef {
        // Add to slot-bank arrays with segment ID for SlotBankRef construction.
        // `coordinates` / `network_id` do not flow through core —
        // `SpatialSim::commit_segment_batch_paired` mirrors them
        // into the spatial-owned per-segment spatial index.
        let local = self.port_state.add_slot_bank(self.id, config);

        SlotBankRef {
            segment: self.id,
            local,
        }
    }

    // =========================================================================
    // Consumer Logistics
    // =========================================================================
    //
    // `Segment` has no consumer-scheduler methods and no `Segment` method
    // names `SegmentSpatialState` (no `core -> spatial` edge). The
    // scheduler (`factory_drone::segment_spatial_state` free fns,
    // driven by `SpatialSim`) reaches this segment's port endpoint
    // through the `Segment::port_power_parts_mut()` disjoint-tuple
    // accessor (`port_state`/`power_buffer_arrays`/`id`/`current_tick`).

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
    /// Callers must call [`Self::prepare_sync_bitmaps`] before `run()`: it
    /// clears-and-resizes the executed/satisfaction bitmaps and
    /// resize-preserves the four `sync_dirty_*` bitmaps so mutation-time
    /// bits set before `run()` survive into `sync_entities`.
    /// `CompositionDriver::run` does this automatically.
    ///
    /// After `run()` returns, per-tick sync bitmaps are available for consumers:
    /// - [`Self::executed_factories_bitmap`] — factories that ran this tick
    /// - [`Self::executed_belts_bitmap`] — belts that ran this tick
    /// - [`Self::executed_routers_bitmap`] — routers that ran this tick
    /// - [`Self::satisfaction_changed_bitmap`] — factories with power or fluid satisfaction changes
    pub fn run(
        &mut self,
        networks: &[&PowerNetwork],
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        let _span = trace_span!("segment_run", segment_id = self.id.idx()).entered();

        if self.compiled_state.is_some() {
            // Run in compiled mode. Three outcomes:
            //   - Ok: clean compiled tick, stay compiled.
            //   - AbortBeforeApply: a pre-apply pre-check failed with no side
            //     effects (atomic abort) — not even the tick counter advanced —
            //     so decompile and run interpreted this tick from a clean state.
            //   - DecompileAfterApply: the compiled tick *completed* (tick
            //     advanced, side effects applied, any push remainder landed in
            //     the frozen factory output buffer) but a runtime invariant
            //     wants decompile. Decompile WITHOUT re-running interpreted;
            //     interpreted resumes next tick and drains the unfrozen buffers.
            match self.run_compiled(slot_limit_registry) {
                CompiledOutcome::Ok => {}
                CompiledOutcome::AbortBeforeApply(reason) => {
                    // Zero-lifetime suppression: a sticky-triggered compile
                    // whose plan pass aborts on its very first tick (compiled
                    // THIS tick) produces a compile/decompile pair that never
                    // survived a tick — pure noise. Both peers observe the same
                    // zero-lifetime deterministically (segment-local, hashed
                    // inputs only), so retract the still-undrained compile
                    // entry and skip the matching decompile push. `compiled`'s
                    // `compilation_tick` is readable here — `decompile` has not
                    // run yet. `UserRequested` compiles are never suppressed
                    // (their trigger is not `StickyRecompile`); a segment a user
                    // just compiled is skipped by the attempt pass, so the two
                    // event pairs stay distinct.
                    let sticky_this_tick = self
                        .compiled_state
                        .as_ref()
                        .is_some_and(|c| c.compilation_tick == self.current_tick)
                        && self.sync_compile_events.last()
                            == Some(&super::compiled_state::CompileTrigger::StickyRecompile);
                    if sticky_this_tick {
                        self.sync_compile_events.pop();
                        self.decompile_suppressed(reason);
                    } else {
                        self.decompile(reason);
                    }
                    self.run_interpreted(networks, stack_size_config, slot_limit_registry);
                }
                CompiledOutcome::DecompileAfterApply(reason) => {
                    // Never suppressed — the tick was consumed; a
                    // `DecompileAfterApply` pair the embedder must see.
                    self.decompile(reason);
                }
            }
        } else {
            // Run in interpreted mode
            self.run_interpreted(networks, stack_size_config, slot_limit_registry);
        }

        self.sanity_check(slot_limit_registry);
    }

    /// The compiled-mode plan pass + pre-checks, shared verbatim between
    /// `run_compiled` (the hot path) and the sticky-recompile attempt gate
    /// (`Universe::attempt_sticky_recompiles`, which passes a *prospective*
    /// `CompiledSegmentState` built from a fresh eligibility run).
    ///
    /// Runs, in this exact order: (1) the brownout check, (2) a walk of
    /// `compiled.executed_factories` identifying this tick's completers +
    /// building the apply-order push sequence + the cumulative drain demand,
    /// with a per-completer research-cap check, (3a) the cumulative
    /// output-acceptance replay and (3b) the cumulative input-availability
    /// check. Reads only hashed sim state and mutates **nothing persistent**
    /// (no tick advance, no phase change) — the scratch it fills is
    /// determinism-inert. So it is a pure dry run of the first compiled tick's
    /// admissibility, deterministic on both peers.
    ///
    /// On success returns the network's delivered power (the value the apply
    /// pass stamps into `last_observed_power`); on failure the
    /// [`DecompileReason`](super::compiled_state::DecompileReason) the plan pass
    /// would abort with. The caller's scratch buffers are cleared then filled;
    /// `run_compiled` reuses the completer list for its apply pass, the gate
    /// discards throwaway buffers.
    ///
    /// **Single shared body is load-bearing**: a drifted copy in the gate would
    /// let an eligibility-passing but plan-pass-failing segment compile then
    /// `AbortBeforeApply`-decompile every cadence hit — the flap loop.
    #[allow(clippy::too_many_arguments)]
    fn compiled_plan_precheck(
        compiled: &super::compiled_state::CompiledSegmentState,
        factory_arrays: &FactoryArrays,
        storages: &StorageArrays,
        network_satisfactions: &[u64],
        network_power_delivered: &[u64],
        research_blocked: &PackedBitmap,
        slot_limit_registry: &SlotLimitConfigRegistry,
        completers: &mut Vec<FactoryId>,
        push_sequence: &mut Vec<(StorageId, factory_types::ItemType, u16)>,
        drain_demand: &mut Vec<((StorageId, factory_types::ItemType), u32)>,
    ) -> Result<u64, super::compiled_state::DecompileReason> {
        // 1. Brownout check. Compiled mode requires full satisfaction; any
        //    brownout decompiles. With this gate, the apply pass advances
        //    each executed factory by exactly one tick.
        let network_power_delivered_val = if let Some(network_id) = compiled.power_network_id {
            let sat = network_satisfactions
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
            if sat < 1024 {
                return Err(super::compiled_state::DecompileReason::NoPower);
            }
            network_power_delivered
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0)
        } else {
            // No power network: nothing to fast-forward against.
            0
        };

        // Reset scratch to the empty state. The Vecs are owned by the caller
        // (`Segment` in the hot path, so capacity is preserved across ticks;
        // throwaway locals in the gate). Only the contents are re-derived. The
        // drain demand keeps its sorted-by-key invariant via `add_demand`'s
        // binary-search insert; the push sequence is appended in apply order
        // and stable-sorted by storage just before the 3a pre-check.
        completers.clear();
        push_sequence.clear();
        drain_demand.clear();

        // 2. Plan pass. Identify completers, record the apply-order push
        //    sequence, and accumulate cumulative drain demand. The push
        //    pre-check (3a) replays the whole per-storage push set so it sees
        //    shared-slot contention that per-entry checks miss — two outputs
        //    into one storage that each fit alone but overflow in aggregate
        // — while the drain side stays a simple per-key sum.
        for &fid in &compiled.executed_factories {
            let remaining = factory_arrays.remaining_ticks_in_cycle(fid);
            // A factory completes a cycle this tick iff its remaining ticks
            // would hit 0 after the per-tick decrement: that's `remaining ==
            // 0` (sitting at completion awaiting restart) or `remaining ==
            // 1` (decrements to 0). Match the interpreted dispatch where
            // decrement-then-check-zero fires on both.
            if remaining > 1 {
                continue;
            }
            if Self::is_research_blocked_disjoint(research_blocked, factory_arrays, fid) {
                return Err(super::compiled_state::DecompileReason::ResearchCapped {
                    factory: fid,
                });
            }
            // executed_factories is sorted by FactoryId.idx() at compile, so
            // pushing in iteration order keeps `completers` sorted.
            completers.push(fid);
            if let Some(outputs) = compiled.external_outputs.get(&fid) {
                for output in outputs {
                    // Record in apply order (completer × output): the 3a
                    // pre-check replays this exact sequence per storage.
                    push_sequence.push((output.storage, output.item_type, output.quantity));
                }
            }
            if let Some(inputs) = compiled.external_inputs.get(&fid) {
                for input in inputs {
                    Self::add_demand(
                        drain_demand,
                        (input.storage, input.item_type),
                        input.quantity as u32,
                    );
                }
            }
        }

        // 3. Pre-checks. Any failure surfaces the *first* completer that
        //    contributed to the failed (storage, item_type) in iteration
        //    order — keeps error attribution stable given a sorted
        //    `executed_factories` (see compile()).

        // 3a. Output pre-check: stable-sort the push sequence by storage
        //     (preserving apply order within each storage), then replay each
        //     storage's push run against a clone via `can_accept_all`. A
        //     shared-slot overflow that distinct item types would each slip
        //     past a per-item `can_accept` is caught here, and replaying
        //     apply order makes the verdict exact — it never false-accepts, so
        //     the apply-pass overflow arm is a defence-in-depth backstop.
        push_sequence.sort_by_key(|&(sid, _, _)| sid);
        for run in push_sequence.chunk_by(|a, b| a.0 == b.0) {
            let sid = run[0].0;
            let storage = &storages.items()[sid.idx()];
            let config = slot_limit_registry.get(storage.slot_limit_config_id());
            if let Some(item_type) =
                storage.can_accept_all(run.iter().map(|&(_, it, q)| (it, q)), config)
            {
                let factory = completers
                    .iter()
                    .copied()
                    .find(|&fid| {
                        compiled.external_outputs.get(&fid).is_some_and(|outs| {
                            outs.iter()
                                .any(|o| o.storage == sid && o.item_type == item_type)
                        })
                    })
                    .expect("push sequence entry implies a completer pushed it");
                return Err(super::compiled_state::DecompileReason::ExitOutputBlocked {
                    factory,
                    item_type,
                });
            }
        }

        // 3b. Input pre-check: every (storage, item_type) must have
        //     cumulative drain quantity available.
        for &((sid, item_type), cumulative) in drain_demand.iter() {
            let storage = &storages.items()[sid.idx()];
            if storage.item_count(item_type) < cumulative {
                let factory = completers
                    .iter()
                    .copied()
                    .find(|&fid| {
                        compiled.external_inputs.get(&fid).is_some_and(|ins| {
                            ins.iter()
                                .any(|i| i.storage == sid && i.item_type == item_type)
                        })
                    })
                    .expect("drain_demand key implies a completer drained it");
                return Err(
                    super::compiled_state::DecompileReason::SourceInputDepleted {
                        factory,
                        item_type,
                    },
                );
            }
        }

        Ok(network_power_delivered_val)
    }

    /// Compiled execution mode (optimized steady-state).
    ///
    /// In compiled mode, only executed factories run (sources, exits, power generators).
    /// Intermediate factories and routers are skipped; their state is frozen.
    ///
    /// External I/O is processed directly with storage (bypassing belts).
    ///
    /// Sets bits on `sync_executed_factories` for executed factories.
    /// Returns a [`CompiledOutcome`] describing whether to stay compiled, abort
    /// before applying (atomic, no tick advance), or decompile after a
    /// completed tick.
    fn run_compiled(&mut self, slot_limit_registry: &SlotLimitConfigRegistry) -> CompiledOutcome {
        let _phase = tracing::info_span!("run_compiled").entered();

        let compiled = match self.compiled_state.as_ref() {
            Some(c) => c,
            None => return CompiledOutcome::Ok,
        };

        // ---------------------------------------------------------------
        // Two-pass design:
        //
        //   Plan pass + pre-checks (`compiled_plan_precheck`, shared verbatim
        //   with the sticky-recompile attempt gate): the brownout check, the
        //   per-completer research-cap check, and the cumulative
        //   output-acceptance / input-availability pre-checks — same checks,
        //   same order. It fills this segment's scratch (completers in apply
        //   order, the apply-order push sequence, the summed drain demand), so
        //   the apply pass below reuses the completer list. Any failure returns
        //   Err with no side effects (not even the tick counter advances); the
        //   dispatch in `Segment::run` then decompiles and runs interpreted
        //   this same tick from a clean state. Sharing one body is
        //   load-bearing — a drifted dry run would re-open the sticky
        //   compile/decompile flap.
        //
        //   Apply pass: only reached when every check passed. Advance the
        //   tick counter, advance phases (decrement non-completers /
        //   restart completers in one merged loop), update lazy-compute
        //   accounting (last_computed_tick / last_observed_power) so
        //   post-decompile interpreted fast-forward stays correct, and
        //   then walk completers for the storage I/O and research-
        //   contribution side effects.
        // ---------------------------------------------------------------
        let network_power_delivered = match Self::compiled_plan_precheck(
            compiled,
            &self.factory_arrays,
            &self.storages,
            &self.network_satisfactions,
            &self.network_power_delivered,
            &self.research_blocked,
            slot_limit_registry,
            &mut self.compiled_completers,
            &mut self.compiled_push_sequence,
            &mut self.compiled_drain_demand,
        ) {
            Ok(power) => power,
            Err(reason) => return CompiledOutcome::AbortBeforeApply(reason),
        };

        // Disjoint-borrow handles so the apply-pass loop bodies can read/mutate
        // other Segment fields while iterating data owned by
        // self.compiled_state.
        let executed_factories = &compiled.executed_factories;
        let external_outputs = &compiled.external_outputs;
        let external_inputs = &compiled.external_inputs;

        // ---------------------------------------------------------------
        // 4. Apply pass. All pre-checks have passed; from here side
        //    effects are atomic and uninterruptible. Two loops:
        //
        //      4a — over `executed_factories`: phase advancement,
        //           lazy-compute accounting, and sync bitmap. Decrement
        //           and cycle-restart are folded into a single
        //           `set_remaining_ticks_in_cycle` call per factory by
        //           branching on the same `remaining <= 1` predicate the
        //           plan pass used.
        //
        //      4b — over `compiled_completers`: storage push, storage
        //           drain (unchecked — pre-check proved feasibility),
        //           and research-counter accumulation.
        //
        //    (a single merged pass over `executed_factories`, plus one
        //    over `completers`.)
        // ---------------------------------------------------------------

        self.current_tick = self.current_tick.wrapping_add(1);
        self.fluid_reports.clear();
        self.research_counters.clear();
        let current_tick = self.current_tick;

        // Post-apply decompile signal. A `StorageOverflow` fires mid-apply
        // (after the tick has advanced and earlier completers applied), so it
        // must NOT reuse the pre-apply abort path — that would re-run
        // interpreted and double-advance the tick. Instead we complete the
        // compiled tick and decompile at the end via `DecompileAfterApply`.
        let mut post_apply_decompile: Option<super::compiled_state::DecompileReason> = None;

        // 4a. Per executed factory: phase + accounting + sync bit.
        for &fid in executed_factories {
            let remaining = self.factory_arrays.remaining_ticks_in_cycle(fid);
            let new_remaining = if remaining <= 1 {
                // Completer: cycle ends this tick, restart with a fresh count.
                self.factory_arrays.ticks_per_cycle(fid)
            } else {
                remaining - 1
            };
            self.factory_arrays
                .set_remaining_ticks_in_cycle(fid, new_remaining);
            self.factory_arrays.mark_computed(fid, current_tick);
            self.factory_arrays
                .set_last_observed_power(fid, network_power_delivered);
            self.sync_executed_factories.set(fid.idx());
        }

        // 4b. Per completer: storage I/O + research accumulation.
        for &fid in &self.compiled_completers {
            if let Some(outputs) = external_outputs.get(&fid) {
                for output in outputs {
                    let sid = output.storage;
                    let overflow = {
                        let storage = &mut self.storages.items_mut()[sid.idx()];
                        let config = slot_limit_registry.get(storage.slot_limit_config_id());
                        storage.push(output.item_type, output.quantity, config)
                    };
                    Self::mark_storage_dirty_disjoint(
                        &mut self.cache_tracking,
                        self.storages.len(),
                        sid,
                    );
                    if overflow > 0 {
                        // Defence-in-depth backstop. The 3a pre-check now
                        // replays this exact per-storage push set via
                        // `can_accept_all` and aborts before apply if it would
                        // overflow, so this arm is unreachable in practice.
                        // Retained anyway: rather than destroy items, land the
                        // remainder in the completing factory's own (frozen)
                        // output buffer for this recipe slot — interpreted mode
                        // drains it next tick — and decompile once the tick
                        // completes.
                        let buffer_id = self
                            .factory_arrays
                            .output_buffer_ids(fid)
                            .get(output.output_index)
                            .copied();
                        let factory_cfg =
                            slot_limit_registry.get(self.factory_arrays.slot_limit_config_id(fid));
                        let landing = buffer_id
                            .and_then(|bid| self.connection_buffers.get_mut(bid))
                            .and_then(|buf| buf.as_output_item_mut());
                        let leftover = match landing {
                            Some(out) => {
                                out.inc_item_count(output.item_type, overflow, factory_cfg)
                            }
                            // No landing buffer for this slot — the whole
                            // remainder is unplaceable.
                            None => overflow,
                        };
                        if leftover > 0 {
                            // Both loss arms (missing buffer / buffer full) land
                            // here. Make the loss legible in release rather than
                            // dropping it on the floor behind the debug assert.
                            tracing::error!(
                                factory = fid.idx(),
                                storage = sid.idx(),
                                item_type = output.item_type,
                                lost = leftover,
                                "compiled-mode push overflow exceeded the frozen output-buffer \
                                 backstop; items lost (unreachable — the 3a admission pre-check \
                                 should have aborted this tick)"
                            );
                        }
                        debug_assert_eq!(
                            leftover, 0,
                            "compiled push overflow must fit the frozen factory output buffer"
                        );
                        post_apply_decompile.get_or_insert(
                            super::compiled_state::DecompileReason::StorageOverflow {
                                factory: fid,
                                storage: sid,
                                item_type: output.item_type,
                            },
                        );
                    }
                }
            }
            if let Some(inputs) = external_inputs.get(&fid) {
                for input in inputs {
                    let sid = input.storage;
                    let storage = &mut self.storages.items_mut()[sid.idx()];
                    storage.take_items_of_type_unchecked(input.item_type, input.quantity);
                    Self::mark_storage_dirty_disjoint(
                        &mut self.cache_tracking,
                        self.storages.len(),
                        sid,
                    );
                }
            }
            if let Some(config) = self.factory_arrays.config(fid) {
                for contrib in config.research_contributions() {
                    *self
                        .research_counters
                        .entry(contrib.research_type)
                        .or_insert(0) += contrib.amount as u64;
                }
            }
        }

        // Refresh the depletion horizon from post-apply storage
        // contents. Pure drains keep the absolute horizon invariant, but a
        // completer that PUSHES into a storage another `ExternalInput` drains
        // (both externally attributed on the same storage) does move it, so
        // recompute over the just-applied contents. Reuses the already
        // borrowed `external_inputs` rather than re-borrowing `compiled_state`.
        // If this tick decompiles (`post_apply_decompile`), `decompile()`
        // resets the horizon to `TICK_NEVER` right after — this write is then
        // moot but harmless.
        self.compiled_depletion_check_at = Self::compute_depletion_horizon(
            self.current_tick,
            external_inputs,
            &self.factory_arrays,
            &self.storages,
        );

        // Drop scratch contents so a snapshot taken between ticks doesn't
        // capture transient state. The capacity stays around — that's the
        // whole point of holding the Vecs on `Segment`.
        self.compiled_completers.clear();
        self.compiled_push_sequence.clear();
        self.compiled_drain_demand.clear();

        // In compiled mode, only factories are executed (no belts/routers).
        // satisfaction_changed is populated by CompositionDriver::run after segment execution.
        match post_apply_decompile {
            Some(reason) => CompiledOutcome::DecompileAfterApply(reason),
            None => CompiledOutcome::Ok,
        }
    }

    /// Inserts (or sums into existing) a `(key, qty)` entry in a sorted
    /// demand vector, preserving the sort. Used by `run_compiled`'s plan
    /// pass to accumulate per-(storage, item_type) cumulative drain demand
    /// without a HashMap allocation. (The push side is order-sensitive and
    /// uses an apply-order sequence instead — see `compiled_push_sequence`.)
    #[inline]
    fn add_demand(
        demand: &mut Vec<((StorageId, factory_types::ItemType), u32)>,
        key: (StorageId, factory_types::ItemType),
        qty: u32,
    ) {
        match demand.binary_search_by_key(&key, |(k, _)| *k) {
            Ok(idx) => demand[idx].1 += qty,
            Err(idx) => demand.insert(idx, (key, qty)),
        }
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
        let _phase = tracing::info_span!("run_interpreted").entered();
        // 1. Check if segment should run
        // (Skip this check for now - always run to maintain backward compatibility)

        // 2. Recompute execution order if topology changed
        if self.order_dirty {
            self.recompute_execution_order();
        }

        // 3. Advance global tick counter + clear transient state
        self.current_tick = self.current_tick.wrapping_add(1);
        self.fluid_reports.clear();
        self.research_counters.clear();

        // 4. Collect components due to run this tick (sets bits on sync bitmaps)
        //    Work set is fixed at tick start - no mid-tick additions
        {
            let _span = tracing::trace_span!("process_timed_wakes").entered();
            self.process_factory_timed_wakes();
            self.process_belt_timed_wakes();
            self.process_router_timed_wakes();
        }

        // Track belt timed wakes for SIMD viability analysis
        self.batch_metrics.belts_timed_wakes += self.sync_executed_belts.count_ones() as u64;

        // 5. Execute components using batched execution
        //    run_batched reads sync_executed_* bitmaps for due-set membership
        self.run_batched(networks, stack_size_config, slot_limit_registry);
    }

    /// Wakes a graph node for a specific tick.
    ///
    /// Dispatches to the appropriate SoA arrays based on node type.
    fn wake_graph_node(&mut self, node: GraphNode, tick: Ticks) {
        Self::wake_graph_node_disjoint(
            &mut self.factory_arrays,
            &mut self.router_arrays,
            &mut self.cache_tracking,
            node,
            tick,
        );
    }

    /// Disjoint-borrow form of [`wake_graph_node`] so callers iterating other
    /// `Segment` fields (e.g. `belt_io_topology_cache`) can avoid materialising
    /// a temporary `Vec` of wake targets just to release the `&self` reborrow.
    /// One `&mut CacheTracking` covers every wakeable signal — each arena's
    /// `wake` impl reaches the right field via `mark_dirty_in_tracking`.
    pub(super) fn wake_graph_node_disjoint(
        factory_arrays: &mut FactoryArrays,
        router_arrays: &mut RouterArrays,
        cache_tracking: &mut CacheTracking,
        node: GraphNode,
        tick: Ticks,
    ) {
        match node {
            GraphNode::Factory(fid) => factory_arrays.wake(fid, tick, Some(cache_tracking)),
            GraphNode::Storage(_) => {
                // Storages are passive - no wake state needed
            }
            GraphNode::Router(rid) => router_arrays.wake(rid, tick, Some(cache_tracking)),
            GraphNode::Port(_) => {
                // Slot wakes are handled separately
            }
        }
    }

    /// Wakes belt neighbors of a storage based on transition flags.
    ///
    /// Checks the storage's `became_non_empty` / `became_non_full` transition flags,
    /// clears them, and wakes the appropriate neighboring belts for the next tick.
    /// Used by both batch and scalar execution paths.
    pub(super) fn wake_storage_neighbors(&mut self, storage_id: StorageId, current_tick: Ticks) {
        let storage = &mut self.storages.items_mut()[storage_id.idx()];
        let wake_downstream = storage.became_non_empty();
        let wake_upstream = storage.became_non_full();
        storage.clear_transition_flags();

        if !wake_downstream && !wake_upstream {
            return;
        }
        // Transition fired → storage state changed in a way visible to
        // neighbors. The mutation methods + belt-step path
        // (batch_exec.rs:541) already cover non-transition slot changes; this
        // mark catches transitions that could otherwise slip through (e.g. a
        // mutation that crosses a transition without a belt step in the same
        // tick — rare, but cheap to be defensive).
        self.mark_storage_dirty(storage_id);

        let sid_idx = storage_id.idx();
        let next_tick = current_tick + 1;

        let belt_sleep_arrays = &mut self.belt_sleep_arrays;
        let cache_tracking = &mut self.cache_tracking;

        if wake_downstream {
            for &belt_id in self.storage_to_downstream_belts.get(sid_idx) {
                // Skip waking full belts - they can't pull anything anyway
                if let Some(belt) = self.belts.get(belt_id.idx())
                    && belt.is_full()
                {
                    continue;
                }
                belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
                self.batch_metrics.belts_event_wakes += 1;
            }
        }

        if wake_upstream {
            for &belt_id in self.storage_to_upstream_belts.get(sid_idx) {
                belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
                self.batch_metrics.belts_event_wakes += 1;
            }
        }
    }

    /// Executes a slot: drains input buffers into item_count,
    /// fills output buffers from item_count, and wakes neighboring belts on transitions.
    pub(super) fn execute_port_slot(
        &mut self,
        slot_bank_id: SlotBankId,
        slot_id: SlotId,
        current_tick: Ticks,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        self.batch_metrics.components_executed += 1;
        // Slot drain/fill may move items; mark the slot bank dirty for the cache.
        self.mark_slot_bank_dirty(slot_bank_id);

        // Read config for this slot (capacity, item_type)
        let sl = slot_id.0 as usize;
        let slot_bank_cfg = self.port_state.slot_banks().config(slot_bank_id);
        let slot_cfg = match slot_bank_cfg.and_then(|c| c.slots.get(sl)) {
            Some(cfg) => cfg,
            None => return,
        };
        let capacity = slot_cfg.capacity;
        let item_type = match slot_cfg.item_type {
            Some(t) => t,
            None => return, // Unconfigured slot — nothing to transfer
        };
        let slot_limit_config_id = slot_bank_cfg
            .map(|c| c.slot_limit_config_id)
            .expect("slot_bank_cfg checked above");
        let slot_limit_config = slot_limit_registry.get(slot_limit_config_id);

        // Phase 1+2: Drain input buffers + fill output buffers in one pass.
        // `execute_slot_transfer` looks the `SlotBank` up once
        // and runs both phases over the borrow (rather than re-fetching per
        // phase like the separate `drain_input_buffers` / `fill_output_buffers`
        // helpers do).
        self.port_state.slot_banks_mut().execute_slot_transfer(
            slot_bank_id,
            slot_id,
            capacity,
            item_type,
            &mut self.connection_buffers,
            slot_limit_config,
        );

        // Phase 3: Wake neighboring belts on state transitions
        self.wake_slot_neighbors(slot_bank_id, slot_id, current_tick);
    }

    /// Wakes belt neighbors of a slot based on transition flags.
    ///
    /// Checks the slot's `became_non_empty` / `became_non_full` transition flags,
    /// clears them, and wakes the appropriate neighboring belts for the next tick.
    pub(super) fn wake_slot_neighbors(
        &mut self,
        slot_bank_id: SlotBankId,
        slot_id: SlotId,
        current_tick: Ticks,
    ) {
        let si = slot_bank_id.0 as usize;
        let sl = slot_id.0 as usize;

        let slot_states = self.port_state.slot_banks_mut().slot_states_mut();
        let (wake_downstream, wake_upstream) = match slot_states
            .get_mut(si)
            .and_then(|slots| slots.check_and_clear_transitions(sl))
        {
            Some(flags) => flags,
            None => return,
        };

        if !wake_downstream && !wake_upstream {
            return;
        }

        let key = (slot_bank_id, slot_id);
        let next_tick = current_tick + 1;

        if wake_downstream && let Some(belts) = self.slot_output_belts.get(&key) {
            let belt_sleep_arrays = &mut self.belt_sleep_arrays;
            let cache_tracking = &mut self.cache_tracking;
            for &belt_id in belts {
                if let Some(belt) = self.belts.get(belt_id.idx())
                    && belt.is_full()
                {
                    continue;
                }
                belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
                self.batch_metrics.belts_event_wakes += 1;
            }
        }
        if wake_upstream {
            // Space opened in a slot → request a slot-bank wake for
            // demand re-evaluation: push a [`PortObservable`] onto the
            // [`Segment::port_observables`] channel. The observable is
            // snapshot from the just-consumed slot state via
            // [`SegmentPortState::snapshot_port_observable`] — the
            // snapshot reads `became_non_*` non-destructively
            // (`check_and_clear_transitions` has already cleared the
            // bools at this point), so we override
            // `became_non_full`/`became_non_empty` from the
            // just-consumed `(wake_upstream, wake_downstream)` locals
            // to carry the authoritative transition state to the
            // consumer. The cache
            // dirty mark is already covered by `execute_port_slot`'s
            // unconditional `self.mark_slot_bank_dirty(slot_bank_id)`.
            let observable = {
                let segment_id = self.id();
                let port = &self.port_state;
                let mut obs = port.snapshot_port_observable(segment_id, slot_bank_id, slot_id);
                obs.became_non_full = wake_upstream;
                obs.became_non_empty = wake_downstream;
                obs
            };
            self.port_observables.push(observable);

            if let Some(belts) = self.slot_input_belts.get(&key) {
                let belt_sleep_arrays = &mut self.belt_sleep_arrays;
                let cache_tracking = &mut self.cache_tracking;
                for &belt_id in belts {
                    belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
                    self.batch_metrics.belts_event_wakes += 1;
                }
            }
        }
    }

    /// Wakes the **output** belts of a supply slot (cancel-lane
    /// seam, called cross-crate by `SpatialSim::cancel`).
    ///
    /// When a flight is cancelled before its `Withdraw` fires,
    /// releasing the slot's `reserved_outgoing` raises
    /// `available_to_supply` from `0` → positive WITHOUT any raw
    /// `item_count` transition. The normal `became_non_empty`
    /// downstream-belt wake in `Self::wake_slot_neighbors`
    /// (driven by raw empty→non-empty) therefore does NOT fire, so a
    /// sleeping output belt would never learn the freed cargo is
    /// pushable — a silent stall. The cancel path calls this after a
    /// successful `slot_clear_outgoing_reservation` **only** when the
    /// release took `available_to_supply` `0` → positive, so it never
    /// spuriously wakes belts that were not blocked.
    ///
    /// Body mirrors the `wake_downstream` branch of
    /// `Self::wake_slot_neighbors` verbatim (full belts are
    /// skipped — they can't pull anything anyway). A slot with no output
    /// belt is a no-op (this path sets no transition flags, so none are
    /// left behind spuriously). Disjoint field borrows:
    /// `slot_output_belts` / `belts` (read) vs `belt_sleep_arrays`
    /// / `cache_tracking` / `batch_metrics` (write).
    pub fn wake_supply_slot_output_belts(
        &mut self,
        slot_bank_id: SlotBankId,
        slot_id: SlotId,
        current_tick: Ticks,
    ) {
        let key = (slot_bank_id, slot_id);
        let next_tick = current_tick + 1;
        if let Some(belts) = self.slot_output_belts.get(&key) {
            let belt_sleep_arrays = &mut self.belt_sleep_arrays;
            let cache_tracking = &mut self.cache_tracking;
            for &belt_id in belts {
                if let Some(belt) = self.belts.get(belt_id.idx())
                    && belt.is_full()
                {
                    continue;
                }
                belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
                self.batch_metrics.belts_event_wakes += 1;
            }
        }
    }

    /// Requests a slot-bank wake for the current tick + marks the cache
    /// dirty. The wake is recorded as a [`PortObservable`] push onto
    /// the `Segment.port_observables` channel. The observable
    /// targets `SlotId(0)` — bank-level wake (matches
    /// [`crate::port::CorePort`]'s `SlotId(0)` convention for
    /// bank-level identity). Transition
    /// bits are `false` (this is an unconditional wake, not a
    /// transition-driven one) — the consumer wakes per observable
    /// regardless of bits. The cache dirty mark is made explicitly
    /// here, not bundled into a wake call.
    pub fn wake_slot_bank(&mut self, slot_bank_id: SlotBankId) {
        self.mark_slot_bank_dirty(slot_bank_id);
        let observable = {
            let segment_id = self.id();
            let port = &self.port_state;
            port.snapshot_port_observable(segment_id, slot_bank_id, SlotId(0))
        };
        self.port_observables.push(observable);
    }

    /// Applies every queued substrate effect due at exactly
    /// `current_tick` — the **wave-head apply**. Core owns the
    /// `effect_apply_queue` drain: called once per segment per tick at
    /// the head of [`super::Universe::prepare_and_run_segment`], on the
    /// segment's pinned wave worker, under the same lock hold as
    /// `segment.run()` — so this tick's effects are observable to this
    /// segment's same-tick `run()` (deposit-before-belt-pull), and any
    /// addon `pre_core` enqueue (same-tick included) lands before the
    /// drain regardless of composition slice order.
    ///
    /// Addons are pure **producers** on this channel
    /// ([`SegmentPortState::enqueue_effect`]); a tick-time addon drain
    /// trips the channel-ownership debug counter
    /// ([`SegmentPortState::drain_effects_at`]). A `post_core` producer
    /// must future-stamp (`>= current_tick + 1`); a same-tick `post_core`
    /// enqueue is caught by the stale-key assert at the next wave
    /// drain. Cancel sweeps (`sweep_effects`) are addon `pre_core` work
    /// and therefore always complete before this drain.
    ///
    /// Per-arm behavior (each substrate-only; the slot-bank ABA
    /// gate validates `is_valid && generation == stamp` before any
    /// mutation — a mismatch is a silent skip, the NEW occupant's row
    /// must not be touched):
    /// * `PortWithdraw` — `remove_items` (items + `reserved_outgoing`
    ///   atomically; sets `became_non_full`) → push a
    ///   `(bank, generation)` record onto the per-tick applied log
    ///   (drained by the spatial addon's `post_core`, which re-snapshots
    ///   the bank's capacity live for the rebroadcast) → slot-bank cache
    ///   dirty mark. **No wake.**
    /// * `PortDeposit` — `add_items` (sets `became_non_empty`) →
    ///   [`Self::wake_slot_bank`] (the same core wake the in-wave
    ///   charging path uses: dirty mark + a [`PortObservable`] push;
    ///   the spatial `is_awake` flip happens at the addon's `post_core`
    ///   observable drain, before demand-gen reads it). ABA skip
    ///   suppresses the deposit AND the wake. The demander-side
    ///   reservation clear rides the consumer-private
    ///   `SchedulerEventKind::DeliveryCleanup` event, applied by the
    ///   spatial addon's `pre_core` scheduler-event drain — the
    ///   cleanup and this deposit touch disjoint saturating fields
    ///   (`reserved_incoming` vs `item_count`), so the
    ///   spatial-before-substrate order is state-equivalent.
    /// * `PowerBufferDrain` — **double**-generation-gated best-effort
    ///   trip-energy debit: the owner-bank ABA gate
    ///   (`slot_bank_aba_ok`, the removed-owner discipline — a
    ///   killed flight's future-stamped cancel can lose the race to
    ///   the dispatch-tick drain, and the owner gate no-ops it), then
    ///   the buffer's own generation gate + clamp
    ///   ([`crate::power::PowerBufferArrays::drain_checked`]). **No
    ///   wake, no dirty mark**. Within-Vec order
    ///   keeps EnergyWithdraw-before-Withdraw exactly as enqueued.
    ///
    /// The item reservation (`apply_port_reserve`) is an in-place call
    /// under the live
    /// segment lock — [`CoreEffect`] has no queued variant for it,
    /// so this match is exhaustive over exactly the
    /// three queueable effects.
    ///
    /// The per-arm `port/node.segment != self.id` misroute guard is
    /// debug-asserted, then release-skipped (fail-soft posture —
    /// callers route effects onto the owning segment, so a misroute is
    /// a routing bug surfaced loudly in debug builds).
    pub fn apply_due_port_effects(&mut self, current_tick: Ticks) {
        let effects = self.port_state.drain_effects_at(current_tick);
        for ee in &effects {
            match ee.effect {
                CoreEffect::PortWithdraw {
                    port: cp,
                    bank_generation,
                    item,
                    qty,
                } => {
                    debug_assert_eq!(
                        cp.segment, self.id,
                        "misrouted PortWithdraw drained on segment {:?} (correlation {:?})",
                        self.id, ee.correlation
                    );
                    if cp.segment != self.id {
                        continue;
                    }
                    // Slot-bank ABA defense. Skip silently if
                    // the supplier was tombstoned (`!is_valid`) or
                    // reused (generation mismatch) since enqueue. Both
                    // predicates are required — a tombstoned-but-not-
                    // yet-reused slot keeps its pre-tombstone
                    // `generations[idx]`, so the generation check alone
                    // would falsely match. No `remove_items`, no applied-
                    // withdraw record (so no rebroadcast against the
                    // stale identity), no dirty mark.
                    let st = cp.port.bank;
                    if !self
                        .port_state
                        .slot_banks
                        .slot_bank_aba_ok(st, bank_generation)
                    {
                        continue;
                    }
                    // Cross-item-withdrawal guard (withdraw-apply half) —
                    // defense-in-depth. `remove_items` is type-blind, so if
                    // the supply slot were re-typed between this flight
                    // reserving its cargo and the pickup applying, committing
                    // would drain the slot's now-different stock and deliver
                    // it as `item`. Release the stale outgoing reservation and
                    // skip the withdraw — no cross-item removal, no rebroadcast
                    // against the stale identity.
                    //
                    // The guard alone is incomplete: the paired far-side
                    // `PortDeposit` is a separately-scheduled effect that would
                    // still fire its `qty` and fabricate phantom items at the
                    // demander. Core stays effect-local / flight-ignorant — it
                    // cannot reach that deposit — so it instead REPORTS the
                    // bounce (the bare `correlation`, pushed below). The
                    // out-of-core consumer recovers the paired effect from its
                    // own bookkeeping and sweeps or redirects it.
                    // This mirrors the demander-side deposit cross-item guard
                    // below.
                    if qty > 0
                        && self.port_state.slot_banks.slot_item_type(st, cp.port.slot) != Some(item)
                    {
                        self.port_state.slot_banks.release_outgoing_reservation(
                            st,
                            cp.port.slot,
                            qty,
                        );
                        self.mark_slot_bank_dirty(st);
                        // Report the bounce so the spatial addon
                        // sweeps the paired (future-keyed) `PortDeposit`
                        // before it fabricates phantom cargo at the demander.
                        // Only the correlation is needed — the addon recovers
                        // the demander segment from its flight row.
                        self.withdraw_bounces.push(ee.correlation);
                        continue;
                    }
                    self.port_state
                        .slot_banks
                        .remove_items(st, cp.port.slot, qty);
                    // Record only the supplier slot bank + the ABA stamp
                    // just validated above. The spatial addon's
                    // `post_core` re-snapshots this slot bank's capacity
                    // live (the spatial capacity rebroadcast) — it does not
                    // replay any value captured here — so the log needs
                    // no observable, item, or slot, just the identity to
                    // rebroadcast and re-gate against.
                    self.applied_port_withdraws.push((st, bank_generation));
                    // Slot state (`item_count`, `reserved_outgoing`)
                    // changed — mark for the client cache sync (the
                    // `client-cache-tracking` cfg lives in the
                    // `CacheTracking` method body, never at callsites).
                    self.mark_slot_bank_dirty(st);
                }
                CoreEffect::PortDeposit {
                    port: cp,
                    bank_generation,
                    item,
                    qty,
                } => {
                    debug_assert_eq!(
                        cp.segment, self.id,
                        "misrouted PortDeposit drained on segment {:?} (correlation {:?})",
                        self.id, ee.correlation
                    );
                    if cp.segment != self.id {
                        continue;
                    }
                    // The ABA skip suppresses the deposit AND the
                    // wake — a stale wake on the NEW demander would
                    // advertise wake-state on a slot that didn't
                    // actually receive items.
                    let st = cp.port.bank;
                    if !self
                        .port_state
                        .slot_banks
                        .slot_bank_aba_ok(st, bank_generation)
                    {
                        continue;
                    }
                    // Cross-item-deposit guard (deposit-apply half) —
                    // the demander-side mirror of the `PortWithdraw` arm's
                    // cross-item guard. `add_items` is type-blind, so if the
                    // demander slot were re-typed between this flight being
                    // scheduled and the deposit applying, committing would
                    // deliver `item` into a slot now holding a different
                    // type (an item-mix phantom). The ABA gate above already
                    // handled slot-bank REMOVAL/reuse (silent skip); this guard
                    // handles a still-live-but-RE-TYPED slot. On a bounce:
                    // do NOT `add_items`, do NOT wake — instead report on the
                    // transient `deposit_bounces` log so the spatial addon
                    // can redirect the cargo home (PUSH) or drop it (PULL).
                    // The "consumer owns its cargo in transit" model: a deposit
                    // is ATTEMPTED at apply against live slot state and
                    // BOUNCES on failure rather than fabricating items.
                    if qty > 0
                        && self.port_state.slot_banks.slot_item_type(st, cp.port.slot) != Some(item)
                    {
                        self.deposit_bounces.push(DepositBounce {
                            correlation: ee.correlation,
                            item,
                            qty,
                            bank: st,
                            slot: cp.port.slot,
                        });
                        continue;
                    }
                    self.port_state.slot_banks.add_items(st, cp.port.slot, qty);
                    // Wake intrinsic to items arriving
                    // (`docs/claude/closed-core-boundary.md` §2.4
                    // "Wake") — dirty mark + observable push;
                    // the spatial `is_awake` flip rides the `post_core`
                    // observable drain, before demand-gen reads it.
                    self.wake_slot_bank(st);
                }
                CoreEffect::PowerBufferDrain {
                    buffer,
                    buffer_generation,
                    owner,
                    owner_generation,
                    amount,
                } => {
                    // Owner-bank ABA gate FIRST (the
                    // removed-owner discipline): removed-owner cancels
                    // are future-stamped (`removal +` the pipeline
                    // delay), so an owner removed after
                    // enqueue can have its dispatch-tick drain fire
                    // before the cancel sweep arrives — without this
                    // gate a killed flight would spend buffer charge.
                    // `is_valid && generation match` both required (a
                    // tombstoned-not-yet-reused slot keeps its
                    // pre-tombstone generation).
                    if !self
                        .port_state
                        .slot_banks
                        .slot_bank_aba_ok(owner, owner_generation)
                    {
                        continue;
                    }
                    // Buffer gate + clamp: `drain_checked` no-ops on a
                    // stale buffer generation (removed / removed-and-
                    // reused since the commit stamped it) and clamps to
                    // the available charge — best-effort by design; the
                    // server's commit gate + ledger own overcommit
                    // prevention, and a marginal race under-drains
                    // rather than going negative. The agent-side
                    // reservoir decrement rides the spatial
                    // `SchedulerEventKind::Dispatch` event, applied by
                    // the addon's `pre_core` drain.
                    self.power_buffer_arrays
                        .drain_checked(buffer, buffer_generation, amount);
                }
            }
        }
    }

    /// Cross-crate drain of the per-segment
    /// **tick-time** [`PortObservable`] log. Called by
    /// `factory_drone::SpatialSim::post_core` to apply tick-time
    /// slot-bank wakes onto the spatial-owned `is_awake`. The
    /// counterpart commit-time channel rides
    /// `crate::world::mutation::CommitResult.port_observables` (a
    /// return-value Vec, drained synchronously inside
    /// `SpatialSim::commit_segment_batch_paired`) — that Vec is
    /// separate and does NOT flow through this accessor.
    ///
    /// Returns the current `Vec<PortObservable>` and replaces the
    /// field with an empty Vec — the post-drain invariant is that
    /// `port_observables.is_empty()`. Exposing a `pub` accessor (not a
    /// `pub` field) means external callers observe only the drain
    /// operation, not the field's existence.
    ///
    /// **Channel-ownership contract:**
    /// at most one orchestrator-side caller (composition addon) may
    /// drain this channel per orchestrator tick. The drain counter is
    /// debug-asserted: a second tick-time call fires `debug_assert!`.
    /// Reset per tick by [`Self::reset_per_tick_drain_counters`] (driver-
    /// invoked via
    /// [`crate::world::Universe::reset_per_tick_segment_drain_counters`]).
    /// Mirrors the [`crate::world::Universe::drain_structural_log`]
    /// once-per-tick drain pattern for per-segment channels.
    pub fn take_port_observables(&mut self) -> Vec<PortObservable> {
        #[cfg(debug_assertions)]
        {
            self.port_observables_drain_count = self.port_observables_drain_count.saturating_add(1);
            debug_assert!(
                self.port_observables_drain_count == 1,
                "Segment::take_port_observables called {} times this orchestrator tick on \
                 segment {:?} — channel-ownership contract violated. At most one composition \
                 addon may drain `port_observables` per tick (see CompositionDriver / Addon \
                 docs in the driver crate).",
                self.port_observables_drain_count,
                self.id
            );
        }
        std::mem::take(&mut self.port_observables)
    }

    /// Cross-crate drain of the per-segment per-tick applied-withdraw
    /// log (`(SlotBankId, SlotBankGeneration)` records) filled by the
    /// wave-head [`Self::apply_due_port_effects`]. Called by
    /// `factory_drone::SpatialSim::post_core` to feed
    /// `segment_spatial_state::rebuild_pickup_broadcasts` — which dedups
    /// the touched slot banks and re-advertises each one's capacity live
    /// against post-Dispatch reservoir state.
    ///
    /// Returns the current Vec and replaces the field with an empty Vec
    /// — the post-drain invariant is `applied_port_withdraws.is_empty()`.
    ///
    /// **Channel-ownership contract:**
    /// at most one orchestrator-side caller (composition addon) may
    /// drain this channel per orchestrator tick; a second tick-time call
    /// fires `debug_assert!`. Reset per tick by
    /// [`Self::reset_per_tick_drain_counters`].
    pub fn take_applied_port_withdraws(&mut self) -> Vec<(SlotBankId, SlotBankGeneration)> {
        #[cfg(debug_assertions)]
        {
            self.applied_port_withdraws_drain_count =
                self.applied_port_withdraws_drain_count.saturating_add(1);
            debug_assert!(
                self.applied_port_withdraws_drain_count == 1,
                "Segment::take_applied_port_withdraws called {} times this orchestrator tick \
                 on segment {:?} — channel-ownership contract violated. At most one \
                 composition addon may drain `applied_port_withdraws` per tick (see \
                 CompositionDriver / Addon docs in the driver crate).",
                self.applied_port_withdraws_drain_count,
                self.id
            );
        }
        std::mem::take(&mut self.applied_port_withdraws)
    }

    /// Non-destructive length read of the
    /// `applied_port_withdraws` field for the
    /// `factory_drone::SpatialSim::pre_core` "empty at tick boundary"
    /// sanity-check (same shape as
    /// [`Self::port_observables_len_for_sanity_check`]).
    pub fn applied_port_withdraws_len_for_sanity_check(&self) -> usize {
        self.applied_port_withdraws.len()
    }

    /// Cross-crate drain of the per-segment per-tick deposit-bounce log
    /// ([`DepositBounce`] records) filled by the wave-head
    /// [`Self::apply_due_port_effects`] on a cross-item deposit bounce.
    /// Called by `factory_drone::SpatialSim::post_core`: the
    /// **server** reacts (PUSH carry-home redirect / PULL drop); a
    /// client mirror drains-and-discards (it reacts to the wire
    /// `BouncedRedeposit`, not this log).
    ///
    /// Returns the current Vec and replaces the field with an empty Vec
    /// — the post-drain invariant is `deposit_bounces.is_empty()`.
    ///
    /// **Channel-ownership contract:** at most one orchestrator-side
    /// caller (composition addon) may drain this channel per orchestrator
    /// tick; a second tick-time call fires `debug_assert!`. Reset per
    /// tick by [`Self::reset_per_tick_drain_counters`].
    pub fn take_deposit_bounces(&mut self) -> Vec<DepositBounce> {
        #[cfg(debug_assertions)]
        {
            self.deposit_bounces_drain_count = self.deposit_bounces_drain_count.saturating_add(1);
            debug_assert!(
                self.deposit_bounces_drain_count == 1,
                "Segment::take_deposit_bounces called {} times this orchestrator tick \
                 on segment {:?} — channel-ownership contract violated. At most one \
                 composition addon may drain `deposit_bounces` per tick (see \
                 CompositionDriver / Addon docs in the driver crate).",
                self.deposit_bounces_drain_count,
                self.id
            );
        }
        std::mem::take(&mut self.deposit_bounces)
    }

    /// Non-destructive length read of the `deposit_bounces` field for the
    /// `factory_drone::SpatialSim::pre_core` "empty at tick boundary"
    /// sanity-check (same shape as
    /// [`Self::applied_port_withdraws_len_for_sanity_check`]).
    pub fn deposit_bounces_len_for_sanity_check(&self) -> usize {
        self.deposit_bounces.len()
    }

    /// Cross-crate drain of the per-segment per-tick withdraw-bounce log
    /// ([`CoreCorrelationId`]s) filled by the wave-head
    /// [`Self::apply_due_port_effects`] on a cross-item withdraw bounce.
    /// Called by `factory_drone::SpatialSim::post_core`: the
    /// **server** reacts (sweep the paired pending `PortDeposit` + emit the
    /// `WithdrawBounceSweep` op); a client mirror drains-and-discards (it
    /// reacts to the wire op, not this log). Same channel-ownership
    /// contract + lifecycle as [`Self::take_deposit_bounces`].
    pub fn take_withdraw_bounces(&mut self) -> Vec<CoreCorrelationId> {
        #[cfg(debug_assertions)]
        {
            self.withdraw_bounces_drain_count = self.withdraw_bounces_drain_count.saturating_add(1);
            debug_assert!(
                self.withdraw_bounces_drain_count == 1,
                "Segment::take_withdraw_bounces called {} times this orchestrator tick \
                 on segment {:?} — channel-ownership contract violated. At most one \
                 composition addon may drain `withdraw_bounces` per tick (see \
                 CompositionDriver / Addon docs in the driver crate).",
                self.withdraw_bounces_drain_count,
                self.id
            );
        }
        std::mem::take(&mut self.withdraw_bounces)
    }

    /// Non-destructive length read of the `withdraw_bounces` field for the
    /// `factory_drone::SpatialSim::pre_core` "empty at tick boundary"
    /// sanity-check (same shape as
    /// [`Self::deposit_bounces_len_for_sanity_check`]).
    pub fn withdraw_bounces_len_for_sanity_check(&self) -> usize {
        self.withdraw_bounces.len()
    }

    /// Reset the per-tick drain counters for the five
    /// `Segment`-resident channel-ownership debug-asserts
    /// ([`Self::take_port_observables`] +
    /// [`Self::take_applied_port_withdraws`] +
    /// [`Self::take_deposit_bounces`] + [`Self::take_withdraw_bounces`] +
    /// [`SegmentPortState::drain_effects_at`](crate::port::SegmentPortState::drain_effects_at)).
    /// Invoked per-segment by `CompositionDriver::run` at tick start
    /// via
    /// [`crate::world::Universe::reset_per_tick_segment_drain_counters`].
    /// No-op outside debug builds.
    pub fn reset_per_tick_drain_counters(&mut self) {
        #[cfg(debug_assertions)]
        {
            self.port_observables_drain_count = 0;
            self.applied_port_withdraws_drain_count = 0;
            self.deposit_bounces_drain_count = 0;
            self.withdraw_bounces_drain_count = 0;
        }
        self.port_state.reset_per_tick_drain_counters();
    }

    /// Non-destructive length read of the
    /// `port_observables` field for the
    /// `factory_drone::SpatialSim::pre_core` "empty at
    /// tick boundary" sanity-check. Returns the current Vec length
    /// without taking ownership; cross-crate-callable via this
    /// narrower `pub` accessor (so we don't have to widen the field
    /// itself to `pub`).
    pub fn port_observables_len_for_sanity_check(&self) -> usize {
        self.port_observables.len()
    }

    /// Returns the `factory-core`-owned half of a slot bank's observable
    /// state — every field of the full joined slot-bank info
    /// **except** `coordinates` / `network_id`
    /// and the 4 transport-agent count fields, which
    /// all live on the spatial-owned per-segment spatial index under
    /// the closed-core boundary. `None` if the id is out of range or
    /// refers to a tombstoned slot.
    ///
    /// The driver-side `factory_drone::SpatialSim` joins this with the
    /// spatial-side `coordinates` / `network_id` / 4 agent counts to
    /// rebuild the full joined info.
    ///
    /// Liveness is checked via the `is_alive` bitmap before any field
    /// reads — `arrays.config(id)` is a plain `Vec::get` that would
    /// otherwise return a default-initialized `SlotBankConfig` for a
    /// tombstoned-but-in-bounds slot, silently producing a "ghost"
    /// core-fields record.
    pub fn slot_bank_info(&self, id: SlotBankId) -> Option<SlotBankInfo> {
        let arrays = self.port_state.slot_banks();
        if !arrays.is_valid(id) {
            return None;
        }
        let config = arrays.config(id)?.clone();

        let slot_bank = arrays.slot_bank(id);
        let slots: Vec<SlotInfo> = (0..config.slots.len())
            .map(|i| SlotInfo {
                config: config.slots[i].clone(),
                item_count: slot_bank.and_then(|s| s.item_count(i)).unwrap_or(0),
                reserved_outgoing: slot_bank.and_then(|s| s.reserved_outgoing(i)).unwrap_or(0),
                reserved_incoming: slot_bank.and_then(|s| s.reserved_incoming(i)).unwrap_or(0),
            })
            .collect();

        Some(SlotBankInfo { config, slots })
    }

    // There is no `Segment`-level slot-bank agent-count accessor — the
    // transport-agent reservoir lives on the spatial-owned per-segment
    // spatial index; the joined accessor lives on the driver-side
    // `factory_drone::SpatialSim`.

    /// Clears and resizes all per-tick sync bitmaps to match current entity counts.
    ///
    /// Must be called at the start of each tick, before the power/fluid phases
    /// set bits on `sync_satisfaction_changed` and before `run()` populates the
    /// executed bitmaps. Handles entities added via mutation since the last tick.
    pub fn prepare_sync_bitmaps(&mut self) {
        let _span = tracing::trace_span!("prepare_sync_bitmaps").entered();
        // Execution dispatch tables: clear + resize unconditionally — they
        // serve `process_*_timed_wakes` and the `due_*_set` filter inside
        // `batch_exec`, both of which run in every build (server included).
        self.sync_executed_factories
            .clear_and_resize(self.factory_arrays.len());
        self.sync_executed_belts
            .clear_and_resize(self.belt_sleep_arrays.len());
        self.sync_executed_routers
            .clear_and_resize(self.router_arrays.len());
        self.sync_satisfaction_changed
            .clear_and_resize(self.factory_arrays.len());
        // Cache-tracking bitmaps: resize WITHOUT clearing. Bits set by
        // mutations between ticks (via `Universe::commit_segment_batch`,
        // before `run()` starts) must survive to be consumed by
        // `sync_entities` AFTER `run()` completes; the client clears
        // them via `clear_dirty_bitmaps` at the end of `sync_entities`.
        // Server-only builds (no `client-cache-tracking` feature)
        // compile `CacheTracking::prepare`'s body to a no-op,
        // so the bitmaps stay at len 0.
        self.cache_tracking.prepare(ArenaLens {
            factories: self.factory_arrays.len(),
            routers: self.router_arrays.len(),
            storages: self.storages.len(),
            slot_banks: self.port_state.slot_banks().len(),
            belts: self.belt_sleep_arrays.len(),
            tanks: self.fluid_tanks.len(),
        });
    }

    /// Clears the per-tick dirty bitmaps for routers / storages / slot banks.
    ///
    /// Called by `factory-client::ClientServices::sync_entities` after it
    /// has read the bitmaps and propagated dirty marks into the per-cache
    /// `EntityCache::dirty` sets. Distinct from `prepare_sync_bitmaps` (which
    /// only resizes) so mutation-time dirty bits survive the run() lifecycle
    /// — see lifecycle comment on `prepare_sync_bitmaps`.
    pub fn clear_dirty_bitmaps(&mut self) {
        // Server-only builds compile `CacheTracking::clear`'s body to a
        // no-op — the trace span lives inside that body so server builds
        // pay zero per-tick cost from this method (the function body
        // resolves to an empty inline call).
        #[cfg(feature = "client-cache-tracking")]
        {
            let _span = tracing::trace_span!("clear_dirty_bitmaps").entered();
            self.cache_tracking.clear();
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

    /// Returns a reference to the segment's belt sleep arrays (SoA execution state).
    pub fn belt_sleep_arrays(&self) -> &BeltSleepArrays {
        &self.belt_sleep_arrays
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    // === Per-Tick Sync Bitmap Accessors ===

    /// Returns the bitmap of factories that executed this tick.
    ///
    /// Populated by `run()`. Use `iter_set_bits()` to iterate executed indices.
    /// Construct narrow IDs via `FactoryId::new(idx as u16)`.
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

    /// Returns the bitmap of factories whose power or fluid satisfaction changed
    /// this tick.
    ///
    /// Set by the Universe power phase and the fluid phase
    /// before `run()`. May overlap with `executed_factories_bitmap()`.
    pub fn satisfaction_changed_bitmap(&self) -> &PackedBitmap {
        &self.sync_satisfaction_changed
    }

    /// Returns the per-segment client-cache tracking signal bundle.
    /// Aggregates dirty + removed bitmaps and the recipe-resize-only
    /// `factory_buffer_ids_changed` bitmap. Per-bitmap accessors below
    /// remain for callers that only want one signal.
    pub fn cache_tracking(&self) -> &CacheTracking {
        &self.cache_tracking
    }

    /// Returns the bitmap of factories whose mutation-time state changed
    /// (buffer push/pull, recipe change). Disjoint from
    /// `executed_factories_bitmap`, which is the execution dispatch table.
    /// Consumed by `factory-client` for cache sync.
    pub fn dirty_factories_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.factory_dirty()
    }

    /// Returns the bitmap of routers whose state changed this tick — dirty
    /// signal for the client router cache. Populated by mutations and
    /// execution; consumed by `factory-client` before the next tick clears it.
    pub fn dirty_routers_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.router_dirty()
    }

    /// Returns the bitmap of storages whose state changed this tick — dirty
    /// signal for the client storage cache.
    pub fn dirty_storages_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.storage_dirty()
    }

    /// Returns the bitmap of slot banks whose state changed this tick — dirty
    /// signal for the client slot-bank cache.
    pub fn dirty_slot_banks_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.slot_bank_dirty()
    }

    /// Returns the bitmap of belts whose mutation-time state changed this
    /// tick (add, extend/shrink, reconnect, non-cascade endpoint
    /// disconnect). Disjoint from `executed_belts_bitmap`, which covers
    /// execution-time item-flow updates. Consumed by `factory-client` to
    /// refresh belt cache entries that changed structurally without
    /// necessarily executing.
    pub fn dirty_belts_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.belt_dirty()
    }

    /// Returns the bitmap of factories tombstoned this tick. Consumed by
    /// `factory-client` cache pruning before walking the dirty bitmaps.
    pub fn removed_factories_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.factory_removed()
    }

    /// Returns the bitmap of routers tombstoned this tick.
    pub fn removed_routers_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.router_removed()
    }

    /// Returns the bitmap of storages tombstoned this tick.
    pub fn removed_storages_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.storage_removed()
    }

    /// Returns the bitmap of slot banks tombstoned this tick.
    pub fn removed_slot_banks_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.slot_bank_removed()
    }

    /// Returns the bitmap of belts tombstoned this tick (direct removal or
    /// cascade from removed factories / routers / storages / slot banks / fluid
    /// nodes).
    pub fn removed_belts_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.belt_removed()
    }

    /// Returns the bitmap of fluid tanks tombstoned this tick. Consumed by
    /// the client's per-world fluid-tank cache pruning so a stale
    /// `FluidTankRef` in the observation set can't silently latch onto a
    /// recycled slot.
    pub fn removed_tanks_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.tank_removed()
    }

    /// Returns the bitmap of factories whose connection-buffer IDs changed
    /// this tick (recipe resize). Consumed by `factory-client` to invalidate
    /// the buffer-ID cache only on actual resizes — push/pull and recipe
    /// set/clear leave buffer IDs intact and don't appear here.
    pub fn buffer_ids_changed_bitmap(&self) -> &PackedBitmap {
        self.cache_tracking.factory_buffer_ids_changed()
    }

    // === Internal Dirty-Bitmap Mutators ===
    //
    // Centralised "what does dirty mean for entity X" helpers — every
    // mutation/execution code path that changes router / storage / slot-bank
    // state calls one of these instead of poking the bitmap directly.
    //
    // Each helper auto-resizes the bitmap to match the underlying SoA
    // array's `len()` before setting the bit. This handles the case where
    // an entity was added via mutation (extending the SoA array) but
    // `prepare_sync_bitmaps()` hasn't yet run to resize the bitmap —
    // without auto-resize, the dirty mark for the freshly-added entity
    // would silently drop. Out-of-bounds ids past the SoA length are
    // ignored (defensive — shouldn't happen if callers pass valid ids).
    //
    // Adders (`add_factory_to_segment`, `add_storage_to_segment`,
    // `add_slot_bank_to_segment`, `add_router_to_segment` in `mutation.rs`)
    // intentionally do NOT call `mark_*_dirty` for the freshly-added
    // entity. Initial cache population goes through the observation
    // eager-sync path (`ObservationMut::observe_*` → `sync_single_*` /
    // `sync_observed_*`, iterate-all), which reads every observed entity
    // regardless of dirty state. A new entity that's never observed
    // doesn't need a dirty bit; an entity that gets observed after add
    // is populated by the eager-sync at observation time. This keeps the
    // dirty bitmap "what changed since last sync" rather than "what was
    // touched this tick", and avoids redundant marks on the add path.

    /// Marks a factory dirty for cache sync. Disjoint from waking the
    /// factory for execution (which goes through `factory_arrays.wake` to
    /// schedule it on `wake_at_tick`). Called from mutation paths that
    /// change a factory's observable state without necessarily scheduling
    /// it for the next tick — e.g. `factory_buffer_push`/`_pull`, recipe
    /// resize, recipe set/clear.
    #[inline]
    pub(crate) fn mark_factory_dirty(&mut self, id: FactoryId) {
        self.cache_tracking
            .mark_factory_dirty(self.factory_arrays.len(), id);
    }

    /// Marks a router dirty.
    #[inline]
    pub(crate) fn mark_router_dirty(&mut self, id: RouterId) {
        self.cache_tracking
            .mark_router_dirty(self.router_arrays.len(), id);
    }

    /// Marks a storage dirty.
    #[inline]
    pub(crate) fn mark_storage_dirty(&mut self, id: StorageId) {
        self.cache_tracking
            .mark_storage_dirty(self.storages.len(), id);
        // depletion-horizon poke, colocated with the dirty mark:
        // the set of seams that mutate a storage is exactly the set that
        // dirty-marks it, so every depositor/withdrawer (the exempt queued
        // ops, in-place immediate methods, future depositors) refreshes the
        // horizon for free. Guarded so the interpreted hot path (belt-step
        // endpoint marks) pays only an `is_some` branch; only a compiled
        // segment recomputes. `run_compiled`'s own drains use the disjoint
        // dirty-mark form and refresh the horizon inline instead.
        if self.compiled_state.is_some() {
            self.recompute_compiled_depletion_horizon();
        }
    }

    /// Disjoint-borrow form of [`mark_storage_dirty`] for callers that hold
    /// an immutable borrow into another `Segment` field (e.g. compiled-mode
    /// execution holds `&compiled_state` across the loop body, blocking the
    /// `&mut self` reborrow the helper would need). Thin wrapper around
    /// [`CacheTracking::mark_storage_dirty`].
    #[inline]
    pub(super) fn mark_storage_dirty_disjoint(
        cache_tracking: &mut CacheTracking,
        storages_len: usize,
        id: StorageId,
    ) {
        cache_tracking.mark_storage_dirty(storages_len, id);
    }

    /// Marks a slot bank dirty.
    #[inline]
    pub(crate) fn mark_slot_bank_dirty(&mut self, id: SlotBankId) {
        self.cache_tracking
            .mark_slot_bank_dirty(self.port_state.slot_banks().len(), id);
    }

    /// Marks a batch of slot banks dirty for client-cache sync.
    ///
    /// **Permanent cross-cutting cache-update API** — the `pub`
    /// cross-crate counterpart of `pub(crate) mark_slot_bank_dirty`.
    /// Wraps it with batched per-id calls; one `arena_len` read
    /// amortizes the indirection.
    ///
    /// **Why `pub`**: `cache_tracking` is cross-cutting client-cache
    /// infrastructure, not part of the substrate↔consumer state cut.
    /// The bitmap data lives core-side (where the slot-bank entity
    /// identity lives); both core-internal mutations (slot ops, wakes
    /// via `pub(crate) mark_slot_bank_dirty`) and cross-crate spatial
    /// mutations need to mark dirty when state the cache reads
    /// changes. The spatial-side callers:
    /// `SpatialSim`'s agent-count-change applier (the spatial
    /// wire pipeline), and the per-flight cache-freshness pass —
    /// `SpatialSim::pre_core` collects the owner slot-bank IDs from
    /// drained Dispatch / Return scheduler events and calls this once
    /// per segment.
    pub fn mark_slot_banks_dirty_batch(&mut self, ids: &[SlotBankId]) {
        let arena_len = self.port_state.slot_banks().len();
        for &id in ids {
            self.cache_tracking.mark_slot_bank_dirty(arena_len, id);
        }
    }

    /// Marks a belt dirty for mutation-time cache sync. Disjoint from belt
    /// execution scheduling (which goes through `belt_sleep_arrays.wake`).
    /// Called from mutation paths that change a belt's structure or
    /// connectivity (add edge, extend / shrink, reconnect, non-cascade
    /// endpoint disconnect).
    #[inline]
    pub(crate) fn mark_belt_dirty(&mut self, id: BeltId) {
        self.cache_tracking
            .mark_belt_dirty(self.belt_sleep_arrays.len(), id);
    }

    /// Marks a factory's connection-buffer IDs as changed this tick.
    /// ONLY recipe resize (`apply_recipe_op`'s `Resize` / `ResizeFluid`)
    /// alters input/output buffer IDs — push/pull and recipe set/clear
    /// leave them intact. The client cache uses this dedicated signal to
    /// skip the buffer-ID slice-compare on the hot push/pull dirty path.
    #[inline]
    pub(crate) fn mark_factory_buffer_ids_changed(&mut self, id: FactoryId) {
        self.cache_tracking
            .mark_factory_buffer_ids_changed(self.factory_arrays.len(), id);
    }

    // === Internal Removed-Bitmap Mutators ===
    //
    // Mirrors the `mark_*_dirty` family but tracks tombstoning. Each helper
    // auto-resizes the bitmap to match the underlying SoA arena length so
    // mutations that tombstone freshly-added entities (added in the same
    // batch) are still recorded — matching `mark_*_dirty`'s defensive
    // resize. Callers should invoke these immediately after the arena's
    // tombstone (`segment.<arena>.remove(id)`) so the bit reflects the
    // post-removal state.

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
/// `InputItem` buffers get the `ItemBuffer` variant with a fresh
/// `&SlotLimitConfig` resolved from the supplied registry — never cached
/// on the buffer, so a registry-level config swap is observed instantly.
/// `InputStack` buffers get the simpler `StackBuffer` variant. Output
/// buffers are never sinks.
#[inline]
fn make_sink_endpoint<'a>(
    buf: &'a mut ConnectionBuffer,
    slot_limit_registry: &'a SlotLimitConfigRegistry,
) -> SinkEndpoint<'a> {
    match buf {
        ConnectionBuffer::InputStack(b) => SinkEndpoint::StackBuffer(b),
        ConnectionBuffer::InputItem(b) => {
            let config = slot_limit_registry.get(b.slot_limit_config_id());
            SinkEndpoint::ItemBuffer { buffer: b, config }
        }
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
                    Some(b) => make_sink_endpoint(b, slot_limit_registry),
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
                Some(b) => make_sink_endpoint(b, slot_limit_registry),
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
                Some(b) => make_sink_endpoint(b, slot_limit_registry),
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
    use factory_types::SlotLimitConfigId;

    #[test]
    fn test_buffer_to_buffer_endpoints() {
        // Test that two buffers can be resolved via endpoints_for_graph_edge
        let mut buffers = ConnectionBufferArrays::new();
        let from_id =
            buffers.allocate_output_item(SlotLimitConfigId(0), Some(1), BufferFilter::RejectAll);
        let to_id = buffers.allocate_input_item(SlotLimitConfigId(0), BufferFilter::RejectAll);

        let from_node = GraphNode::Factory(FactoryId::new(0));
        let to_node = GraphNode::Factory(FactoryId::new(1));
        let edge = GraphEdge::new(
            BeltId::new(0),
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
        let from_id =
            buffers.allocate_output_item(SlotLimitConfigId(0), Some(1), BufferFilter::RejectAll);

        let storage_id = StorageId::new(0);
        let from_node = GraphNode::Factory(FactoryId::new(0));
        let to_node = GraphNode::Storage(storage_id);
        let edge = GraphEdge::new(
            BeltId::new(0),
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
        let to_id = buffers.allocate_input_item(SlotLimitConfigId(0), BufferFilter::RejectAll);

        let storage_id = StorageId::new(0);
        let from_node = GraphNode::Storage(storage_id);
        let to_node = GraphNode::Factory(FactoryId::new(0));
        let edge = GraphEdge::new(
            BeltId::new(0),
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

        let from_storage_id = StorageId::new(0);
        let to_storage_id = StorageId::new(1);
        let from_node = GraphNode::Storage(from_storage_id);
        let to_node = GraphNode::Storage(to_storage_id);
        let edge = GraphEdge::new(
            BeltId::new(0),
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

        let from_node = GraphNode::Router(RouterId::new(0));
        let to_node = GraphNode::Router(RouterId::new(1));
        let edge = GraphEdge::new(
            BeltId::new(0),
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
        let invalid_id = ConnectionBufferId::new(999); // Non-existent

        let from_node = GraphNode::Factory(FactoryId::new(0));
        let to_node = GraphNode::Factory(FactoryId::new(1));
        let edge = GraphEdge::new(
            BeltId::new(0),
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
        let from_id =
            buffers.allocate_output_item(SlotLimitConfigId(0), Some(1), BufferFilter::RejectAll);

        let from_node = GraphNode::Factory(FactoryId::new(0));
        let edge = GraphEdge::dangling_from_source(
            BeltId::new(0),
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
        let to_id = buffers.allocate_input_item(SlotLimitConfigId(0), BufferFilter::RejectAll);

        let to_node = GraphNode::Factory(FactoryId::new(0));
        let edge = GraphEdge::dangling_to_sink(
            BeltId::new(0),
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
        let edge = GraphEdge::disconnected(BeltId::new(0));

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
        let storage_id = StorageId::new(0);

        let from_node = GraphNode::Storage(storage_id);
        let edge = GraphEdge::dangling_from_source(
            BeltId::new(0),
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
    use crate::logistics::config::SlotLimitConfig;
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
        let belt_id = BeltId::new(0);
        let factory_id = FactoryId::new(0);

        // Create a belt with an item
        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 4, 128); // length=512, speed=128
        belt.add_item(Stack::new(1, 1));

        // Create a factory with a buffer for the connected end
        let mut buffers = ConnectionBufferArrays::new();
        let factory_node = GraphNode::Factory(factory_id);

        let mut registry = SlotLimitConfigRegistry::new();
        let config_id = registry.add(SlotLimitConfig::new(10));

        let edge = match dangling_end {
            "sink" => {
                // Source connected to factory output, sink dangling
                let buf_id =
                    buffers.allocate_output_item(config_id, Some(1), BufferFilter::RejectAll);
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
                let buf_id = buffers.allocate_input_item(config_id, BufferFilter::RejectAll);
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
        let belt_id = factory_types::BeltId::new(0);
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

#[cfg(test)]
mod entity_cap_tests {
    use super::*;
    use crate::fluid::FluidNetAlloc;
    use crate::logistics::Storage;
    use factory_types::{FluidNodeId, SlotLimitConfigId};

    fn empty_segment() -> Segment {
        Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        )
    }

    /// `entity_counts` aggregates the per-container live counts, and
    /// `SegmentEntityCounts::{get, headroom}` mirror the fields against the
    /// shared `SEGMENT_LOCAL_ID_CAP`. Populates a diverse subset directly (a
    /// pure count read), asserting untouched families stay zero so a mis-wired
    /// field is caught, and covering the two non-`TombstonedArrays` sources
    /// (`fluid_node` via the graph, `fluid_network` via the `DenseMap`).
    #[test]
    fn entity_counts_report_live_families_and_headroom() {
        let cap = factory_types::SEGMENT_LOCAL_ID_CAP;
        let mut seg = empty_segment();
        let seg_id = seg.id();

        // Empty segment: every family zero, cap reported, full headroom.
        let counts = seg.entity_counts();
        assert_eq!(counts.cap, cap);
        for kind in EntityKind::ALL {
            assert_eq!(counts.get(kind), 0, "{kind:?} should start empty");
            assert_eq!(counts.headroom(kind), cap);
        }

        // Populate a diverse subset directly (crate-internal field access; a
        // pure count read involves no cross-container sim invariants).
        seg.fluid_sources.add(100);
        seg.fluid_sources.add(200);
        seg.fluid_tanks.add(1000, FluidNodeId::NONE);
        seg.storages.add(Storage::new(5, SlotLimitConfigId(0)));
        seg.power_buffer_arrays.add(1000, 10);
        seg.connection_buffers.allocate_input_stack();
        seg.port_state
            .slot_banks_mut()
            .add(seg_id, SlotBankConfig::default());

        // A fluid-node add also mints its singleton network (node⇒network
        // coupling) — this is the only path that populates both non-SoA counts.
        let mut alloc = FluidNetAlloc::new(
            &mut seg.fluid_networks,
            &mut seg.fluid_network_generations,
            seg_id,
        );
        seg.fluid_node_graph.add_node(&mut alloc);

        let counts = seg.entity_counts();
        assert_eq!(counts.fluid_source, 2);
        assert_eq!(counts.fluid_tank, 1);
        assert_eq!(counts.storage, 1);
        assert_eq!(counts.power_buffer, 1);
        assert_eq!(counts.connection_buffer, 1);
        assert_eq!(counts.slot_bank, 1);
        assert_eq!(counts.fluid_node, 1);
        assert_eq!(counts.fluid_network, 1);
        // Untouched families stay zero — a mis-wired field would trip here.
        assert_eq!(counts.factory, 0);
        assert_eq!(counts.belt, 0);
        assert_eq!(counts.router, 0);
        assert_eq!(counts.fluid_consumer_buffer, 0);
        assert_eq!(counts.fluid_producer_buffer, 0);

        // get() mirrors the fields; headroom() is cap - live.
        assert_eq!(counts.get(EntityKind::FluidSource), 2);
        assert_eq!(counts.headroom(EntityKind::FluidSource), cap - 2);
        assert_eq!(counts.headroom(EntityKind::SlotBank), cap - 1);
    }

    /// the detached-segment constructor rejects an
    /// over-cap caller-supplied collection with a loud release-mode `assert!`
    /// (not `debug_assert!`), firing at the corruption point before the append
    /// loop can wrap past the `NONE` sentinel.
    #[test]
    #[should_panic(expected = "exceeds SEGMENT_LOCAL_ID_CAP")]
    fn constructor_asserts_over_cap_storages() {
        let cfg = SlotLimitConfigId(0);
        let storages = vec![Storage::new(1, cfg); factory_types::SEGMENT_LOCAL_ID_CAP + 1];
        let _ = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            storages,
            ConnectionBufferArrays::new(),
            vec![],
        );
    }

    /// a within-cap segment reports no over-cap family,
    /// so the attach-time check (`insert_segment_internal`) passes it through.
    /// (The rejection path is a release-mode backstop — the append-branch
    /// `debug_assert!`s make an over-cap container unconstructable in a debug
    /// test — so only the pass-through is exercised here.)
    #[test]
    fn first_over_cap_container_is_none_for_within_cap_segment() {
        assert_eq!(empty_segment().first_over_cap_container(), None);
    }
}
