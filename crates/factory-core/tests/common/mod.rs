//! Shared test utilities for integration tests.
//!
//! This module provides common helpers used across integration test files.
//! Factory and belt helpers live in `factory_core::utils`.

#![allow(dead_code)]
#![allow(unused_imports)]

mod belt_checker;
mod segments;

pub use belt_checker::*;
pub use segments::*;

use factory_core::logistics::{SlotLimitConfig, SlotLimitConfigRegistry, Storage, StorageMode};
use factory_core::world::mutation::{OpResult, SegmentMutationBatch};
use factory_core::world::{CompileTrigger, DecompileReason, Segment, Universe};
use factory_types::{
    CompactPower, ItemType, Power, PowerNetworkId, PowerNetworkRef, PowerNodeId, PowerNodeRef,
    SegmentId, SlotBankRef, SlotId, SlotLimitConfigId, StorageRef, WorldId,
};

// =============================================================================
// Drone-free tick helper
// =============================================================================

/// Run a single tick of the closed deterministic core, for tests that
/// don't need the drone subsystem.
///
/// The production tick path is `factory_drone::SpatialSim::tick`,
/// which composes core's four `pub` closed-tick seams
/// (`prepare_sync_bitmaps_all`, `run_closed_tick_core_pre`,
/// `run_closed_tick_core_wave`, `advance_tick`) with the spatial
/// addon's per-tick work (drone scheduling, flight bookkeeping,
/// capacity broadcasts, station observable drains, etc.). For tests
/// that build no stations and no drone networks the spatial addon
/// would do no drone-side work, but one driver concern still needs
/// to fire so a `Universe` can be ticked without constructing a
/// `SpatialSim`:
///
/// **`wake_trace::set_current_tick(core.current_tick())`** stamps the
/// ambient tick that `wake_trace::record_immediate(...)` reads when
/// the `wake-trace` feature is on. The production orchestrator
/// (`CompositionDriver::run`) sets this once per tick, before any
/// addon hook; without the stamp, mid-tick wakes would be attributed
/// to whatever tick was set last. No-op when the feature is off.
///
/// **The per-tick drain-counter resets** (`reset_per_tick_drain_counters`
/// and `reset_per_tick_segment_drain_counters`) are likewise a driver
/// duty mirrored from `CompositionDriver::run`, and they are
/// load-bearing for ANY repeated-tick driver: core's wave-head apply
/// (`Segment::apply_due_port_effects`) drains `effect_apply_queue`
/// every tick, so the channel-ownership counter increments every
/// tick and must be reset at tick start (debug-only; no-op in release).
///
/// (No per-segment `set_research_blocked` mirror refresh is needed
/// here — `Universe::run_closed_tick_core_wave` handles it itself; the
/// closed core owns its own per-segment state synchronization, so the
/// helper does not walk segments.)
///
/// This is byte-equivalent to the `SpatialSim::tick` path for
/// drone-free / station-free worlds. Tests that add stations or
/// drone networks have additional spatial-side per-tick work
/// (`generate_demand_requests`, `maybe_broadcast_capacity_updates`,
/// `take_port_observables`, `sync_capacity_and_swap`, the per-flight
/// scheduler-event drain, etc.) that this helper does NOT perform —
/// those tests live in `crates/factory-drone/tests/` and drive
/// ticks through a real `SpatialSim`.
pub fn tick_core(universe: &mut Universe) {
    factory_core::utils::wake_trace::set_current_tick(universe.current_tick());
    universe.reset_per_tick_drain_counters();
    universe.reset_per_tick_segment_drain_counters();
    universe.prepare_sync_bitmaps_all();
    universe.run_closed_tick_core_pre();
    universe.run_closed_tick_core_wave();
    universe.advance_tick();
}

/// One embedder-shaped tick for sticky-recompile tests: the sticky attempt
/// gate (`attempt_sticky_recompiles`) **before** the wave, then [`tick_core`],
/// then the two transition-event drains (compile FIRST, then decompile — the
/// exact order the server / client / listen host use). Returns this tick's
/// drained `(compiles, decompiles)`.
///
/// Mirrors the pinned pipeline position: the gate runs post-all-drains (in a
/// test, mutations are committed synchronously before this call) and
/// immediately before `CompositionDriver::run` (here `tick_core`'s wave). The
/// cadence reads `current_tick` *before* the advance, so a segment compiles at
/// the tick whose cadence matched.
pub fn tick_core_sticky(universe: &mut Universe) -> DrainedTransitionEvents {
    universe.attempt_sticky_recompiles();
    tick_core(universe);
    let compiles = universe.drain_segment_compile_events();
    let decompiles = universe.drain_segment_decompile_events();
    (compiles, decompiles)
}

/// This tick's drained compile + decompile transition events (the pair
/// [`tick_core_sticky`] returns).
pub type DrainedTransitionEvents = (
    Vec<(SegmentId, CompileTrigger)>,
    Vec<(SegmentId, DecompileReason)>,
);

// =============================================================================
// Slot Limit Helpers
// =============================================================================

/// Registers a `SlotLimitConfig` with the given limit in the Universe's registry
/// and returns the ID.
pub fn slot_cfg(universe: &mut Universe, limit: u16) -> SlotLimitConfigId {
    universe.add_slot_limit_config(SlotLimitConfig::new(limit))
}

/// Config ID for the test registry's u16::MAX slot limit.
///
/// Matches the ID at index 0 created by [`test_registry`].
/// Also compatible with `SegmentBuilder::build()` and `SegmentMutation::commit()`,
/// which internally create a registry with unlimited at index 0.
pub const TEST_CFG: SlotLimitConfigId = SlotLimitConfigId(0);

/// Creates a registry with a single u16::MAX slot limit config at [`TEST_CFG`].
pub fn test_registry() -> SlotLimitConfigRegistry {
    let mut registry = SlotLimitConfigRegistry::new();
    registry.add(SlotLimitConfig::new(u16::MAX));
    registry
}

// =============================================================================
// Test Item Constants
// =============================================================================

/// Standard test item type A.
pub const ITEM_A: ItemType = 1;
/// Standard test item type B.
pub const ITEM_B: ItemType = 2;
/// Standard test item type C.
pub const ITEM_C: ItemType = 3;
/// Standard test item type D.
pub const ITEM_D: ItemType = 4;

/// Default production cycle duration in ticks.
pub const DEFAULT_CYCLE_TICKS: u64 = 60;
/// Default power generation rate (J/tick).
pub const DEFAULT_GENERATOR_WATTS: Power = 10_000;

// =============================================================================
// Power Network Setup Helpers
// =============================================================================

/// Creates a Universe with a single power node and passive generator.
///
/// Returns the universe, the allocated world id, the power node ref,
/// and the network ref for use in tests.
///
/// # Example
///
/// ```ignore
/// let (mut universe, world, power_node, network) = setup_powered_world(1000);
/// // Build segment using power_node...
/// let segment_id = universe.add_segment(world, segment).unwrap();
/// ```
pub fn setup_powered_world(power: Power) -> (Universe, WorldId, PowerNodeRef, PowerNetworkRef) {
    setup_powered_world_with(power, false)
}

/// Creates a Universe with a single power node and passive generator (sequential mode).
///
/// Same as [`setup_powered_world`] but uses `Universe::new_sequential()`.
pub fn setup_powered_world_sequential(
    power: Power,
) -> (Universe, WorldId, PowerNodeRef, PowerNetworkRef) {
    setup_powered_world_with(power, true)
}

fn setup_powered_world_with(
    power: Power,
    sequential: bool,
) -> (Universe, WorldId, PowerNodeRef, PowerNetworkRef) {
    let mut universe = if sequential {
        Universe::new_sequential()
    } else {
        Universe::new()
    };
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let (power_node, network) = add_power_network_in(&mut universe, world, power);
    (universe, world, power_node, network)
}

/// Adds a power node + passive generator to a specific world.
///
/// Returns universe-scoped `PowerNodeRef` and `PowerNetworkRef`.
pub fn add_power_network_in(
    universe: &mut Universe,
    world_id: WorldId,
    power: Power,
) -> (PowerNodeRef, PowerNetworkRef) {
    let node_ref = {
        let __w = world_id;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let net_ref = universe
        .network_for_node(node_ref)
        .expect("power node should have network");
    let mut world = universe.world_mut(world_id).expect("world should exist");
    let generator = world.add_passive_generator(power as CompactPower);
    world
        .attach_passive_generator(generator, node_ref)
        .expect("node should exist");
    (node_ref, net_ref)
}

// =============================================================================
// Segment Access Helpers
// =============================================================================

/// Executes a closure with read access to a segment.
///
/// Handles the `.segment().unwrap().lock().unwrap()` chain for you.
///
/// # Example
///
/// ```ignore
/// let count = with_segment(&universe, segment_id, |seg| {
///     seg.storages()[0].total_item_count()
/// });
/// ```
pub fn with_segment<R>(universe: &Universe, id: SegmentId, f: impl FnOnce(&Segment) -> R) -> R {
    let seg = universe.segment(id).expect("segment should exist");
    let guard = seg.lock().expect("segment should not be poisoned");
    f(&guard)
}

/// Executes a closure with mutable access to a segment.
///
/// Handles the `.segment().unwrap().lock().unwrap()` chain for you.
pub fn with_segment_mut<R>(
    universe: &Universe,
    id: SegmentId,
    f: impl FnOnce(&mut Segment) -> R,
) -> R {
    let seg = universe.segment(id).expect("segment should exist");
    let mut guard = seg.lock().expect("segment should not be poisoned");
    f(&mut guard)
}

// =============================================================================
// Segment Helpers
// =============================================================================

/// Creates an empty segment with no entities.
pub fn empty_segment() -> Segment {
    Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    )
}

// =============================================================================
// Item Counting Helpers
// =============================================================================

/// Counts items of a specific type in a storage.
pub fn count_items(storage: &Storage, item_type: ItemType) -> u32 {
    storage.item_count(item_type)
}

// =============================================================================
// Station Slot Item Helpers (queued migration of dropped immediates)
// =============================================================================

/// Test helper: queue + commit a single `slot_add_items`.
/// Returns `Some(new_count)` from `OpResult::SlotAddItems`, or
/// `None` if the op was silently skipped (invalid station / out-of-range
/// slot). Mirrors the dropped immediate
/// `Universe::slot_add_items`'s `Option<u16>` return.
pub fn slot_add_items_via_queue(
    universe: &mut Universe,
    bank: SlotBankRef,
    slot: SlotId,
    quantity: u16,
) -> Option<u16> {
    let mut batch = SegmentMutationBatch::new();
    batch.slot_add_items(bank.local, slot, quantity);
    let commit = universe
        .commit_segment_batch(bank.segment, batch)
        .expect("segment exists")
        .expect("slot_add_items should not fail at commit level");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::SlotAddItems(new_count)) => Some(new_count),
        None => None,
        other => panic!("expected OpResult::SlotAddItems, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `slot_remove_items`.
/// Returns `Some(removed)` from `OpResult::SlotRemoveItems`, or
/// `None` if the op was silently skipped. Mirrors the dropped immediate
/// `Universe::slot_remove_items`'s `Option<u16>` return.
pub fn slot_remove_items_via_queue(
    universe: &mut Universe,
    bank: SlotBankRef,
    slot: SlotId,
    quantity: u16,
) -> Option<u16> {
    let mut batch = SegmentMutationBatch::new();
    batch.slot_remove_items(bank.local, slot, quantity);
    let commit = universe
        .commit_segment_batch(bank.segment, batch)
        .expect("segment exists")
        .expect("slot_remove_items should not fail at commit level");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::SlotRemoveItems(removed)) => Some(removed),
        None => None,
        other => panic!("expected OpResult::SlotRemoveItems, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `set_storage_mode`. Mirrors the
/// dropped immediate path's behavior — silent skip on missing or
/// tombstoned storage. Returns `Ok(())` on a successful commit (any
/// silent skip still yields `Ok(())` since the op produces no
/// `OpResult`).
pub fn set_storage_mode_via_queue(universe: &mut Universe, storage: StorageRef, mode: StorageMode) {
    let mut batch = SegmentMutationBatch::new();
    batch.set_storage_mode(storage.local, mode);
    universe
        .commit_segment_batch(storage.segment, batch)
        .expect("segment exists")
        .expect("set_storage_mode should not fail at commit level");
}
