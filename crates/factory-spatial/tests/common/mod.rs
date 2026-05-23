//! Drone-builder subset COPIED VERBATIM from
//! `factory-core/tests/common/{mod.rs,segments.rs}` for the relocated
//! parity oracle (factory-spatial Step 5c-ii §4.5 / Pass-2 test ripple).
//!
//! Only the builders the parity `drone_seam.rs` scenarios consume are
//! copied (`TEST_CFG`, `add_power_network_in`,
//! `build_test_slot_limit_registry`, `DRONE_HELPER_*`, the four
//! `build_drone_*` segment builders). The factory-core originals STAY
//! (shared by non-parity factory-core tests; relocated in 5e). Bodies
//! are byte-verbatim; only the test-crate-internal `use` paths are
//! rewritten to the cross-crate `factory_core::` form (these builders
//! construct only core `Segment`/`Universe` state — none touch the
//! moved `SpatialSim` API, so no `SpatialSim` parameter is threaded).

#![allow(dead_code)]
#![allow(unused_imports)]

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::{
    Belt, BufferRef, ConnectionBufferArrays, RouterArrays, SlotLimitConfig,
    SlotLimitConfigRegistry, Storage,
};
use factory_core::production::FactoryArrays;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
};
use factory_core::world::mutation::{OpResult, SegmentMutationBatch};
use factory_core::world::segment::Segment;
use factory_core::world::{StationSpec, Universe};
use factory_spatial::SpatialSim;
use factory_spatial_types::{DroneModeConfig, GlobalPosition};
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, CompactPower, DroneNetworkId, FactoryId, ITEM_SIZE, ItemType,
    Power, PowerNetworkRef, PowerNodeRef, SegmentId, SlotLimitConfigId, StationRef, StationSlotId,
    StorageId, WorldId,
};

/// Config ID for the test registry's u16::MAX slot limit (copy of
/// `factory-core/tests/common/mod.rs::TEST_CFG`).
pub const TEST_CFG: SlotLimitConfigId = SlotLimitConfigId(0);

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

/// Test-local registry helper that populates entries up to `max_id`.
pub fn build_test_slot_limit_registry(max_id: SlotLimitConfigId) -> SlotLimitConfigRegistry {
    let mut registry = SlotLimitConfigRegistry::new();
    for _ in 0..=max_id.0 {
        registry.add(SlotLimitConfig::unlimited());
    }
    registry
}

/// Cycle ticks used by the drone-station helpers below.
pub const DRONE_HELPER_CYCLE_TICKS: u16 = 5;
/// Per-tick energy consumption used by the drone-station helpers below.
pub const DRONE_HELPER_ENERGY_PER_TICK: u64 = 100;

/// Builds a segment that owns a single factory producing `item_type` + one
/// supplier drone station (at `coords`) seeded with `initial_items` items.
///
/// The factory writes its output into a storage (via a belt) and the supplier
/// station's slot is pre-filled so drone flights can begin as soon as the
/// demander exists. Intended for save/load round-trip tests that need
/// in-flight drone state to survive snapshotting.
///
/// Phase 7a-i (closed-core boundary): the segment is attached through
/// [`SpatialSim::add_segment`] and the station is added via
/// [`SpatialSim::commit_segment_batch_paired`] — the helper returns the
/// assigned [`SegmentId`].
#[allow(clippy::too_many_arguments)]
pub fn build_drone_supplier_segment(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    segment_id: SegmentId,
    power_node: PowerNodeRef,
    power_net: PowerNetworkRef,
    drone_network: DroneNetworkId,
    item_type: ItemType,
    coords: GlobalPosition,
    initial_items: u16,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    let mut factory_arrays = FactoryArrays::new();
    let factory_0 = {
        let config = FactoryBuilder::source(item_type, 1, DRONE_HELPER_CYCLE_TICKS)
            .with_power_consumer(power_node, DRONE_HELPER_ENERGY_PER_TICK)
            .to_config();
        factory_arrays.add_from_config(config, DRONE_HELPER_CYCLE_TICKS, SlotLimitConfigId(0))
    };

    let belts = vec![Belt::new(
        ITEM_SIZE as BeltDistance * 4,
        ITEM_SIZE as BeltSpeed,
    )];
    let storage = Storage::new(1000, cfg);

    let mut pool = ConnectionBufferArrays::new();
    let src_out = pool.allocate_output_item(
        SlotLimitConfigId(0),
        Some(1),
        factory_core::logistics::buffer::BufferFilter::Typed(item_type),
    );
    factory_arrays.set_output_buffer_ids(factory_0, &[src_out]);

    let edges = vec![GraphEdge::new(
        BeltId::new(0),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0)),
                GraphConnectionKind::Output,
                0,
            ),
            BufferRef::Buffer(src_out),
        ),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Storage(StorageId::new(0)),
        ),
    )];

    let segment = Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        pool,
        edges,
    );

    let seg_id = spatial
        .add_segment(core, world, segment)
        .expect("supplier segment add should succeed");

    let supplier_config = StationConfig::new(
        vec![StationSlotConfig::supply(item_type, 100, false)],
        SlotLimitConfigId(0),
    )
    .with_energy_buffer_capacity(1000);
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_station(StationSpec {
        config: supplier_config,
        coordinates: coords,
        network_id: drone_network,
        power_network_id: Some(power_net.local),
        local_drones: DroneModeConfig::new(2),
        global_drones: DroneModeConfig::default(),
    });
    if initial_items > 0 {
        batch.station_slot_add_items(pending, StationSlotId(0), initial_items);
    }
    spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("supplier segment present")
        .expect("supplier station add should commit");

    seg_id
}

/// Builds a segment containing a demander drone station (at `coords`) for
/// `item_type`, with a backing storage to absorb deliveries. Pairs with
/// [`build_drone_supplier_segment`].
///
/// Phase 7a-i: attaches via [`SpatialSim::add_segment`] + adds the station
/// through [`SpatialSim::commit_segment_batch_paired`]; returns the
/// assigned [`SegmentId`].
#[allow(clippy::too_many_arguments)]
pub fn build_drone_demander_segment(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    segment_id: SegmentId,
    power_net: PowerNetworkRef,
    drone_network: DroneNetworkId,
    item_type: ItemType,
    coords: GlobalPosition,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    let segment = Segment::with_id(
        segment_id,
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(1000, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );

    let seg_id = spatial
        .add_segment(core, world, segment)
        .expect("demander segment add should succeed");

    let demander_config = StationConfig::new(
        vec![StationSlotConfig::demand(item_type, 100)],
        SlotLimitConfigId(0),
    )
    .with_energy_buffer_capacity(1000);
    let mut batch = SegmentMutationBatch::new();
    batch.add_station(StationSpec {
        config: demander_config,
        coordinates: coords,
        network_id: drone_network,
        power_network_id: Some(power_net.local),
        local_drones: DroneModeConfig::new(2),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("demander segment present")
        .expect("demander station add should commit");

    seg_id
}

/// PUSH-enabled supplier segment (`push_enabled=true`, `local_drones: DroneModeConfig::new(2)`):
/// the supplier station is the flight owner (`src`) and dispatches on its
/// own drones. Mirror of the proven construction in
/// `tests/drone/world_removal_cascade.rs` — used by the cross-world
/// `Converted`-disposition parity scenario so a removed-demander-world
/// cascade converts an in-flight PUSH trip rather than killing it.
///
/// Pairs with [`build_drone_zero_drone_demander_segment`].
///
/// Phase 7a-i: attaches via [`SpatialSim::add_segment`] + adds the station
/// through [`SpatialSim::commit_segment_batch_paired`]; returns the
/// assigned [`SegmentId`].
#[allow(clippy::too_many_arguments)]
pub fn build_drone_push_supplier_segment(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    segment_id: SegmentId,
    power_node: PowerNodeRef,
    power_net: PowerNetworkRef,
    drone_network: DroneNetworkId,
    item_type: ItemType,
    coords: GlobalPosition,
    initial_items: u16,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    let mut factory_arrays = FactoryArrays::new();
    let factory_0 = {
        let config = FactoryBuilder::source(item_type, 1, DRONE_HELPER_CYCLE_TICKS)
            .with_power_consumer(power_node, DRONE_HELPER_ENERGY_PER_TICK)
            .to_config();
        factory_arrays.add_from_config(config, DRONE_HELPER_CYCLE_TICKS, SlotLimitConfigId(0))
    };

    let belts = vec![Belt::new(
        ITEM_SIZE as BeltDistance * 4,
        ITEM_SIZE as BeltSpeed,
    )];
    let storage = Storage::new(1000, cfg);

    let mut pool = ConnectionBufferArrays::new();
    let src_out = pool.allocate_output_item(
        SlotLimitConfigId(0),
        Some(1),
        factory_core::logistics::buffer::BufferFilter::Typed(item_type),
    );
    factory_arrays.set_output_buffer_ids(factory_0, &[src_out]);

    let edges = vec![GraphEdge::new(
        BeltId::new(0),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0)),
                GraphConnectionKind::Output,
                0,
            ),
            BufferRef::Buffer(src_out),
        ),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Storage(StorageId::new(0)),
        ),
    )];

    let segment = Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        pool,
        edges,
    );

    let seg_id = spatial
        .add_segment(core, world, segment)
        .expect("push supplier segment add should succeed");

    // PUSH-enabled supplier: push_enabled=true so the supplier (= owner =
    // `src`) initiates the flight on its own drones.
    let supplier_config = StationConfig::new(
        vec![StationSlotConfig::supply(item_type, 100, true)],
        SlotLimitConfigId(0),
    )
    .with_energy_buffer_capacity(10_000);
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_station(StationSpec {
        config: supplier_config,
        coordinates: coords,
        network_id: drone_network,
        power_network_id: Some(power_net.local),
        local_drones: DroneModeConfig::new(2),
        global_drones: DroneModeConfig::default(),
    });
    if initial_items > 0 {
        batch.station_slot_add_items(pending, StationSlotId(0), initial_items);
    }
    spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("push supplier segment present")
        .expect("push supplier station add should commit");

    seg_id
}

/// Demander segment with **zero drones** so it cannot PULL — forces the
/// paired [`build_drone_push_supplier_segment`] to be the dispatching
/// owner (deterministic PUSH direction). Mirror of the demander in
/// `tests/drone/world_removal_cascade.rs`.
///
/// Phase 7a-i: attaches via [`SpatialSim::add_segment`] + adds the station
/// through [`SpatialSim::commit_segment_batch_paired`]; returns the
/// assigned [`SegmentId`].
#[allow(clippy::too_many_arguments)]
pub fn build_drone_zero_drone_demander_segment(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    segment_id: SegmentId,
    power_net: PowerNetworkRef,
    drone_network: DroneNetworkId,
    item_type: ItemType,
    coords: GlobalPosition,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    let segment = Segment::with_id(
        segment_id,
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(1000, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );

    let seg_id = spatial
        .add_segment(core, world, segment)
        .expect("zero-drone demander segment add should succeed");

    let demander_config = StationConfig::new(
        vec![StationSlotConfig::demand(item_type, 100)],
        SlotLimitConfigId(0),
    )
    .with_energy_buffer_capacity(10_000);
    let mut batch = SegmentMutationBatch::new();
    batch.add_station(StationSpec {
        config: demander_config,
        coordinates: coords,
        network_id: drone_network,
        power_network_id: Some(power_net.local),
        local_drones: DroneModeConfig::default(),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("zero-drone demander segment present")
        .expect("zero-drone demander station add should commit");

    seg_id
}

// =============================================================================
// Station Slot Item Helpers (queued migration of dropped immediates)
// =============================================================================
//
// factory-spatial Step 5e (P-TESTMOVE): DUPLICATED VERBATIM from
// `factory-core/tests/common/mod.rs` for the relocated drone integration
// tests (`tests/drone/**`). These two helpers are SHARED — they are also
// used by surviving factory-core tests (`tests/world/orchestrator.rs`,
// `tests/world/complex_integration.rs`), so the factory-core originals
// STAY; per the 5c-ii test-helper-duplication precedent the helper is
// copied (not moved) into this second test crate. Bodies are byte-verbatim
// `027845b`; only the crate-internal `use` paths route through the
// cross-crate `factory_core::` form already established above.

/// Test helper: queue + commit a single `station_slot_add_items`.
/// Returns `Some(new_count)` from `OpResult::StationSlotAddItems`, or
/// `None` if the op was silently skipped (invalid station / out-of-range
/// slot). Mirrors the dropped immediate
/// `Universe::station_slot_add_items`'s `Option<u16>` return.
pub fn station_slot_add_items_via_queue(
    universe: &mut Universe,
    station: StationRef,
    slot: StationSlotId,
    quantity: u16,
) -> Option<u16> {
    let mut batch = SegmentMutationBatch::new();
    batch.station_slot_add_items(station.local, slot, quantity);
    let commit = universe
        .commit_segment_batch(station.segment, batch)
        .expect("segment exists")
        .expect("station_slot_add_items should not fail at commit level");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::StationSlotAddItems(new_count)) => Some(new_count),
        None => None,
        other => panic!("expected OpResult::StationSlotAddItems, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `station_slot_remove_items`.
/// Returns `Some(removed)` from `OpResult::StationSlotRemoveItems`, or
/// `None` if the op was silently skipped. Mirrors the dropped immediate
/// `Universe::station_slot_remove_items`'s `Option<u16>` return.
pub fn station_slot_remove_items_via_queue(
    universe: &mut Universe,
    station: StationRef,
    slot: StationSlotId,
    quantity: u16,
) -> Option<u16> {
    let mut batch = SegmentMutationBatch::new();
    batch.station_slot_remove_items(station.local, slot, quantity);
    let commit = universe
        .commit_segment_batch(station.segment, batch)
        .expect("segment exists")
        .expect("station_slot_remove_items should not fail at commit level");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::StationSlotRemoveItems(removed)) => Some(removed),
        None => None,
        other => panic!("expected OpResult::StationSlotRemoveItems, got {other:?}"),
    }
}
