//! Shared test fixtures for `factory-spatial` integration tests.
//!
//! Several helpers here (`TEST_CFG`, `add_power_network_in`,
//! `build_test_slot_limit_registry`, `count_items`, `with_segment`,
//! `setup_powered_world*`, `slot_cfg`, `ITEM_A`/`ITEM_B`,
//! `station_slot_*_via_queue`) are body-equivalent siblings of
//! helpers in `factory-core/tests/common/mod.rs`. Sibling copies are
//! by design — Rust does not let one test crate import another test
//! crate's `tests/common/`, so the cross-crate split forces two
//! sources. The drone-specific builders (`DRONE_HELPER_*`, the
//! `build_drone_*` segment builders) live here only, since they take
//! `&mut SpatialSim` to drive the paired
//! `commit_segment_batch_paired`.

#![allow(dead_code)]
#![allow(unused_imports)]

#[path = "belt_checker.rs"]
mod belt_checker;
pub use belt_checker::*;

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::{
    Belt, BufferRef, ConnectionBufferArrays, RouterArrays, SlotLimitConfig,
    SlotLimitConfigRegistry, Storage, StorageMode,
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
use factory_spatial::{FlightDirection, FlightInfo};
use factory_spatial_types::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, CompactPower, DroneNetworkId, FactoryId, FlightId, ITEM_SIZE,
    ItemType, Power, PowerConsumerId, PowerNetworkRef, PowerNodeRef, RequestId, SegmentId,
    SlotLimitConfigId, StationId, StationRef, StationSlotId, StorageId, TransportMode, WorldId,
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
/// The segment is attached through [`SpatialSim::add_segment`] and the
/// station is added via [`SpatialSim::commit_segment_batch_paired`] —
/// the helper returns the assigned [`SegmentId`].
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
/// Attaches via [`SpatialSim::add_segment`] + adds the station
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
    build_drone_demander_segment_with_drones(
        spatial,
        core,
        world,
        segment_id,
        power_net,
        drone_network,
        item_type,
        coords,
        2,
        cfg,
    )
}

/// Like [`build_drone_demander_segment`] but with a configurable local
/// drone count (the base helper hardcodes 2). A single-drone demander
/// reaches 0 free drones the moment its one drone dispatches — the
/// saturated `skip_for_pull_recovery` regime (GH #169) — since with one
/// demand slot and no batch cap a demander emits at most one PULL request
/// per demand-gen pass.
#[allow(clippy::too_many_arguments)]
pub fn build_drone_demander_segment_with_drones(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    segment_id: SegmentId,
    power_net: PowerNetworkRef,
    drone_network: DroneNetworkId,
    item_type: ItemType,
    coords: GlobalPosition,
    drones: u16,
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
        local_drones: DroneModeConfig::new(drones),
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
/// Attaches via [`SpatialSim::add_segment`] + adds the station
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
/// Attaches via [`SpatialSim::add_segment`] + adds the station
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
// Two-segment supplier/demander pair + synthetic flight.
//
// Canonical home for the drone ABA / energy-reservation fixtures shared by
// `tests/drone/station_slot_aba.rs` (which calls these directly) and
// `tests/power/energy_reservation.rs` (which wraps `setup_two_segment_pair(e,
// 8)` and `synthetic_flight(.., 2, .., 1, ..)`). The lookalike
// `tests/world/orchestrator.rs::setup_supplier_demander` is a structurally
// different no-arg passive-generator variant returning `StationRef`s — NOT a
// duplicate, intentionally left separate.
// =============================================================================

/// Builds a minimal two-segment topology: a supplier station (slot 0) on
/// segment 0 and a demander station (slot 0) on segment 1, both attached to
/// the same drone network. `supplier_energy` sets the supplier's energy
/// buffer capacity and is then bumped directly into the buffer (bypassing
/// charging); `supplier_drones` seeds the supplier's local drone reservoir.
/// Returns the universe + spatial sim, the supplier/demander segment ids,
/// and the supplier station's `PowerConsumerId` (so tests can read raw
/// buffer state).
pub fn setup_two_segment_pair(
    supplier_energy: u32,
    supplier_drones: u16,
) -> (Universe, SpatialSim, SegmentId, SegmentId, PowerConsumerId) {
    setup_two_segment_pair_impl(supplier_energy, supplier_drones, true)
}

/// Like [`setup_two_segment_pair`] but creates the drone network AFTER
/// both stations are committed (the deferred-`network_id` ordering, GH
/// #166): the stations name `DroneNetworkId(0)` before it exists, and the
/// network-create backfill is what seeds their coord-registry entries.
pub fn setup_two_segment_pair_network_last(
    supplier_energy: u32,
    supplier_drones: u16,
) -> (Universe, SpatialSim, SegmentId, SegmentId, PowerConsumerId) {
    setup_two_segment_pair_impl(supplier_energy, supplier_drones, false)
}

fn setup_two_segment_pair_impl(
    supplier_energy: u32,
    supplier_drones: u16,
    network_first: bool,
) -> (Universe, SpatialSim, SegmentId, SegmentId, PowerConsumerId) {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // `DroneNetworkId(0)` is the deterministic first-network id; in the
    // network-last ordering the stations name it before it exists, and
    // `add_drone_network()` (called after the commits) backfills.
    let drone_net = if network_first {
        spatial.add_drone_network()
    } else {
        DroneNetworkId(0)
    };

    let supplier_seg_id = SegmentId::new(0, 0);
    let supplier_seg = Segment::with_id(
        supplier_seg_id,
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(100, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );
    spatial
        .add_segment(&mut universe, world, supplier_seg)
        .unwrap();

    let demander_seg_id = SegmentId::new(1, 0);
    let demander_seg = Segment::with_id(
        demander_seg_id,
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(100, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );
    spatial
        .add_segment(&mut universe, world, demander_seg)
        .unwrap();

    let mut supply_batch = SegmentMutationBatch::new();
    supply_batch.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::supply(ITEM_A, 100, false)], cfg)
            .with_energy_buffer_capacity(supplier_energy),
        coordinates: GlobalPosition::at_origin(0, 0),
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(supplier_drones),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg_id, supply_batch)
        .unwrap()
        .unwrap();

    let mut demand_batch = SegmentMutationBatch::new();
    demand_batch.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::demand(ITEM_A, 100)], cfg),
        coordinates: GlobalPosition::at_origin(100, 0),
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(0),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(&mut universe, demander_seg_id, demand_batch)
        .unwrap()
        .unwrap();

    // Network-last ordering: create the network now that both stations are
    // committed. The GH #166 backfill seeds the coord registry from them.
    if !network_first {
        let created = spatial.add_drone_network();
        debug_assert_eq!(created, drone_net, "deterministic first-network id");
    }

    // Bump the supplier's energy directly to bypass charging.
    let consumer_id = {
        let seg_arc = universe.segment(supplier_seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let supplier_station = StationId::new(0);
        let cid = seg
            .port_state()
            .station_arrays()
            .power_consumer_id(supplier_station);
        seg.power_buffers_mut().add_energy(cid, supplier_energy);
        cid
    };

    (
        universe,
        spatial,
        supplier_seg_id,
        demander_seg_id,
        consumer_id,
    )
}

/// Builds a synthetic `FlightInfo` for a PUSH `Local` flight from the
/// supplier (slot 0) to the demander (slot 0). `delivery_offset` sets
/// `dst_arrival_tick = dispatch_tick + delivery_offset` and
/// `return_tick = dispatch_tick + delivery_offset + 2`; `quantity` and
/// `energy_cost` are carried verbatim; `request_idx` keys `flight_id` /
/// `request_id`.
pub fn synthetic_flight(
    supplier_seg: SegmentId,
    demander_seg: SegmentId,
    dispatch_tick: u32,
    delivery_offset: u32,
    energy_cost: u32,
    quantity: u16,
    request_idx: u16,
) -> FlightInfo {
    FlightInfo {
        flight_id: FlightId(request_idx as u32),
        request_id: RequestId::from_segment(supplier_seg, request_idx as u32),
        network_id: DroneNetworkId(0),
        src: StationRef::new(supplier_seg, StationId::new(0)),
        dst: StationRef::new(demander_seg, StationId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost,
        dispatch_tick,
        dst_arrival_tick: dispatch_tick + delivery_offset,
        return_tick: dispatch_tick + delivery_offset + 2,
    }
}

/// Reads the supplier station's `(buffer_level, available_energy)` pair.
/// `available_energy` is `buffer_level` minus any outstanding reservation.
pub fn supplier_buffer_pair(
    universe: &Universe,
    supplier_seg: SegmentId,
    cid: PowerConsumerId,
) -> (u32, u32) {
    let seg_arc = universe.segment(supplier_seg).unwrap();
    let seg = seg_arc.lock().unwrap();
    let buffers = seg.power_buffers();
    (buffers.buffer_level(cid), buffers.available_energy(cid))
}

// =============================================================================
// Station Slot Item Helpers
// =============================================================================
//
// Duplicates of the same-named helpers in
// `factory-core/tests/common/mod.rs`: those are still used by
// factory-core's own tests (`tests/world/orchestrator.rs`,
// `tests/world/complex_integration.rs`), and test crates can't share
// helper modules across crates, so this crate keeps its own copy for
// the drone integration tests (`tests/drone/**`).

/// Test helper: queue + commit a single `station_slot_add_items`.
/// Returns `Some(new_count)` from `OpResult::StationSlotAddItems`, or
/// `None` if the op was silently skipped (invalid station / out-of-range
/// slot).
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
/// `None` if the op was silently skipped.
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

// =============================================================================
// Pure-core helpers (body-equivalent siblings of
// `factory-core/tests/common/mod.rs` symbols — see the module-level doc).
// =============================================================================

/// Standard test item type A (copy of `factory-core/tests/common/mod.rs::ITEM_A`).
pub const ITEM_A: ItemType = 1;
/// Standard test item type B (copy of `factory-core/tests/common/mod.rs::ITEM_B`).
pub const ITEM_B: ItemType = 2;

/// Counts items of a specific type in a storage.
pub fn count_items(storage: &Storage, item_type: ItemType) -> u32 {
    storage.item_count(item_type)
}

/// Executes a closure with read access to a segment.
pub fn with_segment<R>(universe: &Universe, id: SegmentId, f: impl FnOnce(&Segment) -> R) -> R {
    let seg = universe.segment(id).expect("segment should exist");
    let guard = seg.lock().expect("segment should not be poisoned");
    f(&guard)
}

/// Registers a `SlotLimitConfig` with the given limit in the Universe's registry
/// and returns the ID.
pub fn slot_cfg(universe: &mut Universe, limit: u16) -> SlotLimitConfigId {
    universe.add_slot_limit_config(SlotLimitConfig::new(limit))
}

/// Creates a Universe with a single power node and passive generator.
pub fn setup_powered_world(power: Power) -> (Universe, WorldId, PowerNodeRef, PowerNetworkRef) {
    setup_powered_world_with(power, false)
}

/// Creates a Universe with a single power node and passive generator
/// (sequential mode).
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let (power_node, network) = add_power_network_in(&mut universe, world, power);
    (universe, world, power_node, network)
}
