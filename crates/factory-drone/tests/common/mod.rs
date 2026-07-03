//! Shared test fixtures for `factory-drone` integration tests.
//!
//! Several helpers here (`TEST_CFG`, `add_power_network_in`,
//! `build_test_slot_limit_registry`, `count_items`, `with_segment`,
//! `setup_powered_world*`, `slot_cfg`, `ITEM_A`/`ITEM_B`,
//! `slot_*_via_queue`) are body-equivalent siblings of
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

use factory_core::logistics::{
    Belt, BufferRef, ConnectionBufferArrays, RouterArrays, SlotLimitConfig,
    SlotLimitConfigRegistry, Storage, StorageMode,
};
use factory_core::port::{SlotBankConfig, SlotConfig};
use factory_core::production::FactoryArrays;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
};
use factory_core::world::mutation::{OpResult, SegmentMutationBatch};
use factory_core::world::segment::Segment;
use factory_core::world::{SlotBankSpec, Universe};
use factory_drone::SpatialSim;
use factory_drone::{FlightDirection, FlightInfo};
use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, CompactPower, DroneNetworkId, FactoryId, FlightId, ITEM_SIZE,
    ItemType, Power, PowerBufferGeneration, PowerBufferId, PowerNetworkRef, PowerNodeRef,
    RequestId, SegmentId, SlotBankId, SlotBankRef, SlotId, SlotLimitConfigId, StorageId,
    TransportMode, WorldId,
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
/// Backs a just-committed station with the pre-#191 default charging
/// behavior: a linked segment power buffer (given capacity, the old
/// `StationConfig::new` default 100 J/tick charge rate) **attached to
/// the scenario's power node** — it charges from the network exactly as
/// the deleted station energy buffer did (same fractional-accumulator
/// formula, same wave-head fill position, same online-demand
/// transitions), so scenario dispatch timing carries across the #191
/// cutover. Starts at charge 0, like the old buffer.
pub fn back_station_with_charging_buffer(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    seg_id: SegmentId,
    station: SlotBankId,
    power_node: PowerNodeRef,
    capacity: u32,
) -> (factory_types::PowerBufferId, PowerBufferGeneration) {
    let mut batch = SegmentMutationBatch::new();
    batch.add_power_buffer(capacity, 100);
    let cr = spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("segment present for charging-buffer add")
        .expect("charging-buffer add should commit");
    let (buffer, generation) = cr.added_power_buffers[0].expect("power-buffer adds are infallible");
    core.world_mut(world)
        .expect("world present")
        .attach_power_buffer(
            factory_types::PowerBufferRef::new(seg_id, buffer),
            generation.raw(),
            power_node,
        )
        .expect("attach charging buffer to the scenario power node");
    spatial
        .apply_station_power_source_change(core, seg_id, station, Some((buffer, generation)))
        .expect("station live for power-source link");
    (buffer, generation)
}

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

    let supplier_config = SlotBankConfig::new(
        vec![SlotConfig::supply(item_type, 100, false)],
        SlotLimitConfigId(0),
    );
    let _ = power_net; // stations no longer name power networks (#191)
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_slot_bank(SlotBankSpec {
        config: supplier_config,
        seed: factory_spatial::TransportSeed {
            coordinates: coords,
            network_id: drone_network,
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        },
    });
    if initial_items > 0 {
        batch.slot_add_items(pending, SlotId(0), initial_items);
    }
    let cr = spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("supplier segment present")
        .expect("supplier station add should commit");
    let (station, _) = cr.added_slot_banks[0].expect("station add is infallible");
    // #191: the old 1000-capacity station energy buffer becomes a
    // linked charging segment buffer on the scenario's power node.
    back_station_with_charging_buffer(spatial, core, world, seg_id, station, power_node, 1000);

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
/// saturated `skip_for_pull_recovery` regime — since with one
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

    let demander_config = SlotBankConfig::new(
        vec![SlotConfig::demand(item_type, 100)],
        SlotLimitConfigId(0),
    );
    let mut batch = SegmentMutationBatch::new();
    batch.add_slot_bank(SlotBankSpec {
        config: demander_config,
        seed: factory_spatial::TransportSeed {
            coordinates: coords,
            network_id: drone_network,
            local_drones: DroneModeConfig::new(drones),
            global_drones: DroneModeConfig::default(),
        },
    });
    let cr = spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("demander segment present")
        .expect("demander station add should commit");
    let (station, _) = cr.added_slot_banks[0].expect("station add is infallible");
    // #191: the demander pays PULL trip energy — back it with a
    // charging buffer on the scenario network, resolved to that
    // network's (deterministically lowest) node since the builder
    // signature carries only the network ref.
    let power_node = core
        .world(world)
        .expect("world present")
        .nodes_in_network(power_net)
        .into_iter()
        .min_by_key(|n| n.local)
        .expect("scenario power network has at least one node");
    back_station_with_charging_buffer(spatial, core, world, seg_id, station, power_node, 1000);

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
    let supplier_config = SlotBankConfig::new(
        vec![SlotConfig::supply(item_type, 100, true)],
        SlotLimitConfigId(0),
    );
    let _ = power_net; // stations no longer name power networks (#191)
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_slot_bank(SlotBankSpec {
        config: supplier_config,
        seed: factory_spatial::TransportSeed {
            coordinates: coords,
            network_id: drone_network,
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        },
    });
    if initial_items > 0 {
        batch.slot_add_items(pending, SlotId(0), initial_items);
    }
    let cr = spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("push supplier segment present")
        .expect("push supplier station add should commit");
    let (station, _) = cr.added_slot_banks[0].expect("station add is infallible");
    // #191: the PUSH owner pays trip energy — the old 10_000-capacity
    // station buffer becomes a linked charging segment buffer.
    back_station_with_charging_buffer(spatial, core, world, seg_id, station, power_node, 10_000);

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

    let demander_config = SlotBankConfig::new(
        vec![SlotConfig::demand(item_type, 100)],
        SlotLimitConfigId(0),
    );
    let _ = power_net; // the station itself no longer names a power network (#191)
    let mut batch = SegmentMutationBatch::new();
    batch.add_slot_bank(SlotBankSpec {
        config: demander_config,
        seed: factory_spatial::TransportSeed {
            coordinates: coords,
            network_id: drone_network,
            local_drones: DroneModeConfig::default(),
            global_drones: DroneModeConfig::default(),
        },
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
/// the same drone network. `supplier_energy` sizes a linked segment power
/// buffer (GH #191) whose charge is seeded directly (bypassing network
/// charging); `supplier_drones` seeds the supplier's local drone reservoir.
/// Returns the universe + spatial sim, the supplier/demander segment ids,
/// and the supplier's linked `(PowerBufferId, PowerBufferGeneration)` claim
/// (so tests can read the buffer's charge / stamp powered flights).
pub fn setup_two_segment_pair(
    supplier_energy: u32,
    supplier_drones: u16,
) -> (
    Universe,
    SpatialSim,
    SegmentId,
    SegmentId,
    (PowerBufferId, PowerBufferGeneration),
) {
    setup_two_segment_pair_impl(supplier_energy, supplier_drones, true)
}

/// Like [`setup_two_segment_pair`] but creates the drone network AFTER
/// both stations are committed (the deferred-`network_id` ordering): the
/// stations name `DroneNetworkId(0)` before it exists, and the
/// network-create backfill is what seeds their coord-registry entries.
pub fn setup_two_segment_pair_network_last(
    supplier_energy: u32,
    supplier_drones: u16,
) -> (
    Universe,
    SpatialSim,
    SegmentId,
    SegmentId,
    (PowerBufferId, PowerBufferGeneration),
) {
    setup_two_segment_pair_impl(supplier_energy, supplier_drones, false)
}

fn setup_two_segment_pair_impl(
    supplier_energy: u32,
    supplier_drones: u16,
    network_first: bool,
) -> (
    Universe,
    SpatialSim,
    SegmentId,
    SegmentId,
    (PowerBufferId, PowerBufferGeneration),
) {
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
    supply_batch.add_slot_bank(SlotBankSpec {
        config: SlotBankConfig::new(vec![SlotConfig::supply(ITEM_A, 100, false)], cfg),
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: drone_net,
            local_drones: DroneModeConfig::new(supplier_drones),
            global_drones: DroneModeConfig::default(),
        },
    });
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg_id, supply_batch)
        .unwrap()
        .unwrap();

    let mut demand_batch = SegmentMutationBatch::new();
    demand_batch.add_slot_bank(SlotBankSpec {
        config: SlotBankConfig::new(vec![SlotConfig::demand(ITEM_A, 100)], cfg),
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(100, 0),
            network_id: drone_net,
            local_drones: DroneModeConfig::new(0),
            global_drones: DroneModeConfig::default(),
        },
    });
    spatial
        .commit_segment_batch_paired(&mut universe, demander_seg_id, demand_batch)
        .unwrap()
        .unwrap();

    // Network-last ordering: create the network now that both stations are
    // committed. The backfill seeds the coord registry from them.
    if !network_first {
        let created = spatial.add_drone_network();
        debug_assert_eq!(created, drone_net, "deterministic first-network id");
    }

    // #191: back the supplier with a linked segment power buffer,
    // charge seeded directly (bypassing network charging).
    let power_source = add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        supplier_seg_id,
        SlotBankId::new(0),
        supplier_energy,
        supplier_energy,
    );

    (
        universe,
        spatial,
        supplier_seg_id,
        demander_seg_id,
        power_source,
    )
}

/// Composes the #191 trip-energy backing for a station: commits an
/// `AddPowerBuffer` (`capacity`, charge_rate 0 — tests seed charge
/// directly instead of wiring a power network), seeds `charge` via
/// `PowerBufferArrays::add_charge`, and links it as `station`'s
/// `power_source` through the pub `SpatialSim` seam (the same write the
/// `SetStationPowerSource` wire op performs). Returns the buffer's
/// `(id, generation)` claim for powered-flight stamps / charge reads.
pub fn add_linked_power_buffer(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    seg_id: SegmentId,
    station: SlotBankId,
    capacity: u32,
    charge: u32,
) -> (PowerBufferId, PowerBufferGeneration) {
    let mut batch = SegmentMutationBatch::new();
    batch.add_power_buffer(capacity, 0);
    let cr = spatial
        .commit_segment_batch_paired(universe, seg_id, batch)
        .expect("segment present for power-buffer add")
        .expect("power-buffer add should commit");
    let (buffer, generation) = cr.added_power_buffers[0].expect("power-buffer adds are infallible");
    {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.power_buffer_arrays_mut().add_charge(buffer, charge);
    }
    spatial
        .apply_station_power_source_change(universe, seg_id, station, Some((buffer, generation)))
        .expect("station live for power-source link");
    (buffer, generation)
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
        src: SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        dst: SlotBankRef::new(demander_seg, SlotBankId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost,
        dispatch_tick,
        dst_arrival_tick: dispatch_tick + delivery_offset,
        return_tick: dispatch_tick + delivery_offset + 2,
        // Unstamped (#191): no drain is enqueued for this flight. Tests
        // exercising the trip-energy drain use `synthetic_powered_flight`.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    }
}

/// [`synthetic_flight`] with a committed drain stamp (#191): the
/// per-flight ingress enqueues a `PowerBufferDrain` of `energy_cost`
/// against `power_source` at `dispatch_tick`, exactly as a
/// server-committed powered flight would carry.
#[allow(clippy::too_many_arguments)]
pub fn synthetic_powered_flight(
    supplier_seg: SegmentId,
    demander_seg: SegmentId,
    dispatch_tick: u32,
    delivery_offset: u32,
    energy_cost: u32,
    quantity: u16,
    request_idx: u16,
    power_source: (PowerBufferId, PowerBufferGeneration),
) -> FlightInfo {
    FlightInfo {
        power_source: power_source.0,
        power_source_generation: power_source.1,
        ..synthetic_flight(
            supplier_seg,
            demander_seg,
            dispatch_tick,
            delivery_offset,
            energy_cost,
            quantity,
            request_idx,
        )
    }
}

/// Reads a segment power buffer's physical charge (#191: there is no
/// core reservation column — committed-but-undrained trip energy is
/// server-private ledger state, observable only through commit
/// accept/reject; charge moves at drain-apply).
pub fn buffer_charge(universe: &Universe, seg_id: SegmentId, buffer: PowerBufferId) -> u32 {
    let seg_arc = universe.segment(seg_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.power_buffer_arrays().charge(buffer).unwrap_or(0)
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

/// Test helper: queue + commit a single `slot_add_items`.
/// Returns `Some(new_count)` from `OpResult::SlotAddItems`, or
/// `None` if the op was silently skipped (invalid station / out-of-range
/// slot).
pub fn slot_add_items_via_queue(
    universe: &mut Universe,
    station: SlotBankRef,
    slot: SlotId,
    quantity: u16,
) -> Option<u16> {
    let mut batch = SegmentMutationBatch::new();
    batch.slot_add_items(station.local, slot, quantity);
    let commit = universe
        .commit_segment_batch(station.segment, batch)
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
/// `None` if the op was silently skipped.
pub fn slot_remove_items_via_queue(
    universe: &mut Universe,
    station: SlotBankRef,
    slot: SlotId,
    quantity: u16,
) -> Option<u16> {
    let mut batch = SegmentMutationBatch::new();
    batch.slot_remove_items(station.local, slot, quantity);
    let commit = universe
        .commit_segment_batch(station.segment, batch)
        .expect("segment exists")
        .expect("slot_remove_items should not fail at commit level");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::SlotRemoveItems(removed)) => Some(removed),
        None => None,
        other => panic!("expected OpResult::SlotRemoveItems, got {other:?}"),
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
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let (power_node, network) = add_power_network_in(&mut universe, world, power);
    (universe, world, power_node, network)
}
