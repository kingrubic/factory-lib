//! Shared segment builders for integration tests.
//!
//! Common segment configurations used across test files.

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
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::segment::Segment;
use factory_core::world::{StationSpec, Universe};
use factory_spatial::SpatialSim;
use factory_spatial_types::{DroneModeConfig, GlobalPosition};
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, DroneNetworkId, FactoryId, ITEM_SIZE, ItemType, Power,
    PowerNetworkId, PowerNetworkRef, PowerNodeId, PowerNodeRef, SegmentId, SlotLimitConfigId,
    StationSlotId, StorageId, WorldId,
};

/// Builds a production chain segment with two sources feeding two processors.
///
/// Layout:
/// - Factory 0 (Source A): 2 outputs -> C1 input 0, C2 input 0
/// - Factory 1 (Source B): 2 outputs -> C1 input 1, C2 input 1
/// - Factory 2 (Processor C1): 2 inputs -> 1 output -> Storage
/// - Factory 3 (Processor C2): 2 inputs -> 1 output -> Storage
/// - Storage 0: Collects output from both processors
#[allow(clippy::too_many_arguments)]
pub fn build_dual_source_dual_processor_segment(
    item_a: ItemType,
    item_b: ItemType,
    item_c: ItemType,
    cycle_ticks: u16,
    power: Power,
    power_node_id: PowerNodeRef,
    cfg: SlotLimitConfigId,
    universe: &Universe,
    world: WorldId,
) -> Segment {
    SegmentBuilder::new()
        // Factory 0: Source A (outputs to C1 and C2)
        .factory(
            FactoryBuilder::source(item_a, 2, cycle_ticks)
                .with_output_connections(2)
                .with_power_consumer(power_node_id, power),
        )
        // Factory 1: Source B (outputs to C1 and C2)
        .factory(
            FactoryBuilder::source(item_b, 2, cycle_ticks)
                .with_output_connections(2)
                .with_power_consumer(power_node_id, power),
        )
        // Factory 2: Processor C1 (A + B -> C)
        .factory(
            FactoryBuilder::processor(
                vec![(item_a, 1), (item_b, 1)],
                vec![(item_c, 1)],
                cycle_ticks,
            )
            .with_power_consumer(power_node_id, power),
        )
        // Factory 3: Processor C2 (A + B -> C)
        .factory(
            FactoryBuilder::processor(
                vec![(item_a, 1), (item_b, 1)],
                vec![(item_c, 1)],
                cycle_ticks,
            )
            .with_power_consumer(power_node_id, power),
        )
        // Storage for output
        .storage(1000, cfg)
        // Connections: Source A -> C1, C2
        .connect_factories(0, 0, 2, 0) // A out 0 -> C1 in 0
        .connect_factories(0, 1, 3, 0) // A out 1 -> C2 in 0
        // Connections: Source B -> C1, C2
        .connect_factories(1, 0, 2, 1) // B out 0 -> C1 in 1
        .connect_factories(1, 1, 3, 1) // B out 1 -> C2 in 1
        // Connections: Processors -> Storage
        .connect_factory_to_storage(2, 0)
        .connect_factory_to_storage(3, 0)
        .build_for_world(universe, world)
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
/// supplier drone station (at `coords`) seeded with `initial_items` items,
/// attaching it to `world` via `spatial.add_segment`.
///
/// The factory writes its output into a storage (via a belt) and the supplier
/// station's slot is pre-filled so drone flights can begin as soon as the
/// demander exists. Intended for save/load round-trip tests that need
/// in-flight drone state to survive snapshotting.
///
/// Phase 7a-i (closed-core boundary): the station add (and the
/// `initial_items` slot seed) go through `SpatialSim::commit_segment_batch_paired`
/// so the spatial-owned `SegmentStationSpatialIndex` mirrors coordinates /
/// network_id. Returns the attached [`SegmentId`].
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
        .expect("supplier segment attaches");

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
        .expect("supplier station + slot seed commit");

    seg_id
}

/// Builds a segment containing a demander drone station (at `coords`) for
/// `item_type`, with a backing storage to absorb deliveries, attaching it to
/// `world` via `spatial.add_segment`. Pairs with
/// [`build_drone_supplier_segment`]. Returns the attached [`SegmentId`].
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
        .expect("demander segment attaches");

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
        .expect("demander station commit");

    seg_id
}

/// PUSH-enabled supplier segment (`push_enabled=true`, `local_drones: DroneModeConfig::new(2)`):
/// the supplier station is the flight owner (`src`) and dispatches on its
/// own drones. Mirror of the proven construction in
/// `tests/drone/world_removal_cascade.rs` — used by the cross-world
/// `Converted`-disposition parity scenario so a removed-demander-world
/// cascade converts an in-flight PUSH trip rather than killing it.
///
/// Attaches the segment to `world` via `spatial.add_segment`; the station
/// add (+ `initial_items` slot seed) go through
/// `SpatialSim::commit_segment_batch_paired` (Phase 7a-i). Pairs with
/// [`build_drone_zero_drone_demander_segment`]. Returns the [`SegmentId`].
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
        .expect("push supplier segment attaches");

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
        .expect("push supplier station + slot seed commit");

    seg_id
}

/// Demander segment with **zero drones** so it cannot PULL — forces the
/// paired [`build_drone_push_supplier_segment`] to be the dispatching
/// owner (deterministic PUSH direction). Mirror of the demander in
/// `tests/drone/world_removal_cascade.rs`. Attaches the segment to `world`
/// via `spatial.add_segment` and returns the [`SegmentId`].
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
        .expect("zero-drone demander segment attaches");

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
        .expect("zero-drone demander station commit");

    seg_id
}
