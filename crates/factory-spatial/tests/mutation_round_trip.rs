//! Item-flow round-trip after a dangling-belt reconnection.
//!
//! Ticks the world via `SpatialSim::tick(&mut universe)` — one
//! persistent `SpatialSim::new()` paired with the `Universe`; for a
//! NON-drone test like this one the empty server `SpatialSim` ticked
//! alongside adds no observable behavior over the bare core tick. It
//! lives here (not a factory-core in-`src` test) because
//! `factory-core` carries no `factory-spatial` edge and its tests
//! cannot name `SpatialSim`.

use factory_core::world::Universe;
use factory_core::world::mutation::{
    BeltEnd, BuilderBeltEndpointRef, BuilderConnectionTarget, BuilderPendingEdgeSpec, FactorySpec,
    SegmentMutationBatch, StorageSpec,
};
use factory_core::world::segment::Segment;
use factory_spatial::SpatialSim;
use factory_types::{ItemBatch, PowerRole, SlotLimitConfigId, StorageId, StorageRef};

const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

fn empty_segment() -> Segment {
    Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    )
}

#[test]
fn round_trip_item_flow_after_reconnection() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());

    // Power setup
    let power_node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let _network = universe.network_for_node(power_node).unwrap();
    let pg = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(pg, power_node)
        .unwrap();

    // Create a source factory, storage, and a dangling belt
    let mut segment = empty_segment();
    let (_source_id, belt_id, storage_id) = {
        let mut mutation = segment.begin_mutation();

        // Source factory: produces item type 1 every 10 ticks
        let source = mutation.add_factory(FactorySpec {
            input_requirements: Some(vec![]),
            output_products: Some(vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }]),
            ticks_per_cycle: 10,
            num_inputs: 0,
            num_outputs: 1,
            slot_limit_config_id: TEST_CONFIG_ID,
            power_role: PowerRole::consumer(100),
            power_node_id: Some(power_node.local),
            output_stack_size: None,
            input_filters: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contributions: Vec::new(),
        });

        // Belt from source, dangling at front
        let belt = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_factory(
                source, 0,
            )),
            to: BuilderBeltEndpointRef::Dangling,
            belt_length: 512,
            belt_speed: 128,
        });

        let storage = mutation.add_storage(StorageSpec::new(100, TEST_CONFIG_ID));

        let result = mutation.commit_default().unwrap();
        (
            result.factory(source).unwrap(),
            result.belt(belt).unwrap(),
            result.storage(storage).unwrap(),
        )
    };

    // Use the paired `spatial.add_segment` (which delegates to
    // `Universe::add_segment` then seeds the segment's
    // `SegmentSpatialState`). The seed is mandatory before any
    // `spatial.tick(&mut universe)` — `tick` iterates
    // `core.all_segments_with_ids()` and `expect`s a
    // `segment_spatial` entry per segment. This NON-drone segment
    // never touches the seeded counter.
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run for a bit - items should be produced but not flow to storage (dangling)
    for _ in 0..100 {
        spatial.tick(&mut universe);
    }
    let count_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert_eq!(
        count_before, 0,
        "storage should be empty while belt is dangling"
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.connect_dangling_end(
            belt_id,
            BeltEnd::Front,
            BuilderConnectionTarget::storage(storage_id, 0),
        );
        // Now connect the belt to storage
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run for longer - items should now flow through
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }
    let count_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(
        count_after > 0,
        "storage should have items after belt is connected, got {count_after}"
    );
}
