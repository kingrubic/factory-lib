//! Regression tests for the dirty-tracking refactor: power-topology ops
//! and fluid detach must mark `affected_factories` dirty so the client
//! cache observes the change even when the factory is sleeping
//! (network_id = None) or moves between two networks with identical
//! satisfaction.
//!
//! Pre-fix: `apply_power_topology_ops` returned `affected_factories`
//! without marking them dirty, relying on the next-tick power phase
//! (`Segment::wake_and_collect_power_changed`) to set
//! `sync_satisfaction_changed`. That power-phase walk SKIPS factories
//! whose `network_id` is `None` (`segment/power.rs`), so a sleeping
//! detached factory silently retained stale `power_satisfaction` in the
//! cache. Same shape pre-existing for fluid detach.

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::power_wire_ops::PowerTopologyOp;
use factory_core::world::{PowerNodeIdRef, Universe, apply_power_topology_ops};
use factory_types::PoweredEntityId;
use factory_types::{FactoryId, FactoryRef, FluidType, ItemType, PowerNodeRef};

const ITEM_A: ItemType = 1;
const WATER: FluidType = 1;

/// `DetachFromPower` on a consumer must mark it dirty so the cache
/// observes the loss of its network. Pre-fix, the next-tick power phase
/// would skip the factory because its `network_id` is now `None`.
#[test]
fn power_topology_detach_marks_factory_dirty() {
    let mut universe = Universe::new();
    let _cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let world_id = universe.sole_world().unwrap();

    // Power node + generator with plenty of capacity.
    let power_node = {
        let local = universe.world_mut(world_id).unwrap().add_power_node();
        PowerNodeRef::new(world_id, local)
    };
    let gen_id = universe
        .world_mut(world_id)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(world_id)
        .unwrap()
        .attach_passive_generator(gen_id, power_node)
        .unwrap();

    // Factory consumer attached to power.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node, 100))
        .build_for_world(&universe, world_id);
    let segment_id = universe.add_segment(world_id, segment).unwrap();
    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Run a tick so the factory is in steady state, then clear bitmaps.
    universe.run();
    {
        let seg_arc = universe.segment(segment_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.clear_dirty_bitmaps();
        assert!(
            !seg.dirty_factories_bitmap().get(factory_id.idx()),
            "dirty bit must be clear after clear_dirty_bitmaps"
        );
    }

    // Detach via the wire-protocol entry point that the bug lived on.
    let mut world = universe.world_mut(world_id).unwrap();
    let result = apply_power_topology_ops(
        &mut world,
        &[PowerTopologyOp::DetachFromPower {
            entity: PoweredEntityId::Factory(factory_ref),
        }],
    );
    assert!(
        result.op_failures.is_empty(),
        "detach must succeed: {:?}",
        result.op_failures
    );
    assert!(
        result.affected_factories.contains(&factory_ref),
        "factory must appear in affected_factories"
    );

    // The bug fix: dirty bit must be set so the client cache observes
    // the network membership change. Pre-fix, the bit was NOT set
    // because the factory's network_id is now None and the next-tick
    // power phase skips network_id=None factories.
    let seg_arc = universe.segment(segment_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    assert!(
        seg.dirty_factories_bitmap().get(factory_id.idx()),
        "detach_from_power must mark the factory dirty in its segment"
    );
}

/// Moving a factory between two networks with identical satisfaction
/// (e.g. both fully satisfied) must still mark it dirty so the cache
/// observes the new `network_id`. Pre-fix, neither network would report
/// `satisfaction_changed`, so the next-tick power phase would not
/// surface the move.
#[test]
fn power_topology_attach_to_equal_satisfaction_network_marks_dirty() {
    let mut universe = Universe::new();
    let _cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world_id = universe.sole_world().unwrap();

    // Two power networks, both with surplus capacity (= 100% sat).
    let node_a = {
        let local = universe.world_mut(world_id).unwrap().add_power_node();
        PowerNodeRef::new(world_id, local)
    };
    let node_b = {
        let local = universe.world_mut(world_id).unwrap().add_power_node();
        PowerNodeRef::new(world_id, local)
    };
    let gen_a = universe
        .world_mut(world_id)
        .unwrap()
        .add_passive_generator(1000);
    let gen_b = universe
        .world_mut(world_id)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(world_id)
        .unwrap()
        .attach_passive_generator(gen_a, node_a)
        .unwrap();
    universe
        .world_mut(world_id)
        .unwrap()
        .attach_passive_generator(gen_b, node_b)
        .unwrap();

    // Consumer attached to node_a.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(node_a, 100))
        .build_for_world(&universe, world_id);
    let segment_id = universe.add_segment(world_id, segment).unwrap();
    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    universe.run();
    {
        let seg_arc = universe.segment(segment_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.clear_dirty_bitmaps();
    }

    // Move from node_a → node_b (both networks at 100%).
    let mut world = universe.world_mut(world_id).unwrap();
    let result = apply_power_topology_ops(
        &mut world,
        &[
            PowerTopologyOp::DetachFromPower {
                entity: PoweredEntityId::Factory(factory_ref),
            },
            PowerTopologyOp::AttachToPowerNode {
                entity: PoweredEntityId::Factory(factory_ref),
                node: PowerNodeIdRef::Existing {
                    node: node_b,
                    generation: 0,
                },
            },
        ],
    );
    assert!(
        result.op_failures.is_empty(),
        "ops must succeed: {:?}",
        result.op_failures
    );

    // The bug fix: dirty bit must be set even though both networks have
    // identical satisfaction.
    let seg_arc = universe.segment(segment_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    assert!(
        seg.dirty_factories_bitmap().get(factory_id.idx()),
        "topology op must mark the factory dirty so the cache observes the network_id change"
    );
}

/// `detach_fluid_input` must mark the consumer factory dirty. Pre-fix:
/// a sleeping detached fluid consumer would retain stale fluid
/// satisfaction in the cache because the fluid sat-changed wake path
/// only iterates current network members.
#[test]
fn fluid_detach_input_marks_factory_dirty() {
    let mut universe = Universe::new();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world_id = universe.sole_world().unwrap();

    // Power so the factory can run at all.
    let power_node = {
        let local = universe.world_mut(world_id).unwrap().add_power_node();
        PowerNodeRef::new(world_id, local)
    };
    let gen_id = universe
        .world_mut(world_id)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(world_id)
        .unwrap()
        .attach_passive_generator(gen_id, power_node)
        .unwrap();

    // Factory with a fluid input port.
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world_id);
    let segment_id = universe.add_segment(world_id, segment).unwrap();
    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    let (fluid_node, _fluid_net) = universe.add_fluid_node(segment_id).unwrap();
    universe.add_tank(fluid_node, 100_000).unwrap();
    universe
        .connect_fluid_input(factory_ref, 0, fluid_node)
        .unwrap();

    // Run a tick so the factory has been observed once, then clear.
    universe.run();
    {
        let seg_arc = universe.segment(segment_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.clear_dirty_bitmaps();
        assert!(
            !seg.dirty_factories_bitmap().get(factory_id.idx()),
            "dirty bit must be clear after clear_dirty_bitmaps"
        );
    }

    // Detach the input.
    universe.detach_fluid_input(factory_ref, 0).unwrap();

    // The fix: factory dirty bit must be set so the client cache
    // observes the membership change. Pre-fix, the next-tick fluid
    // sat-changed path would only iterate current network members and
    // miss the just-detached factory.
    let seg_arc = universe.segment(segment_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    assert!(
        seg.dirty_factories_bitmap().get(factory_id.idx()),
        "detach_fluid_input must mark the factory dirty in its segment"
    );
}
