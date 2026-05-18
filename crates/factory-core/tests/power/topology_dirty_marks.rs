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
use factory_spatial::SpatialSim;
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
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let _cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let world_id = world;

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
    let segment_id = spatial
        .add_segment(&mut universe, world_id, segment)
        .unwrap();
    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Run a tick so the factory is in steady state, then clear bitmaps.
    spatial.tick(&mut universe);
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
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let _cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world_id = world;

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
    let segment_id = spatial
        .add_segment(&mut universe, world_id, segment)
        .unwrap();
    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    spatial.tick(&mut universe);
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
                node: PowerNodeIdRef::External {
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
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world_id = world;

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
    let segment_id = spatial
        .add_segment(&mut universe, world_id, segment)
        .unwrap();
    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    let (fluid_node, _fluid_net) = universe.add_fluid_node(segment_id).unwrap();
    universe.add_tank(fluid_node, 100_000).unwrap();
    universe
        .connect_fluid_input(factory_ref, 0, fluid_node)
        .unwrap();

    // Run a tick so the factory has been observed once, then clear.
    spatial.tick(&mut universe);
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

/// `RemovePowerNode` that causes a network split must mark factories on
/// both the heir and the split-off network dirty. Pre-fix, the wire-apply
/// arm called `world.remove_power_node(node_ref)` and discarded the
/// result, so `result.affected_factories` was never populated and the
/// post-loop dirty walk missed every rekeyed/reassigned factory. Sleeping
/// factories silently retained stale `network_id` / `power_satisfaction`
/// in the client cache — same shape as `power_topology_detach_marks_*`.
#[test]
fn power_topology_remove_node_split_marks_factories_dirty() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let _cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world_id = world;

    // Build a chain: gen ── node_a ── node_bridge ── node_b ── (sink) so
    // that removing `node_bridge` splits the network into two components.
    // `node_a` keeps the generator (heir), `node_b` becomes the split-off
    // half. We attach a consumer to each side.
    let node_a = {
        let local = universe.world_mut(world_id).unwrap().add_power_node();
        PowerNodeRef::new(world_id, local)
    };
    let node_bridge = {
        let local = universe.world_mut(world_id).unwrap().add_power_node();
        PowerNodeRef::new(world_id, local)
    };
    let node_b = {
        let local = universe.world_mut(world_id).unwrap().add_power_node();
        PowerNodeRef::new(world_id, local)
    };
    universe
        .world_mut(world_id)
        .unwrap()
        .connect_power_nodes(node_a, node_bridge)
        .unwrap();
    universe
        .world_mut(world_id)
        .unwrap()
        .connect_power_nodes(node_bridge, node_b)
        .unwrap();

    let gen_id = universe
        .world_mut(world_id)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(world_id)
        .unwrap()
        .attach_passive_generator(gen_id, node_a)
        .unwrap();

    // Two consumers, one on each side of the bridge. After bridge removal,
    // factory_a stays with the generator (heir) and factory_b loses its
    // generator (split-off, becomes its own network with no production).
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(node_b, 100))
        .build_for_world(&universe, world_id);
    let segment_id = spatial
        .add_segment(&mut universe, world_id, segment)
        .unwrap();
    let factory_a_id = FactoryId::new(0);
    let factory_b_id = FactoryId::new(1);

    spatial.tick(&mut universe);
    {
        let seg_arc = universe.segment(segment_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.clear_dirty_bitmaps();
        assert!(!seg.dirty_factories_bitmap().get(factory_a_id.idx()));
        assert!(!seg.dirty_factories_bitmap().get(factory_b_id.idx()));
    }

    // Remove the bridge. Triggers a split: heir keeps node_a + factory_a +
    // generator, split-off gets node_b + factory_b.
    let mut world = universe.world_mut(world_id).unwrap();
    let result = apply_power_topology_ops(
        &mut world,
        &[PowerTopologyOp::RemovePowerNode {
            node: PowerNodeIdRef::External {
                node: node_bridge,
                generation: 0,
            },
        }],
    );
    assert!(
        result.op_failures.is_empty(),
        "remove must succeed: {:?}",
        result.op_failures
    );

    // The bug fix: both factories must be in `affected_factories` and
    // both must have dirty bits set. Pre-fix, `affected_factories` was
    // empty for RemovePowerNode and the post-loop dirty walk no-op'd.
    let seg_arc = universe.segment(segment_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    assert!(
        seg.dirty_factories_bitmap().get(factory_a_id.idx()),
        "heir factory (rekeyed via remap_power_network) must be marked dirty"
    );
    assert!(
        seg.dirty_factories_bitmap().get(factory_b_id.idx()),
        "split-off factory (sync_factory_network'd to new network) must be marked dirty"
    );
}

/// `attach_fluid_input_to_network` on a factory with `network_id = None`
/// must mark it dirty. Pre-fix, the segment-local helper attached the
/// buffer and returned without setting the dirty bit; sleeping factories
/// transitioning `None → Some(_)` would silently retain stale fluid
/// satisfaction in the client cache because the next-tick fluid
/// sat-changed wake path only iterates current network members and only
/// fires when the network's satisfaction *changes* — a fresh attach into
/// an already-satisfied network never produces a satisfaction transition.
#[test]
fn fluid_attach_input_marks_factory_dirty() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world_id = world;

    // Power so the factory can run.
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

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world_id);
    let segment_id = spatial
        .add_segment(&mut universe, world_id, segment)
        .unwrap();
    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    let (_fluid_node, fluid_net_ref) = universe.add_fluid_node(segment_id).unwrap();

    spatial.tick(&mut universe);
    {
        let seg_arc = universe.segment(segment_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.clear_dirty_bitmaps();
        assert!(!seg.dirty_factories_bitmap().get(factory_id.idx()));
    }

    // Direct attach via the Universe-level entry point that bypasses the
    // implicit-node connect path's `affected_factories` collection.
    universe
        .attach_fluid_input_to_network(factory_ref, 0, fluid_net_ref)
        .unwrap();

    let seg_arc = universe.segment(segment_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    assert!(
        seg.dirty_factories_bitmap().get(factory_id.idx()),
        "attach_fluid_input_to_network must mark the factory dirty"
    );
}

/// Symmetric test for the output side of the fluid-attach gap.
#[test]
fn fluid_attach_output_marks_factory_dirty() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world_id = world;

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

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_output(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world_id);
    let segment_id = spatial
        .add_segment(&mut universe, world_id, segment)
        .unwrap();
    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    let (_fluid_node, fluid_net_ref) = universe.add_fluid_node(segment_id).unwrap();

    spatial.tick(&mut universe);
    {
        let seg_arc = universe.segment(segment_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.clear_dirty_bitmaps();
    }

    universe
        .attach_fluid_output_to_network(factory_ref, 0, fluid_net_ref)
        .unwrap();

    let seg_arc = universe.segment(segment_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    assert!(
        seg.dirty_factories_bitmap().get(factory_id.idx()),
        "attach_fluid_output_to_network must mark the factory dirty"
    );
}
