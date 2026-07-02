//! Tests for the segment-resident consumer-agnostic power buffers (GH #191):
//! lifecycle through the mutation API, the world-tier attach/detach, the
//! generation-gated drain, and the #209 regression pair (network merge/split
//! membership — the node-derived model stations lack).

use super::super::common::tick_core;
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::wire_ops::apply_ops_to_batch;
use factory_core::world::{
    OpResult, PowerBufferIdRef, SegmentMutationBatch, SegmentOp, Universe, WireRefKind,
    WireValidationError,
};
use factory_types::{
    PowerBufferGeneration, PowerBufferId, PowerBufferRef, PowerNodeRef, SegmentId, WorldId,
};

/// Universe + world + a powered node (generator attached) + an empty-ish
/// segment to host buffers.
fn setup() -> (Universe, WorldId, PowerNodeRef, SegmentId) {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let generator = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(generator, node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(1_000, cfg)
        .build_for_world(&universe, world);
    let segment_id = universe.add_segment(world, segment).unwrap();
    (universe, world, node, segment_id)
}

/// Adds a buffer through the queued mutation API and returns `(id, gen)`
/// from the position-indexed commit mapping.
fn add_buffer(
    universe: &mut Universe,
    segment: SegmentId,
    capacity: u32,
    charge_rate: u32,
) -> (PowerBufferId, PowerBufferGeneration) {
    let mut batch = SegmentMutationBatch::new();
    batch.add_power_buffer(capacity, charge_rate);
    let result = universe
        .commit_segment_batch(segment, batch)
        .unwrap()
        .unwrap();
    result.added_power_buffers[0].expect("power-buffer adds are infallible")
}

fn buffer_charge(universe: &Universe, segment: SegmentId, id: PowerBufferId) -> Option<u32> {
    universe
        .segment(segment)
        .unwrap()
        .lock()
        .unwrap()
        .power_buffer_arrays()
        .charge(id)
}

fn buffer_network_is_none(universe: &Universe, segment: SegmentId, id: PowerBufferId) -> bool {
    universe
        .segment(segment)
        .unwrap()
        .lock()
        .unwrap()
        .power_buffer_arrays()
        .network(id)
        .expect("buffer alive")
        .is_none()
}

// =========================================================================
// Lifecycle: add → attach → charge → detach → remove
// =========================================================================

#[test]
fn lifecycle_add_attach_charge_detach_remove() {
    let (mut universe, world, node, segment) = setup();
    let (id, generation) = add_buffer(&mut universe, segment, 10_000, 200);

    // Unattached: never charges.
    tick_core(&mut universe);
    assert_eq!(buffer_charge(&universe, segment, id), Some(0));
    assert!(buffer_network_is_none(&universe, segment, id));

    // Attach (world tier), then it charges ∝ satisfaction at the wave head.
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id), generation.raw(), node)
        .unwrap();
    tick_core(&mut universe);
    assert_eq!(
        buffer_charge(&universe, segment, id),
        Some(200),
        "charges charge_rate per tick at full satisfaction"
    );
    assert!(!buffer_network_is_none(&universe, segment, id));

    // Detach: charge is retained and frozen; membership clears.
    universe
        .world_mut(world)
        .unwrap()
        .detach_power_buffer(PowerBufferRef::new(segment, id), generation.raw())
        .unwrap();
    tick_core(&mut universe);
    assert_eq!(buffer_charge(&universe, segment, id), Some(200));
    assert!(buffer_network_is_none(&universe, segment, id));

    // Remove through the queued mutation API: the slot dies.
    let mut batch = SegmentMutationBatch::new();
    batch.remove_power_buffer(id);
    universe
        .commit_segment_batch(segment, batch)
        .unwrap()
        .unwrap();
    assert_eq!(buffer_charge(&universe, segment, id), None);
    tick_core(&mut universe);
}

// =========================================================================
// The drain op — result carriage, clamping, Immediate lane
// =========================================================================

#[test]
fn drain_op_reports_amount_and_clamps() {
    let (mut universe, world, node, segment) = setup();
    let (id, generation) = add_buffer(&mut universe, segment, 10_000, 200);
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id), generation.raw(), node)
        .unwrap();
    for _ in 0..5 {
        tick_core(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, segment, id), Some(1_000));

    // Partial drain returns the requested amount.
    let mut batch = SegmentMutationBatch::new();
    batch.drain_power_buffer(id, 300);
    let result = universe
        .commit_segment_batch(segment, batch)
        .unwrap()
        .unwrap();
    match result.op_results[0] {
        Some(OpResult::PowerBufferDrain(drained)) => assert_eq!(drained, 300),
        ref other => panic!("expected PowerBufferDrain result, got {other:?}"),
    }
    assert_eq!(buffer_charge(&universe, segment, id), Some(700));

    // Over-drain clamps to the available charge.
    let mut batch = SegmentMutationBatch::new();
    batch.drain_power_buffer(id, 5_000);
    let result = universe
        .commit_segment_batch(segment, batch)
        .unwrap()
        .unwrap();
    match result.op_results[0] {
        Some(OpResult::PowerBufferDrain(drained)) => assert_eq!(drained, 700),
        ref other => panic!("expected PowerBufferDrain result, got {other:?}"),
    }
    assert_eq!(buffer_charge(&universe, segment, id), Some(0));
}

#[test]
fn drain_rides_the_immediate_lane() {
    let op = SegmentOp::DrainPowerBuffer {
        buffer: PowerBufferIdRef::existing(PowerBufferId::new(0), PowerBufferGeneration::ZERO),
        amount: 1,
    };
    assert_eq!(
        op.latency_class(),
        factory_core::world::wire_ops::LatencyClass::Immediate
    );
    let add = SegmentOp::AddPowerBuffer {
        capacity: 1,
        charge_rate: 1,
    };
    assert_eq!(
        add.latency_class(),
        factory_core::world::wire_ops::LatencyClass::Scheduled
    );
}

// =========================================================================
// The #119-class apply-time gate: a removed-and-reused slot must not fund
// a stale consumer's drain. Two commits force the slot reuse.
// =========================================================================

#[test]
fn stale_generation_drain_skips_reused_slot() {
    let (mut universe, world, node, segment) = setup();
    let (id_a, gen_a) = add_buffer(&mut universe, segment, 10_000, 200);

    // Commit 1: remove A. Commit 2: add B — reuses A's slot, bumped gen.
    let mut batch = SegmentMutationBatch::new();
    batch.remove_power_buffer(id_a);
    universe
        .commit_segment_batch(segment, batch)
        .unwrap()
        .unwrap();
    let (id_b, gen_b) = add_buffer(&mut universe, segment, 10_000, 200);
    assert_eq!(id_a, id_b, "slot must be reused for the ABA scenario");
    assert_ne!(gen_a, gen_b, "reuse must bump the generation");

    // Charge B up.
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id_b), gen_b.raw(), node)
        .unwrap();
    for _ in 0..5 {
        tick_core(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, segment, id_b), Some(1_000));

    // A wire drain carrying A's STALE claim applies (bypassing ingress
    // validation, as a queued-then-applied op would after a same-window
    // remove+add) — the apply-time gate skips it: 0 drained, B untouched.
    let ops = vec![SegmentOp::DrainPowerBuffer {
        buffer: PowerBufferIdRef::existing(id_a, gen_a),
        amount: 500,
    }];
    let mut batch = SegmentMutationBatch::new();
    apply_ops_to_batch(&mut batch, &ops);
    let result = universe
        .commit_segment_batch(segment, batch)
        .unwrap()
        .unwrap();
    match result.op_results[0] {
        Some(OpResult::PowerBufferDrain(drained)) => assert_eq!(drained, 0),
        ref other => panic!("expected PowerBufferDrain result, got {other:?}"),
    }
    assert_eq!(buffer_charge(&universe, segment, id_b), Some(1_000));

    // The fresh claim drains normally.
    let ops = vec![SegmentOp::DrainPowerBuffer {
        buffer: PowerBufferIdRef::existing(id_b, gen_b),
        amount: 500,
    }];
    let mut batch = SegmentMutationBatch::new();
    apply_ops_to_batch(&mut batch, &ops);
    let result = universe
        .commit_segment_batch(segment, batch)
        .unwrap()
        .unwrap();
    match result.op_results[0] {
        Some(OpResult::PowerBufferDrain(drained)) => assert_eq!(drained, 500),
        ref other => panic!("expected PowerBufferDrain result, got {other:?}"),
    }
}

/// A world-tier attach/detach whose generation claim matches a
/// **removed-but-not-yet-reused** slot must return `EntityNotFound`, not
/// panic. `AttachPowerBuffer`/`DetachPowerBuffer` are `Scheduled` world ops
/// that apply ticks after acceptance, while `RemovePowerBuffer` rides the
/// segment tier — so a remove can land between accept and apply, leaving the
/// slot dead with its generation un-bumped (`remove` does not bump; only
/// reuse does). The generation gate alone is liveness-blind, so the apply
/// re-gates on liveness. Regression for the #191 review.
#[test]
fn attach_detach_on_removed_slot_errs_not_panics() {
    use factory_core::power::PowerNodeError;

    let (mut universe, world, node, segment) = setup();
    let (id, generation) = add_buffer(&mut universe, segment, 10_000, 200);

    // Remove the buffer WITHOUT reusing the slot: the generation is
    // preserved (only reuse bumps it), so a claim carrying `generation`
    // still matches the live slot generation at apply.
    let mut batch = SegmentMutationBatch::new();
    batch.remove_power_buffer(id);
    universe
        .commit_segment_batch(segment, batch)
        .unwrap()
        .unwrap();
    assert_eq!(
        buffer_charge(&universe, segment, id),
        None,
        "slot is dead (not reused)"
    );

    // Attach with the matching (stale) generation: must error, not panic.
    let attach = universe.world_mut(world).unwrap().attach_power_buffer(
        PowerBufferRef::new(segment, id),
        generation.raw(),
        node,
    );
    assert_eq!(attach, Err(PowerNodeError::EntityNotFound));

    // Detach with the matching (stale) generation: must error, not panic.
    let detach = universe
        .world_mut(world)
        .unwrap()
        .detach_power_buffer(PowerBufferRef::new(segment, id), generation.raw());
    assert_eq!(detach, Err(PowerNodeError::EntityNotFound));
}

#[test]
fn wire_validation_rejects_stale_ref_at_ingress() {
    let (mut universe, _world, _node, segment) = setup();
    let (id, generation) = add_buffer(&mut universe, segment, 10_000, 200);

    let stale = PowerBufferGeneration::from_raw(generation.raw().wrapping_add(1));
    let ops = vec![SegmentOp::RemovePowerBuffer {
        buffer: PowerBufferIdRef::existing(id, stale),
    }];
    match universe.validate_wire_ops(segment, &ops) {
        Err(WireValidationError::StaleRef { kind, .. }) => {
            assert_eq!(kind, WireRefKind::PowerBuffer);
        }
        other => panic!("expected a PowerBuffer stale-ref rejection, got {other:?}"),
    }
}

// =========================================================================
// The #209 regression pair: membership follows power-topology rewrites.
// (Station buffers hold a raw add-time network id and starve after a
// merge; the node-derived model must keep charging.)
// =========================================================================

#[test]
fn merge_keeps_buffer_charging_on_the_surviving_network() {
    let (mut universe, world, node_a, segment) = setup();
    // A second, independent powered node (its own singleton network).
    let node_b = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let gen_b = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(gen_b, node_b)
        .unwrap();

    let (id, generation) = add_buffer(&mut universe, segment, 100_000, 200);
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id), generation.raw(), node_a)
        .unwrap();
    for _ in 0..3 {
        tick_core(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, segment, id), Some(600));

    // Merge the two networks (pole connect). The buffer's cached network
    // column must be rewritten to the survivor — it keeps charging.
    universe
        .world_mut(world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();
    for _ in 0..3 {
        tick_core(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, segment, id),
        Some(1_200),
        "buffer must keep charging after its network is absorbed by a merge"
    );
}

#[test]
fn split_retargets_each_buffer_to_its_component() {
    let (mut universe, world, node_a, segment) = setup();
    // node_b: connected to node_a (one network), with its own generator so
    // both components stay powered after the split.
    let node_b = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let gen_b = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(gen_b, node_b)
        .unwrap();
    universe
        .world_mut(world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    let (id_a, gen_ba) = add_buffer(&mut universe, segment, 100_000, 200);
    let (id_b, gen_bb) = add_buffer(&mut universe, segment, 100_000, 300);
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id_a), gen_ba.raw(), node_a)
        .unwrap();
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id_b), gen_bb.raw(), node_b)
        .unwrap();
    for _ in 0..2 {
        tick_core(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, segment, id_a), Some(400));
    assert_eq!(buffer_charge(&universe, segment, id_b), Some(600));

    // Split. Each buffer must follow its node's component and keep
    // charging from it — the question a raw add-time id cannot answer.
    universe
        .world_mut(world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();
    for _ in 0..2 {
        tick_core(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, segment, id_a), Some(800));
    assert_eq!(buffer_charge(&universe, segment, id_b), Some(1_200));

    let (net_a, net_b) = {
        let segment_arc = universe.segment(segment).unwrap();
        let seg = segment_arc.lock().unwrap();
        (
            seg.power_buffer_arrays().network(id_a).unwrap(),
            seg.power_buffer_arrays().network(id_b).unwrap(),
        )
    };
    assert!(!net_a.is_none() && !net_b.is_none());
    assert_ne!(
        net_a, net_b,
        "post-split the two buffers live on different networks"
    );
}

#[test]
fn node_removal_split_retargets_component_buffers() {
    // A — B — C in one network; removing the bridge B splits {A} / {C}.
    // Each side has its own generator and one buffer; both must follow
    // their component (the reconcile_node_removal_split path — distinct
    // from the disconnect-split path covered above).
    let (mut universe, world, node_a, segment) = setup();
    let node_b = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let node_c = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let gen_c = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(gen_c, node_c)
        .unwrap();
    universe
        .world_mut(world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();
    universe
        .world_mut(world)
        .unwrap()
        .connect_power_nodes(node_b, node_c)
        .unwrap();

    let (id_a, gen_ba) = add_buffer(&mut universe, segment, 100_000, 200);
    let (id_c, gen_bc) = add_buffer(&mut universe, segment, 100_000, 300);
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id_a), gen_ba.raw(), node_a)
        .unwrap();
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id_c), gen_bc.raw(), node_c)
        .unwrap();
    for _ in 0..2 {
        tick_core(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, segment, id_a), Some(400));
    assert_eq!(buffer_charge(&universe, segment, id_c), Some(600));

    universe
        .world_mut(world)
        .unwrap()
        .remove_power_node(node_b)
        .unwrap();
    for _ in 0..2 {
        tick_core(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, segment, id_a), Some(800));
    assert_eq!(buffer_charge(&universe, segment, id_c), Some(1_200));

    let (net_a, net_c) = {
        let segment_arc = universe.segment(segment).unwrap();
        let seg = segment_arc.lock().unwrap();
        (
            seg.power_buffer_arrays().network(id_a).unwrap(),
            seg.power_buffer_arrays().network(id_c).unwrap(),
        )
    };
    assert!(!net_a.is_none() && !net_c.is_none());
    assert_ne!(
        net_a, net_c,
        "post-removal-split the two buffers live on different networks"
    );
}

#[test]
fn node_removal_detaches_buffer_and_retains_charge() {
    let (mut universe, world, node, segment) = setup();
    let (id, generation) = add_buffer(&mut universe, segment, 10_000, 200);
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id), generation.raw(), node)
        .unwrap();
    for _ in 0..3 {
        tick_core(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, segment, id), Some(600));

    universe
        .world_mut(world)
        .unwrap()
        .remove_power_node(node)
        .unwrap();
    tick_core(&mut universe);
    assert_eq!(
        buffer_charge(&universe, segment, id),
        Some(600),
        "charge is retained locally; a detached buffer stops charging"
    );
    assert!(buffer_network_is_none(&universe, segment, id));

    // Re-attachable to a fresh node afterwards.
    let node2 = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let gen2 = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(gen2, node2)
        .unwrap();
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id), generation.raw(), node2)
        .unwrap();
    tick_core(&mut universe);
    assert_eq!(buffer_charge(&universe, segment, id), Some(800));
}

#[test]
fn remove_while_attached_and_charging_stays_consistent() {
    let (mut universe, world, node, segment) = setup();
    let (id, generation) = add_buffer(&mut universe, segment, 1_000_000, 200);
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, id), generation.raw(), node)
        .unwrap();
    // Charging online (below capacity) — demand is reported on the network.
    for _ in 0..2 {
        tick_core(&mut universe);
    }

    // Remove while attached: the displaced demand must be reported offline
    // and the node-index entry dropped — the sanity-check power recompute
    // (`--features sanity-check`) asserts no phantom demand on later ticks.
    let mut batch = SegmentMutationBatch::new();
    batch.remove_power_buffer(id);
    universe
        .commit_segment_batch(segment, batch)
        .unwrap()
        .unwrap();
    for _ in 0..3 {
        tick_core(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, segment, id), None);
}
