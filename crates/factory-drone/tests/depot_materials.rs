//! Construction-depot **material** behavior tests (GH #192 P1b).
//!
//! Covers the consume-at-pickup material model on the P1a depot: the
//! decider's material gate (+ in-scan slot budget), the shared post-wave
//! reserve + pickup enqueue (per-line correlations), the pickup-bounce
//! abort + Intent fallback (`DispatchAborted`, partial-line
//! deposit-backs), the cancel sweep + binary aboard-gate (pre-pickup
//! sweep / post-pickup full-bill deposit-back / owner-gone
//! `CargoDropped`), deposit-back re-bounce one-hop drop, the D6
//! bill-equality configure gate, depot/station removal, ghost-segment
//! death, save/restore, and the server ⇄ mirror two-position enqueue
//! lockstep oracle.
//!
//! The material station's logistics restock is deliberately suppressed
//! (`min_batch_size > capacity headroom`) so demand-gen emits nothing:
//! these tests pin the construction half in isolation, keeping the bare
//! mirror (which receives no logistics wire ops) hash-comparable.

use factory_core::logistics::SlotLimitConfig;
use factory_core::port::{SlotBankConfig, SlotConfig};
use factory_core::utils::TombstonedArrays;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::mutation::{SegmentMutationBatch, SlotBankSpec};
use factory_core::world::{ConstructionSpec, Universe};
use factory_drone::mutation::{GhostIdRef, GhostOp, PowerSourceWireRef, apply_wire_ghost_batch};
use factory_drone::{
    ConstructionDepot, ConstructionDronePool, ConstructionEvent, ConstructionFlightRenderStatus,
    DispatchMaterialOutcome, GhostId, GhostSpec, GhostState, MAX_GHOST_MATERIAL_LINES, SpatialSim,
    TransportCostConfig,
};
use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    FlightId, ItemType, PowerBufferGeneration, PowerBufferId, PowerBufferRef, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, Ticks, WorldId,
};

const IRON: ItemType = 101;
const COPPER: ItemType = 102;
const BOGUS: ItemType = 999;

/// Fixed-travel zero-energy trips (the material tests pin item flow, not
/// power): `travel` ticks each way, no distance / energy terms.
fn fixed_travel(travel: Ticks) -> TransportCostConfig {
    TransportCostConfig {
        local_static_energy: 0,
        local_energy_per_distance: 0,
        local_static_ticks: travel,
        local_distance_per_tick: 0,
        global_static_energy: 0,
        global_energy_per_distance: 0,
        global_static_ticks: travel,
        global_distance_per_tick: 0,
        max_drone_capacity: 0,
    }
}

/// One world + one storage segment + a **material station** with typed
/// demand slots (slot 0: IRON, slot 1: COPPER; capacity 200 each, stocked
/// `stock` each) + a zero-cost depot linked to it. Restock demand-gen is
/// suppressed via `min_batch_size = 200` (headroom < min_batch ⇒ no
/// demand requests ⇒ no logistics traffic to keep in lockstep).
fn setup(
    spatial: &mut SpatialSim,
    travel: Ticks,
    capacity: u16,
    stock: u16,
) -> (Universe, WorldId, SegmentId, SlotBankRef) {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let network = spatial.add_drone_network();

    let station_config = SlotBankConfig::new(
        vec![
            SlotConfig::demand(IRON, capacity).with_min_batch_size(capacity),
            SlotConfig::demand(COPPER, capacity).with_min_batch_size(capacity),
        ],
        factory_types::SlotLimitConfigId(0),
    );
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_slot_bank(SlotBankSpec {
        config: station_config,
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: network,
            local_drones: DroneModeConfig::default(),
            global_drones: DroneModeConfig::default(),
        },
    });
    if stock > 0 {
        batch.slot_add_items(pending, SlotId(0), stock);
        batch.slot_add_items(pending, SlotId(1), stock);
    }
    spatial
        .commit_segment_batch_paired(&mut universe, segment_id, batch)
        .expect("segment present")
        .expect("material station add commits");
    let station = SlotBankRef::new(segment_id, SlotBankId::new(0));

    spatial.set_construction_transport_cost(world, fixed_travel(travel));
    let generation = station_generation(&universe, station);
    assert!(spatial.place_construction_depot(
        world,
        ConstructionDepot {
            segment: segment_id,
            coords: GlobalPosition::at_origin(0, 0),
            pool: ConstructionDronePool {
                total: 1,
                in_flight: 0,
            },
            power_buffer: PowerBufferId::NONE,
            power_buffer_generation: PowerBufferGeneration::ZERO,
            material_station: station,
            material_station_generation: generation,
        },
    ));
    (universe, world, segment_id, station)
}

/// A powered segment buffer in `segment` (node + ample passive generator +
/// an `AddPowerBuffer` batch + world-tier attach) for wire-op tests — the
/// wire place op validates the buffer ref, so the trusted-seam `NONE`
/// convention doesn't apply there. Returns the co-segment
/// [`PowerSourceWireRef`] the place op carries.
fn add_charging_buffer(
    spatial: &mut SpatialSim,
    universe: &mut Universe,
    world: WorldId,
    segment: SegmentId,
) -> PowerSourceWireRef {
    let node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let generator = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(generator, node)
        .unwrap();
    let mut batch = SegmentMutationBatch::new();
    batch.add_power_buffer(10_000, 100);
    let cr = spatial
        .commit_segment_batch_paired(universe, segment, batch)
        .expect("segment present for charging-buffer add")
        .expect("charging-buffer add should commit");
    let (buffer, generation) = cr.added_power_buffers[0].expect("power-buffer adds are infallible");
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, buffer), generation.raw(), node)
        .unwrap();
    PowerSourceWireRef {
        segment,
        buffer,
        generation: generation.raw(),
    }
}

fn station_generation(universe: &Universe, station: SlotBankRef) -> u16 {
    universe
        .segment_arc(station.segment)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .generation(station.local.idx())
        .unwrap()
        .raw()
}

fn slot_items(universe: &Universe, station: SlotBankRef, slot: u32) -> u16 {
    universe
        .segment_arc(station.segment)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_bank(station.local)
        .map(|s| s.item_count_unchecked(slot as usize))
        .unwrap_or(0)
}

fn slot_reserved(universe: &Universe, station: SlotBankRef, slot: u32) -> u16 {
    universe
        .segment_arc(station.segment)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_bank(station.local)
        .and_then(|s| s.reserved_outgoing(slot as usize))
        .unwrap_or(0)
}

fn retype_slot(
    spatial: &mut SpatialSim,
    universe: &mut Universe,
    station: SlotBankRef,
    slot: u32,
    item: ItemType,
) {
    let mut batch = SegmentMutationBatch::new();
    batch.set_slot_item_type(station.local, SlotId(slot), Some(item));
    // Slot retypes are Scheduled-only (the #172 op-gate); the scheduled
    // paired commit is the between-tick position a wire retype applies at.
    spatial
        .commit_segment_batch_paired_scheduled(universe, station.segment, batch)
        .expect("segment present")
        .expect("retype commits");
}

fn place_bill_ghost(
    spatial: &mut SpatialSim,
    world: WorldId,
    segment: SegmentId,
    materials: Vec<(ItemType, u16)>,
) {
    spatial.request_ghost_placement(
        world,
        segment,
        GhostSpec::with_materials(ConstructionSpec::FluidNode, materials),
        GlobalPosition::at_origin(3, 4),
    );
}

fn ghost_state(spatial: &SpatialSim, segment: SegmentId, sequence: u32) -> Option<GhostState> {
    spatial
        .segment_spatial(segment)
        .and_then(|arc| arc.lock().unwrap().ghosts().state(sequence))
}

fn depot_in_flight(spatial: &SpatialSim, world: WorldId) -> u16 {
    spatial
        .construction_depot(world)
        .map(|d| d.pool.in_flight)
        .unwrap_or(0)
}

/// The one `GhostDispatched` in `outs`, as
/// `(ghost, dispatch, arrival, return, correlations)`.
fn single_dispatch(
    outs: &factory_drone::ConstructionOutputs,
) -> (GhostId, Ticks, Ticks, Ticks, Vec<RequestId>) {
    assert_eq!(outs.dispatches.len(), 1, "expected exactly one dispatch");
    match &outs.dispatches[0] {
        ConstructionEvent::GhostDispatched {
            ghost_id,
            dispatch_tick,
            arrival_tick,
            return_tick,
            material_correlations,
            ..
        } => (
            *ghost_id,
            *dispatch_tick,
            *arrival_tick,
            *return_tick,
            material_correlations.clone(),
        ),
        other => panic!("expected GhostDispatched, got {other:?}"),
    }
}

// =========================================================================
// Gate + reserve + pickup (the happy path)
// =========================================================================

/// The material gate holds an unaffordable bill in the queue (skip-scan,
/// no head-of-line block), releases it once stocked, reserves at the
/// dispatch boundary, and consumes items + reservation atomically at the
/// pickup one tick later. The wire event carries one distinct correlation
/// per line.
#[test]
fn material_gate_blocks_until_stocked_then_reserves_and_picks_up() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 5, 200, 0);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4), (COPPER, 2)]);
    for _ in 0..3 {
        spatial.tick(&mut universe);
        let outs = spatial.take_construction_outputs();
        assert!(outs.dispatches.is_empty(), "empty slots ⇒ the gate skips");
    }
    assert_eq!(
        spatial.construction().world_build_queue(world).len(),
        1,
        "the ghost waits in the queue"
    );

    // Stock both slots; the next decider pass dispatches.
    let mut batch = SegmentMutationBatch::new();
    batch.slot_add_items(station.local, SlotId(0), 10);
    batch.slot_add_items(station.local, SlotId(1), 10);
    spatial
        .commit_segment_batch_paired(&mut universe, segment, batch)
        .unwrap()
        .unwrap();

    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    let (_ghost, dispatch, arrival, _ret, correlations) = single_dispatch(&outs);
    assert_eq!(arrival, dispatch + 5, "fixed 5-tick travel");
    assert_eq!(correlations.len(), 2, "one correlation per bill line");
    assert_ne!(correlations[0], correlations[1], "distinct per line");
    // Post-wave boundary: reserved, nothing consumed yet.
    assert_eq!(slot_reserved(&universe, station, 0), 4);
    assert_eq!(slot_reserved(&universe, station, 1), 2);
    assert_eq!(slot_items(&universe, station, 0), 10);
    assert_eq!(slot_items(&universe, station, 1), 10);

    // Pickup at dispatch + 1: items + reservations debit atomically.
    spatial.tick(&mut universe);
    let _ = spatial.take_construction_outputs();
    assert_eq!(slot_items(&universe, station, 0), 6);
    assert_eq!(slot_items(&universe, station, 1), 8);
    assert_eq!(slot_reserved(&universe, station, 0), 0);
    assert_eq!(slot_reserved(&universe, station, 1), 0);
    assert_eq!(depot_in_flight(&spatial, world), 1, "flight underway");
}

/// Two same-tick dispatches cannot double-count one slot's boundary
/// availability: with stock for one kit only, the second ghost skips and
/// dispatches a tick after restocking.
#[test]
fn same_tick_dispatches_share_the_slot_budget() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 5, 200, 6);
    // Two drones so the pool is not the limiter.
    assert!(spatial.set_construction_capacity(world, 2));

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4)]);
    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4)]);
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert_eq!(
        outs.dispatches.len(),
        1,
        "6 in stock covers one 4-item kit, not two (in-scan running debit)"
    );
    assert_eq!(slot_reserved(&universe, station, 0), 4);

    // Restock; the skipped ghost dispatches next pass.
    let mut batch = SegmentMutationBatch::new();
    batch.slot_add_items(station.local, SlotId(0), 10);
    spatial
        .commit_segment_batch_paired(&mut universe, segment, batch)
        .unwrap()
        .unwrap();
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert_eq!(outs.dispatches.len(), 1, "the second kit is now coverable");
}

// =========================================================================
// Pickup bounce → DispatchAborted (abort + Intent fallback)
// =========================================================================

/// A slot re-typed inside the one-tick reserve→pickup window bounces the
/// pickup: core releases the reservation and debits nothing; the react
/// aborts the dispatch (flight `Returning`, pool frees at landing) and
/// the ghost falls back to `Intent`, re-dispatching only once the slot
/// matches the bill again.
#[test]
fn pickup_bounce_aborts_dispatch_and_ghost_falls_back_to_intent() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 5, 200, 10);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4)]);
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    let (ghost, dispatch, _arrival, _ret, _corrs) = single_dispatch(&outs);
    assert_eq!(slot_reserved(&universe, station, 0), 4);

    // Re-type IRON→BOGUS in the reserve→pickup window (the pre-tick
    // commit slot of the pickup tick).
    retype_slot(&mut spatial, &mut universe, station, 0, BOGUS);

    // Pickup tick: the withdraw bounces (nothing debited, reservation
    // released by core), the react aborts + requeues.
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert_eq!(outs.aborts.len(), 1, "one DispatchAborted");
    let (abort_return, deposit_backs_len) = match &outs.aborts[0] {
        ConstructionEvent::DispatchAborted {
            ghost_id,
            return_tick,
            deposit_backs,
            ..
        } => {
            assert_eq!(*ghost_id, ghost);
            (*return_tick, deposit_backs.len())
        }
        other => panic!("expected DispatchAborted, got {other:?}"),
    };
    assert_eq!(
        abort_return,
        dispatch + 2,
        "symmetric turn-around at the pickup tick (elapsed 1)"
    );
    assert_eq!(
        deposit_backs_len, 0,
        "the only line bounced — nothing to give back"
    );
    assert_eq!(slot_items(&universe, station, 0), 10, "nothing consumed");
    assert_eq!(
        slot_reserved(&universe, station, 0),
        0,
        "reservation released"
    );
    assert_eq!(
        ghost_state(&spatial, segment, ghost.sequence),
        Some(GhostState::Intent),
        "the ghost fell back to Intent (untouched otherwise)"
    );
    assert_eq!(
        spatial.construction().world_build_queue(world),
        &[ghost],
        "requeued in the build queue"
    );

    // The gate now fails on the re-typed slot ⇒ no dispatch loop; the
    // drone lands at return (pool frees) and stays free.
    spatial.tick(&mut universe); // return tick: flight completes at pre_core
    let outs = spatial.take_construction_outputs();
    assert!(outs.dispatches.is_empty(), "retyped slot ⇒ gate skips");
    assert_eq!(depot_in_flight(&spatial, world), 0, "drone landed");

    // Restore the slot type: the ghost re-dispatches.
    retype_slot(&mut spatial, &mut universe, station, 0, IRON);
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert_eq!(outs.dispatches.len(), 1, "re-dispatched after the fix");
}

/// A partial-line bounce (one slot re-typed, the other fine) debits the
/// surviving line at pickup and flies exactly that line home: the
/// `DispatchAborted` deposit-backs land at the return tick, restoring the
/// debited items; the bounced line never moved.
#[test]
fn partial_line_bounce_deposits_debited_lines_back_at_return() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 5, 200, 10);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4), (COPPER, 2)]);
    spatial.tick(&mut universe);
    let (ghost, dispatch, _a, _r, _c) = single_dispatch(&spatial.take_construction_outputs());

    // Re-type only COPPER's slot in the pickup window.
    retype_slot(&mut spatial, &mut universe, station, 1, BOGUS);

    // Pickup: IRON debits, COPPER bounces → abort with one deposit-back.
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert_eq!(outs.aborts.len(), 1);
    let deposit_at = match &outs.aborts[0] {
        ConstructionEvent::DispatchAborted {
            deposit_backs,
            deposit_at_tick,
            return_tick,
            ..
        } => {
            assert_eq!(deposit_backs.len(), 1, "exactly the debited line");
            assert_eq!(deposit_backs[0].item, IRON);
            assert_eq!(deposit_backs[0].qty, 4);
            assert_eq!(deposit_backs[0].slot, SlotId(0));
            assert_eq!(
                *deposit_at_tick, *return_tick,
                "return is strictly future here ⇒ tick_later picks it"
            );
            *deposit_at_tick
        }
        other => panic!("expected DispatchAborted, got {other:?}"),
    };
    assert_eq!(deposit_at, dispatch + 2);
    assert_eq!(
        slot_items(&universe, station, 0),
        6,
        "IRON debited at pickup"
    );
    assert_eq!(slot_items(&universe, station, 1), 10, "COPPER never moved");
    assert_eq!(
        ghost_state(&spatial, segment, ghost.sequence),
        Some(GhostState::Intent)
    );

    // The deposit-back lands at the return tick and wakes the station.
    spatial.tick(&mut universe);
    let _ = spatial.take_construction_outputs();
    assert_eq!(slot_items(&universe, station, 0), 10, "IRON flew home");
    assert_eq!(slot_reserved(&universe, station, 0), 0);
    // (The landing deposit's station wake is mid-tick — demand-gen re-sleeps
    // the suppressed-demand station the same tick — so the wake-trace
    // assertion lives in the parity scenario's wake_traj golden, not here.)
}

// =========================================================================
// Cancel sweep + binary aboard-gate
// =========================================================================

/// A cancel applying at the pickup tick beats the wave-head pickup (the
/// pre-tick apply slot runs first): the still-pending withdraws sweep,
/// the reservations release, and nothing is ever debited — no
/// deposit-back, no bounce, no abort.
#[test]
fn cancel_at_pickup_tick_race_sweep_wins() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 5, 200, 10);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4), (COPPER, 2)]);
    spatial.tick(&mut universe);
    let (ghost, _d, _a, _r, _c) = single_dispatch(&spatial.take_construction_outputs());
    assert_eq!(slot_reserved(&universe, station, 0), 4);

    // The cancel applies in the pre-tick slot of the pickup tick — the
    // standalone harness's between-tick apply is exactly that slot.
    let generation = spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .ghosts()
        .generation(ghost.sequence)
        .unwrap();
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::CancelGhost {
            ghost: GhostIdRef::External {
                id: ghost,
                generation,
            },
        }],
    )
    .unwrap();
    assert!(
        outcome.operation_failures.is_empty(),
        "cancel-while-Outbound applies"
    );
    assert_eq!(slot_reserved(&universe, station, 0), 0, "swept + released");
    assert_eq!(slot_reserved(&universe, station, 1), 0);

    // The pickup tick's wave finds nothing to apply; no bounce, no abort.
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert!(outs.aborts.is_empty(), "no bounce ⇒ no abort");
    assert_eq!(slot_items(&universe, station, 0), 10, "nothing debited");
    assert_eq!(slot_items(&universe, station, 1), 10);
    assert!(spatial.take_cargo_dropped().is_empty(), "nothing dropped");
    // Option C: the recall flipped the flight Returning; it lands and
    // frees the pool.
    spatial.tick(&mut universe);
    assert_eq!(
        depot_in_flight(&spatial, world),
        0,
        "drone landed after recall"
    );
}

/// A cancel after the pickup finds the kit aboard (all lines debited):
/// the full bill deposits back at the exact pickup slots, keyed at the
/// recall's return tick.
#[test]
fn cancel_after_pickup_deposits_full_bill_back_at_return() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 6, 200, 10);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4), (COPPER, 2)]);
    spatial.tick(&mut universe);
    let (ghost, dispatch, _a, _r, _c) = single_dispatch(&spatial.take_construction_outputs());

    // Pickup + two more outbound ticks.
    for _ in 0..3 {
        spatial.tick(&mut universe);
        let _ = spatial.take_construction_outputs();
    }
    assert_eq!(slot_items(&universe, station, 0), 6, "kit aboard");
    let now = universe.current_tick();
    assert_eq!(now, dispatch + 4);

    // Cancel mid-flight: elapsed 4 ⇒ the drone retraces 4 ticks.
    let generation = spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .ghosts()
        .generation(ghost.sequence)
        .unwrap();
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::CancelGhost {
            ghost: GhostIdRef::External {
                id: ghost,
                generation,
            },
        }],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    assert!(
        ghost_state(&spatial, segment, ghost.sequence).is_none(),
        "cancel tears the ghost row down"
    );

    // The kit lands home at the recall's return tick (now + elapsed = 4).
    for _ in 0..4 {
        spatial.tick(&mut universe);
        let _ = spatial.take_construction_outputs();
        assert_eq!(slot_items(&universe, station, 0), 6, "still flying home");
    }
    spatial.tick(&mut universe); // the return tick's wave applies the deposit-backs
    let _ = spatial.take_construction_outputs();
    assert_eq!(slot_items(&universe, station, 0), 10, "IRON deposited back");
    assert_eq!(
        slot_items(&universe, station, 1),
        10,
        "COPPER deposited back"
    );
    assert_eq!(slot_reserved(&universe, station, 0), 0);
    assert!(
        spatial.take_cargo_dropped().is_empty(),
        "recovered, not dropped"
    );
}

/// A cancel deposit-back whose home slot was re-typed AGAIN re-bounces at
/// the return tick and exits through the one-hop observational
/// `CargoDropped` — never a second redirect, never a phantom.
#[test]
fn cancel_deposit_back_rebounce_drops_one_hop() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 6, 200, 10);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4)]);
    spatial.tick(&mut universe);
    let (ghost, _d, _a, _r, corrs) = single_dispatch(&spatial.take_construction_outputs());
    spatial.tick(&mut universe); // pickup
    let _ = spatial.take_construction_outputs();
    assert_eq!(slot_items(&universe, station, 0), 6);

    // Cancel (kit aboard ⇒ deposit-back queued at the return tick), then
    // re-type the home slot before the deposit-back applies.
    let generation = spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .ghosts()
        .generation(ghost.sequence)
        .unwrap();
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::CancelGhost {
            ghost: GhostIdRef::External {
                id: ghost,
                generation,
            },
        }],
    )
    .unwrap();
    retype_slot(&mut spatial, &mut universe, station, 0, BOGUS);

    // Drive past the deposit-back's apply tick: it re-bounces and drops.
    let mut dropped = Vec::new();
    for _ in 0..4 {
        spatial.tick(&mut universe);
        let _ = spatial.take_construction_outputs();
        dropped.extend(spatial.take_cargo_dropped());
    }
    assert_eq!(dropped.len(), 1, "one observational drop");
    assert_eq!(dropped[0].correlation, corrs[0]);
    assert_eq!(dropped[0].item, IRON);
    assert_eq!(dropped[0].qty, 4);
    assert_eq!(dropped[0].station, station, "keyed on the material station");
    assert_eq!(slot_items(&universe, station, 0), 6, "nothing fabricated");
}

/// The material station removed while the kit is aboard: the cancel's
/// aboard-gate reads the owner identity as gone and notifies via
/// `CargoDropped` instead of donating the kit to a reused slot.
#[test]
fn cancel_with_material_station_removed_notifies_cargo_dropped() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 6, 200, 10);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4)]);
    spatial.tick(&mut universe);
    let (ghost, _d, _a, _r, corrs) = single_dispatch(&spatial.take_construction_outputs());
    spatial.tick(&mut universe); // pickup
    let _ = spatial.take_construction_outputs();

    // Remove the material station mid-flight.
    let mut batch = SegmentMutationBatch::new();
    batch.remove_slot_bank(station.local);
    spatial
        .commit_segment_batch_paired(&mut universe, segment, batch)
        .unwrap()
        .unwrap();

    // Cancel: kit aboard, owner gone ⇒ observational drop (staged at the
    // pre-tick cancel apply, drained by the same tick's react).
    let generation = spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .ghosts()
        .generation(ghost.sequence)
        .unwrap();
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::CancelGhost {
            ghost: GhostIdRef::External {
                id: ghost,
                generation,
            },
        }],
    )
    .unwrap();
    spatial.tick(&mut universe);
    let _ = spatial.take_construction_outputs();
    let dropped = spatial.take_cargo_dropped();
    assert_eq!(dropped.len(), 1, "notify, never donate");
    assert_eq!(dropped[0].correlation, corrs[0]);
    assert_eq!(dropped[0].qty, 4);
}

// =========================================================================
// D6 bill-equality configure gate
// =========================================================================

/// While `Intent` the bill is freely reconfigurable; once dispatched a
/// configure must keep the bill byte-identical (`BillMismatch` per-op
/// failure otherwise) — recipe (target) changes still pass.
#[test]
fn configure_bill_gate_locks_bill_once_dispatched() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, _station) = setup(&mut spatial, 5, 200, 10);

    // Place via the wire (client-origin) so the configure path is the
    // production one end-to-end.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::PlaceGhost {
            spec: Box::new(GhostSpec::with_materials(
                ConstructionSpec::FluidNode,
                vec![(IRON, 4)],
            )),
            segment,
            coords: GlobalPosition::at_origin(3, 4),
        }],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    let (_, ghost, generation) = outcome.id_mappings.placements[0];

    // Intent: a different bill applies freely.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::ConfigureGhost {
            ghost: GhostIdRef::External {
                id: ghost,
                generation,
            },
            spec: Box::new(GhostSpec::with_materials(
                ConstructionSpec::FluidNode,
                vec![(IRON, 4), (COPPER, 2)],
            )),
        }],
    )
    .unwrap();
    assert!(
        outcome.operation_failures.is_empty(),
        "Intent: unrestricted"
    );

    // Dispatch it.
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert_eq!(outs.dispatches.len(), 1);

    // Outbound: same bill + new target passes ("reconfigure = recipe change").
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::ConfigureGhost {
            ghost: GhostIdRef::External {
                id: ghost,
                generation,
            },
            spec: Box::new(GhostSpec::with_materials(
                ConstructionSpec::PassiveFluidSource { rate: 7 },
                vec![(IRON, 4), (COPPER, 2)],
            )),
        }],
    )
    .unwrap();
    assert!(
        outcome.operation_failures.is_empty(),
        "bill-identical configure passes while dispatched"
    );

    // Outbound: a changed bill fails per-op (order is load-bearing too —
    // line index pairs bill entries with flight lines).
    for bad in [
        vec![(IRON, 5), (COPPER, 2)],            // qty change
        vec![(COPPER, 2), (IRON, 4)],            // reorder
        vec![(IRON, 4)],                         // drop a line
        vec![(IRON, 4), (COPPER, 2), (IRON, 1)], // add a line
    ] {
        let outcome = apply_wire_ghost_batch(
            &universe,
            &mut spatial,
            &(),
            world,
            vec![GhostOp::ConfigureGhost {
                ghost: GhostIdRef::External {
                    id: ghost,
                    generation,
                },
                spec: Box::new(GhostSpec::with_materials(ConstructionSpec::FluidNode, bad)),
            }],
        )
        .unwrap();
        assert_eq!(outcome.operation_failures.len(), 1);
        assert!(
            outcome.operation_failures[0]
                .1
                .reason
                .contains("BillMismatch"),
            "got {:?}",
            outcome.operation_failures[0].1.reason
        );
    }
}

/// Spec well-formedness: an over-long bill and a zero-qty line are
/// per-op `MalformedSpec` failures at place.
#[test]
fn malformed_bills_fail_per_op() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment, _station) = setup(&mut spatial, 5, 200, 0);

    let too_long: Vec<(ItemType, u16)> = (0..=MAX_GHOST_MATERIAL_LINES as u16)
        .map(|i| (IRON + i, 1))
        .collect();
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![
            GhostOp::PlaceGhost {
                spec: Box::new(GhostSpec::with_materials(
                    ConstructionSpec::FluidNode,
                    too_long,
                )),
                segment,
                coords: GlobalPosition::at_origin(1, 1),
            },
            GhostOp::PlaceGhost {
                spec: Box::new(GhostSpec::with_materials(
                    ConstructionSpec::FluidNode,
                    vec![(IRON, 0)],
                )),
                segment,
                coords: GlobalPosition::at_origin(2, 2),
            },
        ],
    )
    .unwrap();
    assert_eq!(outcome.operation_failures.len(), 2);
    for (_, failure) in &outcome.operation_failures {
        assert!(failure.reason.contains("MalformedSpec"), "{failure:?}");
    }
    assert!(outcome.id_mappings.placements.is_empty());
}

/// `PlaceConstructionDepot` validates the material-station link like the
/// buffer ref: stale generation and foreign/unknown segment fail per-op;
/// the `NO_MATERIAL_STATION` sentinel skips validation (an unbacked depot
/// whose gate then blocks every bill-carrying ghost).
#[test]
fn depot_place_validates_material_station_link() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 5, 200, 10);
    // Drop the setup depot so the wire op is the placer, and give it a
    // real (validatable) power buffer.
    assert!(spatial.remove_construction_depot(&universe, world));
    let power_source = add_charging_buffer(&mut spatial, &mut universe, world, segment);

    // Stale generation.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::PlaceConstructionDepot {
            segment,
            coords: GlobalPosition::at_origin(0, 0),
            power_source,
            material_station: station,
            material_station_generation: station_generation(&universe, station) + 1,
            capacity: 1,
        }],
    )
    .unwrap();
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("StaleMaterialStationRef"),
        "{:?}",
        outcome.operation_failures[0].1.reason
    );

    // Unknown material segment.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::PlaceConstructionDepot {
            segment,
            coords: GlobalPosition::at_origin(0, 0),
            power_source,
            material_station: SlotBankRef::new(SegmentId::new(77, 0), SlotBankId::new(0)),
            material_station_generation: 0,
            capacity: 1,
        }],
    )
    .unwrap();
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("MaterialStationSegmentUnknown"),
        "{:?}",
        outcome.operation_failures[0].1.reason
    );

    // Unbacked sentinel places fine; a bill ghost then never dispatches.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::PlaceConstructionDepot {
            segment,
            coords: GlobalPosition::at_origin(0, 0),
            power_source,
            material_station: ConstructionDepot::NO_MATERIAL_STATION,
            material_station_generation: 0,
            capacity: 1,
        }],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 1)]);
    for _ in 0..3 {
        spatial.tick(&mut universe);
        assert!(
            spatial.take_construction_outputs().dispatches.is_empty(),
            "unbacked depot never dispatches a bill-carrying ghost"
        );
    }
}

// =========================================================================
// Depot removal / ghost-segment death (the recall shapes)
// =========================================================================

/// Depot removed while the kit is aboard: the orphaned flight's kit
/// deposits back at the material station (which outlives the depot), and
/// the ghost requeues for a future depot.
#[test]
fn depot_removal_with_kit_aboard_deposits_back() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 6, 200, 10);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4)]);
    spatial.tick(&mut universe);
    let (ghost, dispatch, _a, _r, _c) = single_dispatch(&spatial.take_construction_outputs());
    spatial.tick(&mut universe); // pickup
    let _ = spatial.take_construction_outputs();
    assert_eq!(slot_items(&universe, station, 0), 6);

    // Remove the depot (wire op, between ticks): the orphan resolution
    // runs the recall shape with the would-be return recomputed from the
    // dispatch stamp (elapsed 2 ⇒ lands at now + 2).
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::RemoveConstructionDepot],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    assert_eq!(
        ghost_state(&spatial, segment, ghost.sequence),
        Some(GhostState::Intent),
        "orphaned ghost requeued for a future depot"
    );
    let now = universe.current_tick();
    assert_eq!(now, dispatch + 2);

    // The deposit-back lands at now + elapsed(2).
    for _ in 0..2 {
        spatial.tick(&mut universe);
        let _ = spatial.take_construction_outputs();
        assert_eq!(slot_items(&universe, station, 0), 6, "still flying home");
    }
    spatial.tick(&mut universe);
    let _ = spatial.take_construction_outputs();
    assert_eq!(slot_items(&universe, station, 0), 10, "kit deposited back");
    assert!(spatial.take_cargo_dropped().is_empty());
}

/// Depot removed before the pickup: the orphaned flight's pending
/// withdraws sweep (release-from-swept, no bill read) and nothing is ever
/// debited.
#[test]
fn depot_removal_pre_pickup_sweeps_pending_withdraws() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 6, 200, 10);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4), (COPPER, 2)]);
    spatial.tick(&mut universe);
    let (ghost, _d, _a, _r, _c) = single_dispatch(&spatial.take_construction_outputs());
    assert_eq!(slot_reserved(&universe, station, 0), 4);

    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::RemoveConstructionDepot],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    assert_eq!(slot_reserved(&universe, station, 0), 0, "swept + released");
    assert_eq!(slot_reserved(&universe, station, 1), 0);
    assert_eq!(
        ghost_state(&spatial, segment, ghost.sequence),
        Some(GhostState::Intent)
    );

    // The pickup tick applies nothing (the withdraws are gone).
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert!(outs.aborts.is_empty());
    assert_eq!(slot_items(&universe, station, 0), 10);
    assert_eq!(slot_items(&universe, station, 1), 10);
}

/// The ghost's own segment dies before the pickup (a two-segment world:
/// the ghost on B, the depot + material station on A): the orphan
/// turn-around sweeps the pending pickups spec-free — reservations
/// release even though the bill's home died with segment B.
#[test]
fn ghost_segment_death_pre_pickup_sweeps_spec_free() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, _segment_a, station) = setup(&mut spatial, 6, 200, 10);
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_b = {
        let seg = SegmentBuilder::new()
            .storage(50, cfg)
            .build_for_world(&universe, world);
        spatial.add_segment(&mut universe, world, seg).unwrap()
    };

    // The ghost lives on (and builds into) segment B; materials come from
    // A's station.
    spatial.request_ghost_placement(
        world,
        segment_b,
        GhostSpec::with_materials(ConstructionSpec::FluidNode, vec![(IRON, 4)]),
        GlobalPosition::at_origin(9, 9),
    );
    spatial.tick(&mut universe);
    let (_ghost, _d, _a, _r, _c) = single_dispatch(&spatial.take_construction_outputs());
    assert_eq!(slot_reserved(&universe, station, 0), 4);

    // Remove segment B between the dispatch and the pickup.
    assert!(universe.remove_segment(segment_b));

    // The next tick's pre_core reconcile turns the flight around and
    // sweeps the pending pickups from the swept entries themselves.
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert!(outs.aborts.is_empty(), "swept before the wave ⇒ no bounce");
    assert_eq!(
        slot_reserved(&universe, station, 0),
        0,
        "released spec-free"
    );
    assert_eq!(slot_items(&universe, station, 0), 10, "nothing debited");
    assert!(
        spatial.construction().world_build_queue(world).is_empty(),
        "the dead ghost does not requeue"
    );
}

// =========================================================================
// Save / restore
// =========================================================================

/// A save between the pickup and a later cancel round-trips the material
/// routing: the flight's lines + the ghost bill + the depot link ride the
/// spatial save, the debited slot state rides the core save, and the
/// post-restore cancel still deposits the kit back.
#[test]
fn save_restore_mid_flight_then_cancel_deposits_back() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment, station) = setup(&mut spatial, 6, 200, 10);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4), (COPPER, 2)]);
    spatial.tick(&mut universe);
    let (ghost, _d, _a, _r, _c) = single_dispatch(&spatial.take_construction_outputs());
    spatial.tick(&mut universe); // pickup
    let _ = spatial.take_construction_outputs();
    assert_eq!(slot_items(&universe, station, 0), 6);

    // Save + restore into a fresh pair.
    let bytes = spatial.to_save_bytes(&universe).expect("save");
    let (mut universe2, mut spatial2) = SpatialSim::from_save_bytes(&bytes).expect("restore");
    assert_eq!(
        spatial.world_state_hash(&universe, world),
        spatial2.world_state_hash(&universe2, world),
        "round-trip is byte-identical"
    );

    // Cancel on the restored pair: the aboard-gate reads the restored
    // lines + bill and deposits the kit back at the return tick.
    let generation = spatial2
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .ghosts()
        .generation(ghost.sequence)
        .unwrap();
    let outcome = apply_wire_ghost_batch(
        &universe2,
        &mut spatial2,
        &(),
        world,
        vec![GhostOp::CancelGhost {
            ghost: GhostIdRef::External {
                id: ghost,
                generation,
            },
        }],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    for _ in 0..6 {
        spatial2.tick(&mut universe2);
        let _ = spatial2.take_construction_outputs();
    }
    assert_eq!(
        slot_items(&universe2, station, 0),
        10,
        "restored cancel deposited the kit back"
    );
    assert_eq!(slot_items(&universe2, station, 1), 10);
}

// =========================================================================
// Server ⇄ mirror: the two-position enqueue lockstep oracle
// =========================================================================

/// The two-position enqueue oracle (the #200 two-enqueue-path
/// discipline): the server's `post_core` dispatch-material step ⊕ the
/// mirror's post-run construction ingest must produce byte-identical
/// boundary state — through a full material lifecycle: dispatch +
/// pickup, a pickup-bounce abort (`DispatchAborted` relayed), a
/// re-dispatch, and a mid-flight cancel deposit-back. Per-world hashes
/// compare every tick.
#[test]
fn material_lifecycle_server_mirror_two_position_lockstep() {
    let mut server = SpatialSim::new();
    let (mut server_universe, world, segment, station) = setup(&mut server, 5, 200, 20);

    // Mirror: identical replicated construction, no scheduler/decider.
    let mut mirror = SpatialSim::new_client_mirror();
    let mut mirror_universe = Universe::new_client();
    {
        let w = mirror_universe.add_world(WorldCoords::default());
        assert_eq!(w, world);
        let cfg = mirror_universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&mirror_universe, world);
        let seg_id = mirror
            .add_segment(&mut mirror_universe, world, seg)
            .unwrap();
        assert_eq!(seg_id, segment);
        let net = mirror.add_drone_network();
        let station_config = SlotBankConfig::new(
            vec![
                SlotConfig::demand(IRON, 200).with_min_batch_size(200),
                SlotConfig::demand(COPPER, 200).with_min_batch_size(200),
            ],
            factory_types::SlotLimitConfigId(0),
        );
        let mut batch = SegmentMutationBatch::new();
        let pending = batch.add_slot_bank(SlotBankSpec {
            config: station_config,
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: net,
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });
        batch.slot_add_items(pending, SlotId(0), 20);
        batch.slot_add_items(pending, SlotId(1), 20);
        mirror
            .commit_segment_batch_paired(&mut mirror_universe, seg_id, batch)
            .unwrap()
            .unwrap();
        mirror.set_construction_transport_cost(world, fixed_travel(5));
        let generation = station_generation(&mirror_universe, station);
        assert!(mirror.place_construction_depot(
            world,
            ConstructionDepot {
                segment: seg_id,
                coords: GlobalPosition::at_origin(0, 0),
                pool: ConstructionDronePool {
                    total: 1,
                    in_flight: 0,
                },
                power_buffer: PowerBufferId::NONE,
                power_buffer_generation: PowerBufferGeneration::ZERO,
                material_station: station,
                material_station_generation: generation,
            },
        ));
    }

    server.request_ghost_placement(
        world,
        segment,
        GhostSpec::with_materials(ConstructionSpec::FluidNode, vec![(IRON, 4), (COPPER, 2)]),
        GlobalPosition::at_origin(3, 4),
    );

    let mut ghost: Option<(GhostId, u16)> = None;
    let mut retyped_at: Option<Ticks> = None;
    let mut abort_seen = false;
    let mut redispatched_at: Option<Ticks> = None;
    let mut cancelled = false;

    for i in 0..40u32 {
        let tick = server_universe.current_tick();

        // Scripted mutations, applied identically to BOTH peers in the
        // between-tick (pre-tick apply) slot — the production scheduled-op
        // position.
        if i == 3 {
            // Re-type IRON's slot inside the second dispatch window is not
            // yet possible (first dispatch fired at tick 0; its pickup
            // resolved) — this retype targets the FIRST re-dispatch below.
            // No-op placeholder tick to keep the script readable.
        }
        if let Some((g, generation)) = ghost
            && redispatched_at.is_some()
            && !cancelled
            && server_universe.current_tick() == redispatched_at.unwrap() + 3
        {
            // Mid-flight cancel (kit aboard): both peers apply the same
            // replicated CancelGhost in the shared pre-tick slot.
            for (u, s) in [
                (&server_universe, &mut server),
                (&mirror_universe, &mut mirror),
            ] {
                let outcome = apply_wire_ghost_batch(
                    u,
                    s,
                    &(),
                    world,
                    vec![GhostOp::CancelGhost {
                        ghost: GhostIdRef::External { id: g, generation },
                    }],
                )
                .unwrap();
                assert!(outcome.operation_failures.is_empty());
            }
            cancelled = true;
        }

        server.tick(&mut server_universe);
        mirror.tick(&mut mirror_universe);

        // Relay this tick's construction events at the mirror's post-run
        // ingest position (the production factory-client shape, incl. the
        // shared material helper + the DispatchAborted apply path).
        let outs = server.take_construction_outputs();
        for ev in outs
            .placements
            .iter()
            .chain(outs.dispatches.iter())
            .chain(outs.aborts.iter())
        {
            match ev {
                ConstructionEvent::GhostPlaced {
                    ghost_id,
                    world,
                    spec,
                    coords,
                    target_segment,
                } => {
                    mirror.mirror_apply_ghost_placed(
                        *ghost_id,
                        *world,
                        spec.as_ref().clone(),
                        *coords,
                        *target_segment,
                    );
                    let generation = mirror
                        .segment_spatial(*target_segment)
                        .unwrap()
                        .lock()
                        .unwrap()
                        .ghosts()
                        .generation(ghost_id.sequence)
                        .unwrap();
                    ghost = Some((*ghost_id, generation));
                }
                ConstructionEvent::GhostDispatched {
                    ghost_id,
                    world,
                    flight,
                    reserved_energy,
                    dispatch_tick,
                    arrival_tick,
                    return_tick,
                    material_correlations,
                    ..
                } => {
                    mirror.mirror_apply_ghost_dispatched(
                        *ghost_id,
                        *world,
                        *flight,
                        *reserved_energy,
                        *dispatch_tick,
                        *arrival_tick,
                        *return_tick,
                    );
                    assert!(
                        matches!(
                            mirror.apply_dispatch_material_effects(
                                &mirror_universe,
                                *world,
                                *ghost_id,
                                *flight,
                                *dispatch_tick,
                                Some(material_correlations),
                            ),
                            factory_drone::DispatchMaterialOutcome::Applied(_)
                        ),
                        "mirror material step matches the server's"
                    );
                    if retyped_at.is_some() && !abort_seen {
                        // This is the re-dispatch after the abort.
                    }
                    if abort_seen && redispatched_at.is_none() {
                        redispatched_at = Some(*dispatch_tick);
                    }
                    if retyped_at.is_none() {
                        // First dispatch: re-type IRON's slot on BOTH peers in
                        // the pickup window (after this tick, before the next).
                        retyped_at = Some(*dispatch_tick);
                    }
                }
                ConstructionEvent::DispatchAborted { .. } => {
                    mirror.apply_dispatch_aborted(&mirror_universe, ev);
                    abort_seen = true;
                }
                other => panic!("unexpected event {other:?}"),
            }
        }

        // Boundary hash lockstep — the oracle proper.
        assert_eq!(
            server.world_state_hash(&server_universe, world),
            mirror.world_state_hash(&mirror_universe, world),
            "per-world hash diverged at tick {tick} (i = {i})"
        );

        // Post-relay scripted retypes (both peers, between ticks).
        if retyped_at == Some(tick) {
            // Bounce the first dispatch's IRON pickup.
            retype_slot(&mut server, &mut server_universe, station, 0, BOGUS);
            retype_slot(&mut mirror, &mut mirror_universe, station, 0, BOGUS);
        }
        if abort_seen && redispatched_at.is_none() {
            // Fix the slot so the requeued ghost re-dispatches.
            retype_slot(&mut server, &mut server_universe, station, 0, IRON);
            retype_slot(&mut mirror, &mut mirror_universe, station, 0, IRON);
        }
    }

    assert!(abort_seen, "the scripted retype produced a DispatchAborted");
    assert!(
        cancelled,
        "the scripted cancel ran (kit-aboard deposit-back)"
    );
    assert_eq!(
        slot_items(&server_universe, station, 0),
        20,
        "everything the drone took flew back (bounce + cancel recovery)"
    );
}

// =========================================================================
// Material-step abort (in-place, wire-event-free)
// =========================================================================

/// A checked reserve that fails AT the post-wave material step (the
/// belt-race degrade: the gate passed pre-wave, the wave drained the
/// slot) turns the flight around in place — and must flip the
/// construction RENDER entry with it: `Returning` with the zero-elapsed
/// `return_tick == dispatch_tick`, not a phantom `Outbound`
/// there-and-back that only the margin sweep collects. Driven from the
/// mirror seat (the wire said dispatched; the local step re-derives the
/// failure) — the same shared abort helper runs on every peer.
#[test]
fn material_step_abort_flips_construction_render_returning() {
    let mut spatial = SpatialSim::new();
    // Stock 2 < the 4-item bill: the material-step reserve must fail.
    let (mut universe, world, segment, _station) = setup(&mut spatial, 5, 200, 2);

    place_bill_ghost(&mut spatial, world, segment, vec![(IRON, 4)]);
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert_eq!(outs.placements.len(), 1, "ghost row placed");
    assert!(
        outs.dispatches.is_empty(),
        "the material gate holds an unaffordable bill"
    );
    let ghost = GhostId::from_segment(segment, 0);

    // The wire says dispatched (the server's gate passed against ITS
    // pre-wave state); this peer opens the flight row + render entry.
    let flight = FlightId(0);
    let dispatch = universe.current_tick();
    let (arrival, ret) = (dispatch + 5, dispatch + 10);
    spatial.mirror_apply_ghost_dispatched(ghost, world, flight, 0, dispatch, arrival, ret);
    let entries: Vec<_> = spatial.active_construction_flights().copied().collect();
    assert_eq!(entries.len(), 1, "render entry opened at dispatch");
    assert_eq!(entries[0].status, ConstructionFlightRenderStatus::Outbound);
    assert_eq!(entries[0].return_tick, ret);
    let gen_before = spatial.construction_render_generation();

    // The material step re-derives the reserve and loses (2 < 4): the
    // in-place abort — flight turned around, ghost back to Intent.
    let outcome =
        spatial.apply_dispatch_material_effects(&universe, world, ghost, flight, dispatch, None);
    assert!(
        matches!(outcome, DispatchMaterialOutcome::Aborted),
        "short stock at the step aborts in place, got {outcome:?}"
    );

    // The regression: the render entry flipped with the sim row —
    // zero-elapsed turn-around, collapsed immediately, not a phantom
    // full round trip surviving to the original-return margin sweep.
    let entries: Vec<_> = spatial.active_construction_flights().copied().collect();
    assert_eq!(entries.len(), 1, "entry survives until the margin sweep");
    assert_eq!(entries[0].status, ConstructionFlightRenderStatus::Returning);
    assert_eq!(entries[0].return_tick, dispatch, "zero-elapsed turn-around");
    assert!(
        spatial.construction_render_generation() > gen_before,
        "the flip is publish-visible (generation bumped)"
    );
    assert_eq!(
        ghost_state(&spatial, segment, ghost.sequence),
        Some(GhostState::Intent),
        "the ghost fell back to Intent"
    );
    assert_eq!(
        spatial.construction().world_build_queue(world),
        &[ghost],
        "requeued for a later pass"
    );
}
