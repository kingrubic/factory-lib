//! Core-owned in-wave substrate effect apply.
//!
//! Pins the load-bearing behavior of core owning the substrate drain:
//! * the wave-head apply (`Segment::apply_due_port_effects`, the first
//!   statement of `Universe::prepare_and_run_segment`) makes this
//!   tick's effects observable to the same segment's same-tick `run()`
//!   (deposit-before-belt-pull);
//! * the `applied_port_withdraws` observation-channel lifecycle
//!   (records in application order; ABA-skip ⇒ no record; single
//!   drain);
//! * the cancel lane: a `CancelOp` due at exactly tick N fully applies
//!   (sweeps + releases) before the spatial drain at N and before the
//!   wave drains tick-N substrate effects; past-stamped ops trip the
//!   stale-key assert; a same-tick `Converted` re-queue
//!   (`new_return_tick == N`) applies this tick via the preserved
//!   cancels→spatial-drain adjacency;
//! * the substrate↔spatial order flip (spatial `DeliveryCleanup` in
//!   `pre_core`, substrate `PortDeposit` at the wave head) is
//!   state-equivalent at the belt: a genuinely sleeping upstream belt
//!   with a full input buffer cannot overshoot a demand slot's
//!   capacity on the delivery tick;
//! * the deposit wake path (core `wake_station` →
//!   `port_observables` → `post_core` `station_index.wake`) still
//!   clears a pending timed wake and lands the station awake before
//!   demand-gen.

use factory_core::drone::effect::{CoreEffect, CorePort};
use factory_core::drone::{EnqueuedEffect, StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::TombstonedArrays;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::Universe;
use factory_core::world::mutation::{
    BeltEndpointRef, PendingEdgeSpec, SegmentMutationBatch, StationSpec,
};
use factory_drone::FlightDisposition;
use factory_drone::SpatialSim;
use factory_drone::{CancelFlightRef, CancelOp, FlightDirection};
use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, FlightId, PortId, RequestId, SegmentId, SlotLimitConfigId, StationGeneration,
    StationId, StationRef, StationSlotId, StorageId, StorageRef, TICK_NEVER, TransportMode,
};

use super::super::common::{
    ITEM_A, buffer_charge, setup_two_segment_pair, station_slot_add_items_via_queue,
    synthetic_flight, synthetic_powered_flight,
};

// =========================================================================
// Local read helpers (same shapes as belt_station_integration.rs)
// =========================================================================

fn station_slot_items(universe: &Universe, segment_id: SegmentId, station_idx: u16) -> u16 {
    universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .station_arrays()
        .slot_state_item_count(station_idx as usize, 0)
        .unwrap_or(0)
}

fn station_slot_reserved_outgoing(
    universe: &Universe,
    segment_id: SegmentId,
    station_idx: u16,
) -> u16 {
    universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .station_arrays()
        .station_slots(StationId::new(station_idx))
        .and_then(|s| s.reserved_outgoing(0))
        .unwrap_or(0)
}

fn live_generation(
    universe: &Universe,
    segment_id: SegmentId,
    station_idx: u16,
) -> StationGeneration {
    universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .station_arrays()
        .generation(station_idx as usize)
        .expect("station is live")
}

fn available_drones(spatial: &SpatialSim, segment_id: SegmentId, station_idx: u16) -> u16 {
    spatial
        .segment_spatial(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .station_index()
        .available_drones_for_mode(StationId::new(station_idx), TransportMode::Local)
}

fn station_is_awake(spatial: &SpatialSim, segment_id: SegmentId, station_idx: u16) -> bool {
    spatial
        .segment_spatial(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .station_index()
        .is_awake(StationId::new(station_idx))
}

fn station_wake_at_tick(spatial: &SpatialSim, segment_id: SegmentId, station_idx: u16) -> u32 {
    spatial
        .segment_spatial(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .station_index()
        .wake_at_tick(StationId::new(station_idx))
}

fn deposit_effect(
    segment: SegmentId,
    station_idx: u16,
    generation: StationGeneration,
    qty: u16,
    request_idx: u32,
) -> EnqueuedEffect {
    EnqueuedEffect {
        correlation: RequestId::new(0, 0, request_idx),
        effect: CoreEffect::PortDeposit {
            port: CorePort {
                segment,
                port: PortId {
                    station: StationId::new(station_idx),
                    slot: StationSlotId(0),
                },
            },
            station_generation: generation,
            item: ITEM_A,
            qty,
        },
    }
}

fn withdraw_effect(
    segment: SegmentId,
    station_idx: u16,
    generation: StationGeneration,
    qty: u16,
    request_idx: u32,
) -> EnqueuedEffect {
    EnqueuedEffect {
        correlation: RequestId::new(0, 0, request_idx),
        effect: CoreEffect::PortWithdraw {
            port: CorePort {
                segment,
                port: PortId {
                    station: StationId::new(station_idx),
                    slot: StationSlotId(0),
                },
            },
            station_generation: generation,
            item: ITEM_A,
            qty,
        },
    }
}

// =========================================================================
// 1. In-wave apply pin: deposit-before-belt-pull
// =========================================================================

/// A `PortDeposit` due at tick N applies at the wave head, BEFORE the
/// same segment's `run()` — so a belt due to run at N pulls the
/// deposited items in that very tick. A regression that moved the
/// apply after the wave would leave the slot untouched until a later
/// tick (the belt's first run would see an empty slot and sleep).
#[test]
fn wave_head_deposit_visible_to_same_tick_belt_run() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    spatial.add_drone_network();

    // Demand station (slot 0) → belt → storage, all in one segment.
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(StationSpec {
            config: StationConfig::new(
                vec![StationSlotConfig::demand(ITEM_A, 100)],
                SlotLimitConfigId(0),
            ),
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(0),
            global_drones: DroneModeConfig::default(),
        });
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            to: BeltEndpointRef::storage(StorageId::new(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // The commit-time belt wakes at construction_tick + 1. Enqueue the
    // deposit due exactly at that tick, so the belt's FIRST run and the
    // wave-head apply share a tick.
    let deposit_tick = universe.current_tick() + 1;
    let generation = live_generation(&universe, segment_id, 0);
    {
        let seg_arc = universe.segment(segment_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.port_state_mut().enqueue_effect(
            deposit_tick,
            deposit_effect(segment_id, 0, generation, 10, 1),
        );
    }

    // Tick 1: nothing due. Tick 2 processes `deposit_tick`: wave-head
    // apply lands 10 items, then the same wave's `run()` lets the belt
    // pull from the slot.
    spatial.tick(&mut universe);
    assert_eq!(
        station_slot_items(&universe, segment_id, 0),
        0,
        "deposit must not apply before its due tick"
    );
    spatial.tick(&mut universe);

    let items_after_due_tick = station_slot_items(&universe, segment_id, 0);
    assert!(
        items_after_due_tick < 10,
        "the belt must observe the wave-head deposit in its same-tick run \
         (slot still holds {items_after_due_tick}/10 — the apply happened after the wave?)"
    );

    // And the pipeline completes: everything reaches storage.
    for _ in 0..60 {
        spatial.tick(&mut universe);
    }
    let storage_items = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert_eq!(storage_items, 10, "all deposited items drain to storage");
}

// =========================================================================
// 2. Channel lifecycle: application order, ABA-skip ⇒ no record,
//    single drain
// =========================================================================

/// Direct-drive pin for `apply_due_port_effects` +
/// `take_applied_port_withdraws`: a valid withdraw records exactly one
/// `(station, generation)` entry, an ABA-stale withdraw is silently
/// skipped with NO record and NO item mutation.
#[test]
fn aba_skipped_withdraw_records_no_applied_entry() {
    let (mut universe, _spatial, supplier_seg, _demander_seg, _power_source) =
        setup_two_segment_pair(2000, 2);
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        50,
    );

    let tick = universe.current_tick();
    let live_gen = live_generation(&universe, supplier_seg, 0);
    let stale_gen = StationGeneration::from_raw(live_gen.raw().wrapping_add(1));

    let seg_arc = universe.segment(supplier_seg).unwrap();
    let mut seg = seg_arc.lock().unwrap();
    seg.port_state_mut()
        .enqueue_effect(tick, withdraw_effect(supplier_seg, 0, live_gen, 5, 1));
    seg.port_state_mut()
        .enqueue_effect(tick, withdraw_effect(supplier_seg, 0, stale_gen, 7, 2));

    // Direct call (no driver tick this test): reset the per-tick drain
    // counters first, exactly as `CompositionDriver::run` would.
    seg.reset_per_tick_drain_counters();
    seg.apply_due_port_effects(tick);

    let applied = seg.take_applied_port_withdraws();
    assert_eq!(
        applied.len(),
        1,
        "exactly the gen-valid withdraw records a (station, generation) entry; the \
         ABA-stale one is silently skipped"
    );
    assert_eq!(applied[0].0, StationId::new(0));
    assert_eq!(
        applied[0].1, live_gen,
        "the recorded stamp is the generation the apply arm validated"
    );
    // Post-apply availability (50 - 5 = 45) is asserted on the slot state
    // below; the thinned log no longer carries a captured observable.
    let items = seg
        .port_state()
        .station_arrays()
        .slot_state_item_count(0, 0)
        .unwrap_or(0);
    assert_eq!(items, 45, "only the gen-valid withdraw (qty 5) applied");
}

/// The applied-withdraw channel is single-drain per tick:
/// a second tick-time `take_applied_port_withdraws` trips the
/// channel-ownership debug-assert.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "channel-ownership contract violated")]
fn double_take_applied_port_withdraws_trips_assert() {
    let (universe, _spatial, supplier_seg, _demander_seg, _power_source) =
        setup_two_segment_pair(2000, 2);
    let seg_arc = universe.segment(supplier_seg).unwrap();
    let mut seg = seg_arc.lock().unwrap();
    seg.reset_per_tick_drain_counters();
    let _ = seg.take_applied_port_withdraws();
    let _ = seg.take_applied_port_withdraws();
}

// =========================================================================
// 3. Cancel lane: exact-tick cancel sweeps BOTH queues before any apply
// =========================================================================

/// A `CancelOp` due at exactly the flight's `dispatch_tick` fully
/// applies before the spatial drain and before the wave drains the
/// same tick's substrate effects: the `PortWithdraw` /
/// `PowerBufferDrain` / `PortDeposit` AND the scheduler `Dispatch` /
/// `Return` are all swept — neither queue applies anything, the
/// outgoing item reservation is released, and the still-queued energy
/// drain never debits the buffer (#191: energy holds no core
/// reservation, so "release" = the swept drain leaving charge
/// untouched).
#[test]
fn exact_tick_cancel_sweeps_both_queues_before_apply() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_two_segment_pair(2000, 4);
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        100,
    );

    let t0 = universe.current_tick();
    let dispatch_tick = t0 + 1;
    // Powered stamp: the ingress enqueues the 400 J `PowerBufferDrain`
    // at `dispatch_tick`, so the cancel has an energy effect to sweep.
    let flight = synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        10,
        400,
        5,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);
    assert_eq!(
        station_slot_reserved_outgoing(&universe, supplier_seg, 0),
        5,
        "flight commit reserved the outgoing cargo"
    );
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "commit enqueues the drain but moves no charge (#191: no core energy \
         reservation — charge moves only at drain-apply)"
    );

    // Process t0 (nothing due), then queue the cancel due exactly at
    // dispatch_tick and process it.
    spatial.tick(&mut universe);
    assert_eq!(universe.current_tick(), dispatch_tick);
    spatial.queue_cancel(CancelOp {
        correlation: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        demander_segment: demander_seg,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: dispatch_tick,
        flight: Some(CancelFlightRef {
            src_segment: supplier_seg,
            dst_segment: demander_seg,
            src_station: StationId::new(0),
            transport_mode: TransportMode::Local,
            direction: FlightDirection::Push,
        }),
        target_never_enqueued: false,
    });
    spatial.tick(&mut universe);

    // Substrate: withdraw never applied, outgoing reservation released.
    assert_eq!(
        station_slot_items(&universe, supplier_seg, 0),
        100,
        "the swept PortWithdraw must not apply (cancel runs before the wave drain)"
    );
    assert_eq!(
        station_slot_reserved_outgoing(&universe, supplier_seg, 0),
        0,
        "cancel released the outgoing reservation"
    );
    // Energy: the still-queued `PowerBufferDrain` was swept before the
    // wave drained tick-N effects — the buffer keeps its full charge.
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "cancel swept the queued PowerBufferDrain without debiting the buffer"
    );
    // Spatial: the Dispatch was swept — no reservoir decrement.
    assert_eq!(
        available_drones(&spatial, supplier_seg, 0),
        4,
        "the swept Dispatch must not decrement the reservoir \
         (cancel runs before the spatial drain)"
    );
}

/// A past-stamped wire-ingest cancel (`apply_at_tick < N`) is a defect
/// class, not a service class: the stale-key assert trips at the
/// next cancel drain in debug builds.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "stale pending_demand_expired_applies entry")]
fn past_stamped_cancel_trips_stale_key_assert() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 2);
    // Advance one tick so current_tick - 1 is a tick whose cancel drain
    // already ran.
    spatial.tick(&mut universe);
    let stale_tick = universe.current_tick() - 1;
    spatial.queue_cancel(CancelOp {
        correlation: RequestId::new(0, 0, 99),
        network_id: DroneNetworkId(0),
        flight_id: FlightId::NONE,
        demander_segment: demander_seg,
        disposition: FlightDisposition::AgedOut,
        apply_at_tick: stale_tick,
        flight: None,
        target_never_enqueued: false,
    });
    let _ = supplier_seg;
    spatial.tick(&mut universe);
}

// =========================================================================
// 4. Same-tick Converted re-queue
// =========================================================================

/// A `Converted` cancel with `new_return_tick == N` (the cancel's own
/// apply tick) applies the re-queued Return THIS tick: cancels run
/// before the spatial drain in the same `pre_core` hook (the preserved
/// adjacency), so the verbatim-re-queued Return event is drained and
/// the reservoir incremented at N — not at N+1, and no stale-key
/// trip.
#[test]
fn same_tick_converted_requeue_applies_this_tick() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 2);
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        50,
    );

    let t0 = universe.current_tick();
    // dispatch at t0+1, delivery at t0+11, return at t0+13.
    let flight = synthetic_flight(supplier_seg, demander_seg, t0 + 1, 10, 400, 3, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    spatial.tick(&mut universe); // processes t0
    spatial.tick(&mut universe); // processes t0+1: Dispatch fires
    assert_eq!(
        available_drones(&spatial, supplier_seg, 0),
        1,
        "the dispatch decremented the reservoir"
    );

    // Convert the in-flight drone with new_return_tick == the cancel's
    // own apply tick (t0+2).
    let cancel_tick = universe.current_tick();
    assert_eq!(cancel_tick, t0 + 2);
    spatial.queue_cancel(CancelOp {
        correlation: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        demander_segment: demander_seg,
        disposition: FlightDisposition::Converted {
            new_return_tick: cancel_tick,
        },
        apply_at_tick: cancel_tick,
        flight: Some(CancelFlightRef {
            src_segment: supplier_seg,
            dst_segment: demander_seg,
            src_station: StationId::new(0),
            transport_mode: TransportMode::Local,
            direction: FlightDirection::Push,
        }),
        target_never_enqueued: false,
    });
    spatial.tick(&mut universe); // processes t0+2: cancel re-queues Return @ t0+2; spatial drain applies it

    assert_eq!(
        available_drones(&spatial, supplier_seg, 0),
        2,
        "the same-tick re-queued Return must apply THIS tick (cancels precede the \
         spatial drain within one pre_core hook)"
    );
    // And the next tick's drains see no stale keys (would panic in
    // debug builds if the re-queue had landed below the drain tick).
    spatial.tick(&mut universe);
}

// =========================================================================
// 5. Deposit wake: same-tick visibility to demand-gen
// (the sibling pin — DeliveryCleanup-in-pre_core vs wave-head deposit
// ordering — lives in belt_station_integration.rs Test 7b)
// =========================================================================

/// The deposit wake rides core's `wake_station` -> `port_observables`
/// -> the addon's `post_core` `station_index.wake`. The pin: the
/// wake must land on the spatial `is_awake` BEFORE demand-gen reads it
/// in the SAME tick's `post_core`. Observable: a station sleeping on a
/// sub-threshold timed retry (`wake_at_tick = S + RETRY`) that receives
/// a deposit at tick D < S + RETRY ends tick D with its retry
/// RE-STAMPED to `D + RETRY` — demand-gen ran for the woken station
/// (the wake cleared the old retry, demand-gen re-evaluated the still
/// sub-threshold space and re-slept with a fresh retry). If the wake
/// landed after demand-gen (or next tick), `wake_at_tick` would still
/// hold the old stamp. Wake-COUNT preservation on this path
/// is the parity oracle's job (wake_traj byte-identical on the goldens).
#[test]
fn deposit_wake_reaches_same_tick_demand_gen() {
    use factory_drone::policy::SUB_THRESHOLD_DEMAND_RETRY_TICKS;

    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let _cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    spatial.add_drone_network();

    // Demand station (capacity 100, min_batch 50), pre-filled to 60:
    // free space 40 is sub-threshold (0 < 40 < 50), so demand-gen
    // schedules a timed retry and sleeps the station. No belts, no
    // drones, no supplier — the staged deposit is the only event.
    let segment_id = spatial
        .add_segment(&mut universe, world, SegmentBuilder::new().build())
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(StationSpec {
            config: StationConfig::new(
                vec![StationSlotConfig::demand(ITEM_A, 100).with_min_batch_size(50)],
                SlotLimitConfigId(0),
            ),
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(0),
            global_drones: DroneModeConfig::default(),
        });
        spatial
            .commit_segment_batch_paired(&mut universe, segment_id, batch)
            .unwrap()
            .unwrap();
    }
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(segment_id, StationId::new(0)),
        StationSlotId(0),
        60,
    );

    // Run until the station is asleep on a pending timed retry.
    let mut staged = false;
    for _ in 0..8 {
        spatial.tick(&mut universe);
        if !station_is_awake(&spatial, segment_id, 0)
            && station_wake_at_tick(&spatial, segment_id, 0) != TICK_NEVER
        {
            staged = true;
            break;
        }
    }
    assert!(
        staged,
        "fixture teeth: the station must reach the asleep-with-pending-timed-retry state"
    );
    let old_wake_at = station_wake_at_tick(&spatial, segment_id, 0);

    // Land a deposit strictly before the old retry fires.
    let deposit_tick = universe.current_tick();
    assert!(
        deposit_tick < old_wake_at,
        "fixture teeth: the deposit must land before the old retry fires \
         (deposit_tick={deposit_tick}, old_wake_at={old_wake_at})"
    );
    let generation = live_generation(&universe, segment_id, 0);
    {
        let seg_arc = universe.segment(segment_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.port_state_mut().enqueue_effect(
            deposit_tick,
            deposit_effect(segment_id, 0, generation, 1, 7),
        );
    }
    spatial.tick(&mut universe);

    // Space is still sub-threshold (39 < 50), so demand-gen re-slept
    // the station — but with a retry stamped from the DEPOSIT tick:
    // proof the deposit wake reached `is_awake` before this tick's
    // demand-gen.
    assert_eq!(
        station_slot_items(&universe, segment_id, 0),
        61,
        "the deposit applied at the wave head"
    );
    let new_wake_at = station_wake_at_tick(&spatial, segment_id, 0);
    // Demand-gen stamps retries off the SEGMENT clock, which the wave's
    // `run()` already incremented to `deposit_tick + 1` by the time
    // `post_core` demand-gen runs — hence the `+ 1` (the old stamp
    // followed the same rule from its own tick).
    assert_eq!(
        new_wake_at,
        deposit_tick + 1 + SUB_THRESHOLD_DEMAND_RETRY_TICKS,
        "demand-gen must observe the deposit wake SAME-tick and re-stamp the \
         sub-threshold retry from the deposit tick (old stamp: {old_wake_at})"
    );
    assert_ne!(
        new_wake_at, old_wake_at,
        "the retry stamp must actually move (fixture teeth — if equal, the wake \
         was never observed)"
    );
}

// =========================================================================
// 6. Stale-key serial-order semantics across the u32 tick wrap
// =========================================================================

/// A future-stamped entry whose key wrapped past `u32::MAX` is serially
/// AFTER the drain tick — the stale-key assert must NOT fire (a naive
/// linear `range(..tick)` staleness check would mis-flag exactly this),
/// and the entry drains normally at its own (wrapped) tick.
#[test]
fn future_stamped_effect_across_tick_wrap_is_not_stale() {
    let (universe, _spatial, supplier_seg, _demander_seg, _power_source) =
        setup_two_segment_pair(2000, 2);
    let near_max: u32 = u32::MAX - 10;
    let wrapped: u32 = near_max.wrapping_add(16); // == 5, serially AFTER near_max
    let live_gen = live_generation(&universe, supplier_seg, 0);

    let seg_arc = universe.segment(supplier_seg).unwrap();
    let mut seg = seg_arc.lock().unwrap();
    seg.port_state_mut()
        .enqueue_effect(wrapped, withdraw_effect(supplier_seg, 0, live_gen, 5, 1));

    // Drain at near_max: the wrapped key is serially in the FUTURE —
    // no stale panic, nothing applied.
    seg.reset_per_tick_drain_counters();
    seg.apply_due_port_effects(near_max);
    // Drain at the wrapped tick: the entry applies; no stale residue.
    seg.reset_per_tick_drain_counters();
    seg.apply_due_port_effects(wrapped);
    let applied = seg.take_applied_port_withdraws();
    assert_eq!(
        applied.len(),
        1,
        "the wrapped-future entry applies at its own (post-wrap) tick"
    );
}

/// A pre-wrap key left behind IS detected as stale by a post-wrap
/// drain (serial distance < 2^31) — linear ordering would silently
/// miss it (the stale key is numerically LARGER than the drain tick).
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "stale effect_apply_queue entry before drain tick")]
fn pre_wrap_stale_key_detected_by_post_wrap_drain() {
    let (universe, _spatial, supplier_seg, _demander_seg, _power_source) =
        setup_two_segment_pair(2000, 2);
    let near_max: u32 = u32::MAX - 10;
    let live_gen = live_generation(&universe, supplier_seg, 0);

    let seg_arc = universe.segment(supplier_seg).unwrap();
    let mut seg = seg_arc.lock().unwrap();
    seg.port_state_mut()
        .enqueue_effect(near_max, withdraw_effect(supplier_seg, 0, live_gen, 5, 1));
    seg.reset_per_tick_drain_counters();
    seg.apply_due_port_effects(5); // post-wrap drain; near_max is serially BEFORE 5
}
