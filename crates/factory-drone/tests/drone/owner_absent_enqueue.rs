//! Owner-absent partial-mirror wire ingress.
//!
//! [`SpatialSim::enqueue_flight_events`] is the client/mirror per-flight
//! wire-ingress for drone flights. When the flight's OWNER segment
//! (`flight.src.segment`) is absent on a partially-subscribed mirror, the
//! owner-absent branch skips only OWNER-RESIDENT work (the trip-energy
//! `PowerBufferDrain` enqueue + the `Dispatch`/`Return` spatial scheduler
//! events, all guarded by owner-segment presence) and FALLS THROUGH to the
//! per-target held-segment
//! effects (the demander `Deposit` / supplier `Withdraw`). These two tests pin
//! that fall-through for each direction whose held endpoint is the NON-owner:
//!
//! * **6a** demander-only × PUSH — owner=src=supplier ABSENT, demander=dst
//!   HELD: the held demander `Deposit` enqueues + applies.
//! * **6b** supplier-only × PULL — owner=src=demander ABSENT, supplier=dst
//!   HELD: the held supplier `Withdraw` enqueues + applies.
//!
//! Both build a scheduler-off client mirror, so the owner-side skip leaving
//! `owner_station_generation == None` is never `.expect()`-unwrapped: the
//! tests completing under `--features sanity-check` without panicking is
//! itself the proof the skip is clean.

use factory_core::logistics::SlotLimitConfig;
use factory_core::port::{SlotBankConfig, SlotConfig};
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::{SlotBankSpec, Universe};
use factory_drone::{FlightDirection, FlightInfo, SpatialSim, WithdrawBounceSweep};
use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, SlotLimitConfigId, Ticks, TransportMode,
};

/// Reads a station's scheduled `wake_at_tick` off the spatial station index
/// (`TICK_NEVER` = no scheduled wake).
fn demander_wake_at_tick(spatial: &SpatialSim, seg: SegmentId, station: SlotBankId) -> Ticks {
    spatial
        .segment_spatial(seg)
        .expect("segment spatial")
        .lock()
        .expect("spatial lock")
        .station_index()
        .wake_at_tick(station)
}

/// Held item type, used consistently for the held station's slot config and
/// the flight's `item_type`.
const ITEM: factory_types::ItemType = 1;

/// Reads slot-0 `item_count` for a station on `seg_id` (copy of the read
/// pattern in `station_slot_aba.rs::station_item_count` — test modules can't
/// cross-import sibling helpers).
fn station_item_count(universe: &Universe, seg_id: SegmentId, station_id: SlotBankId) -> u16 {
    let seg_arc = universe.segment(seg_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .slot_banks()
        .slot_bank(station_id)
        .map(|s| s.item_count_unchecked(0))
        .unwrap_or(0)
}

/// Builds a scheduler-off mirror universe holding ONLY a demander segment
/// (one demand slot for `ITEM`, capacity 50). Mirrors the construction in
/// `pipeline.rs::add_demander_segment` (inlined — sibling test modules can't
/// import it). Returns the universe, the mirror sim, the demander segment id,
/// and the drone network the demander is attached to.
fn build_demander_only_mirror() -> (Universe, SpatialSim, SegmentId, DroneNetworkId) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new_client_mirror_with_pipeline_delay(
        factory_drone::policy::DEFAULT_DRONE_PIPELINE_DELAY,
    );
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let drone_net = spatial.add_drone_network();

    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let demander_seg = spatial.add_segment(&mut universe, world, segment).unwrap();
    let mut batch = SegmentMutationBatch::new();
    batch.add_slot_bank(SlotBankSpec {
        config: SlotBankConfig::new(
            vec![SlotConfig::demand(ITEM, 50).with_min_batch_size(1)],
            SlotLimitConfigId(0),
        ),
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(10, 0),
            network_id: drone_net,
            local_drones: DroneModeConfig::new(0),
            global_drones: DroneModeConfig::default(),
        },
    });
    spatial
        .commit_segment_batch_paired(&mut universe, demander_seg, batch)
        .unwrap()
        .unwrap();
    (universe, spatial, demander_seg, drone_net)
}

/// Builds a scheduler-off mirror universe holding ONLY a supplier segment
/// (one supply slot for `ITEM`, seeded with 200 items). Mirrors the supplier
/// construction in `pipeline.rs::build_pipeline_pair_with_delay` (inlined —
/// sibling test modules can't import it). Returns the universe, the mirror
/// sim, the supplier segment id, and the drone network.
fn build_supplier_only_mirror() -> (Universe, SpatialSim, SegmentId, DroneNetworkId) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new_client_mirror_with_pipeline_delay(
        factory_drone::policy::DEFAULT_DRONE_PIPELINE_DELAY,
    );
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let drone_net = spatial.add_drone_network();

    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let supplier_seg = spatial.add_segment(&mut universe, world, segment).unwrap();
    let mut batch = SegmentMutationBatch::new();
    // push_enabled can be either value here; PULL routes the `Withdraw` to
    // this slot regardless, and the held supplier does not own drones in the
    // owner-absent scenario.
    let pending = batch.add_slot_bank(SlotBankSpec {
        config: SlotBankConfig::new(
            vec![SlotConfig::supply(ITEM, 200, false)],
            SlotLimitConfigId(0),
        ),
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(10, 0),
            network_id: drone_net,
            local_drones: DroneModeConfig::new(0),
            global_drones: DroneModeConfig::default(),
        },
    });
    batch.slot_add_items(pending, SlotId(0), 200);
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
        .unwrap()
        .unwrap();
    (universe, spatial, supplier_seg, drone_net)
}

/// 6a — owner-absent × PUSH: the held demander `Deposit` survives.
///
/// A PUSH flight whose owner (= supplier = `src`) lives on an
/// UNSUBSCRIBED segment (`SegmentId::new(99, 0)`, absent) but whose demander
/// (= `dst`) is HELD must still enqueue + apply the held demander `Deposit`.
/// The owner-side work (trip-energy drain enqueue + Dispatch/Return) is
/// skipped and the demander `Deposit` + `DeliveryCleanup` fall through. Also
/// pins the render registry upsert (`active_flights`) despite the absent
/// owner.
///
/// Completing under `--features sanity-check` without panicking proves the
/// owner-side skip is clean: the owner-absent path leaves
/// `owner_station_generation == None`, and the only consumer (the owner
/// spatial Dispatch/Return block, guarded by `segment_spatial.get(&src)`) is
/// unreachable, so its `.expect("owner segment held implies generation …")`
/// is never hit.
#[test]
fn owner_absent_push_enqueues_held_demander_deposit() {
    let (mut universe, mut spatial, demander_seg, drone_net) = build_demander_only_mirror();

    let dispatch = universe.current_tick() + 1;
    let flight = FlightInfo {
        flight_id: FlightId(7),
        request_id: RequestId::from_segment(demander_seg, 7),
        network_id: drone_net,
        // Owner/supplier on an ABSENT segment (never subscribed).
        src: SlotBankRef::new(SegmentId::new(99, 0), SlotBankId::new(0)),
        // Demander = dst, HELD by this mirror.
        dst: SlotBankRef::new(demander_seg, SlotBankId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM,
        quantity: 7,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost: 100,
        dispatch_tick: dispatch,
        dst_arrival_tick: dispatch + 2,
        return_tick: dispatch + 4,
        // Committed powered-flight stamp naming a buffer on the ABSENT
        // owner segment (#191): the mirror can't dereference it, so the
        // owner-absent path skips the `PowerBufferDrain` enqueue — the
        // new-model analog of the skipped energy reserve.
        power_source: PowerBufferId::new(0),
        power_source_generation: PowerBufferGeneration::ZERO,
    };

    spatial.enqueue_flight_events(&universe, &flight);

    // The render registry is upserted despite the absent owner.
    assert_eq!(
        spatial.active_flights().count(),
        1,
        "render registry upserted on the owner-absent PUSH path",
    );

    // Tick the mirror past the demander's delivery tick. The held demander
    // `Deposit` (substrate) drains at the wave head and lands the cargo.
    while universe.current_tick() <= flight.dst_arrival_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, demander_seg, SlotBankId::new(0)),
        7,
        "held demander Deposit applied (M2 fall-through; pre-fix the owner-absent \
         return dropped it)",
    );
}

/// 6b — owner-absent × PULL: the held supplier `Withdraw` survives.
///
/// A PULL flight whose owner (= demander = `src`) lives on an
/// UNSUBSCRIBED segment (`SegmentId::new(99, 0)`, absent) but whose supplier
/// (= `dst`) is HELD must still enqueue + apply the held supplier `Withdraw`
/// (and take its outgoing reserve). For PULL, `supplier_seg = dst` and the
/// `Withdraw` fires at `dst_arrival_tick` (distance-based pickup — the
/// drone reaches the far supplier before withdrawing). The held `Withdraw`
/// falls through the owner-`else` branch. Also pins the
/// `active_flights` upsert despite the absent owner.
///
/// Completing under `--features sanity-check` without panicking proves the
/// owner-side skip is clean (owner-absent ⇒ `owner_station_generation ==
/// None`, the owner Dispatch/Return block is unreachable, its `.expect()`
/// never fires).
#[test]
fn owner_absent_pull_enqueues_held_supplier_withdraw() {
    let (mut universe, mut spatial, supplier_seg, drone_net) = build_supplier_only_mirror();

    let dispatch = universe.current_tick() + 1;
    let flight = FlightInfo {
        flight_id: FlightId(8),
        request_id: RequestId::from_segment(supplier_seg, 8),
        network_id: drone_net,
        // Owner/demander on an ABSENT segment (never subscribed).
        src: SlotBankRef::new(SegmentId::new(99, 0), SlotBankId::new(0)),
        // Supplier = dst, HELD by this mirror.
        dst: SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        direction: FlightDirection::Pull,
        transport_mode: TransportMode::Local,
        item_type: ITEM,
        quantity: 7,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost: 100,
        dispatch_tick: dispatch,
        dst_arrival_tick: dispatch + 2,
        return_tick: dispatch + 4,
        // Committed powered-flight stamp on the ABSENT owner segment
        // (#191) — the drain enqueue is skipped there (see 6a).
        power_source: PowerBufferId::new(0),
        power_source_generation: PowerBufferGeneration::ZERO,
    };

    spatial.enqueue_flight_events(&universe, &flight);

    // The render registry is upserted despite the absent owner.
    assert_eq!(
        spatial.active_flights().count(),
        1,
        "render registry upserted on the owner-absent PULL path",
    );

    // Tick the mirror past `dst_arrival_tick` — the PULL pickup tick (the drone
    // flies to the far supplier, then withdraws). The held
    // supplier `Withdraw` (substrate) drains at the wave head and debits the
    // supply slot.
    while universe.current_tick() <= flight.dst_arrival_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, supplier_seg, SlotBankId::new(0)),
        193,
        "held supplier Withdraw applied at dst_arrival_tick (200 - 7; M2 fall-through; \
         pre-fix the owner-absent return dropped it)",
    );
}

/// Partial-mirror sweep: a mirror holding the DEMANDER receives a
/// `WithdrawBounceSweep` and removes the paired pending `PortDeposit` before it
/// fires, so no phantom cargo lands. A PUSH flight (owner = supplier ABSENT,
/// demander HELD) enqueues the held demander deposit; the sweep (the server's
/// broadcast that the supplier withdraw bounced) cancels it.
#[test]
fn demander_mirror_applies_withdraw_bounce_sweep() {
    let (mut universe, mut spatial, demander_seg, drone_net) = build_demander_only_mirror();

    let dispatch = universe.current_tick() + 1;
    let flight = FlightInfo {
        flight_id: FlightId(9),
        request_id: RequestId::from_segment(demander_seg, 9),
        network_id: drone_net,
        // Owner/supplier on an ABSENT segment.
        src: SlotBankRef::new(SegmentId::new(99, 0), SlotBankId::new(0)),
        dst: SlotBankRef::new(demander_seg, SlotBankId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM,
        quantity: 7,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost: 100,
        dispatch_tick: dispatch,
        dst_arrival_tick: dispatch + 2,
        return_tick: dispatch + 4,
        // Committed powered-flight stamp on the ABSENT owner segment
        // (#191) — the drain enqueue is skipped there (see 6a).
        power_source: PowerBufferId::new(0),
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    spatial.enqueue_flight_events(&universe, &flight);

    // Apply the server's withdraw-bounce sweep (the supplier withdraw bounced):
    // remove the paired pending deposit on the held demander.
    spatial.apply_withdraw_bounce_sweep(
        &universe,
        &WithdrawBounceSweep {
            correlation: flight.request_id,
            demander_seg,
            demander_station: SlotBankId::new(0),
            deliver_tick: flight.dst_arrival_tick,
        },
    );

    // The sweep also SCHEDULES the demander's re-request wake at the delivery
    // tick — the swept deposit removed the demander's only wake, so without this
    // a PUSH demander silently stalls. The mirror runs no demand-gen, so the
    // scheduled wake is observable directly (and would be `TICK_NEVER` without
    // the fix).
    assert_eq!(
        demander_wake_at_tick(&spatial, demander_seg, SlotBankId::new(0)),
        flight.dst_arrival_tick,
        "withdraw-bounce sweep must schedule the demander's re-request wake at the delivery tick",
    );

    // Tick past the would-be delivery: the deposit was swept, so the demander
    // never receives the 7 phantom items (without the sweep it would land 7).
    while universe.current_tick() <= flight.dst_arrival_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, demander_seg, SlotBankId::new(0)),
        0,
        "paired deposit swept on the demander mirror — no phantom landed",
    );
}

/// Partial-mirror sweep no-op: a mirror that does NOT hold the
/// demander segment never enqueued the paired deposit, so applying the
/// `WithdrawBounceSweep` is a clean no-op (the early `segment_arc` miss), not a
/// panic. Exercised on a supplier-only mirror against an absent demander.
#[test]
fn supplier_only_mirror_withdraw_bounce_sweep_noops() {
    let (universe, spatial, _supplier_seg, _drone_net) = build_supplier_only_mirror();

    // The demander segment is NOT held here — the sweep must early-return.
    spatial.apply_withdraw_bounce_sweep(
        &universe,
        &WithdrawBounceSweep {
            correlation: RequestId::from_segment(SegmentId::new(42, 0), 1),
            demander_seg: SegmentId::new(42, 0),
            demander_station: SlotBankId::new(0),
            deliver_tick: 10,
        },
    );
    // Reaching here without a panic is the assertion (the unheld-segment branch
    // returns cleanly).
}
