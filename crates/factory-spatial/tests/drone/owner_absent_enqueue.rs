//! GH #164 mechanism **M2**: owner-absent partial-mirror wire ingress.
//!
//! [`SpatialSim::enqueue_flight_events`] is the client/mirror per-flight
//! wire-ingress for drone flights. Before the #164 fix, when the flight's
//! OWNER segment (`flight.src.segment`) was absent on a partially-subscribed
//! mirror, the owner-`else` arm did a wholesale `return`, dropping the
//! HELD-segment effects (the demander `Deposit` / supplier `Withdraw`) too.
//!
//! The M2 fix makes the owner-absent branch skip only OWNER-RESIDENT work
//! (the energy reserve + the `Dispatch`/`Return` spatial scheduler events,
//! both guarded by owner-segment presence) and FALL THROUGH to the
//! per-target held-segment effects. These two tests pin that fall-through
//! for each direction whose held endpoint is the NON-owner:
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

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::{StationSpec, Universe};
use factory_spatial::SpatialSim;
use factory_spatial_types::{
    DroneModeConfig, FlightDirection, FlightInfo, GlobalPosition, WorldCoords,
};
use factory_types::{
    DroneNetworkId, FlightId, RequestId, SegmentId, SlotLimitConfigId, StationId, StationRef,
    StationSlotId, TransportMode,
};

/// Held item type, used consistently for the held station's slot config and
/// the flight's `item_type`.
const ITEM: factory_types::ItemType = 1;

/// Reads slot-0 `item_count` for a station on `seg_id` (copy of the read
/// pattern in `station_slot_aba.rs::station_item_count` — test modules can't
/// cross-import sibling helpers).
fn station_item_count(universe: &Universe, seg_id: SegmentId, station_id: StationId) -> u16 {
    let seg_arc = universe.segment(seg_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .station_slots(station_id)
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
        factory_spatial::policy::DEFAULT_DRONE_PIPELINE_DELAY,
    );
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (_node, net) = crate::common::add_power_network_in(&mut universe, world, 50_000);
    let drone_net = spatial.add_drone_network();

    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let demander_seg = spatial.add_segment(&mut universe, world, segment).unwrap();
    let mut batch = SegmentMutationBatch::new();
    batch.add_station(StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::demand(ITEM, 50).with_min_batch_size(1)],
            SlotLimitConfigId(0),
        )
        .with_energy_buffer_capacity(10_000)
        .with_charge_rate(1000),
        coordinates: GlobalPosition::at_origin(10, 0),
        network_id: drone_net,
        power_network_id: Some(net.local),
        local_drones: DroneModeConfig::new(0),
        global_drones: DroneModeConfig::default(),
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
        factory_spatial::policy::DEFAULT_DRONE_PIPELINE_DELAY,
    );
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (_node, net) = crate::common::add_power_network_in(&mut universe, world, 50_000);
    let drone_net = spatial.add_drone_network();

    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let supplier_seg = spatial.add_segment(&mut universe, world, segment).unwrap();
    let mut batch = SegmentMutationBatch::new();
    // push_enabled can be either value here; PULL routes the `Withdraw` to
    // this slot regardless, and the held supplier does not own drones in the
    // owner-absent scenario.
    let pending = batch.add_station(StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::supply(ITEM, 200, false)],
            SlotLimitConfigId(0),
        )
        .with_energy_buffer_capacity(10_000)
        .with_charge_rate(1000),
        coordinates: GlobalPosition::at_origin(10, 0),
        network_id: drone_net,
        power_network_id: Some(net.local),
        local_drones: DroneModeConfig::new(0),
        global_drones: DroneModeConfig::default(),
    });
    batch.station_slot_add_items(pending, StationSlotId(0), 200);
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
        .unwrap()
        .unwrap();
    (universe, spatial, supplier_seg, drone_net)
}

/// 6a — owner-absent × PUSH: the held demander `Deposit` survives.
///
/// GH #164 / M2. A PUSH flight whose owner (= supplier = `src`) lives on an
/// UNSUBSCRIBED segment (`SegmentId::new(99, 0)`, absent) but whose demander
/// (= `dst`) is HELD must still enqueue + apply the held demander `Deposit`.
/// Pre-fix the owner-`else` wholesale `return` dropped it; post-fix the
/// owner-side work (energy reserve + Dispatch/Return) is skipped and the
/// demander `Deposit` + `DeliveryCleanup` fall through. Also pins the render
/// registry upsert (`active_flights`) despite the absent owner.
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
        src: StationRef::new(SegmentId::new(99, 0), StationId::new(0)),
        // Demander = dst, HELD by this mirror.
        dst: StationRef::new(demander_seg, StationId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM,
        quantity: 7,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost: 100,
        dispatch_tick: dispatch,
        dst_arrival_tick: dispatch + 2,
        return_tick: dispatch + 4,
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
        station_item_count(&universe, demander_seg, StationId::new(0)),
        7,
        "held demander Deposit applied (M2 fall-through; pre-fix the owner-absent \
         return dropped it)",
    );
}

/// 6b — owner-absent × PULL: the held supplier `Withdraw` survives.
///
/// GH #164 / M2. A PULL flight whose owner (= demander = `src`) lives on an
/// UNSUBSCRIBED segment (`SegmentId::new(99, 0)`, absent) but whose supplier
/// (= `dst`) is HELD must still enqueue + apply the held supplier `Withdraw`
/// (and take its outgoing reserve). For PULL, `supplier_seg = dst` and the
/// `Withdraw` fires at `dispatch_tick`. Pre-fix the owner-`else` wholesale
/// `return` dropped it; post-fix it falls through. Also pins the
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
        src: StationRef::new(SegmentId::new(99, 0), StationId::new(0)),
        // Supplier = dst, HELD by this mirror.
        dst: StationRef::new(supplier_seg, StationId::new(0)),
        direction: FlightDirection::Pull,
        transport_mode: TransportMode::Local,
        item_type: ITEM,
        quantity: 7,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost: 100,
        dispatch_tick: dispatch,
        dst_arrival_tick: dispatch + 2,
        return_tick: dispatch + 4,
    };

    spatial.enqueue_flight_events(&universe, &flight);

    // The render registry is upserted despite the absent owner.
    assert_eq!(
        spatial.active_flights().count(),
        1,
        "render registry upserted on the owner-absent PULL path",
    );

    // Tick the mirror past `dispatch_tick`. The held supplier `Withdraw`
    // (substrate) drains at the wave head and debits the supply slot.
    while universe.current_tick() <= flight.dispatch_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, supplier_seg, StationId::new(0)),
        193,
        "held supplier Withdraw applied at dispatch_tick (200 - 7; M2 fall-through; \
         pre-fix the owner-absent return dropped it)",
    );
}
