//! Tests that station power buffer charging registers as demand on the power network.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::{ConnectionBufferArrays, RouterArrays, SlotLimitConfig, Storage};
use factory_core::power::POWER_SCALE;
use factory_core::production::FactoryArrays;
use factory_core::world::segment::Segment;
use factory_core::world::{StationSpec, World};
use factory_types::{Coordinates, DroneNetworkId, ItemType, SegmentId, SlotLimitConfigId};

const ITEM_A: ItemType = 1;

/// Station buffer charging should count as demand on the power network,
/// reducing satisfaction when production is insufficient.
///
/// Setup:
/// - 100W passive generator
/// - Station with capacity 1000 (charge rate = 100W)
/// - No factories (only station demand)
///
/// Expected:
/// - After first tick: station reports 100W online → satisfaction = 100% (100 prod / 100 cons)
/// - Buffer fills over 10 ticks, then station goes offline → satisfaction recovers
#[test]
fn station_charging_counts_as_demand() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = world.add_power_node();
    let network_id = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, power_node).unwrap();

    let _drone_network = world.add_drone_network();

    let mut segment = Segment::with_id(
        SegmentId::new(0, 0),
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(100, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );

    let station_config = StationConfig::new(
        vec![StationSlotConfig::supply(ITEM_A, 100, false)],
        SlotLimitConfigId(0),
    )
    .with_drones(1)
    .with_energy_buffer_capacity(1000);
    let mut mutation = segment.begin_mutation();
    mutation.add_station(StationSpec {
        config: station_config,
        coordinates: Coordinates::new(0, 0),
        network_id: DroneNetworkId(0),
        power_network_id: Some(network_id),
    });
    mutation.commit(world.slot_limit_registry()).unwrap();

    world.add_segment(segment).unwrap();

    // Tick 1: satisfaction calculated (no consumption yet → 100%),
    //         station buffer charges and reports 100W online.
    world.run();
    assert_eq!(
        world.power_satisfaction(network_id),
        POWER_SCALE,
        "first tick: no consumption reported yet"
    );

    // Tick 2: satisfaction recalculated with 100W station consumption.
    // 100W production / 100W consumption = 100%.
    world.run();
    let satisfaction = world.power_satisfaction(network_id);
    assert_eq!(
        satisfaction, POWER_SCALE,
        "100W prod / 100W station demand = 100%"
    );

    // Fill the buffer completely (charge rate = 100/tick, capacity = 1000 → 10 ticks from start).
    // We've already done 2 ticks, need 8 more.
    for _ in 0..8 {
        world.run();
    }

    // Buffer should be full. Station reports offline after this tick.
    // One more tick for the offline report to take effect on satisfaction.
    world.run();
    world.run();
    let satisfaction = world.power_satisfaction(network_id);
    assert_eq!(satisfaction, POWER_SCALE, "no demand when buffer full");
}

/// When station demand plus factory demand exceeds production,
/// the network should enter brownout.
///
/// Setup:
/// - 100W passive generator
/// - Station with capacity 10000 (charge rate = 1000W)
///
/// Expected:
/// - After station goes online: 100W prod / 1000W cons → ~10% satisfaction
#[test]
fn station_demand_causes_brownout() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = world.add_power_node();
    let network_id = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, power_node).unwrap();

    let _drone_network = world.add_drone_network();

    let mut segment = Segment::with_id(
        SegmentId::new(0, 0),
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(100, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );

    let station_config = StationConfig::new(
        vec![StationSlotConfig::supply(ITEM_A, 100, false)],
        SlotLimitConfigId(0),
    )
    .with_drones(1)
    .with_energy_buffer_capacity(10000)
    .with_charge_rate(1000);
    let mut mutation = segment.begin_mutation();
    mutation.add_station(StationSpec {
        config: station_config,
        coordinates: Coordinates::new(0, 0),
        network_id: DroneNetworkId(0),
        power_network_id: Some(network_id),
    });
    mutation.commit(world.slot_limit_registry()).unwrap();

    world.add_segment(segment).unwrap();

    // Tick 1: station charges, reports 1000W online
    world.run();
    // Tick 2: satisfaction recalculated with 1000W consumption
    world.run();

    let satisfaction = world.power_satisfaction(network_id);
    // 100W production / 1000W consumption = 10.24% → floor to 102 (out of 1024)
    assert!(
        satisfaction < POWER_SCALE,
        "should be in brownout, got {satisfaction}"
    );
    let expected = (100 * POWER_SCALE) / 1000; // 102
    assert_eq!(satisfaction, expected);
}

/// Removing a segment with an online station buffer should clean up
/// phantom demand from the power network.
#[test]
fn remove_segment_cleans_up_station_demand() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = world.add_power_node();
    let network_id = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, power_node).unwrap();

    let _drone_network = world.add_drone_network();

    let mut segment = Segment::with_id(
        SegmentId::new(0, 0),
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(100, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );

    let station_config = StationConfig::new(
        vec![StationSlotConfig::supply(ITEM_A, 100, false)],
        SlotLimitConfigId(0),
    )
    .with_drones(1)
    .with_energy_buffer_capacity(10000)
    .with_charge_rate(1000);
    let mut mutation = segment.begin_mutation();
    mutation.add_station(StationSpec {
        config: station_config,
        coordinates: Coordinates::new(0, 0),
        network_id: DroneNetworkId(0),
        power_network_id: Some(network_id),
    });
    mutation.commit(world.slot_limit_registry()).unwrap();

    let segment_id = world.add_segment(segment).unwrap();

    // Run a couple ticks so station goes online
    world.run();
    world.run();
    let satisfaction = world.power_satisfaction(network_id);
    assert!(satisfaction < POWER_SCALE, "should be in brownout");

    // Remove the segment
    world.remove_segment(segment_id);

    // Run another tick to recalculate satisfaction
    world.run();
    let satisfaction = world.power_satisfaction(network_id);
    // No consumers → satisfaction should not be brownout
    // With no consumption and some production, satisfaction = 100%
    assert_eq!(satisfaction, POWER_SCALE, "demand should be cleaned up");
}
