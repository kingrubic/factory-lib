//! Tests that a station's trip-energy power source — a network-attached
//! segment power buffer (GH #191: the `PowerBufferArrays` row linked as
//! the station's `power_source`) — registers its charging as demand on
//! the power network: online while filling, offline once full, and
//! un-reported when the segment is removed.

use factory_core::logistics::{ConnectionBufferArrays, RouterArrays, SlotLimitConfig, Storage};
use factory_core::port::{SlotBankConfig, SlotConfig};
use factory_core::power::POWER_SCALE;
use factory_core::production::FactoryArrays;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::segment::Segment;
use factory_core::world::{SlotBankSpec, Universe};
use factory_drone::SpatialSim;
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, ItemType, PowerBufferGeneration, PowerBufferId, PowerBufferRef,
    PowerNetworkRef, SegmentId, SlotBankId, SlotLimitConfigId,
};

use super::super::common::buffer_charge;

const ITEM_A: ItemType = 1;

/// One supplier station whose linked power-source buffer
/// (`capacity`, `charge_rate`) charges from a 100W passive-generator
/// network. Returns the buffer claim for charge reads.
#[allow(clippy::type_complexity)]
fn setup_station_with_charging_buffer(
    capacity: u32,
    charge_rate: u32,
) -> (
    Universe,
    SpatialSim,
    SegmentId,
    PowerNetworkRef,
    (PowerBufferId, PowerBufferGeneration),
) {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe.network_for_node(power_node).unwrap();
    let generator = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(generator, power_node)
        .unwrap();

    let _drone_network = spatial.add_drone_network();

    let segment = Segment::with_id(
        SegmentId::new(0, 0),
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(100, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let station_config = SlotBankConfig::new(
        vec![SlotConfig::supply(ITEM_A, 100, false)],
        SlotLimitConfigId(0),
    );
    let mut batch = SegmentMutationBatch::new();
    batch.add_slot_bank(SlotBankSpec {
        config: station_config,
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(1),
            global_drones: DroneModeConfig::default(),
        },
    });
    spatial
        .commit_segment_batch_paired(&mut universe, segment_id, batch)
        .unwrap()
        .unwrap();

    // The station's trip-energy backing: a segment power buffer
    // charging from the network, linked as the station's
    // `power_source`.
    let mut buf_batch = SegmentMutationBatch::new();
    buf_batch.add_power_buffer(capacity, charge_rate);
    let cr = spatial
        .commit_segment_batch_paired(&mut universe, segment_id, buf_batch)
        .unwrap()
        .unwrap();
    let (buffer, generation) = cr.added_power_buffers[0].unwrap();
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(
            PowerBufferRef::new(segment_id, buffer),
            generation.raw(),
            power_node,
        )
        .unwrap();
    spatial
        .apply_station_power_source_change(
            &universe,
            segment_id,
            SlotBankId::new(0),
            Some((buffer, generation)),
        )
        .unwrap();

    (
        universe,
        spatial,
        segment_id,
        network_id,
        (buffer, generation),
    )
}

/// Buffer charging should count as demand on the power network,
/// reducing satisfaction when production is insufficient.
///
/// Setup:
/// - 100W passive generator
/// - Linked buffer with capacity 1000, charge rate 100W
/// - No factories (only the buffer's charging demand)
///
/// Expected:
/// - After first tick: buffer reports 100W online → satisfaction = 100% (100 prod / 100 cons)
/// - Buffer fills over 10 ticks, then goes offline → satisfaction recovers
#[test]
fn station_charging_counts_as_demand() {
    let (mut universe, mut spatial, segment_id, network_id, (buffer, _generation)) =
        setup_station_with_charging_buffer(1000, 100);

    // Tick 1: satisfaction calculated (no consumption yet → 100%),
    //         the buffer charges and reports 100W online.
    spatial.tick(&mut universe);
    assert_eq!(
        universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0),
        POWER_SCALE,
        "first tick: no consumption reported yet"
    );

    // Tick 2: satisfaction recalculated with 100W buffer consumption.
    // 100W production / 100W consumption = 100%.
    spatial.tick(&mut universe);
    let satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    assert_eq!(
        satisfaction, POWER_SCALE,
        "100W prod / 100W buffer demand = 100%"
    );

    // Fill the buffer completely (charge rate = 100/tick, capacity = 1000 → 10 ticks from start).
    // We've already done 2 ticks, need 8 more.
    for _ in 0..8 {
        spatial.tick(&mut universe);
    }

    // Buffer should be full. It reports offline after this tick.
    // One more tick for the offline report to take effect on satisfaction.
    spatial.tick(&mut universe);
    spatial.tick(&mut universe);
    assert_eq!(
        buffer_charge(&universe, segment_id, buffer),
        1000,
        "buffer charged to capacity at full satisfaction"
    );
    let satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    assert_eq!(satisfaction, POWER_SCALE, "no demand when buffer full");
}

/// When buffer-charging demand exceeds production, the network should
/// enter brownout.
///
/// Setup:
/// - 100W passive generator
/// - Linked buffer with capacity 10000, charge rate 1000W
///
/// Expected:
/// - After the buffer goes online: 100W prod / 1000W cons → ~10% satisfaction
#[test]
fn station_demand_causes_brownout() {
    let (mut universe, mut spatial, _segment_id, network_id, _power_source) =
        setup_station_with_charging_buffer(10000, 1000);

    // Tick 1: the buffer charges, reports 1000W online
    spatial.tick(&mut universe);
    // Tick 2: satisfaction recalculated with 1000W consumption
    spatial.tick(&mut universe);

    let satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    // 100W production / 1000W consumption = 10.24% → floor to 102 (out of 1024)
    assert!(
        satisfaction < POWER_SCALE,
        "should be in brownout, got {satisfaction}"
    );
    let expected = (100 * POWER_SCALE) / 1000; // 102
    assert_eq!(satisfaction, expected);
}

/// Removing a segment with an online charging buffer should clean up
/// phantom demand from the power network.
#[test]
fn remove_segment_cleans_up_station_demand() {
    let (mut universe, mut spatial, segment_id, network_id, _power_source) =
        setup_station_with_charging_buffer(10000, 1000);

    // Run a couple ticks so the buffer goes online
    spatial.tick(&mut universe);
    spatial.tick(&mut universe);
    let satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    assert!(satisfaction < POWER_SCALE, "should be in brownout");

    // Remove the segment
    spatial.remove_segment(&mut universe, segment_id);

    // Run another tick to recalculate satisfaction
    spatial.tick(&mut universe);
    let satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    // No consumers → satisfaction should not be brownout
    // With no consumption and some production, satisfaction = 100%
    assert_eq!(satisfaction, POWER_SCALE, "demand should be cleaned up");
}
