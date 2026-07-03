//! Tests for station management through the Universe API.
//!
//! Verifies that `station_coords` and station query methods work
//! correctly through the Universe-level wrappers. Stations are
//! constructed at fixed coordinates and never move, so there is no
//! `set_station_coords` API — the `SlotBankSpec` seed's `coordinates` is the only
//! place a station's location is set.

use factory_core::logistics::SlotLimitConfig;
use factory_core::port::{SlotBankConfig, SlotConfig};
use factory_core::world::Universe;
use factory_core::world::mutation::{SegmentMutationBatch, SlotBankSpec};
use factory_drone::SpatialSim;
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{DroneNetworkId, ItemType, SlotBankRef, SlotLimitConfigId, WorldId};

const ITEM_A: ItemType = 1;

fn setup_world_with_drone_network() -> (Universe, SpatialSim, WorldId) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    spatial.add_drone_network();
    universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    (universe, spatial, world)
}

fn supply_station(item: ItemType, coords: GlobalPosition) -> SlotBankSpec {
    SlotBankSpec {
        config: SlotBankConfig::new(
            vec![SlotConfig::supply(item, 100, true)],
            SlotLimitConfigId(0),
        ),
        seed: factory_spatial::TransportSeed {
            coordinates: coords,
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        },
    }
}

// =========================================================================
// station_coords
// =========================================================================

/// `station_coords` reads back the coordinates set at construction time
/// via the `SlotBankSpec` seed's `coordinates`.
#[test]
fn station_coords_returns_construction_position() {
    let (mut universe, mut spatial, world) = setup_world_with_drone_network();

    let segment = factory_core::world::Segment::with_id(
        factory_types::SegmentId::new(0, 0),
        vec![],
        factory_core::production::FactoryArrays::new(),
        factory_core::logistics::RouterArrays::new(),
        vec![],
        factory_core::logistics::ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Add station at (10, 20)
    let mut batch = SegmentMutationBatch::new();
    batch.add_slot_bank(supply_station(ITEM_A, GlobalPosition::at_origin(10, 20)));
    let result = spatial
        .commit_segment_batch_paired(&mut universe, segment_id, batch)
        .unwrap()
        .unwrap();

    let station_local = result
        .added_slot_banks
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    let station_ref = SlotBankRef::new(segment_id, station_local);

    let coords = spatial.station_coords(&universe, station_ref).unwrap();
    assert_eq!(coords, GlobalPosition::at_origin(10, 20));
}
