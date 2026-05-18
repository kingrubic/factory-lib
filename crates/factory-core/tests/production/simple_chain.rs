//! Integration test for a simple factory configuration.
//!
//! Tests a production chain where:
//! - Two source factories (A and B) produce different items
//! - Two processor factories (C1 and C2) combine A and B to produce C
//! - A storage container collects all produced C items
//!
//! All factories are powered by a passive generator.

use super::super::common::{
    ITEM_A, ITEM_B, ITEM_C, add_power_network_in, build_dual_source_dual_processor_segment,
    run_checked,
};
use factory_core::logistics::SlotLimitConfig;
use factory_core::power::POWER_SCALE;
use factory_core::world::Universe;
use factory_spatial::SpatialSim;
use factory_types::{StorageId, StorageRef};

// Factory timing
const CYCLE_TICKS: u16 = 5;
const ENERGY_PER_TICK: u64 = 100;

#[test]
fn production_chain_produces_items() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());

    // Create a power node (4 factories at 100 energy each = 400 J/tick)
    let (power_node_id, network_id) =
        add_power_network_in(&mut universe, world, ENERGY_PER_TICK * 4);
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build and add segment
    let segment = build_dual_source_dual_processor_segment(
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        power_node_id,
        cfg,
        &universe,
        world,
    );
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run for 100 ticks
    run_checked(&mut universe, &mut spatial, segment_id, 100);

    // Verify power satisfaction
    assert_eq!(
        universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0),
        POWER_SCALE,
        "Power network should have 100% satisfaction"
    );

    // Verify storage has accumulated C items
    let storage_items = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    // With 5-tick cycles and 2 processors sharing single A and B streams (each
    // source produces 1 unit / 5 ticks), C production is bottlenecked by source
    // throughput at 1 C / 5 ticks. Measured value is exactly 18 over 100 ticks
    // (pipeline fill ≈ 10 ticks, then 18 cycles complete). Pinning the exact
    // count makes throughput regressions visible — including the silent kind
    // where a refactor drops one tick per cycle.
    assert_eq!(
        storage_items, 18,
        "Storage should hold exactly 18 C items after 100 ticks, got {}",
        storage_items
    );
}
