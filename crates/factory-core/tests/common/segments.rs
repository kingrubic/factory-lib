//! Shared segment builders for integration tests.
//!
//! Common segment configurations used across test files. The 4
//! `build_drone_*` segment builders + the `DRONE_HELPER_*` constants
//! that used to live here relocated to
//! `crates/factory-spatial/tests/common/mod.rs` as part of GH #112
//! Commit B — after that commit, the only callers were the drone-aware
//! tests that themselves relocated to `factory-spatial/tests/` in
//! Commit A.

use factory_core::logistics::{SlotLimitConfig, SlotLimitConfigRegistry};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::segment::Segment;
use factory_types::{ItemType, Power, PowerNodeRef, SlotLimitConfigId, WorldId};

/// Builds a production chain segment with two sources feeding two processors.
///
/// Layout:
/// - Factory 0 (Source A): 2 outputs -> C1 input 0, C2 input 0
/// - Factory 1 (Source B): 2 outputs -> C1 input 1, C2 input 1
/// - Factory 2 (Processor C1): 2 inputs -> 1 output -> Storage
/// - Factory 3 (Processor C2): 2 inputs -> 1 output -> Storage
/// - Storage 0: Collects output from both processors
#[allow(clippy::too_many_arguments)]
pub fn build_dual_source_dual_processor_segment(
    item_a: ItemType,
    item_b: ItemType,
    item_c: ItemType,
    cycle_ticks: u16,
    power: Power,
    power_node_id: PowerNodeRef,
    cfg: SlotLimitConfigId,
    universe: &Universe,
    world: WorldId,
) -> Segment {
    SegmentBuilder::new()
        // Factory 0: Source A (outputs to C1 and C2)
        .factory(
            FactoryBuilder::source(item_a, 2, cycle_ticks)
                .with_output_connections(2)
                .with_power_consumer(power_node_id, power),
        )
        // Factory 1: Source B (outputs to C1 and C2)
        .factory(
            FactoryBuilder::source(item_b, 2, cycle_ticks)
                .with_output_connections(2)
                .with_power_consumer(power_node_id, power),
        )
        // Factory 2: Processor C1 (A + B -> C)
        .factory(
            FactoryBuilder::processor(
                vec![(item_a, 1), (item_b, 1)],
                vec![(item_c, 1)],
                cycle_ticks,
            )
            .with_power_consumer(power_node_id, power),
        )
        // Factory 3: Processor C2 (A + B -> C)
        .factory(
            FactoryBuilder::processor(
                vec![(item_a, 1), (item_b, 1)],
                vec![(item_c, 1)],
                cycle_ticks,
            )
            .with_power_consumer(power_node_id, power),
        )
        // Storage for output
        .storage(1000, cfg)
        // Connections: Source A -> C1, C2
        .connect_factories(0, 0, 2, 0) // A out 0 -> C1 in 0
        .connect_factories(0, 1, 3, 0) // A out 1 -> C2 in 0
        // Connections: Source B -> C1, C2
        .connect_factories(1, 0, 2, 1) // B out 0 -> C1 in 1
        .connect_factories(1, 1, 3, 1) // B out 1 -> C2 in 1
        // Connections: Processors -> Storage
        .connect_factory_to_storage(2, 0)
        .connect_factory_to_storage(3, 0)
        .build_for_world(universe, world)
}

/// Test-local registry helper that populates entries up to `max_id`.
pub fn build_test_slot_limit_registry(max_id: SlotLimitConfigId) -> SlotLimitConfigRegistry {
    let mut registry = SlotLimitConfigRegistry::new();
    for _ in 0..=max_id.0 {
        registry.add(SlotLimitConfig::unlimited());
    }
    registry
}
