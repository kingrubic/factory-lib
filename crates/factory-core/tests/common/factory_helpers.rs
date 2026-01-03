//! Factory creation helpers for integration tests.
//!
//! These provide convenient factory configurations commonly used in tests.
//! For unit tests in source files, use `factory_core::utils::test` instead.

use factory_core::power::{PowerNetwork, PowerNetworkId};
use factory_core::production::factory::FactoryConfig;
use factory_core::production::{FactoryArrays, FactoryId};
use factory_types::{ItemBatch, ItemType, Ticks};

/// Creates a source factory with two outputs (for splitting to two processors).
///
/// Useful for testing production chains where a single source feeds multiple processors.
pub fn source_factory_dual_output(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    energy_per_tick: u64,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            energy_per_tick,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a dual-input processor factory.
///
/// Consumes one item each of two input types per cycle, produces one output item.
pub fn processor_factory_dual_input(
    arrays: &mut FactoryArrays,
    input1_type: ItemType,
    input2_type: ItemType,
    output_type: ItemType,
    cycle_ticks: Ticks,
    energy_per_tick: u64,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![
                ItemBatch {
                    item_type: input1_type,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: input2_type,
                    quantity: 1,
                },
            ],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: 1,
            }],
            energy_per_tick,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a power network with sufficient capacity for the specified number of factories.
///
/// Adds 25% headroom to the required energy.
pub fn create_power_network(energy_per_tick: u64, num_factories: usize) -> PowerNetwork {
    let mut network = PowerNetwork::new();
    let required = energy_per_tick * num_factories as u64;
    let with_headroom = required + required / 4; // 25% headroom
    network.add_constant_generator(with_headroom);
    network
}

/// Creates a fuel generator factory that consumes fuel and produces power.
///
/// A fuel generator:
/// - Consumes `quantity` items of `fuel_type` per cycle
/// - Produces `power_output` power units per tick for the network
/// - Does NOT consume power itself (energy_per_tick = 0)
/// - Has NO item outputs (just produces power)
pub fn fuel_generator(
    arrays: &mut FactoryArrays,
    fuel_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    power_output: u64,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![ItemBatch {
                item_type: fuel_type,
                quantity,
            }],
            output_products: vec![], // No item outputs - just power
            energy_per_tick: 0,      // Doesn't consume power
            network_id: Some(network_id),
            power_output_per_tick: Some(power_output),
        },
        cycle_ticks,
    )
}
