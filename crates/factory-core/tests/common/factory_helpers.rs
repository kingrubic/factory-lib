//! Factory creation helpers for integration tests.
//!
//! These provide convenient factory configurations commonly used in tests.
//! For unit tests in source files, use `factory_core::utils::test` instead.

use factory_core::logistics::{BufferedInputConnection, BufferedOutputConnection};
use factory_core::power::{ConstantGeneratorConfig, PowerNetwork, PowerNetworkId};
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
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
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            output_connections: vec![
                BufferedOutputConnection::new(20, 1, None),
                BufferedOutputConnection::new(20, 1, None),
            ],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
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
    arrays.add_factory_with_power(
        FactoryCoreParams {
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
            input_connections: vec![
                BufferedInputConnection::new(20, None),
                BufferedInputConnection::new(20, None),
            ],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
    )
}

/// Creates a power network with sufficient capacity for the specified number of factories.
///
/// Adds 25% headroom to the required energy.
pub fn create_power_network(energy_per_tick: u64, num_factories: usize) -> PowerNetwork {
    let mut network = PowerNetwork::new();
    let required = energy_per_tick * num_factories as u64;
    let with_headroom = required + required / 4; // 25% headroom
    network.add_constant_generator(ConstantGeneratorConfig {
        output_per_tick: with_headroom,
    });
    network
}
