use crate::logistics::ConnectionBufferArrays;
use crate::logistics::config::SlotLimitConfig;
use crate::production::{FactoryArrays, Recipe};
use factory_types::{ItemBatch, ItemType, PowerRole, SlotLimitConfigId};

const INPUT_TYPE: ItemType = 1;
const OUTPUT_TYPE: ItemType = 2;
const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

#[test]
fn mid_cycle_resets_progress_on_recipe_change() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let slot_limit = SlotLimitConfig::unlimited();

    let recipe = Recipe::new(
        vec![ItemBatch {
            item_type: INPUT_TYPE,
            quantity: 1,
        }],
        vec![ItemBatch {
            item_type: OUTPUT_TYPE,
            quantity: 1,
        }],
    );

    let config = crate::production::FactoryConfig {
        recipe: Some(recipe.clone()),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
    };

    // Allocate buffers manually
    let factory_id = factory_arrays.add_from_config(config, 100, TEST_CONFIG_ID);
    let input_buf =
        buffers.allocate_input_item(TEST_CONFIG_ID, &slot_limit, Some(vec![INPUT_TYPE]));
    let output_buf =
        buffers.allocate_output_item(TEST_CONFIG_ID, &slot_limit, None, Some(vec![OUTPUT_TYPE]));
    factory_arrays.set_input_buffer_ids(factory_id, vec![input_buf]);
    factory_arrays.set_output_buffer_ids(factory_id, vec![output_buf]);

    // Simulate mid-cycle by setting remaining ticks
    factory_arrays.set_remaining_ticks_in_cycle(factory_id, 50);

    // Set same recipe (same buffers, same types)
    let result = factory_arrays
        .set_recipe(factory_id, recipe, 100, &mut buffers, 0)
        .unwrap();

    assert!(result.displaced_inputs.is_empty());

    // Verify cycle was reset
    assert_eq!(factory_arrays.remaining_ticks_in_cycle(factory_id), 0);
}
