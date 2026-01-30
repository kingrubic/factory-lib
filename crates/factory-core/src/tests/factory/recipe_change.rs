use crate::logistics::ConnectionBufferArrays;
use crate::production::{BufferParams, FactoryArrays, FactoryConfig, Recipe};
use factory_types::{ItemBatch, ItemType, PowerRole};

const INPUT_TYPE: ItemType = 1;
const OUTPUT_TYPE: ItemType = 2;

#[test]
fn mid_cycle_resets_progress_on_recipe_change() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = FactoryConfig {
        recipe: Some(Recipe::new(
            vec![ItemBatch {
                item_type: INPUT_TYPE,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: OUTPUT_TYPE,
                quantity: 1,
            }],
        )),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
    };

    // Allocate buffers manually (matching the original test's create_factory helper)
    let factory_id = factory_arrays.add_from_config(config.clone(), 100);
    let input_buf = buffers.allocate_input_item(buffer_params.item_limit, Some(vec![INPUT_TYPE]));
    let output_buf = buffers.allocate_output_item(
        buffer_params.item_limit,
        buffer_params.output_stack_size,
        Some(vec![OUTPUT_TYPE]),
    );
    factory_arrays.set_input_buffer_ids(factory_id, vec![input_buf]);
    factory_arrays.set_output_buffer_ids(factory_id, vec![output_buf]);

    // Simulate mid-cycle by setting remaining ticks
    factory_arrays.set_remaining_ticks_in_cycle(factory_id, 50);

    // Change recipe
    let result = factory_arrays
        .change_recipe(factory_id, config, 100, &mut buffers, buffer_params)
        .unwrap();

    assert!(result.displaced_inputs.is_empty());

    // Verify cycle was reset
    assert_eq!(factory_arrays.remaining_ticks_in_cycle(factory_id), 0);
}
