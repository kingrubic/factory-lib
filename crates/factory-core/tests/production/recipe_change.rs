//! Tests for the factory recipe change API.
//!
//! These tests verify that changing a factory's recipe at runtime correctly:
//! - Displaces items from buffers that change type
//! - Preserves items in buffers that keep the same type
//! - Adds/removes buffers when input/output counts change
//! - Resets factory cycle state

use factory_core::logistics::buffer::ConnectionBufferArrays;
use factory_core::production::{
    BufferParams, FactoryArrays, FactoryConfig, Recipe, RecipeChangeError,
};
use factory_types::{FactoryId, ItemBatch, ItemType, PowerRole, Ticks};

// Item type constants
const IRON: ItemType = 1;
const COPPER: ItemType = 2;
const COAL: ItemType = 3;
const PLATE: ItemType = 4;
const WIRE: ItemType = 5;
const STEEL: ItemType = 6;

fn make_config(inputs: &[(ItemType, u32)], outputs: &[(ItemType, u32)]) -> FactoryConfig {
    FactoryConfig {
        recipe: Some(Recipe::new(
            inputs
                .iter()
                .map(|&(item_type, quantity)| ItemBatch {
                    item_type,
                    quantity,
                })
                .collect(),
            outputs
                .iter()
                .map(|&(item_type, quantity)| ItemBatch {
                    item_type,
                    quantity,
                })
                .collect(),
        )),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
    }
}

/// Creates a factory with the given config, allocating input and output buffers.
fn create_factory(
    factory_arrays: &mut FactoryArrays,
    buffers: &mut ConnectionBufferArrays,
    config: FactoryConfig,
    ticks_per_cycle: Ticks,
    buffer_params: BufferParams,
) -> FactoryId {
    let input_ids: Vec<_> = config
        .input_requirements()
        .iter()
        .map(|req| buffers.allocate_input_item(buffer_params.item_limit, Some(vec![req.item_type])))
        .collect();

    let output_ids: Vec<_> = config
        .output_products()
        .iter()
        .map(|prod| {
            buffers.allocate_output_item(
                buffer_params.item_limit,
                buffer_params.output_stack_size,
                Some(vec![prod.item_type]),
            )
        })
        .collect();

    let factory_id = factory_arrays.add_from_config(config, ticks_per_cycle);
    factory_arrays.set_input_buffer_ids(factory_id, input_ids);
    factory_arrays.set_output_buffer_ids(factory_id, output_ids);
    factory_id
}

#[test]
fn same_types_preserves_items() {
    // Recipe: [iron] -> [plate], change to [iron] -> [plate]
    // Items should stay in place
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(
        &mut factory_arrays,
        &mut buffers,
        config.clone(),
        10,
        buffer_params,
    );

    // Add some items to the input buffer
    let input_buffer_id = factory_arrays.input_buffer_ids(factory_id)[0];
    {
        let buf = buffers.get_mut(input_buffer_id).unwrap();
        buf.as_input_item_mut().unwrap().inc_item_count(IRON, 5);
    }

    // Change to same recipe
    let result = factory_arrays
        .change_recipe(factory_id, config, 10, &mut buffers, buffer_params)
        .unwrap();

    // No items displaced
    assert!(result.displaced_inputs.is_empty());
    assert!(result.displaced_outputs.is_empty());
    assert!(result.removed_inputs.is_empty());
    assert!(result.removed_outputs.is_empty());

    // Items still in buffer
    let buf = buffers.get(input_buffer_id).unwrap();
    assert_eq!(buf.as_input_item().unwrap().buffered_item_count(), 5);
}

#[test]
fn type_change_displaces_items() {
    // Recipe: [iron] -> [plate], change to [copper] -> [wire]
    // Iron items should be displaced
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add items to input buffer
    let input_buffer_id = factory_arrays.input_buffer_ids(factory_id)[0];
    {
        let buf = buffers.get_mut(input_buffer_id).unwrap();
        buf.as_input_item_mut().unwrap().inc_item_count(IRON, 5);
    }

    // Add items to output buffer
    let output_buffer_id = factory_arrays.output_buffer_ids(factory_id)[0];
    {
        let buf = buffers.get_mut(output_buffer_id).unwrap();
        buf.as_output_item_mut().unwrap().inc_item_count(PLATE, 3);
    }

    // Change to different recipe
    let new_config = make_config(&[(COPPER, 1)], &[(WIRE, 1)]);
    let result = factory_arrays
        .change_recipe(factory_id, new_config, 10, &mut buffers, buffer_params)
        .unwrap();

    // Iron and plate displaced
    assert_eq!(result.displaced_inputs.len(), 1);
    assert_eq!(result.displaced_inputs[0].item_type, IRON);
    assert_eq!(result.displaced_inputs[0].count, 5);
    assert_eq!(result.displaced_inputs[0].buffer_id, input_buffer_id);

    assert_eq!(result.displaced_outputs.len(), 1);
    assert_eq!(result.displaced_outputs[0].item_type, PLATE);
    assert_eq!(result.displaced_outputs[0].count, 3);
    assert_eq!(result.displaced_outputs[0].buffer_id, output_buffer_id);

    // Buffer IDs unchanged
    assert!(result.removed_inputs.is_empty());
    assert!(result.removed_outputs.is_empty());

    // Buffers now empty with new filter
    let buf = buffers.get(input_buffer_id).unwrap();
    assert_eq!(buf.as_input_item().unwrap().buffered_item_count(), 0);
}

#[test]
fn shrinking_removes_buffers() {
    // Recipe: [iron, coal] -> [steel], change to [copper] -> [wire]
    // Should remove the coal input buffer
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1), (COAL, 1)], &[(STEEL, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add items to both input buffers
    let input_ids: Vec<_> = factory_arrays.input_buffer_ids(factory_id).to_vec();
    {
        let buf = buffers.get_mut(input_ids[0]).unwrap();
        buf.as_input_item_mut().unwrap().inc_item_count(IRON, 5);
    }
    {
        let buf = buffers.get_mut(input_ids[1]).unwrap();
        buf.as_input_item_mut().unwrap().inc_item_count(COAL, 3);
    }

    // Change to recipe with fewer inputs
    let new_config = make_config(&[(COPPER, 1)], &[(WIRE, 1)]);
    let result = factory_arrays
        .change_recipe(factory_id, new_config, 10, &mut buffers, buffer_params)
        .unwrap();

    // Iron displaced (slot 0 changed type), coal displaced (slot 1 removed)
    assert_eq!(result.displaced_inputs.len(), 2);
    assert!(
        result
            .displaced_inputs
            .iter()
            .any(|d| d.item_type == IRON && d.count == 5)
    );
    assert!(
        result
            .displaced_inputs
            .iter()
            .any(|d| d.item_type == COAL && d.count == 3)
    );

    // Coal buffer removed
    assert_eq!(result.removed_inputs.len(), 1);
    assert_eq!(result.removed_inputs[0], input_ids[1]);

    // Factory now has 1 input buffer
    assert_eq!(factory_arrays.input_buffer_ids(factory_id).len(), 1);
}

#[test]
fn expanding_recipe_adds_buffers() {
    // Recipe: [copper] -> [wire], change to [iron, coal] -> [steel]
    // Factories own buffers based on recipe requirements.
    // Recipe expansion allocates new buffers.
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(COPPER, 1)], &[(WIRE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add items to input buffer
    let original_input_id = factory_arrays.input_buffer_ids(factory_id)[0];
    {
        let buf = buffers.get_mut(original_input_id).unwrap();
        buf.as_input_item_mut().unwrap().inc_item_count(COPPER, 5);
    }

    // Change to recipe with more inputs
    let new_config = make_config(&[(IRON, 1), (COAL, 1)], &[(STEEL, 1)]);
    let result = factory_arrays
        .change_recipe(factory_id, new_config, 10, &mut buffers, buffer_params)
        .unwrap();

    // Copper displaced (slot 0 changed type)
    assert_eq!(result.displaced_inputs.len(), 1);
    assert_eq!(result.displaced_inputs[0].item_type, COPPER);
    assert_eq!(result.displaced_inputs[0].count, 5);

    // No buffers removed (original buffer kept, new one added)
    assert!(result.removed_inputs.is_empty());

    // Factory now has 2 input buffers (original + new one for coal)
    let new_ids = factory_arrays.input_buffer_ids(factory_id);
    assert_eq!(new_ids.len(), 2);
    assert_eq!(new_ids[0], original_input_id); // Original buffer kept

    // New buffer was allocated
    assert_eq!(result.new_input_buffers.len(), 1);
    assert_eq!(new_ids[1], result.new_input_buffers[0]);
}

#[test]
fn mid_cycle_resets_progress() {
    // A factory mid-cycle should have its progress reset
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(
        &mut factory_arrays,
        &mut buffers,
        config.clone(),
        100,
        buffer_params,
    );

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

#[test]
fn invalid_factory_returns_error() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let invalid_id = FactoryId::new(999, 0);
    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);

    let result = factory_arrays.change_recipe(invalid_id, config, 10, &mut buffers, buffer_params);

    assert!(matches!(result, Err(RecipeChangeError::InvalidFactory)));
}

#[test]
fn empty_buffers_no_displacement() {
    // Recipe change with empty buffers should not produce displaced items
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Don't add any items

    // Change to different recipe
    let new_config = make_config(&[(COPPER, 1)], &[(WIRE, 1)]);
    let result = factory_arrays
        .change_recipe(factory_id, new_config, 10, &mut buffers, buffer_params)
        .unwrap();

    // No displacement
    assert!(result.displaced_inputs.is_empty());
    assert!(result.displaced_outputs.is_empty());
}

#[test]
fn position_stable_partial_match() {
    // Recipe: [iron, coal] -> [steel], change to [iron, copper] -> [plate]
    // Slot 0 keeps iron (no displacement), slot 1 changes from coal to copper (displacement)
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1), (COAL, 1)], &[(STEEL, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add items to both input buffers
    let input_ids: Vec<_> = factory_arrays.input_buffer_ids(factory_id).to_vec();
    {
        let buf = buffers.get_mut(input_ids[0]).unwrap();
        buf.as_input_item_mut().unwrap().inc_item_count(IRON, 5);
    }
    {
        let buf = buffers.get_mut(input_ids[1]).unwrap();
        buf.as_input_item_mut().unwrap().inc_item_count(COAL, 3);
    }

    // Change to recipe where slot 0 stays iron, slot 1 changes to copper
    let new_config = make_config(&[(IRON, 1), (COPPER, 1)], &[(PLATE, 1)]);
    let result = factory_arrays
        .change_recipe(factory_id, new_config, 10, &mut buffers, buffer_params)
        .unwrap();

    // Only coal displaced (slot 1 changed)
    assert_eq!(result.displaced_inputs.len(), 1);
    assert_eq!(result.displaced_inputs[0].item_type, COAL);
    assert_eq!(result.displaced_inputs[0].count, 3);
    assert_eq!(result.displaced_inputs[0].buffer_id, input_ids[1]);

    // Iron still in slot 0
    let buf = buffers.get(input_ids[0]).unwrap();
    assert_eq!(buf.as_input_item().unwrap().buffered_item_count(), 5);

    // Buffer count unchanged
    assert!(result.removed_inputs.is_empty());
}
