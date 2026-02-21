//! Tests for the factory recipe change API.
//!
//! These tests verify that changing a factory's recipe at runtime correctly:
//! - Displaces items from buffers that change type
//! - Preserves items in buffers that keep the same type
//! - Adds/removes buffers when input/output counts change (via resize_buffers)
//! - Validates buffer sufficiency when setting a recipe
//! - Resets factory cycle state

use factory_core::fluid::FluidBufferArrays;
use factory_core::logistics::SlotLimitConfig;
use factory_core::logistics::buffer::{ConnectionBufferArrays, ConnectionBufferId};
use factory_core::production::{
    BufferParams, FactoryArrays, FactoryConfig, Recipe, RecipeChangeError,
};
use factory_types::{FactoryId, ItemBatch, ItemType, PowerRole, SlotLimitConfigId, Ticks};

// Item type constants
const IRON: ItemType = 1;
const COPPER: ItemType = 2;
const COAL: ItemType = 3;
const PLATE: ItemType = 4;
const WIRE: ItemType = 5;
const STEEL: ItemType = 6;

fn make_recipe(inputs: &[(ItemType, u32)], outputs: &[(ItemType, u32)]) -> Recipe {
    Recipe::new(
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
    )
}

fn make_config(inputs: &[(ItemType, u32)], outputs: &[(ItemType, u32)]) -> FactoryConfig {
    FactoryConfig {
        recipe: Some(make_recipe(inputs, outputs)),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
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
    let slot_limit_config_id = SlotLimitConfigId(0);
    let slot_limit_config = SlotLimitConfig::new(10);

    let input_ids: Vec<_> = config
        .input_requirements()
        .iter()
        .map(|req| {
            buffers.allocate_input_item(
                slot_limit_config_id,
                &slot_limit_config,
                Some(vec![req.item_type]),
            )
        })
        .collect();

    let output_ids: Vec<_> = config
        .output_products()
        .iter()
        .map(|prod| {
            buffers.allocate_output_item(
                slot_limit_config_id,
                &slot_limit_config,
                buffer_params.output_stack_size,
                Some(vec![prod.item_type]),
            )
        })
        .collect();

    let factory_id = factory_arrays.add_from_config(config, ticks_per_cycle, slot_limit_config_id);
    factory_arrays.set_input_buffer_ids(factory_id, input_ids);
    factory_arrays.set_output_buffer_ids(factory_id, output_ids);
    factory_id
}

#[test]
fn same_types_preserves_items() {
    // Recipe: [iron] -> [plate], set to [iron] -> [plate]
    // Items should stay in place
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add some items to the input buffer
    let input_buffer_id = factory_arrays.input_buffer_ids(factory_id)[0];
    buffers.inc_item_count(input_buffer_id, IRON, 5);

    // Set same recipe (same buffer count, no resize needed)
    let recipe = make_recipe(&[(IRON, 1)], &[(PLATE, 1)]);
    let result = factory_arrays
        .set_recipe(
            factory_id,
            recipe,
            10,
            &mut buffers,
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    // No items displaced
    assert!(result.displaced_inputs.is_empty());
    assert!(result.displaced_outputs.is_empty());

    // Items still in buffer
    assert_eq!(buffers.buffered_item_count(input_buffer_id), 5);
}

#[test]
fn type_change_displaces_items() {
    // Recipe: [iron] -> [plate], change to [copper] -> [wire]
    // Iron items should be displaced
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add items to input buffer
    let input_buffer_id = factory_arrays.input_buffer_ids(factory_id)[0];
    buffers.inc_item_count(input_buffer_id, IRON, 5);

    // Add items to output buffer
    let output_buffer_id = factory_arrays.output_buffer_ids(factory_id)[0];
    buffers.inc_item_count(output_buffer_id, PLATE, 3);

    // Change to different recipe (same buffer count, no resize needed)
    let new_recipe = make_recipe(&[(COPPER, 1)], &[(WIRE, 1)]);
    let result = factory_arrays
        .set_recipe(
            factory_id,
            new_recipe,
            10,
            &mut buffers,
            &mut fluid_buffers,
            &[],
            0,
        )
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

    // Buffers now empty with new filter
    assert_eq!(buffers.buffered_item_count(input_buffer_id), 0);
}

#[test]
fn shrinking_removes_buffers() {
    // Recipe: [iron, coal] -> [steel], resize to 1 input then set [copper] -> [wire]
    // Should remove the coal input buffer via resize, then set_recipe updates filter
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1), (COAL, 1)], &[(STEEL, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add items to both input buffers
    let input_ids: Vec<_> = factory_arrays.input_buffer_ids(factory_id).to_vec();
    buffers.inc_item_count(input_ids[0], IRON, 5);
    buffers.inc_item_count(input_ids[1], COAL, 3);

    // Clear recipe first — resize below active recipe is rejected
    factory_arrays.clear_recipe(factory_id).unwrap();

    // Resize: shrink from 2 inputs to 1
    let resize_result = factory_arrays
        .resize_buffers(
            factory_id,
            1,
            1,
            &mut buffers,
            &SlotLimitConfig::new(10),
            buffer_params,
        )
        .unwrap();

    // Coal buffer removed with displaced items
    assert_eq!(resize_result.removed_inputs.len(), 1);
    assert_eq!(resize_result.removed_inputs[0], input_ids[1]);
    assert_eq!(resize_result.displaced_inputs.len(), 1);
    assert_eq!(resize_result.displaced_inputs[0].item_type, COAL);
    assert_eq!(resize_result.displaced_inputs[0].count, 3);

    // Factory now has 1 input buffer
    assert_eq!(factory_arrays.input_buffer_ids(factory_id).len(), 1);

    // Now set new recipe
    let new_recipe = make_recipe(&[(COPPER, 1)], &[(WIRE, 1)]);
    let set_result = factory_arrays
        .set_recipe(
            factory_id,
            new_recipe,
            10,
            &mut buffers,
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    // Iron displaced from set_recipe (type changed from IRON to COPPER)
    assert_eq!(set_result.displaced_inputs.len(), 1);
    assert_eq!(set_result.displaced_inputs[0].item_type, IRON);
    assert_eq!(set_result.displaced_inputs[0].count, 5);
}

#[test]
fn expanding_recipe_adds_buffers() {
    // Recipe: [copper] -> [wire], resize to 2 inputs then set [iron, coal] -> [steel]
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(COPPER, 1)], &[(WIRE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add items to input buffer
    let original_input_id = factory_arrays.input_buffer_ids(factory_id)[0];
    buffers.inc_item_count(original_input_id, COPPER, 5);

    // Resize: grow from 1 input to 2
    let resize_result = factory_arrays
        .resize_buffers(
            factory_id,
            2,
            1,
            &mut buffers,
            &SlotLimitConfig::new(10),
            buffer_params,
        )
        .unwrap();

    // New buffer allocated
    assert_eq!(resize_result.new_input_buffers.len(), 1);
    assert!(resize_result.removed_inputs.is_empty());
    assert!(resize_result.displaced_inputs.is_empty());

    // Factory now has 2 input buffers
    let new_ids = factory_arrays.input_buffer_ids(factory_id);
    assert_eq!(new_ids.len(), 2);
    assert_eq!(new_ids[0], original_input_id);
    assert_eq!(new_ids[1], resize_result.new_input_buffers[0]);

    // Now set new recipe
    let new_recipe = make_recipe(&[(IRON, 1), (COAL, 1)], &[(STEEL, 1)]);
    let set_result = factory_arrays
        .set_recipe(
            factory_id,
            new_recipe,
            10,
            &mut buffers,
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    // Copper displaced (slot 0 changed type)
    assert_eq!(set_result.displaced_inputs.len(), 1);
    assert_eq!(set_result.displaced_inputs[0].item_type, COPPER);
    assert_eq!(set_result.displaced_inputs[0].count, 5);
}

#[test]
fn invalid_factory_returns_error() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let invalid_id = FactoryId::new(999, 0);
    let recipe = make_recipe(&[(IRON, 1)], &[(PLATE, 1)]);

    // resize_buffers with invalid ID
    let result = factory_arrays.resize_buffers(
        invalid_id,
        1,
        1,
        &mut buffers,
        &SlotLimitConfig::new(10),
        buffer_params,
    );
    assert!(matches!(result, Err(RecipeChangeError::InvalidFactory)));

    // set_recipe with invalid ID
    let result = factory_arrays.set_recipe(
        invalid_id,
        recipe,
        10,
        &mut buffers,
        &mut fluid_buffers,
        &[],
        0,
    );
    assert!(matches!(result, Err(RecipeChangeError::InvalidFactory)));
}

#[test]
fn empty_buffers_no_displacement() {
    // Recipe change with empty buffers should not produce displaced items
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Don't add any items

    // Change to different recipe (same buffer count)
    let new_recipe = make_recipe(&[(COPPER, 1)], &[(WIRE, 1)]);
    let result = factory_arrays
        .set_recipe(
            factory_id,
            new_recipe,
            10,
            &mut buffers,
            &mut fluid_buffers,
            &[],
            0,
        )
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
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1), (COAL, 1)], &[(STEEL, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add items to both input buffers
    let input_ids: Vec<_> = factory_arrays.input_buffer_ids(factory_id).to_vec();
    buffers.inc_item_count(input_ids[0], IRON, 5);
    buffers.inc_item_count(input_ids[1], COAL, 3);

    // Change to recipe where slot 0 stays iron, slot 1 changes to copper (same buffer count)
    let new_recipe = make_recipe(&[(IRON, 1), (COPPER, 1)], &[(PLATE, 1)]);
    let result = factory_arrays
        .set_recipe(
            factory_id,
            new_recipe,
            10,
            &mut buffers,
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    // Only coal displaced (slot 1 changed)
    assert_eq!(result.displaced_inputs.len(), 1);
    assert_eq!(result.displaced_inputs[0].item_type, COAL);
    assert_eq!(result.displaced_inputs[0].count, 3);
    assert_eq!(result.displaced_inputs[0].buffer_id, input_ids[1]);

    // Iron still in slot 0
    assert_eq!(buffers.buffered_item_count(input_ids[0]), 5);
}

// =========================================================================
// Buffer Sufficiency Validation Tests
// =========================================================================

#[test]
fn set_recipe_fails_with_insufficient_input_buffers() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    // Create factory with 1 input buffer
    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Try to set recipe needing 2 inputs
    let recipe = make_recipe(&[(IRON, 1), (COAL, 1)], &[(STEEL, 1)]);
    let result = factory_arrays.set_recipe(
        factory_id,
        recipe,
        10,
        &mut buffers,
        &mut fluid_buffers,
        &[],
        0,
    );

    assert!(matches!(
        result,
        Err(RecipeChangeError::InsufficientInputBuffers { have: 1, need: 2 })
    ));
}

#[test]
fn set_recipe_fails_with_insufficient_output_buffers() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    // Create factory with 1 output buffer
    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Try to set recipe needing 2 outputs
    let recipe = make_recipe(&[(IRON, 1)], &[(PLATE, 1), (WIRE, 1)]);
    let result = factory_arrays.set_recipe(
        factory_id,
        recipe,
        10,
        &mut buffers,
        &mut fluid_buffers,
        &[],
        0,
    );

    assert!(matches!(
        result,
        Err(RecipeChangeError::InsufficientOutputBuffers { have: 1, need: 2 })
    ));
}

#[test]
fn set_recipe_allows_extra_buffers() {
    // Factory with 3 input buffers can accept recipe needing only 1
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1), (COAL, 1), (COPPER, 1)], &[(STEEL, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Set recipe needing only 1 input (factory has 3)
    let recipe = make_recipe(&[(WIRE, 1)], &[(PLATE, 1)]);
    let result = factory_arrays.set_recipe(
        factory_id,
        recipe,
        10,
        &mut buffers,
        &mut fluid_buffers,
        &[],
        0,
    );
    assert!(result.is_ok());

    // Factory still has 3 input buffers
    assert_eq!(factory_arrays.input_buffer_ids(factory_id).len(), 3);
}

// =========================================================================
// Clear Recipe Tests
// =========================================================================

#[test]
fn clear_recipe_preserves_buffers() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory(&mut factory_arrays, &mut buffers, config, 10, buffer_params);

    // Add items
    let input_buffer_id = factory_arrays.input_buffer_ids(factory_id)[0];
    buffers.inc_item_count(input_buffer_id, IRON, 5);

    // Clear recipe
    factory_arrays.clear_recipe(factory_id).unwrap();

    // Recipe is gone
    assert!(factory_arrays.config(factory_id).unwrap().recipe.is_none());

    // But buffers and items are preserved
    assert_eq!(factory_arrays.input_buffer_ids(factory_id).len(), 1);
    assert_eq!(factory_arrays.output_buffer_ids(factory_id).len(), 1);
    assert_eq!(buffers.buffered_item_count(input_buffer_id), 5);
}

#[test]
fn clear_recipe_on_no_recipe_factory_errors() {
    let mut factory_arrays = FactoryArrays::new();
    let config = FactoryConfig {
        recipe: None,
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
    };
    let factory_id = factory_arrays.add_from_config(config, 1, SlotLimitConfigId(0));

    let result = factory_arrays.clear_recipe(factory_id);
    assert!(matches!(result, Err(RecipeChangeError::NoRecipeToChange)));
}

// =========================================================================
// Unused Buffer Lockout Tests
// =========================================================================

/// Helper: creates a factory with extra buffers beyond what the recipe needs.
fn create_factory_with_extra_buffers(
    factory_arrays: &mut FactoryArrays,
    buffers: &mut ConnectionBufferArrays,
    config: FactoryConfig,
    ticks_per_cycle: Ticks,
    buffer_params: BufferParams,
    total_inputs: usize,
    total_outputs: usize,
) -> FactoryId {
    let recipe_inputs = config.input_requirements().len();
    let recipe_outputs = config.output_products().len();
    let slot_limit_config_id = SlotLimitConfigId(0);
    let slot_limit_config = SlotLimitConfig::new(10);

    // Allocate recipe-matched buffers with correct filters
    let mut input_ids: Vec<ConnectionBufferId> = config
        .input_requirements()
        .iter()
        .map(|req| {
            buffers.allocate_input_item(
                slot_limit_config_id,
                &slot_limit_config,
                Some(vec![req.item_type]),
            )
        })
        .collect();
    // Allocate extra input buffers with None filter (unfiltered)
    for _ in recipe_inputs..total_inputs {
        input_ids.push(buffers.allocate_input_item(slot_limit_config_id, &slot_limit_config, None));
    }

    let mut output_ids: Vec<ConnectionBufferId> = config
        .output_products()
        .iter()
        .map(|prod| {
            buffers.allocate_output_item(
                slot_limit_config_id,
                &slot_limit_config,
                buffer_params.output_stack_size,
                Some(vec![prod.item_type]),
            )
        })
        .collect();
    // Allocate extra output buffers with None filter (unfiltered)
    for _ in recipe_outputs..total_outputs {
        output_ids.push(buffers.allocate_output_item(
            slot_limit_config_id,
            &slot_limit_config,
            buffer_params.output_stack_size,
            None,
        ));
    }

    let factory_id = factory_arrays.add_from_config(config, ticks_per_cycle, slot_limit_config_id);
    factory_arrays.set_input_buffer_ids(factory_id, input_ids);
    factory_arrays.set_output_buffer_ids(factory_id, output_ids);
    factory_id
}

#[test]
fn set_recipe_locks_unused_buffers() {
    // Factory with 3 input + 3 output buffers, but recipe only uses 1 input + 1 output.
    // Unused buffers should get empty filter (reject all).
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory_with_extra_buffers(
        &mut factory_arrays,
        &mut buffers,
        config,
        10,
        buffer_params,
        3, // total inputs
        3, // total outputs
    );

    // Set a recipe that uses 1 input + 1 output
    let recipe = make_recipe(&[(IRON, 1)], &[(PLATE, 1)]);
    let result = factory_arrays
        .set_recipe(
            factory_id,
            recipe,
            10,
            &mut buffers,
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    assert!(result.displaced_inputs.is_empty());
    assert!(result.displaced_outputs.is_empty());

    // Verify: used input buffer has correct filter
    let input_ids = factory_arrays.input_buffer_ids(factory_id);
    assert_eq!(buffers.item_filter(input_ids[0]), Some(&vec![IRON][..]));

    // Verify: unused input buffers have empty filter (reject all)
    for &buf_id in &input_ids[1..] {
        assert_eq!(
            buffers.item_filter(buf_id),
            Some(&vec![][..]),
            "unused input buffer should have empty filter"
        );
    }

    // Verify: used output buffer has correct filter
    let output_ids = factory_arrays.output_buffer_ids(factory_id);
    assert_eq!(buffers.item_filter(output_ids[0]), Some(&vec![PLATE][..]));

    // Verify: unused output buffers have empty filter (reject all)
    for &buf_id in &output_ids[1..] {
        assert_eq!(
            buffers.item_filter(buf_id),
            Some(&vec![][..]),
            "unused output buffer should have empty filter"
        );
    }
}

#[test]
fn set_recipe_displaces_items_from_unused_buffers() {
    // Factory with 2 input buffers, recipe uses 1. Put items in buffer 1.
    // Items in the unused buffer should be displaced.
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    let buffer_params = BufferParams::default();

    let config = make_config(&[(IRON, 1)], &[(PLATE, 1)]);
    let factory_id = create_factory_with_extra_buffers(
        &mut factory_arrays,
        &mut buffers,
        config,
        10,
        buffer_params,
        2, // total inputs
        1, // total outputs
    );

    // Put items in the unused input buffer (index 1)
    let unused_input_id = factory_arrays.input_buffer_ids(factory_id)[1];
    buffers.inc_item_count(unused_input_id, COPPER, 3);

    // Set recipe (uses only 1 input)
    let recipe = make_recipe(&[(IRON, 1)], &[(PLATE, 1)]);
    let result = factory_arrays
        .set_recipe(
            factory_id,
            recipe,
            10,
            &mut buffers,
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    // Items from unused buffer should be displaced
    assert_eq!(result.displaced_inputs.len(), 1);
    assert_eq!(result.displaced_inputs[0].item_type, COPPER);
    assert_eq!(result.displaced_inputs[0].count, 3);
    assert_eq!(result.displaced_inputs[0].buffer_id, unused_input_id);

    // Unused buffer should now be empty with reject-all filter
    assert_eq!(buffers.buffered_item_count(unused_input_id), 0);
    assert_eq!(buffers.item_filter(unused_input_id), Some(&vec![][..]));
}

// =========================================================================
// set_buffer_filters Tests
// =========================================================================

#[test]
fn set_buffer_filters_updates_filters() {
    let mut buffers = ConnectionBufferArrays::new();

    let cfg_id = SlotLimitConfigId(0);
    let cfg = SlotLimitConfig::new(10);
    let id1 = buffers.allocate_input_item(cfg_id, &cfg, Some(vec![]));
    let id2 = buffers.allocate_output_item(cfg_id, &cfg, Some(1), Some(vec![]));

    // Set filters
    let updated =
        buffers.set_buffer_filters(&[id1, id2], &[Some(vec![IRON, COPPER]), Some(vec![PLATE])]);
    assert_eq!(updated, 2);

    // Verify filters were set
    assert_eq!(buffers.item_filter(id1), Some(&vec![IRON, COPPER][..]));
    assert_eq!(buffers.item_filter(id2), Some(&vec![PLATE][..]));
}

#[test]
fn set_buffer_filters_can_clear_to_unfiltered() {
    let mut buffers = ConnectionBufferArrays::new();

    let cfg_id = SlotLimitConfigId(0);
    let cfg = SlotLimitConfig::new(10);
    let id = buffers.allocate_input_item(cfg_id, &cfg, Some(vec![IRON]));

    // Clear filter to unfiltered (None)
    let updated = buffers.set_buffer_filters(&[id], &[None]);
    assert_eq!(updated, 1);

    assert_eq!(buffers.item_filter(id), None);
}

#[test]
fn set_buffer_filters_skips_invalid_ids() {
    let mut buffers = ConnectionBufferArrays::new();

    let cfg_id = SlotLimitConfigId(0);
    let cfg = SlotLimitConfig::new(10);
    let valid_id = buffers.allocate_input_item(cfg_id, &cfg, Some(vec![]));
    let invalid_id = ConnectionBufferId::new(999, 0);

    let updated = buffers.set_buffer_filters(
        &[valid_id, invalid_id],
        &[Some(vec![IRON]), Some(vec![COPPER])],
    );
    assert_eq!(updated, 1, "only valid buffer should be updated");

    assert_eq!(buffers.item_filter(valid_id), Some(&vec![IRON][..]));
}

#[test]
#[should_panic(expected = "ids and filters must have the same length")]
fn set_buffer_filters_panics_on_length_mismatch() {
    let mut buffers = ConnectionBufferArrays::new();
    let cfg_id = SlotLimitConfigId(0);
    let cfg = SlotLimitConfig::new(10);
    let id = buffers.allocate_input_item(cfg_id, &cfg, None);

    buffers.set_buffer_filters(&[id], &[Some(vec![IRON]), Some(vec![COPPER])]);
}
