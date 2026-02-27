use crate::fluid::FluidBufferArrays;
use crate::logistics::ConnectionBufferArrays;
use crate::logistics::buffer::BufferFilter;
use crate::logistics::config::SlotLimitConfig;
use crate::production::factory::DisplacedFluidSource;
use crate::production::{FactoryArrays, Recipe, RecipeChangeError};
use factory_types::{FluidBatch, FluidType, ItemBatch, ItemType, PowerRole, SlotLimitConfigId};

const INPUT_TYPE: ItemType = 1;
const OUTPUT_TYPE: ItemType = 2;
const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

#[test]
fn mid_cycle_resets_progress_on_recipe_change() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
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
        research_contribution: None,
    };

    // Allocate buffers manually
    let factory_id = factory_arrays.add_from_config(config, 100, TEST_CONFIG_ID);
    let input_buf =
        buffers.allocate_input_item(TEST_CONFIG_ID, &slot_limit, BufferFilter::Typed(INPUT_TYPE));
    let output_buf = buffers.allocate_output_item(
        TEST_CONFIG_ID,
        &slot_limit,
        None,
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    factory_arrays.set_input_buffer_ids(factory_id, vec![input_buf]);
    factory_arrays.set_output_buffer_ids(factory_id, vec![output_buf]);

    // Simulate mid-cycle by setting remaining ticks
    factory_arrays.set_remaining_ticks_in_cycle(factory_id, 50);

    // Set same recipe (same buffers, same types)
    let result = factory_arrays
        .set_recipe(
            factory_id,
            recipe,
            100,
            &mut buffers,
            &slot_limit,
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    assert!(result.displaced_inputs.is_empty());

    // Verify cycle was reset
    assert_eq!(factory_arrays.remaining_ticks_in_cycle(factory_id), 0);
}

// =========================================================================
// Fluid Displacement Tests
// =========================================================================

const WATER: FluidType = 1;
const OIL: FluidType = 2;

/// Changing a recipe's fluid type displaces fluid from the consumer buffer.
#[test]
fn fluid_type_change_displaces_consumer() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();
    // Initial recipe: consumes WATER
    let recipe = Recipe::with_fluids(
        vec![],
        vec![],
        vec![FluidBatch {
            fluid_type: WATER,
            volume_per_cycle: 100,
        }],
        vec![],
    );

    let config = crate::production::FactoryConfig {
        recipe: Some(recipe.clone()),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contribution: None,
    };

    let factory_id = factory_arrays.add_from_config(config, 60, TEST_CONFIG_ID);

    // Allocate a fluid consumer buffer with WATER
    let cid = fluid_buffers.add_consumer(None, 1000, 100, 60, WATER);
    fluid_buffers.register_consumer_owner(cid, factory_id);
    factory_arrays.set_fluid_consumer_ids(factory_id, vec![cid]);

    // Put some fluid in the consumer buffer
    fluid_buffers.set_consumer_level(cid, 500);

    // Change recipe to OIL
    let new_recipe = Recipe::with_fluids(
        vec![],
        vec![],
        vec![FluidBatch {
            fluid_type: OIL,
            volume_per_cycle: 100,
        }],
        vec![],
    );

    let result = factory_arrays
        .set_recipe(
            factory_id,
            new_recipe,
            60,
            &mut buffers,
            &SlotLimitConfig::unlimited(),
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    // WATER should be displaced
    assert_eq!(result.displaced_fluid_inputs.len(), 1);
    assert_eq!(result.displaced_fluid_inputs[0].fluid_type, WATER);
    assert_eq!(result.displaced_fluid_inputs[0].volume, 500);
    assert!(matches!(
        result.displaced_fluid_inputs[0].source,
        DisplacedFluidSource::Consumer(id) if id == cid
    ));

    // Buffer should now be empty with OIL type
    assert_eq!(fluid_buffers.consumer_level(cid), 0);
    assert_eq!(fluid_buffers.consumer_fluid_type(cid), OIL);
}

/// Changing a recipe's fluid type displaces fluid from the producer buffer.
#[test]
fn fluid_type_change_displaces_producer() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();

    // Initial recipe: produces WATER
    let recipe = Recipe::with_fluids(
        vec![],
        vec![],
        vec![],
        vec![FluidBatch {
            fluid_type: WATER,
            volume_per_cycle: 100,
        }],
    );

    let config = crate::production::FactoryConfig {
        recipe: Some(recipe.clone()),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contribution: None,
    };

    let factory_id = factory_arrays.add_from_config(config, 60, TEST_CONFIG_ID);

    // Allocate a fluid producer buffer with WATER
    let pid = fluid_buffers.add_producer(None, 1000, 0, WATER);
    factory_arrays.set_fluid_producer_ids(factory_id, vec![pid]);

    // Put some fluid in the producer buffer
    fluid_buffers.set_producer_level(pid, 300);

    // Change recipe to OIL
    let new_recipe = Recipe::with_fluids(
        vec![],
        vec![],
        vec![],
        vec![FluidBatch {
            fluid_type: OIL,
            volume_per_cycle: 100,
        }],
    );

    let result = factory_arrays
        .set_recipe(
            factory_id,
            new_recipe,
            60,
            &mut buffers,
            &SlotLimitConfig::unlimited(),
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    // WATER should be displaced
    assert_eq!(result.displaced_fluid_outputs.len(), 1);
    assert_eq!(result.displaced_fluid_outputs[0].fluid_type, WATER);
    assert_eq!(result.displaced_fluid_outputs[0].volume, 300);
    assert!(matches!(
        result.displaced_fluid_outputs[0].source,
        DisplacedFluidSource::Producer(id) if id == pid
    ));

    // Buffer should now be empty with OIL type
    assert_eq!(fluid_buffers.producer_level(pid), 0);
    assert_eq!(fluid_buffers.producer_fluid_type(pid), OIL);
}

/// Same fluid type preserves buffer contents (no displacement).
#[test]
fn same_fluid_type_preserves_level() {
    let mut buffers = ConnectionBufferArrays::new();
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();

    let recipe = Recipe::with_fluids(
        vec![],
        vec![],
        vec![FluidBatch {
            fluid_type: WATER,
            volume_per_cycle: 100,
        }],
        vec![],
    );

    let config = crate::production::FactoryConfig {
        recipe: Some(recipe.clone()),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contribution: None,
    };

    let factory_id = factory_arrays.add_from_config(config, 60, TEST_CONFIG_ID);

    let cid = fluid_buffers.add_consumer(None, 1000, 100, 60, WATER);
    fluid_buffers.register_consumer_owner(cid, factory_id);
    factory_arrays.set_fluid_consumer_ids(factory_id, vec![cid]);
    fluid_buffers.set_consumer_level(cid, 500);

    // Set recipe with same fluid type but different vpc
    let new_recipe = Recipe::with_fluids(
        vec![],
        vec![],
        vec![FluidBatch {
            fluid_type: WATER,
            volume_per_cycle: 200,
        }],
        vec![],
    );

    let result = factory_arrays
        .set_recipe(
            factory_id,
            new_recipe,
            60,
            &mut buffers,
            &SlotLimitConfig::unlimited(),
            &mut fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    // No displacement — same fluid type
    assert!(result.displaced_fluid_inputs.is_empty());
    // Level preserved
    assert_eq!(fluid_buffers.consumer_level(cid), 500);
}

// =========================================================================
// Resize Below Active Recipe Tests
// =========================================================================

/// Shrinking item buffers below active recipe is rejected.
#[test]
fn resize_below_active_recipe_rejected_items() {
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
        recipe: Some(recipe),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contribution: None,
    };

    let factory_id = factory_arrays.add_from_config(config, 60, TEST_CONFIG_ID);
    let input_buf =
        buffers.allocate_input_item(TEST_CONFIG_ID, &slot_limit, BufferFilter::Typed(INPUT_TYPE));
    let output_buf = buffers.allocate_output_item(
        TEST_CONFIG_ID,
        &slot_limit,
        None,
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    factory_arrays.set_input_buffer_ids(factory_id, vec![input_buf]);
    factory_arrays.set_output_buffer_ids(factory_id, vec![output_buf]);

    // Try to shrink inputs to 0 — should fail
    let result = factory_arrays.resize_buffers(
        factory_id,
        0,
        1,
        &mut buffers,
        &slot_limit,
        Default::default(),
    );
    assert!(matches!(
        result,
        Err(RecipeChangeError::ResizeBelowActiveRecipe {
            buffer_kind: "input",
            target: 0,
            recipe_requires: 1,
        })
    ));

    // Try to shrink outputs to 0 — should fail
    let result = factory_arrays.resize_buffers(
        factory_id,
        1,
        0,
        &mut buffers,
        &slot_limit,
        Default::default(),
    );
    assert!(matches!(
        result,
        Err(RecipeChangeError::ResizeBelowActiveRecipe {
            buffer_kind: "output",
            target: 0,
            recipe_requires: 1,
        })
    ));
}

/// Shrinking fluid buffers below active recipe is rejected.
#[test]
fn resize_below_active_recipe_rejected_fluids() {
    let mut fluid_buffers = FluidBufferArrays::new();
    let mut factory_arrays = FactoryArrays::new();

    let recipe = Recipe::with_fluids(
        vec![],
        vec![],
        vec![FluidBatch {
            fluid_type: WATER,
            volume_per_cycle: 100,
        }],
        vec![FluidBatch {
            fluid_type: OIL,
            volume_per_cycle: 50,
        }],
    );

    let config = crate::production::FactoryConfig {
        recipe: Some(recipe),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contribution: None,
    };

    let factory_id = factory_arrays.add_from_config(config, 60, TEST_CONFIG_ID);

    let cid = fluid_buffers.add_consumer(None, 1000, 100, 60, WATER);
    fluid_buffers.register_consumer_owner(cid, factory_id);
    factory_arrays.set_fluid_consumer_ids(factory_id, vec![cid]);

    let pid = fluid_buffers.add_producer(None, 1000, 0, OIL);
    factory_arrays.set_fluid_producer_ids(factory_id, vec![pid]);

    // Try to shrink consumers to 0 — should fail
    let result =
        factory_arrays.resize_fluid_buffers(factory_id, 0, 1, &mut fluid_buffers, 1000, 1000);
    assert!(matches!(
        result,
        Err(RecipeChangeError::ResizeBelowActiveRecipe {
            buffer_kind: "fluid consumer",
            target: 0,
            recipe_requires: 1,
        })
    ));

    // Try to shrink producers to 0 — should fail
    let result =
        factory_arrays.resize_fluid_buffers(factory_id, 1, 0, &mut fluid_buffers, 1000, 1000);
    assert!(matches!(
        result,
        Err(RecipeChangeError::ResizeBelowActiveRecipe {
            buffer_kind: "fluid producer",
            target: 0,
            recipe_requires: 1,
        })
    ));
}
