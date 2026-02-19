//! Integration tests for FactoryArrays with ConnectionBufferArrays.
//!
//! These tests verify factory behavior when interacting with input/output buffers,
//! including cycle completion, I/O blocking, and batch operations.

use factory_core::logistics::{ConnectionBufferArrays, ConnectionBufferId, SlotLimitConfig};
use factory_core::power::POWER_SCALE;
use factory_core::production::{
    BufferParams, FactoryArrays, FactoryBatchClassification, FactoryBufferInfo, FactoryConfig,
    Recipe,
};
use factory_core::utils::WakeableArrays;
use factory_types::{FactoryId, ItemBatch, ItemType, PowerRole, SlotLimitConfigId, Ticks};

// =========================================================================
// Test Fixtures and Helpers
// =========================================================================

const INPUT_TYPE: ItemType = 1;
const OUTPUT_TYPE: ItemType = 2;

/// Test fixture containing factory arrays and buffer arrays.
struct TestFixture {
    arrays: FactoryArrays,
    buffers: ConnectionBufferArrays,
}

impl TestFixture {
    fn new() -> Self {
        Self {
            arrays: FactoryArrays::new(),
            buffers: ConnectionBufferArrays::new(),
        }
    }
}

/// Creates a sample factory with buffer-based connections.
/// Returns (factory_id, input_buffer_id, output_buffer_id).
fn sample_factory(
    fixture: &mut TestFixture,
    ticks_per_cycle: Ticks,
) -> (FactoryId, ConnectionBufferId, ConnectionBufferId) {
    let config = FactoryConfig {
        recipe: Some(Recipe::new(
            vec![ItemBatch {
                item_type: INPUT_TYPE,
                quantity: 2,
            }],
            vec![ItemBatch {
                item_type: OUTPUT_TYPE,
                quantity: 3,
            }],
        )),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
    };

    let fid = fixture
        .arrays
        .add_from_config(config, ticks_per_cycle, SlotLimitConfigId(0));

    // Allocate connection buffers
    let slot_config = SlotLimitConfig::new(10);
    let input_buf = fixture
        .buffers
        .allocate_input_item(SlotLimitConfigId(0), &slot_config, None);
    let output_buf =
        fixture
            .buffers
            .allocate_output_item(SlotLimitConfigId(0), &slot_config, Some(3), None);

    // Set buffer IDs on factory
    fixture.arrays.set_input_buffer_ids(fid, vec![input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, vec![output_buf]);

    (fid, input_buf, output_buf)
}

/// Helper to run a factory for one tick using run_lazy at 100% power.
fn run_tick(fixture: &mut TestFixture, id: FactoryId, tick: Ticks) {
    // Cumulative power at 100% = tick * POWER_SCALE
    let power_delivered = tick * POWER_SCALE;
    let config = SlotLimitConfig::unlimited();
    fixture.arrays.run_lazy(
        id,
        tick,
        POWER_SCALE,
        power_delivered,
        &[], // networks - empty for tests without power generation
        &mut fixture.buffers,
        &config,
    );
}

// =========================================================================
// Factory + Buffer Cycle Tests
// =========================================================================

#[test]
fn stalls_without_inputs_or_outputs() {
    let mut fixture = TestFixture::new();
    let (fid, input_buf, output_buf) = sample_factory(&mut fixture, 3);

    // No inputs buffered yet.
    for tick in 0..5 {
        run_tick(&mut fixture, fid, tick);
    }
    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 0);
    assert!(fixture.buffers.get(output_buf).unwrap().is_empty());

    // Add inputs but limit output capacity so we cannot start.
    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2);
    fixture
        .buffers
        .get_mut(output_buf)
        .unwrap()
        .as_output_item_mut()
        .unwrap()
        .set_item_filter(Some(vec![99])); // disallow output type

    // Wake factory to process
    fixture.arrays.wake(fid, 1);

    for tick in 5..10 {
        run_tick(&mut fixture, fid, tick);
    }
    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 0);
    assert_eq!(
        fixture
            .buffers
            .get(input_buf)
            .unwrap()
            .as_input_item()
            .unwrap()
            .buffered_item_count(),
        2
    );
    assert!(fixture.buffers.get(output_buf).unwrap().is_empty());
}

#[test]
fn completes_cycle_and_emits_products() {
    // Test that a factory correctly completes a cycle over multiple ticks.
    // run_tick() calls run_lazy() directly, so the factory runs every tick
    // (unlike in Segment which respects wake scheduling).
    //
    // With atomic emit+start semantics (ticks_per_cycle=3):
    // - Tick 0: Start cycle, consume 2 inputs, remaining = 3
    // - Tick 1: Fast-forward (power_received = POWER_SCALE), remaining = 3-1=2,
    //           then apply tick progress (1), remaining = 1
    // - Tick 2: Fast-forward (power_received = POWER_SCALE), remaining = 1-1=0,
    //           emit outputs
    let mut fixture = TestFixture::new();
    let (fid, input_buf, output_buf) = sample_factory(&mut fixture, 3);
    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2);

    // Tick 0: Start cycle, consume inputs, remaining = ticks_per_cycle = 3
    run_tick(&mut fixture, fid, 0);
    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 3);
    assert!(fixture.buffers.get(output_buf).unwrap().is_empty());
    assert_eq!(
        fixture
            .buffers
            .get(input_buf)
            .unwrap()
            .as_input_item()
            .unwrap()
            .buffered_item_count(),
        0
    );

    // Tick 1: Fast-forward (1 tick) + tick progress (1), remaining = 3-1-1 = 1
    run_tick(&mut fixture, fid, 1);
    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 1);
    assert!(fixture.buffers.get(output_buf).unwrap().is_empty());

    // Tick 2: Fast-forward completes cycle, emit outputs
    run_tick(&mut fixture, fid, 2);
    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 0);
    assert_eq!(
        fixture
            .buffers
            .get(output_buf)
            .unwrap()
            .as_output_item()
            .unwrap()
            .buffered_item_count(),
        3
    );
}

#[test]
fn runs_multiple_cycles_when_resources_allow() {
    let mut fixture = TestFixture::new();
    let (fid, input_buf, output_buf) = sample_factory(&mut fixture, 2);
    // Enough inputs for two cycles.
    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 4);

    for tick in 0..4 {
        run_tick(&mut fixture, fid, tick);
    }

    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 0);
    assert_eq!(
        fixture
            .buffers
            .get(output_buf)
            .unwrap()
            .as_output_item()
            .unwrap()
            .buffered_item_count(),
        6
    );
    assert!(fixture.buffers.get(input_buf).unwrap().is_empty());
}

// =========================================================================
// Batch Classification Tests (Factory + Buffer)
// =========================================================================

#[test]
fn has_output_space_with_fixture() {
    let mut fixture = TestFixture::new();
    let (fid, _, output_buf) = sample_factory(&mut fixture, 10);

    let config = SlotLimitConfig::unlimited();

    // Output buffer starts empty → has space
    assert!(
        fixture
            .arrays
            .has_output_space(fid, &fixture.buffers, &config)
    );

    // Fill the output buffer → no space
    // OUTPUT_TYPE and capacity depend on the fixture setup
    fixture
        .buffers
        .get_mut(output_buf)
        .unwrap()
        .as_output_item_mut()
        .unwrap()
        .inc_item_count(OUTPUT_TYPE, 20); // Fill to capacity
    assert!(
        !fixture
            .arrays
            .has_output_space(fid, &fixture.buffers, &config)
    );
}

#[test]
fn has_inputs_available_with_fixture() {
    let mut fixture = TestFixture::new();
    let (fid, input_buf, _) = sample_factory(&mut fixture, 10);
    let config = SlotLimitConfig::unlimited();

    // No inputs → false
    assert!(
        !fixture
            .arrays
            .has_inputs_available(fid, &fixture.buffers, &config)
    );

    // Add inputs → true
    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2);
    assert!(
        fixture
            .arrays
            .has_inputs_available(fid, &fixture.buffers, &config)
    );
}

// =========================================================================
// No-Recipe Tests
// =========================================================================

use factory_core::production::RecipeChangeError;
use factory_types::TICK_NEVER;

#[test]
fn factory_without_recipe_never_wakes() {
    let mut arrays = FactoryArrays::new();

    // Create factory without recipe
    let fid = arrays.add_without_recipe(PowerRole::None, None, SlotLimitConfigId(0));

    // Verify it has no recipe
    assert!(arrays.config(fid).unwrap().is_no_recipe());

    // Verify wake_at_tick is TICK_NEVER
    assert_eq!(arrays.get_wake_at_tick(fid), TICK_NEVER);
}

#[test]
fn factory_without_recipe_classifies_as_no_recipe() {
    let mut fixture = TestFixture::new();

    // Create factory without recipe
    let fid = fixture
        .arrays
        .add_without_recipe(PowerRole::None, None, SlotLimitConfigId(0));

    // Classify it
    let classification = fixture.arrays.classify_single(
        fid,
        100,         // current_tick
        POWER_SCALE, // full power
    );

    assert_eq!(classification, FactoryBatchClassification::NoRecipe);
}

#[test]
fn set_recipe_activates_factory() {
    let mut fixture = TestFixture::new();

    // Create factory without recipe
    let fid = fixture
        .arrays
        .add_without_recipe(PowerRole::None, None, SlotLimitConfigId(0));
    assert!(fixture.arrays.config(fid).unwrap().is_no_recipe());
    assert_eq!(fixture.arrays.get_wake_at_tick(fid), TICK_NEVER);

    // Allocate buffers first (set_recipe requires pre-existing buffers)
    let slot_config = SlotLimitConfig::unlimited();
    let buffer_params = BufferParams::default();
    fixture
        .arrays
        .resize_buffers(fid, 1, 1, &mut fixture.buffers, &slot_config, buffer_params)
        .unwrap();

    // Set a recipe
    let recipe = Recipe::new(
        vec![ItemBatch {
            item_type: INPUT_TYPE,
            quantity: 2,
        }],
        vec![ItemBatch {
            item_type: OUTPUT_TYPE,
            quantity: 3,
        }],
    );
    let result = fixture
        .arrays
        .set_recipe(fid, recipe, 10, &mut fixture.buffers, 100);

    assert!(result.is_ok());

    // Verify factory now has recipe
    assert!(!fixture.arrays.config(fid).unwrap().is_no_recipe());

    // Verify wake is scheduled for next tick
    assert_eq!(fixture.arrays.get_wake_at_tick(fid), 101);
}

#[test]
fn set_recipe_on_factory_with_recipe_succeeds() {
    let mut fixture = TestFixture::new();

    // Create factory with recipe
    let (fid, _, _) = sample_factory(&mut fixture, 10);

    // set_recipe can change an existing recipe (no separate change_recipe needed)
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
    let result = fixture
        .arrays
        .set_recipe(fid, recipe, 10, &mut fixture.buffers, 100);

    assert!(result.is_ok());
}

#[test]
fn clear_recipe_stops_factory() {
    let mut fixture = TestFixture::new();

    // Create factory with recipe
    let (fid, input_buf, _output_buf) = sample_factory(&mut fixture, 10);

    // Add some items to input buffer
    let input_buffer = fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap();
    input_buffer.inc_item_count(INPUT_TYPE, 5);

    // Clear the recipe (preserves buffers and items)
    let result = fixture.arrays.clear_recipe(fid);
    assert!(result.is_ok());

    // Verify factory now has no recipe
    assert!(fixture.arrays.config(fid).unwrap().is_no_recipe());

    // Verify wake is TICK_NEVER
    assert_eq!(fixture.arrays.get_wake_at_tick(fid), TICK_NEVER);

    // Buffers and items are preserved
    assert_eq!(fixture.arrays.input_buffer_ids(fid).len(), 1);
    assert_eq!(fixture.arrays.output_buffer_ids(fid).len(), 1);
    let buf = fixture.buffers.get(input_buf).unwrap();
    assert_eq!(buf.as_input_item().unwrap().buffered_item_count(), 5);
}

#[test]
fn clear_recipe_on_factory_without_recipe_fails() {
    let mut fixture = TestFixture::new();

    // Create factory without recipe
    let fid = fixture
        .arrays
        .add_without_recipe(PowerRole::None, None, SlotLimitConfigId(0));

    // Try to clear recipe
    let result = fixture.arrays.clear_recipe(fid);

    assert!(matches!(result, Err(RecipeChangeError::NoRecipeToChange)));
}

#[test]
fn power_role_preserved_through_recipe_lifecycle() {
    let mut fixture = TestFixture::new();

    // Create factory without recipe but with power role
    let fid = fixture.arrays.add_without_recipe(
        PowerRole::Consumer { watts: 100 },
        None,
        SlotLimitConfigId(0),
    );

    // Verify power role is set
    assert_eq!(
        fixture.arrays.config(fid).unwrap().power_role,
        PowerRole::Consumer { watts: 100 }
    );

    // Allocate buffers first
    let slot_config = SlotLimitConfig::unlimited();
    let buffer_params = BufferParams::default();
    fixture
        .arrays
        .resize_buffers(fid, 1, 1, &mut fixture.buffers, &slot_config, buffer_params)
        .unwrap();

    // Set a recipe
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
    fixture
        .arrays
        .set_recipe(fid, recipe, 10, &mut fixture.buffers, 100)
        .unwrap();

    // Verify power role is still set
    assert_eq!(
        fixture.arrays.config(fid).unwrap().power_role,
        PowerRole::Consumer { watts: 100 }
    );

    // Clear the recipe
    fixture.arrays.clear_recipe(fid).unwrap();

    // Verify power role is still preserved
    assert_eq!(
        fixture.arrays.config(fid).unwrap().power_role,
        PowerRole::Consumer { watts: 100 }
    );
}

// =========================================================================
// Buffer Info Tests
// =========================================================================

#[test]
fn buffer_info_returns_none_for_invalid_factory() {
    let fixture = TestFixture::new();
    let bad_id = FactoryId::new(99, 0);
    assert!(
        fixture
            .arrays
            .buffer_info(bad_id, &fixture.buffers)
            .is_none()
    );
}

#[test]
fn buffer_info_returns_filter_and_contents() {
    let mut fixture = TestFixture::new();

    let config = FactoryConfig {
        recipe: Some(Recipe::new(
            vec![ItemBatch {
                item_type: INPUT_TYPE,
                quantity: 2,
            }],
            vec![ItemBatch {
                item_type: OUTPUT_TYPE,
                quantity: 3,
            }],
        )),
        power_role: PowerRole::None,
        power_node_id: None,
        network_id: None,
    };

    let fid = fixture
        .arrays
        .add_from_config(config, 10, SlotLimitConfigId(0));

    // Allocate buffers WITH filters
    let input_slot_config = SlotLimitConfig::new(20);
    let input_buf = fixture.buffers.allocate_input_item(
        SlotLimitConfigId(0),
        &input_slot_config,
        Some(vec![INPUT_TYPE]),
    );
    let output_slot_config = SlotLimitConfig::new(30);
    let output_buf = fixture.buffers.allocate_output_item(
        SlotLimitConfigId(0),
        &output_slot_config,
        Some(5),
        Some(vec![OUTPUT_TYPE]),
    );

    fixture.arrays.set_input_buffer_ids(fid, vec![input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, vec![output_buf]);

    // Add some items to the input buffer
    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 7);

    let info = fixture.arrays.buffer_info(fid, &fixture.buffers).unwrap();

    // Check input slot
    assert_eq!(info.inputs.len(), 1);
    assert_eq!(info.inputs[0].item_filter, Some(vec![INPUT_TYPE]));
    assert_eq!(info.inputs[0].current_item_type, Some(INPUT_TYPE));
    assert_eq!(info.inputs[0].item_count, 7);
    assert_eq!(info.inputs[0].capacity, 20);

    // Check output slot
    assert_eq!(info.outputs.len(), 1);
    assert_eq!(info.outputs[0].item_filter, Some(vec![OUTPUT_TYPE]));
    assert_eq!(info.outputs[0].current_item_type, None);
    assert_eq!(info.outputs[0].item_count, 0);
    assert_eq!(info.outputs[0].capacity, 30);
}

#[test]
fn buffer_info_unfiltered_buffers() {
    let mut fixture = TestFixture::new();
    let (fid, _input_buf, _output_buf) = sample_factory(&mut fixture, 10);

    let info = fixture.arrays.buffer_info(fid, &fixture.buffers).unwrap();

    // sample_factory allocates with None filter
    assert_eq!(info.inputs.len(), 1);
    assert_eq!(info.inputs[0].item_filter, None);
    assert_eq!(info.inputs[0].item_count, 0);

    assert_eq!(info.outputs.len(), 1);
    assert_eq!(info.outputs[0].item_filter, None);
    assert_eq!(info.outputs[0].item_count, 0);
}

#[test]
fn buffer_info_empty_after_resize_to_zero() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 10);

    // Resize to zero buffers
    let slot_config = SlotLimitConfig::unlimited();
    fixture
        .arrays
        .resize_buffers(
            fid,
            0,
            0,
            &mut fixture.buffers,
            &slot_config,
            BufferParams::default(),
        )
        .unwrap();

    let info = fixture.arrays.buffer_info(fid, &fixture.buffers).unwrap();
    assert_eq!(info, FactoryBufferInfo::default());
}

#[test]
fn buffer_info_reflects_recipe_filter_change() {
    let mut fixture = TestFixture::new();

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

    let fid = fixture
        .arrays
        .add_from_config(config, 10, SlotLimitConfigId(0));
    let slot_config = SlotLimitConfig::new(10);
    let input_buf = fixture.buffers.allocate_input_item(
        SlotLimitConfigId(0),
        &slot_config,
        Some(vec![INPUT_TYPE]),
    );
    let output_buf = fixture.buffers.allocate_output_item(
        SlotLimitConfigId(0),
        &slot_config,
        Some(3),
        Some(vec![OUTPUT_TYPE]),
    );
    fixture.arrays.set_input_buffer_ids(fid, vec![input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, vec![output_buf]);

    // Change recipe to different item types
    let new_item: ItemType = 42;
    let new_output: ItemType = 43;
    let new_recipe = Recipe::new(
        vec![ItemBatch {
            item_type: new_item,
            quantity: 1,
        }],
        vec![ItemBatch {
            item_type: new_output,
            quantity: 1,
        }],
    );
    fixture
        .arrays
        .set_recipe(fid, new_recipe, 10, &mut fixture.buffers, 0)
        .unwrap();

    let info = fixture.arrays.buffer_info(fid, &fixture.buffers).unwrap();
    assert_eq!(info.inputs[0].item_filter, Some(vec![new_item]));
    assert_eq!(info.outputs[0].item_filter, Some(vec![new_output]));
}
