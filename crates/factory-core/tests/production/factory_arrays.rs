//! Integration tests for FactoryArrays with ConnectionBufferArrays.
//!
//! These tests verify factory behavior when interacting with input/output buffers,
//! including cycle completion, I/O blocking, and batch operations.

use factory_core::fluid::FluidBuffers;
use factory_core::logistics::buffer::BufferFilter;
use factory_core::logistics::{
    ConnectionBufferArrays, ConnectionBufferId, SlotLimitConfig, SlotLimitConfigRegistry,
};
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
    fluid_buffers: FluidBuffers,
    registry: SlotLimitConfigRegistry,
}

impl TestFixture {
    fn new() -> Self {
        let mut registry = SlotLimitConfigRegistry::new();
        let _ = registry.add(SlotLimitConfig::new(10));
        Self {
            arrays: FactoryArrays::new(),
            buffers: ConnectionBufferArrays::new(),
            fluid_buffers: FluidBuffers::new(),
            registry,
        }
    }
}

/// Creates a sample factory with buffer-based connections.
/// Returns (factory_id, input_buffer_id, output_buffer_id).
fn sample_factory(
    fixture: &mut TestFixture,
    ticks_per_cycle: u16,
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
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
    };

    let fid = fixture
        .arrays
        .add_from_config(config, ticks_per_cycle, SlotLimitConfigId(0));

    // Allocate connection buffers
    let input_buf = fixture
        .buffers
        .allocate_input_item(SlotLimitConfigId(0), BufferFilter::Typed(INPUT_TYPE));
    let output_buf = fixture.buffers.allocate_output_item(
        SlotLimitConfigId(0),
        Some(3),
        BufferFilter::Typed(OUTPUT_TYPE),
    );

    // Set buffer IDs on factory
    fixture.arrays.set_input_buffer_ids(fid, &[input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, &[output_buf]);

    (fid, input_buf, output_buf)
}

/// Helper to run a factory for one tick using run_lazy at 100% power.
fn run_tick(fixture: &mut TestFixture, id: FactoryId, tick: Ticks) {
    // Cumulative power at 100% = tick * POWER_SCALE
    let power_delivered = tick as u64 * POWER_SCALE;
    fixture.arrays.run_lazy(
        id,
        tick,
        POWER_SCALE,
        power_delivered,
        &[], // networks - empty for tests without power generation
        &mut fixture.buffers,
        &fixture.registry,
        false,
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
    assert!(fixture.buffers.is_empty_buffer(output_buf));

    // Add inputs but fill output buffer so we cannot start (need 3 output slots, only 2 free).
    fixture
        .buffers
        .inc_item_count(input_buf, INPUT_TYPE, 2, &fixture.registry);
    fixture
        .buffers
        .inc_item_count(output_buf, OUTPUT_TYPE, 8, &fixture.registry); // limit=10, need 3, only 2 free

    // Wake factory to process
    fixture.arrays.wake(fid, 1, None);

    for tick in 5..10 {
        run_tick(&mut fixture, fid, tick);
    }
    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 0);
    assert_eq!(fixture.buffers.buffered_item_count(input_buf), 2); // inputs not consumed
    assert_eq!(fixture.buffers.buffered_item_count(output_buf), 8); // output unchanged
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
        .inc_item_count(input_buf, INPUT_TYPE, 2, &fixture.registry);

    // Tick 0: Start cycle, consume inputs, remaining = ticks_per_cycle = 3
    run_tick(&mut fixture, fid, 0);
    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 3);
    assert!(fixture.buffers.is_empty_buffer(output_buf));
    assert_eq!(fixture.buffers.buffered_item_count(input_buf), 0);

    // Tick 1: Fast-forward (1 tick) + tick progress (1), remaining = 3-1-1 = 1
    run_tick(&mut fixture, fid, 1);
    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 1);
    assert!(fixture.buffers.is_empty_buffer(output_buf));

    // Tick 2: Fast-forward completes cycle, emit outputs
    run_tick(&mut fixture, fid, 2);
    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 0);
    assert_eq!(fixture.buffers.buffered_item_count(output_buf), 3);
}

#[test]
fn runs_multiple_cycles_when_resources_allow() {
    let mut fixture = TestFixture::new();
    let (fid, input_buf, output_buf) = sample_factory(&mut fixture, 2);
    // Enough inputs for two cycles.
    fixture
        .buffers
        .inc_item_count(input_buf, INPUT_TYPE, 4, &fixture.registry);

    for tick in 0..4 {
        run_tick(&mut fixture, fid, tick);
    }

    assert_eq!(fixture.arrays.remaining_ticks_in_cycle(fid), 0);
    assert_eq!(fixture.buffers.buffered_item_count(output_buf), 6);
    assert!(fixture.buffers.is_empty_buffer(input_buf));
}

// =========================================================================
// Batch Classification Tests (Factory + Buffer)
// =========================================================================

#[test]
fn has_output_space_with_fixture() {
    let mut fixture = TestFixture::new();
    let (fid, _, output_buf) = sample_factory(&mut fixture, 10);

    // Output buffer starts empty → has space
    assert!(
        fixture
            .arrays
            .has_output_space(fid, &fixture.buffers, &fixture.registry)
    );

    // Fill the output buffer → no space
    // OUTPUT_TYPE and capacity depend on the fixture setup
    fixture
        .buffers
        .inc_item_count(output_buf, OUTPUT_TYPE, 20, &fixture.registry); // Fill to capacity
    assert!(
        !fixture
            .arrays
            .has_output_space(fid, &fixture.buffers, &fixture.registry)
    );
}

#[test]
fn has_inputs_available_with_fixture() {
    let mut fixture = TestFixture::new();
    let (fid, input_buf, _) = sample_factory(&mut fixture, 10);

    // No inputs → false
    assert!(!fixture.arrays.has_inputs_available(fid, &fixture.buffers));

    // Add inputs → true
    fixture
        .buffers
        .inc_item_count(input_buf, INPUT_TYPE, 2, &fixture.registry);
    assert!(fixture.arrays.has_inputs_available(fid, &fixture.buffers));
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
    let buffer_params = BufferParams::default();
    fixture
        .arrays
        .resize_buffers(fid, 1, 1, &mut fixture.buffers, buffer_params)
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
    let result = fixture.arrays.set_recipe(
        fid,
        recipe,
        10,
        &mut fixture.buffers,
        &mut fixture.fluid_buffers,
        &[],
        100,
    );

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
    let result = fixture.arrays.set_recipe(
        fid,
        recipe,
        10,
        &mut fixture.buffers,
        &mut fixture.fluid_buffers,
        &[],
        100,
    );

    assert!(result.is_ok());
}

#[test]
fn clear_recipe_stops_factory() {
    let mut fixture = TestFixture::new();

    // Create factory with recipe
    let (fid, input_buf, _output_buf) = sample_factory(&mut fixture, 10);

    // Add some items to input buffer
    fixture
        .buffers
        .inc_item_count(input_buf, INPUT_TYPE, 5, &fixture.registry);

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
    assert_eq!(fixture.buffers.buffered_item_count(input_buf), 5);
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
        PowerRole::Consumer { power: 100 },
        None,
        SlotLimitConfigId(0),
    );

    // Verify power role is set
    assert_eq!(
        fixture.arrays.config(fid).unwrap().power_role,
        PowerRole::Consumer { power: 100 }
    );

    // Allocate buffers first
    let buffer_params = BufferParams::default();
    fixture
        .arrays
        .resize_buffers(fid, 1, 1, &mut fixture.buffers, buffer_params)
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
        .set_recipe(
            fid,
            recipe,
            10,
            &mut fixture.buffers,
            &mut fixture.fluid_buffers,
            &[],
            100,
        )
        .unwrap();

    // Verify power role is still set
    assert_eq!(
        fixture.arrays.config(fid).unwrap().power_role,
        PowerRole::Consumer { power: 100 }
    );

    // Clear the recipe
    fixture.arrays.clear_recipe(fid).unwrap();

    // Verify power role is still preserved
    assert_eq!(
        fixture.arrays.config(fid).unwrap().power_role,
        PowerRole::Consumer { power: 100 }
    );
}

// =========================================================================
// Buffer Info Tests
// =========================================================================

#[test]
fn buffer_info_returns_none_for_invalid_factory() {
    let fixture = TestFixture::new();
    let bad_id = FactoryId::new(99);
    assert!(
        fixture
            .arrays
            .buffer_info(bad_id, &fixture.buffers, &fixture.registry)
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
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
    };

    // Register dedicated input/output configs so the buffer capacities
    // resolve to the values this test asserts on. Buffers carry only the
    // config id; the actual limit is fetched from the registry at runtime.
    let input_config_id = fixture.registry.add(SlotLimitConfig::new(20));
    let output_config_id = fixture.registry.add(SlotLimitConfig::new(30));

    let fid = fixture.arrays.add_from_config(config, 10, input_config_id);

    let input_buf = fixture
        .buffers
        .allocate_input_item(input_config_id, BufferFilter::Typed(INPUT_TYPE));
    let output_buf = fixture.buffers.allocate_output_item(
        output_config_id,
        Some(5),
        BufferFilter::Typed(OUTPUT_TYPE),
    );

    fixture.arrays.set_input_buffer_ids(fid, &[input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, &[output_buf]);

    // Add some items to the input buffer
    fixture
        .buffers
        .inc_item_count(input_buf, INPUT_TYPE, 7, &fixture.registry);

    let info = fixture
        .arrays
        .buffer_info(fid, &fixture.buffers, &fixture.registry)
        .unwrap();

    // Check input slot
    assert_eq!(info.inputs.len(), 1);
    assert_eq!(info.inputs[0].filter, BufferFilter::Typed(INPUT_TYPE));
    assert_eq!(info.inputs[0].current_item_type, Some(INPUT_TYPE));
    assert_eq!(info.inputs[0].item_count, 7);
    assert_eq!(info.inputs[0].capacity, 20);

    // Check output slot
    assert_eq!(info.outputs.len(), 1);
    assert_eq!(info.outputs[0].filter, BufferFilter::Typed(OUTPUT_TYPE));
    assert_eq!(info.outputs[0].current_item_type, None);
    assert_eq!(info.outputs[0].item_count, 0);
    assert_eq!(info.outputs[0].capacity, 30);
}

#[test]
fn buffer_info_unfiltered_buffers() {
    let mut fixture = TestFixture::new();
    let (fid, _input_buf, _output_buf) = sample_factory(&mut fixture, 10);

    let info = fixture
        .arrays
        .buffer_info(fid, &fixture.buffers, &fixture.registry)
        .unwrap();

    // sample_factory allocates with Typed filters
    assert_eq!(info.inputs.len(), 1);
    assert_eq!(info.inputs[0].filter, BufferFilter::Typed(INPUT_TYPE));
    assert_eq!(info.inputs[0].item_count, 0);

    assert_eq!(info.outputs.len(), 1);
    assert_eq!(info.outputs[0].filter, BufferFilter::Typed(OUTPUT_TYPE));
    assert_eq!(info.outputs[0].item_count, 0);
}

#[test]
fn buffer_info_empty_after_resize_to_zero() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 10);

    // Clear recipe first — resize below active recipe is now rejected
    fixture.arrays.clear_recipe(fid).unwrap();

    // Resize to zero buffers
    fixture
        .arrays
        .resize_buffers(fid, 0, 0, &mut fixture.buffers, BufferParams::default())
        .unwrap();

    let info = fixture
        .arrays
        .buffer_info(fid, &fixture.buffers, &fixture.registry)
        .unwrap();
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
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
    };

    let fid = fixture
        .arrays
        .add_from_config(config, 10, SlotLimitConfigId(0));
    let input_buf = fixture
        .buffers
        .allocate_input_item(SlotLimitConfigId(0), BufferFilter::Typed(INPUT_TYPE));
    let output_buf = fixture.buffers.allocate_output_item(
        SlotLimitConfigId(0),
        Some(3),
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    fixture.arrays.set_input_buffer_ids(fid, &[input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, &[output_buf]);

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
        .set_recipe(
            fid,
            new_recipe,
            10,
            &mut fixture.buffers,
            &mut fixture.fluid_buffers,
            &[],
            0,
        )
        .unwrap();

    let info = fixture
        .arrays
        .buffer_info(fid, &fixture.buffers, &fixture.registry)
        .unwrap();
    assert_eq!(info.inputs[0].filter, BufferFilter::Typed(new_item));
    assert_eq!(info.outputs[0].filter, BufferFilter::Typed(new_output));
}
