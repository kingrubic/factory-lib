//! Integration tests for FactoryArrays with ConnectionBufferArrays.
//!
//! These tests verify factory behavior when interacting with input/output buffers,
//! including cycle completion, I/O blocking, and batch operations.

use factory_core::logistics::{ConnectionBufferArrays, ConnectionBufferId};
use factory_core::power::POWER_SCALE;
use factory_core::production::{FactoryArrays, FactoryBatchClassification, FactoryConfig, Recipe};
use factory_core::utils::WakeableArrays;
use factory_types::{FactoryId, ItemBatch, ItemType, PowerRole, Ticks};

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

    let fid = fixture.arrays.add_from_config(config, ticks_per_cycle);

    // Allocate connection buffers
    let input_buf = fixture.buffers.allocate_input_item(10, None);
    let output_buf = fixture.buffers.allocate_output_item(10, 3, None);

    // Set buffer IDs on factory
    fixture.arrays.set_input_buffer_ids(fid, vec![input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, vec![output_buf]);

    (fid, input_buf, output_buf)
}

/// Helper to run a factory for one tick using run_lazy at 100% power.
fn run_tick(fixture: &mut TestFixture, id: FactoryId, tick: Ticks) {
    // Cumulative power at 100% = tick * POWER_SCALE
    let power_delivered = tick * POWER_SCALE;
    fixture.arrays.run_lazy(
        id,
        tick,
        POWER_SCALE,
        power_delivered,
        &[], // networks - empty for tests without power generation
        &mut fixture.buffers,
    );
}

/// Creates a sample factory without buffer connections.
/// Uses add_from_config for tests that only exercise non-I/O behavior.
fn sample_factory_legacy(arrays: &mut FactoryArrays, ticks_per_cycle: Ticks) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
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
        },
        ticks_per_cycle,
    )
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
fn classify_cycle_transition_with_inputs() {
    let mut fixture = TestFixture::new();
    let (fid, input_buf, _) = sample_factory(&mut fixture, 10);

    // Set up transition state: remaining = 0, has inputs
    fixture.arrays.set_remaining_ticks_in_cycle(fid, 0);
    fixture.arrays.mark_computed(fid, 99);

    // Add inputs to satisfy requirements (using connection buffer)
    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2);

    let classification = fixture
        .arrays
        .classify_single(fid, 100, POWER_SCALE, &fixture.buffers);
    assert_eq!(classification, FactoryBatchClassification::CycleTransition);
}

#[test]
fn classify_io_blocked_no_inputs() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 10);

    // Set up I/O blocked state: remaining = 0, no inputs
    fixture.arrays.set_remaining_ticks_in_cycle(fid, 0);
    fixture.arrays.mark_computed(fid, 99);

    let classification = fixture
        .arrays
        .classify_single(fid, 100, POWER_SCALE, &fixture.buffers);
    assert_eq!(classification, FactoryBatchClassification::IOBlocked);
}

#[test]
fn batch_classification_groups_correctly() {
    let mut fixture = TestFixture::new();

    // Create multiple factories in different states
    let (fid0, _, _) = sample_factory(&mut fixture, 10); // Will be mid-cycle
    let (fid1, input_buf1, _) = sample_factory(&mut fixture, 10); // Will be cycle transition (completing+starting)
    let (fid2, _, _) = sample_factory(&mut fixture, 10); // Will be I/O blocked

    // Set up fid0: mid-cycle
    fixture.arrays.set_remaining_ticks_in_cycle(fid0, 5);
    fixture.arrays.mark_computed(fid0, 99);
    fixture.arrays.wake(fid0, 100);

    // Set up fid1: cycle transition (remaining = 1, has inputs for next cycle)
    fixture.arrays.set_remaining_ticks_in_cycle(fid1, 1);
    fixture.arrays.mark_computed(fid1, 99);
    fixture.arrays.wake(fid1, 100);
    fixture
        .buffers
        .get_mut(input_buf1)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2);

    // Set up fid2: I/O blocked (remaining = 0, no inputs)
    fixture.arrays.set_remaining_ticks_in_cycle(fid2, 0);
    fixture.arrays.mark_computed(fid2, 99);
    fixture.arrays.wake(fid2, 100);

    let factory_ids = vec![fid0, fid1, fid2];
    let result =
        fixture
            .arrays
            .classify_batch(&factory_ids, 100, |_| POWER_SCALE, &fixture.buffers);

    // fid0 is mid-cycle without fast-forward, goes to mid_cycle for wake rescheduling
    assert_eq!(result.mid_cycle.len(), 1);
    assert_eq!(result.mid_cycle[0].0, fid0);

    // fid1 is cycle transition (completes and can start)
    assert_eq!(result.cycle_transition.len(), 1);
    assert_eq!(result.cycle_transition[0], fid1);

    assert_eq!(result.io_blocked.len(), 1);
    assert_eq!(result.io_blocked[0], fid2);

    assert!(result.no_power.is_empty());
}

#[test]
fn classify_batch_blocks_if_cannot_start() {
    let mut arrays = FactoryArrays::new();
    let mut buffers = ConnectionBufferArrays::new();
    let fid = sample_factory_legacy(&mut arrays, 5);

    // Allocate input and output buffers (but don't add inputs)
    let input_buffer_id = buffers.allocate_input_item(20, Some(vec![INPUT_TYPE]));
    let output_buffer_id = buffers.allocate_output_item(20, 1, None);
    arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
    arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

    // Set up starting state but without inputs
    arrays.set_remaining_ticks_in_cycle(fid, 0);
    arrays.mark_computed(fid, 99);
    // No inputs added to buffer!

    let result = arrays.classify_batch(&[fid], 100, |_| POWER_SCALE, &buffers);

    // Should be io_blocked, not cycle_transition (no inputs available)
    assert!(result.cycle_transition.is_empty());
    assert_eq!(result.io_blocked.len(), 1);
    assert!(result.io_blocked.contains(&fid));
}

// =========================================================================
// Batch Execution Tests (Factory + Buffer)
// =========================================================================

#[test]
fn emit_outputs_batch_emits_outputs() {
    let mut arrays = FactoryArrays::new();
    let mut buffers = ConnectionBufferArrays::new();
    let fid = sample_factory_legacy(&mut arrays, 10);

    // Allocate output buffer and set on factory
    let output_buffer_id = buffers.allocate_output_item(20, 1, None);
    arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

    // Set up completing state
    arrays.set_remaining_ticks_in_cycle(fid, 1);
    arrays.wake(fid, 100);

    let produced = arrays.emit_outputs_batch(&[fid], 100, &mut buffers);

    // Should have produced output
    assert_eq!(produced.len(), 1);
    assert_eq!(produced[0], fid);

    // Remaining should be 0
    assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);

    // Output buffer should have products
    let output_buffer = buffers
        .get(output_buffer_id)
        .unwrap()
        .as_output_item()
        .unwrap();
    assert_eq!(output_buffer.buffered_item_count(), 3);

    // emit_outputs_batch does NOT schedule wakes - caller handles via consume_start_batch
}

#[test]
fn consume_start_batch_consumes_inputs() {
    let mut arrays = FactoryArrays::new();
    let mut buffers = ConnectionBufferArrays::new();
    let fid = sample_factory_legacy(&mut arrays, 5); // 5-tick cycle

    // Allocate input and output buffers
    let input_buffer_id = buffers.allocate_input_item(20, Some(vec![INPUT_TYPE]));
    let output_buffer_id = buffers.allocate_output_item(20, 1, None);
    arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
    arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

    // Set up starting state
    arrays.set_remaining_ticks_in_cycle(fid, 0);
    arrays.wake(fid, 100);
    // Add inputs to buffer
    buffers
        .get_mut(input_buffer_id)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2);

    let started = arrays.consume_start_batch(&[fid], 100, &mut buffers);

    // Should have started
    assert_eq!(started.len(), 1);
    assert_eq!(started[0], fid);

    // Input buffer should be empty
    let input_buffer = buffers
        .get(input_buffer_id)
        .unwrap()
        .as_input_item()
        .unwrap();
    assert_eq!(input_buffer.buffered_item_count(), 0);

    // Remaining should be ticks_per_cycle = 5 (full cycle, not -1)
    assert_eq!(arrays.remaining_ticks_in_cycle(fid), 5);

    // Wake scheduled for tick 105 (current_tick + ticks_per_cycle)
    assert_eq!(arrays.get_wake_at_tick(fid), 105);
}

#[test]
fn consume_start_batch_one_tick_cycle() {
    let mut arrays = FactoryArrays::new();
    let mut buffers = ConnectionBufferArrays::new();
    let fid = sample_factory_legacy(&mut arrays, 1); // 1-tick cycle

    // Allocate input and output buffers
    let input_buffer_id = buffers.allocate_input_item(20, Some(vec![INPUT_TYPE]));
    let output_buffer_id = buffers.allocate_output_item(20, 1, None);
    arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
    arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

    // Set up starting state
    arrays.set_remaining_ticks_in_cycle(fid, 0);
    arrays.wake(fid, 100);
    // Add inputs to buffer
    buffers
        .get_mut(input_buffer_id)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2);

    let started = arrays.consume_start_batch(&[fid], 100, &mut buffers);

    // Should have started
    assert_eq!(started.len(), 1);
    assert_eq!(started[0], fid);

    // With atomic emit+start, remaining = ticks_per_cycle = 1
    // (no more "immediate production" - emit happens on next tick)
    assert_eq!(arrays.remaining_ticks_in_cycle(fid), 1);

    // Output buffer should NOT have products yet (emit happens next tick)
    let output_buffer = buffers
        .get(output_buffer_id)
        .unwrap()
        .as_output_item()
        .unwrap();
    assert_eq!(output_buffer.buffered_item_count(), 0);

    // Wake scheduled for tick 101 (current_tick + ticks_per_cycle)
    assert_eq!(arrays.get_wake_at_tick(fid), 101);
}

// =========================================================================
// No-Recipe Tests
// =========================================================================

use factory_core::production::{BufferParams, RecipeChangeError};
use factory_types::TICK_NEVER;

#[test]
fn factory_without_recipe_never_wakes() {
    let mut arrays = FactoryArrays::new();

    // Create factory without recipe
    let fid = arrays.add_without_recipe(PowerRole::None, None);

    // Verify it has no recipe
    assert!(arrays.config(fid).unwrap().is_no_recipe());

    // Verify wake_at_tick is TICK_NEVER
    assert_eq!(arrays.get_wake_at_tick(fid), TICK_NEVER);
}

#[test]
fn factory_without_recipe_classifies_as_no_recipe() {
    let mut fixture = TestFixture::new();

    // Create factory without recipe
    let fid = fixture.arrays.add_without_recipe(PowerRole::None, None);

    // Classify it
    let classification = fixture.arrays.classify_single(
        fid,
        100,         // current_tick
        POWER_SCALE, // full power
        &fixture.buffers,
    );

    assert_eq!(classification, FactoryBatchClassification::NoRecipe);
}

#[test]
fn set_recipe_activates_factory() {
    let mut fixture = TestFixture::new();

    // Create factory without recipe
    let fid = fixture.arrays.add_without_recipe(PowerRole::None, None);
    assert!(fixture.arrays.config(fid).unwrap().is_no_recipe());
    assert_eq!(fixture.arrays.get_wake_at_tick(fid), TICK_NEVER);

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
        10, // ticks_per_cycle
        &mut fixture.buffers,
        BufferParams::default(),
        100, // current_tick
    );

    assert!(result.is_ok());
    let set_result = result.unwrap();

    // Verify buffers were allocated
    assert_eq!(set_result.input_buffers.len(), 1);
    assert_eq!(set_result.output_buffers.len(), 1);

    // Verify factory now has recipe
    assert!(!fixture.arrays.config(fid).unwrap().is_no_recipe());

    // Verify wake is scheduled for next tick
    assert_eq!(fixture.arrays.get_wake_at_tick(fid), 101);
}

#[test]
fn set_recipe_on_factory_with_recipe_fails() {
    let mut fixture = TestFixture::new();

    // Create factory with recipe
    let (fid, _, _) = sample_factory(&mut fixture, 10);

    // Try to set another recipe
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
        BufferParams::default(),
        100,
    );

    assert!(matches!(result, Err(RecipeChangeError::AlreadyHasRecipe)));
}

#[test]
fn clear_recipe_stops_factory() {
    let mut fixture = TestFixture::new();

    // Create factory with recipe
    let (fid, input_buf, output_buf) = sample_factory(&mut fixture, 10);

    // Add some items to input buffer
    let input_buffer = fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap();
    input_buffer.inc_item_count(INPUT_TYPE, 5);

    // Clear the recipe
    let result = fixture.arrays.clear_recipe(fid, &mut fixture.buffers);

    assert!(result.is_ok());
    let change_result = result.unwrap();

    // Verify items were displaced
    assert_eq!(change_result.displaced_inputs.len(), 1);
    assert_eq!(change_result.displaced_inputs[0].item_type, INPUT_TYPE);
    assert_eq!(change_result.displaced_inputs[0].count, 5);

    // Verify buffers were removed
    assert_eq!(change_result.removed_inputs.len(), 1);
    assert_eq!(change_result.removed_outputs.len(), 1);
    assert_eq!(change_result.removed_inputs[0], input_buf);
    assert_eq!(change_result.removed_outputs[0], output_buf);

    // Verify factory now has no recipe
    assert!(fixture.arrays.config(fid).unwrap().is_no_recipe());

    // Verify wake is TICK_NEVER
    assert_eq!(fixture.arrays.get_wake_at_tick(fid), TICK_NEVER);
}

#[test]
fn clear_recipe_on_factory_without_recipe_fails() {
    let mut fixture = TestFixture::new();

    // Create factory without recipe
    let fid = fixture.arrays.add_without_recipe(PowerRole::None, None);

    // Try to clear recipe
    let result = fixture.arrays.clear_recipe(fid, &mut fixture.buffers);

    assert!(matches!(result, Err(RecipeChangeError::NoRecipeToChange)));
}

#[test]
fn power_role_preserved_through_recipe_lifecycle() {
    let mut fixture = TestFixture::new();

    // Create factory without recipe but with power role
    let fid = fixture
        .arrays
        .add_without_recipe(PowerRole::Consumer { watts: 100 }, None);

    // Verify power role is set
    assert_eq!(
        fixture.arrays.config(fid).unwrap().power_role,
        PowerRole::Consumer { watts: 100 }
    );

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
            BufferParams::default(),
            100,
        )
        .unwrap();

    // Verify power role is still set
    assert_eq!(
        fixture.arrays.config(fid).unwrap().power_role,
        PowerRole::Consumer { watts: 100 }
    );

    // Clear the recipe
    fixture
        .arrays
        .clear_recipe(fid, &mut fixture.buffers)
        .unwrap();

    // Verify power role is still preserved
    assert_eq!(
        fixture.arrays.config(fid).unwrap().power_role,
        PowerRole::Consumer { watts: 100 }
    );
}
