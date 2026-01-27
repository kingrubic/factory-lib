//! Integration tests for factory behavior under brownout conditions.
//!
//! These tests verify that factories correctly scale their progress based on
//! power satisfaction levels, including partial power and power fluctuations.

use factory_core::logistics::{Buffer, ConnectionBufferArrays, ConnectionBufferId};
use factory_core::power::{POWER_SCALE, PowerNetwork};
use factory_core::production::{FactoryArrays, FactoryConfig, Recipe};
use factory_core::utils::WakeableArrays;
use factory_types::{FactoryId, ItemBatch, ItemType, PowerNetworkId, PowerRole, Ticks};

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

// =========================================================================
// Brownout Tests (Power + Factory)
// =========================================================================

#[test]
fn brownout_scales_factory_progress() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 100); // 100-tick cycle

    // Start mid-cycle with remaining=80
    fixture.arrays.set_remaining_ticks_in_cycle(fid, 80);
    fixture.arrays.mark_computed(fid, 0);
    fixture.arrays.wake(fid, 1);

    // At 50% power, 20 elapsed ticks should give 10 effective ticks
    // power_received = 20 * 512 = 10240, effective = 10240 >> 10 = 10
    let power_delivered = 20 * (POWER_SCALE / 2);
    let _ = fixture.arrays.run_lazy(
        fid,
        20,
        POWER_SCALE / 2,
        power_delivered,
        &[],
        &mut fixture.buffers,
    );

    // remaining should be 80 - 10 = 70
    assert_eq!(
        fixture.arrays.remaining_ticks_in_cycle(fid),
        70,
        "At 50% power, 20 elapsed ticks should give 10 effective ticks of progress"
    );
}

#[test]
fn brownout_truncation_at_low_elapsed() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 100);

    // Start mid-cycle
    fixture.arrays.set_remaining_ticks_in_cycle(fid, 80);
    fixture.arrays.mark_computed(fid, 0);
    fixture.arrays.wake(fid, 1);

    // At 25% power (256/1024), 1 elapsed tick gives 0 effective ticks
    // power_received = 256, effective = 256 >> 10 = 0
    let power_delivered = POWER_SCALE / 4;
    let _ = fixture.arrays.run_lazy(
        fid,
        1,
        POWER_SCALE / 4,
        power_delivered,
        &[],
        &mut fixture.buffers,
    );

    // No progress made due to truncation (need 4 ticks to accumulate 1 effective)
    assert_eq!(
        fixture.arrays.remaining_ticks_in_cycle(fid),
        80,
        "At 25% power, 1 elapsed tick should give 0 effective ticks (truncation)"
    );
}

#[test]
fn brownout_accumulates_over_elapsed_time() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 100);

    // Start mid-cycle
    fixture.arrays.set_remaining_ticks_in_cycle(fid, 80);
    fixture.arrays.mark_computed(fid, 0);
    fixture.arrays.wake(fid, 1);

    // At 25% power (256/1024), 4 elapsed ticks should give 1 effective tick
    // power_received = 4 * 256 = 1024, effective = 1024 >> 10 = 1
    let power_delivered = 4 * (POWER_SCALE / 4);
    let _ = fixture.arrays.run_lazy(
        fid,
        4,
        POWER_SCALE / 4,
        power_delivered,
        &[],
        &mut fixture.buffers,
    );

    // remaining should be 80 - 1 = 79
    assert_eq!(
        fixture.arrays.remaining_ticks_in_cycle(fid),
        79,
        "At 25% power, 4 elapsed ticks should give 1 effective tick"
    );
}

#[test]
fn power_fluctuation_during_sleep_uses_accumulated_power() {
    // This test verifies the key benefit of accumulator-based power accounting:
    // A factory sleeping through a power fluctuation receives the EXACT accumulated
    // power, not just (elapsed × current_satisfaction).
    //
    // Scenario: Factory sleeps for 100 ticks total
    // - First 50 ticks: 100% power (satisfaction = 1024)
    // - Next 50 ticks: 50% power (satisfaction = 512)
    //
    // With accumulator: power_received = (50 × 1024) + (50 × 512) = 76800
    //                   effective_ticks = 76800 >> 10 = 75
    //
    // Old approach (current satisfaction only): would give 50 or 100 depending on timing

    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 200); // 200-tick cycle

    // Start mid-cycle with remaining=100
    fixture.arrays.set_remaining_ticks_in_cycle(fid, 100);
    fixture.arrays.mark_computed(fid, 0);
    fixture.arrays.set_last_observed_power(fid, 0); // Start with 0 observed power
    fixture.arrays.wake(fid, 1);

    // Simulate: 50 ticks at 100% + 50 ticks at 50%
    // Accumulated power = (50 × 1024) + (50 × 512) = 51200 + 25600 = 76800
    let power_delivered = 50 * POWER_SCALE + 50 * (POWER_SCALE / 2);
    assert_eq!(power_delivered, 76800);

    // Current satisfaction is 50% (what it is NOW, not what it was during sleep)
    let current_satisfaction = POWER_SCALE / 2;

    // Run at tick 100
    let _ = fixture.arrays.run_lazy(
        fid,
        100,
        current_satisfaction,
        power_delivered,
        &[],
        &mut fixture.buffers,
    );

    // effective_ticks = 76800 >> 10 = 75
    // remaining should be 100 - 75 = 25
    assert_eq!(
        fixture.arrays.remaining_ticks_in_cycle(fid),
        25,
        "Factory should receive 75 effective ticks (accumulated from fluctuating power), not 50 (current satisfaction only)"
    );

    // Also verify that last_observed_power was updated
    assert_eq!(
        fixture.arrays.last_observed_power(fid),
        power_delivered,
        "last_observed_power should be updated to current network power_delivered"
    );
}

// =========================================================================
// Consumer Online/Offline Reporting Tests
// =========================================================================

/// Creates a consumer factory attached to network index 0.
/// Returns (factory_id, input_buffer_id, output_buffer_id).
fn consumer_factory(
    fixture: &mut TestFixture,
    ticks_per_cycle: Ticks,
    watts: u64,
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
        power_role: PowerRole::Consumer { watts },
        power_node_id: None,
        network_id: Some(PowerNetworkId(0)),
    };

    let fid = fixture.arrays.add_from_config(config, ticks_per_cycle);

    let input_buf = fixture.buffers.allocate_input_item(10, None);
    let output_buf = fixture.buffers.allocate_output_item(10, 3, None);

    fixture.arrays.set_input_buffer_ids(fid, vec![input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, vec![output_buf]);

    (fid, input_buf, output_buf)
}

/// Creates a producer factory attached to network index 0.
/// Returns (factory_id, input_buffer_id, output_buffer_id).
fn producer_factory(
    fixture: &mut TestFixture,
    ticks_per_cycle: Ticks,
    watts: u64,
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
        power_role: PowerRole::Producer { watts },
        power_node_id: None,
        network_id: Some(PowerNetworkId(0)),
    };

    let fid = fixture.arrays.add_from_config(config, ticks_per_cycle);

    let input_buf = fixture.buffers.allocate_input_item(10, None);
    let output_buf = fixture.buffers.allocate_output_item(10, 3, None);

    fixture.arrays.set_input_buffer_ids(fid, vec![input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, vec![output_buf]);

    (fid, input_buf, output_buf)
}

#[test]
fn consumer_reports_online_when_starting_cycle() {
    let mut fixture = TestFixture::new();
    let network = PowerNetwork::new();
    let networks: Vec<&PowerNetwork> = vec![&network];

    let (fid, input_buf, _output_buf) = consumer_factory(&mut fixture, 10, 100);

    // Provide inputs so the factory can start
    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .buffer_push(INPUT_TYPE, 2);

    assert!(!fixture.arrays.is_online(fid));
    assert_eq!(network.online_consumption(), 0);

    // Wake and run
    fixture.arrays.wake(fid, 1);
    fixture.arrays.run_lazy(
        fid,
        1,
        POWER_SCALE,
        POWER_SCALE,
        &networks,
        &mut fixture.buffers,
    );

    assert!(
        fixture.arrays.is_online(fid),
        "consumer should be online after starting cycle"
    );
    assert_eq!(
        network.online_consumption(),
        100,
        "network should reflect consumer's watts"
    );
}

#[test]
fn consumer_reports_offline_when_going_idle() {
    let mut fixture = TestFixture::new();
    let network = PowerNetwork::new();
    let networks: Vec<&PowerNetwork> = vec![&network];

    let (fid, input_buf, _output_buf) = consumer_factory(&mut fixture, 1, 100);

    // Provide inputs for exactly one cycle
    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .buffer_push(INPUT_TYPE, 2);

    // Start cycle at tick 1
    fixture.arrays.wake(fid, 1);
    fixture.arrays.run_lazy(
        fid,
        1,
        POWER_SCALE,
        POWER_SCALE,
        &networks,
        &mut fixture.buffers,
    );
    assert!(fixture.arrays.is_online(fid));
    assert_eq!(network.online_consumption(), 100);

    // Tick 2: cycle completes, emits outputs, wakes for tick 3
    fixture.arrays.run_lazy(
        fid,
        2,
        POWER_SCALE,
        2 * POWER_SCALE,
        &networks,
        &mut fixture.buffers,
    );
    assert!(
        fixture.arrays.is_online(fid),
        "consumer still online after completing cycle"
    );

    // Tick 3: tries to start new cycle but no inputs → goes idle
    fixture.arrays.run_lazy(
        fid,
        3,
        POWER_SCALE,
        3 * POWER_SCALE,
        &networks,
        &mut fixture.buffers,
    );

    assert!(
        !fixture.arrays.is_online(fid),
        "consumer should be offline after going idle"
    );
    assert_eq!(
        network.online_consumption(),
        0,
        "network should reflect consumer went offline"
    );
}

#[test]
fn producer_reports_offline_when_going_idle() {
    let mut fixture = TestFixture::new();
    let network = PowerNetwork::new();
    let networks: Vec<&PowerNetwork> = vec![&network];

    let (fid, input_buf, _output_buf) = producer_factory(&mut fixture, 1, 500);

    // Provide inputs for exactly one cycle
    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .buffer_push(INPUT_TYPE, 2);

    // Start cycle at tick 1
    fixture.arrays.wake(fid, 1);
    fixture.arrays.run_lazy(
        fid,
        1,
        POWER_SCALE,
        POWER_SCALE,
        &networks,
        &mut fixture.buffers,
    );
    assert!(fixture.arrays.is_online(fid));
    assert_eq!(network.online_fuel_capacity(), 500);

    // Tick 2: cycle completes, emits outputs, wakes for tick 3
    fixture.arrays.run_lazy(
        fid,
        2,
        POWER_SCALE,
        2 * POWER_SCALE,
        &networks,
        &mut fixture.buffers,
    );
    assert!(
        fixture.arrays.is_online(fid),
        "producer still online after completing cycle"
    );

    // Tick 3: tries to start new cycle but no inputs → goes idle
    fixture.arrays.run_lazy(
        fid,
        3,
        POWER_SCALE,
        3 * POWER_SCALE,
        &networks,
        &mut fixture.buffers,
    );

    assert!(
        !fixture.arrays.is_online(fid),
        "producer should be offline after going idle"
    );
    assert_eq!(
        network.online_fuel_capacity(),
        0,
        "network should reflect producer went offline"
    );
}
