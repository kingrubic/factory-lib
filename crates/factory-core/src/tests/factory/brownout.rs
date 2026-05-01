use crate::logistics::buffer::BufferFilter;
use crate::logistics::{
    ConnectionBufferArrays, ConnectionBufferId, SlotLimitConfig, SlotLimitConfigRegistry,
};
use crate::power::{POWER_SCALE, PowerNetwork};
use crate::production::{FactoryArrays, FactoryConfig, Recipe};
use crate::utils::WakeableArrays;
use factory_types::{FactoryId, ItemBatch, ItemType, PowerNetworkId, PowerRole, SlotLimitConfigId};

const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

const INPUT_TYPE: ItemType = 1;
const OUTPUT_TYPE: ItemType = 2;

struct TestFixture {
    arrays: FactoryArrays,
    buffers: ConnectionBufferArrays,
    registry: SlotLimitConfigRegistry,
}

impl TestFixture {
    fn new() -> Self {
        let mut registry = SlotLimitConfigRegistry::new();
        let _ = registry.add(SlotLimitConfig::unlimited());
        Self {
            arrays: FactoryArrays::new(),
            buffers: ConnectionBufferArrays::new(),
            registry,
        }
    }
}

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
        .add_from_config(config, ticks_per_cycle, TEST_CONFIG_ID);
    let input_buf = fixture
        .buffers
        .allocate_input_item(TEST_CONFIG_ID, BufferFilter::Typed(INPUT_TYPE));
    let output_buf = fixture.buffers.allocate_output_item(
        TEST_CONFIG_ID,
        Some(3),
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    fixture.arrays.set_input_buffer_ids(fid, &[input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, &[output_buf]);
    (fid, input_buf, output_buf)
}

fn consumer_factory(
    fixture: &mut TestFixture,
    ticks_per_cycle: u16,
    power: u64,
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
        power_role: PowerRole::Consumer { power },
        power_node_id: None,
        network_id: Some(PowerNetworkId(0)),
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
    };

    let fid = fixture
        .arrays
        .add_from_config(config, ticks_per_cycle, TEST_CONFIG_ID);
    let input_buf = fixture
        .buffers
        .allocate_input_item(TEST_CONFIG_ID, BufferFilter::Typed(INPUT_TYPE));
    let output_buf = fixture.buffers.allocate_output_item(
        TEST_CONFIG_ID,
        Some(3),
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    fixture.arrays.set_input_buffer_ids(fid, &[input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, &[output_buf]);
    (fid, input_buf, output_buf)
}

fn producer_factory(
    fixture: &mut TestFixture,
    ticks_per_cycle: u16,
    power: u64,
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
        power_role: PowerRole::Producer { power },
        power_node_id: None,
        network_id: Some(PowerNetworkId(0)),
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
    };

    let fid = fixture
        .arrays
        .add_from_config(config, ticks_per_cycle, TEST_CONFIG_ID);
    let input_buf = fixture
        .buffers
        .allocate_input_item(TEST_CONFIG_ID, BufferFilter::Typed(INPUT_TYPE));
    let output_buf = fixture.buffers.allocate_output_item(
        TEST_CONFIG_ID,
        Some(3),
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    fixture.arrays.set_input_buffer_ids(fid, &[input_buf]);
    fixture.arrays.set_output_buffer_ids(fid, &[output_buf]);
    (fid, input_buf, output_buf)
}

#[test]
fn scales_factory_progress() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 100);

    fixture.arrays.set_remaining_ticks_in_cycle(fid, 80);
    fixture.arrays.mark_computed(fid, 0);
    fixture.arrays.wake(fid, 1, None);

    let power_delivered = 20 * (POWER_SCALE / 2);
    let _ = fixture.arrays.run_lazy(
        fid,
        20,
        POWER_SCALE / 2,
        power_delivered,
        &[],
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );

    assert_eq!(
        fixture.arrays.remaining_ticks_in_cycle(fid),
        70,
        "At 50% power, 20 elapsed ticks should give 10 effective ticks of progress"
    );
}

#[test]
fn truncation_at_low_elapsed() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 100);

    fixture.arrays.set_remaining_ticks_in_cycle(fid, 80);
    fixture.arrays.mark_computed(fid, 0);
    fixture.arrays.wake(fid, 1, None);

    let power_delivered = POWER_SCALE / 4;
    let _ = fixture.arrays.run_lazy(
        fid,
        1,
        POWER_SCALE / 4,
        power_delivered,
        &[],
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );

    assert_eq!(
        fixture.arrays.remaining_ticks_in_cycle(fid),
        80,
        "At 25% power, 1 elapsed tick should give 0 effective ticks (truncation)"
    );
}

#[test]
fn accumulates_over_elapsed_time() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 100);

    fixture.arrays.set_remaining_ticks_in_cycle(fid, 80);
    fixture.arrays.mark_computed(fid, 0);
    fixture.arrays.wake(fid, 1, None);

    let power_delivered = 4 * (POWER_SCALE / 4);
    let _ = fixture.arrays.run_lazy(
        fid,
        4,
        POWER_SCALE / 4,
        power_delivered,
        &[],
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );

    assert_eq!(
        fixture.arrays.remaining_ticks_in_cycle(fid),
        79,
        "At 25% power, 4 elapsed ticks should give 1 effective tick"
    );
}

#[test]
fn power_fluctuation_during_sleep_uses_accumulated_power() {
    let mut fixture = TestFixture::new();
    let (fid, _, _) = sample_factory(&mut fixture, 200);

    fixture.arrays.set_remaining_ticks_in_cycle(fid, 100);
    fixture.arrays.mark_computed(fid, 0);
    fixture.arrays.set_last_observed_power(fid, 0);
    fixture.arrays.wake(fid, 1, None);

    let power_delivered = 50 * POWER_SCALE + 50 * (POWER_SCALE / 2);
    assert_eq!(power_delivered, 76800);

    let current_satisfaction = POWER_SCALE / 2;
    let _ = fixture.arrays.run_lazy(
        fid,
        100,
        current_satisfaction,
        power_delivered,
        &[],
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );

    assert_eq!(
        fixture.arrays.remaining_ticks_in_cycle(fid),
        25,
        "Factory should receive 75 effective ticks (accumulated from fluctuating power)"
    );
    assert_eq!(
        fixture.arrays.last_observed_power(fid),
        power_delivered,
        "last_observed_power should be updated to current network power_delivered"
    );
}

#[test]
fn consumer_reports_online_when_starting_cycle() {
    let mut fixture = TestFixture::new();
    let network = PowerNetwork::new();
    let networks: Vec<&PowerNetwork> = vec![&network];

    let (fid, input_buf, _) = consumer_factory(&mut fixture, 10, 100);

    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2, fixture.registry.get(TEST_CONFIG_ID));

    assert!(!fixture.arrays.is_online(fid));
    assert_eq!(network.online_consumption(), 0);

    fixture.arrays.wake(fid, 1, None);
    fixture.arrays.run_lazy(
        fid,
        1,
        POWER_SCALE,
        POWER_SCALE,
        &networks,
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );

    assert!(
        fixture.arrays.is_online(fid),
        "consumer should be online after starting cycle"
    );
    assert_eq!(network.online_consumption(), 100);
}

#[test]
fn consumer_reports_offline_when_going_idle() {
    let mut fixture = TestFixture::new();
    let network = PowerNetwork::new();
    let networks: Vec<&PowerNetwork> = vec![&network];

    let (fid, input_buf, _) = consumer_factory(&mut fixture, 1, 100);

    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2, fixture.registry.get(TEST_CONFIG_ID));

    fixture.arrays.wake(fid, 1, None);
    fixture.arrays.run_lazy(
        fid,
        1,
        POWER_SCALE,
        POWER_SCALE,
        &networks,
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );
    assert!(fixture.arrays.is_online(fid));
    assert_eq!(network.online_consumption(), 100);

    fixture.arrays.run_lazy(
        fid,
        2,
        POWER_SCALE,
        2 * POWER_SCALE,
        &networks,
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );
    assert!(fixture.arrays.is_online(fid));

    fixture.arrays.run_lazy(
        fid,
        3,
        POWER_SCALE,
        3 * POWER_SCALE,
        &networks,
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );

    assert!(!fixture.arrays.is_online(fid));
    assert_eq!(network.online_consumption(), 0);
}

#[test]
fn producer_reports_offline_when_going_idle() {
    let mut fixture = TestFixture::new();
    let network = PowerNetwork::new();
    let networks: Vec<&PowerNetwork> = vec![&network];

    let (fid, input_buf, _) = producer_factory(&mut fixture, 1, 500);

    fixture
        .buffers
        .get_mut(input_buf)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2, fixture.registry.get(TEST_CONFIG_ID));

    fixture.arrays.wake(fid, 1, None);
    fixture.arrays.run_lazy(
        fid,
        1,
        POWER_SCALE,
        POWER_SCALE,
        &networks,
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );
    assert!(fixture.arrays.is_online(fid));
    assert_eq!(network.online_fuel_capacity(), 500);

    fixture.arrays.run_lazy(
        fid,
        2,
        POWER_SCALE,
        2 * POWER_SCALE,
        &networks,
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );
    assert!(fixture.arrays.is_online(fid));

    fixture.arrays.run_lazy(
        fid,
        3,
        POWER_SCALE,
        3 * POWER_SCALE,
        &networks,
        &mut fixture.buffers,
        &fixture.registry,
        false,
    );

    assert!(!fixture.arrays.is_online(fid));
    assert_eq!(network.online_fuel_capacity(), 0);
}
