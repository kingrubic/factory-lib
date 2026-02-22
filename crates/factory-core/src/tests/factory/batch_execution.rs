use crate::logistics::ConnectionBufferArrays;
use crate::logistics::buffer::BufferFilter;
use crate::logistics::config::SlotLimitConfig;
use crate::power::POWER_SCALE;
use crate::production::FactoryArrays;
use crate::production::factory::tests::sample_factory_legacy;
use crate::utils::WakeableArrays;
use factory_types::{FactoryId, ItemType, SlotLimitConfigId, Ticks};

const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

const INPUT_TYPE: ItemType = 1;
const OUTPUT_TYPE: ItemType = 2;

fn sample_factory_with_buffers(
    arrays: &mut FactoryArrays,
    buffers: &mut ConnectionBufferArrays,
    ticks_per_cycle: Ticks,
) -> FactoryId {
    let fid = sample_factory_legacy(arrays, ticks_per_cycle);
    let input_buf = buffers.allocate_input_item(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(10),
        BufferFilter::Typed(INPUT_TYPE),
    );
    let output_buf = buffers.allocate_output_item(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(10),
        Some(3),
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    arrays.set_input_buffer_ids(fid, vec![input_buf]);
    arrays.set_output_buffer_ids(fid, vec![output_buf]);
    fid
}

#[test]
fn classification_groups_mid_cycle() {
    let mut arrays = FactoryArrays::new();
    let mut buffers = ConnectionBufferArrays::new();

    let fid0 = sample_factory_with_buffers(&mut arrays, &mut buffers, 10);
    let fid1 = sample_factory_with_buffers(&mut arrays, &mut buffers, 10);

    arrays.set_remaining_ticks_in_cycle(fid0, 5);
    arrays.mark_computed(fid0, 99);
    arrays.wake(fid0, 100);

    arrays.set_remaining_ticks_in_cycle(fid1, 3);
    arrays.mark_computed(fid1, 99);
    arrays.wake(fid1, 100);

    let factory_ids = vec![fid0, fid1];
    let result =
        arrays.classify_batch(
            &factory_ids,
            100,
            |fid| {
                if fid == fid0 { POWER_SCALE } else { 0 }
            },
        );

    assert_eq!(result.mid_cycle.len(), 1);
    assert_eq!(result.mid_cycle[0].0, fid0);
    assert_eq!(result.no_power.len(), 1);
    assert_eq!(result.no_power[0], fid1);
}

#[test]
fn emit_outputs_batch_emits_outputs() {
    let mut arrays = FactoryArrays::new();
    let mut buffers = ConnectionBufferArrays::new();
    let fid = sample_factory_legacy(&mut arrays, 10);

    let output_buffer_id = buffers.allocate_output_item(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(20),
        Some(1),
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

    arrays.set_remaining_ticks_in_cycle(fid, 1);
    arrays.wake(fid, 100);

    let produced = arrays.emit_outputs_batch(&[fid], 100, &mut buffers);

    assert_eq!(produced.len(), 1);
    assert_eq!(produced[0], fid);
    assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);

    let output_buffer = buffers
        .get(output_buffer_id)
        .unwrap()
        .as_output_item()
        .unwrap();
    assert_eq!(output_buffer.buffered_item_count(), 3);
}

#[test]
fn consume_start_batch_consumes_inputs() {
    let mut arrays = FactoryArrays::new();
    let mut buffers = ConnectionBufferArrays::new();
    let fid = sample_factory_legacy(&mut arrays, 5);

    let input_buffer_id = buffers.allocate_input_item(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(20),
        BufferFilter::Typed(INPUT_TYPE),
    );
    let output_buffer_id = buffers.allocate_output_item(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(20),
        Some(1),
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
    arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

    arrays.set_remaining_ticks_in_cycle(fid, 0);
    arrays.wake(fid, 100);
    buffers
        .get_mut(input_buffer_id)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2);

    let started = arrays.consume_start_batch(&[fid], 100, &mut buffers);

    assert_eq!(started.len(), 1);
    assert_eq!(started[0], fid);

    let input_buffer = buffers
        .get(input_buffer_id)
        .unwrap()
        .as_input_item()
        .unwrap();
    assert_eq!(input_buffer.buffered_item_count(), 0);
    assert_eq!(arrays.remaining_ticks_in_cycle(fid), 5);
    assert_eq!(arrays.get_wake_at_tick(fid), 105);
}

#[test]
fn consume_start_batch_one_tick_cycle() {
    let mut arrays = FactoryArrays::new();
    let mut buffers = ConnectionBufferArrays::new();
    let fid = sample_factory_legacy(&mut arrays, 1);

    let input_buffer_id = buffers.allocate_input_item(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(20),
        BufferFilter::Typed(INPUT_TYPE),
    );
    let output_buffer_id = buffers.allocate_output_item(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(20),
        Some(1),
        BufferFilter::Typed(OUTPUT_TYPE),
    );
    arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
    arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

    arrays.set_remaining_ticks_in_cycle(fid, 0);
    arrays.wake(fid, 100);
    buffers
        .get_mut(input_buffer_id)
        .unwrap()
        .as_input_item_mut()
        .unwrap()
        .inc_item_count(INPUT_TYPE, 2);

    let started = arrays.consume_start_batch(&[fid], 100, &mut buffers);

    assert_eq!(started.len(), 1);
    assert_eq!(started[0], fid);
    assert_eq!(arrays.remaining_ticks_in_cycle(fid), 1);

    let output_buffer = buffers
        .get(output_buffer_id)
        .unwrap()
        .as_output_item()
        .unwrap();
    assert_eq!(output_buffer.buffered_item_count(), 0);
    assert_eq!(arrays.get_wake_at_tick(fid), 101);
}
