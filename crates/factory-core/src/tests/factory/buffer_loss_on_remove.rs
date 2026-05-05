//! Item-loss reporting on factory removal — requires `pub(crate)` access
//! to `SegmentMutation::buffer_inc_item_count` to seed the input/output
//! connection buffers before the cascade.

use crate::logistics::SlotLimitConfigRegistry;
use crate::world::Segment;
use crate::world::mutation::FactorySpec;
use factory_types::ItemBatch;

fn empty_segment() -> Segment {
    Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    )
}

/// Removing a factory that has items in its input/output buffers should report
/// those items in `result.item_loss.factory_buffers`.
#[test]
fn remove_factory_reports_buffer_item_loss() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let factory_id = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            60,
            1,
            1,
            cfg,
        ));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    {
        let input_ids = segment
            .factory_arrays()
            .input_buffer_ids(factory_id)
            .to_vec();
        assert!(!input_ids.is_empty(), "factory should have input buffers");
        assert!(
            segment.connection_buffers().is_input_item(input_ids[0]),
            "expected InputItem buffer for factory input"
        );
        let leftover = {
            let mut mutation = segment.begin_mutation();
            mutation
                .buffer_inc_item_count(input_ids[0], 1, 5, &registry)
                .unwrap()
        };
        assert_eq!(leftover, 0, "should accept all items");
    }

    {
        let output_ids = segment
            .factory_arrays()
            .output_buffer_ids(factory_id)
            .to_vec();
        assert!(!output_ids.is_empty(), "factory should have output buffers");
        assert!(
            segment.connection_buffers().is_output_item(output_ids[0]),
            "expected OutputItem buffer for factory output"
        );
        let leftover = {
            let mut mutation = segment.begin_mutation();
            mutation
                .buffer_inc_item_count(output_ids[0], 2, 3, &registry)
                .unwrap()
        };
        assert_eq!(leftover, 0, "should accept all items");
    }

    let result = {
        let mut mutation = segment.begin_mutation();
        mutation.remove_factory(factory_id);
        mutation.commit_default().unwrap()
    };

    assert!(result.item_loss.has_losses());
    assert_eq!(result.item_loss.factory_buffers.len(), 1);
    let (lost_factory_id, lost_stacks) = &result.item_loss.factory_buffers[0];
    assert_eq!(*lost_factory_id, factory_id);

    let total_lost: u32 = lost_stacks.iter().map(|s| s.item_count as u32).sum();
    assert_eq!(total_lost, 8, "should lose 5 input + 3 output items");
}
