//! Item-loss reporting on router removal — requires `pub(crate)` access
//! to `SegmentMutation::buffer_stack_put` to seed the router's input
//! stack buffer before the cascade.

use crate::logistics::{SlotLimitConfigRegistry, Stack};
use crate::world::Segment;
use crate::world::mutation::{
    BuilderBeltEndpointRef, BuilderConnectionTarget, BuilderPendingEdgeSpec, RouterSpec,
    StorageSpec,
};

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

/// Removing a router that has items in its stack buffers should report
/// those items in `result.item_loss.router_buffers`.
#[test]
fn remove_router_reports_buffer_item_loss() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let (router_id, _belt_ids) = {
        let mut mutation = segment.begin_mutation();
        let storage1 = mutation.add_storage(StorageSpec::new(100, cfg));
        let storage2 = mutation.add_storage(StorageSpec::new(100, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 1,
            rr_output_count: 0,
        });

        let belt1 = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                storage1, 0,
            )),
            to: BuilderBeltEndpointRef::pending_router_priority(router),
            belt_length: 1000,
            belt_speed: 100,
        });

        let belt2 = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_router_priority(router),
            to: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                storage2, 0,
            )),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default().unwrap();
        let rid = result.router(router).unwrap();
        let b1 = result.belt(belt1).unwrap();
        let b2 = result.belt(belt2).unwrap();
        (rid, vec![b1, b2])
    };

    {
        let input_buffers = segment
            .router_arrays()
            .priority_input_connections(router_id)
            .to_vec();
        assert!(
            !input_buffers.is_empty(),
            "router should have input connections"
        );
        assert!(
            segment
                .connection_buffers()
                .is_input_stack(input_buffers[0]),
            "expected InputStack buffer for router input"
        );
        assert!(
            {
                let mut mutation = segment.begin_mutation();
                mutation.buffer_stack_put(input_buffers[0], Stack::new(1, 7))
            },
            "should accept stack"
        );
    }

    let result = {
        let mut mutation = segment.begin_mutation();
        mutation.remove_router(router_id);
        mutation.commit_default().unwrap()
    };

    assert!(result.item_loss.has_losses());
    assert!(!result.item_loss.router_buffers.is_empty());

    let total_lost: u32 = result
        .item_loss
        .router_buffers
        .iter()
        .filter(|(rid, _)| *rid == router_id)
        .map(|(_, stack)| stack.item_count as u32)
        .sum();
    assert_eq!(total_lost, 7, "should lose 7 items from router buffer");
}
