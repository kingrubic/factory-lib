//! Disconnecting a belt from a router with a buffered item should report
//! the loss. Requires `pub(crate)` access to
//! `SegmentMutation::buffer_stack_put` to seed the connection buffer.

use crate::logistics::{BufferRef, Stack};
use crate::world::Segment;
use crate::world::mutation::{BeltEnd, BeltEndpointRef, PendingEdgeSpec, RouterSpec};
use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE, ItemType};

const ITEM_A: ItemType = 1;
const BELT_LENGTH: BeltDistance = ITEM_SIZE as BeltDistance * 10;
const BELT_SPEED: BeltSpeed = ITEM_SIZE as BeltSpeed;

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

#[test]
fn disconnect_belt_from_router_reports_buffered_item() {
    let mut segment = empty_segment();

    let (router_id, belt_id) = {
        let mut mutation = segment.begin_mutation();

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });

        let belt = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let result = mutation.commit_default().unwrap();
        (result.router(router).unwrap(), result.belt(belt).unwrap())
    };

    {
        let edge = segment
            .graph_edges()
            .iter()
            .find(|e| e.belt == belt_id)
            .unwrap();
        let buffer_id = match edge.to_buffer() {
            Some(BufferRef::Buffer(id)) => id,
            _ => panic!("expected a connection buffer on the belt's sink"),
        };
        {
            let mut mutation = segment.begin_mutation();
            assert!(mutation.buffer_stack_put(
                buffer_id,
                Stack {
                    item_type: ITEM_A,
                    item_count: 5
                }
            ));
        }
    }

    let commit_result = {
        let mut mutation = segment.begin_mutation();
        mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
        mutation.commit_default().unwrap()
    };

    assert!(commit_result.item_loss.has_losses());
    assert_eq!(commit_result.item_loss.router_buffers.len(), 1);
    let (lost_router, lost_stack) = &commit_result.item_loss.router_buffers[0];
    assert_eq!(*lost_router, router_id);
    assert_eq!(lost_stack.item_type, ITEM_A);
    assert_eq!(lost_stack.item_count, 5);
}
