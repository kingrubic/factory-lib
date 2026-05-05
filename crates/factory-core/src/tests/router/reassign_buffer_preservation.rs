//! Reassigning a router port should preserve the contents of any
//! attached connection buffer. Requires `pub(crate)` access to
//! `SegmentMutation::buffer_stack_put` to seed the buffer pre-reassign.

use crate::logistics::router::{RouterPortKind, RouterPortSlot};
use crate::logistics::{BufferRef, SlotLimitConfigRegistry, Stack, StackSizeConfig};
use crate::world::Segment;
use crate::world::mutation::{
    BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, RouterSpec, StorageSpec,
};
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

fn run_segment(segment: &mut Segment, ticks: u32) {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    for _ in 0..ticks {
        segment.prepare_sync_bitmaps();
        segment.run(&[], &config, &registry);
    }
}

#[test]
fn reassign_preserves_buffer_contents() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create: source_storage → belt → router (1 RR input, 1 priority output) → belt → dest_storage
    let (router_id, input_belt_id) = {
        let mut mutation = segment.begin_mutation();

        let source = mutation.add_storage(StorageSpec::new(1000, cfg));
        let dest = mutation.add_storage(StorageSpec::new(1000, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 0,
            rr_input_count: 1,
            priority_output_count: 1,
            rr_output_count: 0,
        });

        let input_belt = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
            to: BeltEndpointRef::pending_router_rr(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_router_priority(router),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest, 0)),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let result = mutation.commit_default().unwrap();
        (
            result.router(router).unwrap(),
            result.belt(input_belt).unwrap(),
        )
    };

    let buffer_id = {
        let edge = segment
            .graph_edges()
            .iter()
            .find(|e| e.belt == input_belt_id)
            .unwrap();
        match edge.to_buffer() {
            Some(BufferRef::Buffer(id)) => id,
            _ => panic!("expected connection buffer"),
        }
    };
    {
        let mut mutation = segment.begin_mutation();
        assert!(mutation.buffer_stack_put(buffer_id, Stack::new(ITEM_A, 5)));
    }

    assert_eq!(
        segment
            .connection_buffers()
            .buffer_stack(buffer_id)
            .map(|s| s.item_type),
        Some(ITEM_A),
    );

    // Reassign RR input → Priority input
    {
        let mut mutation = segment.begin_mutation();
        mutation.reassign_router_port_kind(
            router_id,
            input_belt_id,
            RouterPortSlot::append(RouterPortKind::Priority),
        );
        mutation.commit_default().unwrap();
    }

    assert_eq!(
        segment
            .connection_buffers()
            .buffer_stack(buffer_id)
            .map(|s| s.item_type),
        Some(ITEM_A),
        "buffer contents should survive reassignment"
    );
    assert_eq!(
        segment
            .connection_buffers()
            .buffer_stack(buffer_id)
            .map(|s| s.item_count),
        Some(5),
    );

    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_rr_inputs, 0);

    run_segment(&mut segment, 2000);
    let dest_count = segment.storages()[1].item_count(ITEM_A);
    assert_eq!(dest_count, 5, "item from buffer should reach destination");
}
