//! Integration tests for the router mutation API.
//!
//! Tests creating routers via `SegmentMutation`, querying router info through
//! the World/Segment API, connecting and disconnecting belts at runtime, and
//! verifying end-to-end item flow through mutation-created routers.

use factory_core::logistics::router::{RouterPort, RouterPortKind};
use factory_core::utils::WakeableArrays;
use factory_core::utils::builders::{Endpoint, FactoryBuilder, SegmentBuilder};
use factory_core::world::mutation::{
    BeltEnd, BeltEndpointRef, DanglingBeltSpec, NodeRef, RouterSpec, StorageSpec,
};
use factory_core::world::{Segment, World};
use factory_types::{ITEM_SIZE, ItemType, RouterId, RouterRef};

const ITEM_A: ItemType = 1;

const BELT_LENGTH: u32 = ITEM_SIZE * 10;
const BELT_SPEED: u32 = ITEM_SIZE;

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

// =========================================================================
// World-Level Router Query Tests
// =========================================================================

#[test]
fn world_router_info_via_builder() {
    let mut world = World::new_sequential();

    // Build a segment with a splitter: factory → router → 2 storages
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 30))
        .storage(1000)
        .storage(1000)
        .splitter(
            Endpoint::factory(0),
            0,
            vec![Endpoint::Storage(0), Endpoint::Storage(1)],
        )
        .build();

    let segment_id = world.add_segment(segment).unwrap();

    let router_ref = RouterRef::new(segment_id, factory_types::RouterId::new(0, 0));
    let info = world.router_info(router_ref).unwrap();
    // Splitter uses 1 priority input and N round-robin outputs
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_rr_outputs, 2);
    assert_eq!(info.num_rr_inputs, 0);
    assert_eq!(info.num_priority_outputs, 0);
}

#[test]
fn world_router_info_returns_none_for_invalid_segment() {
    let world = World::new_sequential();
    let router_ref = RouterRef::new(
        factory_types::SegmentId::new(99, 0),
        factory_types::RouterId::new(0, 0),
    );
    assert!(world.router_info(router_ref).is_none());
}

// =========================================================================
// Mutation-Created Router Tests
// =========================================================================

#[test]
fn mutation_created_router_has_correct_info() {
    let mut segment = empty_segment();

    let router_id = {
        let mut mutation = segment.begin_mutation();
        let storage = mutation.add_storage(StorageSpec::new(100, 10));

        // Belt from storage, dangling at front → router input
        let belt1 = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Connected {
                node: NodeRef::PendingStorage(storage),
                index: 0,
            },
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        // Belt dangling at back → router output
        let belt2 = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let router = mutation.add_router(RouterSpec {
            priority_inputs: vec![belt1],
            rr_inputs: vec![],
            priority_outputs: vec![belt2],
            rr_outputs: vec![],
        });

        let result = mutation.commit().unwrap();
        result.router(router).unwrap()
    };

    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_priority_outputs, 1);
    assert_eq!(info.num_rr_inputs, 0);
    assert_eq!(info.num_rr_outputs, 0);
}

// =========================================================================
// connect_belt_to_router Tests
// =========================================================================

#[test]
fn connect_belt_to_router_updates_info() {
    let mut segment = empty_segment();

    // First mutation: create router with one input, and a separate dangling belt
    let (router_id, extra_belt_id) = {
        let mut mutation = segment.begin_mutation();

        let belt1 = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let extra_belt = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let router = mutation.add_router(RouterSpec {
            priority_inputs: vec![belt1],
            rr_inputs: vec![],
            priority_outputs: vec![],
            rr_outputs: vec![],
        });

        let result = mutation.commit().unwrap();
        (
            result.router(router).unwrap(),
            result.belt(extra_belt).unwrap(),
        )
    };

    // Verify initial state: 1 priority input, 0 outputs
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_priority_outputs, 0);

    // Second mutation: connect the extra belt as a priority output
    {
        let mut mutation = segment.begin_mutation();
        mutation.connect_belt_to_router(
            extra_belt_id,
            BeltEnd::Back,
            router_id,
            RouterPort::PriorityOutput,
        );
        mutation.commit().unwrap();
    }

    // Verify updated state: 1 priority input, 1 priority output
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_priority_outputs, 1);
}

// =========================================================================
// Disconnect Router Port Tests
// =========================================================================

#[test]
fn disconnect_belt_from_router_updates_info() {
    let mut segment = empty_segment();

    // Create router with two inputs
    let (router_id, belt1_id) = {
        let mut mutation = segment.begin_mutation();

        let belt1 = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let belt2 = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let router = mutation.add_router(RouterSpec {
            priority_inputs: vec![belt1, belt2],
            rr_inputs: vec![],
            priority_outputs: vec![],
            rr_outputs: vec![],
        });

        let result = mutation.commit().unwrap();
        (result.router(router).unwrap(), result.belt(belt1).unwrap())
    };

    // Verify initial state: 2 priority inputs
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 2);

    // Disconnect belt1's front (sink) from the router
    {
        let mut mutation = segment.begin_mutation();
        mutation.disconnect_belt_end(belt1_id, BeltEnd::Front);
        mutation.commit().unwrap();
    }

    // Verify: 1 priority input remaining
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
}

#[test]
fn disconnect_belt_from_router_reports_buffered_item() {
    use factory_core::logistics::{BufferRef, Stack};

    let mut segment = empty_segment();

    // Create router with one input belt
    let (router_id, belt_id) = {
        let mut mutation = segment.begin_mutation();

        let belt = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let router = mutation.add_router(RouterSpec {
            priority_inputs: vec![belt],
            rr_inputs: vec![],
            priority_outputs: vec![],
            rr_outputs: vec![],
        });

        let result = mutation.commit().unwrap();
        (result.router(router).unwrap(), result.belt(belt).unwrap())
    };

    // Place an item into the router's input connection buffer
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
        let buf = segment.connection_buffers_mut().get_mut(buffer_id).unwrap();
        assert!(buf.as_input_stack_mut().unwrap().put(Stack {
            item_type: ITEM_A,
            item_count: 5,
        }));
    }

    // Disconnect the belt from the router
    let commit_result = {
        let mut mutation = segment.begin_mutation();
        mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
        mutation.commit().unwrap()
    };

    // The item loss report should contain the stack that was in the buffer
    assert!(commit_result.item_loss.has_losses());
    assert_eq!(commit_result.item_loss.router_buffers.len(), 1);
    let (lost_router, lost_stack) = &commit_result.item_loss.router_buffers[0];
    assert_eq!(*lost_router, router_id);
    assert_eq!(lost_stack.item_type, ITEM_A);
    assert_eq!(lost_stack.item_count, 5);
}

#[test]
fn disconnect_belt_from_router_empty_buffer_no_loss() {
    let mut segment = empty_segment();

    // Create router with one input belt (buffer stays empty)
    let belt_id = {
        let mut mutation = segment.begin_mutation();

        let belt = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        mutation.add_router(RouterSpec {
            priority_inputs: vec![belt],
            rr_inputs: vec![],
            priority_outputs: vec![],
            rr_outputs: vec![],
        });

        let result = mutation.commit().unwrap();
        result.belt(belt).unwrap()
    };

    // Disconnect — buffer is empty, so no item loss
    let commit_result = {
        let mut mutation = segment.begin_mutation();
        mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
        mutation.commit().unwrap()
    };

    assert!(!commit_result.item_loss.has_losses());
    assert!(commit_result.item_loss.router_buffers.is_empty());
}

// =========================================================================
// End-to-End Item Flow Through Builder-Created Router
// =========================================================================

#[test]
fn items_flow_through_router_to_multiple_storages() {
    // Source storage with items → router → 2 destination storages
    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 40)
        .storage(1000)
        .storage(1000)
        .splitter(
            Endpoint::storage(0),
            0,
            vec![Endpoint::Storage(1), Endpoint::Storage(2)],
        )
        .build();

    // Verify router info at segment level
    let rid = RouterId::new(0, 0);
    let info = segment.router_info(rid).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_rr_outputs, 2);

    // Wake the router
    segment.router_arrays_mut().wake(rid, 1);

    // Run simulation
    for _ in 0..1000 {
        segment.run(&[]);
    }

    let count1 = segment.storages()[1].total_item_count();
    let count2 = segment.storages()[2].total_item_count();

    // Both storages should have received items (20 each from round-robin)
    assert_eq!(
        count1, 20,
        "first storage should have 20 items, got {count1}"
    );
    assert_eq!(
        count2, 20,
        "second storage should have 20 items, got {count2}"
    );
}

// =========================================================================
// World::mutate_segment with Router
// =========================================================================

#[test]
fn world_mutate_segment_creates_router() {
    let mut world = World::new_sequential();

    let segment = SegmentBuilder::new().build();
    let segment_id = world.add_segment(segment).unwrap();

    // Add a router via World::mutate_segment
    world.mutate_segment(segment_id, |mutation| {
        let belt1 = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let belt2 = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        mutation.add_router(RouterSpec {
            priority_inputs: vec![belt1],
            rr_inputs: vec![],
            priority_outputs: vec![belt2],
            rr_outputs: vec![],
        });
    });

    // Verify router exists and has correct info
    let router_ref = RouterRef::new(segment_id, factory_types::RouterId::new(0, 0));
    let info = world.router_info(router_ref).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_priority_outputs, 1);
}

// =========================================================================
// ExistingRouter Belt Creation (single-mutation path)
// =========================================================================

#[test]
fn belt_connected_to_existing_router_rr() {
    let mut segment = empty_segment();

    // Mutation 1: create a router with one RR output
    let router_id = {
        let mut mutation = segment.begin_mutation();
        let belt = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let router = mutation.add_router(RouterSpec {
            priority_inputs: vec![],
            rr_inputs: vec![],
            priority_outputs: vec![],
            rr_outputs: vec![belt],
        });
        let result = mutation.commit().unwrap();
        result.router(router).unwrap()
    };

    assert_eq!(segment.router_info(router_id).unwrap().num_rr_outputs, 1);
    assert_eq!(segment.router_info(router_id).unwrap().num_rr_inputs, 0);

    // Mutation 2: create a belt with sink connected to the existing router (RR input)
    {
        let mut mutation = segment.begin_mutation();
        mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Connected {
                node: NodeRef::ExistingRouter(router_id, RouterPortKind::RoundRobin),
                index: 0,
            },
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.commit().unwrap();
    }

    // Router should now have 1 RR input + 1 RR output
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_rr_inputs, 1);
    assert_eq!(info.num_rr_outputs, 1);
}

#[test]
fn belt_connected_to_existing_router_priority_insert() {
    let mut segment = empty_segment();

    // Mutation 1: create a router with 2 priority inputs
    let router_id = {
        let mut mutation = segment.begin_mutation();
        let belt1 = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let belt2 = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let router = mutation.add_router(RouterSpec {
            priority_inputs: vec![belt1, belt2],
            rr_inputs: vec![],
            priority_outputs: vec![],
            rr_outputs: vec![],
        });
        let result = mutation.commit().unwrap();
        result.router(router).unwrap()
    };

    assert_eq!(
        segment.router_info(router_id).unwrap().num_priority_inputs,
        2
    );

    // Mutation 2: insert a third priority input at position 1
    {
        let mut mutation = segment.begin_mutation();
        mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Connected {
                node: NodeRef::ExistingRouter(router_id, RouterPortKind::Priority),
                index: 1, // insert at position 1
            },
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.commit().unwrap();
    }

    assert_eq!(
        segment.router_info(router_id).unwrap().num_priority_inputs,
        3
    );
}

#[test]
fn disconnect_after_priority_insert() {
    let mut segment = empty_segment();

    // Create router with 1 priority input
    let (router_id, original_belt_id) = {
        let mut mutation = segment.begin_mutation();
        let belt = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let router = mutation.add_router(RouterSpec {
            priority_inputs: vec![belt],
            rr_inputs: vec![],
            priority_outputs: vec![],
            rr_outputs: vec![],
        });
        let result = mutation.commit().unwrap();
        (result.router(router).unwrap(), result.belt(belt).unwrap())
    };

    // Insert a second priority input at position 0 (before the original)
    {
        let mut mutation = segment.begin_mutation();
        mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Connected {
                node: NodeRef::ExistingRouter(router_id, RouterPortKind::Priority),
                index: 0,
            },
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.commit().unwrap();
    }

    assert_eq!(
        segment.router_info(router_id).unwrap().num_priority_inputs,
        2
    );

    // Disconnect the original belt (its handle.index is now stale due to insert,
    // but remove_port_by_buffer finds it by buffer ID)
    let commit_result = {
        let mut mutation = segment.begin_mutation();
        mutation.disconnect_belt_end(original_belt_id, BeltEnd::Front);
        mutation.commit().unwrap()
    };

    assert!(!commit_result.item_loss.has_losses());
    assert_eq!(
        segment.router_info(router_id).unwrap().num_priority_inputs,
        1
    );
}

#[test]
fn existing_router_belt_both_ends() {
    let mut segment = empty_segment();

    // Create two routers
    let (router_a, router_b) = {
        let mut mutation = segment.begin_mutation();
        let belt_a = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let belt_b = mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let ra = mutation.add_router(RouterSpec {
            priority_inputs: vec![belt_a],
            rr_inputs: vec![],
            priority_outputs: vec![],
            rr_outputs: vec![],
        });
        let rb = mutation.add_router(RouterSpec {
            priority_inputs: vec![],
            rr_inputs: vec![],
            priority_outputs: vec![belt_b],
            rr_outputs: vec![],
        });
        let result = mutation.commit().unwrap();
        (result.router(ra).unwrap(), result.router(rb).unwrap())
    };

    // Create a belt connecting router_b (output, source) → router_a (input, sink)
    {
        let mut mutation = segment.begin_mutation();
        mutation.add_dangling_belt(DanglingBeltSpec {
            from: BeltEndpointRef::Connected {
                node: NodeRef::ExistingRouter(router_b, RouterPortKind::RoundRobin),
                index: 0,
            },
            to: BeltEndpointRef::Connected {
                node: NodeRef::ExistingRouter(router_a, RouterPortKind::RoundRobin),
                index: 0,
            },
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.commit().unwrap();
    }

    // Router A: 1 priority input (original) + 1 RR input (new)
    let info_a = segment.router_info(router_a).unwrap();
    assert_eq!(info_a.num_priority_inputs, 1);
    assert_eq!(info_a.num_rr_inputs, 1);

    // Router B: 1 priority output (original) + 1 RR output (new)
    let info_b = segment.router_info(router_b).unwrap();
    assert_eq!(info_b.num_priority_outputs, 1);
    assert_eq!(info_b.num_rr_outputs, 1);
}
