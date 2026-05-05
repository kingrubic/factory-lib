//! Integration tests for the router mutation API.
//!
//! Tests creating routers via `SegmentMutation`, querying router info through
//! the Universe/Segment API, connecting and disconnecting belts at runtime, and
//! verifying end-to-end item flow through mutation-created routers.

use super::super::common::{count_items, empty_segment, run_segment_checked};
use factory_core::logistics::Stack;
use factory_core::logistics::router::{RouterPortKind, RouterPortSlot};
use factory_core::logistics::{BufferRef, SlotLimitConfigRegistry};
use factory_core::utils::WakeableArrays;
use factory_core::utils::builders::{Endpoint, FactoryBuilder, SegmentBuilder};
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::mutation::{
    BeltEnd, BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, RouterSpec, StorageSpec,
};
use factory_core::world::{Segment, Universe};
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, ITEM_SIZE, ItemType, RouterId, RouterRef, TICK_NEVER,
};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

const BELT_LENGTH: BeltDistance = ITEM_SIZE as BeltDistance * 10;
const BELT_SPEED: BeltSpeed = ITEM_SIZE as BeltSpeed;

// =========================================================================
// Universe-Level Router Query Tests
// =========================================================================

#[test]
fn world_router_info_via_builder() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_types::WorldCoords::default());
    // Build a segment with a splitter: factory → router → 2 storages
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 30))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .splitter(
            Endpoint::factory(0),
            0,
            vec![Endpoint::Storage(0), Endpoint::Storage(1)],
        )
        .build();

    let segment_id = universe.add_segment(world, segment).unwrap();

    let router_ref = RouterRef::new(segment_id, factory_types::RouterId::new(0));
    let info = universe.router_info(router_ref).unwrap();
    // Splitter uses 1 priority input and N round-robin outputs
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_rr_outputs, 2);
    assert_eq!(info.num_rr_inputs, 0);
    assert_eq!(info.num_priority_outputs, 0);
}

#[test]
fn world_router_info_returns_none_for_invalid_segment() {
    let mut universe = Universe::new_sequential();
    let _world = universe.add_world(factory_types::WorldCoords::default());
    let router_ref = RouterRef::new(
        factory_types::SegmentId::new(99, 0),
        factory_types::RouterId::new(0),
    );
    assert!(universe.router_info(router_ref).is_none());
}

// =========================================================================
// Mutation-Created Router Tests
// =========================================================================

#[test]
fn mutation_created_router_has_correct_info() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let router_id = {
        let mut mutation = segment.begin_mutation();
        let storage = mutation.add_storage(StorageSpec::new(100, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 1,
            rr_output_count: 0,
        });

        // Belt from storage → router priority input
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        // Belt from router priority output → dangling
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_router_priority(router),
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let result = mutation.commit_default().unwrap();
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

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });

        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let extra_belt = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let result = mutation.commit_default().unwrap();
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
            RouterPortSlot::append(RouterPortKind::Priority),
        );
        mutation.commit_default().unwrap();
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

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 2,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });

        let belt1 = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let result = mutation.commit_default().unwrap();
        (result.router(router).unwrap(), result.belt(belt1).unwrap())
    };

    // Verify initial state: 2 priority inputs
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 2);

    // Disconnect belt1's front (sink) from the router
    {
        let mut mutation = segment.begin_mutation();
        mutation.disconnect_belt_end(belt1_id, BeltEnd::Front);
        mutation.commit_default().unwrap();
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

    // Disconnect the belt from the router
    let commit_result = {
        let mut mutation = segment.begin_mutation();
        mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
        mutation.commit_default().unwrap()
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
        result.belt(belt).unwrap()
    };

    // Disconnect — buffer is empty, so no item loss
    let commit_result = {
        let mut mutation = segment.begin_mutation();
        mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
        mutation.commit_default().unwrap()
    };

    assert!(!commit_result.item_loss.has_losses());
    assert!(commit_result.item_loss.router_buffers.is_empty());
}

// =========================================================================
// End-to-End Item Flow Through Builder-Created Router
// =========================================================================

#[test]
fn items_flow_through_router_to_multiple_storages() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    // Source storage with items → router → 2 destination storages
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 40)
        .storage(1000, cfg)
        .storage(1000, cfg)
        .splitter(
            Endpoint::storage(0),
            0,
            vec![Endpoint::Storage(1), Endpoint::Storage(2)],
        )
        .build();

    // Verify router info at segment level
    let rid = RouterId::new(0);
    let info = segment.router_info(rid).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_rr_outputs, 2);

    // Run simulation
    run_segment_checked(&mut segment, &[], 1000);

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
// Universe::mutate_segment with Router
// =========================================================================

#[test]
fn world_mutate_segment_creates_router() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build();
    let segment_id = universe.add_segment(world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let router = batch.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 1,
            rr_output_count: 0,
        });

        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_router_priority(router),
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        // Add a router via Universe::mutate_segment
        universe.commit_segment_batch(segment_id, batch)
    };

    // Verify router exists and has correct info
    let router_ref = RouterRef::new(segment_id, factory_types::RouterId::new(0));
    let info = universe.router_info(router_ref).unwrap();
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
        let router = mutation.add_router(RouterSpec {
            priority_input_count: 0,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 1,
        });
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_router_rr(router),
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let result = mutation.commit_default().unwrap();
        result.router(router).unwrap()
    };

    assert_eq!(segment.router_info(router_id).unwrap().num_rr_outputs, 1);
    assert_eq!(segment.router_info(router_id).unwrap().num_rr_inputs, 0);

    // Mutation 2: create a belt with sink connected to the existing router (RR input)
    {
        let mut mutation = segment.begin_mutation();
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Connected(ConnectionTarget::router(
                router_id,
                RouterPortSlot::append(RouterPortKind::RoundRobin),
            )),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.commit_default().unwrap();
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
        let router = mutation.add_router(RouterSpec {
            priority_input_count: 2,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let result = mutation.commit_default().unwrap();
        result.router(router).unwrap()
    };

    assert_eq!(
        segment.router_info(router_id).unwrap().num_priority_inputs,
        2
    );

    // Mutation 2: insert a third priority input at position 1
    {
        let mut mutation = segment.begin_mutation();
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Connected(ConnectionTarget::router(
                router_id,
                RouterPortSlot::append(RouterPortKind::Priority),
            )),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.commit_default().unwrap();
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

    // Insert a second priority input at position 0 (before the original)
    {
        let mut mutation = segment.begin_mutation();
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Connected(ConnectionTarget::router(
                router_id,
                RouterPortSlot::append(RouterPortKind::Priority),
            )),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.commit_default().unwrap();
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
        mutation.commit_default().unwrap()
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
        let ra = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });
        let rb = mutation.add_router(RouterSpec {
            priority_input_count: 0,
            rr_input_count: 0,
            priority_output_count: 1,
            rr_output_count: 0,
        });
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::pending_router_priority(ra),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_router_priority(rb),
            to: BeltEndpointRef::Dangling,
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let result = mutation.commit_default().unwrap();
        (result.router(ra).unwrap(), result.router(rb).unwrap())
    };

    // Create a belt connecting router_b (output, source) → router_a (input, sink)
    {
        let mut mutation = segment.begin_mutation();
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::router(
                router_b,
                RouterPortSlot::append(RouterPortKind::RoundRobin),
            )),
            to: BeltEndpointRef::Connected(ConnectionTarget::router(
                router_a,
                RouterPortSlot::append(RouterPortKind::RoundRobin),
            )),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        mutation.commit_default().unwrap();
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

// =========================================================================
// Router Wake After Mutation Tests
// =========================================================================

/// Helper: creates a segment with a router (1 priority input from source storage,
/// N round-robin outputs to destination storages), runs until the router sleeps,
/// and returns the segment, router ID, and storage IDs.
fn setup_sleeping_router_with_storages() -> (Segment, RouterId) {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 20) // storage 0: source
        .storage(1000, cfg) // storage 1: destination
        .splitter(Endpoint::storage(0), 0, vec![Endpoint::Storage(1)])
        .build();

    let router_id = RouterId::new(0);

    // Wake the router and run until all items have been routed and it sleeps
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_router(router_id, 1);
    }
    run_segment_checked(&mut segment, &[], 2000);

    // Verify router has gone to sleep
    let wake_tick = segment.router_arrays().get_wake_at_tick(router_id);
    assert_eq!(
        wake_tick, TICK_NEVER,
        "router should be sleeping after draining all items"
    );

    // Verify items arrived at destination
    assert_eq!(
        segment.storages()[1].total_item_count(),
        20,
        "all 20 items should have reached destination storage"
    );

    (segment, router_id)
}

#[test]
fn sleeping_router_wakes_when_belt_added_via_existing_router() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let (mut segment, router_id) = setup_sleeping_router_with_storages();

    // Add a new destination storage and connect it to the sleeping router
    // Also add a new source storage with items to feed the router
    {
        let mut mutation = segment.begin_mutation();

        // New source storage with items
        let new_source = mutation.add_storage(StorageSpec::with_contents(
            1000,
            cfg,
            vec![Stack::new(ITEM_A, 30)],
        ));

        // New destination storage
        let new_dest = mutation.add_storage(StorageSpec::new(1000, cfg));

        // Belt from new source → router (new RR input)
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(new_source, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::router(
                router_id,
                RouterPortSlot::append(RouterPortKind::RoundRobin),
            )),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        // Belt from router → new destination (new RR output)
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::router(
                router_id,
                RouterPortSlot::append(RouterPortKind::RoundRobin),
            )),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(new_dest, 0)),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        mutation.commit_default().unwrap();
    }

    // Verify the router was woken
    let wake_tick = segment.router_arrays().get_wake_at_tick(router_id);
    assert_ne!(
        wake_tick, TICK_NEVER,
        "router should be woken after ExistingRouter belt connection"
    );

    // Run simulation and verify items flow through the router to new destinations
    run_segment_checked(&mut segment, &[], 2000);

    // The new destination storages should have received items
    // Storage indices: 0=original source, 1=original dest, 2=new source, 3=new dest
    let new_dest_count = segment.storages()[3].total_item_count();
    assert!(
        new_dest_count > 0,
        "new destination storage should have received items via woken router, got {new_dest_count}"
    );
}

#[test]
fn sleeping_router_wakes_when_belt_connected_via_reconnect() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let (mut segment, router_id) = setup_sleeping_router_with_storages();

    // Create a dangling belt and a new storage, then connect the belt to the router
    let (extra_belt_id, _new_storage_idx) = {
        let mut mutation = segment.begin_mutation();

        let new_dest = mutation.add_storage(StorageSpec::new(1000, cfg));

        // Create dangling belt ending at new storage
        let belt = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Dangling,
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(new_dest, 0)),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let result = mutation.commit_default().unwrap();
        (
            result.belt(belt).unwrap(),
            result.storage(new_dest).unwrap(),
        )
    };

    // Router should still be sleeping (we only added a dangling belt, not connected to router)
    let wake_tick = segment.router_arrays().get_wake_at_tick(router_id);
    assert_eq!(
        wake_tick, TICK_NEVER,
        "router should still be sleeping before connect_belt_to_router"
    );

    // Now connect the dangling belt's back end to the router
    {
        let mut mutation = segment.begin_mutation();
        mutation.connect_belt_to_router(
            extra_belt_id,
            BeltEnd::Back,
            router_id,
            RouterPortSlot::append(RouterPortKind::RoundRobin),
        );
        mutation.commit_default().unwrap();
    }

    // Verify the router was woken
    let wake_tick = segment.router_arrays().get_wake_at_tick(router_id);
    assert_ne!(
        wake_tick, TICK_NEVER,
        "router should be woken after connect_belt_to_router"
    );
}

#[test]
fn mutation_created_router_processes_items_without_manual_wake() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a complete routing setup via mutation: source storage → router → dest storage
    {
        let mut mutation = segment.begin_mutation();

        let source = mutation.add_storage(StorageSpec::with_contents(
            1000,
            cfg,
            vec![Stack::new(ITEM_A, 20)],
        ));
        let dest = mutation.add_storage(StorageSpec::new(1000, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 1,
        });

        // Belt from source → router priority input
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        // Belt from router rr output → dest
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_router_rr(router),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest, 0)),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        mutation.commit_default().unwrap();
    }

    // Do NOT manually wake the router — the mutation should have handled it
    // Run simulation
    run_segment_checked(&mut segment, &[], 2000);

    // Items should have flowed through: source → belt → router → belt → dest
    let dest_count = segment.storages()[1].total_item_count();
    assert_eq!(
        dest_count, 20,
        "all 20 items should have reached destination via mutation-created router"
    );
}

// =========================================================================
// Port Reassignment Tests
// =========================================================================

/// Build a router topology via mutation and return the segment.
///
/// Topology: source_storage → belt → router → N output belts → N dest storages.
/// The router has `priority_output_count` priority outputs and `rr_output_count`
/// round-robin outputs. All inputs are priority.
fn build_splitter_topology(
    source_items: Vec<Stack>,
    priority_output_count: usize,
    rr_output_count: usize,
) -> Segment {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    {
        let mut mutation = segment.begin_mutation();

        let source = mutation.add_storage(StorageSpec::with_contents(1000, cfg, source_items));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count,
            rr_output_count,
        });

        // Belt from source → router priority input
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        // Priority output belts
        for _ in 0..priority_output_count {
            let dest = mutation.add_storage(StorageSpec::new(1000, cfg));
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::pending_router_priority(router),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest, 0)),
                belt_length: BELT_LENGTH,
                belt_speed: BELT_SPEED,
            });
        }

        // RR output belts
        for _ in 0..rr_output_count {
            let dest = mutation.add_storage(StorageSpec::new(1000, cfg));
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::pending_router_rr(router),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest, 0)),
                belt_length: BELT_LENGTH,
                belt_speed: BELT_SPEED,
            });
        }

        mutation.commit_default().unwrap();
    }

    segment
}

#[test]
fn reassign_rr_output_to_priority_changes_routing_order() {
    // Topology: source → router (1 priority input) → 1 priority output + 2 RR outputs
    // Source has 3 unique items so we can track which output each item goes to.
    let mut segment = build_splitter_topology(
        vec![
            Stack::new(ITEM_A, 1),
            Stack::new(ITEM_B, 1),
            Stack::new(ITEM_C, 1),
        ],
        1,
        2,
    );

    // Run until all items flow through.
    // storages: [0]=source, [1]=priority_dest, [2]=rr_dest_0, [3]=rr_dest_1
    run_segment_checked(&mut segment, &[], 2000);

    // With 1 priority output, items go there first. Once that's busy, RR outputs get items.
    {
        let total = segment.storages()[1].total_item_count()
            + segment.storages()[2].total_item_count()
            + segment.storages()[3].total_item_count();
        assert_eq!(total, 3, "all 3 items should have arrived");
    }

    // Now refill source and reassign rr_dest_0's belt from RR → Priority.
    // PR4 dropped the immediate storage_push_stacks; use the queued
    // builder via Deref + commit_default (uses an unlimited slot-limit
    // registry, fine for this test's defaults).
    {
        let mut mutation = segment.begin_mutation();
        mutation.storage_push_stacks(
            factory_types::StorageId::new(0),
            vec![
                Stack::new(ITEM_A, 1),
                Stack::new(ITEM_B, 1),
                Stack::new(ITEM_C, 1),
            ],
        );
        mutation.commit_default().unwrap();
    }

    // Find the belt connected to rr_dest_0 (storage index 2) and reassign it
    let router_id = RouterId::new(0);
    let belt_to_rr_dest_0 = segment
        .graph_edges()
        .iter()
        .find(|e| {
            e.to.as_ref().is_some_and(|ep| {
                ep.node()
                    == factory_core::world::graph::GraphNode::Storage(
                        factory_types::StorageId::new(2),
                    )
            })
        })
        .map(|e| e.belt)
        .expect("should find belt to rr_dest_0");

    {
        let mut mutation = segment.begin_mutation();
        mutation.reassign_router_port_kind(
            router_id,
            belt_to_rr_dest_0,
            RouterPortSlot::append(RouterPortKind::Priority),
        );
        mutation.commit_default().unwrap();
    }

    // Verify router now has 2 priority outputs and 1 RR output
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_outputs, 2);
    assert_eq!(info.num_rr_outputs, 1);

    // Run again
    run_segment_checked(&mut segment, &[], 2000);

    // Both priority outputs should receive items before the RR output.
    // The 2 priority outputs each get filled in order, then RR gets the rest.
    let priority_total =
        segment.storages()[1].total_item_count() + segment.storages()[2].total_item_count();
    assert!(
        priority_total >= 2,
        "priority outputs should have received at least 2 of the 3 new items, got {priority_total}"
    );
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

    // Place an item into the RR input buffer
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

    // Verify item is in the buffer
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

    // Buffer should still contain the item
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

    // Verify router info updated
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_rr_inputs, 0);

    // Run and verify item routes through
    run_segment_checked(&mut segment, &[], 2000);
    let dest_count = count_items(&segment.storages()[1], ITEM_A);
    assert_eq!(dest_count, 5, "item from buffer should reach destination");
}

#[test]
fn reassign_with_insert_index_controls_priority_order() {
    // Topology: source → router (1 priority input) → 2 priority outputs + 1 RR output
    // Each output goes to a different dest storage.
    let mut segment = build_splitter_topology(
        vec![
            Stack::new(ITEM_A, 1),
            Stack::new(ITEM_B, 1),
            Stack::new(ITEM_C, 1),
        ],
        2,
        1,
    );

    // storages: [0]=source, [1]=priority_dest_0, [2]=priority_dest_1, [3]=rr_dest
    let router_id = RouterId::new(0);

    // Find the belt connected to rr_dest (storage 3)
    let belt_to_rr_dest = segment
        .graph_edges()
        .iter()
        .find(|e| {
            e.to.as_ref().is_some_and(|ep| {
                ep.node()
                    == factory_core::world::graph::GraphNode::Storage(
                        factory_types::StorageId::new(3),
                    )
            })
        })
        .map(|e| e.belt)
        .expect("should find belt to rr_dest");

    // Reassign RR output → Priority output, insert at index 0 (front of priority list)
    {
        let mut mutation = segment.begin_mutation();
        mutation.reassign_router_port_kind(
            router_id,
            belt_to_rr_dest,
            RouterPortSlot::new(RouterPortKind::Priority, 0),
        );
        mutation.commit_default().unwrap();
    }

    // Now we have 3 priority outputs. The formerly-RR output is at index 0.
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_outputs, 3);
    assert_eq!(info.num_rr_outputs, 0);

    // Run simulation
    run_segment_checked(&mut segment, &[], 2000);

    // The first priority output (storage 3, the reassigned one) should receive the first item.
    let rr_dest_items = segment.storages()[3].total_item_count();
    assert!(
        rr_dest_items >= 1,
        "reassigned port at priority[0] should receive at least 1 item, got {rr_dest_items}"
    );

    // All items should have arrived somewhere
    let total: u32 = (1..=3)
        .map(|i| segment.storages()[i].total_item_count())
        .sum();
    assert_eq!(total, 3, "all 3 items should arrive");
}

#[test]
fn reassign_priority_input_to_rr_changes_drain_order() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create: 3 source storages → 3 input belts (2 priority + 1 RR) → router → 1 output belt → dest
    let router_id;
    let belt_ids: Vec<factory_types::BeltId>;
    {
        let mut mutation = segment.begin_mutation();

        let source_a = mutation.add_storage(StorageSpec::with_contents(
            1000,
            cfg,
            vec![Stack::new(ITEM_A, 10)],
        ));
        let source_b = mutation.add_storage(StorageSpec::with_contents(
            1000,
            cfg,
            vec![Stack::new(ITEM_B, 10)],
        ));
        let source_c = mutation.add_storage(StorageSpec::with_contents(
            1000,
            cfg,
            vec![Stack::new(ITEM_C, 10)],
        ));
        let dest = mutation.add_storage(StorageSpec::new(1000, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 2,
            rr_input_count: 1,
            priority_output_count: 1,
            rr_output_count: 0,
        });

        // 2 priority inputs
        let belt_a = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source_a, 0)),
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let belt_b = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source_b, 0)),
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        // 1 RR input
        let belt_c = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source_c, 0)),
            to: BeltEndpointRef::pending_router_rr(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        // 1 priority output
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_router_priority(router),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest, 0)),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let result = mutation.commit_default().unwrap();
        router_id = result.router(router).unwrap();
        belt_ids = vec![
            result.belt(belt_a).unwrap(),
            result.belt(belt_b).unwrap(),
            result.belt(belt_c).unwrap(),
        ];
    }

    // Reassign priority input[1] (belt_b) → RR
    {
        let mut mutation = segment.begin_mutation();
        mutation.reassign_router_port_kind(
            router_id,
            belt_ids[1],
            RouterPortSlot::append(RouterPortKind::RoundRobin),
        );
        mutation.commit_default().unwrap();
    }

    // Verify: 1 priority input, 2 RR inputs
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_rr_inputs, 2);

    // Run simulation
    run_segment_checked(&mut segment, &[], 2000);

    // All items should have reached the destination
    let dest = &segment.storages()[3];
    let total = dest.total_item_count();
    assert_eq!(total, 30, "all 30 items should reach destination");

    // ITEM_A (from priority input) should be present — it gets processed first
    let a_count = count_items(dest, ITEM_A);
    assert!(a_count > 0, "ITEM_A from priority input should reach dest");
}

#[test]
fn reassign_noop_when_already_correct_kind() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let (router_id, belt_id) = {
        let mut mutation = segment.begin_mutation();

        let source = mutation.add_storage(StorageSpec::new(1000, cfg));
        let dest = mutation.add_storage(StorageSpec::new(1000, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 1,
            rr_output_count: 0,
        });

        let belt = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
            to: BeltEndpointRef::pending_router_priority(router),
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
        (result.router(router).unwrap(), result.belt(belt).unwrap())
    };

    // Reassign to same kind — should be a no-op
    {
        let mut mutation = segment.begin_mutation();
        mutation.reassign_router_port_kind(
            router_id,
            belt_id,
            RouterPortSlot::append(RouterPortKind::Priority),
        );
        mutation.commit_default().unwrap();
    }

    // Router info should be unchanged
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_inputs, 1);
    assert_eq!(info.num_rr_inputs, 0);
}

#[test]
fn reassign_into_empty_rr_list_routes_correctly() {
    // Regression test: reassigning Priority → RR when the RR list is empty
    // must not corrupt the round-robin index.
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create: source → router (2 priority outputs, 0 RR outputs) → 2 dest storages
    let (router_id, belt_ids) = {
        let mut mutation = segment.begin_mutation();

        let source = mutation.add_storage(StorageSpec::with_contents(
            1000,
            cfg,
            vec![Stack::new(ITEM_A, 10)],
        ));
        let dest_0 = mutation.add_storage(StorageSpec::new(1000, cfg));
        let dest_1 = mutation.add_storage(StorageSpec::new(1000, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 2,
            rr_output_count: 0,
        });

        // Input belt
        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
            to: BeltEndpointRef::pending_router_priority(router),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        // 2 priority output belts
        let belt_0 = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_router_priority(router),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest_0, 0)),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });
        let belt_1 = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_router_priority(router),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest_1, 0)),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

        let result = mutation.commit_default().unwrap();
        (
            result.router(router).unwrap(),
            vec![result.belt(belt_0).unwrap(), result.belt(belt_1).unwrap()],
        )
    };

    // Reassign priority output[1] → RR (empty target RR list)
    {
        let mut mutation = segment.begin_mutation();
        mutation.reassign_router_port_kind(
            router_id,
            belt_ids[1],
            RouterPortSlot::append(RouterPortKind::RoundRobin),
        );
        mutation.commit_default().unwrap();
    }

    // Verify: 1 priority output, 1 RR output
    let info = segment.router_info(router_id).unwrap();
    assert_eq!(info.num_priority_outputs, 1);
    assert_eq!(info.num_rr_outputs, 1);

    // Run and verify all items reach destinations
    run_segment_checked(&mut segment, &[], 2000);
    let total = segment.storages()[1].total_item_count() + segment.storages()[2].total_item_count();
    assert_eq!(
        total, 10,
        "all 10 items should reach destinations after Priority→RR reassignment"
    );
}

#[test]
fn reassign_returns_error_for_invalid_belt() {
    let (_, _cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let router_id = {
        let mut mutation = segment.begin_mutation();
        let router = mutation.add_router(RouterSpec {
            priority_input_count: 0,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });
        let result = mutation.commit_default().unwrap();
        result.router(router).unwrap()
    };

    // Use a belt ID that doesn't exist
    let bad_belt = BeltId::new(99);
    let mut mutation = segment.begin_mutation();
    mutation.reassign_router_port_kind(
        router_id,
        bad_belt,
        RouterPortSlot::append(RouterPortKind::Priority),
    );
    let err = mutation.commit_default().unwrap_err();
    assert!(
        matches!(
            err.expect_direct(),
            factory_core::world::mutation::MutationError::BeltNotFound(_)
        ),
        "expected BeltNotFound, got {:?}",
        err,
    );
}

#[test]
fn reassign_already_correct_is_not_error() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let (router_id, belt_id) = {
        let mut mutation = segment.begin_mutation();

        let source = mutation.add_storage(StorageSpec::new(1000, cfg));
        let dest = mutation.add_storage(StorageSpec::new(1000, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 1,
            rr_output_count: 0,
        });

        let belt = mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
            to: BeltEndpointRef::pending_router_priority(router),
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
        (result.router(router).unwrap(), result.belt(belt).unwrap())
    };

    // Reassign to same kind — should succeed (no-op), not return an error
    let mut mutation = segment.begin_mutation();
    mutation.reassign_router_port_kind(
        router_id,
        belt_id,
        RouterPortSlot::append(RouterPortKind::Priority),
    );
    mutation.commit_default().unwrap(); // Must not panic or return Err
}

#[test]
fn commit_reports_reassignment_failure() {
    let (registry, _cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a router so the segment isn't empty
    {
        let mut mutation = segment.begin_mutation();
        mutation.add_router(RouterSpec {
            priority_input_count: 0,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });
        mutation.commit_default().unwrap();
    }

    // Queue a reassignment with a bad belt ID
    let bad_belt = BeltId::new(99);
    let router_id = RouterId::new(0);
    let mut mutation = segment.begin_mutation();
    mutation.reassign_router_port_kind(
        router_id,
        bad_belt,
        RouterPortSlot::append(RouterPortKind::Priority),
    );
    let cf = mutation.commit(&registry).unwrap_err();
    assert!(
        !cf.failures.is_empty(),
        "commit should report the reassignment failure"
    );
}
