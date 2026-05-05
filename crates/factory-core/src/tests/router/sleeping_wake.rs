//! Tests verifying that a sleeping router wakes when a new belt is
//! attached. Requires `pub(crate)` access to
//! `SegmentMutation::wake_router` to bootstrap the router into the
//! "drained, now sleeping" state before the test mutation runs.

use crate::logistics::router::{RouterPortKind, RouterPortSlot};
use crate::logistics::{SlotLimitConfigRegistry, Stack, StackSizeConfig};
use crate::utils::WakeableArrays;
use crate::utils::builders::{Endpoint, SegmentBuilder};
use crate::world::Segment;
use crate::world::mutation::{
    BeltEnd, BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, StorageSpec,
};
use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE, ItemType, RouterId, TICK_NEVER};

const ITEM_A: ItemType = 1;
const BELT_LENGTH: BeltDistance = ITEM_SIZE as BeltDistance * 10;
const BELT_SPEED: BeltSpeed = ITEM_SIZE as BeltSpeed;

fn run_segment(segment: &mut Segment, ticks: u32) {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    for _ in 0..ticks {
        segment.prepare_sync_bitmaps();
        segment.run(&[], &config, &registry);
    }
}

/// Builds a segment with a router (1 priority input from source storage,
/// 1 RR output to destination storage), wakes the router so the sim
/// drains the source, then ticks until the router goes back to sleep.
/// Returns the segment + router id with the router in the
/// drained-and-sleeping state.
fn setup_sleeping_router_with_storages() -> (Segment, RouterId) {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 20)
        .storage(1000, cfg)
        .splitter(Endpoint::storage(0), 0, vec![Endpoint::Storage(1)])
        .build();

    let router_id = RouterId::new(0);

    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_router(router_id, 1);
    }
    run_segment(&mut segment, 2000);

    let wake_tick = segment.router_arrays().get_wake_at_tick(router_id);
    assert_eq!(
        wake_tick, TICK_NEVER,
        "router should be sleeping after draining all items"
    );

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

    {
        let mut mutation = segment.begin_mutation();

        let new_source = mutation.add_storage(StorageSpec::with_contents(
            1000,
            cfg,
            vec![Stack::new(ITEM_A, 30)],
        ));

        let new_dest = mutation.add_storage(StorageSpec::new(1000, cfg));

        mutation.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(new_source, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::router(
                router_id,
                RouterPortSlot::append(RouterPortKind::RoundRobin),
            )),
            belt_length: BELT_LENGTH,
            belt_speed: BELT_SPEED,
        });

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

    let wake_tick = segment.router_arrays().get_wake_at_tick(router_id);
    assert_ne!(
        wake_tick, TICK_NEVER,
        "router should be woken after ExistingRouter belt connection"
    );

    run_segment(&mut segment, 2000);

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

    let (extra_belt_id, _new_storage_idx) = {
        let mut mutation = segment.begin_mutation();

        let new_dest = mutation.add_storage(StorageSpec::new(1000, cfg));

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

    let wake_tick = segment.router_arrays().get_wake_at_tick(router_id);
    assert_eq!(
        wake_tick, TICK_NEVER,
        "router should still be sleeping before connect_belt_to_router"
    );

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

    let wake_tick = segment.router_arrays().get_wake_at_tick(router_id);
    assert_ne!(
        wake_tick, TICK_NEVER,
        "router should be woken after connect_belt_to_router"
    );
}
