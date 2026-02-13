//! Integration tests for logistics components (belts, routers, storage).

#[path = "common/mod.rs"]
mod common;

mod logistics {
    mod belt_backpressure;
    mod belt_drain_rate;
    mod belt_group_size;
    mod belt_travel_times;
    mod belt_wake_events;
    mod dangling_belts;
    mod router_mutation;
    mod router_topologies;
    mod storage_buffering;
    mod storage_external_access;
}
