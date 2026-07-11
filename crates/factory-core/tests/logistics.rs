//! Integration tests for logistics components (belts, routers, storage).

#[path = "common/mod.rs"]
mod common;

mod logistics {
    mod belt_backpressure;
    mod belt_drain_rate;
    mod belt_wake_events;
    mod dangling_belts;
    mod router_executed_cadence;
    mod router_mutation;
    mod router_priority_p0;
    mod router_topologies;
    mod stack_throughput;
    mod storage_buffering;
    mod storage_external_access;
}
