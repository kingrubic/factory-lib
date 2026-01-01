//! Integration tests for logistics components (belts, routers, storage).

#[path = "common/mod.rs"]
mod common;

mod logistics {
    mod belt_group_size;
    mod router_topologies;
    mod storage_buffering;
}
