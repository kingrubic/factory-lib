//! Integration tests for drone logistics between segments.

#[path = "common/mod.rs"]
mod common;

mod drone {
    mod belt_station_integration;
    mod cache_partition;
    mod cargo_bounce;
    mod cargo_removal;
    mod deadline_and_clamp;
    mod drone_coordinates;
    mod flight_info_apply;
    mod flight_render_generation;
    mod inter_segment;
    mod outgoing_reservation;
    mod owner_absent_enqueue;
    mod pipeline;
    mod reconfig_lock;
    mod remove_drone_network;
    mod routing_stranding;
    mod save_restore_bounce;
    mod seed_uniqueness;
    mod sleep_scheduling;
    mod snapshot;
    mod station_mutation;
    mod station_rehome;
    mod station_slot_aba;
    mod supplier_cache_invalidation;
    mod wave_apply;
    mod withdraw_bounce;
    mod world_removal_cascade;
}
