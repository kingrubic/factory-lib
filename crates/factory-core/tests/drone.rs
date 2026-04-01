//! Integration tests for drone logistics between segments.

#[path = "common/mod.rs"]
mod common;

mod drone {
    mod belt_station_integration;
    mod drone_coordinates;
    mod inter_segment;
    mod sleep_scheduling;
    mod snapshot;
    mod station_mutation;
}
