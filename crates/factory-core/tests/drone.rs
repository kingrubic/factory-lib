//! Integration tests for drone logistics between segments.

#[path = "common/mod.rs"]
mod common;

mod drone {
    mod drone_coordinates;
    mod inter_segment;
    mod station_mutation;
}
