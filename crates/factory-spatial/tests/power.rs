//! Integration tests for power scenarios that exercise drone-station
//! demand.

#[path = "common/mod.rs"]
mod common;

mod power {
    mod energy_reservation;
    mod station_demand;
}
