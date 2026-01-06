//! Trip cost calculation for drone transport.
//!
//! This module provides cost calculation for both Regular (same-dimension) and
//! Warp (cross-dimension) drone transport modes. Energy costs and travel times
//! are computed differently for each mode:
//!
//! - **Regular**: Linear energy cost based on distance, travel time based on speed.
//! - **Warp**: Fixed energy cost regardless of distance, fixed travel time.

use factory_types::{Coordinates, Energy, Ticks, TransportMode};

/// Cost of a drone trip (one-way or round-trip).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TripCost {
    /// Energy required for the trip.
    pub energy_cost: Energy,
    /// Travel time in ticks.
    pub travel_ticks: Ticks,
}

impl TripCost {
    /// Creates a new trip cost.
    pub fn new(energy_cost: Energy, travel_ticks: Ticks) -> Self {
        Self {
            energy_cost,
            travel_ticks,
        }
    }

    /// Returns a trip cost representing an impossible/invalid trip.
    pub fn impossible() -> Self {
        Self {
            energy_cost: Energy::MAX,
            travel_ticks: Ticks::MAX,
        }
    }

    /// Returns true if this represents an impossible trip.
    pub fn is_impossible(&self) -> bool {
        self.energy_cost == Energy::MAX || self.travel_ticks == Ticks::MAX
    }

    /// Returns the total round-trip cost (doubles both energy and travel time).
    pub fn round_trip(&self) -> Self {
        Self {
            energy_cost: self.energy_cost.saturating_mul(2),
            travel_ticks: self.travel_ticks.saturating_mul(2),
        }
    }
}

/// Parameters for trip cost calculation.
#[derive(Debug, Clone, Copy)]
pub struct TripParams {
    /// Source coordinates.
    pub from: Coordinates,
    /// Destination coordinates.
    pub to: Coordinates,
    /// Regular drone speed (distance per tick).
    pub regular_speed: f32,
    /// Regular drone energy cost per unit distance.
    pub regular_energy_per_distance: Energy,
    /// Warp drone speed (distance per tick).
    pub warp_speed: f32,
    /// Fixed warp energy cost per trip.
    pub warp_energy_cost: Energy,
    /// Fixed warp travel time in ticks.
    pub warp_travel_ticks: Ticks,
}

impl TripParams {
    /// Creates new trip parameters.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        from: Coordinates,
        to: Coordinates,
        regular_speed: f32,
        regular_energy_per_distance: Energy,
        warp_speed: f32,
        warp_energy_cost: Energy,
        warp_travel_ticks: Ticks,
    ) -> Self {
        Self {
            from,
            to,
            regular_speed,
            regular_energy_per_distance,
            warp_speed,
            warp_energy_cost,
            warp_travel_ticks,
        }
    }

    /// Returns true if the source and destination are in different dimensions.
    pub fn is_cross_dimension(&self) -> bool {
        !self.from.same_dimension(&self.to)
    }

    /// Returns the Euclidean distance if same dimension, None otherwise.
    pub fn distance(&self) -> Option<f32> {
        self.from.distance_to(&self.to)
    }
}

/// Calculates the one-way cost for a Regular transport trip.
///
/// Returns `TripCost::impossible()` if the source and destination are in different
/// dimensions (Regular transport cannot cross dimensions).
pub fn regular_trip_cost(params: &TripParams) -> TripCost {
    // Regular transport requires same dimension
    let Some(distance) = params.distance() else {
        return TripCost::impossible();
    };

    let energy_cost = (distance * params.regular_energy_per_distance as f32).ceil() as Energy;
    let travel_ticks = if params.regular_speed > 0.0 {
        (distance / params.regular_speed).ceil() as Ticks
    } else {
        Ticks::MAX
    };

    TripCost::new(energy_cost, travel_ticks)
}

/// Calculates the one-way cost for a Warp transport trip.
///
/// Warp transport has fixed cost regardless of distance and can cross dimensions.
pub fn warp_trip_cost(params: &TripParams) -> TripCost {
    TripCost::new(params.warp_energy_cost, params.warp_travel_ticks)
}

/// Calculates the trip cost for a specific transport mode.
pub fn trip_cost_for_mode(params: &TripParams, mode: TransportMode) -> TripCost {
    match mode {
        TransportMode::Regular => regular_trip_cost(params),
        TransportMode::Warp => warp_trip_cost(params),
    }
}

/// Determines the best transport mode for a trip.
///
/// Mode selection logic:
/// - If different dimensions, must use Warp (if available)
/// - If same dimension, prefer Regular (lower energy cost) unless unavailable
///
/// Returns `None` if no mode is available for the trip.
pub fn determine_transport_mode(
    params: &TripParams,
    has_regular_drone: bool,
    has_warp_drone: bool,
    available_energy: Energy,
) -> Option<TransportMode> {
    if params.is_cross_dimension() {
        // Cross-dimension: must use Warp
        if has_warp_drone {
            let warp_cost = warp_trip_cost(params).round_trip();
            if available_energy >= warp_cost.energy_cost {
                return Some(TransportMode::Warp);
            }
        }
        None // No warp drone or insufficient energy
    } else {
        // Same dimension: prefer Regular, fallback to Warp
        if has_regular_drone {
            let regular_cost = regular_trip_cost(params).round_trip();
            if available_energy >= regular_cost.energy_cost {
                return Some(TransportMode::Regular);
            }
        }
        // Try Warp as fallback
        if has_warp_drone {
            let warp_cost = warp_trip_cost(params).round_trip();
            if available_energy >= warp_cost.energy_cost {
                return Some(TransportMode::Warp);
            }
        }
        None // No drone or insufficient energy
    }
}

/// Returns true if the station can afford a round-trip with the given mode.
pub fn can_afford_trip(params: &TripParams, mode: TransportMode, available_energy: Energy) -> bool {
    let cost = trip_cost_for_mode(params, mode).round_trip();
    !cost.is_impossible() && available_energy >= cost.energy_cost
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_params(from: Coordinates, to: Coordinates) -> TripParams {
        TripParams {
            from,
            to,
            regular_speed: 10.0,
            regular_energy_per_distance: 2,
            warp_speed: 5.0,
            warp_energy_cost: 100,
            warp_travel_ticks: 10,
        }
    }

    #[test]
    fn regular_cost_same_dimension() {
        let params = make_params(
            Coordinates::new(0.0, 0.0),
            Coordinates::new(30.0, 40.0), // distance = 50
        );

        let cost = regular_trip_cost(&params);
        assert_eq!(cost.energy_cost, 100); // 50 * 2
        assert_eq!(cost.travel_ticks, 5); // 50 / 10
    }

    #[test]
    fn regular_cost_different_dimension_is_impossible() {
        let params = make_params(
            Coordinates::with_dimension(0.0, 0.0, 0),
            Coordinates::with_dimension(30.0, 40.0, 1),
        );

        let cost = regular_trip_cost(&params);
        assert!(cost.is_impossible());
    }

    #[test]
    fn warp_cost_fixed_regardless_of_distance() {
        let params1 = make_params(Coordinates::new(0.0, 0.0), Coordinates::new(30.0, 40.0));

        let params2 = make_params(Coordinates::new(0.0, 0.0), Coordinates::new(300.0, 400.0));

        let cost1 = warp_trip_cost(&params1);
        let cost2 = warp_trip_cost(&params2);

        assert_eq!(cost1.energy_cost, cost2.energy_cost);
        assert_eq!(cost1.travel_ticks, cost2.travel_ticks);
        assert_eq!(cost1.energy_cost, 100);
        assert_eq!(cost1.travel_ticks, 10);
    }

    #[test]
    fn warp_cost_cross_dimension() {
        let params = make_params(
            Coordinates::with_dimension(0.0, 0.0, 0),
            Coordinates::with_dimension(30.0, 40.0, 1),
        );

        let cost = warp_trip_cost(&params);
        assert_eq!(cost.energy_cost, 100);
        assert_eq!(cost.travel_ticks, 10);
    }

    #[test]
    fn round_trip_doubles_cost() {
        let cost = TripCost::new(50, 5);
        let round = cost.round_trip();
        assert_eq!(round.energy_cost, 100);
        assert_eq!(round.travel_ticks, 10);
    }

    #[test]
    fn determine_mode_cross_dimension_requires_warp() {
        let params = make_params(
            Coordinates::with_dimension(0.0, 0.0, 0),
            Coordinates::with_dimension(0.0, 0.0, 1),
        );

        // With regular drone only - no mode available
        let mode = determine_transport_mode(&params, true, false, 10000);
        assert_eq!(mode, None);

        // With warp drone - uses warp
        let mode = determine_transport_mode(&params, false, true, 10000);
        assert_eq!(mode, Some(TransportMode::Warp));
    }

    #[test]
    fn determine_mode_same_dimension_prefers_regular() {
        let params = make_params(
            Coordinates::new(0.0, 0.0),
            Coordinates::new(10.0, 0.0), // distance = 10, regular cost = 20 * 2 = 40 round trip
        );

        // With both drones - prefers regular
        let mode = determine_transport_mode(&params, true, true, 10000);
        assert_eq!(mode, Some(TransportMode::Regular));
    }

    #[test]
    fn determine_mode_insufficient_energy() {
        let params = make_params(
            Coordinates::new(0.0, 0.0),
            Coordinates::new(100.0, 0.0), // distance = 100, regular cost = 200 * 2 = 400 round trip
        );

        // Regular drone but not enough energy
        let mode = determine_transport_mode(&params, true, false, 100);
        assert_eq!(mode, None);

        // Warp might still work (fixed cost 100 * 2 = 200 round trip)
        let mode = determine_transport_mode(&params, false, true, 200);
        assert_eq!(mode, Some(TransportMode::Warp));
    }
}
