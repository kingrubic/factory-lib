//! Transport cost configuration and calculation for drone logistics.
//!
//! Costs use a unified formula: `total = static_cost + (cost_per_distance * distance)`
//! applied separately for energy and travel time, for both Regular and Warp modes.
//!
//! Configuration is per-network via `TransportCostConfig`, registered centrally in
//! `TransportCostConfigRegistry` (same pattern as `SlotLimitConfigRegistry`).

use factory_types::{Coordinates, Energy, Ticks, TransportCostConfigId, TransportMode};

// =============================================================================
// TransportDistance
// =============================================================================

/// Distance between two stations, determining the transport mode.
///
/// Local distance means same warp position — only Regular transport is allowed.
/// Warp distance means different warp position — only Warp transport is allowed.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TransportDistance {
    /// Same warp position: local Euclidean distance. Uses Regular transport.
    Local(f32),
    /// Different warp position: warp-space Euclidean distance. Uses Warp transport.
    Warp(f32),
}

impl TransportDistance {
    /// Computes the transport distance between two coordinate positions.
    ///
    /// Same warp position → `Local` (Euclidean local distance).
    /// Different warp position → `Warp` (Euclidean warp distance).
    pub fn between(from: &Coordinates, to: &Coordinates) -> Self {
        if let Some(local) = from.distance_to(to) {
            Self::Local(local)
        } else {
            Self::Warp(from.warp_distance_to(to))
        }
    }

    /// Returns the transport mode implied by this distance variant.
    pub fn mode(&self) -> TransportMode {
        match self {
            Self::Local(_) => TransportMode::Regular,
            Self::Warp(_) => TransportMode::Warp,
        }
    }
}

// =============================================================================
// TransportCostConfig
// =============================================================================

/// Transport cost configuration for a drone network.
///
/// Cost formula: `total = static_cost + (cost_per_distance * distance)`
///
/// Applied separately for energy and travel time, for both regular and warp modes.
/// Regular transport is same-dimension only; warp can cross dimensions.
///
/// **Tuning note**: `regular_static_ticks` and `warp_static_ticks` set the minimum
/// flight duration (the cost at zero distance). These values are important for
/// inter-segment multiplayer latency — too low and items teleport near-instantly
/// between nearby stations, too high and short-range logistics feel sluggish.
#[derive(Debug, Clone, PartialEq)]
pub struct TransportCostConfig {
    // Regular transport (same-dimension only)
    /// Fixed energy cost per regular trip (one-way).
    pub regular_static_energy: Energy,
    /// Energy cost per unit of Euclidean distance (one-way).
    pub regular_energy_per_distance: Energy,
    /// Fixed travel time per regular trip (one-way), in ticks.
    pub regular_static_ticks: Ticks,
    /// Travel time per unit of Euclidean distance, in ticks per unit.
    /// This is the inverse of drone speed: `ticks_per_distance = 1.0 / speed`.
    pub regular_ticks_per_distance: f32,

    // Warp transport (any dimension)
    /// Fixed energy cost per warp trip (one-way).
    pub warp_static_energy: Energy,
    /// Energy cost per unit of Euclidean distance for warp (one-way).
    /// For cross-dimension trips where distance is undefined, only static cost applies.
    pub warp_energy_per_distance: Energy,
    /// Fixed travel time per warp trip (one-way), in ticks.
    pub warp_static_ticks: Ticks,
    /// Travel time per unit of Euclidean distance for warp, in ticks per unit.
    /// For cross-dimension trips where distance is undefined, only static ticks apply.
    pub warp_ticks_per_distance: f32,
}

impl TransportCostConfig {
    /// Creates a default configuration suitable for testing.
    ///
    /// Regular: 0 static + 2 energy/distance, 30 static + 0.1 ticks/distance
    /// Warp: 100 static + 0 energy/distance, 30 static + 0 ticks/distance
    pub fn default_config() -> Self {
        Self {
            regular_static_energy: 0,
            regular_energy_per_distance: 2,
            regular_static_ticks: 30,
            regular_ticks_per_distance: 0.1, // 10 units per tick
            warp_static_energy: 100,
            warp_energy_per_distance: 0,
            warp_static_ticks: 30,
            warp_ticks_per_distance: 0.0,
        }
    }

    /// Calculates the one-way cost for a Regular transport trip.
    ///
    /// Returns `TripCost::impossible()` if distance is `None` (different dimensions).
    pub fn regular_cost(&self, distance: Option<f32>) -> TripCost {
        let Some(distance) = distance else {
            return TripCost::impossible();
        };

        let energy_cost = self.regular_static_energy
            + (distance * self.regular_energy_per_distance as f32).ceil() as Energy;
        let travel_ticks = self.regular_static_ticks
            + (distance * self.regular_ticks_per_distance).ceil() as Ticks;

        TripCost::new(energy_cost, travel_ticks)
    }

    /// Calculates the one-way cost for a Warp transport trip.
    ///
    /// `warp_distance` is the Euclidean distance between warp-space coordinates.
    /// Stations at the same warp position have `warp_distance = 0.0`.
    pub fn warp_cost(&self, warp_distance: f32) -> TripCost {
        let energy_cost = self.warp_static_energy
            + (warp_distance * self.warp_energy_per_distance as f32).ceil() as Energy;
        let travel_ticks =
            self.warp_static_ticks + (warp_distance * self.warp_ticks_per_distance).ceil() as Ticks;

        TripCost::new(energy_cost, travel_ticks)
    }

    /// Calculates the one-way cost for a transport distance.
    ///
    /// Local distance → regular cost, Warp distance → warp cost.
    pub fn cost_for_distance(&self, distance: TransportDistance) -> TripCost {
        match distance {
            TransportDistance::Local(d) => self.regular_cost(Some(d)),
            TransportDistance::Warp(d) => self.warp_cost(d),
        }
    }

    /// Determines whether transport is feasible for the given distance.
    ///
    /// Local distance requires a regular drone; warp distance requires a warp drone.
    /// There is no fallback — local trips cannot use warp, and vice versa.
    ///
    /// Returns `None` if no appropriate drone or insufficient energy.
    pub fn determine_transport_mode(
        &self,
        distance: TransportDistance,
        has_regular_drone: bool,
        has_warp_drone: bool,
        available_energy: Energy,
    ) -> Option<TransportMode> {
        match distance {
            TransportDistance::Local(d) => {
                if has_regular_drone {
                    let cost = self.regular_cost(Some(d)).round_trip();
                    if available_energy >= cost.energy_cost {
                        return Some(TransportMode::Regular);
                    }
                }
                None
            }
            TransportDistance::Warp(d) => {
                if has_warp_drone {
                    let cost = self.warp_cost(d).round_trip();
                    if available_energy >= cost.energy_cost {
                        return Some(TransportMode::Warp);
                    }
                }
                None
            }
        }
    }
}

impl Default for TransportCostConfig {
    fn default() -> Self {
        Self::default_config()
    }
}

// =============================================================================
// TransportCostConfigRegistry
// =============================================================================

/// Central registry of `TransportCostConfig` instances.
///
/// Drone networks reference configs by `TransportCostConfigId`. Multiple networks
/// can share the same config ID. Modifying a config in the registry is immediately
/// visible to all networks using that ID on their next scheduling cycle.
///
/// Follows the same pattern as `SlotLimitConfigRegistry`.
#[derive(Debug, Clone, Default)]
pub struct TransportCostConfigRegistry {
    configs: Vec<TransportCostConfig>,
}

impl TransportCostConfigRegistry {
    /// Creates an empty registry.
    pub const fn new() -> Self {
        Self {
            configs: Vec::new(),
        }
    }

    /// Registers a config and returns its ID.
    pub fn add(&mut self, config: TransportCostConfig) -> TransportCostConfigId {
        let id = TransportCostConfigId(self.configs.len() as u32);
        self.configs.push(config);
        id
    }

    /// Returns a reference to the config, or `None` if the ID is invalid.
    #[inline]
    pub fn try_get(&self, id: TransportCostConfigId) -> Option<&TransportCostConfig> {
        self.configs.get(id.0 as usize)
    }

    /// Returns a reference to the config for the given ID.
    ///
    /// # Panics
    ///
    /// Panics if the ID is not registered.
    #[inline]
    pub fn get(&self, id: TransportCostConfigId) -> &TransportCostConfig {
        self.configs
            .get(id.0 as usize)
            .expect("TransportCostConfigId not found in registry — stale or invalid ID")
    }

    /// Replaces the config at `id` with `config`. Returns `true` if the ID was valid.
    pub fn set(&mut self, id: TransportCostConfigId, config: TransportCostConfig) -> bool {
        if let Some(slot) = self.configs.get_mut(id.0 as usize) {
            *slot = config;
            true
        } else {
            false
        }
    }

    /// Returns the number of registered configs.
    pub fn len(&self) -> usize {
        self.configs.len()
    }

    /// Returns `true` if no configs are registered.
    pub fn is_empty(&self) -> bool {
        self.configs.is_empty()
    }

    /// Creates a registry with a single default config registered.
    pub fn with_default() -> (Self, TransportCostConfigId) {
        let mut registry = Self::new();
        let id = registry.add(TransportCostConfig::default());
        (registry, id)
    }
}

// =============================================================================
// TripCost
// =============================================================================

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

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> TransportCostConfig {
        TransportCostConfig {
            regular_static_energy: 10,
            regular_energy_per_distance: 2,
            regular_static_ticks: 5,
            regular_ticks_per_distance: 0.1, // 10 distance units per tick
            warp_static_energy: 100,
            warp_energy_per_distance: 0,
            warp_static_ticks: 10,
            warp_ticks_per_distance: 0.0,
        }
    }

    // =========================================================================
    // Regular Cost Tests
    // =========================================================================

    #[test]
    fn regular_cost_same_dimension() {
        let config = test_config();
        // distance = 50
        let from = Coordinates::new(0.0, 0.0);
        let to = Coordinates::new(30.0, 40.0);
        let distance = from.distance_to(&to);

        let cost = config.regular_cost(distance);
        // energy = 10 + ceil(50 * 2) = 110
        assert_eq!(cost.energy_cost, 110);
        // ticks = 5 + ceil(50 * 0.1) = 10
        assert_eq!(cost.travel_ticks, 10);
    }

    #[test]
    fn regular_cost_cross_warp_is_impossible() {
        let config = test_config();
        let from = Coordinates::with_warp(0.0, 0.0, 0, 0, 0);
        let to = Coordinates::with_warp(30.0, 40.0, 1, 0, 0);
        let distance = from.distance_to(&to);

        let cost = config.regular_cost(distance);
        assert!(cost.is_impossible());
    }

    #[test]
    fn regular_cost_zero_distance() {
        let config = test_config();
        let cost = config.regular_cost(Some(0.0));
        // energy = 10 + 0 = 10 (static only)
        assert_eq!(cost.energy_cost, 10);
        // ticks = 5 + 0 = 5 (static only)
        assert_eq!(cost.travel_ticks, 5);
    }

    // =========================================================================
    // Warp Cost Tests
    // =========================================================================

    #[test]
    fn warp_cost_same_warp_position() {
        let config = test_config();
        // Same warp position: warp_distance = 0
        let cost = config.warp_cost(0.0);
        // energy = 100 + ceil(0 * 0) = 100 (static only)
        assert_eq!(cost.energy_cost, 100);
        // ticks = 10 + ceil(0 * 0.0) = 10
        assert_eq!(cost.travel_ticks, 10);
    }

    #[test]
    fn warp_cost_cross_warp() {
        let config = test_config();
        // Cross-warp with warp_distance=50, default per-distance=0, so still static only
        let cost = config.warp_cost(50.0);
        assert_eq!(cost.energy_cost, 100);
        assert_eq!(cost.travel_ticks, 10);
    }

    #[test]
    fn warp_cost_with_per_distance() {
        let mut config = test_config();
        config.warp_energy_per_distance = 1;
        config.warp_ticks_per_distance = 0.05;

        let cost = config.warp_cost(100.0);
        // energy = 100 + ceil(100 * 1) = 200
        assert_eq!(cost.energy_cost, 200);
        // ticks = 10 + ceil(100 * 0.05) = 15
        assert_eq!(cost.travel_ticks, 15);
    }

    // =========================================================================
    // Round Trip Tests
    // =========================================================================

    #[test]
    fn round_trip_doubles_cost() {
        let cost = TripCost::new(50, 5);
        let round = cost.round_trip();
        assert_eq!(round.energy_cost, 100);
        assert_eq!(round.travel_ticks, 10);
    }

    // =========================================================================
    // Mode Selection Tests
    // =========================================================================

    #[test]
    fn determine_mode_cross_warp_requires_warp() {
        let config = test_config();

        // Warp distance: regular drone only → no mode available
        let mode =
            config.determine_transport_mode(TransportDistance::Warp(5.0), true, false, 10000);
        assert_eq!(mode, None);

        // Warp distance: warp drone → uses warp
        let mode =
            config.determine_transport_mode(TransportDistance::Warp(5.0), false, true, 10000);
        assert_eq!(mode, Some(TransportMode::Warp));
    }

    #[test]
    fn determine_mode_local_uses_regular() {
        let config = test_config();
        // Local distance: both drone types available → uses Regular (no fallback to Warp)
        let mode =
            config.determine_transport_mode(TransportDistance::Local(10.0), true, true, 10000);
        assert_eq!(mode, Some(TransportMode::Regular));
    }

    #[test]
    fn determine_mode_local_no_fallback_to_warp() {
        let config = test_config();
        // Local distance = 100
        // Regular round trip energy = (10 + ceil(100*2)) * 2 = 210 * 2 = 420
        // Has both drone types, but only 300 energy → not enough for regular
        // No fallback to warp for local distance
        let mode =
            config.determine_transport_mode(TransportDistance::Local(100.0), true, true, 300);
        assert_eq!(mode, None);
    }

    #[test]
    fn determine_mode_insufficient_energy() {
        let config = test_config();
        let mode = config.determine_transport_mode(TransportDistance::Local(100.0), true, true, 10);
        assert_eq!(mode, None);
    }

    // =========================================================================
    // Registry Tests
    // =========================================================================

    #[test]
    fn registry_add_and_get() {
        let mut registry = TransportCostConfigRegistry::new();
        let id = registry.add(test_config());
        assert_eq!(registry.get(id).regular_static_energy, 10);
    }

    #[test]
    fn registry_try_get_returns_none_for_invalid_id() {
        let registry = TransportCostConfigRegistry::new();
        assert!(registry.try_get(TransportCostConfigId(0)).is_none());
    }

    #[test]
    #[should_panic(expected = "TransportCostConfigId not found in registry")]
    fn registry_get_panics_for_invalid_id() {
        let registry = TransportCostConfigRegistry::new();
        registry.get(TransportCostConfigId(0));
    }

    #[test]
    fn registry_set_replaces_config() {
        let mut registry = TransportCostConfigRegistry::new();
        let id = registry.add(test_config());
        let mut updated = test_config();
        updated.regular_static_energy = 999;
        assert!(registry.set(id, updated));
        assert_eq!(registry.get(id).regular_static_energy, 999);
    }

    #[test]
    fn registry_with_default_creates_valid_config() {
        let (registry, id) = TransportCostConfigRegistry::with_default();
        assert_eq!(registry.len(), 1);
        let config = registry.get(id);
        assert_eq!(config.regular_static_ticks, 30);
    }
}
