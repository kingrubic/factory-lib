//! Transport-cost configuration for drone networks.
//!
//! Per-network cost parameters (`TransportCostConfig`,
//! `TransportCostConfigRegistry`) controlling drone speed and energy
//! costs, plus the `TripCost` result type. Station structure lives in
//! `factory_core::drone::config`; the trip-cost side is
//! consumer-domain and lives here.

use crate::transport::TransportDistance;
use factory_spatial_types::Fixed;
use factory_types::{CompactEnergy, Ticks, TransportCostConfigId, TransportMode};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Saturating cast `u128` → `u32`. The trip-cost outputs are `u32`
/// (`CompactEnergy` / `Ticks`); the fixed-point cost helpers
/// ([`Fixed::mul_ceil_int`] / [`Fixed::div_ceil_int`]) return `u128` so large
/// 3-D coordinate distances can't overflow mid-computation (codex-r1).
#[inline]
fn saturating_u32(v: u128) -> u32 {
    v.min(u32::MAX as u128) as u32
}

// =============================================================================
// TransportCostConfig
// =============================================================================

/// Transport cost configuration for a drone network.
///
/// Cost formula: `total = static_cost + (cost_per_distance * distance)`
///
/// Applied separately for energy and travel time, for both local and global modes.
/// Local transport is same global position only; global can cross positions.
///
/// **Tuning note**: `local_static_ticks` and `global_static_ticks` set the minimum
/// flight duration (the cost at zero distance). These values are important for
/// inter-segment multiplayer latency — too low and items teleport near-instantly
/// between nearby stations, too high and short-range logistics feel sluggish.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct TransportCostConfig {
    // Local transport (same global position only)
    /// Fixed energy cost per local trip (one-way).
    pub local_static_energy: CompactEnergy,
    /// Energy cost per unit of Euclidean distance (one-way).
    pub local_energy_per_distance: CompactEnergy,
    /// Fixed travel time per local trip (one-way), in ticks.
    pub local_static_ticks: Ticks,
    /// Distance units a drone covers per tick for local transport.
    /// `0` means distance does not contribute to travel time (instant).
    pub local_distance_per_tick: u32,

    // Global transport (any global position)
    /// Fixed energy cost per global trip (one-way).
    pub global_static_energy: CompactEnergy,
    /// Energy cost per unit of Euclidean distance for global transport (one-way).
    /// For cross-position trips where distance is undefined, only static cost applies.
    pub global_energy_per_distance: CompactEnergy,
    /// Fixed travel time per global trip (one-way), in ticks.
    pub global_static_ticks: Ticks,
    /// Distance units a drone covers per tick for global transport.
    /// `0` means distance does not contribute to travel time (instant).
    pub global_distance_per_tick: u32,

    // Cargo capacity
    /// Maximum items a drone can carry per trip (applies to both local and global).
    /// `0` means no limit — trip size is bounded only by per-slot `max_batch_size`
    /// and supplier availability. Updated globally via research upgrades.
    pub max_drone_capacity: u16,
}

impl TransportCostConfig {
    /// Creates a default configuration suitable for testing.
    ///
    /// Local: 0 static + 2 energy/distance, 30 static + 10 distance/tick
    /// Global: 100 static + 0 energy/distance, 30 static + 0 distance/tick
    pub fn default_config() -> Self {
        Self {
            local_static_energy: 0,
            local_energy_per_distance: 2,
            local_static_ticks: 30,
            local_distance_per_tick: 10,
            global_static_energy: 100,
            global_energy_per_distance: 0,
            global_static_ticks: 30,
            global_distance_per_tick: 0,
            max_drone_capacity: 0,
        }
    }

    /// Calculates the one-way cost for a Local transport trip.
    ///
    /// Returns `TripCost::impossible()` if distance is `None` (different global positions).
    pub fn local_cost(&self, distance: Option<Fixed>) -> TripCost {
        let Some(distance) = distance else {
            return TripCost::impossible();
        };

        let energy_cost = self.local_static_energy.saturating_add(saturating_u32(
            distance.mul_ceil_int(self.local_energy_per_distance as u64),
        ));
        let distance_ticks = if self.local_distance_per_tick > 0 {
            saturating_u32(distance.div_ceil_int(self.local_distance_per_tick as u64))
        } else {
            0
        };
        // Leg-horizon clamp — keeps every flight-derived
        // deadline inside the serial-comparison half-range (see
        // `MAX_FLIGHT_LEG_TICKS`). Saturating add also absorbs
        // static+distance u32 overflow.
        let travel_ticks = self
            .local_static_ticks
            .saturating_add(distance_ticks)
            .min(crate::policy::MAX_FLIGHT_LEG_TICKS);

        TripCost::new(energy_cost, travel_ticks)
    }

    /// Calculates the one-way cost for a Global transport trip.
    ///
    /// `global_distance` is the Euclidean distance between global-space coordinates.
    /// Stations at the same global position have `global_distance = 0.0`.
    pub fn global_cost(&self, global_distance: Fixed) -> TripCost {
        let energy_cost = self.global_static_energy.saturating_add(saturating_u32(
            global_distance.mul_ceil_int(self.global_energy_per_distance as u64),
        ));
        let distance_ticks = if self.global_distance_per_tick > 0 {
            saturating_u32(global_distance.div_ceil_int(self.global_distance_per_tick as u64))
        } else {
            0
        };
        // Leg-horizon clamp (see `local_cost` / the
        // `MAX_FLIGHT_LEG_TICKS` doc).
        let travel_ticks = self
            .global_static_ticks
            .saturating_add(distance_ticks)
            .min(crate::policy::MAX_FLIGHT_LEG_TICKS);

        TripCost::new(energy_cost, travel_ticks)
    }

    /// Calculates the one-way cost for a transport distance.
    ///
    /// Local distance → local cost, Global distance → global cost.
    pub fn cost_for_distance(&self, distance: TransportDistance) -> TripCost {
        match distance {
            TransportDistance::Local(d) => self.local_cost(Some(d)),
            TransportDistance::Global(d) => self.global_cost(d),
        }
    }

    /// Determines whether transport is feasible for the given distance.
    ///
    /// Local distance requires a local drone; global distance requires a global drone.
    /// There is no fallback — local trips cannot use global, and vice versa.
    ///
    /// Returns `None` if no appropriate drone or insufficient energy.
    pub fn determine_transport_mode(
        &self,
        distance: TransportDistance,
        has_local_drone: bool,
        has_global_drone: bool,
        available_energy: CompactEnergy,
    ) -> Option<TransportMode> {
        match distance {
            TransportDistance::Local(d) => {
                if has_local_drone {
                    let cost = self.local_cost(Some(d)).round_trip();
                    if available_energy >= cost.energy_cost {
                        return Some(TransportMode::Local);
                    }
                }
                None
            }
            TransportDistance::Global(d) => {
                if has_global_drone {
                    let cost = self.global_cost(d).round_trip();
                    if available_energy >= cost.energy_cost {
                        return Some(TransportMode::Global);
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
#[derive(Debug, Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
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

    /// Iterates `(TransportCostConfigId, &TransportCostConfig)` pairs
    /// in registration order. (Each config is soft-validated against
    /// `drone_pipeline_delay` at registration time; the delay has no
    /// runtime setter, though a snapshot / universe-context restore can
    /// replace both the delay and the registry without re-running these
    /// checks — see
    /// [`SpatialSim::add_transport_cost_config`](crate::SpatialSim::add_transport_cost_config).)
    pub fn iter(&self) -> impl Iterator<Item = (TransportCostConfigId, &TransportCostConfig)> {
        self.configs
            .iter()
            .enumerate()
            .map(|(idx, c)| (TransportCostConfigId(idx as u32), c))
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
    pub energy_cost: CompactEnergy,
    /// Travel time in ticks.
    pub travel_ticks: Ticks,
}

impl TripCost {
    /// Creates a new trip cost.
    pub fn new(energy_cost: CompactEnergy, travel_ticks: Ticks) -> Self {
        Self {
            energy_cost,
            travel_ticks,
        }
    }

    /// Returns a trip cost representing an impossible/invalid trip.
    pub fn impossible() -> Self {
        Self {
            energy_cost: CompactEnergy::MAX,
            travel_ticks: Ticks::MAX,
        }
    }

    /// Returns true if this represents an impossible trip.
    pub fn is_impossible(&self) -> bool {
        self.energy_cost == CompactEnergy::MAX || self.travel_ticks == Ticks::MAX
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
    use factory_spatial_types::{Fixed, GlobalPosition, LocalCoords, WorldCoords};

    fn test_config() -> TransportCostConfig {
        TransportCostConfig {
            local_static_energy: 10,
            local_energy_per_distance: 2,
            local_static_ticks: 5,
            local_distance_per_tick: 10,
            global_static_energy: 100,
            global_energy_per_distance: 0,
            global_static_ticks: 10,
            global_distance_per_tick: 0,
            max_drone_capacity: 0,
        }
    }

    // =========================================================================
    // Local Cost Tests
    // =========================================================================

    #[test]
    fn local_cost_same_position() {
        let config = test_config();
        // distance = 50
        let from = GlobalPosition::at_origin(0, 0);
        let to = GlobalPosition::at_origin(30, 40);
        let distance = from.local_distance_to(&to);

        let cost = config.local_cost(distance);
        // energy = 10 + ceil(50 * 2) = 110
        assert_eq!(cost.energy_cost, 110);
        // ticks = 5 + ceil(50 / 10) = 10
        assert_eq!(cost.travel_ticks, 10);
    }

    #[test]
    fn local_cost_cross_global_is_impossible() {
        let config = test_config();
        let from = GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0));
        let to = GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(30, 40));
        let distance = from.local_distance_to(&to);

        let cost = config.local_cost(distance);
        assert!(cost.is_impossible());
    }

    #[test]
    fn local_cost_zero_distance() {
        let config = test_config();
        let cost = config.local_cost(Some(Fixed::from_int(0)));
        // energy = 10 + 0 = 10 (static only)
        assert_eq!(cost.energy_cost, 10);
        // ticks = 5 + 0 = 5 (static only)
        assert_eq!(cost.travel_ticks, 5);
    }

    // =========================================================================
    // Global Cost Tests
    // =========================================================================

    #[test]
    fn global_cost_same_position() {
        let config = test_config();
        // Same global position: global_distance = 0
        let cost = config.global_cost(Fixed::from_int(0));
        // energy = 100 + ceil(0 * 0) = 100 (static only)
        assert_eq!(cost.energy_cost, 100);
        // ticks = 10 + 0 (distance_per_tick=0, instant) = 10
        assert_eq!(cost.travel_ticks, 10);
    }

    #[test]
    fn global_cost_cross_position() {
        let config = test_config();
        // Cross-position with global_distance=50, default per-distance=0, so still static only
        let cost = config.global_cost(Fixed::from_int(50));
        assert_eq!(cost.energy_cost, 100);
        assert_eq!(cost.travel_ticks, 10);
    }

    #[test]
    fn global_cost_with_per_distance() {
        let mut config = test_config();
        config.global_energy_per_distance = 1;
        config.global_distance_per_tick = 20;

        let cost = config.global_cost(Fixed::from_int(100));
        // energy = 100 + ceil(100 * 1) = 200
        assert_eq!(cost.energy_cost, 200);
        // ticks = 10 + ceil(100 / 20) = 15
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
    fn determine_mode_cross_position_requires_global() {
        let config = test_config();

        // Global distance: local drone only → no mode available
        let mode = config.determine_transport_mode(
            TransportDistance::Global(Fixed::from_int(5)),
            true,
            false,
            10000,
        );
        assert_eq!(mode, None);

        // Global distance: global drone → uses global
        let mode = config.determine_transport_mode(
            TransportDistance::Global(Fixed::from_int(5)),
            false,
            true,
            10000,
        );
        assert_eq!(mode, Some(TransportMode::Global));
    }

    #[test]
    fn determine_mode_local_uses_local() {
        let config = test_config();
        // Local distance: both drone types available → uses Local (no fallback to Global)
        let mode = config.determine_transport_mode(
            TransportDistance::Local(Fixed::from_int(10)),
            true,
            true,
            10000,
        );
        assert_eq!(mode, Some(TransportMode::Local));
    }

    #[test]
    fn determine_mode_local_no_fallback_to_global() {
        let config = test_config();
        // Local distance = 100
        // Local round trip energy = (10 + ceil(100*2)) * 2 = 210 * 2 = 420
        // Has both drone types, but only 300 energy → not enough for local
        // No fallback to global for local distance
        let mode = config.determine_transport_mode(
            TransportDistance::Local(Fixed::from_int(100)),
            true,
            true,
            300,
        );
        assert_eq!(mode, None);
    }

    #[test]
    fn determine_mode_insufficient_energy() {
        let config = test_config();
        let mode = config.determine_transport_mode(
            TransportDistance::Local(Fixed::from_int(100)),
            true,
            true,
            10,
        );
        assert_eq!(mode, None);
    }

    // =========================================================================
    // Registry Tests
    // =========================================================================

    #[test]
    fn registry_add_and_get() {
        let mut registry = TransportCostConfigRegistry::new();
        let id = registry.add(test_config());
        assert_eq!(registry.get(id).local_static_energy, 10);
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
        updated.local_static_energy = 999;
        assert!(registry.set(id, updated));
        assert_eq!(registry.get(id).local_static_energy, 999);
    }

    #[test]
    fn registry_with_default_creates_valid_config() {
        let (registry, id) = TransportCostConfigRegistry::with_default();
        assert_eq!(registry.len(), 1);
        let config = registry.get(id);
        assert_eq!(config.local_static_ticks, 30);
    }
}
