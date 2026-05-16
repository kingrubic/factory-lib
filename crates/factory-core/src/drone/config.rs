//! Configuration types for drone logistics stations and transport costs.
//!
//! Station configuration (`StationConfig`, `StationSlotConfig`, `DroneModeConfig`)
//! defines per-station structure. Transport cost configuration (`TransportCostConfig`,
//! `TransportCostConfigRegistry`) is per-network and controls drone speed and energy costs.

use super::transport::TransportDistance;
use factory_types::{
    CompactEnergy, CompactPower, ItemType, SlotLimitConfigId, Ticks, TransportCostConfigId,
    TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

// =============================================================================
// Slot Configuration
// =============================================================================

/// Mode for a station slot: supply items to the network or demand items from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum SlotMode {
    /// Slot supplies items to the network (other stations can pull from here).
    /// If `push_enabled` is true, this station can initiate trips to demanders.
    Supply { push_enabled: bool },
    /// Slot demands items from the network (will pull from suppliers).
    Demand,
    /// Slot is disabled and does not participate in drone logistics.
    #[default]
    Disabled,
}

/// Configuration for a station slot.
/// Used when configuring an unconfigured slot or reconfiguring an existing slot.
#[derive(Debug, Clone)]
pub struct SlotConfiguration {
    /// Item type filter for this slot.
    pub item_type: ItemType,
    /// Mode: supply, demand, or disabled.
    pub mode: SlotMode,
    /// Maximum number of items this slot can hold.
    pub capacity: u16,
    /// Minimum batch size before shipping.
    pub min_batch_size: u16,
    /// Maximum batch size per drone trip (0 = no limit, request full quantity).
    pub max_batch_size: u16,
}

impl SlotConfiguration {
    /// Creates a supply slot configuration.
    pub fn supply(item_type: ItemType, capacity: u16, push_enabled: bool) -> Self {
        Self {
            item_type,
            capacity,
            mode: SlotMode::Supply { push_enabled },
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Creates a demand slot configuration.
    pub fn demand(item_type: ItemType, capacity: u16) -> Self {
        Self {
            item_type,
            capacity,
            mode: SlotMode::Demand,
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Sets the minimum batch size.
    pub fn with_min_batch_size(mut self, min_batch_size: u16) -> Self {
        debug_assert!(
            self.max_batch_size == 0 || self.max_batch_size >= min_batch_size,
            "min_batch_size ({min_batch_size}) must be <= max_batch_size ({})",
            self.max_batch_size
        );
        self.min_batch_size = min_batch_size;
        self
    }

    /// Sets the maximum batch size per drone trip (0 = no limit).
    pub fn with_max_batch_size(mut self, max_batch_size: u16) -> Self {
        debug_assert!(
            max_batch_size == 0 || max_batch_size >= self.min_batch_size,
            "max_batch_size ({max_batch_size}) must be 0 or >= min_batch_size ({})",
            self.min_batch_size
        );
        self.max_batch_size = max_batch_size;
        self
    }
}

/// Result of configuring a slot when items were already present with a different type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DisplacedItems {
    /// The item type that was displaced.
    pub item_type: ItemType,
    /// The number of items displaced.
    pub count: u16,
}

/// Immutable configuration for a station slot.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct StationSlotConfig {
    /// Item type filter. None = unconfigured (rejects all items).
    pub item_type: Option<ItemType>,
    /// Maximum number of items this slot can hold.
    pub capacity: u16,
    /// Mode: supply or demand.
    pub mode: SlotMode,
    /// Minimum batch size before shipping (wait until this many items available).
    pub min_batch_size: u16,
    /// Maximum batch size per drone trip (0 = no limit, request full quantity).
    pub max_batch_size: u16,
}

impl StationSlotConfig {
    /// Creates an unconfigured slot with the given capacity.
    /// Unconfigured slots reject all items and do not participate in drone logistics.
    pub fn unconfigured(capacity: u16) -> Self {
        Self {
            item_type: None,
            capacity,
            mode: SlotMode::Disabled,
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Creates a new supply slot configuration.
    pub fn supply(item_type: ItemType, capacity: u16, push_enabled: bool) -> Self {
        Self {
            item_type: Some(item_type),
            capacity,
            mode: SlotMode::Supply { push_enabled },
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Creates a new demand slot configuration.
    pub fn demand(item_type: ItemType, capacity: u16) -> Self {
        Self {
            item_type: Some(item_type),
            capacity,
            mode: SlotMode::Demand,
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Sets the minimum batch size for shipping.
    pub fn with_min_batch_size(mut self, min_batch_size: u16) -> Self {
        debug_assert!(
            self.max_batch_size == 0 || self.max_batch_size >= min_batch_size,
            "min_batch_size ({min_batch_size}) must be <= max_batch_size ({})",
            self.max_batch_size
        );
        self.min_batch_size = min_batch_size;
        self
    }

    /// Sets the maximum batch size per drone trip (0 = no limit).
    pub fn with_max_batch_size(mut self, max_batch_size: u16) -> Self {
        debug_assert!(
            max_batch_size == 0 || max_batch_size >= self.min_batch_size,
            "max_batch_size ({max_batch_size}) must be 0 or >= min_batch_size ({})",
            self.min_batch_size
        );
        self.max_batch_size = max_batch_size;
        self
    }

    /// Returns true if this slot is configured (has an item type filter).
    pub fn is_configured(&self) -> bool {
        self.item_type.is_some()
    }

    /// Returns true if this slot accepts the given item type.
    /// Unconfigured slots (item_type = None) reject all items.
    pub fn accepts_item(&self, item: ItemType) -> bool {
        self.item_type == Some(item)
    }

    /// Returns true if this is a supply slot.
    pub fn is_supply(&self) -> bool {
        matches!(self.mode, SlotMode::Supply { .. })
    }

    /// Returns true if this is a demand slot.
    pub fn is_demand(&self) -> bool {
        matches!(self.mode, SlotMode::Demand)
    }

    /// Returns true if push is enabled (only meaningful for supply slots).
    pub fn is_push_enabled(&self) -> bool {
        matches!(self.mode, SlotMode::Supply { push_enabled: true })
    }
}

// =============================================================================
// Station Configuration
// =============================================================================

/// Configuration for a drone mode (Local or Global).
///
/// Each station can have separate drone fleets for local (same global position)
/// and global (cross-position) transport. Cost parameters (energy per distance,
/// speed) are per-network via `TransportCostConfig`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DroneModeConfig {
    /// Number of drones in this fleet.
    pub drone_count: u16,
}

impl DroneModeConfig {
    /// Creates a new drone mode configuration.
    pub fn new(drone_count: u16) -> Self {
        Self { drone_count }
    }
}

/// Immutable configuration for a logistics station.
///
/// Cost parameters (energy per distance, drone speed) are per-network
/// via `TransportCostConfig`, not per-station.
///
/// `Default` is derived so that `SegmentStationArrays::remove_station` can
/// swap in `StationConfig::default()` on tombstone, freeing the `slots`
/// heap without needing to enumerate every field. Any future heap-owning
/// field added here is automatically cleared on removal.
#[derive(Debug, Clone, Default, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct StationConfig {
    /// Slot configurations for this station.
    pub slots: Vec<StationSlotConfig>,
    /// Local drone configuration (same global position transport).
    pub local_drones: DroneModeConfig,
    /// Global drone configuration (cross-position transport).
    pub global_drones: DroneModeConfig,
    /// Energy buffer capacity (shared between local and global drones).
    pub energy_buffer_capacity: CompactEnergy,
    /// Power draw rate for charging the energy buffer (J/tick at 100% satisfaction).
    pub energy_charge_rate: CompactPower,
    /// Slot limit config ID for connection buffer item limits.
    pub slot_limit_config_id: SlotLimitConfigId,
}

impl StationConfig {
    /// Creates a new station configuration with the given slots.
    pub fn new(slots: Vec<StationSlotConfig>, slot_limit_config_id: SlotLimitConfigId) -> Self {
        Self {
            slots,
            local_drones: DroneModeConfig::default(),
            global_drones: DroneModeConfig::default(),
            energy_buffer_capacity: 1000,
            energy_charge_rate: 100,
            slot_limit_config_id,
        }
    }

    /// Sets the number of local drones.
    pub fn with_drones(mut self, count: u16) -> Self {
        self.local_drones.drone_count = count;
        self
    }

    /// Sets the local drone configuration.
    pub fn with_local_drones(mut self, config: DroneModeConfig) -> Self {
        self.local_drones = config;
        self
    }

    /// Sets the global drone configuration.
    pub fn with_global_drones(mut self, config: DroneModeConfig) -> Self {
        self.global_drones = config;
        self
    }

    /// Sets the energy buffer capacity.
    pub fn with_energy_buffer_capacity(mut self, capacity: CompactEnergy) -> Self {
        self.energy_buffer_capacity = capacity;
        self
    }

    /// Sets the power draw rate for charging the energy buffer (J/tick at 100%
    /// satisfaction).
    pub fn with_charge_rate(mut self, rate: CompactPower) -> Self {
        self.energy_charge_rate = rate;
        self
    }

    /// Returns the total number of drones (local + global).
    pub fn total_drones(&self) -> u16 {
        self.local_drones.drone_count + self.global_drones.drone_count
    }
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
    pub fn local_cost(&self, distance: Option<f32>) -> TripCost {
        let Some(distance) = distance else {
            return TripCost::impossible();
        };

        let energy_cost = self.local_static_energy
            + (distance * self.local_energy_per_distance as f32).ceil() as CompactEnergy;
        let distance_ticks = if self.local_distance_per_tick > 0 {
            (distance / self.local_distance_per_tick as f32).ceil() as Ticks
        } else {
            0
        };
        let travel_ticks = self.local_static_ticks + distance_ticks;

        TripCost::new(energy_cost, travel_ticks)
    }

    /// Calculates the one-way cost for a Global transport trip.
    ///
    /// `global_distance` is the Euclidean distance between global-space coordinates.
    /// Stations at the same global position have `global_distance = 0.0`.
    pub fn global_cost(&self, global_distance: f32) -> TripCost {
        let energy_cost = self.global_static_energy
            + (global_distance * self.global_energy_per_distance as f32).ceil() as CompactEnergy;
        let distance_ticks = if self.global_distance_per_tick > 0 {
            (global_distance / self.global_distance_per_tick as f32).ceil() as Ticks
        } else {
            0
        };
        let travel_ticks = self.global_static_ticks + distance_ticks;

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
    /// in registration order. Used by validation hooks that need to
    /// re-check existing configs against a changed environmental
    /// parameter (e.g. `Universe::set_drone_apply_delay`).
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
    use factory_spatial_types::{GlobalPosition, LocalCoords, WorldCoords};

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
        let cost = config.local_cost(Some(0.0));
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
        let cost = config.global_cost(0.0);
        // energy = 100 + ceil(0 * 0) = 100 (static only)
        assert_eq!(cost.energy_cost, 100);
        // ticks = 10 + 0 (distance_per_tick=0, instant) = 10
        assert_eq!(cost.travel_ticks, 10);
    }

    #[test]
    fn global_cost_cross_position() {
        let config = test_config();
        // Cross-position with global_distance=50, default per-distance=0, so still static only
        let cost = config.global_cost(50.0);
        assert_eq!(cost.energy_cost, 100);
        assert_eq!(cost.travel_ticks, 10);
    }

    #[test]
    fn global_cost_with_per_distance() {
        let mut config = test_config();
        config.global_energy_per_distance = 1;
        config.global_distance_per_tick = 20;

        let cost = config.global_cost(100.0);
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
        let mode =
            config.determine_transport_mode(TransportDistance::Global(5.0), true, false, 10000);
        assert_eq!(mode, None);

        // Global distance: global drone → uses global
        let mode =
            config.determine_transport_mode(TransportDistance::Global(5.0), false, true, 10000);
        assert_eq!(mode, Some(TransportMode::Global));
    }

    #[test]
    fn determine_mode_local_uses_local() {
        let config = test_config();
        // Local distance: both drone types available → uses Local (no fallback to Global)
        let mode =
            config.determine_transport_mode(TransportDistance::Local(10.0), true, true, 10000);
        assert_eq!(mode, Some(TransportMode::Local));
    }

    #[test]
    fn determine_mode_local_no_fallback_to_global() {
        let config = test_config();
        // Local distance = 100
        // Local round trip energy = (10 + ceil(100*2)) * 2 = 210 * 2 = 420
        // Has both drone types, but only 300 energy → not enough for local
        // No fallback to global for local distance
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
