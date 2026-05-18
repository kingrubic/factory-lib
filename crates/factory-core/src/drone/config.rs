//! Configuration types for drone logistics stations.
//!
//! Station configuration (`StationConfig`, `StationSlotConfig`, `DroneModeConfig`)
//! defines per-station structure. Per-network transport cost configuration
//! (`TransportCostConfig`, `TransportCostConfigRegistry`) lives in
//! the `factory-spatial` crate's `transport_cost` module
//! (factory-spatial Step 5c-ii).

use factory_types::{CompactEnergy, CompactPower, ItemType, SlotLimitConfigId};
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
