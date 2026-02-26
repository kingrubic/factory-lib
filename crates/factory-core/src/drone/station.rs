//! Logistics station types and SoA storage.
//!
//! Stations are world-level entities that store items and coordinate drone delivery.
//! Each station has multiple storage slots, each locked to a specific item type.

use crate::drone::transport::TransportDistance;
use crate::logistics::buffer::{InputItemBuffer, OutputItemBuffer};
use factory_types::{
    Coordinates, DroneNetworkId, Energy, ItemType, PowerConsumerId, PowerNetworkId, SegmentId,
    SegmentLocalStationId, SlotLimitConfigId, StationId, StationRef, StationSlotId, TICK_NEVER,
    Ticks, TransportMode,
};

// =============================================================================
// Slot Configuration and State
// =============================================================================

/// Mode for a station slot: supply items to the network or demand items from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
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
}

impl SlotConfiguration {
    /// Creates a supply slot configuration.
    pub fn supply(item_type: ItemType, capacity: u16, push_enabled: bool) -> Self {
        Self {
            item_type,
            capacity,
            mode: SlotMode::Supply { push_enabled },
            min_batch_size: 1,
        }
    }

    /// Creates a demand slot configuration.
    pub fn demand(item_type: ItemType, capacity: u16) -> Self {
        Self {
            item_type,
            capacity,
            mode: SlotMode::Demand,
            min_batch_size: 1,
        }
    }

    /// Sets the minimum batch size.
    pub fn with_min_batch_size(mut self, min_batch_size: u16) -> Self {
        self.min_batch_size = min_batch_size;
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
#[derive(Debug, Clone, PartialEq)]
pub struct StationSlotConfig {
    /// Item type filter. None = unconfigured (rejects all items).
    pub item_type: Option<ItemType>,
    /// Maximum number of items this slot can hold.
    pub capacity: u16,
    /// Mode: supply or demand.
    pub mode: SlotMode,
    /// Minimum batch size before shipping (wait until this many items available).
    pub min_batch_size: u16,
    /// Belt input connection (items entering slot from belt).
    pub(crate) input_connection: Option<InputItemBuffer>,
    /// Belt output connection (items leaving slot to belt).
    pub(crate) output_connection: Option<OutputItemBuffer>,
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
            input_connection: None,
            output_connection: None,
        }
    }

    /// Creates a new supply slot configuration.
    pub fn supply(item_type: ItemType, capacity: u16, push_enabled: bool) -> Self {
        Self {
            item_type: Some(item_type),
            capacity,
            mode: SlotMode::Supply { push_enabled },
            min_batch_size: 1,
            input_connection: None,
            output_connection: None,
        }
    }

    /// Creates a new demand slot configuration.
    pub fn demand(item_type: ItemType, capacity: u16) -> Self {
        Self {
            item_type: Some(item_type),
            capacity,
            mode: SlotMode::Demand,
            min_batch_size: 1,
            input_connection: None,
            output_connection: None,
        }
    }

    /// Sets the minimum batch size for shipping.
    pub fn with_min_batch_size(mut self, min_batch_size: u16) -> Self {
        self.min_batch_size = min_batch_size;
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
// SlotStateArrays - Flat SoA Storage for Slot State
// =============================================================================

/// Flat SoA storage for slot state across all stations.
///
/// Instead of `Vec<Vec<StationSlotState>>`, this stores slot state in contiguous arrays
/// indexed by a flat index computed from `station_base_offsets[station_id] + slot_id`.
///
/// Benefits:
/// - Cache-efficient phase-separated reads (demand vs supply phases access different field subsets)
/// - Single bounds check via `try_flat_idx()` instead of repeated `.get()` chains
/// - SIMD-friendly contiguous arrays
#[derive(Debug, Default, PartialEq, Clone)]
pub struct SlotStateArrays {
    /// Starting flat index for each station's slots.
    /// `station_base_offsets[station_id]` gives the first slot's index.
    station_base_offsets: Vec<usize>,

    /// Flat SoA arrays (indexed by `station_base_offsets[station] + slot`).
    item_counts: Vec<u16>,
    reserved_outgoing: Vec<u16>,
    reserved_incoming: Vec<u16>,
}

impl SlotStateArrays {
    /// Creates a new empty slot state arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the total number of stations.
    pub fn station_count(&self) -> usize {
        self.station_base_offsets.len()
    }

    /// Returns the total number of slots across all stations.
    pub fn total_slot_count(&self) -> usize {
        self.item_counts.len()
    }

    /// Returns the number of slots for a given station.
    pub fn slot_count(&self, station_idx: usize) -> usize {
        if station_idx >= self.station_base_offsets.len() {
            return 0;
        }
        let base = self.station_base_offsets[station_idx];
        let end = self
            .station_base_offsets
            .get(station_idx + 1)
            .copied()
            .unwrap_or(self.item_counts.len());
        end - base
    }

    /// Adds a station with the given number of slots, all initialized to zero.
    pub fn add_station(&mut self, slot_count: usize) {
        let base = self.item_counts.len();
        self.station_base_offsets.push(base);
        self.item_counts.extend(std::iter::repeat_n(0, slot_count));
        self.reserved_outgoing
            .extend(std::iter::repeat_n(0, slot_count));
        self.reserved_incoming
            .extend(std::iter::repeat_n(0, slot_count));
    }

    /// Returns the flat index for a (station, slot) pair, or `None` if out of bounds.
    /// Use this for single bounds check before multiple field accesses.
    #[inline]
    pub fn try_flat_idx(&self, station_idx: usize, slot_idx: usize) -> Option<usize> {
        let base = *self.station_base_offsets.get(station_idx)?;
        let slot_count = self.slot_count(station_idx);
        if slot_idx < slot_count {
            Some(base + slot_idx)
        } else {
            None
        }
    }

    // -------------------------------------------------------------------------
    // Field Accessors (checked)
    // -------------------------------------------------------------------------

    /// Returns the item count for a slot.
    #[inline]
    pub fn item_count(&self, station_idx: usize, slot_idx: usize) -> Option<u16> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(self.item_counts[idx])
    }

    /// Returns the reserved outgoing count for a slot.
    #[inline]
    pub fn reserved_outgoing(&self, station_idx: usize, slot_idx: usize) -> Option<u16> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(self.reserved_outgoing[idx])
    }

    /// Returns the reserved incoming count for a slot.
    #[inline]
    pub fn reserved_incoming(&self, station_idx: usize, slot_idx: usize) -> Option<u16> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(self.reserved_incoming[idx])
    }

    // -------------------------------------------------------------------------
    // Field Accessors (unchecked, for use after validation)
    // -------------------------------------------------------------------------

    /// Returns the item count at a pre-validated flat index.
    #[inline]
    pub fn item_count_at(&self, flat_idx: usize) -> u16 {
        self.item_counts[flat_idx]
    }

    /// Returns the reserved outgoing at a pre-validated flat index.
    #[inline]
    pub fn reserved_outgoing_at(&self, flat_idx: usize) -> u16 {
        self.reserved_outgoing[flat_idx]
    }

    /// Returns the reserved incoming at a pre-validated flat index.
    #[inline]
    pub fn reserved_incoming_at(&self, flat_idx: usize) -> u16 {
        self.reserved_incoming[flat_idx]
    }

    // -------------------------------------------------------------------------
    // Derived Values (checked)
    // -------------------------------------------------------------------------

    /// Returns items available to supply (for supply slots).
    /// `available = item_count - reserved_outgoing`
    #[inline]
    pub fn available_to_supply(&self, station_idx: usize, slot_idx: usize) -> Option<u16> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(self.item_counts[idx].saturating_sub(self.reserved_outgoing[idx]))
    }

    /// Returns space available to receive (for demand slots).
    /// `available = capacity - (item_count + reserved_incoming)`
    #[inline]
    pub fn available_to_receive(
        &self,
        station_idx: usize,
        slot_idx: usize,
        capacity: u16,
    ) -> Option<u16> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        let committed = self.item_counts[idx] + self.reserved_incoming[idx];
        Some(capacity.saturating_sub(committed))
    }

    /// Returns space needed to fill this slot to capacity.
    /// `needed = capacity - item_count`
    #[inline]
    pub fn space_needed(&self, station_idx: usize, slot_idx: usize, capacity: u16) -> Option<u16> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(capacity.saturating_sub(self.item_counts[idx]))
    }

    // -------------------------------------------------------------------------
    // Derived Values (unchecked, for use after validation)
    // -------------------------------------------------------------------------

    /// Returns items available to supply at a pre-validated flat index.
    #[inline]
    pub fn available_to_supply_at(&self, flat_idx: usize) -> u16 {
        self.item_counts[flat_idx].saturating_sub(self.reserved_outgoing[flat_idx])
    }

    /// Returns space available to receive at a pre-validated flat index.
    #[inline]
    pub fn available_to_receive_at(&self, flat_idx: usize, capacity: u16) -> u16 {
        let committed = self.item_counts[flat_idx] + self.reserved_incoming[flat_idx];
        capacity.saturating_sub(committed)
    }

    /// Returns space needed at a pre-validated flat index.
    #[inline]
    pub fn space_needed_at(&self, flat_idx: usize, capacity: u16) -> u16 {
        capacity.saturating_sub(self.item_counts[flat_idx])
    }

    // -------------------------------------------------------------------------
    // Mutations (checked)
    // -------------------------------------------------------------------------

    /// Adds items to a slot.
    #[inline]
    pub fn add_items(&mut self, station_idx: usize, slot_idx: usize, quantity: u16) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] += quantity;
        }
    }

    /// Removes items from a slot (after reservation, when drone departs).
    /// Also clears the corresponding outgoing reservation.
    #[inline]
    pub fn remove_items(&mut self, station_idx: usize, slot_idx: usize, quantity: u16) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] = self.item_counts[idx].saturating_sub(quantity);
            self.reserved_outgoing[idx] = self.reserved_outgoing[idx].saturating_sub(quantity);
        }
    }

    /// Reserves items for an outbound flight.
    #[inline]
    pub fn reserve_outgoing(&mut self, station_idx: usize, slot_idx: usize, quantity: u16) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.reserved_outgoing[idx] += quantity;
        }
    }

    /// Reserves space for an inbound flight.
    #[inline]
    pub fn reserve_incoming(&mut self, station_idx: usize, slot_idx: usize, quantity: u16) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.reserved_incoming[idx] += quantity;
        }
    }

    /// Clears incoming reservation (after drone delivers).
    #[inline]
    pub fn clear_incoming_reservation(
        &mut self,
        station_idx: usize,
        slot_idx: usize,
        quantity: u16,
    ) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.reserved_incoming[idx] = self.reserved_incoming[idx].saturating_sub(quantity);
        }
    }

    /// Sets item count directly (for reconfiguration/reset).
    #[inline]
    pub fn set_item_count(&mut self, station_idx: usize, slot_idx: usize, value: u16) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] = value;
        }
    }

    /// Sets reserved incoming directly (for reconfiguration/reset).
    #[inline]
    pub fn set_reserved_incoming(&mut self, station_idx: usize, slot_idx: usize, value: u16) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.reserved_incoming[idx] = value;
        }
    }

    /// Sets reserved outgoing directly (for reconfiguration/reset).
    #[inline]
    pub fn set_reserved_outgoing(&mut self, station_idx: usize, slot_idx: usize, value: u16) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.reserved_outgoing[idx] = value;
        }
    }

    // -------------------------------------------------------------------------
    // Mutations (unchecked, for use after validation)
    // -------------------------------------------------------------------------

    /// Adds items at a pre-validated flat index.
    #[inline]
    pub fn add_items_at(&mut self, flat_idx: usize, quantity: u16) {
        self.item_counts[flat_idx] += quantity;
    }

    /// Removes items at a pre-validated flat index.
    #[inline]
    pub fn remove_items_at(&mut self, flat_idx: usize, quantity: u16) {
        self.item_counts[flat_idx] = self.item_counts[flat_idx].saturating_sub(quantity);
        self.reserved_outgoing[flat_idx] =
            self.reserved_outgoing[flat_idx].saturating_sub(quantity);
    }

    /// Reserves outgoing at a pre-validated flat index.
    #[inline]
    pub fn reserve_outgoing_at(&mut self, flat_idx: usize, quantity: u16) {
        self.reserved_outgoing[flat_idx] += quantity;
    }

    /// Reserves incoming at a pre-validated flat index.
    #[inline]
    pub fn reserve_incoming_at(&mut self, flat_idx: usize, quantity: u16) {
        self.reserved_incoming[flat_idx] += quantity;
    }

    /// Clears incoming reservation at a pre-validated flat index.
    #[inline]
    pub fn clear_incoming_reservation_at(&mut self, flat_idx: usize, quantity: u16) {
        self.reserved_incoming[flat_idx] =
            self.reserved_incoming[flat_idx].saturating_sub(quantity);
    }

    // -------------------------------------------------------------------------
    // Bulk/Utility Operations
    // -------------------------------------------------------------------------

    /// Clears all state for a slot (sets all fields to zero).
    #[inline]
    pub fn clear_slot(&mut self, station_idx: usize, slot_idx: usize) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] = 0;
            self.reserved_outgoing[idx] = 0;
            self.reserved_incoming[idx] = 0;
        }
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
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
#[derive(Debug, Clone, PartialEq)]
pub struct StationConfig {
    /// Slot configurations for this station.
    pub slots: Vec<StationSlotConfig>,
    /// Local drone configuration (same global position transport).
    pub local_drones: DroneModeConfig,
    /// Global drone configuration (cross-position transport).
    pub global_drones: DroneModeConfig,
    /// Energy buffer capacity (shared between local and global drones).
    pub energy_buffer_capacity: Energy,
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
    pub fn with_energy_buffer_capacity(mut self, capacity: Energy) -> Self {
        self.energy_buffer_capacity = capacity;
        self
    }

    /// Returns the total number of drones (local + global).
    pub fn total_drones(&self) -> u16 {
        self.local_drones.drone_count + self.global_drones.drone_count
    }
}

// =============================================================================
// StationSlotOps Trait
// =============================================================================

/// Trait for station types that provide slot operations.
///
/// This trait abstracts over the common slot operation methods shared by
/// `StationArrays` and `SegmentStationArrays`. Both types have identical
/// slot operation logic, differing only in their station ID type.
///
/// # Required Methods
///
/// Implementors must provide:
/// - `station_idx(id)`: Convert station ID to usize for indexing
/// - `slot_states()` / `slot_states_mut()`: Access to underlying SlotStateArrays
///
/// # Default Implementations
///
/// All slot query and mutation methods are provided as defaults.
pub trait StationSlotOps {
    /// The station ID type (StationId or SegmentLocalStationId).
    type StationId: Copy;

    /// Converts the station ID to a usize index.
    fn station_idx(&self, id: Self::StationId) -> usize;

    /// Returns a reference to the slot state arrays.
    fn slot_states(&self) -> &SlotStateArrays;

    /// Returns a mutable reference to the slot state arrays.
    fn slot_states_mut(&mut self) -> &mut SlotStateArrays;

    // === Default Implementations ===

    /// Returns the flat index for a (station, slot) pair.
    #[inline]
    fn slot_flat_idx(&self, station_id: Self::StationId, slot_id: StationSlotId) -> Option<usize> {
        self.slot_states()
            .try_flat_idx(self.station_idx(station_id), slot_id.0 as usize)
    }

    /// Returns items available to supply for a slot.
    #[inline]
    fn slot_available_to_supply(
        &self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
    ) -> Option<u16> {
        self.slot_states()
            .available_to_supply(self.station_idx(station_id), slot_id.0 as usize)
    }

    /// Returns space available to receive for a slot.
    #[inline]
    fn slot_available_to_receive(
        &self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        capacity: u16,
    ) -> Option<u16> {
        self.slot_states().available_to_receive(
            self.station_idx(station_id),
            slot_id.0 as usize,
            capacity,
        )
    }

    /// Returns space needed for a slot.
    #[inline]
    fn slot_space_needed(
        &self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        capacity: u16,
    ) -> Option<u16> {
        self.slot_states()
            .space_needed(self.station_idx(station_id), slot_id.0 as usize, capacity)
    }

    /// Reserves items for an outbound flight.
    #[inline]
    fn slot_reserve_outgoing(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        let idx = self.station_idx(station_id);
        self.slot_states_mut()
            .reserve_outgoing(idx, slot_id.0 as usize, quantity);
    }

    /// Reserves space for an inbound flight.
    #[inline]
    fn slot_reserve_incoming(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        let idx = self.station_idx(station_id);
        self.slot_states_mut()
            .reserve_incoming(idx, slot_id.0 as usize, quantity);
    }

    /// Clears incoming reservation (after drone delivers).
    #[inline]
    fn slot_clear_incoming_reservation(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        let idx = self.station_idx(station_id);
        self.slot_states_mut()
            .clear_incoming_reservation(idx, slot_id.0 as usize, quantity);
    }

    /// Adds items to a station slot.
    #[inline]
    fn slot_add_items(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        let idx = self.station_idx(station_id);
        self.slot_states_mut()
            .add_items(idx, slot_id.0 as usize, quantity);
    }

    /// Removes items from a station slot.
    #[inline]
    fn slot_remove_items(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        let idx = self.station_idx(station_id);
        self.slot_states_mut()
            .remove_items(idx, slot_id.0 as usize, quantity);
    }
}

// =============================================================================
// StationArrays - SoA Storage
// =============================================================================

/// SoA (Structure-of-Arrays) storage for all station data.
/// Indexed by StationId (dense indices within world).
#[derive(Debug, Default, Clone)]
pub struct StationArrays {
    // === HOT PATH (every drone scheduling tick) ===
    /// Is this station awake (has pending work)?
    is_awake: Vec<bool>,
    /// Scheduled wake tick (if sleeping).
    /// Uses `TICK_NEVER` to indicate no wake is scheduled.
    wake_at_tick: Vec<Ticks>,
    /// Number of local drones currently available at this station.
    available_local_drones: Vec<u16>,
    /// Number of local drones currently in flight from this station.
    in_flight_local_drones: Vec<u16>,
    /// Number of global drones currently available at this station.
    available_global_drones: Vec<u16>,
    /// Number of global drones currently in flight from this station.
    in_flight_global_drones: Vec<u16>,
    /// Flat SoA storage for slot state (item_counts, reserved_outgoing, reserved_incoming).
    slot_states: SlotStateArrays,

    // === WARM PATH (scheduling decisions) ===
    /// 2D coordinates for distance calculation.
    coordinates: Vec<Coordinates>,
    /// Drone network membership.
    network_ids: Vec<DroneNetworkId>,
    /// Bound segment for belt integration.
    /// Uses `SegmentId::NONE` when not bound.
    segment_ids: Vec<SegmentId>,
    /// Segment-local power consumer ID (set when bound to a segment).
    /// Uses `PowerConsumerId::NONE` when not bound.
    power_consumer_ids: Vec<PowerConsumerId>,
    /// Current energy buffer for drone trips (deprecated - will be removed when
    /// scheduling uses segment power buffers).
    energy_buffers: Vec<Energy>,
    /// Power network for energy distribution.
    /// Uses `PowerNetworkId::NONE` when not assigned.
    power_network_ids: Vec<PowerNetworkId>,

    // === COLD PATH (configuration) ===
    /// Station configurations.
    configs: Vec<StationConfig>,
}

impl StationArrays {
    /// Creates a new empty station arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of stations tracked.
    pub fn len(&self) -> usize {
        self.is_awake.len()
    }

    /// Returns true if there are no stations.
    pub fn is_empty(&self) -> bool {
        self.is_awake.is_empty()
    }

    /// Adds a station and returns its ID.
    pub fn add(
        &mut self,
        config: StationConfig,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
    ) -> StationId {
        let id = StationId(self.is_awake.len() as u32);

        let local_drones = config.local_drones.drone_count;
        let global_drones = config.global_drones.drone_count;
        let slot_count = config.slots.len();

        self.is_awake.push(true); // Start awake
        self.wake_at_tick.push(TICK_NEVER);
        self.available_local_drones.push(local_drones);
        self.in_flight_local_drones.push(0);
        self.available_global_drones.push(global_drones);
        self.in_flight_global_drones.push(0);
        self.slot_states.add_station(slot_count);
        self.coordinates.push(coordinates);
        self.network_ids.push(network_id);
        self.segment_ids.push(SegmentId::NONE);
        self.power_consumer_ids.push(PowerConsumerId::NONE);
        self.energy_buffers.push(0);
        self.power_network_ids.push(PowerNetworkId::NONE);
        self.configs.push(config);

        id
    }

    /// Sets the power consumer ID for a station (called when bound to segment).
    pub fn set_power_consumer_id(&mut self, id: StationId, consumer_id: PowerConsumerId) {
        if let Some(slot) = self.power_consumer_ids.get_mut(id.0 as usize) {
            *slot = consumer_id;
        }
    }

    /// Returns the power consumer ID for a station.
    pub fn power_consumer_id(&self, id: StationId) -> Option<PowerConsumerId> {
        self.power_consumer_ids
            .get(id.0 as usize)
            .copied()
            .and_then(PowerConsumerId::to_option)
    }

    /// Binds a station to a segment for belt integration.
    pub fn bind_to_segment(&mut self, id: StationId, segment: SegmentId) {
        if let Some(slot) = self.segment_ids.get_mut(id.0 as usize) {
            *slot = segment;
        }
    }

    /// Sets the power network for a station.
    pub fn set_power_network(&mut self, id: StationId, network_id: PowerNetworkId) {
        if let Some(slot) = self.power_network_ids.get_mut(id.0 as usize) {
            *slot = network_id;
        }
    }

    /// Configures a station slot.
    ///
    /// Effects:
    /// - Sets the item filter (slot will reject items that don't match)
    /// - Sets the mode (supply/demand)
    /// - If changing filter with items present, returns displaced items
    ///
    /// Note: Belt wake events should be emitted by the caller (World/Segment).
    pub fn configure_slot(
        &mut self,
        slot_id: factory_types::GlobalSlotId,
        config: SlotConfiguration,
    ) -> Option<DisplacedItems> {
        let station_idx = slot_id.station_id.0 as usize;
        let slot_idx = slot_id.slot_index as usize;

        // Get current state to check for displaced items
        let displaced = {
            let station_config = self.configs.get(station_idx)?;
            let slot_config = station_config.slots.get(slot_idx)?;
            let item_count = self.slot_states.item_count(station_idx, slot_idx)?;

            // Check if we're changing item type and have items
            if let Some(old_item_type) = slot_config.item_type {
                if old_item_type != config.item_type && item_count > 0 {
                    Some(DisplacedItems {
                        item_type: old_item_type,
                        count: item_count,
                    })
                } else {
                    None
                }
            } else {
                None
            }
        };

        // Clear items if displaced
        if displaced.is_some() {
            self.slot_states.set_item_count(station_idx, slot_idx, 0);
            self.slot_states
                .set_reserved_incoming(station_idx, slot_idx, 0);
            self.slot_states
                .set_reserved_outgoing(station_idx, slot_idx, 0);
        }

        // Update slot configuration
        let station_config = self.configs.get_mut(station_idx)?;
        let slot_config = station_config.slots.get_mut(slot_idx)?;
        slot_config.item_type = Some(config.item_type);
        slot_config.mode = config.mode;
        slot_config.capacity = config.capacity;
        slot_config.min_batch_size = config.min_batch_size;

        displaced
    }

    /// Returns the slot configuration for a station slot (mutable).
    pub fn slot_config_mut(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
    ) -> Option<&mut StationSlotConfig> {
        self.configs
            .get_mut(station_id.0 as usize)?
            .slots
            .get_mut(slot_id.0 as usize)
    }

    // -------------------------------------------------------------------------
    // Hot Path Accessors
    // -------------------------------------------------------------------------

    /// Returns whether a station is awake.
    #[inline]
    pub fn is_awake(&self, id: StationId) -> bool {
        self.is_awake.get(id.0 as usize).copied().unwrap_or(false)
    }

    /// Wakes a station.
    #[inline]
    pub fn wake(&mut self, id: StationId) {
        if let Some(slot) = self.is_awake.get_mut(id.0 as usize) {
            *slot = true;
        }
    }

    /// Clears the awake flag.
    #[inline]
    pub fn clear_awake(&mut self, id: StationId) {
        if let Some(slot) = self.is_awake.get_mut(id.0 as usize) {
            *slot = false;
        }
    }

    /// Returns mutable references to (available, in_flight) drone arrays for a mode.
    #[inline]
    fn drone_arrays_for_mode_mut(&mut self, mode: TransportMode) -> (&mut Vec<u16>, &mut Vec<u16>) {
        match mode {
            TransportMode::Local => (
                &mut self.available_local_drones,
                &mut self.in_flight_local_drones,
            ),
            TransportMode::Global => (
                &mut self.available_global_drones,
                &mut self.in_flight_global_drones,
            ),
        }
    }

    /// Returns references to (available, in_flight) drone arrays for a mode.
    #[inline]
    fn drone_arrays_for_mode(&self, mode: TransportMode) -> (&Vec<u16>, &Vec<u16>) {
        match mode {
            TransportMode::Local => (&self.available_local_drones, &self.in_flight_local_drones),
            TransportMode::Global => (&self.available_global_drones, &self.in_flight_global_drones),
        }
    }

    /// Returns the number of available local drones at a station.
    /// Defaults to local drones.
    #[inline]
    pub fn available_drones(&self, id: StationId) -> u16 {
        self.available_local_drones
            .get(id.0 as usize)
            .copied()
            .unwrap_or(0)
    }

    /// Returns the number of available drones for a specific transport mode.
    #[inline]
    pub fn available_drones_for_mode(&self, id: StationId, mode: TransportMode) -> u16 {
        let (available, _) = self.drone_arrays_for_mode(mode);
        available.get(id.0 as usize).copied().unwrap_or(0)
    }

    /// Sets the total drone count for the given transport mode.
    ///
    /// Adjusts available drones by the delta (`new_count - current_total`).
    /// Returns the previous total count.
    ///
    /// # Panics
    ///
    /// Panics if `new_count` is less than the number of in-flight drones
    /// (cannot recall drones mid-flight).
    pub fn set_drone_count(&mut self, id: StationId, mode: TransportMode, new_count: u16) -> u16 {
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        let idx = id.0 as usize;
        let avail = available.get(idx).copied().unwrap_or(0);
        let flying = in_flight.get(idx).copied().unwrap_or(0);
        let old_total = avail + flying;
        assert!(
            new_count >= flying,
            "Cannot set drone count to {new_count}: {flying} drones are in flight"
        );
        available[idx] = new_count - flying;
        old_total
    }

    /// Dispatches a local drone from a station (moves from available to in-flight).
    pub fn dispatch_drone(&mut self, id: StationId) -> bool {
        self.dispatch_drone_for_mode(id, TransportMode::Local)
    }

    /// Dispatches a drone for a specific transport mode.
    pub fn dispatch_drone_for_mode(&mut self, id: StationId, mode: TransportMode) -> bool {
        let idx = id.0 as usize;
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        if idx >= available.len() {
            return false;
        }
        if available[idx] == 0 {
            return false;
        }
        available[idx] -= 1;
        in_flight[idx] += 1;
        true
    }

    /// Returns a local drone to a station (moves from in-flight to available).
    pub fn return_drone(&mut self, id: StationId) {
        self.return_drone_for_mode(id, TransportMode::Local);
    }

    /// Returns a drone for a specific transport mode.
    pub fn return_drone_for_mode(&mut self, id: StationId, mode: TransportMode) {
        let idx = id.0 as usize;
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        if idx >= in_flight.len() {
            return;
        }
        if in_flight[idx] > 0 {
            in_flight[idx] -= 1;
            available[idx] += 1;
        }
    }

    /// Returns whether any drone is available (local or global).
    pub fn has_any_drone(&self, id: StationId) -> bool {
        self.available_drones_for_mode(id, TransportMode::Local) > 0
            || self.available_drones_for_mode(id, TransportMode::Global) > 0
    }

    // -------------------------------------------------------------------------
    // Warm Path Accessors
    // -------------------------------------------------------------------------

    /// Returns the coordinates of a station.
    pub fn coordinates(&self, id: StationId) -> Coordinates {
        self.coordinates
            .get(id.0 as usize)
            .copied()
            .unwrap_or_default()
    }

    /// Returns the drone network ID for a station.
    pub fn network_id(&self, id: StationId) -> DroneNetworkId {
        self.network_ids
            .get(id.0 as usize)
            .copied()
            .unwrap_or_default()
    }

    /// Returns the bound segment ID for a station.
    pub fn segment(&self, id: StationId) -> Option<SegmentId> {
        self.segment_ids
            .get(id.0 as usize)
            .copied()
            .and_then(SegmentId::to_option)
    }

    /// Returns the current energy buffer level.
    pub fn energy_buffer(&self, id: StationId) -> Energy {
        self.energy_buffers.get(id.0 as usize).copied().unwrap_or(0)
    }

    /// Deducts energy from a station's buffer.
    pub fn deduct_energy(&mut self, id: StationId, amount: Energy) -> bool {
        let idx = id.0 as usize;
        if idx >= self.energy_buffers.len() {
            return false;
        }
        if self.energy_buffers[idx] >= amount {
            self.energy_buffers[idx] -= amount;
            true
        } else {
            false
        }
    }

    /// Adds energy to a station's buffer.
    pub fn add_energy(&mut self, id: StationId, amount: Energy) {
        let idx = id.0 as usize;
        if idx >= self.energy_buffers.len() {
            return;
        }
        let capacity = self.configs[idx].energy_buffer_capacity;
        self.energy_buffers[idx] = (self.energy_buffers[idx] + amount).min(capacity);
    }

    /// Returns the power network ID for a station.
    pub fn power_network_id(&self, id: StationId) -> Option<PowerNetworkId> {
        self.power_network_ids
            .get(id.0 as usize)
            .copied()
            .and_then(PowerNetworkId::to_option)
    }

    /// Calculates local distance between two stations.
    ///
    /// Returns `None` if the stations are at different global positions.
    pub fn distance(&self, from: StationId, to: StationId) -> Option<f32> {
        let from_coords = self.coordinates(from);
        let to_coords = self.coordinates(to);
        from_coords.distance_to(&to_coords)
    }

    /// Calculates global-space distance between two stations.
    ///
    /// Always returns a value — global distance is defined between any two stations.
    pub fn global_distance(&self, from: StationId, to: StationId) -> f32 {
        let from_coords = self.coordinates(from);
        let to_coords = self.coordinates(to);
        from_coords.global_distance_to(&to_coords)
    }

    /// Calculates the transport distance between two stations.
    ///
    /// Same global position → `Local(euclidean)`, different → `Global(global_distance)`.
    pub fn transport_distance(&self, from: StationId, to: StationId) -> TransportDistance {
        let from_coords = self.coordinates(from);
        let to_coords = self.coordinates(to);
        TransportDistance::between(&from_coords, &to_coords)
    }

    // -------------------------------------------------------------------------
    // Cold Path Accessors
    // -------------------------------------------------------------------------

    /// Returns the configuration for a station.
    pub fn config(&self, id: StationId) -> Option<&StationConfig> {
        self.configs.get(id.0 as usize)
    }

    /// Returns the drone mode configuration for a specific mode.
    pub fn drone_mode_config(
        &self,
        id: StationId,
        mode: TransportMode,
    ) -> Option<&DroneModeConfig> {
        let config = self.configs.get(id.0 as usize)?;
        Some(match mode {
            TransportMode::Local => &config.local_drones,
            TransportMode::Global => &config.global_drones,
        })
    }

    /// Returns the number of slots in a station.
    pub fn slot_count(&self, id: StationId) -> usize {
        self.configs
            .get(id.0 as usize)
            .map(|c| c.slots.len())
            .unwrap_or(0)
    }

    /// Returns the slot configuration for a station slot.
    pub fn slot_config(
        &self,
        station_id: StationId,
        slot_id: StationSlotId,
    ) -> Option<&StationSlotConfig> {
        self.configs
            .get(station_id.0 as usize)?
            .slots
            .get(slot_id.0 as usize)
    }

    /// Returns a reference to the slot state arrays for direct access.
    #[inline]
    pub fn slot_states(&self) -> &SlotStateArrays {
        &self.slot_states
    }

    /// Returns a mutable reference to the slot state arrays for direct access.
    #[inline]
    pub fn slot_states_mut(&mut self) -> &mut SlotStateArrays {
        &mut self.slot_states
    }

    // -------------------------------------------------------------------------
    // Slot Operations
    // -------------------------------------------------------------------------

    /// Finds a demand slot that needs items and has available space.
    /// Skips unconfigured slots.
    pub fn find_demand_slot_needing_items(
        &self,
        station_id: StationId,
    ) -> Option<(StationSlotId, ItemType, u16)> {
        let config = self.configs.get(station_id.0 as usize)?;

        for (i, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-demand slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_demand() {
                continue;
            }
            let available_space = self
                .slot_states
                .available_to_receive(station_id.0 as usize, i, slot_config.capacity)
                .expect("slot_states out of sync with configs");
            if available_space >= slot_config.min_batch_size {
                return Some((StationSlotId(i as u32), item_type, available_space));
            }
        }
        None
    }

    /// Finds a supply slot with enough items to ship.
    /// Skips unconfigured slots.
    pub fn find_supply_slot_with_items(
        &self,
        station_id: StationId,
    ) -> Option<(StationSlotId, ItemType, u16)> {
        let config = self.configs.get(station_id.0 as usize)?;

        for (i, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-supply slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_supply() {
                continue;
            }
            let available = self
                .slot_states
                .available_to_supply(station_id.0 as usize, i)
                .expect("slot_states out of sync with configs");
            if available >= slot_config.min_batch_size {
                return Some((StationSlotId(i as u32), item_type, available));
            }
        }
        None
    }

    /// Finds a push-enabled supply slot with enough items to ship.
    /// Skips unconfigured slots.
    pub fn find_push_supply_slot_with_items(
        &self,
        station_id: StationId,
    ) -> Option<(StationSlotId, ItemType, u16)> {
        let config = self.configs.get(station_id.0 as usize)?;

        for (i, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-supply slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_supply() || !slot_config.is_push_enabled() {
                continue;
            }
            let available = self
                .slot_states
                .available_to_supply(station_id.0 as usize, i)
                .expect("slot_states out of sync with configs");
            let min_batch = slot_config.min_batch_size.max(1);
            if available >= min_batch {
                return Some((StationSlotId(i as u32), item_type, available));
            }
        }
        None
    }

    /// Finds a supply slot for a specific item type with enough items.
    pub fn find_supply_slot_for_item(
        &self,
        station_id: StationId,
        item_type: ItemType,
        min_quantity: u16,
    ) -> Option<(StationSlotId, u16)> {
        let config = self.configs.get(station_id.0 as usize)?;

        for (i, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_supply() || !slot_config.accepts_item(item_type) {
                continue;
            }
            let available = self
                .slot_states
                .available_to_supply(station_id.0 as usize, i)
                .expect("slot_states out of sync with configs");
            if available >= min_quantity {
                return Some((StationSlotId(i as u32), available));
            }
        }
        None
    }

    /// Finds a demand slot for a specific item type with available space.
    pub fn find_demand_slot_for_item(
        &self,
        station_id: StationId,
        item_type: ItemType,
    ) -> Option<(StationSlotId, u16)> {
        let config = self.configs.get(station_id.0 as usize)?;

        for (i, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_demand() || !slot_config.accepts_item(item_type) {
                continue;
            }
            let available_space = self
                .slot_states
                .available_to_receive(station_id.0 as usize, i, slot_config.capacity)
                .expect("slot_states out of sync with configs");
            let min_batch = slot_config.min_batch_size.max(1);
            if available_space >= min_batch {
                return Some((StationSlotId(i as u32), available_space));
            }
        }
        None
    }

    /// Returns all station IDs in a given network.
    pub fn stations_in_network(&self, network_id: DroneNetworkId) -> Vec<StationId> {
        self.network_ids
            .iter()
            .enumerate()
            .filter(|(_, nid)| **nid == network_id)
            .map(|(i, _)| StationId(i as u32))
            .collect()
    }

    /// Returns all station IDs with available local drones in a given network.
    /// For backwards compatibility.
    pub fn stations_with_available_drones(&self, network_id: DroneNetworkId) -> Vec<StationId> {
        self.network_ids
            .iter()
            .enumerate()
            .filter(|(i, nid)| **nid == network_id && self.available_local_drones[*i] > 0)
            .map(|(i, _)| StationId(i as u32))
            .collect()
    }

    /// Returns all station IDs with available drones for a specific mode in a given network.
    pub fn stations_with_available_drones_for_mode(
        &self,
        network_id: DroneNetworkId,
        mode: TransportMode,
    ) -> Vec<StationId> {
        let (available, _) = self.drone_arrays_for_mode(mode);
        self.network_ids
            .iter()
            .enumerate()
            .filter(|(i, nid)| **nid == network_id && available[*i] > 0)
            .map(|(i, _)| StationId(i as u32))
            .collect()
    }

    /// Returns all station IDs with push-enabled supply slots in a given network.
    pub fn stations_with_push_enabled(&self, network_id: DroneNetworkId) -> Vec<StationId> {
        self.network_ids
            .iter()
            .enumerate()
            .filter(|(i, nid)| {
                if **nid != network_id {
                    return false;
                }
                // Check if any slot has push enabled
                self.configs
                    .get(*i)
                    .map(|c| c.slots.iter().any(|s| s.is_push_enabled()))
                    .unwrap_or(false)
            })
            .map(|(i, _)| StationId(i as u32))
            .collect()
    }
}

// =============================================================================
// StationSlotOps Implementation for StationArrays
// =============================================================================

impl StationSlotOps for StationArrays {
    type StationId = StationId;

    #[inline]
    fn station_idx(&self, id: Self::StationId) -> usize {
        id.0 as usize
    }

    #[inline]
    fn slot_states(&self) -> &SlotStateArrays {
        &self.slot_states
    }

    #[inline]
    fn slot_states_mut(&mut self) -> &mut SlotStateArrays {
        &mut self.slot_states
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn station_arrays_add_and_dispatch() {
        let mut arrays = StationArrays::new();

        let config = StationConfig::new(
            vec![
                StationSlotConfig::supply(1, 100, false),
                StationSlotConfig::demand(2, 100),
            ],
            SlotLimitConfigId(0),
        )
        .with_drones(5);

        let id = arrays.add(config, Coordinates::new(0.0, 0.0), DroneNetworkId(0));

        assert_eq!(arrays.available_drones(id), 5);
        assert!(arrays.dispatch_drone(id));
        assert_eq!(arrays.available_drones(id), 4);

        arrays.return_drone(id);
        assert_eq!(arrays.available_drones(id), 5);
    }

    #[test]
    fn distance_calculation() {
        let mut arrays = StationArrays::new();

        let config = StationConfig::new(vec![], SlotLimitConfigId(0)).with_drones(1);

        let a = arrays.add(
            config.clone(),
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
        );
        let b = arrays.add(config, Coordinates::new(30.0, 40.0), DroneNetworkId(0));

        // Distance should be 50 (3-4-5 triangle scaled by 10)
        let distance = arrays.distance(a, b).expect("same global position");
        assert!((distance - 50.0).abs() < 0.001);
    }

    // =========================================================================
    // SlotStateArrays Tests
    // =========================================================================

    #[test]
    fn slot_state_arrays_basic() {
        let mut arrays = SlotStateArrays::new();
        assert_eq!(arrays.station_count(), 0);
        assert_eq!(arrays.total_slot_count(), 0);

        // Add a station with 3 slots
        arrays.add_station(3);
        assert_eq!(arrays.station_count(), 1);
        assert_eq!(arrays.total_slot_count(), 3);
        assert_eq!(arrays.slot_count(0), 3);

        // All values should be zero initially
        assert_eq!(arrays.item_count(0, 0), Some(0));
        assert_eq!(arrays.item_count(0, 1), Some(0));
        assert_eq!(arrays.item_count(0, 2), Some(0));
    }

    #[test]
    fn slot_state_arrays_multiple_stations() {
        let mut arrays = SlotStateArrays::new();

        // Add stations with different slot counts
        arrays.add_station(2); // Station 0: slots 0-1, flat indices 0-1
        arrays.add_station(3); // Station 1: slots 0-2, flat indices 2-4
        arrays.add_station(1); // Station 2: slot 0, flat index 5

        assert_eq!(arrays.station_count(), 3);
        assert_eq!(arrays.total_slot_count(), 6);
        assert_eq!(arrays.slot_count(0), 2);
        assert_eq!(arrays.slot_count(1), 3);
        assert_eq!(arrays.slot_count(2), 1);

        // Verify flat index calculation
        assert_eq!(arrays.try_flat_idx(0, 0), Some(0));
        assert_eq!(arrays.try_flat_idx(0, 1), Some(1));
        assert_eq!(arrays.try_flat_idx(1, 0), Some(2));
        assert_eq!(arrays.try_flat_idx(1, 1), Some(3));
        assert_eq!(arrays.try_flat_idx(1, 2), Some(4));
        assert_eq!(arrays.try_flat_idx(2, 0), Some(5));

        // Modify and verify values are isolated
        arrays.set_item_count(0, 0, 10);
        arrays.set_item_count(1, 1, 20);
        arrays.set_item_count(2, 0, 30);

        assert_eq!(arrays.item_count(0, 0), Some(10));
        assert_eq!(arrays.item_count(0, 1), Some(0)); // Unchanged
        assert_eq!(arrays.item_count(1, 0), Some(0)); // Unchanged
        assert_eq!(arrays.item_count(1, 1), Some(20));
        assert_eq!(arrays.item_count(2, 0), Some(30));
    }

    #[test]
    fn slot_state_arrays_invalid_indices() {
        let mut arrays = SlotStateArrays::new();
        arrays.add_station(2);
        arrays.add_station(3);

        // Invalid station index
        assert_eq!(arrays.try_flat_idx(5, 0), None);
        assert_eq!(arrays.item_count(5, 0), None);
        assert_eq!(arrays.available_to_supply(5, 0), None);

        // Invalid slot index for station 0 (has 2 slots)
        assert_eq!(arrays.try_flat_idx(0, 2), None);
        assert_eq!(arrays.try_flat_idx(0, 10), None);
        assert_eq!(arrays.item_count(0, 5), None);

        // Invalid slot index for station 1 (has 3 slots)
        assert_eq!(arrays.try_flat_idx(1, 3), None);
        assert_eq!(arrays.item_count(1, 3), None);

        // Empty arrays
        let empty = SlotStateArrays::new();
        assert_eq!(empty.try_flat_idx(0, 0), None);
        assert_eq!(empty.slot_count(0), 0);
    }

    #[test]
    fn slot_state_arrays_derived_values() {
        let mut arrays = SlotStateArrays::new();
        arrays.add_station(2);

        // Set up: item_count=50, reserved_outgoing=10, reserved_incoming=5
        arrays.set_item_count(0, 0, 50);
        arrays.reserve_outgoing(0, 0, 10);
        arrays.reserve_incoming(0, 0, 5);

        // available_to_supply = item_count - reserved_outgoing = 50 - 10 = 40
        assert_eq!(arrays.available_to_supply(0, 0), Some(40));

        // available_to_receive (capacity=100) = 100 - (50 + 5) = 45
        assert_eq!(arrays.available_to_receive(0, 0, 100), Some(45));

        // space_needed (capacity=100) = 100 - 50 = 50
        assert_eq!(arrays.space_needed(0, 0, 100), Some(50));
    }

    #[test]
    fn slot_state_arrays_mutations() {
        let mut arrays = SlotStateArrays::new();
        arrays.add_station(1);

        // Test add_items
        arrays.add_items(0, 0, 50);
        assert_eq!(arrays.item_count(0, 0), Some(50));

        // Test reserve_outgoing
        arrays.reserve_outgoing(0, 0, 20);
        assert_eq!(arrays.reserved_outgoing(0, 0), Some(20));

        // Test remove_items (also clears reserved_outgoing)
        arrays.remove_items(0, 0, 15);
        assert_eq!(arrays.item_count(0, 0), Some(35));
        assert_eq!(arrays.reserved_outgoing(0, 0), Some(5));

        // Test reserve_incoming
        arrays.reserve_incoming(0, 0, 10);
        assert_eq!(arrays.reserved_incoming(0, 0), Some(10));

        // Test clear_incoming_reservation
        arrays.clear_incoming_reservation(0, 0, 7);
        assert_eq!(arrays.reserved_incoming(0, 0), Some(3));

        // Test clear_slot
        arrays.clear_slot(0, 0);
        assert_eq!(arrays.item_count(0, 0), Some(0));
        assert_eq!(arrays.reserved_outgoing(0, 0), Some(0));
        assert_eq!(arrays.reserved_incoming(0, 0), Some(0));
    }

    #[test]
    fn slot_state_arrays_unchecked_access() {
        let mut arrays = SlotStateArrays::new();
        arrays.add_station(2);
        arrays.add_station(3);

        // Validate once, then use unchecked access
        let flat_idx = arrays.try_flat_idx(1, 1).unwrap();
        assert_eq!(flat_idx, 3);

        // Use _at methods
        arrays.add_items_at(flat_idx, 100);
        assert_eq!(arrays.item_count_at(flat_idx), 100);

        arrays.reserve_outgoing_at(flat_idx, 30);
        assert_eq!(arrays.reserved_outgoing_at(flat_idx), 30);
        assert_eq!(arrays.available_to_supply_at(flat_idx), 70);

        arrays.reserve_incoming_at(flat_idx, 20);
        assert_eq!(arrays.reserved_incoming_at(flat_idx), 20);
        assert_eq!(arrays.available_to_receive_at(flat_idx, 200), 80);
    }
}

// =============================================================================
// Segment-Local Station Arrays (for parallel drone logistics)
// =============================================================================

/// SoA (Structure-of-Arrays) storage for segment-local stations.
/// Indexed by SegmentLocalStationId (dense indices within this segment).
///
/// Stations are OWNED by segments in the parallel architecture.
/// This enables each segment to process its stations without shared mutable state.
#[derive(Debug, Default, PartialEq, Clone)]
pub struct SegmentStationArrays {
    // === HOT PATH (every drone scheduling tick) ===
    /// Is this station awake (has pending work)?
    is_awake: Vec<bool>,
    /// Scheduled wake tick (if sleeping).
    /// Uses `TICK_NEVER` to indicate no wake is scheduled.
    wake_at_tick: Vec<Ticks>,
    /// Number of local drones currently available at this station.
    available_local_drones: Vec<u16>,
    /// Number of local drones currently in flight from this station.
    in_flight_local_drones: Vec<u16>,
    /// Number of global drones currently available at this station.
    available_global_drones: Vec<u16>,
    /// Number of global drones currently in flight from this station.
    in_flight_global_drones: Vec<u16>,
    /// Flat SoA storage for slot state (item_counts, reserved_outgoing, reserved_incoming).
    slot_states: SlotStateArrays,

    // === WARM PATH (scheduling decisions) ===
    /// 2D coordinates for distance calculation.
    coordinates: Vec<Coordinates>,
    /// Drone network membership.
    network_ids: Vec<DroneNetworkId>,
    /// Segment-local power consumer ID.
    power_consumer_ids: Vec<PowerConsumerId>,

    // === COLD PATH (configuration) ===
    /// Station configurations.
    configs: Vec<StationConfig>,
    /// Maps to global identity (segment + local_id).
    global_ids: Vec<StationRef>,
}

impl SegmentStationArrays {
    /// Creates a new empty station arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of stations in this segment.
    pub fn len(&self) -> usize {
        self.is_awake.len()
    }

    /// Returns true if there are no stations.
    pub fn is_empty(&self) -> bool {
        self.is_awake.is_empty()
    }

    /// Adds a station and returns its segment-local ID.
    pub fn add(
        &mut self,
        segment: SegmentId,
        config: StationConfig,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
        power_consumer_id: PowerConsumerId,
    ) -> SegmentLocalStationId {
        let local = SegmentLocalStationId(self.is_awake.len() as u32);

        let local_drones = config.local_drones.drone_count;
        let global_drones = config.global_drones.drone_count;
        let slot_count = config.slots.len();

        self.is_awake.push(true); // Start awake
        self.wake_at_tick.push(TICK_NEVER);
        self.available_local_drones.push(local_drones);
        self.in_flight_local_drones.push(0);
        self.available_global_drones.push(global_drones);
        self.in_flight_global_drones.push(0);
        self.slot_states.add_station(slot_count);
        self.coordinates.push(coordinates);
        self.network_ids.push(network_id);
        self.power_consumer_ids.push(power_consumer_id);
        self.configs.push(config);
        self.global_ids.push(StationRef { segment, local });

        local
    }

    /// Returns whether a station is awake.
    #[inline]
    pub fn is_awake(&self, id: SegmentLocalStationId) -> bool {
        self.is_awake.get(id.0 as usize).copied().unwrap_or(false)
    }

    /// Wakes a station.
    #[inline]
    pub fn wake(&mut self, id: SegmentLocalStationId) {
        if let Some(slot) = self.is_awake.get_mut(id.0 as usize) {
            *slot = true;
        }
    }

    /// Puts a station to sleep.
    #[inline]
    pub fn sleep(&mut self, id: SegmentLocalStationId) {
        if let Some(slot) = self.is_awake.get_mut(id.0 as usize) {
            *slot = false;
        }
    }

    /// Returns the wake_at_tick for a station.
    /// Returns `TICK_NEVER` if no wake is scheduled.
    #[inline]
    pub fn wake_at_tick(&self, id: SegmentLocalStationId) -> Ticks {
        self.wake_at_tick
            .get(id.0 as usize)
            .copied()
            .unwrap_or(TICK_NEVER)
    }

    /// Schedules a timed wake for a station.
    #[inline]
    pub fn schedule_wake(&mut self, id: SegmentLocalStationId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.0 as usize) {
            *slot = tick;
        }
    }

    /// Returns mutable references to (available, in_flight) drone arrays for a mode.
    #[inline]
    fn drone_arrays_for_mode_mut(&mut self, mode: TransportMode) -> (&mut Vec<u16>, &mut Vec<u16>) {
        match mode {
            TransportMode::Local => (
                &mut self.available_local_drones,
                &mut self.in_flight_local_drones,
            ),
            TransportMode::Global => (
                &mut self.available_global_drones,
                &mut self.in_flight_global_drones,
            ),
        }
    }

    /// Returns references to (available, in_flight) drone arrays for a mode.
    #[inline]
    fn drone_arrays_for_mode(&self, mode: TransportMode) -> (&Vec<u16>, &Vec<u16>) {
        match mode {
            TransportMode::Local => (&self.available_local_drones, &self.in_flight_local_drones),
            TransportMode::Global => (&self.available_global_drones, &self.in_flight_global_drones),
        }
    }

    /// Returns the number of available local drones.
    /// Defaults to local drones.
    #[inline]
    pub fn available_drones(&self, id: SegmentLocalStationId) -> u16 {
        self.available_local_drones
            .get(id.0 as usize)
            .copied()
            .unwrap_or(0)
    }

    /// Returns the number of available drones for a specific transport mode.
    #[inline]
    pub fn available_drones_for_mode(&self, id: SegmentLocalStationId, mode: TransportMode) -> u16 {
        let (available, _) = self.drone_arrays_for_mode(mode);
        available.get(id.0 as usize).copied().unwrap_or(0)
    }

    /// Sets the total drone count for the given transport mode.
    ///
    /// Adjusts available drones by the delta (`new_count - current_total`).
    /// Returns the previous total count.
    ///
    /// # Panics
    ///
    /// Panics if `new_count` is less than the number of in-flight drones
    /// (cannot recall drones mid-flight).
    pub fn set_drone_count(
        &mut self,
        id: SegmentLocalStationId,
        mode: TransportMode,
        new_count: u16,
    ) -> u16 {
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        let idx = id.0 as usize;
        let avail = available.get(idx).copied().unwrap_or(0);
        let flying = in_flight.get(idx).copied().unwrap_or(0);
        let old_total = avail + flying;
        assert!(
            new_count >= flying,
            "Cannot set drone count to {new_count}: {flying} drones are in flight"
        );
        available[idx] = new_count - flying;
        old_total
    }

    /// Dispatches a local drone (decrements available, increments in-flight).
    /// Returns true if successful. For backwards compatibility.
    #[inline]
    pub fn dispatch_drone(&mut self, id: SegmentLocalStationId) -> bool {
        self.dispatch_drone_for_mode(id, TransportMode::Local)
    }

    /// Dispatches a drone for a specific transport mode.
    #[inline]
    pub fn dispatch_drone_for_mode(
        &mut self,
        id: SegmentLocalStationId,
        mode: TransportMode,
    ) -> bool {
        let idx = id.0 as usize;
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        if idx >= available.len() {
            return false;
        }
        if available[idx] == 0 {
            return false;
        }
        available[idx] -= 1;
        in_flight[idx] += 1;
        true
    }

    /// Returns a local drone to the station (increments available, decrements in-flight).
    /// For backwards compatibility.
    #[inline]
    pub fn return_drone(&mut self, id: SegmentLocalStationId) {
        self.return_drone_for_mode(id, TransportMode::Local);
    }

    /// Returns a drone for a specific transport mode.
    #[inline]
    pub fn return_drone_for_mode(&mut self, id: SegmentLocalStationId, mode: TransportMode) {
        let idx = id.0 as usize;
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        if idx >= available.len() {
            return;
        }
        available[idx] += 1;
        in_flight[idx] = in_flight[idx].saturating_sub(1);
    }

    /// Returns whether any drone is available (local or global).
    pub fn has_any_drone(&self, id: SegmentLocalStationId) -> bool {
        self.available_drones_for_mode(id, TransportMode::Local) > 0
            || self.available_drones_for_mode(id, TransportMode::Global) > 0
    }

    /// Returns the coordinates of a station.
    #[inline]
    pub fn coordinates(&self, id: SegmentLocalStationId) -> Coordinates {
        self.coordinates
            .get(id.0 as usize)
            .copied()
            .unwrap_or_default()
    }

    /// Sets the coordinates for a station.
    #[inline]
    pub fn set_coordinates(&mut self, id: SegmentLocalStationId, coords: Coordinates) {
        if let Some(c) = self.coordinates.get_mut(id.0 as usize) {
            *c = coords;
        }
    }

    /// Returns the drone network ID for a station.
    #[inline]
    pub fn network_id(&self, id: SegmentLocalStationId) -> DroneNetworkId {
        self.network_ids
            .get(id.0 as usize)
            .copied()
            .unwrap_or_default()
    }

    /// Returns the power consumer ID for a station.
    #[inline]
    pub fn power_consumer_id(&self, id: SegmentLocalStationId) -> PowerConsumerId {
        self.power_consumer_ids
            .get(id.0 as usize)
            .copied()
            .unwrap_or(PowerConsumerId(0))
    }

    /// Returns the global station ID.
    #[inline]
    pub fn global_id(&self, id: SegmentLocalStationId) -> Option<StationRef> {
        self.global_ids.get(id.0 as usize).copied()
    }

    /// Returns a reference to the station config.
    pub fn config(&self, id: SegmentLocalStationId) -> Option<&StationConfig> {
        self.configs.get(id.0 as usize)
    }

    /// Returns a reference to the slot state arrays for direct access.
    #[inline]
    pub fn slot_states(&self) -> &SlotStateArrays {
        &self.slot_states
    }

    /// Returns a mutable reference to the slot state arrays for direct access.
    #[inline]
    pub fn slot_states_mut(&mut self) -> &mut SlotStateArrays {
        &mut self.slot_states
    }

    /// Returns a mutable reference to a slot's input connection (for belt transfers).
    pub fn slot_input_connection_mut(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
    ) -> Option<&mut InputItemBuffer> {
        self.configs
            .get_mut(station_id.0 as usize)?
            .slots
            .get_mut(slot_id.0 as usize)?
            .input_connection
            .as_mut()
    }

    /// Returns a mutable reference to a slot's output connection (for belt transfers).
    pub fn slot_output_connection_mut(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
    ) -> Option<&mut OutputItemBuffer> {
        self.configs
            .get_mut(station_id.0 as usize)?
            .slots
            .get_mut(slot_id.0 as usize)?
            .output_connection
            .as_mut()
    }

    /// Returns mutable references to two different slot connections safely.
    ///
    /// Used for station-to-station belt transfers within the same segment.
    /// Returns None for both if the same slot is referenced twice.
    pub fn connection_pair_mut(
        &mut self,
        from_station: SegmentLocalStationId,
        from_slot: StationSlotId,
        to_station: SegmentLocalStationId,
        to_slot: StationSlotId,
    ) -> (Option<&mut OutputItemBuffer>, Option<&mut InputItemBuffer>) {
        let from_idx = from_station.0 as usize;
        let to_idx = to_station.0 as usize;

        if from_idx == to_idx {
            // Same station - need to split borrow the slots within the same config
            let config = match self.configs.get_mut(from_idx) {
                Some(c) => c,
                None => return (None, None),
            };

            if from_slot.0 == to_slot.0 {
                // Same slot - cannot borrow both
                return (None, None);
            }

            // Use split_at_mut for safe borrowing of different slots
            let (from_slot_idx, to_slot_idx) = (from_slot.0 as usize, to_slot.0 as usize);
            if from_slot_idx < to_slot_idx {
                let (left, right) = config.slots.split_at_mut(to_slot_idx);
                let output = left
                    .get_mut(from_slot_idx)
                    .and_then(|s| s.output_connection.as_mut());
                let input = right.first_mut().and_then(|s| s.input_connection.as_mut());
                (output, input)
            } else {
                let (left, right) = config.slots.split_at_mut(from_slot_idx);
                let input = left
                    .get_mut(to_slot_idx)
                    .and_then(|s| s.input_connection.as_mut());
                let output = right.first_mut().and_then(|s| s.output_connection.as_mut());
                (output, input)
            }
        } else {
            // Different stations - use split_at_mut on configs array
            if from_idx < to_idx {
                let (left, right) = self.configs.split_at_mut(to_idx);
                let output = left
                    .get_mut(from_idx)
                    .and_then(|c| c.slots.get_mut(from_slot.0 as usize))
                    .and_then(|s| s.output_connection.as_mut());
                let input = right
                    .first_mut()
                    .and_then(|c| c.slots.get_mut(to_slot.0 as usize))
                    .and_then(|s| s.input_connection.as_mut());
                (output, input)
            } else {
                let (left, right) = self.configs.split_at_mut(from_idx);
                let input = left
                    .get_mut(to_idx)
                    .and_then(|c| c.slots.get_mut(to_slot.0 as usize))
                    .and_then(|s| s.input_connection.as_mut());
                let output = right
                    .first_mut()
                    .and_then(|c| c.slots.get_mut(from_slot.0 as usize))
                    .and_then(|s| s.output_connection.as_mut());
                (output, input)
            }
        }
    }

    /// Adds items to a station slot.
    pub fn add_items(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        self.slot_states
            .add_items(station_id.0 as usize, slot_id.0 as usize, quantity);
    }

    /// Removes items from a station slot (for pickup by drones).
    /// Also clears the corresponding outgoing reservation.
    pub fn remove_items(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        self.slot_states
            .remove_items(station_id.0 as usize, slot_id.0 as usize, quantity);
    }

    /// Calculates the distance to a target coordinate.
    ///
    /// Returns `None` if the station and target are in different dimensions.
    pub fn distance_to(
        &self,
        station_id: SegmentLocalStationId,
        target: Coordinates,
    ) -> Option<f32> {
        self.coordinates(station_id).distance_to(&target)
    }

    /// Returns an iterator over all awake station IDs.
    pub fn awake_stations(&self) -> impl Iterator<Item = SegmentLocalStationId> + '_ {
        self.is_awake
            .iter()
            .enumerate()
            .filter(|&(_, awake)| *awake)
            .map(|(idx, _)| SegmentLocalStationId(idx as u32))
    }

    /// Returns demand slots that need items (have space and are in demand mode).
    /// Skips unconfigured slots.
    pub fn demand_slots_needing(
        &self,
        station_id: SegmentLocalStationId,
    ) -> Vec<(StationSlotId, ItemType, u16)> {
        let idx = station_id.0 as usize;
        let config = match self.configs.get(idx) {
            Some(c) => c,
            None => return vec![],
        };

        let mut result = Vec::new();
        for (i, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-demand slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_demand() {
                continue;
            }
            let available_space = self
                .slot_states
                .available_to_receive(idx, i, slot_config.capacity)
                .expect("slot_states out of sync with configs");
            if available_space >= slot_config.min_batch_size {
                result.push((StationSlotId(i as u32), item_type, available_space));
            }
        }
        result
    }

    /// Returns supply slots with available items.
    /// Skips unconfigured slots.
    pub fn supply_slots(
        &self,
        station_id: SegmentLocalStationId,
    ) -> Vec<(StationSlotId, ItemType, u16)> {
        let idx = station_id.0 as usize;
        let config = match self.configs.get(idx) {
            Some(c) => c,
            None => return vec![],
        };

        let mut result = Vec::new();
        for (i, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-supply slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_supply() {
                continue;
            }
            let available = self
                .slot_states
                .available_to_supply(idx, i)
                .expect("slot_states out of sync with configs");
            if available > 0 {
                result.push((StationSlotId(i as u32), item_type, available));
            }
        }
        result
    }
}

// =============================================================================
// StationSlotOps Implementation for SegmentStationArrays
// =============================================================================

impl StationSlotOps for SegmentStationArrays {
    type StationId = SegmentLocalStationId;

    #[inline]
    fn station_idx(&self, id: Self::StationId) -> usize {
        id.0 as usize
    }

    #[inline]
    fn slot_states(&self) -> &SlotStateArrays {
        &self.slot_states
    }

    #[inline]
    fn slot_states_mut(&mut self) -> &mut SlotStateArrays {
        &mut self.slot_states
    }
}
