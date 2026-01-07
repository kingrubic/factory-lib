//! Logistics station types and SoA storage.
//!
//! Stations are world-level entities that store items and coordinate drone delivery.
//! Each station has multiple storage slots, each locked to a specific item type.

use crate::logistics::{InputItemBuffer, OutputItemBuffer};
use crate::power::PowerConsumerId;
use crate::power::PowerNetworkId;
use factory_types::{
    Coordinates, DroneNetworkId, Energy, GlobalStationId, ItemType, SegmentId,
    SegmentLocalStationId, StationId, StationSlotId, Ticks, TransportMode,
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
    pub capacity: u32,
    /// Minimum batch size before shipping.
    pub min_batch_size: u32,
}

impl SlotConfiguration {
    /// Creates a supply slot configuration.
    pub fn supply(item_type: ItemType, capacity: u32, push_enabled: bool) -> Self {
        Self {
            item_type,
            capacity,
            mode: SlotMode::Supply { push_enabled },
            min_batch_size: 1,
        }
    }

    /// Creates a demand slot configuration.
    pub fn demand(item_type: ItemType, capacity: u32) -> Self {
        Self {
            item_type,
            capacity,
            mode: SlotMode::Demand,
            min_batch_size: 1,
        }
    }

    /// Sets the minimum batch size.
    pub fn with_min_batch_size(mut self, min_batch_size: u32) -> Self {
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
    pub count: u32,
}

/// Immutable configuration for a station slot.
#[derive(Debug, Clone, PartialEq)]
pub struct StationSlotConfig {
    /// Item type filter. None = unconfigured (rejects all items).
    pub item_type: Option<ItemType>,
    /// Maximum number of items this slot can hold.
    pub capacity: u32,
    /// Mode: supply or demand.
    pub mode: SlotMode,
    /// Minimum batch size before shipping (wait until this many items available).
    pub min_batch_size: u32,
    /// Belt input connection (items entering slot from belt).
    pub input_connection: Option<InputItemBuffer>,
    /// Belt output connection (items leaving slot to belt).
    pub output_connection: Option<OutputItemBuffer>,
}

impl StationSlotConfig {
    /// Creates an unconfigured slot with the given capacity.
    /// Unconfigured slots reject all items and do not participate in drone logistics.
    pub fn unconfigured(capacity: u32) -> Self {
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
    pub fn supply(item_type: ItemType, capacity: u32, push_enabled: bool) -> Self {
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
    pub fn demand(item_type: ItemType, capacity: u32) -> Self {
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
    pub fn with_min_batch_size(mut self, min_batch_size: u32) -> Self {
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

    /// Sets the belt input connection for this slot.
    pub fn with_input_connection(mut self, connection: InputItemBuffer) -> Self {
        self.input_connection = Some(connection);
        self
    }

    /// Sets the belt output connection for this slot.
    pub fn with_output_connection(mut self, connection: OutputItemBuffer) -> Self {
        self.output_connection = Some(connection);
        self
    }
}

/// Mutable runtime state for a station slot.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StationSlotState {
    /// Current number of items in this slot.
    pub item_count: u32,
    /// Items reserved for outbound flights (supply slots).
    pub reserved_outgoing: u32,
    /// Space reserved for inbound flights (demand slots).
    pub reserved_incoming: u32,
}

impl StationSlotState {
    /// Creates a new slot state with the given item count.
    pub fn new(item_count: u32) -> Self {
        Self {
            item_count,
            reserved_outgoing: 0,
            reserved_incoming: 0,
        }
    }

    /// Returns items available for new outgoing reservations (supply slots).
    pub fn available_to_supply(&self) -> u32 {
        self.item_count.saturating_sub(self.reserved_outgoing)
    }

    /// Returns space available for new incoming reservations (demand slots).
    /// Prevents unbounded overflow - OK to exceed by one shipment in-flight.
    pub fn available_to_receive(&self, capacity: u32) -> u32 {
        let committed = self.item_count + self.reserved_incoming;
        capacity.saturating_sub(committed)
    }

    /// Returns space needed to fill this slot to capacity (for demand calculation).
    pub fn space_needed(&self, capacity: u32) -> u32 {
        capacity.saturating_sub(self.item_count)
    }

    /// Reserves items for an outbound flight.
    pub fn reserve_outgoing(&mut self, quantity: u32) {
        self.reserved_outgoing += quantity;
    }

    /// Reserves space for an inbound flight.
    pub fn reserve_incoming(&mut self, quantity: u32) {
        self.reserved_incoming += quantity;
    }

    /// Removes items from this slot (after reservation, when drone departs).
    pub fn remove_items(&mut self, quantity: u32) {
        self.item_count = self.item_count.saturating_sub(quantity);
        self.reserved_outgoing = self.reserved_outgoing.saturating_sub(quantity);
    }

    /// Adds items to this slot (when drone arrives).
    pub fn add_items(&mut self, quantity: u32) {
        self.item_count += quantity;
    }

    /// Clears incoming reservation (after drone delivers).
    pub fn clear_incoming_reservation(&mut self, quantity: u32) {
        self.reserved_incoming = self.reserved_incoming.saturating_sub(quantity);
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
    item_counts: Vec<u32>,
    reserved_outgoing: Vec<u32>,
    reserved_incoming: Vec<u32>,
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

    /// Returns the flat index for a (station, slot) pair.
    /// Panics if out of bounds - use after validating with `try_flat_idx()`.
    #[inline]
    #[allow(dead_code)] // Reserved for future unchecked access optimization
    fn flat_idx(&self, station_idx: usize, slot_idx: usize) -> usize {
        self.station_base_offsets[station_idx] + slot_idx
    }

    // -------------------------------------------------------------------------
    // Field Accessors (checked)
    // -------------------------------------------------------------------------

    /// Returns the item count for a slot.
    #[inline]
    pub fn item_count(&self, station_idx: usize, slot_idx: usize) -> Option<u32> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(self.item_counts[idx])
    }

    /// Returns the reserved outgoing count for a slot.
    #[inline]
    pub fn reserved_outgoing(&self, station_idx: usize, slot_idx: usize) -> Option<u32> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(self.reserved_outgoing[idx])
    }

    /// Returns the reserved incoming count for a slot.
    #[inline]
    pub fn reserved_incoming(&self, station_idx: usize, slot_idx: usize) -> Option<u32> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(self.reserved_incoming[idx])
    }

    // -------------------------------------------------------------------------
    // Field Accessors (unchecked, for use after validation)
    // -------------------------------------------------------------------------

    /// Returns the item count at a pre-validated flat index.
    #[inline]
    pub fn item_count_at(&self, flat_idx: usize) -> u32 {
        self.item_counts[flat_idx]
    }

    /// Returns the reserved outgoing at a pre-validated flat index.
    #[inline]
    pub fn reserved_outgoing_at(&self, flat_idx: usize) -> u32 {
        self.reserved_outgoing[flat_idx]
    }

    /// Returns the reserved incoming at a pre-validated flat index.
    #[inline]
    pub fn reserved_incoming_at(&self, flat_idx: usize) -> u32 {
        self.reserved_incoming[flat_idx]
    }

    // -------------------------------------------------------------------------
    // Derived Values (checked)
    // -------------------------------------------------------------------------

    /// Returns items available to supply (for supply slots).
    /// `available = item_count - reserved_outgoing`
    #[inline]
    pub fn available_to_supply(&self, station_idx: usize, slot_idx: usize) -> Option<u32> {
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
        capacity: u32,
    ) -> Option<u32> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        let committed = self.item_counts[idx] + self.reserved_incoming[idx];
        Some(capacity.saturating_sub(committed))
    }

    /// Returns space needed to fill this slot to capacity.
    /// `needed = capacity - item_count`
    #[inline]
    pub fn space_needed(&self, station_idx: usize, slot_idx: usize, capacity: u32) -> Option<u32> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(capacity.saturating_sub(self.item_counts[idx]))
    }

    // -------------------------------------------------------------------------
    // Derived Values (unchecked, for use after validation)
    // -------------------------------------------------------------------------

    /// Returns items available to supply at a pre-validated flat index.
    #[inline]
    pub fn available_to_supply_at(&self, flat_idx: usize) -> u32 {
        self.item_counts[flat_idx].saturating_sub(self.reserved_outgoing[flat_idx])
    }

    /// Returns space available to receive at a pre-validated flat index.
    #[inline]
    pub fn available_to_receive_at(&self, flat_idx: usize, capacity: u32) -> u32 {
        let committed = self.item_counts[flat_idx] + self.reserved_incoming[flat_idx];
        capacity.saturating_sub(committed)
    }

    /// Returns space needed at a pre-validated flat index.
    #[inline]
    pub fn space_needed_at(&self, flat_idx: usize, capacity: u32) -> u32 {
        capacity.saturating_sub(self.item_counts[flat_idx])
    }

    // -------------------------------------------------------------------------
    // Mutations (checked)
    // -------------------------------------------------------------------------

    /// Adds items to a slot.
    #[inline]
    pub fn add_items(&mut self, station_idx: usize, slot_idx: usize, quantity: u32) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] += quantity;
        }
    }

    /// Removes items from a slot (after reservation, when drone departs).
    /// Also clears the corresponding outgoing reservation.
    #[inline]
    pub fn remove_items(&mut self, station_idx: usize, slot_idx: usize, quantity: u32) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] = self.item_counts[idx].saturating_sub(quantity);
            self.reserved_outgoing[idx] = self.reserved_outgoing[idx].saturating_sub(quantity);
        }
    }

    /// Reserves items for an outbound flight.
    #[inline]
    pub fn reserve_outgoing(&mut self, station_idx: usize, slot_idx: usize, quantity: u32) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.reserved_outgoing[idx] += quantity;
        }
    }

    /// Reserves space for an inbound flight.
    #[inline]
    pub fn reserve_incoming(&mut self, station_idx: usize, slot_idx: usize, quantity: u32) {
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
        quantity: u32,
    ) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.reserved_incoming[idx] = self.reserved_incoming[idx].saturating_sub(quantity);
        }
    }

    /// Sets item count directly (for reconfiguration/reset).
    #[inline]
    pub fn set_item_count(&mut self, station_idx: usize, slot_idx: usize, value: u32) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] = value;
        }
    }

    /// Sets reserved incoming directly (for reconfiguration/reset).
    #[inline]
    pub fn set_reserved_incoming(&mut self, station_idx: usize, slot_idx: usize, value: u32) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.reserved_incoming[idx] = value;
        }
    }

    /// Sets reserved outgoing directly (for reconfiguration/reset).
    #[inline]
    pub fn set_reserved_outgoing(&mut self, station_idx: usize, slot_idx: usize, value: u32) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.reserved_outgoing[idx] = value;
        }
    }

    // -------------------------------------------------------------------------
    // Mutations (unchecked, for use after validation)
    // -------------------------------------------------------------------------

    /// Adds items at a pre-validated flat index.
    #[inline]
    pub fn add_items_at(&mut self, flat_idx: usize, quantity: u32) {
        self.item_counts[flat_idx] += quantity;
    }

    /// Removes items at a pre-validated flat index.
    #[inline]
    pub fn remove_items_at(&mut self, flat_idx: usize, quantity: u32) {
        self.item_counts[flat_idx] = self.item_counts[flat_idx].saturating_sub(quantity);
        self.reserved_outgoing[flat_idx] =
            self.reserved_outgoing[flat_idx].saturating_sub(quantity);
    }

    /// Reserves outgoing at a pre-validated flat index.
    #[inline]
    pub fn reserve_outgoing_at(&mut self, flat_idx: usize, quantity: u32) {
        self.reserved_outgoing[flat_idx] += quantity;
    }

    /// Reserves incoming at a pre-validated flat index.
    #[inline]
    pub fn reserve_incoming_at(&mut self, flat_idx: usize, quantity: u32) {
        self.reserved_incoming[flat_idx] += quantity;
    }

    /// Clears incoming reservation at a pre-validated flat index.
    #[inline]
    pub fn clear_incoming_reservation_at(&mut self, flat_idx: usize, quantity: u32) {
        self.reserved_incoming[flat_idx] =
            self.reserved_incoming[flat_idx].saturating_sub(quantity);
    }

    // -------------------------------------------------------------------------
    // Bulk/Utility Operations
    // -------------------------------------------------------------------------

    /// Constructs a `StationSlotState` from the flat arrays (for API compatibility).
    #[inline]
    pub fn get_slot_state(&self, station_idx: usize, slot_idx: usize) -> Option<StationSlotState> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        Some(StationSlotState {
            item_count: self.item_counts[idx],
            reserved_outgoing: self.reserved_outgoing[idx],
            reserved_incoming: self.reserved_incoming[idx],
        })
    }

    /// Sets slot state from a `StationSlotState` struct.
    #[inline]
    pub fn set_slot_state(
        &mut self,
        station_idx: usize,
        slot_idx: usize,
        state: &StationSlotState,
    ) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] = state.item_count;
            self.reserved_outgoing[idx] = state.reserved_outgoing;
            self.reserved_incoming[idx] = state.reserved_incoming;
        }
    }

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

/// Configuration for a drone mode (Regular or Warp).
///
/// Each station can have separate drone fleets for regular (same-dimension)
/// and warp (cross-dimension) transport.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct DroneModeConfig {
    /// Number of drones in this fleet.
    pub drone_count: u16,
    /// Energy cost per unit distance for drone trips.
    /// For warp drones, this is unused (warp uses fixed cost).
    pub energy_per_distance: Energy,
    /// Drone speed (distance units per tick).
    pub drone_speed: f32,
}

impl DroneModeConfig {
    /// Creates a new drone mode configuration.
    pub fn new(drone_count: u16, energy_per_distance: Energy, drone_speed: f32) -> Self {
        Self {
            drone_count,
            energy_per_distance,
            drone_speed,
        }
    }
}

/// Immutable configuration for a logistics station.
#[derive(Debug, Clone, PartialEq)]
pub struct StationConfig {
    /// Slot configurations for this station.
    pub slots: Vec<StationSlotConfig>,
    /// Regular drone configuration (same-dimension transport).
    pub regular_drones: DroneModeConfig,
    /// Warp drone configuration (cross-dimension transport).
    pub warp_drones: DroneModeConfig,
    /// Fixed energy cost for warp trips (regardless of distance).
    pub warp_energy_cost: Energy,
    /// Fixed travel time in ticks for warp trips.
    pub warp_travel_ticks: Ticks,
    /// Energy buffer capacity (shared between regular and warp drones).
    pub energy_buffer_capacity: Energy,
}

impl StationConfig {
    /// Creates a new station configuration with the given slots.
    pub fn new(slots: Vec<StationSlotConfig>) -> Self {
        Self {
            slots,
            regular_drones: DroneModeConfig {
                drone_count: 0,
                energy_per_distance: 1,
                drone_speed: 1.0,
            },
            warp_drones: DroneModeConfig::default(),
            warp_energy_cost: 100,
            warp_travel_ticks: 10,
            energy_buffer_capacity: 1000,
        }
    }

    /// Sets the number of regular drones.
    /// For backwards compatibility, this sets the regular drone count.
    pub fn with_drones(mut self, count: u16) -> Self {
        self.regular_drones.drone_count = count;
        self
    }

    /// Sets the regular drone configuration.
    pub fn with_regular_drones(mut self, config: DroneModeConfig) -> Self {
        self.regular_drones = config;
        self
    }

    /// Sets the warp drone configuration.
    pub fn with_warp_drones(mut self, config: DroneModeConfig) -> Self {
        self.warp_drones = config;
        self
    }

    /// Sets the fixed energy cost for warp trips.
    pub fn with_warp_energy_cost(mut self, cost: Energy) -> Self {
        self.warp_energy_cost = cost;
        self
    }

    /// Sets the fixed travel time for warp trips.
    pub fn with_warp_travel_ticks(mut self, ticks: Ticks) -> Self {
        self.warp_travel_ticks = ticks;
        self
    }

    /// Sets the energy cost per unit distance for regular drones.
    /// For backwards compatibility.
    pub fn with_energy_per_distance(mut self, cost: Energy) -> Self {
        self.regular_drones.energy_per_distance = cost;
        self
    }

    /// Sets the drone speed for regular drones.
    /// For backwards compatibility.
    pub fn with_drone_speed(mut self, speed: f32) -> Self {
        self.regular_drones.drone_speed = speed;
        self
    }

    /// Sets the energy buffer capacity.
    pub fn with_energy_buffer_capacity(mut self, capacity: Energy) -> Self {
        self.energy_buffer_capacity = capacity;
        self
    }

    /// Returns the total number of drones (regular + warp).
    pub fn total_drones(&self) -> u16 {
        self.regular_drones.drone_count + self.warp_drones.drone_count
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
    wake_at_tick: Vec<Option<Ticks>>,
    /// Number of regular drones currently available at this station.
    available_regular_drones: Vec<u16>,
    /// Number of regular drones currently in flight from this station.
    in_flight_regular_drones: Vec<u16>,
    /// Number of warp drones currently available at this station.
    available_warp_drones: Vec<u16>,
    /// Number of warp drones currently in flight from this station.
    in_flight_warp_drones: Vec<u16>,
    /// Flat SoA storage for slot state (item_counts, reserved_outgoing, reserved_incoming).
    slot_states: SlotStateArrays,

    // === WARM PATH (scheduling decisions) ===
    /// 2D coordinates for distance calculation.
    coordinates: Vec<Coordinates>,
    /// Drone network membership.
    network_ids: Vec<DroneNetworkId>,
    /// Bound segment for belt integration.
    segment_ids: Vec<Option<SegmentId>>,
    /// Segment-local power consumer ID (set when bound to a segment).
    power_consumer_ids: Vec<Option<PowerConsumerId>>,
    /// Current energy buffer for drone trips (deprecated - will be removed when
    /// scheduling uses segment power buffers).
    energy_buffers: Vec<Energy>,
    /// Power network for energy distribution.
    power_network_ids: Vec<Option<PowerNetworkId>>,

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
        let id = StationId(self.is_awake.len());

        let regular_drones = config.regular_drones.drone_count;
        let warp_drones = config.warp_drones.drone_count;
        let slot_count = config.slots.len();

        self.is_awake.push(true); // Start awake
        self.wake_at_tick.push(None);
        self.available_regular_drones.push(regular_drones);
        self.in_flight_regular_drones.push(0);
        self.available_warp_drones.push(warp_drones);
        self.in_flight_warp_drones.push(0);
        self.slot_states.add_station(slot_count);
        self.coordinates.push(coordinates);
        self.network_ids.push(network_id);
        self.segment_ids.push(None);
        self.power_consumer_ids.push(None);
        self.energy_buffers.push(0);
        self.power_network_ids.push(None);
        self.configs.push(config);

        id
    }

    /// Sets the power consumer ID for a station (called when bound to segment).
    pub fn set_power_consumer_id(&mut self, id: StationId, consumer_id: PowerConsumerId) {
        if let Some(slot) = self.power_consumer_ids.get_mut(id.0) {
            *slot = Some(consumer_id);
        }
    }

    /// Returns the power consumer ID for a station.
    pub fn power_consumer_id(&self, id: StationId) -> Option<PowerConsumerId> {
        self.power_consumer_ids.get(id.0).copied().flatten()
    }

    /// Binds a station to a segment for belt integration.
    pub fn bind_to_segment(&mut self, id: StationId, segment_id: SegmentId) {
        if let Some(slot) = self.segment_ids.get_mut(id.0) {
            *slot = Some(segment_id);
        }
    }

    /// Sets the power network for a station.
    pub fn set_power_network(&mut self, id: StationId, network_id: PowerNetworkId) {
        if let Some(slot) = self.power_network_ids.get_mut(id.0) {
            *slot = Some(network_id);
        }
    }

    /// Creates a station with unconfigured slots and returns the GlobalSlotIds.
    ///
    /// All slots start unconfigured (no item type filter, disabled mode).
    /// Use `configure_slot` to configure each slot for supply or demand.
    ///
    /// This method creates regular drones only (for backwards compatibility).
    /// Use `add` with a full `StationConfig` for warp drones.
    #[allow(clippy::too_many_arguments)]
    pub fn create_with_unconfigured_slots(
        &mut self,
        slot_count: usize,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
        total_drones: u16,
        energy_per_distance: Energy,
        drone_speed: f32,
        energy_buffer_capacity: Energy,
    ) -> Vec<factory_types::GlobalSlotId> {
        // Create unconfigured slot configs
        let slots: Vec<StationSlotConfig> = (0..slot_count)
            .map(|_| StationSlotConfig::unconfigured(100)) // default capacity 100
            .collect();

        let config = StationConfig::new(slots)
            .with_drones(total_drones)
            .with_energy_per_distance(energy_per_distance)
            .with_drone_speed(drone_speed)
            .with_energy_buffer_capacity(energy_buffer_capacity);

        let station_id = self.add(config, coordinates, network_id);

        // Return GlobalSlotIds for all slots
        (0..slot_count)
            .map(|i| factory_types::GlobalSlotId::new(station_id, i as u32))
            .collect()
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
        let station_idx = slot_id.station_id.0;
        let slot_idx = slot_id.slot_index as usize;

        // Get current state to check for displaced items
        let displaced = {
            let station_config = self.configs.get(station_idx)?;
            let slot_config = station_config.slots.get(slot_idx)?;
            let slot_state = self.slot_states.get_slot_state(station_idx, slot_idx)?;

            // Check if we're changing item type and have items
            if let Some(old_item_type) = slot_config.item_type {
                if old_item_type != config.item_type && slot_state.item_count > 0 {
                    Some(DisplacedItems {
                        item_type: old_item_type,
                        count: slot_state.item_count,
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
        self.configs.get_mut(station_id.0)?.slots.get_mut(slot_id.0)
    }

    // -------------------------------------------------------------------------
    // Hot Path Accessors
    // -------------------------------------------------------------------------

    /// Returns whether a station is awake.
    #[inline]
    pub fn is_awake(&self, id: StationId) -> bool {
        self.is_awake.get(id.0).copied().unwrap_or(false)
    }

    /// Wakes a station.
    #[inline]
    pub fn wake(&mut self, id: StationId) {
        if let Some(slot) = self.is_awake.get_mut(id.0) {
            *slot = true;
        }
    }

    /// Clears the awake flag.
    #[inline]
    pub fn clear_awake(&mut self, id: StationId) {
        if let Some(slot) = self.is_awake.get_mut(id.0) {
            *slot = false;
        }
    }

    /// Returns the number of available regular drones at a station.
    /// For backwards compatibility, defaults to regular drones.
    #[inline]
    pub fn available_drones(&self, id: StationId) -> u16 {
        self.available_regular_drones
            .get(id.0)
            .copied()
            .unwrap_or(0)
    }

    /// Returns the number of available drones for a specific transport mode.
    #[inline]
    pub fn available_drones_for_mode(&self, id: StationId, mode: TransportMode) -> u16 {
        match mode {
            TransportMode::Regular => self
                .available_regular_drones
                .get(id.0)
                .copied()
                .unwrap_or(0),
            TransportMode::Warp => self.available_warp_drones.get(id.0).copied().unwrap_or(0),
        }
    }

    /// Dispatches a regular drone from a station (moves from available to in-flight).
    /// For backwards compatibility.
    pub fn dispatch_drone(&mut self, id: StationId) -> bool {
        self.dispatch_drone_for_mode(id, TransportMode::Regular)
    }

    /// Dispatches a drone for a specific transport mode.
    pub fn dispatch_drone_for_mode(&mut self, id: StationId, mode: TransportMode) -> bool {
        let idx = id.0;
        let (available, in_flight) = match mode {
            TransportMode::Regular => (
                &mut self.available_regular_drones,
                &mut self.in_flight_regular_drones,
            ),
            TransportMode::Warp => (
                &mut self.available_warp_drones,
                &mut self.in_flight_warp_drones,
            ),
        };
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

    /// Returns a regular drone to a station (moves from in-flight to available).
    /// For backwards compatibility.
    pub fn return_drone(&mut self, id: StationId) {
        self.return_drone_for_mode(id, TransportMode::Regular);
    }

    /// Returns a drone for a specific transport mode.
    pub fn return_drone_for_mode(&mut self, id: StationId, mode: TransportMode) {
        let idx = id.0;
        let (available, in_flight) = match mode {
            TransportMode::Regular => (
                &mut self.available_regular_drones,
                &mut self.in_flight_regular_drones,
            ),
            TransportMode::Warp => (
                &mut self.available_warp_drones,
                &mut self.in_flight_warp_drones,
            ),
        };
        if idx >= in_flight.len() {
            return;
        }
        if in_flight[idx] > 0 {
            in_flight[idx] -= 1;
            available[idx] += 1;
        }
    }

    /// Returns whether any drone is available (regular or warp).
    pub fn has_any_drone(&self, id: StationId) -> bool {
        self.available_drones_for_mode(id, TransportMode::Regular) > 0
            || self.available_drones_for_mode(id, TransportMode::Warp) > 0
    }

    // -------------------------------------------------------------------------
    // Warm Path Accessors
    // -------------------------------------------------------------------------

    /// Returns the coordinates of a station.
    pub fn coordinates(&self, id: StationId) -> Coordinates {
        self.coordinates.get(id.0).copied().unwrap_or_default()
    }

    /// Returns the drone network ID for a station.
    pub fn network_id(&self, id: StationId) -> DroneNetworkId {
        self.network_ids.get(id.0).copied().unwrap_or_default()
    }

    /// Returns the bound segment ID for a station.
    pub fn segment_id(&self, id: StationId) -> Option<SegmentId> {
        self.segment_ids.get(id.0).copied().flatten()
    }

    /// Returns the current energy buffer level.
    pub fn energy_buffer(&self, id: StationId) -> Energy {
        self.energy_buffers.get(id.0).copied().unwrap_or(0)
    }

    /// Deducts energy from a station's buffer.
    pub fn deduct_energy(&mut self, id: StationId, amount: Energy) -> bool {
        let idx = id.0;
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
        let idx = id.0;
        if idx >= self.energy_buffers.len() {
            return;
        }
        let capacity = self.configs[idx].energy_buffer_capacity;
        self.energy_buffers[idx] = (self.energy_buffers[idx] + amount).min(capacity);
    }

    /// Returns the power network ID for a station.
    pub fn power_network_id(&self, id: StationId) -> Option<PowerNetworkId> {
        self.power_network_ids.get(id.0).copied().flatten()
    }

    /// Calculates distance between two stations.
    ///
    /// Returns `None` if the stations are in different dimensions.
    pub fn distance(&self, from: StationId, to: StationId) -> Option<f32> {
        let from_coords = self.coordinates(from);
        let to_coords = self.coordinates(to);
        from_coords.distance_to(&to_coords)
    }

    /// Calculates travel time in ticks between two stations.
    ///
    /// Returns `Ticks::MAX` if the stations are in different dimensions
    /// (use warp transport instead).
    pub fn travel_ticks(&self, from: StationId, to: StationId) -> Ticks {
        let Some(distance) = self.distance(from, to) else {
            return Ticks::MAX; // Different dimensions
        };
        let speed = self.drone_speed(from);
        if speed <= 0.0 {
            return Ticks::MAX;
        }
        (distance / speed).ceil() as Ticks
    }

    /// Calculates round-trip energy cost for a regular trip from a station.
    pub fn trip_energy_cost(&self, from: StationId, distance: f32) -> Energy {
        let idx = from.0;
        if idx >= self.configs.len() {
            return Energy::MAX;
        }
        let cost_per_unit = self.configs[idx].regular_drones.energy_per_distance;
        (distance * 2.0 * cost_per_unit as f32).ceil() as Energy
    }

    /// Calculates trip energy cost for a specific transport mode.
    pub fn trip_energy_cost_for_mode(
        &self,
        from: StationId,
        distance: f32,
        mode: TransportMode,
    ) -> Energy {
        let idx = from.0;
        let Some(config) = self.configs.get(idx) else {
            return Energy::MAX;
        };
        match mode {
            TransportMode::Regular => {
                let cost_per_unit = config.regular_drones.energy_per_distance;
                (distance * 2.0 * cost_per_unit as f32).ceil() as Energy
            }
            TransportMode::Warp => {
                // Warp has fixed cost regardless of distance
                config.warp_energy_cost * 2 // round-trip
            }
        }
    }

    /// Returns true if a station can afford a trip with the given energy cost.
    pub fn can_afford_trip(&self, id: StationId, energy_cost: Energy) -> bool {
        self.energy_buffer(id) >= energy_cost
    }

    // -------------------------------------------------------------------------
    // Cold Path Accessors
    // -------------------------------------------------------------------------

    /// Returns the configuration for a station.
    pub fn config(&self, id: StationId) -> Option<&StationConfig> {
        self.configs.get(id.0)
    }

    /// Returns the regular drone speed for a station.
    /// For backwards compatibility.
    pub fn drone_speed(&self, id: StationId) -> f32 {
        self.configs
            .get(id.0)
            .map(|c| c.regular_drones.drone_speed)
            .unwrap_or(1.0)
    }

    /// Returns the drone speed for a specific transport mode.
    pub fn drone_speed_for_mode(&self, id: StationId, mode: TransportMode) -> f32 {
        let Some(config) = self.configs.get(id.0) else {
            return 1.0;
        };
        match mode {
            TransportMode::Regular => config.regular_drones.drone_speed,
            TransportMode::Warp => config.warp_drones.drone_speed,
        }
    }

    /// Returns the energy cost per distance for regular drones.
    pub fn energy_per_distance(&self, id: StationId) -> Energy {
        self.configs
            .get(id.0)
            .map(|c| c.regular_drones.energy_per_distance)
            .unwrap_or(1)
    }

    /// Returns the drone mode configuration for a specific mode.
    pub fn drone_mode_config(
        &self,
        id: StationId,
        mode: TransportMode,
    ) -> Option<&DroneModeConfig> {
        let config = self.configs.get(id.0)?;
        Some(match mode {
            TransportMode::Regular => &config.regular_drones,
            TransportMode::Warp => &config.warp_drones,
        })
    }

    /// Returns the warp energy cost for a station.
    pub fn warp_energy_cost(&self, id: StationId) -> Energy {
        self.configs
            .get(id.0)
            .map(|c| c.warp_energy_cost)
            .unwrap_or(100)
    }

    /// Returns the warp travel time in ticks for a station.
    pub fn warp_travel_ticks(&self, id: StationId) -> Ticks {
        self.configs
            .get(id.0)
            .map(|c| c.warp_travel_ticks)
            .unwrap_or(10)
    }

    /// Returns the number of slots in a station.
    pub fn slot_count(&self, id: StationId) -> usize {
        self.configs.get(id.0).map(|c| c.slots.len()).unwrap_or(0)
    }

    /// Returns the slot configuration for a station slot.
    pub fn slot_config(
        &self,
        station_id: StationId,
        slot_id: StationSlotId,
    ) -> Option<&StationSlotConfig> {
        self.configs.get(station_id.0)?.slots.get(slot_id.0)
    }

    /// Returns slot state as a constructed `StationSlotState` struct.
    /// This is a copy, not a reference - use individual field accessors for mutations.
    pub fn slot_state(
        &self,
        station_id: StationId,
        slot_id: StationSlotId,
    ) -> Option<StationSlotState> {
        self.slot_states.get_slot_state(station_id.0, slot_id.0)
    }

    /// Returns the flat index for direct slot state access, or None if invalid.
    /// Use this for single bounds check before multiple field accesses.
    #[inline]
    pub fn slot_flat_idx(&self, station_id: StationId, slot_id: StationSlotId) -> Option<usize> {
        self.slot_states.try_flat_idx(station_id.0, slot_id.0)
    }

    /// Returns items available to supply for a slot.
    #[inline]
    pub fn slot_available_to_supply(
        &self,
        station_id: StationId,
        slot_id: StationSlotId,
    ) -> Option<u32> {
        self.slot_states
            .available_to_supply(station_id.0, slot_id.0)
    }

    /// Returns space available to receive for a slot.
    #[inline]
    pub fn slot_available_to_receive(
        &self,
        station_id: StationId,
        slot_id: StationSlotId,
        capacity: u32,
    ) -> Option<u32> {
        self.slot_states
            .available_to_receive(station_id.0, slot_id.0, capacity)
    }

    /// Returns space needed for a slot.
    #[inline]
    pub fn slot_space_needed(
        &self,
        station_id: StationId,
        slot_id: StationSlotId,
        capacity: u32,
    ) -> Option<u32> {
        self.slot_states
            .space_needed(station_id.0, slot_id.0, capacity)
    }

    /// Reserves items for an outbound flight.
    #[inline]
    pub fn slot_reserve_outgoing(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        self.slot_states
            .reserve_outgoing(station_id.0, slot_id.0, quantity);
    }

    /// Reserves space for an inbound flight.
    #[inline]
    pub fn slot_reserve_incoming(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        self.slot_states
            .reserve_incoming(station_id.0, slot_id.0, quantity);
    }

    /// Clears incoming reservation (after drone delivers).
    #[inline]
    pub fn slot_clear_incoming_reservation(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        self.slot_states
            .clear_incoming_reservation(station_id.0, slot_id.0, quantity);
    }

    /// Adds items to a station slot.
    #[inline]
    pub fn slot_add_items(&mut self, station_id: StationId, slot_id: StationSlotId, quantity: u32) {
        self.slot_states
            .add_items(station_id.0, slot_id.0, quantity);
    }

    /// Removes items from a station slot.
    #[inline]
    pub fn slot_remove_items(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        self.slot_states
            .remove_items(station_id.0, slot_id.0, quantity);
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
    ) -> Option<(StationSlotId, ItemType, u32)> {
        let config = self.configs.get(station_id.0)?;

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
                .available_to_receive(station_id.0, i, slot_config.capacity)
                .expect("slot_states out of sync with configs");
            if available_space >= slot_config.min_batch_size {
                return Some((StationSlotId(i), item_type, available_space));
            }
        }
        None
    }

    /// Finds a supply slot with enough items to ship.
    /// Skips unconfigured slots.
    pub fn find_supply_slot_with_items(
        &self,
        station_id: StationId,
    ) -> Option<(StationSlotId, ItemType, u32)> {
        let config = self.configs.get(station_id.0)?;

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
                .available_to_supply(station_id.0, i)
                .expect("slot_states out of sync with configs");
            if available >= slot_config.min_batch_size {
                return Some((StationSlotId(i), item_type, available));
            }
        }
        None
    }

    /// Finds a push-enabled supply slot with enough items to ship.
    /// Skips unconfigured slots.
    pub fn find_push_supply_slot_with_items(
        &self,
        station_id: StationId,
    ) -> Option<(StationSlotId, ItemType, u32)> {
        let config = self.configs.get(station_id.0)?;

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
                .available_to_supply(station_id.0, i)
                .expect("slot_states out of sync with configs");
            let min_batch = slot_config.min_batch_size.max(1);
            if available >= min_batch {
                return Some((StationSlotId(i), item_type, available));
            }
        }
        None
    }

    /// Finds a supply slot for a specific item type with enough items.
    pub fn find_supply_slot_for_item(
        &self,
        station_id: StationId,
        item_type: ItemType,
        min_quantity: u32,
    ) -> Option<(StationSlotId, u32)> {
        let config = self.configs.get(station_id.0)?;

        for (i, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_supply() || !slot_config.accepts_item(item_type) {
                continue;
            }
            let available = self
                .slot_states
                .available_to_supply(station_id.0, i)
                .expect("slot_states out of sync with configs");
            if available >= min_quantity {
                return Some((StationSlotId(i), available));
            }
        }
        None
    }

    /// Finds a demand slot for a specific item type with available space.
    pub fn find_demand_slot_for_item(
        &self,
        station_id: StationId,
        item_type: ItemType,
    ) -> Option<(StationSlotId, u32)> {
        let config = self.configs.get(station_id.0)?;

        for (i, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_demand() || !slot_config.accepts_item(item_type) {
                continue;
            }
            let available_space = self
                .slot_states
                .available_to_receive(station_id.0, i, slot_config.capacity)
                .expect("slot_states out of sync with configs");
            let min_batch = slot_config.min_batch_size.max(1);
            if available_space >= min_batch {
                return Some((StationSlotId(i), available_space));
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
            .map(|(i, _)| StationId(i))
            .collect()
    }

    /// Returns all station IDs with available regular drones in a given network.
    /// For backwards compatibility.
    pub fn stations_with_available_drones(&self, network_id: DroneNetworkId) -> Vec<StationId> {
        self.network_ids
            .iter()
            .enumerate()
            .filter(|(i, nid)| **nid == network_id && self.available_regular_drones[*i] > 0)
            .map(|(i, _)| StationId(i))
            .collect()
    }

    /// Returns all station IDs with available drones for a specific mode in a given network.
    pub fn stations_with_available_drones_for_mode(
        &self,
        network_id: DroneNetworkId,
        mode: TransportMode,
    ) -> Vec<StationId> {
        let available = match mode {
            TransportMode::Regular => &self.available_regular_drones,
            TransportMode::Warp => &self.available_warp_drones,
        };
        self.network_ids
            .iter()
            .enumerate()
            .filter(|(i, nid)| **nid == network_id && available[*i] > 0)
            .map(|(i, _)| StationId(i))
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
            .map(|(i, _)| StationId(i))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_state_available_to_supply() {
        let mut state = StationSlotState::new(100);
        assert_eq!(state.available_to_supply(), 100);

        state.reserve_outgoing(30);
        assert_eq!(state.available_to_supply(), 70);

        state.remove_items(30);
        assert_eq!(state.item_count, 70);
        assert_eq!(state.reserved_outgoing, 0);
    }

    #[test]
    fn slot_state_available_to_receive() {
        let state = StationSlotState::new(50);
        assert_eq!(state.available_to_receive(100), 50);

        let mut state2 = StationSlotState::new(50);
        state2.reserve_incoming(30);
        assert_eq!(state2.available_to_receive(100), 20);
    }

    #[test]
    fn station_arrays_add_and_dispatch() {
        let mut arrays = StationArrays::new();

        let config = StationConfig::new(vec![
            StationSlotConfig::supply(1, 100, false),
            StationSlotConfig::demand(2, 100),
        ])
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

        let config = StationConfig::new(vec![])
            .with_drones(1)
            .with_drone_speed(10.0);

        let a = arrays.add(
            config.clone(),
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
        );
        let b = arrays.add(config, Coordinates::new(30.0, 40.0), DroneNetworkId(0));

        // Distance should be 50 (3-4-5 triangle scaled by 10)
        let distance = arrays.distance(a, b).expect("same dimension");
        assert!((distance - 50.0).abs() < 0.001);

        // Travel time: 50 distance / 10 speed = 5 ticks
        assert_eq!(arrays.travel_ticks(a, b), 5);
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

        // Test get_slot_state
        let state = arrays.get_slot_state(0, 0).unwrap();
        assert_eq!(state.item_count, 35);
        assert_eq!(state.reserved_outgoing, 5);
        assert_eq!(state.reserved_incoming, 3);

        // Test clear_slot
        arrays.clear_slot(0, 0);
        let state = arrays.get_slot_state(0, 0).unwrap();
        assert_eq!(state.item_count, 0);
        assert_eq!(state.reserved_outgoing, 0);
        assert_eq!(state.reserved_incoming, 0);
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
    wake_at_tick: Vec<Option<Ticks>>,
    /// Number of regular drones currently available at this station.
    available_regular_drones: Vec<u16>,
    /// Number of regular drones currently in flight from this station.
    in_flight_regular_drones: Vec<u16>,
    /// Number of warp drones currently available at this station.
    available_warp_drones: Vec<u16>,
    /// Number of warp drones currently in flight from this station.
    in_flight_warp_drones: Vec<u16>,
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
    /// Maps to global identity (segment_id + local_id).
    global_ids: Vec<GlobalStationId>,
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
        segment_id: SegmentId,
        config: StationConfig,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
        power_consumer_id: PowerConsumerId,
    ) -> SegmentLocalStationId {
        let local_id = SegmentLocalStationId(self.is_awake.len() as u32);

        let regular_drones = config.regular_drones.drone_count;
        let warp_drones = config.warp_drones.drone_count;
        let slot_count = config.slots.len();

        self.is_awake.push(true); // Start awake
        self.wake_at_tick.push(None);
        self.available_regular_drones.push(regular_drones);
        self.in_flight_regular_drones.push(0);
        self.available_warp_drones.push(warp_drones);
        self.in_flight_warp_drones.push(0);
        self.slot_states.add_station(slot_count);
        self.coordinates.push(coordinates);
        self.network_ids.push(network_id);
        self.power_consumer_ids.push(power_consumer_id);
        self.configs.push(config);
        self.global_ids.push(GlobalStationId {
            segment_id,
            local_id,
        });

        local_id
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
    #[inline]
    pub fn wake_at_tick(&self, id: SegmentLocalStationId) -> Option<Ticks> {
        self.wake_at_tick.get(id.0 as usize).copied().flatten()
    }

    /// Schedules a timed wake for a station.
    #[inline]
    pub fn schedule_wake(&mut self, id: SegmentLocalStationId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.0 as usize) {
            *slot = Some(tick);
        }
    }

    /// Returns the number of available regular drones.
    /// For backwards compatibility, defaults to regular drones.
    #[inline]
    pub fn available_drones(&self, id: SegmentLocalStationId) -> u16 {
        self.available_regular_drones
            .get(id.0 as usize)
            .copied()
            .unwrap_or(0)
    }

    /// Returns the number of available drones for a specific transport mode.
    #[inline]
    pub fn available_drones_for_mode(&self, id: SegmentLocalStationId, mode: TransportMode) -> u16 {
        let idx = id.0 as usize;
        match mode {
            TransportMode::Regular => self.available_regular_drones.get(idx).copied().unwrap_or(0),
            TransportMode::Warp => self.available_warp_drones.get(idx).copied().unwrap_or(0),
        }
    }

    /// Dispatches a regular drone (decrements available, increments in-flight).
    /// Returns true if successful. For backwards compatibility.
    #[inline]
    pub fn dispatch_drone(&mut self, id: SegmentLocalStationId) -> bool {
        self.dispatch_drone_for_mode(id, TransportMode::Regular)
    }

    /// Dispatches a drone for a specific transport mode.
    #[inline]
    pub fn dispatch_drone_for_mode(
        &mut self,
        id: SegmentLocalStationId,
        mode: TransportMode,
    ) -> bool {
        let idx = id.0 as usize;
        let (available, in_flight) = match mode {
            TransportMode::Regular => (
                &mut self.available_regular_drones,
                &mut self.in_flight_regular_drones,
            ),
            TransportMode::Warp => (
                &mut self.available_warp_drones,
                &mut self.in_flight_warp_drones,
            ),
        };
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

    /// Returns a regular drone to the station (increments available, decrements in-flight).
    /// For backwards compatibility.
    #[inline]
    pub fn return_drone(&mut self, id: SegmentLocalStationId) {
        self.return_drone_for_mode(id, TransportMode::Regular);
    }

    /// Returns a drone for a specific transport mode.
    #[inline]
    pub fn return_drone_for_mode(&mut self, id: SegmentLocalStationId, mode: TransportMode) {
        let idx = id.0 as usize;
        let (available, in_flight) = match mode {
            TransportMode::Regular => (
                &mut self.available_regular_drones,
                &mut self.in_flight_regular_drones,
            ),
            TransportMode::Warp => (
                &mut self.available_warp_drones,
                &mut self.in_flight_warp_drones,
            ),
        };
        if idx >= available.len() {
            return;
        }
        available[idx] += 1;
        in_flight[idx] = in_flight[idx].saturating_sub(1);
    }

    /// Returns whether any drone is available (regular or warp).
    pub fn has_any_drone(&self, id: SegmentLocalStationId) -> bool {
        self.available_drones_for_mode(id, TransportMode::Regular) > 0
            || self.available_drones_for_mode(id, TransportMode::Warp) > 0
    }

    /// Returns the coordinates of a station.
    #[inline]
    pub fn coordinates(&self, id: SegmentLocalStationId) -> Coordinates {
        self.coordinates
            .get(id.0 as usize)
            .copied()
            .unwrap_or_default()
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
    pub fn global_id(&self, id: SegmentLocalStationId) -> Option<GlobalStationId> {
        self.global_ids.get(id.0 as usize).copied()
    }

    /// Returns a reference to the station config.
    pub fn config(&self, id: SegmentLocalStationId) -> Option<&StationConfig> {
        self.configs.get(id.0 as usize)
    }

    /// Returns slot state as a constructed `StationSlotState` struct.
    /// This is a copy, not a reference - use individual field accessors for mutations.
    pub fn slot_state(
        &self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
    ) -> Option<StationSlotState> {
        self.slot_states
            .get_slot_state(station_id.0 as usize, slot_id.0)
    }

    /// Returns the flat index for direct slot state access, or None if invalid.
    /// Use this for single bounds check before multiple field accesses.
    #[inline]
    pub fn slot_flat_idx(
        &self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
    ) -> Option<usize> {
        self.slot_states
            .try_flat_idx(station_id.0 as usize, slot_id.0)
    }

    /// Returns items available to supply for a slot.
    #[inline]
    pub fn slot_available_to_supply(
        &self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
    ) -> Option<u32> {
        self.slot_states
            .available_to_supply(station_id.0 as usize, slot_id.0)
    }

    /// Returns space available to receive for a slot.
    #[inline]
    pub fn slot_available_to_receive(
        &self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        capacity: u32,
    ) -> Option<u32> {
        self.slot_states
            .available_to_receive(station_id.0 as usize, slot_id.0, capacity)
    }

    /// Returns space needed for a slot.
    #[inline]
    pub fn slot_space_needed(
        &self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        capacity: u32,
    ) -> Option<u32> {
        self.slot_states
            .space_needed(station_id.0 as usize, slot_id.0, capacity)
    }

    /// Reserves items for an outbound flight.
    #[inline]
    pub fn slot_reserve_outgoing(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        self.slot_states
            .reserve_outgoing(station_id.0 as usize, slot_id.0, quantity);
    }

    /// Reserves space for an inbound flight.
    #[inline]
    pub fn slot_reserve_incoming(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        self.slot_states
            .reserve_incoming(station_id.0 as usize, slot_id.0, quantity);
    }

    /// Clears incoming reservation (after drone delivers).
    #[inline]
    pub fn slot_clear_incoming_reservation(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        self.slot_states
            .clear_incoming_reservation(station_id.0 as usize, slot_id.0, quantity);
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
            .get_mut(slot_id.0)?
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
            .get_mut(slot_id.0)?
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
            let (from_slot_idx, to_slot_idx) = (from_slot.0, to_slot.0);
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
                    .and_then(|c| c.slots.get_mut(from_slot.0))
                    .and_then(|s| s.output_connection.as_mut());
                let input = right
                    .first_mut()
                    .and_then(|c| c.slots.get_mut(to_slot.0))
                    .and_then(|s| s.input_connection.as_mut());
                (output, input)
            } else {
                let (left, right) = self.configs.split_at_mut(from_idx);
                let input = left
                    .get_mut(to_idx)
                    .and_then(|c| c.slots.get_mut(to_slot.0))
                    .and_then(|s| s.input_connection.as_mut());
                let output = right
                    .first_mut()
                    .and_then(|c| c.slots.get_mut(from_slot.0))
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
        quantity: u32,
    ) {
        self.slot_states
            .add_items(station_id.0 as usize, slot_id.0, quantity);
    }

    /// Removes items from a station slot (for pickup by drones).
    /// Also clears the corresponding outgoing reservation.
    pub fn remove_items(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        self.slot_states
            .remove_items(station_id.0 as usize, slot_id.0, quantity);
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

    /// Calculates energy cost for a given distance (regular drones).
    pub fn energy_for_distance(&self, station_id: SegmentLocalStationId, distance: f32) -> Energy {
        let config = match self.config(station_id) {
            Some(c) => c,
            None => return 0,
        };
        (distance * config.regular_drones.energy_per_distance as f32) as Energy
    }

    /// Calculates energy cost for a specific transport mode.
    pub fn energy_for_distance_for_mode(
        &self,
        station_id: SegmentLocalStationId,
        distance: f32,
        mode: TransportMode,
    ) -> Energy {
        let config = match self.config(station_id) {
            Some(c) => c,
            None => return 0,
        };
        match mode {
            TransportMode::Regular => {
                (distance * config.regular_drones.energy_per_distance as f32) as Energy
            }
            TransportMode::Warp => config.warp_energy_cost, // fixed cost regardless of distance
        }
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
    ) -> Vec<(StationSlotId, ItemType, u32)> {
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
                result.push((StationSlotId(i), item_type, available_space));
            }
        }
        result
    }

    /// Returns supply slots with available items.
    /// Skips unconfigured slots.
    pub fn supply_slots(
        &self,
        station_id: SegmentLocalStationId,
    ) -> Vec<(StationSlotId, ItemType, u32)> {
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
                result.push((StationSlotId(i), item_type, available));
            }
        }
        result
    }
}
