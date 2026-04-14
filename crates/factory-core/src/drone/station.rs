//! Logistics station types and SoA storage.
//!
//! Stations are world-level entities that store items and coordinate drone delivery.
//! Each station has multiple storage slots, each locked to a specific item type.

use super::DroneError;
use super::config::{StationConfig, StationSlotConfig};
use crate::logistics::buffer::ConnectionBufferArrays;
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::utils::soa_macros::impl_tombstoned_arrays;
use factory_types::{
    CompactEnergy, CompactPower, ConnectionBufferId, Coordinates, DroneNetworkId, ItemType,
    PowerConsumerId, SegmentId, StationId, StationRef, StationSlotId, TICK_NEVER, Ticks,
    TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;

// =============================================================================
// Station Query Types
// =============================================================================

/// Observed state of a station for query APIs.
#[derive(Debug, Clone)]
pub struct StationInfo {
    /// Station configuration.
    pub config: StationConfig,
    /// Station coordinates.
    pub coordinates: Coordinates,
    /// Drone network ID.
    pub network_id: DroneNetworkId,
    /// Current energy buffer level (Joules).
    pub energy_level: CompactEnergy,
    /// Energy buffer capacity (Joules).
    pub energy_capacity: CompactEnergy,
    /// Energy charge rate (J/tick at 100% satisfaction).
    pub energy_charge_rate: CompactPower,
    /// Per-slot state.
    pub slots: Vec<StationSlotInfo>,
    /// Available local drones.
    pub available_local_drones: u16,
    /// In-flight local drones.
    pub in_flight_local_drones: u16,
    /// Available global drones.
    pub available_global_drones: u16,
    /// In-flight global drones.
    pub in_flight_global_drones: u16,
}

/// Observed state of a single station slot.
#[derive(Debug, Clone)]
pub struct StationSlotInfo {
    /// Slot configuration (item type, mode, capacity, min batch).
    pub config: StationSlotConfig,
    /// Current item count in this slot.
    pub item_count: u16,
    /// Items reserved for outgoing drone trips.
    pub reserved_outgoing: u16,
    /// Space reserved for incoming drone trips.
    pub reserved_incoming: u16,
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
#[derive(Debug, Default, PartialEq, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SlotStateArrays {
    /// Starting flat index for each station's slots.
    /// `station_base_offsets[station_id]` gives the first slot's index.
    station_base_offsets: Vec<usize>,

    /// Flat SoA arrays (indexed by `station_base_offsets[station] + slot`).
    item_counts: Vec<u16>,
    reserved_outgoing: Vec<u16>,
    reserved_incoming: Vec<u16>,

    /// Transition flag: slot went from empty to non-empty since last check.
    became_non_empty: Vec<bool>,
    /// Transition flag: slot went from full to non-full since last check.
    became_non_full: Vec<bool>,

    // === TOPOLOGY (rebuilt when edges change, indexed by flat_idx) ===
    /// Input buffer IDs for each slot (buffers that belts write into).
    slot_input_buffer_ids: Vec<Vec<ConnectionBufferId>>,
    /// Output buffer IDs for each slot (buffers that belts read from).
    slot_output_buffer_ids: Vec<Vec<ConnectionBufferId>>,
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
        self.became_non_empty
            .extend(std::iter::repeat_n(false, slot_count));
        self.became_non_full
            .extend(std::iter::repeat_n(false, slot_count));
        self.slot_input_buffer_ids
            .extend(std::iter::repeat_n(Vec::new(), slot_count));
        self.slot_output_buffer_ids
            .extend(std::iter::repeat_n(Vec::new(), slot_count));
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
        let committed = self.item_counts[idx].saturating_add(self.reserved_incoming[idx]);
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
        let committed = self.item_counts[flat_idx].saturating_add(self.reserved_incoming[flat_idx]);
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

    /// Removes items from a slot (item count only, does not touch reservations).
    #[inline]
    pub fn remove_items(&mut self, station_idx: usize, slot_idx: usize, quantity: u16) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] = self.item_counts[idx].saturating_sub(quantity);
        }
    }

    /// Removes items from a slot and clears the corresponding outgoing reservation.
    /// Used for drone pickup (reservation is fulfilled when items depart).
    #[inline]
    pub fn remove_items_with_reservation(
        &mut self,
        station_idx: usize,
        slot_idx: usize,
        quantity: u16,
    ) {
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

    /// Removes items at a pre-validated flat index (item count only, no reservation clearing).
    #[inline]
    pub fn remove_items_at(&mut self, flat_idx: usize, quantity: u16) {
        self.item_counts[flat_idx] = self.item_counts[flat_idx].saturating_sub(quantity);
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

    /// Clears all state for a slot (counts, reservations, and transition flags).
    #[inline]
    pub fn clear_slot(&mut self, station_idx: usize, slot_idx: usize) {
        if let Some(idx) = self.try_flat_idx(station_idx, slot_idx) {
            self.item_counts[idx] = 0;
            self.reserved_outgoing[idx] = 0;
            self.reserved_incoming[idx] = 0;
            self.became_non_empty[idx] = false;
            self.became_non_full[idx] = false;
        }
    }

    // -------------------------------------------------------------------------
    // Transition Flags
    // -------------------------------------------------------------------------

    /// Marks that a slot transitioned from empty to non-empty.
    #[inline]
    pub fn set_became_non_empty(&mut self, flat_idx: usize) {
        self.became_non_empty[flat_idx] = true;
    }

    /// Marks that a slot transitioned from full to non-full.
    #[inline]
    pub fn set_became_non_full(&mut self, flat_idx: usize) {
        self.became_non_full[flat_idx] = true;
    }

    /// Checks and clears transition flags for a slot.
    /// Returns `(became_non_empty, became_non_full)`, or `None` if out of bounds.
    #[inline]
    pub fn check_and_clear_transitions(
        &mut self,
        station_idx: usize,
        slot_idx: usize,
    ) -> Option<(bool, bool)> {
        let idx = self.try_flat_idx(station_idx, slot_idx)?;
        let non_empty = self.became_non_empty[idx];
        let non_full = self.became_non_full[idx];
        self.became_non_empty[idx] = false;
        self.became_non_full[idx] = false;
        Some((non_empty, non_full))
    }

    // -------------------------------------------------------------------------
    // Buffer Topology
    // -------------------------------------------------------------------------

    /// Clears all buffer topology entries (called before rebuilding from graph edges).
    pub fn clear_buffer_topology(&mut self) {
        for v in &mut self.slot_input_buffer_ids {
            v.clear();
        }
        for v in &mut self.slot_output_buffer_ids {
            v.clear();
        }
    }

    /// Registers an input buffer ID for a slot at the given flat index.
    #[inline]
    pub fn add_input_buffer_at(&mut self, flat_idx: usize, buf_id: ConnectionBufferId) {
        self.slot_input_buffer_ids[flat_idx].push(buf_id);
    }

    /// Registers an output buffer ID for a slot at the given flat index.
    #[inline]
    pub fn add_output_buffer_at(&mut self, flat_idx: usize, buf_id: ConnectionBufferId) {
        self.slot_output_buffer_ids[flat_idx].push(buf_id);
    }

    /// Returns the input buffer IDs for a slot at the given flat index.
    #[inline]
    pub fn input_buffer_ids_at(&self, flat_idx: usize) -> &[ConnectionBufferId] {
        &self.slot_input_buffer_ids[flat_idx]
    }

    /// Returns the output buffer IDs for a slot at the given flat index.
    #[inline]
    pub fn output_buffer_ids_at(&self, flat_idx: usize) -> &[ConnectionBufferId] {
        &self.slot_output_buffer_ids[flat_idx]
    }

    // -------------------------------------------------------------------------
    // Sanity Checking
    // -------------------------------------------------------------------------

    /// Validates parallel array consistency and slot invariants.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        let len = self.item_counts.len();
        debug_assert_eq!(
            self.reserved_outgoing.len(),
            len,
            "reserved_outgoing length mismatch"
        );
        debug_assert_eq!(
            self.reserved_incoming.len(),
            len,
            "reserved_incoming length mismatch"
        );
        debug_assert_eq!(
            self.became_non_empty.len(),
            len,
            "became_non_empty length mismatch"
        );
        debug_assert_eq!(
            self.became_non_full.len(),
            len,
            "became_non_full length mismatch"
        );
        debug_assert_eq!(
            self.slot_input_buffer_ids.len(),
            len,
            "slot_input_buffer_ids length mismatch"
        );
        debug_assert_eq!(
            self.slot_output_buffer_ids.len(),
            len,
            "slot_output_buffer_ids length mismatch"
        );

        // station_base_offsets must be monotonically non-decreasing and in bounds
        for i in 0..self.station_base_offsets.len() {
            let base = self.station_base_offsets[i];
            debug_assert!(
                base <= len,
                "station_base_offsets[{i}] = {base} out of bounds (len={len})"
            );
            if i > 0 {
                debug_assert!(
                    base >= self.station_base_offsets[i - 1],
                    "station_base_offsets not monotonically non-decreasing at index {i}"
                );
            }
        }

        // Per-slot invariants
        for i in 0..len {
            debug_assert!(
                self.reserved_outgoing[i] <= self.item_counts[i],
                "slot {i}: reserved_outgoing ({}) > item_counts ({})",
                self.reserved_outgoing[i],
                self.item_counts[i]
            );
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self) {}
}

// =============================================================================
// StationSlotOps Trait
// =============================================================================

/// Trait for station types that provide slot operations.
///
/// This trait abstracts common slot operation methods for station array types.
/// Implementors provide their station ID type and access to `SlotStateArrays`,
/// getting all slot query and mutation methods as defaults.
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
    /// The station ID type (StationId or StationId).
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
            .try_flat_idx(self.station_idx(station_id), slot_id.idx())
    }

    /// Returns items available to supply for a slot.
    #[inline]
    fn slot_available_to_supply(
        &self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
    ) -> Option<u16> {
        self.slot_states()
            .available_to_supply(self.station_idx(station_id), slot_id.idx())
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
            slot_id.idx(),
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
            .space_needed(self.station_idx(station_id), slot_id.idx(), capacity)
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
            .reserve_outgoing(idx, slot_id.idx(), quantity);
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
            .reserve_incoming(idx, slot_id.idx(), quantity);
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
            .clear_incoming_reservation(idx, slot_id.idx(), quantity);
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
            .add_items(idx, slot_id.idx(), quantity);
    }

    /// Removes items from a station slot and clears outgoing reservation.
    /// Used for drone pickup (reservation is fulfilled when items depart).
    #[inline]
    fn slot_remove_items(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        let idx = self.station_idx(station_id);
        self.slot_states_mut()
            .remove_items_with_reservation(idx, slot_id.idx(), quantity);
    }
}

// =============================================================================
// Segment-Local Station Arrays (for parallel drone logistics)
// =============================================================================

/// Bespoke tombstoned SoA for segment-local stations: narrow `u16`
/// `StationId` keys with a `PackedBitmap` liveness bitmap and parallel `Vec`
/// columns for per-tick drone scheduling.
/// Indexed by `StationId` (dense u16 indices within this segment).
///
/// Stations are OWNED by segments in the parallel architecture.
/// This enables each segment to process its stations without shared mutable state.
///
/// ## Slot lifecycle invariants
///
/// `StationId` is a narrow `u16` slot index (post-#83 Part B); the per-slot
/// `generations: Vec<u16>` sidecar lives inside this struct and is consulted
/// only at wire ingress via `World::validate_station_ref` +
/// `ValidatedStationRef`. Internal `is_valid` checks are pure liveness.
///
/// The hand-rolled `add` and `remove_station` are the only sanctioned
/// slot-lifecycle mutators and must honor the atomicity contract documented
/// in `crates/factory-core/src/utils/soa_lifecycle.rs`. `WakeableArrays` is
/// not impl'd here, so the semantic `wake_at_tick` field tracks scheduled
/// station wakes independent of slot liveness.
#[derive(Debug, Default, PartialEq, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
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

    // === TOMBSTONE STATE ===
    /// Bitmap tracking live (non-tombstoned) slots.
    is_alive: PackedBitmap,
    /// Per-slot generation counters for stale ID detection (wire ABA defense).
    generations: Vec<u16>,
    /// Min-first set of reusable slot indices.
    free_list: BTreeSet<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
}

impl_tombstoned_arrays!(
    SegmentStationArrays,
    StationId,
    narrow,
    u16,
    compact = unsupported
);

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
    ///
    /// Always appends a new slot. The tombstone `free_list` is populated by
    /// `remove_station` for future wire-ABA defense, but `add` does not
    /// consume from it yet: `SlotStateArrays` uses a flat per-station
    /// base-offset layout that would require rewriting downstream offsets on
    /// in-place reuse. Until that refactor lands, live ids stay monotonic and
    /// the sidecar exercises the `NotFound` path only. TODO(#83B): enable
    /// free-list reuse here once `SlotStateArrays::reset_station` exists.
    pub fn add(
        &mut self,
        segment: SegmentId,
        config: StationConfig,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
        power_consumer_id: PowerConsumerId,
    ) -> StationId {
        let local_drones = config.local_drones.drone_count;
        let global_drones = config.global_drones.drone_count;
        let slot_count = config.slots.len();

        let idx = self.is_awake.len();
        let local = StationId::new(idx as u16);
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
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

    /// Tombstones a station slot.
    ///
    /// Returns `true` if the slot was alive and has been marked dead. The
    /// slot's flat `SlotStateArrays` rows remain in place; `add` does not
    /// currently reuse free-list slots (see `add` docs). Callers are
    /// responsible for any cross-container cleanup (e.g., unlinking flights
    /// targeting this station) *before* invoking this.
    #[cfg_attr(not(test), allow(dead_code))] // TODO(#86)
    pub fn remove_station(&mut self, id: StationId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        // Clear semantic wake state so a tombstoned slot can't be iterated
        // as "awake" by awake_stations.
        self.is_awake[idx] = false;
        self.wake_at_tick[idx] = TICK_NEVER;
        // Drop the `StationSlotConfig` Vec per the heap-clearing contract
        // in `soa_lifecycle.rs` — it's the largest heap owner in the cold
        // `configs` column. `slot_states` rows stay in place until
        // TODO(#83B) adds `SlotStateArrays::reset_station`; until then
        // `add` never reuses free-list slots so the retained flat rows
        // don't accumulate across add+remove cycles.
        self.configs[idx].slots = Vec::new();
        self.mark_removed(id)
    }

    /// Returns whether a station is awake.
    #[inline]
    pub fn is_awake(&self, id: StationId) -> bool {
        self.is_awake.get(id.idx()).copied().unwrap_or(false)
    }

    /// Wakes a station and clears any pending timed wake (redundant once awake).
    #[inline]
    pub fn wake(&mut self, id: StationId) {
        if let Some(slot) = self.is_awake.get_mut(id.idx()) {
            *slot = true;
        }
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
            *slot = TICK_NEVER;
        }
    }

    /// Puts a station to sleep.
    #[inline]
    pub fn sleep(&mut self, id: StationId) {
        if let Some(slot) = self.is_awake.get_mut(id.idx()) {
            *slot = false;
        }
    }

    /// Returns the wake_at_tick for a station.
    /// Returns `TICK_NEVER` if no wake is scheduled.
    #[inline]
    pub fn wake_at_tick(&self, id: StationId) -> Ticks {
        self.wake_at_tick
            .get(id.idx())
            .copied()
            .unwrap_or(TICK_NEVER)
    }

    /// Schedules a timed wake for a station.
    ///
    /// Uses min-wins semantics: keeps the earlier of the existing and new wake tick.
    #[inline]
    pub fn schedule_wake(&mut self, id: StationId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx())
            && tick < *slot
        {
            *slot = tick;
        }
    }

    /// Clears any pending timed wake for a station.
    #[inline]
    pub fn clear_scheduled_wake(&mut self, id: StationId) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
            *slot = TICK_NEVER;
        }
    }

    /// Returns true if any demand slot has available_to_receive >= min_batch_size.
    ///
    /// Used for the sleep decision: stations with no actionable demand sleep immediately.
    /// Uses `available_to_receive` (which accounts for `reserved_incoming`) to avoid
    /// duplicate requests for slots with in-flight deliveries.
    pub fn has_actionable_demand(&self, id: StationId) -> bool {
        let Some(config) = self.configs.get(id.idx()) else {
            return false;
        };
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_demand() {
                continue;
            }
            let slot_id = StationSlotId(slot_idx as u32);
            if let Some(available) =
                self.slot_available_to_receive(id, slot_id, slot_config.capacity)
                && available >= slot_config.min_batch_size
            {
                return true;
            }
        }
        false
    }

    /// Returns true if any demand slot has 0 < available_to_receive < min_batch_size.
    ///
    /// Used to schedule timed retries: the station has some space but not enough
    /// for a full batch, so it should wake later to re-check after belts drain items.
    pub fn has_sub_threshold_demand(&self, id: StationId) -> bool {
        let Some(config) = self.configs.get(id.idx()) else {
            return false;
        };
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_demand() {
                continue;
            }
            let slot_id = StationSlotId(slot_idx as u32);
            if let Some(available) =
                self.slot_available_to_receive(id, slot_id, slot_config.capacity)
                && available > 0
                && available < slot_config.min_batch_size
            {
                return true;
            }
        }
        false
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
    pub fn available_drones(&self, id: StationId) -> u16 {
        self.available_local_drones
            .get(id.idx())
            .copied()
            .unwrap_or(0)
    }

    /// Returns the number of available drones for a specific transport mode.
    #[inline]
    pub fn available_drones_for_mode(&self, id: StationId, mode: TransportMode) -> u16 {
        let (available, _) = self.drone_arrays_for_mode(mode);
        available.get(id.idx()).copied().unwrap_or(0)
    }

    /// Returns the number of in-flight drones for a specific transport mode.
    #[inline]
    pub fn in_flight_drones_for_mode(&self, id: StationId, mode: TransportMode) -> u16 {
        let (_, in_flight) = self.drone_arrays_for_mode(mode);
        in_flight.get(id.idx()).copied().unwrap_or(0)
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
        id: StationId,
        mode: TransportMode,
        new_count: u16,
    ) -> Result<u16, DroneError> {
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        let idx = id.idx();
        let avail = available.get(idx).copied().unwrap_or(0);
        let flying = in_flight.get(idx).copied().unwrap_or(0);
        let old_total = avail + flying;
        if new_count < flying {
            return Err(DroneError::InFlightDronesExceedCount {
                in_flight: flying,
                requested: new_count,
            });
        }
        available[idx] = new_count - flying;
        Ok(old_total)
    }

    /// Dispatches a local drone (decrements available, increments in-flight).
    /// Returns true if successful. For backwards compatibility.
    #[inline]
    pub fn dispatch_drone(&mut self, id: StationId) -> bool {
        self.dispatch_drone_for_mode(id, TransportMode::Local)
    }

    /// Dispatches a drone for a specific transport mode.
    #[inline]
    pub fn dispatch_drone_for_mode(&mut self, id: StationId, mode: TransportMode) -> bool {
        let idx = id.idx();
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
    pub fn return_drone(&mut self, id: StationId) {
        self.return_drone_for_mode(id, TransportMode::Local);
    }

    /// Returns a drone for a specific transport mode.
    #[inline]
    pub fn return_drone_for_mode(&mut self, id: StationId, mode: TransportMode) {
        let idx = id.idx();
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

    /// Returns the coordinates of a station.
    #[inline]
    pub fn coordinates(&self, id: StationId) -> Coordinates {
        self.coordinates.get(id.idx()).copied().unwrap_or_default()
    }

    /// Sets the coordinates for a station.
    #[inline]
    pub fn set_coordinates(&mut self, id: StationId, coords: Coordinates) {
        if let Some(c) = self.coordinates.get_mut(id.idx()) {
            *c = coords;
        }
    }

    /// Returns the drone network ID for a station.
    #[inline]
    pub fn network_id(&self, id: StationId) -> DroneNetworkId {
        self.network_ids.get(id.idx()).copied().unwrap_or_default()
    }

    /// Returns the power consumer ID for a station.
    #[inline]
    pub fn power_consumer_id(&self, id: StationId) -> PowerConsumerId {
        self.power_consumer_ids
            .get(id.idx())
            .copied()
            .unwrap_or(PowerConsumerId::new(0))
    }

    /// Returns the global station ID.
    #[inline]
    pub fn global_id(&self, id: StationId) -> Option<StationRef> {
        self.global_ids.get(id.idx()).copied()
    }

    /// Returns a reference to the station config.
    pub fn config(&self, id: StationId) -> Option<&StationConfig> {
        self.configs.get(id.idx())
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

    /// Adds items to a station slot.
    /// Sets the `became_non_empty` transition flag if the slot was empty.
    pub fn add_items(&mut self, station_id: StationId, slot_id: StationSlotId, quantity: u16) {
        let si = station_id.idx();
        let sl = slot_id.idx();
        if let Some(flat_idx) = self.slot_states.try_flat_idx(si, sl) {
            let was_empty = self.slot_states.item_count_at(flat_idx) == 0;
            self.slot_states.add_items(si, sl, quantity);
            if was_empty && quantity > 0 {
                self.slot_states.set_became_non_empty(flat_idx);
            }
        }
    }

    /// Removes items from a station slot (for pickup by drones).
    /// Also clears the corresponding outgoing reservation.
    /// Sets the `became_non_full` transition flag if the slot was at capacity.
    pub fn remove_items(&mut self, station_id: StationId, slot_id: StationSlotId, quantity: u16) {
        let si = station_id.idx();
        let sl = slot_id.idx();
        if let Some(flat_idx) = self.slot_states.try_flat_idx(si, sl) {
            let capacity = self
                .configs
                .get(si)
                .and_then(|c| c.slots.get(sl))
                .map_or(0, |s| s.capacity);
            let was_full = self.slot_states.item_count_at(flat_idx) >= capacity;
            self.slot_states
                .remove_items_with_reservation(si, sl, quantity);
            if was_full && self.slot_states.item_count_at(flat_idx) < capacity {
                self.slot_states.set_became_non_full(flat_idx);
            }
        }
    }

    /// Calculates the distance to a target coordinate.
    ///
    /// Returns `None` if the station and target are in different dimensions.
    pub fn distance_to(&self, station_id: StationId, target: Coordinates) -> Option<f32> {
        self.coordinates(station_id).distance_to(&target)
    }

    /// Returns an iterator over all awake station IDs.
    ///
    /// Skips tombstoned slots (bitmap-accelerated via `is_alive`) and filters
    /// to `is_awake = true`. Tombstoned slots have `is_awake` cleared by
    /// `remove_station`, but the bitmap check is the authoritative liveness
    /// gate and matches the iteration pattern used by other tombstoned SoAs.
    pub fn awake_stations(&self) -> impl Iterator<Item = StationId> + '_ {
        self.is_alive
            .iter_set_bits()
            .filter(|&idx| self.is_awake[idx])
            .map(|idx| StationId::new(idx as u16))
    }

    /// Returns demand slots that need items (have space and are in demand mode).
    /// Skips unconfigured slots.
    pub fn demand_slots_needing(
        &self,
        station_id: StationId,
    ) -> Vec<(StationSlotId, ItemType, u16)> {
        let idx = station_id.idx();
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
    pub fn supply_slots(&self, station_id: StationId) -> Vec<(StationSlotId, ItemType, u16)> {
        let idx = station_id.idx();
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

    // -------------------------------------------------------------------------
    // Buffer Topology
    // -------------------------------------------------------------------------

    /// Clears precomputed buffer topology (called before rebuilding).
    pub fn clear_buffer_topology(&mut self) {
        self.slot_states.clear_buffer_topology();
    }

    /// Registers an input buffer ID for a station slot.
    pub fn add_slot_input_buffer(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        buf_id: ConnectionBufferId,
    ) {
        if let Some(flat_idx) = self
            .slot_states
            .try_flat_idx(station_id.idx(), slot_id.idx())
        {
            self.slot_states.add_input_buffer_at(flat_idx, buf_id);
        }
    }

    /// Registers an output buffer ID for a station slot.
    pub fn add_slot_output_buffer(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        buf_id: ConnectionBufferId,
    ) {
        if let Some(flat_idx) = self
            .slot_states
            .try_flat_idx(station_id.idx(), slot_id.idx())
        {
            self.slot_states.add_output_buffer_at(flat_idx, buf_id);
        }
    }

    // -------------------------------------------------------------------------
    // Belt Buffer Transfer
    // -------------------------------------------------------------------------

    /// Drains items from input connection buffers into the station slot's item_count.
    ///
    /// For each input buffer connected to this slot, pulls items up to remaining capacity.
    /// Sets the `became_non_empty` transition flag if the slot was empty and items arrived.
    pub fn drain_input_buffers(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        capacity: u16,
        buffers: &mut ConnectionBufferArrays,
    ) {
        let flat_idx = match self
            .slot_states
            .try_flat_idx(station_id.idx(), slot_id.idx())
        {
            Some(idx) => idx,
            None => return,
        };

        for i in 0..self.slot_states.input_buffer_ids_at(flat_idx).len() {
            let current_count = self.slot_states.item_count_at(flat_idx);
            let reserved = self.slot_states.reserved_incoming_at(flat_idx);
            let space = capacity.saturating_sub(current_count.saturating_add(reserved));
            if space == 0 {
                break;
            }
            let buf_id = self.slot_states.input_buffer_ids_at(flat_idx)[i];
            if let Some(buf) = buffers.get_mut(buf_id)
                && let Some(input_buf) = buf.as_input_item_mut()
            {
                let remainder = input_buf.dec_item_count(space);
                let drained = space - remainder;
                if drained > 0 {
                    let was_empty = self.slot_states.item_count_at(flat_idx) == 0;
                    self.slot_states.add_items_at(flat_idx, drained);
                    if was_empty {
                        self.slot_states.set_became_non_empty(flat_idx);
                    }
                }
            }
        }
    }

    /// Fills output connection buffers from the station slot's item_count.
    ///
    /// For each output buffer connected to this slot, pushes items from the slot.
    /// Does NOT clear outgoing reservations (belt-driven removal, not drone pickup).
    /// Sets the `became_non_full` transition flag if the slot was at capacity and items left.
    pub fn fill_output_buffers(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        capacity: u16,
        item_type: ItemType,
        buffers: &mut ConnectionBufferArrays,
    ) {
        let flat_idx = match self
            .slot_states
            .try_flat_idx(station_id.idx(), slot_id.idx())
        {
            Some(idx) => idx,
            None => return,
        };

        for i in 0..self.slot_states.output_buffer_ids_at(flat_idx).len() {
            let current_count = self.slot_states.item_count_at(flat_idx);
            if current_count == 0 {
                break;
            }
            let buf_id = self.slot_states.output_buffer_ids_at(flat_idx)[i];
            if let Some(buf) = buffers.get_mut(buf_id)
                && let Some(output_buf) = buf.as_output_item_mut()
            {
                let remainder = output_buf.inc_item_count(item_type, current_count);
                let pushed = current_count - remainder;
                if pushed > 0 {
                    let was_full = self.slot_states.item_count_at(flat_idx) >= capacity;
                    self.slot_states.remove_items_at(flat_idx, pushed);
                    if was_full && self.slot_states.item_count_at(flat_idx) < capacity {
                        self.slot_states.set_became_non_full(flat_idx);
                    }
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Sanity Checking
    // -------------------------------------------------------------------------

    /// Validates parallel array consistency and drone bookkeeping invariants.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        let len = self.is_awake.len();
        debug_assert_eq!(self.wake_at_tick.len(), len, "wake_at_tick length mismatch");
        debug_assert_eq!(
            self.available_local_drones.len(),
            len,
            "available_local_drones length mismatch"
        );
        debug_assert_eq!(
            self.in_flight_local_drones.len(),
            len,
            "in_flight_local_drones length mismatch"
        );
        debug_assert_eq!(
            self.available_global_drones.len(),
            len,
            "available_global_drones length mismatch"
        );
        debug_assert_eq!(
            self.in_flight_global_drones.len(),
            len,
            "in_flight_global_drones length mismatch"
        );
        debug_assert_eq!(self.coordinates.len(), len, "coordinates length mismatch");
        debug_assert_eq!(self.network_ids.len(), len, "network_ids length mismatch");
        debug_assert_eq!(
            self.power_consumer_ids.len(),
            len,
            "power_consumer_ids length mismatch"
        );
        debug_assert_eq!(self.configs.len(), len, "configs length mismatch");
        debug_assert_eq!(self.global_ids.len(), len, "global_ids length mismatch");

        // Tombstone invariants: generations length, bitmap capacity, free_list.
        self.sanity_check_tombstone_invariants(len);

        // Per-station drone bookkeeping: available + in_flight == config total.
        // Only check live slots — tombstoned slots' parallel rows are stale.
        for i in self.is_alive.iter_set_bits() {
            let local_total = self.available_local_drones[i] + self.in_flight_local_drones[i];
            let config_local = self.configs[i].local_drones.drone_count;
            debug_assert_eq!(
                local_total, config_local,
                "station {i}: local drones available ({}) + in_flight ({}) != config ({})",
                self.available_local_drones[i], self.in_flight_local_drones[i], config_local
            );

            let global_total = self.available_global_drones[i] + self.in_flight_global_drones[i];
            let config_global = self.configs[i].global_drones.drone_count;
            debug_assert_eq!(
                global_total, config_global,
                "station {i}: global drones available ({}) + in_flight ({}) != config ({})",
                self.available_global_drones[i], self.in_flight_global_drones[i], config_global
            );
        }

        // Delegate to slot state sanity check
        self.slot_states.sanity_check();
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self) {}
}

// =============================================================================
// StationSlotOps Implementation for SegmentStationArrays
// =============================================================================

impl StationSlotOps for SegmentStationArrays {
    type StationId = factory_types::StationId;

    #[inline]
    fn station_idx(&self, id: Self::StationId) -> usize {
        id.idx()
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

        // Test remove_items (item count only, no reservation clearing)
        arrays.remove_items(0, 0, 15);
        assert_eq!(arrays.item_count(0, 0), Some(35));
        assert_eq!(arrays.reserved_outgoing(0, 0), Some(20)); // unchanged

        // Test remove_items_with_reservation (clears reserved_outgoing)
        arrays.remove_items_with_reservation(0, 0, 10);
        assert_eq!(arrays.item_count(0, 0), Some(25));
        assert_eq!(arrays.reserved_outgoing(0, 0), Some(10));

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

    // =========================================================================
    // SegmentStationArrays Tests
    // =========================================================================

    use super::super::config::{DroneModeConfig, StationSlotConfig};
    use factory_types::{
        Coordinates, DroneNetworkId, PowerConsumerId, SegmentId, SlotLimitConfigId, TransportMode,
    };

    /// Helper: creates a simple StationConfig with `slot_count` unconfigured slots
    /// and `local_drones` local drones.
    fn simple_config(slot_count: usize, local_drones: u16) -> StationConfig {
        let slots: Vec<StationSlotConfig> = (0..slot_count)
            .map(|_| StationSlotConfig::unconfigured(100))
            .collect();
        StationConfig::new(slots, SlotLimitConfigId(0)).with_drones(local_drones)
    }

    /// Helper: creates a StationConfig with both local and global drones.
    fn dual_mode_config(slot_count: usize, local_drones: u16, global_drones: u16) -> StationConfig {
        let slots: Vec<StationSlotConfig> = (0..slot_count)
            .map(|_| StationSlotConfig::unconfigured(100))
            .collect();
        StationConfig::new(slots, SlotLimitConfigId(0))
            .with_drones(local_drones)
            .with_global_drones(DroneModeConfig::new(global_drones))
    }

    fn test_segment_id() -> SegmentId {
        SegmentId::new(0, 0)
    }

    fn test_coords() -> Coordinates {
        Coordinates::new(10, 20)
    }

    // ---- add() initializes all fields correctly ----

    #[test]
    fn segment_station_add_initializes_wake_state() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(2, 5),
            test_coords(),
            DroneNetworkId(1),
            PowerConsumerId::new(7),
        );

        // Stations start awake with no scheduled wake.
        assert!(arrays.is_awake(id));
        assert_eq!(arrays.wake_at_tick(id), TICK_NEVER);
    }

    #[test]
    fn segment_station_add_initializes_drones() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            dual_mode_config(1, 3, 2),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            3
        );
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Global),
            2
        );
    }

    #[test]
    fn segment_station_add_initializes_coordinates_and_network() {
        let mut arrays = SegmentStationArrays::new();
        let coords = Coordinates::new(42, 99);
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 0),
            coords,
            DroneNetworkId(5),
            PowerConsumerId::new(3),
        );

        assert_eq!(arrays.coordinates(id), coords);
        assert_eq!(arrays.network_id(id), DroneNetworkId(5));
        assert_eq!(arrays.power_consumer_id(id), PowerConsumerId::new(3));
    }

    #[test]
    fn segment_station_add_initializes_slots() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(3, 0),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // Slot states should have 3 slots for this station, all zero.
        assert_eq!(arrays.slot_states().slot_count(id.idx()), 3);
        assert_eq!(arrays.slot_states().item_count(id.idx(), 0), Some(0));
        assert_eq!(arrays.slot_states().item_count(id.idx(), 1), Some(0));
        assert_eq!(arrays.slot_states().item_count(id.idx(), 2), Some(0));
    }

    #[test]
    fn segment_station_add_returns_sequential_ids() {
        let mut arrays = SegmentStationArrays::new();
        let id0 = arrays.add(
            test_segment_id(),
            simple_config(1, 0),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );
        let id1 = arrays.add(
            test_segment_id(),
            simple_config(1, 0),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert_eq!(id0.0, 0);
        assert_eq!(id1.0, 1);
        assert_eq!(arrays.len(), 2);
    }

    // ---- wake() / sleep() toggle is_awake ----

    #[test]
    fn segment_station_wake_sleep_toggle() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 0),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // Starts awake.
        assert!(arrays.is_awake(id));

        // Sleep puts it to sleep.
        arrays.sleep(id);
        assert!(!arrays.is_awake(id));

        // Wake brings it back.
        arrays.wake(id);
        assert!(arrays.is_awake(id));

        // Double-sleep is idempotent.
        arrays.sleep(id);
        arrays.sleep(id);
        assert!(!arrays.is_awake(id));

        // Double-wake is idempotent.
        arrays.wake(id);
        arrays.wake(id);
        assert!(arrays.is_awake(id));
    }

    #[test]
    fn segment_station_awake_stations_iterator() {
        let mut arrays = SegmentStationArrays::new();
        let id0 = arrays.add(
            test_segment_id(),
            simple_config(1, 0),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );
        let id1 = arrays.add(
            test_segment_id(),
            simple_config(1, 0),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );
        let _id2 = arrays.add(
            test_segment_id(),
            simple_config(1, 0),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // All start awake.
        assert_eq!(arrays.awake_stations().count(), 3);

        // Sleep station 1.
        arrays.sleep(id1);
        let awake: Vec<_> = arrays.awake_stations().collect();
        assert_eq!(awake.len(), 2);
        assert!(awake.contains(&id0));
        assert!(!awake.contains(&id1));
    }

    // ---- schedule_wake() sets wake_at_tick ----

    #[test]
    fn segment_station_schedule_wake() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 0),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert_eq!(arrays.wake_at_tick(id), TICK_NEVER);

        arrays.schedule_wake(id, 100);
        assert_eq!(arrays.wake_at_tick(id), 100);

        // Min-wins: earlier tick replaces later tick.
        arrays.schedule_wake(id, 42);
        assert_eq!(arrays.wake_at_tick(id), 42);

        // Min-wins: later tick does NOT replace earlier tick.
        arrays.schedule_wake(id, 200);
        assert_eq!(arrays.wake_at_tick(id), 42);

        // Use clear_scheduled_wake() for explicit reset.
        arrays.clear_scheduled_wake(id);
        assert_eq!(arrays.wake_at_tick(id), TICK_NEVER);
    }

    // ---- dispatch_drone_for_mode / return_drone_for_mode symmetry ----

    #[test]
    fn segment_station_dispatch_return_local_symmetry() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 3),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // Start with 3 local drones available.
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            3
        );

        // Dispatch one.
        assert!(arrays.dispatch_drone_for_mode(id, TransportMode::Local));
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            2
        );

        // Dispatch another.
        assert!(arrays.dispatch_drone_for_mode(id, TransportMode::Local));
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            1
        );

        // Return one.
        arrays.return_drone_for_mode(id, TransportMode::Local);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            2
        );

        // Return remaining.
        arrays.return_drone_for_mode(id, TransportMode::Local);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            3
        );
    }

    #[test]
    fn segment_station_dispatch_return_global_symmetry() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            dual_mode_config(1, 0, 2),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Global),
            2
        );

        // Dispatch both global drones.
        assert!(arrays.dispatch_drone_for_mode(id, TransportMode::Global));
        assert!(arrays.dispatch_drone_for_mode(id, TransportMode::Global));
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Global),
            0
        );

        // Cannot dispatch more.
        assert!(!arrays.dispatch_drone_for_mode(id, TransportMode::Global));

        // Return them.
        arrays.return_drone_for_mode(id, TransportMode::Global);
        arrays.return_drone_for_mode(id, TransportMode::Global);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Global),
            2
        );
    }

    #[test]
    fn segment_station_dispatch_fails_when_no_drones() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 0), // zero drones
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert!(!arrays.dispatch_drone_for_mode(id, TransportMode::Local));
        assert!(!arrays.dispatch_drone_for_mode(id, TransportMode::Global));
    }

    #[test]
    fn segment_station_dispatch_local_does_not_affect_global() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            dual_mode_config(1, 2, 3),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // Dispatch local drone.
        arrays.dispatch_drone_for_mode(id, TransportMode::Local);

        // Global count is untouched.
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Global),
            3
        );
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            1
        );
    }

    // ---- Bug fix: return_drone_for_mode does NOT fabricate drones when in_flight == 0 ----

    #[test]
    fn segment_station_return_drone_no_fabrication_local() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 2),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // No drones in flight. Returning should be a no-op.
        arrays.return_drone_for_mode(id, TransportMode::Local);

        // Available count must NOT increase beyond the original 2.
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            2
        );
    }

    #[test]
    fn segment_station_return_drone_no_fabrication_global() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            dual_mode_config(1, 0, 3),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // No global drones in flight. Returning should be a no-op.
        arrays.return_drone_for_mode(id, TransportMode::Global);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Global),
            3
        );
    }

    #[test]
    fn segment_station_return_drone_no_fabrication_after_full_return() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 1),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // Dispatch and return the single drone.
        assert!(arrays.dispatch_drone_for_mode(id, TransportMode::Local));
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            0
        );

        arrays.return_drone_for_mode(id, TransportMode::Local);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            1
        );

        // Extra return should NOT fabricate a drone.
        arrays.return_drone_for_mode(id, TransportMode::Local);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            1
        );
    }

    // ---- set_drone_count() updates correctly ----

    #[test]
    fn segment_station_set_drone_count_increases() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 2),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        let old = arrays.set_drone_count(id, TransportMode::Local, 5).unwrap();
        assert_eq!(old, 2);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            5
        );
    }

    #[test]
    fn segment_station_set_drone_count_decreases() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 5),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        let old = arrays.set_drone_count(id, TransportMode::Local, 2).unwrap();
        assert_eq!(old, 5);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            2
        );
    }

    #[test]
    fn segment_station_set_drone_count_with_in_flight() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 4),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // Dispatch 2 drones.
        arrays.dispatch_drone_for_mode(id, TransportMode::Local);
        arrays.dispatch_drone_for_mode(id, TransportMode::Local);
        // Available: 2, in-flight: 2, total: 4

        // Increase total to 6: available should become 4 (6 - 2 in flight).
        let old = arrays.set_drone_count(id, TransportMode::Local, 6).unwrap();
        assert_eq!(old, 4);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Local),
            4
        );
    }

    #[test]
    fn segment_station_set_drone_count_global_mode() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            dual_mode_config(1, 0, 3),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        let old = arrays
            .set_drone_count(id, TransportMode::Global, 10)
            .unwrap();
        assert_eq!(old, 3);
        assert_eq!(
            arrays.available_drones_for_mode(id, TransportMode::Global),
            10
        );
    }

    #[test]
    fn segment_station_set_drone_count_below_in_flight_returns_err() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 3),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        // Dispatch 2 drones.
        arrays.dispatch_drone_for_mode(id, TransportMode::Local);
        arrays.dispatch_drone_for_mode(id, TransportMode::Local);

        // Setting count to 1 should error since 2 are in flight.
        let result = arrays.set_drone_count(id, TransportMode::Local, 1);
        assert_eq!(
            result,
            Err(super::DroneError::InFlightDronesExceedCount {
                in_flight: 2,
                requested: 1,
            })
        );
    }

    // ---- has_any_drone() checks both local and global ----

    #[test]
    fn segment_station_has_any_drone_local_only() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 2), // 2 local, 0 global
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert!(arrays.has_any_drone(id));
    }

    #[test]
    fn segment_station_has_any_drone_global_only() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            dual_mode_config(1, 0, 3), // 0 local, 3 global
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert!(arrays.has_any_drone(id));
    }

    #[test]
    fn segment_station_has_any_drone_both() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            dual_mode_config(1, 2, 3),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert!(arrays.has_any_drone(id));
    }

    #[test]
    fn segment_station_has_any_drone_none() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            simple_config(1, 0), // 0 local, 0 global
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert!(!arrays.has_any_drone(id));
    }

    #[test]
    fn segment_station_has_any_drone_after_all_dispatched() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(
            test_segment_id(),
            dual_mode_config(1, 1, 1),
            test_coords(),
            DroneNetworkId(0),
            PowerConsumerId::new(0),
        );

        assert!(arrays.has_any_drone(id));

        // Dispatch both drones.
        arrays.dispatch_drone_for_mode(id, TransportMode::Local);
        arrays.dispatch_drone_for_mode(id, TransportMode::Global);

        // No drones available.
        assert!(!arrays.has_any_drone(id));

        // Return one global drone: has_any_drone should be true again.
        arrays.return_drone_for_mode(id, TransportMode::Global);
        assert!(arrays.has_any_drone(id));
    }
}
