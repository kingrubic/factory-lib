//! Logistics station types and SoA storage.
//!
//! Stations are universe-level entities that store items and coordinate drone delivery.
//! Each station has multiple storage slots, each locked to a specific item type.

use super::DroneError;
use super::config::{SlotMode, StationConfig, StationSlotConfig};
use crate::logistics::buffer::ConnectionBufferArrays;
use crate::logistics::config::SlotLimitConfig;
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::utils::soa_macros::impl_tombstoned_arrays;
use factory_spatial_types::GlobalPosition;
use factory_types::{
    CompactEnergy, CompactPower, ConnectionBufferId, DroneNetworkId, ItemType, PowerConsumerId,
    SegmentId, SlotLimitConfigId, StationId, StationRef, StationSlotId, TICK_NEVER, Ticks,
    TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;

// =============================================================================
// Station Query Types
// =============================================================================

/// Observed state of a station for query APIs.
#[derive(Debug, Clone, Default)]
pub struct StationInfo {
    /// Station configuration.
    pub config: StationConfig,
    /// Station coordinates.
    pub coordinates: GlobalPosition,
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
// StationSlots - Per-Station SoA Storage for Slot State
// =============================================================================

/// Per-station SoA storage for slot state. One `StationSlots` instance lives
/// per live station in `SegmentStationArrays::slot_states`, indexed by
/// `StationId`. Dead (tombstoned) stations hold an empty (default)
/// `StationSlots` whose inner `Vec`s carry no heap.
///
/// # Layout
///
/// Each station owns its own set of parallel `Vec`s — one entry per slot.
/// All accessors take a single `slot_idx: usize` argument; the station
/// dimension is implicit in whichever `StationSlots` reference the caller
/// holds. For hot loops that touch multiple slot fields in a row, callers
/// should borrow `&StationSlots` / `&mut StationSlots` once outside the
/// loop and reuse it across all per-slot reads.
///
/// # History: flat layout → per-station indirection (gh#92 followup)
///
/// Previously, all slot state lived in a single `SlotStateArrays` struct with
/// `station_base_offsets: Vec<usize>` plus flat parallel columns indexed by
/// `base_offset + slot`. That flat layout was chosen for cache locality in
/// demand/supply phase reads, but it made stable-id tombstone reuse
/// architecturally impossible: reusing a freed station slot with a different
/// `slot_count` would have required memmove-sliding the tail of every flat
/// column. The flat layout has been replaced with this per-station indirection
/// so that `SegmentStationArrays` can support real tombstone+reuse via
/// `TombstonedArrays`. The extra pointer dereference per station is the
/// accepted cost; if profiling shows pressure in phase-2 hot loops
/// (`drain_input_buffers` / `fill_output_buffers`), the followup is to build
/// an auxiliary flat cache rebuilt on segment tick, not to reintroduce the
/// flat canonical form.
#[derive(Debug, Default, PartialEq, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct StationSlots {
    item_counts: Vec<u16>,
    reserved_outgoing: Vec<u16>,
    reserved_incoming: Vec<u16>,

    /// Transition flag: slot went from empty to non-empty since last check.
    became_non_empty: Vec<bool>,
    /// Transition flag: slot went from full to non-full since last check.
    became_non_full: Vec<bool>,

    // === TOPOLOGY (rebuilt when edges change) ===
    /// Input buffer IDs for each slot (buffers that belts write into).
    slot_input_buffer_ids: Vec<Vec<ConnectionBufferId>>,
    /// Output buffer IDs for each slot (buffers that belts read from).
    slot_output_buffer_ids: Vec<Vec<ConnectionBufferId>>,
}

impl StationSlots {
    /// Creates a new `StationSlots` with `slot_count` zero-initialized slots.
    pub fn new(slot_count: usize) -> Self {
        Self {
            item_counts: vec![0; slot_count],
            reserved_outgoing: vec![0; slot_count],
            reserved_incoming: vec![0; slot_count],
            became_non_empty: vec![false; slot_count],
            became_non_full: vec![false; slot_count],
            slot_input_buffer_ids: vec![Vec::new(); slot_count],
            slot_output_buffer_ids: vec![Vec::new(); slot_count],
        }
    }

    /// Returns the number of slots owned by this station.
    #[inline]
    pub fn slot_count(&self) -> usize {
        self.item_counts.len()
    }

    /// Returns `true` if this station has no slots.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.item_counts.is_empty()
    }

    // -------------------------------------------------------------------------
    // Field Accessors (checked)
    // -------------------------------------------------------------------------

    /// Returns the item count for a slot, or `None` if out of bounds.
    #[inline]
    pub fn item_count(&self, slot_idx: usize) -> Option<u16> {
        self.item_counts.get(slot_idx).copied()
    }

    /// Returns the reserved outgoing count for a slot, or `None` if out of bounds.
    #[inline]
    pub fn reserved_outgoing(&self, slot_idx: usize) -> Option<u16> {
        self.reserved_outgoing.get(slot_idx).copied()
    }

    /// Returns the reserved incoming count for a slot, or `None` if out of bounds.
    #[inline]
    pub fn reserved_incoming(&self, slot_idx: usize) -> Option<u16> {
        self.reserved_incoming.get(slot_idx).copied()
    }

    // -------------------------------------------------------------------------
    // Field Accessors (unchecked; callers must have validated bounds)
    // -------------------------------------------------------------------------

    /// Returns the item count at a pre-validated slot index.
    #[inline]
    pub fn item_count_unchecked(&self, slot_idx: usize) -> u16 {
        self.item_counts[slot_idx]
    }

    /// Returns the reserved outgoing at a pre-validated slot index.
    #[inline]
    pub fn reserved_outgoing_unchecked(&self, slot_idx: usize) -> u16 {
        self.reserved_outgoing[slot_idx]
    }

    /// Returns the reserved incoming at a pre-validated slot index.
    #[inline]
    pub fn reserved_incoming_unchecked(&self, slot_idx: usize) -> u16 {
        self.reserved_incoming[slot_idx]
    }

    // -------------------------------------------------------------------------
    // Derived Values (checked)
    // -------------------------------------------------------------------------

    /// Returns items available to supply (for supply slots).
    /// `available = item_count - reserved_outgoing`
    #[inline]
    pub fn available_to_supply(&self, slot_idx: usize) -> Option<u16> {
        let items = self.item_counts.get(slot_idx)?;
        let reserved = self.reserved_outgoing[slot_idx];
        Some(items.saturating_sub(reserved))
    }

    /// Returns space available to receive (for demand slots).
    /// `available = capacity - (item_count + reserved_incoming)`
    #[inline]
    pub fn available_to_receive(&self, slot_idx: usize, capacity: u16) -> Option<u16> {
        let items = self.item_counts.get(slot_idx)?;
        let committed = items.saturating_add(self.reserved_incoming[slot_idx]);
        Some(capacity.saturating_sub(committed))
    }

    /// Returns space needed to fill this slot to capacity.
    /// `needed = capacity - item_count`
    #[inline]
    pub fn space_needed(&self, slot_idx: usize, capacity: u16) -> Option<u16> {
        let items = self.item_counts.get(slot_idx)?;
        Some(capacity.saturating_sub(*items))
    }

    // -------------------------------------------------------------------------
    // Derived Values (unchecked; callers must have validated bounds)
    // -------------------------------------------------------------------------

    /// Returns items available to supply at a pre-validated slot index.
    #[inline]
    pub fn available_to_supply_unchecked(&self, slot_idx: usize) -> u16 {
        self.item_counts[slot_idx].saturating_sub(self.reserved_outgoing[slot_idx])
    }

    /// Returns space available to receive at a pre-validated slot index.
    #[inline]
    pub fn available_to_receive_unchecked(&self, slot_idx: usize, capacity: u16) -> u16 {
        let committed = self.item_counts[slot_idx].saturating_add(self.reserved_incoming[slot_idx]);
        capacity.saturating_sub(committed)
    }

    /// Returns space needed at a pre-validated slot index.
    #[inline]
    pub fn space_needed_unchecked(&self, slot_idx: usize, capacity: u16) -> u16 {
        capacity.saturating_sub(self.item_counts[slot_idx])
    }

    // -------------------------------------------------------------------------
    // Mutations (checked)
    // -------------------------------------------------------------------------

    /// Adds items to a slot. Saturates at `u16::MAX` so a malformed wire
    /// op can't trigger a debug-mode arithmetic panic / release-mode wrap.
    /// Mirrors the overlay predictor's `saturating_add` (see
    /// `factory-client::overlay::predict_station_slot_add_items`).
    #[inline]
    pub fn add_items(&mut self, slot_idx: usize, quantity: u16) {
        if let Some(slot) = self.item_counts.get_mut(slot_idx) {
            *slot = slot.saturating_add(quantity);
        }
    }

    /// Removes items from a slot (item count only, does not touch reservations).
    #[inline]
    pub fn remove_items(&mut self, slot_idx: usize, quantity: u16) {
        if let Some(slot) = self.item_counts.get_mut(slot_idx) {
            *slot = slot.saturating_sub(quantity);
        }
    }

    /// Removes items from a slot and clears the corresponding outgoing reservation.
    /// Used for drone pickup (reservation is fulfilled when items depart).
    #[inline]
    pub fn remove_items_with_reservation(&mut self, slot_idx: usize, quantity: u16) {
        if slot_idx < self.item_counts.len() {
            self.item_counts[slot_idx] = self.item_counts[slot_idx].saturating_sub(quantity);
            self.reserved_outgoing[slot_idx] =
                self.reserved_outgoing[slot_idx].saturating_sub(quantity);
        }
    }

    /// Reserves items for an outbound flight. Returns `true` on success,
    /// `false` if `slot_idx` is out of bounds.
    #[inline]
    #[must_use = "silently dropped reservations diverge capacity from pending-request bookkeeping"]
    pub fn reserve_outgoing(&mut self, slot_idx: usize, quantity: u16) -> bool {
        if let Some(slot) = self.reserved_outgoing.get_mut(slot_idx) {
            *slot += quantity;
            true
        } else {
            false
        }
    }

    /// Reserves space for an inbound flight. Returns `true` on success,
    /// `false` if `slot_idx` is out of bounds.
    #[inline]
    #[must_use = "silently dropped reservations diverge capacity from pending-request bookkeeping"]
    pub fn reserve_incoming(&mut self, slot_idx: usize, quantity: u16) -> bool {
        if let Some(slot) = self.reserved_incoming.get_mut(slot_idx) {
            *slot += quantity;
            true
        } else {
            false
        }
    }

    /// Clears incoming reservation (after drone delivers). Returns `true` on
    /// success, `false` if `slot_idx` is out of bounds.
    #[inline]
    pub fn clear_incoming_reservation(&mut self, slot_idx: usize, quantity: u16) -> bool {
        if let Some(slot) = self.reserved_incoming.get_mut(slot_idx) {
            *slot = slot.saturating_sub(quantity);
            true
        } else {
            false
        }
    }

    /// Sets item count directly (for reconfiguration/reset).
    #[inline]
    pub fn set_item_count(&mut self, slot_idx: usize, value: u16) {
        if let Some(slot) = self.item_counts.get_mut(slot_idx) {
            *slot = value;
        }
    }

    /// Sets reserved incoming directly (for reconfiguration/reset).
    #[inline]
    pub fn set_reserved_incoming(&mut self, slot_idx: usize, value: u16) {
        if let Some(slot) = self.reserved_incoming.get_mut(slot_idx) {
            *slot = value;
        }
    }

    /// Sets reserved outgoing directly (for reconfiguration/reset).
    #[inline]
    pub fn set_reserved_outgoing(&mut self, slot_idx: usize, value: u16) {
        if let Some(slot) = self.reserved_outgoing.get_mut(slot_idx) {
            *slot = value;
        }
    }

    // -------------------------------------------------------------------------
    // Mutations (unchecked; callers must have validated bounds)
    // -------------------------------------------------------------------------

    /// Adds items at a pre-validated slot index.
    #[inline]
    pub fn add_items_unchecked(&mut self, slot_idx: usize, quantity: u16) {
        self.item_counts[slot_idx] += quantity;
    }

    /// Removes items at a pre-validated slot index (item count only).
    #[inline]
    pub fn remove_items_unchecked(&mut self, slot_idx: usize, quantity: u16) {
        self.item_counts[slot_idx] = self.item_counts[slot_idx].saturating_sub(quantity);
    }

    // -------------------------------------------------------------------------
    // Bulk/Utility Operations
    // -------------------------------------------------------------------------

    /// Clears all state for a slot (counts, reservations, and transition flags).
    #[inline]
    pub fn clear_slot(&mut self, slot_idx: usize) {
        if slot_idx < self.item_counts.len() {
            self.item_counts[slot_idx] = 0;
            self.reserved_outgoing[slot_idx] = 0;
            self.reserved_incoming[slot_idx] = 0;
            self.became_non_empty[slot_idx] = false;
            self.became_non_full[slot_idx] = false;
        }
    }

    // -------------------------------------------------------------------------
    // Transition Flags
    // -------------------------------------------------------------------------

    /// Marks that a slot transitioned from empty to non-empty.
    #[inline]
    pub fn set_became_non_empty(&mut self, slot_idx: usize) {
        self.became_non_empty[slot_idx] = true;
    }

    /// Marks that a slot transitioned from full to non-full.
    #[inline]
    pub fn set_became_non_full(&mut self, slot_idx: usize) {
        self.became_non_full[slot_idx] = true;
    }

    /// Checks and clears transition flags for a slot.
    /// Returns `(became_non_empty, became_non_full)`, or `None` if out of bounds.
    #[inline]
    pub fn check_and_clear_transitions(&mut self, slot_idx: usize) -> Option<(bool, bool)> {
        if slot_idx >= self.became_non_empty.len() {
            return None;
        }
        let non_empty = self.became_non_empty[slot_idx];
        let non_full = self.became_non_full[slot_idx];
        self.became_non_empty[slot_idx] = false;
        self.became_non_full[slot_idx] = false;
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

    /// Registers an input buffer ID for a slot.
    #[inline]
    pub fn add_input_buffer(&mut self, slot_idx: usize, buf_id: ConnectionBufferId) {
        self.slot_input_buffer_ids[slot_idx].push(buf_id);
    }

    /// Registers an output buffer ID for a slot.
    #[inline]
    pub fn add_output_buffer(&mut self, slot_idx: usize, buf_id: ConnectionBufferId) {
        self.slot_output_buffer_ids[slot_idx].push(buf_id);
    }

    /// Returns the input buffer IDs for a slot.
    #[inline]
    pub fn input_buffer_ids(&self, slot_idx: usize) -> &[ConnectionBufferId] {
        &self.slot_input_buffer_ids[slot_idx]
    }

    /// Returns the output buffer IDs for a slot.
    #[inline]
    pub fn output_buffer_ids(&self, slot_idx: usize) -> &[ConnectionBufferId] {
        &self.slot_output_buffer_ids[slot_idx]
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
/// Implementors provide their station ID type and access to a slice of
/// `StationSlots` (one per station), getting all slot query and mutation
/// methods as defaults.
///
/// # Required Methods
///
/// Implementors must provide:
/// - `station_idx(id)`: Convert station ID to usize for indexing
/// - `slot_states()` / `slot_states_mut()`: Access to the per-station slot slice
///
/// # Default Implementations
///
/// All slot query and mutation methods are provided as defaults. The defaults
/// index into the per-station slice by `station_idx` then delegate to the
/// inner `StationSlots` method by `slot_idx`.
pub trait StationSlotOps {
    /// The station ID type.
    type StationId: Copy;

    /// Converts the station ID to a usize index.
    fn station_idx(&self, id: Self::StationId) -> usize;

    /// Returns the per-station slot slice.
    fn slot_states(&self) -> &[StationSlots];

    /// Returns the per-station slot slice (mutable).
    fn slot_states_mut(&mut self) -> &mut [StationSlots];

    // === Default Implementations ===

    /// Returns a reference to one station's slots, or `None` if the station
    /// index is out of bounds.
    #[inline]
    fn station_slots(&self, station_id: Self::StationId) -> Option<&StationSlots> {
        self.slot_states().get(self.station_idx(station_id))
    }

    /// Returns a mutable reference to one station's slots, or `None` if the
    /// station index is out of bounds.
    #[inline]
    fn station_slots_mut(&mut self, station_id: Self::StationId) -> Option<&mut StationSlots> {
        let idx = self.station_idx(station_id);
        self.slot_states_mut().get_mut(idx)
    }

    /// Returns items available to supply for a slot.
    #[inline]
    fn slot_available_to_supply(
        &self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
    ) -> Option<u16> {
        self.station_slots(station_id)?
            .available_to_supply(slot_id.idx())
    }

    /// Returns space available to receive for a slot.
    #[inline]
    fn slot_available_to_receive(
        &self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        capacity: u16,
    ) -> Option<u16> {
        self.station_slots(station_id)?
            .available_to_receive(slot_id.idx(), capacity)
    }

    /// Returns space needed for a slot.
    #[inline]
    fn slot_space_needed(
        &self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        capacity: u16,
    ) -> Option<u16> {
        self.station_slots(station_id)?
            .space_needed(slot_id.idx(), capacity)
    }

    /// Reserves items for an outbound flight. Returns `true` on success,
    /// `false` if the station or slot is gone. Callers must check — a
    /// swallowed reservation silently diverges capacity from any
    /// pending-request bookkeeping paired with it.
    #[inline]
    #[must_use]
    fn slot_reserve_outgoing(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) -> bool {
        match self.station_slots_mut(station_id) {
            Some(slots) => slots.reserve_outgoing(slot_id.idx(), quantity),
            None => false,
        }
    }

    /// Reserves space for an inbound flight. Returns `true` on success,
    /// `false` if the station or slot is gone. Callers must check — see
    /// [`slot_reserve_outgoing`](Self::slot_reserve_outgoing).
    #[inline]
    #[must_use]
    fn slot_reserve_incoming(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) -> bool {
        match self.station_slots_mut(station_id) {
            Some(slots) => slots.reserve_incoming(slot_id.idx(), quantity),
            None => false,
        }
    }

    /// Clears incoming reservation (after drone delivers). Returns `true`
    /// on success, `false` if the station or slot is gone.
    #[inline]
    fn slot_clear_incoming_reservation(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) -> bool {
        match self.station_slots_mut(station_id) {
            Some(slots) => slots.clear_incoming_reservation(slot_id.idx(), quantity),
            None => false,
        }
    }

    /// Adds items to a station slot.
    #[inline]
    fn slot_add_items(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        if let Some(slots) = self.station_slots_mut(station_id) {
            slots.add_items(slot_id.idx(), quantity);
        }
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
        if let Some(slots) = self.station_slots_mut(station_id) {
            slots.remove_items_with_reservation(slot_id.idx(), quantity);
        }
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
/// `StationId` is a narrow `u16` slot index. The per-slot `generations:
/// Vec<u16>` sidecar is consulted only at wire ingress via
/// `Universe::validate_station_ref` + `ValidatedStationRef`. Internal `is_valid`
/// checks are pure liveness.
///
/// Stations participate in the standard `TombstonedArrays` lifecycle:
/// `add` consumes freed slots from `free_list` (bumping the per-slot
/// generation on reuse) and `remove_station` tombstones in place. Slot
/// reuse works because `slot_states: Vec<StationSlots>` is a plain
/// parallel column — each station owns its own `StationSlots`, so a
/// reused slot simply overwrites the previous inhabitant's inner SoA
/// without disturbing other stations' layouts.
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
    /// Per-station slot state. One `StationSlots` entry per slot (live or
    /// tombstoned). Dead slots hold an empty `StationSlots::default()`.
    slot_states: Vec<StationSlots>,

    // === WARM PATH (scheduling decisions) ===
    /// 2D coordinates for distance calculation.
    coordinates: Vec<GlobalPosition>,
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

// NOTE: `SegmentStationArrays::add` is hand-rolled (it takes 5 arguments), so
// every column named below must also appear in BOTH branches of `add` (reuse
// and append) to keep the parallel arrays in lockstep. Column drift is caught
// centrally by `TombstonedArrays::check_column_lens_against` under the
// `sanity-check` feature.
impl_tombstoned_arrays!(
    SegmentStationArrays,
    StationId,
    narrow,
    u16,
    columns = [
        wake_at_tick,
        is_awake,
        available_local_drones,
        in_flight_local_drones,
        available_global_drones,
        in_flight_global_drones,
        slot_states,
        coordinates,
        network_ids,
        power_consumer_ids,
        configs,
        global_ids
    ]
);

impl SegmentStationArrays {
    /// Creates a new empty station arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of station slots (live + tombstoned) in this segment.
    /// Matches the canonical `generations.len()` used by every sibling
    /// tombstoned container.
    pub fn len(&self) -> usize {
        self.generations.len()
    }

    /// Returns true if there are no station slots.
    pub fn is_empty(&self) -> bool {
        self.generations.is_empty()
    }

    /// Adds a station and returns its segment-local ID.
    ///
    /// Reuses a freed slot from `free_list` if one exists (bumping the
    /// per-slot generation sidecar for wire-ABA defense); otherwise
    /// appends a new slot at the tail. All parallel columns are written
    /// atomically in one function body per the lifecycle contract in
    /// [`crate::utils::soa_lifecycle`].
    pub fn add(
        &mut self,
        segment: SegmentId,
        config: StationConfig,
        coordinates: GlobalPosition,
        network_id: DroneNetworkId,
        power_consumer_id: PowerConsumerId,
    ) -> StationId {
        let local_drones = config.local_drones.drone_count;
        let global_drones = config.global_drones.drone_count;
        let slot_count = config.slots.len();
        let station_slots = StationSlots::new(slot_count);

        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            let local = StationId::new(reuse_idx);
            self.generations[idx] = self.generations[idx].wrapping_add(1);
            self.is_alive.set(idx);
            self.is_awake[idx] = true;
            self.wake_at_tick[idx] = TICK_NEVER;
            self.available_local_drones[idx] = local_drones;
            self.in_flight_local_drones[idx] = 0;
            self.available_global_drones[idx] = global_drones;
            self.in_flight_global_drones[idx] = 0;
            self.slot_states[idx] = station_slots;
            self.coordinates[idx] = coordinates;
            self.network_ids[idx] = network_id;
            self.power_consumer_ids[idx] = power_consumer_id;
            self.configs[idx] = config;
            self.global_ids[idx] = StationRef { segment, local };
            self.dead_count -= 1;
            local
        } else {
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
            self.slot_states.push(station_slots);
            self.coordinates.push(coordinates);
            self.network_ids.push(network_id);
            self.power_consumer_ids.push(power_consumer_id);
            self.configs.push(config);
            self.global_ids.push(StationRef { segment, local });
            local
        }
    }

    /// Tombstones a station slot.
    ///
    /// Returns `true` if the slot was alive and has been marked dead.
    /// Heap-owning parallel columns at `idx` are reset per the lifecycle
    /// contract in [`crate::utils::soa_lifecycle`]: the station's
    /// `StationSlots` inner SoA is dropped (all per-slot Vecs freed) and
    /// the `StationConfig` is swapped for `Default`, freeing `slots` and
    /// any future heap-owning config fields in one step. Callers are
    /// responsible for any cross-container cleanup (e.g., unlinking
    /// flights targeting this station) *before* invoking this.
    ///
    /// `tracking` (if `Some`) gets the station's bit set in
    /// `station_removed` so client cache pruning can observe the
    /// tombstone. Pass `None` for server-only builds that don't track
    /// cache state.
    pub fn remove_station(
        &mut self,
        id: StationId,
        tracking: Option<&mut crate::utils::CacheTracking>,
    ) -> bool {
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = tracking;
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        // Clear semantic wake state so a tombstoned slot can't be iterated
        // as "awake" by awake_stations.
        self.is_awake[idx] = false;
        self.wake_at_tick[idx] = TICK_NEVER;
        // Drop all heap owned by this slot: StationSlots' inner Vecs and
        // StationConfig.slots. `add` overwrites both on reuse.
        self.slot_states[idx] = StationSlots::default();
        self.configs[idx] = StationConfig::default();
        // After the early-return on `!is_valid`, `mark_removed` always
        // succeeds.
        self.mark_removed(id);
        #[cfg(feature = "client-cache-tracking")]
        if let Some(t) = tracking {
            t.mark_station_removed(self.is_awake.len(), id);
        }
        true
    }

    /// Returns whether a station is awake.
    #[inline]
    pub fn is_awake(&self, id: StationId) -> bool {
        self.is_awake.get(id.idx()).copied().unwrap_or(false)
    }

    /// Wakes a station and clears any pending timed wake (redundant once awake).
    ///
    /// `tracking` (if `Some`) gets the station's `station_dirty` bit
    /// set unconditionally — the caller invoking wake signals that
    /// observable state changed (e.g. items added, drone count
    /// adjusted). Pass `None` for server-only builds, or for internal
    /// idempotent re-wakes that genuinely have no observable effect
    /// (e.g. drone-subsystem callbacks that segment-level orchestration
    /// already covered).
    #[inline]
    pub fn wake(&mut self, id: StationId, tracking: Option<&mut crate::utils::CacheTracking>) {
        let idx = id.idx();
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = tracking;
        if let Some(slot) = self.is_awake.get_mut(idx) {
            *slot = true;
        }
        if let Some(slot) = self.wake_at_tick.get_mut(idx) {
            *slot = TICK_NEVER;
        }
        #[cfg(feature = "client-cache-tracking")]
        if let Some(t) = tracking {
            t.mark_station_dirty(self.is_awake.len(), id);
        }
        // Write-only wake-trace (no-op without `wake-trace`). Recorded on
        // every call — station wake is unconditional, so "did Delivery wake
        // the demander" is exactly "was this called", which the parity gate
        // must pin per disposition / event kind.
        crate::utils::wake_trace::record_immediate(
            crate::utils::wake_trace::WakeKind::Station,
            idx as u32,
        );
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
            // Write-only wake-trace (no-op without `wake-trace`).
            crate::utils::wake_trace::record(
                crate::utils::wake_trace::WakeKind::StationScheduled,
                id.idx() as u32,
                tick,
            );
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
    /// duplicate requests for slots with in-flight deliveries. The `StationSlots`
    /// borrow is hoisted once outside the per-slot loop so the #92 per-station
    /// indirection is paid once per call, not once per slot.
    pub fn has_actionable_demand(&self, id: StationId) -> bool {
        let Some(config) = self.configs.get(id.idx()) else {
            return false;
        };
        let Some(slots) = self.slot_states.get(id.idx()) else {
            return false;
        };
        if slots.slot_count() < config.slots.len() {
            return false;
        }
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_demand() {
                continue;
            }
            let available = slots.available_to_receive_unchecked(slot_idx, slot_config.capacity);
            if available >= slot_config.min_batch_size {
                return true;
            }
        }
        false
    }

    /// Returns true if any demand slot has 0 < available_to_receive < min_batch_size.
    ///
    /// Used to schedule timed retries: the station has some space but not enough
    /// for a full batch, so it should wake later to re-check after belts drain items.
    /// Shares `has_actionable_demand`'s borrow-once hoisting.
    pub fn has_sub_threshold_demand(&self, id: StationId) -> bool {
        let Some(config) = self.configs.get(id.idx()) else {
            return false;
        };
        let Some(slots) = self.slot_states.get(id.idx()) else {
            return false;
        };
        if slots.slot_count() < config.slots.len() {
            return false;
        }
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_demand() {
                continue;
            }
            let available = slots.available_to_receive_unchecked(slot_idx, slot_config.capacity);
            if available > 0 && available < slot_config.min_batch_size {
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
        let idx = id.idx();
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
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
        // Mirror the new total onto the StationConfig so the
        // available + in_flight == config.drone_count invariant
        // (asserted by `sanity_check`) holds.
        let cfg_field = match mode {
            TransportMode::Local => &mut self.configs[idx].local_drones.drone_count,
            TransportMode::Global => &mut self.configs[idx].global_drones.drone_count,
        };
        *cfg_field = new_count;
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
    pub fn coordinates(&self, id: StationId) -> GlobalPosition {
        self.coordinates.get(id.idx()).copied().unwrap_or_default()
    }

    /// Sets the coordinates for a station.
    #[inline]
    pub fn set_coordinates(&mut self, id: StationId, coords: GlobalPosition) {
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

    /// Sets the `item_type` on one slot of a station.
    ///
    /// Returns the previous `Option<ItemType>`, or `None` if the station or
    /// slot id is out of range. The connected belt buffers' filters are NOT
    /// touched here — the segment-level mutation that wraps this call is
    /// responsible for rebuilding filters via the connection-buffer pool.
    pub fn set_slot_item_type(
        &mut self,
        id: StationId,
        slot: StationSlotId,
        item_type: Option<ItemType>,
    ) -> Option<Option<ItemType>> {
        let cfg = self.configs.get_mut(id.idx())?;
        let slot_cfg = cfg.slots.get_mut(slot.0 as usize)?;
        let prev = slot_cfg.item_type;
        slot_cfg.item_type = item_type;
        Some(prev)
    }

    /// Sets the `SlotMode` on one slot of a station.
    ///
    /// Returns the previous mode, or `None` if the station or slot id is
    /// out of range.
    pub fn set_slot_mode(
        &mut self,
        id: StationId,
        slot: StationSlotId,
        mode: SlotMode,
    ) -> Option<SlotMode> {
        let cfg = self.configs.get_mut(id.idx())?;
        let slot_cfg = cfg.slots.get_mut(slot.0 as usize)?;
        let prev = slot_cfg.mode;
        slot_cfg.mode = mode;
        Some(prev)
    }

    /// Replaces the station's `slot_limit_config_id`. Affects every slot
    /// (the field is one-per-station, not one-per-slot).
    ///
    /// Returns the previous id, or `None` if the station id is out of
    /// range. The connected belt buffers' stored config_ids are NOT
    /// touched here — the segment-level mutation that wraps this call is
    /// responsible for updating each buffer via
    /// `ConnectionBuffer::set_slot_limit_config_id`.
    pub fn set_slot_limit_config_id(
        &mut self,
        id: StationId,
        config_id: SlotLimitConfigId,
    ) -> Option<SlotLimitConfigId> {
        let cfg = self.configs.get_mut(id.idx())?;
        let prev = cfg.slot_limit_config_id;
        cfg.slot_limit_config_id = config_id;
        Some(prev)
    }

    /// Returns the per-station slot slice for direct access.
    #[inline]
    pub fn slot_states(&self) -> &[StationSlots] {
        &self.slot_states
    }

    /// Returns the per-station slot slice for direct mutable access.
    #[inline]
    pub fn slot_states_mut(&mut self) -> &mut [StationSlots] {
        &mut self.slot_states
    }

    /// Returns a reference to the `StationSlots` for one station, or
    /// `None` if the station index is out of range.
    #[inline]
    pub fn station_slots(&self, station_id: StationId) -> Option<&StationSlots> {
        self.slot_states.get(station_id.idx())
    }

    /// Convenience: item count for a station slot by raw `usize` indices.
    ///
    /// Returns `None` if either index is out of range. Callers holding
    /// typed `StationId` / `StationSlotId` values should prefer
    /// [`Self::station_slots`] followed by the per-slot accessors on
    /// `StationSlots`.
    #[inline]
    pub fn slot_state_item_count(&self, station_idx: usize, slot_idx: usize) -> Option<u16> {
        self.slot_states
            .get(station_idx)
            .and_then(|slots| slots.item_count(slot_idx))
    }

    /// Convenience: reserved incoming for a station slot by raw indices.
    #[inline]
    pub fn slot_state_reserved_incoming(&self, station_idx: usize, slot_idx: usize) -> Option<u16> {
        self.slot_states
            .get(station_idx)
            .and_then(|slots| slots.reserved_incoming(slot_idx))
    }

    /// Convenience: reserved outgoing for a station slot by raw indices.
    #[inline]
    pub fn slot_state_reserved_outgoing(&self, station_idx: usize, slot_idx: usize) -> Option<u16> {
        self.slot_states
            .get(station_idx)
            .and_then(|slots| slots.reserved_outgoing(slot_idx))
    }

    /// Returns a mutable reference to the `StationSlots` for one station,
    /// or `None` if the station index is out of range.
    #[inline]
    pub fn station_slots_mut(&mut self, station_id: StationId) -> Option<&mut StationSlots> {
        self.slot_states.get_mut(station_id.idx())
    }

    /// Adds items to a station slot.
    /// Sets the `became_non_empty` transition flag if the slot was empty.
    pub fn add_items(&mut self, station_id: StationId, slot_id: StationSlotId, quantity: u16) {
        let sl = slot_id.idx();
        if let Some(slots) = self.slot_states.get_mut(station_id.idx())
            && sl < slots.slot_count()
        {
            let was_empty = slots.item_count_unchecked(sl) == 0;
            slots.add_items(sl, quantity);
            if was_empty && quantity > 0 {
                slots.set_became_non_empty(sl);
            }
        }
    }

    /// Removes items from a station slot (for pickup by drones).
    /// Also clears the corresponding outgoing reservation.
    /// Sets the `became_non_full` transition flag if the slot was at capacity.
    pub fn remove_items(&mut self, station_id: StationId, slot_id: StationSlotId, quantity: u16) {
        let si = station_id.idx();
        let sl = slot_id.idx();
        let capacity = self
            .configs
            .get(si)
            .and_then(|c| c.slots.get(sl))
            .map_or(0, |s| s.capacity);
        if let Some(slots) = self.slot_states.get_mut(si)
            && sl < slots.slot_count()
        {
            let was_full = slots.item_count_unchecked(sl) >= capacity;
            slots.remove_items_with_reservation(sl, quantity);
            if was_full && slots.item_count_unchecked(sl) < capacity {
                slots.set_became_non_full(sl);
            }
        }
    }

    /// Calculates the distance to a target coordinate.
    ///
    /// Returns `None` if the station and target are in different dimensions.
    pub fn distance_to(&self, station_id: StationId, target: GlobalPosition) -> Option<f32> {
        self.coordinates(station_id).local_distance_to(&target)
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
        let slots = match self.slot_states.get(idx) {
            Some(s) => s,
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
            let available_space = slots
                .available_to_receive(i, slot_config.capacity)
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
        let slots = match self.slot_states.get(idx) {
            Some(s) => s,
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
            let available = slots
                .available_to_supply(i)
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
        for slots in &mut self.slot_states {
            slots.clear_buffer_topology();
        }
    }

    /// Registers an input buffer ID for a station slot.
    pub fn add_slot_input_buffer(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        buf_id: ConnectionBufferId,
    ) {
        let sl = slot_id.idx();
        if let Some(slots) = self.slot_states.get_mut(station_id.idx())
            && sl < slots.slot_count()
        {
            slots.add_input_buffer(sl, buf_id);
        }
    }

    /// Registers an output buffer ID for a station slot.
    pub fn add_slot_output_buffer(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        buf_id: ConnectionBufferId,
    ) {
        let sl = slot_id.idx();
        if let Some(slots) = self.slot_states.get_mut(station_id.idx())
            && sl < slots.slot_count()
        {
            slots.add_output_buffer(sl, buf_id);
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
        let sl = slot_id.idx();
        let slots = match self.slot_states.get_mut(station_id.idx()) {
            Some(s) if sl < s.slot_count() => s,
            _ => return,
        };

        Self::drain_input_buffers_into(slots, sl, capacity, buffers);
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
        slot_limit_config: &SlotLimitConfig,
    ) {
        let sl = slot_id.idx();
        let slots = match self.slot_states.get_mut(station_id.idx()) {
            Some(s) if sl < s.slot_count() => s,
            _ => return,
        };

        Self::fill_output_buffers_into(slots, sl, capacity, item_type, buffers, slot_limit_config);
    }

    /// Combined drain + fill for one station slot in a single `StationSlots`
    /// lookup. The segment-level per-slot execution loop calls this so the
    /// #92 per-station indirection is paid once per slot instead of twice
    /// (once for drain, once for fill).
    pub fn execute_slot_transfer(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        capacity: u16,
        item_type: ItemType,
        buffers: &mut ConnectionBufferArrays,
        slot_limit_config: &SlotLimitConfig,
    ) {
        let sl = slot_id.idx();
        let slots = match self.slot_states.get_mut(station_id.idx()) {
            Some(s) if sl < s.slot_count() => s,
            _ => return,
        };

        Self::drain_input_buffers_into(slots, sl, capacity, buffers);
        Self::fill_output_buffers_into(slots, sl, capacity, item_type, buffers, slot_limit_config);
    }

    /// Inner drain helper that operates on a pre-borrowed `StationSlots`
    /// and a validated slot index. Used by both the single-slot
    /// `drain_input_buffers` shim and the combined `execute_slot_transfer`
    /// path so the lookup stays in one place.
    fn drain_input_buffers_into(
        slots: &mut StationSlots,
        sl: usize,
        capacity: u16,
        buffers: &mut ConnectionBufferArrays,
    ) {
        let buffer_count = slots.input_buffer_ids(sl).len();
        for i in 0..buffer_count {
            let current_count = slots.item_count_unchecked(sl);
            let reserved = slots.reserved_incoming_unchecked(sl);
            let space = capacity.saturating_sub(current_count.saturating_add(reserved));
            if space == 0 {
                break;
            }
            let buf_id = slots.input_buffer_ids(sl)[i];
            if let Some(buf) = buffers.get_mut(buf_id)
                && let Some(input_buf) = buf.as_input_item_mut()
            {
                let remainder = input_buf.dec_item_count(space);
                let drained = space - remainder;
                if drained > 0 {
                    let was_empty = slots.item_count_unchecked(sl) == 0;
                    slots.add_items_unchecked(sl, drained);
                    if was_empty {
                        slots.set_became_non_empty(sl);
                    }
                }
            }
        }
    }

    /// Inner fill helper; see [`drain_input_buffers_into`](Self::drain_input_buffers_into).
    fn fill_output_buffers_into(
        slots: &mut StationSlots,
        sl: usize,
        capacity: u16,
        item_type: ItemType,
        buffers: &mut ConnectionBufferArrays,
        slot_limit_config: &SlotLimitConfig,
    ) {
        let buffer_count = slots.output_buffer_ids(sl).len();
        for i in 0..buffer_count {
            let current_count = slots.item_count_unchecked(sl);
            if current_count == 0 {
                break;
            }
            let buf_id = slots.output_buffer_ids(sl)[i];
            if let Some(buf) = buffers.get_mut(buf_id)
                && let Some(output_buf) = buf.as_output_item_mut()
            {
                let remainder =
                    output_buf.inc_item_count(item_type, current_count, slot_limit_config);
                let pushed = current_count - remainder;
                if pushed > 0 {
                    let was_full = slots.item_count_unchecked(sl) >= capacity;
                    slots.remove_items_unchecked(sl, pushed);
                    if was_full && slots.item_count_unchecked(sl) < capacity {
                        slots.set_became_non_full(sl);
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
        debug_assert_eq!(self.slot_states.len(), len, "slot_states length mismatch");

        // Tombstone invariants: generations length, bitmap capacity, free_list.
        self.sanity_check_tombstone_invariants(len);

        // Per-station drone bookkeeping and slot state sanity.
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

            // Live station's slot_states slot count must match the config's slot count.
            debug_assert_eq!(
                self.slot_states[i].slot_count(),
                self.configs[i].slots.len(),
                "station {i}: slot_states slot_count ({}) != config slots.len() ({})",
                self.slot_states[i].slot_count(),
                self.configs[i].slots.len(),
            );
            self.slot_states[i].sanity_check();
        }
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
    fn slot_states(&self) -> &[StationSlots] {
        &self.slot_states
    }

    #[inline]
    fn slot_states_mut(&mut self) -> &mut [StationSlots] {
        &mut self.slot_states
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // =========================================================================
    // StationSlots Tests
    // =========================================================================

    #[test]
    fn station_slots_basic() {
        let slots = StationSlots::new(3);
        assert_eq!(slots.slot_count(), 3);
        assert!(!slots.is_empty());

        // All values should be zero initially.
        assert_eq!(slots.item_count(0), Some(0));
        assert_eq!(slots.item_count(1), Some(0));
        assert_eq!(slots.item_count(2), Some(0));
    }

    #[test]
    fn station_slots_default_is_empty() {
        let slots = StationSlots::default();
        assert_eq!(slots.slot_count(), 0);
        assert!(slots.is_empty());
        assert_eq!(slots.item_count(0), None);
    }

    #[test]
    fn station_slots_out_of_bounds_returns_none() {
        let slots = StationSlots::new(2);
        assert_eq!(slots.item_count(2), None);
        assert_eq!(slots.item_count(10), None);
        assert_eq!(slots.available_to_supply(5), None);
        assert_eq!(slots.available_to_receive(5, 100), None);
        assert_eq!(slots.space_needed(5, 100), None);
    }

    #[test]
    fn station_slots_reserve_out_of_bounds_returns_false() {
        let mut slots = StationSlots::new(2);
        assert!(!slots.reserve_incoming(5, 10));
        assert!(!slots.reserve_outgoing(5, 10));
        assert!(!slots.clear_incoming_reservation(5, 10));
        // In-bounds call still reports success.
        assert!(slots.reserve_incoming(0, 1));
    }

    #[test]
    fn station_slots_default_reserve_returns_false() {
        // Tombstoned stations hold a `StationSlots::default()` (zero-slot).
        // Every reservation on such a station must return false so callers
        // know the capacity reservation did not land.
        let mut slots = StationSlots::default();
        assert!(!slots.reserve_incoming(0, 5));
        assert!(!slots.reserve_outgoing(0, 5));
        assert!(!slots.clear_incoming_reservation(0, 5));
    }

    #[test]
    fn station_slots_derived_values() {
        let mut slots = StationSlots::new(2);

        // Set up: item_count=50, reserved_outgoing=10, reserved_incoming=5
        slots.set_item_count(0, 50);
        assert!(slots.reserve_outgoing(0, 10));
        assert!(slots.reserve_incoming(0, 5));

        // available_to_supply = item_count - reserved_outgoing = 50 - 10 = 40
        assert_eq!(slots.available_to_supply(0), Some(40));

        // available_to_receive (capacity=100) = 100 - (50 + 5) = 45
        assert_eq!(slots.available_to_receive(0, 100), Some(45));

        // space_needed (capacity=100) = 100 - 50 = 50
        assert_eq!(slots.space_needed(0, 100), Some(50));
    }

    #[test]
    fn station_slots_mutations() {
        let mut slots = StationSlots::new(1);

        // Test add_items
        slots.add_items(0, 50);
        assert_eq!(slots.item_count(0), Some(50));

        // Test reserve_outgoing
        assert!(slots.reserve_outgoing(0, 20));
        assert_eq!(slots.reserved_outgoing(0), Some(20));

        // Test remove_items (item count only, no reservation clearing)
        slots.remove_items(0, 15);
        assert_eq!(slots.item_count(0), Some(35));
        assert_eq!(slots.reserved_outgoing(0), Some(20)); // unchanged

        // Test remove_items_with_reservation (clears reserved_outgoing)
        slots.remove_items_with_reservation(0, 10);
        assert_eq!(slots.item_count(0), Some(25));
        assert_eq!(slots.reserved_outgoing(0), Some(10));

        // Test reserve_incoming
        assert!(slots.reserve_incoming(0, 10));
        assert_eq!(slots.reserved_incoming(0), Some(10));

        // Test clear_incoming_reservation
        slots.clear_incoming_reservation(0, 7);
        assert_eq!(slots.reserved_incoming(0), Some(3));

        // Test clear_slot
        slots.clear_slot(0);
        assert_eq!(slots.item_count(0), Some(0));
        assert_eq!(slots.reserved_outgoing(0), Some(0));
        assert_eq!(slots.reserved_incoming(0), Some(0));
    }

    #[test]
    fn station_slots_unchecked_access() {
        let mut slots = StationSlots::new(3);

        slots.add_items_unchecked(1, 100);
        assert_eq!(slots.item_count_unchecked(1), 100);

        slots.set_reserved_outgoing(1, 30);
        assert_eq!(slots.reserved_outgoing_unchecked(1), 30);
        assert_eq!(slots.available_to_supply_unchecked(1), 70);

        slots.set_reserved_incoming(1, 20);
        assert_eq!(slots.reserved_incoming_unchecked(1), 20);
        assert_eq!(slots.available_to_receive_unchecked(1, 200), 80);
    }

    #[test]
    fn station_slots_independent_per_station() {
        // Two separate StationSlots instances are entirely independent
        // heaps; mutating one never touches the other.
        let mut a = StationSlots::new(2);
        let mut b = StationSlots::new(3);

        a.set_item_count(0, 10);
        b.set_item_count(1, 20);

        assert_eq!(a.item_count(0), Some(10));
        assert_eq!(a.item_count(1), Some(0));
        assert_eq!(b.item_count(0), Some(0));
        assert_eq!(b.item_count(1), Some(20));
        assert_eq!(b.item_count(2), Some(0));
    }

    // =========================================================================
    // SegmentStationArrays Tests
    // =========================================================================

    use super::super::config::{DroneModeConfig, StationSlotConfig};
    use factory_spatial_types::GlobalPosition;
    use factory_types::{
        DroneNetworkId, PowerConsumerId, SegmentId, SlotLimitConfigId, TransportMode,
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

    fn test_coords() -> GlobalPosition {
        GlobalPosition::at_origin(10, 20)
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
        let coords = GlobalPosition::at_origin(42, 99);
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
        let slots = arrays.station_slots(id).expect("station slots exist");
        assert_eq!(slots.slot_count(), 3);
        assert_eq!(slots.item_count(0), Some(0));
        assert_eq!(slots.item_count(1), Some(0));
        assert_eq!(slots.item_count(2), Some(0));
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
        arrays.wake(id, None);
        assert!(arrays.is_awake(id));

        // Double-sleep is idempotent.
        arrays.sleep(id);
        arrays.sleep(id);
        assert!(!arrays.is_awake(id));

        // Double-wake is idempotent.
        arrays.wake(id, None);
        arrays.wake(id, None);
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
