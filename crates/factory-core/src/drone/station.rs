//! Logistics station types and SoA storage.
//!
//! Stations are universe-level entities that store items and coordinate drone delivery.
//! Each station has multiple storage slots, each locked to a specific item type.

use super::config::{SlotMode, StationConfig, StationSlotConfig};
use crate::logistics::buffer::ConnectionBufferArrays;
use crate::logistics::config::SlotLimitConfig;
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::utils::soa_macros::impl_tombstoned_arrays;
use factory_spatial::GlobalPosition;
use factory_types::{
    CompactEnergy, CompactPower, ConnectionBufferId, DroneNetworkId, ItemType, PowerConsumerId,
    SegmentId, SlotLimitConfigId, StationGeneration, StationId, StationRef, StationSlotId,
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

/// The `factory-core`-owned half of [`StationInfo`] — every field
/// except `coordinates` / `network_id` and the
/// 4 drone count fields, which all live on
/// `factory_drone::SegmentStationSpatialIndex` (closed-core
/// boundary).
///
/// Built by [`crate::world::Segment::station_info_core_fields`];
/// `factory_drone::SpatialSim::station_info` joins it with the
/// spatial-side `coordinates` / `network_id` / 4 drone counts to
/// rebuild the full [`StationInfo`]. Cache freshness for the joined
/// view is maintained by the per-flight `mark_stations_dirty_batch`
/// calls in `factory_drone::SpatialSim`.
#[derive(Debug, Clone, Default)]
pub struct StationInfoCoreFields {
    /// Station configuration.
    pub config: StationConfig,
    /// Current energy buffer level (Joules).
    pub energy_level: CompactEnergy,
    /// Energy buffer capacity (Joules).
    pub energy_capacity: CompactEnergy,
    /// Energy charge rate (J/tick at 100% satisfaction).
    pub energy_charge_rate: CompactPower,
    /// Per-slot state.
    pub slots: Vec<StationSlotInfo>,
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
/// # Why per-station indirection (not a flat layout)
///
/// A flat layout (a single `SlotStateArrays` struct with
/// `station_base_offsets: Vec<usize>` plus flat parallel columns indexed by
/// `base_offset + slot`) would be more cache-local for
/// demand/supply phase reads, but it makes stable-id tombstone reuse
/// architecturally impossible: reusing a freed station slot with a different
/// `slot_count` would require memmove-sliding the tail of every flat
/// column. The per-station indirection lets
/// `SegmentStationArrays` support real tombstone+reuse via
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

    /// Releases an outgoing reservation WITHOUT removing items — the
    /// cancel-lane counterpart to [`Self::remove_items_with_reservation`].
    /// When a drone flight is cancelled before its `Withdraw`
    /// fires, the reserved cargo stays in the slot and only the
    /// reservation is freed. Outgoing analog of
    /// [`Self::clear_incoming_reservation`]; `saturating_sub` matches the
    /// item-side posture (and energy's `release_energy_reservation`).
    ///
    /// Returns `true` if the release UNDERFLOWED — `reserved_outgoing <
    /// quantity`, i.e. releasing more than was reserved (a release-accounting
    /// bug that would under-reserve the slot and risk over-delivery
    /// against unreserved stock). The column is `saturating_sub`-clamped either way (no
    /// corruption); the boolean is *surfaced rather than asserted in-place* so
    /// the cancel caller can `debug_assert!` it AFTER dropping the segment lock
    /// — a panic under the lock would poison the
    /// `Mutex`. A nonexistent `slot_idx` is a silent no-op (`false`).
    #[inline]
    pub fn clear_outgoing_reservation(&mut self, slot_idx: usize, quantity: u16) -> bool {
        if let Some(slot) = self.reserved_outgoing.get_mut(slot_idx) {
            let underflow = *slot < quantity;
            *slot = slot.saturating_sub(quantity);
            underflow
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

    /// Non-destructive read of `became_non_empty` for
    /// a slot. Returns `false` if `slot_idx` is out of bounds. Used by
    /// [`crate::drone::SegmentPortState::snapshot_port_observable`] to
    /// fold transition bits into the pure-core [`crate::drone::PortObservable`]
    /// projection without disturbing the destructive consume contract
    /// of [`Self::check_and_clear_transitions`] (which the intra-core
    /// belt-wake path still relies on).
    #[inline]
    pub fn became_non_empty_at(&self, slot_idx: usize) -> bool {
        self.became_non_empty
            .get(slot_idx)
            .copied()
            .unwrap_or(false)
    }

    /// Non-destructive read of `became_non_full` for
    /// a slot. See [`Self::became_non_empty_at`] for the contract.
    #[inline]
    pub fn became_non_full_at(&self, slot_idx: usize) -> bool {
        self.became_non_full.get(slot_idx).copied().unwrap_or(false)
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

    /// Releases an outgoing reservation without removing items (the
    /// cancel-lane release of an unfired pickup). Returns `true` if the release
    /// UNDERFLOWED (see [`StationSlots::clear_outgoing_reservation`] — surfaced
    /// for a post-lock `debug_assert!`; a panic under the lock would
    /// poison the `Mutex`); a missing
    /// station/slot is a silent no-op (`false`). Outgoing analog of
    /// [`slot_clear_incoming_reservation`](Self::slot_clear_incoming_reservation).
    #[inline]
    fn slot_clear_outgoing_reservation(
        &mut self,
        station_id: Self::StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) -> bool {
        match self.station_slots_mut(station_id) {
            Some(slots) => slots.clear_outgoing_reservation(slot_id.idx(), quantity),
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

    // NOTE: there is intentionally no `slot_remove_items` default method
    // (a raw removal that ALSO clears `reserved_outgoing` via
    // `remove_items_with_reservation`) — an "external remove" wired to
    // such a method would drain cargo a drone flight committed to
    // (over-delivery). Drone pickup fulfils-and-clears via
    // `SegmentStationArrays::remove_items` in
    // `Segment::apply_due_port_effects`'s `PortWithdraw` arm; external
    // removal clamps to available via
    // `SegmentStationArrays::remove_unreserved_items`.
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
/// Vec<StationGeneration>` sidecar is consulted only at
/// wire ingress via `Universe::validate_station_ref`
/// and by `station_aba_ok` against drone-effect stamps.
/// Internal `is_valid` checks are pure liveness.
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
/// in `crates/factory-core/src/utils/soa_lifecycle.rs`.
#[derive(Debug, Default, PartialEq, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SegmentStationArrays {
    // === HOT PATH (every drone scheduling tick) ===
    // The per-station `is_awake`
    // and `wake_at_tick` SoA columns live on
    // `factory_drone::SegmentStationSpatialIndex` (closed-core
    // boundary) — only the spatial
    // scheduler reads/writes them; core's deterministic tick never
    // does. Core sites that would otherwise fire a station wake push
    // `PortObservable` events onto
    // two wake channels: commit-time
    // (`CommitResult::port_observables` for the per-op apply helpers
    // in `world/mutation.rs`) and tick-time
    // (`Segment::port_observables` for the per-tick
    // `wake_station_slot_neighbors` + `wake_station` sites);
    // `SpatialSim::commit_segment_batch_paired` / `post_core` drain
    // them respectively.
    //
    // The per-station drone
    // reservoir (4 `available_*` / `in_flight_*` columns) AND the
    // `StationConfig` drone-count slice (`local_drones` /
    // `global_drones`, both `DroneModeConfig`) also live on
    // `factory_drone::SegmentStationSpatialIndex` — only the spatial
    // scheduler reads/mutates the reservoir; core's deterministic tick
    // never does. The conservation invariant
    // `available + in_flight == drone_count` is enforced by
    // the spatial-side `sanity_check_against_is_alive`.
    // Drone-count changes apply through the spatial wire op
    // (`factory_drone_protocol::SpatialSegmentOp::SetStationDroneCount`)
    // directly via the pub
    // `SpatialSim::apply_station_drone_count_change` seam — no core
    // bridging.
    /// Per-station slot state. One `StationSlots` entry per slot (live or
    /// tombstoned). Dead slots hold an empty `StationSlots::default()`.
    slot_states: Vec<StationSlots>,

    // === WARM PATH (scheduling decisions) ===
    // The per-station `coordinates`
    // and `network_ids` columns live on
    // `factory_drone::SegmentStationSpatialIndex` (closed-core
    // boundary) — only the spatial
    // scheduler reads them; core's deterministic tick never does.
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
    /// Per-slot generation counters for stale ID detection (wire ABA defense),
    /// typed as `StationGeneration` — the only in-sim producer of
    /// the stamp `CoreEffect` / `SchedulerEventKind` carriers propagate.
    generations: Vec<StationGeneration>,
    /// Min-first set of reusable slot indices.
    free_list: BTreeSet<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
}

// NOTE: `SegmentStationArrays::add` is hand-rolled (it takes 3 arguments), so
// every column named below must also appear in BOTH branches of `add` (reuse
// and append) to keep the parallel arrays in lockstep. Column drift is caught
// centrally by `TombstonedArrays::check_column_lens_against` under the
// `sanity-check` feature.
impl_tombstoned_arrays!(
    SegmentStationArrays,
    StationId,
    narrow,
    u16,
    generation = StationGeneration,
    columns = [slot_states, power_consumer_ids, configs, global_ids]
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

    /// Returns the per-slot liveness bitmap (live slots = set bits).
    /// Cross-crate readers (the spatial-side `SegmentStationSpatialIndex::sanity_check_against_is_alive`)
    /// need this to walk only live slots when asserting the
    /// conservation invariant `available + in_flight == drone_count`.
    /// Core owns liveness (the tombstone manager is here); spatial
    /// reads, never writes.
    pub fn is_alive_bitmap(&self) -> &PackedBitmap {
        &self.is_alive
    }

    /// ABA-defense gate: `true` iff `station` is still live AND its generation
    /// sidecar still matches `stamp` (the generation captured when a drone
    /// effect / scheduler event was enqueued). Both predicates are required:
    /// a tombstoned-but-not-yet-reused slot keeps its pre-tombstone generation
    /// (`generations[idx]` only bumps on REUSE), so `generation == stamp` alone
    /// would falsely match a dead slot — `is_valid` rules that out; a reused slot
    /// bumps the generation so the stamp mismatches the new occupant.
    ///
    /// Centralizes the predicate shared by the spatial-side drone apply /
    /// cancel-release seams. See `docs/claude/closed-core-boundary.md`.
    #[inline]
    pub fn station_aba_ok(&self, station: StationId, stamp: StationGeneration) -> bool {
        self.is_valid(station) && self.generation(station.idx()) == Some(stamp)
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
        power_consumer_id: PowerConsumerId,
    ) -> StationId {
        let slot_count = config.slots.len();
        let station_slots = StationSlots::new(slot_count);

        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            let local = StationId::new(reuse_idx);
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            // The `is_awake`/`wake_at_tick` reuse-branch overwrites
            // happen in `SegmentStationSpatialIndex::add`
            // (spatial-owned); `SpatialSim::commit_segment_batch_paired`
            // calls it in lockstep with this `add`.
            //
            // The same spatial-side `add` performs the reservoir
            // reuse-branch overwrites
            // (`available_*[idx] = drone_count`, `in_flight_*[idx] = 0`),
            // reading `local_drones` / `global_drones`
            // from the `StationSpec` (via `commit_segment_batch_paired`'s
            // `add_seeds` extraction).
            self.slot_states[idx] = station_slots;
            self.power_consumer_ids[idx] = power_consumer_id;
            self.configs[idx] = config;
            self.global_ids[idx] = StationRef { segment, local };
            self.dead_count -= 1;
            local
        } else {
            let idx = self.generations.len();
            let local = StationId::new(idx as u16);
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(StationGeneration::ZERO);
            // The `is_awake`/`wake_at_tick` + reservoir tail-pushes
            // happen in `SegmentStationSpatialIndex::add`
            // (spatial-owned).
            self.slot_states.push(station_slots);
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
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        // The `is_awake`/`wake_at_tick` columns live on
        // `factory_drone::SegmentStationSpatialIndex`.
        // The spatial index leaves removed slots' wake state stale
        // (no-op removal); demand-gen's explicit `is_valid` skip
        // prevents reads on tombstoned slots, and slot reuse via
        // `free_list.pop_first()` overwrites all four spatial columns
        // through the spatial-side `add` reuse branch.
        // Drop all heap owned by this slot: StationSlots' inner Vecs and
        // StationConfig.slots. `add` overwrites both on reuse.
        self.slot_states[idx] = StationSlots::default();
        self.configs[idx] = StationConfig::default();
        // After the early-return on `!is_valid`, `mark_removed` always
        // succeeds.
        self.mark_removed(id);
        if let Some(t) = tracking {
            t.mark_station_removed(self.generations.len(), id);
        }
        true
    }

    /// Returns true if any demand slot has available_to_receive >= min_batch_size.
    ///
    /// Used for the sleep decision: stations with no actionable demand sleep immediately.
    /// Uses `available_to_receive` (which accounts for `reserved_incoming`) to avoid
    /// duplicate requests for slots with in-flight deliveries. The `StationSlots`
    /// borrow is hoisted once outside the per-slot loop so the per-station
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

    // There are intentionally no `coordinates` / `set_coordinates` /
    // `network_id` accessors here (closed-core boundary) — read
    // them via `factory_drone::SegmentStationSpatialIndex` instead.
    // Likewise the reservoir accessors
    // (`available_drones` / `available_drones_for_mode` /
    // `in_flight_drones_for_mode` / `has_any_drone`) and mutators
    // (`set_drone_count` / `dispatch_drone[_for_mode]` /
    // `return_drone[_for_mode]`) live on
    // `factory_drone::SegmentStationSpatialIndex`.
    // The reservoir is consumer-domain; only the spatial
    // scheduler touches it.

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

    /// Returns one slot's currently-configured `item_type`, or `None` if
    /// the station/slot is out of range or the slot has no item type.
    ///
    /// The flight pipeline uses this to validate that an in-flight pickup
    /// still matches the slot's configuration: the queued `PortWithdraw`
    /// is type-blind (`remove_items` drains whatever the slot holds), so a
    /// flight decided against item A must be dropped if the slot was
    /// re-typed to B between the decision and the withdraw — otherwise the
    /// pickup removes B and the flight delivers it as A.
    #[inline]
    pub fn slot_item_type(&self, id: StationId, slot: StationSlotId) -> Option<ItemType> {
        self.configs
            .get(id.idx())
            .and_then(|cfg| cfg.slots.get(slot.0 as usize))
            .and_then(|slot_cfg| slot_cfg.item_type)
    }

    /// Sets the `item_type` on one slot of a station.
    ///
    /// Returns the previous `Option<ItemType>`, or `None` if the station or
    /// slot id is out of range. The connected belt buffers' filters are NOT
    /// touched here — the segment-level mutation that wraps this call is
    /// responsible for rebuilding filters via the connection-buffer pool.
    ///
    /// `pub(crate)`: the only sanctioned way to retype a slot is the
    /// scheduled mutation API (`SetStationSlotItemType` through the wire /
    /// scheduled commit path), which the core op-gate forces to be
    /// scheduled-only (`Direct` retypes are rejected). A mid-flight supplier
    /// retype is made safe by the withdraw-bounce backstop (the drone
    /// reconfiguration lock that formerly drained in-flight withdraws was
    /// removed). Bypassing the op-gate with this raw setter would
    /// reopen the 0-lead race.
    pub(crate) fn set_slot_item_type(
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
    ///
    /// `pub(crate)`: see [`Self::set_slot_item_type`] — slot retypes
    /// must go through the scheduled mutation API (the core op-gate forces
    /// scheduled-only; mid-flight safety is the withdraw-bounce backstop,
    /// not a drone lock drain).
    pub(crate) fn set_slot_mode(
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
    ///
    /// Sets the `became_non_empty` transition flag when the slot's
    /// **available-to-supply** count (`item_count - reserved_outgoing`) rises
    /// from `0` to positive — not raw `item_count`. That flag drives the
    /// downstream output-belt wake in `Segment::wake_station_slot_neighbors`,
    /// and a belt can only pull *unreserved* cargo (the supply that
    /// `fill_output_buffers_into` exposes). For an unreserved slot
    /// (`reserved_outgoing == 0`) `available == item_count`, so this matches
    /// a raw-emptiness check; it diverges only for a
    /// drone-supplier slot whose cargo is committed to a flight — this is the
    /// ADD-side half of the belt-wake pairing (the cancel-release half is
    /// `SpatialSim::cancel` → `Segment::wake_supply_slot_output_belts`).
    pub fn add_items(&mut self, station_id: StationId, slot_id: StationSlotId, quantity: u16) {
        let sl = slot_id.idx();
        if let Some(slots) = self.slot_states.get_mut(station_id.idx())
            && sl < slots.slot_count()
        {
            let supply_was_empty = slots.available_to_supply_unchecked(sl) == 0;
            slots.add_items(sl, quantity);
            if supply_was_empty && quantity > 0 {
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

    /// Releases an outgoing reservation by `quantity` WITHOUT removing
    /// items — the cross-item-withdrawal guard's release of an abandoned
    /// pickup. When a supply slot is re-typed mid-flight, the type-blind
    /// withdraw is skipped (it would otherwise drain the slot's new stock),
    /// but the flight's `reserved_outgoing` claim must still be freed.
    /// `available_to_supply` rises by `quantity`; `item_count` is untouched.
    /// A nonexistent station/slot is a silent no-op.
    pub fn release_outgoing_reservation(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        if let Some(slots) = self.slot_states.get_mut(station_id.idx()) {
            let _ = slots.clear_outgoing_reservation(slot_id.idx(), quantity);
        }
    }

    /// Removes up to `quantity` **unreserved** items for an external
    /// (non-drone) mutation. Clamps the removal against
    /// `available_to_supply` (= `item_count - reserved_outgoing`) so cargo
    /// a drone has already committed to is never drained, and removes raw
    /// items WITHOUT clearing the outgoing reservation. Contrast
    /// [`Self::remove_items`], the drone-pickup path that fulfils AND
    /// clears the reservation. Sets the `became_non_full` transition flag
    /// if the slot dropped below capacity (so input belts wake on the
    /// opened space). Returns the actual amount removed.
    ///
    /// Demand slots usually carry no outgoing reservation (so the clamp
    /// equals the raw count), but not always: a construction depot's
    /// material station reserves its **demand** slots outgoing for the
    /// one-boundary reserve→pickup window of each dispatched build kit
    /// (GH #192 P1b) — and on the cancel/deposit-back path that
    /// reservation is boundary-visible. The clamp is what keeps a
    /// player-issued removal in that window from draining a committed
    /// kit.
    pub fn remove_unreserved_items(
        &mut self,
        station_id: StationId,
        slot_id: StationSlotId,
        quantity: u16,
    ) -> u16 {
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
            let removed = quantity.min(slots.available_to_supply_unchecked(sl));
            let was_full = slots.item_count_unchecked(sl) >= capacity;
            // Plain removal: leaves `reserved_outgoing` intact.
            slots.remove_items(sl, removed);
            if was_full && slots.item_count_unchecked(sl) < capacity {
                slots.set_became_non_full(sl);
            }
            removed
        } else {
            0
        }
    }

    // There is intentionally no `awake_stations()` accessor here
    // (closed-core boundary): `is_awake` lives on
    // `factory_drone::SegmentStationSpatialIndex`, and the one
    // station-iterating consumer
    // (`factory_drone::segment_spatial_state::generate_demand_requests`)
    // iterates via `0..station_arrays().len()` with an explicit
    // `is_valid` skip + `spatial.station_index.is_awake(id)` check.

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
    /// Sets the `became_non_empty` transition flag when available-to-supply
    /// (`item_count - reserved_outgoing`) rises 0 → positive.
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
    /// per-station indirection is paid once per slot instead of twice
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
                    // Wake the output belt when AVAILABLE-to-supply
                    // (`item_count - reserved_outgoing`) rises 0 → positive,
                    // not raw `item_count`. A belt only pulls unreserved cargo;
                    // for a drone-supplier slot whose items are committed to a
                    // flight, raw `item_count` is already nonzero — a raw-count
                    // check would miss the wake and strand the freshly-drained
                    // surplus. Unreserved slots (`reserved_outgoing == 0`)
                    // behave identically (`available == item_count`).
                    let supply_was_empty = slots.available_to_supply_unchecked(sl) == 0;
                    slots.add_items_unchecked(sl, drained);
                    if supply_was_empty {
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
            // Push only UNRESERVED items. `available_to_supply =
            // item_count - reserved_outgoing` — a belt must not drain cargo
            // a drone flight has committed to (over-delivery).
            // `reserved_outgoing == 0` (the common / no-flight
            // case) ⇒ this equals the raw `item_count`. The
            // `was_full` / `became_non_full` checks below intentionally
            // stay on the RAW count (physical incoming-capacity wake).
            let current_count = slots.available_to_supply_unchecked(sl);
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

    /// Validates parallel array consistency and slot-state sanity.
    ///
    /// Substrate-only checks: length parity (`power_consumer_ids` /
    /// `configs` / `global_ids` / `slot_states`) + the per-slot
    /// slot_count parity + the inner `StationSlots::sanity_check`.
    /// The canonical length is `generations.len()` (matches `len()`).
    /// The spatial-side columns (`is_awake` / `wake_at_tick` / the 4
    /// reservoir columns) and the conservation invariant
    /// `available + in_flight == drone_count` are checked by
    /// `factory_drone::SegmentStationSpatialIndex::sanity_check_against_is_alive`
    /// (called from `SpatialSim::sanity_check` post-segment).
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        let len = self.generations.len();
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

        // Per-station slot state sanity. Only check live slots —
        // tombstoned slots' parallel rows are stale.
        for i in self.is_alive.iter_set_bits() {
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

    use super::super::config::StationSlotConfig;
    use factory_types::{PowerConsumerId, SegmentId, SlotLimitConfigId};

    /// Helper: creates a simple StationConfig with `slot_count` unconfigured slots.
    /// No drone-count parameter — drone-count config
    /// lives on `factory_drone::SegmentStationSpatialIndex`. Tests that need
    /// drone-count semantics live alongside the spatial-side methods.
    fn simple_config(slot_count: usize) -> StationConfig {
        let slots: Vec<StationSlotConfig> = (0..slot_count)
            .map(|_| StationSlotConfig::unconfigured(100))
            .collect();
        StationConfig::new(slots, SlotLimitConfigId(0))
    }

    fn test_segment_id() -> SegmentId {
        SegmentId::new(0, 0)
    }

    // ---- add() initializes all fields correctly ----

    // Wake-state and drone-reservoir initialization/dispatch/return/
    // drone-count tests live with the columns they exercise in
    // `crates/factory-drone/src/segment_station_spatial_index.rs`.
    // What lives here: tests that exercise the substrate-only
    // state (slot_states / configs / power_consumer_ids).

    #[test]
    fn segment_station_add_initializes_slots() {
        let mut arrays = SegmentStationArrays::new();
        let id = arrays.add(test_segment_id(), simple_config(3), PowerConsumerId::new(0));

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
        let id0 = arrays.add(test_segment_id(), simple_config(1), PowerConsumerId::new(0));
        let id1 = arrays.add(test_segment_id(), simple_config(1), PowerConsumerId::new(0));

        assert_eq!(id0.0, 0);
        assert_eq!(id1.0, 1);
        assert_eq!(arrays.len(), 2);
    }
}
