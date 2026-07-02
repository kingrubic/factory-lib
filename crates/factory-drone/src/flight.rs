//! In-flight drone tracking and cargo management.
//!
//! Tracks drones currently in transit between stations, including their cargo.

use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, ItemType, PowerBufferGeneration, PowerBufferId,
    RequestId, SegmentId, StationRef, StationSlotId, Ticks, TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::messages::{CancelFlightRef, FlightDirection};

// =============================================================================
// Flight Request
// =============================================================================

/// Parameters for initiating a drone flight.
///
/// **Every flight is a round-trip** — the drone departs the owner (drone
/// home), travels to the far endpoint, and returns to the owner. There are
/// no one-way bookings; `travel_ticks` is the one-way leg and the return is
/// scheduled on arrival.
///
/// **Owner-relative naming** (matches the wire [`FlightInfo`](crate::messages::FlightInfo)):
/// `owner_station` is the drone home (dispatcher) and `far_station` the
/// other endpoint, regardless of direction. Which endpoint supplies vs
/// demands the cargo is *derived* from `direction`: `Push` → owner supplies
/// (cargo owner → far); `Pull` → owner demands (cargo far → owner). See
/// [`FlightArrays`] field documentation.
pub struct FlightRequest {
    pub request_id: RequestId,
    pub direction: FlightDirection,
    /// Owner station — the drone home; it departs from and returns here.
    /// `Push` → owner is the supplier; `Pull` → owner is the demander.
    pub owner_station: StationRef,
    /// Far station — the other endpoint. `Push` → far is the demander;
    /// `Pull` → far is the supplier.
    pub far_station: StationRef,
    pub item_type: ItemType,
    pub quantity: u16,
    /// Slot at the owner station involved in the cargo move (the supplier
    /// slot for `Push`, the demander slot for `Pull`). The far-side slot is
    /// carried only on the wire (`FlightInfo.dst_slot`), never stored.
    pub owner_slot: StationSlotId,
    pub arrival_tick: Ticks,
    pub travel_ticks: Ticks,
    pub network_id: DroneNetworkId,
    pub transport_mode: TransportMode,
}

// =============================================================================
// Flight State
// =============================================================================

/// State of a drone in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum DroneFlightState {
    /// Flying to destination with cargo.
    #[default]
    Outbound,
    /// Returning to owner station.
    /// Arrival tick is stored in the `arrival_ticks` array, not here.
    Returning,
}

/// Warm-path fields `advance_flights` needs when a flight reaches the far
/// endpoint: the request to retire from `pending_dispatches` and the
/// one-way leg used to schedule the return.
#[derive(Debug, Clone, Copy)]
pub struct OutboundArrivalData {
    pub request_id: RequestId,
    pub travel_ticks: Ticks,
}

/// Observed flight state at a specific tick, suitable for rendering.
///
/// Provides position/progress information for visualizing drones in transit.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ObservedFlightState {
    /// Flight ID for correlation with rendering entities.
    pub flight_id: FlightId,
    /// Progress along flight path as [0.0, 1.0].
    /// For Outbound: 0.0 = at owner, 1.0 = at far endpoint.
    /// For Returning: 0.0 = at far endpoint, 1.0 = at owner.
    pub progress: f32,
    /// Remaining ticks until arrival (0 if already arrived).
    pub remaining_ticks: Ticks,
    /// Current flight state.
    pub state: DroneFlightState,
    /// Origin station for the current leg. Outbound: owner (drone
    /// home); Returning: the far endpoint.
    pub origin: StationRef,
    /// Destination station for the current leg. Outbound: the far
    /// endpoint; Returning: owner.
    pub destination: StationRef,
    /// Item type being carried.
    pub item_type: ItemType,
    /// Quantity being carried.
    pub quantity: u16,
}

/// One cancelled flight from
/// [`FlightArrays::cleanup_for_removed_station`].
///
/// The disposition (which removal branch ran) drives the
/// network-side decision of which segments need a `DemandExpired`
/// emission to clear the demander's reservation — see
/// [`crate::network::DroneNetwork::cleanup_for_removed_station`].
#[derive(Debug, Clone, Copy)]
pub struct FlightCleanupEntry {
    /// Network-local identifier of the cancelled flight. Carried so
    /// the wire-side [`crate::messages::DemandExpired`] can
    /// name the affected flight; per-segment apply queues key drop
    /// operations on `(network_id, flight_id)`.
    pub flight_id: FlightId,
    /// The cancelled request.
    pub request_id: RequestId,
    /// Segment of the destination demander. For Outbound dispositions
    /// (`OwnerKilledOutbound`, `Converted`) the demander's
    /// `pending_requests` reservation is still live and the
    /// network-level cleanup emits a `DemandExpired` to this segment
    /// to release it. For `OwnerKilledReturning`, the cargo has
    /// already been delivered and this field is informational only.
    pub demander_segment: SegmentId,
    /// Network the cancelled flight belonged to. Carried so the
    /// [`CancelOp`](crate::messages::CancelOp) payload can name
    /// its source network.
    pub network_id: DroneNetworkId,
    /// New `arrival_tick` set by the cleanup pass when the flight is
    /// converted to Returning (i.e. `disposition ==
    /// FlightCleanupDisposition::Converted`). The drone goes home
    /// empty along the original owner→destination travel time, so
    /// this is `current_tick + travel_ticks` where `travel_ticks` is
    /// the half-trip duration originally booked. Meaningful only for
    /// `Converted`; zero / undefined for the kill dispositions.
    pub new_return_tick: Ticks,
    /// Disposition: how the flight was resolved by the cleanup pass.
    pub disposition: FlightCleanupDisposition,
    /// Self-contained flight identity for the cancel lane.
    /// Composed here, where the
    /// authoritative `FlightArrays` row is live, so it equals what the
    /// render-only `active_flights[(net,fid)].flight` held —
    /// `FlightInfo.{src.segment, dst.segment, src.local,
    /// transport_mode}` — and `SpatialSim::cancel` need not read that
    /// registry. Every cleanup entry *is* a flight ⇒ unconditional.
    pub flight: CancelFlightRef,
    /// Owner slot the cargo is redeposited to on a carry-home
    /// (`FlightInfo.src_slot`), read off the live flight row. Carry-home
    /// fires only for a `Converted` PUSH, where the owner *is* the supplier,
    /// so this is the slot the cargo was withdrawn from. The carry-home
    /// redirect returns the cargo to `(flight.src_station, owner_slot)`; the
    /// `DroneNetwork` deliberately exposes no flight-row accessor, so this
    /// (with `item_type`/`quantity`) is captured here for the
    /// `SpatialSim` carry-home composer.
    pub owner_slot: StationSlotId,
    /// Item type carried (`FlightInfo.item_type`) — carry-home / drop data.
    pub item_type: ItemType,
    /// Quantity carried (`FlightInfo.quantity`) — carry-home / drop data.
    pub quantity: u16,
}

/// How [`FlightArrays::cleanup_for_removed_station`] resolved a
/// flight that touched the removed station.
///
/// Internal — the wire-side counterpart is
/// [`crate::messages::FlightDisposition`], which is a superset
/// (it adds `AgedOut` for pre-dispatch / age-based expiries that have
/// no flight to clean up). `cleanup_for_removed_station` only ever
/// returns one of the three variants below.
///
/// The owner is stored directly (`owner_stations`); the far endpoint is
/// `far_stations`. The cleanup pass compares the removed station against
/// each directly — no direction-keyed owner derivation.
///
/// * `OwnerKilledOutbound` — the removed station was the flight's
///   owner (drone home), flight was Outbound at removal: slot freed;
///   no `DroneReturn` will fire; the demander's reservation is still
///   live and the network layer must emit `DemandExpired` to release
///   it.
/// * `OwnerKilledReturning` — the removed station was the flight's
///   owner, flight was already Returning: slot freed. Whether cargo is
///   still aboard is **direction-dependent** — for **PUSH** the delivery
///   deposit already fired (delivered) on the outbound leg, so the return
///   is empty; for **PULL** the loaded leg *is* the return (picked up at
///   the far supplier, flying the cargo home), and a PUSH return can also
///   carry a carry-home / retype redirect. When such a
///   cargo-bearing deposit targets the removed owner it ABA-skips and the
///   cargo is lost — the driver emits an observational `CargoDropped`
///   (cases C/G); a genuinely-empty PUSH return (case E)
///   needs no action.
/// * `Converted` — the far endpoint (`far_station`, the non-owner side)
///   matched the removed station while the flight was Outbound:
///   the flight is converted to Returning so the drone goes home
///   empty, the cargo never arrives, and the network layer emits
///   `DemandExpired` to release the demander's reservation. The
///   legitimate `DroneReturn` at the new `arrival_tick` still fires
///   for the owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlightCleanupDisposition {
    OwnerKilledOutbound,
    OwnerKilledReturning,
    Converted,
}

// =============================================================================
// FlightArrays - SoA Storage
// =============================================================================

/// SoA (Structure-of-Arrays) storage for in-flight drones.
/// Indexed by FlightId.
#[derive(Debug, Default, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FlightArrays {
    // === HOT PATH (checked every tick) ===
    /// Tick when this flight arrives at destination (outbound) or owner (returning).
    arrival_ticks: Vec<Ticks>,
    /// Is this flight slot active?
    is_active: Vec<bool>,
    /// Current state of the flight.
    states: Vec<DroneFlightState>,

    // === WARM PATH (on arrival) ===
    /// Request ID that initiated this flight (for matching deliveries to pending requests).
    request_ids: Vec<RequestId>,
    /// One-way travel time in ticks (for return journey calculation).
    travel_ticks: Vec<Ticks>,
    /// Cargo direction. The owner endpoint is stored directly in
    /// `owner_stations`; `directions` recovers which cargo role each
    /// endpoint plays (per `docs/claude/drone-subsystem.md`
    /// §"Owner-relative naming"): `Push` → owner supplies, `far` demands;
    /// `Pull` → owner demands, `far` supplies.
    directions: Vec<FlightDirection>,
    /// Owner station — the drone home (dispatcher). The drone departs from
    /// and returns here. `Push` → supplier; `Pull` → demander.
    owner_stations: Vec<StationRef>,
    /// Far station — the other endpoint. `Push` → demander; `Pull` →
    /// supplier.
    far_stations: Vec<StationRef>,
    /// Item type being carried.
    item_types: Vec<ItemType>,
    /// Quantity being carried.
    quantities: Vec<u16>,
    /// Owner-side slot for the cargo move (`FlightInfo.src_slot`). The
    /// far-side slot rides only on the wire (`FlightInfo.dst_slot`) and is
    /// never stored — the sole storage reader is the carry-home redirect,
    /// which returns cargo to the owner.
    owner_slots: Vec<StationSlotId>,
    /// Network this flight belongs to.
    network_ids: Vec<DroneNetworkId>,
    /// Transport mode used for this flight (Local or Global).
    transport_modes: Vec<TransportMode>,
    /// The committed trip-energy drain target (GH #191): the power
    /// buffer in the owner's segment this flight's `reserved_energy`
    /// drains from at dispatch. `PowerBufferId::NONE` = unpowered trip.
    /// Written by the server's flight commit
    /// (`stamp_power_source`, after the gate passes) — `start_flight`
    /// initializes it `NONE`; read (with the two columns below) by the
    /// server-only power-drain-ledger restore rebuild. Rides the
    /// hashed/saved `DroneNetwork` archive like every column here.
    power_sources: Vec<PowerBufferId>,
    /// The drain target's ABA generation claim, stamped with
    /// `power_sources`.
    power_source_generations: Vec<PowerBufferGeneration>,
    /// The stamped trip energy (`FlightInfo.energy_cost` at commit) —
    /// the ledger rebuild's per-flight amount. `0` for unpowered trips.
    reserved_energies: Vec<CompactEnergy>,

    // === FREE LIST ===
    /// Reusable flight slot indices.
    free_slots: Vec<FlightId>,
}

impl FlightArrays {
    /// Creates a new empty flight arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of flight slots (including inactive).
    pub fn capacity(&self) -> usize {
        self.is_active.len()
    }

    /// Returns the number of active flights.
    pub fn active_count(&self) -> usize {
        self.is_active.iter().filter(|&&a| a).count()
    }

    /// Starts a new flight and returns its ID.
    pub fn start_flight(&mut self, req: FlightRequest) -> FlightId {
        // Reuse a free slot if available
        if let Some(id) = self.free_slots.pop() {
            let idx = id.0 as usize;
            self.arrival_ticks[idx] = req.arrival_tick;
            self.is_active[idx] = true;
            self.states[idx] = DroneFlightState::Outbound;
            self.request_ids[idx] = req.request_id;
            self.travel_ticks[idx] = req.travel_ticks;
            self.directions[idx] = req.direction;
            self.owner_stations[idx] = req.owner_station;
            self.far_stations[idx] = req.far_station;
            self.item_types[idx] = req.item_type;
            self.quantities[idx] = req.quantity;
            self.owner_slots[idx] = req.owner_slot;
            self.network_ids[idx] = req.network_id;
            self.transport_modes[idx] = req.transport_mode;
            self.power_sources[idx] = PowerBufferId::NONE;
            self.power_source_generations[idx] = PowerBufferGeneration::ZERO;
            self.reserved_energies[idx] = 0;
            return id;
        }

        // Allocate a new slot
        let id = FlightId(self.is_active.len() as u32);
        self.arrival_ticks.push(req.arrival_tick);
        self.is_active.push(true);
        self.states.push(DroneFlightState::Outbound);
        self.request_ids.push(req.request_id);
        self.travel_ticks.push(req.travel_ticks);
        self.directions.push(req.direction);
        self.owner_stations.push(req.owner_station);
        self.far_stations.push(req.far_station);
        self.item_types.push(req.item_type);
        self.quantities.push(req.quantity);
        self.owner_slots.push(req.owner_slot);
        self.network_ids.push(req.network_id);
        self.transport_modes.push(req.transport_mode);
        self.power_sources.push(PowerBufferId::NONE);
        self.power_source_generations
            .push(PowerBufferGeneration::ZERO);
        self.reserved_energies.push(0);
        id
    }

    /// Returns whether a flight is active.
    pub fn is_active(&self, id: FlightId) -> bool {
        self.is_active.get(id.0 as usize).copied().unwrap_or(false)
    }

    /// Returns the state of a flight.
    pub fn state(&self, id: FlightId) -> Option<DroneFlightState> {
        if !self.is_active(id) {
            return None;
        }
        self.states.get(id.0 as usize).copied()
    }

    /// Sets the state of a flight.
    pub fn set_state(&mut self, id: FlightId, state: DroneFlightState) {
        if let Some(slot) = self.states.get_mut(id.0 as usize) {
            *slot = state;
        }
    }

    /// Returns the arrival tick for a flight.
    pub fn arrival_tick(&self, id: FlightId) -> Option<Ticks> {
        if !self.is_active(id) {
            return None;
        }
        self.arrival_ticks.get(id.0 as usize).copied()
    }

    /// Sets the arrival tick for a flight (used when transitioning to Returning).
    pub fn set_arrival_tick(&mut self, id: FlightId, tick: Ticks) {
        if let Some(slot) = self.arrival_ticks.get_mut(id.0 as usize) {
            *slot = tick;
        }
    }

    /// Returns the one-way travel time in ticks for a flight.
    pub fn travel_ticks(&self, id: FlightId) -> Option<Ticks> {
        if !self.is_active(id) {
            return None;
        }
        self.travel_ticks.get(id.0 as usize).copied()
    }

    /// Stamps the committed trip-energy drain target onto a flight row
    /// (GH #191). Sole caller: the server's flight commit
    /// (`SpatialSim::enqueue_outputs` Pass 1), after the power gate
    /// passes — one authoritative read of the live `power_source` link
    /// at the commit position, never re-derived later.
    pub(crate) fn stamp_power_source(
        &mut self,
        id: FlightId,
        buffer: PowerBufferId,
        generation: PowerBufferGeneration,
        reserved_energy: CompactEnergy,
    ) {
        let idx = id.0 as usize;
        if !self.is_active(id) || idx >= self.power_sources.len() {
            return;
        }
        self.power_sources[idx] = buffer;
        self.power_source_generations[idx] = generation;
        self.reserved_energies[idx] = reserved_energy;
    }

    /// Ledger-rebuild projection (GH #191): every active,
    /// still-`Outbound` flight with a stamped (non-`NONE`) drain
    /// target, as `(request_id, owner_segment, buffer, amount,
    /// dispatch_tick)` — `dispatch_tick` is derived as
    /// `arrival_tick − travel_ticks` (an `Outbound` row's arrival is
    /// the far-endpoint arrival, one leg after dispatch). The
    /// server-only power-drain ledger rebuilds from these stamps at
    /// restore, **never** from the live (mutable) `power_source` link.
    ///
    /// Non-`Outbound` rows are skipped. For a normally-`Returning` flight
    /// this is exact: its drain fired at `dispatch_tick` (well past), so
    /// the live charge already reflects it. The one bounded exception is a
    /// `Converted` flight (far station removed mid-outbound → now
    /// `Returning`) whose queued drain has NOT yet fired: conversion
    /// rewrote `arrival_ticks` to the return-home arrival, so the original
    /// `dispatch_tick` is no longer recoverable here to re-ledger it (there
    /// is no stored dispatch-tick column). A restore inside the small
    /// `[convert, dispatch_tick)` window therefore under-reserves that
    /// buffer until the queued drain fires — bounded, self-correcting (the
    /// apply-time drain clamps to available charge: no negative, no crash),
    /// and server-only (scheduling advisory, off the lockstep wire), so it
    /// is left as-is rather than paying a new SoA/save column to close it.
    pub(crate) fn power_ledger_entries(
        &self,
    ) -> impl Iterator<Item = (RequestId, SegmentId, PowerBufferId, CompactEnergy, Ticks)> + '_
    {
        (0..self.is_active.len()).filter_map(move |idx| {
            if !self.is_active[idx]
                || self.states[idx] != DroneFlightState::Outbound
                || self.power_sources[idx].is_none()
            {
                return None;
            }
            let dispatch_tick = self.arrival_ticks[idx].wrapping_sub(self.travel_ticks[idx]);
            Some((
                self.request_ids[idx],
                self.owner_stations[idx].segment,
                self.power_sources[idx],
                self.reserved_energies[idx],
                dispatch_tick,
            ))
        })
    }

    /// Internal: segment of the demander endpoint (where cargo is
    /// delivered) for an index. Owner-relative storage keeps the owner and
    /// far endpoints directly; the demander is the one role that must be
    /// derived from direction — `Push` delivers to `far`, `Pull` delivers
    /// to `owner`. Used to route a `DemandExpired` that releases the
    /// demander's reservation. Caller must ensure the index is in bounds.
    fn demander_segment_at(&self, idx: usize) -> SegmentId {
        match self.directions[idx] {
            FlightDirection::Push => self.far_stations[idx].segment,
            FlightDirection::Pull => self.owner_stations[idx].segment,
        }
    }

    /// Internal: compose the self-contained [`CancelFlightRef`] for an
    /// index. `src` = the owner endpoint (`owner_stations` —
    /// `FlightInfo.src`); `dst` = the far endpoint (`far_stations` —
    /// `FlightInfo.dst`). This is byte-identical to what the render-only
    /// `active_flights[(net,fid)].flight` `FlightInfo` held: that
    /// `FlightInfo` was built by `DroneNetwork::fulfill_demand` from the
    /// same owner/far endpoints, and these arrays are immutable after
    /// dispatch (`Converted` mutates only `states`/`arrival_ticks`).
    /// Caller must ensure the slot is active; index in bounds.
    fn cancel_flight_ref_at(&self, idx: usize) -> CancelFlightRef {
        CancelFlightRef {
            src_segment: self.owner_stations[idx].segment,
            dst_segment: self.far_stations[idx].segment,
            src_station: self.owner_stations[idx].local,
            transport_mode: self.transport_modes[idx],
            direction: self.directions[idx],
        }
    }

    /// Processes arrivals for the current tick.
    /// Returns a list of flights that have arrived at their destination (outbound).
    pub fn process_outbound_arrivals(&mut self, current_tick: Ticks) -> Vec<FlightId> {
        let mut arrived = Vec::new();

        for i in 0..self.is_active.len() {
            if !self.is_active[i] {
                continue;
            }
            if self.states[i] != DroneFlightState::Outbound {
                continue;
            }
            if self.arrival_ticks[i] <= current_tick {
                arrived.push(FlightId(i as u32));
            }
        }

        arrived
    }

    /// Processes return arrivals for the current tick. Returns the IDs of
    /// drones that have returned to their owner; the caller frees each slot
    /// via [`Self::complete_flight`]. Per-segment side-effects were already
    /// applied from the `FlightInfo` apply queue, so no cargo/owner data is
    /// surfaced here.
    pub fn process_return_arrivals(&self, current_tick: Ticks) -> Vec<FlightId> {
        let mut completed = Vec::new();

        for i in 0..self.is_active.len() {
            if !self.is_active[i] {
                continue;
            }
            if self.states[i] == DroneFlightState::Returning
                && self.arrival_ticks[i] <= current_tick
            {
                completed.push(FlightId(i as u32));
            }
        }

        completed
    }

    /// Completes a flight, freeing its slot for reuse.
    pub fn complete_flight(&mut self, id: FlightId) {
        let idx = id.0 as usize;
        if idx >= self.is_active.len() {
            return;
        }
        if self.is_active[idx] {
            self.is_active[idx] = false;
            self.free_slots.push(id);
        }
    }

    /// Cleans up flights touching a removed station per the
    /// station-removal contract. The owner is stored directly
    /// (`owner_stations`); the far endpoint is `far_stations`:
    ///
    /// * **Owner == removed (Outbound):** the drone has no home left.
    ///   `complete_flight` frees the slot; cargo is silently lost —
    ///   the supplier already decremented its inventory at dispatch
    ///   time, so this is a one-sided loss rather than a double-spend.
    ///   No `DroneReturn` will fire (slot is freed). The demander's
    ///   reservation is still live; the caller emits `DemandExpired`
    ///   to release it.
    /// * **Owner == removed (Returning):** cargo was already
    ///   delivered (that's how the flight became Returning), so the
    ///   demander's pending entry is already cleared. Slot freed,
    ///   no further action needed.
    /// * **State == Outbound and non-owner endpoint == removed:** the
    ///   drone is mid-trip but the supplier or destination (whichever
    ///   isn't the drone home) is gone. Convert the flight to
    ///   `Returning`, set the new `arrival_tick` to
    ///   `current_tick + travel_ticks` (one full one-way trip back
    ///   to the owner — same accounting `advance_flights` uses for
    ///   normal returns). The drone goes home empty; cargo in flight
    ///   is lost. The owner's `available_drones` will increment when
    ///   `DroneReturn` fires at the new arrival_tick, so the in-flight
    ///   counter stays consistent. The caller emits `DemandExpired`
    ///   to release the demander's reservation since the cargo will
    ///   not arrive.
    /// * **State == Returning** with non-owner endpoint matching:
    ///   no-op. The drone is already going home; the non-owner
    ///   endpoint is post-delivery and the owner is what matters.
    ///
    /// Returns one [`FlightCleanupEntry`] per killed-or-converted
    /// flight, in flight-id order, carrying the disposition that
    /// drives the network-level `DemandExpired` decision.
    pub fn cleanup_for_removed_station(
        &mut self,
        removed: StationRef,
        current_tick: Ticks,
    ) -> Vec<FlightCleanupEntry> {
        let mut cancelled = Vec::new();
        for i in 0..self.is_active.len() {
            if !self.is_active[i] {
                continue;
            }
            let id = FlightId(i as u32);
            if self.owner_stations[i] == removed {
                let disposition = match self.states[i] {
                    DroneFlightState::Outbound => FlightCleanupDisposition::OwnerKilledOutbound,
                    DroneFlightState::Returning => FlightCleanupDisposition::OwnerKilledReturning,
                };
                let flight = self.cancel_flight_ref_at(i);
                cancelled.push(FlightCleanupEntry {
                    flight_id: id,
                    request_id: self.request_ids[i],
                    demander_segment: self.demander_segment_at(i),
                    network_id: self.network_ids[i],
                    new_return_tick: 0,
                    disposition,
                    flight,
                    owner_slot: self.owner_slots[i],
                    item_type: self.item_types[i],
                    quantity: self.quantities[i],
                });
                self.is_active[i] = false;
                self.free_slots.push(id);
                continue;
            }
            // Owner already handled above (and `continue`d), so the only way
            // the far endpoint is the removed one is `far_stations[i]`.
            if self.states[i] == DroneFlightState::Outbound && self.far_stations[i] == removed {
                let new_arrival = current_tick.wrapping_add(self.travel_ticks[i]);
                let flight = self.cancel_flight_ref_at(i);
                cancelled.push(FlightCleanupEntry {
                    flight_id: id,
                    request_id: self.request_ids[i],
                    demander_segment: self.demander_segment_at(i),
                    network_id: self.network_ids[i],
                    new_return_tick: new_arrival,
                    disposition: FlightCleanupDisposition::Converted,
                    flight,
                    owner_slot: self.owner_slots[i],
                    item_type: self.item_types[i],
                    quantity: self.quantities[i],
                });
                self.states[i] = DroneFlightState::Returning;
                self.arrival_ticks[i] = new_arrival;
            }
        }
        cancelled
    }

    /// Returns all active flight IDs.
    pub fn active_flights(&self) -> Vec<FlightId> {
        self.is_active
            .iter()
            .enumerate()
            .filter(|(_, active)| **active)
            .map(|(i, _)| FlightId(i as u32))
            .collect()
    }

    /// Returns the request ID for this flight, or `None` if inactive.
    /// Used by `retire_rejected_flight` to validate `(flight_id,
    /// request_id)` before freeing a reusable slot.
    pub fn request_id(&self, id: FlightId) -> Option<RequestId> {
        if !self.is_active(id) {
            return None;
        }
        self.request_ids.get(id.0 as usize).copied()
    }

    /// Returns the warm-path fields `advance_flights` needs for an active
    /// flight, or `None` if inactive. Both are set atomically by
    /// `start_flight()`.
    pub fn outbound_arrival_data(&self, id: FlightId) -> Option<OutboundArrivalData> {
        let idx = id.0 as usize;
        if !self.is_active.get(idx).copied().unwrap_or(false) {
            return None;
        }
        Some(OutboundArrivalData {
            request_id: self.request_ids[idx],
            travel_ticks: self.travel_ticks[idx],
        })
    }

    // === Sanity Checking ===

    /// Validates parallel array consistency and active flight invariants.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        let len = self.is_active.len();
        debug_assert_eq!(
            self.arrival_ticks.len(),
            len,
            "arrival_ticks length mismatch"
        );
        debug_assert_eq!(self.states.len(), len, "states length mismatch");
        debug_assert_eq!(self.request_ids.len(), len, "request_ids length mismatch");
        debug_assert_eq!(self.travel_ticks.len(), len, "travel_ticks length mismatch");
        debug_assert_eq!(self.directions.len(), len, "directions length mismatch");
        debug_assert_eq!(
            self.owner_stations.len(),
            len,
            "owner_stations length mismatch"
        );
        debug_assert_eq!(self.far_stations.len(), len, "far_stations length mismatch");
        debug_assert_eq!(self.item_types.len(), len, "item_types length mismatch");
        debug_assert_eq!(self.quantities.len(), len, "quantities length mismatch");
        debug_assert_eq!(self.owner_slots.len(), len, "owner_slots length mismatch");
        debug_assert_eq!(self.network_ids.len(), len, "network_ids length mismatch");
        debug_assert_eq!(
            self.transport_modes.len(),
            len,
            "transport_modes length mismatch"
        );

        // Free slots must reference valid inactive indices
        for &free_id in &self.free_slots {
            let idx = free_id.0 as usize;
            debug_assert!(idx < len, "free slot index {idx} out of bounds (len={len})");
            debug_assert!(
                !self.is_active[idx],
                "free slot index {idx} is still active"
            );
        }

        // Active flights must have non-zero quantities
        for i in 0..len {
            if self.is_active[i] {
                debug_assert!(
                    self.quantities[i] > 0,
                    "active flight {i} has zero quantity"
                );
            }
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self) {}

    // === Observation API (for rendering) ===

    /// Observe a single flight's state at the current tick.
    ///
    /// Computes progress based on elapsed time vs travel time. Does not modify
    /// any flight state - this is a pure observation.
    ///
    /// # Arguments
    /// * `id` - Flight to observe
    /// * `current_tick` - Current simulation tick
    ///
    /// # Returns
    /// `None` if flight is not active, otherwise the observed state.
    pub fn observe_at(&self, id: FlightId, current_tick: Ticks) -> Option<ObservedFlightState> {
        let idx = id.0 as usize;
        if !self.is_active.get(idx).copied().unwrap_or(false) {
            return None;
        }

        let arrival_tick = self.arrival_ticks[idx];
        let travel_ticks = self.travel_ticks[idx];
        let state = self.states[idx];

        // Calculate remaining ticks and progress
        let remaining_ticks = arrival_tick.saturating_sub(current_tick);
        let progress = if travel_ticks == 0 {
            1.0
        } else {
            let elapsed = travel_ticks.saturating_sub(remaining_ticks);
            (elapsed as f32 / travel_ticks as f32).clamp(0.0, 1.0)
        };

        // Determine origin and destination based on flight state.
        // The drone's physical path is `owner → far → owner`; both endpoints
        // are stored directly.
        let owner = self.owner_stations[idx];
        let far_endpoint = self.far_stations[idx];
        let (origin, destination) = match state {
            DroneFlightState::Outbound => (owner, far_endpoint),
            DroneFlightState::Returning => (far_endpoint, owner),
        };

        Some(ObservedFlightState {
            flight_id: id,
            progress,
            remaining_ticks,
            state,
            origin,
            destination,
            item_type: self.item_types[idx],
            quantity: self.quantities[idx],
        })
    }

    /// Observe all active flights at the current tick.
    ///
    /// Efficiently iterates over all active flights and returns their observed states.
    ///
    /// # Arguments
    /// * `current_tick` - Current simulation tick
    ///
    /// # Returns
    /// Vector of observed states for all active flights.
    pub fn observe_all(&self, current_tick: Ticks) -> Vec<ObservedFlightState> {
        self.is_active
            .iter()
            .enumerate()
            .filter_map(|(i, &active)| {
                if active {
                    self.observe_at(FlightId(i as u32), current_tick)
                } else {
                    None
                }
            })
            .collect()
    }

    /// Observe flights by their IDs at the current tick.
    ///
    /// # Arguments
    /// * `ids` - Flight IDs to observe
    /// * `current_tick` - Current simulation tick
    ///
    /// # Returns
    /// Vector of observed states (inactive flights are skipped).
    pub fn observe_batch(&self, ids: &[FlightId], current_tick: Ticks) -> Vec<ObservedFlightState> {
        ids.iter()
            .filter_map(|&id| self.observe_at(id, current_tick))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{RequestId, SegmentId, StationId};

    /// Helper to create a StationRef for tests.
    fn station(segment: usize, local: u16) -> StationRef {
        StationRef {
            segment: SegmentId::new(segment as u16, 0),
            local: StationId::new(local),
        }
    }

    #[test]
    fn start_and_complete_flight() {
        let mut flights = FlightArrays::new();

        // Pull: owner (drone home) is the demander; far is the supplier.
        let id = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 1),
            item_type: 1,
            quantity: 100,
            owner_slot: StationSlotId(0),
            arrival_tick: 10,
            travel_ticks: 1,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        assert!(flights.is_active(id));
        assert_eq!(flights.state(id), Some(DroneFlightState::Outbound));
        assert_eq!(flights.arrival_tick(id), Some(10));
        assert_eq!(flights.active_count(), 1);

        flights.complete_flight(id);
        assert!(!flights.is_active(id));
        assert_eq!(flights.active_count(), 0);
    }

    #[test]
    fn slot_reuse() {
        let mut flights = FlightArrays::new();

        let id1 = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 1),
            item_type: 1,
            quantity: 100,
            owner_slot: StationSlotId(0),
            arrival_tick: 10,
            travel_ticks: 1,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        flights.complete_flight(id1);

        // Next flight should reuse the same slot
        let id2 = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 2),
            far_station: station(0, 3),
            item_type: 2,
            quantity: 200,
            owner_slot: StationSlotId(0),
            arrival_tick: 20,
            travel_ticks: 1,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        assert_eq!(id1.0, id2.0); // Same slot reused
        assert_eq!(flights.capacity(), 1); // No new allocation
    }

    #[test]
    fn process_arrivals() {
        let mut flights = FlightArrays::new();

        // Create three flights with different arrival times
        let _id1 = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 1),
            item_type: 1,
            quantity: 100,
            owner_slot: StationSlotId(0),
            arrival_tick: 5,
            travel_ticks: 1,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        let _id2 = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 2),
            item_type: 2,
            quantity: 200,
            owner_slot: StationSlotId(0),
            arrival_tick: 10,
            travel_ticks: 1,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        let _id3 = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 3),
            item_type: 3,
            quantity: 300,
            owner_slot: StationSlotId(0),
            arrival_tick: 15,
            travel_ticks: 1,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        // At tick 7, only id1 should have arrived
        let arrived = flights.process_outbound_arrivals(7);
        assert_eq!(arrived.len(), 1);

        // At tick 12, id1 and id2 should have arrived
        let arrived = flights.process_outbound_arrivals(12);
        assert_eq!(arrived.len(), 2);
    }

    #[test]
    fn travel_ticks_stored_and_retrieved() {
        let mut flights = FlightArrays::new();

        // Create flight with specific travel_ticks
        let id = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 1),
            item_type: 1,
            quantity: 100,
            owner_slot: StationSlotId(0),
            arrival_tick: 10,
            travel_ticks: 5,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        // Verify travel_ticks is stored correctly
        assert_eq!(flights.travel_ticks(id), Some(5));

        // Verify travel_ticks survives state transitions
        flights.set_state(id, DroneFlightState::Returning);
        assert_eq!(flights.travel_ticks(id), Some(5));

        // Verify travel_ticks returns None for inactive flight
        flights.complete_flight(id);
        assert_eq!(flights.travel_ticks(id), None);
    }

    // =========================================================================
    // Observation Edge-Case Tests
    // =========================================================================

    #[test]
    fn observe_at_progress_0_50_100() {
        let mut flights = FlightArrays::new();

        // Flight starts at tick 0, arrives at tick 100, travel_ticks = 100.
        let id = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 2),
            far_station: station(0, 1),
            item_type: 1,
            quantity: 50,
            owner_slot: StationSlotId(0),
            arrival_tick: 100,
            travel_ticks: 100,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        // 0% progress: observe at the departure tick (tick 0).
        let obs = flights.observe_at(id, 0).unwrap();
        assert_eq!(obs.progress, 0.0);
        assert_eq!(obs.remaining_ticks, 100);

        // 50% progress: observe at the midpoint (tick 50).
        let obs = flights.observe_at(id, 50).unwrap();
        assert!((obs.progress - 0.5).abs() < f32::EPSILON);
        assert_eq!(obs.remaining_ticks, 50);

        // 100% progress: observe at arrival (tick 100).
        let obs = flights.observe_at(id, 100).unwrap();
        assert_eq!(obs.progress, 1.0);
        assert_eq!(obs.remaining_ticks, 0);
    }

    #[test]
    fn observe_at_returns_none_for_inactive_slot() {
        let mut flights = FlightArrays::new();

        let id = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 1),
            item_type: 1,
            quantity: 10,
            owner_slot: StationSlotId(0),
            arrival_tick: 10,
            travel_ticks: 10,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        // Active flight is observable.
        assert!(flights.observe_at(id, 0).is_some());

        // Complete it, making the slot inactive.
        flights.complete_flight(id);

        // Inactive slot returns None.
        assert!(flights.observe_at(id, 5).is_none());

        // Also test an ID that was never allocated.
        assert!(flights.observe_at(FlightId(999), 0).is_none());
    }

    #[test]
    fn observe_at_returning_swaps_origin_and_destination() {
        let mut flights = FlightArrays::new();

        // Push: owner (drone home) is the supplier; far endpoint is the
        // demander. Drone path is `home → far → home`.
        let home = station(0, 1);
        let far = station(0, 2);

        let id = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Push,
            owner_station: home,
            far_station: far,
            item_type: 1,
            quantity: 10,
            owner_slot: StationSlotId(0),
            arrival_tick: 50,
            travel_ticks: 50,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        // Outbound: drone leaves home heading to far.
        let obs = flights.observe_at(id, 0).unwrap();
        assert_eq!(obs.origin, home);
        assert_eq!(obs.destination, far);
        assert_eq!(obs.state, DroneFlightState::Outbound);

        // Transition to Returning and set a new arrival tick for the return leg.
        flights.set_state(id, DroneFlightState::Returning);
        flights.set_arrival_tick(id, 100);

        // Returning: drone leaves far heading home.
        let obs = flights.observe_at(id, 50).unwrap();
        assert_eq!(obs.origin, far);
        assert_eq!(obs.destination, home);
        assert_eq!(obs.state, DroneFlightState::Returning);
    }

    // =========================================================================
    // Arrival-Processing Filtering Tests
    // =========================================================================

    #[test]
    fn process_outbound_arrivals_ignores_returning_flights() {
        let mut flights = FlightArrays::new();

        // Flight 1: Outbound, arrives at tick 5.
        let id1 = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 1),
            item_type: 1,
            quantity: 10,
            owner_slot: StationSlotId(0),
            arrival_tick: 5,
            travel_ticks: 5,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        // Flight 2: Also arrives at tick 5, but transition it to Returning.
        let id2 = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 2),
            item_type: 2,
            quantity: 20,
            owner_slot: StationSlotId(0),
            arrival_tick: 5,
            travel_ticks: 5,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });
        flights.set_state(id2, DroneFlightState::Returning);

        // At tick 10, only flight 1 (Outbound) should be returned.
        let arrived = flights.process_outbound_arrivals(10);
        assert_eq!(arrived.len(), 1);
        assert_eq!(arrived[0], id1);
    }

    #[test]
    fn process_return_arrivals_ignores_outbound_flights() {
        let mut flights = FlightArrays::new();

        // Flight 1: Outbound, arrives at tick 5 -- should NOT appear.
        let _id1 = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 1),
            item_type: 1,
            quantity: 10,
            owner_slot: StationSlotId(0),
            arrival_tick: 5,
            travel_ticks: 5,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        // Flight 2: Transition to Returning, arrives at tick 5.
        let id2 = flights.start_flight(FlightRequest {
            request_id: RequestId::new(0, 0, 0),
            direction: FlightDirection::Pull,
            owner_station: station(0, 0),
            far_station: station(0, 2),
            item_type: 2,
            quantity: 20,
            owner_slot: StationSlotId(0),
            arrival_tick: 5,
            travel_ticks: 5,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });
        flights.set_state(id2, DroneFlightState::Returning);

        // At tick 10, only flight 2 (Returning) should be completed.
        let completed = flights.process_return_arrivals(10);
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0], id2);
    }

    /// Owner-removal kills the flight slot. The drone has no home left;
    /// cargo (if Outbound) is silently lost. Returns the request_id so
    /// the caller can prune `pending_dispatches`. Push setup: owner is
    /// the supplier (`owner_station`).
    #[test]
    fn cleanup_for_removed_station_owner_kills_flight() {
        let mut flights = FlightArrays::new();
        let owner = station(0, 0);
        let request_id = RequestId::new(0, 0, 42);
        let id = flights.start_flight(FlightRequest {
            request_id,
            direction: FlightDirection::Push,
            owner_station: owner,
            far_station: station(0, 2),
            item_type: 1,
            quantity: 5,
            owner_slot: StationSlotId(0),
            arrival_tick: 10,
            travel_ticks: 5,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });
        assert!(flights.is_active(id));

        let cancelled = flights.cleanup_for_removed_station(owner, 7);

        assert_eq!(cancelled.len(), 1);
        assert_eq!(cancelled[0].request_id, request_id);
        assert_eq!(
            cancelled[0].disposition,
            FlightCleanupDisposition::OwnerKilledOutbound
        );
        // demander_segment is the far endpoint's segment (Push delivers to
        // far), which is alive even when the owner is removed; the network
        // layer uses it to route a `DemandExpired` to the demander.
        assert!(!flights.is_active(id));
        assert_eq!(flights.active_count(), 0);
    }

    /// Outbound Pull flight whose supplier (the far endpoint under Pull)
    /// is removed converts to `Returning` and the new arrival_tick is
    /// `current_tick + travel_ticks`. Drone goes home empty; cargo lost.
    #[test]
    fn cleanup_for_removed_station_outbound_supplier_converts_to_returning() {
        let mut flights = FlightArrays::new();
        let supplier = station(0, 1);
        let request_id = RequestId::new(0, 0, 7);
        // Pull: owner is the demander; far is the supplier being removed.
        let id = flights.start_flight(FlightRequest {
            request_id,
            direction: FlightDirection::Pull,
            owner_station: station(0, 2),
            far_station: supplier,
            item_type: 1,
            quantity: 3,
            owner_slot: StationSlotId(0),
            arrival_tick: 100,
            travel_ticks: 8,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        let cancelled = flights.cleanup_for_removed_station(supplier, 50);

        assert_eq!(cancelled.len(), 1);
        assert_eq!(cancelled[0].request_id, request_id);
        assert_eq!(
            cancelled[0].disposition,
            FlightCleanupDisposition::Converted
        );
        assert!(flights.is_active(id));
        assert_eq!(flights.state(id), Some(DroneFlightState::Returning));
        // current_tick (50) + travel_ticks (8) = 58.
        assert_eq!(flights.arrival_tick(id), Some(58));
    }

    /// Outbound Push flight whose demander (the far endpoint under Push)
    /// is removed converts to `Returning`. The owner (the supplier under
    /// Push) is alive; drone goes home empty.
    #[test]
    fn cleanup_for_removed_station_outbound_destination_converts_to_returning() {
        let mut flights = FlightArrays::new();
        let dest = station(0, 2);
        let request_id = RequestId::new(0, 0, 11);
        // Push: owner is the supplier; far is the demander being removed.
        let id = flights.start_flight(FlightRequest {
            request_id,
            direction: FlightDirection::Push,
            owner_station: station(0, 1),
            far_station: dest,
            item_type: 1,
            quantity: 1,
            owner_slot: StationSlotId(0),
            arrival_tick: 100,
            travel_ticks: 4,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });

        let cancelled = flights.cleanup_for_removed_station(dest, 20);

        assert_eq!(cancelled.len(), 1);
        assert_eq!(cancelled[0].request_id, request_id);
        assert_eq!(cancelled[0].demander_segment, dest.segment);
        assert_eq!(
            cancelled[0].disposition,
            FlightCleanupDisposition::Converted
        );
        assert_eq!(flights.state(id), Some(DroneFlightState::Returning));
        assert_eq!(flights.arrival_tick(id), Some(24));
    }

    /// Already-returning flight whose non-owner endpoint matches the
    /// removed station is left alone — the drone is going home
    /// regardless, and the non-owner endpoint is post-delivery
    /// metadata.
    #[test]
    fn cleanup_for_removed_station_returning_flight_unaffected() {
        let mut flights = FlightArrays::new();
        let dest = station(0, 2);
        let request_id = RequestId::new(0, 0, 21);
        // Push: owner is the supplier; far is the demander being removed.
        let id = flights.start_flight(FlightRequest {
            request_id,
            direction: FlightDirection::Push,
            owner_station: station(0, 1),
            far_station: dest,
            item_type: 1,
            quantity: 1,
            owner_slot: StationSlotId(0),
            arrival_tick: 50,
            travel_ticks: 4,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Local,
        });
        flights.set_state(id, DroneFlightState::Returning);
        flights.set_arrival_tick(id, 50);

        let cancelled = flights.cleanup_for_removed_station(dest, 20);

        assert!(
            cancelled.is_empty(),
            "returning flight must not be in the cancelled set"
        );
        assert_eq!(flights.state(id), Some(DroneFlightState::Returning));
        assert_eq!(flights.arrival_tick(id), Some(50));
    }
}
