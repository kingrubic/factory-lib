//! Segment-local power buffer storage for station power consumers.
//!
//! Stations accumulate energy based on network satisfaction and consume it per-trip.
//! Factories use network satisfaction directly and do not use power buffers.
//!
//! ## Slot lifecycle invariants
//!
//! `PowerConsumerId` is a narrow `u16` slot index; the per-slot
//! `generations: Vec<PowerConsumerGeneration>` sidecar lives inside this struct and is consulted
//! only at wire ingress via `Universe::validate_power_consumer_ref`.
//! Internal `is_valid` checks are pure liveness.
//!
//! The hand-rolled `add_station_consumer` and the macro-emitted
//! `remove`/`mark_removed` paths (via `remove_consumer`) are the only
//! sanctioned slot-lifecycle mutators. All other methods treat slot state as
//! read-only. Any new lifecycle-mutating method must touch `is_alive`,
//! `free_list`, `generations`, and every data column a reused slot must not
//! inherit from the prior occupant, in one function body. `WakeableArrays`
//! is not impl'd here, so `wake_at_tick` is not in scope.

use super::network::POWER_SCALE;
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::utils::soa_macros::impl_tombstoned_arrays;
use factory_types::{
    CompactEnergy, CompactPower, Power, PowerConsumerGeneration, PowerConsumerId, PowerNetworkId,
    PowerRemainder, StationId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;

use super::network::PowerNetwork;

/// Type of power consumer (for wake event routing).
/// Currently only stations use power buffers; factories use network satisfaction directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum PowerConsumerType {
    /// Station with variable consumption (per-trip energy).
    /// Uses segment-local station ID since power buffers are segment-local.
    Station(StationId),
}

/// Segment-local energy storage for station power consumers.
///
/// Bespoke tombstoned SoA: per-tick `fill_station_buffers` iteration over
/// narrow `u16` `PowerConsumerId` keys with a `PackedBitmap` liveness bitmap
/// and parallel `Vec` columns. See the module doc block for the slot
/// lifecycle invariants and the atomicity contract in
/// `crates/factory-core/src/utils/soa_lifecycle.rs`.
///
/// Stations accumulate energy based on network satisfaction and consume it per-trip.
/// Factories no longer use power buffers; they use network satisfaction directly.
#[derive(Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct StationPowerBuffers {
    // === HOT PATH (fill_station_buffers — every tick) ===
    /// Current energy in each station's buffer (Joules).
    energy_buffers: Vec<CompactEnergy>,
    /// Outstanding substrate-level energy reservations per consumer. Mirrors
    /// the item-side `StationSlots.reserved_incoming` model: incremented at
    /// flight-commit time via [`Self::slot_reserve_energy`]; decremented at
    /// apply-time via [`Self::consume_amount`] (alongside `energy_buffers`)
    /// and at cancel-time via [`Self::release_energy_reservation`]. Invariant:
    /// `reserved_energy[i] <= energy_buffers[i]` for every live consumer
    /// (checked by [`Self::sanity_check`] under `--features sanity-check`).
    /// Scheduler-facing reads use [`Self::available_energy`] (`buffer_level`
    /// minus this column); UI/snapshot reads keep [`Self::buffer_level`] for
    /// the physical-state semantics.
    reserved_energy: Vec<CompactEnergy>,
    /// Maximum capacity per station.
    energy_capacities: Vec<CompactEnergy>,
    /// Which power network each station belongs to.
    /// Uses `PowerNetworkId::NONE` for stations with no power.
    network_ids: Vec<PowerNetworkId>,
    /// Tracks which stations are waiting for power (couldn't consume last tick).
    waiting_for_power: PackedBitmap,
    /// Fractional energy accumulator for each station. Tracks sub-unit remainder
    /// from `charge_rate * satisfaction / POWER_SCALE` across ticks, preventing
    /// truncation dead zones for small charge rates or partial satisfaction.
    energy_remainder: Vec<PowerRemainder>,

    /// Charge rate for each station (Power per tick at 100% satisfaction).
    charge_rates: Vec<CompactPower>,
    /// Whether this station's charge demand is currently reported as online
    /// on the power network. Used to avoid redundant atomic updates.
    is_charging_online: PackedBitmap,

    // === WARM PATH (wake event routing) ===
    /// Station IDs for wake event routing.
    consumer_types: Vec<PowerConsumerType>,

    // === Generational slot reuse ===
    /// Per-slot generation counters for stale ID detection.
    generations: Vec<PowerConsumerGeneration>,
    /// Bitmap tracking live (non-tombstoned) slots.
    is_alive: PackedBitmap,
    /// Min-first set of reusable slot indices.
    free_list: BTreeSet<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
}

impl_tombstoned_arrays!(
    StationPowerBuffers,
    PowerConsumerId,
    narrow,
    u16,
    generation = PowerConsumerGeneration,
    columns = [
        energy_buffers,
        reserved_energy,
        energy_capacities,
        network_ids,
        bitmap(waiting_for_power),
        energy_remainder,
        charge_rates,
        bitmap(is_charging_online),
        consumer_types,
    ]
);

impl StationPowerBuffers {
    pub fn new() -> Self {
        Self {
            energy_buffers: Vec::new(),
            reserved_energy: Vec::new(),
            energy_capacities: Vec::new(),
            network_ids: Vec::new(),
            consumer_types: Vec::new(),
            waiting_for_power: PackedBitmap::default(),
            energy_remainder: Vec::new(),
            charge_rates: Vec::new(),
            is_charging_online: PackedBitmap::default(),
            generations: Vec::new(),
            is_alive: PackedBitmap::default(),
            free_list: BTreeSet::new(),
            dead_count: 0,
        }
    }

    /// Registers a station as a power consumer with variable consumption.
    /// Stations consume energy per trip, not per tick.
    pub fn add_station_consumer(
        &mut self,
        network_id: Option<PowerNetworkId>,
        buffer_capacity: CompactEnergy,
        charge_rate: CompactPower,
        station_id: StationId,
    ) -> PowerConsumerId {
        let net_id = network_id.unwrap_or(PowerNetworkId::NONE);
        let consumer_type = PowerConsumerType::Station(station_id);

        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            self.energy_buffers[idx] = 0;
            self.reserved_energy[idx] = 0;
            self.energy_capacities[idx] = buffer_capacity;
            self.network_ids[idx] = net_id;
            self.consumer_types[idx] = consumer_type;
            self.waiting_for_power.clear_bit(idx);
            self.energy_remainder[idx] = 0;
            self.charge_rates[idx] = charge_rate;
            self.is_charging_online.clear_bit(idx);
            self.dead_count -= 1;
            PowerConsumerId::new(reuse_idx)
        } else {
            let idx = self.energy_buffers.len();
            self.energy_buffers.push(0);
            self.reserved_energy.push(0);
            self.energy_capacities.push(buffer_capacity);
            self.network_ids.push(net_id);
            self.consumer_types.push(consumer_type);
            self.waiting_for_power.resize(idx + 1);
            self.energy_remainder.push(0);
            self.charge_rates.push(charge_rate);
            self.is_charging_online.resize(idx + 1);
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(PowerConsumerGeneration::ZERO);
            PowerConsumerId::new(idx as u16)
        }
    }

    /// Returns the power network ID for a consumer.
    pub fn network_id(&self, id: PowerConsumerId) -> Option<PowerNetworkId> {
        if !self.is_valid(id) {
            return None;
        }
        self.network_ids
            .get(id.idx())
            .copied()
            .and_then(PowerNetworkId::to_option)
    }

    /// Returns the configured charge rate for a consumer, or `0` if the ID
    /// is invalid. Station-removal paths pair this with
    /// [`Self::is_charging_online`] to emit a `power_consumers_offline`
    /// record (rate + network) before tombstoning the buffer slot.
    pub fn charge_rate(&self, id: PowerConsumerId) -> CompactPower {
        if !self.is_valid(id) {
            return 0;
        }
        self.charge_rates[id.idx()]
    }

    /// Returns `true` if the consumer is currently reporting charging
    /// demand online to its network. Used by remove paths to decide whether
    /// to emit a `power_consumers_offline` record before tombstoning.
    pub fn is_charging_online(&self, id: PowerConsumerId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        self.is_charging_online.get(id.idx())
    }

    /// Reserve `qty` energy on a consumer's buffer. Increments
    /// `reserved_energy[idx]` iff the consumer is live AND the post-reservation
    /// available amount would stay non-negative (i.e. `available_energy >= qty`).
    /// Mirrors `StationSlots::slot_reserve_incoming` — caller breaks on `false`.
    ///
    /// In production the scheduler pre-check (`network.rs::determine_transport_mode`'s
    /// `avail_energy` arm) guarantees `true`; callers `debug_assert!` the return
    /// as a loud-fail tripwire for cache/substrate desync.
    #[must_use = "silently dropping the bool opens an energy-overcommit window: \
                  a failed reservation must abort the flight commit, not enqueue cargo \
                  effects backed by a missing energy debit"]
    pub fn slot_reserve_energy(&mut self, id: PowerConsumerId, qty: CompactEnergy) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        let buffer = self.energy_buffers[idx];
        let reserved = self.reserved_energy[idx];
        let available = buffer.saturating_sub(reserved);
        if available < qty {
            return false;
        }
        self.reserved_energy[idx] = reserved + qty;
        true
    }

    /// Release a previously-taken energy reservation. Synchronous; used by
    /// `SpatialSim::cancel`'s sweep loop for each swept-out `PortEnergyWithdraw`.
    /// `saturating_sub` matches the item-side posture (`slot_clear_incoming_reservation`).
    pub fn release_energy_reservation(&mut self, id: PowerConsumerId, qty: CompactEnergy) {
        if !self.is_valid(id) {
            return;
        }
        let idx = id.idx();
        debug_assert!(
            self.reserved_energy[idx] >= qty,
            "release_energy_reservation: reserved_energy[{}]={} < qty={}",
            idx,
            self.reserved_energy[idx],
            qty
        );
        self.reserved_energy[idx] = self.reserved_energy[idx].saturating_sub(qty);
    }

    /// Returns the post-reservation available energy for a consumer
    /// (`buffer_level` minus outstanding `reserved_energy`). Scheduler-facing
    /// reads (demand-gen, capacity-broadcast, `PortObservable`) use this;
    /// UI/snapshot reads (`StationInfoCoreFields.energy_level`) keep
    /// [`Self::buffer_level`] for physical-state semantics.
    pub fn available_energy(&self, id: PowerConsumerId) -> CompactEnergy {
        if !self.is_valid(id) {
            return 0;
        }
        let idx = id.idx();
        self.energy_buffers[idx].saturating_sub(self.reserved_energy[idx])
    }

    /// Consume a variable amount of energy from a consumer's buffer.
    /// Infallible bookkeeping: precondition is a prior
    /// [`Self::slot_reserve_energy`] for ≥ `qty` on this consumer. Decrements
    /// both `energy_buffers[idx]` and `reserved_energy[idx]`.
    ///
    /// Stale-id calls (consumer tombstoned) silently no-op via `is_valid`.
    /// Stale-but-reused calls (the station-slot ABA hazard) are blocked
    /// at the apply seam by the `station_generation` stamp on
    /// `CoreEffect::PortEnergyWithdraw` —
    /// `crate::world::Segment::apply_due_port_effects`'s arm validates
    /// the owner station's liveness + generation BEFORE resolving
    /// `power_consumer_id`, so a reused-slot lookup never reaches
    /// `consume_amount`. The `reserved_energy[idx] = 0` zeroing in
    /// [`Self::remove_consumer`] remains as defense-in-depth (a stale
    /// `PowerConsumerId`-direct caller, if any, would see the precondition
    /// debug-assert trip cleanly).
    pub fn consume_amount(&mut self, id: PowerConsumerId, amount: CompactEnergy) {
        if !self.is_valid(id) {
            return;
        }
        let idx = id.idx();
        debug_assert!(
            self.reserved_energy[idx] >= amount,
            "consume_amount: reserved_energy[{}]={} < amount={} (missing prior reserve)",
            idx,
            self.reserved_energy[idx],
            amount
        );
        debug_assert!(
            self.energy_buffers[idx] >= amount,
            "consume_amount: energy_buffers[{}]={} < amount={} (reserved/buffer invariant violated)",
            idx,
            self.energy_buffers[idx],
            amount
        );
        self.energy_buffers[idx] = self.energy_buffers[idx].saturating_sub(amount);
        self.reserved_energy[idx] = self.reserved_energy[idx].saturating_sub(amount);
        self.waiting_for_power.clear_bit(idx);
    }

    /// Best-effort debit of **unreserved** energy from a consumer's buffer —
    /// the energy analog of
    /// [`SegmentStationArrays::remove_unreserved_items`](crate::drone::station::SegmentStationArrays::remove_unreserved_items).
    ///
    /// Used by the standalone `WithdrawEnergy` mutation op (an out-of-band
    /// substrate consumer — e.g. a combat turret draining its battery, #186),
    /// **distinct** from the reserved drone path [`Self::consume_amount`].
    /// Withdraws `min(qty, available_energy)` — only what no flight has
    /// reserved — and decrements `energy_buffers` **alone**, leaving
    /// `reserved_energy` untouched. This preserves the
    /// `reserved_energy[i] <= energy_buffers[i]` invariant: it only ever takes
    /// from the unreserved margin, so a reserved drone withdrawal that fires
    /// later still finds its claimed energy. No prior reserve, no precondition
    /// assert (the clamp makes it infallible), no wake.
    ///
    /// Returns the amount actually withdrawn (0 for a tombstoned/invalid
    /// consumer — stale-id calls silently no-op via [`Self::is_valid`]).
    #[must_use]
    pub fn withdraw_unreserved(
        &mut self,
        id: PowerConsumerId,
        qty: CompactEnergy,
    ) -> CompactEnergy {
        if !self.is_valid(id) {
            return 0;
        }
        let idx = id.idx();
        let available = self.energy_buffers[idx].saturating_sub(self.reserved_energy[idx]);
        let withdrawn = qty.min(available);
        self.energy_buffers[idx] = self.energy_buffers[idx].saturating_sub(withdrawn);
        withdrawn
    }

    /// Add energy to a consumer's buffer (for direct charging).
    pub fn add_energy(&mut self, id: PowerConsumerId, amount: CompactEnergy) {
        if !self.is_valid(id) {
            return;
        }
        let idx = id.idx();
        let capacity = self.energy_capacities[idx];
        self.energy_buffers[idx] = (self.energy_buffers[idx] + amount).min(capacity);
    }

    /// Returns the number of consumers in this segment.
    pub fn len(&self) -> usize {
        self.energy_buffers.len()
    }

    /// Returns true if there are no consumers.
    pub fn is_empty(&self) -> bool {
        self.energy_buffers.is_empty()
    }

    /// Returns the current buffer level for a consumer.
    pub fn buffer_level(&self, id: PowerConsumerId) -> CompactEnergy {
        if !self.is_valid(id) {
            return 0;
        }
        self.energy_buffers[id.idx()]
    }

    /// Removes a consumer by ID, freeing its slot for reuse.
    ///
    /// Clears the buffer, capacity, and all associated state. If the consumer
    /// was reporting charging demand online, the is_charging_online flag is
    /// cleared (the caller must report offline on the network).
    pub fn remove_consumer(&mut self, id: PowerConsumerId) {
        if !self.is_valid(id) {
            return;
        }
        let idx = id.idx();

        // Clear all data fields to defaults before tombstoning.
        self.energy_buffers[idx] = 0;
        // Zero the OLD reservation at tombstone so the slot-reuse path
        // doesn't inherit stale `reserved_energy`. Defense-in-depth:
        // the substrate apply / cancel-release sites
        // gate on the OWNER station's generation stamp, so a reused-
        // slot stale-ref never reaches `consume_amount` /
        // `release_energy_reservation` in production. This zeroing
        // keeps the SoA column clean for any future direct-`PowerConsumerId`
        // caller (none exist today on the hot path) and is invariant-
        // checked by `sanity_check`'s `reserved_energy <= energy_buffers`
        // assertion on every tick under `--features sanity-check`.
        self.reserved_energy[idx] = 0;
        self.energy_capacities[idx] = 0;
        self.network_ids[idx] = PowerNetworkId::NONE;
        self.waiting_for_power.clear_bit(idx);
        self.energy_remainder[idx] = 0;
        self.charge_rates[idx] = 0;
        self.is_charging_online.clear_bit(idx);

        self.mark_removed(id);
    }

    /// Fills station buffers based on network satisfaction ratios and reports
    /// charging demand on the power networks.
    ///
    /// Stations accumulate energy proportional to satisfaction each tick.
    /// When a buffer is not full, the station reports its charge rate as online
    /// consumption on the network. When a buffer becomes full, it reports offline.
    pub fn fill_station_buffers(
        &mut self,
        satisfactions: &[u64],
        networks: &[&PowerNetwork],
    ) -> Vec<PowerConsumerType> {
        let mut woken_consumers = Vec::new();

        for i in 0..self.network_ids.len() {
            if !self.is_alive.get(i) {
                continue;
            }

            let network_id = self.network_ids[i];
            if network_id.is_none() {
                continue;
            }

            let satisfaction = satisfactions
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);

            let was_waiting = self.waiting_for_power.get(i);
            let was_empty = self.energy_buffers[i] == 0;

            if satisfaction > 0 {
                // Station accumulates charge_rate energy per tick at 100% satisfaction.
                // Compute in one step with fractional accumulator to avoid truncation
                // dead zones for small charge rates or partial satisfaction.
                const DIVISOR: u64 = POWER_SCALE;
                let energy_scaled = self.charge_rates[i] as u64 * satisfaction;
                let accum = self.energy_remainder[i] as u64 + energy_scaled;
                let add_amount = accum / DIVISOR;
                self.energy_remainder[i] = (accum % DIVISOR) as PowerRemainder;

                let new_energy = (self.energy_buffers[i] as u64 + add_amount)
                    .min(self.energy_capacities[i] as u64);
                self.energy_buffers[i] = new_energy as CompactEnergy;
            }

            // Report charging demand transitions on the network.
            let charge_rate = self.charge_rates[i] as Power;
            if charge_rate > 0 {
                let is_full = self.energy_buffers[i] >= self.energy_capacities[i];
                if !is_full && !self.is_charging_online.get(i) {
                    if let Some(network) = networks.get(network_id.0 as usize) {
                        network.report_consumer_online(charge_rate);
                    }
                    self.is_charging_online.set(i);
                } else if is_full && self.is_charging_online.get(i) {
                    if let Some(network) = networks.get(network_id.0 as usize) {
                        network.report_consumer_offline(charge_rate);
                    }
                    self.is_charging_online.clear_bit(i);
                }
            }

            // Wake station if it was waiting and now has energy
            if was_waiting && was_empty && self.energy_buffers[i] > 0 {
                woken_consumers.push(self.consumer_types[i]);
                self.waiting_for_power.clear_bit(i);
            }
        }

        woken_consumers
    }

    /// Returns `(network_id, charge_rate)` pairs for all currently-online station buffers.
    ///
    /// Call this before removing a segment, then report offline on each network
    /// to clean up phantom demand.
    pub fn online_charging_demand(&self) -> impl Iterator<Item = (PowerNetworkId, Power)> + '_ {
        self.is_charging_online
            .iter_set_bits()
            .map(|i| (self.network_ids[i], self.charge_rates[i] as Power))
    }

    /// Verifies internal invariants. Gated behind `--features sanity-check`.
    ///
    /// Invariants:
    /// - Column length drift (handled by [`Self::sanity_check_tombstone_invariants`]).
    /// - Live-row invariant: `reserved_energy[i] <= energy_buffers[i]` for every
    ///   live row. A violation indicates either a missing
    ///   `slot_reserve_energy` precondition or a double-`consume_amount`. The
    ///   station-slot ABA leak path (release builds debiting a
    ///   reused consumer) is closed at the substrate apply / cancel-
    ///   release seams via the `station_generation` stamp on
    ///   `CoreEffect::PortEnergyWithdraw`; saturating arithmetic + this
    ///   invariant remain as defense-in-depth for any future direct-id caller.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        let len = self.energy_buffers.len();
        self.sanity_check_tombstone_invariants(len);
        for i in 0..len {
            if !self.is_alive.get(i) {
                continue;
            }
            debug_assert!(
                self.reserved_energy[i] <= self.energy_buffers[i],
                "StationPowerBuffers[{}]: reserved_energy={} > energy_buffers={} (invariant violated)",
                i,
                self.reserved_energy[i],
                self.energy_buffers[i]
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_buffers(
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> (StationPowerBuffers, PowerConsumerId, PowerNetwork) {
        let mut buffers = StationPowerBuffers::new();
        let network = PowerNetwork::new();
        let id = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            capacity,
            charge_rate,
            StationId::new(0),
        );
        (buffers, id, network)
    }

    #[test]
    fn station_buffers_compact_tail_drops_trailing_dead_slots() {
        let mut arr = StationPowerBuffers::new();
        let ids: Vec<_> = (0..10)
            .map(|i| {
                arr.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(i))
            })
            .collect();
        for id in ids.iter().skip(5) {
            arr.remove_consumer(*id);
        }
        arr.compact_tail();
        assert_eq!(arr.len(), 5);
        assert_eq!(arr.dead_count(), 0);
    }

    #[test]
    fn charges_at_charge_rate() {
        // charge_rate=100 → 100/tick at 100% satisfaction, fills 1000 in 10 ticks
        let (mut buffers, id, network) = make_buffers(1000, 100);
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];

        for _ in 0..10 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }
        assert_eq!(buffers.buffer_level(id), 1000);
    }

    #[test]
    fn withdraw_unreserved_protects_reserved_energy() {
        // The #186 B1 invariant: a standalone `WithdrawEnergy` (combat turret
        // draining its battery) must NEVER drain energy a drone flight has
        // reserved — it takes only the unreserved margin, preserving
        // `reserved_energy <= energy_buffers`.
        let (mut buffers, id, _network) = make_buffers(1000, 100);
        buffers.add_energy(id, 100);
        assert!(buffers.slot_reserve_energy(id, 80));

        // available = 100 − 80 = 20; asking for 50 yields only the unreserved 20.
        let withdrawn = buffers.withdraw_unreserved(id, 50);
        assert_eq!(withdrawn, 20, "withdraw clamps to the unreserved margin");
        assert_eq!(
            buffers.buffer_level(id),
            80,
            "buffer dropped by exactly the unreserved take; the reserved 80 is intact"
        );
        assert_eq!(
            buffers.available_energy(id),
            0,
            "all unreserved energy consumed; reserved (80) now equals buffer (80)"
        );

        // The reservation survived intact: its owner's later drone withdrawal
        // (`consume_amount`, which debug-asserts reserved >= amount AND
        // buffer >= amount) still finds its full 80 — proving the unreserved
        // withdrawal never touched the reserved column or the invariant.
        buffers.consume_amount(id, 80);
        assert_eq!(buffers.buffer_level(id), 0);
        assert_eq!(buffers.available_energy(id), 0);
    }

    #[test]
    fn withdraw_unreserved_on_invalid_consumer_is_noop() {
        let (mut buffers, id, _network) = make_buffers(1000, 100);
        buffers.add_energy(id, 100);
        buffers.remove_consumer(id);
        // Tombstoned consumer: best-effort withdraw is a clean 0, no panic.
        assert_eq!(buffers.withdraw_unreserved(id, 50), 0);
    }

    #[test]
    fn charges_at_partial_satisfaction() {
        // charge_rate=20 at 50% → 10/tick → 200 after 20 ticks
        let (mut buffers, id, network) = make_buffers(1000, 20);
        let satisfactions = [POWER_SCALE / 2]; // 50%
        let networks: Vec<&PowerNetwork> = vec![&network];

        for _ in 0..20 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }
        assert_eq!(buffers.buffer_level(id), 200);
    }

    #[test]
    fn fractional_charge_accumulates() {
        // charge_rate=3 at satisfaction 341 (≈33.3%):
        // energy_scaled = 3 * 341 = 1023, DIVISOR = 1024 → 0/tick initially
        // Without the fractional accumulator, charge would stay at 0 forever.
        let (mut buffers, id, network) = make_buffers(2000, 3);
        let satisfactions = [341u64]; // ~33.3% satisfaction
        let networks: Vec<&PowerNetwork> = vec![&network];

        // tick 1: accum = 1023,       add = 0, rem = 1023
        // tick 2: accum = 1023+1023 = 2046, add = 1, rem = 1022
        buffers.fill_station_buffers(&satisfactions, &networks);
        assert_eq!(
            buffers.buffer_level(id),
            0,
            "sub-1 charge stays in remainder"
        );

        buffers.fill_station_buffers(&satisfactions, &networks);
        assert_eq!(buffers.buffer_level(id), 1, "remainder carries over");

        // After 1024 ticks total: 3 * 341 * 1024 / 1024 = 1023 energy (no loss)
        for _ in 0..1022 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }
        assert_eq!(
            buffers.buffer_level(id),
            1023,
            "accumulator should not lose fractional energy"
        );
    }

    #[test]
    fn zero_satisfaction_no_remainder_leak() {
        let (mut buffers, id, network) = make_buffers(1000, 50);
        let satisfactions = [0u64];
        let networks: Vec<&PowerNetwork> = vec![&network];

        for _ in 0..100 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }
        assert_eq!(buffers.buffer_level(id), 0);
        assert_eq!(buffers.energy_remainder[id.idx()], 0);
    }

    #[test]
    fn charges_per_tick_at_full_satisfaction() {
        // charge_rate=500, capacity=10000 → 500/tick at 100%
        let (mut buffers, id, network) = make_buffers(10000, 500);
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];

        buffers.fill_station_buffers(&satisfactions, &networks);
        assert_eq!(buffers.buffer_level(id), 500);
    }

    // =========================================================================
    // Demand Reporting Tests
    // =========================================================================

    #[test]
    fn reports_online_when_buffer_not_full() {
        // charge_rate=200, capacity=1000
        let (mut buffers, _id, network) = make_buffers(1000, 200);
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];

        buffers.fill_station_buffers(&satisfactions, &networks);

        assert_eq!(network.online_consumption(), 200);
        assert!(buffers.is_charging_online.get(0));
    }

    #[test]
    fn reports_offline_when_buffer_full() {
        // charge_rate=200 → 200/tick, capacity=1000 → fills in 5 ticks
        let (mut buffers, id, network) = make_buffers(1000, 200);
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];

        for _ in 0..5 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }
        assert_eq!(buffers.buffer_level(id), 1000);
        assert_eq!(network.online_consumption(), 0);
        assert!(!buffers.is_charging_online.get(0));
    }

    #[test]
    fn no_redundant_online_transitions() {
        // charge_rate=500, capacity=10000
        let (mut buffers, _id, network) = make_buffers(10000, 500);
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];

        // Multiple ticks while not full — should only report online once
        for _ in 0..5 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }
        assert_eq!(network.online_consumption(), 500);
    }

    #[test]
    fn resumes_online_after_energy_consumed() {
        // charge_rate=200 → 200/tick, capacity=1000 → fills in 5 ticks
        let (mut buffers, id, network) = make_buffers(1000, 200);
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];

        // Fill to capacity
        for _ in 0..5 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }
        assert_eq!(buffers.buffer_level(id), 1000);
        assert_eq!(network.online_consumption(), 0);

        // Consume some energy (simulates drone dispatch).
        // `consume_amount` is infallible bookkeeping — caller must
        // reserve first (mirroring the `enqueue_flight_events` /
        // `enqueue_outputs` flight-commit path).
        assert!(buffers.slot_reserve_energy(id, 500));
        buffers.consume_amount(id, 500);
        assert_eq!(buffers.buffer_level(id), 500);

        // Next tick should report back online
        buffers.fill_station_buffers(&satisfactions, &networks);
        assert_eq!(network.online_consumption(), 200);
        assert!(buffers.is_charging_online.get(0));
    }

    #[test]
    fn online_charging_demand_returns_online_stations() {
        // charge_rate=200, capacity=1000
        let (mut buffers, _id, network) = make_buffers(1000, 200);
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];

        buffers.fill_station_buffers(&satisfactions, &networks);

        let demands: Vec<_> = buffers.online_charging_demand().collect();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0], (PowerNetworkId(0), 200));
    }

    #[test]
    fn online_charging_demand_empty_when_full() {
        // charge_rate=200, capacity=1000 → fills in 5 ticks
        let (mut buffers, _id, network) = make_buffers(1000, 200);
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];

        for _ in 0..5 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }

        let demands: Vec<_> = buffers.online_charging_demand().collect();
        assert!(demands.is_empty());
    }

    // =========================================================================
    // Generational Slot Reuse Tests
    // =========================================================================

    #[test]
    fn slot_reuse_after_remove() {
        let mut buffers = StationPowerBuffers::new();
        let id1 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(0));
        assert_eq!(id1.idx(), 0);

        buffers.remove_consumer(id1);
        let id2 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 2000, 200, StationId::new(1));

        // Should reuse slot 0; sidecar bumps on reuse. Narrow ids id1/id2
        // compare equal (same u16 slot), but the per-slot generation
        // counter has advanced — wire-level ABA protection consults
        // `generation(idx)` via `Universe::validate_power_consumer_ref`.
        assert_eq!(id2.idx(), 0);
        assert_eq!(buffers.generation(id2.idx()).map(u16::from), Some(1));
        assert_eq!(buffers.buffer_level(id2), 0);
        assert!(buffers.is_valid(id2));
    }

    #[test]
    fn stale_id_returns_defaults() {
        let mut buffers = StationPowerBuffers::new();
        let id =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(0));

        buffers.remove_consumer(id);

        // Stale ID should not access data.
        assert_eq!(buffers.buffer_level(id), 0);
        assert_eq!(buffers.network_id(id), None);
        // `consume_amount` is infallible and `is_valid`-guarded;
        // a stale-id call is a no-op (no panic, no mutation).
        buffers.consume_amount(id, 1);
        assert_eq!(buffers.buffer_level(id), 0);
        // Reserve on stale id returns false (parallel to `slot_reserve_incoming`).
        assert!(!buffers.slot_reserve_energy(id, 1));
    }

    #[test]
    fn reused_slot_is_reinitialised() {
        // Narrow ids mean an old id numerically equals the reused
        // id and internal `is_valid` is pure liveness, so the old id will
        // transparently see the new slot. That is the intended shape —
        // wire-level ABA detection lives in `Universe::validate_power_consumer_ref`
        // via the sidecar. This test just asserts that `add_station_consumer`
        // fully reinitialises the reused slot's data columns so charging
        // state from the prior occupant does not leak into the new one.
        let mut buffers = StationPowerBuffers::new();
        let network = PowerNetwork::new();

        let id1 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(0));

        // Charge up the buffer.
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];
        for _ in 0..5 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }
        assert_eq!(buffers.buffer_level(id1), 500);

        buffers.remove_consumer(id1);

        // Add a new consumer that reuses the same slot.
        let id2 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 2000, 200, StationId::new(1));

        assert_eq!(id2.idx(), id1.idx());
        assert_eq!(buffers.generation(id2.idx()).map(u16::from), Some(1));
        assert_eq!(buffers.buffer_level(id2), 0);
        assert!(buffers.is_valid(id2));
    }

    #[test]
    fn remove_clears_is_charging_online() {
        let mut buffers = StationPowerBuffers::new();
        let network = PowerNetwork::new();

        let id =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(0));

        // Tick to bring charging online.
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];
        buffers.fill_station_buffers(&satisfactions, &networks);
        assert!(buffers.is_charging_online.get(0));

        buffers.remove_consumer(id);
        assert!(!buffers.is_charging_online.get(0));
    }

    #[test]
    fn fill_station_buffers_skips_dead_slots() {
        let mut buffers = StationPowerBuffers::new();
        let network = PowerNetwork::new();

        let id1 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(0));
        let id2 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(1));

        buffers.remove_consumer(id1);

        // Only id2 should receive charge.
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];
        buffers.fill_station_buffers(&satisfactions, &networks);

        assert_eq!(buffers.buffer_level(id1), 0);
        assert_eq!(buffers.buffer_level(id2), 100);
    }

    // =========================================================================
    // Substrate-level energy reservation tests
    // =========================================================================

    #[test]
    fn reserve_consume_round_trip() {
        // Happy path: reserve, then consume; both columns decrement.
        let (mut buffers, id, _network) = make_buffers(1000, 0);
        buffers.add_energy(id, 1000);
        assert_eq!(buffers.buffer_level(id), 1000);
        assert_eq!(buffers.available_energy(id), 1000);

        assert!(buffers.slot_reserve_energy(id, 250));
        assert_eq!(buffers.buffer_level(id), 1000);
        assert_eq!(buffers.available_energy(id), 750);

        buffers.consume_amount(id, 250);
        assert_eq!(buffers.buffer_level(id), 750);
        assert_eq!(buffers.available_energy(id), 750);
    }

    #[test]
    fn multiple_reservations_accumulate() {
        // The scheduler may commit multiple flights against one supplier
        // in a single tick — each reservation accumulates onto the same
        // row.
        let (mut buffers, id, _network) = make_buffers(1000, 0);
        buffers.add_energy(id, 1000);

        assert!(buffers.slot_reserve_energy(id, 100));
        assert!(buffers.slot_reserve_energy(id, 250));
        assert!(buffers.slot_reserve_energy(id, 400));
        assert_eq!(buffers.available_energy(id), 250);

        buffers.consume_amount(id, 100);
        buffers.consume_amount(id, 250);
        buffers.consume_amount(id, 400);
        assert_eq!(buffers.buffer_level(id), 250);
        assert_eq!(buffers.available_energy(id), 250);
    }

    #[test]
    fn reserve_rejects_insufficient_available() {
        // Reserve returns false when `available_energy < qty`; no state
        // mutation. Mirrors `slot_reserve_incoming`'s break-on-false
        // discipline.
        let (mut buffers, id, _network) = make_buffers(500, 0);
        buffers.add_energy(id, 500);

        assert!(buffers.slot_reserve_energy(id, 400));
        assert!(!buffers.slot_reserve_energy(id, 200));
        assert_eq!(buffers.available_energy(id), 100);

        // The successful reserve before the failure is intact.
        buffers.consume_amount(id, 400);
        assert_eq!(buffers.buffer_level(id), 100);
        assert_eq!(buffers.available_energy(id), 100);
    }

    #[test]
    fn release_returns_capacity_to_available() {
        // Cancel-time release path: reserve + release leaves the buffer
        // and reservation columns net-unchanged.
        let (mut buffers, id, _network) = make_buffers(1000, 0);
        buffers.add_energy(id, 1000);

        assert!(buffers.slot_reserve_energy(id, 600));
        assert_eq!(buffers.available_energy(id), 400);

        buffers.release_energy_reservation(id, 600);
        assert_eq!(buffers.available_energy(id), 1000);
        assert_eq!(buffers.buffer_level(id), 1000);
    }

    #[test]
    fn reserve_then_release_then_reserve_again() {
        // After releasing, the same capacity is reservable again.
        let (mut buffers, id, _network) = make_buffers(1000, 0);
        buffers.add_energy(id, 1000);

        assert!(buffers.slot_reserve_energy(id, 800));
        assert!(!buffers.slot_reserve_energy(id, 300));

        buffers.release_energy_reservation(id, 800);
        assert!(buffers.slot_reserve_energy(id, 800));
        assert_eq!(buffers.available_energy(id), 200);
    }

    #[test]
    fn reserve_rejects_dead_consumer() {
        let mut buffers = StationPowerBuffers::new();
        let id =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(0));
        buffers.add_energy(id, 500);
        buffers.remove_consumer(id);

        // Tombstoned consumer: reserve rejects, release no-ops.
        assert!(!buffers.slot_reserve_energy(id, 1));
        buffers.release_energy_reservation(id, 100);
    }

    #[test]
    fn remove_consumer_zeros_reserved_energy() {
        // Defense-in-depth behind the substrate ABA gate (the
        // `station_generation` stamp on `CoreEffect::PortEnergyWithdraw`):
        // the tombstone path still zeros `reserved_energy[idx]` so the
        // row reuse via `add_station_consumer` doesn't inherit stale
        // outstanding reservations (the `reserved_energy <= energy_buffers`
        // invariant in `sanity_check` would trip otherwise).
        let mut buffers = StationPowerBuffers::new();
        let id1 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(0));
        buffers.add_energy(id1, 500);
        assert!(buffers.slot_reserve_energy(id1, 300));
        assert_eq!(buffers.available_energy(id1), 200);

        buffers.remove_consumer(id1);

        // Slot reuse — same numeric id; fresh consumer should start
        // with `reserved_energy = 0`.
        let id2 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 2000, 200, StationId::new(1));
        assert_eq!(id2.idx(), id1.idx());
        assert_eq!(buffers.buffer_level(id2), 0);
        // Reserved is zero on the reused slot — the new consumer starts
        // fresh.
        assert_eq!(buffers.available_energy(id2), 0);
    }

    #[cfg(feature = "sanity-check")]
    #[test]
    fn sanity_check_passes_on_consistent_state() {
        let mut buffers = StationPowerBuffers::new();
        let id1 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(0));
        let id2 =
            buffers.add_station_consumer(Some(PowerNetworkId(0)), 1000, 100, StationId::new(1));
        buffers.add_energy(id1, 500);
        buffers.add_energy(id2, 800);
        assert!(buffers.slot_reserve_energy(id1, 200));
        assert!(buffers.slot_reserve_energy(id2, 500));

        // Each row obeys `reserved_energy <= energy_buffers`.
        buffers.sanity_check();
    }
}
