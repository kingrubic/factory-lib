//! Segment-local power buffer storage for station power consumers.
//!
//! Stations accumulate energy based on network satisfaction and consume it per-trip.
//! Factories use network satisfaction directly and do not use power buffers.

use super::network::POWER_SCALE;
use crate::utils::PackedBitmap;
use factory_types::{
    CompactEnergy, CompactPower, Power, PowerConsumerId, PowerNetworkId, PowerRemainder,
    SegmentLocalStationId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use super::network::PowerNetwork;

/// Type of power consumer (for wake event routing).
/// Currently only stations use power buffers; factories use network satisfaction directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum PowerConsumerType {
    /// Station with variable consumption (per-trip energy).
    /// Uses segment-local station ID since power buffers are segment-local.
    Station(SegmentLocalStationId),
}

/// Segment-local energy storage for station power consumers.
///
/// Stations accumulate energy based on network satisfaction and consume it per-trip.
/// Factories no longer use power buffers; they use network satisfaction directly.
#[derive(Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct StationPowerBuffers {
    // === HOT PATH (fill_station_buffers — every tick) ===
    /// Current energy in each station's buffer (Joules).
    energy_buffers: Vec<CompactEnergy>,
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
    generations: Vec<u32>,
    /// Bitmap tracking live (non-tombstoned) slots.
    is_alive: PackedBitmap,
    /// Free list of reusable slot indices.
    free_list: Vec<u32>,
}

impl StationPowerBuffers {
    pub fn new() -> Self {
        Self {
            energy_buffers: Vec::new(),
            energy_capacities: Vec::new(),
            network_ids: Vec::new(),
            consumer_types: Vec::new(),
            waiting_for_power: PackedBitmap::default(),
            energy_remainder: Vec::new(),
            charge_rates: Vec::new(),
            is_charging_online: PackedBitmap::default(),
            generations: Vec::new(),
            is_alive: PackedBitmap::default(),
            free_list: Vec::new(),
        }
    }

    /// Registers a station as a power consumer with variable consumption.
    /// Stations consume energy per trip, not per tick.
    pub fn add_station_consumer(
        &mut self,
        network_id: Option<PowerNetworkId>,
        buffer_capacity: CompactEnergy,
        charge_rate: CompactPower,
        station_id: SegmentLocalStationId,
    ) -> PowerConsumerId {
        let net_id = network_id.unwrap_or(PowerNetworkId::NONE);
        let consumer_type = PowerConsumerType::Station(station_id);

        if let Some(reuse_idx) = self.free_list.pop() {
            let idx = reuse_idx as usize;
            let generation = self.generations[idx].wrapping_add(1);
            self.generations[idx] = generation;
            self.is_alive.set(idx);
            self.energy_buffers[idx] = 0;
            self.energy_capacities[idx] = buffer_capacity;
            self.network_ids[idx] = net_id;
            self.consumer_types[idx] = consumer_type;
            self.waiting_for_power.clear_bit(idx);
            self.energy_remainder[idx] = 0;
            self.charge_rates[idx] = charge_rate;
            self.is_charging_online.clear_bit(idx);
            PowerConsumerId::new(reuse_idx, generation)
        } else {
            let idx = self.energy_buffers.len();
            self.energy_buffers.push(0);
            self.energy_capacities.push(buffer_capacity);
            self.network_ids.push(net_id);
            self.consumer_types.push(consumer_type);
            self.waiting_for_power.resize(idx + 1);
            self.energy_remainder.push(0);
            self.charge_rates.push(charge_rate);
            self.is_charging_online.resize(idx + 1);
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            PowerConsumerId::new(idx as u32, 0)
        }
    }

    /// Returns whether an ID is valid (alive with matching generation).
    fn is_valid(&self, id: PowerConsumerId) -> bool {
        let idx = id.idx();
        idx < self.generations.len()
            && self.is_alive.get(idx)
            && self.generations[idx] == id.generation()
    }

    /// Marks a consumer as waiting for power (will be woken when power arrives).
    pub fn mark_waiting_for_power(&mut self, id: PowerConsumerId) {
        let idx = id.idx();
        if self.is_valid(id) {
            self.waiting_for_power.set(idx);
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

    /// Consume a variable amount of energy from a consumer's buffer.
    /// Used for station trip costs. Returns true if successful.
    pub fn consume_amount(&mut self, id: PowerConsumerId, amount: CompactEnergy) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        if self.energy_buffers[idx] >= amount {
            self.energy_buffers[idx] -= amount;
            self.waiting_for_power.clear_bit(idx);
            true
        } else {
            false
        }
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

        self.is_alive.clear_bit(idx);
        self.free_list.push(idx as u32);

        // Clear all data fields to defaults.
        self.energy_buffers[idx] = 0;
        self.energy_capacities[idx] = 0;
        self.network_ids[idx] = PowerNetworkId::NONE;
        self.waiting_for_power.clear_bit(idx);
        self.energy_remainder[idx] = 0;
        self.charge_rates[idx] = 0;
        self.is_charging_online.clear_bit(idx);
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
            SegmentLocalStationId(0),
        );
        (buffers, id, network)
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

        // Consume some energy (simulates drone dispatch)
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
        let id1 = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            1000,
            100,
            SegmentLocalStationId(0),
        );
        assert_eq!(id1.idx(), 0);

        buffers.remove_consumer(id1);
        let id2 = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            2000,
            200,
            SegmentLocalStationId(1),
        );

        // Should reuse slot 0 with a new generation.
        assert_eq!(id2.idx(), 0);
        assert_ne!(id1.generation(), id2.generation());
        assert_eq!(buffers.buffer_level(id2), 0);
        assert!(buffers.is_valid(id2));
    }

    #[test]
    fn stale_id_returns_defaults() {
        let mut buffers = StationPowerBuffers::new();
        let id = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            1000,
            100,
            SegmentLocalStationId(0),
        );

        buffers.remove_consumer(id);

        // Stale ID should not access data.
        assert_eq!(buffers.buffer_level(id), 0);
        assert_eq!(buffers.network_id(id), None);
        assert!(!buffers.consume_amount(id, 1));
    }

    #[test]
    fn stale_id_does_not_see_reused_slot() {
        let mut buffers = StationPowerBuffers::new();
        let network = PowerNetwork::new();

        let id1 = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            1000,
            100,
            SegmentLocalStationId(0),
        );

        // Charge up the buffer.
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];
        for _ in 0..5 {
            buffers.fill_station_buffers(&satisfactions, &networks);
        }
        assert_eq!(buffers.buffer_level(id1), 500);

        buffers.remove_consumer(id1);

        // Add a new consumer that reuses the same slot.
        let id2 = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            2000,
            200,
            SegmentLocalStationId(1),
        );

        // Old ID should not see the new slot's data.
        assert_eq!(buffers.buffer_level(id1), 0);
        assert_eq!(buffers.network_id(id1), None);

        // New ID should work correctly.
        assert_eq!(buffers.buffer_level(id2), 0);
        assert!(buffers.is_valid(id2));
    }

    #[test]
    fn remove_clears_is_charging_online() {
        let mut buffers = StationPowerBuffers::new();
        let network = PowerNetwork::new();

        let id = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            1000,
            100,
            SegmentLocalStationId(0),
        );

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

        let id1 = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            1000,
            100,
            SegmentLocalStationId(0),
        );
        let id2 = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            1000,
            100,
            SegmentLocalStationId(1),
        );

        buffers.remove_consumer(id1);

        // Only id2 should receive charge.
        let satisfactions = [POWER_SCALE];
        let networks: Vec<&PowerNetwork> = vec![&network];
        buffers.fill_station_buffers(&satisfactions, &networks);

        assert_eq!(buffers.buffer_level(id1), 0);
        assert_eq!(buffers.buffer_level(id2), 100);
    }
}
