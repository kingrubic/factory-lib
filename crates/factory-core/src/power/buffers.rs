//! Segment-local power buffer storage for station power consumers.
//!
//! Stations accumulate energy based on network satisfaction and consume it per-trip.
//! Factories use network satisfaction directly and do not use power buffers.

use super::network::POWER_SCALE;
use factory_types::{Energy, PowerConsumerId, PowerNetworkId, SegmentLocalStationId};

/// Type of power consumer (for wake event routing).
/// Currently only stations use power buffers; factories use network satisfaction directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PowerConsumerType {
    /// Station with variable consumption (per-trip energy).
    /// Uses segment-local station ID since power buffers are segment-local.
    Station(SegmentLocalStationId),
}

/// Segment-local energy storage for station power consumers.
///
/// Stations accumulate energy based on network satisfaction and consume it per-trip.
/// Factories no longer use power buffers; they use network satisfaction directly.
#[derive(Default, PartialEq)]
pub struct StationPowerBuffers {
    // === HOT PATH (fill_station_buffers — every tick) ===
    /// Current energy in each station's buffer (Joules).
    energy_buffers: Vec<Energy>,
    /// Maximum capacity per station.
    energy_capacities: Vec<Energy>,
    /// Which power network each station belongs to.
    /// Uses `PowerNetworkId::NONE` for stations with no power.
    network_ids: Vec<PowerNetworkId>,
    /// Tracks which stations are waiting for power (couldn't consume last tick).
    waiting_for_power: Vec<bool>,
    /// Fractional energy accumulator for each station. Tracks sub-unit remainder
    /// from `capacity * satisfaction / (10 * POWER_SCALE)` across ticks, preventing
    /// truncation dead zones for small capacities or partial satisfaction.
    energy_remainder: Vec<u32>,

    // === WARM PATH (wake event routing) ===
    /// Station IDs for wake event routing.
    consumer_types: Vec<PowerConsumerType>,
}

impl StationPowerBuffers {
    pub fn new() -> Self {
        Self {
            energy_buffers: Vec::new(),
            energy_capacities: Vec::new(),
            network_ids: Vec::new(),
            consumer_types: Vec::new(),
            waiting_for_power: Vec::new(),
            energy_remainder: Vec::new(),
        }
    }

    /// Registers a station as a power consumer with variable consumption.
    /// Stations consume energy per trip, not per tick.
    pub fn add_station_consumer(
        &mut self,
        network_id: Option<PowerNetworkId>,
        buffer_capacity: Energy,
        station_id: SegmentLocalStationId,
    ) -> PowerConsumerId {
        let id = PowerConsumerId(self.energy_buffers.len() as u32);
        self.energy_buffers.push(0);
        self.energy_capacities.push(buffer_capacity);
        self.network_ids
            .push(network_id.unwrap_or(PowerNetworkId::NONE));
        self.consumer_types
            .push(PowerConsumerType::Station(station_id));
        self.waiting_for_power.push(false);
        self.energy_remainder.push(0);
        id
    }

    /// Marks a consumer as waiting for power (will be woken when power arrives).
    pub fn mark_waiting_for_power(&mut self, id: PowerConsumerId) {
        if let Some(waiting) = self.waiting_for_power.get_mut(id.0 as usize) {
            *waiting = true;
        }
    }

    /// Returns the power network ID for a consumer.
    pub fn network_id(&self, id: PowerConsumerId) -> Option<PowerNetworkId> {
        self.network_ids
            .get(id.0 as usize)
            .copied()
            .and_then(PowerNetworkId::to_option)
    }

    /// Consume a variable amount of energy from a consumer's buffer.
    /// Used for station trip costs. Returns true if successful.
    pub fn consume_amount(&mut self, id: PowerConsumerId, amount: Energy) -> bool {
        let idx = id.0 as usize;
        if idx >= self.energy_buffers.len() {
            return false;
        }
        if self.energy_buffers[idx] >= amount {
            self.energy_buffers[idx] -= amount;
            self.waiting_for_power[idx] = false;
            true
        } else {
            false
        }
    }

    /// Add energy to a consumer's buffer (for direct charging).
    pub fn add_energy(&mut self, id: PowerConsumerId, amount: Energy) {
        let idx = id.0 as usize;
        if idx >= self.energy_buffers.len() {
            return;
        }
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
    pub fn buffer_level(&self, id: PowerConsumerId) -> Energy {
        self.energy_buffers.get(id.0 as usize).copied().unwrap_or(0)
    }

    /// Fills station buffers based on network satisfaction ratios.
    ///
    /// This is a bridge method for station power while factories use satisfaction directly.
    /// Stations accumulate energy proportional to satisfaction each tick.
    pub fn fill_station_buffers(&mut self, satisfactions: &[u64]) -> Vec<PowerConsumerType> {
        let mut woken_consumers = Vec::new();

        for i in 0..self.network_ids.len() {
            let network_id = self.network_ids[i];
            if network_id.is_none() {
                continue;
            }

            let satisfaction = satisfactions
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
            if satisfaction == 0 {
                continue;
            }

            let was_waiting = self.waiting_for_power[i];
            let was_empty = self.energy_buffers[i] == 0;

            // Station accumulates capacity/10 energy per tick at 100% satisfaction.
            // Compute in one step with fractional accumulator to avoid truncation
            // dead zones for small capacities or partial satisfaction.
            const DIVISOR: u64 = 10 * POWER_SCALE;
            let energy_scaled = self.energy_capacities[i] * satisfaction;
            let accum = self.energy_remainder[i] as u64 + energy_scaled;
            let add_amount = accum / DIVISOR;
            self.energy_remainder[i] = (accum % DIVISOR) as u32;

            self.energy_buffers[i] =
                (self.energy_buffers[i] + add_amount).min(self.energy_capacities[i]);

            // Wake station if it was waiting and now has energy
            if was_waiting && was_empty && self.energy_buffers[i] > 0 {
                woken_consumers.push(self.consumer_types[i]);
                self.waiting_for_power[i] = false;
            }
        }

        woken_consumers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_buffers(capacity: Energy) -> (StationPowerBuffers, PowerConsumerId) {
        let mut buffers = StationPowerBuffers::new();
        let id = buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            capacity,
            SegmentLocalStationId(0),
        );
        (buffers, id)
    }

    #[test]
    fn capacity_1_charges_over_10_ticks() {
        let (mut buffers, id) = make_buffers(1);
        let satisfactions = [POWER_SCALE]; // 100%

        for _ in 0..10 {
            buffers.fill_station_buffers(&satisfactions);
        }
        // capacity/10 = 0.1 per tick → 1 energy after 10 ticks
        assert_eq!(buffers.buffer_level(id), 1);
    }

    #[test]
    fn small_capacity_charges_at_partial_satisfaction() {
        let (mut buffers, id) = make_buffers(10);
        let satisfactions = [POWER_SCALE / 2]; // 50%

        for _ in 0..20 {
            buffers.fill_station_buffers(&satisfactions);
        }
        // At 100%: 10/10 = 1 per tick. At 50%: 0.5 per tick → 10 after 20 ticks.
        assert_eq!(buffers.buffer_level(id), 10);
    }

    #[test]
    fn zero_satisfaction_no_remainder_leak() {
        let (mut buffers, id) = make_buffers(100);
        let satisfactions = [0u64];

        for _ in 0..100 {
            buffers.fill_station_buffers(&satisfactions);
        }
        assert_eq!(buffers.buffer_level(id), 0);
        assert_eq!(buffers.energy_remainder[id.0 as usize], 0);
    }

    #[test]
    fn large_capacity_unchanged() {
        let (mut buffers, id) = make_buffers(10000);
        let satisfactions = [POWER_SCALE]; // 100%

        buffers.fill_station_buffers(&satisfactions);
        // capacity/10 = 1000 per tick at 100%
        assert_eq!(buffers.buffer_level(id), 1000);
    }
}
