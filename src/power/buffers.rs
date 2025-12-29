//! Segment-local power buffer storage for station power consumers.
//!
//! Stations accumulate energy based on network satisfaction and consume it per-trip.
//! Factories use network satisfaction directly and do not use power buffers.

use crate::power::PowerNetworkId;
use crate::types::{Energy, StationId};

/// Identifier for a power consumer within a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PowerConsumerId(pub usize);

/// Type of power consumer (for wake event routing).
/// Currently only stations use power buffers; factories use network satisfaction directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PowerConsumerType {
    /// Station with variable consumption (per-trip energy).
    Station(StationId),
}

/// Segment-local energy storage for station power consumers.
///
/// Stations accumulate energy based on network satisfaction and consume it per-trip.
/// Factories no longer use power buffers; they use network satisfaction directly.
#[derive(Default)]
pub struct StationPowerBuffers {
    /// Current energy in each station's buffer (Joules).
    energy_buffers: Vec<Energy>,
    /// Maximum capacity per station.
    energy_capacities: Vec<Energy>,
    /// Which power network each station belongs to (None = no power).
    network_ids: Vec<Option<PowerNetworkId>>,
    /// Station IDs for wake event routing.
    consumer_types: Vec<PowerConsumerType>,
    /// Tracks which stations are waiting for power (couldn't consume last tick).
    waiting_for_power: Vec<bool>,
}

impl StationPowerBuffers {
    pub fn new() -> Self {
        Self {
            energy_buffers: Vec::new(),
            energy_capacities: Vec::new(),
            network_ids: Vec::new(),
            consumer_types: Vec::new(),
            waiting_for_power: Vec::new(),
        }
    }

    /// Registers a station as a power consumer with variable consumption.
    /// Stations consume energy per trip, not per tick.
    pub fn add_station_consumer(
        &mut self,
        network_id: Option<PowerNetworkId>,
        buffer_capacity: Energy,
        station_id: StationId,
    ) -> PowerConsumerId {
        let id = PowerConsumerId(self.energy_buffers.len());
        self.energy_buffers.push(0);
        self.energy_capacities.push(buffer_capacity);
        self.network_ids.push(network_id);
        self.consumer_types
            .push(PowerConsumerType::Station(station_id));
        self.waiting_for_power.push(false);
        id
    }

    /// Marks a consumer as waiting for power (will be woken when power arrives).
    pub fn mark_waiting_for_power(&mut self, id: PowerConsumerId) {
        if let Some(waiting) = self.waiting_for_power.get_mut(id.0) {
            *waiting = true;
        }
    }

    /// Returns true if a consumer is waiting for power.
    pub fn is_waiting_for_power(&self, id: PowerConsumerId) -> bool {
        self.waiting_for_power.get(id.0).copied().unwrap_or(false)
    }

    /// Returns the current energy in a consumer's buffer.
    pub fn energy_buffer(&self, id: PowerConsumerId) -> Energy {
        self.energy_buffers.get(id.0).copied().unwrap_or(0)
    }

    /// Returns the consumer type for a consumer.
    pub fn consumer_type(&self, id: PowerConsumerId) -> Option<PowerConsumerType> {
        self.consumer_types.get(id.0).copied()
    }

    /// Returns the power network ID for a consumer.
    pub fn network_id(&self, id: PowerConsumerId) -> Option<PowerNetworkId> {
        self.network_ids.get(id.0).copied().flatten()
    }

    /// Consume a variable amount of energy from a consumer's buffer.
    /// Used for station trip costs. Returns true if successful.
    pub fn consume_amount(&mut self, id: PowerConsumerId, amount: Energy) -> bool {
        let idx = id.0;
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
        let idx = id.0;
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
        self.energy_buffers.get(id.0).copied().unwrap_or(0)
    }

    /// Fills station buffers based on network satisfaction ratios.
    ///
    /// This is a bridge method for station power while factories use satisfaction directly.
    /// Stations accumulate energy proportional to satisfaction each tick.
    pub fn fill_station_buffers(&mut self, satisfactions: &[u64]) -> Vec<PowerConsumerType> {
        use crate::power::POWER_SCALE;

        let mut woken_consumers = Vec::new();

        for i in 0..self.network_ids.len() {
            let Some(network_id) = self.network_ids[i] else {
                continue;
            };

            let satisfaction = satisfactions
                .get(network_id.0)
                .copied()
                .unwrap_or(POWER_SCALE);
            if satisfaction == 0 {
                continue;
            }

            let was_waiting = self.waiting_for_power[i];
            let was_empty = self.energy_buffers[i] == 0;

            // Station accumulates energy based on capacity and satisfaction
            // For simplicity, add a fixed amount per tick scaled by satisfaction
            // This gives stations ~capacity/10 ticks worth of energy per tick at 100% satisfaction
            let max_add = self.energy_capacities[i] / 10;
            let add_amount = (max_add * satisfaction) >> 10; // Scale by satisfaction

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
