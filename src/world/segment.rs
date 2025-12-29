use crate::execution::{ComponentId, ExecutionStep, WakeEvent, WakeQueue};
use crate::logistics::buffer::{BeltSink, BeltSource};
use crate::logistics::buffered_connection::Connection;
use crate::logistics::{Belt, BeltEndpoints, BeltId, Router, RouterArrays, RouterId, Storage};
use crate::power::PowerNetworkId;
use crate::production::{FactoryArrays, FactoryId, WAKE_LIST_THRESHOLD};
use crate::types::{Energy, Ticks};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Identifier for storage within a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StorageId(pub usize);

/// Identifier for a power consumer within a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SegmentConsumerId(pub usize);

/// Type of power consumer (for wake event routing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PowerConsumerType {
    /// Factory with fixed per-tick consumption.
    Factory(FactoryId),
    /// Station with variable consumption (per-trip energy).
    Station(crate::types::StationId),
}

/// Segment-local energy storage for power consumers.
/// Data layout is SIMD-friendly with parallel arrays.
#[derive(Default)]
pub struct SegmentPowerBuffers {
    /// Current energy in each consumer's buffer (Joules).
    energy_buffers: Vec<Energy>,
    /// Maximum capacity per consumer.
    energy_capacities: Vec<Energy>,
    /// Energy consumed per tick when running (0 for variable consumers like stations).
    energy_per_tick: Vec<Energy>,
    /// Which power network each consumer belongs to (None = no power).
    network_ids: Vec<Option<PowerNetworkId>>,
    /// Consumer type (factory or station) for wake event routing.
    consumer_types: Vec<PowerConsumerType>,
    /// Tracks which consumers are waiting for power (couldn't consume last tick).
    waiting_for_power: Vec<bool>,
}

impl SegmentPowerBuffers {
    pub fn new() -> Self {
        Self {
            energy_buffers: Vec::new(),
            energy_capacities: Vec::new(),
            energy_per_tick: Vec::new(),
            network_ids: Vec::new(),
            consumer_types: Vec::new(),
            waiting_for_power: Vec::new(),
        }
    }

    /// Registers a factory as a power consumer and returns its segment-local ID.
    pub fn add_consumer(
        &mut self,
        network_id: Option<PowerNetworkId>,
        buffer_capacity: Energy,
        energy_per_tick: Energy,
        factory_id: FactoryId,
    ) -> SegmentConsumerId {
        let id = SegmentConsumerId(self.energy_buffers.len());
        self.energy_buffers.push(0);
        self.energy_capacities.push(buffer_capacity);
        self.energy_per_tick.push(energy_per_tick);
        self.network_ids.push(network_id);
        self.consumer_types
            .push(PowerConsumerType::Factory(factory_id));
        self.waiting_for_power.push(false);
        id
    }

    /// Registers a station as a power consumer with variable consumption.
    /// Stations don't have per-tick consumption; they consume energy per trip.
    pub fn add_station_consumer(
        &mut self,
        network_id: Option<PowerNetworkId>,
        buffer_capacity: Energy,
        station_id: crate::types::StationId,
    ) -> SegmentConsumerId {
        let id = SegmentConsumerId(self.energy_buffers.len());
        self.energy_buffers.push(0);
        self.energy_capacities.push(buffer_capacity);
        self.energy_per_tick.push(0); // Variable consumption, not per-tick
        self.network_ids.push(network_id);
        self.consumer_types
            .push(PowerConsumerType::Station(station_id));
        self.waiting_for_power.push(false);
        id
    }

    /// Check if consumer has enough energy for a single tick.
    pub fn can_consume(&self, id: SegmentConsumerId) -> bool {
        let idx = id.0;
        if idx >= self.energy_buffers.len() {
            return false;
        }
        let required = self.energy_per_tick[idx];
        self.energy_buffers[idx] >= required
    }

    /// Consume energy from a consumer's buffer for a single tick. Returns true if powered.
    pub fn consume(&mut self, id: SegmentConsumerId) -> bool {
        let idx = id.0;
        if idx >= self.energy_buffers.len() {
            return false;
        }

        let per_tick = self.energy_per_tick[idx];
        if per_tick == 0 {
            return true; // No power requirement
        }

        let available = self.energy_buffers[idx];

        if available >= per_tick {
            self.energy_buffers[idx] -= per_tick;
            // Consumer is no longer waiting for power
            self.waiting_for_power[idx] = false;
            true
        } else {
            // Not enough energy - stall completely
            false
        }
    }

    /// Marks a consumer as waiting for power (will be woken when power arrives).
    pub fn mark_waiting_for_power(&mut self, id: SegmentConsumerId) {
        if let Some(waiting) = self.waiting_for_power.get_mut(id.0) {
            *waiting = true;
        }
    }

    /// Returns true if a consumer is waiting for power.
    pub fn is_waiting_for_power(&self, id: SegmentConsumerId) -> bool {
        self.waiting_for_power.get(id.0).copied().unwrap_or(false)
    }

    /// Returns the current energy in a consumer's buffer.
    pub fn energy_buffer(&self, id: SegmentConsumerId) -> Energy {
        self.energy_buffers.get(id.0).copied().unwrap_or(0)
    }

    /// Returns the factory ID for a consumer (if it's a factory).
    pub fn factory_for_consumer(&self, id: SegmentConsumerId) -> Option<FactoryId> {
        match self.consumer_types.get(id.0)? {
            PowerConsumerType::Factory(fid) => Some(*fid),
            PowerConsumerType::Station(_) => None,
        }
    }

    /// Returns the consumer type for a consumer.
    pub fn consumer_type(&self, id: SegmentConsumerId) -> Option<PowerConsumerType> {
        self.consumer_types.get(id.0).copied()
    }

    /// Returns the power network ID for a consumer.
    pub fn network_id(&self, id: SegmentConsumerId) -> Option<PowerNetworkId> {
        self.network_ids.get(id.0).copied().flatten()
    }

    /// Consume a variable amount of energy from a consumer's buffer.
    /// Used for station trip costs. Returns true if successful.
    pub fn consume_amount(&mut self, id: SegmentConsumerId, amount: Energy) -> bool {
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
    pub fn add_energy(&mut self, id: SegmentConsumerId, amount: Energy) {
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

    /// Calculate total demand for a specific network.
    pub fn demand_for_network(&self, network_id: PowerNetworkId) -> Energy {
        let mut total = 0;
        for i in 0..self.network_ids.len() {
            if self.network_ids[i] == Some(network_id) {
                let space = self.energy_capacities[i].saturating_sub(self.energy_buffers[i]);
                total += space;
            }
        }
        total
    }

    /// Fill buffers for a specific network with proportional share.
    /// Returns consumers that were waiting for power and now have enough to run.
    pub fn fill_from_network(
        &mut self,
        network_id: PowerNetworkId,
        available_energy: Energy,
        total_demand: Energy,
    ) -> Vec<PowerConsumerType> {
        let mut woken_consumers = Vec::new();

        if total_demand == 0 || available_energy == 0 {
            return woken_consumers;
        }

        for i in 0..self.network_ids.len() {
            if self.network_ids[i] == Some(network_id) {
                let was_waiting = self.waiting_for_power[i];
                let could_consume_before = self.energy_buffers[i] >= self.energy_per_tick[i];

                let space = self.energy_capacities[i].saturating_sub(self.energy_buffers[i]);
                if space == 0 {
                    continue;
                }

                if available_energy >= total_demand {
                    // Enough power: fill completely
                    self.energy_buffers[i] += space;
                } else {
                    // Not enough: distribute proportionally
                    let share = (available_energy * space) / total_demand;
                    self.energy_buffers[i] += share;
                }

                // Check if this consumer was waiting and now has enough power
                // For factories: check per_tick consumption
                // For stations: any energy means they can potentially run
                let can_consume_now = if self.energy_per_tick[i] > 0 {
                    self.energy_buffers[i] >= self.energy_per_tick[i]
                } else {
                    self.energy_buffers[i] > 0
                };
                if was_waiting && !could_consume_before && can_consume_now {
                    woken_consumers.push(self.consumer_types[i]);
                }
            }
        }

        woken_consumers
    }

    /// Returns the current buffer level for a consumer.
    pub fn buffer_level(&self, id: SegmentConsumerId) -> Energy {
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
            // Only process stations (energy_per_tick == 0)
            if self.energy_per_tick[i] != 0 {
                continue;
            }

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

/// SoA storage for belt sleep/wake state.
/// Indexed by BeltId.0 (dense indices within segment).
#[derive(Debug, Default)]
pub struct BeltSleepArrays {
    // === HOT PATH ===
    /// SleepState.is_awake - checked every tick
    is_awake: Vec<bool>,
    /// SleepState.wake_at_tick - checked during wake_timed_components
    wake_at_tick: Vec<Option<Ticks>>,

    // === WARM PATH ===
    /// SleepState.last_computed_tick - for lazy observation
    last_computed_tick: Vec<Ticks>,
}

impl BeltSleepArrays {
    /// Creates a new empty belt sleep arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of belts tracked.
    pub fn len(&self) -> usize {
        self.is_awake.len()
    }

    /// Returns true if there are no belts.
    pub fn is_empty(&self) -> bool {
        self.is_awake.is_empty()
    }

    /// Adds a belt's sleep state (starts awake).
    pub fn add(&mut self) {
        self.is_awake.push(true);
        self.wake_at_tick.push(None);
        self.last_computed_tick.push(0);
    }

    /// Adds a belt with initial state (for deserialization).
    pub fn add_with_state(
        &mut self,
        is_awake: bool,
        wake_at_tick: Option<Ticks>,
        last_computed_tick: Ticks,
    ) {
        self.is_awake.push(is_awake);
        self.wake_at_tick.push(wake_at_tick);
        self.last_computed_tick.push(last_computed_tick);
    }

    /// Returns whether a belt is awake.
    #[inline]
    pub fn is_awake(&self, id: BeltId) -> bool {
        self.is_awake.get(id.0).copied().unwrap_or(false)
    }

    /// Sets whether a belt is awake.
    #[inline]
    pub fn set_awake(&mut self, id: BeltId, awake: bool) {
        if let Some(slot) = self.is_awake.get_mut(id.0) {
            *slot = awake;
        }
    }

    /// Wakes a belt.
    #[inline]
    pub fn wake(&mut self, id: BeltId) {
        self.set_awake(id, true);
    }

    /// Clears the awake flag for a belt.
    #[inline]
    pub fn clear_awake(&mut self, id: BeltId) {
        self.set_awake(id, false);
    }

    /// Returns the wake_at_tick for a belt.
    #[inline]
    pub fn wake_at_tick(&self, id: BeltId) -> Option<Ticks> {
        self.wake_at_tick.get(id.0).copied().flatten()
    }

    /// Schedules a timed wake for a belt.
    #[inline]
    pub fn schedule_wake(&mut self, id: BeltId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.0) {
            *slot = Some(tick);
        }
    }

    /// Clears a scheduled wake for a belt.
    #[inline]
    pub fn clear_scheduled_wake(&mut self, id: BeltId) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.0) {
            *slot = None;
        }
    }

    /// Returns the last computed tick for a belt.
    #[inline]
    pub fn last_computed_tick(&self, id: BeltId) -> Ticks {
        self.last_computed_tick.get(id.0).copied().unwrap_or(0)
    }

    /// Marks a belt as computed at the given tick.
    #[inline]
    pub fn mark_computed(&mut self, id: BeltId, tick: Ticks) {
        if let Some(slot) = self.last_computed_tick.get_mut(id.0) {
            *slot = tick;
        }
    }
}

// =============================================================================
// Segment-Local Station Arrays (for parallel drone logistics)
// =============================================================================

use crate::drone::cache::SupplierCache;
use crate::drone::messages::{
    CapacityUpdate, CargoDelivery, CargoPickup, DroneReturn, LogisticsRequest, LogisticsResponse,
};
use crate::drone::station::{StationConfig, StationSlotState};
use crate::types::{
    Coordinates, DroneNetworkId, GlobalStationId, ItemType, RequestId, SegmentId,
    SegmentLocalStationId, StationSlotId,
};

/// SoA (Structure-of-Arrays) storage for segment-local stations.
/// Indexed by SegmentLocalStationId (dense indices within this segment).
///
/// Stations are OWNED by segments in the parallel architecture.
/// This enables each segment to process its stations without shared mutable state.
#[derive(Debug, Default)]
pub struct SegmentStationArrays {
    // === HOT PATH (every drone scheduling tick) ===
    /// Is this station awake (has pending work)?
    is_awake: Vec<bool>,
    /// Scheduled wake tick (if sleeping).
    wake_at_tick: Vec<Option<Ticks>>,
    /// Number of drones currently available at this station.
    available_drones: Vec<u16>,
    /// Number of drones currently in flight from this station.
    in_flight_drones: Vec<u16>,

    // === WARM PATH (scheduling decisions) ===
    /// 2D coordinates for distance calculation.
    coordinates: Vec<Coordinates>,
    /// Drone network membership.
    network_ids: Vec<DroneNetworkId>,
    /// Segment-local power consumer ID.
    power_consumer_ids: Vec<SegmentConsumerId>,

    // === COLD PATH (configuration) ===
    /// Station configurations.
    configs: Vec<StationConfig>,
    /// Runtime state for each slot.
    slot_states: Vec<Vec<StationSlotState>>,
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
        power_consumer_id: SegmentConsumerId,
    ) -> SegmentLocalStationId {
        let local_id = SegmentLocalStationId(self.is_awake.len() as u32);

        // Initialize slot states from config
        let slot_states: Vec<StationSlotState> = config
            .slots
            .iter()
            .map(|_| StationSlotState::default())
            .collect();

        let total_drones = config.total_drones;

        self.is_awake.push(true); // Start awake
        self.wake_at_tick.push(None);
        self.available_drones.push(total_drones);
        self.in_flight_drones.push(0);
        self.coordinates.push(coordinates);
        self.network_ids.push(network_id);
        self.power_consumer_ids.push(power_consumer_id);
        self.configs.push(config);
        self.slot_states.push(slot_states);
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

    /// Returns the number of available drones.
    #[inline]
    pub fn available_drones(&self, id: SegmentLocalStationId) -> u16 {
        self.available_drones
            .get(id.0 as usize)
            .copied()
            .unwrap_or(0)
    }

    /// Dispatches a drone (decrements available, increments in-flight).
    /// Returns true if successful.
    #[inline]
    pub fn dispatch_drone(&mut self, id: SegmentLocalStationId) -> bool {
        let idx = id.0 as usize;
        if idx >= self.available_drones.len() {
            return false;
        }
        if self.available_drones[idx] == 0 {
            return false;
        }
        self.available_drones[idx] -= 1;
        self.in_flight_drones[idx] += 1;
        true
    }

    /// Returns a drone to the station (increments available, decrements in-flight).
    #[inline]
    pub fn return_drone(&mut self, id: SegmentLocalStationId) {
        let idx = id.0 as usize;
        if idx >= self.available_drones.len() {
            return;
        }
        self.available_drones[idx] += 1;
        self.in_flight_drones[idx] = self.in_flight_drones[idx].saturating_sub(1);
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
    pub fn power_consumer_id(&self, id: SegmentLocalStationId) -> SegmentConsumerId {
        self.power_consumer_ids
            .get(id.0 as usize)
            .copied()
            .unwrap_or(SegmentConsumerId(0))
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

    /// Returns a reference to slot state.
    pub fn slot_state(
        &self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
    ) -> Option<&StationSlotState> {
        self.slot_states.get(station_id.0 as usize)?.get(slot_id.0)
    }

    /// Returns a mutable reference to slot state.
    pub fn slot_state_mut(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
    ) -> Option<&mut StationSlotState> {
        self.slot_states
            .get_mut(station_id.0 as usize)?
            .get_mut(slot_id.0)
    }

    /// Adds items to a station slot.
    pub fn add_items(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        if let Some(state) = self.slot_state_mut(station_id, slot_id) {
            state.add_items(quantity);
        }
    }

    /// Removes items from a station slot (for pickup by drones).
    pub fn remove_items(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        if let Some(state) = self.slot_state_mut(station_id, slot_id) {
            state.remove_items(quantity);
        }
    }

    /// Calculates the distance to a target coordinate.
    pub fn distance_to(&self, station_id: SegmentLocalStationId, target: Coordinates) -> f32 {
        self.coordinates(station_id).distance_to(&target)
    }

    /// Calculates energy cost for a given distance.
    pub fn energy_for_distance(
        &self,
        station_id: SegmentLocalStationId,
        distance: f32,
    ) -> crate::types::Energy {
        let config = match self.config(station_id) {
            Some(c) => c,
            None => return 0,
        };
        (distance * config.energy_per_distance as f32) as crate::types::Energy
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
    pub fn demand_slots_needing(
        &self,
        station_id: SegmentLocalStationId,
    ) -> Vec<(StationSlotId, crate::types::ItemType, u32)> {
        let idx = station_id.0 as usize;
        let config = match self.configs.get(idx) {
            Some(c) => c,
            None => return vec![],
        };
        let states = match self.slot_states.get(idx) {
            Some(s) => s,
            None => return vec![],
        };

        let mut result = Vec::new();
        for (i, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_demand() {
                continue;
            }
            let state = &states[i];
            let available_space = state.available_to_receive(slot_config.capacity);
            if available_space >= slot_config.min_batch_size {
                result.push((StationSlotId(i), slot_config.item_type, available_space));
            }
        }
        result
    }

    /// Returns supply slots with available items.
    pub fn supply_slots(
        &self,
        station_id: SegmentLocalStationId,
    ) -> Vec<(StationSlotId, crate::types::ItemType, u32)> {
        let idx = station_id.0 as usize;
        let config = match self.configs.get(idx) {
            Some(c) => c,
            None => return vec![],
        };
        let states = match self.slot_states.get(idx) {
            Some(s) => s,
            None => return vec![],
        };

        let mut result = Vec::new();
        for (i, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_supply() {
                continue;
            }
            let state = &states[i];
            let available = state.available_to_supply();
            if available > 0 {
                result.push((StationSlotId(i), slot_config.item_type, available));
            }
        }
        result
    }
}

// =============================================================================
// Segment Drone Queues (for IPC with drone network)
// =============================================================================

/// Interval between capacity broadcasts (in ticks).
pub const CAPACITY_BROADCAST_INTERVAL: Ticks = 10;

/// Segment-local queues for drone logistics IPC.
///
/// Uses fully double-buffered queues for lock-free parallel execution:
/// - Segments write to `outgoing_*` during segment phase
/// - Networks read from `pending_*` during network phase
/// - Networks write to `incoming_*_write`, segments read from `incoming_*_read`
/// - At sync barrier: swap all buffers with `std::mem::swap`
///
/// This design enables true parallel execution with `std::thread::scope` without any locks.
#[derive(Debug)]
pub struct SegmentDroneQueues {
    // === OUTGOING (Segments write current tick) ===
    /// Logistics requests to network (current tick).
    outgoing_requests: Vec<LogisticsRequest>,
    /// Capacity updates to network (current tick).
    outgoing_capacity: Vec<CapacityUpdate>,

    // === PENDING (Networks read from previous tick) ===
    /// Logistics requests for network to process.
    pending_requests: Vec<LogisticsRequest>,
    /// Capacity updates for network to process.
    pending_capacity: Vec<CapacityUpdate>,

    // === INCOMING: Double-buffered for lock-free parallel access ===
    /// Responses from network (write buffer - networks write here).
    incoming_responses_write: Vec<LogisticsResponse>,
    /// Responses from network (read buffer - segments read here).
    incoming_responses_read: Vec<LogisticsResponse>,

    /// Cargo pickups (write buffer - networks write here).
    incoming_pickups_write: Vec<CargoPickup>,
    /// Cargo pickups (read buffer - segments read here).
    incoming_pickups_read: Vec<CargoPickup>,

    /// Cargo deliveries (write buffer - networks write here).
    incoming_cargo_write: Vec<CargoDelivery>,
    /// Cargo deliveries (read buffer - segments read here).
    incoming_cargo_read: Vec<CargoDelivery>,

    /// Drone returns (write buffer - networks write here).
    incoming_drone_returns_write: Vec<DroneReturn>,
    /// Drone returns (read buffer - segments read here).
    incoming_drone_returns_read: Vec<DroneReturn>,

    /// Local supplier cache (updated from network broadcasts).
    supplier_cache: SupplierCache,
    /// Ticks until next capacity broadcast.
    capacity_broadcast_countdown: Ticks,

    /// Next request ID to assign.
    next_request_id: u64,
}

impl Default for SegmentDroneQueues {
    fn default() -> Self {
        Self {
            outgoing_requests: Vec::new(),
            outgoing_capacity: Vec::new(),
            pending_requests: Vec::new(),
            pending_capacity: Vec::new(),
            incoming_responses_write: Vec::new(),
            incoming_responses_read: Vec::new(),
            incoming_pickups_write: Vec::new(),
            incoming_pickups_read: Vec::new(),
            incoming_cargo_write: Vec::new(),
            incoming_cargo_read: Vec::new(),
            incoming_drone_returns_write: Vec::new(),
            incoming_drone_returns_read: Vec::new(),
            supplier_cache: SupplierCache::default(),
            capacity_broadcast_countdown: CAPACITY_BROADCAST_INTERVAL,
            next_request_id: 0,
        }
    }
}

impl SegmentDroneQueues {
    /// Creates a new empty drone queues structure.
    pub fn new() -> Self {
        Self::default()
    }

    // === Outgoing queue methods (segments write) ===

    /// Pushes a logistics request to the outgoing queue.
    pub fn push_request(&mut self, request: LogisticsRequest) {
        self.outgoing_requests.push(request);
    }

    /// Pushes a capacity update to the outgoing queue.
    pub fn push_capacity_update(&mut self, update: CapacityUpdate) {
        self.outgoing_capacity.push(update);
    }

    // === Pending queue methods (networks read at barrier) ===

    /// Drains pending requests (for network processing).
    pub fn drain_pending_requests(&mut self) -> impl Iterator<Item = LogisticsRequest> + '_ {
        self.pending_requests.drain(..)
    }

    /// Drains pending capacity updates (for network processing).
    pub fn drain_pending_capacity(&mut self) -> impl Iterator<Item = CapacityUpdate> + '_ {
        self.pending_capacity.drain(..)
    }

    // === Incoming queue methods (networks write to _write, segments read from _read) ===

    /// Pushes an incoming response to the write buffer (called at barrier).
    pub fn push_response(&mut self, response: LogisticsResponse) {
        self.incoming_responses_write.push(response);
    }

    /// Pushes an incoming cargo pickup to the write buffer (called at barrier).
    pub fn push_pickup(&mut self, pickup: CargoPickup) {
        self.incoming_pickups_write.push(pickup);
    }

    /// Pushes an incoming cargo delivery to the write buffer (called at barrier).
    pub fn push_cargo(&mut self, cargo: CargoDelivery) {
        self.incoming_cargo_write.push(cargo);
    }

    /// Pushes an incoming drone return to the write buffer (called at barrier).
    pub fn push_drone_return(&mut self, drone_return: DroneReturn) {
        self.incoming_drone_returns_write.push(drone_return);
    }

    /// Drains all incoming cargo pickups from the read buffer (called by segment).
    pub fn drain_incoming_pickups(&mut self) -> impl Iterator<Item = CargoPickup> + '_ {
        self.incoming_pickups_read.drain(..)
    }

    /// Drains all incoming cargo deliveries from the read buffer (called by segment).
    pub fn drain_incoming_cargo(&mut self) -> impl Iterator<Item = CargoDelivery> + '_ {
        self.incoming_cargo_read.drain(..)
    }

    /// Drains all incoming drone returns from the read buffer (called by segment).
    pub fn drain_incoming_drone_returns(&mut self) -> impl Iterator<Item = DroneReturn> + '_ {
        self.incoming_drone_returns_read.drain(..)
    }

    /// Drains all incoming responses from the read buffer (called by segment).
    pub fn drain_incoming_responses(&mut self) -> impl Iterator<Item = LogisticsResponse> + '_ {
        self.incoming_responses_read.drain(..)
    }

    // === Sync barrier: swap all buffers ===

    /// Returns a copy of outgoing capacity updates (for broadcasting to all segment caches).
    pub fn get_outgoing_capacity(&self) -> Vec<CapacityUpdate> {
        self.outgoing_capacity.clone()
    }

    /// Swaps all double-buffered queues for the next tick.
    /// Called at the sync barrier between segment and network phases.
    ///
    /// After this call:
    /// - Previous `outgoing_*` contents are in `pending_*` for network processing
    /// - Previous `incoming_*_write` contents are in `incoming_*_read` for segment processing
    pub fn swap_buffers(&mut self) {
        // Swap outgoing → pending
        std::mem::swap(&mut self.outgoing_requests, &mut self.pending_requests);
        std::mem::swap(&mut self.outgoing_capacity, &mut self.pending_capacity);

        // Swap incoming write → read
        std::mem::swap(
            &mut self.incoming_responses_write,
            &mut self.incoming_responses_read,
        );
        std::mem::swap(
            &mut self.incoming_pickups_write,
            &mut self.incoming_pickups_read,
        );
        std::mem::swap(
            &mut self.incoming_cargo_write,
            &mut self.incoming_cargo_read,
        );
        std::mem::swap(
            &mut self.incoming_drone_returns_write,
            &mut self.incoming_drone_returns_read,
        );
    }

    // === Supplier cache ===

    /// Returns a reference to the supplier cache.
    pub fn supplier_cache(&self) -> &SupplierCache {
        &self.supplier_cache
    }

    /// Returns a mutable reference to the supplier cache.
    pub fn supplier_cache_mut(&mut self) -> &mut SupplierCache {
        &mut self.supplier_cache
    }

    // === Request ID generation ===

    /// Generates the next request ID.
    pub fn next_request_id(&mut self) -> RequestId {
        let id = RequestId(self.next_request_id);
        self.next_request_id += 1;
        id
    }

    // === Capacity broadcast countdown ===

    /// Returns true if it's time to broadcast capacity updates.
    pub fn should_broadcast_capacity(&self) -> bool {
        self.capacity_broadcast_countdown == 0
    }

    /// Decrements the capacity broadcast countdown.
    pub fn tick_broadcast_countdown(&mut self) {
        if self.capacity_broadcast_countdown > 0 {
            self.capacity_broadcast_countdown -= 1;
        }
    }

    /// Resets the capacity broadcast countdown.
    pub fn reset_broadcast_countdown(&mut self) {
        self.capacity_broadcast_countdown = CAPACITY_BROADCAST_INTERVAL;
    }
}

/// Tracks a pending logistics request for rejection handling.
#[derive(Debug, Clone, Copy)]
pub struct PendingRequest {
    /// The station that made this request.
    pub station_id: SegmentLocalStationId,
    /// The power consumer ID for energy refunds.
    pub consumer_id: SegmentConsumerId,
    /// When the request was submitted.
    pub submitted_at: Ticks,
}

/// Nodes that can participate in a segment execution graph.
/// Note: Routers are not nodes - they operate directly on belts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeId {
    Factory(FactoryId),
    Storage(StorageId),
    /// Station slot for drone logistics (world-level, belt transfers handled by World).
    StationSlot(crate::types::StationId, crate::types::StationSlotId),
}

/// Points at a specific connection slot on a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnectionKind {
    Input,
    Output,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnectionHandle {
    pub node: NodeId,
    pub kind: ConnectionKind,
    pub index: usize,
}

/// An edge represents a belt connecting two node connections.
#[derive(Debug, Clone)]
pub struct Edge {
    pub belt: BeltId,
    pub from: ConnectionHandle,
    pub to: ConnectionHandle,
    /// Component to wake when items arrive at belt front (downstream consumer).
    pub wake_on_front_item: ComponentId,
    /// Component to wake when space opens at belt back (upstream producer).
    pub wake_on_back_space: ComponentId,
}

impl Edge {
    /// Creates a new edge with wake targets derived from connection handles.
    pub fn new(belt: BeltId, from: ConnectionHandle, to: ConnectionHandle) -> Self {
        Self {
            belt,
            from,
            to,
            wake_on_front_item: to.node.into(),
            wake_on_back_space: from.node.into(),
        }
    }
}

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    /// This segment's ID (for GlobalStationId construction).
    id: SegmentId,
    belts: Vec<Belt>,
    /// Storages in this segment.
    storages: Vec<Storage>,
    /// SoA router execution state (parallel arrays for hot-path performance).
    router_arrays: RouterArrays,
    edges: Vec<Edge>,
    /// Maps belt IDs to edge indices for O(1) wake event routing.
    belt_to_edge: HashMap<BeltId, usize>,
    /// Segment-local power buffers for all power consumers.
    power_buffers: SegmentPowerBuffers,
    /// SoA factory execution state (parallel arrays for hot-path performance).
    factory_arrays: FactoryArrays,
    /// SoA belt sleep/wake state (parallel arrays for hot-path performance).
    belt_sleep_arrays: BeltSleepArrays,
    /// Current simulation tick (for lazy evaluation scheduling).
    current_tick: Ticks,
    /// Wake event queue for lazy evaluation.
    wake_queue: WakeQueue,

    // === Linear Execution Order ===
    /// Pre-computed topological execution order (sources first, sinks last).
    execution_order: Vec<ExecutionStep>,
    /// Wake bitmap indexed by position in execution_order.
    wake_bitmap: Vec<bool>,
    /// If true, execution_order needs to be recomputed (topology changed).
    order_dirty: bool,
    /// Maps BeltId.0 to index in execution_order for O(1) lookup.
    belt_to_order_index: Vec<usize>,
    /// Maps RouterId.0 to index in execution_order for O(1) lookup.
    router_to_order_index: Vec<usize>,
    /// Maps flattened NodeId to index in execution_order for O(1) lookup.
    /// Layout: [Factory(0), Factory(1), ..., Storage(0), Storage(1), ...]
    node_to_order_index: Vec<usize>,
    /// Sparse set of ticks with scheduled work (for O(1) segment skip check).
    scheduled_wake_ticks: BTreeSet<Ticks>,

    // === Segment-Local Drone Logistics (for parallel execution) ===
    /// Segment-local station storage (for parallel drone logistics).
    station_arrays: SegmentStationArrays,
    /// IPC queues for communication with drone networks.
    drone_queues: SegmentDroneQueues,
    /// Pending logistics requests for rejection handling.
    pending_requests: HashMap<RequestId, PendingRequest>,

    // === Compiled Execution (Mega-Factory Mode) ===
    /// Compiled segment state (when segment is compiled into mega-factory mode).
    compiled_state: Option<crate::execution::CompiledSegmentState>,

    // === Power Satisfaction ===
    /// Cached network satisfaction ratios (0-1024), indexed by PowerNetworkId.
    /// Updated by World before each run() call.
    network_satisfactions: Vec<u64>,
}

impl Segment {
    /// Creates a new segment with an assigned ID.
    ///
    /// Factories and routers must be created with their respective arrays before calling this.
    /// The factory_arrays and router_arrays parameters should contain the execution state.
    ///
    /// The segment_id is used for constructing GlobalStationId when adding stations.
    pub fn with_id(
        segment_id: SegmentId,
        belts: Vec<Belt>,
        mut factory_arrays: FactoryArrays,
        router_arrays: RouterArrays,
        storages: Vec<Storage>,
        edges: Vec<Edge>,
    ) -> Self {
        let mut belt_to_edge: HashMap<BeltId, usize> = HashMap::new();
        for (idx, edge) in edges.iter().enumerate() {
            belt_to_edge.insert(edge.belt, idx);
        }

        // Auto-register powered factories with segment-local power buffers
        let mut power_buffers = SegmentPowerBuffers::new();

        for i in 0..factory_arrays.len() {
            let id = FactoryId(i);
            // Get power config from arrays
            if let Some(config) = factory_arrays.config(id)
                && config.energy_per_tick > 0
            {
                let consumer_id = power_buffers.add_consumer(
                    config.network_id,
                    config.energy_buffer_capacity,
                    config.energy_per_tick,
                    id,
                );
                factory_arrays.set_power_consumer(id, consumer_id);
            }
        }

        // Initialize belt sleep arrays from belt sleep states
        let mut belt_sleep_arrays = BeltSleepArrays::new();
        for belt in &belts {
            let ss = belt.sleep_state();
            belt_sleep_arrays.add_with_state(ss.is_awake, ss.wake_at_tick, ss.last_computed_tick);
        }

        let mut segment = Self {
            id: segment_id,
            belts,
            storages,
            router_arrays,
            edges,
            belt_to_edge,
            power_buffers,
            factory_arrays,
            belt_sleep_arrays,
            current_tick: 0,
            wake_queue: WakeQueue::new(),
            // Linear execution order (will be computed below)
            execution_order: Vec::new(),
            wake_bitmap: Vec::new(),
            order_dirty: true,
            belt_to_order_index: Vec::new(),
            router_to_order_index: Vec::new(),
            node_to_order_index: Vec::new(),
            scheduled_wake_ticks: BTreeSet::new(),
            // Segment-local drone logistics
            station_arrays: SegmentStationArrays::new(),
            drone_queues: SegmentDroneQueues::new(),
            pending_requests: HashMap::new(),
            // Compiled execution (not compiled by default)
            compiled_state: None,
            // Power satisfaction (populated by World before run)
            network_satisfactions: Vec::new(),
        };

        // Build the initial execution order
        segment.recompute_execution_order();

        segment
    }

    /// Creates a new segment with a default ID of 0.
    ///
    /// This is a backward-compatible constructor for existing code.
    /// For explicit segment IDs (needed for GlobalStationId construction), use `with_id`.
    pub fn new(
        belts: Vec<Belt>,
        factory_arrays: FactoryArrays,
        router_arrays: RouterArrays,
        storages: Vec<Storage>,
        edges: Vec<Edge>,
    ) -> Self {
        Self::with_id(
            SegmentId(0),
            belts,
            factory_arrays,
            router_arrays,
            storages,
            edges,
        )
    }

    /// Returns the number of factories in this segment.
    pub fn factory_count(&self) -> usize {
        self.factory_arrays.len()
    }

    /// Returns a reference to the router arrays in this segment.
    pub fn router_arrays(&self) -> &RouterArrays {
        &self.router_arrays
    }

    /// Returns a reference to the storages in this segment.
    pub fn storages(&self) -> &[Storage] {
        &self.storages
    }

    /// Returns a reference to the belts in this segment.
    pub fn belts(&self) -> &[Belt] {
        &self.belts
    }

    /// Returns a reference to the edges in this segment.
    pub fn edges(&self) -> &[Edge] {
        &self.edges
    }

    /// Returns this segment's ID.
    pub fn id(&self) -> SegmentId {
        self.id
    }

    /// Returns a reference to the segment-local station arrays.
    pub fn station_arrays(&self) -> &SegmentStationArrays {
        &self.station_arrays
    }

    /// Returns a mutable reference to the segment-local station arrays.
    pub fn station_arrays_mut(&mut self) -> &mut SegmentStationArrays {
        &mut self.station_arrays
    }

    /// Returns a reference to the drone queues for IPC.
    pub fn drone_queues(&self) -> &SegmentDroneQueues {
        &self.drone_queues
    }

    /// Returns a mutable reference to the drone queues for IPC.
    pub fn drone_queues_mut(&mut self) -> &mut SegmentDroneQueues {
        &mut self.drone_queues
    }

    /// Returns a reference to pending logistics requests.
    pub fn pending_requests(&self) -> &HashMap<RequestId, PendingRequest> {
        &self.pending_requests
    }

    // =========================================================================
    // Segment Compilation Validation
    // =========================================================================

    /// Validates this segment for compilation eligibility.
    ///
    /// Returns a `ValidationResult` containing:
    /// - Whether the segment is valid for compilation
    /// - Detected source nodes (no intra-segment inputs)
    /// - Detected destination nodes (no intra-segment outputs)
    /// - Any validation errors or warnings
    ///
    /// A segment is valid for compilation if:
    /// 1. It has at least one source node AND at least one dest node (not cycle-only)
    /// 2. All factories have sufficient input/output connections
    /// 3. All belt speeds can handle required throughput
    /// 4. Upstream production can satisfy downstream consumption
    pub fn validate(&self) -> crate::world::validation::ValidationResult {
        use crate::world::validation::{FlowGraph, ValidationError, ValidationResult};

        let mut result = ValidationResult::new();

        // Build the flow graph
        let flow_graph = FlowGraph::build(self);

        // Detect source and dest nodes
        result.source_nodes = flow_graph.source_nodes();
        result.dest_nodes = flow_graph.dest_nodes();

        // Validate not cycle-only
        if result.source_nodes.is_empty() {
            result.errors.push(ValidationError::NoSourceNodes {
                cycle_sccs: flow_graph.compute_cycle_sccs(),
            });
        }
        if result.dest_nodes.is_empty() {
            result.errors.push(ValidationError::NoDestNodes {
                cycle_sccs: flow_graph.compute_cycle_sccs(),
            });
        }

        // Throughput validation
        result
            .errors
            .extend(crate::world::validation::validate_throughput(&flow_graph));

        result.is_valid = result.errors.is_empty();
        result
    }

    // =========================================================================
    // Compiled Execution (Mega-Factory Mode)
    // =========================================================================

    /// Returns true if this segment is currently compiled (in mega-factory mode).
    pub fn is_compiled(&self) -> bool {
        self.compiled_state.is_some()
    }

    /// Returns the compiled state, if any.
    pub fn compiled_state(&self) -> Option<&crate::execution::CompiledSegmentState> {
        self.compiled_state.as_ref()
    }

    /// Compiles this segment into compiled execution mode.
    ///
    /// This validates the segment first and returns an error if validation fails.
    /// When compiled, only source and destination nodes execute:
    /// - Source nodes run normally but their internal outputs are ignored
    /// - Dest nodes run normally but their internal input requirements are waived
    /// - Everything in between (belts, routers, intermediate factories) is skipped
    ///
    /// # Arguments
    /// - `mode`: Compilation mode (Soft or Hard) for interruption handling
    ///
    /// # Returns
    /// - `Ok(())` if compilation succeeded
    /// - `Err(ValidationResult)` if validation failed
    pub fn compile(
        &mut self,
        mode: crate::execution::CompilationMode,
    ) -> Result<(), crate::world::validation::ValidationResult> {
        // Validate first
        let validation = self.validate();
        if !validation.is_valid {
            return Err(validation);
        }

        // Create compiled state with source and dest nodes from validation
        let compiled = crate::execution::CompiledSegmentState::new(
            mode,
            validation.source_nodes,
            validation.dest_nodes,
        );

        self.compiled_state = Some(compiled);
        Ok(())
    }

    /// Decompiles this segment back to interpreted execution mode.
    ///
    /// This clears the compiled state and resumes normal per-component execution.
    pub fn decompile(&mut self) {
        self.compiled_state = None;
    }

    // =========================================================================
    // Station Management (Segment-Local Drone Logistics)
    // =========================================================================

    /// Adds a station to this segment and returns its global ID.
    ///
    /// This method:
    /// 1. Registers a power consumer for the station with segment power buffers
    /// 2. Adds the station to segment-local station arrays
    /// 3. Returns the GlobalStationId for network communication
    pub fn add_station(
        &mut self,
        config: StationConfig,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
        power_network_id: Option<PowerNetworkId>,
    ) -> GlobalStationId {
        // Register station as power consumer (uses station ID as placeholder; will be updated)
        let consumer_id = self.power_buffers.add_station_consumer(
            power_network_id,
            config.energy_buffer_capacity,
            crate::types::StationId(self.station_arrays.len()),
        );

        // Add to station arrays with segment ID for GlobalStationId construction
        let local_id =
            self.station_arrays
                .add(self.id, config, coordinates, network_id, consumer_id);

        GlobalStationId {
            segment_id: self.id,
            local_id,
        }
    }

    /// Generates a new unique request ID for this segment.
    ///
    /// Uses segment ID in high bits to ensure uniqueness across segments.
    fn next_request_id(&self) -> RequestId {
        // Use segment_id in high 16 bits, counter in low 48 bits
        let counter = self.pending_requests.len() as u64;
        let id = ((self.id.0 as u64) << 48) | (counter & 0xFFFF_FFFF_FFFF);
        RequestId(id)
    }

    // =========================================================================
    // Drone Logistics - Incoming Message Draining
    // =========================================================================

    /// Processes incoming cargo deliveries from the drone network.
    ///
    /// Called at the start of each tick to receive items from completed drone trips.
    /// Wakes the station when items arrive.
    pub fn drain_incoming_cargo(&mut self) {
        for cargo in self.drone_queues.drain_incoming_cargo() {
            // Only process cargo destined for this segment
            if cargo.dest_station.segment_id != self.id {
                continue;
            }

            let local_id = cargo.dest_station.local_id;
            self.station_arrays
                .add_items(local_id, cargo.dest_slot, cargo.quantity);

            // Wake station when items arrive
            self.station_arrays.wake(local_id);
        }
    }

    /// Processes cargo pickup notifications from the drone network.
    ///
    /// Called at the start of each tick to remove items from supplier stations
    /// when flights are scheduled. This decrements the supplier's inventory and
    /// immediately broadcasts updated capacity to prevent stale cache issues.
    pub fn drain_incoming_pickups(&mut self) {
        let current_tick = self.current_tick;

        // Collect pickups first to avoid borrow conflict with broadcast
        let pickups: Vec<_> = self.drone_queues.drain_incoming_pickups().collect();

        for pickup in pickups {
            // Only process pickups for this segment
            if pickup.supplier.segment_id != self.id {
                continue;
            }

            let local_id = pickup.supplier.local_id;
            self.station_arrays
                .remove_items(local_id, pickup.slot_id, pickup.quantity);

            // Immediately broadcast updated capacity for this slot to minimize cache staleness
            self.broadcast_slot_capacity(local_id, pickup.slot_id, pickup.item_type, current_tick);
        }
    }

    /// Broadcasts capacity for a single supply slot.
    ///
    /// Used for immediate capacity updates after pickups to minimize cache staleness.
    fn broadcast_slot_capacity(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        item_type: ItemType,
        tick: Ticks,
    ) {
        let coordinates = self.station_arrays.coordinates(station_id);
        let network_id = self.station_arrays.network_id(station_id);

        let available = self
            .station_arrays
            .slot_state(station_id, slot_id)
            .map(|s| s.available_to_supply())
            .unwrap_or(0);

        let update = CapacityUpdate {
            supplier: GlobalStationId {
                segment_id: self.id,
                local_id: station_id,
            },
            slot_id,
            item_type,
            available,
            coordinates,
            network_id,
            tick,
        };

        self.drone_queues.push_capacity_update(update);
    }

    /// Processes drone return notifications.
    ///
    /// Called at the start of each tick to return drones to their owner stations.
    /// Wakes the station when a drone becomes available.
    pub fn drain_drone_returns(&mut self) {
        for ret in self.drone_queues.drain_incoming_drone_returns() {
            // Only process returns for this segment
            if ret.owner_station.segment_id != self.id {
                continue;
            }

            let local_id = ret.owner_station.local_id;
            self.station_arrays.return_drone(local_id);

            // Wake station - drone now available for new trips
            self.station_arrays.wake(local_id);
        }
    }

    /// Processes logistics responses (fulfilled/rejected) from the drone network.
    ///
    /// For fulfilled requests: removes from pending tracking.
    /// For rejected requests: refunds energy and returns drone.
    pub fn drain_incoming_responses(&mut self) {
        for response in self.drone_queues.drain_incoming_responses() {
            match response {
                LogisticsResponse::Fulfilled { request_id, .. } => {
                    // Request succeeded, remove from pending tracking
                    self.pending_requests.remove(&request_id);
                }
                LogisticsResponse::Rejected {
                    request_id,
                    energy_refund,
                    ..
                } => {
                    // Look up the pending request for safe handling
                    if let Some(pending) = self.pending_requests.remove(&request_id) {
                        // Refund energy to station
                        self.power_buffers
                            .add_energy(pending.consumer_id, energy_refund);
                        // Return drone
                        self.station_arrays.return_drone(pending.station_id);
                        // Wake station to retry
                        self.station_arrays.wake(pending.station_id);
                    }
                    // If request not found, it was already handled or expired - ignore
                }
            }
        }
    }

    // =========================================================================
    // Drone Logistics - Outgoing Request Generation
    // =========================================================================

    /// Generates logistics requests for all demanding stations.
    ///
    /// For each awake station with demand slots needing items:
    /// 1. Looks up a suitable supplier from the local cache
    /// 2. Checks energy availability and deducts cost
    /// 3. Dispatches a drone and submits a request
    pub fn generate_logistics_requests(&mut self) {
        let current_tick = self.current_tick;

        // Iterate over awake stations
        for station_idx in 0..self.station_arrays.len() {
            let station_id = SegmentLocalStationId(station_idx as u32);

            if !self.station_arrays.is_awake(station_id) {
                continue;
            }

            self.process_station_demands(station_id, current_tick);
        }
    }

    /// Processes demand slots for a single station.
    fn process_station_demands(&mut self, station_id: SegmentLocalStationId, tick: Ticks) {
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };
        let energy_per_distance = config.energy_per_distance;
        let drone_speed = config.drone_speed;

        let network_id = self.station_arrays.network_id(station_id);
        let demander_coords = self.station_arrays.coordinates(station_id);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);

        // Get demand slots needing items
        let demand_info: Vec<_> = self.collect_demand_slots(station_id);

        for (slot_id, item_type, needed) in demand_info {
            // Check if we have available drones
            if self.station_arrays.available_drones(station_id) == 0 {
                break; // No more drones available
            }

            // Use local cache as optimization to avoid submitting obviously-doomed requests.
            // The network will do the authoritative matching using its own cache.
            let supplier_info = self
                .drone_queues
                .supplier_cache()
                .find_supplier(item_type, 1, demander_coords)
                .map(|(_, _, cap)| cap.available);

            let Some(available) = supplier_info else {
                continue; // No suitable supplier in local cache
            };

            // Calculate WORST-CASE energy budget (max possible trip distance).
            // Network will refund excess after matching actual supplier.
            let max_energy_budget = self.calculate_max_trip_energy(station_id);

            // Check if we can afford worst-case trip
            if self.power_buffers.buffer_level(consumer_id) < max_energy_budget {
                // Mark as waiting for power
                self.power_buffers.mark_waiting_for_power(consumer_id);
                continue;
            }

            // Pre-pay max budget and dispatch drone
            if !self
                .power_buffers
                .consume_amount(consumer_id, max_energy_budget)
            {
                continue;
            }
            if !self.station_arrays.dispatch_drone(station_id) {
                // Failed to dispatch, refund energy
                self.power_buffers
                    .add_energy(consumer_id, max_energy_budget);
                continue;
            }

            // Create request (no target_supplier - network will match)
            let request_id = self.next_request_id();
            let quantity = needed.min(available);

            let request = LogisticsRequest {
                request_id,
                network_id,
                demander: GlobalStationId {
                    segment_id: self.id,
                    local_id: station_id,
                },
                demander_slot: slot_id,
                demander_coords,
                item_type,
                quantity,
                energy_budget: max_energy_budget,
                tick,
                energy_per_distance,
                drone_speed,
            };

            // Track pending request for rejection handling
            self.pending_requests.insert(
                request_id,
                PendingRequest {
                    station_id,
                    consumer_id,
                    submitted_at: tick,
                },
            );

            // Submit request to drone network
            self.drone_queues.push_request(request);
        }
    }

    /// Collects demand slot information for a station.
    fn collect_demand_slots(
        &self,
        station_id: SegmentLocalStationId,
    ) -> Vec<(StationSlotId, crate::types::ItemType, u32)> {
        let Some(config) = self.station_arrays.config(station_id) else {
            return Vec::new();
        };

        let mut slots = Vec::new();
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_demand() {
                continue;
            }

            let slot_id = StationSlotId(slot_idx);
            if let Some(state) = self.station_arrays.slot_state(station_id, slot_id) {
                let needed = state.space_needed(slot_config.capacity);
                if needed > 0 {
                    slots.push((slot_id, slot_config.item_type, needed));
                }
            }
        }
        slots
    }

    /// Calculates energy cost for a drone trip (round-trip distance).
    /// Note: Currently unused but kept for future network-side energy calculation after matching.
    #[allow(dead_code)]
    fn calculate_trip_energy(
        &self,
        station_id: SegmentLocalStationId,
        one_way_distance: f32,
    ) -> Energy {
        let Some(config) = self.station_arrays.config(station_id) else {
            return 0;
        };
        // Round-trip energy cost
        let round_trip = one_way_distance * 2.0;
        (round_trip as Energy) * config.energy_per_distance
    }

    /// Calculates the worst-case energy budget for a trip (using max trip distance).
    ///
    /// When submitting requests, segments pre-pay for worst-case energy.
    /// The network refunds the excess after matching the actual supplier.
    fn calculate_max_trip_energy(&self, station_id: SegmentLocalStationId) -> Energy {
        let Some(config) = self.station_arrays.config(station_id) else {
            return 0;
        };
        // Round-trip energy cost based on max trip distance
        let round_trip = config.max_trip_distance * 2.0;
        (round_trip as Energy) * config.energy_per_distance
    }

    // =========================================================================
    // Drone Logistics - Capacity Broadcasting
    // =========================================================================

    /// Broadcasts capacity updates for supply slots (periodic, every N ticks).
    ///
    /// Suppliers advertise their available capacity so demanders can cache it locally.
    pub fn maybe_broadcast_capacity_updates(&mut self) {
        // Tick down the countdown each call
        self.drone_queues.tick_broadcast_countdown();

        if !self.drone_queues.should_broadcast_capacity() {
            return;
        }
        self.drone_queues.reset_broadcast_countdown();

        let current_tick = self.current_tick;

        for station_idx in 0..self.station_arrays.len() {
            let station_id = SegmentLocalStationId(station_idx as u32);
            self.broadcast_station_capacity(station_id, current_tick);
        }
    }

    /// Broadcasts capacity for a single station's supply slots.
    fn broadcast_station_capacity(&mut self, station_id: SegmentLocalStationId, tick: Ticks) {
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };

        let coordinates = self.station_arrays.coordinates(station_id);
        let network_id = self.station_arrays.network_id(station_id);

        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_supply() {
                continue;
            }

            let slot_id = StationSlotId(slot_idx);
            let available = self
                .station_arrays
                .slot_state(station_id, slot_id)
                .map(|s| s.available_to_supply())
                .unwrap_or(0);

            let update = CapacityUpdate {
                supplier: GlobalStationId {
                    segment_id: self.id,
                    local_id: station_id,
                },
                slot_id,
                item_type: slot_config.item_type,
                available,
                coordinates,
                network_id,
                tick,
            };

            self.drone_queues.push_capacity_update(update);
        }
    }

    /// Runs this segment for a single tick using linear execution order.
    ///
    /// Execution order:
    /// 1. Check if segment should run (O(1) skip check)
    /// 2. Recompute execution order if topology changed
    /// 3. Advance global tick counter
    /// 4. Process deferred wake events → set bits in wake_bitmap
    /// 5. Process pending wake events → set bits in wake_bitmap
    /// 6. Process timed wakes for current_tick → set bits
    /// 7. Linear walk through execution_order, running awake components
    /// 8. Clear wake_bitmap
    pub fn run(&mut self) {
        // Check compilation state and dispatch accordingly
        if let Some(ref compiled) = self.compiled_state {
            if compiled.needs_decompilation() {
                // Soft mode: decompile and fall through to interpreted execution
                self.compiled_state = None;
            } else if compiled.is_interrupted() {
                // Hard mode: check if resumption conditions are now satisfied
                if self.check_resumption_conditions() {
                    // Resume compiled execution
                    if let Some(ref mut compiled) = self.compiled_state {
                        compiled.resume();
                    }
                    self.run_compiled();
                    return;
                }
                // Still interrupted, skip execution
                return;
            } else if compiled.is_waiting_for_power() {
                // Hard mode: waiting for power - check if all factories now have power
                // TODO: Replace this polling with lazy evaluation wake events
                if self.check_compiled_power_available() {
                    if let Some(ref mut compiled) = self.compiled_state {
                        compiled.set_waiting_for_power(false);
                    }
                    self.run_compiled();
                    return;
                }
                // Still waiting for power, skip execution
                return;
            } else if compiled.is_running() {
                // Compiled mode: run compiled execution
                self.run_compiled();
                return;
            }
        }

        // Fall through to interpreted execution
        self.run_interpreted();
    }

    /// Checks if the conditions for resuming from an interrupted state are satisfied.
    ///
    /// Returns true if the interruption conditions have been resolved:
    /// - MissingInput: Input connection now has enough items
    /// - BlockedOutput: Output connection now has space
    /// - InsufficientPower: Power buffer now has enough energy
    fn check_resumption_conditions(&self) -> bool {
        let Some(ref compiled) = self.compiled_state else {
            return false;
        };
        let Some(reason) = compiled.interruption_reason() else {
            return false;
        };

        match reason {
            crate::execution::InterruptionReason::MissingInput {
                node,
                conn_idx,
                needed,
                ..
            } => {
                // Check if input connection now has enough items
                match node {
                    NodeId::Factory(factory_id) => {
                        if let Some(conn) = self
                            .factory_arrays
                            .input_connections(*factory_id)
                            .get(*conn_idx)
                        {
                            conn.buffered_item_count() as u32 >= *needed
                        } else {
                            false
                        }
                    }
                    NodeId::Storage(_) => {
                        // Storage doesn't have input connections in the same way
                        // For now, assume it's satisfied
                        true
                    }
                    NodeId::StationSlot(_, _) => true,
                }
            }
            crate::execution::InterruptionReason::BlockedOutput {
                node,
                conn_idx,
                blocked,
                ..
            } => {
                // Check if output connection now has space
                match node {
                    NodeId::Factory(factory_id) => {
                        if let Some(conn) = self
                            .factory_arrays
                            .output_connections(*factory_id)
                            .get(*conn_idx)
                        {
                            conn.max_acceptable_item_count() as u32 >= *blocked
                        } else {
                            false
                        }
                    }
                    NodeId::Storage(_) => {
                        // Storage doesn't have output connections in the same way
                        true
                    }
                    NodeId::StationSlot(_, _) => true,
                }
            }
            crate::execution::InterruptionReason::InsufficientPower {
                network_id,
                required,
                ..
            } => {
                // Check if any consumer on this network now has enough power
                // We check if the total energy across all consumers on this network >= required
                let total_energy: Energy = (0..self.power_buffers.len())
                    .filter(|&i| {
                        self.power_buffers
                            .network_id(SegmentConsumerId(i))
                            .is_some_and(|nid| nid == *network_id)
                    })
                    .map(|i| self.power_buffers.energy_buffer(SegmentConsumerId(i)))
                    .sum();
                total_energy >= *required
            }
        }
    }

    /// Checks if all factories in the compiled segment have enough power to run.
    ///
    /// Returns true if all powered factories can consume their per-tick energy.
    /// This is used for polling power availability when the compiled segment
    /// is waiting for power (hard mode).
    ///
    /// TODO: Replace this polling with lazy evaluation wake events for power
    /// availability, using NetworkPowerRestored events when satisfaction transitions from 0 to >0.
    fn check_compiled_power_available(&self) -> bool {
        if self.compiled_state.is_none() {
            return false;
        }

        // Check all factories in the compiled segment
        for fid in 0..self.factory_arrays.len() {
            let factory_id = FactoryId(fid);

            // Only check factories that have power requirements
            // All factories (source, dest, or intermediate) need power to run
            if let Some(cid) = self.factory_arrays.power_consumer_id(factory_id)
                && !self.power_buffers.can_consume(cid)
            {
                return false;
            }
        }

        true
    }

    /// Interpreted execution mode (per-tick component execution).
    ///
    /// This is the original run() implementation, used when the segment
    /// is not compiled or has been decompiled.
    fn run_interpreted(&mut self) {
        // 1. Check if segment should run
        // (Skip this check for now - always run to maintain backward compatibility)

        // 2. Recompute execution order if topology changed
        if self.order_dirty {
            self.recompute_execution_order();
        }

        // 3. Advance global tick counter
        self.current_tick = self.current_tick.wrapping_add(1);

        // 4. Process deferred wake events for this tick
        self.wake_queue.process_deferred(self.current_tick);

        // 5. Process pending wake events → set bits in wake_bitmap
        let pending_events = self.wake_queue.drain_pending();
        for event in pending_events {
            self.handle_wake_event_to_bitmap(event);
        }

        // 6. Process timed wakes for current_tick → set bits in wake_bitmap
        self.wake_timed_components_to_bitmap();

        // Remove processed tick from scheduled wakes
        self.scheduled_wake_ticks.remove(&self.current_tick);

        // 7. Linear walk through execution_order
        self.run_linear();

        // 8. Clear wake_bitmap
        self.wake_bitmap.fill(false);
    }

    /// Compiled execution mode.
    ///
    /// In compiled mode, only source and destination nodes execute:
    /// - Source nodes: run their production cycle, consume external inputs,
    ///   but skip emitting to internal outputs (they're "absorbed" by the segment)
    /// - Dest nodes: run their production cycle, emit to external outputs,
    ///   but skip checking internal inputs (they're "provided" by the segment)
    /// - Intermediate factories: don't execute, but still consume power
    fn run_compiled(&mut self) {
        // Check if all factories have enough power to run this tick BEFORE taking state.
        // If not, set the waiting_for_power flag and pause the entire segment.
        // TODO: Replace this polling with lazy evaluation wake events for power.
        if !self.check_compiled_power_available() {
            if let Some(ref mut compiled) = self.compiled_state {
                compiled.set_waiting_for_power(true);
            }
            return;
        }

        // Must have compiled state
        let Some(compiled) = self.compiled_state.take() else {
            return;
        };

        // Advance global tick counter
        self.current_tick = self.current_tick.wrapping_add(1);
        let current_tick = self.current_tick;

        // Drain power from intermediate factories (not source or dest)
        // They don't execute but still consume power to maintain parity with interpreted mode
        // TODO: when we migrate to wake lists, we can skip iterating over all the factories and
        // only check those that are "awake" or active in some way.
        for fid in 0..self.factory_arrays.len() {
            let factory_id = FactoryId(fid);
            let node_id = NodeId::Factory(factory_id);

            // Skip source and dest nodes (they handle their own power)
            if compiled.source_nodes.contains(&node_id) || compiled.dest_nodes.contains(&node_id) {
                continue;
            }

            // Consume power for intermediate factory
            if let Some(cid) = self.factory_arrays.power_consumer_id(factory_id) {
                self.power_buffers.consume(cid);
            }
        }

        // Run source node factories (consume external inputs, skip internal outputs)
        for source_node in &compiled.source_nodes {
            if let NodeId::Factory(factory_id) = source_node {
                self.run_factory_as_source(*factory_id, current_tick);
            }
        }

        // Run dest node factories (skip internal inputs, emit external outputs)
        for dest_node in &compiled.dest_nodes {
            if let NodeId::Factory(factory_id) = dest_node {
                self.run_factory_as_dest(*factory_id, current_tick);
            }
        }

        // Restore compiled state
        self.compiled_state = Some(compiled);
    }

    /// Runs a factory as a source node in compiled mode.
    ///
    /// Source nodes consume from their external input connections and run their
    /// production cycle, but their outputs are ignored (absorbed by the compiled segment).
    fn run_factory_as_source(&mut self, factory_id: FactoryId, current_tick: Ticks) {
        // Check power requirement
        let consumer_id = self.factory_arrays.power_consumer_id(factory_id);
        if let Some(cid) = consumer_id
            && !self.power_buffers.consume(cid)
        {
            self.power_buffers.mark_waiting_for_power(cid);
            return;
        }

        // Get factory state
        let mut remaining = self.factory_arrays.remaining_ticks_in_cycle(factory_id);
        let last_computed = self.factory_arrays.last_computed_tick(factory_id);
        let ticks_per_cycle = self.factory_arrays.ticks_per_cycle(factory_id);

        if ticks_per_cycle == 0 {
            return;
        }

        // Fast-forward if we've been sleeping
        let elapsed = current_tick.saturating_sub(last_computed);
        if elapsed > 0 && remaining > 0 {
            remaining = remaining.saturating_sub(elapsed);
        }

        self.factory_arrays.mark_computed(factory_id, current_tick);

        // Get config for input requirements
        let config = self.factory_arrays.config(factory_id).cloned();

        // If cycle completed, try to start a new one
        if remaining == 0 {
            // Try to consume inputs for a new cycle (ignore output space for source nodes)
            if let Some(ref cfg) = config
                && self
                    .factory_arrays
                    .can_start_cycle(factory_id, &cfg.input_requirements, &[])
            {
                self.factory_arrays
                    .consume_inputs(factory_id, &cfg.input_requirements);
                // Start new cycle
                self.factory_arrays
                    .set_remaining_ticks_in_cycle(factory_id, ticks_per_cycle - 1);
            }
            // Note: we DON'T emit outputs for source nodes
        } else {
            // Mid-cycle: decrement remaining
            remaining -= 1;
            self.factory_arrays
                .set_remaining_ticks_in_cycle(factory_id, remaining);
            // Note: we DON'T emit outputs even when cycle completes
        }
    }

    /// Runs a factory as a dest node in compiled mode.
    ///
    /// Dest nodes run their production cycle assuming inputs are always available
    /// (provided by the compiled segment), and emit to their external output connections.
    fn run_factory_as_dest(&mut self, factory_id: FactoryId, current_tick: Ticks) {
        // Check power requirement
        let consumer_id = self.factory_arrays.power_consumer_id(factory_id);
        if let Some(cid) = consumer_id
            && !self.power_buffers.consume(cid)
        {
            self.power_buffers.mark_waiting_for_power(cid);
            return;
        }

        // Get factory state
        let mut remaining = self.factory_arrays.remaining_ticks_in_cycle(factory_id);
        let last_computed = self.factory_arrays.last_computed_tick(factory_id);
        let ticks_per_cycle = self.factory_arrays.ticks_per_cycle(factory_id);

        if ticks_per_cycle == 0 {
            return;
        }

        // Fast-forward if we've been sleeping
        let elapsed = current_tick.saturating_sub(last_computed);
        if elapsed > 0 && remaining > 0 {
            remaining = remaining.saturating_sub(elapsed);
        }

        self.factory_arrays.mark_computed(factory_id, current_tick);

        // Get config for output emission
        let config = self.factory_arrays.config(factory_id).cloned();

        // If cycle completed, emit outputs and try to start a new one
        if remaining == 0 {
            // Emit outputs from any previously completed cycle
            if let Some(ref cfg) = config {
                self.factory_arrays
                    .emit_outputs(factory_id, &cfg.output_products);
            }

            // Start new cycle immediately (inputs are assumed available)
            self.factory_arrays
                .set_remaining_ticks_in_cycle(factory_id, ticks_per_cycle - 1);
        } else {
            // Mid-cycle: decrement remaining
            remaining -= 1;
            self.factory_arrays
                .set_remaining_ticks_in_cycle(factory_id, remaining);

            // If cycle just completed, emit outputs
            if remaining == 0
                && let Some(ref cfg) = config
            {
                self.factory_arrays
                    .emit_outputs(factory_id, &cfg.output_products);
            }
        }
    }

    /// Linear walk through execution_order, running each awake component.
    /// Components wake their downstream when they produce/transfer items.
    fn run_linear(&mut self) {
        let current_tick = self.current_tick;

        for idx in 0..self.execution_order.len() {
            if !self.wake_bitmap[idx] {
                continue;
            }

            match self.execution_order[idx] {
                ExecutionStep::Node(node_id) => {
                    self.run_node_linear(node_id, current_tick, idx);
                }
                ExecutionStep::Belt(belt_id) => {
                    self.run_belt_linear(belt_id, current_tick, idx);
                }
                ExecutionStep::Router(router_id) => {
                    self.run_router_linear(router_id, idx);
                }
            }
        }
    }

    /// Runs a node (factory or storage) in the linear walk.
    fn run_node_linear(&mut self, node_id: NodeId, current_tick: Ticks, _order_idx: usize) {
        match node_id {
            NodeId::Factory(factory_id) => {
                // Check power satisfaction
                let satisfaction = self.factory_satisfaction(factory_id);
                if satisfaction == 0 {
                    // No power available - factory makes no progress
                    // Clear wake state so it waits for power wake event
                    self.factory_arrays.clear_awake(factory_id);
                    self.factory_arrays.clear_scheduled_wake(factory_id);
                    return;
                }

                // Collect wake targets from edges
                let (upstream_targets, downstream_belt_ids) =
                    self.collect_factory_wake_targets_with_belt_ids(factory_id);

                // Run the factory with satisfaction-based efficiency
                // TODO: Pass satisfaction to run_lazy for brownout scaling
                let produced = self.factory_arrays.run_lazy(
                    factory_id,
                    current_tick,
                    &mut self.wake_queue,
                    &upstream_targets,
                    &[], // We'll handle downstream wake via bitmap directly
                );

                // If produced items, wake downstream belts in bitmap (same tick)
                if produced {
                    for belt_id in downstream_belt_ids {
                        if let Some(belt_idx) = self.belt_order_index(belt_id) {
                            self.wake_in_bitmap(belt_idx);
                        }
                    }
                }
            }
            NodeId::Storage(_) => {
                // Storages are passive containers, no action needed
            }
            NodeId::StationSlot(_, _) => {
                // Station slots are handled at World level, not in segment execution
            }
        }
    }

    /// Runs a belt in the linear walk.
    fn run_belt_linear(&mut self, belt_id: BeltId, current_tick: Ticks, _order_idx: usize) {
        // Find the edge for this belt to get endpoints
        let edge_idx = self.belt_to_edge.get(&belt_id).copied();
        let edge = edge_idx.and_then(|idx| self.edges.get(idx).cloned());

        let endpoints = if let Some(ref edge) = edge {
            endpoints_for_edge(edge, &mut self.factory_arrays, &mut self.storages)
        } else {
            BeltEndpoints {
                input: None,
                output: None,
            }
        };

        // Get current sleep state from arrays
        let is_awake = self.belt_sleep_arrays.is_awake(belt_id);
        let wake_at_tick = self.belt_sleep_arrays.wake_at_tick(belt_id);

        // Run the belt with SoA method
        let belt = match self.belts.get_mut(belt_id.0) {
            Some(b) => b,
            None => return,
        };

        let result = belt.run_lazy_soa(
            1,
            endpoints,
            current_tick,
            &mut self.wake_queue,
            belt_id,
            is_awake,
            wake_at_tick,
        );

        // Update sleep arrays from result
        self.belt_sleep_arrays.set_awake(belt_id, result.is_awake);
        if let Some(wake_tick) = result.wake_at_tick {
            self.belt_sleep_arrays.schedule_wake(belt_id, wake_tick);
        } else {
            self.belt_sleep_arrays.clear_scheduled_wake(belt_id);
        }
        self.belt_sleep_arrays.mark_computed(belt_id, current_tick);

        // If transferred items, wake downstream component (same tick)
        if result.transferred
            && let Some(edge) = edge
        {
            // Wake the destination node (set both is_awake flag and bitmap)
            // Station slots are handled at World level, so skip waking them here
            let component = match edge.to.node {
                NodeId::Factory(fid) => Some(ComponentId::Factory(fid)),
                NodeId::Storage(sid) => Some(ComponentId::Storage(sid)),
                NodeId::StationSlot(_, _) => None, // Handled at World level
            };
            if let Some(comp) = component {
                self.wake_component_with_flag(comp);
            }
        }
    }

    /// Runs a router in the linear walk.
    fn run_router_linear(&mut self, router_id: RouterId, _order_idx: usize) {
        // Clear awake flag before running
        self.router_arrays.clear_awake(router_id);

        // Check if there's any work to do
        if !self
            .router_arrays
            .any_input_has_front_item(router_id, &self.belts)
            || !self
                .router_arrays
                .any_output_has_back_space(router_id, &self.belts)
        {
            return;
        }

        // Collect output belt IDs before running (to avoid borrow issues)
        let priority_output_belts: Vec<BeltId> =
            self.router_arrays.priority_output_belts(router_id).to_vec();
        let rr_output_belts: Vec<BeltId> = self.router_arrays.rr_output_belts(router_id).to_vec();

        // Run the router
        run_router_with_arrays(&mut self.router_arrays, router_id, &mut self.belts);

        // Wake output belts (same tick)
        for belt_id in priority_output_belts {
            if let Some(belt_idx) = self.belt_order_index(belt_id) {
                self.wake_in_bitmap(belt_idx);
            }
        }
        for belt_id in rr_output_belts {
            if let Some(belt_idx) = self.belt_order_index(belt_id) {
                self.wake_in_bitmap(belt_idx);
            }
        }
    }

    /// Collects wake targets and downstream belt IDs for a factory.
    fn collect_factory_wake_targets_with_belt_ids(
        &self,
        factory_id: FactoryId,
    ) -> (Vec<ComponentId>, Vec<BeltId>) {
        let node = NodeId::Factory(factory_id);
        let mut upstream_targets = Vec::new();
        let mut downstream_belt_ids = Vec::new();

        for edge in &self.edges {
            if edge.to.node == node {
                upstream_targets.push(ComponentId::Belt(edge.belt));
            }
            if edge.from.node == node {
                downstream_belt_ids.push(edge.belt);
            }
        }

        (upstream_targets, downstream_belt_ids)
    }

    /// Handles a wake event by setting bits in the wake bitmap.
    fn handle_wake_event_to_bitmap(&mut self, event: WakeEvent) {
        match event {
            WakeEvent::ItemsArrived { target } | WakeEvent::SpaceAvailable { target } => {
                self.wake_component_with_flag(target);
            }
            WakeEvent::ItemAtFront { belt } => {
                if let Some(&edge_idx) = self.belt_to_edge.get(&belt) {
                    let target = self.edges[edge_idx].wake_on_front_item;
                    self.wake_component_with_flag(target);
                }
            }
            WakeEvent::SpaceAtBack { belt } => {
                if let Some(&edge_idx) = self.belt_to_edge.get(&belt) {
                    let target = self.edges[edge_idx].wake_on_back_space;
                    self.wake_component_with_flag(target);
                }
            }
            WakeEvent::NetworkPowerRestored { network } => {
                // Wake all factories bound to this network
                for i in 0..self.factory_arrays.len() {
                    let factory_id = FactoryId(i);
                    if let Some(config) = self.factory_arrays.config(factory_id)
                        && config.network_id == Some(network)
                    {
                        self.wake_component_with_flag(ComponentId::Factory(factory_id));
                    }
                }
            }
            // Drone logistics events are handled at World level, not in segment
            WakeEvent::DroneArrived { .. }
            | WakeEvent::DroneReturned { .. }
            | WakeEvent::StationSlotSpaceAvailable { .. }
            | WakeEvent::StationPowerAvailable { .. } => {}
        }
    }

    /// Wakes a component by setting both its is_awake flag AND the wake_bitmap bit.
    fn wake_component_with_flag(&mut self, component: ComponentId) {
        // Set the component's is_awake flag
        match component {
            ComponentId::Factory(id) => self.factory_arrays.wake(id),
            ComponentId::Belt(id) => self.belt_sleep_arrays.wake(id),
            ComponentId::Router(id) => self.router_arrays.wake(id),
            ComponentId::Storage(_) => {}        // Storages are passive
            ComponentId::StationSlot(_, _) => {} // Handled at World level
        }
        // Also set the wake_bitmap bit
        self.wake_component_in_bitmap(component);
    }

    /// Wakes a component in the wake bitmap.
    fn wake_component_in_bitmap(&mut self, component: ComponentId) {
        let idx = match component {
            ComponentId::Factory(id) => self.node_order_index(NodeId::Factory(id)),
            ComponentId::Belt(id) => self.belt_order_index(id),
            ComponentId::Router(id) => self.router_order_index(id),
            ComponentId::Storage(id) => self.node_order_index(NodeId::Storage(id)),
            ComponentId::StationSlot(station_id, slot_id) => {
                self.node_order_index(NodeId::StationSlot(station_id, slot_id))
            }
        };
        if let Some(idx) = idx {
            self.wake_in_bitmap(idx);
        }
    }

    /// Wakes components based on lazy evaluation conditions:
    /// - is_awake (event-woken), OR
    /// - wake_at_tick <= current_tick (timed wake due)
    ///
    /// Sets bits in wake_bitmap. Component state is cleared by run_lazy/run methods.
    ///
    /// For factories, uses hybrid dispatch:
    /// - n ≤ WAKE_LIST_THRESHOLD: O(n) SoA scan (better cache locality)
    /// - n > WAKE_LIST_THRESHOLD: O(k) wake wheel (k = awake factories)
    fn wake_timed_components_to_bitmap(&mut self) {
        let current_tick = self.current_tick;

        // Wake factories based on lazy evaluation conditions
        if self.factory_arrays.len() <= WAKE_LIST_THRESHOLD {
            // Small segment: O(n) scan with good cache locality
            for i in 0..self.factory_arrays.len() {
                let fid = FactoryId(i);
                let sleep_state = self.factory_arrays.sleep_state(fid);

                let should_wake = sleep_state.is_awake
                    || sleep_state.wake_at_tick.is_some_and(|t| t <= current_tick);

                if should_wake && let Some(idx) = self.node_order_index(NodeId::Factory(fid)) {
                    self.wake_in_bitmap(idx);
                }
            }
        } else {
            // Large segment: O(k) via wake wheel
            let awake_factories = self.factory_arrays.drain_awake_factories(current_tick);
            for fid in awake_factories {
                if let Some(idx) = self.node_order_index(NodeId::Factory(fid)) {
                    self.wake_in_bitmap(idx);
                }
            }
        }

        // Wake belts based on lazy evaluation conditions
        for i in 0..self.belt_sleep_arrays.len() {
            let bid = BeltId(i);
            let is_awake = self.belt_sleep_arrays.is_awake(bid);
            let wake_at_tick = self.belt_sleep_arrays.wake_at_tick(bid);

            let should_wake = is_awake || wake_at_tick.is_some_and(|t| t <= current_tick);

            if should_wake && let Some(idx) = self.belt_order_index(bid) {
                self.wake_in_bitmap(idx);
            }
        }

        // Wake routers (only is_awake flag, no timed wakes)
        for i in 0..self.router_arrays.len() {
            let rid = RouterId(i);
            if self.router_arrays.is_awake(rid)
                && let Some(idx) = self.router_order_index(rid)
            {
                self.wake_in_bitmap(idx);
            }
        }
    }

    /// Returns a reference to the segment's power buffers.
    pub fn power_buffers(&self) -> &SegmentPowerBuffers {
        &self.power_buffers
    }

    /// Returns a mutable reference to the segment's power buffers.
    pub fn power_buffers_mut(&mut self) -> &mut SegmentPowerBuffers {
        &mut self.power_buffers
    }

    /// Sets the network satisfaction ratios for this segment.
    ///
    /// Called by World before each run() to cache satisfaction values.
    /// Index corresponds to PowerNetworkId.
    pub fn set_network_satisfactions(&mut self, satisfactions: &[u64]) {
        self.network_satisfactions.clear();
        self.network_satisfactions.extend_from_slice(satisfactions);
    }

    /// Returns the satisfaction ratio for a factory's power network.
    ///
    /// Returns POWER_SCALE (100%) if the factory has no power requirement.
    pub fn factory_satisfaction(&self, factory_id: FactoryId) -> u64 {
        use crate::power::POWER_SCALE;

        if let Some(config) = self.factory_arrays.config(factory_id)
            && let Some(network_id) = config.network_id
        {
            return self
                .network_satisfactions
                .get(network_id.0)
                .copied()
                .unwrap_or(POWER_SCALE);
        }
        POWER_SCALE // No power requirement = 100% satisfied
    }

    /// Returns a reference to the segment's factory arrays (SoA execution state).
    pub fn factory_arrays(&self) -> &FactoryArrays {
        &self.factory_arrays
    }

    /// Returns a mutable reference to the segment's factory arrays.
    pub fn factory_arrays_mut(&mut self) -> &mut FactoryArrays {
        &mut self.factory_arrays
    }

    /// Returns a reference to the segment's belt sleep arrays (SoA execution state).
    pub fn belt_sleep_arrays(&self) -> &BeltSleepArrays {
        &self.belt_sleep_arrays
    }

    /// Returns a mutable reference to the segment's belt sleep arrays.
    pub fn belt_sleep_arrays_mut(&mut self) -> &mut BeltSleepArrays {
        &mut self.belt_sleep_arrays
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Sets the current tick. Used for deserialization.
    pub fn set_current_tick(&mut self, tick: Ticks) {
        self.current_tick = tick;
        // Sleep states are now serialized/deserialized, so components preserve their
        // exact state from serialization and will behave identically.
    }

    /// Returns a reference to the wake queue.
    pub fn wake_queue(&self) -> &WakeQueue {
        &self.wake_queue
    }

    /// Returns a mutable reference to the wake queue.
    pub fn wake_queue_mut(&mut self) -> &mut WakeQueue {
        &mut self.wake_queue
    }

    // === Linear Execution Order Methods ===

    /// Recomputes the execution order based on the current topology.
    /// Uses Tarjan's SCC algorithm to handle cycles, then topologically sorts.
    fn recompute_execution_order(&mut self) {
        // Build adjacency list for the dependency graph
        // Vertices: all components (nodes, belts, routers)
        // Edges: dependency relationships (A -> B means A must run before B)
        let (graph, vertex_to_step) = self.build_dependency_graph();

        // Run Tarjan's SCC algorithm
        let sccs = tarjan_scc(&graph);

        // Build condensation DAG and topologically sort
        let sorted_sccs = topological_sort_sccs(&graph, &sccs);

        // Flatten SCCs, sorting by ID within each SCC for determinism
        self.execution_order.clear();
        for scc_idx in sorted_sccs {
            let mut components: Vec<ExecutionStep> =
                sccs[scc_idx].iter().map(|&v| vertex_to_step[v]).collect();
            components.sort_by_key(|s| s.ordering_key());
            self.execution_order.extend(components);
        }

        // Rebuild index tables for O(1) lookup
        self.rebuild_index_tables();

        // Resize wake bitmap
        self.wake_bitmap.clear();
        self.wake_bitmap.resize(self.execution_order.len(), false);

        self.order_dirty = false;
    }

    /// Builds the dependency graph over all components.
    /// Returns (adjacency list, vertex->step map).
    fn build_dependency_graph(&self) -> (Vec<Vec<usize>>, Vec<ExecutionStep>) {
        let mut step_to_vertex: HashMap<ExecutionStep, usize> = HashMap::new();
        let mut vertex_to_step: Vec<ExecutionStep> = Vec::new();

        // Add all components as vertices
        for i in 0..self.factory_arrays.len() {
            let step = ExecutionStep::Node(NodeId::Factory(FactoryId(i)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        for i in 0..self.storages.len() {
            let step = ExecutionStep::Node(NodeId::Storage(StorageId(i)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        for i in 0..self.belts.len() {
            let step = ExecutionStep::Belt(BeltId(i));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        for i in 0..self.router_arrays.len() {
            let step = ExecutionStep::Router(RouterId(i));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }

        let vertex_count = vertex_to_step.len();
        let mut graph: Vec<Vec<usize>> = vec![Vec::new(); vertex_count];

        // Add dependency edges from edges (belt connections)
        for edge in &self.edges {
            let belt_step = ExecutionStep::Belt(edge.belt);
            let belt_vertex = step_to_vertex[&belt_step];

            // Source node → Belt (producer must run before its output belt transfers)
            let from_node_step = ExecutionStep::Node(edge.from.node);
            if let Some(&from_vertex) = step_to_vertex.get(&from_node_step) {
                graph[from_vertex].push(belt_vertex);
            }

            // Belt → Destination node (belt must transfer before consumer runs)
            let to_node_step = ExecutionStep::Node(edge.to.node);
            if let Some(&to_vertex) = step_to_vertex.get(&to_node_step) {
                graph[belt_vertex].push(to_vertex);
            }
        }

        // Add router dependencies
        // Router reads from input belt fronts, writes to output belt backs
        // So: input belts → Router → output belts
        for i in 0..self.router_arrays.len() {
            let router_id = RouterId(i);
            let router_step = ExecutionStep::Router(router_id);
            let router_vertex = step_to_vertex[&router_step];

            // Input belts → Router
            for &belt_id in self.router_arrays.priority_input_belts(router_id) {
                let belt_step = ExecutionStep::Belt(belt_id);
                if let Some(&belt_vertex) = step_to_vertex.get(&belt_step) {
                    graph[belt_vertex].push(router_vertex);
                }
            }
            for &belt_id in self.router_arrays.rr_input_belts(router_id) {
                let belt_step = ExecutionStep::Belt(belt_id);
                if let Some(&belt_vertex) = step_to_vertex.get(&belt_step) {
                    graph[belt_vertex].push(router_vertex);
                }
            }

            // Router → Output belts
            for &belt_id in self.router_arrays.priority_output_belts(router_id) {
                let belt_step = ExecutionStep::Belt(belt_id);
                if let Some(&belt_vertex) = step_to_vertex.get(&belt_step) {
                    graph[router_vertex].push(belt_vertex);
                }
            }
            for &belt_id in self.router_arrays.rr_output_belts(router_id) {
                let belt_step = ExecutionStep::Belt(belt_id);
                if let Some(&belt_vertex) = step_to_vertex.get(&belt_step) {
                    graph[router_vertex].push(belt_vertex);
                }
            }
        }

        (graph, vertex_to_step)
    }

    /// Rebuilds the index tables for O(1) lookup from component ID to execution order index.
    fn rebuild_index_tables(&mut self) {
        // Clear and resize index tables
        self.belt_to_order_index.clear();
        self.belt_to_order_index
            .resize(self.belts.len(), usize::MAX);

        self.router_to_order_index.clear();
        self.router_to_order_index
            .resize(self.router_arrays.len(), usize::MAX);

        // Node index table: factories first, then storages
        let node_count = self.factory_arrays.len() + self.storages.len();
        self.node_to_order_index.clear();
        self.node_to_order_index.resize(node_count, usize::MAX);

        // Build index tables
        for (idx, step) in self.execution_order.iter().enumerate() {
            match step {
                ExecutionStep::Belt(belt_id) => {
                    if belt_id.0 < self.belt_to_order_index.len() {
                        self.belt_to_order_index[belt_id.0] = idx;
                    }
                }
                ExecutionStep::Router(router_id) => {
                    if router_id.0 < self.router_to_order_index.len() {
                        self.router_to_order_index[router_id.0] = idx;
                    }
                }
                ExecutionStep::Node(node_id) => {
                    let flat_idx = match node_id {
                        NodeId::Factory(fid) => Some(fid.0),
                        NodeId::Storage(sid) => Some(self.factory_arrays.len() + sid.0),
                        NodeId::StationSlot(_, _) => None, // Not indexed segment-locally
                    };
                    if let Some(flat_idx) = flat_idx
                        && flat_idx < self.node_to_order_index.len()
                    {
                        self.node_to_order_index[flat_idx] = idx;
                    }
                }
            }
        }
    }

    /// Returns the execution order index for a belt.
    #[inline]
    fn belt_order_index(&self, belt_id: BeltId) -> Option<usize> {
        self.belt_to_order_index
            .get(belt_id.0)
            .copied()
            .filter(|&idx| idx != usize::MAX)
    }

    /// Returns the execution order index for a router.
    #[inline]
    fn router_order_index(&self, router_id: RouterId) -> Option<usize> {
        self.router_to_order_index
            .get(router_id.0)
            .copied()
            .filter(|&idx| idx != usize::MAX)
    }

    /// Returns the execution order index for a node.
    #[inline]
    fn node_order_index(&self, node_id: NodeId) -> Option<usize> {
        let flat_idx = match node_id {
            NodeId::Factory(fid) => Some(fid.0),
            NodeId::Storage(sid) => Some(self.factory_arrays.len() + sid.0),
            NodeId::StationSlot(_, _) => None, // Not indexed segment-locally
        };
        flat_idx.and_then(|idx| {
            self.node_to_order_index
                .get(idx)
                .copied()
                .filter(|&i| i != usize::MAX)
        })
    }

    /// Wakes a component in the wake bitmap by its execution order index.
    #[inline]
    fn wake_in_bitmap(&mut self, idx: usize) {
        if let Some(bit) = self.wake_bitmap.get_mut(idx) {
            *bit = true;
        }
    }

    // === Cross-Segment Item Transfer Methods ===

    /// Accepts items from a cross-segment edge into an input connection.
    ///
    /// Called by World when transferring items from a source segment to this
    /// destination segment via a cross-segment edge.
    pub fn accept_cross_segment_input(
        &mut self,
        to_node: NodeId,
        to_input_idx: usize,
        stack: crate::logistics::Stack,
    ) {
        use crate::logistics::buffered_connection::Connection;

        match to_node {
            NodeId::Factory(fid) => {
                if let Some(conn) = self.factory_arrays.input_connection_mut(fid, to_input_idx) {
                    // Try to accept the stack into the input connection
                    if Connection::accept_stack(conn, &stack) {
                        // Wake the factory since it received input
                        self.factory_arrays.wake(fid);
                    }
                }
            }
            NodeId::Storage(sid) => {
                if let Some(storage) = self.storages.get_mut(sid.0) {
                    // Push items into storage
                    // Note: Storage::push takes u16, so cap multiplicity and use saturating ops
                    let multiplicity = u16::try_from(stack.multiplicity.max(1)).unwrap_or(u16::MAX);
                    let total_items = stack.item_count.saturating_mul(multiplicity);
                    storage.push(stack.item_type, total_items);
                }
            }
            // Station slots use drone logistics, not belt cross-segment connections
            NodeId::StationSlot(_, _) => {}
        }
    }

    /// Takes output from a node for transfer to another segment via a cross-segment edge.
    ///
    /// Called by World when collecting items from this source segment for transfer
    /// to a destination segment via a cross-segment edge.
    ///
    /// Returns `Some(stack)` if items were available, `None` otherwise.
    pub fn take_cross_segment_output(
        &mut self,
        from_node: NodeId,
        from_output_idx: usize,
    ) -> Option<crate::logistics::Stack> {
        match from_node {
            NodeId::Factory(fid) => {
                if let Some(conn) = self
                    .factory_arrays
                    .output_connection_mut(fid, from_output_idx)
                {
                    // Try to take a batch from the output connection
                    if let Some(batch) = conn.take_output_batch(1) {
                        // Prefer full_stack, fall back to partial_stack
                        return batch.full_stack.or(batch.partial_stack);
                    }
                }
                None
            }
            NodeId::Storage(sid) => {
                if let Some(storage) = self.storages.get_mut(sid.0) {
                    // Pull items from storage
                    let stack_size = 1;
                    let max_stacks = 1;
                    let stacks = storage.pull(max_stacks, stack_size);
                    if let Some(first) = stacks.into_iter().next() {
                        return Some(first);
                    }
                }
                None
            }
            // Station slots use drone logistics, not belt cross-segment connections
            NodeId::StationSlot(_, _) => None,
        }
    }
}

/// Tarjan's strongly connected components algorithm.
/// Returns a list of SCCs, where each SCC is a list of vertex indices.
fn tarjan_scc(graph: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let n = graph.len();
    let mut index_counter = 0;
    let mut stack = Vec::new();
    let mut on_stack = vec![false; n];
    let mut index = vec![usize::MAX; n];
    let mut lowlink = vec![usize::MAX; n];
    let mut sccs = Vec::new();

    #[allow(clippy::too_many_arguments)]
    fn strongconnect(
        v: usize,
        graph: &[Vec<usize>],
        index_counter: &mut usize,
        stack: &mut Vec<usize>,
        on_stack: &mut [bool],
        index: &mut [usize],
        lowlink: &mut [usize],
        sccs: &mut Vec<Vec<usize>>,
    ) {
        index[v] = *index_counter;
        lowlink[v] = *index_counter;
        *index_counter += 1;
        stack.push(v);
        on_stack[v] = true;

        for &w in &graph[v] {
            if index[w] == usize::MAX {
                // Successor w has not yet been visited; recurse on it
                strongconnect(
                    w,
                    graph,
                    index_counter,
                    stack,
                    on_stack,
                    index,
                    lowlink,
                    sccs,
                );
                lowlink[v] = lowlink[v].min(lowlink[w]);
            } else if on_stack[w] {
                // Successor w is on stack and hence in the current SCC
                lowlink[v] = lowlink[v].min(index[w]);
            }
        }

        // If v is a root node, pop the stack and generate an SCC
        if lowlink[v] == index[v] {
            let mut scc = Vec::new();
            loop {
                let w = stack.pop().unwrap();
                on_stack[w] = false;
                scc.push(w);
                if w == v {
                    break;
                }
            }
            sccs.push(scc);
        }
    }

    for v in 0..n {
        if index[v] == usize::MAX {
            strongconnect(
                v,
                graph,
                &mut index_counter,
                &mut stack,
                &mut on_stack,
                &mut index,
                &mut lowlink,
                &mut sccs,
            );
        }
    }

    sccs
}

/// Topologically sorts SCCs and returns indices in execution order.
fn topological_sort_sccs(graph: &[Vec<usize>], sccs: &[Vec<usize>]) -> Vec<usize> {
    if sccs.is_empty() {
        return Vec::new();
    }

    // Build mapping from vertex to SCC index
    let mut vertex_to_scc = vec![0usize; graph.len()];
    for (scc_idx, scc) in sccs.iter().enumerate() {
        for &v in scc {
            vertex_to_scc[v] = scc_idx;
        }
    }

    // Build condensation DAG (edges between SCCs)
    let scc_count = sccs.len();
    let mut condensation: Vec<HashSet<usize>> = vec![HashSet::new(); scc_count];
    let mut in_degree = vec![0usize; scc_count];

    for (v, neighbors) in graph.iter().enumerate() {
        let v_scc = vertex_to_scc[v];
        for &w in neighbors {
            let w_scc = vertex_to_scc[w];
            if v_scc != w_scc && !condensation[v_scc].contains(&w_scc) {
                condensation[v_scc].insert(w_scc);
                in_degree[w_scc] += 1;
            }
        }
    }

    // Kahn's algorithm for topological sort using VecDeque
    use std::collections::VecDeque;

    let mut queue: VecDeque<usize> = (0..scc_count).filter(|&i| in_degree[i] == 0).collect();
    // Sort initially by first vertex for determinism
    let mut queue_vec: Vec<usize> = queue.drain(..).collect();
    queue_vec.sort_by_key(|&scc_idx| sccs[scc_idx].iter().min().copied().unwrap_or(usize::MAX));
    queue = queue_vec.into_iter().collect();

    let mut result = Vec::with_capacity(scc_count);

    while let Some(scc_idx) = queue.pop_front() {
        result.push(scc_idx);

        // Collect neighbors and sort for determinism
        let mut neighbors: Vec<usize> = condensation[scc_idx].iter().copied().collect();
        neighbors.sort_by_key(|&neighbor_scc| {
            sccs[neighbor_scc]
                .iter()
                .min()
                .copied()
                .unwrap_or(usize::MAX)
        });

        for neighbor_scc in neighbors {
            in_degree[neighbor_scc] -= 1;
            if in_degree[neighbor_scc] == 0 {
                // Insert in sorted position for determinism
                let insert_pos = queue
                    .iter()
                    .position(|&q_scc| {
                        sccs[q_scc].iter().min().copied().unwrap_or(usize::MAX)
                            > sccs[neighbor_scc]
                                .iter()
                                .min()
                                .copied()
                                .unwrap_or(usize::MAX)
                    })
                    .unwrap_or(queue.len());
                queue.insert(insert_pos, neighbor_scc);
            }
        }
    }

    result
}

/// Runs a router by borrowing belt references from the belts vec.
/// Updates the round-robin indices in the router arrays after execution.
fn run_router_with_arrays(router_arrays: &mut RouterArrays, id: RouterId, belts: &mut [Belt]) {
    // Tag each belt index with its destination category
    #[derive(Clone, Copy)]
    enum Category {
        PriorityInput,
        RrInput,
        PriorityOutput,
        RrOutput,
    }

    // Collect all valid belt indices with their categories
    let belts_len = belts.len();
    let mut indexed: Vec<(usize, Category)> = Vec::new();

    for &BeltId(idx) in router_arrays.priority_input_belts(id) {
        if idx < belts_len {
            indexed.push((idx, Category::PriorityInput));
        }
    }
    for &BeltId(idx) in router_arrays.rr_input_belts(id) {
        if idx < belts_len {
            indexed.push((idx, Category::RrInput));
        }
    }
    for &BeltId(idx) in router_arrays.priority_output_belts(id) {
        if idx < belts_len {
            indexed.push((idx, Category::PriorityOutput));
        }
    }
    for &BeltId(idx) in router_arrays.rr_output_belts(id) {
        if idx < belts_len {
            indexed.push((idx, Category::RrOutput));
        }
    }

    // Sort by index to enable safe split_at_mut partitioning
    indexed.sort_by_key(|&(idx, _)| idx);

    // Verify uniqueness (belt can't appear in multiple categories)
    debug_assert!(
        indexed.windows(2).all(|w| w[0].0 != w[1].0),
        "belt indices must be distinct across all router input/output lists"
    );

    // Collect mutable references using split_at_mut
    let mut priority_inputs: Vec<&mut Belt> = Vec::new();
    let mut rr_inputs: Vec<&mut Belt> = Vec::new();
    let mut priority_outputs: Vec<&mut Belt> = Vec::new();
    let mut rr_outputs: Vec<&mut Belt> = Vec::new();

    let mut remaining = belts;
    let mut offset = 0;

    for (idx, category) in indexed {
        let local_idx = idx - offset;
        let (left, right) = remaining.split_at_mut(local_idx + 1);
        let belt_ref = &mut left[local_idx];

        match category {
            Category::PriorityInput => priority_inputs.push(belt_ref),
            Category::RrInput => rr_inputs.push(belt_ref),
            Category::PriorityOutput => priority_outputs.push(belt_ref),
            Category::RrOutput => rr_outputs.push(belt_ref),
        }

        remaining = right;
        offset = idx + 1;
    }

    // Get current RR indices
    let (input_rr_idx, output_rr_idx) = router_arrays.rr_indices(id);

    // Create and run the router
    let mut router = Router::new_with_indices(
        priority_inputs,
        rr_inputs,
        priority_outputs,
        rr_outputs,
        input_rr_idx,
        output_rr_idx,
    );
    router.run();

    // Update the round-robin indices in the router arrays
    let (input_idx, output_idx) = router.rr_indices();
    router_arrays.set_rr_indices(id, input_idx, output_idx);
}

/// Helper to build endpoints for a belt based on connected nodes inside this segment.
/// Handles all combinations of factory/storage for from/to nodes.
fn endpoints_for_edge<'a>(
    edge: &Edge,
    factory_arrays: &'a mut FactoryArrays,
    storages: &'a mut [Storage],
) -> BeltEndpoints<'a> {
    match (&edge.from.node, &edge.to.node) {
        // Factory -> Factory: use connection_pair_mut to safely borrow both
        (NodeId::Factory(from_id), NodeId::Factory(to_id)) => {
            // Only get connections if the edge kinds match expected directions
            if edge.from.kind == ConnectionKind::Output && edge.to.kind == ConnectionKind::Input {
                let (output_conn, input_conn) = factory_arrays.connection_pair_mut(
                    *from_id,
                    edge.from.index,
                    *to_id,
                    edge.to.index,
                );
                BeltEndpoints {
                    input: output_conn.map(|c| c as &mut dyn BeltSource),
                    output: input_conn.map(|c| c as &mut dyn BeltSink),
                }
            } else {
                BeltEndpoints {
                    input: None,
                    output: None,
                }
            }
        }
        // Factory -> Storage
        (NodeId::Factory(from_id), NodeId::Storage(to_id)) => {
            let input = if edge.from.kind == ConnectionKind::Output {
                factory_arrays
                    .output_connection_mut(*from_id, edge.from.index)
                    .map(|c| c as &mut dyn BeltSource)
            } else {
                None
            };
            let output = if edge.to.kind == ConnectionKind::Input {
                storages.get_mut(to_id.0).map(|s| s as &mut dyn BeltSink)
            } else {
                None
            };
            BeltEndpoints { input, output }
        }
        // Storage -> Factory
        (NodeId::Storage(from_id), NodeId::Factory(to_id)) => {
            let input = if edge.from.kind == ConnectionKind::Output {
                storages
                    .get_mut(from_id.0)
                    .map(|s| s as &mut dyn BeltSource)
            } else {
                None
            };
            let output = if edge.to.kind == ConnectionKind::Input {
                factory_arrays
                    .input_connection_mut(*to_id, edge.to.index)
                    .map(|c| c as &mut dyn BeltSink)
            } else {
                None
            };
            BeltEndpoints { input, output }
        }
        // Storage -> Storage: need to borrow different parts of storages
        (NodeId::Storage(from_id), NodeId::Storage(to_id)) => {
            if from_id.0 == to_id.0 {
                // Same storage, can't borrow twice
                BeltEndpoints {
                    input: None,
                    output: None,
                }
            } else {
                // Use split_at_mut to safely get two mutable references
                let (from_idx, to_idx) = (from_id.0, to_id.0);
                if from_idx < to_idx {
                    let (left, right) = storages.split_at_mut(to_idx);
                    let input = if edge.from.kind == ConnectionKind::Output {
                        left.get_mut(from_idx).map(|s| s as &mut dyn BeltSource)
                    } else {
                        None
                    };
                    let output = if edge.to.kind == ConnectionKind::Input {
                        right.first_mut().map(|s| s as &mut dyn BeltSink)
                    } else {
                        None
                    };
                    BeltEndpoints { input, output }
                } else {
                    let (left, right) = storages.split_at_mut(from_idx);
                    let output = if edge.to.kind == ConnectionKind::Input {
                        left.get_mut(to_idx).map(|s| s as &mut dyn BeltSink)
                    } else {
                        None
                    };
                    let input = if edge.from.kind == ConnectionKind::Output {
                        right.first_mut().map(|s| s as &mut dyn BeltSource)
                    } else {
                        None
                    };
                    BeltEndpoints { input, output }
                }
            }
        }
        // Station slots: belt transfers handled at World level, not in segment
        // Return None endpoints so the belt just moves items internally
        (NodeId::StationSlot(_, _), _) | (_, NodeId::StationSlot(_, _)) => BeltEndpoints {
            input: None,
            output: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::buffered_connection::Connection;
    use crate::logistics::{BufferedInputConnection, BufferedOutputConnection};
    use crate::production::{FactoryArrays, FactoryCoreParams};
    use crate::types::ITEM_SIZE;
    use crate::types::ItemBatch;

    #[test]
    fn run_single_factory_produces_outputs() {
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![], // no inputs required
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![crate::types::ItemBatch {
                item_type: 2,
                quantity: 2,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        segment.run();

        assert_eq!(
            segment.factory_arrays().output_connections(FactoryId(0))[0].buffered_item_count(),
            2
        );
    }

    #[test]
    fn factory_to_belt_to_storage_sink_is_storage() {
        let belts = vec![Belt::new(ITEM_SIZE, 1)];
        let mut factory_arrays = FactoryArrays::new();
        let fid = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![crate::types::ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![crate::types::ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });
        // Prefill input so one cycle can run.
        factory_arrays
            .input_connection_mut(fid, 0)
            .unwrap()
            .inc_item_count(1, 1);

        let storage = Storage::new(10, u16::MAX);

        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let segment = Segment::new(
            belts,
            factory_arrays,
            RouterArrays::new(),
            vec![storage],
            edges,
        );

        // Run once to produce into factory output buffer, then advance the belt far enough
        // for the stack to reach the storage.
        let mut segment = segment;
        segment.run();
        for _ in 0..ITEM_SIZE {
            segment.run();
        }

        assert_eq!(segment.storages()[0].total_item_count(), 1);
        assert_eq!(
            segment.factory_arrays().output_connections(FactoryId(0))[0].buffered_item_count(),
            0
        );
    }

    #[test]
    fn tree_factories_produce_after_multiple_ticks() {
        let mut factory_arrays = FactoryArrays::new();
        let mut belts = Vec::new();
        let mut edges = Vec::new();

        // Bottom layer: four factories that each consume two inputs to produce a unique output.
        for i in 0..4 {
            let input_a = 1 + i * 2;
            let input_b = 2 + i * 2;
            let output = 9 + i;
            factory_arrays.add_factory(FactoryCoreParams {
                input_requirements: vec![
                    ItemBatch {
                        item_type: input_a as u16,
                        quantity: 1,
                    },
                    ItemBatch {
                        item_type: input_b as u16,
                        quantity: 1,
                    },
                ],
                input_connections: vec![
                    BufferedInputConnection::new(10, None),
                    BufferedInputConnection::new(10, None),
                ],
                output_products: vec![ItemBatch {
                    item_type: output as u16,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            });
        }

        // Mid layer: two factories combining bottom outputs.
        for i in 0..2 {
            let output = 13 + i;
            factory_arrays.add_factory(FactoryCoreParams {
                input_requirements: vec![
                    ItemBatch {
                        item_type: (9 + i * 2) as u16,
                        quantity: 1,
                    },
                    ItemBatch {
                        item_type: (10 + i * 2) as u16,
                        quantity: 1,
                    },
                ],
                input_connections: vec![
                    BufferedInputConnection::new(10, None),
                    BufferedInputConnection::new(10, None),
                ],
                output_products: vec![ItemBatch {
                    item_type: output as u16,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            });
        }

        // Top layer: one factory combining mid outputs.
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![
                ItemBatch {
                    item_type: 13,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: 14,
                    quantity: 1,
                },
            ],
            input_connections: vec![
                BufferedInputConnection::new(10, None),
                BufferedInputConnection::new(10, None),
            ],
            output_products: vec![ItemBatch {
                item_type: 15,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        // Prefill bottom layer inputs with one item each.
        for i in 0..4 {
            let base = 1 + i * 2;
            let fid = FactoryId(i);
            factory_arrays
                .input_connection_mut(fid, 0)
                .unwrap()
                .inc_item_count(base as u16, 1);
            factory_arrays
                .input_connection_mut(fid, 1)
                .unwrap()
                .inc_item_count((base + 1) as u16, 1);
        }

        // Belts from bottom outputs to mid inputs.
        for i in 0..4 {
            let belt_id = BeltId(belts.len());
            belts.push(Belt::new(ITEM_SIZE, ITEM_SIZE));
            let from_factory = FactoryId(i);
            let to_factory = FactoryId(4 + (i / 2));
            let to_input_index = i % 2;
            edges.push(Edge::new(
                belt_id,
                ConnectionHandle {
                    node: NodeId::Factory(from_factory),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(to_factory),
                    kind: ConnectionKind::Input,
                    index: to_input_index,
                },
            ));
        }

        // Belts from mid outputs to top inputs.
        for i in 0..2 {
            let belt_id = BeltId(belts.len());
            belts.push(Belt::new(ITEM_SIZE, ITEM_SIZE));
            edges.push(Edge::new(
                belt_id,
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(4 + i)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(6)),
                    kind: ConnectionKind::Input,
                    index: i,
                },
            ));
        }

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        for _ in 0..4 {
            segment.run();
        }

        assert_eq!(
            segment.factory_arrays().output_connections(FactoryId(6))[0].buffered_item_count(),
            1
        );
    }

    #[test]
    fn factory_mid_cycle_sleeps_until_completion() {
        // Factory with 5-tick cycle should sleep during mid-cycle
        let mut factory_arrays = FactoryArrays::new();
        let fid = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 5,
        });
        // Force factory to start awake
        factory_arrays.wake(fid);

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Tick 1: Factory starts cycle
        segment.run();
        assert_eq!(segment.factory_arrays().remaining_ticks_in_cycle(fid), 4);
        // Factory should have scheduled wake at tick 5
        assert_eq!(
            segment.factory_arrays().sleep_state(fid).wake_at_tick,
            Some(5),
            "Factory should schedule wake at tick 5"
        );

        // Tick 2-4: Factory sleeps (remaining_ticks_in_cycle stays at 4 while sleeping)
        for i in 2..=4 {
            segment.run();
            // With lazy evaluation, remaining_ticks_in_cycle is NOT decremented while sleeping
            // It only updates when the factory actually runs
            assert_eq!(
                segment.factory_arrays().remaining_ticks_in_cycle(fid),
                4,
                "tick {}: remaining should stay at 4 while sleeping",
                i
            );
            // Factory is still sleeping
            assert!(
                !segment.factory_arrays().sleep_state(fid).is_awake,
                "tick {}: factory should not be awake",
                i
            );
        }

        // Tick 5: Factory wakes, completes cycle, emits output
        eprintln!("Before tick 5: exec_order={:?}", segment.execution_order);
        eprintln!(
            "Before tick 5: wake_bitmap len={}",
            segment.wake_bitmap.len()
        );
        eprintln!("Before tick 5: current_tick={}", segment.current_tick);
        eprintln!(
            "Before tick 5: factory sleep_state={:?}",
            segment.factory_arrays().sleep_state(fid)
        );
        segment.run();
        eprintln!(
            "After tick 5: remaining={}, wake_at_tick={:?}",
            segment.factory_arrays().remaining_ticks_in_cycle(fid),
            segment.factory_arrays().sleep_state(fid).wake_at_tick
        );
        assert_eq!(
            segment.factory_arrays().remaining_ticks_in_cycle(fid),
            0,
            "After wake, remaining should be 0"
        );
        assert_eq!(
            segment.factory_arrays().output_connections(fid)[0].buffered_item_count(),
            1,
            "Factory should have produced output"
        );
    }

    #[test]
    fn belt_idle_sleeps_and_wakes_on_input() {
        use crate::logistics::Belt;

        // Create an empty belt
        let belt = Belt::new(ITEM_SIZE, 1);

        // Factory produces items onto the belt
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let storage = Storage::new(10, u16::MAX);

        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(
            vec![belt],
            factory_arrays,
            RouterArrays::new(),
            vec![storage],
            edges,
        );

        // Initially belt is empty, should be sleeping after first tick (no work)
        segment.run();
        // Belt received items from factory output, should now be awake
        assert!(
            !segment.belts()[0].is_empty(),
            "Belt should have items after factory produced"
        );

        // Run more ticks to let items traverse
        for _ in 0..ITEM_SIZE {
            segment.run();
        }

        // Storage should have received the item
        assert!(segment.storages()[0].total_item_count() >= 1);
    }

    #[test]
    fn timed_wake_is_one_shot() {
        // Factory with 3-tick cycle to test one-shot timed wake
        let mut factory_arrays = FactoryArrays::new();
        let fid = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 3,
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Tick 1: Factory starts cycle, schedules wake at tick 3
        segment.run();
        assert_eq!(segment.factory_arrays().remaining_ticks_in_cycle(fid), 2);
        assert_eq!(
            segment.factory_arrays().sleep_state(fid).wake_at_tick,
            Some(3)
        );

        // Tick 2: Factory sleeping
        segment.run();

        // Tick 3: Factory wakes (timed wake fires)
        segment.run();
        assert_eq!(segment.factory_arrays().remaining_ticks_in_cycle(fid), 0);
        // Original timed wake at tick 3 should be cleared (one-shot behavior).
        // A NEW wake at tick 4 is scheduled so factory can try starting a new cycle.
        assert_ne!(
            segment.factory_arrays().sleep_state(fid).wake_at_tick,
            Some(3),
            "Original wake_at_tick=3 should be cleared after firing (one-shot)"
        );
        assert_eq!(
            segment.factory_arrays().sleep_state(fid).wake_at_tick,
            Some(4),
            "Factory should schedule wake for next tick to try new cycle"
        );
        // is_awake should be false after processing
        assert!(
            !segment.factory_arrays().sleep_state(fid).is_awake,
            "is_awake should be cleared after processing"
        );

        // Output should be produced
        assert_eq!(
            segment.factory_arrays().output_connections(fid)[0].buffered_item_count(),
            1
        );
    }

    #[test]
    fn deferred_wake_delivers_at_correct_tick() {
        use crate::execution::WakeEvent;

        let mut factory_arrays = FactoryArrays::new();
        let fid = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Factory can't start (no inputs), put it to sleep
        segment.run();
        assert_eq!(segment.factory_arrays().remaining_ticks_in_cycle(fid), 0);
        assert!(
            segment.factory_arrays().output_connections(fid)[0].is_empty(),
            "No output without inputs"
        );

        // Schedule a deferred wake for tick 5
        segment.wake_queue_mut().push_deferred(
            5,
            WakeEvent::ItemsArrived {
                target: ComponentId::Factory(FactoryId(0)),
            },
        );

        // Also add items so factory can run when woken
        segment
            .factory_arrays_mut()
            .input_connection_mut(fid, 0)
            .unwrap()
            .inc_item_count(1, 1);

        // Run ticks 2-4: deferred wake not yet delivered
        for tick in 2..=4 {
            segment.run();
            assert!(
                segment.factory_arrays().output_connections(fid)[0].is_empty(),
                "tick {}: factory should not have run yet",
                tick
            );
        }

        // Tick 5: deferred wake delivered, factory runs
        segment.run();
        assert_eq!(
            segment.factory_arrays().output_connections(fid)[0].buffered_item_count(),
            1,
            "Factory should have produced after deferred wake"
        );
    }

    #[test]
    fn pickup_triggers_immediate_capacity_broadcast() {
        use crate::drone::messages::CargoPickup;
        use crate::drone::station::{StationConfig, StationSlotConfig};
        use crate::types::{Coordinates, DroneNetworkId, StationSlotId};

        // Create segment with a supplier station
        let mut segment = Segment::with_id(
            SegmentId(0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );

        // Add a supplier station with 100 items
        let supplier_config =
            StationConfig::new(vec![StationSlotConfig::supply(42, 200, false)]).with_drones(1);
        let supplier_id = segment.add_station(
            supplier_config,
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
            None,
        );

        // Add items to the supplier
        segment
            .station_arrays_mut()
            .add_items(supplier_id.local_id, StationSlotId(0), 100);

        // Verify initial state - no outgoing capacity updates
        assert!(
            segment.drone_queues().get_outgoing_capacity().is_empty(),
            "Should have no outgoing capacity updates initially"
        );

        // Push a pickup notification to the incoming queue
        let pickup = CargoPickup {
            supplier: supplier_id,
            slot_id: StationSlotId(0),
            item_type: 42,
            quantity: 30,
        };
        segment.drone_queues_mut().push_pickup(pickup);

        // Swap buffers to make the pickup available for reading
        segment.drone_queues_mut().swap_buffers();

        // Process the pickup
        segment.drain_incoming_pickups();

        // Verify that an immediate capacity broadcast was pushed
        let updates = segment.drone_queues().get_outgoing_capacity();
        assert_eq!(
            updates.len(),
            1,
            "Should have one capacity update after pickup"
        );

        let update = &updates[0];
        assert_eq!(update.supplier, supplier_id);
        assert_eq!(update.slot_id, StationSlotId(0));
        assert_eq!(update.item_type, 42);
        assert_eq!(
            update.available, 70,
            "Should broadcast reduced capacity (100 - 30 = 70)"
        );
    }

    #[test]
    fn segment_compilation_basic() {
        use crate::execution::CompilationMode;

        // Create a simple valid segment: Factory0 -> Belt -> Factory1
        let mut factory_arrays = FactoryArrays::new();

        // Factory 0: produces item type 1 (10 ticks per cycle, 5 items per cycle)
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 10,
        });

        // Factory 1: consumes item type 1 (15 ticks per cycle, 5 items per cycle)
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
            output_products: vec![],
            output_connections: vec![],
            ticks_per_cycle: 15,
        });

        let belt = Belt::new(1000, 128);
        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(
            vec![belt],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            edges,
        );

        // Initially not compiled
        assert!(
            !segment.is_compiled(),
            "Segment should not be compiled initially"
        );

        // Compile the segment
        let result = segment.compile(CompilationMode::Soft);
        assert!(result.is_ok(), "Compilation should succeed");

        // Now compiled
        assert!(segment.is_compiled(), "Segment should be compiled");

        // Check source and dest nodes were identified correctly
        let compiled = segment.compiled_state().unwrap();
        // Factory 0 has no internal inputs, so it's a source node
        assert!(
            compiled
                .source_nodes
                .contains(&NodeId::Factory(FactoryId(0))),
            "Factory 0 should be a source node"
        );
        // Factory 1 has no internal outputs, so it's a dest node
        assert!(
            compiled.dest_nodes.contains(&NodeId::Factory(FactoryId(1))),
            "Factory 1 should be a dest node"
        );

        // Run a few ticks in compiled mode
        for _ in 0..5 {
            segment.run();
        }

        // Should still be compiled and running
        let compiled = segment.compiled_state().unwrap();
        assert!(compiled.is_running(), "Segment should still be running");

        // Decompile
        segment.decompile();
        assert!(
            !segment.is_compiled(),
            "Segment should not be compiled after decompile"
        );
    }

    #[test]
    fn segment_compilation_rejects_invalid() {
        use crate::execution::CompilationMode;

        // Create a cycle-only segment (no sources or dests)
        let mut factory_arrays = FactoryArrays::new();

        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(10, Some(vec![2]))],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 10,
        });

        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 10,
        });

        let belts = vec![Belt::new(1000, 128), Belt::new(1000, 128)];
        let edges = vec![
            Edge::new(
                BeltId(0),
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            ),
            Edge::new(
                BeltId(1),
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            ),
        ];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compilation should fail (cycle-only)
        let result = segment.compile(CompilationMode::Soft);
        assert!(
            result.is_err(),
            "Compilation should fail for cycle-only segment"
        );
        assert!(!segment.is_compiled(), "Segment should not be compiled");
    }

    #[test]
    fn compiled_segment_intermediate_factories_drain_power() {
        use crate::execution::CompilationMode;
        use crate::power::PowerNetworkId;
        use crate::production::FactoryPowerParams;

        // Create a 3-factory chain: Source -> Intermediate -> Dest
        // All three require power. Compiled mode should drain power from all.
        let mut factory_arrays = FactoryArrays::new();
        let power_network_id = PowerNetworkId(0);

        // Factory 0 (source): produces item type 1
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        // Factory 1 (intermediate): consumes type 1, produces type 2
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
                output_products: vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 200, // Different power requirement
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        // Factory 2 (dest): consumes type 2
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                input_connections: vec![BufferedInputConnection::new(10, Some(vec![2]))],
                output_products: vec![],
                output_connections: vec![],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 150,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        let belts = vec![Belt::new(1000, 128), Belt::new(1000, 128)];
        let edges = vec![
            Edge::new(
                BeltId(0),
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            ),
            Edge::new(
                BeltId(1),
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(2)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            ),
        ];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile the segment
        let result = segment.compile(CompilationMode::Soft);
        assert!(result.is_ok(), "Compilation should succeed");

        // Verify source/dest identification
        let compiled = segment.compiled_state().unwrap();
        assert!(
            compiled
                .source_nodes
                .contains(&NodeId::Factory(FactoryId(0))),
            "Factory 0 should be source"
        );
        assert!(
            compiled.dest_nodes.contains(&NodeId::Factory(FactoryId(2))),
            "Factory 2 should be dest"
        );
        // Factory 1 is intermediate (neither source nor dest)
        assert!(
            !compiled
                .source_nodes
                .contains(&NodeId::Factory(FactoryId(1))),
            "Factory 1 should NOT be source"
        );
        assert!(
            !compiled.dest_nodes.contains(&NodeId::Factory(FactoryId(1))),
            "Factory 1 should NOT be dest"
        );

        // Get consumer IDs for each factory
        let consumer0 = segment
            .factory_arrays()
            .power_consumer_id(FactoryId(0))
            .unwrap();
        let consumer1 = segment
            .factory_arrays()
            .power_consumer_id(FactoryId(1))
            .unwrap();
        let consumer2 = segment
            .factory_arrays()
            .power_consumer_id(FactoryId(2))
            .unwrap();

        // Fill all power buffers with 500 energy
        segment.power_buffers_mut().add_energy(consumer0, 500);
        segment.power_buffers_mut().add_energy(consumer1, 500);
        segment.power_buffers_mut().add_energy(consumer2, 500);

        // Run one tick in compiled mode
        segment.run();

        // All factories should have consumed power:
        // Factory 0: 500 - 100 = 400
        // Factory 1: 500 - 200 = 300 (intermediate still drains power)
        // Factory 2: 500 - 150 = 350
        assert_eq!(
            segment.power_buffers().energy_buffer(consumer0),
            400,
            "Source factory should have consumed 100 energy"
        );
        assert_eq!(
            segment.power_buffers().energy_buffer(consumer1),
            300,
            "Intermediate factory should have consumed 200 energy"
        );
        assert_eq!(
            segment.power_buffers().energy_buffer(consumer2),
            350,
            "Dest factory should have consumed 150 energy"
        );
    }

    #[test]
    fn compiled_segment_only_source_consumes_dest_emits() {
        use crate::execution::CompilationMode;

        // Create Source -> Dest chain (simple case for testing I/O behavior)
        // Source produces items, Dest consumes and emits final output
        let mut factory_arrays = FactoryArrays::new();

        // Factory 0 (source): pure producer, no inputs needed
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 3,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: 1, // Quick cycle for testing
        });

        // Factory 1 (dest): consumes type 1, produces type 2 (final output)
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 3,
            }],
            input_connections: vec![BufferedInputConnection::new(20, Some(vec![1]))],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 5,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: 1,
        });

        // Fast belt to satisfy throughput validation
        // Belt::new(length, speed) - need speed >= 3 * ITEM_SIZE (3 * 128 = 384) for 3 items/tick
        let belts = vec![Belt::new(1000, 512)];
        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile
        let result = segment.compile(CompilationMode::Soft);
        assert!(
            result.is_ok(),
            "Compilation should succeed: {:?}",
            result.err()
        );

        // Verify source/dest identification
        let compiled = segment.compiled_state().unwrap();
        assert!(
            compiled
                .source_nodes
                .contains(&NodeId::Factory(FactoryId(0))),
            "Factory 0 should be source"
        );
        assert!(
            compiled.dest_nodes.contains(&NodeId::Factory(FactoryId(1))),
            "Factory 1 should be dest"
        );

        // Run one tick in compiled mode
        segment.run();

        // Source's internal output should NOT have emitted (absorbed by compiled segment)
        // In compiled mode, source factories skip their internal output emission
        let source_output = &segment.factory_arrays().output_connections(FactoryId(0))[0];
        assert_eq!(
            source_output.buffered_item_count(),
            0,
            "Source's internal output should not emit in compiled mode"
        );

        // Dest's internal input should be empty (not fed by belts in compiled mode)
        let dest_input = &segment.factory_arrays().input_connections(FactoryId(1))[0];
        assert_eq!(
            dest_input.buffered_item_count(),
            0,
            "Dest's internal input should be empty (not fed in compiled mode)"
        );

        // Dest should have emitted to its external output
        // In compiled mode, dest factories emit outputs without checking inputs
        let dest_output = &segment.factory_arrays().output_connections(FactoryId(1))[0];
        assert_eq!(
            dest_output.buffered_item_count(),
            5, // Dest produces 5 items
            "Dest should have emitted 5 items to external output"
        );
    }

    #[test]
    fn hard_mode_resumes_when_input_condition_met() {
        use crate::execution::{CompilationMode, InterruptionReason};
        use crate::logistics::{BufferedInputConnection, BufferedOutputConnection};
        use crate::production::{FactoryArrays, FactoryCoreParams};
        use crate::types::ItemBatch;

        // Create a simple segment with source factory that needs external input
        let mut factory_arrays = FactoryArrays::new();

        // Source factory: consumes 5 of item type 1, produces 5 of item type 2
        factory_arrays.add_factory(FactoryCoreParams {
            ticks_per_cycle: 10,
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 5,
            }],
            input_connections: vec![BufferedInputConnection::new(20, None)],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
        });

        let edges = vec![];
        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile the segment in hard mode
        segment.compiled_state = Some(crate::execution::CompiledSegmentState::new(
            CompilationMode::Hard,
            vec![NodeId::Factory(FactoryId(0))],
            vec![NodeId::Factory(FactoryId(0))],
        ));

        // Simulate interruption due to missing input
        if let Some(ref mut compiled) = segment.compiled_state {
            compiled.interrupt(
                InterruptionReason::MissingInput {
                    node: NodeId::Factory(FactoryId(0)),
                    conn_idx: 0,
                    item_type: 1,
                    needed: 5,
                    available: 0,
                },
                10,
            );
        }

        // Verify segment is interrupted
        assert!(
            segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Should be interrupted"
        );

        // Run - should still be interrupted (no items)
        segment.run();
        assert!(
            segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Should still be interrupted"
        );

        // Add items to the input connection
        segment
            .factory_arrays
            .input_connection_mut(FactoryId(0), 0)
            .unwrap()
            .inc_item_count(1, 5);

        // Run - should resume
        segment.run();

        // Should no longer be interrupted (resumed to running)
        assert!(
            segment.compiled_state.as_ref().unwrap().is_running(),
            "Should have resumed to running state"
        );
    }

    #[test]
    fn hard_mode_resumes_when_output_condition_met() {
        use crate::execution::{CompilationMode, InterruptionReason};
        use crate::logistics::BufferedOutputConnection;
        use crate::production::{FactoryArrays, FactoryCoreParams};
        use crate::types::ItemBatch;

        // Create a segment with dest factory that has blocked output
        let mut factory_arrays = FactoryArrays::new();

        // Dest factory: produces 5 of item type 2
        factory_arrays.add_factory(FactoryCoreParams {
            ticks_per_cycle: 10,
            input_requirements: vec![],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 5,
            }],
            input_connections: vec![],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Compile in hard mode
        segment.compiled_state = Some(crate::execution::CompiledSegmentState::new(
            CompilationMode::Hard,
            vec![NodeId::Factory(FactoryId(0))],
            vec![NodeId::Factory(FactoryId(0))],
        ));

        // Fill the output buffer to cause a blocked output condition
        segment
            .factory_arrays
            .output_connection_mut(FactoryId(0), 0)
            .unwrap()
            .inc_item_count(2, 10); // Fill to capacity

        // Simulate interruption due to blocked output
        if let Some(ref mut compiled) = segment.compiled_state {
            compiled.interrupt(
                InterruptionReason::BlockedOutput {
                    node: NodeId::Factory(FactoryId(0)),
                    conn_idx: 0,
                    item_type: 2,
                    blocked: 5,
                },
                10,
            );
        }

        // Verify segment is interrupted
        assert!(
            segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Should be interrupted"
        );

        // Run - should still be interrupted (output full)
        segment.run();
        assert!(
            segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Should still be interrupted with full output"
        );

        // Clear the output buffer to make space
        segment
            .factory_arrays
            .output_connection_mut(FactoryId(0), 0)
            .unwrap()
            .dec_item_count(10);

        // Run - should resume
        segment.run();

        // Should no longer be interrupted
        assert!(
            segment.compiled_state.as_ref().unwrap().is_running(),
            "Should have resumed to running state"
        );
    }

    #[test]
    fn soft_mode_decompiles_on_interruption() {
        use crate::execution::{CompilationMode, InterruptionReason};
        use crate::logistics::{BufferedInputConnection, BufferedOutputConnection};
        use crate::production::{FactoryArrays, FactoryCoreParams};
        use crate::types::ItemBatch;

        // Create a simple segment
        let mut factory_arrays = FactoryArrays::new();

        factory_arrays.add_factory(FactoryCoreParams {
            ticks_per_cycle: 10,
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 5,
            }],
            input_connections: vec![BufferedInputConnection::new(20, None)],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Compile in soft mode
        segment.compiled_state = Some(crate::execution::CompiledSegmentState::new(
            CompilationMode::Soft,
            vec![NodeId::Factory(FactoryId(0))],
            vec![NodeId::Factory(FactoryId(0))],
        ));

        // Simulate interruption (soft mode should mark for decompilation)
        if let Some(ref mut compiled) = segment.compiled_state {
            compiled.interrupt(
                InterruptionReason::MissingInput {
                    node: NodeId::Factory(FactoryId(0)),
                    conn_idx: 0,
                    item_type: 1,
                    needed: 5,
                    available: 0,
                },
                10,
            );
        }

        // Verify it's marked for decompilation (not interrupted)
        assert!(
            segment
                .compiled_state
                .as_ref()
                .unwrap()
                .needs_decompilation(),
            "Soft mode should mark for decompilation"
        );
        assert!(
            !segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Soft mode should not be interrupted"
        );

        // Run - should decompile and run interpreted
        segment.run();

        // Should no longer be compiled
        assert!(
            segment.compiled_state.is_none(),
            "Should have decompiled after soft mode interruption"
        );
    }

    #[test]
    fn compiled_segment_pauses_when_lacking_power() {
        use crate::execution::CompilationMode;
        use crate::power::PowerNetworkId;
        use crate::production::FactoryPowerParams;

        // Create a simple source -> dest chain, both requiring power
        let mut factory_arrays = FactoryArrays::new();
        let power_network_id = PowerNetworkId(0);

        // Factory 0 (source): produces item type 1, requires 100 energy/tick
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        // Factory 1 (dest): consumes type 1, requires 150 energy/tick
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
                output_products: vec![],
                output_connections: vec![],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 150,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        let belts = vec![Belt::new(1000, 128)];
        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile the segment in hard mode (so it pauses instead of decompiling)
        let result = segment.compile(CompilationMode::Hard);
        assert!(result.is_ok(), "Compilation should succeed");
        assert!(segment.compiled_state().is_some(), "Should be compiled");

        // Initial tick counter
        let initial_tick = segment.current_tick();

        // Don't fill power buffers - factories lack power
        // Run the segment
        segment.run();

        // Segment should still be compiled but now waiting_for_power
        assert!(
            segment.compiled_state().is_some(),
            "Should still be compiled"
        );
        assert!(
            segment.compiled_state().unwrap().is_waiting_for_power(),
            "Should be waiting for power"
        );
        // Tick should NOT have advanced (execution was paused)
        assert_eq!(
            segment.current_tick(),
            initial_tick,
            "Tick should not advance when waiting for power"
        );

        // Run again without power - should still be waiting
        segment.run();
        assert!(
            segment.compiled_state().unwrap().is_waiting_for_power(),
            "Should still be waiting for power"
        );
        assert_eq!(
            segment.current_tick(),
            initial_tick,
            "Tick should still not advance"
        );

        // Now fill power buffers
        let consumer0 = segment
            .factory_arrays()
            .power_consumer_id(FactoryId(0))
            .unwrap();
        let consumer1 = segment
            .factory_arrays()
            .power_consumer_id(FactoryId(1))
            .unwrap();
        segment.power_buffers_mut().add_energy(consumer0, 500);
        segment.power_buffers_mut().add_energy(consumer1, 500);

        // Run the segment - should resume compiled execution
        segment.run();

        // Segment should still be compiled and no longer waiting_for_power
        assert!(
            segment.compiled_state().is_some(),
            "Should still be compiled after resuming"
        );
        assert!(
            !segment.compiled_state().unwrap().is_waiting_for_power(),
            "Should no longer be waiting for power"
        );
        // Tick should have advanced
        assert_eq!(
            segment.current_tick(),
            initial_tick + 1,
            "Tick should have advanced after power restored"
        );

        // Power should have been consumed
        assert_eq!(
            segment.power_buffers().energy_buffer(consumer0),
            500 - 100,
            "Source factory should have consumed power"
        );
        assert_eq!(
            segment.power_buffers().energy_buffer(consumer1),
            500 - 150,
            "Dest factory should have consumed power"
        );
    }
}
