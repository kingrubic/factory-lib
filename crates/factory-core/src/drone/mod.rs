//! Drone logistics system for point-to-point item transport between stations.
//!
//! This module implements a logistics station and drone delivery system inspired
//! by Dyson Sphere Program. Stations are segment-local entities that exchange items
//! via drones within networks using a queue-based IPC model.
//!
//! # Key Components
//!
//! - [`SegmentStationArrays`](station::SegmentStationArrays) - Segment-local station storage
//! - [`FlightArrays`](flight::FlightArrays) - In-flight drone tracking and cargo management
//! - [`DroneNetwork`](network::DroneNetwork) - Network-scoped supply/demand matching
//! - [`Messages`](messages) - IPC message types for queue-based communication
//! - [`SupplierCache`](cache::SupplierCache) - Network-level supplier capacity cache
//! - [`DroneQueues`](queues::DroneQueues) - Double-buffered IPC between segments and networks
//! - [`Matching`](matching) - Distance-based supplier/demander matching algorithms
//!
//! # Design
//!
//! - Stations are segment-local for parallel execution
//! - Network-controlled dispatch: network decides who dispatches drones
//! - PULL-first, PUSH-fallback: demanders use their drones first, then push-enabled suppliers
//! - Queue-based IPC decouples segments from drone networks
//! - Distance-based matching: closest supplier is preferred
//!
//! # Sync Barrier Protocol
//!
//! Drone logistics uses a **three-phase execution model** with sync barriers to enable
//! parallel segment processing while maintaining consistency:
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────────────┐
//! │                        World::run() Per Tick                            │
//! ├─────────────────────────────────────────────────────────────────────────┤
//! │                                                                         │
//! │  Phase 1: Network Processing (sequential)                               │
//! │  ├── For each DroneNetwork:                                             │
//! │  │   ├── Swap queue buffers (outgoing → pending)                        │
//! │  │   ├── Ingest capacity updates from pending_capacity                  │
//! │  │   ├── Ingest demand requests from pending_demand_requests            │
//! │  │   ├── Handle dispatch failures from pending_dispatch_failures        │
//! │  │   ├── Schedule trips (PULL then PUSH phases)                         │
//! │  │   ├── Advance in-flight drones, process arrivals                     │
//! │  │   └── Route notifications to segment incoming queues                 │
//! │  └── Invalidate stale cache entries                                     │
//! │                                                                         │
//! │  ════════════════════ SYNC BARRIER ════════════════════                 │
//! │                                                                         │
//! │  Phase 2: Segment Processing (parallel)                                 │
//! │  ├── For each Segment (can run in parallel):                            │
//! │  │   ├── Swap incoming queue buffers (write → read)                     │
//! │  │   ├── Process dispatch notifications (dispatch drones)               │
//! │  │   ├── Process cargo pickups (decrement supplier inventory)           │
//! │  │   ├── Process cargo deliveries (add items to demander)               │
//! │  │   ├── Process drone returns (increment available drones)             │
//! │  │   ├── Generate capacity broadcasts (every N ticks)                   │
//! │  │   ├── Generate new demand requests                                   │
//! │  │   └── Write to outgoing queues (no locks needed)                     │
//! │  └── Segments write independently to their outgoing queues              │
//! │                                                                         │
//! │  ════════════════════ SYNC BARRIER ════════════════════                 │
//! │                                                                         │
//! │  Phase 3: Prepare for next tick                                         │
//! │  └── Advance tick counters                                              │
//! │                                                                         │
//! └─────────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! ## Queue Buffer Swapping
//!
//! [`DroneQueues`] uses double-buffered queues for lock-free parallel execution:
//!
//! - **Outgoing buffers**: Segments write to `outgoing_*` during Phase 2
//! - **Pending buffers**: Networks read from `pending_*` during Phase 1
//! - **Incoming buffers**: Networks write to `incoming_*_write`, segments read from `incoming_*_read`
//!
//! At each sync barrier, `swap_buffers()` atomically exchanges:
//! - `outgoing_capacity` ↔ `pending_capacity`
//! - `outgoing_demand_requests` ↔ `pending_demand_requests`
//! - `outgoing_dispatch_failures` ↔ `pending_dispatch_failures`
//! - `incoming_*_write` ↔ `incoming_*_read`
//!
//! ## Stale Data Tolerance
//!
//! The network's [`SupplierCache`] is intentionally stale (updated at sync barriers).
//! This enables parallel execution but means:
//!
//! - Scheduling decisions use cached capacities (up to one tick behind)
//! - Multiple demands may target the same supplier in one tick
//! - Dispatch failures are expected and handled via re-scheduling
//!
//! The [`DroneNetwork::handle_dispatch_failures`](network::DroneNetwork::handle_dispatch_failures)
//! method moves failed demands back to pending for the next scheduling cycle.

pub mod cache;
pub mod flight;
pub mod matching;
pub mod messages;
pub mod network;
pub mod queues;
pub mod station;
pub mod transport;

use std::collections::HashMap;

use crate::power::StationPowerBuffers;
use factory_types::{
    DroneNetworkId, GlobalStationId, ItemType, PowerConsumerId, RequestId, SegmentId,
    SegmentLocalStationId, StationSlotId, Ticks, TransportMode,
};
use station::StationConfig;

pub use cache::{CachedCapacity, SupplierCache};
pub use flight::{DroneFlightState, FlightArrays, ObservedFlightState};
pub use matching::{DemanderMatch, SupplierMatch, find_closest_demander, find_closest_supplier};
pub use messages::{
    CapacityUpdate, CargoDelivery, DemandRequest, DispatchFailure, DispatchFailureReason,
    DispatchNotification, DroneReturn,
};
pub use network::DroneNetwork;
pub use queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
pub use station::{
    DroneModeConfig, SegmentStationArrays, SlotMode, StationSlotConfig, StationSlotState,
};
pub use transport::{TripCost, TripParams};

// =============================================================================
// SegmentDroneState - Segment-local drone logistics state
// =============================================================================

/// Segment-local drone logistics state.
///
/// Contains all station and drone queue state for parallel execution.
/// Methods that need external Segment state (like `power_buffers`) take
/// them as parameters to avoid circular dependencies.
#[derive(Debug, PartialEq)]
pub struct SegmentDroneState {
    /// Segment-local station storage (SoA for performance).
    station_arrays: SegmentStationArrays,
    /// IPC queues for communication with drone networks.
    drone_queues: DroneQueues,
    /// Pending logistics requests for rejection handling.
    pending_requests: HashMap<RequestId, PendingRequest>,
}

impl Default for SegmentDroneState {
    fn default() -> Self {
        Self::new()
    }
}

impl SegmentDroneState {
    /// Creates a new empty drone state.
    pub fn new() -> Self {
        Self {
            station_arrays: SegmentStationArrays::new(),
            drone_queues: DroneQueues::new(),
            pending_requests: HashMap::new(),
        }
    }

    // =========================================================================
    // Accessors
    // =========================================================================

    pub fn station_arrays(&self) -> &SegmentStationArrays {
        &self.station_arrays
    }

    pub fn station_arrays_mut(&mut self) -> &mut SegmentStationArrays {
        &mut self.station_arrays
    }

    pub fn drone_queues(&self) -> &DroneQueues {
        &self.drone_queues
    }

    pub fn drone_queues_mut(&mut self) -> &mut DroneQueues {
        &mut self.drone_queues
    }

    pub fn pending_requests(&self) -> &HashMap<RequestId, PendingRequest> {
        &self.pending_requests
    }

    pub fn pending_requests_mut(&mut self) -> &mut HashMap<RequestId, PendingRequest> {
        &mut self.pending_requests
    }

    // =========================================================================
    // Station Management
    // =========================================================================

    /// Adds a station to this drone state and returns its local ID.
    ///
    /// This method:
    /// 1. Registers a power consumer for the station with segment power buffers
    /// 2. Adds the station to segment-local station arrays
    /// 3. Returns the SegmentLocalStationId
    ///
    /// The caller (Segment) is responsible for constructing the GlobalStationId.
    pub fn add_station(
        &mut self,
        segment_id: SegmentId,
        config: StationConfig,
        coordinates: factory_types::Coordinates,
        network_id: DroneNetworkId,
        consumer_id: PowerConsumerId,
    ) -> SegmentLocalStationId {
        self.station_arrays
            .add(segment_id, config, coordinates, network_id, consumer_id)
    }

    /// Generates a new unique request ID.
    ///
    /// Uses segment ID in high bits to ensure uniqueness across segments.
    pub fn next_request_id(&self, segment_id: SegmentId) -> RequestId {
        // Use segment_id in high 16 bits, counter in low 48 bits
        let counter = self.pending_requests.len() as u64;
        let id = ((segment_id.0 as u64) << 48) | (counter & 0xFFFF_FFFF_FFFF);
        RequestId(id)
    }

    // =========================================================================
    // Drone Logistics - Incoming Message Draining
    // =========================================================================

    /// Processes incoming cargo deliveries from the drone network.
    ///
    /// Called at the start of each tick to receive items from completed drone trips.
    /// Wakes the station when items arrive.
    pub fn drain_incoming_cargo(&mut self, segment_id: SegmentId) {
        for cargo in self.drone_queues.drain_incoming_cargo() {
            // Only process cargo destined for this segment
            if cargo.dest_station.segment_id != segment_id {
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
    pub fn drain_incoming_pickups(
        &mut self,
        segment_id: SegmentId,
        current_tick: Ticks,
        power_buffers: &StationPowerBuffers,
    ) {
        // Collect pickups first to avoid borrow conflict with broadcast
        let pickups: Vec<_> = self.drone_queues.drain_incoming_pickups().collect();

        for pickup in pickups {
            // Only process pickups for this segment
            if pickup.supplier.segment_id != segment_id {
                continue;
            }

            let local_id = pickup.supplier.local_id;
            self.station_arrays
                .remove_items(local_id, pickup.slot_id, pickup.quantity);

            // Immediately broadcast updated capacity for this slot to minimize cache staleness
            self.broadcast_slot_capacity(
                local_id,
                pickup.slot_id,
                pickup.item_type,
                segment_id,
                current_tick,
                power_buffers,
            );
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
        segment_id: SegmentId,
        tick: Ticks,
        power_buffers: &StationPowerBuffers,
    ) {
        let coordinates = self.station_arrays.coordinates(station_id);
        let network_id = self.station_arrays.network_id(station_id);

        let available = self
            .station_arrays
            .slot_state(station_id, slot_id)
            .map(|s| s.available_to_supply())
            .unwrap_or(0);

        // Get station config for drone parameters and push_enabled
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };

        // Get slot config for push_enabled
        let push_enabled = config
            .slots
            .get(slot_id.0)
            .is_some_and(|s| s.is_push_enabled());

        let available_drones = self.station_arrays.available_drones(station_id);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);
        let available_energy = power_buffers.buffer_level(consumer_id);

        let available_warp_drones = self
            .station_arrays
            .available_drones_for_mode(station_id, TransportMode::Warp);

        let update = CapacityUpdate {
            supplier: GlobalStationId {
                segment_id,
                local_id: station_id,
            },
            slot_id,
            item_type,
            available,
            coordinates,
            network_id,
            tick,
            push_enabled,
            available_drones,
            available_warp_drones,
            available_energy,
            drone_speed: config.regular_drones.drone_speed,
            warp_drone_speed: config.warp_drones.drone_speed,
            energy_per_distance: config.regular_drones.energy_per_distance,
            warp_energy_cost: config.warp_energy_cost,
            warp_travel_ticks: config.warp_travel_ticks,
        };

        self.drone_queues.push_capacity_update(update);
    }

    /// Processes drone return notifications.
    ///
    /// Called at the start of each tick to return drones to their owner stations.
    /// Returns the correct drone type (Regular or Warp) based on transport_mode.
    /// Wakes the station when a drone becomes available.
    pub fn drain_drone_returns(&mut self, segment_id: SegmentId) {
        for ret in self.drone_queues.drain_incoming_drone_returns() {
            // Only process returns for this segment
            if ret.owner_station.segment_id != segment_id {
                continue;
            }

            let local_id = ret.owner_station.local_id;
            self.station_arrays
                .return_drone_for_mode(local_id, ret.transport_mode);

            // Wake station - drone now available for new trips
            self.station_arrays.wake(local_id);
        }
    }

    // =========================================================================
    // Drone Logistics - Demand Request Generation (Network-Controlled Dispatch)
    // =========================================================================

    /// Generates demand requests for all demanding stations.
    ///
    /// This does NOT dispatch drones - the network decides who dispatches
    /// and notifies via DispatchNotification.
    ///
    /// For each awake station with demand slots needing items:
    /// 1. Collects demand information (item type, quantity, min_batch)
    /// 2. Reports drone/energy availability (for PULL vs PUSH decision)
    /// 3. Submits DemandRequest to network
    pub fn generate_demand_requests(
        &mut self,
        segment_id: SegmentId,
        current_tick: Ticks,
        power_buffers: &StationPowerBuffers,
    ) {
        for station_idx in 0..self.station_arrays.len() {
            let station_id = SegmentLocalStationId(station_idx as u32);

            if !self.station_arrays.is_awake(station_id) {
                continue;
            }

            self.process_station_demand_requests(
                station_id,
                segment_id,
                current_tick,
                power_buffers,
            );
        }
    }

    /// Processes demand slots for a single station, generating DemandRequests.
    fn process_station_demand_requests(
        &mut self,
        station_id: SegmentLocalStationId,
        segment_id: SegmentId,
        tick: Ticks,
        power_buffers: &StationPowerBuffers,
    ) {
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };
        // Regular drone config
        let energy_per_distance = config.regular_drones.energy_per_distance;
        let drone_speed = config.regular_drones.drone_speed;
        // Warp drone config
        let warp_drone_speed = config.warp_drones.drone_speed;
        let warp_energy_cost = config.warp_energy_cost;
        let warp_travel_ticks = config.warp_travel_ticks;

        let network_id = self.station_arrays.network_id(station_id);
        let demander_coords = self.station_arrays.coordinates(station_id);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);

        // Check drone availability for both modes
        let has_available_drone = self.station_arrays.available_drones(station_id) > 0;
        let has_available_warp_drone = self
            .station_arrays
            .available_drones_for_mode(station_id, TransportMode::Warp)
            > 0;
        let available_energy = power_buffers.buffer_level(consumer_id);

        // Get demand slots needing items (with min_batch from slot config)
        let demand_info = self.collect_demand_slots_with_min_batch(station_id);

        for (slot_id, item_type, needed, min_batch) in demand_info {
            // Use local cache as optimization to skip obviously-doomed requests.
            // Use find_supplier_any_dimension to include cross-dimension suppliers
            // for warp transport when no same-dimension supplier is available.
            let has_potential_supplier = self
                .drone_queues
                .supplier_cache()
                .find_supplier_any_dimension(item_type, 1, demander_coords)
                .is_some();

            if !has_potential_supplier {
                continue; // No potential supplier in local cache
            }

            // Create demand request (NO drone dispatch, NO energy deduction)
            let request_id = self.next_request_id(segment_id);

            let request = DemandRequest {
                request_id,
                network_id,
                demander: GlobalStationId {
                    segment_id,
                    local_id: station_id,
                },
                demander_slot: slot_id,
                demander_coords,
                item_type,
                quantity: needed,
                min_batch,
                tick,
                has_available_drone,
                has_available_warp_drone,
                drone_speed,
                warp_drone_speed,
                energy_per_distance,
                warp_energy_cost,
                warp_travel_ticks,
                available_energy,
            };

            // Track pending request for timeout/failure handling
            self.pending_requests.insert(
                request_id,
                PendingRequest {
                    station_id,
                    consumer_id,
                    submitted_at: tick,
                },
            );

            // Submit request to drone network
            self.drone_queues.push_demand_request(request);
        }
    }

    /// Collects demand slot information including min_batch for each slot.
    fn collect_demand_slots_with_min_batch(
        &self,
        station_id: SegmentLocalStationId,
    ) -> Vec<(StationSlotId, ItemType, u32, u32)> {
        let Some(config) = self.station_arrays.config(station_id) else {
            return Vec::new();
        };

        let mut slots = Vec::new();
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-demand slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_demand() {
                continue;
            }

            let slot_id = StationSlotId(slot_idx);
            if let Some(state) = self.station_arrays.slot_state(station_id, slot_id) {
                let needed = state.space_needed(slot_config.capacity);
                if needed > 0 {
                    slots.push((slot_id, item_type, needed, slot_config.min_batch_size));
                }
            }
        }
        slots
    }

    /// Processes incoming dispatch notifications from the network.
    ///
    /// For each notification:
    /// - If this segment is the dispatcher, try to dispatch the drone
    /// - On success: deduct energy, dispatch drone
    /// - On failure: send DispatchFailure back to network
    pub fn drain_incoming_dispatches(
        &mut self,
        segment_id: SegmentId,
        power_buffers: &mut StationPowerBuffers,
    ) {
        // Collect dispatches to process (to avoid borrow issues)
        let dispatches: Vec<_> = self.drone_queues.drain_incoming_dispatches().collect();

        for dispatch in dispatches {
            // Only process dispatches for this segment
            if dispatch.dispatcher.segment_id != segment_id {
                continue;
            }

            let station_id = dispatch.dispatcher.local_id;
            let consumer_id = self.station_arrays.power_consumer_id(station_id);

            // Try to dispatch drone - fail immediately if can't
            // Check availability for the specific transport mode requested
            let available = self
                .station_arrays
                .available_drones_for_mode(station_id, dispatch.transport_mode);
            if available == 0 {
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    reason: DispatchFailureReason::NoDroneAvailable,
                });
                continue;
            }

            if power_buffers.buffer_level(consumer_id) < dispatch.energy_cost {
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    reason: DispatchFailureReason::InsufficientEnergy,
                });
                continue;
            }

            // Execute dispatch: deduct energy and dispatch drone
            if !power_buffers.consume_amount(consumer_id, dispatch.energy_cost) {
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    reason: DispatchFailureReason::InsufficientEnergy,
                });
                continue;
            }

            // Dispatch the correct drone type based on transport mode
            if !self
                .station_arrays
                .dispatch_drone_for_mode(station_id, dispatch.transport_mode)
            {
                // Failed to dispatch drone, refund energy
                power_buffers.add_energy(consumer_id, dispatch.energy_cost);
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    reason: DispatchFailureReason::NoDroneAvailable,
                });
                continue;
            }

            // Dispatch successful - clear pending request tracking if demander is in this segment
            if dispatch.demander.segment_id == segment_id {
                self.pending_requests.remove(&dispatch.request_id);
            }
        }
    }

    // =========================================================================
    // Drone Logistics - Capacity Broadcasting
    // =========================================================================

    /// Broadcasts capacity updates for supply slots (periodic, every N ticks).
    ///
    /// Suppliers advertise their available capacity so demanders can cache it locally.
    pub fn maybe_broadcast_capacity_updates(
        &mut self,
        segment_id: SegmentId,
        current_tick: Ticks,
        power_buffers: &StationPowerBuffers,
    ) {
        // Tick down the countdown each call
        self.drone_queues.tick_broadcast_countdown();

        if !self.drone_queues.should_broadcast_capacity() {
            return;
        }
        self.drone_queues.reset_broadcast_countdown();

        for station_idx in 0..self.station_arrays.len() {
            let station_id = SegmentLocalStationId(station_idx as u32);
            self.broadcast_station_capacity(station_id, segment_id, current_tick, power_buffers);
        }
    }

    /// Broadcasts capacity for a single station's supply slots.
    pub fn broadcast_station_capacity(
        &mut self,
        station_id: SegmentLocalStationId,
        segment_id: SegmentId,
        tick: Ticks,
        power_buffers: &StationPowerBuffers,
    ) {
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };

        let coordinates = self.station_arrays.coordinates(station_id);
        let network_id = self.station_arrays.network_id(station_id);

        // Station-level info (shared across all slots)
        let available_drones = self.station_arrays.available_drones(station_id);
        let available_warp_drones = self
            .station_arrays
            .available_drones_for_mode(station_id, TransportMode::Warp);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);
        let available_energy = power_buffers.buffer_level(consumer_id);
        // Drone configs
        let drone_speed = config.regular_drones.drone_speed;
        let warp_drone_speed = config.warp_drones.drone_speed;
        let energy_per_distance = config.regular_drones.energy_per_distance;
        let warp_energy_cost = config.warp_energy_cost;
        let warp_travel_ticks = config.warp_travel_ticks;

        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-supply slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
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
                    segment_id,
                    local_id: station_id,
                },
                slot_id,
                item_type,
                available,
                coordinates,
                network_id,
                tick,
                push_enabled: slot_config.is_push_enabled(),
                available_drones,
                available_warp_drones,
                available_energy,
                drone_speed,
                warp_drone_speed,
                energy_per_distance,
                warp_energy_cost,
                warp_travel_ticks,
            };

            self.drone_queues.push_capacity_update(update);
        }
    }
}
