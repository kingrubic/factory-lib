//! Drone logistics system for point-to-point item transport between stations.
//!
//! This module implements a logistics station and drone delivery system inspired
//! by Dyson Sphere Program. Stations are segment-local entities that exchange items
//! via drones within networks using a queue-based IPC model.
//!
//! # Key Components
//!
//! - [`SegmentStationArrays`](crate::drone::station::SegmentStationArrays) - Segment-local station storage
//! - [`FlightArrays`](crate::drone::flight::FlightArrays) - In-flight drone tracking and cargo management
//! - [`DroneNetwork`](crate::drone::network::DroneNetwork) - Network-scoped supply/demand matching
//! - [`Messages`](crate::drone::messages) - IPC message types for queue-based communication
//! - [`SupplierCache`](crate::drone::cache::SupplierCache) - Network-level supplier capacity cache
//! - [`DroneQueues`](crate::drone::queues::DroneQueues) - Double-buffered IPC between segments and networks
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
//! │                        Universe::run() Per Tick                            │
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
//! [`DroneQueues`](crate::drone::queues::DroneQueues) uses double-buffered queues for lock-free parallel execution:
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
//! The network's [`SupplierCache`](crate::drone::cache::SupplierCache) is intentionally stale (updated at sync barriers).
//! This enables parallel execution but means:
//!
//! - Scheduling decisions use cached capacities (up to one tick behind)
//! - Multiple demands may target the same supplier in one tick
//! - Dispatch failures are expected and handled via re-scheduling
//!
//! The [`DroneNetwork::handle_dispatch_failures`](crate::drone::network::DroneNetwork::handle_dispatch_failures)
//! method moves failed demands back to pending for the next scheduling cycle.

pub mod cache;
pub mod config;
pub mod flight;
pub mod messages;
pub mod network;
pub mod queues;
pub mod station;
pub mod transport;

pub use station::{StationInfo, StationSlotInfo};

/// Error types for drone station operations.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DroneError {
    /// The station was not found.
    StationNotFound,
    /// Cannot set drone count below in-flight drones.
    InFlightDronesExceedCount { in_flight: u16, requested: u16 },
    /// Cannot remove more drones than are available (not in-flight).
    InsufficientAvailableDrones { available: u16, requested: u16 },
    /// Station's segment belongs to a different world than the facade.
    CrossWorld {
        segment: SegmentId,
        facade_world: factory_types::WorldId,
    },
}

impl std::fmt::Display for DroneError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StationNotFound => write!(f, "station not found"),
            Self::InFlightDronesExceedCount {
                in_flight,
                requested,
            } => write!(
                f,
                "cannot set drone count to {requested}: {in_flight} drones are in flight"
            ),
            Self::InsufficientAvailableDrones {
                available,
                requested,
            } => write!(
                f,
                "cannot remove {requested} drones: only {available} available"
            ),
            Self::CrossWorld {
                segment,
                facade_world,
            } => write!(
                f,
                "station's segment {:?} does not belong to world {}",
                segment, facade_world.0
            ),
        }
    }
}

impl std::error::Error for DroneError {}

use std::collections::BTreeMap;

use crate::power::StationPowerBuffers;
use factory_types::{
    DroneNetworkId, FlightId, ItemType, PowerConsumerId, RequestId, SegmentId, StationId,
    StationRef, StationSlotId, Ticks, TransportCostConfigId, TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use station::StationSlotOps;

pub use cache::{CachedCapacity, SupplierCache};
pub use config::{
    DisplacedItems, DroneModeConfig, SlotConfiguration, SlotMode, StationConfig, StationSlotConfig,
    TransportCostConfig, TransportCostConfigRegistry, TripCost,
};
pub use flight::{
    DroneFlightState, FlightArrays, FlightCleanupDisposition, FlightCleanupEntry, FlightRequest,
    ObservedFlightState,
};
pub use messages::{
    CapacityUpdate, CargoDelivery, CargoPickup, DemandExpired, DemandRequest, DispatchFailure,
    DispatchFailureReason, DispatchNotification, DroneEventKind, DroneReturn, FlightDirection,
    FlightDisposition, FlightInfo,
};
pub use network::DroneNetwork;
pub use queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
pub use station::SegmentStationArrays;
pub use transport::TransportDistance;

/// Information about a demand slot that needs items.
struct DemandSlotInfo {
    slot_id: StationSlotId,
    item_type: ItemType,
    available: u16,
    min_batch_size: u16,
    max_batch_size: u16,
}

/// Network-side expiry for un-schedulable `pending_demands`. After this many
/// ticks without being matched to a supplier, the network drops the demand
/// and emits a `DemandExpired` notification back to the originating segment.
///
/// Sized to ~10 × [`queues::CAPACITY_BROADCAST_INTERVAL`] (10 ticks), so the
/// network sees ~10 capacity-broadcast cycles from every supplier before
/// declaring a demand un-matchable.
///
/// Strictly less than [`DEMAND_REQUEST_TIMEOUT`]: the segment-side sweep is
/// the safety net for true pipeline message loss, while this network-driven
/// path handles the common "no supplier with capacity" case.
pub const NETWORK_DEMAND_EXPIRY_TICKS: Ticks = 100;

/// Timeout for pending demand requests. If a request hasn't been fulfilled
/// after this many ticks, the reservation is cleared to prevent leaks.
///
/// Under normal operation [`NETWORK_DEMAND_EXPIRY_TICKS`] fires earlier and
/// the network → segment `DemandExpired` path clears the reservation. This
/// segment-side sweep is reserved for true pipeline message loss.
pub const DEMAND_REQUEST_TIMEOUT: Ticks = 200;

/// Ticks between timed retries for sub-threshold demand (space > 0 but < min_batch).
pub const SUB_THRESHOLD_DEMAND_RETRY_TICKS: Ticks = 16;

// =============================================================================
// SegmentDroneState - Segment-local drone logistics state
// =============================================================================

/// Segment-local drone logistics state.
///
/// Contains all station and drone queue state for parallel execution.
/// Methods that need external Segment state (like `power_buffers`) take
/// them as parameters to avoid circular dependencies.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SegmentDroneState {
    /// Segment-local station storage (SoA for performance).
    station_arrays: SegmentStationArrays,
    /// IPC queues for communication with drone networks.
    drone_queues: DroneQueues,
    /// Pending logistics requests for rejection handling.
    ///
    /// **BTreeMap** for deterministic iteration. `retain()` over this map
    /// has observable side effects (clears reservations, wakes stations);
    /// HashMap iteration order would couple lockstep peers to per-process
    /// hash seeds.
    ///
    /// Serialized so save/load preserves the demander-side bookkeeping for
    /// in-flight drone trips. This keeps `reserved_incoming` on station slots
    /// in sync with the network's `pending_demands` / `pending_dispatches` /
    /// `flight_arrays`, which are also serialized and reference the same
    /// [`RequestId`]s.
    pending_requests: BTreeMap<RequestId, PendingRequest>,
    /// Phase 1.6 per-segment drone-event apply queue.
    ///
    /// Keyed by the absolute tick at which the queued event should
    /// fire. Each entry is a `(DroneEventKind, FlightInfo)` tuple —
    /// the event kind selects the per-segment side-effect, the
    /// inlined `FlightInfo` carries every parameter needed to apply
    /// it without a network-side lookup.
    ///
    /// Populated locally by:
    /// * the wire-driven ingest path on clients (each [`FlightInfo`]
    ///   broadcast resolves into 2-4 queued events on the touched
    ///   `src` / `dst` segments), and
    /// * the symmetric server-side ingest after the scheduler emits a
    ///   flight (server's own segments queue identically to clients).
    ///
    /// Drained at the segment pre-phase by [`Segment::drain_drone_events_at`]
    /// (TODO Phase 1.6B/C) and consumed by [`Self::process_drone_event`].
    /// Cancellations apply through [`Self::drop_drone_events_for_flight`]
    /// before the next pre-phase, with optional re-queue at
    /// `new_return_tick` for [`FlightDisposition::Converted`].
    ///
    /// **BTreeMap** for deterministic iteration order across server
    /// and client mirrors. Inner `Vec` order is retained — within a
    /// tick the queue effectively orders events by ingest order; per
    /// the design, no two events on the same segment+tick depend on
    /// each other (they target disjoint slots / counters or the same
    /// counter monotonically).
    ///
    /// Serialized so snapshots preserve scheduled events past a
    /// resync barrier.
    drone_apply_queue: BTreeMap<Ticks, Vec<DroneApplyEvent>>,
}

/// Queued drone-event entry: the event kind plus the inlined
/// [`FlightInfo`] needed to apply it. Stored on
/// [`SegmentDroneState`]'s internal apply queue (see
/// [`SegmentDroneState::queue_drone_event`]); rkyv-serialized via
/// the outer struct so no extra derive is required here beyond the
/// [`DroneEventKind`] / [`FlightInfo`] derives.
pub type DroneApplyEvent = (DroneEventKind, FlightInfo);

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
            pending_requests: BTreeMap::new(),
            drone_apply_queue: BTreeMap::new(),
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

    pub fn pending_requests(&self) -> &BTreeMap<RequestId, PendingRequest> {
        &self.pending_requests
    }

    pub fn pending_requests_mut(&mut self) -> &mut BTreeMap<RequestId, PendingRequest> {
        &mut self.pending_requests
    }

    // =========================================================================
    // Phase 1.6 — Per-flight apply queue
    // =========================================================================
    //
    // The apply queue is the segment-side counterpart to the
    // server's `FlightInfo` broadcasts: each broadcast resolves
    // locally into 2-4 per-tick events (Dispatch/Pickup/Delivery/
    // Return), enqueued at the wire-supplied tick. The segment
    // pre-phase drains and applies them in order.
    //
    // No callers in 1.6A — wire-driven ingest lands in 1.6B/C and
    // exercises this surface. Methods are pub(crate) until the
    // ingest path needs them.

    /// Queues a drone event to fire at `tick`. Caller is responsible
    /// for ensuring the queueing segment is the routing target for
    /// this event kind (see [`DroneEventKind`] effect table).
    pub fn queue_drone_event(&mut self, tick: Ticks, kind: DroneEventKind, flight: FlightInfo) {
        self.drone_apply_queue
            .entry(tick)
            .or_default()
            .push((kind, flight));
    }

    /// Removes and returns all events scheduled at exactly `tick`.
    /// Returns an empty `Vec` if there are no events for the tick.
    pub fn drain_drone_events_at(&mut self, tick: Ticks) -> Vec<DroneApplyEvent> {
        self.drone_apply_queue.remove(&tick).unwrap_or_default()
    }

    /// Drops every queued event whose flight matches the given
    /// `(network_id, flight_id)` composite key, regardless of
    /// scheduled tick. Used by [`FlightDisposition::OwnerKilledOutbound`]
    /// and by the pickup-and-delivery sweep that precedes a
    /// [`FlightDisposition::Converted`] re-queue.
    ///
    /// `FlightId` is network-local in this codebase (see
    /// [`crate::drone::flight::FlightArrays`]), so callers must pass
    /// `network_id` to disambiguate against the same `FlightId` used
    /// in a different network.
    pub fn drop_drone_events_for_flight(
        &mut self,
        network_id: DroneNetworkId,
        flight_id: FlightId,
    ) {
        for events in self.drone_apply_queue.values_mut() {
            events.retain(|(_, f)| !(f.network_id == network_id && f.flight_id == flight_id));
        }
        self.drone_apply_queue.retain(|_, v| !v.is_empty());
    }

    /// Drops only queued events of the given kinds for `(network_id,
    /// flight_id)`. Used by the [`FlightDisposition::Converted`]
    /// apply path which needs to drop pending Pickup/Delivery while
    /// preserving the flight identity for a re-queued Return at
    /// `new_return_tick`.
    pub fn drop_drone_event_kinds_for_flight(
        &mut self,
        network_id: DroneNetworkId,
        flight_id: FlightId,
        kinds: &[DroneEventKind],
    ) {
        for events in self.drone_apply_queue.values_mut() {
            events.retain(|(kind, f)| {
                !(f.network_id == network_id && f.flight_id == flight_id && kinds.contains(kind))
            });
        }
        self.drone_apply_queue.retain(|_, v| !v.is_empty());
    }

    /// Applies a single drone event against this segment's drone
    /// state. The caller is responsible for routing — events whose
    /// target segment doesn't match `segment` are silently no-ops to
    /// match the defensive routing pattern used by the legacy
    /// `drain_incoming_*` siblings (replaced by this method in
    /// Phase 1.6B/C).
    ///
    /// Mirrors the existing per-kind drains:
    /// * `Dispatch` — `drain_incoming_dispatches` minus the
    ///   feasibility re-check (server-authoritative),
    /// * `Pickup` — `drain_incoming_pickups` plus immediate
    ///   capacity rebroadcast,
    /// * `Delivery` — `drain_incoming_cargo`,
    /// * `Return` — `drain_drone_returns`.
    pub fn process_drone_event(
        &mut self,
        segment: SegmentId,
        current_tick: Ticks,
        power_buffers: &mut StationPowerBuffers,
        kind: DroneEventKind,
        flight: &FlightInfo,
    ) {
        match kind {
            DroneEventKind::Dispatch => {
                if flight.src.segment != segment {
                    return;
                }
                let local_id = flight.src.local;
                let consumer_id = self.station_arrays.power_consumer_id(local_id);
                power_buffers.consume_amount(consumer_id, flight.energy_cost);
                self.station_arrays
                    .dispatch_drone_for_mode(local_id, flight.transport_mode);
            }
            DroneEventKind::Pickup => {
                let (pickup_segment, pickup_local, pickup_slot) = match flight.direction {
                    FlightDirection::Push => {
                        (flight.src.segment, flight.src.local, flight.src_slot)
                    }
                    FlightDirection::Pull => {
                        (flight.dst.segment, flight.dst.local, flight.dst_slot)
                    }
                };
                if pickup_segment != segment {
                    return;
                }
                self.station_arrays
                    .remove_items(pickup_local, pickup_slot, flight.quantity);
                self.broadcast_slot_capacity(
                    pickup_local,
                    pickup_slot,
                    flight.item_type,
                    segment,
                    current_tick,
                    power_buffers,
                );
            }
            DroneEventKind::Delivery => {
                let (delivery_segment, delivery_local, delivery_slot) = match flight.direction {
                    FlightDirection::Push => {
                        (flight.dst.segment, flight.dst.local, flight.dst_slot)
                    }
                    FlightDirection::Pull => {
                        (flight.src.segment, flight.src.local, flight.src_slot)
                    }
                };
                if delivery_segment != segment {
                    return;
                }
                self.station_arrays
                    .add_items(delivery_local, delivery_slot, flight.quantity);
                if let Some(pending) = self.pending_requests.remove(&flight.request_id) {
                    self.station_arrays.slot_clear_incoming_reservation(
                        delivery_local,
                        delivery_slot,
                        pending.reserved_quantity,
                    );
                }
                self.station_arrays.wake(delivery_local, None);
            }
            DroneEventKind::Return => {
                if flight.src.segment != segment {
                    return;
                }
                let local_id = flight.src.local;
                self.station_arrays
                    .return_drone_for_mode(local_id, flight.transport_mode);
                self.station_arrays.wake(local_id, None);
            }
        }
    }

    // =========================================================================
    // Station Management
    // =========================================================================

    /// Adds a station to this drone state and returns its local ID.
    ///
    /// This method:
    /// 1. Registers a power consumer for the station with segment power buffers
    /// 2. Adds the station to segment-local station arrays
    /// 3. Returns the StationId
    ///
    /// The caller (Segment) is responsible for constructing the StationRef.
    pub fn add_station(
        &mut self,
        segment: SegmentId,
        config: StationConfig,
        coordinates: factory_types::GlobalPosition,
        network_id: DroneNetworkId,
        consumer_id: PowerConsumerId,
    ) -> StationId {
        self.station_arrays
            .add(segment, config, coordinates, network_id, consumer_id)
    }

    /// Generates a new unique request ID via monotonic counter.
    pub fn next_request_id(&mut self) -> RequestId {
        self.drone_queues.next_request_id()
    }

    // =========================================================================
    // Drone Logistics - Incoming Message Draining
    // =========================================================================

    /// Processes incoming cargo deliveries from the drone network.
    ///
    /// Called at the start of each tick to receive items from completed drone trips.
    /// Wakes the station when items arrive.
    pub fn drain_incoming_cargo(&mut self, segment: SegmentId) {
        for cargo in self.drone_queues.drain_incoming_cargo() {
            // Only process cargo destined for this segment
            if cargo.dest_station.segment != segment {
                continue;
            }

            let local_id = cargo.dest_station.local;
            self.station_arrays
                .add_items(local_id, cargo.dest_slot, cargo.quantity);

            // Remove matching pending request by request_id and clear its reservation.
            // Uses reserved_quantity (not cargo.quantity) to handle partial deliveries:
            // if we reserved 50 but only 30 arrived, the full 50 reservation must clear.
            if let Some(pending) = self.pending_requests.remove(&cargo.request_id) {
                self.station_arrays.slot_clear_incoming_reservation(
                    local_id,
                    cargo.dest_slot,
                    pending.reserved_quantity,
                );
            }

            // Wake station when items arrive
            self.station_arrays.wake(local_id, None);
        }
    }

    /// Processes demand-expiration notifications from drone networks.
    ///
    /// Called early in each tick — before `generate_demand_requests` — so the
    /// reservation released by an expired request becomes available again on
    /// the same tick the station re-evaluates its demand. Handles the common
    /// "no supplier with capacity" case so the segment-side
    /// `DEMAND_REQUEST_TIMEOUT` sweep stays a true safety net for pipeline
    /// message loss.
    pub fn drain_incoming_demand_expirations(&mut self) {
        for expired in self.drone_queues.drain_incoming_demand_expirations() {
            let Some(pending) = self.pending_requests.remove(&expired.request_id) else {
                continue;
            };
            self.station_arrays.slot_clear_incoming_reservation(
                pending.station_id,
                pending.slot_id,
                pending.reserved_quantity,
            );
            // Wake so the station re-evaluates demand once cache shows supply.
            self.station_arrays.wake(pending.station_id, None);
        }
    }

    /// Processes cargo pickup notifications from the drone network.
    ///
    /// Called at the start of each tick to remove items from supplier stations
    /// when flights are scheduled. This decrements the supplier's inventory and
    /// immediately broadcasts updated capacity to prevent stale cache issues.
    pub fn drain_incoming_pickups(
        &mut self,
        segment: SegmentId,
        current_tick: Ticks,
        power_buffers: &StationPowerBuffers,
    ) {
        // Collect pickups first to avoid borrow conflict with broadcast
        let pickups: Vec<_> = self.drone_queues.drain_incoming_pickups().collect();

        for pickup in pickups {
            // Only process pickups for this segment
            if pickup.supplier.segment != segment {
                continue;
            }

            let local_id = pickup.supplier.local;
            self.station_arrays
                .remove_items(local_id, pickup.slot_id, pickup.quantity);

            // Immediately broadcast updated capacity for this slot to minimize cache staleness
            self.broadcast_slot_capacity(
                local_id,
                pickup.slot_id,
                pickup.item_type,
                segment,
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
        station_id: StationId,
        slot_id: StationSlotId,
        item_type: ItemType,
        segment: SegmentId,
        tick: Ticks,
        power_buffers: &StationPowerBuffers,
    ) {
        let coordinates = self.station_arrays.coordinates(station_id);
        let network_id = self.station_arrays.network_id(station_id);

        let available = self
            .station_arrays
            .slot_available_to_supply(station_id, slot_id)
            .unwrap_or(0);

        // Get station config for drone parameters and push_enabled
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };

        // Get slot config for push_enabled
        let push_enabled = config
            .slots
            .get(slot_id.0 as usize)
            .is_some_and(|s| s.is_push_enabled());

        let available_local_drones = self.station_arrays.available_drones(station_id);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);
        let available_energy = power_buffers.buffer_level(consumer_id);

        let available_global_drones = self
            .station_arrays
            .available_drones_for_mode(station_id, TransportMode::Global);

        let update = CapacityUpdate {
            supplier: StationRef {
                segment,
                local: station_id,
            },
            slot_id,
            item_type,
            available,
            coordinates,
            network_id,
            tick,
            push_enabled,
            available_local_drones,
            available_global_drones,
            available_energy,
        };

        self.drone_queues.push_capacity_update(update);
    }

    /// Processes drone return notifications.
    ///
    /// Called at the start of each tick to return drones to their owner stations.
    /// Returns the correct drone type (Local or Global) based on transport_mode.
    /// Wakes the station when a drone becomes available.
    pub fn drain_drone_returns(&mut self, segment: SegmentId) {
        for ret in self.drone_queues.drain_incoming_drone_returns() {
            // Only process returns for this segment
            if ret.owner_station.segment != segment {
                continue;
            }

            let local_id = ret.owner_station.local;
            self.station_arrays
                .return_drone_for_mode(local_id, ret.transport_mode);

            // Wake station - drone now available for new trips
            self.station_arrays.wake(local_id, None);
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
        segment: SegmentId,
        current_tick: Ticks,
        power_buffers: &StationPowerBuffers,
        cost_registry: &config::TransportCostConfigRegistry,
        network_config_ids: &crate::utils::dense_map::DenseMap<
            DroneNetworkId,
            TransportCostConfigId,
        >,
    ) {
        // Sweep stale pending requests to prevent reservation leaks. The
        // primary cancellation path is the network → segment `DemandExpired`
        // route processed in `drain_incoming_demand_expirations`; that path
        // fires at `NETWORK_DEMAND_EXPIRY_TICKS`, well before this safety-net
        // threshold. If we land here it means the network either never
        // received the original `DemandRequest` or the `DemandExpired`
        // notification was dropped on the way back — both genuine
        // pipeline-message-loss bugs worth surfacing in debug builds.
        // Production cleanup still runs so the station can recover.
        let station_arrays = &mut self.station_arrays;
        self.pending_requests.retain(|request_id, pr| {
            if current_tick.wrapping_sub(pr.submitted_at) > DEMAND_REQUEST_TIMEOUT {
                debug_assert!(
                    false,
                    "demand request {request_id:?} hit safety-net timeout after {} ticks — \
                     network-side DemandExpired path failed to deliver (DemandRequest lost or \
                     DemandExpired dropped en route to segment)",
                    current_tick.wrapping_sub(pr.submitted_at)
                );
                station_arrays.slot_clear_incoming_reservation(
                    pr.station_id,
                    pr.slot_id,
                    pr.reserved_quantity,
                );
                station_arrays.wake(pr.station_id, None);
                false
            } else {
                true
            }
        });

        for station_idx in 0..self.station_arrays.len() {
            let station_id = StationId::new(station_idx as u16);

            // Process timed wakes
            if self.station_arrays.wake_at_tick(station_id) <= current_tick {
                self.station_arrays.wake(station_id, None);
            }

            if !self.station_arrays.is_awake(station_id) {
                continue;
            }

            // No actionable demand → sleep (with timed retry for sub-threshold demand)
            if !self.station_arrays.has_actionable_demand(station_id) {
                if self.station_arrays.has_sub_threshold_demand(station_id) {
                    self.station_arrays
                        .schedule_wake(station_id, current_tick + SUB_THRESHOLD_DEMAND_RETRY_TICKS);
                }
                self.station_arrays.sleep(station_id);
                continue;
            }

            let network_id = self.station_arrays.network_id(station_id);
            let max_drone_capacity = network_config_ids
                .get(network_id)
                .and_then(|&config_id| cost_registry.try_get(config_id))
                .map_or(0, |c| c.max_drone_capacity);

            let generated = self.process_station_demand_requests(
                station_id,
                segment,
                current_tick,
                power_buffers,
                max_drone_capacity,
            );

            // Always sleep after processing — wake on events or timed retry
            self.station_arrays.sleep(station_id);

            if !generated {
                // Had demand space but no supplier in cache → timed retry
                self.station_arrays
                    .schedule_wake(station_id, current_tick + CAPACITY_BROADCAST_INTERVAL + 1);
            }
        }
    }

    /// Processes demand slots for a single station, generating DemandRequests.
    ///
    /// Returns `true` if at least one `DemandRequest` was pushed.
    fn process_station_demand_requests(
        &mut self,
        station_id: StationId,
        segment: SegmentId,
        tick: Ticks,
        power_buffers: &StationPowerBuffers,
        max_drone_capacity: u16,
    ) -> bool {
        let network_id = self.station_arrays.network_id(station_id);
        let demander_coords = self.station_arrays.coordinates(station_id);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);

        // Check drone availability for both modes
        let has_available_local_drone = self.station_arrays.available_drones(station_id) > 0;
        let has_available_global_drone = self
            .station_arrays
            .available_drones_for_mode(station_id, TransportMode::Global)
            > 0;
        let available_energy = power_buffers.buffer_level(consumer_id);

        // Get demand slots needing items (with min_batch from slot config)
        let demand_info = self.collect_demand_slots_with_min_batch(station_id);

        let mut generated = false;

        for mut info in demand_info {
            if info.available < info.min_batch_size {
                continue;
            }

            // Use local cache as optimization to skip obviously-doomed requests.
            // Use find_supplier_any_global_position to include cross-position suppliers
            // for global transport when no same-position supplier is available.
            let has_potential_supplier = self
                .drone_queues
                .supplier_cache()
                .find_supplier_any_global_position(info.item_type, 1, demander_coords)
                .is_some();

            if !has_potential_supplier {
                continue; // No potential supplier in local cache
            }

            let mut effective_max = if info.max_batch_size == 0 {
                u16::MAX
            } else {
                info.max_batch_size
            };
            if max_drone_capacity > 0 {
                effective_max = effective_max.min(max_drone_capacity);
            }

            // Emit one sub-request per batch chunk (each gets its own RequestId)
            while info.available >= info.min_batch_size {
                let batch = info.available.min(effective_max);

                let request_id = self.next_request_id();

                let request = DemandRequest {
                    request_id,
                    network_id,
                    demander: StationRef {
                        segment,
                        local: station_id,
                    },
                    demander_slot: info.slot_id,
                    demander_coords,
                    item_type: info.item_type,
                    quantity: batch,
                    min_batch: info.min_batch_size,
                    tick,
                    has_available_local_drone,
                    has_available_global_drone,
                    available_energy,
                };

                // Reserve incoming space first so the pending-request +
                // drone-queue pair is only committed if the reservation
                // actually lands. If the station has vanished mid-iteration,
                // abort without leaking a capacity-less pending request.
                if !self
                    .station_arrays
                    .slot_reserve_incoming(station_id, info.slot_id, batch)
                {
                    break;
                }

                // Track pending request for timeout/failure handling
                self.pending_requests.insert(
                    request_id,
                    PendingRequest {
                        station_id,
                        consumer_id,
                        submitted_at: tick,
                        slot_id: info.slot_id,
                        reserved_quantity: batch,
                    },
                );

                // Submit request to drone network
                self.drone_queues.push_demand_request(request);
                generated = true;

                info.available -= batch;
            }
        }

        generated
    }

    /// Collects demand slot information including min_batch and max_batch for each slot.
    fn collect_demand_slots_with_min_batch(&self, station_id: StationId) -> Vec<DemandSlotInfo> {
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

            let slot_id = StationSlotId(slot_idx as u32);
            if let Some(available) = self
                .station_arrays
                .slot_available_to_receive(station_id, slot_id, slot_config.capacity)
                .filter(|&n| n > 0)
            {
                slots.push(DemandSlotInfo {
                    slot_id,
                    item_type,
                    available,
                    min_batch_size: slot_config.min_batch_size,
                    max_batch_size: slot_config.max_batch_size,
                });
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
        segment: SegmentId,
        power_buffers: &mut StationPowerBuffers,
    ) {
        // Collect dispatches to process (to avoid borrow issues)
        let dispatches: Vec<_> = self.drone_queues.drain_incoming_dispatches().collect();

        for dispatch in dispatches {
            // Only process dispatches for this segment
            if dispatch.dispatcher.segment != segment {
                continue;
            }

            let station_id = dispatch.dispatcher.local;
            let consumer_id = self.station_arrays.power_consumer_id(station_id);
            let network_id = self.station_arrays.network_id(station_id);

            // Try to dispatch drone - fail immediately if can't
            // Check availability for the specific transport mode requested
            let available = self
                .station_arrays
                .available_drones_for_mode(station_id, dispatch.transport_mode);
            if available == 0 {
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    network_id,
                    reason: DispatchFailureReason::NoDroneAvailable,
                });
                continue;
            }

            if power_buffers.buffer_level(consumer_id) < dispatch.energy_cost {
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    network_id,
                    reason: DispatchFailureReason::InsufficientEnergy,
                });
                continue;
            }

            // Execute dispatch: deduct energy and dispatch drone.
            // These must succeed — we just verified availability and energy above,
            // and nothing mutates drone counts or energy between check and use.
            let consumed = power_buffers.consume_amount(consumer_id, dispatch.energy_cost);
            debug_assert!(
                consumed,
                "consume_amount failed after buffer_level check passed"
            );

            let dispatched = self
                .station_arrays
                .dispatch_drone_for_mode(station_id, dispatch.transport_mode);
            debug_assert!(
                dispatched,
                "dispatch_drone_for_mode failed after availability check passed"
            );

            // Pending request stays tracked until cargo arrives (reservation must survive)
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
        segment: SegmentId,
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
            let station_id = StationId::new(station_idx as u16);
            self.broadcast_station_capacity(station_id, segment, current_tick, power_buffers);
        }
    }

    /// Broadcasts capacity for a single station's supply slots.
    ///
    /// The per-station `StationSlots` borrow is hoisted once before the
    /// per-slot loop so the #92 per-station indirection is paid once per
    /// call instead of once per slot.
    pub fn broadcast_station_capacity(
        &mut self,
        station_id: StationId,
        segment: SegmentId,
        tick: Ticks,
        power_buffers: &StationPowerBuffers,
    ) {
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };
        let Some(slots) = self.station_arrays.station_slots(station_id) else {
            return;
        };
        if slots.slot_count() < config.slots.len() {
            return;
        }

        let coordinates = self.station_arrays.coordinates(station_id);
        let network_id = self.station_arrays.network_id(station_id);

        // Station-level info (shared across all slots)
        let available_local_drones = self.station_arrays.available_drones(station_id);
        let available_global_drones = self
            .station_arrays
            .available_drones_for_mode(station_id, TransportMode::Global);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);
        let available_energy = power_buffers.buffer_level(consumer_id);

        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-supply slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_supply() {
                continue;
            }

            let slot_id = StationSlotId(slot_idx as u32);
            let available = slots.available_to_supply_unchecked(slot_idx);

            let update = CapacityUpdate {
                supplier: StationRef {
                    segment,
                    local: station_id,
                },
                slot_id,
                item_type,
                available,
                coordinates,
                network_id,
                tick,
                push_enabled: slot_config.is_push_enabled(),
                available_local_drones,
                available_global_drones,
                available_energy,
            };

            self.drone_queues.push_capacity_update(update);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drone::config::{DroneModeConfig, StationConfig, StationSlotConfig};
    use crate::drone::messages::{
        CargoDelivery, CargoPickup, DispatchFailureReason, DispatchNotification, DroneReturn,
    };
    use crate::power::StationPowerBuffers;
    use factory_types::{
        DroneNetworkId, FlightId, GlobalPosition, PowerNetworkId, SegmentId, SlotLimitConfigId,
        StationId, StationRef, StationSlotId, TransportMode,
    };

    fn segment_id() -> SegmentId {
        SegmentId::new(0, 0)
    }

    fn station_ref(local: u16) -> StationRef {
        StationRef {
            segment: segment_id(),
            local: StationId::new(local),
        }
    }

    fn test_station_config() -> StationConfig {
        StationConfig::new(
            vec![
                StationSlotConfig::supply(42, 100, false),
                StationSlotConfig::demand(43, 100),
            ],
            SlotLimitConfigId(0),
        )
        .with_drones(3)
        .with_energy_buffer_capacity(10000)
        .with_charge_rate(1000)
    }

    fn add_test_station(
        state: &mut SegmentDroneState,
        power_buffers: &mut StationPowerBuffers,
    ) -> StationId {
        let config = test_station_config();
        let consumer_id = power_buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            config.energy_buffer_capacity,
            config.energy_charge_rate,
            StationId::new(state.station_arrays.len() as u16),
        );
        state.add_station(
            segment_id(),
            config,
            GlobalPosition::at_origin(0, 0),
            DroneNetworkId(0),
            consumer_id,
        )
    }

    // =========================================================================
    // drain_incoming_cargo Tests
    // =========================================================================

    #[test]
    fn drain_incoming_cargo_adds_items_and_wakes_station() {
        let mut state = SegmentDroneState::new();
        let mut power_buffers = StationPowerBuffers::new();
        let local_id = add_test_station(&mut state, &mut power_buffers);

        // Add some initial items to supply slot
        state
            .station_arrays
            .add_items(local_id, StationSlotId(0), 10);

        // Put station to sleep
        state.station_arrays.sleep(local_id);
        assert!(!state.station_arrays.is_awake(local_id));

        // Write cargo delivery to incoming write buffer, then swap to make readable
        let delivery = CargoDelivery {
            request_id: RequestId::new(0, 0, 0),
            dest_station: station_ref(local_id.0),
            dest_slot: StationSlotId(0),
            item_type: 42,
            quantity: 5,
        };
        state.drone_queues.push_cargo(delivery);
        state.drone_queues.swap_buffers();

        // Drain incoming cargo
        state.drain_incoming_cargo(segment_id());

        // Station should be awake
        assert!(state.station_arrays.is_awake(local_id));

        // Items should be added
        let available = state
            .station_arrays
            .slot_available_to_supply(local_id, StationSlotId(0))
            .unwrap();
        assert_eq!(available, 15); // 10 + 5
    }

    #[test]
    fn drain_incoming_cargo_ignores_other_segments() {
        let mut state = SegmentDroneState::new();
        let mut power_buffers = StationPowerBuffers::new();
        let local_id = add_test_station(&mut state, &mut power_buffers);

        // Delivery for a different segment
        let delivery = CargoDelivery {
            request_id: RequestId::new(0, 0, 0),
            dest_station: StationRef {
                segment: SegmentId::new(99, 0),
                local: StationId::new(0),
            },
            dest_slot: StationSlotId(0),
            item_type: 42,
            quantity: 5,
        };
        state.drone_queues.push_cargo(delivery);
        state.drone_queues.swap_buffers();

        state.drain_incoming_cargo(segment_id());

        // No items should be added
        let available = state
            .station_arrays
            .slot_available_to_supply(local_id, StationSlotId(0))
            .unwrap();
        assert_eq!(available, 0);
    }

    // =========================================================================
    // drain_incoming_pickups Tests
    // =========================================================================

    #[test]
    fn drain_incoming_pickups_removes_items_and_broadcasts_capacity() {
        let mut state = SegmentDroneState::new();
        let mut power_buffers = StationPowerBuffers::new();
        let local_id = add_test_station(&mut state, &mut power_buffers);

        // Pre-populate supply slot with items
        state
            .station_arrays
            .add_items(local_id, StationSlotId(0), 20);

        // Write pickup to incoming write buffer, then swap
        let pickup = CargoPickup {
            request_id: RequestId::new(0, 0, 1),
            supplier: station_ref(local_id.0),
            slot_id: StationSlotId(0),
            item_type: 42,
            quantity: 5,
        };
        state.drone_queues.push_pickup(pickup);
        state.drone_queues.swap_buffers();

        // Drain pickups
        state.drain_incoming_pickups(segment_id(), 100, &power_buffers);

        // Items should be removed
        let available = state
            .station_arrays
            .slot_available_to_supply(local_id, StationSlotId(0))
            .unwrap();
        assert_eq!(available, 15); // 20 - 5

        // Should have broadcast a capacity update (via outgoing queue).
        // To verify, swap buffers and drain pending capacity.
        state.drone_queues.swap_buffers();
        let updates: Vec<_> = state.drone_queues.drain_pending_capacity().collect();
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].available, 15);
        assert_eq!(updates[0].item_type, 42);
    }

    // =========================================================================
    // drain_drone_returns Tests
    // =========================================================================

    #[test]
    fn drain_drone_returns_increments_available_drones() {
        let mut state = SegmentDroneState::new();
        let mut power_buffers = StationPowerBuffers::new();
        let local_id = add_test_station(&mut state, &mut power_buffers);

        // Dispatch a local drone to reduce available count
        assert!(
            state
                .station_arrays
                .dispatch_drone_for_mode(local_id, TransportMode::Local)
        );
        let before = state.station_arrays.available_drones(local_id);

        // Write drone return to incoming write buffer, then swap
        let ret = DroneReturn {
            request_id: RequestId::new(0, 0, 1),
            owner_station: station_ref(local_id.0),
            transport_mode: TransportMode::Local,
        };
        state.drone_queues.push_drone_return(ret);
        state.drone_queues.swap_buffers();

        // Put station to sleep first
        state.station_arrays.sleep(local_id);

        // Drain returns
        state.drain_drone_returns(segment_id());

        // Available drones should increase
        assert_eq!(state.station_arrays.available_drones(local_id), before + 1);

        // Station should be woken
        assert!(state.station_arrays.is_awake(local_id));
    }

    #[test]
    fn drain_drone_returns_global_mode() {
        let mut state = SegmentDroneState::new();
        let mut power_buffers = StationPowerBuffers::new();

        // Create station with global drones
        let config = StationConfig::new(
            vec![StationSlotConfig::supply(42, 100, false)],
            SlotLimitConfigId(0),
        )
        .with_global_drones(DroneModeConfig::new(2))
        .with_energy_buffer_capacity(10000)
        .with_charge_rate(1000);

        let consumer_id = power_buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            config.energy_buffer_capacity,
            config.energy_charge_rate,
            StationId::new(0),
        );
        let local_id = state.add_station(
            segment_id(),
            config,
            GlobalPosition::at_origin(0, 0),
            DroneNetworkId(0),
            consumer_id,
        );

        // Dispatch a global drone
        assert!(
            state
                .station_arrays
                .dispatch_drone_for_mode(local_id, TransportMode::Global)
        );
        let before = state
            .station_arrays
            .available_drones_for_mode(local_id, TransportMode::Global);

        // Return the global drone
        let ret = DroneReturn {
            request_id: RequestId::new(0, 0, 2),
            owner_station: station_ref(local_id.0),
            transport_mode: TransportMode::Global,
        };
        state.drone_queues.push_drone_return(ret);
        state.drone_queues.swap_buffers();

        state.drain_drone_returns(segment_id());

        assert_eq!(
            state
                .station_arrays
                .available_drones_for_mode(local_id, TransportMode::Global),
            before + 1
        );
    }

    // =========================================================================
    // drain_incoming_dispatches Tests
    // =========================================================================

    #[test]
    fn drain_incoming_dispatches_success_dispatches_drone_and_deducts_energy() {
        let mut state = SegmentDroneState::new();
        let mut power_buffers = StationPowerBuffers::new();
        let local_id = add_test_station(&mut state, &mut power_buffers);

        // Give station energy
        power_buffers.add_energy(state.station_arrays.power_consumer_id(local_id), 5000);

        let drones_before = state.station_arrays.available_drones(local_id);
        let energy_before =
            power_buffers.buffer_level(state.station_arrays.power_consumer_id(local_id));

        // Write dispatch notification to write buffer, then swap
        let dispatch = DispatchNotification {
            request_id: RequestId::new(0, 0, 1),
            dispatcher: station_ref(local_id.0),
            energy_cost: 200,
            supplier: station_ref(local_id.0),
            supplier_slot: StationSlotId(0),
            demander: StationRef {
                segment: SegmentId::new(1, 0),
                local: StationId::new(0),
            },
            demander_slot: StationSlotId(0),
            item_type: 42,
            quantity: 10,
            arrival_tick: 100,
            flight_id: FlightId(0),
            drone_owner: station_ref(local_id.0),
            transport_mode: TransportMode::Local,
        };
        state.drone_queues.push_dispatch(dispatch);
        state.drone_queues.swap_buffers();

        // Process dispatches
        state.drain_incoming_dispatches(segment_id(), &mut power_buffers);

        // Drone should be dispatched
        assert_eq!(
            state.station_arrays.available_drones(local_id),
            drones_before - 1
        );

        // Energy should be deducted
        assert_eq!(
            power_buffers.buffer_level(state.station_arrays.power_consumer_id(local_id)),
            energy_before - 200
        );

        // No failures should be queued — verify by swapping and draining
        state.drone_queues.swap_buffers();
        let failures: Vec<_> = state
            .drone_queues
            .drain_pending_dispatch_failures()
            .collect();
        assert!(failures.is_empty());
    }

    #[test]
    fn drain_incoming_dispatches_no_drone_sends_failure() {
        let mut state = SegmentDroneState::new();
        let mut power_buffers = StationPowerBuffers::new();

        // Create station with 0 drones
        let config = StationConfig::new(
            vec![StationSlotConfig::supply(42, 100, false)],
            SlotLimitConfigId(0),
        )
        .with_energy_buffer_capacity(10000)
        .with_charge_rate(1000);

        let consumer_id = power_buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            config.energy_buffer_capacity,
            config.energy_charge_rate,
            StationId::new(0),
        );
        let local_id = state.add_station(
            segment_id(),
            config,
            GlobalPosition::at_origin(0, 0),
            DroneNetworkId(0),
            consumer_id,
        );

        power_buffers.add_energy(consumer_id, 5000);

        // Write dispatch notification
        let dispatch = DispatchNotification {
            request_id: RequestId::new(0, 0, 1),
            dispatcher: station_ref(local_id.0),
            energy_cost: 200,
            supplier: station_ref(local_id.0),
            supplier_slot: StationSlotId(0),
            demander: StationRef {
                segment: SegmentId::new(1, 0),
                local: StationId::new(0),
            },
            demander_slot: StationSlotId(0),
            item_type: 42,
            quantity: 10,
            arrival_tick: 100,
            flight_id: FlightId(0),
            drone_owner: station_ref(local_id.0),
            transport_mode: TransportMode::Local,
        };
        state.drone_queues.push_dispatch(dispatch);
        state.drone_queues.swap_buffers();

        state.drain_incoming_dispatches(segment_id(), &mut power_buffers);

        // Should have queued a dispatch failure — swap and drain to verify
        state.drone_queues.swap_buffers();
        let failures: Vec<_> = state
            .drone_queues
            .drain_pending_dispatch_failures()
            .collect();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].request_id, RequestId::new(0, 0, 1));
        assert_eq!(failures[0].reason, DispatchFailureReason::NoDroneAvailable);
    }

    #[test]
    fn drain_incoming_dispatches_insufficient_energy_sends_failure() {
        let mut state = SegmentDroneState::new();
        let mut power_buffers = StationPowerBuffers::new();
        let local_id = add_test_station(&mut state, &mut power_buffers);

        // Don't add any energy — buffer level is 0

        let dispatch = DispatchNotification {
            request_id: RequestId::new(0, 0, 1),
            dispatcher: station_ref(local_id.0),
            energy_cost: 200,
            supplier: station_ref(local_id.0),
            supplier_slot: StationSlotId(0),
            demander: StationRef {
                segment: SegmentId::new(1, 0),
                local: StationId::new(0),
            },
            demander_slot: StationSlotId(0),
            item_type: 42,
            quantity: 10,
            arrival_tick: 100,
            flight_id: FlightId(0),
            drone_owner: station_ref(local_id.0),
            transport_mode: TransportMode::Local,
        };
        state.drone_queues.push_dispatch(dispatch);
        state.drone_queues.swap_buffers();

        state.drain_incoming_dispatches(segment_id(), &mut power_buffers);

        // Swap and drain to verify failure
        state.drone_queues.swap_buffers();
        let failures: Vec<_> = state
            .drone_queues
            .drain_pending_dispatch_failures()
            .collect();
        assert_eq!(failures.len(), 1);
        assert_eq!(
            failures[0].reason,
            DispatchFailureReason::InsufficientEnergy
        );

        // Drones should not have been dispatched
        assert_eq!(state.station_arrays.available_drones(local_id), 3);
    }

    // =========================================================================
    // max_batch_size Sub-Request Generation Tests
    // =========================================================================

    /// Sets up a SegmentDroneState with one demand station and a seeded supplier cache.
    fn setup_demand_generation_test(
        demand_capacity: u16,
        max_batch_size: u16,
    ) -> (SegmentDroneState, StationPowerBuffers) {
        let mut state = SegmentDroneState::new();
        let mut power_buffers = StationPowerBuffers::new();

        let mut slot_config = StationSlotConfig::demand(42, demand_capacity);
        if max_batch_size > 0 {
            slot_config = slot_config.with_max_batch_size(max_batch_size);
        }

        let config = StationConfig::new(vec![slot_config], SlotLimitConfigId(0))
            .with_drones(3)
            .with_energy_buffer_capacity(10000)
            .with_charge_rate(1000);

        let consumer_id = power_buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            config.energy_buffer_capacity,
            config.energy_charge_rate,
            StationId::new(0),
        );
        state.add_station(
            segment_id(),
            config,
            GlobalPosition::at_origin(0, 0),
            DroneNetworkId(0),
            consumer_id,
        );

        power_buffers.add_energy(consumer_id, 10000);

        let supplier = StationRef {
            segment: SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        let update = crate::drone::messages::CapacityUpdate {
            supplier,
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 200,
            coordinates: GlobalPosition::at_origin(10, 0),
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: false,
            available_local_drones: 5,
            available_global_drones: 0,
            available_energy: 10000,
        };
        state
            .drone_queues
            .supplier_cache_mut()
            .apply_updates(&[update], 0);

        (state, power_buffers)
    }

    #[test]
    fn generate_demand_requests_splits_by_max_batch_size() {
        let (mut state, power_buffers) = setup_demand_generation_test(100, 25);
        let (reg, ids) = empty_registry();

        state.generate_demand_requests(segment_id(), 0, &power_buffers, &reg, &ids);

        state.drone_queues.swap_buffers();
        let demands: Vec<_> = state.drone_queues.drain_pending_demand_requests().collect();
        assert_eq!(demands.len(), 4);

        for demand in &demands {
            assert_eq!(demand.quantity, 25);
            assert_eq!(demand.item_type, 42);
        }

        // All should have unique request IDs
        let mut ids: Vec<_> = demands.iter().map(|d| d.request_id).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 4);

        assert_eq!(state.pending_requests().len(), 4);
    }

    #[test]
    fn generate_demand_requests_no_max_batch_emits_single_request() {
        let (mut state, power_buffers) = setup_demand_generation_test(100, 0);
        let (reg, ids) = empty_registry();

        state.generate_demand_requests(segment_id(), 0, &power_buffers, &reg, &ids);

        state.drone_queues.swap_buffers();
        let demands: Vec<_> = state.drone_queues.drain_pending_demand_requests().collect();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0].quantity, 100);
    }

    fn empty_registry() -> (
        config::TransportCostConfigRegistry,
        crate::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    ) {
        (
            config::TransportCostConfigRegistry::new(),
            crate::utils::dense_map::DenseMap::new(),
        )
    }

    fn registry_with_cap(
        cap: u16,
    ) -> (
        config::TransportCostConfigRegistry,
        crate::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    ) {
        let mut registry = config::TransportCostConfigRegistry::new();
        let config_id = registry.add(config::TransportCostConfig {
            max_drone_capacity: cap,
            ..config::TransportCostConfig::default()
        });
        let mut ids = crate::utils::dense_map::DenseMap::new();
        ids.insert(DroneNetworkId(0), config_id);
        (registry, ids)
    }

    #[test]
    fn generate_demand_requests_global_cap_splits_requests() {
        let (mut state, power_buffers) = setup_demand_generation_test(100, 0);
        let (reg, ids) = registry_with_cap(20);

        state.generate_demand_requests(segment_id(), 0, &power_buffers, &reg, &ids);

        state.drone_queues.swap_buffers();
        let demands: Vec<_> = state.drone_queues.drain_pending_demand_requests().collect();
        assert_eq!(demands.len(), 5);
        for demand in &demands {
            assert_eq!(demand.quantity, 20);
        }
    }

    #[test]
    fn generate_demand_requests_global_cap_tighter_than_slot_max() {
        let (mut state, power_buffers) = setup_demand_generation_test(100, 25);
        let (reg, ids) = registry_with_cap(10);

        state.generate_demand_requests(segment_id(), 0, &power_buffers, &reg, &ids);

        state.drone_queues.swap_buffers();
        let demands: Vec<_> = state.drone_queues.drain_pending_demand_requests().collect();
        assert_eq!(demands.len(), 10);
        for demand in &demands {
            assert_eq!(demand.quantity, 10);
        }
    }

    #[test]
    fn generate_demand_requests_slot_max_tighter_than_global_cap() {
        let (mut state, power_buffers) = setup_demand_generation_test(100, 25);
        let (reg, ids) = registry_with_cap(30);

        state.generate_demand_requests(segment_id(), 0, &power_buffers, &reg, &ids);

        state.drone_queues.swap_buffers();
        let demands: Vec<_> = state.drone_queues.drain_pending_demand_requests().collect();
        assert_eq!(demands.len(), 4);
        for demand in &demands {
            assert_eq!(demand.quantity, 25);
        }
    }

    #[test]
    fn generate_demand_requests_zero_global_cap_means_no_limit() {
        let (mut state, power_buffers) = setup_demand_generation_test(100, 0);
        let (reg, ids) = registry_with_cap(0);

        state.generate_demand_requests(segment_id(), 0, &power_buffers, &reg, &ids);

        state.drone_queues.swap_buffers();
        let demands: Vec<_> = state.drone_queues.drain_pending_demand_requests().collect();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0].quantity, 100);
    }
}
