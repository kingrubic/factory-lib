//! Drone network for coordinating logistics between stations.
//!
//! A drone network groups stations that can exchange items via drones.
//! Matching is distance-based: closest supplier/demander is preferred.
//!
//! The network owns an authoritative SupplierCache that is updated from segment
//! capacity broadcasts at the sync barrier. This enables parallel execution:
//! segments can run independently while the network processes requests using
//! its (slightly stale) cached view of capacities.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::drone::cache::SupplierCache;
use crate::drone::config::TransportCostConfig;
use crate::drone::flight::{FlightArrays, FlightCleanupDisposition, FlightRequest};
use crate::drone::messages::{
    CapacityUpdate, CargoDelivery, CargoPickup, DemandExpired, DemandRequest, DispatchFailure,
    DispatchNotification, DroneReturn, FlightDirection, FlightDisposition, FlightInfo,
};
use crate::drone::transport::TransportDistance;
use crate::power::node_graph::bump_generation_on_allocate;
use crate::utils::DenseMap;
use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, RequestId, SegmentId, StationRef, StationSlotId,
    Ticks, TransportCostConfigId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Slot-reusing allocator backing `DroneNetworkId` with `DenseMap::allocate`
/// (post-#83 Part B).
///
/// Mirrors `PowerNetAlloc` / `FluidNetAlloc`. No `remove_drone_network`
/// API exists today, so the free list stays empty in practice — the
/// scaffolding is here for symmetry and for when a future remove path
/// lands. Also owns the bump on `Universe::drone_network_generations`
/// (umbrella #72).
///
/// Callers pass the constructed `DroneNetwork` (with a placeholder id);
/// the allocator takes ownership, asks `DenseMap::allocate` for a slot,
/// and re-stamps the network's id to the slot id via `set_id`.
pub struct DroneNetAlloc<'a> {
    pub networks: &'a mut DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>,
    pub generations: &'a mut Vec<u16>,
}

impl<'a> DroneNetAlloc<'a> {
    pub fn new(
        networks: &'a mut DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>,
        generations: &'a mut Vec<u16>,
    ) -> Self {
        Self {
            networks,
            generations,
        }
    }

    /// Allocates a new `DroneNetworkId` slot and installs the given
    /// network at that id (restamping its internal id). Bumps the
    /// generation sidecar on slot reuse. Returns the allocated id.
    pub fn allocate(&mut self, mut network: DroneNetwork) -> DroneNetworkId {
        let placeholder = Arc::new(Mutex::new(DroneNetwork::new(
            DroneNetworkId(0),
            network.transport_cost_config_id,
        )));
        let id = self.networks.allocate(placeholder);
        network.set_id(id);
        *self
            .networks
            .get_mut(id)
            .expect("slot just allocated")
            .lock()
            .expect("drone network lock poisoned") = network;
        bump_generation_on_allocate(self.generations, id.idx());
        debug_assert_eq!(
            self.generations.len(),
            self.networks.capacity(),
            "drone_network_generations sidecar desynced from drone_networks after DroneNetAlloc::allocate",
        );
        id
    }
}

/// Batch of cargo pickups to route to supplier segments.
pub type CargoPickupBatch = Vec<(SegmentId, CargoPickup)>;

/// Batch of cargo deliveries to route to destination segments.
pub type CargoDeliveryBatch = Vec<(SegmentId, CargoDelivery)>;

/// Batch of drone returns to route to owner segments.
pub type DroneReturnBatch = Vec<(SegmentId, DroneReturn)>;

/// Batch of dispatch notifications to route to dispatcher segments.
pub type DispatchNotificationBatch = Vec<(SegmentId, DispatchNotification)>;

/// Batch of demand-expiration notifications to route to demander segments.
pub type DemandExpiredBatch = Vec<(SegmentId, DemandExpired)>;

/// Phase 1.6 batch of [`FlightInfo`] payloads emitted alongside the
/// legacy 4-kind dispatch/pickup/cargo/return tuples. One entry per
/// scheduled flight — broadcast to every client whose
/// `assigned_worlds` covers either `flight.src.world` or
/// `flight.dst.world` (no per-target-segment routing).
pub type FlightInfoBatch = Vec<crate::drone::messages::FlightInfo>;

/// A network of logistics stations that can exchange items via drones.
///
/// Networks are independent - stations can only send drones to other stations
/// in the same network. Each network tracks its own current tick for scheduling.
///
/// The network maintains an authoritative supplier cache for matching demand
/// requests to the closest suitable suppliers, and owns its own FlightArrays
/// for tracking in-flight drones (enabling parallel network processing).
///
/// Transport costs are determined by a [`TransportCostConfig`] referenced by
/// `transport_cost_config_id` from the Universe's `TransportCostConfigRegistry`.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DroneNetwork {
    /// Network identifier.
    id: DroneNetworkId,
    /// Current simulation tick.
    current_tick: Ticks,
    /// Authoritative supplier cache for this network.
    /// Updated at sync barrier from segment capacity broadcasts.
    supplier_cache: SupplierCache,
    /// Network-local flight tracking (SoA storage for in-flight drones).
    flight_arrays: FlightArrays,
    /// Pending demand requests awaiting scheduling.
    /// Key: RequestId allows multiple concurrent requests per (demander, slot).
    ///
    /// **BTreeMap** for deterministic iteration. The schedule_*_trips paths
    /// already explicitly sort candidate keys, but using a sorted map makes
    /// future iteration sites safe by default — important for lockstep
    /// multiplayer.
    pending_demands: BTreeMap<RequestId, DemandRequest>,
    /// Dispatched demands awaiting confirmation or failure.
    /// Tracks demands that were dispatched but not yet confirmed delivered.
    /// On dispatch failure, moved back to pending_demands for re-scheduling.
    pending_dispatches: BTreeMap<RequestId, DemandRequest>,
    /// Transport cost config ID for this network (references registry in Universe).
    transport_cost_config_id: TransportCostConfigId,
}

impl DroneNetwork {
    /// Creates a new drone network with the given ID and transport cost config.
    pub fn new(id: DroneNetworkId, transport_cost_config_id: TransportCostConfigId) -> Self {
        Self {
            id,
            current_tick: 0,
            supplier_cache: SupplierCache::new(),
            flight_arrays: FlightArrays::new(),
            pending_demands: BTreeMap::new(),
            pending_dispatches: BTreeMap::new(),
            transport_cost_config_id,
        }
    }

    // `flight_arrays` / `flight_arrays_mut` accessors removed in Phase
    // 1.5G. The scheduler-internal `FlightArrays` is now reachable
    // only through `&mut self.flight_arrays` inside `DroneNetwork`'s
    // own impls — no external read paths. Maintains the §7 opacity
    // contract: client-mode universes carry the SoA in their
    // snapshot for resync continuity, but reading it would surface
    // post-snapshot scheduler drift.

    /// Returns the network ID.
    pub fn id(&self) -> DroneNetworkId {
        self.id
    }

    /// Overwrites the network's id. Only valid inside the `DroneNetAlloc`
    /// allocator: a drone network is constructed with a placeholder id,
    /// then `DenseMap::allocate` decides the actual slot, and this
    /// setter re-stamps the id to match. Do not call from elsewhere.
    pub(crate) fn set_id(&mut self, id: DroneNetworkId) {
        self.id = id;
    }

    /// Returns the current tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Advances the network tick.
    pub fn advance_tick(&mut self) {
        self.current_tick = self.current_tick.wrapping_add(1);
    }

    /// Sets the current tick (for synchronization with Universe).
    pub fn set_tick(&mut self, tick: Ticks) {
        self.current_tick = tick;
    }

    /// Returns the transport cost config ID for this network.
    pub fn transport_cost_config_id(&self) -> TransportCostConfigId {
        self.transport_cost_config_id
    }

    /// Sets the transport cost config ID for this network.
    pub fn set_transport_cost_config_id(&mut self, id: TransportCostConfigId) {
        self.transport_cost_config_id = id;
    }

    // `supplier_cache` accessor removed in Phase 1.5G alongside
    // `flight_arrays` (see comment above). The cache stays internal
    // to scheduler paths inside this impl block; downstream code has
    // no read access.

    /// Ingests capacity updates from segment broadcasts.
    ///
    /// Called at the sync barrier to update the network's authoritative cache
    /// with the latest supplier capacities from all segments.
    pub fn ingest_capacity_updates(&mut self, updates: &[CapacityUpdate]) {
        self.supplier_cache
            .apply_updates(updates, self.current_tick);
    }

    /// Invalidates stale cache entries older than the specified TTL.
    pub fn invalidate_stale_cache(&mut self, ttl: Ticks) {
        self.supplier_cache.invalidate_stale(self.current_tick, ttl);
    }

    // =========================================================================
    // Demand-based scheduling
    // =========================================================================

    /// Cleans up every reference this network holds to `removed` — the
    /// station has been tombstoned at the segment layer and the network
    /// must purge its scheduler state to match.
    ///
    /// Contract:
    ///
    /// * Drones owned by `removed` are removed (cargo lost) — the
    ///   flight slot is freed and no `DroneReturn` fires (the owner
    ///   is gone).
    /// * Drones with `from`/`to` pointing at `removed` (mid-Outbound)
    ///   are converted to `Returning`; the drone goes home empty.
    /// * Drones already returning are unaffected — `from`/`to` are
    ///   post-delivery vestigial; the drone goes to `owner`.
    ///
    /// Drops:
    /// * `pending_demands` entries where the demander matches.
    /// * `pending_dispatches` entries where the demander matches *or*
    ///   where the corresponding flight was killed/converted by
    ///   `FlightArrays::cleanup_for_removed_station`.
    /// * `supplier_cache` entries where the supplier matches.
    ///
    /// Returns `(SegmentId, DemandExpired)` entries that the orchestrator
    /// pushes onto `NetworkOutputs.demand_expirations` so both the
    /// server's local `sync_drone_queues` and each subscribed client
    /// receive them. The demander's `drain_incoming_demand_expirations`
    /// then clears the `pending_request` entry and releases the slot's
    /// `reserved_incoming` reservation — the same code path used for
    /// the scheduler's age-based expiries, just with cleanup as the
    /// trigger source.
    ///
    /// Narrow-routing matrix (per `docs/claude/drone-subsystem.md` §6):
    ///
    /// | Case | DemandExpired routed to |
    /// |---|---|
    /// | Pre-dispatch demand, demander==removed | (none — the segment-mutation pipeline already cleared the demander's `pending_requests` synchronously via `apply_removal`) |
    /// | Owner-removed Outbound flight | demander.segment (cargo will not arrive; reservation must release) |
    /// | Owner-removed Returning flight | (none — cargo already delivered, reservation already cleared) |
    /// | Outbound flight converted (from/to removed) | demander.segment (cargo will not arrive; reservation must release) |
    ///
    /// `current_tick` is used to compute the new `arrival_tick` for
    /// converted flights (one full one-way travel back to the owner —
    /// same calculation `advance_flights` uses for normal return-leg
    /// transitions).
    pub fn cleanup_for_removed_station(
        &mut self,
        removed: StationRef,
        current_tick: Ticks,
        drone_apply_delay: Ticks,
    ) -> Vec<(SegmentId, DemandExpired)> {
        let mut demand_expirations: Vec<(SegmentId, DemandExpired)> = Vec::new();

        // 1. Drop pending demands the removed station originated. No
        //    DemandExpired emission — the segment-mutation pipeline
        //    has already cleared the demander's `pending_requests`
        //    synchronously (`apply_removal` retains by station_id),
        //    and no wire events for these requests can be in flight
        //    (no DispatchNotification has been emitted yet — the
        //    scheduler runs after this cleanup).
        self.pending_demands
            .retain(|_, demand| demand.demander != removed);

        // 2. Walk in-flight drones, kill or convert per the contract,
        //    and emit DemandExpired for the dispositions whose
        //    demander reservations are still live. The flight layer
        //    has already chosen kill-vs-convert; we only consume the
        //    disposition here.
        let flight_cleanup = self
            .flight_arrays
            .cleanup_for_removed_station(removed, current_tick);
        // Phase 1.6: stamp apply_at_tick offset by drone_apply_delay
        // so the universe-level apply queue drains the cancellation
        // on a future segment pre-phase rather than the same tick
        // the cleanup ran on.
        let apply_tick = current_tick.wrapping_add(drone_apply_delay);

        for entry in &flight_cleanup {
            self.pending_dispatches.remove(&entry.request_id);
            match entry.disposition {
                FlightCleanupDisposition::OwnerKilledOutbound
                | FlightCleanupDisposition::Converted => {
                    let (disposition, new_return_tick) = match entry.disposition {
                        FlightCleanupDisposition::OwnerKilledOutbound => {
                            (FlightDisposition::OwnerKilledOutbound, None)
                        }
                        FlightCleanupDisposition::Converted => {
                            (FlightDisposition::Converted, Some(entry.new_return_tick))
                        }
                        FlightCleanupDisposition::OwnerKilledReturning => unreachable!(),
                    };
                    demand_expirations.push((
                        entry.demander_segment,
                        DemandExpired {
                            request_id: entry.request_id,
                            network_id: entry.network_id,
                            flight_id: entry.flight_id,
                            disposition,
                            apply_at_tick: apply_tick,
                            new_return_tick,
                        },
                    ));
                }
                // Cargo already delivered before owner removal; the
                // demander's pending entry was cleared by the prior
                // tick's drain_incoming_cargo. No reservation to
                // release. Phase 1.6 will broaden this to emit
                // DemandExpired with `OwnerKilledReturning` so
                // destination-only clients can sweep their queued
                // Return event — see docs/claude/drone-subsystem.md
                // §"Phase 1.6 (Path B)" disposition matrix.
                FlightCleanupDisposition::OwnerKilledReturning => {}
            }
        }

        // 3. Defensive sweep: any pending_dispatches with the removed
        //    station as demander that the flight walk somehow missed.
        //    Every dispatched request has a flight, and the flight
        //    walk handles all matching flights — so this should never
        //    remove anything. A debug assertion catches the assumption
        //    breaking; in release we still scrub to keep the network
        //    consistent.
        let dispatches_before = self.pending_dispatches.len();
        self.pending_dispatches
            .retain(|_, demand| demand.demander != removed);
        debug_assert_eq!(
            dispatches_before,
            self.pending_dispatches.len(),
            "cleanup_for_removed_station: post-flight pending_dispatches sweep \
             removed entries the flight walk missed for {removed:?} — flight \
             tracking and pending_dispatches have diverged"
        );

        // 4. Drop supplier-cache entries pointing at the removed
        //    station so future scheduling cycles can't match new
        //    demands to it.
        self.supplier_cache.drop_supplier_entries(removed);

        demand_expirations
    }

    /// Ingests demand requests from segments.
    ///
    /// Each request is keyed by its unique `RequestId`, allowing multiple
    /// concurrent requests per (demander, slot) pair.
    pub fn ingest_demand_requests(&mut self, requests: &[DemandRequest]) {
        for request in requests {
            if request.network_id != self.id {
                continue; // Ignore requests for other networks
            }
            self.pending_demands.insert(request.request_id, *request);
        }
    }

    /// Returns the number of pending demand requests.
    pub fn pending_demand_count(&self) -> usize {
        self.pending_demands.len()
    }

    /// Drops demands that have aged past `expiry_ticks` without being scheduled
    /// and returns one `DemandExpired` notification per dropped entry, bucketed
    /// by the originating segment for routing back to the demander.
    ///
    /// Only `pending_demands` entries are considered — once a demand has been
    /// dispatched (moved to `pending_dispatches`) a flight is in progress and
    /// will deliver cargo, so the demander must keep its reservation alive.
    ///
    /// Run after `schedule_trips` so the latest scheduling pass has had a
    /// chance to consume the demand. The threshold should be strictly less
    /// than the segment-side `DEMAND_REQUEST_TIMEOUT` so this network-driven
    /// path is the primary cancellation mechanism.
    pub fn expire_old_demands(
        &mut self,
        expiry_ticks: Ticks,
        drone_apply_delay: Ticks,
    ) -> DemandExpiredBatch {
        let mut expired = DemandExpiredBatch::new();
        let current = self.current_tick;
        let net = self.id;
        // Phase 1.6: apply_at_tick is the universe tick at which the
        // server-local apply queue (and the equivalent client-side
        // ingest) should fire the cancellation. Offset by
        // drone_apply_delay so the queue drain lands on a future
        // pre-phase rather than the same tick that scheduled this
        // expiry.
        let apply_tick = current.wrapping_add(drone_apply_delay);
        self.pending_demands.retain(|&request_id, request| {
            if current.wrapping_sub(request.tick) > expiry_ticks {
                expired.push((
                    request.demander.segment,
                    DemandExpired {
                        request_id,
                        network_id: net,
                        flight_id: FlightId::NONE,
                        disposition: FlightDisposition::AgedOut,
                        apply_at_tick: apply_tick,
                        new_return_tick: None,
                    },
                ));
                false
            } else {
                true
            }
        });
        expired
    }

    /// Schedules trips for pending demands using PULL-first, PUSH-fallback strategy.
    ///
    /// The `cost_config` is looked up from the Universe's `TransportCostConfigRegistry`
    /// using this network's `transport_cost_config_id`.
    ///
    /// Returns dispatch notifications and pickups:
    /// - dispatches: routed to the dispatcher's segment (demander for PULL, supplier for PUSH)
    /// - pickups: routed to the supplier's segment to decrement inventory
    ///
    /// Two-phase scheduling:
    /// 1. PULL phase: Demands where demander has available drones dispatch from demander
    /// 2. PUSH phase: Remaining demands try to find push-enabled suppliers with drones
    pub fn schedule_trips(
        &mut self,
        cost_config: &TransportCostConfig,
        drone_apply_delay: Ticks,
    ) -> (DispatchNotificationBatch, CargoPickupBatch, FlightInfoBatch) {
        let mut dispatches = Vec::new();
        let mut pickups = Vec::new();
        let mut flights = Vec::new();

        // Phase 1: PULL - demanders with available drones
        let (pull_dispatches, pull_pickups, pull_flights) =
            self.schedule_pull_trips(cost_config, drone_apply_delay);
        dispatches.extend(pull_dispatches);
        pickups.extend(pull_pickups);
        flights.extend(pull_flights);

        // Phase 2: PUSH - suppliers with drones for remaining demands
        let (push_dispatches, push_pickups, push_flights) =
            self.schedule_push_trips(cost_config, drone_apply_delay);
        dispatches.extend(push_dispatches);
        pickups.extend(push_pickups);
        flights.extend(push_flights);

        (dispatches, pickups, flights)
    }

    /// Phase 1: Schedule PULL trips for demanders that have available drones.
    ///
    /// Considers both Local and Global transport modes. Local is preferred for
    /// same-global-position trips (lower energy cost). Global is required for cross-global-position
    /// trips or when no local drone is available.
    fn schedule_pull_trips(
        &mut self,
        cost_config: &TransportCostConfig,
        drone_apply_delay: Ticks,
    ) -> (DispatchNotificationBatch, CargoPickupBatch, FlightInfoBatch) {
        let mut dispatches = Vec::new();
        let mut pickups = Vec::new();
        let mut flights = Vec::new();
        let mut fulfilled_keys = Vec::new();

        // Collect candidate keys and sort by RequestId for deterministic processing order.
        // This is important because supplier_cache.decrement_capacity mutates state between
        // iterations, so processing order affects which demand matches which supplier.
        let mut candidates: Vec<_> = self
            .pending_demands
            .iter()
            .filter(|(_, r)| r.has_available_local_drone || r.has_available_global_drone)
            .map(|(key, _)| *key)
            .collect();
        candidates.sort_unstable();

        for key in candidates {
            let request = self.pending_demands[&key];

            let supplier_match = self.supplier_cache.find_supplier_any_global_position(
                request.item_type,
                request.quantity.min(request.min_batch),
                request.demander_coords,
            );

            let Some((supplier_id, supplier_slot, &capacity)) = supplier_match else {
                continue;
            };

            let distance =
                TransportDistance::between(&request.demander_coords, &capacity.coordinates);

            let Some(transport_mode) = cost_config.determine_transport_mode(
                distance,
                request.has_available_local_drone,
                request.has_available_global_drone,
                request.available_energy,
            ) else {
                continue;
            };

            // PULL: demander dispatches and owns the drone
            if let Some(request_id) = Self::fulfill_demand(
                &mut self.flight_arrays,
                &mut self.supplier_cache,
                self.id,
                self.current_tick,
                drone_apply_delay,
                &request,
                supplier_id,
                supplier_slot,
                &capacity,
                distance,
                transport_mode,
                cost_config,
                request.demander,
                &mut dispatches,
                &mut pickups,
                &mut flights,
            ) {
                fulfilled_keys.push(request_id);
            }
        }

        Self::move_fulfilled(
            &mut self.pending_demands,
            &mut self.pending_dispatches,
            fulfilled_keys,
        );
        (dispatches, pickups, flights)
    }

    /// Phase 2: Schedule PUSH trips for demands without demander drones.
    ///
    /// Find push-enabled suppliers that have available drones and sufficient energy.
    /// Same-global-position suppliers are preferred.
    fn schedule_push_trips(
        &mut self,
        cost_config: &TransportCostConfig,
        drone_apply_delay: Ticks,
    ) -> (DispatchNotificationBatch, CargoPickupBatch, FlightInfoBatch) {
        let mut dispatches = Vec::new();
        let mut pickups = Vec::new();
        let mut flights = Vec::new();
        let mut fulfilled_keys = Vec::new();

        let min_energy_needed = |distance: TransportDistance| -> CompactEnergy {
            cost_config
                .cost_for_distance(distance)
                .round_trip()
                .energy_cost
        };

        // Collect candidate keys and sort by RequestId for deterministic processing order.
        let mut candidates: Vec<_> = self
            .pending_demands
            .iter()
            .filter(|(_, r)| !r.has_available_local_drone && !r.has_available_global_drone)
            .map(|(key, _)| *key)
            .collect();
        candidates.sort_unstable();

        for key in candidates {
            let request = self.pending_demands[&key];

            let push_suppliers = self.supplier_cache.find_push_suppliers_any_global_position(
                request.item_type,
                request.quantity.min(request.min_batch),
                request.demander_coords,
                min_energy_needed,
            );

            for (supplier_id, supplier_slot, capacity, _distance) in push_suppliers {
                let distance =
                    TransportDistance::between(&capacity.coordinates, &request.demander_coords);

                let Some(transport_mode) = cost_config.determine_transport_mode(
                    distance,
                    capacity.available_local_drones > 0,
                    capacity.available_global_drones > 0,
                    capacity.available_energy,
                ) else {
                    continue;
                };

                // PUSH: supplier dispatches and owns the drone
                if let Some(request_id) = Self::fulfill_demand(
                    &mut self.flight_arrays,
                    &mut self.supplier_cache,
                    self.id,
                    self.current_tick,
                    drone_apply_delay,
                    &request,
                    supplier_id,
                    supplier_slot,
                    &capacity,
                    distance,
                    transport_mode,
                    cost_config,
                    supplier_id,
                    &mut dispatches,
                    &mut pickups,
                    &mut flights,
                ) {
                    fulfilled_keys.push(request_id);
                    break;
                }
            }
        }

        Self::move_fulfilled(
            &mut self.pending_demands,
            &mut self.pending_dispatches,
            fulfilled_keys,
        );
        (dispatches, pickups, flights)
    }

    /// Creates a flight, dispatch notification, pickup, and Phase 1.6
    /// `FlightInfo` for a matched demand-supplier pair.
    ///
    /// Returns `Some(request_id)` if the demand was fulfilled, `None` if quantity was
    /// insufficient to meet the min_batch threshold.
    ///
    /// Takes individual fields instead of `&mut self` to allow callers to hold
    /// an immutable borrow on `self.pending_demands` while mutating other fields.
    #[allow(clippy::too_many_arguments)]
    fn fulfill_demand(
        flight_arrays: &mut FlightArrays,
        supplier_cache: &mut SupplierCache,
        network_id: DroneNetworkId,
        current_tick: Ticks,
        drone_apply_delay: Ticks,
        request: &DemandRequest,
        supplier_id: StationRef,
        supplier_slot: StationSlotId,
        capacity: &crate::drone::cache::CachedCapacity,
        distance: TransportDistance,
        transport_mode: factory_types::TransportMode,
        cost_config: &TransportCostConfig,
        dispatcher_and_owner: StationRef,
        dispatches: &mut DispatchNotificationBatch,
        pickups: &mut CargoPickupBatch,
        flights: &mut FlightInfoBatch,
    ) -> Option<RequestId> {
        let trip_cost = cost_config.cost_for_distance(distance).round_trip();
        let energy_cost = trip_cost.energy_cost;
        let travel_ticks = trip_cost.travel_ticks / 2;
        let arrival_tick = current_tick.wrapping_add(travel_ticks);

        let mut quantity = request.quantity.min(capacity.available);
        if cost_config.max_drone_capacity > 0 {
            quantity = quantity.min(cost_config.max_drone_capacity);
        }
        if quantity < request.min_batch {
            return None;
        }

        let flight_id = flight_arrays.start_flight(FlightRequest {
            request_id: request.request_id,
            owner_station: dispatcher_and_owner,
            from_station: supplier_id,
            to_station: request.demander,
            item_type: request.item_type,
            quantity,
            source_slot: supplier_slot,
            dest_slot: request.demander_slot,
            arrival_tick,
            travel_ticks,
            network_id,
            transport_mode,
        });

        dispatches.push((
            dispatcher_and_owner.segment,
            DispatchNotification {
                request_id: request.request_id,
                dispatcher: dispatcher_and_owner,
                energy_cost,
                supplier: supplier_id,
                supplier_slot,
                demander: request.demander,
                demander_slot: request.demander_slot,
                item_type: request.item_type,
                quantity,
                arrival_tick,
                flight_id,
                drone_owner: dispatcher_and_owner,
                transport_mode,
            },
        ));

        pickups.push((
            supplier_id.segment,
            CargoPickup {
                request_id: request.request_id,
                supplier: supplier_id,
                slot_id: supplier_slot,
                item_type: request.item_type,
                quantity,
            },
        ));

        // Phase 1.6 — broadcast-per-flight payload. `dispatch_tick`
        // is offset by `drone_apply_delay` so the per-segment apply
        // queue fires once the wire payload (or the server's local
        // sync_drone_queues equivalent) has had time to enqueue the
        // event. `dst_arrival_tick` and `return_tick` ride that same
        // offset; the legacy `arrival_tick` above stays anchored to
        // `current_tick` so the server's `flight_arrays` continues
        // to advance the legacy CargoDelivery / DroneReturn emission
        // schedule unchanged during the migration window.
        let dispatch_tick = current_tick.wrapping_add(drone_apply_delay);
        let dst_arrival_tick = dispatch_tick.wrapping_add(travel_ticks);
        let return_tick = dispatch_tick.wrapping_add(travel_ticks.wrapping_mul(2));
        let direction = if dispatcher_and_owner == supplier_id {
            FlightDirection::Push
        } else {
            FlightDirection::Pull
        };
        let (src_ref, dst_ref, src_pos, dst_pos, fi_src_slot, fi_dst_slot) = match direction {
            FlightDirection::Push => (
                supplier_id,
                request.demander,
                capacity.coordinates,
                request.demander_coords,
                supplier_slot,
                request.demander_slot,
            ),
            FlightDirection::Pull => (
                request.demander,
                supplier_id,
                request.demander_coords,
                capacity.coordinates,
                request.demander_slot,
                supplier_slot,
            ),
        };
        flights.push(FlightInfo {
            flight_id,
            request_id: request.request_id,
            network_id,
            src: src_ref,
            dst: dst_ref,
            direction,
            transport_mode,
            item_type: request.item_type,
            quantity,
            src_slot: fi_src_slot,
            dst_slot: fi_dst_slot,
            src_pos,
            dst_pos,
            energy_cost,
            dispatch_tick,
            dst_arrival_tick,
            return_tick,
        });

        supplier_cache.decrement_capacity(request.item_type, supplier_id, supplier_slot, quantity);

        Some(request.request_id)
    }

    /// Moves fulfilled demands from pending to dispatched for failure tracking.
    fn move_fulfilled(
        pending_demands: &mut BTreeMap<RequestId, DemandRequest>,
        pending_dispatches: &mut BTreeMap<RequestId, DemandRequest>,
        fulfilled_keys: Vec<RequestId>,
    ) {
        for request_id in fulfilled_keys {
            if let Some(demand) = pending_demands.remove(&request_id) {
                pending_dispatches.insert(request_id, demand);
            }
        }
    }

    /// Handles dispatch failures by re-scheduling failed demands.
    ///
    /// When a segment cannot execute a dispatch (no drone or insufficient energy),
    /// it sends a DispatchFailure back to the network. This method moves the
    /// original demand back to pending_demands for the next scheduling cycle.
    ///
    /// The re-queued demand's `tick` is reset to the current network tick so
    /// `expire_old_demands` gives this fresh scheduling attempt a full
    /// `NETWORK_DEMAND_EXPIRY_TICKS` window. The segment-side
    /// `DEMAND_REQUEST_TIMEOUT` safety net still bounds total request
    /// lifetime (`pending_requests` retain in `mod.rs`).
    pub fn handle_dispatch_failures(&mut self, failures: &[DispatchFailure]) {
        for failure in failures {
            if let Some(mut demand) = self.pending_dispatches.remove(&failure.request_id) {
                demand.tick = self.current_tick;
                self.pending_demands.insert(demand.request_id, demand);
            }
        }
    }

    /// Advances in-flight drones and processes arrivals.
    ///
    /// Returns cargo deliveries and drone returns to route to destination segments.
    pub fn advance_flights(
        &mut self,
        current_tick: Ticks,
    ) -> (CargoDeliveryBatch, DroneReturnBatch) {
        use crate::drone::flight::DroneFlightState;

        let mut cargo_deliveries = Vec::new();
        let mut drone_returns = Vec::new();

        // Process outbound arrivals (drones reaching destination)
        let arrived = self.flight_arrays.process_outbound_arrivals(current_tick);
        for flight_id in arrived {
            // All fields must exist — set atomically by start_flight().
            let data = self
                .flight_arrays
                .outbound_arrival_data(flight_id)
                .expect("active flight missing fields after outbound arrival");

            self.pending_dispatches.remove(&data.request_id);

            cargo_deliveries.push((
                data.dest_station.segment,
                CargoDelivery {
                    request_id: data.request_id,
                    dest_station: data.dest_station,
                    dest_slot: data.dest_slot,
                    item_type: data.item_type,
                    quantity: data.quantity,
                },
            ));
            let return_arrival = current_tick.wrapping_add(data.travel_ticks);

            // Transition flight to returning state
            self.flight_arrays
                .set_state(flight_id, DroneFlightState::Returning);
            self.flight_arrays
                .set_arrival_tick(flight_id, return_arrival);
        }

        // Process return arrivals (drones returning to owner)
        let completed = self.flight_arrays.process_return_arrivals(current_tick);
        for flight in completed {
            // Create drone return notification for owner segment
            drone_returns.push((
                flight.owner_station.segment,
                DroneReturn {
                    request_id: flight.request_id,
                    owner_station: flight.owner_station,
                    transport_mode: flight.transport_mode,
                },
            ));

            // Complete the flight (free the slot)
            self.flight_arrays.complete_flight(flight.flight_id);
        }

        (cargo_deliveries, drone_returns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drone::messages::{CapacityUpdate, DispatchFailureReason};
    use factory_types::{
        GlobalPosition, ItemType, RequestId, StationId, StationRef, TransportMode,
    };

    fn test_cost_config() -> TransportCostConfig {
        TransportCostConfig::default_config()
    }

    /// Creates a CapacityUpdate for testing with default push-related fields.
    fn make_capacity_update(
        supplier: StationRef,
        slot_id: StationSlotId,
        item_type: ItemType,
        available: u16,
        coordinates: GlobalPosition,
        tick: Ticks,
    ) -> CapacityUpdate {
        CapacityUpdate {
            supplier,
            slot_id,
            item_type,
            available,
            coordinates,
            network_id: DroneNetworkId(0),
            tick,
            push_enabled: false,
            available_local_drones: 2,
            available_global_drones: 0,
            available_energy: 1000,
        }
    }

    /// Returns a `DemandRequest` with sensible defaults for testing.
    fn base_demand_request() -> DemandRequest {
        DemandRequest {
            request_id: RequestId::new(0, 0, 0),
            network_id: DroneNetworkId(0),
            demander: StationRef {
                segment: factory_types::SegmentId::new(0, 0),
                local: StationId::new(0),
            },
            demander_slot: StationSlotId(0),
            demander_coords: GlobalPosition::at_origin(0, 0),
            item_type: 0,
            quantity: 0,
            min_batch: 1,
            tick: 0,
            has_available_local_drone: false,
            has_available_global_drone: false,
            available_energy: 0,
        }
    }

    #[test]
    fn schedule_trips_pull_mode_demander_dispatches() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        // Set up a supplier with items at distance 10 from demander
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(1),
        };

        let updates = vec![make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )];
        network.ingest_capacity_updates(&updates);

        // Create a demand request from a demander WITH drones (PULL mode)
        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };

        let demand = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 10,
            has_available_local_drone: true, // PULL mode
            available_energy: 10000,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);

        assert_eq!(network.pending_demand_count(), 1);

        // Schedule trips
        let (dispatches, pickups, _) = network.schedule_trips(&cost_config, 1);

        // In PULL mode, demander should be the dispatcher
        assert_eq!(dispatches.len(), 1);
        let (segment_id, dispatch) = &dispatches[0];
        assert_eq!(segment_id.index, 0); // Demander's segment
        assert_eq!(dispatch.dispatcher, demander); // Demander dispatches
        assert_eq!(dispatch.supplier, supplier);
        assert_eq!(dispatch.demander, demander);
        assert_eq!(dispatch.drone_owner, demander); // Drone returns to demander

        // Verify pickup was generated for supplier
        assert_eq!(pickups.len(), 1);
        assert_eq!(pickups[0].1.supplier, supplier);

        // Pending demands should be cleared after scheduling
        assert_eq!(network.pending_demand_count(), 0);

        // Flight should be created
        assert_eq!(network.flight_arrays.active_count(), 1);
    }

    #[test]
    fn schedule_trips_push_mode_supplier_dispatches() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        // Set up a push-enabled supplier with drones and energy
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };

        let mut capacity_update = make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        );
        capacity_update.push_enabled = true;
        capacity_update.available_local_drones = 5;
        capacity_update.available_energy = 10000;

        network.ingest_capacity_updates(&[capacity_update]);

        // Create a demand request from a demander WITHOUT drones (PUSH mode)
        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };

        let demand = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 10,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);

        // Schedule trips - PULL phase will skip (no drone), PUSH phase should match
        let (dispatches, pickups, _) = network.schedule_trips(&cost_config, 1);

        // In PUSH mode, supplier should be the dispatcher
        assert_eq!(dispatches.len(), 1);
        let (segment_id, dispatch) = &dispatches[0];
        assert_eq!(segment_id.index, 1); // Supplier's segment
        assert_eq!(dispatch.dispatcher, supplier); // Supplier dispatches
        assert_eq!(dispatch.supplier, supplier);
        assert_eq!(dispatch.demander, demander);
        assert_eq!(dispatch.drone_owner, supplier); // Drone returns to supplier

        // Verify pickup was generated for supplier
        assert_eq!(pickups.len(), 1);
        assert_eq!(pickups[0].1.supplier, supplier);

        // Pending demands should be cleared
        assert_eq!(network.pending_demand_count(), 0);
    }

    #[test]
    fn schedule_trips_mixed_pull_and_push() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        // Set up a push-enabled supplier with drones
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(2, 0),
            local: StationId::new(0),
        };

        let mut capacity_update = make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100, // Enough for both demands
            GlobalPosition::at_origin(10, 0),
            0,
        );
        capacity_update.push_enabled = true;
        capacity_update.available_local_drones = 5;
        capacity_update.available_energy = 20000;
        network.ingest_capacity_updates(&[capacity_update]);

        // Demander 1: HAS drones (PULL mode)
        let demander1 = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };

        // Demander 2: NO drones (PUSH mode)
        let demander2 = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };

        let demands = vec![
            DemandRequest {
                request_id: RequestId::new(0, 0, 1),
                demander: demander1,
                item_type: 42,
                quantity: 10,
                has_available_local_drone: true, // PULL
                available_energy: 10000,
                ..base_demand_request()
            },
            DemandRequest {
                request_id: RequestId::new(0, 0, 2),
                demander: demander2,
                demander_coords: GlobalPosition::at_origin(5, 0),
                item_type: 42,
                quantity: 10,
                ..base_demand_request()
            },
        ];
        network.ingest_demand_requests(&demands);

        assert_eq!(network.pending_demand_count(), 2);

        // Schedule trips
        let (dispatches, pickups, _) = network.schedule_trips(&cost_config, 1);

        // Should have 2 dispatches
        assert_eq!(dispatches.len(), 2);
        assert_eq!(pickups.len(), 2);

        // Find dispatch for demander1 (PULL mode)
        let pull_dispatch = dispatches.iter().find(|(_, d)| d.demander == demander1);
        assert!(
            pull_dispatch.is_some(),
            "Should have dispatch for demander1"
        );
        let (_, pull_d) = pull_dispatch.unwrap();
        assert_eq!(pull_d.dispatcher, demander1); // Demander dispatches in PULL
        assert_eq!(pull_d.drone_owner, demander1);

        // Find dispatch for demander2 (PUSH mode)
        let push_dispatch = dispatches.iter().find(|(_, d)| d.demander == demander2);
        assert!(
            push_dispatch.is_some(),
            "Should have dispatch for demander2"
        );
        let (_, push_d) = push_dispatch.unwrap();
        assert_eq!(push_d.dispatcher, supplier); // Supplier dispatches in PUSH
        assert_eq!(push_d.drone_owner, supplier);

        // All demands should be cleared
        assert_eq!(network.pending_demand_count(), 0);
    }

    #[test]
    fn schedule_trips_no_push_without_push_enabled() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        // Set up a supplier WITHOUT push_enabled
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };

        let capacity_update = make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        ); // push_enabled = false by default
        network.ingest_capacity_updates(&[capacity_update]);

        // Create a demand request from a demander WITHOUT drones
        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };

        let demand = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 10,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);

        // Schedule trips - PULL phase skips (no drone), PUSH phase skips (not push_enabled)
        let (dispatches, pickups, _) = network.schedule_trips(&cost_config, 1);

        // No dispatches since PUSH is not enabled on supplier
        assert_eq!(dispatches.len(), 0);
        assert_eq!(pickups.len(), 0);

        // Demand should remain pending
        assert_eq!(network.pending_demand_count(), 1);
    }

    #[test]
    fn schedule_trips_exact_energy_cost() {
        // Custom config: 0 static + 2 energy/distance for local
        let cost_config = TransportCostConfig {
            local_static_energy: 0,
            local_energy_per_distance: 2,
            local_static_ticks: 0,
            local_distance_per_tick: 10,
            global_static_energy: 100,
            global_energy_per_distance: 0,
            global_static_ticks: 10,
            global_distance_per_tick: 0,
            max_drone_capacity: 0,
        };
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        // Set up a supplier at distance 50 from demander
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(1),
        };

        let updates = vec![make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(50, 0), // Distance 50
            0,
        )];
        network.ingest_capacity_updates(&updates);

        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };

        let demand = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 10,
            has_available_local_drone: true,
            available_energy: 10000,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);

        let (dispatches, _, _) = network.schedule_trips(&cost_config, 1);

        assert_eq!(dispatches.len(), 1);
        let (_, dispatch) = &dispatches[0];

        // One-way energy = 0 + ceil(50 * 2) = 100
        // Round-trip energy = 100 * 2 = 200
        assert_eq!(dispatch.energy_cost, 200);
    }

    // =========================================================================
    // Demand Ingestion Tests
    // =========================================================================

    #[test]
    fn ingest_demand_requests_keyed_by_request_id() {
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };

        // First request for (demander, slot 0)
        let demand_v1 = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 5,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand_v1]);
        assert_eq!(network.pending_demand_count(), 1);

        // Second request for same (demander, slot 0) — now both coexist
        let demand_v2 = DemandRequest {
            request_id: RequestId::new(0, 0, 2),
            demander,
            item_type: 42,
            quantity: 20,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand_v2]);

        // Both requests coexist (keyed by RequestId, not station+slot)
        assert_eq!(network.pending_demand_count(), 2);
        assert_eq!(
            network.pending_demands[&RequestId::new(0, 0, 1)].quantity,
            5
        );
        assert_eq!(
            network.pending_demands[&RequestId::new(0, 0, 2)].quantity,
            20
        );
    }

    #[test]
    fn ingest_demand_requests_ignores_wrong_network() {
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        let demand = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            network_id: DroneNetworkId(99), // Wrong network
            item_type: 42,
            quantity: 5,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);

        assert_eq!(network.pending_demand_count(), 0);
    }

    // =========================================================================
    // Dispatch Failure Tests
    // =========================================================================

    #[test]
    fn handle_dispatch_failures_moves_demand_back_to_pending() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        // Set up supplier
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(1),
        };
        network.ingest_capacity_updates(&[make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        // Set up demand with available drone
        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };
        let demand = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 10,
            has_available_local_drone: true,
            available_energy: 10000,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);

        // Schedule - demand gets fulfilled and moved to pending_dispatches
        let (dispatches, _, _) = network.schedule_trips(&cost_config, 1);
        assert_eq!(dispatches.len(), 1);
        assert_eq!(network.pending_demand_count(), 0);

        let request_id = dispatches[0].1.request_id;

        // Simulate dispatch failure
        let failure = DispatchFailure {
            request_id,
            network_id: DroneNetworkId(0),
            reason: crate::drone::messages::DispatchFailureReason::NoDroneAvailable,
        };
        network.handle_dispatch_failures(&[failure]);

        // Demand should be back in pending
        assert_eq!(network.pending_demand_count(), 1);
    }

    // =========================================================================
    // Flight Advancement Tests
    // =========================================================================

    #[test]
    fn advance_flights_outbound_arrival_delivers_cargo_and_transitions() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        // Set up supplier close to demander (distance ~10)
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        network.ingest_capacity_updates(&[make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };
        let demand = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 10,
            has_available_local_drone: true,
            available_energy: 10000,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);
        let (dispatches, _, _) = network.schedule_trips(&cost_config, 1);
        assert_eq!(dispatches.len(), 1);

        let arrival_tick = dispatches[0].1.arrival_tick;

        // Advance to arrival tick → outbound arrival
        let (cargo_deliveries, drone_returns) = network.advance_flights(arrival_tick);

        // Should deliver cargo to demander's segment
        assert_eq!(cargo_deliveries.len(), 1);
        let (seg, delivery) = &cargo_deliveries[0];
        assert_eq!(*seg, demander.segment);
        assert_eq!(delivery.dest_station, demander);
        assert_eq!(delivery.item_type, 42);
        assert_eq!(delivery.quantity, 10);

        // No drone returns yet (drone is now Returning)
        assert_eq!(drone_returns.len(), 0);

        // Flight should still be active (in Returning state)
        assert_eq!(network.flight_arrays.active_count(), 1);
    }

    #[test]
    fn advance_flights_return_arrival_completes_flight() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        let supplier = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        network.ingest_capacity_updates(&[make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };
        let demand = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 10,
            has_available_local_drone: true,
            available_energy: 10000,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);
        let (dispatches, _, _) = network.schedule_trips(&cost_config, 1);
        let arrival_tick = dispatches[0].1.arrival_tick;

        // Step 1: Outbound arrival → transitions to Returning
        let (_, _) = network.advance_flights(arrival_tick);

        // Step 2: Calculate return arrival tick (same travel time)
        let flight_id = dispatches[0].1.flight_id;
        let return_arrival = network
            .flight_arrays
            .arrival_tick(flight_id)
            .expect("flight should have return arrival tick");

        // Step 3: Advance to return arrival
        let (cargo_deliveries, drone_returns) = network.advance_flights(return_arrival);

        // No more cargo
        assert_eq!(cargo_deliveries.len(), 0);

        // Drone should return to its owner (demander in PULL mode)
        assert_eq!(drone_returns.len(), 1);
        let (seg, ret) = &drone_returns[0];
        assert_eq!(*seg, demander.segment);
        assert_eq!(ret.owner_station, demander);
        assert_eq!(ret.transport_mode, TransportMode::Local);

        // Flight should be completed (no longer active)
        assert_eq!(network.flight_arrays.active_count(), 0);
    }

    // =========================================================================
    // Concurrent Demand Tests
    // =========================================================================

    #[test]
    fn concurrent_demands_same_supplier_decrements_cache() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        // Supplier with limited capacity (15 items)
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(5),
        };
        network.ingest_capacity_updates(&[make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            15, // Only 15 available
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        // Two demanders each wanting 10 items
        let demander1 = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        let demander2 = StationRef {
            segment: factory_types::SegmentId::new(2, 0),
            local: StationId::new(0),
        };

        let demands = vec![
            DemandRequest {
                request_id: RequestId::new(0, 0, 1),
                demander: demander1,
                demander_slot: StationSlotId(0),
                item_type: 42,
                quantity: 10,
                has_available_local_drone: true,
                available_energy: 10000,
                ..base_demand_request()
            },
            DemandRequest {
                request_id: RequestId::new(0, 0, 2),
                demander: demander2,
                demander_slot: StationSlotId(0),
                item_type: 42,
                quantity: 10,
                has_available_local_drone: true,
                available_energy: 10000,
                ..base_demand_request()
            },
        ];
        network.ingest_demand_requests(&demands);

        let (dispatches, pickups, _) = network.schedule_trips(&cost_config, 1);

        // First demand should get 10, second should get 5 (remaining capacity)
        assert_eq!(dispatches.len(), 2);
        assert_eq!(pickups.len(), 2);

        let total_quantity: u16 = dispatches.iter().map(|(_, d)| d.quantity).sum();
        assert_eq!(total_quantity, 15); // Should not exceed available supply
    }

    // =========================================================================
    // Parallel Dispatch Tests (multiple sub-requests per slot)
    // =========================================================================

    #[test]
    fn parallel_dispatch_from_multiple_suppliers() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        // Two suppliers, each with 5000 items
        let supplier1 = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        let supplier2 = StationRef {
            segment: factory_types::SegmentId::new(2, 0),
            local: StationId::new(0),
        };

        network.ingest_capacity_updates(&[
            make_capacity_update(
                supplier1,
                StationSlotId(0),
                42,
                5000,
                GlobalPosition::at_origin(10, 0),
                0,
            ),
            make_capacity_update(
                supplier2,
                StationSlotId(0),
                42,
                5000,
                GlobalPosition::at_origin(20, 0),
                0,
            ),
        ]);

        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };

        // 10 sub-requests of 1000 each (simulating what the segment would emit
        // with max_batch_size=1000 and 10,000 demand)
        let demands: Vec<_> = (0..10)
            .map(|i| DemandRequest {
                request_id: RequestId::new(0, 0, i as u32 + 1),
                demander,
                item_type: 42,
                quantity: 1000,
                has_available_local_drone: true,
                available_energy: 100_000,
                ..base_demand_request()
            })
            .collect();

        network.ingest_demand_requests(&demands);
        assert_eq!(network.pending_demand_count(), 10);

        let (dispatches, pickups, _) = network.schedule_trips(&cost_config, 1);

        // All 10 requests should be fulfilled (closest supplier exhausted first)
        assert_eq!(dispatches.len(), 10);
        assert_eq!(pickups.len(), 10);

        let total_quantity: u16 = dispatches.iter().map(|(_, d)| d.quantity).sum();
        assert_eq!(total_quantity, 10_000);

        // Supplier1 (closer) should have served 5 requests, supplier2 the other 5
        let from_supplier1 = dispatches
            .iter()
            .filter(|(_, d)| d.supplier == supplier1)
            .count();
        let from_supplier2 = dispatches
            .iter()
            .filter(|(_, d)| d.supplier == supplier2)
            .count();
        assert_eq!(from_supplier1, 5);
        assert_eq!(from_supplier2, 5);

        // All pending demands should be cleared
        assert_eq!(network.pending_demand_count(), 0);
        assert_eq!(network.flight_arrays.active_count(), 10);
    }

    #[test]
    fn advance_flights_removes_from_pending_dispatches() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        let supplier = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        network.ingest_capacity_updates(&[make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };
        let demand = DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 10,
            has_available_local_drone: true,
            available_energy: 10000,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);
        let (dispatches, _, _) = network.schedule_trips(&cost_config, 1);
        assert_eq!(dispatches.len(), 1);

        // pending_dispatches should have the request
        assert_eq!(network.pending_dispatches.len(), 1);

        // Advance to outbound arrival
        let arrival_tick = dispatches[0].1.arrival_tick;
        let (deliveries, _) = network.advance_flights(arrival_tick);
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].1.request_id, RequestId::new(0, 0, 1));

        // pending_dispatches should now be empty (cleaned up on delivery)
        assert_eq!(network.pending_dispatches.len(), 0);
    }

    /// gh #68: when a demand can't be matched (no supplier capacity in cache)
    /// it must age out of `pending_demands` and surface a `DemandExpired`
    /// notification so the originating segment can release its slot
    /// reservation. Without this, segment-side `pending_requests` entries
    /// hit the `DEMAND_REQUEST_TIMEOUT` safety net unnecessarily.
    #[test]
    fn expire_old_demands_drops_unschedulable_and_notifies_segment() {
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));
        let demander_segment = factory_types::SegmentId::new(7, 0);

        // No supplier ingested → demand cannot be scheduled.
        let request_id = RequestId::new(7, 0, 0);
        let demand = DemandRequest {
            request_id,
            demander: StationRef {
                segment: demander_segment,
                local: StationId::new(0),
            },
            item_type: 42,
            quantity: 10,
            has_available_local_drone: true,
            available_energy: 10000,
            tick: 0,
            ..base_demand_request()
        };
        network.ingest_demand_requests(&[demand]);
        assert_eq!(network.pending_demand_count(), 1);

        // Advance one schedule pass — no supplier, demand stays.
        let cost_config = test_cost_config();
        let _ = network.schedule_trips(&cost_config, 1);
        assert_eq!(network.pending_demand_count(), 1);

        // Below threshold: not expired.
        network.set_tick(50);
        let expired = network.expire_old_demands(100, 1);
        assert!(expired.is_empty());
        assert_eq!(network.pending_demand_count(), 1);

        // Past threshold: expires and routes to demander's segment.
        network.set_tick(150);
        let expired = network.expire_old_demands(100, 1);
        assert_eq!(expired.len(), 1);
        let (segment_id, msg) = &expired[0];
        assert_eq!(*segment_id, demander_segment);
        assert_eq!(msg.request_id, request_id);
        assert_eq!(msg.network_id, DroneNetworkId(0));
        assert_eq!(network.pending_demand_count(), 0);
    }

    /// `pending_dispatches` must NOT be touched by network-side expiry — once
    /// a demand has been moved into `pending_dispatches`, a flight is in
    /// progress and the segment is waiting for `CargoDelivery`, not
    /// `DemandExpired`.
    #[test]
    fn expire_old_demands_does_not_touch_pending_dispatches() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        let supplier = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(1),
        };
        network.ingest_capacity_updates(&[make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };
        network.ingest_demand_requests(&[DemandRequest {
            request_id: RequestId::new(0, 0, 1),
            demander,
            item_type: 42,
            quantity: 10,
            has_available_local_drone: true,
            available_energy: 10000,
            ..base_demand_request()
        }]);

        let _ = network.schedule_trips(&cost_config, 1);
        // Now the demand has been moved to `pending_dispatches`.
        assert_eq!(network.pending_demand_count(), 0);
        assert_eq!(network.pending_dispatches.len(), 1);

        network.set_tick(1000);
        let expired = network.expire_old_demands(100, 1);
        assert!(expired.is_empty());
        assert_eq!(network.pending_dispatches.len(), 1);
    }

    /// A demand that bounces through `DispatchFailure` (re-queue from
    /// `pending_dispatches` back into `pending_demands`) must get its expiry
    /// clock reset on each fresh attempt — otherwise a long stretch in
    /// `pending_dispatches` would leave the demand effectively expired the
    /// instant it lands back in `pending_demands`.
    #[test]
    fn dispatch_failure_requeue_resets_expiry_clock() {
        let cost_config = test_cost_config();
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        let supplier = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(1),
        };
        network.ingest_capacity_updates(&[make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        let demander = StationRef {
            segment: factory_types::SegmentId::new(0, 0),
            local: StationId::new(0),
        };
        let request_id = RequestId::new(0, 0, 1);
        network.ingest_demand_requests(&[DemandRequest {
            request_id,
            demander,
            item_type: 42,
            quantity: 10,
            has_available_local_drone: true,
            available_energy: 10000,
            tick: 0,
            ..base_demand_request()
        }]);

        // Schedule succeeds and moves the demand into `pending_dispatches`.
        let (dispatches, _, _) = network.schedule_trips(&cost_config, 1);
        assert_eq!(dispatches.len(), 1);
        assert_eq!(network.pending_dispatches.len(), 1);

        // Long stretch in `pending_dispatches`, then dispatcher reports
        // failure. Re-queue must stamp the demand with the *current* tick,
        // not the original `tick: 0`.
        network.set_tick(500);
        network.handle_dispatch_failures(&[DispatchFailure {
            request_id,
            network_id: DroneNetworkId(0),
            reason: DispatchFailureReason::NoDroneAvailable,
        }]);
        assert_eq!(network.pending_demand_count(), 1);
        assert_eq!(network.pending_dispatches.len(), 0);

        // Drop the supplier from the cache (zero-capacity update evicts it,
        // see SupplierCache::apply_updates) so the next schedule_trips pass
        // can't immediately re-match the re-queued demand. The demand should
        // then sit in `pending_demands` for the full expiry window measured
        // from the re-queue tick (500), not the original submission (0).
        network.ingest_capacity_updates(&[make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            0,
            GlobalPosition::at_origin(10, 0),
            500,
        )]);
        let _ = network.schedule_trips(&cost_config, 1);
        assert_eq!(network.pending_demand_count(), 1);

        // 99 ticks past re-queue: still alive (would be ancient if we used
        // the original submission tick).
        network.set_tick(599);
        let expired = network.expire_old_demands(100, 1);
        assert!(expired.is_empty(), "demand expired one tick too early");
        assert_eq!(network.pending_demand_count(), 1);

        // 101 ticks past re-queue: now genuinely aged out.
        network.set_tick(601);
        let expired = network.expire_old_demands(100, 1);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].1.request_id, request_id);
        assert_eq!(network.pending_demand_count(), 0);
    }

    /// Station removal that hits a pre-dispatch demand drops the
    /// `pending_demands` entry without emitting a `DemandExpired`.
    /// The segment-mutation pipeline has already cleared the demander's
    /// `pending_requests` synchronously via `apply_removal`, and no
    /// wire events for never-dispatched requests can be in flight (the
    /// scheduler hasn't run yet to emit any).
    #[test]
    fn cleanup_for_removed_station_pre_dispatch_no_demand_expired() {
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        let demander = StationRef {
            segment: factory_types::SegmentId::new(5, 0),
            local: StationId::new(2),
        };
        let request_id = RequestId::new(5, 0, 100);
        let mut demand = base_demand_request();
        demand.request_id = request_id;
        demand.demander = demander;
        network.pending_demands.insert(request_id, demand);

        let demand_expirations = network.cleanup_for_removed_station(demander, 0, 1);

        assert!(demand_expirations.is_empty());
        assert!(network.pending_demands.is_empty());
    }

    /// Owner-removed Outbound flight: the slot is freed and a
    /// `DemandExpired` is emitted to the demander's segment so the
    /// reservation releases. Cargo isn't coming and no `DroneReturn`
    /// fires, so the demander would otherwise leak its
    /// `pending_request` until the safety-net `DEMAND_REQUEST_TIMEOUT`
    /// trips a debug assert.
    #[test]
    fn cleanup_for_removed_station_owner_killed_outbound_emits_demand_expired() {
        use crate::drone::flight::FlightRequest;
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        let owner = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(2, 0),
            local: StationId::new(0),
        };
        let demander = StationRef {
            segment: factory_types::SegmentId::new(3, 0),
            local: StationId::new(0),
        };
        let request_id = RequestId::new(1, 0, 7);
        network.flight_arrays.start_flight(FlightRequest {
            request_id,
            owner_station: owner,
            from_station: supplier,
            to_station: demander,
            item_type: 1,
            quantity: 1,
            source_slot: StationSlotId(0),
            dest_slot: StationSlotId(0),
            arrival_tick: 100,
            travel_ticks: 10,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Global,
        });

        let demand_expirations = network.cleanup_for_removed_station(owner, 50, 1);

        assert_eq!(demand_expirations.len(), 1);
        assert_eq!(demand_expirations[0].0, demander.segment);
        assert_eq!(demand_expirations[0].1.request_id, request_id);
        assert_eq!(demand_expirations[0].1.network_id, DroneNetworkId(0));
    }

    /// Supplier removed mid-Outbound: flight converts to Returning,
    /// `DemandExpired` routed to demander.segment so the reservation
    /// releases. The legitimate `DroneReturn` at the new arrival_tick
    /// still fires (no cancellation channel suppresses it).
    #[test]
    fn cleanup_for_removed_station_supplier_removed_emits_demand_expired() {
        use crate::drone::flight::{DroneFlightState, FlightRequest};
        let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));

        let owner = StationRef {
            segment: factory_types::SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        let supplier = StationRef {
            segment: factory_types::SegmentId::new(2, 0),
            local: StationId::new(0),
        };
        let demander = StationRef {
            segment: factory_types::SegmentId::new(3, 0),
            local: StationId::new(0),
        };
        let request_id = RequestId::new(1, 0, 9);
        let flight_id = network.flight_arrays.start_flight(FlightRequest {
            request_id,
            owner_station: owner,
            from_station: supplier,
            to_station: demander,
            item_type: 1,
            quantity: 1,
            source_slot: StationSlotId(0),
            dest_slot: StationSlotId(0),
            arrival_tick: 100,
            travel_ticks: 10,
            network_id: DroneNetworkId(0),
            transport_mode: TransportMode::Global,
        });

        let demand_expirations = network.cleanup_for_removed_station(supplier, 50, 1);

        assert_eq!(demand_expirations.len(), 1);
        assert_eq!(demand_expirations[0].0, demander.segment);
        assert_eq!(demand_expirations[0].1.request_id, request_id);
        // Flight converted to Returning, scheduled for owner-return at
        // current_tick + travel_ticks.
        assert_eq!(
            network.flight_arrays.state(flight_id),
            Some(DroneFlightState::Returning)
        );
        assert_eq!(network.flight_arrays.arrival_tick(flight_id), Some(60));
    }
}
