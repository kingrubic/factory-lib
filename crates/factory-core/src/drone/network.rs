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
    CapacityUpdate, DemandExpired, DemandRequest, DispatchFailure, FlightDirection,
    FlightDisposition, FlightInfo,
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

/// Batch of demand-expiration notifications to route to demander segments.
pub type DemandExpiredBatch = Vec<(SegmentId, DemandExpired)>;

/// Batch of [`FlightInfo`] payloads emitted by the scheduler. One
/// entry per scheduled flight — broadcast to every client whose
/// `assigned_worlds` covers either `flight.src.world` or
/// `flight.dst.world` (no per-target-segment routing).
pub type FlightInfoBatch = Vec<FlightInfo>;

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
    ) -> FlightInfoBatch {
        let mut flights = Vec::new();

        // Phase 1: PULL - demanders with available drones
        flights.extend(self.schedule_pull_trips(cost_config, drone_apply_delay));

        // Phase 2: PUSH - suppliers with drones for remaining demands
        flights.extend(self.schedule_push_trips(cost_config, drone_apply_delay));

        flights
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
    ) -> FlightInfoBatch {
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
        flights
    }

    /// Phase 2: Schedule PUSH trips for demands without demander drones.
    ///
    /// Find push-enabled suppliers that have available drones and sufficient energy.
    /// Same-global-position suppliers are preferred.
    fn schedule_push_trips(
        &mut self,
        cost_config: &TransportCostConfig,
        drone_apply_delay: Ticks,
    ) -> FlightInfoBatch {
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
        flights
    }

    /// Creates a flight and `FlightInfo` for a matched
    /// demand-supplier pair.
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
        flights: &mut FlightInfoBatch,
    ) -> Option<RequestId> {
        let trip_cost = cost_config.cost_for_distance(distance).round_trip();
        let energy_cost = trip_cost.energy_cost;
        let travel_ticks = trip_cost.travel_ticks / 2;
        let dispatch_tick = current_tick.wrapping_add(drone_apply_delay);
        let dst_arrival_tick = dispatch_tick.wrapping_add(travel_ticks);
        let return_tick = dispatch_tick.wrapping_add(travel_ticks.wrapping_mul(2));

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
            // `arrival_tick` mirrors the apply-queue Pickup / Delivery
            // schedule (`dispatch_tick + half_trip`) so the
            // state-machine transitions stay aligned with the
            // broadcast payload's lifecycle.
            dest_slot: request.demander_slot,
            arrival_tick: dst_arrival_tick,
            travel_ticks,
            network_id,
            transport_mode,
        });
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

    /// Advances the in-flight drone state machine, processing
    /// outbound arrivals (Outbound → Returning transition) and
    /// return arrivals (slot reclamation). Drives no message
    /// emission post-Phase-1.6E: per-segment side-effects are
    /// applied at every tick from the apply queue populated when
    /// the flight's `FlightInfo` was scheduled.
    ///
    /// Still required because `cleanup_for_removed_station` walks
    /// `flight_arrays` to decide kill-vs-convert disposition for
    /// each touched flight.
    pub fn advance_flights(&mut self, current_tick: Ticks) {
        use crate::drone::flight::DroneFlightState;

        // Process outbound arrivals (drones reaching destination)
        let arrived = self.flight_arrays.process_outbound_arrivals(current_tick);
        for flight_id in arrived {
            // All fields must exist — set atomically by start_flight().
            let data = self
                .flight_arrays
                .outbound_arrival_data(flight_id)
                .expect("active flight missing fields after outbound arrival");

            self.pending_dispatches.remove(&data.request_id);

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
            self.flight_arrays.complete_flight(flight.flight_id);
        }
    }
}
