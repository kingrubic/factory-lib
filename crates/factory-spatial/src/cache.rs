//! Supplier capacity cache for network-level demand matching.
//!
//! Each drone network maintains an authoritative cache of supplier capacities,
//! updated from segment capacity broadcasts at the sync barrier. The network
//! uses this cache to match demand requests to the closest suitable suppliers.
//!
//! This enables parallel execution: segments can run independently while the
//! network processes requests using its (slightly stale) cached view of capacities.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use crate::transport::TransportDistance;
use factory_spatial_types::CapacityUpdate;
use factory_spatial_types::GlobalPosition;
use factory_types::{
    CompactEnergy, ItemType, StationRef, StationSlotId, Ticks, TransportMode, tick_is_after,
    tick_later,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Slot-scoped cached capacity for one supplier `(ItemType, StationRef,
/// StationSlotId)` row (GH #158).
///
/// Only the per-slot cargo datum lives here; the station-scoped freshness
/// fields (drones / energy) live once in [`StationMeta`], joined at lookup
/// time, and the construction-static coordinates live in the per-network
/// [`crate::DroneNetwork`] registry (GH #166), joined in by `find_*`.
/// Denormalizing them back into every row is the scope-mismatch the
/// normalization removes — cargo is per-slot while drones/energy are
/// per-station, and each anticipates segment truth on its own clock.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SlotCapacity {
    /// Quantity available to supply at this slot.
    pub available: u16,
    /// Whether this slot has push mode enabled.
    pub push_enabled: bool,
    /// Anticipation clock for `available`: the earliest tick T such that
    /// segment truth at T is reflected by (snapshot path) or anticipated
    /// by (decrement path) this value. Snapshot ingests stamp the
    /// generation tick; `decrement_capacity` raises it to `enqueue_tick`.
    /// `apply_updates` accepts an update iff `update.tick >= this`
    /// (wrapping-aware) — blocking the LWW resurrection of pre-reservation
    /// availability under the one-tick-deep pipeline.
    pub available_modified_tick: Ticks,
}

/// Station-scoped cached *freshness* sidecar for one supplier `StationRef`
/// (GH #158). Stores each station-level datum once, on its own
/// anticipation clock, instead of denormalizing it into every slot row.
///
/// Construction-static coordinates used to live here; GH #166 extracted
/// them to the per-network [`crate::DroneNetwork`] coord registry (the
/// scheduler joins them in at match time), leaving this struct pure
/// freshness state (drones + energy, each with its stamp).
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct StationMeta {
    /// Number of local drones available at this station.
    pub available_local_drones: u16,
    /// Number of global drones available at this station.
    pub available_global_drones: u16,
    /// Anticipation clock for the drone counts: snapshot ingests stamp the
    /// generation tick; `decrement_drone_availability` raises it to
    /// `dispatch_tick` (the reservoir decrement lands at the Dispatch
    /// apply, `enqueue_tick + drone_pipeline_delay`).
    pub drones_modified_tick: Ticks,
    /// Energy available at this station (shared between modes).
    pub available_energy: CompactEnergy,
    /// Anticipation clock for `available_energy`: snapshot ingests stamp
    /// the generation tick; `decrement_energy_reserve` raises it to
    /// `enqueue_tick` (the energy reserve lands at enqueue).
    pub energy_modified_tick: Ticks,
}

/// Owned, `Copy` result of a supplier lookup — the slot row joined with
/// its station meta (GH #158). Returned by the five `find_*` methods.
///
/// Composed at the join because references into the two backing maps
/// cannot outlive the mutable decrements `fulfill_demand` performs right
/// after matching, and a two-map join has no single referent.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SupplierCandidate {
    /// Supplier station.
    pub station: StationRef,
    /// Supplier slot.
    pub slot: StationSlotId,
    /// Quantity available to supply at the slot.
    pub available: u16,
    /// Whether the slot has push mode enabled.
    pub push_enabled: bool,
    /// Supplier station's coordinates.
    pub coordinates: GlobalPosition,
    /// Local drones available at the station.
    pub available_local_drones: u16,
    /// Global drones available at the station.
    pub available_global_drones: u16,
    /// Energy available at the station.
    pub available_energy: CompactEnergy,
}

/// Per-network cache of supplier capacities, normalized to its real
/// scopes (GH #158): slot-scoped [`SlotCapacity`] rows plus a
/// station-scoped [`StationMeta`] sidecar, each carrying its own
/// per-scope anticipation stamp.
///
/// Owned by DroneNetwork, not segments. Updated at the sync barrier from
/// segment capacity broadcasts; the network matches demand requests
/// against the row+meta join.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SupplierCache {
    /// Map: (ItemType, StationRef, SlotId) → [`SlotCapacity`]. Key
    /// includes slot_id to distinguish multiple supply slots for the same
    /// item type.
    ///
    /// **BTreeMap** (not HashMap) for deterministic iteration order. The
    /// `find_supplier*` methods break distance ties by iteration order;
    /// with HashMap that order is seeded per-process and would desync
    /// lockstep peers. The lookup paths join each matched row with its
    /// station meta via a per-candidate `metas` lookup (an O(log N) probe);
    /// that cost is small in absolute terms because the per-network cache
    /// holds only the network's advertising stations.
    ///
    /// Serialized: consulted by the drone network's scheduling loop
    /// (`fulfill_demand` in `network.rs`), so any save/load that zeroed it
    /// would produce divergent dispatch decisions during the window before
    /// the next `CAPACITY_BROADCAST_INTERVAL`.
    rows: BTreeMap<(ItemType, StationRef, StationSlotId), SlotCapacity>,
    /// Map: StationRef → [`StationMeta`] — the station-scoped sidecar.
    /// Created by the first update that names the station (the decrement
    /// helpers no-op when the meta is absent — a matched supplier always
    /// has one);
    /// dropped by the station-removal and segment-removal scrubs (the
    /// invalidation rule), but NOT by the config-change scrub (drones /
    /// energy / coordinates are config-independent). The honest
    /// steady-state bound is therefore live stations that have ever
    /// advertised; GC of row-less metas is an optional nicety.
    metas: BTreeMap<StationRef, StationMeta>,
}

/// Local distance from a demander to a candidate, used as the sort key in
/// the same-global-position `find_*` paths. Recomputed in the comparator
/// (rather than carried alongside each candidate in a parallel `f32` Vec
/// that the lookup would only strip again) so those paths allocate once.
/// The find filters already require a same-position distance, so the
/// `INFINITY` fallback is never reached for a retained candidate.
fn sort_distance(demander: GlobalPosition, candidate: &SupplierCandidate) -> f32 {
    demander
        .local_distance_to(&candidate.coordinates)
        .unwrap_or(f32::INFINITY)
}

impl SupplierCache {
    /// Creates a new empty supplier cache.
    pub fn new() -> Self {
        Self {
            rows: BTreeMap::new(),
            metas: BTreeMap::new(),
        }
    }

    /// Joins a slot row with its station meta and the per-network coord
    /// registry into an owned [`SupplierCandidate`]. Returns `None` if the
    /// row is a zeroed tombstone (`available == 0` — the find-path
    /// zero-guard, load-bearing once `min_qty` can be 0), its station meta
    /// is somehow absent (every row-creating update also upserts the meta),
    /// or the station has no `coords` registry entry (GH #166 — a station
    /// mid-removal or never-registered is skipped rather than matched on
    /// fabricated coordinates).
    fn candidate(
        &self,
        station: StationRef,
        slot: StationSlotId,
        row: &SlotCapacity,
        coords: &BTreeMap<StationRef, GlobalPosition>,
    ) -> Option<SupplierCandidate> {
        if row.available == 0 {
            return None;
        }
        let meta = self.metas.get(&station)?;
        let coordinates = *coords.get(&station)?;
        Some(SupplierCandidate {
            station,
            slot,
            available: row.available,
            push_enabled: row.push_enabled,
            coordinates,
            available_local_drones: meta.available_local_drones,
            available_global_drones: meta.available_global_drones,
            available_energy: meta.available_energy,
        })
    }

    /// Coord-free existence check (GH #166): whether ANY supply row for
    /// `item_type` has `available >= min_qty` (and `> 0`, the tombstone
    /// gate) with a live station meta. Returns the identical boolean to the
    /// pre-#166 `find_supplier_any_global_position(item, min_qty, _).is_some()`
    /// (existence is coord-independent — every candidate is same-world XOR
    /// cross-world, both phases covered), but without needing any
    /// coordinates — so the per-segment demand-gen existence filter no
    /// longer needs the (now registry-resident) coords.
    pub fn has_supplier(&self, item_type: ItemType, min_qty: u16) -> bool {
        self.rows.iter().any(|((row_item, station, _slot), row)| {
            *row_item == item_type
                && row.available >= min_qty
                && row.available > 0
                && self.metas.contains_key(station)
        })
    }

    /// Find best supplier for item type (closest to demander with sufficient capacity).
    ///
    /// Returns the closest supplier that has at least `min_qty` items available.
    /// The demander's coordinates are used to calculate distances.
    ///
    /// Only finds suppliers at the same global position as the demander (for Local transport).
    /// For cross-global-position transport, use `find_supplier_any_global_position`.
    ///
    /// Returns `None` if no suitable supplier is found.
    pub fn find_supplier(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
        coords: &BTreeMap<StationRef, GlobalPosition>,
    ) -> Option<SupplierCandidate> {
        let mut best: Option<(SupplierCandidate, f32)> = None;

        for ((cached_item_type, station, slot), row) in &self.rows {
            // Filter by item type and minimum quantity (the `candidate`
            // join additionally drops zeroed tombstones — load-bearing for
            // min_qty == 0 — and stations with no coord registry entry).
            if *cached_item_type != item_type {
                continue;
            }
            if row.available < min_qty {
                continue;
            }
            let Some(candidate) = self.candidate(*station, *slot, row, coords) else {
                continue;
            };

            // distance_to returns None for different global positions (Local transport)
            let Some(distance) = demander_coords.local_distance_to(&candidate.coordinates) else {
                continue;
            };

            match &best {
                None => {
                    best = Some((candidate, distance));
                }
                Some((_, best_distance)) if distance < *best_distance => {
                    best = Some((candidate, distance));
                }
                _ => {}
            }
        }

        best.map(|(candidate, _)| candidate)
    }

    /// Find best supplier for item type, including cross-global-position suppliers for global transport.
    ///
    /// Unlike `find_supplier`, this considers suppliers at ANY global position.
    /// - Same-global-position suppliers are preferred and sorted by local distance.
    /// - Cross-global-position suppliers are returned if no same-global-position supplier is found,
    ///   sorted by global distance (closest first).
    ///
    /// Note: This function does NOT check drone availability. The network's scheduling
    /// logic determines whether PULL (demander dispatches) or PUSH (supplier dispatches)
    /// is feasible based on who has drones available.
    pub fn find_supplier_any_global_position(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
        coords: &BTreeMap<StationRef, GlobalPosition>,
    ) -> Option<SupplierCandidate> {
        // First, try same-global-position suppliers (prefer local transport)
        if let Some(result) = self.find_supplier(item_type, min_qty, demander_coords, coords) {
            return Some(result);
        }

        // No same-global-position supplier found, look for cross-global-position suppliers (closest first)
        let mut best: Option<(SupplierCandidate, f32)> = None;

        for ((cached_item_type, station, slot), row) in &self.rows {
            if *cached_item_type != item_type {
                continue;
            }
            if row.available < min_qty {
                continue;
            }
            let Some(candidate) = self.candidate(*station, *slot, row, coords) else {
                continue;
            };
            // Must be cross-global-position (same-global-position already handled above)
            if demander_coords.same_world(&candidate.coordinates) {
                continue;
            }
            let global_dist = demander_coords.world_distance_to(&candidate.coordinates);
            let is_closer = match &best {
                None => true,
                Some((_, best_dist)) => global_dist < *best_dist,
            };
            if is_closer {
                best = Some((candidate, global_dist));
            }
        }

        best.map(|(candidate, _)| candidate)
    }

    /// PULL-side analogue of [`Self::find_supplier_any_global_position`] that
    /// returns ALL matching suppliers in scheduler-preference order rather
    /// than only the single best: same-global-position suppliers first
    /// (sorted by local distance, closest first), then cross-global-position
    /// suppliers (sorted by global distance). The first element is
    /// byte-identical to `find_supplier_any_global_position`'s result, so a
    /// caller that consumes only `[0]` is unchanged.
    ///
    /// Unlike [`Self::find_push_suppliers_any_global_position`], this applies
    /// NO push/drone/energy filter — PULL dispatches the *demander's* drones,
    /// so supplier-side capability is irrelevant here; the network's per-pass
    /// budget + `determine_transport_mode` decide feasibility per candidate.
    /// The only filters are item-type match and `available >= min_qty`.
    ///
    /// Used by the PULL scheduler (GH #178) to fall back past a
    /// reconfiguration-locked best supplier to the next-best, mirroring
    /// PUSH's iterate-and-skip over `find_push_suppliers_any_global_position`.
    pub fn find_suppliers_any_global_position_sorted(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
        coords: &BTreeMap<StationRef, GlobalPosition>,
    ) -> Vec<SupplierCandidate> {
        // Same-global-position suppliers, sorted by local distance. The
        // first element matches `find_supplier`'s strict-min pick (stable
        // sort preserves `rows` order on ties).
        let mut results = self.find_suppliers_sorted(item_type, min_qty, demander_coords, coords);

        // Cross-global-position suppliers (no same-global, no push/drone/
        // energy filter), sorted by global distance (closest first) —
        // mirrors the cross-global half of
        // `find_supplier_any_global_position`.
        let mut cross_global: Vec<SupplierCandidate> = self
            .rows
            .iter()
            .filter_map(|((cached_item_type, station, slot), row)| {
                if *cached_item_type != item_type {
                    return None;
                }
                if row.available < min_qty {
                    return None;
                }
                let candidate = self.candidate(*station, *slot, row, coords)?;
                // Must be cross-global-position (same-global handled above).
                if demander_coords.same_world(&candidate.coordinates) {
                    return None;
                }
                Some(candidate)
            })
            .collect();

        cross_global.sort_by(|a, b| {
            demander_coords
                .world_distance_to(&a.coordinates)
                .partial_cmp(&demander_coords.world_distance_to(&b.coordinates))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results.extend(cross_global);
        results
    }

    /// Find all suppliers for item type, sorted by distance to demander.
    ///
    /// Returns all suppliers that have at least `min_qty` items available,
    /// sorted by distance (closest first).
    ///
    /// Only returns suppliers at the same global position as the demander.
    pub fn find_suppliers_sorted(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
        coords: &BTreeMap<StationRef, GlobalPosition>,
    ) -> Vec<SupplierCandidate> {
        let mut results: Vec<SupplierCandidate> = self
            .rows
            .iter()
            .filter(|((cached_item_type, _, _), row)| {
                *cached_item_type == item_type && row.available >= min_qty
            })
            .filter_map(|((_, station, slot), row)| {
                let candidate = self.candidate(*station, *slot, row, coords)?;
                // Only include suppliers at the same global position
                demander_coords.local_distance_to(&candidate.coordinates)?;
                Some(candidate)
            })
            .collect();

        results.sort_by(|a, b| {
            sort_distance(demander_coords, a)
                .partial_cmp(&sort_distance(demander_coords, b))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results
    }

    /// Find push-capable suppliers for item type, sorted by distance to demander.
    ///
    /// Returns suppliers that:
    /// - Have push_enabled = true
    /// - Have at least `min_qty` items available
    /// - Have at least one drone available (local or global)
    /// - Have sufficient energy for the trip (checked via `min_energy_needed` closure)
    /// - Are at the same global position as the demander
    ///
    /// The `min_energy_needed` closure takes a `TransportDistance` and returns
    /// the minimum energy needed for a round-trip.
    ///
    /// Results are sorted by distance (closest first).
    pub fn find_push_suppliers(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
        min_energy_needed: impl Fn(TransportDistance) -> CompactEnergy,
        coords: &BTreeMap<StationRef, GlobalPosition>,
    ) -> Vec<SupplierCandidate> {
        let mut results: Vec<SupplierCandidate> = self
            .rows
            .iter()
            .filter_map(|((cached_item_type, station, slot), row)| {
                if *cached_item_type != item_type {
                    return None;
                }
                if row.available < min_qty {
                    return None;
                }
                if !row.push_enabled {
                    return None;
                }
                let candidate = self.candidate(*station, *slot, row, coords)?;
                if candidate.available_local_drones == 0 && candidate.available_global_drones == 0 {
                    return None;
                }
                // distance_to returns None for different global positions
                let local_distance = demander_coords.local_distance_to(&candidate.coordinates)?;
                // Check energy - supplier needs enough for round-trip
                let energy_needed = min_energy_needed(TransportDistance::Local(local_distance));
                if candidate.available_energy < energy_needed {
                    return None;
                }
                Some(candidate)
            })
            .collect();

        results.sort_by(|a, b| {
            sort_distance(demander_coords, a)
                .partial_cmp(&sort_distance(demander_coords, b))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results
    }

    /// Find push-capable suppliers including cross-global-position for global transport.
    ///
    /// Like `find_push_suppliers`, but also considers cross-global-position suppliers
    /// that have global drones available. Same-global-position suppliers are preferred
    /// and returned first (sorted by local distance), followed by cross-global-position suppliers
    /// (sorted by global distance).
    ///
    /// The `min_energy_needed` closure takes a `TransportDistance` and returns the
    /// minimum energy needed for a round-trip.
    pub fn find_push_suppliers_any_global_position(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
        min_energy_needed: impl Fn(TransportDistance) -> CompactEnergy,
        coords: &BTreeMap<StationRef, GlobalPosition>,
    ) -> Vec<SupplierCandidate> {
        // First, get same-global-position suppliers (existing behavior)
        let mut results = self.find_push_suppliers(
            item_type,
            min_qty,
            demander_coords,
            &min_energy_needed,
            coords,
        );

        // Then add cross-global-position suppliers with global capability
        let mut cross_global: Vec<SupplierCandidate> = self
            .rows
            .iter()
            .filter_map(|((cached_item_type, station, slot), row)| {
                if *cached_item_type != item_type {
                    return None;
                }
                if row.available < min_qty {
                    return None;
                }
                if !row.push_enabled {
                    return None;
                }
                let candidate = self.candidate(*station, *slot, row, coords)?;
                // Must be cross-global-position (same-global-position handled above)
                if demander_coords.same_world(&candidate.coordinates) {
                    return None;
                }
                // Cross-global-position requires global drones
                if candidate.available_global_drones == 0 {
                    return None;
                }
                let global_distance = demander_coords.world_distance_to(&candidate.coordinates);
                // Check energy for global round-trip
                let energy_needed = min_energy_needed(TransportDistance::Global(global_distance));
                if candidate.available_energy < energy_needed {
                    return None;
                }
                Some(candidate)
            })
            .collect();

        // Sort cross-global-position suppliers by global distance (closest
        // first). Global distance is recomputed in the comparator (same
        // single-allocation rationale as `sort_distance`).
        cross_global.sort_by(|a, b| {
            demander_coords
                .world_distance_to(&a.coordinates)
                .partial_cmp(&demander_coords.world_distance_to(&b.coordinates))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results.extend(cross_global);
        results
    }

    /// Updates the cache from segment capacity broadcasts via the
    /// per-scope merge.
    ///
    /// Each update is merged into the row scope and the station-meta scope
    /// independently, each accepted iff the update's generation tick is not
    /// older than that scope's stamp (`!tick_is_after(stamp, update.tick)`
    /// — equal-tick accept, wrapping-aware). The scheduler's own
    /// future-stamped decrements are the only out-of-order freshness source,
    /// so entry-level stamping suffices: a stale snapshot can no
    /// longer resurrect pre-reservation availability under the one-tick-deep
    /// pipeline. Within a single gathered batch every update carries the
    /// same tick, so every merge accepts and the merge reduces to positional
    /// last-write-wins per scope — keeping the per-segment caches'
    /// observable behavior identical to the old LWW.
    pub fn apply_updates(&mut self, updates: &[CapacityUpdate]) {
        for update in updates {
            // Row scope (per slot): cargo availability + push flag.
            match self
                .rows
                .entry((update.item_type, update.supplier, update.slot_id))
            {
                Entry::Vacant(v) => {
                    // No entry → insert iff positive; a zero-with-no-entry
                    // stays a no-op.
                    if update.available > 0 {
                        v.insert(SlotCapacity {
                            available: update.available,
                            push_enabled: update.push_enabled,
                            available_modified_tick: update.tick,
                        });
                    }
                }
                Entry::Occupied(mut o) => {
                    if !tick_is_after(o.get().available_modified_tick, update.tick) {
                        if update.available == 0 {
                            // Snapshot-driven fresh zero removes the row
                            // outright — the station sidecar holds the
                            // station-level stamps, so row removal is
                            // unconditionally safe (the decrement path keeps
                            // a stamped zero tombstone instead).
                            o.remove();
                        } else {
                            let row = o.get_mut();
                            row.available = update.available;
                            row.push_enabled = update.push_enabled;
                            row.available_modified_tick = update.tick;
                        }
                    }
                }
            }

            // Meta scope (per station): drones + energy, each on its own
            // clock. Created by the first update that names the station;
            // each write is gated by its own stamp so a sibling slot's
            // first snapshot cannot overwrite anticipated station state with
            // stale-positive values (the scope-mismatch fix). Coordinates
            // are construction-static and live in the per-network registry
            // (GH #166), not in this freshness sidecar.
            match self.metas.entry(update.supplier) {
                Entry::Vacant(v) => {
                    v.insert(StationMeta {
                        available_local_drones: update.available_local_drones,
                        available_global_drones: update.available_global_drones,
                        drones_modified_tick: update.tick,
                        available_energy: update.available_energy,
                        energy_modified_tick: update.tick,
                    });
                }
                Entry::Occupied(mut o) => {
                    let meta = o.get_mut();
                    if !tick_is_after(meta.drones_modified_tick, update.tick) {
                        meta.available_local_drones = update.available_local_drones;
                        meta.available_global_drones = update.available_global_drones;
                        meta.drones_modified_tick = update.tick;
                    }
                    if !tick_is_after(meta.energy_modified_tick, update.tick) {
                        meta.available_energy = update.available_energy;
                        meta.energy_modified_tick = update.tick;
                    }
                }
            }
        }
    }

    /// Decrements the matched slot row's cargo availability and raises its
    /// stamp to `stamp` (the `enqueue_tick` — the cargo reservation lands
    /// at enqueue), KEEPING the row at zero as a stamped tombstone
    /// rather than removing it: a removed row would lose its stamp and
    /// re-admit the very resurrection a stale snapshot causes. The tombstone
    /// is transient — the flight that zeroed it rebroadcasts at its withdraw
    /// tick, and a configured supply slot rebroadcasts every periodic, so a
    /// fresh accepted update refreshes or removes it.
    ///
    /// Called by the network after accepting a request to prevent
    /// over-commitment when multiple requests target the same supplier slot
    /// in the same pass, and to block the next pass's stale snapshot.
    pub fn decrement_capacity(
        &mut self,
        item_type: ItemType,
        supplier: StationRef,
        slot_id: StationSlotId,
        quantity: u16,
        stamp: Ticks,
    ) {
        if let Some(row) = self.rows.get_mut(&(item_type, supplier, slot_id)) {
            row.available = row.available.saturating_sub(quantity);
            row.available_modified_tick = tick_later(row.available_modified_tick, stamp);
        }
    }

    /// Decrements the supplier station's cached `mode`-channel drone count
    /// in its meta and raises the meta's drone stamp to `stamp` (the
    /// `dispatch_tick` — the reservoir decrement lands at the Dispatch
    /// apply, `enqueue_tick + drone_pipeline_delay`). Saturating-sub guards
    /// against double-decrement on a stale meta.
    ///
    /// Used by `fulfill_demand` (PUSH path) at schedule time so a supplier
    /// with one drone can match at most one demand per scheduling pass —
    /// over-scheduling is prevented up front rather than recovered from via
    /// `DispatchFailure` after the fact. A missing meta no-ops (every
    /// matched supplier has one — the find that produced the match required
    /// it).
    pub fn decrement_drone_availability(
        &mut self,
        supplier: StationRef,
        mode: TransportMode,
        stamp: Ticks,
    ) {
        if let Some(meta) = self.metas.get_mut(&supplier) {
            match mode {
                TransportMode::Local => {
                    meta.available_local_drones = meta.available_local_drones.saturating_sub(1);
                }
                TransportMode::Global => {
                    meta.available_global_drones = meta.available_global_drones.saturating_sub(1);
                }
            }
            meta.drones_modified_tick = tick_later(meta.drones_modified_tick, stamp);
        }
    }

    /// Decrements the supplier station's cached energy reserve in its meta
    /// and raises the meta's energy stamp to `stamp` (the `enqueue_tick` —
    /// the energy reserve lands at enqueue). Same rationale as
    /// [`Self::decrement_drone_availability`]; PUSH-only.
    pub fn decrement_energy_reserve(
        &mut self,
        supplier: StationRef,
        amount: CompactEnergy,
        stamp: Ticks,
    ) {
        if let Some(meta) = self.metas.get_mut(&supplier) {
            meta.available_energy = meta.available_energy.saturating_sub(amount);
            meta.energy_modified_tick = tick_later(meta.energy_modified_tick, stamp);
        }
    }

    /// Drops every cache entry whose supplier matches `removed`.
    ///
    /// Called from station-removal cleanup: the supplier station is
    /// being tombstoned, so any cached capacity rows referencing it
    /// would otherwise let the scheduler match new demands to a
    /// non-existent supplier and emit dispatches against it. Cheap
    /// `BTreeMap::retain` walk; the cache is small per network.
    pub fn drop_supplier_entries(&mut self, removed: StationRef) {
        self.rows.retain(|(_, station, _), _| *station != removed);
        // Station removal also drops the station meta (drones / energy /
        // coordinates) — the station is gone.
        self.metas.remove(&removed);
    }

    /// Drops every row for the `(station, slot)` pair regardless of item
    /// type, returning the dropped-row count. **Leaves the station meta**
    /// (drones / energy / coordinates are config-independent).
    ///
    /// The slot-keyed sibling of [`Self::drop_supplier_entries`], used by
    /// the config-change invalidation scrub: when a supply slot is
    /// re-typed (`SetItemType`) or its mode leaves Supply (`SetMode`), the
    /// old item-keyed row would otherwise strand forever — the periodic
    /// rebroadcast keys updates by the slot's *current* item type and never
    /// revisits the old key. Retaining on the `(station, slot)` key
    /// components drops the stale row whatever its (now-unknown) old item
    /// type was.
    pub fn drop_supplier_slot_entries(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
    ) -> usize {
        let before = self.rows.len();
        self.rows
            .retain(|(_, s, sl), _| !(*s == station && *sl == slot));
        before - self.rows.len()
    }

    /// Drops every row (and station meta) whose supplier station lives on
    /// one of the `removed` segments, returning the dropped-**row** count
    /// (dropped metas are not counted — the scrub-count callers assert row
    /// semantics).
    ///
    /// The segment-keyed sibling of the per-station
    /// [`Self::drop_supplier_entries`], used by the wholesale-removal scrub
    /// ([`crate::network::DroneNetwork::scrub_for_removed_segments`]).
    pub fn scrub_for_removed_segments(
        &mut self,
        removed: &std::collections::BTreeSet<factory_types::SegmentId>,
    ) -> usize {
        let before = self.rows.len();
        self.rows
            .retain(|(_, station, _), _| !removed.contains(&station.segment));
        self.metas
            .retain(|station, _| !removed.contains(&station.segment));
        before - self.rows.len()
    }

    /// Returns the number of cached slot rows (including stamped zero
    /// tombstones; row-less station metas are not counted).
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Returns true if the cache holds no slot rows.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Clears all cached rows and station metas.
    pub fn clear(&mut self) {
        self.rows.clear();
        self.metas.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_spatial_types::{LocalCoords, WorldCoords};
    use factory_types::{DroneNetworkId, SegmentId, StationId};

    fn make_station(segment: usize, local: u16) -> StationRef {
        StationRef {
            segment: SegmentId::new(segment as u16, 0),
            local: StationId::new(local),
        }
    }

    /// Builds a `(StationRef, GlobalPosition)` coord registry for the
    /// `find_*` calls. GH #166 moved construction-static coords out of the
    /// `CapacityUpdate`/cache into a per-network registry the scheduler
    /// joins in at match time; tests pass the same coords they previously
    /// put in each supplier's `CapacityUpdate`. `candidate()` skips any
    /// station with no entry, so every supplier a test expects to match
    /// must be listed here.
    fn coord_registry(
        pairs: &[(StationRef, GlobalPosition)],
    ) -> BTreeMap<StationRef, GlobalPosition> {
        pairs.iter().copied().collect()
    }

    /// Creates a CapacityUpdate for testing with default push-related fields.
    /// `coordinates` is no longer stored on the update (GH #166) — callers
    /// keep passing it so they can mirror it into the `find_*` coord
    /// registry.
    fn make_capacity_update(
        supplier: StationRef,
        slot_id: StationSlotId,
        item_type: ItemType,
        available: u16,
        _coordinates: GlobalPosition,
        tick: Ticks,
    ) -> CapacityUpdate {
        CapacityUpdate {
            supplier,
            slot_id,
            item_type,
            available,
            network_id: DroneNetworkId(0),
            tick,
            push_enabled: false,
            available_local_drones: 2,
            available_global_drones: 0,
            available_energy: 1000,
        }
    }

    /// Flexible per-scope helper: item-42 supplier slot 0, with caller-chosen
    /// `available` / local-drone count / energy / generation tick — used by
    /// the per-scope stamp tests. The supplier's coords (for the `find_*`
    /// registry) are fixed at `at_origin(10, 0)`; see [`cap_coords`].
    fn cap(
        st: StationRef,
        available: u16,
        drones: u16,
        energy: CompactEnergy,
        tick: Ticks,
    ) -> CapacityUpdate {
        CapacityUpdate {
            supplier: st,
            slot_id: StationSlotId(0),
            item_type: 42,
            available,
            network_id: DroneNetworkId(0),
            tick,
            push_enabled: false,
            available_local_drones: drones,
            available_global_drones: 0,
            available_energy: energy,
        }
    }

    /// The construction-static coords [`cap`] used to embed; the per-scope
    /// stamp tests register `st` at this position for their `find_supplier`
    /// existence checks.
    const fn cap_coords() -> GlobalPosition {
        GlobalPosition::at_origin(10, 0)
    }

    #[test]
    fn empty_cache_returns_none() {
        let cache = SupplierCache::new();
        assert!(
            cache
                .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &coord_registry(&[]))
                .is_none()
        );
    }

    #[test]
    fn find_single_supplier() {
        let mut cache = SupplierCache::new();
        cache.apply_updates(&[make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        let registry = coord_registry(&[(make_station(0, 0), GlobalPosition::at_origin(10, 0))]);
        let candidate = cache
            .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
            .unwrap();
        assert_eq!(candidate.station, make_station(0, 0));
        assert_eq!(candidate.slot, StationSlotId(0));
        assert_eq!(candidate.available, 100);
        assert_eq!(candidate.coordinates, GlobalPosition::at_origin(10, 0));
    }

    #[test]
    fn find_closest_supplier() {
        let mut cache = SupplierCache::new();
        cache.apply_updates(&[
            make_capacity_update(
                make_station(0, 0),
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(100, 0),
                0,
            ),
            make_capacity_update(
                make_station(1, 0),
                StationSlotId(0),
                42,
                50,
                GlobalPosition::at_origin(10, 0),
                0,
            ),
        ]);

        // Each supplier registered at its own coords so the distance sort
        // (station 1 at 10 beats station 0 at 100) holds.
        let registry = coord_registry(&[
            (make_station(0, 0), GlobalPosition::at_origin(100, 0)),
            (make_station(1, 0), GlobalPosition::at_origin(10, 0)),
        ]);
        let candidate = cache
            .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
            .unwrap();
        assert_eq!(candidate.station, make_station(1, 0));
    }

    #[test]
    fn filter_by_min_quantity() {
        let mut cache = SupplierCache::new();
        cache.apply_updates(&[make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            10,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        let registry = coord_registry(&[(make_station(0, 0), GlobalPosition::at_origin(10, 0))]);
        assert!(
            cache
                .find_supplier(42, 10, GlobalPosition::at_origin(0, 0), &registry)
                .is_some()
        );
        assert!(
            cache
                .find_supplier(42, 11, GlobalPosition::at_origin(0, 0), &registry)
                .is_none()
        );
    }

    #[test]
    fn snapshot_zero_capacity_removes_row() {
        let mut cache = SupplierCache::new();
        cache.apply_updates(&[make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);
        assert_eq!(cache.len(), 1);

        // A fresh (later-tick) zero snapshot removes the row outright.
        cache.apply_updates(&[make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            0,
            GlobalPosition::at_origin(10, 0),
            1,
        )]);
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn multiple_slots_same_item() {
        let mut cache = SupplierCache::new();
        cache.apply_updates(&[
            make_capacity_update(
                make_station(0, 0),
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(10, 0),
                0,
            ),
            make_capacity_update(
                make_station(0, 0),
                StationSlotId(1),
                42,
                200,
                GlobalPosition::at_origin(10, 0),
                0,
            ),
        ]);
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn decrement_capacity_reduces_available() {
        let mut cache = SupplierCache::new();
        cache.apply_updates(&[make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 30, 1);

        let registry = coord_registry(&[(make_station(0, 0), GlobalPosition::at_origin(10, 0))]);
        let candidate = cache
            .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
            .unwrap();
        assert_eq!(candidate.available, 70);
        assert!(
            cache
                .find_supplier(42, 71, GlobalPosition::at_origin(0, 0), &registry)
                .is_none()
        );
    }

    #[test]
    fn decrement_capacity_keeps_zero_tombstone() {
        let mut cache = SupplierCache::new();
        cache.apply_updates(&[make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            50,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);
        assert_eq!(cache.len(), 1);

        // Decrement by exactly 50: the row is KEPT at zero as a stamped
        // tombstone, not removed — a removed row would lose its stamp.
        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 50, 1);
        assert_eq!(cache.len(), 1, "the zeroed row is kept as a tombstone");
        let registry = coord_registry(&[(make_station(0, 0), GlobalPosition::at_origin(10, 0))]);
        assert!(
            cache
                .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
                .is_none(),
            "the find-path zero-guard skips the tombstone"
        );
    }

    #[test]
    fn decrement_capacity_saturates_keeps_tombstone() {
        let mut cache = SupplierCache::new();
        cache.apply_updates(&[make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            30,
            GlobalPosition::at_origin(10, 0),
            0,
        )]);

        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 100, 1);
        // Saturated to zero, kept as a tombstone.
        assert_eq!(cache.len(), 1);
        let registry = coord_registry(&[(make_station(0, 0), GlobalPosition::at_origin(10, 0))]);
        assert!(
            cache
                .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
                .is_none()
        );
    }

    /// Creates a CapacityUpdate with custom global drone settings.
    /// `coordinates` is no longer stored (GH #166); callers keep passing it
    /// to mirror into the `find_*` registry.
    fn make_capacity_update_with_global(
        supplier: StationRef,
        slot_id: StationSlotId,
        item_type: ItemType,
        available: u16,
        _coordinates: GlobalPosition,
        tick: Ticks,
        available_global_drones: u16,
    ) -> CapacityUpdate {
        CapacityUpdate {
            supplier,
            slot_id,
            item_type,
            available,
            network_id: DroneNetworkId(0),
            tick,
            push_enabled: false,
            available_local_drones: 0,
            available_global_drones,
            available_energy: 1000,
        }
    }

    #[test]
    fn find_supplier_any_global_position_same_global_position_first() {
        let mut cache = SupplierCache::new();
        let supplier_coords =
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0));
        cache.apply_updates(&[make_capacity_update_with_global(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            supplier_coords,
            0,
            2,
        )]);

        let registry = coord_registry(&[(make_station(0, 0), supplier_coords)]);
        let candidate = cache
            .find_supplier_any_global_position(
                42,
                1,
                GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0)),
                &registry,
            )
            .unwrap();
        assert_eq!(candidate.station, make_station(0, 0));
    }

    #[test]
    fn find_supplier_any_global_position_cross_global() {
        let mut cache = SupplierCache::new();
        let supplier_coords =
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0));
        cache.apply_updates(&[make_capacity_update_with_global(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            supplier_coords,
            0,
            2,
        )]);

        let registry = coord_registry(&[(make_station(0, 0), supplier_coords)]);
        let candidate = cache
            .find_supplier_any_global_position(
                42,
                1,
                GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)),
                &registry,
            )
            .expect("should find cross-global-position supplier for global transport");
        assert_eq!(candidate.station, make_station(0, 0));
    }

    /// (#178) The PULL sorted enumeration's first element must equal the
    /// single best `find_supplier_any_global_position` returns — the
    /// byte-identity anchor: a caller that consumed only the single best
    /// (the pre-#178 PULL path) sees the identical pick at `[0]`. The list
    /// must also carry every matching supplier, closest-first.
    #[test]
    fn find_suppliers_any_global_position_sorted_first_matches_single_best() {
        let demander = GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0));
        let near = GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(5, 0));
        let far = GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(50, 0));
        let near_station = make_station(0, 0);
        let far_station = make_station(1, 0);

        let mut cache = SupplierCache::new();
        cache.apply_updates(&[
            make_capacity_update_with_global(near_station, StationSlotId(0), 42, 100, near, 0, 2),
            make_capacity_update_with_global(far_station, StationSlotId(0), 42, 100, far, 0, 2),
        ]);
        let registry = coord_registry(&[(near_station, near), (far_station, far)]);

        let single = cache
            .find_supplier_any_global_position(42, 1, demander, &registry)
            .expect("a supplier exists");
        let sorted = cache.find_suppliers_any_global_position_sorted(42, 1, demander, &registry);

        assert_eq!(sorted.len(), 2, "both suppliers must be enumerated");
        assert_eq!(
            sorted[0].station, single.station,
            "sorted[0] must equal the single-best pick (the byte-identity anchor)",
        );
        assert_eq!(
            sorted[0].station, near_station,
            "the closest supplier must rank first",
        );
        assert_eq!(
            sorted[1].station, far_station,
            "the farther supplier must rank second",
        );
    }

    #[test]
    fn find_supplier_any_global_position_cross_dim_no_supplier_drones() {
        let mut cache = SupplierCache::new();
        let supplier_coords =
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0));
        // No drones at all — the cache still returns it (drone feasibility is
        // the network's job, not the cache's).
        cache.apply_updates(&[make_capacity_update_with_global(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            supplier_coords,
            0,
            0,
        )]);

        let registry = coord_registry(&[(make_station(0, 0), supplier_coords)]);
        let candidate = cache.find_supplier_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)),
            &registry,
        );
        assert!(
            candidate.is_some(),
            "cache returns the supplier regardless of drones (demander may PULL)"
        );
        assert_eq!(candidate.unwrap().station, make_station(0, 0));
    }

    #[test]
    fn find_supplier_prefers_same_global_position() {
        let mut cache = SupplierCache::new();
        let same_world_coords =
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(100, 0));
        let cross_world_coords =
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(10, 0));
        cache.apply_updates(&[
            make_capacity_update_with_global(
                make_station(0, 0),
                StationSlotId(0),
                42,
                100,
                same_world_coords,
                0,
                2,
            ),
            make_capacity_update_with_global(
                make_station(1, 0),
                StationSlotId(0),
                42,
                100,
                cross_world_coords,
                0,
                2,
            ),
        ]);

        let registry = coord_registry(&[
            (make_station(0, 0), same_world_coords),
            (make_station(1, 0), cross_world_coords),
        ]);
        let candidate = cache
            .find_supplier_any_global_position(
                42,
                1,
                GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0)),
                &registry,
            )
            .unwrap();
        assert_eq!(
            candidate.station,
            make_station(0, 0),
            "should prefer same-global-position supplier even if farther"
        );
    }

    fn base_push_capacity_update() -> CapacityUpdate {
        CapacityUpdate {
            supplier: make_station(0, 0),
            slot_id: StationSlotId(0),
            item_type: 0,
            available: 0,
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: true,
            available_local_drones: 0,
            available_global_drones: 0,
            available_energy: 0,
        }
    }

    fn round_trip_energy(distance: TransportDistance) -> CompactEnergy {
        match distance {
            TransportDistance::Local(d) => (d * 2.0).ceil() as CompactEnergy,
            TransportDistance::Global(_) => 200,
        }
    }

    #[test]
    fn find_push_suppliers_any_global_position_same_global_position() {
        let mut cache = SupplierCache::new();
        let supplier_coords =
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0));
        cache.apply_updates(&[CapacityUpdate {
            item_type: 42,
            available: 100,
            available_local_drones: 2,
            available_energy: 1000,
            ..base_push_capacity_update()
        }]);

        let registry = coord_registry(&[(make_station(0, 0), supplier_coords)]);
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0)),
            round_trip_energy,
            &registry,
        );
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].station, make_station(0, 0));
    }

    #[test]
    fn find_push_suppliers_any_global_position_cross_global() {
        let mut cache = SupplierCache::new();
        let supplier_coords =
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0));
        cache.apply_updates(&[CapacityUpdate {
            item_type: 42,
            available: 100,
            available_global_drones: 2,
            available_energy: 500,
            ..base_push_capacity_update()
        }]);

        let registry = coord_registry(&[(make_station(0, 0), supplier_coords)]);
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)),
            round_trip_energy,
            &registry,
        );
        assert_eq!(
            results.len(),
            1,
            "should find cross-global-position push supplier"
        );
        assert_eq!(results[0].station, make_station(0, 0));
    }

    #[test]
    fn find_push_suppliers_any_global_position_requires_global_drones_for_cross_global() {
        let mut cache = SupplierCache::new();
        let supplier_coords =
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0));
        cache.apply_updates(&[CapacityUpdate {
            item_type: 42,
            available: 100,
            available_local_drones: 2,
            available_energy: 500,
            ..base_push_capacity_update()
        }]);

        let registry = coord_registry(&[(make_station(0, 0), supplier_coords)]);
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)),
            round_trip_energy,
            &registry,
        );
        assert!(
            results.is_empty(),
            "no cross-global-position push supplier without global drones"
        );
    }

    #[test]
    fn find_push_suppliers_any_global_position_requires_energy_for_global() {
        let mut cache = SupplierCache::new();
        let supplier_coords =
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0));
        cache.apply_updates(&[CapacityUpdate {
            item_type: 42,
            available: 100,
            available_global_drones: 2,
            available_energy: 150,
            ..base_push_capacity_update()
        }]);

        let registry = coord_registry(&[(make_station(0, 0), supplier_coords)]);
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)),
            round_trip_energy,
            &registry,
        );
        assert!(
            results.is_empty(),
            "no cross-global-position push supplier with insufficient energy"
        );
    }

    #[test]
    fn find_push_suppliers_any_global_position_prefers_same_global_position() {
        let mut cache = SupplierCache::new();
        let same_world_coords =
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(50, 0));
        let cross_world_coords =
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(10, 0));
        cache.apply_updates(&[
            CapacityUpdate {
                item_type: 42,
                available: 100,
                available_local_drones: 2,
                available_energy: 1000,
                ..base_push_capacity_update()
            },
            CapacityUpdate {
                supplier: make_station(1, 0),
                item_type: 42,
                available: 100,
                available_global_drones: 2,
                available_energy: 1000,
                ..base_push_capacity_update()
            },
        ]);

        let registry = coord_registry(&[
            (make_station(0, 0), same_world_coords),
            (make_station(1, 0), cross_world_coords),
        ]);
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0)),
            round_trip_energy,
            &registry,
        );
        assert_eq!(results.len(), 2);
        assert_eq!(
            results[0].station,
            make_station(0, 0),
            "same-global-position supplier first"
        );
        assert_eq!(
            results[1].station,
            make_station(1, 0),
            "cross-global-position supplier second"
        );
    }

    #[test]
    fn scrub_for_removed_segments_drops_only_matching_suppliers() {
        let mut cache = SupplierCache::new();
        let removed_supplier = make_station(0, 0);
        let surviving_supplier = make_station(1, 0);
        cache.apply_updates(&[
            make_capacity_update(
                removed_supplier,
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(0, 0),
                0,
            ),
            make_capacity_update(
                removed_supplier,
                StationSlotId(1),
                7,
                50,
                GlobalPosition::at_origin(0, 0),
                0,
            ),
            make_capacity_update(
                surviving_supplier,
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(10, 0),
                0,
            ),
        ]);
        assert_eq!(cache.len(), 3);

        let removed: std::collections::BTreeSet<SegmentId> =
            std::iter::once(removed_supplier.segment).collect();
        // Returns the dropped-ROW count (2 rows) — the dropped station meta
        // is NOT counted (scrub-count semantics).
        let dropped = cache.scrub_for_removed_segments(&removed);
        assert_eq!(
            dropped, 2,
            "both rows on the removed segment drop (metas not counted)"
        );
        assert_eq!(cache.len(), 1);
        let registry = coord_registry(&[(surviving_supplier, GlobalPosition::at_origin(10, 0))]);
        assert!(
            cache
                .find_supplier(42, 1, GlobalPosition::at_origin(10, 0), &registry)
                .is_some_and(|c| c.station == surviving_supplier),
            "the surviving segment's supplier remains findable"
        );
    }

    /// `drop_supplier_slot_entries` (config-change scrub) drops exactly
    /// the named `(station, slot)` row regardless of item type, **leaves the
    /// station meta** (so the station's other slots stay findable), leaves
    /// sibling slots / other stations untouched, and a re-drop reports zero.
    #[test]
    fn drop_supplier_slot_entries_drops_only_the_named_slot() {
        let mut cache = SupplierCache::new();
        let station = make_station(0, 0);
        let other_station = make_station(1, 0);
        cache.apply_updates(&[
            make_capacity_update(
                station,
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(0, 0),
                0,
            ),
            make_capacity_update(
                station,
                StationSlotId(1),
                7,
                50,
                GlobalPosition::at_origin(0, 0),
                0,
            ),
            make_capacity_update(
                other_station,
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(10, 0),
                0,
            ),
        ]);
        assert_eq!(cache.len(), 3);

        let dropped = cache.drop_supplier_slot_entries(station, StationSlotId(0));
        assert_eq!(dropped, 1, "exactly the (station, slot 0) row drops");
        assert_eq!(cache.len(), 2);

        let registry = coord_registry(&[
            (station, GlobalPosition::at_origin(0, 0)),
            (other_station, GlobalPosition::at_origin(10, 0)),
        ]);
        // The station meta survives (config scrub leaves it), so the
        // station's sibling slot is still findable (its candidate joins the
        // surviving meta).
        assert!(
            cache
                .find_supplier(7, 1, GlobalPosition::at_origin(0, 0), &registry)
                .is_some_and(|c| c.station == station && c.slot == StationSlotId(1)),
            "the station's sibling slot is untouched (meta retained)"
        );
        assert!(
            cache
                .find_supplier(42, 1, GlobalPosition::at_origin(10, 0), &registry)
                .is_some_and(|c| c.station == other_station),
            "the same slot id on a different station is untouched"
        );
        assert!(
            cache
                .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
                .is_some_and(|c| c.station == other_station),
            "with the closer item-42 slot dropped, the match falls through to the farther station"
        );

        assert_eq!(
            cache.drop_supplier_slot_entries(station, StationSlotId(0)),
            0,
            "re-dropping an already-scrubbed slot reports zero"
        );
    }

    // =========================================================================
    // Per-scope stamp tests
    // =========================================================================

    fn available_of(cache: &SupplierCache, st: StationRef) -> Option<u16> {
        // The per-scope stamp fixtures stage `st` via `cap` at `cap_coords()`.
        let registry = coord_registry(&[(st, cap_coords())]);
        cache
            .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
            .map(|c| c.available)
    }

    /// A stale (older-tick) update is ignored; an equal-tick update is
    /// accepted (a `post_core` snapshot reflects the same tick's
    /// reservations and must beat a decrement stamped that tick).
    #[test]
    fn stale_update_ignored_equal_tick_accepted() {
        let mut cache = SupplierCache::new();
        let st = make_station(0, 0);
        cache.apply_updates(&[cap(st, 100, 2, 1000, 5)]);
        assert_eq!(available_of(&cache, st), Some(100));

        cache.apply_updates(&[cap(st, 40, 2, 1000, 3)]);
        assert_eq!(
            available_of(&cache, st),
            Some(100),
            "older-tick update ignored"
        );

        cache.apply_updates(&[cap(st, 70, 2, 1000, 5)]);
        assert_eq!(
            available_of(&cache, st),
            Some(70),
            "equal-tick update accepted"
        );

        cache.apply_updates(&[cap(st, 55, 2, 1000, 6)]);
        assert_eq!(
            available_of(&cache, st),
            Some(55),
            "fresher update accepted"
        );
    }

    /// Scope-split: a snapshot fresh for the slot row but stale for the
    /// station drone meta updates cargo while HOLDING the anticipated drone
    /// decrement (the scope-split churn vector) — and energy updates on its
    /// own fresh clock.
    #[test]
    fn scope_split_merge_holds_drones_while_updating_cargo() {
        let mut cache = SupplierCache::new();
        let st = make_station(0, 0);
        cache.apply_updates(&[cap(st, 100, 2, 1000, 5)]);
        // PUSH drone decrement: drones land at dispatch_tick = 10 (future).
        cache.decrement_drone_availability(st, TransportMode::Local, 10);

        // Snapshot at tick 7: FRESH for the row (7 >= 5) but STALE for the
        // drone meta (7 < 10) — it re-advertises drones=2 (reservoir hasn't
        // moved) while a belt has drained cargo to 80.
        cache.apply_updates(&[cap(st, 80, 2, 900, 7)]);

        let registry = coord_registry(&[(st, cap_coords())]);
        let c = cache
            .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
            .unwrap();
        assert_eq!(c.available, 80, "cargo updates on the fresh row");
        assert_eq!(
            c.available_local_drones, 1,
            "the anticipated drone decrement is NOT resurrected by the stale-for-drones snapshot"
        );
        assert_eq!(
            c.available_energy, 900,
            "energy updates on its own fresh clock"
        );
    }

    /// New-row inherit: a sibling slot's first-sighting snapshot inserts the
    /// row but does NOT disturb the station's anticipated drone meta
    /// (the new-row-insert vector — station anticipation survives row insertion).
    #[test]
    fn new_sibling_row_does_not_disturb_anticipated_station_meta() {
        let mut cache = SupplierCache::new();
        let st = make_station(0, 0);
        cache.apply_updates(&[cap(st, 100, 2, 1000, 5)]);
        cache.decrement_drone_availability(st, TransportMode::Local, 10); // drones 2 -> 1, stamp 10

        // A sibling slot's FIRST snapshot at tick 7 (stale for the drone
        // meta): inserts the row but must not overwrite the anticipated
        // station drone count.
        cache.apply_updates(&[CapacityUpdate {
            slot_id: StationSlotId(1),
            ..cap(st, 50, 2, 1000, 7)
        }]);

        assert_eq!(cache.len(), 2, "the sibling row is inserted");
        let registry = coord_registry(&[(st, cap_coords())]);
        let c = cache
            .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
            .unwrap();
        assert_eq!(
            c.available_local_drones, 1,
            "the sibling row insert leaves the anticipated station drone decrement intact"
        );
    }

    /// Tombstone lifecycle: decrement -> 0 keeps a stamped zero row; a stale
    /// snapshot cannot resurrect it; a fresh positive snapshot refreshes it;
    /// a fresh zero snapshot removes it.
    #[test]
    fn decrement_tombstone_lifecycle() {
        let mut cache = SupplierCache::new();
        let st = make_station(0, 0);
        cache.apply_updates(&[cap(st, 50, 2, 1000, 5)]);

        cache.decrement_capacity(42, st, StationSlotId(0), 50, 6); // stamp -> 6
        assert_eq!(cache.len(), 1, "zeroed row kept as a stamped tombstone");
        assert!(
            available_of(&cache, st).is_none(),
            "find skips the tombstone"
        );

        // Stale snapshot (tick 5 < stamp 6) cannot resurrect it.
        cache.apply_updates(&[cap(st, 50, 2, 1000, 5)]);
        assert!(
            available_of(&cache, st).is_none(),
            "stale snapshot does not resurrect"
        );

        // Fresh positive snapshot (tick 6 >= stamp 6) refreshes it.
        cache.apply_updates(&[cap(st, 30, 2, 1000, 6)]);
        assert_eq!(
            available_of(&cache, st),
            Some(30),
            "fresh equal-tick snapshot refreshes"
        );

        // Decrement again, then a fresh zero snapshot removes the row.
        cache.decrement_capacity(42, st, StationSlotId(0), 30, 7);
        assert_eq!(cache.len(), 1);
        cache.apply_updates(&[cap(st, 0, 2, 1000, 8)]);
        assert_eq!(
            cache.len(),
            0,
            "a fresh zero snapshot removes the row outright"
        );
    }

    /// The find-path zero-guard skips a zero tombstone even at `min_qty == 0`
    /// (the zero-quantity-flight edge).
    #[test]
    fn find_skips_zero_row_even_with_min_qty_zero() {
        let mut cache = SupplierCache::new();
        let st = make_station(0, 0);
        cache.apply_updates(&[cap(st, 10, 2, 1000, 5)]);
        cache.decrement_capacity(42, st, StationSlotId(0), 10, 6); // zero tombstone

        let registry = coord_registry(&[(st, cap_coords())]);
        assert!(
            cache
                .find_supplier(42, 0, GlobalPosition::at_origin(0, 0), &registry)
                .is_none(),
            "min_qty 0 must not match a zero tombstone"
        );
        assert!(
            cache
                .find_suppliers_sorted(42, 0, GlobalPosition::at_origin(0, 0), &registry)
                .is_empty()
        );
        // GH #166: `has_supplier` must agree with `find_*.is_some()` on the
        // `min_qty == 0` tombstone edge (its `available > 0` gate mirrors
        // `candidate()`'s tombstone rejection).
        assert!(
            !cache.has_supplier(42, 0),
            "has_supplier(min_qty=0) rejects a zero tombstone, like find_*",
        );
    }

    /// The candidate join carries the slot row (`available`) + the station
    /// meta (drones / energy) + the registry-sourced coordinates.
    #[test]
    fn find_joins_row_and_station_meta() {
        let mut cache = SupplierCache::new();
        let st = make_station(0, 0);
        cache.apply_updates(&[cap(st, 80, 3, 777, 5)]);

        let registry = coord_registry(&[(st, cap_coords())]);
        let c = cache
            .find_supplier(42, 1, GlobalPosition::at_origin(0, 0), &registry)
            .unwrap();
        assert_eq!(c.station, st);
        assert_eq!(c.slot, StationSlotId(0));
        assert_eq!(c.available, 80); // row
        assert_eq!(c.available_local_drones, 3); // meta
        assert_eq!(c.available_energy, 777); // meta
        assert_eq!(c.coordinates, cap_coords()); // registry (GH #166)
    }

    /// The fresh/stamp comparison is wrapping-aware at the `Ticks` boundary:
    /// a tick that wrapped past `Ticks::MAX` is treated as later, and a
    /// pre-wrap tick as older.
    #[test]
    fn stamp_comparison_wraps_at_ticks_boundary() {
        let mut cache = SupplierCache::new();
        let st = make_station(0, 0);
        let near_max = Ticks::MAX - 5;
        cache.apply_updates(&[cap(st, 100, 2, 1000, near_max)]);

        // near_max + 10 wraps to tick 4 — still "after" near_max under serial
        // comparison, so it is accepted.
        cache.apply_updates(&[cap(st, 60, 2, 1000, 4)]);
        assert_eq!(
            available_of(&cache, st),
            Some(60),
            "wrapped-around later tick accepted"
        );

        // A pre-wrap tick (near_max - 1) is older than the current stamp (4).
        cache.apply_updates(&[cap(st, 20, 2, 1000, near_max - 1)]);
        assert_eq!(
            available_of(&cache, st),
            Some(60),
            "pre-wrap older tick ignored"
        );
    }

    /// GH #166: the coord-free `has_supplier` existence check returns the
    /// identical boolean to the pre-#166
    /// `find_supplier_any_global_position(..).is_some()` across same-world,
    /// cross-world, no-supplier, and below-min fixtures — the property that
    /// lets per-segment demand-gen drop its (now registry-resident) coords.
    #[test]
    fn has_supplier_matches_find_any_global_position_is_some() {
        let same = make_station(0, 0);
        let cross = make_station(1, 0);
        let demander = GlobalPosition::at_origin(0, 0);
        // `same` shares the demander's world; `cross` is in another world.
        let same_coords = GlobalPosition::at_origin(5, 0);
        let cross_coords = GlobalPosition::new(WorldCoords::new(9, 0, 0), LocalCoords::new(0, 0));

        let mut cache = SupplierCache::new();
        cache.apply_updates(&[
            make_capacity_update(same, StationSlotId(0), 42, 100, same_coords, 0),
            make_capacity_update(cross, StationSlotId(0), 7, 100, cross_coords, 0),
        ]);
        let registry = coord_registry(&[(same, same_coords), (cross, cross_coords)]);

        // item 42: only the SAME-world supplier. item 7: only the CROSS-world
        // supplier. item 99: none. (42, 200): available below min_qty.
        for (item, min_qty) in [(42u16, 1u16), (7, 1), (99, 1), (42, 200)] {
            assert_eq!(
                cache.has_supplier(item, min_qty),
                cache
                    .find_supplier_any_global_position(item, min_qty, demander, &registry)
                    .is_some(),
                "has_supplier disagrees with find_*.is_some() for (item={item}, min={min_qty})",
            );
        }
        assert!(cache.has_supplier(42, 1), "same-world supplier exists");
        assert!(cache.has_supplier(7, 1), "cross-world supplier exists");
        assert!(!cache.has_supplier(99, 1), "no supplier for item 99");
        assert!(!cache.has_supplier(42, 200), "available below min_qty");
    }
}
