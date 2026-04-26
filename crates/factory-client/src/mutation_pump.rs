//! Tick-pump free functions operating on disjoint borrows.
//!
//! [`apply_scheduled_mutations_impl`] and [`apply_scheduled_power_topology_impl`]
//! are Phase-1 pumps: they advance `&mut Universe` and push the resulting
//! commits into a [`CommitBatch`] without touching [`ClientServices`] — the
//! render caches stay readable during sim advance. Phase-2 application of
//! those commits runs via [`apply_commit_batch`] (or `apply_commit_cache_effects_impl`
//! for single-mutation flows), which borrows `&Universe + &mut ClientServices`.

use std::collections::{BTreeMap, HashMap, HashSet};

use factory_core::world::Universe;
use factory_core::world::apply_power_topology_ops;
use factory_core::world::mutation::{CommitResult, RecipeChangeInfo};
use factory_protocol::ScheduledMutationHandle;
use factory_protocol::mutation::{
    IdMappings, MutationOp, MutationScheduled, apply_ops_to_mutation,
};
use factory_protocol::power_topology::PowerTopologyScheduled;
use factory_protocol::resolver::resolve_cross_batch_refs;
use factory_types::{FactoryId, FluidTankRef, SegmentId, Ticks};

use crate::commit_batch::CommitBatch;
use crate::entity_cache::SyncFromSegment;
use crate::services::ClientServices;

/// Prune render caches in response to a `CommitResult`: removes cache entries
/// for removed belts/factories/tanks and invalidates buffer caches for
/// resized factories.
fn prune_commit_caches(
    universe: &Universe,
    services: &mut ClientServices,
    segment_id: SegmentId,
    commit: &CommitResult,
) {
    // Belts: route through `unobserve_belt` so `belt_observations` is cleaned
    // alongside `belt_caches`. `BeltId` slots are reused by tombstoned SoA
    // arrays; if a removed belt's id stays in the observation set, a reused
    // slot's new belt would be silently observed.
    for &belt_id in &commit.removed_belts {
        services.unobserve_belt(segment_id, belt_id);
    }
    if !commit.removed_factories.is_empty() {
        if let Some(cache) = services.factory_cache_mut(segment_id) {
            for &factory_id in &commit.removed_factories {
                cache.unobserve(factory_id);
            }
            cache.cleanup_stale();
        }
        if let Some(cache) = services.fluid_buffer_cache_mut(segment_id) {
            for &factory_id in &commit.removed_factories {
                cache.unobserve(factory_id);
            }
            cache.cleanup_stale();
        }
    }
    for &factory_id in &commit.removed_factories {
        services.invalidate_factory_buffer_cache(segment_id, factory_id);
    }
    // Fluid tanks: same slot-reuse concern as belts. `FluidTankId` is a
    // tombstoned narrow index; a stale `FluidTankRef` in the per-world
    // observed-tanks Vec would silently observe the next tank allocated in
    // the freed slot. Route through `unobserve_fluid_tank` for the tank's
    // owning world.
    if !commit.removed_tanks.is_empty()
        && let Some(world_id) = universe.world_for_segment(segment_id)
    {
        for &(tank_id, _) in &commit.removed_tanks {
            let tank_ref = FluidTankRef::new(segment_id, tank_id);
            services.unobserve_fluid_tank(world_id, tank_ref);
        }
    }
    for change in &commit.recipe_changes {
        match change {
            RecipeChangeInfo::BufferResize { factory, .. } => {
                services.invalidate_factory_buffer_cache(segment_id, *factory);
            }
            RecipeChangeInfo::FluidBufferResize { factory, .. } => {
                services.invalidate_factory_buffer_cache(segment_id, *factory);
            }
            _ => {}
        }
    }
    // Stations: same slot-reuse concern as belts/tanks. `StationId` is a
    // tombstoned narrow index; route through `unobserve_station` so a reused
    // slot's new station can't be silently observed.
    for &station_id in &commit.removed_stations {
        services.unobserve_station(segment_id, station_id);
    }
    // Routers: same slot-reuse concern as stations. `RouterId` is a
    // tombstoned narrow index; route through `unobserve_router` so a reused
    // slot's new router can't be silently observed.
    for &router_id in &commit.removed_routers {
        services.unobserve_router(segment_id, router_id);
    }
    // Storages: same slot-reuse concern. `StorageId` is a tombstoned narrow
    // index; route through `unobserve_storage` so a reused slot's new storage
    // can't be silently observed.
    for &storage_id in &commit.removed_storages {
        services.unobserve_storage(segment_id, storage_id);
    }
}

/// Apply cache-effect consequences of a `CommitResult`. Exposed
/// `pub(crate)` for:
/// - [`apply_commit_batch`] (Phase 2 batch application of Phase 1 commits),
/// - `ClientView::mutate_segment` (one-shot segment mutations that apply
///   caches inline), and
/// - the world-facade direct `mutate_segment` path.
///
/// Reads `segment.current_tick()` for fluid-buffer-resize sync stamps.
/// Callers are responsible for the timing: pre-`Universe::run` callers
/// stamp at the segment's last execution tick, post-run callers stamp at
/// the segment's most recent run tick. The post-tick `sync_entities`
/// re-stamps any segment in `executed_bitmap` / `satisfaction_changed_bitmap`,
/// so the difference is observable only for segments mutated this tick that
/// don't appear in either bitmap.
pub(crate) fn apply_commit_cache_effects_impl(
    universe: &Universe,
    services: &mut ClientServices,
    segment_id: SegmentId,
    commit: &CommitResult,
) {
    prune_commit_caches(universe, services, segment_id, commit);
    apply_dirty_factory_effects(universe, services, segment_id);
}

/// Same-frame coherency: walk the segment's `dirty_factories_bitmap` for any
/// factory mutated this tick (buffer push/pull, recipe resize, etc.) and sync
/// both the factory cache and its piggybacking fluid-buffer cache. Used
/// internally by [`apply_commit_cache_effects_impl`] but ALSO callable
/// directly from non-`mutate_segment` paths (e.g. `factory_buffer_push`,
/// `factory_buffer_pull`) that bypass the commit pipeline. Replaces the
/// bespoke `RecipeChangeInfo::FluidBufferResize` walk that lived here —
/// `mark_factory_dirty` fires from every factory-state mutation site, so the
/// bitmap is the unified signal.
///
/// Bits are intentionally NOT cleared here. `sync_entities` (running later
/// via `post_tick_sync`) reads the bitmap and clears it. The double-read is
/// a bounded cost (O(dirty)) and keeps this hook simple — it doesn't need
/// to know whether more bits will be added between now and `sync_entities`.
pub(crate) fn apply_dirty_factory_effects(
    universe: &Universe,
    services: &mut ClientServices,
    segment_id: SegmentId,
) {
    let Some(segment_arc) = universe.segment(segment_id) else {
        return;
    };
    let segment = segment_arc.lock().expect("segment lock poisoned");
    let dirty = segment.dirty_factories_bitmap();
    if !dirty.any() {
        return;
    }
    let tick = segment.current_tick();

    // Factory cache.
    if let Some(cache) = services.factory_cache_mut(segment_id) {
        for idx in dirty.iter_set_bits() {
            let id = FactoryId::new(idx as u16);
            if cache.is_observed(id) {
                let entry = cache.get_or_create(id);
                if !entry.sync_from_segment(id, &segment, tick) {
                    cache.remove(id);
                    cache.unobserve(id);
                }
            }
        }
    }
    // Fluid buffer cache (piggybacks on factory dirty signal — keyed by
    // FactoryId, so any factory dirty for cache sync also implies its
    // fluid buffers may have changed).
    if let Some(cache) = services.fluid_buffer_cache_mut(segment_id) {
        for idx in dirty.iter_set_bits() {
            let id = FactoryId::new(idx as u16);
            if cache.is_observed(id) {
                let entry = cache.get_or_create(id);
                if !entry.sync_from_segment(id, &segment, tick) {
                    cache.remove(id);
                    cache.unobserve(id);
                }
            }
        }
    }
}

/// Phase 2: apply a [`CommitBatch`] to the render caches. Borrows
/// `&Universe + &mut ClientServices` — disjoint from the Phase 1 sim-advance
/// borrow shape (`&mut Universe + &mut SimState`).
pub(crate) fn apply_commit_batch(
    universe: &Universe,
    services: &mut ClientServices,
    batch: &CommitBatch,
) {
    for (segment_id, commit) in &batch.segment_commits {
        apply_commit_cache_effects_impl(universe, services, *segment_id, commit);
    }
    for (world_id, factories) in &batch.power_topology_commits {
        services.sync_factory_caches_batch(universe, *world_id, factories);
    }
}

/// Drop entries from `handle_mappings` whose `apply_at_tick +
/// LIVENESS_TIMEOUT_TICKS < current_tick`. The retention window matches
/// the server's liveness-timeout disconnect window, so anything older
/// can't be reached by any still-connected participant's in-flight
/// cross-batch ref.
fn gc_handle_mappings(
    handle_mappings: &mut HashMap<ScheduledMutationHandle, IdMappings>,
    apply_ticks: &mut HashMap<ScheduledMutationHandle, Ticks>,
    current_tick: Ticks,
) {
    let cutoff = factory_protocol::handle_retention_cutoff(current_tick);
    if cutoff == 0 {
        // Current tick is still within the retention window from
        // `tick = 0`; nothing is old enough to drop yet.
        return;
    }
    apply_ticks.retain(|handle, apply_at_tick| {
        let keep = *apply_at_tick >= cutoff;
        if !keep {
            handle_mappings.remove(handle);
        }
        keep
    });
}

/// Drain all entries in `scheduled` whose key is `<= apply_tick`.
///
/// Ordinary case: exactly the `apply_tick` bucket fires. But if snapshot
/// rehydration plants a request at `apply_at_tick = N` while the client
/// universe is already past `N` (possible after a resync race), the entry
/// would be orphaned by a plain `scheduled.remove(&apply_tick)`. We
/// range-drain instead and warn on strictly-past entries — they still run
/// at `apply_tick`, which is the closest we can do without time-travel.
fn drain_due_scheduled<T>(
    scheduled: &mut BTreeMap<Ticks, Vec<T>>,
    apply_tick: Ticks,
    kind: &'static str,
) -> Vec<T> {
    let due_ticks: Vec<Ticks> = scheduled.range(..=apply_tick).map(|(&t, _)| t).collect();
    let mut out = Vec::new();
    for t in due_ticks {
        if let Some(v) = scheduled.remove(&t) {
            if t < apply_tick {
                tracing::warn!(
                    "Client draining stale scheduled {kind} planted at tick {t} (now applying at {apply_tick}); \
                     likely a snapshot-rehydration race",
                );
            }
            out.extend(v);
        }
    }
    out
}

/// Drain any mutations scheduled to apply at the next tick boundary.
///
/// Phase 1: advances `&mut Universe`, collects per-segment [`CommitResult`]s
/// into `batch.segment_commits`. Does NOT touch [`ClientServices`] — cache
/// effects are applied in Phase 2 via [`apply_commit_batch`].
///
/// Runs the `factory-protocol` cross-batch resolver against the client's
/// own `handle_mappings` mirror before forwarding each op to the builder
/// — matches the server's pre-apply resolver pass. On a successful
/// commit, the resulting `IdMappings` is inserted into `handle_mappings`
/// keyed by the mutation's handle, so any subsequent batch in this
/// session that cites that handle via `PendingInScheduled` can resolve.
pub(crate) fn apply_scheduled_mutations_impl(
    universe: &mut Universe,
    scheduled: &mut BTreeMap<Ticks, Vec<MutationScheduled>>,
    handle_mappings: &mut HashMap<ScheduledMutationHandle, IdMappings>,
    apply_ticks: &mut HashMap<ScheduledMutationHandle, Ticks>,
    request_to_handle: &mut HashMap<u64, ScheduledMutationHandle>,
    batch: &mut CommitBatch,
) {
    let apply_tick = universe.current_tick() + 1;

    // GC `handle_mappings` entries that are too old to be referenced by
    // any still-in-flight batch. The retention window matches
    // [`factory_protocol::LIVENESS_TIMEOUT_TICKS`] — the same bound the
    // server uses to disconnect silent clients; anything older is
    // unreachable because the owning participant has already been
    // declared drifted. Runs before the drain so we don't hang on to
    // mappings past the moment their referrer could plausibly apply.
    gc_handle_mappings(handle_mappings, apply_ticks, apply_tick);

    let mutations = drain_due_scheduled(scheduled, apply_tick, "mutations");
    if mutations.is_empty() {
        return;
    }

    for mutation in mutations {
        let segment_id = mutation.segment_id;
        let handle = mutation.handle;
        let request_id = mutation.request_id;
        // Drop the request_id → handle mapping — the scheduled entry
        // has terminally transitioned and a later `cancel(request_id)`
        // would silently hit the server's already-applied branch.
        request_to_handle.remove(&request_id);
        let mut operations = mutation.operations;

        // Cross-batch resolver pre-pass. Rewrites refs in place; uses
        // the bare-map `HandleMappingLookup` impl on
        // `HashMap<Handle, IdMappings>` so the mutable inserts after
        // apply don't overlap a borrow of the full bookkeeping struct.
        let unresolved_failures = resolve_cross_batch_refs(&mut operations, &*handle_mappings);
        let unresolved_op_indices: HashSet<usize> = unresolved_failures
            .iter()
            .map(|(idx, _)| *idx as usize)
            .collect();

        // Wire-validation pre-pass — mirror server's
        // `collect_wire_validation_failures` + `stale_op_indices` filter
        // (`crates/factory-server/src/lib.rs` `apply_single_mutation`).
        // Without this, stale `Existing { id, generation }` refs the
        // server filters would reach the client's builder, whose
        // `From<FooIdRef> for BuilderFooRef` drops the generation claim
        // — applying to a reused slot and silently diverging state
        // from the server. Load-bearing for lockstep.
        let wire_failures = factory_protocol::mutation::collect_wire_validation_failures(
            universe,
            segment_id,
            &operations,
        );
        if wire_failures.iter().any(|e| {
            matches!(
                e,
                factory_protocol::mutation::WireValidationError::SegmentMissing
            )
        }) {
            tracing::warn!(
                "Client mutation request_id={request_id}: segment {segment_id:?} missing at apply time",
            );
            continue;
        }
        let stale_op_indices: HashSet<usize> = wire_failures
            .iter()
            .filter_map(|e| match e {
                factory_protocol::mutation::WireValidationError::StaleRef { op_index, .. } => {
                    Some(*op_index)
                }
                factory_protocol::mutation::WireValidationError::SegmentMissing => None,
            })
            .collect();

        let effective_ops: Vec<MutationOp> = operations
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !unresolved_op_indices.contains(i) && !stale_op_indices.contains(i))
            .map(|(_, op)| op)
            .collect();

        if !unresolved_failures.is_empty() || !stale_op_indices.is_empty() {
            tracing::warn!(
                "Client filter: request_id={} handle={:?} dropped {} unresolved + {} stale-ref ops",
                request_id,
                handle,
                unresolved_failures.len(),
                stale_op_indices.len(),
            );
        }

        let result = universe.mutate_segment(segment_id, |m| {
            apply_ops_to_mutation(m, &effective_ops);
        });

        match result {
            Some(Ok(commit)) => {
                tracing::debug!(
                    "Client applied mutation request_id={request_id} on segment {segment_id:?} at tick {apply_tick}",
                );
                let id_mappings = factory_protocol::mutation::build_id_mappings(&commit);
                handle_mappings.insert(handle, id_mappings);
                apply_ticks.insert(handle, apply_tick);
                batch.segment_commits.push((segment_id, commit));
            }
            Some(Err(cf)) => {
                // Partial commit: some ops committed, others failed.
                // The committed part still populates `handle_mappings`
                // so later cross-batch refs resolve — mirrors the
                // server's behavior of building `id_mappings` from the
                // partial `CommitResult`.
                tracing::warn!(
                    "Client mutation request_id={request_id} committed partially: {} failures",
                    cf.failures.len(),
                );
                let id_mappings = factory_protocol::mutation::build_id_mappings(&cf.partial_result);
                handle_mappings.insert(handle, id_mappings);
                apply_ticks.insert(handle, apply_tick);
                batch.segment_commits.push((segment_id, cf.partial_result));
            }
            None => {
                tracing::warn!(
                    "Client mutation request_id={request_id}: segment {segment_id:?} not found",
                );
            }
        }
    }
}

/// Drain power-topology requests scheduled to apply at the next tick
/// boundary. Sibling to [`apply_scheduled_mutations_impl`] for the
/// power-topology wire family.
///
/// Phase 1: advances `&mut Universe`, pushes per-world `(world_id,
/// affected_factories)` entries into `batch.power_topology_commits`. Cache
/// sync runs in Phase 2 via [`apply_commit_batch`].
pub(crate) fn apply_scheduled_power_topology_impl(
    universe: &mut Universe,
    scheduled: &mut BTreeMap<Ticks, Vec<PowerTopologyScheduled>>,
    request_to_handle: &mut HashMap<u64, ScheduledMutationHandle>,
    batch: &mut CommitBatch,
) {
    let apply_tick = universe.current_tick() + 1;
    let requests = drain_due_scheduled(scheduled, apply_tick, "power-topology requests");
    if requests.is_empty() {
        return;
    }

    for req in &requests {
        request_to_handle.remove(&req.request_id);
        let Some(mut world_mut) = universe.world_mut(req.world_id) else {
            tracing::warn!(
                "Client power-topology request_id={}: world {:?} not found at tick {}",
                req.request_id,
                req.world_id,
                apply_tick,
            );
            continue;
        };
        let result = apply_power_topology_ops(&mut world_mut, &req.ops);
        tracing::debug!(
            "Client applied power-topology request_id={} on world {:?} at tick {} ({} failures)",
            req.request_id,
            req.world_id,
            apply_tick,
            result.op_failures.len(),
        );
        if !result.affected_factories.is_empty() {
            batch
                .power_topology_commits
                .push((req.world_id, result.affected_factories));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drain_due_fires_exact_tick() {
        let mut map: BTreeMap<Ticks, Vec<u32>> = BTreeMap::new();
        map.insert(10, vec![1, 2]);
        let out = drain_due_scheduled(&mut map, 10, "test");
        assert_eq!(out, vec![1, 2]);
        assert!(map.is_empty());
    }

    #[test]
    fn drain_due_skips_future_ticks() {
        let mut map: BTreeMap<Ticks, Vec<u32>> = BTreeMap::new();
        map.insert(10, vec![1]);
        map.insert(20, vec![2]);
        let out = drain_due_scheduled(&mut map, 10, "test");
        assert_eq!(out, vec![1]);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get(&20), Some(&vec![2]));
    }

    #[test]
    fn drain_due_also_fires_stale_entries() {
        // Simulates the D7 scenario: an entry was planted at tick 5 but the
        // pump didn't run until the local universe was at tick 10+1. The
        // stale entry must still drain (or it orphans) and fire alongside
        // the current bucket.
        let mut map: BTreeMap<Ticks, Vec<u32>> = BTreeMap::new();
        map.insert(5, vec![100]);
        map.insert(11, vec![200]);
        let out = drain_due_scheduled(&mut map, 11, "test");
        assert_eq!(out, vec![100, 200]);
        assert!(map.is_empty());
    }

    #[test]
    fn drain_due_empty_returns_empty_and_leaves_map_untouched() {
        let mut map: BTreeMap<Ticks, Vec<u32>> = BTreeMap::new();
        map.insert(20, vec![1]);
        let out = drain_due_scheduled(&mut map, 10, "test");
        assert!(out.is_empty());
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn gc_handle_mappings_keeps_recent_and_drops_stale() {
        let mut mappings: HashMap<ScheduledMutationHandle, IdMappings> = HashMap::new();
        let mut apply_ticks: HashMap<ScheduledMutationHandle, Ticks> = HashMap::new();
        let recent = ScheduledMutationHandle::new(1, 1);
        let stale = ScheduledMutationHandle::new(1, 2);
        mappings.insert(recent, IdMappings::default());
        apply_ticks.insert(recent, 700);
        mappings.insert(stale, IdMappings::default());
        apply_ticks.insert(stale, 100);

        // current_tick = 800; cutoff = 800 - 480 = 320. Stale (100) < 320
        // is dropped; recent (700) >= 320 is kept.
        gc_handle_mappings(&mut mappings, &mut apply_ticks, 800);
        assert!(mappings.contains_key(&recent));
        assert!(!mappings.contains_key(&stale));
        assert!(apply_ticks.contains_key(&recent));
        assert!(!apply_ticks.contains_key(&stale));
    }

    #[test]
    fn gc_handle_mappings_early_tick_keeps_everything() {
        let mut mappings: HashMap<ScheduledMutationHandle, IdMappings> = HashMap::new();
        let mut apply_ticks: HashMap<ScheduledMutationHandle, Ticks> = HashMap::new();
        let h = ScheduledMutationHandle::new(1, 1);
        mappings.insert(h, IdMappings::default());
        apply_ticks.insert(h, 10);

        // current_tick = 100 < LIVENESS_TIMEOUT_TICKS = 480; nothing
        // should be dropped (cutoff saturating_sub to 0).
        gc_handle_mappings(&mut mappings, &mut apply_ticks, 100);
        assert!(mappings.contains_key(&h));
    }
}
