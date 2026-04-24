//! Tick-pump free functions operating on disjoint `&mut Universe` and
//! `&mut ClientServices` borrows.
//!
//! These live outside `ClientView` because they need simultaneous `&mut`
//! access to `Universe`, `ClientServices`, and (for the scheduled-mutation
//! drain) `&mut BTreeMap<Ticks, Vec<MutationScheduled>>`. A method on
//! `ClientView` that took all three through a single `&mut self` reborrow
//! would force one coarse borrow instead of three disjoint ones, so the
//! logic is exposed here as free functions that callers invoke with
//! already-split borrows.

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
}

/// Apply cache-effect consequences of a `CommitResult`. Exposed
/// `pub(crate)` so the listen-host path can route server-originated
/// commits back into the client cache without duplicating the logic here.
pub(crate) fn apply_commit_cache_effects_impl(
    universe: &mut Universe,
    services: &mut ClientServices,
    segment_id: SegmentId,
    commit: &CommitResult,
) {
    prune_commit_caches(universe, services, segment_id, commit);

    let fluid_resized: Vec<FactoryId> = commit
        .recipe_changes
        .iter()
        .filter_map(|change| match change {
            RecipeChangeInfo::FluidBufferResize { factory, .. } => Some(*factory),
            _ => None,
        })
        .collect();
    if !fluid_resized.is_empty()
        && let Some(segment_arc) = universe.segment(segment_id)
    {
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        if let Some(cache) = services.fluid_buffer_cache_mut(segment_id) {
            for &factory_id in &fluid_resized {
                if cache.is_observed(factory_id) {
                    let entry = cache.get_or_create(factory_id);
                    entry.sync(factory_id, &segment, tick);
                }
            }
        }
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
/// Called from `ClientView::tick_local` before the local universe runs so
/// the mutations are applied at their scheduled tick.
///
/// Runs the `factory-protocol` cross-batch resolver against the client's
/// own `handle_mappings` mirror before forwarding each op to the builder
/// — matches the server's pre-apply resolver pass. On a successful
/// commit, the resulting `IdMappings` is inserted into `handle_mappings`
/// keyed by the mutation's handle, so any subsequent batch in this
/// session that cites that handle via `PendingInScheduled` can resolve.
pub(crate) fn apply_scheduled_mutations_impl(
    universe: &mut Universe,
    services: &mut ClientServices,
    scheduled: &mut BTreeMap<Ticks, Vec<MutationScheduled>>,
    handle_mappings: &mut HashMap<ScheduledMutationHandle, IdMappings>,
    apply_ticks: &mut HashMap<ScheduledMutationHandle, Ticks>,
    request_to_handle: &mut HashMap<u64, ScheduledMutationHandle>,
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
        // from the server. Load-bearing for Path A lockstep.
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
                apply_commit_cache_effects_impl(universe, services, segment_id, &commit);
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
                apply_commit_cache_effects_impl(universe, services, segment_id, &cf.partial_result);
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
/// Applies ops in order via [`apply_power_topology_ops`] and runs
/// `sync_factory_caches_batch` on the affected factories so client-side
/// render caches observe the post-apply power state.
pub(crate) fn apply_scheduled_power_topology_impl(
    universe: &mut Universe,
    services: &mut ClientServices,
    scheduled: &mut BTreeMap<Ticks, Vec<PowerTopologyScheduled>>,
    request_to_handle: &mut HashMap<u64, ScheduledMutationHandle>,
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
        // Resync factory caches for any factory whose power state may
        // have changed. The sync is a no-op for factories that aren't
        // currently observed.
        if !result.affected_factories.is_empty() {
            services.sync_factory_caches_batch(universe, req.world_id, &result.affected_factories);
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
