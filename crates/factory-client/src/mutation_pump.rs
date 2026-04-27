//! Tick-pump free functions operating on disjoint borrows.
//!
//! [`apply_scheduled_mutations_impl`] and [`apply_scheduled_power_topology_impl`]
//! are Phase-1 pumps: they advance `&mut Universe` and discard the
//! resulting `CommitResult` after extracting cross-batch id mappings —
//! render-cache sync is fully bitmap-driven (Phase 2 reads
//! [`Segment::cache_tracking`][factory_core::world::Segment::cache_tracking],
//! the per-segment [`CacheTracking`][factory_core::utils::CacheTracking]
//! substruct that bundles every dirty / removed / buffer-ids-changed
//! signal). Single-mutation cache-sync flows go through
//! [`apply_commit_cache_effects_impl`] for same-frame coherency outside
//! the tick pipeline; that helper now ignores the `CommitResult` and
//! routes through the same bitmap walk.

use std::collections::{BTreeMap, HashMap, HashSet};

use factory_core::world::Universe;
use factory_core::world::apply_power_topology_ops;
use factory_core::world::mutation::CommitResult;
use factory_protocol::ScheduledMutationHandle;
use factory_protocol::mutation::{
    IdMappings, MutationOp, MutationScheduled, apply_ops_to_mutation,
};
use factory_protocol::power_topology::PowerTopologyScheduled;
use factory_protocol::resolver::resolve_cross_batch_refs;
use factory_types::{SegmentId, Ticks};

use crate::services::ClientServices;

/// Apply cache-effect consequences of a single-mutation commit.
///
/// Pure same-frame coherency hook: locks the segment, walks every
/// `CacheTracking` bitmap (dirty + removed + buffer-ids-changed)
/// populated by the mutation, and syncs the matching cache entries.
/// Used by `ClientView::mutate_segment` and the world-facade direct
/// `mutate_segment` path. The full tick path (`tick_sim` →
/// `sync_render_caches`) doesn't use this — `post_tick_sync` walks the
/// same bitmaps once per segment for every tick.
///
/// `_commit` is unused: every cache-relevant signal is now bitmap-driven
/// (removals, dirty marks, buffer-ID changes). Kept in the signature so
/// the public `ClientView::apply_commit_cache_effects` API stays
/// backwards-compatible — callers who already have a `&CommitResult` in
/// hand don't have to change their call sites.
pub(crate) fn apply_commit_cache_effects_impl(
    universe: &Universe,
    services: &mut ClientServices,
    segment_id: SegmentId,
    _commit: &CommitResult,
) {
    apply_dirty_segment_effects(universe, services, segment_id);
}

/// Same-frame coherency: lock `segment_id` and walk the segment's full
/// bitmap suite, syncing the corresponding factory / fluid-buffer /
/// router / storage / station / belt cache entries plus pruning any
/// tombstoned observations. Used by:
/// - [`apply_commit_cache_effects_impl`] (after every commit), and
/// - direct-mutation paths in `world.rs` (`factory_buffer_push`,
///   `storage_*`, `set_storage_*`, `set_station_*`, `station_slot_*`,
///   `*_station_drones`, `set_station_coords`) that bypass the commit
///   pipeline.
///
/// Bits are intentionally NOT cleared here. `sync_entities` (running later
/// via `post_tick_sync`) reads the bitmaps and clears them via
/// `Segment::clear_dirty_bitmaps`. The double-read is bounded (O(dirty))
/// and keeps this hook simple — it doesn't need to know whether more bits
/// will be added between now and `sync_entities`.
pub(crate) fn apply_dirty_segment_effects(
    universe: &Universe,
    services: &mut ClientServices,
    segment_id: SegmentId,
) {
    let Some(segment_arc) = universe.segment(segment_id) else {
        return;
    };
    let segment = segment_arc.lock().expect("segment lock poisoned");
    let tick = segment.current_tick();
    let world_id = universe.world_for_segment(segment_id);
    services.apply_dirty_caches(world_id, &segment, tick);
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
            // The CommitResult itself is no longer collected — cache sync is
            // bitmap-driven via segment.sync_dirty_* / sync_removed_*. We
            // only extract `id_mappings` here for downstream wire-protocol
            // code, then drop the rest.
            Some(Ok(commit)) => {
                tracing::debug!(
                    "Client applied mutation request_id={request_id} on segment {segment_id:?} at tick {apply_tick}",
                );
                let id_mappings = factory_protocol::mutation::build_id_mappings(&commit);
                handle_mappings.insert(handle, id_mappings);
                apply_ticks.insert(handle, apply_tick);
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
        // No batch push: power-topology effects propagate through the
        // segment-level dirty bitmap (sync_satisfaction_changed during
        // next tick's power phase) — see step 3 of the cleanup plan.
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
