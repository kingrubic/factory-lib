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
//! the tick pipeline; that helper drives the same bitmap walk.

use std::collections::{BTreeMap, HashMap};

use factory_core::world::Universe;
use factory_core::world::apply_world_ops;
use factory_drone::SpatialSim;
use factory_protocol::mutation::SegmentMutationScheduled;
use factory_protocol::power_topology::WorldMutationScheduled;
use factory_protocol::{AppliedMappings, ScheduledMutationHandle};
use factory_types::{ScheduledMutation, SegmentId, Ticks};

use crate::services::ClientServices;

/// Apply cache-effect consequences of a single-mutation commit.
///
/// Pure same-frame coherency hook: locks the segment, walks every
/// `CacheTracking` bitmap (dirty + removed + buffer-ids-changed)
/// populated by the mutation, and syncs the matching cache entries.
/// Used by `ClientView::commit_segment_batch` and the world-facade
/// direct `commit_segment_batch` path. The full tick path (`tick_sim`
/// → `sync_render_caches`) doesn't use this — `post_tick_sync` walks
/// the same bitmaps once per segment for every tick.
pub(crate) fn apply_commit_cache_effects_impl(
    universe: &Universe,
    spatial: &SpatialSim,
    services: &mut ClientServices,
    segment_id: SegmentId,
) {
    apply_dirty_segment_effects(universe, spatial, services, segment_id);
}

/// Same-frame coherency: lock `segment_id` and walk the segment's full
/// bitmap suite, syncing the corresponding factory / fluid-buffer /
/// router / storage / station / belt cache entries plus pruning any
/// tombstoned observations. Used by [`apply_commit_cache_effects_impl`]
/// (after every commit). All public mutation paths now route through
/// the commit pipeline, so this is the single same-frame sync hook.
///
/// Bits are intentionally NOT cleared here. `sync_entities` (running later
/// via `post_tick_sync`) reads the bitmaps and clears them via
/// `Segment::clear_dirty_bitmaps`. The double-read is bounded (O(dirty))
/// and keeps this hook simple — it doesn't need to know whether more bits
/// will be added between now and `sync_entities`.
pub(crate) fn apply_dirty_segment_effects(
    universe: &Universe,
    spatial: &SpatialSim,
    services: &mut ClientServices,
    segment_id: SegmentId,
) {
    let Some(segment_arc) = universe.segment(segment_id) else {
        return;
    };
    let segment = segment_arc.lock().expect("segment lock poisoned");
    let tick = segment.current_tick();
    let world_id = universe.world_for_segment(segment_id);
    services.apply_dirty_caches(
        world_id,
        &segment,
        spatial,
        universe.slot_limit_registry(),
        tick,
    );
}

/// Drop entries from `handle_mappings` whose `apply_at_tick +
/// LIVENESS_TIMEOUT_TICKS < current_tick`. The retention window matches
/// the server's liveness-timeout disconnect window, so anything older
/// can't be reached by any still-connected participant's in-flight
/// cross-batch ref.
fn gc_handle_mappings<V>(
    handle_mappings: &mut HashMap<ScheduledMutationHandle, V>,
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
///
/// Each tick's bucket is sorted by its server-allocated handle (via
/// [`ScheduledMutation::scheduled_handle`]) before draining:
/// same-`apply_at_tick` mutations then apply in a deterministic order that
/// is a pure function of replicated state, independent of wire arrival
/// order. This is a no-op under ordered transports (receive order already
/// equals handle order, since the server allocates monotonically and emits
/// in order) but is required under unordered transports (the library is
/// transport-agnostic). Cross-tick order (ascending) is preserved — only the
/// within-tick bucket is reordered. The server's sibling drains
/// (`apply_pending_*_impl`) apply the identical per-tick handle sort, so the
/// lockstep contract holds.
fn drain_due_scheduled<T: ScheduledMutation>(
    scheduled: &mut BTreeMap<Ticks, Vec<T>>,
    apply_tick: Ticks,
    kind: &'static str,
) -> Vec<T> {
    let due_ticks: Vec<Ticks> = scheduled.range(..=apply_tick).map(|(&t, _)| t).collect();
    let mut out = Vec::new();
    for t in due_ticks {
        if let Some(mut v) = scheduled.remove(&t) {
            if t < apply_tick {
                tracing::warn!(
                    "Client draining stale scheduled {kind} planted at tick {t} (now applying at {apply_tick}); \
                     either a late wire arrival (the min_apply_latency floor under-provisioned for this \
                     client's RTT — see the ingest-time warn) or a snapshot-rehydration replant. Applies \
                     late and desyncs this world until the next checksum-driven resync.",
                );
            }
            // Unstable is fine: handles are unique within a bucket (single
            // monotonic server allocator), so sort stability is unobservable.
            v.sort_unstable_by_key(|entry| entry.scheduled_handle());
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
/// commit, the resulting `SegmentIdMappings` is inserted into `handle_mappings`
/// keyed by the mutation's handle, so any subsequent batch in this
/// session that cites that handle via `PendingInScheduled` can resolve.
pub(crate) fn apply_scheduled_mutations_impl(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    scheduled: &mut BTreeMap<Ticks, Vec<SegmentMutationScheduled>>,
    handle_mappings: &mut HashMap<ScheduledMutationHandle, AppliedMappings>,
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

    let mutations = drain_due_scheduled(scheduled, apply_tick, "segment mutation");
    if mutations.is_empty() {
        return;
    }

    for mutation in mutations {
        let segment_id = mutation.segment_id;
        let handle = mutation.handle;
        let request_id = mutation.request_id;
        // Drop the request_id → handle mapping — the scheduled entry has
        // terminally transitioned. Guard by handle: `request_id` is
        // client-local and collides across originators (this client drains
        // every originator's mutations for lockstep), so an unconditional
        // remove could delete THIS client's still-live mapping for a
        // different request (the ghost pump shares this guard).
        if request_to_handle.get(&request_id) == Some(&handle) {
            request_to_handle.remove(&request_id);
        }

        // Single source of truth for the apply pipeline lives in
        // `factory-protocol::mutation::apply_wire_segment_batch`. Using it
        // here (vs. inlining filter+remap+cascade like the previous client
        // implementation) is load-bearing for lockstep determinism: the
        // server calls the same function and remaps `BeltIdRef::Pending` /
        // `FluidTankIdRef::Pending` after a wire-layer drop. A client that
        // skipped the remap would either resolve those refs to a different
        // surviving entity or fail them as `DependencyFailed`, diverging
        // from the server's segment state.
        // The accept-gate-rejected op set rides the wire so the client
        // skips the same ops the server did (deterministic best-effort apply).
        let reconfig_rejected = mutation.reconfig_rejected;
        let outcome = match factory_protocol::mutation::apply_wire_segment_batch(
            universe,
            spatial,
            &*handle_mappings,
            segment_id,
            mutation.operations,
            &reconfig_rejected,
        ) {
            Ok(o) => o,
            Err(factory_protocol::mutation::WireApplyError::SegmentMissing) => {
                tracing::warn!(
                    "Client mutation request_id={request_id}: segment {segment_id:?} missing at apply time",
                );
                continue;
            }
        };

        if outcome.failures.is_empty() {
            tracing::debug!(
                "Client applied mutation request_id={request_id} on segment {segment_id:?} at tick {apply_tick}",
            );
        } else {
            tracing::warn!(
                "Client mutation request_id={request_id} committed partially: {} failures",
                outcome.failures.len(),
            );
        }
        // The id_mappings is keyed by original wire kind-position (so
        // future `PendingInScheduled.op_index` refs from this handle
        // resolve correctly). Insert even on partial failure: any op
        // that did commit gets a real id, and later cross-batch refs
        // need to find them. Drop everything else.
        handle_mappings.insert(
            handle,
            AppliedMappings::Segment {
                segment_id,
                mappings: outcome.id_mappings,
            },
        );
        apply_ticks.insert(handle, apply_tick);
    }
}

/// Drain spatial-segment mutations scheduled
/// to apply at the next tick boundary. Sibling to
/// [`apply_scheduled_mutations_impl`] for the spatial wire family
/// (`factory_drone::mutation::SpatialSegmentOp`).
///
/// Calls
/// [`factory_drone::mutation::apply_wire_spatial_segment_batch`] —
/// the **same** function the server's
/// `apply_pending_spatial_mutations_impl` calls — so server and client
/// apply byte-identical effective ops to byte-identical spatial state
/// at the same `apply_tick`. Load-bearing for lockstep determinism.
///
/// `request_to_handle` cleanup mirrors the segment-family pump: the
/// scheduled entry has terminally transitioned, so a later
/// `cancel(request_id)` would silently hit the already-applied branch.
///
/// No `handle_mappings` plumbing: `SpatialSegmentOp` has no `Add*`
/// variants, so there's no pending→real id table to populate
/// (`AppliedMappings::SpatialSegment { segment_id }` is the empty-
/// payload terminal marker used by the server only).
pub(crate) fn apply_scheduled_spatial_mutations_impl(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    scheduled: &mut BTreeMap<Ticks, Vec<factory_drone::mutation::SpatialSegmentMutationScheduled>>,
    request_to_handle: &mut HashMap<u64, ScheduledMutationHandle>,
) {
    let apply_tick = universe.current_tick() + 1;
    let mutations = drain_due_scheduled(scheduled, apply_tick, "spatial-segment mutation");
    if mutations.is_empty() {
        return;
    }

    for mutation in mutations {
        let segment_id = mutation.segment_id;
        let request_id = mutation.request_id;
        let handle = mutation.handle;
        // Drop the request_id → handle mapping — the scheduled entry has
        // terminally transitioned. Guard by handle: `request_id` is
        // client-local and collides across originators (this client drains
        // every originator's mutations for lockstep), so an unconditional
        // remove could delete THIS client's still-live mapping for a
        // different request (the ghost pump shares this guard).
        if request_to_handle.get(&request_id) == Some(&handle) {
            request_to_handle.remove(&request_id);
        }

        // Single source of truth: same function the server's
        // `apply_pending_spatial_mutations_impl` calls. Load-bearing
        // for lockstep determinism.
        match factory_drone::mutation::apply_wire_spatial_segment_batch(
            universe,
            spatial,
            segment_id,
            mutation.operations,
        ) {
            Ok(outcome) => {
                if outcome.operation_failures.is_empty() {
                    tracing::debug!(
                        "Client applied spatial mutation request_id={request_id} handle={handle:?} \
                         on segment {segment_id:?} at tick {apply_tick}",
                    );
                } else {
                    tracing::warn!(
                        "Client spatial mutation request_id={request_id} handle={handle:?} \
                         committed with {} per-op failures",
                        outcome.operation_failures.len(),
                    );
                }
            }
            Err(factory_drone::mutation::SpatialWireApplyError::SegmentMissing) => {
                tracing::warn!(
                    "Client spatial mutation request_id={request_id} handle={handle:?}: \
                     segment {segment_id:?} missing at apply time",
                );
                // The server emits `BroadcastCancelled(ApplyFailed)`
                // for this case; the local apply just no-ops.
                continue;
            }
        }
    }
}

/// Drain client-originated ghost mutations scheduled to
/// apply at the next tick boundary. **World-scoped** sibling of
/// [`apply_scheduled_spatial_mutations_impl`] for the ghost wire family
/// (`factory_drone::mutation::GhostOp`).
///
/// Calls [`factory_drone::mutation::apply_wire_ghost_batch`] — the
/// **same** function the server's `apply_pending_ghost_mutations_impl`
/// calls — at the same `apply_tick` and in the same handle-sorted drain
/// order (`drain_due_scheduled` sorts by `scheduled_handle()`, matching
/// the server's `sort_unstable_by_key(|m| m.wire.scheduled_handle())`), so
/// server and client apply byte-identical effective ops to byte-identical
/// spatial state. Load-bearing for lockstep determinism.
///
/// Unlike the spatial sibling, this passes the scheduled entry's **wire
/// `apply_at_tick`** through to
/// [`apply_wire_ghost_batch_at`](factory_drone::mutation::apply_wire_ghost_batch_at)
/// rather than the local `current_tick() + 1`, so the
/// cancel-of-committed-`Add` predicate stays a pure function of replicated
/// state even if this client drains an overdue bin (`drain_due_scheduled`
/// range-drains `tick <= apply_tick`).
///
/// `request_to_handle` cleanup mirrors the spatial/segment pumps. On
/// `WorldMissing` (the request's world removed between schedule and apply)
/// the local apply no-ops — the server emits
/// `BroadcastCancelled(ApplyFailed)` for the same case.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_scheduled_ghost_mutations_impl(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    scheduled: &mut BTreeMap<Ticks, Vec<factory_drone::mutation::GhostMutationScheduled>>,
    request_to_handle: &mut HashMap<u64, ScheduledMutationHandle>,
    ghost_handle_mappings: &mut HashMap<
        ScheduledMutationHandle,
        factory_drone::mutation::GhostIdMappings,
    >,
    ghost_handle_mapping_apply_ticks: &mut HashMap<ScheduledMutationHandle, Ticks>,
) {
    let apply_tick = universe.current_tick() + 1;
    let mutations = drain_due_scheduled(scheduled, apply_tick, "ghost mutation");
    if mutations.is_empty() {
        return;
    }
    // GC stale mapping entries (same liveness window as the segment family),
    // mirroring `apply_scheduled_mutations_impl`.
    gc_handle_mappings(
        ghost_handle_mappings,
        ghost_handle_mapping_apply_ticks,
        apply_tick,
    );

    for mutation in mutations {
        let request_id = mutation.request_id;
        let handle = mutation.handle;
        let world_id = mutation.world_id;
        // Drop the request_id → handle mapping — the scheduled entry has
        // terminally transitioned. Guard by handle: `scheduled_ghost` holds
        // EVERY world recipient's ghosts (this client drains other originators'
        // ghosts too for lockstep), and request_id is client-local + collides
        // across originators (world-scoped, both peers count from 0), so an
        // unconditional remove could delete THIS client's still-live mapping
        // for a different request. (The segment/spatial pumps apply the same
        // guard.)
        if request_to_handle.get(&request_id) == Some(&handle) {
            request_to_handle.remove(&request_id);
        }

        // Single source of truth: same function the server's
        // `apply_pending_ghost_mutations_impl` calls — with this client's
        // `ghost_handle_mappings` mirror so the cross-batch resolver resolves
        // `PendingInScheduled` refs locally. Load-bearing for
        // lockstep determinism (the shared deterministic apply on byte-identical
        // state at the same `apply_at_tick`).
        match factory_drone::mutation::apply_wire_ghost_batch_at(
            universe,
            spatial,
            &*ghost_handle_mappings,
            world_id,
            mutation.apply_at_tick,
            mutation.operations,
        ) {
            Ok(outcome) => {
                if outcome.operation_failures.is_empty() {
                    tracing::debug!(
                        "Client applied ghost mutation request_id={request_id} handle={handle:?} \
                         in world {world_id:?} at tick {apply_tick}",
                    );
                } else {
                    tracing::warn!(
                        "Client ghost mutation request_id={request_id} handle={handle:?} \
                         committed with {} per-op failures",
                        outcome.operation_failures.len(),
                    );
                }
                // Record this batch's allocated GhostIds so a same-tick / later
                // `PendingInScheduled` ref resolves against this handle (the
                // mirror of the server's `index_transition_applied_ghost`).
                // Insert even on partial failure — any op that placed got a
                // real id later cross-batch refs need.
                ghost_handle_mappings.insert(handle, outcome.id_mappings);
                ghost_handle_mapping_apply_ticks.insert(handle, apply_tick);
            }
            Err(factory_drone::mutation::GhostWireApplyError::WorldMissing) => {
                tracing::warn!(
                    "Client ghost mutation request_id={request_id} handle={handle:?}: \
                     world {world_id:?} missing at apply time",
                );
                // The server emits `BroadcastCancelled(ApplyFailed)` for
                // this case; the local apply just no-ops.
                continue;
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
///
/// On a successful apply, the returned [`WorldIdMappings`] is inserted
/// into the shared `handle_mappings` mirror keyed by the request's handle
/// as an [`AppliedMappings::World`], exactly mirroring the server's
/// `index_transition_applied` in `apply_pending_power_topology_impl`. This
/// keeps the client mirror's handle index in lockstep with the server's
/// (so the `RemoveWorld` cleanup arm in `on_world_removed_inner` can scrub
/// world-tier entries) even though no world-tier `PendingInScheduled`
/// resolver reads them today — the resolver rejects `AppliedMappings::World`
/// as `CrossScopeRef`, and this pump plants no cross-batch dependency. GC of
/// the shared map is the segment pump's job ([`gc_handle_mappings`], run
/// earlier in the same tick), so no sweep is needed here.
///
/// [`WorldIdMappings`]: factory_core::world::WorldIdMappings
pub(crate) fn apply_scheduled_power_topology_impl(
    universe: &mut Universe,
    scheduled: &mut BTreeMap<Ticks, Vec<WorldMutationScheduled>>,
    handle_mappings: &mut HashMap<ScheduledMutationHandle, AppliedMappings>,
    apply_ticks: &mut HashMap<ScheduledMutationHandle, Ticks>,
    request_to_handle: &mut HashMap<u64, ScheduledMutationHandle>,
) {
    let apply_tick = universe.current_tick() + 1;
    let requests = drain_due_scheduled(scheduled, apply_tick, "power-topology mutation");
    if requests.is_empty() {
        return;
    }

    for req in &requests {
        // Drop the request_id → handle mapping — the scheduled entry has
        // terminally transitioned. Guard by handle (same as the segment /
        // spatial / ghost pumps): `request_id` is client-local and collides
        // across originators (this client drains every originator's
        // power-topology mutations for lockstep), so an unconditional remove
        // could delete THIS client's still-live mapping for a different
        // request — silently breaking `WorldMutator::cancel(request_id)` for
        // the victim's own in-flight mutation.
        if request_to_handle.get(&req.request_id) == Some(&req.handle) {
            request_to_handle.remove(&req.request_id);
        }
        let Some(mut world_mut) = universe.world_mut(req.world_id) else {
            tracing::warn!(
                "Client power-topology request_id={}: world {:?} not found at tick {}",
                req.request_id,
                req.world_id,
                apply_tick,
            );
            continue;
        };
        let result = apply_world_ops(&mut world_mut, &req.ops);
        tracing::debug!(
            "Client applied power-topology request_id={} on world {:?} at tick {} ({} failures)",
            req.request_id,
            req.world_id,
            apply_tick,
            result.op_failures.len(),
        );
        // Mirror the server's world-tier handle index
        // (`index_transition_applied` with `AppliedMappings::World` in
        // `factory-server::apply_pending_power_topology_impl`): record the
        // allocated id mappings under this handle. Insert only after a
        // successful apply (the `else`-continue above skips a missing world),
        // matching the segment pump's insert-on-commit placement — a failed
        // apply indexes nothing on either peer.
        handle_mappings.insert(
            req.handle,
            AppliedMappings::World {
                world_id: req.world_id,
                mappings: result.id_mappings,
            },
        );
        apply_ticks.insert(req.handle, apply_tick);
        // No batch push: power-topology effects propagate through the
        // segment-level dirty bitmap (sync_satisfaction_changed during
        // next tick's power phase).
    }
}

/// Drain universe-tier mutations scheduled to apply at the
/// next tick boundary. Sibling to [`apply_scheduled_mutations_impl`]
/// and [`apply_scheduled_power_topology_impl`] for the universe wire
/// family.
///
/// Runs *first* in the per-tick apply order: universe-tier state
/// (research caps, blocked-research bitmap, …) must be settled before
/// per-segment / per-world apply paths read it. Mirrors the server's
/// `apply_pending_universe_mutations_impl` ordering exactly so the
/// lockstep contract holds.
///
/// All ops route through [`factory_protocol::mutation::apply_universe_op`]
/// — one shared body keeps server-side and client-side applies
/// bit-identical.
///
/// When `UniverseOp::RemoveWorld` applies, the
/// returned [`UniverseOpOutcome::world_removed`] carries the
/// [`RemovedWorldCache`] for the dropped world. This caller invokes
/// `on_world_removed_inner` against `sim_state` / `services` to scrub
/// every client-side bookkeeping slice (scheduled queues, handle
/// mappings, overlay, pending constructions, per-segment caches) in
/// the same call. Replaces the previous design where the cleanup
/// rode on `ReceiveWorldUnsubscribed`, which arrived *after* this
/// apply in the wire-order and so found the world already gone.
///
/// [`UniverseOpOutcome`]: factory_protocol::mutation::UniverseOpOutcome
/// [`UniverseOpOutcome::world_removed`]: factory_protocol::mutation::UniverseOpOutcome::world_removed
/// [`RemovedWorldCache`]: factory_core::world::RemovedWorldCache
pub(crate) fn apply_scheduled_universe_mutations_impl(
    universe: &mut Universe,
    sim_state: &mut crate::SimState,
    services: &mut ClientServices,
    spatial: &mut SpatialSim,
) {
    let apply_tick = universe.current_tick() + 1;
    let entries = drain_due_scheduled(
        &mut sim_state.requests.scheduled_universe_mutations,
        apply_tick,
        "universe mutation",
    );
    for entry in entries {
        let outcome = factory_protocol::mutation::apply_universe_op(universe, spatial, entry.op);
        if let Some(removed) = outcome.world_removed {
            let _ = crate::on_world_removed_inner(sim_state, services, removed);
        }
        tracing::debug!(
            "Client applied universe mutation handle={:?} at tick {}",
            entry.handle,
            apply_tick,
        );
    }
}

/// Drain server-origin spatial-tier **universe-scoped** mutations scheduled to
/// apply at the next tick boundary (GH #145). Spatial sibling of
/// [`apply_scheduled_universe_mutations_impl`], slotted immediately after it in
/// `tick_sim` so the apply order is Universe → SpatialUniverse → … — matching
/// the server's `execute_tick_impl` exactly.
///
/// Calls [`SpatialSim::apply_spatial_universe_op`] — the **same** body the
/// server's `apply_pending_spatial_universe_mutations_impl` calls — at the same
/// `apply_tick` and in the same handle-sorted drain order, so server and client
/// apply byte-identical effective ops to byte-identical universe-universal
/// state. Load-bearing for lockstep determinism. No `handle_mappings` plumbing
/// (the family has no `Add*` cross-batch refs) and no `ClientOutput`
/// (server-origin, no ack, no applied beacon).
pub(crate) fn apply_scheduled_spatial_universe_mutations_impl(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    scheduled: &mut BTreeMap<Ticks, Vec<factory_drone::mutation::SpatialUniverseMutationScheduled>>,
) {
    let apply_tick = universe.current_tick() + 1;
    let entries = drain_due_scheduled(scheduled, apply_tick, "spatial-universe mutation");
    for entry in entries {
        spatial.apply_spatial_universe_op(universe, entry.op);
        tracing::debug!(
            "Client applied spatial-universe mutation handle={:?} at tick {}",
            entry.handle,
            apply_tick,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Minimal [`ScheduledMutation`] stub so the `drain_due_scheduled`
    /// range/sort logic can be exercised without building full wire entries.
    /// The inner `u64` is the handle key.
    #[derive(Debug, Clone, Copy, PartialEq)]
    struct Sched(u64);

    impl ScheduledMutation for Sched {
        fn scheduled_handle(&self) -> ScheduledMutationHandle {
            ScheduledMutationHandle(self.0)
        }
    }

    fn sched(handles: &[u64]) -> Vec<Sched> {
        handles.iter().copied().map(Sched).collect()
    }

    #[test]
    fn drain_due_fires_exact_tick() {
        let mut map: BTreeMap<Ticks, Vec<Sched>> = BTreeMap::new();
        map.insert(10, sched(&[1, 2]));
        let out = drain_due_scheduled(&mut map, 10, "test");
        assert_eq!(out, sched(&[1, 2]));
        assert!(map.is_empty());
    }

    #[test]
    fn drain_due_skips_future_ticks() {
        let mut map: BTreeMap<Ticks, Vec<Sched>> = BTreeMap::new();
        map.insert(10, sched(&[1]));
        map.insert(20, sched(&[2]));
        let out = drain_due_scheduled(&mut map, 10, "test");
        assert_eq!(out, sched(&[1]));
        assert_eq!(map.len(), 1);
        assert_eq!(map.get(&20), Some(&sched(&[2])));
    }

    #[test]
    fn drain_due_also_fires_stale_entries() {
        // Simulates a stale-entry drain: an entry was planted at tick 5 but the
        // pump didn't run until the local universe was at tick 10+1. The
        // stale entry must still drain (or it orphans) and fire alongside
        // the current bucket.
        let mut map: BTreeMap<Ticks, Vec<Sched>> = BTreeMap::new();
        map.insert(5, sched(&[100]));
        map.insert(11, sched(&[200]));
        let out = drain_due_scheduled(&mut map, 11, "test");
        assert_eq!(out, sched(&[100, 200]));
        assert!(map.is_empty());
    }

    #[test]
    fn drain_due_empty_returns_empty_and_leaves_map_untouched() {
        let mut map: BTreeMap<Ticks, Vec<Sched>> = BTreeMap::new();
        map.insert(20, sched(&[1]));
        let out = drain_due_scheduled(&mut map, 10, "test");
        assert!(out.is_empty());
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn drain_due_sorts_within_tick_by_handle() {
        // Each tick's bucket drains in handle order regardless of
        // insertion (wire-arrival) order; cross-tick order stays ascending.
        let mut map: BTreeMap<Ticks, Vec<Sched>> = BTreeMap::new();
        map.insert(10, sched(&[3, 1, 2]));
        map.insert(11, sched(&[6, 4, 5]));
        let out = drain_due_scheduled(&mut map, 11, "test");
        // Tick 10's bucket (sorted: 1,2,3) fully precedes tick 11's (4,5,6).
        assert_eq!(out, sched(&[1, 2, 3, 4, 5, 6]));
        assert!(map.is_empty());
    }

    fn empty_segment_mapping() -> AppliedMappings {
        AppliedMappings::Segment {
            segment_id: factory_types::SegmentId::new(0, 0),
            mappings: factory_protocol::mutation::SegmentIdMappings::default(),
        }
    }

    #[test]
    fn gc_handle_mappings_keeps_recent_and_drops_stale() {
        let mut mappings: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        let mut apply_ticks: HashMap<ScheduledMutationHandle, Ticks> = HashMap::new();
        let recent = ScheduledMutationHandle::new(1, 1);
        let stale = ScheduledMutationHandle::new(1, 2);
        mappings.insert(recent, empty_segment_mapping());
        apply_ticks.insert(recent, 700);
        mappings.insert(stale, empty_segment_mapping());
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
        let mut mappings: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        let mut apply_ticks: HashMap<ScheduledMutationHandle, Ticks> = HashMap::new();
        let h = ScheduledMutationHandle::new(1, 1);
        mappings.insert(h, empty_segment_mapping());
        apply_ticks.insert(h, 10);

        // current_tick = 100 < LIVENESS_TIMEOUT_TICKS = 480; nothing
        // should be dropped (cutoff saturating_sub to 0).
        gc_handle_mappings(&mut mappings, &mut apply_ticks, 100);
        assert!(mappings.contains_key(&h));
    }

    /// #147 residual: the power-topology pump must index the applied
    /// world-tier id mappings into the shared `handle_mappings` mirror,
    /// exactly as the server's `apply_pending_power_topology_impl` does
    /// (`index_transition_applied` with `AppliedMappings::World`). The
    /// pre-#147 client discarded `result.id_mappings`, so this entry never
    /// appeared and the `RemoveWorld` cleanup arm for world entries was
    /// dead code. Sibling of the server-side round-trip test in
    /// `factory-server` (`client_server_integration`).
    #[test]
    fn power_topology_pump_indexes_world_tier_handle_mappings() {
        use factory_protocol::ScheduledMutationOrigin;
        use factory_protocol::power_topology::{PowerTopologyOp, WorldOp};

        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let apply_tick = universe.current_tick() + 1;
        let handle = ScheduledMutationHandle::new(1, 7);

        // Expected content: a twin universe applying the identical op. Both
        // start empty so the id allocation is identical — the pump must
        // store exactly this, not the default-empty `WorldIdMappings`.
        let expected = {
            let mut twin = Universe::new();
            let twin_world = twin.add_world(factory_spatial::WorldCoords::default());
            let mut w = twin.world_mut(twin_world).unwrap();
            apply_world_ops(
                &mut w,
                &[WorldOp::PowerTopology(PowerTopologyOp::AddPowerNode)],
            )
        };
        assert_eq!(
            expected.id_mappings.power_nodes.len(),
            1,
            "AddPowerNode must mint exactly one node id",
        );

        let scheduled = WorldMutationScheduled {
            request_id: 42,
            handle,
            origin: ScheduledMutationOrigin::Server,
            world_id,
            ops: vec![WorldOp::PowerTopology(PowerTopologyOp::AddPowerNode)],
            accepted_at_tick: universe.current_tick(),
            apply_at_tick: apply_tick,
        };
        let mut scheduled_map: BTreeMap<Ticks, Vec<WorldMutationScheduled>> = BTreeMap::new();
        scheduled_map.entry(apply_tick).or_default().push(scheduled);

        let mut handle_mappings: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        let mut apply_ticks: HashMap<ScheduledMutationHandle, Ticks> = HashMap::new();
        let mut request_to_handle: HashMap<u64, ScheduledMutationHandle> = HashMap::new();
        request_to_handle.insert(42, handle);

        apply_scheduled_power_topology_impl(
            &mut universe,
            &mut scheduled_map,
            &mut handle_mappings,
            &mut apply_ticks,
            &mut request_to_handle,
        );

        match handle_mappings.get(&handle) {
            Some(AppliedMappings::World {
                world_id: wid,
                mappings,
            }) => {
                assert_eq!(*wid, world_id);
                // `WorldIdMappings: PartialEq` — compare the whole mapping
                // against the twin apply's output (robust to field growth).
                assert_eq!(*mappings, expected.id_mappings);
            }
            other => panic!("expected AppliedMappings::World, got {other:?}"),
        }
        assert_eq!(apply_ticks.get(&handle), Some(&apply_tick));
        // The scheduled bin drained and the forward request→handle index
        // was consumed (this entry's handle matched the tracked mapping).
        assert!(scheduled_map.is_empty());
        assert!(!request_to_handle.contains_key(&42));
    }

    /// Regression for the [`apply_scheduled_power_topology_impl`] handle
    /// guard: draining a power-topology request whose client-local
    /// `request_id` collides with a *different* tracked entry must NOT evict
    /// that entry — only a genuine handle match is consumed. Without the
    /// guard (a bare `request_to_handle.remove(&req.request_id)`), a foreign
    /// power request silently deletes this client's own binding for the same
    /// `request_id`, breaking `WorldMutator::cancel` for the victim's own
    /// in-flight mutation. Sibling of the segment/spatial/ghost pumps' guard.
    #[test]
    fn power_topology_pump_guards_request_to_handle_removal() {
        use factory_protocol::ScheduledMutationOrigin;
        use factory_protocol::power_topology::{PowerTopologyOp, WorldOp};

        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let apply_tick = universe.current_tick() + 1;

        // request_id=5 is tracked under THIS client's own (segment-family)
        // handle; the drained power request shares request_id=5 under a
        // DIFFERENT handle — the collision the guard must survive.
        let victim_handle = ScheduledMutationHandle::new(1, 500);
        let foreign_power_handle = ScheduledMutationHandle::new(2, 900);
        // request_id=7 is tracked under the power request's own handle — the
        // positive control: a genuine match IS removed.
        let owned_power_handle = ScheduledMutationHandle::new(2, 901);

        let mk = |request_id: u64, handle: ScheduledMutationHandle| WorldMutationScheduled {
            request_id,
            handle,
            origin: ScheduledMutationOrigin::Server,
            world_id,
            ops: vec![WorldOp::PowerTopology(PowerTopologyOp::AddPowerNode)],
            accepted_at_tick: universe.current_tick(),
            apply_at_tick: apply_tick,
        };
        let mut scheduled_map: BTreeMap<Ticks, Vec<WorldMutationScheduled>> = BTreeMap::new();
        scheduled_map
            .entry(apply_tick)
            .or_default()
            .extend([mk(5, foreign_power_handle), mk(7, owned_power_handle)]);

        let mut handle_mappings: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        let mut apply_ticks: HashMap<ScheduledMutationHandle, Ticks> = HashMap::new();
        let mut request_to_handle: HashMap<u64, ScheduledMutationHandle> = HashMap::new();
        request_to_handle.insert(5, victim_handle);
        request_to_handle.insert(7, owned_power_handle);

        apply_scheduled_power_topology_impl(
            &mut universe,
            &mut scheduled_map,
            &mut handle_mappings,
            &mut apply_ticks,
            &mut request_to_handle,
        );

        assert_eq!(
            request_to_handle.get(&5),
            Some(&victim_handle),
            "the guard must preserve this client's own request_id=5 binding \
             when a foreign power request with the same request_id drains",
        );
        assert!(
            !request_to_handle.contains_key(&7),
            "a genuine handle match (request_id=7) is still consumed",
        );
    }
}
