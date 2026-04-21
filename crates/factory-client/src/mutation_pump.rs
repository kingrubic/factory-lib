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

use std::collections::BTreeMap;

use factory_core::world::Universe;
use factory_core::world::apply_power_topology_ops;
use factory_core::world::mutation::{CommitResult, RecipeChangeInfo};
use factory_protocol::mutation::{MutationScheduled, apply_ops_to_mutation};
use factory_protocol::power_topology::PowerTopologyScheduled;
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
pub(crate) fn apply_scheduled_mutations_impl(
    universe: &mut Universe,
    services: &mut ClientServices,
    scheduled: &mut BTreeMap<Ticks, Vec<MutationScheduled>>,
) {
    let apply_tick = universe.current_tick() + 1;
    let mutations = drain_due_scheduled(scheduled, apply_tick, "mutations");
    if mutations.is_empty() {
        return;
    }

    for mutation in &mutations {
        let segment_id = mutation.segment_id;
        let result = universe.mutate_segment(segment_id, |m| {
            apply_ops_to_mutation(m, &mutation.operations);
        });

        match result {
            Some(Ok(commit)) => {
                tracing::debug!(
                    "Client applied mutation request_id={} on segment {:?} at tick {}",
                    mutation.request_id,
                    segment_id,
                    apply_tick,
                );
                apply_commit_cache_effects_impl(universe, services, segment_id, &commit);
            }
            Some(Err(e)) => {
                tracing::warn!(
                    "Client failed to apply mutation request_id={}: {:?}",
                    mutation.request_id,
                    e,
                );
            }
            None => {
                tracing::warn!(
                    "Client mutation request_id={}: segment {:?} not found",
                    mutation.request_id,
                    segment_id,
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
) {
    let apply_tick = universe.current_tick() + 1;
    let requests = drain_due_scheduled(scheduled, apply_tick, "power-topology requests");
    if requests.is_empty() {
        return;
    }

    for req in &requests {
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
}
