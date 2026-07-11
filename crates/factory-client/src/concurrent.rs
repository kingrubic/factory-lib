//! Multi-threaded sim/render wrapper around [`crate::NetworkedClient`].
//!
//! [`ConcurrentNetworkedClient`] holds the sim-side pieces (host +
//! sim_state) under a [`parking_lot::Mutex`] and the render caches
//! ([`crate::ClientServices`]) under a [`parking_lot::RwLock`]. This lets
//! a sim thread run [`ConcurrentNetworkedClient::tick_sim`] (long phase,
//! holds only the sim Mutex) without blocking a render thread holding read
//! guards on the services lock. The brief
//! [`ConcurrentNetworkedClient::sync_render_caches`] window
//! acquires both locks (sim then services) and writes the dirty/removed
//! deltas into the caches — render reads block only for that brief
//! window, not for the entire tick.
//!
//! ## Lock order
//!
//! Always **sim before services**, never the reverse. Every method that
//! takes both locks acquires sim first, then services. The sim thread is
//! the sole writer of the sim lock; render threads hold only read guards
//! on services. With this discipline there is no deadlock pattern.
//!
//! ## Wire-driven entry point
//!
//! [`ConcurrentNetworkedClient::process`] dispatches a [`crate::ClientInput`] under the right
//! lock cadence per variant. `ReceiveTick` runs the sim phase under
//! sim-only, opens a brief services-write window for the cache sync,
//! then closes it before running the post-sync wire bookkeeping —
//! services-write is held only across `sync_render_caches_inner`, not
//! across the long universe `run`. `ReceiveWorldSnapshot` holds both
//! locks for the duration (it's allocation, not simulation). All other
//! variants are sim-only.
//!
//! ## Setup-time pattern
//!
//! Build the bare [`crate::NetworkedClient`] with all setup-time state
//! (segments, observation set, etc.) using its existing single-threaded
//! API, then [`ConcurrentNetworkedClient::from_inner`] to wrap and share via `Arc<…>`.
//! Mid-run direct-universe mutation is not supported on the wrapper —
//! gameplay mutations go through the wire. Tests that need to mutate
//! the universe between ticks round-trip via [`ConcurrentNetworkedClient::into_inner`] +
//! [`ConcurrentNetworkedClient::from_inner`].

use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use factory_core::SimHost;
use factory_core::world::Universe;
use factory_drone::SpatialSim;
use factory_types::WorldId;

use crate::{
    ClientInput, ClientOutput, ClientServices, ClientState, NetworkedClient, RenderView, SimState,
    apply_deferred_world_bundles_inner, apply_drone_outputs, handle_cancelled_inner,
    handle_disconnected_inner, handle_ghost_mutation_rejected_inner,
    handle_ghost_mutation_scheduled_inner, handle_segment_mutation_rejected_inner,
    handle_segment_mutation_scheduled_inner, handle_spatial_mutation_rejected_inner,
    handle_spatial_segment_mutation_scheduled_inner, handle_spatial_universe_context_inner,
    handle_spatial_universe_mutation_scheduled_inner, handle_subscribe_rejected_inner,
    handle_tick_post_sync_phase_inner, handle_tick_sim_phase_inner, handle_universe_context_inner,
    handle_universe_mutation_applied_inner, handle_universe_mutation_scheduled_inner,
    handle_welcome_inner, handle_world_mutation_rejected_inner,
    handle_world_mutation_scheduled_inner, handle_world_snapshot_bundle_inner,
    handle_world_subscribed_inner, handle_world_unsubscribed_inner, is_bufferable_during_resync,
    is_stale_buffered_input, sync_render_caches_inner, tick_sim_inner, world::ObservationMut,
};
use factory_addon_types::decode_addon_frame;
use factory_drone_protocol::{SpatialTick, SpatialUniverseContext, SpatialWorldBundle};

/// Sim-side state held under one Mutex. Carved out of `NetworkedClient`
/// so the long-phase `tick_sim_inner` can hold one lock guard while
/// render threads take read guards on the disjoint services `RwLock`.
pub struct SimSlot {
    pub(crate) host: SimHost,
    pub(crate) sim_state: SimState,
    /// The paired spatial/drone driver,
    /// held under the same sim `Mutex` as `host`/`sim_state` so the
    /// sim thread ticks `host` ⊕ `spatial` together while render
    /// threads hold only the disjoint services `RwLock`.
    pub(crate) spatial: SpatialSim,
}

/// Multi-threaded wrapper around [`NetworkedClient`].
///
/// See module docs for the lock structure, lock order, and the
/// per-variant cadence used by [`Self::process`].
pub struct ConcurrentNetworkedClient {
    sim: Mutex<SimSlot>,
    services: RwLock<ClientServices>,
}

impl ConcurrentNetworkedClient {
    /// Wraps a single-threaded [`NetworkedClient`]. All setup-time state
    /// the bare client carries (assigned segments, observation set,
    /// pending requests) is preserved.
    pub fn from_inner(inner: NetworkedClient) -> Self {
        let (host, sim_state, services, spatial) = inner.into_parts();
        Self {
            sim: Mutex::new(SimSlot {
                host,
                sim_state,
                spatial,
            }),
            services: RwLock::new(services),
        }
    }

    /// Reverse of [`Self::from_inner`]. Useful for shutdown, test
    /// teardown, and one-off setup-time mutations that aren't on the
    /// concurrent wrapper's API surface.
    pub fn into_inner(self) -> NetworkedClient {
        let SimSlot {
            host,
            sim_state,
            spatial,
        } = self.sim.into_inner();
        let services = self.services.into_inner();
        NetworkedClient::from_parts(host, sim_state, services, spatial)
    }

    /// Phase 1 (sim advance). Holds the sim Mutex and
    /// the services write lock — the universe-mutation pump may scrub
    /// services entries when `UniverseOp::RemoveWorld` applies, so the
    /// services write must be available for the duration of `tick_sim`.
    /// In steady state (no `RemoveWorld` apply at this tick) the write
    /// lock is held but unused. Returns per-tick wire outputs
    /// (`TickCompleted` etc.). Cache-sync deltas land in segment
    /// dirty/removed bitmaps as a side effect; call
    /// [`Self::sync_render_caches`] afterwards to push them into the
    /// render caches. Lock order: **sim before services**, always.
    pub fn tick_sim(&self) -> Vec<ClientOutput> {
        let mut sim = self.sim.lock();
        let mut services = self.services.write();
        let SimSlot {
            host,
            sim_state,
            spatial,
        } = &mut *sim;
        let mut addons = crate::ClientAddons::new(spatial);
        tick_sim_inner(host, sim_state, &mut services, &mut addons)
    }

    /// Phase 2 (sync render caches). Acquires both locks: sim (for
    /// `&Universe + &mut SimState`) then services-write. Brief by
    /// design — render reads block only for this window. Lock order:
    /// **sim before services**, always.
    pub fn sync_render_caches(&self) {
        let mut sim = self.sim.lock();
        let mut services = self.services.write();
        let SimSlot {
            host,
            sim_state,
            spatial,
        } = &mut *sim;
        sync_render_caches_inner(host, sim_state, &mut services, spatial);
    }

    /// Convenience: [`Self::tick_sim`] then [`Self::sync_render_caches`].
    /// The sim Mutex is released between the two phases — render threads
    /// see a brief window where services is also free, then a brief
    /// services-write block during the sync.
    pub fn tick(&self) -> Vec<ClientOutput> {
        let outputs = self.tick_sim();
        self.sync_render_caches();
        outputs
    }

    /// Wire-driven dispatch — same observable behaviour as
    /// [`NetworkedClient::process`], but with per-variant lock cadence:
    ///
    /// - [`ClientInput::ReceiveTick`]: sim mutex + services write
    ///   held continuously across the sim phase + sync + post-sync.
    ///   Services-write is acquired up front
    ///   because `UniverseOp::RemoveWorld` applies during the sim
    ///   phase and scrubs services entries in lockstep with the
    ///   apply. Steady-state cost is one write-lock acquisition per
    ///   `ReceiveTick`; only RemoveWorld applies actually mutate
    ///   services here.
    /// - All other variants: sim mutex only (or sim + services for
    ///   the per-variant cases that explicitly need both, e.g.
    ///   `ReceiveUniverseContext`, `ReceiveWorldUnsubscribed`).
    ///
    /// Lock order: **sim before services**, always.
    pub fn process(&self, input: ClientInput) -> Vec<ClientOutput> {
        // While AwaitingResync, state-mutating ClientInputs
        // are buffered for FIFO drain on `ReceiveResyncComplete`.
        // Mirrors `NetworkedClient::process`.
        {
            let mut sim = self.sim.lock();
            if sim.sim_state.awaiting_resync && is_bufferable_during_resync(&input) {
                sim.sim_state.buffered_inputs.push_back(input);
                return vec![];
            }
        }
        match input {
            ClientInput::ReceiveTick {
                tick: _,
                segment_mutations_applied,
                world_mutations_applied,
                world_checksums,
            } => {
                // `ReceiveTick.tick` is not
                // read — the drone-output ingest + its
                // replay-rejection cursor live on the paired
                // `ReceiveAddonTick` (emitted immediately before this
                // input).
                let mut sim = self.sim.lock();
                // Outer guard mirrors the bare `NetworkedClient::handle_tick`:
                // skip the entire phase chain if not Running.
                if !matches!(sim.sim_state.state, ClientState::Running) {
                    return vec![];
                }
                let SimSlot {
                    host,
                    sim_state,
                    spatial,
                } = &mut *sim;

                // Sim phase (long) — services write
                // is acquired up front because `UniverseOp::RemoveWorld`
                // applies during this phase and must scrub services
                // entries in lockstep. Render reads block for the full
                // sim phase, not just the brief sync_render_caches
                // window. Steady-state cost is one write-lock
                // acquisition per ReceiveTick; only `RemoveWorld`
                // applies actually mutate services here.
                let mut services = self.services.write();
                let mut outputs =
                    handle_tick_sim_phase_inner(host, sim_state, &mut services, spatial);

                // Drain deferred bundles whose `at_tick`
                // matches the post-sim cursor. Subscribe-driven
                // resync stashes the new world's bundle until the
                // universe catches up. Services-write already held.
                {
                    outputs.extend(apply_deferred_world_bundles_inner(
                        host.universe_mut(),
                        sim_state,
                        &mut services,
                        spatial,
                    ));
                }

                // Sync phase. Re-uses the outer services-write guard
                // (already acquired for the sim phase).
                sync_render_caches_inner(host, sim_state, &mut services, spatial);

                // Post-sync wire bookkeeping. Overlay reconciliation
                // (compares predictions against authoritative
                // `op_results`, emits `PendingResultMismatch` etc.).
                // Re-uses the outer services-write guard.
                {
                    let registries = services.split_overlay_and_pending_mut();
                    outputs.extend(handle_tick_post_sync_phase_inner(
                        host,
                        sim_state,
                        registries,
                        segment_mutations_applied,
                        world_mutations_applied,
                        world_checksums,
                        spatial,
                    ));
                }
                // Late-publish the spatial render half — INSIDE the outer
                // services-write guard (held since the sim phase), so no
                // render thread can observe the post-sync ghost teardown's
                // real-entity-in-cache + ghost-still-projected double-draw
                // through a reader window. Generation-gated (free unless the
                // post-sync phase mutated an addon registry). Mirrors the
                // bare `NetworkedClient::handle_tick` late-publish.
                services.publish_spatial_render(spatial);
                outputs
            }
            ClientInput::ReceiveAddonTick { tag, payload } => {
                // Mirrors the bare
                // `NetworkedClient::apply_addon_tick` →
                // `handle_spatial_tick`: decode the generic frame, then
                // sim-mutex only, `ClientState::Running` guard mirroring
                // the paired `ReceiveTick`.
                if tag != crate::SPATIAL_ADDON_TAG {
                    return vec![];
                }
                let Ok(spatial) = decode_addon_frame::<SpatialTick>(&payload) else {
                    return vec![];
                };
                let mut sim = self.sim.lock();
                if !matches!(sim.sim_state.state, ClientState::Running) {
                    return vec![];
                }
                // Guard + cursor + stash only (mirrors the
                // bare `handle_spatial_tick`). The ingest is deferred to
                // the paired `ReceiveTick`'s `tick_sim_inner`
                // (post-mutation), so only `sim_state` is needed here —
                // the ingest's `host`/`spatial` borrows move to the
                // consume site.
                let sim_state = &mut sim.sim_state;
                apply_drone_outputs(
                    sim_state,
                    spatial.tick,
                    spatial.drone_outputs,
                    spatial.capacity_updates,
                    spatial.evicted_suppliers,
                    spatial.construction_events,
                    spatial.cargo_dropped,
                );
                // Mirror the bare-client path's
                // stash of the per-world spatial checksums for the
                // post-sync desync-detection loop. Always-stash (even
                // empty Arc on off-cadence ticks) so a previous tick's
                // value doesn't leak forward.
                sim_state.pending_spatial_world_checksums =
                    std::sync::Arc::clone(&spatial.spatial_world_checksums);
                // Mirror the bare-client
                // path's `spatial_segment_mutations_applied` drain.
                let mut outputs: Vec<ClientOutput> = Vec::new();
                for applied in spatial.spatial_segment_mutations_applied.iter() {
                    // Ack OUR request only — guard by handle (request_id is
                    // client-local + collides across originators, and
                    // server-origin applies carry request_id 0). Matches
                    // the bare client's `handle_spatial_tick`.
                    if sim_state
                        .requests
                        .request_to_handle
                        .get(&applied.request_id)
                        == Some(&applied.handle)
                    {
                        sim_state
                            .requests
                            .request_to_handle
                            .remove(&applied.request_id);
                    }
                    outputs.push(ClientOutput::SpatialMutationApplied(Box::new(
                        applied.clone(),
                    )));
                }
                // Mirror the bare-client ghost-applied drain +
                // placeholder teardown. The placeholder drop needs `services`,
                // so take the services write lock (sim-before-services order)
                // only when there are ghost applies — keeps the hot
                // ghost-free tick a sim-mutex-only path.
                if !spatial.ghost_mutations_applied.is_empty() {
                    let mut services = self.services.write();
                    let registries = services.split_overlay_and_pending_mut();
                    for applied in spatial.ghost_mutations_applied.iter() {
                        // Ack OUR request only — guard by handle (request_id is
                        // client-local + collides across originators). Matches
                        // the bare client's `handle_spatial_tick`.
                        if sim_state
                            .requests
                            .request_to_handle
                            .get(&applied.request_id)
                            == Some(&applied.handle)
                        {
                            sim_state
                                .requests
                                .request_to_handle
                                .remove(&applied.request_id);
                        }
                        registries
                            .pending_ghost_constructions
                            .drop_by_handle(applied.handle);
                        // id_mappings cross-check deferred — per-world spatial checksum is the backstop
                        outputs.push(ClientOutput::GhostMutationApplied(Box::new(
                            applied.clone(),
                        )));
                    }
                }
                outputs
            }
            ClientInput::ReceiveWelcome {
                assigned_worlds,
                initial_tick: _, // TODO(netcode): Use initial_tick to sync universe tick counter on mid-session join
            } => {
                let mut sim = self.sim.lock();
                let SimSlot {
                    host, sim_state, ..
                } = &mut *sim;
                handle_welcome_inner(host.universe_mut(), sim_state, assigned_worlds)
            }
            ClientInput::ReceiveUniverseContext { context } => {
                // Takes the services write lock to wholesale-
                // clear overlay + pending constructions, which would
                // otherwise hold dangling predictions against the
                // pre-apply universe.
                let mut sim = self.sim.lock();
                let SimSlot {
                    host,
                    sim_state,
                    spatial,
                } = &mut *sim;
                let mut services = self.services.write();
                handle_universe_context_inner(
                    host.universe_mut(),
                    sim_state,
                    &mut services,
                    spatial,
                    *context,
                )
            }
            ClientInput::ReceiveAddonUniverseContext { tag, payload } => {
                // Mirrors the bare
                // `NetworkedClient::apply_addon_universe_context` →
                // `handle_spatial_universe_context`: decode the generic
                // frame, then sim-mutex only (no overlay/pending clear —
                // that stays with the core `ReceiveUniverseContext`). The
                // server emits this immediately before the core context;
                // the two appliers touch disjoint `Universe` fields
                // (order immaterial).
                if tag != crate::SPATIAL_ADDON_TAG {
                    return vec![];
                }
                let Ok(spatial) = decode_addon_frame::<SpatialUniverseContext>(&payload) else {
                    return vec![];
                };
                let mut sim = self.sim.lock();
                // `SimSlot.spatial` (the `SpatialSim`) bound as
                // `spatial_sim`; the decoded `spatial` is the
                // `SpatialUniverseContext`.
                let SimSlot {
                    host,
                    sim_state,
                    spatial: spatial_sim,
                } = &mut *sim;
                handle_spatial_universe_context_inner(
                    host.universe_mut(),
                    sim_state,
                    spatial_sim,
                    spatial,
                )
            }
            ClientInput::ReceiveSegmentMutationScheduled(scheduled) => {
                // Lock order: sim before services. Overlay lives on
                // services; mutation lifecycle hooks need both.
                let mut sim = self.sim.lock();
                let current_tick = sim.host.universe().current_tick();
                let mut services = self.services.write();
                let registries = services.split_overlay_and_pending_mut();
                handle_segment_mutation_scheduled_inner(
                    &mut sim.sim_state,
                    registries,
                    scheduled,
                    current_tick,
                )
            }
            ClientInput::ReceiveSegmentMutationRejected(rejected) => {
                let mut sim = self.sim.lock();
                let mut services = self.services.write();
                let registries = services.split_overlay_and_pending_mut();
                handle_segment_mutation_rejected_inner(&mut sim.sim_state, registries, rejected)
            }
            ClientInput::ReceiveWorldMutationScheduled(scheduled) => {
                let mut sim = self.sim.lock();
                let current_tick = sim.host.universe().current_tick();
                handle_world_mutation_scheduled_inner(&mut sim.sim_state, scheduled, current_tick)
            }
            ClientInput::ReceiveWorldMutationRejected(rejected) => {
                let mut sim = self.sim.lock();
                handle_world_mutation_rejected_inner(&mut sim.sim_state, rejected)
            }
            ClientInput::ReceiveAddonScheduled { tag, payload } => {
                if tag != crate::SPATIAL_ADDON_TAG {
                    return vec![];
                }
                // Decode the tag-0 `SpatialAddonScheduled` wrapper and route
                // per family, mirroring the bare client's
                // `apply_addon_scheduled`. The segment arm is sim-mutex only;
                // the ghost arm also needs the services write lock for the
                // placeholder rebind (sim-before-services order).
                let Ok(scheduled) =
                    decode_addon_frame::<factory_drone::mutation::SpatialAddonScheduled>(&payload)
                else {
                    return vec![];
                };
                match scheduled {
                    factory_drone::mutation::SpatialAddonScheduled::Segment(s) => {
                        let mut sim = self.sim.lock();
                        let current_tick = sim.host.universe().current_tick();
                        handle_spatial_segment_mutation_scheduled_inner(
                            &mut sim.sim_state,
                            s,
                            current_tick,
                        )
                    }
                    factory_drone::mutation::SpatialAddonScheduled::Ghost(s) => {
                        let mut sim = self.sim.lock();
                        let current_tick = sim.host.universe().current_tick();
                        let mut services = self.services.write();
                        let registries = services.split_overlay_and_pending_mut();
                        handle_ghost_mutation_scheduled_inner(
                            &mut sim.sim_state,
                            registries,
                            s,
                            current_tick,
                        )
                    }
                    // the server-origin spatial-universe arm is
                    // sim-mutex only (touches `sim_state.requests`, no services).
                    factory_drone::mutation::SpatialAddonScheduled::Universe(s) => {
                        let mut sim = self.sim.lock();
                        let current_tick = sim.host.universe().current_tick();
                        handle_spatial_universe_mutation_scheduled_inner(
                            &mut sim.sim_state,
                            s,
                            current_tick,
                        )
                    }
                }
            }
            ClientInput::ReceiveAddonMutationRejected { tag, payload } => {
                if tag != crate::SPATIAL_ADDON_TAG {
                    return vec![];
                }
                let Ok(rejected) =
                    decode_addon_frame::<factory_drone::mutation::SpatialAddonRejected>(&payload)
                else {
                    return vec![];
                };
                match rejected {
                    factory_drone::mutation::SpatialAddonRejected::Segment(r) => {
                        let mut sim = self.sim.lock();
                        handle_spatial_mutation_rejected_inner(&mut sim.sim_state, r)
                    }
                    factory_drone::mutation::SpatialAddonRejected::Ghost(r) => {
                        let mut sim = self.sim.lock();
                        let mut services = self.services.write();
                        let registries = services.split_overlay_and_pending_mut();
                        handle_ghost_mutation_rejected_inner(&mut sim.sim_state, registries, r)
                    }
                }
            }
            ClientInput::ReceiveUniverseMutationScheduled(scheduled) => {
                let mut sim = self.sim.lock();
                let current_tick = sim.host.universe().current_tick();
                handle_universe_mutation_scheduled_inner(
                    &mut sim.sim_state,
                    scheduled,
                    current_tick,
                )
            }
            ClientInput::ReceiveUniverseMutationApplied(applied) => {
                let mut sim = self.sim.lock();
                handle_universe_mutation_applied_inner(&mut sim.sim_state, applied)
            }
            ClientInput::ReceiveCancelled(msg) => {
                let mut sim = self.sim.lock();
                let mut services = self.services.write();
                let registries = services.split_overlay_and_pending_mut();
                handle_cancelled_inner(&mut sim.sim_state, registries, msg)
            }
            ClientInput::ReceiveWorldSubscribed(ack) => {
                let mut sim = self.sim.lock();
                let SimSlot {
                    host, sim_state, ..
                } = &mut *sim;
                handle_world_subscribed_inner(host.universe_mut(), sim_state, ack)
            }
            ClientInput::ReceiveSubscribeRejected(rejection) => {
                let mut sim = self.sim.lock();
                handle_subscribe_rejected_inner(&mut sim.sim_state, rejection)
            }
            ClientInput::ReceiveWorldUnsubscribed(ack) => {
                // Drop the world from the local universe
                // and scrub every services-side bookkeeping slice —
                // both sim and services need write access.
                let mut sim = self.sim.lock();
                let SimSlot {
                    host,
                    sim_state,
                    spatial,
                } = &mut *sim;
                let mut services = self.services.write();
                handle_world_unsubscribed_inner(
                    host.universe_mut(),
                    sim_state,
                    &mut services,
                    spatial,
                    ack,
                )
            }
            ClientInput::ReceiveAddonWorldSnapshot {
                tag,
                world,
                payload,
            } => {
                // Mirrors the bare
                // client: decode the generic frame, sim-mutex only; stash
                // the addon half keyed by `world`. The paired
                // `ReceiveWorldSnapshot` (the very next world bundle —
                // server emits addon-then-core) pops it inside
                // `handle_world_snapshot_bundle_inner` and runs the
                // defer-or-apply decision on the pair.
                if tag != crate::SPATIAL_ADDON_TAG {
                    return vec![];
                }
                let Ok(bundle) = decode_addon_frame::<SpatialWorldBundle>(&payload) else {
                    return vec![];
                };
                debug_assert_eq!(bundle.world_id, world);
                let mut sim = self.sim.lock();
                sim.sim_state
                    .pending_spatial_world_bundles
                    .insert(world, bundle);
                vec![]
            }
            ClientInput::ReceiveWorldSnapshot { bundle } => {
                // Universe-side apply touches universe
                // state AND clears ClientServices observations for
                // the segments being REPLACE'd, so this takes both
                // locks (sim then services). `handle_world_snapshot_bundle_inner`
                // pops the paired spatial half (stashed by the
                // immediately-preceding `ReceiveAddonWorldSnapshot`)
                // and applies/defers the pair.
                let mut sim = self.sim.lock();
                let SimSlot {
                    host,
                    sim_state,
                    spatial,
                } = &mut *sim;
                let mut services = self.services.write();
                handle_world_snapshot_bundle_inner(
                    host.universe_mut(),
                    sim_state,
                    &mut services,
                    spatial,
                    *bundle,
                )
            }
            ClientInput::ReceiveResyncComplete {
                at_tick,
                worlds: _,
                assigned_worlds,
                kind,
            } => {
                // Drain the buffer. See
                // `NetworkedClient::handle_resync_complete` for the
                // full vs subscribe-driven semantics. The recursive
                // `self.process(input)` calls re-acquire locks per
                // entry, which is fine in the cold post-resync path.
                let buffered = {
                    let mut sim = self.sim.lock();
                    let SimSlot {
                        host, sim_state, ..
                    } = &mut *sim;
                    match kind {
                        factory_protocol::ResyncKind::Full => {
                            host.universe_mut().set_current_tick(at_tick);
                            sim_state.last_drone_apply_tick = at_tick;
                            // Drop any stashed drone
                            // bundle — it references pre-resync state
                            // (mirrors `NetworkedClient::handle_resync_complete`).
                            sim_state.pending_drone_ingest = None;
                            // Clear the paired capacity stash too.
                            sim_state.pending_capacity_updates = None;
                            // And the paired eviction stash —
                            // a stale pre-resync eviction must not survive a
                            // Full resync (it would scrub a freshly-resynced
                            // same-`StationRef` row). Mirrors the bare
                            // `NetworkedClient::handle_resync_complete`.
                            sim_state.pending_supplier_evictions = None;
                            // Drop the stashed ghost-event and
                            // cargo-drop notifications too — both are pre-resync
                            // and the resync carriers rebuild the relevant state
                            // (matches the bare `handle_resync_complete`).
                            sim_state.pending_construction_ingest = None;
                            sim_state.pending_cargo_dropped = None;
                        }
                        factory_protocol::ResyncKind::SubscribeDriven => {
                            // No cursor jump — buffered ticks
                            // advance the universe naturally.
                        }
                    }
                    sim_state.assigned_worlds = assigned_worlds;
                    sim_state.awaiting_resync = false;
                    std::mem::take(&mut sim_state.buffered_inputs)
                };
                let mut outputs: Vec<ClientOutput> = Vec::new();
                for input in buffered {
                    if is_stale_buffered_input(&input, at_tick, kind) {
                        continue;
                    }
                    outputs.extend(self.process(input));
                }
                // Apply any deferred bundle whose at_tick matches the
                // post-drain cursor.
                {
                    let mut sim = self.sim.lock();
                    let SimSlot {
                        host,
                        sim_state,
                        spatial,
                    } = &mut *sim;
                    let mut services = self.services.write();
                    outputs.extend(apply_deferred_world_bundles_inner(
                        host.universe_mut(),
                        sim_state,
                        &mut services,
                        spatial,
                    ));
                }
                outputs
            }
            ClientInput::Disconnected => {
                let mut sim = self.sim.lock();
                handle_disconnected_inner(&mut sim.sim_state)
            }
        }
    }

    /// Render entry point. Returns a guard holding a services read lock;
    /// call [`RenderViewGuard::view`] to construct a fresh
    /// [`RenderView`] borrow on each call. Multiple concurrent guards
    /// are fine (RwLock readers don't contend).
    pub fn render_view(&self) -> RenderViewGuard<'_> {
        RenderViewGuard {
            services: self.services.read(),
        }
    }

    /// Mutate the observation set under both locks (sim for universe
    /// reads during eager-sync, services-write for cache mutation). The
    /// closure receives a [`ObservationMut`] scoped to `world` and
    /// returns whatever `R` the caller wants. Returns `None` if `world`
    /// doesn't exist in the universe.
    ///
    /// Lock order: sim before services.
    ///
    /// Example:
    /// ```ignore
    /// client.with_observation(world, |obs| {
    ///     obs.observe_factory(seg, fid);
    ///     obs.set_observed_power_buffers(seg, &buffer_ids);
    /// });
    /// ```
    pub fn with_observation<F, R>(&self, world: WorldId, f: F) -> Option<R>
    where
        F: FnOnce(&mut ObservationMut<'_>) -> R,
    {
        let mut sim = self.sim.lock();
        let mut services = self.services.write();
        // Validate the world exists before constructing ObservationMut.
        // ObservationMut::new doesn't itself check; the per-method
        // `contains_segment` check inside it relies on the world being
        // present.
        let SimSlot { host, spatial, .. } = &mut *sim;
        host.universe().world(world)?;
        let mut obs =
            ObservationMut::from_parts(&mut services, host.universe_mut(), spatial, world);
        Some(f(&mut obs))
    }

    /// Escape hatch: borrow the sim slot under the sim Mutex. Intended
    /// for advanced setup-time uses (e.g. `process(ClientInput::*)`
    /// dispatch on the bare client) until a higher-level API lands.
    /// Holds only the sim Mutex — services reads are unaffected.
    pub fn lock_sim(&self) -> SimGuard<'_> {
        SimGuard {
            inner: self.sim.lock(),
        }
    }
}

/// Read-side guard returned by [`ConcurrentNetworkedClient::render_view`].
///
/// Holds an `RwLockReadGuard` on the services lock for its lifetime.
/// Call [`Self::view`] to materialise a [`RenderView`] borrow each time
/// you need one — that avoids the self-referential-struct problem of
/// storing the view alongside the guard.
pub struct RenderViewGuard<'a> {
    services: RwLockReadGuard<'a, ClientServices>,
}

impl<'a> RenderViewGuard<'a> {
    /// Returns a fresh [`RenderView`] borrowing from the held services
    /// guard. Cheap (single reborrow); call as often as needed.
    pub fn view(&self) -> RenderView<'_> {
        RenderView::from_services(&self.services)
    }

    /// Constructor used by sibling concurrent wrappers in other crates
    /// (`factory-host::concurrent::ConcurrentListenHost::render_view`)
    /// so they can return the same guard type. Not for direct use —
    /// prefer [`ConcurrentNetworkedClient::render_view`].
    #[doc(hidden)]
    pub fn from_read_guard(services: RwLockReadGuard<'a, ClientServices>) -> Self {
        Self { services }
    }
}

/// Sim-side write guard returned by
/// [`ConcurrentNetworkedClient::lock_sim`].
///
/// Holds the sim Mutex for its lifetime. Exposes accessors for the inner
/// pieces so callers can drive setup-time state changes that aren't yet
/// on the wrapper's higher-level API.
pub struct SimGuard<'a> {
    inner: MutexGuard<'a, SimSlot>,
}

impl<'a> SimGuard<'a> {
    /// Returns the held [`Universe`] (read-only).
    pub fn universe(&self) -> &Universe {
        self.inner.host.universe()
    }

    /// Returns the held paired spatial/drone driver (read-only).
    /// `SimSlot` field
    /// accessor parallel to [`Self::universe`].
    ///
    /// **This holds the sim mutex** — a renderer reading flights here blocks
    /// `tick_sim`. To draw drone flights without the sim lock, use
    /// [`ConcurrentNetworkedClient::render_view`] (the services-read
    /// projection) instead; this accessor is for non-render uses (setup-time
    /// state changes, tests, tooling).
    pub fn spatial(&self) -> &SpatialSim {
        &self.inner.spatial
    }

    /// Returns the held [`SimHost`] mutably.
    pub fn host_mut(&mut self) -> &mut SimHost {
        &mut self.inner.host
    }

    /// Returns the held [`SimState`] mutably.
    pub fn sim_state_mut(&mut self) -> &mut SimState {
        &mut self.inner.sim_state
    }
}

/// Services-write guard. Exposed for advanced uses that need direct
/// services mutation without going through [`ObservationMut`]. Holds the
/// services RwLock as a writer; render reads block until this guard is
/// dropped.
pub struct ServicesWriteGuard<'a> {
    inner: RwLockWriteGuard<'a, ClientServices>,
}

impl<'a> ServicesWriteGuard<'a> {
    pub fn services_mut(&mut self) -> &mut ClientServices {
        &mut self.inner
    }
}

impl ConcurrentNetworkedClient {
    /// Holds the services-write lock for the returned guard's lifetime.
    /// Render reads block until the guard drops.
    pub fn lock_services_write(&self) -> ServicesWriteGuard<'_> {
        ServicesWriteGuard {
            inner: self.services.write(),
        }
    }
}

// Compile-time Send + Sync assertion — the wrapper is the type users
// share across threads via `Arc<…>`.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ConcurrentNetworkedClient>();
};
