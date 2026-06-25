//! Multi-threaded sim/render wrapper around [`crate::ListenHost`].
//!
//! Sibling to [`factory_client::concurrent::ConcurrentNetworkedClient`].
//! Holds the sim-side pieces (host + sim_state + server) under a
//! [`parking_lot::Mutex`] and the render caches
//! ([`factory_client::ClientServices`]) under a [`parking_lot::RwLock`].
//! A sim thread runs [`ConcurrentListenHost::tick`] (or the explicit
//! [`ConcurrentListenHost::tick_sim`] + [`ConcurrentListenHost::sync_render_caches`] split) without
//! blocking render threads holding read guards on the services lock,
//! except for the brief services-write window during sync.
//!
//! ## Lock order
//!
//! Always **sim before services**. Every method that takes both locks
//! acquires sim first.
//!
//! ## Setup-time pattern
//!
//! Build the bare [`crate::ListenHost`] with all setup-time state
//! (initial segments, observation set, power topology, fluid networks,
//! etc.) using its existing single-threaded API, then [`ConcurrentListenHost::from_inner`]
//! to wrap and share via `Arc<…>`. Mid-run direct-universe mutation is
//! not supported on the wrapper — gameplay mutations go through
//! [`ConcurrentListenHost::tick`] as `LocalClientRequest::Mutation` entries.
//! Tests that need to mutate the universe between ticks round-trip via
//! [`ConcurrentListenHost::into_inner`] + [`ConcurrentListenHost::from_inner`].

use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use factory_client::concurrent::RenderViewGuard;
use factory_client::factory_core::SimHost;
use factory_client::factory_core::world::Universe;
use factory_client::world::ObservationMut;
use factory_client::{ClientServices, RenderView, SimState, sync_render_caches_inner};
use factory_server::ServerSubsystem;
use factory_types::WorldId;

use crate::{ListenHost, LocalClientEvent, LocalClientRequest, tick_sim_inner};

/// Sim-side state held under one Mutex. Carved out of `ListenHost` so
/// the long-phase `tick_sim_inner` can hold one lock guard while
/// render threads take read guards on the disjoint services lock.
pub struct SimSlot {
    pub(crate) host: SimHost,
    pub(crate) server: ServerSubsystem,
    pub(crate) sim_state: SimState,
    /// The listen-host's paired
    /// spatial/drone driver (the client's `SpatialSim` — server-mode,
    /// scheduler runs, server-authoritative). Held under the same sim
    /// `Mutex` as `host`/`server`/`sim_state`.
    pub(crate) spatial: factory_drone::SpatialSim,
}

/// Multi-threaded wrapper around [`ListenHost`].
///
/// See module docs for the lock structure, lock order, and setup pattern.
pub struct ConcurrentListenHost {
    sim: Mutex<SimSlot>,
    services: RwLock<ClientServices>,
}

impl ConcurrentListenHost {
    /// Wraps a single-threaded [`ListenHost`]. All setup-time state
    /// (segments, power/fluid topology, observation set, server config)
    /// is preserved.
    pub fn from_inner(inner: ListenHost) -> Self {
        let (host, server, sim_state, services, spatial) = inner.into_parts();
        Self {
            sim: Mutex::new(SimSlot {
                host,
                server,
                sim_state,
                spatial,
            }),
            services: RwLock::new(services),
        }
    }

    /// Reverse of [`Self::from_inner`]. Useful for shutdown, test
    /// teardown, and one-off setup-time mutations that aren't on the
    /// concurrent wrapper's API surface.
    pub fn into_inner(self) -> ListenHost {
        let SimSlot {
            host,
            server,
            sim_state,
            spatial,
        } = self.sim.into_inner();
        let services = self.services.into_inner();
        ListenHost::from_parts(host, server, sim_state, services, spatial)
    }

    /// Phase 1 (sim advance): forward `LocalClientRequest`s through the
    /// authoritative server pipeline, run the tick. Holds only the sim
    /// Mutex. Render threads holding read guards on services are
    /// unaffected for the duration. Returns translated `LocalClientEvent`s.
    /// Cache-sync deltas land in segment dirty/removed bitmaps as a
    /// side effect; call [`Self::sync_render_caches`] afterwards.
    pub fn tick_sim(&self, inputs: Vec<LocalClientRequest>) -> Vec<LocalClientEvent> {
        let mut sim = self.sim.lock();
        let SimSlot {
            host,
            server,
            sim_state: _,
            spatial,
        } = &mut *sim;
        tick_sim_inner(host, server, spatial, inputs)
    }

    /// Phase 2 (sync render caches). Acquires both locks: sim then
    /// services-write. Brief by design. Lock order: **sim before
    /// services**, always.
    pub fn sync_render_caches(&self) {
        let mut sim = self.sim.lock();
        let mut services = self.services.write();
        let SimSlot {
            host,
            sim_state,
            server: _,
            spatial,
        } = &mut *sim;
        sync_render_caches_inner(host, sim_state, &mut services, spatial);
    }

    /// Convenience: [`Self::tick_sim`] then overlay dispatch then
    /// [`Self::sync_render_caches`]. Each step takes its own lock
    /// guard. Lock order between phases: services-write briefly for
    /// overlay dispatch, then sim-then-services for sync.
    pub fn tick(&self, inputs: Vec<LocalClientRequest>) -> Vec<LocalClientEvent> {
        let mut outputs = self.tick_sim(inputs);
        // Phase 1.5: overlay symmetry (mirrors `ListenHost::tick`).
        // Brief services-write guard for overlay reconciliation.
        {
            let mut services = self.services.write();
            let (overlay, pending_constructions, pending_removals) =
                services.split_overlay_and_pending_mut();
            crate::dispatch_overlay_events(
                overlay,
                pending_constructions,
                pending_removals,
                &mut outputs,
            );
        }
        self.sync_render_caches();
        outputs
    }

    /// Render entry point. Returns a guard holding a services read lock;
    /// call [`RenderViewGuard::view`] to construct a fresh
    /// [`RenderView`] borrow on each call.
    pub fn render_view(&self) -> RenderViewGuard<'_> {
        // Construct the guard via factory-client's helper so the same
        // RenderViewGuard type backs both wrappers.
        ConcurrentListenHost::render_view_from_lock(self.services.read())
    }

    fn render_view_from_lock(read: RwLockReadGuard<'_, ClientServices>) -> RenderViewGuard<'_> {
        // Bridge: factory_client::concurrent::RenderViewGuard wraps a
        // RwLockReadGuard<ClientServices>. We hold one already; pass it
        // through via the public constructor.
        factory_client::concurrent::RenderViewGuard::from_read_guard(read)
    }

    /// Mutate the observation set under both locks. See
    /// [`ConcurrentNetworkedClient::with_observation`](factory_client::concurrent::ConcurrentNetworkedClient::with_observation)
    /// for the closure pattern.
    pub fn with_observation<F, R>(&self, world: WorldId, f: F) -> Option<R>
    where
        F: FnOnce(&mut ObservationMut<'_>) -> R,
    {
        let mut sim = self.sim.lock();
        let mut services = self.services.write();
        let SimSlot { host, spatial, .. } = &mut *sim;
        host.universe().world(world)?;
        let mut obs =
            ObservationMut::from_parts(&mut services, host.universe_mut(), spatial, world);
        Some(f(&mut obs))
    }

    /// Escape hatch: borrow the sim slot under the sim Mutex. Intended
    /// for uses that aren't yet on the wrapper's higher-level API
    /// (e.g. drone-network management, server-config tweaks). Holds only
    /// the sim Mutex — services reads are unaffected.
    pub fn lock_sim(&self) -> SimGuard<'_> {
        SimGuard {
            inner: self.sim.lock(),
        }
    }

    /// Holds the services-write lock for the returned guard's lifetime.
    /// Render reads block until the guard drops. Use sparingly.
    pub fn lock_services_write(&self) -> ServicesWriteGuard<'_> {
        ServicesWriteGuard {
            inner: self.services.write(),
        }
    }
}

/// Sim-side write guard returned by [`ConcurrentListenHost::lock_sim`].
pub struct SimGuard<'a> {
    inner: MutexGuard<'a, SimSlot>,
}

impl<'a> SimGuard<'a> {
    pub fn universe(&self) -> &Universe {
        self.inner.host.universe()
    }
    /// Paired spatial/drone driver;
    /// `SimSlot` field accessor parallel to
    /// [`Self::universe`].
    pub fn spatial(&self) -> &factory_drone::SpatialSim {
        &self.inner.spatial
    }
    /// Mutable paired spatial/drone driver.
    pub fn spatial_mut(&mut self) -> &mut factory_drone::SpatialSim {
        &mut self.inner.spatial
    }
    pub fn host_mut(&mut self) -> &mut SimHost {
        &mut self.inner.host
    }
    pub fn server_mut(&mut self) -> &mut ServerSubsystem {
        &mut self.inner.server
    }
    pub fn sim_state_mut(&mut self) -> &mut SimState {
        &mut self.inner.sim_state
    }
}

/// Services-write guard.
pub struct ServicesWriteGuard<'a> {
    inner: RwLockWriteGuard<'a, ClientServices>,
}

impl<'a> ServicesWriteGuard<'a> {
    pub fn services_mut(&mut self) -> &mut ClientServices {
        &mut self.inner
    }
}

// Compile-time Send + Sync assertion — the wrapper is the type users
// share across threads via `Arc<…>`.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ConcurrentListenHost>();
};

// Silence "unused import" — RenderView is exported for callers via
// `RenderViewGuard::view()`'s return type but not directly referenced
// in this module's body.
#[allow(dead_code)]
fn _force_render_view_in_scope(_: RenderView<'_>) {}
