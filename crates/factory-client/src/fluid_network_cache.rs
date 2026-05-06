//! Fluid network pool cache for smooth tank-fill rendering.
//!
//! This module provides [`FluidNetworkPoolCacheEntry`] and
//! [`FluidNetworkPoolCache`] for caching per-network pool state with sub-tick
//! interpolation. Tank fill visualization derives from the enclosing fluid
//! network's pool level — [`FluidTank`](factory_core::fluid::FluidTankArrays)
//! stores only `capacity + node`, so the authoritative animated quantity is
//! the network's `pool_level`, proportioned by tank capacity on render.
//!
//! # Design
//!
//! - **Per-network entries**, not per-tank — multiple tanks on the same
//!   network share one cache entry.
//! - **Observation keyed by [`FluidTankRef`]** rather than
//!   [`FluidNetworkRef`]: a tank's network membership is derived from its
//!   node and can change under pipe splits/merges. Storing tank refs and
//!   re-resolving to network on every sync keeps observation correct across
//!   topology mutations. Sibling tank observations on the same network
//!   refcount naturally — unobserving one tank stops the network only if no
//!   observed tank still resolves to it.
//! - **Signed pool rate**: uses
//!   [`FluidNetwork::pool_rate_per_tick`](factory_core::fluid::FluidNetwork::pool_rate_per_tick)
//!   which accounts for both passive-fill and consumer drain (throttled by
//!   satisfaction). One-sided rates like `pool_net_drain_rate` or
//!   `passive_surplus_per_tick` alone freeze the opposite regime.

use std::collections::HashMap;

use factory_types::{FluidNetworkRef, FluidTankRef, FluidVolume, Ticks};

use crate::RenderTick;

/// Cached pool state for a single fluid network.
///
/// Stores the pool level + capacity at sync time plus the signed per-tick
/// change rate. Interpolation reads `level + rate * elapsed` clamped to
/// `[0, capacity]`.
#[derive(Debug, Clone, Default)]
pub struct FluidNetworkPoolCacheEntry {
    /// Tick when this entry was last synced.
    sync_tick: Ticks,
    /// Pool level (mB) at sync time.
    pool_level: f32,
    /// Pool capacity (mB). Constant between structural mutations.
    pool_capacity: f32,
    /// Signed per-tick rate in mB/tick: positive = filling, negative = draining.
    /// Sourced from `FluidNetwork::pool_rate_per_tick`.
    pool_rate_per_tick: f32,
    /// Network satisfaction ratio (0.0-1.0+), surfaced for display.
    satisfaction: f32,
}

impl FluidNetworkPoolCacheEntry {
    /// Updates this entry from authoritative network state.
    pub fn sync(
        &mut self,
        pool_level: FluidVolume,
        pool_capacity: FluidVolume,
        pool_rate_per_tick: i64,
        satisfaction: u64,
        tick: Ticks,
    ) {
        self.sync_tick = tick;
        self.pool_level = pool_level as f32;
        self.pool_capacity = pool_capacity as f32;
        self.pool_rate_per_tick = pool_rate_per_tick as f32;
        self.satisfaction = satisfaction as f32 / factory_core::fluid::FLUID_SCALE as f32;
    }

    /// Interpolated pool level at the given render tick, clamped to
    /// `[0, pool_capacity]`.
    pub fn interpolated_level(&self, render: RenderTick) -> f32 {
        let elapsed = render.elapsed_from(self.sync_tick);
        let raw = self.pool_level + self.pool_rate_per_tick * elapsed;
        raw.clamp(0.0, self.pool_capacity)
    }

    /// Pool capacity in mB (as f32 for rendering).
    pub fn pool_capacity(&self) -> f32 {
        self.pool_capacity
    }

    /// Network satisfaction ratio as a float (1.0 = 100%).
    pub fn satisfaction(&self) -> f32 {
        self.satisfaction
    }

    /// Proportional fill level for a tank of the given capacity at the
    /// render tick. If the network has `pool_capacity = 0` (no tanks) this
    /// returns 0.
    pub fn tank_fill(&self, render: RenderTick, tank_capacity: FluidVolume) -> f32 {
        if self.pool_capacity <= 0.0 {
            return 0.0;
        }
        let level = self.interpolated_level(render);
        level * (tank_capacity as f32) / self.pool_capacity
    }

    /// Tick at which this entry was last synced.
    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }
}

/// Per-world pool cache: observed tanks (stored verbatim for topology
/// robustness) plus network-keyed cache entries.
///
/// Keyed on [`FluidNetworkRef`] rather than [`FluidNetworkId`](factory_types::FluidNetworkId) so
/// cross-segment networks (which share no ID space) coexist safely. Tank
/// observation uses [`FluidTankRef`] so pipe mutations that reassign a
/// tank's network don't strand the observation on a stale network.
#[derive(Debug, Clone, Default)]
pub struct FluidNetworkPoolCache {
    /// Tanks the renderer is observing, sorted + deduped.
    observed_tanks: Vec<FluidTankRef>,
    /// Cache entries, keyed by the tank's resolved network at sync time.
    entries: HashMap<FluidNetworkRef, FluidNetworkPoolCacheEntry>,
}

impl FluidNetworkPoolCache {
    /// Replaces the observed-tank set (sorted + deduped).
    pub fn set_observed(&mut self, tanks: &[FluidTankRef]) {
        self.observed_tanks.clear();
        self.observed_tanks.extend_from_slice(tanks);
        self.observed_tanks.sort_unstable();
        self.observed_tanks.dedup();
    }

    /// Adds a tank to the observation set. No-op if already observed.
    pub fn observe(&mut self, tank: FluidTankRef) {
        match self.observed_tanks.binary_search(&tank) {
            Ok(_) => {}
            Err(pos) => self.observed_tanks.insert(pos, tank),
        }
    }

    /// Removes a tank from the observation set.
    pub fn unobserve(&mut self, tank: FluidTankRef) {
        if let Ok(pos) = self.observed_tanks.binary_search(&tank) {
            self.observed_tanks.remove(pos);
        }
    }

    /// Returns `true` if the tank is in the observation set.
    pub fn is_observed(&self, tank: FluidTankRef) -> bool {
        self.observed_tanks.binary_search(&tank).is_ok()
    }

    /// Returns the sorted list of observed tank refs.
    pub fn observed_tanks(&self) -> &[FluidTankRef] {
        &self.observed_tanks
    }

    /// Returns the cache entry for a network, if any.
    pub fn get(&self, network: FluidNetworkRef) -> Option<&FluidNetworkPoolCacheEntry> {
        self.entries.get(&network)
    }

    /// Gets or creates the entry for a network (intended for internal sync).
    pub(crate) fn get_or_create(
        &mut self,
        network: FluidNetworkRef,
    ) -> &mut FluidNetworkPoolCacheEntry {
        self.entries.entry(network).or_default()
    }

    /// Iterator over all cached network entries.
    pub fn entries(&self) -> impl Iterator<Item = (&FluidNetworkRef, &FluidNetworkPoolCacheEntry)> {
        self.entries.iter()
    }

    /// Prunes cache entries for networks that no observed tank resolves to
    /// from the `retained` set. Call after a sync that rebuilds the
    /// unique-network set from the current observed-tank list.
    pub(crate) fn prune_missing(&mut self, retained: &std::collections::HashSet<FluidNetworkRef>) {
        self.entries.retain(|net, _| retained.contains(net));
    }

    /// Clears all observation and cache state.
    pub fn clear(&mut self) {
        self.observed_tanks.clear();
        self.entries.clear();
    }
}
