//! Segment-local fluid buffer storage for factory fluid I/O.
//!
//! Each factory with fluid requirements has consumer (input) and producer (output)
//! buffers stored in this SoA container. Buffers are filled/drained by the Universe
//! in `prepare_and_run_segment`, then checked by factories during cycle start/complete.
//!
//! # Container split
//!
//! Consumer and producer buffers live in two independent narrow-id
//! tombstoned containers, [`FluidConsumerBufferArrays`] and
//! [`FluidProducerBufferArrays`]. They are bundled behind [`FluidBuffers`],
//! a thin
//! delegating wrapper, so call sites use names like
//! `add_consumer` / `consumer_level` / `flush_consumers` / `add_producer`
//! / `producer_level` / etc. unchanged.
//!
//! # Slot lifecycle invariants
//!
//! `FluidConsumerId` and `FluidProducerId` are narrow `u16` slot indices;
//! the per-slot `generations` sidecars (`FluidConsumerGeneration`
//! / `FluidProducerGeneration`) live inside each
//! container and are consulted only at wire ingress via
//! `Universe::validate_fluid_consumer_ref` / `validate_fluid_producer_ref`.
//! Internal `is_valid` checks are pure liveness.
//!
//! The `add`, `remove`, `tombstone`, and `mark_removed` methods on
//! [`FluidConsumerBufferArrays`] and [`FluidProducerBufferArrays`] are the
//! only sanctioned slot-lifecycle mutators. All other methods treat slot
//! state as read-only. Any new lifecycle-mutating method must update
//! `is_alive`, `free_list`, `generations`, and `dead_count` in the same
//! function body — escape via a disjoint borrow is a bug.
//!
//! # Consumer Fill Model (Lazy Evaluation)
//!
//! Consumer buffers use the cumulative `fluid_delivered` counter for lazy fast-forward.
//! The formula is:
//! ```text
//! delta = network.fluid_delivered(tick) - buffer.last_observed_delivery
//! fill_amount = (delta * volume_per_cycle) / (ticks_per_cycle * FLUID_SCALE)
//! ```
//! This means sleeping consumers incur zero per-tick cost — their buffers are
//! filled in bulk when they next wake. Storing `volume_per_cycle` and
//! `ticks_per_cycle` separately avoids integer-division precision loss that
//! would occur with a pre-computed per-tick demand rate.
//!
//! When satisfaction exceeds `FLUID_SCALE` (production > consumption), the
//! delivery counter increments faster, filling buffers above their demand rate.
//! This surplus delivery is demand-proportional: a factory consuming 100 mB/tick
//! gets 10× the surplus of one consuming 10 mB/tick.
//!
//! # Conservation (Accumulate-and-Withdraw)
//!
//! [`FluidConsumerBufferArrays::flush`] accumulates the **capacity-clamped** fill
//! per network into `delivery_fill_totals`. After execution,
//! `run_fluid_post_execution` withdraws exactly that amount from each network's
//! pool. This is the sole consumer-side pool drain — `update_pool` does NOT
//! deduct `online_consumption`.
//!
//! **Conservation rules for contributors:**
//! - Every mB added to a consumer buffer MUST be accumulated in `delivery_fill_totals`.
//! - Every mB in `delivery_fill_totals` MUST be withdrawn from the pool in post-execution.
//! - `update_pool` MUST NOT deduct consumption — doing so would double-drain.
//! - Wasted delivery credits (buffer full, fill clamped) MUST NOT be accumulated.
//! - The delivery counter may advance past what was actually used; this is correct
//!   (prevents re-crediting on the next flush).
//!
//! **Important**: when a factory goes offline (e.g. item-starved), callers must
//! sync `last_observed_delivery` to the current network counter via
//! [`FluidBuffers::sync_consumer_delivery`]. Without this, delivery units
//! that accumulated while the factory was offline (and NOT draining the pool)
//! would be credited on the next flush, creating fluid from nothing.

use super::network::FLUID_SCALE;
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::utils::soa_macros::impl_tombstoned_arrays;
use factory_types::{
    CompactFluidVolume, FactoryId, FluidConsumerGeneration, FluidConsumerId, FluidNetworkId,
    FluidProducerGeneration, FluidProducerId, FluidType, FluidVolume, Ticks,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;

/// Sentinel value for "no wake threshold set". Using `u16::MAX` avoids
/// `Option` discriminant overhead in SoA arrays (2 bytes vs 4 bytes per element).
const THRESHOLD_NONE: CompactFluidVolume = CompactFluidVolume::MAX;

/// Snapshot of a single fluid buffer's state.
///
/// Returned by [`FluidBuffers::consumer_slot_info`] and
/// [`FluidBuffers::producer_slot_info`]. Buffer ordering matches
/// recipe slot ordering when accessed through [`FactoryFluidBufferInfo`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluidBufferSlotInfo {
    /// The fluid type this buffer carries.
    pub fluid_type: FluidType,
    /// Current fluid level in millibuckets (mB).
    pub level: CompactFluidVolume,
    /// Maximum buffer capacity (mB).
    pub capacity: CompactFluidVolume,
    /// Volume consumed/produced per factory cycle (mB).
    pub volume_per_cycle: CompactFluidVolume,
    /// Fluid network this buffer is connected to, or `None` if detached.
    pub network_id: Option<FluidNetworkId>,
}

/// Per-factory view of fluid input and output buffer states.
///
/// Analogous to [`crate::production::FactoryBufferInfo`] for item buffers.
/// Buffer ordering matches recipe slot ordering: `consumers[0]` corresponds
/// to `FactoryConfig::fluid_inputs[0]`, etc.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FactoryFluidBufferInfo {
    /// Per-slot info for each fluid consumer (input) buffer.
    pub consumers: Vec<FluidBufferSlotInfo>,
    /// Per-slot info for each fluid producer (output) buffer.
    pub producers: Vec<FluidBufferSlotInfo>,
}

// =============================================================================
// FluidConsumerBufferArrays
// =============================================================================

/// Tombstoned SoA container for fluid consumer (input) buffers.
///
/// See the module docs for the lifecycle atomicity rule: `add`, `tombstone`,
/// and `mark_removed` are the only sanctioned slot-lifecycle mutators.
#[derive(Default, Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FluidConsumerBufferArrays {
    // === HOT PATH (flush, predict_fill_ticks) ===
    pub(crate) levels: Vec<CompactFluidVolume>,
    pub(crate) capacities: Vec<CompactFluidVolume>,
    pub(crate) volume_per_cycle: Vec<CompactFluidVolume>,
    pub(crate) ticks_per_cycle: Vec<u16>,
    /// Uses `FluidNetworkId::NONE` when not connected to a network.
    pub(crate) network_ids: Vec<FluidNetworkId>,
    /// Cumulative delivery counter. Tracks the network's `fluid_delivered`
    /// value at last flush, so `delta = current - last_observed` gives the
    /// delivery units accumulated since then.
    pub(crate) last_observed_delivery: Vec<u64>,
    pub(crate) fluid_types: Vec<FluidType>,
    /// Wake threshold: factory should wake when `level >= threshold`.
    /// Sentinel `THRESHOLD_NONE` (u16::MAX) = no threshold set.
    pub(crate) wake_thresholds: Vec<CompactFluidVolume>,

    // === COLD PATH (setup/teardown only) ===
    /// Uses `FactoryId::NONE` when no owner is registered.
    pub(crate) owners: Vec<FactoryId>,

    // === Tombstone / slot reuse ===
    pub(crate) is_alive: PackedBitmap,
    pub(crate) generations: Vec<FluidConsumerGeneration>,
    pub(crate) free_list: BTreeSet<u16>,
    pub(crate) dead_count: usize,
}

impl_tombstoned_arrays!(
    FluidConsumerBufferArrays,
    FluidConsumerId,
    narrow,
    u16,
    generation = FluidConsumerGeneration,
    columns = [
        levels,
        capacities,
        volume_per_cycle,
        ticks_per_cycle,
        network_ids,
        last_observed_delivery,
        fluid_types,
        wake_thresholds,
        owners,
    ]
);

impl FluidConsumerBufferArrays {
    /// Creates an empty container.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a consumer (input) buffer for a factory's fluid input.
    ///
    /// The buffer starts unattached (no network). Use [`FluidBuffers::attach_consumer`]
    /// to connect it to a network after creation.
    ///
    /// `volume_per_cycle` and `ticks_per_cycle` are stored separately to avoid
    /// integer-division precision loss. The fill formula computes:
    /// `(delta * volume_per_cycle) / (ticks_per_cycle * FLUID_SCALE)`.
    pub fn add(
        &mut self,
        capacity: CompactFluidVolume,
        volume_per_cycle: CompactFluidVolume,
        ticks_per_cycle: u16,
        fluid_type: FluidType,
    ) -> FluidConsumerId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            self.levels[idx] = 0;
            self.capacities[idx] = capacity;
            self.volume_per_cycle[idx] = volume_per_cycle;
            self.ticks_per_cycle[idx] = ticks_per_cycle;
            self.network_ids[idx] = FluidNetworkId::NONE;
            self.last_observed_delivery[idx] = 0;
            self.fluid_types[idx] = fluid_type;
            self.wake_thresholds[idx] = THRESHOLD_NONE;
            self.owners[idx] = FactoryId::NONE;
            self.dead_count -= 1;
            FluidConsumerId::new(reuse_idx)
        } else {
            let idx = self.levels.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "FluidConsumerId space exhausted: append would mint the NONE sentinel"
            );
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(FluidConsumerGeneration::ZERO);
            self.levels.push(0);
            self.capacities.push(capacity);
            self.volume_per_cycle.push(volume_per_cycle);
            self.ticks_per_cycle.push(ticks_per_cycle);
            self.network_ids.push(FluidNetworkId::NONE);
            self.last_observed_delivery.push(0);
            self.fluid_types.push(fluid_type);
            self.wake_thresholds.push(THRESHOLD_NONE);
            self.owners.push(FactoryId::NONE);
            FluidConsumerId::new(idx as u16)
        }
    }

    /// Returns `true` if another id can be minted without exceeding the
    /// segment-local id-space cap (`SEGMENT_LOCAL_ID_CAP`): either a tombstoned
    /// slot is free for reuse, or the high-water length is still below the cap.
    /// The free-list reuse branch is never gated — a container at the cap with
    /// freed slots still reports capacity.
    #[inline]
    pub fn has_capacity(&self) -> bool {
        !self.free_list.is_empty() || self.generations.len() < factory_types::SEGMENT_LOCAL_ID_CAP
    }

    /// Tombstones a consumer buffer: clears its network, level, and owner.
    ///
    /// After tombstoning, the buffer is inert: `flush` skips it (network_id
    /// is `NONE`), and it holds no fluid.
    pub fn tombstone(&mut self, id: FluidConsumerId) {
        if !self.is_valid(id) {
            return;
        }
        let idx = id.idx();
        self.network_ids[idx] = FluidNetworkId::NONE;
        self.levels[idx] = 0;
        self.volume_per_cycle[idx] = 0;
        self.ticks_per_cycle[idx] = 0;
        self.wake_thresholds[idx] = THRESHOLD_NONE;
        self.owners[idx] = FactoryId::NONE;
        self.mark_removed(id);
    }

    /// Returns the number of consumer buffer slots (including dead/tombstoned).
    #[inline]
    pub fn count(&self) -> usize {
        self.levels.len()
    }

    /// Calls `f` for each alive consumer ID.
    pub fn for_each_alive(&self, mut f: impl FnMut(FluidConsumerId)) {
        for idx in self.is_alive.iter_set_bits() {
            f(FluidConsumerId::new(idx as u16));
        }
    }

    /// Returns the current level of a consumer buffer.
    pub fn level(&self, id: FluidConsumerId) -> CompactFluidVolume {
        debug_assert!(self.is_valid(id), "stale FluidConsumerId: idx={}", id.idx());
        self.levels[id.idx()]
    }

    /// Returns what the consumer level would be after flushing delivery, without
    /// mutating any state.
    pub fn level_flushed(
        &self,
        id: FluidConsumerId,
        fluid_delivered: &[u64],
    ) -> CompactFluidVolume {
        let i = id.idx();
        let network_id = self.network_ids[i];
        if network_id.is_none() {
            return self.levels[i];
        }
        let delivered = fluid_delivered
            .get(network_id.0 as usize)
            .copied()
            .unwrap_or(0);
        self.level_flushed_with(id, delivered)
    }

    /// Returns what the consumer level would be after flushing against an
    /// explicit network `delivered` counter value, without mutating any state.
    ///
    /// The single-value companion to [`level_flushed`](Self::level_flushed): the
    /// caller supplies the owning network's cumulative delivered counter
    /// directly instead of a whole segment-wide array. Used by the compiled
    /// observation clamp (#222), which evaluates the counter at the compile tick
    /// rather than reading the per-tick cache.
    pub fn level_flushed_with(&self, id: FluidConsumerId, delivered: u64) -> CompactFluidVolume {
        let i = id.idx();
        let last_observed = self.last_observed_delivery[i];
        let delta = delivered.saturating_sub(last_observed);
        if delta == 0 {
            return self.levels[i];
        }

        let vpc = self.volume_per_cycle[i];
        let tpc = self.ticks_per_cycle[i];
        let divisor = tpc as u64 * FLUID_SCALE;
        if divisor == 0 || vpc == 0 {
            return self.levels[i];
        }

        let fill = (delta * vpc as u64) / divisor;
        let capacity = self.capacities[i];
        (self.levels[i] as u64 + fill).min(capacity as u64) as CompactFluidVolume
    }

    /// Returns the capacity of a consumer buffer.
    pub fn capacity(&self, id: FluidConsumerId) -> CompactFluidVolume {
        debug_assert!(self.is_valid(id), "stale FluidConsumerId: idx={}", id.idx());
        self.capacities[id.idx()]
    }

    /// Returns the fluid type of a consumer buffer.
    pub fn fluid_type(&self, id: FluidConsumerId) -> FluidType {
        debug_assert!(self.is_valid(id), "stale FluidConsumerId: idx={}", id.idx());
        self.fluid_types[id.idx()]
    }

    /// Returns the network ID for a consumer buffer.
    pub fn network_id(&self, id: FluidConsumerId) -> Option<FluidNetworkId> {
        debug_assert!(self.is_valid(id), "stale FluidConsumerId: idx={}", id.idx());
        self.network_ids[id.idx()].to_option()
    }

    /// Returns the volume per cycle of a consumer buffer.
    pub fn volume_per_cycle(&self, id: FluidConsumerId) -> CompactFluidVolume {
        debug_assert!(self.is_valid(id), "stale FluidConsumerId: idx={}", id.idx());
        self.volume_per_cycle[id.idx()]
    }

    /// Returns the ticks per cycle of a consumer buffer.
    pub fn ticks_per_cycle(&self, id: FluidConsumerId) -> u16 {
        debug_assert!(self.is_valid(id), "stale FluidConsumerId: idx={}", id.idx());
        self.ticks_per_cycle[id.idx()]
    }

    /// Returns a snapshot of a consumer buffer's state.
    pub fn slot_info(&self, id: FluidConsumerId) -> FluidBufferSlotInfo {
        FluidBufferSlotInfo {
            fluid_type: self.fluid_type(id),
            level: self.level(id),
            capacity: self.capacity(id),
            volume_per_cycle: self.volume_per_cycle(id),
            network_id: self.network_id(id),
        }
    }

    /// Returns true if the consumer buffer has at least `amount` fluid.
    pub fn has_fluid(&self, id: FluidConsumerId, amount: CompactFluidVolume) -> bool {
        debug_assert!(self.is_valid(id), "stale FluidConsumerId: idx={}", id.idx());
        self.levels[id.idx()] >= amount
    }

    /// Consumes fluid from a consumer buffer (for factory cycle start).
    pub fn consume(&mut self, id: FluidConsumerId, amount: CompactFluidVolume) {
        debug_assert!(
            self.levels[id.idx()] >= amount,
            "consumer buffer {} has {} but tried to consume {}",
            id.idx(),
            self.levels[id.idx()],
            amount
        );
        self.levels[id.idx()] -= amount;
    }

    /// Sets the last observed delivery for a consumer buffer.
    pub fn set_last_observed_delivery(&mut self, id: FluidConsumerId, delivered: u64) {
        self.last_observed_delivery[id.idx()] = delivered;
    }

    /// Registers the factory that owns a consumer buffer (for reverse lookup).
    pub fn register_owner(&mut self, id: FluidConsumerId, factory: FactoryId) {
        self.owners[id.idx()] = factory;
    }

    /// Returns the factory that owns a consumer buffer, if registered.
    pub fn factory_for(&self, id: FluidConsumerId) -> Option<FactoryId> {
        self.owners[id.idx()].to_option()
    }

    /// Sets a wake threshold on a consumer buffer.
    pub(crate) fn set_wake_threshold(
        &mut self,
        id: FluidConsumerId,
        threshold: CompactFluidVolume,
    ) {
        self.wake_thresholds[id.idx()] = threshold.min(THRESHOLD_NONE - 1);
    }

    /// Clears the wake threshold on a consumer buffer.
    pub(crate) fn clear_wake_threshold(&mut self, id: FluidConsumerId) {
        self.wake_thresholds[id.idx()] = THRESHOLD_NONE;
    }

    /// Returns true if a consumer buffer has an active wake threshold.
    pub fn has_wake_threshold(&self, id: FluidConsumerId) -> bool {
        self.wake_thresholds[id.idx()] != THRESHOLD_NONE
    }

    /// Sets the fluid type of a consumer buffer.
    pub fn set_fluid_type(&mut self, id: FluidConsumerId, fluid_type: FluidType) {
        self.fluid_types[id.idx()] = fluid_type;
    }

    /// Sets the volume per cycle for a consumer buffer.
    pub fn set_volume_per_cycle(&mut self, id: FluidConsumerId, vpc: CompactFluidVolume) {
        self.volume_per_cycle[id.idx()] = vpc;
    }

    /// Sets the ticks per cycle for a consumer buffer.
    pub fn set_ticks_per_cycle(&mut self, id: FluidConsumerId, tpc: u16) {
        self.ticks_per_cycle[id.idx()] = tpc;
    }

    /// Sets the network ID for a consumer buffer.
    pub fn set_network_id(&mut self, id: FluidConsumerId, network_id: Option<FluidNetworkId>) {
        self.network_ids[id.idx()] = network_id.unwrap_or(FluidNetworkId::NONE);
    }

    /// Syncs a consumer buffer's `last_observed_delivery` to the current network
    /// delivery counter, preventing historical backfill when a buffer is activated,
    /// changes network, or goes offline.
    pub fn sync_delivery(&mut self, id: FluidConsumerId, fluid_delivered: &[u64]) {
        let network_id = self.network_ids[id.idx()];
        if !network_id.is_none() {
            let delivered = fluid_delivered
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
            self.last_observed_delivery[id.idx()] = delivered;
        }
    }

    /// Deactivates a consumer buffer: sets vpc=0, level=0.
    ///
    /// Returns `Some((fluid_type, volume))` if the buffer held fluid before
    /// deactivation, for displacement accounting.
    pub fn deactivate(&mut self, id: FluidConsumerId) -> Option<(FluidType, FluidVolume)> {
        let level = self.levels[id.idx()];
        let fluid_type = self.fluid_types[id.idx()];
        self.volume_per_cycle[id.idx()] = 0;
        self.levels[id.idx()] = 0;
        self.wake_thresholds[id.idx()] = THRESHOLD_NONE;
        if level > 0 {
            Some((fluid_type, level as FluidVolume))
        } else {
            None
        }
    }

    /// Detaches a consumer buffer from its network.
    ///
    /// Clears network_id and wake threshold, but **retains the current level**
    /// and owner. Returns `(old_network, current_level)`, or `None` if already
    /// detached.
    pub fn detach(&mut self, id: FluidConsumerId) -> Option<(FluidNetworkId, CompactFluidVolume)> {
        let idx = id.idx();
        let network_id = self.network_ids[idx];
        if network_id.is_none() {
            return None;
        }
        let level = self.levels[idx];
        self.network_ids[idx] = FluidNetworkId::NONE;
        self.wake_thresholds[idx] = THRESHOLD_NONE;
        Some((network_id, level))
    }

    /// Attaches a consumer buffer to a network, seeding
    /// `last_observed_delivery` with the network's current lifetime-delivered
    /// counter so subsequent `flush()` calls compute deltas, not historical
    /// backfill. Callers pass the network's delivered value directly — the
    /// caller already knows it and avoids building a segment-wide `Vec<u64>`
    /// per attach (which is quadratic in structural-mutation batches).
    pub fn attach(
        &mut self,
        id: FluidConsumerId,
        network_id: FluidNetworkId,
        network_delivered: u64,
    ) -> Option<FluidNetworkId> {
        let idx = id.idx();
        let current = self.network_ids[idx];
        if !current.is_none() {
            return Some(current);
        }
        self.network_ids[idx] = network_id;
        self.last_observed_delivery[idx] = network_delivered;
        None
    }

    /// Flushes consumer buffers using the cumulative delivery counter.
    ///
    /// Formula: `fill = (delta * volume_per_cycle) / (ticks_per_cycle * FLUID_SCALE)`,
    /// where `delta = fluid_delivered[network] - last_observed_delivery`.
    pub fn flush(
        &mut self,
        consumer_ids: &[FluidConsumerId],
        fluid_delivered: &[u64],
        delivery_fill_totals: &mut [u64],
    ) {
        for &cid in consumer_ids {
            let i = cid.idx();
            let network_id = self.network_ids[i];
            if network_id.is_none() {
                continue;
            }
            let nid_idx = network_id.0 as usize;

            let delivered = fluid_delivered.get(nid_idx).copied().unwrap_or(0);
            let last_observed = self.last_observed_delivery[i];

            let delta = delivered.saturating_sub(last_observed);
            if delta == 0 {
                continue;
            }

            let vpc = self.volume_per_cycle[i];
            let tpc = self.ticks_per_cycle[i];
            let divisor = tpc as u64 * FLUID_SCALE;
            if divisor == 0 || vpc == 0 {
                continue;
            }
            let fill = (delta * vpc as u64) / divisor;
            if fill == 0 {
                continue;
            }

            // Only advance last_observed by the delivery units actually consumed.
            let consumed_delivery = fill as u128 * divisor as u128 / vpc as u128;
            self.last_observed_delivery[i] = last_observed + consumed_delivery as u64;

            let capacity = self.capacities[i];
            let level = self.levels[i] as u64;
            let headroom = (capacity as u64).saturating_sub(level);
            let actual_fill = fill.min(headroom);

            if let Some(slot) = delivery_fill_totals.get_mut(nid_idx) {
                *slot += actual_fill;
            }

            self.levels[i] = (level + actual_fill) as CompactFluidVolume;
        }
    }

    /// Predicts how many ticks until all given consumer buffers reach their
    /// `volume_per_cycle` threshold at the current satisfaction level.
    pub fn predict_fill_ticks(
        &self,
        consumer_ids: &[FluidConsumerId],
        fluid_satisfactions: &[u64],
    ) -> Option<Ticks> {
        let mut max_ticks: Ticks = 0;

        for &cid in consumer_ids {
            let i = cid.idx();
            let network_id = self.network_ids[i];
            if network_id.is_none() {
                return None;
            }
            let satisfaction = fluid_satisfactions
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
            if satisfaction == 0 {
                return None;
            }

            let vpc = self.volume_per_cycle[i];
            let level = self.levels[i];
            if level >= vpc {
                continue;
            }

            let deficit = vpc - level;
            let tpc = self.ticks_per_cycle[i];

            let numerator = deficit as u128 * tpc as u128 * FLUID_SCALE as u128;
            let denominator = satisfaction as u128 * vpc as u128;
            let ticks = numerator.div_ceil(denominator) as Ticks;
            max_ticks = max_ticks.max(ticks);
        }

        Some(max_ticks)
    }

    /// Checks internal tombstone invariants (only compiled with the
    /// `sanity-check` feature).
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        let clen = self.levels.len();
        debug_assert_eq!(self.capacities.len(), clen);
        debug_assert_eq!(self.network_ids.len(), clen);
        debug_assert_eq!(self.fluid_types.len(), clen);
        debug_assert_eq!(self.owners.len(), clen);
        debug_assert_eq!(self.wake_thresholds.len(), clen);
        debug_assert_eq!(self.volume_per_cycle.len(), clen);
        debug_assert_eq!(self.ticks_per_cycle.len(), clen);
        debug_assert_eq!(self.last_observed_delivery.len(), clen);
        debug_assert_eq!(self.generations.len(), clen);

        self.sanity_check_tombstone_invariants(clen);

        for i in 0..clen {
            if !self.is_alive.get(i) {
                debug_assert_eq!(self.levels[i], 0, "dead consumer[{}] has nonzero level", i);
                debug_assert!(self.owners[i].is_none(), "dead consumer[{}] has owner", i);
            }
            if self.network_ids[i] == FluidNetworkId::NONE {
                debug_assert_eq!(
                    self.wake_thresholds[i], THRESHOLD_NONE,
                    "unconnected consumer[{}] has active wake threshold",
                    i
                );
                if self.owners[i].is_none() {
                    debug_assert_eq!(
                        self.levels[i], 0,
                        "tombstoned consumer[{}] has nonzero level",
                        i
                    );
                }
            }
        }
    }

    /// Test-only direct level setter.
    #[cfg(test)]
    pub fn set_level(&mut self, id: FluidConsumerId, level: CompactFluidVolume) {
        self.levels[id.idx()] = level;
    }
}

// =============================================================================
// FluidProducerBufferArrays
// =============================================================================

/// Tombstoned SoA container for fluid producer (output) buffers.
///
/// See the module docs for the lifecycle atomicity rule: `add`, `tombstone`,
/// and `mark_removed` are the only sanctioned slot-lifecycle mutators.
#[derive(Default, Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FluidProducerBufferArrays {
    // === WARM PATH (drain/predict) ===
    pub(crate) levels: Vec<CompactFluidVolume>,
    pub(crate) capacities: Vec<CompactFluidVolume>,
    /// Uses `FluidNetworkId::NONE` when not connected to a network.
    pub(crate) network_ids: Vec<FluidNetworkId>,
    pub(crate) fluid_types: Vec<FluidType>,
    /// Wake threshold: factory should wake when available `space >= threshold`.
    /// Sentinel `THRESHOLD_NONE` (u16::MAX) = no threshold set.
    pub(crate) wake_thresholds: Vec<CompactFluidVolume>,
    /// Volume per cycle — used by `predict_drain_ticks` (output-blocked only).
    pub(crate) volume_per_cycle: Vec<CompactFluidVolume>,

    // === COLD PATH (setup/teardown only) ===
    /// Uses `FactoryId::NONE` when no owner is registered.
    pub(crate) owners: Vec<FactoryId>,

    // === Tombstone / slot reuse ===
    pub(crate) is_alive: PackedBitmap,
    pub(crate) generations: Vec<FluidProducerGeneration>,
    pub(crate) free_list: BTreeSet<u16>,
    pub(crate) dead_count: usize,
}

impl_tombstoned_arrays!(
    FluidProducerBufferArrays,
    FluidProducerId,
    narrow,
    u16,
    generation = FluidProducerGeneration,
    columns = [
        levels,
        capacities,
        network_ids,
        fluid_types,
        wake_thresholds,
        volume_per_cycle,
        owners,
    ]
);

impl FluidProducerBufferArrays {
    /// Creates an empty container.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a producer (output) buffer for a factory's fluid output.
    pub fn add(
        &mut self,
        capacity: CompactFluidVolume,
        volume_per_cycle: CompactFluidVolume,
        fluid_type: FluidType,
    ) -> FluidProducerId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            self.levels[idx] = 0;
            self.capacities[idx] = capacity;
            self.volume_per_cycle[idx] = volume_per_cycle;
            self.network_ids[idx] = FluidNetworkId::NONE;
            self.fluid_types[idx] = fluid_type;
            self.wake_thresholds[idx] = THRESHOLD_NONE;
            self.owners[idx] = FactoryId::NONE;
            self.dead_count -= 1;
            FluidProducerId::new(reuse_idx)
        } else {
            let idx = self.levels.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "FluidProducerId space exhausted: append would mint the NONE sentinel"
            );
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(FluidProducerGeneration::ZERO);
            self.levels.push(0);
            self.capacities.push(capacity);
            self.volume_per_cycle.push(volume_per_cycle);
            self.network_ids.push(FluidNetworkId::NONE);
            self.fluid_types.push(fluid_type);
            self.wake_thresholds.push(THRESHOLD_NONE);
            self.owners.push(FactoryId::NONE);
            FluidProducerId::new(idx as u16)
        }
    }

    /// Returns `true` if another id can be minted without exceeding the
    /// segment-local id-space cap (`SEGMENT_LOCAL_ID_CAP`): either a tombstoned
    /// slot is free for reuse, or the high-water length is still below the cap.
    /// The free-list reuse branch is never gated — a container at the cap with
    /// freed slots still reports capacity.
    #[inline]
    pub fn has_capacity(&self) -> bool {
        !self.free_list.is_empty() || self.generations.len() < factory_types::SEGMENT_LOCAL_ID_CAP
    }

    /// Tombstones a producer buffer: clears its network, level, threshold, and owner.
    pub fn tombstone(&mut self, id: FluidProducerId) {
        if !self.is_valid(id) {
            return;
        }
        let idx = id.idx();
        self.network_ids[idx] = FluidNetworkId::NONE;
        self.levels[idx] = 0;
        self.volume_per_cycle[idx] = 0;
        self.wake_thresholds[idx] = THRESHOLD_NONE;
        self.owners[idx] = FactoryId::NONE;
        self.mark_removed(id);
    }

    /// Returns the number of producer buffer slots (including dead/tombstoned).
    #[inline]
    pub fn count(&self) -> usize {
        self.levels.len()
    }

    /// Calls `f` for each alive producer ID.
    pub fn for_each_alive(&self, mut f: impl FnMut(FluidProducerId)) {
        for idx in self.is_alive.iter_set_bits() {
            f(FluidProducerId::new(idx as u16));
        }
    }

    /// Returns the current level of a producer buffer.
    pub fn level(&self, id: FluidProducerId) -> CompactFluidVolume {
        debug_assert!(self.is_valid(id), "stale FluidProducerId: idx={}", id.idx());
        self.levels[id.idx()]
    }

    /// Returns the capacity of a producer buffer.
    pub fn capacity(&self, id: FluidProducerId) -> CompactFluidVolume {
        debug_assert!(self.is_valid(id), "stale FluidProducerId: idx={}", id.idx());
        self.capacities[id.idx()]
    }

    /// Returns the fluid type of a producer buffer.
    pub fn fluid_type(&self, id: FluidProducerId) -> FluidType {
        debug_assert!(self.is_valid(id), "stale FluidProducerId: idx={}", id.idx());
        self.fluid_types[id.idx()]
    }

    /// Returns the network ID for a producer buffer.
    pub fn network_id(&self, id: FluidProducerId) -> Option<FluidNetworkId> {
        debug_assert!(self.is_valid(id), "stale FluidProducerId: idx={}", id.idx());
        self.network_ids[id.idx()].to_option()
    }

    /// Returns the volume per cycle of a producer buffer.
    pub fn volume_per_cycle(&self, id: FluidProducerId) -> CompactFluidVolume {
        debug_assert!(self.is_valid(id), "stale FluidProducerId: idx={}", id.idx());
        self.volume_per_cycle[id.idx()]
    }

    /// Returns a snapshot of a producer buffer's state.
    pub fn slot_info(&self, id: FluidProducerId) -> FluidBufferSlotInfo {
        FluidBufferSlotInfo {
            fluid_type: self.fluid_type(id),
            level: self.level(id),
            capacity: self.capacity(id),
            volume_per_cycle: self.volume_per_cycle(id),
            network_id: self.network_id(id),
        }
    }

    /// Returns true if the producer buffer has space for `amount` fluid.
    pub fn has_space(&self, id: FluidProducerId, amount: CompactFluidVolume) -> bool {
        debug_assert!(self.is_valid(id), "stale FluidProducerId: idx={}", id.idx());
        let cap = self.capacities[id.idx()];
        let level = self.levels[id.idx()];
        debug_assert!(
            cap >= level,
            "producer buffer {}: level {} exceeds capacity {}",
            id.idx(),
            level,
            cap
        );
        cap.saturating_sub(level) >= amount
    }

    /// Deposits fluid to a producer buffer (for factory cycle complete).
    pub fn deposit(&mut self, id: FluidProducerId, amount: CompactFluidVolume) -> bool {
        let space = self.capacities[id.idx()] - self.levels[id.idx()];
        if space >= amount {
            self.levels[id.idx()] += amount;
            true
        } else {
            false
        }
    }

    /// Registers the factory that owns a producer buffer (for reverse lookup).
    pub fn register_owner(&mut self, id: FluidProducerId, factory: FactoryId) {
        self.owners[id.idx()] = factory;
    }

    /// Returns the factory that owns a producer buffer, if registered.
    pub fn owner(&self, id: FluidProducerId) -> Option<FactoryId> {
        self.owners[id.idx()].to_option()
    }

    /// Sets a wake threshold on a producer buffer.
    pub(crate) fn set_wake_threshold(
        &mut self,
        id: FluidProducerId,
        threshold: CompactFluidVolume,
    ) {
        self.wake_thresholds[id.idx()] = threshold.min(THRESHOLD_NONE - 1);
    }

    /// Clears the wake threshold on a producer buffer.
    pub(crate) fn clear_wake_threshold(&mut self, id: FluidProducerId) {
        self.wake_thresholds[id.idx()] = THRESHOLD_NONE;
    }

    /// Returns true if a producer buffer has an active wake threshold.
    pub fn has_wake_threshold(&self, id: FluidProducerId) -> bool {
        self.wake_thresholds[id.idx()] != THRESHOLD_NONE
    }

    /// Sets the fluid type of a producer buffer.
    pub fn set_fluid_type(&mut self, id: FluidProducerId, fluid_type: FluidType) {
        self.fluid_types[id.idx()] = fluid_type;
    }

    /// Sets the volume per cycle for a producer buffer.
    pub fn set_volume_per_cycle(&mut self, id: FluidProducerId, vpc: CompactFluidVolume) {
        self.volume_per_cycle[id.idx()] = vpc;
    }

    /// Sets the network ID for a producer buffer.
    pub fn set_network_id(&mut self, id: FluidProducerId, network_id: Option<FluidNetworkId>) {
        self.network_ids[id.idx()] = network_id.unwrap_or(FluidNetworkId::NONE);
    }

    /// Deactivates a producer buffer: sets level=0.
    pub fn deactivate(&mut self, id: FluidProducerId) -> Option<(FluidType, FluidVolume)> {
        let level = self.levels[id.idx()];
        let fluid_type = self.fluid_types[id.idx()];
        self.levels[id.idx()] = 0;
        self.volume_per_cycle[id.idx()] = 0;
        self.wake_thresholds[id.idx()] = THRESHOLD_NONE;
        if level > 0 {
            Some((fluid_type, level as FluidVolume))
        } else {
            None
        }
    }

    /// Detaches a producer buffer from its network.
    pub fn detach(&mut self, id: FluidProducerId) -> Option<(FluidNetworkId, CompactFluidVolume)> {
        let idx = id.idx();
        let network_id = self.network_ids[idx];
        if network_id.is_none() {
            return None;
        }
        let level = self.levels[idx];
        self.network_ids[idx] = FluidNetworkId::NONE;
        self.wake_thresholds[idx] = THRESHOLD_NONE;
        Some((network_id, level))
    }

    /// Attaches a producer buffer to a network.
    pub fn attach(
        &mut self,
        id: FluidProducerId,
        network_id: FluidNetworkId,
    ) -> Option<FluidNetworkId> {
        let idx = id.idx();
        let current = self.network_ids[idx];
        if !current.is_none() {
            return Some(current);
        }
        self.network_ids[idx] = network_id;
        None
    }

    /// Predicts how many ticks until all given producer buffers have enough
    /// space for their factory's output volume.
    pub fn predict_drain_ticks(
        &self,
        producer_ids: &[FluidProducerId],
        fluid_pool_drain_rates: &[u64],
    ) -> Option<Ticks> {
        let mut max_ticks: Ticks = 0;

        for &pid in producer_ids {
            let i = pid.idx();
            let level = self.levels[i] as u32;
            let capacity = self.capacities[i] as u32;
            let vpc = self.volume_per_cycle[i] as u32;

            let available_space = capacity.saturating_sub(level);
            if available_space >= vpc {
                continue;
            }

            let deficit = vpc - available_space;
            let network_id = self.network_ids[i];
            if network_id.is_none() {
                return None;
            }
            let drain_rate = fluid_pool_drain_rates
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
            if drain_rate == 0 {
                return None;
            }

            let numerator = deficit as u128 * FLUID_SCALE as u128;
            let denominator = drain_rate as u128;
            let ticks = numerator.div_ceil(denominator) as Ticks;
            max_ticks = max_ticks.max(ticks);
        }

        Some(max_ticks)
    }

    /// Accumulates per-network producer level totals into the caller's array.
    pub(crate) fn sum_levels_by_network(&self, totals: &mut [u64]) {
        for i in self.is_alive.iter_set_bits() {
            let level = self.levels[i];
            if level == 0 {
                continue;
            }
            let network_id = self.network_ids[i];
            if network_id.is_none() {
                continue;
            }
            totals[network_id.0 as usize] += level as u64;
        }
    }

    /// Applies proportional deductions to producer buffers after network deposits.
    pub(crate) fn apply_proportional_drain(
        &mut self,
        remaining_accepted: &mut [u64],
        remaining_total: &mut [u64],
        mut wake_fn: impl FnMut(FactoryId),
    ) {
        for i in self.is_alive.iter_set_bits() {
            let level = self.levels[i];
            if level == 0 {
                continue;
            }
            let network_id = self.network_ids[i];
            if network_id.is_none() {
                continue;
            }
            let nid = network_id.0 as usize;

            let r_total = remaining_total[nid];
            if r_total == 0 {
                continue;
            }

            let r_accepted = remaining_accepted[nid];
            let share = (r_accepted * level as u64 / r_total).min(level as u64);
            let share = share.min(r_accepted);

            self.levels[i] -= share as CompactFluidVolume;
            remaining_accepted[nid] -= share;
            remaining_total[nid] -= level as u64;

            let threshold = self.wake_thresholds[i];
            if threshold == THRESHOLD_NONE {
                continue;
            }
            let space = self.capacities[i].saturating_sub(self.levels[i]);
            if space >= threshold {
                self.wake_thresholds[i] = THRESHOLD_NONE;
                let owner = self.owners[i];
                if !owner.is_none() {
                    wake_fn(owner);
                }
            }
        }
    }

    /// Checks internal tombstone invariants (only compiled with the
    /// `sanity-check` feature).
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        let plen = self.levels.len();
        debug_assert_eq!(self.capacities.len(), plen);
        debug_assert_eq!(self.network_ids.len(), plen);
        debug_assert_eq!(self.fluid_types.len(), plen);
        debug_assert_eq!(self.owners.len(), plen);
        debug_assert_eq!(self.wake_thresholds.len(), plen);
        debug_assert_eq!(self.volume_per_cycle.len(), plen);
        debug_assert_eq!(self.generations.len(), plen);

        self.sanity_check_tombstone_invariants(plen);

        for i in 0..plen {
            if !self.is_alive.get(i) {
                debug_assert_eq!(self.levels[i], 0, "dead producer[{}] has nonzero level", i);
                debug_assert!(self.owners[i].is_none(), "dead producer[{}] has owner", i);
            }
            if self.network_ids[i] == FluidNetworkId::NONE {
                debug_assert_eq!(
                    self.wake_thresholds[i], THRESHOLD_NONE,
                    "unconnected producer[{}] has active wake threshold",
                    i
                );
                if self.owners[i].is_none() {
                    debug_assert_eq!(
                        self.levels[i], 0,
                        "tombstoned producer[{}] has nonzero level",
                        i
                    );
                }
            }
        }
    }

    /// Test-only direct level setter.
    #[cfg(test)]
    pub fn set_level(&mut self, id: FluidProducerId, level: CompactFluidVolume) {
        self.levels[id.idx()] = level;
    }
}

// =============================================================================
// FluidBuffers — bundling wrapper preserving the historical FluidBufferArrays API
// =============================================================================

/// Bundles consumer and producer fluid buffer containers behind the historical
/// `FluidBufferArrays` API.
///
/// Each method delegates to the appropriate inner container. New code may
/// access the inner containers directly via `.consumers` / `.producers`; the
/// wrapper methods exist to keep older call sites compiling unchanged.
#[derive(Default, Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FluidBuffers {
    pub(crate) consumers: FluidConsumerBufferArrays,
    pub(crate) producers: FluidProducerBufferArrays,
}

impl FluidBuffers {
    pub fn new() -> Self {
        Self::default()
    }

    // === Consumer delegation ===

    pub fn add_consumer(
        &mut self,
        capacity: CompactFluidVolume,
        volume_per_cycle: CompactFluidVolume,
        ticks_per_cycle: u16,
        fluid_type: FluidType,
    ) -> FluidConsumerId {
        self.consumers
            .add(capacity, volume_per_cycle, ticks_per_cycle, fluid_type)
    }

    pub fn tombstone_consumer(&mut self, id: FluidConsumerId) {
        self.consumers.tombstone(id)
    }

    pub fn consumer_count(&self) -> usize {
        self.consumers.count()
    }

    pub fn for_each_alive_consumer(&self, f: impl FnMut(FluidConsumerId)) {
        self.consumers.for_each_alive(f)
    }

    pub fn consumer_level(&self, id: FluidConsumerId) -> CompactFluidVolume {
        self.consumers.level(id)
    }

    pub fn consumer_level_flushed(
        &self,
        id: FluidConsumerId,
        fluid_delivered: &[u64],
    ) -> CompactFluidVolume {
        self.consumers.level_flushed(id, fluid_delivered)
    }

    /// Flushed consumer level against an explicit network `delivered` value.
    /// Companion to [`consumer_level_flushed`](Self::consumer_level_flushed);
    /// used by the compiled observation clamp (#222).
    pub fn consumer_level_flushed_with(
        &self,
        id: FluidConsumerId,
        delivered: u64,
    ) -> CompactFluidVolume {
        self.consumers.level_flushed_with(id, delivered)
    }

    pub fn consumer_capacity(&self, id: FluidConsumerId) -> CompactFluidVolume {
        self.consumers.capacity(id)
    }

    pub fn consumer_fluid_type(&self, id: FluidConsumerId) -> FluidType {
        self.consumers.fluid_type(id)
    }

    pub fn consumer_network_id(&self, id: FluidConsumerId) -> Option<FluidNetworkId> {
        self.consumers.network_id(id)
    }

    pub fn consumer_volume_per_cycle(&self, id: FluidConsumerId) -> CompactFluidVolume {
        self.consumers.volume_per_cycle(id)
    }

    pub fn consumer_ticks_per_cycle(&self, id: FluidConsumerId) -> u16 {
        self.consumers.ticks_per_cycle(id)
    }

    pub fn consumer_slot_info(&self, id: FluidConsumerId) -> FluidBufferSlotInfo {
        self.consumers.slot_info(id)
    }

    pub fn consumer_has_fluid(&self, id: FluidConsumerId, amount: CompactFluidVolume) -> bool {
        self.consumers.has_fluid(id, amount)
    }

    pub fn consume_from_consumer(&mut self, id: FluidConsumerId, amount: CompactFluidVolume) {
        self.consumers.consume(id, amount)
    }

    pub fn set_consumer_last_observed_delivery(&mut self, id: FluidConsumerId, delivered: u64) {
        self.consumers.set_last_observed_delivery(id, delivered)
    }

    pub fn register_consumer_owner(&mut self, id: FluidConsumerId, factory: FactoryId) {
        self.consumers.register_owner(id, factory)
    }

    pub fn factory_for_consumer(&self, id: FluidConsumerId) -> Option<FactoryId> {
        self.consumers.factory_for(id)
    }

    pub(crate) fn set_consumer_wake_threshold(
        &mut self,
        id: FluidConsumerId,
        threshold: CompactFluidVolume,
    ) {
        self.consumers.set_wake_threshold(id, threshold)
    }

    pub(crate) fn clear_consumer_wake_threshold(&mut self, id: FluidConsumerId) {
        self.consumers.clear_wake_threshold(id)
    }

    pub fn consumer_has_wake_threshold(&self, id: FluidConsumerId) -> bool {
        self.consumers.has_wake_threshold(id)
    }

    pub fn set_consumer_fluid_type(&mut self, id: FluidConsumerId, fluid_type: FluidType) {
        self.consumers.set_fluid_type(id, fluid_type)
    }

    pub fn set_consumer_volume_per_cycle(&mut self, id: FluidConsumerId, vpc: CompactFluidVolume) {
        self.consumers.set_volume_per_cycle(id, vpc)
    }

    pub fn set_consumer_ticks_per_cycle(&mut self, id: FluidConsumerId, tpc: u16) {
        self.consumers.set_ticks_per_cycle(id, tpc)
    }

    pub fn set_consumer_network_id(
        &mut self,
        id: FluidConsumerId,
        network_id: Option<FluidNetworkId>,
    ) {
        self.consumers.set_network_id(id, network_id)
    }

    pub fn sync_consumer_delivery(&mut self, id: FluidConsumerId, fluid_delivered: &[u64]) {
        self.consumers.sync_delivery(id, fluid_delivered)
    }

    pub fn deactivate_consumer(&mut self, id: FluidConsumerId) -> Option<(FluidType, FluidVolume)> {
        self.consumers.deactivate(id)
    }

    pub fn detach_consumer(
        &mut self,
        id: FluidConsumerId,
    ) -> Option<(FluidNetworkId, CompactFluidVolume)> {
        self.consumers.detach(id)
    }

    pub fn attach_consumer(
        &mut self,
        id: FluidConsumerId,
        network_id: FluidNetworkId,
        network_delivered: u64,
    ) -> Option<FluidNetworkId> {
        self.consumers.attach(id, network_id, network_delivered)
    }

    pub fn flush_consumers(
        &mut self,
        consumer_ids: &[FluidConsumerId],
        fluid_delivered: &[u64],
        delivery_fill_totals: &mut [u64],
    ) {
        self.consumers
            .flush(consumer_ids, fluid_delivered, delivery_fill_totals)
    }

    pub fn predict_fill_ticks(
        &self,
        consumer_ids: &[FluidConsumerId],
        fluid_satisfactions: &[u64],
    ) -> Option<Ticks> {
        self.consumers
            .predict_fill_ticks(consumer_ids, fluid_satisfactions)
    }

    // === Producer delegation ===

    pub fn add_producer(
        &mut self,
        capacity: CompactFluidVolume,
        volume_per_cycle: CompactFluidVolume,
        fluid_type: FluidType,
    ) -> FluidProducerId {
        self.producers.add(capacity, volume_per_cycle, fluid_type)
    }

    pub fn tombstone_producer(&mut self, id: FluidProducerId) {
        self.producers.tombstone(id)
    }

    pub fn producer_count(&self) -> usize {
        self.producers.count()
    }

    pub fn for_each_alive_producer(&self, f: impl FnMut(FluidProducerId)) {
        self.producers.for_each_alive(f)
    }

    pub fn producer_level(&self, id: FluidProducerId) -> CompactFluidVolume {
        self.producers.level(id)
    }

    pub fn producer_capacity(&self, id: FluidProducerId) -> CompactFluidVolume {
        self.producers.capacity(id)
    }

    pub fn producer_fluid_type(&self, id: FluidProducerId) -> FluidType {
        self.producers.fluid_type(id)
    }

    pub fn producer_network_id(&self, id: FluidProducerId) -> Option<FluidNetworkId> {
        self.producers.network_id(id)
    }

    pub fn producer_volume_per_cycle(&self, id: FluidProducerId) -> CompactFluidVolume {
        self.producers.volume_per_cycle(id)
    }

    pub fn producer_slot_info(&self, id: FluidProducerId) -> FluidBufferSlotInfo {
        self.producers.slot_info(id)
    }

    pub fn producer_has_space(&self, id: FluidProducerId, amount: CompactFluidVolume) -> bool {
        self.producers.has_space(id, amount)
    }

    pub fn deposit_to_producer(&mut self, id: FluidProducerId, amount: CompactFluidVolume) -> bool {
        self.producers.deposit(id, amount)
    }

    pub fn register_producer_owner(&mut self, id: FluidProducerId, factory: FactoryId) {
        self.producers.register_owner(id, factory)
    }

    pub fn producer_owner(&self, id: FluidProducerId) -> Option<FactoryId> {
        self.producers.owner(id)
    }

    pub(crate) fn set_producer_wake_threshold(
        &mut self,
        id: FluidProducerId,
        threshold: CompactFluidVolume,
    ) {
        self.producers.set_wake_threshold(id, threshold)
    }

    pub(crate) fn clear_producer_wake_threshold(&mut self, id: FluidProducerId) {
        self.producers.clear_wake_threshold(id)
    }

    pub fn producer_has_wake_threshold(&self, id: FluidProducerId) -> bool {
        self.producers.has_wake_threshold(id)
    }

    pub fn set_producer_fluid_type(&mut self, id: FluidProducerId, fluid_type: FluidType) {
        self.producers.set_fluid_type(id, fluid_type)
    }

    pub fn set_producer_volume_per_cycle(&mut self, id: FluidProducerId, vpc: CompactFluidVolume) {
        self.producers.set_volume_per_cycle(id, vpc)
    }

    pub fn set_producer_network_id(
        &mut self,
        id: FluidProducerId,
        network_id: Option<FluidNetworkId>,
    ) {
        self.producers.set_network_id(id, network_id)
    }

    pub fn deactivate_producer(&mut self, id: FluidProducerId) -> Option<(FluidType, FluidVolume)> {
        self.producers.deactivate(id)
    }

    pub fn detach_producer(
        &mut self,
        id: FluidProducerId,
    ) -> Option<(FluidNetworkId, CompactFluidVolume)> {
        self.producers.detach(id)
    }

    pub fn attach_producer(
        &mut self,
        id: FluidProducerId,
        network_id: FluidNetworkId,
    ) -> Option<FluidNetworkId> {
        self.producers.attach(id, network_id)
    }

    pub fn predict_drain_ticks(
        &self,
        producer_ids: &[FluidProducerId],
        fluid_pool_drain_rates: &[u64],
    ) -> Option<Ticks> {
        self.producers
            .predict_drain_ticks(producer_ids, fluid_pool_drain_rates)
    }

    pub(crate) fn sum_producer_levels_by_network(&self, totals: &mut [u64]) {
        self.producers.sum_levels_by_network(totals)
    }

    pub(crate) fn apply_proportional_drain(
        &mut self,
        remaining_accepted: &mut [u64],
        remaining_total: &mut [u64],
        wake_fn: impl FnMut(FactoryId),
    ) {
        self.producers
            .apply_proportional_drain(remaining_accepted, remaining_total, wake_fn)
    }

    /// Sanity-check both inner containers (only compiled with `sanity-check`).
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        self.consumers.sanity_check();
        self.producers.sanity_check();
    }

    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self) {}

    #[cfg(test)]
    pub fn set_consumer_level(&mut self, id: FluidConsumerId, level: CompactFluidVolume) {
        self.consumers.set_level(id, level)
    }

    #[cfg(test)]
    pub fn set_producer_level(&mut self, id: FluidProducerId, level: CompactFluidVolume) {
        self.producers.set_level(id, level)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WATER: FluidType = 1;
    const STEAM: FluidType = 2;

    // =========================================================================
    // Consumer Buffer Tests
    // =========================================================================

    // Helper: vpc=100 over tpc=10 ticks gives 10 mB/tick effective rate at 100%.
    const VPC_10: CompactFluidVolume = 100; // volume_per_cycle
    const TPC_10: u16 = 10; // ticks_per_cycle (100/10 = 10 mB/tick)

    /// Creates a zeroed delivery fill totals scratch buffer for tests.
    fn new_fill_totals() -> Vec<u64> {
        vec![0u64; 4]
    }

    #[test]
    fn consumer_compact_tail_drops_trailing_dead_slots() {
        let mut arr = FluidConsumerBufferArrays::new();
        let ids: Vec<_> = (0..10)
            .map(|_| arr.add(1000, VPC_10, TPC_10, WATER))
            .collect();
        for id in ids.iter().skip(5) {
            arr.tombstone(*id);
        }
        arr.compact_tail();
        assert_eq!(arr.generations().len(), 5);
        assert_eq!(arr.dead_count(), 0);
        assert_eq!(arr.add(1000, VPC_10, TPC_10, WATER).idx(), 5);
    }

    #[test]
    fn producer_compact_tail_drops_trailing_dead_slots() {
        let mut arr = FluidProducerBufferArrays::new();
        let ids: Vec<_> = (0..10).map(|_| arr.add(1000, VPC_10, WATER)).collect();
        for id in ids.iter().skip(5) {
            arr.tombstone(*id);
        }
        arr.compact_tail();
        assert_eq!(arr.generations().len(), 5);
        assert_eq!(arr.dead_count(), 0);
        assert_eq!(arr.add(1000, VPC_10, WATER).idx(), 5);
    }

    #[test]
    fn add_consumer_creates_empty_buffer() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        assert_eq!(buffers.consumer_level(id), 0);
        assert_eq!(buffers.consumer_capacity(id), 1000);
        assert_eq!(buffers.consumer_fluid_type(id), WATER);
        assert_eq!(buffers.consumer_count(), 1);
    }

    #[test]
    fn consumer_has_fluid_check() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        assert!(!buffers.consumer_has_fluid(id, 1));

        buffers.consumers.levels[id.idx()] = 500;
        assert!(buffers.consumer_has_fluid(id, 500));
        assert!(!buffers.consumer_has_fluid(id, 501));
    }

    #[test]
    fn consume_from_consumer_decrements() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.consumers.levels[id.idx()] = 500;

        buffers.consume_from_consumer(id, 200);
        assert_eq!(buffers.consumer_level(id), 300);

        buffers.consume_from_consumer(id, 300);
        assert_eq!(buffers.consumer_level(id), 0);
    }

    #[test]
    fn flush_consumers_basic() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![5 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        assert_eq!(buffers.consumer_level(id), 50);

        let fluid_delivered = vec![10 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        assert_eq!(buffers.consumer_level(id), 100);
    }

    #[test]
    fn flush_consumers_partial_satisfaction() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![10 * 512];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        assert_eq!(buffers.consumer_level(id), 50);
    }

    #[test]
    fn flush_consumers_capped_at_capacity() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(100, 500, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![100 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        assert_eq!(buffers.consumer_level(id), 100);
    }

    #[test]
    fn flush_consumers_overfill_steady_state() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(200, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![20 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        assert_eq!(buffers.consumer_level(id), 200);

        buffers.consume_from_consumer(id, VPC_10);
        assert_eq!(buffers.consumer_level(id), 100);

        let fluid_delivered = vec![40 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        assert_eq!(buffers.consumer_level(id), 200);
    }

    #[test]
    fn consumer_level_flushed_matches_flush_without_mutation() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![5 * 1024];

        let predicted = buffers.consumer_level_flushed(id, &fluid_delivered);
        assert_eq!(predicted, 50);

        assert_eq!(buffers.consumer_level(id), 0);

        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        assert_eq!(buffers.consumer_level(id), predicted);
    }

    #[test]
    fn consumer_level_flushed_clamps_at_capacity() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(100, 500, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![100 * 1024];
        assert_eq!(buffers.consumer_level_flushed(id, &fluid_delivered), 100);
    }

    #[test]
    fn flush_consumers_incremental() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![5 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        assert_eq!(buffers.consumer_level(id), 50);

        let fluid_delivered = vec![10 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        assert_eq!(buffers.consumer_level(id), 100);
    }

    #[test]
    fn flush_consumers_already_above_threshold() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.consumers.levels[id.idx()] = 100;
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![5 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);

        assert_eq!(buffers.consumer_level(id), 150);
    }

    #[test]
    fn flush_consumers_no_network_skipped() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);

        let fluid_delivered = vec![5 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);

        assert_eq!(buffers.consumer_level(id), 0);
    }

    #[test]
    fn flush_consumers_zero_delta_no_change() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 5000);

        let fluid_delivered = vec![5000];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);

        assert_eq!(buffers.consumer_level(id), 0);
    }

    #[test]
    fn flush_consumers_multiple_networks() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let c0 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        let c1 = buffers.add_consumer(1000, 200, TPC_10, STEAM);
        buffers.attach_consumer(c0, FluidNetworkId(0), 0);
        buffers.attach_consumer(c1, FluidNetworkId(1), 0);
        buffers.set_consumer_last_observed_delivery(c0, 0);
        buffers.set_consumer_last_observed_delivery(c1, 0);

        let fluid_delivered = vec![10 * 1024, 10 * 1024];
        buffers.flush_consumers(&[c0, c1], &fluid_delivered, &mut fill_totals);

        assert_eq!(buffers.consumer_level(c0), 100);
        assert_eq!(buffers.consumer_level(c1), 200);
    }

    #[test]
    fn flush_consumers_exact_precision_non_divisible() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(10000, 100, 60, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![60 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);

        assert_eq!(buffers.consumer_level(id), 100);
    }

    #[test]
    fn flush_consumers_sub_1mb_per_tick_rate() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(10000, 10, 100, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        for tick in 1..=100u64 {
            let fluid_delivered = vec![tick * FLUID_SCALE];
            buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        }

        assert_eq!(buffers.consumer_level(id), 10);
    }

    #[test]
    fn flush_consumers_remainder_preserved_across_flushes() {
        let mut buffers = FluidBuffers::new();
        let mut fill_totals = new_fill_totals();
        let id = buffers.add_consumer(10000, 3, 10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_last_observed_delivery(id, 0);

        for tick in 1..=10u64 {
            let fluid_delivered = vec![tick * FLUID_SCALE];
            buffers.flush_consumers(&[id], &fluid_delivered, &mut fill_totals);
        }

        assert_eq!(buffers.consumer_level(id), 3);
    }

    // =========================================================================
    // Prediction Tests
    // =========================================================================

    #[test]
    fn predict_fill_ticks_basic() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        let result = buffers.predict_fill_ticks(&[id], &[FLUID_SCALE]);
        assert_eq!(result, Some(10));
    }

    #[test]
    fn predict_fill_ticks_partial_satisfaction() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        let result = buffers.predict_fill_ticks(&[id], &[FLUID_SCALE / 2]);
        assert_eq!(result, Some(20));
    }

    #[test]
    fn predict_fill_ticks_already_full() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.consumers.levels[id.idx()] = 100;
        let result = buffers.predict_fill_ticks(&[id], &[FLUID_SCALE]);
        assert_eq!(result, Some(0));
    }

    #[test]
    fn predict_fill_ticks_zero_satisfaction_returns_none() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        let result = buffers.predict_fill_ticks(&[id], &[0]);
        assert_eq!(result, None);
    }

    #[test]
    fn predict_fill_ticks_multiple_consumers_returns_max() {
        let mut buffers = FluidBuffers::new();
        let c0 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        let c1 = buffers.add_consumer(1000, 200, TPC_10, STEAM);
        buffers.attach_consumer(c0, FluidNetworkId(0), 0);
        buffers.attach_consumer(c1, FluidNetworkId(0), 0);
        let result = buffers.predict_fill_ticks(&[c0, c1], &[FLUID_SCALE]);
        assert_eq!(result, Some(10));

        buffers.consumers.levels[c0.idx()] = 50;
        let result = buffers.predict_fill_ticks(&[c0, c1], &[FLUID_SCALE]);
        assert_eq!(result, Some(10));
    }

    #[test]
    fn predict_fill_ticks_no_network_returns_none() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        let result = buffers.predict_fill_ticks(&[id], &[FLUID_SCALE]);
        assert_eq!(result, None);
    }

    // =========================================================================
    // Producer Buffer Tests
    // =========================================================================

    #[test]
    fn add_producer_creates_empty_buffer() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        assert_eq!(buffers.producer_level(id), 0);
        assert_eq!(buffers.producer_capacity(id), 500);
        assert_eq!(buffers.producer_fluid_type(id), WATER);
        assert_eq!(buffers.producer_count(), 1);
    }

    #[test]
    fn producer_has_space_check() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        assert!(buffers.producer_has_space(id, 500));
        assert!(!buffers.producer_has_space(id, 501));

        buffers.producers.levels[id.idx()] = 300;
        assert!(buffers.producer_has_space(id, 200));
        assert!(!buffers.producer_has_space(id, 201));
    }

    #[test]
    fn deposit_to_producer_succeeds() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        assert!(buffers.deposit_to_producer(id, 200));
        assert_eq!(buffers.producer_level(id), 200);

        assert!(buffers.deposit_to_producer(id, 300));
        assert_eq!(buffers.producer_level(id), 500);
    }

    #[test]
    fn deposit_to_producer_fails_when_full() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        assert!(buffers.deposit_to_producer(id, 500));
        assert!(!buffers.deposit_to_producer(id, 1));
        assert_eq!(buffers.producer_level(id), 500);
    }

    // =========================================================================
    // Proportional Drain Tests
    // =========================================================================

    #[test]
    fn sum_producer_levels_by_network_basic() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        let p1 = buffers.add_producer(500, 0, STEAM);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(p1, FluidNetworkId(1));
        buffers.deposit_to_producer(p0, 200);
        buffers.deposit_to_producer(p1, 150);

        let mut totals = vec![0u64; 2];
        buffers.sum_producer_levels_by_network(&mut totals);
        assert_eq!(totals, vec![200, 150]);
    }

    #[test]
    fn sum_producer_levels_skips_empty_and_no_network() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        let _p1 = buffers.add_producer(500, 0, WATER);
        let p2 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(_p1, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 100);
        buffers.producers.levels[p2.idx()] = 50;

        let mut totals = vec![0u64; 1];
        buffers.sum_producer_levels_by_network(&mut totals);
        assert_eq!(totals, vec![100]);
    }

    #[test]
    fn sum_producer_levels_accumulates_same_network() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        let p1 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 100);
        buffers.deposit_to_producer(p1, 200);

        let mut totals = vec![0u64; 1];
        buffers.sum_producer_levels_by_network(&mut totals);
        assert_eq!(totals, vec![300]);
    }

    #[test]
    fn proportional_drain_full_acceptance() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        let p1 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 100);
        buffers.deposit_to_producer(p1, 200);

        let mut accepted = vec![300u64];
        let mut remaining_total = vec![300u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        assert_eq!(buffers.producer_level(p0), 0);
        assert_eq!(buffers.producer_level(p1), 0);
        assert_eq!(accepted[0], 0);
    }

    #[test]
    fn proportional_drain_partial_acceptance() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        let p1 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 100);
        buffers.deposit_to_producer(p1, 200);

        let mut accepted = vec![150u64];
        let mut remaining_total = vec![300u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        assert_eq!(buffers.producer_level(p0), 50);
        assert_eq!(buffers.producer_level(p1), 100);
        assert_eq!(accepted[0], 0);
    }

    #[test]
    fn proportional_drain_zero_acceptance_preserves_levels() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 200);

        let mut accepted = vec![0u64];
        let mut remaining_total = vec![200u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        assert_eq!(buffers.producer_level(p0), 200);
    }

    #[test]
    fn proportional_drain_fires_wake_threshold() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        let factory = FactoryId::new(7);
        buffers.register_producer_owner(p0, factory);
        buffers.deposit_to_producer(p0, 400);
        buffers.set_producer_wake_threshold(p0, 200);

        let mut accepted = vec![300u64];
        let mut remaining_total = vec![400u64];
        let mut woken = Vec::new();
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |fid| {
            woken.push(fid);
        });

        assert_eq!(buffers.producer_level(p0), 100);
        assert_eq!(woken, vec![factory]);
        assert!(!buffers.producer_has_wake_threshold(p0));
    }

    #[test]
    fn proportional_drain_skips_no_network() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        buffers.producers.levels[p0.idx()] = 100;

        let mut accepted = vec![100u64];
        let mut remaining_total = vec![100u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        assert_eq!(buffers.producer_level(p0), 100);
    }

    #[test]
    fn proportional_drain_does_not_fire_when_space_insufficient() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        let factory = FactoryId::new(7);
        buffers.register_producer_owner(p0, factory);
        buffers.deposit_to_producer(p0, 400);
        buffers.set_producer_wake_threshold(p0, 200);

        let mut accepted = vec![50u64];
        let mut remaining_total = vec![400u64];
        let mut woken = Vec::new();
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |fid| {
            woken.push(fid);
        });

        assert_eq!(buffers.producer_level(p0), 350);
        assert!(woken.is_empty());
        assert!(buffers.producer_has_wake_threshold(p0));
    }

    #[test]
    fn proportional_drain_multi_network() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        let p1 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 100);
        buffers.deposit_to_producer(p1, 200);

        let p2 = buffers.add_producer(500, 0, STEAM);
        buffers.attach_producer(p2, FluidNetworkId(1));
        buffers.deposit_to_producer(p2, 300);

        let mut accepted = vec![300u64, 50u64];
        let mut remaining_total = vec![300u64, 300u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        assert_eq!(buffers.producer_level(p0), 0);
        assert_eq!(buffers.producer_level(p1), 0);
        assert_eq!(accepted[0], 0);

        assert_eq!(buffers.producer_level(p2), 250);
        assert_eq!(accepted[1], 0);
    }

    // =========================================================================
    // Wake Threshold Tests
    // =========================================================================

    #[test]
    fn consumer_wake_threshold_default_is_none() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        assert!(!buffers.consumer_has_wake_threshold(id));
    }

    #[test]
    fn consumer_wake_threshold_set_and_clear() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);

        buffers.set_consumer_wake_threshold(id, 100);
        assert!(buffers.consumer_has_wake_threshold(id));

        buffers.clear_consumer_wake_threshold(id);
        assert!(!buffers.consumer_has_wake_threshold(id));
    }

    #[test]
    fn producer_wake_threshold_default_is_none() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        assert!(!buffers.producer_has_wake_threshold(id));
    }

    #[test]
    fn producer_wake_threshold_set_and_clear() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        buffers.set_producer_wake_threshold(id, 200);
        assert!(buffers.producer_has_wake_threshold(id));

        buffers.clear_producer_wake_threshold(id);
        assert!(!buffers.producer_has_wake_threshold(id));
    }

    #[test]
    fn consumer_threshold_clamps_sentinel_value() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);

        buffers.set_consumer_wake_threshold(id, u16::MAX);
        assert!(buffers.consumer_has_wake_threshold(id));
    }

    #[test]
    fn producer_threshold_clamps_sentinel_value() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        buffers.set_producer_wake_threshold(id, u16::MAX);
        assert!(buffers.producer_has_wake_threshold(id));
    }

    #[test]
    fn producer_owner_registration() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        assert!(buffers.producer_owner(id).is_none());

        let factory = FactoryId::new(42);
        buffers.register_producer_owner(id, factory);
        assert_eq!(buffers.producer_owner(id), Some(factory));
    }

    #[test]
    fn deactivate_consumer_clears_threshold() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), 0);
        buffers.set_consumer_wake_threshold(id, 100);

        buffers.deactivate_consumer(id);
        assert!(!buffers.consumer_has_wake_threshold(id));
    }

    #[test]
    fn deactivate_producer_clears_threshold() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        let factory = FactoryId::new(1);
        buffers.register_producer_owner(id, factory);
        buffers.set_producer_wake_threshold(id, 100);

        buffers.deactivate_producer(id);
        assert!(!buffers.producer_has_wake_threshold(id));
        assert_eq!(buffers.producer_owner(id), Some(factory));
    }

    #[test]
    fn tombstone_producer_clears_threshold_and_owner() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        let factory = FactoryId::new(1);
        buffers.register_producer_owner(id, factory);
        buffers.set_producer_wake_threshold(id, 100);

        buffers.tombstone_producer(id);
        assert!(!buffers.producer_has_wake_threshold(id));
        assert!(buffers.producer_owner(id).is_none());
    }

    // =========================================================================
    // predict_drain_ticks Tests
    // =========================================================================

    #[test]
    fn predict_drain_ticks_all_have_space_returns_zero() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));

        let drain_rates = vec![1024u64];
        assert_eq!(
            buffers.predict_drain_ticks(&[p0], &drain_rates),
            Some(0),
            "Producer with ample space should predict 0 ticks"
        );
    }

    #[test]
    fn predict_drain_ticks_one_producer_needs_drain() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.set_producer_level(p0, 400);

        let drain_rates = vec![50 * FLUID_SCALE];
        assert_eq!(buffers.predict_drain_ticks(&[p0], &drain_rates), Some(2),);
    }

    #[test]
    fn predict_drain_ticks_returns_max_across_producers() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.set_producer_level(p0, 400);

        let p1 = buffers.add_producer(500, 200, STEAM);
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.set_producer_level(p1, 500);

        let drain_rates = vec![50 * FLUID_SCALE];
        assert_eq!(
            buffers.predict_drain_ticks(&[p0, p1], &drain_rates),
            Some(4),
        );
    }

    #[test]
    fn predict_drain_ticks_no_network_returns_none() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.set_producer_level(p0, 400);

        let drain_rates = vec![50 * FLUID_SCALE];
        assert_eq!(
            buffers.predict_drain_ticks(&[p0], &drain_rates),
            None,
            "Producer with no network should return None"
        );
    }

    #[test]
    fn predict_drain_ticks_zero_drain_rate_returns_none() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.set_producer_level(p0, 400);

        let drain_rates = vec![0u64];
        assert_eq!(
            buffers.predict_drain_ticks(&[p0], &drain_rates),
            None,
            "Zero drain rate should return None"
        );
    }

    #[test]
    fn predict_drain_ticks_fractional_rounds_up() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.set_producer_level(p0, 490);

        let drain_rates = vec![100 * FLUID_SCALE];
        assert_eq!(buffers.predict_drain_ticks(&[p0], &drain_rates), Some(2),);
    }

    #[test]
    fn predict_drain_ticks_empty_slice_returns_zero() {
        let buffers = FluidBuffers::new();
        let drain_rates = vec![50 * FLUID_SCALE];
        assert_eq!(
            buffers.predict_drain_ticks(&[], &drain_rates),
            Some(0),
            "Empty producer slice should return Some(0)"
        );
    }

    #[test]
    fn predict_drain_ticks_mixed_needs_and_has_space() {
        let mut buffers = FluidBuffers::new();
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));

        let p1 = buffers.add_producer(500, 200, STEAM);
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.set_producer_level(p1, 450);

        let drain_rates = vec![50 * FLUID_SCALE];
        assert_eq!(
            buffers.predict_drain_ticks(&[p0, p1], &drain_rates),
            Some(3),
        );
    }

    // =========================================================================
    // Tombstoned-arrays narrow-id tests
    // =========================================================================

    #[test]
    fn consumer_reuse_bumps_sidecar() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        assert_eq!(
            buffers.consumers.generation(id.idx()).map(u16::from),
            Some(0)
        );

        buffers.tombstone_consumer(id);
        assert_eq!(buffers.consumers.dead_count(), 1);

        let id2 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        assert_eq!(id2.idx(), id.idx(), "should reuse slot");
        assert_eq!(
            buffers.consumers.generation(id2.idx()).map(u16::from),
            Some(1)
        );
        assert_eq!(buffers.consumers.dead_count(), 0);
    }

    #[test]
    fn producer_reuse_bumps_sidecar() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_producer(500, 0, WATER);
        assert_eq!(
            buffers.producers.generation(id.idx()).map(u16::from),
            Some(0)
        );

        buffers.tombstone_producer(id);
        assert_eq!(buffers.producers.dead_count(), 1);

        let id2 = buffers.add_producer(500, 0, WATER);
        assert_eq!(id2.idx(), id.idx(), "should reuse slot");
        assert_eq!(
            buffers.producers.generation(id2.idx()).map(u16::from),
            Some(1)
        );
        assert_eq!(buffers.producers.dead_count(), 0);
    }

    #[test]
    fn consumer_is_valid_is_pure_liveness() {
        let mut buffers = FluidBuffers::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        assert!(buffers.consumers.is_valid(id));

        buffers.tombstone_consumer(id);
        assert!(!buffers.consumers.is_valid(id));

        let id2 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        // Narrow-id equality: reused slot has the same bit pattern, and
        // `is_valid` cannot tell them apart — that's what the wire-validation
        // layer with the `generations` sidecar is for.
        assert!(buffers.consumers.is_valid(id2));
        assert_eq!(id, id2);
    }
}
