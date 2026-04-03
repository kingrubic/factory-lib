//! Segment-local fluid buffer storage for factory fluid I/O.
//!
//! Each factory with fluid requirements has consumer (input) and producer (output)
//! buffers stored in this SoA container. Buffers are filled/drained by the World
//! in `prepare_and_run_segment`, then checked by factories during cycle start/complete.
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
//! **Important**: when a factory goes offline (e.g. item-starved), callers must
//! sync `last_observed_delivery` to the current network counter via
//! [`FluidBufferArrays::sync_consumer_delivery`]. Without this, delivery units
//! that accumulated while the factory was offline (and NOT draining the pool)
//! would be credited on the next flush, creating fluid from nothing.

use super::network::FLUID_SCALE;
use crate::utils::PackedBitmap;
use factory_types::{
    CompactFluidVolume, FactoryId, FluidConsumerId, FluidNetworkId, FluidProducerId, FluidType,
    FluidVolume, Ticks,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Sentinel value for "no wake threshold set". Using `u16::MAX` avoids
/// `Option` discriminant overhead in SoA arrays (2 bytes vs 4 bytes per element).
const THRESHOLD_NONE: CompactFluidVolume = CompactFluidVolume::MAX;

/// Snapshot of a single fluid buffer's state.
///
/// Returned by [`FluidBufferArrays::consumer_slot_info`] and
/// [`FluidBufferArrays::producer_slot_info`]. Buffer ordering matches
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

/// Segment-local fluid buffer arrays for factory fluid I/O.
///
/// Consumer buffers accumulate fluid based on network satisfaction (via the
/// cumulative delivery counter). Producer buffers hold fluid until drained
/// into the network pool.
#[derive(Default, Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FluidBufferArrays {
    // === Consumer (input) buffers — HOT PATH (flush_consumers, predict_fill_ticks) ===
    consumer_levels: Vec<CompactFluidVolume>,
    consumer_capacities: Vec<CompactFluidVolume>,
    consumer_volume_per_cycle: Vec<CompactFluidVolume>,
    consumer_ticks_per_cycle: Vec<u16>,
    /// Uses `FluidNetworkId::NONE` when not connected to a network.
    consumer_network_ids: Vec<FluidNetworkId>,
    /// Cumulative delivery counter. Tracks the network's `fluid_delivered`
    /// value at last flush, so `delta = current - last_observed` gives the
    /// delivery units accumulated since then.
    consumer_last_observed_delivery: Vec<u64>,
    consumer_fluid_types: Vec<FluidType>,
    /// Wake threshold: factory should wake when `level >= threshold`.
    /// Sentinel `THRESHOLD_NONE` (u16::MAX) = no threshold set.
    consumer_wake_thresholds: Vec<CompactFluidVolume>,

    // === Consumer (input) buffers — COLD PATH (setup/teardown only) ===
    consumer_owners: Vec<Option<FactoryId>>,

    // === Consumer tombstone/slot reuse ===
    consumer_is_alive: PackedBitmap,
    consumer_generations: Vec<u32>,
    consumer_free_list: Vec<u32>,

    // === Producer (output) buffers — WARM PATH (drain/predict) ===
    producer_levels: Vec<CompactFluidVolume>,
    producer_capacities: Vec<CompactFluidVolume>,
    /// Uses `FluidNetworkId::NONE` when not connected to a network.
    producer_network_ids: Vec<FluidNetworkId>,
    producer_fluid_types: Vec<FluidType>,
    /// Wake threshold: factory should wake when available `space >= threshold`.
    /// Sentinel `THRESHOLD_NONE` (u16::MAX) = no threshold set.
    producer_wake_thresholds: Vec<CompactFluidVolume>,
    /// Volume per cycle — used by `predict_drain_ticks` (output-blocked only).
    producer_volume_per_cycle: Vec<CompactFluidVolume>,

    // === Producer (output) buffers — COLD PATH (setup/teardown only) ===
    producer_owners: Vec<Option<FactoryId>>,

    // === Producer tombstone/slot reuse ===
    producer_is_alive: PackedBitmap,
    producer_generations: Vec<u32>,
    producer_free_list: Vec<u32>,
}

impl FluidBufferArrays {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns whether a consumer ID is valid (alive with matching generation).
    #[allow(dead_code)]
    pub(crate) fn is_consumer_valid(&self, id: FluidConsumerId) -> bool {
        let idx = id.idx();
        if idx >= self.consumer_generations.len() {
            return false;
        }
        self.consumer_is_alive.get(idx) && self.consumer_generations[idx] == id.generation()
    }

    /// Returns whether a producer ID is valid (alive with matching generation).
    #[allow(dead_code)]
    pub(crate) fn is_producer_valid(&self, id: FluidProducerId) -> bool {
        let idx = id.idx();
        if idx >= self.producer_generations.len() {
            return false;
        }
        self.producer_is_alive.get(idx) && self.producer_generations[idx] == id.generation()
    }

    // =========================================================================
    // Consumer Buffer Management
    // =========================================================================

    /// Adds a consumer (input) buffer for a factory's fluid input.
    ///
    /// The buffer starts unattached (no network). Use `attach_consumer` to
    /// connect it to a network after creation.
    ///
    /// `volume_per_cycle` and `ticks_per_cycle` are stored separately to avoid
    /// integer-division precision loss. The fill formula computes:
    /// `(delta * volume_per_cycle) / (ticks_per_cycle * FLUID_SCALE)`.
    pub fn add_consumer(
        &mut self,
        capacity: CompactFluidVolume,
        volume_per_cycle: CompactFluidVolume,
        ticks_per_cycle: u16,
        fluid_type: FluidType,
    ) -> FluidConsumerId {
        if let Some(reuse_idx) = self.consumer_free_list.pop() {
            let idx = reuse_idx as usize;
            let generation = self.consumer_generations[idx].wrapping_add(1);
            self.consumer_generations[idx] = generation;
            self.consumer_is_alive.set(idx);
            self.consumer_levels[idx] = 0;
            self.consumer_capacities[idx] = capacity;
            self.consumer_volume_per_cycle[idx] = volume_per_cycle;
            self.consumer_ticks_per_cycle[idx] = ticks_per_cycle;
            self.consumer_network_ids[idx] = FluidNetworkId::NONE;
            self.consumer_last_observed_delivery[idx] = 0;
            self.consumer_fluid_types[idx] = fluid_type;
            self.consumer_wake_thresholds[idx] = THRESHOLD_NONE;
            self.consumer_owners[idx] = None;
            FluidConsumerId::new(reuse_idx, generation)
        } else {
            let idx = self.consumer_levels.len();
            self.consumer_is_alive.resize(idx + 1);
            self.consumer_is_alive.set(idx);
            self.consumer_generations.push(0);
            self.consumer_levels.push(0);
            self.consumer_capacities.push(capacity);
            self.consumer_volume_per_cycle.push(volume_per_cycle);
            self.consumer_ticks_per_cycle.push(ticks_per_cycle);
            self.consumer_network_ids.push(FluidNetworkId::NONE);
            self.consumer_last_observed_delivery.push(0);
            self.consumer_fluid_types.push(fluid_type);
            self.consumer_wake_thresholds.push(THRESHOLD_NONE);
            self.consumer_owners.push(None);
            FluidConsumerId::new(idx as u32, 0)
        }
    }

    /// Returns the number of consumer buffer slots (including dead/tombstoned).
    pub fn consumer_count(&self) -> usize {
        self.consumer_levels.len()
    }

    /// Calls `f` for each alive consumer with its current valid ID.
    pub fn for_each_alive_consumer(&self, mut f: impl FnMut(FluidConsumerId)) {
        for idx in self.consumer_is_alive.iter_set_bits() {
            f(FluidConsumerId::new(
                idx as u32,
                self.consumer_generations[idx],
            ));
        }
    }

    /// Returns the current level of a consumer buffer.
    pub fn consumer_level(&self, id: FluidConsumerId) -> CompactFluidVolume {
        self.consumer_levels[id.idx()]
    }

    /// Returns what the consumer level would be after flushing delivery, without
    /// mutating any state.
    ///
    /// Same math as [`flush_consumers`] but read-only. Used by observation code
    /// that needs the "true" level for idle factories whose SoA level is stale.
    pub fn consumer_level_flushed(
        &self,
        id: FluidConsumerId,
        fluid_delivered: &[u64],
    ) -> CompactFluidVolume {
        let i = id.idx();
        let network_id = self.consumer_network_ids[i];
        if network_id.is_none() {
            return self.consumer_levels[i];
        }

        let delivered = fluid_delivered
            .get(network_id.0 as usize)
            .copied()
            .unwrap_or(0);
        let last_observed = self.consumer_last_observed_delivery[i];
        let delta = delivered.saturating_sub(last_observed);
        if delta == 0 {
            return self.consumer_levels[i];
        }

        let vpc = self.consumer_volume_per_cycle[i];
        let tpc = self.consumer_ticks_per_cycle[i];
        let divisor = tpc as u64 * FLUID_SCALE;
        if divisor == 0 || vpc == 0 {
            return self.consumer_levels[i];
        }

        let fill = (delta * vpc as u64) / divisor;
        let capacity = self.consumer_capacities[i];
        (self.consumer_levels[i] as u64 + fill).min(capacity as u64) as CompactFluidVolume
    }

    /// Returns the capacity of a consumer buffer.
    pub fn consumer_capacity(&self, id: FluidConsumerId) -> CompactFluidVolume {
        self.consumer_capacities[id.idx()]
    }

    /// Returns the fluid type of a consumer buffer.
    pub fn consumer_fluid_type(&self, id: FluidConsumerId) -> FluidType {
        self.consumer_fluid_types[id.idx()]
    }

    /// Returns the network ID for a consumer buffer.
    pub fn consumer_network_id(&self, id: FluidConsumerId) -> Option<FluidNetworkId> {
        self.consumer_network_ids[id.idx()].to_option()
    }

    /// Returns the volume per cycle of a consumer buffer.
    pub fn consumer_volume_per_cycle(&self, id: FluidConsumerId) -> CompactFluidVolume {
        self.consumer_volume_per_cycle[id.idx()]
    }

    /// Returns the ticks per cycle of a consumer buffer.
    pub fn consumer_ticks_per_cycle(&self, id: FluidConsumerId) -> u16 {
        self.consumer_ticks_per_cycle[id.idx()]
    }

    /// Returns a snapshot of a consumer buffer's state.
    pub fn consumer_slot_info(&self, id: FluidConsumerId) -> FluidBufferSlotInfo {
        FluidBufferSlotInfo {
            fluid_type: self.consumer_fluid_type(id),
            level: self.consumer_level(id),
            capacity: self.consumer_capacity(id),
            volume_per_cycle: self.consumer_volume_per_cycle(id),
            network_id: self.consumer_network_id(id),
        }
    }

    /// Returns true if the consumer buffer has at least `amount` fluid.
    pub fn consumer_has_fluid(&self, id: FluidConsumerId, amount: CompactFluidVolume) -> bool {
        self.consumer_levels[id.idx()] >= amount
    }

    /// Consumes fluid from a consumer buffer (for factory cycle start).
    ///
    /// Panics if the buffer doesn't have enough fluid. Callers must check
    /// with `consumer_has_fluid` first.
    pub fn consume_from_consumer(&mut self, id: FluidConsumerId, amount: CompactFluidVolume) {
        debug_assert!(
            self.consumer_levels[id.idx()] >= amount,
            "consumer buffer {} has {} but tried to consume {}",
            id.idx(),
            self.consumer_levels[id.idx()],
            amount
        );
        self.consumer_levels[id.idx()] -= amount;
    }

    /// Sets the last observed delivery for a consumer buffer.
    ///
    /// Called during initialization to sync buffer with network's current delivery.
    pub fn set_consumer_last_observed_delivery(&mut self, id: FluidConsumerId, delivered: u64) {
        self.consumer_last_observed_delivery[id.idx()] = delivered;
    }

    /// Registers the factory that owns a consumer buffer (for reverse lookup).
    pub fn register_consumer_owner(&mut self, id: FluidConsumerId, factory: FactoryId) {
        self.consumer_owners[id.idx()] = Some(factory);
    }

    /// Returns the factory that owns a consumer buffer, if registered.
    pub fn factory_for_consumer(&self, id: FluidConsumerId) -> Option<FactoryId> {
        self.consumer_owners[id.idx()]
    }

    /// Sets a wake threshold on a consumer buffer.
    ///
    /// The owning factory should be woken when `level >= threshold`.
    /// Clamps to `THRESHOLD_NONE - 1` to avoid collision with the sentinel.
    pub(crate) fn set_consumer_wake_threshold(
        &mut self,
        id: FluidConsumerId,
        threshold: CompactFluidVolume,
    ) {
        // Clamp silently: u16::MAX is the THRESHOLD_NONE sentinel.
        self.consumer_wake_thresholds[id.idx()] = threshold.min(THRESHOLD_NONE - 1);
    }

    /// Clears the wake threshold on a consumer buffer.
    pub(crate) fn clear_consumer_wake_threshold(&mut self, id: FluidConsumerId) {
        self.consumer_wake_thresholds[id.idx()] = THRESHOLD_NONE;
    }

    /// Returns true if a consumer buffer has an active wake threshold.
    pub fn consumer_has_wake_threshold(&self, id: FluidConsumerId) -> bool {
        self.consumer_wake_thresholds[id.idx()] != THRESHOLD_NONE
    }

    /// Sets the fluid type of a consumer buffer.
    pub fn set_consumer_fluid_type(&mut self, id: FluidConsumerId, fluid_type: FluidType) {
        self.consumer_fluid_types[id.idx()] = fluid_type;
    }

    /// Sets the volume per cycle for a consumer buffer.
    pub fn set_consumer_volume_per_cycle(&mut self, id: FluidConsumerId, vpc: CompactFluidVolume) {
        self.consumer_volume_per_cycle[id.idx()] = vpc;
    }

    /// Sets the ticks per cycle for a consumer buffer.
    pub fn set_consumer_ticks_per_cycle(&mut self, id: FluidConsumerId, tpc: u16) {
        self.consumer_ticks_per_cycle[id.idx()] = tpc;
    }

    /// Sets the network ID for a consumer buffer.
    pub fn set_consumer_network_id(
        &mut self,
        id: FluidConsumerId,
        network_id: Option<FluidNetworkId>,
    ) {
        self.consumer_network_ids[id.idx()] = network_id.unwrap_or(FluidNetworkId::NONE);
    }

    /// Sets the fluid type of a producer buffer.
    pub fn set_producer_fluid_type(&mut self, id: FluidProducerId, fluid_type: FluidType) {
        self.producer_fluid_types[id.idx()] = fluid_type;
    }

    /// Sets the volume per cycle for a producer buffer.
    pub fn set_producer_volume_per_cycle(&mut self, id: FluidProducerId, vpc: CompactFluidVolume) {
        self.producer_volume_per_cycle[id.idx()] = vpc;
    }

    /// Sets the network ID for a producer buffer.
    pub fn set_producer_network_id(
        &mut self,
        id: FluidProducerId,
        network_id: Option<FluidNetworkId>,
    ) {
        self.producer_network_ids[id.idx()] = network_id.unwrap_or(FluidNetworkId::NONE);
    }

    /// Syncs a consumer buffer's `last_observed_delivery` to the current network
    /// delivery counter, preventing historical backfill when a buffer is activated,
    /// changes network, or goes offline.
    pub fn sync_consumer_delivery(&mut self, id: FluidConsumerId, fluid_delivered: &[u64]) {
        let network_id = self.consumer_network_ids[id.idx()];
        if !network_id.is_none() {
            let delivered = fluid_delivered
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
            self.consumer_last_observed_delivery[id.idx()] = delivered;
        }
    }

    /// Deactivates a consumer buffer: sets vpc=0, level=0.
    ///
    /// vpc=0 is the inert sentinel: `flush_consumers` skips vpc==0 (line 188),
    /// and no config entry references unused buffers, so no deposits/consumption occur.
    ///
    /// Returns `Some((fluid_type, volume))` if the buffer held fluid before
    /// deactivation, for displacement accounting.
    pub fn deactivate_consumer(&mut self, id: FluidConsumerId) -> Option<(FluidType, FluidVolume)> {
        let level = self.consumer_levels[id.idx()];
        let fluid_type = self.consumer_fluid_types[id.idx()];
        self.consumer_volume_per_cycle[id.idx()] = 0;
        self.consumer_levels[id.idx()] = 0;
        self.consumer_wake_thresholds[id.idx()] = THRESHOLD_NONE;
        if level > 0 {
            Some((fluid_type, level as FluidVolume))
        } else {
            None
        }
    }

    /// Deactivates a producer buffer: sets level=0.
    ///
    /// Returns `Some((fluid_type, volume))` if the buffer held fluid before
    /// deactivation, for displacement accounting.
    pub fn deactivate_producer(&mut self, id: FluidProducerId) -> Option<(FluidType, FluidVolume)> {
        let level = self.producer_levels[id.idx()];
        let fluid_type = self.producer_fluid_types[id.idx()];
        self.producer_levels[id.idx()] = 0;
        self.producer_volume_per_cycle[id.idx()] = 0;
        self.producer_wake_thresholds[id.idx()] = THRESHOLD_NONE;
        if level > 0 {
            Some((fluid_type, level as FluidVolume))
        } else {
            None
        }
    }

    /// Tombstones a consumer buffer: clears its network, level, and owner.
    ///
    /// After tombstoning, the buffer is inert: `flush_consumers` skips it
    /// (network_id is None), and it holds no fluid.
    pub fn tombstone_consumer(&mut self, id: FluidConsumerId) {
        let idx = id.idx();
        self.consumer_network_ids[idx] = FluidNetworkId::NONE;
        self.consumer_levels[idx] = 0;
        self.consumer_wake_thresholds[idx] = THRESHOLD_NONE;
        self.consumer_owners[idx] = None;
        self.consumer_is_alive.clear_bit(idx);
        self.consumer_free_list.push(idx as u32);
    }

    /// Tombstones a producer buffer: clears its network, level, threshold, and owner.
    pub fn tombstone_producer(&mut self, id: FluidProducerId) {
        let idx = id.idx();
        self.producer_network_ids[idx] = FluidNetworkId::NONE;
        self.producer_levels[idx] = 0;
        self.producer_volume_per_cycle[idx] = 0;
        self.producer_wake_thresholds[idx] = THRESHOLD_NONE;
        self.producer_owners[idx] = None;
        self.producer_is_alive.clear_bit(idx);
        self.producer_free_list.push(idx as u32);
    }

    // =========================================================================
    // Runtime Attach / Detach
    // =========================================================================

    /// Detaches a consumer buffer from its network.
    ///
    /// Clears network_id and wake threshold, but **retains the current level**
    /// and owner. Returns `(old_network, current_level)`, or `None` if already
    /// detached.
    pub fn detach_consumer(
        &mut self,
        id: FluidConsumerId,
    ) -> Option<(FluidNetworkId, CompactFluidVolume)> {
        let idx = id.idx();
        let network_id = self.consumer_network_ids[idx];
        if network_id.is_none() {
            return None;
        }
        let level = self.consumer_levels[idx];
        self.consumer_network_ids[idx] = FluidNetworkId::NONE;
        self.consumer_wake_thresholds[idx] = THRESHOLD_NONE;
        Some((network_id, level))
    }

    /// Attaches a consumer buffer to a network.
    ///
    /// Sets the network_id and syncs the delivery counter to prevent historical
    /// backfill. Returns the previous network if the buffer was already attached
    /// (caller should detach first), or `None` on success.
    pub fn attach_consumer(
        &mut self,
        id: FluidConsumerId,
        network_id: FluidNetworkId,
        fluid_delivered: &[u64],
    ) -> Option<FluidNetworkId> {
        let idx = id.idx();
        let current = self.consumer_network_ids[idx];
        if !current.is_none() {
            return Some(current);
        }
        self.consumer_network_ids[idx] = network_id;
        // Sync delivery counter to current network state to prevent backfill.
        let delivered = fluid_delivered
            .get(network_id.0 as usize)
            .copied()
            .unwrap_or(0);
        self.consumer_last_observed_delivery[idx] = delivered;
        None
    }

    /// Detaches a producer buffer from its network.
    ///
    /// Clears network_id and wake threshold, but **retains the current level**
    /// and owner. Returns `(old_network, current_level)`, or `None` if already
    /// detached.
    pub fn detach_producer(
        &mut self,
        id: FluidProducerId,
    ) -> Option<(FluidNetworkId, CompactFluidVolume)> {
        let idx = id.idx();
        let network_id = self.producer_network_ids[idx];
        if network_id.is_none() {
            return None;
        }
        let level = self.producer_levels[idx];
        self.producer_network_ids[idx] = FluidNetworkId::NONE;
        self.producer_wake_thresholds[idx] = THRESHOLD_NONE;
        Some((network_id, level))
    }

    /// Attaches a producer buffer to a network.
    ///
    /// Sets the network_id. Returns the previous network if the buffer was
    /// already attached (caller should detach first), or `None` on success.
    pub fn attach_producer(
        &mut self,
        id: FluidProducerId,
        network_id: FluidNetworkId,
    ) -> Option<FluidNetworkId> {
        let idx = id.idx();
        let current = self.producer_network_ids[idx];
        if !current.is_none() {
            return Some(current);
        }
        self.producer_network_ids[idx] = network_id;
        None
    }

    /// Flushes consumer buffers for a specific set of consumers using the
    /// cumulative delivery counter.
    ///
    /// For each consumer, computes fluid delivered since last observation and
    /// updates the buffer level. Only consumers whose factories are about to
    /// execute need flushing — sleeping consumers incur zero per-tick cost.
    ///
    /// Formula: `fill = (delta * volume_per_cycle) / (ticks_per_cycle * FLUID_SCALE)`,
    /// where `delta = fluid_delivered[network] - last_observed_delivery`.
    pub fn flush_consumers(&mut self, consumer_ids: &[FluidConsumerId], fluid_delivered: &[u64]) {
        for &cid in consumer_ids {
            let i = cid.idx();
            let network_id = self.consumer_network_ids[i];
            if network_id.is_none() {
                continue;
            }

            let delivered = fluid_delivered
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
            let last_observed = self.consumer_last_observed_delivery[i];

            let delta = delivered.saturating_sub(last_observed);
            if delta == 0 {
                continue;
            }

            let vpc = self.consumer_volume_per_cycle[i];
            let tpc = self.consumer_ticks_per_cycle[i];
            let divisor = tpc as u64 * FLUID_SCALE;
            if divisor == 0 || vpc == 0 {
                continue;
            }
            let fill = (delta * vpc as u64) / divisor;
            if fill == 0 {
                continue;
            }

            // Only advance last_observed by the delivery units actually consumed.
            // The remainder stays in the delta for next flush, preventing precision
            // loss when vpc < tpc (sub-1 mB/tick rates).
            let consumed_delivery = fill as u128 * divisor as u128 / vpc as u128;
            self.consumer_last_observed_delivery[i] = last_observed + consumed_delivery as u64;

            let capacity = self.consumer_capacities[i];
            self.consumer_levels[i] =
                (self.consumer_levels[i] as u64 + fill).min(capacity as u64) as CompactFluidVolume;
        }
    }

    /// Predicts how many ticks until all given consumer buffers reach their
    /// `volume_per_cycle` threshold at the current satisfaction level.
    ///
    /// Returns `None` if any required network has zero satisfaction (the factory
    /// should rely on `targeted_fluid_wake` instead of a timed wake).
    /// Returns `Some(0)` if all buffers already have enough fluid.
    pub fn predict_fill_ticks(
        &self,
        consumer_ids: &[FluidConsumerId],
        fluid_satisfactions: &[u64],
    ) -> Option<Ticks> {
        let mut max_ticks: Ticks = 0;

        for &cid in consumer_ids {
            let i = cid.idx();
            let network_id = self.consumer_network_ids[i];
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

            let vpc = self.consumer_volume_per_cycle[i];
            let level = self.consumer_levels[i];
            if level >= vpc {
                continue;
            }

            let deficit = vpc - level;
            let tpc = self.consumer_ticks_per_cycle[i];

            // ticks = ceil(deficit * tpc * FLUID_SCALE / (satisfaction * vpc))
            let numerator = deficit as u128 * tpc as u128 * FLUID_SCALE as u128;
            let denominator = satisfaction as u128 * vpc as u128;
            let ticks = numerator.div_ceil(denominator) as Ticks;
            max_ticks = max_ticks.max(ticks);
        }

        Some(max_ticks)
    }

    // =========================================================================
    // Producer Buffer Management
    // =========================================================================

    /// Adds a producer (output) buffer for a factory's fluid output.
    ///
    /// The buffer starts unattached (no network). Use `attach_producer` to
    /// connect it to a network after creation.
    pub fn add_producer(
        &mut self,
        capacity: CompactFluidVolume,
        volume_per_cycle: CompactFluidVolume,
        fluid_type: FluidType,
    ) -> FluidProducerId {
        if let Some(reuse_idx) = self.producer_free_list.pop() {
            let idx = reuse_idx as usize;
            let generation = self.producer_generations[idx].wrapping_add(1);
            self.producer_generations[idx] = generation;
            self.producer_is_alive.set(idx);
            self.producer_levels[idx] = 0;
            self.producer_capacities[idx] = capacity;
            self.producer_volume_per_cycle[idx] = volume_per_cycle;
            self.producer_network_ids[idx] = FluidNetworkId::NONE;
            self.producer_fluid_types[idx] = fluid_type;
            self.producer_wake_thresholds[idx] = THRESHOLD_NONE;
            self.producer_owners[idx] = None;
            FluidProducerId::new(reuse_idx, generation)
        } else {
            let idx = self.producer_levels.len();
            self.producer_is_alive.resize(idx + 1);
            self.producer_is_alive.set(idx);
            self.producer_generations.push(0);
            self.producer_levels.push(0);
            self.producer_capacities.push(capacity);
            self.producer_volume_per_cycle.push(volume_per_cycle);
            self.producer_network_ids.push(FluidNetworkId::NONE);
            self.producer_fluid_types.push(fluid_type);
            self.producer_wake_thresholds.push(THRESHOLD_NONE);
            self.producer_owners.push(None);
            FluidProducerId::new(idx as u32, 0)
        }
    }

    /// Returns the number of producer buffer slots (including dead/tombstoned).
    pub fn producer_count(&self) -> usize {
        self.producer_levels.len()
    }

    /// Calls `f` for each alive producer with its current valid ID.
    pub fn for_each_alive_producer(&self, mut f: impl FnMut(FluidProducerId)) {
        for idx in self.producer_is_alive.iter_set_bits() {
            f(FluidProducerId::new(
                idx as u32,
                self.producer_generations[idx],
            ));
        }
    }

    /// Returns the current level of a producer buffer.
    pub fn producer_level(&self, id: FluidProducerId) -> CompactFluidVolume {
        self.producer_levels[id.idx()]
    }

    /// Returns the capacity of a producer buffer.
    pub fn producer_capacity(&self, id: FluidProducerId) -> CompactFluidVolume {
        self.producer_capacities[id.idx()]
    }

    /// Returns the fluid type of a producer buffer.
    pub fn producer_fluid_type(&self, id: FluidProducerId) -> FluidType {
        self.producer_fluid_types[id.idx()]
    }

    /// Returns the network ID for a producer buffer.
    pub fn producer_network_id(&self, id: FluidProducerId) -> Option<FluidNetworkId> {
        self.producer_network_ids[id.idx()].to_option()
    }

    /// Returns the volume per cycle of a producer buffer.
    pub fn producer_volume_per_cycle(&self, id: FluidProducerId) -> CompactFluidVolume {
        self.producer_volume_per_cycle[id.idx()]
    }

    /// Returns a snapshot of a producer buffer's state.
    pub fn producer_slot_info(&self, id: FluidProducerId) -> FluidBufferSlotInfo {
        FluidBufferSlotInfo {
            fluid_type: self.producer_fluid_type(id),
            level: self.producer_level(id),
            capacity: self.producer_capacity(id),
            volume_per_cycle: self.producer_volume_per_cycle(id),
            network_id: self.producer_network_id(id),
        }
    }

    /// Returns true if the producer buffer has space for `amount` fluid.
    pub fn producer_has_space(&self, id: FluidProducerId, amount: CompactFluidVolume) -> bool {
        self.producer_capacities[id.idx()] - self.producer_levels[id.idx()] >= amount
    }

    /// Registers the factory that owns a producer buffer (for reverse lookup).
    pub fn register_producer_owner(&mut self, id: FluidProducerId, factory: FactoryId) {
        self.producer_owners[id.idx()] = Some(factory);
    }

    /// Returns the factory that owns a producer buffer, if registered.
    pub fn producer_owner(&self, id: FluidProducerId) -> Option<FactoryId> {
        self.producer_owners[id.idx()]
    }

    /// Sets a wake threshold on a producer buffer.
    ///
    /// The owning factory should be woken when available `space >= threshold`.
    /// Clamps to `THRESHOLD_NONE - 1` to avoid collision with the sentinel.
    pub(crate) fn set_producer_wake_threshold(
        &mut self,
        id: FluidProducerId,
        threshold: CompactFluidVolume,
    ) {
        // Clamp silently: u16::MAX is the THRESHOLD_NONE sentinel.
        self.producer_wake_thresholds[id.idx()] = threshold.min(THRESHOLD_NONE - 1);
    }

    /// Clears the wake threshold on a producer buffer.
    pub(crate) fn clear_producer_wake_threshold(&mut self, id: FluidProducerId) {
        self.producer_wake_thresholds[id.idx()] = THRESHOLD_NONE;
    }

    /// Returns true if a producer buffer has an active wake threshold.
    pub fn producer_has_wake_threshold(&self, id: FluidProducerId) -> bool {
        self.producer_wake_thresholds[id.idx()] != THRESHOLD_NONE
    }

    /// Predicts how many ticks until all given producer buffers have enough
    /// space for their factory's output volume.
    ///
    /// Uses `producer_volume_per_cycle` from the SoA to determine required space.
    /// `fluid_pool_drain_rates` is indexed by `FluidNetworkId` and contains the
    /// per-network net drain rate in FLUID_SCALE units.
    ///
    /// Returns `None` if any producer's network has drain rate 0 (pool not
    /// draining — factory stuck until topology or demand changes).
    /// Returns `Some(0)` if all producers already have sufficient space.
    pub fn predict_drain_ticks(
        &self,
        producer_ids: &[FluidProducerId],
        fluid_pool_drain_rates: &[u64],
    ) -> Option<Ticks> {
        let mut max_ticks: Ticks = 0;

        for &pid in producer_ids {
            let i = pid.idx();
            let level = self.producer_levels[i] as u32;
            let capacity = self.producer_capacities[i] as u32;
            let vpc = self.producer_volume_per_cycle[i] as u32;

            let available_space = capacity.saturating_sub(level);
            if available_space >= vpc {
                continue; // Already has room
            }

            // Space deficit: how much the pool needs to drain for this producer
            let deficit = vpc - available_space;
            let network_id = self.producer_network_ids[i];
            if network_id.is_none() {
                return None;
            }
            let drain_rate = fluid_pool_drain_rates
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
            if drain_rate == 0 {
                return None; // Pool not draining, can't predict
            }

            let numerator = deficit as u128 * FLUID_SCALE as u128;
            let denominator = drain_rate as u128;
            let ticks = numerator.div_ceil(denominator) as Ticks;
            max_ticks = max_ticks.max(ticks);
        }

        Some(max_ticks)
    }

    /// Deposits fluid to a producer buffer (for factory cycle complete).
    ///
    /// Returns `true` if the deposit succeeded, `false` if the buffer is full.
    pub fn deposit_to_producer(&mut self, id: FluidProducerId, amount: CompactFluidVolume) -> bool {
        let space = self.producer_capacities[id.idx()] - self.producer_levels[id.idx()];
        if space >= amount {
            self.producer_levels[id.idx()] += amount;
            true
        } else {
            false
        }
    }

    // =========================================================================
    // Proportional Producer Drain (zero-alloc, deterministic)
    // =========================================================================

    /// Accumulates per-network producer level totals into the caller's array.
    ///
    /// `totals` is indexed by `FluidNetworkId.0`. The caller must ensure it is
    /// large enough for all network IDs in this segment and zeroed before the
    /// first call. Multiple segments can accumulate into the same array.
    pub(crate) fn sum_producer_levels_by_network(&self, totals: &mut [u64]) {
        for i in 0..self.producer_levels.len() {
            let level = self.producer_levels[i];
            if level == 0 {
                continue;
            }
            let network_id = self.producer_network_ids[i];
            if network_id.is_none() {
                continue;
            }
            totals[network_id.0 as usize] += level as u64;
        }
    }

    /// Applies proportional deductions to producer buffers after network deposits.
    ///
    /// Uses a running-fraction algorithm for exact fluid conservation: each
    /// producer contributes `(remaining_accepted * level) / remaining_total` of
    /// its level, with later producers absorbing rounding remainders.
    ///
    /// `remaining_accepted[nid]` is the amount still to be deducted for each
    /// network (starts as the amount the network pool accepted).
    /// `remaining_total[nid]` is the total level still to be processed for each
    /// network (starts as the sum of all producer levels for that network).
    ///
    /// Both slices are consumed (decremented) during iteration. After return,
    /// `remaining_accepted` values should be zero if conservation holds.
    ///
    /// Inline wake threshold check: after deduction, if available space meets
    /// or exceeds the producer's wake threshold, the threshold fires (one-shot)
    /// and `wake_fn` is called with the owning factory.
    pub(crate) fn apply_proportional_drain(
        &mut self,
        remaining_accepted: &mut [u64],
        remaining_total: &mut [u64],
        mut wake_fn: impl FnMut(FactoryId),
    ) {
        for i in 0..self.producer_levels.len() {
            let level = self.producer_levels[i];
            if level == 0 {
                continue;
            }
            let network_id = self.producer_network_ids[i];
            if network_id.is_none() {
                continue;
            }
            let nid = network_id.0 as usize;

            let r_total = remaining_total[nid];
            if r_total == 0 {
                continue;
            }

            let r_accepted = remaining_accepted[nid];
            // Proportional share: (remaining_accepted * level) / remaining_total
            // Use u64 to avoid overflow (level is u16, r_accepted is u64).
            let share = (r_accepted * level as u64 / r_total).min(level as u64);
            let share = share.min(r_accepted); // Clamp to remaining accepted

            self.producer_levels[i] -= share as CompactFluidVolume;
            remaining_accepted[nid] -= share;
            remaining_total[nid] -= level as u64; // Decrement by original level

            // Inline wake threshold check
            let threshold = self.producer_wake_thresholds[i];
            if threshold == THRESHOLD_NONE {
                continue;
            }
            let space = self.producer_capacities[i].saturating_sub(self.producer_levels[i]);
            if space >= threshold {
                self.producer_wake_thresholds[i] = THRESHOLD_NONE;
                if let Some(owner) = self.producer_owners[i] {
                    wake_fn(owner);
                }
            }
        }
    }

    /// Counts alive consumers per network into the given array.
    ///
    /// `counts` is indexed by `FluidNetworkId.0`. The caller must ensure it is
    /// large enough and zeroed before the first call. Multiple segments can
    /// accumulate into the same array.
    pub(crate) fn count_consumers_by_network(&self, counts: &mut [u32]) {
        for i in 0..self.consumer_levels.len() {
            if !self.consumer_is_alive.get(i) {
                continue;
            }
            let nid = self.consumer_network_ids[i];
            if nid.is_none() {
                continue;
            }
            if let Some(slot) = counts.get_mut(nid.0 as usize) {
                *slot += 1;
            }
        }
    }

    /// Distributes per-network surplus to consumer buffers, firing wake
    /// thresholds inline.
    ///
    /// For each alive consumer on a network with surplus, adds up to
    /// `surplus_per_consumer[network_id]` mB, capped at remaining capacity.
    /// Accumulates total distributed per network into `totals`.
    ///
    /// When a consumer's level crosses its wake threshold, calls `wake_fn`
    /// with the owning factory's ID (same pattern as [`apply_proportional_drain`]).
    pub(crate) fn distribute_surplus(
        &mut self,
        surplus_per_consumer: &[u64],
        totals: &mut [u64],
        mut wake_fn: impl FnMut(FactoryId),
    ) {
        for i in 0..self.consumer_levels.len() {
            if !self.consumer_is_alive.get(i) {
                continue;
            }
            let nid = self.consumer_network_ids[i];
            if nid.is_none() {
                continue;
            }
            let nid_idx = nid.0 as usize;
            let surplus = surplus_per_consumer.get(nid_idx).copied().unwrap_or(0);
            if surplus == 0 {
                continue;
            }
            let Some(total_slot) = totals.get_mut(nid_idx) else {
                continue;
            };
            let level = self.consumer_levels[i];
            let capacity = self.consumer_capacities[i];
            let remaining = (capacity - level) as u64;
            let to_fill = surplus.min(remaining);
            if to_fill > 0 {
                let new_level = level + to_fill as CompactFluidVolume;
                self.consumer_levels[i] = new_level;
                *total_slot += to_fill;

                // Fire wake threshold if crossed (factory clears threshold after waking)
                let threshold = self.consumer_wake_thresholds[i];
                if threshold != THRESHOLD_NONE
                    && new_level >= threshold
                    && let Some(owner) = self.consumer_owners[i]
                {
                    wake_fn(owner);
                }
            }
        }
    }
}

#[cfg(feature = "sanity-check")]
impl FluidBufferArrays {
    pub fn sanity_check(&self) {
        let clen = self.consumer_levels.len();
        let plen = self.producer_levels.len();

        // Consumer parallel arrays
        debug_assert_eq!(self.consumer_capacities.len(), clen);
        debug_assert_eq!(self.consumer_network_ids.len(), clen);
        debug_assert_eq!(self.consumer_fluid_types.len(), clen);
        debug_assert_eq!(self.consumer_owners.len(), clen);
        debug_assert_eq!(self.consumer_wake_thresholds.len(), clen);
        debug_assert_eq!(self.consumer_volume_per_cycle.len(), clen);
        debug_assert_eq!(self.consumer_ticks_per_cycle.len(), clen);
        debug_assert_eq!(self.consumer_last_observed_delivery.len(), clen);
        debug_assert_eq!(self.consumer_generations.len(), clen);

        // Producer parallel arrays
        debug_assert_eq!(self.producer_capacities.len(), plen);
        debug_assert_eq!(self.producer_network_ids.len(), plen);
        debug_assert_eq!(self.producer_fluid_types.len(), plen);
        debug_assert_eq!(self.producer_owners.len(), plen);
        debug_assert_eq!(self.producer_wake_thresholds.len(), plen);
        debug_assert_eq!(self.producer_volume_per_cycle.len(), plen);
        debug_assert_eq!(self.producer_generations.len(), plen);

        // Unconnected consumers (network == NONE) must have cleared thresholds.
        // Three valid states:
        //   - Tombstoned (dead): !is_alive, owner == None, level == 0
        //   - Detached (alive):  is_alive, owner == Some, level may be > 0
        //   - Fresh (alive):     is_alive, owner == None, not yet attached
        for i in 0..clen {
            if !self.consumer_is_alive.get(i) {
                // Dead slot: must be fully cleared
                debug_assert_eq!(
                    self.consumer_levels[i], 0,
                    "dead consumer[{}] has nonzero level",
                    i
                );
                debug_assert!(
                    self.consumer_owners[i].is_none(),
                    "dead consumer[{}] has owner",
                    i
                );
            }
            if self.consumer_network_ids[i] == FluidNetworkId::NONE {
                debug_assert_eq!(
                    self.consumer_wake_thresholds[i], THRESHOLD_NONE,
                    "unconnected consumer[{}] has active wake threshold",
                    i
                );
                if self.consumer_owners[i].is_none() {
                    debug_assert_eq!(
                        self.consumer_levels[i], 0,
                        "tombstoned consumer[{}] has nonzero level",
                        i
                    );
                }
            }
        }

        // Unconnected producers (network == NONE) must have cleared thresholds.
        // Same valid states as consumers.
        for i in 0..plen {
            if !self.producer_is_alive.get(i) {
                // Dead slot: must be fully cleared
                debug_assert_eq!(
                    self.producer_levels[i], 0,
                    "dead producer[{}] has nonzero level",
                    i
                );
                debug_assert!(
                    self.producer_owners[i].is_none(),
                    "dead producer[{}] has owner",
                    i
                );
            }
            if self.producer_network_ids[i] == FluidNetworkId::NONE {
                debug_assert_eq!(
                    self.producer_wake_thresholds[i], THRESHOLD_NONE,
                    "unconnected producer[{}] has active wake threshold",
                    i
                );
                if self.producer_owners[i].is_none() {
                    debug_assert_eq!(
                        self.producer_levels[i], 0,
                        "tombstoned producer[{}] has nonzero level",
                        i
                    );
                }
            }
        }
    }
}

#[cfg(not(feature = "sanity-check"))]
impl FluidBufferArrays {
    #[inline]
    pub fn sanity_check(&self) {}
}

#[cfg(test)]
impl FluidBufferArrays {
    /// Sets a consumer buffer's level directly. Test-only.
    pub fn set_consumer_level(&mut self, id: FluidConsumerId, level: CompactFluidVolume) {
        self.consumer_levels[id.idx()] = level;
    }

    /// Sets a producer buffer's level directly. Test-only.
    pub fn set_producer_level(&mut self, id: FluidProducerId, level: CompactFluidVolume) {
        self.producer_levels[id.idx()] = level;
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

    #[test]
    fn add_consumer_creates_empty_buffer() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        assert_eq!(buffers.consumer_level(id), 0);
        assert_eq!(buffers.consumer_capacity(id), 1000);
        assert_eq!(buffers.consumer_fluid_type(id), WATER);
        assert_eq!(buffers.consumer_count(), 1);
    }

    #[test]
    fn consumer_has_fluid_check() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        assert!(!buffers.consumer_has_fluid(id, 1));

        // Manually set level for testing
        buffers.consumer_levels[id.idx()] = 500;
        assert!(buffers.consumer_has_fluid(id, 500));
        assert!(!buffers.consumer_has_fluid(id, 501));
    }

    #[test]
    fn consume_from_consumer_decrements() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.consumer_levels[id.idx()] = 500;

        buffers.consume_from_consumer(id, 200);
        assert_eq!(buffers.consumer_level(id), 300);

        buffers.consume_from_consumer(id, 300);
        assert_eq!(buffers.consumer_level(id), 0);
    }

    #[test]
    fn flush_consumers_basic() {
        let mut buffers = FluidBufferArrays::new();
        // 100 mB over 10 ticks = 10 mB/tick effective rate at 100%
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // Simulate 5 ticks at 100% satisfaction (5 * 1024 = 5120 delivered)
        let fluid_delivered = vec![5 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);

        // fill = (5120 * 100) / (10 * 1024) = 50
        assert_eq!(buffers.consumer_level(id), 50);

        // Flush 5 more ticks
        let fluid_delivered = vec![10 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);
        assert_eq!(buffers.consumer_level(id), 100);
    }

    #[test]
    fn flush_consumers_partial_satisfaction() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // 10 ticks at 50% satisfaction (10 * 512 = 5120 delivered)
        let fluid_delivered = vec![10 * 512];
        buffers.flush_consumers(&[id], &fluid_delivered);

        // fill = (5120 * 100) / (10 * 1024) = 50 (same as 5 ticks at 100%)
        assert_eq!(buffers.consumer_level(id), 50);
    }

    #[test]
    fn flush_consumers_capped_at_capacity() {
        let mut buffers = FluidBufferArrays::new();
        // 500 mB over 10 ticks = 50 mB/tick
        let id = buffers.add_consumer(100, 500, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // 100 ticks at 100% satisfaction
        let fluid_delivered = vec![100 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);

        // fill = (102400 * 500) / (10 * 1024) = 5000, but capped at 100
        assert_eq!(buffers.consumer_level(id), 100);
    }

    #[test]
    fn flush_consumers_overfill_steady_state() {
        let mut buffers = FluidBufferArrays::new();
        // capacity=200, vpc=100, tpc=10 → 10 mB/tick at 100%
        let id = buffers.add_consumer(200, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // Fill to capacity: 20 ticks at 100% → 200 mB
        let fluid_delivered = vec![20 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);
        assert_eq!(buffers.consumer_level(id), 200);

        // Consume one cycle's worth (simulates factory cycle start)
        buffers.consume_from_consumer(id, VPC_10);
        assert_eq!(buffers.consumer_level(id), 100);

        // Flush with 20 more ticks of delivery (200 mB worth, but only 100 mB headroom)
        let fluid_delivered = vec![40 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);
        assert_eq!(buffers.consumer_level(id), 200); // capped, not 300
    }

    #[test]
    fn consumer_level_flushed_matches_flush_without_mutation() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![5 * 1024];

        // Read-only query should predict the same result as flush
        let predicted = buffers.consumer_level_flushed(id, &fluid_delivered);
        assert_eq!(predicted, 50);

        // State must not have changed
        assert_eq!(buffers.consumer_level(id), 0);

        // Now actually flush and verify they match
        buffers.flush_consumers(&[id], &fluid_delivered);
        assert_eq!(buffers.consumer_level(id), predicted);
    }

    #[test]
    fn consumer_level_flushed_clamps_at_capacity() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(100, 500, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // Would fill 5000 mB, capped at 100
        let fluid_delivered = vec![100 * 1024];
        assert_eq!(buffers.consumer_level_flushed(id, &fluid_delivered), 100);
    }

    #[test]
    fn flush_consumers_incremental() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // First flush: 5 ticks at 100%
        let fluid_delivered = vec![5 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);
        assert_eq!(buffers.consumer_level(id), 50);

        // Second flush: 5 more ticks at 100% (total 10 ticks)
        let fluid_delivered = vec![10 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);
        assert_eq!(buffers.consumer_level(id), 100); // 50 + 50
    }

    #[test]
    fn flush_consumers_already_above_threshold() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.consumer_levels[id.idx()] = 100; // Already at vpc threshold
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![5 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);

        assert_eq!(buffers.consumer_level(id), 150); // 100 + 50
    }

    #[test]
    fn flush_consumers_no_network_skipped() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);

        let fluid_delivered = vec![5 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);

        assert_eq!(buffers.consumer_level(id), 0);
    }

    #[test]
    fn flush_consumers_zero_delta_no_change() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 5000);

        // Delivered = last_observed -> delta = 0
        let fluid_delivered = vec![5000];
        buffers.flush_consumers(&[id], &fluid_delivered);

        assert_eq!(buffers.consumer_level(id), 0);
    }

    #[test]
    fn flush_consumers_multiple_networks() {
        let mut buffers = FluidBufferArrays::new();
        let c0 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        let c1 = buffers.add_consumer(1000, 200, TPC_10, STEAM);
        buffers.attach_consumer(c0, FluidNetworkId(0), &[0, 0]);
        buffers.attach_consumer(c1, FluidNetworkId(1), &[0, 0]);
        buffers.set_consumer_last_observed_delivery(c0, 0);
        buffers.set_consumer_last_observed_delivery(c1, 0);

        // Flush both at once
        let fluid_delivered = vec![10 * 1024, 10 * 1024];
        buffers.flush_consumers(&[c0, c1], &fluid_delivered);

        // c0: (10240 * 100) / (10 * 1024) = 100
        assert_eq!(buffers.consumer_level(c0), 100);
        // c1: (10240 * 200) / (10 * 1024) = 200
        assert_eq!(buffers.consumer_level(c1), 200);
    }

    #[test]
    fn flush_consumers_exact_precision_non_divisible() {
        let mut buffers = FluidBufferArrays::new();
        // 100 mB over 60 ticks: integer demand_rate would be 1, losing 40 mB.
        // With (vpc, tpc) pair the fill is exact.
        let id = buffers.add_consumer(10000, 100, 60, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // Simulate exactly 60 ticks at 100% satisfaction
        let fluid_delivered = vec![60 * 1024];
        buffers.flush_consumers(&[id], &fluid_delivered);

        // fill = (60 * 1024 * 100) / (60 * 1024) = 100 (exact!)
        assert_eq!(buffers.consumer_level(id), 100);
    }

    #[test]
    fn flush_consumers_sub_1mb_per_tick_rate() {
        let mut buffers = FluidBufferArrays::new();
        // vpc=10, tpc=100 → 0.1 mB/tick. Per-tick flush would truncate to 0.
        let id = buffers.add_consumer(10000, 10, 100, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // Flush once per tick for 100 ticks at 100% satisfaction.
        // Without remainder preservation, each tick truncates to 0 and the
        // buffer never fills. With the fix, remainder accumulates until a
        // whole mB crosses the threshold.
        for tick in 1..=100u64 {
            let fluid_delivered = vec![tick * FLUID_SCALE];
            buffers.flush_consumers(&[id], &fluid_delivered);
        }

        // Must have exactly vpc=10 mB after a full cycle
        assert_eq!(buffers.consumer_level(id), 10);
    }

    #[test]
    fn flush_consumers_remainder_preserved_across_flushes() {
        let mut buffers = FluidBufferArrays::new();
        // vpc=3, tpc=10 → 0.3 mB/tick. Non-integer rate.
        let id = buffers.add_consumer(10000, 3, 10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // Flush once per tick for 10 ticks
        for tick in 1..=10u64 {
            let fluid_delivered = vec![tick * FLUID_SCALE];
            buffers.flush_consumers(&[id], &fluid_delivered);
        }

        // Must have exactly vpc=3 mB after a full cycle
        assert_eq!(buffers.consumer_level(id), 3);
    }

    // =========================================================================
    // Prediction Tests
    // =========================================================================

    #[test]
    fn predict_fill_ticks_basic() {
        let mut buffers = FluidBufferArrays::new();
        // vpc=100, tpc=10 -> 10 mB/tick at 100%
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        // Level 0, deficit 100. At 10 mB/tick -> 10 ticks.
        let result = buffers.predict_fill_ticks(&[id], &[FLUID_SCALE]);
        assert_eq!(result, Some(10));
    }

    #[test]
    fn predict_fill_ticks_partial_satisfaction() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        // At 50% satisfaction -> 5 mB/tick -> 20 ticks for 100 mB.
        let result = buffers.predict_fill_ticks(&[id], &[FLUID_SCALE / 2]);
        assert_eq!(result, Some(20));
    }

    #[test]
    fn predict_fill_ticks_already_full() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.consumer_levels[id.idx()] = 100; // Already at vpc
        let result = buffers.predict_fill_ticks(&[id], &[FLUID_SCALE]);
        assert_eq!(result, Some(0));
    }

    #[test]
    fn predict_fill_ticks_zero_satisfaction_returns_none() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        let result = buffers.predict_fill_ticks(&[id], &[0]);
        assert_eq!(result, None);
    }

    #[test]
    fn predict_fill_ticks_multiple_consumers_returns_max() {
        let mut buffers = FluidBufferArrays::new();
        // c0: vpc=100, tpc=10 -> 10 mB/tick, deficit 100 -> 10 ticks
        let c0 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        // c1: vpc=200, tpc=10 -> 20 mB/tick, deficit 200 -> 10 ticks
        let c1 = buffers.add_consumer(1000, 200, TPC_10, STEAM);
        buffers.attach_consumer(c0, FluidNetworkId(0), &[0]);
        buffers.attach_consumer(c1, FluidNetworkId(0), &[0]);
        // Both take 10 ticks at 100%
        let result = buffers.predict_fill_ticks(&[c0, c1], &[FLUID_SCALE]);
        assert_eq!(result, Some(10));

        // Pre-fill c0 to 50 -> deficit 50 -> 5 ticks. c1 still 10 ticks.
        buffers.consumer_levels[c0.idx()] = 50;
        let result = buffers.predict_fill_ticks(&[c0, c1], &[FLUID_SCALE]);
        assert_eq!(result, Some(10)); // max(5, 10)
    }

    #[test]
    fn predict_fill_ticks_no_network_returns_none() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        let result = buffers.predict_fill_ticks(&[id], &[FLUID_SCALE]);
        assert_eq!(result, None);
    }

    // =========================================================================
    // Producer Buffer Tests
    // =========================================================================

    #[test]
    fn add_producer_creates_empty_buffer() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        assert_eq!(buffers.producer_level(id), 0);
        assert_eq!(buffers.producer_capacity(id), 500);
        assert_eq!(buffers.producer_fluid_type(id), WATER);
        assert_eq!(buffers.producer_count(), 1);
    }

    #[test]
    fn producer_has_space_check() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        assert!(buffers.producer_has_space(id, 500));
        assert!(!buffers.producer_has_space(id, 501));

        buffers.producer_levels[id.idx()] = 300;
        assert!(buffers.producer_has_space(id, 200));
        assert!(!buffers.producer_has_space(id, 201));
    }

    #[test]
    fn deposit_to_producer_succeeds() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        assert!(buffers.deposit_to_producer(id, 200));
        assert_eq!(buffers.producer_level(id), 200);

        assert!(buffers.deposit_to_producer(id, 300));
        assert_eq!(buffers.producer_level(id), 500);
    }

    #[test]
    fn deposit_to_producer_fails_when_full() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        assert!(buffers.deposit_to_producer(id, 500));
        assert!(!buffers.deposit_to_producer(id, 1));
        assert_eq!(buffers.producer_level(id), 500); // Unchanged
    }

    // =========================================================================
    // Proportional Drain Tests
    // =========================================================================

    #[test]
    fn sum_producer_levels_by_network_basic() {
        let mut buffers = FluidBufferArrays::new();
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
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        let _p1 = buffers.add_producer(500, 0, WATER); // empty
        let p2 = buffers.add_producer(500, 0, WATER); // no network
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(_p1, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 100);
        buffers.producer_levels[p2.idx()] = 50;

        let mut totals = vec![0u64; 1];
        buffers.sum_producer_levels_by_network(&mut totals);
        assert_eq!(totals, vec![100]); // only p0 counted
    }

    #[test]
    fn sum_producer_levels_accumulates_same_network() {
        let mut buffers = FluidBufferArrays::new();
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
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        let p1 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 100);
        buffers.deposit_to_producer(p1, 200);

        // All 300 accepted by network
        let mut accepted = vec![300u64];
        let mut remaining_total = vec![300u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        // All fluid drained
        assert_eq!(buffers.producer_level(p0), 0);
        assert_eq!(buffers.producer_level(p1), 0);
        assert_eq!(accepted[0], 0);
    }

    #[test]
    fn proportional_drain_partial_acceptance() {
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        let p1 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 100);
        buffers.deposit_to_producer(p1, 200);

        // Only 150 of 300 accepted (50% acceptance)
        let mut accepted = vec![150u64];
        let mut remaining_total = vec![300u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        // p0: share = 150 * 100 / 300 = 50. Level: 100 - 50 = 50
        assert_eq!(buffers.producer_level(p0), 50);
        // p1: share = 100 * 200 / 200 = 100. Level: 200 - 100 = 100
        assert_eq!(buffers.producer_level(p1), 100);
        assert_eq!(accepted[0], 0);
    }

    #[test]
    fn proportional_drain_zero_acceptance_preserves_levels() {
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 200);

        // Network full, nothing accepted
        let mut accepted = vec![0u64];
        let mut remaining_total = vec![200u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        assert_eq!(buffers.producer_level(p0), 200); // unchanged
    }

    #[test]
    fn proportional_drain_fires_wake_threshold() {
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        let factory = FactoryId::new(7, 0);
        buffers.register_producer_owner(p0, factory);
        buffers.deposit_to_producer(p0, 400);
        // Need 200 space to wake. Currently space = 100.
        buffers.set_producer_wake_threshold(p0, 200);

        // Drain 300 of 400 -> level becomes 100, space becomes 400 >= 200
        let mut accepted = vec![300u64];
        let mut remaining_total = vec![400u64];
        let mut woken = Vec::new();
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |fid| {
            woken.push(fid);
        });

        assert_eq!(buffers.producer_level(p0), 100);
        assert_eq!(woken, vec![factory]);
        // Threshold cleared after firing
        assert!(!buffers.producer_has_wake_threshold(p0));
    }

    #[test]
    fn proportional_drain_skips_no_network() {
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        buffers.producer_levels[p0.idx()] = 100;

        let mut accepted = vec![100u64];
        let mut remaining_total = vec![100u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        // Level unchanged since no network
        assert_eq!(buffers.producer_level(p0), 100);
    }

    #[test]
    fn proportional_drain_does_not_fire_when_space_insufficient() {
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        let factory = FactoryId::new(7, 0);
        buffers.register_producer_owner(p0, factory);
        buffers.deposit_to_producer(p0, 400);
        // Need 200 space to wake. Currently space = 100.
        buffers.set_producer_wake_threshold(p0, 200);

        // Drain only 50 -> level becomes 350, space becomes 150 < 200
        let mut accepted = vec![50u64];
        let mut remaining_total = vec![400u64];
        let mut woken = Vec::new();
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |fid| {
            woken.push(fid);
        });

        assert_eq!(buffers.producer_level(p0), 350);
        assert!(woken.is_empty());
        // Threshold still active
        assert!(buffers.producer_has_wake_threshold(p0));
    }

    #[test]
    fn proportional_drain_multi_network() {
        let mut buffers = FluidBufferArrays::new();
        // Network 0: two producers, fully accepted
        let p0 = buffers.add_producer(500, 0, WATER);
        let p1 = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.deposit_to_producer(p0, 100);
        buffers.deposit_to_producer(p1, 200);

        // Network 1: one producer, partially accepted (50 of 300)
        let p2 = buffers.add_producer(500, 0, STEAM);
        buffers.attach_producer(p2, FluidNetworkId(1));
        buffers.deposit_to_producer(p2, 300);

        let mut accepted = vec![300u64, 50u64];
        let mut remaining_total = vec![300u64, 300u64];
        buffers.apply_proportional_drain(&mut accepted, &mut remaining_total, |_| {});

        // Network 0: fully drained
        assert_eq!(buffers.producer_level(p0), 0);
        assert_eq!(buffers.producer_level(p1), 0);
        assert_eq!(accepted[0], 0);

        // Network 1: 50 of 300 drained -> level 250
        assert_eq!(buffers.producer_level(p2), 250);
        assert_eq!(accepted[1], 0);
    }

    // =========================================================================
    // Wake Threshold Tests
    // =========================================================================

    #[test]
    fn consumer_wake_threshold_default_is_none() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        assert!(!buffers.consumer_has_wake_threshold(id));
    }

    #[test]
    fn consumer_wake_threshold_set_and_clear() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);

        buffers.set_consumer_wake_threshold(id, 100);
        assert!(buffers.consumer_has_wake_threshold(id));

        buffers.clear_consumer_wake_threshold(id);
        assert!(!buffers.consumer_has_wake_threshold(id));
    }

    #[test]
    fn producer_wake_threshold_default_is_none() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        assert!(!buffers.producer_has_wake_threshold(id));
    }

    #[test]
    fn producer_wake_threshold_set_and_clear() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        buffers.set_producer_wake_threshold(id, 200);
        assert!(buffers.producer_has_wake_threshold(id));

        buffers.clear_producer_wake_threshold(id);
        assert!(!buffers.producer_has_wake_threshold(id));
    }

    #[test]
    fn consumer_threshold_clamps_sentinel_value() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);

        // u16::MAX is the THRESHOLD_NONE sentinel — must be clamped to u16::MAX - 1
        buffers.set_consumer_wake_threshold(id, u16::MAX);
        assert!(buffers.consumer_has_wake_threshold(id));
    }

    #[test]
    fn producer_threshold_clamps_sentinel_value() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));

        // u16::MAX is the THRESHOLD_NONE sentinel — must be clamped to u16::MAX - 1
        buffers.set_producer_wake_threshold(id, u16::MAX);
        assert!(buffers.producer_has_wake_threshold(id));
    }

    #[test]
    fn producer_owner_registration() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        assert!(buffers.producer_owner(id).is_none());

        let factory = FactoryId::new(42, 0);
        buffers.register_producer_owner(id, factory);
        assert_eq!(buffers.producer_owner(id), Some(factory));
    }

    #[test]
    fn deactivate_consumer_clears_threshold() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.set_consumer_wake_threshold(id, 100);

        buffers.deactivate_consumer(id);
        assert!(!buffers.consumer_has_wake_threshold(id));
    }

    #[test]
    fn deactivate_producer_clears_threshold() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        let factory = FactoryId::new(1, 0);
        buffers.register_producer_owner(id, factory);
        buffers.set_producer_wake_threshold(id, 100);

        buffers.deactivate_producer(id);
        assert!(!buffers.producer_has_wake_threshold(id));
        // Owner persists across deactivation (only cleared on tombstone)
        assert_eq!(buffers.producer_owner(id), Some(factory));
    }

    #[test]
    fn tombstone_producer_clears_threshold_and_owner() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(500, 0, WATER);
        buffers.attach_producer(id, FluidNetworkId(0));
        let factory = FactoryId::new(1, 0);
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
        let mut buffers = FluidBufferArrays::new();
        // capacity=500, vpc=200, level=0 → space=500 >= vpc=200
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));

        let drain_rates = vec![1024u64]; // 1 mB/tick in FLUID_SCALE
        assert_eq!(
            buffers.predict_drain_ticks(&[p0], &drain_rates),
            Some(0),
            "Producer with ample space should predict 0 ticks"
        );
    }

    #[test]
    fn predict_drain_ticks_one_producer_needs_drain() {
        let mut buffers = FluidBufferArrays::new();
        // capacity=500, vpc=200, level=400 → space=100 < vpc=200 → deficit=100
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.set_producer_level(p0, 400);

        // drain_rate = 50 * FLUID_SCALE = 51200 (50 mB/tick net drain)
        let drain_rates = vec![50 * FLUID_SCALE];
        // deficit=100, ticks = ceil(100 * 1024 / 51200) = ceil(2) = 2
        assert_eq!(buffers.predict_drain_ticks(&[p0], &drain_rates), Some(2),);
    }

    #[test]
    fn predict_drain_ticks_returns_max_across_producers() {
        let mut buffers = FluidBufferArrays::new();
        // p0: capacity=500, vpc=200, level=400 → deficit=100
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.set_producer_level(p0, 400);

        // p1: capacity=500, vpc=200, level=500 → deficit=200
        let p1 = buffers.add_producer(500, 200, STEAM);
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.set_producer_level(p1, 500);

        let drain_rates = vec![50 * FLUID_SCALE];
        // p0: ceil(100*1024/51200)=2, p1: ceil(200*1024/51200)=4 → max=4
        assert_eq!(
            buffers.predict_drain_ticks(&[p0, p1], &drain_rates),
            Some(4),
        );
    }

    #[test]
    fn predict_drain_ticks_no_network_returns_none() {
        let mut buffers = FluidBufferArrays::new();
        // Producer with no network
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.set_producer_level(p0, 400); // deficit=100

        let drain_rates = vec![50 * FLUID_SCALE];
        assert_eq!(
            buffers.predict_drain_ticks(&[p0], &drain_rates),
            None,
            "Producer with no network should return None"
        );
    }

    #[test]
    fn predict_drain_ticks_zero_drain_rate_returns_none() {
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.set_producer_level(p0, 400); // deficit=100

        let drain_rates = vec![0u64]; // no drain
        assert_eq!(
            buffers.predict_drain_ticks(&[p0], &drain_rates),
            None,
            "Zero drain rate should return None"
        );
    }

    #[test]
    fn predict_drain_ticks_fractional_rounds_up() {
        let mut buffers = FluidBufferArrays::new();
        // capacity=500, vpc=200, level=490 → deficit=190
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));
        buffers.set_producer_level(p0, 490);

        // drain_rate = 100 * FLUID_SCALE = 102400 (100 mB/tick)
        let drain_rates = vec![100 * FLUID_SCALE];
        // ticks = ceil(190 * 1024 / 102400) = ceil(1.9) = 2
        assert_eq!(buffers.predict_drain_ticks(&[p0], &drain_rates), Some(2),);
    }

    #[test]
    fn predict_drain_ticks_empty_slice_returns_zero() {
        let buffers = FluidBufferArrays::new();
        let drain_rates = vec![50 * FLUID_SCALE];
        assert_eq!(
            buffers.predict_drain_ticks(&[], &drain_rates),
            Some(0),
            "Empty producer slice should return Some(0)"
        );
    }

    #[test]
    fn predict_drain_ticks_mixed_needs_and_has_space() {
        let mut buffers = FluidBufferArrays::new();
        // p0: has space (level=0, capacity=500, vpc=200)
        let p0 = buffers.add_producer(500, 200, WATER);
        buffers.attach_producer(p0, FluidNetworkId(0));

        // p1: needs drain (level=450, capacity=500, vpc=200 → deficit=150)
        let p1 = buffers.add_producer(500, 200, STEAM);
        buffers.attach_producer(p1, FluidNetworkId(0));
        buffers.set_producer_level(p1, 450);

        let drain_rates = vec![50 * FLUID_SCALE];
        // p0: skip, p1: ceil(150*1024/51200) = ceil(3) = 3
        assert_eq!(
            buffers.predict_drain_ticks(&[p0, p1], &drain_rates),
            Some(3),
        );
    }

    // =========================================================================
    // Surplus Distribution Tests
    // =========================================================================

    #[test]
    fn distribute_surplus_fills_to_capacity() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(400, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.consumer_levels[id.idx()] = 300;

        let surplus = vec![200]; // 200 mB per consumer
        let mut totals = vec![0u64];
        buffers.distribute_surplus(&surplus, &mut totals, |_| {});

        assert_eq!(buffers.consumer_level(id), 400); // capped at capacity
        assert_eq!(totals[0], 100); // only 100 was actually distributed
    }

    #[test]
    fn distribute_surplus_equal_share() {
        let mut buffers = FluidBufferArrays::new();
        let c0 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(c0, FluidNetworkId(0), &[0]);
        let c1 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(c1, FluidNetworkId(0), &[0]);

        let surplus = vec![50]; // 50 mB per consumer
        let mut totals = vec![0u64];
        buffers.distribute_surplus(&surplus, &mut totals, |_| {});

        assert_eq!(buffers.consumer_level(c0), 50);
        assert_eq!(buffers.consumer_level(c1), 50);
        assert_eq!(totals[0], 100);
    }

    #[test]
    fn distribute_surplus_no_surplus_no_op() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.consumer_levels[id.idx()] = 500;

        let surplus = vec![0];
        let mut totals = vec![0u64];
        buffers.distribute_surplus(&surplus, &mut totals, |_| {});

        assert_eq!(buffers.consumer_level(id), 500);
        assert_eq!(totals[0], 0);
    }

    #[test]
    fn distribute_surplus_already_full() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.consumer_levels[id.idx()] = 1000;

        let surplus = vec![100];
        let mut totals = vec![0u64];
        buffers.distribute_surplus(&surplus, &mut totals, |_| {});

        assert_eq!(buffers.consumer_level(id), 1000);
        assert_eq!(totals[0], 0);
    }

    #[test]
    fn distribute_surplus_fires_wake_threshold() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(id, FluidNetworkId(0), &[0]);
        buffers.consumer_levels[id.idx()] = 50;
        let factory_id = FactoryId::new(0, 0);
        buffers.register_consumer_owner(id, factory_id);
        buffers.set_consumer_wake_threshold(id, 100);

        let surplus = vec![100]; // fills to 150, crossing threshold of 100
        let mut totals = vec![0u64];
        let mut woken = Vec::new();
        buffers.distribute_surplus(&surplus, &mut totals, |fid| woken.push(fid));

        assert_eq!(buffers.consumer_level(id), 150);
        assert_eq!(totals[0], 100);
        assert_eq!(woken.len(), 1);
        assert_eq!(woken[0], factory_id);
    }

    #[test]
    fn count_consumers_by_network_basic() {
        let mut buffers = FluidBufferArrays::new();
        let c0 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(c0, FluidNetworkId(0), &[0]);
        let c1 = buffers.add_consumer(1000, VPC_10, TPC_10, WATER);
        buffers.attach_consumer(c1, FluidNetworkId(0), &[0]);
        let c2 = buffers.add_consumer(1000, VPC_10, TPC_10, STEAM);
        buffers.attach_consumer(c2, FluidNetworkId(1), &[0, 0]);

        let mut counts = vec![0u32; 2];
        buffers.count_consumers_by_network(&mut counts);
        assert_eq!(counts[0], 2);
        assert_eq!(counts[1], 1);
    }
}
