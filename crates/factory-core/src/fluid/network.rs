//! Fluid network with conserved pool and satisfaction-based distribution.
//!
//! Fluid networks track production and consumption rates, computing a satisfaction
//! ratio (0-1024, where 1024 = 100%). Unlike power networks, fluids are conserved:
//! the network maintains a pool that accumulates and depletes over time.
//!
//! # Three Satisfaction Regimes
//!
//! 1. **Pool draining** (pool > 0, consumption > production): satisfaction = 100%.
//!    Consumers get full demand. Pool depletes at (consumption - production) per tick.
//!
//! 2. **Pool empty** (pool = 0, consumption > production): satisfaction = production/consumption.
//!    Same brownout formula as power. Pool stays at 0.
//!
//! 3. **Pool filling** (production >= consumption): satisfaction = 100%.
//!    Pool grows at (production - consumption) per tick, capped at capacity.
//!
//! # Cumulative Delivery Counter
//!
//! Like power's `power_delivered`, fluid uses `fluid_delivered` for lazy evaluation.
//! Consumer buffers compute their fill via: `network.fluid_delivered(tick) - last_observed`.
//! The counter is flushed at the old satisfaction rate before recalculation.

use super::FluidFlushResult;
use factory_types::{FluidRate, FluidType, FluidVolume, Ticks};
use rkyv::with::{AtomicLoad, Relaxed};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

/// Scale factor for satisfaction ratio (1024 = 100%).
///
/// Must be a power of two so the compiler lowers multiplies/divides to
/// shifts and masks — no actual division in the hot path.
pub const FLUID_SCALE: u64 = 1024;

/// Satisfaction regime of a fluid network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum FluidRegime {
    /// Pool > 0, consumption > production. Satisfaction = 100%, pool draining.
    PoolDraining,
    /// Pool = 0, consumption > production. Satisfaction = production/consumption.
    PoolEmpty,
    /// Production >= consumption. Satisfaction = 100%, pool filling (or stable).
    PoolFilling,
}

/// A fluid network with conservation-based pool mechanics.
///
/// Networks are created without a fluid type. The type is set lazily when the
/// first consumer or producer buffer is attached. Once set, only buffers of
/// the same type may attach. The type can be reset via [`FluidNetwork::flush`],
/// which also drains the pool.
///
/// The network only recalculates satisfaction when production or consumption
/// changes (dirty flag), making steady-state operation zero-cost.
#[derive(Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FluidNetwork {
    /// The fluid type this network carries, or `None` if untyped.
    /// Set on first attach, cleared on flush.
    fluid_type: Option<FluidType>,

    /// Current simulation tick (for lazy evaluation).
    current_tick: Ticks,

    // === Pool (conserved stock) ===
    /// Current volume of fluid in the shared pool (mB).
    /// Atomic for concurrent deposit/withdraw from multiple segments.
    #[rkyv(with = AtomicLoad<Relaxed>)]
    pool_level: AtomicU32,

    /// Maximum pool capacity (mB). Sum of all tank capacities on this network.
    pool_capacity: FluidVolume,

    // === Passive Production ===
    /// Passive fluid production rate in scaled units (mB/tick × FLUID_SCALE).
    /// Stored as u64 internally because the scaled value can exceed u32 for
    /// high-rate sources (e.g., 4M mB/tick × 1024 > u32::MAX).
    passive_production: u64,

    // === Online Tracking (atomics for concurrent segment access) ===
    /// Online production rate in scaled units (mB/tick × FLUID_SCALE).
    /// Updated atomically by factories when they start/end production cycles.
    #[rkyv(with = AtomicLoad<Relaxed>)]
    online_production: AtomicU64,

    /// Online consumption rate in scaled units (mB/tick × FLUID_SCALE).
    /// Updated atomically by factories when they start/end consumption cycles.
    #[rkyv(with = AtomicLoad<Relaxed>)]
    online_consumption: AtomicU64,

    /// Fractional mB accumulator for pool updates. Always in [0, FLUID_SCALE).
    /// When scaled rates don't divide evenly into whole mB, this tracks the
    /// sub-mB remainder so no fluid is lost over time.
    pool_remainder: u16,

    // === Satisfaction & Lazy Eval ===
    /// Current satisfaction ratio (0-1024, where 1024 = 100%).
    current_satisfaction: u64,

    /// Previous satisfaction (for detecting transitions).
    previous_satisfaction: u64,

    /// Cumulative fluid delivery units: sum of (satisfaction × ticks) over time.
    /// Consumer buffers compute their fill via: current - last_observed.
    fluid_delivered: u64,

    /// Tick when fluid_delivered was last updated.
    last_delivery_tick: Ticks,

    // === Regime Tracking ===
    /// Current satisfaction regime.
    current_regime: FluidRegime,

    /// Predicted tick when the next regime transition will occur.
    /// `None` if regime is stable (e.g., filling with no capacity limit, or empty with no production).
    regime_transition_tick: Option<Ticks>,

    // === Drain Rate Tracking ===
    /// Snapshotted pool drain rate from the previous update() call.
    previous_drain_rate: u64,

    /// Snapshotted pool drain rate from the current update() call.
    current_drain_rate: u64,

    // === Passive Stall Tracking ===
    /// True when passive sources are stalled (pool at capacity and passive > consumption).
    passive_stalled: bool,

    // === Dirty Flag ===
    /// Set when production or consumption changes.
    /// Atomic because report_*_online/offline use &self.
    /// Recalculation only happens in update() when this is set.
    #[rkyv(with = AtomicLoad<Relaxed>)]
    dirty: AtomicBool,
}

impl Default for FluidNetwork {
    fn default() -> Self {
        Self::new()
    }
}

impl FluidNetwork {
    /// Creates a new empty fluid network with no fluid type.
    ///
    /// The type is set lazily when the first consumer or producer is attached.
    pub fn new() -> Self {
        Self {
            fluid_type: None,
            current_tick: 0,
            pool_level: AtomicU32::new(0),
            pool_capacity: 0,
            passive_production: 0,
            online_production: AtomicU64::new(0),
            online_consumption: AtomicU64::new(0),
            pool_remainder: 0,
            current_satisfaction: 0,
            previous_satisfaction: 0,
            fluid_delivered: 0,
            last_delivery_tick: 0,
            current_regime: FluidRegime::PoolFilling,
            regime_transition_tick: None,
            previous_drain_rate: 0,
            current_drain_rate: 0,
            passive_stalled: false,
            dirty: AtomicBool::new(true), // Start dirty to ensure first update() recalculates
        }
    }

    // === Fluid Type ===

    /// Returns the fluid type this network carries, or `None` if untyped.
    pub fn fluid_type(&self) -> Option<FluidType> {
        self.fluid_type
    }

    /// Sets the fluid type for an untyped network.
    ///
    /// Called internally when the first consumer or producer is attached.
    /// Panics if the network already has a different type (invariant violation).
    pub fn set_fluid_type(&mut self, fluid_type: FluidType) {
        match self.fluid_type {
            None => self.fluid_type = Some(fluid_type),
            Some(existing) => {
                assert_eq!(
                    existing, fluid_type,
                    "set_fluid_type called with {fluid_type} but network already has type {existing}"
                );
            }
        }
    }

    // === Pool Queries ===

    /// Returns the current pool level (mB).
    pub fn pool_level(&self) -> FluidVolume {
        self.pool_level.load(Ordering::Acquire)
    }

    /// Returns the maximum pool capacity (mB).
    pub fn pool_capacity(&self) -> FluidVolume {
        self.pool_capacity
    }

    /// Returns the current satisfaction regime.
    pub fn regime(&self) -> FluidRegime {
        self.current_regime
    }

    /// Returns the predicted tick for the next regime transition, if any.
    pub fn regime_transition_tick(&self) -> Option<Ticks> {
        self.regime_transition_tick
    }

    // === Tank Capacity Management ===

    /// Adds tank capacity to the network's pool.
    pub fn add_tank_capacity(&mut self, capacity: FluidVolume) {
        self.pool_capacity = self.pool_capacity.saturating_add(capacity);
    }

    /// Removes tank capacity from the network's pool.
    ///
    /// If this reduces capacity below current pool level,
    /// pool level is clamped to the new capacity.
    pub fn remove_tank_capacity(&mut self, capacity: FluidVolume) {
        self.pool_capacity = self.pool_capacity.saturating_sub(capacity);
        // Clamp pool level to new capacity
        let level = self.pool_level.load(Ordering::Acquire);
        if level > self.pool_capacity {
            self.pool_level.store(self.pool_capacity, Ordering::Release);
        }
    }

    /// Adds fluid directly to the pool (e.g., tank with initial contents).
    ///
    /// Clamped to pool capacity. Returns the amount actually added.
    pub fn add_fluid(&mut self, amount: FluidVolume) -> FluidVolume {
        let level = self.pool_level.load(Ordering::Acquire);
        let space = self.pool_capacity.saturating_sub(level);
        let added = amount.min(space);
        if added > 0 {
            self.pool_level.store(level + added, Ordering::Release);
            // Mark dirty when pool crosses from empty to non-empty so
            // satisfaction is recalculated on the next update.
            if level == 0 {
                self.dirty.store(true, Ordering::Release);
            }
        }
        added
    }

    /// Sets the pool level directly.
    ///
    /// Used during network splits to distribute pool contents.
    /// Clamped to pool capacity.
    pub fn set_pool_level(&mut self, level: FluidVolume) {
        let clamped = level.min(self.pool_capacity);
        self.pool_level.store(clamped, Ordering::Release);
    }

    // === Passive Source Management ===

    /// Adds a passive fluid source to the network.
    ///
    /// Passive sources produce fluid continuously at a fixed rate (mB/tick).
    /// Stored internally in scaled units (mB/tick × FLUID_SCALE).
    pub fn add_passive_source(&mut self, rate: FluidRate) {
        self.passive_production += rate as u64 * FLUID_SCALE;
        self.dirty.store(true, Ordering::Release);
    }

    /// Removes a passive fluid source from the network.
    pub fn remove_passive_source(&mut self, rate: FluidRate) {
        self.passive_production = self
            .passive_production
            .saturating_sub(rate as u64 * FLUID_SCALE);
        self.dirty.store(true, Ordering::Release);
    }

    /// Returns the passive production rate (mB/tick), unscaled for external use.
    pub fn passive_production(&self) -> FluidRate {
        (self.passive_production / FLUID_SCALE) as FluidRate
    }

    // === Update ===

    /// Updates the fluid network for the current tick.
    ///
    /// Advances the pool level by the net production/consumption rate, detects
    /// regime transitions, and recalculates satisfaction if dirty or if the pool
    /// crosses a boundary (empty↔non-empty) that changes the satisfaction regime.
    ///
    /// Call this once per tick during the fluid phase.
    pub fn update(&mut self, current_tick: Ticks) {
        self.previous_satisfaction = self.current_satisfaction;
        self.previous_drain_rate = self.current_drain_rate;
        self.current_tick = current_tick;

        // Track pool state before advancing
        let pool_was_empty = self.pool_level.load(Ordering::Acquire) == 0;

        // Always advance pool level by net rate (even when not dirty,
        // because the pool is physical and must be tracked continuously)
        self.update_pool();

        // Check if pool crossed a boundary that changes satisfaction regime
        let pool_is_empty = self.pool_level.load(Ordering::Acquire) == 0;
        let pool_boundary_crossed = pool_was_empty != pool_is_empty;

        if self.dirty.load(Ordering::Acquire) || pool_boundary_crossed {
            self.recalculate_satisfaction();
            self.dirty.store(false, Ordering::Release);
        }

        // Detect and predict regime transitions
        self.update_regime();

        // Snapshot drain rate for transition detection
        self.current_drain_rate = self.pool_net_drain_rate();

        // Track passive stall: pool at capacity and passive production exceeds consumption
        let pool = self.pool_level.load(Ordering::Acquire);
        self.passive_stalled = pool >= self.pool_capacity
            && self.passive_production > self.online_consumption.load(Ordering::Acquire);
    }

    /// Forces satisfaction recalculation if the network is dirty, without
    /// advancing the pool or changing tick state.
    ///
    /// Use this after topology mutations (merge/split) to ensure
    /// `satisfaction()` reflects transferred production/consumption before
    /// the next tick. Does nothing if the network isn't dirty.
    pub fn flush_satisfaction(&mut self) {
        if self.dirty.load(Ordering::Acquire) {
            self.recalculate_satisfaction();
            self.dirty.store(false, Ordering::Release);
        }
    }

    // === Satisfaction Queries ===

    /// Returns the current satisfaction ratio (0-1024, where 1024 = 100%).
    pub fn satisfaction(&self) -> u64 {
        self.current_satisfaction
    }

    /// Returns true if satisfaction increased since the last update.
    ///
    /// Used to wake mid-cycle factories when fluid conditions improve.
    pub fn satisfaction_increased(&self) -> bool {
        self.current_satisfaction > self.previous_satisfaction
    }

    /// Returns true if satisfaction changed since the last update.
    ///
    /// Used for client cache sync — need to sync even when satisfaction decreases.
    pub fn satisfaction_changed(&self) -> bool {
        self.previous_satisfaction != self.current_satisfaction
    }

    /// Returns true if the pool drain rate transitioned from 0 to >0.
    ///
    /// Used to wake producer-blocked factories when consumers come online.
    /// Without this, a producer sleeping with drain_rate=0 would never be
    /// woken because `satisfaction_increased` only covers the consumer side.
    pub fn drain_rate_became_positive(&self) -> bool {
        self.previous_drain_rate == 0 && self.current_drain_rate > 0
    }

    /// Returns the previous satisfaction ratio (before the last update).
    pub fn previous_satisfaction(&self) -> u64 {
        self.previous_satisfaction
    }

    // === Cumulative Delivery Counter ===

    /// Returns cumulative fluid delivery units up to the given tick.
    ///
    /// This is a pure query — it computes the value without mutating state.
    /// The actual "committing" only happens in `recalculate_satisfaction()`
    /// when the satisfaction rate changes (to lock in delivery at the old rate).
    ///
    /// Consumer buffers compute their fill via:
    /// `network.fluid_delivered(tick) - buffer.last_observed_delivery`.
    ///
    /// Units: satisfaction × ticks (so 1024 × 100 ticks = 102400 units = 100 effective ticks).
    pub fn fluid_delivered(&self, current_tick: Ticks) -> u64 {
        let elapsed = current_tick.saturating_sub(self.last_delivery_tick);
        self.fluid_delivered + self.current_satisfaction * elapsed as u64
    }

    // === Production Rate Queries ===

    /// Returns the total production rate (passive + online factory production).
    /// Returns total production rate (mB/tick), unscaled for external use.
    pub fn total_production(&self) -> FluidRate {
        ((self.passive_production + self.online_production.load(Ordering::Acquire)) / FLUID_SCALE)
            as FluidRate
    }

    /// Returns the online production rate (mB/tick), unscaled for external use.
    pub fn online_production(&self) -> FluidRate {
        (self.online_production.load(Ordering::Acquire) / FLUID_SCALE) as FluidRate
    }

    /// Returns the online consumption rate (mB/tick), unscaled for external use.
    pub fn online_consumption(&self) -> FluidRate {
        (self.online_consumption.load(Ordering::Acquire) / FLUID_SCALE) as FluidRate
    }

    /// Returns the raw scaled online production rate (for internal transfer).
    pub(crate) fn online_production_raw(&self) -> u64 {
        self.online_production.load(Ordering::Acquire)
    }

    /// Returns the raw scaled online consumption rate (for internal transfer).
    pub(crate) fn online_consumption_raw(&self) -> u64 {
        self.online_consumption.load(Ordering::Acquire)
    }

    /// Returns the per-tick mB surplus of passive production over consumption.
    ///
    /// Zero when passive production <= consumption. Used by `fluid_flow_phase()`
    /// to reserve pool space for passive deposits, giving passive sources priority
    /// over factory-based producers.
    pub fn passive_surplus_per_tick(&self) -> u64 {
        let consumption = self.online_consumption.load(Ordering::Acquire);
        self.passive_production.saturating_sub(consumption) / FLUID_SCALE
    }

    /// Returns true if passive sources are stalled (pool at capacity with surplus).
    pub fn passive_stalled(&self) -> bool {
        self.passive_stalled
    }

    /// Returns the net pool drain rate in FLUID_SCALE units (raw, not divided).
    ///
    /// Positive when consumption exceeds production (pool is draining).
    /// Zero when production meets or exceeds consumption (pool is filling/stable).
    /// Used by segments to predict when producer buffers will have space.
    pub fn pool_net_drain_rate(&self) -> u64 {
        let consumption = self.online_consumption.load(Ordering::Acquire);
        let production = self.passive_production + self.online_production.load(Ordering::Acquire);
        consumption.saturating_sub(production)
    }

    // === Online Production Reporting (for producer factories) ===

    /// Called by producer factories when they start a cycle.
    ///
    /// IMPORTANT: Takes &self (not &mut self) — atomics don't need mutable borrow.
    /// This allows multiple segments to update the same network concurrently.
    pub fn report_production_online(&self, rate: u64) {
        self.online_production.fetch_add(rate, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
    }

    /// Called by producer factories when they go idle.
    ///
    /// IMPORTANT: Takes &self (not &mut self) for concurrent segment access.
    pub fn report_production_offline(&self, rate: u64) {
        self.online_production.fetch_sub(rate, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
    }

    // === Online Consumption Reporting (for consumer factories) ===

    /// Called by consumer factories when they start a cycle.
    ///
    /// IMPORTANT: Takes &self (not &mut self) — atomics don't need mutable borrow.
    /// This allows multiple segments to update the same network concurrently.
    pub fn report_consumption_online(&self, rate: u64) {
        self.online_consumption.fetch_add(rate, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
    }

    /// Called by consumer factories when they go idle.
    ///
    /// IMPORTANT: Takes &self (not &mut self) for concurrent segment access.
    pub fn report_consumption_offline(&self, rate: u64) {
        self.online_consumption.fetch_sub(rate, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
    }

    // === Pool Operations (atomic for concurrent segment access) ===

    /// Deposits fluid into the network pool.
    ///
    /// Uses atomic CAS to support concurrent deposits from multiple segments.
    /// Returns the amount of overflow (fluid that couldn't fit).
    pub fn deposit(&self, amount: FluidVolume) -> FluidVolume {
        if amount == 0 {
            return 0;
        }
        loop {
            let current = self.pool_level.load(Ordering::Acquire);
            let space = self.pool_capacity.saturating_sub(current);
            let accepted = amount.min(space);
            let new_level = current + accepted;

            match self.pool_level.compare_exchange_weak(
                current,
                new_level,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return amount - accepted,
                Err(_) => continue, // Retry on contention
            }
        }
    }

    /// Withdraws fluid from the network pool.
    ///
    /// Uses atomic CAS to support concurrent withdrawals from multiple segments.
    /// Returns the amount actually withdrawn (may be less than requested if pool low).
    pub fn withdraw(&self, amount: FluidVolume) -> FluidVolume {
        if amount == 0 {
            return 0;
        }
        loop {
            let current = self.pool_level.load(Ordering::Acquire);
            let withdrawn = amount.min(current);
            let new_level = current - withdrawn;

            match self.pool_level.compare_exchange_weak(
                current,
                new_level,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return withdrawn,
                Err(_) => continue, // Retry on contention
            }
        }
    }

    // === Flush ===

    /// Returns true if the network has any online production or consumption.
    pub fn is_in_use(&self) -> bool {
        self.online_production.load(Ordering::Acquire) > 0
            || self.online_consumption.load(Ordering::Acquire) > 0
    }

    /// Flushes the network: drains the pool and resets the fluid type.
    ///
    /// Tank capacity and passive source rates are retained (infrastructure stays).
    /// The caller must detach all consumers/producers before flushing.
    ///
    /// Returns the fluid type and volume that were displaced.
    pub fn flush(&mut self) -> FluidFlushResult {
        let fluid_type = self.fluid_type.take();
        let volume = self.pool_level.load(Ordering::Acquire);
        self.pool_level.store(0, Ordering::Release);
        self.pool_remainder = 0;
        self.current_satisfaction = 0;
        self.previous_satisfaction = 0;
        self.fluid_delivered = 0;
        self.last_delivery_tick = self.current_tick;
        self.current_regime = FluidRegime::PoolFilling;
        self.regime_transition_tick = None;
        self.previous_drain_rate = 0;
        self.current_drain_rate = 0;
        self.passive_stalled = false;
        self.dirty.store(true, Ordering::Release);
        FluidFlushResult { fluid_type, volume }
    }

    // === Statistics ===

    /// Returns statistics for this fluid network.
    pub fn stats(&self) -> FluidNetworkStats {
        FluidNetworkStats {
            fluid_type: self.fluid_type,
            satisfaction: self.current_satisfaction,
            pool_level: self.pool_level.load(Ordering::Acquire),
            pool_capacity: self.pool_capacity,
            production: self.total_production(),
            consumption: self.online_consumption(),
            regime: self.current_regime,
            passive_stalled: self.passive_stalled,
        }
    }

    // === Internal ===

    /// Recalculates satisfaction from production, consumption, and pool state.
    ///
    /// Before changing satisfaction, flushes pending delivery at the old rate.
    /// This ensures exact accounting for lazy consumer buffer evaluation.
    fn recalculate_satisfaction(&mut self) {
        // Flush pending delivery at OLD rate before changing satisfaction
        let elapsed = self.current_tick.saturating_sub(self.last_delivery_tick);
        if elapsed > 0 {
            self.fluid_delivered += self.current_satisfaction * elapsed as u64;
            self.last_delivery_tick = self.current_tick;
        }

        let total_prod = self.passive_production + self.online_production.load(Ordering::Acquire);
        let total_cons = self.online_consumption.load(Ordering::Acquire);
        let pool = self.pool_level.load(Ordering::Acquire);

        if total_cons == 0 {
            // No active consumption
            self.current_satisfaction = if total_prod > 0 || pool > 0 {
                FLUID_SCALE
            } else {
                0 // Empty network
            };
        } else if pool > 0 || total_prod >= total_cons {
            // Pool has fluid, or production meets/exceeds consumption
            self.current_satisfaction = FLUID_SCALE;
        } else {
            // Pool empty and consumption exceeds production: brownout
            self.current_satisfaction = ((total_prod * FLUID_SCALE) / total_cons).min(FLUID_SCALE);
        }
    }

    /// Advances pool level by the net production/consumption rate.
    ///
    /// Only passive production contributes to the rate-based pool update.
    /// Factory (online) production enters the pool via `fluid_flow_phase`
    /// deposits — including it here would double-count those mB.
    ///
    /// Rates are in scaled units (mB/tick × FLUID_SCALE). The fractional
    /// `pool_remainder` accumulates sub-mB amounts so no fluid is lost to
    /// integer truncation over time.
    fn update_pool(&mut self) {
        let total_prod = self.passive_production;
        let total_cons = self.online_consumption.load(Ordering::Acquire);
        let current_level = self.pool_level.load(Ordering::Acquire) as u64;

        // Net flow in scaled units + fractional remainder from last tick
        let net_scaled = total_prod as i64 - total_cons as i64;
        let accum = self.pool_remainder as i64 + net_scaled;

        // Extract whole mB (floor division) and non-negative remainder
        let whole_mb = accum.div_euclid(FLUID_SCALE as i64);
        self.pool_remainder = accum.rem_euclid(FLUID_SCALE as i64) as u16;

        let new_level = if whole_mb >= 0 {
            let unclamped = current_level + whole_mb as u64;
            if unclamped > self.pool_capacity as u64 {
                // Overflow clamped: discard fractional remainder to prevent
                // phantom credit when flow reverses.
                self.pool_remainder = 0;
                self.pool_capacity
            } else {
                unclamped as FluidVolume
            }
        } else {
            let abs_drain = whole_mb.unsigned_abs();
            if abs_drain > current_level {
                // Underflow clamped: discard fractional remainder to prevent
                // phantom debt when flow reverses.
                self.pool_remainder = 0;
                0
            } else {
                (current_level - abs_drain) as FluidVolume
            }
        };

        self.pool_level.store(new_level, Ordering::Release);
    }

    /// Updates regime tracking and predicts next transition.
    ///
    /// Rates are in scaled units. To convert a pool amount (mB) into ticks
    /// at a given scaled rate: `ticks = pool_mB * FLUID_SCALE / rate_scaled`.
    fn update_regime(&mut self) {
        let total_prod = self.passive_production + self.online_production.load(Ordering::Acquire);
        let total_cons = self.online_consumption.load(Ordering::Acquire);
        let pool = self.pool_level.load(Ordering::Acquire);

        if total_prod >= total_cons {
            self.current_regime = FluidRegime::PoolFilling;
            if pool < self.pool_capacity && total_prod > total_cons {
                // Predict when pool reaches capacity (widen to u64 for FLUID_SCALE arithmetic)
                let remaining = (self.pool_capacity - pool) as u64;
                let net = total_prod - total_cons;
                self.regime_transition_tick =
                    Some(self.current_tick + (remaining * FLUID_SCALE / net) as Ticks);
            } else {
                self.regime_transition_tick = None;
            }
        } else if pool > 0 {
            self.current_regime = FluidRegime::PoolDraining;
            let net_drain = total_cons - total_prod;
            self.regime_transition_tick =
                Some(self.current_tick + (pool as u64 * FLUID_SCALE / net_drain) as Ticks);
        } else {
            self.current_regime = FluidRegime::PoolEmpty;
            self.regime_transition_tick = None;
        }
    }
}

/// Statistics for a fluid network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FluidNetworkStats {
    /// The fluid type this network carries, or `None` if untyped.
    pub fluid_type: Option<FluidType>,
    /// Satisfaction ratio (0-1024, where 1024 = 100%).
    pub satisfaction: u64,
    /// Current pool level (mB).
    pub pool_level: FluidVolume,
    /// Maximum pool capacity (mB).
    pub pool_capacity: FluidVolume,
    /// Current production rate (passive + online factories).
    pub production: FluidRate,
    /// Current consumption rate (online consumer factories).
    pub consumption: FluidRate,
    /// Current satisfaction regime.
    pub regime: FluidRegime,
    /// True when passive sources are stalled (pool at capacity with surplus).
    pub passive_stalled: bool,
}

impl FluidNetworkStats {
    /// Returns satisfaction as a percentage (0.0 to 1.0).
    pub fn satisfaction_percent(&self) -> f32 {
        self.satisfaction as f32 / FLUID_SCALE as f32
    }

    /// Returns true if the network has full fluid supply (satisfaction >= 100%).
    pub fn is_full_supply(&self) -> bool {
        self.satisfaction >= FLUID_SCALE
    }

    /// Returns the pool fill ratio (0.0 to 1.0).
    pub fn pool_fill_ratio(&self) -> f32 {
        if self.pool_capacity == 0 {
            return 0.0;
        }
        self.pool_level as f32 / self.pool_capacity as f32
    }
}

impl Clone for FluidNetwork {
    fn clone(&self) -> Self {
        Self {
            fluid_type: self.fluid_type,
            current_tick: self.current_tick,
            pool_level: AtomicU32::new(self.pool_level.load(Ordering::Relaxed)),
            pool_capacity: self.pool_capacity,
            passive_production: self.passive_production,
            online_production: AtomicU64::new(self.online_production.load(Ordering::Relaxed)),
            online_consumption: AtomicU64::new(self.online_consumption.load(Ordering::Relaxed)),
            pool_remainder: self.pool_remainder,
            current_satisfaction: self.current_satisfaction,
            previous_satisfaction: self.previous_satisfaction,
            fluid_delivered: self.fluid_delivered,
            last_delivery_tick: self.last_delivery_tick,
            current_regime: self.current_regime,
            regime_transition_tick: self.regime_transition_tick,
            previous_drain_rate: self.previous_drain_rate,
            current_drain_rate: self.current_drain_rate,
            passive_stalled: self.passive_stalled,
            dirty: AtomicBool::new(self.dirty.load(Ordering::Relaxed)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WATER: FluidType = 1;

    // =========================================================================
    // Basic Network State Tests
    // =========================================================================

    #[test]
    fn empty_network_has_zero_satisfaction() {
        let mut network = FluidNetwork::new();
        network.update(1);
        assert_eq!(network.satisfaction(), 0);
        assert_eq!(network.total_production(), 0);
        assert_eq!(network.pool_level(), 0);
    }

    #[test]
    fn production_only_network_has_full_satisfaction() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(100);
        network.update(1);
        assert_eq!(network.satisfaction(), FLUID_SCALE);
    }

    #[test]
    fn pool_only_network_has_full_satisfaction() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(5000);
        network.update(1);
        // Pool has fluid but no consumers = SCALE
        assert_eq!(network.satisfaction(), FLUID_SCALE);
    }

    // =========================================================================
    // Satisfaction Calculation Tests
    // =========================================================================

    #[test]
    fn balanced_production_consumption_full_satisfaction() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(100);
        network.report_consumption_online(100 * FLUID_SCALE);
        network.update(1);
        assert_eq!(network.satisfaction(), FLUID_SCALE);
    }

    #[test]
    fn excess_production_clamped_to_full() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(200);
        network.report_consumption_online(100 * FLUID_SCALE);
        network.update(1);
        assert_eq!(network.satisfaction(), FLUID_SCALE);
    }

    #[test]
    fn brownout_when_pool_empty_and_underproducing() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(50);
        network.report_consumption_online(100 * FLUID_SCALE);
        // Pool starts at 0, no tank capacity
        network.update(1);
        // Pool is 0, production < consumption: brownout
        assert_eq!(network.satisfaction(), FLUID_SCALE / 2); // 50/100 = 50%
    }

    #[test]
    fn pool_draining_has_full_satisfaction() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(5000);
        network.add_passive_source(50);
        network.report_consumption_online(100 * FLUID_SCALE);
        network.update(1);
        // Pool > 0, consumption > production: draining but satisfaction = 100%
        assert_eq!(network.satisfaction(), FLUID_SCALE);
        assert_eq!(network.regime(), FluidRegime::PoolDraining);
    }

    // =========================================================================
    // Pool Level Tracking Tests
    // =========================================================================

    #[test]
    fn pool_fills_with_net_production() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_passive_source(100);
        network.report_consumption_online(60 * FLUID_SCALE);

        network.update(1);
        // Net production = 40/tick. After 1 tick: pool = 40
        assert_eq!(network.pool_level(), 40);
        assert_eq!(network.regime(), FluidRegime::PoolFilling);
    }

    #[test]
    fn pool_drains_with_net_consumption() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(1000);
        network.add_passive_source(40);
        network.report_consumption_online(100 * FLUID_SCALE);

        network.update(1);
        // Net consumption = 60/tick. After 1 tick: pool = 1000 - 60 = 940
        assert_eq!(network.pool_level(), 940);
    }

    #[test]
    fn pool_capped_at_capacity() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(100);
        network.add_fluid(90);
        network.add_passive_source(50);
        // No consumers, so net production = 50/tick

        network.update(1);
        // 90 + 50 = 140, but capped at 100
        assert_eq!(network.pool_level(), 100);
    }

    #[test]
    fn pool_floors_at_zero() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(10);
        network.report_consumption_online(100 * FLUID_SCALE);

        network.update(1);
        // 10 - 100 = -90, floored at 0
        assert_eq!(network.pool_level(), 0);
    }

    // =========================================================================
    // Regime Transition Tests
    // =========================================================================

    #[test]
    fn regime_transition_draining_to_empty() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(100);
        network.add_passive_source(20);
        network.report_consumption_online(70 * FLUID_SCALE);
        // Net drain = 50/tick. Pool = 100. Empty at tick 2 (100/50 = 2)

        network.update(1);
        assert_eq!(network.regime(), FluidRegime::PoolDraining);
        assert_eq!(network.satisfaction(), FLUID_SCALE); // Still draining = 100%
        assert_eq!(network.pool_level(), 50); // 100 - 50

        network.update(2);
        assert_eq!(network.pool_level(), 0); // 50 - 50 = 0
        assert_eq!(network.regime(), FluidRegime::PoolEmpty);
        // Now brownout: 20/70
        assert_eq!(
            network.satisfaction(),
            ((20 * FLUID_SCALE) / 70).min(FLUID_SCALE)
        );
    }

    #[test]
    fn regime_transition_empty_to_filling() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.report_consumption_online(100 * FLUID_SCALE);

        network.update(1);
        assert_eq!(network.regime(), FluidRegime::PoolEmpty);
        assert_eq!(network.satisfaction(), 0); // No production

        // Add production that exceeds consumption
        network.add_passive_source(150);
        network.update(2);
        assert_eq!(network.regime(), FluidRegime::PoolFilling);
        assert_eq!(network.satisfaction(), FLUID_SCALE);
        // Pool starts filling: net = 50/tick, pool = 50 after this tick
        assert_eq!(network.pool_level(), 50);
    }

    #[test]
    fn regime_transition_predicts_pool_empty_tick() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(500);
        network.add_passive_source(20);
        network.report_consumption_online(70 * FLUID_SCALE);
        // Net drain = 50/tick. Pool = 500. Empty at current_tick + 500/50 = +10

        network.update(1);
        assert_eq!(network.regime(), FluidRegime::PoolDraining);
        // After update: pool = 450. Predicted empty at tick 1 + 450/50 = 10
        assert_eq!(network.regime_transition_tick(), Some(1 + 450 / 50));
    }

    // =========================================================================
    // Satisfaction Transition Detection Tests
    // =========================================================================

    #[test]
    fn satisfaction_decreased_on_pool_to_empty_transition() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_passive_source(50);
        network.report_consumption_online(100 * FLUID_SCALE);
        // Net drain = 50/tick. Start with pool = 100 so it survives tick 1.
        network.add_fluid(100);

        network.update(1);
        // Pool = 100 - 50 = 50 (still > 0), satisfaction = 100%
        assert_eq!(network.pool_level(), 50);
        assert_eq!(network.satisfaction(), FLUID_SCALE);

        network.update(2);
        // Pool = 50 - 50 = 0, brownout: 50/100 = 50%
        assert_eq!(network.pool_level(), 0);
        assert_eq!(
            network.satisfaction(),
            ((50 * FLUID_SCALE) / 100).min(FLUID_SCALE)
        );
        // Satisfaction dropped from 100% to 50%
        assert!(network.satisfaction_changed());
        assert!(!network.satisfaction_increased());
    }

    #[test]
    fn satisfaction_increased_on_production_added() {
        let mut network = FluidNetwork::new();
        network.report_consumption_online(100 * FLUID_SCALE);

        network.update(1);
        assert_eq!(network.satisfaction(), 0);

        network.add_passive_source(100);
        network.update(2);
        assert_eq!(network.satisfaction(), FLUID_SCALE);
        assert!(network.satisfaction_increased());
    }

    #[test]
    fn no_spurious_wake_when_satisfaction_stable() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(100);
        network.report_consumption_online(100 * FLUID_SCALE);

        network.update(1);
        assert_eq!(network.satisfaction(), FLUID_SCALE);

        network.update(2);
        assert!(!network.satisfaction_increased());
        assert!(!network.satisfaction_changed());
    }

    // =========================================================================
    // Cumulative Delivery Counter Tests
    // =========================================================================

    #[test]
    fn fluid_delivered_accumulates_correctly() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(100);
        network.report_consumption_online(100 * FLUID_SCALE);

        network.update(0);
        assert_eq!(network.satisfaction(), FLUID_SCALE);

        for tick in 1..=10 {
            network.update(tick);
        }

        // 10 ticks × 1024 = 10240 delivery units
        assert_eq!(network.fluid_delivered(10), 10 * FLUID_SCALE);
    }

    #[test]
    fn fluid_delivered_flushes_on_satisfaction_change() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(100);
        network.report_consumption_online(100 * FLUID_SCALE);

        network.update(0);
        assert_eq!(network.satisfaction(), FLUID_SCALE);

        // 5 ticks at 100%
        for tick in 1..=5 {
            network.update(tick);
        }
        assert_eq!(network.fluid_delivered(5), 5 * FLUID_SCALE);

        // Another consumer → 50%
        network.report_consumption_online(100 * FLUID_SCALE);
        network.update(6);
        assert_eq!(network.satisfaction(), FLUID_SCALE / 2);

        // 4 more ticks at 50%
        for tick in 7..=10 {
            network.update(tick);
        }

        // Accounting:
        // Ticks 1-5: 5 × 1024 = 5120
        // Tick 5->6: 1 × 1024 = 1024 (flushed at OLD rate)
        // Ticks 6->10: 4 × 512 = 2048
        // Total: 8192
        let delivered = network.fluid_delivered(10);
        assert_eq!(delivered, 6 * FLUID_SCALE + 4 * (FLUID_SCALE / 2));
    }

    #[test]
    fn fluid_delivered_zero_when_no_satisfaction() {
        let mut network = FluidNetwork::new();
        network.report_consumption_online(100 * FLUID_SCALE);

        for tick in 0..10 {
            network.update(tick);
        }

        assert_eq!(network.fluid_delivered(10), 0);
    }

    // =========================================================================
    // Atomic Online/Offline Reporting Tests
    // =========================================================================

    #[test]
    fn report_production_online_offline() {
        let network = FluidNetwork::new();

        network.report_production_online(50 * FLUID_SCALE);
        assert_eq!(network.online_production(), 50);

        network.report_production_online(30 * FLUID_SCALE);
        assert_eq!(network.online_production(), 80);

        network.report_production_offline(50 * FLUID_SCALE);
        assert_eq!(network.online_production(), 30);
    }

    #[test]
    fn report_consumption_online_offline() {
        let network = FluidNetwork::new();

        network.report_consumption_online(100 * FLUID_SCALE);
        assert_eq!(network.online_consumption(), 100);

        network.report_consumption_offline(60 * FLUID_SCALE);
        assert_eq!(network.online_consumption(), 40);
    }

    // =========================================================================
    // Pool Deposit/Withdraw (Atomic CAS) Tests
    // =========================================================================

    #[test]
    fn deposit_adds_to_pool() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);

        let overflow = network.deposit(500);
        assert_eq!(overflow, 0);
        assert_eq!(network.pool_level(), 500);
    }

    #[test]
    fn deposit_returns_overflow() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(100);

        let overflow = network.deposit(150);
        assert_eq!(overflow, 50);
        assert_eq!(network.pool_level(), 100);
    }

    #[test]
    fn deposit_zero_capacity_all_overflow() {
        let network = FluidNetwork::new();
        // No tank capacity

        let overflow = network.deposit(100);
        assert_eq!(overflow, 100);
        assert_eq!(network.pool_level(), 0);
    }

    #[test]
    fn withdraw_removes_from_pool() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(500);

        let withdrawn = network.withdraw(200);
        assert_eq!(withdrawn, 200);
        assert_eq!(network.pool_level(), 300);
    }

    #[test]
    fn withdraw_returns_partial_when_insufficient() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(50);

        let withdrawn = network.withdraw(200);
        assert_eq!(withdrawn, 50);
        assert_eq!(network.pool_level(), 0);
    }

    #[test]
    fn withdraw_from_empty_returns_zero() {
        let network = FluidNetwork::new();

        let withdrawn = network.withdraw(100);
        assert_eq!(withdrawn, 0);
    }

    #[test]
    fn deposit_zero_is_noop() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(100);

        let overflow = network.deposit(0);
        assert_eq!(overflow, 0);
        assert_eq!(network.pool_level(), 100);
    }

    // =========================================================================
    // Tank Capacity Tests
    // =========================================================================

    #[test]
    fn add_tank_capacity_increases_pool_capacity() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(500);
        network.add_tank_capacity(300);
        assert_eq!(network.pool_capacity(), 800);
    }

    #[test]
    fn remove_tank_capacity_clamps_pool_level() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(800);

        // Remove capacity so it's less than current level
        network.remove_tank_capacity(500);
        assert_eq!(network.pool_capacity(), 500);
        assert_eq!(network.pool_level(), 500); // Clamped
    }

    #[test]
    fn remove_tank_capacity_saturates_to_zero() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(100);
        network.remove_tank_capacity(200);
        assert_eq!(network.pool_capacity(), 0);
    }

    // =========================================================================
    // Stats Tests
    // =========================================================================

    #[test]
    fn stats_reflect_network_state() {
        let mut network = FluidNetwork::new();
        network.set_fluid_type(WATER);
        network.add_tank_capacity(1000);
        network.add_fluid(500);
        network.add_passive_source(80);
        network.report_consumption_online(60 * FLUID_SCALE);

        network.update(1);

        let stats = network.stats();
        assert_eq!(stats.fluid_type, Some(WATER));
        assert_eq!(stats.satisfaction, FLUID_SCALE);
        assert_eq!(stats.pool_capacity, 1000);
        assert_eq!(stats.production, 80);
        assert_eq!(stats.consumption, 60);
        assert_eq!(stats.regime, FluidRegime::PoolFilling);
    }

    #[test]
    fn stats_pool_fill_ratio() {
        let stats = FluidNetworkStats {
            fluid_type: Some(WATER),
            satisfaction: FLUID_SCALE,
            pool_level: 250,
            pool_capacity: 1000,
            production: 100,
            consumption: 50,
            regime: FluidRegime::PoolFilling,
            passive_stalled: false,
        };
        assert!((stats.pool_fill_ratio() - 0.25).abs() < f32::EPSILON);
    }

    #[test]
    fn stats_pool_fill_ratio_zero_capacity() {
        let stats = FluidNetworkStats {
            fluid_type: Some(WATER),
            satisfaction: 0,
            pool_level: 0,
            pool_capacity: 0,
            production: 0,
            consumption: 0,
            regime: FluidRegime::PoolEmpty,
            passive_stalled: false,
        };
        assert_eq!(stats.pool_fill_ratio(), 0.0);
    }

    // =========================================================================
    // Conservation Invariant Tests
    // =========================================================================

    #[test]
    fn conservation_balanced_network() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(5000);
        network.add_passive_source(100);
        network.report_consumption_online(100 * FLUID_SCALE);

        // Run for many ticks: pool should stay at 5000 (balanced)
        for tick in 1..=100 {
            network.update(tick);
        }
        assert_eq!(network.pool_level(), 5000);
    }

    // =========================================================================
    // Pool Remainder Boundary Tests (Claim 4)
    // =========================================================================

    #[test]
    fn remainder_cleared_when_pool_underflows_to_zero() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(1);
        // Net consumption: 100 mB/tick scaled
        network.report_consumption_online(100 * FLUID_SCALE);

        // Pool = 1, drains to 0 and clamps. Remainder should be cleared.
        network.update(1);
        assert_eq!(network.pool_level(), 0);

        // Now reverse flow: add production that exceeds consumption.
        // Without remainder fix, phantom debt would delay pool filling.
        network.report_consumption_offline(100 * FLUID_SCALE);
        network.add_passive_source(100);
        network.update(2);
        // Pool should gain exactly 100 mB (no phantom debt from remainder)
        assert_eq!(network.pool_level(), 100);
    }

    #[test]
    fn remainder_cleared_when_pool_overflows_at_capacity() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(100);
        network.add_fluid(99);
        // Net production: 100 mB/tick
        network.add_passive_source(100);

        // Pool = 99 + 100 = 199, clamped to 100. Remainder cleared.
        network.update(1);
        assert_eq!(network.pool_level(), 100);

        // Reverse: drain with consumption > production.
        // Without fix, phantom credit would delay pool draining.
        network.remove_passive_source(100);
        network.report_consumption_online(100 * FLUID_SCALE);
        network.update(2);
        // Pool should lose exactly 100 mB (no phantom credit from remainder)
        assert_eq!(network.pool_level(), 0);
    }

    #[test]
    fn remainder_preserved_when_pool_not_clamped() {
        // Passive production at 10 mB/tick, consumption at a raw rate that
        // leaves a fractional remainder.
        // passive = 10 * 1024 = 10240 scaled. consumption = 9 * 1024 + 683 = 9899 scaled.
        // Net = 10240 - 9899 = 341 scaled/tick → 0.333 mB/tick.
        // After 3 ticks: 3 * 341 = 1023 scaled. whole_mb = 0, remainder = 1023.
        // After 4 ticks: 1023 + 341 = 1364. whole_mb = 1, remainder = 340.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_passive_source(10); // 10 mB/tick → 10240 scaled
        network.report_consumption_online(9899); // 9899 scaled units ≈ 9.667 mB/tick

        for tick in 1..=3 {
            network.update(tick);
        }
        assert_eq!(network.pool_level(), 0); // 1023/1024 < 1 whole mB

        network.update(4);
        assert_eq!(network.pool_level(), 1); // Crosses the 1 mB threshold
    }

    #[test]
    fn pool_level_unaffected_by_online_production() {
        // Online (factory) production doesn't affect pool rate — it enters
        // via fluid_flow_phase deposits. Only passive production fills the pool.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(1000);
        // Equal online rates → no pool change from rates
        network.report_production_online(100 * FLUID_SCALE);
        network.report_consumption_online(100 * FLUID_SCALE);

        // With the fix, pool drains at consumption rate (100/tick) since
        // only passive (0) is in update_pool.
        network.update(1);
        assert_eq!(network.pool_level(), 900); // drained 100

        // Deposit simulates fluid_flow_phase
        network.deposit(100);
        assert_eq!(network.pool_level(), 1000); // back to initial

        // Satisfaction should still be full (total_prod >= total_cons)
        assert_eq!(network.satisfaction(), FLUID_SCALE);
    }

    #[test]
    fn conservation_net_drain_then_recovery() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(500);
        network.add_passive_source(50);
        network.report_consumption_online(100 * FLUID_SCALE);

        // Drain phase: 500 pool, net drain 50/tick → empty at tick 10
        for tick in 1..=10 {
            network.update(tick);
        }
        assert_eq!(network.pool_level(), 0);
        assert_eq!(network.regime(), FluidRegime::PoolEmpty);

        // Add more production to recover
        network.add_passive_source(100); // total prod = 150, cons = 100
        network.update(11);
        assert_eq!(network.regime(), FluidRegime::PoolFilling);
        assert_eq!(network.satisfaction(), FLUID_SCALE);

        // Pool should fill at 50/tick
        for tick in 12..=20 {
            network.update(tick);
        }
        // 10 ticks of filling at 50/tick = 500
        assert_eq!(network.pool_level(), 500);
    }

    // =========================================================================
    // Passive Surplus Per Tick Tests
    // =========================================================================

    #[test]
    fn passive_surplus_zero_when_no_passive() {
        let network = FluidNetwork::new();
        network.report_consumption_online(100 * FLUID_SCALE);
        assert_eq!(network.passive_surplus_per_tick(), 0);
    }

    #[test]
    fn passive_surplus_zero_when_passive_equals_consumption() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(100);
        network.report_consumption_online(100 * FLUID_SCALE);
        assert_eq!(network.passive_surplus_per_tick(), 0);
    }

    #[test]
    fn passive_surplus_zero_when_passive_below_consumption() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(50);
        network.report_consumption_online(100 * FLUID_SCALE);
        assert_eq!(network.passive_surplus_per_tick(), 0);
    }

    #[test]
    fn passive_surplus_positive_when_passive_exceeds_consumption() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(200);
        network.report_consumption_online(100 * FLUID_SCALE);
        assert_eq!(network.passive_surplus_per_tick(), 100);
    }

    #[test]
    fn passive_surplus_equals_passive_when_no_consumption() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(150);
        assert_eq!(network.passive_surplus_per_tick(), 150);
    }

    // =========================================================================
    // Passive Stalled Flag Tests
    // =========================================================================

    #[test]
    fn passive_not_stalled_when_pool_below_capacity() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(500);
        network.add_passive_source(100);
        // No consumption, passive > 0, but pool < capacity
        network.update(1);
        assert!(!network.passive_stalled());
    }

    #[test]
    fn passive_stalled_when_pool_at_capacity_with_surplus() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(1000);
        network.add_passive_source(100);
        // No consumption, pool at capacity, passive > consumption (0)
        network.update(1);
        assert!(network.passive_stalled());
    }

    #[test]
    fn passive_not_stalled_when_pool_at_capacity_but_no_surplus() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(1000);
        network.add_passive_source(100);
        network.report_consumption_online(100 * FLUID_SCALE);
        // Pool at capacity but passive == consumption, no surplus
        network.update(1);
        assert!(!network.passive_stalled());
    }

    #[test]
    fn passive_not_stalled_when_no_passive_production() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(1000);
        network.update(1);
        assert!(!network.passive_stalled());
    }

    #[test]
    fn passive_stalled_reset_on_flush() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(1000);
        network.add_passive_source(100);
        network.update(1);
        assert!(network.passive_stalled());

        network.flush();
        assert!(!network.passive_stalled());
    }

    #[test]
    fn passive_stalled_included_in_stats() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(1000);
        network.add_fluid(1000);
        network.add_passive_source(100);
        network.update(1);

        let stats = network.stats();
        assert!(stats.passive_stalled);
    }
}
