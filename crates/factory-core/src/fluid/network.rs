//! Fluid network with conserved pool and satisfaction-based distribution.
//!
//! Fluid networks track production and consumption rates, computing a satisfaction
//! ratio. Unlike power networks, fluids are conserved: the network maintains a pool
//! that accumulates and depletes over time.
//!
//! # Three Satisfaction Regimes
//!
//! 1. **Pool draining** (pool > consumption/tick, consumption > production):
//!    satisfaction = `FLUID_SCALE` (100%). Pool depletes via accumulate-and-withdraw.
//!
//! 2. **Pool empty/near-empty** (pool ≤ consumption/tick, consumption > production):
//!    satisfaction = `production * FLUID_SCALE / consumption` (brownout).
//!
//! 3. **Surplus** (production ≥ consumption): satisfaction = `production * FLUID_SCALE
//!    / consumption` — **uncapped**, may exceed `FLUID_SCALE`. This drives demand-
//!    proportional surplus delivery: consumers fill above their demand rate in
//!    proportion to their share of total demand. The grant is funded by the
//!    capacity-provisioning floor (#229: every rate/vpc-registering path
//!    provisions `pool_capacity ≥` its rate, so one tick of granted flow fits
//!    the transit pool); a **zero-capacity** network grants 0 instead — it can
//!    transit nothing, and a rate-based grant would mint (#231).
//!
//! # Satisfaction Oscillation in Surplus Networks
//!
//! In networks where production exceeds consumption, the consumer fill rate varies
//! with producer activity. This is expected behavior, not a bug.
//!
//! When a producer factory is actively cycling, its rate is included in
//! `online_production`, giving satisfaction > `FLUID_SCALE` (e.g., 1.5x if production
//! is 50% above consumption). Consumers fill faster than their nominal rate during
//! this period. When the producer goes idle (output-blocked, input-blocked, or between
//! cycles), `ProductionOffline` is reported, `online_production` drops, and
//! satisfaction falls — typically to `FLUID_SCALE` (1x) if the pool covers the
//! deficit, or below if the pool is depleted.
//!
//! The result is a "pulsing" fill rate that oscillates at the producer's cycle
//! frequency. Consumers are never starved (the pool covers deficits), but the
//! surplus delivery is concentrated during the producer's active periods. The
//! accounting is exact: `recalculate_satisfaction` flushes pending delivery at the
//! old rate before changing, so no fluid is lost or gained at transitions.
//!
//! # Cumulative Delivery Counter
//!
//! Like power's `power_delivered`, fluid uses `fluid_delivered` for lazy evaluation.
//! Consumer buffers compute their fill via: `network.fluid_delivered(tick) - last_observed`.
//! The counter is flushed at the old satisfaction rate before recalculation.
//!
//! # Conservation Model
//!
//! Consumer-side pool drain is handled by accumulate-and-withdraw:
//! `flush_consumers` accumulates actual (clamped) fills into `delivery_fill_totals`,
//! and `run_fluid_post_execution` withdraws that amount from the pool. `update_pool`
//! does NOT deduct `online_consumption` — the withdrawal is the sole drain.
//!
//! This eliminates fractional accounting mismatches between rate-based drain
//! (remainder-tracked in `update_pool`) and integer-mB delivery fills. Both
//! creation and destruction of fluid are exactly zero in steady state.

use super::FluidFlushResult;
use factory_types::{
    FluidConsumerId, FluidProducerId, FluidRate, FluidType, FluidVolume, SegmentId, Ticks,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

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
#[derive(Clone, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FluidNetwork {
    /// The fluid type this network carries, or `None` if untyped.
    /// Set on first attach, cleared on flush.
    fluid_type: Option<FluidType>,

    /// Current simulation tick (for lazy evaluation).
    current_tick: Ticks,

    // === Pool (conserved stock) ===
    /// Current volume of fluid in the shared pool (mB).
    pool_level: FluidVolume,

    /// Maximum pool capacity (mB). Sum of all tank capacities on this network.
    pool_capacity: FluidVolume,

    // === Passive Production ===
    /// Passive fluid production rate in scaled units (mB/tick × FLUID_SCALE).
    /// Stored as u64 internally because the scaled value can exceed u32 for
    /// high-rate sources (e.g., 4M mB/tick × 1024 > u32::MAX).
    passive_production: u64,

    // === Online Tracking ===
    /// Online production rate in scaled units (mB/tick × FLUID_SCALE).
    /// Updated by factories when they start/end production cycles.
    online_production: u64,

    /// Online consumption rate in scaled units (mB/tick × FLUID_SCALE).
    /// Updated by factories when they start/end consumption cycles.
    online_consumption: u64,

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

    // === Segment Ownership ===
    /// The segment that owns this network, or `None` if no factory entities attached.
    /// Set on first factory entity attachment, cleared on flush.
    segment_id: Option<SegmentId>,

    // === Dirty Flag ===
    /// Set when production or consumption changes.
    /// Recalculation only happens in update() when this is set.
    dirty: bool,

    // === Membership Lists ===
    /// Consumer buffer IDs attached to this network. Updated on attach/detach/tombstone.
    consumers: Vec<FluidConsumerId>,

    /// Producer buffer IDs attached to this network. Updated on attach/detach/tombstone.
    producers: Vec<FluidProducerId>,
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
            pool_level: 0,
            pool_capacity: 0,
            passive_production: 0,
            online_production: 0,
            online_consumption: 0,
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
            segment_id: None,
            dirty: true, // Start dirty to ensure first update() recalculates
            consumers: Vec::new(),
            producers: Vec::new(),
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

    // === Segment Ownership ===

    /// Returns the segment that owns this network, if any.
    pub fn segment_id(&self) -> Option<SegmentId> {
        self.segment_id
    }

    /// Sets the owning segment for this network.
    pub fn set_segment_id(&mut self, segment_id: Option<SegmentId>) {
        self.segment_id = segment_id;
    }

    // === Pool Queries ===

    /// Returns the current pool level (mB).
    pub fn pool_level(&self) -> FluidVolume {
        self.pool_level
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
        self.dirty = true;
    }

    /// Removes tank capacity from the network's pool.
    ///
    /// If this reduces capacity below current pool level,
    /// pool level is clamped to the new capacity.
    pub fn remove_tank_capacity(&mut self, capacity: FluidVolume) {
        self.pool_capacity = self.pool_capacity.saturating_sub(capacity);
        if self.pool_level > self.pool_capacity {
            self.pool_level = self.pool_capacity;
        }
        self.dirty = true;
    }

    /// Adds fluid directly to the pool (e.g., tank with initial contents).
    ///
    /// Clamped to pool capacity. Returns the amount actually added.
    pub fn add_fluid(&mut self, amount: FluidVolume) -> FluidVolume {
        let space = self.pool_capacity.saturating_sub(self.pool_level);
        let added = amount.min(space);
        if added > 0 {
            self.pool_level += added;
            self.dirty = true;
        }
        added
    }

    /// Sets the pool level directly.
    ///
    /// Used during network splits to distribute pool contents.
    /// Clamped to pool capacity.
    pub fn set_pool_level(&mut self, level: FluidVolume) {
        self.pool_level = level.min(self.pool_capacity);
    }

    // === Passive Source Management ===

    /// Adds a passive fluid source to the network.
    ///
    /// Passive sources produce fluid continuously at a fixed rate (mB/tick).
    /// Stored internally in scaled units (mB/tick × FLUID_SCALE).
    pub fn add_passive_source(&mut self, rate: FluidRate) {
        self.passive_production += rate as u64 * FLUID_SCALE;
        self.dirty = true;
    }

    /// Removes a passive fluid source from the network.
    pub fn remove_passive_source(&mut self, rate: FluidRate) {
        self.passive_production = self
            .passive_production
            .saturating_sub(rate as u64 * FLUID_SCALE);
        self.dirty = true;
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

        let pool_was_empty = self.pool_level == 0;

        self.update_pool();

        let pool_is_empty = self.pool_level == 0;
        let pool_boundary_crossed = pool_was_empty != pool_is_empty;

        if self.dirty || pool_boundary_crossed {
            self.recalculate_satisfaction();
            self.dirty = false;
        }

        self.update_regime();
        self.current_drain_rate = self.pool_net_drain_rate();

        self.passive_stalled = self.pool_level >= self.pool_capacity
            && self.passive_production > self.online_consumption;
    }

    /// Forces satisfaction recalculation if the network is dirty, without
    /// advancing the pool or changing tick state.
    ///
    /// Use this after topology mutations (merge/split) to ensure
    /// `satisfaction()` reflects transferred production/consumption before
    /// the next tick. Does nothing if the network isn't dirty.
    pub fn flush_satisfaction(&mut self) {
        if self.dirty {
            self.recalculate_satisfaction();
            self.dirty = false;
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

    /// Returns true if the pool drain rate changed since the last update.
    ///
    /// Used to gate lazy cache rebuilds — drain rate can change without
    /// satisfaction changing (e.g., production increases while pool still
    /// covers the deficit → satisfaction stays at FLUID_SCALE but drain
    /// rate decreases).
    pub fn drain_rate_changed(&self) -> bool {
        self.previous_drain_rate != self.current_drain_rate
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

    /// Rebases the lazily-committed delivery counter across a compiled freeze
    /// window `[compile_tick, now]` (#222 D2).
    ///
    /// The delivery counter is committed only inside `recalculate_satisfaction`
    /// (at rate changes), so in the steady state compiled mode targets — nothing
    /// dirties the network — the commit point (`last_delivery_tick`) lags the
    /// live tick unboundedly. While the segment was compiled the whole fluid
    /// tick was skipped, so no fluid was actually delivered during
    /// `[compile_tick, now]`. But consumer cursors (`last_observed_delivery`) can
    /// sit the entire pre-compile lag ahead of the counter. This method, called
    /// from `Segment::decompile`, restores the invariant "counter >= every
    /// cursor" so the first post-decompile flush computes the correct delta:
    ///
    /// 1. **Commit** the legitimate un-committed *pre-compile* span at the frozen
    ///    rate: `fluid_delivered += satisfaction × (compile_tick −
    ///    last_delivery_tick)`. Skipping this strands the counter below the
    ///    cursors, and post-decompile flushes compute `delivered − last_observed
    ///    = 0` — real fill silently swallowed until the destroyed span is repaid.
    /// 2. **Rebase** the commit point forward to `now`: the frozen window
    ///    `[compile_tick, now]` contributes zero delivery, which is the truth, so
    ///    the first post-decompile flush delta is exactly
    ///    `satisfaction × elapsed-since-decompile`.
    ///
    /// Both `compile_tick` (persisted on `CompiledSegmentState`) and the current
    /// state are archived, so save-while-compiled → restore → decompile-later
    /// works from stored fields alone. Deterministic sim-internal logic → both
    /// lockstep peers rebase identically (no wire payload, no hash divergence).
    ///
    /// `FluidNetwork` stays compiled-agnostic: this is a plain method over two
    /// ticks; the Segment owns the compile/decompile lifecycle.
    pub fn rebase_across_freeze(&mut self, compile_tick: Ticks, now: Ticks) {
        // Step 1: commit the un-committed pre-compile span at the frozen rate.
        let pre_compile_elapsed = compile_tick.saturating_sub(self.last_delivery_tick);
        self.fluid_delivered += self.current_satisfaction * pre_compile_elapsed as u64;
        // Step 2: rebase the commit point to now — the frozen window is zero.
        self.last_delivery_tick = now;
        // Keep the live-tick pointer coherent so a same-tick recalculation sees
        // `elapsed == 0` (it would otherwise be `compile_tick`, i.e. in the past
        // relative to `last_delivery_tick == now`, which saturates to 0 anyway —
        // set it explicitly to be deliberate).
        self.current_tick = now;
        // The predicted regime transition was computed pre-compile and points
        // into the (now-past) frozen window. Clear it; the first post-decompile
        // `update()` recomputes it — and `current_regime` itself — fresh via
        // `update_regime`, which reads only pool/rates + the rebased
        // `current_tick` and never the stale regime, and runs unconditionally
        // (not `dirty`-gated). Drain-rate and satisfaction snapshots likewise
        // self-heal on that same update (it copies current→previous before
        // recomputing). `pool_level`/`pool_remainder`/the rate fields
        // (`passive_production`, `online_{production,consumption}`) are correctly
        // frozen — no fluid moved during the window. So `last_delivery_tick`,
        // `current_tick`, and this field are the only tick-stamped state; every
        // other field is static-or-self-healing across the gap.
        self.regime_transition_tick = None;
    }

    // === Production Rate Queries ===

    /// Returns the total production rate (passive + online factory production).
    /// Returns total production rate (mB/tick), unscaled for external use.
    pub fn total_production(&self) -> FluidRate {
        ((self.passive_production + self.online_production) / FLUID_SCALE) as FluidRate
    }

    /// Returns the online production rate (mB/tick), unscaled for external use.
    pub fn online_production(&self) -> FluidRate {
        (self.online_production / FLUID_SCALE) as FluidRate
    }

    /// Returns the online consumption rate (mB/tick), unscaled for external use.
    pub fn online_consumption(&self) -> FluidRate {
        (self.online_consumption / FLUID_SCALE) as FluidRate
    }

    /// Returns the raw scaled online production rate (for internal transfer).
    pub(crate) fn online_production_raw(&self) -> u64 {
        self.online_production
    }

    /// Returns the raw scaled online consumption rate (for internal transfer).
    pub(crate) fn online_consumption_raw(&self) -> u64 {
        self.online_consumption
    }

    /// Returns the per-tick mB surplus of passive production over consumption.
    ///
    /// Zero when passive production <= consumption. Used by the fluid flow phase
    /// to reserve pool space for passive deposits, giving passive sources priority
    /// over factory-based producers.
    pub fn passive_surplus_per_tick(&self) -> u64 {
        self.passive_production
            .saturating_sub(self.online_consumption)
            / FLUID_SCALE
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
        let production = self.passive_production + self.online_production;
        self.online_consumption.saturating_sub(production)
    }

    /// Returns the signed per-tick pool level delta in mB (positive = filling,
    /// negative = draining). Used by client-side cache interpolation to smooth
    /// tank fill animations between ticks.
    ///
    /// Accounts for both passive-source fill and consumer drain, throttled by
    /// the current satisfaction ratio — consumers in a brownout only withdraw
    /// `satisfaction / FLUID_SCALE` of their nominal rate, so a network in
    /// steady-state brownout shows a smaller drain than `online_consumption`
    /// would suggest.
    ///
    /// Neither [`pool_net_drain_rate`](Self::pool_net_drain_rate) (drain-only)
    /// nor [`passive_surplus_per_tick`](Self::passive_surplus_per_tick)
    /// (fill-only) alone captures actual pool motion — using either for
    /// interpolation freezes tank visualization in the opposite regime. This
    /// accessor is the correct interpolation rate.
    pub fn pool_rate_per_tick(&self) -> i64 {
        let production = (self.passive_production + self.online_production) as i64;
        // Satisfaction throttles effective consumption. satisfaction is scaled
        // by FLUID_SCALE (1024 = 100%); for surplus networks it may exceed
        // FLUID_SCALE, but effective consumption can never exceed the requested
        // rate, so clamp.
        let sat = self.current_satisfaction.min(FLUID_SCALE) as i64;
        let effective_consumption =
            (self.online_consumption as i64).saturating_mul(sat) / FLUID_SCALE as i64;
        (production - effective_consumption) / FLUID_SCALE as i64
    }

    // === Online Production Reporting (for producer factories) ===

    /// Called by producer factories when they start a cycle.
    pub fn report_production_online(&mut self, rate: u64) {
        self.online_production += rate;
        self.dirty = true;
    }

    /// Called by producer factories when they go idle.
    pub fn report_production_offline(&mut self, rate: u64) {
        self.online_production = self.online_production.saturating_sub(rate);
        self.dirty = true;
    }

    // === Online Consumption Reporting (for consumer factories) ===

    /// Called by consumer factories when they start a cycle.
    pub fn report_consumption_online(&mut self, rate: u64) {
        self.online_consumption += rate;
        self.dirty = true;
    }

    /// Called by consumer factories when they go idle.
    pub fn report_consumption_offline(&mut self, rate: u64) {
        self.online_consumption = self.online_consumption.saturating_sub(rate);
        self.dirty = true;
    }

    // === Pool Operations ===

    /// Deposits fluid into the network pool.
    ///
    /// Returns the amount of overflow (fluid that couldn't fit).
    pub fn deposit(&mut self, amount: FluidVolume) -> FluidVolume {
        if amount == 0 {
            return 0;
        }
        let space = self.pool_capacity.saturating_sub(self.pool_level);
        let accepted = amount.min(space);
        self.pool_level += accepted;
        amount - accepted
    }

    /// Withdraws fluid from the network pool.
    ///
    /// Returns the amount actually withdrawn (may be less than requested if pool low).
    pub fn withdraw(&mut self, amount: FluidVolume) -> FluidVolume {
        if amount == 0 {
            return 0;
        }
        let withdrawn = amount.min(self.pool_level);
        let was_positive = self.pool_level > 0;
        self.pool_level -= withdrawn;
        // Mark dirty when the pool crosses the 0 boundary so the next
        // update() recalculates satisfaction (detects brownout).
        if was_positive && self.pool_level == 0 {
            self.dirty = true;
        }
        withdrawn
    }

    // === Flush ===

    /// Returns true if the network has any online production or consumption.
    pub fn is_in_use(&self) -> bool {
        self.online_production > 0 || self.online_consumption > 0
    }

    /// Flushes the network: drains the pool and resets the fluid type.
    ///
    /// Tank capacity and passive source rates are retained (infrastructure stays).
    /// The caller must detach all consumers/producers before flushing.
    ///
    /// Returns the fluid type and volume that were displaced.
    pub fn flush(&mut self) -> FluidFlushResult {
        let fluid_type = self.fluid_type.take();
        let volume = self.pool_level;
        self.pool_level = 0;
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
        self.segment_id = None;
        self.dirty = true;
        debug_assert!(
            self.consumers.is_empty(),
            "flush called with attached consumers"
        );
        debug_assert!(
            self.producers.is_empty(),
            "flush called with attached producers"
        );
        self.consumers.clear();
        self.producers.clear();
        FluidFlushResult { fluid_type, volume }
    }

    // === Membership Lists ===

    /// Returns the consumer buffer IDs attached to this network.
    pub fn consumers(&self) -> &[FluidConsumerId] {
        &self.consumers
    }

    /// Returns the producer buffer IDs attached to this network.
    pub fn producers(&self) -> &[FluidProducerId] {
        &self.producers
    }

    /// Adds a consumer to this network's membership list.
    pub fn push_consumer(&mut self, id: FluidConsumerId) {
        debug_assert!(!self.consumers.contains(&id), "duplicate consumer {id:?}");
        self.consumers.push(id);
    }

    /// Adds a producer to this network's membership list.
    pub fn push_producer(&mut self, id: FluidProducerId) {
        debug_assert!(!self.producers.contains(&id), "duplicate producer {id:?}");
        self.producers.push(id);
    }

    /// Removes a consumer from this network's membership list (swap-remove).
    pub fn remove_consumer(&mut self, id: FluidConsumerId) {
        let pos = self.consumers.iter().position(|&c| c == id);
        debug_assert!(
            pos.is_some(),
            "consumer {id:?} not in network membership list"
        );
        if let Some(pos) = pos {
            self.consumers.swap_remove(pos);
        }
    }

    /// Removes a producer from this network's membership list (swap-remove).
    pub fn remove_producer(&mut self, id: FluidProducerId) {
        let pos = self.producers.iter().position(|&p| p == id);
        debug_assert!(
            pos.is_some(),
            "producer {id:?} not in network membership list"
        );
        if let Some(pos) = pos {
            self.producers.swap_remove(pos);
        }
    }

    /// Takes all consumers out of this network, leaving the list empty.
    pub fn take_consumers(&mut self) -> Vec<FluidConsumerId> {
        std::mem::take(&mut self.consumers)
    }

    /// Takes all producers out of this network, leaving the list empty.
    pub fn take_producers(&mut self) -> Vec<FluidProducerId> {
        std::mem::take(&mut self.producers)
    }

    // === Statistics ===

    /// Returns statistics for this fluid network.
    pub fn stats(&self) -> FluidNetworkStats {
        FluidNetworkStats {
            fluid_type: self.fluid_type,
            satisfaction: self.current_satisfaction,
            pool_level: self.pool_level,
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
    ///
    /// In surplus networks (production ≥ consumption), satisfaction is uncapped
    /// at `total_prod / total_cons * FLUID_SCALE`, which may exceed `FLUID_SCALE`.
    /// This value changes when producers go online/offline (see module-level
    /// "Satisfaction Oscillation" docs), causing consumer fill rates to pulse at
    /// the producer's cycle frequency. This is intentional — the pool smooths
    /// delivery over time, and the flush-before-recalculate ensures no fluid is
    /// lost at transitions.
    fn recalculate_satisfaction(&mut self) {
        // Flush pending delivery at OLD rate before changing satisfaction
        let elapsed = self.current_tick.saturating_sub(self.last_delivery_tick);
        if elapsed > 0 {
            self.fluid_delivered += self.current_satisfaction * elapsed as u64;
            self.last_delivery_tick = self.current_tick;
        }

        // #231 guard: a ZERO-capacity network can transit nothing —
        // `pool <= pool_capacity` is invariant, so capacity 0 pins the pool
        // at 0 and every deposit (passive inflow and producer alike) is
        // discarded at the `update_pool` clamp. ANY rate-based grant here
        // (surplus, brownout, or the no-consumption idle value that wakes
        // arriving consumers) would sustain consumers on fluid that never
        // physically transits, unbounded — the pool never crosses the empty
        // boundary that would force a re-decision. Unreachable via
        // sanctioned paths: every rate/vpc-registering path provisions
        // `pool_capacity >= its rate` (the #229-maintained floor), which is
        // also what funds the uncapped grant below (one tick of S + P
        // always fits the transit pool). Raw `remove_tank_capacity`
        // corruption therefore degrades to starvation instead of minting.
        if self.pool_capacity == 0 {
            self.current_satisfaction = 0;
            return;
        }

        let total_prod = self.passive_production + self.online_production;
        let total_cons = self.online_consumption;
        let pool = self.pool_level;

        if total_cons == 0 {
            // No active consumption
            self.current_satisfaction = if total_prod > 0 || pool > 0 {
                FLUID_SCALE
            } else {
                0 // Empty network
            };
        } else if total_prod >= total_cons {
            // Regime 3: production meets/exceeds consumption — uncapped delivery rate.
            // Satisfaction > FLUID_SCALE lets the delivery counter fill consumers
            // above their demand rate, proportional to (prod/cons).
            //
            // The grant is funded by the capacity-provisioning floor (#229,
            // asserted zero-capacity-free above) plus ProductionOnline's
            // deposit guarantee (it is only reported after a cycle
            // completion, when fluid has actually landed).
            self.current_satisfaction = (total_prod * FLUID_SCALE) / total_cons;
        } else {
            // Consumption exceeds production. Check if pool can cover the deficit.
            // Because update_pool doesn't deduct consumption (that's handled by
            // accumulate-and-withdraw), we estimate one tick of consumption here
            // to decide between regime 1 (pool draining) and regime 2 (brownout).
            let consumption_per_tick = total_cons / FLUID_SCALE;
            if pool as u64 > consumption_per_tick {
                // Regime 1: pool covers the deficit — full satisfaction
                self.current_satisfaction = FLUID_SCALE;
            } else {
                // Regime 2: pool empty or near-empty — brownout
                self.current_satisfaction = (total_prod * FLUID_SCALE) / total_cons;
            }
        }
    }

    /// Advances pool level by passive production only.
    ///
    /// Only passive production contributes to the rate-based pool update.
    /// Factory (online) production enters the pool via `fluid_flow_phase`
    /// deposits — including it here would double-count those mB.
    ///
    /// Consumer-side pool drain is handled entirely by the accumulate-and-
    /// withdraw mechanism in `run_fluid_post_execution`, which withdraws the
    /// exact mB that consumers received via `flush_consumers`. This avoids
    /// fractional accounting mismatches between the rate-based drain and the
    /// integer-mB delivery fills.
    ///
    /// Brownout detection works because `recalculate_satisfaction` checks
    /// whether the pool can cover one tick of consumption (not just `pool > 0`).
    ///
    /// Rates are in scaled units (mB/tick × FLUID_SCALE). The fractional
    /// `pool_remainder` accumulates sub-mB amounts so no fluid is lost to
    /// integer truncation over time.
    fn update_pool(&mut self) {
        // Only passive production enters the pool via rate. Consumer drain is
        // handled by accumulate-and-withdraw (see run_fluid_post_execution).
        let passive = self.passive_production;
        if passive == 0 {
            return;
        }
        let current_level = self.pool_level as u64;

        // Accumulate scaled production + fractional remainder from last tick
        let accum = self.pool_remainder as i64 + passive as i64;
        let whole_mb = accum / FLUID_SCALE as i64;
        self.pool_remainder = (accum % FLUID_SCALE as i64) as u16;

        if whole_mb > 0 {
            let unclamped = current_level + whole_mb as u64;
            self.pool_level = if unclamped > self.pool_capacity as u64 {
                // Overflow clamped: discard fractional remainder to prevent
                // phantom credit when flow reverses.
                self.pool_remainder = 0;
                self.pool_capacity
            } else {
                unclamped as FluidVolume
            };
        }
    }

    /// Updates regime tracking and predicts next transition.
    ///
    /// Rates are in scaled units. To convert a pool amount (mB) into ticks
    /// at a given scaled rate: `ticks = pool_mB * FLUID_SCALE / rate_scaled`.
    fn update_regime(&mut self) {
        let total_prod = self.passive_production + self.online_production;
        let total_cons = self.online_consumption;
        let pool = self.pool_level;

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
    /// Satisfaction ratio (scaled by `FLUID_SCALE`). 1024 = 100%.
    /// May exceed 1024 when production exceeds consumption (surplus delivery).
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
    /// Returns satisfaction as a ratio. 1.0 = 100%, may exceed 1.0 when
    /// production exceeds consumption (surplus delivery).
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
        network.add_tank_capacity(100); // the provisioning floor (#229/#231)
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
        network.add_tank_capacity(100); // the provisioning floor (#229/#231)
        network.report_consumption_online(100 * FLUID_SCALE);
        network.update(1);
        assert_eq!(network.satisfaction(), FLUID_SCALE);
    }

    #[test]
    fn excess_production_uncapped() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(200);
        network.add_tank_capacity(200); // the provisioning floor (#229/#231)
        network.report_consumption_online(100 * FLUID_SCALE);
        network.update(1);
        // Satisfaction is uncapped: 200/100 = 2x delivery rate
        assert_eq!(network.satisfaction(), 2 * FLUID_SCALE);
    }

    #[test]
    fn brownout_when_pool_empty_and_underproducing() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(50);
        network.add_tank_capacity(50); // the provisioning floor (#229/#231)
        network.report_consumption_online(100 * FLUID_SCALE);
        // Pool starts empty; one tick of inflow (50) stays below one tick of
        // consumption (100), so the near-empty brownout arm engages.
        network.update(1);
        // Pool < one tick of consumption, production < consumption: brownout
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

        network.update(1);
        // update_pool adds passive production only (100 mB/tick). No consumption drain.
        assert_eq!(network.pool_level(), 100);
        assert_eq!(network.regime(), FluidRegime::PoolFilling);
    }

    #[test]
    fn pool_drains_with_net_consumption() {
        // update_pool only adds passive production. Consumer drain happens
        // externally via withdraw(). Verify that passive fills, then withdraw drains.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(1000);
        network.add_passive_source(40);
        network.report_consumption_online(100 * FLUID_SCALE);

        network.update(1);
        // Passive adds 40 mB → pool = 1040
        assert_eq!(network.pool_level(), 1040);

        // Simulate segment-level withdraw of 100 mB (consumer demand)
        network.withdraw(100);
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
        // update_pool doesn't drain. Verify withdraw() floors at zero.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(10);

        // Simulate segment-level withdraw exceeding pool
        let withdrawn = network.withdraw(100);
        assert_eq!(withdrawn, 10); // Partial withdrawal
        assert_eq!(network.pool_level(), 0);
    }

    // =========================================================================
    // Regime Transition Tests
    // =========================================================================

    #[test]
    fn regime_transition_draining_to_empty() {
        // Withdraw drains pool to 0. With passive_production = 0 and
        // consumption > 0, the next update sees an empty pool → PoolEmpty.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(100);
        network.add_passive_source(20);
        network.report_consumption_online(70 * FLUID_SCALE);

        network.update(1);
        // Passive adds 20 → pool = 120. cons > prod, pool > 0 → PoolDraining.
        assert_eq!(network.regime(), FluidRegime::PoolDraining);
        assert_eq!(network.satisfaction(), FLUID_SCALE); // pool(120) > consumption_per_tick(70)

        // Withdraw entire pool to simulate consumer drain emptying it.
        network.withdraw(120);
        assert_eq!(network.pool_level(), 0);

        // Remove passive so the pool stays empty across the next update.
        network.remove_passive_source(20);

        network.update(2);
        // No passive → pool stays 0. cons > prod(0), pool == 0 → PoolEmpty.
        assert_eq!(network.pool_level(), 0);
        assert_eq!(network.regime(), FluidRegime::PoolEmpty);
        // Brownout: prod=0, cons=70 → satisfaction = 0
        assert_eq!(network.satisfaction(), 0);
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
        // Satisfaction uncapped: 150/100 = 1.5x
        assert_eq!(network.satisfaction(), (150 * FLUID_SCALE) / 100);
        // update_pool adds passive only (150 mB/tick), no consumption drain
        assert_eq!(network.pool_level(), 150);
    }

    #[test]
    fn regime_transition_predicts_pool_empty_tick() {
        // update_pool adds passive only. Use withdraw() to simulate drain, then
        // verify the regime predictor after the pool has been reduced.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(500);
        network.add_passive_source(20);
        network.report_consumption_online(70 * FLUID_SCALE);

        network.update(1);
        // Passive adds 20 → pool = 520. Simulate consumer withdraw of 70.
        network.withdraw(70);
        assert_eq!(network.pool_level(), 450);

        // Re-update so regime predictor sees the reduced pool level.
        // withdraw set dirty since pool didn't cross 0, but we need a fresh update.
        network.update(2);
        // Passive adds 20 → pool = 470. Regime: cons(70) > prod(20), pool > 0 → PoolDraining
        assert_eq!(network.regime(), FluidRegime::PoolDraining);
        // Predicted empty at tick 2 + 470 * 1024 / (70-20)*1024 = 2 + 470/50 = 2 + 9 = 11
        assert_eq!(network.regime_transition_tick(), Some(2 + 470 / 50));
    }

    // =========================================================================
    // Satisfaction Transition Detection Tests
    // =========================================================================

    #[test]
    fn satisfaction_decreased_on_pool_to_empty_transition() {
        // Use withdraw() to simulate consumer drain. Verify satisfaction
        // transitions from full (pool covers deficit) to brownout (pool empty).
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_passive_source(50);
        network.report_consumption_online(100 * FLUID_SCALE);
        network.add_fluid(100);

        network.update(1);
        // Passive adds 50 → pool = 150. consumption_per_tick = 100.
        // pool(150) > 100 → full satisfaction.
        assert_eq!(network.pool_level(), 150);
        assert_eq!(network.satisfaction(), FLUID_SCALE);

        // Withdraw all fluid to simulate consumer drain emptying the pool.
        network.withdraw(150);
        assert_eq!(network.pool_level(), 0);
        // withdraw sets dirty when pool crosses 0 boundary.

        network.update(2);
        // Passive adds 50 → pool = 50. Pool boundary crossed (was empty, now not).
        // Recalculate: pool(50) > consumption_per_tick(100) is false → brownout.
        assert_eq!(network.pool_level(), 50);
        assert_eq!(network.satisfaction(), (50 * FLUID_SCALE) / 100);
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
        network.add_tank_capacity(100); // the provisioning floor (#229/#231)
        network.update(2);
        assert_eq!(network.satisfaction(), FLUID_SCALE);
        assert!(network.satisfaction_increased());
    }

    #[test]
    fn no_spurious_wake_when_satisfaction_stable() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(100);
        network.add_tank_capacity(100); // the provisioning floor (#229/#231)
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
        network.add_tank_capacity(100); // the provisioning floor (#229/#231)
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
        // No passive production — only online, so pool stays empty. Capacity
        // mirrors the producer-vpc provisioning floor (#229/#231).
        network.add_tank_capacity(100);
        network.report_production_online(100 * FLUID_SCALE);
        network.report_consumption_online(100 * FLUID_SCALE);

        network.update(0);
        // Pool is 0, but total_prod == total_cons → regime 3 with FLUID_SCALE
        assert_eq!(network.satisfaction(), FLUID_SCALE);

        // 5 ticks at 100%
        for tick in 1..=5 {
            network.update(tick);
        }
        assert_eq!(network.fluid_delivered(5), 5 * FLUID_SCALE);

        // Double consumption → brownout (pool is 0, prod < cons)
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
        let mut network = FluidNetwork::new();

        network.report_production_online(50 * FLUID_SCALE);
        assert_eq!(network.online_production(), 50);

        network.report_production_online(30 * FLUID_SCALE);
        assert_eq!(network.online_production(), 80);

        network.report_production_offline(50 * FLUID_SCALE);
        assert_eq!(network.online_production(), 30);
    }

    #[test]
    fn report_consumption_online_offline() {
        let mut network = FluidNetwork::new();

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
        let mut network = FluidNetwork::new();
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
        let mut network = FluidNetwork::new();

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
        // Uncapped: 80/60 * 1024 = 1365
        assert_eq!(stats.satisfaction, (80 * FLUID_SCALE) / 60);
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
    fn conservation_passive_accumulates_without_drain() {
        // update_pool only adds passive production. Without external withdraw(),
        // the pool grows by passive_production each tick.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(15000);
        network.add_fluid(5000);
        network.add_passive_source(100);
        network.report_consumption_online(100 * FLUID_SCALE);

        // 100 ticks × 100 mB/tick passive = 10000 mB added. Pool: 5000 + 10000 = 15000.
        for tick in 1..=100 {
            network.update(tick);
        }
        assert_eq!(network.pool_level(), 15000);
    }

    // =========================================================================
    // Pool Remainder Boundary Tests (Claim 4)
    // =========================================================================

    #[test]
    fn remainder_cleared_when_pool_underflows_to_zero() {
        // Withdraw drains pool to 0. Then add passive production and verify
        // no phantom debt from remainder delays pool filling.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(1);

        // Withdraw all fluid (simulating consumer drain)
        network.withdraw(1);
        assert_eq!(network.pool_level(), 0);

        // Add passive production
        network.add_passive_source(100);
        network.update(1);
        // Pool should gain exactly 100 mB (no phantom debt)
        assert_eq!(network.pool_level(), 100);
    }

    #[test]
    fn remainder_cleared_when_pool_overflows_at_capacity() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(100);
        network.add_fluid(99);
        // Passive production: 100 mB/tick
        network.add_passive_source(100);

        // Pool = 99 + 100 = 199, clamped to 100. Remainder cleared.
        network.update(1);
        assert_eq!(network.pool_level(), 100);

        // Reverse: remove passive, drain via withdraw.
        // Without remainder fix, phantom credit would delay pool draining.
        network.remove_passive_source(100);
        network.withdraw(100);
        // Pool should lose exactly 100 mB (no phantom credit from remainder)
        assert_eq!(network.pool_level(), 0);
    }

    #[test]
    fn remainder_preserved_when_pool_not_clamped() {
        // With only passive production in update_pool, rates are always
        // FLUID_SCALE-aligned (whole mB/tick), so remainder is always 0.
        // Verify that passive accumulation produces exact whole mB per tick
        // with no leftover remainder.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_passive_source(7); // 7 mB/tick → 7168 scaled

        for tick in 1..=5 {
            network.update(tick);
        }
        // 5 ticks × 7 mB/tick = 35 mB exactly (no fractional remainder)
        assert_eq!(network.pool_level(), 35);
    }

    #[test]
    fn pool_level_unaffected_by_online_production() {
        // Online (factory) production doesn't affect pool rate — it enters
        // via fluid_flow_phase deposits. Only passive production fills the pool.
        // update_pool no longer deducts consumption either (handled by withdraw).
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(1000);
        network.report_production_online(100 * FLUID_SCALE);
        network.report_consumption_online(100 * FLUID_SCALE);

        // update_pool adds only passive (0 here). Pool unchanged.
        network.update(1);
        assert_eq!(network.pool_level(), 1000);

        // Satisfaction should be full (total_prod >= total_cons)
        assert_eq!(network.satisfaction(), FLUID_SCALE);
    }

    #[test]
    fn conservation_net_drain_then_recovery() {
        // Simulate drain via withdraw(), then add production to recover.
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10000);
        network.add_fluid(500);
        network.add_passive_source(50);
        network.report_consumption_online(100 * FLUID_SCALE);

        // Drain phase: each tick adds 50 mB passive, then withdraw 100 mB.
        // Net drain = 50/tick. After 10 ticks: added 500, withdrew 1000, pool = 0.
        for tick in 1..=10 {
            network.update(tick);
            let level = network.pool_level();
            network.withdraw(100.min(level));
        }
        assert_eq!(network.pool_level(), 0);

        // Add more passive to recover: total passive = 150, cons = 100.
        network.add_passive_source(100);

        // Recovery phase: passive fills at 150 mB/tick (no consumption drain).
        // Tick 11: passive adds 150 → pool = 150.
        network.update(11);
        assert_eq!(network.regime(), FluidRegime::PoolFilling);
        assert_eq!(network.satisfaction(), (150 * FLUID_SCALE) / 100);
        assert_eq!(network.pool_level(), 150);

        // Ticks 12-20 (9 ticks): 9 × 150 = 1350.
        for tick in 12..=20 {
            network.update(tick);
        }
        // Total: 150 + 1350 = 1500.
        assert_eq!(network.pool_level(), 1500);
    }

    // =========================================================================
    // Passive Surplus Per Tick Tests
    // =========================================================================

    #[test]
    fn passive_surplus_zero_when_no_passive() {
        let mut network = FluidNetwork::new();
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

    // =========================================================================
    // pool_rate_per_tick parity tests
    //
    // Used by client-side tank cache interpolation. The rate must match actual
    // observable pool-level motion across a tick, summing passive production,
    // online production deposits, and throttled consumer withdrawals.
    // =========================================================================

    /// Passive-fill-only network: pool rises by passive_production/tick.
    #[test]
    fn pool_rate_per_tick_matches_passive_fill() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10_000);
        network.add_passive_source(100);
        // Prime satisfaction by running one tick.
        network.update(1);

        let rate = network.pool_rate_per_tick();
        assert_eq!(rate, 100, "passive-fill rate matches passive source rate");

        let before = network.pool_level();
        network.update(2);
        let after = network.pool_level();
        assert_eq!(
            (after as i64 - before as i64),
            rate,
            "pool level delta matches pool_rate_per_tick"
        );
    }

    /// Drain-dominated network with pool > 0: pool falls by
    /// (online_consumption * satisfaction - production)/tick.
    #[test]
    fn pool_rate_per_tick_matches_drain_satisfied() {
        let mut network = FluidNetwork::new();
        network.add_tank_capacity(10_000);
        network.add_fluid(5_000);
        network.add_passive_source(50);
        network.report_consumption_online(100 * FLUID_SCALE);
        network.update(1);

        // production=50, effective_consumption=100 (fully satisfied from pool).
        // net = 50 - 100 = -50 mB/tick.
        let rate = network.pool_rate_per_tick();
        assert_eq!(rate, -50);

        // Simulate a tick: update_pool adds passive (+50), consumer drains 100 (satisfied).
        let before = network.pool_level();
        let withdrew = network.withdraw(100);
        network.update(2);
        let after = network.pool_level();
        assert_eq!(withdrew, 100);
        assert_eq!(
            (after as i64 - before as i64),
            rate,
            "pool level delta (passive_fill - consumer_withdraw) matches pool_rate_per_tick"
        );
    }

    /// Brownout: consumer requests more than production and pool is empty.
    /// satisfaction drops below 1.0, effective_consumption equals production,
    /// pool stays at zero.
    #[test]
    fn pool_rate_per_tick_brownout_balances_at_zero() {
        let mut network = FluidNetwork::new();
        network.add_passive_source(50);
        network.add_tank_capacity(50); // the provisioning floor (#229/#231)
        network.report_consumption_online(100 * FLUID_SCALE);
        network.update(1);

        // satisfaction=50% (50/100), effective_consumption = 100 * 0.5 = 50.
        // net = (50 passive + 0 online) - 50 effective = 0.
        let rate = network.pool_rate_per_tick();
        assert_eq!(
            rate, 0,
            "brownout balances production against throttled draw"
        );
    }
}
