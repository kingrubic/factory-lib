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

use super::network::FLUID_SCALE;
use factory_types::{
    FactoryId, FluidConsumerId, FluidNetworkId, FluidProducerId, FluidType, FluidVolume, Ticks,
};

/// Segment-local fluid buffer arrays for factory fluid I/O.
///
/// Consumer buffers accumulate fluid based on network satisfaction (via the
/// cumulative delivery counter). Producer buffers hold fluid until drained
/// into the network pool.
#[derive(Default, Debug, PartialEq)]
pub struct FluidBufferArrays {
    // === Consumer (input) buffers ===
    consumer_levels: Vec<FluidVolume>,
    consumer_capacities: Vec<FluidVolume>,
    consumer_volume_per_cycle: Vec<FluidVolume>,
    consumer_ticks_per_cycle: Vec<Ticks>,
    consumer_network_ids: Vec<Option<FluidNetworkId>>,
    consumer_last_observed_delivery: Vec<u64>,
    consumer_fluid_types: Vec<FluidType>,
    consumer_owners: Vec<Option<FactoryId>>,

    // === Producer (output) buffers ===
    producer_levels: Vec<FluidVolume>,
    producer_capacities: Vec<FluidVolume>,
    producer_network_ids: Vec<Option<FluidNetworkId>>,
    producer_fluid_types: Vec<FluidType>,
}

impl FluidBufferArrays {
    pub fn new() -> Self {
        Self::default()
    }

    // =========================================================================
    // Consumer Buffer Management
    // =========================================================================

    /// Adds a consumer (input) buffer for a factory's fluid input.
    ///
    /// `volume_per_cycle` and `ticks_per_cycle` are stored separately to avoid
    /// integer-division precision loss. The fill formula computes:
    /// `(delta * volume_per_cycle) / (ticks_per_cycle * FLUID_SCALE)`.
    pub fn add_consumer(
        &mut self,
        network_id: Option<FluidNetworkId>,
        capacity: FluidVolume,
        volume_per_cycle: FluidVolume,
        ticks_per_cycle: Ticks,
        fluid_type: FluidType,
    ) -> FluidConsumerId {
        let id = FluidConsumerId(self.consumer_levels.len());
        self.consumer_levels.push(0);
        self.consumer_capacities.push(capacity);
        self.consumer_volume_per_cycle.push(volume_per_cycle);
        self.consumer_ticks_per_cycle.push(ticks_per_cycle);
        self.consumer_network_ids.push(network_id);
        self.consumer_last_observed_delivery.push(0);
        self.consumer_fluid_types.push(fluid_type);
        self.consumer_owners.push(None);
        id
    }

    /// Returns the number of consumer buffers.
    pub fn consumer_count(&self) -> usize {
        self.consumer_levels.len()
    }

    /// Returns the current level of a consumer buffer.
    pub fn consumer_level(&self, id: FluidConsumerId) -> FluidVolume {
        self.consumer_levels[id.0]
    }

    /// Returns the capacity of a consumer buffer.
    pub fn consumer_capacity(&self, id: FluidConsumerId) -> FluidVolume {
        self.consumer_capacities[id.0]
    }

    /// Returns the fluid type of a consumer buffer.
    pub fn consumer_fluid_type(&self, id: FluidConsumerId) -> FluidType {
        self.consumer_fluid_types[id.0]
    }

    /// Returns the network ID for a consumer buffer.
    pub fn consumer_network_id(&self, id: FluidConsumerId) -> Option<FluidNetworkId> {
        self.consumer_network_ids[id.0]
    }

    /// Returns true if the consumer buffer has at least `amount` fluid.
    pub fn consumer_has_fluid(&self, id: FluidConsumerId, amount: FluidVolume) -> bool {
        self.consumer_levels[id.0] >= amount
    }

    /// Consumes fluid from a consumer buffer (for factory cycle start).
    ///
    /// Panics if the buffer doesn't have enough fluid. Callers must check
    /// with `consumer_has_fluid` first.
    pub fn consume_from_consumer(&mut self, id: FluidConsumerId, amount: FluidVolume) {
        debug_assert!(
            self.consumer_levels[id.0] >= amount,
            "consumer buffer {} has {} but tried to consume {}",
            id.0,
            self.consumer_levels[id.0],
            amount
        );
        self.consumer_levels[id.0] -= amount;
    }

    /// Sets the last observed delivery for a consumer buffer.
    ///
    /// Called during initialization to sync buffer with network's current delivery.
    pub fn set_consumer_last_observed_delivery(&mut self, id: FluidConsumerId, delivered: u64) {
        self.consumer_last_observed_delivery[id.0] = delivered;
    }

    /// Registers the factory that owns a consumer buffer (for reverse lookup).
    pub fn register_consumer_owner(&mut self, id: FluidConsumerId, factory: FactoryId) {
        self.consumer_owners[id.0] = Some(factory);
    }

    /// Returns the factory that owns a consumer buffer, if registered.
    pub fn factory_for_consumer(&self, id: FluidConsumerId) -> Option<FactoryId> {
        self.consumer_owners[id.0]
    }

    /// Tombstones a consumer buffer: clears its network, level, and owner.
    ///
    /// After tombstoning, the buffer is inert: `fill_consumer_buffers` skips it
    /// (network_id is None), and it holds no fluid.
    pub fn tombstone_consumer(&mut self, id: FluidConsumerId) {
        self.consumer_network_ids[id.0] = None;
        self.consumer_levels[id.0] = 0;
        self.consumer_owners[id.0] = None;
    }

    /// Tombstones a producer buffer: clears its network and level.
    pub fn tombstone_producer(&mut self, id: FluidProducerId) {
        self.producer_network_ids[id.0] = None;
        self.producer_levels[id.0] = 0;
    }

    /// Fills consumer buffers using the cumulative delivery counter.
    ///
    /// For each consumer, computes how much fluid was delivered since last observation
    /// using `delta = fluid_delivered[network_id] - last_observed`. Fill amount is
    /// `(delta * volume_per_cycle) / (ticks_per_cycle * FLUID_SCALE)`, capped at
    /// buffer capacity. Storing numerator/denominator separately avoids the
    /// precision loss that integer-dividing `volume_per_cycle / ticks_per_cycle`
    /// would introduce.
    ///
    /// Returns IDs of consumers that crossed the `volume_per_cycle` threshold
    /// (i.e., now have enough fluid for the owning factory to start a cycle).
    /// This fires on both the initial fill and subsequent refills after consumption.
    pub fn fill_consumer_buffers(&mut self, fluid_delivered: &[u64]) -> Vec<FluidConsumerId> {
        let mut woken = Vec::new();

        for i in 0..self.consumer_levels.len() {
            let Some(network_id) = self.consumer_network_ids[i] else {
                continue;
            };

            let delivered = fluid_delivered.get(network_id.0).copied().unwrap_or(0);
            let last_observed = self.consumer_last_observed_delivery[i];

            // Compute delta (may be zero if no time elapsed or no satisfaction)
            let delta = delivered.saturating_sub(last_observed);
            if delta == 0 {
                continue;
            }

            // Update last observed
            self.consumer_last_observed_delivery[i] = delivered;

            // Compute fill: (delta * volume_per_cycle) / (ticks_per_cycle * FLUID_SCALE)
            let vpc = self.consumer_volume_per_cycle[i];
            let tpc = self.consumer_ticks_per_cycle[i];
            let divisor = tpc * FLUID_SCALE;
            if divisor == 0 || vpc == 0 {
                continue;
            }
            let fill = (delta * vpc) / divisor;
            if fill == 0 {
                continue;
            }

            let prev_level = self.consumer_levels[i];
            let capacity = self.consumer_capacities[i];
            self.consumer_levels[i] = (prev_level + fill).min(capacity);

            // Wake when crossing the volume_per_cycle threshold: the factory
            // can now start a cycle. This covers both the initial fill (0 → vpc)
            // and refills after consumption (below vpc → above vpc).
            if prev_level < vpc && self.consumer_levels[i] >= vpc {
                woken.push(FluidConsumerId(i));
            }
        }

        woken
    }

    // =========================================================================
    // Producer Buffer Management
    // =========================================================================

    /// Adds a producer (output) buffer for a factory's fluid output.
    pub fn add_producer(
        &mut self,
        network_id: Option<FluidNetworkId>,
        capacity: FluidVolume,
        fluid_type: FluidType,
    ) -> FluidProducerId {
        let id = FluidProducerId(self.producer_levels.len());
        self.producer_levels.push(0);
        self.producer_capacities.push(capacity);
        self.producer_network_ids.push(network_id);
        self.producer_fluid_types.push(fluid_type);
        id
    }

    /// Returns the number of producer buffers.
    pub fn producer_count(&self) -> usize {
        self.producer_levels.len()
    }

    /// Returns the current level of a producer buffer.
    pub fn producer_level(&self, id: FluidProducerId) -> FluidVolume {
        self.producer_levels[id.0]
    }

    /// Returns the capacity of a producer buffer.
    pub fn producer_capacity(&self, id: FluidProducerId) -> FluidVolume {
        self.producer_capacities[id.0]
    }

    /// Returns the fluid type of a producer buffer.
    pub fn producer_fluid_type(&self, id: FluidProducerId) -> FluidType {
        self.producer_fluid_types[id.0]
    }

    /// Returns true if the producer buffer has space for `amount` fluid.
    pub fn producer_has_space(&self, id: FluidProducerId, amount: FluidVolume) -> bool {
        self.producer_capacities[id.0] - self.producer_levels[id.0] >= amount
    }

    /// Deposits fluid to a producer buffer (for factory cycle complete).
    ///
    /// Returns `true` if the deposit succeeded, `false` if the buffer is full.
    pub fn deposit_to_producer(&mut self, id: FluidProducerId, amount: FluidVolume) -> bool {
        let space = self.producer_capacities[id.0] - self.producer_levels[id.0];
        if space >= amount {
            self.producer_levels[id.0] += amount;
            true
        } else {
            false
        }
    }

    /// Drains all producer buffers into their fluid networks.
    ///
    /// Returns a list of (producer_id, network_id, volume) triples for deposit
    /// into `FluidNetwork`. Producer buffer levels are set to zero after draining.
    /// The caller should handle overflow from `FluidNetwork::deposit()` by calling
    /// [`return_producer_overflow`] to put un-deposited fluid back.
    pub fn drain_producer_buffers(
        &mut self,
    ) -> Vec<(FluidProducerId, FluidNetworkId, FluidVolume)> {
        let mut drained = Vec::new();

        for i in 0..self.producer_levels.len() {
            let level = self.producer_levels[i];
            if level == 0 {
                continue;
            }

            let Some(network_id) = self.producer_network_ids[i] else {
                continue;
            };

            drained.push((FluidProducerId(i), network_id, level));
            self.producer_levels[i] = 0;
        }

        drained
    }

    /// Returns overflow fluid back to a producer buffer after a failed deposit.
    ///
    /// Called when `FluidNetwork::deposit()` returns non-zero overflow.
    /// The overflow is always <= the original level, so it fits within capacity.
    pub fn return_producer_overflow(&mut self, id: FluidProducerId, overflow: FluidVolume) {
        self.producer_levels[id.0] += overflow;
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
    const VPC_10: FluidVolume = 100; // volume_per_cycle
    const TPC_10: Ticks = 10; // ticks_per_cycle (100/10 = 10 mB/tick)

    #[test]
    fn add_consumer_creates_empty_buffer() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 1000, VPC_10, TPC_10, WATER);
        assert_eq!(buffers.consumer_level(id), 0);
        assert_eq!(buffers.consumer_capacity(id), 1000);
        assert_eq!(buffers.consumer_fluid_type(id), WATER);
        assert_eq!(buffers.consumer_count(), 1);
    }

    #[test]
    fn consumer_has_fluid_check() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 1000, VPC_10, TPC_10, WATER);
        assert!(!buffers.consumer_has_fluid(id, 1));

        // Manually set level for testing
        buffers.consumer_levels[id.0] = 500;
        assert!(buffers.consumer_has_fluid(id, 500));
        assert!(!buffers.consumer_has_fluid(id, 501));
    }

    #[test]
    fn consume_from_consumer_decrements() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 1000, VPC_10, TPC_10, WATER);
        buffers.consumer_levels[id.0] = 500;

        buffers.consume_from_consumer(id, 200);
        assert_eq!(buffers.consumer_level(id), 300);

        buffers.consume_from_consumer(id, 300);
        assert_eq!(buffers.consumer_level(id), 0);
    }

    #[test]
    fn fill_consumer_buffers_basic() {
        let mut buffers = FluidBufferArrays::new();
        // 100 mB over 10 ticks = 10 mB/tick effective rate at 100%
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 1000, VPC_10, TPC_10, WATER);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // Simulate 5 ticks at 100% satisfaction (5 * 1024 = 5120 delivered)
        let fluid_delivered = vec![5 * 1024];
        let woken = buffers.fill_consumer_buffers(&fluid_delivered);

        // fill = (5120 * 100) / (10 * 1024) = 50
        assert_eq!(buffers.consumer_level(id), 50);
        // Level 50 < vpc 100: not enough for a cycle yet -> no wake
        assert!(woken.is_empty());

        // Fill 5 more ticks to cross the vpc threshold
        let fluid_delivered = vec![10 * 1024];
        let woken = buffers.fill_consumer_buffers(&fluid_delivered);
        assert_eq!(buffers.consumer_level(id), 100);
        // Crossed from below vpc to >= vpc -> woken
        assert_eq!(woken, vec![id]);
    }

    #[test]
    fn fill_consumer_buffers_partial_satisfaction() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 1000, VPC_10, TPC_10, WATER);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // 10 ticks at 50% satisfaction (10 * 512 = 5120 delivered)
        let fluid_delivered = vec![10 * 512];
        let woken = buffers.fill_consumer_buffers(&fluid_delivered);

        // fill = (5120 * 100) / (10 * 1024) = 50 (same as 5 ticks at 100%)
        assert_eq!(buffers.consumer_level(id), 50);
        // Level 50 < vpc 100: not enough for a cycle -> no wake
        assert!(woken.is_empty());
    }

    #[test]
    fn fill_consumer_buffers_capped_at_capacity() {
        let mut buffers = FluidBufferArrays::new();
        // 500 mB over 10 ticks = 50 mB/tick
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 100, 500, TPC_10, WATER);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // 100 ticks at 100% satisfaction
        let fluid_delivered = vec![100 * 1024];
        buffers.fill_consumer_buffers(&fluid_delivered);

        // fill = (102400 * 500) / (10 * 1024) = 5000, but capped at 100
        assert_eq!(buffers.consumer_level(id), 100);
    }

    #[test]
    fn fill_consumer_buffers_incremental() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 1000, VPC_10, TPC_10, WATER);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // First fill: 5 ticks at 100%
        let fluid_delivered = vec![5 * 1024];
        buffers.fill_consumer_buffers(&fluid_delivered);
        assert_eq!(buffers.consumer_level(id), 50);

        // Second fill: 5 more ticks at 100% (total 10 ticks)
        let fluid_delivered = vec![10 * 1024];
        buffers.fill_consumer_buffers(&fluid_delivered);
        assert_eq!(buffers.consumer_level(id), 100); // 50 + 50
    }

    #[test]
    fn fill_consumer_no_wake_when_already_above_threshold() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 1000, VPC_10, TPC_10, WATER);
        buffers.consumer_levels[id.0] = 100; // Already at vpc threshold
        buffers.set_consumer_last_observed_delivery(id, 0);

        let fluid_delivered = vec![5 * 1024];
        let woken = buffers.fill_consumer_buffers(&fluid_delivered);

        // Buffer already >= vpc -> no wake (threshold not crossed)
        assert!(woken.is_empty());
        assert_eq!(buffers.consumer_level(id), 150); // 100 + 50
    }

    #[test]
    fn fill_consumer_no_network_skipped() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(None, 1000, VPC_10, TPC_10, WATER);

        let fluid_delivered = vec![5 * 1024];
        let woken = buffers.fill_consumer_buffers(&fluid_delivered);

        assert_eq!(buffers.consumer_level(id), 0);
        assert!(woken.is_empty());
    }

    #[test]
    fn fill_consumer_zero_delta_no_change() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 1000, VPC_10, TPC_10, WATER);
        buffers.set_consumer_last_observed_delivery(id, 5000);

        // Delivered = last_observed -> delta = 0
        let fluid_delivered = vec![5000];
        let woken = buffers.fill_consumer_buffers(&fluid_delivered);

        assert_eq!(buffers.consumer_level(id), 0);
        assert!(woken.is_empty());
    }

    #[test]
    fn multiple_consumers_on_different_networks() {
        let mut buffers = FluidBufferArrays::new();
        // c0: 100 mB over 10 ticks = 10 mB/tick
        let c0 = buffers.add_consumer(Some(FluidNetworkId(0)), 1000, VPC_10, TPC_10, WATER);
        // c1: 200 mB over 10 ticks = 20 mB/tick
        let c1 = buffers.add_consumer(Some(FluidNetworkId(1)), 1000, 200, TPC_10, STEAM);
        buffers.set_consumer_last_observed_delivery(c0, 0);
        buffers.set_consumer_last_observed_delivery(c1, 0);

        // Network 0: 10 ticks at 100%, Network 1: 10 ticks at 100%
        let fluid_delivered = vec![10 * 1024, 10 * 1024];
        let woken = buffers.fill_consumer_buffers(&fluid_delivered);

        // c0: (10240 * 100) / (10 * 1024) = 100, crosses vpc=100 threshold
        assert_eq!(buffers.consumer_level(c0), 100);
        // c1: (10240 * 200) / (10 * 1024) = 200, crosses vpc=200 threshold
        assert_eq!(buffers.consumer_level(c1), 200);
        assert_eq!(woken.len(), 2);
    }

    #[test]
    fn fill_consumer_exact_precision_non_divisible() {
        let mut buffers = FluidBufferArrays::new();
        // 100 mB over 60 ticks: integer demand_rate would be 1, losing 40 mB.
        // With (vpc, tpc) pair the fill is exact.
        let id = buffers.add_consumer(Some(FluidNetworkId(0)), 10000, 100, 60, WATER);
        buffers.set_consumer_last_observed_delivery(id, 0);

        // Simulate exactly 60 ticks at 100% satisfaction
        let fluid_delivered = vec![60 * 1024];
        buffers.fill_consumer_buffers(&fluid_delivered);

        // fill = (60 * 1024 * 100) / (60 * 1024) = 100 (exact!)
        assert_eq!(buffers.consumer_level(id), 100);
    }

    // =========================================================================
    // Producer Buffer Tests
    // =========================================================================

    #[test]
    fn add_producer_creates_empty_buffer() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(Some(FluidNetworkId(0)), 500, WATER);
        assert_eq!(buffers.producer_level(id), 0);
        assert_eq!(buffers.producer_capacity(id), 500);
        assert_eq!(buffers.producer_fluid_type(id), WATER);
        assert_eq!(buffers.producer_count(), 1);
    }

    #[test]
    fn producer_has_space_check() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(Some(FluidNetworkId(0)), 500, WATER);

        assert!(buffers.producer_has_space(id, 500));
        assert!(!buffers.producer_has_space(id, 501));

        buffers.producer_levels[id.0] = 300;
        assert!(buffers.producer_has_space(id, 200));
        assert!(!buffers.producer_has_space(id, 201));
    }

    #[test]
    fn deposit_to_producer_succeeds() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(Some(FluidNetworkId(0)), 500, WATER);

        assert!(buffers.deposit_to_producer(id, 200));
        assert_eq!(buffers.producer_level(id), 200);

        assert!(buffers.deposit_to_producer(id, 300));
        assert_eq!(buffers.producer_level(id), 500);
    }

    #[test]
    fn deposit_to_producer_fails_when_full() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(Some(FluidNetworkId(0)), 500, WATER);

        assert!(buffers.deposit_to_producer(id, 500));
        assert!(!buffers.deposit_to_producer(id, 1));
        assert_eq!(buffers.producer_level(id), 500); // Unchanged
    }

    #[test]
    fn drain_producer_buffers_basic() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(Some(FluidNetworkId(0)), 500, WATER);
        buffers.deposit_to_producer(id, 200);

        let drained = buffers.drain_producer_buffers();
        assert_eq!(drained, vec![(id, FluidNetworkId(0), 200)]);
        assert_eq!(buffers.producer_level(id), 0);
    }

    #[test]
    fn drain_producer_buffers_skips_empty() {
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(Some(FluidNetworkId(0)), 500, WATER);
        let _p1 = buffers.add_producer(Some(FluidNetworkId(1)), 500, STEAM);
        buffers.deposit_to_producer(p0, 100);
        // p1 is empty

        let drained = buffers.drain_producer_buffers();
        assert_eq!(drained, vec![(p0, FluidNetworkId(0), 100)]);
    }

    #[test]
    fn drain_producer_no_network_skipped() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(None, 500, WATER);
        buffers.producer_levels[id.0] = 100;

        let drained = buffers.drain_producer_buffers();
        assert!(drained.is_empty());
        // Level unchanged since we can't drain without a network
        assert_eq!(buffers.producer_level(id), 100);
    }

    #[test]
    fn drain_multiple_producers_same_network() {
        let mut buffers = FluidBufferArrays::new();
        let p0 = buffers.add_producer(Some(FluidNetworkId(0)), 500, WATER);
        let p1 = buffers.add_producer(Some(FluidNetworkId(0)), 500, WATER);
        buffers.deposit_to_producer(p0, 100);
        buffers.deposit_to_producer(p1, 200);

        let drained = buffers.drain_producer_buffers();
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0], (p0, FluidNetworkId(0), 100));
        assert_eq!(drained[1], (p1, FluidNetworkId(0), 200));

        assert_eq!(buffers.producer_level(p0), 0);
        assert_eq!(buffers.producer_level(p1), 0);
    }

    #[test]
    fn return_producer_overflow_restores_fluid() {
        let mut buffers = FluidBufferArrays::new();
        let id = buffers.add_producer(Some(FluidNetworkId(0)), 500, WATER);
        buffers.deposit_to_producer(id, 300);

        // Drain all producer buffers (zeros the level)
        let drained = buffers.drain_producer_buffers();
        assert_eq!(drained.len(), 1);
        assert_eq!(buffers.producer_level(id), 0);

        // Simulate partial deposit: 100 of 300 couldn't fit in the network pool
        buffers.return_producer_overflow(id, 100);
        assert_eq!(buffers.producer_level(id), 100);
    }
}
