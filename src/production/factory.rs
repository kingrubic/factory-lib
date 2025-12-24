use crate::logistics::{BufferedInputConnection, BufferedOutputConnection, Connection};
use crate::power::PowerNetworkId;
use crate::types::{Energy, ItemBatch, ItemType, Runnable, Ticks};
use crate::world::segment::SegmentConsumerId;

#[derive(Debug, Clone)]
pub struct Factory {
    // The items this factory consumes per cycle.
    input_requirements: Vec<ItemBatch>,
    // The input belt connections providing items to this factory.
    input_connections: Vec<BufferedInputConnection>,

    // The items this factory produces per cycle.
    output_products: Vec<ItemBatch>,
    // The output belt connections receiving items from this factory.
    output_connections: Vec<BufferedOutputConnection>,

    // The number of ticks it takes to complete one production cycle.
    ticks_per_cycle: Ticks,
    // The number of ticks remaining in the current production cycle.
    remaining_ticks_in_cycle: Ticks,

    // Power system integration.
    // Segment-local consumer ID (set during segment construction).
    power_consumer_id: Option<SegmentConsumerId>,
    // Energy required per tick of operation (Joules).
    energy_per_tick: Energy,
    // Energy buffer capacity (Joules).
    energy_buffer_capacity: Energy,
    // Which power network this factory belongs to (for segment registration).
    network_id: Option<PowerNetworkId>,
}

#[derive(Debug, Clone)]
pub struct FactoryCoreParams {
    pub input_requirements: Vec<ItemBatch>,
    pub input_connections: Vec<BufferedInputConnection>,
    pub output_products: Vec<ItemBatch>,
    pub output_connections: Vec<BufferedOutputConnection>,
    pub ticks_per_cycle: Ticks,
}

#[derive(Debug, Clone, Copy)]
pub struct FactoryPowerParams {
    pub energy_per_tick: Energy,
    pub energy_buffer_capacity: Energy,
    pub network_id: PowerNetworkId,
}

impl Factory {
    pub fn new(core: FactoryCoreParams) -> Self {
        Self {
            input_requirements: core.input_requirements,
            input_connections: core.input_connections,
            output_products: core.output_products,
            output_connections: core.output_connections,
            ticks_per_cycle: core.ticks_per_cycle,
            remaining_ticks_in_cycle: 0,
            power_consumer_id: None,
            energy_per_tick: 0,
            energy_buffer_capacity: 0,
            network_id: None,
        }
    }

    /// Creates a new factory with power requirements.
    pub fn with_power(core: FactoryCoreParams, power: FactoryPowerParams) -> Self {
        Self {
            input_requirements: core.input_requirements,
            input_connections: core.input_connections,
            output_products: core.output_products,
            output_connections: core.output_connections,
            ticks_per_cycle: core.ticks_per_cycle,
            remaining_ticks_in_cycle: 0,
            power_consumer_id: None,
            energy_per_tick: power.energy_per_tick,
            energy_buffer_capacity: power.energy_buffer_capacity,
            network_id: Some(power.network_id),
        }
    }

    /// Sets the power consumer ID for this factory.
    pub fn set_power_consumer(&mut self, consumer_id: SegmentConsumerId) {
        self.power_consumer_id = Some(consumer_id);
    }

    /// Returns the power consumer ID if set.
    pub fn power_consumer_id(&self) -> Option<SegmentConsumerId> {
        self.power_consumer_id
    }

    /// Returns the energy required per tick of operation.
    pub fn energy_per_tick(&self) -> Energy {
        self.energy_per_tick
    }

    /// Returns the energy buffer capacity.
    pub fn energy_buffer_capacity(&self) -> Energy {
        self.energy_buffer_capacity
    }

    /// Returns the power network ID if set.
    pub fn network_id(&self) -> Option<PowerNetworkId> {
        self.network_id
    }

    /// Returns the input requirements for this factory.
    pub fn input_requirements(&self) -> &[ItemBatch] {
        &self.input_requirements
    }

    /// Returns the output products for this factory.
    pub fn output_products(&self) -> &[ItemBatch] {
        &self.output_products
    }

    /// Returns the input connections for this factory.
    pub fn input_connections(&self) -> &[BufferedInputConnection] {
        &self.input_connections
    }

    /// Returns the output connections for this factory.
    pub fn output_connections(&self) -> &[BufferedOutputConnection] {
        &self.output_connections
    }

    /// Returns the number of ticks per production cycle.
    pub fn ticks_per_cycle(&self) -> Ticks {
        self.ticks_per_cycle
    }

    /// Borrows a specific input connection if it exists.
    pub fn input_connection_mut(&mut self, index: usize) -> Option<&mut BufferedInputConnection> {
        self.input_connections.get_mut(index)
    }

    /// Borrows a specific output connection if it exists.
    pub fn output_connection_mut(&mut self, index: usize) -> Option<&mut BufferedOutputConnection> {
        self.output_connections.get_mut(index)
    }

    /// Returns a reference to all input connections.
    pub fn input_connections(&self) -> &[BufferedInputConnection] {
        &self.input_connections
    }

    /// Returns a reference to all output connections.
    pub fn output_connections(&self) -> &[BufferedOutputConnection] {
        &self.output_connections
    }

    /// Compute the maximum number of ticks that can be safely batched
    /// while maintaining determinism (no buffer overflow/underflow).
    ///
    /// The horizon is bounded by:
    /// - Input buffers: ticks until any required input empties
    /// - Output buffers: ticks until any output fills
    /// - Cycle state: if mid-cycle, bounded by remaining ticks in cycle
    pub fn safe_horizon(&self) -> Ticks {
        let mut horizon = Ticks::MAX;

        // Input constraint: ticks until any input buffer empties
        for conn in &self.input_connections {
            if conn.buffered_item_count() > 0 {
                horizon = horizon.min(conn.ticks_until_empty());
            }
        }

        // Output constraint: ticks until any output buffer fills
        for conn in &self.output_connections {
            let ticks_until_full = conn.ticks_until_full();
            if ticks_until_full > 0 {
                horizon = horizon.min(ticks_until_full);
            }
        }

        // Cycle boundary: if mid-cycle, we can batch until cycle completes
        // (cycle completion itself is fine to batch through, but state changes)
        if self.remaining_ticks_in_cycle > 0 {
            horizon = horizon.min(self.remaining_ticks_in_cycle);
        }

        horizon.max(1)
    }

    /// Advances the factory by the given number of `ticks`, consuming inputs and producing outputs
    /// whenever a full production cycle can be completed. The factory stalls if it lacks inputs
    /// or output capacity.
    fn run_internal(&mut self, mut ticks: Ticks) {
        if self.ticks_per_cycle == 0 {
            return;
        }

        // TODO: batch processing for efficiency if ticks is large compared to ticks_per_cycle
        while ticks > 0 {
            if self.remaining_ticks_in_cycle > 0 {
                let spent = self.remaining_ticks_in_cycle.min(ticks);
                self.remaining_ticks_in_cycle -= spent;
                ticks -= spent;

                if self.remaining_ticks_in_cycle > 0 {
                    break;
                }

                // Cycle completes; push products to outputs before potentially starting the next cycle.
                self.emit_outputs();
            }

            if ticks == 0 {
                break;
            }

            if !self.can_start_cycle() {
                break;
            }

            self.consume_inputs();
            self.remaining_ticks_in_cycle = self.ticks_per_cycle;
        }
    }

    fn can_start_cycle(&self) -> bool {
        // Check that all input requirements are buffered across the available inputs.
        let inputs_satisfied = self
            .input_requirements
            .iter()
            .all(|req| self.available_input_items(req.item_type) >= req.quantity);
        if !inputs_satisfied {
            return false;
        }

        // Ensure there is room to place all outputs when the cycle completes.
        self.output_products
            .iter()
            .all(|product| self.available_output_capacity(product.item_type) >= product.quantity)
    }

    fn available_input_items(&self, item_type: ItemType) -> u32 {
        self.input_connections
            .iter()
            .filter(|c| c.current_item_type() == Some(item_type))
            .map(|c| c.buffered_item_count() as u32)
            .sum()
    }

    fn available_output_capacity(&self, item_type: ItemType) -> u32 {
        self.output_connections
            .iter()
            .filter(|c| c.can_take_item_type(item_type))
            .map(|c| c.max_acceptable_item_count() as u32)
            .sum()
    }

    fn consume_inputs(&mut self) {
        for req in &self.input_requirements {
            let mut remaining = req.quantity;
            for connection in self.input_connections.iter_mut() {
                if remaining == 0 {
                    break;
                }

                if connection.current_item_type() != Some(req.item_type) {
                    continue;
                }

                let available = connection.buffered_item_count() as u32;
                if available == 0 {
                    continue;
                }

                let mut to_take = available.min(remaining);
                while to_take > 0 {
                    let chunk = to_take.min(u16::MAX as u32) as u16;
                    let leftover = connection.dec_item_count(chunk);
                    let removed = chunk as u32 - leftover as u32;
                    remaining = remaining.saturating_sub(removed);
                    to_take = to_take.saturating_sub(removed);

                    if leftover > 0 {
                        break;
                    }
                }
            }

            debug_assert!(
                remaining == 0,
                "inputs were validated before consuming; unexpected shortage"
            );
        }
    }

    fn emit_outputs(&mut self) {
        for product in &self.output_products {
            let mut remaining = product.quantity;
            for connection in self.output_connections.iter_mut() {
                if remaining == 0 {
                    break;
                }

                if !connection.can_take_item_type(product.item_type) {
                    continue;
                }

                let capacity = connection.max_acceptable_item_count() as u32;
                if capacity == 0 {
                    continue;
                }

                let mut to_give = remaining.min(capacity);
                while to_give > 0 {
                    let chunk = to_give.min(u16::MAX as u32) as u16;
                    let leftover = connection.inc_item_count(product.item_type, chunk);
                    let added = chunk as u32 - leftover as u32;
                    remaining = remaining.saturating_sub(added);
                    to_give = to_give.saturating_sub(added);

                    if leftover > 0 {
                        break;
                    }
                }
            }

            debug_assert!(
                remaining == 0,
                "outputs were validated before emitting; unexpected blockage"
            );
        }
    }

    /// Compute the maximum number of complete production cycles that can be
    /// executed given available inputs, output capacity, and time.
    ///
    /// This enables batch execution by computing how many cycles can run
    /// without any intermediate state changes.
    pub fn compute_completable_cycles(&self, ticks: Ticks) -> u32 {
        if self.ticks_per_cycle == 0 {
            return 0;
        }

        // Maximum cycles by available time
        let max_by_time = (ticks / self.ticks_per_cycle) as u32;
        if max_by_time == 0 {
            return 0;
        }

        // Maximum cycles by input availability
        let mut max_by_inputs = u32::MAX;
        for req in &self.input_requirements {
            if req.quantity > 0 {
                let available = self.available_input_items(req.item_type);
                let cycles = available / req.quantity;
                max_by_inputs = max_by_inputs.min(cycles);
            }
        }

        // Maximum cycles by output capacity
        let mut max_by_outputs = u32::MAX;
        for product in &self.output_products {
            if product.quantity > 0 {
                let capacity = self.available_output_capacity(product.item_type);
                let cycles = capacity / product.quantity;
                max_by_outputs = max_by_outputs.min(cycles);
            }
        }

        max_by_time.min(max_by_inputs).min(max_by_outputs)
    }

    /// Consume inputs for multiple production cycles at once.
    fn consume_inputs_batch(&mut self, cycles: u32) {
        for req in &self.input_requirements {
            let total_to_consume = req.quantity * cycles;
            let mut remaining = total_to_consume;

            for connection in self.input_connections.iter_mut() {
                if remaining == 0 {
                    break;
                }

                if connection.current_item_type() != Some(req.item_type) {
                    continue;
                }

                let available = connection.buffered_item_count() as u32;
                if available == 0 {
                    continue;
                }

                let to_take = available.min(remaining);
                // Handle u16 overflow by chunking
                let mut remaining_to_take = to_take;
                while remaining_to_take > 0 {
                    let chunk = remaining_to_take.min(u16::MAX as u32) as u16;
                    let leftover = connection.dec_item_count(chunk);
                    let removed = chunk as u32 - leftover as u32;
                    remaining = remaining.saturating_sub(removed);
                    remaining_to_take = remaining_to_take.saturating_sub(removed);
                    if leftover > 0 {
                        break;
                    }
                }
            }

            debug_assert!(
                remaining == 0,
                "batch inputs were validated before consuming; unexpected shortage"
            );
        }
    }

    /// Emit outputs for multiple production cycles at once.
    fn emit_outputs_batch(&mut self, cycles: u32) {
        for product in &self.output_products {
            let total_to_emit = product.quantity * cycles;
            let mut remaining = total_to_emit;

            for connection in self.output_connections.iter_mut() {
                if remaining == 0 {
                    break;
                }

                if !connection.can_take_item_type(product.item_type) {
                    continue;
                }

                let capacity = connection.max_acceptable_item_count() as u32;
                if capacity == 0 {
                    continue;
                }

                let to_give = remaining.min(capacity);
                // Handle u16 overflow by chunking
                let mut remaining_to_give = to_give;
                while remaining_to_give > 0 {
                    let chunk = remaining_to_give.min(u16::MAX as u32) as u16;
                    let leftover = connection.inc_item_count(product.item_type, chunk);
                    let added = chunk as u32 - leftover as u32;
                    remaining = remaining.saturating_sub(added);
                    remaining_to_give = remaining_to_give.saturating_sub(added);
                    if leftover > 0 {
                        break;
                    }
                }
            }

            debug_assert!(
                remaining == 0,
                "batch outputs were validated before emitting; unexpected blockage"
            );
        }
    }

    /// Run with batch optimization when possible.
    ///
    /// This attempts to compute and execute multiple cycles at once when
    /// the factory is not mid-cycle and has sufficient resources.
    pub fn run_batched(&mut self, mut ticks: Ticks) {
        if self.ticks_per_cycle == 0 {
            return;
        }

        // If not mid-cycle, try to batch multiple complete cycles
        if self.remaining_ticks_in_cycle == 0 {
            let full_cycles = self.compute_completable_cycles(ticks);
            if full_cycles > 0 {
                self.consume_inputs_batch(full_cycles);
                self.emit_outputs_batch(full_cycles);
                let ticks_consumed = full_cycles * self.ticks_per_cycle as u32;
                ticks -= ticks_consumed as Ticks;
            }
        }

        // Handle remaining ticks with standard tick-by-tick logic
        if ticks > 0 {
            self.run_internal(ticks);
        }
    }
}

impl Runnable for Factory {
    fn run(&mut self, ticks: Ticks) {
        self.run_internal(ticks);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INPUT_TYPE: ItemType = 1;
    const OUTPUT_TYPE: ItemType = 2;

    fn sample_factory(ticks_per_cycle: Ticks) -> Factory {
        Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: INPUT_TYPE,
                quantity: 2,
            }],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: OUTPUT_TYPE,
                quantity: 3,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 3, None)],
            ticks_per_cycle,
        })
    }

    #[test]
    fn stalls_without_inputs_or_outputs() {
        let mut factory = sample_factory(3);

        // No inputs buffered yet.
        factory.run(5);
        assert_eq!(factory.remaining_ticks_in_cycle, 0);
        assert!(factory.output_connections[0].is_empty());

        // Add inputs but limit output capacity so we cannot start.
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 2);
        factory.output_connections[0].set_item_filter(Some(vec![99])); // disallow output type
        factory.run(5);
        assert_eq!(factory.remaining_ticks_in_cycle, 0);
        assert_eq!(factory.input_connections[0].buffered_item_count(), 2);
        assert!(factory.output_connections[0].is_empty());
    }

    #[test]
    fn completes_cycle_and_emits_products() {
        let mut factory = sample_factory(3);
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 2);

        factory.run(2);
        assert_eq!(factory.remaining_ticks_in_cycle, 1);
        assert!(factory.output_connections[0].is_empty());
        assert_eq!(factory.input_connections[0].buffered_item_count(), 0);

        factory.run(1);
        assert_eq!(factory.remaining_ticks_in_cycle, 0);
        assert_eq!(factory.output_connections[0].buffered_item_count(), 3);
    }

    #[test]
    fn runs_multiple_cycles_when_resources_allow() {
        let mut factory = sample_factory(2);
        // Enough inputs for two cycles.
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 4);
        factory.run(4);

        assert_eq!(factory.remaining_ticks_in_cycle, 0);
        assert_eq!(factory.output_connections[0].buffered_item_count(), 6);
        assert!(factory.input_connections[0].is_empty());
    }

    #[test]
    fn batch_execution_equivalent_to_sequential() {
        // Run two identical factories: one with run_batched, one with repeated run(1)
        let mut factory_batched = sample_factory(2);
        let mut factory_sequential = sample_factory(2);

        // Set up identical inputs for 5 cycles
        factory_batched.input_connections[0].inc_item_count(INPUT_TYPE, 10);
        factory_sequential.input_connections[0].inc_item_count(INPUT_TYPE, 10);

        // Run batched version
        factory_batched.run_batched(10);

        // Run sequential version
        for _ in 0..10 {
            factory_sequential.run(1);
        }

        // Both should have identical state
        assert_eq!(
            factory_batched.input_connections[0].buffered_item_count(),
            factory_sequential.input_connections[0].buffered_item_count()
        );
        assert_eq!(
            factory_batched.output_connections[0].buffered_item_count(),
            factory_sequential.output_connections[0].buffered_item_count()
        );
        assert_eq!(
            factory_batched.remaining_ticks_in_cycle,
            factory_sequential.remaining_ticks_in_cycle
        );
    }

    #[test]
    fn compute_completable_cycles_respects_inputs() {
        let mut factory = sample_factory(2);
        // 6 inputs / 2 per cycle = 3 cycles
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 6);

        assert_eq!(factory.compute_completable_cycles(100), 3);
    }

    #[test]
    fn compute_completable_cycles_respects_outputs() {
        let mut factory = sample_factory(2);
        // Plenty of inputs
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 100);
        // Output capacity is 10, 3 per cycle = 3 cycles max
        assert_eq!(factory.compute_completable_cycles(100), 3);
    }

    #[test]
    fn compute_completable_cycles_respects_time() {
        let mut factory = sample_factory(3);
        // Plenty of inputs
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 100);
        // 7 ticks / 3 per cycle = 2 cycles
        assert_eq!(factory.compute_completable_cycles(7), 2);
    }

    #[test]
    fn safe_horizon_bounded_by_inputs() {
        let mut factory = sample_factory(2);
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 5);
        // max_rate is 1 by default, so 5 items = 5 ticks
        let horizon = factory.safe_horizon();
        assert!(horizon >= 1);
        assert!(horizon <= 5);
    }

    #[test]
    fn safe_horizon_bounded_by_outputs() {
        let mut factory = sample_factory(2);
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 100);
        // Output has capacity 10, max_rate is 1, so 10 ticks
        let horizon = factory.safe_horizon();
        assert!(horizon >= 1);
        assert!(horizon <= 10);
    }
}
