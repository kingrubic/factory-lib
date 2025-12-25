use crate::logistics::{BufferedInputConnection, BufferedOutputConnection, Connection};
use crate::power::PowerNetworkId;
use crate::scheduling::{ComponentId, SleepState, WakeEvent, WakeQueue};
use crate::types::{Energy, ItemBatch, ItemType, Runnable};
use crate::world::segment::SegmentConsumerId;

/// Number of simulation ticks.
pub type Ticks = u16;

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

    // Lazy evaluation state.
    sleep_state: SleepState,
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
            sleep_state: SleepState::new(),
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
            sleep_state: SleepState::new(),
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

    /// Returns the number of ticks remaining in the current production cycle.
    pub fn remaining_ticks_in_cycle(&self) -> Ticks {
        self.remaining_ticks_in_cycle
    }

    /// Sets the remaining ticks in the current production cycle. Used for deserialization.
    pub fn set_remaining_ticks_in_cycle(&mut self, ticks: Ticks) {
        self.remaining_ticks_in_cycle = ticks;
    }

    /// Returns the sleep state for this factory.
    pub fn sleep_state(&self) -> &SleepState {
        &self.sleep_state
    }

    /// Returns mutable access to the sleep state.
    pub fn sleep_state_mut(&mut self) -> &mut SleepState {
        &mut self.sleep_state
    }

    /// Sets the sleep state. Used for deserialization.
    pub fn set_sleep_state(&mut self, state: SleepState) {
        self.sleep_state = state;
    }

    /// Gets remaining ticks with lazy computation for accurate state observation.
    /// If the factory has been sleeping, this fast-forwards the tick counter.
    pub fn remaining_ticks_in_cycle_accurate(&mut self, current_tick: Ticks) -> Ticks {
        let elapsed = current_tick.saturating_sub(self.sleep_state.last_computed_tick);

        if elapsed > 0 && self.remaining_ticks_in_cycle > 0 {
            self.remaining_ticks_in_cycle = self.remaining_ticks_in_cycle.saturating_sub(elapsed);
            self.sleep_state.mark_computed(current_tick);
        }

        self.remaining_ticks_in_cycle
    }

    /// Lazy execution: runs the factory only if it has work to do.
    /// Returns true if the factory did meaningful work this tick.
    ///
    /// Wake targets are provided so the factory can emit wake events for
    /// upstream (when consuming inputs) and downstream (when emitting outputs).
    pub fn run_lazy(
        &mut self,
        current_tick: Ticks,
        wake_queue: &mut WakeQueue,
        upstream_targets: &[ComponentId],
        downstream_targets: &[ComponentId],
    ) -> bool {
        // Fast path 1: mid-cycle sleeping until a specific tick
        if !self.sleep_state.is_awake
            && self.remaining_ticks_in_cycle > 0
            && let Some(wake_tick) = self.sleep_state.wake_at_tick
            && current_tick < wake_tick
        {
            return false; // Mid-cycle, skip execution until wake tick
        }

        // Fast path 2: idle, waiting for event (inputs/outputs)
        // Factory is not mid-cycle and has no scheduled wake - it's waiting for an event
        if !self.sleep_state.is_awake
            && self.remaining_ticks_in_cycle == 0
            && self.sleep_state.wake_at_tick.is_none()
        {
            return false; // Idle, waiting for wake event
        }

        // Fast-forward remaining_ticks_in_cycle if we've been sleeping
        let elapsed = current_tick.saturating_sub(self.sleep_state.last_computed_tick);
        let was_mid_cycle = self.remaining_ticks_in_cycle > 0;
        if elapsed > 0 && self.remaining_ticks_in_cycle > 0 {
            self.remaining_ticks_in_cycle = self.remaining_ticks_in_cycle.saturating_sub(elapsed);
        }

        // Clear awake flag (we're processing now)
        self.sleep_state.clear_awake();
        self.sleep_state.mark_computed(current_tick);

        if self.ticks_per_cycle == 0 {
            return false;
        }

        // If we fast-forwarded to completion, emit outputs
        if was_mid_cycle && self.remaining_ticks_in_cycle == 0 {
            self.emit_outputs();
            for &target in downstream_targets {
                wake_queue.push(WakeEvent::ItemsArrived { target });
            }
            return true;
        }

        if self.remaining_ticks_in_cycle > 0 {
            self.remaining_ticks_in_cycle -= 1;

            if self.remaining_ticks_in_cycle == 0 {
                // Cycle completes; push products to outputs
                self.emit_outputs();
                // Wake downstream: output connections now have items
                for &target in downstream_targets {
                    wake_queue.push(WakeEvent::ItemsArrived { target });
                }
                return true;
            }

            // Still mid-cycle: sleep until cycle completes
            self.sleep_state
                .schedule_wake(current_tick + self.remaining_ticks_in_cycle);
            return false; // No real work done this tick
        }

        // Try to start a new cycle
        if !self.can_start_cycle() {
            // Sleep until woken by input arrival or output drain
            self.sleep_state.clear_scheduled_wake();
            return false;
        }

        self.consume_inputs();
        // Wake upstream: input connections have space now
        for &target in upstream_targets {
            wake_queue.push(WakeEvent::SpaceAvailable { target });
        }

        self.remaining_ticks_in_cycle = self.ticks_per_cycle - 1;

        if self.remaining_ticks_in_cycle == 0 {
            // 1-tick cycle: emit immediately
            self.emit_outputs();
            for &target in downstream_targets {
                wake_queue.push(WakeEvent::ItemsArrived { target });
            }
        } else {
            // Multi-tick cycle: sleep until near completion
            self.sleep_state
                .schedule_wake(current_tick + self.remaining_ticks_in_cycle);
        }

        true
    }

    /// Borrows a specific input connection if it exists.
    pub fn input_connection_mut(&mut self, index: usize) -> Option<&mut BufferedInputConnection> {
        self.input_connections.get_mut(index)
    }

    /// Borrows a specific output connection if it exists.
    pub fn output_connection_mut(&mut self, index: usize) -> Option<&mut BufferedOutputConnection> {
        self.output_connections.get_mut(index)
    }

    /// Advances the factory by a single tick, consuming inputs and producing outputs
    /// whenever a full production cycle can be completed. The factory stalls if it lacks inputs
    /// or output capacity.
    fn run_once(&mut self) {
        if self.ticks_per_cycle == 0 {
            return;
        }

        // If we're in the middle of a cycle, decrement the counter
        if self.remaining_ticks_in_cycle > 0 {
            self.remaining_ticks_in_cycle -= 1;

            if self.remaining_ticks_in_cycle == 0 {
                // Cycle completes; push products to outputs
                self.emit_outputs();
            }
            return;
        }

        // Not in a cycle - try to start one
        if !self.can_start_cycle() {
            return;
        }

        self.consume_inputs();
        // Start the cycle - subtract 1 because this tick counts as the first tick of the cycle
        self.remaining_ticks_in_cycle = self.ticks_per_cycle - 1;

        // If cycle completes immediately (1-tick cycle), emit outputs
        if self.remaining_ticks_in_cycle == 0 {
            self.emit_outputs();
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
}

impl Runnable for Factory {
    fn run(&mut self) {
        self.run_once();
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
        for _ in 0..5 {
            factory.run();
        }
        assert_eq!(factory.remaining_ticks_in_cycle, 0);
        assert!(factory.output_connections[0].is_empty());

        // Add inputs but limit output capacity so we cannot start.
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 2);
        factory.output_connections[0].set_item_filter(Some(vec![99])); // disallow output type
        for _ in 0..5 {
            factory.run();
        }
        assert_eq!(factory.remaining_ticks_in_cycle, 0);
        assert_eq!(factory.input_connections[0].buffered_item_count(), 2);
        assert!(factory.output_connections[0].is_empty());
    }

    #[test]
    fn completes_cycle_and_emits_products() {
        let mut factory = sample_factory(3);
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 2);

        for _ in 0..2 {
            factory.run();
        }
        assert_eq!(factory.remaining_ticks_in_cycle, 1);
        assert!(factory.output_connections[0].is_empty());
        assert_eq!(factory.input_connections[0].buffered_item_count(), 0);

        factory.run();
        assert_eq!(factory.remaining_ticks_in_cycle, 0);
        assert_eq!(factory.output_connections[0].buffered_item_count(), 3);
    }

    #[test]
    fn runs_multiple_cycles_when_resources_allow() {
        let mut factory = sample_factory(2);
        // Enough inputs for two cycles.
        factory.input_connections[0].inc_item_count(INPUT_TYPE, 4);
        for _ in 0..4 {
            factory.run();
        }

        assert_eq!(factory.remaining_ticks_in_cycle, 0);
        assert_eq!(factory.output_connections[0].buffered_item_count(), 6);
        assert!(factory.input_connections[0].is_empty());
    }
}
