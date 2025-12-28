use crate::execution::{ComponentId, SleepState, WakeEvent, WakeQueue};
use crate::logistics::{BufferedInputConnection, BufferedOutputConnection, Connection};
use crate::power::PowerNetworkId;
use crate::types::{Energy, ItemBatch, Ticks};
use crate::world::segment::SegmentConsumerId;

/// Identifies a factory within a FactoryArrays collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FactoryId(pub usize);

/// Immutable configuration data for a factory.
/// Separated from hot execution state for cache efficiency in SoA layouts.
#[derive(Debug, Clone)]
pub struct FactoryConfig {
    /// Items consumed per production cycle.
    pub input_requirements: Vec<ItemBatch>,
    /// Items produced per production cycle.
    pub output_products: Vec<ItemBatch>,
    /// Energy required per tick of operation (Joules).
    pub energy_per_tick: Energy,
    /// Energy buffer capacity (Joules).
    pub energy_buffer_capacity: Energy,
    /// Power network this factory belongs to.
    pub network_id: Option<PowerNetworkId>,
}

/// SoA layout for factory hot-path execution data.
/// Indexed by FactoryId (dense indices within segment).
#[derive(Debug, Default)]
pub struct FactoryArrays {
    // === HOT PATH (every tick) ===
    /// SleepState.is_awake - checked every tick
    is_awake: Vec<bool>,
    /// SleepState.wake_at_tick - checked during wake_timed_components
    wake_at_tick: Vec<Option<Ticks>>,
    /// Remaining ticks until cycle completes (fast-forward capable)
    remaining_ticks_in_cycle: Vec<Ticks>,
    /// SleepState.last_computed_tick - for lazy fast-forward
    last_computed_tick: Vec<Ticks>,

    // === WARM PATH (cycle start/complete) ===
    /// Ticks per production cycle
    ticks_per_cycle: Vec<Ticks>,
    /// Input belt connections providing items to factories.
    input_connections: Vec<Vec<BufferedInputConnection>>,
    /// Output belt connections receiving items from factories.
    output_connections: Vec<Vec<BufferedOutputConnection>>,

    // === COLD PATH (construction, rarely accessed) ===
    /// Factory configurations (input requirements, output production, energy config)
    configs: Vec<FactoryConfig>,
    /// Segment-local consumer ID for power (set during segment construction).
    power_consumer_ids: Vec<Option<SegmentConsumerId>>,
}

impl FactoryArrays {
    /// Creates a new empty factory arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of factories tracked.
    pub fn len(&self) -> usize {
        self.is_awake.len()
    }

    /// Returns true if there are no factories.
    pub fn is_empty(&self) -> bool {
        self.is_awake.is_empty()
    }

    /// Adds a factory's execution state to the arrays.
    /// Returns the FactoryId for the new entry.
    pub fn add(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: Ticks,
        input_connections: Vec<BufferedInputConnection>,
        output_connections: Vec<BufferedOutputConnection>,
    ) -> FactoryId {
        let id = FactoryId(self.is_awake.len());
        self.is_awake.push(true); // Start awake
        self.wake_at_tick.push(None);
        self.remaining_ticks_in_cycle.push(0);
        self.last_computed_tick.push(0);
        self.ticks_per_cycle.push(ticks_per_cycle);
        self.input_connections.push(input_connections);
        self.output_connections.push(output_connections);
        self.configs.push(config);
        self.power_consumer_ids.push(None);
        id
    }

    /// Adds a factory with initial runtime state (for deserialization).
    pub fn add_with_state(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: Ticks,
        input_connections: Vec<BufferedInputConnection>,
        output_connections: Vec<BufferedOutputConnection>,
        remaining_ticks_in_cycle: Ticks,
        sleep_state: &SleepState,
    ) -> FactoryId {
        let id = FactoryId(self.is_awake.len());
        self.is_awake.push(sleep_state.is_awake);
        self.wake_at_tick.push(sleep_state.wake_at_tick);
        self.remaining_ticks_in_cycle.push(remaining_ticks_in_cycle);
        self.last_computed_tick.push(sleep_state.last_computed_tick);
        self.ticks_per_cycle.push(ticks_per_cycle);
        self.input_connections.push(input_connections);
        self.output_connections.push(output_connections);
        self.configs.push(config);
        self.power_consumer_ids.push(None);
        id
    }

    /// Returns whether a factory is awake.
    #[inline]
    pub fn is_awake(&self, id: FactoryId) -> bool {
        self.is_awake.get(id.0).copied().unwrap_or(false)
    }

    /// Sets whether a factory is awake.
    #[inline]
    pub fn set_awake(&mut self, id: FactoryId, awake: bool) {
        if let Some(slot) = self.is_awake.get_mut(id.0) {
            *slot = awake;
        }
    }

    /// Wakes a factory.
    #[inline]
    pub fn wake(&mut self, id: FactoryId) {
        self.set_awake(id, true);
    }

    /// Clears the awake flag for a factory.
    #[inline]
    pub fn clear_awake(&mut self, id: FactoryId) {
        self.set_awake(id, false);
    }

    /// Returns the wake_at_tick for a factory.
    #[inline]
    pub fn wake_at_tick(&self, id: FactoryId) -> Option<Ticks> {
        self.wake_at_tick.get(id.0).copied().flatten()
    }

    /// Schedules a timed wake for a factory.
    #[inline]
    pub fn schedule_wake(&mut self, id: FactoryId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.0) {
            *slot = Some(tick);
        }
    }

    /// Clears a scheduled wake for a factory.
    #[inline]
    pub fn clear_scheduled_wake(&mut self, id: FactoryId) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.0) {
            *slot = None;
        }
    }

    /// Returns the remaining ticks in cycle for a factory.
    #[inline]
    pub fn remaining_ticks_in_cycle(&self, id: FactoryId) -> Ticks {
        self.remaining_ticks_in_cycle
            .get(id.0)
            .copied()
            .unwrap_or(0)
    }

    /// Sets the remaining ticks in cycle for a factory.
    #[inline]
    pub fn set_remaining_ticks_in_cycle(&mut self, id: FactoryId, ticks: Ticks) {
        if let Some(slot) = self.remaining_ticks_in_cycle.get_mut(id.0) {
            *slot = ticks;
        }
    }

    /// Returns the last computed tick for a factory.
    #[inline]
    pub fn last_computed_tick(&self, id: FactoryId) -> Ticks {
        self.last_computed_tick.get(id.0).copied().unwrap_or(0)
    }

    /// Marks a factory as computed at the given tick.
    #[inline]
    pub fn mark_computed(&mut self, id: FactoryId, tick: Ticks) {
        if let Some(slot) = self.last_computed_tick.get_mut(id.0) {
            *slot = tick;
        }
    }

    /// Returns the ticks per cycle for a factory.
    #[inline]
    pub fn ticks_per_cycle(&self, id: FactoryId) -> Ticks {
        self.ticks_per_cycle.get(id.0).copied().unwrap_or(0)
    }

    /// Returns the configuration for a factory.
    pub fn config(&self, id: FactoryId) -> Option<&FactoryConfig> {
        self.configs.get(id.0)
    }

    /// Returns the input connections for a factory.
    pub fn input_connections(&self, id: FactoryId) -> &[BufferedInputConnection] {
        self.input_connections
            .get(id.0)
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns a specific input connection if it exists.
    pub fn input_connection_mut(
        &mut self,
        id: FactoryId,
        index: usize,
    ) -> Option<&mut BufferedInputConnection> {
        self.input_connections.get_mut(id.0)?.get_mut(index)
    }

    /// Returns the output connections for a factory.
    pub fn output_connections(&self, id: FactoryId) -> &[BufferedOutputConnection] {
        self.output_connections
            .get(id.0)
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns a specific output connection if it exists.
    pub fn output_connection_mut(
        &mut self,
        id: FactoryId,
        index: usize,
    ) -> Option<&mut BufferedOutputConnection> {
        self.output_connections.get_mut(id.0)?.get_mut(index)
    }

    /// Returns mutable references to both an output connection and an input connection
    /// from potentially different factories. This is safe because `output_connections`
    /// and `input_connections` are separate fields, so we can borrow them independently.
    pub fn connection_pair_mut(
        &mut self,
        from_factory: FactoryId,
        from_output_idx: usize,
        to_factory: FactoryId,
        to_input_idx: usize,
    ) -> (
        Option<&mut BufferedOutputConnection>,
        Option<&mut BufferedInputConnection>,
    ) {
        // Destructure to borrow different fields independently
        let Self {
            output_connections,
            input_connections,
            ..
        } = self;

        let output = output_connections
            .get_mut(from_factory.0)
            .and_then(|conns| conns.get_mut(from_output_idx));
        let input = input_connections
            .get_mut(to_factory.0)
            .and_then(|conns| conns.get_mut(to_input_idx));
        (output, input)
    }

    /// Returns the power consumer ID for a factory.
    pub fn power_consumer_id(&self, id: FactoryId) -> Option<SegmentConsumerId> {
        self.power_consumer_ids.get(id.0).copied().flatten()
    }

    /// Sets the power consumer ID for a factory.
    pub fn set_power_consumer(&mut self, id: FactoryId, consumer_id: SegmentConsumerId) {
        if let Some(slot) = self.power_consumer_ids.get_mut(id.0) {
            *slot = Some(consumer_id);
        }
    }

    /// Wakes factories whose wake_at_tick <= current_tick.
    /// Returns the number of factories woken.
    pub fn wake_timed(&mut self, current_tick: Ticks) -> usize {
        let mut woken = 0;
        for i in 0..self.is_awake.len() {
            if let Some(wake_tick) = self.wake_at_tick[i]
                && wake_tick <= current_tick
            {
                self.is_awake[i] = true;
                self.wake_at_tick[i] = None; // One-shot
                woken += 1;
            }
        }
        woken
    }

    /// Returns a SleepState struct for the given factory (for API compatibility).
    pub fn sleep_state(&self, id: FactoryId) -> SleepState {
        SleepState {
            is_awake: self.is_awake.get(id.0).copied().unwrap_or(true),
            wake_at_tick: self.wake_at_tick.get(id.0).copied().flatten(),
            last_computed_tick: self.last_computed_tick.get(id.0).copied().unwrap_or(0),
        }
    }

    /// Lazy execution: runs the factory only if it has work to do.
    /// Returns true if the factory did meaningful work this tick.
    ///
    /// Wake targets are provided so the factory can emit wake events for
    /// upstream (when consuming inputs) and downstream (when emitting outputs).
    pub fn run_lazy(
        &mut self,
        id: FactoryId,
        current_tick: Ticks,
        wake_queue: &mut WakeQueue,
        upstream_targets: &[ComponentId],
        downstream_targets: &[ComponentId],
    ) -> bool {
        // Get state from SoA
        let is_awake = self.is_awake(id);
        let wake_at_tick = self.wake_at_tick(id);
        let mut remaining = self.remaining_ticks_in_cycle(id);
        let last_computed = self.last_computed_tick(id);
        let ticks_per_cycle = self.ticks_per_cycle(id);

        // Fast path 1: mid-cycle sleeping until a specific tick
        if !is_awake
            && remaining > 0
            && let Some(wake_tick) = wake_at_tick
            && current_tick < wake_tick
        {
            return false; // Mid-cycle, skip execution until wake tick
        }

        // Fast path 2: idle, waiting for event (inputs/outputs)
        if !is_awake && remaining == 0 && wake_at_tick.is_none() {
            return false; // Idle, waiting for wake event
        }

        // Fast-forward remaining_ticks_in_cycle if we've been sleeping
        let elapsed = current_tick.saturating_sub(last_computed);
        let was_mid_cycle = remaining > 0;
        if elapsed > 0 && remaining > 0 {
            remaining = remaining.saturating_sub(elapsed);
        }

        // Clear awake flag (we're processing now)
        self.clear_awake(id);
        self.mark_computed(id, current_tick);

        if ticks_per_cycle == 0 {
            self.set_remaining_ticks_in_cycle(id, remaining);
            return false;
        }

        // Get config for cycle operations
        let config = match self.config(id) {
            Some(c) => c.clone(),
            None => {
                self.set_remaining_ticks_in_cycle(id, remaining);
                return false;
            }
        };

        // If we fast-forwarded to completion, emit outputs
        if was_mid_cycle && remaining == 0 {
            self.emit_outputs(id, &config.output_products);
            for &target in downstream_targets {
                wake_queue.push(WakeEvent::ItemsArrived { target });
            }
            self.clear_scheduled_wake(id); // One-shot: clear timed wake after firing
            self.set_remaining_ticks_in_cycle(id, 0);
            // Schedule wake for next tick to try starting a new cycle
            self.schedule_wake(id, current_tick + 1);
            return true;
        }

        if remaining > 0 {
            remaining -= 1;

            if remaining == 0 {
                // Cycle completes; push products to outputs
                self.emit_outputs(id, &config.output_products);
                for &target in downstream_targets {
                    wake_queue.push(WakeEvent::ItemsArrived { target });
                }
                self.clear_scheduled_wake(id); // One-shot: clear timed wake after firing
                self.set_remaining_ticks_in_cycle(id, 0);
                // Schedule wake for next tick to try starting a new cycle
                self.schedule_wake(id, current_tick + 1);
                return true;
            } else {
                // Still mid-cycle: sleep until cycle completes
                self.schedule_wake(id, current_tick + remaining);
                self.set_remaining_ticks_in_cycle(id, remaining);
                return false;
            }
        }

        // Try to start a new cycle
        if !self.can_start_cycle(id, &config.input_requirements, &config.output_products) {
            // Sleep until woken by input arrival or output drain
            self.clear_scheduled_wake(id);
            self.set_remaining_ticks_in_cycle(id, 0);
            return false;
        }

        self.consume_inputs(id, &config.input_requirements);
        // Wake upstream: input connections have space now
        for &target in upstream_targets {
            wake_queue.push(WakeEvent::SpaceAvailable { target });
        }

        remaining = ticks_per_cycle - 1;

        if remaining == 0 {
            // 1-tick cycle: emit immediately
            self.emit_outputs(id, &config.output_products);
            for &target in downstream_targets {
                wake_queue.push(WakeEvent::ItemsArrived { target });
            }
            self.clear_scheduled_wake(id); // One-shot: clear any lingering timed wake
        } else {
            // Multi-tick cycle: sleep until near completion
            self.schedule_wake(id, current_tick + remaining);
        }

        self.set_remaining_ticks_in_cycle(id, remaining);
        true
    }

    /// Checks if a factory can start a new production cycle.
    /// Returns true if inputs are available and outputs have space.
    pub fn can_start_cycle(
        &self,
        id: FactoryId,
        input_requirements: &[ItemBatch],
        output_products: &[ItemBatch],
    ) -> bool {
        let input_conns = self.input_connections(id);
        let output_conns = self.output_connections(id);

        // Check that all input requirements are buffered across the available inputs.
        let inputs_satisfied = input_requirements.iter().all(|req| {
            let available: u32 = input_conns
                .iter()
                .filter(|c| c.current_item_type() == Some(req.item_type))
                .map(|c| c.buffered_item_count() as u32)
                .sum();
            available >= req.quantity
        });
        if !inputs_satisfied {
            return false;
        }

        // Ensure there is room to place all outputs when the cycle completes.
        output_products.iter().all(|product| {
            let capacity: u32 = output_conns
                .iter()
                .filter(|c| c.can_take_item_type(product.item_type))
                .map(|c| c.max_acceptable_item_count() as u32)
                .sum();
            capacity >= product.quantity
        })
    }

    /// Consumes input items from the factory's input connections.
    /// Used by compiled mode to run source factories.
    pub fn consume_inputs(&mut self, id: FactoryId, input_requirements: &[ItemBatch]) {
        let input_conns = match self.input_connections.get_mut(id.0) {
            Some(conns) => conns,
            None => return,
        };

        for req in input_requirements {
            let mut remaining = req.quantity;
            for connection in input_conns.iter_mut() {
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

    /// Emits output products to the factory's output connections.
    /// Used by compiled mode to run dest factories.
    pub fn emit_outputs(&mut self, id: FactoryId, output_products: &[ItemBatch]) {
        let output_conns = match self.output_connections.get_mut(id.0) {
            Some(conns) => conns,
            None => return,
        };

        for product in output_products {
            let mut remaining = product.quantity;
            for connection in output_conns.iter_mut() {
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

/// Parameters for creating a factory without power requirements.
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

impl FactoryArrays {
    /// Creates a new factory and adds its configuration to the SoA arrays.
    /// Returns the FactoryId for the new entry.
    pub fn add_factory(&mut self, core: FactoryCoreParams) -> FactoryId {
        let config = FactoryConfig {
            input_requirements: core.input_requirements,
            output_products: core.output_products,
            energy_per_tick: 0,
            energy_buffer_capacity: 0,
            network_id: None,
        };
        self.add(
            config,
            core.ticks_per_cycle,
            core.input_connections,
            core.output_connections,
        )
    }

    /// Creates a new factory with power requirements.
    /// Returns the FactoryId for the new entry.
    pub fn add_factory_with_power(
        &mut self,
        core: FactoryCoreParams,
        power: FactoryPowerParams,
    ) -> FactoryId {
        let config = FactoryConfig {
            input_requirements: core.input_requirements,
            output_products: core.output_products,
            energy_per_tick: power.energy_per_tick,
            energy_buffer_capacity: power.energy_buffer_capacity,
            network_id: Some(power.network_id),
        };
        self.add(
            config,
            core.ticks_per_cycle,
            core.input_connections,
            core.output_connections,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ItemType;

    const INPUT_TYPE: ItemType = 1;
    const OUTPUT_TYPE: ItemType = 2;

    fn sample_factory(arrays: &mut FactoryArrays, ticks_per_cycle: Ticks) -> FactoryId {
        arrays.add_factory(FactoryCoreParams {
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

    /// Helper to run a factory for one tick using run_lazy.
    fn run_tick(id: FactoryId, arrays: &mut FactoryArrays, tick: Ticks) {
        let mut wake_queue = WakeQueue::new();
        arrays.run_lazy(id, tick, &mut wake_queue, &[], &[]);
    }

    #[test]
    fn stalls_without_inputs_or_outputs() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // No inputs buffered yet.
        for tick in 0..5 {
            run_tick(fid, &mut arrays, tick);
        }
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);
        assert!(arrays.output_connections(fid)[0].is_empty());

        // Add inputs but limit output capacity so we cannot start.
        arrays
            .input_connection_mut(fid, 0)
            .unwrap()
            .inc_item_count(INPUT_TYPE, 2);
        arrays
            .output_connection_mut(fid, 0)
            .unwrap()
            .set_item_filter(Some(vec![99])); // disallow output type

        // Wake factory to process
        arrays.wake(fid);

        for tick in 5..10 {
            run_tick(fid, &mut arrays, tick);
        }
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);
        assert_eq!(arrays.input_connections(fid)[0].buffered_item_count(), 2);
        assert!(arrays.output_connections(fid)[0].is_empty());
    }

    #[test]
    fn completes_cycle_and_emits_products() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);
        arrays
            .input_connection_mut(fid, 0)
            .unwrap()
            .inc_item_count(INPUT_TYPE, 2);

        for tick in 0..2 {
            run_tick(fid, &mut arrays, tick);
        }
        // With lazy evaluation, remaining stays at 2 while sleeping (only updates when run)
        // The factory started cycle on tick 0, set remaining = ticks_per_cycle - 1 = 2
        // It sleeps through tick 1 waiting for wake at tick 2
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 2);
        assert!(arrays.output_connections(fid)[0].is_empty());
        assert_eq!(arrays.input_connections(fid)[0].buffered_item_count(), 0);

        run_tick(fid, &mut arrays, 2);
        // On tick 2, factory wakes, fast-forwards remaining to 0, emits outputs
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);
        assert_eq!(arrays.output_connections(fid)[0].buffered_item_count(), 3);
    }

    #[test]
    fn runs_multiple_cycles_when_resources_allow() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 2);
        // Enough inputs for two cycles.
        arrays
            .input_connection_mut(fid, 0)
            .unwrap()
            .inc_item_count(INPUT_TYPE, 4);

        for tick in 0..4 {
            run_tick(fid, &mut arrays, tick);
        }

        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);
        assert_eq!(arrays.output_connections(fid)[0].buffered_item_count(), 6);
        assert!(arrays.input_connections(fid)[0].is_empty());
    }
}
