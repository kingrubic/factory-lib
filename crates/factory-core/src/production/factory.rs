//! Factory production system with cycle-based manufacturing and power integration.
//!
//! Factories are the core production buildings in the simulation. They consume input items
//! and energy over a production cycle, then emit output items when the cycle completes.
//! Factories participate in the lazy evaluation system, sleeping when waiting for inputs,
//! outputs, or power.
//!
//! # Core Concepts
//!
//! ## Production Cycle
//!
//! Each factory operates in discrete production cycles:
//!
//! 1. **Cycle Start**: Factory checks if all input requirements are available
//!    - If inputs available: Consume items, start production, schedule wake for completion
//!    - If inputs missing: Sleep until `WakeEvent::ItemsArrived`
//! 2. **Mid-Cycle**: Factory sleeps until `wake_at_tick` (cycle completion time)
//! 3. **Cycle Complete**: Factory produces output items
//!    - If output space available: Emit items, start next cycle
//!    - If outputs full: Sleep until `WakeEvent::SpaceAvailable`
//!
//! The cycle duration is configured via `ticks_per_cycle` in the factory configuration.
//!
//! ## Power Integration
//!
//! Factories can be powered or unpowered:
//!
//! - **Unpowered Factories**: `network_id = None`, run at full speed always
//! - **Powered Factories**: `network_id = Some(id)`, run at speed determined by power network satisfaction
//!
//! Powered factories:
//! - Consume `energy_per_tick` Joules per tick from their power network
//! - Production speed scales with network satisfaction ratio (0.0 to 1.0)
//! - At 50% satisfaction, a 100-tick cycle takes 200 ticks
//! - Factories don't buffer power locally - they use network ratios directly
//!
//! ## Input/Output Connections
//!
//! Factories connect to the logistics system via buffered connections:
//!
//! - **BufferedInputConnection**: Single-item buffer receiving from belts/routers
//! - **BufferedOutputConnection**: Single-item buffer sending to belts/routers
//!
//! Multiple connections allow factories to:
//! - Consume multiple input types (e.g., iron + copper → wire)
//! - Produce multiple output types (e.g., oil refining → multiple products)
//! - Support redundant inputs/outputs for throughput
//!
//! Connections are stored in `FactoryArrays.input_connections` and `output_connections`.
//!
//! # Architecture
//!
//! ## FactoryArrays (SoA Storage)
//!
//! Factories use Structure-of-Arrays (SoA) for cache-efficient execution:
//!
//! **Hot Path** (checked every tick):
//! - `is_awake`: Wake state flag
//! - `wake_at_tick`: Scheduled wake time
//! - `remaining_ticks_in_cycle`: Fast-forward capable cycle progress
//! - `last_computed_tick`: For lazy observation
//!
//! **Warm Path** (accessed during cycle start/complete):
//! - `cycle_wait_ticks`: Adjusted cycle duration
//! - `input_connections`: Item input buffers
//! - `output_connections`: Item output buffers
//!
//! **Cold Path** (rarely accessed):
//! - `configs`: `FactoryConfig` (input requirements, output products, power settings)
//!
//! This layout keeps hot data contiguous in memory for efficient batch processing.
//!
//! ## Wake Wheel Optimization
//!
//! For segments with many factories, `FactoryArrays` uses a timing wheel for O(1)
//! scheduled wake management instead of O(n) scanning. The wheel activates automatically
//! when factory count exceeds `WAKE_LIST_THRESHOLD` (1024).
//!
//! # Common Usage Patterns
//!
//! ## Creating a Simple Factory
//!
//! ```ignore
//! use factory_core::production::{FactoryArrays, FactoryConfig};
//! use factory_types::ItemBatch;
//!
//! let mut factory_arrays = FactoryArrays::new();
//!
//! // Create a smelter: 1 ore → 1 ingot, 100 ticks per cycle
//! let config = FactoryConfig {
//!     input_requirements: vec![ItemBatch { item_type: 1, quantity: 1 }],  // 1 ore
//!     output_products: vec![ItemBatch { item_type: 2, quantity: 1 }],     // 1 ingot
//!     energy_per_tick: 0,  // Unpowered
//!     network_id: None,
//! };
//!
//! let factory_id = factory_arrays.add(config, 100);
//! ```
//!
//! ## Creating a Powered Factory
//!
//! ```ignore
//! use factory_core::production::{FactoryArrays, FactoryConfig};
//! use factory_types::{ItemBatch, PowerNetworkId};
//!
//! let mut factory_arrays = FactoryArrays::new();
//!
//! // Create a powered constructor: 2 iron → 1 frame, 40 ticks, 4 MW
//! let config = FactoryConfig {
//!     input_requirements: vec![ItemBatch { item_type: 1, quantity: 2 }],
//!     output_products: vec![ItemBatch { item_type: 3, quantity: 1 }],
//!     energy_per_tick: 4_000_000,  // 4 MW (4 million Joules per tick)
//!     network_id: Some(PowerNetworkId::new(0, 0)),
//! };
//!
//! let factory_id = factory_arrays.add(config, 40);
//! ```
//!
//! ## Multi-Input/Output Factory
//!
//! ```ignore
//! use factory_core::production::{FactoryArrays, FactoryConfig};
//! use factory_types::ItemBatch;
//!
//! let mut factory_arrays = FactoryArrays::new();
//!
//! // Assembler: 2 iron plate + 1 copper wire → 1 circuit
//! let config = FactoryConfig {
//!     input_requirements: vec![
//!         ItemBatch { item_type: 1, quantity: 2 },  // Iron plate
//!         ItemBatch { item_type: 2, quantity: 1 },  // Copper wire
//!     ],
//!     output_products: vec![
//!         ItemBatch { item_type: 3, quantity: 1 },  // Circuit
//!     ],
//!     energy_per_tick: 0,
//!     network_id: None,
//! };
//!
//! let factory_id = factory_arrays.add(config, 60);
//! ```
//!
//! ## Adding Input/Output Connections
//!
//! Connections are typically added using the segment builder or via direct manipulation:
//!
//! ```ignore
//! use factory_core::production::FactoryArrays;
//! use factory_core::logistics::BufferedInputConnection;
//! use factory_types::{BeltId, ItemType};
//!
//! let mut factory_arrays = FactoryArrays::new();
//! // ... create factory with factory_id ...
//!
//! // Add an input connection from a belt
//! let input_conn = BufferedInputConnection::new(
//!     BeltId::new(0, 0),  // Source belt
//!     1,                  // Item type
//! );
//! factory_arrays.add_input_connection(factory_id, input_conn);
//! ```
//!
//! # Sleep/Wake Behavior
//!
//! Factories participate in lazy evaluation to skip idle execution:
//!
//! **Sleep Conditions:**
//! - Waiting for inputs → Sleep until `WakeEvent::ItemsArrived`
//! - Waiting for output space → Sleep until `WakeEvent::SpaceAvailable`
//! - Waiting for power → Sleep until `WakeEvent::PowerAvailable`
//! - Mid-cycle → Sleep until `wake_at_tick` (cycle completion)
//!
//! **Wake Events:**
//! - `WakeEvent::ItemsArrived` - Input buffer received items
//! - `WakeEvent::SpaceAvailable` - Output buffer has space
//! - `WakeEvent::PowerAvailable` - Power network satisfaction improved
//! - Timed wake at cycle completion
//!
//! # Integration with Segment Execution
//!
//! Factories are executed as part of the segment's execution flow:
//!
//! 1. **Wake Processing**: `wake_timed_factories()` processes scheduled wakes
//! 2. **Execution**: Awake factories attempt to start/complete cycles
//! 3. **Input Consumption**: Pull items from input connections
//! 4. **Output Production**: Push items to output connections
//! 5. **Wake Events**: Dispatch events to connected components (belts, routers)
//!
//! The `World` orchestrates power distribution before segment execution:
//! 1. Power networks generate energy
//! 2. Energy distributed to segments (into station buffers)
//! 3. Segments run independently using network satisfaction ratios
//!
//! # Performance Considerations
//!
//! - **SoA Layout**: Hot execution data stored contiguously for cache efficiency
//! - **Wake Wheel**: O(1) wake scheduling for large factory counts (>1024)
//! - **Lazy Evaluation**: Factories only execute when they can make progress
//! - **Batch Processing**: Similar factories can be processed in batches
//! - **Power Accounting**: No per-factory power buffers, uses network ratios directly
//!
//! # See Also
//!
//! - `FactoryArrays`: SoA storage for factories (in this module)
//! - `FactoryConfig`: Factory configuration data
//! - `BufferedInputConnection` / `BufferedOutputConnection`: Connection types
//! - `PowerNetworkId`: Power network identification
//! - `WakeQueue`: Wake event dispatch system
//! - Integration tests in `factory-core/tests/production_tests.rs`

use crate::execution::{ComponentId, SleepState, WakeEvent, WakeQueue};
use crate::logistics::{
    BufferedInputConnection, BufferedOutputConnection, ConnectionBufferArrays, ConnectionBufferId,
};
use crate::power::{POWER_SHIFT, PowerNetwork, PowerNetworkId};
use crate::utils::PackedBitmap;
use factory_types::{Energy, FactoryId, ItemBatch, ItemType, Power, Ticks};

// === Wake Wheel Constants ===
const WHEEL_SIZE: usize = 4096; // Power of 2 for fast modulo
const WHEEL_MASK: usize = WHEEL_SIZE - 1; // 4095, for & instead of %

/// Threshold for switching from O(n) scan to wake wheel.
/// Below this, direct SoA scan has better cache locality.
pub const WAKE_LIST_THRESHOLD: usize = 1024;

/// Timing wheel for O(1) scheduled wake management.
///
/// Bucket index = tick & WHEEL_MASK.
/// Stores (absolute_tick, id) to handle far-future wakes beyond wheel size.
///
/// All wakes go through this wheel - event wakes are timed wakes for `now + 1`.
/// The SoA `wake_at_tick` field remains the source of truth; the wheel is a
/// secondary index for efficient per-tick scanning.
#[derive(Debug, Clone)]
pub struct WakeWheel {
    buckets: Box<[Vec<(Ticks, FactoryId)>; WHEEL_SIZE]>,
}

impl Default for WakeWheel {
    fn default() -> Self {
        Self::new()
    }
}

impl WakeWheel {
    /// Creates a new empty wake wheel.
    pub fn new() -> Self {
        // Initialize with empty vectors
        let buckets: Vec<Vec<(Ticks, FactoryId)>> = (0..WHEEL_SIZE).map(|_| Vec::new()).collect();
        Self {
            buckets: buckets.try_into().unwrap_or_else(|_| {
                // Fallback: create boxed array manually
                Box::new(std::array::from_fn(|_| Vec::new()))
            }),
        }
    }

    /// Inserts a wake entry for the given tick and factory.
    /// O(1) - just pushes to the appropriate bucket.
    #[inline]
    pub fn insert(&mut self, tick: Ticks, id: FactoryId) {
        let idx = (tick as usize) & WHEEL_MASK;
        self.buckets[idx].push((tick, id));
    }

    /// Processes a bucket for the given tick.
    ///
    /// Returns entries where `stored_tick <= now` (due entries).
    /// Entries where `stored_tick > now` (far-future) are kept in the bucket.
    ///
    /// The caller should filter the returned entries against the SoA
    /// `wake_at_tick` field to handle stale/cancelled wakes.
    pub fn process_bucket(&mut self, now: Ticks) -> Vec<(Ticks, FactoryId)> {
        let idx = (now as usize) & WHEEL_MASK;
        let bucket = std::mem::take(&mut self.buckets[idx]);

        // Partition: due entries vs far-future entries
        let (due, keep): (Vec<_>, Vec<_>) = bucket.into_iter().partition(|(tick, _)| *tick <= now);

        // Re-store far-future entries
        self.buckets[idx] = keep;

        due
    }

    /// Returns the number of entries across all buckets (for debugging/metrics).
    pub fn total_entries(&self) -> usize {
        self.buckets.iter().map(|b| b.len()).sum()
    }
}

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
    /// Power network this factory belongs to.
    pub network_id: Option<PowerNetworkId>,
    /// Power capacity contributed to network while running (Watts per tick).
    /// If Some, this factory generates power while mid-cycle.
    /// Uses the same network_id as power consumption.
    pub power_output_per_tick: Option<Power>,
}

/// SoA layout for factory hot-path execution data.
/// Indexed by FactoryId (dense indices within segment).
#[derive(Debug, Default)]
pub struct FactoryArrays {
    // === TOMBSTONE TRACKING ===
    /// Whether each slot is alive (not removed). Used for validity checks.
    is_alive: PackedBitmap,
    /// Generation counter per slot. Incremented on removal for ABA protection.
    generations: Vec<u32>,
    /// Number of dead (tombstoned) slots. Used to trigger compaction.
    dead_count: usize,
    /// Free list of reusable slot indices (from removed factories).
    free_list: Vec<u32>,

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
    /// Ticks to wait after starting a cycle (= user-facing ticks_per_cycle - 1).
    /// Stored adjusted so cycle start doesn't need subtraction.
    cycle_wait_ticks: Vec<Ticks>,
    /// Input belt connections providing items to factories.
    input_connections: Vec<Vec<BufferedInputConnection>>,
    /// Output belt connections receiving items from factories.
    output_connections: Vec<Vec<BufferedOutputConnection>>,
    /// Buffer IDs for input connections (into the shared ConnectionBufferArrays pool).
    /// Used for optimized endpoint resolution and future parallel execution.
    input_buffer_ids: Vec<Vec<ConnectionBufferId>>,
    /// Buffer IDs for output connections (into the shared ConnectionBufferArrays pool).
    output_buffer_ids: Vec<Vec<ConnectionBufferId>>,

    // === COLD PATH (construction, rarely accessed) ===
    /// Factory configurations (input requirements, output production, energy config)
    configs: Vec<FactoryConfig>,

    // === POWER ACCOUNTING ===
    /// Power delivered by network when factory was last computed.
    /// Used to compute exact power received during sleep via subtraction.
    last_observed_power: Vec<u64>,

    // === POWER GENERATION TRACKING ===
    /// Whether factory is currently producing power (mid-cycle with power_output_per_tick).
    /// Only meaningful for factories with power_output_per_tick.is_some().
    is_online: Vec<bool>,

    // === WAKE WHEEL (secondary index for O(k) wake scanning) ===
    /// Timing wheel for efficient per-tick wake scanning.
    /// Only used when factory count > WAKE_LIST_THRESHOLD.
    wake_wheel: WakeWheel,

    /// Whether we might have scheduled wakes without wheel entries.
    /// Set true when scheduling while small, cleared after a scan-based drain.
    /// Used to detect when we've grown past threshold and need a catch-up scan.
    may_have_unwheeled_wakes: bool,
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
    ///
    /// If there are tombstoned slots available, one will be reused with an
    /// incremented generation. Otherwise, a new slot is appended.
    ///
    /// # Panics
    /// Panics if `ticks_per_cycle` is 0.
    pub fn add(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: Ticks,
        input_connections: Vec<BufferedInputConnection>,
        output_connections: Vec<BufferedOutputConnection>,
    ) -> FactoryId {
        assert!(
            ticks_per_cycle >= 1,
            "ticks_per_cycle must be >= 1, got {ticks_per_cycle}"
        );

        if let Some(reuse_idx) = self.free_list.pop() {
            // Reuse a tombstoned slot
            let idx = reuse_idx as usize;
            let generation = self.generations[idx].wrapping_add(1);
            self.generations[idx] = generation;
            self.is_alive.set(idx);
            self.is_awake[idx] = true;
            self.wake_at_tick[idx] = None;
            self.remaining_ticks_in_cycle[idx] = 0;
            self.last_computed_tick[idx] = 0;
            self.cycle_wait_ticks[idx] = ticks_per_cycle - 1;
            self.input_connections[idx] = input_connections;
            self.output_connections[idx] = output_connections;
            self.input_buffer_ids[idx] = Vec::new();
            self.output_buffer_ids[idx] = Vec::new();
            self.configs[idx] = config;
            self.last_observed_power[idx] = 0;
            self.is_online[idx] = false;
            self.dead_count -= 1;
            FactoryId::new(reuse_idx, generation)
        } else {
            // Append new slot
            let idx = self.is_awake.len();
            let id = FactoryId::new(idx as u32, 0);
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.is_awake.push(true); // Start awake
            self.wake_at_tick.push(None);
            self.remaining_ticks_in_cycle.push(0);
            self.last_computed_tick.push(0);
            self.cycle_wait_ticks.push(ticks_per_cycle - 1);
            self.input_connections.push(input_connections);
            self.output_connections.push(output_connections);
            self.input_buffer_ids.push(Vec::new());
            self.output_buffer_ids.push(Vec::new());
            self.configs.push(config);
            self.last_observed_power.push(0);
            self.is_online.push(false);
            id
        }
    }

    /// Adds a factory with initial runtime state (for deserialization).
    /// Populates wake wheel if there's a scheduled wake.
    ///
    /// Note: This always appends (no slot reuse) since it's used for
    /// restoring serialized state where indices must be preserved.
    ///
    /// The `is_online` parameter is for power-generating factories that were
    /// mid-cycle during serialization. Pass `true` if the factory was online.
    ///
    /// # Panics
    /// Panics if `ticks_per_cycle` is 0.
    #[allow(clippy::too_many_arguments)]
    pub fn add_with_state(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: Ticks,
        input_connections: Vec<BufferedInputConnection>,
        output_connections: Vec<BufferedOutputConnection>,
        remaining_ticks_in_cycle: Ticks,
        sleep_state: &SleepState,
        is_online: bool,
    ) -> FactoryId {
        assert!(
            ticks_per_cycle >= 1,
            "ticks_per_cycle must be >= 1, got {ticks_per_cycle}"
        );
        let idx = self.is_awake.len();
        let id = FactoryId::new(idx as u32, 0);
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.is_awake.push(sleep_state.is_awake);
        self.wake_at_tick.push(sleep_state.wake_at_tick);
        self.remaining_ticks_in_cycle.push(remaining_ticks_in_cycle);
        self.last_computed_tick.push(sleep_state.last_computed_tick);
        self.cycle_wait_ticks.push(ticks_per_cycle - 1);
        self.input_connections.push(input_connections);
        self.output_connections.push(output_connections);
        self.configs.push(config);
        self.last_observed_power.push(0);
        self.is_online.push(is_online);
        // Populate wake wheel for deserialized state
        if let Some(wake_tick) = sleep_state.wake_at_tick {
            self.wake_wheel.insert(wake_tick, id);
        }
        id
    }

    /// Returns whether a factory is awake.
    #[inline]
    pub fn is_awake(&self, id: FactoryId) -> bool {
        self.is_awake.get(id.idx()).copied().unwrap_or(false)
    }

    /// Sets whether a factory is awake.
    #[inline]
    pub fn set_awake(&mut self, id: FactoryId, awake: bool) {
        if let Some(slot) = self.is_awake.get_mut(id.idx()) {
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

    // === Tombstone Methods ===

    /// Returns whether a factory ID is valid (alive with matching generation).
    #[inline]
    pub fn is_valid(&self, id: FactoryId) -> bool {
        let idx = id.idx();
        if idx >= self.generations.len() {
            return false;
        }
        self.is_alive.get(idx) && self.generations[idx] == id.generation
    }

    /// Removes a factory, marking it as a tombstone.
    ///
    /// Returns `true` if the factory was removed, `false` if the ID was invalid.
    /// The slot will be reused by future `add()` calls.
    pub fn remove(&mut self, id: FactoryId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        self.is_alive.clear_bit(idx);
        self.is_awake[idx] = false;
        self.wake_at_tick[idx] = None;
        self.dead_count += 1;
        self.free_list.push(id.index);
        true
    }

    /// Returns the number of tombstoned (dead) slots.
    #[inline]
    pub fn dead_count(&self) -> usize {
        self.dead_count
    }

    /// Returns the number of alive factories.
    #[inline]
    pub fn alive_count(&self) -> usize {
        self.len().saturating_sub(self.dead_count)
    }

    /// Returns the wake_at_tick for a factory.
    #[inline]
    pub fn wake_at_tick(&self, id: FactoryId) -> Option<Ticks> {
        self.wake_at_tick.get(id.idx()).copied().flatten()
    }

    /// Schedules a timed wake for a factory.
    /// De-duplicates: skips if already scheduled for the same tick.
    /// Inserts to wake wheel for O(k) scanning in large segments.
    #[inline]
    pub fn schedule_wake(&mut self, id: FactoryId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
            // De-duplicate: skip if already scheduled for same tick
            if *slot == Some(tick) {
                return;
            }
            *slot = Some(tick);
            // Only insert to wake wheel if we're large enough to use it
            if self.len() >= WAKE_LIST_THRESHOLD {
                self.wake_wheel.insert(tick, id);
            } else {
                // Mark that we have wakes not in the wheel
                self.may_have_unwheeled_wakes = true;
            }
        }
    }

    /// Wakes a factory via an event (e.g., ItemsArrived, SpaceAvailable).
    /// Event wakes are scheduled for `current_tick + 1` to avoid the already-processed bucket.
    /// De-duplicates: skips if already awake.
    #[inline]
    pub fn event_wake(&mut self, id: FactoryId, current_tick: Ticks) {
        if self.is_awake.get(id.idx()).copied().unwrap_or(false) {
            return; // De-duplicate: already awake
        }
        if let Some(slot) = self.is_awake.get_mut(id.idx()) {
            *slot = true;
        }
        let wake_tick = current_tick + 1;
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
            *slot = Some(wake_tick);
        }
        // Only insert to wake wheel if we're large enough to use it
        if self.len() >= WAKE_LIST_THRESHOLD {
            self.wake_wheel.insert(wake_tick, id);
        } else {
            self.may_have_unwheeled_wakes = true;
        }
    }

    /// Clears a scheduled wake for a factory.
    #[inline]
    pub fn clear_scheduled_wake(&mut self, id: FactoryId) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
            *slot = None;
        }
    }

    /// Returns the remaining ticks in cycle for a factory.
    #[inline]
    pub fn remaining_ticks_in_cycle(&self, id: FactoryId) -> Ticks {
        self.remaining_ticks_in_cycle
            .get(id.idx())
            .copied()
            .unwrap_or(0)
    }

    /// Sets the remaining ticks in cycle for a factory.
    #[inline]
    pub fn set_remaining_ticks_in_cycle(&mut self, id: FactoryId, ticks: Ticks) {
        if let Some(slot) = self.remaining_ticks_in_cycle.get_mut(id.idx()) {
            *slot = ticks;
        }
    }

    /// Returns the last computed tick for a factory.
    #[inline]
    pub fn last_computed_tick(&self, id: FactoryId) -> Ticks {
        self.last_computed_tick.get(id.idx()).copied().unwrap_or(0)
    }

    /// Marks a factory as computed at the given tick.
    #[inline]
    pub fn mark_computed(&mut self, id: FactoryId, tick: Ticks) {
        if let Some(slot) = self.last_computed_tick.get_mut(id.idx()) {
            *slot = tick;
        }
    }

    /// Returns the last observed power for a factory.
    ///
    /// This is the network's cumulative power_delivered when the factory was
    /// last computed. Used to calculate exact power received during sleep.
    #[inline]
    pub fn last_observed_power(&self, id: FactoryId) -> u64 {
        self.last_observed_power.get(id.idx()).copied().unwrap_or(0)
    }

    /// Updates the last observed power for a factory.
    ///
    /// Call this after factory execution with the network's current power_delivered.
    #[inline]
    pub fn set_last_observed_power(&mut self, id: FactoryId, power: u64) {
        if let Some(slot) = self.last_observed_power.get_mut(id.idx()) {
            *slot = power;
        }
    }

    /// Returns whether a power-generating factory is currently online.
    ///
    /// For non-power-generating factories, this always returns false.
    #[inline]
    pub fn is_online(&self, id: FactoryId) -> bool {
        self.is_online.get(id.idx()).copied().unwrap_or(false)
    }

    /// Returns the ticks per cycle for a factory (user-facing value).
    #[inline]
    pub fn ticks_per_cycle(&self, id: FactoryId) -> Ticks {
        self.cycle_wait_ticks.get(id.idx()).copied().unwrap_or(0) + 1
    }

    /// Returns the internal cycle wait ticks (ticks_per_cycle - 1).
    /// This is the value used directly for `remaining_ticks_in_cycle` at cycle start.
    #[inline]
    fn cycle_wait_ticks(&self, id: FactoryId) -> Ticks {
        self.cycle_wait_ticks.get(id.idx()).copied().unwrap_or(0)
    }

    /// Returns the configuration for a factory.
    pub fn config(&self, id: FactoryId) -> Option<&FactoryConfig> {
        self.configs.get(id.idx())
    }

    /// Returns the input connections for a factory.
    pub fn input_connections(&self, id: FactoryId) -> &[BufferedInputConnection] {
        self.input_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns a specific input connection if it exists.
    pub fn input_connection_mut(
        &mut self,
        id: FactoryId,
        index: usize,
    ) -> Option<&mut BufferedInputConnection> {
        self.input_connections.get_mut(id.idx())?.get_mut(index)
    }

    /// Returns the output connections for a factory.
    pub fn output_connections(&self, id: FactoryId) -> &[BufferedOutputConnection] {
        self.output_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns a specific output connection if it exists.
    pub fn output_connection_mut(
        &mut self,
        id: FactoryId,
        index: usize,
    ) -> Option<&mut BufferedOutputConnection> {
        self.output_connections.get_mut(id.idx())?.get_mut(index)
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
            .get_mut(from_factory.idx())
            .and_then(|conns| conns.get_mut(from_output_idx));
        let input = input_connections
            .get_mut(to_factory.idx())
            .and_then(|conns| conns.get_mut(to_input_idx));
        (output, input)
    }

    // === Buffer ID Accessors (for ConnectionBufferArrays pool) ===

    /// Returns the input buffer IDs for a factory.
    pub fn input_buffer_ids(&self, id: FactoryId) -> &[ConnectionBufferId] {
        self.input_buffer_ids
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the output buffer IDs for a factory.
    pub fn output_buffer_ids(&self, id: FactoryId) -> &[ConnectionBufferId] {
        self.output_buffer_ids
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Sets the input buffer IDs for a factory.
    /// Used by SegmentBuilder after allocating buffers in the pool.
    pub fn set_input_buffer_ids(&mut self, id: FactoryId, ids: Vec<ConnectionBufferId>) {
        if let Some(slot) = self.input_buffer_ids.get_mut(id.idx()) {
            *slot = ids;
        }
    }

    /// Sets the output buffer IDs for a factory.
    /// Used by SegmentBuilder after allocating buffers in the pool.
    pub fn set_output_buffer_ids(&mut self, id: FactoryId, ids: Vec<ConnectionBufferId>) {
        if let Some(slot) = self.output_buffer_ids.get_mut(id.idx()) {
            *slot = ids;
        }
    }

    /// Adds an input buffer ID to a factory's list.
    pub fn add_input_buffer_id(&mut self, id: FactoryId, buffer_id: ConnectionBufferId) {
        if let Some(ids) = self.input_buffer_ids.get_mut(id.idx()) {
            ids.push(buffer_id);
        }
    }

    /// Adds an output buffer ID to a factory's list.
    pub fn add_output_buffer_id(&mut self, id: FactoryId, buffer_id: ConnectionBufferId) {
        if let Some(ids) = self.output_buffer_ids.get_mut(id.idx()) {
            ids.push(buffer_id);
        }
    }

    /// Drains factories that should wake at the current tick using the wake wheel or scan.
    /// scan O(n) where n = total factories.
    /// wake wheel: O(k) where k = bucket entries for this tick (typically small).
    ///
    /// Returns an iterator of FactoryIds that should be woken.
    /// The caller is responsible for marking these in the execution bitmap.
    ///
    /// This method:
    /// 1. Processes the wake wheel bucket for current_tick
    /// 2. Filters entries against SoA wake_at_tick (handles stale/cancelled wakes)
    /// 3. Marks factories awake and clears their scheduled wake
    pub fn drain_awake_factories(&mut self, current_tick: Ticks) -> Vec<FactoryId> {
        let mut result = Vec::with_capacity(WAKE_LIST_THRESHOLD);

        // Use scan for small factories OR if we grew past threshold with missing wheel entries
        let use_scan = self.len() < WAKE_LIST_THRESHOLD || self.may_have_unwheeled_wakes;

        if use_scan {
            for i in 0..self.len() {
                let fid = FactoryId::new(i as u32, 0);
                let sleep_state = self.sleep_state(fid);

                if sleep_state.is_awake
                    || sleep_state.wake_at_tick.is_some_and(|t| t <= current_tick)
                {
                    result.push(fid);
                }
            }
            // After a scan, we've caught up - can trust the wheel going forward
            self.may_have_unwheeled_wakes = false;
        } else {
            let due_entries = self.wake_wheel.process_bucket(current_tick);
            result.reserve(due_entries.len());

            for (_, id) in due_entries {
                // Filter against SoA: check that wake_at_tick is due (handles stale/rescheduled entries)
                if let Some(wake_tick) = self.wake_at_tick.get(id.idx()).copied().flatten()
                    && wake_tick <= current_tick
                {
                    // Mark awake in SoA
                    if let Some(slot) = self.is_awake.get_mut(id.idx()) {
                        *slot = true;
                    }
                    // Clear scheduled wake (one-shot)
                    if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
                        *slot = None;
                    }
                    result.push(id);
                }
                // Also check if factory was event-woken (is_awake already true)
                else if self.is_awake.get(id.idx()).copied().unwrap_or(false) {
                    // Already awake from event, include it but don't double-clear
                    result.push(id);
                }
            }
        }
        result
    }

    /// Returns a SleepState struct for the given factory (for API compatibility).
    pub fn sleep_state(&self, id: FactoryId) -> SleepState {
        SleepState {
            is_awake: self.is_awake.get(id.idx()).copied().unwrap_or(true),
            wake_at_tick: self.wake_at_tick.get(id.idx()).copied().flatten(),
            last_computed_tick: self.last_computed_tick.get(id.idx()).copied().unwrap_or(0),
        }
    }

    /// Lazy execution: runs the factory only if it has work to do.
    /// Returns true if the factory did meaningful work this tick.
    ///
    /// The `satisfaction` parameter (0-1024 scale, where 1024 = 100%) controls
    /// brownout behavior for the current tick. The `network_power_delivered`
    /// parameter is the cumulative power units delivered by the network; combined
    /// with the factory's last_observed_power, this provides exact power accounting
    /// during sleep periods (accounting for satisfaction fluctuations).
    ///
    /// Wake targets are provided so the factory can emit wake events for
    /// upstream (when consuming inputs) and downstream (when emitting outputs).
    ///
    /// The `networks` parameter is used by power-generating factories to report
    /// online/offline transitions. Takes `&[&PowerNetwork]` (shared references)
    /// to allow concurrent atomic updates from multiple segments running in parallel.
    #[allow(clippy::too_many_arguments)]
    pub fn run_lazy(
        &mut self,
        id: FactoryId,
        current_tick: Ticks,
        satisfaction: u64,
        network_power_delivered: u64,
        wake_queue: &mut WakeQueue,
        upstream_targets: &[ComponentId],
        downstream_targets: &[ComponentId],
        networks: &[&PowerNetwork],
    ) -> bool {
        // Get state from SoA
        let is_awake = self.is_awake(id);
        let wake_at_tick = self.wake_at_tick(id);
        let mut remaining = self.remaining_ticks_in_cycle(id);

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

        // Fast-forward remaining_ticks_in_cycle using exact power accounting.
        // power_received = network_power_delivered - last_observed_power
        // effective_elapsed = power_received >> POWER_SHIFT
        let was_mid_cycle = remaining > 0;
        if remaining > 0 {
            let last_observed = self.last_observed_power(id);
            let power_received = network_power_delivered.saturating_sub(last_observed);
            let effective_elapsed = power_received >> POWER_SHIFT;
            remaining = remaining.saturating_sub(effective_elapsed);
        }

        // Clear awake flag (we're processing now)
        self.clear_awake(id);
        self.mark_computed(id, current_tick);
        self.set_last_observed_power(id, network_power_delivered);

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
            // Scale current tick's work by satisfaction (1 at 100%, 0 at <100%)
            let tick_progress = (satisfaction >> POWER_SHIFT) as Ticks;
            remaining = remaining.saturating_sub(tick_progress);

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
            // Going IDLE - report offline if power generator was online
            let idx = id.idx();
            if let (Some(power_output), Some(network_id)) =
                (config.power_output_per_tick, config.network_id)
                && self.is_online[idx]
            {
                self.is_online[idx] = false;
                if let Some(network) = networks.get(network_id.0) {
                    network.report_capacity_offline(power_output);
                }
            }
            // Sleep until woken by input arrival or output drain
            self.clear_scheduled_wake(id);
            self.set_remaining_ticks_in_cycle(id, 0);
            return false;
        }

        self.consume_inputs(id, &config.input_requirements);

        // Starting cycle - report online if power generator was offline
        let idx = id.idx();
        if let (Some(power_output), Some(network_id)) =
            (config.power_output_per_tick, config.network_id)
            && !self.is_online[idx]
        {
            self.is_online[idx] = true;
            if let Some(network) = networks.get(network_id.0) {
                network.report_capacity_online(power_output);
            }
        }

        // Wake upstream: input connections have space now
        for &target in upstream_targets {
            wake_queue.push(WakeEvent::SpaceAvailable { target });
        }

        remaining = self.cycle_wait_ticks(id);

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

    /// Lazy execution using the shared buffer pool for I/O operations.
    ///
    /// This is the future-facing version that uses `ConnectionBufferArrays`
    /// instead of per-factory connection storage. It enables the simplified
    /// `endpoints_for_graph_edge` implementation.
    ///
    /// Falls back to old connection-based I/O if buffer IDs are not populated
    /// (for backward compatibility with tests that don't use SegmentBuilder).
    #[allow(clippy::too_many_arguments)]
    pub fn run_lazy_with_pool(
        &mut self,
        id: FactoryId,
        current_tick: Ticks,
        satisfaction: u64,
        network_power_delivered: u64,
        wake_queue: &mut WakeQueue,
        upstream_targets: &[ComponentId],
        downstream_targets: &[ComponentId],
        networks: &[&PowerNetwork],
        pool: &mut ConnectionBufferArrays,
    ) -> bool {
        // Check if pool buffers are available. If not, fall back to old method.
        // This happens when factories are created without using SegmentBuilder.
        let use_pool =
            !self.input_buffer_ids(id).is_empty() || !self.output_buffer_ids(id).is_empty();

        if !use_pool {
            return self.run_lazy(
                id,
                current_tick,
                satisfaction,
                network_power_delivered,
                wake_queue,
                upstream_targets,
                downstream_targets,
                networks,
            );
        }

        // Get state from SoA
        let is_awake = self.is_awake(id);
        let wake_at_tick = self.wake_at_tick(id);
        let mut remaining = self.remaining_ticks_in_cycle(id);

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

        // Fast-forward remaining_ticks_in_cycle using exact power accounting.
        let was_mid_cycle = remaining > 0;
        if remaining > 0 {
            let last_observed = self.last_observed_power(id);
            let power_received = network_power_delivered.saturating_sub(last_observed);
            let effective_elapsed = power_received >> POWER_SHIFT;
            remaining = remaining.saturating_sub(effective_elapsed);
        }

        // Clear awake flag (we're processing now)
        self.clear_awake(id);
        self.mark_computed(id, current_tick);
        self.set_last_observed_power(id, network_power_delivered);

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
            self.emit_outputs_to_pool(id, &config.output_products, pool);
            for &target in downstream_targets {
                wake_queue.push(WakeEvent::ItemsArrived { target });
            }
            self.clear_scheduled_wake(id);
            self.set_remaining_ticks_in_cycle(id, 0);
            self.schedule_wake(id, current_tick + 1);
            return true;
        }

        if remaining > 0 {
            // Scale current tick's work by satisfaction
            let tick_progress = (satisfaction >> POWER_SHIFT) as Ticks;
            remaining = remaining.saturating_sub(tick_progress);

            if remaining == 0 {
                // Cycle completes; push products to outputs
                self.emit_outputs_to_pool(id, &config.output_products, pool);
                for &target in downstream_targets {
                    wake_queue.push(WakeEvent::ItemsArrived { target });
                }
                self.clear_scheduled_wake(id);
                self.set_remaining_ticks_in_cycle(id, 0);
                self.schedule_wake(id, current_tick + 1);
                return true;
            } else {
                // Still mid-cycle: sleep until cycle completes
                self.schedule_wake(id, current_tick + remaining);
                self.set_remaining_ticks_in_cycle(id, remaining);
                return false;
            }
        }

        // Try to start a new cycle using pool
        if !self.can_start_cycle_from_pool(
            id,
            &config.input_requirements,
            &config.output_products,
            pool,
        ) {
            // Going IDLE - report offline if power generator was online
            let idx = id.idx();
            if let (Some(power_output), Some(network_id)) =
                (config.power_output_per_tick, config.network_id)
                && self.is_online[idx]
            {
                self.is_online[idx] = false;
                if let Some(network) = networks.get(network_id.0) {
                    network.report_capacity_offline(power_output);
                }
            }
            // Sleep until woken by input arrival or output drain
            self.clear_scheduled_wake(id);
            self.set_remaining_ticks_in_cycle(id, 0);
            return false;
        }

        self.consume_inputs_from_pool(id, &config.input_requirements, pool);

        // Starting cycle - report online if power generator was offline
        let idx = id.idx();
        if let (Some(power_output), Some(network_id)) =
            (config.power_output_per_tick, config.network_id)
            && !self.is_online[idx]
        {
            self.is_online[idx] = true;
            if let Some(network) = networks.get(network_id.0) {
                network.report_capacity_online(power_output);
            }
        }

        // Wake upstream: input connections have space now
        for &target in upstream_targets {
            wake_queue.push(WakeEvent::SpaceAvailable { target });
        }

        remaining = self.cycle_wait_ticks(id);

        if remaining == 0 {
            // 1-tick cycle: emit immediately
            self.emit_outputs_to_pool(id, &config.output_products, pool);
            for &target in downstream_targets {
                wake_queue.push(WakeEvent::ItemsArrived { target });
            }
            self.clear_scheduled_wake(id);
        } else {
            // Multi-tick cycle: sleep until near completion
            self.schedule_wake(id, current_tick + remaining);
        }

        self.set_remaining_ticks_in_cycle(id, remaining);
        true
    }

    /// Checks if a factory can start a new production cycle.
    /// Returns true if inputs are available and outputs have space.
    ///
    /// Uses inline arrays instead of HashMap for aggregation to avoid
    /// allocation overhead on this hot path.
    pub fn can_start_cycle(
        &self,
        id: FactoryId,
        input_requirements: &[ItemBatch],
        output_products: &[ItemBatch],
    ) -> bool {
        let input_conns = self.input_connections(id);
        let output_conns = self.output_connections(id);

        // Aggregate requirements by item type using inline storage.
        // Most factories have 1-4 distinct input types, so 8 slots is plenty.
        let mut required_by_type: [(ItemType, u32); 8] = [(0, 0); 8];
        let mut required_count = 0usize;

        for req in input_requirements {
            // Find existing entry or add new one
            if let Some(entry) = required_by_type[..required_count]
                .iter_mut()
                .find(|(t, _)| *t == req.item_type)
            {
                entry.1 += req.quantity;
            } else if required_count < 8 {
                required_by_type[required_count] = (req.item_type, req.quantity);
                required_count += 1;
            }
        }

        // Check that total available >= total required for each item type
        for &(item_type, needed) in &required_by_type[..required_count] {
            let available: u32 = input_conns
                .iter()
                .filter(|c| c.current_item_type() == Some(item_type))
                .map(|c| c.buffered_item_count() as u32)
                .sum();
            if available < needed {
                return false;
            }
        }

        // Aggregate output products by item type
        let mut produced_by_type: [(ItemType, u32); 8] = [(0, 0); 8];
        let mut produced_count = 0usize;

        for product in output_products {
            if let Some(entry) = produced_by_type[..produced_count]
                .iter_mut()
                .find(|(t, _)| *t == product.item_type)
            {
                entry.1 += product.quantity;
            } else if produced_count < 8 {
                produced_by_type[produced_count] = (product.item_type, product.quantity);
                produced_count += 1;
            }
        }

        // Ensure there is room to place all outputs when the cycle completes.
        for &(item_type, quantity) in &produced_by_type[..produced_count] {
            let capacity: u32 = output_conns
                .iter()
                .filter(|c| c.can_take_item_type(item_type))
                .map(|c| c.max_acceptable_item_count() as u32)
                .sum();
            if capacity < quantity {
                return false;
            }
        }

        true
    }

    /// Consumes input items from the factory's input connections.
    /// Used by compiled mode to run source factories.
    pub fn consume_inputs(&mut self, id: FactoryId, input_requirements: &[ItemBatch]) {
        let input_conns = match self.input_connections.get_mut(id.idx()) {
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
        let output_conns = match self.output_connections.get_mut(id.idx()) {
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

    // === Pool-based methods ===
    // These methods use the shared ConnectionBufferArrays pool instead of
    // per-factory connection storage. They are the future-facing API that
    // enables simplified endpoint resolution.

    /// Checks if a factory can start a new cycle using buffers from the pool.
    ///
    /// Returns true if inputs are available in pool buffers and outputs have space.
    pub fn can_start_cycle_from_pool(
        &self,
        id: FactoryId,
        input_requirements: &[ItemBatch],
        output_products: &[ItemBatch],
        pool: &ConnectionBufferArrays,
    ) -> bool {
        // Get buffer IDs
        let input_ids = self.input_buffer_ids(id);
        let output_ids = self.output_buffer_ids(id);

        // Aggregate requirements by item type
        let mut required_by_type: [(ItemType, u32); 8] = [(0, 0); 8];
        let mut required_count = 0usize;

        for req in input_requirements {
            if let Some(entry) = required_by_type[..required_count]
                .iter_mut()
                .find(|(t, _)| *t == req.item_type)
            {
                entry.1 += req.quantity;
            } else if required_count < 8 {
                required_by_type[required_count] = (req.item_type, req.quantity);
                required_count += 1;
            }
        }

        // Check inputs available
        for &(item_type, needed) in &required_by_type[..required_count] {
            let available: u32 = input_ids
                .iter()
                .filter_map(|&id| pool.get(id))
                .filter_map(|buf| buf.as_input())
                .filter(|c| c.current_item_type() == Some(item_type))
                .map(|c| c.buffered_item_count() as u32)
                .sum();
            if available < needed {
                return false;
            }
        }

        // Aggregate output products by item type
        let mut produced_by_type: [(ItemType, u32); 8] = [(0, 0); 8];
        let mut produced_count = 0usize;

        for product in output_products {
            if let Some(entry) = produced_by_type[..produced_count]
                .iter_mut()
                .find(|(t, _)| *t == product.item_type)
            {
                entry.1 += product.quantity;
            } else if produced_count < 8 {
                produced_by_type[produced_count] = (product.item_type, product.quantity);
                produced_count += 1;
            }
        }

        // Check output space
        for &(item_type, quantity) in &produced_by_type[..produced_count] {
            let capacity: u32 = output_ids
                .iter()
                .filter_map(|&id| pool.get(id))
                .filter_map(|buf| buf.as_output())
                .filter(|c| c.can_take_item_type(item_type))
                .map(|c| c.max_acceptable_item_count() as u32)
                .sum();
            if capacity < quantity {
                return false;
            }
        }

        true
    }

    /// Consumes input items from the factory's buffers in the pool.
    pub fn consume_inputs_from_pool(
        &self,
        id: FactoryId,
        input_requirements: &[ItemBatch],
        pool: &mut ConnectionBufferArrays,
    ) {
        let input_ids = self.input_buffer_ids(id);

        for req in input_requirements {
            let mut remaining = req.quantity;
            for &buffer_id in input_ids {
                if remaining == 0 {
                    break;
                }

                let Some(buffer) = pool.get_mut(buffer_id) else {
                    continue;
                };
                let Some(connection) = buffer.as_input_mut() else {
                    continue;
                };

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

    /// Emits output products to the factory's buffers in the pool.
    pub fn emit_outputs_to_pool(
        &self,
        id: FactoryId,
        output_products: &[ItemBatch],
        pool: &mut ConnectionBufferArrays,
    ) {
        let output_ids = self.output_buffer_ids(id);

        for product in output_products {
            let mut remaining = product.quantity;
            for &buffer_id in output_ids {
                if remaining == 0 {
                    break;
                }

                let Some(buffer) = pool.get_mut(buffer_id) else {
                    continue;
                };
                let Some(connection) = buffer.as_output_mut() else {
                    continue;
                };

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
            network_id: None,
            power_output_per_tick: None,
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
            network_id: Some(power.network_id),
            power_output_per_tick: None,
        };
        self.add(
            config,
            core.ticks_per_cycle,
            core.input_connections,
            core.output_connections,
        )
    }
}

// ============================================================================
// Batch Classification and Execution
// ============================================================================

/// Factory execution state for batch classification.
///
/// Factories are classified each tick to group those with the same execution
/// requirements, enabling batch processing for cache-efficient execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactoryBatchClassification {
    /// No effective progress this tick (zero satisfaction OR brownout).
    /// Covers both `satisfaction == 0` and `tick_progress == 0`.
    NoPower,

    /// Mid-cycle, unblocked → can batch decrement remaining_ticks_in_cycle.
    /// Conditions: remaining > tick_progress, no fast-forward needed.
    MidCycleUnblocked,

    /// Cycle completing this tick → batch output emission.
    /// Conditions: remaining <= tick_progress, remaining > 0.
    CycleCompleting,

    /// Ready to start new cycle → batch input consumption.
    /// Conditions: remaining == 0, can_start_cycle() == true.
    CycleStarting,

    /// Needs fast-forward: multiple ticks elapsed since last computation.
    /// Must run scalar to correctly apply accumulated time with satisfaction scaling.
    /// NOT blocked on I/O - just needs catch-up computation.
    Runnable,

    /// Blocked on I/O: waiting for inputs or output space.
    /// Conditions: remaining == 0, can_start_cycle() == false.
    IOBlocked,
}

/// Result of batch factory classification.
#[derive(Debug, Default)]
pub struct FactoryClassificationResult {
    /// Factories with no power or in brownout (skip).
    pub no_power: Vec<FactoryId>,
    /// Mid-cycle factories with their satisfaction values.
    pub mid_cycle: Vec<(FactoryId, u64)>,
    /// Factories completing their cycle this tick.
    pub completing: Vec<FactoryId>,
    /// Factories ready to start a new cycle.
    pub starting: Vec<FactoryId>,
    /// Factories needing fast-forward (scalar path for time accumulation).
    pub runnable: Vec<FactoryId>,
    /// Factories blocked on I/O (waiting for inputs/outputs).
    pub io_blocked: Vec<FactoryId>,
}

/// Result of starting a batch of factories.
#[derive(Debug, Default)]
pub struct StartingBatchResult {
    /// Factories that successfully started a new cycle.
    pub started: Vec<FactoryId>,
    /// Factories that produced output immediately (1-tick cycles).
    pub produced_immediate: Vec<FactoryId>,
}

/// Result of mid-cycle batch execution (for metrics tracking).
#[derive(Debug, Clone, Copy, Default)]
pub struct MidCycleBatchResult {
    /// Whether SIMD uniform path was taken (>= 8, same satisfaction).
    pub simd_uniform: bool,
    /// Whether SIMD variable path was taken (>= 8, different satisfactions).
    pub simd_variable: bool,
    /// Number of factories processed.
    pub factories_processed: usize,
}

/// Gathered state for bulk classification.
///
/// Packs factory state contiguously for cache-friendly iteration during
/// classification. This is beneficial for large batches (>= 64 factories)
/// where the gather overhead is amortized across many classifications.
#[derive(Debug, Default)]
pub struct BulkClassificationState {
    /// Factory IDs being classified
    pub factory_ids: Vec<FactoryId>,
    /// Satisfaction values (parallel to factory_ids)
    pub satisfactions: Vec<u64>,
    /// Last computed tick values (parallel to factory_ids)
    pub last_computed: Vec<Ticks>,
    /// Remaining ticks in cycle (parallel to factory_ids)
    pub remaining: Vec<Ticks>,
    /// Tick progress values (satisfaction >> POWER_SHIFT)
    pub tick_progress: Vec<Ticks>,
    /// Can start cycle flags (parallel to factory_ids)
    pub can_start: Vec<bool>,
}

impl BulkClassificationState {
    /// Creates a new bulk state with the given capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            factory_ids: Vec::with_capacity(capacity),
            satisfactions: Vec::with_capacity(capacity),
            last_computed: Vec::with_capacity(capacity),
            remaining: Vec::with_capacity(capacity),
            tick_progress: Vec::with_capacity(capacity),
            can_start: Vec::with_capacity(capacity),
        }
    }

    /// Clears all vectors for reuse.
    pub fn clear(&mut self) {
        self.factory_ids.clear();
        self.satisfactions.clear();
        self.last_computed.clear();
        self.remaining.clear();
        self.tick_progress.clear();
        self.can_start.clear();
    }
}

impl FactoryArrays {
    // === Batch Classification API ===

    /// Classify a single factory for batch execution.
    ///
    /// The `satisfaction` parameter is a fixed-point fraction (0-POWER_SCALE)
    /// representing the power network's satisfaction ratio for this factory.
    pub fn classify_single(
        &self,
        fid: FactoryId,
        current_tick: Ticks,
        satisfaction: u64,
    ) -> FactoryBatchClassification {
        use FactoryBatchClassification::*;

        // 1. Check power - covers both zero satisfaction AND brownout
        let tick_progress = (satisfaction >> POWER_SHIFT) as Ticks;
        if tick_progress == 0 {
            return NoPower; // No progress possible (zero power or brownout)
        }

        // 2. Check for fast-forward case (multiple ticks elapsed since last run)
        let last_computed = self.last_computed_tick(fid);
        if current_tick.saturating_sub(last_computed) > 1 {
            // Need scalar path to handle accumulated time correctly
            return Runnable;
        }

        // 3. Check remaining ticks
        let remaining = self.remaining_ticks_in_cycle(fid);

        if remaining == 0 {
            // Cycle complete, try to start new one
            if self.can_start_cycle_from_config(fid) {
                return CycleStarting;
            }
            return IOBlocked; // Waiting for inputs or output space
        }

        // 4. Check if cycle completes this tick
        if remaining <= tick_progress {
            return CycleCompleting;
        }

        // 5. Mid-cycle, just need to decrement
        MidCycleUnblocked
    }

    /// Classify a set of factories for batch execution.
    /// Returns grouped factory IDs by their execution state.
    ///
    /// Caller is responsible for filtering to only awake factories (e.g., via wake_bitmap).
    /// This method does not check is_awake since it may have been cleared by drain_awake_factories.
    pub fn classify_batch(
        &self,
        factory_ids: &[FactoryId],
        current_tick: Ticks,
        satisfaction_fn: impl Fn(FactoryId) -> u64,
    ) -> FactoryClassificationResult {
        let mut result = FactoryClassificationResult::default();

        for &fid in factory_ids {
            let satisfaction = satisfaction_fn(fid);
            match self.classify_single(fid, current_tick, satisfaction) {
                FactoryBatchClassification::NoPower => result.no_power.push(fid),
                FactoryBatchClassification::MidCycleUnblocked => {
                    result.mid_cycle.push((fid, satisfaction));
                }
                FactoryBatchClassification::CycleCompleting => result.completing.push(fid),
                FactoryBatchClassification::CycleStarting => result.starting.push(fid),
                FactoryBatchClassification::Runnable => result.runnable.push(fid),
                FactoryBatchClassification::IOBlocked => result.io_blocked.push(fid),
            }
        }

        result
    }

    /// Gather state for bulk classification.
    ///
    /// Phase 1: Gather all state arrays into contiguous buffers.
    /// This improves cache locality for the classification phase.
    pub fn gather_bulk_state(
        &self,
        factory_ids: &[FactoryId],
        satisfaction_fn: impl Fn(FactoryId) -> u64,
        state: &mut BulkClassificationState,
    ) {
        state.clear();

        let count = factory_ids.len();

        // Pre-size for efficiency
        state.factory_ids.reserve(count);
        state.satisfactions.reserve(count);
        state.last_computed.reserve(count);
        state.remaining.reserve(count);
        state.tick_progress.reserve(count);
        state.can_start.reserve(count);

        // Gather pass: collect all hot-path state into contiguous buffers
        for &fid in factory_ids {
            state.factory_ids.push(fid);

            let satisfaction = satisfaction_fn(fid);
            state.satisfactions.push(satisfaction);

            let last_computed = self.last_computed_tick(fid);
            state.last_computed.push(last_computed);

            let remaining = self.remaining_ticks_in_cycle(fid);
            state.remaining.push(remaining);

            let tick_progress = (satisfaction >> POWER_SHIFT) as Ticks;
            state.tick_progress.push(tick_progress);

            // Only check can_start if remaining == 0 (otherwise it's irrelevant)
            let can_start = if remaining == 0 {
                self.can_start_cycle_from_config(fid)
            } else {
                false
            };
            state.can_start.push(can_start);
        }
    }

    /// Classify factories from bulk-gathered state.
    ///
    /// Phase 2: Classify from contiguous buffers (cache-friendly).
    pub fn classify_from_bulk_state(
        state: &BulkClassificationState,
        current_tick: Ticks,
    ) -> FactoryClassificationResult {
        let mut result = FactoryClassificationResult::default();

        // Pre-allocate result vectors based on expected distribution
        let count = state.factory_ids.len();
        result.mid_cycle.reserve(count / 2);
        result.completing.reserve(count / 4);
        result.starting.reserve(count / 4);

        for i in 0..state.factory_ids.len() {
            let fid = state.factory_ids[i];
            let satisfaction = state.satisfactions[i];
            let last_computed = state.last_computed[i];
            let remaining = state.remaining[i];
            let tick_progress = state.tick_progress[i];
            let can_start = state.can_start[i];

            // Classification logic (inlined for cache efficiency)
            if tick_progress == 0 {
                result.no_power.push(fid);
                continue;
            }

            if current_tick.saturating_sub(last_computed) > 1 {
                result.runnable.push(fid);
                continue;
            }

            if remaining == 0 {
                if can_start {
                    result.starting.push(fid);
                } else {
                    result.io_blocked.push(fid);
                }
                continue;
            }

            if remaining <= tick_progress {
                result.completing.push(fid);
            } else {
                result.mid_cycle.push((fid, satisfaction));
            }
        }

        result
    }

    /// Classify factories using bulk gathering for better cache locality.
    ///
    /// This is the recommended method for large batches (>= 64 factories).
    /// For smaller batches, `classify_batch` may be faster due to less overhead.
    pub fn classify_batch_bulk(
        &self,
        factory_ids: &[FactoryId],
        current_tick: Ticks,
        satisfaction_fn: impl Fn(FactoryId) -> u64,
        state: &mut BulkClassificationState,
    ) -> FactoryClassificationResult {
        self.gather_bulk_state(factory_ids, satisfaction_fn, state);
        Self::classify_from_bulk_state(state, current_tick)
    }

    /// Check if factory can start a new cycle by reading config internally.
    ///
    /// This is a convenience method that gets input_requirements and output_products
    /// from the factory's stored configuration.
    pub fn can_start_cycle_from_config(&self, fid: FactoryId) -> bool {
        let config = match self.config(fid) {
            Some(c) => c,
            None => return false,
        };
        self.can_start_cycle(fid, &config.input_requirements, &config.output_products)
    }

    // === Batch Execution API ===

    /// Clear awake flag and scheduled wake for a batch of factories.
    /// Used for NoPower factories that should skip execution entirely.
    pub fn clear_awake_batch(&mut self, factory_ids: &[FactoryId]) {
        let _span = tracing::trace_span!("FactoryArrays::clear_awake_batch").entered();
        for &fid in factory_ids {
            self.clear_awake(fid);
            self.clear_scheduled_wake(fid);
        }
    }

    /// Execute mid-cycle factories in batch (just decrement remaining_ticks_in_cycle).
    ///
    /// Schedules timed wakes for factories that haven't completed yet.
    /// If remaining becomes 0, the factory will need to be re-classified as completing.
    ///
    /// Uses SIMD acceleration when beneficial (batch >= 8 elements).
    /// Returns information about which execution path was taken for metrics tracking.
    pub fn run_mid_cycle_batch(
        &mut self,
        factories: &[(FactoryId, u64)], // (id, satisfaction)
        current_tick: Ticks,
    ) -> MidCycleBatchResult {
        let _span = tracing::trace_span!("run_mid_cycle_batch").entered();

        if factories.is_empty() {
            return MidCycleBatchResult::default();
        }

        // Check if satisfaction is uniform (common case - all factories on same power network)
        let first_satisfaction = factories[0].1;
        let uniform = factories.iter().all(|(_, sat)| *sat == first_satisfaction);

        // Use SIMD for large uniform batches
        if uniform && factories.len() >= 8 {
            let tick_progress = (first_satisfaction >> POWER_SHIFT) as Ticks;
            let indices: Vec<usize> = factories.iter().map(|(fid, _)| fid.idx()).collect();

            {
                let _simd_span = tracing::trace_span!("simd_decrement_uniform").entered();
                crate::utils::simd::batch_decrement_u64(
                    &mut self.remaining_ticks_in_cycle,
                    &indices,
                    tick_progress,
                );
            }

            // Update wake scheduling (still scalar - wake state is per-factory)
            {
                let _wake_span = tracing::trace_span!("post_simd_wake_scheduling").entered();
                for &(fid, _) in factories {
                    self.clear_awake(fid);
                    self.mark_computed(fid, current_tick);

                    let new_remaining = self.remaining_ticks_in_cycle(fid);
                    if new_remaining > 0 {
                        self.schedule_wake(fid, current_tick + new_remaining);
                    }
                }
            }

            MidCycleBatchResult {
                simd_uniform: true,
                simd_variable: false,
                factories_processed: factories.len(),
            }
        } else if factories.len() >= 8 {
            // SIMD path with variable decrements
            let indices: Vec<usize> = factories.iter().map(|(fid, _)| fid.idx()).collect();
            let decrements: Vec<u64> = factories
                .iter()
                .map(|(_, sat)| *sat >> POWER_SHIFT)
                .collect();

            {
                let _simd_span = tracing::trace_span!("simd_decrement_variable").entered();
                crate::utils::simd::batch_decrement_u64_variable(
                    &mut self.remaining_ticks_in_cycle,
                    &indices,
                    &decrements,
                );
            }

            // Update wake scheduling
            {
                let _wake_span = tracing::trace_span!("post_simd_wake_scheduling").entered();
                for &(fid, _) in factories {
                    self.clear_awake(fid);
                    self.mark_computed(fid, current_tick);

                    let new_remaining = self.remaining_ticks_in_cycle(fid);
                    if new_remaining > 0 {
                        self.schedule_wake(fid, current_tick + new_remaining);
                    }
                }
            }

            MidCycleBatchResult {
                simd_uniform: false,
                simd_variable: true,
                factories_processed: factories.len(),
            }
        } else {
            // Scalar path for small batches
            let _scalar_span = tracing::trace_span!("scalar_mid_cycle").entered();
            for &(fid, satisfaction) in factories {
                let tick_progress = (satisfaction >> POWER_SHIFT) as Ticks;

                // Decrement remaining
                let remaining = self.remaining_ticks_in_cycle(fid);
                let new_remaining = remaining.saturating_sub(tick_progress);
                self.set_remaining_ticks_in_cycle(fid, new_remaining);

                // Clear awake, update last_computed
                self.clear_awake(fid);
                self.mark_computed(fid, current_tick);

                if new_remaining > 0 {
                    // Schedule wake when cycle will complete
                    self.schedule_wake(fid, current_tick + new_remaining);
                }
            }

            MidCycleBatchResult {
                simd_uniform: false,
                simd_variable: false,
                factories_processed: factories.len(),
            }
        }
    }

    /// Execute completing factories in batch (emit outputs).
    ///
    /// Returns list of factories that produced output (for wake propagation to downstream).
    pub fn run_completing_batch(
        &mut self,
        factories: &[FactoryId],
        current_tick: Ticks,
        pool: &mut ConnectionBufferArrays,
    ) -> Vec<FactoryId> {
        let _span = tracing::trace_span!("run_completing_batch").entered();
        let mut produced = Vec::with_capacity(factories.len());

        for &fid in factories {
            self.set_remaining_ticks_in_cycle(fid, 0);

            if let Some(config) = self.config(fid).cloned() {
                self.emit_outputs_to_pool(fid, &config.output_products, pool);
                produced.push(fid);
            }

            self.clear_awake(fid);
            self.clear_scheduled_wake(fid); // One-shot: clear timed wake after firing
            self.mark_computed(fid, current_tick);
            // Schedule wake next tick to attempt a new cycle
            self.schedule_wake(fid, current_tick + 1);
        }

        produced
    }

    /// Execute starting factories in batch (consume inputs, start cycle).
    ///
    /// Returns information about which factories started and which produced immediately.
    pub fn run_starting_batch(
        &mut self,
        factories: &[FactoryId],
        current_tick: Ticks,
        pool: &mut ConnectionBufferArrays,
    ) -> StartingBatchResult {
        let _span = tracing::trace_span!("run_starting_batch").entered();
        let mut result = StartingBatchResult::default();

        for &fid in factories {
            // Get config for this factory
            let Some(config) = self.config(fid).cloned() else {
                self.clear_awake(fid);
                continue;
            };

            // Re-check can start using pool (conditions may have changed since classification)
            if !self.can_start_cycle_from_pool(
                fid,
                &config.input_requirements,
                &config.output_products,
                pool,
            ) {
                self.clear_awake(fid);
                continue;
            }

            // Consume inputs from pool
            self.consume_inputs_from_pool(fid, &config.input_requirements, pool);

            // Start cycle
            let remaining = self.cycle_wait_ticks(fid);
            self.set_remaining_ticks_in_cycle(fid, remaining);
            result.started.push(fid);

            if remaining == 0 {
                // 1-tick cycle: emit immediately
                self.emit_outputs_to_pool(fid, &config.output_products, pool);
                self.clear_scheduled_wake(fid);
                self.schedule_wake(fid, current_tick + 1);
                result.produced_immediate.push(fid);
            } else {
                // Multi-tick cycle: schedule wake for completion
                self.schedule_wake(fid, current_tick + remaining);
            }

            self.clear_awake(fid);
            self.mark_computed(fid, current_tick);
        }

        result
    }

    // === Slice Accessors (test-only) ===

    #[cfg(test)]
    pub fn remaining_ticks_slice(&self) -> &[Ticks] {
        &self.remaining_ticks_in_cycle
    }

    #[cfg(test)]
    pub fn remaining_ticks_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.remaining_ticks_in_cycle
    }

    #[cfg(test)]
    pub fn is_awake_slice(&self) -> &[bool] {
        &self.is_awake
    }

    #[cfg(test)]
    pub fn is_awake_slice_mut(&mut self) -> &mut [bool] {
        &mut self.is_awake
    }

    #[cfg(test)]
    pub fn wake_at_tick_slice(&self) -> &[Option<Ticks>] {
        &self.wake_at_tick
    }

    #[cfg(test)]
    pub fn last_computed_tick_slice(&self) -> &[Ticks] {
        &self.last_computed_tick
    }

    // === Compiled-Mode Batch Execution API ===
    //
    // These methods are optimized for compiled segment execution where:
    // - All factories share the same power satisfaction
    // - No wake scheduling is needed (factories execute every tick)
    // - Source factories don't emit outputs (absorbed by segment)
    // - Dest factories don't check inputs (provided by segment)

    /// Classify factories for compiled batch execution.
    ///
    /// Simpler than `classify_batch` - no blocked check, single satisfaction/power.
    /// Fast-forwards elapsed time and classifies into mid_cycle vs cycle_complete.
    ///
    /// IMPORTANT: Only classifies as `cycle_complete` if the factory was mid-cycle
    /// and reached 0 after fast-forward. Factories that start at remaining=0
    /// go to `idle` (need to start a new cycle, not emit outputs).
    pub fn classify_compiled_batch(
        &mut self,
        factory_ids: &[FactoryId],
        current_tick: Ticks,
        satisfaction: u64,
        network_power_delivered: u64,
    ) -> CompiledClassificationResult {
        let mut result = CompiledClassificationResult::default();

        // Skip all if no power
        if satisfaction == 0 {
            return result;
        }

        for &fid in factory_ids {
            let mut remaining = self.remaining_ticks_in_cycle(fid);
            let was_mid_cycle = remaining > 0;

            // Fast-forward using exact power accounting.
            // power_received = network_power_delivered - last_observed_power
            // effective_ticks = power_received >> POWER_SHIFT
            if remaining > 0 {
                let last_observed = self.last_observed_power(fid);
                let power_received = network_power_delivered.saturating_sub(last_observed);
                let effective_ticks = power_received >> POWER_SHIFT;
                remaining = remaining.saturating_sub(effective_ticks);
            }

            // Update state
            self.set_remaining_ticks_in_cycle(fid, remaining);
            self.mark_computed(fid, current_tick);
            self.set_last_observed_power(fid, network_power_delivered);

            // Classify based on whether cycle completed THIS tick
            if remaining > 0 {
                result.mid_cycle.push(fid);
            } else if was_mid_cycle {
                // Factory was mid-cycle and just completed → emit outputs
                result.cycle_complete.push(fid);
            } else {
                // Factory was already at remaining=0 → needs to start new cycle (no emit)
                result.idle.push(fid);
            }
        }

        result
    }

    /// Mark source factories as completing their cycle.
    ///
    /// Sources ignore output space (outputs absorbed by compiled segment).
    /// Does NOT emit outputs - that's the key difference from dest factories.
    /// Does NOT start a new cycle - leaves remaining = 0 so factory is "idle" next tick,
    /// matching interpreted mode's 1-tick gap.
    pub fn complete_compiled_source_batch(&mut self, factories: &[FactoryId], current_tick: Ticks) {
        for &fid in factories {
            // Leave remaining = 0 so factory is "idle" next tick
            self.set_remaining_ticks_in_cycle(fid, 0);
            self.mark_computed(fid, current_tick);
        }
    }

    /// Start new cycle for idle source factories.
    ///
    /// Consumes inputs if available, ignores output space (absorbed).
    pub fn start_compiled_source_batch(&mut self, factories: &[FactoryId], current_tick: Ticks) {
        for &fid in factories {
            if let Some(config) = self.config(fid).cloned() {
                // Source: check inputs only, ignore output space
                if self.can_start_cycle(fid, &config.input_requirements, &[]) {
                    self.consume_inputs(fid, &config.input_requirements);
                    // Start new cycle
                    self.set_remaining_ticks_in_cycle(fid, self.cycle_wait_ticks(fid));
                }
            }

            self.mark_computed(fid, current_tick);
        }
    }

    /// Batch emit outputs for dest factories completing their cycle.
    ///
    /// In compiled mode, inputs are assumed available (validated at compile time).
    /// Does NOT start a new cycle - leaves remaining = 0 so the factory is classified
    /// as "idle" on the next tick, matching interpreted mode's 1-tick gap between
    /// cycle completion and new cycle start.
    pub fn run_compiled_dest_batch(
        &mut self,
        factories: &[FactoryId],
        current_tick: Ticks,
        pool: &mut ConnectionBufferArrays,
    ) {
        for &fid in factories {
            if let Some(config) = self.config(fid).cloned() {
                // Emit outputs from completed cycle (using pool buffers)
                self.emit_outputs_to_pool(fid, &config.output_products, pool);
            }

            // Leave remaining = 0 so factory is "idle" next tick (matches interpreted mode)
            self.set_remaining_ticks_in_cycle(fid, 0);
            self.mark_computed(fid, current_tick);
        }
    }

    /// Start new cycle for idle dest factories (without emitting outputs).
    ///
    /// Used for factories that were already at remaining=0 when entering compiled mode.
    /// They already emitted their outputs in interpreted mode, so we just start a new cycle.
    /// Inputs are assumed available per throughput validation.
    pub fn start_compiled_dest_batch(&mut self, factories: &[FactoryId], current_tick: Ticks) {
        for &fid in factories {
            // Start new cycle immediately (inputs assumed available, no emit)
            self.set_remaining_ticks_in_cycle(fid, self.cycle_wait_ticks(fid));
            self.mark_computed(fid, current_tick);
        }
    }
}

/// Result of compiled-mode classification.
#[derive(Debug, Default)]
pub struct CompiledClassificationResult {
    /// Factories still mid-cycle (remaining_ticks > 0).
    pub mid_cycle: Vec<FactoryId>,
    /// Factories that completed their cycle this tick (was mid-cycle, now remaining=0).
    /// These should emit outputs and start a new cycle.
    pub cycle_complete: Vec<FactoryId>,
    /// Factories that were already idle (remaining=0 before fast-forward).
    /// These should just start a new cycle without emitting outputs.
    pub idle: Vec<FactoryId>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::ItemType;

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

    /// Helper to run a factory for one tick using run_lazy at 100% power.
    fn run_tick(id: FactoryId, arrays: &mut FactoryArrays, tick: Ticks) {
        use crate::power::POWER_SCALE;
        let mut wake_queue = WakeQueue::new();
        // Cumulative power at 100% = tick * POWER_SCALE
        let power_delivered = tick * POWER_SCALE;
        arrays.run_lazy(
            id,
            tick,
            POWER_SCALE,
            power_delivered,
            &mut wake_queue,
            &[],
            &[],
            &[], // networks - empty for tests without power generation
        );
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
        // The factory started cycle on tick 0, set remaining = cycle_wait_ticks = 2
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

    // === WakeWheel Tests ===

    #[test]
    fn wake_wheel_basic_timed_wake() {
        let mut wheel = WakeWheel::new();
        let fid = FactoryId::new(0, 0);

        // Schedule wake for tick 100
        wheel.insert(100, fid);

        // Process tick 99 - should get nothing
        let due = wheel.process_bucket(99);
        assert!(due.is_empty());

        // Process tick 100 - should get the entry
        let due = wheel.process_bucket(100);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], (100, fid));
    }

    #[test]
    fn wake_wheel_far_future_wake() {
        let mut wheel = WakeWheel::new();
        let fid = FactoryId::new(0, 0);

        // Schedule wake 5000 ticks ahead (beyond wheel size of 4096)
        wheel.insert(5000, fid);

        // 5000 & 4095 = 904, so it goes in bucket 904
        // Process tick 904 - should NOT get the entry (far-future)
        let due = wheel.process_bucket(904);
        assert!(due.is_empty());

        // Process tick 5000 - should get the entry
        let due = wheel.process_bucket(5000);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], (5000, fid));
    }

    #[test]
    fn wake_wheel_bucket_collision() {
        let mut wheel = WakeWheel::new();
        let fid1 = FactoryId::new(0, 0);
        let fid2 = FactoryId::new(1, 0);

        // Ticks 100 and 4196 both map to bucket 100 (4196 & 4095 = 100)
        wheel.insert(100, fid1);
        wheel.insert(4196, fid2);

        // Process tick 100 - should only get fid1
        let due = wheel.process_bucket(100);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], (100, fid1));

        // Process tick 4196 - should get fid2
        let due = wheel.process_bucket(4196);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], (4196, fid2));
    }

    #[test]
    fn factory_arrays_schedule_wake_deduplication() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // Schedule wake for tick 100
        arrays.schedule_wake(fid, 100);
        let entries1 = arrays.wake_wheel.total_entries();

        // Schedule same wake again - should not add another entry
        arrays.schedule_wake(fid, 100);
        let entries2 = arrays.wake_wheel.total_entries();

        assert_eq!(
            entries1, entries2,
            "De-duplication should prevent duplicate entries"
        );
    }

    #[test]
    fn factory_arrays_reschedule_later() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_awake(fid);

        // Schedule wake for tick 100
        arrays.schedule_wake(fid, 100);

        // Reschedule to tick 200
        arrays.schedule_wake(fid, 200);

        // SoA should show tick 200
        assert_eq!(arrays.wake_at_tick(fid), Some(200));

        // Process tick 100 - old entry is stale, SoA filter catches it
        let awake = arrays.drain_awake_factories(100);
        assert!(
            awake.is_empty(),
            "Stale entry should be filtered by SoA check"
        );

        // Process tick 200 - should wake
        let awake = arrays.drain_awake_factories(200);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn factory_arrays_reschedule_earlier() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_awake(fid);

        // Schedule wake for tick 200
        arrays.schedule_wake(fid, 200);

        // Reschedule to tick 100 (earlier)
        arrays.schedule_wake(fid, 100);

        // SoA should show tick 100
        assert_eq!(arrays.wake_at_tick(fid), Some(100));

        // Process tick 100 - should wake
        let awake = arrays.drain_awake_factories(100);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn factory_arrays_cancel_wake() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_awake(fid);

        // Schedule wake for tick 100
        arrays.schedule_wake(fid, 100);

        // Cancel it
        arrays.clear_scheduled_wake(fid);

        // SoA should be None
        assert_eq!(arrays.wake_at_tick(fid), None);

        // Process tick 100 - stale entry filtered
        let awake = arrays.drain_awake_factories(100);
        assert!(awake.is_empty(), "Cancelled wake should not fire");
    }

    #[test]
    fn factory_arrays_event_wake_deduplication() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // Clear the initial awake state
        arrays.clear_awake(fid);

        // Event wake at tick 50
        arrays.event_wake(fid, 50);

        // Factory should be awake with scheduled wake
        assert!(arrays.is_awake(fid));
        assert_eq!(arrays.wake_at_tick(fid), Some(51));

        // Event wake again - should be de-duplicated (already awake)
        // wake_at_tick should not change
        arrays.event_wake(fid, 50);

        assert!(
            arrays.is_awake(fid),
            "Factory should still be awake after de-duplicated event wake"
        );
        assert_eq!(
            arrays.wake_at_tick(fid),
            Some(51),
            "wake_at_tick should not change after de-duplicated event wake"
        );

        // For small factories (< WAKE_LIST_THRESHOLD), wake wheel is not used
        // Instead we use the may_have_unwheeled_wakes flag for catch-up scanning
        assert!(
            arrays.may_have_unwheeled_wakes,
            "Small factory should set may_have_unwheeled_wakes flag"
        );
    }

    #[test]
    fn factory_arrays_event_wake_schedules_next_tick() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // Clear the initial awake state
        arrays.clear_awake(fid);

        // Event wake at tick 50 should schedule for tick 51
        arrays.event_wake(fid, 50);

        assert!(arrays.is_awake(fid));
        assert_eq!(arrays.wake_at_tick(fid), Some(51));
    }

    #[test]
    fn factory_arrays_overdue_wake_on_load() {
        use crate::execution::SleepState;

        let mut arrays = FactoryArrays::new();

        // Simulate deserialization with past wake_at_tick
        // In real usage, segment loads at the same tick it was saved, so the bucket matches
        let config = FactoryConfig {
            input_requirements: vec![],
            output_products: vec![],
            energy_per_tick: 0,
            network_id: None,
            power_output_per_tick: None,
        };
        let sleep_state = SleepState {
            is_awake: false,
            wake_at_tick: Some(100),
            last_computed_tick: 95,
        };
        let fid = arrays.add_with_state(
            config,
            10,
            vec![],
            vec![],
            5, // remaining_ticks
            &sleep_state,
            false, // is_online
        );

        // Process the same bucket tick - entry fires because wake_at_tick <= now
        // This tests the <= semantics (100 <= 100)
        let awake = arrays.drain_awake_factories(100);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn factory_arrays_overdue_wake_same_bucket() {
        use crate::execution::SleepState;

        let mut arrays = FactoryArrays::new();

        // Test overdue wake when entry is in same bucket but earlier tick
        // Entry for tick 100 is in bucket 100
        // Processing tick 105 (also bucket 105) would miss it
        // But processing tick 4196 (also bucket 100) catches it with <= filter
        let config = FactoryConfig {
            input_requirements: vec![],
            output_products: vec![],
            energy_per_tick: 0,
            network_id: None,
            power_output_per_tick: None,
        };
        let sleep_state = SleepState {
            is_awake: false,
            wake_at_tick: Some(100), // Overdue
            last_computed_tick: 95,
        };
        let fid = arrays.add_with_state(config, 10, vec![], vec![], 5, &sleep_state, false);

        // Processing tick 4196 (same bucket as 100: 4196 & 4095 = 100)
        // The entry (100, fid) is due because 100 <= 4196
        let awake = arrays.drain_awake_factories(4196);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn factory_arrays_empty_bucket() {
        let mut arrays = FactoryArrays::new();

        // No factories scheduled for tick 100
        let awake = arrays.drain_awake_factories(100);
        assert!(awake.is_empty());
    }

    #[test]
    fn factory_arrays_reschedule_storm() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_awake(fid);

        // Reschedule 100 times to different ticks
        for tick in 0..100 {
            arrays.schedule_wake(fid, tick * 10);
        }

        // Final SoA should show last scheduled tick
        assert_eq!(arrays.wake_at_tick(fid), Some(990));

        // Processing earlier ticks should find stale entries
        for tick in 0..99 {
            let awake = arrays.drain_awake_factories(tick * 10);
            assert!(
                awake.is_empty(),
                "Stale entry at tick {} should be filtered",
                tick * 10
            );
        }

        // Processing final tick should wake
        let awake = arrays.drain_awake_factories(990);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    // === Threshold Crossing Tests ===
    //
    // These tests verify correct behavior when growing past WAKE_LIST_THRESHOLD.

    #[test]
    fn small_factory_skips_wake_wheel_insertion() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // Clear initial awake state
        arrays.clear_awake(fid);

        // Schedule a wake while small
        arrays.schedule_wake(fid, 100);

        // Wake wheel should be empty (we skipped insertion for small factory)
        assert_eq!(
            arrays.wake_wheel.total_entries(),
            0,
            "Small factory should not insert to wake wheel"
        );

        // But the flag should be set
        assert!(
            arrays.may_have_unwheeled_wakes,
            "Flag should be set when scheduling while small"
        );

        // drain_awake_factories should still work (uses scan)
        let awake = arrays.drain_awake_factories(100);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);

        // After scan, flag should be cleared
        assert!(
            !arrays.may_have_unwheeled_wakes,
            "Flag should be cleared after scan"
        );
    }

    #[test]
    fn grow_past_threshold_uses_catchup_scan() {
        let mut arrays = FactoryArrays::new();

        // Start with one factory and schedule a wake while small
        let first_fid = sample_factory(&mut arrays, 3);
        arrays.clear_awake(first_fid);
        arrays.schedule_wake(first_fid, 100);

        // Verify we're small and flag is set
        assert!(arrays.len() < WAKE_LIST_THRESHOLD);
        assert!(arrays.may_have_unwheeled_wakes);

        // Now add more factories to grow past threshold
        // (In practice this would be many more, but for testing we just verify the logic)
        for _ in 0..(WAKE_LIST_THRESHOLD - 1) {
            let fid = sample_factory(&mut arrays, 3);
            arrays.clear_awake(fid);
        }

        // Now we're at or past threshold
        assert!(arrays.len() >= WAKE_LIST_THRESHOLD);

        // The flag should still be set (we had unwheeled wakes from when we were small)
        assert!(
            arrays.may_have_unwheeled_wakes,
            "Flag should persist after growing past threshold"
        );

        // drain_awake_factories should use scan (because of flag) and find the wake
        let awake = arrays.drain_awake_factories(100);
        assert!(
            awake.contains(&first_fid),
            "Catch-up scan should find wake scheduled while small"
        );

        // After scan, flag should be cleared
        assert!(
            !arrays.may_have_unwheeled_wakes,
            "Flag should be cleared after catch-up scan"
        );

        // Future drains (if still large and flag is false) would use wake wheel
        // Schedule a new wake - this time it should go to the wheel
        let new_fid = FactoryId::new((arrays.len() - 1) as u32, 0);
        arrays.schedule_wake(new_fid, 200);

        // Wake wheel should now have an entry
        assert!(
            arrays.wake_wheel.total_entries() > 0,
            "Large factory should insert to wake wheel"
        );

        // Flag should still be false (we inserted to wheel)
        assert!(
            !arrays.may_have_unwheeled_wakes,
            "Flag should remain false when inserting to wheel"
        );
    }

    // === Power Dropout Tests ===
    //
    // These tests verify correct wake wheel behavior during power dropout scenarios.
    // The power system would emit events that we simulate here.

    #[test]
    fn power_dropout_mid_cycle_stales_scheduled_wake() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 100); // 100-tick cycle

        // Clear initial awake state
        arrays.clear_awake(fid);

        // Factory starts cycle at tick 0, schedules wake at tick 100
        // (Simulating: factory consumed inputs, scheduled completion)
        arrays.schedule_wake(fid, 100);
        arrays.set_remaining_ticks_in_cycle(fid, 100);

        // At tick 50, power drops - power system would event-wake the factory
        // (Simulating: StationPowerBuffers detects buffer empty, emits wake event)
        arrays.event_wake(fid, 50);

        // Factory should be awake (event-woken)
        assert!(arrays.is_awake(fid));
        // wake_at_tick is now 51 (event wake schedules for next tick)
        assert_eq!(arrays.wake_at_tick(fid), Some(51));

        // Process tick 51 - factory wakes up, sees no power
        let awake = arrays.drain_awake_factories(51);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);

        // Factory clears its scheduled wake and waits for NetworkPowerRestored
        // (No scheduled wake - waiting for event)
        arrays.clear_scheduled_wake(fid);
        arrays.clear_awake(fid);

        // The old wheel entry for tick 100 is now stale
        // Process tick 100 - should NOT wake (factory is sleeping, wake_at_tick = None)
        let awake = arrays.drain_awake_factories(100);
        assert!(
            awake.is_empty(),
            "Stale wake at tick 100 should be filtered"
        );
    }

    #[test]
    fn power_restore_after_dropout() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 100);

        arrays.clear_awake(fid);

        // Factory was mid-cycle with remaining=50, power dropped at tick 50
        // Remaining work = 50 more ticks
        arrays.set_remaining_ticks_in_cycle(fid, 50);

        // Power returns at tick 200 - power system emits NetworkPowerRestored event
        // (Simulating: PowerNetwork distributes energy via satisfaction ratio)
        arrays.event_wake(fid, 200);

        // Factory should be awake
        assert!(arrays.is_awake(fid));
        assert_eq!(arrays.wake_at_tick(fid), Some(201));

        // Process tick 201 - factory wakes and reschedules for completion
        let awake = arrays.drain_awake_factories(201);
        assert_eq!(awake.len(), 1);

        // Factory resumes: schedules wake at 201 + 50 = 251
        arrays.clear_awake(fid);
        arrays.schedule_wake(fid, 251);
        arrays.mark_computed(fid, 201);

        // Process tick 251 - factory completes cycle
        let awake = arrays.drain_awake_factories(251);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);

        // Remaining should still be 50 (we didn't actually run the factory logic)
        // In reality, factory would complete and set remaining = 0
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 50);
    }

    #[test]
    fn power_dropout_timing_active_ticks_only() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 100);

        arrays.clear_awake(fid);

        // Factory starts cycle at tick 0, schedules completion at tick 100
        arrays.schedule_wake(fid, 100);
        arrays.set_remaining_ticks_in_cycle(fid, 100);
        arrays.mark_computed(fid, 0);

        // Power drops at tick 30 (30 ticks of work done)
        // Factory wakes, remaining = 100 - 30 = 70
        arrays.event_wake(fid, 30);
        let awake = arrays.drain_awake_factories(31);
        assert_eq!(awake.len(), 1);

        // Factory sees no power, updates remaining (fast-forward)
        // In real run_lazy: remaining = remaining - (current_tick - last_computed) = 100 - 30 = 70
        // Factory then sleeps (no power)
        arrays.clear_awake(fid);
        arrays.clear_scheduled_wake(fid);
        arrays.set_remaining_ticks_in_cycle(fid, 70);
        arrays.mark_computed(fid, 30);

        // Time passes without power (factory stays asleep)
        // Tick 100, 200, etc. - factory is NOT in any bucket (no scheduled wake)

        // Power returns at tick 500
        arrays.event_wake(fid, 500);
        let awake = arrays.drain_awake_factories(501);
        assert_eq!(awake.len(), 1);

        // Factory resumes with remaining = 70 (NOT 0!)
        // Total cycle should take 30 (before dropout) + 70 (after restore) = 100 active ticks
        // Wall clock: 0-30 (active), 30-500 (paused), 500-570 (active) = 600 total but only 100 active
        arrays.clear_awake(fid);
        arrays.schedule_wake(fid, 570); // 500 + 70 = 570
        arrays.mark_computed(fid, 500);

        // Verify the scheduled wake is correct
        assert_eq!(arrays.wake_at_tick(fid), Some(570));

        // Process tick 570 - factory completes
        let awake = arrays.drain_awake_factories(570);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn multiple_power_dropouts() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 100);

        arrays.clear_awake(fid);
        arrays.schedule_wake(fid, 100);
        arrays.set_remaining_ticks_in_cycle(fid, 100);

        // First dropout at tick 20 (20 ticks done, 80 remaining)
        arrays.event_wake(fid, 20);
        let _ = arrays.drain_awake_factories(21);
        arrays.clear_awake(fid);
        arrays.clear_scheduled_wake(fid);
        arrays.set_remaining_ticks_in_cycle(fid, 80);

        // First restore at tick 50
        arrays.event_wake(fid, 50);
        let _ = arrays.drain_awake_factories(51);
        arrays.clear_awake(fid);
        arrays.schedule_wake(fid, 130); // 50 + 80 = 130

        // Second dropout at tick 70 (20 more ticks done, 60 remaining)
        arrays.event_wake(fid, 70);
        let _ = arrays.drain_awake_factories(71);
        arrays.clear_awake(fid);
        arrays.clear_scheduled_wake(fid);
        arrays.set_remaining_ticks_in_cycle(fid, 60);

        // Stale entry at tick 130 should be filtered
        let awake = arrays.drain_awake_factories(130);
        assert!(
            awake.is_empty(),
            "Stale wake at tick 130 should be filtered"
        );

        // Second restore at tick 200
        arrays.event_wake(fid, 200);
        let _ = arrays.drain_awake_factories(201);
        arrays.clear_awake(fid);
        arrays.schedule_wake(fid, 260); // 200 + 60 = 260

        // Final completion at tick 260
        let awake = arrays.drain_awake_factories(260);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);

        // Total active time: 20 + 20 + 60 = 100 ticks (matches ticks_per_cycle)
    }

    // === Brownout Scaling Tests ===
    //
    // These tests verify that factories run slower when power satisfaction is below 100%.

    #[test]
    fn brownout_scales_factory_progress() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 100); // 100-tick cycle
        let mut wake_queue = WakeQueue::new();

        // Start mid-cycle with remaining=80
        arrays.set_remaining_ticks_in_cycle(fid, 80);
        arrays.mark_computed(fid, 0);
        arrays.wake(fid);

        // At 50% power, 20 elapsed ticks should give 10 effective ticks
        // power_received = 20 * 512 = 10240, effective = 10240 >> 10 = 10
        let power_delivered = 20 * (POWER_SCALE / 2);
        let _ = arrays.run_lazy(
            fid,
            20,
            POWER_SCALE / 2,
            power_delivered,
            &mut wake_queue,
            &[],
            &[],
            &[],
        );

        // remaining should be 80 - 10 = 70
        assert_eq!(
            arrays.remaining_ticks_in_cycle(fid),
            70,
            "At 50% power, 20 elapsed ticks should give 10 effective ticks of progress"
        );
    }

    #[test]
    fn brownout_truncation_at_low_elapsed() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 100);
        let mut wake_queue = WakeQueue::new();

        // Start mid-cycle
        arrays.set_remaining_ticks_in_cycle(fid, 80);
        arrays.mark_computed(fid, 0);
        arrays.wake(fid);

        // At 25% power (256/1024), 1 elapsed tick gives 0 effective ticks
        // power_received = 256, effective = 256 >> 10 = 0
        let power_delivered = POWER_SCALE / 4;
        let _ = arrays.run_lazy(
            fid,
            1,
            POWER_SCALE / 4,
            power_delivered,
            &mut wake_queue,
            &[],
            &[],
            &[],
        );

        // No progress made due to truncation (need 4 ticks to accumulate 1 effective)
        assert_eq!(
            arrays.remaining_ticks_in_cycle(fid),
            80,
            "At 25% power with 1 elapsed tick, no progress due to truncation"
        );
    }

    #[test]
    fn brownout_accumulates_over_elapsed_time() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 100);
        let mut wake_queue = WakeQueue::new();

        // Start mid-cycle
        arrays.set_remaining_ticks_in_cycle(fid, 80);
        arrays.mark_computed(fid, 0);
        arrays.wake(fid);

        // At 25% power (256/1024), 4 elapsed ticks gives 1 effective tick
        // power_received = 4 * 256 = 1024, effective = 1024 >> 10 = 1
        let power_delivered = 4 * (POWER_SCALE / 4);
        let _ = arrays.run_lazy(
            fid,
            4,
            POWER_SCALE / 4,
            power_delivered,
            &mut wake_queue,
            &[],
            &[],
            &[],
        );

        // 1 effective tick of progress: 80 - 1 = 79
        assert_eq!(
            arrays.remaining_ticks_in_cycle(fid),
            79,
            "At 25% power with 4 elapsed ticks, should make 1 effective tick of progress"
        );
    }

    #[test]
    fn power_fluctuation_during_sleep_uses_accumulated_power() {
        use crate::power::POWER_SCALE;

        // This test verifies the key benefit of accumulator-based power accounting:
        // A factory sleeping through a power fluctuation receives the EXACT accumulated
        // power, not just (elapsed × current_satisfaction).
        //
        // Scenario: Factory sleeps for 100 ticks total
        // - First 50 ticks: 100% power (satisfaction = 1024)
        // - Next 50 ticks: 50% power (satisfaction = 512)
        //
        // With accumulator: power_received = (50 × 1024) + (50 × 512) = 76800
        //                   effective_ticks = 76800 >> 10 = 75
        //
        // Old approach (current satisfaction only): would give 50 or 100 depending on timing

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 200); // 200-tick cycle
        let mut wake_queue = WakeQueue::new();

        // Start mid-cycle with remaining=100
        arrays.set_remaining_ticks_in_cycle(fid, 100);
        arrays.mark_computed(fid, 0);
        arrays.set_last_observed_power(fid, 0); // Start with 0 observed power
        arrays.wake(fid);

        // Simulate: 50 ticks at 100% + 50 ticks at 50%
        // Accumulated power = (50 × 1024) + (50 × 512) = 51200 + 25600 = 76800
        let power_delivered = 50 * POWER_SCALE + 50 * (POWER_SCALE / 2);
        assert_eq!(power_delivered, 76800);

        // Current satisfaction is 50% (what it is NOW, not what it was during sleep)
        let current_satisfaction = POWER_SCALE / 2;

        // Run at tick 100
        let _ = arrays.run_lazy(
            fid,
            100,
            current_satisfaction,
            power_delivered,
            &mut wake_queue,
            &[],
            &[],
            &[],
        );

        // effective_ticks = 76800 >> 10 = 75
        // remaining should be 100 - 75 = 25
        assert_eq!(
            arrays.remaining_ticks_in_cycle(fid),
            25,
            "Factory should receive 75 effective ticks (accumulated from fluctuating power), not 50 (current satisfaction only)"
        );

        // Also verify that last_observed_power was updated
        assert_eq!(
            arrays.last_observed_power(fid),
            power_delivered,
            "last_observed_power should be updated to current network power_delivered"
        );
    }

    // === Batch Classification Tests ===

    #[test]
    fn classify_no_power() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 10);

        // Set up mid-cycle state but zero power
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 99);

        let classification = arrays.classify_single(fid, 100, 0);
        assert_eq!(classification, FactoryBatchClassification::NoPower);

        // Also test brownout (satisfaction > 0 but tick_progress == 0)
        // Satisfaction of 512 (50%) >> 10 = 0, so no progress - treated as NoPower
        let brownout_classification = arrays.classify_single(fid, 100, POWER_SCALE / 2 - 1);
        assert_eq!(brownout_classification, FactoryBatchClassification::NoPower);
    }

    #[test]
    fn classify_mid_cycle_unblocked() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 10);

        // Set up mid-cycle state: remaining = 5, full power
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 99); // Last computed was tick 99, now is tick 100

        let classification = arrays.classify_single(fid, 100, POWER_SCALE);
        assert_eq!(
            classification,
            FactoryBatchClassification::MidCycleUnblocked
        );
    }

    #[test]
    fn classify_cycle_completing() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 10);

        // Set up completing state: remaining = 1, full power (tick_progress = 1)
        arrays.set_remaining_ticks_in_cycle(fid, 1);
        arrays.mark_computed(fid, 99);

        let classification = arrays.classify_single(fid, 100, POWER_SCALE);
        assert_eq!(classification, FactoryBatchClassification::CycleCompleting);

        // Also test when remaining == tick_progress
        arrays.set_remaining_ticks_in_cycle(fid, 2);
        let classification = arrays.classify_single(fid, 100, POWER_SCALE * 2);
        assert_eq!(classification, FactoryBatchClassification::CycleCompleting);
    }

    #[test]
    fn classify_cycle_starting() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 10);

        // Set up starting state: remaining = 0, has inputs
        arrays.set_remaining_ticks_in_cycle(fid, 0);
        arrays.mark_computed(fid, 99);

        // Add inputs to satisfy requirements
        arrays
            .input_connection_mut(fid, 0)
            .unwrap()
            .inc_item_count(INPUT_TYPE, 2);

        let classification = arrays.classify_single(fid, 100, POWER_SCALE);
        assert_eq!(classification, FactoryBatchClassification::CycleStarting);
    }

    #[test]
    fn classify_io_blocked_no_inputs() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 10);

        // Set up I/O blocked state: remaining = 0, no inputs
        arrays.set_remaining_ticks_in_cycle(fid, 0);
        arrays.mark_computed(fid, 99);

        let classification = arrays.classify_single(fid, 100, POWER_SCALE);
        assert_eq!(classification, FactoryBatchClassification::IOBlocked);
    }

    #[test]
    fn classify_runnable_fast_forward() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 10);

        // Set up fast-forward case: last_computed is 5 ticks ago
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 95); // Current tick is 100, so elapsed = 5 > 1

        let classification = arrays.classify_single(fid, 100, POWER_SCALE);
        assert_eq!(classification, FactoryBatchClassification::Runnable);
    }

    #[test]
    fn batch_classification_groups_correctly() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();

        // Create multiple factories in different states
        let fid0 = sample_factory(&mut arrays, 10); // Will be mid-cycle
        let fid1 = sample_factory(&mut arrays, 10); // Will be completing
        let fid2 = sample_factory(&mut arrays, 10); // Will be starting
        let fid3 = sample_factory(&mut arrays, 10); // Will be I/O blocked

        // Set up fid0: mid-cycle
        arrays.set_remaining_ticks_in_cycle(fid0, 5);
        arrays.mark_computed(fid0, 99);
        arrays.wake(fid0);

        // Set up fid1: completing
        arrays.set_remaining_ticks_in_cycle(fid1, 1);
        arrays.mark_computed(fid1, 99);
        arrays.wake(fid1);

        // Set up fid2: starting (has inputs)
        arrays.set_remaining_ticks_in_cycle(fid2, 0);
        arrays.mark_computed(fid2, 99);
        arrays.wake(fid2);
        arrays
            .input_connection_mut(fid2, 0)
            .unwrap()
            .inc_item_count(INPUT_TYPE, 2);

        // Set up fid3: I/O blocked (no inputs)
        arrays.set_remaining_ticks_in_cycle(fid3, 0);
        arrays.mark_computed(fid3, 99);
        arrays.wake(fid3);

        let factory_ids = vec![fid0, fid1, fid2, fid3];
        let result = arrays.classify_batch(&factory_ids, 100, |_| POWER_SCALE);

        assert_eq!(result.mid_cycle.len(), 1);
        assert_eq!(result.mid_cycle[0].0, fid0);

        assert_eq!(result.completing.len(), 1);
        assert_eq!(result.completing[0], fid1);

        assert_eq!(result.starting.len(), 1);
        assert_eq!(result.starting[0], fid2);

        assert_eq!(result.io_blocked.len(), 1);
        assert_eq!(result.io_blocked[0], fid3);

        assert!(result.no_power.is_empty());
        assert!(result.runnable.is_empty());
    }

    #[test]
    fn batch_classification_ignores_is_awake_flag() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 10);

        // Set up mid-cycle state but factory is asleep
        // classify_batch doesn't check is_awake - caller is responsible for pre-filtering
        // (drain_awake_factories clears is_awake before classify_batch is called)
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 99);
        arrays.clear_awake(fid);

        let factory_ids = vec![fid];
        let result = arrays.classify_batch(&factory_ids, 100, |_| POWER_SCALE);

        // Factory is classified based on state, regardless of is_awake flag
        // With remaining=5 and full power, it's mid-cycle unblocked
        assert_eq!(result.mid_cycle.len(), 1);
        assert_eq!(result.mid_cycle[0].0, fid);
        assert!(result.completing.is_empty());
        assert!(result.starting.is_empty());
        assert!(result.runnable.is_empty());
        assert!(result.io_blocked.is_empty());
        assert!(result.no_power.is_empty());
    }

    // === Batch Execution Tests ===

    #[test]
    fn run_mid_cycle_batch_decrements_remaining() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid0 = sample_factory(&mut arrays, 10);
        let fid1 = sample_factory(&mut arrays, 10);

        // Set up mid-cycle state
        arrays.set_remaining_ticks_in_cycle(fid0, 5);
        arrays.set_remaining_ticks_in_cycle(fid1, 3);
        arrays.wake(fid0);
        arrays.wake(fid1);

        let factories = vec![(fid0, POWER_SCALE), (fid1, POWER_SCALE)];
        arrays.run_mid_cycle_batch(&factories, 100);

        // Remaining should be decremented by 1 (tick_progress at 100% power)
        assert_eq!(arrays.remaining_ticks_in_cycle(fid0), 4);
        assert_eq!(arrays.remaining_ticks_in_cycle(fid1), 2);

        // Factories should be asleep now
        assert!(!arrays.is_awake(fid0));
        assert!(!arrays.is_awake(fid1));

        // Wake should be scheduled directly on the factories
        assert_eq!(arrays.wake_at_tick(fid0), Some(104));
        assert_eq!(arrays.wake_at_tick(fid1), Some(102));
    }

    #[test]
    fn run_completing_batch_emits_outputs() {
        let mut arrays = FactoryArrays::new();
        let mut pool = ConnectionBufferArrays::new();
        let fid = sample_factory(&mut arrays, 10);

        // Allocate output buffer in pool and set on factory
        let output_buffer_id = pool.allocate_output(20, 1, None);
        arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

        // Set up completing state
        arrays.set_remaining_ticks_in_cycle(fid, 1);
        arrays.wake(fid);

        let produced = arrays.run_completing_batch(&[fid], 100, &mut pool);

        // Should have produced output
        assert_eq!(produced.len(), 1);
        assert_eq!(produced[0], fid);

        // Remaining should be 0
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);

        // Output buffer in pool should have products
        let output_buffer = pool.get(output_buffer_id).unwrap().as_output().unwrap();
        assert_eq!(output_buffer.buffered_item_count(), 3);

        // Factory should be asleep with wake scheduled
        assert!(!arrays.is_awake(fid));
        assert_eq!(arrays.wake_at_tick(fid), Some(101));
    }

    #[test]
    fn run_starting_batch_consumes_inputs() {
        let mut arrays = FactoryArrays::new();
        let mut pool = ConnectionBufferArrays::new();
        let fid = sample_factory(&mut arrays, 5); // 5-tick cycle

        // Allocate input and output buffers in pool
        let input_buffer_id = pool.allocate_input(20, Some(vec![INPUT_TYPE]));
        let output_buffer_id = pool.allocate_output(20, 1, None);
        arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
        arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

        // Set up starting state
        arrays.set_remaining_ticks_in_cycle(fid, 0);
        arrays.wake(fid);
        // Add inputs to pool buffer
        pool.get_mut(input_buffer_id)
            .unwrap()
            .as_input_mut()
            .unwrap()
            .inc_item_count(INPUT_TYPE, 2);

        let result = arrays.run_starting_batch(&[fid], 100, &mut pool);

        // Should have started
        assert_eq!(result.started.len(), 1);
        assert_eq!(result.started[0], fid);
        assert!(result.produced_immediate.is_empty()); // 5-tick cycle, not immediate

        // Input buffer in pool should be empty
        let input_buffer = pool.get(input_buffer_id).unwrap().as_input().unwrap();
        assert_eq!(input_buffer.buffered_item_count(), 0);

        // Remaining should be cycle_wait_ticks = 4
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 4);

        // Factory should be asleep with wake scheduled for completion
        assert!(!arrays.is_awake(fid));
        assert_eq!(arrays.wake_at_tick(fid), Some(104));
    }

    #[test]
    fn run_starting_batch_one_tick_cycle_produces_immediately() {
        let mut arrays = FactoryArrays::new();
        let mut pool = ConnectionBufferArrays::new();
        let fid = sample_factory(&mut arrays, 1); // 1-tick cycle

        // Allocate input and output buffers in pool
        let input_buffer_id = pool.allocate_input(20, Some(vec![INPUT_TYPE]));
        let output_buffer_id = pool.allocate_output(20, 1, None);
        arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
        arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

        // Set up starting state
        arrays.set_remaining_ticks_in_cycle(fid, 0);
        arrays.wake(fid);
        // Add inputs to pool buffer
        pool.get_mut(input_buffer_id)
            .unwrap()
            .as_input_mut()
            .unwrap()
            .inc_item_count(INPUT_TYPE, 2);

        let result = arrays.run_starting_batch(&[fid], 100, &mut pool);

        // Should have started AND produced immediately
        assert_eq!(result.started.len(), 1);
        assert_eq!(result.produced_immediate.len(), 1);
        assert_eq!(result.produced_immediate[0], fid);

        // Remaining should be 0 (1-tick cycle completes immediately)
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);

        // Output buffer in pool should have products
        let output_buffer = pool.get(output_buffer_id).unwrap().as_output().unwrap();
        assert_eq!(output_buffer.buffered_item_count(), 3);

        // Factory should be asleep with wake scheduled for next cycle attempt
        assert!(!arrays.is_awake(fid));
        assert_eq!(arrays.wake_at_tick(fid), Some(101));
    }

    #[test]
    fn run_starting_batch_skips_if_cannot_start() {
        let mut arrays = FactoryArrays::new();
        let mut pool = ConnectionBufferArrays::new();
        let fid = sample_factory(&mut arrays, 5);

        // Allocate input and output buffers in pool (but don't add inputs)
        let input_buffer_id = pool.allocate_input(20, Some(vec![INPUT_TYPE]));
        let output_buffer_id = pool.allocate_output(20, 1, None);
        arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
        arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

        // Set up starting state but without inputs
        arrays.set_remaining_ticks_in_cycle(fid, 0);
        arrays.wake(fid);
        // No inputs added to pool buffer!

        let result = arrays.run_starting_batch(&[fid], 100, &mut pool);

        // Should NOT have started (no inputs)
        assert!(result.started.is_empty());
        assert!(result.produced_immediate.is_empty());

        // Remaining should still be 0
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);

        // Factory should be asleep (cleared because it couldn't start)
        assert!(!arrays.is_awake(fid));
    }

    #[test]
    fn clear_awake_batch_clears_all() {
        let mut arrays = FactoryArrays::new();
        let fid0 = sample_factory(&mut arrays, 10);
        let fid1 = sample_factory(&mut arrays, 10);

        // Set up awake with scheduled wakes
        arrays.wake(fid0);
        arrays.wake(fid1);
        arrays.schedule_wake(fid0, 100);
        arrays.schedule_wake(fid1, 100);

        arrays.clear_awake_batch(&[fid0, fid1]);

        assert!(!arrays.is_awake(fid0));
        assert!(!arrays.is_awake(fid1));
        assert_eq!(arrays.wake_at_tick(fid0), None);
        assert_eq!(arrays.wake_at_tick(fid1), None);
    }

    // === Slice Accessor Tests ===

    #[test]
    fn slice_accessors_return_correct_data() {
        let mut arrays = FactoryArrays::new();
        let _fid0 = sample_factory(&mut arrays, 10);
        let _fid1 = sample_factory(&mut arrays, 20);

        assert_eq!(arrays.remaining_ticks_slice().len(), 2);
        assert_eq!(arrays.is_awake_slice().len(), 2);
        assert_eq!(arrays.wake_at_tick_slice().len(), 2);
        assert_eq!(arrays.last_computed_tick_slice().len(), 2);

        // Verify mutable access works
        arrays.remaining_ticks_slice_mut()[0] = 42;
        assert_eq!(arrays.remaining_ticks_in_cycle(FactoryId::new(0, 0)), 42);

        arrays.is_awake_slice_mut()[1] = false;
        assert!(!arrays.is_awake(FactoryId::new(1, 0)));
    }
}
