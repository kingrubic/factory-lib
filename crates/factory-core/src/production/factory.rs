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
//! Factory power behavior is determined by `PowerRole`:
//!
//! - **`PowerRole::None`**: Power-independent, runs at full speed always
//! - **`PowerRole::producer(watts)`**: Generates power, runs at full speed always
//! - **`PowerRole::consumer(watts)`**: Requires power from a network
//!   - With `network_id = Some(id)`: Runs at speed determined by network satisfaction
//!   - With `network_id = None`: NoPower status, factory is idle (no progress)
//!
//! Consumer factories:
//! - Must have a `network_id` to receive power (attach via `World::attach_to_power_node`)
//! - Production speed scales with network satisfaction ratio (0.0 to 1.0)
//! - At 50% satisfaction, a 100-tick cycle takes 200 ticks
//! - At 0% satisfaction (no generators), factory makes no progress
//! - Factories don't buffer power locally - they use network ratios directly
//!
//! ## Input/Output Connections
//!
//! Factories connect to the logistics system via buffered connections:
//!
//! - **InputItemBuffer**: Batching buffer receiving items from belts/routers
//! - **OutputItemBuffer**: Batching buffer sending items to belts/routers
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
//!     power_node_id: None,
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
//!     power_node_id: None,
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
//! use factory_core::logistics::{ConnectionBufferArrays, InputItemBuffer};
//! use factory_types::{BeltId, ItemType};
//!
//! let mut factory_arrays = FactoryArrays::new();
//! let mut buffers = ConnectionBufferArrays::new();
//! // ... create factory with factory_id ...
//!
//! // Allocate an input buffer
//! let input_buf_id = buffers.allocate_input_item(10, Some(vec![1]));
//! factory_arrays.set_input_buffer_ids(factory_id, vec![input_buf_id]);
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
//! - `InputItemBuffer` / `OutputItemBuffer`: Connection buffer types
//! - `PowerNetworkId`: Power network identification
//! - `WakeQueue`: Wake event dispatch system
//! - Integration tests in `factory-core/tests/production_tests.rs`

use crate::logistics::{ConnectionBufferArrays, ConnectionBufferId};
use crate::power::{POWER_SCALE, POWER_SHIFT, PowerNetwork};
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::{TombstonedArrays, WakeableArrays};
use factory_types::{
    FactoryId, ItemBatch, ItemType, PowerNetworkId, PowerNodeId, PowerRole, TICK_NEVER, Ticks,
};

/// A factory's production recipe - what it consumes and produces per cycle.
///
/// This is separated from `FactoryConfig` to allow factories to exist without
/// a recipe (idle state). Empty recipes (no inputs, no outputs) are distinct
/// from "no recipe" - empty recipes allow factories to run freely.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Recipe {
    /// Items consumed per production cycle.
    pub input_requirements: Vec<ItemBatch>,
    /// Items produced per production cycle.
    pub output_products: Vec<ItemBatch>,
}

impl Recipe {
    /// Creates a new recipe with the given inputs and outputs.
    pub fn new(input_requirements: Vec<ItemBatch>, output_products: Vec<ItemBatch>) -> Self {
        Self {
            input_requirements,
            output_products,
        }
    }

    /// Returns true if this is an "empty" recipe (no inputs, no outputs).
    /// Empty recipes allow factories to run freely without consuming or producing.
    pub fn is_empty(&self) -> bool {
        self.input_requirements.is_empty() && self.output_products.is_empty()
    }
}

/// Immutable configuration data for a factory.
/// Separated from hot execution state for cache efficiency in SoA layouts.
#[derive(Debug, Clone, PartialEq)]
pub struct FactoryConfig {
    /// The production recipe. `None` means factory is idle (no recipe set).
    /// This is distinct from an empty recipe, which allows the factory to run.
    pub recipe: Option<Recipe>,
    /// How this factory interacts with the power network.
    ///
    /// - `PowerRole::None`: Unpowered, runs at full speed
    /// - `PowerRole::Consumer { watts }`: Consumes power, scales with satisfaction
    /// - `PowerRole::Producer { watts }`: Produces power while mid-cycle
    ///
    /// The power role is preserved even when the factory has no recipe.
    pub power_role: PowerRole,
    /// Power node this factory attaches to.
    /// When the segment is added to the World, the factory is automatically
    /// attached to this power node.
    pub power_node_id: Option<PowerNodeId>,
    /// Power network this factory belongs to.
    /// This is an internal field set by the World when the factory is attached
    /// to a power node. Used for runtime satisfaction lookup.
    pub network_id: Option<PowerNetworkId>,
}

impl FactoryConfig {
    /// Creates a new factory config with a recipe.
    ///
    /// This is a convenience constructor for creating configs with recipes.
    /// For factories without recipes, construct the struct directly with `recipe: None`.
    pub fn with_recipe(
        input_requirements: Vec<ItemBatch>,
        output_products: Vec<ItemBatch>,
    ) -> Self {
        Self {
            recipe: Some(Recipe::new(input_requirements, output_products)),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
        }
    }

    /// Creates a factory config with a recipe and power settings.
    pub fn with_recipe_and_power(
        input_requirements: Vec<ItemBatch>,
        output_products: Vec<ItemBatch>,
        power_role: PowerRole,
        network_id: Option<PowerNetworkId>,
    ) -> Self {
        Self {
            recipe: Some(Recipe::new(input_requirements, output_products)),
            power_role,
            power_node_id: None,
            network_id,
        }
    }

    /// Returns true if this factory has no recipe configured.
    /// A factory without a recipe is completely idle and will not execute.
    pub fn is_no_recipe(&self) -> bool {
        self.recipe.is_none()
    }

    /// Returns the input requirements.
    ///
    /// # Panics
    /// Panics if factory has no recipe. Check `is_no_recipe()` first.
    pub fn input_requirements(&self) -> &[ItemBatch] {
        &self
            .recipe
            .as_ref()
            .expect("input_requirements() called on factory without recipe")
            .input_requirements
    }

    /// Returns the output products.
    ///
    /// # Panics
    /// Panics if factory has no recipe. Check `is_no_recipe()` first.
    pub fn output_products(&self) -> &[ItemBatch] {
        &self
            .recipe
            .as_ref()
            .expect("output_products() called on factory without recipe")
            .output_products
    }
}

/// Result of fast-forwarding mid-cycle factories.
#[derive(Debug, Default)]
pub struct FastForwardResult {
    /// Number of factories processed.
    pub processed: usize,
    /// Factories that completed (remaining became 0) and need immediate output emission.
    /// Mid-cycle factories are not tracked - classification handles them naturally.
    pub completed: Vec<FactoryId>,
}

// ============================================================================
// Recipe Change Types
// ============================================================================

/// Result of changing a factory's recipe (FactoryArrays level).
///
/// Contains displaced items and buffer changes for the caller to handle.
///
/// Factories own internal buffers based on recipe requirements:
/// - Recipe expansion allocates new buffers (returned in `new_*` fields)
/// - Recipe contraction removes excess buffers (returned in `removed_*` fields)
/// - Same slot count updates filters and may displace items
#[derive(Debug, Clone, Default)]
pub struct RecipeChangeResult {
    /// Items displaced from input buffers (incompatible with new recipe).
    pub displaced_inputs: Vec<DisplacedStack>,
    /// Items displaced from output buffers (incompatible with new recipe).
    pub displaced_outputs: Vec<DisplacedStack>,
    /// Buffer IDs that were removed (recipe contracted, fewer slots needed).
    /// Caller should disconnect any belts connected to these.
    pub removed_inputs: Vec<ConnectionBufferId>,
    pub removed_outputs: Vec<ConnectionBufferId>,
    /// New buffer IDs allocated for recipe expansion.
    /// Caller may optionally connect belts to these.
    pub new_input_buffers: Vec<ConnectionBufferId>,
    pub new_output_buffers: Vec<ConnectionBufferId>,
}

/// A stack of items displaced from a buffer during recipe change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DisplacedStack {
    /// The type of items that were displaced.
    pub item_type: ItemType,
    /// The number of items displaced.
    pub count: u32,
    /// The buffer ID this came from.
    pub buffer_id: ConnectionBufferId,
}

/// Result of setting a recipe on a factory that previously had no recipe.
#[derive(Debug, Clone, Default)]
pub struct SetRecipeResult {
    /// Input buffer IDs allocated for the new recipe.
    pub input_buffers: Vec<ConnectionBufferId>,
    /// Output buffer IDs allocated for the new recipe.
    pub output_buffers: Vec<ConnectionBufferId>,
}

/// Error returned when changing a factory's recipe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecipeChangeError {
    /// The factory ID is invalid (wrong generation or out of range).
    InvalidFactory,
    /// Tried to set a recipe on a factory that already has one.
    /// Use `change_recipe()` instead.
    AlreadyHasRecipe,
    /// Tried to clear/change a recipe on a factory that has no recipe.
    /// Use `set_recipe()` instead.
    NoRecipeToChange,
}

impl std::fmt::Display for RecipeChangeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidFactory => write!(f, "invalid factory ID"),
            Self::AlreadyHasRecipe => {
                write!(f, "factory already has a recipe, use change_recipe()")
            }
            Self::NoRecipeToChange => {
                write!(f, "factory has no recipe to change, use set_recipe()")
            }
        }
    }
}

impl std::error::Error for RecipeChangeError {}

/// Parameters for creating new buffers when a recipe needs more slots.
#[derive(Debug, Clone, Copy)]
pub struct BufferParams {
    /// Maximum item count for input buffers.
    pub item_limit: u16,
    /// Output stack size for output buffers.
    pub output_stack_size: u16,
}

impl Default for BufferParams {
    fn default() -> Self {
        Self {
            item_limit: 20,
            output_stack_size: 1,
        }
    }
}

/// Configuration for buffer allocation when creating a factory.
///
/// Factories own their internal buffers based on recipe requirements.
/// Belts connect to these existing buffers rather than creating new ones.
#[derive(Debug, Clone, Copy)]
pub struct FactoryBufferConfig {
    /// Maximum item count for each input buffer.
    pub input_capacity: u16,
    /// Maximum item count for each output buffer.
    pub output_capacity: u16,
    /// Stack size for output buffers (items emitted per cycle).
    pub output_stack_size: u16,
}

impl Default for FactoryBufferConfig {
    fn default() -> Self {
        Self {
            input_capacity: 100,
            output_capacity: 100,
            output_stack_size: 10,
        }
    }
}

impl FactoryBufferConfig {
    /// Creates buffer config with the given capacities.
    pub fn new(input_capacity: u16, output_capacity: u16, output_stack_size: u16) -> Self {
        Self {
            input_capacity,
            output_capacity,
            output_stack_size,
        }
    }
}

// ============================================================================
// Factory State (for rendering)
// ============================================================================

/// Combined factory state for rendering and UI display.
///
/// This struct provides a snapshot of factory execution state, useful for
/// game engines to display progress bars, status indicators, etc.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FactoryState {
    /// Ticks remaining until current production cycle completes.
    pub remaining_ticks: Ticks,
    /// Total ticks for one complete production cycle.
    pub ticks_per_cycle: Ticks,
    /// Whether this factory is currently mid-cycle and participating in power network.
    /// For producers: contributing to network capacity. For consumers: drawing from network.
    pub is_online: bool,
}

impl FactoryState {
    /// Returns the production progress as a ratio in [0.0, 1.0].
    ///
    /// - `0.0` = cycle just started (or idle)
    /// - `1.0` = cycle complete (ready to emit output)
    #[inline]
    pub fn progress(&self) -> f32 {
        if self.ticks_per_cycle == 0 {
            return 0.0;
        }
        if self.remaining_ticks == 0 {
            return 1.0;
        }
        1.0 - (self.remaining_ticks as f32 / self.ticks_per_cycle as f32)
    }

    /// Returns true if the factory is mid-cycle (actively producing).
    #[inline]
    pub fn is_producing(&self) -> bool {
        self.remaining_ticks > 0 && self.remaining_ticks < self.ticks_per_cycle
    }
}

/// Observed factory state at a specific tick, suitable for rendering.
///
/// Unlike [`FactoryState`], this struct includes the factory ID for correlation
/// and represents state at the current tick after execution.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ObservedFactoryState {
    /// Factory ID for correlation with rendering entities.
    pub factory_id: FactoryId,
    /// Remaining ticks until current production cycle completes.
    pub remaining_ticks: Ticks,
    /// Total ticks for one complete production cycle.
    pub ticks_per_cycle: Ticks,
    /// Production progress as a ratio in [0.0, 1.0].
    pub progress: f32,
    /// Whether this factory is currently mid-cycle and participating in power network.
    /// For producers: contributing to network capacity. For consumers: drawing from network.
    pub is_online: bool,
    /// Power satisfaction ratio (0-1024 scale, where 1024 = 100%).
    /// For unpowered factories, this is always 1024.
    pub power_satisfaction: u64,
}

/// Aggregated buffer state for a factory.
///
/// Provides a snapshot of input/output buffer contents, useful for:
/// - UI display of factory I/O status
/// - Debugging stalled factories
/// - Game engine overlays showing buffer fill levels
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FactoryBufferState {
    /// Total items currently in all input buffers.
    pub input_items: u32,
    /// Total capacity across all input buffers.
    pub input_capacity: u32,
    /// Total items currently in all output buffers.
    pub output_items: u32,
    /// Total capacity across all output buffers.
    pub output_capacity: u32,
}

impl FactoryBufferState {
    /// Returns true if all input buffers are empty.
    #[inline]
    pub fn inputs_empty(&self) -> bool {
        self.input_items == 0
    }

    /// Returns true if all output buffers are at capacity.
    #[inline]
    pub fn outputs_full(&self) -> bool {
        self.output_capacity > 0 && self.output_items >= self.output_capacity
    }

    /// Returns input fill ratio (0.0 to 1.0).
    #[inline]
    pub fn input_fill_ratio(&self) -> f32 {
        if self.input_capacity == 0 {
            0.0
        } else {
            self.input_items as f32 / self.input_capacity as f32
        }
    }

    /// Returns output fill ratio (0.0 to 1.0).
    #[inline]
    pub fn output_fill_ratio(&self) -> f32 {
        if self.output_capacity == 0 {
            0.0
        } else {
            self.output_items as f32 / self.output_capacity as f32
        }
    }
}

/// Current status of a factory.
///
/// Used for diagnostics and UI display to show what a factory is doing.
/// When multiple conditions apply, this represents the primary one in priority order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactoryStatus {
    /// Factory has no recipe configured - completely idle.
    /// A factory without a recipe will never execute until a recipe is set.
    NoRecipe,
    /// Factory has no power (network satisfaction is 0).
    NoPower,
    /// Factory is waiting for inputs (input buffers empty or missing required items).
    WaitingForInputs,
    /// Factory is waiting for output space (output buffers full).
    OutputsFull,
    /// Factory is mid-cycle (actively producing).
    InCycle,
    /// Factory is idle and ready to start a new cycle.
    Ready,
}

/// SoA layout for factory hot-path execution data.
/// Indexed by FactoryId (dense indices within segment).
#[derive(Debug, Default, PartialEq)]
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
    /// Scheduled wake tick - component runs when wake_at_tick <= current_tick.
    /// Uses TICK_NEVER (u64::MAX) to indicate no wake is scheduled.
    wake_at_tick: Vec<Ticks>,
    /// Remaining ticks until cycle completes (fast-forward capable)
    remaining_ticks_in_cycle: Vec<Ticks>,
    /// Last computed tick - for lazy fast-forward
    last_computed_tick: Vec<Ticks>,

    // === WARM PATH (cycle start/complete) ===
    /// Full ticks_per_cycle value for each factory.
    /// At cycle start, we use `ticks_per_cycle - 1` for remaining (accounting for
    /// the fact that emit and start happen on separate ticks normally).
    ticks_per_cycle_stored: Vec<Ticks>,
    /// Buffer IDs for input connections (into the shared ConnectionBufferArrays).
    /// Used for optimized endpoint resolution and future parallel execution.
    input_buffer_ids: Vec<Vec<ConnectionBufferId>>,
    /// Buffer IDs for output connections (into the shared ConnectionBufferArrays).
    output_buffer_ids: Vec<Vec<ConnectionBufferId>>,

    // === COLD PATH (construction, rarely accessed) ===
    /// Factory configurations (input requirements, output production, energy config)
    configs: Vec<FactoryConfig>,

    // === POWER ACCOUNTING ===
    /// Power delivered by network when factory was last computed.
    /// Used to compute exact power received during sleep via subtraction.
    last_observed_power: Vec<u64>,

    // === POWER PARTICIPATION TRACKING ===
    /// Whether factory is currently mid-cycle and participating in power network.
    /// For producers: contributes to network capacity when online.
    /// For consumers: contributes to network consumption when online.
    /// Idle factories (waiting for inputs/outputs) don't participate in power.
    is_online: Vec<bool>,

    // === OPTIMIZATION CACHES ===
    /// Reusable cache for grouping factories by network during fast-forward.
    /// Cleared and reused each tick to avoid repeated allocations.
    network_groups_cache: std::collections::HashMap<usize, Vec<usize>>,
}

impl FactoryArrays {
    /// Creates a new empty factory arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of factories tracked.
    pub fn len(&self) -> usize {
        self.wake_at_tick.len()
    }

    /// Returns true if there are no factories.
    pub fn is_empty(&self) -> bool {
        self.wake_at_tick.is_empty()
    }

    /// Adds a factory's execution state to the arrays.
    /// Returns the FactoryId for the new entry.
    ///
    /// If there are tombstoned slots available, one will be reused with an
    /// incremented generation. Otherwise, a new slot is appended.
    ///
    /// After creation, set buffer IDs via `set_input_buffer_ids` and
    /// `set_output_buffer_ids` to enable buffer-based execution.
    ///
    /// # Panics
    /// Panics if `ticks_per_cycle` is 0.
    fn add(&mut self, config: FactoryConfig, ticks_per_cycle: Ticks) -> FactoryId {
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
            self.wake_at_tick[idx] = 1; // Schedule for tick 1
            self.remaining_ticks_in_cycle[idx] = 0;
            self.last_computed_tick[idx] = 0;
            self.ticks_per_cycle_stored[idx] = ticks_per_cycle;
            self.input_buffer_ids[idx] = Vec::new();
            self.output_buffer_ids[idx] = Vec::new();
            self.configs[idx] = config;
            self.last_observed_power[idx] = 0;
            self.is_online[idx] = false;
            self.dead_count -= 1;
            FactoryId::new(reuse_idx, generation)
        } else {
            // Append new slot
            let idx = self.wake_at_tick.len();
            let id = FactoryId::new(idx as u32, 0);

            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.wake_at_tick.push(1); // Schedule for tick 1
            self.remaining_ticks_in_cycle.push(0);
            self.last_computed_tick.push(0);
            self.ticks_per_cycle_stored.push(ticks_per_cycle);
            self.input_buffer_ids.push(Vec::new());
            self.output_buffer_ids.push(Vec::new());
            self.configs.push(config);
            self.last_observed_power.push(0);
            self.is_online.push(false);
            id
        }
    }

    /// Adds a factory with initial runtime state (for deserialization).
    ///
    /// Note: This always appends (no slot reuse) since it's used for
    /// restoring serialized state where indices must be preserved.
    ///
    /// After creation, set buffer IDs via `set_input_buffer_ids` and
    /// `set_output_buffer_ids` to enable buffer-based execution.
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
        remaining_ticks_in_cycle: Ticks,
        wake_at_tick: Ticks,
        last_computed_tick: Ticks,
        is_online: bool,
    ) -> FactoryId {
        assert!(
            ticks_per_cycle >= 1,
            "ticks_per_cycle must be >= 1, got {ticks_per_cycle}"
        );
        let idx = self.wake_at_tick.len();
        let id = FactoryId::new(idx as u32, 0);
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.wake_at_tick.push(wake_at_tick);
        self.remaining_ticks_in_cycle.push(remaining_ticks_in_cycle);
        self.last_computed_tick.push(last_computed_tick);
        self.ticks_per_cycle_stored.push(ticks_per_cycle);
        self.input_buffer_ids.push(Vec::new());
        self.output_buffer_ids.push(Vec::new());
        self.configs.push(config);
        self.last_observed_power.push(0);
        self.is_online.push(is_online);
        id
    }

    // === Tombstone Methods ===
    // Note: is_valid(), dead_count(), alive_count() provided by TombstonedArrays trait
    // Note: wake(), clear_scheduled_wake(), get_wake_at_tick() provided by WakeableArrays trait

    /// Removes a factory, marking it as a tombstone.
    ///
    /// Returns `true` if the factory was removed, `false` if the ID was invalid.
    /// The slot will be reused by future `add()` calls.
    ///
    /// This method also clears the wake schedule, unlike the generic `mark_removed()`.
    pub fn remove(&mut self, id: FactoryId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        self.is_alive.clear_bit(idx);
        self.wake_at_tick[idx] = TICK_NEVER;
        self.dead_count += 1;
        self.free_list.push(id.index);
        true
    }

    /// Returns the remaining ticks in cycle for a factory.
    #[inline]
    pub fn remaining_ticks_in_cycle(&self, id: FactoryId) -> Ticks {
        self.remaining_ticks_in_cycle[id.idx()]
    }

    /// Sets the remaining ticks in cycle for a factory.
    #[inline]
    pub(crate) fn set_remaining_ticks_in_cycle(&mut self, id: FactoryId, ticks: Ticks) {
        self.remaining_ticks_in_cycle[id.idx()] = ticks;
    }

    /// Returns the last computed tick for a factory.
    #[inline]
    pub(crate) fn last_computed_tick(&self, id: FactoryId) -> Ticks {
        self.last_computed_tick[id.idx()]
    }

    /// Marks a factory as computed at the given tick.
    #[inline]
    pub(crate) fn mark_computed(&mut self, id: FactoryId, tick: Ticks) {
        self.last_computed_tick[id.idx()] = tick;
    }

    /// Returns the last observed power for a factory.
    ///
    /// This is the network's cumulative power_delivered when the factory was
    /// last computed. Used to calculate exact power received during sleep.
    #[inline]
    pub(crate) fn last_observed_power(&self, id: FactoryId) -> u64 {
        self.last_observed_power[id.idx()]
    }

    /// Updates the last observed power for a factory.
    ///
    /// Call this after factory execution with the network's current power_delivered.
    #[inline]
    pub(crate) fn set_last_observed_power(&mut self, id: FactoryId, power: u64) {
        self.last_observed_power[id.idx()] = power;
    }

    /// Returns whether a power-generating factory is currently online.
    ///
    /// For non-power-generating factories, this always returns false.
    #[inline]
    pub(crate) fn is_online(&self, id: FactoryId) -> bool {
        self.is_online[id.idx()]
    }

    /// Sets whether a power-generating factory is currently online.
    ///
    /// Used by the batched execution path to track power generator state.
    #[inline]
    pub(crate) fn set_online(&mut self, id: FactoryId, online: bool) {
        self.is_online[id.idx()] = online;
    }

    /// Calculate expected ticks to completion based on remaining work and power satisfaction.
    ///
    /// At full power (>= POWER_SCALE), returns remaining unchanged.
    /// At partial power, scales: `remaining * POWER_SCALE / satisfaction` (ceiled).
    /// At zero power, returns `None` - caller decides behavior.
    #[inline]
    fn calculate_expected_ticks(remaining: Ticks, satisfaction: u64) -> Option<Ticks> {
        if satisfaction >= POWER_SCALE {
            Some(remaining)
        } else if satisfaction > 0 {
            Some((remaining * POWER_SCALE).div_ceil(satisfaction))
        } else {
            None // Zero power - caller decides
        }
    }

    /// Returns the ticks per cycle for a factory (user-facing value).
    #[inline]
    pub fn ticks_per_cycle(&self, id: FactoryId) -> Ticks {
        self.ticks_per_cycle_stored[id.idx()]
    }

    /// Returns the configuration for a factory.
    pub fn config(&self, id: FactoryId) -> Option<&FactoryConfig> {
        self.configs.get(id.idx())
    }

    /// Updates the power network assignment for all factories currently on the old network.
    /// Used when power networks merge or split.
    pub fn remap_power_network(
        &mut self,
        old_network: PowerNetworkId,
        new_network: PowerNetworkId,
    ) {
        for config in &mut self.configs {
            if config.network_id == Some(old_network) {
                config.network_id = Some(new_network);
            }
        }
    }

    /// Sets the power network for a specific factory.
    /// Used when attaching/detaching factories from power nodes.
    ///
    /// Resets `last_observed_power` to 0 when the network changes to prevent
    /// stale power data from affecting fast-forward calculations. This is important
    /// because `last_observed_power` tracks cumulative power delivery from a specific
    /// network, and that value is meaningless after switching networks.
    pub fn set_factory_network(&mut self, id: FactoryId, network: Option<PowerNetworkId>) {
        if let Some(config) = self.configs.get_mut(id.idx()) {
            let old_network = config.network_id;
            config.network_id = network;

            // Reset last_observed_power when network changes to avoid crediting
            // stale power from the old network during fast-forward
            if old_network != network {
                self.set_last_observed_power(id, 0);
            }
        }
    }

    // === State Accessors (for rendering) ===

    /// Returns a combined view of factory state for rendering.
    ///
    /// Returns `None` if the factory ID is invalid (tombstoned or out of bounds).
    pub fn state(&self, id: FactoryId) -> Option<FactoryState> {
        if !self.is_valid(id) {
            return None;
        }
        Some(FactoryState {
            remaining_ticks: self.remaining_ticks_in_cycle(id),
            ticks_per_cycle: self.ticks_per_cycle(id),
            is_online: self.is_online(id),
        })
    }

    /// Returns the production progress for a factory as a ratio in [0.0, 1.0].
    ///
    /// - `0.0` = cycle just started (or idle)
    /// - `1.0` = cycle complete (ready to emit output)
    /// - `None` = factory ID is invalid
    ///
    /// Useful for rendering progress bars or animations.
    pub fn progress(&self, id: FactoryId) -> Option<f32> {
        self.state(id).map(|s| s.progress())
    }

    /// Returns an iterator over all alive (non-tombstoned) factory IDs.
    ///
    /// Use this for rendering or querying all active factories in a segment.
    pub fn alive_factories(&self) -> impl Iterator<Item = FactoryId> + '_ {
        (0..self.generations.len()).filter_map(|i| {
            let generation = self.generations[i];
            let id = FactoryId::new(i as u32, generation);
            if self.is_alive.get(i) { Some(id) } else { None }
        })
    }

    // === Observation API (for rendering) ===

    /// Observe factory state for rendering.
    ///
    /// Returns the factory's current state (remaining_ticks, progress, power satisfaction).
    /// Since factories are woken by power updates, the state is already current after
    /// `segment.run()` - no additional fast-forward is needed.
    ///
    /// # Arguments
    /// * `id` - Factory to observe
    /// * `network_satisfactions` - Power satisfaction ratios indexed by network ID (0-1024 scale)
    ///
    /// # Returns
    /// `None` if the factory ID is invalid, otherwise the observed state.
    ///
    /// # Use Case
    /// Call this for factories visible to the camera to get progress for rendering.
    pub fn observe_at(
        &self,
        id: FactoryId,
        network_satisfactions: &[u64],
    ) -> Option<ObservedFactoryState> {
        if !self.is_valid(id) {
            return None;
        }

        let remaining = self.remaining_ticks_in_cycle(id);
        let ticks_per_cycle = self.ticks_per_cycle(id);

        // Compute progress
        let progress = if ticks_per_cycle == 0 {
            0.0
        } else if remaining == 0 {
            1.0
        } else {
            1.0 - (remaining as f32 / ticks_per_cycle as f32)
        };

        // Get power satisfaction based on PowerRole:
        // - Consumer with network_id -> lookup satisfaction
        // - Consumer without network_id -> 0 (NoPower)
        // - Not a consumer (None or Producer) -> 1024 (100%)
        let power_satisfaction = if let Some(config) = self.config(id)
            && config.power_role.is_consumer()
        {
            if let Some(network_id) = config.network_id {
                network_satisfactions
                    .get(network_id.0)
                    .copied()
                    .unwrap_or(0)
            } else {
                0 // Consumer with no network = NoPower
            }
        } else {
            1024 // Not a consumer = 100% satisfied
        };

        Some(ObservedFactoryState {
            factory_id: id,
            remaining_ticks: remaining,
            ticks_per_cycle,
            progress,
            is_online: self.is_online(id),
            power_satisfaction,
        })
    }

    /// Batch observe multiple factories.
    ///
    /// More efficient than calling `observe_at` in a loop due to reduced function
    /// call overhead. Invalid factory IDs are silently skipped.
    ///
    /// # Arguments
    /// * `ids` - Factory IDs to observe
    /// * `network_satisfactions` - Power satisfaction ratios indexed by network ID (0-1024 scale)
    ///
    /// # Returns
    /// Vector of observed states for valid factories (may be shorter than input).
    pub fn observe_batch(
        &self,
        ids: &[FactoryId],
        network_satisfactions: &[u64],
    ) -> Vec<ObservedFactoryState> {
        ids.iter()
            .filter_map(|&id| self.observe_at(id, network_satisfactions))
            .collect()
    }

    // === Buffer ID Accessors (for ConnectionBufferArrays) ===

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
    /// Used by SegmentBuilder after allocating buffers in the buffer arrays.
    pub fn set_input_buffer_ids(&mut self, id: FactoryId, ids: Vec<ConnectionBufferId>) {
        self.input_buffer_ids[id.idx()] = ids;
    }

    /// Sets the output buffer IDs for a factory.
    /// Used by SegmentBuilder after allocating buffers in the buffer arrays.
    pub fn set_output_buffer_ids(&mut self, id: FactoryId, ids: Vec<ConnectionBufferId>) {
        self.output_buffer_ids[id.idx()] = ids;
    }

    /// Adds an input buffer ID to a factory's list.
    pub fn add_input_buffer_id(&mut self, id: FactoryId, buffer_id: ConnectionBufferId) {
        self.input_buffer_ids[id.idx()].push(buffer_id);
    }

    /// Adds an output buffer ID to a factory's list.
    pub fn add_output_buffer_id(&mut self, id: FactoryId, buffer_id: ConnectionBufferId) {
        self.output_buffer_ids[id.idx()].push(buffer_id);
    }

    // Note: drain_due_factories() is now provided by WakeableArrays::drain_due()

    /// Lazy execution: runs the factory only if it has work to do.
    /// Returns true if the factory did meaningful work this tick (produced output).
    ///
    /// Uses `ConnectionBufferArrays` for I/O operations. All factories must have
    /// their buffer IDs populated (via SegmentBuilder, mutations, or manual setup).
    ///
    /// Note: This function handles internal factory state only. The caller (Segment)
    /// is responsible for waking downstream components when output is produced.
    #[allow(clippy::too_many_arguments)]
    pub fn run_lazy(
        &mut self,
        id: FactoryId,
        current_tick: Ticks,
        satisfaction: u64,
        network_power_delivered: u64,
        networks: &[&PowerNetwork],
        buffers: &mut ConnectionBufferArrays,
    ) -> bool {
        debug_assert!(
            !self.input_buffer_ids(id).is_empty() || !self.output_buffer_ids(id).is_empty(),
            "Factory {id:?} has no buffer IDs. \
             Use SegmentBuilder or set buffer IDs manually."
        );

        // Get state from SoA - component should already be scheduled via drain_due_factories
        let mut remaining = self.remaining_ticks_in_cycle(id);

        // Fast-forward remaining_ticks_in_cycle using exact power accounting.
        let was_mid_cycle = remaining > 0;
        if remaining > 0 {
            let last_observed = self.last_observed_power(id);
            let power_received = network_power_delivered.saturating_sub(last_observed);
            let effective_elapsed = power_received >> POWER_SHIFT;
            remaining = remaining.saturating_sub(effective_elapsed);
        }

        // Mark computed and update power tracking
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
            self.emit_outputs(id, config.output_products(), buffers);
            self.set_remaining_ticks_in_cycle(id, 0);
            // drain_due_factories already cleared the one-shot wake
            self.wake(id, current_tick + 1);
            return true;
        }

        if remaining > 0 {
            // Scale current tick's work by satisfaction
            let tick_progress = (satisfaction >> POWER_SHIFT) as Ticks;
            remaining = remaining.saturating_sub(tick_progress);

            if remaining == 0 {
                // Cycle completes; push products to outputs
                self.emit_outputs(id, config.output_products(), buffers);
                self.set_remaining_ticks_in_cycle(id, 0);
                // drain_due_factories already cleared the one-shot wake
                self.wake(id, current_tick + 1);
                return true;
            } else {
                // Still mid-cycle: sleep until expected completion based on current satisfaction
                let expected_ticks =
                    Self::calculate_expected_ticks(remaining, satisfaction).unwrap_or(remaining);
                self.wake(id, current_tick + expected_ticks);
                self.set_remaining_ticks_in_cycle(id, remaining);
                return false;
            }
        }

        // Try to start a new cycle using buffers
        if !self.can_start_cycle(
            id,
            config.input_requirements(),
            config.output_products(),
            buffers,
        ) {
            // Going IDLE - report offline if powered factory was online
            let idx = id.idx();
            if let Some(network_id) = config.network_id
                && self.is_online[idx]
            {
                self.is_online[idx] = false;
                if let Some(network) = networks.get(network_id.0) {
                    match config.power_role {
                        PowerRole::Producer { watts } => network.report_capacity_offline(watts),
                        PowerRole::Consumer { watts } => network.report_consumer_offline(watts),
                        PowerRole::None => {}
                    }
                }
            }
            // Sleep until woken by input arrival or output drain
            // (drain_due_factories already cleared the one-shot wake)
            self.set_remaining_ticks_in_cycle(id, 0);
            return false;
        }

        self.consume_inputs(id, config.input_requirements(), buffers);

        // Starting cycle - report online if powered factory was offline
        let idx = id.idx();
        if let Some(network_id) = config.network_id
            && !self.is_online[idx]
        {
            self.is_online[idx] = true;
            if let Some(network) = networks.get(network_id.0) {
                match config.power_role {
                    PowerRole::Producer { watts } => network.report_capacity_online(watts),
                    PowerRole::Consumer { watts } => network.report_consumer_online(watts),
                    PowerRole::None => {}
                }
            }
        }

        // Note: Caller (Segment) is responsible for waking upstream belts

        // Use full ticks_per_cycle (atomic emit+start semantics)
        remaining = self.ticks_per_cycle(id);

        if remaining == 0 {
            // 1-tick cycle: emit immediately, wake next tick to check for more work
            self.emit_outputs(id, config.output_products(), buffers);
            self.wake(id, current_tick + 1);
        } else {
            // Multi-tick cycle: sleep until expected completion based on current satisfaction.
            let expected_ticks =
                Self::calculate_expected_ticks(remaining, satisfaction).unwrap_or(1);
            self.wake(id, current_tick + expected_ticks);
        }

        self.set_remaining_ticks_in_cycle(id, remaining);
        true
    }

    // === Pool-based I/O methods ===
    // These methods use the shared ConnectionBufferArrays for I/O operations.

    /// Checks if a factory can start a new cycle using connection buffers.
    ///
    /// Returns true if inputs are available in connection buffers and outputs have space.
    pub fn can_start_cycle(
        &self,
        id: FactoryId,
        input_requirements: &[ItemBatch],
        output_products: &[ItemBatch],
        buffers: &ConnectionBufferArrays,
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
                .filter_map(|&id| buffers.get(id))
                .filter_map(|buf| buf.as_input_item())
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
                .filter_map(|&id| buffers.get(id))
                .filter_map(|buf| buf.as_output_item())
                .filter(|c| c.can_take_item_type(item_type))
                .map(|c| c.max_acceptable_item_count() as u32)
                .sum();
            if capacity < quantity {
                return false;
            }
        }

        true
    }

    /// Consumes input items from the factory's buffers in the buffer arrays.
    pub fn consume_inputs(
        &self,
        id: FactoryId,
        input_requirements: &[ItemBatch],
        buffers: &mut ConnectionBufferArrays,
    ) {
        let input_ids = self.input_buffer_ids(id);

        for req in input_requirements {
            let mut remaining = req.quantity;
            for &buffer_id in input_ids {
                if remaining == 0 {
                    break;
                }

                let Some(buffer) = buffers.get_mut(buffer_id) else {
                    continue;
                };
                let Some(connection) = buffer.as_input_item_mut() else {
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
        }
    }

    /// Emits output products to the factory's buffers in the buffer arrays.
    ///
    /// Attempts to emit all products to output buffers. If buffers are full or can't
    /// accept the item type, output is dropped. Callers that need to guarantee delivery
    /// should pre-validate with `can_start_cycle`.
    ///
    /// Note: Buffer existence and type are validated with debug_asserts (structural errors).
    /// Capacity and item type acceptance are soft checks (normal runtime conditions).
    pub fn emit_outputs(
        &self,
        id: FactoryId,
        output_products: &[ItemBatch],
        buffers: &mut ConnectionBufferArrays,
    ) {
        let output_ids = self.output_buffer_ids(id);

        for product in output_products {
            let mut remaining = product.quantity;
            for &buffer_id in output_ids {
                if remaining == 0 {
                    break;
                }

                // Debug: verify buffer exists. Release: skip if missing.
                let buffer = buffers.get_mut(buffer_id);
                debug_assert!(buffer.is_some(), "buffer {buffer_id:?} should exist");
                let Some(buffer) = buffer else { continue };

                // Debug: verify is output type. Release: skip if wrong type.
                let connection = buffer.as_output_item_mut();
                debug_assert!(connection.is_some(), "buffer should be output type");
                let Some(connection) = connection else {
                    continue;
                };

                // Skip buffers that can't accept this item type (normal condition)
                if !connection.can_take_item_type(product.item_type) {
                    continue;
                }

                // Skip full buffers (normal condition)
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

            // Note: remaining > 0 means some output couldn't be delivered.
            // This is normal for CycleCompleting factories - they'll be IOBlocked next tick.
            let _ = id; // Suppress unused warning in release
        }
    }
}

impl FactoryArrays {
    /// Creates a new factory from a config.
    ///
    /// This is the primary method for creating factories. After creation, set
    /// buffer IDs via `set_input_buffer_ids` and `set_output_buffer_ids` to
    /// enable buffer-based execution.
    ///
    /// # Arguments
    /// * `config` - Factory configuration (inputs, outputs, power)
    /// * `ticks_per_cycle` - Duration of one production cycle
    ///
    /// # Example
    /// ```ignore
    /// let mut factory_arrays = FactoryArrays::new();
    /// let mut buffers = ConnectionBufferArrays::new();
    ///
    /// let config = FactoryConfig {
    ///     input_requirements: vec![ItemBatch { item_type: 1, quantity: 2 }],
    ///     output_products: vec![ItemBatch { item_type: 2, quantity: 3 }],
    ///     energy_per_tick: 0,
    ///     power_node_id: None,
    ///     power_output_per_tick: None,
    /// };
    /// let id = factory_arrays.add_from_config(config, 10);
    ///
    /// // Allocate connection buffers and set IDs
    /// let input_buf = buffers.allocate_input_item(10, Some(vec![1]));
    /// let output_buf = buffers.allocate_output_item(10, 3, None);
    /// factory_arrays.set_input_buffer_ids(id, vec![input_buf]);
    /// factory_arrays.set_output_buffer_ids(id, vec![output_buf]);
    /// ```
    pub fn add_from_config(&mut self, config: FactoryConfig, ticks_per_cycle: Ticks) -> FactoryId {
        self.add(config, ticks_per_cycle)
    }

    /// Creates a factory without a recipe (idle state).
    ///
    /// The factory will not execute until a recipe is set via `set_recipe()`.
    /// Power role and node are preserved for when the recipe is set.
    ///
    /// # Arguments
    /// * `power_role` - How this factory will interact with the power network
    /// * `power_node_id` - Power node this factory attaches to (if any)
    ///
    /// # Returns
    /// The `FactoryId` of the newly created factory.
    pub fn add_without_recipe(
        &mut self,
        power_role: PowerRole,
        power_node_id: Option<PowerNodeId>,
    ) -> FactoryId {
        let config = FactoryConfig {
            recipe: None,
            power_role,
            power_node_id,
            network_id: None,
        };
        let id = self.add(config, 1); // ticks_per_cycle=1 (unused until recipe set)
        self.wake_at_tick[id.idx()] = TICK_NEVER;
        id
    }

    /// Creates a new factory and allocates its internal buffers.
    ///
    /// This method creates a factory with buffers pre-allocated based on the recipe
    /// requirements. Factories own their internal buffers; belts connect to these
    /// existing buffers rather than creating new ones.
    ///
    /// # Arguments
    /// * `config` - Factory configuration (inputs, outputs, power)
    /// * `ticks_per_cycle` - Duration of one production cycle
    /// * `buffer_config` - Buffer capacity settings
    /// * `buffers` - Shared connection buffer pool to allocate from
    ///
    /// # Returns
    /// The `FactoryId` of the newly created factory.
    ///
    /// # Example
    /// ```ignore
    /// let mut factory_arrays = FactoryArrays::new();
    /// let mut buffers = ConnectionBufferArrays::new();
    ///
    /// let config = FactoryConfig {
    ///     input_requirements: vec![ItemBatch { item_type: 1, quantity: 2 }],
    ///     output_products: vec![ItemBatch { item_type: 2, quantity: 3 }],
    ///     energy_per_tick: 0,
    ///     power_node_id: None,
    ///     network_id: None,
    ///     power_output_per_tick: None,
    /// };
    /// let buffer_config = FactoryBufferConfig::default();
    /// let id = factory_arrays.add_with_buffers(config, 10, buffer_config, &mut buffers);
    ///
    /// // Factory now has buffers allocated automatically
    /// assert_eq!(factory_arrays.input_buffer_ids(id).len(), 1);
    /// assert_eq!(factory_arrays.output_buffer_ids(id).len(), 1);
    /// ```
    pub fn add_with_buffers(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: Ticks,
        buffer_config: FactoryBufferConfig,
        buffers: &mut ConnectionBufferArrays,
    ) -> FactoryId {
        let (num_inputs, num_outputs) = config
            .recipe
            .as_ref()
            .map(|r| (r.input_requirements.len(), r.output_products.len()))
            .unwrap_or((0, 0));

        // Create the factory first (adds to arrays with empty buffer ID lists)
        let id = self.add(config, ticks_per_cycle);

        // Allocate input buffers based on recipe requirements
        if num_inputs > 0 {
            let input_ids: Vec<ConnectionBufferId> = (0..num_inputs)
                .map(|_| buffers.allocate_input_item(buffer_config.input_capacity, None))
                .collect();
            self.set_input_buffer_ids(id, input_ids);
        }

        // Allocate output buffers based on recipe requirements
        if num_outputs > 0 {
            let output_ids: Vec<ConnectionBufferId> = (0..num_outputs)
                .map(|_| {
                    buffers.allocate_output_item(
                        buffer_config.output_capacity,
                        buffer_config.output_stack_size,
                        None,
                    )
                })
                .collect();
            self.set_output_buffer_ids(id, output_ids);
        }

        id
    }

    /// Changes a factory's recipe, returning displaced items and buffer changes.
    ///
    /// This method:
    /// 1. Processes existing buffers (displaces items if type changed, updates filter)
    /// 2. Removes excess buffers if new recipe has fewer requirements (recipe contraction)
    /// 3. Allocates new buffers if new recipe has more requirements (recipe expansion)
    /// 4. Resets factory state (remaining ticks, power, etc.)
    ///
    /// Factories own internal buffers based on recipe requirements. When recipes expand,
    /// new buffers are automatically allocated. Belts can optionally connect to these
    /// new buffers.
    ///
    /// # Returns
    /// - `Ok(RecipeChangeResult)` containing displaced items and buffer changes
    /// - `Err(RecipeChangeError::InvalidFactory)` if the factory ID is invalid
    ///
    /// # Caller Responsibilities
    /// - Disconnect GraphEdges from removed buffers (`removed_inputs`/`removed_outputs`)
    /// - Handle displaced items (return to player inventory, etc.)
    /// - Optionally connect belts to new buffers (`new_input_buffers`/`new_output_buffers`)
    pub fn change_recipe(
        &mut self,
        id: FactoryId,
        new_config: FactoryConfig,
        ticks_per_cycle: Ticks,
        buffers: &mut ConnectionBufferArrays,
        buffer_params: BufferParams,
    ) -> Result<RecipeChangeResult, RecipeChangeError> {
        if !self.is_valid(id) {
            return Err(RecipeChangeError::InvalidFactory);
        }
        let idx = id.idx();

        // Process input buffers
        let input_result = process_input_buffers(
            &mut self.input_buffer_ids[idx],
            new_config.input_requirements(),
            buffers,
            buffer_params,
        );

        // Process output buffers
        let output_result = process_output_buffers(
            &mut self.output_buffer_ids[idx],
            new_config.output_products(),
            buffers,
            buffer_params,
        );

        // Update factory state - full reset
        self.configs[idx] = new_config;
        self.ticks_per_cycle_stored[idx] = ticks_per_cycle;
        self.remaining_ticks_in_cycle[idx] = 0;
        self.last_computed_tick[idx] = 0;
        self.last_observed_power[idx] = 0;
        if self.is_online[idx] {
            self.is_online[idx] = false;
        }

        Ok(RecipeChangeResult {
            displaced_inputs: input_result.displaced,
            displaced_outputs: output_result.displaced,
            removed_inputs: input_result.removed,
            removed_outputs: output_result.removed,
            new_input_buffers: input_result.new_buffers,
            new_output_buffers: output_result.new_buffers,
        })
    }

    /// Sets a recipe on a factory that currently has no recipe.
    ///
    /// This "activates" the factory, allocating buffers and scheduling a wake.
    /// For factories that already have a recipe, use `change_recipe()` instead.
    ///
    /// # Arguments
    /// * `id` - Factory to set the recipe on
    /// * `recipe` - The recipe to set
    /// * `ticks_per_cycle` - Duration of one production cycle
    /// * `buffers` - Shared connection buffer pool to allocate from
    /// * `buffer_params` - Buffer capacity settings
    /// * `current_tick` - Current simulation tick (for scheduling wake)
    ///
    /// # Returns
    /// - `Ok(SetRecipeResult)` containing the allocated buffer IDs
    /// - `Err(RecipeChangeError::InvalidFactory)` if the factory ID is invalid
    /// - `Err(RecipeChangeError::AlreadyHasRecipe)` if the factory already has a recipe
    pub fn set_recipe(
        &mut self,
        id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: Ticks,
        buffers: &mut ConnectionBufferArrays,
        buffer_params: BufferParams,
        current_tick: Ticks,
    ) -> Result<SetRecipeResult, RecipeChangeError> {
        if !self.is_valid(id) {
            return Err(RecipeChangeError::InvalidFactory);
        }
        let idx = id.idx();

        // Check that factory currently has no recipe
        if self.configs[idx].recipe.is_some() {
            return Err(RecipeChangeError::AlreadyHasRecipe);
        }

        // Allocate input buffers
        let input_buffers: Vec<ConnectionBufferId> = recipe
            .input_requirements
            .iter()
            .map(|req| {
                buffers.allocate_input_item(buffer_params.item_limit, Some(vec![req.item_type]))
            })
            .collect();

        // Allocate output buffers
        let output_buffers: Vec<ConnectionBufferId> = recipe
            .output_products
            .iter()
            .map(|_| {
                buffers.allocate_output_item(
                    buffer_params.item_limit,
                    buffer_params.output_stack_size,
                    None,
                )
            })
            .collect();

        // Set the buffer IDs on the factory
        self.input_buffer_ids[idx] = input_buffers.clone();
        self.output_buffer_ids[idx] = output_buffers.clone();

        // Update factory state
        self.configs[idx].recipe = Some(recipe);
        self.ticks_per_cycle_stored[idx] = ticks_per_cycle;
        self.remaining_ticks_in_cycle[idx] = 0;
        self.last_computed_tick[idx] = current_tick;
        self.last_observed_power[idx] = 0;

        // Schedule wake for next tick
        self.wake_at_tick[idx] = current_tick.saturating_add(1);

        Ok(SetRecipeResult {
            input_buffers,
            output_buffers,
        })
    }

    /// Clears a factory's recipe, returning it to the no-recipe (idle) state.
    ///
    /// Power role and node are preserved. Any items in buffers are displaced.
    ///
    /// # Arguments
    /// * `id` - Factory to clear the recipe from
    /// * `buffers` - Shared connection buffer pool to deallocate from
    ///
    /// # Returns
    /// - `Ok(RecipeChangeResult)` containing displaced items and removed buffer IDs
    /// - `Err(RecipeChangeError::InvalidFactory)` if the factory ID is invalid
    /// - `Err(RecipeChangeError::NoRecipeToChange)` if the factory has no recipe
    pub fn clear_recipe(
        &mut self,
        id: FactoryId,
        buffers: &mut ConnectionBufferArrays,
    ) -> Result<RecipeChangeResult, RecipeChangeError> {
        if !self.is_valid(id) {
            return Err(RecipeChangeError::InvalidFactory);
        }
        let idx = id.idx();

        // Check that factory currently has a recipe
        if self.configs[idx].recipe.is_none() {
            return Err(RecipeChangeError::NoRecipeToChange);
        }

        let mut result = RecipeChangeResult::default();

        // Displace items from input buffers and remove them
        for &buffer_id in &self.input_buffer_ids[idx] {
            if let Some(buf) = buffers.get_mut(buffer_id)
                && let Some(input_buf) = buf.as_input_item_mut()
                && let Some(item_type) = input_buf.current_item_type()
            {
                let count = input_buf.buffered_item_count();
                if count > 0 {
                    result.displaced_inputs.push(DisplacedStack {
                        item_type,
                        count: count as u32,
                        buffer_id,
                    });
                }
            }
            result.removed_inputs.push(buffer_id);
            buffers.remove(buffer_id);
        }

        // Displace items from output buffers and remove them
        for &buffer_id in &self.output_buffer_ids[idx] {
            if let Some(buf) = buffers.get(buffer_id)
                && let Some(output_buf) = buf.as_output_item()
                && let Some(stack) = output_buf.buffer()
                && stack.item_count > 0
            {
                result.displaced_outputs.push(DisplacedStack {
                    item_type: stack.item_type,
                    count: u32::from(stack.item_count),
                    buffer_id,
                });
            }
            result.removed_outputs.push(buffer_id);
            buffers.remove(buffer_id);
        }

        // Clear buffer ID lists
        self.input_buffer_ids[idx].clear();
        self.output_buffer_ids[idx].clear();

        // Clear the recipe
        self.configs[idx].recipe = None;

        // Reset factory state
        self.ticks_per_cycle_stored[idx] = 1; // Placeholder, unused until recipe set
        self.remaining_ticks_in_cycle[idx] = 0;
        self.last_computed_tick[idx] = 0;
        self.last_observed_power[idx] = 0;
        self.wake_at_tick[idx] = TICK_NEVER;

        // Mark as offline if it was online
        if self.is_online[idx] {
            self.is_online[idx] = false;
        }

        Ok(result)
    }
}

// ============================================================================
// Buffer Processing Helpers (for recipe change)
// ============================================================================

/// Internal result from processing buffers during recipe change.
#[derive(Default)]
struct BufferProcessResult {
    displaced: Vec<DisplacedStack>,
    removed: Vec<ConnectionBufferId>,
    /// New buffers allocated for recipe expansion.
    new_buffers: Vec<ConnectionBufferId>,
}

/// Process input buffers for recipe change.
fn process_input_buffers(
    buffer_ids: &mut Vec<ConnectionBufferId>,
    new_requirements: &[ItemBatch],
    buffers: &mut ConnectionBufferArrays,
    buffer_params: BufferParams,
) -> BufferProcessResult {
    let mut result = BufferProcessResult::default();
    let old_count = buffer_ids.len();
    let new_count = new_requirements.len();

    // Step 1: Process slots that exist in both old and new
    for slot_idx in 0..old_count.min(new_count) {
        let buffer_id = buffer_ids[slot_idx];
        let new_type = new_requirements[slot_idx].item_type;
        let buf = buffers
            .get_mut(buffer_id)
            .expect("valid buffer id")
            .as_input_item_mut()
            .expect("input buffer");

        // Displace items if type changed (same type preserves items in place)
        if let Some(current_type) = buf.current_item_type()
            && current_type != new_type
        {
            let count = buf.buffered_item_count();
            if count > 0 {
                result.displaced.push(DisplacedStack {
                    item_type: current_type,
                    count: count as u32,
                    buffer_id,
                });
                buf.dec_item_count(count);
            }
        }

        // Update filter
        buf.set_item_filter(Some(vec![new_type]));

        // Resize only if buffer is empty (items were displaced or never existed)
        if buf.current_item_type().is_none() {
            buf.resize(buffer_params.item_limit);
        }
    }

    // Step 2: Remove excess buffers (shrinking)
    while buffer_ids.len() > new_count {
        let buffer_id = buffer_ids.pop().unwrap();
        let buf = buffers
            .get_mut(buffer_id)
            .expect("valid buffer id")
            .as_input_item_mut()
            .expect("input buffer");

        // Displace any items
        if let Some(item_type) = buf.current_item_type() {
            let count = buf.buffered_item_count();
            if count > 0 {
                result.displaced.push(DisplacedStack {
                    item_type,
                    count: count as u32,
                    buffer_id,
                });
            }
        }

        buffers.remove(buffer_id);
        result.removed.push(buffer_id);
    }

    // Step 3: Allocate new buffers if recipe is expanding
    while buffer_ids.len() < new_count {
        let slot_idx = buffer_ids.len();
        let new_type = new_requirements[slot_idx].item_type;
        let new_id = buffers.allocate_input_item(buffer_params.item_limit, Some(vec![new_type]));
        buffer_ids.push(new_id);
        result.new_buffers.push(new_id);
    }

    result
}

/// Process output buffers for recipe change.
fn process_output_buffers(
    buffer_ids: &mut Vec<ConnectionBufferId>,
    new_products: &[ItemBatch],
    buffers: &mut ConnectionBufferArrays,
    buffer_params: BufferParams,
) -> BufferProcessResult {
    let mut result = BufferProcessResult::default();
    let old_count = buffer_ids.len();
    let new_count = new_products.len();

    // Step 1: Process slots that exist in both old and new
    for slot_idx in 0..old_count.min(new_count) {
        let buffer_id = buffer_ids[slot_idx];
        let new_type = new_products[slot_idx].item_type;
        let buf = buffers
            .get_mut(buffer_id)
            .expect("valid buffer id")
            .as_output_item_mut()
            .expect("output buffer");

        // Displace items if type changed (same type preserves items in place)
        if let Some(current_type) = buf.current_item_type()
            && current_type != new_type
        {
            let count = buf.buffered_item_count();
            if count > 0 {
                result.displaced.push(DisplacedStack {
                    item_type: current_type,
                    count: count as u32,
                    buffer_id,
                });
                buf.dec_item_count(count);
            }
        }

        // Update filter
        buf.set_item_filter(Some(vec![new_type]));

        // Resize only if buffer is empty (items were displaced or never existed)
        if buf.current_item_type().is_none() {
            buf.resize(buffer_params.item_limit, buffer_params.output_stack_size);
        }
    }

    // Step 2: Remove excess buffers (shrinking)
    while buffer_ids.len() > new_count {
        let buffer_id = buffer_ids.pop().unwrap();
        let buf = buffers
            .get_mut(buffer_id)
            .expect("valid buffer id")
            .as_output_item_mut()
            .expect("output buffer");

        // Displace any items
        if let Some(item_type) = buf.current_item_type() {
            let count = buf.buffered_item_count();
            if count > 0 {
                result.displaced.push(DisplacedStack {
                    item_type,
                    count: count as u32,
                    buffer_id,
                });
            }
        }

        buffers.remove(buffer_id);
        result.removed.push(buffer_id);
    }

    // Step 3: Allocate new buffers if recipe is expanding
    while buffer_ids.len() < new_count {
        let slot_idx = buffer_ids.len();
        let new_type = new_products[slot_idx].item_type;
        let new_id = buffers.allocate_output_item(
            buffer_params.item_limit,
            buffer_params.output_stack_size,
            Some(vec![new_type]),
        );
        buffer_ids.push(new_id);
        result.new_buffers.push(new_id);
    }

    result
}

// ============================================================================
// Batch Classification and Execution
// ============================================================================

/// Factory execution state for batch classification.
///
/// Classification for mid-cycle factories during batch execution.
///
/// Completed factories (remaining == 0) are handled by the streaming pipeline
/// in `process_completed_factories` and are not classified here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactoryBatchClassification {
    /// Factory has no recipe configured - completely idle.
    NoRecipe,

    /// No effective progress this tick (zero satisfaction).
    NoPower,

    /// Mid-cycle factory that just needs wake rescheduling.
    /// Power accounting has already updated remaining_ticks_in_cycle.
    /// Conditions: remaining > tick_progress.
    MidCycle,
}

/// Result of batch factory classification for mid-cycle factories.
///
/// Completed factories are handled separately by the streaming pipeline.
#[derive(Debug, Default)]
pub struct FactoryClassificationResult {
    /// Factories with no recipe configured (skip).
    pub no_recipe: Vec<FactoryId>,
    /// Factories with no power or in brownout (skip).
    pub no_power: Vec<FactoryId>,
    /// Mid-cycle factories with their satisfaction values.
    pub mid_cycle: Vec<(FactoryId, u64)>,
}

/// Result of mid-cycle batch execution (for metrics tracking).
#[derive(Debug, Clone, Copy, Default)]
pub struct MidCycleBatchResult {
    /// Whether SIMD uniform path was taken (>= 8, same satisfaction, full power).
    /// This is the fastest path - no division, just adds remaining to current_tick.
    pub simd_uniform: bool,
    /// Whether SIMD variable path was taken (>= 8, any satisfaction values).
    /// Uses floating-point division for accurate wake time calculation.
    pub simd_variable: bool,
    /// Number of factories processed.
    pub factories_processed: usize,
}

impl FactoryArrays {
    // === Batch Classification API ===

    /// Classify a single mid-cycle factory for batch execution.
    ///
    /// The `satisfaction` parameter is a fixed-point fraction (0-POWER_SCALE)
    /// representing the power network's satisfaction ratio for this factory.
    ///
    /// # Panics (debug)
    ///
    /// Debug-asserts that the factory has `remaining > 0`. Completed factories
    /// should be handled by the streaming pipeline, not classified here.
    pub fn classify_single(
        &self,
        fid: FactoryId,
        current_tick: Ticks,
        satisfaction: u64,
    ) -> FactoryBatchClassification {
        use FactoryBatchClassification::*;

        // 0. Check for no recipe - factory is completely idle
        if self.configs[fid.idx()].is_no_recipe() {
            return NoRecipe;
        }

        // 1. True zero power - absolutely no progress possible
        if satisfaction == 0 {
            return NoPower;
        }

        // 2. Check remaining ticks
        let remaining = self.remaining_ticks_in_cycle(fid);

        debug_assert!(
            remaining > 0,
            "Factory {:?} has remaining=0 but was passed to classify_single. \
             Completed factories should use the streaming pipeline.",
            fid,
        );

        // 3. Check for fast-forward case (multiple ticks elapsed since last run)
        // After fast-forward, this should never happen - all mid-cycle factories
        // that need fast-forward are processed by fast_forward_mid_cycle_batch.
        let last_computed = self.last_computed_tick(fid);
        debug_assert!(
            current_tick.saturating_sub(last_computed) <= 1,
            "Factory {:?} needs fast-forward but wasn't handled by power accounting. \
             last_computed={}, current_tick={}",
            fid,
            last_computed,
            current_tick
        );

        // 4. Mid-cycle - just needs wake rescheduling
        MidCycle
    }

    /// Classify a set of mid-cycle factories for batch execution.
    /// Returns grouped factory IDs by their execution state.
    ///
    /// Caller is responsible for:
    /// - Filtering to only awake factories (e.g., via wake_bitmap)
    /// - Only passing mid-cycle factories (remaining > 0); completed factories
    ///   should be handled by the streaming pipeline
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
                FactoryBatchClassification::NoRecipe => result.no_recipe.push(fid),
                FactoryBatchClassification::NoPower => result.no_power.push(fid),
                FactoryBatchClassification::MidCycle => result.mid_cycle.push((fid, satisfaction)),
            }
        }

        result
    }

    /// Check if factory can start a new cycle by reading config internally.
    ///
    /// This is a convenience method that gets input_requirements and output_products
    /// from the factory's stored configuration. Uses connection buffers for I/O checking.
    pub fn can_start_cycle_from_config(
        &self,
        fid: FactoryId,
        buffers: &ConnectionBufferArrays,
    ) -> bool {
        let config = match self.config(fid) {
            Some(c) => c,
            None => return false,
        };
        self.can_start_cycle(
            fid,
            config.input_requirements(),
            config.output_products(),
            buffers,
        )
    }

    /// Check if output buffers have space for this factory's products.
    ///
    /// Returns false for factories with no recipe configured.
    /// Used by the streaming pipeline to gate emission independently of input checks.
    pub fn has_output_space(&self, fid: FactoryId, buffers: &ConnectionBufferArrays) -> bool {
        let config = match self.config(fid) {
            Some(c) => c,
            None => return false,
        };
        if config.is_no_recipe() {
            return false;
        }
        self.can_start_cycle(fid, &[], config.output_products(), buffers)
    }

    /// Check if input buffers have sufficient items for this factory's recipe.
    ///
    /// Returns false for factories with no recipe configured.
    /// Used by the streaming pipeline to gate consumption independently of output checks.
    pub fn has_inputs_available(&self, fid: FactoryId, buffers: &ConnectionBufferArrays) -> bool {
        let config = match self.config(fid) {
            Some(c) => c,
            None => return false,
        };
        if config.is_no_recipe() {
            return false;
        }
        self.can_start_cycle(fid, config.input_requirements(), &[], buffers)
    }

    // === Batch Execution API ===

    /// Clear awake flag and scheduled wake for a batch of factories.
    /// Used for NoPower factories that should skip execution entirely.
    pub fn clear_awake_batch(&mut self, factory_ids: &[FactoryId]) {
        let _span = tracing::trace_span!("FactoryArrays::clear_awake_batch").entered();
        for &fid in factory_ids {
            self.clear_scheduled_wake(fid); // Also clears is_awake
        }
    }

    /// Fast-forward mid-cycle factories that have been sleeping.
    ///
    /// This method catches up factories that have elapsed multiple ticks since
    /// their last computation. It handles two cases:
    /// - Powered factories: SIMD batch power accounting based on accumulated power
    /// - Power-independent factories: simple elapsed-tick decrement
    ///
    /// **Important**: Only factories that need fast-forward (multiple ticks elapsed
    /// since last computation) are processed. Factories that ran last tick should
    /// use the tick-by-tick decrement path in `reschedule_wakes_batch` instead.
    ///
    /// # Arguments
    /// * `factory_ids` - Factory IDs to process (typically woken factories)
    /// * `current_tick` - Current simulation tick
    /// * `network_power_delivered` - Slice of cumulative power delivered, indexed by network ID
    ///
    /// # Returns
    /// Factories that completed or need wake rescheduling.
    pub fn fast_forward_mid_cycle_batch(
        &mut self,
        factory_ids: &[FactoryId],
        current_tick: Ticks,
        network_power_delivered: &[u64],
    ) -> FastForwardResult {
        let _span = tracing::trace_span!("fast_forward_mid_cycle_batch").entered();

        let mut result = FastForwardResult::default();

        if factory_ids.is_empty() {
            return result;
        }

        // Group factories by network_id for batched power accounting.
        // Key: network index (usize), Value: list of factory_id indices
        // Reuse the cache to avoid per-tick allocation
        self.network_groups_cache.clear();

        // Power-independent factories (PowerRole::None or Producer) - runs at 100% satisfaction
        let mut power_independent: Vec<usize> = Vec::new();

        // Consumers without network - skipped (NoPower, no progress)
        // We just update last_computed_tick but don't advance remaining_ticks_in_cycle

        for (i, &fid) in factory_ids.iter().enumerate() {
            let idx = fid.idx();

            // Only process factories that need fast-forward:
            // 1. Multiple ticks elapsed since last computation
            // 2. Mid-cycle (remaining > 0)
            let last_computed = self.last_computed_tick[idx];
            debug_assert!(
                current_tick >= last_computed,
                "current_tick ({current_tick}) < last_computed ({last_computed}) for factory {idx}"
            );
            let needs_fast_forward = current_tick - last_computed > 1;
            let is_mid_cycle = self.remaining_ticks_in_cycle[idx] > 0;

            if needs_fast_forward
                && is_mid_cycle
                && let Some(config) = self.configs.get(idx)
            {
                if config.power_role.is_consumer() {
                    if let Some(network_id) = config.network_id {
                        // Consumer with network - group by network for SIMD power accounting
                        self.network_groups_cache
                            .entry(network_id.0)
                            .or_default()
                            .push(i);
                    } else {
                        // Consumer without network - NoPower, just update last_computed_tick
                        // No progress made (remaining_ticks_in_cycle unchanged)
                        self.last_computed_tick[idx] = current_tick;
                        result.processed += 1;
                    }
                } else {
                    // Not a consumer (None or Producer) - runs at 100% satisfaction
                    power_independent.push(i);
                }
            }
        }

        // Process each network batch with SIMD
        for (network_idx, group_indices) in &self.network_groups_cache {
            let power_delivered = network_power_delivered
                .get(*network_idx)
                .copied()
                .unwrap_or(0);

            // Collect factory array indices for this network batch
            let factory_indices: Vec<usize> = group_indices
                .iter()
                .map(|&i| factory_ids[i].idx())
                .collect();

            if !factory_indices.is_empty() {
                // Apply SIMD power accounting
                crate::utils::simd::batch_power_accounting(
                    &mut self.remaining_ticks_in_cycle,
                    &mut self.last_observed_power,
                    &factory_indices,
                    power_delivered,
                );

                // Mark as computed
                crate::utils::batch_fill_u64(
                    &mut self.last_computed_tick,
                    &factory_indices,
                    current_tick,
                );

                // Track only completed factories - classification handles mid_cycle naturally
                for &idx in &factory_indices {
                    if self.remaining_ticks_in_cycle[idx] == 0 {
                        let fid = FactoryId::new(idx as u32, 0);
                        result.completed.push(fid);
                    }
                }

                result.processed += factory_indices.len();
            }
        }

        // Process power-independent factories (PowerRole::None or Producer, run at 100%)
        // Simple elapsed-tick decrement: remaining -= (current_tick - last_computed)
        for &i in &power_independent {
            let fid = factory_ids[i];
            let idx = fid.idx();

            let last_computed = self.last_computed_tick[idx];
            debug_assert!(
                current_tick >= last_computed,
                "current_tick ({current_tick}) < last_computed ({last_computed}) for factory {idx}"
            );
            let elapsed = current_tick - last_computed;
            let remaining = self.remaining_ticks_in_cycle[idx].saturating_sub(elapsed);

            self.remaining_ticks_in_cycle[idx] = remaining;
            self.last_computed_tick[idx] = current_tick;

            if remaining == 0 {
                result.completed.push(fid);
            }
            // Mid-cycle factories not tracked - classification handles them naturally
            result.processed += 1;
        }

        result
    }

    /// Reschedule wakes for mid-cycle factories.
    ///
    /// Power accounting has already updated `remaining_ticks_in_cycle` based on
    /// accumulated power. This method computes expected completion time and
    /// schedules wakes accordingly:
    /// - At full power: wake_at = current_tick + remaining
    /// - At partial power: wake_at = current_tick + (remaining * POWER_SCALE / satisfaction)
    ///
    /// Uses SIMD acceleration for large uniform-satisfaction batches at full power.
    /// Returns information about which execution path was taken for metrics tracking.
    pub fn reschedule_wakes_batch(
        &mut self,
        factories: &[(FactoryId, u64)], // (id, satisfaction)
        current_tick: Ticks,
    ) -> MidCycleBatchResult {
        let _span = tracing::trace_span!("reschedule_wakes_batch").entered();

        if factories.is_empty() {
            return MidCycleBatchResult::default();
        }

        // Mid-cycle batch only reschedules wakes.
        // Power accounting has already updated remaining_ticks_in_cycle.
        // We compute expected_ticks = (remaining * POWER_SCALE) / satisfaction
        // and schedule wake at current_tick + expected_ticks.

        // Check if satisfaction is uniform (common case - all factories on same power network)
        let first_satisfaction = factories[0].1;
        let uniform = factories.iter().all(|(_, sat)| *sat == first_satisfaction);

        // Use SIMD for large uniform batches at full power (fastest path - no division)
        if uniform && factories.len() >= 8 && first_satisfaction >= POWER_SCALE {
            // At full power, expected_ticks == remaining
            let indices: Vec<usize> = factories.iter().map(|(fid, _)| fid.idx()).collect();

            {
                let _simd_span = tracing::trace_span!("simd_wake_schedule_uniform").entered();
                crate::utils::simd::batch_compute_wake_times(
                    &self.remaining_ticks_in_cycle,
                    &mut self.wake_at_tick,
                    &indices,
                    current_tick,
                );
            }

            MidCycleBatchResult {
                simd_uniform: true,
                simd_variable: false,
                factories_processed: factories.len(),
            }
        } else if factories.len() >= 8 {
            // Variable SIMD path: handles different satisfaction values per factory
            let indices: Vec<usize> = factories.iter().map(|(fid, _)| fid.idx()).collect();
            let satisfactions: Vec<u64> = factories.iter().map(|(_, sat)| *sat).collect();

            {
                let _simd_span = tracing::trace_span!("simd_wake_schedule_variable").entered();
                crate::utils::simd::batch_compute_wake_times_variable(
                    &self.remaining_ticks_in_cycle,
                    &mut self.wake_at_tick,
                    &indices,
                    &satisfactions,
                    current_tick,
                );
            }

            MidCycleBatchResult {
                simd_uniform: false,
                simd_variable: true,
                factories_processed: factories.len(),
            }
        } else {
            // Scalar path for small batches (< 8 factories)
            let _scalar_span = tracing::trace_span!("scalar_mid_cycle_wake").entered();
            for &(fid, satisfaction) in factories {
                let remaining = self.remaining_ticks_in_cycle(fid);

                if remaining > 0 {
                    // Zero power: skip (will be woken by power-available event)
                    let Some(expected_ticks) =
                        Self::calculate_expected_ticks(remaining, satisfaction)
                    else {
                        continue;
                    };

                    // Clear old wake and set new one (don't use wake() which keeps earlier times)
                    self.clear_scheduled_wake(fid);
                    self.wake(fid, current_tick + expected_ticks);
                }
            }

            MidCycleBatchResult {
                simd_uniform: false,
                simd_variable: false,
                factories_processed: factories.len(),
            }
        }
    }

    /// Emit outputs for a batch of factories.
    ///
    /// Returns list of factories that produced output (for wake propagation to downstream).
    ///
    /// NOTE: This function does NOT schedule wakes. The caller should immediately call
    /// `consume_start_batch` which handles wake scheduling for the new cycle.
    ///
    /// Uses SIMD batch operations for state updates when beneficial.
    pub fn emit_outputs_batch(
        &mut self,
        factories: &[FactoryId],
        current_tick: Ticks,
        buffers: &mut ConnectionBufferArrays,
    ) -> Vec<FactoryId> {
        let _span = tracing::trace_span!("emit_outputs_batch").entered();
        let mut produced = Vec::with_capacity(factories.len());

        // Pass 1: Emit outputs (scalar - each factory has different output products)
        {
            let _scalar_span = tracing::trace_span!("scalar_emit_outputs").entered();
            for &fid in factories {
                if let Some(config) = self.config(fid).cloned() {
                    self.emit_outputs(fid, config.output_products(), buffers);
                    produced.push(fid);
                }
            }
        }

        let _simd_span = tracing::trace_span!("simd_state_update").entered();
        // Pass 2: Batch update state using SIMD
        let indices: Vec<usize> = factories.iter().map(|fid| fid.idx()).collect();

        // Set remaining_ticks_in_cycle to 0 for all
        crate::utils::batch_fill_u64(&mut self.remaining_ticks_in_cycle, &indices, 0);

        // Mark computed for all
        crate::utils::batch_fill_u64(&mut self.last_computed_tick, &indices, current_tick);

        // NOTE: No wake scheduling here - consume_start_batch handles it

        produced
    }

    /// Consume inputs and start a new cycle for a batch of factories.
    ///
    /// Returns list of factories that successfully started a new cycle.
    ///
    /// Always uses full `ticks_per_cycle` for the new cycle (atomic emit+start semantics).
    ///
    /// Uses SIMD batch operations for state updates when beneficial.
    pub fn consume_start_batch(
        &mut self,
        factories: &[FactoryId],
        current_tick: Ticks,
        buffers: &mut ConnectionBufferArrays,
    ) -> Vec<FactoryId> {
        let _span = tracing::trace_span!("consume_start_batch").entered();
        let mut started = Vec::with_capacity(factories.len());

        // Collect factories that need wake cleared but didn't start
        let mut failed_ids: Vec<FactoryId> = Vec::new();
        // Collect factory indices for batch operations
        let mut started_indices: Vec<usize> = Vec::new();

        // Pass 1: Scalar work - consume inputs, set remaining
        for &fid in factories {
            // Get config for this factory
            let Some(config) = self.config(fid).cloned() else {
                failed_ids.push(fid);
                continue;
            };

            // Consume inputs from buffers
            self.consume_inputs(fid, config.input_requirements(), buffers);

            // Start cycle - always use full ticks_per_cycle (atomic emit+start)
            let remaining = self.ticks_per_cycle(fid);
            self.set_remaining_ticks_in_cycle(fid, remaining);
            started.push(fid);
            started_indices.push(fid.idx());
        }

        // Pass 2: Clear scheduled wake for failed factories (SIMD)
        if !failed_ids.is_empty() {
            let failed_indices: Vec<usize> = failed_ids.iter().map(|fid| fid.idx()).collect();
            crate::utils::batch_fill_u64(&mut self.wake_at_tick, &failed_indices, TICK_NEVER);
        }

        // Pass 3: Schedule wake for all started factories using SIMD
        if !started_indices.is_empty() {
            crate::utils::simd::batch_compute_wake_times(
                &self.remaining_ticks_in_cycle,
                &mut self.wake_at_tick,
                &started_indices,
                current_tick,
            );
        }

        // Pass 4: Batch mark computed for all started factories
        if !started_indices.is_empty() {
            crate::utils::batch_fill_u64(
                &mut self.last_computed_tick,
                &started_indices,
                current_tick,
            );
        }

        started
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
    pub fn wake_at_tick_slice(&self) -> &[Ticks] {
        &self.wake_at_tick
    }

    #[cfg(test)]
    pub fn last_computed_tick_slice(&self) -> &[Ticks] {
        &self.last_computed_tick
    }
}

// =============================================================================
// TombstonedArrays + WakeableArrays Trait Implementations
// =============================================================================

impl TombstonedArrays for FactoryArrays {
    type Id = FactoryId;

    #[inline]
    fn is_alive(&self) -> &PackedBitmap {
        &self.is_alive
    }

    #[inline]
    fn is_alive_mut(&mut self) -> &mut PackedBitmap {
        &mut self.is_alive
    }

    #[inline]
    fn generations(&self) -> &[u32] {
        &self.generations
    }

    #[inline]
    fn generations_mut(&mut self) -> &mut Vec<u32> {
        &mut self.generations
    }

    #[inline]
    fn dead_count(&self) -> usize {
        self.dead_count
    }

    #[inline]
    fn set_dead_count(&mut self, count: usize) {
        self.dead_count = count;
    }

    #[inline]
    fn free_list_mut(&mut self) -> &mut Vec<u32> {
        &mut self.free_list
    }
}

impl WakeableArrays for FactoryArrays {
    #[inline]
    fn wake_at_tick_slice(&self) -> &[Ticks] {
        &self.wake_at_tick
    }

    #[inline]
    fn wake_at_tick_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.wake_at_tick
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::ConnectionBufferArrays;
    use crate::utils::WakeableArrays;
    use factory_types::ItemType;

    const INPUT_TYPE: ItemType = 1;
    const OUTPUT_TYPE: ItemType = 2;

    // === Helper for tests that don't need buffer I/O ===
    // Uses add_from_config for tests that only exercise non-I/O behavior
    // (e.g., wake scheduling tests, power accounting tests)

    fn sample_factory_legacy(arrays: &mut FactoryArrays, ticks_per_cycle: Ticks) -> FactoryId {
        arrays.add_from_config(
            FactoryConfig {
                recipe: Some(Recipe::new(
                    vec![ItemBatch {
                        item_type: INPUT_TYPE,
                        quantity: 2,
                    }],
                    vec![ItemBatch {
                        item_type: OUTPUT_TYPE,
                        quantity: 3,
                    }],
                )),
                power_role: PowerRole::None,
                power_node_id: None,
                network_id: None,
            },
            ticks_per_cycle,
        )
    }

    // =========================================================================
    // Wake Scheduling Tests
    // =========================================================================

    #[test]
    fn factory_arrays_reschedule_later_keeps_earlier() {
        // With "keep earlier wake" semantics, calling wake() with a later tick
        // does NOT override an earlier scheduled wake. This prevents accidentally
        // missing wakes when multiple code paths schedule the same component.
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_scheduled_wake(fid);

        // Schedule wake for tick 100
        arrays.wake(fid, 100);

        // Attempt to reschedule to tick 200 - should be ignored (keep earlier)
        arrays.wake(fid, 200);

        // SoA should still show tick 100 (earlier wake kept)
        assert_eq!(arrays.get_wake_at_tick(fid), 100);

        // Process tick 100 - should wake
        let awake = arrays.drain_due(100);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn factory_arrays_reschedule_earlier() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_scheduled_wake(fid);

        // Schedule wake for tick 200
        arrays.wake(fid, 200);

        // Reschedule to tick 100 (earlier)
        arrays.wake(fid, 100);

        // SoA should show tick 100
        assert_eq!(arrays.get_wake_at_tick(fid), 100);

        // Process tick 100 - should wake
        let awake = arrays.drain_due(100);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn factory_arrays_cancel_wake() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_scheduled_wake(fid);

        // Schedule wake for tick 100
        arrays.wake(fid, 100);

        // Cancel it
        arrays.clear_scheduled_wake(fid);

        // SoA should be None
        assert_eq!(arrays.get_wake_at_tick(fid), TICK_NEVER);

        // Process tick 100 - stale entry filtered
        let awake = arrays.drain_due(100);
        assert!(awake.is_empty(), "Cancelled wake should not fire");
    }

    #[test]
    fn factory_arrays_wake_deduplication() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 3);

        // Clear the initial awake state
        arrays.clear_scheduled_wake(fid);

        // Schedule wake at tick 51
        arrays.wake(fid, 51);

        // Wake not yet due at tick 50
        assert_eq!(arrays.get_wake_at_tick(fid), 51);

        // Wake again with same tick - should be de-duplicated (no-op)
        arrays.wake(fid, 51);

        assert_eq!(
            arrays.get_wake_at_tick(fid),
            51,
            "wake_at_tick should not change after de-duplicated wake"
        );
    }

    #[test]
    fn factory_arrays_wake_sets_tick() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 3);

        // Clear the initial awake state
        arrays.clear_scheduled_wake(fid);

        // Schedule wake at tick 51
        arrays.wake(fid, 51);

        // Wake scheduled at tick 51 (not due at 50, due at 51+)
        assert_eq!(arrays.get_wake_at_tick(fid), 51);
    }

    #[test]
    fn factory_arrays_overdue_wake_on_load() {
        let mut arrays = FactoryArrays::new();

        // Simulate deserialization with past wake_at_tick
        // In real usage, segment loads at the same tick it was saved, so the bucket matches
        let config = FactoryConfig {
            recipe: Some(Recipe::new(vec![], vec![])),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
        };
        let fid = arrays.add_with_state(
            config, 10, 5,     // remaining_ticks
            100,   // wake_at_tick
            95,    // last_computed_tick
            false, // is_online
        );

        // Process the same bucket tick - entry fires because wake_at_tick <= now
        // This tests the <= semantics (100 <= 100)
        let awake = arrays.drain_due(100);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn factory_arrays_overdue_wake_same_bucket() {
        let mut arrays = FactoryArrays::new();

        // Test overdue wake when entry is in same bucket but earlier tick
        // Entry for tick 100 is in bucket 100
        // Processing tick 105 (also bucket 105) would miss it
        // But processing tick 4196 (also bucket 100) catches it with <= filter
        let config = FactoryConfig {
            recipe: Some(Recipe::new(vec![], vec![])),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
        };
        let fid = arrays.add_with_state(config, 10, 5, 100, 95, false);

        // Processing tick 4196 (same bucket as 100: 4196 & 4095 = 100)
        // The entry (100, fid) is due because 100 <= 4196
        let awake = arrays.drain_due(4196);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn factory_arrays_empty_bucket() {
        let mut arrays = FactoryArrays::new();

        // No factories scheduled for tick 100
        let awake = arrays.drain_due(100);
        assert!(awake.is_empty());
    }

    #[test]
    fn factory_arrays_wake_storm_keeps_earliest() {
        // With "keep earlier wake" semantics, many wake() calls keep the earliest.
        // This tests that the first wake (tick 0) is preserved despite later calls.
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_scheduled_wake(fid);

        // Schedule 100 wakes at increasing ticks - only first should stick
        for tick in 0..100 {
            arrays.wake(fid, tick * 10);
        }

        // SoA should show first scheduled tick (0) since it's earliest
        assert_eq!(arrays.get_wake_at_tick(fid), 0);

        // Processing tick 0 should wake
        let awake = arrays.drain_due(0);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    // === Power Dropout Tests ===
    //
    // These tests verify correct wake scheduling behavior during power dropout scenarios.
    // The power system would emit events that we simulate here.

    #[test]
    fn power_dropout_mid_cycle_stales_scheduled_wake() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 100); // 100-tick cycle

        // Clear initial awake state
        arrays.clear_scheduled_wake(fid);

        // Factory starts cycle at tick 0, schedules wake at tick 100
        // (Simulating: factory consumed inputs, scheduled completion)
        arrays.wake(fid, 100);
        arrays.set_remaining_ticks_in_cycle(fid, 100);

        // At tick 50, power drops - power system schedules wake for tick 51
        // (Simulating: StationPowerBuffers detects buffer empty, schedules wake)
        arrays.wake(fid, 51); // Earlier wake replaces tick 100

        // wake_at_tick is now 51 (earlier wake wins)
        assert_eq!(arrays.get_wake_at_tick(fid), 51);

        // Process tick 51 - factory wakes up, sees no power
        let awake = arrays.drain_due(51);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);

        // Factory clears its scheduled wake and waits for power restore event
        // (No scheduled wake - waiting for power)
        arrays.clear_scheduled_wake(fid);

        // The old scheduled wake at tick 100 is now stale (cleared above)
        // Process tick 100 - should NOT wake (factory is sleeping, wake_at_tick = TICK_NEVER)
        let awake = arrays.drain_due(100);
        assert!(
            awake.is_empty(),
            "Stale wake at tick 100 should be filtered"
        );
    }

    #[test]
    fn power_restore_after_dropout() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 100);

        arrays.clear_scheduled_wake(fid);

        // Factory was mid-cycle with remaining=50, power dropped at tick 50
        // Remaining work = 50 more ticks
        arrays.set_remaining_ticks_in_cycle(fid, 50);

        // Power returns at tick 200 - power system schedules wake for tick 201
        // (Simulating: PowerNetwork distributes energy via satisfaction ratio)
        arrays.wake(fid, 201);

        // Factory due to run at tick 201
        assert_eq!(arrays.get_wake_at_tick(fid), 201);

        // Process tick 201 - factory wakes and reschedules for completion
        let awake = arrays.drain_due(201);
        assert_eq!(awake.len(), 1);

        // Factory resumes: schedules wake at 201 + 50 = 251
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 251);
        arrays.mark_computed(fid, 201);

        // Process tick 251 - factory completes cycle
        let awake = arrays.drain_due(251);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);

        // Remaining should still be 50 (we didn't actually run the factory logic)
        // In reality, factory would complete and set remaining = 0
        assert_eq!(arrays.remaining_ticks_in_cycle(fid), 50);
    }

    #[test]
    fn power_dropout_timing_active_ticks_only() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 100);

        arrays.clear_scheduled_wake(fid);

        // Factory starts cycle at tick 0, schedules completion at tick 100
        arrays.wake(fid, 100);
        arrays.set_remaining_ticks_in_cycle(fid, 100);
        arrays.mark_computed(fid, 0);

        // Power drops at tick 30 (30 ticks of work done)
        // Factory wakes, remaining = 100 - 30 = 70
        arrays.wake(fid, 31);
        let awake = arrays.drain_due(31);
        assert_eq!(awake.len(), 1);

        // Factory sees no power, updates remaining (fast-forward)
        // In real run_lazy: remaining = remaining - (current_tick - last_computed) = 100 - 30 = 70
        // Factory then sleeps (no power)
        arrays.clear_scheduled_wake(fid);
        arrays.clear_scheduled_wake(fid);
        arrays.set_remaining_ticks_in_cycle(fid, 70);
        arrays.mark_computed(fid, 30);

        // Time passes without power (factory stays asleep)
        // Tick 100, 200, etc. - factory is NOT in any bucket (no scheduled wake)

        // Power returns at tick 500
        arrays.wake(fid, 501);
        let awake = arrays.drain_due(501);
        assert_eq!(awake.len(), 1);

        // Factory resumes with remaining = 70 (NOT 0!)
        // Total cycle should take 30 (before dropout) + 70 (after restore) = 100 active ticks
        // Wall clock: 0-30 (active), 30-500 (paused), 500-570 (active) = 600 total but only 100 active
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 570); // 500 + 70 = 570
        arrays.mark_computed(fid, 500);

        // Verify the scheduled wake is correct
        assert_eq!(arrays.get_wake_at_tick(fid), 570);

        // Process tick 570 - factory completes
        let awake = arrays.drain_due(570);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);
    }

    #[test]
    fn multiple_power_dropouts() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 100);

        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 100);
        arrays.set_remaining_ticks_in_cycle(fid, 100);

        // First dropout at tick 20 (20 ticks done, 80 remaining)
        arrays.wake(fid, 21);
        let _ = arrays.drain_due(21);
        arrays.clear_scheduled_wake(fid);
        arrays.clear_scheduled_wake(fid);
        arrays.set_remaining_ticks_in_cycle(fid, 80);

        // First restore at tick 50
        arrays.wake(fid, 51);
        let _ = arrays.drain_due(51);
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 130); // 50 + 80 = 130

        // Second dropout at tick 70 (20 more ticks done, 60 remaining)
        arrays.wake(fid, 71);
        let _ = arrays.drain_due(71);
        arrays.clear_scheduled_wake(fid);
        arrays.clear_scheduled_wake(fid);
        arrays.set_remaining_ticks_in_cycle(fid, 60);

        // Stale entry at tick 130 should be filtered
        let awake = arrays.drain_due(130);
        assert!(
            awake.is_empty(),
            "Stale wake at tick 130 should be filtered"
        );

        // Second restore at tick 200
        arrays.wake(fid, 201);
        let _ = arrays.drain_due(201);
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 260); // 200 + 60 = 260

        // Final completion at tick 260
        let awake = arrays.drain_due(260);
        assert_eq!(awake.len(), 1);
        assert_eq!(awake[0], fid);

        // Total active time: 20 + 20 + 60 = 100 ticks (matches ticks_per_cycle)
    }

    // === Batch Classification Tests ===

    #[test]
    fn classify_no_power() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 10);

        // Set up mid-cycle state but zero power
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 99);

        // True zero satisfaction -> NoPower
        let classification = arrays.classify_single(fid, 100, 0);
        assert_eq!(classification, FactoryBatchClassification::NoPower);
    }

    #[test]
    fn classify_partial_power_uses_mid_cycle() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 10);

        // Set up mid-cycle state with partial power
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 99);

        // Partial satisfaction (50%) -> MidCycle (power accounting handles accumulation)
        // At 50% satisfaction, tick_progress = 512 >> 10 = 0. These factories
        // go to mid_cycle for wake rescheduling based on remaining and satisfaction.
        let partial_classification = arrays.classify_single(fid, 100, POWER_SCALE / 2);
        assert_eq!(partial_classification, FactoryBatchClassification::MidCycle);

        // Even lower satisfaction (just above zero) -> still MidCycle
        let low_classification = arrays.classify_single(fid, 100, 1);
        assert_eq!(low_classification, FactoryBatchClassification::MidCycle);
    }

    #[test]
    fn classify_mid_cycle_without_fast_forward() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 10);

        // Set up mid-cycle state: remaining = 5, full power
        // No fast-forward needed, so goes to MidCycle for wake rescheduling
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 99); // Last computed was tick 99, now is tick 100

        let classification = arrays.classify_single(fid, 100, POWER_SCALE);
        assert_eq!(classification, FactoryBatchClassification::MidCycle);
    }

    #[test]
    fn has_output_space_checks_output_buffers() {
        let mut arrays = FactoryArrays::new();
        let mut buffers = ConnectionBufferArrays::new();

        let fid = arrays.add_from_config(
            FactoryConfig {
                recipe: Some(Recipe::new(
                    vec![],
                    vec![ItemBatch {
                        item_type: 1,
                        quantity: 1,
                    }],
                )),
                power_role: PowerRole::None,
                power_node_id: None,
                network_id: None,
            },
            10,
        );

        // Allocate output buffer with capacity 1
        let output_buf = buffers.allocate_output_item(1, 1, None);
        arrays.set_output_buffer_ids(fid, vec![output_buf]);

        // Empty buffer → has space
        assert!(arrays.has_output_space(fid, &buffers));

        // Fill buffer → no space
        buffers
            .get_mut(output_buf)
            .unwrap()
            .as_output_item_mut()
            .unwrap()
            .inc_item_count(1, 1);
        assert!(!arrays.has_output_space(fid, &buffers));
    }

    #[test]
    fn has_inputs_available_checks_input_buffers() {
        let mut arrays = FactoryArrays::new();
        let mut buffers = ConnectionBufferArrays::new();

        let fid = arrays.add_from_config(
            FactoryConfig {
                recipe: Some(Recipe::new(
                    vec![ItemBatch {
                        item_type: 1,
                        quantity: 2,
                    }],
                    vec![],
                )),
                power_role: PowerRole::None,
                power_node_id: None,
                network_id: None,
            },
            10,
        );

        let input_buf = buffers.allocate_input_item(20, Some(vec![1]));
        arrays.set_input_buffer_ids(fid, vec![input_buf]);

        // No inputs → false
        assert!(!arrays.has_inputs_available(fid, &buffers));

        // Add inputs → true
        buffers
            .get_mut(input_buf)
            .unwrap()
            .as_input_item_mut()
            .unwrap()
            .inc_item_count(1, 2);
        assert!(arrays.has_inputs_available(fid, &buffers));
    }

    #[test]
    fn batch_classification_ignores_is_awake_flag() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 10);

        // Set up mid-cycle state but factory is asleep
        // classify_batch doesn't check is_awake - caller is responsible for pre-filtering
        // (drain_due_factories clears is_awake before classify_batch is called)
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 99);
        arrays.clear_scheduled_wake(fid);

        let factory_ids = vec![fid];
        let result = arrays.classify_batch(&factory_ids, 100, |_| POWER_SCALE);

        // Factory is classified based on state, regardless of is_awake flag
        // With remaining=5 and full power, it's mid-cycle without fast-forward -> MidCycle
        assert_eq!(result.mid_cycle.len(), 1);
        assert_eq!(result.mid_cycle[0].0, fid);
        assert!(result.no_power.is_empty());
    }

    // === Batch Execution Tests ===

    #[test]
    fn reschedule_wakes_batch_reschedules_wakes() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid0 = sample_factory_legacy(&mut arrays, 10);
        let fid1 = sample_factory_legacy(&mut arrays, 10);

        // Set up mid-cycle state (power accounting has already updated remaining)
        arrays.set_remaining_ticks_in_cycle(fid0, 5);
        arrays.set_remaining_ticks_in_cycle(fid1, 3);
        arrays.wake(fid0, 100);
        arrays.wake(fid1, 100);

        let factories = vec![(fid0, POWER_SCALE), (fid1, POWER_SCALE)];
        arrays.reschedule_wakes_batch(&factories, 100);

        // Remaining should be UNCHANGED (power accounting already handled it)
        assert_eq!(arrays.remaining_ticks_in_cycle(fid0), 5);
        assert_eq!(arrays.remaining_ticks_in_cycle(fid1), 3);

        // Wakes scheduled at current_tick + remaining
        assert_eq!(arrays.get_wake_at_tick(fid0), 105);
        assert_eq!(arrays.get_wake_at_tick(fid1), 103);
    }

    #[test]
    fn clear_awake_batch_clears_all() {
        let mut arrays = FactoryArrays::new();
        let fid0 = sample_factory_legacy(&mut arrays, 10);
        let fid1 = sample_factory_legacy(&mut arrays, 10);

        // Factories start with wake at tick 1
        assert_eq!(arrays.get_wake_at_tick(fid0), 1);
        assert_eq!(arrays.get_wake_at_tick(fid1), 1);

        arrays.clear_awake_batch(&[fid0, fid1]);

        // Wakes cleared
        assert_eq!(arrays.get_wake_at_tick(fid0), TICK_NEVER);
        assert_eq!(arrays.get_wake_at_tick(fid1), TICK_NEVER);
    }

    // === Slice Accessor Tests ===

    #[test]
    fn slice_accessors_return_correct_data() {
        let mut arrays = FactoryArrays::new();
        let _fid0 = sample_factory_legacy(&mut arrays, 10);
        let fid1 = sample_factory_legacy(&mut arrays, 20);

        assert_eq!(arrays.remaining_ticks_slice().len(), 2);
        assert_eq!(arrays.wake_at_tick_slice().len(), 2);
        assert_eq!(arrays.last_computed_tick_slice().len(), 2);

        // Verify mutable access works
        arrays.remaining_ticks_slice_mut()[0] = 42;
        assert_eq!(arrays.remaining_ticks_in_cycle(FactoryId::new(0, 0)), 42);

        // wake() keeps earlier wake, so clear first then wake
        arrays.clear_scheduled_wake(fid1);
        arrays.wake(fid1, 100);
        assert_eq!(arrays.get_wake_at_tick(fid1), 100);
    }

    // =========================================================================
    // state() and progress() tests
    // =========================================================================

    #[test]
    fn state_returns_none_for_invalid_id() {
        let arrays = FactoryArrays::new();
        let invalid_id = FactoryId::new(999, 0);
        assert!(arrays.state(invalid_id).is_none());
        assert!(arrays.progress(invalid_id).is_none());
    }

    #[test]
    fn state_returns_correct_values() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 100);

        // Set remaining ticks to simulate mid-cycle
        arrays.set_remaining_ticks_in_cycle(fid, 25);

        let state = arrays.state(fid).expect("state should exist");
        assert_eq!(state.remaining_ticks, 25);
        assert_eq!(state.ticks_per_cycle, 100);
        assert!(!state.is_online); // Default is not online
    }

    #[test]
    fn progress_returns_correct_ratio() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory_legacy(&mut arrays, 100);

        // At start (remaining = ticks_per_cycle), progress should be 0
        arrays.set_remaining_ticks_in_cycle(fid, 100);
        let progress = arrays.progress(fid).expect("progress should exist");
        assert!((progress - 0.0).abs() < 0.001);

        // At halfway (remaining = 50), progress should be 0.5
        arrays.set_remaining_ticks_in_cycle(fid, 50);
        let progress = arrays.progress(fid).expect("progress should exist");
        assert!((progress - 0.5).abs() < 0.001);

        // At complete (remaining = 0), progress should be 1.0
        arrays.set_remaining_ticks_in_cycle(fid, 0);
        let progress = arrays.progress(fid).expect("progress should exist");
        assert!((progress - 1.0).abs() < 0.001);
    }

    #[test]
    fn factory_state_is_producing() {
        let state_idle = FactoryState {
            remaining_ticks: 0,
            ticks_per_cycle: 100,
            is_online: false,
        };
        assert!(!state_idle.is_producing());

        let state_mid_cycle = FactoryState {
            remaining_ticks: 50,
            ticks_per_cycle: 100,
            is_online: false,
        };
        assert!(state_mid_cycle.is_producing());

        let state_at_start = FactoryState {
            remaining_ticks: 100,
            ticks_per_cycle: 100,
            is_online: false,
        };
        // At cycle start (remaining == total), not considered "producing" yet
        assert!(!state_at_start.is_producing());
    }

    // =========================================================================
    // alive_factories() tests
    // =========================================================================

    #[test]
    fn alive_factories_empty() {
        let arrays = FactoryArrays::new();
        assert_eq!(arrays.alive_factories().count(), 0);
    }

    #[test]
    fn alive_factories_returns_all_alive() {
        let mut arrays = FactoryArrays::new();
        let fid0 = sample_factory_legacy(&mut arrays, 10);
        let fid1 = sample_factory_legacy(&mut arrays, 20);
        let fid2 = sample_factory_legacy(&mut arrays, 30);

        let alive: Vec<_> = arrays.alive_factories().collect();
        assert_eq!(alive.len(), 3);
        assert!(alive.contains(&fid0));
        assert!(alive.contains(&fid1));
        assert!(alive.contains(&fid2));
    }

    #[test]
    fn alive_factories_excludes_removed() {
        let mut arrays = FactoryArrays::new();
        let fid0 = sample_factory_legacy(&mut arrays, 10);
        let fid1 = sample_factory_legacy(&mut arrays, 20);
        let fid2 = sample_factory_legacy(&mut arrays, 30);

        // Remove the middle factory
        arrays.remove(fid1);

        let alive: Vec<_> = arrays.alive_factories().collect();
        assert_eq!(alive.len(), 2);
        assert!(alive.contains(&fid0));
        assert!(!alive.contains(&fid1)); // Should be excluded
        assert!(alive.contains(&fid2));
    }

    // =========================================================================
    // Brownout Tests (moved from tests/power/brownout.rs for pub(crate) access)
    // =========================================================================

    mod brownout {
        use super::*;
        use crate::logistics::{Buffer, ConnectionBufferId};
        use crate::power::PowerNetwork;
        use factory_types::PowerNetworkId;

        struct TestFixture {
            arrays: FactoryArrays,
            buffers: ConnectionBufferArrays,
        }

        impl TestFixture {
            fn new() -> Self {
                Self {
                    arrays: FactoryArrays::new(),
                    buffers: ConnectionBufferArrays::new(),
                }
            }
        }

        fn sample_factory(
            fixture: &mut TestFixture,
            ticks_per_cycle: Ticks,
        ) -> (FactoryId, ConnectionBufferId, ConnectionBufferId) {
            let config = FactoryConfig {
                recipe: Some(Recipe::new(
                    vec![ItemBatch {
                        item_type: INPUT_TYPE,
                        quantity: 2,
                    }],
                    vec![ItemBatch {
                        item_type: OUTPUT_TYPE,
                        quantity: 3,
                    }],
                )),
                power_role: PowerRole::None,
                power_node_id: None,
                network_id: None,
            };

            let fid = fixture.arrays.add_from_config(config, ticks_per_cycle);
            let input_buf = fixture.buffers.allocate_input_item(10, None);
            let output_buf = fixture.buffers.allocate_output_item(10, 3, None);
            fixture.arrays.set_input_buffer_ids(fid, vec![input_buf]);
            fixture.arrays.set_output_buffer_ids(fid, vec![output_buf]);
            (fid, input_buf, output_buf)
        }

        fn consumer_factory(
            fixture: &mut TestFixture,
            ticks_per_cycle: Ticks,
            watts: u64,
        ) -> (FactoryId, ConnectionBufferId, ConnectionBufferId) {
            let config = FactoryConfig {
                recipe: Some(Recipe::new(
                    vec![ItemBatch {
                        item_type: INPUT_TYPE,
                        quantity: 2,
                    }],
                    vec![ItemBatch {
                        item_type: OUTPUT_TYPE,
                        quantity: 3,
                    }],
                )),
                power_role: PowerRole::Consumer { watts },
                power_node_id: None,
                network_id: Some(PowerNetworkId(0)),
            };

            let fid = fixture.arrays.add_from_config(config, ticks_per_cycle);
            let input_buf = fixture.buffers.allocate_input_item(10, None);
            let output_buf = fixture.buffers.allocate_output_item(10, 3, None);
            fixture.arrays.set_input_buffer_ids(fid, vec![input_buf]);
            fixture.arrays.set_output_buffer_ids(fid, vec![output_buf]);
            (fid, input_buf, output_buf)
        }

        fn producer_factory(
            fixture: &mut TestFixture,
            ticks_per_cycle: Ticks,
            watts: u64,
        ) -> (FactoryId, ConnectionBufferId, ConnectionBufferId) {
            let config = FactoryConfig {
                recipe: Some(Recipe::new(
                    vec![ItemBatch {
                        item_type: INPUT_TYPE,
                        quantity: 2,
                    }],
                    vec![ItemBatch {
                        item_type: OUTPUT_TYPE,
                        quantity: 3,
                    }],
                )),
                power_role: PowerRole::Producer { watts },
                power_node_id: None,
                network_id: Some(PowerNetworkId(0)),
            };

            let fid = fixture.arrays.add_from_config(config, ticks_per_cycle);
            let input_buf = fixture.buffers.allocate_input_item(10, None);
            let output_buf = fixture.buffers.allocate_output_item(10, 3, None);
            fixture.arrays.set_input_buffer_ids(fid, vec![input_buf]);
            fixture.arrays.set_output_buffer_ids(fid, vec![output_buf]);
            (fid, input_buf, output_buf)
        }

        #[test]
        fn scales_factory_progress() {
            let mut fixture = TestFixture::new();
            let (fid, _, _) = sample_factory(&mut fixture, 100);

            fixture.arrays.set_remaining_ticks_in_cycle(fid, 80);
            fixture.arrays.mark_computed(fid, 0);
            fixture.arrays.wake(fid, 1);

            let power_delivered = 20 * (POWER_SCALE / 2);
            let _ = fixture.arrays.run_lazy(
                fid,
                20,
                POWER_SCALE / 2,
                power_delivered,
                &[],
                &mut fixture.buffers,
            );

            assert_eq!(
                fixture.arrays.remaining_ticks_in_cycle(fid),
                70,
                "At 50% power, 20 elapsed ticks should give 10 effective ticks of progress"
            );
        }

        #[test]
        fn truncation_at_low_elapsed() {
            let mut fixture = TestFixture::new();
            let (fid, _, _) = sample_factory(&mut fixture, 100);

            fixture.arrays.set_remaining_ticks_in_cycle(fid, 80);
            fixture.arrays.mark_computed(fid, 0);
            fixture.arrays.wake(fid, 1);

            let power_delivered = POWER_SCALE / 4;
            let _ = fixture.arrays.run_lazy(
                fid,
                1,
                POWER_SCALE / 4,
                power_delivered,
                &[],
                &mut fixture.buffers,
            );

            assert_eq!(
                fixture.arrays.remaining_ticks_in_cycle(fid),
                80,
                "At 25% power, 1 elapsed tick should give 0 effective ticks (truncation)"
            );
        }

        #[test]
        fn accumulates_over_elapsed_time() {
            let mut fixture = TestFixture::new();
            let (fid, _, _) = sample_factory(&mut fixture, 100);

            fixture.arrays.set_remaining_ticks_in_cycle(fid, 80);
            fixture.arrays.mark_computed(fid, 0);
            fixture.arrays.wake(fid, 1);

            let power_delivered = 4 * (POWER_SCALE / 4);
            let _ = fixture.arrays.run_lazy(
                fid,
                4,
                POWER_SCALE / 4,
                power_delivered,
                &[],
                &mut fixture.buffers,
            );

            assert_eq!(
                fixture.arrays.remaining_ticks_in_cycle(fid),
                79,
                "At 25% power, 4 elapsed ticks should give 1 effective tick"
            );
        }

        #[test]
        fn power_fluctuation_during_sleep_uses_accumulated_power() {
            let mut fixture = TestFixture::new();
            let (fid, _, _) = sample_factory(&mut fixture, 200);

            fixture.arrays.set_remaining_ticks_in_cycle(fid, 100);
            fixture.arrays.mark_computed(fid, 0);
            fixture.arrays.set_last_observed_power(fid, 0);
            fixture.arrays.wake(fid, 1);

            let power_delivered = 50 * POWER_SCALE + 50 * (POWER_SCALE / 2);
            assert_eq!(power_delivered, 76800);

            let current_satisfaction = POWER_SCALE / 2;
            let _ = fixture.arrays.run_lazy(
                fid,
                100,
                current_satisfaction,
                power_delivered,
                &[],
                &mut fixture.buffers,
            );

            assert_eq!(
                fixture.arrays.remaining_ticks_in_cycle(fid),
                25,
                "Factory should receive 75 effective ticks (accumulated from fluctuating power)"
            );
            assert_eq!(
                fixture.arrays.last_observed_power(fid),
                power_delivered,
                "last_observed_power should be updated to current network power_delivered"
            );
        }

        #[test]
        fn consumer_reports_online_when_starting_cycle() {
            let mut fixture = TestFixture::new();
            let network = PowerNetwork::new();
            let networks: Vec<&PowerNetwork> = vec![&network];

            let (fid, input_buf, _) = consumer_factory(&mut fixture, 10, 100);

            fixture
                .buffers
                .get_mut(input_buf)
                .unwrap()
                .as_input_item_mut()
                .unwrap()
                .buffer_push(INPUT_TYPE, 2);

            assert!(!fixture.arrays.is_online(fid));
            assert_eq!(network.online_consumption(), 0);

            fixture.arrays.wake(fid, 1);
            fixture.arrays.run_lazy(
                fid,
                1,
                POWER_SCALE,
                POWER_SCALE,
                &networks,
                &mut fixture.buffers,
            );

            assert!(
                fixture.arrays.is_online(fid),
                "consumer should be online after starting cycle"
            );
            assert_eq!(network.online_consumption(), 100);
        }

        #[test]
        fn consumer_reports_offline_when_going_idle() {
            let mut fixture = TestFixture::new();
            let network = PowerNetwork::new();
            let networks: Vec<&PowerNetwork> = vec![&network];

            let (fid, input_buf, _) = consumer_factory(&mut fixture, 1, 100);

            fixture
                .buffers
                .get_mut(input_buf)
                .unwrap()
                .as_input_item_mut()
                .unwrap()
                .buffer_push(INPUT_TYPE, 2);

            fixture.arrays.wake(fid, 1);
            fixture.arrays.run_lazy(
                fid,
                1,
                POWER_SCALE,
                POWER_SCALE,
                &networks,
                &mut fixture.buffers,
            );
            assert!(fixture.arrays.is_online(fid));
            assert_eq!(network.online_consumption(), 100);

            fixture.arrays.run_lazy(
                fid,
                2,
                POWER_SCALE,
                2 * POWER_SCALE,
                &networks,
                &mut fixture.buffers,
            );
            assert!(fixture.arrays.is_online(fid));

            fixture.arrays.run_lazy(
                fid,
                3,
                POWER_SCALE,
                3 * POWER_SCALE,
                &networks,
                &mut fixture.buffers,
            );

            assert!(!fixture.arrays.is_online(fid));
            assert_eq!(network.online_consumption(), 0);
        }

        #[test]
        fn producer_reports_offline_when_going_idle() {
            let mut fixture = TestFixture::new();
            let network = PowerNetwork::new();
            let networks: Vec<&PowerNetwork> = vec![&network];

            let (fid, input_buf, _) = producer_factory(&mut fixture, 1, 500);

            fixture
                .buffers
                .get_mut(input_buf)
                .unwrap()
                .as_input_item_mut()
                .unwrap()
                .buffer_push(INPUT_TYPE, 2);

            fixture.arrays.wake(fid, 1);
            fixture.arrays.run_lazy(
                fid,
                1,
                POWER_SCALE,
                POWER_SCALE,
                &networks,
                &mut fixture.buffers,
            );
            assert!(fixture.arrays.is_online(fid));
            assert_eq!(network.online_fuel_capacity(), 500);

            fixture.arrays.run_lazy(
                fid,
                2,
                POWER_SCALE,
                2 * POWER_SCALE,
                &networks,
                &mut fixture.buffers,
            );
            assert!(fixture.arrays.is_online(fid));

            fixture.arrays.run_lazy(
                fid,
                3,
                POWER_SCALE,
                3 * POWER_SCALE,
                &networks,
                &mut fixture.buffers,
            );

            assert!(!fixture.arrays.is_online(fid));
            assert_eq!(network.online_fuel_capacity(), 0);
        }
    }

    // =========================================================================
    // Batch Execution Tests (moved from tests/production/factory_arrays.rs)
    // =========================================================================

    mod batch_execution {
        use super::*;

        #[test]
        fn classification_groups_mid_cycle() {
            let mut arrays = FactoryArrays::new();
            let mut buffers = ConnectionBufferArrays::new();

            let fid0 = sample_factory_with_buffers(&mut arrays, &mut buffers, 10);
            let fid1 = sample_factory_with_buffers(&mut arrays, &mut buffers, 10);

            arrays.set_remaining_ticks_in_cycle(fid0, 5);
            arrays.mark_computed(fid0, 99);
            arrays.wake(fid0, 100);

            arrays.set_remaining_ticks_in_cycle(fid1, 3);
            arrays.mark_computed(fid1, 99);
            arrays.wake(fid1, 100);

            let factory_ids = vec![fid0, fid1];
            let result =
                arrays.classify_batch(
                    &factory_ids,
                    100,
                    |fid| {
                        if fid == fid0 { POWER_SCALE } else { 0 }
                    },
                );

            assert_eq!(result.mid_cycle.len(), 1);
            assert_eq!(result.mid_cycle[0].0, fid0);
            assert_eq!(result.no_power.len(), 1);
            assert_eq!(result.no_power[0], fid1);
        }

        #[test]
        fn emit_outputs_batch_emits_outputs() {
            let mut arrays = FactoryArrays::new();
            let mut buffers = ConnectionBufferArrays::new();
            let fid = sample_factory_legacy(&mut arrays, 10);

            let output_buffer_id = buffers.allocate_output_item(20, 1, None);
            arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

            arrays.set_remaining_ticks_in_cycle(fid, 1);
            arrays.wake(fid, 100);

            let produced = arrays.emit_outputs_batch(&[fid], 100, &mut buffers);

            assert_eq!(produced.len(), 1);
            assert_eq!(produced[0], fid);
            assert_eq!(arrays.remaining_ticks_in_cycle(fid), 0);

            let output_buffer = buffers
                .get(output_buffer_id)
                .unwrap()
                .as_output_item()
                .unwrap();
            assert_eq!(output_buffer.buffered_item_count(), 3);
        }

        #[test]
        fn consume_start_batch_consumes_inputs() {
            let mut arrays = FactoryArrays::new();
            let mut buffers = ConnectionBufferArrays::new();
            let fid = sample_factory_legacy(&mut arrays, 5);

            let input_buffer_id = buffers.allocate_input_item(20, Some(vec![INPUT_TYPE]));
            let output_buffer_id = buffers.allocate_output_item(20, 1, None);
            arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
            arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

            arrays.set_remaining_ticks_in_cycle(fid, 0);
            arrays.wake(fid, 100);
            buffers
                .get_mut(input_buffer_id)
                .unwrap()
                .as_input_item_mut()
                .unwrap()
                .inc_item_count(INPUT_TYPE, 2);

            let started = arrays.consume_start_batch(&[fid], 100, &mut buffers);

            assert_eq!(started.len(), 1);
            assert_eq!(started[0], fid);

            let input_buffer = buffers
                .get(input_buffer_id)
                .unwrap()
                .as_input_item()
                .unwrap();
            assert_eq!(input_buffer.buffered_item_count(), 0);
            assert_eq!(arrays.remaining_ticks_in_cycle(fid), 5);
            assert_eq!(arrays.get_wake_at_tick(fid), 105);
        }

        #[test]
        fn consume_start_batch_one_tick_cycle() {
            let mut arrays = FactoryArrays::new();
            let mut buffers = ConnectionBufferArrays::new();
            let fid = sample_factory_legacy(&mut arrays, 1);

            let input_buffer_id = buffers.allocate_input_item(20, Some(vec![INPUT_TYPE]));
            let output_buffer_id = buffers.allocate_output_item(20, 1, None);
            arrays.set_input_buffer_ids(fid, vec![input_buffer_id]);
            arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

            arrays.set_remaining_ticks_in_cycle(fid, 0);
            arrays.wake(fid, 100);
            buffers
                .get_mut(input_buffer_id)
                .unwrap()
                .as_input_item_mut()
                .unwrap()
                .inc_item_count(INPUT_TYPE, 2);

            let started = arrays.consume_start_batch(&[fid], 100, &mut buffers);

            assert_eq!(started.len(), 1);
            assert_eq!(started[0], fid);
            assert_eq!(arrays.remaining_ticks_in_cycle(fid), 1);

            let output_buffer = buffers
                .get(output_buffer_id)
                .unwrap()
                .as_output_item()
                .unwrap();
            assert_eq!(output_buffer.buffered_item_count(), 0);
            assert_eq!(arrays.get_wake_at_tick(fid), 101);
        }

        /// Helper: creates a factory with buffers attached.
        fn sample_factory_with_buffers(
            arrays: &mut FactoryArrays,
            buffers: &mut ConnectionBufferArrays,
            ticks_per_cycle: Ticks,
        ) -> FactoryId {
            let fid = sample_factory_legacy(arrays, ticks_per_cycle);
            let input_buf = buffers.allocate_input_item(10, None);
            let output_buf = buffers.allocate_output_item(10, 3, None);
            arrays.set_input_buffer_ids(fid, vec![input_buf]);
            arrays.set_output_buffer_ids(fid, vec![output_buf]);
            fid
        }
    }

    // =========================================================================
    // Recipe Change Mid-Cycle Test (moved from tests/production/recipe_change.rs)
    // =========================================================================

    #[test]
    fn mid_cycle_resets_progress_on_recipe_change() {
        let mut buffers = ConnectionBufferArrays::new();
        let mut factory_arrays = FactoryArrays::new();
        let buffer_params = BufferParams::default();

        let config = FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: INPUT_TYPE,
                    quantity: 1,
                }],
                vec![ItemBatch {
                    item_type: OUTPUT_TYPE,
                    quantity: 1,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
        };

        // Allocate buffers manually (matching the original test's create_factory helper)
        let factory_id = factory_arrays.add_from_config(config.clone(), 100);
        let input_buf =
            buffers.allocate_input_item(buffer_params.item_limit, Some(vec![INPUT_TYPE]));
        let output_buf = buffers.allocate_output_item(
            buffer_params.item_limit,
            buffer_params.output_stack_size,
            Some(vec![OUTPUT_TYPE]),
        );
        factory_arrays.set_input_buffer_ids(factory_id, vec![input_buf]);
        factory_arrays.set_output_buffer_ids(factory_id, vec![output_buf]);

        // Simulate mid-cycle by setting remaining ticks
        factory_arrays.set_remaining_ticks_in_cycle(factory_id, 50);

        // Change recipe
        let result = factory_arrays
            .change_recipe(factory_id, config, 100, &mut buffers, buffer_params)
            .unwrap();

        assert!(result.displaced_inputs.is_empty());

        // Verify cycle was reset
        assert_eq!(factory_arrays.remaining_ticks_in_cycle(factory_id), 0);
    }
}
