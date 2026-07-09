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
//! - **`PowerRole::producer(power)`**: Generates power, runs at full speed always
//! - **`PowerRole::consumer(power)`**: Requires power from a network
//!   - With `network_id = Some(id)`: Runs at speed determined by network satisfaction
//!   - With `network_id = None`: NoPower status, factory is idle (no progress)
//!
//! Consumer factories:
//! - Must have a `network_id` to receive power (attach via `Universe::attach_to_power_node`)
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
//! let config = FactoryConfig::with_recipe(
//!     vec![ItemBatch { item_type: 1, quantity: 1 }],  // 1 ore
//!     vec![ItemBatch { item_type: 2, quantity: 1 }],  // 1 ingot
//! );
//!
//! let factory_id = factory_arrays.add_from_config(config, 100);
//! ```
//!
//! ## Creating a Powered Factory
//!
//! ```ignore
//! use factory_core::production::{FactoryArrays, FactoryConfig};
//! use factory_types::{ItemBatch, PowerNetworkId, PowerRole};
//!
//! let mut factory_arrays = FactoryArrays::new();
//!
//! // Create a powered constructor: 2 iron → 1 frame, 40 ticks, 4 MW
//! let config = FactoryConfig::with_recipe_and_power(
//!     vec![ItemBatch { item_type: 1, quantity: 2 }],
//!     vec![ItemBatch { item_type: 3, quantity: 1 }],
//!     PowerRole::Consumer { power: 4_000_000 },
//!     Some(PowerNetworkId::new(0, 0)),
//! );
//!
//! let factory_id = factory_arrays.add_from_config(config, 40);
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
//! let config = FactoryConfig::with_recipe(
//!     vec![
//!         ItemBatch { item_type: 1, quantity: 2 },  // Iron plate
//!         ItemBatch { item_type: 2, quantity: 1 },  // Copper wire
//!     ],
//!     vec![
//!         ItemBatch { item_type: 3, quantity: 1 },  // Circuit
//!     ],
//! );
//!
//! let factory_id = factory_arrays.add_from_config(config, 60);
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
//! factory_arrays.set_input_buffer_ids(factory_id, &[input_buf_id]);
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
//! The `Universe` orchestrates power distribution before segment execution:
//! 1. Power networks generate energy
//! 2. Energy distributed to segments (into power buffers)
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

use crate::fluid::{FactoryFluidBufferInfo, FluidBuffers};
use crate::logistics::ConnectionBufferArrays;
use crate::logistics::buffer::{BufferFilter, BufferSlotInfo};
use crate::logistics::config::{SlotLimitConfig, SlotLimitConfigRegistry};
use crate::power::{POWER_SCALE, POWER_SHIFT, PowerNetwork};
use crate::utils::FlatVecMap;
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::{TombstonedArrays, WakeableArrays};
use factory_types::{
    CompactFluidVolume, ConnectionBufferId, FactoryGeneration, FactoryId, FluidBatch,
    FluidConsumerId, FluidNetworkId, FluidProducerId, FluidRequirement, FluidType, FluidVolume,
    ItemBatch, ItemType, PowerNetworkId, PowerNodeId, PowerRole, ResearchContribution,
    SlotLimitConfigId, TICK_NEVER, Ticks,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;

/// A factory's production recipe - what it consumes and produces per cycle.
///
/// This is separated from `FactoryConfig` to allow factories to exist without
/// a recipe (idle state). Empty recipes (no inputs, no outputs) are distinct
/// from "no recipe" - empty recipes allow factories to run freely.
#[derive(Debug, Clone, PartialEq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct Recipe {
    /// Items consumed per production cycle.
    pub input_requirements: Vec<ItemBatch>,
    /// Items produced per production cycle.
    pub output_products: Vec<ItemBatch>,
    /// Fluids consumed per production cycle.
    pub fluid_inputs: Vec<FluidBatch>,
    /// Fluids produced per production cycle.
    pub fluid_outputs: Vec<FluidBatch>,
    /// Research points contributed when a factory completes a production cycle.
    pub research_contributions: Vec<ResearchContribution>,
}

impl Recipe {
    /// Asserts that no batch in the recipe has a zero quantity/volume.
    fn assert_non_zero_quantities(
        input_requirements: &[ItemBatch],
        output_products: &[ItemBatch],
        fluid_inputs: &[FluidBatch],
        fluid_outputs: &[FluidBatch],
    ) {
        for (i, b) in input_requirements.iter().enumerate() {
            assert!(b.quantity > 0, "input_requirements[{i}] has zero quantity");
        }
        for (i, b) in output_products.iter().enumerate() {
            assert!(b.quantity > 0, "output_products[{i}] has zero quantity");
        }
        for (i, b) in fluid_inputs.iter().enumerate() {
            assert!(
                b.volume_per_cycle > 0,
                "fluid_inputs[{i}] has zero volume_per_cycle"
            );
        }
        for (i, b) in fluid_outputs.iter().enumerate() {
            assert!(
                b.volume_per_cycle > 0,
                "fluid_outputs[{i}] has zero volume_per_cycle"
            );
        }
    }

    /// Asserts that no item type appears more than once in the given batch list.
    ///
    /// Under typed ports, each recipe slot maps 1:1 to a buffer with a unique
    /// item type. Duplicate types are always a programmer error.
    pub(crate) fn assert_unique_item_types(batches: &[ItemBatch], label: &str) {
        for (i, a) in batches.iter().enumerate() {
            for b in &batches[i + 1..] {
                assert!(
                    a.item_type != b.item_type,
                    "recipe {label} contains duplicate item type {}",
                    a.item_type,
                );
            }
        }
    }

    /// Creates a new recipe with the given solid item inputs and outputs.
    ///
    /// Fluid inputs/outputs default to empty. Use [`Recipe::with_fluids`] for
    /// recipes that also require fluids.
    ///
    /// # Panics
    ///
    /// Panics if any batch has zero quantity.
    /// Panics if `input_requirements` or `output_products` contain duplicate
    /// item types.
    pub fn new(input_requirements: Vec<ItemBatch>, output_products: Vec<ItemBatch>) -> Self {
        Self::assert_non_zero_quantities(&input_requirements, &output_products, &[], &[]);
        Self::assert_unique_item_types(&input_requirements, "input_requirements");
        Self::assert_unique_item_types(&output_products, "output_products");
        Self {
            input_requirements,
            output_products,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contributions: Vec::new(),
        }
    }

    /// Creates a recipe with both solid item and fluid requirements.
    ///
    /// # Panics
    ///
    /// Panics if any batch has zero quantity.
    /// Panics if `input_requirements` or `output_products` contain duplicate
    /// item types.
    pub fn with_fluids(
        input_requirements: Vec<ItemBatch>,
        output_products: Vec<ItemBatch>,
        fluid_inputs: Vec<FluidBatch>,
        fluid_outputs: Vec<FluidBatch>,
    ) -> Self {
        Self::assert_non_zero_quantities(
            &input_requirements,
            &output_products,
            &fluid_inputs,
            &fluid_outputs,
        );
        Self::assert_unique_item_types(&input_requirements, "input_requirements");
        Self::assert_unique_item_types(&output_products, "output_products");
        Self {
            input_requirements,
            output_products,
            fluid_inputs,
            fluid_outputs,
            research_contributions: Vec::new(),
        }
    }

    /// Returns a new recipe with the given research contributions.
    pub fn with_research(mut self, contributions: Vec<ResearchContribution>) -> Self {
        self.research_contributions = contributions;
        self
    }

    /// Returns true if this is an "empty" recipe (no solid or fluid inputs/outputs).
    /// Empty recipes allow factories to run freely without consuming or producing.
    pub fn is_empty(&self) -> bool {
        self.input_requirements.is_empty()
            && self.output_products.is_empty()
            && self.fluid_inputs.is_empty()
            && self.fluid_outputs.is_empty()
    }
}

/// Immutable configuration data for a factory.
/// Separated from hot execution state for cache efficiency in SoA layouts.
///
/// `Default` is derived so that `FactoryArrays::remove` can swap in
/// `FactoryConfig::default()` on tombstone, freeing every heap-owning
/// field in one step. Any future heap-owning field added here is
/// automatically cleared on removal.
#[derive(Debug, Clone, Default, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FactoryConfig {
    /// The production recipe. `None` means factory is idle (no recipe set).
    /// This is distinct from an empty recipe, which allows the factory to run.
    pub recipe: Option<Recipe>,
    /// How this factory interacts with the power network.
    ///
    /// - `PowerRole::None`: Unpowered, runs at full speed
    /// - `PowerRole::Consumer { power }`: Consumes power, scales with satisfaction
    /// - `PowerRole::Producer { power }`: Produces power while mid-cycle
    ///
    /// The power role is preserved even when the factory has no recipe.
    pub power_role: PowerRole,
    /// Power node this factory attaches to.
    /// When the segment is added to the Universe, the factory is automatically
    /// attached to this power node.
    pub power_node_id: Option<PowerNodeId>,
    /// Power network this factory belongs to.
    /// This is an internal field set by the Universe when the factory is attached
    /// to a power node. Used for runtime satisfaction lookup.
    pub network_id: Option<PowerNetworkId>,
    /// Fluid inputs consumed per production cycle.
    /// Each entry specifies a fluid type, volume per cycle, buffer capacity,
    /// and which fluid network to draw from.
    pub fluid_inputs: Vec<FluidRequirement>,
    /// Fluid outputs produced per production cycle.
    /// Each entry specifies a fluid type, volume per cycle, buffer capacity,
    /// and which fluid network to deposit into.
    pub fluid_outputs: Vec<FluidRequirement>,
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
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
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
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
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

    /// Returns the research contributions for this factory's recipe.
    /// Returns an empty slice if no recipe is set.
    pub fn research_contributions(&self) -> &[ResearchContribution] {
        self.recipe
            .as_ref()
            .map_or(&[], |r| &r.research_contributions)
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

/// Result of resizing a factory's buffers.
///
/// Contains displaced items from removed buffers and the IDs of removed/new buffers.
/// Buffer resize is independent of recipe — use `set_recipe` separately.
#[derive(Debug, Clone, Default)]
pub struct BufferResizeResult {
    /// Items displaced from removed input buffers.
    pub displaced_inputs: Vec<DisplacedStack>,
    /// Items displaced from removed output buffers.
    pub displaced_outputs: Vec<DisplacedStack>,
    /// Input buffer IDs that were removed (shrinking).
    /// Caller should disconnect any belts connected to these.
    pub removed_inputs: Vec<ConnectionBufferId>,
    /// Output buffer IDs that were removed (shrinking).
    /// Caller should disconnect any belts connected to these.
    pub removed_outputs: Vec<ConnectionBufferId>,
    /// New input buffer IDs allocated (growing).
    pub new_input_buffers: Vec<ConnectionBufferId>,
    /// New output buffer IDs allocated (growing).
    pub new_output_buffers: Vec<ConnectionBufferId>,
}

/// Result of resizing a factory's fluid buffers.
///
/// Contains displaced fluid from removed buffers and the IDs of removed/new buffers.
/// Fluid buffer resize is independent of recipe — use `set_recipe` separately.
#[derive(Debug, Clone, Default)]
pub struct FluidBufferResizeResult {
    /// Fluid displaced from removed consumer buffers.
    pub displaced_consumers: Vec<DisplacedFluid>,
    /// Fluid displaced from removed producer buffers.
    pub displaced_producers: Vec<DisplacedFluid>,
    /// Consumer buffer IDs that were removed (shrinking).
    pub removed_consumers: Vec<FluidConsumerId>,
    /// Producer buffer IDs that were removed (shrinking).
    pub removed_producers: Vec<FluidProducerId>,
    /// (consumer, network) pairs for removed consumers that were attached.
    /// Used by the caller to clean up FluidNetwork membership lists.
    pub removed_consumer_networks: Vec<(FluidConsumerId, FluidNetworkId)>,
    /// (producer, network, vpc-at-removal) for removed producers that were
    /// attached. Used by the caller to clean up FluidNetwork membership
    /// lists AND to shed the removed row's `pool_capacity` contribution
    /// (attach registered its then-current vpc; a shrink that only removed
    /// membership left capacity overstated — #229).
    pub removed_producer_networks: Vec<(FluidProducerId, FluidNetworkId, CompactFluidVolume)>,
    /// New consumer buffer IDs allocated (growing).
    pub new_consumers: Vec<FluidConsumerId>,
    /// New producer buffer IDs allocated (growing).
    pub new_producers: Vec<FluidProducerId>,
}

/// A stack of items displaced from a buffer during recipe change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DisplacedStack {
    /// The type of items that were displaced.
    pub item_type: ItemType,
    /// The number of items displaced.
    pub count: u16,
    /// The buffer ID this came from.
    pub buffer_id: ConnectionBufferId,
}

/// Which buffer a displaced fluid came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisplacedFluidSource {
    Consumer(FluidConsumerId),
    Producer(FluidProducerId),
}

/// Fluid displaced from a buffer during resize or recipe change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DisplacedFluid {
    /// The type of fluid that was displaced.
    pub fluid_type: FluidType,
    /// The volume of fluid displaced.
    pub volume: FluidVolume,
    /// The buffer this fluid came from.
    pub source: DisplacedFluidSource,
}

/// Result of setting or changing a recipe on a factory.
///
/// Contains items displaced from buffers whose filter changed due to the new recipe.
#[derive(Debug, Clone, Default)]
pub struct SetRecipeResult {
    /// Items displaced from input buffers (filter changed, incompatible items).
    pub displaced_inputs: Vec<DisplacedStack>,
    /// Items displaced from output buffers (filter changed, incompatible items).
    pub displaced_outputs: Vec<DisplacedStack>,
    /// Fluid displaced from consumer buffers (type changed or buffer deactivated).
    pub displaced_fluid_inputs: Vec<DisplacedFluid>,
    /// Fluid displaced from producer buffers (type changed or buffer deactivated).
    pub displaced_fluid_outputs: Vec<DisplacedFluid>,
    /// *Attached* producer rows whose `volume_per_cycle` changed with the
    /// recipe: `(network, old_vpc, new_vpc)`, `old != new`. Producer attach
    /// registers the then-current vpc into the network's `pool_capacity`
    /// (the "a producer's output buffer is its one-cycle tank" rationale),
    /// so the apply wrapper must adjust `pool_capacity` by these deltas or
    /// the stored value goes stale (#229). Covers in-place rewrites,
    /// reactivations (`old == 0`), and deactivations (`new == 0`).
    /// `FactoryArrays` cannot apply them itself — it has no access to
    /// `fluid_networks`.
    pub attached_producer_vpc_deltas: Vec<(FluidNetworkId, CompactFluidVolume, CompactFluidVolume)>,
}

/// Error returned when modifying a factory's recipe or buffers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecipeChangeError {
    /// The factory ID is invalid (wrong generation or out of range).
    InvalidFactory,
    /// Tried to clear a recipe on a factory that has no recipe.
    NoRecipeToChange,
    /// Factory does not have enough input buffers for this recipe.
    InsufficientInputBuffers {
        /// Number of input buffers the factory currently has.
        have: usize,
        /// Number of input buffers the recipe requires.
        need: usize,
    },
    /// Factory does not have enough output buffers for this recipe.
    InsufficientOutputBuffers {
        /// Number of output buffers the factory currently has.
        have: usize,
        /// Number of output buffers the recipe requires.
        need: usize,
    },
    /// Factory does not have enough fluid consumer buffers for this recipe.
    InsufficientFluidConsumerBuffers {
        /// Number of fluid consumer buffers the factory currently has.
        have: usize,
        /// Number of fluid consumer buffers the recipe requires.
        need: usize,
    },
    /// Factory does not have enough fluid producer buffers for this recipe.
    InsufficientFluidProducerBuffers {
        /// Number of fluid producer buffers the factory currently has.
        have: usize,
        /// Number of fluid producer buffers the recipe requires.
        need: usize,
    },
    /// `ticks_per_cycle` must be >= 1.
    ZeroTicksPerCycle,
    /// A recipe batch has zero quantity — every input/output must produce or consume at least 1.
    ZeroQuantity {
        /// Which batch list: "input_requirements", "output_products", "fluid_inputs", or "fluid_outputs".
        batch_kind: &'static str,
        /// The slot index within that batch list.
        slot: usize,
    },
    /// Cannot shrink buffers below what the active recipe requires.
    ///
    /// Clear or change the recipe first, then resize.
    ResizeBelowActiveRecipe {
        /// Which buffer kind: "input", "output", "fluid consumer", "fluid producer".
        buffer_kind: &'static str,
        /// The target count requested.
        target: usize,
        /// The minimum count the active recipe requires.
        recipe_requires: usize,
    },
}

impl std::fmt::Display for RecipeChangeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidFactory => write!(f, "invalid factory ID"),
            Self::NoRecipeToChange => {
                write!(f, "factory has no recipe to clear")
            }
            Self::InsufficientInputBuffers { have, need } => {
                write!(f, "insufficient input buffers: have {have}, need {need}")
            }
            Self::InsufficientOutputBuffers { have, need } => {
                write!(f, "insufficient output buffers: have {have}, need {need}")
            }
            Self::InsufficientFluidConsumerBuffers { have, need } => {
                write!(
                    f,
                    "insufficient fluid consumer buffers: have {have}, need {need}"
                )
            }
            Self::InsufficientFluidProducerBuffers { have, need } => {
                write!(
                    f,
                    "insufficient fluid producer buffers: have {have}, need {need}"
                )
            }
            Self::ZeroTicksPerCycle => write!(f, "ticks_per_cycle must be >= 1"),
            Self::ZeroQuantity { batch_kind, slot } => {
                write!(f, "recipe {batch_kind}[{slot}] has zero quantity")
            }
            Self::ResizeBelowActiveRecipe {
                buffer_kind,
                target,
                recipe_requires,
            } => {
                write!(
                    f,
                    "cannot shrink {buffer_kind} buffers to {target}: active recipe requires {recipe_requires}"
                )
            }
        }
    }
}

impl std::error::Error for RecipeChangeError {}

/// Parameters for creating new buffers when a recipe needs more slots.
#[derive(Debug, Clone, Copy, Default)]
pub struct BufferParams {
    /// Output stack size override for output buffers.
    /// `Some(n)` = local override; `None` = use global `StackSizeConfig`.
    pub output_stack_size: Option<u16>,
}

/// Configuration for buffer allocation when creating a factory.
///
/// Factories own their internal buffers based on recipe requirements.
/// Belts connect to these existing buffers rather than creating new ones.
#[derive(Debug, Clone, Copy)]
pub struct FactoryBufferConfig {
    /// Slot limit config ID for buffer item limits.
    pub slot_limit_config_id: SlotLimitConfigId,
    /// Stack size override for output buffers.
    /// `Some(n)` = local override; `None` = use global `StackSizeConfig`.
    pub output_stack_size: Option<u16>,
}

impl FactoryBufferConfig {
    /// Creates buffer config with the given slot limit config and optional output stack size.
    pub fn new(slot_limit_config_id: SlotLimitConfigId, output_stack_size: Option<u16>) -> Self {
        Self {
            slot_limit_config_id,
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
    pub remaining_ticks: u16,
    /// Total ticks for one complete production cycle.
    pub ticks_per_cycle: u16,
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
    pub remaining_ticks: u16,
    /// Total ticks for one complete production cycle.
    pub ticks_per_cycle: u16,
    /// Production progress as a ratio in [0.0, 1.0].
    pub progress: f32,
    /// Whether this factory is currently mid-cycle and participating in power network.
    /// For producers: contributing to network capacity. For consumers: drawing from network.
    pub is_online: bool,
    /// Power satisfaction ratio (0-1024 scale, where 1024 = 100%).
    /// For unpowered factories, this is always 1024.
    pub power_satisfaction: u64,
}

/// Identifies a factory buffer by direction and port index.
///
/// Port indices match recipe slot ordering: port 0 = first recipe input/output.
/// Use this instead of [`ConnectionBufferId`] to address factory buffers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum FactoryBufferPort {
    /// Input buffer at the given index (matches recipe input slot ordering).
    Input(usize),
    /// Output buffer at the given index (matches recipe output slot ordering).
    Output(usize),
}

/// Per-buffer view of a factory's input and output connections.
///
/// Provides detailed per-slot information including filters,
/// current contents, and capacity for each buffer slot.
///
/// Buffer ordering matches recipe slot ordering: `inputs[0]` corresponds to
/// recipe input requirement 0, etc. Use [`FactoryBufferPort::Input`] or
/// [`FactoryBufferPort::Output`] to address specific slots.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FactoryBufferInfo {
    /// Per-slot info for each input buffer (ordered by recipe slot index).
    pub inputs: Vec<BufferSlotInfo>,
    /// Per-slot info for each output buffer (ordered by recipe slot index).
    pub outputs: Vec<BufferSlotInfo>,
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

/// Bespoke tombstoned SoA for factory hot-path execution data: per-tick
/// iteration over narrow `u16` `FactoryId` keys with a `PackedBitmap` liveness
/// bitmap and parallel `Vec` columns (cache-friendly; DenseMap/BTreeMap lose
/// here because hot-path iteration wants flat Vec layout and narrow keys).
/// Indexed by FactoryId (dense indices within segment).
///
/// ## Slot lifecycle invariants
///
/// `FactoryId` is a narrow `u16` slot index; the per-slot
/// `generations: Vec<FactoryGeneration>` sidecar lives inside this struct and is consulted
/// only at wire ingress via `Universe::validate_factory_ref`.
/// Internal `is_valid` checks are pure liveness
/// (`is_alive.get(idx)`).
///
/// The `add`, `remove`, and `tombstone` methods are the only sanctioned
/// slot-lifecycle mutators and must honor the atomicity contract documented
/// in `crates/factory-core/src/utils/soa_lifecycle.rs` — a stale
/// `wake_at_tick` entry from a prior occupant would otherwise wake the new
/// occupant on the wrong schedule, breaking determinism.
///
/// All cache structures that embed `FactoryId` (execution_order,
/// batch_schedule, factory_completing_scratch, factory_to_{upstream,
/// downstream}_belts) are rebuilt on `Segment::order_dirty`. New scratch
/// fields that hold `FactoryId` must either be rebuilt on `order_dirty` or
/// documented here as an exception.
#[derive(Debug, Default, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FactoryArrays {
    // === TOMBSTONE TRACKING ===
    /// Whether each slot is alive (not removed). Used for validity checks.
    is_alive: PackedBitmap,
    /// Generation counter per slot. Incremented on removal for ABA protection.
    generations: Vec<FactoryGeneration>,
    /// Number of dead (tombstoned) slots. Used to trigger compaction.
    dead_count: usize,
    /// Min-first set of reusable slot indices (from removed factories).
    free_list: BTreeSet<u16>,

    // === HOT PATH (every tick) ===
    /// Scheduled wake tick - component runs when wake_at_tick <= current_tick.
    /// Uses TICK_NEVER (u64::MAX) to indicate no wake is scheduled.
    wake_at_tick: Vec<Ticks>,
    /// Remaining ticks until cycle completes (fast-forward capable).
    /// Bounded by `ticks_per_cycle_stored` (u16), so u16 is sufficient.
    remaining_ticks_in_cycle: Vec<u16>,
    /// Last computed tick - for lazy fast-forward
    last_computed_tick: Vec<Ticks>,

    // === WARM PATH (cycle start/complete) ===
    /// Full ticks_per_cycle value for each factory (u16: max 65535 ticks ≈ 34 min at 32 TPS).
    /// At cycle start, we use `ticks_per_cycle - 1` for remaining (accounting for
    /// the fact that emit and start happen on separate ticks normally).
    ticks_per_cycle_stored: Vec<u16>,
    /// Buffer IDs for input connections (into the shared ConnectionBufferArrays).
    /// Used for optimized endpoint resolution and future parallel execution.
    input_buffer_ids: FlatVecMap<ConnectionBufferId>,
    /// Buffer IDs for output connections (into the shared ConnectionBufferArrays).
    output_buffer_ids: FlatVecMap<ConnectionBufferId>,
    // === COLD PATH (construction, rarely accessed) ===
    /// Factory configurations (input requirements, output production, energy config)
    configs: Vec<FactoryConfig>,
    /// Slot limit config ID per factory (for buffer item limit resolution).
    slot_limit_config_ids: Vec<SlotLimitConfigId>,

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

    // === FLUID BUFFER IDS ===
    /// Fluid consumer buffer IDs per factory (indexes into segment's FluidBuffers).
    /// Ordered to match `FactoryConfig::fluid_inputs` — slot N maps to fluid_inputs[N].
    fluid_consumer_ids: FlatVecMap<FluidConsumerId>,
    /// Fluid producer buffer IDs per factory (indexes into segment's FluidBuffers).
    /// Ordered to match `FactoryConfig::fluid_outputs` — slot N maps to fluid_outputs[N].
    fluid_producer_ids: FlatVecMap<FluidProducerId>,

    // === OPTIMIZATION CACHES ===
    /// Reusable cache for grouping factories by network during fast-forward.
    /// Cleared and reused each tick to avoid repeated allocations.
    ///
    /// **BTreeMap** for deterministic iteration order on the tick path.
    /// `fast_forward_mid_cycle` iterates this map to apply batched power
    /// accounting and `last_computed_tick` updates — HashMap iteration would
    /// be seeded per-process and could desync lockstep peers. See commit
    /// c1075d4 for the project-wide policy.
    #[rkyv(with = rkyv::with::Skip)]
    network_groups_cache: std::collections::BTreeMap<usize, Vec<usize>>,
}

impl PartialEq for FactoryArrays {
    /// Compares logical SoA state. The `network_groups_cache` field is
    /// excluded: it is a per-tick reusable grouping buffer (cleared and
    /// rebuilt each call to `fast_forward_mid_cycle`) with no simulation
    /// meaning, and it is rkyv-skipped — including it here would make
    /// rkyv-round-tripped arrays compare unequal to the originals they
    /// came from.
    fn eq(&self, other: &Self) -> bool {
        self.is_alive == other.is_alive
            && self.generations == other.generations
            && self.dead_count == other.dead_count
            && self.free_list == other.free_list
            && self.wake_at_tick == other.wake_at_tick
            && self.remaining_ticks_in_cycle == other.remaining_ticks_in_cycle
            && self.last_computed_tick == other.last_computed_tick
            && self.ticks_per_cycle_stored == other.ticks_per_cycle_stored
            && self.input_buffer_ids == other.input_buffer_ids
            && self.output_buffer_ids == other.output_buffer_ids
            && self.configs == other.configs
            && self.slot_limit_config_ids == other.slot_limit_config_ids
            && self.last_observed_power == other.last_observed_power
            && self.is_online == other.is_online
            && self.fluid_consumer_ids == other.fluid_consumer_ids
            && self.fluid_producer_ids == other.fluid_producer_ids
    }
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
    fn add(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: u16,
        slot_limit_config_id: SlotLimitConfigId,
    ) -> FactoryId {
        assert!(
            ticks_per_cycle >= 1,
            "ticks_per_cycle must be >= 1, got {ticks_per_cycle}"
        );

        if let Some(reuse_idx) = self.free_list.pop_first() {
            // Reuse a tombstoned slot
            let idx = reuse_idx as usize;
            let generation = self.generations[idx].bumped();
            self.generations[idx] = generation;
            self.is_alive.set(idx);
            self.wake_at_tick[idx] = 1; // Schedule for tick 1
            self.remaining_ticks_in_cycle[idx] = 0;
            self.last_computed_tick[idx] = 0;
            self.ticks_per_cycle_stored[idx] = ticks_per_cycle;
            self.input_buffer_ids.clear_entity(idx);
            self.output_buffer_ids.clear_entity(idx);
            self.configs[idx] = config;
            self.slot_limit_config_ids[idx] = slot_limit_config_id;
            self.last_observed_power[idx] = 0;
            self.is_online[idx] = false;
            self.fluid_consumer_ids.clear_entity(idx);
            self.fluid_producer_ids.clear_entity(idx);
            self.dead_count -= 1;
            FactoryId::new(reuse_idx)
        } else {
            // Append new slot
            let idx = self.wake_at_tick.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "FactoryId space exhausted: append would mint the NONE sentinel"
            );
            let id = FactoryId::new(idx as u16);

            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(FactoryGeneration::ZERO);
            self.wake_at_tick.push(1); // Schedule for tick 1
            self.remaining_ticks_in_cycle.push(0);
            self.last_computed_tick.push(0);
            self.ticks_per_cycle_stored.push(ticks_per_cycle);
            self.input_buffer_ids.push_entity(&[]);
            self.output_buffer_ids.push_entity(&[]);
            self.configs.push(config);
            self.slot_limit_config_ids.push(slot_limit_config_id);
            self.last_observed_power.push(0);
            self.is_online.push(false);
            self.fluid_consumer_ids.push_entity(&[]);
            self.fluid_producer_ids.push_entity(&[]);
            id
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

    // === Tombstone Methods ===
    // Note: is_valid(), dead_count(), alive_count() provided by TombstonedArrays trait
    // Note: wake(), clear_scheduled_wake(), get_wake_at_tick() provided by WakeableArrays trait

    /// Removes a factory, marking it as a tombstone.
    ///
    /// Returns `true` if the factory was removed, `false` if the ID was invalid.
    /// The slot will be reused by future `add()` calls.
    ///
    /// This method also clears the wake schedule, unlike the generic `mark_removed()`.
    /// Heap-owning parallel columns at `idx` are reset per the lifecycle
    /// contract in `soa_lifecycle.rs`: the four `FlatVecMap` buffer-id
    /// sidecars are cleared, and the `FactoryConfig` is swapped for
    /// `Default`, freeing `recipe`, `fluid_inputs`, `fluid_outputs`, and
    /// any future heap-owning config fields in one step.
    ///
    /// `tracking` (if `Some`) gets the factory's bit set in
    /// `factory_removed` so client cache pruning can observe the
    /// tombstone. Pass `None` for server-only builds that don't track
    /// cache state.
    pub fn remove(
        &mut self,
        id: FactoryId,
        tracking: Option<&mut crate::utils::CacheTracking>,
    ) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        self.wake_at_tick[idx] = TICK_NEVER;
        self.input_buffer_ids.clear_entity(idx);
        self.output_buffer_ids.clear_entity(idx);
        self.fluid_consumer_ids.clear_entity(idx);
        self.fluid_producer_ids.clear_entity(idx);
        self.configs[idx] = FactoryConfig::default();
        // After the early-return on `!is_valid`, `mark_removed` always
        // succeeds.
        self.mark_removed(id);
        if let Some(t) = tracking {
            t.mark_factory_removed(self.wake_at_tick.len(), id);
        }
        true
    }

    /// Returns the remaining ticks in cycle for a factory.
    #[inline]
    pub fn remaining_ticks_in_cycle(&self, id: FactoryId) -> u16 {
        self.remaining_ticks_in_cycle[id.idx()]
    }

    /// Sets the remaining ticks in cycle for a factory.
    #[inline]
    pub(crate) fn set_remaining_ticks_in_cycle(&mut self, id: FactoryId, ticks: u16) {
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

    /// Returns whether a factory is currently mid-cycle (online).
    ///
    /// Set to `true` when a factory starts a cycle and `false` when it
    /// completes or stalls. Used by both the power and fluid systems to
    /// track online/offline rate reporting.
    #[inline]
    pub(crate) fn is_online(&self, id: FactoryId) -> bool {
        self.is_online[id.idx()]
    }

    /// Sets whether a factory is currently mid-cycle (online).
    ///
    /// Called by both scalar and batched execution paths when factories
    /// transition between idle and active states.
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
    fn calculate_expected_ticks(remaining: u16, satisfaction: u64) -> Option<Ticks> {
        if satisfaction >= POWER_SCALE {
            Some(remaining as Ticks)
        } else if satisfaction > 0 {
            // Widen to u64 for intermediate math, saturate back to u32
            let expected = (remaining as u64 * POWER_SCALE).div_ceil(satisfaction);
            Some(expected.min(Ticks::MAX as u64) as Ticks)
        } else {
            None // Zero power - caller decides
        }
    }

    /// Returns the ticks per cycle for a factory (user-facing value).
    #[inline]
    pub fn ticks_per_cycle(&self, id: FactoryId) -> u16 {
        self.ticks_per_cycle_stored[id.idx()]
    }

    /// Returns the configuration for a factory.
    pub fn config(&self, id: FactoryId) -> Option<&FactoryConfig> {
        self.configs.get(id.idx())
    }

    /// Returns the `SlotLimitConfigId` for this factory's buffers.
    pub fn slot_limit_config_id(&self, id: FactoryId) -> SlotLimitConfigId {
        self.slot_limit_config_ids[id.idx()]
    }

    /// Updates the power network assignment for all factories currently on the old network.
    /// Used when power networks merge or split.
    ///
    /// `tracking` (if `Some`) gets each rekeyed factory's bit set in
    /// `factory_dirty` inline — no intermediate `Vec<FactoryId>` allocation,
    /// even when many factories rekey on a large merge or split, and no
    /// closure / `dyn Fn` indirection. Pass `None` for server-only builds
    /// or test code that doesn't track cache state.
    pub fn remap_power_network(
        &mut self,
        old_network: PowerNetworkId,
        new_network: PowerNetworkId,
        tracking: Option<&mut crate::utils::CacheTracking>,
    ) {
        let mut tracking = tracking;
        let arena_len = self.configs.len();
        for (idx, config) in self.configs.iter_mut().enumerate() {
            if config.network_id == Some(old_network) {
                config.network_id = Some(new_network);
                if let Some(t) = tracking.as_deref_mut() {
                    t.mark_factory_dirty(arena_len, FactoryId::new(idx as u16));
                }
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

    /// Returns the scaled per-tick fluid rate for a factory's input slot.
    /// Used for reporting consumption online/offline during attach/detach.
    pub fn fluid_consumer_rate(&self, id: FactoryId, input_index: usize) -> Option<u64> {
        let config = self.configs.get(id.idx())?;
        let req = config.fluid_inputs.get(input_index)?;
        Some(crate::fluid::fluid_rate_per_tick(
            req.volume_per_cycle as u64,
            self.ticks_per_cycle_stored[id.idx()] as u64,
        ))
    }

    /// Returns the scaled per-tick fluid rate for a factory's output slot.
    /// Used for reporting production online/offline during attach/detach.
    pub fn fluid_producer_rate(&self, id: FactoryId, output_index: usize) -> Option<u64> {
        let config = self.configs.get(id.idx())?;
        let req = config.fluid_outputs.get(output_index)?;
        Some(crate::fluid::fluid_rate_per_tick(
            req.volume_per_cycle as u64,
            self.ticks_per_cycle_stored[id.idx()] as u64,
        ))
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
        self.alive_factory_ids()
    }

    /// Returns an iterator over all alive factory IDs.
    ///
    /// Uses `PackedBitmap::iter_set_bits()` for efficient iteration, skipping
    /// dead slots without touching their cache lines.
    pub fn alive_factory_ids(&self) -> impl Iterator<Item = FactoryId> + '_ {
        self.is_alive
            .iter_set_bits()
            .map(move |idx| FactoryId::new(idx as u16))
    }

    /// Disjoint borrows for the per-tick power wake pass.
    ///
    /// Returns `(&is_alive, &configs, &mut wake_at_tick)` so callers can iterate
    /// alive factories, read each one's `network_id`/`power_role`, and reschedule
    /// wakes — all without holding a `&mut FactoryArrays` borrow that would
    /// conflict with the `is_alive` iterator. Used by `wake_and_collect_power_changed`.
    pub fn power_wake_parts(&mut self) -> (&PackedBitmap, &[FactoryConfig], &mut [Ticks]) {
        (&self.is_alive, &self.configs, &mut self.wake_at_tick)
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
                    .get(network_id.0 as usize)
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
        self.input_buffer_ids.get(id.idx())
    }

    /// Returns the output buffer IDs for a factory.
    pub fn output_buffer_ids(&self, id: FactoryId) -> &[ConnectionBufferId] {
        self.output_buffer_ids.get(id.idx())
    }

    /// Returns per-buffer information for a factory's input and output connections.
    ///
    /// Returns `None` if the factory ID is invalid. Each slot includes the buffer ID,
    /// item filter, current contents, and capacity.
    ///
    /// O(n) where n is the total number of input + output buffers (typically 1-4).
    pub fn buffer_info(
        &self,
        id: FactoryId,
        buffers: &ConnectionBufferArrays,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> Option<FactoryBufferInfo> {
        let mut out = FactoryBufferInfo::default();
        if self.buffer_info_into(id, buffers, slot_limit_registry, &mut out) {
            Some(out)
        } else {
            None
        }
    }

    /// Allocation-reusing variant of [`Self::buffer_info`]. Clears the
    /// caller's `out.inputs` and `out.outputs` vecs (preserving their
    /// backing allocations) and refills from the factory's current
    /// buffer arrays. Used by the client-side per-tick dirty-cache
    /// sync (`FactoryBufferStateCacheEntry::sync_from_segment`) to
    /// avoid two `Vec<BufferSlotInfo>` heap allocations per dirty
    /// factory per tick.
    ///
    /// Returns `true` on a successful refresh, `false` if `id` is
    /// invalid (in which case `out`'s contents are left empty —
    /// callers reading `out` after a `false` return get a clean
    /// zero-length buffer info).
    pub fn buffer_info_into(
        &self,
        id: FactoryId,
        buffers: &ConnectionBufferArrays,
        slot_limit_registry: &SlotLimitConfigRegistry,
        out: &mut FactoryBufferInfo,
    ) -> bool {
        out.inputs.clear();
        out.outputs.clear();
        if !self.is_valid(id) {
            return false;
        }

        // Resolve per-buffer config from each buffer's own slot_limit_config_id.
        // Buffers can be allocated with different configs from the factory's
        // own config (e.g., input slot has tighter limits than output slot).
        let item_info = |buf_id| -> Option<BufferSlotInfo> {
            let buf = buffers.get(buf_id)?;
            let config_id = buf.slot_limit_config_id()?;
            let config = slot_limit_registry.get(config_id);
            buf.item_slot_info(config)
        };

        out.inputs.extend(
            self.input_buffer_ids(id)
                .iter()
                .filter_map(|&b| item_info(b)),
        );
        out.outputs.extend(
            self.output_buffer_ids(id)
                .iter()
                .filter_map(|&b| item_info(b)),
        );
        true
    }

    /// Returns per-buffer fluid information for a factory's fluid inputs and outputs.
    ///
    /// Buffer ordering matches recipe slot ordering: `consumers[0]` corresponds
    /// to `FactoryConfig::fluid_inputs[0]`, etc.
    ///
    /// Returns `None` if the factory ID is invalid.
    pub fn fluid_buffer_info(
        &self,
        id: FactoryId,
        fluid_buffers: &FluidBuffers,
    ) -> Option<FactoryFluidBufferInfo> {
        if !self.is_valid(id) {
            return None;
        }

        let consumers = self
            .fluid_consumer_ids(id)
            .iter()
            .map(|&cid| fluid_buffers.consumer_slot_info(cid))
            .collect();

        let producers = self
            .fluid_producer_ids(id)
            .iter()
            .map(|&pid| fluid_buffers.producer_slot_info(pid))
            .collect();

        Some(FactoryFluidBufferInfo {
            consumers,
            producers,
        })
    }

    /// Resolves a [`FactoryBufferPort`] to the underlying [`ConnectionBufferId`].
    ///
    /// Returns `None` if the factory ID is invalid or the port index is out of range.
    pub fn resolve_buffer_port(
        &self,
        id: FactoryId,
        port: FactoryBufferPort,
    ) -> Option<ConnectionBufferId> {
        if !self.is_valid(id) {
            return None;
        }
        match port {
            FactoryBufferPort::Input(idx) => self.input_buffer_ids(id).get(idx).copied(),
            FactoryBufferPort::Output(idx) => self.output_buffer_ids(id).get(idx).copied(),
        }
    }

    /// Sets the input buffer IDs for a factory.
    /// Used by SegmentBuilder after allocating buffers in the buffer arrays.
    pub fn set_input_buffer_ids(&mut self, id: FactoryId, ids: &[ConnectionBufferId]) {
        self.input_buffer_ids.replace_entity(id.idx(), ids);
    }

    /// Sets the output buffer IDs for a factory.
    /// Used by SegmentBuilder after allocating buffers in the buffer arrays.
    pub fn set_output_buffer_ids(&mut self, id: FactoryId, ids: &[ConnectionBufferId]) {
        self.output_buffer_ids.replace_entity(id.idx(), ids);
    }

    /// Adds an input buffer ID to a factory's list.
    pub fn add_input_buffer_id(&mut self, id: FactoryId, buffer_id: ConnectionBufferId) {
        self.input_buffer_ids.push_to_entity(id.idx(), buffer_id);
    }

    /// Adds an output buffer ID to a factory's list.
    pub fn add_output_buffer_id(&mut self, id: FactoryId, buffer_id: ConnectionBufferId) {
        self.output_buffer_ids.push_to_entity(id.idx(), buffer_id);
    }

    /// Returns the fluid consumer buffer IDs for a factory.
    pub fn fluid_consumer_ids(&self, id: FactoryId) -> &[FluidConsumerId] {
        self.fluid_consumer_ids.get(id.idx())
    }

    /// Returns the fluid producer buffer IDs for a factory.
    pub fn fluid_producer_ids(&self, id: FactoryId) -> &[FluidProducerId] {
        self.fluid_producer_ids.get(id.idx())
    }

    /// Sets the fluid consumer buffer IDs for a factory.
    pub fn set_fluid_consumer_ids(&mut self, id: FactoryId, ids: &[FluidConsumerId]) {
        self.fluid_consumer_ids.replace_entity(id.idx(), ids);
    }

    /// Sets the fluid producer buffer IDs for a factory.
    pub fn set_fluid_producer_ids(&mut self, id: FactoryId, ids: &[FluidProducerId]) {
        self.fluid_producer_ids.replace_entity(id.idx(), ids);
    }

    /// Collects factory IDs due to run at the current tick into a Vec.
    ///
    /// Convenience wrapper around [`WakeableArrays::drain_due_into`] for tests
    /// that inspect which factories woke. Production code should use
    /// `drain_due_into` with a pre-allocated bitmap instead.
    pub fn drain_due(&mut self, current_tick: Ticks) -> Vec<FactoryId> {
        let mut bitmap = PackedBitmap::new(self.wake_at_tick.len());
        self.drain_due_into(current_tick, &mut bitmap);
        bitmap
            .iter_set_bits()
            .map(|idx| FactoryId::new(idx as u16))
            .collect()
    }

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
        slot_limit_registry: &SlotLimitConfigRegistry,
        research_blocked: bool,
    ) -> bool {
        let slot_limit_config = slot_limit_registry.get(self.slot_limit_config_id(id));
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
            remaining = (remaining as u64).saturating_sub(effective_elapsed) as u16;
        }

        // Mark computed and update power tracking
        self.mark_computed(id, current_tick);
        self.set_last_observed_power(id, network_power_delivered);

        // Get config for cycle operations (direct field access to avoid cloning
        // FactoryConfig — the borrow on self.configs is disjoint from self.wake_at_tick,
        // self.remaining_ticks_in_cycle, and self.is_online)
        let config = match self.configs.get(id.idx()) {
            Some(c) => c,
            None => {
                self.remaining_ticks_in_cycle[id.idx()] = remaining;
                return false;
            }
        };

        // If we fast-forwarded to completion, emit outputs
        if was_mid_cycle && remaining == 0 {
            if !research_blocked {
                self.emit_outputs(id, config.output_products(), buffers, slot_limit_config);
                self.remaining_ticks_in_cycle[id.idx()] = 0;
                // drain_due_factories already cleared the one-shot wake
                if self.wake_at_tick[id.idx()] > current_tick + 1 {
                    self.wake_at_tick[id.idx()] = current_tick + 1;
                }
                return true;
            }
            // Research capped: don't emit, fall through to idle path for
            // proper offline transition and wake threshold handling.
            self.remaining_ticks_in_cycle[id.idx()] = 0;
        }

        if remaining > 0 {
            // Scale current tick's work by satisfaction
            let tick_progress = (satisfaction >> POWER_SHIFT) as u16;
            remaining = remaining.saturating_sub(tick_progress);

            if remaining == 0 {
                if !research_blocked {
                    // Cycle completes; push products to outputs
                    self.emit_outputs(id, config.output_products(), buffers, slot_limit_config);
                    self.remaining_ticks_in_cycle[id.idx()] = 0;
                    // drain_due_factories already cleared the one-shot wake
                    if self.wake_at_tick[id.idx()] > current_tick + 1 {
                        self.wake_at_tick[id.idx()] = current_tick + 1;
                    }
                    return true;
                }
                // Research capped: don't emit, fall through to idle path.
                self.remaining_ticks_in_cycle[id.idx()] = 0;
            } else {
                // Still mid-cycle: sleep until expected completion based on current satisfaction
                let expected_ticks = Self::calculate_expected_ticks(remaining, satisfaction)
                    .unwrap_or(remaining as Ticks);
                let wake_tick = current_tick + expected_ticks;
                if self.wake_at_tick[id.idx()] > wake_tick {
                    self.wake_at_tick[id.idx()] = wake_tick;
                }
                self.remaining_ticks_in_cycle[id.idx()] = remaining;
                return false;
            }
        }

        // Try to start a new cycle using buffers
        if research_blocked
            || !self.can_start_cycle(
                id,
                config.input_requirements(),
                config.output_products(),
                buffers,
                slot_limit_config,
            )
        {
            // Going IDLE - report offline if powered factory was online
            let idx = id.idx();
            if let Some(network_id) = config.network_id
                && self.is_online[idx]
            {
                self.is_online[idx] = false;
                if let Some(network) = networks.get(network_id.0 as usize) {
                    match config.power_role {
                        PowerRole::Producer { power } => network.report_capacity_offline(power),
                        PowerRole::Consumer { power } => network.report_consumer_offline(power),
                        PowerRole::None => {}
                    }
                }
            }
            // Set wake thresholds on both sides. Each method only sets thresholds
            // for buffers with actual deficits, so calling both is safe and covers
            // double-blocked factories in one pass (consistent with batch path).
            self.set_output_wake_thresholds(
                id,
                config.output_products(),
                buffers,
                slot_limit_config,
            );
            self.set_input_wake_thresholds(id, config.input_requirements(), buffers);
            // Sleep until woken by input arrival or output drain
            // (drain_due_factories already cleared the one-shot wake)
            self.remaining_ticks_in_cycle[id.idx()] = 0;
            return false;
        }

        // Clear stale wake thresholds before starting.
        self.clear_output_wake_thresholds(id, buffers);
        self.clear_input_wake_thresholds(id, buffers);
        self.consume_inputs(id, config.input_requirements(), buffers);

        // Starting cycle - report online if powered factory was offline
        let idx = id.idx();
        if let Some(network_id) = config.network_id
            && !self.is_online[idx]
        {
            self.is_online[idx] = true;
            if let Some(network) = networks.get(network_id.0 as usize) {
                match config.power_role {
                    PowerRole::Producer { power } => network.report_capacity_online(power),
                    PowerRole::Consumer { power } => network.report_consumer_online(power),
                    PowerRole::None => {}
                }
            }
        }

        // Note: Caller (Segment) is responsible for waking upstream belts

        // Use full ticks_per_cycle (atomic emit+start semantics)
        remaining = self.ticks_per_cycle(id);

        if remaining == 0 {
            // 1-tick cycle: emit immediately, wake next tick to check for more work
            self.emit_outputs(id, config.output_products(), buffers, slot_limit_config);
            if self.wake_at_tick[id.idx()] > current_tick + 1 {
                self.wake_at_tick[id.idx()] = current_tick + 1;
            }
        } else {
            // Multi-tick cycle: sleep until expected completion based on current satisfaction.
            let expected_ticks =
                Self::calculate_expected_ticks(remaining, satisfaction).unwrap_or(1);

            let wake_tick = current_tick + expected_ticks;
            if self.wake_at_tick[id.idx()] > wake_tick {
                self.wake_at_tick[id.idx()] = wake_tick;
            }
        }

        self.set_remaining_ticks_in_cycle(id, remaining);
        true
    }

    // === Pool-based I/O methods ===
    // These methods use the shared ConnectionBufferArrays for I/O operations.

    /// Checks if a factory can start a new cycle using connection buffers.
    ///
    /// Returns true if inputs are available in connection buffers and outputs have space.
    /// Under typed ports, buffer N maps directly to recipe slot N (1:1 indexing).
    pub fn can_start_cycle(
        &self,
        id: FactoryId,
        input_requirements: &[ItemBatch],
        output_products: &[ItemBatch],
        buffers: &ConnectionBufferArrays,
        slot_limit_config: &SlotLimitConfig,
    ) -> bool {
        let input_ids = self.input_buffer_ids(id);
        let output_ids = self.output_buffer_ids(id);

        // Check each input buffer directly (buffer i = requirement i)
        for (i, req) in input_requirements.iter().enumerate() {
            let Some(&buf_id) = input_ids.get(i) else {
                return false;
            };
            let Some(buf) = buffers.get(buf_id) else {
                return false;
            };
            let Some(input) = buf.as_input_item() else {
                return false;
            };
            if input.buffered_item_count() < req.quantity {
                return false;
            }
        }

        // Check each output buffer directly (buffer i = product i)
        for (i, product) in output_products.iter().enumerate() {
            let Some(&buf_id) = output_ids.get(i) else {
                return false;
            };
            let Some(buf) = buffers.get(buf_id) else {
                return false;
            };
            let Some(output) = buf.as_output_item() else {
                return false;
            };
            if output.max_acceptable_item_count(slot_limit_config) < product.quantity {
                return false;
            }
        }

        true
    }

    /// Consumes input items from the factory's buffers in the buffer arrays.
    ///
    /// Under typed ports, buffer `i` provides items for requirement `i` (direct indexed).
    pub fn consume_inputs(
        &self,
        id: FactoryId,
        input_requirements: &[ItemBatch],
        buffers: &mut ConnectionBufferArrays,
    ) {
        let input_ids = self.input_buffer_ids(id);

        for (i, req) in input_requirements.iter().enumerate() {
            let Some(&buffer_id) = input_ids.get(i) else {
                continue;
            };
            let Some(buffer) = buffers.get_mut(buffer_id) else {
                continue;
            };
            let Some(connection) = buffer.as_input_item_mut() else {
                continue;
            };

            connection.dec_item_count(req.quantity);
        }
    }

    /// Emits output products to the factory's buffers in the buffer arrays.
    ///
    /// Under typed ports, buffer `i` receives product `i` (direct indexed).
    /// If a buffer is full, output is dropped. Callers that need to guarantee
    /// delivery should pre-validate with `can_start_cycle`.
    pub fn emit_outputs(
        &self,
        id: FactoryId,
        output_products: &[ItemBatch],
        buffers: &mut ConnectionBufferArrays,
        slot_limit_config: &SlotLimitConfig,
    ) {
        let output_ids = self.output_buffer_ids(id);

        for (i, product) in output_products.iter().enumerate() {
            debug_assert!(
                product.quantity > 0,
                "recipe output slot {i} has zero quantity"
            );
            let Some(&buffer_id) = output_ids.get(i) else {
                continue;
            };
            let Some(buffer) = buffers.get_mut(buffer_id) else {
                debug_assert!(false, "buffer {buffer_id:?} should exist");
                continue;
            };
            let Some(connection) = buffer.as_output_item_mut() else {
                debug_assert!(false, "buffer should be output type");
                continue;
            };

            let capacity = connection.max_acceptable_item_count(slot_limit_config);
            if capacity == 0 {
                continue;
            }

            let to_emit = product.quantity.min(capacity);
            connection.inc_item_count(product.item_type, to_emit, slot_limit_config);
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
    /// let config = FactoryConfig::with_recipe(
    ///     vec![ItemBatch { item_type: 1, quantity: 2 }],
    ///     vec![ItemBatch { item_type: 2, quantity: 3 }],
    /// );
    /// let id = factory_arrays.add_from_config(config, 10);
    ///
    /// // Allocate connection buffers and set IDs
    /// let input_buf = buffers.allocate_input_item(10, Some(vec![1]));
    /// let output_buf = buffers.allocate_output_item(10, 3, None);
    /// factory_arrays.set_input_buffer_ids(id, &[input_buf]);
    /// factory_arrays.set_output_buffer_ids(id, &[output_buf]);
    /// ```
    pub fn add_from_config(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: u16,
        slot_limit_config_id: SlotLimitConfigId,
    ) -> FactoryId {
        self.add(config, ticks_per_cycle, slot_limit_config_id)
    }

    /// Creates a factory without a recipe (idle state).
    ///
    /// The factory will not execute until a recipe is set via `set_recipe()`.
    /// Power role and node are preserved for when the recipe is set.
    ///
    /// # Arguments
    /// * `power_role` - How this factory will interact with the power network
    /// * `power_node_id` - Power node this factory attaches to (if any)
    /// * `slot_limit_config_id` - Config ID for buffer item limits
    ///
    /// # Returns
    /// The `FactoryId` of the newly created factory.
    pub fn add_without_recipe(
        &mut self,
        power_role: PowerRole,
        power_node_id: Option<PowerNodeId>,
        slot_limit_config_id: SlotLimitConfigId,
    ) -> FactoryId {
        let config = FactoryConfig {
            recipe: None,
            power_role,
            power_node_id,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        };
        let id = self.add(config, 1, slot_limit_config_id); // ticks_per_cycle=1 (unused until recipe set)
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
        ticks_per_cycle: u16,
        buffer_config: FactoryBufferConfig,
        buffers: &mut ConnectionBufferArrays,
    ) -> FactoryId {
        let config_id = buffer_config.slot_limit_config_id;

        // Extract recipe-based filter info before consuming config
        let input_filters: Vec<BufferFilter> = config
            .recipe
            .as_ref()
            .map(|r| {
                r.input_requirements
                    .iter()
                    .map(|req| BufferFilter::Typed(req.item_type))
                    .collect()
            })
            .unwrap_or_default();
        let output_filters: Vec<BufferFilter> = config
            .recipe
            .as_ref()
            .map(|r| {
                r.output_products
                    .iter()
                    .map(|prod| BufferFilter::Typed(prod.item_type))
                    .collect()
            })
            .unwrap_or_default();

        let num_inputs = input_filters.len();
        let num_outputs = output_filters.len();

        // Create the factory first (adds to arrays with empty buffer ID lists)
        let id = self.add(config, ticks_per_cycle, config_id);

        // Allocate input buffers with recipe-based filters (or reject-all if no recipe)
        if num_inputs > 0 {
            let input_ids: Vec<ConnectionBufferId> = input_filters
                .into_iter()
                .map(|filter| buffers.allocate_input_item(config_id, filter))
                .collect();
            self.set_input_buffer_ids(id, &input_ids);
        }

        // Allocate output buffers with recipe-based filters (or reject-all if no recipe)
        if num_outputs > 0 {
            let output_ids: Vec<ConnectionBufferId> = output_filters
                .into_iter()
                .map(|filter| {
                    buffers.allocate_output_item(config_id, buffer_config.output_stack_size, filter)
                })
                .collect();
            self.set_output_buffer_ids(id, &output_ids);
        }

        id
    }

    /// Resizes the factory's buffer arrays to the target counts.
    ///
    /// This is independent of the recipe. Buffers are removed from the tail
    /// of the buffer ID list when shrinking, and new buffers (with reject-all filter)
    /// are appended when growing.
    ///
    /// # Arguments
    /// * `id` - Factory to resize buffers on
    /// * `target_inputs` - Desired number of input buffers
    /// * `target_outputs` - Desired number of output buffers
    /// * `buffers` - Connection buffer pool
    /// * `buffer_params` - Parameters for newly allocated buffers
    ///
    /// # Returns
    /// - `Ok(BufferResizeResult)` with displaced items and buffer changes
    ///
    /// # Errors
    /// - `InvalidFactory` if the factory ID is invalid
    /// - `ResizeBelowActiveRecipe` if shrinking below what the active recipe requires
    pub fn resize_buffers(
        &mut self,
        id: FactoryId,
        target_inputs: usize,
        target_outputs: usize,
        buffers: &mut ConnectionBufferArrays,
        buffer_params: BufferParams,
    ) -> Result<BufferResizeResult, RecipeChangeError> {
        if !self.is_valid(id) {
            return Err(RecipeChangeError::InvalidFactory);
        }
        let idx = id.idx();

        // Reject shrink below active recipe requirements
        if let Some(recipe) = &self.configs[idx].recipe {
            let need_in = recipe.input_requirements.len();
            if target_inputs < need_in {
                return Err(RecipeChangeError::ResizeBelowActiveRecipe {
                    buffer_kind: "input",
                    target: target_inputs,
                    recipe_requires: need_in,
                });
            }
            let need_out = recipe.output_products.len();
            if target_outputs < need_out {
                return Err(RecipeChangeError::ResizeBelowActiveRecipe {
                    buffer_kind: "output",
                    target: target_outputs,
                    recipe_requires: need_out,
                });
            }
        }

        let config_id = self.slot_limit_config_ids[idx];
        let mut result = BufferResizeResult::default();

        // Shrink input buffers (remove from end)
        // O(N_total) per pop due to flat storage compaction — acceptable for infrequent topology changes.
        while self.input_buffer_ids.entity_len(idx) > target_inputs {
            let buffer_id = self.input_buffer_ids.pop_from_entity(idx).unwrap();
            if let Some(buf) = buffers.get_mut(buffer_id)
                && let Some(input_buf) = buf.as_input_item_mut()
                && let Some(item_type) = input_buf.current_item_type()
            {
                let count = input_buf.buffered_item_count();
                if count > 0 {
                    result.displaced_inputs.push(DisplacedStack {
                        item_type,
                        count,
                        buffer_id,
                    });
                }
            }
            buffers.remove(buffer_id);
            result.removed_inputs.push(buffer_id);
        }

        // Grow input buffers (append new with reject-all filter)
        while self.input_buffer_ids.entity_len(idx) < target_inputs {
            let new_id = buffers.allocate_input_item(config_id, BufferFilter::RejectAll);
            self.input_buffer_ids.push_to_entity(idx, new_id);
            result.new_input_buffers.push(new_id);
        }

        // Shrink output buffers (remove from end)
        while self.output_buffer_ids.entity_len(idx) > target_outputs {
            let buffer_id = self.output_buffer_ids.pop_from_entity(idx).unwrap();
            if let Some(buf) = buffers.get(buffer_id)
                && let Some(output_buf) = buf.as_output_item()
                && let Some(stack) = output_buf.buffer()
                && stack.item_count > 0
            {
                result.displaced_outputs.push(DisplacedStack {
                    item_type: stack.item_type,
                    count: stack.item_count,
                    buffer_id,
                });
            }
            buffers.remove(buffer_id);
            result.removed_outputs.push(buffer_id);
        }

        // Grow output buffers (append new with reject-all filter)
        while self.output_buffer_ids.entity_len(idx) < target_outputs {
            let new_id = buffers.allocate_output_item(
                config_id,
                buffer_params.output_stack_size,
                BufferFilter::RejectAll,
            );
            self.output_buffer_ids.push_to_entity(idx, new_id);
            result.new_output_buffers.push(new_id);
        }

        Ok(result)
    }

    /// Resizes a factory's fluid consumer and producer buffers.
    ///
    /// Mirrors `resize_buffers` for fluid buffers. Shrinks from the tail
    /// (collecting displaced fluid), grows by appending inert buffers (vpc=0,
    /// no network). Does NOT modify `FactoryConfig` — the caller uses
    /// `set_recipe` afterward to reconcile.
    ///
    /// New buffers are inert: vpc=0 means `flush_consumers` skips them,
    /// and no config entry references them.
    ///
    /// # Errors
    /// - `InvalidFactory` if the factory ID is invalid
    /// - `ResizeBelowActiveRecipe` if shrinking below what the active recipe requires
    pub fn resize_fluid_buffers(
        &mut self,
        id: FactoryId,
        target_consumers: usize,
        target_producers: usize,
        fluid_buffers: &mut FluidBuffers,
        consumer_capacity: CompactFluidVolume,
        producer_capacity: CompactFluidVolume,
    ) -> Result<FluidBufferResizeResult, RecipeChangeError> {
        if !self.is_valid(id) {
            return Err(RecipeChangeError::InvalidFactory);
        }
        let idx = id.idx();

        // Reject shrink below active recipe requirements
        if let Some(recipe) = &self.configs[idx].recipe {
            let need_consumers = recipe.fluid_inputs.len();
            if target_consumers < need_consumers {
                return Err(RecipeChangeError::ResizeBelowActiveRecipe {
                    buffer_kind: "fluid consumer",
                    target: target_consumers,
                    recipe_requires: need_consumers,
                });
            }
            let need_producers = recipe.fluid_outputs.len();
            if target_producers < need_producers {
                return Err(RecipeChangeError::ResizeBelowActiveRecipe {
                    buffer_kind: "fluid producer",
                    target: target_producers,
                    recipe_requires: need_producers,
                });
            }
        }

        let mut result = FluidBufferResizeResult::default();

        // Shrink consumer buffers (remove from tail)
        // O(N_total) per pop due to flat storage compaction — acceptable for infrequent topology changes.
        while self.fluid_consumer_ids.entity_len(idx) > target_consumers {
            let cid = self.fluid_consumer_ids.pop_from_entity(idx).unwrap();
            let level = fluid_buffers.consumer_level(cid);
            if level > 0 {
                result.displaced_consumers.push(DisplacedFluid {
                    fluid_type: fluid_buffers.consumer_fluid_type(cid),
                    volume: level as FluidVolume,
                    source: DisplacedFluidSource::Consumer(cid),
                });
            }
            // Capture network ID before tombstoning clears it
            if let Some(nid) = fluid_buffers.consumer_network_id(cid) {
                result.removed_consumer_networks.push((cid, nid));
            }
            fluid_buffers.tombstone_consumer(cid);
            result.removed_consumers.push(cid);
        }

        // Grow consumer buffers (append inert: no network, vpc=0)
        while self.fluid_consumer_ids.entity_len(idx) < target_consumers {
            let new_id = fluid_buffers.add_consumer(
                consumer_capacity,
                0, // vpc=0: inert sentinel
                1, // placeholder tpc (never used with vpc=0)
                0, // placeholder fluid_type
            );
            fluid_buffers.register_consumer_owner(new_id, id);
            self.fluid_consumer_ids.push_to_entity(idx, new_id);
            result.new_consumers.push(new_id);
        }

        // Shrink producer buffers (remove from tail)
        while self.fluid_producer_ids.entity_len(idx) > target_producers {
            let pid = self.fluid_producer_ids.pop_from_entity(idx).unwrap();
            let level = fluid_buffers.producer_level(pid);
            if level > 0 {
                result.displaced_producers.push(DisplacedFluid {
                    fluid_type: fluid_buffers.producer_fluid_type(pid),
                    volume: level as FluidVolume,
                    source: DisplacedFluidSource::Producer(pid),
                });
            }
            // Capture network ID + current vpc before tombstoning clears them
            // (the vpc is the row's live pool_capacity contribution, #229).
            if let Some(nid) = fluid_buffers.producer_network_id(pid) {
                let vpc = fluid_buffers.producer_volume_per_cycle(pid);
                result.removed_producer_networks.push((pid, nid, vpc));
            }
            fluid_buffers.tombstone_producer(pid);
            result.removed_producers.push(pid);
        }

        // Grow producer buffers (append inert: no network)
        while self.fluid_producer_ids.entity_len(idx) < target_producers {
            let new_id = fluid_buffers.add_producer(
                producer_capacity,
                0, // vpc set when recipe is applied
                0, // placeholder fluid_type
            );
            fluid_buffers.register_producer_owner(new_id, id);
            self.fluid_producer_ids.push_to_entity(idx, new_id);
            result.new_producers.push(new_id);
        }

        Ok(result)
    }

    /// Sets or changes the recipe on a factory.
    ///
    /// Requires that the factory already has enough input/output buffers and
    /// fluid consumer/producer buffers allocated (via `resize_buffers` /
    /// `resize_fluid_buffers` or factory creation). Updates buffer filters,
    /// fluid buffer properties, and rebuilds `FactoryConfig` fluid requirements.
    ///
    /// Works for both "no recipe → recipe" and "recipe → recipe" transitions.
    ///
    /// # Arguments
    /// * `id` - Factory to set the recipe on
    /// * `recipe` - The recipe to set
    /// * `ticks_per_cycle` - Duration of one production cycle
    /// * `buffers` - Connection buffer pool (for updating filters and displacing items)
    /// * `fluid_buffers` - Fluid buffer pool (for updating fluid properties)
    /// * `fluid_delivered` - Current cumulative delivery counters per network (for sync)
    /// * `current_tick` - Current simulation tick (for scheduling wake)
    ///
    /// # Errors
    /// - `InvalidFactory` if the factory ID is invalid
    /// - `InsufficientInputBuffers` if input buffer count < recipe input count
    /// - `InsufficientOutputBuffers` if output buffer count < recipe output count
    /// - `InsufficientFluidConsumerBuffers` if fluid consumer count < recipe fluid input count
    /// - `InsufficientFluidProducerBuffers` if fluid producer count < recipe fluid output count
    #[allow(clippy::too_many_arguments)]
    pub fn set_recipe(
        &mut self,
        id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: u16,
        buffers: &mut ConnectionBufferArrays,
        fluid_buffers: &mut FluidBuffers,
        fluid_delivered: &[u64],
        current_tick: Ticks,
    ) -> Result<SetRecipeResult, RecipeChangeError> {
        if !self.is_valid(id) {
            return Err(RecipeChangeError::InvalidFactory);
        }

        if ticks_per_cycle == 0 {
            return Err(RecipeChangeError::ZeroTicksPerCycle);
        }

        // Revalidate uniqueness (fields are public, so callers may bypass constructors)
        Recipe::assert_unique_item_types(&recipe.input_requirements, "input_requirements");
        Recipe::assert_unique_item_types(&recipe.output_products, "output_products");

        // Validate non-zero quantities
        for (i, batch) in recipe.input_requirements.iter().enumerate() {
            if batch.quantity == 0 {
                return Err(RecipeChangeError::ZeroQuantity {
                    batch_kind: "input_requirements",
                    slot: i,
                });
            }
        }
        for (i, batch) in recipe.output_products.iter().enumerate() {
            if batch.quantity == 0 {
                return Err(RecipeChangeError::ZeroQuantity {
                    batch_kind: "output_products",
                    slot: i,
                });
            }
        }
        for (i, batch) in recipe.fluid_inputs.iter().enumerate() {
            if batch.volume_per_cycle == 0 {
                return Err(RecipeChangeError::ZeroQuantity {
                    batch_kind: "fluid_inputs",
                    slot: i,
                });
            }
        }
        for (i, batch) in recipe.fluid_outputs.iter().enumerate() {
            if batch.volume_per_cycle == 0 {
                return Err(RecipeChangeError::ZeroQuantity {
                    batch_kind: "fluid_outputs",
                    slot: i,
                });
            }
        }

        let idx = id.idx();

        // Validate sufficient item buffers
        let have_inputs = self.input_buffer_ids.entity_len(idx);
        let need_inputs = recipe.input_requirements.len();
        if have_inputs < need_inputs {
            return Err(RecipeChangeError::InsufficientInputBuffers {
                have: have_inputs,
                need: need_inputs,
            });
        }

        let have_outputs = self.output_buffer_ids.entity_len(idx);
        let need_outputs = recipe.output_products.len();
        if have_outputs < need_outputs {
            return Err(RecipeChangeError::InsufficientOutputBuffers {
                have: have_outputs,
                need: need_outputs,
            });
        }

        // Validate sufficient fluid buffers
        let have_fluid_consumers = self.fluid_consumer_ids.entity_len(idx);
        let need_fluid_consumers = recipe.fluid_inputs.len();
        if have_fluid_consumers < need_fluid_consumers {
            return Err(RecipeChangeError::InsufficientFluidConsumerBuffers {
                have: have_fluid_consumers,
                need: need_fluid_consumers,
            });
        }

        let have_fluid_producers = self.fluid_producer_ids.entity_len(idx);
        let need_fluid_producers = recipe.fluid_outputs.len();
        if have_fluid_producers < need_fluid_producers {
            return Err(RecipeChangeError::InsufficientFluidProducerBuffers {
                have: have_fluid_producers,
                need: need_fluid_producers,
            });
        }

        let mut result = SetRecipeResult::default();

        // Update input buffer filters (set_filter displaces incompatible items)
        for (slot_idx, req) in recipe.input_requirements.iter().enumerate() {
            let buffer_id = self.input_buffer_ids.get(idx)[slot_idx];
            let buf = buffers
                .get_mut(buffer_id)
                .expect("valid buffer id")
                .as_input_item_mut()
                .expect("input buffer");

            if let Some(stack) = buf.set_filter(BufferFilter::Typed(req.item_type)) {
                result.displaced_inputs.push(DisplacedStack {
                    item_type: stack.item_type,
                    count: stack.item_count,
                    buffer_id,
                });
            }
        }

        // Update output buffer filters (set_filter displaces incompatible items)
        for (slot_idx, product) in recipe.output_products.iter().enumerate() {
            let buffer_id = self.output_buffer_ids.get(idx)[slot_idx];
            let buf = buffers
                .get_mut(buffer_id)
                .expect("valid buffer id")
                .as_output_item_mut()
                .expect("output buffer");

            if let Some(stack) = buf.set_filter(BufferFilter::Typed(product.item_type)) {
                result.displaced_outputs.push(DisplacedStack {
                    item_type: stack.item_type,
                    count: stack.item_count,
                    buffer_id,
                });
            }
        }

        // Lock out unused input buffers (set_reject_all displaces any items)
        for slot_idx in need_inputs..have_inputs {
            let buffer_id = self.input_buffer_ids.get(idx)[slot_idx];
            let buf = buffers
                .get_mut(buffer_id)
                .expect("valid buffer id")
                .as_input_item_mut()
                .expect("input buffer");

            if let Some(stack) = buf.set_reject_all() {
                result.displaced_inputs.push(DisplacedStack {
                    item_type: stack.item_type,
                    count: stack.item_count,
                    buffer_id,
                });
            }
        }

        // Lock out unused output buffers (set_reject_all displaces any items)
        for slot_idx in need_outputs..have_outputs {
            let buffer_id = self.output_buffer_ids.get(idx)[slot_idx];
            let buf = buffers
                .get_mut(buffer_id)
                .expect("valid buffer id")
                .as_output_item_mut()
                .expect("output buffer");

            if let Some(stack) = buf.set_reject_all() {
                result.displaced_outputs.push(DisplacedStack {
                    item_type: stack.item_type,
                    count: stack.item_count,
                    buffer_id,
                });
            }
        }

        // =====================================================================
        // Fluid buffer handling
        // =====================================================================

        // Update used consumer buffers
        for (slot_idx, batch) in recipe.fluid_inputs.iter().enumerate() {
            let cid = self.fluid_consumer_ids.get(idx)[slot_idx];
            // Displace if fluid type changed and buffer has fluid
            if fluid_buffers.consumer_fluid_type(cid) != batch.fluid_type
                && fluid_buffers.consumer_level(cid) > 0
            {
                result.displaced_fluid_inputs.push(DisplacedFluid {
                    fluid_type: fluid_buffers.consumer_fluid_type(cid),
                    volume: fluid_buffers.consumer_level(cid) as FluidVolume,
                    source: DisplacedFluidSource::Consumer(cid),
                });
                // Clear the level since fluid was displaced
                fluid_buffers.deactivate_consumer(cid);
            }
            fluid_buffers.set_consumer_fluid_type(cid, batch.fluid_type);
            fluid_buffers.set_consumer_volume_per_cycle(cid, batch.volume_per_cycle);
            fluid_buffers.set_consumer_ticks_per_cycle(cid, ticks_per_cycle);
            // Sync delivery to prevent historical backfill
            fluid_buffers.sync_consumer_delivery(cid, fluid_delivered);
        }

        // Update used producer buffers
        for (slot_idx, batch) in recipe.fluid_outputs.iter().enumerate() {
            let pid = self.fluid_producer_ids.get(idx)[slot_idx];
            // #229: capture the pre-rewrite vpc (before the displacement
            // path below zeroes it) so an attached row's in-place change
            // reaches the network's pool_capacity via the result deltas.
            let old_vpc = fluid_buffers.producer_volume_per_cycle(pid);
            // Displace if fluid type changed and buffer has fluid
            if fluid_buffers.producer_fluid_type(pid) != batch.fluid_type
                && fluid_buffers.producer_level(pid) > 0
            {
                result.displaced_fluid_outputs.push(DisplacedFluid {
                    fluid_type: fluid_buffers.producer_fluid_type(pid),
                    volume: fluid_buffers.producer_level(pid) as FluidVolume,
                    source: DisplacedFluidSource::Producer(pid),
                });
                fluid_buffers.deactivate_producer(pid);
            }
            fluid_buffers.set_producer_fluid_type(pid, batch.fluid_type);
            fluid_buffers.set_producer_volume_per_cycle(pid, batch.volume_per_cycle);
            if old_vpc != batch.volume_per_cycle
                && let Some(nid) = fluid_buffers.producer_network_id(pid)
            {
                result
                    .attached_producer_vpc_deltas
                    .push((nid, old_vpc, batch.volume_per_cycle));
            }
        }

        // Deactivate unused consumer buffers
        for slot_idx in need_fluid_consumers..have_fluid_consumers {
            let cid = self.fluid_consumer_ids.get(idx)[slot_idx];
            if let Some((fluid_type, volume)) = fluid_buffers.deactivate_consumer(cid) {
                result.displaced_fluid_inputs.push(DisplacedFluid {
                    fluid_type,
                    volume,
                    source: DisplacedFluidSource::Consumer(cid),
                });
            }
        }

        // Deactivate unused producer buffers
        for slot_idx in need_fluid_producers..have_fluid_producers {
            let pid = self.fluid_producer_ids.get(idx)[slot_idx];
            // #229: deactivation zeroes the vpc in place while the row stays
            // attached — the network's pool_capacity must shed the old
            // contribution.
            let old_vpc = fluid_buffers.producer_volume_per_cycle(pid);
            if let Some((fluid_type, volume)) = fluid_buffers.deactivate_producer(pid) {
                result.displaced_fluid_outputs.push(DisplacedFluid {
                    fluid_type,
                    volume,
                    source: DisplacedFluidSource::Producer(pid),
                });
            }
            if old_vpc != 0
                && let Some(nid) = fluid_buffers.producer_network_id(pid)
            {
                result.attached_producer_vpc_deltas.push((nid, old_vpc, 0));
            }
        }

        // Rebuild FactoryConfig.fluid_inputs from recipe + buffer state
        self.configs[idx].fluid_inputs = recipe
            .fluid_inputs
            .iter()
            .enumerate()
            .map(|(i, batch)| {
                let cid = self.fluid_consumer_ids.get(idx)[i];
                FluidRequirement {
                    fluid_type: batch.fluid_type,
                    volume_per_cycle: batch.volume_per_cycle,
                    buffer_capacity: fluid_buffers.consumer_capacity(cid),
                }
            })
            .collect();

        // Rebuild FactoryConfig.fluid_outputs from recipe + buffer state
        self.configs[idx].fluid_outputs = recipe
            .fluid_outputs
            .iter()
            .enumerate()
            .map(|(i, batch)| {
                let pid = self.fluid_producer_ids.get(idx)[i];
                FluidRequirement {
                    fluid_type: batch.fluid_type,
                    volume_per_cycle: batch.volume_per_cycle,
                    buffer_capacity: fluid_buffers.producer_capacity(pid),
                }
            })
            .collect();

        // Set recipe and reset factory state
        self.configs[idx].recipe = Some(recipe);
        self.ticks_per_cycle_stored[idx] = ticks_per_cycle;
        self.remaining_ticks_in_cycle[idx] = 0;
        self.last_computed_tick[idx] = current_tick;
        self.last_observed_power[idx] = 0;

        // Mark as offline if it was online
        if self.is_online[idx] {
            self.is_online[idx] = false;
        }

        // Schedule wake for next tick
        self.wake_at_tick[idx] = current_tick.saturating_add(1);

        Ok(result)
    }

    /// Clears a factory's recipe, returning it to the no-recipe (idle) state.
    ///
    /// Does NOT deallocate buffers or displace items. Buffers and their contents
    /// are preserved. Use `resize_buffers` separately to remove buffers if needed.
    ///
    /// Power role and node are preserved.
    ///
    /// # Errors
    /// - `InvalidFactory` if the factory ID is invalid
    /// - `NoRecipeToChange` if the factory has no recipe
    pub fn clear_recipe(&mut self, id: FactoryId) -> Result<(), RecipeChangeError> {
        if !self.is_valid(id) {
            return Err(RecipeChangeError::InvalidFactory);
        }
        let idx = id.idx();

        if self.configs[idx].recipe.is_none() {
            return Err(RecipeChangeError::NoRecipeToChange);
        }

        // Clear the recipe and fluid config
        self.configs[idx].recipe = None;
        self.configs[idx].fluid_inputs.clear();
        self.configs[idx].fluid_outputs.clear();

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

        Ok(())
    }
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
    /// Whether uniform batch path was taken (>= 8, same satisfaction, full power).
    /// This is the fastest path - no division, just adds remaining to current_tick.
    pub batch_uniform: bool,
    /// Whether variable batch path was taken (>= 8, any satisfaction values).
    pub batch_variable: bool,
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
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> bool {
        let config = match self.config(fid) {
            Some(c) => c,
            None => return false,
        };
        let slot_limit_config = slot_limit_registry.get(self.slot_limit_config_id(fid));
        self.can_start_cycle(
            fid,
            config.input_requirements(),
            config.output_products(),
            buffers,
            slot_limit_config,
        )
    }

    /// Check if output buffers have space for this factory's products.
    ///
    /// Returns false for factories with no recipe configured.
    /// Used by the streaming pipeline to gate emission independently of input checks.
    pub fn has_output_space(
        &self,
        fid: FactoryId,
        buffers: &ConnectionBufferArrays,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> bool {
        let config = match self.config(fid) {
            Some(c) => c,
            None => return false,
        };
        if config.is_no_recipe() {
            return false;
        }
        let slot_limit_config = slot_limit_registry.get(self.slot_limit_config_id(fid));
        self.can_start_cycle(
            fid,
            &[],
            config.output_products(),
            buffers,
            slot_limit_config,
        )
    }

    /// Check if input buffers have sufficient items for this factory's recipe.
    ///
    /// Returns false for factories with no recipe configured.
    /// Used by the streaming pipeline to gate consumption independently of output checks.
    pub fn has_inputs_available(&self, fid: FactoryId, buffers: &ConnectionBufferArrays) -> bool {
        // Limit-free input check: only counts buffered items, doesn't ask about
        // capacity. Pass a placeholder limit (irrelevant when output_products
        // is empty) to share the can_start_cycle code path.
        let config = match self.config(fid) {
            Some(c) => c,
            None => return false,
        };
        if config.is_no_recipe() {
            return false;
        }
        let placeholder = SlotLimitConfig::unlimited();
        self.can_start_cycle(fid, config.input_requirements(), &[], buffers, &placeholder)
    }

    // === Output Wake Threshold API ===

    /// Sets wake thresholds on output buffers for an output-blocked factory.
    ///
    /// Under typed ports, each product maps to exactly one buffer (1:1).
    /// Sets `wake_threshold = limit - needed` on each buffer with a deficit.
    pub(crate) fn set_output_wake_thresholds(
        &self,
        id: FactoryId,
        output_products: &[ItemBatch],
        buffers: &mut ConnectionBufferArrays,
        slot_limit_config: &SlotLimitConfig,
    ) {
        let output_ids = self.output_buffer_ids(id);

        for (i, product) in output_products.iter().enumerate() {
            let Some(&buf_id) = output_ids.get(i) else {
                continue;
            };
            let Some(buf) = buffers.get(buf_id) else {
                continue;
            };
            let Some(output) = buf.as_output_item() else {
                continue;
            };

            let space = output.max_acceptable_item_count(slot_limit_config);
            if space >= product.quantity {
                continue;
            }

            // threshold = limit - needed: wake when count drops to this level
            let current = output.buffered_item_count();
            let limit = space as u32 + current as u32;
            let threshold = limit.saturating_sub(product.quantity as u32) as u16;
            buffers
                .get_mut(buf_id)
                .unwrap()
                .as_output_item_mut()
                .unwrap()
                .set_wake_threshold(Some(threshold));
        }
    }

    /// Clears wake thresholds from all output buffers of a factory.
    ///
    /// Called when a factory starts a cycle (thresholds are stale once
    /// the factory will emit new outputs into the buffers).
    ///
    /// Takes `&self` so callers can hold other borrows on disjoint fields.
    pub(crate) fn clear_output_wake_thresholds(
        &self,
        id: FactoryId,
        buffers: &mut ConnectionBufferArrays,
    ) {
        for &buf_id in self.output_buffer_ids(id) {
            if let Some(buf) = buffers.get_mut(buf_id)
                && let Some(output) = buf.as_output_item_mut()
            {
                output.clear_wake_threshold();
            }
        }
    }

    /// Sets output wake thresholds for a batch of output-blocked factories.
    pub(crate) fn set_output_wake_thresholds_batch(
        &self,
        ids: &[FactoryId],
        buffers: &mut ConnectionBufferArrays,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        for &fid in ids {
            let config = match self.configs.get(fid.idx()) {
                Some(c) => c,
                None => continue,
            };
            let slot_limit_config = slot_limit_registry.get(self.slot_limit_config_id(fid));
            self.set_output_wake_thresholds(
                fid,
                config.output_products(),
                buffers,
                slot_limit_config,
            );
        }
    }

    /// Clears output wake thresholds for a batch of factories about to start.
    pub(crate) fn clear_output_wake_thresholds_batch(
        &self,
        ids: &[FactoryId],
        buffers: &mut ConnectionBufferArrays,
    ) {
        for &fid in ids {
            self.clear_output_wake_thresholds(fid, buffers);
        }
    }

    // === Input Wake Threshold API ===

    /// Sets wake thresholds on input buffers for an input-starved factory.
    ///
    /// Under typed ports, each requirement maps to exactly one buffer (1:1).
    /// Sets `wake_threshold = needed` on each input buffer with a deficit.
    pub(crate) fn set_input_wake_thresholds(
        &self,
        id: FactoryId,
        input_requirements: &[ItemBatch],
        buffers: &mut ConnectionBufferArrays,
    ) {
        let input_ids = self.input_buffer_ids(id);

        for (i, req) in input_requirements.iter().enumerate() {
            let Some(&buf_id) = input_ids.get(i) else {
                continue;
            };
            let Some(buf) = buffers.get(buf_id) else {
                continue;
            };
            let Some(input) = buf.as_input_item() else {
                continue;
            };

            let current = input.buffered_item_count();
            if current >= req.quantity {
                continue; // Already has enough
            }

            // threshold = needed: wake when count reaches this level
            let threshold = req.quantity;
            buffers
                .get_mut(buf_id)
                .unwrap()
                .as_input_item_mut()
                .unwrap()
                .set_wake_threshold(Some(threshold));
        }
    }

    /// Clears wake thresholds from all input buffers of a factory.
    ///
    /// Called when a factory starts a cycle (thresholds are stale once
    /// the factory will consume inputs from the buffers).
    ///
    /// Takes `&self` so callers can hold other borrows on disjoint fields.
    pub(crate) fn clear_input_wake_thresholds(
        &self,
        id: FactoryId,
        buffers: &mut ConnectionBufferArrays,
    ) {
        for &buf_id in self.input_buffer_ids(id) {
            if let Some(buf) = buffers.get_mut(buf_id)
                && let Some(input) = buf.as_input_item_mut()
            {
                input.clear_wake_threshold();
            }
        }
    }

    /// Sets input wake thresholds for a batch of input-starved factories.
    pub(crate) fn set_input_wake_thresholds_batch(
        &self,
        ids: &[FactoryId],
        buffers: &mut ConnectionBufferArrays,
    ) {
        for &fid in ids {
            let config = match self.configs.get(fid.idx()) {
                Some(c) => c,
                None => continue,
            };
            self.set_input_wake_thresholds(fid, config.input_requirements(), buffers);
        }
    }

    /// Clears input wake thresholds for a batch of factories about to start.
    pub(crate) fn clear_input_wake_thresholds_batch(
        &self,
        ids: &[FactoryId],
        buffers: &mut ConnectionBufferArrays,
    ) {
        for &fid in ids {
            self.clear_input_wake_thresholds(fid, buffers);
        }
    }

    // === Fluid Wake Threshold API ===

    /// Sets wake thresholds on fluid consumer buffers for a fluid-input-starved factory.
    ///
    /// For each fluid input with a deficit (level < volume_per_cycle), sets
    /// the consumer wake threshold to volume_per_cycle. Clears thresholds on
    /// buffers that no longer have a deficit (prevents stale thresholds when
    /// the blocking reason shifts from fluid to items).
    pub(crate) fn set_fluid_consumer_wake_thresholds(
        &self,
        id: FactoryId,
        fluid_buffers: &mut FluidBuffers,
    ) {
        let config = match self.configs.get(id.idx()) {
            Some(c) => c,
            None => return,
        };
        let consumer_ids = self.fluid_consumer_ids(id);
        for (i, req) in config.fluid_inputs.iter().enumerate() {
            let Some(&cid) = consumer_ids.get(i) else {
                continue;
            };
            // Skip detached buffers — can't set thresholds on disconnected consumers
            if fluid_buffers.consumer_network_id(cid).is_none() {
                continue;
            }
            let level = fluid_buffers.consumer_level(cid);
            if level >= req.volume_per_cycle {
                fluid_buffers.clear_consumer_wake_threshold(cid);
            } else {
                fluid_buffers.set_consumer_wake_threshold(cid, req.volume_per_cycle);
            }
        }
    }

    /// Clears wake thresholds from all fluid consumer buffers of a factory.
    pub(crate) fn clear_fluid_consumer_wake_thresholds(
        &self,
        id: FactoryId,
        fluid_buffers: &mut FluidBuffers,
    ) {
        for &cid in self.fluid_consumer_ids(id) {
            fluid_buffers.clear_consumer_wake_threshold(cid);
        }
    }

    /// Sets wake thresholds on fluid producer buffers for a fluid-output-blocked factory.
    ///
    /// For each fluid output with a deficit (space < volume_per_cycle), sets
    /// the producer wake threshold to volume_per_cycle (space needed). Clears
    /// thresholds on buffers that now have enough space (prevents stale
    /// thresholds when the blocking reason shifts from fluid to items).
    pub(crate) fn set_fluid_producer_wake_thresholds(
        &self,
        id: FactoryId,
        fluid_buffers: &mut FluidBuffers,
    ) {
        let config = match self.configs.get(id.idx()) {
            Some(c) => c,
            None => return,
        };
        let producer_ids = self.fluid_producer_ids(id);
        for (i, req) in config.fluid_outputs.iter().enumerate() {
            let Some(&pid) = producer_ids.get(i) else {
                continue;
            };
            // Skip detached buffers — can't set thresholds on disconnected producers
            if fluid_buffers.producer_network_id(pid).is_none() {
                continue;
            }
            let space = fluid_buffers.producer_capacity(pid) - fluid_buffers.producer_level(pid);
            if space >= req.volume_per_cycle {
                fluid_buffers.clear_producer_wake_threshold(pid);
            } else {
                fluid_buffers.set_producer_wake_threshold(pid, req.volume_per_cycle);
            }
        }
    }

    /// Clears wake thresholds from all fluid producer buffers of a factory.
    pub(crate) fn clear_fluid_producer_wake_thresholds(
        &self,
        id: FactoryId,
        fluid_buffers: &mut FluidBuffers,
    ) {
        for &pid in self.fluid_producer_ids(id) {
            fluid_buffers.clear_producer_wake_threshold(pid);
        }
    }

    /// Sets fluid consumer wake thresholds for a batch of factories.
    pub(crate) fn set_fluid_consumer_wake_thresholds_batch(
        &self,
        ids: &[FactoryId],
        fluid_buffers: &mut FluidBuffers,
    ) {
        for &fid in ids {
            self.set_fluid_consumer_wake_thresholds(fid, fluid_buffers);
        }
    }

    /// Clears fluid consumer wake thresholds for a batch of factories.
    pub(crate) fn clear_fluid_consumer_wake_thresholds_batch(
        &self,
        ids: &[FactoryId],
        fluid_buffers: &mut FluidBuffers,
    ) {
        for &fid in ids {
            self.clear_fluid_consumer_wake_thresholds(fid, fluid_buffers);
        }
    }

    /// Sets fluid producer wake thresholds for a batch of factories.
    pub(crate) fn set_fluid_producer_wake_thresholds_batch(
        &self,
        ids: &[FactoryId],
        fluid_buffers: &mut FluidBuffers,
    ) {
        for &fid in ids {
            self.set_fluid_producer_wake_thresholds(fid, fluid_buffers);
        }
    }

    /// Clears fluid producer wake thresholds for a batch of factories.
    pub(crate) fn clear_fluid_producer_wake_thresholds_batch(
        &self,
        ids: &[FactoryId],
        fluid_buffers: &mut FluidBuffers,
    ) {
        for &fid in ids {
            self.clear_fluid_producer_wake_thresholds(fid, fluid_buffers);
        }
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
    /// - Powered factories: batch power accounting based on accumulated power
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
            let needs_fast_forward = current_tick - last_computed > 0;
            let is_mid_cycle = self.remaining_ticks_in_cycle[idx] > 0;

            if needs_fast_forward
                && is_mid_cycle
                && let Some(config) = self.configs.get(idx)
            {
                if config.power_role.is_consumer() {
                    if let Some(network_id) = config.network_id {
                        // Consumer with network - group by network for batch power accounting
                        self.network_groups_cache
                            .entry(network_id.0 as usize)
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

        // Process each network batch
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
                // Apply batch power accounting
                crate::utils::batch_ops::batch_power_accounting(
                    &mut self.remaining_ticks_in_cycle,
                    &mut self.last_observed_power,
                    &factory_indices,
                    power_delivered,
                );

                // Mark as computed
                crate::utils::batch_fill(
                    &mut self.last_computed_tick,
                    &factory_indices,
                    current_tick,
                );

                // Track only completed factories - classification handles mid_cycle naturally
                for &idx in &factory_indices {
                    if self.remaining_ticks_in_cycle[idx] == 0 {
                        let fid = FactoryId::new(idx as u16);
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
            let remaining =
                (self.remaining_ticks_in_cycle[idx] as u32).saturating_sub(elapsed) as u16;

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
    /// Uses batch operations for large uniform-satisfaction batches at full power.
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

        // Use batch path for large uniform batches at full power (fastest path - no division)
        if uniform && factories.len() >= 8 && first_satisfaction >= POWER_SCALE {
            // At full power, expected_ticks == remaining
            let indices: Vec<usize> = factories.iter().map(|(fid, _)| fid.idx()).collect();

            {
                let _span = tracing::trace_span!("batch_wake_schedule_uniform").entered();
                crate::utils::batch_ops::batch_compute_wake_times(
                    &self.remaining_ticks_in_cycle,
                    &mut self.wake_at_tick,
                    &indices,
                    current_tick,
                );
            }

            MidCycleBatchResult {
                batch_uniform: true,
                batch_variable: false,
                factories_processed: factories.len(),
            }
        } else if factories.len() >= 8 {
            // Variable batch path: handles different satisfaction values per factory
            let indices: Vec<usize> = factories.iter().map(|(fid, _)| fid.idx()).collect();
            let satisfactions: Vec<u64> = factories.iter().map(|(_, sat)| *sat).collect();

            {
                let _span = tracing::trace_span!("batch_wake_schedule_variable").entered();
                crate::utils::batch_ops::batch_compute_wake_times_variable(
                    &self.remaining_ticks_in_cycle,
                    &mut self.wake_at_tick,
                    &indices,
                    &satisfactions,
                    current_tick,
                );
            }

            MidCycleBatchResult {
                batch_uniform: false,
                batch_variable: true,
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

                    // Clear old wake and set new one (don't use wake() which keeps earlier times).
                    // No bitmap arg: this rescheduling is internal to the factory arena
                    // and the satisfaction change that triggered it is already reflected via
                    // `sync_satisfaction_changed` on Segment.
                    self.clear_scheduled_wake(fid);
                    self.wake(fid, current_tick + expected_ticks, None);
                }
            }

            MidCycleBatchResult {
                batch_uniform: false,
                batch_variable: false,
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
    /// Uses batch operations for state updates when beneficial.
    pub fn emit_outputs_batch(
        &mut self,
        factories: &[FactoryId],
        current_tick: Ticks,
        buffers: &mut ConnectionBufferArrays,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> Vec<FactoryId> {
        let _span = tracing::trace_span!("emit_outputs_batch").entered();
        let mut produced = Vec::with_capacity(factories.len());

        // Pass 1: Emit outputs (scalar - each factory has different output products)
        {
            let _scalar_span = tracing::trace_span!("scalar_emit_outputs").entered();
            for &fid in factories {
                if let Some(config) = self.config(fid) {
                    let slot_limit_config = slot_limit_registry.get(self.slot_limit_config_id(fid));
                    self.emit_outputs(fid, config.output_products(), buffers, slot_limit_config);
                    produced.push(fid);
                }
            }
        }

        let _batch_span = tracing::trace_span!("batch_state_update").entered();
        // Pass 2: Batch update state
        let indices: Vec<usize> = factories.iter().map(|fid| fid.idx()).collect();

        // Set remaining_ticks_in_cycle to 0 for all
        crate::utils::batch_fill(&mut self.remaining_ticks_in_cycle, &indices, 0);

        // Mark computed for all
        crate::utils::batch_fill(&mut self.last_computed_tick, &indices, current_tick);

        // NOTE: No wake scheduling here - consume_start_batch handles it

        produced
    }

    /// Consume inputs and start a new cycle for a batch of factories.
    ///
    /// Returns list of factories that successfully started a new cycle.
    ///
    /// Always uses full `ticks_per_cycle` for the new cycle (atomic emit+start semantics).
    ///
    /// Uses batch operations for state updates when beneficial.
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
            let Some(config) = self.config(fid) else {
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

        // Pass 2: Clear scheduled wake for failed factories
        if !failed_ids.is_empty() {
            let failed_indices: Vec<usize> = failed_ids.iter().map(|fid| fid.idx()).collect();
            crate::utils::batch_fill(&mut self.wake_at_tick, &failed_indices, TICK_NEVER);
        }

        // Pass 3: Schedule wake for all started factories
        if !started_indices.is_empty() {
            crate::utils::batch_ops::batch_compute_wake_times(
                &self.remaining_ticks_in_cycle,
                &mut self.wake_at_tick,
                &started_indices,
                current_tick,
            );
        }

        // Pass 4: Batch mark computed for all started factories
        if !started_indices.is_empty() {
            crate::utils::batch_fill(&mut self.last_computed_tick, &started_indices, current_tick);
        }

        started
    }

    // === Slice Accessors (test-only) ===

    #[cfg(test)]
    pub fn remaining_ticks_slice(&self) -> &[u16] {
        &self.remaining_ticks_in_cycle
    }

    #[cfg(test)]
    pub fn remaining_ticks_slice_mut(&mut self) -> &mut [u16] {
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

    /// Verifies the internal invariants of the factory arrays, panicking when something is inconsistent.
    ///
    /// This is only compiled when the `sanity-check` feature is enabled.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        let len = self.wake_at_tick.len();

        // 1. Parallel array lengths all match
        debug_assert_eq!(self.remaining_ticks_in_cycle.len(), len);
        debug_assert_eq!(self.last_computed_tick.len(), len);
        debug_assert_eq!(self.ticks_per_cycle_stored.len(), len);
        debug_assert_eq!(self.input_buffer_ids.entity_count(), len);
        debug_assert_eq!(self.output_buffer_ids.entity_count(), len);
        debug_assert_eq!(self.configs.len(), len);
        debug_assert_eq!(self.slot_limit_config_ids.len(), len);
        debug_assert_eq!(self.last_observed_power.len(), len);
        debug_assert_eq!(self.is_online.len(), len);
        debug_assert_eq!(self.generations.len(), len);
        debug_assert_eq!(self.fluid_consumer_ids.entity_count(), len);
        debug_assert_eq!(self.fluid_producer_ids.entity_count(), len);

        // 2. Bitmaps have sufficient capacity
        debug_assert!(
            self.is_alive.len() >= len,
            "is_alive bitmap too small: len()={}, arrays.len()={}",
            self.is_alive.len(),
            len
        );

        // 3. Free list validity
        for &idx in &self.free_list {
            let idx_usize = idx as usize;
            debug_assert!(
                idx_usize < len,
                "free_list contains out-of-bounds index {}",
                idx
            );
            debug_assert!(
                !self.is_alive.get(idx_usize),
                "free_list index {} is marked alive",
                idx
            );
        }

        // 4. Alive count consistency
        let actual_alive = self.is_alive.iter_set_bits().count();
        let expected_alive = len - self.dead_count;
        debug_assert_eq!(
            actual_alive, expected_alive,
            "alive bitmap count={} != len - dead_count={}",
            actual_alive, expected_alive
        );

        // 5. Per-alive-factory invariants
        for idx in self.is_alive.iter_set_bits() {
            // 5a. remaining_ticks_in_cycle <= ticks_per_cycle
            debug_assert!(
                self.remaining_ticks_in_cycle[idx] <= self.ticks_per_cycle_stored[idx],
                "factory[{}]: remaining_ticks={} > ticks_per_cycle={}",
                idx,
                self.remaining_ticks_in_cycle[idx],
                self.ticks_per_cycle_stored[idx]
            );

            // 5b. ticks_per_cycle must be >= 1
            debug_assert!(
                self.ticks_per_cycle_stored[idx] >= 1,
                "factory[{}]: ticks_per_cycle must be >= 1, got {}",
                idx,
                self.ticks_per_cycle_stored[idx]
            );

            // 5c. Buffer count >= recipe requirement count
            if let Some(recipe) = &self.configs[idx].recipe {
                debug_assert!(
                    self.input_buffer_ids.entity_len(idx) >= recipe.input_requirements.len(),
                    "factory[{}]: input_buffer_ids.len()={} < recipe inputs.len()={}",
                    idx,
                    self.input_buffer_ids.entity_len(idx),
                    recipe.input_requirements.len()
                );
                debug_assert!(
                    self.output_buffer_ids.entity_len(idx) >= recipe.output_products.len(),
                    "factory[{}]: output_buffer_ids.len()={} < recipe outputs.len()={}",
                    idx,
                    self.output_buffer_ids.entity_len(idx),
                    recipe.output_products.len()
                );

                // 5d. Fluid buffer count >= recipe fluid requirement count
                debug_assert!(
                    self.fluid_consumer_ids.entity_len(idx) >= recipe.fluid_inputs.len(),
                    "factory[{}]: fluid_consumer_ids.len()={} < recipe fluid_inputs.len()={}",
                    idx,
                    self.fluid_consumer_ids.entity_len(idx),
                    recipe.fluid_inputs.len()
                );
                debug_assert!(
                    self.fluid_producer_ids.entity_len(idx) >= recipe.fluid_outputs.len(),
                    "factory[{}]: fluid_producer_ids.len()={} < recipe fluid_outputs.len()={}",
                    idx,
                    self.fluid_producer_ids.entity_len(idx),
                    recipe.fluid_outputs.len()
                );
            }
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self) {}
}

// =============================================================================
// TombstonedArrays + WakeableArrays Trait Implementations
// =============================================================================

crate::utils::soa_macros::impl_tombstoned_arrays!(
    FactoryArrays,
    FactoryId,
    narrow,
    u16,
    generation = FactoryGeneration,
    columns = [
        wake_at_tick,
        remaining_ticks_in_cycle,
        last_computed_tick,
        ticks_per_cycle_stored,
        flat(input_buffer_ids),
        flat(output_buffer_ids),
        configs,
        slot_limit_config_ids,
        last_observed_power,
        is_online,
        flat(fluid_consumer_ids),
        flat(fluid_producer_ids),
    ]
);

impl WakeableArrays for FactoryArrays {
    const WAKE_TRACE_KIND: crate::utils::wake_trace::WakeKind =
        crate::utils::wake_trace::WakeKind::Factory;

    #[inline]
    fn wake_at_tick_slice(&self) -> &[Ticks] {
        &self.wake_at_tick
    }

    #[inline]
    fn wake_at_tick_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.wake_at_tick
    }

    fn drain_due_parts(&mut self) -> (&PackedBitmap, &mut [Ticks]) {
        (&self.is_alive, &mut self.wake_at_tick)
    }

    #[inline]
    fn mark_dirty_in_tracking(
        tracking: &mut crate::utils::CacheTracking,
        arena_len: usize,
        id: FactoryId,
    ) {
        tracking.mark_factory_dirty(arena_len, id);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::logistics::ConnectionBufferArrays;
    use crate::logistics::config::SlotLimitConfig;
    use crate::utils::WakeableArrays;
    use factory_types::{ItemType, SlotLimitConfigId};

    const INPUT_TYPE: ItemType = 1;
    const OUTPUT_TYPE: ItemType = 2;
    const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

    fn test_slot_limit_config() -> SlotLimitConfig {
        SlotLimitConfig::unlimited()
    }

    // === Helper for tests that don't need buffer I/O ===
    // Uses add_from_config for tests that only exercise non-I/O behavior
    // (e.g., wake scheduling tests, power accounting tests)

    pub(crate) fn sample_factory(arrays: &mut FactoryArrays, ticks_per_cycle: u16) -> FactoryId {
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
                fluid_inputs: Vec::new(),
                fluid_outputs: Vec::new(),
            },
            ticks_per_cycle,
            TEST_CONFIG_ID,
        )
    }

    #[test]
    fn factory_compact_tail_drops_trailing_dead_slots() {
        let mut arr = FactoryArrays::new();
        let ids: Vec<_> = (0..10).map(|_| sample_factory(&mut arr, 3)).collect();
        for id in ids.iter().skip(5) {
            arr.remove(*id, None);
        }
        arr.compact_tail();
        assert_eq!(arr.len(), 5);
        assert_eq!(arr.dead_count(), 0);
        let new_id = sample_factory(&mut arr, 3);
        assert_eq!(new_id.idx(), 5);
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
        let fid = sample_factory(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_scheduled_wake(fid);

        // Schedule wake for tick 100
        arrays.wake(fid, 100, None);

        // Attempt to reschedule to tick 200 - should be ignored (keep earlier)
        arrays.wake(fid, 200, None);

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
        let fid = sample_factory(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_scheduled_wake(fid);

        // Schedule wake for tick 200
        arrays.wake(fid, 200, None);

        // Reschedule to tick 100 (earlier)
        arrays.wake(fid, 100, None);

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
        let fid = sample_factory(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_scheduled_wake(fid);

        // Schedule wake for tick 100
        arrays.wake(fid, 100, None);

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
        let fid = sample_factory(&mut arrays, 3);

        // Clear the initial awake state
        arrays.clear_scheduled_wake(fid);

        // Schedule wake at tick 51
        arrays.wake(fid, 51, None);

        // Wake not yet due at tick 50
        assert_eq!(arrays.get_wake_at_tick(fid), 51);

        // Wake again with same tick - should be de-duplicated (no-op)
        arrays.wake(fid, 51, None);

        assert_eq!(
            arrays.get_wake_at_tick(fid),
            51,
            "wake_at_tick should not change after de-duplicated wake"
        );
    }

    #[test]
    fn factory_arrays_wake_sets_tick() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 3);

        // Clear the initial awake state
        arrays.clear_scheduled_wake(fid);

        // Schedule wake at tick 51
        arrays.wake(fid, 51, None);

        // Wake scheduled at tick 51 (not due at 50, due at 51+)
        assert_eq!(arrays.get_wake_at_tick(fid), 51);
    }

    #[test]
    fn factory_arrays_overdue_wake_on_load() {
        let mut arrays = FactoryArrays::new();

        let config = FactoryConfig {
            recipe: Some(Recipe::new(vec![], vec![])),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        };
        let fid = arrays.add(config, 10, TEST_CONFIG_ID);
        // Set up mid-cycle state: remaining=5, wake at tick 100, last computed at 95
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 95);
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 100, None);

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
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        };
        let fid = arrays.add(config, 10, TEST_CONFIG_ID);
        arrays.set_remaining_ticks_in_cycle(fid, 5);
        arrays.mark_computed(fid, 95);
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 100, None);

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
        let fid = sample_factory(&mut arrays, 3);

        // Clear initial awake state from factory creation
        arrays.clear_scheduled_wake(fid);

        // Schedule 100 wakes at increasing ticks - only first should stick
        for tick in 0..100 {
            arrays.wake(fid, tick * 10, None);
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
        let fid = sample_factory(&mut arrays, 100); // 100-tick cycle

        // Clear initial awake state
        arrays.clear_scheduled_wake(fid);

        // Factory starts cycle at tick 0, schedules wake at tick 100
        // (Simulating: factory consumed inputs, scheduled completion)
        arrays.wake(fid, 100, None);
        arrays.set_remaining_ticks_in_cycle(fid, 100);

        // At tick 50, power drops - power system schedules wake for tick 51
        // (Simulating: the power phase detects the network dropped, schedules a wake)
        arrays.wake(fid, 51, None); // Earlier wake replaces tick 100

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
        let fid = sample_factory(&mut arrays, 100);

        arrays.clear_scheduled_wake(fid);

        // Factory was mid-cycle with remaining=50, power dropped at tick 50
        // Remaining work = 50 more ticks
        arrays.set_remaining_ticks_in_cycle(fid, 50);

        // Power returns at tick 200 - power system schedules wake for tick 201
        // (Simulating: PowerNetwork distributes energy via satisfaction ratio)
        arrays.wake(fid, 201, None);

        // Factory due to run at tick 201
        assert_eq!(arrays.get_wake_at_tick(fid), 201);

        // Process tick 201 - factory wakes and reschedules for completion
        let awake = arrays.drain_due(201);
        assert_eq!(awake.len(), 1);

        // Factory resumes: schedules wake at 201 + 50 = 251
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 251, None);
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
        let fid = sample_factory(&mut arrays, 100);

        arrays.clear_scheduled_wake(fid);

        // Factory starts cycle at tick 0, schedules completion at tick 100
        arrays.wake(fid, 100, None);
        arrays.set_remaining_ticks_in_cycle(fid, 100);
        arrays.mark_computed(fid, 0);

        // Power drops at tick 30 (30 ticks of work done)
        // Factory wakes, remaining = 100 - 30 = 70
        arrays.wake(fid, 31, None);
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
        arrays.wake(fid, 501, None);
        let awake = arrays.drain_due(501);
        assert_eq!(awake.len(), 1);

        // Factory resumes with remaining = 70 (NOT 0!)
        // Total cycle should take 30 (before dropout) + 70 (after restore) = 100 active ticks
        // Wall clock: 0-30 (active), 30-500 (paused), 500-570 (active) = 600 total but only 100 active
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 570, None); // 500 + 70 = 570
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
        let fid = sample_factory(&mut arrays, 100);

        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 100, None);
        arrays.set_remaining_ticks_in_cycle(fid, 100);

        // First dropout at tick 20 (20 ticks done, 80 remaining)
        arrays.wake(fid, 21, None);
        let _ = arrays.drain_due(21);
        arrays.clear_scheduled_wake(fid);
        arrays.clear_scheduled_wake(fid);
        arrays.set_remaining_ticks_in_cycle(fid, 80);

        // First restore at tick 50
        arrays.wake(fid, 51, None);
        let _ = arrays.drain_due(51);
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 130, None); // 50 + 80 = 130

        // Second dropout at tick 70 (20 more ticks done, 60 remaining)
        arrays.wake(fid, 71, None);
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
        arrays.wake(fid, 201, None);
        let _ = arrays.drain_due(201);
        arrays.clear_scheduled_wake(fid);
        arrays.wake(fid, 260, None); // 200 + 60 = 260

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
        let fid = sample_factory(&mut arrays, 10);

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
        let fid = sample_factory(&mut arrays, 10);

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
        let fid = sample_factory(&mut arrays, 10);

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
                fluid_inputs: Vec::new(),
                fluid_outputs: Vec::new(),
            },
            10,
            TEST_CONFIG_ID,
        );

        let mut registry = SlotLimitConfigRegistry::new();
        let _ = registry.add(SlotLimitConfig::new(1));
        let config = registry.get(TEST_CONFIG_ID);
        // Allocate output buffer with capacity 1 (from config)
        let output_buf =
            buffers.allocate_output_item(TEST_CONFIG_ID, Some(1), BufferFilter::Typed(1));
        arrays.set_output_buffer_ids(fid, &[output_buf]);

        // Empty buffer → has space
        assert!(arrays.has_output_space(fid, &buffers, &registry));

        // Fill buffer → no space
        buffers
            .get_mut(output_buf)
            .unwrap()
            .as_output_item_mut()
            .unwrap()
            .inc_item_count(1, 1, config);
        assert!(!arrays.has_output_space(fid, &buffers, &registry));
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
                fluid_inputs: Vec::new(),
                fluid_outputs: Vec::new(),
            },
            10,
            TEST_CONFIG_ID,
        );

        let config = test_slot_limit_config();
        let input_buf = buffers.allocate_input_item(TEST_CONFIG_ID, BufferFilter::Typed(1));
        arrays.set_input_buffer_ids(fid, &[input_buf]);

        // No inputs → false
        assert!(!arrays.has_inputs_available(fid, &buffers));

        // Add inputs → true
        buffers
            .get_mut(input_buf)
            .unwrap()
            .as_input_item_mut()
            .unwrap()
            .inc_item_count(1, 2, &config);
        assert!(arrays.has_inputs_available(fid, &buffers));
    }

    #[test]
    fn batch_classification_ignores_is_awake_flag() {
        use crate::power::POWER_SCALE;

        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 10);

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
        let fid0 = sample_factory(&mut arrays, 10);
        let fid1 = sample_factory(&mut arrays, 10);

        // Set up mid-cycle state (power accounting has already updated remaining)
        arrays.set_remaining_ticks_in_cycle(fid0, 5);
        arrays.set_remaining_ticks_in_cycle(fid1, 3);
        arrays.wake(fid0, 100, None);
        arrays.wake(fid1, 100, None);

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
        let fid0 = sample_factory(&mut arrays, 10);
        let fid1 = sample_factory(&mut arrays, 10);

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
        let _fid0 = sample_factory(&mut arrays, 10);
        let fid1 = sample_factory(&mut arrays, 20);

        assert_eq!(arrays.remaining_ticks_slice().len(), 2);
        assert_eq!(arrays.wake_at_tick_slice().len(), 2);
        assert_eq!(arrays.last_computed_tick_slice().len(), 2);

        // Verify mutable access works
        arrays.remaining_ticks_slice_mut()[0] = 42;
        assert_eq!(arrays.remaining_ticks_in_cycle(FactoryId::new(0)), 42);

        // wake() keeps earlier wake, so clear first then wake
        arrays.clear_scheduled_wake(fid1);
        arrays.wake(fid1, 100, None);
        assert_eq!(arrays.get_wake_at_tick(fid1), 100);
    }

    // =========================================================================
    // state() and progress() tests
    // =========================================================================

    #[test]
    fn state_returns_none_for_invalid_id() {
        let arrays = FactoryArrays::new();
        let invalid_id = FactoryId::new(999);
        assert!(arrays.state(invalid_id).is_none());
        assert!(arrays.progress(invalid_id).is_none());
    }

    #[test]
    fn state_returns_correct_values() {
        let mut arrays = FactoryArrays::new();
        let fid = sample_factory(&mut arrays, 100);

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
        let fid = sample_factory(&mut arrays, 100);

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
        let fid0 = sample_factory(&mut arrays, 10);
        let fid1 = sample_factory(&mut arrays, 20);
        let fid2 = sample_factory(&mut arrays, 30);

        let alive: Vec<_> = arrays.alive_factories().collect();
        assert_eq!(alive.len(), 3);
        assert!(alive.contains(&fid0));
        assert!(alive.contains(&fid1));
        assert!(alive.contains(&fid2));
    }

    #[test]
    fn alive_factories_excludes_removed() {
        let mut arrays = FactoryArrays::new();
        let fid0 = sample_factory(&mut arrays, 10);
        let fid1 = sample_factory(&mut arrays, 20);
        let fid2 = sample_factory(&mut arrays, 30);

        // Remove the middle factory
        arrays.remove(fid1, None);

        let alive: Vec<_> = arrays.alive_factories().collect();
        assert_eq!(alive.len(), 2);
        assert!(alive.contains(&fid0));
        assert!(!alive.contains(&fid1)); // Should be excluded
        assert!(alive.contains(&fid2));
    }
}
