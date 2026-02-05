//! Runtime modification API for segments.
//!
//! This module provides a batched mutation API for adding and removing nodes and edges
//! from segments at runtime. Changes are queued and applied atomically on `commit()`.
//!
//! # Usage
//!
//! ```ignore
//! let mut mutation = segment.begin_mutation();
//!
//! // Add new nodes (get pending IDs)
//! let factory = mutation.add_factory(spec);
//! let storage = mutation.add_storage(capacity);
//!
//! // Connect with pending IDs
//! mutation.add_edge(PendingEdgeSpec {
//!     from: BufferedNodeRef::PendingFactory(factory),
//!     from_index: 0,
//!     to: BufferedNodeRef::PendingStorage(storage),
//!     to_index: 0,
//!     belt_length: 1000,
//!     belt_speed: 100,
//! });
//!
//! // Remove existing nodes
//! mutation.remove_factory(old_factory_id);
//!
//! // Apply all changes atomically
//! let result = mutation.commit()?;
//! ```
//!
//! # No-Recipe Factories
//!
//! Factories can be created without a recipe using [`FactorySpec::without_recipe`].
//! These factories remain completely idle until a recipe is set via the mutation API.
//!
//! ```ignore
//! // Create factory without recipe (idle until recipe is set)
//! let mut mutation = segment.begin_mutation();
//! let pending = mutation.add_factory(FactorySpec::without_recipe(PowerRole::None, 1, 1));
//! let result = mutation.commit()?;
//! let factory_id = result.factory(pending).unwrap();
//!
//! // Later, set a recipe to activate the factory
//! let mut mutation = segment.begin_mutation();
//! mutation.set_factory_recipe(factory_id, recipe, ticks_per_cycle);
//! let result = mutation.commit()?;
//! // result.recipe_changes contains info about allocated buffers
//! ```
//!
//! # Recipe Modification
//!
//! The mutation API supports three recipe operations:
//!
//! - [`SegmentMutation::resize_factory_buffers`] - Resize factory buffers independently
//! - [`SegmentMutation::set_factory_recipe`] - Set or change recipe (requires sufficient buffers)
//! - [`SegmentMutation::clear_factory_recipe`] - Clear recipe, returning factory to idle
//! - [`SegmentMutation::set_factory_recipe_with_buffers`] - Convenience: resize + set recipe
//!
//! Recipe and buffer changes are reported in [`CommitResult::recipe_changes`].

use crate::logistics::{
    Belt, BufferRef, ConnectionBufferId, MultiStack, PortDirection, RouterPort, RouterPortKind,
    Stack, Storage,
};
use crate::production::factory::DisplacedStack;
use crate::production::factory::FactoryBufferConfig;
use crate::production::{BufferParams, FactoryConfig, Recipe, RecipeChangeError};
use crate::utils::TombstonedArrays;
use crate::utils::soa_lifecycle::WakeableArrays;
use crate::world::Segment;
use crate::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
};
use factory_types::{
    BeltId, FactoryId, ItemBatch, ItemType, NodeId, Power, PowerNetworkId, PowerNodeId, PowerRole,
    RouterId, SegmentLocalStationId, StationSlotId, StorageId, Ticks,
};
use std::collections::HashMap;

/// Default buffer limit for factory inputs/outputs when created via mutation API.
const DEFAULT_BUFFER_LIMIT: u16 = 100;
/// Default output stack size for factory outputs when created via mutation API.
const DEFAULT_OUTPUT_STACK_SIZE: u16 = 10;

// =============================================================================
// Pending ID Types
// =============================================================================

/// Pending factory ID for a factory that will be created on commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PendingFactoryId(pub usize);

/// Pending storage ID for a storage container that will be created on commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PendingStorageId(pub usize);

/// Pending router ID for a router that will be created on commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PendingRouterId(pub usize);

/// Pending belt ID for a belt that will be created on commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PendingBeltId(pub usize);

// =============================================================================
// Connection Target Types
// =============================================================================

/// Reference to a buffered node (factory, storage, station slot).
///
/// Buffered nodes have pre-allocated connection buffers that are selected by index.
/// This is in contrast to routers, which dynamically create ports on connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BufferedNodeRef {
    /// An existing factory in the segment.
    ExistingFactory(FactoryId),
    /// An existing storage container in the segment.
    ExistingStorage(StorageId),
    /// An existing station slot in the segment.
    ExistingStationSlot(SegmentLocalStationId, StationSlotId),
    /// A factory that will be created by this mutation.
    PendingFactory(PendingFactoryId),
    /// A storage container that will be created by this mutation.
    PendingStorage(PendingStorageId),
}

impl From<FactoryId> for BufferedNodeRef {
    fn from(id: FactoryId) -> Self {
        BufferedNodeRef::ExistingFactory(id)
    }
}

impl From<StorageId> for BufferedNodeRef {
    fn from(id: StorageId) -> Self {
        BufferedNodeRef::ExistingStorage(id)
    }
}

impl From<PendingFactoryId> for BufferedNodeRef {
    fn from(id: PendingFactoryId) -> Self {
        BufferedNodeRef::PendingFactory(id)
    }
}

impl From<PendingStorageId> for BufferedNodeRef {
    fn from(id: PendingStorageId) -> Self {
        BufferedNodeRef::PendingStorage(id)
    }
}

/// Reference to a router, either existing or pending creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RouterRef {
    /// An existing router in the segment.
    Existing(RouterId),
    /// A router that will be created by this mutation.
    Pending(PendingRouterId),
}

impl From<RouterId> for RouterRef {
    fn from(id: RouterId) -> Self {
        RouterRef::Existing(id)
    }
}

impl From<PendingRouterId> for RouterRef {
    fn from(id: PendingRouterId) -> Self {
        RouterRef::Pending(id)
    }
}

/// Connection target specifying both the node and connection-type-specific information.
///
/// This enum encodes the two fundamentally different connection models:
/// - **Buffered**: Factory, storage, and station slot connections select a pre-allocated
///   buffer by index.
/// - **Router**: Router connections specify the port kind (priority vs round-robin);
///   the direction (input/output) is determined by context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnectionTarget {
    /// Connect to a buffered node at a specific port index.
    Buffered {
        /// The buffered node to connect to.
        node: BufferedNodeRef,
        /// The port index on the node (selects which buffer to use).
        index: usize,
    },
    /// Connect to a router with the specified port kind.
    ///
    /// Direction (input/output) is determined by context:
    /// - `from` endpoint = output from the router
    /// - `to` endpoint = input to the router
    Router {
        /// The router to connect to.
        router: RouterRef,
        /// Whether this is a priority or round-robin port.
        kind: RouterPortKind,
    },
}

impl ConnectionTarget {
    /// Create a connection target for a factory at the given port index.
    pub fn factory(id: FactoryId, index: usize) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::ExistingFactory(id),
            index,
        }
    }

    /// Create a connection target for a storage at the given port index.
    pub fn storage(id: StorageId, index: usize) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::ExistingStorage(id),
            index,
        }
    }

    /// Create a connection target for a router with the given port kind.
    pub fn router(id: RouterId, kind: RouterPortKind) -> Self {
        ConnectionTarget::Router {
            router: RouterRef::Existing(id),
            kind,
        }
    }

    /// Create a connection target for a router with a round-robin port.
    pub fn router_rr(id: RouterId) -> Self {
        Self::router(id, RouterPortKind::RoundRobin)
    }

    /// Create a connection target for a router with a priority port.
    pub fn router_priority(id: RouterId) -> Self {
        Self::router(id, RouterPortKind::Priority)
    }

    /// Create a connection target for a pending factory at the given port index.
    pub fn pending_factory(id: PendingFactoryId, index: usize) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::PendingFactory(id),
            index,
        }
    }

    /// Create a connection target for a pending storage at the given port index.
    pub fn pending_storage(id: PendingStorageId, index: usize) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::PendingStorage(id),
            index,
        }
    }

    /// Create a connection target for a pending router with the given port kind.
    pub fn pending_router(id: PendingRouterId, kind: RouterPortKind) -> Self {
        ConnectionTarget::Router {
            router: RouterRef::Pending(id),
            kind,
        }
    }
}

// =============================================================================
// Edge Specification
// =============================================================================

/// Specification for a pending edge (belt connection) between buffered nodes.
///
/// This is used for factory-to-factory, factory-to-storage, and similar connections
/// where both endpoints are buffered nodes. For connections involving routers,
/// use [`DanglingBeltSpec`] with [`ConnectionTarget::Router`].
#[derive(Debug, Clone)]
pub struct PendingEdgeSpec {
    /// Source node for items (must be a buffered node).
    pub from: BufferedNodeRef,
    /// Output connection index on the source node.
    pub from_index: usize,
    /// Destination node for items (must be a buffered node).
    pub to: BufferedNodeRef,
    /// Input connection index on the destination node.
    pub to_index: usize,
    /// Belt length in distance units.
    pub belt_length: u32,
    /// Belt speed (distance units per tick).
    pub belt_speed: u32,
}

// =============================================================================
// Dangling Belt Types
// =============================================================================

/// Reference to a belt endpoint, which may be connected or dangling.
#[derive(Debug, Clone, Copy)]
pub enum BeltEndpointRef {
    /// Connected to a target (buffered node or router).
    Connected(ConnectionTarget),
    /// Unconnected endpoint.
    Dangling,
}

/// Spec for creating a belt with optional endpoints.
///
/// This is the general-purpose belt creation API that supports all connection types,
/// including routers. For simple factory-to-factory connections, [`PendingEdgeSpec`]
/// provides a more concise API.
#[derive(Debug, Clone)]
pub struct DanglingBeltSpec {
    /// Source endpoint (where items enter the belt).
    pub from: BeltEndpointRef,
    /// Destination endpoint (where items leave the belt).
    pub to: BeltEndpointRef,
    /// Belt length in distance units.
    pub belt_length: u32,
    /// Belt speed (distance units per tick).
    pub belt_speed: u32,
}

/// Which end of a belt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeltEnd {
    /// The front (sink/output) end of the belt.
    Front,
    /// The back (source/input) end of the belt.
    Back,
}

// =============================================================================
// Endpoint Change (for reconnection)
// =============================================================================

/// Describes how a belt endpoint should change during a reconnection.
#[derive(Debug, Clone)]
pub enum EndpointChange {
    /// Keep the current endpoint as-is (no change).
    Keep,
    /// Disconnect this endpoint (make it dangling).
    Disconnect,
    /// Connect this endpoint to the specified target.
    ///
    /// For buffered nodes (factory, storage, station slot), the target includes
    /// the port index. For routers, the target includes the port kind (priority
    /// or round-robin), and direction is derived from which side of the edge
    /// this change is applied to.
    Connect(ConnectionTarget),
}

// =============================================================================
// Mutation Errors
// =============================================================================

/// Errors that can occur during segment mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MutationError {
    /// Referenced factory was not found or has been removed.
    FactoryNotFound(FactoryId),
    /// Referenced storage was not found or has been removed.
    StorageNotFound(StorageId),
    /// Referenced router was not found or has been removed.
    RouterNotFound(RouterId),
    /// Referenced belt was not found or has been removed.
    BeltNotFound(BeltId),
    /// Invalid edge endpoint (pending ID doesn't exist or node type mismatch).
    InvalidEdgeEndpoint {
        edge_index: usize,
        endpoint: ConnectionTarget,
    },
    /// Duplicate connection on the same slot.
    DuplicateConnection { target: ConnectionTarget },
    /// Belt has both endpoints pointing to dead/removed nodes.
    DanglingEdge { belt: BeltId },
    /// Cannot remove node with active connections (use cascade removal).
    NodeHasConnections { node: BufferedNodeRef },
    /// Cannot extend a belt end that is connected to a node.
    CannotExtendConnectedEnd { belt: BeltId, end: BeltEnd },
    /// Belt end is not dangling (cannot connect an already-connected end).
    BeltEndNotDangling { belt: BeltId, end: BeltEnd },
    /// Belt end is already dangling (cannot disconnect an already-dangling end).
    BeltEndAlreadyDangling { belt: BeltId, end: BeltEnd },
    /// Referenced station slot was not found.
    StationSlotNotFound {
        station: SegmentLocalStationId,
        slot: StationSlotId,
    },
    /// Reconnection would create a forbidden router-to-router edge.
    RouterToRouterEdge { belt: BeltId },
    /// Shrink amount exceeds belt length.
    ShrinkExceedsBeltLength {
        belt: BeltId,
        amount: u32,
        length: u32,
    },
    /// A recipe operation (resize, set, or clear) failed on a factory.
    RecipeOperationFailed {
        factory: FactoryId,
        source: RecipeChangeError,
    },
}

impl std::fmt::Display for MutationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FactoryNotFound(id) => write!(f, "Factory not found: {:?}", id),
            Self::StorageNotFound(id) => write!(f, "Storage not found: {:?}", id),
            Self::RouterNotFound(id) => write!(f, "Router not found: {:?}", id),
            Self::BeltNotFound(id) => write!(f, "Belt not found: {:?}", id),
            Self::InvalidEdgeEndpoint {
                edge_index,
                endpoint,
            } => {
                write!(f, "Invalid endpoint {:?} for edge {}", endpoint, edge_index)
            }
            Self::DuplicateConnection { target } => {
                write!(f, "Duplicate connection on {:?}", target)
            }
            Self::DanglingEdge { belt } => {
                write!(f, "Edge {:?} has both endpoints dead", belt)
            }
            Self::NodeHasConnections { node } => {
                write!(f, "Cannot remove {:?}: has active connections", node)
            }
            Self::CannotExtendConnectedEnd { belt, end } => {
                write!(
                    f,
                    "Cannot extend {:?} end of belt {:?}: end is connected",
                    end, belt
                )
            }
            Self::StationSlotNotFound { station, slot } => {
                write!(
                    f,
                    "Station slot not found: station {:?}, slot {:?}",
                    station, slot
                )
            }
            Self::BeltEndNotDangling { belt, end } => {
                write!(
                    f,
                    "Cannot connect {:?} end of belt {:?}: end is already connected",
                    end, belt
                )
            }
            Self::BeltEndAlreadyDangling { belt, end } => {
                write!(
                    f,
                    "Cannot disconnect {:?} end of belt {:?}: end is already dangling",
                    end, belt
                )
            }
            Self::RouterToRouterEdge { belt } => {
                write!(
                    f,
                    "Reconnection of belt {:?} would create a router-to-router edge",
                    belt
                )
            }
            Self::ShrinkExceedsBeltLength {
                belt,
                amount,
                length,
            } => {
                write!(
                    f,
                    "Cannot shrink belt {:?} by {} when length is {}",
                    belt, amount, length
                )
            }
            Self::RecipeOperationFailed { factory, source } => {
                write!(
                    f,
                    "Recipe operation failed on factory {:?}: {:?}",
                    factory, source
                )
            }
        }
    }
}

impl std::error::Error for MutationError {}

// =============================================================================
// Item Loss Report
// =============================================================================

/// Report of items lost during removal operations.
#[derive(Debug, Clone, Default)]
pub struct ItemLossReport {
    /// Items lost from removed belts.
    pub belt_items: Vec<(BeltId, Vec<MultiStack>)>,
    /// Items lost from removed storage containers.
    pub storage_items: Vec<(StorageId, Vec<Stack>)>,
    /// Items lost from factory input/output buffers.
    pub factory_buffers: Vec<(FactoryId, Vec<Stack>)>,
    /// Items lost from router connection buffers (e.g. when disconnecting a belt from a router).
    pub router_buffers: Vec<(RouterId, Stack)>,
}

impl ItemLossReport {
    /// Returns true if any items were lost.
    pub fn has_losses(&self) -> bool {
        !self.belt_items.is_empty()
            || !self.storage_items.is_empty()
            || !self.factory_buffers.is_empty()
            || !self.router_buffers.is_empty()
    }

    /// Returns the total count of items lost.
    pub fn total_item_count(&self) -> u64 {
        let belt_count: u64 = self
            .belt_items
            .iter()
            .flat_map(|(_, stacks)| stacks.iter())
            .map(|s| s.item_count as u64 * s.multiplicity as u64)
            .sum();
        let storage_count: u64 = self
            .storage_items
            .iter()
            .flat_map(|(_, stacks)| stacks.iter())
            .map(|s| s.item_count as u64)
            .sum();
        let factory_count: u64 = self
            .factory_buffers
            .iter()
            .flat_map(|(_, stacks)| stacks.iter())
            .map(|s| s.item_count as u64)
            .sum();
        let router_count: u64 = self
            .router_buffers
            .iter()
            .map(|(_, s)| s.item_count as u64)
            .sum();
        belt_count + storage_count + factory_count + router_count
    }
}

// =============================================================================
// Recipe Change Info
// =============================================================================

/// Information about a recipe change applied during mutation commit.
#[derive(Debug, Clone)]
pub enum RecipeChangeInfo {
    /// Factory buffers were resized.
    BufferResize {
        factory: FactoryId,
        new_input_buffers: Vec<ConnectionBufferId>,
        new_output_buffers: Vec<ConnectionBufferId>,
        removed_input_buffers: Vec<ConnectionBufferId>,
        removed_output_buffers: Vec<ConnectionBufferId>,
        displaced_inputs: Vec<DisplacedStack>,
        displaced_outputs: Vec<DisplacedStack>,
    },
    /// Recipe was set or changed on a factory.
    Set {
        factory: FactoryId,
        displaced_inputs: Vec<DisplacedStack>,
        displaced_outputs: Vec<DisplacedStack>,
    },
    /// Recipe was cleared from a factory (buffers preserved).
    Clear { factory: FactoryId },
}

// =============================================================================
// Belt Modification Result
// =============================================================================

/// The operation performed on a belt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeltModificationOp {
    /// Belt was extended.
    Extended { end: BeltEnd, amount: u32 },
    /// Belt was shrunk.
    Shrunk { end: BeltEnd, amount: u32 },
}

/// Information about a belt modification that was applied.
#[derive(Debug, Clone)]
pub struct BeltModificationInfo {
    /// The belt that was modified.
    pub belt: BeltId,
    /// The operation that was applied.
    pub operation: BeltModificationOp,
    /// Items displaced by the operation (empty for extend operations).
    pub displaced_items: Vec<MultiStack>,
}

// =============================================================================
// Commit Result
// =============================================================================

/// Result of committing a segment mutation.
///
/// Contains mappings from pending IDs to actual IDs, allowing callers to
/// track the created entities.
#[derive(Debug, Clone, Default)]
pub struct CommitResult {
    /// Mapping from pending factory IDs to actual factory IDs.
    pub factory_id_map: HashMap<PendingFactoryId, FactoryId>,
    /// Mapping from pending storage IDs to actual storage IDs.
    pub storage_id_map: HashMap<PendingStorageId, StorageId>,
    /// Mapping from pending router IDs to actual router IDs.
    pub router_id_map: HashMap<PendingRouterId, RouterId>,
    /// Mapping from pending belt IDs to actual belt IDs.
    pub belt_id_map: HashMap<PendingBeltId, BeltId>,
    /// Report of items lost during removal operations.
    pub item_loss: ItemLossReport,
    /// Power generators that went offline during removal.
    /// Each tuple is (network_id, power_output).
    /// The caller (World) should call `report_capacity_offline` for each.
    pub power_generators_offline: Vec<(PowerNetworkId, Power)>,
    /// Recipe changes applied during this mutation.
    pub recipe_changes: Vec<RecipeChangeInfo>,
    /// Belt modifications applied during this mutation.
    pub belt_modifications: Vec<BeltModificationInfo>,
}

impl CommitResult {
    /// Looks up the actual factory ID for a pending ID.
    pub fn factory(&self, pending: PendingFactoryId) -> Option<FactoryId> {
        self.factory_id_map.get(&pending).copied()
    }

    /// Looks up the actual storage ID for a pending ID.
    pub fn storage(&self, pending: PendingStorageId) -> Option<StorageId> {
        self.storage_id_map.get(&pending).copied()
    }

    /// Looks up the actual router ID for a pending ID.
    pub fn router(&self, pending: PendingRouterId) -> Option<RouterId> {
        self.router_id_map.get(&pending).copied()
    }

    /// Looks up the actual belt ID for a pending ID.
    pub fn belt(&self, pending: PendingBeltId) -> Option<BeltId> {
        self.belt_id_map.get(&pending).copied()
    }
}

// =============================================================================
// Compaction Result
// =============================================================================

/// Result of compacting a segment to remove tombstones.
///
/// Contains ID remappings for updating external references.
#[derive(Debug, Clone, Default)]
pub struct CompactionResult {
    /// Mapping from old factory IDs to new factory IDs.
    pub factory_remap: HashMap<FactoryId, FactoryId>,
    /// Mapping from old router IDs to new router IDs.
    pub router_remap: HashMap<RouterId, RouterId>,
    /// Mapping from old belt IDs to new belt IDs.
    pub belt_remap: HashMap<BeltId, BeltId>,
    /// Mapping from old storage IDs to new storage IDs.
    pub storage_remap: HashMap<StorageId, StorageId>,
}

impl CompactionResult {
    /// Returns true if any remapping occurred.
    pub fn has_remaps(&self) -> bool {
        !self.factory_remap.is_empty()
            || !self.router_remap.is_empty()
            || !self.belt_remap.is_empty()
            || !self.storage_remap.is_empty()
    }
}

// =============================================================================
// Specification Types for Adding Entities
// =============================================================================

/// Specification for creating a new factory.
#[derive(Debug, Clone)]
pub struct FactorySpec {
    /// Items consumed per production cycle. None means no recipe (idle factory).
    pub input_requirements: Option<Vec<ItemBatch>>,
    /// Items produced per production cycle. None means no recipe (idle factory).
    pub output_products: Option<Vec<ItemBatch>>,
    /// How this factory interacts with the power network.
    pub power_role: PowerRole,
    /// Power node this factory attaches to.
    /// When the segment is added to the World, the factory is automatically
    /// attached to this power node.
    pub power_node_id: Option<PowerNodeId>,
    /// Power network this factory belongs to.
    /// Normally set by World during power node attachment, but can be set
    /// explicitly for tests that bypass World.add_segment().
    pub network_id: Option<PowerNetworkId>,
    /// Ticks per production cycle (must be >= 1). Ignored if no recipe.
    pub ticks_per_cycle: Ticks,
    /// Number of input connection slots.
    pub num_inputs: usize,
    /// Number of output connection slots.
    pub num_outputs: usize,
    /// Input buffer capacity per connection (default: 100).
    pub input_buffer_capacity: u32,
    /// Output buffer capacity per connection (default: 100).
    pub output_buffer_capacity: u32,
    /// Output stack size (default: 1).
    pub output_stack_size: u32,
    /// Per-input filters. If None, no filter. If Some, length must match num_inputs.
    pub input_filters: Option<Vec<Option<Vec<ItemType>>>>,
}

impl Default for FactorySpec {
    fn default() -> Self {
        Self {
            input_requirements: Some(vec![]),
            output_products: Some(vec![]),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            ticks_per_cycle: 1,
            num_inputs: 0,
            num_outputs: 0,
            input_buffer_capacity: 100,
            output_buffer_capacity: 100,
            output_stack_size: 1,
            input_filters: None,
        }
    }
}

impl FactorySpec {
    /// Creates a simple factory spec with no power requirements.
    pub fn simple(
        input_requirements: Vec<ItemBatch>,
        output_products: Vec<ItemBatch>,
        ticks_per_cycle: Ticks,
        num_inputs: usize,
        num_outputs: usize,
    ) -> Self {
        Self {
            input_requirements: Some(input_requirements),
            output_products: Some(output_products),
            ticks_per_cycle,
            num_inputs,
            num_outputs,
            ..Default::default()
        }
    }

    /// Creates a factory spec without a recipe (idle factory).
    ///
    /// The factory will not execute until a recipe is set via mutation API.
    /// Power role and connections are preserved for when recipe is set.
    pub fn without_recipe(power_role: PowerRole, num_inputs: usize, num_outputs: usize) -> Self {
        Self {
            input_requirements: None,
            output_products: None,
            power_role,
            num_inputs,
            num_outputs,
            ..Default::default()
        }
    }

    /// Returns true if this spec creates a factory without a recipe.
    pub fn is_no_recipe(&self) -> bool {
        self.input_requirements.is_none() || self.output_products.is_none()
    }

    /// Sets input buffer capacity for all input connections.
    pub fn with_input_buffer_capacity(mut self, capacity: u32) -> Self {
        self.input_buffer_capacity = capacity;
        self
    }

    /// Sets output buffer capacity for all output connections.
    pub fn with_output_buffer_capacity(mut self, capacity: u32) -> Self {
        self.output_buffer_capacity = capacity;
        self
    }

    /// Sets output stack size for all output connections.
    pub fn with_output_stack_size(mut self, size: u32) -> Self {
        self.output_stack_size = size;
        self
    }

    /// Sets per-input filters.
    pub fn with_input_filters(mut self, filters: Vec<Option<Vec<ItemType>>>) -> Self {
        self.input_filters = Some(filters);
        self
    }

    /// Sets power role as producer for power-generating factories.
    pub fn with_power_producer(mut self, watts: Power) -> Self {
        self.power_role = PowerRole::producer(watts);
        self
    }

    /// Sets power role as consumer for power-consuming factories.
    pub fn with_power_consumer(mut self, watts: Power) -> Self {
        self.power_role = PowerRole::consumer(watts);
        self
    }

    /// Converts to FactoryConfig for internal use.
    /// Note: `network_id` is normally set by World during power node attachment,
    /// but can be set explicitly via `FactorySpec` for tests that bypass World.
    pub(crate) fn to_config(&self) -> FactoryConfig {
        use crate::production::factory::Recipe;
        let recipe = match (&self.input_requirements, &self.output_products) {
            (Some(inputs), Some(outputs)) => Some(Recipe::new(inputs.clone(), outputs.clone())),
            _ => None,
        };
        FactoryConfig {
            recipe,
            power_role: self.power_role,
            power_node_id: self.power_node_id,
            network_id: self.network_id,
        }
    }

    /// Returns the number of recipe input slots (0 if no recipe).
    pub(crate) fn recipe_input_count(&self) -> usize {
        self.input_requirements.as_ref().map_or(0, |v| v.len())
    }

    /// Returns the number of recipe output slots (0 if no recipe).
    pub(crate) fn recipe_output_count(&self) -> usize {
        self.output_products.as_ref().map_or(0, |v| v.len())
    }
}

/// Specification for creating a new storage container.
#[derive(Debug, Clone)]
pub struct StorageSpec {
    /// Maximum total item capacity.
    pub capacity: u32,
    /// Maximum size of each stack (for output grouping).
    pub stack_size: u32,
    /// Initial contents (default: empty).
    pub initial_contents: Vec<Stack>,
}

impl StorageSpec {
    /// Creates a new storage specification with no initial contents.
    pub fn new(capacity: u32, stack_size: u32) -> Self {
        Self {
            capacity,
            stack_size,
            initial_contents: vec![],
        }
    }

    /// Creates a storage specification with initial contents.
    pub fn with_contents(capacity: u32, stack_size: u32, contents: Vec<Stack>) -> Self {
        Self {
            capacity,
            stack_size,
            initial_contents: contents,
        }
    }
}

/// Specification for creating a new router.
#[derive(Debug, Clone)]
pub struct RouterSpec {
    /// Belt IDs for priority inputs (processed first, in order).
    pub priority_inputs: Vec<PendingBeltId>,
    /// Belt IDs for round-robin inputs.
    pub rr_inputs: Vec<PendingBeltId>,
    /// Belt IDs for priority outputs (filled first, in order).
    pub priority_outputs: Vec<PendingBeltId>,
    /// Belt IDs for round-robin outputs.
    pub rr_outputs: Vec<PendingBeltId>,
}

// =============================================================================
// Pending Operations
// =============================================================================

/// A pending operation to be applied on commit.
#[derive(Debug, Clone)]
pub(crate) enum PendingOperation {
    /// Add a new factory.
    AddFactory {
        pending_id: PendingFactoryId,
        spec: FactorySpec,
    },
    /// Add a new storage container.
    AddStorage {
        pending_id: PendingStorageId,
        spec: StorageSpec,
    },
    /// Add a new edge (belt connection).
    AddEdge {
        pending_id: PendingBeltId,
        spec: PendingEdgeSpec,
    },
    /// Add a new router.
    AddRouter {
        pending_id: PendingRouterId,
        spec: RouterSpec,
    },
    /// Remove a factory (cascade = remove connected edges).
    RemoveFactory { id: FactoryId, cascade: bool },
    /// Remove a storage container (cascade = remove connected edges).
    RemoveStorage { id: StorageId, cascade: bool },
    /// Remove a router (cascade = remove referenced belts).
    RemoveRouter { id: RouterId, cascade: bool },
    /// Remove a belt.
    RemoveBelt { id: BeltId },
    /// Reconnect a dangling edge to new endpoints.
    ReconnectEdge {
        belt: BeltId,
        new_from: EndpointChange,
        new_to: EndpointChange,
    },
    /// Resize factory buffers to target counts.
    ResizeFactoryBuffers {
        id: FactoryId,
        target_inputs: usize,
        target_outputs: usize,
    },
    /// Set or change a recipe on a factory (requires sufficient buffers).
    SetFactoryRecipe {
        id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: Ticks,
    },
    /// Clear a factory's recipe (returns it to idle state, preserves buffers).
    ClearFactoryRecipe { id: FactoryId },
    /// Add a belt with optional endpoints (supports dangling).
    AddDanglingBelt {
        pending_id: PendingBeltId,
        spec: DanglingBeltSpec,
    },
    /// Extend a belt from the specified end.
    ExtendBelt {
        belt: BeltId,
        end: BeltEnd,
        amount: u32,
    },
    /// Shrink a belt from the specified end.
    ShrinkBelt {
        belt: BeltId,
        end: BeltEnd,
        amount: u32,
    },
}

// =============================================================================
// Segment Mutation Handle
// =============================================================================

/// Handle for batched modifications to a segment.
///
/// All changes are queued and applied atomically on `commit()`.
/// If dropped without committing, all changes are discarded.
pub struct SegmentMutation<'a> {
    segment: &'a mut Segment,
    pending: Vec<PendingOperation>,
    pending_factory_count: usize,
    pending_storage_count: usize,
    pending_router_count: usize,
    pending_belt_count: usize,
}

impl<'a> SegmentMutation<'a> {
    /// Creates a new mutation handle for a segment.
    pub(crate) fn new(segment: &'a mut Segment) -> Self {
        Self {
            segment,
            pending: Vec::new(),
            pending_factory_count: 0,
            pending_storage_count: 0,
            pending_router_count: 0,
            pending_belt_count: 0,
        }
    }

    // =========================================================================
    // Add Operations
    // =========================================================================

    /// Queues a factory to be added.
    /// Returns a pending ID that can be used in edge specifications.
    pub fn add_factory(&mut self, spec: FactorySpec) -> PendingFactoryId {
        let id = PendingFactoryId(self.pending_factory_count);
        self.pending_factory_count += 1;
        self.pending.push(PendingOperation::AddFactory {
            pending_id: id,
            spec,
        });
        id
    }

    /// Queues a storage container to be added.
    /// Returns a pending ID that can be used in edge specifications.
    pub fn add_storage(&mut self, spec: StorageSpec) -> PendingStorageId {
        let id = PendingStorageId(self.pending_storage_count);
        self.pending_storage_count += 1;
        self.pending.push(PendingOperation::AddStorage {
            pending_id: id,
            spec,
        });
        id
    }

    /// Queues an edge (belt connection) to be added.
    /// Returns a pending ID that can be used in router specifications.
    pub fn add_edge(&mut self, spec: PendingEdgeSpec) -> PendingBeltId {
        let id = PendingBeltId(self.pending_belt_count);
        self.pending_belt_count += 1;
        self.pending.push(PendingOperation::AddEdge {
            pending_id: id,
            spec,
        });
        id
    }

    /// Queues a router to be added.
    /// Note: Router belt references must be pending belt IDs from add_edge calls.
    pub fn add_router(&mut self, spec: RouterSpec) -> PendingRouterId {
        let id = PendingRouterId(self.pending_router_count);
        self.pending_router_count += 1;
        self.pending.push(PendingOperation::AddRouter {
            pending_id: id,
            spec,
        });
        id
    }

    // =========================================================================
    // Remove Operations
    // =========================================================================

    /// Queues a factory for removal with cascade (removes connected edges).
    pub fn remove_factory(&mut self, id: FactoryId) -> &mut Self {
        self.pending
            .push(PendingOperation::RemoveFactory { id, cascade: true });
        self
    }

    /// Queues a factory for removal without cascade (leaves dangling edges).
    pub fn remove_factory_only(&mut self, id: FactoryId) -> &mut Self {
        self.pending
            .push(PendingOperation::RemoveFactory { id, cascade: false });
        self
    }

    /// Queues a storage container for removal with cascade (removes connected edges).
    pub fn remove_storage(&mut self, id: StorageId) -> &mut Self {
        self.pending
            .push(PendingOperation::RemoveStorage { id, cascade: true });
        self
    }

    /// Queues a storage container for removal without cascade (leaves dangling edges).
    pub fn remove_storage_only(&mut self, id: StorageId) -> &mut Self {
        self.pending
            .push(PendingOperation::RemoveStorage { id, cascade: false });
        self
    }

    /// Queues a router for removal with cascade (removes referenced belts).
    pub fn remove_router(&mut self, id: RouterId) -> &mut Self {
        self.pending
            .push(PendingOperation::RemoveRouter { id, cascade: true });
        self
    }

    /// Queues a router for removal without cascade (leaves belts dangling).
    pub fn remove_router_only(&mut self, id: RouterId) -> &mut Self {
        self.pending
            .push(PendingOperation::RemoveRouter { id, cascade: false });
        self
    }

    /// Queues a belt for removal.
    pub fn remove_belt(&mut self, id: BeltId) -> &mut Self {
        self.pending.push(PendingOperation::RemoveBelt { id });
        self
    }

    // =========================================================================
    // Edge Reconnection
    // =========================================================================

    /// Queues an edge reconnection.
    ///
    /// Each endpoint can be kept as-is, disconnected, or connected to a new node.
    /// Use [`EndpointChange::Keep`] for endpoints you want to leave unchanged,
    /// [`EndpointChange::Disconnect`] to make an end dangling, or
    /// [`EndpointChange::Connect`] to connect a dangling end to a node.
    pub fn reconnect_edge(
        &mut self,
        belt: BeltId,
        new_from: EndpointChange,
        new_to: EndpointChange,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ReconnectEdge {
            belt,
            new_from,
            new_to,
        });
        self
    }

    /// Convenience: connects a single dangling end of a belt to a target.
    ///
    /// The other end is left unchanged.
    pub fn connect_dangling_end(
        &mut self,
        belt: BeltId,
        end: BeltEnd,
        target: ConnectionTarget,
    ) -> &mut Self {
        let (new_from, new_to) = match end {
            BeltEnd::Back => (EndpointChange::Connect(target), EndpointChange::Keep),
            BeltEnd::Front => (EndpointChange::Keep, EndpointChange::Connect(target)),
        };
        self.reconnect_edge(belt, new_from, new_to)
    }

    /// Convenience: disconnects a single end of a belt, making it dangling.
    ///
    /// The other end is left unchanged.
    pub fn disconnect_belt_end(&mut self, belt: BeltId, end: BeltEnd) -> &mut Self {
        let (new_from, new_to) = match end {
            BeltEnd::Back => (EndpointChange::Disconnect, EndpointChange::Keep),
            BeltEnd::Front => (EndpointChange::Keep, EndpointChange::Disconnect),
        };
        self.reconnect_edge(belt, new_from, new_to)
    }

    /// Connects a dangling belt end to an existing router, appending a new port.
    ///
    /// The belt end must currently be dangling (disconnected). The `kind` parameter
    /// specifies priority vs round-robin; direction is inferred from `end`:
    ///
    /// - `BeltEnd::Back` (source end): connects to a router output port
    /// - `BeltEnd::Front` (sink end): connects to a router input port
    pub fn connect_belt_to_router(
        &mut self,
        belt: BeltId,
        end: BeltEnd,
        router: RouterId,
        kind: RouterPortKind,
    ) -> &mut Self {
        self.connect_dangling_end(belt, end, ConnectionTarget::router(router, kind))
    }

    // =========================================================================
    // Buffer and Recipe Modification
    // =========================================================================

    /// Queues resizing factory buffers to target counts.
    ///
    /// Independent of recipe. Removes buffers from the tail when shrinking
    /// (displacing items), appends new buffers when growing.
    pub fn resize_factory_buffers(
        &mut self,
        id: FactoryId,
        target_inputs: usize,
        target_outputs: usize,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ResizeFactoryBuffers {
            id,
            target_inputs,
            target_outputs,
        });
        self
    }

    /// Queues setting or changing a recipe on a factory.
    ///
    /// Requires that the factory has sufficient buffers (resize first if needed).
    pub fn set_factory_recipe(
        &mut self,
        id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: Ticks,
    ) -> &mut Self {
        self.pending.push(PendingOperation::SetFactoryRecipe {
            id,
            recipe,
            ticks_per_cycle,
        });
        self
    }

    /// Queues clearing a factory's recipe, returning it to idle state.
    ///
    /// Buffers are preserved. Use `resize_factory_buffers` separately to remove them.
    pub fn clear_factory_recipe(&mut self, id: FactoryId) -> &mut Self {
        self.pending
            .push(PendingOperation::ClearFactoryRecipe { id });
        self
    }

    /// Convenience: resizes buffers to match recipe, then sets recipe.
    ///
    /// Equivalent to calling `resize_factory_buffers` followed by `set_factory_recipe`.
    pub fn set_factory_recipe_with_buffers(
        &mut self,
        id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: Ticks,
    ) -> &mut Self {
        let num_inputs = recipe.input_requirements.len();
        let num_outputs = recipe.output_products.len();
        self.resize_factory_buffers(id, num_inputs, num_outputs);
        self.set_factory_recipe(id, recipe, ticks_per_cycle)
    }

    // =========================================================================
    // Dangling Belt / Extend / Shrink
    // =========================================================================

    /// Queues a belt with optional endpoints to be added.
    ///
    /// Each endpoint can be `Connected` to a node or `Dangling` (unconnected).
    /// Returns a pending belt ID.
    pub fn add_dangling_belt(&mut self, spec: DanglingBeltSpec) -> PendingBeltId {
        let id = PendingBeltId(self.pending_belt_count);
        self.pending_belt_count += 1;
        self.pending.push(PendingOperation::AddDanglingBelt {
            pending_id: id,
            spec,
        });
        id
    }

    /// Queues a belt extension from the specified end.
    ///
    /// The specified end must be dangling (not connected to a node).
    pub fn extend_belt(&mut self, belt: BeltId, end: BeltEnd, amount: u32) -> &mut Self {
        self.pending
            .push(PendingOperation::ExtendBelt { belt, end, amount });
        self
    }

    /// Queues a belt shrink from the specified end.
    ///
    /// The amount must be less than the belt's current length.
    /// Returns displaced items in the commit result.
    pub fn shrink_belt(&mut self, belt: BeltId, end: BeltEnd, amount: u32) -> &mut Self {
        self.pending
            .push(PendingOperation::ShrinkBelt { belt, end, amount });
        self
    }

    // =========================================================================
    // Commit / Discard
    // =========================================================================

    /// Returns the number of pending operations.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Returns true if there are no pending operations.
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Discards all pending changes without applying them.
    pub fn discard(self) {
        // Just drop self - pending operations are discarded
    }

    /// Applies all pending changes atomically.
    ///
    /// Returns a commit result with ID mappings, or an error if validation fails.
    ///
    /// On success:
    /// - All additions are applied first (factories, storages, edges, routers)
    /// - All removals are applied second
    /// - The segment's execution order is marked dirty
    ///
    /// On error:
    /// - No changes are applied
    /// - The mutation handle is consumed (changes are lost)
    pub fn commit(self) -> Result<CommitResult, MutationError> {
        let mut result = CommitResult::default();
        let segment = self.segment;
        let pending = self.pending;

        // Phase 1: Apply all additions (order matters for pending ID resolution)
        // Collect operations by type for ordered processing
        let mut factory_adds = Vec::new();
        let mut storage_adds = Vec::new();
        let mut edge_adds = Vec::new();
        let mut dangling_belt_adds = Vec::new();
        let mut router_adds = Vec::new();
        let mut removals = Vec::new();
        let mut reconnects = Vec::new();
        let mut recipe_ops = Vec::new();
        let mut belt_modifications = Vec::new();
        let mut routers_to_wake: Vec<RouterId> = Vec::new();

        for op in pending {
            match op {
                PendingOperation::AddFactory { pending_id, spec } => {
                    factory_adds.push((pending_id, spec));
                }
                PendingOperation::AddStorage { pending_id, spec } => {
                    storage_adds.push((pending_id, spec));
                }
                PendingOperation::AddEdge { pending_id, spec } => {
                    edge_adds.push((pending_id, spec));
                }
                PendingOperation::AddRouter { pending_id, spec } => {
                    router_adds.push((pending_id, spec));
                }
                PendingOperation::RemoveFactory { id, cascade } => {
                    removals.push(RemovalOp::Factory(id, cascade));
                }
                PendingOperation::RemoveStorage { id, cascade } => {
                    removals.push(RemovalOp::Storage(id, cascade));
                }
                PendingOperation::RemoveRouter { id, cascade } => {
                    removals.push(RemovalOp::Router(id, cascade));
                }
                PendingOperation::RemoveBelt { id } => {
                    removals.push(RemovalOp::Belt(id));
                }
                PendingOperation::ReconnectEdge {
                    belt,
                    new_from,
                    new_to,
                } => {
                    reconnects.push((belt, new_from, new_to));
                }
                PendingOperation::ResizeFactoryBuffers {
                    id,
                    target_inputs,
                    target_outputs,
                } => {
                    recipe_ops.push(RecipeOp::Resize(id, target_inputs, target_outputs));
                }
                PendingOperation::SetFactoryRecipe {
                    id,
                    recipe,
                    ticks_per_cycle,
                } => {
                    recipe_ops.push(RecipeOp::Set(id, recipe, ticks_per_cycle));
                }
                PendingOperation::ClearFactoryRecipe { id } => {
                    recipe_ops.push(RecipeOp::Clear(id));
                }
                PendingOperation::AddDanglingBelt { pending_id, spec } => {
                    dangling_belt_adds.push((pending_id, spec));
                }
                PendingOperation::ExtendBelt { belt, end, amount } => {
                    belt_modifications.push((belt, end, amount, true)); // true = extend
                }
                PendingOperation::ShrinkBelt { belt, end, amount } => {
                    belt_modifications.push((belt, end, amount, false)); // false = shrink
                }
            }
        }

        // Step 1: Add factories (with pre-allocated buffers)
        // Factories own their internal buffers. Buffer count is max of:
        // - Recipe slots (input_requirements.len() / output_products.len())
        // - Declared connection count (num_inputs / num_outputs)
        for (pending_id, spec) in factory_adds {
            let buffer_config = FactoryBufferConfig {
                input_capacity: spec.input_buffer_capacity as u16,
                output_capacity: spec.output_buffer_capacity as u16,
                output_stack_size: spec.output_stack_size as u16,
            };
            let factory_id = segment.add_factory_with_buffers(
                spec.to_config(),
                spec.ticks_per_cycle,
                buffer_config,
            );

            // Allocate additional buffers if num_inputs/num_outputs exceeds recipe slot count
            let recipe_inputs = spec.recipe_input_count();
            let recipe_outputs = spec.recipe_output_count();
            if spec.num_inputs > recipe_inputs {
                let extra_count = spec.num_inputs - recipe_inputs;
                let mut extra_ids: Vec<_> = (0..extra_count)
                    .map(|_| {
                        segment
                            .connection_buffers_mut()
                            .allocate_input_item(spec.input_buffer_capacity as u16, Some(vec![]))
                    })
                    .collect();
                // Append to existing buffer IDs
                let mut all_ids = segment
                    .factory_arrays()
                    .input_buffer_ids(factory_id)
                    .to_vec();
                all_ids.append(&mut extra_ids);
                segment
                    .factory_arrays_mut()
                    .set_input_buffer_ids(factory_id, all_ids);
            }
            if spec.num_outputs > recipe_outputs {
                let extra_count = spec.num_outputs - recipe_outputs;
                let mut extra_ids: Vec<_> = (0..extra_count)
                    .map(|_| {
                        segment.connection_buffers_mut().allocate_output_item(
                            spec.output_buffer_capacity as u16,
                            spec.output_stack_size as u16,
                            Some(vec![]),
                        )
                    })
                    .collect();
                // Append to existing buffer IDs
                let mut all_ids = segment
                    .factory_arrays()
                    .output_buffer_ids(factory_id)
                    .to_vec();
                all_ids.append(&mut extra_ids);
                segment
                    .factory_arrays_mut()
                    .set_output_buffer_ids(factory_id, all_ids);
            }

            result.factory_id_map.insert(pending_id, factory_id);
        }

        // Step 2: Add storages
        for (pending_id, spec) in storage_adds {
            let mut storage = Storage::new(spec.capacity, spec.stack_size as u16);
            for stack in spec.initial_contents {
                // Push item_count items (not multiplicity - multiplicity is for batch representation)
                storage.push(stack.item_type, stack.item_count);
            }
            let storage_id = segment.add_storage(storage);
            result.storage_id_map.insert(pending_id, storage_id);
        }

        // Step 2.5: Create router array entries (before edges so edges can reference PendingRouter)
        // Port wiring happens in step 4 after edges exist.
        let router_specs: Vec<_> = router_adds
            .into_iter()
            .map(|(pending_id, spec)| {
                let router_id = segment.router_arrays_mut().add_buffer_only(
                    spec.priority_inputs.len(),
                    spec.rr_inputs.len(),
                    spec.priority_outputs.len(),
                    spec.rr_outputs.len(),
                );
                result.router_id_map.insert(pending_id, router_id);
                (router_id, spec)
            })
            .collect();

        // Step 3: Add edges (belts)
        // Factories already have buffers pre-allocated. Belt connections reference existing buffers.
        // Note: PendingEdgeSpec only supports buffered nodes (factory, storage, station slot).
        // For router connections, use DanglingBeltSpec with ConnectionTarget::Router.
        for (pending_id, spec) in edge_adds {
            // Resolve node refs to actual NodeIds
            let from_node = resolve_buffered_node_ref(segment, spec.from, &result)?;
            let to_node = resolve_buffered_node_ref(segment, spec.to, &result)?;

            // Create belt
            let belt = Belt::new(spec.belt_length, spec.belt_speed);
            let belt_id = segment.add_belt(belt);

            // Get buffer for source (from) based on node type
            // Factories use their pre-allocated output buffers; other types allocate on demand
            // Note: PendingEdgeSpec only supports buffered nodes, so Router case is impossible
            let from_buffer = match from_node {
                NodeId::Storage(id) => BufferRef::Storage(id),
                NodeId::Factory(fid) => {
                    // Use factory's pre-allocated output buffer at the specified index
                    let output_ids = segment.factory_arrays().output_buffer_ids(fid);
                    let id = output_ids
                        .get(spec.from_index)
                        .copied()
                        .expect("factory output buffer at from_index should exist");
                    BufferRef::Buffer(id)
                }
                NodeId::StationSlot(_, _) => {
                    let id = segment.connection_buffers_mut().allocate_output_item(
                        DEFAULT_BUFFER_LIMIT,
                        DEFAULT_OUTPUT_STACK_SIZE,
                        None,
                    );
                    BufferRef::Buffer(id)
                }
                NodeId::Router(_) => unreachable!("PendingEdgeSpec cannot target routers"),
            };

            // Get buffer for destination (to) based on node type
            // Factories use their pre-allocated input buffers; other types allocate on demand
            let to_buffer = match to_node {
                NodeId::Storage(id) => BufferRef::Storage(id),
                NodeId::Factory(fid) => {
                    // Use factory's pre-allocated input buffer at the specified index
                    let input_ids = segment.factory_arrays().input_buffer_ids(fid);
                    let id = input_ids
                        .get(spec.to_index)
                        .copied()
                        .expect("factory input buffer at to_index should exist");
                    BufferRef::Buffer(id)
                }
                NodeId::StationSlot(_, _) => {
                    let id = segment
                        .connection_buffers_mut()
                        .allocate_input_item(DEFAULT_BUFFER_LIMIT, None);
                    BufferRef::Buffer(id)
                }
                NodeId::Router(_) => unreachable!("PendingEdgeSpec cannot target routers"),
            };

            // Create graph edge
            let from_graph_node: GraphNode = from_node.into();
            let to_graph_node: GraphNode = to_node.into();
            let graph_edge = GraphEdge::new(
                belt_id,
                GraphEndpoint::new(
                    GraphConnectionHandle::new(
                        from_graph_node,
                        GraphConnectionKind::Output,
                        spec.from_index,
                    ),
                    from_buffer,
                ),
                GraphEndpoint::new(
                    GraphConnectionHandle::new(
                        to_graph_node,
                        GraphConnectionKind::Input,
                        spec.to_index,
                    ),
                    to_buffer,
                ),
            );

            segment.add_graph_edge(graph_edge);
            result.belt_id_map.insert(pending_id, belt_id);
        }

        // Step 3b: Add dangling belts
        for (pending_id, spec) in dangling_belt_adds {
            let belt = Belt::new(spec.belt_length, spec.belt_speed);
            let belt_id = segment.add_belt(belt);

            // Track routers connected for waking
            for endpoint in [&spec.from, &spec.to] {
                if let BeltEndpointRef::Connected(ConnectionTarget::Router {
                    router: RouterRef::Existing(router_id),
                    ..
                }) = endpoint
                {
                    routers_to_wake.push(*router_id);
                }
            }

            // Resolve each endpoint
            let from_resolved = resolve_belt_endpoint(segment, &spec.from, &result, false)?;
            let to_resolved = resolve_belt_endpoint(segment, &spec.to, &result, true)?;

            let graph_edge = match (from_resolved, to_resolved) {
                (Some((from_handle, from_buf)), Some((to_handle, to_buf))) => GraphEdge::new(
                    belt_id,
                    GraphEndpoint::new(from_handle, from_buf),
                    GraphEndpoint::new(to_handle, to_buf),
                ),
                (Some((from_handle, from_buf)), None) => GraphEdge::dangling_from_source(
                    belt_id,
                    GraphEndpoint::new(from_handle, from_buf),
                ),
                (None, Some((to_handle, to_buf))) => {
                    GraphEdge::dangling_to_sink(belt_id, GraphEndpoint::new(to_handle, to_buf))
                }
                (None, None) => GraphEdge::disconnected(belt_id),
            };

            segment.add_graph_edge(graph_edge);
            result.belt_id_map.insert(pending_id, belt_id);
        }

        // Step 4: Wire router ports
        // Routers were created in step 2.5. Now that edges exist, wire the
        // connection buffers into the router's port slots and fix up graph
        // connection kinds from generic Input/Output to router-specific kinds.
        for (router_id, spec) in &router_specs {
            // Wake new routers that have any ports connected
            if !spec.rr_inputs.is_empty()
                || !spec.rr_outputs.is_empty()
                || !spec.priority_inputs.is_empty()
                || !spec.priority_outputs.is_empty()
            {
                routers_to_wake.push(*router_id);
            }
            let port_groups: [(RouterPort, &[PendingBeltId]); 4] = [
                (RouterPort::PRIORITY_INPUT, &spec.priority_inputs),
                (RouterPort::RR_INPUT, &spec.rr_inputs),
                (RouterPort::PRIORITY_OUTPUT, &spec.priority_outputs),
                (RouterPort::RR_OUTPUT, &spec.rr_outputs),
            ];
            let graph_node = GraphNode::Router(*router_id);
            for (port, pending_belts) in port_groups {
                for (port_index, pending_belt) in pending_belts.iter().enumerate() {
                    let belt_id = *result
                        .belt_id_map
                        .get(pending_belt)
                        .expect("RouterSpec references belt that wasn't created");

                    let kind = GraphConnectionKind::from(port);

                    // Determine which end of the belt connects to the router
                    // and extract (or allocate) the buffer ID.
                    let buffer_id = if port.is_input() {
                        // Router input: belt feeds INTO router → belt's sink (to) is the router
                        let edge = segment
                            .graph_edge_mut(belt_id)
                            .expect("graph edge should exist for belt");
                        if let Some(endpoint) = edge.to.as_mut() {
                            // Endpoint already exists (edge was created with PendingRouter target).
                            // Just fix the GraphConnectionKind.
                            endpoint.handle.kind = kind;
                            match endpoint.buffer {
                                BufferRef::Buffer(id) => id,
                                _ => panic!("router input belt should have a buffer ref"),
                            }
                        } else {
                            // Endpoint is dangling — belt was created without a sink
                            // but referenced by RouterSpec. Allocate a buffer and connect.
                            let buffer_id = segment.connection_buffers_mut().allocate_input_stack();
                            let handle = GraphConnectionHandle::new(graph_node, kind, port_index);
                            segment.graph_edge_mut(belt_id).unwrap().connect_sink(
                                GraphEndpoint::new(handle, BufferRef::Buffer(buffer_id)),
                            );
                            buffer_id
                        }
                    } else {
                        // Router output: belt takes FROM router → belt's source (from) is the router
                        let edge = segment
                            .graph_edge_mut(belt_id)
                            .expect("graph edge should exist for belt");
                        if let Some(endpoint) = edge.from.as_mut() {
                            // Endpoint already exists — fix the GraphConnectionKind.
                            endpoint.handle.kind = kind;
                            match endpoint.buffer {
                                BufferRef::Buffer(id) => id,
                                _ => panic!("router output belt should have a buffer ref"),
                            }
                        } else {
                            // Endpoint is dangling — allocate a buffer and connect.
                            let buffer_id =
                                segment.connection_buffers_mut().allocate_output_stack();
                            let handle = GraphConnectionHandle::new(graph_node, kind, port_index);
                            segment.graph_edge_mut(belt_id).unwrap().connect_source(
                                GraphEndpoint::new(handle, BufferRef::Buffer(buffer_id)),
                            );
                            buffer_id
                        }
                    };

                    segment
                        .router_arrays_mut()
                        .set_port_connection(*router_id, port, port_index, buffer_id);
                }
            }
        }

        // Step 5: Apply recipe modifications in caller-specified order.
        for recipe_op in recipe_ops {
            match recipe_op {
                RecipeOp::Resize(id, target_inputs, target_outputs) => {
                    // Skip factories that were removed in this same mutation batch
                    if !segment.factory_arrays().is_valid(id) {
                        continue;
                    }
                    let r = segment
                        .resize_factory_buffers(
                            id,
                            target_inputs,
                            target_outputs,
                            BufferParams::default(),
                        )
                        .map_err(|source| MutationError::RecipeOperationFailed {
                            factory: id,
                            source,
                        })?;

                    // Disconnect graph edges that reference removed buffers.
                    // Without this, belts would hold stale BufferRef::Buffer(id)
                    // references to deallocated connection buffer slots.
                    let removed_buffer_refs: Vec<BufferRef> = r
                        .removed_inputs
                        .iter()
                        .chain(r.removed_outputs.iter())
                        .map(|&buf_id| BufferRef::Buffer(buf_id))
                        .collect();

                    if !removed_buffer_refs.is_empty() {
                        let next_tick = segment.current_tick + 1;
                        let affected_belts: Vec<BeltId> = segment
                            .graph_edges()
                            .iter()
                            .filter(|e| {
                                e.from_buffer()
                                    .as_ref()
                                    .is_some_and(|b| removed_buffer_refs.contains(b))
                                    || e.to_buffer()
                                        .as_ref()
                                        .is_some_and(|b| removed_buffer_refs.contains(b))
                            })
                            .map(|e| e.belt)
                            .collect();

                        for belt_id in affected_belts {
                            if let Some(edge) = segment.graph_edge_mut(belt_id) {
                                if edge
                                    .from_buffer()
                                    .as_ref()
                                    .is_some_and(|b| removed_buffer_refs.contains(b))
                                {
                                    edge.disconnect_source();
                                }
                                if edge
                                    .to_buffer()
                                    .as_ref()
                                    .is_some_and(|b| removed_buffer_refs.contains(b))
                                {
                                    edge.disconnect_sink();
                                }
                            }
                            segment.belt_sleep_arrays_mut().wake(belt_id, next_tick);
                        }
                    }

                    // Add displaced items to loss report
                    for ds in &r.displaced_inputs {
                        result.item_loss.factory_buffers.push((
                            id,
                            vec![Stack {
                                item_type: ds.item_type,
                                item_count: ds.count as u16,
                            }],
                        ));
                    }
                    for ds in &r.displaced_outputs {
                        result.item_loss.factory_buffers.push((
                            id,
                            vec![Stack {
                                item_type: ds.item_type,
                                item_count: ds.count as u16,
                            }],
                        ));
                    }
                    result.recipe_changes.push(RecipeChangeInfo::BufferResize {
                        factory: id,
                        new_input_buffers: r.new_input_buffers,
                        new_output_buffers: r.new_output_buffers,
                        removed_input_buffers: r.removed_inputs,
                        removed_output_buffers: r.removed_outputs,
                        displaced_inputs: r.displaced_inputs,
                        displaced_outputs: r.displaced_outputs,
                    });
                }
                RecipeOp::Set(id, recipe, ticks_per_cycle) => {
                    // Skip factories that were removed in this same mutation batch
                    if !segment.factory_arrays().is_valid(id) {
                        continue;
                    }
                    let r = segment
                        .set_factory_recipe(id, recipe, ticks_per_cycle)
                        .map_err(|source| MutationError::RecipeOperationFailed {
                            factory: id,
                            source,
                        })?;

                    // Add displaced items to loss report
                    for ds in &r.displaced_inputs {
                        result.item_loss.factory_buffers.push((
                            id,
                            vec![Stack {
                                item_type: ds.item_type,
                                item_count: ds.count as u16,
                            }],
                        ));
                    }
                    for ds in &r.displaced_outputs {
                        result.item_loss.factory_buffers.push((
                            id,
                            vec![Stack {
                                item_type: ds.item_type,
                                item_count: ds.count as u16,
                            }],
                        ));
                    }
                    result.recipe_changes.push(RecipeChangeInfo::Set {
                        factory: id,
                        displaced_inputs: r.displaced_inputs,
                        displaced_outputs: r.displaced_outputs,
                    });
                }
                RecipeOp::Clear(id) => {
                    // Skip factories that were removed in this same mutation batch
                    if !segment.factory_arrays().is_valid(id) {
                        continue;
                    }
                    segment.clear_factory_recipe(id).map_err(|source| {
                        MutationError::RecipeOperationFailed {
                            factory: id,
                            source,
                        }
                    })?;
                    result
                        .recipe_changes
                        .push(RecipeChangeInfo::Clear { factory: id });
                }
            }
        }

        // Step 6: Apply belt modifications (extend/shrink)
        for (belt_id, end, amount, is_extend) in belt_modifications {
            // Validate belt exists
            if segment.belts().get(belt_id.idx()).is_none() {
                return Err(MutationError::BeltNotFound(belt_id));
            }

            if is_extend {
                // Validate the end is dangling (read-only check first)
                if let Some(&edge_idx) = segment.belt_to_graph_edge.get(&belt_id) {
                    let edge: &GraphEdge = &segment.graph_edges[edge_idx];
                    match end {
                        BeltEnd::Back => {
                            if edge.has_source() {
                                return Err(MutationError::CannotExtendConnectedEnd {
                                    belt: belt_id,
                                    end,
                                });
                            }
                        }
                        BeltEnd::Front => {
                            if edge.has_sink() {
                                return Err(MutationError::CannotExtendConnectedEnd {
                                    belt: belt_id,
                                    end,
                                });
                            }
                        }
                    }
                }

                // Apply the extension
                let belt_obj = &mut segment.belts_mut()[belt_id.idx()];
                match end {
                    BeltEnd::Back => belt_obj.extend_back(amount),
                    BeltEnd::Front => belt_obj.extend_front(amount),
                }
                result.belt_modifications.push(BeltModificationInfo {
                    belt: belt_id,
                    operation: BeltModificationOp::Extended { end, amount },
                    displaced_items: vec![],
                });
            } else {
                // Shrink - validate length first
                let belt_length = segment.belts()[belt_id.idx()].length();
                if amount >= belt_length {
                    return Err(MutationError::ShrinkExceedsBeltLength {
                        belt: belt_id,
                        amount,
                        length: belt_length,
                    });
                }
                let belt_obj = &mut segment.belts_mut()[belt_id.idx()];
                let displaced = match end {
                    BeltEnd::Back => belt_obj.shrink_from_back(amount),
                    BeltEnd::Front => belt_obj.shrink_from_front(amount),
                };
                result.belt_modifications.push(BeltModificationInfo {
                    belt: belt_id,
                    operation: BeltModificationOp::Shrunk { end, amount },
                    displaced_items: displaced,
                });
            }
        }

        // Phase 2: Apply removals
        for removal_op in removals {
            match removal_op {
                RemovalOp::Factory(id, cascade) => {
                    if !segment.factory_arrays().is_valid(id) {
                        continue; // Already removed or invalid
                    }

                    let factory_node = GraphNode::Factory(id);
                    if cascade {
                        // Find and remove all edges connected to this factory
                        let edges_to_remove: Vec<BeltId> = segment
                            .graph_edges()
                            .iter()
                            .filter(|e| {
                                e.from.as_ref().is_some_and(|f| f.node() == factory_node)
                                    || e.to.as_ref().is_some_and(|t| t.node() == factory_node)
                            })
                            .map(|e| e.belt)
                            .collect();

                        for belt_id in edges_to_remove {
                            // Collect items from belt before removal (read-only snapshot)
                            if let Some(belt) = segment.belts().get(belt_id.idx()) {
                                let items: Vec<MultiStack> =
                                    belt.items_iter().map(|(s, _, _)| s.clone()).collect();
                                if !items.is_empty() {
                                    result.item_loss.belt_items.push((belt_id, items));
                                }
                            }
                            segment.belt_sleep_arrays_mut().remove(belt_id);
                        }
                    } else {
                        // Non-cascade: disconnect endpoints pointing to the removed node
                        // but keep the belts alive (making them dangling).
                        // Wake affected belts so they don't stay permanently asleep.
                        let affected_belts: Vec<BeltId> = segment
                            .graph_edges()
                            .iter()
                            .filter(|e| {
                                e.from.as_ref().is_some_and(|f| f.node() == factory_node)
                                    || e.to.as_ref().is_some_and(|t| t.node() == factory_node)
                            })
                            .map(|e| e.belt)
                            .collect();

                        let next_tick = segment.current_tick + 1;
                        for belt_id in affected_belts {
                            if let Some(edge) = segment.graph_edge_mut(belt_id) {
                                if edge.from.as_ref().is_some_and(|f| f.node() == factory_node) {
                                    edge.disconnect_source();
                                }
                                if edge.to.as_ref().is_some_and(|t| t.node() == factory_node) {
                                    edge.disconnect_sink();
                                }
                            }
                            segment.belt_sleep_arrays_mut().wake(belt_id, next_tick);
                        }
                    }

                    // TODO: Extract items from factory input/output connection buffers

                    // Check for power generator going offline
                    if let Some(config) = segment.factory_arrays().config(id)
                        && let PowerRole::Producer { watts } = config.power_role
                        && let Some(network_id) = config.network_id
                        && segment.factory_arrays().is_online(id)
                    {
                        result.power_generators_offline.push((network_id, watts));
                    }

                    segment.factory_arrays_mut().remove(id);
                }
                RemovalOp::Storage(id, cascade) => {
                    if id.idx() >= segment.storages().len() {
                        continue; // Invalid
                    }

                    let storage_node = GraphNode::Storage(id);
                    if cascade {
                        // Find and remove all edges connected to this storage
                        let edges_to_remove: Vec<BeltId> = segment
                            .graph_edges()
                            .iter()
                            .filter(|e| {
                                e.from.as_ref().is_some_and(|f| f.node() == storage_node)
                                    || e.to.as_ref().is_some_and(|t| t.node() == storage_node)
                            })
                            .map(|e| e.belt)
                            .collect();

                        for belt_id in edges_to_remove {
                            if let Some(belt) = segment.belts().get(belt_id.idx()) {
                                let items: Vec<MultiStack> =
                                    belt.items_iter().map(|(s, _, _)| s.clone()).collect();
                                if !items.is_empty() {
                                    result.item_loss.belt_items.push((belt_id, items));
                                }
                            }
                            segment.belt_sleep_arrays_mut().remove(belt_id);
                        }
                    } else {
                        // Non-cascade: disconnect endpoints pointing to the removed node.
                        // Wake affected belts so they don't stay permanently asleep.
                        let affected_belts: Vec<BeltId> = segment
                            .graph_edges()
                            .iter()
                            .filter(|e| {
                                e.from.as_ref().is_some_and(|f| f.node() == storage_node)
                                    || e.to.as_ref().is_some_and(|t| t.node() == storage_node)
                            })
                            .map(|e| e.belt)
                            .collect();

                        let next_tick = segment.current_tick + 1;
                        for belt_id in affected_belts {
                            if let Some(edge) = segment.graph_edge_mut(belt_id) {
                                if edge.from.as_ref().is_some_and(|f| f.node() == storage_node) {
                                    edge.disconnect_source();
                                }
                                if edge.to.as_ref().is_some_and(|t| t.node() == storage_node) {
                                    edge.disconnect_sink();
                                }
                            }
                            segment.belt_sleep_arrays_mut().wake(belt_id, next_tick);
                        }
                    }

                    // Collect items from storage before removal
                    if let Some(storage) = segment.storages().get(id.idx()) {
                        let items: Vec<Stack> = storage.slots().iter().cloned().collect();
                        if !items.is_empty() {
                            result.item_loss.storage_items.push((id, items));
                        }
                    }

                    // TODO: Add storage tombstone tracking (currently storages aren't tombstoned)
                }
                RemovalOp::Router(id, cascade) => {
                    if !segment.router_arrays().is_valid(id) {
                        continue; // Already removed or invalid
                    }

                    let router_node = GraphNode::Router(id);
                    if cascade {
                        // Find all belts connected to this router via GraphEdges
                        let router_belts: Vec<BeltId> = segment
                            .graph_edges()
                            .iter()
                            .filter(|e| {
                                e.from.as_ref().is_some_and(|f| f.node() == router_node)
                                    || e.to.as_ref().is_some_and(|t| t.node() == router_node)
                            })
                            .map(|e| e.belt)
                            .collect();

                        for belt_id in router_belts {
                            if let Some(belt) = segment.belts().get(belt_id.idx()) {
                                let items: Vec<MultiStack> =
                                    belt.items_iter().map(|(s, _, _)| s.clone()).collect();
                                if !items.is_empty() {
                                    result.item_loss.belt_items.push((belt_id, items));
                                }
                            }
                            segment.belt_sleep_arrays_mut().remove(belt_id);
                        }
                    } else {
                        // Non-cascade: disconnect endpoints pointing to the removed node.
                        // Wake affected belts so they don't stay permanently asleep.
                        let affected_belts: Vec<BeltId> = segment
                            .graph_edges()
                            .iter()
                            .filter(|e| {
                                e.from.as_ref().is_some_and(|f| f.node() == router_node)
                                    || e.to.as_ref().is_some_and(|t| t.node() == router_node)
                            })
                            .map(|e| e.belt)
                            .collect();

                        let next_tick = segment.current_tick + 1;
                        for belt_id in affected_belts {
                            if let Some(edge) = segment.graph_edge_mut(belt_id) {
                                if edge.from.as_ref().is_some_and(|f| f.node() == router_node) {
                                    edge.disconnect_source();
                                }
                                if edge.to.as_ref().is_some_and(|t| t.node() == router_node) {
                                    edge.disconnect_sink();
                                }
                            }
                            segment.belt_sleep_arrays_mut().wake(belt_id, next_tick);
                        }
                    }

                    segment.router_arrays_mut().remove(id);
                }
                RemovalOp::Belt(id) => {
                    if !segment.belt_sleep_arrays().is_valid(id) {
                        continue; // Already removed or invalid
                    }

                    // Collect items from belt before removal (read-only snapshot)
                    if let Some(belt) = segment.belts().get(id.idx()) {
                        let items: Vec<MultiStack> =
                            belt.items_iter().map(|(s, _, _)| s.clone()).collect();
                        if !items.is_empty() {
                            result.item_loss.belt_items.push((id, items));
                        }
                    }

                    segment.belt_sleep_arrays_mut().remove(id);
                }
            }
        }

        // Phase 3: Apply reconnections
        // Two-pass approach: validate all reconnections first, then apply.
        // This prevents partial mutation on error.

        // Pass 1: Validate and resolve all reconnections
        let mut resolved_reconnects: Vec<ResolvedReconnect> = Vec::with_capacity(reconnects.len());
        for (belt_id, new_from, new_to) in reconnects {
            let edge = segment
                .graph_edges()
                .get(
                    *segment
                        .belt_to_graph_edge
                        .get(&belt_id)
                        .ok_or(MutationError::BeltNotFound(belt_id))?,
                )
                .ok_or(MutationError::BeltNotFound(belt_id))?;

            // Validate and resolve source (back) end
            let resolved_from = match &new_from {
                EndpointChange::Keep => ResolvedEndpoint::Keep,
                EndpointChange::Disconnect => {
                    if !edge.has_source() {
                        return Err(MutationError::BeltEndAlreadyDangling {
                            belt: belt_id,
                            end: BeltEnd::Back,
                        });
                    }
                    ResolvedEndpoint::Disconnect
                }
                EndpointChange::Connect(target) => {
                    if edge.has_source() {
                        return Err(MutationError::BeltEndNotDangling {
                            belt: belt_id,
                            end: BeltEnd::Back,
                        });
                    }
                    match target {
                        ConnectionTarget::Buffered { node, index } => {
                            let node_id = resolve_buffered_node_ref(segment, *node, &result)?;
                            ResolvedEndpoint::ConnectBuffered {
                                node_id,
                                index: *index,
                            }
                        }
                        ConnectionTarget::Router { router, kind } => {
                            let router_id = resolve_router_ref(segment, *router, &result)?;
                            ResolvedEndpoint::ConnectRouter {
                                router_id,
                                kind: *kind,
                            }
                        }
                    }
                }
            };

            // Validate and resolve sink (front) end
            let resolved_to = match &new_to {
                EndpointChange::Keep => ResolvedEndpoint::Keep,
                EndpointChange::Disconnect => {
                    if !edge.has_sink() {
                        return Err(MutationError::BeltEndAlreadyDangling {
                            belt: belt_id,
                            end: BeltEnd::Front,
                        });
                    }
                    ResolvedEndpoint::Disconnect
                }
                EndpointChange::Connect(target) => {
                    if edge.has_sink() {
                        return Err(MutationError::BeltEndNotDangling {
                            belt: belt_id,
                            end: BeltEnd::Front,
                        });
                    }
                    match target {
                        ConnectionTarget::Buffered { node, index } => {
                            let node_id = resolve_buffered_node_ref(segment, *node, &result)?;
                            ResolvedEndpoint::ConnectBuffered {
                                node_id,
                                index: *index,
                            }
                        }
                        ConnectionTarget::Router { router, kind } => {
                            let router_id = resolve_router_ref(segment, *router, &result)?;
                            ResolvedEndpoint::ConnectRouter {
                                router_id,
                                kind: *kind,
                            }
                        }
                    }
                }
            };

            // Compute final from/to nodes to check router-to-router
            let final_from_is_router = match &resolved_from {
                ResolvedEndpoint::Keep => edge.from.as_ref().is_some_and(|f| f.node().is_router()),
                ResolvedEndpoint::Disconnect => false,
                ResolvedEndpoint::ConnectBuffered { .. } => false,
                ResolvedEndpoint::ConnectRouter { .. } => true,
            };
            let final_to_is_router = match &resolved_to {
                ResolvedEndpoint::Keep => edge.to.as_ref().is_some_and(|t| t.node().is_router()),
                ResolvedEndpoint::Disconnect => false,
                ResolvedEndpoint::ConnectBuffered { .. } => false,
                ResolvedEndpoint::ConnectRouter { .. } => true,
            };
            if final_from_is_router && final_to_is_router {
                return Err(MutationError::RouterToRouterEdge { belt: belt_id });
            }

            resolved_reconnects.push(ResolvedReconnect {
                belt_id,
                from: resolved_from,
                to: resolved_to,
            });
        }

        // Pass 2: Apply all resolved reconnections (infallible after validation)
        for resolved in resolved_reconnects {
            // Apply source (back) end
            match resolved.from {
                ResolvedEndpoint::Keep => {}
                ResolvedEndpoint::Disconnect => {
                    if let Some(lost) =
                        disconnect_source_with_router_cleanup(segment, resolved.belt_id)
                    {
                        result.item_loss.router_buffers.push(lost);
                    }
                }
                ResolvedEndpoint::ConnectBuffered { node_id, index } => {
                    let graph_node: GraphNode = node_id.into();
                    let buffer = allocate_buffer_for_node(segment, node_id, index, false);
                    let handle =
                        GraphConnectionHandle::new(graph_node, GraphConnectionKind::Output, index);
                    segment
                        .graph_edge_mut(resolved.belt_id)
                        .unwrap()
                        .connect_source(GraphEndpoint::new(handle, buffer));
                }
                ResolvedEndpoint::ConnectRouter { router_id, kind } => {
                    // Source side of belt → router output port
                    let port = RouterPort::new(kind, PortDirection::Output);
                    let graph_node: GraphNode = NodeId::Router(router_id).into();
                    let buffer_id = segment.connection_buffers_mut().allocate_output_stack();
                    let graph_kind = GraphConnectionKind::from(port);
                    let port_index = segment
                        .router_arrays_mut()
                        .append_port(router_id, port, buffer_id);
                    let handle = GraphConnectionHandle::new(graph_node, graph_kind, port_index);
                    segment
                        .graph_edge_mut(resolved.belt_id)
                        .unwrap()
                        .connect_source(GraphEndpoint::new(handle, BufferRef::Buffer(buffer_id)));
                }
            }

            // Apply sink (front) end
            match resolved.to {
                ResolvedEndpoint::Keep => {}
                ResolvedEndpoint::Disconnect => {
                    if let Some(lost) =
                        disconnect_sink_with_router_cleanup(segment, resolved.belt_id)
                    {
                        result.item_loss.router_buffers.push(lost);
                    }
                }
                ResolvedEndpoint::ConnectBuffered { node_id, index } => {
                    let graph_node: GraphNode = node_id.into();
                    let buffer = allocate_buffer_for_node(segment, node_id, index, true);
                    let handle =
                        GraphConnectionHandle::new(graph_node, GraphConnectionKind::Input, index);
                    segment
                        .graph_edge_mut(resolved.belt_id)
                        .unwrap()
                        .connect_sink(GraphEndpoint::new(handle, buffer));
                }
                ResolvedEndpoint::ConnectRouter { router_id, kind } => {
                    // Sink side of belt → router input port
                    let port = RouterPort::new(kind, PortDirection::Input);
                    let graph_node: GraphNode = NodeId::Router(router_id).into();
                    let buffer_id = segment.connection_buffers_mut().allocate_input_stack();
                    let graph_kind = GraphConnectionKind::from(port);
                    let port_index = segment
                        .router_arrays_mut()
                        .append_port(router_id, port, buffer_id);
                    let handle = GraphConnectionHandle::new(graph_node, graph_kind, port_index);
                    segment
                        .graph_edge_mut(resolved.belt_id)
                        .unwrap()
                        .connect_sink(GraphEndpoint::new(handle, BufferRef::Buffer(buffer_id)));
                }
            }

            // Track routers connected via ConnectRouter for waking
            if let ResolvedEndpoint::ConnectRouter { router_id, .. } = &resolved.from {
                routers_to_wake.push(*router_id);
            }
            if let ResolvedEndpoint::ConnectRouter { router_id, .. } = &resolved.to {
                routers_to_wake.push(*router_id);
            }

            // Wake belt so it resumes execution
            let next_tick = segment.current_tick + 1;
            segment
                .belt_sleep_arrays_mut()
                .wake(resolved.belt_id, next_tick);
        }

        // Wake all routers that had ports connected in this mutation
        {
            let next_tick = segment.current_tick + 1;
            for router_id in &routers_to_wake {
                segment.router_arrays_mut().wake(*router_id, next_tick);
            }
        }

        // Mark execution order as dirty
        segment.mark_order_dirty();

        Ok(result)
    }
}

/// Disconnects a belt's source endpoint, cleaning up router port if connected to a router.
///
/// Returns `Some((router_id, stack))` if the disconnected port's buffer contained an item.
fn disconnect_source_with_router_cleanup(
    segment: &mut Segment,
    belt_id: BeltId,
) -> Option<(RouterId, Stack)> {
    // Extract router cleanup info from the graph edge (immutable borrow).
    // We use the buffer ID (not positional index) because indices can become
    // stale after insert_port operations.
    let router_cleanup = {
        let &edge_idx = segment.belt_to_graph_edge.get(&belt_id).unwrap();
        let edge = &segment.graph_edges[edge_idx];
        edge.from.as_ref().and_then(|endpoint| {
            if let GraphNode::Router(router_id) = endpoint.node() {
                let port = endpoint.kind().to_router_port()?;
                let buffer_id = match endpoint.buffer {
                    BufferRef::Buffer(id) => id,
                    _ => return None,
                };
                Some((router_id, port, buffer_id))
            } else {
                None
            }
        })
    };
    // Remove the router port and drain the buffer if this was a router connection
    let lost_item = if let Some((router_id, port, buffer_id)) = router_cleanup {
        let removed = segment
            .router_arrays_mut()
            .remove_port_by_buffer(router_id, port, buffer_id);
        removed.and_then(|id| {
            segment
                .connection_buffers_mut()
                .get_mut(id)
                .and_then(|buf| buf.take_stack())
                .map(|stack| (router_id, stack))
        })
    } else {
        None
    };
    segment.graph_edge_mut(belt_id).unwrap().disconnect_source();
    lost_item
}

/// Disconnects a belt's sink endpoint, cleaning up router port if connected to a router.
///
/// Returns `Some((router_id, stack))` if the disconnected port's buffer contained an item.
fn disconnect_sink_with_router_cleanup(
    segment: &mut Segment,
    belt_id: BeltId,
) -> Option<(RouterId, Stack)> {
    // Extract router cleanup info from the graph edge (immutable borrow).
    // We use the buffer ID (not positional index) because indices can become
    // stale after insert_port operations.
    let router_cleanup = {
        let &edge_idx = segment.belt_to_graph_edge.get(&belt_id).unwrap();
        let edge = &segment.graph_edges[edge_idx];
        edge.to.as_ref().and_then(|endpoint| {
            if let GraphNode::Router(router_id) = endpoint.node() {
                let port = endpoint.kind().to_router_port()?;
                let buffer_id = match endpoint.buffer {
                    BufferRef::Buffer(id) => id,
                    _ => return None,
                };
                Some((router_id, port, buffer_id))
            } else {
                None
            }
        })
    };
    // Remove the router port and drain the buffer if this was a router connection
    let lost_item = if let Some((router_id, port, buffer_id)) = router_cleanup {
        let removed = segment
            .router_arrays_mut()
            .remove_port_by_buffer(router_id, port, buffer_id);
        removed.and_then(|id| {
            segment
                .connection_buffers_mut()
                .get_mut(id)
                .and_then(|buf| buf.take_stack())
                .map(|stack| (router_id, stack))
        })
    } else {
        None
    };
    segment.graph_edge_mut(belt_id).unwrap().disconnect_sink();
    lost_item
}

/// Resolves a BufferedNodeRef to a concrete NodeId (factory, storage, or station slot).
fn resolve_buffered_node_ref(
    segment: &Segment,
    node_ref: BufferedNodeRef,
    result: &CommitResult,
) -> Result<NodeId, MutationError> {
    match node_ref {
        BufferedNodeRef::ExistingFactory(id) => {
            // Check bounds - tombstone checking will be added later
            if id.idx() < segment.factory_arrays().len() {
                Ok(NodeId::Factory(id))
            } else {
                Err(MutationError::FactoryNotFound(id))
            }
        }
        BufferedNodeRef::ExistingStorage(id) => {
            // Check bounds
            if id.idx() < segment.storages().len() {
                Ok(NodeId::Storage(id))
            } else {
                Err(MutationError::StorageNotFound(id))
            }
        }
        BufferedNodeRef::ExistingStationSlot(station_id, slot_id) => {
            let slot_arrays = segment.drone_state().station_arrays().slot_states();
            let station_count = slot_arrays.station_count();
            if (station_id.0 as usize) >= station_count {
                return Err(MutationError::StationSlotNotFound {
                    station: station_id,
                    slot: slot_id,
                });
            }
            let slot_count = slot_arrays.slot_count(station_id.0 as usize);
            if slot_id.0 >= slot_count {
                return Err(MutationError::StationSlotNotFound {
                    station: station_id,
                    slot: slot_id,
                });
            }
            Ok(NodeId::StationSlot(station_id, slot_id))
        }
        BufferedNodeRef::PendingFactory(pending_id) => result
            .factory_id_map
            .get(&pending_id)
            .map(|&id| NodeId::Factory(id))
            .ok_or(MutationError::InvalidEdgeEndpoint {
                edge_index: 0,
                endpoint: ConnectionTarget::Buffered {
                    node: node_ref,
                    index: 0,
                },
            }),
        BufferedNodeRef::PendingStorage(pending_id) => result
            .storage_id_map
            .get(&pending_id)
            .map(|&id| NodeId::Storage(id))
            .ok_or(MutationError::InvalidEdgeEndpoint {
                edge_index: 0,
                endpoint: ConnectionTarget::Buffered {
                    node: node_ref,
                    index: 0,
                },
            }),
    }
}

/// Resolves a RouterRef to a concrete RouterId.
fn resolve_router_ref(
    segment: &Segment,
    router_ref: RouterRef,
    result: &CommitResult,
) -> Result<RouterId, MutationError> {
    match router_ref {
        RouterRef::Existing(id) => {
            if segment.router_arrays().is_valid(id) {
                Ok(id)
            } else {
                Err(MutationError::RouterNotFound(id))
            }
        }
        RouterRef::Pending(pending_id) => result.router_id_map.get(&pending_id).copied().ok_or(
            MutationError::InvalidEdgeEndpoint {
                edge_index: 0,
                endpoint: ConnectionTarget::Router {
                    router: router_ref,
                    kind: RouterPortKind::RoundRobin,
                },
            },
        ),
    }
}

/// Allocates the appropriate buffer for connecting a belt endpoint to a node.
///
/// `is_sink` indicates whether this is the destination (input) side of the belt.
/// For factories, uses the pre-allocated buffer at the given `index`.
/// For other node types, allocates a new buffer on demand.
fn allocate_buffer_for_node(
    segment: &mut Segment,
    node_id: NodeId,
    index: usize,
    is_sink: bool,
) -> BufferRef {
    if is_sink {
        match node_id {
            NodeId::Storage(id) => BufferRef::Storage(id),
            NodeId::Factory(fid) => {
                let input_ids = segment.factory_arrays().input_buffer_ids(fid);
                let id = input_ids
                    .get(index)
                    .copied()
                    .expect("factory input buffer at index should exist");
                BufferRef::Buffer(id)
            }
            NodeId::StationSlot(_, _) => {
                let id = segment
                    .connection_buffers_mut()
                    .allocate_input_item(DEFAULT_BUFFER_LIMIT, None);
                BufferRef::Buffer(id)
            }
            NodeId::Router(_) => {
                let id = segment.connection_buffers_mut().allocate_input_stack();
                BufferRef::Buffer(id)
            }
        }
    } else {
        match node_id {
            NodeId::Storage(id) => BufferRef::Storage(id),
            NodeId::Factory(fid) => {
                let output_ids = segment.factory_arrays().output_buffer_ids(fid);
                let id = output_ids
                    .get(index)
                    .copied()
                    .expect("factory output buffer at index should exist");
                BufferRef::Buffer(id)
            }
            NodeId::StationSlot(_, _) => {
                let id = segment.connection_buffers_mut().allocate_output_item(
                    DEFAULT_BUFFER_LIMIT,
                    DEFAULT_OUTPUT_STACK_SIZE,
                    None,
                );
                BufferRef::Buffer(id)
            }
            NodeId::Router(_) => {
                let id = segment.connection_buffers_mut().allocate_output_stack();
                BufferRef::Buffer(id)
            }
        }
    }
}

/// Resolves a `BeltEndpointRef` to a graph connection handle and buffer ref.
///
/// Returns `Ok(None)` for dangling endpoints, `Ok(Some(...))` for connected ones.
/// `is_sink` indicates whether this is the destination (input) side of the belt.
fn resolve_belt_endpoint(
    segment: &mut Segment,
    endpoint: &BeltEndpointRef,
    result: &CommitResult,
    is_sink: bool,
) -> Result<Option<(GraphConnectionHandle, BufferRef)>, MutationError> {
    let target = match endpoint {
        BeltEndpointRef::Dangling => return Ok(None),
        BeltEndpointRef::Connected(target) => target,
    };

    match target {
        ConnectionTarget::Router { router, kind } => {
            let router_id = resolve_router_ref(segment, *router, result)?;

            let direction = if is_sink {
                PortDirection::Input
            } else {
                PortDirection::Output
            };
            let port = RouterPort::new(*kind, direction);

            let buffer_id = if is_sink {
                segment.connection_buffers_mut().allocate_input_stack()
            } else {
                segment.connection_buffers_mut().allocate_output_stack()
            };

            // For routers, insert_port returns the port index (position doesn't apply to RR)
            let port_index = segment
                .router_arrays_mut()
                .insert_port(router_id, port, 0, buffer_id);

            let graph_node = GraphNode::Router(router_id);
            let graph_kind = GraphConnectionKind::from(port);
            let handle = GraphConnectionHandle::new(graph_node, graph_kind, port_index);
            Ok(Some((handle, BufferRef::Buffer(buffer_id))))
        }
        ConnectionTarget::Buffered { node, index } => {
            let node_id = resolve_buffered_node_ref(segment, *node, result)?;
            let graph_node: GraphNode = node_id.into();
            let buffer = allocate_buffer_for_node(segment, node_id, *index, is_sink);

            let kind = if is_sink {
                GraphConnectionKind::Input
            } else {
                GraphConnectionKind::Output
            };
            let handle = GraphConnectionHandle::new(graph_node, kind, *index);
            Ok(Some((handle, buffer)))
        }
    }
}

/// Internal enum for tracking removal operations.
#[derive(Debug, Clone)]
enum RemovalOp {
    Factory(FactoryId, bool),
    Storage(StorageId, bool),
    Router(RouterId, bool),
    Belt(BeltId),
}

/// Internal enum for tracking recipe modification operations.
#[derive(Debug, Clone)]
enum RecipeOp {
    Resize(FactoryId, usize, usize),
    Set(FactoryId, Recipe, Ticks),
    Clear(FactoryId),
}

/// Resolved endpoint action for the two-pass reconnection approach.
enum ResolvedEndpoint {
    Keep,
    Disconnect,
    /// Connect to a buffered node (factory, storage, station slot).
    ConnectBuffered {
        node_id: NodeId,
        index: usize,
    },
    /// Connect to a router, appending a new port.
    ConnectRouter {
        router_id: RouterId,
        kind: RouterPortKind,
    },
}

/// A fully-validated reconnection ready to apply.
struct ResolvedReconnect {
    belt_id: BeltId,
    from: ResolvedEndpoint,
    to: ResolvedEndpoint,
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::StorageRef;

    #[test]
    fn test_pending_id_creation() {
        let factory = PendingFactoryId(0);
        let storage = PendingStorageId(1);
        let router = PendingRouterId(2);
        let belt = PendingBeltId(3);

        assert_eq!(factory.0, 0);
        assert_eq!(storage.0, 1);
        assert_eq!(router.0, 2);
        assert_eq!(belt.0, 3);
    }

    #[test]
    fn test_buffered_node_ref_from_impls() {
        let factory_id = FactoryId::new(0, 0);
        let storage_id = StorageId::new(1, 0);
        let pending_factory = PendingFactoryId(2);
        let pending_storage = PendingStorageId(3);

        assert!(matches!(
            BufferedNodeRef::from(factory_id),
            BufferedNodeRef::ExistingFactory(_)
        ));
        assert!(matches!(
            BufferedNodeRef::from(storage_id),
            BufferedNodeRef::ExistingStorage(_)
        ));
        assert!(matches!(
            BufferedNodeRef::from(pending_factory),
            BufferedNodeRef::PendingFactory(_)
        ));
        assert!(matches!(
            BufferedNodeRef::from(pending_storage),
            BufferedNodeRef::PendingStorage(_)
        ));
    }

    #[test]
    fn test_router_ref_from_impls() {
        let router_id = RouterId::new(0, 0);
        let pending_router = PendingRouterId(1);

        assert!(matches!(RouterRef::from(router_id), RouterRef::Existing(_)));
        assert!(matches!(
            RouterRef::from(pending_router),
            RouterRef::Pending(_)
        ));
    }

    #[test]
    fn test_connection_target_convenience() {
        let factory_id = FactoryId::new(0, 0);
        let storage_id = StorageId::new(0, 0);
        let router_id = RouterId::new(0, 0);

        assert!(matches!(
            ConnectionTarget::factory(factory_id, 0),
            ConnectionTarget::Buffered {
                node: BufferedNodeRef::ExistingFactory(_),
                ..
            }
        ));
        assert!(matches!(
            ConnectionTarget::storage(storage_id, 0),
            ConnectionTarget::Buffered {
                node: BufferedNodeRef::ExistingStorage(_),
                ..
            }
        ));
        assert!(matches!(
            ConnectionTarget::router_rr(router_id),
            ConnectionTarget::Router {
                kind: RouterPortKind::RoundRobin,
                ..
            }
        ));
        assert!(matches!(
            ConnectionTarget::router_priority(router_id),
            ConnectionTarget::Router {
                kind: RouterPortKind::Priority,
                ..
            }
        ));
    }

    #[test]
    fn test_commit_result_lookups() {
        let mut result = CommitResult::default();

        let pending = PendingFactoryId(0);
        let actual = FactoryId::new(5, 0);
        result.factory_id_map.insert(pending, actual);

        assert_eq!(result.factory(pending), Some(actual));
        assert_eq!(result.factory(PendingFactoryId(1)), None);
    }

    #[test]
    fn test_item_loss_report() {
        let mut report = ItemLossReport::default();
        assert!(!report.has_losses());
        assert_eq!(report.total_item_count(), 0);

        report.belt_items.push((
            BeltId::new(0, 0),
            vec![MultiStack {
                item_type: 1,
                item_count: 10,
                multiplicity: 1,
            }],
        ));
        assert!(report.has_losses());
        assert_eq!(report.total_item_count(), 10);
    }

    #[test]
    fn test_mutation_error_display() {
        let error = MutationError::FactoryNotFound(FactoryId::new(0, 0));
        assert!(error.to_string().contains("Factory not found"));

        let error = MutationError::DuplicateConnection {
            target: ConnectionTarget::factory(FactoryId::new(0, 0), 1),
        };
        assert!(error.to_string().contains("Duplicate connection"));
    }

    /// Helper to create an empty segment for testing.
    fn empty_segment() -> Segment {
        Segment::new(
            vec![],
            Default::default(),
            Default::default(),
            vec![],
            Default::default(),
            vec![],
        )
    }

    #[test]
    fn test_add_factory_via_mutation() {
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 1, 1));
        assert_eq!(pending.0, 0);
        assert_eq!(mutation.pending_count(), 1);

        let result = mutation.commit().unwrap();
        assert!(result.factory(pending).is_some());
        assert_eq!(segment.factory_arrays().len(), 1);
    }

    #[test]
    fn test_add_storage_via_mutation() {
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_storage(StorageSpec::new(100, 10));
        assert_eq!(pending.0, 0);

        let result = mutation.commit().unwrap();
        assert!(result.storage(pending).is_some());
        assert_eq!(segment.storages().len(), 1);
    }

    #[test]
    fn test_add_factory_and_storage_with_edge() {
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();

        // Add a factory with one output
        let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1));

        // Add a storage
        let storage = mutation.add_storage(StorageSpec::new(100, 10));

        // Connect factory output to storage input
        let belt = mutation.add_edge(PendingEdgeSpec {
            from: BufferedNodeRef::PendingFactory(factory),
            from_index: 0,
            to: BufferedNodeRef::PendingStorage(storage),
            to_index: 0,
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit().unwrap();

        // Verify all entities were created
        assert!(result.factory(factory).is_some());
        assert!(result.storage(storage).is_some());
        assert!(result.belt(belt).is_some());

        // Verify segment state
        assert_eq!(segment.factory_arrays().len(), 1);
        assert_eq!(segment.storages().len(), 1);
        assert_eq!(segment.belts().len(), 1);
        assert_eq!(segment.graph_edges().len(), 1);
    }

    #[test]
    fn test_remove_factory_cascade() {
        let mut segment = empty_segment();

        // First add a factory and storage with an edge
        {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1));
            let storage = mutation.add_storage(StorageSpec::new(100, 10));
            mutation.add_edge(PendingEdgeSpec {
                from: BufferedNodeRef::PendingFactory(factory),
                from_index: 0,
                to: BufferedNodeRef::PendingStorage(storage),
                to_index: 0,
                belt_length: 1000,
                belt_speed: 100,
            });
            mutation.commit().unwrap();
        }

        assert_eq!(segment.factory_arrays().len(), 1);
        assert_eq!(segment.belts().len(), 1);

        // Now remove the factory with cascade
        {
            let factory_id = FactoryId::new(0, 0);
            let mut mutation = segment.begin_mutation();
            mutation.remove_factory(factory_id);
            let result = mutation.commit().unwrap();

            // Factory should be marked as dead
            assert!(!segment.factory_arrays().is_valid(factory_id));

            // Belt should also be marked as dead (cascade)
            let belt_id = BeltId::new(0, 0);
            assert!(!segment.belt_sleep_arrays().is_valid(belt_id));

            // No item loss expected (empty belt and factory)
            assert!(!result.item_loss.has_losses());
        }
    }

    #[test]
    fn test_factory_slot_reuse_after_removal() {
        let mut segment = empty_segment();

        // Add two factories
        let (factory1, factory2) = {
            let mut mutation = segment.begin_mutation();
            let f1 = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 0));
            let f2 = mutation.add_factory(FactorySpec::simple(vec![], vec![], 20, 0, 0));
            let result = mutation.commit().unwrap();
            (result.factory(f1).unwrap(), result.factory(f2).unwrap())
        };

        assert_eq!(factory1.index, 0);
        assert_eq!(factory1.generation, 0);
        assert_eq!(factory2.index, 1);
        assert_eq!(factory2.generation, 0);

        // Remove the first factory
        {
            let mut mutation = segment.begin_mutation();
            mutation.remove_factory(factory1);
            mutation.commit().unwrap();
        }

        assert!(!segment.factory_arrays().is_valid(factory1));
        assert!(segment.factory_arrays().is_valid(factory2));

        // Add a new factory - should reuse slot 0 with incremented generation
        let factory3 = {
            let mut mutation = segment.begin_mutation();
            let f3 = mutation.add_factory(FactorySpec::simple(vec![], vec![], 30, 0, 0));
            let result = mutation.commit().unwrap();
            result.factory(f3).unwrap()
        };

        // Should reuse slot 0 with generation 1
        assert_eq!(factory3.index, 0);
        assert_eq!(factory3.generation, 1);
        assert!(segment.factory_arrays().is_valid(factory3));

        // Old factory1 ID should still be invalid (wrong generation)
        assert!(!segment.factory_arrays().is_valid(factory1));
    }

    #[test]
    fn test_discard_mutation() {
        let mut segment = empty_segment();

        {
            let mut mutation = segment.begin_mutation();
            mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 0));
            mutation.add_storage(StorageSpec::new(100, 10));
            // Discard without committing
            mutation.discard();
        }

        // Segment should be unchanged
        assert_eq!(segment.factory_arrays().len(), 0);
        assert_eq!(segment.storages().len(), 0);
    }

    #[test]
    fn test_empty_mutation_commit() {
        let mut segment = empty_segment();

        let mutation = segment.begin_mutation();
        assert!(mutation.is_empty());

        let result = mutation.commit().unwrap();
        assert!(result.factory_id_map.is_empty());
        assert!(result.storage_id_map.is_empty());
    }

    // =========================================================================
    // Reconnection Tests
    // =========================================================================

    #[test]
    fn connect_dangling_sink_to_storage() {
        let mut segment = empty_segment();

        // Create a factory with dangling belt (no sink)
        let (_factory_id, belt_id, storage_id) = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1));
            let belt = mutation.add_dangling_belt(DanglingBeltSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(factory, 0)),
                to: BeltEndpointRef::Dangling,
                belt_length: 1000,
                belt_speed: 100,
            });
            let storage = mutation.add_storage(StorageSpec::new(100, 10));
            let result = mutation.commit().unwrap();
            (
                result.factory(factory).unwrap(),
                result.belt(belt).unwrap(),
                result.storage(storage).unwrap(),
            )
        };

        // Verify belt is dangling on front
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(edge.has_source());
        assert!(!edge.has_sink());

        // Connect the dangling front to storage
        {
            let mut mutation = segment.begin_mutation();
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Front,
                ConnectionTarget::storage(storage_id, 0),
            );
            mutation.commit().unwrap();
        }

        // Verify belt is now fully connected
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.to.as_ref().unwrap().node(),
            GraphNode::Storage(storage_id)
        );
    }

    #[test]
    fn connect_dangling_source_to_factory() {
        let mut segment = empty_segment();

        // Create a storage and a dangling belt (no source)
        let (factory_id, belt_id, _storage_id) = {
            let mut mutation = segment.begin_mutation();
            let storage = mutation.add_storage(StorageSpec::new(100, 10));
            let belt = mutation.add_dangling_belt(DanglingBeltSpec {
                from: BeltEndpointRef::Dangling,
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
                belt_length: 1000,
                belt_speed: 100,
            });
            let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1));
            let result = mutation.commit().unwrap();
            (
                result.factory(factory).unwrap(),
                result.belt(belt).unwrap(),
                result.storage(storage).unwrap(),
            )
        };

        // Verify belt is dangling on back
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(!edge.has_source());
        assert!(edge.has_sink());

        // Connect the dangling back to factory output
        {
            let mut mutation = segment.begin_mutation();
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Back,
                ConnectionTarget::factory(factory_id, 0),
            );
            mutation.commit().unwrap();
        }

        // Verify belt is now fully connected
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.from.as_ref().unwrap().node(),
            GraphNode::Factory(factory_id)
        );
    }

    #[test]
    fn disconnect_belt_end_makes_it_dangling() {
        let mut segment = empty_segment();

        // Create fully-connected factory -> storage belt
        let (belt_id, _storage_id) = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1));
            let storage = mutation.add_storage(StorageSpec::new(100, 10));
            let belt = mutation.add_edge(PendingEdgeSpec {
                from: BufferedNodeRef::PendingFactory(factory),
                from_index: 0,
                to: BufferedNodeRef::PendingStorage(storage),
                to_index: 0,
                belt_length: 1000,
                belt_speed: 100,
            });
            let result = mutation.commit().unwrap();
            (result.belt(belt).unwrap(), result.storage(storage).unwrap())
        };

        // Verify fully connected
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(edge.has_source());
        assert!(edge.has_sink());

        // Disconnect front (sink) end
        {
            let mut mutation = segment.begin_mutation();
            mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
            mutation.commit().unwrap();
        }

        // Verify front is now dangling
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(edge.has_source());
        assert!(!edge.has_sink());
        assert!(edge.to_buffer().is_none());
        assert!(edge.wake_on_front_item().is_none());
    }

    #[test]
    fn error_connect_non_dangling_end() {
        let mut segment = empty_segment();

        // Create fully-connected belt
        let belt_id = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1));
            let storage = mutation.add_storage(StorageSpec::new(100, 10));
            let belt = mutation.add_edge(PendingEdgeSpec {
                from: BufferedNodeRef::PendingFactory(factory),
                from_index: 0,
                to: BufferedNodeRef::PendingStorage(storage),
                to_index: 0,
                belt_length: 1000,
                belt_speed: 100,
            });
            let result = mutation.commit().unwrap();
            result.belt(belt).unwrap()
        };

        // Try to connect the already-connected front end
        let another_storage = {
            let mut mutation = segment.begin_mutation();
            let s = mutation.add_storage(StorageSpec::new(100, 10));
            mutation.commit().unwrap().storage(s).unwrap()
        };

        {
            let mut mutation = segment.begin_mutation();
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Front,
                ConnectionTarget::storage(another_storage, 0),
            );
            let err = mutation.commit().unwrap_err();
            assert!(matches!(
                err,
                MutationError::BeltEndNotDangling {
                    end: BeltEnd::Front,
                    ..
                }
            ));
        }
    }

    #[test]
    fn error_disconnect_already_dangling() {
        let mut segment = empty_segment();

        // Create disconnected belt
        let belt_id = {
            let mut mutation = segment.begin_mutation();
            let belt = mutation.add_dangling_belt(DanglingBeltSpec {
                from: BeltEndpointRef::Dangling,
                to: BeltEndpointRef::Dangling,
                belt_length: 1000,
                belt_speed: 100,
            });
            mutation.commit().unwrap().belt(belt).unwrap()
        };

        // Try to disconnect the already-dangling back end
        {
            let mut mutation = segment.begin_mutation();
            mutation.disconnect_belt_end(belt_id, BeltEnd::Back);
            let err = mutation.commit().unwrap_err();
            assert!(matches!(
                err,
                MutationError::BeltEndAlreadyDangling {
                    end: BeltEnd::Back,
                    ..
                }
            ));
        }
    }

    #[test]
    fn reconnect_after_non_cascade_removal() {
        let mut segment = empty_segment();

        // Create factory -> storage with belt
        let (factory_id, belt_id, storage_id) = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1));
            let storage = mutation.add_storage(StorageSpec::new(100, 10));
            let belt = mutation.add_edge(PendingEdgeSpec {
                from: BufferedNodeRef::PendingFactory(factory),
                from_index: 0,
                to: BufferedNodeRef::PendingStorage(storage),
                to_index: 0,
                belt_length: 1000,
                belt_speed: 100,
            });
            let result = mutation.commit().unwrap();
            (
                result.factory(factory).unwrap(),
                result.belt(belt).unwrap(),
                result.storage(storage).unwrap(),
            )
        };

        // Remove factory without cascade (leaves dangling belt)
        {
            let mut mutation = segment.begin_mutation();
            mutation.remove_factory_only(factory_id);
            mutation.commit().unwrap();
        }

        // Add a new factory and reconnect the dangling back end
        let new_factory_id = {
            let mut mutation = segment.begin_mutation();
            let new_factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 20, 0, 1));
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Back,
                ConnectionTarget::pending_factory(new_factory, 0),
            );
            let result = mutation.commit().unwrap();
            result.factory(new_factory).unwrap()
        };

        // Verify belt is reconnected to new factory
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.from.as_ref().unwrap().node(),
            GraphNode::Factory(new_factory_id)
        );
        assert_eq!(
            edge.to.as_ref().unwrap().node(),
            GraphNode::Storage(storage_id)
        );
    }

    #[test]
    fn connect_both_ends_of_disconnected_belt() {
        let mut segment = empty_segment();

        // Create a completely disconnected belt, a factory, and a storage
        let (belt_id, factory_id, storage_id) = {
            let mut mutation = segment.begin_mutation();
            let belt = mutation.add_dangling_belt(DanglingBeltSpec {
                from: BeltEndpointRef::Dangling,
                to: BeltEndpointRef::Dangling,
                belt_length: 1000,
                belt_speed: 100,
            });
            let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1));
            let storage = mutation.add_storage(StorageSpec::new(100, 10));
            let result = mutation.commit().unwrap();
            (
                result.belt(belt).unwrap(),
                result.factory(factory).unwrap(),
                result.storage(storage).unwrap(),
            )
        };

        // Verify fully disconnected
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(!edge.has_source());
        assert!(!edge.has_sink());

        // Connect both ends in one mutation
        {
            let mut mutation = segment.begin_mutation();
            mutation.reconnect_edge(
                belt_id,
                EndpointChange::Connect(ConnectionTarget::factory(factory_id, 0)),
                EndpointChange::Connect(ConnectionTarget::storage(storage_id, 0)),
            );
            mutation.commit().unwrap();
        }

        // Verify fully connected
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.from.as_ref().unwrap().node(),
            GraphNode::Factory(factory_id)
        );
        assert_eq!(
            edge.to.as_ref().unwrap().node(),
            GraphNode::Storage(storage_id)
        );
        assert!(edge.from_buffer().is_some());
        assert!(edge.to_buffer().is_some());
        assert!(edge.wake_on_back_space().is_some());
        assert!(edge.wake_on_front_item().is_some());
    }

    #[test]
    fn router_creation_wires_dangling_belt_endpoints() {
        let mut segment = empty_segment();

        // Create a storage with dangling belts + a router that references them.
        // The wiring step should connect the dangling ends to the router.
        let (belt_id, belt2_id, router_id) = {
            let mut mutation = segment.begin_mutation();
            let storage = mutation.add_storage(StorageSpec::new(100, 10));

            // Belt from storage, dangling at front → will be wired as router input
            let belt = mutation.add_dangling_belt(DanglingBeltSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
                to: BeltEndpointRef::Dangling,
                belt_length: 1000,
                belt_speed: 100,
            });

            // Fully dangling belt → source will be wired as router output
            let belt2 = mutation.add_dangling_belt(DanglingBeltSpec {
                from: BeltEndpointRef::Dangling,
                to: BeltEndpointRef::Dangling,
                belt_length: 1000,
                belt_speed: 100,
            });

            let router = mutation.add_router(RouterSpec {
                priority_inputs: vec![belt],
                rr_inputs: vec![],
                priority_outputs: vec![belt2],
                rr_outputs: vec![],
            });
            let result = mutation.commit().unwrap();
            (
                result.belt(belt).unwrap(),
                result.belt(belt2).unwrap(),
                result.router(router).unwrap(),
            )
        };

        // Belt 1: source → storage, sink → router (wired as priority input)
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.to.as_ref().unwrap().node(),
            GraphNode::Router(router_id)
        );
        assert_eq!(
            edge.to.as_ref().unwrap().kind(),
            GraphConnectionKind::RouterPriorityInput,
        );
        assert!(matches!(edge.to_buffer(), Some(BufferRef::Buffer(_))));

        // Belt 2: source → router (wired as priority output), sink → dangling
        let edge2 = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt2_id).unwrap()];
        assert!(edge2.has_source());
        assert!(!edge2.has_sink());
        assert_eq!(
            edge2.from.as_ref().unwrap().node(),
            GraphNode::Router(router_id),
        );
        assert_eq!(
            edge2.from.as_ref().unwrap().kind(),
            GraphConnectionKind::RouterPriorityOutput,
        );
        assert!(matches!(edge2.from_buffer(), Some(BufferRef::Buffer(_))));

        // Verify router info reflects the wired ports
        let info = segment.router_info(router_id).unwrap();
        assert_eq!(info.num_priority_inputs, 1);
        assert_eq!(info.num_priority_outputs, 1);
        assert_eq!(info.num_rr_inputs, 0);
        assert_eq!(info.num_rr_outputs, 0);
    }

    #[test]
    fn same_mutation_remove_and_reconnect() {
        let mut segment = empty_segment();

        // Create factory -> storage
        let (factory_id, belt_id) = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1));
            let storage = mutation.add_storage(StorageSpec::new(100, 10));
            let belt = mutation.add_edge(PendingEdgeSpec {
                from: BufferedNodeRef::PendingFactory(factory),
                from_index: 0,
                to: BufferedNodeRef::PendingStorage(storage),
                to_index: 0,
                belt_length: 1000,
                belt_speed: 100,
            });
            let result = mutation.commit().unwrap();
            (result.factory(factory).unwrap(), result.belt(belt).unwrap())
        };

        // In a single mutation: remove factory (non-cascade) and reconnect to new factory
        let new_factory_id = {
            let mut mutation = segment.begin_mutation();
            mutation.remove_factory_only(factory_id);
            let new_factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 20, 0, 1));
            // The non-cascade removal disconnects the source, then we reconnect it
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Back,
                ConnectionTarget::pending_factory(new_factory, 0),
            );
            let result = mutation.commit().unwrap();
            result.factory(new_factory).unwrap()
        };

        // Verify belt now points to the new factory
        let edge = &segment.graph_edges()[*segment.belt_to_graph_edge().get(&belt_id).unwrap()];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.from.as_ref().unwrap().node(),
            GraphNode::Factory(new_factory_id)
        );
    }

    #[test]
    fn round_trip_item_flow_after_reconnection() {
        use crate::world::World;

        let mut world = World::new_sequential();

        // Power setup
        let power_node = world.add_power_node();
        let network = world.network_for_node(power_node).unwrap();
        world.add_constant_generator(network, 10_000).unwrap();

        // Create a source factory, storage, and a dangling belt
        let mut segment = empty_segment();
        let (_source_id, belt_id, storage_id) = {
            let mut mutation = segment.begin_mutation();

            // Source factory: produces item type 1 every 10 ticks
            let source = mutation.add_factory(FactorySpec {
                input_requirements: Some(vec![]),
                output_products: Some(vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }]),
                ticks_per_cycle: 10,
                num_inputs: 0,
                num_outputs: 1,
                power_role: PowerRole::consumer(100),
                power_node_id: Some(power_node),
                ..Default::default()
            });

            // Belt from source, dangling at front
            let belt = mutation.add_dangling_belt(DanglingBeltSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(source, 0)),
                to: BeltEndpointRef::Dangling,
                belt_length: 512,
                belt_speed: 128,
            });

            let storage = mutation.add_storage(StorageSpec::new(100, 10));

            let result = mutation.commit().unwrap();
            (
                result.factory(source).unwrap(),
                result.belt(belt).unwrap(),
                result.storage(storage).unwrap(),
            )
        };

        let segment_id = world.add_segment(segment).unwrap();

        // Run for a bit - items should be produced but not flow to storage (dangling)
        for _ in 0..100 {
            world.run();
        }
        let count_before = world
            .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
            .unwrap();
        assert_eq!(
            count_before, 0,
            "storage should be empty while belt is dangling"
        );

        // Now connect the belt to storage
        world
            .mutate_segment(segment_id, |mutation| {
                mutation.connect_dangling_end(
                    belt_id,
                    BeltEnd::Front,
                    ConnectionTarget::storage(storage_id, 0),
                );
            })
            .unwrap()
            .unwrap();

        // Run for longer - items should now flow through
        for _ in 0..200 {
            world.run();
        }
        let count_after = world
            .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
            .unwrap();
        assert!(
            count_after > 0,
            "storage should have items after belt is connected, got {count_after}"
        );
    }
}
