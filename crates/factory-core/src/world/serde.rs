//! Serialization and deserialization support for segment graphs.
//!
//! This module provides YAML-based serialization of factory segments, allowing
//! factory configurations to be saved to files and loaded back.

use crate::execution::SleepState;
use crate::logistics::{
    Belt, BeltId, BufferedInputConnection, BufferedOutputConnection, RouterArrays, RouterId,
    Storage, StorageMode,
};
use crate::power::PowerNetworkId;
use crate::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use crate::world::graph::{GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode};
use factory_types::{Energy, ITEM_SIZE, ItemBatch, Ticks};

use super::segment::{Segment, StorageId};
use factory_types::NodeId;

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Error type for segment serialization/deserialization operations.
#[derive(Debug)]
pub enum SegmentSerdeError {
    /// YAML parsing or writing error.
    Yaml(serde_yaml::Error),
    /// A referenced node was not found during deserialization.
    NodeNotFound(String),
    /// A referenced belt was not found during deserialization.
    BeltNotFound(String),
    /// Invalid connection kind.
    InvalidConnectionKind(String),
    /// Invalid node type.
    InvalidNodeType(String),
    /// A connection index is out of range for the referenced node.
    InvalidConnectionIndex {
        node: String,
        kind: String,
        index: usize,
        max: usize,
    },
    /// Connection buffer exceeds item_limit.
    BufferExceedsLimit {
        context: String,
        buffer_count: u32,
        item_limit: u16,
    },
    /// Connection buffer item type violates item_filter.
    BufferViolatesFilter {
        context: String,
        item_type: u16,
        allowed_types: Vec<u16>,
    },
    /// Factory remaining_ticks_in_cycle exceeds ticks_per_cycle.
    InvalidRemainingTicks {
        factory: String,
        remaining: Ticks,
        ticks_per_cycle: Ticks,
    },
    /// Belt state is invalid (e.g., empty_space values inconsistent with items).
    InvalidBeltState { belt: String, reason: String },
    /// Router round-robin index exceeds belt count.
    InvalidRouterRrIndex {
        router: String,
        index_type: String,
        index: usize,
        belt_count: usize,
    },
    /// Storage slots exceed capacity.
    StorageExceedsCapacity {
        storage: String,
        slot_count: usize,
        capacity: u32,
    },
}

impl std::fmt::Display for SegmentSerdeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SegmentSerdeError::Yaml(e) => write!(f, "YAML error: {}", e),
            SegmentSerdeError::NodeNotFound(name) => write!(f, "Node not found: {}", name),
            SegmentSerdeError::BeltNotFound(name) => write!(f, "Belt not found: {}", name),
            SegmentSerdeError::InvalidConnectionKind(s) => {
                write!(f, "Invalid connection kind: {}", s)
            }
            SegmentSerdeError::InvalidNodeType(s) => write!(f, "Invalid node type: {}", s),
            SegmentSerdeError::InvalidConnectionIndex {
                node,
                kind,
                index,
                max,
            } => {
                write!(
                    f,
                    "Invalid {} connection index {} for node '{}' (max: {})",
                    kind, index, node, max
                )
            }
            SegmentSerdeError::BufferExceedsLimit {
                context,
                buffer_count,
                item_limit,
            } => {
                write!(
                    f,
                    "Buffer in {} has {} items but item_limit is {}",
                    context, buffer_count, item_limit
                )
            }
            SegmentSerdeError::BufferViolatesFilter {
                context,
                item_type,
                allowed_types,
            } => {
                write!(
                    f,
                    "Buffer in {} has item_type {} which is not in filter {:?}",
                    context, item_type, allowed_types
                )
            }
            SegmentSerdeError::InvalidRemainingTicks {
                factory,
                remaining,
                ticks_per_cycle,
            } => {
                write!(
                    f,
                    "Factory '{}' has remaining_ticks_in_cycle {} but ticks_per_cycle is {}",
                    factory, remaining, ticks_per_cycle
                )
            }
            SegmentSerdeError::InvalidBeltState { belt, reason } => {
                write!(f, "Belt '{}' has invalid state: {}", belt, reason)
            }
            SegmentSerdeError::InvalidRouterRrIndex {
                router,
                index_type,
                index,
                belt_count,
            } => {
                write!(
                    f,
                    "Router '{}' has {} index {} but only {} belts in that group",
                    router, index_type, index, belt_count
                )
            }
            SegmentSerdeError::StorageExceedsCapacity {
                storage,
                slot_count,
                capacity,
            } => {
                write!(
                    f,
                    "Storage '{}' has {} slots but capacity is {}",
                    storage, slot_count, capacity
                )
            }
        }
    }
}

impl std::error::Error for SegmentSerdeError {}

impl From<serde_yaml::Error> for SegmentSerdeError {
    fn from(e: serde_yaml::Error) -> Self {
        SegmentSerdeError::Yaml(e)
    }
}

// ============================================================================
// Serializable Schema Types
// ============================================================================

/// Serializable representation of an item batch.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ItemBatchSchema {
    pub item_type: u16,
    pub quantity: u32,
}

/// Serializable representation of a stack (used in belts and connection buffers).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StackSchema {
    pub item_type: u16,
    pub item_count: u16,
    #[serde(default = "default_multiplicity", skip_serializing_if = "is_one")]
    pub multiplicity: u32,
}

fn default_multiplicity() -> u32 {
    1
}

fn is_one(v: &u32) -> bool {
    *v == 1
}

impl From<&crate::logistics::Stack> for StackSchema {
    fn from(stack: &crate::logistics::Stack) -> Self {
        Self {
            item_type: stack.item_type,
            item_count: stack.item_count,
            multiplicity: stack.multiplicity,
        }
    }
}

impl From<StackSchema> for crate::logistics::Stack {
    fn from(schema: StackSchema) -> Self {
        Self {
            item_type: schema.item_type,
            item_count: schema.item_count,
            multiplicity: schema.multiplicity,
        }
    }
}

impl From<&ItemBatch> for ItemBatchSchema {
    fn from(batch: &ItemBatch) -> Self {
        Self {
            item_type: batch.item_type,
            quantity: batch.quantity,
        }
    }
}

impl From<ItemBatchSchema> for ItemBatch {
    fn from(schema: ItemBatchSchema) -> Self {
        Self {
            item_type: schema.item_type,
            quantity: schema.quantity,
        }
    }
}

/// Serializable representation of a buffered input connection.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BufferedInputConnectionSchema {
    pub item_limit: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_filter: Option<Vec<u16>>,
    /// Current buffer contents (runtime state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buffer: Option<StackSchema>,
}

impl BufferedInputConnectionSchema {
    /// Validates this connection schema, returning an error if invariants are violated.
    pub fn validate(&self, context: &str) -> Result<(), SegmentSerdeError> {
        if let Some(buffer) = &self.buffer {
            let buffer_count = buffer.item_count as u32 * buffer.multiplicity;
            if buffer_count > self.item_limit as u32 {
                return Err(SegmentSerdeError::BufferExceedsLimit {
                    context: context.to_string(),
                    buffer_count,
                    item_limit: self.item_limit,
                });
            }

            if let Some(filter) = &self.item_filter
                && !filter.contains(&buffer.item_type)
            {
                return Err(SegmentSerdeError::BufferViolatesFilter {
                    context: context.to_string(),
                    item_type: buffer.item_type,
                    allowed_types: filter.clone(),
                });
            }
        }
        Ok(())
    }
}

impl From<&BufferedInputConnection> for BufferedInputConnectionSchema {
    fn from(conn: &BufferedInputConnection) -> Self {
        Self {
            item_limit: conn.item_limit(),
            item_filter: conn.item_filter().map(|f| f.to_vec()),
            buffer: conn.buffer().map(StackSchema::from),
        }
    }
}

impl From<BufferedInputConnectionSchema> for BufferedInputConnection {
    fn from(schema: BufferedInputConnectionSchema) -> Self {
        BufferedInputConnection::with_buffer(
            schema.item_limit,
            schema.item_filter,
            schema.buffer.map(crate::logistics::Stack::from),
        )
    }
}

/// Serializable representation of a buffered output connection.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BufferedOutputConnectionSchema {
    pub item_limit: u16,
    pub output_stack_size: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_filter: Option<Vec<u16>>,
    /// Current buffer contents (runtime state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buffer: Option<StackSchema>,
}

impl BufferedOutputConnectionSchema {
    /// Validates this connection schema, returning an error if invariants are violated.
    pub fn validate(&self, context: &str) -> Result<(), SegmentSerdeError> {
        if let Some(buffer) = &self.buffer {
            let buffer_count = buffer.item_count as u32 * buffer.multiplicity;
            if buffer_count > self.item_limit as u32 {
                return Err(SegmentSerdeError::BufferExceedsLimit {
                    context: context.to_string(),
                    buffer_count,
                    item_limit: self.item_limit,
                });
            }

            if let Some(filter) = &self.item_filter
                && !filter.contains(&buffer.item_type)
            {
                return Err(SegmentSerdeError::BufferViolatesFilter {
                    context: context.to_string(),
                    item_type: buffer.item_type,
                    allowed_types: filter.clone(),
                });
            }
        }
        Ok(())
    }
}

impl From<&BufferedOutputConnection> for BufferedOutputConnectionSchema {
    fn from(conn: &BufferedOutputConnection) -> Self {
        Self {
            item_limit: conn.item_limit(),
            output_stack_size: conn.output_stack_size(),
            item_filter: conn.item_filter().map(|f| f.to_vec()),
            buffer: conn.buffer().map(StackSchema::from),
        }
    }
}

impl From<BufferedOutputConnectionSchema> for BufferedOutputConnection {
    fn from(schema: BufferedOutputConnectionSchema) -> Self {
        BufferedOutputConnection::with_buffer(
            schema.item_limit,
            schema.output_stack_size,
            schema.item_filter,
            schema.buffer.map(crate::logistics::Stack::from),
        )
    }
}

/// Serializable representation of factory power settings.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FactoryPowerSchema {
    pub energy_per_tick: Energy,
    pub network_id: usize,
}

/// Serializable representation of sleep state for lazy evaluation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct SleepStateSchema {
    /// If Some, component is sleeping until this tick (or wake event).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_at_tick: Option<Ticks>,
    /// If true, component needs to run this tick (woken by event).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_awake: bool,
    /// The tick when state was last computed (for lazy observation).
    #[serde(default, skip_serializing_if = "is_zero_ticks")]
    pub last_computed_tick: Ticks,
}

impl SleepStateSchema {
    fn is_default(&self) -> bool {
        self.wake_at_tick.is_none() && !self.is_awake && self.last_computed_tick == 0
    }

    fn from_sleep_state(state: &SleepState) -> Self {
        Self {
            wake_at_tick: state.wake_at_tick,
            is_awake: state.is_awake,
            last_computed_tick: state.last_computed_tick,
        }
    }

    fn to_sleep_state(&self) -> SleepState {
        let mut state = SleepState::new();
        state.wake_at_tick = self.wake_at_tick;
        state.is_awake = self.is_awake;
        state.last_computed_tick = self.last_computed_tick;
        state
    }
}

/// Serializable representation of a factory.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FactorySchema {
    pub name: String,
    pub input_requirements: Vec<ItemBatchSchema>,
    pub input_connections: Vec<BufferedInputConnectionSchema>,
    pub output_products: Vec<ItemBatchSchema>,
    pub output_connections: Vec<BufferedOutputConnectionSchema>,
    pub ticks_per_cycle: Ticks,
    /// Power settings for this factory. If None, the factory has no power requirements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub power: Option<FactoryPowerSchema>,
    /// Remaining ticks in the current production cycle (runtime state).
    #[serde(default, skip_serializing_if = "is_zero_ticks")]
    pub remaining_ticks_in_cycle: Ticks,
    /// Sleep state for lazy evaluation (runtime state).
    #[serde(default, skip_serializing_if = "SleepStateSchema::is_default")]
    pub sleep_state: SleepStateSchema,
}

fn is_zero_ticks(v: &Ticks) -> bool {
    *v == 0
}

impl FactorySchema {
    /// Validates this factory schema, returning an error if invariants are violated.
    pub fn validate(&self) -> Result<(), SegmentSerdeError> {
        // Validate remaining_ticks_in_cycle bounds
        // remaining_ticks can be 0 to ticks_per_cycle - 1 (or 0 if ticks_per_cycle is 0)
        if self.ticks_per_cycle > 0 && self.remaining_ticks_in_cycle >= self.ticks_per_cycle {
            return Err(SegmentSerdeError::InvalidRemainingTicks {
                factory: self.name.clone(),
                remaining: self.remaining_ticks_in_cycle,
                ticks_per_cycle: self.ticks_per_cycle,
            });
        }

        // Validate all input connections
        for (i, conn) in self.input_connections.iter().enumerate() {
            conn.validate(&format!("{} input connection {}", self.name, i))?;
        }

        // Validate all output connections
        for (i, conn) in self.output_connections.iter().enumerate() {
            conn.validate(&format!("{} output connection {}", self.name, i))?;
        }

        Ok(())
    }

    /// Creates a FactorySchema from a factory ID and FactoryArrays with a given name.
    pub fn from_factory(id: FactoryId, arrays: &FactoryArrays, name: String) -> Self {
        let config = arrays.config(id).expect("Factory ID should be valid");

        let power = config.network_id.map(|network_id| FactoryPowerSchema {
            energy_per_tick: config.energy_per_tick,
            network_id: network_id.0,
        });

        Self {
            name,
            input_requirements: config
                .input_requirements
                .iter()
                .map(ItemBatchSchema::from)
                .collect(),
            input_connections: arrays
                .input_connections(id)
                .iter()
                .map(BufferedInputConnectionSchema::from)
                .collect(),
            output_products: config
                .output_products
                .iter()
                .map(ItemBatchSchema::from)
                .collect(),
            output_connections: arrays
                .output_connections(id)
                .iter()
                .map(BufferedOutputConnectionSchema::from)
                .collect(),
            ticks_per_cycle: arrays.ticks_per_cycle(id),
            power,
            remaining_ticks_in_cycle: arrays.remaining_ticks_in_cycle(id),
            sleep_state: SleepStateSchema::from_sleep_state(&arrays.sleep_state(id)),
        }
    }

    /// Converts this schema into a factory entry in FactoryArrays.
    /// Returns the FactoryId for the new entry.
    pub fn to_factory(&self, arrays: &mut FactoryArrays) -> FactoryId {
        let core = FactoryCoreParams {
            input_requirements: self
                .input_requirements
                .iter()
                .cloned()
                .map(ItemBatch::from)
                .collect(),
            input_connections: self
                .input_connections
                .iter()
                .cloned()
                .map(BufferedInputConnection::from)
                .collect(),
            output_products: self
                .output_products
                .iter()
                .cloned()
                .map(ItemBatch::from)
                .collect(),
            output_connections: self
                .output_connections
                .iter()
                .cloned()
                .map(BufferedOutputConnection::from)
                .collect(),
            ticks_per_cycle: self.ticks_per_cycle,
        };

        let id = match &self.power {
            Some(power) => arrays.add_factory_with_power(
                core,
                FactoryPowerParams {
                    energy_per_tick: power.energy_per_tick,
                    network_id: PowerNetworkId(power.network_id),
                },
            ),
            None => arrays.add_factory(core),
        };

        // Restore runtime state into the arrays
        arrays.set_remaining_ticks_in_cycle(id, self.remaining_ticks_in_cycle);
        let sleep_state = self.sleep_state.to_sleep_state();
        if sleep_state.is_awake {
            arrays.wake(id);
        } else {
            arrays.clear_awake(id);
        }
        if let Some(wake_tick) = sleep_state.wake_at_tick {
            arrays.schedule_wake(id, wake_tick);
        } else {
            arrays.clear_scheduled_wake(id);
        }
        arrays.mark_computed(id, sleep_state.last_computed_tick);

        id
    }
}

/// Serializable representation of a belt item (stack with metadata).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BeltItemSchema {
    pub stack: StackSchema,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_item_dist: Option<u32>,
    #[serde(default = "default_group_size", skip_serializing_if = "is_one_u32")]
    pub group_size: u32,
}

fn default_group_size() -> u32 {
    1
}

fn is_one_u32(v: &u32) -> bool {
    *v == 1
}

/// Serializable representation of a belt.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BeltSchema {
    pub name: String,
    pub length: u32,
    pub speed: u32,
    /// Empty space at the front of the belt (runtime state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty_space_front: Option<u32>,
    /// Empty space at the back of the belt (runtime state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty_space_back: Option<u32>,
    /// Items currently on the belt (runtime state).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<BeltItemSchema>,
    /// Sleep state for lazy evaluation (runtime state).
    #[serde(default, skip_serializing_if = "SleepStateSchema::is_default")]
    pub sleep_state: SleepStateSchema,
}

impl BeltSchema {
    /// Validates this belt schema, returning an error if invariants are violated.
    ///
    /// Note: Belt state validation is intentionally lenient because during simulation,
    /// belts can have transient states where the empty_space values represent distances
    /// to the next receiving endpoint rather than strictly within the belt bounds.
    /// We validate basic structural invariants only.
    pub fn validate(&self) -> Result<(), SegmentSerdeError> {
        // Validate that items have proper structure:
        // - Only the last item can have no next_item_dist
        for (i, item) in self.items.iter().enumerate() {
            if item.next_item_dist.is_none() && i < self.items.len() - 1 {
                return Err(SegmentSerdeError::InvalidBeltState {
                    belt: self.name.clone(),
                    reason: format!("item {} has no next_item_dist but is not the last item", i),
                });
            }
        }

        // Validate that items don't occupy more space than the belt length
        let total_item_space: u32 = self
            .items
            .iter()
            .map(|item| item.stack.multiplicity * ITEM_SIZE)
            .sum();

        if total_item_space > self.length {
            return Err(SegmentSerdeError::InvalidBeltState {
                belt: self.name.clone(),
                reason: format!(
                    "items occupy {} units but belt length is only {}",
                    total_item_space, self.length
                ),
            });
        }

        Ok(())
    }

    pub fn from_belt(belt: &Belt, name: String) -> Self {
        Self::from_belt_with_state(belt, name, belt.sleep_state())
    }

    /// Creates a BeltSchema from a belt with sleep state from SoA arrays.
    pub fn from_belt_with_state(belt: &Belt, name: String, sleep_state: &SleepState) -> Self {
        let items: Vec<BeltItemSchema> = belt
            .items_iter()
            .map(|(stack, next_item_dist, group_size)| BeltItemSchema {
                stack: StackSchema::from(stack),
                next_item_dist,
                group_size,
            })
            .collect();

        // Only include state fields if the belt has items
        let (empty_space_front, empty_space_back) = if items.is_empty() {
            (None, None)
        } else {
            (
                Some(belt.empty_space_front()),
                Some(belt.empty_space_back()),
            )
        };

        Self {
            name,
            length: belt.length(),
            speed: belt.speed(),
            empty_space_front,
            empty_space_back,
            items,
            sleep_state: SleepStateSchema::from_sleep_state(sleep_state),
        }
    }

    pub fn to_belt(&self) -> Belt {
        if self.items.is_empty() {
            let mut belt = Belt::new(self.length, self.speed);
            belt.set_sleep_state(self.sleep_state.to_sleep_state());
            belt
        } else {
            let items: Vec<(crate::logistics::Stack, Option<u32>, u32)> = self
                .items
                .iter()
                .map(|item| {
                    (
                        crate::logistics::Stack::from(item.stack.clone()),
                        item.next_item_dist,
                        item.group_size,
                    )
                })
                .collect();

            let mut belt = Belt::with_state(
                self.length,
                self.speed,
                self.empty_space_front.unwrap_or(self.length),
                self.empty_space_back.unwrap_or(self.length),
                items,
            );
            belt.set_sleep_state(self.sleep_state.to_sleep_state());
            belt
        }
    }
}

/// Serializable representation of a storage container.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageSchema {
    pub name: String,
    pub capacity: u32,
    pub default_stack_limit: u16,
    #[serde(default)]
    pub mode: StorageModeSchema,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub item_stack_limits: HashMap<u16, u16>,
    /// Current contents of the storage (runtime state).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slots: Vec<StackSchema>,
}

/// Serializable representation of storage mode.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum StorageModeSchema {
    #[default]
    Fifo,
    Lifo,
}

impl From<StorageMode> for StorageModeSchema {
    fn from(mode: StorageMode) -> Self {
        match mode {
            StorageMode::Fifo => StorageModeSchema::Fifo,
            StorageMode::Lifo => StorageModeSchema::Lifo,
        }
    }
}

impl From<StorageModeSchema> for StorageMode {
    fn from(schema: StorageModeSchema) -> Self {
        match schema {
            StorageModeSchema::Fifo => StorageMode::Fifo,
            StorageModeSchema::Lifo => StorageMode::Lifo,
        }
    }
}

impl StorageSchema {
    /// Validates this storage schema, returning an error if invariants are violated.
    pub fn validate(&self) -> Result<(), SegmentSerdeError> {
        // Validate that slot count doesn't exceed capacity
        if self.slots.len() > self.capacity as usize {
            return Err(SegmentSerdeError::StorageExceedsCapacity {
                storage: self.name.clone(),
                slot_count: self.slots.len(),
                capacity: self.capacity,
            });
        }
        Ok(())
    }

    pub fn from_storage(storage: &Storage, name: String) -> Self {
        Self {
            name,
            capacity: storage.capacity(),
            default_stack_limit: storage.default_stack_limit(),
            mode: storage.mode().into(),
            item_stack_limits: storage.item_stack_limits().clone(),
            slots: storage.slots().iter().map(StackSchema::from).collect(),
        }
    }

    pub fn to_storage(&self) -> Storage {
        let initial_contents: Vec<crate::logistics::Stack> = self
            .slots
            .iter()
            .cloned()
            .map(crate::logistics::Stack::from)
            .collect();

        let mut storage =
            Storage::with_contents(self.capacity, self.default_stack_limit, initial_contents);
        storage.set_mode(self.mode.into());
        for (&item_type, &limit) in &self.item_stack_limits {
            storage.set_item_stack_limit(item_type, limit);
        }
        storage
    }
}

/// Serializable representation of a router configuration.
///
/// Supports both buffer-model routers (connection counts) and legacy belt-based routers.
/// On deserialization, connection counts take precedence over belt lists.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouterConfigSchema {
    pub name: String,

    // Buffer-model fields (preferred for new routers)
    /// Number of priority input connections (buffer-model).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub priority_input_count: usize,
    /// Number of round-robin input connections (buffer-model).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub rr_input_count: usize,
    /// Number of priority output connections (buffer-model).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub priority_output_count: usize,
    /// Number of round-robin output connections (buffer-model).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub rr_output_count: usize,

    // Legacy belt-based fields (for backward compatibility)
    /// Belt names for priority inputs (legacy).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub priority_input_belts: Vec<String>,
    /// Belt names for round-robin inputs (legacy).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rr_input_belts: Vec<String>,
    /// Belt names for priority outputs (legacy).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub priority_output_belts: Vec<String>,
    /// Belt names for round-robin outputs (legacy).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rr_output_belts: Vec<String>,

    /// Current round-robin index for inputs (runtime state).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub input_rr_index: usize,
    /// Current round-robin index for outputs (runtime state).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub output_rr_index: usize,
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

impl RouterConfigSchema {
    /// Returns true if this schema uses the buffer-model (connection counts).
    pub fn uses_buffer_model(&self) -> bool {
        self.priority_input_count > 0
            || self.rr_input_count > 0
            || self.priority_output_count > 0
            || self.rr_output_count > 0
    }

    /// Validates this router config schema, returning an error if invariants are violated.
    pub fn validate(&self) -> Result<(), SegmentSerdeError> {
        // Determine RR input/output counts based on model
        let rr_input_count = if self.uses_buffer_model() {
            self.rr_input_count
        } else {
            self.rr_input_belts.len()
        };
        let rr_output_count = if self.uses_buffer_model() {
            self.rr_output_count
        } else {
            self.rr_output_belts.len()
        };

        // Validate input_rr_index is within bounds
        if rr_input_count > 0 && self.input_rr_index >= rr_input_count {
            return Err(SegmentSerdeError::InvalidRouterRrIndex {
                router: self.name.clone(),
                index_type: "input_rr_index".to_string(),
                index: self.input_rr_index,
                belt_count: rr_input_count,
            });
        }

        // Validate output_rr_index is within bounds
        if rr_output_count > 0 && self.output_rr_index >= rr_output_count {
            return Err(SegmentSerdeError::InvalidRouterRrIndex {
                router: self.name.clone(),
                index_type: "output_rr_index".to_string(),
                index: self.output_rr_index,
                belt_count: rr_output_count,
            });
        }

        Ok(())
    }

    /// Creates a schema from RouterArrays for a given router ID.
    pub fn from_router(
        router_arrays: &RouterArrays,
        id: RouterId,
        name: String,
        _belt_names: &[String],
    ) -> Self {
        let (input_rr_index, output_rr_index) = router_arrays.rr_indices(id);

        // All routers use buffer-model: output connection counts
        Self {
            name,
            priority_input_count: router_arrays.priority_input_connections(id).len(),
            rr_input_count: router_arrays.rr_input_connections(id).len(),
            priority_output_count: router_arrays.priority_output_connections(id).len(),
            rr_output_count: router_arrays.rr_output_connections(id).len(),
            priority_input_belts: vec![],
            rr_input_belts: vec![],
            priority_output_belts: vec![],
            rr_output_belts: vec![],
            input_rr_index,
            output_rr_index,
        }
    }

    /// Adds this router to RouterArrays.
    pub fn add_to_arrays(
        &self,
        router_arrays: &mut RouterArrays,
        _belt_indices: &HashMap<&str, usize>,
    ) -> Result<RouterId, SegmentSerdeError> {
        // Use connection counts from schema (buffer-model only)
        // Legacy belt names are ignored - GraphEdges connect belts to routers
        let (priority_input_count, rr_input_count, priority_output_count, rr_output_count) =
            if self.uses_buffer_model() {
                (
                    self.priority_input_count,
                    self.rr_input_count,
                    self.priority_output_count,
                    self.rr_output_count,
                )
            } else {
                // Convert legacy belt lists to counts
                (
                    self.priority_input_belts.len(),
                    self.rr_input_belts.len(),
                    self.priority_output_belts.len(),
                    self.rr_output_belts.len(),
                )
            };

        let id = router_arrays.add_buffer_only_with_state(
            priority_input_count,
            rr_input_count,
            priority_output_count,
            rr_output_count,
            self.input_rr_index,
            self.output_rr_index,
            true, // Start awake
        );
        Ok(id)
    }
}

/// Serializable representation of a connection handle.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConnectionHandleSchema {
    pub node: String,
    pub kind: ConnectionKindSchema,
    pub index: usize,
}

/// Serializable representation of connection kind.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ConnectionKindSchema {
    Input,
    Output,
}

/// Serializable representation of an edge (belt connection).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EdgeSchema {
    pub belt: String,
    pub from: ConnectionHandleSchema,
    pub to: ConnectionHandleSchema,
}

// =============================================================================
// GraphEdge Serialization (for router connections with port types)
// =============================================================================

/// Serializable representation of GraphConnectionKind.
///
/// Includes router-specific port types (priority/RR inputs/outputs).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GraphConnectionKindSchema {
    Input,
    Output,
    RouterPriorityInput,
    RouterRrInput,
    RouterPriorityOutput,
    RouterRrOutput,
}

impl From<GraphConnectionKind> for GraphConnectionKindSchema {
    fn from(kind: GraphConnectionKind) -> Self {
        match kind {
            GraphConnectionKind::Input => GraphConnectionKindSchema::Input,
            GraphConnectionKind::Output => GraphConnectionKindSchema::Output,
            GraphConnectionKind::RouterPriorityInput => {
                GraphConnectionKindSchema::RouterPriorityInput
            }
            GraphConnectionKind::RouterRrInput => GraphConnectionKindSchema::RouterRrInput,
            GraphConnectionKind::RouterPriorityOutput => {
                GraphConnectionKindSchema::RouterPriorityOutput
            }
            GraphConnectionKind::RouterRrOutput => GraphConnectionKindSchema::RouterRrOutput,
        }
    }
}

impl From<GraphConnectionKindSchema> for GraphConnectionKind {
    fn from(schema: GraphConnectionKindSchema) -> Self {
        match schema {
            GraphConnectionKindSchema::Input => GraphConnectionKind::Input,
            GraphConnectionKindSchema::Output => GraphConnectionKind::Output,
            GraphConnectionKindSchema::RouterPriorityInput => {
                GraphConnectionKind::RouterPriorityInput
            }
            GraphConnectionKindSchema::RouterRrInput => GraphConnectionKind::RouterRrInput,
            GraphConnectionKindSchema::RouterPriorityOutput => {
                GraphConnectionKind::RouterPriorityOutput
            }
            GraphConnectionKindSchema::RouterRrOutput => GraphConnectionKind::RouterRrOutput,
        }
    }
}

/// Serializable representation of a graph connection handle.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GraphConnectionHandleSchema {
    pub node: String,
    pub kind: GraphConnectionKindSchema,
    pub index: usize,
}

/// Serializable representation of a GraphEdge (unified edge with router port types).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GraphEdgeSchema {
    pub belt: String,
    pub from: GraphConnectionHandleSchema,
    pub to: GraphConnectionHandleSchema,
}

/// The main segment schema containing all components and their connections.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentSchema {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub belts: Vec<BeltSchema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factories: Vec<FactorySchema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routers: Vec<RouterConfigSchema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub storages: Vec<StorageSchema>,
    /// Legacy edges (factory/storage connections without router port types).
    /// Deprecated - use graph_edges instead.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<EdgeSchema>,
    /// Unified graph edges (includes router connections with port types).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub graph_edges: Vec<GraphEdgeSchema>,
    /// Current simulation tick (for lazy evaluation scheduling).
    #[serde(default, skip_serializing_if = "is_zero_ticks")]
    pub current_tick: Ticks,
}

impl SegmentSchema {
    /// Serializes the schema to a YAML string.
    pub fn to_yaml(&self) -> Result<String, SegmentSerdeError> {
        Ok(serde_yaml::to_string(self)?)
    }

    /// Deserializes a schema from a YAML string.
    pub fn from_yaml(yaml: &str) -> Result<Self, SegmentSerdeError> {
        Ok(serde_yaml::from_str(yaml)?)
    }

    /// Converts a Segment into a SegmentSchema.
    ///
    /// Node names are generated as `factory_0`, `router_0`, `storage_0`, etc.
    /// Belt names are generated as `belt_0`, `belt_1`, etc.
    pub fn from_segment(segment: &Segment) -> Self {
        let mut belt_names: Vec<String> = Vec::new();
        let mut factory_names: Vec<String> = Vec::new();
        let mut router_names: Vec<String> = Vec::new();
        let mut storage_names: Vec<String> = Vec::new();

        // Create belt schemas (using sleep state from SoA arrays)
        let belt_sleep_arrays = segment.belt_sleep_arrays();
        let belts: Vec<BeltSchema> = segment
            .belts()
            .iter()
            .enumerate()
            .map(|(i, belt)| {
                let name = format!("belt_{}", i);
                belt_names.push(name.clone());
                // Build sleep state from SoA arrays
                let sleep_state = SleepState {
                    is_awake: belt_sleep_arrays.is_awake(BeltId::new(i as u32, 0)),
                    wake_at_tick: belt_sleep_arrays.wake_at_tick(BeltId::new(i as u32, 0)),
                    last_computed_tick: belt_sleep_arrays
                        .last_computed_tick(BeltId::new(i as u32, 0)),
                };
                BeltSchema::from_belt_with_state(belt, name, &sleep_state)
            })
            .collect();

        // Create factory schemas
        let factory_arrays = segment.factory_arrays();
        let factories: Vec<FactorySchema> = (0..factory_arrays.len())
            .map(|i| {
                let name = format!("factory_{}", i);
                factory_names.push(name.clone());
                FactorySchema::from_factory(FactoryId::new(i as u32, 0), factory_arrays, name)
            })
            .collect();

        // Create router schemas
        let router_arrays = segment.router_arrays();
        let routers: Vec<RouterConfigSchema> = (0..router_arrays.len())
            .map(|i| {
                let name = format!("router_{}", i);
                router_names.push(name.clone());
                RouterConfigSchema::from_router(
                    router_arrays,
                    RouterId::new(i as u32, 0),
                    name,
                    &belt_names,
                )
            })
            .collect();

        // Create storage schemas
        let storages: Vec<StorageSchema> = segment
            .storages()
            .iter()
            .enumerate()
            .map(|(i, storage)| {
                let name = format!("storage_{}", i);
                storage_names.push(name.clone());
                StorageSchema::from_storage(storage, name)
            })
            .collect();

        // Helper to convert NodeId to string name
        let node_to_name = |node: &NodeId| -> String {
            match node {
                NodeId::Factory(fid) => factory_names.get(fid.idx()).cloned().unwrap_or_default(),
                NodeId::Storage(sid) => storage_names.get(sid.idx()).cloned().unwrap_or_default(),
                NodeId::StationSlot(station_id, slot_id) => {
                    format!(
                        "station_s{}_l{}_slot_{}",
                        station_id.segment_id.0, station_id.local_id.0, slot_id.0
                    )
                }
                NodeId::Router(rid) => router_names.get(rid.idx()).cloned().unwrap_or_default(),
            }
        };

        // Helper to convert GraphNode to string name
        let graph_node_to_name = |node: &GraphNode| -> String { node_to_name(&node.to_node_id()) };

        // Collect graph edges from both sources:
        // 1. Existing GraphEdges (router connections with port types)
        // 2. Legacy Edges converted to GraphEdge format
        let mut graph_edges: Vec<GraphEdgeSchema> = Vec::new();
        let mut serialized_belts: std::collections::HashSet<usize> =
            std::collections::HashSet::new();

        // First, serialize existing GraphEdges (preserves router port types)
        for edge in segment.graph_edges() {
            serialized_belts.insert(edge.belt.idx());
            graph_edges.push(GraphEdgeSchema {
                belt: belt_names.get(edge.belt.idx()).cloned().unwrap_or_default(),
                from: GraphConnectionHandleSchema {
                    node: graph_node_to_name(&edge.from.node),
                    kind: edge.from.kind.into(),
                    index: edge.from.index,
                },
                to: GraphConnectionHandleSchema {
                    node: graph_node_to_name(&edge.to.node),
                    kind: edge.to.kind.into(),
                    index: edge.to.index,
                },
            });
        }

        Self {
            belts,
            factories,
            routers,
            storages,
            edges: vec![], // Legacy edges deprecated - use graph_edges
            graph_edges,
            current_tick: segment.current_tick(),
        }
    }

    /// Converts this schema into a Segment.
    pub fn to_segment(&self) -> Result<Segment, SegmentSerdeError> {
        // Build name-to-index maps
        let belt_indices: HashMap<&str, usize> = self
            .belts
            .iter()
            .enumerate()
            .map(|(i, b)| (b.name.as_str(), i))
            .collect();

        let factory_indices: HashMap<&str, usize> = self
            .factories
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name.as_str(), i))
            .collect();

        let storage_indices: HashMap<&str, usize> = self
            .storages
            .iter()
            .enumerate()
            .map(|(i, s)| (s.name.as_str(), i))
            .collect();

        // Helper to resolve node name to NodeId (unused but kept for backward compatibility)
        let _resolve_node = |name: &str| -> Result<NodeId, SegmentSerdeError> {
            if let Some(&i) = factory_indices.get(name) {
                return Ok(NodeId::Factory(FactoryId::new(i as u32, 0)));
            }
            if let Some(&i) = storage_indices.get(name) {
                return Ok(NodeId::Storage(StorageId::new(i as u32, 0)));
            }
            // Try parsing station slot format: "station_s{segment_id}_l{local_id}_slot_{slot_id}"
            if name.starts_with("station_s") {
                let parts: Vec<&str> = name.split('_').collect();
                // Format: ["station", "s{segment}", "l{local}", "slot", "{slot_id}"]
                if parts.len() == 5
                    && parts[0] == "station"
                    && parts[3] == "slot"
                    && parts[1].starts_with('s')
                    && parts[2].starts_with('l')
                    && let (Ok(segment_id), Ok(local_id), Ok(slot_id)) = (
                        parts[1][1..].parse::<usize>(),
                        parts[2][1..].parse::<u32>(),
                        parts[4].parse::<usize>(),
                    )
                {
                    return Ok(NodeId::StationSlot(
                        factory_types::GlobalStationId {
                            segment_id: factory_types::SegmentId(segment_id),
                            local_id: factory_types::SegmentLocalStationId(local_id),
                        },
                        factory_types::StationSlotId(slot_id),
                    ));
                }
            }
            Err(SegmentSerdeError::NodeNotFound(name.to_string()))
        };

        // Validate all schemas before building components
        for belt in &self.belts {
            belt.validate()?;
        }
        for factory in &self.factories {
            factory.validate()?;
        }
        for router in &self.routers {
            router.validate()?;
        }
        for storage in &self.storages {
            storage.validate()?;
        }

        // Build components
        let belts: Vec<Belt> = self.belts.iter().map(|b| b.to_belt()).collect();
        let mut factory_arrays = FactoryArrays::new();
        for f in &self.factories {
            f.to_factory(&mut factory_arrays);
        }
        let mut router_arrays = RouterArrays::new();
        for r in &self.routers {
            r.add_to_arrays(&mut router_arrays, &belt_indices)?;
        }
        let storages: Vec<Storage> = self.storages.iter().map(|s| s.to_storage()).collect();

        // Helper to validate connection index for a node
        let validate_connection =
            |handle: &ConnectionHandleSchema| -> Result<(), SegmentSerdeError> {
                let (max_inputs, max_outputs) =
                    if let Some(&i) = factory_indices.get(handle.node.as_str()) {
                        let schema = &self.factories[i];
                        (
                            schema.input_connections.len(),
                            schema.output_connections.len(),
                        )
                    } else if storage_indices.contains_key(handle.node.as_str()) {
                        // Storage has a single virtual input/output at index 0
                        (1, 1)
                    } else {
                        // Node not found - this will be caught by resolve_node
                        return Ok(());
                    };

                let (max, kind_str) = match handle.kind {
                    ConnectionKindSchema::Input => (max_inputs, "input"),
                    ConnectionKindSchema::Output => (max_outputs, "output"),
                };

                if handle.index >= max {
                    return Err(SegmentSerdeError::InvalidConnectionIndex {
                        node: handle.node.clone(),
                        kind: kind_str.to_string(),
                        index: handle.index,
                        max,
                    });
                }

                Ok(())
            };

        // Build router indices map for resolving graph nodes
        let router_indices: HashMap<&str, usize> = self
            .routers
            .iter()
            .enumerate()
            .map(|(i, r)| (r.name.as_str(), i))
            .collect();

        // Helper to resolve node name to GraphNode
        let resolve_graph_node = |name: &str| -> Result<GraphNode, SegmentSerdeError> {
            if let Some(&i) = factory_indices.get(name) {
                return Ok(GraphNode::Factory(FactoryId::new(i as u32, 0)));
            }
            if let Some(&i) = storage_indices.get(name) {
                return Ok(GraphNode::Storage(StorageId::new(i as u32, 0)));
            }
            if let Some(&i) = router_indices.get(name) {
                return Ok(GraphNode::Router(RouterId::new(i as u32, 0)));
            }
            // Try parsing station slot format
            if name.starts_with("station_s") {
                let parts: Vec<&str> = name.split('_').collect();
                if parts.len() == 5
                    && parts[0] == "station"
                    && parts[3] == "slot"
                    && parts[1].starts_with('s')
                    && parts[2].starts_with('l')
                    && let (Ok(segment_id), Ok(local_id), Ok(slot_id)) = (
                        parts[1][1..].parse::<usize>(),
                        parts[2][1..].parse::<u32>(),
                        parts[4].parse::<usize>(),
                    )
                {
                    return Ok(GraphNode::StationSlot(
                        factory_types::GlobalStationId {
                            segment_id: factory_types::SegmentId(segment_id),
                            local_id: factory_types::SegmentLocalStationId(local_id),
                        },
                        factory_types::StationSlotId(slot_id),
                    ));
                }
            }
            Err(SegmentSerdeError::NodeNotFound(name.to_string()))
        };

        // Create segment with empty graph_edges (we'll add them below)
        let mut segment = Segment::new(belts, factory_arrays, router_arrays, storages, vec![]);

        // Convert legacy edges to GraphEdge format (for backward compatibility)
        for edge_schema in &self.edges {
            let belt_idx = belt_indices
                .get(edge_schema.belt.as_str())
                .ok_or_else(|| SegmentSerdeError::BeltNotFound(edge_schema.belt.clone()))?;

            // Validate connection indices before resolving nodes
            validate_connection(&edge_schema.from)?;
            validate_connection(&edge_schema.to)?;

            let from_node = resolve_graph_node(&edge_schema.from.node)?;
            let to_node = resolve_graph_node(&edge_schema.to.node)?;

            let from_kind = match edge_schema.from.kind {
                ConnectionKindSchema::Input => GraphConnectionKind::Input,
                ConnectionKindSchema::Output => GraphConnectionKind::Output,
            };
            let to_kind = match edge_schema.to.kind {
                ConnectionKindSchema::Input => GraphConnectionKind::Input,
                ConnectionKindSchema::Output => GraphConnectionKind::Output,
            };

            let graph_edge = GraphEdge::new(
                BeltId::new(*belt_idx as u32, 0),
                GraphConnectionHandle::new(from_node, from_kind, edge_schema.from.index),
                GraphConnectionHandle::new(to_node, to_kind, edge_schema.to.index),
            );
            segment.add_graph_edge(graph_edge);
        }

        // Deserialize graph edges (unified format with router port types)
        for graph_edge_schema in &self.graph_edges {
            let belt_idx = belt_indices
                .get(graph_edge_schema.belt.as_str())
                .ok_or_else(|| SegmentSerdeError::BeltNotFound(graph_edge_schema.belt.clone()))?;

            let from_node = resolve_graph_node(&graph_edge_schema.from.node)?;
            let to_node = resolve_graph_node(&graph_edge_schema.to.node)?;

            let graph_edge = GraphEdge::new(
                BeltId::new(*belt_idx as u32, 0),
                GraphConnectionHandle::new(
                    from_node,
                    graph_edge_schema.from.kind.into(),
                    graph_edge_schema.from.index,
                ),
                GraphConnectionHandle::new(
                    to_node,
                    graph_edge_schema.to.kind.into(),
                    graph_edge_schema.to.index,
                ),
            );
            segment.add_graph_edge(graph_edge);
        }

        segment.set_current_tick(self.current_tick);
        Ok(segment)
    }
}

impl Segment {
    /// Serializes this segment to a YAML string.
    pub fn to_yaml(&self) -> Result<String, SegmentSerdeError> {
        SegmentSchema::from_segment(self).to_yaml()
    }

    /// Deserializes a segment from a YAML string.
    pub fn from_yaml(yaml: &str) -> Result<Self, SegmentSerdeError> {
        SegmentSchema::from_yaml(yaml)?.to_segment()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::ITEM_SIZE;

    fn create_simple_segment() -> Segment {
        // A simple segment: storage -> factory -> storage
        let input_storage = Storage::new(100, 64);
        let output_storage = Storage::new(100, 64);

        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 5,
        });

        let belts = vec![
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // input belt
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // output belt
        ];

        let graph_edges = vec![
            GraphEdge::new(
                BeltId::new(0, 0),
                GraphConnectionHandle::new(
                    GraphNode::Storage(StorageId::new(0, 0)),
                    GraphConnectionKind::Output,
                    0,
                ),
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(0, 0)),
                    GraphConnectionKind::Input,
                    0,
                ),
            ),
            GraphEdge::new(
                BeltId::new(1, 0),
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(0, 0)),
                    GraphConnectionKind::Output,
                    0,
                ),
                GraphConnectionHandle::new(
                    GraphNode::Storage(StorageId::new(1, 0)),
                    GraphConnectionKind::Input,
                    0,
                ),
            ),
        ];

        Segment::new(
            belts,
            factory_arrays,
            RouterArrays::new(),
            vec![input_storage, output_storage],
            graph_edges,
        )
    }

    #[test]
    fn test_segment_serialization_roundtrip() {
        let segment = create_simple_segment();

        // Serialize to YAML
        let yaml = segment.to_yaml().expect("should serialize");

        // Deserialize back
        let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

        // Re-serialize to compare
        let yaml2 = deserialized.to_yaml().expect("should serialize again");

        // The YAML should be identical
        assert_eq!(yaml, yaml2);
    }

    #[test]
    fn test_schema_equality() {
        let segment = create_simple_segment();
        let schema1 = SegmentSchema::from_segment(&segment);
        let schema2 = SegmentSchema::from_segment(&segment);

        assert_eq!(schema1, schema2);
    }

    #[test]
    fn test_factory_power_settings_roundtrip() {
        // Create a factory with power settings
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
                input_connections: vec![BufferedInputConnection::new(10, None)],
                output_products: vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                network_id: PowerNetworkId(42),
            },
        );

        let segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Serialize to YAML
        let yaml = segment.to_yaml().expect("should serialize");

        // Deserialize back
        let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

        // Check that power settings are preserved (via factory_arrays)
        let original_fid = FactoryId::new(0, 0);
        let original_config = segment.factory_arrays().config(original_fid).unwrap();
        let deserialized_fid = FactoryId::new(0, 0);
        let deserialized_config = deserialized
            .factory_arrays()
            .config(deserialized_fid)
            .unwrap();

        assert_eq!(
            original_config.energy_per_tick, deserialized_config.energy_per_tick,
            "energy_per_tick should be preserved"
        );
        assert_eq!(
            original_config.network_id, deserialized_config.network_id,
            "network_id should be preserved"
        );

        // Also verify via schema comparison
        let schema1 = SegmentSchema::from_segment(&segment);
        let schema2 = SegmentSchema::from_segment(&deserialized);
        assert_eq!(schema1, schema2, "Schemas should be equal after roundtrip");
    }

    #[test]
    fn test_factory_without_power_roundtrip() {
        // Create a factory WITHOUT power settings
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 5,
        });

        let segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Serialize to YAML
        let yaml = segment.to_yaml().expect("should serialize");

        // Verify power field is not in the YAML (skip_serializing_if = "Option::is_none")
        assert!(
            !yaml.contains("power:"),
            "power field should not be present for non-powered factory"
        );

        // Deserialize back
        let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

        // Check that the factory has no power settings (via factory_arrays)
        let fid = FactoryId::new(0, 0);
        let config = deserialized.factory_arrays().config(fid).unwrap();
        assert_eq!(
            config.energy_per_tick, 0,
            "energy_per_tick should be 0 for non-powered factory"
        );
        assert_eq!(
            config.network_id, None,
            "network_id should be None for non-powered factory"
        );
    }

    #[test]
    fn test_router_config_roundtrip() {
        // Test that buffer-model routers serialize/deserialize correctly
        let belts = vec![
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // belt 0
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // belt 1
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // belt 2
        ];

        // Buffer-model router with 1 priority input and 2 rr outputs
        let mut router_arrays = RouterArrays::new();
        router_arrays.add_buffer_only(
            1, // 1 priority input
            0, // 0 rr inputs
            0, // 0 priority outputs
            2, // 2 rr outputs
        );

        let factory_arrays = FactoryArrays::new();
        let segment = Segment::new(belts, factory_arrays, router_arrays, vec![], vec![]);

        // Serialize to YAML
        let yaml = segment.to_yaml().expect("should serialize");

        // Verify the YAML contains connection counts (buffer model)
        assert!(
            yaml.contains("priority_input_count: 1"),
            "YAML should contain priority_input_count"
        );
        assert!(
            yaml.contains("rr_output_count: 2"),
            "YAML should contain rr_output_count"
        );

        // Deserialize back
        let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

        // Verify the deserialized router uses buffer model
        let rid = RouterId::new(0, 0);
        assert!(
            deserialized.router_arrays().uses_buffer_model(rid),
            "Deserialized router should use buffer model"
        );

        // Verify connection counts match
        assert_eq!(
            deserialized
                .router_arrays()
                .priority_input_connections(rid)
                .len(),
            1
        );
        assert_eq!(
            deserialized
                .router_arrays()
                .rr_output_connections(rid)
                .len(),
            2
        );

        // Re-serialize to compare schemas
        let schema1 = SegmentSchema::from_segment(&segment);
        let schema2 = SegmentSchema::from_segment(&deserialized);

        assert_eq!(schema1, schema2, "Schemas should be equal after roundtrip");
    }

    #[test]
    fn test_invalid_factory_input_connection_index() {
        let yaml = r#"
factories:
- name: factory_0
  input_requirements:
  - item_type: 1
    quantity: 1
  input_connections:
  - item_limit: 10
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
storages:
- name: storage_0
  capacity: 100
  default_stack_limit: 64
belts:
- name: belt_0
  length: 512
  speed: 128
edges:
- belt: belt_0
  from:
    node: storage_0
    kind: output
    index: 0
  to:
    node: factory_0
    kind: input
    index: 5  # Invalid: factory only has 1 input connection (index 0)
sinks:
- factory_0
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject invalid input connection index"),
            Err(SegmentSerdeError::InvalidConnectionIndex {
                node,
                kind,
                index,
                max,
            }) => {
                assert_eq!(node, "factory_0");
                assert_eq!(kind, "input");
                assert_eq!(index, 5);
                assert_eq!(max, 1);
            }
            Err(e) => panic!("Expected InvalidConnectionIndex error, got: {:?}", e),
        }
    }

    #[test]
    fn test_invalid_factory_output_connection_index() {
        let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections: []
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
storages:
- name: storage_0
  capacity: 100
  default_stack_limit: 64
belts:
- name: belt_0
  length: 512
  speed: 128
edges:
- belt: belt_0
  from:
    node: factory_0
    kind: output
    index: 3  # Invalid: factory only has 1 output connection (index 0)
  to:
    node: storage_0
    kind: input
    index: 0
sinks:
- storage_0
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject invalid output connection index"),
            Err(SegmentSerdeError::InvalidConnectionIndex {
                node,
                kind,
                index,
                max,
            }) => {
                assert_eq!(node, "factory_0");
                assert_eq!(kind, "output");
                assert_eq!(index, 3);
                assert_eq!(max, 1);
            }
            Err(e) => panic!("Expected InvalidConnectionIndex error, got: {:?}", e),
        }
    }

    #[test]
    fn test_invalid_storage_connection_index() {
        let yaml = r#"
storages:
- name: storage_0
  capacity: 100
  default_stack_limit: 64
- name: storage_1
  capacity: 100
  default_stack_limit: 64
belts:
- name: belt_0
  length: 512
  speed: 128
edges:
- belt: belt_0
  from:
    node: storage_0
    kind: output
    index: 1  # Invalid: storage only has virtual index 0
  to:
    node: storage_1
    kind: input
    index: 0
sinks:
- storage_1
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject invalid storage connection index"),
            Err(SegmentSerdeError::InvalidConnectionIndex {
                node,
                kind,
                index,
                max,
            }) => {
                assert_eq!(node, "storage_0");
                assert_eq!(kind, "output");
                assert_eq!(index, 1);
                assert_eq!(max, 1); // Storage has single virtual connection at index 0
            }
            Err(e) => panic!("Expected InvalidConnectionIndex error, got: {:?}", e),
        }
    }

    #[test]
    fn test_valid_edge_at_boundary_index() {
        // Test that index == max-1 is valid (boundary condition)
        let yaml = r#"
factories:
- name: factory_0
  input_requirements:
  - item_type: 1
    quantity: 1
  input_connections:
  - item_limit: 10
  - item_limit: 10
  - item_limit: 10
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
storages:
- name: storage_0
  capacity: 100
  default_stack_limit: 64
belts:
- name: belt_0
  length: 512
  speed: 128
edges:
- belt: belt_0
  from:
    node: storage_0
    kind: output
    index: 0
  to:
    node: factory_0
    kind: input
    index: 2  # Valid: factory has 3 input connections (indices 0-2)
sinks:
- factory_0
"#;

        let result = Segment::from_yaml(yaml);
        assert!(
            result.is_ok(),
            "Should accept valid boundary index: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_full_state_serialization_roundtrip() {
        // Create a small factory setup:
        // - A source factory (produces items with no inputs)
        // - A belt from source to processing factory
        // - A processing factory
        // - A belt from processing factory to storage
        // - A storage container

        let mut factory_arrays = FactoryArrays::new();
        let fid0 = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 2, None)],
            ticks_per_cycle: 3,
        });

        let fid1 = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 2,
        });

        let belts = vec![
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // source -> processing
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // processing -> storage
        ];

        let storage = Storage::new(10, 64);

        let graph_edges = vec![
            // Source factory output -> belt 0 -> processing factory input
            GraphEdge::new(
                BeltId::new(0, 0),
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(0, 0)),
                    GraphConnectionKind::Output,
                    0,
                ),
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(1, 0)),
                    GraphConnectionKind::Input,
                    0,
                ),
            ),
            // Processing factory output -> belt 1 -> storage input
            GraphEdge::new(
                BeltId::new(1, 0),
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(1, 0)),
                    GraphConnectionKind::Output,
                    0,
                ),
                GraphConnectionHandle::new(
                    GraphNode::Storage(StorageId::new(0, 0)),
                    GraphConnectionKind::Input,
                    0,
                ),
            ),
        ];

        let mut segment = Segment::new(
            belts,
            factory_arrays,
            RouterArrays::new(), // no routers
            vec![storage],
            graph_edges,
        );

        // Run the segment for several ticks to build up state
        for _ in 0..15 {
            segment.run();
        }

        // Verify some state was accumulated
        let source_output_count =
            segment.factory_arrays().output_connections(fid0)[0].buffered_item_count();
        let processing_input_count =
            segment.factory_arrays().input_connections(fid1)[0].buffered_item_count();
        let remaining_ticks_0 = segment.factory_arrays().remaining_ticks_in_cycle(fid0);
        let remaining_ticks_1 = segment.factory_arrays().remaining_ticks_in_cycle(fid1);

        // Serialize to YAML
        let yaml = segment.to_yaml().expect("should serialize");

        // Deserialize back
        let restored = Segment::from_yaml(&yaml).expect("should deserialize");

        // Verify state is preserved
        let restored_fid0 = FactoryId::new(0, 0);
        let restored_fid1 = FactoryId::new(1, 0);

        assert_eq!(
            restored.factory_arrays().output_connections(restored_fid0)[0].buffered_item_count(),
            source_output_count,
            "Source factory output buffer should match"
        );
        assert_eq!(
            restored.factory_arrays().input_connections(restored_fid1)[0].buffered_item_count(),
            processing_input_count,
            "Processing factory input buffer should match"
        );
        assert_eq!(
            restored
                .factory_arrays()
                .remaining_ticks_in_cycle(restored_fid0),
            remaining_ticks_0,
            "Source factory remaining ticks should match"
        );
        assert_eq!(
            restored
                .factory_arrays()
                .remaining_ticks_in_cycle(restored_fid1),
            remaining_ticks_1,
            "Processing factory remaining ticks should match"
        );

        // Verify belt state is preserved by checking item counts
        assert_eq!(
            segment.belts()[0].item_count(),
            restored.belts()[0].item_count(),
            "Belt 0 item count should match"
        );
        assert_eq!(
            segment.belts()[1].item_count(),
            restored.belts()[1].item_count(),
            "Belt 1 item count should match"
        );

        // Verify storage state is preserved
        assert_eq!(
            segment.storages()[0].total_item_count(),
            restored.storages()[0].total_item_count(),
            "Storage item count should match"
        );

        // Now run both segments for a few more ticks and verify they stay in sync
        let mut segment_copy = segment;
        let mut restored_copy = restored;

        for _ in 0..10 {
            segment_copy.run();
            restored_copy.run();
        }

        // After running more ticks, both should be in the same state
        assert_eq!(
            segment_copy.factory_arrays().output_connections(fid0)[0].buffered_item_count(),
            restored_copy.factory_arrays().output_connections(fid0)[0].buffered_item_count(),
            "After additional ticks, source output buffers should match"
        );
        assert_eq!(
            segment_copy.factory_arrays().input_connections(fid1)[0].buffered_item_count(),
            restored_copy.factory_arrays().input_connections(fid1)[0].buffered_item_count(),
            "After additional ticks, processing input buffers should match"
        );
        assert_eq!(
            segment_copy.storages()[0].total_item_count(),
            restored_copy.storages()[0].total_item_count(),
            "After additional ticks, storage should match"
        );

        // Serialize both and compare schemas to ensure full equality
        let schema_orig = SegmentSchema::from_segment(&segment_copy);
        let schema_restored = SegmentSchema::from_segment(&restored_copy);
        assert_eq!(
            schema_orig, schema_restored,
            "Full schemas should match after running additional ticks"
        );
    }

    #[test]
    fn test_router_state_serialization_roundtrip() {
        // Test that router round-robin indices are preserved
        let belts = vec![
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // input 1
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // input 2
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // output 1
            Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // output 2
        ];

        // Router with round-robin inputs and outputs (buffer-model)
        let mut router_arrays = RouterArrays::new();
        router_arrays.add_buffer_only_with_state(
            0,    // num_priority_inputs = 0
            2,    // num_rr_inputs = 2
            0,    // num_priority_outputs = 0
            2,    // num_rr_outputs = 2
            1,    // input_rr_index = 1 (simulating some previous execution)
            1,    // output_rr_index = 1
            true, // is_awake
        );

        let factory_arrays = FactoryArrays::new();
        let segment = Segment::new(belts, factory_arrays, router_arrays, vec![], vec![]);

        // Serialize
        let yaml = segment.to_yaml().expect("should serialize");

        // Deserialize
        let restored = Segment::from_yaml(&yaml).expect("should deserialize");

        // Verify router indices are preserved
        let orig_indices = segment.router_arrays().rr_indices(RouterId::new(0, 0));
        let restored_indices = restored.router_arrays().rr_indices(RouterId::new(0, 0));

        assert_eq!(
            orig_indices, restored_indices,
            "Router RR indices should be preserved"
        );
    }

    #[test]
    fn test_belt_items_serialization_roundtrip() {
        use crate::logistics::Stack;

        // Create a belt with items on it
        let mut belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);

        // Add some items
        belt.add_item(Stack::new(1, 5));
        belt.run_with_endpoints(2, crate::logistics::BeltEndpoints::disconnected());
        belt.add_item(Stack::new(2, 3));
        belt.run_with_endpoints(1, crate::logistics::BeltEndpoints::disconnected());
        belt.add_item(Stack::new(1, 5)); // Same type as first, may merge

        let factory_arrays = FactoryArrays::new();
        let segment = Segment::new(
            vec![belt],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![],
        );

        // Verify belt has items
        assert!(
            segment.belts()[0].item_count() > 0,
            "Belt should have items"
        );

        // Serialize
        let yaml = segment.to_yaml().expect("should serialize");

        // Deserialize
        let restored = Segment::from_yaml(&yaml).expect("should deserialize");

        // Verify belt state is preserved
        assert_eq!(
            segment.belts()[0].item_count(),
            restored.belts()[0].item_count(),
            "Belt item count should match"
        );
        assert_eq!(
            segment.belts()[0].empty_space_front(),
            restored.belts()[0].empty_space_front(),
            "Belt empty_space_front should match"
        );
        assert_eq!(
            segment.belts()[0].empty_space_back(),
            restored.belts()[0].empty_space_back(),
            "Belt empty_space_back should match"
        );

        // Compare full schemas
        let schema1 = SegmentSchema::from_segment(&segment);
        let schema2 = SegmentSchema::from_segment(&restored);
        assert_eq!(schema1, schema2, "Full schemas should match");
    }

    #[test]
    fn test_storage_contents_serialization_roundtrip() {
        use crate::logistics::Stack;

        // Create a storage with items
        let storage = Storage::with_contents(
            10,
            64,
            vec![
                Stack {
                    item_type: 1,
                    item_count: 32,
                    multiplicity: 1,
                },
                Stack {
                    item_type: 2,
                    item_count: 16,
                    multiplicity: 1,
                },
                Stack {
                    item_type: 1,
                    item_count: 48,
                    multiplicity: 1,
                },
            ],
        );

        let factory_arrays = FactoryArrays::new();
        let segment = Segment::new(
            vec![],
            factory_arrays,
            RouterArrays::new(),
            vec![storage],
            vec![],
        );

        // Verify storage has contents
        assert_eq!(
            segment.storages()[0].total_item_count(),
            96,
            "Storage should have items"
        );

        // Serialize
        let yaml = segment.to_yaml().expect("should serialize");

        // Deserialize
        let restored = Segment::from_yaml(&yaml).expect("should deserialize");

        // Verify storage state is preserved
        assert_eq!(
            segment.storages()[0].total_item_count(),
            restored.storages()[0].total_item_count(),
            "Storage item count should match"
        );
        assert_eq!(
            segment.storages()[0].used_slots(),
            restored.storages()[0].used_slots(),
            "Storage used slots should match"
        );

        // Compare full schemas
        let schema1 = SegmentSchema::from_segment(&segment);
        let schema2 = SegmentSchema::from_segment(&restored);
        assert_eq!(schema1, schema2, "Full schemas should match");
    }

    // =========================================================================
    // Validation tests
    // =========================================================================

    #[test]
    fn test_reject_buffer_exceeds_limit() {
        let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections:
  - item_limit: 10
    buffer:
      item_type: 1
      item_count: 20
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
sinks:
- factory_0
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject buffer exceeding item_limit"),
            Err(SegmentSerdeError::BufferExceedsLimit {
                buffer_count,
                item_limit,
                ..
            }) => {
                assert_eq!(buffer_count, 20);
                assert_eq!(item_limit, 10);
            }
            Err(e) => panic!("Expected BufferExceedsLimit error, got: {:?}", e),
        }
    }

    #[test]
    fn test_reject_buffer_violates_filter() {
        let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections:
  - item_limit: 10
    item_filter: [1, 2, 3]
    buffer:
      item_type: 99
      item_count: 5
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
sinks:
- factory_0
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject buffer with item_type not in filter"),
            Err(SegmentSerdeError::BufferViolatesFilter {
                item_type,
                allowed_types,
                ..
            }) => {
                assert_eq!(item_type, 99);
                assert_eq!(allowed_types, vec![1, 2, 3]);
            }
            Err(e) => panic!("Expected BufferViolatesFilter error, got: {:?}", e),
        }
    }

    #[test]
    fn test_reject_invalid_remaining_ticks() {
        let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections: []
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
  remaining_ticks_in_cycle: 10
sinks:
- factory_0
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject remaining_ticks_in_cycle >= ticks_per_cycle"),
            Err(SegmentSerdeError::InvalidRemainingTicks {
                remaining,
                ticks_per_cycle,
                ..
            }) => {
                assert_eq!(remaining, 10);
                assert_eq!(ticks_per_cycle, 5);
            }
            Err(e) => panic!("Expected InvalidRemainingTicks error, got: {:?}", e),
        }
    }

    #[test]
    fn test_accept_valid_remaining_ticks() {
        // remaining_ticks_in_cycle can be 0 to ticks_per_cycle - 1
        let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections: []
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
  remaining_ticks_in_cycle: 4
sinks:
- factory_0
"#;

        let result = Segment::from_yaml(yaml);
        assert!(
            result.is_ok(),
            "Should accept remaining_ticks_in_cycle < ticks_per_cycle: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_reject_invalid_belt_state_items_exceed_length() {
        let yaml = r#"
belts:
- name: belt_0
  length: 128
  speed: 128
  items:
  - stack:
      item_type: 1
      item_count: 1
      multiplicity: 2
    # 2 items * 128 = 256 units, but belt length is only 128
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject items that exceed belt length"),
            Err(SegmentSerdeError::InvalidBeltState { belt, .. }) => {
                assert_eq!(belt, "belt_0");
            }
            Err(e) => panic!("Expected InvalidBeltState error, got: {:?}", e),
        }
    }

    #[test]
    fn test_reject_invalid_belt_state_missing_next_item_dist() {
        let yaml = r#"
belts:
- name: belt_0
  length: 512
  speed: 128
  items:
  - stack:
      item_type: 1
      item_count: 1
    # Missing next_item_dist but not the last item
  - stack:
      item_type: 2
      item_count: 1
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject item without next_item_dist when not last"),
            Err(SegmentSerdeError::InvalidBeltState { belt, .. }) => {
                assert_eq!(belt, "belt_0");
            }
            Err(e) => panic!("Expected InvalidBeltState error, got: {:?}", e),
        }
    }

    #[test]
    fn test_reject_invalid_router_rr_index() {
        let yaml = r#"
belts:
- name: belt_0
  length: 512
  speed: 128
- name: belt_1
  length: 512
  speed: 128
routers:
- name: router_0
  rr_input_belts:
  - belt_0
  - belt_1
  input_rr_index: 5
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject input_rr_index >= rr_input_belts.len()"),
            Err(SegmentSerdeError::InvalidRouterRrIndex {
                index, belt_count, ..
            }) => {
                assert_eq!(index, 5);
                assert_eq!(belt_count, 2);
            }
            Err(e) => panic!("Expected InvalidRouterRrIndex error, got: {:?}", e),
        }
    }

    #[test]
    fn test_reject_storage_exceeds_capacity() {
        let yaml = r#"
storages:
- name: storage_0
  capacity: 2
  default_stack_limit: 64
  slots:
  - item_type: 1
    item_count: 10
  - item_type: 2
    item_count: 10
  - item_type: 3
    item_count: 10
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject slots.len() > capacity"),
            Err(SegmentSerdeError::StorageExceedsCapacity {
                slot_count,
                capacity,
                ..
            }) => {
                assert_eq!(slot_count, 3);
                assert_eq!(capacity, 2);
            }
            Err(e) => panic!("Expected StorageExceedsCapacity error, got: {:?}", e),
        }
    }

    #[test]
    fn test_accept_valid_buffer_with_multiplicity() {
        // Buffer with multiplicity should be validated against total items
        let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections:
  - item_limit: 20
    buffer:
      item_type: 1
      item_count: 5
      multiplicity: 3
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
sinks:
- factory_0
"#;

        // 5 * 3 = 15, which is <= 20, so this should succeed
        let result = Segment::from_yaml(yaml);
        assert!(
            result.is_ok(),
            "Should accept buffer where item_count * multiplicity <= item_limit: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_reject_buffer_with_multiplicity_exceeds_limit() {
        let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections:
  - item_limit: 10
    buffer:
      item_type: 1
      item_count: 5
      multiplicity: 3
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
sinks:
- factory_0
"#;

        // 5 * 3 = 15, which is > 10, so this should fail
        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject buffer where item_count * multiplicity > item_limit"),
            Err(SegmentSerdeError::BufferExceedsLimit {
                buffer_count,
                item_limit,
                ..
            }) => {
                assert_eq!(buffer_count, 15);
                assert_eq!(item_limit, 10);
            }
            Err(e) => panic!("Expected BufferExceedsLimit error, got: {:?}", e),
        }
    }
}
