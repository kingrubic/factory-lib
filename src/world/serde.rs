//! Serialization and deserialization support for segment graphs.
//!
//! This module provides YAML-based serialization of factory segments, allowing
//! factory configurations to be saved to files and loaded back.

use crate::logistics::{
    Belt, BufferedInputConnection, BufferedOutputConnection, BufferedSplitter, Storage, StorageMode,
};
use crate::power::PowerNetworkId;
use crate::production::{Factory, FactoryCoreParams, FactoryPowerParams};
use crate::types::{Energy, ItemBatch};

use super::segment::{
    BeltId, ConnectionHandle, ConnectionKind, Edge, FactoryId, NodeId, Segment, SegmentSinks,
    SplitterId, StorageId,
};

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
}

impl From<&BufferedInputConnection> for BufferedInputConnectionSchema {
    fn from(conn: &BufferedInputConnection) -> Self {
        use crate::logistics::buffered_connection::Connection;
        Self {
            item_limit: conn.item_limit(),
            item_filter: conn.item_filter().map(|f| f.to_vec()),
        }
    }
}

impl From<BufferedInputConnectionSchema> for BufferedInputConnection {
    fn from(schema: BufferedInputConnectionSchema) -> Self {
        BufferedInputConnection::new(schema.item_limit, schema.item_filter)
    }
}

/// Serializable representation of a buffered output connection.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BufferedOutputConnectionSchema {
    pub item_limit: u16,
    pub output_stack_size: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_filter: Option<Vec<u16>>,
}

impl From<&BufferedOutputConnection> for BufferedOutputConnectionSchema {
    fn from(conn: &BufferedOutputConnection) -> Self {
        use crate::logistics::buffered_connection::Connection;
        Self {
            item_limit: conn.item_limit(),
            output_stack_size: conn.output_stack_size(),
            item_filter: conn.item_filter().map(|f| f.to_vec()),
        }
    }
}

impl From<BufferedOutputConnectionSchema> for BufferedOutputConnection {
    fn from(schema: BufferedOutputConnectionSchema) -> Self {
        BufferedOutputConnection::new(
            schema.item_limit,
            schema.output_stack_size,
            schema.item_filter,
        )
    }
}

/// Serializable representation of factory power settings.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FactoryPowerSchema {
    pub energy_per_tick: Energy,
    pub energy_buffer_capacity: Energy,
    pub network_id: usize,
}

/// Serializable representation of a factory.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FactorySchema {
    pub name: String,
    pub input_requirements: Vec<ItemBatchSchema>,
    pub input_connections: Vec<BufferedInputConnectionSchema>,
    pub output_products: Vec<ItemBatchSchema>,
    pub output_connections: Vec<BufferedOutputConnectionSchema>,
    pub ticks_per_cycle: u16,
    /// Power settings for this factory. If None, the factory has no power requirements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub power: Option<FactoryPowerSchema>,
}

impl FactorySchema {
    /// Creates a FactorySchema from a Factory with a given name.
    pub fn from_factory(factory: &Factory, name: String) -> Self {
        let power = factory.network_id().map(|network_id| FactoryPowerSchema {
            energy_per_tick: factory.energy_per_tick(),
            energy_buffer_capacity: factory.energy_buffer_capacity(),
            network_id: network_id.0,
        });

        Self {
            name,
            input_requirements: factory
                .input_requirements()
                .iter()
                .map(ItemBatchSchema::from)
                .collect(),
            input_connections: factory
                .input_connections()
                .iter()
                .map(BufferedInputConnectionSchema::from)
                .collect(),
            output_products: factory
                .output_products()
                .iter()
                .map(ItemBatchSchema::from)
                .collect(),
            output_connections: factory
                .output_connections()
                .iter()
                .map(BufferedOutputConnectionSchema::from)
                .collect(),
            ticks_per_cycle: factory.ticks_per_cycle(),
            power,
        }
    }

    /// Converts this schema into a Factory.
    pub fn to_factory(&self) -> Factory {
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

        match &self.power {
            Some(power) => Factory::with_power(
                core,
                FactoryPowerParams {
                    energy_per_tick: power.energy_per_tick,
                    energy_buffer_capacity: power.energy_buffer_capacity,
                    network_id: PowerNetworkId(power.network_id),
                },
            ),
            None => Factory::new(core),
        }
    }
}

/// Serializable representation of a belt.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BeltSchema {
    pub name: String,
    pub length: u32,
    pub speed: u32,
}

impl BeltSchema {
    pub fn from_belt(belt: &Belt, name: String) -> Self {
        Self {
            name,
            length: belt.length(),
            speed: belt.speed(),
        }
    }

    pub fn to_belt(&self) -> Belt {
        Belt::new(self.length, self.speed)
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
    pub fn from_storage(storage: &Storage, name: String) -> Self {
        Self {
            name,
            capacity: storage.capacity(),
            default_stack_limit: storage.default_stack_limit(),
            mode: storage.mode().into(),
            item_stack_limits: storage.item_stack_limits().clone(),
        }
    }

    pub fn to_storage(&self) -> Storage {
        let mut storage = Storage::new(self.capacity, self.default_stack_limit);
        storage.set_mode(self.mode.into());
        for (&item_type, &limit) in &self.item_stack_limits {
            storage.set_item_stack_limit(item_type, limit);
        }
        storage
    }
}

/// Serializable representation of a buffered splitter.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BufferedSplitterSchema {
    pub name: String,
    pub priority_inputs: Vec<BufferedInputConnectionSchema>,
    pub rr_inputs: Vec<BufferedInputConnectionSchema>,
    pub priority_outputs: Vec<BufferedOutputConnectionSchema>,
    pub rr_outputs: Vec<BufferedOutputConnectionSchema>,
}

impl BufferedSplitterSchema {
    pub fn from_splitter(splitter: &BufferedSplitter, name: String) -> Self {
        Self {
            name,
            priority_inputs: splitter
                .priority_inputs()
                .iter()
                .map(BufferedInputConnectionSchema::from)
                .collect(),
            rr_inputs: splitter
                .rr_inputs()
                .iter()
                .map(BufferedInputConnectionSchema::from)
                .collect(),
            priority_outputs: splitter
                .priority_outputs()
                .iter()
                .map(BufferedOutputConnectionSchema::from)
                .collect(),
            rr_outputs: splitter
                .rr_outputs()
                .iter()
                .map(BufferedOutputConnectionSchema::from)
                .collect(),
        }
    }

    pub fn to_splitter(&self) -> BufferedSplitter {
        BufferedSplitter::new(
            self.priority_inputs
                .iter()
                .cloned()
                .map(BufferedInputConnection::from)
                .collect(),
            self.rr_inputs
                .iter()
                .cloned()
                .map(BufferedInputConnection::from)
                .collect(),
            self.priority_outputs
                .iter()
                .cloned()
                .map(BufferedOutputConnection::from)
                .collect(),
            self.rr_outputs
                .iter()
                .cloned()
                .map(BufferedOutputConnection::from)
                .collect(),
        )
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

impl From<ConnectionKind> for ConnectionKindSchema {
    fn from(kind: ConnectionKind) -> Self {
        match kind {
            ConnectionKind::Input => ConnectionKindSchema::Input,
            ConnectionKind::Output => ConnectionKindSchema::Output,
        }
    }
}

impl From<ConnectionKindSchema> for ConnectionKind {
    fn from(schema: ConnectionKindSchema) -> Self {
        match schema {
            ConnectionKindSchema::Input => ConnectionKind::Input,
            ConnectionKindSchema::Output => ConnectionKind::Output,
        }
    }
}

/// Serializable representation of an edge (belt connection).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EdgeSchema {
    pub belt: String,
    pub from: ConnectionHandleSchema,
    pub to: ConnectionHandleSchema,
}

/// The main segment schema containing all components and their connections.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentSchema {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub belts: Vec<BeltSchema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factories: Vec<FactorySchema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub splitters: Vec<BufferedSplitterSchema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub storages: Vec<StorageSchema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<EdgeSchema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sinks: Vec<String>,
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
    /// Node names are generated as `factory_0`, `splitter_0`, `storage_0`, etc.
    /// Belt names are generated as `belt_0`, `belt_1`, etc.
    pub fn from_segment(segment: &Segment) -> Self {
        let mut belt_names: Vec<String> = Vec::new();
        let mut factory_names: Vec<String> = Vec::new();
        let mut splitter_names: Vec<String> = Vec::new();
        let mut storage_names: Vec<String> = Vec::new();

        // Create belt schemas
        let belts: Vec<BeltSchema> = segment
            .belts()
            .iter()
            .enumerate()
            .map(|(i, belt)| {
                let name = format!("belt_{}", i);
                belt_names.push(name.clone());
                BeltSchema::from_belt(belt, name)
            })
            .collect();

        // Create factory schemas
        let factories: Vec<FactorySchema> = segment
            .factories()
            .iter()
            .enumerate()
            .map(|(i, factory)| {
                let name = format!("factory_{}", i);
                factory_names.push(name.clone());
                FactorySchema::from_factory(factory, name)
            })
            .collect();

        // Create splitter schemas
        let splitters: Vec<BufferedSplitterSchema> = segment
            .splitters()
            .iter()
            .enumerate()
            .map(|(i, splitter)| {
                let name = format!("splitter_{}", i);
                splitter_names.push(name.clone());
                BufferedSplitterSchema::from_splitter(splitter, name)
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
                NodeId::Factory(FactoryId(i)) => factory_names.get(*i).cloned().unwrap_or_default(),
                NodeId::Splitter(SplitterId(i)) => {
                    splitter_names.get(*i).cloned().unwrap_or_default()
                }
                NodeId::Storage(StorageId(i)) => storage_names.get(*i).cloned().unwrap_or_default(),
            }
        };

        // Create edge schemas
        let edges: Vec<EdgeSchema> = segment
            .edges()
            .iter()
            .map(|edge| EdgeSchema {
                belt: belt_names.get(edge.belt.0).cloned().unwrap_or_default(),
                from: ConnectionHandleSchema {
                    node: node_to_name(&edge.from.node),
                    kind: edge.from.kind.into(),
                    index: edge.from.index,
                },
                to: ConnectionHandleSchema {
                    node: node_to_name(&edge.to.node),
                    kind: edge.to.kind.into(),
                    index: edge.to.index,
                },
            })
            .collect();

        // Create sink list
        let sinks: Vec<String> = segment.sink_nodes().iter().map(node_to_name).collect();

        Self {
            belts,
            factories,
            splitters,
            storages,
            edges,
            sinks,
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

        let splitter_indices: HashMap<&str, usize> = self
            .splitters
            .iter()
            .enumerate()
            .map(|(i, s)| (s.name.as_str(), i))
            .collect();

        let storage_indices: HashMap<&str, usize> = self
            .storages
            .iter()
            .enumerate()
            .map(|(i, s)| (s.name.as_str(), i))
            .collect();

        // Helper to resolve node name to NodeId
        let resolve_node = |name: &str| -> Result<NodeId, SegmentSerdeError> {
            if let Some(&i) = factory_indices.get(name) {
                return Ok(NodeId::Factory(FactoryId(i)));
            }
            if let Some(&i) = splitter_indices.get(name) {
                return Ok(NodeId::Splitter(SplitterId(i)));
            }
            if let Some(&i) = storage_indices.get(name) {
                return Ok(NodeId::Storage(StorageId(i)));
            }
            Err(SegmentSerdeError::NodeNotFound(name.to_string()))
        };

        // Build components
        let belts: Vec<Belt> = self.belts.iter().map(|b| b.to_belt()).collect();
        let factories: Vec<Factory> = self.factories.iter().map(|f| f.to_factory()).collect();
        let splitters: Vec<BufferedSplitter> =
            self.splitters.iter().map(|s| s.to_splitter()).collect();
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
                    } else if let Some(&i) = splitter_indices.get(handle.node.as_str()) {
                        let schema = &self.splitters[i];
                        // Splitter inputs: priority_inputs + rr_inputs
                        // Splitter outputs: priority_outputs + rr_outputs
                        (
                            schema.priority_inputs.len() + schema.rr_inputs.len(),
                            schema.priority_outputs.len() + schema.rr_outputs.len(),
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

        // Build edges with validation
        let mut edges = Vec::new();
        for edge_schema in &self.edges {
            let belt_idx = belt_indices
                .get(edge_schema.belt.as_str())
                .ok_or_else(|| SegmentSerdeError::BeltNotFound(edge_schema.belt.clone()))?;

            // Validate connection indices before resolving nodes
            validate_connection(&edge_schema.from)?;
            validate_connection(&edge_schema.to)?;

            let from_node = resolve_node(&edge_schema.from.node)?;
            let to_node = resolve_node(&edge_schema.to.node)?;

            edges.push(Edge {
                belt: BeltId(*belt_idx),
                from: ConnectionHandle {
                    node: from_node,
                    kind: edge_schema.from.kind.into(),
                    index: edge_schema.from.index,
                },
                to: ConnectionHandle {
                    node: to_node,
                    kind: edge_schema.to.kind.into(),
                    index: edge_schema.to.index,
                },
            });
        }

        // Build sinks
        let mut sink_nodes = Vec::new();
        for sink_name in &self.sinks {
            sink_nodes.push(resolve_node(sink_name)?);
        }

        Ok(Segment::new(
            belts,
            factories,
            splitters,
            storages,
            edges,
            SegmentSinks { sinks: sink_nodes },
        ))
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
    use crate::types::ITEM_WIDTH;

    fn create_simple_segment() -> Segment {
        // A simple segment: storage -> factory -> storage
        let input_storage = Storage::new(100, 64);
        let output_storage = Storage::new(100, 64);

        let factory = Factory::new(FactoryCoreParams {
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
            Belt::new(ITEM_WIDTH * 4, ITEM_WIDTH), // input belt
            Belt::new(ITEM_WIDTH * 4, ITEM_WIDTH), // output belt
        ];

        let edges = vec![
            Edge {
                belt: BeltId(0),
                from: ConnectionHandle {
                    node: NodeId::Storage(StorageId(0)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            },
            Edge {
                belt: BeltId(1),
                from: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Storage(StorageId(1)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            },
        ];

        Segment::new(
            belts,
            vec![factory],
            vec![],
            vec![input_storage, output_storage],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Storage(StorageId(1))],
            },
        )
    }

    #[test]
    fn test_segment_serialization_roundtrip() {
        let segment = create_simple_segment();

        // Serialize to YAML
        let yaml = segment.to_yaml().expect("should serialize");
        println!("Serialized YAML:\n{}", yaml);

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
        let factory = Factory::with_power(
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
                energy_buffer_capacity: 1000,
                network_id: PowerNetworkId(42),
            },
        );

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        // Serialize to YAML
        let yaml = segment.to_yaml().expect("should serialize");
        println!("Factory with power YAML:\n{}", yaml);

        // Deserialize back
        let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

        // Check that power settings are preserved
        let original_factory = &segment.factories()[0];
        let deserialized_factory = &deserialized.factories()[0];

        assert_eq!(
            original_factory.energy_per_tick(),
            deserialized_factory.energy_per_tick(),
            "energy_per_tick should be preserved"
        );
        assert_eq!(
            original_factory.energy_buffer_capacity(),
            deserialized_factory.energy_buffer_capacity(),
            "energy_buffer_capacity should be preserved"
        );
        assert_eq!(
            original_factory.network_id(),
            deserialized_factory.network_id(),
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
        let factory = Factory::new(FactoryCoreParams {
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

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        // Serialize to YAML
        let yaml = segment.to_yaml().expect("should serialize");
        println!("Factory without power YAML:\n{}", yaml);

        // Verify power field is not in the YAML (skip_serializing_if = "Option::is_none")
        assert!(
            !yaml.contains("power:"),
            "power field should not be present for non-powered factory"
        );

        // Deserialize back
        let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

        // Check that the factory has no power settings
        let deserialized_factory = &deserialized.factories()[0];
        assert_eq!(
            deserialized_factory.energy_per_tick(),
            0,
            "energy_per_tick should be 0 for non-powered factory"
        );
        assert_eq!(
            deserialized_factory.network_id(),
            None,
            "network_id should be None for non-powered factory"
        );
    }

    #[test]
    fn test_complex_factory_layout() {
        // storage -> splitter manifold into 4 factories -> merger manifold into storage
        // This is the layout requested in the test specification

        // Input storage that supplies raw materials
        let input_storage = Storage::new(1000, 64);

        // Output storage that collects products
        let output_storage = Storage::new(1000, 64);

        // Input splitter: 1 input, 4 round-robin outputs to feed 4 factories
        let input_splitter = BufferedSplitter::new(
            vec![],                                       // no priority inputs
            vec![BufferedInputConnection::new(20, None)], // 1 rr input from storage
            vec![],                                       // no priority outputs
            vec![
                // 4 rr outputs to factories
                BufferedOutputConnection::new(10, 1, None),
                BufferedOutputConnection::new(10, 1, None),
                BufferedOutputConnection::new(10, 1, None),
                BufferedOutputConnection::new(10, 1, None),
            ],
        );

        // Output merger: 4 round-robin inputs from factories, 1 output to storage
        let output_merger = BufferedSplitter::new(
            vec![], // no priority inputs
            vec![
                // 4 rr inputs from factories
                BufferedInputConnection::new(10, None),
                BufferedInputConnection::new(10, None),
                BufferedInputConnection::new(10, None),
                BufferedInputConnection::new(10, None),
            ],
            vec![],                                           // no priority outputs
            vec![BufferedOutputConnection::new(20, 1, None)], // 1 rr output to storage
        );

        // 4 factories that process items
        let factories: Vec<Factory> = (0..4)
            .map(|_| {
                Factory::new(FactoryCoreParams {
                    input_requirements: vec![ItemBatch {
                        item_type: 1,
                        quantity: 1,
                    }],
                    input_connections: vec![BufferedInputConnection::new(10, None)],
                    output_products: vec![ItemBatch {
                        item_type: 2,
                        quantity: 1,
                    }],
                    output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                    ticks_per_cycle: 10,
                })
            })
            .collect();

        // Belts:
        // - 1 belt from input storage to input splitter
        // - 4 belts from input splitter to 4 factories
        // - 4 belts from 4 factories to output merger
        // - 1 belt from output merger to output storage
        // Total: 10 belts
        let belts: Vec<Belt> = (0..10)
            .map(|_| Belt::new(ITEM_WIDTH * 4, ITEM_WIDTH))
            .collect();

        let edges = vec![
            // Storage to input splitter
            Edge {
                belt: BeltId(0),
                from: ConnectionHandle {
                    node: NodeId::Storage(StorageId(0)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(0)),
                    kind: ConnectionKind::Input,
                    index: 0, // rr_input[0]
                },
            },
            // Input splitter to factories (outputs 0-3 are rr outputs)
            Edge {
                belt: BeltId(1),
                from: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(0)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            },
            Edge {
                belt: BeltId(2),
                from: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(0)),
                    kind: ConnectionKind::Output,
                    index: 1,
                },
                to: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            },
            Edge {
                belt: BeltId(3),
                from: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(0)),
                    kind: ConnectionKind::Output,
                    index: 2,
                },
                to: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(2)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            },
            Edge {
                belt: BeltId(4),
                from: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(0)),
                    kind: ConnectionKind::Output,
                    index: 3,
                },
                to: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(3)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            },
            // Factories to output merger
            Edge {
                belt: BeltId(5),
                from: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(1)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            },
            Edge {
                belt: BeltId(6),
                from: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(1)),
                    kind: ConnectionKind::Input,
                    index: 1,
                },
            },
            Edge {
                belt: BeltId(7),
                from: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(2)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(1)),
                    kind: ConnectionKind::Input,
                    index: 2,
                },
            },
            Edge {
                belt: BeltId(8),
                from: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(3)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(1)),
                    kind: ConnectionKind::Input,
                    index: 3,
                },
            },
            // Output merger to output storage
            Edge {
                belt: BeltId(9),
                from: ConnectionHandle {
                    node: NodeId::Splitter(SplitterId(1)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Storage(StorageId(1)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            },
        ];

        let segment = Segment::new(
            belts,
            factories,
            vec![input_splitter, output_merger],
            vec![input_storage, output_storage],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Storage(StorageId(1))],
            },
        );

        // Serialize to YAML
        let yaml = segment.to_yaml().expect("should serialize");
        println!("Complex factory layout YAML:\n{}", yaml);

        // Deserialize back
        let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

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
    fn test_invalid_splitter_input_connection_index() {
        let yaml = r#"
splitters:
- name: splitter_0
  priority_inputs: []
  rr_inputs:
  - item_limit: 10
  - item_limit: 10
  priority_outputs: []
  rr_outputs:
  - item_limit: 10
    output_stack_size: 1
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
    node: splitter_0
    kind: input
    index: 10  # Invalid: splitter only has 2 rr_inputs (indices 0-1)
sinks:
- splitter_0
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject invalid splitter input index"),
            Err(SegmentSerdeError::InvalidConnectionIndex {
                node,
                kind,
                index,
                max,
            }) => {
                assert_eq!(node, "splitter_0");
                assert_eq!(kind, "input");
                assert_eq!(index, 10);
                assert_eq!(max, 2); // 0 priority + 2 rr = 2 total
            }
            Err(e) => panic!("Expected InvalidConnectionIndex error, got: {:?}", e),
        }
    }

    #[test]
    fn test_invalid_splitter_output_connection_index() {
        let yaml = r#"
splitters:
- name: splitter_0
  priority_inputs: []
  rr_inputs:
  - item_limit: 10
  priority_outputs:
  - item_limit: 10
    output_stack_size: 1
  rr_outputs:
  - item_limit: 10
    output_stack_size: 1
  - item_limit: 10
    output_stack_size: 1
factories:
- name: factory_0
  input_requirements: []
  input_connections:
  - item_limit: 10
  output_products: []
  output_connections: []
  ticks_per_cycle: 5
belts:
- name: belt_0
  length: 512
  speed: 128
edges:
- belt: belt_0
  from:
    node: splitter_0
    kind: output
    index: 5  # Invalid: splitter has 1 priority + 2 rr = 3 outputs (indices 0-2)
  to:
    node: factory_0
    kind: input
    index: 0
sinks:
- factory_0
"#;

        match Segment::from_yaml(yaml) {
            Ok(_) => panic!("Should reject invalid splitter output index"),
            Err(SegmentSerdeError::InvalidConnectionIndex {
                node,
                kind,
                index,
                max,
            }) => {
                assert_eq!(node, "splitter_0");
                assert_eq!(kind, "output");
                assert_eq!(index, 5);
                assert_eq!(max, 3); // 1 priority + 2 rr = 3 total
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
}
