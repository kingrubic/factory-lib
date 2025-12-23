use crate::logistics::belt::{BeltInputEndpoint, BeltOutputEndpoint};
use crate::logistics::{Belt, BeltEndpoints, BufferedSplitter, Storage};
use crate::production::Factory;
use crate::types::Runnable;
use std::collections::{HashMap, HashSet};

/// Identifiers used by a segment to address its internal components.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BeltId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FactoryId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StorageId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SplitterId(pub usize);

/// Nodes that can participate in a segment execution graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeId {
    Factory(FactoryId),
    Splitter(SplitterId),
    Storage(StorageId),
}

/// Index into the NodeArrays vec for each node type.
const NODE_TYPE_FACTORY: usize = 0;
const NODE_TYPE_SPLITTER: usize = 1;
const NODE_TYPE_STORAGE: usize = 2;

impl NodeId {
    fn type_index(&self) -> usize {
        match self {
            NodeId::Factory(_) => NODE_TYPE_FACTORY,
            NodeId::Splitter(_) => NODE_TYPE_SPLITTER,
            NodeId::Storage(_) => NODE_TYPE_STORAGE,
        }
    }

    fn inner_index(&self) -> usize {
        match self {
            NodeId::Factory(id) => id.0,
            NodeId::Splitter(id) => id.0,
            NodeId::Storage(id) => id.0,
        }
    }
}

/// Heterogeneous node storage that allows safe mutable access to two different node types.
enum NodeArray {
    Factories(Vec<Factory>),
    Splitters(Vec<BufferedSplitter>),
    Storages(Vec<Storage>),
}

impl NodeArray {
    fn as_factories_mut(&mut self) -> Option<&mut [Factory]> {
        match self {
            NodeArray::Factories(v) => Some(v.as_mut_slice()),
            _ => None,
        }
    }

    fn as_splitters_mut(&mut self) -> Option<&mut [BufferedSplitter]> {
        match self {
            NodeArray::Splitters(v) => Some(v.as_mut_slice()),
            _ => None,
        }
    }

    #[cfg(test)]
    fn as_storages_mut(&mut self) -> Option<&mut [Storage]> {
        match self {
            NodeArray::Storages(v) => Some(v.as_mut_slice()),
            _ => None,
        }
    }
}

/// Points at a specific connection slot on a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnectionKind {
    Input,
    Output,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnectionHandle {
    pub node: NodeId,
    pub kind: ConnectionKind,
    pub index: usize,
}

/// An edge represents a belt connecting two node connections.
#[derive(Debug, Clone)]
pub struct Edge {
    pub belt: BeltId,
    pub from: ConnectionHandle,
    pub to: ConnectionHandle,
}

/// Tracks sinks (boundary nodes) that terminate this segment DAG.
#[derive(Debug, Default, Clone)]
pub struct SegmentSinks {
    pub sinks: Vec<NodeId>,
}

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    belts: Vec<Belt>,
    /// Node arrays ordered by type index: [Factories, Splitters, Storages]
    node_arrays: Vec<NodeArray>,
    edges: Vec<Edge>,
    incoming_edges_by_node: HashMap<NodeId, Vec<usize>>,
    sinks: SegmentSinks,
}

impl Segment {
    pub fn new(
        belts: Vec<Belt>,
        factories: Vec<Factory>,
        splitters: Vec<BufferedSplitter>,
        storages: Vec<Storage>,
        edges: Vec<Edge>,
        sinks: SegmentSinks,
    ) -> Self {
        let mut incoming_edges_by_node: HashMap<NodeId, Vec<usize>> = HashMap::new();
        for (idx, edge) in edges.iter().enumerate() {
            incoming_edges_by_node
                .entry(edge.to.node)
                .or_default()
                .push(idx);
        }

        // Order must match NODE_TYPE_* constants
        let node_arrays = vec![
            NodeArray::Factories(factories),
            NodeArray::Splitters(splitters),
            NodeArray::Storages(storages),
        ];

        Self {
            belts,
            node_arrays,
            edges,
            incoming_edges_by_node,
            sinks,
        }
    }

    fn factories_mut(&mut self) -> &mut [Factory] {
        self.node_arrays[NODE_TYPE_FACTORY]
            .as_factories_mut()
            .unwrap()
    }

    fn splitters_mut(&mut self) -> &mut [BufferedSplitter] {
        self.node_arrays[NODE_TYPE_SPLITTER]
            .as_splitters_mut()
            .unwrap()
    }

    #[cfg(test)]
    fn storages_mut(&mut self) -> &mut [Storage] {
        self.node_arrays[NODE_TYPE_STORAGE]
            .as_storages_mut()
            .unwrap()
    }

    /// Runs this segment for `ticks`, borrowing belt endpoints from connected nodes.
    ///
    /// This currently executes each belt with the endpoints wired via the segment graph,
    /// then advances factories that own buffered connections.
    pub fn run(&mut self, ticks: u32) {
        // TODO: consider a data-oriented layout (SoA) and batched phases for SIMD-friendly runs.
        let mut visited = HashSet::new();
        for sink in self.sinks.sinks.clone() {
            self.run_node(sink, ticks, &mut visited);
        }
    }

    fn run_node(&mut self, node: NodeId, ticks: u32, visited: &mut HashSet<NodeId>) {
        if visited.contains(&node) {
            return;
        }
        visited.insert(node);

        let edge_indices = self
            .incoming_edges_by_node
            .get(&node)
            .cloned()
            .unwrap_or_default();

        for edge_idx in edge_indices {
            let edge = self.edges[edge_idx].clone();
            self.run_node(edge.from.node, ticks, visited);
            let endpoints = endpoints_for_edge(&edge, &mut self.node_arrays);
            if let Some(belt) = self.belts.get_mut(edge.belt.0) {
                belt.run_with_endpoints(ticks, endpoints);
            }
        }

        match node {
            NodeId::Factory(factory_id) => {
                if let Some(factory) = self.factories_mut().get_mut(factory_id.0) {
                    factory.run(ticks);
                }
            }
            NodeId::Splitter(splitter_id) => {
                if let Some(splitter) = self.splitters_mut().get_mut(splitter_id.0) {
                    splitter.run(ticks);
                }
            }
            NodeId::Storage(_) => {}
        }
    }

    /// Returns the nodes designated as sinks for this segment.
    pub fn sink_nodes(&self) -> Vec<NodeId> {
        self.sinks.sinks.clone()
    }
}

/// Helper to build endpoints for a belt based on connected nodes inside this segment.
fn endpoints_for_edge<'a>(edge: &Edge, node_arrays: &'a mut [NodeArray]) -> BeltEndpoints<'a> {
    let from_type = edge.from.node.type_index();
    let to_type = edge.to.node.type_index();
    let from_idx = edge.from.node.inner_index();
    let to_idx = edge.to.node.inner_index();

    if from_type == to_type {
        // Same type: use borrow_two_mut on the inner slice
        let array = &mut node_arrays[from_type];
        return match array {
            NodeArray::Factories(factories) => {
                let (from_f, to_f) = borrow_two_mut(factories, from_idx, to_idx).unwrap();
                BeltEndpoints {
                    input: get_factory_output(from_f, &edge.from),
                    output: get_factory_input(to_f, &edge.to),
                }
            }
            NodeArray::Splitters(splitters) => {
                let (from_s, to_s) = borrow_two_mut(splitters, from_idx, to_idx).unwrap();
                BeltEndpoints {
                    input: get_splitter_output(from_s, &edge.from),
                    output: get_splitter_input(to_s, &edge.to),
                }
            }
            NodeArray::Storages(storages) => {
                let (from_s, to_s) = borrow_two_mut(storages, from_idx, to_idx).unwrap();
                BeltEndpoints {
                    input: get_storage_output(from_s, &edge.from),
                    output: get_storage_input(to_s, &edge.to),
                }
            }
        };
    }

    // Different types: split node_arrays to get independent mutable access
    let (first_type, second_type) = if from_type < to_type {
        (from_type, to_type)
    } else {
        (to_type, from_type)
    };

    let (left, right) = node_arrays.split_at_mut(first_type + 1);
    let first_array = &mut left[first_type];
    let second_array = &mut right[second_type - first_type - 1];

    let (from_array, to_array) = if from_type < to_type {
        (first_array, second_array)
    } else {
        (second_array, first_array)
    };

    let input = get_input_endpoint(from_array, from_idx, &edge.from);
    let output = get_output_endpoint(to_array, to_idx, &edge.to);

    BeltEndpoints { input, output }
}

fn get_input_endpoint<'a>(
    array: &'a mut NodeArray,
    idx: usize,
    handle: &ConnectionHandle,
) -> Option<BeltInputEndpoint<'a>> {
    match array {
        NodeArray::Factories(f) => f.get_mut(idx).and_then(|f| get_factory_output(f, handle)),
        NodeArray::Splitters(s) => s.get_mut(idx).and_then(|s| get_splitter_output(s, handle)),
        NodeArray::Storages(s) => s.get_mut(idx).and_then(|s| get_storage_output(s, handle)),
    }
}

fn get_output_endpoint<'a>(
    array: &'a mut NodeArray,
    idx: usize,
    handle: &ConnectionHandle,
) -> Option<BeltOutputEndpoint<'a>> {
    match array {
        NodeArray::Factories(f) => f.get_mut(idx).and_then(|f| get_factory_input(f, handle)),
        NodeArray::Splitters(s) => s.get_mut(idx).and_then(|s| get_splitter_input(s, handle)),
        NodeArray::Storages(s) => s.get_mut(idx).and_then(|s| get_storage_input(s, handle)),
    }
}

fn get_factory_output<'a>(
    factory: &'a mut Factory,
    handle: &ConnectionHandle,
) -> Option<BeltInputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Output {
        factory.output_connection_mut(handle.index).map(Into::into)
    } else {
        None
    }
}

fn get_factory_input<'a>(
    factory: &'a mut Factory,
    handle: &ConnectionHandle,
) -> Option<BeltOutputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Input {
        factory.input_connection_mut(handle.index).map(Into::into)
    } else {
        None
    }
}

fn get_splitter_output<'a>(
    splitter: &'a mut BufferedSplitter,
    handle: &ConnectionHandle,
) -> Option<BeltInputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Output {
        splitter_output_endpoint_by_index(splitter, handle.index)
    } else {
        None
    }
}

fn get_splitter_input<'a>(
    splitter: &'a mut BufferedSplitter,
    handle: &ConnectionHandle,
) -> Option<BeltOutputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Input {
        splitter_input_endpoint_by_index(splitter, handle.index)
    } else {
        None
    }
}

fn get_storage_output<'a>(
    storage: &'a mut Storage,
    handle: &ConnectionHandle,
) -> Option<BeltInputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Output {
        Some(storage.into())
    } else {
        None
    }
}

fn get_storage_input<'a>(
    storage: &'a mut Storage,
    handle: &ConnectionHandle,
) -> Option<BeltOutputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Input {
        Some(storage.into())
    } else {
        None
    }
}

fn splitter_output_endpoint_by_index<'a>(
    splitter: &'a mut BufferedSplitter,
    index: usize,
) -> Option<crate::logistics::belt::BeltInputEndpoint<'a>> {
    let priority_len = splitter.priority_output_len();
    if index < priority_len {
        return splitter.priority_output_mut(index).map(Into::into);
    }

    let rr_index = index - priority_len;
    if rr_index < splitter.rr_output_len() {
        return splitter.rr_output_mut(rr_index).map(Into::into);
    }

    None
}

fn splitter_input_endpoint_by_index<'a>(
    splitter: &'a mut BufferedSplitter,
    index: usize,
) -> Option<crate::logistics::belt::BeltOutputEndpoint<'a>> {
    let priority_len = splitter.priority_input_len();
    if index < priority_len {
        return splitter.priority_input_mut(index).map(Into::into);
    }

    let rr_index = index - priority_len;
    if rr_index < splitter.rr_input_len() {
        return splitter.rr_input_mut(rr_index).map(Into::into);
    }

    None
}

fn borrow_two_mut<T>(slice: &mut [T], a: usize, b: usize) -> Option<(&mut T, &mut T)> {
    if a == b || a >= slice.len() || b >= slice.len() {
        return None;
    }

    let (first_idx, second_idx) = if a < b { (a, b) } else { (b, a) };
    let (left, right) = slice.split_at_mut(first_idx + 1);
    let first = &mut left[first_idx];
    let second = &mut right[second_idx - first_idx - 1];

    if a < b {
        Some((first, second))
    } else {
        Some((second, first))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::buffered_connection::Connection;
    use crate::logistics::{BufferedInputConnection, BufferedOutputConnection};
    use crate::types::ITEM_WIDTH;
    use crate::types::ItemBatch;

    #[test]
    fn run_single_factory_produces_outputs() {
        let factory = Factory::new(
            vec![], // no inputs required
            vec![BufferedInputConnection::new(10, None)],
            vec![crate::types::ItemBatch {
                item_type: 2,
                quantity: 2,
            }],
            vec![BufferedOutputConnection::new(10, 1, None)],
            1,
        );

        let mut segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        segment.run(1);

        assert_eq!(
            segment.factories_mut()[0]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            2
        );
    }

    #[test]
    fn factory_to_belt_to_storage_sink_is_storage() {
        let belts = vec![Belt::new(ITEM_WIDTH, 1)];
        let mut factory = Factory::new(
            vec![crate::types::ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![BufferedInputConnection::new(10, None)],
            vec![crate::types::ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            vec![BufferedOutputConnection::new(10, 1, None)],
            1,
        );
        // Prefill input so one cycle can run.
        factory
            .input_connection_mut(0)
            .unwrap()
            .inc_item_count(1, 1);

        let storage = Storage::new(10, u16::MAX);

        let edges = vec![Edge {
            belt: BeltId(0),
            from: ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            to: ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        }];

        let segment = Segment::new(
            belts,
            vec![factory],
            vec![],
            vec![storage],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Storage(StorageId(0))],
            },
        );

        let sinks = segment.sink_nodes();
        assert_eq!(sinks, vec![NodeId::Storage(StorageId(0))]);

        // Run once to produce into factory output buffer, then advance the belt far enough
        // for the stack to reach the storage.
        let mut segment = segment;
        segment.run(1);
        segment.run(ITEM_WIDTH);

        assert_eq!(segment.storages_mut()[0].total_item_count(), 1);
        assert_eq!(
            segment.factories_mut()[0]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            0
        );
    }

    #[test]
    fn tree_factories_produce_after_multiple_ticks() {
        let mut factories = Vec::new();
        let mut belts = Vec::new();
        let mut edges = Vec::new();

        // Bottom layer: four factories that each consume two inputs to produce a unique output.
        for i in 0..4 {
            let input_a = 1 + i * 2;
            let input_b = 2 + i * 2;
            let output = 9 + i;
            factories.push(Factory::new(
                vec![
                    ItemBatch {
                        item_type: input_a as u16,
                        quantity: 1,
                    },
                    ItemBatch {
                        item_type: input_b as u16,
                        quantity: 1,
                    },
                ],
                vec![
                    BufferedInputConnection::new(10, None),
                    BufferedInputConnection::new(10, None),
                ],
                vec![ItemBatch {
                    item_type: output as u16,
                    quantity: 1,
                }],
                vec![BufferedOutputConnection::new(10, 1, None)],
                1,
            ));
        }

        // Mid layer: two factories combining bottom outputs.
        for i in 0..2 {
            let output = 13 + i;
            factories.push(Factory::new(
                vec![
                    ItemBatch {
                        item_type: (9 + i * 2) as u16,
                        quantity: 1,
                    },
                    ItemBatch {
                        item_type: (10 + i * 2) as u16,
                        quantity: 1,
                    },
                ],
                vec![
                    BufferedInputConnection::new(10, None),
                    BufferedInputConnection::new(10, None),
                ],
                vec![ItemBatch {
                    item_type: output as u16,
                    quantity: 1,
                }],
                vec![BufferedOutputConnection::new(10, 1, None)],
                1,
            ));
        }

        // Top layer: one factory combining mid outputs.
        factories.push(Factory::new(
            vec![
                ItemBatch {
                    item_type: 13,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: 14,
                    quantity: 1,
                },
            ],
            vec![
                BufferedInputConnection::new(10, None),
                BufferedInputConnection::new(10, None),
            ],
            vec![ItemBatch {
                item_type: 15,
                quantity: 1,
            }],
            vec![BufferedOutputConnection::new(10, 1, None)],
            1,
        ));

        // Prefill bottom layer inputs with one item each.
        for (i, factory) in factories.iter_mut().take(4).enumerate() {
            let base = 1 + i * 2;
            factory
                .input_connection_mut(0)
                .unwrap()
                .inc_item_count(base as u16, 1);
            factory
                .input_connection_mut(1)
                .unwrap()
                .inc_item_count((base + 1) as u16, 1);
        }

        // Belts from bottom outputs to mid inputs.
        for i in 0..4 {
            let belt_id = BeltId(belts.len());
            belts.push(Belt::new(ITEM_WIDTH, ITEM_WIDTH));
            let from_factory = FactoryId(i);
            let to_factory = FactoryId(4 + (i / 2));
            let to_input_index = i % 2;
            edges.push(Edge {
                belt: belt_id,
                from: ConnectionHandle {
                    node: NodeId::Factory(from_factory),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Factory(to_factory),
                    kind: ConnectionKind::Input,
                    index: to_input_index,
                },
            });
        }

        // Belts from mid outputs to top inputs.
        for i in 0..2 {
            let belt_id = BeltId(belts.len());
            belts.push(Belt::new(ITEM_WIDTH, ITEM_WIDTH));
            edges.push(Edge {
                belt: belt_id,
                from: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(4 + i)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(6)),
                    kind: ConnectionKind::Input,
                    index: i,
                },
            });
        }

        let mut segment = Segment::new(
            belts,
            factories,
            vec![],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(6))],
            },
        );

        for _ in 0..4 {
            segment.run(1);
        }

        assert_eq!(
            segment.factories_mut()[6]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            1
        );
    }
}
