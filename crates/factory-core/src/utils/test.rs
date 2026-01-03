//! Test-only helpers for compact factory and segment creation.
//!
//! These helpers prioritize brevity over flexibility. For production code,
//! use the builders in `utils::builders`.

use crate::logistics::{
    Belt, BeltId, BufferRef, BufferedInputConnection, BufferedOutputConnection,
    ConnectionBufferArrays, ConnectionBufferId, RouterArrays, Storage,
};
use crate::power::PowerNetworkId;
use crate::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use crate::world::graph::{GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode};
use crate::world::segment::{Segment, StorageId};
use factory_types::{Energy, ITEM_SIZE, ItemBatch, ItemType, Ticks};

/// Creates a dummy buffer reference for testing.
/// Uses a simple incrementing index; generation is always 0.
fn dummy_pool_ref(idx: u32) -> BufferRef {
    BufferRef::Pool(ConnectionBufferId::new(idx, 0))
}

// =============================================================================
// Factory Creation Shortcuts
// =============================================================================

/// Creates a source factory (no inputs, produces items).
pub fn source_factory(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
) -> FactoryId {
    arrays.add_factory(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: output_type,
            quantity,
        }],
        output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
        ticks_per_cycle: cycle_ticks,
    })
}

/// Creates a sink factory (consumes items, no outputs).
pub fn sink_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
) -> FactoryId {
    arrays.add_factory(FactoryCoreParams {
        input_requirements: vec![ItemBatch {
            item_type: input_type,
            quantity,
        }],
        input_connections: vec![BufferedInputConnection::new(10, Some(vec![input_type]))],
        output_products: vec![],
        output_connections: vec![],
        ticks_per_cycle: cycle_ticks,
    })
}

/// Creates a processing factory (1 input type -> 1 output type).
pub fn processor_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    input_qty: u32,
    output_type: ItemType,
    output_qty: u32,
    cycle_ticks: Ticks,
) -> FactoryId {
    arrays.add_factory(FactoryCoreParams {
        input_requirements: vec![ItemBatch {
            item_type: input_type,
            quantity: input_qty,
        }],
        input_connections: vec![BufferedInputConnection::new(10, Some(vec![input_type]))],
        output_products: vec![ItemBatch {
            item_type: output_type,
            quantity: output_qty,
        }],
        output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
        ticks_per_cycle: cycle_ticks,
    })
}

/// Creates a source factory with custom buffer capacity.
pub fn source_factory_with_buffer(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    buffer_capacity: u16,
) -> FactoryId {
    arrays.add_factory(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: output_type,
            quantity,
        }],
        output_connections: vec![BufferedOutputConnection::new(buffer_capacity, 1, None)],
        ticks_per_cycle: cycle_ticks,
    })
}

/// Creates a processing factory with custom buffer capacity.
#[allow(clippy::too_many_arguments)]
pub fn processor_factory_with_buffer(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    input_qty: u32,
    output_type: ItemType,
    output_qty: u32,
    cycle_ticks: Ticks,
    buffer_capacity: u16,
) -> FactoryId {
    arrays.add_factory(FactoryCoreParams {
        input_requirements: vec![ItemBatch {
            item_type: input_type,
            quantity: input_qty,
        }],
        input_connections: vec![BufferedInputConnection::new(buffer_capacity, None)],
        output_products: vec![ItemBatch {
            item_type: output_type,
            quantity: output_qty,
        }],
        output_connections: vec![BufferedOutputConnection::new(buffer_capacity, 1, None)],
        ticks_per_cycle: cycle_ticks,
    })
}

/// Creates a dual-input processing factory (2 input types -> 1 output type).
#[allow(clippy::too_many_arguments)]
pub fn dual_input_processor_factory(
    arrays: &mut FactoryArrays,
    input1_type: ItemType,
    input1_qty: u32,
    input2_type: ItemType,
    input2_qty: u32,
    output_type: ItemType,
    output_qty: u32,
    cycle_ticks: Ticks,
) -> FactoryId {
    arrays.add_factory(FactoryCoreParams {
        input_requirements: vec![
            ItemBatch {
                item_type: input1_type,
                quantity: input1_qty,
            },
            ItemBatch {
                item_type: input2_type,
                quantity: input2_qty,
            },
        ],
        input_connections: vec![
            BufferedInputConnection::new(10, None),
            BufferedInputConnection::new(10, None),
        ],
        output_products: vec![ItemBatch {
            item_type: output_type,
            quantity: output_qty,
        }],
        output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
        ticks_per_cycle: cycle_ticks,
    })
}

/// Creates a powered source factory.
pub fn powered_source_factory(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
    )
}

/// Creates a powered processing factory.
#[allow(clippy::too_many_arguments)]
pub fn powered_processor_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    input_qty: u32,
    output_type: ItemType,
    output_qty: u32,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity: input_qty,
            }],
            input_connections: vec![BufferedInputConnection::new(10, Some(vec![input_type]))],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_qty,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
    )
}

/// Creates a powered sink factory (consumes items, no outputs).
pub fn powered_sink_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity,
            }],
            input_connections: vec![BufferedInputConnection::new(10, Some(vec![input_type]))],
            output_products: vec![],
            output_connections: vec![],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
    )
}

/// Creates a powered dual-input processing factory (2 input types -> 1 output type).
#[allow(clippy::too_many_arguments)]
pub fn powered_dual_input_processor_factory(
    arrays: &mut FactoryArrays,
    input1_type: ItemType,
    input1_qty: u32,
    input2_type: ItemType,
    input2_qty: u32,
    output_type: ItemType,
    output_qty: u32,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![
                ItemBatch {
                    item_type: input1_type,
                    quantity: input1_qty,
                },
                ItemBatch {
                    item_type: input2_type,
                    quantity: input2_qty,
                },
            ],
            input_connections: vec![
                BufferedInputConnection::new(10, None),
                BufferedInputConnection::new(10, None),
            ],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_qty,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
    )
}

// =============================================================================
// Edge/Belt Shortcuts
// =============================================================================

/// Creates a graph edge connecting a factory output to a storage input.
pub fn edge_factory_to_storage(
    belt_id: BeltId,
    factory_idx: usize,
    storage_idx: usize,
) -> GraphEdge {
    let storage_id = StorageId::new(storage_idx as u32, 0);
    GraphEdge::new(
        belt_id,
        GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(factory_idx as u32, 0)),
            GraphConnectionKind::Output,
            0,
        ),
        GraphConnectionHandle::new(
            GraphNode::Storage(storage_id),
            GraphConnectionKind::Input,
            0,
        ),
        dummy_pool_ref(0),              // Factory output buffer
        BufferRef::Storage(storage_id), // Storage is its own sink
    )
}

/// Creates a graph edge connecting a storage output to a factory input.
pub fn edge_storage_to_factory(
    belt_id: BeltId,
    storage_idx: usize,
    factory_idx: usize,
    input_idx: usize,
) -> GraphEdge {
    let storage_id = StorageId::new(storage_idx as u32, 0);
    GraphEdge::new(
        belt_id,
        GraphConnectionHandle::new(
            GraphNode::Storage(storage_id),
            GraphConnectionKind::Output,
            0,
        ),
        GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(factory_idx as u32, 0)),
            GraphConnectionKind::Input,
            input_idx,
        ),
        BufferRef::Storage(storage_id), // Storage is its own source
        dummy_pool_ref(0),              // Factory input buffer
    )
}

/// Creates a graph edge connecting two factories.
pub fn edge_factory_to_factory(
    belt_id: BeltId,
    from_factory: usize,
    from_output: usize,
    to_factory: usize,
    to_input: usize,
) -> GraphEdge {
    GraphEdge::new(
        belt_id,
        GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(from_factory as u32, 0)),
            GraphConnectionKind::Output,
            from_output,
        ),
        GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(to_factory as u32, 0)),
            GraphConnectionKind::Input,
            to_input,
        ),
        dummy_pool_ref(0), // Factory output buffer
        dummy_pool_ref(1), // Factory input buffer
    )
}

/// Creates a standard belt (ITEM_SIZE length and speed).
pub fn standard_belt() -> Belt {
    Belt::new(ITEM_SIZE, ITEM_SIZE)
}

/// Creates a fast belt (1000 length, 128 speed) for throughput tests.
pub fn fast_belt() -> Belt {
    Belt::new(1000, 128)
}

// =============================================================================
// Segment Shortcuts
// =============================================================================

/// Creates an empty segment (no belts, factories, storages, or edges).
pub fn empty_segment() -> Segment {
    Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    )
}

/// Creates a segment with just factories (no belts or edges).
/// Allocates pool buffers to match the factory connections.
pub fn factories_only_segment(mut factory_arrays: FactoryArrays) -> Segment {
    let mut pool = ConnectionBufferArrays::new();

    // For each factory, allocate pool buffers matching its old connections
    for idx in 0..factory_arrays.len() {
        let fid = FactoryId::new(idx as u32, 0);

        // Allocate output buffers
        let output_conns = factory_arrays.output_connections(fid);
        let output_buffer_ids: Vec<_> = output_conns
            .iter()
            .map(|conn| {
                pool.allocate_output(
                    conn.item_limit(),
                    conn.output_stack_size(),
                    conn.item_filter().map(|f| f.to_vec()),
                )
            })
            .collect();
        factory_arrays.set_output_buffer_ids(fid, output_buffer_ids);

        // Allocate input buffers
        let input_conns = factory_arrays.input_connections(fid);
        let input_buffer_ids: Vec<_> = input_conns
            .iter()
            .map(|conn| {
                pool.allocate_input(conn.item_limit(), conn.item_filter().map(|f| f.to_vec()))
            })
            .collect();
        factory_arrays.set_input_buffer_ids(fid, input_buffer_ids);
    }

    Segment::new(
        vec![],
        factory_arrays,
        RouterArrays::new(),
        vec![],
        pool,
        vec![],
    )
}

/// Creates a simple source->storage segment.
/// Source factory produces `output_type` with quantity 1 every `cycle_ticks`.
pub fn source_to_storage_segment(
    output_type: ItemType,
    cycle_ticks: Ticks,
    storage_capacity: u32,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();
    source_factory(&mut factory_arrays, output_type, 1, cycle_ticks);

    let belt = standard_belt();
    let storage = Storage::new(storage_capacity, u16::MAX);
    let graph_edge = edge_factory_to_storage(BeltId::new(0, 0), 0, 0);

    Segment::new(
        vec![belt],
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        vec![graph_edge],
    )
}

/// Creates a simple storage->sink segment.
/// Sink factory consumes `input_type` with quantity 1 every `cycle_ticks`.
pub fn storage_to_sink_segment(
    input_type: ItemType,
    cycle_ticks: Ticks,
    storage_capacity: u32,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();
    sink_factory(&mut factory_arrays, input_type, 1, cycle_ticks);

    let belt = standard_belt();
    let storage = Storage::new(storage_capacity, u16::MAX);
    let graph_edge = edge_storage_to_factory(BeltId::new(0, 0), 0, 0, 0);

    Segment::new(
        vec![belt],
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        vec![graph_edge],
    )
}

/// Creates a source->processor->storage chain.
pub fn chain_segment(raw_type: ItemType, product_type: ItemType, cycle_ticks: Ticks) -> Segment {
    let mut factory_arrays = FactoryArrays::new();
    source_factory(&mut factory_arrays, raw_type, 1, cycle_ticks);
    processor_factory(
        &mut factory_arrays,
        raw_type,
        1,
        product_type,
        1,
        cycle_ticks,
    );

    let belts = vec![standard_belt(), standard_belt()];
    let storage = Storage::new(100, u16::MAX);

    let graph_edges = vec![
        edge_factory_to_factory(BeltId::new(0, 0), 0, 0, 1, 0),
        edge_factory_to_storage(BeltId::new(1, 0), 1, 0),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        graph_edges,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_factory_creates_factory() {
        let mut arrays = FactoryArrays::new();
        let id = source_factory(&mut arrays, 1, 2, 5);
        assert_eq!(id, FactoryId::new(0, 0));
        assert_eq!(arrays.len(), 1);
    }

    #[test]
    fn processor_factory_creates_factory() {
        let mut arrays = FactoryArrays::new();
        let id = processor_factory(&mut arrays, 1, 2, 2, 1, 10);
        assert_eq!(id, FactoryId::new(0, 0));
        assert_eq!(arrays.len(), 1);
    }

    #[test]
    fn empty_segment_is_empty() {
        let segment = empty_segment();
        assert_eq!(segment.factory_count(), 0);
        assert_eq!(segment.belts().len(), 0);
        assert_eq!(segment.storages().len(), 0);
    }

    #[test]
    fn source_to_storage_segment_builds() {
        let segment = source_to_storage_segment(1, 5, 100);
        assert_eq!(segment.factory_count(), 1);
        assert_eq!(segment.belts().len(), 1);
        assert_eq!(segment.storages().len(), 1);
    }

    #[test]
    fn chain_segment_builds() {
        let segment = chain_segment(1, 2, 5);
        assert_eq!(segment.factory_count(), 2);
        assert_eq!(segment.belts().len(), 2);
        assert_eq!(segment.storages().len(), 1);
    }
}
