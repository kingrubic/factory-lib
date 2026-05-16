//! Batch schedule building methods for Segment.
//!
//! Contains methods for building batch schedules, classifying components into layers,
//! and computing sort keys for execution ordering. These methods are called during
//! `recompute_execution_order()` when topology changes.

use crate::execution::{
    BatchGroup, BatchLayer, BatchLocation, BatchStep, BatchType, ExecutionStep, LayerStep,
    SccBlock, partition_into_batches,
};
use crate::world::graph::GraphNode;
use factory_types::{BeltId, FactoryId, PortId, RouterId, StationId, StationSlotId, StorageId};
use std::collections::{HashMap, HashSet};

use super::Segment;
use super::graph_algorithms::SccAnalysis;

impl Segment {
    /// Builds the batch schedule structure using pre-computed SCC analysis.
    ///
    /// Uses the topological layers from SccAnalysis to group components and
    /// partitions them into batches that can execute together.
    ///
    /// Returns `(batch_layers, scc_blocks, new_execution_order)`.
    /// The new_execution_order is derived from sorted layer steps and aligns
    /// wake_bitmap indices with batch contiguity for optimal batching.
    ///
    /// Note: `order_to_batch` must be built AFTER applying the new execution order.
    pub(in crate::world) fn build_batch_schedule_structure(
        &self,
        sccs: &[Vec<usize>],
        step_to_vertex: &HashMap<ExecutionStep, usize>,
        analysis: &SccAnalysis,
    ) -> (Vec<BatchLayer>, Vec<SccBlock>, Vec<ExecutionStep>) {
        if sccs.is_empty() {
            return (Vec::new(), Vec::new(), Vec::new());
        }

        // Use pre-computed mappings from single BFS traversal
        let vertex_to_scc = &analysis.vertex_to_scc;
        let scc_layers = &analysis.scc_layers;
        let num_layers = scc_layers.iter().copied().max().unwrap_or(0) + 1;

        // Group components by layer
        let mut layer_belts: Vec<Vec<BeltId>> = vec![vec![]; num_layers];
        let mut layer_routers: Vec<Vec<RouterId>> = vec![vec![]; num_layers];
        let mut layer_factories: Vec<Vec<FactoryId>> = vec![vec![]; num_layers];
        let mut layer_storages: Vec<Vec<StorageId>> = vec![vec![]; num_layers];
        let mut layer_station_slots: Vec<Vec<(StationId, StationSlotId)>> =
            vec![vec![]; num_layers];
        let mut layer_step_order: Vec<Vec<LayerStep>> = vec![vec![]; num_layers];

        // Track which SCCs have been added as blocks
        let mut scc_to_block: HashMap<usize, usize> = HashMap::new();
        let mut scc_blocks: Vec<SccBlock> = Vec::new();
        // Temporary storage for SCC component IDs (for batching later)
        let mut scc_belts: Vec<Vec<BeltId>> = Vec::new();
        let mut scc_routers: Vec<Vec<RouterId>> = Vec::new();
        let mut scc_factories: Vec<Vec<FactoryId>> = Vec::new();
        let mut scc_step_order: Vec<Vec<ExecutionStep>> = Vec::new();

        for step in &self.execution_order {
            let Some(&vertex) = step_to_vertex.get(step) else {
                continue;
            };
            let scc_idx = vertex_to_scc[vertex];
            let layer_idx = scc_layers[scc_idx];

            // SCC with size > 1 becomes a single block in the layer
            if sccs[scc_idx].len() > 1 {
                let block_idx = *scc_to_block.entry(scc_idx).or_insert_with(|| {
                    let idx = scc_blocks.len();
                    scc_blocks.push(SccBlock::default());
                    scc_belts.push(Vec::new());
                    scc_routers.push(Vec::new());
                    scc_factories.push(Vec::new());
                    scc_step_order.push(Vec::new());
                    idx
                });

                // Collect component IDs for batching later
                scc_step_order[block_idx].push(*step);
                match step {
                    ExecutionStep::Belt(bid) => {
                        scc_belts[block_idx].push(*bid);
                    }
                    ExecutionStep::Node(GraphNode::Router(rid)) => {
                        scc_routers[block_idx].push(*rid);
                    }
                    ExecutionStep::Node(GraphNode::Factory(fid)) => {
                        scc_factories[block_idx].push(*fid);
                    }
                    ExecutionStep::Node(GraphNode::Storage(sid)) => {
                        scc_blocks[block_idx].storages.push(*sid);
                    }
                    ExecutionStep::Node(GraphNode::Port(PortId {
                        station: station_id,
                        slot: slot_id,
                    })) => {
                        scc_blocks[block_idx]
                            .station_slots
                            .push((*station_id, *slot_id));
                    }
                }

                // Add SCC block reference to layer if not already there
                let layer_step = LayerStep::SccBlock(block_idx);
                if layer_step_order[layer_idx].last() != Some(&layer_step) {
                    layer_step_order[layer_idx].push(layer_step);
                }
                continue;
            }

            // Single-component SCC: add to layer for batching
            match step {
                ExecutionStep::Belt(bid) => layer_belts[layer_idx].push(*bid),
                ExecutionStep::Node(GraphNode::Router(rid)) => layer_routers[layer_idx].push(*rid),
                ExecutionStep::Node(GraphNode::Factory(fid)) => {
                    layer_factories[layer_idx].push(*fid)
                }
                ExecutionStep::Node(GraphNode::Storage(sid)) => {
                    layer_storages[layer_idx].push(*sid)
                }
                ExecutionStep::Node(GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_id,
                })) => layer_station_slots[layer_idx].push((*station_id, *slot_id)),
            }
            layer_step_order[layer_idx].push(LayerStep::Scalar(*step));
        }

        // Build batches for SCC blocks (same approach as layers)
        // All components can batch together - racing is deterministic since components are sorted by ID
        for block_idx in 0..scc_blocks.len() {
            let belt_batches = partition_into_batches(
                &scc_belts[block_idx],
                &scc_belts[block_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );
            let router_batches = partition_into_batches(
                &scc_routers[block_idx],
                &scc_routers[block_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );

            // Factories: assume all independent within SCC
            let factory_batches = if scc_factories[block_idx].is_empty() {
                vec![]
            } else {
                vec![BatchGroup::new(scc_factories[block_idx].clone())]
            };

            // Build lookup maps for sorting
            let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
            for (batch_idx, batch) in belt_batches.iter().enumerate() {
                for &bid in &batch.ids {
                    belt_to_batch.insert(bid, batch_idx);
                }
            }

            let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
            for (batch_idx, batch) in factory_batches.iter().enumerate() {
                for &fid in &batch.ids {
                    factory_to_batch.insert(fid, batch_idx);
                }
            }

            let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
            for (batch_idx, batch) in router_batches.iter().enumerate() {
                for &rid in &batch.ids {
                    router_to_batch.insert(rid, batch_idx);
                }
            }

            // Sort SCC steps to group batchable components contiguously
            scc_step_order[block_idx].sort_by_key(|step| {
                Self::execution_step_sort_key(
                    step,
                    &belt_to_batch,
                    &factory_to_batch,
                    &router_to_batch,
                )
            });

            // Build SCC block steps (similar to build_layer_steps but simpler)
            let steps = self.build_scc_steps(
                &scc_step_order[block_idx],
                &belt_batches,
                &factory_batches,
                &router_batches,
            );

            scc_blocks[block_idx].belt_batches = belt_batches;
            scc_blocks[block_idx].factory_batches = factory_batches;
            scc_blocks[block_idx].router_batches = router_batches;
            scc_blocks[block_idx].steps = steps;
        }

        // Build batch layers
        // Layer step ordering: Components are reordered within each layer to maximize batching.
        // This changes execution order from the original topological sort but maintains determinism
        // since components are sorted by ID within each batch. SCC blocks execute at the end of each layer.
        let mut batch_layers = Vec::with_capacity(num_layers);
        for layer_idx in 0..num_layers {
            let belt_batches = partition_into_batches(
                &layer_belts[layer_idx],
                &layer_belts[layer_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );
            let router_batches = partition_into_batches(
                &layer_routers[layer_idx],
                &layer_routers[layer_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );

            // Factories: assume all independent (no shared connections within a layer)
            let factory_batches = if layer_factories[layer_idx].is_empty() {
                vec![]
            } else {
                vec![BatchGroup::new(layer_factories[layer_idx].clone())]
            };

            // Build lookup maps for batch membership (needed for sorting)
            let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
            for (batch_idx, batch) in belt_batches.iter().enumerate() {
                for &bid in &batch.ids {
                    belt_to_batch.insert(bid, batch_idx);
                }
            }

            let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
            for (batch_idx, batch) in factory_batches.iter().enumerate() {
                for &fid in &batch.ids {
                    factory_to_batch.insert(fid, batch_idx);
                }
            }

            let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
            for (batch_idx, batch) in router_batches.iter().enumerate() {
                for &rid in &batch.ids {
                    router_to_batch.insert(rid, batch_idx);
                }
            }

            // Sort layer steps to group batchable components contiguously.
            // This enables batching even when execution_order interleaves different component types.
            layer_step_order[layer_idx].sort_by_key(|step| {
                Self::layer_step_sort_key(step, &belt_to_batch, &factory_to_batch, &router_to_batch)
            });

            // Convert LayerStep -> BatchStep
            let steps = self.build_layer_steps(
                &layer_step_order[layer_idx],
                &belt_batches,
                &factory_batches,
                &router_batches,
                &layer_storages[layer_idx],
            );

            batch_layers.push(BatchLayer {
                belt_batches,
                router_batches,
                factory_batches,
                storages: layer_storages[layer_idx].clone(),
                station_slots: layer_station_slots[layer_idx].clone(),
                steps,
            });
        }

        // Build new execution_order from sorted layer/SCC steps.
        // This aligns wake_bitmap indices with batch contiguity for optimal batching.
        let mut new_execution_order = Vec::with_capacity(self.execution_order.len());

        for layer_steps in &layer_step_order {
            for step in layer_steps {
                match step {
                    LayerStep::Scalar(exec_step) => {
                        new_execution_order.push(*exec_step);
                    }
                    LayerStep::SccBlock(block_idx) => {
                        // Add all steps from the sorted SCC block
                        for scc_step in &scc_step_order[*block_idx] {
                            new_execution_order.push(*scc_step);
                        }
                    }
                }
            }
        }

        (batch_layers, scc_blocks, new_execution_order)
    }

    /// Computes a sort key for a LayerStep to group batchable components contiguously.
    ///
    /// Sort order: (ComponentType, BatchIndex, ComponentId)
    /// - Belts first (type 0), then Factories (1), Routers (2), Storages (3), StationSlots (4)
    /// - SCC blocks last (type 5)
    /// - Within each type, components are grouped by their batch index
    /// - Within each batch, components are sorted by ID for determinism
    fn layer_step_sort_key(
        step: &LayerStep,
        belt_to_batch: &HashMap<BeltId, usize>,
        factory_to_batch: &HashMap<FactoryId, usize>,
        router_to_batch: &HashMap<RouterId, usize>,
    ) -> (u8, usize, u64) {
        match step {
            LayerStep::Scalar(exec) => match exec {
                ExecutionStep::Belt(bid) => {
                    let batch = belt_to_batch.get(bid).copied().unwrap_or(usize::MAX);
                    (0, batch, bid.idx() as u64)
                }
                ExecutionStep::Node(GraphNode::Factory(fid)) => {
                    let batch = factory_to_batch.get(fid).copied().unwrap_or(usize::MAX);
                    (1, batch, fid.idx() as u64)
                }
                ExecutionStep::Node(GraphNode::Router(rid)) => {
                    let batch = router_to_batch.get(rid).copied().unwrap_or(usize::MAX);
                    (2, batch, rid.idx() as u64)
                }
                ExecutionStep::Node(GraphNode::Storage(sid)) => (3, 0, sid.idx() as u64),
                ExecutionStep::Node(GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_idx,
                })) => {
                    // Deterministic tie-breaker: combine station and slot indices
                    let key = ((station_id.0 as u64) << 32) | (slot_idx.0 as u64);
                    (4, 0, key)
                }
            },
            LayerStep::SccBlock(idx) => (5, *idx, 0), // SCC blocks last
        }
    }

    /// Computes a sort key for an ExecutionStep (used for SCC internal batching).
    ///
    /// Same logic as `layer_step_sort_key` but operates on ExecutionStep directly.
    fn execution_step_sort_key(
        step: &ExecutionStep,
        belt_to_batch: &HashMap<BeltId, usize>,
        factory_to_batch: &HashMap<FactoryId, usize>,
        router_to_batch: &HashMap<RouterId, usize>,
    ) -> (u8, usize, u64) {
        match step {
            ExecutionStep::Belt(bid) => {
                let batch = belt_to_batch.get(bid).copied().unwrap_or(usize::MAX);
                (0, batch, bid.idx() as u64)
            }
            ExecutionStep::Node(GraphNode::Factory(fid)) => {
                let batch = factory_to_batch.get(fid).copied().unwrap_or(usize::MAX);
                (1, batch, fid.idx() as u64)
            }
            ExecutionStep::Node(GraphNode::Router(rid)) => {
                let batch = router_to_batch.get(rid).copied().unwrap_or(usize::MAX);
                (2, batch, rid.idx() as u64)
            }
            ExecutionStep::Node(GraphNode::Storage(sid)) => (3, 0, sid.idx() as u64),
            ExecutionStep::Node(GraphNode::Port(PortId {
                station: station_id,
                slot: slot_idx,
            })) => {
                // Deterministic tie-breaker: combine station and slot indices
                let key = ((station_id.0 as u64) << 32) | (slot_idx.0 as u64);
                (4, 0, key)
            }
        }
    }

    /// Builds batch steps for an SCC block from sorted execution steps.
    ///
    /// Similar to `build_layer_steps` but simpler - no nested SCC blocks.
    fn build_scc_steps(
        &self,
        order: &[ExecutionStep],
        belt_batches: &[BatchGroup<BeltId>],
        factory_batches: &[BatchGroup<FactoryId>],
        router_batches: &[BatchGroup<RouterId>],
    ) -> Vec<BatchStep> {
        // Build lookup maps
        let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
        for (batch_idx, batch) in belt_batches.iter().enumerate() {
            for &bid in &batch.ids {
                belt_to_batch.insert(bid, batch_idx);
            }
        }

        let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
        for (batch_idx, batch) in factory_batches.iter().enumerate() {
            for &fid in &batch.ids {
                factory_to_batch.insert(fid, batch_idx);
            }
        }

        let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
        for (batch_idx, batch) in router_batches.iter().enumerate() {
            for &rid in &batch.ids {
                router_to_batch.insert(rid, batch_idx);
            }
        }

        // Classify steps
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum StepKind {
            Belt(BeltId, Option<usize>),
            Factory(FactoryId, Option<usize>),
            Router(RouterId, Option<usize>),
            Storage(StorageId),
            StationSlot(StationId, StationSlotId),
        }

        let classified: Vec<StepKind> = order
            .iter()
            .map(|step| match step {
                ExecutionStep::Belt(bid) => StepKind::Belt(*bid, belt_to_batch.get(bid).copied()),
                ExecutionStep::Node(GraphNode::Factory(fid)) => {
                    StepKind::Factory(*fid, factory_to_batch.get(fid).copied())
                }
                ExecutionStep::Node(GraphNode::Router(rid)) => {
                    StepKind::Router(*rid, router_to_batch.get(rid).copied())
                }
                ExecutionStep::Node(GraphNode::Storage(sid)) => StepKind::Storage(*sid),
                ExecutionStep::Node(GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_id,
                })) => StepKind::StationSlot(*station_id, *slot_id),
            })
            .collect();

        // Find contiguous runs and emit batch steps
        let mut steps = Vec::new();
        let mut i = 0;

        while i < classified.len() {
            match classified[i] {
                StepKind::Belt(bid, Some(batch_idx)) => {
                    let run_start = i;
                    let mut run_ids = vec![bid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Belt(next_bid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_bid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    let batch = &belt_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::BeltBatch(batch_idx));
                    } else {
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Belt(bid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Belt(*bid)));
                            }
                        }
                    }
                }
                StepKind::Belt(bid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Belt(bid)));
                    i += 1;
                }
                StepKind::Factory(fid, Some(batch_idx)) => {
                    let run_start = i;
                    let mut run_ids = vec![fid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Factory(next_fid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_fid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    let batch = &factory_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::FactoryBatch(batch_idx));
                    } else {
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Factory(fid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Factory(*fid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Factory(fid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Factory(
                        fid,
                    ))));
                    i += 1;
                }
                StepKind::Router(rid, Some(batch_idx)) => {
                    let run_start = i;
                    let mut run_ids = vec![rid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Router(next_rid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_rid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    let batch = &router_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::RouterBatch(batch_idx));
                    } else {
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Router(rid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Router(*rid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Router(rid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Router(
                        rid,
                    ))));
                    i += 1;
                }
                StepKind::Storage(sid) => {
                    steps.push(BatchStep::Storage(sid));
                    i += 1;
                }
                StepKind::StationSlot(station_id, slot_id) => {
                    steps.push(BatchStep::StationSlot(station_id, slot_id));
                    i += 1;
                }
            }
        }

        steps
    }

    /// Converts LayerStep sequence into BatchStep sequence.
    ///
    /// Only batches **contiguous** runs of the same component type that belong
    /// to the same conflict-free batch. This preserves the stable order from
    /// execution_order - non-contiguous batch members are emitted as scalars.
    fn build_layer_steps(
        &self,
        order: &[LayerStep],
        belt_batches: &[BatchGroup<BeltId>],
        factory_batches: &[BatchGroup<FactoryId>],
        router_batches: &[BatchGroup<RouterId>],
        _storages: &[StorageId],
    ) -> Vec<BatchStep> {
        // Build lookup maps for batch membership
        let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
        for (batch_idx, batch) in belt_batches.iter().enumerate() {
            for &bid in &batch.ids {
                belt_to_batch.insert(bid, batch_idx);
            }
        }

        let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
        for (batch_idx, batch) in factory_batches.iter().enumerate() {
            for &fid in &batch.ids {
                factory_to_batch.insert(fid, batch_idx);
            }
        }

        let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
        for (batch_idx, batch) in router_batches.iter().enumerate() {
            for &rid in &batch.ids {
                router_to_batch.insert(rid, batch_idx);
            }
        }

        // First pass: identify contiguous runs and their batch membership
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum StepKind {
            Belt(BeltId, Option<usize>),       // (id, batch_idx)
            Factory(FactoryId, Option<usize>), // (id, batch_idx)
            Router(RouterId, Option<usize>),   // (id, batch_idx)
            Storage(StorageId),
            StationSlot(StationId, StationSlotId),
            SccBlock(usize),
        }

        let classified: Vec<StepKind> = order
            .iter()
            .map(|step| match step {
                LayerStep::Scalar(exec) => match exec {
                    ExecutionStep::Belt(bid) => {
                        StepKind::Belt(*bid, belt_to_batch.get(bid).copied())
                    }
                    ExecutionStep::Node(GraphNode::Router(rid)) => {
                        StepKind::Router(*rid, router_to_batch.get(rid).copied())
                    }
                    ExecutionStep::Node(GraphNode::Factory(fid)) => {
                        StepKind::Factory(*fid, factory_to_batch.get(fid).copied())
                    }
                    ExecutionStep::Node(GraphNode::Storage(sid)) => StepKind::Storage(*sid),
                    ExecutionStep::Node(GraphNode::Port(PortId {
                        station: station_id,
                        slot: slot_id,
                    })) => StepKind::StationSlot(*station_id, *slot_id),
                },
                LayerStep::SccBlock(idx) => StepKind::SccBlock(*idx),
            })
            .collect();

        // Second pass: find contiguous runs of same batch and emit appropriately
        let mut steps = Vec::new();
        let mut i = 0;

        while i < classified.len() {
            match classified[i] {
                StepKind::Belt(bid, Some(batch_idx)) => {
                    // Look for contiguous belt steps in the same batch
                    let run_start = i;
                    let mut run_ids = vec![bid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Belt(next_bid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_bid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    // Only emit as batch if we captured the entire batch contiguously
                    let batch = &belt_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::BeltBatch(batch_idx));
                    } else {
                        // Emit as individual scalars to preserve order
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Belt(bid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Belt(*bid)));
                            }
                        }
                    }
                }
                StepKind::Belt(bid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Belt(bid)));
                    i += 1;
                }
                StepKind::Factory(fid, Some(batch_idx)) => {
                    // Look for contiguous factory steps in the same batch
                    let run_start = i;
                    let mut run_ids = vec![fid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Factory(next_fid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_fid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    // Only emit as batch if we captured the entire batch contiguously
                    let batch = &factory_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::FactoryBatch(batch_idx));
                    } else {
                        // Emit as individual scalars to preserve order
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Factory(fid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Factory(*fid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Factory(fid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Factory(
                        fid,
                    ))));
                    i += 1;
                }
                StepKind::Router(rid, Some(batch_idx)) => {
                    // Look for contiguous router steps in the same batch
                    let run_start = i;
                    let mut run_ids = vec![rid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Router(next_rid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_rid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    // Only emit as batch if we captured the entire batch contiguously
                    let batch = &router_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::RouterBatch(batch_idx));
                    } else {
                        // Emit as individual scalars to preserve order
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Router(rid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Router(*rid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Router(rid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Router(
                        rid,
                    ))));
                    i += 1;
                }
                StepKind::Storage(sid) => {
                    steps.push(BatchStep::Storage(sid));
                    i += 1;
                }
                StepKind::StationSlot(station_id, slot_id) => {
                    steps.push(BatchStep::StationSlot(station_id, slot_id));
                    i += 1;
                }
                StepKind::SccBlock(idx) => {
                    steps.push(BatchStep::SccBlock(idx));
                    i += 1;
                }
            }
        }

        steps
    }

    /// Builds the order_to_batch mapping from execution_order index to batch location.
    pub(in crate::world) fn build_order_to_batch_mapping(
        &self,
        layers: &[BatchLayer],
        scc_blocks: &[SccBlock],
        _step_to_vertex: &HashMap<ExecutionStep, usize>,
    ) -> Vec<BatchLocation> {
        let mut order_to_batch = vec![BatchLocation::default(); self.execution_order.len()];

        // Build reverse lookup: step -> order index
        let mut step_to_order: HashMap<ExecutionStep, usize> = HashMap::new();
        for (idx, step) in self.execution_order.iter().enumerate() {
            step_to_order.insert(*step, idx);
        }

        // Map components in layers
        for (layer_idx, layer) in layers.iter().enumerate() {
            // Belt batches
            for (batch_idx, batch) in layer.belt_batches.iter().enumerate() {
                for (idx_in_batch, &bid) in batch.ids.iter().enumerate() {
                    let step = ExecutionStep::Belt(bid);
                    if let Some(&order_idx) = step_to_order.get(&step) {
                        order_to_batch[order_idx] = BatchLocation {
                            layer_idx,
                            batch_type: BatchType::Belt,
                            batch_idx,
                            idx_in_batch,
                        };
                    }
                }
            }

            // Factory batches
            for (batch_idx, batch) in layer.factory_batches.iter().enumerate() {
                for (idx_in_batch, &fid) in batch.ids.iter().enumerate() {
                    let step = ExecutionStep::Node(GraphNode::Factory(fid));
                    if let Some(&order_idx) = step_to_order.get(&step) {
                        order_to_batch[order_idx] = BatchLocation {
                            layer_idx,
                            batch_type: BatchType::Factory,
                            batch_idx,
                            idx_in_batch,
                        };
                    }
                }
            }

            // Router batches
            for (batch_idx, batch) in layer.router_batches.iter().enumerate() {
                for (idx_in_batch, &rid) in batch.ids.iter().enumerate() {
                    let step = ExecutionStep::Node(GraphNode::Router(rid));
                    if let Some(&order_idx) = step_to_order.get(&step) {
                        order_to_batch[order_idx] = BatchLocation {
                            layer_idx,
                            batch_type: BatchType::Router,
                            batch_idx,
                            idx_in_batch,
                        };
                    }
                }
            }

            // Storages
            for (idx, &sid) in layer.storages.iter().enumerate() {
                let step = ExecutionStep::Node(GraphNode::Storage(sid));
                if let Some(&order_idx) = step_to_order.get(&step) {
                    order_to_batch[order_idx] = BatchLocation {
                        layer_idx,
                        batch_type: BatchType::Storage,
                        batch_idx: idx,
                        idx_in_batch: 0,
                    };
                }
            }

            // Station slots
            for (idx, &(station_id, slot_id)) in layer.station_slots.iter().enumerate() {
                let step = ExecutionStep::Node(GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_id,
                }));
                if let Some(&order_idx) = step_to_order.get(&step) {
                    order_to_batch[order_idx] = BatchLocation {
                        layer_idx,
                        batch_type: BatchType::StationSlot,
                        batch_idx: idx,
                        idx_in_batch: 0,
                    };
                }
            }
        }

        // Map components in SCC blocks
        for (block_idx, block) in scc_blocks.iter().enumerate() {
            let scc_location = |step_idx: usize| BatchLocation {
                layer_idx: usize::MAX, // SCC blocks don't have a single layer
                batch_type: BatchType::LinearScc,
                batch_idx: block_idx,
                idx_in_batch: step_idx,
            };

            for (step_idx, batch_step) in block.steps.iter().enumerate() {
                match batch_step {
                    BatchStep::Scalar(step) => {
                        if let Some(&order_idx) = step_to_order.get(step) {
                            order_to_batch[order_idx] = scc_location(step_idx);
                        }
                    }
                    BatchStep::BeltBatch(batch_idx) => {
                        for &bid in &block.belt_batches[*batch_idx].ids {
                            let step = ExecutionStep::Belt(bid);
                            if let Some(&order_idx) = step_to_order.get(&step) {
                                order_to_batch[order_idx] = scc_location(step_idx);
                            }
                        }
                    }
                    BatchStep::FactoryBatch(batch_idx) => {
                        for &fid in &block.factory_batches[*batch_idx].ids {
                            let step = ExecutionStep::Node(GraphNode::Factory(fid));
                            if let Some(&order_idx) = step_to_order.get(&step) {
                                order_to_batch[order_idx] = scc_location(step_idx);
                            }
                        }
                    }
                    BatchStep::RouterBatch(batch_idx) => {
                        for &rid in &block.router_batches[*batch_idx].ids {
                            let step = ExecutionStep::Node(GraphNode::Router(rid));
                            if let Some(&order_idx) = step_to_order.get(&step) {
                                order_to_batch[order_idx] = scc_location(step_idx);
                            }
                        }
                    }
                    BatchStep::Storage(sid) => {
                        let step = ExecutionStep::Node(GraphNode::Storage(*sid));
                        if let Some(&order_idx) = step_to_order.get(&step) {
                            order_to_batch[order_idx] = scc_location(step_idx);
                        }
                    }
                    BatchStep::StationSlot(station_id, slot_id) => {
                        let step = ExecutionStep::Node(GraphNode::Port(PortId {
                            station: *station_id,
                            slot: *slot_id,
                        }));
                        if let Some(&order_idx) = step_to_order.get(&step) {
                            order_to_batch[order_idx] = scc_location(step_idx);
                        }
                    }
                    BatchStep::SccBlock(_) => {
                        unreachable!("nested SCC blocks are not expected")
                    }
                }
            }
        }

        // Debug assertion: all entries should be mapped (no Unknown batch types)
        debug_assert!(
            order_to_batch
                .iter()
                .all(|loc| loc.batch_type != BatchType::Unknown),
            "build_order_to_batch_mapping: found unmapped entries in order_to_batch"
        );

        order_to_batch
    }
}
