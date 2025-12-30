//! Stress test for factory-core with multiple segments.
//!
//! This test creates a complex multi-segment world to stress the runtime.
//!
//! ## Architecture
//!
//! **Segment 1**:
//! - 50 parallel linear pipelines (550 factories total)
//! - Each pipeline: Producer → Layer1 → Layer2 → ... → Layer10 → Storage
//! - Different item types per pipeline
//! - Powered by dedicated power network
//!
//! **Segment 2**:
//! - Identical to Segment 1 with separate power network
//! - Different item type offset
//!
//! **Segment 3**:
//! - Connected via cross-segment edges from segments 1 and 2
//! - 50 merger factories (combine same items from both segments)
//! - 5 reduction factories (10 inputs each, 10:1 ratio)
//! - 1 final factory (combines 5 inputs)
//! - Ends in storage
//! - Higher ticks per cycle (endgame components)
//!
//! ## Features Demonstrated
//! - Multi-segment worlds with cross-segment edges
//! - Parallel execution (4 threads)
//! - Tracing instrumentation (info spans for profiling)
//! - Power network management across segments
//! - Complex item flow graphs

use factory_core::execution::ParallelConfig;
use factory_core::logistics::{
    Belt, BeltId, BufferedInputConnection, BufferedOutputConnection, Connection, RouterArrays,
    Storage,
};
use factory_core::power::{ConstantGeneratorConfig, PowerNetwork};
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use factory_core::world::World;
use factory_core::world::segment::{
    ConnectionHandle, ConnectionKind, Edge, NodeId, Segment, StorageId,
};
use factory_types::{ITEM_SIZE, ItemBatch, ItemType, SegmentId, Ticks};

// Configuration constants
const NUM_PRODUCERS: usize = 50;
const NUM_LAYERS: usize = 10;
const PRODUCER_CYCLE_TICKS: Ticks = 10;
const PROCESSOR_CYCLE_TICKS: Ticks = 10;
const ENDGAME_CYCLE_TICKS: Ticks = 15;
const ENERGY_PER_TICK: u64 = 100;
const BELT_LENGTH: u32 = ITEM_SIZE * 30;

/// Creates a producer factory that requires no inputs and produces one output type.
fn create_producer(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(50, 1, None)],
            ticks_per_cycle: PRODUCER_CYCLE_TICKS,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK,
            network_id,
        },
    )
}

/// Creates a processor factory with one input and one output (linear pipeline).
fn create_linear_processor(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    output_type: ItemType,
    cycle_ticks: Ticks,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(50, None)],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(50, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK,
            network_id,
        },
    )
}

/// Creates a multi-input processor factory.
fn create_multi_input_processor(
    arrays: &mut FactoryArrays,
    input_types: &[ItemType],
    input_quantities: &[u32],
    output_type: ItemType,
    output_quantity: u32,
    cycle_ticks: Ticks,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    let input_requirements: Vec<ItemBatch> = input_types
        .iter()
        .zip(input_quantities.iter())
        .map(|(&item_type, &quantity)| ItemBatch {
            item_type,
            quantity,
        })
        .collect();

    let input_connections: Vec<BufferedInputConnection> = input_types
        .iter()
        .map(|_| BufferedInputConnection::new(100, None))
        .collect();

    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements,
            input_connections,
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_quantity,
            }],
            output_connections: vec![BufferedOutputConnection::new(50, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK * 2,
            network_id,
        },
    )
}

/// Builds a segment with parallel linear pipelines (one per item type).
///
/// Each pipeline: Producer → Layer1 → Layer2 → ... → Layer10 → Storage
/// Cross-segment edges pull items from the storage (not directly from factories).
/// This creates 50 independent pipelines, which is a realistic stress test.
fn build_linear_pipeline_segment(
    segment_id: SegmentId,
    item_type_offset: ItemType,
    network_id: factory_core::power::PowerNetworkId,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create 50 parallel pipelines
    for pipeline_idx in 0..NUM_PRODUCERS {
        // Layer 0: Producer
        let layer0_item = item_type_offset + (pipeline_idx * 100) as ItemType;
        create_producer(&mut factory_arrays, layer0_item, network_id);

        // Layers 1-10: Processors in a linear chain
        for layer in 1..=NUM_LAYERS {
            let input_item = layer0_item + (layer - 1) as ItemType;
            let output_item = layer0_item + layer as ItemType;
            create_linear_processor(
                &mut factory_arrays,
                input_item,
                output_item,
                PROCESSOR_CYCLE_TICKS,
                network_id,
            );
        }
    }

    // Total factories: 50 pipelines * 11 factories per pipeline = 550 factories
    // Total belts: 50 pipelines * 11 connections = 550 belts (including last factory to storage)
    let total_belts = NUM_PRODUCERS * (NUM_LAYERS + 1);

    let belts: Vec<Belt> = (0..total_belts)
        .map(|_| Belt::new(BELT_LENGTH, ITEM_SIZE))
        .collect();

    // One storage per pipeline to capture items
    let storages: Vec<Storage> = (0..NUM_PRODUCERS)
        .map(|_| Storage::new(10000, u16::MAX))
        .collect();

    // Create edges - linear connections within each pipeline
    let mut edges = Vec::new();
    let mut belt_idx = 0;

    for pipeline_idx in 0..NUM_PRODUCERS {
        let pipeline_start = pipeline_idx * (NUM_LAYERS + 1);

        // Connect producer to first processor, then each processor to the next
        for layer in 0..NUM_LAYERS {
            let src_factory_id = FactoryId(pipeline_start + layer);
            let dst_factory_id = FactoryId(pipeline_start + layer + 1);

            edges.push(Edge::new(
                BeltId(belt_idx),
                ConnectionHandle {
                    node: NodeId::Factory(src_factory_id),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(dst_factory_id),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            ));
            belt_idx += 1;
        }

        // Connect last factory (Layer 10) to storage
        let last_factory_id = FactoryId(pipeline_start + NUM_LAYERS);
        edges.push(Edge::new(
            BeltId(belt_idx),
            ConnectionHandle {
                node: NodeId::Factory(last_factory_id),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(pipeline_idx)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ));
        belt_idx += 1;
    }

    Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        storages,
        edges,
    )
}

/// Builds segment 3 which merges outputs from segments 1 and 2.
fn build_merging_segment(
    segment_id: SegmentId,
    network_id: factory_core::power::PowerNetworkId,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create 50 merger factories (one for each item type from segments 1 and 2)
    // Each merger takes 2 inputs (one from segment 1, one from segment 2)
    // Segment 1 produces items: 10000 + (i * 100 + 10) = 10010, 10110, 10210, ...
    // Segment 2 produces items: 20000 + (i * 100 + 10) = 20010, 20110, 20210, ...
    let merger_item_base = 30000 as ItemType;
    for i in 0..NUM_PRODUCERS {
        let seg1_input_item = 10000 + (i * 100 + NUM_LAYERS) as ItemType;
        let seg2_input_item = 20000 + (i * 100 + NUM_LAYERS) as ItemType;
        create_multi_input_processor(
            &mut factory_arrays,
            &[seg1_input_item, seg2_input_item], // Different types from each segment
            &[1, 1],
            merger_item_base + i as ItemType,
            1,
            PROCESSOR_CYCLE_TICKS,
            network_id,
        );
    }

    // Create reduction layer: 5 factories, each taking 10 inputs (quantity 1 each)
    let reduction_item_base = 40000 as ItemType;
    for i in 0..5 {
        let inputs: Vec<ItemType> = (0..10)
            .map(|j| merger_item_base + (i * 10 + j) as ItemType)
            .collect();
        let input_quantities = vec![1; 10]; // 1 of each input (fast throughput)
        create_multi_input_processor(
            &mut factory_arrays,
            &inputs,
            &input_quantities,
            reduction_item_base + i as ItemType,
            1,
            ENDGAME_CYCLE_TICKS,
            network_id,
        );
    }

    // Final factory: takes 5 inputs (quantity 1 each), produces 1 output
    let final_inputs: Vec<ItemType> = (0..5)
        .map(|i| reduction_item_base + i as ItemType)
        .collect();
    let final_output = 50000 as ItemType;
    create_multi_input_processor(
        &mut factory_arrays,
        &final_inputs,
        &[1; 5],
        final_output,
        1,
        ENDGAME_CYCLE_TICKS,
        network_id,
    );

    // Belts: 50 (mergers to reduction) + 5 (reduction to final) + 1 (final to storage) = 56
    let total_belts = 50 + 5 + 1;

    let belts: Vec<Belt> = (0..total_belts)
        .map(|_| Belt::new(BELT_LENGTH, ITEM_SIZE))
        .collect();

    let storage = Storage::new(10000, u16::MAX);

    // Create edges
    let mut edges = Vec::new();
    let mut belt_idx = 0;

    // Connect mergers to reduction layer
    let reduction_start_idx = NUM_PRODUCERS;
    for i in 0..NUM_PRODUCERS {
        let merger_id = FactoryId(i);
        let reduction_idx = i / 10;
        let input_idx = i % 10;
        let reduction_id = FactoryId(reduction_start_idx + reduction_idx);

        edges.push(Edge::new(
            BeltId(belt_idx),
            ConnectionHandle {
                node: NodeId::Factory(merger_id),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(reduction_id),
                kind: ConnectionKind::Input,
                index: input_idx,
            },
        ));
        belt_idx += 1;
    }

    // Connect reduction layer to final factory
    let final_factory_id = FactoryId(reduction_start_idx + 5);
    for i in 0..5 {
        let reduction_id = FactoryId(reduction_start_idx + i);
        edges.push(Edge::new(
            BeltId(belt_idx),
            ConnectionHandle {
                node: NodeId::Factory(reduction_id),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(final_factory_id),
                kind: ConnectionKind::Input,
                index: i,
            },
        ));
        belt_idx += 1;
    }

    // Connect final factory to storage
    edges.push(Edge::new(
        BeltId(belt_idx),
        ConnectionHandle {
            node: NodeId::Factory(final_factory_id),
            kind: ConnectionKind::Output,
            index: 0,
        },
        ConnectionHandle {
            node: NodeId::Storage(StorageId(0)),
            kind: ConnectionKind::Input,
            index: 0,
        },
    ));

    Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        edges,
    )
}

/// Creates a power network with sufficient capacity for a segment.
fn create_segment_power_network(num_factories: usize) -> PowerNetwork {
    let mut network = PowerNetwork::new();
    let required_power = (num_factories as u64) * ENERGY_PER_TICK;
    let with_headroom = (required_power as f64 * 1.2) as u64;

    network.add_constant_generator(ConstantGeneratorConfig {
        output_per_tick: with_headroom,
    });
    network
}

#[test]
fn stress_test_dense_world() {
    // Initialize tracing subscriber to collect spans
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::FmtSubscriber::builder()
            .with_max_level(tracing::Level::INFO)
            .finish(),
    );

    let mut world = World::new();

    // Create power networks
    let seg1_factories = NUM_PRODUCERS * (NUM_LAYERS + 1);
    let seg2_factories = NUM_PRODUCERS * (NUM_LAYERS + 1);
    let seg3_factories = NUM_PRODUCERS + 5 + 1; // mergers + reduction + final

    let power_net_1 = world.add_power_network(create_segment_power_network(seg1_factories));
    let power_net_2 = world.add_power_network(create_segment_power_network(seg2_factories));

    // Segment 3 uses 2x power per factory (multi-input processors)
    let seg3_power_requirement = (seg3_factories as u64) * (ENERGY_PER_TICK * 2);
    let seg3_power_with_headroom = (seg3_power_requirement as f64 * 1.2) as u64;
    let mut power_net_3_network = PowerNetwork::new();
    power_net_3_network.add_constant_generator(ConstantGeneratorConfig {
        output_per_tick: seg3_power_with_headroom,
    });
    let power_net_3 = world.add_power_network(power_net_3_network);

    // Build segments
    println!(
        "Building segment 1 ({} parallel pipelines, {} factories)...",
        NUM_PRODUCERS, seg1_factories
    );
    let segment_1 = build_linear_pipeline_segment(SegmentId(0), 10000, power_net_1);
    let seg_1_id = world.add_segment(segment_1);

    println!(
        "Building segment 2 ({} parallel pipelines, {} factories)...",
        NUM_PRODUCERS, seg2_factories
    );
    let segment_2 = build_linear_pipeline_segment(SegmentId(1), 20000, power_net_2);
    let seg_2_id = world.add_segment(segment_2);

    println!(
        "Building segment 3 (merging + reduction, {} factories)...",
        seg3_factories
    );
    let segment_3 = build_merging_segment(SegmentId(2), power_net_3);
    let seg_3_id = world.add_segment(segment_3);

    // Debug: Check power satisfaction before starting
    println!(
        "Power network 1 satisfaction: {}/{}",
        world.power_satisfaction(power_net_1),
        factory_core::power::POWER_SCALE
    );
    println!(
        "Power network 2 satisfaction: {}/{}",
        world.power_satisfaction(power_net_2),
        factory_core::power::POWER_SCALE
    );
    println!(
        "Power network 3 satisfaction: {}/{}",
        world.power_satisfaction(power_net_3),
        factory_core::power::POWER_SCALE
    );

    // Debug: Print segment IDs
    println!(
        "Segment IDs: seg_1_id={:?}, seg_2_id={:?}, seg_3_id={:?}",
        seg_1_id, seg_2_id, seg_3_id
    );

    // Enable cross-segment edges
    let add_cross_edges = true;
    if add_cross_edges {
        // Add cross-segment edges from segments 1 and 2 STORAGES to segment 3 mergers
        // Each merger in segment 3 has 2 inputs:
        //   - Input 0: from segment 1's storage (pipeline i)
        //   - Input 1: from segment 2's storage (pipeline i)
        println!("Adding cross-segment edges from storages...");
        for pipeline_idx in 0..NUM_PRODUCERS {
            let storage_id = factory_types::StorageId(pipeline_idx);
            let merger_id = FactoryId(pipeline_idx);

            // Segment 1 storage → Segment 3 merger input 0
            world.connect_segments(
                seg_1_id,
                factory_types::NodeId::Storage(storage_id),
                0, // output index
                seg_3_id,
                factory_types::NodeId::Factory(factory_types::FactoryId(merger_id.0)),
                0, // input index
            );

            // Segment 2 storage → Segment 3 merger input 1
            world.connect_segments(
                seg_2_id,
                factory_types::NodeId::Storage(storage_id),
                0, // output index
                seg_3_id,
                factory_types::NodeId::Factory(factory_types::FactoryId(merger_id.0)),
                1, // input index
            );
        }
        println!("Added {} cross-segment edges", NUM_PRODUCERS * 2);
        // Verify edges were created correctly
        println!(
            "Cross-segment edge count: {}",
            world.cross_segment_edge_count()
        );
    } else {
        println!("Cross-segment edges DISABLED for debugging");
    }

    // Use parallel execution with 4 threads
    println!("Configuring parallel execution (4 threads)...");
    world.set_parallel_config(ParallelConfig::with_threads(4));

    println!("Wave count: {}", world.wave_count());
    println!(
        "Total factories: {}",
        seg1_factories + seg2_factories + seg3_factories
    );

    // Debug: Check segment 1 structure
    let seg1 = world.segment(seg_1_id).unwrap();
    println!(
        "Segment 1: {} factories, {} belts, {} storages, {} edges",
        seg1.factory_arrays().len(),
        seg1.belts().len(),
        seg1.storages().len(),
        seg1.edges().len()
    );
    // Check a sample last-factory→storage edge (pipeline 0, last belt)
    let last_belt_idx = NUM_LAYERS; // Belt that connects layer 10 to storage
    if let Some(edge) = seg1.edges().get(last_belt_idx) {
        println!(
            "  Edge {}: from {:?} (kind={:?}) to {:?} (kind={:?})",
            last_belt_idx, edge.from.node, edge.from.kind, edge.to.node, edge.to.kind
        );
    }

    println!("Starting simulation...");

    // Run simulation for 1000 ticks
    // With 11 factories at 10 ticks each = 110 ticks minimum for factory processing
    // Belt travel adds ~30 ticks per belt (BELT_LENGTH / ITEM_SIZE), 11 belts = ~330 ticks
    // Total ~440 ticks for first item to reach storage in segments 1/2
    let num_ticks = 1000;
    for tick in 0..num_ticks {
        if tick % 100 == 0 {
            println!("Tick {}/{}", tick, num_ticks);
            // Check power satisfaction each 100 ticks
            println!(
                "  Power: net1={}, net2={}, net3={}",
                world.power_satisfaction(power_net_1),
                world.power_satisfaction(power_net_2),
                world.power_satisfaction(power_net_3)
            );

            // At tick 100+, power is available - check factory state
            if tick >= 100 {
                let seg1 = world.segment(seg_1_id).unwrap();
                let remaining = seg1.factory_arrays().remaining_ticks_in_cycle(FactoryId(0));
                let is_awake = seg1.factory_arrays().is_awake(FactoryId(0));
                let belt_items: u32 = seg1.belts().iter().map(|b| b.item_count() as u32).sum();
                let storage_items: u32 = seg1.storages().iter().map(|s| s.total_item_count()).sum();
                let transit_count = world.cross_segment_transit_item_count();
                // Detailed check for pipeline 0
                let belt_10 = seg1
                    .belts()
                    .get(NUM_LAYERS)
                    .map(|b| b.item_count())
                    .unwrap_or(0);
                let storage_0 = seg1
                    .storages()
                    .first()
                    .map(|s| s.total_item_count())
                    .unwrap_or(0);
                let seg_tick = seg1.current_tick();
                println!(
                    "  Factory0: remaining={:?} awake={} | belts={} storage={} | transit={} | belt10={} storage0={} | seg_tick={}",
                    remaining,
                    is_awake,
                    belt_items,
                    storage_items,
                    transit_count,
                    belt_10,
                    storage_0,
                    seg_tick
                );
            }
        }
        world.run();

        // Check storage state AFTER world.run() at key ticks
        if (298..=302).contains(&tick) {
            let seg1 = world.segment(seg_1_id).unwrap();
            let storage_0_after = seg1
                .storages()
                .first()
                .map(|s| s.total_item_count())
                .unwrap_or(0);
            let storage_0_slots = seg1.storages().first().map(|s| s.used_slots()).unwrap_or(0);
            let belt_10_after = seg1
                .belts()
                .get(NUM_LAYERS)
                .map(|b| b.item_count())
                .unwrap_or(0);
            let transit_after = world.cross_segment_transit_item_count();
            // Check belt10's sleep state
            let belt10_awake = seg1.belt_sleep_arrays().is_awake(BeltId(NUM_LAYERS));
            let belt10_wake_tick = seg1.belt_sleep_arrays().wake_at_tick(BeltId(NUM_LAYERS));
            // Also check segment 3's merger input
            let seg3 = world.segment(seg_3_id).unwrap();
            let merger_0_input: u32 = seg3
                .factory_arrays()
                .input_connections(FactoryId(0))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum();
            println!(
                "  AFTER tick {}: belt10={} storage0={} (slots={}) transit={} seg3_merger0_in={} | belt10_awake={} wake_tick={:?}",
                tick,
                belt_10_after,
                storage_0_after,
                storage_0_slots,
                transit_after,
                merger_0_input,
                belt10_awake,
                belt10_wake_tick
            );
        }

        // Debug at tick 20: Check if producer is making progress
        if tick == 20 {
            let seg1 = world.segment(seg_1_id).unwrap();
            let remaining = seg1.factory_arrays().remaining_ticks_in_cycle(FactoryId(0));
            let is_awake = seg1.factory_arrays().is_awake(FactoryId(0));
            println!(
                "  Tick 20: Factory 0 remaining_ticks={:?}, is_awake={}",
                remaining, is_awake
            );

            // Check output buffer
            let output_buf =
                seg1.factory_arrays().output_connections(FactoryId(0))[0].buffered_item_count();
            println!("  Tick 20: Factory 0 output buffer = {}", output_buf);
        }

        // Early diagnostics at tick 50
        if tick == 50 {
            let seg1 = world.segment(seg_1_id).unwrap();

            // Check factory 0 config
            if let Some(config) = seg1.factory_arrays().config(FactoryId(0)) {
                println!("  Early check: Factory 0 config:");
                println!("    - input_requirements: {:?}", config.input_requirements);
                println!("    - output_products: {:?}", config.output_products);
                println!("    - network_id: {:?}", config.network_id);
                println!("    - energy_per_tick: {:?}", config.energy_per_tick);
            } else {
                println!("  Early check: Factory 0 has no config!");
            }

            // Check ticks_per_cycle from FactoryArrays
            let tpc = seg1.factory_arrays().ticks_per_cycle(FactoryId(0));
            println!("  Early check: Factory 0 ticks_per_cycle = {:?}", tpc);

            // Count total items in all belts
            let total_belt_items: u32 = seg1.belts().iter().map(|b| b.item_count() as u32).sum();
            println!("  Early check: Total items in belts = {}", total_belt_items);

            // Count total items in all factory output buffers
            let total_output_items: u32 = (0..seg1_factories)
                .map(|i| {
                    seg1.factory_arrays()
                        .output_connections(FactoryId(i))
                        .iter()
                        .map(|c| c.buffered_item_count() as u32)
                        .sum::<u32>()
                })
                .sum();
            println!(
                "  Early check: Total items in factory outputs = {}",
                total_output_items
            );

            // Count total items in all factory input buffers
            let total_input_items: u32 = (0..seg1_factories)
                .map(|i| {
                    seg1.factory_arrays()
                        .input_connections(FactoryId(i))
                        .iter()
                        .map(|c| c.buffered_item_count() as u32)
                        .sum::<u32>()
                })
                .sum();
            println!(
                "  Early check: Total items in factory inputs = {}",
                total_input_items
            );

            // Sum total (now with storage)
            let total_storage_items: u32 =
                seg1.storages().iter().map(|s| s.total_item_count()).sum();
            let grand_total =
                total_belt_items + total_output_items + total_input_items + total_storage_items;
            println!(
                "  Early check: Total items in storage = {}",
                total_storage_items
            );
            println!(
                "  Early check: GRAND TOTAL items in segment = {}",
                grand_total
            );
        }
    }

    println!("Simulation complete!");

    // Verify results
    println!("\n=== Results ===");

    // Check segment 1 belt/buffer/storage state
    let seg1 = world.segment(seg_1_id).unwrap();
    let seg1_belt_items: u32 = seg1.belts().iter().map(|b| b.item_count() as u32).sum();
    let seg1_factory_outputs: u32 = (0..seg1_factories)
        .map(|i| {
            seg1.factory_arrays()
                .output_connections(FactoryId(i))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg1_storage_items: u32 = seg1.storages().iter().map(|s| s.total_item_count()).sum();
    println!(
        "Segment 1: {} items in belts, {} in output buffers, {} in storage",
        seg1_belt_items, seg1_factory_outputs, seg1_storage_items
    );

    // Check segment 2 belt/buffer/storage state
    let seg2 = world.segment(seg_2_id).unwrap();
    let seg2_belt_items: u32 = seg2.belts().iter().map(|b| b.item_count() as u32).sum();
    let seg2_factory_outputs: u32 = (0..seg2_factories)
        .map(|i| {
            seg2.factory_arrays()
                .output_connections(FactoryId(i))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg2_storage_items: u32 = seg2.storages().iter().map(|s| s.total_item_count()).sum();
    println!(
        "Segment 2: {} items in belts, {} in output buffers, {} in storage",
        seg2_belt_items, seg2_factory_outputs, seg2_storage_items
    );

    // Check segment 3 (cross-segment destination)
    // Segment 3 receives items from storages in segments 1 and 2
    let seg3 = world.segment(seg_3_id).unwrap();
    let seg3_storage_items = seg3.storages()[0].total_item_count();
    let seg3_belt_items: u32 = seg3.belts().iter().map(|b| b.item_count() as u32).sum();
    let seg3_merger_inputs: u32 = (0..NUM_PRODUCERS)
        .map(|i| {
            seg3.factory_arrays()
                .input_connections(FactoryId(i))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    // Also count ALL factory buffers (inputs and outputs) in segment 3
    let seg3_total_factory_count = seg3.factory_arrays().len();
    let seg3_factory_inputs: u32 = (0..seg3_total_factory_count)
        .map(|i| {
            seg3.factory_arrays()
                .input_connections(FactoryId(i))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg3_factory_outputs: u32 = (0..seg3_total_factory_count)
        .map(|i| {
            seg3.factory_arrays()
                .output_connections(FactoryId(i))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    println!(
        "Segment 3: {} items in storage, {} in belts, {} in merger inputs, {} in all factory inputs, {} in all factory outputs",
        seg3_storage_items,
        seg3_belt_items,
        seg3_merger_inputs,
        seg3_factory_inputs,
        seg3_factory_outputs
    );

    // Check power satisfaction
    println!(
        "Power satisfaction: net1={}/{}, net2={}/{}, net3={}/{}",
        world.power_satisfaction(power_net_1),
        factory_core::power::POWER_SCALE,
        world.power_satisfaction(power_net_2),
        factory_core::power::POWER_SCALE,
        world.power_satisfaction(power_net_3),
        factory_core::power::POWER_SCALE
    );

    // Verify items are flowing through the system
    // With cross-segment edges enabled, items flow from segments 1/2 to segment 3 via storages.
    // Items may not accumulate in segments 1/2 if the cross-segment edges pull them immediately.
    let seg1_total = seg1_belt_items + seg1_factory_outputs + seg1_storage_items;
    let seg2_total = seg2_belt_items + seg2_factory_outputs + seg2_storage_items;
    let seg3_total_items =
        seg3_storage_items as u32 + seg3_belt_items + seg3_factory_inputs + seg3_factory_outputs;

    // Check that items exist SOMEWHERE in the system (production is working)
    let grand_total = seg1_total + seg2_total + seg3_total_items;
    assert!(
        grand_total > 0,
        "Items should exist somewhere in the system, got {} total (seg1={}, seg2={}, seg3={})",
        grand_total,
        seg1_total,
        seg2_total,
        seg3_total_items
    );

    // With cross-segment edges enabled, verify items reached segment 3
    if add_cross_edges {
        assert!(
            seg3_total_items > 0,
            "Segment 3 should have received items via cross-segment edges, got {} total (storage={}, belts={}, inputs={}, outputs={})",
            seg3_total_items,
            seg3_storage_items,
            seg3_belt_items,
            seg3_factory_inputs,
            seg3_factory_outputs
        );
    }

    println!(
        "\n✓ Stress test passed: {} factories, seg1={}, seg2={}, seg3={}",
        seg1_factories + seg2_factories + seg3_factories,
        seg1_total,
        seg2_total,
        seg3_total_items
    );
}
